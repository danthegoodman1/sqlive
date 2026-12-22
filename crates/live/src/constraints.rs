//! Row constraints from a query's SQL.
//!
//! For each table a query reads, the analysis finds the conditions every row
//! the result depends on must meet: the top-level `AND`ed `WHERE` predicates
//! that compare one of the table's columns with a constant or parameter, and,
//! for a `LIMIT` query ordered by a column, a bound at the window's last row.
//! A change whose old and new rows both fail a table's conditions cannot
//! change the result.
//!
//! Everything it cannot model keeps the table unconstrained: subqueries,
//! views, CTEs, compound selects, the nullable side of an outer join, `OR`,
//! expressions over columns, collations other than the built-in ones, and
//! text constants that may parse as numbers in ways SQLite's numeric affinity
//! would treat differently. Dropping a conjunct only widens what matches, so
//! every simplification errs toward re-running the query.

use crate::compare::{Affinity, Collation, compare};
use crate::event::{Row, Sql};
use crate::params::Bound;
use crate::schema::{Schema, Table};
use rusqlite::types::Value;
use rusqlite::{Connection, Statement};
use sqlite3_parser::ast::{
    As, Cmd, Expr, FromClause, JoinOperator, JoinType, Literal, NullsOrder, OneSelect, Operator,
    ResultColumn, Select, SelectTable, SortOrder, Stmt, UnaryOperator,
};
use sqlite3_parser::lexer::Scanner;
use sqlite3_parser::lexer::sql::{Parser, TokenType, Tokenizer};
use sqlite3_parser::{Bump, FallibleIterator};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Lower and upper bounds of a [`Condition::Range`]. Each bound carries its
/// value (never `NULL`) and whether it is inclusive.
#[derive(Clone, Debug, PartialEq)]
pub struct Range {
    pub low: Option<(Value, bool)>,
    pub high: Option<(Value, bool)>,
}

/// A condition on one column's value.
#[derive(Clone, Debug, PartialEq)]
pub enum Condition {
    /// Equal to a single non-`NULL` value.
    Eq(Value),
    /// Equal to one of these non-`NULL` values.
    OneOf(Box<[Value]>),
    /// `IS value`: equal, with `NULL` matching `NULL`.
    Is(Value),
    /// Above `low` and below `high`; boxed so small conditions stay compact.
    Range(Box<Range>),
    IsNull,
    NotNull,
    /// No row satisfies the query's filter, as with `x = NULL` or `LIMIT 0`.
    Never,
    /// At or before `boundary` in `ORDER BY` order: inside a full `LIMIT`
    /// window, ties included.
    Window {
        boundary: Value,
        descending: bool,
        nulls_first: bool,
    },
}

/// A condition on a named column, compared under `collation`.
#[derive(Clone, Debug, PartialEq)]
pub struct Constraint {
    /// The column's name, in lowercase, shared across results of the query.
    pub column: Arc<str>,
    pub collation: Collation,
    pub condition: Condition,
}

/// Conditions that all hold for every row of one table occurrence the
/// result depends on.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Conjunction {
    pub constraints: Box<[Constraint]>,
}

/// The rows of a table a result depends on.
#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    /// Any row.
    All,
    /// Rows meeting one conjunction (the common single-occurrence case, stored
    /// inline without a conjunction slice allocation).
    One(Conjunction),
    /// Rows meeting at least one conjunction: one per occurrence of the
    /// table in the query.
    AnyOf(Box<[Conjunction]>),
}

/// Orders a value within `ORDER BY` order.
pub(crate) fn order_cmp(
    a: &Value,
    b: &Value,
    collation: Collation,
    descending: bool,
    nulls_first: bool,
) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, Value::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ => {
            let order = compare(a, b, collation);
            if descending { order.reverse() } else { order }
        }
    }
}

impl Constraint {
    /// Whether `value` meets the condition, as SQLite's `WHERE` would judge
    /// the stored value against the converted constant. Text holding U+FFFD
    /// may have come from bytes that were not UTF-8, which the conversion
    /// changed, so it always may.
    pub fn accepts(&self, value: &Value) -> bool {
        self.accepts_with(value, std::convert::identity)
    }

    // An indexed template resolves its operands from a subscription's bindings.
    // Standalone read sets carry the operands directly. Both use the same tests.
    fn accepts_with<'a>(&'a self, value: &Value, bind: impl Fn(&'a Value) -> &'a Value) -> bool {
        if matches!(value, Value::Text(t) if t.contains('\u{FFFD}')) {
            return !matches!(self.condition, Condition::Never);
        }
        let collation = self.collation;
        match &self.condition {
            Condition::Eq(target) => {
                !matches!(value, Value::Null) && compare(value, bind(target), collation).is_eq()
            }
            Condition::OneOf(values) => {
                !matches!(value, Value::Null)
                    && values
                        .iter()
                        .any(|v| compare(value, bind(v), collation).is_eq())
            }
            Condition::Is(target) => match (value, bind(target)) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                (_, target) => compare(value, target, collation).is_eq(),
            },
            Condition::Range(range) => {
                if matches!(value, Value::Null) {
                    return false;
                }
                let above = range.low.as_ref().is_none_or(|(bound, inclusive)| {
                    let order = compare(value, bind(bound), collation);
                    order.is_gt() || (*inclusive && order.is_eq())
                });
                let below = range.high.as_ref().is_none_or(|(bound, inclusive)| {
                    let order = compare(value, bind(bound), collation);
                    order.is_lt() || (*inclusive && order.is_eq())
                });
                above && below
            }
            Condition::IsNull => matches!(value, Value::Null),
            Condition::NotNull => !matches!(value, Value::Null),
            Condition::Never => false,
            Condition::Window {
                boundary,
                descending,
                nulls_first,
            } => order_cmp(value, bind(boundary), collation, *descending, *nulls_first).is_le(),
        }
    }

    /// Whether a row meets the condition. A row without the column, such as
    /// one leaving out a `VIRTUAL` generated column, might.
    pub fn matches(&self, row: &Row) -> bool {
        self.matches_with(row, std::convert::identity)
    }

    fn matches_with<'a>(&'a self, row: &Row, bind: impl Fn(&'a Value) -> &'a Value) -> bool {
        if matches!(self.condition, Condition::Never) {
            return false;
        }
        row.get(&self.column)
            .is_none_or(|value| self.accepts_with(value, bind))
    }
}

impl Conjunction {
    pub fn matches(&self, row: &Row) -> bool {
        self.constraints.iter().all(|c| c.matches(row))
    }
}

impl Filter {
    /// Rows meeting a single conjunction; any row when it is empty.
    pub(crate) fn one(constraints: Vec<Constraint>) -> Filter {
        if constraints.is_empty() {
            Filter::All
        } else {
            Filter::One(Conjunction {
                constraints: constraints.into_boxed_slice(),
            })
        }
    }

    /// Rows meeting any of `conjunctions`; any row when one of them is
    /// empty.
    pub(crate) fn any_of(mut conjunctions: Vec<Vec<Constraint>>) -> Filter {
        if conjunctions.is_empty() || conjunctions.iter().any(Vec::is_empty) {
            Filter::All
        } else if conjunctions.len() == 1 {
            Filter::One(Conjunction {
                constraints: conjunctions.pop().unwrap().into_boxed_slice(),
            })
        } else {
            Filter::AnyOf(
                conjunctions
                    .into_iter()
                    .map(|constraints| Conjunction {
                        constraints: constraints.into_boxed_slice(),
                    })
                    .collect(),
            )
        }
    }

    /// The conjunctions this filter narrows to, or `None` for [`Filter::All`].
    pub fn conjunctions(&self) -> Option<&[Conjunction]> {
        match self {
            Filter::All => None,
            Filter::One(conjunction) => Some(std::slice::from_ref(conjunction)),
            Filter::AnyOf(conjunctions) => Some(conjunctions),
        }
    }

    pub fn matches(&self, row: &Row) -> bool {
        self.matches_with(row, std::convert::identity)
    }

    pub(crate) fn matches_with<'a>(
        &'a self,
        row: &Row,
        bind: impl Fn(&'a Value) -> &'a Value + Copy,
    ) -> bool {
        self.conjunctions().is_none_or(|groups| {
            groups.iter().any(|group| {
                group
                    .constraints
                    .iter()
                    .all(|term| term.matches_with(row, bind))
            })
        })
    }

    /// Whether some row could meet the filter. No row meets one whose every
    /// conjunction holds a condition nothing meets, as `x = NULL` and
    /// `LIMIT 0` leave.
    pub(crate) fn admits_rows(&self) -> bool {
        match self.conjunctions() {
            None => true,
            Some(conjunctions) => conjunctions.iter().any(|conjunction| {
                conjunction
                    .constraints
                    .iter()
                    .all(|c| !matches!(c.condition, Condition::Never))
            }),
        }
    }
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.conjunctions() {
            None => f.write_str("TRUE"),
            Some([conjunction]) => write!(f, "{conjunction}"),
            Some(conjunctions) => {
                let parts: Vec<String> = conjunctions.iter().map(|c| format!("({c})")).collect();
                f.write_str(&parts.join(" OR "))
            }
        }
    }
}

impl fmt::Display for Constraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let column = &self.column;
        let collate = match self.collation {
            Collation::Binary => String::new(),
            other => format!(" COLLATE {}", other.name()),
        };
        match &self.condition {
            Condition::Eq(value) => write!(f, "{column}{collate} = {}", Sql(value)),
            Condition::OneOf(values) if values.len() == 1 => {
                write!(f, "{column}{collate} = {}", Sql(&values[0]))
            }
            Condition::OneOf(values) => {
                let list: Vec<String> = values.iter().map(|v| Sql(v).to_string()).collect();
                write!(f, "{column}{collate} IN ({})", list.join(", "))
            }
            Condition::Is(value) => write!(f, "{column}{collate} IS {}", Sql(value)),
            Condition::Range(range) => {
                let mut parts = Vec::new();
                if let Some((v, inclusive)) = &range.low {
                    parts.push(format!(
                        "{column}{collate} {} {}",
                        if *inclusive { ">=" } else { ">" },
                        Sql(v)
                    ));
                }
                if let Some((v, inclusive)) = &range.high {
                    parts.push(format!(
                        "{column}{collate} {} {}",
                        if *inclusive { "<=" } else { "<" },
                        Sql(v)
                    ));
                }
                f.write_str(&parts.join(" AND "))
            }
            Condition::IsNull => write!(f, "{column} IS NULL"),
            Condition::NotNull => write!(f, "{column} IS NOT NULL"),
            Condition::Never => f.write_str("FALSE"),
            // A `NULL` boundary admits only `NULL`s when they sort first,
            // and every row when they sort last.
            Condition::Window {
                boundary: Value::Null,
                nulls_first,
                ..
            } => {
                if *nulls_first {
                    write!(f, "{column} IS NULL")
                } else {
                    f.write_str("TRUE")
                }
            }
            Condition::Window {
                boundary,
                descending,
                nulls_first,
            } => {
                let bound = format!(
                    "{column}{collate} {} {}",
                    if *descending { ">=" } else { "<=" },
                    Sql(boundary)
                );
                if *nulls_first {
                    write!(f, "({column} IS NULL OR {bound})")
                } else {
                    f.write_str(&bound)
                }
            }
        }
    }
}

impl fmt::Display for Conjunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts: Vec<String> = self.constraints.iter().map(ToString::to_string).collect();
        f.write_str(&parts.join(" AND "))
    }
}

/// A `LIMIT` window whose last row bounds the rows the result depends on.
#[derive(Clone, Debug)]
pub(crate) struct WindowPlan {
    pub table: Arc<str>,
    pub column: Arc<str>,
    pub collation: Collation,
    pub descending: bool,
    pub nulls_first: bool,
    pub limit: u64,
}

/// Per-table bound constraints, avoiding a `BTreeMap` in the common
/// single-table case.
#[derive(Debug, Default)]
pub(crate) enum AnalyzedTables {
    #[default]
    Empty,
    One(Arc<str>, Vec<Constraint>),
    Many(BTreeMap<Arc<str>, Vec<Vec<Constraint>>>),
}

/// What the analysis found, with the query's parameters bound.
#[derive(Debug, Default)]
pub(crate) struct Analysis {
    pub tables: AnalyzedTables,
    pub window: Option<WindowPlan>,
}

/// What a query's SQL says about the rows it depends on, with its
/// parameters unbound. A reader plans each query text once per schema and
/// binds the plan each time the query runs.
#[derive(Debug, Default)]
pub(crate) struct Plan {
    /// Each table occurrence's lowercase name, shared across runs.
    occurrences: Box<[Arc<str>]>,
    /// Number of pending constraints per occurrence, for exact pre-sizing.
    counts: Box<[usize]>,
    /// The conditions on the occurrences, in `WHERE` clause order.
    pending: Box<[Pending]>,
    window: Option<PendingWindow>,
}

impl Plan {
    /// The lowercase table and column whose value at the window's last row
    /// bounds the window, if the query has one.
    pub fn window_column(&self) -> Option<(&str, &str)> {
        self.window
            .as_ref()
            .map(|window| (&*window.table, &*window.column))
    }

    /// The constraints for one run. `params` holds each parameter's value
    /// by index.
    pub fn bind(&self, params: &Bound<'_>, conn: &Connection) -> Analysis {
        let window = self.window.as_ref().and_then(|window| window.bind(params));
        let tables = match &*self.occurrences {
            [] => AnalyzedTables::Empty,
            [table] => {
                let extra = usize::from(window.is_some());
                let mut constraints = Vec::with_capacity(self.pending.len() + extra);
                for pending in &self.pending {
                    if let Some(constraint) = pending.bind(params, conn) {
                        constraints.push(constraint);
                    }
                }
                AnalyzedTables::One(table.clone(), constraints)
            }
            occurrences => {
                let mut conjunctions: Vec<Vec<Constraint>> = self
                    .counts
                    .iter()
                    .map(|&count| Vec::with_capacity(count))
                    .collect();
                for pending in &self.pending {
                    if let Some(constraint) = pending.bind(params, conn) {
                        conjunctions[pending.occurrence].push(constraint);
                    }
                }
                let mut tables: BTreeMap<Arc<str>, Vec<Vec<Constraint>>> = BTreeMap::new();
                for (name, constraints) in occurrences.iter().zip(conjunctions) {
                    tables.entry(name.clone()).or_default().push(constraints);
                }
                AnalyzedTables::Many(tables)
            }
        };
        Analysis { tables, window }
    }
}

/// A constraint on one occurrence's column whose constants are bound when
/// the query runs.
#[derive(Debug)]
struct Pending {
    occurrence: usize,
    /// The column's name, in lowercase, shared across runs.
    column: Arc<str>,
    collation: Collation,
    /// The column's affinity, which converts each constant.
    affinity: Affinity,
    test: Test,
}

#[derive(Debug)]
enum Test {
    /// The column, then the operator, then the constant.
    Compare(Operator, Term),
    /// `IN` a list of constants.
    OneOf(Vec<Term>),
    /// `BETWEEN` two constants.
    Between(Term, Term),
    /// A condition without constants.
    Fixed(Condition),
}

impl Pending {
    /// The constraint with its constants bound and converted by the
    /// column's affinity, or `None` when a conversion is not modeled.
    fn bind(&self, params: &Bound<'_>, conn: &Connection) -> Option<Constraint> {
        let constant = |term: &Term| apply_affinity(conn, term.value(params)?, self.affinity);
        let condition = match &self.test {
            Test::Fixed(condition) => condition.clone(),
            Test::Compare(op, term) => {
                let value = constant(term)?;
                let null = matches!(value, Value::Null);
                match op {
                    Operator::Equals if null => Condition::Never,
                    Operator::Equals => Condition::Eq(value),
                    Operator::Is if null => Condition::IsNull,
                    Operator::Is => Condition::Is(value),
                    Operator::Less
                    | Operator::LessEquals
                    | Operator::Greater
                    | Operator::GreaterEquals
                        if null =>
                    {
                        Condition::Never
                    }
                    Operator::Less => Condition::Range(Box::new(Range {
                        low: None,
                        high: Some((value, false)),
                    })),
                    Operator::LessEquals => Condition::Range(Box::new(Range {
                        low: None,
                        high: Some((value, true)),
                    })),
                    Operator::Greater => Condition::Range(Box::new(Range {
                        low: Some((value, false)),
                        high: None,
                    })),
                    Operator::GreaterEquals => Condition::Range(Box::new(Range {
                        low: Some((value, true)),
                        high: None,
                    })),
                    _ => return None,
                }
            }
            Test::OneOf(terms) => {
                let mut values = Vec::with_capacity(terms.len());
                for term in terms {
                    let value = constant(term)?;
                    if !matches!(value, Value::Null) {
                        values.push(value);
                    }
                }
                match values.len() {
                    0 => Condition::Never,
                    1 => Condition::Eq(values.pop().unwrap()),
                    _ => Condition::OneOf(values.into_boxed_slice()),
                }
            }
            Test::Between(low, high) => {
                let (low, high) = (constant(low)?, constant(high)?);
                if matches!(low, Value::Null) || matches!(high, Value::Null) {
                    Condition::Never
                } else {
                    Condition::Range(Box::new(Range {
                        low: Some((low, true)),
                        high: Some((high, true)),
                    }))
                }
            }
        };
        Some(Constraint {
            column: self.column.clone(),
            collation: self.collation,
            condition,
        })
    }
}

/// A window plan whose `LIMIT` and `OFFSET` are bound when the query runs.
#[derive(Debug)]
struct PendingWindow {
    table: Arc<str>,
    column: Arc<str>,
    collation: Collation,
    descending: bool,
    nulls_first: bool,
    count: Term,
    offset: Option<Term>,
}

impl PendingWindow {
    /// The window, if its count and offset are non-negative integers.
    fn bind(&self, params: &Bound<'_>) -> Option<WindowPlan> {
        let limit = match self.count.value(params)? {
            Value::Integer(n) if n >= 0 => n as u64,
            _ => return None,
        };
        if let Some(offset) = &self.offset {
            match offset.value(params)? {
                Value::Integer(n) if n >= 0 => {}
                _ => return None,
            }
        }
        Some(WindowPlan {
            table: self.table.clone(),
            column: self.column.clone(),
            collation: self.collation,
            descending: self.descending,
            nulls_first: self.nulls_first,
            limit,
        })
    }
}

/// A literal or a parameter, with any signs applied to it.
#[derive(Debug)]
enum Term {
    Value(Value),
    /// The parameter `?N`.
    Param(usize),
    Plus(Box<Term>),
    Minus(Box<Term>),
}

impl Term {
    /// The term's value with `params` bound, or `None` when it has none,
    /// as for a sign applied to text.
    fn value(&self, params: &Bound<'_>) -> Option<Value> {
        match self {
            Term::Value(value) => Some(value.clone()),
            Term::Param(index) => params.value(index.checked_sub(1)?),
            Term::Plus(inner) => match inner.value(params)? {
                value @ (Value::Integer(_) | Value::Real(_)) => Some(value),
                _ => None,
            },
            Term::Minus(inner) => match inner.value(params)? {
                Value::Integer(i) => i.checked_neg().map(Value::Integer),
                Value::Real(r) => Some(Value::Real(-r)),
                _ => None,
            },
        }
    }
}

/// A query text with every parameter written as an explicit `?N`.
#[derive(Clone, Debug)]
pub(crate) struct Numbered {
    pub sql: String,
    pub parameters: Parameters,
    /// The outermost `LIMIT` reads `LIMIT offset, count`.
    limit_comma: bool,
}

/// How a query text numbers its parameters.
#[derive(Clone, Debug)]
pub(crate) struct Parameters {
    /// The index of each named parameter, by its name with its prefix.
    named: BTreeMap<String, usize>,
    count: usize,
}

impl Numbered {
    /// Whether SQLite numbered the statement's parameters the same way.
    pub fn agrees(&self, statement: &Statement<'_>) -> bool {
        statement.parameter_count() == self.parameters.count
            && self
                .parameters
                .named
                .iter()
                .all(|(name, &index)| statement.parameter_index(name).ok().flatten() == Some(index))
    }
}

impl Parameters {
    /// Names already checked against SQLite, plus the bare aliases accepted
    /// by ParamValues. A bare name that fits two slots stays out, and binding
    /// it then fails. Leave ?NNN to SQLite since a numbered slot may alias a
    /// named one.
    pub fn names(mut self) -> BTreeMap<String, usize> {
        let mut bare: BTreeMap<String, Option<usize>> = BTreeMap::new();
        self.named.retain(|name, &mut index| {
            // The tokenizer also accepts #name. The public binder treats
            // that spelling as a bare key, never as an explicit prefix.
            let Some(key) = name.strip_prefix([':', '@', '$']) else {
                return false;
            };
            if !key.starts_with([':', '@', '$', '?']) {
                bare.entry(key.to_owned())
                    .and_modify(|slot| *slot = None)
                    .or_insert(Some(index));
            }
            true
        });
        self.named.extend(
            bare.into_iter()
                .filter_map(|(key, slot)| Some((key, slot?))),
        );
        self.named
    }
}

/// Rewrites every parameter as an explicit `?N`, numbering them as SQLite
/// does. `None` if the SQL does not tokenize.
pub(crate) fn number_parameters(sql: &str) -> Option<Numbered> {
    let input = sql.as_bytes();
    let mut scanner = Scanner::new(Tokenizer::new());
    let mut out = String::with_capacity(sql.len() + 8);
    let mut copied = 0;
    let mut count = 0usize;
    let mut named = BTreeMap::new();
    loop {
        match scanner.scan(input) {
            Ok((_, None, _)) => break,
            Ok((start, Some((token, TokenType::TK_VARIABLE)), end)) => {
                let text = std::str::from_utf8(token).ok()?;
                let index = if text.is_empty() {
                    count += 1;
                    count
                } else if let Ok(n) = text.parse::<usize>() {
                    count = count.max(n);
                    n
                } else if let Some(&index) = named.get(text) {
                    index
                } else {
                    count += 1;
                    named.insert(text.to_owned(), count);
                    count
                };
                out.push_str(&sql[copied..start]);
                out.push_str(&format!("?{index}"));
                copied = end;
            }
            Ok(_) => {}
            Err(_) => return None,
        }
    }
    out.push_str(&sql[copied..]);
    Some(Numbered {
        sql: out,
        parameters: Parameters { named, count },
        limit_comma: limit_uses_comma(sql)?,
    })
}

/// Whether the statement's outermost `LIMIT` takes the `LIMIT offset,
/// count` form, which the parser reads as `LIMIT count OFFSET offset`.
/// `None` if the SQL does not tokenize.
fn limit_uses_comma(sql: &str) -> Option<bool> {
    let input = sql.as_bytes();
    let mut scanner = Scanner::new(Tokenizer::new());
    let mut depth = 0usize;
    let mut comma = false;
    loop {
        match scanner.scan(input) {
            Ok((_, None, _)) => return Some(comma),
            Ok((_, Some((_, token)), _)) => match token {
                TokenType::TK_LP => depth += 1,
                TokenType::TK_RP => depth = depth.saturating_sub(1),
                TokenType::TK_LIMIT if depth == 0 => comma = false,
                TokenType::TK_COMMA if depth == 0 => comma = true,
                _ => {}
            },
            Err(_) => return None,
        }
    }
}

/// SQLite's whitespace, which numeric conversion skips around a number.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// Text under numeric affinity: `Some(number)` if the text is a decimal
/// number SQLite converts, `Some(text)` if it plainly is not a number, and
/// `None` when it might parse in a form this function does not model.
pub(crate) fn numeric_affinity(conn: &Connection, text: &str) -> Option<Value> {
    let bytes = text.as_bytes();
    let start = bytes
        .iter()
        .position(|&b| !is_space(b))
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|&b| !is_space(b))
        .map_or(start, |i| i + 1);
    let trimmed = &text[start..end];
    let numberish = trimmed
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.'));
    if !numberish {
        return Some(Value::Text(text.to_owned()));
    }
    let digits = trimmed.bytes().filter(u8::is_ascii_digit).count();
    let (sign, body) = match trimmed.as_bytes()[0] {
        b'+' | b'-' => (&trimmed[..1], &trimmed[1..]),
        _ => ("", trimmed),
    };
    let integer = !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit());
    if integer && digits <= 18 {
        return format!("{sign}{body}")
            .parse::<i64>()
            .ok()
            .map(Value::Integer);
    }
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(i) => (&body[..i], Some(&body[i + 1..])),
        None => (body, None),
    };
    let mut parts = mantissa.splitn(2, '.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next();
    let well_formed = whole.bytes().all(|b| b.is_ascii_digit())
        && fraction.is_none_or(|f| f.bytes().all(|b| b.is_ascii_digit()))
        && !(whole.is_empty() && fraction.is_none_or(str::is_empty))
        && exponent.is_none_or(|e| {
            let e = e.strip_prefix(['+', '-']).unwrap_or(e);
            !e.is_empty() && e.len() <= 3 && e.bytes().all(|b| b.is_ascii_digit())
        });
    if !well_formed || digits > 15 {
        return None;
    }
    // Delegate validated decimal conversion to SQLite so its `sqlite3AtoF`
    // rounding matches on every platform (including 64-bit `long double`
    // builds such as MSVC).
    let value: f64 = conn
        .prepare_cached("SELECT CAST(?1 AS REAL)")
        .and_then(|mut cast| cast.query_row([trimmed], |row| row.get(0)))
        .ok()?;
    value.is_finite().then_some(Value::Real(value))
}

/// A constant converted for comparison with a column of `affinity`, or
/// `None` when the conversion is not modeled.
fn apply_affinity(conn: &Connection, value: Value, affinity: Affinity) -> Option<Value> {
    match (affinity, value) {
        (Affinity::Text, Value::Integer(i)) => Some(Value::Text(i.to_string())),
        (Affinity::Text, Value::Real(r)) => conn
            .prepare_cached("SELECT CAST(?1 AS TEXT)")
            .and_then(|mut cast| cast.query_row([r], |row| row.get::<_, String>(0)))
            .ok()
            .map(Value::Text),
        (a, Value::Text(t)) if a.is_numeric() => numeric_affinity(conn, &t),
        (_, value) => Some(value),
    }
}

/// An identifier as SQL spells it, without quotes.
fn unquote(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let (open, close) = match bytes.first()? {
        b'"' => (b'"', b'"'),
        b'`' => (b'`', b'`'),
        b'[' => (b'[', b']'),
        _ => return Some(name.to_owned()),
    };
    if bytes.len() < 2 || bytes[bytes.len() - 1] != close {
        return None;
    }
    let inner = &name[1..name.len() - 1];
    Some(if open == b'[' {
        inner.to_owned()
    } else {
        inner.replace(
            &format!("{0}{0}", open as char),
            &(open as char).to_string(),
        )
    })
}

struct Occurrence<'s> {
    table: &'s Table,
    /// What the query calls it: its alias, or its name.
    called: String,
    nullable: bool,
}

/// One side of a comparison: a column of an occurrence, or a constant.
enum Operand {
    Column {
        occurrence: usize,
        column: usize,
        collation: Option<Collation>,
    },
    Constant {
        term: Term,
        collation: Option<Collation>,
    },
}

struct Context<'s> {
    conn: &'s Connection,
    occurrences: Vec<Occurrence<'s>>,
    /// The outermost `LIMIT` reads `LIMIT offset, count`.
    limit_comma: bool,
}

impl Context<'_> {
    fn column(&self, qualifier: Option<&str>, name: &str) -> Option<(usize, usize)> {
        let name = unquote(name)?;
        let mut found = None;
        for (o, occurrence) in self.occurrences.iter().enumerate() {
            if let Some(qualifier) = qualifier
                && !occurrence.called.eq_ignore_ascii_case(qualifier)
            {
                continue;
            }
            if let Some(c) = occurrence
                .table
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&name))
            {
                if found.is_some() {
                    return None;
                }
                found = Some((o, c));
            }
        }
        found
    }

    fn column_operand(&self, qualifier: Option<&str>, name: &str) -> Option<Operand> {
        let (occurrence, column) = self.column(qualifier, name)?;
        Some(Operand::Column {
            occurrence,
            column,
            collation: None,
        })
    }

    fn operand(&self, expr: &Expr<'_>) -> Option<Operand> {
        match expr {
            Expr::Collate(inner, name) => {
                let collation = Collation::from_name(&unquote(name)?)?;
                match self.operand(inner)? {
                    Operand::Column {
                        occurrence,
                        column,
                        collation: None,
                    } => Some(Operand::Column {
                        occurrence,
                        column,
                        collation: Some(collation),
                    }),
                    Operand::Constant {
                        term,
                        collation: None,
                    } => Some(Operand::Constant {
                        term,
                        collation: Some(collation),
                    }),
                    _ => None,
                }
            }
            Expr::Id(id) => self.column_operand(None, id.0),
            // A double-quoted name that is not a column is a string, which
            // the lookup leaves alone.
            Expr::Name(name) => self.column_operand(None, name.0),
            Expr::Qualified(table, column) => {
                self.column_operand(Some(&unquote(table.0)?), column.0)
            }
            Expr::DoublyQualified(db, table, column) => {
                unquote(db.0)?.eq_ignore_ascii_case("main").then_some(())?;
                self.column_operand(Some(&unquote(table.0)?), column.0)
            }
            Expr::Parenthesized(inner) if inner.len() == 1 => self.operand(&inner[0]),
            _ => term(self.conn, expr).map(|term| Operand::Constant {
                term,
                collation: None,
            }),
        }
    }

    /// A column compared with a constant: a constraint on the column under
    /// the collation SQLite would use, whose test the caller fills in, and
    /// the constant, which the column's affinity converts once bound.
    fn comparison(&self, left: &Expr<'_>, right: &Expr<'_>) -> Option<(Pending, Term, bool)> {
        let (left, right) = (self.operand(left)?, self.operand(right)?);
        let (column_side, constant_side, flipped) = match (left, right) {
            (left @ Operand::Column { .. }, right @ Operand::Constant { .. }) => {
                (left, right, false)
            }
            (left @ Operand::Constant { .. }, right @ Operand::Column { .. }) => {
                (right, left, true)
            }
            _ => return None,
        };
        let (
            Operand::Column {
                occurrence,
                column,
                collation: column_collation,
            },
            Operand::Constant {
                term,
                collation: constant_collation,
            },
        ) = (column_side, constant_side)
        else {
            return None;
        };
        let table = self.occurrences[occurrence].table;
        let info = &table.columns[column];
        // The left operand's explicit collation wins, then the right's,
        // then the column's.
        let explicit = if flipped {
            constant_collation.or(column_collation)
        } else {
            column_collation.or(constant_collation)
        };
        let collation = explicit.or(info.collation)?;
        Some((
            Pending {
                occurrence,
                column: Arc::from(info.name.to_ascii_lowercase()),
                collation,
                affinity: info.affinity,
                test: Test::Fixed(Condition::Never),
            },
            term,
            flipped,
        ))
    }

    /// A condition on a column alone, under the binary collation.
    fn fixed(&self, expr: &Expr<'_>, condition: Condition) -> Option<Pending> {
        let Operand::Column {
            occurrence, column, ..
        } = self.operand(expr)?
        else {
            return None;
        };
        let info = &self.occurrences[occurrence].table.columns[column];
        Some(Pending {
            occurrence,
            column: Arc::from(info.name.to_ascii_lowercase()),
            collation: Collation::Binary,
            affinity: info.affinity,
            test: Test::Fixed(condition),
        })
    }

    fn constraint(&self, expr: &Expr<'_>) -> Option<Pending> {
        match expr {
            Expr::Parenthesized(inner) if inner.len() == 1 => self.constraint(&inner[0]),
            Expr::Binary(left, op, right) => {
                let (mut pending, term, flipped) = self.comparison(left, right)?;
                let op = if flipped { flip(*op)? } else { *op };
                matches!(
                    op,
                    Operator::Equals
                        | Operator::Is
                        | Operator::Less
                        | Operator::LessEquals
                        | Operator::Greater
                        | Operator::GreaterEquals
                )
                .then_some(())?;
                pending.test = Test::Compare(op, term);
                Some(pending)
            }
            Expr::InList {
                lhs,
                not: false,
                rhs,
            } => {
                let list = rhs.map_or(&[][..], |list| list);
                if list.is_empty() {
                    // `x IN ()` matches nothing.
                    return self.fixed(lhs, Condition::Never);
                }
                let Operand::Column {
                    occurrence,
                    column,
                    collation: lhs_collation,
                } = self.operand(lhs)?
                else {
                    return None;
                };
                let info = &self.occurrences[occurrence].table.columns[column];
                let collation = lhs_collation.or(info.collation)?;
                let mut terms = Vec::with_capacity(list.len());
                for item in list {
                    let Operand::Constant {
                        term,
                        collation: None,
                    } = self.operand(item)?
                    else {
                        return None;
                    };
                    terms.push(term);
                }
                Some(Pending {
                    occurrence,
                    column: Arc::from(info.name.to_ascii_lowercase()),
                    collation,
                    affinity: info.affinity,
                    test: Test::OneOf(terms),
                })
            }
            Expr::Between {
                lhs,
                not: false,
                start,
                end,
            } => {
                let (mut pending, low, flipped_low) = self.comparison(lhs, start)?;
                let (high_pending, high, flipped_high) = self.comparison(lhs, end)?;
                if flipped_low || flipped_high || high_pending.collation != pending.collation {
                    return None;
                }
                pending.test = Test::Between(low, high);
                Some(pending)
            }
            Expr::IsNull(inner) => self.fixed(inner, Condition::IsNull),
            Expr::NotNull(inner) => self.fixed(inner, Condition::NotNull),
            _ => None,
        }
    }
}

/// The operator with its operands swapped.
fn flip(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Less => Operator::Greater,
        Operator::LessEquals => Operator::GreaterEquals,
        Operator::Greater => Operator::Less,
        Operator::GreaterEquals => Operator::LessEquals,
        Operator::Equals | Operator::Is => op,
        _ => return None,
    })
}

/// A literal or parameter, with any signs applied to it.
fn term(conn: &Connection, expr: &Expr<'_>) -> Option<Term> {
    match expr {
        Expr::Literal(Literal::Numeric(text)) => number(conn, text).map(Term::Value),
        Expr::Literal(Literal::String(text)) => {
            let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
            Some(Term::Value(Value::Text(inner.replace("''", "'"))))
        }
        Expr::Literal(Literal::Blob(hex)) => {
            let bytes = hex.as_bytes();
            (bytes.len() % 2 == 0).then_some(())?;
            bytes
                .chunks(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
                .collect::<Option<Vec<u8>>>()
                .map(|blob| Term::Value(Value::Blob(blob)))
        }
        Expr::Literal(Literal::Null) => Some(Term::Value(Value::Null)),
        Expr::Unary(UnaryOperator::Positive, inner) => {
            Some(Term::Plus(Box::new(term(conn, inner)?)))
        }
        Expr::Unary(UnaryOperator::Negative, inner) => {
            Some(Term::Minus(Box::new(term(conn, inner)?)))
        }
        Expr::Variable(index) => index.parse().ok().map(Term::Param),
        _ => None,
    }
}

/// A numeric literal: decimal or hex integers that fit 64 bits, or decimals
/// SQLite converts to finite reals.
fn number(conn: &Connection, text: &str) -> Option<Value> {
    if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        return u64::from_str_radix(hex, 16)
            .ok()
            .map(|n| Value::Integer(n as i64));
    }
    if text.bytes().all(|b| b.is_ascii_digit()) {
        return text.parse::<i64>().ok().map(Value::Integer);
    }
    match numeric_affinity(conn, text)? {
        number @ (Value::Integer(_) | Value::Real(_)) => Some(number),
        _ => None,
    }
}

/// Top-level `AND` terms.
fn conjuncts<'a, 'b>(expr: &'a Expr<'b>, out: &mut Vec<&'a Expr<'b>>) {
    match expr {
        Expr::Binary(left, Operator::And, right) => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        Expr::Parenthesized(inner) if inner.len() == 1 => conjuncts(&inner[0], out),
        _ => out.push(expr),
    }
}

/// Whether an expression holds a subquery, whose reads the analysis does
/// not model.
fn has_subquery(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Exists(_) | Expr::Subquery(_) | Expr::InSelect { .. } | Expr::InTable { .. } => true,
        Expr::Between {
            lhs, start, end, ..
        } => has_subquery(lhs) || has_subquery(start) || has_subquery(end),
        Expr::Binary(left, _, right) => has_subquery(left) || has_subquery(right),
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            base.is_some_and(has_subquery)
                || when_then_pairs
                    .iter()
                    .any(|(w, t)| has_subquery(w) || has_subquery(t))
                || else_expr.is_some_and(has_subquery)
        }
        Expr::Cast { expr, .. }
        | Expr::Collate(expr, _)
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Unary(_, expr) => has_subquery(expr),
        // `FILTER`, `OVER` and an aggregate's `ORDER BY` can hold
        // subqueries too; the analysis leaves such calls alone.
        Expr::FunctionCall {
            args,
            order_by,
            filter_over,
            ..
        } => {
            order_by.is_some()
                || filter_over.is_some()
                || args.is_some_and(|args| args.iter().any(has_subquery))
        }
        Expr::FunctionCallStar { filter_over, .. } => filter_over.is_some(),
        Expr::InList { lhs, rhs, .. } => {
            has_subquery(lhs) || rhs.is_some_and(|list| list.iter().any(has_subquery))
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => has_subquery(lhs) || has_subquery(rhs) || escape.is_some_and(has_subquery),
        Expr::Parenthesized(list) => list.iter().any(has_subquery),
        Expr::Raise(_, inner) => inner.is_some_and(has_subquery),
        _ => false,
    }
}

/// Whether an expression names a column and nothing more, so it cannot
/// hide an aggregate.
fn is_plain_column(expr: &Expr<'_>) -> bool {
    matches!(
        bare(expr),
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
    )
}

/// A plain table of the main database that a `FROM` clause names, or
/// `None` for anything else.
fn occurrence<'s>(
    table: &SelectTable<'_>,
    schema: &'s Schema,
    nullable: bool,
) -> Option<Occurrence<'s>> {
    let SelectTable::Table(name, alias, _) = table else {
        return None;
    };
    if let Some(db) = &name.db_name
        && !unquote(db.0)?.eq_ignore_ascii_case("main")
    {
        return None;
    }
    let table_name = unquote(name.name.0)?;
    let table = schema.table(&table_name)?;
    let called = match alias {
        Some(As::As(alias) | As::Elided(alias)) => unquote(alias.0)?,
        None => table_name,
    };
    Some(Occurrence {
        table,
        called,
        nullable,
    })
}

/// The occurrences a `FROM` clause names, or `None` if it names anything
/// but plain tables of the main database.
fn occurrences<'s>(from: &FromClause<'_>, schema: &'s Schema) -> Option<Vec<Occurrence<'s>>> {
    let mut out = vec![occurrence(from.select?, schema, false)?];
    for join in from.joins.iter().flatten() {
        let kind = match join.operator {
            JoinOperator::TypedJoin(Some(kind)) => kind,
            _ => JoinType::INNER,
        };
        if let Some(sql3_constraint) = &join.constraint
            && let sqlite3_parser::ast::JoinConstraint::On(on) = sql3_constraint
            && has_subquery(on)
        {
            return None;
        }
        out.push(occurrence(
            &join.table,
            schema,
            kind.contains(JoinType::LEFT),
        )?);
        if kind.contains(JoinType::RIGHT) {
            // A right join makes every table before it nullable.
            let last = out.len() - 1;
            for occurrence in &mut out[..last] {
                occurrence.nullable = true;
            }
        }
    }
    Some(out)
}

/// The expression inside any parentheses and `COLLATE`s.
fn bare<'a, 'b>(expr: &'a Expr<'b>) -> &'a Expr<'b> {
    match expr {
        Expr::Parenthesized(inner) if inner.len() == 1 => bare(&inner[0]),
        Expr::Collate(inner, _) => bare(inner),
        other => other,
    }
}

/// A result alias without its quotes, including single-quoted aliases that
/// SQLite accepts.
fn unquote_alias(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    if bytes.len() >= 2 && bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'' {
        return Some(name[1..name.len() - 1].replace("''", "'"));
    }
    unquote(name)
}

fn result_alias_named(columns: &[ResultColumn<'_>], name: &str) -> bool {
    columns.iter().any(|column| match column {
        ResultColumn::Expr(_, Some(As::As(alias) | As::Elided(alias))) => {
            unquote_alias(alias.0).is_some_and(|a| a.eq_ignore_ascii_case(name))
        }
        _ => false,
    })
}

/// Plans the constraints of the tables a statement reads.
pub(crate) fn plan(numbered: &Numbered, schema: &Schema, conn: &Connection) -> Plan {
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, numbered.sql.as_bytes());
    let Ok(Some(Cmd::Stmt(Stmt::Select(select)))) = parser.next() else {
        return Plan::default();
    };
    if !matches!(parser.next(), Ok(None)) {
        return Plan::default();
    }
    plan_select(select, schema, conn, numbered.limit_comma).unwrap_or_default()
}

fn plan_select(
    select: &Select<'_>,
    schema: &Schema,
    conn: &Connection,
    limit_comma: bool,
) -> Option<Plan> {
    if select.with.is_some() || select.body.compounds.is_some() {
        return None;
    }
    let OneSelect::Select {
        distinctness,
        columns,
        from,
        where_clause,
        group_by,
        having,
        window_clause,
    } = &select.body.select
    else {
        return None;
    };
    let from = from.as_ref()?;
    let mut nested = columns
        .iter()
        .any(|c| matches!(c, ResultColumn::Expr(e, _) if has_subquery(e)));
    nested |= where_clause.is_some_and(has_subquery);
    nested |= group_by.is_some_and(|g| g.iter().any(has_subquery));
    nested |= having.is_some_and(has_subquery);
    nested |= select
        .order_by
        .is_some_and(|o| o.iter().any(|s| has_subquery(&s.expr)));
    nested |= select
        .limit
        .is_some_and(|l| has_subquery(&l.expr) || l.offset.as_ref().is_some_and(has_subquery));
    if nested {
        return None;
    }
    let context = Context {
        conn,
        occurrences: occurrences(from, schema)?,
        limit_comma,
    };
    let mut pending = Vec::new();
    if let Some(filter) = where_clause {
        let mut terms = Vec::new();
        conjuncts(filter, &mut terms);
        for term in terms {
            if let Some(constraint) = context.constraint(term)
                && !context.occurrences[constraint.occurrence].nullable
            {
                pending.push(constraint);
            }
        }
    }
    let window = (context.occurrences.len() == 1
        && distinctness.is_none()
        && group_by.is_none()
        && having.is_none()
        && window_clause.is_none()
        // Plain columns everywhere, so no aggregate turns the rows into a
        // summary of the whole table.
        && columns.iter().all(|c| match c {
            ResultColumn::Expr(e, _) => is_plain_column(e),
            ResultColumn::Star | ResultColumn::TableStar(_) => true,
        })
        && select
            .order_by
            .is_some_and(|terms| terms.iter().all(|term| is_plain_column(&term.expr))))
    .then(|| window_plan(select, columns, &context))
    .flatten();
    let mut counts = vec![0usize; context.occurrences.len()];
    for item in &pending {
        counts[item.occurrence] += 1;
    }
    Some(Plan {
        occurrences: context
            .occurrences
            .iter()
            .map(|occurrence| Arc::from(occurrence.table.name.to_ascii_lowercase()))
            .collect(),
        counts: counts.into_boxed_slice(),
        pending: pending.into_boxed_slice(),
        window,
    })
}

fn window_plan(
    select: &Select<'_>,
    columns: &[ResultColumn<'_>],
    context: &Context<'_>,
) -> Option<PendingWindow> {
    let first = select.order_by?.first()?;
    let clause = select.limit?;
    let (count, offset) = if context.limit_comma {
        (clause.offset.as_ref()?, Some(&clause.expr))
    } else {
        (&clause.expr, clause.offset.as_ref())
    };
    let count = term(context.conn, count)?;
    let offset = match offset {
        Some(offset) => Some(term(context.conn, offset)?),
        None => None,
    };
    // SQLite resolves a bare name in ORDER BY to a result alias first, and
    // looks through parentheses and `COLLATE` to find the name.
    let bare_name = match bare(&first.expr) {
        Expr::Id(id) => Some(id.0),
        Expr::Name(name) => Some(name.0),
        _ => None,
    };
    if let Some(name) = bare_name
        && result_alias_named(columns, &unquote(name)?)
    {
        return None;
    }
    let Operand::Column {
        occurrence,
        column,
        collation,
    } = context.operand(&first.expr)?
    else {
        return None;
    };
    let table = context.occurrences[occurrence].table;
    let info = &table.columns[column];
    let collation = collation.or(info.collation)?;
    let descending = first.order == Some(SortOrder::Desc);
    let nulls_first = match first.nulls {
        Some(NullsOrder::First) => true,
        Some(NullsOrder::Last) => false,
        None => !descending,
    };
    Some(PendingWindow {
        table: Arc::from(table.name.to_ascii_lowercase()),
        column: Arc::from(info.name.to_ascii_lowercase()),
        collation,
        descending,
        nulls_first,
        count,
        offset,
    })
}
