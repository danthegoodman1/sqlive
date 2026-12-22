//! Query parameters, as values SqLive can both bind and read.

use rusqlite::types::{ToSqlOutput, Value};
use rusqlite::{Statement, ToSql};
use std::collections::BTreeMap;

/// A query's parameters, read out as values so a read set can record the
/// keys a query asked for.
#[derive(Clone, Debug, PartialEq)]
pub enum ParamValues {
    /// Positional values for `?1`, `?2`, ... Must match the statement's
    /// parameter count.
    Positional(Vec<Value>),
    /// Named values for `:name`, `@name`, `$name`, or bare `name`, which
    /// takes the prefix the statement uses and fails if it uses several.
    /// Omitted parameters default to `NULL`, including when empty.
    Named(Vec<(String, Value)>),
}

impl Default for ParamValues {
    fn default() -> ParamValues {
        ParamValues::Positional(Vec::new())
    }
}

/// Values in SQLite slot order, borrowed until the query plan is bound.
/// Only named parameters need a separate ordering.
pub(crate) enum Bound<'a> {
    Positional(&'a [Value]),
    Named(Vec<&'a Value>),
}

impl Bound<'_> {
    /// Only copy values used by a constraint. SQLite binds NaN as NULL.
    pub fn value(&self, index: usize) -> Option<Value> {
        let value = match self {
            Bound::Positional(values) => values.get(index)?,
            Bound::Named(values) => *values.get(index)?,
        };
        Some(match value {
            Value::Real(real) if real.is_nan() => Value::Null,
            other => other.clone(),
        })
    }
}

impl ParamValues {
    /// Binds every value to a statement whose parameters are unbound (all
    /// `NULL`), resolving bare named keys against `:`, `@`, and `$` prefixes.
    pub fn bind(&self, statement: &mut Statement<'_>) -> rusqlite::Result<()> {
        self.bind_with_dirty(statement, false, None).map(drop)
    }

    /// Binds every value to `statement`. When `dirty_params` is set and
    /// binding by name, resets all parameter slots to `NULL` first so omitted
    /// named parameters never inherit values from a prior run.
    pub(crate) fn bind_with_dirty(
        &self,
        statement: &mut Statement<'_>,
        dirty_params: bool,
        names: Option<&BTreeMap<String, usize>>,
    ) -> rusqlite::Result<Bound<'_>> {
        let expected = statement.parameter_count();
        match self {
            ParamValues::Positional(values) => {
                if values.len() != expected {
                    return Err(rusqlite::Error::InvalidParameterCount(
                        values.len(),
                        expected,
                    ));
                }
                for (i, value) in values.iter().enumerate() {
                    statement.raw_bind_parameter(i + 1, value)?;
                }
                Ok(Bound::Positional(values))
            }
            ParamValues::Named(values) => {
                if dirty_params {
                    for i in 1..=expected {
                        statement.raw_bind_parameter(i, Value::Null)?;
                    }
                }
                // A planned query uses the very same slots to bind its
                // constraints. Public bind and unplanned SQL need no list.
                let mut slots = if names.is_some() {
                    vec![&Value::Null; expected]
                } else {
                    Vec::new()
                };
                for (name, value) in values {
                    let index = match names.and_then(|names| names.get(name)) {
                        Some(&index) => index,
                        None => resolve_parameter_index(statement, name)?,
                    };
                    statement.raw_bind_parameter(index, value)?;
                    if names.is_some() {
                        slots[index - 1] = value;
                    }
                }
                Ok(Bound::Named(slots))
            }
        }
    }

    pub(crate) fn is_named(&self) -> bool {
        matches!(self, ParamValues::Named(_))
    }

    pub(crate) fn has_heap_binding(&self) -> bool {
        let is_heap = |v: &Value| matches!(v, Value::Text(_) | Value::Blob(_));
        match self {
            ParamValues::Positional(values) => values.iter().any(is_heap),
            ParamValues::Named(values) => values.iter().any(|(_, v)| is_heap(v)),
        }
    }
}

/// Resolves a named parameter key against `statement`. A key starting with a
/// SQLite parameter prefix (`:`, `@`, `$`, `?`) is looked up directly; a bare
/// key takes the prefix (`:`, `@`, `$`) `statement` uses for it. SQLite counts
/// `:id` and `@id` as two parameters, so a bare `id` fails when both appear.
pub(crate) fn resolve_parameter_index(
    statement: &Statement<'_>,
    name: &str,
) -> rusqlite::Result<usize> {
    if name.starts_with([':', '@', '$', '?']) {
        return statement
            .parameter_index(name)?
            .ok_or_else(|| rusqlite::Error::InvalidParameterName(name.to_owned()));
    }
    let mut found: Option<(char, usize)> = None;
    for prefix in [':', '@', '$'] {
        let candidate = format!("{prefix}{name}");
        if let Some(index) = statement.parameter_index(&candidate)? {
            if let Some((first, _)) = found {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "{name}, which could mean {first}{name} or {candidate}"
                )));
            }
            found = Some((prefix, index));
        }
    }
    found
        .map(|(_, index)| index)
        .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!(":{name}")))
}

/// Parameters for [`crate::LiveDb::query`]: arrays, slices, vectors and tuples
/// of [`ToSql`] values, what rusqlite's `params!` and `named_params!` produce,
/// or a [`ParamValues`] (owned or borrowed).
pub trait QueryParams {
    fn into_values(self) -> rusqlite::Result<ParamValues>;
}

pub(crate) fn value_of(param: &dyn ToSql) -> rusqlite::Result<Value> {
    Ok(match param.to_sql()? {
        ToSqlOutput::Borrowed(value) => crate::capture::owned(value),
        ToSqlOutput::Owned(value) => value,
        other => {
            return Err(rusqlite::Error::ToSqlConversionFailure(
                format!("SqLive cannot read this parameter back: {other:?}").into(),
            ));
        }
    })
}

impl QueryParams for ParamValues {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        Ok(self)
    }
}

impl QueryParams for &ParamValues {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        Ok(self.clone())
    }
}

impl QueryParams for () {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        Ok(ParamValues::default())
    }
}

impl<T: ToSql, const N: usize> QueryParams for [T; N] {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        positional(self.iter().map(|p| p as &dyn ToSql))
    }
}

impl QueryParams for &[&dyn ToSql] {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        positional(self.iter().copied())
    }
}

impl<const N: usize> QueryParams for &[&dyn ToSql; N] {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        positional(self.iter().copied())
    }
}

macro_rules! slice_params {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl QueryParams for &[$ty] {
                fn into_values(self) -> rusqlite::Result<ParamValues> {
                    positional(self.iter().map(|p| p as &dyn ToSql))
                }
            }

            impl<const N: usize> QueryParams for &[$ty; N] {
                fn into_values(self) -> rusqlite::Result<ParamValues> {
                    positional(self.iter().map(|p| p as &dyn ToSql))
                }
            }
        )+
    };
}

slice_params!(
    Value,
    i8,
    i16,
    i32,
    i64,
    isize,
    u8,
    u16,
    u32,
    f64,
    bool,
    String,
    &str,
    Vec<u8>,
    &[u8],
    Option<Value>,
    Option<i64>,
    Option<f64>,
    Option<String>,
    Option<&str>,
    Option<Vec<u8>>,
);

impl<T: ToSql> QueryParams for Vec<T> {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        positional(self.iter().map(|p| p as &dyn ToSql))
    }
}

impl<T: ToSql> QueryParams for &Vec<T> {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        positional(self.iter().map(|p| p as &dyn ToSql))
    }
}

impl<const N: usize> QueryParams for &[(&str, &dyn ToSql); N] {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        self.as_slice().into_values()
    }
}

impl QueryParams for &[(&str, &dyn ToSql)] {
    fn into_values(self) -> rusqlite::Result<ParamValues> {
        let named = self
            .iter()
            .map(|(name, value)| Ok(((*name).to_owned(), value_of(*value)?)))
            .collect::<rusqlite::Result<_>>()?;
        Ok(ParamValues::Named(named))
    }
}

fn positional<'a>(params: impl Iterator<Item = &'a dyn ToSql>) -> rusqlite::Result<ParamValues> {
    Ok(ParamValues::Positional(
        params.map(value_of).collect::<rusqlite::Result<_>>()?,
    ))
}

macro_rules! tuple_params {
    ($($name:ident),+) => {
        impl<$($name: ToSql),+> QueryParams for ($($name,)+) {
            #[allow(non_snake_case)]
            fn into_values(self) -> rusqlite::Result<ParamValues> {
                let ($($name,)+) = self;
                positional([$(&$name as &dyn ToSql),+].into_iter())
            }
        }
    };
}

tuple_params!(A);
tuple_params!(A, B);
tuple_params!(A, B, C);
tuple_params!(A, B, C, D);
tuple_params!(A, B, C, D, E);
tuple_params!(A, B, C, D, E, F);
tuple_params!(A, B, C, D, E, F, G);
tuple_params!(A, B, C, D, E, F, G, H);

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn bare_keys_resolve_against_sqlite_parameters() {
        let conn = Connection::open_in_memory().unwrap();
        let stmt = conn
            .prepare("SELECT @list, $room, :name, :listing, $tcl(sub)")
            .unwrap();
        assert_eq!(resolve_parameter_index(&stmt, "list").unwrap(), 1);
        assert_eq!(resolve_parameter_index(&stmt, "room").unwrap(), 2);
        assert_eq!(resolve_parameter_index(&stmt, "name").unwrap(), 3);
        assert_eq!(resolve_parameter_index(&stmt, "tcl(sub)").unwrap(), 5);
        assert_eq!(resolve_parameter_index(&stmt, "@list").unwrap(), 1);
        assert!(resolve_parameter_index(&stmt, "missing").is_err());

        // A bare key that names two parameters would leave one NULL.
        let both = conn.prepare("SELECT @id, :id").unwrap();
        assert!(resolve_parameter_index(&both, "id").is_err());
        assert_eq!(resolve_parameter_index(&both, ":id").unwrap(), 2);

        // Literals, comments, and identifier substrings do not interfere.
        conn.execute_batch("CREATE TABLE t (\"x:id\" INT, \"y:id\" INT, \"z:id\" INT, a$id INT);")
            .unwrap();
        let tricky = conn
            .prepare(
                "SELECT 'a:id', 'it''s :id', \"x:id\", [y:id], `z:id`, a$id, 1 -- :id\n, /* :id */ $id FROM t",
            )
            .unwrap();
        assert_eq!(resolve_parameter_index(&tricky, "id").unwrap(), 1);
    }
}
