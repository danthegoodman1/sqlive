//! SQLite's rules for comparing values: storage-class order, exact
//! integer-to-real comparison, the built-in collations, and column affinity.

use rusqlite::types::{Value, ValueRef};
use std::cmp::Ordering;

/// A built-in SQLite collating sequence. SqLive applies these exactly; a read
/// set treats a column with any other collation as unconstrained.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Collation {
    Binary,
    NoCase,
    Rtrim,
}

impl Collation {
    pub fn from_name(name: &str) -> Option<Collation> {
        if name.eq_ignore_ascii_case("BINARY") {
            Some(Collation::Binary)
        } else if name.eq_ignore_ascii_case("NOCASE") {
            Some(Collation::NoCase)
        } else if name.eq_ignore_ascii_case("RTRIM") {
            Some(Collation::Rtrim)
        } else {
            None
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Collation::Binary => "BINARY",
            Collation::NoCase => "NOCASE",
            Collation::Rtrim => "RTRIM",
        }
    }
}

/// A column's type affinity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Affinity {
    /// No affinity: values are stored and compared as they come.
    Blob,
    Text,
    Numeric,
    Integer,
    Real,
}

impl Affinity {
    /// The affinity SQLite gives a column declared with this type.
    pub fn from_declared(declared: &str, strict: bool) -> Affinity {
        let upper = declared.to_ascii_uppercase();
        if strict && upper == "ANY" {
            return Affinity::Blob;
        }
        if upper.contains("INT") {
            Affinity::Integer
        } else if upper.contains("CHAR") || upper.contains("CLOB") || upper.contains("TEXT") {
            Affinity::Text
        } else if upper.contains("BLOB") || upper.is_empty() {
            Affinity::Blob
        } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
            Affinity::Real
        } else {
            Affinity::Numeric
        }
    }

    pub fn is_numeric(self) -> bool {
        matches!(self, Affinity::Numeric | Affinity::Integer | Affinity::Real)
    }
}

/// NULL, then numbers, then text, then blobs.
fn class(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Integer(_) | Value::Real(_) => 1,
        Value::Text(_) => 2,
        Value::Blob(_) => 3,
    }
}

/// Compares an integer with a real exactly, as `sqlite3IntFloatCompare`
/// does.
fn int_real(i: i64, r: f64) -> Ordering {
    if r < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    if r >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    match i.cmp(&(r as i64)) {
        // `-0.0` equals `0`, so this compares by value.
        Ordering::Equal => (i as f64).partial_cmp(&r).unwrap_or(Ordering::Equal),
        other => other,
    }
}

/// Orders two values the way SQLite's `sqlite3MemCompare` does, applying
/// `collation` when both are text.
pub(crate) fn compare(a: &Value, b: &Value, collation: Collation) -> Ordering {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        // SQLite stores no NaN, and `-0.0` equals `0.0`.
        (Value::Real(x), Value::Real(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Integer(x), Value::Real(y)) => int_real(*x, *y),
        (Value::Real(x), Value::Integer(y)) => int_real(*y, *x).reverse(),
        (Value::Text(x), Value::Text(y)) => compare_text(x.as_bytes(), y.as_bytes(), collation),
        (Value::Blob(x), Value::Blob(y)) => x.cmp(y),
        _ => class(a).cmp(&class(b)),
    }
}

/// Compares text bytes directly under a built-in collation without allocating.
fn compare_text(a: &[u8], b: &[u8], collation: Collation) -> Ordering {
    match collation {
        Collation::Binary => a.cmp(b),
        Collation::NoCase => {
            for (x, y) in a.iter().zip(b) {
                let (x, y) = (x.to_ascii_lowercase(), y.to_ascii_lowercase());
                if x != y {
                    return x.cmp(&y);
                }
                // Past a NUL in both, only the lengths count.
                if x == 0 {
                    break;
                }
            }
            a.len().cmp(&b.len())
        }
        Collation::Rtrim => trim_spaces(a).cmp(trim_spaces(b)),
    }
}

/// The text `NOCASE` compares byte by byte. Past a NUL, it compares only the
/// whole texts' lengths.
fn before_nul(text: &[u8]) -> &[u8] {
    let end = text.iter().position(|&b| b == 0).unwrap_or(text.len());
    &text[..end]
}

fn trim_spaces(text: &[u8]) -> &[u8] {
    let end = text.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    &text[..end]
}

/// Text bytes as a collation sees them: NOCASE folds ASCII letters only and
/// replaces what follows a NUL with the text's length, and RTRIM drops
/// trailing spaces.
fn fold(text: &[u8], collation: Collation) -> Box<[u8]> {
    match collation {
        Collation::NoCase => {
            let compared = before_nul(text);
            let mut key = compared.to_ascii_lowercase();
            if compared.len() < text.len() {
                key.push(0);
                key.extend(text.len().to_le_bytes());
            }
            key.into()
        }
        Collation::Rtrim => trim_spaces(text).into(),
        Collation::Binary => text.into(),
    }
}

/// A value reduced to what SQLite's equality sees under a collation: two
/// values compare equal exactly when their keys are equal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum EqKey {
    Null,
    Int(i64),
    /// A real with a fraction, or outside the integer range, by its bits.
    Real(u64),
    Text(Box<[u8]>),
    Blob(Box<[u8]>),
}

pub(crate) fn eq_key(value: ValueRef<'_>, collation: Collation) -> EqKey {
    match value {
        ValueRef::Null => EqKey::Null,
        ValueRef::Integer(i) => EqKey::Int(i),
        ValueRef::Real(r) => {
            if r.fract() == 0.0
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&r)
            {
                EqKey::Int(r as i64)
            } else {
                EqKey::Real(r.to_bits())
            }
        }
        ValueRef::Text(text) => EqKey::Text(fold(text, collation)),
        ValueRef::Blob(bytes) => EqKey::Blob(bytes.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values at the edges SQLite's comparison treats specially.
    fn edge_values() -> Vec<Value> {
        let mut values: Vec<Value> = [0, 1, -1, 1 << 53, (1 << 53) + 1, i64::MAX, i64::MIN]
            .into_iter()
            .map(Value::Integer)
            .collect();
        values.extend(
            [
                0.0,
                -0.0,
                0.5,
                1.0,
                -1.0,
                2.5,
                9_007_199_254_740_992.0,
                9_007_199_254_740_994.0,
                9.223_372_036_854_776e18,
                -9.223_372_036_854_776e18,
                1e300,
                -1e300,
            ]
            .map(Value::Real),
        );
        values.extend(
            [
                "", "a", "A", "b", "B", "a ", "a  ", "ab", "Ab", " a", "a\t", "é", "É", "1", "\0",
                "\0\0", "a\0", "A\0", "a\0b", "A\0C", "a\0bc", "a\0 ", "a\u{1}", "ab\0",
            ]
            .map(|t| Value::Text(t.to_owned())),
        );
        values.extend([&b""[..], b"\0", b"a", b"A", b"a\0"].map(|b| Value::Blob(b.to_vec())));
        values
    }

    #[test]
    fn compare_orders_every_pair_as_sqlite_does() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let values = edge_values();
        for collation in [Collation::Binary, Collation::NoCase, Collation::Rtrim] {
            let name = collation.name();
            let mut statement = conn
                .prepare(&format!(
                    "SELECT ?1 < ?2 COLLATE {name}, ?1 = ?2 COLLATE {name}"
                ))
                .unwrap();
            for a in &values {
                for b in &values {
                    let (less, equal): (bool, bool) = statement
                        .query_row((a, b), |r| Ok((r.get(0)?, r.get(1)?)))
                        .unwrap();
                    let order = compare(a, b, collation);
                    assert_eq!(
                        (order.is_lt(), order.is_eq()),
                        (less, equal),
                        "{a:?} vs {b:?} under {name}"
                    );
                }
            }
        }
    }

    #[test]
    fn null_sorts_before_every_other_value() {
        for value in edge_values() {
            assert_eq!(
                compare(&Value::Null, &value, Collation::Binary),
                Ordering::Less
            );
        }
    }

    #[test]
    fn equal_keys_follow_sqlite_equality() {
        let key = |v: Value, c: Collation| eq_key(ValueRef::from(&v), c);
        assert_eq!(
            key(Value::Real(5.0), Collation::Binary),
            key(Value::Integer(5), Collation::Binary)
        );
        assert_ne!(
            key(Value::Real(9_007_199_254_740_992.0), Collation::Binary),
            key(Value::Integer(9_007_199_254_740_993), Collation::Binary)
        );
        assert_eq!(key(Value::Real(-0.0), Collation::Binary), EqKey::Int(0));
        assert_eq!(
            key(Value::Text("ABC".into()), Collation::NoCase),
            key(Value::Text("abc".into()), Collation::NoCase)
        );
        assert_ne!(
            key(Value::Text("ABC".into()), Collation::Binary),
            key(Value::Text("abc".into()), Collation::Binary)
        );
        assert_eq!(
            key(Value::Text("abc  ".into()), Collation::Rtrim),
            key(Value::Text("abc".into()), Collation::Rtrim)
        );
        assert_ne!(
            key(Value::Text("1".into()), Collation::Binary),
            key(Value::Integer(1), Collation::Binary)
        );
    }

    #[test]
    fn declared_types_map_to_sqlite_affinities() {
        for (declared, affinity) in [
            ("INTEGER", Affinity::Integer),
            ("BIGINT", Affinity::Integer),
            ("VARCHAR(10)", Affinity::Text),
            ("CLOB", Affinity::Text),
            ("", Affinity::Blob),
            ("BLOB", Affinity::Blob),
            ("DOUBLE PRECISION", Affinity::Real),
            ("FLOATING POINT", Affinity::Integer),
            ("DECIMAL(10,5)", Affinity::Numeric),
            ("STRING", Affinity::Numeric),
        ] {
            assert_eq!(
                Affinity::from_declared(declared, false),
                affinity,
                "{declared}"
            );
        }
        assert_eq!(Affinity::from_declared("ANY", true), Affinity::Blob);
        assert_eq!(Affinity::from_declared("ANY", false), Affinity::Numeric);
    }
}
