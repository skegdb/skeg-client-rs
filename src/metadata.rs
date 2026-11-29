//! Metadata a filtered search can select on, and typed filters over it.
//!
//! skeg 0.8 indexes a vector's payload as `field=value` tokens separated by
//! whitespace: a value that parses as an `i64` is an integer, any other is a
//! keyword. [`Metadata`] is a flat map of field names to [`Value`]s, encoded
//! so the server reads back exactly that map, and so every name and value can
//! also be written in a FILTER.
//!
//! Refused rather than altered: empty names or values, Unicode whitespace,
//! the filter's delimiters `( ) , = < >`, the filter's words `AND OR NOT IN
//! BETWEEN EXISTS` in any case, and a keyword the server would read as an
//! integer (use [`Value::Int`]). There is no quoting or escaping: the server
//! decodes none.

use std::collections::BTreeMap;
use std::fmt;

/// One metadata value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Keyword(String),
    Int(i64),
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Keyword(s.to_owned())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::Keyword(s)
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}

/// Field name to value. Ordered, so the encoding is deterministic.
pub type Metadata = BTreeMap<String, Value>;

/// Why a name or value cannot be carried.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{what} {token:?}: {why}")]
pub struct InvalidToken {
    pub what: &'static str,
    pub token: String,
    pub why: &'static str,
}

const DELIMITERS: &[char] = &['(', ')', ',', '=', '<', '>'];
const RESERVED: &[&str] = &["AND", "OR", "NOT", "IN", "BETWEEN", "EXISTS"];

/// What the server's `str::parse::<i64>` gives for `s`.
#[must_use]
pub fn as_i64(s: &str) -> Option<i64> {
    s.parse::<i64>().ok()
}

fn invalid(what: &'static str, token: &str, why: &'static str) -> InvalidToken {
    InvalidToken {
        what,
        token: token.to_owned(),
        why,
    }
}

/// `s` is one token the payload parser and the filter grammar both keep whole.
///
/// # Errors
///
/// [`InvalidToken`] naming `what` when it is not.
pub fn check_token(what: &'static str, s: &str) -> Result<(), InvalidToken> {
    if s.is_empty() {
        return Err(invalid(what, s, "empty"));
    }
    if s.chars()
        .any(|c| c.is_whitespace() || DELIMITERS.contains(&c))
    {
        return Err(invalid(
            what,
            s,
            "a character the grammar cannot carry; skeg has no escaping",
        ));
    }
    if RESERVED.iter().any(|r| s.eq_ignore_ascii_case(r)) {
        return Err(invalid(what, s, "a reserved word of the filter grammar"));
    }
    Ok(())
}

/// The token for one value.
///
/// # Errors
///
/// [`InvalidToken`] for a keyword that is not one token, or that the server
/// would read as an integer.
pub fn value_token(v: &Value) -> Result<String, InvalidToken> {
    match v {
        Value::Int(n) => Ok(n.to_string()),
        Value::Keyword(s) => {
            check_token("metadata value", s)?;
            if as_i64(s).is_some() {
                return Err(invalid(
                    "metadata value",
                    s,
                    "the server reads it as an integer; use Value::Int",
                ));
            }
            Ok(s.clone())
        }
    }
}

/// The payload for `metadata`: `name=value` joined by one space, in the map's
/// order (byte order of the names).
///
/// # Errors
///
/// [`InvalidToken`] for the first name or value that cannot be carried.
pub fn encode(metadata: &Metadata) -> Result<Vec<u8>, InvalidToken> {
    let mut out = Vec::new();
    for (name, v) in metadata {
        check_token("metadata field name", name)?;
        if !out.is_empty() {
            out.push(b' ');
        }
        out.extend_from_slice(name.as_bytes());
        out.push(b'=');
        out.extend_from_slice(value_token(v)?.as_bytes());
    }
    Ok(out)
}

/// The fields the server indexes for `blob`, as it reads them: tokens without
/// `=` or with an empty name are skipped, the first `=` splits, an `i64` is an
/// integer. A repeated name keeps its last value here, while the server
/// indexes every one; [`encode`] never repeats a name. Not UTF-8: none.
#[must_use]
pub fn decode(blob: &[u8]) -> Metadata {
    let Ok(text) = std::str::from_utf8(blob) else {
        return Metadata::new();
    };
    text.split_whitespace()
        .filter_map(|tok| tok.split_once('='))
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| {
            (
                k.to_owned(),
                as_i64(v).map_or_else(|| Value::Keyword(v.to_owned()), Value::Int),
            )
        })
        .collect()
}

/// A FILTER clause, as the text sent. Built by the functions below, which
/// check every name and value with the metadata rules; `&`, `|` and `!`
/// combine filters, each operand parenthesised.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Filter(String);

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Filter {
    /// The clause as written, unchecked: for a filter the builders cannot
    /// express. Sent as it is.
    #[must_use]
    pub fn raw(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::BitAnd for Filter {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self(format!("({}) AND ({})", self.0, rhs.0))
    }
}

impl std::ops::BitOr for Filter {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(format!("({}) OR ({})", self.0, rhs.0))
    }
}

impl std::ops::Not for Filter {
    type Output = Self;
    fn not(self) -> Self {
        Self(format!("NOT ({})", self.0))
    }
}

fn field(name: &str) -> Result<&str, InvalidToken> {
    check_token("filter field name", name)?;
    Ok(name)
}

fn op(name: &str, op: &str, v: &Value) -> Result<Filter, InvalidToken> {
    Ok(Filter(format!("{} {op} {}", field(name)?, value_token(v)?)))
}

/// `name = v`.
///
/// # Errors
///
/// [`InvalidToken`] when the name or the value cannot be carried.
pub fn eq(name: &str, v: impl Into<Value>) -> Result<Filter, InvalidToken> {
    op(name, "=", &v.into())
}

/// `name > v`. # Errors: as [`eq`].
pub fn gt(name: &str, v: impl Into<Value>) -> Result<Filter, InvalidToken> {
    op(name, ">", &v.into())
}

/// `name >= v`. # Errors: as [`eq`].
pub fn ge(name: &str, v: impl Into<Value>) -> Result<Filter, InvalidToken> {
    op(name, ">=", &v.into())
}

/// `name < v`. # Errors: as [`eq`].
pub fn lt(name: &str, v: impl Into<Value>) -> Result<Filter, InvalidToken> {
    op(name, "<", &v.into())
}

/// `name <= v`. # Errors: as [`eq`].
pub fn le(name: &str, v: impl Into<Value>) -> Result<Filter, InvalidToken> {
    op(name, "<=", &v.into())
}

/// `name BETWEEN lo AND hi`, both included. # Errors: as [`eq`].
pub fn between(
    name: &str,
    lo: impl Into<Value>,
    hi: impl Into<Value>,
) -> Result<Filter, InvalidToken> {
    Ok(Filter(format!(
        "{} BETWEEN {} AND {}",
        field(name)?,
        value_token(&lo.into())?,
        value_token(&hi.into())?
    )))
}

/// `name IN (v, ...)`, at least one value. # Errors: as [`eq`], or none given.
pub fn in_<V: Into<Value>>(
    name: &str,
    values: impl IntoIterator<Item = V>,
) -> Result<Filter, InvalidToken> {
    let tokens = values
        .into_iter()
        .map(|v| value_token(&v.into()))
        .collect::<Result<Vec<_>, _>>()?;
    if tokens.is_empty() {
        return Err(invalid("filter IN", name, "needs at least one value"));
    }
    Ok(Filter(format!(
        "{} IN ({})",
        field(name)?,
        tokens.join(", ")
    )))
}

/// `name EXISTS`. # Errors: as [`eq`].
pub fn exists(name: &str) -> Result<Filter, InvalidToken> {
    Ok(Filter(format!("{} EXISTS", field(name)?)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(pairs: &[(&str, Value)]) -> Metadata {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    #[test]
    fn fields_sorted_one_space() {
        let m = meta(&[
            ("year", Value::Int(-2024)),
            ("lang", "en".into()),
            ("chapter", Value::Int(3)),
        ]);
        assert_eq!(encode(&m).unwrap(), b"chapter=3 lang=en year=-2024");
        assert_eq!(decode(&encode(&m).unwrap()), m);
    }

    #[test]
    fn i64_bounds_round_trip() {
        for n in [i64::MIN, -1, 0, 1, i64::MAX] {
            let m = meta(&[("n", Value::Int(n))]);
            assert_eq!(decode(&encode(&m).unwrap()), m);
        }
    }

    #[test]
    fn unsafe_tokens_are_refused() {
        for bad in [
            "",
            "a b",
            "a\tb",
            "a\u{a0}b",
            "a\u{2028}b",
            "a\u{3000}b",
            "a(b",
            "a)b",
            "a,b",
            "a=b",
            "a<b",
            "a>b",
            "and",
            "Or",
            "EXISTS",
        ] {
            assert!(
                encode(&meta(&[("f", bad.into())])).is_err(),
                "value {bad:?}"
            );
            assert!(encode(&meta(&[(bad, "x".into())])).is_err(), "name {bad:?}");
        }
        for ok in ["android", "index", "x-y", "a.b", "_", "-", "+"] {
            assert_eq!(
                encode(&meta(&[("f", ok.into())])).unwrap(),
                format!("f={ok}").into_bytes()
            );
        }
    }

    #[test]
    fn a_keyword_the_server_reads_as_i64_is_ambiguous() {
        let long_zero = format!("{}7", "0".repeat(4999));
        for s in [
            "0",
            "7",
            "-7",
            "+7",
            "007",
            "-0",
            &i64::MAX.to_string(),
            &i64::MIN.to_string(),
            &long_zero,
        ] {
            let e = encode(&meta(&[("f", s.into())])).unwrap_err();
            assert!(e.why.contains("integer"), "{s}: {e}");
        }
        let long = "1".repeat(5000);
        for s in [
            "9223372036854775808",
            "1_000",
            "1e3",
            "0x10",
            "1.0",
            "\u{661}",
            "--1",
            &long,
        ] {
            let m = meta(&[("f", s.into())]);
            assert_eq!(decode(&encode(&m).unwrap()), m, "{s}");
        }
    }

    #[test]
    fn decode_follows_the_server() {
        assert_eq!(
            decode(b"a=1 b=x junk =v c=d=e"),
            meta(&[("a", Value::Int(1)), ("b", "x".into()), ("c", "d=e".into())])
        );
        assert_eq!(decode(b"\xff a=1"), Metadata::new());
    }

    #[test]
    fn filters_are_built_on_the_same_domain() {
        let f = (eq("a", 1).unwrap() & eq("b", "x").unwrap()) | !exists("c").unwrap();
        assert_eq!(f.as_str(), "((a = 1) AND (b = x)) OR (NOT (c EXISTS))");
        assert_eq!(
            in_("lang", ["en", "it"]).unwrap().as_str(),
            "lang IN (en, it)"
        );
        assert_eq!(
            between("y", 2000, 2024).unwrap().as_str(),
            "y BETWEEN 2000 AND 2024"
        );
        assert_eq!(ge("n", 0).unwrap().as_str(), "n >= 0");
        assert!(eq("lang", "a b").is_err());
        assert!(eq("lang", "12").is_err());
        assert!(eq("a b", "x").is_err());
        assert!(in_::<&str>("lang", []).is_err());
    }
}
