//! A long list written out in a statement, `ARRAY[1, 2, …]`, as the one text its type reads: `CAST('{1,2,…}' AS BIGINT[])`.
//!
//! DataFusion plans each item of `make_array(…)` as an expression of its own (its name, its type, every rule over it), which for the
//! lists a bulk write sends (`FROM unnest($1::int[], $2::text[])`, a thousand values each) took four fifths of the statement. The
//! cast is one constant, read whole. Both are the same list: its items' type is the one `make_array` finds.

use datafusion::sql::sqlparser::ast::{self, Expr, Value};
use std::fmt::Write;

/// The longest list whose items are planned each: in a shorter one they are few, and what reads a statement's tree sees them.
const FEW: usize = 16;

/// The list of `items`, where it is a long one of plain values, all of one kind (numbers, booleans, dates, NULLs …). None for any
/// other, and for one of strings, whose items a value beside the list may read as its type (`quoted::Beside`): `alone`.
pub(crate) fn one_text(items: &[Expr]) -> Option<Expr> { written(items.iter()).filter(|(_, of)| !matches!(of, ast::DataType::Text)).map(|(text, of)| cast(text, of)) }

/// `e`, a list that nothing beside it reads (one cast to a type, or that `unnest` makes rows of), as `one_text`: one of strings too,
/// written as an array or as the call `friendly::arrays` makes of one.
pub(crate) fn alone(e: &mut Expr) {
    let made = match e {
        Expr::Nested(inner) => return alone(inner),
        Expr::Array(a) => written(a.elem.iter()),
        Expr::Function(f) if crate::text::object(&f.name) == "make_array" => match &f.args {
            ast::FunctionArguments::List(list) if list.args.len() > FEW => list.args.iter().map(plain).collect::<Option<Vec<_>>>().and_then(|items| written(items.into_iter())),
            _ => None,
        },
        _ => None,
    };
    if let Some((text, of)) = made {
        *e = cast(text, of);
    }
}

fn plain(a: &ast::FunctionArg) -> Option<&Expr> {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

fn cast(text: String, of: ast::DataType) -> Expr {
    crate::text::cast(Expr::value(Value::SingleQuotedString(text)), ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(Box::new(of), None)))
}

/// Postgres's text of the list (`{1,NULL,3}`), and its items' type.
fn written<'a>(items: impl ExactSizeIterator<Item = &'a Expr>) -> Option<(String, ast::DataType)> {
    if items.len() <= FEW {
        return None;
    }
    let mut text = String::with_capacity(items.len() * 8);
    let mut of = None;
    for (i, e) in items.enumerate() {
        text.push(if i == 0 { '{' } else { ',' });
        if let Some(kind) = item(e, false, &mut text)? {
            of = Some(match of {
                None => kind,
                Some(of) => one(of, kind)?,
            });
        }
    }
    text.push('}');
    Some((text, of?.named()?))
}

/// The type of one item. A decimal's is its digits before the point and after it: a list's has the most of each.
#[derive(PartialEq)]
enum Kind {
    Named(ast::DataType),
    Decimal(u64, u64),
}

impl Kind {
    fn named(self) -> Option<ast::DataType> {
        match self {
            Kind::Named(t) => Some(t),
            Kind::Decimal(whole, part) => (whole + part <= 38).then(|| ast::DataType::Decimal(ast::ExactNumberInfo::PrecisionAndScale(whole + part, part as i64))),
        }
    }
}

fn one(a: Kind, b: Kind) -> Option<Kind> {
    match (a, b) {
        (Kind::Decimal(a, b), Kind::Decimal(c, d)) => Some(Kind::Decimal(a.max(c), b.max(d))),
        (a, b) => (a == b).then_some(a),
    }
}

/// `e`'s text as an item of the list, put at the end of `text`, and its type: none for a NULL. None where `e` is no plain value.
fn item(e: &Expr, negative: bool, text: &mut String) -> Option<Option<Kind>> {
    use ast::DataType as T;
    Some(Some(match e {
        Expr::Nested(e) => return item(e, negative, text),
        Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } if !negative => match &**expr {
            Expr::Value(v) if matches!(v.value, Value::Number(..)) => return item(expr, true, text),
            _ => return None,
        },
        Expr::Value(v) => match &v.value {
            Value::Null => {
                text.push_str("NULL");
                return Some(None);
            }
            Value::Boolean(b) => {
                text.push_str(if *b { "t" } else { "f" });
                Kind::Named(T::Boolean)
            }
            Value::Number(n, false) => {
                let sign = if negative { "-" } else { "" };
                write!(text, "{sign}{n}").ok()?;
                let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
                match n.split_once('.') {
                    None if digits(n) && n.parse::<i64>().is_ok() => Kind::Named(T::BigInt(None)),
                    Some((whole, part)) if digits(whole) && digits(part) => Kind::Decimal(whole.trim_start_matches('0').len() as u64, part.len() as u64),
                    _ => return None,
                }
            }
            Value::SingleQuotedString(s) => {
                crate::casts::array_quoted(s, text);
                Kind::Named(T::Text)
            }
            _ => return None,
        },
        Expr::TypedString(typed) if matches!(typed.data_type, T::Date | T::Time(..) | T::Timestamp(..)) => {
            crate::casts::array_quoted(crate::untyped::text_of(&typed.value.value)?, text);
            Kind::Named(typed.data_type.clone())
        }
        // (a whole numeric of the Postgres door's, `pg_values::exact`)
        Expr::Cast { kind: ast::CastKind::Cast, expr, data_type: T::Decimal(ast::ExactNumberInfo::PrecisionAndScale(p, 0)), format: None, .. } => match item(expr, false, text)? {
            Some(Kind::Named(T::BigInt(None))) => Kind::Decimal(*p, 0),
            _ => return None,
        },
        _ => return None,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `items`, written over until the list is a long one: as `alone` writes it, and whether `one_text` does.
    fn long(items: &str) -> (String, bool) {
        let list = vec![items; FEW + 1].join(", ");
        let mut e = crate::expander::parse_expr(&format!("[{list}]")).expect(items);
        let any = matches!(&e, Expr::Array(a) if one_text(&a.elem).is_some());
        alone(&mut e);
        (crate::text::print(&e), any)
    }

    #[test]
    fn a_long_list_of_plain_values_is_the_text_its_type_reads() {
        for (items, one, of) in [
            ("1", "1", "BIGINT"),
            ("NULL, -2, (3), (-4)", "NULL,-2,3,-4", "BIGINT"),
            ("1.5, -10.25, 0.125", "1.5,-10.25,0.125", "DECIMAL(5,3)"),
            ("2.5, CAST(100 AS DECIMAL(3, 0))", "2.5,100", "DECIMAL(4,1)"),
            ("true, NULL, false", "t,NULL,f", "BOOLEAN"),
            ("DATE '2024-01-02'", "2024-01-02", "DATE"),
            ("TIMESTAMP '2024-01-02 03:04:05'", "\"2024-01-02 03:04:05\"", "TIMESTAMP"),
        ] {
            assert_eq!(long(items), (format!("CAST('{{{}}}' AS {of}[])", vec![one; FEW + 1].join(",")), true), "{items}");
        }
        // (strings, only where nothing beside the list reads them as another type)
        assert_eq!(long("'a', 'it''s', 'x,y', '', 'NULL'"), (format!("CAST('{{{}}}' AS TEXT[])", vec![r#"a,it''s,"x,y","","NULL""#; FEW + 1].join(",")), false));
    }

    #[test]
    fn any_other_list_is_left_as_it_is() {
        for items in ["1, 2.5", "1, 'a'", "a", "1 + 1", "NULL", "9223372036854775808", "DATE '2024-01-02', 'x'", "[1]", "1e3", "CAST(1 AS INT)", "99999999999999999999999999999999999999.5, 0.25"] {
            let (text, any) = long(items);
            assert!(!text.starts_with("CAST('{") && !any, "{items}: {text}");
        }
        let mut few = crate::expander::parse_expr(&format!("[{}]", vec!["1"; FEW].join(", "))).unwrap();
        alone(&mut few);
        assert!(matches!(few, Expr::Array(_)), "{few}");
    }
}
