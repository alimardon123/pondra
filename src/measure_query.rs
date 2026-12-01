//! The one writer of a measures query (semantic layer S1-7c): names in, SQL out. A view, its measures, the columns to
//! break them down by, a condition, an order and a limit become
//! `SELECT by…, MEASURE(m) AS m FROM view [WHERE …] [GROUP BY by…] [ORDER BY …] [LIMIT n]`.
//!
//! Every door asks this one: SQL's `pondra.measures(…)` (a tree pass of the semantic extension puts the query in its
//! place), MCP's `measures` tool (which answers the query beside its rows), the shell's `pondra measures`, and Python's
//! and JavaScript's `db.measures(…)`, which send the SQL call. The query is planned as any other, so a name the view
//! hasn't is refused there, by name.

use crate::codes::coded;
use anyhow::Result;
use serde_json::Value;

/// What a measures query asks: the view as SQL names it (`crm.sales`); its measures and columns each by its name as
/// `pondra.parts` lists it (`revenue`, `Net Margin`); a condition as SQL; an order as `name [ASC|DESC]`.
#[derive(Debug, Default, PartialEq)]
pub struct Ask {
    pub view: String,
    pub measures: Vec<String>,
    pub by: Vec<String>,
    pub filter: Option<String>,
    pub order: Vec<String>,
    pub limit: Option<i64>,
}

/// How a call is written, for refusals.
pub const FORM: &str = "pondra.measures('view', ['measure', …] [, by => ['column', …]] [, where => 'condition'] [, order => ['name DESC', …]] [, limit => n])";

/// The query `a` asks for.
pub fn sql(a: &Ask) -> Result<String> {
    let view = crate::text::parts(&a.view);
    if view.is_empty() || view.len() > 3 {
        return Err(coded("42601", format!("pondra.measures: the view is a name, as SQL writes it (sales, crm.sales), not {:?}: {FORM}", a.view)));
    }
    if a.measures.is_empty() {
        return Err(coded("42601", format!("pondra.measures: name at least one measure: {FORM}")));
    }
    let view = view.iter().map(|p| ident(p)).collect::<Vec<_>>().join(".");
    let measures = a.measures.iter().map(|m| one("measure", m).map(|m| format!("MEASURE({m}) AS {m}"))).collect::<Result<Vec<_>>>()?;
    let by = a.by.iter().map(|b| one("by", b)).collect::<Result<Vec<_>>>()?;
    let order = a.order.iter().map(|o| ordered(o)).collect::<Result<Vec<_>>>()?;
    let mut out = format!("SELECT {} FROM {view}", by.iter().cloned().chain(measures).collect::<Vec<_>>().join(", "));
    if let Some(w) = a.filter.as_deref().map(str::trim).filter(|w| !w.is_empty()) {
        out.push_str(&format!(" WHERE {w}"));
    }
    if !by.is_empty() {
        out.push_str(&format!(" GROUP BY {}", by.join(", ")));
    }
    if !order.is_empty() {
        out.push_str(&format!(" ORDER BY {}", order.join(", ")));
    }
    match a.limit {
        Some(n) if n < 1 => return Err(coded("22023", format!("pondra.measures: limit is 1 or more, not {n}"))),
        Some(n) => out.push_str(&format!(" LIMIT {n}")),
        None => {}
    }
    Ok(out)
}

/// One of the view's columns, by its name as `pondra.parts` lists it (`Net Margin`, `region`), as SQL reads it back:
/// bare when it can be, else quoted (`ident`).
fn one(what: &str, name: &str) -> Result<String> {
    match name.trim().is_empty() {
        true => Err(coded("42601", format!("pondra.measures: each {what} is one of the view's columns, by its name: {FORM}"))),
        false => Ok(ident(name.trim())),
    }
}

/// A name as SQL reads it back: bare when plain and no word SQL keeps for itself there, quoted otherwise.
fn ident(n: &str) -> String {
    use datafusion::sql::sqlparser::keywords::RESERVED_FOR_COLUMN_ALIAS;
    static BARE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"^[a-z_][a-z0-9_]*$").expect("a regex"));
    let reserved = RESERVED_FOR_COLUMN_ALIAS.iter().any(|k| k.to_string().eq_ignore_ascii_case(n));
    if BARE.is_match(n) && !reserved { n.to_string() } else { format!("\"{}\"", n.replace('"', "\"\"")) }
}

/// `name [ASC|DESC]` as ORDER BY takes it.
fn ordered(o: &str) -> Result<String> {
    let t = o.trim();
    let (name, way) = match t.rsplit_once(char::is_whitespace) {
        Some((n, w)) if w.eq_ignore_ascii_case("asc") || w.eq_ignore_ascii_case("desc") => (n.trim(), format!(" {}", w.to_uppercase())),
        _ => (t, String::new()),
    };
    Ok(format!("{}{way}", one("order", name)?))
}

impl Ask {
    /// An ask from a tool's JSON arguments (MCP): `view`, `measures` and `by` (a name or a list of names), `where`,
    /// `order` (a name or a list) and `limit`.
    pub fn of_json(args: &Value) -> Result<Ask> {
        let names = |k: &str| -> Result<Vec<String>> {
            match &args[k] {
                Value::Null => Ok(vec![]),
                Value::String(s) => Ok(vec![s.clone()]),
                Value::Array(a) => a.iter().map(|v| v.as_str().map(str::to_string).ok_or_else(|| coded("22023", format!("measures: {k} is a list of names, not {v}")))).collect(),
                v => Err(coded("22023", format!("measures: {k} is a name or a list of names, not {v}"))),
            }
        };
        let text = |k: &str| -> Result<Option<String>> {
            match &args[k] {
                Value::Null => Ok(None),
                Value::String(s) => Ok(Some(s.clone())),
                v => Err(coded("22023", format!("measures: {k} is text, not {v}"))),
            }
        };
        let limit = match &args["limit"] {
            Value::Null => None,
            v => Some(v.as_i64().ok_or_else(|| coded("22023", format!("measures: limit is a whole number, not {v}")))?),
        };
        let view = text("view")?.ok_or_else(|| coded("22023", "measures takes view: the view with measures, as SQL names it (sales, crm.sales)"))?;
        Ok(Ask { view, measures: names("measures")?, by: names("by")?, filter: text("where")?, order: names("order")?, limit })
    }

    /// An ask from SQL's call: the view and the measures by position (or `measures =>`), then `by =>`, `where =>`,
    /// `order =>` and `limit =>`. A list is `['a', 'b']`, or one name alone.
    pub fn of_call(args: &[datafusion::sql::sqlparser::ast::FunctionArg]) -> Result<Ask> {
        use datafusion::sql::sqlparser::ast::{Expr, UnaryOperator, Value as V};
        let bad = |what: &str, e: &Expr| coded("22023", format!("pondra.measures: {what}, not {e}: {FORM}"));
        let text = |what: &str, e: &Expr| match e {
            Expr::Value(v) => match &v.value {
                V::SingleQuotedString(s) => Ok(s.clone()),
                _ => Err(bad(what, e)),
            },
            _ => Err(bad(what, e)),
        };
        let names = |what: &str, e: &Expr| match e {
            Expr::Array(a) => a.elem.iter().map(|x| text(what, x)).collect::<Result<Vec<_>>>(),
            _ => Ok(vec![text(what, e)?]),
        };
        let a = crate::text::args("pondra.measures", args).map_err(|e| coded("42601", format!("{e:#}: {FORM}")))?;
        let mut ask = Ask::default();
        match a.given[..] {
            [v] => ask.view = text("the view is its name in quotes", v)?,
            [v, m] => (ask.view, ask.measures) = (text("the view is its name in quotes", v)?, names("the measures are a name or a list of names", m)?),
            _ => return Err(coded("42601", format!("pondra.measures takes a view and its measures, then the rest by name: {FORM}"))),
        }
        for (n, e) in &a.named {
            match n.as_str() {
                "measures" if ask.measures.is_empty() => ask.measures = names("measures => is a name or a list of names", e)?,
                "by" => ask.by = names("by => is a column's name or a list of them", e)?,
                "where" => ask.filter = Some(text("where => is a condition, as text", e)?),
                "order" => ask.order = names("order => is 'name [DESC]' or a list of them", e)?,
                "limit" => {
                    let n = match e {
                        Expr::Value(v) => match &v.value { V::Number(n, _) => n.parse::<i64>().ok(), _ => None },
                        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => match &**expr { Expr::Value(v) => match &v.value { V::Number(n, _) => n.parse::<i64>().ok().map(|n| -n), _ => None }, _ => None },
                        _ => None,
                    };
                    ask.limit = Some(n.ok_or_else(|| bad("limit => is a whole number", e))?);
                }
                other => return Err(coded("42883", format!("pondra.measures has no argument {other}: {FORM}"))),
            }
        }
        Ok(ask)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(view: &str, measures: &[&str], by: &[&str]) -> Ask {
        Ask { view: view.into(), measures: measures.iter().map(|s| s.to_string()).collect(), by: by.iter().map(|s| s.to_string()).collect(), ..Ask::default() }
    }

    /// Names come out as SQL reads them back: bare when they can be, quoted when not; the parts in their order.
    #[test]
    fn a_query_from_names() {
        let mut a = ask("Crm.Sales", &["revenue", "Net Margin"], &["region", "order"]); // (the view as SQL names it; a column by its name)
        assert_eq!(sql(&a).unwrap(), "SELECT region, \"order\", MEASURE(revenue) AS revenue, MEASURE(\"Net Margin\") AS \"Net Margin\" FROM crm.sales GROUP BY region, \"order\"");
        (a.filter, a.order, a.limit) = (Some(" status = 'paid' ".into()), vec!["revenue desc".into(), "region".into()], Some(10));
        assert!(sql(&a).unwrap().ends_with(" FROM crm.sales WHERE status = 'paid' GROUP BY region, \"order\" ORDER BY revenue DESC, region LIMIT 10"));
        assert_eq!(sql(&ask("sales", &["revenue"], &[])).unwrap(), "SELECT MEASURE(revenue) AS revenue FROM sales");
    }

    /// Refused by name, with the call's form: no measure, a column with no name, a limit below 1.
    #[test]
    fn refused_by_name() {
        assert!(sql(&ask("sales", &[], &[])).unwrap_err().to_string().contains("at least one measure"));
        assert!(sql(&ask("sales", &["revenue"], &[" "])).unwrap_err().to_string().contains("each by is one of the view's columns"));
        assert!(sql(&Ask { limit: Some(0), ..ask("sales", &["revenue"], &[]) }).unwrap_err().to_string().contains("limit is 1 or more"));
    }

    /// JSON's arguments and SQL's call ask the same.
    #[test]
    fn json_and_sql_ask_the_same() {
        let want = Ask { filter: Some("status = 'paid'".into()), order: vec!["revenue DESC".into()], limit: Some(5), ..ask("sales", &["revenue"], &["region"]) };
        let json = serde_json::json!({"view": "sales", "measures": "revenue", "by": ["region"], "where": "status = 'paid'", "order": ["revenue DESC"], "limit": 5});
        assert_eq!(Ask::of_json(&json).unwrap(), want);
        let parsed = crate::expander::parse_query("SELECT * FROM pondra.measures('sales', ['revenue'], by => 'region', where => 'status = ''paid''', order => ['revenue DESC'], limit => 5)").unwrap();
        let datafusion::sql::sqlparser::ast::SetExpr::Select(s) = &*parsed.body else { panic!("a select") };
        let datafusion::sql::sqlparser::ast::TableFactor::Table { args: Some(args), .. } = &s.from[0].relation else { panic!("a call") };
        assert_eq!(Ask::of_call(&args.args).unwrap(), want);
    }
}
