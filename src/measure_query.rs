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
pub(crate) fn ident(n: &str) -> String {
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
        use datafusion::sql::sqlparser::ast::{Expr, Value as V};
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
                "limit" => ask.limit = Some(whole(e).ok_or_else(|| bad("limit => is a whole number", e))?),
                other => return Err(coded("42883", format!("pondra.measures has no argument {other}: {FORM}"))),
            }
        }
        Ok(ask)
    }
}

// The rows behind a number (S1-9): what `pondra.rows_behind(…)` asks. The semantic extension writes its query from the
// view's definition (`behind.rs`); here is only what is asked, from SQL's call or a tool's JSON.

/// What a call for the rows behind a number asks: the view and one of its measures, or a query that selects, filters,
/// joins and groups and (when it has more than one) one of its aggregate columns; the cell (each dimension's value, by
/// the dimension's name; None is NULL, else the value as SQL), a condition on the view's columns as SQL, and a limit.
#[derive(Debug, Default, PartialEq)]
pub struct Behind {
    pub view: String,
    pub query: Option<String>,
    /// Empty with a query: each of its aggregate columns.
    pub measure: String,
    pub cell: Vec<(String, Option<String>)>,
    pub filter: Option<String>,
    pub limit: Option<i64>,
}

/// How a call for the rows behind is written, for refusals.
pub const BEHIND: &str = "pondra.rows_behind('view', 'measure' [, cell => {'column': value, …}] [, where => 'condition'] [, limit => n]), or pondra.rows_behind(query => 'SELECT … GROUP BY …' [, measure => 'column'] [, cell => …] [, where => …] [, limit => n])";

impl Behind {
    /// An ask from a tool's JSON arguments (MCP): `view`, `measure`, `cell` (an object of each dimension's value),
    /// `where` and `limit`.
    pub fn of_json(args: &Value) -> Result<Behind> {
        let text = |k: &str| -> Result<Option<String>> {
            match &args[k] {
                Value::Null => Ok(None),
                Value::String(s) => Ok(Some(s.clone())),
                v => Err(coded("22023", format!("rows_behind: {k} is text, not {v}"))),
            }
        };
        let cell = match &args["cell"] {
            Value::Null => vec![],
            Value::Object(o) => o.iter().map(|(k, v)| Ok((k.clone(), literal(v)?))).collect::<Result<Vec<_>>>()?,
            v => return Err(coded("22023", format!("rows_behind: cell is an object of each column's value ({{\"region\": \"north\"}}), not {v}"))),
        };
        let limit = match &args["limit"] {
            Value::Null => None,
            v => Some(v.as_i64().ok_or_else(|| coded("22023", format!("rows_behind: limit is a whole number, not {v}")))?),
        };
        let query = text("query")?;
        let (view, measure) = match (text("view")?, text("measure")?, &query) {
            (Some(_), _, Some(_)) => return Err(coded("22023", "rows_behind takes view or query, not both")),
            (Some(v), Some(m), None) => (v, m),
            (None, m, Some(_)) => (String::new(), m.unwrap_or_default()),
            (Some(_), None, None) => return Err(coded("22023", "rows_behind takes measure: the measure whose rows are asked, by its name")),
            (None, _, None) => return Err(coded("22023", "rows_behind takes view and measure (the view with measures, as SQL names it, and one of its measures), or query (a query that selects, filters, joins and groups)")),
        };
        Ok(Behind { view, query, measure, cell, filter: text("where")?, limit })
    }

    /// An ask from SQL's call: the view and the measure by position (the cell may be third), then `cell =>`, `where =>`
    /// and `limit =>`. The cell is `{'column': value, …}`.
    pub fn of_call(args: &[datafusion::sql::sqlparser::ast::FunctionArg]) -> Result<Behind> {
        use datafusion::sql::sqlparser::ast::{Expr, Value as V};
        let bad = |what: &str, e: &Expr| coded("22023", format!("pondra.rows_behind: {what}, not {e}: {BEHIND}"));
        let text = |what: &str, e: &Expr| match e {
            Expr::Value(v) => match &v.value {
                V::SingleQuotedString(s) => Ok(s.clone()),
                _ => Err(bad(what, e)),
            },
            _ => Err(bad(what, e)),
        };
        let cell = |e: &Expr| match e {
            Expr::Dictionary(fields) => Ok(fields.iter().map(|f| (f.key.value.clone(), sql_value(&f.value))).collect::<Vec<_>>()),
            _ => Err(bad("cell => is {'column': value, …}", e)),
        };
        let a = crate::text::args("pondra.rows_behind", args).map_err(|e| coded("42601", format!("{e:#}: {BEHIND}")))?;
        let mut ask = Behind::default();
        let asked = a.named.iter().any(|(n, _)| n == "query");
        match a.given[..] {
            [] if asked => {}
            [v, m] if !asked => (ask.view, ask.measure) = (text("the view is its name in quotes", v)?, text("the measure is its name in quotes", m)?),
            [v, m, c] if !asked => (ask.view, ask.measure, ask.cell) = (text("the view is its name in quotes", v)?, text("the measure is its name in quotes", m)?, cell(c)?),
            _ => return Err(coded("42601", format!("pondra.rows_behind takes a view and one of its measures, then the rest by name; or a query, by name: {BEHIND}"))),
        }
        for (n, e) in &a.named {
            match n.as_str() {
                "query" => ask.query = Some(text("query => is a query, as text", e)?),
                "measure" if asked => ask.measure = text("measure => is one of the query's columns, by its name", e)?,
                "cell" if ask.cell.is_empty() => ask.cell = cell(e)?,
                "where" => ask.filter = Some(text("where => is a condition, as text", e)?),
                "limit" => ask.limit = Some(whole(e).ok_or_else(|| bad("limit => is a whole number", e))?),
                other => return Err(coded("42883", format!("pondra.rows_behind has no argument {other}: {BEHIND}"))),
            }
        }
        Ok(ask)
    }
}

impl Behind {
    /// The SQL call that asks this (MCP's `rows_behind` runs it): `SELECT * FROM pondra.rows_behind('view', 'measure',
    /// cell => {'column': value, …}, where => '…', limit => n)`.
    pub fn call(&self) -> String {
        let quote = |s: &str| format!("'{}'", s.replace('\'', "''"));
        let mut out = match &self.query {
            None => format!("SELECT * FROM pondra.rows_behind({}, {}", quote(&self.view), quote(&self.measure)),
            Some(q) if self.measure.is_empty() => format!("SELECT * FROM pondra.rows_behind(query => {}", quote(q)),
            Some(q) => format!("SELECT * FROM pondra.rows_behind(query => {}, measure => {}", quote(q), quote(&self.measure)),
        };
        if !self.cell.is_empty() {
            let fields = self.cell.iter().map(|(k, v)| format!("{}: {}", quote(k), v.as_deref().unwrap_or("NULL"))).collect::<Vec<_>>();
            out.push_str(&format!(", cell => {{{}}}", fields.join(", ")));
        }
        if let Some(w) = &self.filter {
            out.push_str(&format!(", where => {}", quote(w)));
        }
        if let Some(n) = self.limit {
            out.push_str(&format!(", limit => {n}"));
        }
        out.push(')');
        out
    }
}

/// A cell's value from SQL: None for NULL, else as SQL writes it.
fn sql_value(e: &datafusion::sql::sqlparser::ast::Expr) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{Expr, Value as V};
    match e {
        Expr::Value(v) if matches!(v.value, V::Null) => None,
        _ => Some(e.to_string()),
    }
}

/// A cell's value from JSON, as SQL writes it: text quoted, a number, TRUE or FALSE; None for null.
fn literal(v: &Value) -> Result<Option<String>> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(format!("'{}'", s.replace('\'', "''")))),
        Value::Number(n) => Ok(Some(n.to_string())),
        Value::Bool(b) => Ok(Some(if *b { "TRUE" } else { "FALSE" }.to_string())),
        v => Err(coded("22023", format!("rows_behind: a cell's value is text, a number, true, false or null, not {v}"))),
    }
}

/// A whole number as SQL writes it, `-n` too.
fn whole(e: &datafusion::sql::sqlparser::ast::Expr) -> Option<i64> {
    use datafusion::sql::sqlparser::ast::{Expr, UnaryOperator, Value as V};
    match e {
        Expr::Value(v) => match &v.value { V::Number(n, _) => n.parse::<i64>().ok(), _ => None },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => whole(expr).map(|n| -n),
        _ => None,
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

    /// The rows behind: JSON's arguments, SQL's call and the call written back ask the same.
    #[test]
    fn behind_from_json_and_sql() {
        let want = Behind { view: "sales".into(), measure: "revenue".into(), cell: vec![("region".into(), Some("'north'".into())), ("day".into(), None), ("n".into(), Some("3".into()))], filter: Some("status = 'paid'".into()), limit: Some(5), query: None };
        let json = serde_json::json!({"view": "sales", "measure": "revenue", "cell": {"region": "north", "day": null, "n": 3}, "where": "status = 'paid'", "limit": 5});
        assert_eq!(Behind::of_json(&json).unwrap(), want);
        let call = want.call();
        assert_eq!(call, "SELECT * FROM pondra.rows_behind('sales', 'revenue', cell => {'region': 'north', 'day': NULL, 'n': 3}, where => 'status = ''paid''', limit => 5)");
        let parsed = crate::expander::parse_query(&call).unwrap();
        let datafusion::sql::sqlparser::ast::SetExpr::Select(s) = &*parsed.body else { panic!("a select") };
        let datafusion::sql::sqlparser::ast::TableFactor::Table { args: Some(args), .. } = &s.from[0].relation else { panic!("a call") };
        assert_eq!(Behind::of_call(&args.args).unwrap(), want);
        assert!(Behind::of_json(&serde_json::json!({"view": "sales", "measure": "revenue", "cell": ["north"]})).unwrap_err().to_string().contains("cell is an object"));
        assert!(Behind::of_call(&args.args[..1]).unwrap_err().to_string().contains("takes a view and one of its measures"));
        // a query instead of a view: by name, with its column when it has more than one
        let asked = Behind { query: Some("SELECT region, sum(amount) AS revenue FROM orders GROUP BY region".into()), cell: vec![("region".into(), Some("'north'".into()))], ..Behind::default() };
        let json = serde_json::json!({"query": "SELECT region, sum(amount) AS revenue FROM orders GROUP BY region", "cell": {"region": "north"}});
        assert_eq!(Behind::of_json(&json).unwrap(), asked);
        assert_eq!(asked.call(), "SELECT * FROM pondra.rows_behind(query => 'SELECT region, sum(amount) AS revenue FROM orders GROUP BY region', cell => {'region': 'north'})");
        let parsed = crate::expander::parse_query(&asked.call()).unwrap();
        let datafusion::sql::sqlparser::ast::SetExpr::Select(s) = &*parsed.body else { panic!("a select") };
        let datafusion::sql::sqlparser::ast::TableFactor::Table { args: Some(args), .. } = &s.from[0].relation else { panic!("a call") };
        assert_eq!(Behind::of_call(&args.args).unwrap(), asked);
        assert!(Behind::of_json(&serde_json::json!({"view": "sales", "query": "SELECT 1"})).unwrap_err().to_string().contains("view or query, not both"));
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
