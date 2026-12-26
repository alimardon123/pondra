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
        let a = crate::text::own_args("pondra.measures", args).map_err(|e| coded("42601", format!("{e:#}: {FORM}")))?;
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

/// What a call for the rows behind a number asks: the view and one of its measures (or, empty, each of them), or a query
/// that selects, filters, joins and groups and one of its aggregate columns (or, empty, each). A tool's JSON adds the
/// cell (each dimension's value, by the dimension's name; None is NULL, else the value as SQL), a condition on the view's
/// columns as SQL, and a limit: SQL's call writes those as its WHERE and LIMIT (`call`).
#[derive(Debug, Default, PartialEq)]
pub struct Behind {
    pub view: String,
    pub query: Option<String>,
    /// Empty: each measure (each aggregate column of a query).
    pub measure: String,
    pub cell: Vec<(String, Option<String>)>,
    pub filter: Option<String>,
    pub limit: Option<i64>,
}

/// How a call for the rows behind is written, for refusals.
pub const BEHIND: &str = "pondra.rows_behind(view.measure), the measure last after the view's name as FROM writes it (sales.revenue, crm.sales.revenue), or pondra.rows_behind(view.*) for each of its measures; for a query that selects, filters, joins and groups, WITH q AS (SELECT … GROUP BY …) SELECT * FROM pondra.rows_behind(q.column), or q.* for each; its rows are filtered with WHERE and cut with LIMIT";

impl Behind {
    /// An ask from a tool's JSON arguments (MCP): `view` and `measure`, or `query` (and `measure`, one of its columns);
    /// `cell` (an object of each dimension's value), `where` and `limit`.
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
            v => match v.as_i64() {
                Some(n) if n >= 1 => Some(n),
                Some(n) => return Err(coded("22023", format!("rows_behind: limit is 1 or more, not {n}"))),
                None => return Err(coded("22023", format!("rows_behind: limit is a whole number, not {v}"))),
            },
        };
        let query = text("query")?;
        let (view, measure) = match (text("view")?, text("measure")?, &query) {
            (Some(_), _, Some(_)) => return Err(coded("22023", "rows_behind takes view or query, not both")),
            (Some(v), m, None) => (v, m.unwrap_or_default()),
            (None, m, Some(_)) => (String::new(), m.unwrap_or_default()),
            (None, _, None) => return Err(coded("22023", "rows_behind takes view (the view with measures, as SQL names it) and measure (one of its measures; none: each), or query (a query that selects, filters, joins and groups)")),
        };
        Ok(Behind { view, query, measure, cell, filter: text("where")?, limit })
    }

    /// What SQL's call names, as the parts of its name: `sales.revenue` (or `'sales.revenue'`) is `["sales", "revenue"]`.
    /// It takes that name alone: its rows are filtered with WHERE and cut with LIMIT, as any table's.
    pub fn named(args: &[datafusion::sql::sqlparser::ast::FunctionArg]) -> Result<Vec<String>> {
        use datafusion::sql::sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, Value as V};
        let one = |e: &Expr| -> Result<Vec<String>> {
            match e {
                Expr::Identifier(i) => Ok(vec![crate::text::ident(i)]),
                Expr::CompoundIdentifier(p) => Ok(p.iter().map(crate::text::ident).collect()),
                Expr::Value(v) => match &v.value {
                    V::SingleQuotedString(s) => {
                        let (name, each) = match s.trim().strip_suffix(".*") {
                            Some(head) => (head, true),
                            None => (s.trim(), false),
                        };
                        let parsed = datafusion::sql::sqlparser::parser::Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {})
                            .try_with_sql(name)
                            .and_then(|mut p| p.parse_object_name(false))
                            .map_err(|e| coded("42601", format!("pondra.rows_behind: '{s}' is a name, as SQL writes it ({e}): {BEHIND}")))?;
                        let mut parts: Vec<String> = parsed.0.iter().filter_map(|p| p.as_ident()).map(crate::text::ident).collect();
                        if each {
                            parts.push("*".into());
                        }
                        Ok(parts)
                    }
                    _ => Err(coded("42601", format!("pondra.rows_behind takes a name, not {e}: {BEHIND}"))),
                },
                _ => Err(coded("42601", format!("pondra.rows_behind takes a name, not {e}: {BEHIND}"))),
            }
        };
        let mut given = vec![];
        for a in args {
            match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => given.push(Ok(e)),
                FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(n)) => given.push(Err(n)),
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    return Err(coded("42601", format!("pondra.rows_behind takes a view's name before .*: pondra.rows_behind(sales.*) gives the rows behind each of its measures; {BEHIND}")));
                }
                FunctionArg::Named { name, .. } | FunctionArg::ExprNamed { name: Expr::Identifier(name), .. } => {
                    let n = crate::text::ident(name);
                    let instead = match n.as_str() {
                        "cell" | "where" => "filter its rows with WHERE after the call (WHERE region = 'north')",
                        "limit" => "cut its rows with LIMIT after the call",
                        "query" => "name the query with WITH q AS (…) and call pondra.rows_behind(q.column)",
                        "measure" => "name the measure after the view or query: pondra.rows_behind(sales.revenue)",
                        _ => "it takes one name",
                    };
                    return Err(coded("42883", format!("pondra.rows_behind has no argument {n}: {instead}")));
                }
                _ => return Err(coded("42601", format!("pondra.rows_behind takes one name: {BEHIND}"))),
            }
        }
        match &given[..] {
            [Ok(e)] => one(*e),
            // `sales.*`: each of the view's measures, as `SELECT sales.*` is each of its columns
            [Err(n)] => Ok(n.0.iter().filter_map(|p| p.as_ident()).map(crate::text::ident).chain(["*".to_string()]).collect()),
            [] => Err(coded("42601", format!("pondra.rows_behind takes one name: {BEHIND}"))),
            _ => Err(coded("42601", format!("pondra.rows_behind takes one name, the measure after its view (sales.revenue), not {} arguments: {BEHIND}", given.len()))),
        }
    }

    /// The SQL that asks this (MCP's `rows_behind` runs it): `SELECT * FROM pondra.rows_behind(view.measure) WHERE
    /// <the cell> AND (<the condition>) LIMIT n`, or with `WITH q AS (<the query>)` before it, naming `q.column`.
    pub fn call(&self) -> String {
        let mut conditions: Vec<String> = self.cell.iter().map(|(k, v)| match v {
            Some(v) => format!("{} = {v}", ident(k)),
            None => format!("{} IS NULL", ident(k)),
        }).collect();
        if let Some(w) = self.filter.as_deref().map(str::trim).filter(|w| !w.is_empty()) {
            conditions.push(format!("({w})"));
        }
        let mut tail = String::new();
        if !conditions.is_empty() {
            tail.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
        }
        if let Some(n) = self.limit {
            tail.push_str(&format!(" LIMIT {n}"));
        }
        // the measure is the name's last part; `.*` is each measure
        let column = if self.measure.is_empty() { ".*".to_string() } else { format!(".{}", ident(&self.measure)) };
        match &self.query {
            None => format!("SELECT * FROM pondra.rows_behind({}{column}){tail}", self.view),
            Some(q) => {
                // (a name the query doesn't read: the WITH query is in scope inside it too)
                let name = ["q", "asked", "q_asked", "pondra_asked"].into_iter().find(|n| !crate::text::mentions(q, n)).unwrap_or("pondra_asked");
                format!("WITH {name} AS ({}) SELECT * FROM pondra.rows_behind({name}{column}){tail}", q.trim().trim_end_matches(';'))
            }
        }
    }
}

/// A cell's value from JSON, as SQL writes it: text quoted, a number, TRUE or FALSE; None for null.
fn literal(v: &Value) -> Result<Option<String>> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(format!("'{}'", s.replace('\'', "''")))),
        Value::Number(n) => Ok(Some(n.to_string())),
        Value::Bool(b) => Ok(Some(if *b { "TRUE" } else { "FALSE" }.to_string())),
        Value::Object(o) if o.contains_key("sql") => Ok(Some(crate::routines::written_in(v)?)), // (a number's digits, as sent)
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

    /// The rows behind: JSON's arguments become SQL's call, the measure named after its view and the cell, condition and
    /// limit its WHERE and LIMIT; SQL's call names one thing, and an argument of the old form says what to write.
    #[test]
    fn behind_from_json_and_sql() {
        let want = Behind { view: "sales".into(), measure: "revenue".into(), cell: vec![("region".into(), Some("'north'".into())), ("day".into(), None), ("n".into(), Some("3".into()))], filter: Some("status = 'paid'".into()), limit: Some(5), query: None };
        let json = serde_json::json!({"view": "sales", "measure": "revenue", "cell": {"region": "north", "day": null, "n": 3}, "where": "status = 'paid'", "limit": 5});
        assert_eq!(Behind::of_json(&json).unwrap(), want);
        assert_eq!(want.call(), "SELECT * FROM pondra.rows_behind(sales.revenue) WHERE region = 'north' AND day IS NULL AND n = 3 AND (status = 'paid') LIMIT 5");
        let digits = Behind::of_json(&serde_json::json!({"view": "sales", "measure": "revenue", "cell": {"n": {"sql": "1234567890123456.78"}}})).unwrap();
        assert!(digits.call().contains("WHERE n = 1234567890123456.78"), "{}", digits.call()); // (a cell's number keeps its digits, as sent)
        let named = |sql: &str| {
            let parsed = crate::expander::parse_query(sql).unwrap();
            let datafusion::sql::sqlparser::ast::SetExpr::Select(s) = &*parsed.body else { panic!("a select") };
            let datafusion::sql::sqlparser::ast::TableFactor::Table { args: Some(args), .. } = &s.from[0].relation else { panic!("a call") };
            Behind::named(&args.args)
        };
        assert_eq!(named(&want.call()).unwrap(), ["sales", "revenue"]);
        assert_eq!(named("SELECT * FROM pondra.rows_behind(crm.\"Sales\".revenue)").unwrap(), ["crm", "Sales", "revenue"]);
        assert_eq!(named("SELECT * FROM pondra.rows_behind('crm.sales.revenue')").unwrap(), ["crm", "sales", "revenue"]);
        assert_eq!(named("SELECT * FROM pondra.rows_behind(sales)").unwrap(), ["sales"]);
        assert_eq!(named("SELECT * FROM pondra.rows_behind(crm.sales.*)").unwrap(), ["crm", "sales", "*"]);
        assert_eq!(named("SELECT * FROM pondra.rows_behind('crm.sales.*')").unwrap(), ["crm", "sales", "*"]);
        let refused = |sql: &str| named(sql).unwrap_err().to_string();
        assert!(refused("SELECT * FROM pondra.rows_behind('sales', 'revenue')").contains("takes one name, the measure after its view (sales.revenue)"));
        assert!(refused("SELECT * FROM pondra.rows_behind(sales.revenue, cell => {'region': 'north'})").contains("no argument cell: filter its rows with WHERE"));
        assert!(refused("SELECT * FROM pondra.rows_behind(query => 'SELECT 1')").contains("name the query with WITH q AS (…)"));
        assert!(refused("SELECT * FROM pondra.rows_behind()").contains("takes one name"));
        assert!(refused("SELECT * FROM pondra.rows_behind(1)").contains("takes a name, not 1"));
        assert!(refused("SELECT * FROM pondra.rows_behind(*)").contains("pondra.rows_behind(sales.*)"));
        assert!(Behind::of_json(&serde_json::json!({"view": "sales", "measure": "revenue", "cell": ["north"]})).unwrap_err().to_string().contains("cell is an object"));
        assert!(Behind::of_json(&serde_json::json!({"view": "sales", "measure": "revenue", "limit": 0})).unwrap_err().to_string().contains("limit is 1 or more"));
        // a query instead of a view: named with WITH, its column after it, or each of its columns
        let asked = Behind { query: Some("SELECT region, sum(amount) AS revenue FROM orders GROUP BY region".into()), cell: vec![("region".into(), Some("'north'".into()))], ..Behind::default() };
        let json = serde_json::json!({"query": "SELECT region, sum(amount) AS revenue FROM orders GROUP BY region", "cell": {"region": "north"}});
        assert_eq!(Behind::of_json(&json).unwrap(), asked);
        assert_eq!(asked.call(), "WITH q AS (SELECT region, sum(amount) AS revenue FROM orders GROUP BY region) SELECT * FROM pondra.rows_behind(q.*) WHERE region = 'north'");
        let one = Behind { query: Some("SELECT q, sum(amount) AS revenue FROM orders GROUP BY q;".into()), measure: "revenue".into(), ..Behind::default() };
        assert_eq!(one.call(), "WITH asked AS (SELECT q, sum(amount) AS revenue FROM orders GROUP BY q) SELECT * FROM pondra.rows_behind(asked.revenue)");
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
