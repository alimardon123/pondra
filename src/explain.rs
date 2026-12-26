//! EXPLAIN's answer, the same on a node and a page: each operator's expected rows in place of DataFusion's statistics,
//! and each table of files named as SQL named it (`ext_names::readable`).
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Is `sql` an EXPLAIN (its first word, past any comments)?
pub fn asked(sql: &str) -> bool {
    crate::text::first_word(sql).get(..7).is_some_and(|w| w.eq_ignore_ascii_case("explain"))
}

/// The query of a plain `EXPLAIN ANALYZE <query>` (no VERBOSE, FORMAT or options): the one an EXPLAIN ANALYZE spreads
/// over the members as the query alone would, answering what each member's steps ran (`spmd::query`, step 11.2). None
/// for anything else, which runs here as it always has. Read from `tree`, its parse, where its caller hands one down (a
/// door's query: `App::query_front`), else from its text.
pub fn analyzed(sql: &str, tree: Option<&crate::context::Parsed>) -> Option<String> { explained_query(sql, tree, true) }

/// The query of a plain `EXPLAIN <query>` (no ANALYZE, VERBOSE, FORMAT or options): the one `App::choice` says where
/// it would run on a cluster (E1). None for anything else.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn plain(sql: &str, tree: Option<&crate::context::Parsed>) -> Option<String> { explained_query(sql, tree, false) }

/// The query of an `EXPLAIN` (`analyze`: of an `EXPLAIN ANALYZE`) with no options, from `tree` or from its text. Its first
/// word is looked at first, with nothing made: a door asks of every statement (the Postgres door's `response`).
fn explained_query(sql: &str, tree: Option<&crate::context::Parsed>, analyze: bool) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{DescribeAlias, Statement};
    let words: &[&str] = if analyze { &["EXPLAIN", "ANALYZE"] } else { &["EXPLAIN"] };
    if !asked(sql) || !crate::text::begins(&crate::text::first_words(sql, words.len()), words) {
        return None;
    }
    let read;
    let stmts = match tree {
        Some(tree) => (**tree).as_ref().ok()?, // (only looked at: not copied)
        None => {
            read = crate::parsed::read(sql).ok()?; // (as the front reads it: our own forms and the dialects' hooks too)
            &read
        }
    };
    let [Statement::Explain { describe_alias: DescribeAlias::Explain, analyze: ran, verbose: false, query_plan: false, estimate: false, statement, format: None, options: None }] = &stmts[..] else { return None };
    if *ran != analyze || !matches!(**statement, Statement::Query(_)) {
        return None;
    }
    // (past its words, each whole as `first_words` read them: `EXPLAIN` and `ANALYZE` are seven letters each)
    let past = &crate::text::first_word(sql)[7..];
    let inner = match analyze {
        true => crate::text::first_word(&crate::text::first_word(past)[7..]),
        false => crate::text::first_word(past),
    };
    Some(inner.trim_end().trim_end_matches(';').trim_end().to_string())
}

/// `batches` with `rows` (`where`, `guard`, `stage n`: `Choice::rows`) appended as rows of DataFusion's two text columns, the
/// answer of an EXPLAIN. Any other shape is returned as it was.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn with_rows(mut batches: Vec<RecordBatch>, rows: &[(String, String)]) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(schema) = batches.first().map(|b| b.schema()) else { return Ok(batches) };
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let texts = schema.fields().iter().all(|f| f.data_type() == &DataType::Utf8);
    if names != ["plan_type", "plan"] || !texts || rows.is_empty() {
        return Ok(batches);
    }
    let first: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
    let second: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
    let cols = vec![Arc::new(StringArray::from(first)) as ArrayRef, Arc::new(StringArray::from(second)) as ArrayRef];
    batches.push(RecordBatch::try_new(schema.clone(), cols)?);
    Ok(batches)
}

/// When `sql` is an EXPLAIN, asks DataFusion for each operator's statistics, which `expected` makes readable. Postgres's
/// JSON has no place for them, so it is left as DataFusion gives it.
pub fn prepare(ctx: &SessionContext, sql: &str) {
    if asked(sql) && !sql.to_lowercase().contains("pgjson") {
        ctx.state_ref().write().config_mut().options_mut().explain.show_statistics = true;
    }
}

/// A plan's text with each operator's estimate as `expected_rows=n` before its metrics, in place of
/// DataFusion's `statistics=[…]` (its every column's range and bytes, too long to read): `EXPLAIN`'s
/// physical plans, `EXPLAIN ANALYZE`'s and the plans kept here. An operator nothing is known about
/// shows none.
pub fn expected(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let Some(at) = line.rfind(", statistics=[Rows=") else {
            out.push_str(line);
            continue;
        };
        let (head, stats) = (&line[..at], &line[at + ", statistics=[Rows=".len()..]);
        let rows = stats.split(',').next().unwrap_or("");
        let rows = rows.strip_prefix("Exact(").or_else(|| rows.strip_prefix("Inexact(")).and_then(|r| r.strip_suffix(')'));
        let (op, metrics) = head.find(", metrics=[").map_or((head, ""), |m| head.split_at(m));
        out.push_str(op);
        if let Some(rows) = rows {
            out.push_str(if op.contains(':') { ", " } else { ": " });
            out.push_str("expected_rows=");
            out.push_str(rows);
        }
        out.push_str(metrics);
        out.push_str(if line.ends_with('\n') { "\n" } else { "" });
    }
    out
}

/// An EXPLAIN's rows as they are read: the `plan` column with each operator's estimate (`expected`), and every text
/// column with each table of files named as SQL named it (`readable`).
pub fn answered(batches: Vec<RecordBatch>) -> anyhow::Result<Vec<RecordBatch>> {
    batches.into_iter().map(|b| {
        let schema = b.schema();
        let columns: Vec<ArrayRef> = b.columns().iter().zip(schema.fields()).map(|(c, f)| match c.data_type() {
            DataType::Utf8 => {
                let plan = f.name() == "plan";
                Arc::new(c.as_string::<i32>().iter().map(|t| t.map(|t| shown(t, plan))).collect::<StringArray>()) as ArrayRef
            }
            _ => c.clone(),
        }).collect();
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }).collect()
}

/// The one column of Postgres's EXPLAIN: its text's (a plain EXPLAIN on the Postgres door, `in_postgres_shape`), or of type
/// json (its FORMAT JSON, `in_postgres_json`).
#[cfg_attr(not(feature = "doors"), allow(dead_code))]
pub fn postgres_columns(json: bool) -> SchemaRef {
    let marks = json.then(|| (crate::column_types::MARK.to_string(), "json".to_string()));
    Arc::new(Schema::new(vec![Field::new("QUERY PLAN", DataType::Utf8, false).with_metadata(marks.into_iter().collect())]))
}

/// What an EXPLAIN in Postgres's shape is of: a query, of these columns, or a write, by its line (`explain_writes::said`).
#[cfg_attr(not(feature = "doors"), allow(dead_code))]
pub enum Over<'a> {
    Query(&'a Schema),
    Write(&'a str),
}

/// A plain EXPLAIN's answer (DataFusion's two text columns, made readable: `answered`) as Postgres's text EXPLAIN is, the
/// Postgres door's format entry: one `QUERY PLAN` column, a row a line, the physical plan first, its top operator's line
/// ending in `(cost=0.00..R rows=R width=W)`, the shape tools read (postgres_fdw's remote estimates read that line). R is
/// the rows that operator expects (`expected`), 1000 where nothing is known (Postgres's guess for a function's rows), and
/// the cost is R too: we have no costs. W is the bytes of a row of `columns`, the query's (`width`). Every other row
/// follows, its first line said as `kind: text` (the logical plan; where a cluster would run it, `with_rows`), as Postgres
/// says its own lines after its plan. A write's plan stands under a line of its own that says what it writes (`Over::Write`). HTTP, Flight and MCP keep DataFusion's shape. Any other shape is returned as it was.
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the Postgres door's: a page has none)
pub fn in_postgres_shape(batches: Vec<RecordBatch>, over: Over) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(schema) = batches.first().map(|b| b.schema()) else { return Ok(batches) };
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    if names != ["plan_type", "plan"] || !schema.fields().iter().all(|f| f.data_type() == &DataType::Utf8) {
        return Ok(batches);
    }
    let mut rows: Vec<(&str, &str)> = batches.iter().flat_map(|b| {
        let (kinds, plans) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
        (0..b.num_rows()).map(move |i| (kinds.value(i), plans.value(i)))
    }).collect();
    // (the physical plan first, else the first row: a plain EXPLAIN always has one, but no answer is left without a top line)
    if let Some(at) = rows.iter().position(|r| r.0 == "physical_plan") {
        let plan = rows.remove(at);
        rows.insert(0, plan);
    }
    let mut lines: Vec<String> = Vec::new();
    for (i, (kind, text)) in rows.into_iter().enumerate() {
        let mut each = text.lines().filter(|l| !l.trim().is_empty());
        let first = each.next().unwrap_or_default();
        let line = match i {
            0 => {
                let (op, expects) = rows_apart(first);
                let cost = |of: &str, rows: u64, width: usize| format!("{of}  (cost=0.00..{0}.00 rows={rows} width={width})", expects.unwrap_or(1000));
                match over {
                    Over::Query(columns) => cost(&op, expects.unwrap_or(1000), width(columns)),
                    Over::Write(what) => {
                        lines.push(cost(what, 0, 0)); // (Postgres's numbers for a write that returns nothing)
                        first.to_string()
                    }
                }
            }
            _ => format!("{kind}: {first}"),
        };
        lines.push(line);
        lines.extend(each.map(str::to_string));
    }
    let column = Arc::new(StringArray::from(lines)) as ArrayRef;
    Ok(vec![RecordBatch::try_new(postgres_columns(false), vec![column])?])
}

/// A plan line's operator and the rows it expects, apart: `expected` wrote them `, expected_rows=n` (or `: expected_rows=n`
/// where the operator says nothing else), which leaves the line.
fn rows_apart(line: &str) -> (String, Option<u64>) {
    const SAID: &str = "expected_rows=";
    let Some(at) = line.rfind(SAID) else { return (line.to_string(), None) };
    let digits = line[at + SAID.len()..].bytes().take_while(u8::is_ascii_digit).count();
    let Ok(rows) = line[at + SAID.len()..][..digits].parse() else { return (line.to_string(), None) };
    let head = line[..at].trim_end_matches([' ', ',', ':']);
    (format!("{head}{}", &line[at + SAID.len() + digits..]), Some(rows))
}

/// An EXPLAIN as the Postgres door runs and answers it (`of_postgres`).
#[cfg(feature = "doors")]
pub struct Asked {
    /// The EXPLAIN as every door reads it.
    pub text: String,
    /// The query it explains, where its answer has Postgres's shape (`plain`).
    pub query: Option<String>,
    /// The line of the write it explains, `Update on t` (`explain_writes::said`), whose answer has that shape too.
    pub write: Option<String>,
    /// Is that shape FORMAT JSON's?
    pub json: bool,
    /// May its `$1`, `$2`… have no value: GENERIC_PLAN's, an EXECUTE's NULLs (`set::explains`)?
    pub open: bool,
}

/// `sql`, an EXPLAIN (`asked`), as the Postgres door reads one. The options of a FORMAT that is Postgres's own (text, json)
/// are read here, each of them one Postgres has: what a plan here has nothing to say of (BUFFERS, SETTINGS) asks nothing. An
/// `EXECUTE p(…)` is the statement it runs (`executes`). What is left is an EXPLAIN every door takes.
#[cfg(feature = "doors")]
pub fn of_postgres(sql: &str, executes: impl FnOnce(&str) -> anyhow::Result<String>) -> anyhow::Result<Asked> {
    use crate::codes::coded;
    let mut rest = crate::text::first_word(&crate::text::first_word(sql)[7..]);
    let (mut head, mut json, mut open) = (None, false, false);
    if let Some((options, past)) = options(rest) {
        rest = past;
        if options.iter().any(|(name, value)| name == "format" && !["indent", "tree", "pgjson", "graphviz"].contains(&value.as_str())) {
            let mut analyze = false;
            for (name, value) in &options {
                let on = !["false", "off", "0"].contains(&value.as_str());
                match (name.as_str(), value.as_str()) {
                    ("format", "text") => json = false,
                    ("format", "json") => json = true,
                    ("format", "xml" | "yaml") => return Err(coded("0A000", format!("EXPLAIN (FORMAT {value}) isn't given here: use FORMAT JSON or FORMAT TEXT"))),
                    ("format", _) => return Err(coded("22023", format!("unrecognized value for EXPLAIN option \"format\": \"{value}\""))),
                    ("analyze", _) => analyze = on,
                    ("generic_plan", _) => open = on,
                    ("verbose" | "costs" | "settings" | "buffers" | "wal" | "timing" | "summary", _) => {}
                    _ => return Err(coded("42601", format!("unrecognized EXPLAIN option \"{name}\""))),
                }
            }
            if analyze && json {
                return Err(coded("0A000", "EXPLAIN (ANALYZE, FORMAT JSON) isn't given here: use EXPLAIN ANALYZE for what its run took, as text, or EXPLAIN (FORMAT JSON) for its plan"));
            }
            head = Some(if analyze { "EXPLAIN ANALYZE " } else { "EXPLAIN " });
        }
    } else {
        for word in ["ANALYZE", "VERBOSE"] {
            if crate::text::begins(&crate::text::first_words(rest, 1), &[word]) {
                rest = crate::text::first_word(&rest[word.len()..]);
            }
        }
    }
    let head = head.unwrap_or(&sql[..sql.len() - rest.len()]); // (its words as they were sent)
    let text = match crate::text::begins(&crate::text::first_words(rest, 1), &["EXECUTE"]) {
        true => {
            open = true;
            format!("{head}{}", executes(rest)?)
        }
        false => format!("{head}{rest}"),
    };
    let (query, write) = match crate::explain_writes::said(&text) {
        Some(crate::explain_writes::Said::Query(made)) => (Some(made), None),
        Some(crate::explain_writes::Said::Write(line)) => (None, Some(line)),
        None => (plain(&text, None), None),
    };
    if json && query.is_none() && write.is_none() {
        return Err(coded("0A000", "EXPLAIN (FORMAT JSON) takes a query, or an INSERT, an UPDATE, a DELETE or a MERGE: give it one of them"));
    }
    Ok(Asked { text, query, write, json, open })
}

/// The options of an EXPLAIN's `(…)`, `past` its first word, each with its value in lower case (`on` where it has none), and
/// the text after them. None where it has none.
#[cfg(feature = "doors")]
fn options(past: &str) -> Option<(Vec<(String, String)>, &str)> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    if !past.starts_with('(') {
        return None;
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(past).ok()?;
    let options = crate::parsed::next_options(&mut p).ok()?; // (`EXPLAIN (SELECT a FROM t)` is none: a query in brackets)
    let value = |o: Option<datafusion::sql::sqlparser::ast::Expr>| o.map_or("on".to_string(), |v| crate::text::print(&v).trim_matches(['\'', '"']).to_lowercase());
    let options = options.into_iter().map(|o| (o.name.value.to_lowercase(), value(o.arg))).collect();
    Some((options, &past[crate::runs::offset(past, p.peek_token_ref().span.start)..]))
}

/// Postgres's `EXPLAIN (FORMAT JSON)`: one row, a list of one object whose `Plan` is the plan's top step (`step`). `plan` is
/// the query's, planned in `state`; under a `write` (`Update on t`) it is the plan of the rows that takes, whose own step says what
/// it does and no columns.
#[cfg(feature = "doors")]
pub async fn in_postgres_json(state: &datafusion::execution::SessionState, plan: &datafusion::logical_expr::LogicalPlan, write: Option<&str>) -> anyhow::Result<Vec<RecordBatch>> {
    let under = step(state, &state.optimize(plan)?, write.map(|_| "Outer")).await;
    let top = match write.and_then(|w| w.split_once(" on ")) {
        Some((does, table)) => serde_json::json!({
            "Node Type": "ModifyTable", "Operation": does, "Relation Name": table, "Startup Cost": 0.0, "Total Cost": under["Total Cost"], "Plan Rows": 0, "Plan Width": 0,
            "Plans": [under],
        }),
        None => under,
    };
    let said = serde_json::to_string_pretty(&serde_json::json!([{ "Plan": top }]))?;
    Ok(vec![RecordBatch::try_new(postgres_columns(true), vec![Arc::new(StringArray::from(vec![said])) as ArrayRef])?])
}

/// `plan` as a step of Postgres's JSON plan, `parent` its relationship to the step above: its kind by Postgres's name for it
/// (what a plan viewer draws it by), the rows it is expected to give (`rows`) as its cost too, as `in_postgres_shape` says
/// them, and its columns (`origin`). What only names, picks or filters another step's rows is no step of its own in Postgres,
/// but said on that one, so the first step of a query that joins is its join; and a table of the lake is one Seq Scan, whatever
/// steps read it (`of_the_lake`).
#[cfg(feature = "doors")]
fn step<'a>(state: &'a datafusion::execution::SessionState, plan: &'a datafusion::logical_expr::LogicalPlan, parent: Option<&'static str>) -> futures::future::BoxFuture<'a, serde_json::Value> {
    use datafusion::common::JoinType;
    use datafusion::logical_expr::LogicalPlan as P;
    use serde_json::json;
    Box::pin(async move {
        let (mut at, mut alias, mut filters) = (plan, None, vec![]);
        loop {
            at = match at {
                P::Projection(p) => p.input.as_ref(),
                P::SubqueryAlias(a) if of_the_lake(a) => break,
                P::SubqueryAlias(a) => {
                    alias = Some(a.alias.table());
                    a.input.as_ref()
                }
                P::Filter(f) => {
                    filters.push(expression(&f.predicate));
                    f.input.as_ref()
                }
                _ => break,
            };
        }
        let mut inputs = at.inputs();
        let mut own = vec![]; // (what a step of its kind says besides)
        let kind = match at {
            P::SubqueryAlias(a) => {
                filters.extend(filters_of(a));
                own.extend([("Relation Name", json!(a.alias.table())), ("Alias", json!(alias.unwrap_or(a.alias.table())))]);
                inputs = vec![];
                "Seq Scan".to_string()
            }
            P::TableScan(s) => {
                filters.extend(s.filters.iter().map(expression));
                let table = crate::ext_names::readable(s.table_name.table());
                own.extend([("Relation Name", json!(table)), ("Alias", json!(alias.unwrap_or(&table)))]);
                "Seq Scan".to_string()
            }
            P::Join(j) => {
                // (a right join is the left one of its other side: the step whose columns may be NULL is always the Inner one)
                if matches!(j.join_type, JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark) {
                    inputs.reverse();
                }
                own.push(("Join Type", json!(match j.join_type {
                    JoinType::Inner => "Inner",
                    JoinType::Left | JoinType::Right => "Left",
                    JoinType::Full => "Full",
                    JoinType::LeftAnti | JoinType::RightAnti => "Anti",
                    JoinType::LeftSemi | JoinType::RightSemi | JoinType::LeftMark | JoinType::RightMark => "Semi",
                })));
                if let Some(f) = &j.filter {
                    own.push(("Join Filter", json!(expression(f))));
                }
                let on: Vec<String> = j.on.iter().map(|(l, r)| format!("({} = {})", expression(l), expression(r))).collect();
                match on.is_empty() {
                    true => "Nested Loop".into(),
                    false => {
                        own.push(("Hash Cond", json!(on.join(" AND "))));
                        "Hash Join".into()
                    }
                }
            }
            P::Sort(s) => {
                own.push(("Sort Key", json!(s.expr.iter().map(|by| expression(&by.expr)).collect::<Vec<_>>())));
                "Sort".into()
            }
            P::Aggregate(a) => {
                if !a.group_expr.is_empty() {
                    own.push(("Group Key", json!(a.group_expr.iter().map(expression).collect::<Vec<_>>())));
                }
                "Aggregate".into()
            }
            P::Limit(_) => "Limit".into(),
            P::Window(_) => "WindowAgg".into(),
            P::Union(_) => "Append".into(),
            P::Distinct(_) => "Unique".into(),
            P::Values(_) => "Values Scan".into(),
            P::EmptyRelation(_) => "Result".into(),
            P::RecursiveQuery(_) => "Recursive Union".into(),
            other => other.display().to_string().split([':', ' ', '(']).next().unwrap_or_default().to_string(),
        };
        let rows = rows(state, plan).await;
        let mut said = serde_json::Map::new();
        let mut say = |name: &str, value: serde_json::Value| drop(said.insert(name.into(), value));
        say("Node Type", json!(kind));
        if let Some(parent) = parent {
            say("Parent Relationship", json!(parent));
        }
        for (name, value) in own {
            say(name, value);
        }
        say("Startup Cost", json!(0.0));
        say("Total Cost", json!(rows as f64));
        say("Plan Rows", json!(rows));
        say("Plan Width", json!(width(plan.schema().as_arrow())));
        say("Output", json!((0..plan.schema().fields().len()).map(|i| origin(plan, i)).collect::<Vec<_>>()));
        if !filters.is_empty() {
            say("Filter", json!(filters.join(" AND ")));
        }
        let mut under = vec![];
        for (i, input) in inputs.into_iter().enumerate() {
            let relationship = match at {
                P::Union(_) => "Member",
                _ if i == 0 => "Outer",
                _ => "Inner",
            };
            under.push(step(state, input, Some(relationship)).await);
        }
        if !under.is_empty() {
            say("Plans", json!(under));
        }
        serde_json::Value::Object(said)
    })
}

/// Is `a` a table of the lake, by the name its FROM gives it? The steps below it (its files, its log's tail, which row of a key
/// is its last) read tables with no name (`?table?`), by names of their own (`__tail`), and none of the query's.
#[cfg(feature = "doors")]
fn of_the_lake(a: &datafusion::logical_expr::SubqueryAlias) -> bool {
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::logical_expr::{LogicalPlan as P, UNNAMED_TABLE};
    let own = |name: &str| name == UNNAMED_TABLE || name.starts_with("__");
    let (mut reads, mut named) = (false, own(a.alias.table()));
    let _ = crate::optimize::own_steps_seen(&a.input, &mut |p| {
        match p {
            P::TableScan(s) => (reads, named) = (true, named || s.table_name.table() != UNNAMED_TABLE),
            P::SubqueryAlias(under) => named |= !own(under.alias.table()),
            _ => {}
        }
        Ok(if named { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    reads && !named
}

/// What the steps that read `table`, one of the lake's, keep of its rows by its own columns, each said once by its name.
#[cfg(feature = "doors")]
fn filters_of(table: &datafusion::logical_expr::SubqueryAlias) -> Vec<String> {
    use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
    use datafusion::common::Column;
    use datafusion::logical_expr::{Expr, LogicalPlan as P};
    let mut said = vec![];
    let _ = crate::optimize::own_steps_seen(&table.input, &mut |p| {
        let all = match p {
            P::TableScan(s) => &s.filters[..],
            P::Filter(f) => std::slice::from_ref(&f.predicate),
            _ => &[],
        };
        for e in all.iter().filter(|e| e.column_refs().iter().all(|c| table.schema.has_column_with_unqualified_name(&c.name))) {
            let named = crate::optimize::expr_up(e.clone(), &mut |e| Ok(match e {
                Expr::Column(c) => Transformed::yes(Expr::Column(Column::new(Some(table.alias.clone()), c.name))),
                e => Transformed::no(e),
            }));
            let one = named.map(|e| expression(&e.data)).unwrap_or_default();
            if !one.is_empty() && !said.contains(&one) {
                said.push(one);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    said
}

/// The rows `plan` is expected to give, by the statistics of the plan that would run it; 1000 where nothing is known, as
/// `in_postgres_shape` says.
#[cfg(feature = "doors")]
async fn rows(state: &datafusion::execution::SessionState, plan: &datafusion::logical_expr::LogicalPlan) -> usize {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    let planned = state.query_planner().create_physical_plan(plan, state).await;
    planned.ok().and_then(|p| StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new()).ok()).and_then(|s| s.num_rows.get_value().copied()).unwrap_or(1000)
}

/// Column `i` of `plan` as Postgres's plan says it: the table's column it is, by the name its FROM gives the table (`t.a`),
/// whichever steps passed it on, else the expression that makes it. So a column has one name at every step: sqlx's `query!`
/// finds the answer's columns among those an outer join may leave NULL by it.
#[cfg(feature = "doors")]
fn origin(plan: &datafusion::logical_expr::LogicalPlan, i: usize) -> String {
    use datafusion::common::JoinType;
    use datafusion::logical_expr::{Distinct, Expr, LogicalPlan as P};
    let own = || match plan.schema().qualified_field(i) {
        (Some(table), field) => format!("{}.{}", crate::ext_names::readable(table.table()), field.name()),
        (None, field) => field.name().to_string(),
    };
    match plan {
        P::Projection(p) => match p.expr[i].clone().unalias_nested().data {
            Expr::Column(c) => p.input.schema().maybe_index_of_column(&c).map_or_else(own, |at| origin(&p.input, at)),
            made => expression(&made),
        },
        P::SubqueryAlias(a) if of_the_lake(a) => own(),
        P::SubqueryAlias(a) => {
            let mut under = a.input.as_ref();
            while let P::Filter(f) = under {
                under = f.input.as_ref();
            }
            match under {
                P::TableScan(_) => own(), // (a table's other name)
                _ => origin(&a.input, i),
            }
        }
        P::Filter(_) | P::Sort(_) | P::Limit(_) | P::Distinct(Distinct::All(_)) => origin(plan.inputs()[0], i),
        P::Join(j) => {
            let (first, second) = match j.join_type {
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (&j.left, None),
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (&j.right, None),
                _ => (&j.left, Some(&j.right)),
            };
            match (i.checked_sub(first.schema().fields().len()), second) {
                (None, _) => origin(first, i),
                (Some(i), Some(second)) => origin(second, i),
                (Some(_), None) => own(), // (a mark join's own column)
            }
        }
        _ => own(),
    }
}

/// `e` as SQL (`(t.a > 3)`), or as DataFusion says it where it is no SQL.
#[cfg(feature = "doors")]
fn expression(e: &datafusion::logical_expr::Expr) -> String {
    let said = datafusion::sql::unparser::expr_to_sql(e).map_or_else(|_| e.to_string(), |sql| sql.to_string());
    crate::ext_names::readable(&said)
}

/// The bytes Postgres says a row of `schema` takes (its EXPLAIN's `width`): each fixed-width type's own, and 32 for a value of
/// any other, Postgres's guess for one of unknown length (`get_typavgwidth`).
fn width(schema: &Schema) -> usize {
    schema.fields().iter().map(|f| match f.data_type() {
        DataType::Boolean => 1,
        t => t.primitive_width().unwrap_or(32),
    }).sum()
}

/// An `EXPLAIN ANALYZE`'s answer with two more rows: `Bucket requests`, the requests the query made of the lake's bucket
/// on this node as it ran (`requests.rs`), reads, lists, writes and deletes; and `Bytes read`, the bytes of the lake's
/// files it read, by where they came from (memory, the SSD tier, the bucket), where this node reads the lake through what
/// counts them (`cached`: a folder's files are read as they lie, and "0" said they weren't). Any other EXPLAIN, and an answer not in
/// DataFusion's two columns (Postgres's JSON), is as it was.
pub fn with_requests(mut batches: Vec<RecordBatch>, sql: &str, counts: crate::requests::Counts, cached: bool) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(schema) = batches.first().map(|b| b.schema()) else { return Ok(batches) };
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let texts = schema.fields().iter().all(|f| f.data_type() == &DataType::Utf8);
    if names != ["plan_type", "plan"] || !texts || !crate::text::begins(&crate::text::first_words(sql, 2), &["EXPLAIN", "ANALYZE"]) {
        return Ok(batches);
    }
    let row = |t: &str| Arc::new(StringArray::from(vec![t.to_string()])) as ArrayRef;
    let bytes = (cached || counts.memory + counts.ssd + counts.bucket > 0).then(|| ("Bytes read", counts.said_bytes()));
    for (what, said) in [("Bucket requests", counts.said())].into_iter().chain(bytes) {
        batches.push(RecordBatch::try_new(schema.clone(), vec![row(what), row(&said)])?);
    }
    Ok(batches)
}

/// One text of an EXPLAIN as it is shown: a plan's estimates made readable first, then the files' names.
fn shown(text: &str, plan: bool) -> String {
    let text = if plan { expected(text) } else { text.to_string() };
    crate::ext_names::readable(&text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::sql::sqlparser::{ast::{SetExpr, Statement}, dialect::GenericDialect, parser::Parser};

    /// The `ext:` name SQL gives a file, as the front writes it (`ext_names::table` of its `FROM`).
    fn name_of(url: &str) -> String {
        let Ok(mut stmts) = Parser::parse_sql(&GenericDialect {}, &format!("SELECT * FROM '{url}'")) else { panic!("{url}") };
        let Statement::Query(q) = stmts.remove(0) else { panic!("a query") };
        let SetExpr::Select(s) = *q.body else { panic!("a select") };
        crate::ext_names::table(&s.from[0].relation, &[]).unwrap().unwrap()
    }

    /// EXPLAIN ANALYZE's answer says the query's bucket requests in a row of its own; a plain EXPLAIN's, and one in
    /// another shape, is as it was.
    #[test]
    fn explain_analyze_says_its_bucket_requests() -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("plan_type", DataType::Utf8, false), Field::new("plan", DataType::Utf8, false)]));
        let plan = |t: &str| Arc::new(StringArray::from(vec![t])) as ArrayRef;
        let answer = || RecordBatch::try_new(schema.clone(), vec![plan("Plan with Metrics"), plan("ProjectionExec: …")]).unwrap();
        let counts = crate::requests::Counts { reads: 3, lists: 1, memory: 5, ssd: 6, bucket: 7, ..Default::default() };
        let told = with_requests(vec![answer()], "explain  analyze SELECT 1", counts, false)?; // (a folder's, that read an attached bucket's table)
        assert_eq!(told.len(), 3);
        let shown = |b: &RecordBatch| (b.column(0).as_string::<i32>().value(0).to_string(), b.column(1).as_string::<i32>().value(0).to_string());
        assert_eq!(shown(&told[1]), ("Bucket requests".to_string(), "4 (reads=3, lists=1, writes=0, deletes=0)".to_string()));
        assert_eq!(shown(&told[2]), ("Bytes read".to_string(), "18 (memory=5, ssd=6, bucket=7)".to_string()), "the bytes, by where they came from");
        assert_eq!(with_requests(vec![answer()], "EXPLAIN SELECT 1", counts, true)?.len(), 1, "a plain EXPLAIN ran nothing");
        let none = |cached| with_requests(vec![answer()], "EXPLAIN ANALYZE SELECT 1", Default::default(), cached).map(|rows| rows.len());
        assert_eq!((none(true)?, none(false)?), (3, 2), "no byte of a bucket's files read is said; of a folder's, nothing was counted");
        let json = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("QUERY PLAN", DataType::Utf8, false)])), vec![plan("[]")])?;
        assert_eq!(with_requests(vec![json], "EXPLAIN ANALYZE SELECT 1", counts, true)?.len(), 1, "another shape: as it was");
        assert!(with_requests(vec![], "EXPLAIN ANALYZE SELECT 1", counts, true)?.is_empty());
        Ok(())
    }

    /// `analyzed` as a caller with no parse handed down calls it: from its text.
    fn analyzed(sql: &str) -> Option<String> { super::analyzed(sql, None) }

    /// A plain EXPLAIN ANALYZE of a query gives its query, which spreads as it would alone (step 11.2); any other EXPLAIN
    /// runs here as it did.
    #[test]
    fn a_plain_explain_analyze_gives_its_query() {
        assert_eq!(analyzed("EXPLAIN ANALYZE SELECT count(*) FROM t").as_deref(), Some("SELECT count(*) FROM t"));
        assert_eq!(analyzed("  -- a note\n explain  analyze\n  /* why */ SELECT 1 ; ").as_deref(), Some("SELECT 1"));
        for other in ["EXPLAIN SELECT 1", "EXPLAIN ANALYZE VERBOSE SELECT 1", "EXPLAIN ANALYZE FORMAT JSON SELECT 1", "EXPLAIN ANALYZE INSERT INTO t VALUES (1)", "SELECT 1", "EXPLAIN ANALYZE"] {
            assert_eq!(analyzed(other), None, "{other}");
        }
        // (a door's query: read from the parse handed down, not its text's)
        let verbose = Arc::new(crate::parsed::generic("EXPLAIN ANALYZE VERBOSE SELECT 1"));
        assert_eq!(super::analyzed("EXPLAIN ANALYZE SELECT 1", Some(&verbose)), None);
    }

    /// A plain EXPLAIN gives its query, which E1 says where it would run; with ANALYZE, options or another statement: none.
    #[test]
    fn a_plain_explain_gives_its_query() {
        assert_eq!(super::plain("EXPLAIN SELECT count(*) FROM t", None).as_deref(), Some("SELECT count(*) FROM t"));
        assert_eq!(super::plain("  -- a note\n explain  /* why */ SELECT 1 ; ", None).as_deref(), Some("SELECT 1"));
        for other in ["EXPLAIN ANALYZE SELECT 1", "EXPLAIN VERBOSE SELECT 1", "EXPLAIN (FORMAT JSON) SELECT 1", "EXPLAIN INSERT INTO t VALUES (1)", "SELECT 1"] {
            assert_eq!(super::plain(other, None), None, "{other}");
        }
    }

    /// A plain EXPLAIN's rows go after DataFusion's two columns; an answer of any other shape is as it was.
    #[test]
    fn a_plain_explain_adds_its_rows_after_datafusions() -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("plan_type", DataType::Utf8, false), Field::new("plan", DataType::Utf8, false)]));
        let plan = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["logical_plan"])), Arc::new(StringArray::from(vec!["Projection: 1"]))])?;
        let rows = vec![("where".to_string(), "here: not learned yet".to_string())];
        let out = with_rows(vec![plan], &rows)?;
        assert_eq!(out.len(), 2);
        assert_eq!(out[1].column(0).as_string::<i32>().value(0), "where");
        assert_eq!(out[1].column(1).as_string::<i32>().value(0), "here: not learned yet");
        let json = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("QUERY PLAN", DataType::Utf8, false)])), vec![Arc::new(StringArray::from(vec!["[]"]))])?;
        assert_eq!(with_rows(vec![json], &rows)?.len(), 1);
        Ok(())
    }

    /// On the Postgres door a plain EXPLAIN answers as Postgres's text does: one `QUERY PLAN` column, a row a line, the
    /// physical plan's top line ending in the costs postgres_fdw reads (its `sscanf` from the line's last `(`), and the
    /// other rows after it; an answer of another shape is as it was.
    #[test]
    fn a_plain_explain_in_postgres_shape() -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("plan_type", DataType::Utf8, false), Field::new("plan", DataType::Utf8, false)]));
        let text = |v: Vec<&str>| Arc::new(StringArray::from(v)) as ArrayRef;
        let answer = |physical: &str| -> anyhow::Result<Vec<RecordBatch>> {
            let plans = RecordBatch::try_new(schema.clone(), vec![text(vec!["logical_plan", "physical_plan"]), text(vec!["Projection: t.region\n  TableScan: t", physical])])?;
            let told = RecordBatch::try_new(schema.clone(), vec![text(vec!["where"]), text(vec!["here: not learned yet"])])?;
            Ok(vec![plans, told])
        };
        let columns = Schema::new(vec![Field::new("region", DataType::Utf8, true), Field::new("n", DataType::Int64, false), Field::new("ok", DataType::Boolean, true)]);
        let lines = |out: &[RecordBatch]| -> Vec<String> { out.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().map(|l| l.unwrap().to_string()).collect::<Vec<_>>()).collect() };
        let physical = "ProjectionExec: expr=[region@0 as region], expected_rows=200\n  DataSourceExec: partitions=1, expected_rows=1000\n";
        let out = in_postgres_shape(answer(physical)?, Over::Query(&columns))?;
        assert_eq!(out[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["QUERY PLAN"]);
        assert_eq!(out[0].schema(), postgres_columns(false), "the columns Describe says");
        assert_eq!(lines(&out), [
            "ProjectionExec: expr=[region@0 as region]  (cost=0.00..200.00 rows=200 width=41)", // (32 a text, 8 a BIGINT, 1 a boolean)
            "  DataSourceExec: partitions=1, expected_rows=1000",
            "logical_plan: Projection: t.region",
            "  TableScan: t",
            "where: here: not learned yet",
        ]);
        // (as postgres_fdw's get_remote_estimate reads it: from the first line's last `(`)
        let first = &lines(&out)[0];
        assert_eq!(&first[first.rfind('(').unwrap()..], "(cost=0.00..200.00 rows=200 width=41)");
        // (an operator that says nothing else, and one nothing is known about: Postgres's guess)
        assert_eq!(lines(&in_postgres_shape(answer("CoalescePartitionsExec: expected_rows=3\n")?, Over::Query(&columns))?)[0], "CoalescePartitionsExec  (cost=0.00..3.00 rows=3 width=41)");
        assert_eq!(lines(&in_postgres_shape(answer("CoalescePartitionsExec\n")?, Over::Query(&columns))?)[0], "CoalescePartitionsExec  (cost=0.00..1000.00 rows=1000 width=41)");
        // (a write's line over its plan, whose lines are as they were)
        assert_eq!(lines(&in_postgres_shape(answer("DataSourceExec: partitions=1, expected_rows=7\n")?, Over::Write("Update on t"))?)[..2], [
            "Update on t  (cost=0.00..7.00 rows=0 width=0)",
            "DataSourceExec: partitions=1, expected_rows=7",
        ]);
        let json = RecordBatch::try_new(postgres_columns(false), vec![text(vec!["[]"])])?;
        assert_eq!(lines(&in_postgres_shape(vec![json], Over::Query(&columns))?), ["[]"], "another shape: as it was");
        assert!(in_postgres_shape(vec![], Over::Query(&columns))?.is_empty());
        Ok(())
    }

    /// What only Postgres says of an EXPLAIN, as every door reads it: its FORMAT text or json with the options beside it, and
    /// the statement an EXECUTE runs. Any other EXPLAIN is as it was sent.
    #[cfg(feature = "doors")]
    #[test]
    fn an_explain_of_postgres_is_read_as_every_doors() {
        let read = |sql: &str| of_postgres(sql, |execute| Ok(format!("SELECT * FROM t WHERE a = $1 /* {execute} */"))).map(|a| (a.text, a.query, a.json, a.open));
        let is = |sql: &str, text: &str, query: Option<&str>, json: bool, open: bool| assert_eq!(read(sql).unwrap(), (text.to_string(), query.map(str::to_string), json, open), "{sql}");
        is("explain (format json) SELECT 1", "EXPLAIN SELECT 1", Some("SELECT 1"), true, false);
        is("EXPLAIN (VERBOSE, COSTS off, FORMAT 'text') SELECT 1", "EXPLAIN SELECT 1", Some("SELECT 1"), false, false);
        is("EXPLAIN (GENERIC_PLAN, FORMAT JSON) SELECT $1", "EXPLAIN SELECT $1", Some("SELECT $1"), true, true);
        is("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) SELECT 1", "EXPLAIN ANALYZE SELECT 1", None, false, false);
        is("EXPLAIN (FORMAT JSON) DELETE FROM t", "EXPLAIN DELETE FROM t", None, true, false);
        let run = "SELECT * FROM t WHERE a = $1 /* EXECUTE p(1) */";
        is("EXPLAIN EXECUTE p(1)", &format!("EXPLAIN {run}"), Some(run), false, true);
        is("explain analyze  EXECUTE p(1)", &format!("explain analyze  {run}"), None, false, true);
        is("EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE p(1)", &format!("EXPLAIN {run}"), Some(run), true, true);
        for sql in ["EXPLAIN VERBOSE SELECT 1", "EXPLAIN (FORMAT pgjson) SELECT 1", "EXPLAIN (COSTS off) SELECT 1", "EXPLAIN (SELECT a FROM t)", "EXPLAIN -- why\n ANALYZE INSERT INTO t VALUES (1)"] {
            is(sql, sql, plain(sql, None).as_deref(), false, false);
        }
        for (sql, code) in [("(FORMAT nosuch) SELECT 1", "22023"), ("(FORMAT yaml) SELECT 1", "0A000"), ("(FORMAT JSON, nosuch) SELECT 1", "42601"), ("(ANALYZE, FORMAT JSON) SELECT 1", "0A000"), ("(FORMAT JSON) CREATE TABLE t (a INT)", "0A000")] {
            assert_eq!(crate::codes::of(&read(&format!("EXPLAIN {sql}")).unwrap_err()), code, "{sql}");
        }
    }

    /// A query's plan in Postgres's JSON: its join is its top step, whatever only names or picks columns above it, and a column
    /// has one name at every step, so the answer's columns an outer join may leave NULL are found among its Inner step's
    /// (sqlx's `query!`), a right join's as a left one's, and with a parameter that has no value.
    #[cfg(feature = "doors")]
    #[tokio::test]
    async fn a_plan_in_postgres_json() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        for table in ["a", "b"] {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("n", DataType::Utf8, false)]));
            ctx.register_batch(table, RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(StringArray::from(vec!["x", "y", "z"]))])?)?;
        }
        for sql in [
            "SELECT a.k, b.n AS x FROM a LEFT JOIN b ON a.k = b.k",
            "SELECT a.k, b.n FROM b RIGHT JOIN a ON a.k = b.k WHERE a.k = $1",
            "SELECT q.k, q.x FROM (SELECT a.k, b.n AS x FROM a LEFT JOIN b ON a.k = b.k) AS q",
        ] {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let out = in_postgres_json(&ctx.state(), &plan, None).await?;
            assert_eq!(out[0].schema(), postgres_columns(true), "the column Describe says");
            let said: serde_json::Value = serde_json::from_str(out[0].column(0).as_string::<i32>().value(0))?;
            let (top, under) = (&said[0]["Plan"], &said[0]["Plan"]["Plans"]);
            assert_eq!((&top["Node Type"], &top["Join Type"], &top["Output"]), (&"Hash Join".into(), &"Left".into(), &serde_json::json!(["a.k", "b.n"])), "{sql}: {said}");
            assert_eq!((&under[0]["Relation Name"], &under[0]["Parent Relationship"]), (&"a".into(), &"Outer".into()), "{sql}: {said}");
            assert_eq!((&under[1]["Relation Name"], &under[1]["Parent Relationship"]), (&"b".into(), &"Inner".into()), "{sql}: {said}");
            assert!(under[1]["Plan Rows"] == 3 || sql.contains("$1"), "{sql}: {said}"); // (a filter on no value: its rows aren't known)
            assert!(under[1]["Output"].as_array().unwrap().contains(&"b.n".into()), "{sql}: {said}");
            assert_eq!(said.to_string().contains("$1"), sql.contains("$1"), "{said}");
        }
        // (a write's step over the plan of its rows)
        let write = in_postgres_json(&ctx.state(), &ctx.state().create_logical_plan("SELECT a.* FROM a").await?, Some("Delete on a")).await?;
        let said: serde_json::Value = serde_json::from_str(write[0].column(0).as_string::<i32>().value(0))?;
        let (top, under) = (&said[0]["Plan"], &said[0]["Plan"]["Plans"][0]);
        assert_eq!((&top["Node Type"], &top["Operation"], &top["Relation Name"]), (&"ModifyTable".into(), &"Delete".into(), &"a".into()));
        assert_eq!((&under["Node Type"], &under["Relation Name"], &under["Parent Relationship"]), (&"Seq Scan".into(), &"a".into(), &"Outer".into()));
        Ok(())
    }

    #[test]
    fn an_explain_is_asked_by_its_first_word() {
        assert!(asked("EXPLAIN SELECT 1"));
        assert!(asked("  -- a note\n explain analyze SELECT 1"));
        assert!(!asked("SELECT 'explain'"));
        assert!(!asked("EXPLAI"));
    }

    #[test]
    fn expected_rows_replace_statistics_and_keep_metrics_last() {
        let text = "DataSourceExec: partitions=1, statistics=[Rows=Exact(3), Bytes=Absent]\n\
                    AggregateExec: mode=Final, metrics=[output_rows=1], statistics=[Rows=Inexact(1), Bytes=Absent]\n\
                    CoalescePartitionsExec, statistics=[Rows=Absent, Bytes=Absent]\n\
                    ProjectionExec: expr=[a]\n";
        assert_eq!(
            expected(text),
            "DataSourceExec: partitions=1, expected_rows=3\n\
             AggregateExec: mode=Final, expected_rows=1, metrics=[output_rows=1]\n\
             CoalescePartitionsExec\n\
             ProjectionExec: expr=[a]\n"
        );
    }

    #[test]
    fn answered_makes_the_plan_and_the_file_names_readable_and_nothing_else() {
        let file = name_of("files/x.csv");
        let plan = format!("TableScan: {file} projection=[a]\nDataSourceExec: partitions=1, statistics=[Rows=Exact(2), Bytes=Absent]\n");
        let note = format!("read \"{file}\" with statistics=[Rows=Exact(2)]");
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("plan_type", DataType::Utf8, true), Field::new("plan", DataType::Utf8, true), Field::new("note", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["logical_plan"])),
            Arc::new(StringArray::from(vec![plan.as_str()])),
            Arc::new(StringArray::from(vec![note.as_str()])),
        ]).unwrap();
        let out = answered(vec![batch]).unwrap();
        let text = |col: usize| out[0].column(col).as_string::<i32>().value(0).to_string();
        assert_eq!(out[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);
        assert_eq!(text(1), "logical_plan");
        assert_eq!(text(2), "TableScan: 'files/x.csv' projection=[a]\nDataSourceExec: partitions=1, expected_rows=2\n");
        assert_eq!(text(3), "read 'files/x.csv' with statistics=[Rows=Exact(2)]", "a column other than the plan keeps its statistics");
    }
}
