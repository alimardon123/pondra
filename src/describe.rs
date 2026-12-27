//! `pondra.describe('name')` (semantic layer S1-7b, P1: one call answers "what is this number"): one table, view or
//! schema, or one part of one (`crm.sales.revenue`, a measure), with what is known of it in one answer. Each part is
//! read where it lives, so nothing is kept twice:
//!
//! - the object's own row: its comment, its definition (for a caller who may see code), what it means (`about.rs`: its
//!   label, synonyms, instructions, …), its tags (`certified`, `deprecated`, …), its rows, and how current it is;
//! - a row per part, as `pondra.parts` lists it (`find::parts`): columns and their meaning, keys, links, measures with
//!   their expressions, verified questions, expectations; a column's smallest and largest value and its distinct values;
//! - a view's `reads` rows: the tables it reads, through other views, that the caller may see.
//!
//! Asked for a part, the part's rows come first, then its object's. The numbers are the planner's own (`query::facts`):
//! the files' records and the table's sketches (`sketch.rs`), read without a scan; NULL where it has none (a view, a keyed
//! table) or for a caller who may not read the whole table. A call becomes its rows, as `pondra.find` does.

use pondra_base::sorts::Sorts;
use crate::find::PartRow;
use crate::objects::Object;
use crate::store::{table_key, About, Lake};
use crate::text::PUBLIC;
use anyhow::{bail, Result};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// One row of `pondra.describe`: `is` says what it is (the object, a part of it, or a table it reads).
#[derive(Debug, Default, PartialEq)]
pub struct Row {
    pub is: &'static str,
    pub kind: String,
    pub lake: String,
    pub schema: Option<String>,
    pub object: String,
    pub name: String,
    pub ty: Option<String>,
    pub comment: Option<String>,
    pub definition: Option<String>,
    pub about: Option<About>,
    pub numbers: Numbers,
    pub fresh: Option<String>,
}

/// What the planner knows of an object's rows or a column's values (`query::facts`), each an estimate.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Numbers {
    pub rows: Option<u64>,
    pub min: Option<String>,
    pub max: Option<String>,
    pub distinct: Option<u64>,
}

/// `pondra.describe('name')` where SQL comes in: each call becomes its rows, as a subquery of VALUES (as
/// `find::functions_in` does for `pondra.find`). A view keeps its call. None: `sql` has none, and is as it was.
pub async fn functions_in(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    if !crate::text::contains_ci(sql, "pondra.describe") || crate::find::keeps_calls(sql) {
        return Ok(None);
    }
    let calls = calls(sql)?;
    if calls.is_empty() {
        return Ok(None);
    }
    let all = crate::objects::list(lake, scope).await?;
    let mut out = String::new();
    let mut last = 0;
    for (at, name) in calls {
        out.push_str(&sql[last..at.start]);
        out.push_str(&rows_sql(&described(lake, &name, &all, scope).await?));
        last = at.end;
    }
    out.push_str(&sql[last..]);
    Ok(Some(out))
}

/// The `pondra.describe(…)` calls in `sql`'s code (`find::calls_of`): where each is, and the name it gives. One that
/// doesn't read as `pondra.describe('name')` is refused.
fn calls(sql: &str) -> Result<Vec<(Range<usize>, String)>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let mut out = vec![];
    for (at, args) in crate::find::calls_of(sql, "describe") {
        let [Token::SingleQuotedString(name)] = &args[..] else {
            return Err(crate::codes::coded("42601", "pondra.describe('name'): a table or view, as SQL names it (crm.sales), or one of its parts (crm.sales.revenue), in quotes"));
        };
        out.push((at, name.clone()));
    }
    Ok(out)
}

/// The rows for `name`: the object it names, else the part its last word names in the object the rest names.
async fn described(lake: &Lake, name: &str, all: &[Object], scope: &crate::rights::Scope) -> Result<Vec<Row>> {
    // (an agent's names are its branch's, where its sessions start, as SQL places them: `path::home`, 12-06 audit L9)
    let here = scope.branch().map_or_else(|| crate::ddl::lake_name(lake), str::to_string);
    let words = crate::text::parts(name);
    if words.is_empty() {
        return Err(crate::codes::coded("22023", "pondra.describe: give a name: a table, a view, or one of its parts (crm.sales.revenue)"));
    }
    if let Some(o) = named(all, &words, &here) {
        return object_rows(lake, o, None, all, scope).await;
    }
    if let [object @ .., part] = &words[..] {
        if let Some(o) = named(all, object, &here) {
            return object_rows(lake, o, Some(part), all, scope).await;
        }
    }
    Err(crate::codes::coded("42P01", format!("pondra.describe: nothing named {name} that you may see (pondra.find('{}') looks for it by its words)", words.last().map_or("", |w| w.as_str()))))
}

/// The object `words` names (`text::parts`: unquoted parts already in lower case), as SQL reaches it from lake `here`:
/// `name` (in the public schema), `schema.name`, `lake.name` and `lake.schema.name`. A table, view or schema before
/// any other kind of the same name.
fn named<'a>(all: &'a [Object], words: &[String], here: &str) -> Option<&'a Object> {
    let first = |o: &&Object| !matches!(o.kind, "table" | "view" | "materialized view" | "external table" | "schema");
    let mut found: Vec<&Object> = all.iter().filter(|o| reached(o, here).iter().any(|r| r == words)).collect();
    found.order_by_key(first);
    found.into_iter().next()
}

/// The names `o` is reached by from lake `here`, each as its parts.
fn reached(o: &Object, here: &str) -> Vec<Vec<String>> {
    let s = o.schema.as_deref().unwrap_or(PUBLIC);
    let mut out = vec![vec![o.lake.clone(), s.to_string(), o.name.clone()]];
    match (o.lake == here, s == PUBLIC) {
        (true, true) => out.extend([vec![s.to_string(), o.name.clone()], vec![o.name.clone()]]),
        (true, false) => out.push(vec![s.to_string(), o.name.clone()]),
        (false, true) => out.push(vec![o.lake.clone(), o.name.clone()]),
        (false, false) => {}
    }
    out
}

/// `o`'s rows: its own, its parts' and the tables it reads; asked for one `part`, that part's rows first, then its
/// object's own and the tables it reads.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn object_rows<'a>(lake: &'a Lake, o: &'a Object, part: Option<&'a String>, all: &'a [Object], scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<Vec<Row>>> {
    Box::pin(object_rows_body(lake, o, part, all, scope))
}

/// `object_rows`'s body, as its box polls it.
async fn object_rows_body(lake: &Lake, o: &Object, part: Option<&String>, all: &[Object], scope: &crate::rights::Scope) -> Result<Vec<Row>> {
    let lakes: HashMap<String, Arc<Lake>> = crate::objects::lakes(lake, scope).await.into_iter().collect();
    let Some(l) = lakes.get(&o.lake) else { bail!("pondra.describe: the lake {} is not attached here", o.lake) };
    let pieces = crate::find::parts(lake, std::slice::from_ref(o), scope).await?;
    let (rows, columns) = numbers(l, o, &crate::ddl::lake_name(lake), scope).await?;
    let own = Row {
        is: "object",
        kind: o.kind.to_string(),
        lake: o.lake.clone(),
        schema: o.schema.clone(),
        object: o.name.clone(),
        name: o.name.clone(),
        comment: o.comment.clone(),
        definition: o.definition.clone(),
        about: o.about.clone(),
        numbers: Numbers { rows, ..Numbers::default() },
        fresh: fresh(l, o, scope).await?,
        ..Row::default()
    };
    let part_row = |p: &PartRow| Row {
        is: "part",
        kind: p.kind.to_string(),
        lake: p.lake.clone(),
        schema: p.schema.clone(),
        object: p.object.clone(),
        name: p.name.clone(),
        ty: p.ty.clone(),
        comment: p.comment.clone(),
        definition: p.definition.clone(),
        about: p.about.clone(),
        numbers: if p.kind == "column" { columns.get(&p.name).cloned().unwrap_or_default() } else { Numbers::default() },
        fresh: None,
    };
    let read = reads(l, o, all, scope).await?;
    Ok(match part {
        None => std::iter::once(own).chain(pieces.iter().map(part_row)).chain(read).collect(),
        Some(name) => {
            let mine: Vec<Row> = pieces.iter().filter(|p| &p.name == name).map(part_row).collect();
            if mine.is_empty() {
                return Err(crate::codes::coded("42703", format!("pondra.describe: {} {} has no column, measure or other part named {name} that you may see", o.kind, o.name)));
            }
            mine.into_iter().chain([own]).chain(read).collect()
        }
    })
}

/// A stored table's rows and each column's numbers, by its SQL name: the planner's facts of an append table or
/// materialized view (`query::facts`), for a caller who may read all of it. None for anything else: a view's would be
/// a guess, and a keyed table's files also hold its keys' older rows.
async fn numbers(l: &Lake, o: &Object, here: &str, scope: &crate::rights::Scope) -> Result<(Option<u64>, HashMap<String, Numbers>)> {
    let none = Ok((None, HashMap::new()));
    if !matches!(o.kind, "table" | "materialized view") {
        return none;
    }
    let whole = match o.lake == here {
        true => scope.reads_all(&o.local()),
        false => scope.reads_all_named(&format!("{}.{}", o.lake, o.local())),
    };
    let Some(meta) = l.cat.meta(&table_key(&o.local())).await? else { return none };
    if !whole || !meta.key.is_empty() {
        return none;
    }
    let facts = crate::query::facts(l, &meta, false).await?;
    let shown = |p: &datafusion::common::stats::Precision<datafusion::common::ScalarValue>| p.get_value().filter(|v| !v.is_null()).map(|v| v.to_string());
    let by_stored: HashMap<&str, Numbers> = facts.schema.fields().iter().zip(&facts.count.column_statistics).map(|(f, c)| {
        (f.name().as_str(), Numbers { rows: None, min: shown(&c.min_value), max: shown(&c.max_value), distinct: c.distinct_count.get_value().map(|n| *n as u64) })
    }).collect();
    let d = meta.described();
    let columns = d.list().columns.iter().filter_map(|c| {
        let stored = meta.stored(&c.name).unwrap_or(&c.name);
        by_stored.get(stored).or_else(|| by_stored.get(c.name.as_str())).map(|n| (c.name.clone(), n.clone()))
    }).collect();
    Ok((facts.count.num_rows.get_value().map(|n| *n as u64), columns))
}

/// How current a view is: a view is worked out when read; a materialized view is kept in each write's commit, or run
/// again after writes (by key or whole, at most every lag); and, to a caller who may see code, why its last runs failed.
async fn fresh(l: &Lake, o: &Object, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let local = o.local();
    match o.kind {
        "view" => Ok(Some("live: worked out when read".into())),
        "materialized view" => {
            let view = match l.cat.get::<crate::views::View>(&crate::views::view_key(&local)).await? {
                Some(v) => v,
                None => match l.cat.get::<crate::views::View>(&crate::views::view_key(&crate::once::open(&local))).await? {
                    Some(v) => v,
                    None => return Ok(crate::views::FEEDS.get(&l.cat, &local).await?.map(|f| match f.suspended {
                        true => "suspended: its topic isn't read until ALTER MATERIALIZED VIEW … RESUME".into(),
                        false => "current: its topic's records, as they arrive".into(),
                    })),
                },
            };
            let how = match &view.rerun {
                None => "current: kept in each write's commit".to_string(),
                Some(r) => {
                    let way = if r.full.is_some() { "run whole again" } else { "run again by key" };
                    let when = match (&r.moves.cron, &r.moves.after[..], r.lag_secs) {
                        (Some(c), _, _) => format!("{way} at each tick of {c}"),
                        (None, [_, ..], _) => format!("{way} after task {}", r.moves.after.join(", ")),
                        (None, [], Some(s)) => format!("{way} after writes, at most every {s} s"),
                        (None, [], None) => format!("{way} after each write"),
                    };
                    when + if r.suspended { ", suspended (ALTER MATERIALIZED VIEW … RESUME)" } else { "" }
                }
            };
            let of = crate::views::identity(&view);
            let failing = crate::views::code_for_caller(scope, || match view.rerun.is_some() {
                true => crate::rerun::failing(l, &local, of),
                false => crate::views::failing(l, &local, of),
            }).flatten();
            Ok(Some(match failing {
                Some(e) => format!("{how}; its last runs failed: {e}"),
                None => how,
            }))
        }
        _ => Ok(None),
    }
}

/// The tables a view or materialized view reads, through the views it reads (`rerun::read_through`), each a row,
/// for a caller who may see code (they are in its definition) and only those the caller may see (`all`).
async fn reads(l: &Lake, o: &Object, all: &[Object], scope: &crate::rights::Scope) -> Result<Vec<Row>> {
    if !scope.shows_code() {
        return Ok(vec![]);
    }
    let local = o.local();
    let sql = match o.kind {
        "view" => l.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&local)).await?.map(|v| v.sql),
        "materialized view" => l.cat.get::<crate::views::View>(&crate::views::view_key(&local)).await?.map(|v| v.sql),
        _ => None,
    };
    let Some(sql) = sql else { return Ok(vec![]) };
    // (the views of this lake it reads walked into, as its reruns walk them; another lake's object named as it is)
    let Some(walked) = crate::rerun::read_through(l, &sql).await? else { return Ok(vec![]) };
    let mut out = vec![];
    for (other, inner) in walked.objects {
        let lake = other.as_deref().map_or_else(|| crate::ddl::lake_name(l), crate::ddl::lake_name);
        if let Some(t) = all.iter().find(|t| t.lake == lake && t.local() == inner && t.kind != "schema") {
            out.push(Row { is: "reads", kind: t.kind.to_string(), lake: t.lake.clone(), schema: t.schema.clone(), object: t.name.clone(), name: t.name.clone(), comment: t.comment.clone(), ..Row::default() });
        }
    }
    out.order_by(|a, b| (&a.lake, &a.schema, &a.name).cmp(&(&b.lake, &b.schema, &b.name)));
    Ok(out)
}

/// The keys of what a thing may say it means, each a column (`find::meant_keys`, of every part: a column's, a table's,
/// a view's, a schema's), in that order, once each.
fn meant() -> Vec<&'static str> {
    use crate::about::Part;
    let mut keys = vec![];
    for k in [Part::Column, Part::Table, Part::View, Part::Schema].into_iter().flat_map(crate::find::meant_keys) {
        if !keys.contains(&k) {
            keys.push(k);
        }
    }
    keys
}

/// The rows as a subquery of VALUES, each column typed: text, but `row_count` and `distinct_count`, numbers.
fn rows_sql(rows: &[Row]) -> String {
    let keys = meant();
    let text = |v: Option<&str>| v.map_or("CAST(NULL AS VARCHAR)".to_string(), |t| format!("CAST('{}' AS VARCHAR)", t.replace('\'', "''")));
    let number = |n: Option<u64>| n.map_or("CAST(NULL AS BIGINT)".to_string(), |n| format!("CAST({n} AS BIGINT)"));
    let tags = |about: Option<&About>| {
        let all: Vec<String> = about.into_iter().flat_map(crate::store::tags).map(|(t, v)| v.map_or_else(|| t.to_string(), |v| format!("{t} = '{v}'"))).collect();
        (!all.is_empty()).then(|| all.join(", "))
    };
    let row = |r: &Row| {
        let mut cells = vec![text(Some(r.is)), text(Some(&r.kind)), text(Some(&r.lake)), text(r.schema.as_deref()), text(Some(&r.object)), text(Some(&r.name)),
            text(r.ty.as_deref()), text(r.comment.as_deref()), text(r.definition.as_deref())];
        cells.extend(keys.iter().map(|k| text(crate::find::said(r.about.as_ref(), k).as_deref())));
        cells.extend([text(tags(r.about.as_ref()).as_deref()), number(r.numbers.rows), text(r.numbers.min.as_deref()), text(r.numbers.max.as_deref()), number(r.numbers.distinct), text(r.fresh.as_deref())]);
        format!("({})", cells.join(", "))
    };
    let mut names: Vec<String> = ["\"is\"", "kind", "lake", "schema", "object", "name", "\"type\"", "comment", "definition"].map(String::from).to_vec();
    names.extend(keys.iter().map(|k| crate::text::quoted(k)));
    names.extend(["tags", "row_count", "min_value", "max_value", "distinct_count", "fresh"].map(String::from));
    format!("(SELECT * FROM (VALUES {}) AS describe({}))", rows.iter().map(row).collect::<Vec<_>>().join(", "), names.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(kind: &'static str, lake: &str, schema: Option<&str>, name: &str) -> Object {
        Object { kind, lake: lake.into(), schema: schema.map(Into::into), name: name.into(), comment: None, definition: None, about: None, entry: None, id: None }
    }

    fn words(name: &str) -> Vec<String> { crate::text::parts(name) }

    /// A name is read as SQL reads it (unquoted in lower case), in this lake's public schema, a schema, or another lake;
    /// a table before a function of its name.
    #[test]
    fn a_name_finds_its_object_as_sql_reaches_it() {
        let all = [object("function", "dev", None, "sales"), object("table", "dev", None, "sales"), object("view", "dev", Some("crm"), "orders"), object("table", "other", None, "stock")];
        let kind_of = |n: &str| named(&all, &words(n), "dev").map(|o| (o.kind, o.name.as_str()));
        assert_eq!(kind_of("Sales"), Some(("table", "sales")));
        assert_eq!(kind_of("public.sales"), Some(("table", "sales")));
        assert_eq!(kind_of("dev.public.sales"), Some(("table", "sales")));
        assert_eq!(kind_of("crm.orders"), Some(("view", "orders")));
        assert_eq!(kind_of("orders"), None);
        assert_eq!(kind_of("other.stock"), Some(("table", "stock")));
        assert_eq!(kind_of("stock"), None);
        assert_eq!(kind_of("\"Sales\""), None);
    }

    /// A call reads whole, its quotes doubled inside; one that doesn't is refused, not left for the planner.
    #[test]
    fn a_call_is_read_whole() {
        let got = calls("SELECT name FROM pondra.describe('crm.it''s') WHERE \"is\" = 'part'").unwrap();
        assert_eq!(got.iter().map(|(_, n)| n.as_str()).collect::<Vec<_>>(), ["crm.it's"]);
        assert!(calls("SELECT * FROM pondra.describe(sales)").is_err());
        // (in a string, a quoted name or a comment the words are no call, 12-02 audit M3: the text is left as written)
        for sql in ["INSERT INTO notes VALUES ('see pondra.describe(sales)')", "SELECT 1 -- pondra.describe('v.revenue')", "SELECT 1 AS \"pondra.describe('x')\" /* pondra.describe( */"] {
            assert!(calls(sql).unwrap().is_empty(), "{sql}");
        }
        let sql = "SELECT 'pondra.describe(x)', d.* FROM pondra.describe('sales') d";
        let got = calls(sql).unwrap();
        assert_eq!((got.len(), &sql[got[0].0.clone()]), (1, "pondra.describe('sales')"));
    }

    /// Each row in the columns' order: its numbers as numbers, its tags as `SET TAG` writes them.
    #[test]
    fn rows_are_typed_values() {
        let about = About::from([(crate::store::TAGS.to_string(), serde_json::json!({"certified": null, "domain": "sales"}))]);
        let row = Row { is: "object", kind: "table".into(), lake: "dev".into(), object: "sales".into(), name: "sales".into(), about: Some(about), numbers: Numbers { rows: Some(3), ..Numbers::default() }, ..Row::default() };
        let sql = rows_sql(&[row]);
        assert!(sql.contains("CAST('certified, domain = ''sales''' AS VARCHAR), CAST(3 AS BIGINT)"), "{sql}");
        assert!(sql.ends_with("tags, row_count, min_value, max_value, distinct_count, fresh))"), "{sql}");
    }
}
