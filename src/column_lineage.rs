//! Column lineage (step 12, Q3: `reviews/data-quality-governance-2026-11-08.md`): the columns each column's values come
//! from, so a column's tags follow its values through views, materialized views, pipelines and `INSERT … SELECT`, and a
//! copy of an email stays `pii`. One rule, with no setting: a column made from a tagged column's values carries its tags
//! (a count of them doesn't); a tag set on the column itself wins; an object's own tags (domain, steward) don't follow.
//!
//! - A view's or materialized view's columns come from its query's plan, worked out when `pondra.tags` is read: no
//!   record of their own, so a view replaced is followed at once.
//! - A table's come from the writes that filled it from other tables' and views' columns: once such a write has committed
//!   (its transaction's COMMIT, inside one), its query is planned under the writer's rights and the leader adds what it
//!   reads to the table's entry (`TableMeta::fed`, by column id, through `Ddl::Fed`), so the copy stays tagged after the
//!   statement is gone from the history, and a write that was refused or rolled back notes nothing. `INSERT … SELECT`
//!   fills by place, `MERGE` by name; `CREATE TABLE … AS` is noted once its table is there.
//!
//! `pondra.tags` (`find.rs`) shows each tag a column takes this way as `inherited`, with the column it is set on
//! (`source`), worked out over the whole lake, so what a user sees doesn't depend on what else it may read.
use crate::store::{table_key, Lake, TableMeta};
use anyhow::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::TableReference;
use datafusion::config::CatalogOptions;
use datafusion::logical_expr::{Expr, LogicalPlan};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// The columns a column's values come from: each `(object, column)`, the object as the lake names it (`schema.name`, or
/// `name` in public).
pub type Sources = BTreeSet<(String, String)>;

/// Functions whose answer counts values without holding any: their arguments' tags don't follow.
const COUNTS: [&str; 2] = ["count", "approx_distinct"];

/// Each output column of `plan`, as SQL made it (before the optimizer: a view read is still its name, one step), with
/// the columns its values come from. An operator it doesn't know gives each of its columns every input column's.
pub(crate) fn origins(plan: &LogicalPlan, catalog: &CatalogOptions) -> Vec<Sources> {
    use datafusion::logical_expr::{Distinct, JoinType};
    let width = plan.schema().fields().len();
    fn of<'a>(input: &LogicalPlan, exprs: impl Iterator<Item = &'a Expr>, catalog: &CatalogOptions) -> Vec<Sources> {
        let from = origins(input, catalog);
        exprs.map(|e| of_expr(e, input, &from, catalog)).collect()
    }
    let mut out = match plan {
        LogicalPlan::TableScan(s) => match local(&s.table_name, catalog) {
            Some(name) => s.projected_schema.fields().iter().map(|f| Sources::from([(name.clone(), f.name().clone())])).collect(),
            None => vec![], // (another lake's, or a function's rows)
        },
        LogicalPlan::Projection(p) => of(&p.input, p.expr.iter(), catalog),
        LogicalPlan::Aggregate(a) => of(&a.input, a.group_expr.iter().chain(&a.aggr_expr), catalog),
        LogicalPlan::Window(w) => {
            let mut from = origins(&w.input, catalog);
            let more: Vec<Sources> = w.window_expr.iter().map(|e| of_expr(e, &w.input, &from, catalog)).collect();
            from.extend(more);
            from
        }
        LogicalPlan::Join(j) => match j.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => origins(&j.left, catalog),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => origins(&j.right, catalog),
            _ => [origins(&j.left, catalog), origins(&j.right, catalog)].concat(),
        },
        LogicalPlan::Distinct(Distinct::On(d)) => of(&d.input, d.select_expr.iter(), catalog),
        LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => vec![],
        other => {
            let inputs: Vec<Vec<Sources>> = other.inputs().into_iter().map(|i| origins(i, catalog)).collect();
            match inputs.iter().all(|i| i.len() == width) {
                // (a filter, sort, limit, alias, union or recursive query: each column from the same place in its inputs)
                true => (0..width).map(|i| inputs.iter().flat_map(|from| from[i].iter().cloned()).collect()).collect(),
                false => vec![inputs.into_iter().flatten().flatten().collect(); width],
            }
        }
    };
    out.resize(width, Sources::new()); // (a grouping set's id, a mark join's mark: made of none)
    out
}

/// The columns `e`'s value is made from, `from` giving `input`'s columns' own: a column it names, a scalar subquery's
/// column, a window function's arguments (not what it partitions or orders by), and nothing a count counts.
fn of_expr(e: &Expr, input: &LogicalPlan, from: &[Sources], catalog: &CatalogOptions) -> Sources {
    let mut out = Sources::new();
    let _ = e.apply(|e| {
        Ok(match e {
            Expr::Column(c) => {
                if let Some(s) = input.schema().maybe_index_of_column(c).and_then(|i| from.get(i)) {
                    out.extend(s.iter().cloned());
                }
                TreeNodeRecursion::Continue
            }
            Expr::ScalarSubquery(s) => {
                out.extend(origins(&s.subquery, catalog).into_iter().next().unwrap_or_default());
                TreeNodeRecursion::Jump
            }
            Expr::AggregateFunction(a) if COUNTS.contains(&a.func.name()) => TreeNodeRecursion::Jump,
            Expr::WindowFunction(w) => {
                if !COUNTS.contains(&w.fun.name()) {
                    for a in &w.params.args {
                        out.extend(of_expr(a, input, from, catalog));
                    }
                }
                TreeNodeRecursion::Jump
            }
            _ => TreeNodeRecursion::Continue,
        })
    });
    out
}

/// A plan's table as the lake names it, when it is in the session's own catalog (this lake). Files read as a table (`ext:…`) are
/// none of the lake's: they hold no tag to follow, and a table loaded from a new file each hour would list every one of them.
fn local(r: &TableReference, catalog: &CatalogOptions) -> Option<String> {
    let r = r.clone().resolve(&catalog.default_catalog, &catalog.default_schema);
    (r.catalog.as_ref() == catalog.default_catalog.as_str() && !crate::ext_names::is(&r.table)).then(|| crate::text::join(&r.schema, &r.table))
}

/// Each column `sql` answers, by name, with the columns its values come from, planned in a session of everything it
/// names, under `scope` (the writer's, for a write: `note`; the node's for a view's columns, which are the lake's). None:
/// it doesn't plan here.
pub(crate) async fn of_query(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Option<Vec<(String, Sources)>> {
    let ctx = crate::query::session_for(lake, sql, "", None, scope).await.ok()?;
    let df = crate::engine::sql(&ctx, sql).await.ok()?;
    let catalog = ctx.state().config().options().catalog.clone();
    let names = df.schema().fields().iter().map(|f| f.name().clone());
    // (the session's temporary tables are planned over the lake's of their names (`temp::register`), so a column read from
    // one names a lake table it never read: left out, as a temporary table is none of the lake's. 12-11 audit L8)
    let temps: Vec<String> = crate::temp::listed().0.into_iter().filter_map(|(n, _)| local(&TableReference::bare(n), &catalog)).collect();
    let lakes = |s: Sources| s.into_iter().filter(|(o, _)| !temps.contains(o)).collect::<Sources>();
    Some(names.zip(origins(df.logical_plan(), &catalog).into_iter().map(lakes)).collect())
}

/// What a write fills its target's columns from: its rows' query, and the target's columns they go to, by place (an
/// `INSERT`'s, none: the table's in order) or by name (None: a `MERGE`'s source).
#[derive(Clone)]
pub(crate) struct Write {
    pub target: String,
    pub query: String,
    pub into: Option<Vec<String>>,
}

/// The write `stmt` is when its query may read a table (`FROM`): `INSERT … SELECT` and `MERGE`. Asked of every write, so
/// it only looks.
pub(crate) fn write_of(stmt: &crate::write::Stmt) -> Option<Write> {
    use crate::write::Stmt;
    let (target, query, into) = match stmt {
        Stmt::Insert(t, q) => (t.clone(), q.clone(), Some(vec![])),
        Stmt::InsertInto(t, cols, q) => (t.clone(), q.clone(), Some(cols.clone())),
        Stmt::Merge(m) => {
            let (query, into) = m.fed_from();
            (m.target.clone(), query, into)
        }
        _ => return None,
    };
    crate::text::mentions(&query, "from").then_some(Write { target, query, into })
}

/// What the writes seen so far fill their targets' columns from, by the write (a pipeline's statements come again), so
/// a query is planned for it once.
#[derive(Default)]
pub(crate) struct Noted(std::sync::Mutex<HashMap<u64, BTreeMap<String, Sources>>>);

impl crate::lake_state::LakeState for Noted {
    const NAME: &'static str = "column lineage";
    const ABOUT: &'static str = "what the writes seen so far fill their tables' columns from, so a statement that comes again isn't planned for it";
    fn make() -> Self { Noted::default() }
}

/// After `w` ran and committed (`write::on_node_listed`, or its transaction's COMMIT: `txn::fed_at_commit`): the columns
/// its query reads that its target's entry doesn't name yet, added by the leader (`Ddl::Fed`), planned under the writer's
/// `scope`, so a write that was refused, or rolled back, notes nothing; a session's temporary table it reads is none of the
/// lake's (`of_query`). Best kept: a query that doesn't plan here notes nothing, and never stops the write.
pub(crate) async fn note(app: &crate::app::App, w: Write, scope: &crate::rights::Scope) {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (&w.target, &w.query, &w.into).hash(&mut h);
    let key = h.finish();
    let Ok(noted) = app.lake.state::<Noted>() else { return };
    let Ok(Some(meta)) = app.lake.cat.meta(&table_key(&w.target)).await else { return };
    let known = noted.0.lock().unwrap_or_else(|e| e.into_inner()).get(&key).cloned();
    let fed = match known {
        Some(fed) => fed,
        None => {
            // (one that doesn't plan here is kept as filling nothing: a door's same statement, many times a second, isn't
            // planned each time)
            let fed = of_query(&app.lake, &w.query, scope).await.map(|columns| filled(&meta, &w, columns)).unwrap_or_default();
            let mut seen = noted.0.lock().unwrap_or_else(|e| e.into_inner());
            if seen.len() >= 10_000 {
                seen.clear(); // (a bound: what goes is planned once more)
            }
            seen.insert(key, fed.clone());
            fed
        }
    };
    // (looked at against the entry each time: a CREATE OR REPLACE's table is a new one)
    let new: BTreeMap<String, Sources> = fed.into_iter().filter(|(c, s)| !s.is_subset(&kept(&meta, c))).collect();
    if !new.is_empty() {
        let d = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Fed { table: w.target.clone(), columns: new }]);
        let _ = Box::pin(crate::write::on_node_as(app, d, None, false, &crate::auth::Principal::node())).await; // (failed: added by the next one)
    }
}

/// `CREATE TABLE … AS`'s: once its table is there, what its columns came from (as `note`).
pub(crate) fn made_by(stmt: &crate::write::Stmt) -> Option<Write> {
    let crate::write::Stmt::Create(c) = stmt else { return None };
    let query = c.query.as_ref()?.to_string();
    let into = Some(c.columns.iter().map(|c| c.name.value.clone()).collect());
    crate::text::mentions(&query, "from").then(|| Write { target: crate::text::object(&c.name), query, into })
}

/// `columns` (a query's, by name) as the target's columns each fills, the target itself left out (`INSERT INTO t SELECT
/// … FROM t`).
fn filled(meta: &TableMeta, w: &Write, columns: Vec<(String, Sources)>) -> BTreeMap<String, Sources> {
    let order = meta.sql_order();
    let targets: Vec<String> = match &w.into {
        Some(named) if !named.is_empty() => named.clone(),
        Some(_) => crate::rules::fit::implicit(&order, Some(columns.len())).to_vec(),
        None => columns.iter().map(|(n, _)| n.clone()).filter(|n| order.contains(n)).collect(),
    };
    let by_name = w.into.is_none();
    let mut out = BTreeMap::new();
    for (i, (name, sources)) in columns.into_iter().enumerate() {
        let target = match by_name {
            true => order.iter().find(|c| **c == name).cloned(),
            false => targets.get(i).cloned(),
        };
        let sources: Sources = sources.into_iter().filter(|(o, _)| *o != w.target).collect();
        if let Some(t) = target.filter(|_| !sources.is_empty()) {
            out.entry(t).or_insert_with(Sources::new).extend(sources);
        }
    }
    out
}

/// What `meta` says column `name` was filled from.
fn kept(meta: &TableMeta, name: &str) -> Sources {
    meta.list().columns.iter().find(|c| c.name == name && !c.dropped).and_then(|c| meta.fed.get(&c.id)).cloned().unwrap_or_default()
}

/// Leader (`Ddl::Fed`): `columns` added to what `table`'s entry says its columns were filled from.
pub async fn keep(lake: &Lake, table: &str, columns: BTreeMap<String, Sources>) -> Result<serde_json::Value> {
    let key = table_key(table);
    let Some(mut meta) = lake.cat.get::<TableMeta>(&key).await? else { return Ok(serde_json::json!({"table": table, "gone": true})) };
    let ids: HashMap<String, u32> = meta.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.name.clone(), c.id)).collect();
    let mut changed = false;
    for (column, sources) in columns {
        if let Some(id) = ids.get(&column) {
            let kept = meta.fed.entry(*id).or_default();
            let before = kept.len();
            kept.extend(sources);
            changed |= kept.len() != before;
        }
    }
    if changed {
        // (a node from before would drop them as it writes the entry again: kept only once every node knows them, and never
        // waited for, as a write's own after-step: the next write that feeds them asks again)
        crate::format::require_now(lake, crate::format::FED, "keeping what a table's columns were filled from").await?;
        lake.cat.commit(vec![(key, crate::store::json(&meta))], &[]).await?;
    }
    Ok(serde_json::json!({"table": table}))
}

/// A tag a column takes from another (`inherited`): its name and value, and the column it is set on.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Taken {
    pub tag: String,
    pub value: Option<String>,
    pub from: (String, String),
}

/// Every column of this lake that takes a tag from the columns its values come from, by `(object, column)`: worked out
/// over every table, view and materialized view, as the node sees them (`find.rs` shows a user the columns it sees).
pub(crate) async fn inherited(lake: &Lake) -> Result<HashMap<(String, String), BTreeSet<Taken>>> {
    let mut own: HashMap<(String, String), Vec<(String, Option<String>)>> = HashMap::new();
    let mut edges: Vec<((String, String), Sources)> = vec![];
    let mut queries: Vec<(String, String)> = vec![]; // (views' and materialized views' names and queries)
    for (name, meta) in crate::store::TABLES.all(&lake.cat).await? {
        for c in meta.list().columns.iter().filter(|c| !c.dropped) {
            if let Some(about) = &c.about {
                own.insert((name.clone(), c.name.clone()), crate::store::tags(about).map(|(t, v)| (t.to_string(), v.map(str::to_string))).collect());
            }
            if let Some(s) = meta.fed.get(&c.id) {
                edges.push(((name.clone(), c.name.clone()), s.clone()));
            }
        }
    }
    for (name, v) in crate::ddl::QUERIES.all(&lake.cat).await? {
        for (column, about) in &v.about {
            own.insert((name.clone(), column.clone()), crate::store::tags(about).map(|(t, v)| (t.to_string(), v.map(str::to_string))).collect());
        }
        queries.push((name, v.sql));
    }
    for (name, v) in crate::views::VIEWS.all(&lake.cat).await? {
        queries.push((name, v.sql));
    }
    own.retain(|_, tags| !tags.is_empty());
    // (a view's query is planned only once it may read a column that has a tag, set or taken: most read none)
    let mut reached: HashSet<String> = own.keys().map(|(o, _)| o.clone()).collect();
    loop {
        let more: Vec<String> = edges.iter().filter(|(t, s)| !reached.contains(&t.0) && s.iter().any(|(o, _)| reached.contains(o))).map(|(t, _)| t.0.clone()).collect();
        let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut queries).into_iter().partition(|(_, sql)| reached.iter().any(|o| crate::text::mentions(sql, o)));
        queries = later;
        if more.is_empty() && now.is_empty() {
            break;
        }
        reached.extend(more);
        for (name, sql) in now {
            for (column, sources) in Box::pin(of_query(lake, &sql, &crate::auth::Principal::node().scope)).await.unwrap_or_default() {
                edges.push(((name.clone(), column), sources));
            }
            reached.insert(name);
        }
    }
    // (each column's taken tags, carried along the edges until none is added: each with the column it is set on)
    let mut taken: HashMap<(String, String), BTreeSet<Taken>> = HashMap::new();
    loop {
        let mut added = false;
        for (target, sources) in &edges {
            let mine: HashSet<&str> = own.get(target).into_iter().flatten().map(|(t, _)| t.as_str()).collect();
            let mut new = vec![];
            for s in sources.iter().filter(|s| *s != target) {
                new.extend(own.get(s).into_iter().flatten().map(|(t, v)| Taken { tag: t.clone(), value: v.clone(), from: s.clone() }));
                new.extend(taken.get(s).into_iter().flatten().cloned());
            }
            let got = taken.entry(target.clone()).or_default();
            for t in new.into_iter().filter(|t| !mine.contains(t.tag.as_str()) && t.from != *target) {
                added |= got.insert(t);
            }
        }
        if !added {
            break;
        }
    }
    taken.retain(|_, t| !t.is_empty());
    Ok(taken)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origins_of(sql: &str) -> Vec<(String, Vec<String>)> {
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
            let ctx = datafusion::prelude::SessionContext::new();
            ctx.sql("CREATE TABLE people (id BIGINT, email TEXT, name TEXT)").await.unwrap();
            ctx.sql("CREATE TABLE orders (id BIGINT, person BIGINT, amount DOUBLE)").await.unwrap();
            ctx.sql("CREATE TABLE \"ext:abc\" (id BIGINT, email TEXT)").await.unwrap();
            let df = ctx.sql(sql).await.unwrap();
            let catalog = ctx.state().config().options().catalog.clone();
            let names = df.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
            names.into_iter().zip(origins(df.logical_plan(), &catalog)).map(|(n, s)| (n, s.into_iter().map(|(o, c)| format!("{o}.{c}")).collect())).collect()
        })
    }

    #[test]
    fn a_column_comes_from_the_columns_its_values_are_made_of() {
        let got = origins_of("SELECT p.id, lower(p.email) AS mail, count(o.id) AS n, sum(o.amount) AS total, (SELECT max(name) FROM people) AS top, row_number() OVER (PARTITION BY p.email) AS r FROM people p JOIN orders o ON o.person = p.id GROUP BY p.id, p.email");
        assert_eq!(got, [
            ("id".to_string(), vec!["people.id".to_string()]),
            ("mail".into(), vec!["people.email".into()]),
            ("n".into(), vec![]),
            ("total".into(), vec!["orders.amount".into()]),
            ("top".into(), vec!["people.name".into()]),
            ("r".into(), vec![]),
        ], "a count holds none of the values it counts; a window's partition isn't its value");
        let got = origins_of("SELECT email AS contact FROM people WHERE id > 1 UNION ALL SELECT name FROM people ORDER BY 1 LIMIT 5");
        assert_eq!(got, [("contact".to_string(), vec!["people.email".to_string(), "people.name".to_string()])], "a union's column, from each side's");
        let got = origins_of("SELECT * FROM people WHERE id IN (SELECT person FROM orders)");
        assert_eq!(got.iter().map(|(_, s)| s.len()).collect::<Vec<_>>(), [1, 1, 1], "a filter's subquery feeds no column");
        let got = origins_of("SELECT f.id, coalesce(f.email, p.email) AS mail FROM \"ext:abc\" f LEFT JOIN people p ON p.id = f.id");
        assert_eq!(got, [("id".to_string(), vec![]), ("mail".into(), vec!["people.email".into()])], "a file is no table of the lake's");
    }
}
