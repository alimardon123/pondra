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
//!   statement is gone from the history, and a write that was refused or rolled back notes nothing. An `INSERT`'s query
//!   fills the columns by place; `MERGE`, `UPDATE … FROM` and `UPDATE` fill each column they set or insert from its own
//!   expression (`Write::of_values`); `CREATE TABLE … AS` is noted once its table is there.
//!
//! `pondra.tags` (`find.rs`) shows each tag a column takes this way as `inherited`, with the column it is set on
//! (`source`), worked out over the whole lake, so what a user sees doesn't depend on what else it may read.
use crate::store::{table_key, Lake, TableMeta};
use anyhow::Result;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, TableReference};
use datafusion::config::CatalogOptions;
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// The columns a column's values come from: each `(object, column)`, the object as the lake names it (`schema.name`, or
/// `name` in public).
pub type Sources = BTreeSet<(String, String)>;

/// Functions whose answer holds none of the values they are given (how many there are; whether a row is one of a grouping
/// set's subtotals): their arguments' tags don't follow.
const COUNTS: [&str; 3] = ["count", "approx_distinct", "grouping"];

/// Each output column of `plan`, as SQL made it (before the optimizer: a view read is still its name, one step), with
/// the columns its values come from. An operator it doesn't know gives each of its columns every input column's.
pub(crate) async fn origins(ctx: &SessionContext, plan: &LogicalPlan) -> Vec<Sources> {
    let named = Named::of(ctx, plan).await;
    let state = ctx.state();
    Around { catalog: &state.config().options().catalog, named: &named, outer: None, itself: None }.origins(plan)
}

/// What a plan's names are in the session it was planned in.
#[derive(Default)]
struct Named {
    /// The tables it reads that answer a plan of their own, by name: a table with a key, whose rows are worked out from its files
    /// and its tail. DataFusion writes that plan in the query's under the table's name, as it writes a subquery's.
    worked_out: HashMap<TableReference, LogicalPlan>,
    /// The session's own tables and views of a name it reads, which that name alone says first (`temp::meant`). In a view of the
    /// lake's it says the lake's, so what is read tells which it is.
    own: HashMap<String, Arc<dyn TableProvider>>,
}

impl Named {
    async fn of(ctx: &SessionContext, plan: &LogicalPlan) -> Named {
        let mut names = HashSet::new();
        let _ = crate::optimize::steps_seen(plan, &mut |p| {
            match p {
                LogicalPlan::SubqueryAlias(a) => names.insert(a.alias.clone()),
                LogicalPlan::TableScan(s) => names.insert(s.table_name.clone()),
                _ => false,
            };
            Ok(TreeNodeRecursion::Continue)
        });
        let mut out = Named::default();
        for name in names {
            if let Some(n) = crate::temp::meant(&name) {
                if let Ok(t) = ctx.table_provider(TableReference::partial(crate::text::TEMP, n)).await {
                    out.own.insert(n.to_string(), t);
                }
            }
            for name in [Some(name.clone()), theirs(&name)].into_iter().flatten() {
                if let Some(plan) = ctx.table_provider(name.clone()).await.ok().and_then(|t| Some(t.get_logical_plan()?.into_owned())) {
                    out.worked_out.insert(name, plan);
                }
            }
        }
        out
    }

    /// The session's own that `r` says, if what is read there `is` it.
    fn own(&self, r: &TableReference, is: impl FnOnce(&Arc<dyn TableProvider>) -> bool) -> bool { crate::temp::meant(r).and_then(|n| self.own.get(n)).is_some_and(is) }

    /// Is `plan` how the table `r`, or the lake's of the name, works its rows out?
    fn works_out(&self, r: &TableReference, plan: &LogicalPlan) -> bool {
        [Some(r.clone()), theirs(r)].into_iter().flatten().any(|r| self.worked_out.get(&r).is_some_and(|p| p == plan))
    }
}

/// The lake's table or view of a name that is the session's own first.
fn theirs(r: &TableReference) -> Option<TableReference> { crate::temp::meant(r).map(|n| TableReference::partial(crate::text::PUBLIC, n)) }

/// Where a plan is read: the session's names, the columns of the query around it (a subquery's, or those a LATERAL side
/// takes from its left), and the recursive query it is a step of.
#[derive(Clone, Copy)]
struct Around<'a> {
    catalog: &'a CatalogOptions,
    named: &'a Named,
    outer: Option<&'a Outer<'a>>,
    itself: Option<&'a Itself<'a>>,
}

/// The columns a subquery reads from around it, each with its own sources, and those around that.
struct Outer<'a> {
    schema: &'a DFSchema,
    from: &'a [Sources],
    next: Option<&'a Outer<'a>>,
}

/// A recursive query's name, which its step reads the rows so far by, with its columns' sources as known so far.
struct Itself<'a> {
    name: &'a str,
    from: &'a [Sources],
    next: Option<&'a Itself<'a>>,
}

impl<'a> Around<'a> {
    fn origins(self, plan: &LogicalPlan) -> Vec<Sources> {
        use datafusion::logical_expr::{Distinct, JoinType};
        let width = plan.schema().fields().len();
        let of = |input: &LogicalPlan, exprs: &mut dyn Iterator<Item = &Expr>| -> Vec<Sources> {
            let from = self.origins(input);
            exprs.map(|e| self.of_expr(e, input.schema(), &from)).collect()
        };
        let table = |name: &str, columns: &DFSchema| columns.fields().iter().map(|f| Sources::from([(name.to_string(), f.name().clone())])).collect();
        let mut out = match plan {
            // (a table read as the plan that works its rows out: its own columns, not those of the files under it; a query read
            // as it was, `(SELECT …) AT (…)`, is that query's. A past read's name is one no query writes, and one inside such a
            // query is in its session alone, not in `named`)
            LogicalPlan::SubqueryAlias(a) if self.named.own(&a.alias, |t| t.get_logical_plan().is_some_and(|p| *p == *a.input)) => match crate::temp::tabled(a.alias.table()) {
                true => vec![], // (a temporary table is none of the lake's)
                false => self.origins(&a.input),
            },
            LogicalPlan::SubqueryAlias(a) if past(&a.alias).map_or_else(|| self.named.works_out(&a.alias, &a.input), |p| p.query.is_none()) => local(&a.alias, self.catalog).map_or_else(Vec::new, |name| table(&name, &a.schema)),
            LogicalPlan::TableScan(s) if self.named.own(&s.table_name, |t| datafusion::datasource::source_as_provider(&s.source).is_ok_and(|p| Arc::ptr_eq(&p, t))) => vec![],
            LogicalPlan::TableScan(s) => match (self.step(&s.table_name), local(&s.table_name, self.catalog)) {
                (Some(rows), _) => (0..width).filter_map(|i| rows.get(s.projection.as_ref().map_or(i, |p| p[i])).cloned()).collect(),
                (None, Some(name)) => table(&name, &s.projected_schema),
                (None, None) => vec![], // (another lake's, or a function's rows)
            },
            LogicalPlan::Projection(p) => of(&p.input, &mut p.expr.iter()),
            LogicalPlan::Aggregate(a) => {
                // (a grouping set is one expression of several columns; its id, after them, is made of none)
                let groups = grouping_set_to_exprlist(&a.group_expr).unwrap_or_default();
                let mut all = of(&a.input, &mut groups.iter().copied().chain(&a.aggr_expr));
                let answers = all.split_off(groups.len());
                all.resize(width.saturating_sub(answers.len()), Sources::new());
                all.extend(answers);
                all
            }
            LogicalPlan::Window(w) => {
                let mut from = self.origins(&w.input);
                let more: Vec<Sources> = w.window_expr.iter().map(|e| self.of_expr(e, w.input.schema(), &from)).collect();
                from.extend(more);
                from
            }
            LogicalPlan::Join(j) => {
                let left = self.origins(&j.left);
                // (a LATERAL right side, `FROM b, unnest(b.tags)`, reads the left's columns as outer ones)
                let right = || Around { outer: Some(&Outer { schema: j.left.schema(), from: &left, next: self.outer }), ..self }.origins(&j.right);
                match j.join_type {
                    JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => left,
                    JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => right(),
                    _ => {
                        let right = right();
                        [left, right].concat()
                    }
                }
            }
            LogicalPlan::Unnest(u) => {
                let from = self.origins(&u.input);
                u.dependency_indices.iter().map(|&i| from.get(i).cloned().unwrap_or_default()).collect()
            }
            LogicalPlan::RecursiveQuery(r) => {
                // (a step may move a column's values to another: until no column gains a source)
                let mut rows = self.origins(&r.static_term);
                loop {
                    let step = Around { itself: Some(&Itself { name: &r.name, from: &rows, next: self.itself }), ..self }.origins(&r.recursive_term);
                    let more: Vec<Sources> = rows.iter().zip(step).map(|(a, b)| a | &b).collect();
                    if more == rows {
                        break rows;
                    }
                    rows = more;
                }
            }
            LogicalPlan::Distinct(Distinct::On(d)) => of(&d.input, &mut d.select_expr.iter()),
            LogicalPlan::Values(v) => (0..width).map(|i| v.values.iter().flat_map(|row| self.of_expr(&row[i], &v.schema, &[])).collect()).collect(),
            LogicalPlan::EmptyRelation(_) => vec![],
            LogicalPlan::Extension(_) if crate::named_once::is_once(plan) => self.origins(plan.inputs()[0]), // (a Once passes its rows as they are)
            other => {
                let inputs: Vec<Vec<Sources>> = other.inputs().into_iter().map(|i| self.origins(i)).collect();
                match inputs.iter().all(|i| i.len() == width) {
                    // (a filter, sort, limit, alias or union: each column from the same place in its inputs)
                    true => (0..width).map(|i| inputs.iter().flat_map(|from| from[i].iter().cloned()).collect()).collect(),
                    false => vec![inputs.into_iter().flatten().flatten().collect(); width],
                }
            }
        };
        out.resize(width, Sources::new()); // (a mark join's mark: made of none)
        out
    }

    /// The rows so far of the recursive query that `table` names, when it names one around here.
    fn step(self, table: &TableReference) -> Option<&'a [Sources]> {
        let mut at = self.itself;
        while let Some(i) = at {
            if table.schema().is_none() && table.table() == i.name {
                return Some(i.from);
            }
            at = i.next;
        }
        None
    }

    /// The columns `e`'s value is made from, `from` giving the columns' own of the `schema` it is read over: a column it
    /// names (or one of the query around, `outer`), a scalar subquery's column, a window function's arguments (not what it
    /// partitions or orders by), and nothing a count counts.
    fn of_expr(self, e: &Expr, schema: &DFSchema, from: &[Sources]) -> Sources {
        let mut out = Sources::new();
        let _ = crate::optimize::expr_seen(e, &mut |e| {
            Ok(match e {
                Expr::Column(c) => {
                    if let Some(s) = schema.maybe_index_of_column(c).and_then(|i| from.get(i)) {
                        out.extend(s.iter().cloned());
                    }
                    TreeNodeRecursion::Continue
                }
                Expr::OuterReferenceColumn(_, c) => {
                    let mut at = self.outer;
                    while let Some(o) = at {
                        if let Some(i) = o.schema.maybe_index_of_column(c) {
                            out.extend(o.from.get(i).into_iter().flatten().cloned());
                            break;
                        }
                        at = o.next;
                    }
                    TreeNodeRecursion::Continue
                }
                Expr::ScalarSubquery(s) => {
                    let inner = Around { outer: Some(&Outer { schema, from, next: self.outer }), ..self };
                    out.extend(inner.origins(&s.subquery).into_iter().next().unwrap_or_default());
                    TreeNodeRecursion::Jump
                }
                Expr::AggregateFunction(a) if COUNTS.contains(&a.func.name()) => TreeNodeRecursion::Jump,
                Expr::WindowFunction(w) => {
                    if !COUNTS.contains(&w.fun.name()) {
                        for a in &w.params.args {
                            out.extend(self.of_expr(a, schema, from));
                        }
                    }
                    TreeNodeRecursion::Jump
                }
                _ => TreeNodeRecursion::Continue,
            })
        });
        out
    }
}

/// A plan's table as the lake names it, when it is in the session's own catalog (this lake). One read as it was (`t AT (…)`)
/// is that table, whose columns' tags are today's. Files read as a table (`ext:…`) are none of the lake's: they hold no tag to
/// follow, and a table loaded from a new file each hour would list every one of them.
fn local(r: &TableReference, catalog: &CatalogOptions) -> Option<String> {
    if let Some(then) = past(r) {
        return if then.query.is_some() { None } else { local(&TableReference::from(then.table.as_str()), catalog) };
    }
    let r = r.clone().resolve(&catalog.default_catalog, &catalog.default_schema);
    let schema = if *r.schema == *crate::text::TEMP_FIRST { crate::text::PUBLIC } else { &r.schema }; // (where the session's own come first: `temp::first`)
    (r.catalog.as_ref() == catalog.default_catalog.as_str() && !crate::ext_names::is(&r.table)).then(|| crate::text::join(schema, &r.table))
}

/// What a plan's table says of the past read it stands for, when it is one.
fn past(r: &TableReference) -> Option<crate::past_names::Spec> {
    let name = r.table();
    if name.starts_with("at:") { crate::past_names::Spec::of(name).ok() } else { None }
}

/// Each column `sql` (expanded already, as the front leaves it) answers, by name, with the columns its values come from,
/// planned as it runs under `scope`: the writer's, for a write (`note`); the node's for a view's columns, which are the
/// lake's (`inherited`).
pub(crate) async fn of_query(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Vec<(String, Sources)>> {
    let (ctx, df) = crate::ddl::plan_of(lake, sql, scope).await?;
    let names = df.schema().fields().iter().map(|f| f.name().clone());
    Ok(names.zip(origins(&ctx, df.logical_plan()).await).collect())
}

/// What a write fills its target's columns from: a query, and the target's columns its own go to, by place (none: the
/// table's in order).
#[derive(Clone)]
pub(crate) struct Write {
    pub target: String,
    pub query: String,
    pub into: Vec<String>,
    /// An upsert's rows, which `query` reads as `excluded` beside what it names, and the columns they go to (none: the
    /// table's in order, and `excluded` has those names).
    pub excluded: Option<(String, Vec<String>)>,
}

impl Write {
    /// The columns `into` set each to its value over the rows `from` names; None where no value reads a column but the one
    /// it sets, as few writes of one row by its key do (`SET n = n + 1`, `SET total = excluded.total`, `SET at = now()`).
    /// `mine`: the names a value may read that column by, its table's and `excluded`; none where it reads no row of its
    /// table (a MERGE's INSERT: `s.email` for `email` is the source's). DEFAULT holds its value's place.
    pub fn of_values(target: &str, into: &[String], values: &[String], from: &str, mine: &[&str]) -> Option<Write> {
        let reads = |i: usize, value: &str| {
            let Some(tokens) = crate::text::tokens(value) else { return false };
            let words = tokens.solid_refs();
            words.iter().enumerate().any(|(at, t)| {
                let Token::Word(w) = t else { return false };
                let bare = w.quote_style.is_none();
                // (a function's name, a column's table, a cast's type and the words that are values: none is a column)
                let named = matches!(words.get(at + 1), Some(Token::LParen | Token::Period)) || (at > 0 && matches!(words[at - 1], Token::DoubleColon));
                let value = bare && matches!(w.keyword, Keyword::NULL | Keyword::DEFAULT | Keyword::TRUE | Keyword::FALSE | Keyword::INTERVAL | Keyword::CURRENT_DATE | Keyword::CURRENT_TIMESTAMP);
                let of_mine = match &words[..at] {
                    [.., Token::Word(of), Token::Period] => mine.iter().any(|m| m.eq_ignore_ascii_case(&of.value)),
                    _ => !mine.is_empty(),
                };
                let own = of_mine && into.get(i).is_some_and(|c| if bare { *c == w.value.to_lowercase() } else { *c == w.value });
                !named && !value && !own
            })
        };
        if !values.iter().enumerate().any(|(i, v)| reads(i, v)) {
            return None;
        }
        let planned = |v| if str::eq_ignore_ascii_case(str::trim(v), "default") { "NULL" } else { v };
        let columns: Vec<String> = values.iter().enumerate().map(|(i, v)| format!("{} AS \"__{i}\"", planned(v))).collect(); // (named apart: two may be one value)
        Some(Write { target: target.to_string(), query: format!("SELECT {} FROM {from}", columns.join(", ")), into: into.to_vec(), excluded: None })
    }

    /// Each of its query's columns with the columns its values come from (`of_query`).
    async fn origins(&self, lake: &Lake, meta: &TableMeta, scope: &crate::rights::Scope) -> Result<Vec<(String, Sources)>> {
        let Some((rows, columns)) = &self.excluded else { return of_query(lake, &self.query, scope).await };
        let columns = match columns.is_empty() {
            true => crate::rules::fit::implicit(&meta.sql_order(), Some(of_query(lake, rows, scope).await?.len())).to_vec(),
            false => columns.clone(),
        };
        let named = columns.iter().map(|c| crate::text::quoted(c)).collect::<Vec<_>>().join(", ");
        of_query(lake, &format!("{} CROSS JOIN ({rows}) AS excluded({named})", self.query), scope).await
    }

    /// The queries it reads.
    fn texts(&self) -> impl Iterator<Item = &str> { std::iter::once(self.query.as_str()).chain(self.excluded.as_ref().map(|(rows, _)| rows.as_str())) }

    /// What `Noted` knows it by: its words, whatever its numbers and strings, which fill no column from another, and what
    /// its writer may read.
    fn key(&self, scope: &crate::rights::Scope) -> u64 {
        let mut h = DefaultHasher::new();
        (&self.target, &self.into, self.excluded.as_ref().map(|(_, columns)| columns), scope.key()).hash(&mut h);
        for sql in self.texts() {
            match crate::text::tokens(sql) {
                Some(tokens) => tokens.solid_refs().into_iter().for_each(|t| match t {
                    Token::Number(..) => 0.hash(&mut h),
                    Token::SingleQuotedString(_) => 1.hash(&mut h),
                    t => t.hash(&mut h),
                }),
                None => sql.hash(&mut h),
            }
        }
        h.finish()
    }

    /// The records its target's name and those its queries name are read from, each with what it says now (`says`); None
    /// where they aren't known by name (a listing, a text of another parser's).
    async fn reads(&self, lake: &Lake, scope: &crate::rights::Scope) -> Result<Option<Vec<(String, u64)>>> {
        let texts: Vec<&str> = self.texts().collect();
        let Some(named) = crate::query::named_records(lake, &lake.session(), &texts, None, scope).await?.filter(|n| !n.mentioned.every) else { return Ok(None) };
        let mut reads = vec![];
        for key in std::iter::once(table_key(&self.target)).chain(named.asked) {
            let now = says(lake, &key).await?;
            reads.push((key, now));
        }
        Ok(Some(reads))
    }
}

/// What the record `key` says of its columns, as a number: a table's, each by its id and name in their order, whatever its
/// rows; a view's whole; and none, where it isn't there.
async fn says(lake: &Lake, key: &str) -> Result<u64> {
    let mut h = DefaultHasher::new();
    match key.starts_with("t/") {
        true => lake.cat.meta(key).await?.map(|m| (m.placed(), m.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.id, c.name.clone())).collect::<Vec<_>>())).hash(&mut h),
        false => lake.cat.get_raw(key).await?.hash(&mut h),
    }
    Ok(h.finish())
}

/// What `stmt` fills its target's columns from: an `INSERT`'s query that may read a table (`FROM`), and each value that an
/// `UPDATE` or a `MERGE` sets or inserts. Asked of every write, so it only looks.
pub(crate) fn writes_of(stmt: &crate::write::Stmt) -> Vec<Write> {
    use crate::write::Stmt;
    let filled = |target: &str, query: &str, into: &[String]| crate::text::mentions(query, "from").then(|| Write { target: target.to_string(), query: query.to_string(), into: into.to_vec(), excluded: None });
    match stmt {
        Stmt::Insert(t, q) => filled(t, q, &[]).into_iter().collect(),
        Stmt::InsertInto(t, cols, q) => filled(t, q, cols).into_iter().collect(),
        Stmt::Update(t, set, _) => {
            let (into, values): (Vec<String>, Vec<String>) = set.iter().cloned().unzip();
            Write::of_values(t, &into, &values, &crate::text::sql_name(t), &[t.rsplit('.').next().unwrap_or(t)]).into_iter().collect()
        }
        Stmt::Merge(m) => m.fed_from(),
        Stmt::Create(_) => made_by(stmt).into_iter().collect(),
        _ => vec![],
    }
}

/// What a write fills its target's columns from, while each record it was worked out from says what it said (`says`).
#[derive(Clone)]
struct Fed {
    reads: Arc<[(String, u64)]>,
    columns: BTreeMap<String, Sources>,
}

impl Fed {
    async fn stands(&self, lake: &Lake) -> bool {
        for (key, said) in self.reads.iter() {
            if says(lake, key).await.ok() != Some(*said) {
                return false;
            }
        }
        true
    }
}

/// What the writes seen so far fill their targets' columns from, by the write (a pipeline's statements come again), so
/// a query is planned for it once, and again where a table or view it names has changed its columns.
#[derive(Default)]
pub(crate) struct Noted {
    fed: std::sync::Mutex<HashMap<u64, Fed>>,
    /// The targets the log named already, a write to each not planned here: once a target, whatever the statement.
    told: std::sync::Mutex<HashSet<String>>,
}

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
    let Ok(noted) = app.lake.state::<Noted>() else { return };
    let Ok(Some(meta)) = app.lake.cat.meta(&table_key(&w.target)).await else { return };
    // (one that names a session's temporary table or view reads the session's, not the lake's of that name)
    let own = w.texts().any(crate::temp::mentioned);
    let key = (!own).then(|| w.key(scope));
    let known = key.and_then(|k| noted.fed.lock().unwrap_or_else(|e| e.into_inner()).get(&k).cloned());
    let known = match known {
        Some(k) if k.stands(&app.lake).await => Some(k.columns),
        _ => None,
    };
    let fed = match known {
        Some(fed) => fed,
        None => {
            // (read before the plan: a change in between is seen the next time)
            let reads = if own { None } else { w.reads(&app.lake, scope).await.ok().flatten() };
            // (one that doesn't plan here is kept as filling nothing: a door's same statement, many times a second, isn't
            // planned each time)
            let fed = match w.origins(&app.lake, &meta, scope).await {
                Ok(columns) => filled(&meta, &w, columns),
                Err(e) => {
                    if noted.told.lock().unwrap_or_else(|e| e.into_inner()).insert(w.target.clone()) {
                        eprintln!("column lineage: what a write to {} read isn't known, so its columns take no tags from it: {e:#}", w.target);
                    }
                    BTreeMap::new()
                }
            };
            if let (Some(key), Some(reads)) = (key, reads) {
                let mut seen = noted.fed.lock().unwrap_or_else(|e| e.into_inner());
                if seen.len() >= 10_000 {
                    seen.clear(); // (a bound: what goes is planned once more)
                }
                seen.insert(key, Fed { reads: reads.into(), columns: fed.clone() });
            }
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
fn made_by(stmt: &crate::write::Stmt) -> Option<Write> {
    let crate::write::Stmt::Create(c) = stmt else { return None };
    let query = c.query.as_ref()?.to_string();
    let into = c.columns.iter().map(|c| c.name.value.clone()).collect();
    crate::text::mentions(&query, "from").then(|| Write { target: crate::text::object(&c.name), query, into, excluded: None })
}

/// `columns` (a query's) as the target's columns each fills, a column's own values left out (`UPDATE t SET n = n + 1`).
fn filled(meta: &TableMeta, w: &Write, columns: Vec<(String, Sources)>) -> BTreeMap<String, Sources> {
    let into = match w.into.is_empty() {
        true => crate::rules::fit::implicit(&meta.sql_order(), Some(columns.len())).to_vec(),
        false => w.into.clone(),
    };
    let mut out = BTreeMap::new();
    for (column, (_, mut sources)) in into.into_iter().zip(columns) {
        sources.remove(&(w.target.clone(), column.clone()));
        if !sources.is_empty() {
            out.entry(column).or_insert_with(Sources::new).extend(sources);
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

tokio::task_local! {
    /// Set around each query `inherited` plans: a view over `pondra.tags` is given the tags set, and asks for none taken.
    static PLANNING: ();
}

/// Every column of this lake that takes a tag from the columns its values come from, by `(object, column)`: worked out
/// over every table, view and materialized view, as the node sees them (`find.rs` shows a user the columns it sees).
/// (Asked again by a view it plans, one that reads `pondra.tags`: none, as that view's columns are no table's. It asked
/// itself without end, and the node's stack ran out.)
pub(crate) async fn inherited(lake: &Lake) -> Result<HashMap<(String, String), BTreeSet<Taken>>> {
    if PLANNING.try_with(|_| ()).is_ok() {
        return Ok(HashMap::new());
    }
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
            // (as a reader of the view plans it: its macros and functions read, by the lake's names whatever this session's path)
            let node = &crate::auth::Principal::node().scope;
            let columns = async { of_query(lake, &crate::routines::expand_stored(lake, &sql, node).await?, node).await };
            match Box::pin(PLANNING.scope((), columns)).await {
                Ok(columns) => edges.extend(columns.into_iter().map(|(column, sources)| ((name.clone(), column), sources))),
                Err(e) => eprintln!("column lineage: {name}'s query doesn't plan now, so its columns take no tags: {e:#}"), // (nor can it be read)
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
            ctx.sql("CREATE VIEW keyed AS SELECT id, name AS email, email AS name FROM people").await.unwrap(); // (a table that answers a plan)
            let df = ctx.sql(sql).await.unwrap();
            let names = df.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
            names.into_iter().zip(origins(&ctx, df.logical_plan()).await).map(|(n, s)| (n, s.into_iter().map(|(o, c)| format!("{o}.{c}")).collect())).collect()
        })
    }

    /// Each shape of a query, in DataFusion's own SQL (Pondra's own forms: `tests/forms/column_tags.slt`).
    #[test]
    fn every_shape_keeps_each_columns_own_sources() {
        for (what, sql, want) in [
            ("a grouping set is one expression of several columns", "SELECT name, email, grouping(name) AS g, sum(id) AS s FROM people GROUP BY ROLLUP (name, email)", "name<people.name email<people.email g< s<people.id"),
            ("sets of columns apart", "SELECT email, name, max(id) AS m FROM people GROUP BY GROUPING SETS ((name), (email))", "email<people.email name<people.name m<people.id"),
            ("a subquery's outer column", "SELECT id, (SELECT max(p.email || o.id) FROM orders o WHERE o.person = p.id) AS x FROM people p", "id<people.id x<orders.id,people.email"),
            ("rows written out that hold a query", "SELECT * FROM (VALUES (1, (SELECT max(email) FROM people)), (2, 'none')) AS v(id, mail)", "id< mail<people.email"),
            ("an unnested struct beside a column", "SELECT id, unnest(named_struct('a', email, 'b', name)) FROM people", "id<people.id a<people.email,people.name b<people.email,people.name"),
            ("a recursive query that moves a column's values", "WITH RECURSIVE r(a, b, n) AS (SELECT email, name, 1 FROM people UNION ALL SELECT b, a, n + 1 FROM r WHERE n < 3) SELECT a, n FROM r", "a<people.email,people.name n<"),
            ("a window's value, not its keys", "SELECT lag(email) OVER (PARTITION BY name ORDER BY id) AS before FROM people", "before<people.email"),
            ("a table that answers a plan is itself, by any alias", "SELECT k.email, (SELECT max(name) FROM keyed) AS top FROM keyed k", "email<keyed.email top<keyed.name"),
            ("a subquery called as such a table is not it", "SELECT email FROM (SELECT name AS email FROM people) AS keyed", "email<people.name"),
            ("DISTINCT ON", "SELECT DISTINCT ON (name) email FROM people ORDER BY name, id", "email<people.email"),
        ] {
            let got: Vec<String> = origins_of(sql).into_iter().map(|(n, s)| format!("{}<{}", n.rsplit('.').next().unwrap_or(&n), s.join(","))).collect();
            assert_eq!(got.join(" "), want, "{what}: {sql}");
        }
    }

    /// Which writes are looked at at all: a value that reads no column but its own isn't.
    #[test]
    fn a_write_is_traced_where_a_value_reads_another_column() {
        let of = |into: &[&str], values: &[&str]| {
            let (into, values): (Vec<String>, Vec<String>) = (into.iter().map(|s| s.to_string()).collect(), values.iter().map(|s| s.to_string()).collect());
            Write::of_values("t", &into, &values, "\"t\"", &["t", "excluded"]).map(|w| w.query)
        };
        for own in ["n + 1", "t.n - 1", "excluded.n", "now()", "'x'::text", "NULL", "upper(N)", "INTERVAL '1 day'", "DEFAULT"] {
            assert_eq!(of(&["n"], &[own]), None, "{own}");
        }
        assert_eq!(of(&["n", "b"], &["1", "email"]).unwrap(), "SELECT 1 AS \"__0\", email AS \"__1\" FROM \"t\"");
        assert_eq!(of(&["b", "n"], &["s.email", "default"]).unwrap(), "SELECT s.email AS \"__0\", NULL AS \"__1\" FROM \"t\"");
        assert!(of(&["n"], &["(SELECT max(email) FROM people)"]).is_some() && of(&["n"], &["\"N\""]).is_some());
        assert_eq!(of(&["n"], &["s.n"]).unwrap(), "SELECT s.n AS \"__0\" FROM \"t\"", "another table's column of its name");
        let inserted = |value: &str| Write::of_values("t", &["n".into()], &[value.into()], "s", &[]).is_some();
        assert!(inserted("n") && inserted("s.n") && !inserted("7"), "a MERGE's INSERT reads its source alone");
        let key = |q: &str| Write { target: "t".into(), query: q.into(), into: vec![], excluded: None }.key(&crate::auth::Principal::node().scope);
        assert_eq!(key("SELECT price * 7, 'a' FROM t"), key("SELECT  price * 19, 'b' FROM t"), "its numbers and strings aside");
        assert_ne!(key("SELECT price FROM t"), key("SELECT cost FROM t"));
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
