//! A WITH that writes, as Postgres runs one: `WITH moved AS (DELETE FROM orders WHERE status = 'done' RETURNING *) INSERT
//! INTO archive SELECT * FROM moved`, a write CTE whose rows the statement after it reads by its name, and a WITH before a
//! write, as `WITH src AS (SELECT …) INSERT INTO orders SELECT * FROM src`. The parts run in WITH order, each write once,
//! named or not, and the rows a write returns are bound by its name (`query::SENT`) for the parts after it. All of it is one
//! commit: in the caller's transaction, or one of its own (`txn::as_one`), so a part that fails writes nothing. Every part reads
//! the data as it was before the statement, as Postgres's one snapshot shows it: a query runs with what the parts before it wrote out
//! of its sight (`txn::reading_as`), and so does the query of an INSERT that reads such a table (`apart`). An UPDATE, a DELETE or an
//! upsert may change other rows of one (`txn::beside`), and is refused (0A000) where it reads one beside its own (`before`). Each part
//! runs through `routines::one_of`, so each write meets the checks a lone one does.
//!
//! A part that locks its rows is a step too (ADR-166), as a job queue takes its next jobs: `WITH next AS (SELECT id FROM jobs
//! WHERE … LIMIT 5 FOR UPDATE SKIP LOCKED) UPDATE jobs SET … FROM next WHERE jobs.id = next.id RETURNING jobs.*`, and one in a
//! subquery, `DELETE FROM jobs WHERE id IN (SELECT id FROM jobs … FOR UPDATE)`, taken out of it under a name of its own
//! (`hoisted`). Each runs as a locking read does (`txn::locked_part`), and what reads its rows sees them as they are under
//! their locks. With one, every CTE is a step, so the locks are taken in WITH order.

mod as_values;

use crate::app::App;
use crate::returning;
use crate::answer::Answer;
use crate::routines::{self, Who};
use crate::text::{ident, object, write_of};
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::{self, FromTable, Query, SetExpr, Statement, TableFactor, TableObject, Visitor, VisitorMut, With};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// A write word as a whole word, read before anything is parsed: `updated_at` and `is_deleted` are no write.
static WRITE_WORD: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\b(insert|update|delete|merge)\b").expect("a regex"));

const NESTED: &str = "a write CTE inside a subquery or a CTE's own WITH isn't taken here: write it in the top WITH";
const RECURSIVE: &str = "a write CTE in WITH RECURSIVE isn't taken here: write it in a WITH that isn't RECURSIVE";
const RECURSIVE_LOCK: &str = "FOR UPDATE or FOR SHARE in WITH RECURSIVE isn't taken here: write it in a WITH that isn't RECURSIVE";
const WITH_AROUND: &str = "a query that locks rows isn't taken here where it reads the WITH of a subquery it stands in: write that WITH at the start of the statement";
/// What the rows of a locked read taken out of a subquery go by, with its number (`hoisted`).
const LOCKED: &str = "pondra_locked_";
/// What the rows of an INSERT's query go by, with a number, where it runs apart from it (`write`).
const SOURCE: &str = "pondra_source_";
const NO_TABLE: &str = "a write in a WITH that writes something other than a table isn't taken here";

/// A WITH that writes, or a statement a part of which locks rows, taken apart: its steps in order, then the rest (the main statement, with the steps taken out of its WITH).
pub struct WithWrites {
    steps: Vec<Step>,
    /// The main statement as the steps leave it: a query, or a write (`INSERT`, `UPDATE`, `DELETE` or `MERGE`).
    rest: String,
    /// Does the main statement lock its rows (a query's own FOR UPDATE, after a WITH)?
    rest_locks: bool,
    /// The command's words for the answer: the main statement's, or `SELECT` for a query (`kind`).
    tag: &'static str,
    /// What a step that locks rows needs a right to do to them: to UPDATE them, as Postgres's FOR UPDATE does, or what the statement this one
    /// was made of does to them next (`returning::joined`).
    pub locks_to: crate::rights::Action,
    /// What each part reads and writes, the steps' in order and the rest's last, as `how` looks at them.
    parts: Vec<Part>,
    /// The names the WITH gives its CTEs, as SQL reads them.
    names: Vec<String>,
    /// The statement as it was sent: the views it names are looked up in its words.
    sql: String,
}

/// One step, in the order they run: a write CTE, a read that locks its rows, or a plain CTE that runs first.
enum Step {
    /// A write CTE: its statement (with its RETURNING, if any), the name its rows go by, its column list.
    Write { name: String, sql: String, returns: bool, columns: Vec<String> },
    /// A read that locks its rows: a CTE, with its column list, or one taken out of a subquery (`hoisted`).
    Locked { name: String, sql: String, columns: Vec<String> },
    /// A plain CTE run first, as `WITH [RECURSIVE] … SELECT * FROM name`, so a recursive one and its column list survive.
    Rows { name: String, sql: String },
}

/// What one part reads and writes, by table name: each name's last part, lowercased.
struct Part {
    reads: Vec<String>,
    write: Option<Write>,
    /// Does it lock the rows it reads (`Step::Locked`)?
    locks: bool,
}

impl Part {
    /// A query's, or a write's of `table` by `stmt`, which `node` holds: its own table, as it names it to write, is none it reads.
    fn of<V: ast::Visit>(node: &V, write: Option<(&Statement, String, bool)>) -> Part {
        let mut reads = relations(node);
        let write = write.map(|(stmt, table, apart)| Write { said: format!("{} {table}", word(stmt)), skips: skips(stmt), adds: adds(stmt), apart: adds(stmt) && apart, table });
        if let Some(own) = write.as_ref().and_then(|w| reads.iter().position(|r| *r == last(&w.table))) {
            reads.remove(own);
        }
        Part { reads, write, locks: false }
    }

    /// A read's that locks its rows.
    fn locked(q: &Query) -> Part { Part { locks: true, ..Part::of(q, None) } }
}

/// The table a part writes, as SQL names it, the words a refusal names the write by (`DELETE FROM orders`), whether it
/// skips the rows another writer's conflict with (`skips`), whether it only adds rows (`adds`), and whether its query can run apart from
/// it (`apart`).
struct Write {
    table: String,
    said: String,
    skips: bool,
    adds: bool,
    apart: bool,
}

/// Is it an `INSERT … ON CONFLICT DO NOTHING`, or an `INSERT OR IGNORE`?
fn skips(stmt: &Statement) -> bool {
    let Statement::Insert(i) = stmt else { return false };
    i.ignore || matches!(i.or, Some(ast::SqliteOnConflict::Ignore)) || matches!(&i.on, Some(ast::OnInsert::OnConflict(c)) if matches!(c.action, ast::OnConflictAction::DoNothing))
}

/// Is it an INSERT that changes no row there is: no upsert's DO UPDATE, REPLACE or OVERWRITE?
fn adds(stmt: &Statement) -> bool {
    let Statement::Insert(i) = stmt else { return false };
    let on = match &i.on { None => true, Some(ast::OnInsert::OnConflict(c)) => matches!(c.action, ast::OnConflictAction::DoNothing), Some(_) => false };
    on && !i.overwrite && !i.replace_into && !matches!(i.or, Some(ast::SqliteOnConflict::Replace))
}

/// Counts a statement's queries that write, and those that lock their rows, as the walk meets them.
#[derive(Default)]
struct Scan {
    writes: usize,
    locks: usize,
}

impl Visitor for Scan {
    type Break = ();

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        self.writes += usize::from(write_of(q).is_some());
        self.locks += usize::from(!q.locks.is_empty());
        ControlFlow::Continue(())
    }
}

/// Takes the lock clause off a query that reads one of the CTEs it knows alone: Postgres locks a query's tables, and a CTE's rows
/// are none's.
struct NoTable(Vec<String>);

impl NoTable {
    /// Over a query with a WITH: a CTE knows those before it (all of them beside RECURSIVE), its main query every one. So in
    /// `WITH jobs AS (SELECT … FROM jobs FOR UPDATE)` it is the table's rows that are locked.
    fn within(q: &mut Query) {
        let Some(mut with) = q.with.take() else { return };
        let mut known = NoTable(vec![]);
        if with.recursive {
            known.0.extend(with.cte_tables.iter().map(|c| ident(&c.alias.name)));
        }
        for c in &mut with.cte_tables {
            let _ = crate::walk::visit_mut(&mut *c.query, &mut known);
            known.0.push(ident(&c.alias.name));
        }
        let _ = crate::walk::visit_mut(q, &mut known);
        q.with = Some(with);
    }
}

impl VisitorMut for NoTable {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        let reads_cte = |s: &ast::Select| match s.from.as_slice() {
            [ast::TableWithJoins { relation: TableFactor::Table { name, .. }, joins }] => joins.is_empty() && self.0.contains(&object(name)),
            _ => false,
        };
        if !q.locks.is_empty() && matches!(&*q.body, SetExpr::Select(s) if reads_cte(s)) {
            q.locks.clear();
        }
        ControlFlow::Continue(())
    }
}

/// `NoTable::within` each query of a statement that has a WITH.
struct EachWith;

impl VisitorMut for EachWith {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        NoTable::within(q);
        ControlFlow::Continue(())
    }
}

/// Takes the reads that lock their rows out of a statement's subqueries, innermost first: each becomes a step, and what stood
/// there reads its rows by the step's name. One that reads the outer statement's columns has none there to read: refused as it
/// runs (`locked`). One that reads the WITH of a subquery around it breaks the walk.
struct Hoist {
    steps: Vec<(String, Query)>,
    /// How many were taken before, from the statement's other parts.
    before: usize,
    /// The WITH of each query around, outermost first, taken off while the walk is in it, and the names it gives there.
    around: Vec<(Option<With>, Vec<String>)>,
}

impl VisitorMut for Hoist {
    type Break = ();

    /// (its WITH's queries first, each of which knows those before it, or beside RECURSIVE every one)
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        let mut with = q.with.take();
        let ctes = with.as_mut().map(|w| (w.recursive, &mut w.cte_tables));
        let known = ctes.iter().filter(|(recursive, _)| *recursive).flat_map(|(_, ctes)| ctes.iter()).map(|c| ident(&c.alias.name)).collect();
        self.around.push((None, known));
        for c in ctes.into_iter().flat_map(|(_, ctes)| ctes) {
            crate::walk::visit_mut(&mut *c.query, self)?;
            self.around.last_mut().expect("its own").1.push(ident(&c.alias.name));
        }
        self.around.last_mut().expect("its own").0 = with;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        q.with = self.around.pop().and_then(|(with, _)| with);
        if !q.locks.is_empty() {
            if self.around.iter().any(|(_, known)| !known.is_empty()) && relations(q).iter().any(|r| self.around.iter().any(|(_, known)| known.contains(r))) {
                return ControlFlow::Break(());
            }
            let name = format!("{LOCKED}{}", self.before + self.steps.len() + 1);
            let named = crate::parsed::generic(&format!("SELECT * FROM {name}")).ok().and_then(|mut read| read.pop());
            if let Some(Statement::Query(read)) = named {
                self.steps.push((name, std::mem::replace(q, *read)));
            }
        }
        ControlFlow::Continue(())
    }
}

/// The locking reads of `part`'s subqueries, taken out of it (`Hoist`), after the `before` of its statement's other parts.
fn hoisted<P: ast::VisitMut>(part: &mut P, before: usize) -> Result<Vec<(String, Query)>> {
    let mut hoist = Hoist { steps: vec![], before, around: vec![] };
    match crate::walk::visit_mut(part, &mut hoist) {
        ControlFlow::Break(()) => Err(crate::codes::coded("0A000", WITH_AROUND)),
        ControlFlow::Continue(()) => Ok(hoist.steps),
    }
}

/// `sql` as a WITH that writes, a WITH before a write, or a statement a part of which locks rows: None when it is none of
/// them (a SELECT … FOR UPDATE with no other part is `txn::locked_read`'s). Err: refused (0A000), with the words that say
/// why, before anything runs. Reads no table and no view (`run` checks those with the node): it parses and nothing more.
pub fn of(sql: &str) -> Option<Result<WithWrites>> {
    if !(crate::text::head(sql) == "with" && WRITE_WORD.is_match(sql)) && !crate::txn::may_lock(sql) {
        return None; // (nearly every statement: not parsed here)
    }
    match build(sql) {
        Ok(None) => None,
        Ok(Some(w)) => Some(Ok(w)),
        Err(e) => Some(Err(e)),
    }
}

/// Does `sql` write in a WITH (one refused counts)?
pub fn writes(sql: &str) -> bool { of(sql).is_some_and(|w| w.map_or(true, |w| w.parts.iter().any(|p| p.write.is_some()))) }

/// `of`'s work: the statement taken apart, or None when it is none of those.
fn build(sql: &str) -> Result<Option<WithWrites>> {
    let Some(mut stmt) = crate::pg_types::one(sql) else { return Ok(None) };
    if crate::txn::may_lock(sql) {
        let _ = crate::walk::visit_mut(&mut stmt, &mut EachWith);
    }
    let mut scan = Scan::default();
    let _ = crate::walk::visit(&stmt, &mut scan);
    let with = match &mut stmt {
        Statement::Query(q) => q.with.take(),
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) => None,
        _ => return Ok(None),
    };
    // (the main statement, its WITH taken off: a query, or the write the query is)
    let mut main = match &stmt {
        Statement::Query(q) => write_stmt(q).cloned().unwrap_or(stmt),
        _ => stmt,
    };
    let main_locks = matches!(&main, Statement::Query(q) if !q.locks.is_empty());
    let (recursive, token) = with.as_ref().map_or((false, None), |w| (w.recursive, Some(w.with_token.clone())));
    let ctes = with.map(|w| w.cte_tables).unwrap_or_default();
    let cte_writes = ctes.iter().filter(|c| write_of(&c.query).is_some()).count();
    let writes = !matches!(main, Statement::Query(_));
    if scan.writes > cte_writes + usize::from(writes) {
        return Err(crate::codes::coded("0A000", NESTED));
    }
    // (a lock the main query has with no WITH before it is a locking read's)
    let locks = scan.locks > usize::from(main_locks && token.is_none());
    if !locks && (token.is_none() || !writes && cte_writes == 0) {
        return Ok(None);
    }
    if recursive && cte_writes > 0 {
        return Err(crate::codes::coded("0A000", RECURSIVE));
    }
    let quoted = |i: &ast::Ident| i.quote_style.is_some() && i.value.chars().any(|c| c.is_ascii_uppercase());
    if let Some(c) = ctes.iter().find(|c| quoted(&c.alias.name)) {
        return Err(crate::codes::coded("0A000", format!("WITH … CTE \"{}\" is quoted and isn't all lowercase: the session registers names in lowercase, so it would not be found: write the name in lowercase", c.alias.name.value)));
    }
    let last_write = ctes.iter().rposition(|c| write_of(&c.query).is_some());
    // (a write main that isn't `INSERT … SELECT` runs the plain CTEs after the last write first; the other mains keep them,
    // but where a part locks its rows)
    let moved = matches!(&main, Statement::Insert(ins) if ins.source.as_ref().is_some_and(|s| !matches!(*s.body, SetExpr::Values(_))));
    let all_steps = locks || (writes && !moved);
    let (mut steps, mut parts, mut tail, mut names) = (vec![], vec![], vec![], vec![]);
    let mut taken_out = 0;
    let mut take_out = |found: Vec<(String, Query)>, steps: &mut Vec<Step>, parts: &mut Vec<Part>| {
        taken_out += found.len();
        for (name, q) in found {
            parts.push(Part::locked(&q));
            steps.push(Step::Locked { name, sql: crate::text::sql(&Statement::Query(Box::new(q))), columns: vec![] });
        }
        taken_out
    };
    let mut taken = 0;
    for (i, mut c) in ctes.into_iter().enumerate() {
        let name = ident(&c.alias.name);
        names.push(name.clone());
        let columns = || c.alias.columns.iter().map(|d| ident(&d.name)).collect::<Vec<_>>();
        let own = std::mem::take(&mut c.query.locks);
        if locks {
            taken = take_out(hoisted(&mut *c.query, taken)?, &mut steps, &mut parts);
        }
        if recursive && (taken > 0 || !own.is_empty()) {
            return Err(crate::codes::coded("0A000", RECURSIVE_LOCK));
        }
        if !own.is_empty() {
            c.query.locks = own;
            parts.push(Part::locked(&c.query));
            steps.push(Step::Locked { name, columns: columns(), sql: crate::text::sql(&Statement::Query(c.query)) });
            continue;
        }
        match write_stmt(&c.query) {
            Some(stmt) => {
                let table = target(stmt).ok_or_else(|| crate::codes::coded("0A000", NO_TABLE))?;
                steps.push(Step::Write {
                    name,
                    sql: crate::text::sql(&Statement::Query(c.query.clone())), // (with its own WITH, if it has one)
                    returns: returns(stmt),
                    columns: columns(),
                });
                parts.push(Part::of(&*c.query, Some((stmt, table, apart(&Statement::Query(c.query.clone()), "s").is_some()))));
            }
            None if all_steps || last_write.is_some_and(|k| i < k) => {
                steps.push(Step::Rows { name, sql: format!("WITH {}{} SELECT * FROM {}", if recursive { "RECURSIVE " } else { "" }, c, c.alias.name) });
                parts.push(Part::of(&*c.query, None));
            }
            None => tail.push(c),
        }
    }
    if locks {
        // (its own lock clause is its own to run: `txn::locked_part`)
        let own = match &mut main { Statement::Query(q) => std::mem::take(&mut q.locks), _ => vec![] };
        take_out(hoisted(&mut main, taken)?, &mut steps, &mut parts);
        if let Statement::Query(q) = &mut main {
            q.locks = own;
        }
    }
    if let (false, Some(with_token)) = (tail.is_empty(), token) {
        match &mut main {
            Statement::Insert(ins) => {
                if let Some(src) = ins.source.as_mut() {
                    // (the plain CTEs go before any WITH the source has, as Postgres reads them: RECURSIVE kept)
                    let own = src.with.take();
                    let recursive = recursive || own.as_ref().is_some_and(|w| w.recursive);
                    tail.extend(own.into_iter().flat_map(|w| w.cte_tables));
                    src.with = Some(With { with_token, recursive, cte_tables: tail });
                }
            }
            Statement::Query(q) => q.with = Some(With { with_token, recursive, cte_tables: tail }),
            _ => {}
        }
    }
    parts.push(Part { locks: main_locks, ..Part::of(&main, target(&main).map(|table| (&main, table, apart(&main, "s").is_some()))) });
    // (a CTE without RETURNING runs, but nothing may name it: its rows aren't there to read)
    let read_by_another = |parts: &[Part], i: usize, name: &String| parts.iter().enumerate().any(|(j, p)| j != i && p.reads.contains(name));
    for (i, s) in steps.iter().enumerate() {
        if let Step::Write { name, returns: false, .. } = s {
            if read_by_another(&parts, i, name) {
                return Err(crate::codes::coded("0A000", format!("WITH query \"{name}\" does not have a RETURNING clause")));
            }
        }
    }
    // (a CTE that locks rows and that nothing names doesn't run, as in Postgres: the last first, so one only it names goes too)
    for i in (0..steps.len()).rev() {
        if matches!(&steps[i], Step::Locked { name, .. } if !read_by_another(&parts, i, name)) {
            steps.remove(i);
            parts.remove(i);
        }
    }
    let reads: Vec<Vec<String>> = parts.iter().map(|p| p.reads.clone()).collect();
    how(&parts, &reads, &names)?;
    let tag = match &main {
        Statement::Insert(_) => "INSERT",
        Statement::Update(_) => "UPDATE",
        Statement::Delete(_) => "DELETE",
        Statement::Merge(_) => "MERGE",
        _ => "SELECT",
    };
    Ok(Some(WithWrites { steps, rest: crate::text::sql(&main), rest_locks: main_locks, locks_to: crate::rights::Action::Lock, tag, parts, names, sql: sql.to_string() }))
}

/// How a part runs, beside what the write CTEs before it wrote: each part sees the data as it was before the statement, though they have
/// written by the time it runs.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Runs {
    /// As it is: no part wrote before it, or it reads no table.
    Now,
    /// Its query runs with what they wrote out of its sight (`txn::reading_as`): a query's, and an INSERT's that reads a table (`apart`).
    Apart,
    /// As it is, but refused where it reads a table that they changed (an ON DELETE CASCADE's too, `txn::changed_since`), or changes a row
    /// that they wrote (`txn::beside`).
    Beside,
}

/// How each part runs, by the names it reads (`reads`: through views too, when `run` asks), those of the statement's own parts (`names`) aside.
/// An UPDATE, a DELETE, a MERGE or an upsert reads where it writes, and a read that locks its rows locks the newest: refused where it reads
/// one of the tables written before it.
fn how(parts: &[Part], reads: &[Vec<String>], names: &[String]) -> Result<Vec<Runs>> {
    let mut wrote: Vec<&Write> = vec![];
    let mut out = vec![];
    for (p, reads) in parts.iter().zip(reads) {
        let tables = reads.iter().any(|r| !names.contains(r) && !r.starts_with(LOCKED));
        let apart = match &p.write { None => !p.locks, Some(w) => w.apart };
        if let Some(w) = wrote.iter().find(|w| !apart && reads.contains(&last(&w.table))) {
            return Err(both_read(&w.said, &w.table));
        }
        out.push(match &p.write {
            _ if wrote.is_empty() => Runs::Now,
            _ if tables && apart => Runs::Apart,
            Some(w) if !w.adds && wrote.iter().any(|o| last(&o.table) == last(&w.table)) => Runs::Beside,
            _ if tables => Runs::Beside,
            _ => Runs::Now,
        });
        wrote.extend(&p.write);
    }
    Ok(out)
}

/// The refusal of a part that reads `table`, which `said`, a part before it, changed, where it writes or locks rows.
fn both_read(said: &str, table: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("WITH … {said}: another part of the statement reads {table} where it writes or locks rows, and would see it as it was before the statement; run that part in a statement after this one"))
}

/// `stmt`, an INSERT, with its query taken out of it: that query, with the WITH before the INSERT, and the INSERT of its rows, by the name
/// `rows`. None: it has none to take, its rows are `VALUES`, which may say DEFAULT, both it and its query have a WITH, or its RETURNING reads
/// a table.
fn apart(stmt: &Statement, rows: &str) -> Option<(Statement, Statement)> {
    let (stmt, with) = match stmt {
        Statement::Query(q) => (write_stmt(q)?, q.with.as_ref()),
        s => (s, None),
    };
    let Statement::Insert(i) = stmt else { return None };
    let mut source = i.source.clone().filter(|q| !matches!(*q.body, SetExpr::Values(_)))?;
    if let Some(with) = with {
        if source.with.replace(with.clone()).is_some() {
            return None;
        }
    }
    let Some(Statement::Query(read)) = crate::parsed::generic(&format!("SELECT * FROM {rows}")).ok()?.pop() else { return None };
    let left = ast::Insert { source: Some(read), ..i.clone() };
    let left = Statement::Insert(left);
    (relations(&left).len() == 2).then_some((Statement::Query(source), left))
}

impl WithWrites {
    /// The kind of the answer (`INSERT`, `UPDATE`, `SELECT`): the main statement's.
    pub fn kind(&self) -> crate::answer::Kind { crate::answer::Kind::new(self.tag) }

    /// Does the main statement write, so that its answer is a write's? (Its part names a table.)
    fn rest_writes(&self) -> bool { self.parts.last().is_some_and(|p| p.write.is_some()) }

    /// Each part's text, the steps' in order and the rest's last.
    fn texts(&self) -> Vec<&str> {
        self.steps.iter().map(|s| match s { Step::Write { sql, .. } | Step::Locked { sql, .. } | Step::Rows { sql, .. } => sql.as_str() }).chain(std::iter::once(self.rest.as_str())).collect()
    }
}

/// Runs a WITH that writes, or a statement that locks rows in a part of it: the checks that need the node, then its steps and rest in one transaction (the caller's, or one of
/// its own: `txn::as_one`). A statement with no step to run first is a lone write, and runs as one. Where its client was told
/// its columns (`returning::promise`), one that answers others now is refused before that transaction commits, so nothing of it
/// is written: asked of the answer itself, as asking ahead of the steps would plan each of them once more at every run. Its
/// parts are asked nothing, as a step's RETURNING answers the next part, not the client.
pub async fn run(app: &App, w: &WithWrites, who: Who, job: Option<String>) -> Result<Answer> {
    names(app, w, &who.scope).await?;
    if w.steps.is_empty() && !w.rest_locks {
        return routines::one_of(app, &w.rest, who, job, false).await; // (a lone write: its own checks, and its job's; cut by its caller)
    }
    let reads = reads_with_views(app, w, &who.scope).await?;
    temps(w, &reads)?;
    let runs = how(&w.parts, &reads, &w.names)?;
    crate::txn::apart(app).await?; // (sent with others and no BEGIN: its parts land together, whatever each of them writes)
    if let (Some(j), false) = (&job, crate::txn::open()) {
        for p in &w.parts {
            if let Some(wr) = &p.write {
                let (other, name) = crate::ddl::resolve(&app.lake, &wr.table).await?;
                if other.is_none() && crate::txn::committed(&app.lake, j, &name).await? {
                    return Err(applied(j));
                }
            }
        }
    }
    let told = returning::promise();
    let go = |who: Who| {
        let (told, runs, reads) = (told.clone(), runs.clone(), reads.clone());
        async move {
            let answer = returning::promised(Arc::new(|_: &Schema| true), steps(app, w, &runs, &reads, who)).await?;
            match told.is_none_or(|told| told(&answer.schema)) {
                true => Ok(answer),
                false => Err(returning::changed()),
            }
        }
    };
    if crate::txn::open() {
        return go(who).await;
    }
    let skips = w.parts.iter().any(|p| p.write.as_ref().is_some_and(|w| w.skips));
    let out = crate::txn::as_one(app, job.clone(), skips, move || go(who.clone())).await?;
    out.ok_or_else(|| applied(job.as_deref().unwrap_or_default()))
}

/// The columns the answer will have, worked out without writing (a Postgres Describe). Each plain CTE is planned, and each write
/// with RETURNING answers its columns, under the rows of the parts before it; the rest answers its planned columns (a query), its
/// RETURNING's (a write with one), or none (a write without one).
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (what a door that describes a statement asks: `statement::described_here`)
pub async fn columns(app: &App, w: &WithWrites, scope: &crate::rights::Scope) -> Result<Option<SchemaRef>> {
    let mut sent = crate::query::SENT.try_with(|t| t.as_ref().clone()).unwrap_or_default();
    for step in &w.steps {
        let given = Arc::new(sent.clone());
        match step {
            Step::Write { name, sql, returns, columns: cols } => {
                if !*returns {
                    continue;
                }
                let Some(schema) = crate::query::SENT.scope(given, write_columns(app, sql, scope)).await? else { continue };
                sent.push((name.clone(), renamed(vec![RecordBatch::new_empty(schema)], name, cols)?));
            }
            Step::Locked { name, sql, columns: cols } => {
                let schema = crate::query::SENT.scope(given, planned(app, sql, scope)).await?;
                sent.push((name.clone(), renamed(vec![RecordBatch::new_empty(schema)], name, cols)?));
            }
            Step::Rows { name, sql } => {
                let schema = crate::query::SENT.scope(given, planned(app, sql, scope)).await?;
                sent.push((name.clone(), vec![RecordBatch::new_empty(schema)]));
            }
        }
    }
    crate::query::SENT.scope(Arc::new(sent), async {
        match w.rest_writes() {
            true => write_columns(app, &w.rest, scope).await,
            false => Ok(Some(planned(app, &w.rest, scope).await?)),
        }
    })
    .await
}

/// The statement's steps, in order, then its rest: each part's rows bound by its name (`query::SENT`) for the parts after it. It
/// runs in the transaction `run` gives it, so every part's writes land together, or none do, each part as `runs` says of what it reads (`how`).
async fn steps(app: &App, w: &WithWrites, runs: &[Runs], reads: &[Vec<String>], who: Who) -> Result<Answer> {
    let began = if runs.iter().any(|r| *r != Runs::Now) { crate::txn::as_began().map(Arc::new) } else { None };
    let before = |i: usize| began.as_ref().filter(|_| runs[i] != Runs::Now).map(|began| Before { runs: runs[i], began, reads: &reads[i] });
    let mut sent = crate::query::SENT.try_with(|t| t.as_ref().clone()).unwrap_or_default();
    for (i, step) in w.steps.iter().enumerate() {
        match step {
            Step::Write { name, sql, returns, columns } => {
                let out = write(app, sql, &mut sent, before(i), who.clone()).await?;
                if *returns {
                    let rows = match out.whole().await? {
                        w if w.is_rows() => w.rows,
                        _ => vec![],
                    };
                    sent.push((name.clone(), renamed(rows, name, columns)?));
                }
            }
            Step::Locked { name, sql, columns } => {
                unchanged(before(i))?;
                let rows = crate::query::SENT.scope(Arc::new(sent.clone()), locked(app, w, name, sql, &who)).await?;
                sent.push((name.clone(), renamed(rows, name, columns)?));
            }
            Step::Rows { name, sql } => {
                let rows = read(app, sql, &sent, before(i), who.clone()).await?;
                sent.push((name.clone(), rows));
            }
        }
    }
    let last = before(w.steps.len());
    match w.rest_writes() {
        true => write(app, &w.rest, &mut sent, last, who).await, // (cut by its caller, `routines::one_of`)
        false if w.rest_locks => {
            unchanged(last)?;
            Ok(Answer::rows(crate::query::SENT.scope(Arc::new(sent), crate::txn::locked_part(app, &w.rest, crate::rights::Action::Lock, &who)).await?))
        }
        false => Ok(Answer::rows(read(app, &w.rest, &sent, last, who).await?)),
    }
}

/// What the transaction kept as the statement began, for a part that doesn't run as it is: how it runs, and what it reads (`steps`).
#[derive(Clone, Copy)]
struct Before<'a> {
    runs: Runs,
    began: &'a Arc<crate::txn::Began>,
    reads: &'a [String],
}

/// Refuses a part that reads a table which the parts before it changed, by name or by what follows a FOREIGN KEY (`Runs::Beside`).
fn unchanged(before: Option<Before<'_>>) -> Result<()> {
    let Some(Before { began, reads, .. }) = before else { return Ok(()) };
    match crate::txn::changed_since(began).into_iter().find(|t| reads.contains(&last(t))) {
        Some(table) => Err(both_read("…", &table)),
        None => Ok(()),
    }
}

/// A part that reads, over the rows of the parts before it (`sent`) and, where they wrote, the data as it was before them.
async fn read(app: &App, sql: &str, sent: &[(String, Vec<RecordBatch>)], before: Option<Before<'_>>, who: Who) -> Result<Vec<RecordBatch>> {
    let rows = crate::query::SENT.scope(Arc::new(sent.to_vec()), rows_of(app, sql, who));
    match before {
        Some(b) => crate::txn::reading_as(b.began, rows).await?,
        None => rows.await,
    }
}

/// A part that writes, over the rows of the parts before it. An INSERT whose query runs apart from it is two: the query, then the INSERT
/// of its rows, under a name that no part has.
async fn write(app: &App, sql: &str, sent: &mut Vec<(String, Vec<RecordBatch>)>, before: Option<Before<'_>>, who: Who) -> Result<Answer> {
    let sql = match before {
        Some(b) if b.runs == Runs::Apart => {
            let rows = format!("{SOURCE}{}", sent.len() + 1);
            let (source, insert) = apart(&crate::pg_types::one(sql).context("a write")?, &rows).with_context(|| format!("an INSERT's query, to run apart from it: {sql}"))?;
            let read = read(app, &crate::text::sql(&source), sent, before, who.clone()).await?;
            sent.push((rows, read.into_iter().map(apart_names).collect::<Result<_>>()?));
            std::borrow::Cow::Owned(crate::text::sql(&insert))
        }
        _ => {
            unchanged(before)?;
            as_values::written(sql, sent).map_or(std::borrow::Cow::Borrowed(sql), std::borrow::Cow::Owned)
        }
    };
    let run = crate::query::SENT.scope(Arc::new(sent.clone()), routines::one_of(app, &sql, who, None, false));
    match before {
        Some(b) if b.runs == Runs::Beside => crate::txn::beside(b.began, run).await,
        _ => run.await,
    }
}

/// `rows` whose columns have a name each: a query may give two one name (`SELECT a.*, b.*`), a table it is read from may not.
fn apart_names(rows: RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema();
    let names: std::collections::HashSet<&String> = schema.fields().iter().map(|f| f.name()).collect();
    if names.len() == schema.fields().len() {
        return Ok(rows);
    }
    let fields: Vec<_> = schema.fields().iter().enumerate().map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}"))).collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), rows.columns().to_vec())?)
}

/// The rows of a step that locks them (`txn::locked_part`). One taken out of a subquery reads no column of the statement it
/// stood in, and an unknown one says so.
async fn locked(app: &App, w: &WithWrites, name: &str, sql: &str, who: &Who) -> Result<Vec<RecordBatch>> {
    crate::txn::locked_part(app, sql, w.locks_to, who).await.map_err(|e| match name.starts_with(LOCKED) && crate::codes::of(&e) == "42703" {
        true => crate::codes::coded("42703", format!("{e} (a subquery that locks rows runs before the statement it is in, and can't read its columns)")),
        false => e,
    })
}

/// A query's rows as `routines::one_of` answers one: with this node's files when its caller may read them (`files`).
async fn rows_of(app: &App, sql: &str, who: Who) -> Result<Vec<RecordBatch>> {
    match who.files {
        true => app.query_as(&crate::sys::planned(sql)?, None, Some("0"), true, &who.scope).await,
        false => app.query(sql, None, &who.scope).await,
    }
}

/// The rows of a write whose CTE has a column list (`m(a, b) AS (DELETE … RETURNING x, y)`), with those names: as Postgres renames
/// them, the first columns get the names and the rest keep theirs. More names than columns is refused (42601), as Postgres refuses it.
/// Two of one name are told apart as a query's are (`id`, `id_1`).
fn renamed(rows: Vec<RecordBatch>, name: &str, names: &[String]) -> Result<Vec<RecordBatch>> {
    rows.into_iter()
        .map(|b| {
            let schema = b.schema();
            if names.len() > schema.fields().len() {
                return Err(crate::codes::coded("42601", format!("WITH query \"{name}\" has {} columns available but {} columns specified", schema.fields().len(), names.len())));
            }
            let fields: Vec<_> = schema.fields().iter().enumerate().map(|(i, f)| match names.get(i) {
                Some(n) => f.as_ref().clone().with_name(n),
                None => f.as_ref().clone(),
            }).collect();
            let named = crate::headings::apart(&Schema::new_with_metadata(fields, schema.metadata().clone()));
            let count = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            Ok(RecordBatch::try_new_with_options(Arc::new(named), b.columns().to_vec(), &count)?)
        })
        .collect()
}

/// The columns a write answers with, worked out without writing: a WITH's own (`columns`), a RETURNING's, and none for a write
/// without one.
async fn write_columns(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<Option<SchemaRef>> {
    if let Some(w) = of(sql) {
        return Box::pin(columns(app, &w?, scope)).await;
    }
    match returning::of(sql) {
        Some(r) => Ok(Some(returning::columns(app, &r, scope).await?)),
        None => Ok(None),
    }
}

/// The schema a query answers with, planned and not run (here, and for Flight's empty answers and its plans: `flight.rs`).
pub(crate) async fn planned(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<SchemaRef> {
    let ctx = crate::pg_catalog::session_for_write(&app.lake, sql, None, scope).await?;
    let df = crate::engine::sql(&ctx, &crate::sys::planned(sql)?).await?;
    Ok(Arc::new(crate::answer::arrow_schema(crate::query::described(&ctx, df.logical_plan())?.as_arrow()))) // (refused as its run would be)
}

/// A CTE named like a temporary table or view, or a stored view, would be read in place of the CTE: refused, before anything runs.
async fn names(app: &App, w: &WithWrites, scope: &crate::rights::Scope) -> Result<()> {
    if w.names.is_empty() {
        return Ok(());
    }
    let (tables, views) = crate::temp::listed();
    let stored = crate::query::stored_views(&app.lake, &w.sql, false, scope).await?;
    for n in &w.names {
        let temp = tables.iter().any(|(t, _)| t == n) || views.iter().any(|(v, _)| v == n);
        if temp || stored.iter().any(|(v, _)| v == n) {
            return Err(crate::codes::coded("0A000", format!("WITH … CTE \"{n}\" is a temporary table or view, or a stored view, and the statement would read it in place of the CTE: name the CTE something else")));
        }
    }
    Ok(())
}

/// A table of the session's own changes at once, in sight of whatever reads it next: one that a part wrote is neither read nor changed by one
/// after it, which would see it as the statement left it.
fn temps(w: &WithWrites, reads: &[Vec<String>]) -> Result<()> {
    let (own, _) = crate::temp::listed();
    for (i, wrote) in w.parts.iter().enumerate().filter_map(|(i, p)| Some((i, p.write.as_ref()?))).filter(|(_, wrote)| own.iter().any(|(t, _)| *t == wrote.table)) {
        let again = |(p, reads): (&Part, &Vec<String>)| reads.contains(&last(&wrote.table)) || p.write.as_ref().is_some_and(|w| w.table == wrote.table && !w.adds);
        if w.parts.iter().zip(reads).skip(i + 1).any(again) {
            return Err(crate::codes::coded("0A000", format!("WITH … {}: another part of the statement reads or changes {}, a temporary table, and would see what this one wrote; run that part in a statement after this one", wrote.said, wrote.table)));
        }
    }
    Ok(())
}

/// What each part reads, as `how` looks at it: its own names, and those of the views it names (stored or temporary, and the views
/// those name), as the views' text reads them.
async fn reads_with_views(app: &App, w: &WithWrites, scope: &crate::rights::Scope) -> Result<Vec<Vec<String>>> {
    let mut out = vec![];
    for (p, text) in w.parts.iter().zip(w.texts()) {
        let temps = crate::temp::views(text);
        let mut all = text.to_string();
        for (_, v) in &temps {
            all.push(' ');
            all.push_str(v);
        }
        let stored = crate::query::stored_views(&app.lake, &all, false, scope).await?;
        let mut reads = p.reads.clone();
        for v in temps.iter().map(|(_, v)| v).chain(stored.iter().map(|(_, v)| v)) {
            reads.extend(pg_relations(v));
        }
        out.push(reads);
    }
    Ok(out)
}

/// A job sent again, after its first send committed: refused before anything runs, as `returning::write` refuses one.
fn applied(job: &str) -> anyhow::Error {
    crate::codes::coded("55000", format!("WITH … with job {job} was applied already, by an earlier send of it: its rows went with that answer and aren't kept"))
}

/// The write a query is, as its statement (`INSERT`, `UPDATE`, `DELETE` or `MERGE`), or None for one that only reads.
fn write_stmt(q: &Query) -> Option<&Statement> {
    match &*q.body {
        SetExpr::Insert(s) | SetExpr::Update(s) | SetExpr::Delete(s) | SetExpr::Merge(s) => Some(s),
        _ => None,
    }
}

/// The table a write statement writes, as SQL names it (None for a write into something that isn't a table).
fn target(s: &Statement) -> Option<String> {
    let relation = match s {
        Statement::Insert(i) => {
            return match &i.table {
                TableObject::TableName(n) => Some(object(n)),
                _ => None,
            }
        }
        Statement::Update(u) => &u.table.relation,
        Statement::Delete(d) => {
            let (FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t)) = &d.from;
            &t.first()?.relation
        }
        Statement::Merge(m) => &m.table,
        _ => return None,
    };
    match relation {
        TableFactor::Table { name, .. } => Some(object(name)),
        _ => None,
    }
}

/// The words a write statement opens with, as a refusal names it (`DELETE FROM orders`).
fn word(s: &Statement) -> &'static str {
    match s {
        Statement::Insert(_) => "INSERT INTO",
        Statement::Update(_) => "UPDATE",
        Statement::Delete(_) => "DELETE FROM",
        Statement::Merge(_) => "MERGE INTO",
        _ => "",
    }
}

/// Does a write statement answer rows: does it have a RETURNING?
fn returns(s: &Statement) -> bool {
    match s {
        Statement::Insert(i) => i.returning.is_some(),
        Statement::Update(u) => u.returning.is_some(),
        Statement::Delete(d) => d.returning.is_some(),
        Statement::Merge(m) => matches!(m.output, Some(ast::OutputClause::Returning { .. })),
        _ => false,
    }
}

/// The names a query or statement reads, each by its last part, lowercased: what `walk::visit_relations` finds.
fn relations<V: ast::Visit>(node: &V) -> Vec<String> {
    let mut out = vec![];
    let _ = crate::walk::visit_relations(node, |n: &ast::ObjectName| {
        out.push(last(&object(n)));
        ControlFlow::<()>::Continue(())
    });
    out
}

/// The names a view's text reads (`relations`), read from the text as it is stored; none when the text won't parse.
fn pg_relations(text: &str) -> Vec<String> { crate::pg_types::one(text).map(|s| relations(&s)).unwrap_or_default() }

/// A name's last part, lowercased: how the checks compare table names (`lake.schema.t` and `t` are one table here).
fn last(name: &str) -> String { name.rsplit('.').next().unwrap_or(name).to_ascii_lowercase() }

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of the steps, in order.
    fn step_names(w: &WithWrites) -> Vec<&str> {
        w.steps.iter().map(|s| match s { Step::Write { name, .. } | Step::Locked { name, .. } | Step::Rows { name, .. } => name.as_str() }).collect()
    }

    /// The code `sql` is refused with, or None when it is taken or is neither a WITH that writes nor one before a write.
    fn refused(sql: &str) -> Option<&'static str> {
        match of(sql)? {
            Err(e) => Some(crate::codes::of(&e)),
            Ok(_) => None,
        }
    }

    #[test]
    fn examples_split_into_steps_and_rest() {
        // (1) a write CTE moves rows into the statement after it
        let moved = of("WITH moved AS (DELETE FROM orders WHERE status = 'done' RETURNING *) INSERT INTO archive SELECT * FROM moved").unwrap().unwrap();
        assert_eq!(step_names(&moved), vec!["moved"]);
        assert!(matches!(&moved.steps[0], Step::Write { sql, returns: true, columns, .. } if sql.starts_with("DELETE FROM orders") && columns.is_empty()));
        assert!(moved.rest.starts_with("INSERT INTO archive") && moved.rest.contains("FROM moved"));
        assert_eq!(moved.kind().prefix(), "INSERT 0");
        // (2) two write CTEs, the second reading the first's rows, and a query over the second's
        let chained = of("WITH ins AS (INSERT INTO parent (name) VALUES ('a') RETURNING id), kid AS (INSERT INTO child SELECT id, 'x' FROM ins RETURNING *) SELECT count(*) AS n FROM kid").unwrap().unwrap();
        assert_eq!(step_names(&chained), vec!["ins", "kid"]);
        assert!(chained.rest.starts_with("SELECT") && chained.rest.contains("FROM kid"));
        assert_eq!(chained.kind().prefix(), "SELECT");
        // (3) a plain CTE with no write CTE: it moves into the INSERT's source, and no step runs first
        let src = of("WITH src AS (SELECT 20 AS id, 'new' AS status, 1 AS amount) INSERT INTO orders SELECT * FROM src").unwrap().unwrap();
        assert!(step_names(&src).is_empty());
        assert!(src.rest.starts_with("INSERT INTO orders") && src.rest.contains("WITH src AS") && src.rest.contains("SELECT * FROM src"));
        assert_eq!(src.kind().prefix(), "INSERT 0");
        // (4) a plain CTE before an UPDATE is a step, as a plain CTE before a write is
        let update = of("WITH c AS (SELECT 1 AS id) UPDATE orders SET status = 'seen' FROM c WHERE orders.id = c.id").unwrap().unwrap();
        assert_eq!(step_names(&update), vec!["c"]);
        assert!(matches!(&update.steps[0], Step::Rows { sql, .. } if sql.starts_with("WITH c AS") && sql.ends_with("SELECT * FROM c")));
        assert!(update.rest.starts_with("UPDATE orders"));
        // a plain CTE before a write keeps its column list
        let listed = of("WITH c(x) AS (SELECT 1) DELETE FROM orders WHERE id IN (SELECT x FROM c) RETURNING *").unwrap().unwrap();
        assert!(matches!(&listed.steps[0], Step::Rows { sql, .. } if sql.contains("c (x) AS")));
    }

    #[test]
    fn a_column_list_renames_and_a_write_without_returning_is_a_step() {
        let w = of("WITH m(k) AS (DELETE FROM archive WHERE id = 20 RETURNING id) SELECT k FROM m").unwrap().unwrap();
        assert!(matches!(&w.steps[0], Step::Write { columns, .. } if columns == &["k".to_string()]));
        let unnamed = of("WITH d AS (DELETE FROM orders WHERE id = 10) SELECT 1 AS one").unwrap().unwrap();
        assert!(matches!(&unnamed.steps[0], Step::Write { returns: false, .. }));
    }

    /// A form only the fallback dialect's hooks read (a list comprehension) is found as generic's forms are: a write's
    /// RETURNING (`returning::of`) and a WITH that writes, which the front then reads with the hooks (11-09 audit L11).
    #[test]
    fn a_form_the_hooks_read_returns_and_writes_as_any() {
        let r = crate::returning::of("INSERT INTO t SELECT [x * 2 FOR x IN l] FROM s RETURNING *").expect("a write with RETURNING");
        assert!(r.write.contains("array_transform") && !r.write.contains("RETURNING"), "{}", r.write);
        let w = of("WITH w AS (INSERT INTO t SELECT [x FOR x IN l IF x > 0] FROM s RETURNING *) SELECT count(*) AS n FROM w").unwrap().unwrap();
        assert_eq!(step_names(&w), vec!["w"]);
        assert!(matches!(&w.steps[0], Step::Write { sql, returns: true, .. } if sql.contains("array_filter")), "{:?}", step_names(&w));
    }

    #[test]
    fn syntactic_refusals_are_0a000() {
        let cases = [
            ("WITH m AS (MERGE INTO orders USING src ON orders.id = src.id WHEN MATCHED THEN UPDATE SET status = src.status) SELECT * FROM m", "does not have a RETURNING clause"),
            ("WITH RECURSIVE d AS (DELETE FROM orders RETURNING *) SELECT * FROM d", "WITH RECURSIVE"),
            ("WITH c AS (SELECT * FROM (WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d) AS x) SELECT * FROM c", "top WITH"),
            ("WITH d AS (WITH e AS (DELETE FROM archive RETURNING *) DELETE FROM orders RETURNING *) SELECT * FROM d", "top WITH"),
            ("WITH d AS (DELETE FROM orders WHERE id = 1) SELECT * FROM d", "does not have a RETURNING clause"),
            ("WITH RECURSIVE l AS (SELECT * FROM orders FOR UPDATE) SELECT * FROM l", "WITH RECURSIVE"),
            ("WITH d AS (DELETE FROM orders RETURNING *), l AS (SELECT * FROM orders FOR UPDATE) SELECT * FROM l, d", "DELETE FROM orders"),
            ("WITH \"Mixed\" AS (DELETE FROM orders RETURNING *) SELECT * FROM \"Mixed\"", "isn't all lowercase"),
            ("WITH d AS (DELETE FROM orders WHERE id = 3 RETURNING *) UPDATE archive SET amount = o.amount FROM orders o WHERE o.id = archive.id", "DELETE FROM orders"),
            ("WITH d AS (DELETE FROM orders WHERE id = 3 RETURNING *) DELETE FROM orders WHERE amount > (SELECT avg(amount) FROM orders)", "DELETE FROM orders"),
            ("WITH a AS (DELETE FROM orders RETURNING *) INSERT INTO archive VALUES ((SELECT max(id) FROM orders), 'x', 1)", "DELETE FROM orders"),
            ("WITH a AS (DELETE FROM orders RETURNING *) INSERT INTO archive SELECT * FROM a RETURNING (SELECT count(*) FROM orders)", "DELETE FROM orders"),
        ];
        for (sql, words) in cases {
            let e = of(sql).unwrap_or_else(|| panic!("not refused: {sql}")).err().unwrap_or_else(|| panic!("taken: {sql}"));
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(e.to_string().contains(words), "{sql}: {e}");
        }
    }

    /// How each part runs beside what the parts before it wrote (ADR-194).
    #[test]
    fn a_part_runs_beside_what_those_before_it_wrote() {
        use Runs::{Apart, Beside, Now};
        let runs = |sql: &str| {
            let w = of(sql).unwrap_or_else(|| panic!("not taken apart: {sql}")).unwrap_or_else(|e| panic!("{sql}: {e}"));
            how(&w.parts, &w.parts.iter().map(|p| p.reads.clone()).collect::<Vec<_>>(), &w.names).unwrap()
        };
        // (nothing before it wrote, or it reads other parts' rows alone; a query after a write; an INSERT that reads a table, by a WITH of its own too; one that reads no table)
        assert_eq!(runs("WITH was AS (SELECT * FROM a), w AS (UPDATE a SET n = 1 RETURNING id) SELECT * FROM was JOIN w USING (id)"), [Now, Now, Now]);
        assert_eq!(runs("WITH i AS (INSERT INTO a (n) VALUES (1) ON CONFLICT DO NOTHING RETURNING id) SELECT id FROM i UNION ALL SELECT id FROM a WHERE n = 1"), [Now, Apart]);
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *) INSERT INTO b SELECT * FROM d WHERE id IN (SELECT id FROM a)"), [Now, Apart]);
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *), i AS (WITH x AS (SELECT * FROM a) INSERT INTO b SELECT * FROM x RETURNING *) SELECT count(*) FROM i"), [Now, Apart, Now]);
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *) INSERT INTO b SELECT * FROM d"), [Now, Now]);
        // (another table than one wrote may have changed with it, by a FOREIGN KEY)
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *) INSERT INTO b SELECT * FROM c"), [Now, Apart]);
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *) DELETE FROM b WHERE id IN (SELECT id FROM c)"), [Now, Beside]);
        // (rows added to a table a part before it wrote; its rows changed: `txn::beside`)
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *) INSERT INTO a SELECT * FROM d"), [Now, Now]);
        assert_eq!(runs("WITH d AS (DELETE FROM a RETURNING *), i AS (INSERT INTO a VALUES (1)) SELECT * FROM d"), [Now, Now, Now]);
        assert_eq!(runs("WITH u AS (UPDATE a SET n = 1 WHERE id = 1) UPDATE a SET n = 2 WHERE id = 2"), [Now, Beside]);
        assert_eq!(runs("WITH u AS (UPDATE a SET n = 1 WHERE id = 1) INSERT INTO a VALUES (2, 2) ON CONFLICT (id) DO UPDATE SET n = 2"), [Now, Beside]);
        assert_eq!(runs("WITH u AS (UPDATE a SET n = 1 WHERE id = 1) DELETE FROM b"), [Now, Now]);
    }

    /// A part that locks its rows is a step (ADR-166): as job queues write it, a CTE; and a subquery's, taken out of it under a
    /// name of its own, innermost first.
    #[test]
    fn a_part_that_locks_its_rows_is_a_step() {
        let step = |sql: &str| {
            let w = of(sql).unwrap_or_else(|| panic!("not taken apart: {sql}")).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let steps: Vec<String> = w.steps.iter().map(|s| match s {
                Step::Write { name, sql, .. } => format!("{name} writes {sql}"),
                Step::Locked { name, sql, columns } => format!("{name}({}) locks {sql}", columns.join(", ")),
                Step::Rows { name, .. } => format!("{name} reads"),
            }).collect();
            (steps, w.rest, w.rest_locks)
        };
        let one = |s: &str| vec![s.to_string()];
        let next = "WITH next AS (SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED) UPDATE jobs AS j SET state = 'on' FROM next WHERE j.id = next.id RETURNING j.id";
        assert_eq!(step(next), (one("next() locks SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 5 FOR UPDATE SKIP LOCKED"), "UPDATE jobs AS j SET state = 'on' FROM next WHERE j.id = next.id RETURNING j.id".into(), false));
        assert_eq!(of(next).unwrap().unwrap().kind().prefix(), "UPDATE");
        let inside = "DELETE FROM jobs WHERE id = (SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id";
        assert_eq!(step(inside), (one("pondra_locked_1() locks SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"), "DELETE FROM jobs WHERE id = (SELECT * FROM pondra_locked_1) RETURNING id".into(), false));
        // (every CTE is a step beside a lock, before the locks of the statement after them; each lock in its own place)
        let (steps, rest, own) = step("WITH q(name) AS (SELECT 'a'), l(k) AS (SELECT id FROM a WHERE x IN (SELECT x FROM b FOR SHARE) FOR UPDATE) SELECT * FROM c WHERE id IN (SELECT k FROM l) AND name IN (SELECT name FROM q) FOR UPDATE NOWAIT");
        assert_eq!(steps, vec!["q reads", "pondra_locked_1() locks SELECT x FROM b FOR SHARE", "l(k) locks SELECT id FROM a WHERE x IN (SELECT * FROM pondra_locked_1) FOR UPDATE"]);
        assert!(own && rest.ends_with("FOR UPDATE NOWAIT") && !rest.contains("WITH"), "{rest}");
        let (steps, ..) = step("INSERT INTO done SELECT * FROM (SELECT * FROM a FOR UPDATE) AS x WHERE id IN (SELECT id FROM b FOR UPDATE)");
        assert_eq!(steps.len(), 2, "{steps:?}");
        // (a CTE that has its table's name locks the table's rows, and one after it reads the CTE)
        let named = "WITH jobs AS (SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE), again AS (SELECT id FROM jobs FOR UPDATE) UPDATE public.jobs SET state = 'on' FROM jobs JOIN again USING (id) WHERE public.jobs.id = again.id";
        assert_eq!(step(named).0, vec!["jobs() locks SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE", "again reads"]);
        // (one nothing names doesn't run, nor one only it names)
        assert_eq!(step("WITH a AS (SELECT * FROM t FOR UPDATE), b AS (SELECT * FROM t WHERE id IN (SELECT id FROM a) FOR UPDATE) SELECT 1"), (vec![], "SELECT 1".into(), false));
        // (a SELECT … FOR UPDATE alone is a locking read's, and a CTE's rows are no table's to lock, as in Postgres)
        for plain in ["SELECT * FROM t FOR UPDATE", "SELECT * FROM t WHERE id IN (SELECT id FROM u) FOR UPDATE", "WITH c AS (SELECT 1 AS id) SELECT * FROM c FOR UPDATE", "SELECT 'for update' FROM t"] {
            assert!(of(plain).is_none(), "{plain}");
        }
        // (wherever its WITH stands: no table's in a subquery's or a CTE's own either, and the table it is named as where it reads that)
        assert!(of("SELECT * FROM (WITH c AS (SELECT 1 AS id) SELECT * FROM c FOR UPDATE) AS x").is_none());
        let (steps, rest, _) = step("SELECT * FROM (WITH t AS (SELECT id FROM t FOR UPDATE) SELECT * FROM t FOR UPDATE) AS x");
        assert_eq!((steps, rest.as_str()), (one("pondra_locked_1() locks SELECT id FROM t FOR UPDATE"), "SELECT * FROM (WITH t AS (SELECT * FROM pondra_locked_1) SELECT * FROM t) AS x"));
        assert_eq!(step("WITH n AS (WITH c AS (SELECT 1 AS id) SELECT t.id FROM t JOIN c USING (id) FOR UPDATE OF t) SELECT * FROM n").0, one("n() locks WITH c AS (SELECT 1 AS id) SELECT t.id FROM t JOIN c USING(id) FOR UPDATE OF t"));
        assert_eq!(refused("SELECT * FROM (WITH c AS (SELECT 1 AS id) SELECT * FROM (SELECT t.id FROM t JOIN c USING (id) FOR UPDATE OF t) AS y) AS x"), Some("0A000"));
        assert_eq!(step("WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d FOR UPDATE"), (one("d writes DELETE FROM orders RETURNING *"), "SELECT * FROM d".into(), false));
        assert!(writes(next) && writes(inside) && !writes("WITH l AS (SELECT * FROM t FOR UPDATE) SELECT * FROM l"));
    }

    #[test]
    fn a_write_cte_may_read_its_own_table_and_plain_queries_are_neither() {
        assert_eq!(refused("WITH d AS (DELETE FROM orders WHERE id IN (SELECT id FROM orders) RETURNING *) SELECT * FROM d"), None);
        assert!(of("WITH d AS (DELETE FROM orders WHERE id IN (SELECT id FROM orders) RETURNING *) SELECT * FROM d").unwrap().is_ok());
        // (a part before the write has read its table by then, as a statement that answers a row as it was and as it is)
        let was = of("WITH was AS (SELECT * FROM orders), now AS (UPDATE orders SET status = 'x' RETURNING *) SELECT was.status, now.status FROM was JOIN now ON was.id = now.id").unwrap().unwrap();
        assert_eq!(step_names(&was), vec!["was", "now"]);
        assert!(of("WITH c AS (SELECT 1) SELECT * FROM c").is_none());
        assert!(of("SELECT 1").is_none());
        assert!(of("WITH c AS (SELECT updated_at FROM t) SELECT * FROM c").is_none());
    }
}
