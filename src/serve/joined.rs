//! A row with its parents' columns, answered with no plan: `SELECT … FROM a [alias] (JOIN | INNER JOIN | LEFT [OUTER] JOIN) b [alias]
//! ON <b's key = columns of a> WHERE <a's condition>`, as an application's library sends for a row and its parent. A plan takes
//! 4.5 ms to answer it, nearly all of it planning, where a lookup by key takes 0.1 ms: so `a`'s rows are found as a point's are (by
//! key, or by another column: `by_column`), and each other table's row by key, one batched lookup a table (`found_many`).
//!
//! It takes only what it can answer exactly as the plan would: an `ON` that is each key column of the table it joins, equal to a
//! column of a table before it; a condition on `a` alone; items and sorts of the columns of the tables named. Anything else is a
//! plan's (None). Its lookups follow one another, each of its table as it is by then: the caller keeps the answer only where none
//! of the tables changed meanwhile (`statement::unplanned`, invariant 584).
use super::*;
use crate::history::Columns;
use crate::pg_types::{Places, Shape, Ty};
use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast, take_record_batch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::ast::{Expr, Join, JoinConstraint, JoinOperator, Query, Select, SelectItem, SelectItemQualifiedWildcardKind};
use std::ops::ControlFlow;

/// A join answered by key: its first table's rows (`first`: by its key or by another column, as a point's, with the page the
/// statement asks), then each other table's row by key (`steps`), and the answer's columns (`gives`: the table and column each is,
/// and what it is called).
#[derive(Clone)]
pub struct Joined {
    pub first: Point,
    steps: Vec<Step>,
    gives: Vec<(usize, String)>,
    shown: Vec<String>,
    types: Vec<Option<Ty>>,
    schema: SchemaRef,
    places: Places,
    pub uses: Columns,          // every column it reads: those it names, and those its joins are by
    rest: Arc<by_column::Rest>, // (a join that gave up rests, as a point's look does)
}

/// A joined table read by key: its key's columns are `on` (the column of a table before it that each of `meta.key` is equal to,
/// in the key's order), its rows must match (INNER) or may not (LEFT), and `read` are the columns of it the answer takes.
#[derive(Clone)]
struct Step {
    table: String,
    meta: Arc<TableMeta>,
    on: Vec<(usize, String)>,
    must: bool,
    read: SchemaRef,
}

/// The ON of an inner or a left join, and whether a row must match (INNER). None: any other join.
pub(super) fn taken(j: &Join) -> Option<(&Expr, bool)> {
    if j.global {
        return None;
    }
    match &j.join_operator {
        JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::Inner(JoinConstraint::On(e)) => Some((e, true)),
        JoinOperator::Left(JoinConstraint::On(e)) | JoinOperator::LeftOuter(JoinConstraint::On(e)) => Some((e, false)),
        _ => None,
    }
}

/// `Joined` for the statement `q` (`s`, its `WHERE` `filter`) reading `first` and then `joins`, or None where a plan answers it.
pub(super) async fn of(lake: &Lake, first: Read, joins: &[Join], q: &Query, s: &Select, filter: &Expr) -> Result<Option<Joined>> {
    let mut reads = vec![first];
    let (mut inner, mut ons) = (vec![], vec![]);
    for j in joins {
        let Some((on, must)) = taken(j) else { return Ok(None) };
        let Some(r) = read_of(lake, &j.relation).await? else { return Ok(None) };
        reads.push(r);
        inner.push(must);
        ons.push(on);
    }
    if reads.iter().any(|r| !batched(&r.meta, 1)) {
        return Ok(None);
    }
    // (each table is named by its own last name: two of one name are SQL's to tell apart)
    let last: Vec<&str> = reads.iter().filter_map(|r| r.from.last().map(String::as_str)).collect();
    if (1..last.len()).any(|i| last[..i].contains(&last[i])) {
        return Ok(None);
    }
    let mut steps_on = vec![];
    for k in 1..reads.len() {
        let Some(on) = keys_on(&reads, k, ons[k - 1]) else { return Ok(None) };
        steps_on.push(on);
    }
    // (every column the condition names is the first table's: a bare name two tables have is SQL's to refuse)
    let mut outside = false;
    let _ = crate::walk::visit_expressions(filter, |e: &Expr| {
        if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) && place(&reads, e).is_none_or(|(t, _)| t != 0) {
            outside = true;
        }
        ControlFlow::<()>::Continue(())
    });
    if outside {
        return Ok(None);
    }
    let Some((gives, shown)) = answers(&reads, &s.projection) else { return Ok(None) };
    let Some(order) = order_of(&reads[0].meta, q.order_by.as_ref(), |e| sort_of(&reads, &gives, &shown, e).filter(|(t, _)| *t == 0).map(|(_, c)| c)) else {
        return Ok(None);
    };
    let Some((asked, limit, offset)) = asks(&reads[0].meta, &reads[0].from, filter, q.limit_clause.as_ref()) else { return Ok(None) };
    // (the first table's columns the answer and the joins take)
    let mut names: Vec<String> = vec![];
    for (t, c) in gives.iter().chain(steps_on.iter().flatten()) {
        if *t == 0 && !names.contains(c) {
            names.push(c.clone());
        }
    }
    let Ok(first) = Point::new(reads[0].table.clone(), reads[0].meta.clone(), names.clone(), names, asked, order) else { return Ok(None) };
    let first = Point { limit, offset, ..first };
    if !first.by_column() && first.order.iter().any(|o| !reads[0].meta.key.contains(&o.col)) {
        return Ok(None);
    }
    let wholes: Vec<SchemaRef> = reads.iter().map(|r| r.meta.reading().read_schema()).collect::<Result<_>>()?;
    let mut steps = vec![];
    for k in 1..reads.len() {
        // (the columns of table k the answer takes, and the later joins' keys: at least its key's)
        let mut cols: Vec<String> = gives.iter().filter(|(t, _)| *t == k).map(|(_, c)| c.clone()).collect();
        for (t, c) in steps_on[k..].iter().flatten() {
            if *t == k && !cols.contains(c) {
                cols.push(c.clone());
            }
        }
        if cols.is_empty() {
            cols.push(reads[k].meta.key[0].clone());
        }
        let Some(read) = by_column::columns(&wholes[k], cols.iter().map(String::as_str)) else { return Ok(None) };
        steps.push(Step { table: reads[k].table.clone(), meta: reads[k].meta.clone(), on: steps_on[k - 1].clone(), must: inner[k - 1], read });
    }
    let field = |((t, c), n): (&(usize, String), &String)| Ok(wholes[*t].field_with_name(c)?.clone().with_name(n).with_nullable(true));
    let schema = Arc::new(Schema::new(gives.iter().zip(&shown).map(field).collect::<Result<Vec<Field>>>()?));
    let placers: Vec<_> = reads.iter().map(|r| place_in(&r.table, &r.meta)).collect();
    let places: Places = gives.iter().map(|(t, c)| placers[*t](c)).collect();
    let types = gives.iter().map(|(t, c)| reads[*t].meta.col(c).and_then(crate::host::held)).collect();
    let of = |t: usize, c: &String| (reads[t].table.clone(), c.clone());
    let keys = reads.iter().enumerate().skip(1).flat_map(|(t, r)| r.meta.key.iter().map(move |c| (t, c)));
    let named = gives.iter().chain(steps_on.iter().flatten()).map(|(t, c)| of(*t, c));
    let uses = keys.map(|(t, c)| of(t, c)).chain(named).chain(first.uses.iter().cloned()).collect();
    let joined = Joined { first, steps, gives, shown, types, schema, places, uses: Arc::new(uses), rest: Default::default() };
    Ok(Some(joined))
}

/// The one table of `reads` whose stored column `e` names, bare or after the table's name. None for none, or for more than one.
fn place(reads: &[Read], e: &Expr) -> Option<(usize, String)> {
    let mut of = reads.iter().enumerate().filter_map(|(t, r)| {
        let c = column(&r.from, e)?;
        stored(&r.meta, &c).then_some((t, c))
    });
    let first = of.next()?;
    of.next().is_none().then_some(first)
}

/// Is `c` a column of `meta` that an answer takes as it is: stored, and no system column (`text::NAMES`, the deletion's mark)?
fn stored(meta: &TableMeta, c: &str) -> bool { meta.columns().any(|(n, _)| n == c) && !crate::text::NAMES.contains(&c) && !meta.marker(c) }

/// Is a value of one column looked up in the other as SQL compares the two: both whole numbers, or both texts, and both uuids or neither?
fn alike(a: &TableMeta, ac: &str, b: &TableMeta, bc: &str) -> bool {
    let uuid = |m: &TableMeta, c: &str| m.held_of(c) == Some("uuid");
    let kind = (whole(a, ac) && whole(b, bc)) || (text(a, ac) && compared(a, ac) && text(b, bc) && compared(b, bc));
    kind && uuid(a, ac) == uuid(b, bc)
}

/// The `ON` of table `k` (`reads[k]`): each of its key's columns once, equal to a column of a table before it, in any order and
/// in brackets, each side either way round. For each of `meta.key`, the other side's column. None for anything else.
fn keys_on(reads: &[Read], k: usize, on: &Expr) -> Option<Vec<(usize, String)>> {
    use datafusion::sql::sqlparser::ast::BinaryOperator;
    let mut found: Vec<Option<(usize, String)>> = vec![None; reads[k].meta.key.len()];
    let mut stack = vec![on];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Nested(e) => stack.push(e.as_ref()),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => stack.extend([left.as_ref(), right.as_ref()]),
            Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
                let (a, b) = (place(reads, left)?, place(reads, right)?);
                let (mine, other) = match (a.0 == k, b.0 == k) {
                    (true, false) => (a, b),
                    (false, true) => (b, a),
                    _ => return None,
                };
                if other.0 >= k || !alike(&reads[k].meta, &mine.1, &reads[other.0].meta, &other.1) {
                    return None;
                }
                let i = reads[k].meta.key.iter().position(|c| *c == mine.1)?;
                if found[i].replace(other).is_some() {
                    return None; // (a key column named twice)
                }
            }
            _ => return None,
        }
    }
    found.into_iter().collect()
}

/// The answer's columns of a join (`answered`): `*` and `t.*` are all of their table's (its columns but the deletion marker),
/// and anything else a column of a table, bare or after the table's name, with an alias or none. Each one is its table and column,
/// and the name it has. None for anything else, and for two with one name where either has an alias or both are of one table.
fn answers(reads: &[Read], items: &[SelectItem]) -> Option<(Vec<(usize, String)>, Vec<String>)> {
    let mut gives: Vec<(usize, String, Option<String>)> = vec![];
    let all = |t: usize| reads[t].meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted").map(|c| (t, c, None)).collect::<Vec<_>>();
    for i in items {
        match i {
            SelectItem::Wildcard(o) if o.to_string().is_empty() => (0..reads.len()).for_each(|t| gives.extend(all(t))),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) if o.to_string().is_empty() => {
                let by = parts(n)?;
                let of: Vec<usize> = (0..reads.len()).filter(|t| reads[*t].from.ends_with(&by)).collect();
                let [t] = of.as_slice() else { return None };
                gives.extend(all(*t));
            }
            SelectItem::UnnamedExpr(e) => {
                let (t, c) = place(reads, e)?;
                gives.push((t, c, None));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let (t, c) = place(reads, expr)?;
                gives.push((t, c, Some(crate::text::ident(alias))));
            }
            _ => return None,
        }
    }
    let shown: Vec<String> = gives.iter().map(|(_, c, alias)| alias.clone().unwrap_or_else(|| c.clone())).collect();
    for (i, (t, _, alias)) in gives.iter().enumerate() {
        for j in 0..i {
            let (u, _, other) = &gives[j];
            if shown[i] == shown[j] && (alias.is_some() || other.is_some() || t == u) {
                return None;
            }
        }
    }
    Some((gives.iter().map(|(t, c, _)| (*t, c.clone())).collect(), shown))
}

/// The table and column a sort item of a join names (`order_of`): an answer's column of that name, if it has one alone (its table
/// and column), else the column the name is (`place`).
fn sort_of(reads: &[Read], gives: &[(usize, String)], shown: &[String], e: &Expr) -> Option<(usize, String)> {
    match e {
        Expr::Identifier(n) => {
            let n = crate::text::ident(n);
            let mut of = shown.iter().enumerate().filter(|(_, s)| **s == n).map(|(i, _)| i);
            match (of.next(), of.next()) {
                (Some(i), None) => Some(gives[i].clone()),
                (None, _) => place(reads, e),
                _ => None,
            }
        }
        Expr::CompoundIdentifier(_) => place(reads, e),
        _ => None,
    }
}

impl Joined {
    /// The tables it reads, one it joins to itself twice.
    pub fn tables(&self) -> impl Iterator<Item = &String> { std::iter::once(&self.first.table).chain(self.steps.iter().map(|s| &s.table)) }

    /// It, with its first table's condition `asked` in place of its own (`Plan::with`).
    pub fn with_asked(&self, asked: Asked) -> Joined { Joined { first: Point { asked, ..self.first.clone() }, ..self.clone() } }

    /// Its answer's columns.
    pub fn schema(&self) -> SchemaRef { self.schema.clone() }

    /// Whether `scope` may read every table of it: its key and the columns it is read by (`Plan::readable`).
    pub fn readable(&self, scope: &crate::rights::Scope) -> bool {
        self.first.readable(scope) && self.steps.iter().all(|s| scope.reads(&s.table, self.uses.iter().filter(|(t, _)| *t == s.table).map(|(_, c)| c.as_str())))
    }

    /// What its columns are to the Postgres door, as `scope` reads its tables: their places only where it reads all of each.
    pub fn shape(&self, scope: &crate::rights::Scope) -> Shape {
        let places = if self.tables().all(|t| scope.columns(t) == Some(None)) { self.places.clone() } else { Default::default() };
        Shape::of(self.types.clone(), self.shown.clone(), places)
    }

    /// What it holds of its own, as the node's line counts it.
    pub fn bytes(&self) -> usize {
        let text = |s: &String| 24 + s.len();
        std::mem::size_of::<Joined>() + self.first.bytes() + self.shown.iter().map(text).sum::<usize>() + schema_bytes(&self.schema)
            + self.steps.iter().map(|s| 64 + s.table.len() + schema_bytes(&s.read) + s.on.iter().map(|(_, c)| 24 + c.len()).sum::<usize>()).sum::<usize>()
            + self.uses.iter().map(|(t, c)| 48 + t.len() + c.len()).sum::<usize>()
            + std::mem::size_of_val(&*self.places)
    }

    /// The answer as of commit `upto` for the statement's values `values`: each row of the first table that meets its condition, with
    /// the rows of each other table its key finds, cut as its page asks (after the join where an INNER join may drop rows). None where a
    /// plan answers it, and for a while after a look that gave up (`Rest`).
    pub async fn rows(&self, lake: &Lake, values: &HashMap<String, serde_json::Value>, upto: u64) -> Result<Option<RecordBatch>> {
        if self.rest.asleep() {
            return Ok(None);
        }
        let Some((skip, most)) = self.first.cut(values) else { return Ok(None) };
        let must = self.steps.iter().any(|s| s.must);
        // (without an INNER join no row of the first table is dropped by a join, so its page is cut before the join)
        let early = if must { (0, None) } else { (skip, most) };
        let Some(first) = self.first_rows(lake, values, early, upto).await? else { return Ok(None) };
        let mut parts = vec![first]; // (each table's columns, one row for each of the answer's)
        for s in &self.steps {
            let n = parts[0].num_rows();
            if !batched(&s.meta, n) || planned_sooner(lake, &s.meta, n) {
                self.rest.sleep();
                return Ok(None);
            }
            let keys = s.on.iter().map(|(t, c)| parts[*t].column_by_name(c).cloned().with_context(|| format!("no column {c}"))).collect::<Result<Vec<_>>>()?;
            let (found, mut place) = found_many(lake, &s.table, &s.meta, &keys, &s.read).await?;
            if s.must && place.iter().any(Option::is_none) {
                let kept: UInt32Array = (0..n as u32).filter(|&r| place[r as usize].is_some()).collect::<Vec<_>>().into();
                parts = parts.iter().map(|p| take_record_batch(p, &kept)).collect::<std::result::Result<_, _>>()?;
                place.retain(Option::is_some);
            }
            // (a row with no match has NULLs)
            parts.push(take_record_batch(&found, &place.into_iter().map(|at| at.map(|at| at as u32)).collect::<UInt32Array>())?);
        }
        let mut columns = vec![];
        for ((t, c), f) in self.gives.iter().zip(self.schema.fields()) {
            let col = parts[*t].column_by_name(c).with_context(|| format!("no column {c}"))?;
            columns.push(if col.data_type() == f.data_type() { col.clone() } else { cast(col, f.data_type())? });
        }
        let answer = RecordBatch::try_new(self.schema.clone(), columns)?;
        let (skip, most) = if must { (skip, most) } else { (0, None) };
        let skip = skip.min(answer.num_rows());
        self.rest.wake();
        Ok(Some(answer.slice(skip, most.unwrap_or(usize::MAX).min(answer.num_rows() - skip))))
    }

    /// The first table's rows, as their columns by the table's names: found by its key, or by another column (`by_column`), with
    /// the page `cut` says. None where a plan answers them.
    async fn first_rows(&self, lake: &Lake, values: &HashMap<String, serde_json::Value>, (skip, most): (usize, Option<usize>), upto: u64) -> Result<Option<RecordBatch>> {
        if self.first.by_column() {
            let Some(checks) = self.first.checks(values) else { return Ok(None) };
            return by_column::rows(lake, &self.first, &checks, (skip, most), upto).await;
        }
        let Some(sought) = self.first.asked.sought(&self.first.meta, values) else { return Ok(None) };
        if sought.keys.is_empty() {
            return Ok(Some(RecordBatch::new_empty(self.first.read.clone()))); // (`found_many` takes a key's columns, which no key has)
        }
        if planned_sooner(lake, &self.first.meta, sought.keys.len()) {
            return Ok(None);
        }
        let cols = columns(sought.keys.iter().map(|k| &k.value))?;
        let (found, _) = found_many(lake, &self.first.table, &self.first.meta, &cols, &self.first.read).await?;
        let rows = ordered(meeting(found, &sought.checks)?, &self.first.order)?;
        let skip = skip.min(rows.num_rows());
        Ok(Some(rows.slice(skip, most.unwrap_or(usize::MAX).min(rows.num_rows() - skip))))
    }
}
