//! A row with its parents' columns, answered with no plan: `SELECT … FROM a [alias] (JOIN | INNER JOIN | LEFT [OUTER] JOIN) b [alias]
//! ON <b's key = columns of a> WHERE <a's condition>`, or `FROM a, b WHERE <both>`, as an application's library sends for a row and
//! its parent. A plan takes 4.5 ms to answer it, nearly all of it planning, where a lookup by key takes 0.1 ms: so `a`'s rows are
//! found as a point's are (by key, or by another column: `by_column`), and each other table's row by key, one batched lookup a
//! table (`found_many`).
//!
//! It takes only what it can answer exactly as the plan would: a table joined by its key, each column of it equal to a column of a
//! table before it or to a value; of the tables' other columns what a point asks of its rows (`Asked`); items and sorts of the columns
//! of the tables named. An inner join's `ON` says what a `WHERE` would, so tables are read in the order their keys can be, those of a
//! LEFT JOIN as they are written (`Named::way`). Anything else is a plan's, or worked out over the rows joined (`worked`). Its lookups
//! follow one another, each of its table as it is by then: the caller keeps the answer only where none of the tables changed meanwhile
//! (`statement::unplanned`, invariant 584).
use super::*;
use crate::history::Columns;
use crate::pg_types::{Places, Shape, Ty};
use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast, take_record_batch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr, Ident, Join, JoinConstraint, JoinOperator, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, TableWithJoins};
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

/// A joined table read by key: its key's columns are `on`, its rows are to meet `asked`, must be there (INNER) or may not (LEFT), and
/// `read` are the columns of it that are read.
#[derive(Clone)]
struct Step {
    table: String,
    meta: Arc<TableMeta>,
    on: On,
    asked: Asked,
    must: bool,
    read: SchemaRef,
}

/// What each column of a joined table's key is equal to, in the key's order: a column of a table before it, or a value (None: `Step::asked`
/// has it).
type On = Vec<Option<(usize, String)>>;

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

/// The tables a statement names, as it writes them, and how: those named by JOIN with its `ON` and whether a row must match (`taken`),
/// then those after commas, whose rows must.
pub(super) struct Named<'a> {
    reads: Vec<Read>,
    joins: Vec<(Option<&'a Expr>, bool)>, // (of each table after the first)
}

impl<'a> Named<'a> {
    /// `first`, then `joins`, then `more` after commas. None where one of them is read by no key, or two have one name.
    pub(super) async fn of(lake: &Lake, first: Read, joins: &'a [Join], more: &[TableWithJoins]) -> Result<Option<Named<'a>>> {
        let mut named = Named { reads: vec![first], joins: vec![] };
        for (table, how) in joins.iter().map(|j| (&j.relation, taken(j).map(|(on, must)| (Some(on), must)))).chain(more.iter().map(|t| (&t.relation, Some((None, true))))) {
            let (Some(how), Some(read)) = (how, read_of(lake, table).await?) else { return Ok(None) };
            named.reads.push(read);
            named.joins.push(how);
        }
        // (each table is named by its own last name: two of one name are SQL's to tell apart)
        let last: Vec<&str> = named.reads.iter().filter_map(|r| r.from.last().map(String::as_str)).collect();
        let twice = (1..last.len()).any(|i| last[..i].contains(&last[i]));
        let keyed = named.joins.is_empty() || named.reads.iter().all(|r| batched(&r.meta, 1));
        Ok((keyed && !twice).then_some(named))
    }

    /// The ways its rows can be read that meet `filter`, those that start with a key's rows before the others.
    pub(super) fn ways(&self, filter: &'a Expr) -> Vec<Way> {
        // (a LEFT JOIN's tables, and those before it, stand in the order they are written)
        let fixed = self.joins.iter().rposition(|(_, must)| !must).map_or(0, |j| j + 2);
        let firsts = if fixed > 0 { 0..1 } else { 0..self.reads.len() };
        let mut ways: Vec<Way> = firsts.filter_map(|first| self.way(if fixed > 0 { (0..fixed).collect() } else { vec![first] }, filter)).collect();
        ways.sort_by_key(|w| w.asked[0].key.is_empty());
        ways
    }

    /// Its tables read in the order `start` begins, each after the first by its key. None: one of them can't be, or nothing says which
    /// rows of the first table are asked for.
    fn way(&self, start: Vec<usize>, filter: &'a Expr) -> Option<Way> {
        // (what an INNER JOIN's ON says, a WHERE could)
        let musts = self.joins.iter().filter(|(_, must)| *must).filter_map(|(on, _)| *on);
        let asks: Vec<&Expr> = musts.chain([filter]).flat_map(all_of).collect();
        let lefts: Vec<(usize, Vec<&Expr>)> = self.joins.iter().enumerate().filter(|(_, (_, must))| !must).map(|(j, (on, _))| (j + 1, on.map(all_of).unwrap_or_default())).collect();
        let order = reading_order(&self.reads, start, &asks)?;
        let reads: Vec<Read> = order.iter().map(|t| self.reads[*t].clone()).collect();
        let must: Vec<bool> = order.iter().map(|t| *t == 0 || self.joins[*t - 1].1).collect();
        let mut on: Vec<On> = reads.iter().map(|r| vec![None; r.meta.key.len()]).collect();
        let mut asked: Vec<Vec<Expr>> = vec![vec![]; reads.len()];
        let mut left = vec![];
        for (k, says) in lefts {
            for e in says {
                match pair(&reads, e) {
                    Some((a, b)) if a.0.max(b.0) == k && tie(&reads, &mut on, &a, &b) => {}
                    None if table_of(&reads, e) == Some(k) && told(&reads[k], std::slice::from_ref(e)).is_some() => asked[k].push(e.clone()),
                    _ => return None,
                }
            }
        }
        let (pairs, rest): (Vec<&Expr>, Vec<&Expr>) = asks.into_iter().partition(|e| pair(&reads, e).is_some());
        for e in pairs {
            let (a, b) = pair(&reads, e)?;
            if !must[a.0.max(b.0)] || !tie(&reads, &mut on, &a, &b) {
                left.push(e.clone());
            }
        }
        for e in rest {
            let of_first = of_first(&reads, &on, &must, e).filter(|e| conditions(&reads[0].meta, &reads[0].from, e).is_some());
            match (of_first, table_of(&reads, e)) {
                (Some(e), _) => asked[0].push(e),
                (None, Some(k)) if k > 0 && must[k] && told(&reads[k], std::slice::from_ref(e)).is_some() => asked[k].push(e.clone()),
                _ => left.push(e.clone()),
            }
        }
        let first = point_asked(&reads[0].meta, &reads[0].from, &all(&asked[0])?)?;
        let mut asks = vec![first];
        for k in 1..reads.len() {
            let told = told(&reads[k], &asked[k])?;
            let by_value = |c: &String| told.rest.iter().any(|(n, a)| n == c && matches!(a, Asks::Any(v) if matches!(v.as_slice(), [Said::Is(_) | Said::Sent { each: false, .. }])));
            if !reads[k].meta.key.iter().zip(&on[k]).all(|(c, on)| on.is_some() || by_value(c)) {
                return None;
            }
            asks.push(told);
        }
        let written = (0..reads.len()).filter_map(|t| order.iter().position(|o| *o == t)).collect();
        Some(Way { reads, written, must, on, asked: asks, left })
    }
}

/// A way a statement's tables can be read: in this order, the first's rows as `asked[0]` says, and of each after it the row that its key,
/// `on`, names.
pub(super) struct Way {
    pub reads: Vec<Read>,
    written: Vec<usize>, // (where each table that the statement names is among them)
    must: Vec<bool>,
    on: Vec<On>,
    pub asked: Vec<Asked>,
    pub left: Vec<Expr>, // (what else the WHERE asks, of the rows joined)
}

impl Way {
    /// The join that the statement `q` (`s`) is, if nothing is left to ask of its rows and it answers with columns of them.
    pub(super) fn joined(&self, q: &Query, s: &Select) -> Result<Option<Joined>> {
        let Some((gives, shown)) = answers(&self.reads, &self.written, &s.projection).filter(|_| self.left.is_empty()) else { return Ok(None) };
        let first = &self.reads[0].meta;
        let Some(order) = order_of(first, q.order_by.as_ref(), |e| sort_of(&self.reads, &gives, &shown, e).filter(|(t, _)| *t == 0).map(|(_, c)| c)) else { return Ok(None) };
        let Some(page) = page(q.limit_clause.as_ref(), self.asked[0].key.is_empty()) else { return Ok(None) };
        if !self.asked[0].key.is_empty() && order.iter().any(|o| !first.key.contains(&o.col)) {
            return Ok(None);
        }
        self.giving(gives, shown, order, page)
    }

    /// Its rows, as the columns `gives` of its tables, each called as `shown` says. None: a parameter is compared with two types, and SQL
    /// says which it has.
    pub(super) fn giving(&self, gives: Vec<(usize, String)>, shown: Vec<String>, order: Vec<Order>, (limit, offset): (Option<Said>, Option<Said>)) -> Result<Option<Joined>> {
        let Way { reads, must, on, asked, .. } = self;
        let mut sent: HashMap<&str, Option<(&str, bool)>> = [&limit, &offset].into_iter().flatten().filter_map(|v| match v { Said::Sent { name, .. } => Some((name.as_str(), None)), _ => None }).collect();
        for (r, a) in reads.iter().zip(asked) {
            for (c, v) in a.said(&r.meta) {
                let Said::Sent { name, each, .. } = v else { continue };
                let like = r.meta.columns().find(|(n, _)| *n == c).map(|(_, t)| (t, *each));
                if sent.insert(name, like).is_some_and(|was| was != like) {
                    return Ok(None);
                }
            }
        }
        // (the columns of table `t` that the answer takes, and the later joins' keys)
        let named = |t: usize| {
            let mut cols: Vec<String> = vec![];
            for (_, c) in gives.iter().chain(on.iter().flatten().flatten()).filter(|(of, _)| *of == t) {
                if !cols.contains(c) {
                    cols.push(c.clone());
                }
            }
            cols
        };
        // (a table that gives nothing is read by its key's first column: rows of no column don't say how many they are)
        let or_key = |cols: Vec<String>, m: &TableMeta| if cols.is_empty() { m.key.first().cloned().into_iter().collect() } else { cols };
        let firsts = or_key(named(0), &reads[0].meta);
        let Ok(first) = Point::new(reads[0].table.clone(), reads[0].meta.clone(), firsts.clone(), firsts, asked[0].clone(), order) else { return Ok(None) };
        let first = Point { limit, offset, ..first };
        let wholes: Vec<SchemaRef> = reads.iter().map(|r| r.meta.reading().read_schema()).collect::<Result<_>>()?;
        let mut steps = vec![];
        for k in 1..reads.len() {
            let mut cols = named(k);
            for (c, _) in &asked[k].rest {
                if !cols.contains(c) {
                    cols.push(c.clone());
                }
            }
            let cols = or_key(cols, &reads[k].meta);
            let Some(read) = by_column::columns(&wholes[k], cols.iter().map(String::as_str)) else { return Ok(None) };
            steps.push(Step { table: reads[k].table.clone(), meta: reads[k].meta.clone(), on: on[k].clone(), asked: asked[k].clone(), must: must[k], read });
        }
        let field = |((t, c), n): (&(usize, String), &String)| Ok(wholes[*t].field_with_name(c)?.clone().with_name(n).with_nullable(true));
        let schema = Arc::new(Schema::new(gives.iter().zip(&shown).map(field).collect::<Result<Vec<Field>>>()?));
        let placers: Vec<_> = reads.iter().map(|r| place_in(&r.table, &r.meta)).collect();
        let places: Places = gives.iter().map(|(t, c)| placers[*t](c)).collect();
        let types = gives.iter().map(|(t, c)| reads[*t].meta.col(c).and_then(crate::host::held)).collect();
        // (each table's key, and every column that the statement names of it, whoever asks must be let read: `readable`)
        let steps_of = steps.iter().flat_map(|s| s.meta.key.iter().chain(s.asked.rest.iter().map(|(c, _)| c)).map(|c| (s.table.clone(), c.clone())));
        let named = gives.iter().chain(on.iter().flatten().flatten()).map(|(t, c)| (reads[*t].table.clone(), c.clone()));
        let uses = steps_of.chain(named).chain(first.uses.iter().cloned()).collect();
        Ok(Some(Joined { first, steps, gives, shown, types, schema, places, uses: Arc::new(uses), rest: Default::default() }))
    }
}

/// All of `asks` as one condition. None: there is none.
pub(super) fn all(asks: &[Expr]) -> Option<Expr> {
    asks.iter().cloned().reduce(|a, b| Expr::BinaryOp { left: Box::new(a), op: BinaryOperator::And, right: Box::new(b) })
}

/// What `asks` ask of a joined table's rows by values: of its key's columns too, compared as any other's are (`compared`). None: something
/// a point can't ask (`conditions`).
fn told(read: &Read, asks: &[Expr]) -> Option<Asked> {
    let Some(asks) = all(asks) else { return Some(Asked { key: vec![], rest: vec![], made: false, steps: false }) };
    let (key, mut rest, made) = conditions(&read.meta, &read.from, &asks)?;
    if !key.keys().all(|c| compared(&read.meta, c)) {
        return None;
    }
    rest.extend(key.into_iter().map(|(c, values)| (c, Asks::Any(values))));
    Some(Asked { key: vec![], rest, made, steps: false })
}

/// The one table of `reads` whose columns alone `e` names.
fn table_of(reads: &[Read], e: &Expr) -> Option<usize> {
    let mut of = None;
    let walked = crate::walk::visit_expressions(e, |e| match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match place(reads, e) {
            Some((t, _)) if *of.get_or_insert(t) == t => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        },
        _ => ControlFlow::Continue(()),
    });
    of.filter(|_| walked.is_continue())
}

/// The one table of `reads` whose stored column `e` names, bare or after the table's name. None for none, or for more than one.
pub(super) fn place(reads: &[Read], e: &Expr) -> Option<(usize, String)> {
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

/// The conditions an `ON` or a `WHERE` is all of, in brackets or not.
fn all_of(e: &Expr) -> Vec<&Expr> {
    let (mut all, mut stack) = (vec![], vec![e]);
    while let Some(e) = stack.pop() {
        match e {
            Expr::Nested(e) => stack.push(e.as_ref()),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => stack.extend([right.as_ref(), left.as_ref()]),
            e => all.push(e),
        }
    }
    all
}

/// The columns of two tables that `e` says are equal. None: anything else.
fn pair(reads: &[Read], e: &Expr) -> Option<((usize, String), (usize, String))> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None };
    let (a, b) = (place(reads, left)?, place(reads, right)?);
    (a.0 != b.0).then_some((a, b))
}

/// The columns `a` and `b` of two tables, equal, as what names a column of the key of the one read later (`on`). False: it isn't one, its
/// values are compared some other way (`alike`), or another column names it already.
fn tie(reads: &[Read], on: &mut [On], a: &(usize, String), b: &(usize, String)) -> bool {
    let (mine, other) = if a.0 > b.0 { (a, b) } else { (b, a) };
    let Some(i) = reads[mine.0].meta.key.iter().position(|c| *c == mine.1) else { return false };
    let free = on[mine.0][i].is_none() && alike(&reads[mine.0].meta, &mine.1, &reads[other.0].meta, &other.1);
    if free {
        on[mine.0][i] = Some(other.clone());
    }
    free
}

/// The order `reads` are read in: those of `start`, then each other one once every column of its key is equal to a column of one before
/// it, or to a value, as `conditions` say. None: one never is.
fn reading_order(reads: &[Read], start: Vec<usize>, conditions: &[&Expr]) -> Option<Vec<usize>> {
    let ties: Vec<_> = conditions.iter().filter_map(|e| pair(reads, e)).flat_map(|(a, b)| [(a.clone(), b.clone()), (b, a)]).collect();
    let valued: Vec<(usize, String)> = conditions.iter().filter_map(|e| match e { Expr::BinaryOp { left, op: BinaryOperator::Eq, .. } => place(reads, left).filter(|_| pair(reads, e).is_none()), _ => None }).collect();
    let mut order = start;
    while order.len() < reads.len() {
        let known = |t: usize, c: &String| ties.iter().any(|(mine, other)| *mine == (t, c.clone()) && order.contains(&other.0)) || valued.contains(&(t, c.clone()));
        let next = (0..reads.len()).find(|t| !order.contains(t) && reads[*t].meta.key.iter().all(|c| known(*t, c)))?;
        order.push(next);
    }
    Some(order)
}

/// The condition `e` told of the first table's columns: one of a key column of a table that must match (`must`) is one of the column
/// it is equal to (`on`), where the two are of one type, so a value is read the same. None: it names any other column, or a bare
/// name two tables have, which is SQL's to refuse.
fn of_first(reads: &[Read], on: &[On], must: &[bool], e: &Expr) -> Option<Expr> {
    let type_of = |(t, c): &(usize, String)| reads[*t].meta.columns().find(|(n, _)| n == c).map(|(_, t)| t.to_string());
    let first = |e: &Expr| {
        let mut at = place(reads, e)?;
        while at.0 > 0 {
            let up = on[at.0][reads[at.0].meta.key.iter().position(|c| *c == at.1)?].as_ref()?;
            if !must[at.0] || type_of(&at) != type_of(up) {
                return None;
            }
            at = up.clone();
        }
        Some(at.1)
    };
    let mut told = e.clone();
    let found = crate::walk::visit_expressions_mut(&mut told, |e: &mut Expr| {
        if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let Some(c) = first(e) else { return ControlFlow::Break(()) };
            *e = Expr::Identifier(Ident::with_quote('"', c));
        }
        ControlFlow::Continue(())
    });
    found.is_continue().then_some(told)
}

/// The answer's columns of a join (`answered`): `*` and `t.*` are all of their table's (its columns but the deletion marker),
/// and anything else a column of a table, bare or after the table's name, with an alias or none. Each one is its table and column,
/// and the name it has. None for anything else, and for two with one name where either has an alias or both are of one table.
/// `written`: the tables in the order the statement names them, which `*` keeps.
fn answers(reads: &[Read], written: &[usize], items: &[SelectItem]) -> Option<(Vec<(usize, String)>, Vec<String>)> {
    let mut gives: Vec<(usize, String, Option<String>)> = vec![];
    let all = |t: usize| reads[t].meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted").map(|c| (t, c, None)).collect::<Vec<_>>();
    for i in items {
        match i {
            SelectItem::Wildcard(o) if o.to_string().is_empty() => written.iter().for_each(|t| gives.extend(all(*t))),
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

impl Step {
    /// The value that `checks` say its key's column `k` has, for each of `n` rows.
    fn told(&self, k: &str, checks: &[Check], n: usize) -> Result<ArrayRef> {
        let is = |c: &Check| match c { Check::Any(c, v) if c == k => Some(v.clone()), _ => None };
        let value = checks.iter().find_map(is).with_context(|| format!("nothing names {}'s {k}", self.table))?;
        Ok(ScalarValue::try_from_array(&value, 0)?.to_array_of_size(n)?)
    }
}

impl Joined {
    /// What each of its tables is asked for by values, the first's first.
    pub(super) fn asked(&self) -> impl Iterator<Item = (&TableMeta, &Asked)> {
        std::iter::once((self.first.meta.as_ref(), &self.first.asked)).chain(self.steps.iter().map(|s| (s.meta.as_ref(), &s.asked)))
    }

    /// The tables it reads, one it joins to itself twice.
    pub fn tables(&self) -> impl Iterator<Item = &String> { std::iter::once(&self.first.table).chain(self.steps.iter().map(|s| &s.table)) }

    /// Does it pay to look for its first table's rows before a plan reads them (`by_column::pays`)? By their whole key, it does.
    pub(crate) fn pays(&self, values: &HashMap<String, serde_json::Value>) -> bool {
        !self.first.by_column() || self.first.checks(values).is_some_and(|checks| by_column::pays(&self.rest, &self.first.meta, &checks))
    }

    /// It, with its first table's condition `asked` in place of its own (`Plan::with`).
    pub fn with_asked(&self, asked: Asked) -> Joined { Joined { first: Point { asked, ..self.first.clone() }, ..self.clone() } }

    /// Its answer's columns.
    pub fn schema(&self) -> SchemaRef { self.schema.clone() }

    /// Whether `scope` may read every table of it: its key and the columns it is read by (`Plan::readable`).
    pub fn readable(&self, scope: &crate::rights::Scope) -> bool {
        self.first.readable(scope) && self.steps.iter().all(|s| if self.first.asked.steps { scope.reads_all(&s.table) } else { scope.reads(&s.table, self.uses.iter().filter(|(t, _)| *t == s.table).map(|(_, c)| c.as_str())) })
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
            + self.steps.iter().map(|s| 64 + s.table.len() + schema_bytes(&s.read) + s.asked.bytes(&s.meta) + s.on.iter().flatten().map(|(_, c)| 24 + c.len()).sum::<usize>()).sum::<usize>()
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
            let Some(checks) = s.asked.checks(&s.meta, values) else { return Ok(None) };
            let keys = s.meta.key.iter().zip(&s.on).map(|(k, on)| match on {
                Some((t, c)) => parts[*t].column_by_name(c).cloned().with_context(|| format!("no column {c}")),
                None => s.told(k, &checks, n),
            }).collect::<Result<Vec<_>>>()?;
            let (found, mut place) = found_many(lake, &s.table, &s.meta, &keys, &s.read).await?;
            if !checks.is_empty() {
                let met = met(&mut found.clone().into(), found.schema_ref(), &checks)?;
                place.iter_mut().for_each(|at| *at = at.filter(|at| met.value(*at)));
            }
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
            return by_column::rows(lake, &self.first, &checks, (skip, most), upto, None).await;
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
