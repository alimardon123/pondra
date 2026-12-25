//! The one column a join makes of two (`JOIN … USING (k)`, NATURAL JOIN), as Postgres reads its bare name: the left side's
//! where the join keeps every row of the left or only matches (INNER, LEFT), the right's for a RIGHT join, and the first
//! that isn't NULL for a FULL one, `COALESCE(l.k, r.k)`, in the two sides' common type; and in `*` it stands once, first.
//!
//! DataFusion keeps both sides' columns and reads the bare name as the left's, which is NULL in a row only the right side
//! has; in a WHERE, or past a second join by the same name, it refuses the name as ambiguous. So the front writes the name
//! as the column it is, before anything is planned (`Rewrite`): `k` is `l.k`, `r.k` or the COALESCE wherever a query can
//! write it, and a join whose own key is such a column says so in an ON. An INNER or LEFT join's is a plain column, so its
//! plan is the one `l.k` has: a filter on it reaches both scans. A name that isn't a join's is left as it is, with
//! what it refuses; a key a side hasn't, or has twice, is refused in Postgres's words.
//!
//! Nor does DataFusion ask where such a join stands when it writes a `*` out, or a DISTINCT's list: of `l.k` and `r.k` it leaves
//! one out, though the join is in a subquery and the two are two columns outside it (`SELECT * FROM l JOIN r ON l.k = r.k WHERE
//! l.k IN (SELECT l.k FROM l JOIN r USING (k))` lost `l.k`). So beside either of those a join says its key in an ON (`over`).
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Cte, Distinct, ExcludeSelectItem, Expr, Ident, JoinConstraint, JoinOperator, ObjectName, OrderBy, OrderByExpr, OrderByKind, Query, ReplaceSelectElement, ReplaceSelectItem, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins, Visitor, WildcardAdditionalOptions,
};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use crate::front::Front;
use crate::pg_trace::{by_names, constraint_mut, excluded, Known};
use crate::rules::alter::ident_for;
use crate::text::{ident, object, print};

/// The front's look (`passes.rs`): a join by its columns' names.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "using.joins", order: 75, words: vec!["using", "natural"], marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

fn wanted(sql: &str) -> bool {
    let word = |w: &str| crate::text::has_word_ci(sql, &[w]);
    word("natural") || word("using") && word("join")
}

/// The front's tree pass (`front::Trees`): once the expander has put a view's and a macro's text in, and `friendly` has asked
/// what its own forms (`COLUMNS(…)`, RENAME, `#n`) stand for over the FROM as it is written; before a rollup is looked for.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "using.rewrite", order: 70, looks: &["using.joins"], run: tree } }

fn tree<'a>(front: &'a (dyn Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut changed = false;
        for s in stmts.iter_mut() {
            if !crate::friendly::kept_text(s) && looks(s) {
                changed |= written(front, s).await?;
            }
        }
        Ok(changed)
    })
}

/// Whether a select of `s` joins by names, which asks the catalog nothing.
fn looks(s: &Statement) -> bool {
    struct Look;
    impl Visitor for Look {
        type Break = ();
        fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> { if s.from.iter().any(shares) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }
    }
    crate::walk::visit(s, &mut Look).is_break()
}

/// `s` rewritten over what the catalog knows of its relations, which is all most joins need; and where a name can't be read
/// without the columns of one it hasn't (a file, a function's rows), over what that one answers too.
async fn written(front: &(dyn Front + 'static), s: &mut Statement) -> Result<bool> {
    let mut told = Told::default();
    let known = crate::pg_trace::known(front, s).await;
    if stands(s, &known) {
        return Ok(false);
    }
    for (name, cols) in known {
        // (the trace of a view has its columns as its query writes them: with one that has no name, `COLUMNS(…)` among them,
        // or two of one name, which the view names apart, it is as one the catalog hasn't)
        let mut seen = HashSet::new();
        let Some(cols) = cols.filter(|cols| cols.iter().all(|(c, ..)| !c.starts_with(crate::pg_trace::UNNAMED) && seen.insert(c.clone()))) else { continue };
        let types = Front::types(front, &name).await;
        let typed = |(c, ..): (String, _, _)| {
            let t = types.get(&c).cloned().unwrap_or_default();
            (c, t)
        };
        told.tables.insert(name, cols.into_iter().map(typed).collect());
    }
    let (mut out, mut wrote) = rewrite(s, &told);
    if wrote.wanting || wrote.refused.is_some() {
        // (a refusal stands on what each relation answers its asker: one it may not read is refused by the planner, and none
        // of its columns told)
        let (refused, mut answered) = (wrote.refused.is_some(), true);
        for (name, text) in wrote.relations {
            if (refused || !told.tables.contains_key(&name)) && !told.asked.contains_key(&text) {
                let ask = crate::asks::Ask::Maybe(format!("SELECT * FROM {text} LIMIT 0"));
                let cols = crate::asks::answer(front, ask).await.unwrap_or_default();
                told.tables.remove(&name);
                match cols.first().map(|c| c.table.clone()) {
                    Some(table) => drop(told.asked.insert(text, (table, cols.into_iter().map(|c| (c.name, c.sql_type)).collect()))),
                    None => answered = false,
                }
            }
        }
        (out, wrote) = rewrite(s, &told);
        if let Some(why) = wrote.refused.take().filter(|_| answered) {
            return Err(why);
        }
    }
    if wrote.changed {
        *s = out;
    }
    Ok(wrote.changed)
}

/// Whether `s` is as a rewrite would leave it, told without one: that takes a copy of `s` and its columns' types, half of
/// what a short query's front costs each time it runs. It has no WITH; each FROM that joins by names is of plain tables whose
/// columns are known, by INNER and LEFT joins whose keys each side has once, under no `*` and no DISTINCT ON; and no name
/// read alone, anywhere, is a key's.
fn stands(s: &Statement, known: &Known) -> bool {
    if over(s) {
        return false;
    }
    struct Keys<'k>(&'k Known, HashSet<String>);
    impl Keys<'_> {
        /// Whether the joins of `t` are such, their keys noted.
        fn plain(&mut self, t: &TableWithJoins) -> bool {
            let columns = |f: &TableFactor| match f {
                TableFactor::Table { name, alias, args: None, .. } if alias.as_ref().is_none_or(|a| a.columns.is_empty()) => self.0.get(&object(name))?.as_ref(),
                _ => None,
            };
            let Some(first) = columns(&t.relation) else { return false };
            let mut left = vec![first];
            for j in &t.joins {
                let Some(right) = columns(&j.relation) else { return false };
                match &j.join_operator {
                    JoinOperator::Join(on) | JoinOperator::Inner(on) | JoinOperator::Left(on) | JoinOperator::LeftOuter(on) => match on {
                        JoinConstraint::Using(names) => {
                            for k in names {
                                let once = |k: &str, of: &[&crate::pg_trace::Cols]| of.iter().flat_map(|cols| cols.iter()).filter(|(c, ..)| c == k).count() == 1;
                                if !single(k).is_some_and(|k| once(&k, &left) && once(&k, &[right]) && self.1.insert(k)) {
                                    return false;
                                }
                            }
                        }
                        JoinConstraint::On(_) => {}
                        _ => return false,
                    },
                    _ => return false,
                }
                left.push(right);
            }
            true
        }
    }
    impl Visitor for Keys<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> { if q.with.is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }
        fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
            let star = |i: &SelectItem| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
            match s.from.iter().any(shares) && (matches!(s.distinct, Some(Distinct::On(_))) || s.projection.iter().any(star) || !s.from.iter().all(|t| self.plain(t))) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }
    let mut keys = Keys(known, HashSet::new());
    crate::walk::visit(s, &mut keys).is_continue()
        && crate::walk::visit_expressions(s, |e| match e {
            Expr::Identifier(i) if keys.1.contains(&ident(i)) => ControlFlow::Break(()),
            Expr::CompoundIdentifier(parts) if parts.first().is_some_and(|i| keys.1.contains(&ident(i))) => ControlFlow::Break(()), // (`k.field`, a struct's)
            _ => ControlFlow::Continue(()),
        })
        .is_continue()
}

/// Whether `s` has a `*` over a FROM that joins nothing by names itself, or a DISTINCT.
fn over(s: &Statement) -> bool {
    struct Look;
    impl Visitor for Look {
        type Break = ();
        fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
            let star = s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_))) && !s.from.iter().any(|t| shares_in(t, false));
            if star || matches!(s.distinct, Some(Distinct::Distinct)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        }
    }
    crate::walk::visit(s, &mut Look).is_break()
}

/// A column of a relation: its name ("" for an expression, which has none here), and its type's (`type_names`; "" where it
/// isn't known here).
type Col = (String, String);

/// What is known of the relations a statement names.
#[derive(Default)]
struct Told {
    /// The catalog's tables and views, by name.
    tables: HashMap<String, Vec<Col>>,
    /// What relations answered, by their text: the name a FROM that gives them none calls them, and their columns.
    asked: HashMap<String, (Option<String>, Vec<Col>)>,
}

/// What a rewrite did, and what it lacked.
#[derive(Default)]
struct Wrote {
    changed: bool,
    /// Its tables and views, by name, and its functions' rows (by none), each as its FROM writes it.
    relations: Vec<(String, String)>,
    /// Whether a name couldn't be read, as the columns of one of them aren't known.
    wanting: bool,
    /// A join by a name a side hasn't, or has twice: the first.
    refused: Option<anyhow::Error>,
}

/// `s` with each name a join makes of two columns written as the column it is.
fn rewrite(s: &Statement, told: &Told) -> (Statement, Wrote) {
    let mut s = s.clone();
    let mut r = Rewrite { told, ctes: vec![], scopes: vec![], named: 0, made: false, over: over(&s), keys: vec![], wrote: Wrote::default() };
    r.reads(&mut s);
    (s, r.wrote)
}

/// Which side's column a join's shared name is.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Whose {
    Left,
    Right,
    /// The first that isn't NULL (FULL).
    Both,
    /// One side's own columns are all the join shows (SEMI, ANTI).
    LeftAlone,
    RightAlone,
}

pub(crate) fn whose(op: &JoinOperator) -> Whose {
    use JoinOperator as Op;
    match op {
        Op::Right(_) | Op::RightOuter(_) => Whose::Right,
        Op::FullOuter(_) => Whose::Both,
        Op::Semi(_) | Op::LeftSemi(_) | Op::Anti(_) | Op::LeftAnti(_) => Whose::LeftAlone,
        Op::RightSemi(_) | Op::RightAnti(_) => Whose::RightAlone,
        _ => Whose::Left,
    }
}

/// Whether a join of `t`, or of one in parentheses in it, is by names.
fn shares(t: &TableWithJoins) -> bool { shares_in(t, true) }

/// `shares`, with the joins of an aliased `(… JOIN …) AS j` or without.
fn shares_in(t: &TableWithJoins, aliased: bool) -> bool {
    let nested = |f: &TableFactor| matches!(f, TableFactor::NestedJoin { table_with_joins, alias } if (aliased || alias.is_none()) && shares_in(table_with_joins, aliased));
    nested(&t.relation) || t.joins.iter().any(|j| by_names(&j.join_operator) || nested(&j.relation))
}

/// What a FROM shows, an item each, in the order `*` has them.
#[derive(Clone)]
enum Shown {
    /// A name a join made one column, and the columns it is the first non-NULL of.
    Shared(Col, Vec<Expr>),
    Own(Relation),
}

/// A relation of a FROM.
#[derive(Clone)]
struct Relation {
    /// What its columns are qualified by: its alias, or its name as the FROM has it. Empty: none that can be written.
    name: Vec<Ident>,
    /// None: they aren't known here (a file, a function's rows).
    cols: Option<Vec<Col>>,
    /// Its columns a join shares, which are its own only by its name (`l.k`).
    shared: Vec<String>,
}

impl Relation {
    fn column(&self, name: &str) -> Expr { Expr::CompoundIdentifier(self.name.iter().cloned().chain([ident_for(name)]).collect()) }

    /// Its columns a bare name can read, in order: those no join shares.
    fn own(&self) -> Option<impl Iterator<Item = &Col>> { Some(self.cols.as_ref()?.iter().filter(|(c, _)| !self.shared.contains(c))) }
}

/// A relation nothing is known of, not even a name: a bare name that no other has may be its column, and is left as it is.
fn untold() -> Shown { relation(vec![], None, None) }

fn relation(name: Vec<Ident>, alias: Option<&TableAlias>, cols: Option<Vec<Col>>) -> Shown {
    Shown::Own(match alias {
        Some(a) => Relation { name: vec![a.name.clone()], cols: renamed(cols, a), shared: vec![] },
        None => Relation { name, cols, shared: vec![] },
    })
}

/// `cols` under the names an alias gives the first of them (`AS x(a, b)`).
fn renamed(cols: Option<Vec<Col>>, alias: &TableAlias) -> Option<Vec<Col>> {
    let mut cols = cols?;
    cols.iter_mut().zip(&alias.columns).for_each(|((name, _), a)| *name = ident(&a.name));
    Some(cols)
}

/// Where a bare name is found among what a FROM shows.
enum Found {
    At(usize),
    /// In none that is known, and one relation's columns aren't: it is that one's, or nobody's.
    Maybe(usize),
    /// In none that is known, and more than one isn't (or it has no name to read it by).
    Unsure,
    /// In two: Postgres refuses it as ambiguous.
    Twice,
    No,
}

fn find(shown: &[Shown], name: &str) -> Found {
    let (mut at, mut maybe) = (vec![], vec![]);
    for (i, s) in shown.iter().enumerate() {
        match s {
            Shown::Shared((k, _), _) if k == name => at.push(i),
            Shown::Shared(..) => {}
            Shown::Own(r) if r.shared.iter().any(|k| k == name) => {}
            Shown::Own(r) => match r.own() {
                Some(cols) => at.extend(cols.filter(|(c, _)| c == name).map(|_| i)),
                None => maybe.push(i),
            },
        }
    }
    match (&at[..], &maybe[..]) {
        // (whatever a relation whose columns aren't known here has: a file asked for its columns at each such name would cost
        // every query over one, and where it has the name too Postgres refuses what this answers)
        ([i], _) => Found::At(*i),
        ([], []) => Found::No,
        ([], [i]) if matches!(&shown[*i], Shown::Own(r) if !r.name.is_empty()) => Found::Maybe(*i),
        ([], _) => Found::Unsure,
        _ => Found::Twice,
    }
}

/// The refusal of a join by `name`, which one side of it (`left`, `right`) has twice.
pub(crate) fn given_twice(name: &str, side: &str) -> anyhow::Error { crate::codes::coded("42702", format!("common column name \"{name}\" appears more than once in {side} table")) }

/// A side's part of a shared column: what it is there, its type, and whether a join before shared it already.
struct Part {
    of: Vec<Expr>,
    typed: String,
    shared: bool,
}

/// The first non-NULL of `columns`: the column itself where there is one.
pub(crate) fn value(columns: &[Expr]) -> Expr {
    match columns {
        [column] => column.clone(),
        columns => crate::text::function("COALESCE", columns.to_vec()),
    }
}

/// `part` in the type it has in common with `other`, as a CASE types it, which plans as a cast of the column where one is
/// needed: Postgres's shared column of an `int` and a `bigint` is a `bigint`. A CASE has its first arm's type until the
/// planner makes its arms' one, and a correlated subquery's join is made for that: so the first, never read, is a COALESCE of
/// the two, which has the common type from the start. The column itself where the two types are one or aren't known, and
/// beside a text, which Postgres compares with nothing else.
fn common(part: &Part, other: &Part) -> Vec<Expr> {
    if [&part.typed, &other.typed].iter().any(|t| t.is_empty() || *t == "text") || alike(&part.typed, &other.typed) {
        return part.of.clone();
    }
    let both: Vec<Expr> = part.of.iter().chain(&other.of).cloned().collect();
    let never = ast::CaseWhen { condition: Expr::value(ast::Value::Boolean(false)), result: value(&both) };
    vec![Expr::Case { case_token: ast::helpers::attached_token::AttachedToken::empty(), end_token: ast::helpers::attached_token::AttachedToken::empty(), operand: None, conditions: vec![never], else_result: Some(Box::new(value(&part.of))) }]
}

/// Whether two types are one but for what is in their parentheses: `numeric(10,2)` and `numeric(12,4)`, each side's own in
/// Postgres too.
fn alike(a: &str, b: &str) -> bool {
    let bare = |t: &str| t.split_once('(').map_or(t.to_string(), |(name, rest)| format!("{name}{}", rest.rsplit_once(')').map_or("", |(_, after)| after)));
    a == b || bare(a) == bare(b)
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr { Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) } }

/// The columns `*` gives, in its order, as far as they are known; and whether those are all.
fn listed(shown: &[Shown]) -> (Vec<Col>, bool) {
    let (mut cols, mut all) = (vec![], true);
    for s in shown {
        match s {
            Shown::Shared(col, _) => cols.push(col.clone()),
            Shown::Own(r) => {
                all &= r.cols.is_some();
                cols.extend(r.own().into_iter().flatten().cloned());
            }
        }
    }
    (cols, all)
}

/// The columns `*` gives, in its order. None: a relation's aren't known.
fn columns(shown: &[Shown]) -> Option<Vec<Col>> {
    let (cols, all) = listed(shown);
    all.then_some(cols)
}

/// The relation of `shown` that `n` names (`t.*`), by every part that is written: `s2.t` isn't `s1.t`. None where two are `t`,
/// which the planner refuses.
fn named<'s>(n: &ObjectName, shown: &'s [Shown]) -> Option<&'s Relation> {
    let said: Vec<String> = n.0.iter().filter_map(|p| p.as_ident().map(ident)).collect();
    let mut found = shown.iter().filter_map(|s| match s {
        Shown::Own(r) if !said.is_empty() && r.name.iter().map(ident).collect::<Vec<_>>().ends_with(&said) => Some(r),
        _ => None,
    });
    found.next().filter(|_| found.next().is_none())
}

/// The name of one part that `n` is.
fn single(n: &ObjectName) -> Option<String> {
    match &n.0[..] {
        [part] => part.as_ident().map(ident),
        _ => None,
    }
}

/// The bare name an item of a SELECT list is: `k`, `(k)`. (A cast of one has its name by now: `expander::names_apart`.)
fn bare(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(ident(i)),
        Expr::Nested(e) => bare(e),
        _ => None,
    }
}

/// The column an item of a SELECT list is: `k`, `(k)`, `t.k`. No name: an expression.
fn column(e: &Expr, shown: &[Shown]) -> Col {
    let typed = |r: &Relation, name: &str| r.cols.iter().flatten().find(|(c, _)| c == name).map(|(_, t)| t.clone());
    let (name, t) = match e {
        Expr::CompoundIdentifier(parts) => {
            let (Some(last), of) = (parts.last(), ObjectName::from(parts[..parts.len().saturating_sub(1)].to_vec())) else { return Col::default() };
            (ident(last), named(&of, shown).and_then(|r| typed(r, &ident(last))))
        }
        e => {
            let Some(name) = bare(e) else { return Col::default() };
            let t = match find(shown, &name) {
                Found::At(i) => match &shown[i] {
                    Shown::Shared((_, t), _) => Some(t.clone()),
                    Shown::Own(r) => typed(r, &name),
                },
                _ => None,
            };
            (name, t)
        }
    };
    (name, t.unwrap_or_default())
}

/// The columns a SELECT list gives a query around it, as far as they are known; and whether those are all: a `*`'s may not be.
fn names(items: &[SelectItem], shown: &[Shown]) -> (Vec<Col>, bool) {
    let (mut names, mut all) = (vec![], true);
    for item in items {
        let (o, (cols, known)) = match item {
            SelectItem::UnnamedExpr(e) => (None, (vec![column(e, shown)], true)),
            SelectItem::ExprWithAlias { expr, alias } => (None, (vec![(ident(alias), column(expr, shown).1)], true)),
            SelectItem::Wildcard(o) => (Some(o), listed(shown)),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => (Some(o), named(n, shown).and_then(|r| r.cols.clone()).map_or((vec![], false), |cols| (cols, true))),
            _ => (None, (vec![], false)),
        };
        let left = match o {
            Some(o) => Options::of(o).map(|o| o.left(cols)),
            None => Some(cols),
        };
        all &= known && left.is_some();
        names.extend(left.unwrap_or_default());
    }
    (names, all)
}

/// The relation's column an item of a SELECT list gives under its own name `name`: `t.name`, or the one of a `t.*`.
fn own_item(items: &[SelectItem], shown: &[Shown], name: &str) -> Option<Expr> {
    items.iter().find_map(|item| match item {
        SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(parts)) => (ident(parts.last()?) == name).then(|| e.clone()),
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
            let (r, o) = (named(n, shown)?, Options::of(o)?);
            let has = o.replaces(name).is_none() && o.left(r.cols.clone()?).iter().any(|(c, _)| c == name);
            has.then(|| r.column(name))
        }
        _ => None,
    })
}

/// What is written after a `*`: the columns it leaves out (EXCLUDE, EXCEPT), and those it gives as something else (REPLACE).
struct Options<'o> {
    without: Vec<String>,
    replaced: Vec<(String, &'o ReplaceSelectElement)>,
}

impl<'o> Options<'o> {
    /// None: another option, which isn't read here.
    fn of(o: &'o WildcardAdditionalOptions) -> Option<Self> {
        if o.opt_ilike.is_some() || o.opt_rename.is_some() || o.opt_alias.is_some() {
            return None;
        }
        let except = o.opt_except.iter().flat_map(|e| std::iter::once(&e.first_element).chain(&e.additional_elements));
        Some(Options {
            without: excluded(o).into_iter().chain(except.map(ident)).collect(),
            replaced: o.opt_replace.iter().flat_map(|r| &r.items).map(|e| (ident(&e.column_name), &**e)).collect(),
        })
    }

    fn replaces(&self, name: &str) -> Option<&'o ReplaceSelectElement> { self.replaced.iter().find(|(n, _)| n == name).map(|(_, e)| *e) }

    /// `cols` without the ones it leaves out.
    fn left(&self, mut cols: Vec<Col>) -> Vec<Col> {
        cols.retain(|(c, _)| !self.without.contains(c));
        cols
    }

    /// Whether `cols` have each column it names, which DataFusion refuses otherwise.
    fn all_in(&self, cols: &[Col]) -> bool { self.without.iter().chain(self.replaced.iter().map(|(n, _)| n)).all(|n| cols.iter().any(|(c, _)| c == n)) }
}

/// What `*` over `shown` is, written out: each shared column once, then each relation's others, less what an EXCLUDE names
/// and with a REPLACE's in their places. None where it can't be written so (a relation with no name, an EXCLUDE of a
/// column none has): it stays a `*`.
fn star(o: &WildcardAdditionalOptions, shown: &[Shown]) -> Option<Vec<SelectItem>> {
    let options = Options::of(o)?;
    if !options.all_in(columns(shown).as_deref().unwrap_or_default()) {
        return None;
    }
    let mut items = vec![];
    for s in shown {
        match s {
            Shown::Shared((k, _), _) if options.without.contains(k) => {}
            Shown::Shared((k, _), columns) => items.push(match options.replaces(k).map_or_else(|| value(columns), |e| e.expr.clone()) {
                Expr::CompoundIdentifier(column) if column.last().map(ident).as_ref() == Some(k) => SelectItem::UnnamedExpr(Expr::CompoundIdentifier(column)),
                expr => SelectItem::ExprWithAlias { expr, alias: ident_for(k) },
            }),
            Shown::Own(r) if r.name.is_empty() => return None,
            Shown::Own(r) => {
                let own = |n: &String| r.own().is_some_and(|mut cols| cols.any(|(c, _)| c == n));
                let out: Vec<_> = r.shared.iter().chain(options.without.iter().filter(|n| own(n))).map(|n| ObjectName::from(vec![ident_for(n)])).collect();
                let theirs: Vec<_> = options.replaced.iter().filter(|(n, _)| own(n)).map(|(_, e)| Box::new((*e).clone())).collect();
                let options = WildcardAdditionalOptions {
                    opt_exclude: (!out.is_empty()).then(|| ExcludeSelectItem::Multiple(out)),
                    opt_replace: (!theirs.is_empty()).then(|| ReplaceSelectItem { items: theirs }),
                    ..Default::default()
                };
                items.push(SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(r.name.clone())), options));
            }
        }
    }
    Some(items)
}

/// Each `t.*` that gives a column the name another item has with no table (a COALESCE's `k`), a column at a time: DataFusion
/// refuses the two in one list, where `friendly::distinct_aliases` gives the later a name of its own (`k_1`). A relation that
/// gives a name twice, as a subquery's own `*` may, can't be read by its names: it keeps its `*`, and the other item takes the
/// free name. Whether a relation whose columns aren't known here stands beside such an item, not one of the statement's own
/// (`aliased`).
fn spread(items: &mut Vec<SelectItem>, shown: &[Shown], aliased: &[String]) -> bool {
    let made: HashSet<String> = items.iter().filter_map(|i| if let SelectItem::ExprWithAlias { alias, .. } = i { Some(ident(alias)) } else { None }).collect();
    let (mut unknown, mut whole) = (false, HashMap::new());
    let mut each = |item: &SelectItem| -> Option<Vec<SelectItem>> {
        let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) = item else { return None };
        let (r, options) = (named(n, shown)?, Options::of(o)?);
        unknown |= r.cols.is_none() && made.iter().any(|m| !aliased.contains(m));
        let cols = options.left(r.cols.clone()?);
        if !cols.iter().any(|(c, _)| made.contains(c)) || cols.iter().any(|(c, _)| c.is_empty()) {
            return None;
        }
        let times = |c: &String| cols.iter().filter(|(x, _)| x == c).count();
        if cols.iter().any(|(c, _)| times(c) > 1) {
            whole.extend(cols.iter().map(|(c, _)| (c.clone(), times(c))));
            return None;
        }
        Some(cols.iter().map(|(c, _)| match options.replaces(c) {
            Some(e) => SelectItem::ExprWithAlias { expr: e.expr.clone(), alias: e.column_name.clone() },
            None => SelectItem::UnnamedExpr(r.column(c)),
        }).collect())
    };
    *items = std::mem::take(items).into_iter().flat_map(|i| each(&i).unwrap_or_else(|| vec![i])).collect();
    let own: Vec<&String> = shown.iter().filter_map(|s| if let Shown::Own(r) = s { r.cols.as_ref() } else { None }).flatten().map(|(c, _)| c).collect();
    for item in items {
        let SelectItem::ExprWithAlias { alias, .. } = item else { continue };
        let name = ident(alias);
        if let Some(times) = whole.get(&name) {
            // (past those the relation's own columns of the name may have: `k`, `k_1`)
            let free = (*times..).map(|n| format!("{name}_{n}")).find(|n| !made.contains(n) && !own.contains(&n));
            *alias = ident_for(&free.unwrap_or(name));
        }
    }
    unknown
}

/// Each join of `t` by names made one by the next of `keys`, in the order `Rewrite::joined` meets them.
fn by_an_on(t: &mut TableWithJoins, keys: &mut dyn Iterator<Item = Option<Expr>>) {
    let inside = |f: &mut TableFactor, keys: &mut dyn Iterator<Item = Option<Expr>>| {
        if let TableFactor::NestedJoin { table_with_joins, alias: None } = f {
            by_an_on(table_with_joins, keys);
        }
    };
    inside(&mut t.relation, keys);
    for j in &mut t.joins {
        inside(&mut j.relation, keys);
        if by_names(&j.join_operator) && !matches!(j.join_operator, JoinOperator::AsOf { .. }) {
            if let (Some(on), Some(key)) = (constraint_mut(&mut j.join_operator), keys.next().flatten()) {
                *on = JoinConstraint::On(key);
            }
        }
    }
}

/// The rewrite's walk of one statement, a query at a time: what its FROM shows, then every name read over it.
struct Rewrite<'k> {
    told: &'k Told,
    /// The CTEs in scope, innermost last.
    ctes: Vec<(String, Option<Vec<Col>>)>,
    /// What each select around this place shows, innermost last: a subquery reads the FROMs around it too.
    scopes: Vec<Vec<Shown>>,
    /// How many subqueries were given a name (`name`).
    named: usize,
    /// Whether a name was read, in this query, as more than one column's: a COALESCE, a CASE.
    made: bool,
    /// Whether a join by names is to be one by an ON (`over`).
    over: bool,
    /// What each join by names of this query's FROM says so, in their order; none where its columns aren't known.
    keys: Vec<Option<Expr>>,
    wrote: Wrote,
}

impl Rewrite<'_> {
    /// Every bare name in `node` that a join of a FROM in scope shares, written as its column; a subquery as a query of its
    /// own (`query`).
    fn reads<N: ast::VisitMut>(&mut self, node: &mut N) { self.wrote.changed |= crate::friendly::read_names(node, self); }

    /// What the bare name `name` is here where a join shares it: in the innermost FROM that has it.
    fn read(&mut self, name: &str) -> Option<Expr> {
        let mut unsure = false;
        for shown in self.scopes.iter().rev() {
            match find(shown, name) {
                Found::No => {}
                Found::Maybe(_) | Found::Unsure => unsure = true, // (a relation's here, or a FROM's around it)
                Found::Twice => return None,
                Found::At(i) => {
                    let Shown::Shared(_, columns) = &shown[i] else { return None };
                    if unsure {
                        self.wrote.wanting = true;
                        return None;
                    }
                    let value = value(columns);
                    self.made |= !matches!(value, Expr::CompoundIdentifier(_));
                    return Some(value);
                }
            }
        }
        None
    }

    /// Rewrites a query, and gives its columns (`names`).
    fn query(&mut self, q: &mut Query) -> Option<Vec<Col>> { self.query_of(q, None) }

    /// `query`; `itself`: the name a recursive CTE's own query reads it by.
    fn query_of(&mut self, q: &mut Query, itself: Option<&TableAlias>) -> Option<Vec<Col>> {
        let (outside, made) = (self.ctes.len(), self.made);
        if let Some(with) = &mut q.with {
            for Cte { alias, query, .. } in &mut with.cte_tables {
                let cols = self.query_of(query, with.recursive.then_some(&*alias));
                self.ctes.push((ident(&alias.name), renamed(cols, alias)));
            }
        }
        let order: &mut [OrderByExpr] = match &mut q.order_by {
            Some(OrderBy { kind: OrderByKind::Expressions(terms), .. }) => terms.as_mut_slice(),
            _ => &mut [],
        };
        let cols = self.body(&mut q.body, order, itself);
        if let Some(limit) = &mut q.limit_clause {
            self.reads(limit);
        }
        self.ctes.truncate(outside);
        self.made = made;
        cols
    }

    fn body(&mut self, body: &mut SetExpr, order: &mut [OrderByExpr], itself: Option<&TableAlias>) -> Option<Vec<Col>> {
        if let SetExpr::Select(s) = body {
            return self.select(s, order);
        }
        // (the ORDER BY of a UNION, or of a query in parentheses, reads the answer's own columns)
        self.scopes.push(vec![untold()]);
        order.iter_mut().for_each(|o| self.reads(o));
        self.scopes.pop();
        match body {
            SetExpr::Query(q) => self.query_of(q, itself),
            SetExpr::SetOperation { left, right, .. } => {
                let cols = self.body(left, &mut [], None);
                if let Some(alias) = itself {
                    self.ctes.push((ident(&alias.name), renamed(cols.clone(), alias))); // (the terms after its first read it, by that one's columns)
                }
                self.body(right, &mut [], None);
                cols
            }
            SetExpr::Values(v) => {
                self.reads(v);
                Some((1..=v.rows.first().map_or(0, |row| row.len())).map(|i| (format!("column{i}"), String::new())).collect())
            }
            SetExpr::Insert(s) | SetExpr::Update(s) | SetExpr::Delete(s) | SetExpr::Merge(s) => {
                self.reads(s);
                None
            }
            _ => None,
        }
    }

    /// Rewrites a select, and its query's ORDER BY: its FROM first, then all that reads it.
    fn select(&mut self, s: &mut Select, order: &mut [OrderByExpr]) -> Option<Vec<Col>> {
        let mut from = std::mem::take(&mut s.from);
        if from.iter().any(shares) {
            from.iter_mut().for_each(|t| self.name(t));
        }
        let mut shown: Vec<Shown> = vec![];
        let around = std::mem::take(&mut self.keys);
        for t in &mut from {
            let item = self.joined(t, &shown);
            shown.extend(item);
        }
        let keys = std::mem::replace(&mut self.keys, around);
        if !s.lateral_views.is_empty() {
            shown.push(untold()); // (Hive's LATERAL VIEW adds columns of its own)
        }
        let (names, all) = names(&s.projection, &shown);
        let shared = shown.iter().any(|s| matches!(s, Shown::Shared(..)));
        let aliased: Vec<String> = s.projection.iter().filter_map(|i| if let SelectItem::ExprWithAlias { alias, .. } = i { Some(ident(alias)) } else { None }).collect();
        let mut distinct = s.distinct.take();
        let on = matches!(distinct, Some(Distinct::On(_)));
        let mut items = std::mem::take(&mut s.projection);
        if shared {
            items = items.into_iter().flat_map(|item| {
                let SelectItem::Wildcard(o) = &item else { return vec![item] };
                let written = star(o, &shown);
                self.wrote.wanting |= columns(&shown).is_none() && (written.is_none() || *o != WildcardAdditionalOptions::default());
                self.wrote.changed |= written.is_some();
                written.unwrap_or_else(|| vec![item])
            }).collect();
        }
        // (a `*` that stays one takes the join's two columns for one)
        if self.over && !keys.is_empty() && !items.iter().any(|i| matches!(i, SelectItem::Wildcard(_))) {
            let mut keys = keys.into_iter();
            from.iter_mut().for_each(|t| by_an_on(t, &mut keys));
            self.wrote.changed = true;
        }
        self.scopes.push(shown);
        for item in &mut items {
            let SelectItem::UnnamedExpr(e) = item else {
                self.reads(item);
                continue;
            };
            let was = e.clone();
            self.made = false;
            self.reads(e);
            if self.made {
                // (it keeps the name it was written by, where no table's column gives it one)
                let alias = bare(&was).map_or_else(|| Ident::with_quote('"', print(&was)), |k| ident_for(&k));
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias };
            }
        }
        self.reads(s);
        let keys = if let Some(Distinct::On(keys)) = &mut distinct { keys.as_mut_slice() } else { &mut [] };
        for key in keys.iter_mut().chain(order.iter_mut().map(|o| &mut o.expr)) {
            // (Postgres reads a bare name here as the answer's column first, and as the FROM's inside an expression. So does the
            // planner, but for a DISTINCT ON's `k` where the list has `l.k`: there it is written as the list has it)
            if let Some(k) = bare(key) {
                let answers = names.iter().any(|(n, _)| *n == k);
                if aliased.contains(&k) || answers && !on {
                    continue;
                }
                if let Some(own) = self.scopes.last().filter(|_| on && shared).and_then(|shown| own_item(&items, shown, &k)) {
                    *key = own;
                    self.wrote.changed = true;
                    continue;
                }
                self.wrote.wanting |= !answers && !all && self.read(&k).is_some(); // (a `t.*` whose columns aren't known may have it)
            }
            self.reads(key);
        }
        let shown = self.scopes.pop().unwrap_or_default();
        if shared {
            self.wrote.wanting |= spread(&mut items, &shown, &aliased);
        }
        (s.projection, s.from, s.distinct) = (items, from, distinct);
        if shared {
            crate::friendly::distinct_aliases(s);
        }
        all.then_some(names)
    }

    /// Names each subquery and function of a FROM that has no name, so that a column of it can be written: a subquery (Postgres
    /// 16 takes one with none) by a name of its own, a function by the function's, as Postgres does.
    fn name(&mut self, t: &mut TableWithJoins) {
        for f in std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation)) {
            let (alias, name) = match f {
                TableFactor::Derived { alias, .. } => {
                    self.named += usize::from(alias.is_none());
                    (alias, format!("__pondra_from_{}", self.named))
                }
                TableFactor::UNNEST { alias, .. } => (alias, "unnest".to_string()),
                TableFactor::Function { name, alias, .. } | TableFactor::Table { name, alias, args: Some(_), .. } => (alias, name.0.last().and_then(|p| p.as_ident()).map(ident).unwrap_or_default()),
                TableFactor::NestedJoin { table_with_joins, alias: None } => {
                    self.name(table_with_joins);
                    continue;
                }
                _ => continue,
            };
            if alias.is_none() && !name.is_empty() {
                *alias = Some(TableAlias { explicit: true, name: ident_for(&name), columns: vec![], at: None });
                self.wrote.changed = true;
            }
        }
    }

    /// What one item of a FROM shows, its joins made from the left; `before` is what the items before it show, which a
    /// LATERAL reads.
    fn joined(&mut self, t: &mut TableWithJoins, before: &[Shown]) -> Vec<Shown> {
        let mut left = self.factor(&mut t.relation, before);
        for j in &mut t.joins {
            let right = self.factor(&mut j.relation, &[before, &left[..]].concat());
            left = self.join(left, right, &mut j.join_operator);
        }
        left
    }

    fn factor(&mut self, f: &mut TableFactor, before: &[Shown]) -> Vec<Shown> {
        // (a join by names under a name of its own shows the one column alone, `j.k`: a subquery's `*`)
        if let TableFactor::NestedJoin { table_with_joins, alias: alias @ Some(_) } = f {
            if shares(table_with_joins) {
                let all = crate::text::select_of(vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())], vec![(**table_with_joins).clone()], None);
                *f = TableFactor::Derived { lateral: false, subquery: Box::new(crate::text::query_of(all)), alias: alias.take(), sample: None };
                self.wrote.changed = true;
            }
        }
        match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                // (a file's name, `'x.parquet'`, is an identifier's before a column)
                let part = |i: &Ident| if i.quote_style == Some('\'') { Ident::with_quote('"', &i.value) } else { i.clone() };
                let parts = name.0.iter().map(|p| p.as_ident().map(part)).collect::<Option<Vec<_>>>().unwrap_or_default();
                let called = object(name);
                if let Some((_, cols)) = self.ctes.iter().rev().find(|(n, _)| *n == called) {
                    return vec![relation(parts, alias.as_ref(), cols.clone())];
                }
                match self.told.tables.get(&called) {
                    Some(cols) => {
                        let shown = relation(parts, alias.as_ref(), Some(cols.clone()));
                        self.wrote.relations.push((called, print(&*f)));
                        vec![shown]
                    }
                    _ => vec![self.answered(alias.as_ref().map_or(parts, |a| vec![a.name.clone()]), called, print(&*f))],
                }
            }
            TableFactor::Derived { lateral, subquery, alias, .. } => {
                if *lateral {
                    self.scopes.push(before.to_vec());
                }
                let cols = self.query(subquery);
                if *lateral {
                    self.scopes.pop();
                }
                vec![relation(vec![], alias.as_ref(), cols)]
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let shown = self.joined(table_with_joins, before);
                match alias {
                    None => shown,
                    alias => vec![relation(vec![], alias.as_ref(), columns(&shown))],
                }
            }
            other => {
                // (a function's rows, whose arguments read the items before it; a PIVOT and the like read their own table)
                let (scope, alias) = match &*other {
                    TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } | TableFactor::TableFunction { alias, .. } => (before.to_vec(), alias),
                    _ => (vec![untold()], &None),
                };
                let shown = self.answered(alias.iter().map(|a| a.name.clone()).collect(), String::new(), print(&*other));
                self.scopes.push(scope);
                self.reads(other);
                self.scopes.pop();
                vec![shown]
            }
        }
    }

    /// The relation a FROM writes as `text`, which the catalog hasn't (`called`): its columns as it answered them, its alias's
    /// names in them, once it was asked (`written`).
    fn answered(&mut self, name: Vec<Ident>, called: String, text: String) -> Shown {
        let Some((table, cols)) = self.told.asked.get(&text) else {
            self.wrote.relations.push((called, text));
            return relation(name, None, None);
        };
        relation(if name.is_empty() { table.iter().map(|t| Ident::with_quote('"', t)).collect() } else { name }, None, Some(cols.clone()))
    }

    /// The columns a join's key `name` is read from on one side of it (`left`, `right`). That side shows it no longer: the
    /// join does, first. None: the side hasn't the one column, or may not.
    fn take(&mut self, side: &mut Vec<Shown>, name: &str, which: &str) -> Option<Part> {
        let i = match find(side, name) {
            Found::At(i) | Found::Maybe(i) => i,
            Found::Unsure => {
                self.wrote.wanting = true;
                return None;
            }
            Found::Twice => return self.refuse(given_twice(name, which)),
            // (a system column, `_row_id`, is none of these)
            Found::No if name.starts_with('_') => return None,
            Found::No => return self.refuse(crate::codes::coded("42703", format!("column \"{name}\" specified in USING clause does not exist in {which} table"))),
        };
        match &mut side[i] {
            Shown::Own(r) => {
                r.shared.push(name.to_string());
                let typed = r.cols.iter().flatten().find(|(c, _)| c == name).map(|(_, t)| t.clone()).unwrap_or_default();
                Some(Part { of: vec![r.column(name)], typed, shared: false })
            }
            Shown::Shared((_, typed), of) => {
                let part = Part { of: std::mem::take(of), typed: std::mem::take(typed), shared: true };
                side.remove(i);
                Some(part)
            }
        }
    }

    fn refuse(&mut self, why: anyhow::Error) -> Option<Part> {
        self.wrote.refused.get_or_insert(why);
        None
    }

    /// What two sides show once joined: the columns the join shares, in its order, then the left's others and the right's.
    fn join(&mut self, mut left: Vec<Shown>, mut right: Vec<Shown>, op: &mut JoinOperator) -> Vec<Shown> {
        let apart = [&left[..], &right[..]].concat();
        let whose = whose(op);
        if let JoinOperator::AsOf { constraint, .. } = op {
            // (one by names makes its own one column of two: `asof.rs`)
            let more = if matches!(constraint, JoinConstraint::Using(_) | JoinConstraint::Natural) { vec![untold()] } else { vec![] };
            self.scopes.push(apart.clone());
            self.reads(op);
            self.scopes.pop();
            return [apart, more].concat();
        }
        let Some(on) = constraint_mut(op) else { return [apart, vec![untold()]].concat() };
        let natural = *on == JoinConstraint::Natural;
        let at = self.keys.len();
        if natural || matches!(on, JoinConstraint::Using(_)) {
            self.keys.push(None);
        }
        let keys: Option<Vec<String>> = match on {
            JoinConstraint::On(e) => {
                self.scopes.push(apart.clone());
                self.reads(e);
                self.scopes.pop();
                Some(vec![])
            }
            JoinConstraint::None => Some(vec![]),
            JoinConstraint::Using(names) => names.iter().map(single).collect(),
            JoinConstraint::Natural => {
                let both = columns(&left).zip(columns(&right));
                self.wrote.wanting |= both.is_none();
                both.map(|(l, r)| l.into_iter().map(|(c, _)| c).filter(|c| !c.is_empty() && r.iter().any(|(k, _)| k == c)).collect())
            }
        };
        let Some(keys) = keys else { return [apart, vec![untold()]].concat() };
        let alone = match whose {
            Whose::LeftAlone => Some(left.clone()),
            Whose::RightAlone => Some(right.clone()),
            _ => None,
        };
        let mut taken: Vec<(String, Part, Part)> = vec![];
        for k in keys {
            if taken.iter().any(|(t, ..)| *t == k) {
                self.refuse(crate::codes::coded("42701", format!("column name \"{k}\" appears more than once in USING clause")));
                return [apart, vec![untold()]].concat();
            }
            let (Some(l), Some(r)) = (self.take(&mut left, &k, "left"), self.take(&mut right, &k, "right")) else { return [apart, vec![untold()]].concat() };
            taken.push((k, l, r));
        }
        // (a key a join before shares isn't one column of a side, so the join is by its value: USING names a side's own. And a
        // NATURAL one names its keys, or none: the planner's is by the system columns too, `_row_id` among them, once a query
        // names one, and a cross join where there is no key, whichever side keeps its rows)
        let by_value = taken.iter().any(|(_, l, r)| l.shared || r.shared);
        let equal = taken.iter().map(|(_, l, r)| binary(value(&l.of), BinaryOperator::Eq, value(&r.of)));
        let equal = equal.reduce(|a, b| binary(a, BinaryOperator::And, b));
        if by_value || natural && taken.is_empty() {
            *on = JoinConstraint::On(equal.unwrap_or_else(|| Expr::value(ast::Value::Boolean(true))));
            self.keys.truncate(at);
        } else if !taken.is_empty() {
            if natural {
                *on = JoinConstraint::Using(taken.iter().map(|(k, ..)| ObjectName::from(vec![ident_for(k)])).collect());
            }
            self.keys[at] = equal;
        }
        self.wrote.changed |= by_value || natural;
        if let Some(alone) = alone {
            return alone;
        }
        let shared = taken.into_iter().map(|(k, l, r)| {
            let of = match whose {
                Whose::Right => common(&r, &l),
                Whose::Both => [&l.of[..], &r.of[..]].concat(),
                _ => common(&l, &r),
            };
            // (two types' common one has no name here; it is neither's, for a join after)
            let typed = if alike(&l.typed, &r.typed) || l.typed.is_empty() || r.typed.is_empty() { l.typed } else { format!("{} and {}", l.typed, r.typed) };
            Shown::Shared((k, typed), of)
        });
        shared.chain(left).chain(right).collect()
    }
}

/// The names of an expression, read where its query's FROMs are in scope; a query in it is read as one of its own.
impl crate::friendly::Names for Rewrite<'_> {
    fn means(&mut self, name: &Ident) -> Option<Expr> { self.read(&ident(name)) }
    fn query(&mut self, q: &mut Query) { Rewrite::query(self, q); }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `k:bigint w`, as columns.
    fn cols(of: &str) -> Vec<Col> { of.split(' ').map(|c| c.split_once(':').unwrap_or((c, ""))).map(|(c, t)| (c.to_string(), t.to_string())).collect() }

    /// The catalog's relations; `f` and `g(1)`, a file and a function's rows, answered nothing yet.
    fn told() -> Told {
        let tables = [("l", "a k:integer x"), ("r", "b k:integer y"), ("c", "k:integer z m"), ("d", "m w"), ("s.t", "k v"), ("s2.t", "k w"), ("big", "k:bigint w"), ("txt", "k:text t"), ("n1", "p"), ("n2", "q"),
            ("num", "k:numeric(10,2)"), ("wide", "k:numeric(12,4)")];
        Told { tables: tables.into_iter().map(|(n, of)| (n.to_string(), cols(of))).collect(), asked: HashMap::new() }
    }

    fn written(sql: &str, told: &Told) -> (Statement, Wrote) {
        let stmt = crate::pg_trace::one(sql).unwrap_or_else(|| panic!("{sql}: a statement"));
        assert!(looks(&stmt) && wanted(sql), "{sql}: found");
        let (out, wrote) = rewrite(&stmt, told);
        assert_eq!(wrote.changed, out != stmt, "{sql}: said");
        assert!(!stands(&stmt, &known(told)) || !wrote.changed && !wrote.wanting && wrote.refused.is_none(), "{sql}: told to stand as it is");
        (out, wrote)
    }

    /// What `told` has of the catalog, as `pg_trace` gives it.
    fn known(told: &Told) -> Known { told.tables.iter().map(|(n, cols)| (n.clone(), Some(cols.iter().map(|(c, _)| (c.clone(), None, None)).collect()))).collect() }

    /// A join by names that reads no key by its bare name is left as it is without a rewrite; and any that may need one isn't.
    #[test]
    fn a_join_that_stands_is_told_without_a_rewrite() {
        let told = told();
        for (sql, stand) in [
            ("SELECT count(*), sum(x.b) FROM r x JOIN r y USING (k)", true),
            ("SELECT a, l.k FROM l LEFT JOIN r USING (k) JOIN d ON m = l.k WHERE r.k > 1 AND EXISTS (SELECT 1 FROM c WHERE c.k = l.k) ORDER BY b", true),
            ("SELECT a FROM (SELECT l.k, a FROM l INNER JOIN r USING (k)) AS q WHERE a > 1", true),
            // (a key read by its bare name, in a list, a condition, a subquery, an ORDER BY, or as a struct)
            ("SELECT k FROM l JOIN r USING (k)", false),
            ("SELECT a FROM l JOIN r USING (k) WHERE K = 1", false),
            ("SELECT a FROM l JOIN r USING (k) WHERE EXISTS (SELECT 1 FROM d WHERE m = k)", false),
            ("SELECT a FROM l JOIN r USING (k) ORDER BY k", false),
            ("SELECT k.f FROM l JOIN r USING (k)", false),
            // (a `*`, another kind of join, a key two joins share, a WITH, a relation of no known columns, a key a side lacks)
            ("SELECT * FROM l JOIN r USING (k)", false),
            ("SELECT l.* FROM l JOIN r USING (k)", false),
            ("SELECT a FROM l RIGHT JOIN r USING (k)", false),
            ("SELECT a FROM l NATURAL JOIN r", false),
            ("SELECT a FROM l JOIN r USING (k) JOIN c USING (k)", false),
            ("WITH l AS (SELECT 1 AS k, 2 AS a) SELECT a FROM l JOIN r USING (k)", false),
            ("SELECT a FROM l JOIN f USING (k)", false),
            ("SELECT a FROM l JOIN r AS o(k, j) USING (k)", false),
            ("SELECT a FROM l JOIN (SELECT k FROM r) AS q USING (k)", false),
            ("SELECT a FROM l JOIN r USING (a)", false),
            // (a `*` or a DISTINCT anywhere, which takes both keys for one)
            ("SELECT * FROM (SELECT l.k, a FROM l INNER JOIN r USING (k)) AS q WHERE a > 1", false),
            ("SELECT DISTINCT l.k, r.k FROM l INNER JOIN r USING (k)", false),
            // (a DISTINCT ON's bare name is written as the list has it)
            ("SELECT DISTINCT ON (k2) l.a AS k2 FROM l JOIN r USING (k) ORDER BY k2", false),
        ] {
            let (out, _) = written(sql, &told);
            assert_eq!(stands(&crate::pg_trace::one(sql).unwrap(), &known(&told)), stand, "{sql}: {out}");
        }
    }

    /// The one column a join by names makes is the side's Postgres reads, everywhere a query writes it; `l.k` and `r.k` stay
    /// each side's own, and a name that isn't the join's stays as it is. (Each rewrite's answer is the original's at
    /// Postgres 16: `tests/forms/using.slt`.)
    #[test]
    fn a_shared_name_is_the_column_postgres_reads() {
        let told = told();
        for (sql, want) in [
            // (INNER and LEFT: the left's, a plain column, so their plans are `l.k`'s)
            ("SELECT k, a FROM l JOIN r USING (k) WHERE k = 1 GROUP BY k, a HAVING max(k) > 0 ORDER BY k", "SELECT l.k, a FROM l JOIN r USING(k) WHERE l.k = 1 GROUP BY l.k, a HAVING max(l.k) > 0 ORDER BY k"),
            ("SELECT k, v FROM s.t LEFT JOIN r AS q USING (k)", "SELECT s.t.k, v FROM s.t LEFT JOIN r AS q USING(k)"),
            // (RIGHT: the right's; FULL: the first that isn't NULL, by its own name, and an expression of it by its text)
            ("SELECT k, sum(b) OVER (PARTITION BY k ORDER BY k + 1) FROM l RIGHT JOIN r USING (k) ORDER BY -k", "SELECT r.k, sum(b) OVER (PARTITION BY r.k ORDER BY r.k + 1) FROM l RIGHT JOIN r USING(k) ORDER BY -r.k"),
            ("SELECT K, k + 1, (k) FROM l FULL JOIN r USING (k) WHERE k > 0", "SELECT COALESCE(l.k, r.k) AS k, COALESCE(l.k, r.k) + 1 AS \"k + 1\", (COALESCE(l.k, r.k)) AS \"k_1\" FROM l FULL JOIN r USING(k) WHERE COALESCE(l.k, r.k) > 0"),
            ("SELECT l.k, r.k FROM l FULL JOIN r USING (k)", "SELECT l.k, r.k FROM l FULL JOIN r USING(k)"),
            // (two types: their common one, as a CASE has it; a text and another have none)
            ("SELECT k FROM l JOIN big USING (k)", "SELECT CASE WHEN false THEN COALESCE(l.k, big.k) ELSE l.k END AS k FROM l JOIN big USING(k)"),
            ("SELECT k / 2 FROM (SELECT k AS k FROM big) AS q RIGHT JOIN l AS o USING (k)", "SELECT CASE WHEN false THEN COALESCE(o.k, q.k) ELSE o.k END / 2 AS \"k / 2\" FROM (SELECT k AS k FROM big) AS q RIGHT JOIN l AS o USING(k)"),
            ("SELECT k FROM l FULL JOIN big USING (k) JOIN big AS e USING (k)", "SELECT CASE WHEN false THEN COALESCE(l.k, big.k, e.k) ELSE COALESCE(l.k, big.k) END AS k FROM l FULL JOIN big USING(k) JOIN big AS e ON COALESCE(l.k, big.k) = e.k"),
            ("SELECT k FROM l JOIN txt USING (k)", "SELECT l.k FROM l JOIN txt USING(k)"),
            // (a chain: a join whose key is already one column of two is by its value)
            ("SELECT k FROM l JOIN r USING (k) JOIN c USING (k) WHERE k > 1", "SELECT l.k FROM l JOIN r USING(k) JOIN c ON l.k = c.k WHERE l.k > 1"),
            ("SELECT k FROM l JOIN r USING (k) FULL JOIN c USING (k)", "SELECT COALESCE(l.k, c.k) AS k FROM l JOIN r USING(k) FULL JOIN c ON l.k = c.k"),
            ("SELECT k FROM l FULL JOIN r USING (k) RIGHT JOIN c USING (k)", "SELECT c.k FROM l FULL JOIN r USING(k) RIGHT JOIN c ON COALESCE(l.k, r.k) = c.k"),
            ("SELECT k FROM l FULL JOIN (r FULL JOIN c USING (k)) USING (k)", "SELECT COALESCE(l.k, r.k, c.k) AS k FROM l FULL JOIN (r FULL JOIN c USING(k)) ON l.k = COALESCE(r.k, c.k)"),
            ("SELECT 1 FROM l FULL JOIN r USING (k) JOIN d ON k = m", "SELECT 1 FROM l FULL JOIN r USING(k) JOIN d ON COALESCE(l.k, r.k) = m"),
            // (`*`: the shared column first, once)
            ("SELECT * FROM l JOIN r USING (k)", "SELECT l.k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l JOIN r USING(k)"),
            ("SELECT * FROM l NATURAL FULL JOIN r", "SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l FULL JOIN r USING(k)"),
            ("SELECT * EXCLUDE (k, a) REPLACE (b + k AS b) FROM l RIGHT JOIN r USING (k)", "SELECT l.* EXCLUDE (k, a), r.* EXCLUDE (k) REPLACE (b + r.k AS b) FROM l RIGHT JOIN r USING(k)"),
            ("SELECT * FROM l JOIN (SELECT k, b AS v FROM r) USING (k)", "SELECT l.k, l.* EXCLUDE (k), __pondra_from_1.* EXCLUDE (k) FROM l JOIN (SELECT k, b AS v FROM r) AS __pondra_from_1 USING(k)"),
            ("SELECT j.k, * FROM (l FULL JOIN r USING (k)) AS j", "SELECT j.k, * FROM (SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l FULL JOIN r ON l.k = r.k) AS j"),
            // (beside a `*` or a DISTINCT that would take the two for one, wherever the join stands: by its value. A `*` over the
            // join itself is written out, and none that can't be is)
            ("SELECT * FROM l, r WHERE l.k IN (SELECT l.k FROM l JOIN r USING (k) NATURAL JOIN c)", "SELECT * FROM l, r WHERE l.k IN (SELECT l.k FROM l JOIN r ON l.k = r.k JOIN c ON l.k = c.k)"),
            ("SELECT DISTINCT l.*, r.* FROM l JOIN r USING (k)", "SELECT DISTINCT l.*, r.* FROM l JOIN r ON l.k = r.k"),
            ("SELECT * FROM (SELECT *, r.k AS n FROM l LEFT JOIN (r JOIN c USING (k)) USING (k))", "SELECT * FROM (SELECT l.k, l.* EXCLUDE (k), r.* EXCLUDE (k), c.* EXCLUDE (k), r.k AS n FROM l LEFT JOIN (r JOIN c ON r.k = c.k) ON l.k = r.k)"),
            // (a relation's own column of the name beside the COALESCE, which DataFusion takes only by another name)
            ("SELECT l.*, k FROM l FULL JOIN r USING (k)", "SELECT l.a, l.k, l.x, COALESCE(l.k, r.k) AS \"k_1\" FROM l FULL JOIN r USING(k)"),
            ("SELECT * FROM l FULL JOIN r USING (k), big", "SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k), big.k AS \"k_1\", big.w FROM l FULL JOIN r USING(k), big"),
            // (a relation with the name twice can't be written out by it: it keeps its `*`, and the COALESCE takes the other name)
            ("SELECT * FROM (SELECT * FROM l CROSS JOIN c) AS q JOIN (r FULL JOIN big USING (k)) ON true", "SELECT q.*, COALESCE(r.k, big.k) AS k_2, r.* EXCLUDE (k), big.* EXCLUDE (k) FROM (SELECT * FROM l CROSS JOIN c) AS q JOIN (r FULL JOIN big ON r.k = big.k) ON true"),
            // (ORDER BY reads the answer's column first, and the FROM's inside an expression or by a DISTINCT ON)
            ("SELECT b AS k FROM l RIGHT JOIN r USING (k) ORDER BY k, k + 1", "SELECT b AS k FROM l RIGHT JOIN r USING(k) ORDER BY k, r.k + 1"),
            ("SELECT DISTINCT ON (k) k, b FROM l RIGHT JOIN r USING (k) ORDER BY k, b DESC", "SELECT DISTINCT ON (r.k) r.k, b FROM l RIGHT JOIN r USING(k) ORDER BY r.k, b DESC"),
            // (whose `k` is the list's own first too: `l.k`, one of `l.*`'s, an AS's, which the planner reads so)
            ("SELECT DISTINCT ON (k) l.k, b FROM l RIGHT JOIN r USING (k) ORDER BY k, b", "SELECT DISTINCT ON (l.k) l.k, b FROM l RIGHT JOIN r USING(k) ORDER BY l.k, b"),
            ("SELECT DISTINCT ON (k) l.* FROM l RIGHT JOIN r USING (k)", "SELECT DISTINCT ON (l.k) l.* FROM l RIGHT JOIN r USING(k)"),
            ("SELECT DISTINCT ON (k) b AS k, l.k AS n FROM l RIGHT JOIN r USING (k) ORDER BY k", "SELECT DISTINCT ON (k) b AS k, l.k AS n FROM l RIGHT JOIN r USING(k) ORDER BY k"),
            ("SELECT DISTINCT ON (k) l.k AS n FROM l RIGHT JOIN r USING (k) ORDER BY k", "SELECT DISTINCT ON (r.k) l.k AS n FROM l RIGHT JOIN r USING(k) ORDER BY r.k"),
            ("SELECT k FROM l FULL JOIN r USING (k) UNION SELECT k FROM c ORDER BY k", "SELECT COALESCE(l.k, r.k) AS k FROM l FULL JOIN r USING(k) UNION SELECT k FROM c ORDER BY k"),
            // (a subquery reads the FROM around it where its own hasn't the name)
            ("SELECT b FROM l RIGHT JOIN r USING (k) WHERE EXISTS (SELECT 1 FROM d WHERE m = k) AND b > (SELECT max(m) FROM c WHERE k = 1)", "SELECT b FROM l RIGHT JOIN r USING(k) WHERE EXISTS (SELECT 1 FROM d WHERE m = r.k) AND b > (SELECT max(m) FROM c WHERE k = 1)"),
            ("SELECT v FROM l RIGHT JOIN r USING (k), LATERAL (SELECT k * 2 AS v) q", "SELECT v FROM l RIGHT JOIN r USING(k), LATERAL (SELECT r.k * 2 AS v) q"),
            ("WITH q AS (SELECT k, a FROM l), l AS (SELECT k AS n FROM r) SELECT k, n FROM q RIGHT JOIN c USING (k), l", "WITH q AS (SELECT k, a FROM l), l AS (SELECT k AS n FROM r) SELECT c.k, n FROM q RIGHT JOIN c USING(k), l"),
            // (a recursive query's own rows have its first term's columns)
            ("WITH RECURSIVE t AS (SELECT 1 AS k UNION ALL SELECT k + 1 FROM l NATURAL RIGHT JOIN t WHERE k < 5) SELECT k FROM t", "WITH RECURSIVE t AS (SELECT 1 AS k UNION ALL SELECT t.k + 1 FROM l RIGHT JOIN t USING(k) WHERE t.k < 5) SELECT k FROM t"),
            ("WITH RECURSIVE t(k) AS (SELECT 1 UNION ALL (SELECT k + 1 FROM l NATURAL RIGHT JOIN t WHERE k < 5)) SELECT k FROM t", "WITH RECURSIVE t (k) AS (SELECT 1 UNION ALL (SELECT t.k + 1 FROM l RIGHT JOIN t USING(k) WHERE t.k < 5)) SELECT k FROM t"),
            ("INSERT INTO d SELECT k, b FROM l RIGHT JOIN r USING (k)", "INSERT INTO d SELECT r.k, b FROM l RIGHT JOIN r USING(k)"),
            // (a relation whose columns aren't known here has the key it is joined by)
            ("SELECT * FROM l RIGHT JOIN f USING (k) WHERE k = 1", "SELECT f.k, l.* EXCLUDE (k), f.* EXCLUDE (k) FROM l RIGHT JOIN f USING(k) WHERE f.k = 1"),
            // (a NATURAL join names its keys, or none: the planner's is by `_row_id` too once a query names it)
            ("SELECT l._row_id, a FROM l NATURAL JOIN r", "SELECT l._row_id, a FROM l JOIN r USING(k)"),
            ("SELECT a FROM l NATURAL JOIN r NATURAL LEFT JOIN c", "SELECT a FROM l JOIN r USING(k) LEFT JOIN c ON l.k = c.k"),
            ("SELECT p FROM n1 NATURAL LEFT JOIN n2", "SELECT p FROM n1 LEFT JOIN n2 ON true"),
            ("SELECT p FROM n1 NATURAL JOIN n2", "SELECT p FROM n1 JOIN n2 ON true"),
            // (two tables of one name in two schemas: `s2.t` is the one it says)
            ("SELECT s2.t.*, k FROM s.t FULL JOIN s2.t USING (k)", "SELECT s2.t.k, s2.t.w, COALESCE(s.t.k, s2.t.k) AS \"k_1\" FROM s.t FULL JOIN s2.t USING(k)"),
            ("SELECT * FROM l FULL JOIN s.t USING (k), s2.t", "SELECT COALESCE(l.k, s.t.k) AS k, l.* EXCLUDE (k), s.t.* EXCLUDE (k), s2.t.k AS \"k_1\", s2.t.w FROM l FULL JOIN s.t USING(k), s2.t"),
            ("SELECT * FROM (SELECT s2.t.* FROM s.t JOIN s2.t USING (k)) AS q JOIN d USING (w)", "SELECT q.w, q.* EXCLUDE (w), d.* EXCLUDE (w) FROM (SELECT s2.t.* FROM s.t JOIN s2.t USING(k)) AS q JOIN d USING(w)"),
            // (two NUMERICs are one type, whatever their digits)
            ("SELECT k FROM num LEFT JOIN wide USING (k)", "SELECT num.k FROM num LEFT JOIN wide USING(k)"),
            // (a function with no name goes by its own, as in Postgres, so `*` is written out beside it)
            ("SELECT * FROM l RIGHT JOIN r USING (k), unnest(ARRAY[1])", "SELECT r.k, l.* EXCLUDE (k), r.* EXCLUDE (k), unnest.* FROM l RIGHT JOIN r USING(k), UNNEST(ARRAY[1]) AS unnest"),
            ("SELECT * FROM l RIGHT JOIN r USING (k), LATERAL g(b)", "SELECT r.k, l.* EXCLUDE (k), r.* EXCLUDE (k), g.* FROM l RIGHT JOIN r USING(k), LATERAL g(b) AS g"),
            // (an as-of join shows both its sides, and reads the one column of the join before it)
            ("SELECT * FROM l RIGHT JOIN r USING (k) ASOF JOIN d MATCH_CONDITION (b >= w) ON k = m", "SELECT r.k, l.* EXCLUDE (k), r.* EXCLUDE (k), d.* FROM l RIGHT JOIN r USING(k) ASOF JOIN d MATCH_CONDITION (b >= w) ON r.k = m"),
            // (left as they are: two relations have the name; a join that shows one side alone)
            ("SELECT k FROM l JOIN r USING (k), c", "SELECT k FROM l JOIN r USING(k), c"),
            ("SELECT k FROM l LEFT SEMI JOIN r USING (k)", "SELECT k FROM l LEFT SEMI JOIN r USING(k)"),
            ("SELECT k FROM l RIGHT ANTI JOIN r USING (k)", "SELECT k FROM l RIGHT ANTI JOIN r USING(k)"),
        ] {
            let (out, wrote) = written(sql, &told);
            assert_eq!(out.to_string(), want);
            assert!(!wrote.wanting && wrote.refused.is_none(), "{sql}: taken as it is");
            assert!(!rewrite(&out, &told).1.changed, "{want}: nothing more to write");
        }
        assert!(!looks(&crate::pg_trace::one("SELECT k FROM l JOIN r ON l.k = r.k, (SELECT 1) q").unwrap()));
    }

    /// It is read the same however deep it stands: under CTE layers, in subqueries on either side of a join, in the query a
    /// COPY writes and in a MERGE's source.
    #[test]
    fn a_shared_name_is_read_alike_however_deep_it_stands() {
        let (from, read) = ("SELECT k, b FROM l RIGHT JOIN r USING (k) WHERE k > 1", "SELECT r.k, b FROM l RIGHT JOIN r USING(k) WHERE r.k > 1");
        for around in [
            "WITH a AS ({}), e AS (SELECT * FROM a) SELECT k FROM (SELECT * FROM (SELECT * FROM e) AS f) AS g",
            "SELECT 1 FROM c LEFT JOIN (SELECT * FROM ({}) AS e) AS f ON f.k = c.k",
            "SELECT 1 FROM ({}) AS e JOIN c ON e.k = c.k WHERE EXISTS (SELECT 1 FROM ({}) AS f WHERE f.k = c.k)",
            "SELECT (SELECT max(b) FROM ({}) AS e) UNION ALL (SELECT b FROM ({}) AS e LIMIT 1)",
            "COPY (WITH a AS ({}) SELECT * FROM a) TO 'out.csv'",
            "MERGE INTO c USING (SELECT * FROM ({}) AS e) AS s ON c.k = s.k WHEN MATCHED THEN UPDATE SET m = s.b",
        ] {
            let (out, wrote) = written(&around.replace("{}", from), &told());
            let read = if around.contains('*') { &read.replace("USING(k)", "ON l.k = r.k") } else { read }; // (`over`)
            assert_eq!(out.to_string(), crate::pg_trace::one(&around.replace("{}", read)).unwrap().to_string(), "{around}");
            assert!(!wrote.wanting && wrote.refused.is_none(), "{around}");
        }
    }

    /// Recursive queries nested in each other's first terms (as deep as the parser takes) are each rewritten once: a term
    /// rewritten apart to learn its columns would double the work of every one in it.
    #[test]
    fn nested_recursive_queries_are_each_rewritten_once() {
        let query = |k: &str, from: &str| (0..14).fold(format!("SELECT {k} FROM {from}"), |q, i| {
            format!("WITH RECURSIVE t{i} AS (SELECT k FROM ({q}) AS q UNION ALL SELECT k + 1 FROM t{i} WHERE k < 5) SELECT k FROM t{i}")
        });
        let (out, wrote) = written(&query("k", "l RIGHT JOIN r USING (k)"), &told());
        assert_eq!(out.to_string(), query("r.k", "l RIGHT JOIN r USING(k)"));
        assert_eq!(wrote.relations.len(), 2, "the innermost join's tables, met once each");
    }

    /// A relation the catalog hasn't is asked for its columns only where a name can't be read without them.
    #[test]
    fn a_files_columns_are_asked_for_only_where_a_name_needs_them() {
        for (sql, lacks, want) in [
            ("SELECT * FROM l NATURAL RIGHT JOIN g(1)", "g(1) AS g", "SELECT g.k, l.* EXCLUDE (k), g.* EXCLUDE (k) FROM l RIGHT JOIN g(1) AS g USING(k)"),
            ("SELECT k FROM f AS e JOIN g(1) AS q ON true RIGHT JOIN l USING (k)", "f AS e; g(1) AS q", "SELECT l.k FROM f AS e JOIN g(1) AS q ON true RIGHT JOIN l USING(k)"),
            ("SELECT * EXCLUDE (p) FROM l RIGHT JOIN f AS e USING (k)", "f AS e", "SELECT e.k, l.* EXCLUDE (k), e.* EXCLUDE (k, p) FROM l RIGHT JOIN f AS e USING(k)"),
            ("SELECT * FROM l FULL JOIN r USING (k), f AS e", "f AS e", "SELECT COALESCE(l.k, r.k) AS k, l.* EXCLUDE (k), r.* EXCLUDE (k), e.k AS \"k_1\", e.p FROM l FULL JOIN r USING(k), f AS e"),
            ("SELECT (SELECT max(q) FROM g(1) WHERE k = q) FROM l RIGHT JOIN r USING (k)", "g(1)", "SELECT (SELECT max(q) FROM g(1) WHERE r.k = q) FROM l RIGHT JOIN r USING(k)"),
            // (ORDER BY's `k` may be one of an `e.*`'s: where it isn't, it is the join's)
            ("SELECT e.*, b FROM l RIGHT JOIN r USING (k), g(1) AS q, f AS e ORDER BY k LIMIT 2", "g(1) AS q; f AS e", "SELECT e.*, b FROM l RIGHT JOIN r USING(k), g(1) AS q, f AS e ORDER BY k LIMIT 2"),
            ("SELECT q.*, b FROM l RIGHT JOIN r USING (k), g(1) AS q ORDER BY k LIMIT 2", "g(1) AS q", "SELECT q.*, b FROM l RIGHT JOIN r USING(k), g(1) AS q ORDER BY r.k LIMIT 2"),
        ] {
            let mut told = told();
            let (_, wrote) = written(sql, &told);
            assert!(wrote.wanting, "{sql}: asks");
            let unknown: Vec<_> = wrote.relations.into_iter().filter(|(name, _)| !told.tables.contains_key(name)).map(|(_, text)| text).collect();
            assert_eq!(unknown.join("; "), lacks);
            for (text, table, of) in [("g(1)", "g", "q"), ("g(1) AS g", "g", "k q"), ("f AS e", "e", "k p"), ("g(1) AS q", "q", "q")] {
                told.asked.insert(text.to_string(), (Some(table.to_string()), cols(of)));
            }
            let (out, wrote) = written(sql, &told);
            assert_eq!(out.to_string(), want);
            assert!(!wrote.wanting, "{sql}: once");
        }
    }

    /// A key a side hasn't, or has twice, is refused as Postgres 16 refuses it: the first of the list, the left side first.
    #[test]
    fn a_key_a_side_lacks_is_refused_in_postgress_words() {
        for (from, want) in [
            ("l JOIN r USING (nope)", "42703: column \"nope\" specified in USING clause does not exist in left table"),
            ("l LEFT JOIN r USING (k, a)", "42703: column \"a\" specified in USING clause does not exist in right table"),
            ("l JOIN r USING (k, k)", "42701: column name \"k\" appears more than once in USING clause"),
            ("l CROSS JOIN c JOIN r USING (k)", "42702: common column name \"k\" appears more than once in left table"),
            ("r NATURAL JOIN (l CROSS JOIN c)", "42702: common column name \"k\" appears more than once in right table"),
            // (not where a side may have it: a relation whose columns aren't known, a table's system column)
            ("l JOIN f USING (nope)", "42703: column \"nope\" specified in USING clause does not exist in left table"),
            ("l JOIN f USING (x)", ""),
            ("l JOIN r USING (_row_id)", ""),
        ] {
            let refused = written(&format!("SELECT 1 FROM {from}"), &told()).1.refused;
            assert_eq!(refused.map(|e| format!("{}: {e}", crate::codes::of(&e))).unwrap_or_default(), want, "{from}");
        }
    }
}
