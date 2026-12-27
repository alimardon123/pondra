//! The headings of an answer's columns: an item of a door's SELECT list that is no column and has no AS is headed by its own
//! text, as it was written (`1 + 1`, `sum(amount)`, `s[1]`), as DuckDB heads it. DataFusion heads it by its plan
//! (`Int64(1) + Int64(1)`, `sum(t.amount)`), which no one wrote. Only an answer's names change, where a door's query ends
//! (`App::run_query`): what is planned, kept or matched is as it was. The Postgres door names them as Postgres does
//! (`pg_names`). Three are named the same way, each by an AS that the front puts into the statement (`tree_pass`): the columns of a
//! table or a view made of a query; those of a subquery in a FROM and of a WITH's, which the query around it may name (`SELECT count
//! FROM (SELECT count(*) FROM t) q`, Postgres's); and one that its own query's ORDER BY, GROUP BY or DISTINCT ON calls by its
//! function (`SELECT a, count(*) FROM t GROUP BY a ORDER BY count`, Postgres's at every door).

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_plan::{expressions::Column, projection::ProjectionExec, ExecutionPlan, PhysicalExpr};
use datafusion::sql::sqlparser::ast::{AccessExpr, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, OrderByKind, Query, SelectItem, SetExpr, SetQuantifier, Statement, TableFactor, Visitor, VisitorMut};

use crate::text::ident;

/// How an item of a SELECT list is headed.
#[derive(Debug, Clone, PartialEq)]
enum Heading {
    /// As the plan names it: an item with an AS.
    Plan,
    /// As the plan names this column (`a`, or `a_1` for the second `a`), and a field of one by its own name.
    Column(String),
    /// By its own text.
    Text(String),
    /// An `unnest`: a list's by its own text, a struct's as the plan names its fields.
    Unnest(String),
    /// Any number of columns (`*`, `COLUMNS(…)`), as the plan names them.
    Spread,
}

/// The headings of a query's columns, item by item.
#[derive(Debug, PartialEq)]
pub struct Headings(Vec<Heading>);

impl Headings {
    /// Those of a script's one statement, a query. None: its plan's names are its headings.
    pub fn of(stmts: &[Statement]) -> Option<Arc<Headings>> {
        let [Statement::Query(q)] = stmts else { return None };
        let items: Vec<Heading> = list(q)?.iter().map(heading).collect();
        let other = |h: &Heading| matches!(h, Heading::Column(_) | Heading::Text(_) | Heading::Unnest(_));
        items.iter().any(other).then(|| Arc::new(Headings(items)))
    }

    /// What tells two queries of one text by their headings: a front may write two spellings alike (`nvl(a, b)`, `ifnull(a, b)`).
    pub fn key(&self) -> String {
        let texts = self.0.iter().filter_map(|h| match h {
            Heading::Column(name) | Heading::Text(name) | Heading::Unnest(name) => Some(name.as_str()),
            Heading::Plan | Heading::Spread => None,
        });
        format!("{:?}", texts.collect::<Vec<_>>())
    }

    /// `schema` under these headings, no two alike (`1`, `1_1`: a JSON row is keyed by them). None: they are its own names, or
    /// the items don't fit its columns.
    fn schema(&self, schema: &Schema) -> Option<SchemaRef> {
        let widths: Vec<Width> = self.0.iter().map(|h| match h {
            Heading::Spread => Width::Any,
            Heading::Unnest(_) => Width::Unnest,
            Heading::Plan | Heading::Column(_) | Heading::Text(_) => Width::One,
        }).collect();
        let places = places(schema, &widths)?;
        let wanted: Vec<Option<&str>> = schema.fields().iter().zip(places).map(|(f, place)| match place.map(|i| &self.0[i]) {
            // (a field, which the plan names by its whole path, `t.s[f]`, `(s).F`, and a JSON value's by its function)
            Some(Heading::Column(name)) => {
                let (path, last) = (f.name().to_lowercase(), name.to_lowercase());
                let field = path.ends_with(&format!("[{last}]")) || path.ends_with(&format!(".{last}")) || path.starts_with("json_object_field(");
                field.then_some(name.as_str())
            }
            Some(Heading::Text(text) | Heading::Unnest(text)) => Some(text.as_str()),
            Some(Heading::Plan | Heading::Spread) => None,
            // (a struct's, unnested by `recursive := true`: `pondra_unnest_deep(t.s).f`)
            None => f.name().strip_prefix("pondra_unnest_deep(").and_then(|n| n.rsplit_once(").")).map(|(_, field)| field),
        }).collect();
        let mut taken: HashSet<String> = schema.fields().iter().zip(&wanted).filter(|(_, w)| w.is_none()).map(|(f, _)| f.name().clone()).collect();
        let fields: Vec<Arc<Field>> = schema.fields().iter().zip(wanted).map(|(f, wanted)| {
            let Some(name) = wanted else { return f.clone() };
            let name = free(name, &taken);
            taken.insert(name.clone());
            Arc::new(f.as_ref().clone().with_name(name))
        }).collect();
        let same = fields.iter().zip(schema.fields()).all(|(new, old)| new.name() == old.name());
        (!same).then(|| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
    }

    /// An answer's schema under these headings.
    pub fn of_schema(&self, schema: SchemaRef) -> SchemaRef { self.schema(&schema).unwrap_or(schema) }

    /// An answer's batches under these headings.
    pub fn on(&self, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
        let Some(schema) = batches.first().and_then(|b| self.schema(b.schema_ref())) else { return batches };
        batches.into_iter().map(|b| {
            let rows = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            RecordBatch::try_new_with_options(schema.clone(), b.columns().to_vec(), &rows).unwrap_or(b)
        }).collect()
    }

    /// `plan` with its columns under these headings, for an answer that goes to its door as the plan makes it.
    pub fn over(&self, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let from = plan.schema();
        let Some(to) = self.schema(&from) else { return plan };
        let columns = from.fields().iter().zip(to.fields()).enumerate();
        let columns = columns.map(|(i, (f, t))| (Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>, t.name().clone()));
        ProjectionExec::try_new(columns, plan.clone()).map_or(plan, |p| Arc::new(p))
    }
}

/// How many columns an item of a SELECT list is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Width {
    One,
    /// Any number: a `*`, `COLUMNS(…)`.
    Any,
    /// A list's `unnest`, one column, or a struct's, one for each field: the plan's names tell which.
    Unnest,
}

/// Which item of a list (`items`: how many columns each is) each of an answer's columns is, None for one that is of a spread.
/// None when the places can't be known (`placed`).
pub fn places(columns: &Schema, items: &[Width]) -> Option<Vec<Option<usize>>> {
    let n = columns.fields().len();
    // (the plan names a list's `unnest` by its call, `UNNEST(t.l)`, as these headings do, `(unnest(l))`: the Postgres port places an
    // answer that has them already. A struct's has the names of the struct's fields)
    let called = |f: &Field| f.name().trim_start_matches(['(', '"']).split_at_checked(6).is_some_and(|(n, rest)| n.eq_ignore_ascii_case("unnest") && rest.starts_with(['(', '"']));
    let lists = |p: &Vec<Option<usize>>| p.iter().zip(columns.fields()).all(|(place, f)| place.is_none_or(|i| items[i] != Width::Unnest || called(f)));
    let spreads = |of: &dyn Fn(Width) -> bool| items.iter().map(|w| of(*w)).collect::<Vec<bool>>();
    placed(n, &spreads(&|w| w == Width::Any)).filter(lists).or_else(|| placed(n, &spreads(&|w| w != Width::One)))
}

/// `places` where an item is a spread or one column: an item that is no spread is one column, and the spreads cover what those
/// leave. None for a count that doesn't fit, or two runs of spreads with another item between them.
fn placed(columns: usize, spreads: &[bool]) -> Option<Vec<Option<usize>>> {
    // (a run of spreads starts at a spread that is first or follows another item)
    let runs = spreads.windows(2).filter(|w| matches!(w, [false, true])).count() + usize::from(spreads.first() == Some(&true));
    let width = columns.checked_sub(spreads.iter().filter(|s| !**s).count())?;
    if runs > 1 || (runs == 0 && width != 0) {
        return None;
    }
    let mut out = Vec::with_capacity(columns);
    for (i, spread) in spreads.iter().enumerate() {
        match spread {
            false => out.push(Some(i)),
            true if i == 0 || !spreads[i - 1] => out.extend(std::iter::repeat_n(None, width)),
            true => {}
        }
    }
    Some(out)
}

/// The headings of a statement by its text: its parse's, which its statement keeps for its plan. None too for a text whose parse
/// isn't kept: it is not parsed once more for this.
pub fn written(sql: &str) -> Option<Arc<Headings>> {
    if !crate::parsed::keeps(sql) {
        return None;
    }
    Headings::of(crate::parsed::shared(sql).as_ref().as_ref().ok()?)
}

/// The SELECT list that names a query's columns: a UNION's first; none BY NAME, which puts its sides together by theirs, and
/// none before a pipe (`|> SELECT …`), whose columns may be others.
fn list(q: &Query) -> Option<&[SelectItem]> {
    fn of(body: &SetExpr) -> Option<&[SelectItem]> {
        match body {
            SetExpr::Select(s) => Some(&s.projection),
            SetExpr::Query(q) => list(q),
            SetExpr::SetOperation { set_quantifier: SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName, .. } => None,
            SetExpr::SetOperation { left, .. } => of(left),
            _ => None,
        }
    }
    if q.pipe_operators.is_empty() { of(&q.body) } else { None }
}

/// `list`'s, to change.
fn list_mut(q: &mut Query) -> Option<&mut Vec<SelectItem>> {
    fn of(body: &mut SetExpr) -> Option<&mut Vec<SelectItem>> {
        match body {
            SetExpr::Select(s) => Some(&mut s.projection),
            SetExpr::Query(q) => of(&mut q.body),
            SetExpr::SetOperation { left, .. } => of(left),
            _ => None,
        }
    }
    list(q)?; // (none: as `list` says)
    of(&mut q.body)
}

/// The look of `tree_pass`: a CREATE with a SELECT in it, a query in parentheses, or a key that is a function's name.
pub(crate) fn pass() -> crate::passes::Pass {
    let words = vec!["select", "^with", "^from", "by", "distinct"];
    crate::passes::Pass { name: "headings.made", order: 3, words, marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

fn wanted(sql: &str) -> bool {
    // (after `EXISTS`, `IN` or `=` a query is no table; a comment may stand between any two words)
    static WITHIN: crate::text::Look = crate::text::Look::new(&["("], || regex::Regex::new(r"(?i)(?:,|\b(\w+))\s*\((?:\s*\()*\s*(?:select|with|from)\b").expect("a regex"));
    const NO_TABLE: [&str; 22] = [
        "exists", "in", "any", "some", "all", "array", "select", "distinct", "and", "or", "not", "then", "else", "when", "on", "where", "having", "union", "except", "intersect", "between", "like",
    ];
    let made = || crate::text::first_word(sql).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("create")) && crate::text::contains_any_ci(sql, &["select"]);
    let within = || WITHIN.captures_iter(sql).any(|c| !c.get(1).is_some_and(|w| NO_TABLE.iter().any(|o| w.as_str().eq_ignore_ascii_case(o))));
    let commented = || (sql.contains("--") || sql.contains("/*")) && crate::text::has_word_ci(sql, &["select"]);
    commented() || made() || within() || keyed(sql)
}

/// Is a key of an ORDER BY, a GROUP BY or a DISTINCT ON in `sql` a name that is called somewhere in it (`ORDER BY count`)?
fn keyed(sql: &str) -> bool {
    static KEYS: crate::text::Look = crate::text::Look::new(&["by", "distinct"], || regex::Regex::new(r"(?i)\b(?:(?:order|group)\s+by|distinct\s+on)\b").expect("a regex"));
    static NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| crate::text::look(r#"^[\s(]*(?:"([^"]+)"|([\w$]+))\s*([(.]?)"#));
    let mut lower = None;
    let mut called = |name: &str| {
        let lower: &String = lower.get_or_insert_with(|| sql.to_ascii_lowercase());
        let name = name.to_ascii_lowercase();
        lower.match_indices(&name).any(|(at, _)| lower[at + name.len()..].trim_start_matches('"').trim_start().starts_with('('))
    };
    KEYS.captures_iter(sql).any(|c| {
        let mut rest = &sql[c.get(0).map_or(0, |m| m.end())..];
        loop {
            if let Some(name) = NAME.captures(rest) {
                if name[3].is_empty() && called(name.get(1).or(name.get(2)).map_or("", |m| m.as_str())) {
                    return true;
                }
            }
            // (on to the next key: past the next comma that no parenthesis opened since holds)
            let mut deep = 0i32;
            let Some(comma) = rest.bytes().position(|b| {
                deep += i32::from(b == b'(') - i32::from(b == b')');
                b == b',' && deep <= 0
            }) else { return false };
            rest = &rest[comma + 1..];
        }
    })
}

/// The front's tree pass of this module (`front::Trees`), before any that writes an item otherwise. (A stored view's query was named
/// as it was made: an earlier build's has the plan's names, which its own text and its readers may say.)
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "headings.made", order: 1, looks: &["headings.made"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    if front.is_stored() {
        return Box::pin(std::future::ready(Ok(false)));
    }
    let inner = stmts.iter_mut().fold(false, |changed, stmt| within(stmt) || changed);
    Box::pin(std::future::ready(Ok(made(stmts) || inner)))
}

/// The columns of each table and view that `stmts` make of a query named (`named`). Whether any was.
pub(crate) fn made(stmts: &mut [Statement]) -> bool {
    stmts.iter_mut().fold(false, |changed, stmt| items_made(stmt).is_some_and(|items| named(items, false)) || changed)
}

/// The columns named that a query of `stmt` may call by a name: those of its subqueries in a FROM and of its WITHs, and those that a
/// key of theirs calls by their function. Whether any was.
pub(crate) fn within(stmt: &mut Statement) -> bool {
    struct Tables(HashSet<String>);
    impl Visitor for Tables {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
            self.0.extend(crate::lateral::names(t));
            ControlFlow::Continue(())
        }
    }
    let mut tables = Tables(HashSet::new());
    let _ = crate::walk::visit(&*stmt, &mut tables);
    struct Queries(Keys, bool);
    impl VisitorMut for Queries {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            self.1 |= keys_named(q, self.0);
            ControlFlow::Continue(())
        }
    }
    let mut queries = Queries(Keys::Group, false);
    each_within(stmt, &mut |list| queries.1 |= fields_named(list, &tables.0));
    let _ = crate::walk::visit_mut(stmt, &mut queries);
    each_within(stmt, &mut |list| queries.1 |= named(list, true));
    queries.0 = Keys::Order;
    let _ = crate::walk::visit_mut(stmt, &mut queries);
    queries.1
}

/// Does `f` with the SELECT list of each subquery of `node` in a FROM, and of each WITH's, that has no list of names of its own.
fn each_within<N: datafusion::sql::sqlparser::ast::VisitMut>(node: &mut N, f: &mut dyn FnMut(&mut Vec<SelectItem>)) {
    struct Within<'f>(&'f mut dyn FnMut(&mut Vec<SelectItem>));
    impl VisitorMut for Within<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            for cte in q.with.iter_mut().flat_map(|w| &mut w.cte_tables).filter(|c| c.alias.columns.is_empty()) {
                list_mut(&mut cte.query).into_iter().for_each(&mut *self.0);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Derived { subquery, alias, .. } = t {
                if alias.as_ref().is_none_or(|a| a.columns.is_empty()) {
                    list_mut(subquery).into_iter().for_each(&mut *self.0);
                }
            }
            ControlFlow::Continue(())
        }
    }
    let _ = crate::walk::visit_mut(node, &mut Within(f));
}

/// Which keys `keys_named` reads.
#[derive(Clone, Copy, PartialEq)]
enum Keys {
    /// A GROUP BY's, whose name is a column of the FROM first: the item has the function's name, and the key stays as it is.
    Group,
    /// An ORDER BY's and a DISTINCT ON's, whose name is an item of the list first: the key may take the name the item has.
    Order,
}

/// Names each item of `q`'s list that a key of it calls by its function, where no other item has the name: `count(*)` of `ORDER BY
/// count`.
fn keys_named(q: &mut Query, of: Keys) -> bool {
    fn key(e: &Expr) -> Option<String> { if let Expr::Identifier(i) = e { Some(ident(i)) } else { None } }
    let keys: Vec<String> = match (of, &*q.body) {
        (Keys::Group, SetExpr::Select(s)) => match &s.group_by {
            GroupByExpr::Expressions(by, _) => by.iter().filter_map(key).collect(),
            _ => vec![],
        },
        (Keys::Group, _) => vec![],
        (Keys::Order, body) => {
            let by = match q.order_by.as_ref().map(|o| &o.kind) {
                Some(OrderByKind::Expressions(keys)) => keys.as_slice(),
                _ => &[],
            };
            let on = match body {
                SetExpr::Select(s) => match &s.distinct {
                    Some(Distinct::On(on)) => on.as_slice(),
                    _ => &[],
                },
                _ => &[],
            };
            by.iter().map(|k| &k.expr).chain(on).filter_map(key).collect()
        }
    };
    if keys.is_empty() {
        return false;
    }
    let Some(items) = list_mut(q) else { return false };
    let names: Vec<Option<String>> = items.iter().map(|item| match (item, heading(item)) {
        (SelectItem::ExprWithAlias { expr, alias }, _) => as_text(expr, alias).or_else(|| Some(ident(alias))),
        (_, Heading::Column(name)) => Some(name),
        (SelectItem::UnnamedExpr(e), Heading::Text(_)) => function(e),
        _ => None,
    }).collect();
    if items.iter().any(|i| matches!(heading(i), Heading::Spread)) {
        return false; // (its columns may have the name too)
    }
    let mut changed = false;
    let mut called: Vec<(String, Ident)> = vec![]; // (a key, and the name its item has already: `within`'s)
    for (item, name) in items.iter_mut().zip(&names) {
        let Some(n) = name.as_ref().filter(|n| keys.contains(n) && names.iter().filter(|other| other.as_ref() == Some(*n)).count() == 1) else { continue };
        match &*item {
            SelectItem::UnnamedExpr(e) if column(e).is_none() => {
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', n) };
                changed = true;
            }
            SelectItem::ExprWithAlias { alias, .. } if ident(alias) != *n => called.push((n.clone(), alias.clone())),
            _ => {}
        }
    }
    if called.is_empty() || of == Keys::Group {
        return changed;
    }
    let to = |e: &mut Expr| if let Some((_, name)) = key(e).and_then(|k| called.iter().find(|(n, _)| *n == k)) { *e = Expr::Identifier(name.clone()) };
    if let Some(OrderByKind::Expressions(keys)) = q.order_by.as_mut().map(|o| &mut o.kind) {
        keys.iter_mut().for_each(|k| to(&mut k.expr));
    }
    if let SetExpr::Select(s) = &mut *q.body {
        if let Some(Distinct::On(on)) = &mut s.distinct {
            on.iter_mut().for_each(to);
        }
    }
    true
}

/// The function that an item is called by though it is named: by its own text, as `within` names it (`upper(name) AS "upper(name)"`),
/// in the letters it was written with (`folded`).
fn as_text(e: &Expr, alias: &Ident) -> Option<String> {
    match heading(&SelectItem::UnnamedExpr(e.clone())) {
        Heading::Text(text) if text.eq_ignore_ascii_case(&alias.value) => function(e),
        _ => None,
    }
}

/// The name of the function that `e` is a call of, which is what Postgres calls a column with no name. (Of those written with
/// parentheses: `keyed` looks for one.)
fn function(e: &Expr) -> Option<String> {
    match e {
        Expr::Nested(e) | Expr::Cast { expr: e, .. } => function(e),
        Expr::Function(f) => f.name.0.last().and_then(|p| p.as_ident()).map(ident),
        Expr::Extract { .. } => Some("extract".into()),
        Expr::Ceil { .. } => Some("ceil".into()),
        Expr::Floor { .. } => Some("floor".into()),
        Expr::Position { .. } => Some("position".into()),
        Expr::Substring { shorthand, .. } => Some(if *shorthand { "substr" } else { "substring" }.into()),
        _ => None,
    }
}

/// The SELECT list that names the columns of a table or a view that `stmt` makes of a query with no list of its own.
fn items_made(stmt: &mut Statement) -> Option<&mut Vec<SelectItem>> {
    let query = match stmt {
        Statement::CreateTable(c) if c.columns.is_empty() => c.query.as_deref_mut(),
        Statement::CreateView(v) if v.columns.is_empty() => Some(&mut *v.query),
        _ => None,
    };
    query.and_then(list_mut)
}

/// The names `made` gave the columns of `stmt`, given to those of `again`, the same statement read with its names in lower case.
pub(crate) fn kept(stmt: &mut Statement, again: &mut Statement) {
    for (was, now) in items_made(stmt).into_iter().flatten().zip(items_made(again).into_iter().flatten()) {
        if let (SelectItem::ExprWithAlias { alias, .. }, SelectItem::UnnamedExpr(expr)) = (was, &*now) {
            *now = SelectItem::ExprWithAlias { expr: expr.clone(), alias: alias.clone() };
        }
    }
    let mut given = vec![];
    each_within(stmt, &mut |list| given.push(list.clone()));
    let mut given = given.into_iter();
    each_within(again, &mut |list| {
        for (was, now) in given.next().into_iter().flatten().zip(list) {
            if let (SelectItem::ExprWithAlias { alias, .. }, SelectItem::UnnamedExpr(expr)) = (was, &*now) {
                *now = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
            }
        }
    });
}

/// Does the door that makes a view of `query` name a column of it (`name_of`): made again at another, it may have another name.
#[cfg(feature = "lake")]
pub(crate) fn by_door(query: &Query) -> bool {
    let named = |items: &[SelectItem]| items.iter().any(|i| matches!(heading(i), Heading::Text(_)));
    let mut any = list(query).is_some_and(named);
    if crate::pg_catalog::speaks() && !any {
        each_within(&mut query.clone(), &mut |list| any |= named(list));
    }
    crate::pg_catalog::speaks() && any
}

/// What the item `e` of a list is called where nothing names it: a column's name, else its text, or what a Postgres client expects of it.
pub(crate) fn name(e: &Expr) -> String { column(e).unwrap_or_else(|| name_of(e, crate::text::print(e))) }

/// The name of an expression `e` whose text is `text`: that, or what a Postgres client expects of it (`sum`, `?column?`).
fn name_of(e: &Expr, text: String) -> String {
    #[cfg(feature = "lake")]
    if crate::pg_catalog::speaks() {
        return Some(crate::pg_names::colname(e)).filter(|name| !name.is_empty()).unwrap_or(text); // (none: one only its table tells)
    }
    let _ = e;
    text
}

/// `sql`, a query's text, with its columns named as a table's made of it would be: what DESCRIBE and SUMMARIZE name them.
/// `sql` as it is where nothing is named, or it is no plain query.
pub(crate) fn spelled(sql: &str) -> String {
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return sql.to_string() };
    let query = match stmts.as_mut_slice() {
        [Statement::Query(q)] => list_mut(q).is_some_and(|items| named(items, false)),
        _ => false,
    };
    if query { crate::text::print(&stmts[0]) } else { sql.to_string() }
}

/// Are two views' queries one, but for the names `named` gave their columns: a door's own, or none by an earlier build?
#[cfg(feature = "lake")]
pub(crate) fn same(old: &str, new: &str) -> bool { old == new || unnamed(old).is_some_and(|old| unnamed(new) == Some(old)) }

/// `sql`, a query's text, its names read in lower case (`text::folded`), without those that `named` gives its columns, at
/// whichever door it did. None: no plain query.
#[cfg(feature = "lake")]
fn unnamed(sql: &str) -> Option<String> {
    let mut stmts = crate::parsed::generic(crate::text::folded(sql).as_deref().unwrap_or(sql)).ok()?;
    let [Statement::Query(q)] = stmts.as_mut_slice() else { return None };
    let bare = |items: &mut Vec<SelectItem>| for item in items {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            let numbered = |k: &str| k.is_empty() || k.strip_prefix('_').is_some_and(|k| k.bytes().all(|b| b.is_ascii_digit()));
            let given = |name: String| alias.quote_style == Some('"') && alias.value.get(..name.len()).is_some_and(|k| k.eq_ignore_ascii_case(&name)) && numbered(&alias.value[name.len()..]);
            if given(crate::text::print(expr)) || given(crate::pg_names::colname(expr)) {
                *item = SelectItem::UnnamedExpr(expr.clone());
            }
        }
    };
    bare(list_mut(q)?);
    each_within(&mut **q, &mut |items| bare(items));
    Some(crate::text::print(&stmts[0]))
}

/// Gives each field of a STRUCT in a list its own name, where no other item has it: `s.a`, `items[1].price`, `(s).a`, which the plan
/// names by its whole path (`t.s[a]`). Two names may be a table's column: a field where no table of the statement (`tables`) has the first.
fn fields_named(items: &mut [SelectItem], tables: &HashSet<String>) -> bool {
    let names: Vec<(Heading, Option<String>)> = items.iter().map(|item| match (heading(item), item) {
        (h, SelectItem::ExprWithAlias { alias, .. }) => (h, Some(ident(alias))),
        (Heading::Column(name), _) => (Heading::Column(name.clone()), Some(name)),
        (h, _) => (h, None),
    }).collect();
    if names.iter().any(|(h, _)| matches!(h, Heading::Spread | Heading::Unnest(_))) {
        return false; // (its columns may have the name too)
    }
    let mut changed = false;
    for (item, (h, name)) in items.iter_mut().zip(&names) {
        let (SelectItem::UnnamedExpr(e), Heading::Column(_), Some(name)) = (&*item, h, name) else { continue };
        let field = match crate::sort_names::bare_key(e) {
            Expr::CompoundFieldAccess { .. } => true,
            Expr::CompoundIdentifier(path) => path.len() == 2 && !tables.contains(&ident(&path[0])),
            _ => false,
        };
        if field && names.iter().filter(|(_, other)| other.as_ref() == Some(name)).count() == 1 {
            *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', name) };
            changed = true;
        }
    }
    changed
}

/// Gives each item its heading with an AS, where the plan would name it otherwise: an expression by its text, no two alike.
/// `within`: a subquery's, whose items of one name are each its text, as a query that says the name means neither.
fn named(items: &mut [SelectItem], within: bool) -> bool {
    let headings: Vec<Heading> = items.iter().map(heading).collect();
    let mut taken: HashSet<String> = items.iter().zip(&headings).filter_map(|(item, h)| match (item, h) {
        (SelectItem::ExprWithAlias { alias, .. }, _) => Some(ident(alias)),
        (_, Heading::Column(name)) => Some(name.clone()),
        _ => None,
    }).collect();
    let mut changed = false;
    let names: Vec<Option<String>> = items.iter().zip(&headings).map(|(item, h)| match (item, h) {
        (SelectItem::UnnamedExpr(e), Heading::Text(text)) if !(within && kept_name(e)) => Some(name_of(e, text.clone())),
        _ => None,
    }).collect();
    for ((item, heading), name) in items.iter_mut().zip(headings).zip(&names) {
        let (SelectItem::UnnamedExpr(e), Heading::Text(text), Some(name)) = (&*item, heading, name) else { continue };
        let two = within && (taken.contains(name) || names.iter().flatten().filter(|n| *n == name).count() > 1);
        let name = free(if two { &text } else { name }, &taken);
        taken.insert(name.clone());
        if name == "count(*)" {
            continue; // (the plan's own name for it)
        }
        *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', name) };
        changed = true;
    }
    changed
}

/// Whether the planner names `e` as Postgres does, so that a query about it may say the name at every door: a subquery by its column,
/// `generate_series(1, 3)` by its function.
fn kept_name(e: &Expr) -> bool {
    crate::sort_names::named_within(e).is_some() || matches!(crate::sort_names::bare_key(e), Expr::Function(f) if called(f, "generate_series"))
}

/// Is `e` an `unnest`: of a struct, more columns than one.
pub(crate) fn unnests(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) => unnests(e),
        Expr::Function(f) => called(f, "unnest"),
        _ => false,
    }
}

/// `name`, or the first of `name_1`, `name_2`… that is not `taken`.
fn free(name: &str, taken: &HashSet<String>) -> String {
    std::iter::once(name.to_string()).chain((1..).map(|k| format!("{name}_{k}"))).find(|n| !taken.contains(n)).expect("a free name")
}

fn heading(item: &SelectItem) -> Heading {
    match item {
        SelectItem::ExprWithAlias { .. } => Heading::Plan,
        SelectItem::UnnamedExpr(e) if of_columns(e) => Heading::Spread,
        SelectItem::UnnamedExpr(e) if unnests(e) => Heading::Unnest(crate::text::print(e)),
        SelectItem::UnnamedExpr(e) => column(e).map_or_else(|| Heading::Text(crate::text::print(e)), Heading::Column),
        _ => Heading::Spread,
    }
}

/// The function that a front's text writes for another language's generator (Spark's `explode`, `sparksql/generate.rs`), which a
/// later pass writes as its columns, each with its name (`col`; `pos`, `col`).
pub(crate) const GENERATOR: &str = "spark_generator";

/// Is `e` a generator, or DuckDB's `COLUMNS(…)`, or an expression over one: as many columns as it finds.
pub(crate) fn of_columns(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |e| match e {
        Expr::Function(f) if called(f, "columns") || called(f, GENERATOR) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

pub(crate) fn called(f: &datafusion::sql::sqlparser::ast::Function, name: &str) -> bool { f.name.0.len() == 1 && f.name.0[0].as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case(name)) }

/// The name of the column that `e` is, or of the field of one, or of the measure (`MEASURE(revenue)`); a cast of it has its name.
fn column(e: &Expr) -> Option<String> {
    if let Some(name) = crate::text::column_of(e) {
        return Some(ident(name));
    }
    match e {
        Expr::CompoundFieldAccess { access_chain, .. } => match access_chain.last() {
            Some(AccessExpr::Dot(Expr::Identifier(i))) => Some(ident(i)),
            _ => None,
        },
        Expr::Nested(e) | Expr::Cast { expr: e, .. } => column(e),
        Expr::Function(f) if called(f, "measure") => match &f.args {
            FunctionArguments::List(l) => match l.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => column(e),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    /// Each statement, the plan's names for it, and its headings.
    #[test]
    fn an_item_is_headed_as_it_was_written() {
        let cases: &[(&str, &[&str], &[&str])] = &[
            ("SELECT 1 + 1", &["Int64(1) + Int64(1)"], &["1 + 1"]),
            ("SELECT 'a', upper('x')", &["Utf8(\"a\")", "upper(Utf8(\"x\"))"], &["'a'", "upper('x')"]),
            ("SELECT a, sum(b) FROM t GROUP BY a", &["a", "sum(t.b)"], &["a", "sum(b)"]),
            ("SELECT a AS x, a + 1 FROM t", &["x", "t.a + Int64(1)"], &["x", "a + 1"]),
            ("SELECT a::text, t.a, (a) FROM t", &["a", "a_1", "a_2"], &["a", "a_1", "a_2"]), // (a column's cast has its name, and the plan tells three of one name apart)
            ("SELECT st.f, (st).g, st.h.i FROM t", &["t.st[f]", "(st).g", "t.st[h][i]"], &["f", "g", "i"]),
            ("SELECT j.a, l[1].K, j.a FROM t", &["json_object_field(t.j,Utf8(\"a\"))", "l[1].K", "json_object_field(t.j,Utf8(\"a\"))_1"], &["a", "k", "a_1"]),
            ("SELECT t.user FROM t", &["user"], &["user"]), // (which the parser reads as a call of `user`)
            ("SELECT l[1], j->'k' FROM t", &["t.l[Int64(1)]", "j -> 'k'"], &["l[1]", "j -> 'k'"]),
            ("SELECT x::int, * FROM t", &["x::INT", "x"], &["x::INT", "x"]), // (named so beside a column of its name: `friendly`)
            ("SELECT 1, 1, 1", &["Int64(1)", "1", "1_1"], &["1", "1_1", "1_2"]),
            ("SELECT a + 1, * FROM t", &["t.a + Int64(1)", "a", "b"], &["a + 1", "a", "b"]),
            ("SELECT *, a + 1 FROM t", &["a", "a + 1", "t.a + Int64(1)"], &["a", "a + 1", "a + 1_1"]), // (a table's own column of that name keeps it)
            ("SELECT 1 UNION ALL SELECT 2", &["Int64(1)"], &["1"]),
            ("SELECT MEASURE(revenue) FROM v", &["revenue"], &["revenue"]),
            // (as the plan names them: sides put together by name, columns found by COLUMNS, no list, lists that don't fit)
            ("SELECT 1 UNION ALL BY NAME SELECT 2", &["Int64(1)"], &["Int64(1)"]),
            ("SELECT max(COLUMNS(*)) FROM t", &["a", "b"], &["a", "b"]),
            ("SELECT a + 1, spark_generator('explode', make_array(), l) FROM t", &["t.a + Int64(1)", "col"], &["a + 1", "col"]),
            ("VALUES (1)", &["column1"], &["column1"]),
            // (a list's unnest is a column, a struct's its fields)
            ("SELECT unnest(l), a + 1, * FROM t", &["UNNEST(t.l)", "t.a + Int64(1)", "a"], &["unnest(l)", "a + 1", "a"]),
            ("SELECT *, (unnest(l)) FROM t", &["a", "UNNEST(t.l)"], &["a", "(unnest(l))"]),
            ("SELECT unnest(s), a + 1 FROM t", &["x", "y", "t.a + Int64(1)"], &["x", "y", "a + 1"]),
            ("SELECT unnest(s), a + 1 FROM t", &["x", "t.a + Int64(1)"], &["x", "a + 1"]),
            ("SELECT unnest(s), a + 1, * FROM t", &["x", "y", "t.a + Int64(1)", "a"], &["x", "y", "t.a + Int64(1)", "a"]),
            (
                "SELECT unnest(s, recursive := true), upper(a) FROM t",
                &["pondra_unnest_deep(t.s).x", "pondra_unnest_deep(t.s).y", "upper(t.a)"],
                &["x", "y", "upper(a)"],
            ),
            ("SELECT unnest(l, recursive := true), a + 1 FROM t", &["UNNEST(pondra_unnest_deep(t.l))", "t.a + Int64(1)"], &["unnest(l, recursive := true)", "a + 1"]),
            ("SELECT *, unnest(s), a + 1 FROM t", &["a", "x", "y", "t.a + Int64(1)"], &["a", "x", "y", "a + 1"]),
            // (a pipe's columns are its own)
            ("SELECT a + 1, b FROM t |> SELECT b, 7 AS y", &["b", "y"], &["b", "y"]),
            ("(SELECT a + 1 FROM t |> SELECT 5 AS z)", &["z"], &["z"]),
            ("SELECT 1 + 1", &["one", "two"], &["one", "two"]),
            ("SELECT *, 1 + 1, * FROM t", &["a", "Int64(1) + Int64(1)", "a_1"], &["a", "Int64(1) + Int64(1)", "a_1"]),
        ];
        for (sql, plan, want) in cases {
            let schema = Arc::new(Schema::new(plan.iter().map(|n| Field::new(*n, DataType::Int64, true)).collect::<Vec<_>>()));
            let batch = RecordBatch::new_empty(schema);
            let got = match Headings::of(&crate::parsed::pondra(sql).unwrap()) {
                Some(h) => h.on(vec![batch]),
                None => vec![batch],
            };
            assert_eq!(got[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), *want, "{sql}");
        }
    }

    /// The columns a query around may call by a name are named, and one that a key calls by its function.
    #[test]
    fn a_subquerys_columns_and_a_keys_have_their_names() {
        let cases = [
            ("SELECT * FROM (SELECT max(b), a + 1, a, 2 AS c FROM t) q", "SELECT * FROM (SELECT max(b) AS \"max(b)\", a + 1 AS \"a + 1\", a, 2 AS c FROM t) q"),
            ("WITH q AS (SELECT upper('a') UNION ALL SELECT 'b') SELECT * FROM q", "WITH q AS (SELECT upper('a') AS \"upper('a')\" UNION ALL SELECT 'b') SELECT * FROM q"),
            ("SELECT * FROM t JOIN LATERAL ((SELECT 1, 1)) q ON true", "SELECT * FROM t JOIN LATERAL ((SELECT 1 AS \"1\", 1 AS \"1_1\")) q ON true"),
            ("DELETE FROM t USING (SELECT min(b) FROM u) q", "DELETE FROM t USING (SELECT min(b) AS \"min(b)\" FROM u) q"),
            // (a STRUCT's field: of a column that no table is named as, once, and beside no star)
            ("SELECT price FROM (SELECT o.id, item.price, l[1].Qty, (s).f FROM o) q", "SELECT price FROM (SELECT o.id, item.price AS \"price\", l[1].Qty AS \"qty\", (s).f AS \"f\" FROM o) q"),
            ("SELECT * FROM (SELECT o.a, s.a FROM o) q, (SELECT *, s.a FROM o) r, LATERAL (SELECT q.a) z", ""),
            // (a list of names of its own, a subquery that is no table, a star, a pipe)
            ("SELECT * FROM (SELECT max(b) FROM t) q(m), (SELECT * FROM t) r", ""),
            ("SELECT a FROM t WHERE a = (SELECT max(b) FROM t) AND EXISTS (SELECT max(b) FROM t)", ""),
            ("SELECT count(*) FROM (SELECT a, count(*) FROM t GROUP BY a) q", ""), // (the plan's own name for it)
            ("SELECT * FROM (SELECT generate_series(1, 2), (SELECT g.v AS m FROM g) FROM t) q", ""), // (so are these)
            // (a key that says a function)
            ("SELECT a, count(*) FROM t GROUP BY a ORDER BY a, count DESC", "SELECT a, count(*) AS \"count\" FROM t GROUP BY a ORDER BY a, count DESC"),
            ("SELECT date_trunc('day', d), sum(b) FROM t GROUP BY date_trunc", "SELECT date_trunc('day', d) AS \"date_trunc\", sum(b) FROM t GROUP BY date_trunc"),
            ("SELECT DISTINCT ON (lower) lower(a)::text, b FROM t", "SELECT DISTINCT ON (lower) lower(a)::text AS \"lower\", b FROM t"),
            ("SELECT max(a) FROM t UNION SELECT 1 ORDER BY max", "SELECT max(a) AS \"max\" FROM t UNION SELECT 1 ORDER BY max"),
            // (a GROUP BY's is a column first, so it stays, and its item has the name: an ORDER BY's is an item's)
            ("SELECT * FROM (SELECT upper(name), sum(b) FROM t GROUP BY name, upper) q", "SELECT * FROM (SELECT upper(name) AS \"upper\", sum(b) AS \"sum(b)\" FROM t GROUP BY name, upper) q"),
            ("SELECT lower(a) AS \"lower(a)\" FROM t GROUP BY lower", ""),
            ("SELECT lower(a) AS \"LOWER(A)\" FROM t ORDER BY lower", "SELECT lower(a) AS \"LOWER(A)\" FROM t ORDER BY \"LOWER(A)\""),
            // (two of the name, a column of it, a star that may have one, a key of more than the name)
            ("SELECT sum(a), sum(b) FROM t ORDER BY sum", ""),
            ("SELECT length(a), length FROM t ORDER BY length", ""),
            ("SELECT *, length(a) FROM t ORDER BY length", ""),
            ("SELECT length(a) FROM t ORDER BY length + 1", ""),
        ];
        for (sql, want) in cases {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let was = crate::text::print(&stmts[0]);
            assert_eq!(within(&mut stmts[0]), !want.is_empty(), "{sql}");
            let printed = |sql: &str| crate::text::print(&crate::parsed::pondra(sql).unwrap()[0]);
            assert_eq!(crate::text::print(&stmts[0]), if want.is_empty() { was } else { printed(want) }, "{sql}");
            assert!(want.is_empty() || wanted(sql), "no look for {sql}");
        }
        for sql in ["SELECT a, sum(b) FROM t WHERE a IN (SELECT a FROM u) GROUP BY a ORDER BY a DESC, b", "SELECT a FROM t ORDER BY sum(b), a", "SELECT row_number() OVER (PARTITION BY a ORDER BY b) FROM t"] {
            assert!(!wanted(sql), "{sql}");
        }
    }

    /// A view asked again is the one there is, whichever door or build named its columns.
    #[cfg(feature = "lake")]
    #[test]
    fn two_queries_that_differ_in_made_names_alone_are_the_same() {
        assert!(same("SELECT q.a FROM (SELECT a, max(b) FROM t) AS q", "SELECT q.a FROM (SELECT a, max(b) AS \"max\" FROM t) AS q"));
        let old = "SELECT k, sum(v), 1 + 1, 1 + 1 FROM t GROUP BY k";
        let here = "SELECT k, sum(v) AS \"sum(v)\", 1 + 1 AS \"1 + 1\", 1 + 1 AS \"1 + 1_1\" FROM t GROUP BY k";
        let postgres = "SELECT k, sum(v) AS \"sum\", 1 + 1 AS \"?column?\", 1 + 1 AS \"?column?_1\" FROM t GROUP BY k";
        assert_eq!(spelled(old), here);
        for (a, b) in [(old, here), (here, old), (old, postgres), (here, postgres), (here, here)] {
            assert!(same(a, b), "{a} | {b}");
        }
        assert!(same("SELECT K, Sum(V) FROM t GROUP BY K", "SELECT k, sum(v) AS \"Sum(V)\" FROM t GROUP BY k"));
        for other in ["SELECT k, sum(v) AS total, 1 + 1, 1 + 1 FROM t GROUP BY k", "SELECT k, sum(v), 1 + 1, 1 + 2 FROM t GROUP BY k", "SELECT k, sum(v), 1 + 1, 1 + 1 FROM t WHERE v > 0 GROUP BY k"] {
            assert!(!same(here, other), "{other}");
        }
    }

    /// The columns of a table and a view made of a query, each named with an AS.
    #[test]
    fn a_made_tables_columns_are_named_as_they_were_written() {
        for (sql, want) in [
            ("CREATE TABLE m AS SELECT a, sum(b), 1+1, 1 + 1, count(*), a::text, b AS x FROM t", "CREATE TABLE m AS SELECT a, sum(b) AS \"sum(b)\", 1 + 1 AS \"1 + 1\", 1 + 1 AS \"1 + 1_1\", count(*), a::TEXT, b AS x FROM t"),
            ("CREATE VIEW m AS (SELECT a + 1 FROM t UNION ALL SELECT 2 + 2)", "CREATE VIEW m AS (SELECT a + 1 AS \"a + 1\" FROM t UNION ALL SELECT 2 + 2)"),
            ("CREATE MATERIALIZED VIEW m AS SELECT upper('a\"b')", "CREATE MATERIALIZED VIEW m AS SELECT upper('a\"b') AS \"upper('a\"\"b')\""),
            // (as they are: names of its own, a column's, a struct's fields, no query)
            ("CREATE VIEW m (x) AS SELECT a + 1 FROM t", "CREATE VIEW m (x) AS SELECT a + 1 FROM t"),
            ("CREATE TABLE m AS SELECT spark_generator('explode', make_array(), l) FROM t", "CREATE TABLE m AS SELECT spark_generator('explode', make_array(), l) FROM t"),
            ("CREATE VIEW m AS SELECT t.user FROM t", "CREATE VIEW m AS SELECT t.user FROM t"),
            ("CREATE TABLE m AS SELECT unnest(s), * FROM t", "CREATE TABLE m AS SELECT unnest(s), * FROM t"),
            ("CREATE TABLE m AS SELECT a + 1 FROM t |> SELECT 5 AS z", "CREATE TABLE m AS SELECT a + 1 FROM t |> SELECT 5 AS z"),
            ("CREATE TABLE m (a INT)", "CREATE TABLE m (a INT)"),
            ("SELECT a + 1 FROM t", "SELECT a + 1 FROM t"),
        ] {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let changed = made(&mut stmts);
            assert_eq!((crate::text::print(&stmts[0]).as_str(), changed), (want, want != crate::text::print(&crate::parsed::pondra(sql).unwrap()[0])), "{sql}");
        }
    }
}
