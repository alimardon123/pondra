//! Two tables of one name in a statement: `FROM orders JOIN staging.orders ON …`, or one of them in a subquery of the other's
//! (`FROM staging.orders WHERE NOT EXISTS (SELECT 1 FROM orders WHERE orders.id = staging.orders.id)`).
//!
//! The planner finds a column's table by the parts that its two names share, and takes the first that fits: beside an `orders`,
//! each column of `staging.orders` was the one of `orders`, with no word, a `*`'s too, and `DELETE FROM b USING s.b WHERE
//! public.b.k = s.b.k` deleted every row (12-26). So a table that a statement could take for another of fewer parts is given an
//! alias no other name is (`staging_orders`), and the names of its columns are written with it. A name is read as Postgres and DuckDB read it: of
//! the innermost query with a table it says; one that two tables of a FROM have is refused (42P09).
//!
//! A subquery with no name has the names of its own tables for the planner, and its other columns have none, so `SELECT * FROM t,
//! (SELECT max(w) AS w FROM t)` was refused. One beside another item is given the name Postgres has for it, `unnamed_subquery`.
use crate::scopes::{Col, Scopes, State};
use crate::text::{ident, PUBLIC};
use anyhow::Result;
use datafusion::sql::sqlparser::ast::*;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

/// The look of `tree_pass`.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "twins.looks", order: 41, words: vec![], marks: vec![&["."], &["from", "("], &["join", "("], &["lateral", "("], &[",", "("]], literals: false, run: crate::passes::Run::Wants(wanted) }
}

/// After the expander, which puts a view's own tables in, and before every pass that asks a column's type by its table.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "twins.apart", order: 32, looks: &["twins.looks"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    let mut changed = Ok(false);
    for s in stmts.iter_mut().filter(|s| !crate::friendly::kept_text(s)) {
        changed = changed.and_then(|c| Ok(apart(s, &facts.name)? | c));
    }
    Box::pin(std::future::ready(changed))
}

/// Whether `sql` names a column by its table's schema too (`staging.orders.id`), or a table of a schema whose own name is another's
/// too, or stands alone elsewhere, as a table's or an alias; or a subquery in a FROM may have no name.
fn wanted(sql: &str) -> bool {
    if !(sql.contains("--") || sql.contains("/*")) {
        return says(sql);
    }
    let mut bare = String::new(); // (without its comments: one may stand between any two of its words)
    crate::text::stretches(sql, |s, r| bare += if s == crate::text::Stretch::Comment { " " } else { &sql[r] });
    says(&bare)
}

fn says(sql: &str) -> bool {
    const NAME: &str = r#"(?:"[^"]*"|[\w$]+)"#;
    static LONG: crate::text::Look = crate::text::Look::new(&["."], || crate::text::look(&format!(r"{NAME}\s*\.\s*{NAME}\s*\.\s*{NAME}")));
    static PLACES: crate::text::Look = crate::text::Look::new(&["."], || {
        crate::text::look(&format!(r"(?i)(?:\b(?:from|join|using|update|into|only)\b|,)[\s(]*({NAME}\s*\.\s*({NAME}))"))
    });
    if LONG.is_match(sql) || unnamed(sql) {
        return true;
    }
    let (mut lower, mut places) = (None, BTreeMap::new());
    PLACES.captures_iter(sql).any(|c| {
        let lower: &String = lower.get_or_insert_with(|| sql.to_ascii_lowercase());
        let (place, name) = (c[1].to_ascii_lowercase(), c[2].trim_matches('"').to_ascii_lowercase());
        let alone = lower.match_indices(&name).any(|(at, _)| {
            let (before, after) = (&lower[..at], &lower[at + name.len()..]);
            let part = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
            !before.ends_with(part) && !after.starts_with(part) && !before.trim_end_matches('"').trim_end().ends_with('.') && !after.trim_start_matches('"').trim_start().starts_with('.')
        });
        alone || *places.entry(name).or_insert_with(|| place.clone()) != place
    })
}

/// Whether a subquery that may stand in a FROM is followed by no name for it.
fn unnamed(sql: &str) -> bool {
    use datafusion::sql::sqlparser::{keywords::RESERVED_FOR_TABLE_ALIAS, tokenizer::Token};
    static BEGINS: crate::text::Look = crate::text::Look::new(&["("], || regex::Regex::new(r"(?i)(?:\b(?:from|join|lateral)\b|,)[\s(]*(\()\s*(?:select|with|from|table|values)\b").expect("a regex"));
    BEGINS.captures_iter(sql).any(|c| {
        let own = &sql[c.get(1).expect("its bracket").start()..];
        let Some(end) = crate::text::closing(own) else { return true };
        let after = own[end + 1..].trim_start();
        let word = &after[..after.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(after.len())];
        !after.starts_with('"') && (word.is_empty() || matches!(Token::make_word(word, None), Token::Word(w) if RESERVED_FOR_TABLE_ALIAS.contains(&w.keyword)))
    })
}

/// A table's whole name, its schema said: `public.orders` of `orders` (`pg_temp.orders` of one of the session's own); without its
/// database where that is `here`.
pub(crate) fn whole(name: &[String], here: &str) -> Vec<String> {
    match name {
        [one] => vec![if crate::temp::holds(one) { crate::text::TEMP } else { PUBLIC }.to_string(), one.clone()],
        [db, rest @ ..] if rest.len() > 1 && db == here => rest.to_vec(),
        _ => name.to_vec(),
    }
}

/// An item of a FROM: its name as it is written (its alias, where it has one; nothing where it has no name), a table's whole name where
/// that is one, and the alias it is given here. `within`: a subquery with no name, by its place among them, and what it reads, whose
/// names the planner keeps.
#[derive(Clone)]
struct Item {
    written: Vec<String>,
    table: Option<Vec<String>>,
    to: Option<Ident>,
    within: Option<(usize, Vec<Item>)>,
}

impl Item {
    /// Whether the planner takes `said` for this item's: the parts that both have are alike.
    fn taken(&self, said: &[String]) -> bool {
        !self.written.is_empty() && !said.is_empty() && self.written.iter().rev().zip(said.iter().rev()).all(|(a, b)| a == b)
    }

    fn shown(&self) -> String { self.table.as_ref().unwrap_or(&self.written).join(".") }
}

/// The names given: the statement's text, where none of them may be, and each with what has it. The first `kept`, the one of the
/// table a statement writes, are nothing else's.
struct Given {
    text: String,
    given: Vec<(Vec<String>, String)>,
    kept: usize,
}

/// The walk of a statement: first for the tables that may be taken for one another, then with an alias for each.
struct Walk<'a> {
    here: &'a str,
    state: State<Item>,
    /// Every item met; the subqueries with no name that were, and for each that the walk is in its place and the items before it.
    items: Vec<Item>,
    unnamed: usize,
    inside: Vec<(usize, usize)>,
    /// The whole names of the tables that may be taken for another, and the subqueries with no name that need one, by their places.
    twins: BTreeSet<Vec<String>>,
    names: BTreeSet<usize>,
    /// Those whose own tables' names the query about them says, which Postgres refuses: read as they were.
    read: BTreeSet<usize>,
    writes: Option<Given>,
    refused: Option<anyhow::Error>,
    /// The table that the UPDATE or DELETE about the walk writes by an alias of its own (`written`), by its whole name.
    aliased: Option<Vec<String>>,
}

/// The table that an UPDATE, a DELETE or a MERGE writes, by its name, and whether by an alias too. The plan of its rows calls it by the
/// last part of that name alone (`change::merge_from`), as it does an UPDATE's or a DELETE's that has an alias, which is taken off
/// (`friendly::unalias`).
fn written(s: &Statement) -> Option<(Vec<String>, bool)> {
    let (table, off) = match s {
        Statement::Update(u) => (&u.table.relation, true),
        Statement::Delete(Delete { from: FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list), .. }) => (&list.first()?.relation, true),
        Statement::Merge(m) => (&m.table, false),
        _ => return None,
    };
    let TableFactor::Table { name, alias, .. } = table else { return None };
    (off || alias.is_none()).then_some((crate::star_names::parts(name)?, alias.is_some()))
}

/// Gives each table of `stmt` that may be taken for another an alias of its own. Whether any was given one.
pub(crate) fn apart(stmt: &mut Statement, here: &str) -> Result<bool> {
    let mut walk = Walk { here, state: State { ctes: vec![], scopes: vec![] }, items: vec![], unnamed: 0, inside: vec![], twins: BTreeSet::new(), names: BTreeSet::new(), read: BTreeSet::new(), writes: None, refused: None, aliased: None };
    walk.statement(stmt);
    if let Some(e) = walk.refused {
        return Err(e);
    }
    walk.names.retain(|at| !walk.read.contains(at));
    if walk.twins.is_empty() && walk.names.is_empty() {
        return Ok(false);
    }
    walk.unnamed = 0;
    walk.writes = Some(Given { text: stmt.to_string().to_lowercase(), given: vec![], kept: 0 });
    walk.statement(stmt);
    if let Some(w) = walk.writes.filter(|w| crate::txn::may_lock(&w.text)) {
        let _ = crate::walk::visit_mut(stmt, &mut Locks(&w.given));
    }
    walk.refused.map_or(Ok(true), Err)
}

/// `FOR UPDATE OF orders` names a table by its own name, which is another's too where it was given an alias: by that alias then, for
/// the first of the FROM's that it may be, as Postgres reads it.
struct Locks<'a>(&'a [(Vec<String>, String)]);

impl VisitorMut for Locks<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if q.locks.iter().any(|l| l.of.is_some()) {
            let read = crate::txn::lock_names(q);
            let own = |i: &Ident| self.0.iter().find(|(_, to)| *to == i.value).and_then(|(of, _)| of.last().cloned()).unwrap_or_else(|| ident(i));
            for of in q.locks.iter_mut().filter_map(|l| l.of.as_mut()) {
                let [part] = of.0.as_slice() else { continue };
                if let Some(table) = part.as_ident().and_then(|p| read.iter().find(|r| own(r) == ident(p))) {
                    *of = ObjectName::from(vec![table.clone()]);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

impl Walk<'_> {
    /// The table that an UPDATE, a DELETE or a MERGE writes has been walked.
    fn keep(&mut self) {
        if let Some(w) = &mut self.writes {
            w.kept = w.given.len();
        }
    }

    /// Walks a statement: what an UPDATE, a DELETE or a MERGE reads, then all that reads it.
    fn statement(&mut self, s: &mut Statement) {
        let written = written(s).map(|(name, aliased)| (whole(&name, self.here), aliased));
        let aliased = std::mem::replace(&mut self.aliased, written.clone().and_then(|(table, aliased)| aliased.then_some(table)));
        let mut shown = vec![];
        // (their FROMs are walked here, and are out of the way of the walk of the rest)
        let taken = match s {
            Statement::Update(u) => {
                shown = self.joined(&mut u.table, &[]);
                self.keep();
                match &mut u.from {
                    Some(UpdateTableFromKind::BeforeSet(list) | UpdateTableFromKind::AfterSet(list)) => self.from(list, &mut shown),
                    None => vec![],
                }
            }
            Statement::Delete(d) => {
                let (FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list)) = &mut d.from;
                *list = self.from(list, &mut shown);
                self.keep();
                d.using.as_mut().map_or(vec![], |list| self.from(list, &mut shown))
            }
            Statement::Merge(m) => {
                shown = self.factor(&mut m.table, &[]);
                self.keep();
                shown.extend(self.factor(&mut m.source, &[]));
                vec![]
            }
            Statement::Insert(i) => {
                if let Some(source) = &mut i.source {
                    self.reads(source);
                }
                // (its own table keeps its name, which only its ON CONFLICT and its RETURNING may say)
                if let TableObject::TableName(name) = &i.table {
                    let written = crate::star_names::parts(name).unwrap_or_default();
                    shown.push(match &i.table_alias {
                        Some(a) => self.item_of(vec![ident(&a.alias)], None, None),
                        None => self.item_of(written.clone(), Some(whole(&written, self.here)), None),
                    });
                }
                vec![]
            }
            _ => vec![],
        };
        let source = if let Statement::Insert(i) = s { i.source.take() } else { None };
        if let Some((table, false)) = &written {
            self.alike(&shown, table);
        }
        self.scope(shown);
        if let Statement::Update(Update { returning: Some(r), .. }) | Statement::Delete(Delete { returning: Some(r), .. }) = s {
            self.stars(r);
        }
        match s {
            // (its two tables are walked already)
            Statement::Merge(m) => {
                self.reads(&mut m.on);
                self.reads(&mut m.clauses);
                if let Some(OutputClause::Output { select_items, .. } | OutputClause::Returning { select_items, .. }) = &mut m.output {
                    self.stars(select_items);
                }
                self.reads(&mut m.output);
            }
            _ => {
                let _ = crate::walk::visit_mut(s, &mut Reads { walk: self, depth: 0, entered: true });
            }
        }
        self.state.scopes.pop();
        match s {
            Statement::Update(Update { from: Some(UpdateTableFromKind::BeforeSet(list) | UpdateTableFromKind::AfterSet(list)), .. }) | Statement::Delete(Delete { using: Some(list), .. }) => *list = taken,
            Statement::Insert(i) => i.source = source,
            _ => {}
        }
        self.aliased = aliased;
    }

    /// Those of `items` that say their schema and end in the name of `written`, the table a statement writes, are each to have an alias, or
    /// a column of theirs would be read as that table's: `DELETE FROM public.b USING s.b WHERE public.b.k = s.b.k` deleted every row.
    fn alike(&mut self, items: &[Item], written: &[String]) {
        let others = items.iter().filter(|i| i.written.len() > 1).filter_map(|i| i.table.as_ref()).filter(|t| t.last() == written.last() && *t != written);
        self.twins.extend(others.cloned());
    }

    /// Takes a FROM, walked from the left, and adds its items to those `shown` before it.
    fn from(&mut self, list: &mut Vec<TableWithJoins>, shown: &mut Vec<Item>) -> Vec<TableWithJoins> {
        let mut list = std::mem::take(list);
        for t in &mut list {
            let items = self.joined(t, shown);
            shown.extend(items);
        }
        list
    }

    /// The name that `of` is given here, on the second walk: `name`, or the first of `name_1`, `name_2`… that the statement hasn't. The
    /// same as elsewhere in it, so that an ORDER BY's expression is its DISTINCT ON's still, but where that one is in sight (`before`:
    /// the items before it).
    fn free(&mut self, name: &str, of: Vec<String>, before: &[Item]) -> Option<Ident> {
        let w = self.writes.as_mut()?;
        let seen = |n: &str| self.state.scopes.iter().flatten().chain(before).any(|i| i.to.as_ref().is_some_and(|to| to.value == n));
        let again = w.given[w.kept..].iter().find(|(t, n)| *t == of && !seen(n)).map(|(_, n)| n.clone());
        let free = again.unwrap_or_else(|| {
            let is_free = |n: &String| !w.text.contains(&n.to_lowercase()) && !w.given.iter().any(|(_, g)| g == n);
            let n = std::iter::once(name.to_string()).chain((1..).map(|k| format!("{name}_{k}"))).find(is_free).expect("a free name");
            w.given.push((of, n.clone()));
            n
        });
        Some(Ident::with_quote('"', free))
    }

    fn item_of(&mut self, written: Vec<String>, table: Option<Vec<String>>, to: Option<Ident>) -> Item {
        let item = Item { written, table, to, within: None };
        self.items.push(item.clone());
        item
    }

    /// Goes into a query whose FROM shows `shown`. On the first walk each two of its items, or of an outer query's beside them, that the
    /// planner would take for one another are kept in `twins` and `names`.
    fn scope(&mut self, shown: Vec<Item>) {
        if self.writes.is_none() {
            if let Some(table) = self.aliased.clone() {
                self.alike(&shown, &table);
            }
            for (at, one) in shown.iter().enumerate() {
                let beside = shown[..at].iter().map(|o| (o, true)).chain(self.state.scopes.iter().flatten().map(|o| (o, false)));
                for (other, here) in beside {
                    self.names.extend([(one, other), (other, one)].into_iter().filter_map(|(a, b)| {
                        let (at, within) = a.within.as_ref()?;
                        (here || within.iter().any(|w| w.taken(&b.written))).then_some(*at)
                    }));
                    if one.written.len().max(other.written.len()) < 2 || !one.taken(&other.written) {
                        continue;
                    }
                    if one.table != other.table {
                        // (the one of more parts: the other's own name is its row's too, `to_json(orders)`)
                        let longer = if one.written.len() > other.written.len() { one } else { other };
                        self.twins.extend(longer.table.clone());
                    } else if here && one.table.is_some() {
                        let words = format!("table name \"{}\" specified more than once: give one of them an alias", one.written[one.written.len() - 1]);
                        self.refused.get_or_insert_with(|| crate::codes::coded("42712", words));
                    }
                }
            }
        }
        self.state.scopes.push(shown);
    }

    /// The item `said` names: the innermost FROM's that has one. None and `refused` where that has two.
    fn item(&mut self, said: &[String]) -> Option<Item> {
        let table = whole(said, self.here);
        for from in self.state.scopes.iter().rev() {
            let mut found = from.iter().filter(|i| if let [name] = said { i.written.last() == Some(name) } else { i.table.as_ref() == Some(&table) });
            let (Some(one), other) = (found.next(), found.next()) else { continue };
            if let Some(other) = other.filter(|o| one.table != o.table && o.written.len().max(one.written.len()) > 1) {
                let words = format!("table reference \"{}\" is ambiguous: write {} or {}, or give each an alias", said.join("."), one.shown(), other.shown());
                self.refused.get_or_insert_with(|| crate::codes::coded("42P09", words));
                return None;
            }
            return Some(one.clone());
        }
        None
    }

    /// Finds the table of `parts`, a column's name or (`star`) a table's before its `.*`, and writes its alias on the second walk. Whether
    /// that was. On the first a table that the planner would take for it, though it names none, is kept in `twins`.
    fn name(&mut self, parts: &mut Vec<Ident>, star: bool) -> bool {
        let said: Vec<String> = parts.iter().map(ident).collect();
        let most = said.len().min(3).min(said.len() - usize::from(!star));
        let found = (if star { most } else { 1 }..=most).rev().find_map(|n| Some((n, self.item(&said[..n])?)));
        if self.writes.is_some() {
            let Some((n, item)) = found else { return false };
            match item.to {
                Some(to) => _ = parts.splice(..n, [to]),
                // (the names its FROM has it by, which is what a write's RETURNING knows it by)
                None if n > item.written.len() && !item.written.is_empty() => _ = parts.splice(..n, item.written.iter().map(|w| Ident::with_quote('"', w))),
                None => return false,
            }
            return true;
        }
        if let Some((n, item)) = &found {
            // (`public.b.k`, where a nearer FROM has another by the name of b)
            let nearer = self.state.scopes.iter().rev().take_while(|from| !from.iter().any(|i| i.table == item.table && i.written == item.written));
            // (or where the statement writes a `b` by an alias, which `friendly::unalias` tells from this one by its last part alone)
            let beside = !star && *n > 1 && self.aliased.as_ref().is_some_and(|t| t.last() == item.written.last());
            if beside || *n > item.written.len() && nearer.flatten().any(|i| i.taken(&said[..*n])) {
                self.twins.extend(item.table.clone());
            }
        } else {
            let taken = self.state.scopes.iter().flatten().filter(|i| !star && (2..=most).any(|n| i.taken(&said[..n])));
            self.twins.extend(taken.filter_map(|i| i.table.clone()));
            let unnamed = self.state.scopes.iter().flatten().filter_map(|i| i.within.as_ref());
            self.read.extend(unnamed.filter(|(_, w)| w.iter().any(|i| (1..=most).any(|n| i.taken(&said[..n])))).map(|(at, _)| *at));
        }
        false
    }

    fn star(&mut self, name: &mut ObjectName) {
        if let Some(mut parts) = name.0.iter().map(|p| p.as_ident().cloned()).collect::<Option<Vec<_>>>() {
            if self.name(&mut parts, true) {
                *name = ObjectName::from(parts);
            }
        }
    }

    fn stars(&mut self, items: &mut [SelectItem]) {
        for i in items {
            if let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) = i {
                self.star(name);
            }
        }
    }

    fn column(&mut self, e: &mut Expr) {
        match e {
            Expr::CompoundIdentifier(parts) => {
                self.name(parts, false);
            }
            // (`s.b.list[1]`: the names before the first bracket)
            Expr::CompoundFieldAccess { root, access_chain } => {
                let Expr::Identifier(first) = &**root else { return };
                let dots = access_chain.iter().map_while(|a| if let AccessExpr::Dot(Expr::Identifier(i)) = a { Some(i.clone()) } else { None });
                let mut parts: Vec<Ident> = std::iter::once(first.clone()).chain(dots).collect();
                let had = parts.len();
                if had > 1 && self.name(&mut parts, false) {
                    let mut parts = parts.into_iter();
                    **root = Expr::Identifier(parts.next().expect("its table"));
                    access_chain.splice(..had - 1, parts.map(|i| AccessExpr::Dot(Expr::Identifier(i))));
                }
            }
            Expr::Function(Function { args: FunctionArguments::List(l), .. }) => {
                for a in &mut l.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(name)) = a {
                        self.star(name);
                    }
                }
            }
            _ => {}
        }
    }
}

/// The names in a part of a statement, each subquery and each statement in it walked as one of its own. `entered`: the node is a
/// statement whose own tables are in sight already.
struct Reads<'w, 'a> {
    walk: &'w mut Walk<'a>,
    depth: usize,
    entered: bool,
}

impl VisitorMut for Reads<'_, '_> {
    type Break = ();
    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
        if !std::mem::take(&mut self.entered) {
            if self.depth == 0 {
                self.walk.statement(s);
            }
            self.depth += 1;
        }
        ControlFlow::Continue(())
    }
    fn post_visit_statement(&mut self, _: &mut Statement) -> ControlFlow<()> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if self.depth == 0 {
            Scopes::query(self.walk, q);
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if self.depth == 0 {
            self.walk.column(e);
        }
        ControlFlow::Continue(())
    }
}

impl crate::friendly::Names for Walk<'_> {
    fn means(&mut self, _: &Ident) -> Option<Expr> { None }
}

impl Scopes for Walk<'_> {
    type Shown = Item;
    fn state(&mut self) -> &mut State<Item> { &mut self.state }
    fn untold(&self) -> Item { Item { written: vec![], table: None, to: None, within: None } }
    fn changed(&mut self) {}
    fn sees_before(&self) -> bool { true } // (one that says no LATERAL may read what is before it too: `lateral.rs`)
    fn cte(&mut self, alias: &TableAlias, _: Option<Vec<Col>>) { self.state.ctes.push((ident(&alias.name), None)); }
    fn enter(&mut self, f: &mut TableFactor) {
        let TableFactor::Derived { alias: alias @ None, .. } = f else { return };
        self.unnamed += 1;
        match if self.names.contains(&self.unnamed) { self.free("unnamed_subquery", vec![self.unnamed.to_string()], &[]) } else { None } {
            Some(name) => *alias = Some(TableAlias { explicit: true, name, columns: vec![], at: None }),
            None => self.inside.push((self.unnamed, self.items.len())),
        }
    }
    fn derived(&mut self, alias: Option<&TableAlias>, _: Option<Vec<Col>>) -> Item {
        match alias {
            Some(a) => self.item_of(vec![ident(&a.name)], None, None),
            None => {
                let (at, before) = self.inside.pop().expect("where it began");
                Item { within: Some((at, self.items[before..].to_vec())), ..self.untold() }
            }
        }
    }
    fn nested(&mut self, alias: &TableAlias, _: Vec<Item>) -> Item { self.derived(Some(alias), None) }

    fn reads<N: VisitMut>(&mut self, node: &mut N) {
        let _ = crate::walk::visit_mut(node, &mut Reads { walk: self, depth: 0, entered: false });
    }

    /// A FROM's items, then all that reads them.
    fn select(&mut self, s: &mut Select, order: &mut [OrderByExpr]) -> Option<Vec<Col>> {
        let mut shown = vec![];
        let from = self.from(&mut s.from, &mut shown);
        self.scope(shown);
        self.stars(&mut s.projection);
        self.reads(s);
        order.iter_mut().for_each(|o| self.reads(o));
        self.state.scopes.pop();
        s.from = from;
        None
    }

    /// A join's condition reads its own two sides.
    fn join(&mut self, mut left: Vec<Item>, right: Vec<Item>, op: &mut JoinOperator) -> Vec<Item> {
        left.extend(right);
        self.state.scopes.push(left);
        self.reads(op);
        self.state.scopes.pop().expect("its sides")
    }

    fn table(&mut self, f: &mut TableFactor, before: &[Item]) -> Vec<Item> {
        if let TableFactor::Table { name, alias: alias @ None, args: None, .. } = f {
            let given = |w: &Self, name: &str| w.state.ctes.iter().any(|(cte, _)| cte == name);
            if let Some(written) = crate::star_names::parts(name).filter(|p| p.len() > 1 || !given(self, &p[0])) {
                let table = whole(&written, self.here);
                let to = if self.twins.contains(&table) { self.free(&table.join("_"), table.clone(), before) } else { None };
                if let Some(to) = &to {
                    *alias = Some(TableAlias { explicit: true, name: to.clone(), columns: vec![], at: None });
                }
                return vec![self.item_of(written, Some(table), to)];
            }
        }
        // (a function's arguments read the items before it)
        self.state.scopes.push(before.to_vec());
        self.reads(f);
        self.state.scopes.pop();
        vec![self.item_of(crate::whole_rows::item_name(f).into_iter().collect(), None, None)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each statement as the pass writes it (less its quotes), or the refusal it gives; an empty text: as it was.
    const CASES: &[(&str, &str)] = &[
        // (each column's table is the one it names)
        (
            "SELECT b.w, s.b.w FROM a JOIN s.b ON a.k = s.b.k WHERE EXISTS (SELECT 1 FROM b WHERE b.k = s.b.k) ORDER BY s.b.k",
            "SELECT s_b.w, s_b.w FROM a JOIN s.b AS s_b ON a.k = s_b.k WHERE EXISTS (SELECT 1 FROM b WHERE b.k = s_b.k) ORDER BY s_b.k",
        ),
        (
            "SELECT public.b.w, max(s.b.w) FROM b JOIN s.b ON public.b.k = s.b.k GROUP BY public.b.w HAVING max(s.b.w) > 1 ORDER BY max(s.b.w), public.b.w",
            "SELECT b.w, max(s_b.w) FROM b JOIN s.b AS s_b ON b.k = s_b.k GROUP BY b.w HAVING max(s_b.w) > 1 ORDER BY max(s_b.w), b.w",
        ),
        ("SELECT s.b.*, public.b.*, count(s.b.*) FROM b, s.b WHERE s.b.l[1] = 1", "SELECT s_b.*, b.*, count(s_b.*) FROM b, s.b AS s_b WHERE s_b.l[1] = 1"),
        ("DELETE FROM b USING s.b WHERE public.b.k = s.b.k RETURNING s.b.*", "DELETE FROM b USING s.b AS s_b WHERE b.k = s_b.k RETURNING s_b.*"),
        ("SELECT * FROM b, s.b", "SELECT * FROM b, s.b AS s_b"),
        // (a lock is the first's of the name it says)
        ("SELECT * FROM s.b, b FOR UPDATE OF b SKIP LOCKED", "SELECT * FROM s.b AS s_b, b FOR UPDATE OF s_b SKIP LOCKED"),
        ("SELECT * FROM b, s.b FOR UPDATE OF b", "SELECT * FROM b, s.b AS s_b FOR UPDATE OF b"),
        (
            "WITH n AS (SELECT a.k FROM a, (s.b JOIN b ON true) FOR UPDATE OF a FOR SHARE OF b) SELECT * FROM n",
            "WITH n AS (SELECT a.k FROM a, (s.b AS s_b JOIN b ON true) FOR UPDATE OF a FOR SHARE OF s_b) SELECT * FROM n",
        ),
        // (a write's table is known by the last part of its name, and so is told from another of as many parts)
        ("DELETE FROM public.b USING s.b WHERE public.b.k = s.b.k", "DELETE FROM public.b USING s.b AS s_b WHERE public.b.k = s_b.k"),
        ("DELETE FROM pondra.r.b USING pondra.s.b WHERE pondra.r.b.k = pondra.s.b.k", "DELETE FROM pondra.r.b USING pondra.s.b AS s_b WHERE pondra.r.b.k = s_b.k"),
        ("DELETE FROM r.b USING s.b, public.b WHERE r.b.k = s.b.k AND public.b.k = s.b.k", "DELETE FROM r.b USING s.b AS s_b, public.b AS public_b WHERE r.b.k = s_b.k AND public_b.k = s_b.k"),
        ("DELETE FROM r.b USING s.b, b WHERE r.b.k = s.b.k AND public.b.k = s.b.k", "DELETE FROM r.b AS r_b USING s.b AS s_b, b WHERE r_b.k = s_b.k AND b.k = s_b.k"),
        ("UPDATE r.b SET w = s.b.w FROM s.b WHERE r.b.k = s.b.k RETURNING r.b.*, s.b.w", "UPDATE r.b SET w = s_b.w FROM s.b AS s_b WHERE r.b.k = s_b.k RETURNING r.b.*, s_b.w"),
        // (its alias is taken off, so what else has the table's name needs one wherever it is)
        ("DELETE FROM r.b AS x USING s.b, public.b WHERE x.k = s.b.k", "DELETE FROM r.b AS x USING s.b AS s_b, public.b AS public_b WHERE x.k = s_b.k"),
        ("UPDATE r.b AS x SET w = 1 WHERE x.k IN (SELECT pondra.s.b.k FROM pondra.s.b)", "UPDATE r.b AS x SET w = 1 WHERE x.k IN (SELECT s_b.k FROM pondra.s.b AS s_b)"),
        ("DELETE FROM b AS x USING s.c WHERE x.k = s.c.k AND EXISTS (SELECT 1 FROM b WHERE public.b.k = x.w)", "DELETE FROM b AS x USING s.c WHERE x.k = s.c.k AND EXISTS (SELECT 1 FROM b AS public_b WHERE public_b.k = x.w)"),
        ("DELETE FROM r.b AS x WHERE EXISTS (SELECT 1 FROM r.b WHERE r.b.k > x.k)", "DELETE FROM r.b AS x WHERE EXISTS (SELECT 1 FROM r.b AS r_b WHERE r_b.k > x.k)"),
        ("DELETE FROM r.b AS x WHERE EXISTS (SELECT 1 FROM r.b WHERE b.k > x.k)", ""),
        ("DELETE FROM b AS x USING b WHERE b.k = x.k", ""),
        ("DELETE FROM r.b WHERE r.b.k IN (SELECT s.b.k FROM s.b)", ""),
        (
            "MERGE INTO public.b USING s.b ON public.b.k = s.b.k WHEN MATCHED THEN UPDATE SET w = s.b.w",
            "MERGE INTO public.b USING s.b AS s_b ON public.b.k = s_b.k WHEN MATCHED THEN UPDATE SET w = s_b.w",
        ),
        ("MERGE INTO public.b AS x USING s.b ON x.k = s.b.k WHEN MATCHED THEN DELETE", ""),
        ("DELETE FROM public.b USING s.c WHERE public.b.k = s.c.k", ""),
        // (a subquery with no name has its tables' names)
        ("SELECT * FROM (SELECT * FROM b) JOIN s.b USING (k)", "SELECT * FROM (SELECT * FROM b) AS unnamed_subquery JOIN s.b USING(k)"),
        ("SELECT b.w FROM (SELECT * FROM b), b", "SELECT b.w FROM (SELECT * FROM b) AS unnamed_subquery, b"),
        (
            "SELECT * FROM (SELECT * FROM a, b), (SELECT * FROM (SELECT * FROM b)), c",
            "SELECT * FROM (SELECT * FROM a, b) AS unnamed_subquery, (SELECT * FROM (SELECT * FROM b)) AS unnamed_subquery_1, c",
        ),
        ("SELECT * FROM (SELECT 1 AS k), b", "SELECT * FROM (SELECT 1 AS k) AS unnamed_subquery, b"),
        ("SELECT b.w FROM (SELECT * FROM b), a", ""),
        ("SELECT b.* FROM (SELECT * FROM b), a", ""),
        ("SELECT * FROM (SELECT * FROM b) WHERE EXISTS (SELECT 1 FROM b)", "SELECT * FROM (SELECT * FROM b) AS unnamed_subquery WHERE EXISTS (SELECT 1 FROM b)"),
        ("SELECT * FROM (SELECT * FROM b)", ""),
        ("SELECT * FROM (SELECT * FROM b) AS x JOIN s.b USING (k)", ""),
        ("SELECT * FROM b UNION ALL SELECT * FROM s.b", ""),
        ("INSERT INTO b SELECT * FROM s.b", ""),
        (
            "MERGE INTO a USING (SELECT * FROM (SELECT * FROM b), b) AS x ON EXISTS (SELECT 1 FROM (SELECT * FROM c), c) WHEN MATCHED THEN DELETE",
            "MERGE INTO a USING (SELECT * FROM (SELECT * FROM b) AS unnamed_subquery, b) AS x ON EXISTS (SELECT 1 FROM (SELECT * FROM c) AS unnamed_subquery_1, c) WHEN MATCHED THEN DELETE",
        ),
        ("UPDATE s.b SET w = public.b.w FROM b WHERE s.b.k = public.b.k", "UPDATE s.b AS s_b SET w = b.w FROM b WHERE s_b.k = b.k"),
        ("INSERT INTO b SELECT s.b.k FROM s.b WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = s.b.k)", "INSERT INTO b SELECT s_b.k FROM s.b AS s_b WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = s_b.k)"),
        // (an alias that has the other's name, a WITH's, a table a schema's column doesn't name, an alias already taken)
        ("SELECT s.b.k FROM a AS b JOIN s.b ON true", "SELECT s_b.k FROM a AS b JOIN s.b AS s_b ON true"),
        ("WITH b AS (SELECT 1 AS k) SELECT s.b.k FROM b, s.b", "WITH b AS (SELECT 1 AS k) SELECT s_b.k FROM b, s.b AS s_b"),
        ("SELECT s.b.k FROM b", "SELECT s.b.k FROM b AS public_b"),
        ("SELECT k FROM b WHERE EXISTS (SELECT 1 FROM c AS b WHERE public.b.k = b.k)", "SELECT k FROM b AS public_b WHERE EXISTS (SELECT 1 FROM c AS b WHERE public_b.k = b.k)"),
        ("SELECT s.b.k AS s_b FROM b, s.b", "SELECT s_b_1.k AS s_b FROM b, s.b AS s_b_1"),
        // (one table twice; a subquery that reads what is before it, LATERAL or not)
        ("SELECT * FROM b, s.b WHERE s.b.k IN (SELECT s.b.k FROM s.b)", "SELECT * FROM b, s.b AS s_b WHERE s_b.k IN (SELECT s_b_1.k FROM s.b AS s_b_1)"),
        (
            "SELECT DISTINCT ON ((SELECT max(s.b.k) FROM s.b, b)) k FROM c ORDER BY (SELECT max(s.b.k) FROM s.b, b)",
            "SELECT DISTINCT ON ((SELECT max(s_b.k) FROM s.b AS s_b, b)) k FROM c ORDER BY (SELECT max(s_b.k) FROM s.b AS s_b, b)",
        ),
        (
            "MERGE INTO s.b USING (SELECT s.b.k FROM s.b, b) AS x ON s.b.k = x.k WHEN MATCHED THEN DELETE",
            "MERGE INTO s.b AS s_b USING (SELECT s_b_1.k FROM s.b AS s_b_1, b) AS x ON s_b.k = x.k WHEN MATCHED THEN DELETE",
        ),
        (
            "MERGE INTO b USING s.b ON public.b.k = s.b.k WHEN MATCHED THEN DELETE RETURNING s.b.*, public.b.k",
            "MERGE INTO b USING s.b AS s_b ON b.k = s_b.k WHEN MATCHED THEN DELETE RETURNING s_b.*, b.k",
        ),
        ("SELECT * FROM b, s.b, (SELECT s.b.k + 1 AS n) AS x", "SELECT * FROM b, s.b AS s_b, (SELECT s_b.k + 1 AS n) AS x"),
        // (what reads as it should is as it was)
        ("SELECT s.b.k, b.k FROM s.b", ""),
        ("SELECT s.b.k FROM s.b WHERE EXISTS (SELECT 1 FROM c WHERE c.k = s.b.k)", ""),
        ("INSERT INTO b SELECT * FROM s.b ON CONFLICT (k) DO UPDATE SET w = b.w + excluded.w", ""),
        ("WITH b AS (SELECT * FROM s.b) SELECT b.k FROM b", ""),
        ("SELECT o.id, x.b.f FROM s.b AS o, t AS x", ""),
        // (a name of two)
        ("SELECT b.k FROM b, s.b", "table reference \"b\" is ambiguous: write public.b or s.b, or give each an alias"),
        // (a join's condition reads the sides it joins)
        (
            "SELECT s.b.w FROM a JOIN b ON a.k = b.k JOIN s.b ON a.k = s.b.k",
            "SELECT s_b.w FROM a JOIN b ON a.k = b.k JOIN s.b AS s_b ON a.k = s_b.k",
        ),
        ("SELECT b.* FROM s.b, r.b", "table reference \"b\" is ambiguous: write s.b or r.b, or give each an alias"),
        ("DELETE FROM public.b USING b WHERE public.b.k = b.w", "table name \"b\" specified more than once: give one of them an alias"),
        ("SELECT * FROM b, public.b", "table name \"b\" specified more than once: give one of them an alias"),
        ("UPDATE b SET w = 1 FROM s.b WHERE b.k = s.b.k", "table reference \"b\" is ambiguous: write public.b or s.b, or give each an alias"),
    ];

    #[test]
    fn a_column_is_of_the_table_its_name_says() {
        let mut wrong = vec![];
        for (sql, want) in CASES {
            let mut stmts = crate::parsed::generic(sql).unwrap();
            let is = apart(&mut stmts[0], "pondra").map_or_else(|e| e.to_string(), |changed| if changed { stmts[0].to_string().replace('"', "") } else { String::new() });
            if is != *want || !want.is_empty() && !wanted(sql) {
                wrong.push(format!("{sql}\n  is {is}\n  not {want}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        for sql in ["SELECT o.id, c.id FROM orders o JOIN customers c ON o.id = c.id", "SELECT orders.id FROM sales.orders WHERE orders.id > 1", "SELECT 1.5, a.b FROM a, s.t", "SELECT 1 -- FROM a, (SELECT 2)\nFROM t",
            "SELECT * FROM (SELECT ')' AS a FROM t) x JOIN (VALUES (1)) AS y ON true, (SELECT 1)\"z\""] {
            assert!(!wanted(sql), "{sql}");
        }
        assert!(wanted("SELECT staging /* its */ . /* own */ b . k FROM /* (here) */ (SELECT 1) x"));
    }
}
