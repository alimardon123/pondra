//! A query's names as they are stored (name-case.md): `customerid`, `CUSTOMERID` and `"customerId"` are `"CustomerID"` where that is
//! the column's stored name. The walk of a statement's scopes (`scopes.rs`) reaches each name a query reads; `Names` writes each
//! one as the relation or column it is, in the spelling it has there. The front asks `rewrite` of a statement in a database whose
//! names ignore case (`name_case`), before anything else reads its tree.

use crate::front::{Facts, Front};
use crate::pg_trace::constraint_mut;
use crate::scopes::{Col, Scopes, State};
use crate::text::{ident, object};
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{
    AccessExpr, Distinct, ExcludeSelectItem, Expr, FunctionArg, FunctionArgExpr, GroupByExpr, Ident, IdentWithAlias, Join, JoinConstraint, JoinOperator, NamedWindowDefinition, NamedWindowExpr, ObjectName, ObjectNamePart, OrderByExpr, Query,
    RenameSelectItem, RowsPerMatch, SchemaName, Select, SelectItem, SelectItemQualifiedWildcardKind, SelectFlavor, SetExpr, Statement, TableAlias, TableAliasColumnDef, TableFactor, TableFunctionArgs, TableWithJoins, Visitor, VisitorMut, WildcardAdditionalOptions, WindowType,
};
use datafusion::sql::sqlparser::tokenizer::Token;
use futures::future::BoxFuture;
use std::collections::HashMap;
use std::ops::ControlFlow;

mod changes;
mod ddl;
mod options;
mod words;
mod writes;
pub(crate) use words::read as read_by_words;

/// A relation as it is stored: its name's parts (`["public", "Orders"]`) and its columns; none where they aren't known here.
pub(crate) struct Stored {
    pub parts: Vec<String>,
    pub columns: Option<Vec<String>>,
}

/// What a statement's names may be.
#[derive(Default)]
pub(crate) struct Known {
    /// The relations it names, by the name as written, in lower case (`sales.orders`).
    pub relations: HashMap<String, Stored>,
    /// The constraints of the tables it names one of, by the table's name so.
    pub rules: HashMap<String, Vec<String>>,
    /// Every schema, as stored: a new table's schema is one of them.
    pub schemas: Vec<String>,
    /// The columns of what the walk can't tell them of (a file's, a table function's, a PIVOT's, a view's that no trace reads), by
    /// its text: asked of the planner where a name needs them (`Names::told`); None where it can't tell either.
    pub told: HashMap<String, Option<Vec<String>>>,
}

impl Known {
    /// Asks the catalog for the relations `names`.
    async fn learn<H: crate::front::Host + ?Sized>(&mut self, host: &H, names: Vec<String>) {
        for name in names {
            if let Some(parts) = host.stored(&name).await {
                let columns = crate::pg_trace::columns(host, &parts.join(".")).await;
                self.relations.insert(name.to_lowercase(), Stored { parts, columns });
            }
        }
    }
}

/// A relation the walk shows: its names (its alias alone, or its name's parts, as stored; none where it has none) and its
/// columns, as stored (None where they aren't known here).
#[derive(Clone)]
struct Rel {
    names: Vec<String>,
    columns: Option<Vec<String>>,
    /// It has more columns than those (a PIVOT's, which are its rows' values).
    more: bool,
    /// Those of its columns that a join by names made one of two of, which a bare `*` shows once, before the join's sides.
    shared: Vec<String>,
    /// The table's names before a join put it in a subquery (`spell_as`), which has the last of them alone.
    was: Vec<String>,
    /// It is a select's own answer, or its measures, beside its FROM: no query of its own around the names it is asked for.
    answer: bool,
}

impl Rel {
    fn new(names: Vec<String>, columns: Option<Vec<String>>) -> Rel { Rel { names, columns, more: false, shared: vec![], was: vec![], answer: false } }

    fn answer(columns: Vec<String>) -> Rel { Rel { answer: true, ..Rel::new(vec![], Some(columns)) } }
}

/// What a name is, among the columns of one scope's relations.
enum Found {
    /// Not a column of any of them.
    No,
    /// Not among the known columns, and a relation of them isn't known.
    Unsure,
    /// The column, as stored.
    As(String),
    /// Two spellings the planner can't tell apart.
    Two,
    /// A column of a query around this one, by its name, or of one here whose columns aren't known: that relation's name.
    Either(String),
}

/// The front's step in such a database (`Facts::any_case`), before any pass that reads a name of the statement's own; and once
/// more over what the expander put in, a macro's body or a view's.
pub(crate) fn tree_passes() -> [crate::front::TreePass; 2] {
    let pass = |name, order, run| crate::front::TreePass { name, order, looks: &[], run };
    [pass("as_stored.written", 8, written_tree), pass("as_stored.expanded", 31, expanded_tree)]
}

fn written_tree<'a>(host: &'a (dyn Front + 'static), stmts: &'a mut [Statement], facts: &'a Facts<'_>) -> BoxFuture<'a, Result<bool>> {
    let any_case = facts.any_case;
    Box::pin(async move { if any_case { rewrite(host, stmts).await } else { Ok(false) } })
}

fn expanded_tree<'a>(host: &'a (dyn Front + 'static), stmts: &'a mut [Statement], facts: &'a Facts<'_>) -> BoxFuture<'a, Result<bool>> {
    let any_case = facts.any_case && facts.expands();
    Box::pin(async move { if any_case { rewrite(host, stmts).await } else { Ok(false) } })
}

/// Writes the names of `stmts` as they are stored in `host`, where its names ignore case. Whether any changed.
pub(crate) async fn rewrite<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement]) -> Result<bool> {
    let asks = |names: &mut Names| stmts.iter().for_each(|stmt| _ = names.statement(&mut stmt.clone()));
    let Some(known) = asked(host, asks).await? else { return Ok(false) };
    let mut changed = false;
    for stmt in stmts {
        changed |= written(stmt, &known)?;
    }
    Ok(changed)
}

/// `sql`, a query of a table's name, with its names as they are stored in `host`; as it is where they are read as Postgres reads them.
pub(crate) async fn query<H: crate::front::Host + ?Sized>(host: &H, sql: String) -> Result<String> {
    let mut stmts = crate::parsed::pondra(&sql)?;
    Ok(if rewrite(host, &mut stmts).await? { crate::text::text(&stmts) } else { sql })
}

/// What `walk` asks of `host`'s catalog, which it alone knows: it goes over a copy first. None where names are read as Postgres reads
/// them.
async fn asked<H: crate::front::Host + ?Sized>(host: &H, walk: impl Fn(&mut Names) + Send) -> Result<Option<Known>> {
    let Some(schemas) = host.schemas().await? else { return Ok(None) };
    let mut known = Known { relations: HashMap::new(), rules: HashMap::new(), schemas, told: HashMap::new() };
    let mut names = Names::over(&known);
    walk(&mut names);
    let (unknown, unruled, untold) = (names.unknown, names.unruled, !names.untold.is_empty());
    known.learn(host, unknown).await;
    for table in unruled {
        let rules = host.rules(&table).await;
        known.rules.insert(table, rules);
    }
    if untold || known.relations.values().any(|r| r.columns.is_none()) {
        // (once more, with what the catalog told: does a name need the columns that only the planner knows? What is asked here,
        // a star over one item, needs none, so it asks nothing in its turn)
        let mut names = Names::over(&known);
        walk(&mut names);
        let asked = if names.unsure { names.untold } else { vec![] };
        for item in asked {
            if !known.told.contains_key(&item) {
                let frame = host.ask(&format!("SELECT * FROM {item} LIMIT 0")).await.ok();
                known.told.insert(item, frame.map(|f| f.schema().fields().iter().map(|f| f.name().clone()).collect()));
            }
        }
    }
    Ok(Some(known))
}

/// Writes `stmt`'s names as they are stored. Whether any changed. A statement `statement` doesn't read: Ok(false).
fn written(stmt: &mut Statement, known: &Known) -> Result<bool> {
    if crate::walk::visit(&*stmt, &mut Piped).is_break() {
        return Err(crate::codes::coded("0A000", "a query with a pipe operator (`|>`) isn't read in a database whose names are found in any letters: write it as a SELECT, or a WITH for each step"));
    }
    let mut names = Names::over(known);
    names.statement(stmt);
    let _ = crate::walk::visit_mut(stmt, &mut Called(&mut names));
    names.refused.map_or(Ok(names.changed), Err)
}

/// Folds the names of the functions an expression calls, of the windows it is over and of the fields it takes of a value (`x[1].Name`),
/// which are nothing's stored names.
struct Called<'a, 'k>(&'a mut Names<'k>);

impl VisitorMut for Called<'_, '_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::CompoundFieldAccess { access_chain, .. } = e {
            for field in access_chain {
                if let AccessExpr::Dot(Expr::Identifier(i)) = field {
                    self.0.fold(i);
                }
            }
        } else if let Expr::Function(f) = e {
            self.0.folded(&mut f.name);
            match &mut f.over {
                Some(WindowType::NamedWindow(name)) => self.0.fold(name),
                Some(WindowType::WindowSpec(w)) => w.window_name.iter_mut().for_each(|name| self.0.fold(name)),
                None => {}
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
        for NamedWindowDefinition(name, of) in &mut s.named_window {
            self.0.fold(name);
            match of {
                NamedWindowExpr::NamedWindow(name) => self.0.fold(name),
                NamedWindowExpr::WindowSpec(w) => w.window_name.iter_mut().for_each(|name| self.0.fold(name)),
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether a query has pipe operators, which are not written yet.
struct Piped;

impl Visitor for Piped {
    type Break = ();
    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if q.pipe_operators.is_empty() { ControlFlow::Continue(()) } else { ControlFlow::Break(()) }
    }
}

/// The walk's state for one statement: the relations it knows, what is in scope, what it has written, and the first refusal.
struct Names<'k> {
    known: &'k Known,
    state: State<Rel>,
    changed: bool,
    refused: Option<anyhow::Error>,
    /// The relations it met that `known` hasn't, and the tables whose constraints it hasn't.
    unknown: Vec<String>,
    unruled: Vec<String>,
    /// The items of a FROM whose columns it can't tell (`Known::told`), and whether a name needed one's.
    untold: Vec<String>,
    unsure: bool,
}

impl<'k> Names<'k> {
    fn over(known: &'k Known) -> Self { Names { known, state: State { ctes: vec![], scopes: vec![] }, changed: false, refused: None, unknown: vec![], unruled: vec![], untold: vec![], unsure: false } }

    /// A statement's names. What it answers, where that is known: a query's columns, a write's RETURNING.
    fn statement(&mut self, stmt: &mut Statement) -> Option<Vec<Col>> {
        match stmt {
            Statement::Query(q) => return Scopes::query(self, q),
            Statement::Insert(i) => return self.insert(i),
            Statement::Update(u) => return self.update(u),
            Statement::Delete(d) => return self.delete(d),
            Statement::Merge(m) => return self.merge(m),
            Statement::CreateTable(t) => self.create_table(t),
            Statement::CreateView(v) => self.create_view(v),
            Statement::CreateIndex(i) => self.create_index(i),
            Statement::CreateSchema { schema_name: SchemaName::Simple(name), .. } => self.created_schema(name),
            Statement::Drop { object_type, names, .. } => self.dropped(*object_type, names),
            Statement::Truncate(t) => t.table_names.iter_mut().for_each(|t| _ = self.stored(&mut t.name)),
            Statement::Copy { source, .. } => self.copied(source),
            Statement::ExplainTable { table_name, .. } => _ = self.stored(table_name),
            Statement::Explain { statement, .. } | Statement::Prepare { statement, .. } => _ = self.statement(statement),
            Statement::AlterTable(a) => self.alter_table(a),
            Statement::AlterView { name, query, columns, .. } => {
                self.stored(name);
                Scopes::query(self, query);
                columns.iter_mut().for_each(|c| _ = self.spelt(c));
            }
            Statement::AlterSchema(a) => self.alter_schema(&mut a.name, &mut a.operations),
            Statement::Comment { object_type, object_name, .. } => self.comment(object_type, object_name),
            Statement::Grant(g) => self.granted(&mut g.privileges, &mut g.objects),
            Statement::Revoke(r) => self.granted(&mut r.privileges, &mut r.objects),
            Statement::CreatePolicy(p) => self.policy(&mut p.table_name, [&mut p.using, &mut p.with_check]),
            Statement::AlterPolicy(p) => self.altered_policy(&mut p.table_name, &mut p.operation),
            Statement::DropPolicy(p) => _ = self.stored(&mut p.table_name),
            Statement::Analyze(a) => {
                if let Some(table) = &mut a.table_name {
                    let (names, cols) = self.stored(table);
                    self.star_all(&mut a.columns, &Rel::new(names, cols));
                }
            }
            Statement::Vacuum(v) => v.table_name.iter_mut().for_each(|t| _ = self.stored(t)),
            Statement::Lock(l) => l.tables.iter_mut().for_each(|t| _ = self.stored(&mut t.name)),
            _ => {}
        }
        None
    }

    /// Writes `i` as `stored`: where it is so, nothing; else in quotes, or without where it folds to it (`Total` to `total`), so
    /// that the front's passes compare one spelling.
    fn put(&mut self, i: &mut Ident, stored: &str) {
        if ident(i) != stored {
            *i = Ident::with_quote('"', stored);
        } else if i.value != stored {
            i.value = stored.to_string();
        } else {
            return;
        }
        self.changed = true;
    }

    /// Writes a name that is no stored one's here as Postgres reads it: in lower case, unless in quotes.
    fn fold(&mut self, i: &mut Ident) {
        let name = ident(i);
        self.put(i, &name);
    }

    /// A new name, kept as it is written: in quotes, where it would fold. Gives it.
    fn spelt(&mut self, i: &mut Ident) -> String {
        let name = i.value.clone();
        self.put(i, &name);
        name
    }

    /// The name of a constraint of `table`, as it is stored, the exact one first.
    fn rule(&mut self, table: &ObjectName, i: &mut Ident) {
        let table = crate::text::object(table).to_lowercase();
        let known = self.known;
        let Some(rules) = known.rules.get(&table) else {
            self.unruled.push(table);
            return self.fold(i);
        };
        let written = ident(i);
        match rules.iter().find(|r| **r == written).or_else(|| rules.iter().find(|r| same(r, &written))) {
            Some(stored) => self.put(i, stored),
            None => self.fold(i),
        }
    }

    /// A FROM's item made of another's rows, under its alias.
    fn made_of(&mut self, alias: &mut Option<TableAlias>, cols: Option<Vec<String>>) -> Rel {
        if let Some(a) = alias.as_mut() {
            self.named(a);
        }
        Rel::new(alias.iter().map(|a| a.name.value.clone()).collect(), under(cols, alias.as_ref()))
    }

    /// `rel`, one of whose columns only the planner knows, with all it has: `item`'s, as written; else what is known, and more.
    fn whole(&mut self, rel: Rel, item: String) -> Rel {
        match self.told(item) {
            Some(columns) => Rel { columns: Some(columns), ..rel },
            None => Rel { more: true, ..rel },
        }
    }

    /// Runs `walk` with `shown` in scope, innermost.
    fn in_scope<T>(&mut self, shown: &[Rel], walk: impl FnOnce(&mut Self) -> T) -> T {
        self.state.scopes.push(shown.to_vec());
        let out = walk(self);
        self.state.scopes.pop();
        out
    }

    /// What the items of a FROM (a write's USING) show, each of which sees those before it.
    fn sources(&mut self, items: &mut [TableWithJoins]) -> Vec<Rel> {
        let mut shown = vec![];
        for t in items {
            let item = self.joined(t, &shown);
            shown.extend(item);
        }
        shown
    }

    /// The relation the catalog knows by these parts; one it hasn't is noted. (A name with a dot in it is no table's.)
    fn known_as(&mut self, parts: &[String]) -> Option<&'k Stored> {
        if parts.iter().any(|p| p.contains('.')) {
            return None;
        }
        let name = parts.join(".");
        let known = self.known.relations.get(&name.to_lowercase());
        if known.is_none() {
            self.unknown.push(name);
        }
        known
    }

    /// Notes a refusal; the first one is the one reported.
    fn refuse(&mut self, why: anyhow::Error) { self.refused.get_or_insert(why); }

    /// The columns the planner tells of `item`, a FROM's item as text; noted where it wasn't asked yet.
    fn told(&mut self, item: String) -> Option<Vec<String>> {
        match self.known.told.get(&item) {
            Some(columns) => columns.clone(),
            None => {
                self.untold.push(item);
                None
            }
        }
    }

    /// What the bare name `name` is among the scopes around the walk's place, innermost first.
    fn find(&self, name: &Ident) -> Found {
        let mut unsure: Option<&[Rel]> = None;
        for rels in self.state.scopes.iter().rev() {
            match (one(rels, name), unsure) {
                (Found::No, _) => {}
                // (`f(…) AS K`: a function's one column has its alias's name)
                (Found::Unsure, None) if rels.iter().any(|r| r.columns.is_none() && r.names.last().is_some_and(|n| same(n, &name.value))) => return Found::Unsure,
                (Found::Unsure, _) => unsure = unsure.or(Some(rels)),
                (found, None) => return found,
                (found, Some(_)) if rels.iter().any(|r| r.answer) => return found,
                (_, Some(here)) => return Found::Either(here.iter().find(|r| r.columns.is_none() || r.more).and_then(|r| r.names.last().cloned()).unwrap_or_default()),
            }
        }
        if unsure.is_some() { Found::Unsure } else { Found::No }
    }

    /// Writes a bare name as the column it is (rule 2), or else as the relation it names (`to_json(O)`).
    fn bare(&mut self, i: &mut Ident) {
        if i.quote_style.is_none() && crate::rules::rows::is_word(&i.value) {
            return; // (a write's DEFAULT, no name)
        }
        match self.find(i) {
            Found::As(stored) => self.put(i, &stored),
            Found::Two => self.refuse(ambiguous(&i.value)),
            Found::Either(of) => {
                self.unsure = true;
                self.refuse(either(&i.value, &of));
            }
            found => {
                let told = matches!(found, Found::No);
                self.unsure |= !told;
                let named = |r: &&Rel| (told || r.columns.is_none()) && r.names.last().is_some_and(|n| same(n, &i.value));
                match self.state.scopes.iter().rev().flatten().find(named).and_then(|r| r.names.last().cloned()) {
                    Some(stored) => self.put(i, &stored),
                    None => self.fold(i),
                }
            }
        }
    }

    /// Writes a qualified name (`x.c`, `s.t.c`; rule 3): the relation by the last parts of its names, then its column. A relation
    /// without that column folds it; no relation writes `parts[0]` as a column. The fields after it fold.
    fn qualified(&mut self, parts: &mut [Ident]) {
        for s in (0..self.state.scopes.len()).rev() {
            for n in (1..=parts.len()).rev() {
                let mut found = self.state.scopes[s].iter().filter(|r| ends_with(&r.names, &parts[..n]));
                let Some(rel) = found.next().cloned() else { continue };
                if found.next().is_some() {
                    let name: Vec<&str> = parts[..n].iter().map(|p| p.value.as_str()).collect();
                    return self.refuse(crate::codes::coded("42P09", format!("table reference \"{}\" is ambiguous", name.join("."))));
                }
                let names = rel.names[rel.names.len() - n..].to_vec();
                for (p, stored) in parts[..n].iter_mut().zip(&names) {
                    self.put(p, stored);
                }
                if let Some(c) = parts.get_mut(n) {
                    match one(std::slice::from_ref(&rel), c) {
                        Found::As(stored) => self.put(c, &stored),
                        Found::Two => {
                            let why = ambiguous(&c.value);
                            self.refuse(why);
                        }
                        found => {
                            self.unsure |= matches!(found, Found::Unsure);
                            self.fold(c);
                        }
                    }
                }
                return parts.iter_mut().skip(n + 1).for_each(|p| self.fold(p));
            }
        }
        if let Some(rel) = self.state.scopes.iter().flatten().find(|r| (2..=parts.len()).any(|n| ends_with(&r.was, &parts[..n]))) {
            let why = format!("\"{}\" has a column that this join by names finds in other letters, so its columns are read as \"{}\".x: write that, or give the table an alias", rel.was.join("."), rel.names[0]);
            return self.refuse(crate::codes::coded("0A000", why));
        }
        if let [first, fields @ ..] = parts {
            self.bare(first);
            fields.iter_mut().for_each(|p| self.fold(p));
        }
    }

    /// A key a query's answer may name (ORDER BY, DISTINCT ON): a bare name the answer has is that column; else the FROM's.
    fn answered_key(&mut self, key: &mut Expr, answer: &Option<Vec<String>>) {
        if let Expr::Nested(inner) = key {
            return self.answered_key(inner, answer);
        }
        if let Expr::Identifier(i) = key {
            if self.answered(i, answer) {
                return;
            }
        }
        self.reads(key);
    }

    /// Writes a bare name that the query's answer has as that column. Whether it has.
    fn answered(&mut self, i: &mut Ident, answer: &Option<Vec<String>>) -> bool {
        let Some(columns) = answer else { return false };
        match one(&[Rel::answer(columns.clone())], i) {
            Found::As(stored) => self.put(i, &stored),
            Found::Two => self.refuse(ambiguous(&i.value)),
            _ => return false,
        }
        true
    }

    /// A GROUP BY key: a bare name is the FROM's column first, and the answer's only where the FROM has none.
    fn group_key(&mut self, key: &mut Expr, answer: &Option<Vec<String>>) {
        if let Expr::Identifier(i) = key {
            if matches!(self.find(i), Found::No) && self.answered(i, answer) {
                return;
            }
        }
        self.reads(key);
    }

    /// One item of a projection, its names read in the FROM (`shown`).
    fn item(&mut self, item: &mut SelectItem, shown: &[Rel]) {
        match item {
            SelectItem::UnnamedExpr(e) => self.reads(e),
            SelectItem::ExprWithAlias { expr, alias } => {
                self.reads(expr);
                self.spelt(alias);
            }
            SelectItem::QualifiedWildcard(kind, o) => {
                let cols = match kind {
                    SelectItemQualifiedWildcardKind::ObjectName(name) => self.qualifier(name, shown),
                    SelectItemQualifiedWildcardKind::Expr(e) => {
                        self.reads(e);
                        None
                    }
                };
                self.star_options(o, cols);
            }
            SelectItem::Wildcard(o) => self.star_options(o, columns(shown)),
            other => self.reads(other),
        }
    }

    /// A star's qualifier (`x` of `x.*`), written by rule 3; the columns of the relation it names, where they are known.
    fn qualifier(&mut self, name: &mut ObjectName, shown: &[Rel]) -> Option<Vec<String>> {
        let mut parts: Vec<Ident> = name.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
        if parts.len() != name.0.len() {
            return None;
        }
        let cols = shown.iter().find(|r| ends_with(&r.names, &parts)).and_then(|r| r.columns.clone());
        self.qualified(&mut parts);
        for (p, i) in name.0.iter_mut().zip(parts) {
            *p = ObjectNamePart::Identifier(i);
        }
        cols
    }

    /// A star's options (EXCLUDE, EXCEPT, REPLACE, RENAME): their names are the star's columns, `cols`; REPLACE's expressions are read.
    fn star_options(&mut self, o: &mut WildcardAdditionalOptions, cols: Option<Vec<String>>) {
        let star = Rel::new(vec![], cols);
        match &mut o.opt_exclude {
            Some(ExcludeSelectItem::Single(n)) => self.star_name(n, &star),
            Some(ExcludeSelectItem::Multiple(ns)) => ns.iter_mut().for_each(|n| self.star_name(n, &star)),
            None => {}
        }
        if let Some(e) = &mut o.opt_except {
            self.star_ident(&mut e.first_element, &star);
            e.additional_elements.iter_mut().for_each(|i| self.star_ident(i, &star));
        }
        if let Some(r) = &mut o.opt_replace {
            for el in &mut r.items {
                self.star_ident(&mut el.column_name, &star);
                self.reads(&mut el.expr);
            }
        }
        match &mut o.opt_rename {
            Some(RenameSelectItem::Single(p)) => self.rename(p, &star),
            Some(RenameSelectItem::Multiple(ps)) => ps.iter_mut().for_each(|p| self.rename(p, &star)),
            None => {}
        }
    }

    /// A name a star's option gives: one of the star's columns, written as it is stored.
    fn star_ident(&mut self, i: &mut Ident, star: &Rel) {
        match one(std::slice::from_ref(star), i) {
            Found::As(stored) => self.put(i, &stored),
            Found::Two => {
                let why = ambiguous(&i.value);
                self.refuse(why);
            }
            found => {
                self.unsure |= matches!(found, Found::Unsure);
                self.fold(i);
            }
        }
    }

    fn star_name(&mut self, n: &mut ObjectName, star: &Rel) {
        if let [ObjectNamePart::Identifier(i)] = &mut n.0[..] {
            self.star_ident(i, star);
        }
    }

    /// RENAME's `old AS new`: `old` is the star's column; `new` is a new name, kept as written.
    fn rename(&mut self, p: &mut IdentWithAlias, star: &Rel) {
        self.star_ident(&mut p.ident, star);
        self.spelt(&mut p.alias);
    }

    /// A table's names and columns, as stored: a WITH query's; else `stored`'s.
    fn relation(&mut self, name: &mut ObjectName) -> (Vec<String>, Option<Vec<String>>) {
        if let [ObjectNamePart::Identifier(only)] = &mut name.0[..] {
            if let Some((stored, cols)) = self.state.ctes.iter().rev().find(|(n, _)| same(n, &only.value)).cloned() {
                self.put(only, &stored);
                return (vec![stored], cols.map(names_of));
            }
        }
        self.stored(name)
    }

    /// `relation` of a table's name given as an argument.
    fn given(&mut self, of: &mut Expr) -> (Vec<String>, Option<Vec<String>>) {
        let parts = match of {
            Expr::Identifier(i) => std::slice::from_mut(i),
            Expr::CompoundIdentifier(parts) => &mut parts[..],
            _ => return (vec![], None),
        };
        let mut name = ObjectName::from(parts.to_vec());
        let found = self.relation(&mut name);
        for (p, i) in parts.iter_mut().zip(name.0.into_iter().filter_map(|p| if let ObjectNamePart::Identifier(i) = p { Some(i) } else { None })) {
            *p = i;
        }
        found
    }

    /// The names and columns of a table that is no WITH query's (a write's target, a statement's own): the relation the catalog
    /// knows, whose last parts take the place of those written; else as written, with no columns.
    fn stored(&mut self, name: &mut ObjectName) -> (Vec<String>, Option<Vec<String>>) {
        let mut parts: Vec<&mut Ident> = name.0.iter_mut().filter_map(|p| if let ObjectNamePart::Identifier(i) = p { Some(i) } else { None }).collect();
        let written: Vec<String> = parts.iter().map(|i| ident(i)).collect();
        let Some(k) = self.known_as(&written) else {
            parts.iter_mut().for_each(|i| self.fold(i));
            if let [.., schema, _] = &mut parts[..] {
                self.schema(schema);
            }
            return (written, None);
        };
        // (`other.orders`, of another database's `public`: its own two parts)
        let known = match &k.parts[..] {
            [database, _, table] if parts.len() == 2 => vec![database.clone(), table.clone()],
            all => all.to_vec(),
        };
        let n = parts.len().min(known.len());
        let (from, at) = (parts.len() - n, known.len() - n);
        for (p, stored) in parts[from..].iter_mut().zip(&known[at..]) {
            self.put(&mut **p, stored);
        }
        let columns = k.columns.clone().or_else(|| self.told(k.parts.iter().map(|p| crate::text::quoted(p)).collect::<Vec<_>>().join(".")));
        (known, columns)
    }

    /// A name that is no stored one's, a function's or a session's own table's.
    fn folded(&mut self, name: &mut ObjectName) {
        for part in &mut name.0 {
            if let ObjectNamePart::Identifier(i) = part {
                self.fold(i);
            }
        }
    }

    /// Refuses two relations of one FROM whose names are one but for their case: 42712. Two tables of two schemas, with no alias,
    /// are apart, and two of one spelling are for a later step to refuse, in its own words.
    fn apart(&mut self, shown: &[Rel]) {
        let alike = |a: &Rel, b: &Rel| match (&a.names[..], &b.names[..]) {
            ([.., x], [.., y]) if x != y && same(x, y) => a.names.len() == 1 || b.names.len() == 1 || a.names.iter().zip(&b.names).all(|(x, y)| same(x, y)),
            _ => false,
        };
        if let Some(b) = shown.iter().enumerate().find_map(|(i, a)| shown[i + 1..].iter().find(|b| alike(a, b))) {
            self.refuse(crate::codes::coded("42712", format!("table name \"{}\" specified more than once", b.names[b.names.len() - 1])));
        }
    }

    /// A USING join's names (rule 6), each written in the stored spelling both sides have, and given back; and those the right side
    /// spells otherwise, each with the left side's spelling.
    fn using(&mut self, left: &[Rel], right: &[Rel], names: &mut [ObjectName]) -> (Vec<String>, Vec<(String, String)>) {
        let (mut shared, mut apart) = (vec![], vec![]);
        for name in names {
            let [ObjectNamePart::Identifier(i)] = &mut name.0[..] else { continue };
            match (one(left, i), one(right, i)) {
                (Found::Two, _) | (_, Found::Two) => self.refuse(ambiguous(&i.value)),
                (Found::As(a), Found::As(b)) if a != b => {
                    self.put(i, &a);
                    apart.push((b, a));
                }
                (a, b) => {
                    self.unsure |= matches!(a, Found::Unsure) || matches!(b, Found::Unsure);
                    if let (Found::As(a), _) | (_, Found::As(a)) = (a, b) {
                        self.put(i, &a);
                    }
                }
            }
            shared.push(ident(i));
        }
        (shared, apart)
    }

    /// `using`, of the columns a NATURAL join shares.
    fn natural(&mut self, left: &[Rel], right: &[Rel]) -> (Vec<String>, Vec<(String, String)>) {
        let (mut shared, mut apart) = (vec![], vec![]);
        if let Some(r) = left.iter().chain(right).find(|r| r.columns.is_none() || r.more) {
            // (the planner would pair the columns spelled alike, and pass over the others)
            self.unsure = true;
            let of = r.names.last().map_or_else(String::new, |n| format!(" of {n}"));
            self.refuse(crate::codes::coded("0A000", format!("a NATURAL JOIN whose columns{of} aren't known here: use USING (…), which names them")));
        }
        for a in columns(left).into_iter().flatten() {
            match one(right, &Ident::with_quote('"', &a)) {
                Found::As(b) => {
                    if a != b {
                        apart.push((b, a.clone()));
                    }
                    shared.push(a);
                }
                Found::Two => self.refuse(ambiguous(&a)),
                _ => {}
            }
        }
        (shared, apart)
    }

    /// The right side of a join by names, `right` as it shows, with the columns `apart` under the left side's spellings:
    /// `(SELECT * RENAME ("K" AS "k") FROM r) AS r`, or a subquery's alias with a list. Of more tables than one, refused.
    fn spell_as(&mut self, relation: &mut TableFactor, left: &[Rel], right: &mut [Rel], apart: &[(String, String)]) -> Result<()> {
        let clash = |r: &Rel| left.iter().any(|l| matches!((l.names.last(), r.names.last()), (Some(l), Some(r)) if same(l, r))); // (`s1.t JOIN s2.t`)
        let [rel] = right else { return Err(spelled_apart(left, right, &apart[0].1, &apart[0].0)) };
        if clash(rel) {
            return Err(spelled_apart(left, right, &apart[0].1, &apart[0].0));
        }
        for c in rel.columns.iter_mut().flatten() {
            if let Some((_, to)) = apart.iter().find(|(from, _)| from == c) {
                c.clone_from(to);
            }
        }
        self.changed = true;
        // (a subquery's rows by its alias's list, where a LATERAL still sees the items before it)
        if let (TableFactor::Derived { alias: Some(alias), .. }, Some(cols)) = (&mut *relation, &rel.columns) {
            alias.columns = cols.iter().map(|c| TableAliasColumnDef { name: Ident::with_quote('"', c), data_type: None }).collect();
            return Ok(());
        }
        let names: Vec<String> = apart.iter().map(|(from, to)| format!("{} AS {}", crate::text::quoted(from), crate::text::quoted(to))).collect();
        let mut subquery = crate::parsed::query(&format!("SELECT * RENAME ({}) FROM r", names.join(", ")))?;
        let SetExpr::Select(s) = &mut *subquery.body else { unreachable!("a SELECT") };
        std::mem::swap(&mut s.from[0].relation, relation);
        let name = rel.names.last().cloned().unwrap_or_default();
        let alias = Some(TableAlias { explicit: true, name: Ident::with_quote('"', &name), columns: vec![], at: None });
        *relation = TableFactor::Derived { lateral: false, subquery, alias, sample: None };
        rel.was = std::mem::replace(&mut rel.names, vec![name]);
        Ok(())
    }
}

/// The refusal of a join by a column's name that its two sides spell apart, with the ON that says which.
fn spelled_apart(left: &[Rel], right: &[Rel], a: &str, b: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("a join by the column's name, which is \"{a}\" on one side and \"{b}\" on the other: write ON {}.\"{a}\" = {}.\"{b}\"", label(left), label(right)))
}

impl Scopes for Names<'_> {
    type Shown = Rel;

    fn state(&mut self) -> &mut State<Rel> { &mut self.state }

    fn untold(&self) -> Rel { Rel::new(vec![], None) }

    fn answer(&self, cols: &Option<Vec<Col>>) -> Rel { Rel::new(vec![], cols.clone().map(names_of)) }

    /// BY NAME pairs the columns of the two sides whose names are one but for their case: the right side's take the left's spelling.
    fn united(&mut self, right: &mut SetExpr, by_name: bool, first: Option<Vec<Col>>, then: Option<Vec<Col>>) -> Option<Vec<Col>> {
        if !by_name {
            return first;
        }
        let (Some(mut cols), Some(then)) = (first, then) else {
            self.unsure = true;
            return None;
        };
        let of_first = |c: &str| cols.iter().map(|(a, _)| a).find(|a| *a == c).or_else(|| cols.iter().map(|(a, _)| a).find(|a| same(a, c))).cloned();
        let (mut apart, mut more) = (vec![], vec![]);
        for (c, t) in then {
            match of_first(&c) {
                Some(a) if a != c => apart.push(format!("{} AS {}", crate::text::quoted(&c), crate::text::quoted(&a))),
                Some(_) => {}
                None => more.push((c, t)),
            }
        }
        if !apart.is_empty() {
            match crate::parsed::query(&format!("SELECT * RENAME ({}) FROM (SELECT 1) AS r", apart.join(", "))) {
                Ok(mut q) => {
                    if let SetExpr::Select(s) = &mut *q.body {
                        if let TableFactor::Derived { subquery, .. } = &mut s.from[0].relation {
                            std::mem::swap(&mut *subquery.body, right);
                        }
                    }
                    *right = *q.body;
                    self.changed = true;
                }
                Err(e) => self.refuse(e.into()),
            }
        }
        cols.extend(more);
        Some(cols)
    }

    fn changed(&mut self) { self.changed = true; }

    fn write(&mut self, s: &mut Statement) -> Option<Vec<Col>> { self.statement(s) }

    /// A FROM's subquery sees the items before it with no LATERAL too (`lateral::implicit`).
    fn sees_before(&self) -> bool { true }

    fn named(&mut self, alias: &mut TableAlias) {
        // (`a POSITIONAL JOIN b`, which reads as an alias, is refused by that word: `friendly`)
        if alias.name.quote_style.is_some() || !alias.name.value.eq_ignore_ascii_case("positional") {
            self.fold(&mut alias.name);
        }
        alias.columns.iter_mut().for_each(|c| _ = self.spelt(&mut c.name));
    }

    fn cte(&mut self, alias: &TableAlias, cols: Option<Vec<Col>>) {
        let cols = under(cols.map(names_of), Some(alias));
        self.state.ctes.push((alias.name.value.clone(), cols.map(as_cols)));
    }

    /// A select: its FROM first, then all that reads it; a bare name in an ORDER BY, DISTINCT ON or GROUP BY is the answer's (rule 7).
    fn select(&mut self, s: &mut Select, order: &mut [OrderByExpr]) -> Option<Vec<Col>> {
        let mut from = std::mem::take(&mut s.from);
        let shown = self.sources(&mut from);
        self.apart(&shown);
        self.state.scopes.push(shown.clone());
        let mut items = std::mem::take(&mut s.projection);
        // (a view's measure may be made of its others: `revenue / orders AS MEASURE per_order`)
        let own = self.state.scopes.len() - 1;
        let measures = measures(&items);
        if let Some(cols) = &measures {
            self.state.scopes.insert(own, vec![Rel::answer(cols.clone())]);
        }
        for item in &mut items {
            self.item(item, &shown);
        }
        if measures.is_some() {
            self.state.scopes.remove(own);
        }
        if let Some(into) = &mut s.into {
            self.fresh(&mut into.name);
        }
        // (`FROM t` with no SELECT is its `*`)
        let bare = items.is_empty() && s.flavor == SelectFlavor::FromFirstNoSelect;
        let answer = if bare { columns(&shown) } else { answer_names(&items, &shown) };
        let mut distinct = s.distinct.take();
        let mut group = std::mem::replace(&mut s.group_by, GroupByExpr::All(vec![]));
        if let Some(Distinct::On(keys)) = &mut distinct {
            keys.iter_mut().for_each(|k| self.answered_key(k, &answer));
        }
        if let GroupByExpr::Expressions(keys, _) = &mut group {
            keys.iter_mut().for_each(|k| self.group_key(k, &answer));
        }
        let mut wanted = s.selection.take(); // (an item's name in a WHERE is written out as the item: `friendly`)
        self.reads(&mut wanted);
        // (a name the FROM hasn't may be the answer's: `HAVING n > 1`, `QUALIFY rn = 1`, `ORDER BY q + 0`)
        if let Some(cols) = &answer {
            self.state.scopes.insert(own, vec![Rel::answer(cols.clone())]);
        }
        order.iter_mut().for_each(|o| self.answered_key(&mut o.expr, &answer));
        self.reads(s);
        (s.from, s.projection, s.selection, s.distinct, s.group_by) = (from, items, wanted, distinct, group);
        self.state.scopes.truncate(own);
        answer.map(as_cols)
    }

    fn table(&mut self, f: &mut TableFactor, before: &[Rel]) -> Vec<Rel> {
        // (as written: what the planner is asked for the columns of, where a name needs them)
        let written = match f {
            TableFactor::Table { args: None, .. } => String::new(),
            ref other => crate::text::print(&**other),
        };
        match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                if let Some(a) = alias.as_mut() {
                    self.named(a);
                }
                let (names, cols) = self.relation(name);
                let names = match alias.as_ref() {
                    Some(a) => vec![a.name.value.clone()],
                    None => names,
                };
                vec![Rel::new(names, under(cols, alias.as_ref()))]
            }
            // (`t AT (VERSION => 3)`, read as `pondra_at(t, …)`, and `changes(t)`: a table's own columns, the feed's with more)
            TableFactor::Table { name, alias, args: Some(args), .. } if ["pondra_at", "changes"].iter().any(|f| object(name).eq_ignore_ascii_case(f)) => {
                self.folded(name);
                let feed = object(name) == "changes";
                let (names, mut cols) = match of_table(args) {
                    Some(Expr::Subquery(q)) => (vec![], Scopes::query(self, q).map(names_of)),
                    Some(of) => self.given(of),
                    None => (vec![], None),
                };
                if let Some(a) = alias.as_mut() {
                    self.named(a);
                }
                let names = alias.as_ref().map_or(names, |a| vec![a.name.value.clone()]);
                // (the feed's rows have the table's columns now, its system columns and the feed's own; an older version's may be others)
                cols = match feed {
                    true => cols.map(|c| c.into_iter().chain(crate::text::NAMES.map(String::from)).chain(["_change_type".to_string(), crate::text::CHANGED_BY.to_string()]).collect()),
                    false => None,
                };
                vec![match under(cols, alias.as_ref()) {
                    Some(cols) => Rel::new(names, Some(cols)),
                    None => Rel::new(names, self.told(written)),
                }]
            }
            TableFactor::Pivot { table, aggregate_functions, value_column, value_source, default_on_null, alias } => {
                let of = Scopes::factor(self, table, before);
                self.in_scope(&of, |s| {
                    aggregate_functions.iter_mut().for_each(|e| s.reads(e));
                    s.reads(value_column);
                    s.reads(value_source);
                    s.reads(default_on_null);
                });
                // (its values' columns are what the rows hold)
                let shown = self.made_of(alias, columns(&of));
                vec![self.whole(shown, written)]
            }
            TableFactor::Unpivot { table, value, name, columns: read, alias, .. } => {
                let of = Scopes::factor(self, table, before);
                self.in_scope(&of, |s| read.iter_mut().for_each(|e| s.reads(e)));
                if let Expr::Identifier(i) = value {
                    self.spelt(i);
                }
                self.spelt(name);
                let gone: Vec<String> = read.iter().filter_map(|e| if let Expr::Identifier(i) = &e.expr { Some(ident(i)) } else { None }).collect();
                let made = [Some(ident(name)), if let Expr::Identifier(i) = value { Some(ident(i)) } else { None }];
                let plain = gone.len() == read.len() && made.iter().all(Option::is_some);
                let cols = columns(&of).map(|c| c.into_iter().filter(|c| !gone.contains(c)).chain(made.into_iter().flatten()).collect());
                let shown = self.made_of(alias, cols);
                vec![if plain { shown } else { self.whole(shown, written) }]
            }
            TableFactor::MatchRecognize { table, partition_by, order_by, measures, rows_per_match, pattern, symbols, alias, .. } => {
                let of = Scopes::factor(self, table, before);
                // (a symbol names the rows it matched, each with the input's columns; one the pattern has alone matches any row)
                let words = crate::text::print(pattern);
                let words = crate::text::tokens(&words);
                let words = words.iter().flat_map(|t| t.solid()).filter_map(|s| match s.token {
                    Token::Word(w) => Some(ident(&Ident { quote_style: w.quote_style, ..Ident::new(w.value.clone()) })),
                    _ => None,
                });
                let mut named: Vec<String> = words.chain(symbols.iter().map(|s| ident(&s.symbol))).collect();
                named.sort();
                named.dedup();
                let rows = named.into_iter().map(|s| Rel::new(vec![s], columns(&of))).collect::<Vec<_>>();
                self.in_scope(&rows, |s| {
                    s.in_scope(&of, |s| {
                        partition_by.iter_mut().for_each(|e| s.reads(e));
                        order_by.iter_mut().for_each(|e| s.reads(e));
                        measures.iter_mut().for_each(|m| s.reads(&mut m.expr));
                        symbols.iter_mut().for_each(|d| s.reads(&mut d.definition));
                    });
                });
                let made: Vec<String> = measures.iter_mut().map(|m| self.spelt(&mut m.alias)).collect();
                // (a match's one row has its partition's columns alone beside the measures)
                let parts: Vec<String> = partition_by.iter().filter_map(|e| crate::text::column_of(e)).map(ident).collect();
                let (kept, plain) = match rows_per_match {
                    Some(RowsPerMatch::AllRows(_)) => (columns(&of), true),
                    _ => (Some(parts.clone()), parts.len() == partition_by.len()),
                };
                let shown = self.made_of(alias, kept.map(|c| [c, made].concat()));
                vec![if plain { shown } else { self.whole(shown, written) }]
            }
            other => {
                let mut sets = matches!(other, TableFactor::UNNEST { .. });
                if let TableFactor::Table { name, .. } | TableFactor::Function { name, .. } = other {
                    self.folded(name);
                    let name = object(name);
                    sets = SETS.contains(&name.as_str()) || crate::pg_json_sets::is_set_name(&name);
                }
                // (a function's arguments read the items before it)
                self.in_scope(before, |s| s.reads(other));
                let alias = match other {
                    TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } | TableFactor::TableFunction { alias, .. } => alias.as_mut(),
                    _ => None,
                };
                let names = alias.map(|a| {
                    self.named(a);
                    (a.name.value.clone(), under(None, Some(&*a)))
                });
                let (name, cols) = names.map_or((None, None), |(n, c)| (Some(n), c));
                let cols = match (cols, sets) {
                    (Some(cols), _) => Some(cols),
                    // (one that gives a value a row, or keys and values: whatever its arguments are, a column of a row before it too)
                    (None, true) => Some(["key", "value", "ordinality"].map(String::from).into_iter().chain(name.clone()).collect()),
                    (None, false) => self.told(written),
                };
                vec![Rel::new(name.into_iter().collect(), cols)]
            }
        }
    }

    fn derived(&mut self, alias: Option<&TableAlias>, cols: Option<Vec<Col>>) -> Rel {
        Rel::new(alias.map_or_else(Vec::new, |a| vec![a.name.value.clone()]), under(cols.map(names_of), alias))
    }

    fn nested(&mut self, alias: &TableAlias, shown: Vec<Rel>) -> Rel { Rel::new(vec![alias.name.value.clone()], under(columns(&shown), Some(alias))) }

    /// What two sides show once joined: both, after the columns that a join by names makes one of two. An ON sees both sides (rule 6).
    fn join(&mut self, left: Vec<Rel>, mut right: Vec<Rel>, j: &mut Join) -> Vec<Rel> {
        let both = [&left[..], &right[..]].concat();
        if let JoinOperator::AsOf { match_condition, .. } = &mut j.join_operator {
            self.in_scope(&both, |s| s.reads(match_condition));
        }
        let constraint = match &mut j.join_operator {
            JoinOperator::AsOf { constraint, .. } => Some(constraint),
            other => constraint_mut(other),
        };
        let (shared, apart) = match constraint {
            Some(JoinConstraint::On(e)) => {
                self.in_scope(&both, |s| s.reads(e));
                Default::default()
            }
            Some(JoinConstraint::Using(names)) => self.using(&left, &right, names),
            Some(JoinConstraint::Natural) => self.natural(&left, &right),
            _ => Default::default(),
        };
        if !apart.is_empty() {
            if let Err(e) = self.spell_as(&mut j.relation, &left, &mut right, &apart) {
                self.refuse(e);
            }
        }
        let mut shown = [left, right].concat();
        if !shared.is_empty() {
            for rel in &mut shown {
                let own: Vec<String> = shared.iter().filter(|s| rel.columns.iter().flatten().any(|c| c == *s)).cloned().collect();
                rel.shared.extend(own);
            }
            shown.insert(0, Rel::new(vec![], Some(shared)));
        }
        shown
    }
}

impl crate::friendly::Names for Names<'_> {
    fn means(&mut self, name: &Ident) -> Option<Expr> {
        let mut i = name.clone();
        self.bare(&mut i);
        (i != *name).then(|| Expr::Identifier(i))
    }

    fn query(&mut self, q: &mut Query) { Scopes::query(self, q); }

    fn path(&mut self, parts: &mut [Ident]) -> bool {
        self.qualified(parts);
        true
    }
}

/// The functions beside `pg_json_sets`' whose rows in a FROM are one value each.
const SETS: [&str; 7] = ["generate_series", "range", "unnest", "string_to_table", "regexp_split_to_table", "regexp_matches", "generate_subscripts"];

/// The first argument of a call that reads a table: its name, or a query.
fn of_table(args: &mut TableFunctionArgs) -> Option<&mut Expr> {
    match args.args.first_mut()? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Subquery(_)) => Some(e),
        _ => None,
    }
}

/// What `name` is among one scope's relations' columns: in quotes, its exact spelling first within one relation; two spellings
/// otherwise are `Two`. A relation whose columns aren't known, with no such column, makes it `Unsure`.
fn one(rels: &[Rel], name: &Ident) -> Found {
    let mut hits: Vec<(usize, &str)> = vec![];
    let mut unsure = false;
    for (r, rel) in rels.iter().enumerate() {
        match &rel.columns {
            Some(cols) => hits.extend(cols.iter().filter(|c| same(c, &name.value)).map(|c| (r, c.as_str()))),
            None => unsure = true,
        }
        unsure |= rel.more;
    }
    let Some(&(first, spelt)) = hits.first() else { return if unsure { Found::Unsure } else { Found::No } };
    if hits.iter().all(|(_, c)| *c == spelt) {
        return Found::As(spelt.to_string());
    }
    let one_rel = hits.iter().all(|(r, _)| *r == first);
    match hits.iter().find(|(_, c)| *c == name.value) {
        Some((_, c)) if one_rel && name.quote_style.is_some() => Found::As(c.to_string()),
        _ => Found::Two,
    }
}

/// Whether two names are the same in lower case.
pub(crate) fn same(a: &str, b: &str) -> bool { a.to_lowercase() == b.to_lowercase() }

/// Whether a relation's names end with `parts`, the same in lower case.
fn ends_with(names: &[String], parts: &[Ident]) -> bool { names.len() >= parts.len() && names[names.len() - parts.len()..].iter().zip(parts).all(|(a, b)| same(a, &b.value)) }

/// The refusal of a name that a query around this one has, and that `of`, whose columns aren't known here, may have too.
fn either(name: &str, of: &str) -> anyhow::Error {
    let of = if of.is_empty() { "a relation here" } else { of };
    crate::codes::coded("42702", format!("column reference \"{name}\" is ambiguous: a query around this one has it, and the columns of {of} aren't known here: write its table's name before it"))
}

fn ambiguous(name: &str) -> anyhow::Error { crate::codes::coded("42702", format!("column reference \"{name}\" is ambiguous")) }

/// The name a relation's join shows on one side, for the ON a USING name needs.
fn label(rels: &[Rel]) -> String { rels.iter().map(|r| r.names.join(".")).find(|n| !n.is_empty()).unwrap_or_default() }

/// A relation's columns under `alias`, whose columns take the place of the first ones (`renamed`).
fn under(cols: Option<Vec<String>>, alias: Option<&TableAlias>) -> Option<Vec<String>> {
    renamed(cols, alias.map_or_else(Vec::new, |a| a.columns.iter().map(|c| c.name.value.clone()).collect()))
}

/// `cols` with `names` in the place of the first ones; where none are known, the names, if there are any.
fn renamed(cols: Option<Vec<String>>, names: Vec<String>) -> Option<Vec<String>> {
    match cols {
        None => (!names.is_empty()).then_some(names),
        Some(cols) => {
            let rest = cols.into_iter().skip(names.len()).collect::<Vec<_>>();
            Some([names, rest].concat())
        }
    }
}

/// The columns a bare `*` over some relations shows, in their order; None where one's aren't known.
fn columns(rels: &[Rel]) -> Option<Vec<String>> {
    let own = |r: &Rel| Some(r.columns.as_ref()?.iter().filter(|c| !r.shared.contains(c)).cloned().collect::<Vec<_>>());
    rels.iter().map(own).collect::<Option<Vec<_>>>().map(|c| c.concat())
}

fn names_of(cols: Vec<Col>) -> Vec<String> { cols.into_iter().map(|(n, _)| n).collect() }

fn as_cols(names: Vec<String>) -> Vec<Col> { names.into_iter().map(|n| (n, String::new())).collect() }

/// An output's name without what a `WITH (…)` after it says of it, which its alias carries (`about::INLINE`).
fn said_apart(alias: &Ident) -> &str { alias.value.split_once(crate::about::INLINE).map_or(&alias.value, |(name, _)| name) }

/// The names of the measures a view's select makes, or none.
fn measures(items: &[SelectItem]) -> Option<Vec<String>> {
    let name = |i: &SelectItem| match i {
        SelectItem::ExprWithAlias { alias, .. } => said_apart(alias).strip_prefix(crate::measure_views::MARK).map(String::from),
        _ => None,
    };
    Some(items.iter().filter_map(name).collect::<Vec<_>>()).filter(|m| !m.is_empty())
}

/// What a query's columns are called: an AS, a column's stored name, a cast's column's name, a star's columns (which its options
/// take out and rename). "" for anything else; None once a star is over a relation whose columns aren't known.
fn answer_names(items: &[SelectItem], shown: &[Rel]) -> Option<Vec<String>> {
    let mut out = vec![];
    for item in items {
        match item {
            SelectItem::UnnamedExpr(e) if several(e) => return None,
            SelectItem::UnnamedExpr(e) => out.push(name_of(e)),
            SelectItem::ExprWithAlias { alias, .. } => out.push(said_apart(alias).to_string()),
            SelectItem::Wildcard(o) => out.extend(starred(columns(shown)?, o)),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), o) => {
                let parts: Vec<Ident> = name.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                let cols = shown.iter().find(|r| ends_with(&r.names, &parts))?.columns.clone()?;
                out.extend(starred(cols, o));
            }
            _ => out.push(String::new()),
        }
    }
    Some(out)
}

/// Whether an item is one for each column that a `COLUMNS(…)` in it matches.
fn several(e: &Expr) -> bool {
    !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Value(_))
        && crate::walk::visit_expressions(e, |e| match e {
            Expr::Function(f) if object(&f.name).eq_ignore_ascii_case("columns") => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        })
        .is_break()
}

/// The name a projection item is called by: a column's (stored) name, a cast's column's, a call's function's; "" for an expression.
fn name_of(e: &Expr) -> String {
    match e {
        Expr::Function(f) => f.name.0.last().and_then(|p| p.as_ident()).map_or_else(String::new, |i| i.value.to_lowercase()),
        Expr::Identifier(i) => ident(i),
        Expr::CompoundIdentifier(parts) => parts.last().map_or_else(String::new, ident),
        Expr::Cast { expr, .. } => name_of(expr),
        _ => String::new(),
    }
}

/// The columns a star gives, once its EXCLUDE and EXCEPT have left some out and its RENAME has renamed some.
fn starred(mut cols: Vec<String>, o: &WildcardAdditionalOptions) -> Vec<String> {
    let mut left_out: Vec<String> = match &o.opt_exclude {
        Some(ExcludeSelectItem::Single(n)) => words(n),
        Some(ExcludeSelectItem::Multiple(ns)) => ns.iter().flat_map(words).collect(),
        None => vec![],
    };
    if let Some(e) = &o.opt_except {
        left_out.push(e.first_element.value.clone());
        left_out.extend(e.additional_elements.iter().map(|i| i.value.clone()));
    }
    cols.retain(|c| !left_out.iter().any(|l| same(l, c)));
    let renames: Vec<(String, String)> = match &o.opt_rename {
        Some(RenameSelectItem::Single(p)) => vec![(p.ident.value.clone(), p.alias.value.clone())],
        Some(RenameSelectItem::Multiple(ps)) => ps.iter().map(|p| (p.ident.value.clone(), p.alias.value.clone())).collect(),
        None => vec![],
    };
    for c in &mut cols {
        if let Some((_, new)) = renames.iter().find(|(old, _)| same(old, c.as_str())) {
            *c = new.clone();
        }
    }
    cols
}

/// The words of a name: its identifiers' values.
fn words(n: &ObjectName) -> Vec<String> { n.0.iter().filter_map(|p| p.as_ident()).map(|i| i.value.clone()).collect() }

#[cfg(test)]
mod tests {
    use super::*;

    /// The fixtures: `Orders`, `Customers`, `sales.orders`, `x("Id", N)`, `y("ID", M)`, and the lower-case `lower(p, q)`.
    pub(super) fn known() -> Known {
        let stored = |parts: &[&str], cols: &[&str]| Stored { parts: parts.iter().map(|p| p.to_string()).collect(), columns: Some(cols.iter().map(|c| c.to_string()).collect()) };
        let relations = [
            ("orders", stored(&["public", "Orders"], &["OrderID", "CustomerID", "Total"])),
            ("customers", stored(&["public", "Customers"], &["CustomerID", "Name", "id", "Items"])),
            ("public.orders", stored(&["public", "Orders"], &["OrderID", "CustomerID", "Total"])),
            ("sales.orders", stored(&["sales", "Orders"], &["OrderID", "CustomerID", "Total"])),
            ("other.orders", stored(&["other", "public", "Orders"], &["OrderID", "Total"])),
            ("x", stored(&["x"], &["Id", "N"])),
            ("y", stored(&["y"], &["ID", "M"])),
            ("lower", stored(&["lower"], &["p", "q"])),
            ("a.x", stored(&["a", "x"], &["Id", "N"])),
            ("b.x", stored(&["b", "x"], &["ID", "M"])),
            ("b.y", stored(&["b", "y"], &["ID", "M"])),
            ("twice", stored(&["twice"], &["Id", "ID"])),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let rules = [("orders", vec!["Orders_pkey".to_string(), "low".to_string()])].map(|(t, r)| (t.to_string(), r)).into();
        Known { relations, rules, schemas: vec!["public".into(), "sales".into(), "Crm".into()], told: HashMap::new() }
    }

    /// `sql` with its names written, as it prints; whether any changed.
    pub(super) fn written_of(sql: &str) -> Result<(String, bool)> {
        let mut stmt = crate::pg_trace::one(sql).unwrap_or_else(|| panic!("{sql}: a statement"));
        let changed = written(&mut stmt, &known())?;
        Ok((crate::text::sql(&stmt), changed))
    }

    #[test]
    fn names_are_written_as_they_are_stored() {
        let mut apart = vec![];
        for (sql, want) in [
            // a relation (rule 1)
            ("SELECT * FROM orders", r#"SELECT * FROM "Orders""#),
            ("SELECT * FROM sales.orders", r#"SELECT * FROM sales."Orders""#),
            ("SELECT 1 FROM nope", "SELECT 1 FROM nope"),
            ("SELECT 1 FROM crm.Nope", r#"SELECT 1 FROM "Crm".nope"#),
            ("FROM orders", r#"FROM "Orders""#),
            // (another database's `public`, by its two parts)
            ("SELECT total FROM other.ORDERS", r#"SELECT "Total" FROM other."Orders""#),
            ("SELECT Total FROM (FROM orders) O", r#"SELECT "Total" FROM (FROM "Orders") o"#),
            ("SELECT * FROM Orders AS o", r#"SELECT * FROM "Orders" AS o"#),
            ("WITH Orders AS (SELECT * FROM orders) SELECT * FROM orders", r#"WITH orders AS (SELECT * FROM "Orders") SELECT * FROM orders"#),
            ("WITH RECURSIVE Nums(N) AS (SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 3) SELECT N FROM Nums", r#"WITH RECURSIVE nums ("N") AS (SELECT 1 UNION ALL SELECT "N" + 1 FROM nums WHERE "N" < 3) SELECT "N" FROM nums"#),
            ("SELECT A FROM generate_series(1, 3) AS G(A)", r#"SELECT "A" FROM generate_series(1, 3) AS g ("A")"#),
            ("SELECT 1 FROM Orders, generate_series(1, Total) AS g(v)", r#"SELECT 1 FROM "Orders", generate_series(1, "Total") AS g (v)"#),
            ("SELECT * FROM Orders WHERE EXISTS (SELECT 1 FROM read_csv('f.csv') WHERE amount > 5)", r#"SELECT * FROM "Orders" WHERE EXISTS (SELECT 1 FROM read_csv('f.csv') WHERE amount > 5)"#),
            ("SELECT Name FROM Customers AS c WHERE EXISTS (SELECT 1 FROM orders WHERE customerid = c.customerid)", r#"SELECT "Name" FROM "Customers" AS c WHERE EXISTS (SELECT 1 FROM "Orders" WHERE "CustomerID" = c."CustomerID")"#),
            ("SELECT Total FROM Orders AS o, LATERAL (SELECT Name FROM Customers WHERE CustomerID = o.customerid) AS c", r#"SELECT "Total" FROM "Orders" AS o, LATERAL (SELECT "Name" FROM "Customers" WHERE "CustomerID" = o."CustomerID") AS c"#),
            ("SELECT K FROM Generate_Series(1, 3) AS k", "SELECT k FROM generate_series(1, 3) AS k"),
            ("SELECT * EXCLUDE (K), SUM(X.S.F) OVER W FROM Read_Csv('f') AS X WINDOW w AS (ORDER BY N)", "SELECT * EXCLUDE (k), sum(x.s.f) OVER w FROM read_csv('f') AS x WINDOW w AS (ORDER BY n)"),
            ("SELECT O.total FROM Orders AS o, (SELECT Name FROM Customers WHERE CustomerID = O.customerid) AS C", r#"SELECT o."Total" FROM "Orders" AS o, (SELECT "Name" FROM "Customers" WHERE "CustomerID" = o."CustomerID") AS c"#),
            ("SELECT total FROM ORDERS AT (VERSION => 3)", r#"SELECT "Total" FROM pondra_at("Orders", version => 3) AS orders"#),
            ("SELECT O.total, _VERSION FROM Changes(orders) AS O", r#"SELECT o."Total", _version FROM changes("Orders") AS o"#),
            // a join by names, the right side's spelled as the left's (rule 6)
            ("SELECT id, y.id FROM x JOIN y USING (ID)", r#"SELECT "Id", y."Id" FROM x JOIN (SELECT * RENAME ("ID" AS "Id") FROM y) AS "y" USING("Id")"#),
            ("SELECT m FROM x AS a NATURAL LEFT JOIN y AS B", r#"SELECT "M" FROM x AS a NATURAL LEFT JOIN (SELECT * RENAME ("ID" AS "Id") FROM y AS b) AS "b""#),
            ("SELECT total AS Id FROM Orders ORDER BY (ID)", r#"SELECT "Total" AS "Id" FROM "Orders" ORDER BY ("Id")"#),
            // a bare column (rule 2)
            ("SELECT customerid FROM Orders", r#"SELECT "CustomerID" FROM "Orders""#),
            ("SELECT CUSTOMERID FROM Orders", r#"SELECT "CustomerID" FROM "Orders""#),
            ("SELECT \"Name\" FROM Customers", r#"SELECT "Name" FROM "Customers""#),
            ("SELECT n FROM x AS a, x AS b", r#"SELECT "N" FROM x AS a, x AS b"#),
            ("SELECT total FROM nope", "SELECT total FROM nope"),
            ("SELECT to_json(O) FROM Orders AS O", r#"SELECT to_json(o) FROM "Orders" AS o"#),
            // a lambda's parameter, a named argument and a type are never touched, a function's name is in lower case (rule 10)
            ("SELECT list_transform(items, x -> x + 1) FROM Customers", r#"SELECT list_transform("Items", x -> x + 1) FROM "Customers""#),
            ("SELECT Upper(Name) FROM Customers", r#"SELECT upper("Name") FROM "Customers""#),
            ("SELECT round(Total, scale => 2) FROM Orders", r#"SELECT round("Total", scale => 2) FROM "Orders""#),
            ("SELECT CAST(total AS BIGINT) FROM Orders", r#"SELECT CAST("Total" AS BIGINT) FROM "Orders""#),
            ("SELECT Total FROM Orders WINDOW w AS (PARTITION BY customerid)", r#"SELECT "Total" FROM "Orders" WINDOW w AS (PARTITION BY "CustomerID")"#),
            ("SELECT row_number() OVER (PARTITION BY customerid) FROM Orders", r#"SELECT row_number() OVER (PARTITION BY "CustomerID") FROM "Orders""#),
            // a qualified name (rule 3)
            ("SELECT o.customerid FROM Orders o", r#"SELECT o."CustomerID" FROM "Orders" o"#),
            ("SELECT sales.orders.total FROM sales.orders", r#"SELECT sales."Orders"."Total" FROM sales."Orders""#),
            ("SELECT o.nope FROM Orders o", "SELECT o.nope FROM \"Orders\" o"),
            ("SELECT customerid.foo FROM Orders", r#"SELECT "CustomerID".foo FROM "Orders""#),
            ("SELECT c.name FROM Customers AS c", r#"SELECT c."Name" FROM "Customers" AS c"#),
            ("SELECT o.user FROM Orders AS o", r#"SELECT o.user FROM "Orders" AS o"#),
            // a struct's field is no name (rule 3, and the walk's fields)
            ("SELECT Items.CustomerID FROM Customers", r#"SELECT "Items".customerid FROM "Customers""#),
            ("SELECT Items[1].customerid FROM Customers", r#"SELECT "Items"[1].customerid FROM "Customers""#),
            ("SELECT C.items[1].Name FROM Customers AS c", r#"SELECT c."Items"[1].name FROM "Customers" AS c"#),
            ("SELECT items[TOTAL].Name FROM Customers, Orders", r#"SELECT "Items"["Total"].name FROM "Customers", "Orders""#),
            // a relation's name goes before a column's, in any scope
            ("SELECT total.total, Total.total[1] FROM Orders AS total", r#"SELECT total."Total", total."Total"[1] FROM "Orders" AS total"#),
            ("SELECT 1 FROM x AS n WHERE EXISTS (SELECT 1 FROM x AS b WHERE n.n = b.n)", r#"SELECT 1 FROM x AS n WHERE EXISTS (SELECT 1 FROM x AS b WHERE n."N" = b."N")"#),
            // two spellings in one relation: the exact one
            (r#"SELECT "ID", t."Id" FROM twice AS t"#, r#"SELECT "ID", t."Id" FROM twice AS t"#),
            // a star and its qualifier (rule 4)
            ("SELECT Orders.* FROM Orders", r#"SELECT "Orders".* FROM "Orders""#),
            ("SELECT count(o.*) FROM Orders o", r#"SELECT count(o.*) FROM "Orders" o"#),
            ("SELECT * EXCLUDE (total) FROM Orders", r#"SELECT * EXCLUDE ("Total") FROM "Orders""#),
            ("SELECT * REPLACE (total / 2 AS total) FROM Orders", r#"SELECT * REPLACE ("Total" / 2 AS "Total") FROM "Orders""#),
            ("SELECT * RENAME total AS amount FROM Orders", r#"SELECT * RENAME "Total" AS amount FROM "Orders""#),
            // a new column keeps its spelling, a FROM's alias is in lower case, as nothing shows it (rule 5)
            ("SELECT Total AS Amount FROM Orders", r#"SELECT "Total" AS "Amount" FROM "Orders""#),
            ("SELECT 1 FROM Orders AS Ord", r#"SELECT 1 FROM "Orders" AS ord"#),
            // a join (rule 6)
            ("SELECT * FROM Orders JOIN Customers ON customerid = CustomerID", r#"SELECT * FROM "Orders" JOIN "Customers" ON "CustomerID" = "CustomerID""#),
            ("SELECT 1 FROM Orders AS o JOIN Customers AS c ON o.customerid = c.customerid", r#"SELECT 1 FROM "Orders" AS o JOIN "Customers" AS c ON o."CustomerID" = c."CustomerID""#),
            ("SELECT * FROM Orders JOIN Customers USING (customerid)", r#"SELECT * FROM "Orders" JOIN "Customers" USING("CustomerID")"#),
            ("SELECT * FROM Orders NATURAL JOIN Customers", r#"SELECT * FROM "Orders" NATURAL JOIN "Customers""#),
            ("SELECT customerid, o.customerid FROM Orders o JOIN Customers c USING (customerid)", r#"SELECT "CustomerID", o."CustomerID" FROM "Orders" o JOIN "Customers" c USING("CustomerID")"#),
            // (the shared column once, and first: the second of an alias's names is OrderID's)
            ("SELECT b FROM (SELECT * FROM Orders JOIN Customers USING (customerid)) AS j(A, B, C)", r#"SELECT "B" FROM (SELECT * FROM "Orders" JOIN "Customers" USING("CustomerID")) AS j ("A", "B", "C")"#),
            ("SELECT total FROM (SELECT * FROM Orders NATURAL JOIN Customers) AS j(a, b)", r#"SELECT "Total" FROM (SELECT * FROM "Orders" NATURAL JOIN "Customers") AS j (a, b)"#),
            // two tables of one name in two schemas are apart
            ("SELECT 1 FROM public.orders, sales.orders WHERE public.orders.total = Sales.Orders.total", r#"SELECT 1 FROM public."Orders", sales."Orders" WHERE public."Orders"."Total" = sales."Orders"."Total""#),
            // ORDER BY, DISTINCT ON, GROUP BY (rule 7), a query's answer (rule 8)
            ("WITH q AS (SELECT P, Q FROM lower) SELECT P FROM q ORDER BY P", "WITH q AS (SELECT p, q FROM lower) SELECT p FROM q ORDER BY p"),
            ("SELECT id FROM (SELECT ID FROM Customers) AS c", r#"SELECT id FROM (SELECT id FROM "Customers") AS c"#),
            ("SELECT -Total AS TOTAL FROM Orders ORDER BY total + 1", r#"SELECT -"Total" AS "TOTAL" FROM "Orders" ORDER BY "Total" + 1"#),
            ("SELECT Total AS TOTAL FROM Orders ORDER BY total", r#"SELECT "Total" AS "TOTAL" FROM "Orders" ORDER BY "TOTAL""#),
            ("SELECT OrderID FROM Orders ORDER BY total", r#"SELECT "OrderID" FROM "Orders" ORDER BY "Total""#),
            // of two aliases the exact one
            (r#"SELECT p AS "Low", q AS "low" FROM lower ORDER BY "low""#, r#"SELECT p AS "Low", q AS "low" FROM lower ORDER BY "low""#),
            // a union by name: the right side's names as the left's
            ("SELECT Id, N FROM x UNION ALL BY NAME SELECT ID, M FROM y ORDER BY id, m", r#"SELECT "Id", "N" FROM x UNION ALL BY NAME SELECT * RENAME ("ID" AS "Id") FROM (SELECT "ID", "M" FROM y) AS r ORDER BY "Id", "M""#),
            // an item's own name inside an expression, where the FROM has none
            ("SELECT Total AS T, count(*) AS N FROM Orders GROUP BY t HAVING n > 1 ORDER BY t + 1", r#"SELECT "Total" AS "T", count(*) AS "N" FROM "Orders" GROUP BY "T" HAVING "N" > 1 ORDER BY "T" + 1"#),
            // a measure made of the others
            (r#"SELECT p, sum(p) AS "pondra_measure:Revenue", count(*) AS "pondra_measure:n", revenue / N AS "pondra_measure:per" FROM lower"#, r#"SELECT p, sum(p) AS "pondra_measure:Revenue", count(*) AS "pondra_measure:n", "Revenue" / n AS "pondra_measure:per" FROM lower"#),
            // (and of one that says something of itself, `WITH (private = true)`)
            (r#"SELECT p, sum(p) AS "pondra_measure:Revenue pondra_about:{}", revenue / 2 AS "pondra_measure:half" FROM lower"#, r#"SELECT p, sum(p) AS "pondra_measure:Revenue pondra_about:{}", "Revenue" / 2 AS "pondra_measure:half" FROM lower"#),
            ("SELECT p AS Best FROM lower WHERE best > 1", r#"SELECT p AS "Best" FROM lower WHERE best > 1"#),
            ("SELECT p, count(*) AS Q FROM lower GROUP BY p HAVING q > 1", r#"SELECT p, count(*) AS "Q" FROM lower GROUP BY p HAVING q > 1"#),
            ("SELECT customerid AS total, Total FROM Orders GROUP BY total", r#"SELECT "CustomerID" AS total, "Total" FROM "Orders" GROUP BY "Total""#),
            ("SELECT DISTINCT ON (customerid) customerid FROM Orders", r#"SELECT DISTINCT ON ("CustomerID") "CustomerID" FROM "Orders""#),
            ("SELECT Total FROM Orders WHERE total > 1", r#"SELECT "Total" FROM "Orders" WHERE "Total" > 1"#),
            ("SELECT OrderID FROM Orders UNION SELECT CustomerID FROM Customers ORDER BY orderid", r#"SELECT "OrderID" FROM "Orders" UNION SELECT "CustomerID" FROM "Customers" ORDER BY "OrderID""#),
            ("SELECT customerid::text FROM Orders UNION SELECT Name FROM Customers ORDER BY customerid", r#"SELECT "CustomerID"::TEXT FROM "Orders" UNION SELECT "Name" FROM "Customers" ORDER BY "CustomerID""#),
        ] {
            let (got, _) = written_of(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            if got != want {
                apart.push(format!("{sql}\n  {got}\n  {want}"));
            }
        }
        assert!(apart.is_empty(), "{}", apart.join("\n"));
    }

    #[test]
    fn a_name_that_cannot_be_written_is_refused_by_its_sqlstate() {
        for (sql, code) in [
            // two relations with two spellings (rule 2)
            ("SELECT id FROM x, y", "42702"),
            ("SELECT id FROM x JOIN y ON TRUE", "42702"),
            ("SELECT id FROM twice", "42702"),
            ("SELECT t.id FROM twice AS t", "42702"),
            // a relation named twice in one FROM (rule 5)
            (r#"SELECT 1 FROM Customers AS c, Orders AS "C""#, "42712"),
            (r#"SELECT 1 FROM Orders AS "O" JOIN Orders AS o ON TRUE"#, "42712"),
            // a USING name spelled apart by one of two tables (rule 6)
            ("SELECT * FROM Orders CROSS JOIN x JOIN (y JOIN lower ON TRUE) USING (id)", "0A000"),
            // (and by one of two tables of one name, which its subquery could not have; or named by its schema)
            ("SELECT * FROM a.x JOIN b.x USING (id)", "0A000"),
            ("SELECT b.y.m FROM a.x JOIN b.y USING (id)", "0A000"),
            // two of a subquery's columns that differ by case alone
            ("SELECT id FROM (SELECT 1 AS id, 2 AS Id) AS q", "42702"),
            // two aliases, and neither is the exact one
            (r#"SELECT p AS "Low", q AS "low" FROM lower ORDER BY "LOW""#, "42702"),
            // a relation whose columns nobody knows: a name that a query around it has too, and a join by all names
            ("SELECT n FROM x WHERE n IN (SELECT N FROM read_csv('f.csv'))", "42702"),
            ("SELECT * FROM Orders WHERE EXISTS (SELECT 1 FROM read_csv('f.csv') WHERE total > 5)", "42702"),
            ("SELECT * FROM x NATURAL JOIN read_csv('f.csv')", "0A000"),
            // two relations that one name names
            ("SELECT orders.total FROM public.orders, sales.orders", "42P09"),
            // a pipe operator, not written yet (rule 9)
            ("SELECT total FROM Orders |> WHERE total > 1", "0A000"),
        ] {
            let e = written_of(sql).err().unwrap_or_else(|| panic!("{sql}: refused"));
            assert_eq!(crate::codes::of(&e), code, "{sql}");
        }
    }

    #[test]
    fn lower_case_names_over_lower_case_tables_say_false() {
        let (_, changed) = written_of("SELECT p, q FROM lower WHERE p > 1").unwrap();
        assert!(!changed);
    }
}
