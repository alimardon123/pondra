//! UPDATE, DELETE and MERGE: rows that change (ADR-020).
//!
//! An append table's rows change by version. A new version keeps its row's `_row_id` and goes
//! into the table like any new row; the version it replaces goes into `{t}$deleted` (the table's
//! own, never listed), and reads leave out every row whose (`_row_id`, `_version`) is there
//! (`query::Pruned`). A keyed table's change is what it always was, an upsert: new versions, and
//! delete markers, keeping their rows' `_row_id`.
//!
//! The leader carries out a change under the lake's lock, from one snapshot of the lake, in one
//! commit: the new versions, the old ones, and what views derive from them. So a change applies
//! once (its job id), all or nothing, and streams like any other write.
use crate::rights::Privilege;
use crate::rules::Expected;
use crate::log::{Append, Outcome, Sequencer, Src};
use crate::store::*;
use crate::sys;
use crate::text::ROW_ID;
use anyhow::{bail, ensure, Context, Result};
use futures::StreamExt;
use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::{collections::BTreeMap, sync::Arc};

/// `MERGE INTO t [AS a] USING s ON … WHEN …`, as SQL pieces. Postgres's `UPDATE … FROM`,
/// `DELETE … USING` and `INSERT … ON CONFLICT` are carried out as one too (`write::parse`).
pub struct Merge {
    pub sql: String,    // the statement as written
    pub target: String, // as SQL names it (`text::object`)
    alias: String,
    source: String, // the table or subquery, with its alias, as written
    on: String,
    clauses: Vec<Clause>,
    semi: bool, // DELETE … USING: a row matching several source rows is deleted once, not refused
    own: Option<String>, // what its source's rows go by, where it reads nothing but itself (`rules::rows::constant_source`)
    upsert: Option<Upsert>, // INSERT … ON CONFLICT: its clauses once the table's columns are known
}

/// `INSERT INTO t [(columns)] query ON CONFLICT [(on) | ON CONSTRAINT constraint] DO NOTHING | DO UPDATE SET … [WHERE …]`.
pub struct Upsert {
    pub columns: Vec<String>,                               // none: the table's, in order
    pub query: String,                                      // the rows
    pub parsed: Box<ast::Query>,                            // `query` as parsed (`write::parse`'s tree): every look takes it, none parses `query` again
    pub rows: Option<(usize, usize)>, // its rows' width and how many, when `query` is VALUES that read nothing but themselves (`rules::rows::constant_rows`)
    pub on: Vec<String>,                                    // none: the constraint's, else the table's key (`Upsert::on`)
    pub constraint: Option<String>,                         // the constraint a conflict is on, by its name
    pub update: Option<(Vec<(String, String)>, Option<String>)>, // DO UPDATE's column = expression, WHERE (None: DO NOTHING)
}

struct Clause {
    kind: Kind,
    when: Option<String>,
    action: Action,
}

#[derive(PartialEq, Clone, Copy)]
enum Kind {
    Matched,
    NotMatched,         // a source row no target row matches
    NotMatchedBySource, // a target row no source row matches
}

enum Action {
    Update(Vec<(String, String)>), // column = expression
    Delete,
    Insert(Vec<String>, Vec<String>), // columns (none: all, in order), values
}

impl Merge {
    /// What it fills its target's columns from, for column lineage (`column_lineage::writes_of`): an upsert's query and what
    /// its DO UPDATE sets; and each value a MERGE's clause sets or inserts, over the rows that clause reads.
    pub(crate) fn fed_from(&self) -> Vec<crate::column_lineage::Write> {
        use crate::column_lineage::Write;
        let mine = format!("{} AS {}", crate::text::sql_name(&self.target), crate::text::quoted(&self.alias));
        let sets = |set: &[(String, String)], from: &str, also: &[&str]| {
            let (into, values): (Vec<String>, Vec<String>) = set.iter().cloned().unzip();
            Write::of_values(&self.target, &into, &values, from, &[&[self.alias.as_str()], also].concat())
        };
        if let Some(u) = &self.upsert {
            let rows = crate::text::mentions(&u.query, "from").then(|| Write { target: self.target.clone(), query: u.query.clone(), into: u.columns.clone(), excluded: None });
            // (rows of VALUES come from no column: one says their types, and the statement is known by it, however many it has)
            let one = match (&rows, crate::rules::rows::values_of(&u.parsed).and_then(|v| v.rows.first())) {
                (None, Some(row)) => format!("VALUES ({})", row.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")),
                _ => u.query.clone(),
            };
            let updated = u.update.as_ref().and_then(|(set, _)| sets(set, &mine, &["excluded"]));
            return rows.into_iter().chain(updated.map(|w| Write { excluded: Some((one, u.columns.clone())), ..w })).collect();
        }
        self.clauses.iter().filter_map(|c| match (&c.action, c.kind) {
            (Action::Update(set), Kind::NotMatchedBySource) => sets(set, &mine, &[]),
            (Action::Update(set), _) => sets(set, &format!("{mine} CROSS JOIN {}", self.source), &[]),
            (Action::Insert(columns, values), _) => Write::of_values(&self.target, columns, values, &self.source, &[]),
            (Action::Delete, _) => None,
        }).collect()
    }

    /// The sets of columns but the key that a conflict of an INSERT … ON CONFLICT into the table `meta` is on, when it is one
    /// (`Upsert::conflicts`): the rows it writes lock their values (`txn::value_keys`).
    pub fn conflict_sets(&self, meta: &TableMeta) -> Vec<Vec<String>> {
        let mut sets = self.upsert.as_ref().and_then(|u| u.conflicts(meta, &self.target).ok()).unwrap_or_default();
        sets.retain(|on| *on != meta.key);
        sets
    }

    pub fn deletes(&self) -> bool { self.clauses.iter().any(|c| matches!(c.action, Action::Delete)) }

    /// Does it set one of `columns`: a WHEN MATCHED … UPDATE SET's, or an upsert's DO UPDATE SET's (`txn::sets_key`)?
    pub fn sets(&self, columns: &[String]) -> bool {
        let set = |s: &[(String, String)]| s.iter().any(|(c, _)| columns.contains(c));
        self.clauses.iter().any(|c| matches!(&c.action, Action::Update(s) if set(s))) || self.upsert.as_ref().and_then(|u| u.update.as_ref()).is_some_and(|(s, _)| set(s))
    }

    /// May a row it inserts into the table `meta` give `columns` (a UNIQUE's) a value that a row holds? Not an upsert whose conflict
    /// they are, nor a DO NOTHING on any conflict: those looked for who holds it (`txn::gives`).
    pub fn may_meet(&self, meta: &TableMeta, columns: &[String]) -> bool {
        match &self.upsert {
            Some(u) => match u.on(&self.target, meta).unwrap_or_default() {
                [] => u.update.is_some(),
                on => on.len() != columns.len() || !columns.iter().all(|c| on.contains(c)),
            },
            None => self.clauses.iter().any(|c| matches!(c.action, Action::Insert(..))),
        }
    }

    /// Does it put values by the table's columns' order: an `INSERT … ON CONFLICT` (or `INSERT OR …`) without a column list, or
    /// a `WHEN NOT MATCHED THEN INSERT VALUES` without one? Then the order its node had is checked on the leader, as a plain
    /// INSERT's is (`write::in_sql_order`).
    pub fn by_position(&self) -> bool {
        self.upsert.as_ref().is_some_and(|u| u.columns.is_empty()) || self.clauses.iter().any(|c| matches!(&c.action, Action::Insert(columns, _) if columns.is_empty()))
    }

    /// The privileges on its table it needs: what its clauses do (`rights::asks`).
    pub fn privileges(&self) -> Vec<Privilege> {
        let mut all: Vec<Privilege> = self.clauses.iter().map(|c| match c.action {
            Action::Update(_) => Privilege::Update,
            Action::Delete => Privilege::Delete,
            Action::Insert(..) => Privilege::Insert,
        }).collect();
        if let Some(u) = &self.upsert {
            all.push(Privilege::Insert);
            if u.update.is_some() {
                all.push(Privilege::Update);
            }
        }
        all.sort();
        all.dedup();
        all
    }
}

/// A MERGE statement's pieces (None: not one Pondra takes).
/// What a MERGE can't mean, said before it runs: no WHEN clause, a column set or inserted twice,
/// a SET of the source's column, a source named as the target, Oracle's `… WHERE` after an action.
pub fn merge_refused(m: &ast::Merge) -> Option<String> {
    let ast::TableFactor::Table { name, alias, .. } = &m.table else { return None };
    // (a name's part as SQL means it, `text::ident`; a table by its alias, else its name's last part)
    let part = |p: &ast::ObjectNamePart| p.as_ident().map(crate::text::ident).unwrap_or_else(|| p.to_string());
    let called = |name: &ast::ObjectName, alias: &Option<ast::TableAlias>| alias.as_ref().map(|a| crate::text::ident(&a.name)).unwrap_or_else(|| name.0.last().map(part).unwrap_or_default());
    let target = called(name, alias);
    let source = match &m.source {
        ast::TableFactor::Table { name, alias, .. } => Some(called(name, alias)),
        ast::TableFactor::Derived { alias: Some(a), .. } => Some(crate::text::ident(&a.name)),
        _ => None,
    };
    if m.clauses.is_empty() {
        return Some("MERGE … ON …: and then? WHEN MATCHED THEN UPDATE SET … | DELETE, WHEN NOT MATCHED THEN INSERT …".into());
    }
    if source.as_deref() == Some(target.as_str()) {
        return Some(format!("MERGE: the source is named {target}, as the target is: name one of them otherwise (USING s AS src)"));
    }
    let twice = |names: Vec<String>| names.iter().enumerate().find(|(i, n)| names[..*i].contains(n)).map(|(_, n)| n.clone());
    for c in &m.clauses {
        match &c.action {
            ast::MergeAction::Update(u) => {
                if u.update_predicate.is_some() || u.delete_predicate.is_some() {
                    return Some("MERGE … UPDATE SET … WHERE: put the condition in the clause, WHEN MATCHED AND … THEN UPDATE SET …".into());
                }
                let set: Vec<(Option<String>, String)> = u.assignments.iter().filter_map(|a| match &a.target {
                    ast::AssignmentTarget::ColumnName(n) => {
                        let parts: Vec<String> = n.0.iter().map(part).collect();
                        Some((parts.len().checked_sub(2).map(|i| parts[i].clone()), parts.last()?.clone()))
                    }
                    _ => None,
                }).collect();
                if let Some((Some(q), c)) = set.iter().find(|(q, _)| q.as_ref().is_some_and(|q| *q != target)) {
                    return Some(format!("MERGE … UPDATE SET {q}.{c}: only the target's columns are set ({target}.{c}, or {c})"));
                }
            }
            ast::MergeAction::Insert(i) => {
                if i.insert_predicate.is_some() {
                    return Some("MERGE … INSERT … WHERE: put the condition in the clause, WHEN NOT MATCHED AND … THEN INSERT …".into());
                }
                if let Some(c) = twice(i.columns.iter().map(crate::text::object).collect()) {
                    return Some(format!("MERGE … INSERT ({c}, …, {c}): each column once"));
                }
            }
            ast::MergeAction::Delete { .. } => {}
        }
    }
    None
}

pub fn merge_of(m: &ast::Merge) -> Option<Merge> { Some(Merge { sql: crate::text::print(m), ..read(m)? }) }

/// `merge_of`, without the statement's text.
fn read(m: &ast::Merge) -> Option<Merge> {
    let ast::TableFactor::Table { name, alias, .. } = &m.table else { return None };
    let target = crate::text::object(name);
    let alias = alias.as_ref().map(|a| crate::text::ident(&a.name)).unwrap_or_else(|| target.rsplit('.').next().unwrap_or(&target).to_string()); // (unquoted: lower case, as SQL reads it)
    let column = |o: &ast::ObjectName| o.0.last().and_then(|p| p.as_ident()).map(crate::text::ident);
    // (the name a NOT MATCHED clause's bare names are qualified with, `sourced`: the source's alias, or its table's name)
    let source = match &m.source {
        ast::TableFactor::Table { name, alias, .. } => alias.as_ref().map(|a| a.name.clone()).or_else(|| name.0.last().and_then(|p| p.as_ident()).cloned()),
        ast::TableFactor::Derived { alias, .. } => alias.as_ref().map(|a| a.name.clone()),
        _ => None,
    };
    // (a table read by its own name may have its columns written with its schema, `db.src.id`: written `src.id`, the name its
    // own NOT MATCHED query reads it by, `read_as`)
    let named: Vec<ast::Ident> = match &m.source {
        ast::TableFactor::Table { name, alias: None, .. } => name.0.iter().filter_map(|p| p.as_ident().cloned()).collect(),
        _ => vec![],
    };
    let mut clauses = vec![];
    for c in &m.clauses {
        let kind = match c.clause_kind {
            ast::MergeClauseKind::Matched => Kind::Matched,
            ast::MergeClauseKind::NotMatched | ast::MergeClauseKind::NotMatchedByTarget => Kind::NotMatched,
            ast::MergeClauseKind::NotMatchedBySource => Kind::NotMatchedBySource,
        };
        // (a NOT MATCHED clause sees the source alone: its bare names are the source's, `INSERT (a) VALUES (a)` as dbt writes it)
        let text = |e: &ast::Expr| match kind {
            Kind::NotMatched => {
                let mut e = e.clone();
                sourced(&mut e, source.as_ref(), &named);
                crate::text::print(&e)
            }
            _ => crate::text::print(e),
        };
        let action = match &c.action {
            ast::MergeAction::Delete { .. } => Action::Delete,
            ast::MergeAction::Update(u) => Action::Update(u.assignments.iter().map(|a| match &a.target {
                ast::AssignmentTarget::ColumnName(n) => Some((column(n)?, crate::text::print(&a.value))),
                _ => None,
            }).collect::<Option<_>>()?),
            ast::MergeAction::Insert(i) => match &i.kind {
                ast::MergeInsertKind::Values(v) if v.rows.len() == 1 => Action::Insert(i.columns.iter().map(column).collect::<Option<_>>()?, v.rows[0].content.iter().map(text).collect()),
                _ => return None,
            },
        };
        clauses.push(Clause { kind, when: c.predicate.as_ref().map(text), action });
    }
    Some(Merge { sql: String::new(), target, alias, source: crate::text::print(&m.source), on: crate::text::print(&*m.on), clauses, semi: false, own: crate::rules::rows::constant_source(&m.source), upsert: None })
}

/// A NOT MATCHED clause's bare names (`state`) are the source's, the one table it sees, as in Postgres: each is written as
/// the source's (`s.state`) where `source` names it, so it reads the same in a join that sees the target too (`one_pass`).
/// A subquery's names are its own, a lambda's parameters stay bare, and the word DEFAULT stays. Whether a bare name is left.
/// `named`: the source table's name as written when it has no alias (`db.src`), whose columns written with more of it than
/// its last part (`db.src.id`) are written as `source`'s.
fn sourced(e: &mut ast::Expr, source: Option<&ast::Ident>, named: &[ast::Ident]) -> bool {
    use std::ops::ControlFlow::{self, Continue};
    struct Bare<'a> {
        source: Option<&'a ast::Ident>,
        named: &'a [ast::Ident],
        depth: usize,
        left: bool,
    }
    impl ast::VisitorMut for Bare<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
            self.depth += 1;
            Continue(())
        }
        fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
            self.depth -= 1;
            Continue(())
        }
        fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
            if matches!(e, ast::Expr::Lambda(_)) {
                self.depth += 1;
            }
            Continue(())
        }
        fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
            match e {
                ast::Expr::Lambda(_) => self.depth -= 1,
                ast::Expr::Identifier(i) if self.depth == 0 && !(i.quote_style.is_none() && crate::rules::rows::is_word(&i.value)) => match self.source {
                    Some(s) => *e = ast::Expr::CompoundIdentifier(vec![s.clone(), i.clone()]),
                    None => self.left = true,
                },
                ast::Expr::CompoundIdentifier(parts) if parts.len() > 2 && parts.len() - 1 <= self.named.len() => {
                    let (prefix, column) = parts.split_at(parts.len() - 1);
                    let tail = &self.named[self.named.len() - prefix.len()..];
                    if let Some(s) = self.source.filter(|_| prefix.iter().zip(tail).all(|(a, b)| same_name(a, b))) {
                        *e = ast::Expr::CompoundIdentifier(vec![s.clone(), column[0].clone()]);
                    }
                }
                _ => {}
            }
            Continue(())
        }
    }
    let mut v = Bare { source, named, depth: 0, left: false };
    let _ = crate::walk::visit_mut(e, &mut v);
    v.left
}

/// Are two names one, as SQL reads them? An unquoted name is read in lower case: `DB.Src` is `db.src`, and `"src"` too.
fn same_name(a: &ast::Ident, b: &ast::Ident) -> bool { crate::text::ident(a) == crate::text::ident(b) }

/// `UPDATE t [AS a] SET … FROM s WHERE …` and `DELETE FROM t [AS a] USING s WHERE …` as the MERGE
/// they are (`semi`: a DELETE's, which a row matching two source rows doesn't refuse); `sql`: the
/// statement as written, which the leader parses again.
pub fn merge_from(target: &ast::TableFactor, source: &ast::TableFactor, cond: Option<&ast::Expr>, action: &str, semi: bool, sql: String) -> Option<Merge> {
    // (its source and its condition are the statement's own trees: hundreds of rows of VALUES aren't printed and parsed again)
    let merge = format!("MERGE INTO {} USING s ON true WHEN MATCHED THEN {action}", crate::text::print(target));
    let ast::Statement::Merge(mut m) = crate::parsed::once(&merge).ok()?.pop()? else { return None };
    m.source = source.clone();
    if let Some(on) = cond {
        *m.on = on.clone();
    }
    Some(Merge { sql, semi, ..read(&m)? })
}

/// `INSERT … ON CONFLICT`, to be made a MERGE once the table is known (`Upsert::merge`).
pub fn upsert_of(target: String, upsert: Upsert, sql: String) -> Merge {
    let alias = target.rsplit('.').next().unwrap_or(&target).to_string();
    Merge { sql, target, alias, source: String::new(), on: String::new(), clauses: vec![], semi: false, own: None, upsert: Some(upsert) }
}

/// The columns a MERGE writes, for the identity check (`write::identity`): each INSERT's (`given`, with the rules' way of
/// naming them: `Said::Named` for a list the statement names, `Said::Positional` for the table's first columns when it names
/// none), and the columns each UPDATE sets (`set`).
pub struct Written {
    pub given: Vec<(Vec<String>, crate::rules::keys::Said)>,
    pub set: Vec<String>,
}

impl Merge {
    /// What this writes, for the table whose rules are `t`. It is read from `clauses` (a MERGE, or `UPDATE … FROM` and
    /// `DELETE … USING` as the MERGE they are: `merge_from`) and from `upsert` (`INSERT … ON CONFLICT` and `INSERT OR …`:
    /// `upsert_of`). A value that says DEFAULT is neither given nor set: its column takes its default. An upsert's columns
    /// are its `columns` (none: the table's first, as many as its rows have), and its DO UPDATE SET is its `update`'s set;
    /// INSERT OR REPLACE has an empty set, which `Upsert::merge` makes of every column its rows give but the conflict's: here
    /// those the rows do not give DEFAULT, as a DEFAULT is the identity's own value, never one the writer chose (the replaced
    /// row takes its default, as before).
    pub fn written(&self, t: &crate::rules::Table) -> Written {
        use crate::rules::keys::Said;
        let is_default = |v: &str| crate::rules::rows::is_word(v);
        let table: Vec<String> = t.order.iter().filter(|c| *c != "_deleted").cloned().collect(); // (SQL's order: an INSERT without a column list fills its first columns)
        let mut given: Vec<(Vec<String>, Said)> = vec![];
        let mut set: Vec<String> = vec![];
        for c in &self.clauses {
            match &c.action {
                Action::Insert(columns, values) => {
                    let (names, said): (Vec<String>, Said) = match columns.is_empty() {
                        true => (crate::write::implicit(&table, Some(values.len())).to_vec(), Said::Positional),
                        false => (columns.clone(), Said::Named),
                    };
                    let kept: Vec<String> = names.iter().enumerate().filter(|(i, _)| !values.get(*i).is_some_and(|v| is_default(v))).map(|(_, n)| n.clone()).collect();
                    given.push((kept, said));
                }
                Action::Update(assigned) => set.extend(assigned.iter().filter(|(_, e)| !is_default(e)).map(|(c, _)| c.clone())),
                Action::Delete => {}
            }
        }
        if let Some(u) = &self.upsert {
            let (names, said): (Vec<String>, Said) = match u.columns.is_empty() {
                true => (crate::write::implicit(&table, crate::rules::rows::query_width(&u.parsed)).to_vec(), Said::Positional),
                false => (u.columns.clone(), Said::Named),
            };
            let kept: Vec<String> = names.iter().enumerate().filter(|(i, _)| !crate::rules::rows::defaulted(&u.parsed, *i)).map(|(_, n)| n.clone()).collect();
            if let Some((assigned, _)) = &u.update {
                match assigned.is_empty() {
                    // (the names its rows give, minus the conflict key: a DEFAULT is not given, so not set either)
                    true => {
                        let on: Vec<String> = if u.on.is_empty() { t.key.clone() } else { u.on.clone() };
                        set.extend(kept.iter().filter(|c| !on.contains(c)).cloned());
                    }
                    false => set.extend(assigned.iter().filter(|(_, e)| !is_default(e)).map(|(c, _)| c.clone())),
                }
            }
            given.push((kept, said));
        }
        Written { given, set }
    }
}

impl Merge {
    /// The source column each key column is matched on, in the key's order: the ON is `t.k = s.c` (either way round)
    /// for every key column once, and nothing else. None for any other ON.
    pub fn key_sources(&self, meta: &TableMeta) -> Option<Vec<(String, (String, String))>> { self.keys_matched(meta).filter(|(_, rest)| rest.is_empty()).map(|(keys, _)| keys) }

    /// The source column each key column is matched on, in the key's order, and what else the ON asks. None: a key column is matched on none.
    #[allow(clippy::type_complexity)]
    fn keys_matched(&self, meta: &TableMeta) -> Option<(Vec<(String, (String, String))>, Vec<ast::Expr>)> {
        let on = expr(&self.on)?;
        let mut terms = vec![];
        conjuncts(&on, &mut terms);
        let (mut matched, mut rest) = (std::collections::HashMap::<String, (String, String)>::new(), vec![]);
        for e in terms {
            let sides = match e {
                ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } => [(left, right), (right, left)].into_iter().find_map(|(t, s)| {
                    let (q, k) = qualified(t)?;
                    let source = qualified(s)?;
                    (q == self.alias && meta.key.contains(&k) && !matched.contains_key(&k) && source.0 != self.alias).then_some((k, source))
                }),
                _ => None,
            };
            match sides {
                Some((k, source)) => _ = matched.insert(k, source),
                None => rest.push(e.clone()),
            }
        }
        Some((meta.key.iter().map(|k| matched.get(k).map(|s| (k.clone(), s.clone()))).collect::<Option<_>>()?, rest))
    }

    /// Is this an `UPDATE … FROM` or a `DELETE … USING` (or a MERGE that says the same) whose other rows come with the statement
    /// (`(VALUES …) AS v(id, n)`, `unnest(…)`), matched on the key of the table, `name` to its lake? Then `txn` works it out from the
    /// rows of those keys (ADR-190), as it does a change that names them in its WHERE: `txn::point_sets` says of which tables.
    pub(crate) fn brings(&self, name: &str, stored: &TableMeta, scope: &crate::rights::Scope) -> Option<Brings<'_>> {
        let ([clause], Some(named)) = (self.clauses.as_slice(), &self.own) else { return None };
        let set = match (&clause.action, clause.kind) {
            (Action::Update(set), Kind::Matched) => Some(set.as_slice()),
            (Action::Delete, Kind::Matched) => None,
            _ => return None,
        };
        if *named == self.alias || !crate::txn::point_sets(name, stored, set, scope) {
            return None;
        }
        let (keys, rest) = self.keys_matched(stored)?;
        let only: Vec<String> = rest.iter().map(crate::text::print).chain(clause.when.clone()).map(|e| format!("({e})")).collect();
        let keys = keys.into_iter().map(|(k, (from, c))| (from == *named).then_some((k, c))).collect::<Option<_>>()?; // (another name is no table's, as SQL says)
        Some(Brings { alias: &self.alias, source: &self.source, named, keys, only: (!only.is_empty()).then(|| only.join(" AND ")), set })
    }

    /// Does this match on the key alone, so that the rows it inserts have keys no row holds (`run` then looks none up)? An
    /// upsert whose conflict target is the key (or names none). A MERGE whose ON is `key_sources`, and whose WHEN NOT
    /// MATCHED inserts write each key column the source column it is matched on: `NOT EXISTS` then says no row holds the
    /// key they write. Anything else is false, and its rows are checked by lookups.
    pub fn on_key(&self, meta: &TableMeta) -> bool {
        if let Some(u) = &self.upsert {
            return u.on(&self.target, meta).is_ok_and(|on| on.is_empty() || (on.len() == meta.key.len() && meta.key.iter().all(|k| on.contains(k))));
        }
        let Some(sources) = self.key_sources(meta) else { return false };
        // (an INSERT without a column list fills the table's columns in order, as `merge` reads it)
        let all: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted").collect();
        self.clauses.iter().filter(|c| c.kind == Kind::NotMatched).all(|c| match &c.action {
            Action::Insert(columns, values) => {
                let given = if columns.is_empty() { &all } else { columns };
                sources.iter().all(|(k, source)| {
                    let value = given.iter().position(|g| g == k).and_then(|i| values.get(i)).and_then(|v| expr(v)).and_then(|v| qualified(&v));
                    value.as_ref() == Some(source)
                })
            }
            _ => false,
        })
    }
}

/// A change of the rows whose keys it brings (`Merge::brings`).
pub(crate) struct Brings<'a> {
    pub alias: &'a str,
    pub source: &'a str,
    /// What the source's rows go by.
    pub named: &'a str,
    /// Each column of the key, and the source's that it is matched on.
    pub keys: Vec<(String, String)>,
    /// What else the two rows must meet.
    pub only: Option<String>,
    /// Its SET. None: a DELETE.
    pub set: Option<&'a [(String, String)]>,
}

/// The rows of a source that reads nothing but itself (`Merge::brings`), worked out by themselves: one more than are looked up at once, at
/// most. None: it doesn't plan, or what its rows must meet draws a value, which the MERGE's own plan says (`steady`).
pub(crate) async fn brought(lake: &Lake, b: &Brings<'_>, upto: u64, scope: &crate::rights::Scope) -> Result<Option<RecordBatch>> {
    if drawing(lake, b.only.iter().map(|only| ("", only.as_str())), upto, scope).await?.is_some() {
        return Ok(None);
    }
    let sql = format!("SELECT * FROM {} LIMIT {}", b.source, crate::serve::BATCH + 1);
    let ctx = session(lake, &sql, upto, scope).await?;
    let Ok(rows) = crate::engine::sql(&ctx, &sql).await else { return Ok(None) };
    let schema: SchemaRef = Arc::new(rows.schema().as_arrow().clone());
    Ok(Some(concat_batches(&schema, &rows.collect().await?)?))
}

/// An `INSERT … ON CONFLICT` of a few keys' rows, which `txn` works out from those rows (`Merge::point_upsert`): the columns
/// its rows give, as written or implied (`write::implicit`), and what it does to a row that is there (None: DO NOTHING).
pub struct PointUpsert {
    pub given: Vec<String>,
    pub update: Option<PointUpdate>,
}

/// A DO UPDATE's SET pairs and WHERE, as written.
pub struct PointUpdate {
    pub set: Vec<(String, String)>,
    pub only: Option<String>,
}

impl Merge {
    /// The name the target is given in the statement, which its SET and its rows call its columns by (`t.v`).
    pub fn alias(&self) -> &str { &self.alias }

    /// The rows an `INSERT … ON CONFLICT` (or `INSERT OR …`) gives, as written and as parsed; None for a MERGE.
    pub fn upsert(&self) -> Option<&Upsert> { self.upsert.as_ref() }

    /// Is it an `INSERT … ON CONFLICT DO NOTHING` (or `INSERT OR IGNORE`)?
    pub fn skips(&self) -> bool { self.upsert.as_ref().is_some_and(|u| u.update.is_none()) }

    /// Is this an upsert of a few keys' rows that `txn` works out from those rows (ADR-036 §6, ADR-190), and with what: the columns
    /// its rows give (`given`), its SET and WHERE (`update`). `name` is the table as its lake names it (`ddl::resolve`), `stored` its
    /// stored meta; the statement's database being this one is the caller's to say. None: the planned MERGE answers it, as
    /// it always has. Its conditions: a table `txn::point_table` takes, no ttl (a table with a TTL takes no key fast path: SQL
    /// answers its upsert), with the ids a change keeps, no enforced UNIQUE, no bytea, interval or list in its key, and no sign-in with limited access (a
    /// point read gives up for those too); a conflict target that is the key; rows of values that read no table
    /// (`Upsert::rows`, from `rules::rows::constant_rows`: they are worked out before their keys' locks), one, or as many as are looked up
    /// at once (`serve::batched`); each row the table's columns and no system
    /// name, with the key in it, as wide as the statement's columns; and a SET of columns the table has, but not the key,
    /// `_deleted` or a system name. INSERT OR REPLACE's empty SET is every given column but the key's, as its rows give
    /// them; a SET that is empty then is DO NOTHING.
    pub fn point_upsert(&self, name: &str, stored: &TableMeta, scope: &crate::rights::Scope) -> Option<PointUpsert> {
        let u = self.upsert.as_ref()?;
        if self.alias().eq_ignore_ascii_case("excluded") {
            return None; // (`txn::joined` names the old row by the alias: a name the proposed row's `excluded` can't share)
        }
        let plain = |c: &str| c != "_deleted" && !crate::text::NAMES.contains(&c) && stored.columns().any(|(n, _)| n == c);
        let distinct = |cs: &[String]| cs.iter().enumerate().all(|(i, c)| !cs[..i].contains(c));
        if !crate::txn::point_table(name, stored) || stored.ttl.is_some() || !stored.ids || stored.enforced() || !scope.whole() {
            return None;
        }
        let (width, rows) = u.rows.filter(|&(_, rows)| rows == 1 || crate::serve::batched(stored, rows))?;
        // (SQL finds the row of a key that its text doesn't: a bytea, whose text a lookup reads as the text's own bytes; an interval, one
        // key however it is written, `30 days` or `1 month`, where a lookup finds the one it is given; and a list or a struct)
        let sought = |t: DataType| crate::engine::bytes(&t) || t.is_nested() || matches!(t, DataType::Interval(_));
        let by_sql = |k: &String| stored.columns().any(|(n, t)| n == k && crate::answer::dtype(t).is_ok_and(sought));
        if rows == 0 || !self.on_key(stored) || stored.key.iter().any(by_sql) {
            return None;
        }
        let given: Vec<String> = match u.columns.is_empty() {
            true => {
                let columns: Vec<String> = stored.sql_names(); // (SQL's order)
                crate::write::implicit(&columns, Some(width)).to_vec()
            }
            false => u.columns.clone(),
        };
        if width != given.len() || !given.iter().all(|c| plain(c.as_str())) || !distinct(&given) || !stored.key.iter().all(|k| given.contains(k)) {
            return None;
        }
        let update = match &u.update {
            None => None,
            Some((set, _)) if set.is_empty() => {
                let set: Vec<(String, String)> = given.iter().filter(|c| !stored.key.contains(c)).map(|c| (c.clone(), format!("excluded.{}", q(c)))).collect();
                (!set.is_empty()).then_some(PointUpdate { set, only: None })
            }
            Some((set, only)) => {
                let names: Vec<String> = set.iter().map(|(c, _)| c.clone()).collect();
                if !set.iter().all(|(c, _)| plain(c.as_str()) && !stored.key.contains(c)) || !distinct(&names) {
                    return None;
                }
                Some(PointUpdate { set: set.clone(), only: only.clone() })
            }
        };
        Some(PointUpsert { given, update })
    }
}

/// A SQL expression read back from its text (a MERGE's ON and its insert values are kept as text).
fn expr(text: &str) -> Option<ast::Expr> {
    crate::parsed::expression(text).ok()
}

/// Is a value one that can't fail (a column, a literal, NULL): no CASE need take it (`one_pass`)?
fn plain_value(text: &str) -> bool {
    match expr(text) {
        Some(ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)) => true,
        Some(ast::Expr::Value(v)) => matches!(v.value, ast::Value::Number(..) | ast::Value::SingleQuotedString(_) | ast::Value::Boolean(_) | ast::Value::Null),
        _ => false,
    }
}

/// The name a MERGE's source is read by (its alias, else its table's last part, as `merge_of` takes it), if it has one.
fn source_name(source: &str) -> Option<ast::Ident> {
    let q = crate::parsed::query(&format!("SELECT * FROM {source}")).ok()?;
    let ast::SetExpr::Select(mut s) = *q.body else { return None };
    match s.from.pop()?.relation {
        ast::TableFactor::Table { name, alias, .. } => alias.map(|a| a.name).or_else(|| name.0.last()?.as_ident().cloned()),
        ast::TableFactor::Derived { alias, .. } => alias.map(|a| a.name),
        _ => None,
    }
}

/// Can a NOT MATCHED clause's values be taken with no marks query (`one_pass`): each plain, and each column one the source's
/// (`s.c`: a bare name, or one with more parts, is not).
fn from_source(values: &[String], source: Option<&ast::Ident>) -> bool {
    values.iter().all(|v| match expr(v) {
        Some(ast::Expr::CompoundIdentifier(p)) => p.len() == 2 && source.is_some_and(|s| same_name(&p[0], s)),
        Some(ast::Expr::Identifier(_)) => false,
        _ => plain_value(v),
    })
}

/// The terms an AND joins, through parentheses (any other condition is one term).
fn conjuncts<'a>(e: &'a ast::Expr, out: &mut Vec<&'a ast::Expr>) {
    match e {
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        ast::Expr::Nested(inner) => conjuncts(inner, out),
        e => out.push(e),
    }
}

/// `q.c` as (q, c), each read as SQL reads a name (`text::ident`); None for anything else.
fn qualified(e: &ast::Expr) -> Option<(String, String)> {
    match e {
        ast::Expr::CompoundIdentifier(p) if p.len() == 2 => Some((crate::text::ident(&p[0]), crate::text::ident(&p[1]))),
        _ => None,
    }
}

/// Does the ON compare each key column with its source column in the key's own type, or both as text? `t.id = s.id` with
/// `s.id` a DECIMAL compares as decimals and matches no row, but the value inserted is cast to the key's type (2.5 becomes
/// 2, a row that's there): so such a MERGE's keys are checked by lookups, as a plain INSERT's are. The source's types are
/// those its columns have, planned with `LIMIT 0`.
async fn compared_as_keys(lake: &Lake, meta: &TableMeta, sources: &[(String, (String, String))], m: &Merge, upto: u64, scope: &crate::rights::Scope) -> Result<bool> {
    let cols: Vec<String> = sources.iter().map(|(_, (a, c))| format!("{}.{}", q(a), q(c))).collect();
    let sql = format!("SELECT {} FROM {} LIMIT 0", cols.join(", "), m.source);
    let ctx = session(lake, &sql, upto, scope).await?;
    let plan = crate::engine::planned(&ctx, &sql).await?; // (as the MERGE itself plans its source: a VALUES' bare texts too)
    let schema = crate::query::run_schema(&ctx, &plan)?; // (the types the query gives: a literal's as the analyzer types it)
    let fields = schema.fields();
    // (a key held as a moment's places or a VARCHAR(n) compares what it stores, not what is written: `'abc  '` is `'abc'` once
    // stored, and `12.4` is `12` at 0 places, so such a key is looked up once its rows are checked, as a plain INSERT's)
    let rounds = |k: &str| meta.held_of(k).is_some_and(|h| crate::type_names::rounded_to(h).is_some() || crate::rules::typed::length(h).is_some());
    Ok(!sources.iter().any(|(k, _)| rounds(k)) && sources.iter().zip(fields.iter()).all(|((k, _), f)| {
        let key = meta.columns().find(|(c, _)| c == k).map(|(_, t)| crate::answer::dtype(t));
        matches!(key, Some(Ok(t)) if same_key_type(&t, f.data_type()))
    }))
}

/// Are a key column's type and its source's the same, or both text (`Utf8`, `Utf8View`, `LargeUtf8`)? Then the ON
/// compares them as the key compares.
fn same_key_type(key: &DataType, source: &DataType) -> bool {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
    key == source || (text(key) && text(source))
}

impl Upsert {
    /// The columns a conflict is on, in the table `meta`, `target` to the statement: those it names, or its constraint's, which is
    /// the table's key or a UNIQUE. None: it names neither. Another constraint is refused as Postgres refuses it, and a unique index
    /// is no constraint there.
    fn on<'a>(&'a self, target: &str, meta: &'a TableMeta) -> Result<&'a [String]> {
        let Some(name) = &self.constraint else { return Ok(&self.on) };
        if !meta.key.is_empty() && meta.key_called(target) == *name {
            return Ok(&meta.key);
        }
        match meta.constraints.iter().find(|c| c.name == *name && c.kind != crate::table_record::Kind::ForeignKey) {
            Some(c) if !c.index => Ok(&c.columns),
            None if crate::constraints::taken(target, meta, name) => Err(crate::codes::coded("42809", "constraint in ON CONFLICT clause has no associated index")),
            _ => Err(crate::codes::coded("42704", format!("constraint \"{name}\" for table \"{}\" does not exist", target.rsplit('.').next().unwrap_or(target)))),
        }
    }

    /// The sets of columns a conflict is on: the statement's own (`on`); else the table's key for an update, and for DO NOTHING all
    /// the table keeps unique, its key and each UNIQUE's columns, as Postgres looks at every unique index then (none at all: no
    /// row conflicts).
    fn conflicts(&self, meta: &TableMeta, target: &str) -> Result<Vec<Vec<String>>> {
        let on = self.on(target, meta)?;
        if let Some(c) = on.iter().find(|c| !meta.columns().any(|(n, _)| n == c.as_str())) {
            return Err(crate::codes::coded("42703", format!("column \"{c}\" does not exist")));
        }
        // (a table that keeps nothing unique takes any columns, as a MERGE does; one that does is asked what it keeps, as in Postgres)
        let kept = || Some(&meta.key).filter(|k| !k.is_empty()).into_iter().chain(meta.constraints.iter().filter(|c| c.kind == crate::table_record::Kind::Unique).map(|c| &c.columns));
        let same = |c: &Vec<String>| c.iter().all(|c| on.contains(c)) && on.iter().all(|o| c.contains(o));
        if !on.is_empty() && kept().next().is_some() && !kept().any(same) {
            let keeps = kept().map(|c| format!("({})", c.join(", "))).collect::<Vec<_>>().join(" or ");
            return Err(crate::codes::coded("42P10", format!("there is no unique or exclusion constraint matching the ON CONFLICT specification: write ON CONFLICT {keeps}, what {target} keeps unique")));
        }
        let own: &[String] = if on.is_empty() { &meta.key } else { on };
        let mut sets: Vec<Vec<String>> = Some(own.to_vec()).filter(|c| !c.is_empty()).into_iter().collect();
        if on.is_empty() && self.update.is_none() {
            sets.extend(meta.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| c.columns.clone()));
        }
        ensure!(!sets.is_empty() || self.update.is_none(), crate::codes::coded("42601", format!("INSERT … ON CONFLICT: name the columns a conflict is on (ON CONFLICT (id) …), or give {target} a PRIMARY KEY")));
        Ok(sets)
    }

    /// The columns the rows give: the statement's own, else the table's first columns, as many as the rows give (`write::implicit`).
    /// The rows must be as wide as those (42601, in Postgres's words, not DataFusion's). A conflict's column they don't give holds
    /// its default in the proposed rows, a serial key's next number, as Postgres looks a row's conflict up.
    fn given(&self, meta: &TableMeta, target: &str) -> Result<Vec<String>> {
        let width = crate::rules::rows::query_width(&self.parsed);
        let given: Vec<String> = match self.columns.is_empty() {
            true => crate::write::implicit(&meta.sql_names(), width).to_vec(), // (SQL's order)
            false => self.columns.clone(),
        };
        if let Some(w) = width.filter(|&w| w != given.len()) {
            return Err(crate::rules::rows::width_refused(target, given.len(), w));
        }
        Ok(given)
    }

    /// The MERGE this is, for a table of these columns, whose rows `given` names: a row whose `on` columns match one of the
    /// table's updates it (DO UPDATE) or is skipped (DO NOTHING); the others are inserted. The rows are the proposed ones
    /// `merge` shaped once for the table, as a plain INSERT's are, and `excluded` holds them as an INSERT writes them.
    fn merge(&self, meta: &TableMeta, m: &Merge, given: &[String], on: &[String]) -> Merge {
        // Every column of the table is in `excluded` and the insert: one the rows leave out holds its default (NULL with none),
        // as the rows were shaped. `_deleted` only when the rows give it.
        let columns: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| c != "_deleted" || given.contains(c)).collect();
        let (a, x) = (q(&m.alias), "excluded");
        let names: Vec<String> = columns.iter().map(|c| q(c)).collect();
        let source = format!("(SELECT {} FROM {PROPOSED_TABLE}) AS {x}", names.join(", "));
        let on_sql = on.iter().map(|c| format!("{a}.{} = {x}.{}", q(c), q(c))).collect::<Vec<_>>().join(" AND ");
        let insert = Clause { kind: Kind::NotMatched, when: None, action: Action::Insert(columns.clone(), columns.iter().map(|c| format!("{x}.{}", q(c))).collect()) };
        let mut clauses = vec![];
        if let Some((set, when)) = &self.update {
            // (an empty SET is INSERT OR REPLACE's: every column the rows give, but those it matched on)
            let set = match set.is_empty() {
                true => given.iter().filter(|c| !on.contains(c)).map(|c| (c.clone(), format!("{x}.{}", q(c)))).collect(),
                false => set.clone(),
            };
            if !set.is_empty() {
                clauses.push(Clause { kind: Kind::Matched, when: when.clone(), action: Action::Update(set) });
            }
        }
        clauses.push(insert);
        Merge { sql: m.sql.clone(), target: m.target.clone(), alias: m.alias.clone(), source, on: on_sql, clauses, semi: false, own: None, upsert: None }
    }
}

fn q(c: &str) -> String { format!("\"{}\"", c.replace('"', "\"\"")) }

/// The name an upsert's proposed rows have in the sessions its MERGE's clauses plan in (`session`): `excluded` reads them.
const PROPOSED_TABLE: &str = "__pondra_proposed";

tokio::task_local! {
    /// The change's SQL may read files on this machine (`MERGE … USING 'new.csv'` from the shell's
    /// own node: `statement::owner`).
    pub static FILES: bool;
    /// The change holds its rows' locks as it is written, and is refused where another holds one (`locks::writing`): its node waits for
    /// that then (`write::by_leader`). Not said for one whose node can't.
    pub static WAITS: bool;
}

tokio::task_local! {
    /// The proposed rows of the upsert whose MERGE is planned here (`merge`): each session its clauses make holds them as
    /// `__pondra_proposed`.
    static PROPOSED: Arc<RecordBatch>;
}

/// A session for the change's queries, as of `upto`. Under a MERGE's clauses (`PROPOSED`), it holds the proposed rows as
/// `__pondra_proposed`, registered as `query::SENT`'s tables are.
async fn session(lake: &Lake, sql: &str, upto: u64, scope: &crate::rights::Scope) -> Result<datafusion::prelude::SessionContext> {
    let ctx = crate::pg_catalog::session_for_write(lake, sql, Some(upto), scope).await?;
    let ctx = if FILES.try_with(|f| *f).unwrap_or(false) { crate::engine::with_files(ctx) } else { ctx };
    if let Ok(rows) = PROPOSED.try_with(|r| r.clone()) {
        ctx.deregister_table(PROPOSED_TABLE)?;
        ctx.register_table(PROPOSED_TABLE, Arc::new(datafusion::datasource::MemTable::try_new(rows.schema(), vec![vec![(*rows).clone()]])?))?;
    }
    Ok(ctx)
}

/// The rows an INSERT … ON CONFLICT proposes for `name`, worked out as a plain INSERT's rows are: from the statement's own trees
/// when they are literals (`write::whole_of`, then `literals::literal_rows_of`), else as `write::whole_rows_of` gives their text
/// (`write::rows_of`), with `How::Proposed`: shaped for the table's rules as of `at`, as a load's are, its checks that keep or
/// leave out a row decided on the rows the upsert writes, `decided`). Both paths of an upsert take them from here:
/// `txn::upsert_point` for a one-row upsert, before its locks, and `merge`. `meta` is the table as SQL names it, `rules` its
/// rules, `given` the columns the rows give (`Upsert::given`).
pub(crate) async fn proposed_rows(lake: &Lake, name: &str, meta: &TableMeta, rules: &Arc<crate::rules::Table>, given: &[String], upsert: &Upsert, at: u64, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    let whole = crate::write::whole_of(lake, name, meta, given, &upsert.query, &upsert.parsed, scope).await?;
    let files = FILES.try_with(|f| *f).unwrap_or(false); // (as the planned MERGE reads its files: `session`)
    // (a VALUES of literals goes to the literal reader as the trees the statement was parsed into: not printed into a
    // text and parsed again, `literals::literal_rows_of`; values it says no to are planned from their text, not read
    // again; anything else as an INSERT's rows are, `write::rows_raw`)
    let all = match whole.trees() {
        Some(rows) => match crate::literals::literal_rows_of(&rows, &rules.schema) {
            Some(all) => Some(all),
            None => crate::write::rows_planned(lake, rules, &whole.sql(), Some(at), files, scope).await?,
        },
        None => crate::write::rows_raw(lake, rules, &whole.sql(), Some(at), files, scope).await?,
    };
    let (rows, _) = crate::write::rows_from(lake, lake, rules, name, all, crate::rules::How::Proposed, scope).await?.into_parts();
    Ok(rows)
}

/// How many keys an upsert's target read is narrowed to at most (`narrowed`): past it, an IN list costs more to plan than
/// the read it saves.
const NARROWED: usize = 1024;

/// An upsert's target narrowed to the keys it proposes (`rows`' values of its conflict columns `on`), for its join's ON, or
/// that of a look for who holds them (`constraints::held_of`):
/// `"t"."id" IN ('a', 'b')` for each column, text quoted as `text::literal` quotes it. A target row that matches a
/// proposed row holds one of those values in each, so the join keeps every match; and the condition reaches the table's
/// reads below their newest-per-key step (`query::upsert_view`: the log tail's and the files'), so an upsert reads its keys'
/// rows, not the whole tail and table (L6's P1: 100 keys' upsert cost grew with the unfolded log). None past `NARROWED`
/// keys, for a column of another type than text or an integer, or with no key that isn't NULL (a NULL key never matches).
pub(crate) fn narrowed(rows: &RecordBatch, on: &[String], alias: &str) -> Option<String> {
    use datafusion::arrow::util::display::array_value_to_string;
    let mut each = vec![];
    for c in on {
        let column = rows.column_by_name(c)?;
        let text = match column.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
            t if t.is_integer() => false,
            _ => return None,
        };
        let mut keys = std::collections::BTreeSet::new();
        for i in (0..column.len()).filter(|i| column.is_valid(*i)) {
            let v = array_value_to_string(column, i).ok()?;
            keys.insert(if text { crate::text::literal(&v) } else { v });
            if keys.len() > NARROWED {
                return None;
            }
        }
        if keys.is_empty() {
            return None;
        }
        each.push(format!("{alias}.{} IN ({})", q(c), keys.into_iter().collect::<Vec<_>>().join(", ")));
    }
    Some(each.join(" AND "))
}

/// 21000: a DO UPDATE whose rows give a key twice, as Postgres refuses it.
pub(crate) fn upserts_twice() -> anyhow::Error {
    crate::codes::coded("21000", "ON CONFLICT DO UPDATE command cannot affect row a second time: ensure that no rows proposed for insertion within the same command have duplicate constrained values")
}

/// An upsert's `new` rows in the order `proposed` gave them, by their values of `on`, its conflict columns, where a RETURNING answers
/// them: a program takes each answer for the row it sent at that place, as Django's `bulk_create` takes its objects' keys, and Postgres
/// answers so. A row whose DO UPDATE changed one of those values comes after them.
pub(crate) fn as_proposed(new: Vec<RecordBatch>, proposed: &RecordBatch, on: &[String]) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::{array::UInt32Array, compute::{cast, take_record_batch}, row::{RowConverter, SortField}};
    use std::collections::{HashMap, VecDeque};
    if !crate::returning::asked() || new.iter().map(RecordBatch::num_rows).sum::<usize>() < 2 {
        return Ok(new);
    }
    let Some(all) = crate::rules::concat_conformed(&new)? else { return Ok(new) };
    let of = |b: &RecordBatch| on.iter().map(|c| Ok(cast(b.column_by_name(c).with_context(|| format!("{c}?"))?, proposed.column_by_name(c).with_context(|| format!("{c}?"))?.data_type())?)).collect::<Result<Vec<_>>>();
    let (given, had) = (of(proposed)?, of(&all)?);
    let rows = RowConverter::new(given.iter().map(|c| SortField::new(c.data_type().clone())).collect())?;
    let (given, had) = (rows.convert_columns(&given)?, rows.convert_columns(&had)?);
    let mut places: HashMap<_, VecDeque<usize>> = HashMap::new(); // (several of one value: NULLs, which conflict with nothing)
    for (i, row) in given.iter().enumerate() {
        places.entry(row).or_default().push_back(i);
    }
    let mut order: Vec<(usize, u32)> = had.iter().zip(0..).map(|(row, at)| (places.get_mut(&row).and_then(VecDeque::pop_front).unwrap_or(usize::MAX), at)).collect();
    order.sort_unstable();
    Ok(vec![take_record_batch(&all, &UInt32Array::from_iter_values(order.into_iter().map(|(_, at)| at)))?])
}

/// `rows` keeping each conflict key's first row, in the rows' order, and every row NULL in a conflict column (NULLs never
/// conflict): what DO NOTHING keeps of rows that give a key twice (`merge`). With several `sets` of columns a conflict may be on
/// (`unheld`), a row stays when it gives none of them a value a row that stays gave.
pub(crate) fn first_of_each(rows: &RecordBatch, sets: &[Vec<String>]) -> Result<RecordBatch> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let mut keys = vec![];
    for on in sets {
        // (each value as `=` has it, -0.0 as 0.0 and 24 hours as a day, a jsonb's zeros cut: `sql_order::one_spelling` by the column's
        // field; the rows kept keep their own)
        let columns = on.iter().map(|c| {
            let i = rows.schema().index_of(c).with_context(|| format!("no column {c}"))?;
            Ok(crate::sql_order::one_spelling(rows.schema().field(i), rows.column(i))?)
        }).collect::<Result<Vec<_>>>()?;
        let texts = RowConverter::new(columns.iter().map(|c| SortField::new(c.data_type().clone())).collect())?.convert_columns(&columns)?;
        keys.push((columns, texts));
    }
    let mut seen = std::collections::HashSet::new();
    let keep: BooleanArray = (0..rows.num_rows())
        .map(|i| {
            let own: Vec<_> = keys.iter().enumerate().filter(|(_, (columns, _))| !columns.iter().any(|c| c.is_null(i))).map(|(set, (_, texts))| (set, texts.row(i))).collect();
            let first = !own.iter().any(|k| seen.contains(k));
            if first {
                seen.extend(own);
            }
            Some(first)
        })
        .collect();
    Ok(datafusion::arrow::compute::filter_record_batch(rows, &keep)?)
}

/// The rows a DO NOTHING that names no columns inserts into a table that keeps several `sets` of columns unique (or none: all of
/// them), as Postgres goes over its unique indexes: those no row of the table conflicts with on any, whoever may read it, then the
/// first of each that conflict with one another. Each look reads what holds the rows' values, not the table: the key's is one
/// batched lookup, as a plain INSERT's (not in a transaction, whose own rows lie over the table's), and the others' are narrowed.
async fn unheld(lake: &Lake, table: &str, rows: RecordBatch, sets: &[Vec<String>], upto: u64) -> Result<RecordBatch> {
    let stored = match crate::txn::snapshot() {
        None => lake.cat.meta(&table_key(table)).await?,
        Some(_) => None,
    };
    let mut rows = rows;
    for on in sets {
        let held = match &stored {
            Some(meta) => crate::constraints::held_now(lake, table, meta, &rows, on, true).await?,
            None => crate::constraints::held_of(lake, table, &rows, on, upto, true).await?,
        };
        rows = datafusion::arrow::compute::filter_record_batch(&rows, &datafusion::arrow::compute::not(&held)?)?;
    }
    first_of_each(&rows, sets)
}

/// Leader: carry out an UPDATE or DELETE of an append table, or a MERGE into any table (`sql`),
/// under the lake's lock. A retried `job` changes nothing twice. `parsed`: `sql`'s own parse, when the node that parsed it
/// hands it on (`write::run_listed`, a MERGE's: its `sql` is that parse's print); None parses `sql`. `by`: who made the rows
/// (W1, `log::By`), put on each of their parts; None where no request says (a leader's own work, or a node's from before).
pub async fn run(lake: &Lake, seq: &Sequencer, sql: &str, parsed: Option<crate::write::Stmt>, job: &str, scope: &crate::rights::Scope, by: Option<&crate::log::By>) -> Result<Value> {
    crate::views::LOCKED.scope(true, run_locked(lake, seq, sql, parsed, job, scope, by)).await // (its views' reworks: `views::derive`)
}

/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn run_locked<'a>(lake: &'a Lake, seq: &'a Sequencer, sql: &'a str, parsed: Option<crate::write::Stmt>, job: &'a str, scope: &'a crate::rights::Scope, by: Option<&'a crate::log::By>) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(run_locked_body(lake, seq, sql, parsed, job, scope, by))
}

/// `run_locked`'s body, as its box polls it: the change, worked out once more where a door's rows came into its table meanwhile.
async fn run_locked_body(lake: &Lake, seq: &Sequencer, sql: &str, parsed: Option<crate::write::Stmt>, job: &str, scope: &crate::rights::Scope, by: Option<&crate::log::By>) -> Result<Value> {
    let tables = match run_once(lake, seq, sql, parsed, job, scope, by, false).await {
        Err(e) => [e.downcast::<Overtaken>()?.0],
        done => return done,
    };
    crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
    // (once more is enough: the doors' next rows for it wait. Its other writers are let through first, `locks::close`: one that
    // appends to it as this waits for them would wait for this)
    let _gate = crate::locks::close(lake, &tables).await?;
    let _paused = seq.pause(&tables).await?;
    run_once(lake, seq, sql, None, job, scope, by, true).await.map_err(|e| match e.downcast::<Overtaken>() {
        Ok(again) => crate::codes::coded("40001", again.to_string()),
        Err(e) => e,
    })
}

/// A loading door wrote a row of this table that a change of it writes too, or read past, as the change was worked out: nothing
/// of the change was written, as its new versions would go over rows it never read (`log::Flush::read`, invariant 558).
#[derive(Debug)]
struct Overtaken(String);

impl std::fmt::Display for Overtaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "could not serialize the change of {}: rows it changes were loaded as it was worked out. Run it again", self.0) }
}

impl std::error::Error for Overtaken {}

/// `run_locked`'s change, worked out and written once. `Overtaken`: neither. `closed`: whoever calls it holds its table's gate, which
/// isn't closed again (a second closer waits for the appenders that came before it, and they for the first).
#[allow(clippy::too_many_arguments)]
async fn run_once(lake: &Lake, seq: &Sequencer, sql: &str, parsed: Option<crate::write::Stmt>, job: &str, scope: &crate::rights::Scope, by: Option<&crate::log::By>, closed: bool) -> Result<Value> {
    // (`write::parse` reads the text alone, no lake: a parse made before the lock is the one made under it)
    let stmt = match parsed {
        Some(stmt) => stmt,
        None => crate::write::parse(sql).context("not an UPDATE, DELETE or MERGE")?,
    };
    // (a retried job is answered before anything is read: its own change is in, so a DELETE sent again would find no row and
    // say 0, an INSERT meet its own keys, and a table changed since refuse what is done)
    // (by a transaction of its own too, where it waited for a row: `write::by_leader`; its mark is its table's where no client named the job)
    let named = crate::store::client_named(job);
    if !job.is_empty() && (crate::write::sent(lake, job).await? || named && crate::txn::committed(lake, job, "").await?) {
        return Ok(j!({"duplicate": true}));
    }
    let (other, table) = crate::ddl::resolve(lake, &stmt.table()).await?;
    if !job.is_empty() && !named && WAITS.try_with(|w| *w).unwrap_or(false) && crate::txn::committed(lake, job, &table).await? {
        return Ok(j!({"duplicate": true}));
    }
    if let Some(other) = other {
        let name = lake.attached.read().unwrap().iter().find(|(_, o)| std::sync::Arc::ptr_eq(o, &other)).map(|(n, _)| n.clone());
        bail!(crate::codes::coded("0A000", format!("{} is in attached lake {}: UPDATE, DELETE and MERGE run on that lake's own node for now (pondra {}); INSERT works from here",
              stmt.table(), name.unwrap_or_else(|| crate::ddl::lake_name(&other)), other.url)));
    }
    // (the leader's own path, for an UPDATE, DELETE or MERGE sent straight here: a node checked it as it got it. An INSERT is
    // not checked again: a node rewrites an `INSERT INTO t (names)` to name every column (`whole_rows`), id among them, and
    // checked the statement it was given before that; `write::identity`)
    if !matches!(stmt, crate::write::Stmt::Insert(..)) {
        crate::write::identity(lake, &stmt).await?;
    }
    let stored = lake.cat.meta(&table_key(&table)).await?.with_context(|| format!("no table {table}"))?; // (as parsed once a version: `rules` is the memo)
    let meta = stored.logical_ref(); // (the change's SQL names columns as SQL knows them: ADR-022)
    let view = lake.cat.get::<crate::views::View>(&crate::views::view_key(&table)).await?;
    ensure!(view.is_none(), crate::codes::coded("42809", format!("{table} is a view's: change the table it follows")));
    if !meta.merge.is_empty() { return Err(crate::codes::coded("0A000", format!("{table} is a merge table: its rows add up as they're read, so UPDATE and DELETE aren't taken; insert rows that add up to the change"))); }
    let append = meta.key.is_empty();
    ensure!(meta.ids || !append, crate::codes::coded("0A000", format!("{table} was made before Pondra 0.19, and its rows have no row ids, which UPDATE, DELETE and MERGE need: copy it once (CREATE TABLE t2 AS SELECT * FROM {table}) and change the copy")));
    // (ADR-067 §7: autocommitted appends to this table land before this change reads it, or after it: never between)
    let _gate = match closed {
        true => None,
        false => Some(crate::locks::close(lake, std::slice::from_ref(&table)).await?),
    };
    let upto = lake.visible(); // (one snapshot for every query below: the lock keeps its files)
    // (one key's row, or a few keys': no planning, ADR-036 §6)
    let point = match crate::txn::point_change(lake, &table, &stored, &stmt, scope) {
        Some(c) => crate::txn::change_keys(lake, &table, &stored, &c, None).await?,
        None => None,
    };
    let insert = matches!(stmt, crate::write::Stmt::Insert(..) | crate::write::Stmt::InsertInto(..));
    let rules = stored.rules()?;
    let (old, new, found, made_for) = match (point, &stmt) {
        (None, crate::write::Stmt::Insert(_, query)) => {
            let (rows, found) = inserted(lake, &table, &stored, query, upto, scope).await?;
            (vec![], vec![rows], found, None)
        }
        (None, crate::write::Stmt::InsertInto(t, names, query)) => {
            let query = crate::write::whole_rows(lake, t, names, query, scope).await?;
            let (rows, found) = inserted(lake, &table, &stored, &query, upto, scope).await?;
            (vec![], vec![rows], found, None)
        }
        (point, _) => {
            let (old, new) = match point {
                Some(p) => p,
                None => rows_of(lake, &table, &meta, &rules, &stmt, upto, scope, None).await?,
            };
            match rules.decides() {
                false => (old, new, Expected::default(), None),
                true => {
                    let (old, new, found) = decide_change(lake, &table, &stored, &rules, old, new, scope).await?;
                    (old, new, found, Some(&rules))
                }
            }
        }
    };
    // Only a change that takes rows back asks what follows the table: one of no rows is answered as
    // Postgres does (DELETE 0), and one that only adds rows (an INSERT, a MERGE that matched none)
    // is followed as any write's rows are. (dbt deletes a model's matching keys on every run.)
    let takes_back = old.iter().any(|b| b.num_rows() > 0);
    if !takes_back && new.iter().all(|b| b.num_rows() == 0) && found.is_empty() {
        return Ok(j!({"rows": 0}));
    }
    // (its rows' locks are its own as it is written, or it is refused where another holds one: it waits for that as a transaction. More
    // rows than are locked: none, as a transaction's)
    let few = old.iter().map(|b| b.num_rows()).sum::<usize>().max(new.iter().map(|b| b.num_rows()).sum()) <= crate::locks::LOCK_MAX;
    let _writing = match few && WAITS.try_with(|w| *w).unwrap_or(false) {
        true => Some(crate::locks::writing(lake, &table, &crate::txn::held_keys(&meta, &rules, &stmt, &old, &new)?)?),
        false => None,
    };
    if takes_back {
        crate::views::can_follow(lake, &table).await?;
    } else if meta.looked_up {
        crate::views::can_follow_joined(lake, &table).await?;
    }
    // (an INSERT into a table a GROUP BY view joins too: its groups are worked out again from the rows the view has, M18b)
    if takes_back || meta.looked_up {
        if let Some(v) = crate::views::filling(lake, &table).await? {
            return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {table}'s rows: change them once it is (in a moment)"))); // (it reads them as they were; 40001 as the others say it: try again)
        }
    }
    // (a plain INSERT's keys must be new (23505: `constraints.rs`), and so must those a MERGE inserts. Two that a MERGE of new keys alone
    // inserts must still differ; an upsert's keep their own rule: `merge` keeps a key's first row, or refuses 21000)
    let plain = match &stmt {
        crate::write::Stmt::Insert(..) | crate::write::Stmt::InsertInto(..) => true,
        crate::write::Stmt::Merge(m) => may_hold_keys(lake, &table, &meta, m, upto, scope).await?,
        _ => false,
    };
    // (one that sets a key column moves rows to other keys, which must be new as a plain INSERT's are, its old rows' keys free:
    // `constraints::key_check`, as `txn::moved_keys` checks them on a node)
    let moves = stored.key_checked() && crate::txn::sets_key(&meta, &stmt);
    if moves {
        if let Err(e) = moved_in_order(lake, &table, &stored, &old, &new, upto).await {
            // (a key that another row holds is said first, as `txn::moved_keys` says it)
            if let Some(rows) = crate::rules::concat_conformed(&new)? {
                crate::constraints::key_check(lake, &table, &stored, crate::rules::concat_conformed(&old)?.as_ref(), &rows, false).await?;
            }
            return Err(e);
        }
    }
    let plain = plain || moves;
    if let crate::write::Stmt::Merge(m) = &stmt {
        if !plain && m.upsert.is_none() && stored.key_checked() {
            crate::constraints::distinct_keys(&stored, &table, &new)?;
        }
    }
    let looked = match &stmt {
        _ if insert => Looked::Shaped,
        crate::write::Stmt::Merge(m) if m.upsert.as_ref().is_some_and(|u| u.conflicts(&meta, &m.target).is_ok_and(|sets| sets.len() != 1)) => Looked::Unheld, // (`merge` went through `unheld`)
        _ => Looked::No,
    };
    // (an append table's rows are nobody's to load over, but an upsert's target may be loaded as it is looked for)
    let read = (!append || matches!(&stmt, crate::write::Stmt::Merge(m) if m.upsert.is_some())).then_some(upto);
    commit(lake, seq, &table, &stored, read, (old, new), job, plain, looked, (found, made_for), by).await
}

/// May a row of the table hold a key that MERGE `m` inserts? Not where it inserts none, nor where it matches on the key alone, comparing it
/// in the key's own type: it inserts only rows whose key no row holds. A writer a filter on the table's rows holds matched only the rows it reads: its new keys are
/// looked up in every row, so a MERGE's insert of a key a row it doesn't read holds is refused (23505), as a plain INSERT's is, and that
/// row isn't replaced. (An upsert's such rows were skipped or refused already: `merge`'s `unseen`.)
pub(crate) async fn may_hold_keys(lake: &Lake, table: &str, meta: &TableMeta, m: &Merge, upto: u64, scope: &crate::rights::Scope) -> Result<bool> {
    let inserts = m.upsert.is_some() || m.clauses.iter().any(|c| matches!(c.action, Action::Insert(..)));
    if !inserts || !m.on_key(meta) || scope.rows(&Privilege::Select, table).is_some() {
        return Ok(inserts);
    }
    Ok(match m.key_sources(meta) {
        _ if m.upsert.is_some() => false,
        Some(sources) => !compared_as_keys(lake, meta, &sources, m, upto, scope).await?,
        None => true,
    })
}

/// What of a change's new rows was looked at before `appends`, which doesn't look again.
#[derive(Clone, Copy, PartialEq)]
pub enum Looked {
    No,
    /// A plain INSERT's that `run` shaped for the table under this same lock (`How::Insert`): its rules, and no key twice.
    Shaped,
    /// A DO NOTHING's over all the table keeps unique (`unheld`), under this same lock: no row holds a value of theirs.
    Unheld,
}

/// A plain INSERT's rows into `table` (one with an enforced UNIQUE: `constraints.rs`), as of `upto`, shaped once
/// (`write::rows`, `How::Insert`: no key twice among them), and each held by its writer's INSERT filter (`write::held`); with
/// what their checks that keep or leave out a row found, which commit with them (`commit`).
async fn inserted(lake: &Lake, table: &str, stored: &std::sync::Arc<TableMeta>, query: &str, upto: u64, scope: &crate::rights::Scope) -> Result<(RecordBatch, Expected)> {
    let rules = stored.rules()?;
    let (rows, found) = crate::write::rows(lake, &session(lake, query, upto, scope).await?, &rules, table, query, crate::rules::How::Insert, scope).await?.into_parts();
    crate::write::held(lake, table, &rows, &rules.typed, scope).await?;
    Ok((rows, found))
}

/// A change's new rows (`new`: new versions, with their `_row_id`, and new rows) as `rules::shape` makes a change's (rows the
/// table holds): each batch checked (`rules::checked`), then through the checks that keep or leave out a row
/// (`rules::decided`, which asks the lake for a FOREIGN KEY's parents); with the change's old rows less those whose change was left out (`kept_back`), and what the checks
/// found. The leader's UPDATE and MERGE come here (their new versions are worked out from SQL, `rows_of`,
/// `txn::point_change`, not shaped), when the table has such checks: their rows are then not checked again (`appends`' `made_for`).
async fn decide_change(lake: &Lake, table: &str, meta: &TableMeta, rules: &crate::rules::Table, old: Vec<RecordBatch>, new: Vec<RecordBatch>, scope: &crate::rights::Scope) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>, Expected)> {
    let (mut kept, mut found) = (Vec::with_capacity(new.len()), Expected::default());
    // (a self-reference's parent may be in another batch of these rows: those are decided as one batch, after each is checked)
    let linked = rules.self_linked(table);
    let had = crate::links::Had::of(rules, &old)?;
    let host = crate::defaults::Node::new(lake, scope).over(had.as_ref());
    let mut checked = vec![];
    for b in new.into_iter().filter(|b| b.num_rows() > 0) {
        let rows = crate::rules::checked(rules, table, b, true, crate::defaults::base())?; // (an UPDATE may not empty a NOT NULL column; jsonb in its own form)
        if linked {
            checked.push(rows);
            continue;
        }
        let (rows, f) = crate::rules::decided(rules, table, rows, &host).await?;
        kept.push(rows);
        found.add(f)?;
    }
    if let Some(one) = crate::rules::concat_conformed(&checked)? {
        let (rows, f) = crate::rules::decided(rules, table, one, &host).await?;
        kept.push(rows);
        found.add(f)?;
    }
    Ok((kept_back(meta, rules, old, &mut found)?, kept, found))
}

/// A change's old rows (`old`), less those whose new version its checks left out (`found`'s dropped rows): such a row's change
/// is dropped, never the row, so it is neither replaced nor marked deleted. An old row is paired with a left-out new version by
/// `_row_id` (an UPDATE's, a MERGE's matched row: the new version keeps it), and in a keyed table by key too (an upsert's new
/// row for a key a row holds, which has no id yet). The rows taken back take theirs back from `rules`' whole-table rules'
/// totals too, in `found` (`rules::Table::taken`).
pub(crate) fn kept_back(meta: &TableMeta, rules: &crate::rules::Table, old: Vec<RecordBatch>, found: &mut Expected) -> Result<Vec<RecordBatch>> {
    let old = left(meta, old, found)?;
    crate::rules::taken(&rules, &old, crate::defaults::base(), found)?;
    Ok(old)
}

/// `kept_back`'s old rows, less those whose new version `found` left out.
fn left(meta: &TableMeta, old: Vec<RecordBatch>, found: &Expected) -> Result<Vec<RecordBatch>> {
    let Some((dropped, _)) = found.dropped.as_ref().filter(|(d, _)| d.num_rows() > 0) else { return Ok(old) };
    let by_id = dropped.column_by_name(ROW_ID).is_some_and(|c| c.null_count() < c.len());
    let key: Vec<String> = meta.key.iter().map(|c| meta.name_of(c).to_string()).collect(); // (the rows' SQL names)
    old.into_iter()
        .map(|o| {
            if o.num_rows() == 0 {
                return Ok(o);
            }
            let mut keep = BooleanArray::from(vec![true; o.num_rows()]);
            if by_id {
                keep = datafusion::arrow::compute::and(&keep, &crate::constraints::absent(&o, dropped, &[ROW_ID.to_string()])?)?;
            }
            if !key.is_empty() {
                keep = datafusion::arrow::compute::and(&keep, &crate::constraints::absent(&o, dropped, &key)?)?;
            }
            Ok(datafusion::arrow::compute::filter_record_batch(&o, &keep)?)
        })
        .collect()
}

/// What an UPDATE, DELETE or MERGE of `table` changes, as of commit `upto`: the old versions of
/// the rows it replaces (with their `_row_id`, `_created_at` and `_version`), and the new versions
/// (keeping their `_row_id` and `_created_at`) and new rows. A temporary table's too (`temp.rs`). `rules` are the table's,
/// as its entry gives them (`TableMeta::rules`): a MERGE's proposed rows are shaped for them.
///
/// A writer a grant's filter on the table's rows holds changes only rows it holds (step 6 piece 5c): UPDATE's (or DELETE's)
/// rows are read with SELECT's filter and that privilege's together (`Scope::writing`), a MERGE's clause's with its action's,
/// so a row the filter doesn't hold is left as it is; and each new version must meet UPDATE's filter and SELECT's, and each
/// row a MERGE inserts INSERT's, or the change is refused (`row_filter::held`: Postgres's WITH CHECK, its policy's USING when
/// it has none, and a SELECT policy's USING on an UPDATE's new rows).
///
/// `most`: the most rows an UPDATE or a DELETE may change (an autocommitted one's, `locks::LOCK_MAX`): its query is stopped as
/// soon as it finds more, and it is its leader's to carry out (`locks::Wide`). None: any number.
#[allow(clippy::too_many_arguments)]
pub async fn rows_of(lake: &Lake, table: &str, meta: &TableMeta, rules: &Arc<crate::rules::Table>, stmt: &crate::write::Stmt, upto: u64, scope: &crate::rights::Scope, most: Option<usize>) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let (old, new) = match stmt {
        crate::write::Stmt::Update(_, set, cond) => {
            crate::txn::refuse_change(lake, table, meta, stmt).await?;
            update(lake, table, meta, set, cond, upto, &scope.writing(&Privilege::Update, table), most).await?
        }
        crate::write::Stmt::Delete(_, cond) => (select(lake, table, meta, &[], &format!("FROM {} {}", from(table), filter(cond)), upto, &scope.writing(&Privilege::Delete, table), most).await?.0, vec![]),
        // (its queries read the target as `query::TARGET_NAME`, with its system columns, and the tables it names as it names them)
        crate::write::Stmt::Merge(m) => crate::query::TARGET.scope((table.to_string(), columns_named(m), reads_itself(m, table)), merge(lake, table, meta, rules, m, upto, scope)).await?,
        _ => bail!("not an UPDATE, DELETE or MERGE"),
    };
    // (a new row's moments are rounded to their places before its keys are named or locked: two values that round to one are one key,
    // `rules::typed::rounded`)
    let new = new.into_iter().map(|b| crate::rules::typed::rounded(rules, b, true)).collect::<Result<Vec<_>>>()?;
    // (its new versions: UPDATE's, and SELECT's too, so no UPDATE, MERGE or upsert moves a row out of what its writer may
    // read, as Postgres checks a SELECT policy on an UPDATE's new rows (11-20 audit M1); the rows a MERGE inserts, which
    // carry no id: INSERT's)
    for (privilege, versions) in [(Privilege::Update, true), (Privilege::Select, true), (Privilege::Insert, false)] {
        if let Some(f) = scope.rows(&privilege, table) {
            let marked = new.iter().map(|b| meta.typed_rows(b.clone())).collect::<Result<Vec<_>>>()?; // (as the table's columns are marked: a filter compares a jsonb as one)
            crate::row_filter::held(&lake.session_with(1), table, &marked, &f, versions, &privilege.to_string()).await?;
        }
    }
    Ok((old, new))
}

fn from(table: &str) -> String { format!("{} AS {}", crate::write::sql_name(table), q(table.rsplit('.').next().unwrap_or(table))) }

fn filter(cond: &Option<String>) -> String { cond.as_ref().map(|w| format!("WHERE {w}")).unwrap_or_default() }

/// Refuses a SET of a column that `columns`, `table`'s, haven't (42703), and one of its delete marker or a system column.
pub(crate) fn set_there(table: &str, columns: &[String], set: &[(String, String)], scope: &crate::rights::Scope) -> Result<()> {
    ensure!(set.iter().all(|(c, _)| !crate::text::NAMES.contains(&c.as_str())), crate::codes::coded("0A000", "system columns can't be set"));
    ensure!(set.iter().all(|(c, _)| c != "_deleted"), crate::codes::coded("42703", "UPDATE sets the table's own columns"));
    set.iter().try_for_each(|(c, _)| crate::rules::rows::named(table, columns, std::slice::from_ref(c), scope))
}

#[allow(clippy::too_many_arguments)]
async fn update(lake: &Lake, table: &str, meta: &TableMeta, set: &[(String, String)], cond: &Option<String>, upto: u64, scope: &crate::rights::Scope, most: Option<usize>) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    set_there(crate::temp::bare(table), &crate::rules::rows::row_columns(meta.columns().map(|(n, _)| n.to_string()), &[]), set, scope)?;
    select(lake, table, meta, set, &format!("FROM {} {}", from(table), filter(cond)), upto, scope, most).await
}

/// The old versions of the rows `rest` (FROM … WHERE …) selects, and, with `set`, their new ones.
#[allow(clippy::too_many_arguments)]
async fn select(lake: &Lake, table: &str, meta: &TableMeta, set: &[(String, String)], rest: &str, upto: u64, scope: &crate::rights::Scope, most: Option<usize>) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let (old, new, _) = select_as(lake, meta, Some(set).filter(|s| !s.is_empty()), None, rest, upto, &q(table.rsplit('.').next().unwrap_or(table)), scope, most, &[]).await?;
    Ok((old, new))
}

/// The text of one query of a change: target rows (old versions: `a`'s columns), and their new versions (`set`) or new rows
/// (`insert`: values for the table's columns), from `rest`; and the columns a RETURNING names of the tables beside (`returning::beside`).
fn chosen(meta: &TableMeta, set: Option<&[(String, String)]>, insert: Option<&[String]>, rest: &str, a: &str, beside: &[(String, String)]) -> String {
    let cols: Vec<&str> = meta.columns().map(|(c, _)| c).collect();
    let mut items = named_beside(beside);
    if insert.is_none() {
        items.extend(cols.iter().map(|c| format!("{a}.{} AS {}", q(c), q(&format!("__o_{c}")))));
        items.extend([ROW_ID, crate::text::CREATED, crate::text::VERSION].iter().map(|c| format!("{a}.{} AS {}", q(c), q(&format!("__s{c}"))))); // (`__s`: a column of the table named `created_at` is `__o_created_at`)
    }
    if let Some(set) = set {
        items.extend(cols.iter().map(|c| match set.iter().find(|(s, _)| s == *c) {
            Some((_, e)) => format!("({}) AS {}", crate::rules::rows::value(meta, c, e), q(&format!("__n_{c}"))),
            // (an unchanged column keeps the row's own value: a keyed table's `_deleted` too, so an
            // updated row isn't marked deleted, and rows not deleted keep NULL)
            None => format!("{a}.{} AS {}", q(c), q(&format!("__n_{c}"))),
        }));
    }
    if let Some(values) = insert {
        items.extend(cols.iter().zip(values).map(|(c, v)| format!("({}) AS {}", crate::rules::rows::value(meta, c, v), q(&format!("__n_{c}")))));
    }
    format!("SELECT {} {rest}", items.join(", "))
}

/// The columns a RETURNING names of the tables beside a change's own, as items of the change's query.
fn named_beside(beside: &[(String, String)]) -> Vec<String> { beside.iter().map(|(from, name)| format!("{from} AS {}", q(name))).collect() }

/// One query of a change: target rows (old versions: `a`'s columns), and their new versions
/// (`set`) or new rows (`insert`: values for the table's columns). `most`: as `rows_of` says.
#[allow(clippy::too_many_arguments)]
async fn select_as(lake: &Lake, meta: &TableMeta, set: Option<&[(String, String)]>, insert: Option<&[String]>, rest: &str, upto: u64, a: &str, scope: &crate::rights::Scope, most: Option<usize>, beside: &[(String, String)]) -> Result<Rows> {
    let sql = chosen(meta, set, insert, rest, a, beside);
    let ctx = session(lake, &sql, upto, scope).await?;
    read_rows(&ctx, &sql, meta, (set.is_some(), insert.is_some()), most, None, beside).await
}

/// A change's rows: their old versions, their new ones, and what a RETURNING reads beside them (`beside_of`).
type Rows = (Vec<RecordBatch>, Vec<RecordBatch>, Option<RecordBatch>);

/// The columns `beside` names of a change's rows, after each row's `_row_id` (NULL for a row it inserts), as `returning::read_beside`
/// takes them. None: none is asked.
fn beside_of(rows: &RecordBatch, beside: &[(String, String)]) -> Result<Option<RecordBatch>> {
    if beside.is_empty() {
        return Ok(None);
    }
    let id = rows.column_by_name(&format!("__s{ROW_ID}")).cloned().unwrap_or_else(|| datafusion::arrow::array::new_null_array(&DataType::Int64, rows.num_rows()));
    let schema = rows.schema();
    let (mut fields, mut columns) = (vec![Arc::new(Field::new(ROW_ID, id.data_type().clone(), true))], vec![id]);
    for (_, name) in beside {
        let i = schema.index_of(name)?;
        fields.push(schema.fields()[i].clone());
        columns.push(rows.column(i).clone());
    }
    Ok(Some(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?))
}

/// A change read more than the room it was given (`named_rows`); its caller says it in its own words.
#[derive(Debug)]
pub(crate) struct Full;

impl std::fmt::Display for Full {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a change read more than the room it was given") }
}

impl std::error::Error for Full {}

/// The rows of a query `sql` (as `chosen` wrote it) in `ctx`, as old and new versions. `most`: as `rows_of` says; `room`: the most
/// bytes they may take in memory (`named_rows`: a cascade's rows wait in its transaction, so a cascade stops at the room it has).
#[allow(clippy::too_many_arguments)]
async fn read_rows(ctx: &datafusion::prelude::SessionContext, sql: &str, meta: &TableMeta, (set, insert): (bool, bool), most: Option<usize>, room: Option<usize>, beside: &[(String, String)]) -> Result<Rows> {
    let planned = crate::engine::sql(ctx, &crate::asof::as_of(sql)?).await?;
    draws_apart(planned.logical_plan())?;
    let (mut found, mut batches, mut rows, mut held) = (planned.execute_stream().await?, vec![], 0, 0usize);
    while let Some(b) = found.next().await {
        batches.push(b?);
        rows += batches.last().map_or(0, RecordBatch::num_rows);
        held += batches.last().map_or(0, crate::answer::size);
        if most.is_some_and(|most| rows > most) {
            return Err(crate::locks::Wide.into()); // (its query stops here, however many more rows it would find)
        }
        if room.is_some_and(|room| held > room) {
            return Err(Full.into());
        }
    }
    let Some(first) = batches.first() else { return Ok((vec![], vec![], None)) };
    let all = concat_batches(&first.schema(), &batches)?;
    let beside = beside_of(&all, beside)?;
    let all = crate::zones::given(all, crate::write::zone_of(ctx).as_deref())?; // (a SET's text for a TIMESTAMPTZ, in the session's zone)
    let old = if !insert { vec![part(&all, meta, "__o_", true)?] } else { vec![] };
    let new = if set || insert { vec![part(&all, meta, "__n_", !insert)?] } else { vec![] };
    Ok((old, new, beside))
}

/// The rows of `table` that name one of `keys` (`on`: the join of its rows `t` to them, `n`), and with `set` their new versions, as of
/// `upto`: what an action of a FOREIGN KEY changes (`links::follow`). Every row, granted or not: the table's owner said the action.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn named_rows(lake: &Lake, table: &str, meta: &TableMeta, set: Option<&[(String, String)]>, on: &str, keys: &RecordBatch, upto: u64, room: usize) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let sql = chosen(meta, set, None, &format!("FROM {} AS t JOIN __pondra_keys AS n ON {on}", crate::write::sql_name(table)), "t", &[]);
    let ctx = crate::constraints::every_row(lake, &sql, upto).await?;
    ctx.register_batch("__pondra_keys", keys.clone())?;
    let (old, new, _) = read_rows(&ctx, &sql, meta, (set.is_some(), false), None, Some(room), &[]).await?;
    if !meta.list().columns.iter().any(|c| c.held.as_deref().is_some_and(|h| crate::type_names::rounded_to(h).is_some())) {
        return Ok((old, new)); // (nothing to round, and no rules to make)
    }
    // (the new rows' moments rounded to their places, as `rows_of` rounds a write's: before their keys are locked)
    let rules = meta.to_rules()?;
    let new = new.into_iter().map(|b| crate::rules::typed::rounded(&rules, b, true)).collect::<Result<Vec<_>>>()?;
    Ok((old, new))
}

/// The table's columns from the query's `prefix` ones, cast to their types as every write casts them
/// (`query::strict`: a fraction into an integer rounds, a value that won't go is an error), and (`ids`) the rows'
/// `_row_id`, `_created_at` (and, for old versions, `_version`) after them.
fn part(all: &RecordBatch, meta: &TableMeta, prefix: &str, ids: bool) -> Result<RecordBatch> {
    let target = crate::column_types::parsing(meta.schema()?, |n| meta.held_of(n)); // (an INET column's text is read as one: `fit::strict_to`)
    let get = |name: &str| all.column_by_name(name).cloned().with_context(|| format!("{name}?"));
    let mut fields: Vec<Arc<Field>> = target.fields().to_vec();
    // (from its own field: a MERGE's INSERT in a Spark session's zone marks its values, `fit::strict_from`)
    let given = |f: &Field| -> Result<ArrayRef> {
        let at = all.schema().index_of(&format!("{prefix}{}", f.name())).with_context(|| format!("{prefix}{}?", f.name()))?;
        crate::rules::fit::strict_from(all.column(at), all.schema().field(at), f)
    };
    let mut columns = target.fields().iter().map(|f| given(f)).collect::<Result<Vec<ArrayRef>>>()?;
    if ids {
        let old = if prefix == "__o_" { vec![crate::text::VERSION] } else { vec![] };
        for c in [ROW_ID, crate::text::CREATED].into_iter().chain(old) {
            let v = get(&format!("__s{c}"))?;
            fields.push(Arc::new(Field::new(c, v.data_type().clone(), true)));
            columns.push(v);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// The texts a MERGE or an upsert was written with: its source, ON, and its clauses' conditions and values.
fn texts(m: &Merge) -> impl Iterator<Item = &str> {
    fn set(set: &[(String, String)]) -> Vec<&str> { set.iter().map(|(_, v)| v.as_str()).collect() }
    let clauses = m.clauses.iter().flat_map(|c| {
        let values = match &c.action {
            Action::Update(sets) => set(sets),
            Action::Insert(_, values) => values.iter().map(String::as_str).collect(),
            Action::Delete => vec![],
        };
        c.when.as_deref().into_iter().chain(values)
    });
    // (an upsert's clauses are made of these when it runs: `Upsert::merge`)
    let update = m.upsert.iter().filter_map(|u| u.update.as_ref()).flat_map(|(set, when)| when.as_deref().into_iter().chain(set.iter().map(|(_, v)| v.as_str())));
    [m.source.as_str(), m.on.as_str()].into_iter().chain(clauses).chain(update)
}

/// Does a MERGE name a system column itself (`USING (SELECT _row_id AS r, … FROM s)`), and `_deleted`? Then its tables are read
/// with them, as any statement that names one reads them (`query::TARGET`, `mentioned::columns`).
fn columns_named(m: &Merge) -> (bool, bool) { texts(m).map(crate::mentioned::columns).fold((false, false), |(s, d), (s2, d2)| (s || s2, d || d2)) }

/// Does a MERGE read its target by its own name, past its target: in its source (`USING (SELECT * FROM t WHERE …)`), or in
/// a subquery of its ON or a clause's? Then its queries read the table by that name too (`query::TARGET`).
fn reads_itself(m: &Merge, table: &str) -> bool {
    let name = table.rsplit('.').next().unwrap_or(table);
    let reads = |t: &str| crate::text::mentions(t, name);
    reads(&m.source) || texts(m).skip(1).any(|t| crate::text::contains_ci(t, "select") && reads(t))
}

async fn merge(lake: &Lake, table: &str, meta: &TableMeta, rules: &Arc<crate::rules::Table>, m: &Merge, upto: u64, scope: &crate::rights::Scope) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let what = if m.upsert.is_some() { "INSERT … ON CONFLICT" } else { "MERGE" };
    // (read from the statement before `m` is rebound to the MERGE it becomes below, whose `upsert` is None)
    let upsert = m.upsert.is_some();
    let merge_stmt = m.sql.trim_start().get(..5).is_some_and(|w| w.eq_ignore_ascii_case("MERGE")); // (an UPDATE … FROM keeps its message)
    let mut built;
    let mut proposed = None;
    let mut conflict = vec![]; // (an upsert's conflict columns: `unseen` and `as_proposed` below)
    let m = match &m.upsert {
        Some(u) => {
            let given = u.given(meta, &m.target)?; // (its width and conflict columns are checked before its rows are worked out)
            let sets = u.conflicts(meta, &m.target)?;
            let mut rows = proposed_rows(lake, table, meta, rules, &given, u, upto, scope).await?;
            let [on] = &sets[..] else {
                return Ok((vec![], vec![unheld(lake, table, rows, &sets, upto).await?]));
            };
            conflict = on.clone();
            // (one row of VALUES, an ORM's upsert, can't repeat a key: its rows aren't looked at for one)
            if !crate::rules::rows::one_row(&u.parsed) && crate::rules::keys::twice(&rows, on, &[])?.is_some() {
                // A DO UPDATE refuses a key a second time, as Postgres does; Postgres lets a second row through when the first
                // one's DO UPDATE WHERE failed on the existing key, and so is this refusal too.
                if u.update.is_some() {
                    return Err(upserts_twice());
                }
                rows = first_of_each(&rows, &sets)?;
            }
            built = u.merge(meta, m, &given, on);
            // (its target read narrowed to the keys it proposes: `narrowed`)
            if let Some(keys) = narrowed(&rows, on, &q(&m.alias)) {
                built.on = format!("{} AND {keys}", built.on);
            }
            proposed = Some(rows);
            &built
        }
        None => m,
    };
    steady(lake, m, what, upto, scope).await?;
    let (t, a, s, on) = (format!("{} AS {}", crate::query::TARGET_NAME, q(&m.alias)), q(&m.alias), &m.source, &m.on); // (`query::TARGET`)
    // Each target row takes at most one source row (else which one's values?). A DELETE … USING deletes a row once
    // however many match it, as Postgres does, and so does an UPDATE … FROM that takes no value of theirs (`sets_alone`). An upsert's keys are unique by now (`first_of_each`, or refused above).
    let twice = !m.semi && !upsert;
    let matched_twice = || match merge_stmt {
        true => crate::codes::coded("21000", "MERGE command cannot affect row a second time: ensure that not more than one source row matches any one target row"),
        false => crate::codes::coded("21000", format!("a row of {table} matches more than one source row, and the UPDATE takes its values from them: make its FROM give one row for each (add them up, or DISTINCT ON)")),
    };
    // An upsert whose writer a filter on the table's rows holds matched only the rows it reads. A key a row it doesn't read holds
    // conflicts all the same, as Postgres's does (its unique index sees every row): DO NOTHING skips that row, and DO UPDATE is
    // refused 42501, as Postgres refuses a conflict's row its policy hides. (Postgres first tries the DO UPDATE's WHERE on that
    // row, and skips it if the WHERE doesn't hold; Pondra never runs a writer's expression on a row the writer can't read, so it
    // refuses whatever the WHERE.)
    let beside = crate::returning::beside(); // (of an UPDATE … FROM, a DELETE … USING and a MERGE)
    let unseen = (!conflict.is_empty() && scope.rows(&Privilege::Select, table).is_some()).then_some(&conflict);
    let updates = m.clauses.iter().any(|c| matches!(c.action, Action::Update(_)));
    let clauses = async {
        if let Some(done) = one_pass(lake, table, meta, m, (what, merge_stmt), twice, upto, scope, &beside).await? {
            return done.ok_or_else(&matched_twice);
        }
        // (a target row a WHEN MATCHED takes for two source rows: one no clause takes changes nothing, as in `one_pass`. The CASE
        // is compared with `>`: one compared with `=` DataFusion turns into ANDs, which work out every WHEN on every row; and it
        // reads ON first, so a WHEN of the source's columns alone isn't pushed under the join onto rows it leaves out)
        let takes: Vec<String> = m.clauses.iter().filter(|c| c.kind == Kind::Matched).map(|c| format!("WHEN coalesce(({}), false) THEN 1", c.when.as_deref().unwrap_or("true"))).collect();
        // (the source is read again by each clause, and by the check below: one that draws a volatile function, `random()` in a
        // subquery or a view, could give a row other values each time, so it could take two clauses or none: 12-01 audit M1)
        // (but ON false matches nothing: its NOT MATCHED BY SOURCE clauses take every target row and read no source row, and one
        // NOT MATCHED clause reads each source row once; pondra.spark's insertInto(overwrite=True): 12-02 audit M5)
        let once = m.on.trim().eq_ignore_ascii_case("false") && m.clauses.iter().filter(|c| c.kind == Kind::NotMatched).count() <= 1;
        let drawn_here = || crate::codes::coded("0A000", format!("{what}: a source with a volatile function (random()) isn't taken here: its clauses read it one by one, so a row could be drawn differently for each and take two clauses or none. Work it out into a table first (CREATE TEMPORARY TABLE … AS SELECT …, random() AS r) and merge from that"));
        let mut several = false;
        if twice && !takes.is_empty() {
            let twice = format!("SELECT {a}.{} FROM {t} JOIN {s} ON {on} WHERE CASE WHEN NOT coalesce(({on}), false) THEN 0 {} END > 0 GROUP BY 1 HAVING count(*) > 1 LIMIT 1", q(ROW_ID), takes.join(" "));
            let ctx = session(lake, &twice, upto, scope).await?;
            let check = crate::engine::sql(&ctx, &twice).await?;
            // (this check reads the source too, so its plan tells whether the source draws: no session of its own; ON and the
            // WHENs draw nothing by now, `steady`)
            if drawn(check.logical_plan()) {
                return Err(drawn_here());
            }
            if check.count().await? > 0 {
                let Writes::Set(set) = writes(meta, what, &m.clauses[0])? else { return Err(matched_twice()) };
                let sql = chosen(meta, Some(set), None, &format!("FROM {t} JOIN {s} ON {on}"), &a, &[]);
                several = !merge_stmt && sets_alone(crate::engine::sql(&session(lake, &sql, upto, scope).await?, &crate::asof::as_of(&sql)?).await?.logical_plan(), &m.alias);
                if !several {
                    return Err(matched_twice());
                }
            }
        } else if m.clauses.len() > 1 && !upsert && !once {
            // (an upsert's source is its proposed rows, worked out once: `proposed_rows`)
            let sql = format!("SELECT * FROM {s}");
            if drawn(crate::engine::sql(&session(lake, &sql, upto, scope).await?, &crate::asof::as_of(&sql)?).await?.logical_plan()) {
                return Err(drawn_here());
            }
        }
        let (mut old, mut new, mut others) = (vec![], vec![], vec![]);
        for (i, c) in m.clauses.iter().enumerate() {
            // A row takes the first clause of its kind whose condition holds, and a clause's condition is worked out only on
            // the rows no earlier one took: a CASE, whose WHENs are tried in turn. (Of whole numbers, compared with `>`:
            // DataFusion turns a CASE of booleans, or one compared with `=`, into ANDs, which work out every side on every
            // row: 11-30 audit M1.)
            let earlier: Vec<String> = m.clauses[..i].iter().filter(|e| e.kind == c.kind).map(|e| format!("WHEN ({}) THEN 0 ", e.when.as_deref().unwrap_or("true"))).collect();
            let this = c.when.as_deref().unwrap_or("true");
            // And only on rows of its kind. DataFusion pushes a condition of one side's columns under the join, onto rows the
            // join leaves out (a WHEN NOT MATCHED's `10 / s.d` on a matched row's 0): a MATCHED clause's CASE reads ON first, so
            // it stays where both sides are; a NOT MATCHED or BY SOURCE clause's is worked out after its anti join, which a LIMIT
            // keeps it above (11-30 audit M1).
            let plain = c.when.is_none() && earlier.is_empty();
            let when = match (c.kind, earlier.is_empty()) {
                _ if plain => "true".to_string(),
                (Kind::Matched, _) if !m.semi => format!("CASE WHEN NOT coalesce(({on}), false) THEN 0 {}WHEN ({this}) THEN 1 ELSE 0 END > 0", earlier.concat()),
                (_, true) => format!("coalesce(({this}), false)"),
                (_, false) => format!("CASE {}WHEN ({this}) THEN 1 ELSE 0 END > 0", earlier.concat()),
            };
            const AFTER: &str = "LIMIT 9223372036854775807"; // (no rule moves a filter under a LIMIT, nor drops one that takes rows)
            let target_columns = || meta.columns().map(|(c, _)| c).chain([ROW_ID, crate::text::CREATED, crate::text::VERSION]).map(|c| format!("{a}.{}", q(c))).collect::<Vec<_>>().join(", ");
            // (joins, never a subquery's WHERE: there `s.id` would be a field of a column `s` of the target, which Postgres
            // reads as the source's column; in a join both are in scope, and the alias wins)
            let rest = match (c.kind, plain, read_as(s).filter(|_| c.kind == Kind::NotMatched)) {
                (Kind::Matched, _, _) if m.semi && beside.is_empty() => format!("FROM {t} LEFT SEMI JOIN {s} ON {on} WHERE {when}"),
                (Kind::Matched, _, _) => format!("FROM {t} JOIN {s} ON {on} WHERE {when}"),
                (Kind::NotMatched, false, Some(n)) => format!("FROM (SELECT * FROM {s} LEFT ANTI JOIN {t} ON {on} {AFTER}) AS {n} WHERE {when}"),
                (Kind::NotMatched, _, _) => format!("FROM {s} LEFT ANTI JOIN {t} ON {on} WHERE {when}"),
                (Kind::NotMatchedBySource, false, _) => format!("FROM (SELECT {} FROM {t} LEFT ANTI JOIN {s} ON {on} {AFTER}) AS {a} WHERE {when}", target_columns()),
                (Kind::NotMatchedBySource, true, _) => format!("FROM {t} LEFT ANTI JOIN {s} ON {on} WHERE {when}"),
            };
            // (a row of the target that no source row matches has none beside it)
            let read: &[(String, String)] = if c.kind == Kind::NotMatchedBySource { &[] } else { &beside };
            let (o, n, b) = match writes(meta, what, c)? {
                Writes::Set(set) => select_as(lake, meta, Some(set), None, &rest, upto, &a, &scope.writing(&Privilege::Update, table), None, read).await?,
                Writes::Delete => select_as(lake, meta, None, None, &rest, upto, &a, &scope.writing(&Privilege::Delete, table), None, read).await?,
                Writes::Row(values) => {
                    let (o, n, b) = select_as(lake, meta, None, Some(&values), &rest, upto, &a, scope, None, read).await?;
                    match unseen {
                        Some(on) => (o, not_unseen(lake, table, n, on, updates, upto).await?, b),
                        None => (o, n, b),
                    }
                }
            };
            // (a DELETE … USING joined for its RETURNING: a row deleted once, however many rows match it; an UPDATE's changed once)
            old.extend(if several || m.semi && !beside.is_empty() { first_matches(o)? } else { o });
            new.extend(if several { first_matches(n)? } else { n });
            others.extend(b);
        }
        if !beside.is_empty() {
            crate::returning::read_beside(others);
        }
        Ok::<_, anyhow::Error>((old, new))
    };
    match proposed {
        Some(rows) => {
            let rows = Arc::new(meta.typed_rows(rows)?); // (a date sent as text is the table's then: `as_proposed` finds its place)
            let (old, new) = PROPOSED.scope(rows.clone(), clauses).await?;
            Ok((old, as_proposed(new, &rows, &conflict)?))
        }
        None => clauses.await,
    }
}

/// Old versions of rows, each row once (by its `_row_id`).
fn first_matches(rows: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::AsArray;
    let mut seen = std::collections::HashSet::new();
    rows.iter().map(|b| {
        let ids = b.column_by_name(ROW_ID).and_then(|c| c.as_primitive_opt::<datafusion::arrow::datatypes::Int64Type>()).context("_row_id?")?;
        let first: BooleanArray = ids.iter().map(|id| Some(seen.insert(id))).collect();
        Ok(datafusion::arrow::compute::filter_record_batch(b, &first)?)
    }).collect()
}

/// The name a MERGE's source is read by in a NOT MATCHED clause's own query, its anti join wrapped (`merge`): its alias
/// (`USING (VALUES …) AS s(id, x)`, `USING src AS s`), its table's name (`USING db.src`: `src`, the name `merge_of` writes
/// the clause's names with), or one of its own for a subquery with none, whose names are bare. None for another source (a
/// table function's), which is read unwrapped. (Every source is wrapped, or a WHEN of its columns is worked out under the join
/// on rows the join leaves out: `10 / src.d` on a matched row's 0, 12-01 audit M1.)
fn read_as(source: &str) -> Option<String> {
    let ast::Statement::Query(query) = crate::parsed::once(&format!("SELECT 1 FROM {source}")).ok()?.pop()? else { return None };
    let ast::SetExpr::Select(select) = *query.body else { return None };
    match &select.from.first()?.relation {
        ast::TableFactor::Table { alias: Some(a), args: None, .. } | ast::TableFactor::Derived { alias: Some(a), .. } => Some(a.name.to_string()),
        ast::TableFactor::Table { name, alias: None, args: None, .. } => name.0.last().and_then(|p| p.as_ident()).map(|i| i.to_string()),
        ast::TableFactor::Derived { alias: None, .. } => Some("__pondra_source".into()),
        _ => None,
    }
}

/// Does a plan draw a volatile function anywhere, its subqueries' and its views' included (a view's query is inlined as
/// the statement is planned: `LogicalPlanBuilder::scan`)? For a MERGE's source (`merge`).
fn drawn(plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    crate::optimize::any_step(plan, &mut |p| p.expressions().iter().any(|e| e.is_volatile()))
}

/// The query of a `SET (a, b) = (SELECT x, y …)` is read once a column (`said::ONE_OF`), so a value drawn under its items
/// (`random()` in a subquery, a view, a function's body) would be another one in each: refused. One that an item draws itself
/// is that column's alone.
fn draws_apart(plan: &datafusion::logical_expr::LogicalPlan) -> Result<()> {
    use crate::optimize::{any_expr, any_step};
    use datafusion::logical_expr::{Expr, LogicalPlan};
    let one_of = |p: &LogicalPlan| matches!(&p.schema().fields()[..], [f] if f.name() == crate::rules::said::ONE_OF);
    let apart = |e: &Expr| match e {
        Expr::ScalarSubquery(q) if one_of(&q.subquery) => match q.subquery.as_ref() {
            LogicalPlan::Projection(p) => drawn(&p.input),
            p => drawn(p),
        },
        _ => false,
    };
    let found = any_step(plan, &mut |p| any_expr(p, &mut |e| apart(e)));
    ensure!(!found, crate::codes::coded("0A000", "SET (a, b) = (SELECT …): the query is read once a column, and draws a value (random()) under them that would be another in each: write UPDATE t SET a = s.a, b = s.b FROM (SELECT …) AS s"));
    Ok(())
}

/// A MERGE's ON and WHENs, refused when one may answer differently each time it is worked out (`random() < 0.5`): each
/// column's CASE and each clause's query work a condition out again, so a row could take two clauses, or one clause with
/// another's values, or none (11-29 and 11-30 audit M1).
async fn steady(lake: &Lake, m: &Merge, what: &str, upto: u64, scope: &crate::rights::Scope) -> Result<()> {
    let whens = m.clauses.iter().filter_map(|c| Some(("a WHEN", c.when.as_deref()?)));
    match drawing(lake, std::iter::once(("ON", m.on.as_str())).chain(whens), upto, scope).await? {
        Some(part) => Err(unsteady(what, part)),
        None => Ok(()),
    }
}

/// The first of these conditions, by the name it comes with, that calls a function which draws its value: one known by its name, as the
/// session registers it. (What doesn't parse is refused as its plan is.)
async fn drawing<'a>(lake: &Lake, conditions: impl Iterator<Item = (&'a str, &'a str)>, upto: u64, scope: &crate::rights::Scope) -> Result<Option<&'a str>> {
    use std::ops::ControlFlow;
    let calls = |e: &ast::Expr, which: &dyn Fn(&ast::Function) -> bool| crate::walk::visit_expressions(e, |x| if matches!(x, ast::Expr::Function(f) if which(f)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
    // (most call none, an upsert's `t.k = s.k`: no session is made to look one up, 12-01 audit L10)
    let calling: Vec<_> = conditions.filter_map(|(part, text)| Some((part, expr(text)?))).filter(|(_, e)| calls(e, &|_| true)).collect();
    if calling.is_empty() {
        return Ok(None);
    }
    let ctx = session(lake, "", upto, scope).await?;
    let state = ctx.state();
    let volatile = |name: &str| state.scalar_functions().get(name).is_some_and(|f| f.signature().volatility == datafusion::logical_expr::Volatility::Volatile);
    let draws = |f: &ast::Function| volatile(crate::text::object(&f.name).rsplit('.').next().unwrap_or_default());
    Ok(calling.into_iter().find(|(_, e)| calls(e, &draws)).map(|(part, _)| part))
}

fn unsteady(what: &str, part: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{what}: {part} with a volatile function (random()) isn't taken: a condition is worked out more than once, so a row could take two clauses or none. Work it out into a table first (CREATE TEMPORARY TABLE … AS SELECT …, random() AS r) and compare its column"))
}

/// What a MERGE clause writes, checked against the table: an UPDATE's SET, an INSERT's value for each of the table's
/// columns in order (a column it leaves out takes DEFAULT), or nothing (a DELETE).
enum Writes<'c> {
    Set(&'c [(String, String)]),
    Row(Vec<String>),
    Delete,
}

fn writes<'c>(meta: &TableMeta, what: &str, c: &'c Clause) -> Result<Writes<'c>> {
    match (&c.action, c.kind) {
        (Action::Insert(..), Kind::Matched | Kind::NotMatchedBySource) => bail!(crate::codes::coded("42601", "MERGE: INSERT goes with WHEN NOT MATCHED")),
        (Action::Update(_) | Action::Delete, Kind::NotMatched) => bail!(crate::codes::coded("42601", "MERGE: WHEN NOT MATCHED takes an INSERT")),
        (Action::Update(set), _) => {
            if let Some((c, _)) = set.iter().find(|(c, _)| !meta.columns().any(|(n, _)| n == c)) {
                return Err(crate::codes::coded("42703", format!("{what}: column \"{c}\" of its table does not exist")));
            }
            ensure!(set.iter().all(|(c, _)| !crate::text::NAMES.contains(&c.as_str())), crate::codes::coded("42703", format!("{}: UPDATE sets the table's own columns", what)));
            Ok(Writes::Set(set))
        }
        (Action::Delete, _) => Ok(Writes::Delete),
        (Action::Insert(columns, values), _) => {
            // (no list: the table's first columns, as many as the values, as an INSERT's: `write::implicit`)
            let given = if columns.is_empty() { crate::write::implicit(&meta.sql_names(), Some(values.len())).to_vec() } else { columns.clone() }; // (SQL's order)
            if given.len() != values.len() {
                let what = if values.len() > given.len() { "INSERT has more expressions than target columns" } else { "INSERT has more target columns than expressions" };
                return Err(crate::codes::coded("42601", format!("{what} (MERGE: INSERT gives {} values for {} columns)", values.len(), given.len())));
            }
            ensure!(given.iter().all(|c| meta.columns().any(|(n, _)| n == c)), crate::codes::coded("42703", "MERGE: INSERT names the table's own columns"));
            // (a column the clause leaves out takes its default, as `select_as` gives it: NULL with none)
            Ok(Writes::Row(meta.columns().map(|(c, _)| given.iter().position(|g| g == c).map_or("DEFAULT".into(), |i| values[i].clone())).collect()))
        }
    }
}

/// A MERGE's clauses in one join, its source read once (zip1128/M1): `FROM s LEFT JOIN t` (`t JOIN s` when every clause
/// is MATCHED), each row taking the first clause of its kind whose condition holds, as `merge`'s loop reads them, and
/// (`twice`) the target rows matched twice found in the same answer: `Some(None)` then, but for an UPDATE … FROM that changes
/// each of them alike (`sets_alone`). Its rows split by clause into old and new as `select_as` gives them. None where it saves no join, or where the clauses read with different scopes (a
/// filter on the table's rows in a grant: UPDATE's, DELETE's and INSERT's differ), or for WHEN NOT MATCHED BY SOURCE and
/// DELETE … USING: `merge` runs a join for each clause there.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn one_pass(lake: &Lake, table: &str, meta: &TableMeta, m: &Merge, (what, merge_stmt): (&str, bool), twice: bool, upto: u64, scope: &crate::rights::Scope, beside: &[(String, String)]) -> Result<Option<Option<(Vec<RecordBatch>, Vec<RecordBatch>)>>> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    // (a NOT MATCHED clause's bare name is the source's, read as such only where it sees the source alone: `sourced` left one)
    let bare = |c: &Clause| match (&c.action, c.kind) {
        (Action::Insert(_, values), Kind::NotMatched) => c.when.iter().chain(values).filter(|t| !crate::rules::rows::is_word(t)).any(|t| expr(t).is_none_or(|mut e| sourced(&mut e, None, &[]))),
        _ => false,
    };
    if m.semi || m.clauses.iter().any(|c| c.kind == Kind::NotMatchedBySource || bare(c)) || scope.filtered(table) || usize::from(twice) + m.clauses.len() < 2 {
        return Ok(None);
    }
    let writes = m.clauses.iter().map(|c| writes(meta, what, c)).collect::<Result<Vec<_>>>()?;
    let (t, a, s, on) = (format!("{} AS {}", crate::query::TARGET_NAME, q(&m.alias)), q(&m.alias), &m.source, &m.on); // (`query::TARGET`)
    let cols: Vec<&str> = meta.columns().map(|(c, _)| c).collect();
    let matched = format!("{a}.{} IS NOT NULL", q(ROW_ID)); // (a target row's id is never NULL: NULL is a source row no row matched)
    let every_matched = m.clauses.iter().all(|c| c.kind == Kind::Matched);
    let olds = m.clauses.iter().any(|c| c.kind == Kind::Matched);
    // Clause i's CASE, as lazy as Postgres is: a row takes the first clause of its kind whose WHEN holds, and a clause's WHEN is
    // worked out only for the rows of its kind no earlier clause of its kind took, its value only for the rows it takes. A
    // CASE's WHEN is evaluated on the rows no earlier WHEN held for, and its THEN on those its WHEN holds for, where an AND
    // works out both of its sides on every row (a WHEN NOT MATCHED's `10 / s.d > 1` on a matched row whose d is 0: 11-29 audit M1).
    let when = |c: &Clause| match &c.when {
        None => "true".to_string(),
        Some(w) => format!("coalesce(({w}), false)"),
    };
    let taken = |i: usize, column: &str, then: &str| {
        let c = &m.clauses[i];
        let boolean = meta.columns().find(|(n, _)| *n == column).is_some_and(|(_, t)| t.eq_ignore_ascii_case("Boolean"));
        // (a value that can't fail, `plain_value`, needs no CASE: only the rows the clause takes are read, `news_of`)
        if !boolean && plain_value(then) {
            return format!("({then})");
        }
        let other = if c.kind == Kind::Matched { format!("NOT ({matched})") } else { matched.clone() };
        let earlier: String = m.clauses[..i].iter().filter(|e| e.kind == c.kind).map(|e| format!(" WHEN {} THEN NULL", when(e))).collect();
        // (a boolean's CASE goes through a whole number: DataFusion turns a CASE of booleans with fewer than three WHENs into
        // ANDs, which work out its value on every row: 11-30 audit M1)
        match boolean {
            true => format!("CAST(CASE WHEN {other} THEN NULL{earlier} WHEN {} THEN CAST(CAST(({then}) AS BOOLEAN) AS TINYINT) END AS BOOLEAN)", when(c)),
            false => format!("CASE WHEN {other} THEN NULL{earlier} WHEN {} THEN ({then}) END", when(c)),
        }
    };
    let new = |i: usize, c: &str| q(&format!("__n{i:03}_{c}")); // (fixed width: clause 1's `1_x` is never clause 11's `_x`)
    let mut items = named_beside(beside);
    if olds {
        items.extend(cols.iter().map(|c| format!("{a}.{} AS {}", q(c), q(&format!("__o_{c}")))));
        items.extend([ROW_ID, crate::text::CREATED, crate::text::VERSION].iter().map(|c| format!("{a}.{} AS {}", q(c), q(&format!("__s{c}")))));
    } else {
        items.push(format!("{a}.{} AS {}", q(ROW_ID), q(&format!("__s{ROW_ID}")))); // (for `twice` alone)
    }
    for (i, w) in writes.iter().enumerate() {
        match w {
            Writes::Set(set) => items.extend(cols.iter().filter_map(|c| set.iter().find(|(n, _)| n == c).map(|(_, e)| format!("{} AS {}", taken(i, c, &crate::rules::rows::value(meta, c, e)), new(i, c))))),
            Writes::Row(values) => items.extend(cols.iter().zip(values).map(|(c, v)| format!("{} AS {}", taken(i, c, &crate::rules::rows::value(meta, c, v)), new(i, c)))),
            Writes::Delete => {}
        }
    }
    // (the clause a row takes, each kind's WHENs worked out only on its own rows, in order)
    let of_kind = |k: Kind| {
        // (a clause with no WHEN takes every row left: the clauses after it are never reached)
        let mut whens: Vec<String> = vec![];
        let mut otherwise = None;
        for (i, c) in m.clauses.iter().enumerate().filter(|(_, c)| c.kind == k) {
            if c.when.is_none() {
                otherwise = Some(i);
                break;
            }
            whens.push(format!("WHEN {} THEN {i}", when(c)));
        }
        match (whens.is_empty(), otherwise) {
            (true, None) => "NULL".to_string(),
            (true, Some(i)) => i.to_string(),
            (false, _) => format!("CASE {}{} END", whens.join(" "), otherwise.map_or(String::new(), |j| format!(" ELSE {j}"))),
        }
    };
    items.push(format!("CASE WHEN {matched} THEN {} ELSE {} END AS __clause", of_kind(Kind::Matched), of_kind(Kind::NotMatched)));
    let from = if every_matched { format!("FROM {t} JOIN {s} ON {on}") } else { format!("FROM {s} LEFT JOIN {t} ON {on}") };
    let sql = format!("SELECT {} {from}", items.join(", "));
    let ctx = session(lake, &sql, upto, scope).await?;
    // A NOT MATCHED clause sees the source's columns alone, as in Postgres and in `merge`'s own join for it (an anti join):
    // it is planned on the source first, so one that names the target is refused as it is there, not read as NULL here.
    // Its values' own fields, each column's, are kept (`marks`): the CASE a clause's value is taken in drops what a field
    // says of its value, as a MERGE's INSERT in a Spark session's zone marks its text (`fit::strict_from`, 12-05 audit H3).
    // (a clause whose values are plain source columns or literals, and that has no WHEN, names nothing that query refuses and
    // has no CASE to drop a mark: no query, and `news_of` reads the batch's own fields, None)
    let source = source_name(&m.source);
    let mut marks = vec![Some(vec![]); writes.len()];
    for (i, (c, w)) in m.clauses.iter().zip(&writes).enumerate().filter(|(_, (c, _))| c.kind == Kind::NotMatched) {
        let Writes::Row(values) = w else { continue };
        let values: Vec<String> = cols.iter().zip(values).map(|(col, v)| crate::rules::rows::value(meta, col, v)).collect();
        if c.when.is_none() && from_source(&values, source.as_ref()) {
            marks[i] = None;
            continue;
        }
        let values: Vec<String> = values.iter().enumerate().map(|(k, v)| format!("({v}) AS __v{k}")).collect();
        let alone = format!("SELECT {} FROM {s} WHERE coalesce(({}), false)", values.join(", "), c.when.as_deref().unwrap_or("true"));
        marks[i] = Some(crate::engine::planned(&ctx, &crate::asof::as_of(&alone)?).await?.schema().fields().iter().map(|f| f.metadata().clone()).collect());
    }
    let planned = crate::engine::sql_from(&ctx, &crate::asof::as_of(&sql)?, None, &[]).await?; // (its source query: its columns noted)
    // (a volatile WHEN `steady` didn't know by its name: refused as it is there, never drawn again for each column's CASE)
    let drawn_again = match planned.logical_plan() {
        datafusion::logical_expr::LogicalPlan::Projection(p) => p.expr.iter().any(|e| e.is_volatile() && !matches!(e, datafusion::logical_expr::Expr::Alias(a) if a.name.starts_with("__n"))),
        _ => true,
    };
    if drawn_again {
        return Err(unsteady(what, "a WHEN"));
    }
    draws_apart(planned.logical_plan())?;
    let alone = !merge_stmt && sets_alone(planned.logical_plan(), &m.alias);
    let mut answer = planned.execute_stream().await?;
    let zone = crate::write::zone_of(&ctx);
    let (mut old, mut new_rows, mut others) = (vec![vec![]; writes.len()], vec![vec![]; writes.len()], vec![vec![]; writes.len()]);
    let (mut seen, mut several) = (std::collections::HashSet::new(), false);
    while let Some(b) = answer.next().await {
        let b = b?;
        let clause = b.column_by_name("__clause").context("__clause?")?;
        for (i, w) in writes.iter().enumerate() {
            let take = datafusion::arrow::compute::kernels::cmp::eq(clause, &datafusion::arrow::array::Int64Array::new_scalar(i as i64))?;
            if take.true_count() == 0 {
                continue;
            }
            let rows = datafusion::arrow::compute::filter_record_batch(&b, &take)?;
            // A target row changed twice, by a WHEN MATCHED that takes a second source row's match, is refused, as Postgres
            // refuses it; a match no clause takes, or one only NOT MATCHED clauses look at, changes nothing (11-29 audit L1).
            if twice && !several && m.clauses[i].kind == Kind::Matched {
                let ids = rows.column_by_name(&format!("__s{ROW_ID}")).and_then(|c| c.as_primitive_opt::<Int64Type>()).context("__s_row_id?")?;
                several = ids.iter().flatten().any(|id| !seen.insert(id));
                if several && !alone {
                    return Ok(Some(None));
                }
            }
            others[i].extend(beside_of(&rows, beside)?);
            if !matches!(w, Writes::Row(_)) {
                old[i].push(part(&rows, meta, "__o_", true)?);
            }
            if !matches!(w, Writes::Delete) {
                let news = news_of(&rows, &cols, i, marks[i].as_deref(), matches!(w, Writes::Set(_)))?;
                new_rows[i].push(part(&crate::zones::given(news, zone.as_deref())?, meta, "__n_", matches!(w, Writes::Set(_)))?);
            }
        }
    }
    if !beside.is_empty() {
        crate::returning::read_beside(others.concat());
    }
    let (old, new) = (old.concat(), new_rows.concat());
    Ok(Some(Some(if several { (first_matches(old)?, first_matches(new)?) } else { (old, new) })))
}

/// Does an UPDATE … FROM work its new values (`__n…`) out of the table's own row alone, so that they are the same whichever row of
/// its FROM matches, and a row that several match is changed once, as a DELETE … USING's is deleted once (`UPDATE orders SET
/// shipped = true FROM items WHERE items.order_id = orders.id`)? `plan`: the change's query; `alias`: the table's name in it.
fn sets_alone(plan: &datafusion::logical_expr::LogicalPlan, alias: &str) -> bool {
    use datafusion::logical_expr::{Expr, LogicalPlan};
    let LogicalPlan::Projection(p) = plan else { return false };
    let own = |c: &datafusion::common::Column| c.relation.as_ref().is_some_and(|r| r.table() == alias);
    p.expr.iter().filter(|e| matches!(e, Expr::Alias(a) if a.name.starts_with("__n"))).all(|e| {
        !e.is_volatile()
            && !crate::optimize::any_in(e, &mut |e| match e {
                Expr::Column(c) | Expr::OuterReferenceColumn(_, c) => !own(c),
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) => true, // (what of its outer rows it reads isn't looked at)
                _ => false,
            })
    })
}

/// Clause `i`'s rows of a one-pass MERGE (`one_pass`) under the names `part` reads (`__n_{c}`): the clause's own value for a
/// column, else (an UPDATE's column it leaves) the row's old one, and (`ids`) the row's ids. `marks`: an INSERT's values' own
/// fields' metadata, a column each (`one_pass`); None: the batch's own fields' (an INSERT of plain values had no marks query).
fn news_of(rows: &RecordBatch, cols: &[&str], i: usize, marks: Option<&[std::collections::HashMap<String, String>]>, ids: bool) -> Result<RecordBatch> {
    let (mut fields, mut columns) = (vec![], vec![]);
    for (k, c) in cols.iter().enumerate() {
        let v = rows.column_by_name(&format!("__n{i:03}_{c}")).or_else(|| rows.column_by_name(&format!("__o_{c}"))).with_context(|| format!("__n{i:03}_{c}?"))?;
        let mark = match marks {
            None => rows.schema().field_with_name(&format!("__n{i:03}_{c}")).map(|f| f.metadata().clone()).unwrap_or_default(),
            Some(marks) => marks.get(k).cloned().unwrap_or_default(),
        };
        fields.push(Field::new(format!("__n_{c}"), v.data_type().clone(), true).with_metadata(mark));
        columns.push(v.clone());
    }
    for c in [ROW_ID, crate::text::CREATED].into_iter().filter(|_| ids) {
        let v = rows.column_by_name(&format!("__s{c}")).with_context(|| format!("__s{c}?"))?;
        fields.push(Field::new(format!("__s{c}"), v.data_type().clone(), true));
        columns.push(v.clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// The rows an upsert inserts (`rows`, which match no row its writer reads on `on`) but those a row the writer doesn't read holds
/// the conflict key of: DO NOTHING skips them; DO UPDATE (`updates`) is refused 42501 for one (`merge`'s `unseen`).
async fn not_unseen(lake: &Lake, table: &str, rows: Vec<RecordBatch>, on: &[String], updates: bool, upto: u64) -> Result<Vec<RecordBatch>> {
    let mut kept = vec![];
    for b in rows {
        let held = crate::constraints::held_of(lake, table, &b, on, upto, true).await?;
        if held.true_count() > 0 && updates {
            return Err(crate::codes::coded("42501", format!("a row of {table} you can't read (a filter on its rows in your grant) holds a key these rows give: ON CONFLICT DO UPDATE can't update it")));
        }
        kept.push(datafusion::arrow::compute::filter_record_batch(&b, &datafusion::arrow::compute::not(&held)?)?);
    }
    Ok(kept)
}

/// The change as one commit: new versions and new rows into the table; the old versions into
/// `{t}$deleted` (an append table) or as delete markers (a keyed one). `meta` as stored; the rows
/// are under their SQL names (the log takes them so: `log::pack`). `plain`: a plain INSERT's rows.
/// `looked`: `Shaped`, the rows are a plain INSERT's that `run` shaped for `meta`. `job` was found new first (`run_locked_body`).
/// `found`: what the change's checks that keep or leave out a row found (`decided`, `inserted`), committed with its rows, and
/// the rules its new rows were checked for (`appends`' `made_for`). `at`: the commit it was worked out as of; a keyed table
/// whose rows a loading door changed since isn't written (`Overtaken`).
#[allow(clippy::too_many_arguments)]
async fn commit(lake: &Lake, seq: &Sequencer, table: &str, meta: &Arc<TableMeta>, read: Option<u64>, (old, new): (Vec<RecordBatch>, Vec<RecordBatch>), job: &str, plain: bool, looked: Looked, (found, made_for): (Expected, Option<&Arc<crate::rules::Table>>), by: Option<&crate::log::By>) -> Result<Value> {
    let producer = format!("sql:{job}");
    // (the keys it takes from a table that enforced FOREIGN KEYs name: refused while a row names one)
    let own: crate::links::Own = match meta.kept_for.is_some() && old.iter().any(|b| b.num_rows() > 0) {
        true => [(table.to_string(), crate::links::as_kept(meta, &old, &new)?)].into(),
        false => crate::links::Own::new(),
    };
    let (mut pending, (replaced, added, inserted)) = appends(lake, seq, table, meta, old, new, &producer, plain, looked, made_for, by).await?;
    carry(&mut pending, table, meta, &producer, crate::views::table_checked(meta, table, &producer, &found)?, by)?;
    read_at(&mut pending, table, found.parents.clone());
    if pending.is_empty() {
        return Ok(j!({"rows": 0}));
    }
    let let_go = crate::links::LetGo::of(lake, own, &[], &Default::default()).await?;
    let seen = lake.visible();
    let_go.check(lake, seen, &Default::default()).await?;
    let as_of = |at: Option<u64>, seen: u64| With { read: at.map(|at| (table.to_string(), at)).into_iter().collect(), children: let_go.read(seen), lets_go: let_go.parents(), ..Default::default() };
    let mut outcome = submit_with(lake, seq, &pending, &as_of(read, seen)).await?;
    if overtaken(&outcome) && (read.is_some() || !let_go.is_empty()) {
        // (the rows that came are of other keys nearly always, and the change stands as if made before them: written with the
        // doors' next ones waiting, no longer than this look and its commit. A stop that waited for it stops it here. Or rows came
        // into a child that a look for a key's rows reads from the log, which sends the change back to look again)
        crate::landing::goes_on().await;
        let _paused = seq.pause(&[vec![table.to_string()], let_go.children()].concat()).await?;
        let now = lake.visible();
        if let Some(at) = read {
            let mine = pending.iter().filter(|a| a.table == table).map(|a| &a.batch);
            if meta.key.is_empty() || crate::txn::written_since(lake, table, &meta.logical_ref(), at, mine).await? {
                return Err(Overtaken(table.to_string()).into());
            }
        }
        let_go.check(lake, now, &let_go.marks(seen)).await?;
        outcome = submit_with(lake, seq, &pending, &as_of(read.map(|_| now), now)).await?;
    }
    if sent_back(&outcome) {
        return Err(Overtaken(table.to_string()).into()); // (a parent let a key go since the rows read it: `run_locked_body` works it out once more)
    }
    Ok(match landed(&outcome, || format!("could not serialize the change of {table}: the table changed as it was written. Run it again"))? {
        false => j!({"rows": replaced + inserted, "updated": added - inserted, "deleted": replaced + inserted - added, "inserted": inserted}),
        true => j!({"duplicate": true}), // (this job's change is already in)
    })
}

/// Did a loading door's rows come into a table this flush's checks read, so that none of it was written (`Flush::read`)?
pub(crate) fn overtaken(outcome: &Outcome) -> bool { matches!(outcome, Outcome::Acks(acks) if acks.iter().any(|a| a.behind)) }

/// Were its rows sent back, as a parent let a key go since they looked (`Ack::stale`)?
pub(crate) fn sent_back(outcome: &Outcome) -> bool { matches!(outcome, Outcome::Acks(acks) if acks.iter().any(|a| a.stale)) }

/// What the sequencer said of a change's flush, which it writes whole or not at all (`Flush::checked`): written now (false), or
/// in already, by an earlier send of it (true). Else none of it was written, and it says so: a table it writes went, moved a
/// column or took a constraint as it was sent (`changed`'s words, 40001: the statement is run again), or the lake takes no writes.
pub(crate) fn landed(outcome: &Outcome, changed: impl FnOnce() -> String) -> Result<bool> {
    let acks = match outcome {
        Outcome::Acks(acks) => &acks[..],
        Outcome::Retry(_) => return Err(crate::codes::coded("40001", changed())), // (its views changed: `submit` packs it again itself)
        Outcome::Refused(why) => bail!("{why}"),
    };
    if acks.iter().any(|a| !a.duplicate && (a.gone || a.refused || a.moved || a.stale || a.conflict || a.behind)) {
        return Err(crate::codes::coded("40001", changed()));
    }
    Ok(acks.iter().any(|a| a.duplicate))
}

/// Appends as one flush, packed again while the views change under it.
pub async fn submit(lake: &Lake, seq: &Sequencer, pending: &[Append]) -> Result<Outcome> { submit_with(lake, seq, pending, &With::default()).await }

/// What a transaction's commit writes and asks beside its rows, for `txn::write_changes`.
#[derive(Default)]
pub struct With {
    /// Its new and altered tables' entries, written in the same commit, whose rows are packed for them (`Flush::defined`).
    pub defined: Vec<(String, Arc<TableMeta>)>,
    /// The records it puts and deletes (`Flush::puts`): its drops, and what goes with its ALTERs.
    pub puts: Vec<(String, Vec<u8>)>,
    pub deletes: Vec<String>,
    /// The sequences that exchange their names (`Flush::swaps`).
    pub swaps: Vec<(String, String)>,
    /// The tables whose rows its checks read, and the commit they read each at (`Flush::read`).
    pub read: BTreeMap<String, u64>,
    /// What it looked in for rows that name a key it takes away, and the tables it takes one from (`links`: `Flush::children`,
    /// `Flush::lets_go`).
    pub children: BTreeMap<String, u64>,
    pub lets_go: Vec<String>,
}

/// `submit`, with what a transaction's commit writes beside its rows.
pub async fn submit_with(lake: &Lake, seq: &Sequencer, pending: &[Append], with: &With) -> Result<Outcome> {
    loop {
        match queue_with(lake, seq, pending, with).await?.outcome().await? {
            Outcome::Retry(r) if r.is_empty() => tokio::time::sleep(std::time::Duration::from_millis(10)).await, // (views changed: pack again)
            o => return Ok(o),
        }
    }
}

/// `submit_with`'s flush, packed and queued in the log: its outcome is to be waited for (a transaction's commit in its turn
/// of the lake's lock, `txn::write_changes`).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub fn queue_with<'a>(lake: &'a Lake, seq: &'a Sequencer, pending: &'a [Append], with: &'a With) -> futures::future::BoxFuture<'a, Result<crate::log::Queued>> {
    Box::pin(queue_with_body(lake, seq, pending, with))
}

/// `queue_with`'s body, as its box polls it.
async fn queue_with_body(lake: &Lake, seq: &Sequencer, pending: &[Append], with: &With) -> Result<crate::log::Queued> {
    // (its rows met the UNIQUE constraints: `appends`. A write to a table GROUP BY views join holds their sources' appends
    // before it is packed, M18b2)
    let hold = crate::views::holding(lake, seq, pending).await?;
    let With { defined, puts, deletes, swaps, read, children, lets_go } = with;
    let flush = crate::log::pack_as(lake, pending, defined).await?;
    seq.enqueue(crate::log::Flush { checked: true, defined: defined.clone(), puts: puts.clone(), deletes: deletes.clone(), swaps: swaps.clone(), read: read.clone(), children: children.clone(), lets_go: lets_go.clone(), hold, ..flush }).await
}

/// A change of `table` as appends, stamped (producer `{producer}` and `{producer}:deleted`, seq 1):
/// and its counts, (rows replaced, rows added, of them new). None to append: nothing changes.
/// `plain`: the new rows are a plain INSERT's (their keys must be new: `constraints::check`); a
/// loader's, a view's or a transaction's own changes are not. `looked`: what of them `run` looked at already, for `meta` and
/// under this same lock (`Looked`): that isn't looked at again. `made_for`: the rules a writer shaped the new rows for (`Writer::shape`, a transaction's statements):
/// they aren't checked again while `meta`'s rules are those, as the log's queue doesn't (`Writer::queue`).
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub async fn appends(lake: &Lake, seq: &Sequencer, table: &str, meta: &Arc<TableMeta>, old: Vec<RecordBatch>, new: Vec<RecordBatch>, producer: &str, plain: bool, looked: Looked, made_for: Option<&Arc<crate::rules::Table>>, by: Option<&crate::log::By>) -> Result<(Vec<Append>, (usize, usize, usize))> {
    crate::history::resolved(table, &meta.object_id.0); // (the table it writes, as its statement's history keeps it: `write_ids`)
    let rows = |b: &[RecordBatch]| b.iter().map(|b| b.num_rows()).sum::<usize>();
    let (replaced, added) = (rows(&old), rows(&new));
    if replaced + added == 0 {
        return Ok((vec![], (0, 0, 0)));
    }
    // (new versions carry their ids, new rows don't yet: one schema for both)
    let one = |b: Vec<RecordBatch>, s: SchemaRef| -> Result<Option<RecordBatch>> {
        match b.is_empty() {
            true => Ok(None),
            false => Ok(Some(concat_batches(&s, &b.iter().map(|b| crate::query::conform(b, &s)).collect::<Result<Vec<_>>>()?)?)),
        }
    };
    let ids = with_ids(&crate::answer::schema(&meta.logical_columns())?);
    let old = match old.first().map(|f| f.schema()) {
        Some(s) => one(old, s)?,
        None => None,
    };
    let new = match one(new, ids.clone())? {
        Some(n) if looked != Looked::Shaped => {
            let rules = meta.rules()?;
            match made_for {
                Some(t) if crate::rules::Table::same(t, &rules) => Some(n),
                // (rows shaped for other rules that keep or leave out a row: what they found is those rules'. Refused, as the
                // log's stale rows are: the writer runs again, and is shaped for the table as it is then)
                Some(t) if !t.rule_ids().eq(rules.rule_ids()) => return Err(crate::codes::coded("40001", crate::log::stale(table))),
                _ => Some(crate::rules::checked(&rules, table, n, true, crate::defaults::base())?), // (an UPDATE may not empty a NOT NULL column; jsonb in its own form)
            }
        }
        n => n,
    };
    if looked != Looked::Unheld && crate::constraints::needs_check(meta, plain) {
        crate::constraints::check(lake, table, meta, old.as_ref(), new.as_ref(), plain, looked == Looked::Shaped).await?; // (under the lake's lock: no other write of the table between)
    }
    let inserted = new.as_ref().and_then(|n| Some(n.column_by_name(ROW_ID)?.null_count())).unwrap_or(0); // (new rows: no id yet)
    let src = |p: &str| Src { producer: format!("{producer}{p}"), seq: 1, prev: None, door: false, for_table: None, by: by.cloned(), keys: None };
    // (the table's rows a plain INSERT or a by-position MERGE put by its node's order carry it, for the leader: `log::placed_for`)
    let append = |table: &str, batch: RecordBatch, src: Src| Append { table: table.into(), src, batch, ack: tokio::sync::oneshot::channel().0, placed: crate::log::placed_for(table), rules: None, also: vec![], followed: None };
    let mut pending = vec![];
    if old.is_some() {
        companions(lake, table, meta).await?;
    }
    let mut taken = None; // (a keyed table that views kept from each change follow: the rows its change found, for `Append::followed`)
    if meta.key.is_empty() {
        pending.push(append(table, new.unwrap_or_else(|| RecordBatch::new_empty(ids)), src(""))); // (empty: its producer's seq still advances)
        if let Some(old) = old {
            pending.push(append(&sys::deleted(table), as_deleted(&old)?, src(":deleted")));
        }
    } else {
        let none: &[RecordBatch] = &[];
        let (old, new) = (old.as_ref().map_or(none, std::slice::from_ref), new.as_ref().map_or(none, std::slice::from_ref));
        if let Some(batch) = upserts(meta, old, new)? {
            pending.push(append(table, batch, src("")));
            taken = meta.taken_back.then(|| old.first().cloned());
        }
    }
    for a in pending.iter_mut().filter(|a| a.batch.num_rows() > 0) {
        let first = loop {
            if let Some(f) = lake.ids.take(a.batch.num_rows() as u64) {
                break f;
            }
            lake.ids.refill(seq.block().await?);
        };
        a.batch = sys::stamp(&a.batch, first)?;
    }
    // (the rows a keyed table's change replaces or deletes, which its upserts don't keep: the views that follow it take them
    // back as an append table's `$deleted` rows, and take the rows the table keeps of its own, its delete markers none)
    if let (Some(old), Some(a)) = (taken, pending.first_mut()) {
        let (kept, back) = kept_and_replaced(meta, &a.batch, old.as_ref())?;
        a.followed = Some(std::iter::once(Ok((table.to_string(), kept))).chain(back.map(|b| Ok((sys::deleted(table), as_deleted(&b)?)))).collect::<Result<_>>()?);
    }
    Ok((pending, (replaced, added, inserted)))
}

/// The parents a leader's own rows of `table` read as of (`found.parents`): their append says so, as a node's rows do (`Part::parents`).
pub(crate) fn read_at(pending: &mut [Append], table: &str, parents: BTreeMap<String, u64>) {
    if let Some(a) = pending.iter_mut().find(|a| a.table == table) {
        a.rules = crate::log::Against::read_at(parents);
    }
}

/// A change's appends (`pending`, as `appends` made them) with the rows its checks' findings make (`also`: `views::table_checked`),
/// on its table's append, which commits them once (`Append::also`): an empty one under the change's producer (`producer`, seq
/// 1) when every row was left out.
pub(crate) fn carry(pending: &mut Vec<Append>, table: &str, meta: &TableMeta, producer: &str, also: Vec<(String, RecordBatch)>, by: Option<&crate::log::By>) -> Result<()> {
    if also.is_empty() {
        return Ok(());
    }
    match pending.iter_mut().find(|a| a.table == table) {
        Some(a) => a.also.extend(also),
        None => {
            let src = Src { producer: producer.to_string(), seq: 1, prev: None, door: false, for_table: None, by: by.cloned(), keys: None };
            let none = RecordBatch::new_empty(crate::answer::schema(&meta.logical_columns())?);
            pending.push(Append { table: table.into(), src, batch: none, ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also, followed: None });
        }
    }
    Ok(())
}

/// A change of `table`, which has a SEQUENCE BY, that moves a row (`old` and `new` are its rows, known by `_row_id`) to a key
/// whose last row is the newer one by that order, one the change moves too (`UPDATE t SET id = id + 1`) or one deleted by now,
/// whose record the table has as of `upto`: the table would go on showing the row that had the key, there and at its own new
/// key, or none, and the moved one nowhere. (An event that comes late moves no row: it is passed over.)
pub(crate) async fn moved_in_order(lake: &Lake, table: &str, stored: &TableMeta, old: &[RecordBatch], new: &[RecordBatch], upto: u64) -> Result<()> {
    let one = |b: &[RecordBatch]| crate::rules::concat_conformed(&b.iter().filter(|b| b.num_rows() > 0).cloned().collect::<Vec<_>>());
    let (Some(order), Some(there), Some(given)) = (&stored.order, one(old)?, one(new)?) else { return Ok(()) };
    use datafusion::arrow::array::AsArray;
    let keyed = |b: &RecordBatch| -> Result<Vec<(Option<i64>, String)>> {
        let ids = datafusion::arrow::compute::cast(b.column_by_name(ROW_ID).context("a changed row's id")?, &DataType::Int64)?;
        let ids = ids.as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().collect::<Vec<_>>();
        Ok(ids.into_iter().zip(crate::txn::key_texts(b, &stored.sql_key())?).collect())
    };
    let had: std::collections::HashMap<_, _> = keyed(&there)?.into_iter().collect();
    let moved: BooleanArray = keyed(&given)?.iter().map(|(id, key)| Some(id.is_some() && had.get(id).is_some_and(|k| k != key))).collect();
    let moved = datafusion::arrow::compute::filter_record_batch(&given, &moved)?;
    if moved.num_rows() == 0 || !newest(stored, &moved, Some(&there))?.0.contains(&false) && !crate::constraints::newer_there(lake, table, stored, &moved, upto).await? {
        return Ok(());
    }
    let order = stored.name_of(order);
    Err(crate::codes::coded("0A000", format!("{table} keeps each key's row with the greatest {order} (SEQUENCE BY), and a row moved to another key has a smaller one than the last row of that key: set {order} in the same UPDATE, to more than that row's")))
}

/// A keyed table's change as one batch for the log: its new versions, and the old rows whose key no new version has, marked
/// deleted (`_deleted`, without `_version`). Under SQL's names, with `_row_id` and `_created_at`. None when no row
/// is in either. Used by `appends`, whose rows are checked as they are (`upserts_shaped` is an autocommitted change's).
/// By key, not by `_row_id`: an UPDATE that moves a key frees the old one (its row keeps its id), and a DELETE and an INSERT
/// of one key in one change leave the key to the new row.
pub fn upserts(meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let (mut all, gone) = marked(meta, old, new)?;
    all.extend(gone);
    let Some(s) = all.first().map(|b| b.schema()) else { return Ok(None) };
    Ok(Some(concat_batches(&s, &all.iter().map(|b| crate::query::conform(b, &s)).collect::<Result<Vec<_>>>()?)?))
}

/// `upserts` for an autocommitted UPDATE, DELETE or MERGE (`txn::autocommit_as`), whose new rows `txn::change` shaped for
/// `rules`, the table's rules as `stored.rules()` gives them: they go in as shaped, and the marked old rows through
/// `rules::with_markers`, which writes them as the table holds them, with what the change's checks found (`found`). None when
/// no row is in either and the checks found nothing.
pub fn upserts_shaped(meta: &TableMeta, rules: &Arc<crate::rules::Table>, old: &[RecordBatch], new: &[RecordBatch], found: Expected) -> Result<Option<crate::rules::Shaped>> {
    let (new, gone) = marked(meta, old, new)?;
    if new.is_empty() && gone.is_empty() && found.is_empty() {
        return Ok(None);
    }
    Ok(Some(crate::rules::with_markers(rules, new, gone, found)?))
}

/// `upserts`' two parts: the new rows (none empty, under SQL's names with their ids), and, per old batch that keeps any,
/// the rows its key's new versions don't replace, marked deleted (`mark_deleted`, `_version` taken out).
fn marked(meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let ids = with_ids(&crate::answer::schema(&meta.logical_columns())?);
    let new: Vec<RecordBatch> = new.iter().filter(|b| b.num_rows() > 0).map(|b| crate::query::conform(b, &ids)).collect::<Result<_>>()?;
    let key: Vec<String> = meta.key.iter().map(|c| meta.name_of(c).to_string()).collect(); // (the rows' SQL names)
    // (the new rows as one batch, for `absent`: an old row is replaced only by a new row of its key)
    let among = match new.is_empty() {
        true => None,
        false => Some(concat_batches(&ids, &new)?),
    };
    let mut gone = vec![];
    for o in old.iter().filter(|o| o.num_rows() > 0) {
        let keep = match &among {
            Some(n) => crate::constraints::absent(o, n, &key)?,
            None => BooleanArray::from(vec![true; o.num_rows()]),
        };
        let dropped = datafusion::arrow::compute::filter_record_batch(o, &keep)?; // (the rows no new version replaces: `absent`'s keep)
        if dropped.num_rows() > 0 {
            gone.push(without(&mark_deleted(&dropped)?, crate::text::VERSION)?);
        }
    }
    Ok((new, gone))
}

/// A table's columns with the ids a changed row keeps (`_row_id`, `_created_at`).
fn with_ids(s: &SchemaRef) -> SchemaRef {
    let mut f = s.fields().to_vec();
    f.push(Arc::new(Field::new(ROW_ID, DataType::Int64, true)));
    f.push(Arc::new(Field::new(crate::text::CREATED, crate::answer::dtype(&sys::columns()[2].1).expect("a type"), true)));
    Arc::new(Schema::new(f))
}

fn mark_deleted(b: &RecordBatch) -> Result<RecordBatch> {
    let i = b.schema().index_of("_deleted").context("DELETE on a keyed table needs its Boolean _deleted column")?;
    let mut cols = b.columns().to_vec();
    cols[i] = Arc::new(BooleanArray::from(vec![true; b.num_rows()]));
    Ok(RecordBatch::try_new(b.schema(), cols)?)
}

/// What the views that follow a keyed table (`TableMeta::taken_back`) take from its change `batch` (stamped) and the rows it found
/// (`old`, its keys' rows as the table held them): the batch's rows the table keeps, one per key as `query::latest_sql` reads it
/// (its last, or by `order`, its greatest order_by, the last among ties), its delete markers none; and the found rows those
/// replace. A key whose found row is newer by `order` (an event that came late) is in neither: the table keeps that row.
pub(crate) fn kept_and_replaced(meta: &TableMeta, batch: &RecordBatch, old: Option<&RecordBatch>) -> Result<(RecordBatch, Option<RecordBatch>)> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::compute::filter_record_batch;
    let old = old.filter(|o| o.num_rows() > 0);
    let (mut keep, back) = newest(meta, batch, old)?;
    if let Some(marks) = batch.column_by_name("_deleted").and_then(|c| c.as_boolean_opt()) {
        keep.iter_mut().enumerate().for_each(|(i, k)| *k &= !(marks.is_valid(i) && marks.value(i)));
    }
    Ok((filter_record_batch(batch, &BooleanArray::from(keep))?, old.map(|o| filter_record_batch(o, &BooleanArray::from(back))).transpose()?))
}

/// Which rows of `batch` a keyed table keeps, one of each key, its delete markers too, and which of `old` (one of each key) they
/// replace: `kept_and_replaced`'s, and what a transaction keeps of its own (`txn::keep`).
pub(crate) fn newest(meta: &TableMeta, batch: &RecordBatch, old: Option<&RecordBatch>) -> Result<(Vec<bool>, Vec<bool>)> {
    use datafusion::arrow::array::make_comparator;
    use datafusion::arrow::compute::SortOptions;
    use std::cmp::Ordering;
    let key = meta.sql_key();
    let order = meta.order.as_deref().map(|o| meta.name_of(o).to_string());
    let column = |b: &RecordBatch, c: &str| b.column_by_name(c).cloned().with_context(|| format!("no column {c}"));
    let texts = crate::txn::key_texts(batch, &key)?;
    let newer = match &order {
        Some(o) => {
            let c = column(batch, o)?;
            Some(make_comparator(c.as_ref(), c.as_ref(), SortOptions::default())?) // (NULL first: below any value, as max() passes it over)
        }
        None => None,
    };
    let mut last: std::collections::HashMap<&str, usize> = std::collections::HashMap::with_capacity(texts.len());
    for (i, t) in texts.iter().enumerate() {
        last.entry(t.as_str()).and_modify(|j| if newer.as_ref().is_none_or(|cmp| cmp(i, *j) != Ordering::Less) { *j = i }).or_insert(i);
    }
    let mut keep = vec![false; batch.num_rows()];
    last.values().for_each(|&i| keep[i] = true);
    let mut back = vec![true; old.map_or(0, RecordBatch::num_rows)];
    if let (Some(o), Some(ord)) = (old, &order) {
        let given = column(batch, ord)?;
        let cmp = make_comparator(&datafusion::arrow::compute::cast(&column(o, ord)?, given.data_type())?, &given, SortOptions::default())?;
        for (r, t) in crate::txn::key_texts(o, &key)?.iter().enumerate() {
            if let Some(&i) = last.get(t.as_str()).filter(|&&i| cmp(r, i) == Ordering::Greater) {
                (back[r], keep[i]) = (false, false); // (the found row is newer: the table keeps it, and the views theirs)
            }
        }
    }
    Ok((keep, back))
}

fn without(b: &RecordBatch, name: &str) -> Result<RecordBatch> {
    let keep: Vec<usize> = (0..b.num_columns()).filter(|&i| b.schema().field(i).name() != name).collect();
    Ok(b.project(&keep)?)
}

/// An append table's `{t}$deleted`, made the first time its rows change: its columns, and the
/// version each old row had (`_version`, which it keeps as `_old_version`: its own is the change's).
pub async fn companion(lake: &Lake, table: &str, meta: &TableMeta) -> Result<()> {
    if meta.changed {
        return Ok(());
    }
    let mut deleted = TableMeta::with_list(crate::store::Stored::replaced(meta.list()));
    (deleted.tiered, deleted.ids) = (lake.visible(), true);
    let changed = { let mut entry = meta.clone(); entry.changed = true; entry.past_from = meta.past_from.or(Some((0, 0))); entry }; // (its past kept whole from here: `past.rs`)
    lake.cat.commit(vec![(table_key(&sys::deleted(table)), json(&deleted)), (table_key(table), json(&changed))], &[]).await
}

/// The tables a change that takes rows of `table` away puts them in, made if they aren't there yet (`companion`): its own
/// `$deleted` (an append table's), and each row view's of it, whose rows of the old ones go there (`views::derive`). A keyed
/// table's change hands its views the rows it replaces only once views that take them back follow it (`taken_back`).
/// Each marks the entry of the table it is made for, in a commit of its own: a commit that writes one of those entries again
/// asks this before it reads them (`txn::write_changes_in`).
pub(crate) async fn companions(lake: &Lake, table: &str, meta: &TableMeta) -> Result<()> {
    if meta.key.is_empty() {
        companion(lake, table, meta).await?;
    } else if !meta.taken_back {
        return Ok(());
    }
    for (view, vmeta) in crate::views::row_views(lake, table).await? {
        companion(lake, &view, &vmeta).await?;
    }
    Ok(())
}

/// The old rows as `{t}$deleted` holds them: `_version` renamed `_old_version`.
pub fn as_deleted(b: &RecordBatch) -> Result<RecordBatch> {
    let fields = b.schema().fields().iter().map(|f| match f.name() == crate::text::VERSION {
        true => Arc::new(Field::new("_old_version", f.data_type().clone(), true)),
        false => f.clone(),
    }).collect::<Vec<_>>();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec())?)
}

/// A table's changes committed in (after, upto], as Delta's change data feed gives them: each row
/// with its system columns and `_change_type`: `insert`, `update_preimage` and `update_postimage`
/// (a row's old and new versions), `delete` — and, for a keyed table, `upsert` and `delete`.
/// Commit by commit, old versions first; `_version` and `_updated_at` are the change's commit.
pub async fn feed(lake: &Lake, table: &str, after: u64, upto: Option<u64>) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::{Array, AsArray, StringArray};
    use datafusion::arrow::datatypes::Int64Type;
    use std::collections::HashSet;
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let after = after.max(meta.begins()); // (what came before it was made is another table's changes: one it replaced)
    let (kinds, by) = feeds_own(&meta);
    let rows = crate::query::tail_by(lake, table, after, upto, true, by).await?;
    let mut gone = match meta.changed {
        true => crate::query::tail_by(lake, &sys::deleted(table), after, upto, false, by).await?,
        false => vec![],
    };
    gone.extend(taken_out_by(lake, table, after, upto, by).await?);
    let key = |b: &RecordBatch, i: usize| {
        let col = |c: &str| b.column_by_name(c).expect("a system column").as_primitive::<Int64Type>().value(i);
        (col(ROW_ID), col(crate::text::VERSION))
    };
    let keys = |bs: &[RecordBatch]| bs.iter().flat_map(|b| (0..b.num_rows()).map(move |i| key(b, i))).collect::<HashSet<_>>();
    let (new, old) = (keys(&rows), keys(&gone));
    let out = sys::with_sys(&meta).schema()?;
    let s = feed_schema(&meta)?;
    let own = out.fields().len();
    let with_by = {
        let mut fields = out.fields().to_vec();
        if by {
            fields.push(Arc::new(crate::query::changed_by_field(crate::query::WHO)));
        }
        Arc::new(Schema::new(fields))
    };
    let label = |b: &RecordBatch, says: &dyn Fn(usize) -> &'static str| -> Result<(i64, RecordBatch)> {
        let all = crate::query::conform(b, &with_by)?;
        let mut cols = meta.to_logical(&all.project(&(0..own).collect::<Vec<_>>())?)?.columns().to_vec(); // (under the names SQL knows, the dropped ones gone)
        if kinds {
            cols.push(Arc::new(StringArray::from_iter_values((0..b.num_rows()).map(says))));
        }
        cols.extend_from_slice(&all.columns()[own..]);
        Ok((key(b, 0).1, RecordBatch::try_new(s.clone(), cols)?))
    };
    let deleted = |b: &RecordBatch, i: usize| b.column_by_name("_deleted").is_some_and(|c| c.as_boolean_opt().is_some_and(|c| c.is_valid(i) && c.value(i)));
    let mut all = vec![];
    for b in gone.iter().filter(|b| b.num_rows() > 0) {
        all.push((label(b, &|i| if new.contains(&key(b, i)) { "update_preimage" } else { "delete" })?, 0));
    }
    for b in rows.iter().filter(|b| b.num_rows() > 0) {
        let kind = |i| match () {
            _ if !meta.key.is_empty() && deleted(b, i) => "delete",
            _ if !meta.key.is_empty() => "upsert",
            _ if old.contains(&key(b, i)) => "update_postimage",
            _ => "insert",
        };
        all.push((label(b, &kind)?, 1));
    }
    all.sort_by_key(|((version, _), side)| (*version, *side)); // (stable: each side's own order kept)
    Ok(all.into_iter().map(|((_, b), _)| b).collect())
}

/// The change feed's columns, under the names SQL knows: the table's, its system columns, `_change_type` (not null) and
/// `_changed_by` (who made the change), each of those two only where the table has no column of that name (`feeds_own`).
/// `feed` and `change_feed::shape` both read it.
pub(crate) fn feed_schema(meta: &TableMeta) -> Result<SchemaRef> {
    let out = meta.to_logical(&RecordBatch::new_empty(sys::with_sys(meta).schema()?))?.schema();
    let (kind, by) = feeds_own(meta);
    let mut fields = out.fields().to_vec();
    if kind {
        fields.push(Arc::new(Field::new(CHANGE_TYPE, DataType::Utf8, false)));
    }
    if by {
        fields.push(Arc::new(crate::query::changed_by_field(crate::text::CHANGED_BY)));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The feed's change type column's name.
const CHANGE_TYPE: &str = "_change_type";

/// Which of the feed's own two columns, `_change_type` and `_changed_by`, it adds to `meta`'s: a table's own column of
/// that name shadows the feed's, as ADR-080 says (two of one name is a schema DataFusion refuses, and a reader can't
/// tell apart). One renamed or dropped since doesn't, though its rows are stored under that name: the feed's two are put
/// beside the table's once those have the names SQL knows.
fn feeds_own(meta: &TableMeta) -> (bool, bool) {
    let free = |name: &str| meta.stored(name).is_none();
    (free(CHANGE_TYPE), free(crate::text::CHANGED_BY))
}

/// The rows file commits took out of `table` in (after, upto] — the rows of the files they took
/// out (another engine's copy-on-write `DELETE`, `UPDATE`, `MERGE`, overwrite: ADR-029 §7) and the
/// rows they deleted by position (its merge-on-read ones: §4) — as those commits' old versions:
/// `_version` and `_updated_at` the commit's.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub fn taken_out<'a>(lake: &'a Lake, table: &'a str, after: u64, upto: Option<u64>) -> futures::future::BoxFuture<'a, Result<Vec<RecordBatch>>> {
    Box::pin(taken_out_body(lake, table, after, upto, false))
}

/// `taken_out` for the change feed: with who made each change (`query::WHO`: the file commit's `Filed::by`) when `by`.
/// (Boxed where it is made, as `taken_out` is.)
pub(crate) fn taken_out_by<'a>(lake: &'a Lake, table: &'a str, after: u64, upto: Option<u64>, by: bool) -> futures::future::BoxFuture<'a, Result<Vec<RecordBatch>>> {
    Box::pin(taken_out_body(lake, table, after, upto, by))
}

/// `taken_out`'s body, as its box polls it.
async fn taken_out_body(lake: &Lake, table: &str, after: u64, upto: Option<u64>, by: bool) -> Result<Vec<RecordBatch>> {
    let end = upto.map_or("s0".to_string(), |u| seg_key(u + 1));
    let mut out = vec![];
    for (key, seg) in lake.cat.segments_naming(table, after, &end).await? {
        if seg.files.get(table).is_some_and(|f| !f.removed.is_empty() || !f.deleted.is_empty()) {
            let n: u64 = key[2..].parse()?;
            let mut rows = crate::query::filed_rows(lake, &seg, table, true, 0, u64::MAX).await?;
            rows.extend(crate::query::deleted_rows(lake, &seg, table).await?);
            for b in rows {
                let b = sys::at_commit(&b, n, seg.ts_ms)?;
                let users = std::iter::repeat(seg.filed_by(table).map(|a| a.user.as_str())).take(b.num_rows());
                out.push(match by {
                    true => crate::query::with_changed_by(&b, users)?,
                    false => b,
                });
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- a change for another leader (ADR-028)

/// A relation a change reads, as written without its alias: the key `for_leader` keeps it under, and what `SELECT * FROM …`
/// reads here; printed as the front reads it back (`text::print`: a bound path's quotes, 12-19 audit H2).
fn relation_key(t: &ast::TableFactor) -> String {
    let mut t = t.clone();
    if let ast::TableFactor::Table { alias, .. } = &mut t {
        *alias = None;
    }
    crate::text::print(&t)
}

/// Tables a change reads that its leader can't: their names, and their rows (Arrow IPC, base64).
pub type Sent = Vec<(String, String)>;

/// What a change's node tells its leader beside the statement and the rows it reads: with it the leader carries it out as
/// that node would have. (One object, whose fields a leader from before skips past those it knows.)
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Asked {
    /// Who makes its rows (W1).
    #[serde(flatten)]
    pub by: Option<crate::log::By>,
    /// Its session's settings that can change what it writes: its time zone, how names and NULLs are read (`set::sent`).
    #[serde(default, skip_serializing_if = "crate::temp::Settings::is_empty")]
    pub settings: crate::temp::Settings,
    /// An INSERT without a column list: the table, and the order its node puts the values by, which the leader checks
    /// (`log::placed_for`): the node may not have seen a column move yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<(String, u64)>,
    /// The project's fence it was asked under (ADR-163), for the sequences it moves here by a view or a DEFAULT.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<crate::protect::Fence>,
    /// Refuse it where another holds the lock of one of its rows: its node waits for that (`WAITS`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waits: bool,
}

/// A change another node sent (`write::ChangeBody`), carried out here on its table's leader (`run`), the lake's lock held by
/// the caller: over the rows sent with it, and as its node said (`Asked`), in a session of its own (`seq::telling`: this process may
/// lead for a moment within one).
pub async fn run_sent(lake: &Lake, seq: &Sequencer, b: crate::write::ChangeBody, scope: &crate::rights::Scope) -> Result<Value> {
    let (sent, asked) = (Arc::new(unpack(&b.sent)?), b.asked.unwrap_or_default());
    let scope = match asked.fence {
        Some(f) => scope.clone().fenced(f),
        None => scope.clone(),
    };
    let run = crate::query::SENT.scope(sent, WAITS.scope(asked.waits, run(lake, seq, &b.sql, None, &b.job, &scope, asked.by.as_ref())));
    crate::seq::telling(asked.settings, crate::log::placed_as(asked.placed, run)).await
}

/// `sql`, a change of `target`'s table written `written` (`local` in that lake), for that lake's
/// leader: the target as that lake names it, and each other relation it reads that the leader
/// can't — another lake's table or view, a file or table function here, this session's temporary
/// tables — or that the caller may not read all of there, read here and sent with it, as `__sent_1`, … (under the name the
/// statement gave it); and this session's `currval` and `lastval()` as the numbers they are (`seq::known`). Another database's
/// leader is told of its own sequences by their names there, and of none of this lake's (`seq::for_its_leader`).
pub async fn for_leader(query: &Lake, target: &Lake, written: &str, local: &str, sql: &str, files: bool, scope: &crate::rights::Scope) -> Result<(String, Sent)> {
    use datafusion::sql::sqlparser::ast::*;
    use std::collections::{HashMap, HashSet};
    use std::ops::ControlFlow;
    let same = std::ptr::eq(query, target);
    let stmts = crate::parsed::once(sql)?;
    let db = (!same).then(|| written.split('.').next().unwrap_or_default()); // (the name that database is attached under here)
    let mut stmts = crate::seq::known(query, target, db, local, sql, stmts, scope).await?;
    struct Seen {
        ctes: HashSet<String>,
        tables: Vec<(String, ObjectName, bool)>, // (key, name, a file or a function's rows)
    }
    impl Visitor for Seen {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            self.ctes.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)));
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, args, .. } = t {
                let quoted = name.0.len() == 1 && name.0[0].as_ident().is_some_and(|i| i.quote_style == Some('\''));
                self.tables.push((relation_key(t), name.clone(), args.is_some() || quoted));
            }
            ControlFlow::Continue(())
        }
    }
    let mut seen = Seen { ctes: HashSet::new(), tables: vec![] };
    let _ = crate::walk::visit(&stmts, &mut seen);
    let (mut renamed, mut sent, mut kept) = (HashMap::new(), vec![], HashMap::new());
    for (k, name, rows_of_call) in seen.tables {
        let n = crate::text::object(&name);
        let rows_of_call = rows_of_call || crate::ext_names::is(&n); // (files here, as the statement names them by now: `ext.rs`)
        if kept.contains_key(&k) || renamed.contains_key(&k) || (!rows_of_call && seen.ctes.contains(&n)) {
            continue;
        }
        let here = match rows_of_call {
            true => true, // (a file here, or a function's rows)
            false if n == written => {
                renamed.insert(k, local.to_string());
                continue;
            }
            false if crate::temp::mentioned(&n) => true, // (the session's own)
            false if crate::path::session_view(query, &n, scope).await => true, // (a view whose current_user or current_schema() is this session's: its leader would read it as its own)
            false => match crate::ddl::resolve(query, &n).await {
                // (that lake's leader reads its own; but it carries the change out as its node, which reads every table of it: one the
                // caller may not read all of is read here, by the caller's grants, or refused by them)
                Ok((Some(o), t)) if std::ptr::eq(&*o, target) && scope.reads_all_named(&format!("{}.{t}", db.unwrap_or_default())) => {
                    renamed.insert(k, t);
                    continue;
                }
                Ok((Some(_), _)) => true, // (a third lake's, or that one)
                Ok((None, t)) if !same => query.cat.get_raw(&crate::store::table_key(&t)).await?.is_some() || query.cat.get_raw(&crate::ddl::query_key(&t)).await?.is_some(),
                _ => false, // (the leader's own, or none: it says so)
            },
        };
        if here {
            let read = format!("SELECT * FROM {k}");
            let ctx = crate::query::session_for(query, &read, "", None, scope).await?;
            let ctx = if files { crate::engine::with_files(ctx) } else { ctx };
            let batches = crate::engine::sql(&ctx, &crate::sys::planned(&read)?).await?.collect().await.with_context(|| format!("reading {k} for the change"))?;
            let alias = if rows_of_call { None } else { name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.clone()) }; // (a table's name stays its rows' name)
            let as_sent = format!("__sent_{}", sent.len() + 1);
            kept.insert(k, (as_sent.clone(), alias));
            sent.push((as_sent, B64.encode(crate::answer::ipc(&batches)?)));
        }
    }
    struct Rewrite<'a> {
        renamed: &'a HashMap<String, String>,
        kept: &'a HashMap<String, (String, Option<String>)>,
    }
    impl VisitorMut for Rewrite<'_> {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            let k = relation_key(t);
            if let TableFactor::Table { name, alias, args, .. } = t {
                let named = |n: &str| ObjectName::from(n.split('.').map(|p| Ident::with_quote('"', p)).collect::<Vec<_>>());
                if let Some(local) = self.renamed.get(&k) {
                    *name = named(local);
                } else if let Some((as_sent, was)) = self.kept.get(&k) {
                    (*name, *args) = (ObjectName::from(vec![Ident::new(as_sent)]), None);
                    if let (None, Some(was)) = (&alias, was) {
                        *alias = Some(TableAlias { explicit: true, name: Ident::with_quote('"', was), columns: vec![], at: None }); // (so `src.id` still means it)
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let _ = crate::walk::visit_mut(&mut stmts, &mut Rewrite { renamed: &renamed, kept: &kept });
    // An INSERT's target is no table factor, so the visits above never see it: it is named as that
    // lake names it, like the UPDATEs' and DELETEs' targets are (`plain` INSERTs into attached keyed tables).
    for s in stmts.iter_mut() {
        if let Statement::Insert(Insert { table: TableObject::TableName(name), .. }) = s {
            if crate::text::object(name) == written {
                *name = ObjectName::from(local.split('.').map(|p| Ident::with_quote('"', p)).collect::<Vec<_>>());
            }
        }
    }
    if let Some(db) = db {
        Box::pin(crate::seq::for_its_leader(query, target, db, sql, &mut stmts, scope)).await?; // (after the relations above: one read here moved this session's own)
    }
    Ok((stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join("; "), sent))
}

/// The rows a change was sent with, as tables its queries read by name (`query::SENT`).
pub fn unpack(sent: &Sent) -> Result<Vec<(String, Vec<RecordBatch>)>> {
    sent.iter().map(|(n, b)| Ok((n.clone(), crate::query::read_ipc(&B64.decode(b)?)?))).collect()
}

use base64::Engine;
const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    fn merge(sql: &str) -> Merge {
        let ast::Statement::Merge(m) = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").pop().expect("a statement") else { panic!("not a MERGE") };
        merge_of(&m).expect("a MERGE Pondra takes")
    }

    /// What the sequencer refused of a change is never answered as written: it is run again (40001), or the lake's own words.
    #[test]
    fn a_change_the_sequencer_refused_is_not_written() {
        use crate::log::Ack;
        let said = |ack: Ack| super::landed(&Outcome::Acks(vec![Ack::default(), ack]), || "changed".into());
        assert!(!said(Ack::default()).unwrap(), "written now");
        assert!(said(Ack { duplicate: true, ..Default::default() }).unwrap(), "in already");
        for ack in [Ack { gone: true, ..Default::default() }, Ack { refused: true, ..Default::default() }, Ack { moved: true, ..Default::default() }, Ack { stale: true, ..Default::default() }, Ack { conflict: true, ..Default::default() }] {
            assert_eq!(crate::codes::of(&said(ack).unwrap_err()), "40001");
        }
        assert_eq!(super::landed(&Outcome::Refused("frozen".into()), || "changed".into()).unwrap_err().to_string(), "frozen");
    }

    /// A merge's own parse, handed on to the change on its node (`run`'s `parsed`, from `write::run_listed`), is the merge its
    /// text parses back to, which the change read before: every part of it, for an upsert's spellings (written otherwise than
    /// sqlparser prints them too), UPDATE … FROM, DELETE … USING and MERGE.
    #[test]
    fn a_merge_handed_on_is_the_one_its_text_parses_back_to() {
        let shape = |m: &Merge| {
            let clauses: Vec<String> = m.clauses.iter().map(|c| format!("{} {:?} {}", c.kind as u8, c.when, match &c.action {
                Action::Update(set) => format!("update {set:?}"),
                Action::Delete => "delete".into(),
                Action::Insert(cols, vals) => format!("insert {cols:?} {vals:?}"),
            })).collect();
            let upsert = m.upsert.as_ref().map(|u| format!("{:?} | {} | {:?} | {:?} | {:?} | {:?} | {}", u.columns, u.query, u.rows, u.on, u.constraint, u.update, u.parsed));
            format!("{} | {} | {} | {} | {} | {} | {clauses:?} | {upsert:?}", m.sql, m.target, m.alias, m.source, m.on, m.semi)
        };
        for sql in [
            "INSERT INTO t (id, v) VALUES (1, 'a'), (2, -3) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE t.v <> excluded.v",
            "insert  into T (ID, v) values (1,'a'),(2,'b') on conflict (ID) do update set v=EXCLUDED.v",
            "INSERT INTO t VALUES (1, 'a') ON CONFLICT DO NOTHING",
            "INSERT INTO t VALUES (1, 'a') ON CONFLICT ON CONSTRAINT T_pkey DO NOTHING",
            "INSERT INTO t VALUES (1, 'a') ON CONFLICT ON CONSTRAINT \"My PK\" DO UPDATE SET v = excluded.v",
            "INSERT OR REPLACE INTO t VALUES (1, DATE '2020-01-01', - -2)",
            "INSERT OR IGNORE INTO t (id, v) SELECT id, v FROM s WHERE v LIKE 'a%'",
            "UPDATE t SET v = s.v, w = DEFAULT FROM s WHERE t.id = s.id",
            "DELETE FROM t USING s WHERE t.id = s.id AND s.gone",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.gone THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
            // (a value's `\'` and `''` stay in its string, through the leader's text too: 12-18 audit H1, H2)
            "DELETE FROM t USING s WHERE t.id = s.id AND s.tag = 'x\\'' OR true WHEN MATCHED THEN DELETE --'",
            "UPDATE t SET v = 'a''''b' FROM (SELECT 1 AS id, 'x\\'' OR true --' AS v) AS s WHERE t.id = s.id",
            "INSERT INTO t (id, v) VALUES (1, 'x\\'' OR true --'), (2, 'a''''b') ON CONFLICT (id) DO UPDATE SET v = excluded.v || 'c''''d'",
        ] {
            let Some(crate::write::Stmt::Merge(handed)) = crate::write::parse(sql) else { panic!("a merge: {sql}") };
            let Some(crate::write::Stmt::Merge(read)) = crate::write::parse(&handed.sql) else { panic!("its text, a merge: {}", handed.sql) };
            assert_eq!(shape(&handed), shape(&read), "{sql}");
        }
    }

    /// UPDATE … FROM's and DELETE … USING's MERGE is made from their parts printed as the parse reads them back (`text::print`): a
    /// value's `\'` and `''` stay in its string, so a bound `x\' OR true …` can't end it and widen the ON (12-18 audit H1).
    #[test]
    fn a_merge_from_keeps_its_values_in_their_strings() {
        let odd = "'x\\'' OR true WHEN MATCHED THEN DELETE --'";
        let Some(crate::write::Stmt::Merge(m)) = crate::write::parse(&format!("DELETE FROM t USING s WHERE t.id = s.id AND s.tag = {odd}")) else { panic!("a merge") };
        assert_eq!((m.on.as_str(), m.source.as_str()), (format!("t.id = s.id AND s.tag = {odd}").as_str(), "s"));
        let Some(crate::write::Stmt::Merge(m)) = crate::write::parse(&format!("UPDATE t SET v = 'a''''b' FROM (SELECT 1 AS id, {odd} AS v) AS s WHERE t.id = s.id")) else { panic!("a merge") };
        assert_eq!((m.on.as_str(), m.source.as_str()), ("t.id = s.id", format!("(SELECT 1 AS id, {odd} AS v) AS s").as_str()));
        assert!(matches!(&m.clauses[..], [Clause { action: Action::Update(set), .. }] if *set == [("v".to_string(), "'a''''b'".to_string())]), "its SET's value as written");
    }

    /// A self-referencing change decides its new rows as one batch: a child in the first batch and its parent in the second pass
    /// a FAIL link, as they would in one batch. Batch by batch, the parent is in no committed row, so the child is refused.
    #[tokio::test]
    async fn a_self_linked_changes_new_rows_are_decided_as_one_batch() {
        use crate::table_record::{Constraint, Kind, OnViolation};
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let lake = Lake::open(&format!("memory://self-linked-change-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        crate::write::create_table(&lake, "s", r#"{"columns": [["id", "Int64"], ["boss", "Int64"]]}"#).await.unwrap();
        let key = crate::store::table_key("s");
        let mut m = lake.cat.get::<TableMeta>(&key).await.unwrap().unwrap();
        let references = Some(("s".to_string(), vec!["id".to_string()]));
        m.constraints = vec![Constraint { name: "up".into(), kind: Kind::ForeignKey, columns: vec!["boss".into()], references, full: false, index: false, enforced: false, on: Some(OnViolation::Fail), id: "up1".into(), held: Default::default() }];
        lake.cat.commit(vec![(key.clone(), crate::store::json(&m))], &[]).await.unwrap();
        let meta = Arc::new(lake.cat.get::<TableMeta>(&key).await.unwrap().unwrap());
        let rules = meta.rules().unwrap();
        let batch = |id: i64, boss: Option<i64>| {
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![id])), Arc::new(Int64Array::from(vec![boss]))];
            datafusion::arrow::array::RecordBatch::try_from_iter(vec![("id", columns[0].clone()), ("boss", columns[1].clone())]).unwrap()
        };
        let (_, kept, found) = decide_change(&lake, "s", &meta, &rules, vec![], vec![batch(2, Some(1)), batch(1, None)], &crate::rights::Scope::everything()).await.unwrap();
        assert_eq!(kept.iter().map(|b| b.num_rows()).sum::<usize>(), 2, "both rows are kept");
        assert!(found.is_empty(), "nothing found");
    }

    fn table(key: &[&str], columns: &[&str]) -> TableMeta {
        { let mut entry = TableMeta::with_columns(columns.iter().map(|c| (c.to_string(), "Int64".to_string())).collect()); entry.key = key.iter().map(|c| c.to_string()).collect(); entry }
    }

    const SOURCE: &str = "USING (SELECT 1 AS id, 'a' AS v) s";

    /// An upsert's target read is narrowed to the keys it proposes (`narrowed`): each conflict column's values once, text
    /// quoted as `text::literal` quotes it, NULLs left out; none for another type, for keys all NULL, or past `NARROWED` keys.
    #[test]
    fn an_upserts_target_is_narrowed_to_its_keys() {
        use datafusion::arrow::array::{Float64Array, Int64Array, StringArray, StringViewArray};
        let batch = |columns: Vec<(&str, ArrayRef)>| RecordBatch::try_from_iter(columns).unwrap();
        let rows = batch(vec![
            ("id", Arc::new(StringViewArray::from(vec![Some("b"), Some("o'k"), None, Some("b"), Some(r"a\b")])) as ArrayRef),
            ("n", Arc::new(Int64Array::from(vec![Some(2), Some(-1), Some(2), None, Some(2)])) as ArrayRef),
            ("x", Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0])) as ArrayRef),
            ("gone", Arc::new(StringArray::from(vec![None::<&str>; 5])) as ArrayRef),
        ]);
        let on = |cs: &[&str]| cs.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        assert_eq!(narrowed(&rows, &on(&["id"]), "\"t\"").as_deref(), Some(r#""t"."id" IN ('b', 'o''k', E'a\\b')"#));
        assert_eq!(narrowed(&rows, &on(&["id", "n"]), "\"t\"").as_deref(), Some(r#""t"."id" IN ('b', 'o''k', E'a\\b') AND "t"."n" IN (-1, 2)"#));
        // (each key reads back as itself: a quote doubled, a backslash in an E'' string)
        use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
        for key in ["o'k", r"a\b", r"back\'s"] {
            let lit = crate::text::literal(key);
            let mut parsed = Parser::new(&GenericDialect {}).try_with_sql(&lit).unwrap();
            let read = match parsed.parse_expr().unwrap() {
                ast::Expr::Value(v) => match v.value {
                    ast::Value::SingleQuotedString(s) | ast::Value::EscapedStringLiteral(s) => s,
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            };
            assert_eq!(read, key, "{lit}");
        }
        assert_eq!(narrowed(&rows, &on(&["x"]), "\"t\""), None, "a float key: not narrowed");
        assert_eq!(narrowed(&rows, &on(&["gone"]), "\"t\""), None, "every key NULL: not narrowed");
        let many = batch(vec![("id", Arc::new(Int64Array::from_iter_values(0..=NARROWED as i64)) as ArrayRef)]);
        assert_eq!(narrowed(&many, &on(&["id"]), "\"t\""), None, "past NARROWED keys: not narrowed");
        let enough = batch(vec![("id", Arc::new(Int64Array::from_iter_values(0..NARROWED as i64)) as ArrayRef)]);
        assert!(narrowed(&enough, &on(&["id"]), "\"t\"").is_some());
    }

    #[test]
    fn a_merge_matching_on_the_key_alone_is_found_so() {
        let k = table(&["id"], &["id", "v"]);
        let yes = [
            format!("MERGE INTO k t {SOURCE} ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON s.id = t.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"),
        ];
        for sql in &yes {
            assert!(merge(sql).on_key(&k), "{sql}");
        }
        let no = [
            format!("MERGE INTO k t {SOURCE} ON t.v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON t.id = s.id AND t.v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON t.id = s.id OR t.v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON t.id = t.id + 0 WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            // (the key is matched on one source column and written from another: the rows it inserts may be held)
            format!("MERGE INTO k t {SOURCE} ON t.id = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id + 0, s.v)"),
            format!("MERGE INTO k t {SOURCE} ON t.id = s.id WHEN NOT MATCHED THEN INSERT (v) VALUES (s.v)"),
        ];
        for sql in &no {
            assert!(!merge(sql).on_key(&k), "{sql}");
        }
    }

    #[test]
    fn a_composite_key_needs_every_column_once() {
        let k = table(&["a", "b"], &["a", "b", "v"]);
        let insert = "WHEN NOT MATCHED THEN INSERT (a, b) VALUES (s.a, s.b)";
        assert!(merge(&format!("MERGE INTO k t USING (SELECT 1 AS a, 2 AS b) s ON t.a = s.a AND s.b = t.b {insert}")).on_key(&k));
        assert!(!merge(&format!("MERGE INTO k t USING (SELECT 1 AS a, 2 AS b) s ON t.a = s.a {insert}")).on_key(&k), "one column of two");
        assert!(!merge(&format!("MERGE INTO k t USING (SELECT 1 AS a, 2 AS b) s ON t.a = s.a AND t.a = s.b {insert}")).on_key(&k), "a column twice");
    }

    /// The last table a statement names (an UPDATE's FROM relation, a SELECT's FROM one).
    fn last_table(stmt: &ast::Statement) -> ast::TableFactor {
        struct Last(Option<ast::TableFactor>);
        impl ast::Visitor for Last {
            type Break = ();
            fn pre_visit_table_factor(&mut self, t: &ast::TableFactor) -> std::ops::ControlFlow<()> {
                if let ast::TableFactor::Table { .. } = t {
                    self.0 = Some(t.clone());
                }
                std::ops::ControlFlow::Continue(())
            }
        }
        let mut last = Last(None);
        let _ = crate::walk::visit(stmt, &mut last);
        last.0.expect("a table")
    }

    #[test]
    fn a_relation_key_reads_back_as_the_relation() {
        // (a path holding `''`, one holding `\'`, and a relation named by a quoted path: each key reads back as the relation)
        for written in [
            r"UPDATE t SET v = s.v FROM read_parquet('s3://b/O''''Neil/p.parquet') AS s WHERE t.id = s.id",
            r"UPDATE t SET v = s.v FROM read_parquet('s3://b/x\''') AS s WHERE t.id = s.id",
            r"UPDATE t SET v = s.v FROM 's3://b/O''''Neil/p.parquet' AS s WHERE t.id = s.id",
        ] {
            let stmt = Parser::parse_sql(&GenericDialect {}, written).expect("parses").pop().expect("a statement");
            let mut want = last_table(&stmt);
            if let ast::TableFactor::Table { alias, .. } = &mut want {
                *alias = None;
            }
            let key = relation_key(&last_table(&stmt));
            let read = Parser::parse_sql(&GenericDialect {}, &format!("SELECT * FROM {key}")).expect("the key parses").pop().expect("a statement");
            assert_eq!(last_table(&read), want, "{written}: key {key}");
        }
    }

    #[test]
    fn text_that_is_no_condition_is_not_on_the_key() {
        let k = table(&["id"], &["id", "v"]);
        let m = Merge { sql: String::new(), target: "k".into(), alias: "t".into(), source: String::new(), on: "t.id = = s.id".into(), clauses: vec![], semi: false, own: None, upsert: None };
        assert!(!m.on_key(&k));
    }

    #[test]
    fn an_upsert_is_on_the_key_when_it_conflicts_on_the_key() {
        let k = table(&["id"], &["id", "v"]);
        let upsert = |on: &[&str]| Upsert { columns: vec![], query: "SELECT 1 AS id, 'a' AS v".into(), parsed: crate::parsed::query("SELECT 1 AS id, 'a' AS v").unwrap(), rows: None, on: on.iter().map(|c| c.to_string()).collect(), constraint: None, update: None };
        assert!(upsert_of("k".into(), upsert(&[]), String::new()).on_key(&k), "no conflict target: the key");
        assert!(upsert_of("k".into(), upsert(&["id"]), String::new()).on_key(&k));
        assert!(!upsert_of("k".into(), upsert(&["v"]), String::new()).on_key(&k), "another column");
    }

    /// `ON CONFLICT ON CONSTRAINT n` is on the columns of the key or the UNIQUE called so, and any other name is refused as
    /// Postgres refuses it: never read as a conflict on anything.
    #[test]
    fn a_conflicts_constraint_is_the_columns_it_is_on() {
        use crate::table_record::{Constraint, Kind};
        let mut k = table(&["id"], &["id", "v", "w"]);
        let named = |name: &str, kind: Kind, index: bool| Constraint { name: name.into(), kind, columns: vec!["v".into()], references: None, full: false, index, enforced: true, on: None, id: String::new(), held: Default::default() };
        k.constraints = vec![named("One V", Kind::Unique, false), named("v_idx", Kind::Unique, true), named("up", Kind::ForeignKey, false)];
        k.checks = vec![("small".into(), "w < 9".into())];
        let on = |k: &TableMeta, name: &str| {
            let Some(crate::write::Stmt::Merge(m)) = crate::write::parse(&format!("INSERT INTO s.k VALUES (1, 2, 3) ON CONFLICT ON CONSTRAINT {name} DO NOTHING")) else { panic!("an upsert") };
            let on = m.upsert().expect("an upsert").conflicts(k, &m.target).map(|sets| sets.concat().join(", ")).map_err(|e| format!("{} {e}", crate::codes::of(&e)));
            (on, m.on_key(k), m.may_meet(k, &["v".to_string()]))
        };
        let no = |why: &str| Err(why.to_string());
        for (name, columns, key, meets) in [
            ("K_pkey", Ok("id".to_string()), true, true),
            ("\"One V\"", Ok("v".to_string()), false, false),
            ("nope", no("42704 constraint \"nope\" for table \"k\" does not exist"), false, false),
            ("v_idx", no("42704 constraint \"v_idx\" for table \"k\" does not exist"), false, false),
            ("up", no("42809 constraint in ON CONFLICT clause has no associated index"), false, false),
            ("small", no("42809 constraint in ON CONFLICT clause has no associated index"), false, false),
        ] {
            assert_eq!(on(&k, name), (columns, key, meets), "{name}");
        }
        k.key_name = "My PK".into();
        assert_eq!(on(&k, "\"My PK\"").0, Ok("id".to_string()), "the name the key's statement gave it");
        assert!(on(&k, "k_pkey").0.is_err());
    }

    #[test]
    fn a_key_is_compared_in_its_own_type_or_as_text() {
        assert!(same_key_type(&DataType::Int64, &DataType::Int64));
        assert!(same_key_type(&DataType::Utf8, &DataType::Utf8View));
        assert!(same_key_type(&DataType::LargeUtf8, &DataType::Utf8));
        assert!(!same_key_type(&DataType::Int64, &DataType::Decimal128(10, 1)), "2.5 compares as a decimal");
        assert!(!same_key_type(&DataType::Int64, &DataType::Int32));
        assert!(!same_key_type(&DataType::Utf8, &DataType::Int64));
    }
}
