//! ALTER TABLE and CREATE INDEX on one of the session's own tables. Its entry changes as a lake table's does in a transaction
//! (`txn::Alter`), then the table is made again with it and its rows are put in as an INSERT's are (`remade`), so every rule of the new
//! entry is looked at in one place, and what fails leaves the table as it was. A statement of several actions is a statement each
//! (`routines::run_steps`).

use super::*;
use crate::constraints::Change as Rule;
use crate::ddl::Change as Column;
use crate::index::{Change as Indexed, Index};
use crate::txn::Alter;

/// Is this an ALTER of one of session `s`'s own tables, a CREATE INDEX on one, or about an index of one?
pub(super) fn own(s: &str, stmt: &Stmt) -> bool {
    match stmt {
        Stmt::AddColumn(t, ..) | Stmt::AddFilled(t, ..) | Stmt::AddKey(t, ..) | Stmt::Retype(t, _) | Stmt::SetOptions(t, ..) => has(s, t, true),
        Stmt::Ddl(d) => !d.is_empty() && d.iter().all(|d| match d {
            Ddl::AlterColumn { table, .. } | Ddl::RenameTable { name: table, .. } | Ddl::Constraint { table, .. } | Ddl::Index(Indexed::Create { table, .. }) => has(s, table, true),
            Ddl::Index(Indexed::Drop { names, .. }) => !names.is_empty() && names.iter().all(|n| of_index(s, n).is_some()),
            Ddl::Index(Indexed::Rename { name, .. }) => of_index(s, name).is_some(),
            _ => false,
        }),
        _ => false,
    }
}

/// The table of session `s`'s that has the index `name`: one made by CREATE INDEX, or a UNIQUE's.
fn of_index(s: &str, name: &str) -> Option<String> {
    let of = |t: &Table| t.indexes.iter().any(|(n, _)| n == bare(name)) || t.meta.constraints.iter().any(|c| c.name == bare(name));
    peek(s, |x| x.tables.iter().find(|(_, t)| of(t)).map(|(n, _)| n.clone()))
}

/// The indexes of the current session's own tables, each as the lake keeps one: `pg_temp`'s names, and its table's entry.
pub(crate) fn indexes() -> Vec<(String, Index, Arc<TableMeta>)> {
    mine(|x| Some(x.tables.values().flat_map(|t| t.indexes.iter().map(|(n, i)| (crate::text::join(TEMP, n), i.clone(), t.meta.clone()))).collect())).unwrap_or_default()
}

/// Carries `stmt` out (`own` says it is one). One of several columns (`DROP COLUMN a, b`) changes them all or none.
pub(super) async fn run(app: &App, s: &str, stmt: &Stmt, by: &crate::auth::Principal) -> Result<Value> {
    let scope = &by.scope;
    // (its times are the session's clock's, as a lake table's ALTER's)
    let told = match stmt {
        Stmt::Ddl(d) => Some(Stmt::Ddl(d.clone())),
        Stmt::AddFilled(table, f, identity, quiet) => Some(Stmt::AddFilled(table.clone(), f.clone(), identity.clone(), *quiet)),
        _ => None, // (it says no time)
    };
    let told = match told {
        Some(stmt) => Some(Box::pin(crate::write::constants_told(&app.lake, stmt, by)).await?),
        None => None,
    };
    let stmt = told.as_ref().unwrap_or(stmt);
    let Stmt::Ddl(d) = stmt else { return altered(app, s, &stmt.table(), stmt, scope).await };
    let was = d.first().and_then(|d| match d { Ddl::AlterColumn { table, .. } => peek(s, |x| x.tables.get(table).cloned()).map(|t| (table.clone(), t)), _ => None });
    let mut out = Value::Null;
    for d in d {
        match one(app, s, d, scope).await {
            Ok(said) => out = said,
            Err(e) => {
                if let Some((name, was)) = was {
                    with(s, true, |x| Ok(x.put(Own::Table(name, Some(was)))))?;
                }
                return Err(e);
            }
        }
    }
    Ok(out)
}

async fn one(app: &App, s: &str, d: &Ddl, scope: &crate::rights::Scope) -> Result<Value> {
    match d {
        Ddl::AlterColumn { table, .. } | Ddl::Constraint { table, .. } => altered(app, s, table, &Stmt::Ddl(vec![d.clone()]), scope).await,
        Ddl::RenameTable { name, to, .. } => with(s, true, |x| renamed(x, name, crate::text::split(to).1)),
        Ddl::Index(Indexed::Create { name, keys, using, include, predicate, with: options, if_not_exists, table }) => {
            let (meta, held) = peek(s, |x| Some((x.tables.get(table)?.meta.clone(), x.names().map(|n| crate::text::join(TEMP, n)).collect()))).context(NO_SESSION)?;
            let name = name.as_ref().map(|n| bare(n).to_string());
            let c = Indexed::Create { name, table: crate::text::join(TEMP, table), keys: keys.clone(), using: using.clone(), include: include.clone(), predicate: predicate.clone(), with: options.clone(), if_not_exists: *if_not_exists };
            // (kept so that its name is taken and a DROP INDEX finds it: a table in memory is read whole either way)
            Ok(match crate::index::made(&app.lake, &meta, c, &crate::index::Names { held, freed: Default::default() }).await? {
                Ok((name, index)) => {
                    let name = bare(&name).to_string();
                    changed_in(s, table, |t| t.indexes.push((name.clone(), index)))?;
                    j!({"index": name, "on": table, "temporary": true})
                }
                Err(name) => crate::index::answer_exists(bare(&name)),
            })
        }
        Ddl::Index(Indexed::Drop { names, .. }) => {
            for name in names {
                let table = of_index(s, name).with_context(|| format!("index \"{name}\" does not exist"))?;
                changed_in(s, &table, |t| {
                    t.indexes.retain(|(n, _)| n != bare(name));
                    // (CREATE UNIQUE INDEX's: a row more isn't held to it, and what its rows hold of the others keeps their places, `once`)
                    let at = once(&table, &t.meta).iter().position(|(rule, _)| rule == bare(name));
                    if let Some(at) = at {
                        t.rows.iter_mut().for_each(|p| *p = p.without_rule(at));
                        Arc::make_mut(&mut t.meta).constraints.retain(|c| c.name != bare(name));
                    }
                })?;
            }
            Ok(j!({"index": names.first(), "dropped": names, "temporary": true}))
        }
        Ddl::Index(Indexed::Rename { name, to, .. }) => {
            let (table, to) = (of_index(s, name).with_context(|| format!("relation \"{name}\" does not exist"))?, crate::text::split(to).1.to_string());
            ensure!(!peek(s, |x| Some(x.names().any(|n| n == to))).unwrap_or(false), exists(&to));
            changed_in(s, &table, |t| {
                t.indexes.iter_mut().filter(|(n, _)| n == bare(name)).for_each(|(n, _)| *n = to.clone());
                Arc::make_mut(&mut t.meta).constraints.iter_mut().filter(|c| c.name == bare(name)).for_each(|c| c.name = to.clone());
            })?;
            Ok(j!({"index": name, "renamed": to}))
        }
        _ => bail!("not an ALTER of a temporary table"),
    }
}

/// The refusal of a name that one of the session's own has.
fn exists(name: &str) -> anyhow::Error { crate::codes::coded("42P07", format!("relation \"{name}\" already exists")) }

/// Changes what the session keeps of its table `name` beside its rows.
fn changed_in(s: &str, name: &str, change: impl FnOnce(&mut Table)) -> Result<()> {
    with(s, true, |x| {
        let mut t = x.tables.get(name).cloned().with_context(|| format!("no temporary table {name}"))?;
        change(&mut t);
        x.put(Own::Table(name.to_string(), Some(t)));
        Ok(())
    })
}

/// `ALTER TABLE name RENAME TO to`: its sequences go with it under their own names, and so does its key, as in Postgres.
fn renamed(x: &mut Session, name: &str, to: &str) -> Result<Value> {
    ensure!(!x.names().any(|n| n == to), exists(to));
    ensure!(!to.is_empty(), crate::codes::coded("42601", "a table needs a name"));
    let mut t = x.tables.get(name).cloned().with_context(|| format!("no temporary table {name}"))?;
    let meta = Arc::make_mut(&mut t.meta);
    if !meta.key.is_empty() {
        meta.key_name = meta.key_called(name);
    }
    t.indexes.iter_mut().for_each(|(_, i)| i.table = crate::text::join(TEMP, to));
    for sequence in x.sequences_of(name) {
        let mut s = x.sequences[&sequence].clone();
        s.owned = s.owned.as_deref().and_then(|o| o.rsplit_once('.')).map(|(_, column)| format!("{to}.{column}"));
        x.put(Own::Sequence(sequence, Some(s)));
    }
    x.put(Own::Table(name.to_string(), None));
    x.put(Own::Table(to.to_string(), Some(t)));
    Ok(j!({"table": name, "renamed": to}))
}

/// One change of the session's table `name`'s columns or constraints.
async fn altered(app: &App, s: &str, name: &str, stmt: &Stmt, scope: &crate::rights::Scope) -> Result<Value> {
    let lake = &app.lake;
    let was = peek(s, |x| x.tables.get(name).cloned()).with_context(|| format!("no temporary table {name}"))?;
    let mut m = (*was.meta).clone();
    let mut worked = None; // (a column whose values aren't those it had, and what gives them)
    let unchanged = || Ok(j!({"table": name, "temporary": true, "unchanged": true}));
    let untaken = |what: &str| Err(crate::codes::coded("0A000", format!("{name}: {what} on a temporary table isn't taken: give the table without it, or use a lake table (CREATE TABLE)")));
    let holds = was.rows.iter().any(|p| p.rows.num_rows() > 0);
    let alter = match stmt {
        Stmt::AddColumn(_, column, _, true, _) if m.stored(column).is_some() => return unchanged(),
        Stmt::AddColumn(_, column, sql_type, _, place) => Some(Alter::Add { column: column.clone(), sql_type: sql_type.clone(), place: place.clone() }),
        Stmt::AddFilled(_, f, _, true) if m.stored(&f.column).is_some() => return unchanged(),
        Stmt::AddFilled(_, f, identity, _) => {
            if holds && identity.is_none() {
                crate::defaults::owed(name, f)?;
            }
            Some(Alter::Fill((**f).clone()))
        }
        Stmt::AddKey(_, key, named) => {
            ensure!(m.key.is_empty(), crate::codes::coded("42P16", format!("multiple primary keys for table \"{name}\" are not allowed")));
            m.key = key.iter().map(|k| m.stored(k).map(str::to_string).ok_or_else(|| crate::codes::coded("42703", format!("column \"{k}\" of relation \"{name}\" does not exist")))).collect::<Result<_>>()?;
            m.key_name = named.clone();
            None
        }
        Stmt::Retype(_, r) => {
            crate::ddl::retypable(lake, name, &m, r).await?;
            if let Some(e) = r.using.as_deref().and_then(|u| crate::rules::not_a_row_rule(u, "transform expression")) {
                return Err(e);
            }
            let (to, value) = crate::replace::retyped_entry(lake, name, &m, r).await?;
            m = to;
            worked = Some((r.column.clone(), value));
            None
        }
        Stmt::Ddl(d) => match &d[..] {
            [Ddl::AlterColumn { column, change: Column::Type(sql_type), .. }] => {
                let r = crate::ddl::Retyped { column: column.clone(), sql_type: sql_type.clone(), using: None };
                return Box::pin(altered(app, s, name, &Stmt::Retype(name.to_string(), Box::new(r)), scope)).await;
            }
            [Ddl::AlterColumn { change: Column::Fill(f), .. }] => return Box::pin(altered(app, s, name, &Stmt::AddFilled(name.to_string(), f.clone(), None, false), scope)).await,
            [Ddl::AlterColumn { change: Column::Drop { if_exists: true }, column, .. }] if m.stored(column).is_none() => return unchanged(),
            [Ddl::AlterColumn { column, change: Column::Identity { always, declared, .. }, .. }] => {
                let (stored, _) = crate::defaults::numberable(name, column, &m)?;
                m.set_identity(&stored, crate::seq::Identity { always: *always, declared: declared.clone(), sequence: String::new(), serial: false });
                None
            }
            [Ddl::AlterColumn { column, change: Column::Default(Some(expr)), .. }] => {
                // (`Alter::Default` takes a DEFAULT over a sequence of the lake's alone)
                let stored = crate::defaults::column_of(name, &m, column)?;
                crate::defaults::validate(column, &m.col(&stored).map(|c| c.dtype.clone()).unwrap_or_default(), expr).await?;
                m.set_default(&stored, Some(expr.clone()));
                None
            }
            [Ddl::AlterColumn { column, change, .. }] => match Alter::of(column, change, 0) {
                None => return untaken("this ALTER COLUMN"),
                some => some,
            },
            [Ddl::Constraint { change, .. }] => match crate::constraints::named_check(name, &m, change.clone()) {
                Rule::Add(c, true) if crate::constraints::taken(name, &m, &c.name) => return Ok(crate::constraints::there_already(name, &c.name)),
                Rule::Add(c, _) if c.is_checked_unique() => Some(Alter::Unique { rule: c, at: 0 }),
                Rule::Add(c, _) => {
                    links_untaken(name, std::slice::from_ref(&c))?;
                    return Ok(j!({"table": name, "constraint": c.name})); // (NOT ENFORCED: taken, and kept nowhere, as CREATE TEMP TABLE's)
                }
                Rule::AddCheck(name, condition) => Some(Alter::Check { name, condition, at: 0, unproven: None }),
                Rule::AddUnproven(..) => return untaken("a NOT VALID constraint"),
                Rule::Drop { name: key, .. } if !m.key.is_empty() && m.key_called(name) == key => {
                    for k in std::mem::take(&mut m.key) {
                        m.set_not_null(&k, true); // (its columns take no NULL still, as in Postgres)
                    }
                    m.key_name = String::new();
                    None
                }
                Rule::Drop { name: rule, if_exists: true } if !crate::constraints::taken(name, &m, &rule) => return unchanged(),
                Rule::Drop { name, .. } => Some(Alter::Unrule { name }),
                Rule::Rename { name: from, to } => {
                    ensure!(!crate::constraints::taken(name, &m, &to), crate::codes::coded("42710", format!("constraint \"{to}\" for relation \"{name}\" already exists")));
                    ensure!(crate::constraints::taken(name, &m, &from), crate::codes::coded("42704", format!("constraint \"{from}\" for table \"{name}\" does not exist")));
                    if !m.key.is_empty() && m.key_called(name) == from {
                        m.key_name = to.clone();
                    }
                    m.constraints.iter_mut().map(|c| &mut c.name).chain(m.checks.iter_mut().map(|(n, _)| n)).filter(|n| **n == from).for_each(|n| *n = to.clone());
                    None
                }
                _ => return untaken("this constraint's change"),
            },
            _ => return untaken("this ALTER"),
        },
        _ => return untaken("SET (…)"),
    };
    if let Some(alter) = &alter {
        if alter.made(lake, name, &mut m, false).await?.is_none() {
            return unchanged();
        }
    }
    if let Stmt::AddFilled(_, f, Some(identity), _) = stmt {
        let stored = crate::defaults::column_of(name, &m, &f.column)?;
        m.set_identity(&stored, identity.clone());
    }
    remade(app, s, name, was, m, worked, scope).await?;
    Ok(j!({"table": name, "temporary": true}))
}

/// The session's table `name` (`was`) with the entry `m`, an altered one of its own: its definition said again (`replace::rewrite_spec`), and
/// its rows put in it by a query over the table it was. A column `m` adds takes its DEFAULT, and `worked`'s its expression's value.
async fn remade(app: &App, s: &str, name: &str, was: Table, m: TableMeta, worked: Option<(String, String)>, scope: &crate::rights::Scope) -> Result<()> {
    let quoted = crate::text::quoted;
    let value = |c: &crate::store::Col| match &worked { Some((column, value)) if *column == c.name => value.clone(), _ => quoted(c.stored_name()) };
    let had: Vec<&crate::store::Col> = m.star_cols().filter(|c| was.meta.stored(c.stored_name()).is_some()).collect();
    let (names, values): (Vec<String>, Vec<String>) = had.iter().map(|c| (c.name.clone(), value(c))).unzip();
    let now: std::collections::HashMap<String, String> = had.iter().map(|c| (c.stored_name().to_string(), c.name.clone())).collect(); // (what each column that stays was called, and is)
    let indexes = was.indexes.iter().filter(|(_, i)| i.columns().iter().all(|c| now.contains_key(c))).map(|(n, i)| Ok((n.clone(), i.renamed(&|c| now[c].clone())?))).collect::<Result<Vec<_>>>()?;
    let m = m.logical(); // (as SQL names it: the table made again keeps its columns under those names)
    let spec = serde_json::from_str(&crate::replace::rewrite_spec(&m, &m.key, &m.key_name))?;
    let (meta, rules, counters) = defined(app, s, name, &spec, false).await?;
    // (the sequences first: a column added as an identity takes its rows' numbers from them)
    let new: Vec<String> = counters.iter().map(|(n, _)| n.clone()).collect();
    with(s, true, |x| {
        counters.into_iter().for_each(|(n, c)| drop(x.put(Own::Sequence(n, Some(c)))));
        Ok(())
    })?;
    let query = format!("SELECT {} FROM {TEMP}.{} ORDER BY {}", values.join(", "), quoted(name), crate::text::ROW_ID);
    let made = async {
        let rows = given(app, name, (&meta, &rules), Some(&names), &query, false, scope).await?;
        let (rows, next) = changed(&meta, &rules, name, &[], &Ids::default(), std::slice::from_ref(&rows), 1, was.version + 1)?;
        room(s, name, &rows)?;
        with(s, true, |x| {
            ensure!(x.tables.get(name).is_some_and(|t| t.version == was.version), crate::codes::coded("40001", format!("{name} was changed by another statement of its session while it was altered: send the ALTER TABLE again")));
            // (a column's own sequence follows its name, and goes with it)
            for sequence in x.sequences_of(name).into_iter().filter(|n| !new.contains(n)) {
                let mut c = x.sequences[&sequence].clone();
                c.owned = c.owned.as_deref().and_then(|o| now.get(o.rsplit_once('.')?.1)).map(|column| format!("{name}.{column}"));
                let stays = c.owned.is_some();
                x.put(Own::Sequence(sequence, stays.then_some(c)));
            }
            x.put(Own::Table(name.to_string(), Some(Table { meta: Arc::new(meta.clone()), rules: rules.clone(), rows, on_commit: was.on_commit, next, version: was.version + 1, indexes })));
            Ok(())
        })
    };
    let made = made.await;
    if made.is_err() {
        with(s, true, |x| {
            new.iter().for_each(|n| drop(x.put(Own::Sequence(n.clone(), None))));
            Ok(())
        })?;
    }
    made
}
