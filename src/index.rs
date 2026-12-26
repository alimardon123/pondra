//! Indexes as objects (round 34). `CREATE INDEX` is kept in the catalog (`ix/{schema.name}`) and
//! is an object like any other: listed in `pondra.objects`, `pg_indexes` and `pg_class`, shown by
//! `SHOW CREATE INDEX`, described by `COMMENT ON INDEX`, renamed and dropped. Nothing is built for
//! one yet, and its notice says so: every file already carries its columns' ranges, which a filter
//! skips files and row groups by, and `CLUSTER BY` orders a table's rows so those ranges are
//! narrow, the work a B-tree does elsewhere. So a schema copied from Postgres, an ORM's migrations
//! or dbt's indexes run as they are. Vector and text indexes (`USING hnsw | ivfflat | bm25`) are
//! refused by name until ADR-051's phase 2.
//!
//! As in Postgres, an index is in its table's schema and shares names with tables, views and
//! sequences; it names its columns by their stored names (a renamed column is followed, ADR-022)
//! and goes with its table, or with a column it names (`follow`, from `ddl::apply`).
use crate::store::{json, table_key, Lake, TableMeta};
use crate::write::Stmt;
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

pub fn key(name: &str) -> String { format!("ix/{name}") }

/// Does the index `name` name a column of its table that `scope` may not read (`Index::names_hidden`)?
pub(crate) async fn unread(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<bool> {
    let Some(i) = lake.cat.get::<Index>(&key(name)).await? else { return Ok(false) };
    let Some(these) = scope.columns(&i.table).flatten() else { return Ok(false) };
    let meta = lake.cat.meta(&table_key(&i.table)).await?;
    Ok(i.names_hidden(meta.as_deref(), |c| !these.contains(c)))
}

const NOTICE: &str = "nothing is built for it: every file keeps its columns' ranges, which filters skip files and row groups by, and CLUSTER BY orders a table's rows to keep them narrow";

/// An index as the catalog keeps it: its expressions over stored column names, quoted.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Index {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub table: String,
    pub keys: Vec<Key>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub using: Option<String>, // as written: btree, hash, brin, art…
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include: Vec<String>, // stored names
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>, // a partial index's WHERE
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub with: Vec<String>, // storage parameters, as written
    /// The transaction's mark (`txn::made_by`) on an index it kept until COMMIT: a COMMIT sent again finds its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made_by: Option<String>,
}

impl Index {
    /// The stored columns it names: its keys' expressions', its predicate's and its include.
    pub(crate) fn columns(&self) -> Vec<String> { self.keys.iter().flat_map(|k| columns(&k.expr)).chain(self.predicate.iter().flat_map(|p| columns(p))).chain(self.include.iter().cloned()).collect() }

    /// Does it name a column its reader may not read (`hidden`, asked of each by its name in SQL: `meta` is its table's)? Its
    /// statement says every column it names, a key's, INCLUDE's and its WHERE's, so no listing shows such a one (invariant 382).
    pub(crate) fn names_hidden(&self, meta: Option<&TableMeta>, hidden: impl Fn(&str) -> bool) -> bool {
        self.columns().iter().any(|c| hidden(meta.map_or(c.as_str(), |m| m.name_of(c))))
    }
}

/// One of an index's keys: an expression, then its operator class and order as written.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Key {
    pub expr: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rest: String,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Create { name: Option<String>, table: String, keys: Vec<Key>, using: Option<String>, include: Vec<String>, predicate: Option<String>, with: Vec<String>, if_not_exists: bool },
    Rename { name: String, to: String, if_exists: bool },
    Drop { names: Vec<String>, if_exists: bool },
    /// Writes an index a transaction kept (`txn::made_at_once`): its table as the transaction names it, its columns stored names,
    /// checked as `Create` checks them (the name free, or its own under its transaction's mark).
    Put { name: String, index: Index },
}

/// `CREATE [UNIQUE] INDEX`, read from sqlparser's tree, which reads each of its forms: the statements section's entries'
/// reader (`Read::Tree`, step 8 PR 8c2). A UNIQUE index on columns is the table's UNIQUE constraint (`constraints.rs`).
pub(crate) fn created(s: &ast::Statement) -> Result<Stmt> {
    Ok(match s {
        ast::Statement::CreateIndex(c) if c.unique => match crate::constraints::unique_index(c) {
            Ok(d) => Stmt::Ddl(vec![d]),
            Err(e) => Stmt::Invalid(format!("{e:#}")),
        },
        ast::Statement::CreateIndex(c) => match create(c.clone()) {
            Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::Index(c)]),
            Err(e) => Stmt::of_error(&e, format!("{e:#}")),
        },
        _ => Stmt::Invalid("CREATE INDEX [IF NOT EXISTS] [name] ON table [USING method] (column [, …]) [WHERE condition]".into()),
    })
}

/// `ALTER INDEX [IF EXISTS] name RENAME TO new_name` and `DROP INDEX [IF EXISTS] name [, …] [CASCADE | RESTRICT]` (MySQL's
/// `ON table` after it, as the parser read it), by their words: the statements section's entries' reader.
pub(crate) fn read(w: &mut crate::words::Words) -> Result<Stmt> {
    let ddl = |c: Change| Stmt::Ddl(vec![crate::ddl::Ddl::Index(c)]);
    let verb = w.next().map(|v| v.word()).unwrap_or_default();
    let if_exists = |w: &mut crate::words::Words| -> Result<bool> {
        w.expect("index")?;
        Ok(w.is("if") && {
            w.expect("exists")?;
            true
        })
    };
    if verb == "alter" {
        let renamed = (|| -> Result<Change> {
            let if_exists = if_exists(w)?;
            let name = w.name()?;
            w.expect_all(&["rename", "to"])?;
            let to = w.name()?;
            w.done()?;
            Ok(Change::Rename { name, to, if_exists })
        })();
        return Ok(renamed.map_or_else(|_| Stmt::Invalid("ALTER INDEX [IF EXISTS] name RENAME TO new_name (an index has nothing else to change: nothing is built for it)".into()), ddl));
    }
    let dropped = (|| -> Result<Change> {
        let if_exists = if_exists(w)?;
        let names = w.names()?;
        let _ = w.is("cascade") || w.is("restrict");
        if w.is("on") {
            w.name()?; // (an index's name is its schema's, whichever table it is on)
        }
        w.done()?;
        Ok(Change::Drop { names, if_exists })
    })();
    Ok(dropped.map_or_else(|_| Stmt::Invalid("DROP INDEX [IF EXISTS] name [, …]".into()), ddl))
}

/// What a `CREATE INDEX` says, checked as far as it can be without the table.
fn create(c: ast::CreateIndex) -> Result<Change> {
    ensure!(c.alter_options.is_empty(), crate::codes::coded("0A000", format!("CREATE INDEX … {}: MySQL's options for ALTER TABLE aren't taken", c.alter_options.iter().map(|o| o.to_string()).collect::<Vec<_>>().join(" "))));
    let using = c.using.as_ref().or_else(|| c.index_options.iter().find_map(|o| match o {
        ast::IndexOption::Using(u) => Some(u),
        _ => None,
    }));
    let using = using.map(|u| u.to_string().to_lowercase());
    if let Some(u) = using.as_deref().filter(|u| matches!(*u, "hnsw" | "ivfflat" | "bm25" | "fts" | "diskann" | "vector")) {
        return Err(crate::codes::coded("0A000", format!("USING {u}: vector and text indexes come with ADR-051's phase 2; until then a nearest-neighbour query scans exactly (ORDER BY array_cosine_distance(…) LIMIT k)")));
    }
    ensure!(!c.columns.is_empty(), crate::codes::coded("42601", "CREATE INDEX … ON table (column [, …]): the columns it is on"));
    let keys = c.columns.iter().map(|k| {
        let class = k.operator_class.as_ref().map_or(String::new(), |c| format!(" {c}"));
        Key { expr: crate::text::print(&k.column.expr), rest: format!("{class}{}", k.column.options) }
    }).collect();
    Ok(Change::Create {
        name: c.name.as_ref().map(crate::text::object),
        table: crate::text::object(&c.table_name),
        keys,
        using,
        include: c.include.iter().map(crate::text::ident).collect(),
        predicate: c.predicate.as_ref().map(|p| match p {
            ast::Expr::Nested(p) => crate::text::print(&**p), // (`WHERE (a IS NOT NULL)` as SHOW CREATE writes it)
            p => crate::text::print(p),
        }),
        with: c.with.iter().map(crate::text::print).collect(),
        if_not_exists: c.if_not_exists,
    })
}

/// Leader: carry one out.
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    match c {
        Change::Create { name, table, keys, using, include, predicate, with, if_not_exists } => {
            let (other, table) = crate::ddl::resolve(lake, &table).await?;
            ensure!(other.is_none(), crate::codes::coded("0A000", format!("{table} is an attached lake's: make its index from a node of that lake")));
            let meta = match lake.cat.get::<TableMeta>(&table_key(&table)).await?.filter(|_| !crate::sys::hidden(&table)) {
                Some(m) => m,
                None if lake.cat.get::<Value>(&crate::ddl::query_key(&table)).await?.is_some() => bail!("\"{table}\" is a view: an index is on a table or a materialized view"),
                None => bail!("relation \"{table}\" does not exist"),
            };
            let c = Change::Create { name, table: table.clone(), keys, using, include, predicate, with, if_not_exists };
            Ok(match made(lake, &meta, c, &BTreeSet::new(), &BTreeSet::new()).await? {
                Ok((name, index)) => {
                    lake.cat.commit(vec![(key(&name), json(&index))], &[]).await?;
                    answer_made(&name, &table)
                }
                Err(name) => answer_exists(&name),
            })
        }
        Change::Put { name, index } => {
            let meta = lake.cat.get::<TableMeta>(&table_key(&index.table)).await?.filter(|_| !crate::sys::hidden(&index.table));
            let meta = meta.with_context(|| format!("relation \"{}\" does not exist", index.table))?;
            ensure!(index.columns().iter().all(|c| meta.live().any(|(s, _, _)| s == c)), crate::codes::coded("42703", format!("an index's column does not exist in {}", index.table)));
            // (its own, under its transaction's mark, is written over: a COMMIT sent again)
            let own = lake.cat.get::<Index>(&key(&name)).await?.is_some_and(|i| i.made_by.is_some() && i.made_by == index.made_by);
            ensure!(own || !taken(lake, &name).await?, "relation \"{name}\" already exists");
            lake.cat.commit(vec![(key(&name), json(&index))], &[]).await?;
            Ok(answer_made(&name, &index.table))
        }
        Change::Rename { name, to, if_exists } => {
            let Some((name, index)) = find(lake, &name).await? else {
                // (a key's or a UNIQUE's is its constraint)
                let ((schema, short), to) = (crate::text::split(&name), crate::text::split(&to).1);
                if let Some(t) = crate::constraints::index_of(lake, schema, short).await? {
                    crate::constraints::apply(lake, &t, crate::constraints::Change::Rename { name: short.into(), to: to.into() }).await?;
                    return Ok(j!({"index": name, "renamed": crate::text::join(schema, to)})); // (the index's, not its table's: what follows a rename goes by this, `follow`)
                }
                // (Rails renames a table, then its `a_pkey` to `b_pkey`: a key given no name went by that one with its table)
                if short.ends_with("_pkey") && crate::constraints::index_of(lake, schema, to).await?.is_some_and(|t| crate::table_record::pkey("", &t) == to) {
                    return Ok(j!({"index": name, "renamed": to}));
                }
                if !if_exists {
                    return Err(crate::codes::coded("42P01", format!("relation \"{name}\" does not exist")));
                }
                return Ok(j!({"index": name, "exists": false, "notice": format!("relation \"{short}\" does not exist, skipping")}));
            };
            let to = match to.split('.').collect::<Vec<_>>()[..] {
                [t] => crate::text::join(crate::text::split(&name).0, t),
                _ => to,
            };
            ensure!(crate::text::split(&to).0 == crate::text::split(&name).0, crate::codes::coded("0A000", "an index stays in its table's schema: give its new name alone"));
            let to = crate::ddl::new_name(lake, &to).await?;
            ensure!(!taken(lake, &to).await?, "relation \"{to}\" already exists");
            lake.cat.commit(vec![(key(&to), json(&index))], &[key(&name)]).await?;
            Ok(j!({"index": name, "renamed": to}))
        }
        Change::Drop { names, if_exists } => {
            let (mut gone, mut missing) = (vec![], vec![]);
            for n in names {
                match find(lake, &n).await? {
                    Some((n, _)) => gone.push(n),
                    None => {
                        // (a unique index is its table's UNIQUE constraint: `constraints::unique_index`)
                        let (schema, short) = crate::text::split(&n);
                        match crate::constraints::index_of(lake, schema, short).await? {
                            Some(t) => drop(crate::constraints::apply(lake, &t, crate::constraints::Change::Drop { name: short.into(), if_exists: false }).await?),
                            None if if_exists => missing.push(n.clone()),
                            None => return Err(crate::codes::coded("42704", format!("index \"{n}\" does not exist"))),
                        }
                    }
                }
            }
            lake.cat.commit(vec![], &gone.iter().map(|n| key(n)).collect::<Vec<_>>()).await?;
            let mut out = j!({"index": gone.first(), "dropped": gone});
            if !missing.is_empty() {
                out["notice"] = crate::ddl::skipping("index", &missing).into();
            }
            Ok(out)
        }
    }
}

/// The index a `CREATE INDEX` makes on a table, checked as far as the lake goes and as `held` and `freed` say (`apply` gives none;
/// a transaction's kept one, `txn::index_kept`, gives the names it holds and the lake's index names its dropped tables free).
/// `c` names its table as the statement does, resolved, and `meta` is the table's entry. Its name is the written one, or
/// Postgres's `{table}_{columns}_idx`, then `1`, `2`… while the lake or `held` has it. Err(name): IF NOT EXISTS, and an index
/// has the name; nothing is made.
pub(crate) async fn made(lake: &Lake, meta: &TableMeta, c: Change, held: &BTreeSet<String>, freed: &BTreeSet<String>) -> Result<Result<(String, Index), String>> {
    let Change::Create { name, table, keys, using, include, predicate, with, if_not_exists } = c else { bail!("an index: not a CREATE INDEX") };
    if let Some(f) = meta.kept_by() {
        return Err(TableMeta::kept_elsewhere(&table, f, "an index on it isn't taken yet")); // (I12a: its files are its format's; an index is kept from Pondra's own)
    }
    let stored = |n: &str| match (meta.stored(n), meta.output_kept(n)) {
        (Some(s), Some(_)) => Ok(s.to_string()),
        (None, Some(_)) => Err(crate::codes::coded("0A000", format!("{table} works {n} out as it is read, so an index can't be on it: index a column the view groups by, or make a table from the view (CREATE TABLE t AS SELECT * FROM {table})"))),
        (_, None) => Err(crate::codes::coded("42703", crate::rules::alter::no_column(&table, n))),
    };
    let mut kept = vec![];
    for k in &keys {
        kept.push(Key { expr: rewrite(&k.expr, true, &stored)?, rest: k.rest.clone() });
    }
    let include = include.iter().map(|c| stored(c)).collect::<Result<Vec<_>>>()?;
    let predicate = predicate.map(|p| rewrite(&p, true, &stored)).transpose()?;
    let (schema, t) = crate::text::split(&table);
    let name = match name {
        Some(n) => match n.rsplit_once('.') {
            Some((s, n)) => {
                ensure!(s == schema, crate::codes::coded("0A000", format!("an index is in its table's schema ({schema}), not {s}: give its name alone")));
                crate::text::join(schema, n)
            }
            None => crate::text::join(schema, &n),
        },
        None => {
            // (Postgres's name: the table's, its columns', `idx`; then idx1, idx2… while taken. The table is the name the statement used)
            let words: Vec<String> = kept.iter().map(|k| plain(&k.expr).map_or("expr".to_string(), |c| meta.name_of(&c).to_string())).collect();
            let base = crate::text::join(schema, &format!("{t}_{}_idx", words.join("_")));
            let mut i = 0;
            loop {
                let n = if i == 0 { base.clone() } else { format!("{base}{i}") };
                let clash = held.contains(&n) || (taken(lake, &n).await? && !freed.contains(&n));
                if !clash {
                    break n;
                }
                i += 1;
            }
        }
    };
    crate::ddl::new_name(lake, &name).await?;
    let there = held.contains(&name) || (lake.cat.get::<Value>(&key(&name)).await?.is_some() && !freed.contains(&name));
    if if_not_exists && there {
        return Ok(Err(name));
    }
    let clash = held.contains(&name) || (taken(lake, &name).await? && !freed.contains(&name));
    ensure!(!clash, "relation \"{name}\" already exists");
    Ok(Ok((name, Index { object_id: Default::default(), table, keys: kept, using, include, predicate, with, made_by: None })))
}

/// What a `CREATE INDEX` answers once it is kept, `apply`'s and a transaction's (`txn::index_kept`).
pub(crate) fn answer_made(name: &str, table: &str) -> Value {
    j!({"index": name, "on": table, "notice": format!("index {name} on {table} is kept as an object; {NOTICE}")})
}

/// What a `CREATE INDEX IF NOT EXISTS` answers for a name an index has.
pub(crate) fn answer_exists(name: &str) -> Value {
    j!({"index": name, "exists": true, "notice": format!("relation \"{name}\" already exists, skipping")})
}

/// Does a relation of the lake (a table, a view, a sequence, an index) have this name?
pub(crate) async fn taken(lake: &Lake, name: &str) -> Result<bool> { taken_but(lake, name, &[]).await }

/// `taken`, but for the catalog keys `gone` (a commit's deletes, which free them).
pub(crate) async fn taken_but(lake: &Lake, name: &str, gone: &[String]) -> Result<bool> {
    for k in [table_key(name), crate::ddl::query_key(name), crate::seq::key(name), key(name)] {
        if !gone.contains(&k) && lake.cat.get::<Value>(&k).await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The index a name resolves to in this lake.
async fn find(lake: &Lake, name: &str) -> Result<Option<(String, Index)>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("{name} is an attached lake's index: change it from a node of that lake")));
    Ok(lake.cat.get::<Index>(&key(&local)).await?.map(|i| (local, i)))
}

/// An expression with each column it names put another way (`to`: SQL's name to the stored one,
/// kept quoted, or back to SQL's as it is written), or the first column `to` refuses.
fn rewrite(text: &str, quoted: bool, to: &dyn Fn(&str) -> Result<String>) -> Result<String> {
    let mut e = crate::parsed::expression(text)?;
    let mut failed = None;
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        let named = match x {
            ast::Expr::Identifier(i) => Some(crate::text::ident(i)),
            ast::Expr::CompoundIdentifier(p) => p.last().map(crate::text::ident), // (t.c is c: an index is on one table)
            _ => None,
        };
        if let Some(n) = named {
            match to(&n) {
                Ok(s) => *x = ast::Expr::Identifier(if quoted { ast::Ident::with_quote('"', s) } else { ast::Ident::new(s) }),
                Err(err) => {
                    failed = Some(err);
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    });
    match failed {
        Some(e) => Err(e),
        None => Ok(crate::text::print(&e)),
    }
}

/// The columns an expression names, as kept (stored names).
fn columns(text: &str) -> Vec<String> {
    let mut out = vec![];
    if let Ok(e) = crate::parsed::expression(text) {
        let _ = crate::walk::visit_expressions(&e, |x| {
            if let ast::Expr::Identifier(i) = x {
                out.push(i.value.clone());
            }
            ControlFlow::<()>::Continue(())
        });
    }
    out
}

/// The column a key is, if it is one and not an expression.
fn plain(text: &str) -> Option<String> {
    match crate::parsed::expression(text) {
        Ok(ast::Expr::Identifier(i)) => Some(i.value),
        _ => None,
    }
}

/// Text over an index's stored names in SQL's (`meta`: its table's).
fn in_sql(text: &str, meta: Option<&TableMeta>) -> String {
    rewrite(text, false, &|c| Ok(crate::objects::ident(meta.map_or(c, |m| m.name_of(c))))).unwrap_or_else(|_| text.to_string())
}

/// Each of its keys in SQL's names, without the operator class and order said after it.
pub fn keys_sql(i: &Index, meta: Option<&TableMeta>) -> Vec<String> { i.keys.iter().map(|k| shown(&in_sql(&k.expr, meta))).collect() }

/// The statement that makes it, in SQL's names (`index` and `table` as they are to be written).
pub fn create_sql(index: &str, table: &str, i: &Index, meta: Option<&TableMeta>) -> String {
    let sql = |c: &str| crate::objects::ident(meta.map_or(c, |m| m.name_of(c)));
    let keys: Vec<String> = keys_sql(i, meta).iter().zip(&i.keys).map(|(key, k)| format!("{key}{}", k.rest)).collect();
    let mut out = format!("CREATE INDEX {index} ON {table}");
    if let Some(u) = &i.using {
        out += &format!(" USING {u}");
    }
    out += &format!(" ({})", keys.join(", "));
    if !i.include.is_empty() {
        out += &format!(" INCLUDE ({})", i.include.iter().map(|c| sql(c)).collect::<Vec<_>>().join(", "));
    }
    if !i.with.is_empty() {
        out += &format!(" WITH ({})", i.with.join(", "));
    }
    if let Some(p) = &i.predicate {
        out += &format!(" WHERE ({})", in_sql(p, meta));
    }
    out
}

/// A key as written back: an expression that isn't a column or a call goes in parentheses, as
/// Postgres writes it (`lower(email)`, `(a + b)`).
fn shown(expr: &str) -> String {
    let bare = crate::parsed::expression(expr).is_ok_and(|e| matches!(e, ast::Expr::Identifier(_) | ast::Expr::Function(_)));
    if bare { expr.to_string() } else { format!("({expr})") }
}

/// After a drop or a rename (`out`: what it answered): indexes go with their table, and with a
/// column they name; a renamed table's follow it.
pub async fn follow(lake: &Lake, out: &Value) -> Result<()> {
    let all = lake.cat.scan::<Index>("ix/", "ix0").await?;
    if all.is_empty() {
        return Ok(());
    }
    let renamed = match (out["table"].as_str(), out["renamed"].as_str()) {
        (Some(from), Some(to)) => Some((from, to)),
        _ => None,
    };
    let (mut put, mut gone) = (vec![], vec![]);
    for (k, mut i) in all {
        if let Some((_, to)) = renamed.filter(|(from, _)| *from == i.table) {
            i.table = to.to_string();
            put.push((k.clone(), json(&i)));
        }
        let meta = lake.cat.get::<TableMeta>(&table_key(&i.table)).await?;
        let live = |c: &String| meta.as_ref().is_some_and(|m| m.live().any(|(s, _, _)| s == c));
        if meta.is_none() || !i.columns().iter().all(live) {
            put.retain(|(p, _)| *p != k);
            gone.push(k);
        }
    }
    if !put.is_empty() || !gone.is_empty() {
        lake.cat.commit(put, &gone).await?;
    }
    Ok(())
}

/// Indexes as a commit that drops and renames tables, and writes tables' new entries, leaves them (a transaction's COMMIT,
/// from `ddl::followers`): one on a table `moves` renames (`Some(to)`) is on `to`, one on a table it drops (`None`) goes,
/// and one naming a column the table's new entry in `entries` doesn't have goes, as `follow` does after each at once. Read
/// before the commit, whose puts and deletes these are; the names of the indexes that go come back too.
pub(crate) async fn followed(lake: &Lake, moves: &[(&str, Option<&str>)], entries: &[(String, Arc<TableMeta>)]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let all = lake.cat.scan::<Index>("ix/", "ix0").await?;
    let (mut put, mut gone) = (vec![], vec![]);
    for (k, mut i) in all {
        // (the moves are simultaneous: an index moves once, from the table it is on as it was)
        match moves.iter().find(|(from, _)| *from == i.table) {
            Some((_, None)) => {
                gone.push(k);
                continue;
            }
            Some((_, Some(to))) => {
                i.table = to.to_string();
                put.push((k.clone(), json(&i)));
            }
            None => {}
        }
        if i.columns().iter().any(|c| crate::objects::lacks(entries, &i.table, c)) {
            put.retain(|(p, _)| *p != k);
            gone.push(k);
        }
    }
    Ok((put, gone.iter().map(|k| k.strip_prefix("ix/").unwrap_or(k.as_str()).to_string()).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_made_index_is_named_as_postgres_names_it_unless_a_name_is_taken() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-index-made-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("email".into(), "Utf8".into())]);
        let create = |name: Option<&str>, if_not_exists: bool| Change::Create {
            name: name.map(str::to_string),
            table: "m".into(),
            keys: vec![Key { expr: "email".into(), rest: String::new() }],
            using: None,
            include: vec![],
            predicate: None,
            with: vec![],
            if_not_exists,
        };
        let none = BTreeSet::new();
        let (name, index) = made(&lake, &meta, create(None, false), &none, &none).await?.expect("a new name");
        assert_eq!((name.as_str(), index.table.as_str(), index.made_by.is_none()), ("m_email_idx", "m", true));
        let held: BTreeSet<String> = ["m_email_idx".to_string()].into();
        assert_eq!(made(&lake, &meta, create(None, false), &held, &none).await?.expect("1").0, "m_email_idx1");
        // (the lake has it: 1 again, and the transaction's own 1 makes 2)
        lake.cat.commit(vec![(key("m_email_idx"), json(&index))], &[]).await?;
        assert_eq!(made(&lake, &meta, create(None, false), &none, &none).await?.expect("1").0, "m_email_idx1");
        let held: BTreeSet<String> = ["m_email_idx1".to_string()].into();
        assert_eq!(made(&lake, &meta, create(None, false), &held, &none).await?.expect("2").0, "m_email_idx2");
        // (an index on a table this transaction dropped frees its name)
        let freed: BTreeSet<String> = ["m_email_idx".to_string()].into();
        assert_eq!(made(&lake, &meta, create(None, false), &none, &freed).await?.expect("freed").0, "m_email_idx");
        assert_eq!(made(&lake, &meta, create(Some("m_named"), false), &none, &none).await?.expect("written").0, "m_named");
        assert!(made(&lake, &meta, create(Some("m_email_idx"), false), &none, &none).await.is_err(), "taken, without IF NOT EXISTS");
        assert_eq!(made(&lake, &meta, create(Some("m_email_idx"), true), &none, &none).await?.expect_err("exists"), "m_email_idx");
        let held: BTreeSet<String> = ["m_named".to_string()].into();
        assert_eq!(made(&lake, &meta, create(Some("m_named"), true), &held, &none).await?.expect_err("held"), "m_named");
        assert!(made(&lake, &meta, create(Some("m_named"), false), &held, &none).await.is_err(), "held, without IF NOT EXISTS");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
