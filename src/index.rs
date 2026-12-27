//! Indexes as objects (round 34). `CREATE INDEX` is kept in the catalog (`ix/{schema.name}`) and
//! is an object like any other: listed in `pondra.objects`, `pg_indexes` and `pg_class`, shown by
//! `SHOW CREATE INDEX`, described by `COMMENT ON INDEX`, renamed and dropped. An index is also part
//! of each data file written while it exists (ADR-137): a plain column of text, whole numbers,
//! decimals or binary gets a Parquet Bloom filter, so `c = …` skips row groups (`built`, read as a
//! file begins). A text column under gin or gist with trigram operators (`gin_trgm_ops`, or none) gets word lists instead:
//! each file lists the words of its rows, stretch by stretch, so that a `LIKE '%…%'` on the column can skip the rows that
//! hold none of them (ADR-138: `word_lists.rs` asks them). A column whose ranges already serve (dates, times, floats,
//! booleans), an expression, JSON and the other methods build nothing, and the notice says so by name. A schema copied from
//! Postgres, an ORM's migrations or dbt's indexes run as they are. Vector and text indexes
//! (`USING hnsw | ivfflat | bm25`) are refused by name until ADR-051's phase 2.
//!
//! As in Postgres, an index is in its table's schema and shares names with tables, views and
//! sequences; it names its columns by their stored names (a renamed column is followed, ADR-022)
//! and goes with its table, or with a column it names (`follow`, from `ddl::apply`).
use crate::store::{json, table_key, Lake, TableMeta};
use crate::file_formats::{parquet::blooms_for, Indexed};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use crate::write::Stmt;
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

pub fn key(name: &str) -> String { format!("ix/{name}") }

/// The lake's indexes by their names, as this statement's transaction has them (`txn::indexes_in`): what a list of them reads.
pub(crate) async fn every(lake: &Lake) -> Result<Vec<(String, Index)>> {
    let mut all = crate::records::Of::<Index>::new("ix/").all(&lake.cat).await?;
    crate::txn::indexes_in(lake, &mut all);
    Ok(all)
}

/// Does the index `name` name a column of its table that `scope` may not read (`Index::names_hidden`)?
pub(crate) async fn unread(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<bool> {
    let Some(i) = lake.cat.get::<Index>(&key(name)).await? else { return Ok(false) };
    let Some(these) = scope.columns(&i.table).flatten() else { return Ok(false) };
    let meta = lake.cat.meta(&table_key(&i.table)).await?;
    Ok(i.names_hidden(meta.as_deref(), |c| !these.contains(c)))
}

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

/// What an index builds for one of its keys (`Index::builds`): a Bloom filter in each file, that column's word lists, or
/// nothing, with the reason in a notice.
#[derive(Debug, PartialEq)]
pub(crate) enum Builds {
    Bloom,
    Words,
    Nothing(&'static str),
}

impl Index {
    /// What it builds for `key`, whose column is `field` (None: the key is an expression, not a column). A table's schema
    /// marks its JSON (`pg_json_make::is_json_field`), which is text here and built for no way yet. A btree, hash or no
    /// method gives a Bloom filter where the type allows (`blooms_for`); gin or gist over text with no operator class or
    /// the trigram one gives word lists, which each file begun carries for its column (`built`).
    pub(crate) fn builds(&self, key: &Key, field: Option<&Field>) -> Builds {
        let Some(f) = field else { return Builds::Nothing("an expression isn't a column") };
        if crate::pg_json_make::is_json_field(f) {
            return Builds::Nothing("JSON isn't built for yet");
        }
        let text = matches!(f.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        match self.using.as_deref().unwrap_or("btree").to_lowercase().as_str() {
            "none" | "btree" | "hash" | "art" if blooms_for(f.data_type()) => Builds::Bloom,
            "none" | "btree" | "hash" | "art" => Builds::Nothing("its ranges already skip by it"),
            "gin" | "gist" if text && trigram(&key.rest) => Builds::Words,
            "gin" | "gist" => Builds::Nothing("gin or gist builds word lists for a text column with gin_trgm_ops or gist_trgm_ops only"),
            _ => Builds::Nothing("this USING method isn't built yet"),
        }
    }

    /// What it builds on the plain columns it names, of a table of `schema`.
    fn asks(&self, schema: &Schema) -> Indexed {
        let mut out = Indexed::default();
        for key in &self.keys {
            let Some(column) = plain(&key.expr) else { continue };
            match self.builds(key, schema.field_with_name(&column).ok()) {
                Builds::Bloom => out.blooms.push(column),
                Builds::Words => out.words.push(column),
                Builds::Nothing(_) => {}
            }
        }
        out
    }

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
    /// `REINDEX TABLE t` or `REINDEX INDEX i` (`index`): the files its table has already get what it builds (`App::reindex`,
    /// which copies them outside the lake's lock).
    Rebuild { name: String, index: bool },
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
            Err(e) => Stmt::of_error(&e, format!("{e:#}")),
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
        return Ok(renamed.map_or_else(|_| Stmt::Invalid("ALTER INDEX [IF EXISTS] name RENAME TO new_name (an index has nothing else to change)".into()), ddl));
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

/// `REINDEX [(CONCURRENTLY | VERBOSE [on | off], …)] {TABLE | INDEX} [CONCURRENTLY] name`, Postgres's: the statements section's
/// entry's reader. Nobody waits for a REINDEX, so CONCURRENTLY says nothing more, and nor does VERBOSE.
pub(crate) fn rebuild(w: &mut crate::words::Words) -> Result<Stmt> {
    let read = (|| -> Result<Change> {
        w.expect("reindex")?;
        if w.sym('(') {
            loop {
                match w.next().map(|o| o.word()).unwrap_or_default().as_str() {
                    "concurrently" | "verbose" => {}
                    "tablespace" => return Err(crate::codes::coded("0A000", "REINDEX (TABLESPACE …): a lake has no tablespaces, leave it out")),
                    other => return Err(crate::codes::coded("42601", format!("unrecognized REINDEX option \"{other}\""))),
                }
                while w.0.last().is_some_and(|v| !matches!(v, crate::words::W::Sym(',' | ')'))) {
                    w.next(); // (on, off, true, 1: the option's value)
                }
                if !w.sym(',') {
                    break;
                }
            }
            w.expect_sym(')')?;
        }
        let index = match w.next().map(|k| k.word()).unwrap_or_default().as_str() {
            "table" => false,
            "index" => true,
            k @ ("schema" | "database" | "system") => return Err(crate::codes::coded("0A000", format!("REINDEX {}: write REINDEX TABLE t or REINDEX INDEX i, one at a time", k.to_uppercase()))),
            _ => bail!("expected TABLE or INDEX"),
        };
        let _ = w.is("concurrently");
        let name = w.name()?;
        w.done()?;
        Ok(Change::Rebuild { name, index })
    })();
    Ok(match read {
        Ok(c) => Stmt::Ddl(vec![crate::ddl::Ddl::Index(c)]),
        Err(e) if e.is::<crate::codes::Coded>() => Stmt::of_error(&e, format!("{e:#}")),
        Err(e) => Stmt::Refused("42601", format!("REINDEX [(CONCURRENTLY | VERBOSE)] {{TABLE | INDEX}} [CONCURRENTLY] name: {e:#}")),
    })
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
            Ok(match made(lake, &meta, c, &Names::default()).await? {
                Ok((name, index)) => {
                    lake.cat.commit(vec![(key(&name), json(&index))], &[]).await?;
                    answer_made(&name, &index, &meta)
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
            Ok(answer_made(&name, &index, &meta))
        }
        // (it would hold the lake's lock for as long as it copies: `write::ddl_led` has the leader's `App` carry it out)
        Change::Rebuild { name, .. } => Err(crate::codes::coded("0A000", format!("REINDEX {name}: run it on a node of the lake while one leads it"))),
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
            ensure!(!Names::default().taken(lake, &to).await?, "relation \"{to}\" already exists");
            lake.cat.commit(vec![(key(&to), json(&index))], &[key(&name)]).await?;
            Ok(j!({"index": name, "renamed": to}))
        }
        Change::Drop { names, if_exists } => {
            let (mut gone, mut missing, mut uniques) = (vec![], vec![], vec![]);
            for n in names {
                match find(lake, &n).await? {
                    Some((n, _)) => gone.push(n),
                    None => {
                        // (a unique index is its table's UNIQUE constraint: `constraints::unique_index`)
                        let (schema, short) = crate::text::split(&n);
                        match crate::constraints::index_of(lake, schema, short).await? {
                            Some(t) => uniques.push((t, short.to_string())),
                            None if if_exists => missing.push(n.clone()),
                            None => return Err(crate::codes::coded("42704", format!("index \"{n}\" does not exist"))),
                        }
                    }
                }
            }
            for (t, name) in uniques {
                crate::constraints::apply(lake, &t, crate::constraints::Change::Drop { name, if_exists: false, cascade: false }).await?;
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
/// Postgres's `{table}_{columns}_idx`, numbered while that is taken (`Names::free`). Err(name): IF NOT EXISTS, and a relation has
/// the name; nothing is made.
pub(crate) async fn made(lake: &Lake, meta: &TableMeta, c: Change, names: &Names) -> Result<Result<(String, Index), String>> {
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
            names.free(lake, &base, &|_| false).await?
        }
    };
    crate::ddl::new_name(lake, &name).await?;
    if names.taken(lake, &name).await? {
        ensure!(if_not_exists, "relation \"{name}\" already exists");
        return Ok(Err(name));
    }
    Ok(Ok((name, Index { object_id: Default::default(), table, keys: kept, using, include, predicate, with, made_by: None })))
}

/// What a `CREATE INDEX` answers once it is kept, `apply`'s and a transaction's (`txn::index_kept`): what each file written
/// from now on carries for it, said per key (`built_said`).
pub(crate) fn answer_made(name: &str, index: &Index, meta: &TableMeta) -> Value {
    let mut said = format!("index {name} on {} is kept as an object; {}", index.table, built_said(index, meta));
    // (the files there already have none of it)
    if (!meta.files.is_empty() || meta.sealed.is_some()) && meta.typed_schema().is_ok_and(|s| index.asks(&s) != Indexed::default()) {
        said.push_str(&format!("; REINDEX INDEX {name} builds it for the files {} already has", index.table));
    }
    j!({"index": name, "on": index.table, "notice": said})
}

/// What a `REINDEX` is of (`Change::Rebuild`): its table, and the index it names.
pub(crate) struct Rebuilt {
    pub table: String,
    index: Option<String>,
}

/// The table and the index a `REINDEX` names, or why it can't be done. A key's or a UNIQUE's index is its constraint, for which
/// nothing is built apart: Err(a notice).
pub(crate) async fn rebuilt(lake: &Lake, name: &str, index: bool) -> Result<std::result::Result<Rebuilt, String>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("{name} is an attached lake's: REINDEX it from a node of that lake")));
    let missing = || crate::codes::coded("42P01", format!("relation \"{name}\" does not exist"));
    if index {
        if let Some(i) = lake.cat.get::<Index>(&key(&local)).await? {
            return Ok(Ok(Rebuilt { table: i.table, index: Some(local) }));
        }
        let (schema, short) = crate::text::split(&local);
        let table = crate::constraints::index_of(lake, schema, short).await?.ok_or_else(missing)?;
        return Ok(Err(format!("{short} is {table}'s constraint: its files carry what it needs from the first")));
    }
    match lake.cat.get::<TableMeta>(&table_key(&local)).await?.filter(|_| !crate::sys::hidden(&local)) {
        Some(_) => Ok(Ok(Rebuilt { table: local, index: None })),
        None if lake.cat.get::<Value>(&crate::ddl::query_key(&local)).await?.is_some() => Err(crate::codes::coded("42809", format!("\"{name}\" is a view: REINDEX is for a table or a materialized view"))),
        None => Err(missing()),
    }
}

impl Rebuilt {
    /// What its index, or all its table's, build now, or why nothing is built.
    pub(crate) async fn asks(&self, lake: &Lake) -> Result<std::result::Result<Indexed, String>> {
        let table = &self.table;
        let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else { return Err(crate::codes::coded("42P01", format!("{table} was dropped or renamed while its files were copied"))) };
        let indexes = match &self.index {
            None => on(lake, table).await?,
            Some(name) => lake.cat.get::<Index>(&key(name)).await?.into_iter().collect(),
        };
        let out = together(&indexes, &meta)?;
        Ok(match indexes.is_empty() {
            true => Err(format!("table \"{table}\" has no indexes to reindex")),
            false if out == Indexed::default() => Err(indexes.iter().map(|i| built_said(i, &meta)).collect::<Vec<_>>().join("; ")),
            false if !matches!(meta.file_format.as_str(), "" | "parquet") => Err(format!("{table}'s files are in the {} format, which carries no indexes", meta.file_format)),
            false => Ok(out),
        })
    }
}

/// The notice's part on what the index builds, a sentence per key, `;`-joined. A key column that is one of the table's keys
/// has a filter already (a keyed table's files carry one for each key), and says so.
fn built_said(i: &Index, meta: &TableMeta) -> String {
    let schema = meta.typed_schema().ok();
    let said: Vec<String> = i.keys.iter().map(|key| {
        let column = plain(&key.expr);
        let sql = column.as_deref().map_or(key.expr.clone(), |c| meta.name_of(c).to_string());
        let field = column.as_deref().and_then(|c| schema.as_ref()?.field_with_name(c).ok());
        match i.builds(key, field) {
            Builds::Bloom if column.as_ref().is_some_and(|c| meta.key.contains(c)) => format!("{sql} is one of {}'s keys, whose files carry a filter for it already", i.table),
            Builds::Bloom => format!("each file written from now on has a Bloom filter for {sql}, which {sql} = … skips row groups by"),
            Builds::Words => format!("each file written from now on lists {sql}'s words, which LIKE '%…%' on it will skip rows by"),
            Builds::Nothing(why) => format!("nothing is built for {sql}: {why}"),
        }
    }).collect();
    said.join("; ")
}

/// Is an operator class one the word lists are built for (none, or the trigram ones)? As written, in any case.
fn trigram(rest: &str) -> bool { matches!(rest.trim().to_lowercase().as_str(), "" | "gin_trgm_ops" | "gist_trgm_ops") }

/// The Bloom filters and word lists the files begun now carry for table `table`: what its indexes build (`Index::builds`) on
/// each plain column they name, read from the index objects' records (`ddl::indexes_on`), so a file begun after a CREATE
/// INDEX has them. Read once per file begun, never per batch. A hidden table has none, and a missing record only means none.
pub(crate) async fn built(lake: &Lake, table: &str) -> Result<Indexed> {
    if crate::sys::hidden(table) {
        return Ok(Indexed::default());
    }
    let indexes = on(lake, table).await?;
    if indexes.is_empty() {
        return Ok(Indexed::default());
    }
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else { return Ok(Indexed::default()) };
    together(&indexes, &meta)
}

/// What `indexes` of the table `meta` build together, each column once.
fn together(indexes: &[Index], meta: &TableMeta) -> Result<Indexed> {
    let (mut out, schema) = (Indexed::default(), meta.typed_schema()?);
    for asks in indexes.iter().map(|i| i.asks(&schema)) {
        out.blooms.extend(asks.blooms);
        out.words.extend(asks.words);
    }
    for v in [&mut out.blooms, &mut out.words] {
        v.sort();
        v.dedup();
    }
    Ok(out)
}

/// The indexes on table `table`: by the records that name them (`ddl::indexes_on`), or, in a lake a guest leads (`pondra
/// sql`), which keeps no records, and for who reads a draft, whose indexes none names, from every index.
async fn on(lake: &Lake, table: &str) -> Result<Vec<Index>> {
    if !lake.cat.records_kept() && (lake.node.life.one_off() || lake.cat.draft().is_some()) {
        return Ok(crate::records::Of::<Index>::new("ix/").all(&lake.cat).await?.into_iter().map(|(_, i)| i).filter(|i| i.table == table).collect());
    }
    let mut out = vec![];
    for k in crate::ddl::indexes_on(lake, table).await? {
        out.extend(lake.cat.get::<Index>(&k).await?);
    }
    Ok(out)
}

/// What a `CREATE INDEX IF NOT EXISTS` answers for a name an index has.
pub(crate) fn answer_exists(name: &str) -> Value {
    j!({"index": name, "exists": true, "notice": format!("relation \"{name}\" already exists, skipping")})
}

/// The names relations have, as a statement that names an index asks (a CREATE INDEX; a UNIQUE, whose index has its name): the
/// lake's, and within a transaction those it holds, and those its drops let go, which are the lake's until its COMMIT.
#[derive(Default)]
pub(crate) struct Names {
    pub held: BTreeSet<String>,
    pub freed: BTreeSet<String>,
}

impl Names {
    /// Has a relation this name: a table, a view, a sequence, an index, or the one a key or a UNIQUE is?
    pub async fn taken(&self, lake: &Lake, name: &str) -> Result<bool> {
        if self.held.contains(name) || self.freed.contains(name) {
            return Ok(self.held.contains(name));
        }
        Ok(taken(lake, name).await? || crate::store::TABLES.all(&lake.cat).await?.iter().any(|(t, m)| crate::constraints::index_names(t, m).iter().any(|n| n == name)))
    }

    /// `base`, or the first of `base1`, `base2`, … that neither a relation nor `also` has: Postgres's name for what is given none.
    pub async fn free(&self, lake: &Lake, base: &str, also: &(dyn Fn(&str) -> bool + Sync)) -> Result<String> {
        let (mut name, mut n) = (base.to_string(), 0);
        while also(&name) || self.taken(lake, &name).await? {
            n += 1;
            name = format!("{base}{n}");
        }
        Ok(name)
    }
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
pub(crate) async fn find(lake: &Lake, name: &str) -> Result<Option<(String, Index)>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("{name} is an attached lake's index: change it from a node of that lake")));
    Ok(lake.cat.get::<Index>(&key(&local)).await?.map(|i| (local, i)))
}

/// An expression with each column it names put another way (`to`: SQL's name to the stored one,
/// kept quoted, or back to SQL's as it is written), or the first column `to` refuses.
pub(crate) fn rewrite(text: &str, quoted: bool, to: &dyn Fn(&str) -> Result<String>) -> Result<String> {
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

/// The indexes on table `name` as a rewrite of it leaves them (`replace::replace`): of columns stored under the names SQL gives them in its
/// entry before it, `old`.
pub(crate) async fn rewritten(lake: &Lake, name: &str, old: &TableMeta) -> Result<Vec<(String, Vec<u8>)>> {
    let (all, mut puts) = (crate::records::Of::<Index>::new("ix/"), vec![]);
    for (index, mut i) in all.all(&lake.cat).await?.into_iter().filter(|(_, i)| i.table == name) {
        if i.columns().iter().all(|c| old.name_of(c) == c) {
            continue;
        }
        for text in i.keys.iter_mut().map(|k| &mut k.expr).chain(&mut i.predicate) {
            *text = rewrite(text, true, &|c| Ok(old.name_of(c).to_string()))?;
        }
        i.include.iter_mut().for_each(|c| *c = old.name_of(c).to_string());
        puts.push(all.put(&index, &i));
    }
    Ok(puts)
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

/// Its WHERE in SQL's names, if it is over some of its table's rows.
pub fn rows_sql(i: &Index, meta: Option<&TableMeta>) -> Option<String> { i.predicate.as_ref().map(|p| in_sql(p, meta)) }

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
    if let Some(p) = rows_sql(i, meta) {
        out += &format!(" WHERE {}", shown(&p));
    }
    out
}

/// A key as written back: an expression that isn't a column or a call goes in parentheses, as
/// Postgres writes it (`lower(email)`, `(a + b)`).
pub(crate) fn shown(expr: &str) -> String {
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

    /// What each (USING, operator class as written, column's type) builds, one of `bloom`, `words`, `nothing`: a Bloom filter
    /// where the type allows and the method is btree, hash or none; word lists for gin or gist over text with the trigram
    /// class or none; nothing else, a JSON column and an expression included.
    #[test]
    fn what_an_index_builds() {
        use datafusion::arrow::datatypes::{DataType, Field};
        let index = |using: Option<&str>| Index { object_id: Default::default(), table: "t".into(), keys: vec![], using: using.map(str::to_string), include: vec![], predicate: None, with: vec![], made_by: None };
        let label = |b: Builds| match b {
            Builds::Bloom => "bloom",
            Builds::Words => "words",
            Builds::Nothing(_) => "nothing",
        };
        let json = Field::new("j", DataType::Utf8, true).with_metadata(std::iter::once((crate::pg_functions::MARK.to_string(), "json".to_string())).collect());
        let field = |t: DataType| Field::new("c", t, true);
        let cases = [
            (None, "", field(DataType::Int64), "bloom"),
            (Some("btree"), "", field(DataType::Utf8), "bloom"),
            (Some("hash"), "", field(DataType::Decimal128(10, 2)), "bloom"),
            (Some("btree"), "", field(DataType::Binary), "bloom"),
            (Some("btree"), "", field(DataType::UInt32), "bloom"),
            (None, "", field(DataType::Date32), "nothing"),
            (None, "", field(DataType::Float64), "nothing"),
            (None, "", field(DataType::Boolean), "nothing"),
            (None, "", field(DataType::Int16), "nothing"),
            (Some("brin"), "", field(DataType::Int64), "nothing"),
            (Some("gin"), "", field(DataType::Utf8), "words"),
            (Some("gin"), " gin_trgm_ops", field(DataType::Utf8), "words"),
            (Some("gist"), " gist_trgm_ops", field(DataType::LargeUtf8), "words"),
            (Some("gin"), " jsonb_path_ops", field(DataType::Utf8), "nothing"),
            (Some("gin"), "", field(DataType::Int64), "nothing"),
            (Some("gin"), " gin_trgm_ops DESC", field(DataType::Utf8), "nothing"),
            (None, "", json, "nothing"),
        ];
        for (using, rest, f, want) in cases {
            let key = Key { expr: "c".into(), rest: rest.into() };
            assert_eq!(label(index(using).builds(&key, Some(&f))), want, "{using:?} {rest:?} {:?}", f.data_type());
        }
        let expr = Key { expr: "lower(c)".into(), rest: String::new() };
        assert_eq!(label(index(None).builds(&expr, None)), "nothing", "an expression builds nothing");
    }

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
        let names = |held: &[&str], freed: &[&str]| Names { held: held.iter().map(|n| n.to_string()).collect(), freed: freed.iter().map(|n| n.to_string()).collect() };
        let (name, index) = made(&lake, &meta, create(None, false), &names(&[], &[])).await?.expect("a new name");
        assert_eq!((name.as_str(), index.table.as_str(), index.made_by.is_none()), ("m_email_idx", "m", true));
        assert_eq!(made(&lake, &meta, create(None, false), &names(&["m_email_idx"], &[])).await?.expect("1").0, "m_email_idx1");
        // (the lake has it: 1 again, and the transaction's own 1 makes 2)
        lake.cat.commit(vec![(key("m_email_idx"), json(&index))], &[]).await?;
        assert_eq!(made(&lake, &meta, create(None, false), &names(&[], &[])).await?.expect("1").0, "m_email_idx1");
        assert_eq!(made(&lake, &meta, create(None, false), &names(&["m_email_idx1"], &[])).await?.expect("2").0, "m_email_idx2");
        // (an index on a table this transaction dropped frees its name)
        assert_eq!(made(&lake, &meta, create(None, false), &names(&[], &["m_email_idx"])).await?.expect("freed").0, "m_email_idx");
        assert_eq!(made(&lake, &meta, create(Some("m_named"), false), &names(&[], &[])).await?.expect("written").0, "m_named");
        assert!(made(&lake, &meta, create(Some("m_email_idx"), false), &names(&[], &[])).await.is_err(), "taken, without IF NOT EXISTS");
        assert_eq!(made(&lake, &meta, create(Some("m_email_idx"), true), &names(&[], &[])).await?.expect_err("exists"), "m_email_idx");
        assert_eq!(made(&lake, &meta, create(Some("m_named"), true), &names(&["m_named"], &[])).await?.expect_err("held"), "m_named");
        assert!(made(&lake, &meta, create(Some("m_named"), false), &names(&["m_named"], &[])).await.is_err(), "held, without IF NOT EXISTS");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
