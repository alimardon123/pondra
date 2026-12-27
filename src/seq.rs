//! Sequences and identity columns (round 34). `CREATE SEQUENCE s` keeps a counter in the catalog
//! (`sq/{name}`), and only the leader's sequencer moves it: `nextval('s')` takes a block of values
//! in the sequencer's next commit, durable before any is handed out, and hands them out on its own
//! node. So a busy column costs the leader a commit now and then, not a request a row: a node's
//! blocks double while they run out within a second (a key many rows take is then written about
//! once a second), and halve again when they last a minute. Values from one node come in order;
//! the nodes' interleave; a node that stops loses the rest of its block, a gap, as Postgres's
//! `CACHE` leaves one.
//!
//! A sequence is moved by the lake it is in (`Meant`): its record, its leader, its blocks, and who may write that
//! lake's tables. So a table of another database, attached here as `b`, takes its numbers by the name its sequence has
//! here: its DEFAULT, `nextval('t_id_seq')` there, is `nextval('b.public.t_id_seq')` in a statement of this lake (`attached`),
//! never this lake's sequence of the same name. The session keeps such a number as `b`'s, and `lastval()` answers it, as
//! it answers any `nextval` of the session's; `currval` tells the two apart by the name.
//!
//! An identity column (`GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY`, `serial`, MySQL's
//! `AUTO_INCREMENT`, Snowflake's `IDENTITY(1, 1)` and `AUTOINCREMENT`) is a sequence its column
//! owns, as in Postgres: `DEFAULT nextval('{table}_{column}_seq')` and NOT NULL, made with the
//! table and gone with it (`DROP TABLE … PURGE`; a table kept to be undropped keeps it, under
//! another name once its own is wanted, `make_way`), and not an object of its own. `ALWAYS` refuses a value given for it, and an UPDATE of it.
use crate::log::{Ack, Flush, Outcome, To};
use crate::records::Of;
use crate::store::{json, table_key, Lake, ObjectId, TableMeta};
use crate::write::Stmt;
use anyhow::{bail, ensure, Context};
use datafusion::arrow::array::{Array, AsArray, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result as DfResult};
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;
use crate::clock::Instant;
use std::time::Duration;

// (the statement-side parts of an identity column and its options: `rules/create.rs`, which the page reads too)
pub use crate::rules::create::{in_order, options_sql, serial_type, shape, Identity, Opt, Shape};
pub use crate::sequencer::{key, Op, Sequence};

type Result<T> = anyhow::Result<T>;

/// The options a `CREATE SEQUENCE` statement declares, or None when it isn't one (an apply compares them).
pub fn declared(sql: &str) -> Option<Vec<Opt>> {
    match read(&mut crate::words::Words::of(sql)?).ok() {
        Some(Stmt::Ddl(mut d)) => match d.pop() {
            Some(crate::ddl::Ddl::Sequence(Change::Create { declared, .. })) => Some(declared),
            _ => None,
        },
        _ => None,
    }
}

/// `CREATE SEQUENCE` again, as declared.
pub fn create_sql(name: &str, s: &Sequence) -> String {
    let options = options_sql(&s.declared);
    format!("CREATE SEQUENCE {name}{}{options}", if options.is_empty() { "" } else { " " })
}

// ---------------------------------------------------------------- statements

#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Create { name: String, declared: Vec<Opt>, replace: bool, if_not_exists: bool },
    Alter { name: String, declared: Vec<Opt>, restart: Option<Option<i64>>, rename: Option<String>, if_exists: bool },
    Drop { names: Vec<String>, if_exists: bool },
    /// OWNED BY: the table and the column, or none (NONE).
    Own { name: String, by: Option<(String, String)>, if_exists: bool },
}

/// `CREATE [OR REPLACE] [TEMP] SEQUENCE`, `ALTER SEQUENCE` and `DROP SEQUENCE`, by their words: the statements section's
/// entries' reader (`core_statements.rs`, step 8 PR 8c).
pub(crate) fn read(w: &mut crate::words::Words) -> anyhow::Result<Stmt> {
    use crate::ddl::Ddl;
    let invalid = |e: anyhow::Error| Stmt::Invalid(format!("{e:#}"));
    let verb = w.next().map(|x| x.word()).unwrap_or_default();
    if verb == "drop" {
        let read = |w: &mut crate::words::Words| -> anyhow::Result<Change> {
            w.expect("sequence")?;
            let if_exists = w.is("if") && {
                w.expect("exists")?;
                true
            };
            let names = w.names()?;
            let _ = w.is("cascade") || w.is("restrict"); // (as the parser reads them, and drops them)
            w.done()?;
            Ok(Change::Drop { names, if_exists })
        };
        return Ok(match read(w) {
            Ok(c) => Stmt::Ddl(vec![Ddl::Sequence(c)]),
            Err(_) => Stmt::Invalid("DROP SEQUENCE [IF EXISTS] name [, …]".into()),
        });
    }
    if verb == "alter" {
        w.expect("sequence")?;
        let if_exists = w.is("if") && {
            w.expect("exists")?;
            true
        };
        let name = w.name()?;
        let mut renamed = w.clone();
        if renamed.is("rename") && renamed.is("to") {
            if let Ok(to) = renamed.name() {
                if renamed.done().is_ok() {
                    return Ok(Stmt::Ddl(vec![Ddl::Sequence(Change::Alter { name, declared: vec![], restart: None, rename: Some(to), if_exists })]));
                }
            }
        }
        let mut owned = w.clone();
        if owned.is("owned") && owned.is("by") {
            let by = match owned.is("none") {
                true => None,
                false => match owned.name().ok().and_then(|c| c.rsplit_once('.').map(|(t, c)| (t.to_string(), c.to_string()))) {
                    Some(by) => Some(by),
                    None => return Ok(Stmt::Refused("42601", "invalid OWNED BY option: OWNED BY table.column, or OWNED BY NONE".into())),
                },
            };
            if owned.done().is_ok() {
                return Ok(Stmt::Ddl(vec![Ddl::Sequence(Change::Own { name, by, if_exists })]));
            }
        }
        return Ok(match crate::rules::create::options_in(w.rest_upper(), true) {
            Ok((declared, None)) if declared.is_empty() => {
                Stmt::Invalid(format!("ALTER SEQUENCE {name}: what to change (RESTART [WITH n], INCREMENT BY n, MINVALUE n, MAXVALUE n, START WITH n, CACHE n, [NO] CYCLE, AS type, RENAME TO name)"))
            }
            Ok((declared, restart)) => Stmt::Ddl(vec![Ddl::Sequence(Change::Alter { name, declared, restart, rename: None, if_exists })]),
            Err(e) => invalid(e),
        });
    }
    let replace = w.is("or") && {
        w.expect("replace")?;
        true
    };
    let temporary = w.is("temp") || w.is("temporary");
    w.expect("sequence")?;
    let if_not_exists = w.is("if") && {
        w.expect_all(&["not", "exists"])?;
        true
    };
    let name = w.name()?;
    let name = if temporary { crate::text::join(crate::text::TEMP, crate::temp::bare(&name)) } else { name }; // (the session's own: `temp::sequence`)
    Ok(match crate::rules::create::options_in(w.rest_upper(), false) {
        _ if replace && if_not_exists => Stmt::Invalid("CREATE OR REPLACE SEQUENCE … IF NOT EXISTS: one or the other".into()),
        Ok((declared, _)) => Stmt::Ddl(vec![Ddl::Sequence(Change::Create { name, declared, replace, if_not_exists })]),
        Err(e) => invalid(e),
    })
}

/// `ALTER TABLE t ALTER [COLUMN] c ADD GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY [([SEQUENCE NAME s] START WITH 1 …)]`, as
/// pg_dump writes an identity column: sqlparser has no SEQUENCE NAME. None: not this statement.
pub(crate) fn added(sql: &str) -> Option<Stmt> {
    let mut w = crate::words::Words::of(sql)?;
    w.expect_all(&["alter", "table"]).ok()?;
    let _ = w.is("only"); // (no table has children here)
    let table = w.name().ok()?;
    w.expect("alter").ok()?;
    let _ = w.is("column");
    let column = w.part().ok()?;
    w.expect_all(&["add", "generated"]).ok()?;
    let always = w.is("always");
    if !always {
        w.expect_all(&["by", "default"]).ok()?;
    }
    w.expect_all(&["as", "identity"]).ok()?;
    let (mut sequence, mut options) = (None, vec![]);
    if w.sym('(') {
        if w.is("sequence") {
            w.expect("name").ok()?;
            sequence = Some(w.name().ok()?);
        }
        options = w.rest_upper();
        options.pop().filter(|last| last == ")")?;
    }
    w.done().ok()?;
    Some(match crate::rules::create::options_in(options, false) {
        Ok((declared, _)) => Stmt::Ddl(vec![crate::ddl::Ddl::AlterColumn { table, column, change: crate::ddl::Change::Identity { always, declared, sequence } }]),
        Err(e) => Stmt::Invalid(format!("{e:#}")),
    })
}

pub use crate::text::object_of;

/// What an `ALTER SEQUENCE IF EXISTS` of a sequence that isn't there answers, in Postgres's words.
fn skipping(name: &str) -> Value { j!({"sequence": name, "exists": false, "notice": format!("relation \"{}\" does not exist, skipping", crate::text::split(name).1)}) }

/// Leader: carry one out (under the lake's lock); the counters move in the sequencer (`Held`).
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    match c {
        Change::Create { name, declared, replace, if_not_exists } => {
            let name = crate::ddl::new_name(lake, &name).await?;
            make_way(lake, &name).await?;
            if let Some(s) = lake.cat.get::<Sequence>(&key(&name)).await? {
                if if_not_exists {
                    return Ok(j!({"sequence": name, "exists": true}));
                }
                ensure!(replace, "relation \"{name}\" already exists (CREATE OR REPLACE SEQUENCE, or IF NOT EXISTS)");
                ensure!(s.owned.is_none(), crate::codes::coded("42809", format!("sequence {name} numbers {}: it goes with its table", s.owned.unwrap_or_default())));
            }
            ensure!(!relation(lake, &name).await?, "relation \"{name}\" already exists: a table or view has the name");
            submit(lake, Op::Make { name: name.clone(), declared, owned: None }).await?;
            Ok(j!({"sequence": name}))
        }
        Change::Alter { name, declared, restart, rename, if_exists } => {
            let Some((name, s)) = there(lake, &name).await? else {
                ensure!(if_exists, "relation \"{name}\" does not exist");
                return Ok(skipping(&name));
            };
            if let Some(to) = rename {
                ensure!(s.owned.is_none(), crate::codes::coded("42809", format!("sequence {name} numbers {}: it is named with its table", s.owned.unwrap_or_default())));
                if let Some((t, c)) = used_by(lake, &name).await? {
                    bail!(crate::codes::coded("2BP01", format!("cannot rename sequence {name}: {t}.{c} takes its DEFAULT from it by name")));
                }
                let (_, to) = crate::ddl::rename_names(lake, &name, &to).await?; // (a bare name stays in the sequence's schema, as a table's does)
                ensure!(!relation(lake, &to).await? && lake.cat.get::<Sequence>(&key(&to)).await?.is_none(), "relation \"{to}\" already exists");
                let ack = submit(lake, Op::Rename { name: name.clone(), to: to.clone() }).await?;
                followed(lake, &[(name.clone(), to.clone())], &[ack]).await;
                return Ok(j!({"sequence": name, "renamed": to}));
            }
            s.altered(&declared, restart, 0)?; // (refused here by its code: the sequencer's refusal is words)
            submit(lake, Op::Alter { name: name.clone(), declared, restart }).await?;
            Ok(j!({"sequence": name, "altered": true}))
        }
        Change::Drop { names, if_exists } => {
            let (mut dropped, mut missing) = (vec![], vec![]);
            for n in names {
                match there(lake, &n).await? {
                    Some((name, s)) => {
                        ensure!(s.owned.is_none(), crate::codes::coded("2BP01", format!("sequence {name} numbers {}: it goes with its table (DROP TABLE … PURGE)", s.owned.unwrap_or_default())));
                        if let Some((t, c)) = used_by(lake, &name).await? {
                            bail!(crate::codes::coded("2BP01", format!("cannot drop sequence {name}: {t}.{c} takes its DEFAULT from it")));
                        }
                        dropped.push(name);
                    }
                    None if if_exists => missing.push(n),
                    None => bail!("relation \"{n}\" does not exist"),
                }
            }
            // (each looked at before the first goes, as Postgres drops all of a list or none)
            for name in &dropped {
                submit(lake, Op::Drop { name: name.clone() }).await?;
            }
            let mut out = j!({"sequence": dropped.join(", "), "dropped": !dropped.is_empty()});
            if !missing.is_empty() {
                out["notice"] = crate::ddl::skipping("sequence", &missing).into();
            }
            Ok(out)
        }
        Change::Own { name, by, if_exists } => {
            let Some((name, s)) = there(lake, &name).await? else {
                ensure!(if_exists, "relation \"{name}\" does not exist");
                return Ok(skipping(&name));
            };
            if s.owned.is_some() {
                return Err(crate::codes::coded("0A000", format!("cannot change ownership of identity sequence: {name} numbers {}", s.owned.unwrap_or_default())));
            }
            let Some((table, column)) = by else { return Ok(j!({"sequence": name})) }; // (no column's already)
            let m = match crate::ddl::local(lake, &table) {
                Some(t) => read_as(lake, &t).await?,
                None => None,
            };
            let Some(m) = m else { return Err(crate::codes::coded("42P01", format!("relation \"{table}\" does not exist"))) };
            if m.stored(&column).is_none() {
                return Err(crate::codes::coded("42703", format!("column \"{column}\" of relation \"{table}\" does not exist")));
            }
            // (all it changes in Postgres is what a DROP TABLE drops. A sequence that goes with its table is an identity's here,
            // told by the table that counts in it (`gone_with`), so this one stays, and says so)
            Ok(j!({"sequence": name, "notice": format!("sequence {name} is kept when {table} is dropped: DROP SEQUENCE {name} drops it")}))
        }
    }
}

/// A table, view or index of that name?
async fn relation(lake: &Lake, name: &str) -> Result<bool> {
    Ok(lake.cat.get::<Value>(&table_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::ddl::query_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::index::key(name)).await?.is_some())
}

/// A sequence a statement names, and the lake it is in: the one whose leader hands its values out (`submit`), whose block
/// they come from (`Blocks`) and whose tables' grants let it move (`may_move`). Every value taken goes by this, so another
/// database's table never takes a number of this one's sequence of the same name.
struct Meant {
    /// The other database it is in: the name that one is attached under here, and its lake. None: the statement's own.
    other: Option<(String, Arc<Lake>)>,
    /// Its name there, as that lake's catalog has it.
    name: String,
    s: Sequence,
}

impl Meant {
    /// Is it the session's own (`temp::sequence`)? No other session counts by it, so no leader is asked.
    fn temporary(&self) -> bool { self.other.is_none() && crate::text::split(&self.name).0 == crate::text::TEMP }

    /// The lake it is in, for a statement of `lake`.
    fn home<'a>(&'a self, lake: &'a Lake) -> &'a Lake { self.other.as_ref().map_or(lake, |(_, o)| &**o) }

    /// The name its database is attached under. None: it is this lake's.
    fn db(&self) -> Option<&str> { self.other.as_ref().map(|(db, _)| db.as_str()) }

    /// Its name in the statement's lake: another database's in full (`in_full`).
    fn said(&self) -> String { self.db().map_or_else(|| self.name.clone(), |db| in_full(db, &self.name)) }

    /// Ask the leader of the lake it is in to move it, for a statement of `lake`: another database's however its leader is
    /// reached, as the rows its number goes into are sent (`write::sequence_there`).
    async fn submit(&self, lake: &Lake, op: Op) -> Result<Ack> {
        match &self.other {
            Some((_, home)) if home.to.get().is_none() => Box::pin(crate::write::sequence_there(home, op)).await, // (on the heap: a number of this lake's holds none of it)
            _ => submit(self.home(lake), op).await,
        }
    }

    /// `f` on the count of it that this session alone goes by: its own sequence's, or the one its transaction keeps of the lake's, having
    /// started it again (`txn::own_counter`). None: it counts for all.
    fn own<R>(&self, lake: &Lake, f: impl FnOnce(&mut Sequence) -> R) -> Result<Option<R>> {
        match self.other {
            None if self.temporary() => Ok(crate::temp::counting(&self.name, f)),
            None => crate::txn::own_counter(lake, &self.name, f),
            Some(_) => Ok(None),
        }
    }

    /// What a session keeps of it: the `value` its `nextval` gave, or its `setval` set (`set`).
    fn moved(self, value: i64, set: bool) -> Moved { Moved { db: self.other.map(|(db, _)| db), sequence: self.name, id: self.s.object_id, value, set } }
}

/// The name here of the sequence `name` of the database attached here as `db`: with its schema, `public` too. A schema of this
/// lake may have that database's name, and `b.s` is then the schema's (`ddl::resolve`): a number of this lake's again.
fn in_full(db: &str, name: &str) -> String {
    let (schema, own) = crate::text::split(name);
    format!("{db}.{schema}.{own}")
}

/// The sequence a statement means by `name`: this lake's, or another database's by the name that one is attached under
/// (`b.s`), or the session's own `pg_temp.s`, as a statement's `s` is written where the session has one (`temp::placed`): a name alone
/// is the lake's, as the DEFAULT of a table of the lake says it. Refused as `of_lake` refuses it.
async fn meant(lake: &Lake, name: &str) -> Result<Meant> {
    if let Some(s) = crate::temp::sequence(name) {
        return Ok(Meant { other: None, name: name.to_string(), s });
    }
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    let other = other.map(|o| (name.split('.').next().unwrap_or_default().to_string(), o)); // (as `resolve` reads it: the first part names the lake)
    let (name, s) = of_lake(other.as_ref().map_or(lake, |(_, o)| &**o), local, name).await?;
    Ok(Meant { other, name, s })
}

/// `meant`, for what is this lake's alone: a DDL of the sequence, or a DEFAULT kept with a table here, which every node and
/// the leader work out by this lake's sequences.
async fn ours(lake: &Lake, name: &str) -> Result<(String, Sequence)> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    if other.is_some() {
        return Err(crate::codes::coded("0A000", format!("{name} is an attached lake's sequence: use it from a node of that lake")));
    }
    of_lake(lake, local, name).await
}

/// `lake`'s sequence `name`, which the statement calls `said`: refused (42P01) where there is none, or its table took it along
/// (`gone_with`), as Postgres's DROP TABLE does; one kept for UNDROP names that. Where the table was made again and counts in
/// another, that one, as Postgres gives it the name: a transaction's before its COMMIT (`again`), and a table an older build
/// left so.
async fn of_lake(lake: &Lake, name: String, said: &str) -> Result<(String, Sequence)> {
    // (Postgres's own words for a missing relation: through `currval`'s UDF the typed code is lost, and `codes::by_words`
    // reads "relation … does not exist" as 42P01 everywhere)
    let Some(s) = lake.cat.get::<Sequence>(&key(&name)).await? else {
        return Err(crate::codes::coded("42P01", format!("relation \"{said}\" does not exist (CREATE SEQUENCE {said})")));
    };
    let Some((with, its)) = gone_with(lake, &name, &s).await? else { return Ok((name, s)) };
    if let Some(its) = its {
        if let Some(s) = lake.cat.get::<Sequence>(&key(&its)).await? {
            return Ok((its, s));
        }
    }
    Err(crate::codes::coded("42P01", format!("relation \"{said}\" does not exist: it went with {with}")))
}

/// `ours`, for a statement that changes sequences (IF EXISTS): None where there is none.
async fn there(lake: &Lake, name: &str) -> Result<Option<(String, Sequence)>> {
    match ours(lake, name).await {
        Err(e) if crate::codes::of(&e) == "42P01" => Ok(None),
        r => r.map(Some),
    }
}

/// What the sequence `name` went with (its table or its column, in words), once no table counts in it: not the one it was made with
/// (dropped, or without the column, or made again since, counting in another: that one's name), nor one renamed, cloned or with a
/// DEFAULT that names it. None: it is there still, or is no table's. The tables are the ones the statement reads, its
/// transaction's own first (`txn::own_in`).
async fn gone_with(lake: &Lake, name: &str, s: &Sequence) -> Result<Option<(String, Option<String>)>> {
    let Some((table, column)) = s.owned.as_deref().and_then(|o| o.rsplit_once('.')) else { return Ok(None) };
    let live = read_as(lake, table).await?;
    if live.as_ref().is_some_and(|m| columns(m).any(|c| c.identity.as_ref().is_some_and(|i| i.sequence == name))) {
        return Ok(None);
    }
    for t in takers(lake, name).await?.into_iter().chain(crate::txn::own_tables_in(lake).0) {
        if read_as(lake, &t).await?.is_some_and(|m| takes_from(&m).iter().any(|n| n == name)) {
            return Ok(None);
        }
    }
    let its = live.as_ref().and_then(|m| columns(m).find(|c| c.stored_name() == column)?.identity.as_ref().map(|i| i.sequence.clone()));
    let with = match live {
        Some(_) => format!("column {column} of table {table}"),
        None => format!("table {table}; UNDROP TABLE {table} brings both back"),
    };
    Ok(Some((with, its)))
}

/// A table's columns but the dropped ones, which the entry keeps (`TableMeta::drop_column`) with the sequence each counted in.
fn columns(m: &TableMeta) -> impl Iterator<Item = &crate::store::Col> { m.list().columns.iter().filter(|c| !c.dropped) }

/// The table `name` as the statement reads it: its transaction's own, else the lake's.
async fn read_as(lake: &Lake, name: &str) -> Result<Option<Arc<TableMeta>>> {
    match crate::txn::own_in(lake, name) {
        Some(own) => Ok(own),
        None => lake.cat.meta(&table_key(name)).await,
    }
}

/// The name `name` freed where only a dropped table's sequence has it (leader): in Postgres that one went with its table, so a
/// table made again under the name counts in `{table}_{column}_seq` again, from its start. Kept for UNDROP, it takes the first
/// free `…_seq1`, `…_seq2`, and the dropped tables that count in it say so, in one commit. Where the table was made again and
/// counts in another, the name is that one's (`meant`), so it is taken: nothing moves. One read where nothing has the name.
pub(crate) async fn make_way(lake: &Lake, name: &str) -> Result<()> {
    let Some(s) = lake.cat.get::<Sequence>(&key(name)).await? else { return Ok(()) };
    let Some((_, its)) = gone_with(lake, name, &s).await? else { return Ok(()) };
    if let Some(its) = its {
        if lake.cat.get::<Sequence>(&key(&its)).await?.is_some() {
            return Ok(());
        }
    }
    let to = free(lake, name, 1).await?;
    let mut puts = vec![];
    renumbered(lake, name, &to, &mut puts, &[]).await?;
    commit(lake, puts, &[], &[(name.to_string(), to)]).await
}

/// The dropped tables kept for UNDROP that count in the sequence `a` count in `b`, and those in `b` in `a`, once `puts` is
/// committed: by the records in it, and by ones added to it for the rest (but those `gone` deletes).
async fn renumbered(lake: &Lake, a: &str, b: &str, puts: &mut Vec<(String, Vec<u8>)>, gone: &[String]) -> Result<()> {
    let dropped = Of::<crate::ddl::Dropped>::new("dt/");
    for (_, raw) in puts.iter_mut().filter(|(k, _)| dropped.name_of(k).is_some()) {
        let mut d: crate::ddl::Dropped = serde_json::from_slice(raw)?;
        if d.meta.renumber(a, b) {
            *raw = json(&d);
        }
    }
    for (at, mut d) in dropped.all(&lake.cat).await? {
        let k = dropped.key(&at);
        if !gone.contains(&k) && !puts.iter().any(|(p, _)| *p == k) && d.meta.renumber(a, b) {
            puts.push((k, json(&d)));
        }
    }
    Ok(())
}

/// The tables `made` again by a commit (a transaction's, or a replace's) that drops the tables which had their names: each was
/// made aside while the old one lived, so its identity took the next free `…_seq1`. In Postgres the old sequence is gone by
/// then, so in this commit the two exchange names: `puts` is changed to say so (the new table's entry, the old one's record),
/// and the pairs are answered (`Flush::swaps`, `commit`). Not where another table still counts in one of the two (the old
/// one, renamed; a clone): it keeps its own, as in Postgres.
pub async fn again(lake: &Lake, made: &[&str], puts: &mut Vec<(String, Vec<u8>)>, gone: &[String]) -> Result<Vec<(String, String)>> {
    let mut swaps = vec![];
    for table in made {
        let Some(at) = puts.iter().position(|(k, _)| *k == table_key(table)) else { continue };
        let mut m: TableMeta = serde_json::from_slice(&puts[at].1)?;
        let identities: Vec<(String, String)> = columns(&m).filter_map(|c| Some((crate::rules::create::identity_sequence(table, c.stored_name()), c.identity.as_ref()?.sequence.clone()))).collect();
        for (own, its) in identities {
            let next = its.strip_prefix(own.as_str()).is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
            if !next || !lake.cat.get::<Sequence>(&key(&own)).await?.is_some_and(|s| s.owned.is_some()) || still_counted(lake, [&own, &its], at, puts, gone).await? {
                continue;
            }
            m.renumber(&its, &own);
            puts[at].1 = json(&m);
            renumbered(lake, &own, &its, puts, gone).await?;
            swaps.push((own, its));
        }
    }
    Ok(swaps)
}

/// Does a table count in one of the two `sequences` after a commit of `puts` and `gone`, but the one whose entry is `puts[but]`?
async fn still_counted(lake: &Lake, sequences: [&str; 2], but: usize, puts: &[(String, Vec<u8>)], gone: &[String]) -> Result<bool> {
    for s in sequences {
        for t in takers(lake, s).await? {
            let k = table_key(&t);
            if !gone.contains(&k) && !puts.iter().any(|(p, _)| *p == k) {
                return Ok(true);
            }
        }
    }
    for (_, raw) in puts.iter().enumerate().filter(|(i, (k, _))| *i != but && crate::store::TABLES.name_of(k).is_some()).map(|(_, p)| p) {
        if takes_from(&serde_json::from_slice(raw)?).iter().any(|s| sequences.contains(&s.as_str())) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Leader: commit `puts` and `gone`, the pairs of `swaps` exchanging their sequences' names in the same commit (`again`).
pub async fn commit(lake: &Lake, puts: Vec<(String, Vec<u8>)>, gone: &[String], swaps: &[(String, String)]) -> Result<()> {
    if swaps.is_empty() {
        return lake.cat.commit(puts, gone).await;
    }
    let Some(To::Local(seq)) = lake.to.get() else { bail!("a sequence takes another name on the lake's leader, and this node isn't it") };
    match seq.submit(Flush { puts, deletes: gone.to_vec(), swaps: swaps.to_vec(), ..Default::default() }).await? {
        Outcome::Acks(acks) => followed(lake, swaps, &acks).await,
        Outcome::Refused(why) => bail!("{why}"),
        Outcome::Retry(_) => bail!("a commit without rows was asked for again"), // (only a flush with rows is)
    }
    Ok(())
}

/// This node's blocks of the sequences that exchanged their names (`swaps`, the last of `acks` theirs: `Held::swap`) go on
/// under the new ones, so the values it took are given out still. Another node's go, as after any change: a gap.
pub async fn followed(lake: &Lake, swaps: &[(String, String)], acks: &[Ack]) {
    let Ok(blocks) = lake.state::<Blocks>() else { return };
    let mut blocks = blocks.0.lock().await;
    for ((a, b), ack) in swaps.iter().rev().zip(acks.iter().rev()) {
        // (one taken since the commit is of the sequence that has the name now, and one from before the sequence last changed is of none)
        let mut old = |name: &str, was: u64| match blocks.get(name).is_some_and(|x| x.version < ack.seg) {
            true => blocks.remove(name).filter(|x| x.version >= was),
            false => None,
        };
        let (of_a, of_b) = (old(a, ack.block), old(b, ack.row));
        for (name, block) in [(b, of_a), (a, of_b)] {
            if let Some(block) = block {
                blocks.entry(name.clone()).or_insert(Block { version: ack.seg, ..block });
            }
        }
    }
}

/// The first of `base`, `{base}1`, `{base}2`…, from the `from`th on, that no relation or sequence has.
async fn free(lake: &Lake, base: &str, from: usize) -> Result<String> {
    for i in from.. {
        let name = if i == 0 { base.to_string() } else { format!("{base}{i}") };
        if !relation(lake, &name).await? && lake.cat.get::<Sequence>(&key(&name)).await?.is_none() {
            return Ok(name);
        }
    }
    unreachable!("a free name")
}

/// An identity column's sequence, made with its table, or as its column becomes one (leader): `{table}_{column}_seq`, or the
/// first `…_seq1`, `…_seq2` no relation or live table's sequence has; or the one the statement names (`named`), which none may
/// have. Its name, for the column's default.
pub async fn owned(lake: &Lake, table: &str, column: &str, named: Option<&str>, declared: Vec<Opt>) -> Result<String> {
    let base = match named {
        Some(named) => crate::ddl::new_name(lake, named).await?,
        None => crate::rules::create::identity_sequence(table, column),
    };
    make_way(lake, &base).await?;
    let name = free(lake, &base, 0).await?;
    if named.is_some() && name != base {
        return Err(crate::codes::coded("42P07", format!("relation \"{base}\" already exists")));
    }
    submit(lake, Op::Make { name: name.clone(), declared, owned: Some(format!("{table}.{column}")) }).await?;
    Ok(name)
}

/// The sequences a table's identity columns own, dropped with it, or with the column of it that was dropped (leader, once the
/// commit that drops it is in): `meta` is its entry then. One a table still numbers by (a clone shares its source's; a DEFAULT
/// names one), live or kept to be undropped, stays. `swaps`: the sequences that exchanged their names in the commit that dropped
/// it (`again`).
pub async fn drop_owned(lake: &Lake, meta: &TableMeta, swaps: &[(String, String)]) -> Result<()> {
    let now = |n: &str| swaps.iter().find_map(|(a, b)| if n == a { Some(b) } else { (n == b).then_some(a) }).cloned().unwrap_or_else(|| n.to_string());
    let owned: Vec<String> = meta.list().columns.iter().filter_map(|c| Some(now(&c.identity.as_ref()?.sequence))).collect();
    if owned.is_empty() {
        return Ok(());
    }
    let mut used: std::collections::HashSet<String> = Default::default();
    for (_, t) in crate::store::TABLES.all(&lake.cat).await? {
        used.extend(takes_from(&t));
    }
    for (_, d) in crate::ddl::dropped(lake).await? {
        used.extend(takes_from(&d.meta));
    }
    for name in owned {
        if !used.contains(&name) && lake.cat.get::<Sequence>(&key(&name)).await?.is_some_and(|s| s.owned.is_some()) {
            submit(lake, Op::Drop { name }).await?;
        }
    }
    Ok(())
}

/// `column` of table `name` (its entry `m`, as the statement reads it) may be dropped: where it is an identity, its sequence goes
/// with it, so no other column's DEFAULT may take from that one, as in Postgres (2BP01). Asked as the DROP COLUMN is said; one
/// given meanwhile keeps the sequence (`drop_owned`).
pub async fn droppable(lake: &Lake, name: &str, m: &TableMeta, column: &str) -> Result<()> {
    let Some(sequence) = m.stored(column).and_then(|c| m.col(c)?.identity.as_ref()).map(|i| &i.sequence) else { return Ok(()) };
    match used_by(lake, sequence).await? {
        Some((table, c)) => Err(crate::codes::coded("2BP01", format!("cannot drop column {column} of table {name} because other objects depend on it: the DEFAULT of {table}.{c} takes from its sequence {sequence} (ALTER TABLE {table} ALTER COLUMN {c} DROP DEFAULT first)"))),
        None => Ok(()),
    }
}

/// Does `sql` call `nextval` or `setval`? (A materialized view can't: its fill and every write
/// would number its rows again.)
pub fn calls(sql: &str) -> bool {
    static WORDS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\b(nextval|setval)\s*\(").expect("a regex"));
    WORDS.is_match(sql)
}

static NAMED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bnextval\s*\(\s*'((?:[^']|'')*)'\s*(?:::\s*regclass\s*)?\)").expect("a regex"));

/// `nextval('s')` in a default, or Postgres's `nextval('s'::regclass)`: the names it takes values from.
pub(crate) fn named(expr: &str) -> Vec<String> { NAMED.captures_iter(expr).map(|c| named_in(&c[1])).collect() }

/// The sequence a string in SQL's text names (its quotes doubled).
fn named_in(quoted: &str) -> String { catalogued(&quoted.replace("''", "'")) }

/// The sequence a string names, as the catalog has it: `public` said or not, as a dump says it.
fn catalogued(name: &str) -> String {
    let name = object_of(name);
    let (schema, own) = crate::text::split(&name);
    crate::text::join(schema, own)
}

/// A default that takes a sequence's value as Postgres shows one, `nextval('s'::regclass)`, the sequence with its schema unless its
/// name alone (`bare`, of a schema and a name) reads as it. None: it takes none.
pub(crate) fn shown(expr: &str, bare: impl Fn(&str, &str) -> bool) -> Option<String> {
    let said = NAMED.replace_all(expr, |c: &regex::Captures| {
        let name = named_in(&c[1]);
        let (schema, short) = crate::text::split(&name);
        let own = crate::objects::ident(short);
        let own = if bare(schema, short) { own } else { format!("{}.{own}", crate::objects::ident(schema)) };
        format!("nextval('{}'::regclass)", own.replace('\'', "''"))
    });
    matches!(said, std::borrow::Cow::Owned(_)).then(|| said.into_owned())
}

/// Does table `m` take a number for a column a row leaves out: a DEFAULT, or an identity's, that calls a sequence?
pub(crate) fn numbers(m: &TableMeta) -> bool { columns(m).any(|c| c.default.as_deref().is_some_and(calls)) }

/// Which call of a sequence `e` is (`nextval`, `setval`, `currval`), if it is one, and its argument that names the sequence.
fn sequence_in(e: &mut ast::Expr) -> Option<(&'static str, &mut ast::Expr)> {
    let ast::Expr::Function(f) = e else { return None };
    let name = &f.name.0.last()?.as_ident()?.value;
    let call = ["nextval", "setval", "currval"].into_iter().find(|n| name.eq_ignore_ascii_case(n))?;
    let ast::FunctionArguments::List(l) = &mut f.args else { return None };
    match l.args.first_mut()? {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some((call, e)),
        _ => None,
    }
}

/// The text `arg` names a sequence by, where it is written out (`'s'`, `'s'::regclass`). None: it is worked out as the call runs
/// (`lower('S')`).
pub(crate) fn text_in(arg: &ast::Expr) -> Option<String> {
    match arg {
        ast::Expr::Nested(e) => text_in(e),
        ast::Expr::Cast { expr, data_type, .. } if ["regclass", "text"].iter().any(|t| data_type.to_string().eq_ignore_ascii_case(t)) => text_in(expr),
        ast::Expr::Value(v) => v.value.clone().into_string(),
        _ => None,
    }
}

/// The sequence `arg` names where it is written out (`text_in`), as the catalog has it.
fn written_out(arg: &ast::Expr) -> Option<String> { text_in(arg).map(|s| catalogued(&s)) }

/// The sequence `name`, as the catalog has it, as a call's argument.
pub(crate) fn argument(name: &str) -> ast::Expr { ast::Expr::value(ast::Value::SingleQuotedString(crate::text::name_text(name))) }

/// `text`, which names something as a statement runs, behind `schema`.
fn behind(schema: &str, text: &ast::Expr) -> ast::Expr {
    let at = ast::Expr::value(ast::Value::SingleQuotedString(format!("{schema}.")));
    ast::Expr::BinaryOp { left: Box::new(at), op: ast::BinaryOperator::StringConcat, right: Box::new(ast::Expr::Nested(Box::new(text.clone()))) }
}

/// `arg`, a sequence's name that is worked out as its call runs, as a session with sequences of its own asks for it: one of them
/// first (`asked`). None: it says so already.
pub(crate) fn own_first(arg: &ast::Expr) -> Option<ast::Expr> {
    let first = behind(crate::text::TEMP_FIRST, arg);
    let said = matches!((arg, &first), (ast::Expr::BinaryOp { left, .. }, ast::Expr::BinaryOp { left: first, .. }) if left == first);
    (!said).then_some(first)
}

/// The sequence a call's text names: the session's own of that name, where it is to be looked for (`own_first`) and has no schema.
fn asked(text: &str) -> String {
    let Some(name) = text.strip_prefix(crate::text::TEMP_FIRST).and_then(|n| n.strip_prefix('.')) else { return object_of(text) };
    let (name, own) = (object_of(name), crate::text::join(crate::text::TEMP, &object_of(name)));
    if !name.contains('.') && crate::temp::sequence(&own).is_some() { own } else { name }
}

/// `expr`, a DEFAULT of a table of the database attached here as `db`, as a statement of this lake says it: each sequence it
/// takes from by the name it has here (`nextval('b.public.t_id_seq')`, `in_full`), so `next` asks that database for its number.
pub(crate) fn in_database(db: &str, expr: &str) -> Result<String> {
    let mut e = crate::expander::parse_expr(expr)?;
    let _ = crate::walk::visit_expressions_mut(&mut e, |e| {
        if let Some((_, arg)) = sequence_in(e) {
            *arg = match written_out(arg) {
                Some(name) => argument(&in_full(db, &name)),
                None => behind(&crate::text::name_text(db), arg),
            };
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(crate::text::print(&e))
}

/// `m`, the entry of a table of the database attached here as `db`, as a statement of this lake fills its rows: its DEFAULTs
/// and identities take from that database's sequences, by their names here (`in_database`). What names them so is this alone:
/// whatever makes that table's rows here reads its DEFAULTs off this entry (`write::whole_rows`, `write::prepare`), or, where
/// the write rules work them out, through `defaults::Node::of_database`. The entry as it is where it takes no number.
pub(crate) fn attached<'a>(db: &str, m: &'a TableMeta) -> Result<std::borrow::Cow<'a, TableMeta>> {
    if !numbers(m) {
        return Ok(std::borrow::Cow::Borrowed(m));
    }
    let mut named = m.clone();
    for c in columns(m) {
        match (&c.identity, &c.default) {
            (Some(i), _) => named.set_identity(c.stored_name(), Identity { sequence: in_full(db, &i.sequence), ..i.clone() }),
            (None, Some(e)) if calls(e) => named.set_default(c.stored_name(), Some(in_database(db, e)?)),
            _ => {}
        }
    }
    Ok(std::borrow::Cow::Owned(named))
}

/// `stmts`, the change `sql` for the leader of `target`, the database attached here as `db`, with each sequence it names as that
/// leader knows it (`as_there`), once `scope` may move each one it moves: that leader carries the change out as its node, which
/// may move any, so whose grants let it is asked here or nowhere.
pub(crate) async fn for_its_leader(lake: &Lake, target: &Lake, db: &str, sql: &str, stmts: &mut Vec<ast::Statement>, scope: &crate::rights::Scope) -> Result<()> {
    if !calls(sql) && !asks(sql) {
        return Ok(());
    }
    let shared = crate::ddl::has_schema(lake, db).await?;
    for (name, set) in as_there(db, shared, stmts)? {
        let said = in_full(db, &name);
        let (name, s) = of_lake(target, name, &said).await?;
        may_move(lake, &Meant { other: Some((db.to_string(), target.arc())), name, s }, set, scope).await?;
    }
    Ok(())
}

/// Refuses a change sent to `lake`'s leader where a sequence it moves is outside `fence` (ADR-163), or named as it runs (0A000).
/// (What it moves by a view or a DEFAULT, the leader holds to the fence sent with it: `change::Asked`.)
pub(crate) async fn fenced(lake: &Lake, sql: &str, fence: &crate::protect::Fence) -> Result<()> {
    if !calls(sql) {
        return Ok(());
    }
    let mut names = vec![];
    let _ = crate::walk::visit_expressions_mut(&mut crate::parsed::once(sql)?, |e| {
        if let Some((call, arg)) = sequence_in(e).filter(|(call, _)| *call != "currval") {
            names.push((call, written_out(arg), crate::text::print(&*arg)));
        }
        ControlFlow::<()>::Continue(())
    });
    for (call, name, said) in names {
        match name {
            Some(n) if crate::protect::inside(lake, &n, fence).await => {}
            Some(n) => return Err(fence.refused(&format!("sequence {n}"))),
            None => return Err(crate::codes::coded("0A000", format!("{call}({said}) in a change of project {}: name the sequence itself, since the project may move only those of its [project] schemas", fence.project))),
        }
    }
    Ok(())
}

/// Each sequence `stmts` name as the database attached here as `db` knows it: `nextval('b.s')` is its own `s`. One of this lake's
/// is refused by name (0A000), where that database's leader would move its own of the name, or say there is none; and so is one
/// whose name is worked out as it runs, which could be either's. `shared`: a schema here has the name `db` too, so `b.s` is that
/// schema's (`in_full`). The sequences the statements move, by their names there, and whether by `setval`.
fn as_there(db: &str, shared: bool, stmts: &mut Vec<ast::Statement>) -> Result<Vec<(String, bool)>> {
    let there = |said: String| {
        let name = said.strip_prefix(db)?.strip_prefix('.')?;
        let (schema, own) = crate::text::split(name);
        (name.contains('.') || !shared).then(|| crate::text::join(schema, own))
    };
    let mut moves = vec![];
    let said = crate::walk::visit_expressions_mut(stmts, |e| {
        let Some((call, arg)) = sequence_in(e) else { return ControlFlow::Continue(()) };
        match written_out(arg).and_then(there) {
            Some(name) => {
                *arg = argument(&name);
                let moved = (name, call == "setval");
                if call != "currval" && !moves.contains(&moved) {
                    moves.push(moved);
                }
                ControlFlow::Continue(())
            }
            None => ControlFlow::Break(crate::text::print(&*e)),
        }
    });
    match said {
        ControlFlow::Continue(()) => Ok(moves),
        ControlFlow::Break(call) => Err(crate::codes::coded("0A000", format!("{call} in a change of a table of {db}, which {db}'s leader carries out: it moves the sequences of {db} alone. SELECT {call} before it and write that number, or take one of {db}'s, by its name here ('{db}.public.…')"))),
    }
}

/// `INSERT … VALUES` whose defaults take sequences' values: `defaults` are the defaults its rows
/// take, in order. DataFusion plans a `VALUES` with a call in it as one-row projections run at
/// once, so the values are taken here, in the rows' order, and written in as numbers (`put`).
pub async fn taken(lake: &Lake, defaults: &[String], scope: &crate::rights::Scope) -> Result<HashMap<String, std::collections::VecDeque<i64>>> {
    let mut wanted: Vec<(String, usize)> = vec![];
    for name in defaults.iter().flat_map(|d| named(d)) {
        match wanted.iter_mut().find(|(n, _)| *n == name) {
            Some((_, k)) => *k += 1,
            None => wanted.push((name, 1)),
        }
    }
    let mut out = HashMap::new();
    for (name, n) in wanted {
        out.insert(name.clone(), next(lake, &name, n, scope).await?.into());
    }
    Ok(out)
}

/// A default with each `nextval('s')` replaced by the next value taken for it.
pub fn put(expr: &str, taken: &mut HashMap<String, std::collections::VecDeque<i64>>) -> String {
    NAMED.replace_all(expr, |c: &regex::Captures| match taken.get_mut(&named_in(&c[1])).and_then(|q| q.pop_front()) {
        Some(v) => v.to_string(),
        None => c[0].to_string(),
    }).into_owned()
}

/// The sequences a default names are there: a table isn't made over a missing one, nor one of the lake's (not `temporary`) over a
/// session's own.
pub async fn named_exist(lake: &Lake, expr: &str, temporary: bool) -> Result<()> {
    ensure!(!regex::Regex::new(r"(?i)\bsetval\s*\(").expect("a regex").is_match(expr), crate::codes::coded("0A000", format!("DEFAULT {expr}: a default may take a sequence's next value, not set it")));
    for name in named(expr) {
        if crate::temp::sequence(&name).is_some() {
            ensure!(temporary, crate::codes::coded("42P16", format!("DEFAULT {expr}: {name} ends with this session: CREATE TEMP TABLE, or a sequence of the lake's (CREATE SEQUENCE)")));
            continue;
        }
        ours(lake, &name).await?;
    }
    Ok(())
}

/// A table and its column whose default takes values from the sequence, as the statement reads them (`read_as`), if one does.
async fn used_by(lake: &Lake, name: &str) -> Result<Option<(String, String)>> {
    let mut tables = takers(lake, name).await?;
    tables.extend(crate::txn::own_tables_in(lake).0);
    for table in tables {
        let Some(m) = read_as(lake, &table).await? else { continue };
        let takes = columns(&m).find(|c| c.identity.is_none() && c.default.as_ref().is_some_and(|e| named(e).iter().any(|n| n == name)));
        if let Some(c) = takes {
            let column = c.name.clone();
            return Ok(Some((table, column)));
        }
    }
    Ok(None)
}

// ---------------------------------------------------------------- the sequencer's side

/// Ask the sequencer (this lake's leader's): its ack.
async fn submit(lake: &Lake, op: Op) -> Result<Ack> {
    let to = match lake.to.get() {
        Some(to) => to.clone(),
        None => {
            // (`pondra sql` without a node: the leader that is there, if any)
            let t = crate::terms::latest(&lake.store).await?.filter(|t| !t.addr.is_empty()).context("a sequence's values come from the lake's leader, and none is running: start a node (pondra serve)")?;
            crate::log::To::leader(lake, t.addr)
        }
    };
    to.sequence(op).await
}

// ---------------------------------------------------------------- each node's blocks

/// A block of values this node hands out: `left` more from `next` on, `step` apart.
#[derive(Default)]
pub struct Block {
    version: u64,
    next: i64,
    left: u64,
    step: i64,
    size: u64,
    at: Option<Instant>,
}

/// The sequences' blocks this node hands out on a lake (`next`), by sequence: a lake's state.
#[derive(Default)]
pub struct Blocks(tokio::sync::Mutex<HashMap<String, Block>>);

impl crate::lake_state::LakeState for Blocks {
    const NAME: &'static str = "sequence_blocks";
    const ABOUT: &'static str = "the sequences' values this node hands out, a block of each reserved from the leader";

    fn make() -> Self { Blocks::default() }
}

const FIRST: u64 = 32; // a node's first block (CACHE asks for more)
const MOST: u64 = 1 << 20;

/// `n` values of the sequence `name` for this node's rows, in order: another database's (`b.s`) from that database's leader, and
/// one the session's transaction started again from its own count (`restarted`).
pub async fn next(lake: &Lake, name: &str, n: usize, scope: &crate::rights::Scope) -> Result<Vec<i64>> {
    let at = meant(lake, name).await?;
    may_move(lake, &at, false, scope).await?;
    let out = match at.own(lake, |s| counted(s, &at.name, n))? {
        Some(own) => own?,
        None => reserved(lake, &at, n).await?,
    };
    if let (Some(session), Some(last)) = (crate::temp::here(), out.last()) {
        at.moved(*last, false).kept(&session);
    }
    Ok(out)
}

/// `n` values of `at` in order, out of this node's block of it, refilled at its leader as it runs out.
async fn reserved(lake: &Lake, at: &Meant, n: usize) -> Result<Vec<i64>> {
    let base = (shape(&at.s.declared)?.cache as u64).max(if lake.to.get().is_some() { FIRST } else { 1 }); // (a node keeps what it doesn't use for its next statement)
    let blocks = at.home(lake).state::<Blocks>()?;
    let mut blocks = blocks.0.lock().await; // (one refill at a time: the others wait for it)
    let b = blocks.entry(at.name.clone()).or_default();
    if b.version < at.s.version {
        *b = Block::default(); // (made again, changed or set since)
    }
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        if b.left == 0 {
            let size = match b.at.map(|t| t.elapsed()) {
                None => base,
                Some(t) if t < Duration::from_secs(1) => (b.size * 2).min(MOST),
                Some(t) if t > Duration::from_secs(60) => (b.size / 2).max(base),
                Some(_) => b.size,
            };
            let a = at.submit(lake, Op::Take { name: at.name.clone(), count: size.max((n - out.len()) as u64) }).await?;
            *b = Block { version: a.seg, next: a.block as i64, left: a.row, step: a.ms as i64, size, at: Some(Instant::now()) };
        }
        let k = ((n - out.len()) as u64).min(b.left);
        out.extend((0..k as i64).map(|i| b.next + i * b.step));
        b.left -= k;
        b.next = b.next.wrapping_add(k as i64 * b.step); // (past the block's end only when it's used up)
    }
    Ok(out)
}

/// `n` values of `s`, the sequence `name` as one transaction counts it, in order.
fn counted(s: &mut Sequence, name: &str, n: usize) -> Result<Vec<i64>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let (first, k, step) = crate::sequencer::take(s, name, (n - out.len()) as u64).map_err(anyhow::Error::msg)?;
        out.extend((0..k as i64).map(|i| first + i * step));
    }
    Ok(out)
}

/// The lake's sequence `name` at its first value again, for the transaction whose `TRUNCATE … RESTART IDENTITY` starts it so
/// (`txn::restart`): it numbers its rows by this copy, and nobody else's change until its COMMIT.
pub(crate) async fn restarted(lake: &Lake, name: &str) -> Result<Option<Sequence>> {
    let Some(mut s) = lake.cat.get::<Sequence>(&key(name)).await? else { return Ok(None) };
    (s.last, s.called) = (shape(&s.declared)?.start, false);
    Ok(Some(s))
}

/// Before a transaction's COMMIT: the lake's counters are past the numbers it took of its own copies `own` (`restarted`), by a
/// block taken and left, and no node's block from before stands (the ALTER that says nothing else). So neither another node, nor
/// the leader stopped once the commit is in and before `put_back`, leaves an id of its rows to come again: the ids go on after them.
pub(crate) async fn cleared(lake: &Lake, own: &std::collections::BTreeMap<String, Sequence>) -> Result<()> {
    for (name, s) in own.iter().filter(|(_, s)| s.called) {
        let Some(now) = lake.cat.get::<Sequence>(&key(name)).await? else { continue };
        let past = (s.last as i128 - now.last as i128) / shape(&s.declared)?.increment as i128 + i128::from(!now.called); // (as this node has it: it has only moved on since)
        if past > 0 {
            submit(lake, Op::Take { name: name.clone(), count: past as u64 }).await?;
        }
        submit(lake, Op::Alter { name: name.clone(), declared: vec![], restart: None }).await?;
    }
    Ok(())
}

/// After its COMMIT: the lake's counters are where the transaction left its own copies `own`. Not one whose name is no longer
/// the sequence it copied: it went with its table, or a table made again in the same commit has the name (`again`).
pub(crate) async fn put_back(lake: &Lake, own: std::collections::BTreeMap<String, Sequence>) -> Result<()> {
    for (name, s) in own {
        if lake.cat.get::<Sequence>(&key(&name)).await?.is_some_and(|now| now.object_id.0 == s.object_id.0) {
            submit(lake, Op::Set { name: name.clone(), value: s.last, called: s.called }).await?;
            lake.state::<Blocks>()?.0.lock().await.remove(&name);
        }
    }
    Ok(())
}

/// A sequence a session moved: the last value its `nextval` gave or its `setval` set as given, for `currval`, and the last one its
/// `nextval` moved (the last of `Session::moved`) for `lastval`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Moved {
    /// The database it is in, by the name it is attached under here. None: the session's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<String>,
    pub sequence: String,
    #[serde(default, skip_serializing_if = "ObjectId::is_empty")]
    pub id: ObjectId,
    pub value: i64,
    /// `setval`'s, with no `nextval` of the session's before it: `lastval()`, the last of `nextval`'s, doesn't answer it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub set: bool,
}

impl Moved {
    /// Is it the sequence with the lasting id `id`, named `name`, of the database `db` (one made as a copy of another keeps its
    /// ids, so an id tells two sequences apart within a database alone): the same id, whatever name each has it by, as another made under
    /// the name later isn't; or the same name where either has no id (one from a lake older than the ids has none before the
    /// first value taken from it gives it one).
    fn of(&self, db: Option<&str>, name: &str, id: &ObjectId) -> bool {
        self.db.as_deref() == db && match self.id.is_empty() || id.is_empty() {
            true => self.sequence == name,
            false => self.id.0 == id.0,
        }
    }

    /// `session` keeps it, as the last it moved, in place of what it kept of the same sequence; a `setval`'s value (`set`) in the
    /// place of the one kept, or before every one `nextval` moved: as in Postgres, it says what `lastval()` answers only where the
    /// session's last `nextval` was of the same sequence.
    pub fn kept(self, session: &crate::temp::Named) {
        let _ = session.at.with(&session.name, false, |x| {
            match (self.set, x.moved.iter_mut().find(|m| m.of(self.db.as_deref(), &self.sequence, &self.id))) {
                (true, Some(there)) => there.value = self.value,
                (true, None) => x.moved.insert(0, self),
                (false, _) => {
                    x.moved.retain(|m| !m.of(self.db.as_deref(), &self.sequence, &self.id));
                    x.moved.push(self);
                }
            }
            Ok(())
        });
    }
}

/// What a change another node sent says of the sequences it moved, in its answer (`telling`, `told`).
const MOVED: &str = "moved";

/// `change`, another node's run here at its leader: its answer with the sequences it moved, for the session that asked it there.
/// It runs in a session of its own (`temp::Named::sent`), which has the settings `set` of that one (`write::ChangeBody`) and
/// keeps them till it ends.
pub async fn telling(set: crate::temp::Settings, change: impl std::future::Future<Output = Result<Value>>) -> Result<Value> {
    let session = crate::temp::Named::sent(set);
    let mut out = crate::temp::SESSION.scope(Some(session.clone()), change).await?;
    let moved = session.at.peek(&session.name, |x| Some(x.moved.clone())).unwrap_or_default();
    if let (false, Some(o)) = (moved.is_empty(), out.as_object_mut()) {
        o.insert(MOVED.into(), j!(moved));
    }
    Ok(out)
}

/// The sequences a change moved at the leader (`telling`), taken out of its answer: this session's, as its own `nextval` moves
/// them. `db`: the leader is that database's, attached here under this name, so what it moved is `db`'s; one of a database
/// attached to that one has no name here, and is left out.
pub fn told(answer: &mut Value, db: Option<&str>) {
    let Some(moved) = answer.as_object_mut().and_then(|o| o.remove(MOVED)) else { return };
    let Some(session) = crate::temp::here() else { return };
    for m in serde_json::from_value::<Vec<Moved>>(moved).unwrap_or_default() {
        match db {
            None => m.kept(&session),
            Some(db) if m.db.is_none() => Moved { db: Some(db.to_string()), ..m }.kept(&session),
            Some(_) => {}
        }
    }
}

/// Does this text name `currval` or `lastval` (or hold a string that does)? The look every INSERT that takes numbers has, before any
/// at its tree.
pub(crate) fn asks(sql: &str) -> bool { crate::text::contains_any_ci(sql, &["currval", "lastval"]) }

/// A call of `currval(…)` or `lastval()`. (`currval()` and `lastval('s')` are neither's: the planner refuses them.)
fn asking(e: &ast::Expr) -> Option<&ast::Function> {
    let ast::Expr::Function(f) = e else { return None };
    let bare = matches!(&f.args, ast::FunctionArguments::List(l) if l.args.is_empty());
    let name = &f.name.0.last()?.as_ident()?.value;
    name.eq_ignore_ascii_case(if bare { "lastval" } else { "currval" }).then_some(f)
}

/// The calls of `currval` and `lastval()` in `of`, each once by its text, with the text of its argument (`lastval()`'s: `()`).
fn asked_in<V: ast::Visit>(of: &V) -> Vec<(String, String)> {
    let mut said: Vec<(String, String)> = vec![];
    let _ = crate::walk::visit_expressions(of, |e| {
        if let Some(f) = asking(e) {
            let call = crate::text::print(e);
            if !said.iter().any(|(c, _)| *c == call) {
                said.push((call, crate::text::print(&f.args)));
            }
        }
        ControlFlow::<()>::Continue(())
    });
    said
}

/// What a call asks of.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Asked {
    /// `lastval()`: whichever sequence moved last.
    Last,
    /// `currval`'s sequence, as the catalog has it, or by its name here in full (`in_full`), another database's.
    Of(String),
    /// `currval(NULL)`: NULL.
    Null,
}

/// What each call `of` has asks of, by its text: an argument is read as SQL reads it (`pg_get_serial_sequence('t', 'id')`).
pub(crate) async fn asked_of<V: ast::Visit>(lake: &Lake, of: &V, scope: &crate::rights::Scope) -> Result<HashMap<String, Asked>> {
    let (last, named): (Vec<_>, Vec<_>) = asked_in(of).into_iter().partition(|(_, name)| name == "()");
    let mut asks: HashMap<String, Asked> = last.into_iter().map(|(call, _)| (call, Asked::Last)).collect();
    if named.is_empty() {
        return Ok(asks);
    }
    let read = named.iter().enumerate().map(|(i, (_, name))| format!("CAST({name} AS TEXT) AS n{i}")).collect::<Vec<_>>().join(", ");
    let read = format!("SELECT {read}");
    let ctx = crate::query::session_for(lake, &read, "", None, scope).await?;
    let rows = ctx.sql(&crate::sys::planned(&read)?).await?.collect().await?;
    let row = rows.iter().find(|b| b.num_rows() > 0).context("a row of the sequences' names")?;
    for (i, (call, _)) in named.into_iter().enumerate() {
        let name = datafusion::arrow::compute::cast(row.column(i), &DataType::Utf8)?;
        let asked = match name.is_valid(0) {
            true => Asked::Of(meant(lake, &object_of(name.as_string::<i32>().value(0))).await?.said()),
            false => Asked::Null,
        };
        asks.insert(call, asked);
    }
    Ok(asks)
}

/// Where a call in an INSERT's rows of `VALUES` finds its number (`places`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Number {
    /// The session's, from before the statement.
    Before,
    /// The `n`th (from 0) the statement takes of a sequence for a DEFAULT, in the order `taken` has them.
    Taken(String, usize),
    /// One of a `nextval` or `setval` written in the rows, known as they run.
    Theirs,
}

/// A call in an INSERT's rows: its row, its place in the row as written, its text, and where its number is.
pub(crate) type Place = (usize, usize, String, Number);

/// Where each call in `v`, rows of `VALUES` for `m`, finds its number, as Postgres works them out: a lone row column by column in
/// the table's order, a DEFAULT's `nextval` in its column's turn, so `lastval()` before a serial key is the parent's and
/// after it the row's own; several rows one after another, each as written and then the columns it leaves out, so a row's
/// `lastval()` is the number of the row before it. `names`: the columns the rows give; `columns`: the order the rows are made whole in
/// (`rules::rows::whole_for`), which `taken` hands its numbers out by; `asked`: `asked_of` the rows.
pub(crate) fn places(m: &TableMeta, v: &ast::Values, names: &[String], columns: &[String], asked: &HashMap<String, Asked>) -> Vec<Place> {
    let order = crate::rules::rows::row_columns(m.sql_order(), names);
    let default = |c: &str| crate::rules::rows::default_sql(m, c);
    let given = |c: &str| names.iter().position(|n| n == c);
    // (a key GENERATED ALWAYS too: DEFAULT is all several rows may give it, and Postgres takes it for left out)
    let left_out = |c: &str| given(c).is_none() || m.stored(c).and_then(|s| m.col(s)?.identity.as_ref()).is_some_and(|i| i.always);
    let (mut handed, mut out): (HashMap<String, usize>, Vec<Place>) = Default::default();
    // (the session's last, each sequence the rows moved so far, and any other one)
    let (mut last, mut moved, mut other) = (Number::Before, HashMap::<String, Number>::new(), Number::Before);
    for (n, row) in v.rows.iter().enumerate() {
        let mut takes: HashMap<&str, Vec<(String, usize)>> = HashMap::new(); // (what each column's DEFAULT takes in this row)
        for c in columns.iter().filter(|c| given(c).is_none_or(|i| crate::rules::rows::holds_default(&row[i]))) {
            for s in default(c).iter().flat_map(|d| named(d)) {
                let nth = handed.entry(s.clone()).or_default();
                takes.entry(c.as_str()).or_default().push((s, *nth));
                *nth += 1;
            }
        }
        let turns: Vec<&String> = match v.rows.len() {
            1 => order.iter().collect(),
            _ => names.iter().filter(|c| !left_out(c)).chain(order.iter().filter(|c| left_out(c))).collect(),
        };
        for c in turns {
            if let Some(i) = given(c).filter(|i| !crate::rules::rows::holds_default(&row[*i])) {
                if calls(&crate::text::print(&row[i])) {
                    (last, other) = (Number::Theirs, Number::Theirs);
                    moved.clear();
                }
                for (call, _) in asked_in(&row[i]) {
                    let number = match asked.get(&call) {
                        Some(Asked::Last) => last.clone(),
                        Some(Asked::Of(s)) => moved.get(s).unwrap_or(&other).clone(),
                        Some(Asked::Null) | None => Number::Before,
                    };
                    out.push((n, i, call, number));
                }
            }
            for (s, nth) in takes.remove(c.as_str()).into_iter().flatten() {
                last = Number::Taken(s.clone(), nth);
                moved.insert(s.clone(), Number::Taken(s, nth));
            }
        }
    }
    out
}

/// The session's own numbers now, for the `calls` among `asked`: NULL for `currval(NULL)`; 55000 for one that has none.
pub(crate) async fn before(lake: &Lake, asked: &HashMap<String, Asked>, calls: &[&String]) -> Result<HashMap<String, Option<i64>>> {
    let mut numbers = HashMap::new();
    for call in calls.iter().copied() {
        let (Some(asks), false) = (asked.get(call), numbers.contains_key(call)) else { continue };
        let session = crate::temp::here().with_context(|| format!("{call} is a session's: a Postgres connection's, or a client's (x-pondra-session)"))?;
        let number = match asks {
            Asked::Null => None,
            Asked::Last => Some(current(lake, &session, None).await?),
            Asked::Of(s) => Some(current(lake, &session, Some(&crate::text::name_text(s))).await?),
        };
        numbers.insert(call.clone(), number);
    }
    Ok(numbers)
}

/// The calls answered from before the statement (`before`).
pub(crate) fn from_before(places: &[Place]) -> Vec<&String> { places.iter().filter(|p| p.3 == Number::Before).map(|p| &p.2).collect() }

/// The values of `v`'s rows that ask (`places`), each with its row and its place there and its numbers written in: the session's
/// (`before`), and those the statement took (`taken`). One without a number here keeps its call.
pub(crate) fn answered(v: &ast::Values, places: &[Place], before: &HashMap<String, Option<i64>>, taken: &HashMap<String, std::collections::VecDeque<i64>>) -> Vec<(usize, usize, ast::Expr)> {
    let mut each: std::collections::BTreeMap<(usize, usize), HashMap<String, Option<i64>>> = Default::default();
    for (row, i, call, number) in places {
        let number = match number {
            Number::Before => before.get(call).copied(),
            Number::Taken(s, nth) => taken.get(s).and_then(|q| q.get(*nth)).map(|v| Some(*v)),
            Number::Theirs => None,
        };
        if let Some(number) = number {
            each.entry((*row, *i)).or_default().insert(call.clone(), number);
        }
    }
    let one = |((row, i), numbers): ((usize, usize), HashMap<String, Option<i64>>)| {
        let mut e = v.rows[row][i].clone();
        written(&mut e, &numbers);
        (row, i, e)
    };
    each.into_iter().map(one).collect()
}

/// `of` with each call that has a number in `numbers` as that number.
pub(crate) fn written<V: ast::VisitMut>(of: &mut V, numbers: &HashMap<String, Option<i64>>) {
    let _ = crate::walk::visit_expressions_mut(of, |e| {
        if let Some(v) = asking(e).and_then(|_| numbers.get(&crate::text::print(&*e))) {
            let digits = |v: i64| ast::Expr::value(ast::Value::Number(v.unsigned_abs().to_string(), false));
            *e = match *v {
                None => ast::Expr::value(ast::Value::Null),
                Some(v) if v < 0 => ast::Expr::Nested(Box::new(ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr: Box::new(digits(v)) })),
                Some(v) => digits(v),
            };
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Do `query`'s rows, an INSERT's without a column list, ask for a number where its table `m` takes some for its DEFAULTs? Then each
/// value's place says which it is (`places`), so its columns are named (`write::in_sql_order`).
pub(crate) fn asks_among(m: &TableMeta, query: &str) -> bool { numbers(m) && asks(query) }

/// `currval('s')` and `lastval()` in `stmts`, the change `sql` of `table` for the leader (`change::for_leader`), written in as the
/// numbers this session has: there it runs in a session of its own (`telling`), which has the numbers the change takes alone.
/// In an INSERT's rows of VALUES, one that is the number of a DEFAULT before it (`places`) stays for the leader, which takes them
/// (`write::whole_of`). Refused (0A000) is what goes by the order the change's own numbers are taken in, which only the leader knows:
/// one beside a `nextval` written in the change, and one outside an INSERT's rows of a sequence the change takes from. `target`: the
/// lake `table` is in, attached here as `db` where it isn't this one (its sequences are the session's too, by their names here).
pub async fn known(lake: &Lake, target: &Lake, db: Option<&str>, table: &str, sql: &str, mut stmts: Vec<ast::Statement>, scope: &crate::rights::Scope) -> Result<Vec<ast::Statement>> {
    if !asks(sql) {
        return Ok(stmts);
    }
    let asked = asked_of(lake, &stmts, scope).await?;
    if asked.is_empty() {
        return Ok(stmts); // (a name or a string alone)
    }
    let refused = |call: &str| crate::codes::coded("0A000", format!("{call} in a change that takes a number of its own from a sequence, sent to the lake's leader: which of the two it means goes by the order they are taken in. SELECT {call} before it and write that number, or run it on the leader"));
    if let (true, Some(call)) = (calls(sql), asked.keys().next()) {
        return Err(refused(call));
    }
    let meta = match (db, target.cat.meta(&table_key(table)).await?) {
        (Some(db), Some(m)) => Some(Arc::new(attached(db, &m)?.into_owned())),
        (_, m) => m,
    };
    let words = crate::text::words_of(sql);
    let fills = words.contains("insert") || words.contains("default"); // (a MERGE's INSERT; SET c = DEFAULT)
    // (an INSERT's rows have an order of their own: they are taken out, and put back once the rest of the statement is written)
    let mut rows = None;
    let moves = match (stmts.as_mut_slice(), &meta) {
        ([ast::Statement::Insert(insert)], Some(m)) => match insert.source.take() {
            Some(mut query) => {
                let moves = in_rows(lake, m, &insert.columns, &mut query, &asked).await?;
                rows = Some(query);
                moves
            }
            None => vec![],
        },
        (_, Some(m)) if fills => takes_from(m),
        _ => vec![],
    };
    let rest = asked_in(&stmts);
    for (call, _) in &rest {
        let moved = match &asked[call] {
            Asked::Last => !moves.is_empty(),
            Asked::Of(s) => moves.contains(s),
            Asked::Null => false,
        };
        if moved {
            return Err(refused(call));
        }
    }
    let numbers = before(lake, &asked, &rest.iter().map(|(call, _)| call).collect::<Vec<_>>()).await?;
    written(&mut stmts, &numbers);
    if let (Some(rows), [ast::Statement::Insert(insert)]) = (rows, stmts.as_mut_slice()) {
        insert.source = Some(rows);
    }
    Ok(stmts)
}

/// The session's numbers written into the rows `query` of an INSERT into `m` that names the columns `list` (`known`), where they are
/// its answers. The sequences the rows' DEFAULTs take from. (A query's rows are worked out before their DEFAULTs, `whole_of`.)
async fn in_rows(lake: &Lake, m: &TableMeta, list: &[ast::ObjectName], query: &mut ast::Query, asked: &HashMap<String, Asked>) -> Result<Vec<String>> {
    use crate::rules::rows;
    let list: Vec<String> = list.iter().map(crate::text::object).collect();
    let order = rows::row_columns(m.sql_order(), &list);
    let names = if list.is_empty() { crate::write::implicit(&order, rows::query_width(query)).to_vec() } else { list };
    let default = |c: &str| rows::default_sql(m, c);
    let Some(v) = rows::values_of(query) else {
        let rows = asked_in(query);
        let calls: Vec<&String> = rows.iter().map(|(call, _)| call).collect();
        let numbers = before(lake, asked, &calls).await?;
        written(query, &numbers);
        return Ok(order.iter().filter(|c| !names.contains(c)).filter_map(|c| default(c)).flat_map(|d| named(&d)).collect());
    };
    let takes = |c: &String| match names.iter().position(|n| n == c) {
        Some(i) => v.rows.iter().any(|r| r.get(i).is_some_and(rows::holds_default)),
        None => true,
    };
    let moves = order.iter().filter(|c| takes(c)).filter_map(|c| default(c)).flat_map(|d| named(&d)).collect();
    if v.rows.iter().any(|r| r.len() != names.len()) {
        return Ok(moves); // (the leader says it, 42601)
    }
    let columns = rows::row_columns(m.logical_columns().into_iter().map(|(c, _)| c), &names);
    let places = places(m, v, &names, &columns, asked);
    let numbers = before(lake, asked, &from_before(&places)).await?;
    let told = answered(v, &places, &numbers, &HashMap::new());
    if let ast::SetExpr::Values(v) = query.body.as_mut() {
        for (row, i, e) in told {
            v.rows[row][i] = e;
        }
    }
    Ok(moves)
}

/// `currval(name)`, the session's last `nextval` of the sequence or `setval` to a value given, by whatever name; or `lastval()` (no name), its last of any.
/// A sequence whose table is gone is refused as `nextval` refuses it (`meant`).
async fn current(lake: &Lake, session: &crate::temp::Named, name: Option<&str>) -> Result<i64> {
    if session.name == crate::temp::SENT {
        // (a change's from a node that doesn't write them in (`known`), or a DEFAULT's: its own number would be a wrong answer)
        return Err(crate::codes::coded("0A000", "currval and lastval() are the asking session's, which this change came to the lake's leader without: SELECT them before it and write the number, or run it on the leader"));
    }
    let undefined = |what: &str| crate::codes::coded("55000", format!("{what} is not yet defined in this session"));
    let moved = session.at.peek(&session.name, |x| Some(x.moved.clone())).unwrap_or_default();
    match name {
        Some(name) => {
            let at = meant(lake, &asked(name)).await?;
            let last = moved.iter().rfind(|m| m.of(at.db(), &at.name, &at.s.object_id));
            last.map(|m| m.value).ok_or_else(|| undefined(&format!("currval of sequence \"{}\"", crate::text::split(&at.name).1)))
        }
        None => match moved.last().filter(|m| !m.set) {
            Some(last) if stands(lake, last).await? => Ok(last.value),
            _ => Err(undefined("lastval")), // (nothing moved, or that one was dropped since, or its table: as Postgres says it)
        },
    }
}

/// Is the sequence `m` moved there still, by whatever name, and not gone with its table (nor its database detached)?
async fn stands(lake: &Lake, m: &Moved) -> Result<bool> {
    if crate::text::split(&m.sequence).0 == crate::text::TEMP {
        return Ok(crate::temp::sequences().iter().any(|(name, s)| m.of(None, name, &s.object_id)));
    }
    let other = match &m.db {
        Some(db) => match crate::ddl::database(lake, db).await? {
            Some(other) => Some(other),
            None => return Ok(false),
        },
        None => None,
    };
    let (lake, db) = (other.as_deref().unwrap_or(lake), m.db.as_deref());
    let named = lake.cat.get::<Sequence>(&key(&m.sequence)).await?.filter(|s| m.of(db, &m.sequence, &s.object_id));
    let found = match named {
        Some(s) => Some((m.sequence.clone(), s)),
        None if m.id.is_empty() => None,
        None => Of::<Sequence>::new("sq/").all(&lake.cat).await?.into_iter().find(|(name, s)| m.of(db, name, &s.object_id)), // (renamed since)
    };
    match found {
        Some((name, s)) => Ok(gone_with(lake, &name, &s).await?.is_none()),
        None => Ok(false),
    }
}

/// The sequence `name` as the one row it is in Postgres: `SELECT last_value, is_called FROM s`, which pg_dump writes a `setval`
/// from. Its `last_value` is the end of the last block a node took, so no value given is past it, as with Postgres's CACHE
/// (`log_cnt` counts what Postgres logs ahead of its values, which nothing here does). None: no sequence has the name.
pub(crate) async fn row(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<Option<Arc<dyn datafusion::datasource::TableProvider>>> {
    if lake.cat.get_raw(&key(name)).await?.is_none() {
        return Ok(None); // (a name of any kind comes here, a file's too)
    }
    let Some((name, s)) = there(lake, name).await? else { return Ok(None) }; // (one that went with its table)
    let s = crate::txn::own_counter(lake, &name, |own| own.clone())?.unwrap_or(s);
    let taking = if scope.whole() { vec![] } else { takers(lake, &name).await? };
    ensure!(read_by(scope, None, table_of(&s).into_iter().chain(taking.iter().map(String::as_str))),
        crate::codes::coded("42501", format!("permission denied for sequence {name}: it is read by whoever holds a privilege on a table that takes values from it")));
    Ok(Some(told_by(&s)?))
}

/// `s` as the row that Postgres reads a sequence as.
pub(crate) fn told_by(s: &Sequence) -> Result<Arc<dyn datafusion::datasource::TableProvider>> {
    use datafusion::arrow::{array::{ArrayRef, BooleanArray}, record_batch::RecordBatch};
    let number = |n: i64| Arc::new(Int64Array::from(vec![n])) as ArrayRef;
    let row = RecordBatch::try_from_iter([("last_value", number(s.last)), ("log_cnt", number(0)), ("is_called", Arc::new(BooleanArray::from(vec![s.called])) as ArrayRef)])?;
    Ok(Arc::new(datafusion::datasource::MemTable::try_new(row.schema(), vec![vec![row]])?))
}

/// Do `scope`'s rights let it read where a sequence stands whose values go into `tables` (`row`): a scope that reads the whole
/// lake, or one that holds any privilege on one of them? What `has_sequence_privilege` says of SELECT. `db`: as `moved_by`'s.
pub(crate) fn read_by<'a>(scope: &crate::rights::Scope, db: Option<&str>, tables: impl IntoIterator<Item = &'a str>) -> bool {
    scope.whole() || tables.into_iter().any(|t| db.map_or_else(|| scope.knows(t), |db| scope.knows_named(&format!("{db}.{t}"))))
}

/// `setval('s', value [, is_called])`: the sequence's next value is the one after `value` (or
/// `value` itself when not called). Every node's block from before goes. A value set as given is the session's `currval`, as in
/// Postgres; one yet to be given leaves it as it was.
async fn set(lake: &Lake, name: &str, value: i64, called: bool, scope: &crate::rights::Scope) -> Result<i64> {
    let at = meant(lake, name).await?;
    may_move(lake, &at, true, scope).await?;
    match at.own(lake, |s| crate::sequencer::set(s, &at.name, value, called))? {
        Some(own) => own.map_err(anyhow::Error::msg)?,
        None => {
            at.submit(lake, Op::Set { name: at.name.clone(), value, called }).await?;
            at.home(lake).state::<Blocks>()?.0.lock().await.remove(&at.name);
        }
    }
    if let (true, Some(session)) = (called, crate::temp::here()) {
        at.moved(value, true).kept(&session);
    }
    Ok(value)
}

/// A sequence moves for a writer only (11-09 audit H1): a token of role Write or more, a superuser, or a user who may
/// INSERT or UPDATE a table that takes values from it (`takers`), and UPDATE one for `setval` (`set`), which can make
/// later rows take values already taken, as Postgres asks UPDATE on the sequence for it. A user granted only SELECT, a
/// read token, and a scope that asks for no one never move one. Nor does a caller at a door that reads only
/// (`Principal::reading`, `Scope::reads_only_door`), whoever it is, nor a transaction that reads only (`txn::reads_only`).
/// The node's own work moves it too: its scope is a whole admin's (`defaults::Node::of_node`), which meets the READ ONLY
/// transaction check like any other (a read-only transaction refuses the node's work too).
///
/// Another database's sequence is asked for as a write of its tables is, before a number of it is taken: that database opens
/// to the caller (`users::across`) and may be written from here, and a user's grants are those that name its table here.
///
/// A project's apply moves only the sequences of its schemas (`protect::Fence`), whatever statement or DEFAULT calls them.
async fn may_move(lake: &Lake, at: &Meant, set: bool, scope: &crate::rights::Scope) -> Result<()> {
    if at.temporary() {
        return Ok(()); // (the session's own moves for it whatever it may write, as its temporary tables take rows)
    }
    if let Some(f) = scope.fence().filter(|f| at.other.is_some() || !f.holds(&at.name)) {
        return Err(f.refused(&format!("sequence {}", at.said())));
    }
    let call = if set { "setval" } else { "nextval" };
    let refused = |why: &str| crate::codes::coded("42501", format!("permission denied for sequence {}: {call} is {why}", at.said()));
    if scope.asker().is_none() {
        return Err(refused("a writer's, and no one asks"));
    }
    if scope.reads_only_door() {
        // (Postgres's words, as a read-only transaction says them: a door that reads only writes nothing, a sequence's move neither)
        return Err(crate::codes::coded("25006", format!("cannot execute {call}() in a read-only transaction: this door reads only, and {call} moves sequence {}", at.said())));
    }
    if crate::txn::reads_only(lake) {
        // (a transaction begun READ ONLY, or `default_transaction_read_only`: Postgres's 25006, whoever asks; 11-10 audit M3)
        return Err(crate::codes::coded("25006", format!("cannot execute {call}() in a read-only transaction: {call} moves sequence {}", at.said())));
    }
    if let Some((db, home)) = &at.other {
        crate::users::across(lake, home, db, scope).await?;
        if home.node.reaches.of(&home.url).is_some_and(|r| r.read_only) {
            return Err(crate::write::read_only_refused(&home.url));
        }
        if crate::backup::frozen(home) {
            return Err(crate::backup::refused(Some(&home.url)));
        }
    }
    if moved_by(scope, at.db(), set, table_of(&at.s)) {
        return Ok(());
    }
    if scope.whole() {
        return Err(refused("a writer's: this token reads only"));
    }
    if moved_by(scope, at.db(), set, takers(at.home(lake), &at.name).await?.iter().map(String::as_str)) {
        return Ok(());
    }
    let grant = if set { "UPDATE" } else { "INSERT or UPDATE" };
    Err(refused(&format!("for whoever may {grant} a table that takes values from it")))
}

/// Do `scope`'s rights let it move a sequence whose values go into `tables` (the one it belongs to and its `takers`), by `setval`
/// where `set`, else by `nextval`? What `may_move` asks, and what `has_sequence_privilege` says (UPDATE is `setval`'s). `db`: the
/// tables are of the database attached here under this name, by whose tables' names here the grants are read (`Scope::holds`).
pub(crate) fn moved_by<'a>(scope: &crate::rights::Scope, db: Option<&str>, set: bool, tables: impl IntoIterator<Item = &'a str>) -> bool {
    use crate::rights::{may_scoped, Action, Object};
    if scope.whole() {
        return scope.writer();
    }
    let asks: &[Action] = if set { &[Action::Update] } else { &[Action::Insert, Action::Update] };
    let may = |t: &str, a: Action| match db {
        None => may_scoped(scope, a, Object::Table(t)).is_ok(),
        Some(db) => a.privilege().is_some_and(|p| scope.holds(&p, &format!("{db}.{t}"), true).is_some()),
    };
    tables.into_iter().any(|t| asks.iter().any(|a| may(t, *a)))
}

/// The table a sequence belongs to (`OWNED BY`, an identity column's), as the catalog names it.
pub(crate) fn table_of(s: &Sequence) -> Option<&str> { s.owned.as_deref().and_then(|o| o.rsplit_once('.')).map(|(t, _)| t) }

/// The tables a sequence's values go into: one whose identity column it numbers, or whose default takes from it
/// (`nextval('name')`), as the catalog names them.
async fn takers(lake: &Lake, name: &str) -> Result<Vec<String>> {
    let mut of: Vec<String> = in_takers(lake, |by_table| by_table.iter().filter(|(_, of)| of.iter().any(|s| s == name)).map(|(t, _)| t.clone()).collect()).await?;
    of.sort();
    Ok(of)
}

/// Every sequence's `takers`, by its name, for a statement that asks of many (`has_sequence_privilege`).
pub(crate) async fn all_takers(lake: &Lake) -> Result<HashMap<String, Vec<String>>> {
    in_takers(lake, |by_table| {
        let mut all: HashMap<String, Vec<String>> = HashMap::new();
        for (t, of) in by_table {
            for s in of {
                all.entry(s.clone()).or_default().push(t.clone());
            }
        }
        all
    })
    .await
}

/// What `read` finds in the sequences each table takes values from. Kept as tables are committed (`Takers`), so a `nextval` by a
/// user not granted the owner table reads only the entries committed since the last one, not every table's (11-10 audit M4).
async fn in_takers<T>(lake: &Lake, read: impl FnOnce(&HashMap<String, Vec<String>>) -> T) -> Result<T> {
    let kept = lake.state::<Takers>()?;
    let mut by_table = kept.0.lock().await;
    let caught_up = async {
        match lake.cat.written(TAKERS, crate::tier::SWEEP) {
            Some(tables) => {
                for t in tables {
                    match lake.cat.meta(&table_key(&t)).await?.map(|m| takes_from(&m)) {
                        Some(of) if !of.is_empty() => by_table.insert(t, of),
                        _ => by_table.remove(&t), // (dropped, renamed away, or takes from none)
                    };
                }
            }
            None => {
                let all = crate::store::TABLES.all(&lake.cat).await?;
                *by_table = all.into_iter().map(|(t, m)| (t, takes_from(&m))).filter(|(_, of)| !of.is_empty()).collect();
            }
        }
        anyhow::Ok(())
    };
    if let Err(e) = caught_up.await {
        lake.cat.missed(TAKERS); // (its next call reads every table)
        return Err(e);
    }
    Ok(read(&by_table))
}

/// The sequences a table takes values from: its identity columns' and those its defaults name.
fn takes_from(m: &TableMeta) -> Vec<String> {
    let mut of: Vec<String> = columns(m).flat_map(|c| c.identity.iter().map(|i| i.sequence.clone()).chain(c.default.iter().flat_map(|e| named(e)))).collect();
    of.sort();
    of.dedup();
    of
}

const TAKERS: &str = "sequence_takers";

/// The sequences each table takes values from (`takes_from`), by table, kept up as tables are committed: a lake's state.
#[derive(Default)]
pub struct Takers(tokio::sync::Mutex<HashMap<String, Vec<String>>>);

impl crate::lake_state::LakeState for Takers {
    const NAME: &'static str = TAKERS;
    const ABOUT: &'static str = "the sequences each table takes values from, kept up as tables are committed";

    fn make() -> Self { Takers::default() }
}

/// `nextval`, `currval`, `lastval` and `setval` in a query's session. `currval` and `lastval` are the session's: the last
/// value its `nextval` gave, of a sequence or of any.
pub fn register(ctx: &SessionContext, lake: Arc<Lake>) {
    let session = crate::temp::here();
    let asking = crate::rights::Asking::of(ctx); // (whom they move for: the session's scope, told as the statement's session gets it)
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Counter { lake: lake.clone(), setval: false, session: session.clone(), asking: asking.clone(), signature: Signature::string(1, Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Current { lake: lake.clone(), last: false, session: session.clone(), signature: Signature::string(1, Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Current { lake: lake.clone(), last: true, session: session.clone(), signature: Signature::nullary(Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Counter { lake, setval: true, session: session.clone(), asking, signature: Signature::variadic_any(Volatility::Volatile) })).into_scalar_udf());
}

/// `currval(name)`, or `lastval()` (`last`): what `current` says. Asynchronous, as it asks the lake for the sequence.
#[derive(Debug)]
struct Current {
    lake: Arc<Lake>,
    last: bool,
    session: Option<crate::temp::Named>,
    signature: Signature,
}

impl PartialEq for Current {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.lake, &other.lake) && self.last == other.last }
}
impl Eq for Current {}
impl std::hash::Hash for Current {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name().hash(h) }
}

impl ScalarUDFImpl for Current {
    fn name(&self) -> &str { if self.last { "lastval" } else { "currval" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Current {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let Some(session) = crate::temp::here().or(self.session.clone()) else { return exec_err!("{} is a session's: a Postgres connection's, or a client's (x-pondra-session)", self.name()) };
        let names = args.args.first().map(|a| datafusion::arrow::compute::cast(&a.to_array(args.number_rows)?, &DataType::Utf8).map_err(datafusion::error::DataFusionError::from)).transpose()?;
        let mut out = vec![None; args.number_rows]; // (a NULL name, a NULL value)
        for i in (0..args.number_rows).filter(|i| names.as_ref().is_none_or(|n| n.is_valid(*i))) {
            let name = names.as_ref().map(|n| n.as_string::<i32>().value(i));
            out[i] = Some(crate::temp::SESSION.scope(Some(session.clone()), current(&self.lake, &session, name)).await.map_err(crate::codes::for_datafusion)?); // (its transaction's own tables: `gone_with`)
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

/// `nextval(name)`, or `setval(name, value [, is_called])`.
#[derive(Debug)]
struct Counter {
    lake: Arc<Lake>,
    setval: bool,
    session: Option<crate::temp::Named>,
    asking: Arc<crate::rights::Asking>, // (its session's: `seq::may_move` asks its scope)
    signature: Signature,
}

impl PartialEq for Counter {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.lake, &other.lake) && self.setval == other.setval }
}
impl Eq for Counter {}
impl std::hash::Hash for Counter {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.setval.hash(h) }
}

impl ScalarUDFImpl for Counter {
    fn name(&self) -> &str { if self.setval { "setval" } else { "nextval" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Counter {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scope = self.asking.scope(); // (who asks: the planning session's)
        let rows = args.number_rows;
        let arrays: Vec<_> = args.args.iter().map(|a| a.to_array(rows)).collect::<DfResult<_>>()?;
        let text = |i: usize| datafusion::arrow::compute::cast(&arrays[i], &DataType::Utf8);
        let err = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let names = text(0)?;
        let names = names.as_string::<i32>();
        let session = crate::temp::here().or(self.session.clone()); // (currval is the session's)
        if !self.setval {
            // (rows of one name, the usual, take their values in one go)
            let mut out = vec![None; rows]; // (a NULL name, a NULL value)
            let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
            for i in (0..rows).filter(|i| names.is_valid(*i)) {
                by_name.entry(names.value(i)).or_default().push(i);
            }
            for (name, at) in by_name {
                let values = crate::temp::SESSION.scope(session.clone(), async { next(&self.lake, &asked(name), at.len(), &scope).await }).await.map_err(err)?;
                at.iter().zip(values).for_each(|(i, v)| out[*i] = Some(v));
            }
            return Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))));
        }
        if !(2..=3).contains(&arrays.len()) {
            return exec_err!("setval(sequence, value [, is_called])");
        }
        let values = crate::casts::into(&arrays[1], &DataType::Int64)?; // (a value with a fraction rounds, as every cast into an integer does: `setval(s, 2.5)` sets 3)
        let called = arrays.get(2).map(|c| datafusion::arrow::compute::cast(c, &DataType::Boolean)).transpose()?;
        let mut out = vec![None; rows]; // (a NULL among its values sets nothing and gives NULL, as Postgres's: it is STRICT)
        for i in (0..rows).filter(|i| names.is_valid(*i) && values.is_valid(*i) && called.as_ref().is_none_or(|c| c.is_valid(*i))) {
            let called = called.as_ref().is_none_or(|c| c.as_boolean().value(i));
            out[i] = Some(crate::temp::SESSION.scope(session.clone(), async { set(&self.lake, &asked(names.value(i)), values.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(i), called, &scope).await }).await.map_err(err)?);
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

#[cfg(test)]
mod tests {
    use crate::auth::{Principal, Role};
    use crate::rights::Scope;
    use crate::store::Lake;
    use crate::users::{Access, Grant, On};
    use super::Sequence;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// ADD GENERATED … AS IDENTITY as pg_dump writes it (sqlparser has no SEQUENCE NAME) and as one writes it by hand; any other
    /// ALTER TABLE is the parser's.
    #[test]
    fn a_dumps_identity_is_read() {
        let read = |sql: &str| match super::added(sql) {
            Some(crate::write::Stmt::Ddl(d)) => serde_json::to_string(&d).unwrap(),
            Some(_) => "refused".into(),
            None => "none".into(),
        };
        let said = read("ALTER TABLE public.t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (\n    SEQUENCE NAME public.t_id_seq\n    START WITH 1\n    INCREMENT BY 2\n    NO MINVALUE\n    CACHE 1\n)");
        for part in ["\"always\":true", "\"sequence\":\"public.t_id_seq\"", "{\"start\":1}", "{\"increment\":2}", "{\"cache\":1}", "\"column\":\"id\""] {
            assert!(said.contains(part), "{part}: {said}");
        }
        let said = read("alter table only t alter id add generated by default as identity");
        assert!(said.contains("\"always\":false") && said.contains("\"sequence\":null") && said.contains("\"declared\":[]"), "{said}");
        assert_eq!(read("ALTER TABLE t ALTER id ADD GENERATED ALWAYS AS IDENTITY (START WITH nope)"), "refused");
        assert_eq!(read("ALTER TABLE t ALTER id SET NOT NULL"), "none");
    }

    /// A DEFAULT of another database's table names its sequences as this lake's statements do, whichever way it wrote them; and a change
    /// sent to that database's leader names them as that one does, one of this lake's, or one known only as it runs, refused.
    #[test]
    fn another_databases_sequences_go_by_their_names_here() {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        for (there, here) in [
            ("nextval('s')", "nextval('b.public.s')"),
            ("nextval('s'::regclass)", "nextval('b.public.s')"),
            ("nextval('public.s')", "nextval('b.public.s')"),
            ("nextval('crm.s')", "nextval('b.crm.s')"),
            ("nextval('\"Mx1_Id_seq\"')", "nextval('b.public.\"Mx1_Id_seq\"')"),
            ("100 + nextval('s')", "100 + nextval('b.public.s')"),
            ("nextval(lower('S'))", "nextval('b.' || (lower('S')))"),
            ("'nextval(''s'')'", "'nextval(''s'')'"),
        ] {
            assert_eq!(super::in_database("b", there).unwrap(), here, "{there}");
        }
        // (what it is sent as, and the sequences it moves there, whose grants are asked here; `shared`: a schema here is called `b` too)
        let told = |sql: &str, shared: bool| {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
            super::as_there("b", shared, &mut stmts).map(|moves| (crate::text::print(&stmts[0]), moves)).map_err(|e| crate::codes::of(&e))
        };
        let sent = |sql: &str| told(sql, false).map(|(sent, _)| sent);
        assert_eq!(sent("UPDATE t SET n = nextval('b.s')"), Ok("UPDATE t SET n = nextval('s')".into()));
        assert_eq!(sent("UPDATE t SET n = 'nextval(''s'')'"), Ok("UPDATE t SET n = 'nextval(''s'')'".into()), "a string alone");
        let several = "UPDATE t SET n = nextval('b.public.s') + setval('b.crm.S', 5) + currval('b.r') + nextval('b.s')";
        let moves = vec![("s".to_string(), false), ("crm.s".to_string(), true)];
        assert_eq!(told(several, false), Ok(("UPDATE t SET n = nextval('s') + setval('crm.s', 5) + currval('r') + nextval('s')".into(), moves)));
        assert_eq!(told("UPDATE t SET n = nextval('b.public.s')", true), Ok(("UPDATE t SET n = nextval('s')".into(), vec![("s".into(), false)])));
        assert_eq!(told("UPDATE t SET n = nextval('b.s')", true), Err("0A000"), "this lake's, in its schema b");
        for sql in ["UPDATE t SET n = nextval('s')", "UPDATE t SET n = setval('s', 5)", "UPDATE t SET n = nextval(lower('B.S'))", "UPDATE t SET n = nextval('bb.s')"] {
            assert_eq!(sent(sql), Err("0A000"), "{sql}");
        }
    }

    /// The words `may_move` says for `r`, or "ok".
    fn said(r: anyhow::Result<()>) -> String { r.map_or_else(|e| format!("{e:#}"), |_| "ok".into()) }

    /// A lake with a sequence `s` committed as `CREATE SEQUENCE` leaves it (no table it goes with).
    async fn lake_with_s(dir: &std::path::Path) -> anyhow::Result<Arc<Lake>> {
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s = Sequence { object_id: Default::default(), declared: vec![], last: 0, called: false, version: 0, owned: None };
        lake.cat.commit(vec![(super::key("s"), crate::store::json(&s))], &[]).await?;
        Ok(lake.arc())
    }

    /// A sequence moves for whoever may move it, and for no one else (11-09 audit H1): a scope is asked by its principal, so
    /// a door that reads only, a read token, a scope that asks for no one, and a user with no grant on a table that takes its
    /// values are each refused, in the words they were refused in before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequence_moves_for_the_scope_that_asks() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        let s = Sequence { object_id: Default::default(), declared: vec![], last: 0, called: false, version: 0, owned: None };
        let owned_by_t = Sequence { owned: Some("t.x".into()), ..s.clone() };
        let mover = |scope: &Scope, set: bool, s: &Sequence| {
            let (lake, s, scope) = (lake.clone(), s.clone(), scope.clone());
            async move {
                let at = super::Meant { other: None, name: "s".into(), s };
                let said = said(super::may_move(&lake, &at, set, &scope).await);
                // (`has_sequence_privilege`'s answer is the same, but for a door that reads only: it says what the rights are)
                assert_eq!(super::moved_by(&scope, None, set, super::table_of(&at.s)), said == "ok" || scope.reads_only_door(), "{said}");
                said
            }
        };
        let user = |access: Access| Principal { name: "ann".into(), scope: Scope::granted(Arc::new(access)), ..Principal::of(Role::Read) }.asking();
        let grant = |privilege: &str| Grant { privilege: privilege.into(), on: On::Table("t".into()), columns: vec![], rows: None };
        let (door, read, write, admin) = (Principal::of(Role::Admin).reading().scope, Principal::token(Role::Read).scope, Principal::token(Role::Write).scope, Principal::token(Role::Admin).scope);
        for (set, call) in [(false, "nextval"), (true, "setval")] {
            assert!(mover(&door, set, &s).await.contains(&format!("cannot execute {call}() in a read-only transaction: this door reads only")), "{call} at a door that reads only");
            assert!(mover(&read, set, &s).await.contains("this token reads only"), "{call} by a read token");
            assert!(mover(&Scope::nothing(), set, &s).await.contains("no one asks"), "{call} by a scope that asks for no one");
            assert_eq!(mover(&write, set, &s).await, "ok", "{call} by a write token");
            assert_eq!(mover(&admin, set, &s).await, "ok", "{call} by an admin token");
        }
        let inserts = user(Access::granted(vec![grant("insert")]));
        assert_eq!(mover(&inserts.scope, false, &owned_by_t).await, "ok", "nextval for a user granted INSERT on the table that owns it");
        assert!(mover(&inserts.scope, true, &owned_by_t).await.contains("UPDATE"), "setval needs UPDATE, not INSERT");
        assert!(mover(&user(Access::granted(vec![grant("select")])).scope, false, &owned_by_t).await.contains("INSERT or UPDATE"), "a SELECT grant moves nothing");
        assert!(mover(&inserts.scope, false, &s).await.contains("INSERT or UPDATE"), "a sequence no grant reaches");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A change another node sent moves its sequences in a session of its own, in a map of its own (`telling`): its answer says what
    /// it moved, and the node's sessions have none of it, nor are they woken by its end, as a live query's wait on them is. It
    /// never answers `currval` or `lastval()` with one of these, which the asker's session would not (`known`).
    #[tokio::test]
    async fn a_sent_change_is_none_of_the_nodes_sessions() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-telling-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        let nodes = crate::temp::sessions(&lake).expect("a lake keeps sessions");
        let woken = nodes.changes();
        let change = async {
            let here = crate::temp::here().expect("a session");
            assert!(!Arc::ptr_eq(&here.at, &nodes), "a map of its own");
            super::Moved { db: None, sequence: "s".into(), id: Default::default(), value: 3, set: false }.kept(&here);
            for name in [None, Some("s")] {
                let e = super::current(&lake, &here, name).await.expect_err("the change's own number is not the asker's");
                assert_eq!(crate::codes::of(&e), "0A000", "{name:?}: {e:#}");
            }
            Ok(serde_json::json!({"rows": 1}))
        };
        let said = super::telling(Default::default(), change).await?;
        assert_eq!(said, serde_json::json!({"rows": 1, "moved": [{"sequence": "s", "value": 3}]}));
        assert!(!woken.has_changed()?, "the node's sessions changed");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A session carries the scope of the request planning it (`Scope::onto`), and its `nextval` and `setval` refuse a door that
    /// reads only and a read token with the words above, through the UDFs, not only `may_move`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_s_sequence_calls_ask_its_scope() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        for (scope, words) in [(Principal::of(Role::Admin).reading().scope, "read-only transaction"), (Principal::token(Role::Read).scope, "this token reads only")] {
            for registered_first in [true, false] {
                // (a statement's session registers them as it is made and is told its scope after: `query::session_reading`;
                // a DEFAULT's, after: `defaults::Node`)
                let ctx = SessionContext::new();
                if registered_first {
                    super::register(&ctx, lake.clone());
                    scope.onto(&ctx);
                } else {
                    scope.onto(&ctx);
                    super::register(&ctx, lake.clone());
                }
                for sql in ["SELECT nextval('s')", "SELECT setval('s', 5)"] {
                    let e = ctx.sql(sql).await?.collect().await.expect_err(sql);
                    assert!(format!("{e:#}").contains(words), "{sql} (registered first: {registered_first}): {e:#}");
                }
            }
        }
        let ctx = SessionContext::new();
        super::register(&ctx, lake.clone());
        Principal::token(Role::Write).scope.onto(&ctx);
        // (a writer's may move it, told after its functions were registered: refused only for want of a leader, which this lake hasn't)
        let e = ctx.sql("SELECT nextval('s')").await?.collect().await.expect_err("no leader here");
        assert!(format!("{e:#}").contains("lake's leader") && !format!("{e:#}").contains("permission denied"), "{e:#}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A DEFAULT's `nextval` is planned for its node's scope (`defaults::Node`): the writer's, so a writer at a door that reads
    /// only is refused as it is in a query, and no one asking is refused too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_default_s_nextval_asks_its_writers_scope() -> anyhow::Result<()> {
        use crate::rules::Host;
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        let int = datafusion::arrow::datatypes::DataType::Int64;
        let door = crate::defaults::Node::new(&lake, &Principal::of(Role::Admin).reading().scope);
        let e = door.values("nextval('s')", 1, &int).await.expect_err("a door that reads only");
        assert!(format!("{e:#}").contains("read-only transaction"), "{e:#}");
        let none = crate::defaults::Node::new(&lake, &Scope::nothing());
        let e = none.values("nextval('s')", 1, &int).await.expect_err("no one asks");
        assert!(format!("{e:#}").contains("no one asks"), "{e:#}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A sequence's takers follow the tables committed since the last ask, not a read of every table (11-10 audit M4): a
    /// default given, taken away, or its table dropped is seen at the next ask.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequences_takers_follow_the_commits() -> anyhow::Result<()> {
        use crate::store::{json, table_key};
        let dir = std::env::temp_dir().join(format!("pondra-takers-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for t in ["a", "b"] {
            crate::write::create_table(&lake, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
        }
        assert!(super::takers(&lake, "s").await?.is_empty(), "the first ask reads every table: none takes from s");
        let takes = async |t: &str, s: Option<&str>| -> anyhow::Result<()> {
            let mut m = (*lake.cat.meta(&table_key(t)).await?.expect("made")).clone();
            m.set_default("x", s.map(|s| format!("nextval('{s}')")));
            lake.cat.commit(vec![(table_key(t), json(&m))], &[]).await
        };
        takes("a", Some("s")).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["a"]);
        takes("b", Some("s")).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["a", "b"]);
        assert!(super::takers(&lake, "other").await?.is_empty(), "only the sequence named");
        takes("a", None).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["b"], "a's default dropped");
        lake.cat.commit(vec![], &[table_key("b")]).await?;
        assert!(super::takers(&lake, "s").await?.is_empty(), "b dropped");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
