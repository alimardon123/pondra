//! Writes in SQL, from anywhere: `CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, sent to any node
//! (`POST /sql`) or run with the binary on any machine (`pondra sql`). Whoever runs the statement
//! does the work — runs the query, writes the Parquet or the log segment — and the lake only has
//! to record the result: one small commit, the leader's job (`Request`, `handle`). A machine that
//! isn't a node reaches the leader over HTTP, through the bucket when it can't (`inbox.rs`), or
//! leads for a moment itself when nobody does.
use pondra_base::sorts::Sorts;
use crate::terms::{alive, holder, latest, wait_for, Holder};
use crate::log::{decode_flush, encode_flush, pack, Append, Outcome, Sequencer, Src};
use crate::query::session_for;
use crate::answer::schema;
use crate::store::*;
use crate::lifecycle::Lifecycle;
use crate::node_state::NodeState;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Fields, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, Statement};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use crate::text::{first_word, head, ident, object};
use crate::file_formats::{TableFileFormat, TableWriter};
pub(crate) use crate::rules::fit::{by_position, implicit};
pub(crate) use crate::rules::create::{definition, option, option_text};
#[cfg(test)] pub(crate) use crate::rules::fit::fit;

// ---------------------------------------------------------------- tables

/// A table's definition: `[["user","Utf8"],…]`, or `{"columns": […], "key": ["id"]}` for an
/// upsert table (a Boolean `_deleted` column marks deletes), with `"merge": {"total": "sum"}` for a
/// merge table (sum, min or max per key), `"publish": ["delta", "iceberg"]` for other engines and
/// `"cluster_by": ["user"]` (append tables) to sort every file by those columns, and
/// `"partition_by": "day(ts)"` (append tables; a column, or year/month/day/hour of a timestamp) so
/// no file mixes partitions.
#[derive(Deserialize)]
#[serde(untagged, expecting = "neither a list of columns nor a table's definition")]
enum TableSpec {
    Columns(Vec<(String, String)>),
    Full {
        columns: Vec<(String, String)>,
        #[serde(default)]
        key: Vec<String>,
        #[serde(default)]
        key_name: String, // what the key's statement calls it (`TableMeta::key_name`); none: `{table}_pkey`
        #[serde(default)]
        merge: BTreeMap<String, String>,
        publish: Option<Vec<String>>,
        cluster_by: Option<Vec<String>>, // (None: as it is; sent again, the table keeps its own)
        ttl: Option<String>, // keyed tables: "column:seconds"
        partition_by: Option<String>,
        #[serde(default)]
        order_by: Option<String>, // keyed tables: the column whose greatest value wins (event time)
        #[serde(default)]
        not_null: Vec<String>, // columns every row must give (`defaults.rs`)
        #[serde(default)]
        defaults: BTreeMap<String, String>, // column -> SQL expression for rows that leave it out
        properties: Option<BTreeMap<String, String>>, // other engines' (`write.delete.mode`, say): published for them
        #[serde(default)]
        checks: Vec<(String, String)>, // CHECK constraints: (name, condition), made with the table
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        expect: Vec<crate::rules::Expect>, // the checks that keep (EXPECT) or leave out (ON VIOLATION DROP ROW) a row: a new table's (`rules::expected`)
        #[serde(default)]
        retention: Option<String>, // how long its past is kept: '7 days' (ADR-043)
        #[serde(default)]
        identity: BTreeMap<String, crate::seq::Identity>, // identity columns: numbered by sequences made with the table (`seq.rs`)
        #[serde(default)]
        constraints: Vec<crate::constraints::Constraint>, // UNIQUE, and keys and references said NOT ENFORCED (`constraints.rs`)
        #[serde(default)]
        enums: BTreeMap<String, crate::types::Enum>, // enum columns: the labels each takes (`types.rs`)
        #[serde(default)]
        sql_types: BTreeMap<String, String>, // columns held as text of another SQL type: "uuid", "json", "jsonb", "varchar(n)" (`types.rs`)
        #[serde(default)]
        made_by: Option<String>, // the job of the CREATE TABLE that sends it (`made_by_job`); none: sent again freely
        #[serde(default)]
        fills: bool, // its statement's rows follow under the same job (a CREATE TABLE … AS): `made_by_job`
        #[serde(default)]
        shown: Option<Vec<String>>, // an existing table's columns in SQL's order, SQL's names (`ADD COLUMN … AFTER b`): `TableMeta::set_order`
        #[serde(default)]
        file_format: Option<String>, // what its new files are written in: 'parquet', the default, or another format this build has
        #[serde(default)]
        table_format: Option<String>, // the format another than Pondra's that keeps it (USING iceberg, I9c); none: Pondra's own
        #[serde(default)]
        registered: Option<crate::table_formats::Registered>, // the metadata file another engine wrote in the lake that the new table is made on, as checked where its statement was planned (USING iceberg FROM '…', C2): its columns that file's
        #[serde(default)]
        off: Vec<String>, // an existing table's options taken off (`SET (ttl = '')`, `RESET (ttl)`): ttl, order_by, retention, file_format
    },
}

/// Leader: SQL's order `sql` (SQL's names, every live column but `_deleted`) by stored names, for `TableMeta::set_order`
/// (which keeps nothing when that is the stored order). What reads the table by position keeps reading it as it did, without `added` (the columns this ALTER
/// adds, wherever they go: a task's `*` would give one more column than its target has) (`ddl::keep_readers`): the
/// catalog's writes for that, for the same commit, and what each reader does now.
async fn shown_as_stored(lake: &Lake, name: &str, m: &TableMeta, sql: &[String], added: &[String]) -> Result<(Vec<String>, Vec<(String, Vec<u8>)>, Vec<String>)> {
    let as_stored: Vec<String> = m.live().map(|(s, _, _)| s.to_string()).filter(|s| s != "_deleted").collect(); // (to check `sql` names each once)
    let stored = sql.iter().map(|c| m.stored(c).map(str::to_string).ok_or_else(|| anyhow::anyhow!(crate::rules::alter::no_column(name, c)))).collect::<Result<Vec<_>>>()?;
    let mut sorted = (stored.clone(), as_stored.clone());
    (sorted.0.sort(), sorted.1.sort());
    ensure!(sorted.0 == sorted.1, "{name}'s columns in SQL's order name each of its columns once: {}", sql.join(", "));
    let mut then = m.clone();
    then.set_order(stored.clone());
    let was: Vec<(String, String)> = m.star().into_iter().filter(|(c, _)| !added.contains(c)).collect();
    let now = then.star();
    if now == was {
        return Ok((stored, vec![], vec![])); // (nothing moved, nothing added)
    }
    let moved = sql.iter().zip(&m.sql_order()).find(|(a, b)| a != b).map(|(a, _)| a.as_str()).or(added.first().map(String::as_str)).unwrap_or("a column");
    let (puts, readers) = crate::ddl::keep_readers(lake, name, moved, was, now).await?;
    Ok((stored, puts, readers))
}

/// A CREATE TABLE of a table that's there, refused as Postgres refuses it (42P07).
pub(crate) fn already(name: &str) -> anyhow::Error {
    crate::codes::coded("42P07", format!("table {name} already exists (CREATE TABLE IF NOT EXISTS leaves it as it is; CREATE OR REPLACE TABLE makes it anew)"))
}

/// A table's definition, marked with the job of the CREATE TABLE that sends it: a `CREATE TABLE … AS SELECT` (or a
/// plain one) sends its definition under its own job only, so another statement's is refused while the table is there.
/// `fills`: the statement is a `CREATE TABLE … AS SELECT`, whose rows follow under that job (`table_def_as_body` refuses
/// to make the table again once they are in).
pub(crate) fn made_by_job(spec: String, job: &str, fills: bool) -> Result<String> {
    let mut spec: Value = serde_json::from_str(&spec)?; // (create_spec's: always an object)
    spec["made_by"] = job.into();
    if fills {
        spec["fills"] = true.into();
    }
    Ok(spec.to_string())
}

/// Leader: create a table (sent again for an existing one, `publish` changes). The caller holds
/// the lock that serialises table rewrites.
pub async fn create_table(lake: &Lake, name: &str, spec: &str) -> Result<Value> {
    match table_def(lake, name, spec, false).await? {
        Def::Made(out) => Ok(out),
        Def::Later(..) => unreachable!("deferred only when asked"),
    }
}

/// A table's definition as `table_def` leaves it: written (`Made`, its answer), or, asked to `defer`, a new plain table's
/// entry not written yet (`Later`: its name as the lake has it, the entry, and the answer it gives once written), which a
/// CREATE TABLE … AS writes in the commit that records its files (`in_one_commit`).
pub(crate) enum Def {
    Made(Value),
    Later(String, Box<TableMeta>, Value),
}

/// Can `table_def` make this definition's table without writing anything (`Def::Later`)? A new table with no key, identity,
/// constraint, partitions, publishing (asked, or the node's `--publish`) or file format but Parquet's: what a transaction's
/// CREATE TABLE keeps until its COMMIT (`txn::kept_ddl`, `entry_for`).
pub(crate) fn deferrable(spec: &str) -> Result<bool> {
    Ok(match crate::from_json::read::<TableSpec>(spec)? {
        TableSpec::Columns(_) => default_publish().is_empty(),
        TableSpec::Full { key, identity, constraints, expect, partition_by, publish, file_format, shown, table_format, .. } => {
            key.is_empty()
                && identity.is_empty()
                && constraints.is_empty()
                && expect.is_empty() // (made at once with the tables its checks' findings go to: a transaction stages it, `made_as`)
                && partition_by.as_deref().is_none_or(str::is_empty)
                && publish.unwrap_or_else(default_publish).is_empty()
                && file_format.is_none_or(|f| f.is_empty() || f.eq_ignore_ascii_case("parquet"))
                && shown.is_none()
                && table_format.as_deref().is_none_or(|f| f == "pondra")
        }
    })
}

/// A new table's entry as `create_table` makes it, its checks done, but not written (`Def::Later`): its name as the lake
/// has it, the entry, and the answer its CREATE gives. A transaction's CREATE TABLE keeps one until COMMIT (`txn::kept_ddl`),
/// made on its node, and the leader makes it again under the lake's lock and writes it in the commit that appends its rows
/// (`txn::write_changes`). None: a definition `table_def` must write (`deferrable`). 42P07: the name is taken, unless
/// `dropped`: the transaction dropped the table under it (step 10, T2), and its new one is made as if the name were free.
pub(crate) async fn entry_for(lake: &Lake, name: &str, spec: &str, dropped: bool) -> Result<Option<(String, TableMeta, Value)>> {
    if !deferrable(spec)? {
        return Ok(None);
    }
    let name = new_table(lake, name, None).await?;
    if !dropped && lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some() {
        return Err(already(&name)); // (before `table_def`, which would take it as the same definition sent again)
    }
    match table_def_as(lake, &name, spec, true, dropped).await? {
        Def::Later(name, meta, out) => Ok(Some((name, *meta, out))),
        Def::Made(_) => bail!("{name}: written at once, where it was to be kept"), // (not for a new, deferrable table)
    }
}

/// `create_table`; with `defer`, a new table with no sequence, key, constraint, partitions or publishing to make, nothing
/// that reads it by position, isn't written but given back (`Def::Later`), its checks done as for one written.
pub(crate) async fn table_def(lake: &Lake, name: &str, spec: &str, defer: bool) -> Result<Def> { table_def_as(lake, name, spec, defer, false).await }

/// `table_def`; `dropped`: the table under the name is one the caller's transaction dropped (`entry_for`), so a new one is made.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn table_def_as<'a>(lake: &'a Lake, name: &'a str, spec: &'a str, defer: bool, dropped: bool) -> futures::future::BoxFuture<'a, Result<Def>> {
    Box::pin(table_def_as_body(lake, name, spec, defer, dropped))
}

/// `table_def_as`'s body, as its box polls it.
async fn table_def_as_body(lake: &Lake, name: &str, spec: &str, defer: bool, dropped: bool) -> Result<Def> {
    let parsed: TableSpec = crate::codes::body(spec.as_bytes(), r#"[["id", "Int64"], …] or {"columns": [["id", "Int64"], …], "key": ["id"]}"#)?;
    let job = match &parsed { TableSpec::Full { made_by, .. } => made_by.as_deref(), TableSpec::Columns(_) => None };
    let name = &new_table(lake, name, job).await?; // (its schema exists; `public.t` is `t`; a staged name is checked by its table)
    let owner = crate::sys::staged_for(name.as_str()).unwrap_or(name.as_str()); // (a staged table takes its folder and sequences' names from the table it replaces)
    ensure!(lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(name)).await?.is_none(), "{name} is a view");
    let mut kept: (Vec<(String, Vec<u8>)>, Vec<String>) = Default::default(); // (what reads it by position, kept reading it as it did: `shown_as_stored`)
    // (a CREATE sent again, whose first try made the table: its answer says so, `ctas`)
    let made_before = |m: &TableMeta| Def::Made(j!({"table": name, "publish": m.publish, "duplicate": true}));
    if let TableSpec::Full { table_format: Some(f), .. } = &parsed {
        if f != "pondra" {
            kept_refusal(name, f, &parsed, lake).await?; // (every door's spec: SQL's CREATE asked it already, the HTTP door's hasn't)
        }
    }
    let (columns, key, key_name, merge, publish, cluster, ttl, partition, order, not_null, mut defaults, properties, checks, mut expect, retention, identity, mut constraints, enums, sql_types, made_by, fills, shown, file_format, off, table_format, registered) = match parsed {
        TableSpec::Columns(c) => (c, vec![], String::new(), BTreeMap::new(), None, None, None, None, None, vec![], BTreeMap::new(), None, vec![], vec![], None, BTreeMap::new(), vec![], BTreeMap::new(), BTreeMap::new(), None, false, None, None, vec![], None, None),
        TableSpec::Full { columns, key, key_name, merge, publish, cluster_by, ttl, partition_by, order_by, not_null, defaults, properties, checks, expect, retention, identity, constraints, enums, sql_types, made_by, fills, shown, file_format, off, table_format, registered } => (columns, key, key_name, merge, publish, cluster_by, ttl, partition_by, order_by, not_null, defaults, properties, checks, expect, retention, identity, constraints, enums, sql_types, made_by, fills, shown, file_format, off, table_format, registered),
    };
    let by_job = made_by.is_some();
    let table_format = table_format.filter(|f| f != "pondra"); // (I9c: the format another than Pondra's that keeps the table; the spec is parsed once)
    // (C2: a table made on another engine's metadata file, checked where its statement was planned: its file read once more here and
    // found the same, before anything is made)
    let registered = match registered {
        Some(r) => match (dropped, lake.cat.get::<TableMeta>(&table_key(name)).await?) {
            (false, Some(m)) => {
                return match made_by.is_some() && m.made_by == made_by {
                    true => Ok(made_before(&m)), // (no file read again)
                    false => Err(already(name)),
                };
            }
            _ => Some(confirmed(lake, name, table_format.as_deref(), r, &columns).await?),
        },
        None => None,
    };
    // (what the definition gets wrong is the statement's: 42P16 when it says no code of its own)
    let (retention, columns, ttl, file_format) = async {
        let retention = retention.as_deref().map(crate::ddl::retention).transpose()?;
        // (what its new files are written in: a keyed table's are read by key, block by block, which its format must do)
        let file_format = file_format.as_deref().map(crate::file_formats::chosen).transpose()?;
        if let Some(f) = file_format.filter(|f| !key.is_empty() && f.blocks().is_none()) {
            bail!("file_format: a keyed table's files are read by key, a block at a time, which the {} format's can't be", f.name());
        }
        // Types as the lake records them: `VARIANT` is JSON text, `Float32[]` a list (see `answer::dtype`), and a fixed-size
        // list keeps its size only where the lake does (format 8: `answer::fixed_name`).
        let fixed = crate::format::fixed(lake).await?;
        let columns = columns.iter().map(|(n, t)| Ok((n.clone(), crate::answer::fixed_name(&crate::answer::dtype(t)?, fixed)))).collect::<Result<Vec<_>>>()?;
        let ttl = ttl.map(|t| -> Result<(String, u64)> {
            let (c, s) = t.rsplit_once(':').ok_or_else(|| anyhow::anyhow!("ttl: \"column:seconds\""))?;
            ensure!(!key.is_empty() && columns.iter().any(|(n, ty)| n == c && (ty.starts_with("Timestamp") || ty.starts_with("Date"))), "TTL: a timestamp or date column of a keyed table");
            Ok((c.to_string(), s.trim().parse()?))
        }).transpose()?;
        schema(&columns)?; // validate types
        columns.iter().try_for_each(|(c, _)| crate::text::column_free(c, !key.is_empty()))?;
        ensure!(merge.values().all(|f| ["sum", "count", "min", "max"].contains(&f.as_str()) || crate::finish::parts(f)), "MERGE: sum, count, min or max"); // (moments: a view's variance, `finish.rs`; an ALTER of its table sends them back)
        ensure!(merge.is_empty() || !key.is_empty(), "MERGE needs a key: a merge table combines the rows of each key");
        ensure!(merge.keys().all(|c| columns.iter().any(|(n, _)| n == c)), "MERGE: columns of the table");
        if let Some((c, _)) = columns.iter().find(|(c, _)| !merge.is_empty() && !key.contains(c) && !merge.contains_key(c)) {
            bail!("a merge table combines every column but its key: {c} needs a merge function too ({c} … MERGE sum|count|min|max)");
        }
        ensure!(publish.iter().flatten().all(|f| crate::outside::named(f).is_some()), "publish formats: {}", crate::outside::names());
        // (A keyed table takes them too: each tiering round's newest rows go into a file per
        // partition, sorted by cluster_by, then the key; reads let a newer round's key shadow an older
        // round's wherever its partition, `query::upsert_view`.)
        ensure!(cluster.iter().flatten().all(|c| columns.iter().any(|(n, _)| n == c)), "CLUSTER BY: columns of the table");
        ensure!(order.is_none() || (!key.is_empty() && merge.is_empty()), "SEQUENCE BY: a keyed table's (PRIMARY KEY), whose rows replace each other");
        ensure!(order.iter().all(|o| columns.iter().any(|(n, _)| n == o) && !key.contains(o)), "SEQUENCE BY: a column of the table, not its key");
        if let Some(p) = partition.as_ref().filter(|p| !p.is_empty()) {
            crate::partition::Spec::parse(p)?.check(&columns)?;
        }
        ensure!(not_null.iter().chain(defaults.keys()).chain(identity.keys()).all(|c| columns.iter().any(|(n, _)| n == c)), "NOT NULL, DEFAULT and identity: columns of the table");
        crate::rules::create::constraint_columns(&columns, &constraints)?;
        if let Some(c) = enums.keys().find(|c| !columns.iter().any(|(n, t)| n == *c && t == "Utf8")) {
            bail!("{c}: an enum column holds text (a column of the table, of type VARCHAR)");
        }
        let holds = |t: &str| crate::column_types::stored(t).map_or_else(|| "Utf8".to_string(), |s| crate::answer::type_name(&s)); // (INET: its bytes)
        // (a moment's column is planned as its plain type)
        let moment = |t: &str, ty: &str| crate::type_names::places(t).is_some_and(|(word, _)| crate::answer::dtype(ty).is_ok_and(|ty| crate::type_names::moment(&ty) == Some(word)));
        if let Some((c, t)) = sql_types.iter().find(|(c, t)| !crate::rules::typed::held(t) || !columns.iter().any(|(n, ty)| n == *c && (moment(t, ty) || *ty == holds(t)))) {
            if crate::type_names::places(t).is_some() {
                bail!("{c} {t}: a TIMESTAMP(p), TIMESTAMPTZ(p) or TIME(p) column is a column of the table of its plain type, and its values are rounded to p digits");
            }
            bail!("{c} {t}: a uuid, JSON or VARCHAR(n) column holds text, an INET its address and a FILE its parts (a column of the table, of type {})", holds(t));
        }
        for (c, expr) in &defaults {
            ensure!(!identity.contains_key(c), "{c} is an identity column: its values come from its sequence, not a DEFAULT");
            crate::seq::named_exist(lake, expr).await?; // (DEFAULT nextval('s'): s is there)
        }
        crate::rules::create::identity_types(&columns, &identity)?;
        crate::defaults::definition(&columns, &defaults, &checks).await?; // (a DEFAULT, a CHECK: as a temporary table's are)
        crate::rules::create::rules_of(name, &columns, &checks, &constraints, &mut expect, !key.is_empty())?; // (its checks that keep or leave out a row: the one place they are checked)
        Ok((retention, columns, ttl, file_format))
    }
    .await
    .map_err(definition)?;
    let plain = identity.is_empty() && key.is_empty() && constraints.is_empty() && expect.is_empty() && partition.as_ref().is_none_or(|p| p.is_empty()) && table_format.is_none(); // (`defer`'s)
    // (a key's columns are NOT NULL too: a row with no key has nothing to be found by)
    let not_null: Vec<String> = columns.iter().map(|(c, _)| c).filter(|c| crate::rules::create::required(c.as_str(), &not_null, &key, &identity)).cloned().collect();
    let mut defaulted = publish.is_none(); // (a new table published as the node's --publish says)
    let file_format = file_format.map(crate::file_formats::recorded); // (its entry's: none for Parquet)
    if file_format.as_ref().is_some_and(|f| !f.is_empty()) {
        crate::format::require(lake, crate::format::FORMATS, "a table's files in another format than Parquet").await?;
    }
    if !expect.is_empty() {
        crate::format::require(lake, crate::rules::whole::format(&expect), "a table's EXPECT or ON VIOLATION DROP ROW checks").await?; // (an older node would write past them)
    }
    let there = match dropped {
        true => None,
        false => lake.cat.get::<TableMeta>(&table_key(name)).await?,
    };
    let fresh = there.is_none();
    let mut meta = match there {
        // (A new table reads the log from now on: a table of this name dropped earlier left rows
        // in segments that aren't expired yet.)
        None => {
            crate::ddl::unclaimed(lake, owner).await?;
            // (its FOREIGN KEYs' parents found, and each link its id, before anything is made for it: `constraints::link_to`)
            let mut own = TableMeta::made(crate::store::Made { columns: columns.clone(), enums: enums.clone(), sql_types: sql_types.clone(), ..Default::default() });
            (own.key, own.constraints, own.ttl, own.merge) = (key.clone(), constraints.clone(), ttl.clone(), merge.clone());
            for c in constraints.iter_mut() {
                if c.name.is_empty() {
                    crate::constraints::unique_named(lake, owner, &own, c, false, &Default::default()).await?; // (one of a table it is LIKE: `Carried::unique`)
                    own.constraints.push(c.clone());
                }
                crate::constraints::link_to(lake, owner, &own, c).await.map_err(definition)?;
                crate::over::planned(&own, c).map_err(definition)?; // (a table made again with a column of another type)
                c.held.unproven = false; // (a new table's rows all meet it: nothing is NOT VALID in a CREATE)
                // (a transaction's table names itself by its hidden name, so its link follows each name it is given: `ddl::follow`)
                if let Some((parent, _)) = c.references.as_mut().filter(|(p, _)| p == owner && c.on.is_some() && crate::sys::staged_in_txn(name, made_by.as_deref())) {
                    *parent = name.to_string();
                }
            }
            if constraints.iter().any(|c| c.on.is_some()) {
                crate::constraints::links_format(lake, constraints.iter().any(|c| c.is_held_link())).await?; // (an older node would write past them)
            }
            crate::over::format(lake, &constraints).await?;
            // (a renamed table may still have this name's folder; a staged table's folder is its table's name, unless taken)
            // (a staged table replacing a live one takes that table's folder: its new files go beside the old one's (uuid
            // names), so the published copies stay where other engines read them)
            // (a transaction's staged table (`sys::staged_in_txn`) takes a folder of its own: the name's table may be one it
            // dropped or renamed, and lives on, UNDROP's or under its new name)
            let live = match owner != name.as_str() && !crate::sys::staged_in_txn(name, made_by.as_deref()) {
                true => lake.cat.get::<TableMeta>(&table_key(owner)).await?,
                false => None,
            };
            let folder = match &live {
                Some(old) => Some(old.folder(owner).to_string()),
                None => new_folder(lake, name).await?,
            };
            let mut identity = identity;
            for (c, i) in identity.iter_mut() {
                if !i.sequence.is_empty() {
                    // (a rewrite's staged table numbers on by the sequence its table's column counts in, `replace::add_key`: its rows
                    // keep their numbers and the next is that sequence's next. Only a staged table names one, and only that column's, by
                    // the table's entry: the sequence keeps the names its table and column had when it was made, renamed since or not)
                    let counts = live.as_ref().is_some_and(|m| m.logical_ref().star_cols().any(|k| k.name == *c && k.identity.as_ref().is_some_and(|its| its.sequence == i.sequence)));
                    ensure!(counts, "{c}: its sequence {} is not {owner}.{c}'s", i.sequence);
                    defaults.insert(c.clone(), crate::rules::create::identity_default(&i.sequence));
                    continue;
                }
                let t = &columns.iter().find(|(n, _)| n == c).expect("a column").1;
                let as_type = match t.as_str() { "Int16" => "smallint", "Int32" => "integer", _ => "bigint" };
                i.sequence = crate::seq::owned(lake, owner, c, None, [vec![crate::seq::Opt::As(as_type.into())], i.declared.clone()].concat()).await?;
                defaults.insert(c.clone(), crate::rules::create::identity_default(&i.sequence));
            }
            { let mut entry = TableMeta::made(crate::store::Made { columns, not_null, defaults, identity, enums, sql_types, ..Default::default() }); entry.key = key; entry.key_name = key_name; entry.merge = merge; entry.publish = publish.unwrap_or_else(default_publish); entry.cluster = cluster.unwrap_or_default(); entry.ttl = ttl; entry.partition = partition.filter(|p| !p.is_empty()).map(|p| crate::partition::renamed(&p, |c| c.to_string())); entry.order = order; entry.checks = checks; entry.expect = expect; entry.constraints = constraints; entry.folder = folder; entry.starts_at(lake.visible(), crate::log::now_ms()); entry.marks = Some(crate::log::new_marks()); entry.made_by = made_by; entry.ids = true; entry.struct_ids = true; entry.properties = properties.unwrap_or_default(); entry.retention_secs = retention; entry.file_format = file_format.unwrap_or_default(); entry.past_from = crate::tier::past_from_making(lake, &entry).await; entry }
        }
        Some(mut m) => {
            if let Some(f) = m.kept_by() {
                if made_by.is_some() && m.made_by == made_by {
                    return Ok(made_before(&m));
                }
                return Err(TableMeta::kept_elsewhere(name, f, "its definition is Iceberg's: ALTER, SET and a CREATE sent again would change only Pondra's record"));
            }
            // (a CREATE TABLE … AS SELECT's definition is sent again only under the job that made the table: the same
            // statement's re-send falls through to the logic below, another's is refused while the table is there)
            if made_by.is_some() && m.made_by != made_by {
                return Err(already(name));
            }
            defaulted = false;
            // (the spec names columns as SQL does; the table keeps its stored names: ADR-022)
            let l = m.logical();
            // (ALTER TABLE … SET (partition_by = …): files from now on are split by the new spec, and the ones before keep
            // theirs, by its id, `TableMeta::spec_of`; '' for none)
            let partition = partition.map(|p| crate::partition::renamed(&p, |c| c.to_string())).map(|p| (!p.is_empty()).then_some(p));
            let respec = partition.as_ref().is_some_and(|p| *p != m.sql_partition()); // (both as `renamed` writes them)
            if respec {
                if !m.key.is_empty() {
                    return Err(crate::codes::coded("0A000", format!("{name} has a key: its partition_by can't change (an append table's can), since its newer rows shadow older ones file by file")));
                }
                crate::format::require(lake, crate::format::SPECS, "a table's partition_by changed").await?;
            }
            // Sent again: columns may only grow at the end (ALTER TABLE … ADD COLUMN; a re-sent
            // original definition is fine), and `publish` may change.
            let (old, new) = (l.columns().len(), columns.len());
            ensure!(columns[..new.min(old)].iter().map(|(c, t)| (c.as_str(), t.as_str())).eq(l.columns().take(new.min(old))), "{name} exists with other columns (only new ones can be added, at the end)");
            let republish = publish.as_ref().is_some_and(|p| *p != m.publish);
            // (Delta and Iceberg name a table's files under its folder; a clone lists others': ADR-043)
            ensure!(!republish || m.shares.is_empty() || publish.as_ref().is_some_and(|p| p.is_empty()), "{name} is a clone, whose files are partly another table's: it can't be published (CREATE TABLE … AS SELECT * FROM {name} copies it)");
            if publish.iter().flatten().any(|f| !m.publish.contains(f)) {
                crate::ddl::publishes_alone(lake, name, m.folder(name), &[name]).await?;
            }
            let (recluster, rettl, reorder) = (cluster.as_ref().is_some_and(|c| *c != l.cluster), ttl.is_some() && ttl != l.ttl, order.is_some() && order != l.order);
            if rettl && m.kept_for.is_some() {
                return Err(crate::codes::coded("0A000", format!("{name}: a TTL takes rows away without asking who names them, and a FOREIGN KEY that Pondra enforces names this table: DELETE FROM {name} the old rows, or make the key NOT ENFORCED")));
            }
            let reprop = properties.as_ref().is_some_and(|p| *p != m.properties);
            let reretain = retention.is_some() && retention != m.retention_secs;
            let renamed = !key_name.is_empty() && !m.key.is_empty() && key_name != m.key_name; // (CREATE OR ALTER TABLE gives its key a name)
            let reformat = file_format.as_ref().is_some_and(|f| *f != m.file_format); // (files from now on: the ones before keep theirs)
            // (taken off, where the table has it: its default from now on, `alter_spec`)
            let off = |k: &str| off.iter().any(|o| o == k);
            let (ttl_off, order_off, retention_off, format_off) = (off("ttl") && m.ttl.is_some(), off("order_by") && m.order.is_some(), off("retention") && m.retention_secs.is_some(), off("file_format") && !m.file_format.is_empty());
            if new <= old && !republish && !recluster && !rettl && !reorder && !reprop && !reretain && !respec && !reformat && !renamed && !(ttl_off || order_off || retention_off || format_off) && shown.is_none() {
                return Ok(if by_job { made_before(&m) } else { Def::Made(j!({"table": name, "publish": m.publish})) });
            }
            if (reorder || order_off) && holds_rows(lake, name).await? {
                // (a keyed table's SEQUENCE BY says which of a key's rows is current: changed, rows written before would change)
                return Err(crate::codes::coded("0A000", format!("{name} has rows, and its SEQUENCE BY says which of a key's rows is current: changing it would change rows already written. CREATE OR REPLACE TABLE {name} … with the new one, or a copy (CREATE TABLE … SEQUENCE BY … AS SELECT * FROM {name})")));
            }
            let mut companion = vec![];
            if new > old {
                if let Some(c) = columns[old..].iter().map(|(c, _)| c).find(|c| not_null.contains(c) && !key.contains(c) || defaults.contains_key(*c) || identity.contains_key(*c)) {
                    bail!("{name}.{c}: a definition sent again adds a column of its type alone, no NOT NULL, identity or DEFAULT, since the rows already there have no value for it (ALTER TABLE {name} ADD COLUMN {c} … gives them one)");
                }
                companion = added_columns(lake, name, &mut m, &columns[old..], &sql_types, &enums).await?; // (its `$deleted` entry: in the same commit)
            }
            let added: Vec<String> = columns[old.min(new)..].iter().map(|(c, _)| c.clone()).collect();
            if shown.is_some() || !added.is_empty() {
                // (ADD COLUMN, at the end or `… AFTER b | FIRST`: what reads it by position keeps reading it as it did, in the same commit)
                let sql = shown.clone().unwrap_or_else(|| m.sql_names());
                let (shown, puts, readers) = shown_as_stored(lake, name, &m, &sql, &added).await?;
                m.set_order(shown);
                kept = (puts, readers);
            }
            kept.0.append(&mut companion);
            if rettl {
                crate::views::given_a_ttl(lake, name, &m, &mut kept.0).await?;
            }
            let stored = |c: &String| m.stored(c).unwrap_or(c).to_string();
            let cluster = cluster.map(|c| c.iter().map(stored).collect());
            let ttl = ttl.map(|(c, s)| (stored(&c), s));
            let order = order.map(|o| stored(&o));
            if let Some(p) = partition.filter(|_| respec) {
                let p = p.map(|p| crate::partition::renamed(&p, |c| stored(&c.to_string())));
                m.specs.insert(m.spec, m.partition.take().unwrap_or_default());
                (m.spec, m.partition) = (m.spec + 1, p);
            }
            if renamed {
                m.key_name = key_name;
            }
            m.cluster = cluster.unwrap_or(m.cluster);
            m.ttl = ttl.or(m.ttl);
            m.order = order.or(m.order);
            m.properties = properties.unwrap_or(m.properties);
            m.retention_secs = retention.or(m.retention_secs);
            m.file_format = file_format.unwrap_or(m.file_format);
            if reretain {
                crate::rejects::retain(lake, retention).await?; // (its dropped rows are held as long: `pondra.rejects`)
            }
            if ttl_off {
                m.ttl = None;
            }
            if (rettl || ttl_off || republish) && crate::tier::upsert(&m) {
                // (a keyed table with a ttl, or published, keeps no past, and one whose ttl or publishing goes keeps one from
                // its next round on, `tier::keeps_past`: until then, its merges would let versions go unkept)
                m.past_from = None;
            }
            if order_off {
                m.order = None;
            }
            if retention_off {
                m.retention_secs = None; // (7 days, the default)
                crate::rejects::retain(lake, None).await?;
            }
            if format_off {
                m.file_format = String::new(); // (Parquet for new files: the ones before keep theirs)
            }
            if let Some(publish) = publish.filter(|_| republish) {
                let dropped: Vec<String> = m.publish.iter().filter(|f| !publish.contains(f)).cloned().collect();
                m.publish = publish;
                for format in dropped {
                    crate::outside::unpublish(lake, name, &format).await?; // (no stale copy left for other engines)
                }
            }
            m
        }
    };
    let mut copy = None; // (a registered table's metadata copied, written just before its commit: `kept_registered`)
    if let (true, Some(f)) = (fresh, table_format.as_deref()) {
        match registered {
            Some(r) => copy = kept_registered(lake, name, &mut meta, f, r).await?,
            None => kept_first(lake, name, &mut meta, f).await?,
        }
        defaulted = false; // (another format keeps it: --publish doesn't reach it)
    }
    // (a format the table can't be published in: refused when asked for, or when a column added
    // to a published table has no type there; left out of the node's --publish with a notice)
    let notice = if defaulted { crate::outside::left_out(name, &meta) } else { None };
    if !defaulted {
        publishable(name, &meta)?;
    }
    meta.publish = meta.publish.iter().filter(|f| crate::outside::refused(&meta, f).is_none()).cloned().collect();
    let mut out = j!({"table": name, "publish": meta.publish});
    if by_job && !fresh {
        out["duplicate"] = true.into(); // (`made_before`: the node's `--publish` alone is new)
    }
    if let Some(n) = notice {
        out["notice"] = n.into();
    }
    let (mut puts, readers) = kept;
    if defer && fresh && plain && meta.publish.is_empty() && puts.is_empty() && readers.is_empty() {
        return Ok(Def::Later(name.clone(), Box::new(meta), out)); // (written with its files: `in_one_commit`)
    }
    if fresh {
        // (a CREATE TABLE … AS whose rows are in already, in a table let go since: made ahead of them, this one would stay empty.
        // One made with its rows, returned above, is asked as they are written: `write_files_as`)
        if let Some(job) = meta.made_by.as_deref().filter(|_| fills) {
            ensure!(!wrote(lake, job).await?, rows_let_go(name));
        }
        // (where its checks' and links' findings go: made with it)
        let rules = meta.to_rules()?;
        let found: Vec<crate::rules::Expect> = meta.expect.iter().cloned().chain(rules.links.iter().map(|l| l.rule.clone())).collect();
        puts.extend(crate::views::checked_tables(lake, &found, meta.retention_secs, Some(&rules.schema)).await?);
    }
    // (the tables its enforced FOREIGN KEYs name say so in this commit, their appends held to its end: `links::marked`)
    let mut _held = None;
    if fresh {
        let (more, held) = Box::pin(crate::links::marked(lake, name, &mut meta, None)).await?;
        puts.extend(more);
        _held = held;
    }
    puts.push((table_key(name), json(&meta)));
    if let Some((path, bytes)) = &copy {
        lake.put(path, bytes.clone()).await?;
    }
    let released = match meta.registered {
        true => vec![crate::ddl::released_key(meta.folder(name))], // (a folder its DROP handed back is taken again: `kept_registered`)
        false => vec![],
    };
    if let Err(e) = lake.cat.commit(puts, &released).await {
        if let Some((path, _)) = &copy {
            // (named by nothing once the table wasn't made; a commit's error can be unsure, its entry landed, so not while it names the copy)
            let named = lake.cat.get::<TableMeta>(&table_key(name)).await.ok().flatten().is_some_and(|m| m.ext.as_ref().is_some_and(|e| e.urls.first() == Some(path)));
            if !named {
                lake.delete(path).await;
            }
        }
        return Err(e);
    }
    if fresh && meta.kept_by().is_some() {
        crate::table_formats::hint_own(lake, name); // (its first metadata is named now: `kept_first`, `kept_registered`)
    }
    landed("telling the other engines that read it", published(lake, &meta, &readers).await); // (an empty table is there for other engines at once: they may append to it, ADR-028)
    if !readers.is_empty() {
        out["readers"] = j!(readers);
    }
    Ok(Def::Made(out))
}

/// A new table `format` keeps (I9c): its first metadata (`TableFormat::first`), written before its entry points at it, the lake
/// raised first (`format::OWN_TABLES`) once the format took its columns; it is published in nothing of Pondra's.
async fn kept_first(lake: &Lake, name: &str, meta: &mut TableMeta, format: &str) -> Result<()> {
    let Some(first) = crate::table_formats::named(format).and_then(|f| f.first) else {
        return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} … USING {format}: this build makes no table {format} keeps")));
    };
    if let Some(what) = column_not_taken(meta) {
        return Err(TableMeta::kept_elsewhere(name, format, &what));
    }
    meta.publish.clear();
    let (path, bytes) = first(lake, name, meta)?;
    own_tables(lake).await?;
    lake.put(&path, bytes).await?;
    meta.ext = Some(crate::table_record::Spec { format: format.into(), urls: vec![path], options: Default::default() });
    Ok(())
}

/// The metadata file a new table is made on (C2: `CREATE TABLE t USING iceberg FROM '…'`, which the REST door's register runs), checked
/// where the statement is planned, outside the lake's lock, by the format that keeps the table (`TableFormat::registered`): the table
/// names that format (USING), and no columns or query of its own. Its definition carries the check to the leader (`confirmed`).
async fn registration(c: &ast::CreateTable, from: &Lake) -> Result<crate::table_formats::Registered> {
    let name = object(&c.name);
    let d = crate::rules::create::declared(c)?;
    let given = d.options.get("metadata_file").cloned().unwrap_or_default();
    let format = d.options.get("table_format").map(|f| crate::set::table_format_named(f)).transpose()?.filter(|f| f != "pondra");
    let Some(format) = format else {
        return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} FROM '{given}': a table made on another engine's metadata is kept by that engine's format: CREATE TABLE {name} USING iceberg FROM '…'")));
    };
    if !c.columns.is_empty() || c.query.is_some() || c.like.is_some() {
        return Err(crate::codes::coded("42601", format!("CREATE TABLE {name} USING {format} FROM '…' takes its columns from that file: name none")));
    }
    let Some(registered) = crate::table_formats::named(&format).and_then(|f| f.registered) else {
        return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} USING {format} FROM '…': this build makes no {format} table on another engine's files")));
    };
    let (other, _) = crate::ddl::resolve(from, &name).await?;
    registered(&other.unwrap_or_else(|| from.arc()), &name, &given).await
}

/// Leader: a registered table's check as its definition carries it (`registration`'s), taken once its file is read again and found the
/// same (its hash; else 40001: run it again, and it is checked anew), under the lake's lock. Its file and pointer in its folder, and its
/// columns the check's, whoever sent it. The file's bytes, for its copy (`kept_registered`).
async fn confirmed(lake: &Lake, name: &str, format: Option<&str>, r: crate::table_formats::Registered, columns: &[(String, String)]) -> Result<(crate::table_formats::Registered, Bytes)> {
    ensure!(format.is_some() && r.in_its_folder() && r.columns == columns, "{name}: a registered table's definition names its format, its folder's metadata files and its file's columns");
    let bytes = match lake.object(&r.file).await {
        Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::NotFound { .. })) => {
            return Err(crate::codes::coded("40001", format!("CREATE TABLE {name} … FROM '{}': the file went while it was registered: run it again", r.file)));
        }
        b => b?,
    };
    if crate::text::hex(&crate::text::sha256(&bytes)) != r.hash {
        return Err(crate::codes::coded("40001", format!("CREATE TABLE {name} … FROM '{}': the file changed while it was registered: run it again", r.file)));
    }
    Ok((r, bytes))
}

/// A new table made on another engine's metadata file (C2, `confirmed`'s): its entry points at that file (or its copy) and keeps that
/// folder, which no other table may have (a live one's, a clone's source's, a dropped one kept to be undropped: `ddl::folder_used`), except one its
/// registered table's DROP handed back (`Use::Released`): taken again, its `rf/` record goes with the entry. The lake raised as for `kept_first`; published in nothing of Pondra's. The copy to write, if its pointer is one: the caller puts it just
/// before the entry's commit, and deletes it if that fails, so a refused register leaves no file behind.
async fn kept_registered(lake: &Lake, name: &str, meta: &mut TableMeta, format: &str, (r, bytes): (crate::table_formats::Registered, Bytes)) -> Result<Option<(String, Bytes)>> {
    if let Some((other, _)) = crate::ddl::folder_used(lake, &r.folder).await?.into_iter().find(|(_, how)| *how != crate::ddl::Use::Released) {
        return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} USING {format} FROM '…': its folder data/{}/ is {other}'s (a table's files are its own)", r.folder)));
    }
    meta.publish.clear();
    own_tables(lake).await?;
    let copy = (r.pointer != r.file).then(|| (r.pointer.clone(), bytes));
    meta.registered = true;
    meta.folder = Some(r.folder);
    meta.ext = Some(crate::table_record::Spec { format: format.into(), urls: vec![r.pointer], options: Default::default() });
    Ok(copy)
}

/// The lake raised to `format::OWN_TABLES` for a table another format keeps (I9c), 0A000 if it can't be (`raised`).
pub(crate) async fn own_tables(lake: &Lake) -> Result<()> {
    raised(lake, crate::format::OWN_TABLES, "a table another format keeps (CREATE TABLE … USING iceberg)", "make the first such table through the leader").await
}

/// The lake raised to format `to` for `what`, 0A000 if it can't be, from whichever member runs it: the writer raises it
/// (`format::require`); a follower (its catalog is read-only) only finds it raised, else `first` says what to run through the
/// leader. Own tables (`own_tables`) and their INSERTs in a transaction (`txn::own_kept`, `format::OWN_TXNS`).
pub(crate) async fn raised(lake: &Lake, to: u32, what: &str, first: &str) -> Result<()> {
    if lake.cat.is_writer() {
        return crate::format::require(lake, to, what).await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")));
    }
    match crate::format::of(&lake.cat).await?.format >= to {
        true => Ok(()),
        false => Err(crate::codes::coded("0A000", format!("{what} needs the lake at format {to}, which only its leader moves it to: {first}"))),
    }
}

/// A table's entry `meta` can be published in each format it asks for: refused (0A000) when one can't hold a column of it, as
/// a column added to a published table with no type there (not yet: a feature, not a fault).
fn publishable(name: &str, meta: &TableMeta) -> Result<()> {
    match meta.publish.iter().find_map(|f| crate::outside::refused(meta, f).map(|why| (f, why))) {
        Some((f, why)) => Err(crate::codes::coded("0A000", format!("{name} can't be published as {f}: {why}"))),
        None => Ok(()),
    }
}

/// Once a table's entry `meta` is written: other engines read it anew if it is published, or if what reads its columns by
/// position changed with it (`readers`). At once (`table_def_as`) and at a transaction's COMMIT (`txn::write_changes`).
pub(crate) async fn published(lake: &Lake, meta: &TableMeta, readers: &[String]) -> Result<()> {
    if !meta.publish.is_empty() || !readers.is_empty() {
        crate::outside::publish_all(lake).await?;
    }
    Ok(())
}

/// What follows a commit that is in (`doing`), and failed: said beside the statement's answer, which stays the commit's. (Told
/// as the statement's failure, a COMMIT, an ALTER or a DROP that is in was sent again, or given up.)
pub(crate) fn landed<T>(doing: &str, out: Result<T>) -> Option<T> {
    out.map_err(|e| {
        let words = format!("it is done, but {doing} failed: {e:#}");
        eprintln!("{words}");
        crate::routines::heard(crate::answer::Notice::warning(words));
    })
    .ok()
}

// ---------------------------------------------------------------- statements

/// A write statement. Tables are named as SQL resolves them (`object`): `t`, `schema.t` or
/// `lake.schema.t`, unquoted parts in lower case.
pub enum Stmt {
    Create(Box<ast::CreateTable>),                       // (with a query: CREATE TABLE … AS SELECT)
    Define(String, String),                              // table, its definition (CREATE TABLE … AS SELECT's first step)
    Insert(String, String),                              // table, the query giving the rows
    InsertInto(String, Vec<String>, String),             // INSERT INTO t (b, a) …: the columns it names (`whole_rows`)
    Update(String, Vec<(String, String)>, Option<String>), // table, column = expression, WHERE
    Delete(String, Option<String>),                      // table, WHERE
    Truncate(Vec<String>, Emptied),                      // TRUNCATE a, b, … [RESTART IDENTITY] [CASCADE]: each one's every row, as its DELETE (`truncate_each`)
    AddColumn(String, String, String, bool, Option<crate::ddl::Place>), // table, column, SQL type, IF NOT EXISTS, FIRST | AFTER b
    SetOptions(String, Vec<(String, String)>, bool),     // table, ALTER TABLE … SET (publish = 'delta', cluster_by = 'user', ttl = 'ts:3600'); the bool: TBLPROPERTIES (a key that isn't Pondra's is another engine's, kept)
    AddKey(String, Vec<String>, String, Option<crate::replace::Lost>), // table, ALTER TABLE … ADD [CONSTRAINT n] PRIMARY KEY (its columns), n (empty: none given), and the constraint dropped with it (`DROP CONSTRAINT m, ADD …`; no column: the table's own key, dropped alone): made again so (`replace::add_key`)
    AddFilled(String, Box<crate::ddl::Filled>, Option<crate::seq::Identity>, bool), // table, ADD COLUMN with a value for the rows there: NOT NULL, a DEFAULT, or an identity; IF NOT EXISTS (`replace::add_filled`)
    Retype(String, Box<crate::ddl::Retyped>),            // table, ALTER COLUMN … TYPE [USING expr] whose rows are written again (`replace::retyped`); the entry alone is `Ddl`, `entry_alone`
    Ddl(Vec<crate::ddl::Ddl>),                            // schemas, views, drops: the leader's (`ddl.rs`)
    Merge(Box<crate::change::Merge>),                     // MERGE INTO … (`change.rs`)
    Invalid(String),                                      // CREATE PROCEDURE or DROP MACRO, written wrong: why
    Refused(&'static str, String),                        // as Invalid, with the SQLSTATE its error gave (`codes::coded`): the answer names it
    CopyTo(String, String, std::collections::BTreeMap<String, String>), // COPY (query) TO 'url' (options): files outside the lake (`ext.rs`)
    CopyInto(String, crate::copy::Source, std::collections::BTreeMap<String, String>), // COPY INTO t FROM 'path' (options): each file loaded once a version (`copy.rs`)
    TempView(String, String, bool, bool),                  // CREATE [OR REPLACE] TEMP VIEW [IF NOT EXISTS] name AS query: the session's (`temp.rs`)
    TempSecret(String, std::collections::BTreeMap<String, String>, bool, bool), // CREATE [OR REPLACE] TEMPORARY SECRET [IF NOT EXISTS] name (…): the session's, in memory (`temp.rs`)
    TempRoutine(String, Box<crate::expander::Routine>, bool, bool), // CREATE [OR REPLACE] TEMP MACRO | FUNCTION [IF NOT EXISTS] name …: the session's (`temp.rs`)
    UndropFile(String),                                   // UNDROP FILE 'path': a deleted file back from its versions (`files::undrop`)
    Theirs,                                               // DataFusion's own statement, planned as a query is: a COPY its walk doesn't place (`ext::copy`); `parse` answers None for it
}

impl Stmt {
    /// A refusal of `e`'s words `said`: `Refused` with the SQLSTATE `e` gives (`codes::coded`, anywhere in its chain), else `Invalid`.
    pub(crate) fn of_error(e: &anyhow::Error, said: String) -> Stmt {
        match e.chain().find_map(|c| c.downcast_ref::<crate::codes::Coded>()) {
            Some(c) => Stmt::Refused(c.0, said),
            None => Stmt::Invalid(said),
        }
    }

    /// The kind an answer to this write says it was: Postgres's command tag words for it (`INSERT 0 3`, `UPDATE 2`,
    /// `SELECT 5` for a CREATE TABLE … AS, `CREATE VIEW`, `DROP TABLE`, `ALTER TABLE`: what clients show, and dbt logs).
    pub fn kind(&self, sql: &str) -> crate::answer::Kind {
        use crate::answer::Kind;
        let words: Vec<String> = first_word(sql).split_whitespace().take(6).map(|w| w.to_uppercase()).collect();
        match self {
            Stmt::Insert(..) | Stmt::InsertInto(..) => return Kind::new("INSERT"),
            Stmt::Update(..) => return Kind::new("UPDATE"),
            Stmt::Delete(..) if words.first().is_some_and(|w| w == "TRUNCATE") => return Kind::new("TRUNCATE TABLE"),
            Stmt::Delete(..) => return Kind::new("DELETE"),
            Stmt::Truncate(..) => return Kind::new("TRUNCATE TABLE"),
            Stmt::Merge(_) if words.first().is_some_and(|w| w == "MERGE") => return Kind::new("MERGE"),
            Stmt::Merge(_) if words.first().is_some_and(|w| w == "INSERT") => return Kind::new("INSERT"),
            Stmt::Merge(_) => return Kind::new(words.first().cloned().unwrap_or_default()),
            Stmt::Create(c) if c.query.is_some() => return Kind::new("SELECT"),
            _ => {}
        }
        let skip = ["OR", "REPLACE", "TEMP", "TEMPORARY", "UNLOGGED", "GLOBAL", "LOCAL", "UNIQUE", "IF", "NOT", "EXISTS"];
        match words.first().map(String::as_str) {
            Some(verb @ ("CREATE" | "DROP" | "ALTER")) => {
                let mut rest = words[1..].iter().filter(|w| !skip.contains(&w.as_str()));
                match rest.next().map(String::as_str) {
                    Some("MATERIALIZED") => Kind::new(format!("{verb} MATERIALIZED VIEW")),
                    Some(obj) => Kind::new(format!("{verb} {obj}")),
                    None => Kind::new(verb.to_string()),
                }
            }
            Some(w) => Kind::new(w.to_string()),
            None => Kind::new("OK"),
        }
    }

    /// The materialized view it makes, as it names it. None: any other statement.
    pub(crate) fn makes_view(&self) -> Option<String> {
        use crate::ddl::Ddl;
        let Stmt::Ddl(ds) = self else { return None };
        let [d] = &ds[..] else { return None };
        match d {
            Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => match &**then {
                Ddl::CreateMaterialized { name, .. } => Some(name.clone()),
                _ => None,
            },
            Ddl::CreateMaterialized { name, .. } => Some(name.clone()),
            _ => None,
        }
    }

    /// The table it writes.
    pub fn table(&self) -> String {
        match self {
            Stmt::Create(c) => object(&c.name),
            Stmt::Define(t, _) | Stmt::Insert(t, _) | Stmt::InsertInto(t, ..) | Stmt::Update(t, ..) | Stmt::Delete(t, _) | Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) | Stmt::CopyInto(t, ..) => t.clone(),
            Stmt::Ddl(_) | Stmt::Invalid(_) | Stmt::Refused(..) | Stmt::CopyTo(..) | Stmt::Theirs | Stmt::UndropFile(_) => String::new(),
            Stmt::TempView(v, ..) | Stmt::TempSecret(v, ..) | Stmt::TempRoutine(v, ..) => v.clone(),
            Stmt::Merge(m) => m.target.clone(),
            Stmt::Truncate(ts, _) => ts.first().cloned().unwrap_or_default(), // (the first: each is asked and written as its own, `truncate_each`)
        }
    }

    /// The tables the statement writes, changes or drops, as it names them, and whether it only does that: an UPDATE, a DELETE and a
    /// MERGE read theirs too. None where it does so to no table (a view's statement, a function's).
    pub(crate) fn wrote(&self) -> Option<(Vec<String>, bool)> {
        let tables = match self {
            Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Create(_) | Stmt::Define(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) | Stmt::CopyInto(..) => vec![self.table()],
            Stmt::AddColumn(..) | Stmt::AddFilled(..) | Stmt::AddKey(..) | Stmt::Retype(..) | Stmt::SetOptions(..) => vec![self.table()],
            Stmt::Truncate(tables, _) => tables.clone(),
            Stmt::Ddl(all) => all.iter().flat_map(crate::ddl::Ddl::tables).collect(),
            Stmt::CopyTo(..) | Stmt::Theirs | Stmt::UndropFile(_) | Stmt::TempView(..) | Stmt::TempSecret(..) | Stmt::TempRoutine(..) | Stmt::Invalid(_) | Stmt::Refused(..) => vec![],
        };
        (!tables.is_empty()).then(|| (tables, !matches!(self, Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_))))
    }

    /// An UPDATE, DELETE, MERGE or checked INSERT as SQL again, for the leader to carry out (`change.rs`).
    fn change_sql(&self) -> Option<String> {
        let w = |cond: &Option<String>| cond.as_ref().map(|c| format!(" WHERE {c}")).unwrap_or_default();
        match self {
            // (a DEFAULT is written bare: `(DEFAULT)` would be read as a column, `rows_sql` takes the word)
            Stmt::Update(t, set, cond) => Some(format!("UPDATE {} SET {}{}", sql_name(t), set.iter().map(|(c, e)| match crate::rules::rows::is_word(e) {
                true => format!("{} = DEFAULT", crate::text::quoted(c)),
                false => format!("{} = ({e})", crate::text::quoted(c)),
            }).collect::<Vec<_>>().join(", "), w(cond))),
            Stmt::Delete(t, cond) => Some(format!("DELETE FROM {}{}", sql_name(t), w(cond))),
            Stmt::Merge(m) => Some(m.sql.clone()),
            Stmt::Insert(t, query) => Some(format!("INSERT INTO {} {query}", sql_name(t))), // (its rows checked: `constraints.rs`)
            _ => None,
        }
    }

    /// The same statement writing `table` (a name resolved to one inside its lake).
    fn on(self, table: String) -> Stmt {
        match self {
            Stmt::Insert(_, q) => Stmt::Insert(table, q),
            Stmt::InsertInto(_, c, q) => Stmt::InsertInto(table, c, q),
            Stmt::AddKey(_, key, named, gone) => Stmt::AddKey(table, key, named, gone),
            Stmt::AddFilled(_, f, identity, i) => Stmt::AddFilled(table, f, identity, i),
            Stmt::Retype(_, r) => Stmt::Retype(table, r),
            Stmt::Update(_, set, w) => Stmt::Update(table, set, w),
            Stmt::Delete(_, w) => Stmt::Delete(table, w),
            Stmt::AddColumn(_, c, ty, i, place) => Stmt::AddColumn(table, c, ty, i, place),
            Stmt::SetOptions(_, o, tblprops) => Stmt::SetOptions(table, o, tblprops),
            Stmt::Define(_, spec) => Stmt::Define(table, spec),
            Stmt::Merge(mut m) => {
                m.target = table;
                Stmt::Merge(m)
            }
            s => s,
        }
    }
}

/// A view's query with its column list (`CREATE VIEW v (a, b) AS …`, TPC-H q15's form) given to
/// its outputs: the select list's items renamed, so a materialized view keeps the shape `views.rs`
/// reads; a query whose outputs can't be renamed one by one (`*`, `VALUES`) is put in a subquery
/// named so (DataFusion then says when the counts differ).
fn view_sql(v: &ast::CreateView) -> String {
    let names: Vec<ast::Ident> = v.columns.iter().map(|c| c.name.clone()).collect();
    if names.is_empty() {
        return crate::text::print(&*v.query);
    }
    let mut q = (*v.query).clone();
    if renamed(&mut q.body, &names) {
        return crate::text::print(&q);
    }
    let names = names.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(", ");
    format!("SELECT * FROM ({}) AS pondra_view ({names})", crate::text::print(&*v.query))
}

/// A query's outputs renamed in place (a set operation's are its first branch's), if each is one.
fn renamed(body: &mut ast::SetExpr, names: &[ast::Ident]) -> bool {
    use ast::SelectItem::{ExprWithAlias, UnnamedExpr};
    match body {
        ast::SetExpr::Select(s) if s.projection.len() == names.len() && s.projection.iter().all(|i| matches!(i, UnnamedExpr(_) | ExprWithAlias { .. })) => {
            let items = std::mem::take(&mut s.projection).into_iter().zip(names).map(|(i, n)| match i {
                UnnamedExpr(expr) | ExprWithAlias { expr, .. } => ExprWithAlias { expr, alias: n.clone() },
                other => other,
            });
            s.projection = items.collect();
            true
        }
        ast::SetExpr::SetOperation { left, .. } => renamed(left, names),
        ast::SetExpr::Query(q) => renamed(&mut q.body, names),
        _ => false,
    }
}

/// A partition clause as `partition_by` writes it: `ts`, `day(ts)`. Spark's and Iceberg's
/// `days(ts)`, BigQuery's `DATE(ts)` and `TIMESTAMP_TRUNC(ts, DAY)`, `ts::DATE` and `date_trunc('day', ts)`
/// are the same partitions.
pub fn partition_text(e: &ast::Expr) -> String {
    let column = |e: &ast::Expr| match e {
        ast::Expr::Identifier(i) => crate::objects::ident(&ident(i)), // (SQL's name, quoted where it needs: `partition::field` reads it back)
        e => crate::text::print(e),
    };
    if let ast::Expr::Cast { expr, data_type: ast::DataType::Date, .. } = e {
        return format!("day({})", column(expr)); // (`ts::DATE`, and `DATE(ts)` as the front has made it)
    }
    let ast::Expr::Function(f) = e else { return column(e) };
    let ast::FunctionArguments::List(l) = &f.args else { return crate::text::print(e) };
    let args: Vec<&ast::Expr> = l.args.iter().filter_map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }).collect();
    let name = object(&f.name);
    let (unit, col) = match (name.as_str(), &args[..]) {
        ("date_trunc" | "timestamp_trunc" | "datetime_trunc", [a @ ast::Expr::Value(_), b]) => (option_text(a), *b),
        ("date_trunc" | "timestamp_trunc" | "datetime_trunc", [a, b]) => (crate::text::print(*b), *a),
        ("bucket", [n, c]) => return format!("bucket({}, {})", crate::text::print(*n), column(c)),
        // (`trunc`: what the front makes of a call of `truncate`, MySQL's name for it: `dialect_fns::call`)
        ("truncate" | "trunc", [n, c]) => return format!("truncate({}, {})", crate::text::print(*n), column(c)),
        (_, [a]) => (name.clone(), *a),
        _ => return crate::text::print(e),
    };
    let unit = unit.to_lowercase();
    format!("{}({})", match unit.trim_end_matches('s') { "date" => "day", u => u }, column(col))
}

/// The columns a `CLUSTER BY` names: `a, b` or `(a, b)`.
pub fn cluster_names(e: &ast::Expr) -> Vec<String> {
    match e {
        ast::Expr::Tuple(t) => t.iter().flat_map(cluster_names).collect(),
        ast::Expr::Nested(e) => cluster_names(e),
        ast::Expr::Identifier(i) => vec![ident(i)],
        e => vec![crate::text::print(e)],
    }
}

/// A table or view of this lake in SQL, each part quoted as it is (`text::sql_name`), and its schema said where the session has one
/// of its own by the name, which comes first (`temp::meant`): `public.t`.
pub fn sql_name(name: &str) -> String { crate::text::sql_name(&crate::temp::beside(name)) }

/// `d`, or with IF NOT EXISTS nothing when a `kind` of that name is there (`Ddl::Unless`).
pub fn unless(if_not_exists: bool, name: &str, kind: &str, d: crate::ddl::Ddl) -> crate::ddl::Ddl {
    match if_not_exists {
        true => crate::ddl::Ddl::Unless { name: name.to_string(), kind: kind.to_string(), then: Box::new(d) },
        false => d,
    }
}

/// What Postgres's policies (`CREATE POLICY`, `ALTER TABLE … ROW LEVEL SECURITY`) are told: a filter on rows is a grant's.
const ON_THE_GRANT: &str = "a filter on rows is kept on the grant here: GRANT SELECT ON t TO r WHERE …";

/// A merge's text as `parse` printed it: never empty, as only the arms that carry it have it printed (`parse`'s `text`).
fn printed(text: String) -> String {
    debug_assert!(!text.is_empty(), "a merge's statement printed");
    text
}

/// Postgres's `CREATE UNLOGGED TABLE …`, which the parser doesn't take, as the CREATE TABLE it is here: a table as any other,
/// its rows as safe. None: another CREATE.
pub(crate) fn logged(create: &str) -> Option<String> {
    static UNLOGGED: crate::text::Look = crate::text::Look::new(&["unlogged"], || regex::Regex::new(r"(?i)^(CREATE\s+)UNLOGGED\s+(TABLE\b)").expect("a regex"));
    let create = first_word(create);
    UNLOGGED.is_match(create).then(|| UNLOGGED.replace(create, "$1$2").into_owned())
}

/// What Postgres's `UPDATE t … FROM` and `DELETE FROM t … USING` read beside their table, as the one relation a MERGE reads:
/// several are joined as FROM joins them (`a, b`: each row of one with each of the other), in one relation's parentheses. SQL
/// Server's form, whose FROM lists the table that changes too (`UPDATE o SET … FROM orders AS o JOIN …`), is refused by name.
fn beside(target: &ast::TableFactor, from: &[ast::TableWithJoins], verb: &str) -> std::result::Result<ast::TableFactor, Stmt> {
    let relations = || from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)));
    if let ast::TableFactor::Table { name, alias: None, .. } = target {
        let changed = relations().find_map(|r| match r {
            ast::TableFactor::Table { name: table, alias: Some(a), .. } if object(name) == ident(&a.name) && object(table) != object(name) => Some(table),
            _ => None,
        });
        if let Some(table) = changed {
            return Err(Stmt::Refused("0A000", format!("{verb} {name} … {table} AS {name} is SQL Server's: write {verb} {}{table} AS {name}, and only the other tables after {}", if verb == "DELETE" { "FROM " } else { "" }, if verb == "DELETE" { "USING" } else { "SET … FROM" })));
        }
    }
    let nested = |t: ast::TableWithJoins| match t.joins.is_empty() {
        true => t.relation,
        false => ast::TableFactor::NestedJoin { table_with_joins: Box::new(t), alias: None },
    };
    let Some((first, rest)) = from.split_first() else { return Err(Stmt::Invalid(format!("{verb}: and which table does it read?"))) };
    let mut all = first.clone();
    all.joins.extend(rest.iter().map(|t| ast::Join { relation: nested(t.clone()), global: false, join_operator: ast::JoinOperator::CrossJoin(ast::JoinConstraint::None) }));
    Ok(nested(all))
}

/// A write statement, or None for a query.
pub fn parse(sql: &str) -> Option<Stmt> {
    use datafusion::sql::sqlparser::parser::Parser;
    use crate::ddl::{Change, Ddl};
    let where_ = |e: &Option<ast::Expr>| e.as_ref().map(crate::text::print);
    let alter = |a: &ast::AlterTable, c: &ast::Ident, change: Change| Stmt::Ddl(vec![Ddl::AlterColumn { table: object(&a.name), column: ident(c), change }]);
    let relation = |r: &ast::TableFactor| match r {
        ast::TableFactor::Table { name, .. } => Some(object(name)),
        _ => None,
    };
    let sql = &*crate::text::uncommented(sql);
    let head = head(sql);
    // A query is a write only as `SELECT … INTO t` (below): one statement that can't say INTO is none, unparsed (a SELECT
    // goes past here on every door).
    if head == "select" && !sql.trim_end().trim_end_matches(';').contains(';') && !crate::text::contains_ci(sql, "into") {
        return None;
    }
    if let Some(s) = crate::extension::write(sql) {
        return Some(s); // (INSTALL name FROM a file or URL, and UNINSTALL: `extension.rs`)
    }
    if head == "alter" {
        if let Some(s) = crate::ddl::with_tail(sql) {
            return Some(s); // (ALTER TABLE | VIEW … RENAME TO … WITH (binding = …): `ddl::with_tail`, before the words below)
        }
    }
    if let Some(s) = crate::statements::matched(sql) {
        // (a statement by its words, the registry's statements section: an extension's, and the families of the core's PR 8
        // has moved, `core_statements.rs`; one its reader says is DataFusion's own, for DataFusion's planner)
        return (!matches!(s, Stmt::Theirs)).then_some(s);
    }
    // GRANT and REVOKE, read by each module whose grant it is until step 6 reads GRANT once: a share's (`shares.rs`) before
    // the rest (`users.rs`).
    let grant = matches!(head.as_str(), "grant" | "revoke");
    if let Some(s) = grant.then(|| crate::shares::statement(sql)).flatten() {
        return Some(s);
    }
    if let Some(s) = grant.then(|| crate::users::statement(sql)).flatten() {
        return Some(s);
    }
    if let Some(s) = (head == "alter").then(|| crate::seq::added(sql)).flatten() {
        return Some(s);
    }
    if let Some(sql) = (head == "create").then(|| logged(sql)).flatten() {
        return parse(&sql);
    }
    if let Some(sql) = matches!(head.as_str(), "create" | "alter").then(|| crate::seq::in_order(sql)).flatten() {
        return parse(&sql); // (an identity's options as the parser takes them)
    }
    // ALTER TABLE t ALTER CONSTRAINT k …, which the parser doesn't take either (`constraints::altered`), read before the rest
    if head == "alter" {
        if let Some(s) = crate::constraints::altered(sql) {
            return Some(s);
        }
    }
    // ALTER VIEW … ADD | DROP CONSTRAINT (ADR-065 §2), which the parser doesn't take. (A view's clauses that it doesn't take
    // either, its list's facts and checks, SCHEDULE or AFTER, and EMIT FINAL, are a hook's: `view_clauses.rs`)
    if let Some(s) = crate::facts::parse(sql) {
        return Some(s);
    }
    // CREATE TABLE t (…, EXPECT (…), CHECK (…) ON VIOLATION DROP ROW) and ALTER TABLE t ADD …: a table's checks that keep or
    // leave out a row (step 9 Q1a), which the parser doesn't take: carried on the parsed statement (`rules::create::carry`)
    use crate::rules::create::Listed;
    match crate::rules::create::listed(sql) {
        Ok(Some(Listed::Text(rest, expect, links))) => {
            return Some(match parse(&rest) {
                Some(Stmt::Create(mut c)) => {
                    crate::rules::create::carry(&mut c, &crate::rules::create::Carried { expect, links, ..Default::default() });
                    Stmt::Create(c)
                }
                // (ALTER TABLE … ADD … FOREIGN KEY … ON VIOLATION …: the one constraint the change adds, told what it does)
                Some(Stmt::Ddl(mut d)) if expect.is_empty() && links.len() == 1 => {
                    let one = match d.as_mut_slice() {
                        [Ddl::Constraint { change: crate::constraints::Change::Add(k, _), .. }] if k.kind == crate::constraints::Kind::ForeignKey => {
                            k.on = Some(links[0].1);
                            true
                        }
                        _ => false,
                    };
                    match one {
                        true => Stmt::Ddl(d),
                        false => Stmt::Invalid("ALTER TABLE t ADD … ON VIOLATION …: a FOREIGN KEY said NOT ENFORCED".into()),
                    }
                }
                Some(other) if expect.is_empty() && links.is_empty() => other, // (ALTER TABLE … ADD CHECK (…) ON VIOLATION FAIL: a plain CHECK)
                Some(refused @ (Stmt::Invalid(_) | Stmt::Refused(..))) => refused,
                _ => Stmt::Invalid("a table's EXPECT (…) and CHECK (…) ON VIOLATION DROP ROW are written in its CREATE TABLE t (…) list, or added by ALTER TABLE t ADD".into()), // (never dropped unread)
            });
        }
        Ok(Some(Listed::Add { table, rule })) => {
            let named = Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(&table).and_then(|mut p| p.parse_object_name(false));
            return Some(match named {
                Ok(name) => Stmt::Ddl(vec![Ddl::Constraint { table: object(&name), change: crate::constraints::Change::AddRule(rule) }]),
                Err(e) => Stmt::Invalid(format!("ALTER TABLE {table}: {e}")),
            });
        }
        Ok(None) => {}
        Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
    }
    if head == "undrop" {
        return Some(undrop(first_word(sql)));
    }
    // DuckDB's CREATE MACRO … IF NOT EXISTS (the parser takes only OR REPLACE): read without it, kept unless one is there.
    static MACRO_QUIET: crate::text::Look = crate::text::Look::new(&["macro"], || regex::Regex::new(r"(?is)^(\s*CREATE\s+(OR\s+REPLACE\s+)?(TEMP\s+|TEMPORARY\s+)?MACRO\s+)IF\s+NOT\s+EXISTS\s+").expect("a regex"));
    if let Some(c) = (head == "create").then(|| MACRO_QUIET.captures(first_word(sql))).flatten() {
        if c.get(2).is_some() {
            return Some(Stmt::Invalid("CREATE OR REPLACE MACRO … IF NOT EXISTS: one or the other".into()));
        }
        return Some(match parse(&MACRO_QUIET.replace(first_word(sql), "$1")) {
            Some(Stmt::Ddl(d)) => Stmt::Ddl(d.into_iter().map(|d| match &d {
                Ddl::CreateRoutine { name, .. } => {
                    let name = name.clone();
                    unless(true, &name, "routine", d)
                }
                _ => d,
            }).collect()),
            Some(Stmt::TempRoutine(name, r, replace, _)) => Stmt::TempRoutine(name, r, replace, true),
            other => other?,
        });
    }
    // A table's layout as clauses (`PARTITION BY day(ts)`, `TTL ts + INTERVAL '1 hour'`, …): read as its options.
    let laid = if matches!(head.as_str(), "create" | "alter") { crate::layout::clauses(sql) } else { Ok(std::borrow::Cow::Borrowed(sql)) };
    let sql = &match laid {
        Ok(sql) => sql,
        Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
    };
    let parsed = crate::parsed::read(sql); // (as the front reads it, parsed once for its looks, `parsed.rs`)
    let parsed = match parsed {
        Ok(mut s) => s.pop()?,
        Err(_) => return crate::view_clauses::refused(sql).map(|e| Stmt::of_error(&e, format!("{e:#}"))),
    };
    // (`SET (a, b) = …` as one assignment a column, and a word no path does refused by name: before anything reads it)
    let mut parsed = parsed;
    // (nor is a table or a view made of a list that names a column twice, given with an AS or not: `friendly::names_twice`)
    let twice = |s: &Statement| if matches!(s, Statement::CreateTable(_) | Statement::CreateView(_)) { crate::friendly::names_twice(s) } else { Ok(()) };
    if let Err(e) = crate::rules::said::set_apart(&mut parsed).and_then(|()| crate::rules::said::unread(&parsed)).and_then(|()| twice(&parsed)) {
        return Some(Stmt::of_error(&e, format!("{e:#}")));
    }
    // (the statement's print, which only an upsert's change, an UPDATE … FROM's and a DELETE … USING's carry (`Merge::sql`, the
    // leader's text), and RETURNING's refusal names: a plain INSERT's or UPDATE's isn't printed for nothing, its VALUES and all.
    // `text::sql`: as the leader's parse reads it back, a value's `''` and `\'` too)
    let text = match &parsed {
        Statement::Insert(i) if i.returning.is_some() || i.or.is_some() || i.ignore || i.on.is_some() => crate::text::sql(&parsed),
        Statement::Update(u) if u.returning.is_some() || u.from.is_some() => crate::text::sql(&parsed),
        Statement::Delete(d) if d.returning.is_some() || d.using.is_some() => crate::text::sql(&parsed),
        _ => String::new(),
    };
    Some(match parsed {
        // A lake's tables keep their files in the lake: LOCATION and Hive's STORED AS were read and
        // dropped, and the table made in the lake as if they weren't there.
        Statement::CreateTable(c) if c.location.is_some() || c.file_format.is_some() || c.hive_formats.as_ref().is_some_and(|h| h.location.is_some() || h.storage.is_some() || h.row_format.is_some() || h.serde_properties.is_some()) => {
            Stmt::Refused("0A000", "CREATE TABLE … LOCATION / STORED AS: a lake's tables keep their files in the lake; files elsewhere are CREATE EXTERNAL TABLE t … STORED AS PARQUET LOCATION '…' (a view of them), and a Delta or Iceberg table elsewhere is ATTACH 'url' AS name (TYPE delta | iceberg)".into())
        }
        // (the checks a table's words give ride on its options, `rules::create::carry`: never the statement's own)
        Statement::CreateTable(c) if crate::rules::create::carries(&c) => Stmt::Invalid(format!("CREATE TABLE … WITH ({} = …): a table's checks are written in its list: EXPECT (…), CHECK (…) ON VIOLATION DROP ROW", crate::rules::create::CARRIED)),
        // (`CREATE TRANSIENT TABLE c CLONE t`, as without the word: any other is refused before this, `said::made`)
        Statement::CreateTable(ast::CreateTable { name, clone: Some(from), if_not_exists, .. }) => {
            let name = object(&name);
            Stmt::Ddl(vec![unless(if_not_exists, &name, "relation", Ddl::Clone { name: name.clone(), from: object(&from) })])
        }
        Statement::CreateTable(c) => Stmt::Create(Box::new(c)),
        // What a write may say that Pondra doesn't do is refused by name, never read and dropped:
        // INSERT OVERWRITE appended, and RETURNING answered no rows.
        Statement::Insert(ast::Insert { overwrite: true, .. }) => Stmt::Refused("0A000", "INSERT OVERWRITE: write BEGIN; DELETE FROM t; INSERT INTO t …; COMMIT (one commit), or CREATE OR REPLACE TABLE t AS …".into()),
        // (the doors that answer rows take RETURNING before they get here: `returning.rs`)
        Statement::Insert(ast::Insert { returning: Some(_), .. }) | Statement::Update(ast::Update { returning: Some(_), .. }) | Statement::Delete(ast::Delete { returning: Some(_), .. }) => {
            debug_assert!(!text.is_empty(), "RETURNING's statement printed");
            Stmt::Invalid(format!("{} … RETURNING isn't supported here: send it to a node (Postgres, POST /sql, Flight SQL, MCP), or read the rows with a SELECT after it", first_word(&text).split_whitespace().next().unwrap_or("INSERT")))
        }
        // DuckDB's and SQLite's INSERT OR IGNORE and INSERT OR REPLACE, and MySQL's INSERT IGNORE:
        // ON CONFLICT DO NOTHING, and DO UPDATE of every column the rows give. (Read and then
        // dropped, OR IGNORE replaced a keyed table's row.)
        Statement::Insert(ast::Insert { table: ast::TableObject::TableName(t), source: Some(q), columns, or, ignore, on, .. }) if or.is_some() || ignore => {
            let update = match (or.unwrap_or(ast::SqliteOnConflict::Ignore), on) {
                (_, Some(_)) => return Some(Stmt::Invalid("INSERT OR … ON CONFLICT: one or the other".into())),
                (ast::SqliteOnConflict::Ignore, None) => None,
                (ast::SqliteOnConflict::Replace, None) => Some((vec![], None)), // (an empty SET: every column the rows give, `Upsert::merge`)
                (other, None) => return Some(Stmt::Invalid(format!("INSERT {other}: Pondra takes INSERT OR IGNORE and INSERT OR REPLACE, or ON CONFLICT (…) DO …"))),
            };
            let upsert = crate::change::Upsert { columns: columns.iter().map(object).collect(), rows: crate::rules::rows::constant_rows(&q), query: crate::text::print(&*q), on: vec![], constraint: None, update, parsed: q };
            Stmt::Merge(Box::new(crate::change::upsert_of(object(&t), upsert, printed(text))))
        }
        Statement::Insert(ast::Insert { table: ast::TableObject::TableName(t), source: Some(q), columns, on: Some(on), .. }) => match on {
            ast::OnInsert::OnConflict(oc) => {
                let (on, constraint) = match oc.conflict_target {
                    None => (vec![], None),
                    Some(ast::ConflictTarget::Columns(c)) => (c.iter().map(ident).collect(), None),
                    Some(ast::ConflictTarget::OnConstraint(n)) => (vec![], Some(object(&n))), // (its columns once the table is known: `Upsert::on`)
                };
                let update = match oc.action {
                    ast::OnConflictAction::DoNothing => None,
                    ast::OnConflictAction::DoUpdate(u) => Some((u.assignments.iter().map(|a| match &a.target {
                        ast::AssignmentTarget::ColumnName(c) => Some((c.0.last()?.as_ident().map(ident)?, crate::text::print(&a.value))),
                        _ => None,
                    }).collect::<Option<Vec<_>>>()?, u.selection.map(|w| crate::text::print(&w)))),
                };
                let upsert = crate::change::Upsert { columns: columns.iter().map(object).collect(), rows: crate::rules::rows::constant_rows(&q), query: crate::text::print(&*q), on, constraint, update, parsed: q };
                Stmt::Merge(Box::new(crate::change::upsert_of(object(&t), upsert, printed(text))))
            }
            _ => Stmt::Invalid("ON DUPLICATE KEY UPDATE is MySQL's: write INSERT … ON CONFLICT (…) DO UPDATE SET …, or MERGE".into()),
        },
        // (`DEFAULT VALUES` of a table whose columns the front doesn't know, another database's (`friendly::default_values`): one
        // DEFAULT, and every column after it left out, which takes its own)
        Statement::Insert(ast::Insert { table: ast::TableObject::TableName(t), source: None, assignments, or: None, ignore: false, on: None, format_clause: None, .. }) if assignments.is_empty() => Stmt::InsertInto(object(&t), vec![], "VALUES (DEFAULT)".into()),
        Statement::Insert(ast::Insert { table: ast::TableObject::TableName(t), source: Some(mut q), columns, .. }) => match (distinct_names(&mut q), columns.is_empty()).1 {
            true if crate::rules::rows::says_default(&q) => Stmt::InsertInto(object(&t), vec![], rows_text(q)),
            true => Stmt::Insert(object(&t), rows_text(q)),
            false => Stmt::InsertInto(object(&t), columns.iter().map(object).collect(), rows_text(q)),
        },
        Statement::Update(u) if u.from.is_some() => {
            let (Some(ast::UpdateTableFromKind::BeforeSet(f) | ast::UpdateTableFromKind::AfterSet(f)), true) = (&u.from, u.table.joins.is_empty()) else { return None };
            let set = u.assignments.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
            match beside(&u.table.relation, f, "UPDATE") {
                Ok(src) => Stmt::Merge(Box::new(crate::change::merge_from(&u.table.relation, &src, u.selection.as_ref(), &format!("UPDATE SET {set}"), false, printed(text))?)),
                Err(e) => e,
            }
        }
        Statement::Update(u) => {
            let set = u.assignments.iter().filter_map(|a| match &a.target {
                ast::AssignmentTarget::ColumnName(c) => Some((c.0.last()?.as_ident().map(ident)?, crate::text::print(&a.value))),
                _ => None,
            });
            Stmt::Update(relation(&u.table.relation)?, set.collect(), where_(&u.selection))
        }
        // (Postgres's filters on rows, its policies, are kept on the grant here: `GRANT … WHERE`, step 6 piece 5. A table no
        // grant filters is read whole by whoever may read it, so there is no switch to turn on)
        Statement::CreatePolicy(_) | Statement::AlterPolicy(_) | Statement::DropPolicy(_) => Stmt::Refused("0A000", ON_THE_GRANT.into()),
        Statement::AlterTable(a) if a.operations.iter().any(|o| {
            use ast::AlterTableOperation as O;
            matches!(o, O::EnableRowLevelSecurity | O::DisableRowLevelSecurity | O::ForceRowLevelSecurity | O::NoForceRowLevelSecurity)
        }) => Stmt::Refused("0A000", ON_THE_GRANT.into()),
        Statement::AlterTable(a) => match &a.operations[..] {
            [ast::AlterTableOperation::AddColumn { if_not_exists, column_def: c, column_position, .. }] => added(&a.name, c, *if_not_exists, column_position.as_ref().map(place)),
            // (renames, drops and types: the catalog's names change, the files never do: ADR-022)
            [ast::AlterTableOperation::RenameColumn { old_column_name: from, new_column_name: to }] => alter(&a, from, Change::Rename(ident(to))),
            [ast::AlterTableOperation::DropColumn { column_names, if_exists, .. }] => Stmt::Ddl(column_names.iter().map(|c| Ddl::AlterColumn { table: object(&a.name), column: ident(c), change: Change::Drop { if_exists: *if_exists } }).collect()),
            // (a type: its entry alone when the rows read as it, else written again: `entry_alone`, `replace::retyped`)
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::SetDataType { data_type, using, .. } }] => Stmt::Retype(
                object(&a.name),
                Box::new(crate::ddl::Retyped { column: ident(c), sql_type: data_type.to_string(), using: using.as_ref().map(|e| crate::text::print(e)) }),
            ),
            // (defaults and NOT NULL: `defaults.rs`; `SET DEFAULT NULL` is no default, as `DEFAULT NULL` in ADD COLUMN)
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::SetDefault { value } }] if crate::defaults::is_null(value) => alter(&a, c, Change::Default(None)),
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::SetDefault { value } }] => alter(&a, c, Change::Default(Some(crate::text::print(value)))),
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::DropDefault }] => alter(&a, c, Change::Default(None)),
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::SetNotNull }] => alter(&a, c, Change::NotNull(true)),
            [ast::AlterTableOperation::AlterColumn { column_name: c, op: ast::AlterColumnOperation::DropNotNull }] => alter(&a, c, Change::NotNull(false)),
            [ast::AlterTableOperation::RenameTable { table_name: ast::RenameTableNameKind::As(to) | ast::RenameTableNameKind::To(to) }] => {
                Stmt::Ddl(vec![Ddl::RenameTable { name: object(&a.name), to: object(to), stays: false, binding: None }])
            }
            [ast::AlterTableOperation::SwapWith { table_name }] => Stmt::Ddl(vec![Ddl::Swap { name: object(&a.name), with: object(table_name) }]),
            // Snowflake's and Databricks' `ALTER TABLE t CLUSTER BY (a, b)`: `SET (cluster_by = 'a, b')`.
            [ast::AlterTableOperation::ClusterBy { exprs }] => Stmt::SetOptions(object(&a.name), vec![("cluster_by".into(), crate::text::list_of(&exprs.iter().flat_map(cluster_names).collect::<Vec<_>>()))], false),
            // (an enforced PRIMARY KEY is how a table keeps its rows: the table is made again under it, `replace::add_key`, without the
            // constraint dropped beside it, `routines::alter_steps`)
            [gone @ .., ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::PrimaryKey(p), .. }] if key_added(gone, p).is_some() => {
                if let Err(e) = crate::rules::create::deferred(&p.characteristics) {
                    return Some(Stmt::of_error(&e, format!("{e:#}")));
                }
                match p.columns.iter().map(|i| match &i.column.expr { ast::Expr::Identifier(c) => Some(ident(c)), _ => None }).collect::<Option<Vec<_>>>() {
                    Some(key) if !key.is_empty() => Stmt::AddKey(object(&a.name), key, p.name.as_ref().map(ident).unwrap_or_default(), key_added(gone, p).flatten()),
                    _ => Stmt::Invalid("ADD PRIMARY KEY: a key is on columns, named".into()),
                }
            }
            [op @ (ast::AlterTableOperation::AddConstraint { .. } | ast::AlterTableOperation::ValidateConstraint { .. } | ast::AlterTableOperation::RenameConstraint { .. } | ast::AlterTableOperation::DropConstraint { .. })] => match crate::constraints::change(op, &object(&a.name)) {
                Some(Ok(change)) => Stmt::Ddl(vec![Ddl::Constraint { table: object(&a.name), change }]),
                Some(Err(e)) => Stmt::of_error(&e, format!("{e:#}")),
                None => return None,
            },
            // (a list that says what the table means: its label, synonyms, … (`about.rs`), beside its options)
            [ast::AlterTableOperation::SetOptionsParens { options }] if crate::about::says_meaning(options) => crate::about::table_set(object(&a.name), options),
            [ast::AlterTableOperation::SetOptionsParens { options }] => Stmt::SetOptions(object(&a.name), options.iter().map(|o| match o {
                ast::SqlOption::KeyValue { key, value } => Some(option(key, value)),
                _ => None,
            }).collect::<Option<_>>()?, false),
            // (Spark's and Hive's TBLPROPERTIES: a bag of properties, so another engine's key is kept whether it is dotted or not)
            [ast::AlterTableOperation::SetTblProperties { table_properties: options }] => Stmt::SetOptions(object(&a.name), options.iter().map(|o| match o {
                ast::SqlOption::KeyValue { key, value } => Some(option(key, value)),
                _ => None,
            }).collect::<Option<_>>()?, true),
            _ => return None,
        },
        Statement::Delete(d) => {
            let (ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t)) = &d.from;
            match &d.using {
                Some(using) => match beside(&t.first()?.relation, using, "DELETE") {
                    Ok(src) => Stmt::Merge(Box::new(crate::change::merge_from(&t.first()?.relation, &src, d.selection.as_ref(), "DELETE", true, printed(text))?)),
                    Err(e) => e,
                },
                None => Stmt::Delete(relation(&t.first()?.relation)?, where_(&d.selection)),
            }
        }
        // (every row of each, as its DELETE: `truncate_each`, which sends one table alone as its DELETE)
        Statement::Truncate(t) => Stmt::Truncate(t.table_names.iter().map(|n| object(&n.name)).collect(), Emptied::of(&t)),
        Statement::CreateSchema { schema_name: ast::SchemaName::Simple(n) | ast::SchemaName::NamedAuthorization(n, _), if_not_exists, with, .. } => {
            // (`WITH (default_table_format = …, default_file_format = …)`: the schema's defaults for a new table (`set::format_default`))
            let defaults = with.iter().flatten().map(|o| match o {
                ast::SqlOption::KeyValue { key, value } => {
                    let key = key.value.to_lowercase();
                    crate::set::format_default(&key, &option_text(value)).map(|v| (key, v))
                }
                _ => Err(crate::codes::coded("42601", "CREATE SCHEMA … WITH takes default_table_format and default_file_format")),
            }).collect::<anyhow::Result<std::collections::BTreeMap<String, String>>>();
            match defaults {
                Ok(defaults) => Stmt::Ddl(vec![Ddl::CreateSchema { name: object(&n), if_not_exists, defaults }]),
                Err(e) => Stmt::of_error(&e, format!("{e:#}")),
            }
        }
        Statement::Drop { object_type, if_exists, names, cascade, purge, .. } => Stmt::Ddl(names.iter().map(object).map(|name| match object_type {
            ast::ObjectType::Schema => Some(Ddl::DropSchema { name, if_exists, cascade }),
            ast::ObjectType::Table => Some(Ddl::DropTable { name, if_exists, purge, made_by: None }),
            ast::ObjectType::View | ast::ObjectType::MaterializedView => Some(Ddl::DropView { name, if_exists }),
            ast::ObjectType::Database => Some(Ddl::DropDatabase { name: name.to_lowercase(), if_exists, purge }),
            _ => None,
        }).collect::<Option<Vec<_>>>()?),
        Statement::CreateView(mut v) if v.materialized => {
            let clauses = match crate::view_clauses::taken(&mut v) { // (its key and checks, SCHEDULE or AFTER, EMIT FINAL)
                Ok(clauses) => clauses,
                Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
            };
            let mut options: std::collections::BTreeMap<String, String> = match &v.options {
                ast::CreateTableOptions::With(o) | ast::CreateTableOptions::Options(o) => o.iter().filter_map(|o| match o {
                    ast::SqlOption::KeyValue { key, value } => Some(option(key, value)),
                    _ => None,
                }).collect(),
                _ => Default::default(),
            };
            if let Err(e) = crate::views::retired(&options) {
                return Some(Stmt::of_error(&e, format!("{e:#}"))); // (an older option, with the form that took its place: M16)
            }
            if let Some(k) = clauses.keys().find(|k| options.contains_key(*k)) {
                return Some(Stmt::Refused("42601", format!("{k}: said in WITH (…) and by the view's own words: once")));
            }
            options.extend(clauses);
            match crate::about::inline_materialized(&object(&v.name), &mut v.query) { // (what its outputs say inline, V5)
                Ok(said) if said.is_empty() => {}
                Ok(said) => _ = options.insert(crate::about::OPTION.into(), serde_json::to_string(&said).unwrap_or_default()),
                Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
            }
            let sql = view_sql(&v);
            let text = crate::authored::candidate(&object(&v.name), true, &sql); // (its query as written: `authored.rs`)
            let made = Ddl::CreateMaterialized { name: object(&v.name), sql, options, text };
            Stmt::Ddl(vec![match (v.or_replace, v.if_not_exists) {
                (true, true) => return Some(Stmt::Invalid("CREATE OR REPLACE … IF NOT EXISTS: one or the other".into())),
                (true, false) => Ddl::Replacing { name: object(&v.name), then: Box::new(made) },
                (false, true) => Ddl::Unless { name: object(&v.name), kind: "relation".into(), then: Box::new(made) },
                (false, false) => made,
            }])
        }
        Statement::CreateView(v) if v.or_replace && v.if_not_exists => Stmt::Invalid("CREATE OR REPLACE VIEW … IF NOT EXISTS: one or the other".into()),
        Statement::CreateView(v) if v.temporary => Stmt::TempView(object(&v.name), view_sql(&v), v.or_replace, v.if_not_exists), // (the session's: `temp.rs`)
        Statement::CreateView(mut v) => {
            let name = object(&v.name);
            let facts = match crate::view_clauses::taken(&mut v).and_then(|mut c| Ok(c.contains_key("facts").then(|| crate::facts::taken(&mut c)).transpose()?)) {
                Ok(facts) => facts,
                Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
            };
            let about = match crate::about::inline(&name, &mut v.query) { // (what its outputs say inline, `x AS name WITH (…)`)
                Ok(about) => about,
                Err(e) => return Some(Stmt::of_error(&e, format!("{e:#}"))),
            };
            let sql = view_sql(&v);
            let text = crate::authored::candidate(&name, false, &sql); // (its query as written: `authored.rs`)
            Stmt::Ddl(vec![unless(v.if_not_exists, &name, "relation", Ddl::CreateView { name: name.clone(), sql, replace: v.or_replace, facts, text, about })])
        }
        Statement::CreateDatabase { db_name, if_not_exists, location, clone, .. } => {
            let clone = clone.map(|c| crate::branch::CloneOf { from: object(&c).to_lowercase(), schemas: vec![], data: true, owner: None, agent: None, reads: Default::default() });
            Stmt::Ddl(vec![Ddl::CreateDatabase { name: object(&db_name).to_lowercase(), if_not_exists, dir: location, clone }])
        }
        Statement::DetachDuckDBDatabase { if_exists, database_alias, .. } => Stmt::Ddl(vec![Ddl::Detach { name: ident(&database_alias), if_exists }]),
        Statement::Merge(m) if crate::change::merge_refused(&m).is_some() => Stmt::Invalid(crate::change::merge_refused(&m).unwrap_or_default()),
        Statement::Merge(m) => Stmt::Merge(Box::new(crate::change::merge_of(&m)?)),
        Statement::Query(mut q) => {
            // `SELECT … INTO t FROM …`: CREATE TABLE t AS SELECT … FROM … (a UNION's first SELECT says it for all of them)
            let into = crate::path::first_select(&mut q)?.into.take()?;
            return parse(&format!("CREATE {}TABLE {} AS {}", if into.temporary { "TEMP " } else { "" }, into.name, crate::text::print(&*q)));
        }
        Statement::CreateMacro { or_replace, temporary: true, name, args, definition } => Stmt::TempRoutine(object(&name), Box::new(crate::routines::of_macro(&args, &definition)), or_replace, false), // (the session's: `temp.rs`)
        Statement::CreateMacro { or_replace, name, args, definition, .. } => Stmt::Ddl(vec![Ddl::CreateRoutine { name: object(&name), routine: crate::routines::of_macro(&args, &definition), replace: or_replace }]),
        Statement::DropFunction(ast::DropFunction { if_exists, func_desc: names, .. }) | Statement::DropProcedure { if_exists, proc_desc: names, .. } => {
            let takes = |f: &ast::FunctionDesc| f.args.as_ref().map(|a| a.iter().filter(|a| a.mode != Some(ast::ArgMode::Out)).map(|a| a.data_type.to_string()).collect());
            Stmt::Ddl(names.iter().map(|f| Ddl::DropRoutine { name: object(&f.name), if_exists, takes: takes(f) }).collect())
        }
        _ => return None,
    })
}

/// Is an ALTER TABLE's action, with `beside` before it, the ADD of an enforced PRIMARY KEY `p` alone, or beside the DROP of the constraint
/// it takes the place of? Then that one's name, if there is one. None: another statement (one said NOT ENFORCED is a fact, a constraint's
/// own ADD). Asked too where an ALTER's actions are taken apart, which leaves these two together (`routines::alter_steps`).
pub(crate) fn key_added(beside: &[ast::AlterTableOperation], p: &ast::PrimaryKeyConstraint) -> Option<Option<crate::replace::Lost>> {
    if crate::constraints::informational(&p.characteristics) {
        return None;
    }
    match beside {
        [] => Some(None),
        [ast::AlterTableOperation::DropConstraint { if_exists: false, name, drop_behavior }] => Some(Some(crate::replace::Lost { name: ident(name), cascade: *drop_behavior == Some(ast::DropBehavior::Cascade) })),
        _ => None,
    }
}

/// A DROP CONSTRAINT of the table's PRIMARY KEY, by which its rows are kept, is the table made again without one (`replace::add_key`, no
/// column); of any other, and of a table this node doesn't see once it has read what its leader has (`seen_here`), the DDL it is.
/// One sent again under the `job` that took the key off is that ALTER still, answered as a duplicate.
async fn key_dropped(app: &crate::app::App, stmt: Stmt, job: Option<&str>) -> Result<Stmt> {
    let Stmt::Ddl(ds) = &stmt else { return Ok(stmt) };
    let [crate::ddl::Ddl::Constraint { table, change: crate::constraints::Change::Drop { name, cascade, .. } }] = &ds[..] else { return Ok(stmt) };
    let (other, local) = crate::ddl::resolve(&app.lake, table).await?;
    if other.is_some() {
        return Ok(stmt);
    }
    let mut entry = crate::links::entry(&app.lake, &local).await?;
    if !entry.as_ref().is_some_and(|m| crate::constraints::taken(&local, m, name)) {
        seen_here(app).await; // (a node behind the leader: its table may be newer than this node has read)
        entry = crate::links::entry(&app.lake, &local).await?;
    }
    Ok(match entry {
        Some(m) if crate::constraints::is_key(&local, &m, name) || job.is_some_and(|j| crate::replace::made_again(&m, j)) => Stmt::AddKey(table.clone(), vec![], String::new(), Some(crate::replace::Lost { name: name.clone(), cascade: *cascade })),
        _ => stmt,
    })
}

/// An ALTER COLUMN … TYPE that the rows read as already (`ddl::reads_as`), and whose USING, if it has one, is the column itself or
/// its cast to the type and changes no value (`ddl::narrowed` none), is the entry's change alone: `Ddl::AlterColumn` with
/// `Change::Type`, as a widening has always been. Any other stays `Stmt::Retype`, whose rows are written again
/// (`replace::retyped`). A table or column this node doesn't see is looked for at the leader first (`seen_here`); when it is still
/// not there, the entry's change is taken, and its refusals are the ALTER's own. A transaction keeps the entry's change, as DDL.
/// One sent again under the `job` that wrote the rows stays the ALTER it was, answered as a duplicate.
async fn entry_alone(app: &crate::app::App, stmt: Stmt, job: Option<&str>) -> Result<Stmt> {
    let Stmt::Retype(table, r) = &stmt else { return Ok(stmt) };
    let lake = &app.lake;
    if r.using.as_deref().is_some_and(|u| !own_cast(u, &r.column, &r.sql_type)) {
        return Ok(stmt); // (a USING that changes a value: its rows are written again)
    }
    let mut entry = read_entry(lake, table).await?;
    if entry.as_ref().is_none_or(|m| m.stored(&r.column).is_none()) {
        seen_here(app).await; // (a node behind the leader: its table may be newer than this node has read)
        entry = read_entry(lake, table).await?;
    }
    let alone = match &entry {
        None => true,
        Some(m) if job.is_some_and(|j| crate::replace::made_again(m, j)) => false,
        Some(m) if m.stored(&r.column).is_none() => true,
        Some(m) => {
            let rows_read = crate::ddl::reads_as(lake, m, &r.column, &r.sql_type).await?;
            let narrows = r.using.is_some() && crate::ddl::narrowed(m, &r.column, &r.sql_type)?.is_some();
            rows_read && !narrows
        }
    };
    Ok(match alone {
        true => Stmt::Ddl(vec![crate::ddl::Ddl::AlterColumn { table: table.clone(), column: r.column.clone(), change: crate::ddl::Change::Type(r.sql_type.clone()) }]),
        false => stmt,
    })
}

/// The entry of table `table` as this node has it, if it is a table of this lake (not another database's, nor a view's).
async fn read_entry(lake: &Lake, table: &str) -> Result<Option<crate::store::TableMeta>> {
    match crate::ddl::resolve(lake, table).await? {
        (None, name) => lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(&name)).await,
        _ => Ok(None),
    }
}

/// Is `using`, as Pondra's SQL, the column itself or its cast to `sql_type` (the type as the ALTER writes it), under any
/// parentheses: `c`, `(c)`, `CAST(c AS T)`, `c::T`? A type is compared by its printed text, without case.
fn own_cast(using: &str, column: &str, sql_type: &str) -> bool {
    use datafusion::sql::sqlparser::ast::Expr;
    fn unnested(mut e: &Expr) -> &Expr {
        while let Expr::Nested(inner) = e {
            e = inner;
        }
        e
    }
    let Ok(e) = crate::parsed::expression(using) else { return false };
    let is_column = |e: &Expr| matches!(unnested(e), Expr::Identifier(i) if i.value == column);
    match unnested(&e) {
        Expr::Cast { expr, data_type, .. } => is_column(expr.as_ref()) && data_type.to_string().eq_ignore_ascii_case(sql_type),
        e => is_column(e),
    }
}

/// `ALTER TABLE t ADD COLUMN c …`: a column of its type alone, NULL in the rows there, which its entry alone takes
/// (`AddColumn`), or one that owes them a value (`AddFilled`). A CHECK, a key or a reference beside it is refused, not dropped
/// unsaid.
fn added(table: &ast::ObjectName, c: &ast::ColumnDef, if_not_exists: bool, place: Option<crate::ddl::Place>) -> Stmt {
    use crate::rules::alter::{beside_type, fills_existing, is_null, not_alone};
    let identity = match crate::rules::create::identity_of(c) {
        Ok(identity) => identity,
        Err(e) => return Stmt::of_error(&e, format!("{e:#}")),
    };
    if let Some(what) = beside_type(c) {
        return Stmt::Refused("0A000", not_alone(&table.to_string(), &c.name.to_string(), &what));
    }
    let (column, sql_type) = (ident(&c.name), added_type(&c.data_type));
    if !fills_existing(c) {
        return Stmt::AddColumn(object(table), column, sql_type, if_not_exists, place);
    }
    let not_null = identity.is_some() || c.options.iter().any(|o| matches!(o.option, ast::ColumnOption::NotNull));
    let default = c.options.iter().find_map(|o| match &o.option {
        ast::ColumnOption::Default(e) if !is_null(e) => Some(crate::text::print(e)),
        _ => None,
    });
    Stmt::AddFilled(object(table), Box::new(crate::ddl::Filled { column, sql_type, not_null, default, place, ..Default::default() }), identity, if_not_exists)
}

/// The type an ADD COLUMN passes on: a type the lake checks (uuid, JSON, VARCHAR(n)) keeps its own
/// spelling, so the AddColumn branch holds it as text and records it (`rules::create::sql_type`); any
/// other is as DataFusion plans it (`sql_type`).
fn added_type(t: &ast::DataType) -> String {
    match crate::rules::create::sql_type(t) {
        Ok(Some(_)) => t.to_string(),
        _ => sql_type(t),
    }
}

/// A column type as DataFusion plans it: bytes by any of their names (`BYTEA`), and JSON kept as
/// text (`VARIANT`, `JSON`, `JSONB`: the JSON functions read it).
pub fn sql_type(t: &ast::DataType) -> String {
    use ast::DataType as T;
    match t {
        T::Binary(_) | T::Varbinary(_) | T::Blob(_) | T::Bytes(_) => "BYTEA".into(),
        T::JSON | T::JSONB | T::Uuid => "VARCHAR".into(),
        T::Custom(name, args) if args.is_empty() && name.to_string().eq_ignore_ascii_case("variant") => "VARCHAR".into(),
        t if crate::seq::serial_type(t).is_some() => crate::seq::serial_type(t).unwrap_or_default().into(), // (an identity column: `create_spec`)
        t => t.to_string(),
    }
}

/// A statement's declared columns (`CREATE TABLE t (…)`) as `declared` takes them.
pub fn columns_sql(columns: &[ast::ColumnDef]) -> String {
    columns.iter().map(|c| format!("{} {}", c.name, sql_type(&c.data_type))).collect::<Vec<_>>().join(", ")
}

async fn declared_of(columns: &[ast::ColumnDef]) -> Result<Vec<datafusion::arrow::datatypes::FieldRef>> { declared(&columns_sql(columns)).await }

/// Columns as a node declares them (`ext_names::declared`), in the node's own session: its config and its settings'
/// dialect, so DuckDB's `STRUCT(a INT)` reads here as it does in a query.
pub async fn declared(cols: &str) -> Result<Vec<datafusion::arrow::datatypes::FieldRef>> {
    let state = crate::engine::typed(datafusion::prelude::SessionConfig::new()).build(); // (TIMESTAMPTZ in UTC, DuckDB's MAP(K, V) as a query's cast reads it)
    let ctx = crate::set::apply(SessionContext::new_with_state(state)).await?; // (DuckDB's STRUCT(a INT), …: read as Pondra's SQL reads them)
    let fields = crate::ext_names::declared(ctx, &spelled_columns(cols)?).await?;
    fields.iter().try_for_each(|f| crate::rules::create::whole(f.data_type()))?;
    Ok(fields)
}

/// Declared columns in CREATE TABLE's spellings, written again as the reader takes them: each type as `sql_type` gives it and,
/// where that leaves it as it was, as `friendly::spelled` reads it (`UBIGINT`, `NUMBER(10,2)`, `DATETIME`; a bare TIMESTAMP stays
/// as written). The name and the options (`NOT NULL`) are as parsed. Text that is not exactly one column list goes on as it is.
/// Only the outer type is read: `STRUCT(x UBIGINT)` and `UBIGINT[]` are refused as before.
fn spelled_columns(cols: &str) -> Result<String> {
    let Ok(stmts) = crate::parsed::read(&format!("CREATE TABLE t ({cols})")) else { return Ok(cols.to_string()) };
    let [Statement::CreateTable(c)] = &stmts[..] else { return Ok(cols.to_string()) };
    let mut out = vec![];
    for col in &c.columns {
        let written = crate::text::print(&col.data_type);
        let ty = sql_type(&col.data_type);
        let ty = if ty == written { crate::friendly::spelled(&ty)? } else { ty };
        let options: String = col.options.iter().map(|o| format!(" {o}")).collect(); // (COLLATE is one of the options)
        out.push(format!("{} {ty}{options}", col.name));
    }
    Ok(out.join(", "))
}

/// The `sql_types` of a table made from `sql`, whose columns are `names`: the query's output columns in its order, as
/// the table names them. Those the query takes from a uuid, json or jsonb (or a maker) keep their type, as `CREATE TABLE
/// … AS` keeps them and a view's table does too (`pg_types::columns`). A query that gives another number of columns
/// than `names` gives none: a type matched to the wrong name would be a guess. (A view kept as partial rows is named by its
/// partial query's columns: its caller passes that query, `views::create`.) `run`: the columns as the query's plan gives
/// them (`query::run_schema`), whose marks tell what the names alone don't: max(j) of a jsonb, an INET column.
pub async fn query_types(lake: &Lake, sql: &str, names: &[String], run: &Fields, scope: &crate::rights::Scope) -> BTreeMap<String, String> {
    let shape = crate::pg_types::columns(lake, sql, scope).await;
    let told = names.iter().zip(&shape.types).filter(|_| shape.types.len() == names.len());
    let mut kept: BTreeMap<String, String> = told.filter_map(|(n, t)| t.as_ref().filter(|t| t.kept()).map(|t| (n.clone(), t.mark().into_owned()))).collect();
    for (n, t) in crate::column_types::held_in(run) {
        kept.entry(n).or_insert(t);
    }
    kept
}

/// `CREATE TABLE t (a BIGINT, b VARCHAR, PRIMARY KEY (a)) [WITH (publish = 'delta,iceberg',
/// cluster_by = 'b', merge = 'total:sum', partition_by = 'day(ts)')]` → the table name and its spec. SQL types become Arrow
/// types the way DataFusion maps them.
/// With `AS SELECT`, the columns are the query's (run over `from`'s tables; `files`: local files
/// too, for `pondra sql` on its own machine), or those it names (`CREATE TABLE t (a INT, b
/// VARCHAR) AS VALUES …`: the query's columns by position).
pub async fn create_spec(c: &ast::CreateTable, from: &Lake, files: bool, scope: &crate::rights::Scope) -> Result<String> { Ok(spec_planned(c, from, files, scope).await?.0) }

/// `create_spec`, and the session its query was planned in (None: no query), which a CREATE TABLE … AS on a leader alone
/// writes its rows in (`in_one_commit`): its tables as read once, not again.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn spec_planned<'a>(c: &'a ast::CreateTable, from: &'a Lake, files: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<(String, Option<SessionContext>)>> {
    Box::pin(spec_planned_body(c, from, files, scope))
}

/// `c` with each table it is LIKE written out as the columns it stands for (None: it is LIKE none): `CREATE TABLE t LIKE s`,
/// and Postgres's `(LIKE s [INCLUDING … | EXCLUDING …], …)` among columns of its own, at their place. A table's are its own
/// definition's, read back (`objects::table_sql`, `rules::create::like_that`), a view's or a file's those a SELECT of it gives.
pub(crate) async fn liked(c: &ast::CreateTable, from: &Lake, scope: &crate::rights::Scope) -> Result<Option<ast::CreateTable>> {
    use crate::rules::create::{carried, carry, like, like_that, Taken};
    let whole = match &c.like {
        Some(ast::CreateTableLikeKind::Plain(l) | ast::CreateTableLikeKind::Parenthesized(l)) => Some(&l.name),
        None => None,
    };
    if whole.is_none() && !c.columns.iter().any(|c| c.name.value.eq_ignore_ascii_case("like") && matches!(like(c), Ok(Some(_)) | Err(_))) {
        return Ok(None);
    }
    if let Some(l) = whole {
        ensure!(c.columns.is_empty() && c.query.is_none(), crate::codes::coded("42601", format!("CREATE TABLE {} LIKE {l}: columns or a query, or LIKE, not both", c.name)));
    }
    ensure!(c.query.is_none(), crate::codes::coded("42601", format!("CREATE TABLE {} (LIKE …) AS …: a query gives a table its columns, or LIKE does, not both", c.name)));
    let mut out = ast::CreateTable { columns: vec![], like: None, ..c.clone() };
    let mut what = carried(c)?;
    let listed = c.columns.iter().map(|col| Ok((like(col)?, Some(col)))).collect::<Result<Vec<_>>>()?;
    for (table, col) in whole.map(|l| (Some((l.clone(), Taken::default())), None)).into_iter().chain(listed) {
        let (Some((table, taken)), _) = (table, col) else {
            out.columns.extend(col.cloned());
            continue;
        };
        let (of, serials) = definition_of(from, &table, taken, scope).await?;
        let mut its = carried(&of)?;
        if taken.constraints {
            what.expect.append(&mut its.expect);
        }
        if taken.indexes {
            what.unique.append(&mut its.unique);
        }
        let (columns, constraints) = like_that(of, taken, &|c| crate::parsed::expression(&crate::table_record::identity_default(serials.get(c)?)).ok());
        out.columns.extend(columns);
        out.constraints.extend(constraints);
    }
    carry(&mut out, &what);
    Ok(Some(out))
}

/// The CREATE TABLE that makes `table` again, and by column the sequence each `serial` one counts in.
async fn definition_of(from: &Lake, table: &ast::ObjectName, taken: crate::rules::create::Taken, scope: &crate::rights::Scope) -> Result<(ast::CreateTable, BTreeMap<String, String>)> {
    let name = object(table);
    // (read as a SELECT reads it, for its reader's grants and for a name that isn't there)
    let sql = format!("SELECT * FROM {table} LIMIT 0");
    let df = crate::engine::sql(&session_for(from, &sql, "", None, scope).await?, &sql).await?;
    let read = |sql: &str| match parse(sql) {
        Some(Stmt::Create(c)) => Ok(*c),
        _ => Err(anyhow::anyhow!("{name}: its definition isn't read back: {sql}")),
    };
    if let Some((_, sql)) = crate::temp::made(&name).filter(|(kind, _)| *kind == "table") {
        return Ok((read(&sql)?, BTreeMap::new()));
    }
    if let Ok((other, local)) = crate::ddl::resolve(from, &name).await {
        // (as the open transaction has it: one it made or altered)
        if let Some(m) = entry_as_read(from, other.as_deref(), &local).await? {
            if taken.indexes && !m.merge.is_empty() {
                return Err(crate::codes::coded("0A000", format!("LIKE {name} INCLUDING INDEXES: {name} adds up the rows of a key as they come; use SHOW CREATE TABLE {name}, or EXCLUDING INDEXES")));
            }
            let mut c = read(&crate::objects::table_sql("t", &m))?;
            // (a UNIQUE over expressions, or for some rows, has no words in a CREATE TABLE: carried)
            let mut what = crate::rules::create::carried(&c)?;
            what.unique = m.logical_ref().constraints.iter().filter(|k| k.over.is_some()).map(|k| crate::constraints::Constraint { name: String::new(), id: String::new(), ..k.clone() }).collect();
            crate::rules::create::carry(&mut c, &what);
            let live = || m.list().columns.iter().filter(|c| !c.dropped);
            if other.is_none() {
                return Ok((c, live().filter_map(|c| Some((c.name.clone(), c.identity.as_ref().filter(|i| i.serial)?.sequence.clone()))).collect()));
            }
            // (another database's enum type isn't this one's: its column holds the text)
            for col in c.columns.iter_mut().filter(|col| live().any(|l| l.labels.is_some() && l.name == ident(&col.name))) {
                col.data_type = ast::DataType::Text;
            }
            return Ok((c, BTreeMap::new()));
        }
    }
    let columns: Vec<String> = df.schema().fields().iter().map(|f| format!("{} {}", crate::text::quoted(f.name()), crate::type_names::of_field(f))).collect();
    Ok((read(&format!("CREATE TABLE t ({})", columns.join(", ")))?, BTreeMap::new()))
}

/// `spec_planned`'s body, as its box polls it.
async fn spec_planned_body(c: &ast::CreateTable, from: &Lake, files: bool, scope: &crate::rights::Scope) -> Result<(String, Option<SessionContext>)> {
    let like = liked(c, from, scope).await?;
    let c = like.as_ref().unwrap_or(c);
    let mut names = std::collections::HashSet::new();
    if let Some(twice) = c.columns.iter().map(|col| ident(&col.name)).find(|name| !names.insert(name.clone())) {
        return Err(crate::friendly::given_twice(&twice));
    }
    // (C2: made on another engine's metadata file, checked here, outside the lake's lock: `registration`)
    let registered = match registers(c) {
        true => Some(registration(c, from).await?),
        false => None,
    };
    let (as_text, enums, mut sql_types) = crate::types::columns(from, &c.columns).await?; // (an enum or a uuid column holds text: `types.rs`)
    let mut planned = None;
    let declared = || declared_of(&as_text);
    let fields = match &c.query {
        Some(q) => {
            let sql = crate::text::print(&**q);
            let ctx = crate::pg_catalog::session_for_write(from, &sql, None, scope).await?;
            let ctx = if files { crate::engine::with_files(ctx) } else { ctx };
            let df = crate::star_names::made(crate::engine::sql_from(&ctx, &sql, None, &[])).await?; // (its source query: its columns noted)
            planned = Some(ctx.clone());
            // (the types the query gives: the analyzer's rules make 1e15 a whole decimal and a float meeting a decimal a float, and the table must hold what the query gives)
            let fields = crate::query::run_schema(&ctx, df.logical_plan())?.fields().iter().cloned().collect::<Vec<_>>();
            match c.columns.is_empty() {
                true => {
                    crate::friendly::planned_twice(fields.iter().map(|f| f.name().as_str()))?; // (its columns: one of each name)
                    let names: Vec<String> = fields.iter().map(|f| f.name().clone()).collect();
                    sql_types.extend(query_types(from, &sql, &names, &fields.iter().cloned().collect(), scope).await);
                    fields
                }
                false => {
                    ensure!(fields.len() == c.columns.len(), crate::codes::coded("42601", format!("CREATE TABLE {} names {} columns, and its query gives {}", c.name, c.columns.len(), fields.len())));
                    declared().await?
                }
            }
        }
        // (made on another engine's metadata file, `USING iceberg FROM '…'`: its columns are that file's, C2)
        None if registered.is_some() => vec![],
        None => declared().await?,
    };
    let fields = crate::zones::kept(fields, crate::set::clock().as_deref()); // (its TIMESTAMPTZs in UTC, whatever zone its maker's session is in)
    let fixed = crate::format::fixed(from).await?; // (REAL[3] keeps its size where the lake records it: format 8)
    let mut columns: Vec<(String, String)> = match &registered {
        Some(r) => r.columns.clone(),
        None => fields.iter().map(|f| (f.name().clone(), crate::answer::fixed_name(f.data_type(), fixed))).collect(),
    };
    // (a column type whose storage isn't text holds that storage, INET's bytes: declared as text above, it is read into it)
    for (c, t) in columns.iter_mut() {
        if let Some(s) = sql_types.get(c.as_str()).and_then(|held| crate::column_types::stored(held)) {
            *t = crate::answer::type_name(&s);
        }
    }
    // (what the statement declares, read from its AST alone: `rules/create.rs`, refused in the order a node always has)
    let mut d = crate::rules::create::declared(c)?;
    if let Some(zone) = crate::set::clock() {
        // (a time a DEFAULT or a CHECK writes is the instant its maker's session reads: both are worked out in UTC for every
        // writer)
        for (c, text) in d.defaults.iter_mut() {
            let told = columns.iter().find(|(n, _)| n == c).and_then(|(_, t)| crate::zones::default_in(text, t, &zone));
            if let Some(told) = told {
                *text = told;
            }
        }
        let checks: Vec<&mut String> = d.checks.iter_mut().map(|(_, c)| c).chain(d.expect.iter_mut().map(|e| &mut e.check)).collect();
        if !checks.is_empty() {
            let schema = crate::answer::schema(&columns)?;
            let schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
            for check in checks {
                if let Some(told) = Box::pin(condition_told(from, &schema, check, &zone)).await {
                    *check = told;
                }
            }
        }
    }
    if d.keyed() && !columns.iter().any(|(c, _)| c == "_deleted") {
        columns.push(("_deleted".into(), "Boolean".into())); // (so DELETE works; writes leave it out)
    }
    let mut spec = j!({"columns": columns, "key": d.key, "merge": d.merge, "publish": d.list("publish"), "cluster_by": d.list("cluster_by"), "ttl": d.options.get("ttl"), "partition_by": d.options.get("partition_by"), "order_by": d.options.get("order_by"), "not_null": d.not_null, "defaults": d.defaults, "checks": d.checks, "expect": d.expect, "retention": d.options.get("retention"), "file_format": d.options.get("file_format"), "identity": d.identity, "constraints": d.constraints, "enums": enums, "sql_types": sql_types, "registered": registered}); // (what `kept_refusal` reads of it)
    let table_format = kept_format(c, &d, &spec, from).await?; // (I11b, I9c)
    if !d.expect.is_empty() && !c.temporary {
        // (asked here too: a leader from before would take the definition without them, and its writes past them)
        crate::format::require_ahead(from, crate::rules::whole::format(&d.expect), "a table's EXPECT or ON VIOLATION DROP ROW checks").await?;
    }
    for k in d.constraints.iter().filter(|_| !c.temporary) {
        crate::links::permanent(k)?;
    }
    if !c.temporary && d.constraints.iter().any(|k| k.on.is_some()) {
        crate::constraints::links_format(from, d.constraints.iter().any(|c| c.is_held_link())).await?; // (asked here too: a leader from before would keep them unchecked)
    }
    if let Some(f) = table_format {
        spec["table_format"] = f.into();
    }
    if !d.key_name.is_empty() {
        spec["key_name"] = d.key_name.into();
    }
    Ok((spec.to_string(), planned))
}

/// Is `c` a table made on another engine's metadata file (`CREATE TABLE t USING iceberg FROM '…'`, which `layout.rs` reads as `WITH
/// (metadata_file = '…')`, C2)? Its columns are that file's: it names none (`registration`).
fn registers(c: &ast::CreateTable) -> bool {
    matches!(&c.table_options, ast::CreateTableOptions::With(o) if o.iter().any(|o| matches!(o, ast::SqlOption::KeyValue { key, .. } if key.value.eq_ignore_ascii_case("metadata_file"))))
}

/// The format the table `c` makes is kept in, when not Pondra's (I11b, I9c): USING's (`layout.rs`: `WITH (table_format = …)`),
/// else the resolver's (`set::table_format`: session, schema, database, node), but a table that is there keeps its own unless
/// OR REPLACE makes it again. A temporary table is the session's, Pondra's: never resolved. Refused by `kept_refused`.
async fn kept_format(c: &ast::CreateTable, d: &crate::rules::create::Declared, spec: &Value, from: &Lake) -> Result<Option<String>> {
    let using = d.options.get("table_format").map(|f| crate::set::table_format_named(f)).transpose()?;
    if c.temporary {
        if let Some(f) = using.filter(|f| f != "pondra") {
            return Err(crate::codes::coded("0A000", format!("CREATE TEMP TABLE … USING {f}: a temporary table is the session's, kept in Pondra's own format")));
        }
        return Ok(None);
    }
    let (other, local) = crate::ddl::resolve(from, &object(&c.name)).await?;
    let target = other.unwrap_or_else(|| from.arc());
    // (a table that is there keeps its own format, unless OR REPLACE makes it again: IF NOT EXISTS, CREATE OR ALTER, a declared state)
    let own = match c.or_replace {
        true => None,
        false => target.cat.get::<TableMeta>(&table_key(&local)).await?.map(|m| m.kept_by().unwrap_or("pondra").to_string()),
    };
    let format = match (own, using) {
        (Some(own), Some(f)) if f != own && !c.if_not_exists => {
            return Err(crate::codes::coded("0A000", format!("{} is kept in {own}: CREATE doesn't change a table's format", object(&c.name))));
        }
        (Some(own), _) => own,
        (None, Some(f)) => f,
        (None, None) => crate::set::table_format(&target, crate::text::split(&local).0).await?.0,
    };
    if format == "pondra" {
        return Ok(None);
    }
    kept_refused(c, spec, &format, &target).await?;
    Ok(Some(format))
}

/// What a table another format keeps holds of the ways Pondra keeps rows, for `not_taken`: as a spec declares them (`Takes::spec`:
/// CREATE … USING and every door's, `kept_refusal`, I9c) or as a Pondra table's entry has them (`Takes::of`: ALTER TABLE … SET USING, I12a, `ddl::give_out`).
#[derive(Default)]
pub(crate) struct Takes<'a> {
    pub key: bool,
    pub merge: bool,
    pub checks: bool,
    pub expect: bool,
    pub enforced: bool,
    pub defaults: bool,
    pub identity: bool,
    pub not_null: bool,
    pub ttl: bool,
    pub order_by: bool,
    pub cluster: bool,
    pub file_format: Option<&'a str>,
    pub publish: bool,
}

impl<'a> Takes<'a> {
    /// A Pondra table's, from its entry (its live columns).
    pub(crate) fn of(m: &'a TableMeta) -> Takes<'a> {
        let live = || m.list().columns.iter().filter(|c| !c.dropped);
        Takes {
            key: !m.key.is_empty(),
            merge: !m.merge.is_empty(),
            checks: !m.checks.is_empty(),
            expect: !m.expect.is_empty(),
            enforced: m.constraints.iter().any(|k| k.enforced || k.on.is_some()),
            defaults: live().any(|c| c.default.is_some() && c.identity.is_none()), // (R2: an identity column's entry holds its nextval DEFAULT too, write.rs:298: named as identity below)
            identity: live().any(|c| c.identity.is_some()),
            not_null: live().any(|c| c.not_null),
            ttl: m.ttl.is_some(),
            order_by: m.order.is_some(),
            cluster: !m.cluster.is_empty(),
            file_format: (!m.file_format.is_empty()).then_some(m.file_format.as_str()),
            publish: !m.publish.is_empty(),
        }
    }

    /// A spec's, as CREATE … USING and every door's spec declare it (`kept_refusal`). Columns alone hold none.
    fn spec(spec: &'a TableSpec) -> Takes<'a> {
        let text = |o: &Option<String>| o.as_deref().is_some_and(|v| !v.trim().is_empty());
        match spec {
            TableSpec::Columns(_) => Takes::default(),
            TableSpec::Full { key, merge, checks, expect, constraints, defaults, identity, not_null, ttl, order_by, cluster_by, file_format, publish, .. } => Takes {
                key: !key.is_empty(),
                merge: !merge.is_empty(),
                checks: !checks.is_empty(),
                expect: !expect.is_empty(),
                enforced: constraints.iter().any(|k| k.enforced || k.on.is_some()),
                defaults: !defaults.is_empty(),
                identity: !identity.is_empty(),
                not_null: !not_null.is_empty(),
                ttl: text(ttl),
                order_by: text(order_by),
                cluster: cluster_by.as_ref().is_some_and(|c| !c.is_empty()),
                file_format: file_format.as_deref(),
                publish: publish.as_deref().is_some_and(|p| !p.is_empty()),
            },
        }
    }
}

/// What a table another format keeps doesn't take yet of `meta`'s columns (I9c), in `not_taken`'s words: a column Pondra keeps as
/// bytes of its own, INET or FILE (`column_types::stored`), which has no Iceberg type its rows are written as yet, refused by name
/// rather than cast wrongly at its first INSERT (12-13), by CREATE … USING (`kept_first`) and ALTER … SET USING (`ddl::given_refused`,
/// 12-14 audit M2) alike.
pub(crate) fn column_not_taken(meta: &TableMeta) -> Option<String> {
    let held = meta.live().find_map(|(s, _, t)| match meta.held_of(s).filter(|h| crate::column_types::stored(h).is_some()) {
        Some(held) => Some(held.to_string()),
        None => crate::answer::dtype(t).ok().filter(crate::column_types::holds_own).map(|t| crate::type_names::name(&t)), // (INET[])
    })?;
    Some(format!("a column of type {} isn't taken on it yet", held.to_uppercase()))
}

/// The first of what a table another format keeps doesn't take yet (I9c), in one ordered list, as `kept_elsewhere`'s and
/// `given_elsewhere`'s `what`. None: it takes them all. (R1: the list alone, CREATE's words as they were; each caller asks the branch.)
pub(crate) fn not_taken(t: &Takes<'_>) -> Option<&'static str> {
    let why = [
        (t.key, "a PRIMARY KEY, and the upserts it keeps, isn't taken on it yet"),
        (t.merge, "a merge table isn't taken on it yet"),
        (t.checks, "a CHECK isn't taken on it yet"),
        (t.expect, "an EXPECT or ON VIOLATION DROP ROW check isn't taken on it yet"),
        (t.enforced, "a UNIQUE or FOREIGN KEY Pondra enforces isn't taken on it yet (NOT ENFORCED is)"),
        (t.defaults, "a column's DEFAULT isn't taken on it yet"),
        (t.identity, "an identity column isn't taken on it yet"),
        (t.not_null, "NOT NULL isn't taken on it yet"),
        (t.ttl, "TTL isn't taken on it yet"),
        (t.order_by, "SEQUENCE BY isn't taken on it yet"),
        (t.cluster, "CLUSTER BY isn't taken on it yet: its files are written as each INSERT sends them"),
        (t.file_format.is_some_and(|f| !f.trim().eq_ignore_ascii_case("parquet")), "its files are Parquet: file_format isn't taken on it"),
        (t.publish, "other engines read its own metadata: publish isn't taken on it"),
    ];
    why.iter().find(|(refused, _)| *refused).map(|(_, what)| *what)
}

/// A spec sent over HTTP that names no format takes its schema's or database's default, as SQL's CREATE does in `kept_format`
/// (I11b over HTTP: a table that is there keeps its own, a staged one is Pondra's, and a spec naming `table_format`, even
/// "pondra", is as sent). The spec as it is, or with `table_format` set.
#[cfg(feature = "doors")]
pub(crate) async fn with_default_format(lake: &Lake, name: &str, spec: &str) -> Result<String> {
    let parsed: Value = serde_json::from_str(spec)?;
    if parsed.get("table_format").is_some() || crate::sys::staged_for(name).is_some() {
        return Ok(spec.to_string());
    }
    let name = crate::ddl::new_name(lake, name).await?;
    if lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some() {
        return Ok(spec.to_string());
    }
    let (format, _) = crate::set::table_format(lake, crate::text::split(&name).0).await?;
    if format == "pondra" {
        return Ok(spec.to_string());
    }
    let mut v = if parsed.is_array() { j!({"columns": parsed}) } else { parsed };
    v["table_format"] = format.into();
    Ok(v.to_string())
}

/// Why `c` can't make a table `format` keeps yet (I9c): CREATE's own two, then `kept_refusal` asked of `spec` (the statement's
/// definition as `spec_planned` built it), in `TableMeta::kept_elsewhere`'s words (0A000); then the lake's format is raised, asked
/// here too: a leader from before would make the table Pondra's own.
async fn kept_refused(c: &ast::CreateTable, spec: &Value, format: &str, target: &Lake) -> Result<()> {
    let first = [
        (c.or_replace, "CREATE OR REPLACE isn't taken on it yet"),
        (crate::txn::open(), "it isn't made in a transaction yet: CREATE it outside BEGIN … COMMIT"),
    ];
    if let Some((_, what)) = first.iter().find(|(refused, _)| *refused) {
        return Err(TableMeta::kept_elsewhere(&object(&c.name), format, what));
    }
    kept_refusal(&object(&c.name), format, &serde_json::from_value(spec.clone())?, target).await?;
    own_tables(target).await
}

/// Why a table `format` keeps can't be made yet (`not_taken`'s list, I9c; a branch's tables), in `TableMeta::kept_elsewhere`'s words (0A000).
/// Asked by SQL's CREATE (`kept_refused`) and by the leader of every spec (`table_def_as`), so the HTTP door refuses what
/// SQL refuses (12-13 audit M2).
async fn kept_refusal(name: &str, format: &str, spec: &TableSpec, target: &Lake) -> Result<()> {
    if let Some(what) = not_taken(&Takes::spec(spec)) {
        return Err(TableMeta::kept_elsewhere(name, format, what));
    }
    if crate::branch::is_clone(target).await? {
        return Err(TableMeta::kept_elsewhere(name, format, "a branch's tables are its base's: CREATE it in the base"));
    }
    Ok(())
}

/// Create a table (or change it: a spec sent again) from any node: the leader does it.
/// `DROP TABLE name` carried out at once: here, under the lake's lock, when this node leads, else by the leader (a
/// transaction's drop, by `by`, that must land before a statement that runs at once: `txn::made_at_once`).
pub async fn drop_now(app: &crate::app::App, name: &str, purge: bool, by: &str) -> Result<Value> {
    match app.seq {
        None => post(&app.lake.node, &app.members.leader().addr, &ddl_for(&app.lake, crate::ddl::Ddl::DropTable { name: name.into(), if_exists: false, purge, made_by: None }, None, Some(by)).await).await,
        Some(_) => {
            let _guard = app.lock.lock().await;
            crate::ddl::drop_table(&app.lake, name, false, purge, None, &[], by).await
        }
    }
}

/// DDL carried out at once, as `drop_now` carries out a DROP TABLE: a transaction's ALTER that must land before a statement
/// that runs at once (`txn::made_at_once`), or the node's own work (`agent`): `pondra`'s, here or at the leader (`auth::NODE_USER`).
pub async fn ddl_now(app: &crate::app::App, d: crate::ddl::Ddl) -> Result<Value> { ddl_asked(app, d, crate::auth::NODE_USER).await }

/// `ddl_now`, for user `by`'s own statement (`Principal::user`), kept until now.
pub(crate) async fn ddl_asked(app: &crate::app::App, d: crate::ddl::Ddl, by: &str) -> Result<Value> {
    match &app.seq {
        None => post(&app.lake.node, &app.members.leader().addr, &ddl_for(&app.lake, d, None, Some(by)).await).await,
        Some(seq) => handle(&app.lake, seq, &app.lock, Request::Ddl(d, None, Some(by.into()))).await, // (as the leader takes a follower's)
    }
}

/// `ALTER TABLE t SET USING format` (I12a; `layout::clauses` writes it `SET (table_format = 'format')`, which is taken as said too): the
/// format that keeps `t`'s versions from now on. Pondra's on a Pondra table changes nothing; a format not made here is refused as CREATE …
/// USING refuses it (`kept::using_refused`); Pondra's on an own table (its take-in) isn't taken yet. Another: the leader gives it out
/// (`ddl::give_out`: its purge and its commit under the lake's lock, which refuses the rest by name), never in a transaction (its DDL runs at
/// once, and its ROLLBACK wouldn't take this back).
async fn set_using(app: &crate::app::App, table: &str, options: &[(String, String)], by: &crate::auth::Principal) -> Result<Value> {
    let [(_, said)] = options else {
        return Err(crate::codes::coded("42601", format!("ALTER TABLE {table} SET (table_format = …) is set alone: ALTER TABLE {table} SET USING iceberg")));
    };
    let format = said.trim().to_ascii_lowercase();
    if let Some(why) = crate::kept::using_refused("ALTER TABLE … SET USING", &format) {
        return Err(crate::codes::coded("0A000", why));
    }
    let Some(meta) = app.lake.cat.get::<TableMeta>(&table_key(table)).await? else {
        if crate::temp::columns_of(table).is_some() {
            return match format.as_str() {
                "pondra" => Ok(j!({"table": table, "unchanged": true})),
                _ => Err(TableMeta::given_elsewhere(table, &format, "a temporary table is the session's, kept in Pondra's own format")),
            };
        }
        return Err(crate::codes::coded("42P01", format!("no table {table}")));
    };
    match (meta.kept_by(), format.as_str()) {
        (None, "pondra") => return Ok(j!({"table": table, "unchanged": true})),
        (Some(f), "pondra") => return Err(TableMeta::kept_elsewhere(table, f, "turning it back into a Pondra table isn't taken yet")), // (R3: L1's answer 4, no release named)
        (Some(f), _) if f == format => return Ok(j!({"table": table, "unchanged": true})),
        _ => {}
    }
    if crate::txn::open() {
        return Err(TableMeta::given_elsewhere(table, &format, "it isn't given out in a transaction: ALTER it outside BEGIN … COMMIT"));
    }
    match &app.seq {
        None => post(&app.lake.node, &app.members.leader().addr, &ddl_for(&app.lake, crate::ddl::Ddl::GiveOut { name: table.into(), format }, None, Some(&by.user())).await).await,
        Some(_) => crate::ddl::give_out(&app.lake, &app.lock, table, &format, &by.user()).await, // (not `ddl_now`'s, the node's own: the entry kept aside says whose statement it was)
    }
}

/// `ALTER TABLE name ADD COLUMN …` carried out at once, as outside a transaction (`alter_spec`, then `define`): a transaction's
/// that must land before a statement that runs at once (`txn::made_at_once`).
pub async fn add_column_now(app: &crate::app::App, name: &str, column: &str, sql_type: &str, place: Option<crate::ddl::Place>) -> Result<Value> {
    let stmt = Stmt::AddColumn(name.into(), column.into(), sql_type.into(), false, place);
    match alter_spec(&app.lake, name, &stmt).await? {
        Some(spec) => define(app, name, &spec).await,
        None => Ok(j!({"table": name, "unchanged": true})),
    }
}

pub async fn define(app: &crate::app::App, name: &str, spec: &str) -> Result<Value> {
    let out: Value = match app.seq {
        None => post(&app.lake.node, &app.members.leader().addr, &Request::Table(name.into(), spec.into())).await?, // (the leader's refusal, by name)
        Some(_) => {
            let _guard = app.lock.lock().await;
            create_table(&app.lake, name, spec).await?
        }
    };
    crate::query::mark("a table defined");
    told(&out);
    Ok(out)
}

/// A DDL answer's notice, told through the door the statement came in by (`define`, `ddl`, a transaction's kept DDL): the one
/// it says, or that its `DROP … IF EXISTS` found nothing to drop.
fn told(out: &Value) {
    if let Some(n) = out["notice"].as_str().map(str::to_string).or_else(|| skipped(out)) {
        crate::routines::heard(crate::answer::Notice::notice(n));
    }
}

/// The notice of a DROP that dropped nothing. (`kept`: a table under the name that another statement made, `ddl::drop_table`)
fn skipped(out: &Value) -> Option<String> {
    if out["dropped"] != false || out["kept"] == true {
        return None;
    }
    let what = ["table", "view", "schema"].into_iter().find(|w| out[*w].is_string())?;
    Some(crate::ddl::skipping(what, &[out[what].as_str()?.to_string()]))
}

/// sqlparser's `FIRST | AFTER b` (its MySQL's, which Databricks shares) as ours.
fn place(p: &ast::MySQLColumnPosition) -> crate::ddl::Place {
    match p {
        ast::MySQLColumnPosition::First => crate::ddl::Place::First,
        ast::MySQLColumnPosition::After(b) => crate::ddl::Place::After(ident(b)),
    }
}

/// `ALTER TABLE t ALTER [COLUMN] c FIRST | AFTER b` (Databricks' and MySQL's words; sqlparser has none): where SQL lists
/// `c` (`ddl::place_column`); the same of a view and a materialized view (`ddl::place_view_column`). The statements
/// section's entries read with it (`core_statements::placed`); None: not this statement.
pub(crate) fn placed(sql: &str) -> Option<Stmt> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).ok()?;
    if !p.parse_keyword(Keyword::ALTER) {
        return None;
    }
    let view = match () {
        _ if p.parse_keyword(Keyword::TABLE) => None,
        _ if p.parse_keyword(Keyword::VIEW) => Some(false),
        _ if p.parse_keywords(&[Keyword::MATERIALIZED, Keyword::VIEW]) => Some(true),
        _ => return None,
    };
    let table = p.parse_object_name(false).ok()?;
    if !p.parse_keyword(Keyword::ALTER) {
        return None;
    }
    let _ = p.parse_keyword(Keyword::COLUMN);
    let column = p.parse_identifier().ok()?;
    let place = match p.parse_one_of_keywords(&[Keyword::FIRST, Keyword::AFTER])? {
        Keyword::FIRST => crate::ddl::Place::First,
        _ => crate::ddl::Place::After(ident(&p.parse_identifier().ok()?)),
    };
    while p.consume_token(&Token::SemiColon) {}
    let ddl = match view {
        None => crate::ddl::Ddl::AlterColumn { table: object(&table), column: ident(&column), change: crate::ddl::Change::Place(place) },
        Some(materialized) => crate::ddl::Ddl::PlaceViewColumn { view: object(&table), column: ident(&column), place, materialized },
    };
    (p.peek_token().token == Token::EOF).then(|| Stmt::Ddl(vec![ddl]))
}

/// `ALTER TABLE t ADD COLUMN c TYPE`: the table's definition with the new column at the end, sent
/// like a CREATE TABLE (the leader adds it; old rows read it as null). None: IF NOT EXISTS, and it does.
/// `table` is the statement's table as `lake` names it (an attached lake's table by its name there, not `l.s.t`).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn alter_spec<'a>(lake: &'a Lake, table: &'a str, stmt: &'a Stmt) -> futures::future::BoxFuture<'a, Result<Option<String>>> {
    Box::pin(alter_spec_body(lake, table, stmt))
}

/// A table's definition as `create_table` takes it: what an ALTER starts from, whatever its rows are.
fn spec_of(m: &TableMeta) -> Value {
    let ttl = m.ttl.as_ref().map(|(c, s)| format!("{c}:{s}"));
    j!({"columns": m.to_columns(), "key": m.key, "merge": m.merge, "publish": m.publish, "cluster_by": m.cluster, "ttl": ttl, "partition_by": m.partition, "order_by": m.order, "not_null": crate::objects::not_null_columns(m), "defaults": crate::objects::column_defaults(m), "properties": m.properties, "checks": m.checks, "retention": m.retention_secs.map(|s| format!("{s} seconds")), "file_format": (!m.file_format.is_empty()).then_some(&m.file_format)})
}

/// `alter_spec`'s body, as its box polls it.
async fn alter_spec_body(lake: &Lake, table: &str, stmt: &Stmt) -> Result<Option<String>> {
    let table = table.to_string();
    let m: TableMeta = (*lake.table_meta(&table).await?).clone().logical(); // (as SQL names it)
    let mut spec = spec_of(&m);
    match stmt {
        Stmt::AddColumn(_, column, sql_type, if_not_exists, place) => {
            if m.columns().any(|(c, _)| c == column) {
                ensure!(*if_not_exists, crate::rules::alter::has_column(&table, column));
                return Ok(None);
            }
            if let Some(place) = place {
                // (where SQL lists it, sent with it: one commit, `create_table`'s `shown`)
                if let crate::ddl::Place::After(b) = place {
                    ensure!(m.columns().any(|(c, _)| c == b) && b != "_deleted", crate::rules::alter::no_column(&table, b));
                }
                let order: Vec<String> = m.sql_names();
                spec["shown"] = j!(place.put(&order, column).map_err(|e| crate::codes::coded("42P10", e))?);
            }
            let (planned, held, enumerated) = column_type(lake, sql_type).await.map_err(definition)?; // (a type that plans no column: 42P16, as at COMMIT, `column_added`)
            let mut columns = m.to_columns();
            columns.push((column.to_string(), planned));
            spec["columns"] = j!(columns);
            if let Some(e) = enumerated {
                spec["enums"] = j!({column: e});
            }
            if let Some(t) = held {
                spec["sql_types"] = j!({column: t});
            }
        }
        // (files written from now on follow them; the ones before keep their order until merged)
        Stmt::SetOptions(_, options, tblprops) => {
            if options.iter().any(|(k, _)| k == "table_format") {
                return Err(crate::codes::coded("0A000", format!("ALTER TABLE {table} SET USING …: a table is given to another format by its own database's leader: run it from a node of that database that reaches its leader")));
            }
            let mut taken = vec![];
            let mut off: Vec<String> = vec![];
            for (k, v) in options {
                // (RESET's, sent as SET's '': back to Postgres's default, kept nowhere either, 12-02 audit L9)
                if (v.is_empty() && crate::rules::create::is_storage_parameter(k)) || crate::rules::create::storage_parameter(k, v)? {
                    taken.push(k.as_str());
                    continue; // (Postgres's own, for its heap: kept nowhere, as CREATE TABLE … WITH takes them)
                }
                match k.as_str() {
                    "publish" | "cluster_by" => spec[k] = j!(crate::text::names(v)),
                    "ttl" | "order_by" | "retention" | "file_format" if v.is_empty() => off.push(k.clone()), // (taken off: `create_table`; `RESET (ttl)` too, `about::read`)
                    "ttl" | "order_by" | "retention" | "file_format" => spec[k.as_str()] = j!(v),
                    "partition_by" => spec[k.as_str()] = j!(v), // ('' for none: `create_table`)
                    // Other engines' own (`write.delete.mode`, `write.merge.mode`…): kept and published
                    // for them (Iceberg's table properties); '' takes one out.
                    p if p.contains('.') && v.is_empty() => drop(spec["properties"].as_object_mut().map(|o| o.remove(p))),
                    p if p.contains('.') => spec["properties"][p] = j!(v),
                    // (a TBLPROPERTIES list's comment is the table's, COMMENT ON TABLE: not a property)
                    "comment" if *tblprops => return Err(crate::codes::coded("42601", "comment: a table's comment is COMMENT ON TABLE t IS '…'")),
                    // (TBLPROPERTIES: any other key is another engine's property, kept as a dotted one is; '' takes it out)
                    other if *tblprops && v.is_empty() => drop(spec["properties"].as_object_mut().map(|o| o.remove(other))),
                    other if *tblprops => spec["properties"][other] = j!(v),
                    other => return Err(crate::codes::coded("42601", format!("{other}: ALTER TABLE … SET takes publish, cluster_by, ttl, order_by, retention and file_format, other engines' properties (write.delete.mode = 'merge-on-read'){}", crate::about::table_keys_said()))),
                }
            }
            crate::rules::create::kept_nowhere(&taken);
            spec["off"] = j!(off);
        }
        _ => bail!("not an ALTER TABLE"),
    }
    Ok(Some(spec.to_string()))
}

/// An added column's type (`ADD COLUMN c sql_type`) as its table's entry holds it: the type its rows are stored in, and how
/// they are held (a uuid, a VARCHAR(n), an INET: `rules::create::sql_type`), or the enum it takes its labels from.
pub(crate) async fn column_type(lake: &Lake, sql_type: &str) -> Result<(String, Option<String>, Option<crate::types::Enum>)> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let ctx = crate::column_sql::reads_types(crate::optimize::config(datafusion::prelude::SessionConfig::new())); // (TIMESTAMPTZ in UTC)
    let declared = Parser::new(&GenericDialect {}).try_with_sql(sql_type).and_then(|mut p| p.parse_data_type());
    let enumerated = match &declared {
        Ok(t) => crate::types::of(lake, t).await?,
        Err(_) => None,
    };
    let held = match &declared {
        Ok(t) => crate::rules::create::sql_type(t)?,
        Err(_) => None,
    };
    let fixed = crate::format::fixed(lake).await?; // (REAL[3] keeps its size where the lake records it: format 8)
    let plain = held.as_deref().and_then(crate::rules::create::plain_moment).map(|t| t.to_string()); // (a moment's column: its plain type, rounded to its places)
    let sql_type = match &plain {
        Some(t) => t.as_str(),
        None if enumerated.is_some() || held.is_some() => "VARCHAR", // (an enum, a uuid or a VARCHAR(n) column holds text)
        None => sql_type,
    };
    ctx.sql(&format!("CREATE TABLE t (c {sql_type})")).await?;
    crate::rules::create::whole(ctx.table("t").await?.schema().field(0).data_type())?;
    let planned = match held.as_deref().and_then(crate::column_types::stored) {
        Some(s) => crate::answer::type_name(&s), // (INET: its bytes)
        None => crate::answer::fixed_name(ctx.table("t").await?.schema().field(0).data_type(), fixed),
    };
    Ok((planned, held, enumerated))
}

/// Columns added at the end of table `name`'s entry `m` (ADR-022: a new column is stored under its name, or, if an older
/// column, renamed or dropped, is stored under that, `name~2`, `name~3`…: files are never rewritten). The put its replaced
/// rows' table (`{name}$deleted`) needs, which takes the columns too, before its `_old_version`.
async fn added_columns(lake: &Lake, name: &str, m: &mut TableMeta, columns: &[(String, String)], held: &BTreeMap<String, String>, enums: &BTreeMap<String, crate::types::Enum>) -> Result<Vec<(String, Vec<u8>)>> {
    for (c, t) in columns {
        m.add_column(c, t, held.get(c).cloned(), enums.get(c).cloned());
    }
    let del = crate::sys::deleted(name);
    Ok(match m.changed {
        true => match lake.cat.get::<TableMeta>(&table_key(&del)).await? {
            Some(mut d) => {
                d.follow_columns(m);
                vec![(table_key(&del), json(&d))]
            }
            None => vec![],
        },
        false => vec![],
    })
}

/// `ALTER TABLE name ADD COLUMN column sql_type [FIRST | AFTER b]` made to table `name`'s entry `m`, as `alter_spec` and
/// `table_def_as` make it at once, but not written: the puts that go with it (`added_columns`', and those of what reads the
/// table's columns by position, `shown_as_stored`), and those readers. A transaction keeps it until COMMIT (step 10, T3:
/// `txn::kept_ddl`), and the leader makes it again there on the entry it holds (`txn::write_changes`). Refused as at once:
/// a column there already (the caller takes IF NOT EXISTS), a place by a column it hasn't, a type a format it is published
/// in can't hold.
pub(crate) async fn column_added(lake: &Lake, name: &str, m: &mut TableMeta, column: &str, sql_type: &str, place: Option<&crate::ddl::Place>) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    ensure!(m.stored(column).is_none(), crate::rules::alter::has_column(name, column));
    // (what `table_def_as` asks of the definition with the column, which a table that is there met but for it)
    let refused = |why: String| definition(anyhow::anyhow!(why));
    crate::text::column_free(column, !m.key.is_empty()).map_err(|e| refused(e.to_string()))?;
    ensure!(m.merge.is_empty(), refused(format!("a merge table combines every column but its key: {column} needs a merge function too ({column} … MERGE sum|count|min|max)")));
    let shown = match place {
        Some(place) => {
            if let crate::ddl::Place::After(b) = place {
                ensure!(m.stored(b).is_some() && b != "_deleted", crate::rules::alter::no_column(name, b));
            }
            Some(place.put(&m.sql_names(), column).map_err(|e| crate::codes::coded("42P10", e))?)
        }
        None => None,
    };
    let (planned, held, enumerated) = column_type(lake, sql_type).await.map_err(definition)?;
    let held: BTreeMap<String, String> = held.into_iter().map(|h| (column.to_string(), h)).collect();
    let enums: BTreeMap<String, crate::types::Enum> = enumerated.into_iter().map(|e| (column.to_string(), e)).collect();
    let mut puts = added_columns(lake, name, m, &[(column.to_string(), planned)], &held, &enums).await?;
    let sql = shown.unwrap_or_else(|| m.sql_names());
    let (order, more, readers) = shown_as_stored(lake, name, m, &sql, &[column.to_string()]).await?;
    m.set_order(order);
    puts.extend(more);
    publishable(name, m)?;
    Ok((puts, readers))
}

/// Whether a table holds a row now, as the node reads it.
pub(crate) async fn holds_rows(lake: &Lake, name: &str) -> Result<bool> {
    let sql = format!("SELECT 1 FROM {} LIMIT 1", sql_name(name));
    let ctx = crate::constraints::every_row(lake, &sql, lake.visible()).await?;
    Ok(crate::engine::sql(&ctx, &sql).await?.collect().await?.iter().any(|b| b.num_rows() > 0))
}

/// `INSERT INTO t (b, a) …` as an INSERT of whole rows: the columns it names from its query, by
/// position, the others NULL (`_deleted` left for `rows` to fill), in the table's order. `VALUES`
/// stay `VALUES`, so they still go through the log.
pub async fn whole_rows(lake: &Lake, table: &str, names: &[String], query: &str, scope: &crate::rights::Scope) -> Result<String> {
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    let none = || format!("no table {table}");
    if let Some(other) = other {
        // (another database's table: the columns left out take their numbers of that one's sequences, `seq::attached`. Whoever
        // may not write it is refused here, in the words `across_write` has, before a number of it is taken. On the heap: an
        // INSERT into this lake's table holds neither that entry nor its future)
        return Box::pin(async {
            let db = table.split('.').next().unwrap_or_default();
            crate::users::across(lake, &other, db, scope).await?;
            crate::users::named_there(db, &name, &[crate::rights::Action::Insert], scope)?;
            let meta = entry_there(&other, &name).await?.with_context(none)?;
            let named = crate::seq::attached(db, &meta)?;
            whole_rows_of(lake, table, named.as_ref(), names, query, None, scope).await
        })
        .await;
    }
    let meta = match crate::txn::own_in(lake, &name) {
        Some(own) => own.with_context(none)?, // (a table this session's transaction made, or dropped)
        None => lake.cat.meta(&table_key(&name)).await?.with_context(none)?, // (as parsed: `Catalog::parsed`)
    };
    whole_rows_of(lake, table, &meta, names, query, None, scope).await
}

/// `whole_rows` for a table whose stored meta the caller holds (`meta`, as `lake` stores it, under the name `table` the
/// statement gives, or as a statement of `lake` names an attached database's: `seq::attached`): an upsert's proposed rows
/// are worked out here once, before their locks (`txn::upsert_point`).
/// `parsed`: `query`'s parse when the caller holds it (an upsert's, `change::Upsert::parsed`), else `query` is parsed here once.
pub(crate) async fn whole_rows_of(lake: &Lake, table: &str, meta: &TableMeta, names: &[String], query: &str, parsed: Option<&ast::Query>, scope: &crate::rights::Scope) -> Result<String> {
    // (one parse of the rows for every look below: the caller's, or this one; a text that doesn't parse is refused by
    // `rows_for_parsed`, after its names are checked)
    let own = if parsed.is_none() { crate::rules::rows::query(query).ok() } else { None };
    match parsed.or(own.as_deref()) {
        Some(p) => {
            let whole = whole_of(lake, table, meta, names, query, p, scope).await?;
            // (rows of a `VALUES` keep their tree with their text, as `rows_text` keeps a statement's own, where so many are kept)
            Ok(match (whole.cells() <= crate::parsed::MOST_EXPRESSIONS).then(|| whole.trees()).flatten() {
                Some(rows) => {
                    let rows = rows.into_iter().map(ast::Parens::with_empty_span).collect();
                    rows_text(Box::new(crate::text::query_of(ast::SetExpr::Values(ast::Values { explicit_row: false, value_keyword: false, rows }))))
                }
                None => whole.sql(),
            })
        }
        None => {
            let columns = crate::rules::rows::row_columns(meta.logical_columns().into_iter().map(|(c, _)| c), names);
            let default = |c: &str| crate::rules::rows::default_sql(meta, c);
            crate::rules::rows::rows_for_parsed(table, &columns, names, query, None, &default, scope)
        }
    }
}

/// `whole_rows_of` with the rows' parse (`parsed`, required), kept as its values when it is a `VALUES` (`rules::rows::Whole`):
/// an upsert's proposed rows go to the literal reader as trees (`change::proposed_rows`), not printed and parsed again.
pub(crate) async fn whole_of<'q>(lake: &Lake, table: &str, meta: &TableMeta, names: &[String], query: &str, parsed: &'q ast::Query, scope: &crate::rights::Scope) -> Result<crate::rules::rows::Whole<'q>> {
    let columns = crate::rules::rows::row_columns(meta.logical_columns().into_iter().map(|(c, _)| c), names);
    let order = crate::rules::rows::row_columns(meta.sql_order(), names); // (SQL's order: what a row without a column list gives, first to last)
    let names = if names.is_empty() { implicit(&order, crate::rules::rows::query_width(parsed)) } else { names }; // (`INSERT INTO t VALUES (1, DEFAULT)`: the columns its rows give)
    let default = |c: &str| crate::rules::rows::default_sql(meta, c);
    let numbers = crate::seq::numbers(meta);
    let values = crate::rules::rows::values_of(parsed).filter(|_| numbers);
    // (what a `currval` or `lastval()` in the rows answers goes by where it stands among the numbers taken here: `seq::places`)
    let asked = match numbers && crate::seq::asks(query) {
        true if values.is_some() => Box::pin(crate::seq::asked_of(lake, parsed, scope)).await?,
        true if !crate::seq::calls(query) => Box::pin(crate::seq::asked_of(lake, parsed, scope)).await.unwrap_or_default(), // (one a column names is worked out as the rows are)
        _ => Default::default(),
    };
    if let Some(v) = values {
        // (`nextval` in rows of VALUES: taken here, in the rows' order: `seq::taken`)
        let used = std::cell::RefCell::new(vec![]);
        crate::rules::rows::whole_for(table, &columns, names, query, parsed, &|c| default(c).inspect(|d| used.borrow_mut().push(d.clone())), scope)?;
        let used = used.into_inner();
        let places = if asked.is_empty() { vec![] } else { crate::seq::places(meta, v, names, &columns, &asked) };
        let before = crate::seq::before(lake, &asked, &crate::seq::from_before(&places)).await?;
        let taken = crate::seq::taken(lake, &used, scope).await?;
        let answered = crate::seq::answered(v, &places, &before, &taken);
        let taken = std::cell::RefCell::new(taken);
        let mut whole = crate::rules::rows::whole_for(table, &columns, names, query, parsed, &|c| default(c).map(|d| crate::seq::put(&d, &mut taken.borrow_mut())), scope)?;
        whole.fill(names, answered);
        return Ok(whole);
    }
    if !asked.is_empty() {
        // (a query's rows are worked out before the numbers its table takes for them)
        let numbers = crate::seq::before(lake, &asked, &asked.keys().collect::<Vec<_>>()).await?;
        let mut told = parsed.clone();
        crate::seq::written(&mut told, &numbers);
        let sql = crate::rules::rows::whole_for(table, &columns, names, &crate::text::print(&told), &told, &default, scope)?.sql();
        return Ok(crate::rules::rows::Whole::Sql(sql));
    }
    crate::rules::rows::whole_for(table, &columns, names, query, parsed, &default, scope)
}

/// A plain INSERT (no column list) into a table that moved a column (`TableMeta::set_order`), as the INSERT that names the
/// columns its rows fill: SQL's first ones, as `SELECT *` lists them. Below the doors, a query without a column list
/// fills the columns as stored (`rows_sql`, `write_rows`), so this is the one place SQL's order is put in. Every other
/// statement, and every INSERT into a table that never moved a column, as it is, but for one whose rows ask for a number of
/// the session's where the table takes some (`seq::asks_among`), and one into another database's table that takes numbers:
/// with its columns named, `whole_rows` alone fills the rest, by that database's sequences. With it, for a plain INSERT into this
/// lake's table: the table and the order its values go by (`TableMeta::placed`), which the leader checks
/// (`log::placed_for`). A MERGE that puts values by position (`Merge::by_position`: an `INSERT … ON CONFLICT` or `INSERT OR …`
/// without a column list) puts SQL's order in itself, and is checked the same way: its node may not have seen a move either
/// (11-07 audit M1).
pub(crate) async fn in_sql_order(lake: &Lake, stmt: Stmt, scope: &crate::rights::Scope) -> Result<(Stmt, Option<(String, u64)>)> {
    let t = match &stmt {
        Stmt::Insert(t, _) => t.clone(),
        Stmt::Merge(m) if m.by_position() => m.target.clone(),
        _ => return Ok((stmt, None)),
    };
    let Ok((other, name)) = crate::ddl::resolve(lake, &t).await else { return Ok((stmt, None)) }; // (refused by name further on)
    let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { return Ok((stmt, None)) };
    let placed = Some((name, meta.placed()));
    let Stmt::Insert(t, q) = &stmt else { return Ok((stmt, placed)) };
    let numbered = || if other.is_none() { crate::seq::asks_among(&meta, q) } else { crate::seq::numbers(&meta) };
    if !meta.moved() && !numbered() {
        return Ok((stmt, placed));
    }
    let names = filled(lake, &meta, t, q, scope).await?;
    Ok((Stmt::InsertInto(t.clone(), names, q.clone()), placed))
}

/// Table `name`'s entry as a statement of this session reads it: in `other` (an attached lake) as that lake has it; here, its
/// transaction's own if it made the table, none if it dropped it (`txn::own_in`), else the lake's.
pub(crate) async fn entry_as_read(lake: &Lake, other: Option<&Lake>, name: &str) -> Result<Option<Arc<TableMeta>>> {
    if let Some(own) = other.is_none().then(|| crate::txn::own_in(lake, name)).flatten() {
        return Ok(own);
    }
    other.unwrap_or(lake).cat.meta(&table_key(name)).await
}

/// The columns a query without a column list fills, in SQL's order: as many as it gives (planned, when its text doesn't say).
pub(crate) async fn filled(lake: &Lake, meta: &TableMeta, table: &str, query: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let order = crate::rules::rows::row_columns(meta.sql_order(), &[]);
    let width = match crate::rules::rows::rows_width(query) {
        Some(w) => w,
        None => {
            let df = crate::engine::sql_from(&crate::pg_catalog::session_for_write(lake, query, None, scope).await?, &crate::sys::planned(query)?, None, &[]).await?; // (its source query: its columns noted)
            df.schema().fields().len()
        }
    };
    if width > order.len() {
        return Err(crate::rules::rows::width_refused(table, order.len(), width));
    }
    Ok(order[..width].to_vec())
}

/// An INSERT's query takes its columns by position, so the same column twice is fine
/// (`INSERT INTO t SELECT v, v FROM …`): the second one gets a name of its own for DataFusion.
fn distinct_names(q: &mut ast::Query) {
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return };
    let mut seen = std::collections::HashSet::new();
    for (i, item) in s.projection.iter_mut().enumerate() {
        if let ast::SelectItem::UnnamedExpr(e) = item {
            if !seen.insert(e.to_string()) {
                *item = ast::SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::new(format!("__pondra_{i}")) };
            }
        }
    }
}

/// An INSERT's query as its text. A `VALUES` keeps its tree as that text's parse (`text::text_kept`): the literal reader takes
/// its values from it (`literals::literal_rows`), and a long INSERT's rows are parsed once.
fn rows_text(q: Box<ast::Query>) -> String {
    match *q.body {
        ast::SetExpr::Values(_) => crate::text::text_kept(vec![Statement::Query(q)]),
        _ => crate::text::print(&*q),
    }
}

/// A CREATE [OR REPLACE] TABLE … AS's query, as the INSERT that fills its table takes it: by position too (`(a, b) AS SELECT 1, 1`).
pub(crate) fn filling(q: &ast::Query) -> String {
    let mut q = q.clone();
    distinct_names(&mut q);
    crate::text::print(&q)
}

/// `CHECKPOINT` (DuckDB's word for it): tier every table's log into Parquet now, and write the
/// catalog down, so what other engines read is up to date.
pub fn checkpoint(sql: &str) -> bool {
    let code: String = sql.lines().map(|l| l.split("--").next().unwrap_or("")).collect::<Vec<_>>().join(" "); // (comments aside)
    code.trim().trim_end_matches(';').trim().eq_ignore_ascii_case("checkpoint")
}

/// `UNDROP <kind> name` (Snowflake's, Databricks'): what was dropped last under that name, back (ADR-043; a definition's:
/// `undrop.rs`), and `UNDROP FILE 'path'`: a deleted file's newest version, back (`files::undrop`). The kinds are those
/// whose verbs the registry lists UNDROP among (`objects::Kind`), so a kind that keeps its drops is undropped with no edit
/// here. Any other is refused by name: Databricks' `WITH ID` and volumes, a kind whose drop is final (dropping one is how
/// access is cut), and a kind whose drops aren't kept yet.
fn undrop(sql: &str) -> Stmt {
    use std::sync::LazyLock;
    // (the kinds kept: `UNDROP <kind> name` read; the kinds a DROP takes, to name the one asked; the kept kinds, listed)
    static WORDS: LazyLock<(regex::Regex, regex::Regex, String)> = LazyLock::new(|| {
        let kinds = |undrops: bool| {
            let mut ks: Vec<&str> = crate::objects::all_kinds().filter(|k| k.verbs.contains(&"DROP") && (!undrops || k.verbs.contains(&"UNDROP"))).map(|k| k.name).collect();
            ks.order_by_key(|k| std::cmp::Reverse(k.len())); // ("table function" before "table")
            ks.iter().map(|k| k.replace(' ', r"\s+")).collect::<Vec<_>>().join("|")
        };
        let mut listed: Vec<String> = crate::objects::all_kinds().filter(|k| k.verbs.contains(&"UNDROP")).map(|k| k.name.to_uppercase()).collect();
        listed.sort();
        let re = |p: String| regex::Regex::new(&p).expect("a regex");
        (
            re(format!(r#"(?is)^\s*UNDROP\s+({})\s+([\w."-]+)\s*;?\s*$"#, kinds(true))),
            re(format!(r"(?is)^\s*UNDROP\s+({}|\w+)\b(.*)$", kinds(false))),
            listed.join(", "),
        )
    });
    static FILE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^\s*UNDROP\s+FILE\s+'((?:[^']|'')*)'\s*;?\s*$").expect("a regex"));
    static WITH_ID: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)\bWITH\s+ID\b").expect("a regex"));
    let (kept, named, kinds) = &*WORDS;
    if let Some(c) = kept.captures(sql) {
        let (kind, name) = (c[1].split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase(), crate::text::object_of(&c[2]));
        return Stmt::Ddl(vec![match kind.as_str() {
            "table" => crate::ddl::Ddl::Undrop { name },
            _ => crate::ddl::Ddl::UndropKept { kind, name },
        }]);
    }
    if let Some(c) = FILE.captures(sql) {
        return Stmt::UndropFile(c[1].replace("''", "'"));
    }
    let (kind, rest) = named.captures(sql).map_or((String::new(), String::new()), |c| (c[1].split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase(), c[2].to_string()));
    let word = kind.to_uppercase();
    let what = format!("UNDROP <kind> name brings back what was dropped last under the name, for {kinds}, and UNDROP FILE 'path' a deleted file (pondra.dropped lists what can come back, with the UNDROP for each)");
    const VOLUME: &str = "is Databricks': here a volume's files are the lake's own (files/), and UNDROP FILE 'path' brings back one deleted (pondra.dropped lists them)";
    let foreign = |why: String| Stmt::Refused("0A000", why);
    let registry = crate::objects::kind(&kind);
    match kind.as_str() {
        "volume" if WITH_ID.is_match(&rest) => foreign(format!("UNDROP VOLUME … WITH ID {VOLUME}")),
        "volume" => foreign(format!("UNDROP VOLUME {VOLUME}")),
        _ if WITH_ID.is_match(&rest) => foreign(format!("UNDROP {word} … WITH ID is Databricks': UNDROP {word} name brings back the newest dropped under that name, and to reach an earlier one, rename what came back and run it again (pondra.dropped lists each, with the UNDROP that brings it back)")),
        "user" | "role" | "identity provider" | "share" | "recipient" => foreign(format!("a dropped {kind} stays dropped, as dropping one is how access is cut: CREATE {word} makes one again")),
        "file" => Stmt::Refused("42601", "UNDROP FILE 'path': the deleted file's path in quotes, as pondra.dropped lists it".into()),
        _ if registry.is_some_and(|k| k.verbs.contains(&"UNDROP")) => Stmt::Refused("42601", format!("UNDROP {word} name: the {kind} dropped last under that name, back (pondra.dropped lists those kept)")),
        _ if registry.is_some() => foreign(format!("UNDROP {word} is not supported yet: {what}")),
        _ => Stmt::Refused("42601", what),
    }
}

/// Does a write to this table go through the log? Keyed tables' do (new versions), and so does
/// every `INSERT … VALUES` (a few rows each: a Parquet file apiece would pile up — the log gathers
/// them into one per tiering round). Other INSERTs' rows go through it while they are few (`few.rs`:
/// known once they have run), and are else written as Parquet, committed through the log as files
/// (`adopt::file`), which the views and tasks that follow the table take as they take the log's rows.
fn through_log(meta: &TableMeta, stmt: &Stmt) -> bool { !meta.key.is_empty() || matches!(stmt, Stmt::Insert(_, q) if values(q)) }

/// Is an INSERT's query `VALUES …`?
fn values(query: &str) -> bool { first_word(query).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("values")) }

/// A write sent to the Postgres door with others and no BEGIN (`txn::sent_together`, ADR-087): in the transaction of theirs
/// (`txn::together`) if that can hold it, else by itself, once what they wrote so far has landed (`txn::apart`). One that is
/// refused whatever it is sent with does neither, so its error undoes what came before it.
/// (Boxed where it is made: a write sent alone, or in a transaction, holds none of it.)
fn together<'a>(app: &'a crate::app::App, stmt: &'a Stmt, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        match held_together(app, stmt, by).await? {
            Some(true) => crate::txn::together(app).await,
            Some(false) => crate::txn::apart(app).await,
            None => Ok(()),
        }
    })
}

/// Can the transaction of the statements sent with `stmt` hold it till their end (`together`), and lose nothing by it: its rows
/// go through no more memory than they do alone, and no writer that waits for nothing (`locks::passes`) can refuse them all at
/// their end with a change of theirs? None: it is refused either way.
///
/// Held: DDL a transaction keeps (`txn::kept_ddl`), an INSERT that goes through the log, and an UPDATE, DELETE or one-key upsert
/// of a keyed table, which every such write locks its rows for. Not held: what its leader works out (`changes`: a table with no
/// key, an enforced UNIQUE, or a view kept from each of its changes, a MERGE of many rows), what streams as files (an INSERT … SELECT into a table with no key), a
/// merge table's rows, which others add to with no lock, and what another lake, engine or node writes.
async fn held_together(app: &crate::app::App, stmt: &Stmt, by: &crate::auth::Principal) -> Result<Option<bool>> {
    let (lake, open) = (&app.lake, crate::txn::open());
    if matches!(stmt, Stmt::Invalid(_) | Stmt::Refused(..)) {
        return Ok(None);
    }
    if app.members.by_inbox() || app.members.reader() || !app.members.keeps_records() || crate::backup::frozen(lake) {
        return Ok(Some(false)); // (as each is written, or refused, alone)
    }
    let query = match stmt {
        Stmt::Insert(_, q) | Stmt::InsertInto(_, _, q) => Some(q),
        Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) => None,
        // (a query or a FOREIGN KEY reads the lake as it is, so what it may name lands first)
        Stmt::Create(c) => return Ok(Some(!c.or_replace && !(open && (c.query.is_some() || crate::rules::create::references(c))) && !made_elsewhere(c, lake).await?)),
        Stmt::AddColumn(t, ..) | Stmt::AddFilled(t, _, None, _) | Stmt::Retype(t, _) => return Ok(Some(alter_held(lake, t).await?)),
        Stmt::Ddl(ds) => {
            use crate::ddl::Ddl;
            return Ok(match &ds[..] {
                ds if ds.iter().any(|d| matches!(d, Ddl::DropTable { made_by: Some(_), .. })) => None, // (a CREATE TABLE … AS's own, after it failed: `Undo`)
                [Ddl::AlterColumn { table, .. }] | [Ddl::RenameTable { name: table, .. }] => Some(alter_held(lake, table).await?),
                [_] => Some(true),
                ds => Some(ds.iter().all(|d| matches!(d, Ddl::DropTable { .. })) || ds.iter().all(|d| matches!(d, Ddl::DropView { .. }))), // (all of it or none)
            });
        }
        _ => return Ok(Some(false)),
    };
    let table = stmt.table();
    if by.scope.own(&table).is_some() || crate::ext_names::spec(&table).is_some() || crate::ext::outside_target(lake, &table).await?.is_some() {
        return Ok(Some(false));
    }
    let Ok((other, name)) = crate::ddl::resolve(lake, &table).await else { return Ok(None) };
    if other.is_some() {
        return Ok(Some(false));
    }
    if let Some(view) = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await? {
        return Ok(view.external.then_some(false)); // (a view of a folder takes an INSERT as a new file: `ext::view_write`)
    }
    let mut entry = entry_as_read(lake, None, &name).await?;
    if entry.is_none() {
        seen_here(app).await; // (a table made through another node a moment ago: as `run_listed` looks again)
        entry = entry_as_read(lake, None, &name).await?;
    }
    let Some(meta) = entry else { return Ok(None) };
    let streams = query.is_some_and(|q| meta.key.is_empty() && !values(q) && !crate::returning::asked() && by.scope.rows(&crate::rights::Privilege::Insert, &name).is_none());
    if streams || !meta.ids || meta.kept_by().is_some() || crate::txn::renamed_there(&name) {
        return Ok(Some(false));
    }
    if open && lake.cat.meta(&table_key(&name)).await?.is_none() {
        return Ok(Some(true)); // (a table made since, which nobody else writes yet)
    }
    let insert = query.map(|_| Stmt::Insert(table.clone(), String::new())); // (its columns and its rows don't decide it)
    Ok(Some(meta.merge.is_empty() && changes(lake, insert.as_ref().unwrap_or(stmt), &by.scope).await?.is_none()))
}

/// `held_together` of an ALTER of `table`. Not one renamed since, or made with a key and written since: a transaction carries
/// that out at once. Nor one the Iceberg REST door defines too: its lock is the transaction's that keeps the ALTER (`defining`),
/// and one that runs by itself holds its own.
async fn alter_held(lake: &Lake, table: &str) -> Result<bool> {
    if crate::txn::renamed_here(lake, table).await? {
        return Ok(false);
    }
    let Ok((None, name)) = crate::ddl::resolve(lake, table).await else { return Ok(true) }; // (refused by its name, or another lake's: `listed_in_order`)
    Ok(!lake.cat.meta(&table_key(&name)).await?.is_some_and(|m| door_defines(&m)))
}

/// Does another format keep the table `c` makes (`kept_format`)? No transaction makes one (`kept_refused`).
async fn made_elsewhere(c: &ast::CreateTable, lake: &Lake) -> Result<bool> {
    let Ok(d) = crate::rules::create::declared(c) else { return Ok(false) }; // (refused as the table is defined)
    let format = match d.options.get("table_format") {
        Some(f) => crate::set::table_format_named(f)?,
        None => crate::set::table_format(lake, crate::text::split(&crate::ddl::resolve(lake, &object(&c.name)).await?.1).0).await?.0,
    };
    Ok(format != "pondra")
}

/// Do views or streaming tasks follow this table?
pub async fn follows(lake: &Lake, table: &str) -> Result<bool> {
    let views = crate::views::VIEWS.all(&lake.cat).await?.into_iter().any(|(_, v)| v.follows(table));
    Ok(views || crate::tasks::STREAMS.all(&lake.cat).await?.into_iter().any(|(_, t)| t.source == table))
}

/// Run a row query here, its rows shaped once for `t`, the table `name` (`shaped`): in the table's column order and types,
/// with `how` saying which rules they meet. `lake` is the table's own: the one a DEFAULT's `nextval` takes its values from.
pub async fn rows(lake: &Lake, ctx: &SessionContext, t: &Arc<crate::rules::Table>, name: &str, sql: &str, how: crate::rules::How, scope: &crate::rights::Scope) -> Result<crate::rules::Shaped> {
    shaped(lake, t, name, planned(ctx, &t.schema, sql).await?, how, scope).await
}

/// A query's rows as planned in `ctx`, before they fit the table (`rows`); None when it gives none.
pub(crate) async fn planned(ctx: &SessionContext, target: &SchemaRef, sql: &str) -> Result<Option<RecordBatch>> {
    let sql = &values_typed(sql, target);
    let one; // (`nextval` numbers `VALUES` in their order, as Postgres does: one partition)
    let ctx = match crate::seq::calls(sql) {
        true => {
            let mut state = ctx.state();
            state.config_mut().options_mut().execution.target_partitions = 1;
            one = SessionContext::new_with_state(state);
            &one
        }
        false => ctx,
    };
    let df = match crate::engine::rows_from(ctx, &crate::sys::planned(&crate::routines::rows_apart(sql))?).await { // (its source query: its columns noted)
        Err(e) if !crate::untyped::mixed(&format!("{e:#}")) => return Err(e),
        Ok(df) if !widened(df.logical_plan(), target) => df,
        // (a column's rows are of two types: read again, each as the table's column says)
        _ => crate::engine::sql_from(ctx, &crate::sys::planned(&crate::routines::rows_apart(&values_told(sql, target)))?, None, &[]).await?,
    };
    let batches = df.collect().await?;
    let Some(first) = batches.first() else { return Ok(None) };
    let all = concat_batches(&first.schema(), &batches)?;
    Ok(Some(crate::zones::given(all, zone_of(ctx).as_deref())?)) // (a text for a TIMESTAMPTZ column is read in the zone it was planned in)
}

/// The zone `ctx` plans in, where it isn't UTC: the one its rows' texts are read in as they are fitted (`zones::given`).
pub(crate) fn zone_of(ctx: &SessionContext) -> Option<String> { crate::zones::elsewhere(ctx.copied_config().options()) }

/// A query's rows (`all`; None: it gave none) shaped once for `t`, the table `name` (`rules::shape`): by position, the
/// columns left out at the end given their DEFAULT, held forms, the checks, and for `How::Insert` no key twice. `home` is the
/// table's own lake: the one a DEFAULT's `nextval` takes its values from.
async fn shaped(home: &Lake, t: &Arc<crate::rules::Table>, name: &str, all: Option<RecordBatch>, how: crate::rules::How, scope: &crate::rights::Scope) -> Result<crate::rules::Shaped> {
    crate::rules::shape(t, name, positional(t, all), how, &crate::defaults::Node::new(home, scope)).await
}

/// A query's rows as `rules::shape` takes them: by position, or none (`all` None), in the table's columns already.
pub fn positional(t: &crate::rules::Table, all: Option<RecordBatch>) -> crate::rules::Rows {
    match all {
        Some(all) => crate::rules::Rows::Positional(all),
        None => crate::rules::Rows::Whole(RecordBatch::new_empty(t.schema.clone())),
    }
}

/// An INSERT's rows into `t`'s table `name`, from `sql` (its rows' query), shaped once for `t` (`shaped`). A `VALUES` of
/// literals is built here as DataFusion would plan it, with no session (`literals.rs`); anything else is planned in a session
/// of `lake` as of `upto` (`files`: this machine's files too). `home` is the table's own lake: the one a DEFAULT's `nextval`
/// takes its values from.
#[allow(clippy::too_many_arguments)]
///
/// A writer a grant's filter on the table's rows for INSERT holds writes rows it holds only: each shaped row must meet it, or
/// the INSERT is refused, 42501 (`row_filter::holds`, step 6 piece 5c-2: Postgres's WITH CHECK). An upsert's proposed rows
/// are checked so, whether or not they are inserted, as Postgres checks them. A table of another lake keeps that lake's
/// rules (`on_node_listed` refuses a filter here on one).
pub async fn rows_of(lake: &Lake, home: &Lake, t: &Arc<crate::rules::Table>, name: &str, sql: &str, upto: Option<u64>, files: bool, how: crate::rules::How, scope: &crate::rights::Scope) -> Result<crate::rules::Shaped> {
    rows_from(lake, home, t, name, rows_raw(lake, t, sql, upto, files, scope).await?, how, scope).await
}

/// `rows_of` for rows already made (`all`: a query's rows by position, None: it gave none): shaped once for `t` and held to
/// the writer's INSERT row filter, as `rows_of` does them.
pub(crate) async fn rows_from(lake: &Lake, home: &Lake, t: &Arc<crate::rules::Table>, name: &str, all: Option<RecordBatch>, how: crate::rules::How, scope: &crate::rights::Scope) -> Result<crate::rules::Shaped> {
    let rows = shaped(home, t, name, all, how, scope).await?;
    if std::ptr::eq(lake, home) {
        held(lake, name, rows.rows(), &t.typed, scope).await?;
    }
    Ok(rows)
}

/// An INSERT's rows from `sql`, before they fit `t` (`positional`; None: it gave none): a `VALUES` of literals built here
/// as DataFusion would plan it, with no session (`literals.rs`); anything else planned in a session of `lake` as of `upto`
/// (`files`: this machine's files too).
pub async fn rows_raw(lake: &Lake, t: &crate::rules::Table, sql: &str, upto: Option<u64>, files: bool, scope: &crate::rights::Scope) -> Result<Option<RecordBatch>> {
    if let Some(all) = crate::literals::literal_rows(sql, &t.schema) {
        return Ok(Some(all));
    }
    rows_planned(lake, t, sql, upto, files, scope).await
}

/// `rows_raw`'s planned way: `sql` planned in a session of `lake` as of `upto` (`files`: this machine's files too), for rows
/// the literal reader has already said no to (`change::proposed_rows`, whose trees it read), so it isn't asked again.
pub(crate) async fn rows_planned(lake: &Lake, t: &crate::rules::Table, sql: &str, upto: Option<u64>, files: bool, scope: &crate::rights::Scope) -> Result<Option<RecordBatch>> {
    let ctx = crate::pg_catalog::session_for_write(lake, sql, upto, scope).await?;
    let ctx = if files { crate::engine::with_files(ctx) } else { ctx };
    planned(&ctx, &t.schema, sql).await
}

/// Rows a writer a grant's filter on `name`'s rows for INSERT holds may insert: each must meet it, or the write is refused,
/// 42501 (`row_filter::holds`: Postgres's WITH CHECK). Every SQL path that works out an INSERT's rows asks it: `rows_of`,
/// and a table with an enforced UNIQUE's, checked on its leader (`change::inserted`).
pub async fn held(lake: &Lake, name: &str, rows: &RecordBatch, typed: &datafusion::arrow::datatypes::SchemaRef, scope: &crate::rights::Scope) -> Result<()> {
    match scope.rows(&crate::rights::Privilege::Insert, name) {
        Some(f) => {
            let marked = rows.clone().with_schema(typed.clone())?; // (marked as the table's columns are: a filter compares a jsonb as one)
            crate::row_filter::holds(&lake.session_with(1), name, std::slice::from_ref(&marked), &f, "INSERT").await
        }
        None => Ok(()),
    }
}

/// An INSERT's `VALUES` with each value for a DOUBLE, REAL or DECIMAL column cast to that column's
/// type, as Postgres takes them. DataFusion first makes one type of a VALUES column's rows, and
/// `1e20` and `1e-20`, both decimals to it, made a DECIMAL(38, 20) that couldn't hold the first,
/// though the column was a DOUBLE. Values fill the table's columns as `rows` fills them: by position, or, in the
/// `SELECT * FROM (VALUES …) AS __pondra_v(…)` that `rules::rows::rows_for` makes for a list naming the delete marker, by name.
fn values_typed<'a>(sql: &'a str, target: &datafusion::arrow::datatypes::Schema) -> std::borrow::Cow<'a, str> {
    let quoted = |s: String| ast::Expr::value(ast::Value::SingleQuotedString(s));
    values_read(sql, target, &measured, &|e, t| match t {
        DataType::Float64 => crate::text::cast(e, ast::DataType::DoublePrecision), // (a cast as a query writes one: `casts::Rounds` refuses a constant past its range)
        DataType::Float32 => crate::text::cast(e, ast::DataType::Real),
        t => crate::text::function("arrow_cast", vec![e, quoted(t.to_string())]),
    })
}

/// A DOUBLE, a REAL or a DECIMAL: what `values_typed` casts a value to.
fn measured(t: &DataType) -> bool { t.is_floating() || t.is_decimal() }

/// An INSERT's `VALUES`, one of whose columns holds rows of two types, with each row's value read as its table's column says,
/// where one type for them all would say another (Postgres reads each alone): a bare text is of its column's type
/// (`TIMESTAMP '2024-01-01'` beside `'2024-01-01 00:00+05'`, for a TIMESTAMPTZ), and a value for a text column is its text
/// (`1.5` beside `2.25` is `1.5`, where both as a DECIMAL(3,2) made it `1.50`). A type no cast here names is left to
/// `untyped::values`, which goes by the other rows.
fn values_told<'a>(sql: &'a str, target: &datafusion::arrow::datatypes::Schema) -> std::borrow::Cow<'a, str> {
    use crate::zones::worded;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    use DataType::*;
    let timed = |t: &DataType| matches!(t, Boolean | Date32 | Timestamp(..) | Time32(_) | Time64(_) | Interval(_) | Binary | LargeBinary | BinaryView | List(_));
    let named = |t: &DataType| match t {
        Time32(_) | Time64(_) => Some(ast::DataType::Time(None, ast::TimezoneInfo::None)), // (DataFusion plans no `time(6)`, a column's)
        t => Parser::new(&GenericDialect {}).try_with_sql(&crate::type_names::name(t)).and_then(|mut p| p.parse_data_type()).ok(),
    };
    values_read(sql, target, &|t| worded(t) || timed(t), &|e, t| match (crate::untyped::quoted(&e).map(String::from), worded(t)) {
        (Some(_), true) => e,
        (None, true) if crate::untyped::untold(&e) => e,
        // (written as a cast to VARCHAR writes it; `arrow_cast` leaves behind what the value's column was marked, a jsonb's)
        (None, true) => crate::text::function("arrow_cast", vec![crate::text::cast(e, ast::DataType::Varchar(None)), ast::Expr::value(ast::Value::SingleQuotedString("Utf8".into()))]),
        (Some(text), false) => {
            let read = named(t).and_then(|to| match t {
                List(_) => crate::pg_text::array_of(&text, &to).ok(), // (a malformed one is refused as the others' type reads it)
                _ => Some(crate::text::cast(e.clone(), to)),
            });
            read.unwrap_or(e)
        }
        (None, false) => e,
    })
}

/// An INSERT's `VALUES` (`values_of`) with each value for a column of a type `wanted` as `read` gives it for that type. Any
/// other query, and one for a table with no such column, is as it was.
fn values_read<'a>(sql: &'a str, target: &datafusion::arrow::datatypes::Schema, wanted: &dyn Fn(&DataType) -> bool, read: &dyn Fn(ast::Expr, &DataType) -> ast::Expr) -> std::borrow::Cow<'a, str> {
    let values = first_word(sql).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("values") || w.eq_ignore_ascii_case("select"));
    if !values || !target.fields().iter().any(|f| wanted(f.data_type())) {
        return sql.into();
    }
    let parse = |s: &str| crate::parsed::query(s);
    let Ok(mut q) = parse(sql) else { return sql.into() };
    let Some((v, names)) = values_of(&mut q) else { return sql.into() };
    let fields: Vec<Option<&datafusion::arrow::datatypes::Field>> = match names {
        Some(names) => names.iter().map(|n| target.field_with_name(n).ok()).collect(),
        None => by_position(target).map(|f| Some(&**f)).collect(),
    };
    for row in &mut v.rows {
        for (e, f) in row.content.iter_mut().zip(fields.iter().copied()) {
            let Some(f) = f.filter(|f| wanted(f.data_type())) else { continue };
            *e = read(std::mem::replace(e, ast::Expr::Value(ast::Value::Null.into())), f.data_type());
        }
    }
    crate::text::sql(&Statement::Query(q)).into()
}

/// Whether `plan`, an INSERT's `VALUES`, gives a text column values of two types as one of theirs (`1.5` and `2.25` as a
/// DECIMAL(3,2), `'x'` and `1` as an integer): their texts then aren't the ones written (`values_told`). Its columns' types
/// say so but for such a column, so no row is looked at for any other.
fn widened(plan: &datafusion::logical_expr::LogicalPlan, target: &datafusion::arrow::datatypes::Schema) -> bool {
    use crate::zones::worded;
    use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Values};
    fn list(plan: &LogicalPlan) -> Option<&Values> {
        match plan {
            LogicalPlan::Values(v) => Some(v),
            LogicalPlan::Projection(p) => list(&p.input),
            LogicalPlan::SubqueryAlias(a) => list(&a.input),
            _ => None,
        }
    }
    let Some(v) = list(plan).filter(|v| v.schema.fields().len() == plan.schema().fields().len()) else { return false };
    let bare = matches!(plan, LogicalPlan::Values(_)); // (by position; else `rules::rows::rows_for` names them: `values_of`)
    let none = datafusion::common::DFSchema::empty();
    v.schema.fields().iter().enumerate().any(|(j, made)| {
        let t = made.data_type();
        let column = if bare { by_position(target).nth(j).map(|f| &**f) } else { target.field_with_name(plan.schema().field(j).name()).ok() };
        if t.is_null() || worded(t) || !column.is_some_and(|f| worded(f.data_type())) {
            return false;
        }
        let own = |e: &Expr| match e {
            Expr::Literal(v, _) if v.is_null() => None,
            Expr::Cast(c) if c.field.data_type() == t => c.expr.get_type(&none).ok(), // (the cast that made it one: `LogicalPlanBuilder::values`)
            e => e.get_type(&none).ok(),
        };
        let mut types = v.values.iter().filter_map(|row| own(&row[j]).filter(|t| !t.is_null()));
        types.next().is_some_and(|first| types.any(|t| t != first))
    })
}

/// The `VALUES` a query is (with no names), or the one `rules::rows::rows_for` wraps for a list naming the delete marker
/// (`SELECT * FROM (VALUES …) AS __pondra_v(names)`), with the names its columns have.
fn values_of(q: &mut ast::Query) -> Option<(&mut ast::Values, Option<Vec<String>>)> {
    match q.body.as_mut() {
        ast::SetExpr::Values(v) => Some((v, None)),
        ast::SetExpr::Select(s) => {
            let [ast::TableWithJoins { relation: ast::TableFactor::Derived { subquery, alias: Some(alias), .. }, joins }] = s.from.as_mut_slice() else { return None };
            if !joins.is_empty() || alias.name.value != crate::rules::rows::LISTED {
                return None;
            }
            let ast::SetExpr::Values(v) = subquery.body.as_mut() else { return None };
            Some((v, Some(alias.columns.iter().map(|c| c.name.value.clone()).collect())))
        }
        _ => None,
    }
}

// ---------------------------------------------------------------- bulk INSERT into append tables

/// The files one INSERT wrote (`job`: a retried job is recorded once).
#[derive(Serialize, Deserialize, Clone)]
pub struct Files {
    table: String,
    job: String,
    columns: Vec<(String, String)>,
    pub files: Vec<DataFile>,
    /// An INSERT without a column list: the order its node put the values by (`log::placed_for`), which `record` checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    placed: Option<u64>,
    /// What the table's checks that keep or leave out a row did with its rows (`shaped_stream`), committed with its files.
    #[serde(default, skip_serializing_if = "Checked::is_empty")]
    checked: Checked,
    /// Who made its rows (W1, `log::By`), set where they go to be recorded: its file commit names them (`Filed::by`). A
    /// leader from before drops it unread (no `deny_unknown_fields` here) and the commit names nobody, as every one before
    /// W1: so no format gate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<crate::log::By>,
    /// The table they were written for (`Written::of`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    of: Option<Itself>,
    /// When its write began, by its bucket's clock (`Lake::bucket_ms`): `adopt::FileCommit::began`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) began: Option<i64>,
    /// The COPY INTO files they were made of together (`load_together`): each one's job, the first `job` itself, and its rows. Empty:
    /// one write's, `job`'s. A leader from before never sees them (`Request::http`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    loads: Vec<(String, u64)>,
}

/// The rows a bulk write wrote into the table's folder (`write_rows_as`): their columns, stored names and types; their files;
/// what the table's checks that keep or leave out a row did with them, which the leader commits with the files; and the table
/// it was, by its entry as they were written (None: none had the name, or a node from before 12-22 wrote them).
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Written {
    pub columns: Vec<(String, String)>,
    pub files: Vec<DataFile>,
    #[serde(default, skip_serializing_if = "Checked::is_empty")]
    pub checked: Checked,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<Itself>,
    /// `Files::loads`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub loads: Vec<(String, u64)>,
}

/// What a bulk write's checks did (`shaped_stream`): the checks its rows went through (every one the table had as they were
/// written, so the leader can tell they still are its checks: `Files::findings`), and what those that keep or leave out a row
/// found. Plain data, so a member's share sends it to its coordinator, and a node to its leader.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Checked {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    applied: Vec<String>,
    /// The CHECKs, NOT NULLs and VARCHAR lengths (`log::Part::held`): None from a node from before 12-22, whose rows aren't refused for them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    found: Option<crate::rules::Found>,
}

impl Checked {
    fn is_empty(&self) -> bool { self.applied.is_empty() && self.held.is_none() && self.found.is_none() }

    /// The checks of `meta`, the entry its rows were written for: nothing found yet.
    pub(crate) fn against(meta: &TableMeta) -> Checked {
        let crate::log::Against { ids, held, .. } = meta.against();
        Checked { applied: ids, held: Some(held), found: None }
    }

    /// Did its rows go through other checks than `ids` and `held`.
    fn differs<'a>(&self, ids: impl Iterator<Item = &'a str>, held: Option<u64>) -> bool {
        !self.applied.iter().map(String::as_str).eq(ids) || self.held.zip(held).is_some_and(|(a, b)| a != b)
    }

    /// What more found in this write (`more`, as a check of its rows found it): added to what it found, the rows left out
    /// together, and refused past `KEPT_OUT_BYTES` as `Sink` refuses them. Its checks are the same (`applied` is not changed).
    pub(crate) fn add(&mut self, more: crate::rules::Expected) -> Result<()> {
        let mut found = self.found.as_ref().map(|f| f.expected()).transpose()?.unwrap_or_default();
        let bytes = found.dropped.as_ref().map_or(0, |(b, _)| b.get_array_memory_size()) + more.dropped.as_ref().map_or(0, |(b, _)| b.get_array_memory_size());
        kept_out(bytes)?;
        found.add(more)?;
        self.found = (!found.nothing()).then(|| crate::rules::Found::of(found)).transpose()?;
        Ok(())
    }

    /// The checks of several shares of one write (`spmd::gathered`): each share went through the same checks (else refused, as
    /// shares with different columns are), and what they found together.
    pub fn joined(all: Vec<Checked>) -> Result<Checked> {
        let mut all = all.into_iter();
        let Some(mut first) = all.next() else { return Ok(Checked::default()) };
        for c in all {
            ensure!(!first.differs(c.applied.iter().map(String::as_str), c.held), "nodes wrote with different checks: the table's changed while they wrote; run it again");
            first.held = first.held.or(c.held); // (a node from before says none)
            if let Some(f) = c.found {
                first.add(f.expected()?)?;
            }
        }
        Ok(first)
    }
}

/// The most rows left out by a table's checks one bulk write keeps (`Sink`), as their bytes: a write past it is refused, as a
/// staged file past 64 MB is, so they never take more memory than that on their way to their commit.
const KEPT_OUT_BYTES: usize = 64 << 20;

fn kept_out(bytes: usize) -> Result<()> {
    match bytes > KEPT_OUT_BYTES {
        true => Err(crate::codes::coded("54000", "a bulk write keeps 64 MB of the rows its table's checks leave out: write the rows in parts, or fix them")),
        false => Ok(()),
    }
}

/// A bulk write's self-references, checked over all its rows once its files are written (`Host::spans`: `links::check` leaves
/// them to here, as Postgres checks a statement's FOREIGN KEYs after the statement). A parent may be in another batch, or on
/// another node (a spread write's share), so the rows are read back from the new files. A table with no self-reference, a
/// write with no files, and a table not in the catalog yet (a CREATE TABLE … AS's: no constraints) are left as they are. On
/// any error every file of the write is let go, the ones `settle` wrote too.
pub(crate) async fn settled(lake: &Lake, table: &str, w: &mut Written) -> Result<()> {
    let Some(meta) = lake.cat.meta(&table_key(table)).await? else { return Ok(()) };
    let rules = meta.rules()?;
    if w.files.is_empty() || !rules.self_linked(table) {
        return Ok(());
    }
    let done = settle(lake, table, &meta, &rules, w).await;
    if done.is_err() {
        crate::tier::let_files_go(lake, w.files.drain(..).map(|f| (f.path, f.bytes)).collect());
    }
    done
}

/// `settled`'s work: each link to the table itself, in the table's order. Its rows with a key no parent in the write holds are
/// asked of the committed table once per distinct tuple, as `links::check` asks; what it finds, by the link's clause, is
/// refused (Fail), counted (Keep) or left out of the new files (Drop, `drop_orphans`).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn settle<'a>(lake: &'a Lake, table: &'a str, meta: &'a Arc<TableMeta>, rules: &'a Arc<crate::rules::Table>, w: &'a mut Written) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(settle_body(lake, table, meta, rules, w))
}

/// `settle`'s body, as its box polls it.
async fn settle_body(lake: &Lake, table: &str, meta: &Arc<TableMeta>, rules: &Arc<crate::rules::Table>, w: &mut Written) -> Result<()> {
    use crate::rules::OnViolation;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::JoinType;
    use datafusion::prelude::ident;
    use futures::StreamExt;
    let ctx = lake.session();
    let live: Vec<(&str, &str, &str)> = meta.live().collect(); // (stored name, SQL name, type)
    let stored = |n: &str| -> Result<String> { Ok(rules.column(n).ok_or_else(|| crate::codes::coded("42703", format!("no column {n}")))?.stored.clone()) };
    let mut seen = crate::rules::Expected::default(); // (what the parents were read as of, over every link: `Checked::add`)
    for l in crate::rules::links::in_order(rules, table).filter(|l| l.parent == table) {
        // (the files hold stored names, one column once even when a link names it on both sides)
        let mut read: Vec<(String, DataType)> = vec![];
        for n in l.columns.iter().chain(&l.keys) {
            let s = stored(n)?;
            if !read.iter().any(|(x, _)| *x == s) {
                read.push((s, rules.schema.field_with_name(n)?.data_type().clone()));
            }
        }
        let schema = Arc::new(Schema::new(read.into_iter().map(|(s, t)| Field::new(s, t, true)).collect::<Vec<_>>()));
        let files: Vec<&DataFile> = w.files.iter().collect();
        let rows = crate::query::files_once(lake, &ctx, &files, meta, &schema).await?;
        let (c_stored, k_stored) = (l.columns.iter().map(|n| stored(n)).collect::<Result<Vec<_>>>()?, l.keys.iter().map(|n| stored(n)).collect::<Result<Vec<_>>>()?);
        let parents = rows.clone().select(k_stored.iter().enumerate().map(|(i, s)| ident(s).alias(format!("__k{i}"))))?.distinct()?;
        let present = c_stored.iter().map(|s| ident(s).is_not_null()).reduce(|a, b| a.and(b)).expect("a link has columns");
        let children = rows.filter(present)?.select(c_stored.iter().enumerate().map(|(i, s)| ident(s).alias(format!("__c{i}"))))?;
        let (left, right): (Vec<String>, Vec<String>) = (0..l.columns.len()).map(|i| (format!("__c{i}"), format!("__k{i}"))).unzip();
        let (left, right): (Vec<&str>, Vec<&str>) = (left.iter().map(String::as_str).collect(), right.iter().map(String::as_str).collect());
        let mut stream = children.join(parents, JoinType::LeftAnti, &left, &right, None)?.execute_stream().await?;
        let node = crate::defaults::Node::of_node(lake); // (`held` probes a parent's rows and plans no DEFAULT: the node's own work, as `settled`'s caller has no scope)
        let (mut count, mut orphans) = (0i64, vec![]);
        while let Some(b) = stream.next().await {
            let b = b?;
            let n = b.num_rows();
            let arrays: Vec<datafusion::arrow::array::ArrayRef> = b.columns().to_vec();
            let (distinct, back) = crate::rules::links::distinct(arrays.clone(), n)?;
            let answer = crate::rules::links::look(l, crate::rules::links::named(&l.keys, distinct)?, &mut seen, &node).await?;
            let missing: Vec<bool> = (0..n).map(|j| {
                let t = back.as_ref().map_or(j, |(_, which)| which.value(j) as usize);
                !(answer.is_valid(t) && answer.value(t))
            }).collect();
            let Some(first) = missing.iter().position(|m| *m) else { continue };
            match l.rule.on {
                OnViolation::Fail => return Err(crate::rules::links::not_present(table, l, &crate::rules::keys::shown(&arrays, first))),
                OnViolation::Keep => count += missing.iter().filter(|m| **m).count() as i64,
                OnViolation::Drop => {
                    let mask = datafusion::arrow::array::BooleanArray::from(missing);
                    let picked = arrays.iter().map(|a| datafusion::arrow::compute::filter(a.as_ref(), &mask)).collect::<std::result::Result<Vec<_>, _>>()?;
                    orphans.push(crate::rules::links::named(&(0..l.columns.len()).map(|i| format!("__o{i}")).collect::<Vec<_>>(), picked)?);
                }
            }
        }
        match l.rule.on {
            OnViolation::Fail => {}
            OnViolation::Keep if count > 0 => w.checked.add(crate::rules::Expected { counts: vec![(l.rule.clone(), count)], dropped: None, wholes: vec![], ..Default::default() })?,
            OnViolation::Keep => {}
            OnViolation::Drop if !orphans.is_empty() => {
                let all = datafusion::arrow::compute::concat_batches(&orphans[0].schema(), &orphans)?;
                let (distinct, _) = crate::rules::links::distinct(all.columns().to_vec(), all.num_rows())?;
                let names: Vec<String> = (0..l.columns.len()).map(|i| format!("__o{i}")).collect();
                let orphan_rows = crate::rules::links::named(&names, distinct)?;
                drop_orphans(lake, table, meta, rules, w, l, &live, &c_stored, orphan_rows).await?;
            }
            OnViolation::Drop => {}
        }
    }
    if !seen.nothing() {
        w.checked.add(seen)?;
    }
    Ok(())
}

/// Each of `w`'s files that holds a row of link `l`'s orphans (`orphans`: their distinct child tuples, named `__o{i}`, the
/// link's columns' stored names `c_stored`) is written again without them, and the old file let go. The rows left out go to
/// `w.checked` as the link's Drop found them: counted, with their SQL names, and taken back from the whole-table totals
/// (`Table::taken`), which the write's rows added them to as their batches were decided.
#[allow(clippy::too_many_arguments)]
async fn drop_orphans(lake: &Lake, table: &str, meta: &Arc<TableMeta>, rules: &Arc<crate::rules::Table>, w: &mut Written, l: &crate::rules::Link, live: &[(&str, &str, &str)], c_stored: &[String], orphans: RecordBatch) -> Result<()> {
    use datafusion::common::JoinType;
    use datafusion::prelude::ident;
    let ctx = lake.session();
    let orphan_df = ctx.read_batch(orphans)?;
    let on = crate::engine::alike(c_stored.iter().enumerate().map(|(i, c)| (c.clone(), format!("__o{i}"))));
    let own: Vec<_> = live.iter().map(|(s, _, _)| ident(*s)).collect();
    let mut left_out = vec![];
    let mut i = 0;
    while i < w.files.len() {
        let f = w.files[i].clone();
        let mut cols: Vec<(String, String)> = live.iter().map(|(s, _, t)| (s.to_string(), t.to_string())).collect();
        if f.sys {
            cols.extend(crate::sys::columns());
        }
        let schema = crate::answer::schema(&cols)?;
        let df = crate::query::files_once(lake, &ctx, &[&f], meta, &schema).await?;
        let gone = df.clone().join_on(orphan_df.clone(), JoinType::LeftSemi, on.clone())?.select(own.clone())?.collect().await?;
        if gone.iter().all(|b| b.num_rows() == 0) {
            i += 1;
            continue;
        }
        left_out.extend(gone);
        let kept = df.join_on(orphan_df.clone(), JoinType::LeftAnti, on.clone())?.execute_stream().await?;
        // (the rewritten file keeps what the writer doesn't set and the file had: its spec, and its place in the table's order)
        let written = crate::tier::write_streams_as(lake, table, Some(meta.as_ref()), [kept], 4_000_000, crate::tier::file_keys(&meta), meta.partition.as_deref()).await?;
        let replaced: Vec<DataFile> = written.into_iter().map(|nf| DataFile { spec: f.spec, ord: f.ord, whole: f.whole, until: f.until, ..nf }).collect();
        let kept_files = replaced.len();
        w.files.splice(i..i + 1, replaced);
        crate::tier::let_files_go(lake, vec![(f.path, f.bytes)]);
        i += kept_files;
    }
    let Some(first) = left_out.first() else { return Ok(()) };
    let rows = datafusion::arrow::compute::concat_batches(&first.schema(), &left_out)?;
    let n = rows.num_rows() as i64;
    let sql_names: Vec<datafusion::arrow::datatypes::Field> = rows.schema().fields().iter().map(|f| {
        let sql = live.iter().find(|(s, _, _)| *s == f.name()).map_or(f.name().as_str(), |(_, sql, _)| *sql);
        datafusion::arrow::datatypes::Field::new(sql, f.data_type().clone(), f.is_nullable())
    }).collect();
    let named = datafusion::arrow::record_batch::RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(sql_names)), rows.columns().to_vec())?;
    let conformed = crate::rules::fit::conform(&named, &rules.schema)?;
    let mut more = crate::rules::Expected { counts: vec![(l.rule.clone(), n)], dropped: Some((conformed.clone(), vec![l.rule.clone(); n as usize])), wholes: vec![], ..Default::default() };
    crate::rules::taken(&rules, &[conformed], crate::defaults::base(), &mut more)?;
    w.checked.add(more)
}

/// What a bulk write's batches found, summed as each is shaped (`shaped_stream`), for one try of it: `frugally`'s second try
/// makes its own, so it starts again.
#[derive(Default)]
struct Sink(std::sync::Mutex<Kept>);

/// `Sink`'s findings so far: each check's count (`counts`), and the rows left out (`rows`, up to `KEPT_OUT_BYTES` of them),
/// each with the check that left it out (`why`).
#[derive(Default)]
struct Kept {
    counts: crate::rules::Expected,
    rows: Vec<RecordBatch>,
    why: Vec<crate::rules::Expect>,
    bytes: usize,
}

impl Sink {
    /// A batch's findings: counts summed by check, its rows left out kept for the end.
    fn add(&self, e: crate::rules::Expected) -> Result<()> {
        if e.nothing() {
            return Ok(());
        }
        let mut kept = self.0.lock().unwrap();
        if let Some((b, why)) = e.dropped {
            kept.bytes += b.get_array_memory_size();
            kept_out(kept.bytes)?;
            kept.rows.push(b);
            kept.why.extend(why);
        }
        kept.counts.add(crate::rules::Expected { counts: e.counts, dropped: None, wholes: e.wholes, parents: e.parents })
    }

    /// What every batch found, with the checks the rows went through (`against`).
    fn checked(&self, against: Checked) -> Result<Checked> {
        let Kept { mut counts, rows, why, .. } = std::mem::take(&mut *self.0.lock().unwrap());
        if let Some(first) = rows.first() {
            let schema = first.schema();
            let rows = rows.iter().map(|b| crate::rules::fit::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
            counts.dropped = Some((concat_batches(&schema, &rows)?, why));
        }
        Ok(Checked { found: (!counts.nothing()).then(|| crate::rules::Found::of(counts)).transpose()?, ..against })
    }
}

impl Files {
    /// The table they go into.
    pub fn table(&self) -> &str { &self.table }

    /// Where its files are.
    pub fn paths(&self) -> Vec<String> { self.files.iter().map(|f| f.path.clone()).collect() }

    /// What its rows' checks found, as the rows of `pondra$expectations` and `pondra$rejects` that commit with its files, in one
    /// commit (`adopt::FileCommit::also`), made as a row write's are (`views::table_checked`, the job its run). Refused (40001)
    /// when `meta`, the table now, has other checks than the ones its rows went through: one added, dropped or made again while
    /// they were written.
    pub(crate) fn findings(&self, meta: &TableMeta) -> Result<Vec<(String, RecordBatch)>> {
        if self.checked.differs(meta.rule_ids(), Some(meta.held_to())) {
            return Err(crate::codes::coded("40001", crate::log::stale(&self.table)));
        }
        let found = self.checked.found.as_ref().map(|f| f.expected()).transpose()?.unwrap_or_default();
        crate::views::table_checked(meta, &self.table, &format!("job:{}", self.job), &found)
    }

    /// What a write of `table` begun at `began` (`Lake::bucket_ms`) wrote, for the leader to record under `job` (`record`).
    pub(crate) fn of(table: &str, job: &str, began: i64, w: Written) -> Self {
        Files { table: table.into(), job: job.into(), columns: w.columns, files: w.files, placed: crate::log::placed_for(table), checked: w.checked, by: None, of: w.of, began: Some(began), loads: w.loads }
    }

    /// Refused (40001) when they were written for another table than `now`, the one with the name by now: one renamed, swapped,
    /// dropped or made again meanwhile. They are in the other's folder, so an entry that listed them would name files the sweep
    /// takes a day later, their rows acknowledged (12-22 hunt C2).
    pub(crate) fn go_into(&self, now: Option<&TableMeta>) -> Result<()> {
        let same = match (&self.of, now) {
            (Some(of), now) => now.is_some_and(|m| m.itself(&self.table) == *of),
            (None, Some(m)) => {
                let folder = format!("data/{}/", m.folder(&self.table));
                self.files.iter().all(|f| f.path.starts_with(&folder)) // (no table had the name, or their node doesn't say which had)
            }
            (None, None) => true,
        };
        match same {
            true => Ok(()),
            false => Err(crate::codes::coded("40001", format!("could not serialize the INSERT into {}: the table was dropped, renamed, swapped or made again while its rows were written. Run it again", self.table))),
        }
    }
}

/// Run the query here and write its rows as Parquet into the table's folder (None: this job was
/// already recorded).
/// `stamp`: what the rows' system columns get (`sys.rs`); None: the leader stamps them when it records the files (`record`).
pub async fn write_files(lake: &Lake, ctx: &SessionContext, table: &str, query: &str, job: &str, stamp: Option<&Stamp<'_>>) -> Result<Option<Files>> {
    write_files_as(lake, ctx, table, None, query, job, stamp).await
}

/// `write_files`, into the table as `meta` has it (`in_one_commit`: a CREATE TABLE … AS's, not written yet), or None: as the lake has it.
pub async fn write_files_as(lake: &Lake, ctx: &SessionContext, table: &str, meta: Option<Arc<TableMeta>>, query: &str, job: &str, stamp: Option<&Stamp<'_>>) -> Result<Option<Files>> {
    if recorded(lake, job).await? {
        return Ok(None);
    }
    let began = lake.bucket_ms();
    // (out of memory, once more frugally: the first try's files are never recorded, and the orphan sweep takes them)
    crate::query::frugally(&lake.node, ctx, |ctx| {
        let meta = meta.clone();
        async move { Load::of_query(lake, &ctx, table, meta, query).await?.filed(job, began, stamp).await }
    }).await.map(Some)
}

/// What an INSERT's query came to, run here (`rows_or_files`).
pub enum Ran {
    /// Few rows (`few.rs`), as the query gave them by position, none written: they go into the log as a `VALUES`'s do. With them
    /// when the query began: the `now()` it gives, which is a left-out column's `DEFAULT now()` too.
    Few(Option<RecordBatch>, Option<chrono::DateTime<chrono::Utc>>),
    /// Its files, for the leader to record.
    Files(Files),
}

/// `write_files` into a table there is, or, where they are few, its rows, for which no `stamp` is taken (None: this job was already
/// recorded).
pub async fn rows_or_files(lake: &Lake, ctx: &SessionContext, table: &str, query: &str, job: &str, stamp: &Stamp<'_>) -> Result<Option<Ran>> {
    use crate::few::Came;
    // (a COPY's file is noted as loaded in the commit that records the files made of it: `adopt::file`)
    if crate::copy::load_of(job).is_some() {
        return Ok(write_files(lake, ctx, table, query, job, Some(stamp)).await?.map(Ran::Files));
    }
    if recorded(lake, job).await? {
        return Ok(None);
    }
    let began = lake.bucket_ms();
    crate::query::frugally(&lake.node, ctx, |ctx| async move { // (as `write_files_as`)
        let mut load = Load::of_query(lake, &ctx, table, None, query).await?;
        Ok(Some(match crate::few::came(std::mem::take(&mut load.streams)).await {
            Came::Few(rows) => {
                let rows = rows.first().map(|b| datafusion::arrow::compute::concat_batches(&b.schema(), &rows)).transpose()?;
                // (a text for a TIMESTAMPTZ column is read in the zone it was planned in, as `planned` reads it)
                Ran::Few(rows.map(|b| crate::zones::given(b, load.zone.as_deref())).transpose()?, load.at)
            }
            Came::Many(streams) => Ran::Files(Load { streams, ..load }.filed(job, began, Some(stamp)).await?),
        }))
    }).await
}

/// Whether the leader has recorded this INSERT's files already.
pub(crate) async fn recorded(lake: &Lake, job: &str) -> Result<bool> { Ok(lake.cat.get::<u64>(&producer_key(&format!("job:{job}"))).await?.is_some()) }

/// Has a job's plain INSERT (its log flush, producer `sql:{job}`) been recorded? A retry of it is a
/// duplicate, so the key check doesn't meet the job's own rows.
pub(crate) async fn sent(lake: &Lake, job: &str) -> Result<bool> { Ok(lake.cat.get::<u64>(&producer_key(&format!("sql:{job}"))).await?.unwrap_or(0) > 0) }

/// Each partition of a query planned in `ctx` from now on writes its own files, in the order its
/// rows come: data that arrives in order (by time, by key) lands in files that each hold a narrow
/// range of it, which is what lets a filter skip files and a distributed query split tables by
/// key (`spmd`). (Round-robin repartitioning would interleave them, so it is off.)
pub fn in_order(ctx: &SessionContext) { ctx.state_ref().write().config_mut().options_mut().optimizer.enable_round_robin_repartition = false; }

/// `df`'s rows written as Parquet into the table's folder, by position as the table's columns (or, for a new table, the
/// query's, with plain Utf8 strings): the columns, and the files. Each batch is shaped as every other write's rows are
/// (`rules::shape`, `shaped_stream`): the columns the query leaves out at the end take their DEFAULT, the values it gives
/// are cast to their columns' types as INSERT casts them, and the table's held forms, NOT NULLs and CHECKs meet each row
/// under SQL's names. So a bulk INSERT, COPY INTO and a member's share refuse what INSERT refuses, in its words.
pub async fn write_rows(lake: &Lake, ctx: &SessionContext, table: &str, df: datafusion::prelude::DataFrame, stamp: Option<crate::log::Reserved>) -> Result<Written> {
    let meta = lake.cat.meta(&table_key(table)).await?; // (as parsed once a version: `rules` is the memo)
    Load::of(lake, ctx, table, meta, df).await?.write(stamp).await
}

/// A query's rows on their way into `table` (`write_rows`): planned as its columns, by position, and running, none written yet.
struct Load<'a> {
    lake: &'a Lake,
    table: &'a str,
    /// The table's entry: the lake's, or a CREATE TABLE … AS's not written yet (`in_one_commit`). None: the write makes the table.
    meta: Option<Arc<TableMeta>>,
    /// The columns the files hold: their stored names and types.
    columns: Vec<(String, String)>,
    /// The table's rules, and which of its columns the query fills.
    rules: Option<(Arc<crate::rules::Table>, Arc<[String]>)>,
    /// The rows as the query gives them, a stream for each of its plan's parts.
    streams: Vec<datafusion::execution::SendableRecordBatchStream>,
    /// The query's start: a left-out column's `DEFAULT now()` is the `now()` its SELECT gives.
    at: Option<chrono::DateTime<chrono::Utc>>,
    /// Its session's zone, where it isn't UTC.
    zone: Option<String>,
    /// Whom the DEFAULTs' `nextval`s move for: the session's (`session_for`).
    scope: crate::rights::Scope,
    /// The jobs of the COPY INTO files it is made of (`of_files`), a stream each, whose rows are counted apart and written together.
    /// Empty: one write's streams, each writing files of its own.
    jobs: Vec<String>,
}

impl<'a> Load<'a> {
    /// `query`, in `ctx`, on its way into `table` as `meta` has it, or None: as the lake has it.
    async fn of_query(lake: &'a Lake, ctx: &SessionContext, table: &'a str, meta: Option<Arc<TableMeta>>, query: &str) -> Result<Load<'a>> {
        in_order(ctx);
        let df = crate::engine::sql_from(ctx, &crate::sys::planned(query)?, None, &[]).await?; // (its source query: its columns noted)
        let meta = match meta {
            Some(meta) => Some(meta),
            None => lake.cat.meta(&table_key(table)).await?, // (as parsed once a version: `rules` is the memo)
        };
        Load::of(lake, ctx, table, meta, df).await
    }

    /// `query`, which reads `files` (each one's URL, and its load's job) and nothing else, in `ctx`, told so (`file_parts::apart`): a
    /// stream for each of them, in their order.
    async fn of_files(lake: &'a Lake, ctx: &SessionContext, table: &'a str, query: &str, files: &[(String, String)]) -> Result<Load<'a>> {
        in_order(ctx);
        let df = crate::engine::sql_from(ctx, &crate::sys::planned(query)?, None, &[]).await?;
        let meta = lake.cat.meta(&table_key(table)).await?;
        Box::pin(Load::started(lake, ctx, table, meta, df, files)).await
    }

    /// Its rows written, for the leader to record with `job`, which `began` then. `stamp` is taken now, no sooner.
    async fn filed(self, job: &str, began: i64, stamp: Option<&Stamp<'_>>) -> Result<Files> {
        let (lake, table) = (self.lake, self.table);
        let stamp = match stamp {
            Some(stamp) => stamp.taken().await?,
            None => None,
        };
        let mut wrote = self.write(stamp).await?;
        settled(lake, table, &mut wrote).await?;
        Ok(Files::of(table, job, began, wrote))
    }

    /// `df`'s rows on their way into `table` as `meta` has it.
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    fn of<'c>(lake: &'a Lake, ctx: &'c SessionContext, table: &'a str, meta: Option<Arc<TableMeta>>, df: datafusion::prelude::DataFrame) -> futures::future::BoxFuture<'c, Result<Load<'a>>>
    where
        'a: 'c,
    {
        Box::pin(Load::started(lake, ctx, table, meta, df, &[]))
    }

    /// `of`'s body, as its box polls it.
    async fn started(lake: &'a Lake, ctx: &SessionContext, table: &'a str, meta: Option<Arc<TableMeta>>, df: datafusion::prelude::DataFrame, files: &[(String, String)]) -> Result<Load<'a>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::prelude::{cast as cast_to, Expr};
        let given = df.schema().columns(); // (the table's first columns, by position: the others are left out)
        let at = df.clone().into_parts().0.execution_props().query_execution_start_time;
        let (columns, df, rules) = match &meta {
            Some(m) => {
                // (a table's live columns, in order: their stored names, under which the files hold them (ADR-022), SQL's, and their types)
                let live: Vec<(&str, &str, DataType)> = m.live().map(|(s, n, t)| Ok((s, n, crate::answer::dtype(t)?))).collect::<Result<_>>()?;
                if given.len() > live.len() {
                    return Err(crate::codes::coded("42601", format!("INSERT has more expressions than target columns ({} given, {table} has {})", given.len(), live.len())));
                }
                // (each named as the column it fills, so `shape` takes it by name: a query's column called `_row_id` is a value, not
                // the id an UPDATE's rows keep, `fit::fit_with`)
                let picks = given.iter().zip(&live).map(|(c, (_, n, _))| Expr::Column(c.clone()).alias(*n)).collect::<Vec<_>>();
                let names: Arc<[String]> = live.iter().take(given.len()).map(|(_, n, _)| n.to_string()).collect();
                let columns = live.iter().map(|(s, _, t)| (s.to_string(), t.to_string())).collect();
                (columns, df.select(picks)?, Some((m.rules()?, names)))
            }
            None => {
                // (a new table takes the types the query gives as it runs, as `create_spec` does)
                let fields = crate::zones::kept(crate::query::run_schema(ctx, df.logical_plan())?.fields().to_vec(), zone_of(ctx).as_deref());
                let target: Vec<(String, DataType)> = fields.iter().map(|f| (f.name().clone(), crate::answer::stored(f.data_type()))).collect();
                let picks = given.iter().zip(&target).map(|(c, (n, t))| cast_to(Expr::Column(c.clone()), t.clone()).alias(n)).collect::<Vec<_>>();
                (target.iter().map(|(n, t)| (n.clone(), t.to_string())).collect(), df.select(picks)?, None)
            }
        };
        let streams = match files {
            [] => crate::query::plan_parts(df).await?,
            files => crate::file_parts::streams(df, files.iter().map(|(url, _)| url.as_str())).await?.context("its files aren't a part each")?,
        };
        let jobs = files.iter().map(|(_, job)| job.clone()).collect();
        Ok(Load { lake, table, meta, columns, rules, streams, at, zone: zone_of(ctx), scope: crate::rights::Scope::of_session(ctx.state_ref().read().config()), jobs })
    }

    /// Its rows shaped and written as Parquet into the table's folder: the columns, and the files. (Boxed, as `of` is.)
    fn write(self, stamp: Option<crate::log::Reserved>) -> futures::future::BoxFuture<'a, Result<Written>> { Box::pin(self.written(stamp)) }

    /// `write`'s body, as its box polls it.
    async fn written(self, stamp: Option<crate::log::Reserved>) -> Result<Written> {
        let Load { lake, table, meta, columns, rules, streams, at, zone, scope, jobs } = self;
        let (partition, spec, key) = meta.as_ref().map(|m| (m.partition.clone(), m.spec, crate::tier::file_keys(m).to_vec())).unwrap_or_default(); // (a keyed table's, or a clustered one's: a view's filling written by every node, `views::spread`)
        let next = Arc::new(std::sync::atomic::AtomicU64::new(0)); // (the streams share one block of ids)
        let sink = Arc::new(Sink::default()); // (this try's: a second makes its own)
        let streams = streams.into_iter().map(|rows| match &rules {
            Some((t, names)) => shaped_stream(lake.arc(), t.clone(), table, names.clone(), at, zone.clone(), scope.clone(), rows, sink.clone()),
            None => rows,
        }).map(|rows| match stamp {
            Some(reserved) => crate::sys::stamp_stream(rows, next.clone(), reserved),
            None => Ok(rows),
        });
        let mut streams = streams.collect::<Result<Vec<_>>>()?;
        let mut each = vec![];
        if !jobs.is_empty() {
            (streams, each) = crate::file_parts::in_turn(streams); // (one stream, so many small files' rows are one file)
        }
        // (files of up to 4M rows, as a merge writes them: `maintain` leaves them alone)
        let mut files = crate::tier::write_streams_as(lake, table, meta.as_deref(), streams, 4_000_000, &key, partition.as_deref()).await?; // (the entry given)
        files.iter_mut().for_each(|f| f.spec = spec); // (split by the spec read with the table: `TableMeta::spec_of`)
        let against = meta.as_ref().map(|m| Checked::against(m)).unwrap_or_default(); // (the entry `rules` are of)
        let mut checked = sink.checked(against)?;
        // (its enforced FOREIGN KEYs' parents, asked once of all this node wrote and not a batch at a time: `links::check` leaves them)
        if let Some(m) = meta.as_ref().filter(|m| !files.is_empty() && crate::links::holds(m)) {
            match Box::pin(crate::links::files_met(lake, table, m, &files)).await {
                Ok(parents) => checked.add(crate::rules::Expected { parents, ..Default::default() })?,
                Err(e) => {
                    crate::tier::let_files_go(lake, files.drain(..).map(|f| (f.path, f.bytes)).collect());
                    return Err(e);
                }
            }
        }
        let loads = jobs.into_iter().zip(each.iter().map(|n| n.load(std::sync::atomic::Ordering::Relaxed))).collect();
        Ok(Written { columns, files, checked, of: meta.map(|m| m.itself(table)), loads })
    }
}

/// A bulk write's rows, each batch shaped for `t` (`rules::shape`) as rows whose columns are `names`, the table's first ones
/// (the others left out, so those with a DEFAULT take it, worked out with `now()` at `at`), then put under the stored names
/// the files hold (ADR-022). A text for a TIMESTAMPTZ is read in `zone`, its session's where it isn't UTC (`zones::given`). A value the query's reader refuses as its column's type (`read_csv`'s `types`) gets the words a
/// cast's refusal gets (`refusals`).
/// What the table's checks that keep or leave out a row find goes into `sink`, for the write's commit.
#[allow(clippy::too_many_arguments)]
fn shaped_stream(lake: Arc<Lake>, t: Arc<crate::rules::Table>, table: &str, names: Arc<[String]>, at: Option<chrono::DateTime<chrono::Utc>>, zone: Option<String>, scope: crate::rights::Scope, rows: datafusion::execution::SendableRecordBatchStream, sink: Arc<Sink>) -> datafusion::execution::SendableRecordBatchStream {
    use futures::StreamExt;
    let stored: Vec<_> = t.schema.fields().iter().map(|f| match t.column(f.name()) {
        Some(c) => Arc::new(f.as_ref().clone().with_name(&c.stored)), // (by lookup, each at once: `b` stored as `a` while `a` is `a~2`)
        None => f.clone(),
    }).collect();
    let out = Arc::new(datafusion::arrow::datatypes::Schema::new(stored));
    let (schema, table) = (out.clone(), table.to_string());
    let shaped = rows.then(move |b| {
        let (lake, t, table, names, out, sink, scope, zone) = (lake.clone(), t.clone(), table.clone(), names.clone(), out.clone(), sink.clone(), scope.clone(), zone.clone());
        async move {
            let rows = crate::rules::Rows::Named(crate::zones::given(b?, zone.as_deref())?, crate::rules::left_out(&t, &names));
            let shaped = crate::rules::shape(&t, &table, rows, crate::rules::How::Load, &crate::defaults::Node::at(&lake, &scope, at).spanning()).await.map_err(refused)?;
            let (rows, found) = shaped.into_parts();
            sink.add(found).map_err(refused)?;
            Ok(RecordBatch::try_new(out, rows.columns().to_vec())?)
        }
    });
    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, shaped))
}

/// A write rule's refusal as a stream's error: a DataFusion error (a cast's, `casts::into`) as it is, a coded refusal or a
/// rule's violation boxed as itself, so `codes::of` finds its code (a held type's 22001 or 22P02 by INSERT … SELECT was
/// XX000, 12-13), and what it is about with it (`codes::about`); any other inside it.
fn refused(e: anyhow::Error) -> datafusion::error::DataFusionError {
    use datafusion::error::DataFusionError::External;
    let e = match e.downcast::<datafusion::error::DataFusionError>() {
        Ok(d) => return d,
        Err(e) => e,
    };
    let e = match e.downcast::<crate::codes::Named>() {
        Ok(n) => return External(Box::new(n)),
        Err(e) => e,
    };
    let e = match e.downcast::<crate::codes::Coded>() {
        Ok(c) => return External(Box::new(c)),
        Err(e) => e,
    };
    match e.downcast::<crate::codes::Violation>() {
        Ok(v) => External(Box::new(v)),
        Err(e) => External(e.into()),
    }
}

/// Leader: record an INSERT's files in one commit through the log (`adopt::file`), creating the
/// table if it's new. Files written without their rows' system columns (a table something follows,
/// `pondra sql` where no leader answered, the inbox) take a lineage that gives them. Files written
/// with them, under a commit number reserved when the INSERT began, are refused once something
/// follows the table: the INSERT goes again without them, so that its rows' `_version` is the
/// commit that records them, which what follows a table goes by.
pub async fn record(lake: &Lake, f: Files, seq: &Sequencer) -> Result<Value> { record_as(lake, f, seq, None).await }

/// `record`, with the table to make if it isn't there: `made`, a CREATE TABLE … AS's entry written with its files (`in_one_commit`),
/// once what `create_table` checked of a new table still holds; None, a plain one (`POST /insert/{t}`'s).
async fn record_as(lake: &Lake, f: Files, seq: &Sequencer, made: Option<Box<TableMeta>>) -> Result<Value> {
    if lake.cat.get::<u64>(&producer_key(&format!("job:{}", f.job))).await?.is_some() {
        return Ok(j!({"duplicate": true})); // the same job finished concurrently
    }
    let entry = lake.cat.get::<TableMeta>(&table_key(&f.table)).await?;
    let new = match made {
        Some(made) => {
            // (its rows were written while the lock wasn't held: nothing took the name, its schema or its folder meanwhile)
            if new_table(lake, &f.table, made.made_by.as_deref()).await? != f.table || entry.is_some() {
                return Err(already(&f.table));
            }
            ensure!(lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&f.table)).await?.is_none(), crate::codes::coded("42809", format!("{} is a view", f.table)));
            crate::ddl::unclaimed(lake, &f.table).await?;
            if new_folder(lake, &f.table).await? != made.folder {
                return Err(crate::codes::coded("40001", format!("could not serialize the CREATE TABLE {} … AS: its folder was taken while its rows were written. Run it again", f.table)));
            }
            *made
        }
        None => { f.go_into(entry.as_ref())?; let mut entry = TableMeta::with_columns(f.columns.clone()); entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry.marks = Some(crate::log::new_marks()); entry }, // (a table `POST /insert/{t}` makes starts at the log's end, as CREATE TABLE's does; SQL's INSERT needs one already: `is_there`)
    };
    let meta = entry.unwrap_or_else(|| new.clone());
    // Types as the lake stores them, so a writer may name them its own way (`Utf8View`, `VARIANT`).
    let types = |c: &[(String, String)]| c.iter().map(|(_, t)| crate::answer::dtype(t).map(|t| crate::answer::type_name(&t)).unwrap_or_else(|_| t.clone())).collect::<Vec<_>>();
    ensure!(meta.key.is_empty(), "INSERT into a keyed table goes through the log");
    ensure!(!f.files.iter().any(|d| d.sys) || !follows(lake, &f.table).await?, "{AGAIN}: a materialized view or task of {} was made as it was written", f.table);
    let live: Vec<(String, String)> = meta.live().map(|(s, _, t)| (s.to_string(), t.to_string())).collect(); // (dropped columns aren't written)
    let listed = |c: &[(String, String)]| c.iter().map(|(n, t)| format!("{} {}", meta.name_of(n), crate::objects::sql_type(t))).collect::<Vec<_>>().join(", ");
    if types(&live) != types(&f.columns) {
        return Err(unplaced(&f.table, &f.columns, listed(&f.columns), listed(&live)));
    }
    ensure!(f.placed.is_none_or(|placed| meta.places(placed)), crate::log::moved(&f.table)); // (a move the node hadn't seen: `log::placed_for`)
    let rows: u64 = f.files.iter().map(|f| f.rows).sum();
    let also = f.findings(&meta)?;
    let parents = Some(f.checked.found.as_ref().map(|found| found.parents.clone()).unwrap_or_default()); // (as of which commits its rows' parents were read: `FileCommit::parents`)
    let each: Vec<u64> = f.loads.iter().map(|(_, rows)| *rows).collect();
    let commit = crate::adopt::FileCommit { table: f.table.clone(), job: f.job.clone(), added: f.files, new: Some(new), also, by: f.by, began: f.began, parents, loads: f.loads, ..Default::default() };
    Ok(match crate::adopt::file(lake, seq, &[commit]).await? {
        Some(_) if !each.is_empty() => j!({"rows": rows, "each": each}),
        Some(_) => j!({"rows": rows}),
        None => j!({"duplicate": true}),
    })
}

/// Leader, under the lake's lock: own tables' pointers moved to the metadata their writers wrote (I9d, `adopt::Pointer`; several
/// at once: a REST transaction's, I9 piece 10), in one commit with their jobs' marks (`adopt::file`), all or none, each with the
/// columns its metadata adds. `{"moved": p}` when an entry names another file than its `from` by now (the writer commits again
/// on top of `p`), `{"duplicate": true, "at": p}` when every job's move is in already (some in and others not: 40001, another
/// commit's), else `{"committed": true}`.
pub async fn record_pointer(lake: &Lake, seq: &Sequencer, ps: Vec<crate::adopt::Pointer>) -> Result<Value> {
    let mut commits = vec![];
    let (n, mut done, mut first) = (ps.len(), 0, None);
    let names: Vec<String> = ps.iter().map(|p| p.table.clone()).collect(); // (for each table's hint, below)
    for p in ps {
        let meta = lake.cat.get::<TableMeta>(&table_key(&p.table)).await?.ok_or_else(|| no_table(&p.table))?;
        let Some(now) = meta.ext.as_ref().filter(|s| s.format == "iceberg").and_then(|s| s.urls.first()).cloned() else {
            return Err(crate::codes::coded("0A000", format!("{}: not a table this lake keeps in Iceberg; create it with USING iceberg, or name a table this lake keeps in Iceberg", p.table)));
        };
        first.get_or_insert(now.clone());
        if recorded(lake, &p.job).await? {
            done += 1; // (this job's move is in: its snapshot is on the chain `now` heads)
            continue;
        }
        if now != p.from {
            return Ok(j!({"moved": now}));
        }
        crate::table_formats::own_folder(&p.table, &meta, &p.to)?;
        commits.push(crate::adopt::FileCommit { table: p.table, job: p.job, pointer: Some((p.from, p.to)), columns: p.columns, rows: p.rows, ..Default::default() });
    }
    // (a batch is one commit: all of its moves in, or none; some in and others not is another commit's)
    match done {
        0 => {}
        d if d == n => return Ok(j!({"duplicate": true, "at": first})),
        _ => return Err(crate::codes::coded("40001", "could not serialize the commit: some of its tables' moves are in already and others aren't, so it isn't the one that went in. Run it again")),
    }
    let out = crate::adopt::file(lake, seq, &commits).await?;
    for name in &names {
        crate::table_formats::hint_own(lake, name); // (the moves are in, or were: a duplicate heals a hint a crash lost)
    }
    Ok(match out {
        Some(_) => j!({"committed": true}),
        None => j!({"duplicate": true, "at": first}),
    })
}

/// What `record` says of rows whose columns (`given`, as their node typed them) aren't the table's. 40001, as a move's, when
/// the table can have changed under them: a column added, dropped or retyped while they were written, so they are written
/// again (the words say so too, since a node that sent them reads the code from them). But a type this node doesn't read
/// is no move: the node that wrote them names types otherwise (another version), and run again its INSERT would be
/// refused the same way forever, so it is XX000, which no client runs again.
fn unplaced(table: &str, given: &[(String, String)], theirs: String, ours: String) -> anyhow::Error {
    match given.iter().find(|(_, t)| crate::answer::dtype(t).is_err()) {
        Some((_, t)) => crate::codes::coded("XX000", format!("the INSERT into {table} was written by a node that names a type {t}, which the leader doesn't read: its rows' columns ({theirs}) aren't the table's ({ours}). Nodes of two versions write together: upgrade them alike")),
        None => crate::codes::coded("40001", format!("could not serialize the INSERT into {table}: its rows' columns ({theirs}) aren't the table's ({ours}), in order and type, since it changed while they were written. Run it again")),
    }
}

/// What `record` says of files written with their rows' system columns once something follows
/// their table: the INSERT goes again, without them (`again`).
const AGAIN: &str = "INSERT again, its files without their system columns";

/// Whether an INSERT whose files `record` refused writes them again at once (`AGAIN`), under the same job: nothing of it was
/// recorded. Ok a moment later, when this node sees what follows the table; any other refusal is the INSERT's own.
pub(crate) async fn again(refused: anyhow::Error) -> Result<()> {
    if !format!("{refused:#}").contains(AGAIN) {
        return Err(refused);
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    Ok(())
}

/// The commit number and time a bulk INSERT's files are stamped with, and its block of row ids
/// (None: its files are written without them, and take a lineage when recorded). A table views or
/// tasks follow takes none: what follows it goes by the commit that records the files (`record`).
/// Reserved once something is written under it, and no sooner: the reservation is a commit of its own, which an INSERT whose rows
/// are few (`few.rs`) goes without.
pub struct Stamp<'a> {
    lake: &'a Lake,
    table: &'a str,
    /// The leader's log. None: whoever leads the lake (`reserve`).
    to: Option<&'a crate::log::To>,
    taken: tokio::sync::OnceCell<Option<crate::log::Reserved>>,
}

impl<'a> Stamp<'a> {
    pub fn of(lake: &'a Lake, table: &'a str, to: Option<&'a crate::log::To>) -> Stamp<'a> { Stamp { lake, table, to, taken: Default::default() } }

    /// One already reserved (`in_one_commit`, whose table nothing follows).
    fn reserved(lake: &'a Lake, table: &'a str, taken: Option<crate::log::Reserved>) -> Stamp<'a> { Stamp { lake, table, to: None, taken: tokio::sync::OnceCell::new_with(Some(taken)) } }

    /// It, reserved by now.
    pub async fn taken(&self) -> Result<Option<crate::log::Reserved>> {
        self.taken.get_or_try_init(async || {
            if follows(self.lake, self.table).await? {
                return Ok(None);
            }
            Ok(match self.to {
                Some(to) => Some(to.reserve().await?),
                None => reserve(self.lake).await,
            })
        }).await.copied()
    }

    /// It for the `i`th of the nodes that write the rows together (`spmd::insert`): the one commit, and a block of row ids of its own.
    pub async fn share(&self, i: usize) -> Result<Option<crate::log::Reserved>> {
        Ok(match (self.taken().await?, self.to) {
            (Some(taken), Some(to)) if i > 0 => Some(crate::log::Reserved { block: to.block().await?, ..taken }),
            (taken, _) => taken,
        })
    }
}

// ---------------------------------------------------------------- on a node

/// `POST /sql` with a write statement: this node does the work; the leader records it.
pub async fn on_node(app: &crate::app::App, stmt: Stmt, job: Option<String>, by: &crate::auth::Principal) -> Result<Value> { on_node_as(app, stmt, job, false, by).await }

/// The kind, and the count, a statement of `kind` that answered `out` ends as, where what it did says it and not its words: a
/// CREATE MATERIALIZED VIEW (`view`: `Stmt::makes_view`) is `SELECT 5` once it holds its query's rows, counted here, and IF NOT
/// EXISTS that left a table as it was is a `CREATE TABLE AS`, as in Postgres. A topic's view holds none yet, and one whose rows can't
/// be counted keeps its words: it is made.
pub(crate) async fn ended_as(app: &crate::app::App, kind: crate::answer::Kind, view: Option<String>, out: &Value, scope: &crate::rights::Scope) -> (crate::answer::Kind, Option<u64>) {
    use crate::answer::Kind;
    use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
    if out["exists"] == true {
        return (if kind.words() == "SELECT" { Kind::new("CREATE TABLE AS") } else { kind }, None);
    }
    let Some(view) = view.filter(|_| out["feed"] != true) else { return (kind, None) };
    let sql = format!("SELECT count(*) AS n FROM {}", sql_name(&view));
    let counted = Box::pin(crate::txn::at_once(app.query(&sql, None, scope))).await.ok();
    match counted.as_ref().and_then(|rows| rows.first()?.column(0).as_primitive_opt::<Int64Type>().filter(|n| n.len() == 1)) {
        Some(n) => (Kind::new("SELECT"), Some(n.value(0) as u64)),
        None => (kind, None),
    }
}

/// `on_node`; `files`: its SQL may read files on this machine (`FROM 'jan.csv'`: the shell's own
/// node, `statement::owner`).
#[inline(never)] // (its work on the heap, made here: `App::query_as`)
pub fn on_node_as<'a>(app: &'a crate::app::App, stmt: Stmt, job: Option<String>, files: bool, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(async move {
        app.lake.caught_up().await?; // (a node that just started: not against an older catalog than its leader's)
        let out = crate::ext::listing(on_node_listed(app, stmt, job, files, by)).await?; // (files outside the lake: listed once a statement)
        crate::query::mark("written");
        seen_here(app).await;
        crate::query::mark("seen here");
        Ok(out)
    })
}

/// SQL's CREATE TABLE of a table that's there, as Postgres has it: refused (42P07), left as it is with IF NOT EXISTS. With
/// OR REPLACE it is replaced by `create_as`: the old table stays until the new one takes its place.
async fn existing(app: &crate::app::App, c: &ast::CreateTable, job: &str) -> Result<Option<Value>> {
    let mut found = there(&app.lake, c, job).await;
    if !matches!(found, Ok(None)) {
        seen_here(app).await; // (a table just made or dropped through another node: this one holds it once it holds what its leader had)
        found = there(&app.lake, c, job).await;
    }
    Ok(match found? {
        Some(true) => Some(j!({"table": object(&c.name), "exists": true})),
        _ => None,
    })
}

/// The folder a new table `name` takes, when no live table's is its (`table_def`): its name's, or a free one beside it
/// (`ddl::free_folder`); a staged table's (`sys::staged`) its table's name's. None: its own name's.
async fn new_folder(lake: &Lake, name: &str) -> Result<Option<String>> {
    let owner = crate::sys::staged_for(name).unwrap_or(name);
    Ok(crate::ddl::free_folder(lake, owner).await?.or_else(|| (owner != name).then(|| owner.to_string())))
}

/// A name a CREATE TABLE is made under: `ddl::new_name`'s, and a staged name's (`sys::staged`), checked by the table it is for. One a
/// transaction stages (`job`: `made_by`) may be in a schema of its own that nobody else has yet (`txn/drafted.rs`): its node found
/// the schema, and its COMMIT asks for it again.
async fn new_table(lake: &Lake, name: &str, job: Option<&str>) -> Result<String> {
    match crate::sys::staged_for(name) {
        Some(table) if crate::sys::staged_in_txn(name, job) => {
            crate::ddl::fine(table)?;
            Ok(name.to_string())
        }
        Some(table) => {
            crate::ddl::new_name(lake, table).await?;
            Ok(name.to_string())
        }
        None => crate::ddl::new_name(lake, name).await,
    }
}

/// The steps of a CREATE TABLE with a query, or OR REPLACE: `run` sends each statement where its door sends it (a node's
/// writer, or `pondra sql`'s leader), so both doors take the same steps. `armed` hears the name of the table a stopped
/// statement must drop (a node's memory watch: `Undo`).
pub(crate) async fn create_as<F>(run: F, lake: &Lake, c: &ast::CreateTable, job: &str, files: bool, armed: &mut (dyn FnMut(&str) + Send), scope: &crate::rights::Scope, alone: Option<(&crate::app::App, &crate::auth::Principal)>) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    let name = object(&c.name);
    if c.or_replace {
        crate::replace::replacing(&run, lake, c, &name, job, files, armed, scope).await
    } else {
        ctas(&run, lake, c, &name, job, files, armed, scope, alone).await
    }
}

/// CREATE TABLE (with a query): the table, with the query's columns, then its rows. A step that fails or stops drops the table
/// it made (`undo_made`): nothing lands, so the table goes too. Unless another try of the statement filled it meanwhile, which
/// the leader knows and a node doesn't (`ddl::undo_leaves`): then it stays, and this try is a duplicate.
async fn ctas<F>(run: &F, lake: &Lake, c: &ast::CreateTable, name: &str, job: &str, files: bool, armed: &mut (dyn FnMut(&str) + Send), scope: &crate::rights::Scope, alone: Option<(&crate::app::App, &crate::auth::Principal)>) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    // (a leader alone writes a plain table with its files, `in_one_commit`: the commit number its rows are stamped with is
    // reserved while the query's columns are worked out, a commit off the statement's path)
    let alone = alone.zip(c.query.as_ref()).filter(|((app, _), q)| writes_alone(app, &crate::text::print(&**q)) && plain(c)).map(|((app, by), q)| (app, by, crate::text::print(&**q)));
    let (spec, reserved) = futures::future::join(spec_planned(c, lake, files, scope), async {
        match &alone {
            Some((app, ..)) => Some(app.to().reserve().await),
            None => None,
        }
    })
    .await;
    let (spec, planned) = spec?;
    let spec = made_by_job(spec, job, c.query.is_some())?; // (the table is this statement's: its `made_by`, and its rows follow)
    crate::query::mark("CREATE TABLE … AS: its columns");
    let defined = match alone.zip(planned) {
        Some(((app, by, q), ctx)) => match Box::pin(in_one_commit(app, name, &spec, &q, job, ctx, by, reserved.transpose()?)).await {
            Ok(Filled::Done(out)) => return Ok(out),
            Ok(Filled::Defined(out)) => Ok(out),
            Ok(Filled::No) => run(Stmt::Define(name.to_string(), spec)).await,
            Err(e) => return raced(c.if_not_exists, name, Err(e)), // (nothing was made: no table to drop)
        },
        _ => run(Stmt::Define(name.to_string(), spec)).await,
    };
    if defined.is_err() {
        return raced(c.if_not_exists, name, defined); // (nothing was made here: no table to drop)
    }
    armed(name);
    let Some(q) = &c.query else { return defined };
    match run(Stmt::Insert(name.to_string(), filling(q))).await {
        Err(e) => match undo_made(run, name, job).await {
            Some(kept) if kept["duplicate"] == true => Ok(j!({"duplicate": true})), // (another try's rows are in it: the statement is done)
            Some(_) => Err(e),
            None => Err(crate::log::stands(e, &format!("the table {name} it made may be there still, without its rows: DROP TABLE {name} before running it again"))),
        },
        out => out,
    }
}

/// Does a CREATE TABLE … AS of `query` write its rows here, on the lake's leader alone (`in_one_commit`)? Not in a cluster,
/// whose nodes may share the work (`everywhere`), nor for a VALUES the log takes (`through_log`).
fn writes_alone(app: &crate::app::App, query: &str) -> bool {
    let values = first_word(query).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("values"));
    app.seq.is_some() && app.members.nodes().len() <= 1 && !values && !crate::returning::asked()
}

/// Does `c` declare a plain table, as `table_def` defers one: no key, identity, UNIQUE (whose rows the leader checks one by
/// one), partitions or publishing (nor does the node publish its new tables)?
fn plain(c: &ast::CreateTable) -> bool {
    let Ok(d) = crate::rules::create::declared(c) else { return false }; // (refused when the table is defined)
    // (a table with checks that keep or leave out a row is made, then filled: its rows meet them as an INSERT's, Q1a-2b)
    d.key.is_empty() && d.identity.is_empty() && d.constraints.is_empty() && d.expect.is_empty() && !d.options.contains_key("partition_by") && d.list("publish").is_none_or(|p| p.is_empty()) && default_publish().is_empty()
}

/// Can a transaction keep `c`, a CREATE TABLE … AS or one `table_def` can't defer, until COMMIT, made under a hidden name
/// (step 10, T8 and T10: `txn::made_as`)? Not a table that publishes (its copies go out once it is made, a replace's step
/// that a rename doesn't take): it runs at once, as before. An identity's sequence is named for the table's name
/// (`table_def_as`), made with it and dropped with it (`seq::drop_owned`).
pub(crate) fn stageable(c: &ast::CreateTable) -> bool {
    let Ok(d) = crate::rules::create::declared(c) else { return false }; // (refused when the table is defined, at once)
    d.list("publish").is_none_or(|p| p.is_empty()) && default_publish().is_empty()
}

/// What a leader alone did of a CREATE TABLE … AS (`in_one_commit`).
enum Filled {
    Done(Value),
    Defined(Value),
    No,
}

/// A CREATE TABLE … AS on a leader alone: its table, defined as `create_table` defines it, is written in the commit that
/// records its rows' files (`adopt::file` makes it). It took three commits on the statement's path: the table, the number its
/// rows are stamped with (`stamped`, now reserved while `ctas` works out the columns), then the files (12-01 dbt bench).
/// `Done`: its answer. `Defined`: not a plain table after all (one of its name there under this job), so it was written as
/// `define` writes it, and its rows follow as an INSERT. `No`: not here (another lake's table, a file's, rows a filter checks
/// one by one), and nothing was done. A failure before the commit leaves no table, and its files to the orphan sweep.
#[allow(clippy::too_many_arguments)]
async fn in_one_commit(app: &crate::app::App, name: &str, spec: &str, query: &str, job: &str, ctx: SessionContext, by: &crate::auth::Principal, stamped: Option<crate::log::Reserved>) -> Result<Filled> {
    let lake = &app.lake;
    let Some(seq) = &app.seq.as_ref().filter(|_| writes_alone(app, query)) else { return Ok(Filled::No) };
    let (other, table) = crate::ddl::resolve(lake, name).await?;
    if other.is_some() || crate::ext::outside_target(lake, &table).await?.is_some() || crate::ext_names::spec(&table).is_some() || by.scope.rows(&crate::rights::Privilege::Insert, &table).is_some() {
        return Ok(Filled::No);
    }
    let (table, meta, defined) = {
        let _guard = app.lock.lock().await;
        match table_def(lake, &table, spec, true).await? {
            Def::Made(out) => {
                told(&out);
                return Ok(Filled::Defined(out));
            }
            Def::Later(table, meta, out) => (table, Arc::new(*meta), out),
        }
    };
    crate::query::mark("a table defined, to be written with its files");
    // (its rows as the INSERT into it writes them, `run_listed`, stamped with the number reserved for them (nothing follows
    // a table not made yet): a Parquet file's row groups kept, or written here)
    let stamp = Stamp::reserved(lake, &table, stamped);
    let f = match crate::keep_load::kept(&crate::ext::Asking { lake, scope: &by.scope }, lake, &table, query, job, Some(&meta), &stamp).await {
        Some(f) => Some(f),
        None => write_files_as(lake, &ctx, &table, Some(meta.clone()), query, job, Some(&stamp)).await?, // (in the session its columns were planned in)
    };
    let Some(mut f) = f else { return Err(rows_let_go(&table)) }; // (its job wrote its rows, and no table has the name)
    f.by = Some(by.author());
    crate::query::mark("INSERT: files written");
    let out = {
        let _guard = app.lock.lock().await;
        record_as(lake, f, seq, Some(Box::new((*meta).clone()))).await?
    };
    crate::query::mark("INSERT: files recorded, with the table");
    told(&defined);
    Ok(Filled::Done(out))
}

/// What a statement that isn't an INSERT asks of another engine's table (`table_formats::Ability`).
fn asks(stmt: &Stmt) -> crate::table_formats::Ability {
    use crate::table_formats::Ability;
    match stmt {
        Stmt::Update(..) => Ability::Update,
        Stmt::Delete(..) => Ability::Delete,
        Stmt::Merge(..) => Ability::Merge,
        _ => Ability::Insert,
    }
}

/// A CREATE TABLE … AS sent again under its job, whose rows an earlier try wrote into a table that is gone since: nothing is
/// made, since a table made again would stay empty, and the statement must run again under a new job.
pub(crate) fn rows_let_go(name: &str) -> anyhow::Error {
    anyhow::anyhow!("{name}: this statement's rows were written before, into a table that was let go, so they can't be written again: run the statement again with a new job")
}

/// Drops the table a statement made under `name` after it failed or stopped: purged, as `made_drop` says (never another
/// statement's table). The leader's answer (`ddl::undo_leaves`'s for a table it leaves); None: it didn't answer.
pub(crate) async fn undo_made<F>(run: &F, name: &str, job: &str) -> Option<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    run(made_drop(name, job)).await.inspect_err(|e| eprintln!("left {name} as it is: the drop after its CREATE TABLE … AS failed didn't answer: {e:#}")).ok()
}

/// `create_as` on a node: each of its statements runs here, as the caller (`on_node_as`). A request stopped before its steps
/// answer drops the table it made (`Undo`: the memory watch stops a request by dropping its future, `oom.rs`).
pub(crate) async fn create_on_node(app: &crate::app::App, c: &ast::CreateTable, job: &str, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let (app_run, job_run, by_run) = (app.clone(), job.to_string(), by.clone());
    let run = move |s: Stmt| -> futures::future::BoxFuture<'static, Result<Value>> {
        let (app, job, by) = (app_run.clone(), job_run.clone(), by_run.clone());
        Box::pin(async move { step(&app, s, job, files, &by).await })
    };
    if c.or_replace && c.query.is_some() {
        seen_here(app).await; // (a query of the table it replaces reads it as its leader has it: `rewritten_on_node`'s reason)
    }
    let mut undo = Undo(None);
    let out = create_as(run, &app.lake, c, job, files, &mut |table: &str| undo.0 = Some((app.clone(), table.to_string(), job.to_string(), by.clone())), &by.scope, Some((app, by))).await;
    undo.0 = None; // (answered, or refused: whatever it made is dropped by now, or is the statement's answer)
    out
}

/// One step of a statement that takes several (a table made, then filled): `on_node_as`, where a stop that waited for the commit
/// of the step before it stops the statement (`landing`), whose `Undo` drops what it made.
async fn step(app: &crate::app::App, s: Stmt, job: String, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    crate::landing::goes_on().await;
    on_node_as(app, s, Some(job), files, by).await
}

/// A CREATE TABLE … AS in a transaction (step 10, T8: `txn::made_as`): `create_on_node`'s steps, with the table made under
/// `staged` (`sys::staged`, hidden: nobody else reads it), which the transaction's COMMIT names. A request stopped before its
/// steps answer drops it (`Undo`), as `create_on_node`'s does.
pub(crate) async fn create_staged(app: &crate::app::App, c: &ast::CreateTable, staged: &str, job: &str, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let (app_run, job_run, by_run) = (app.clone(), job.to_string(), by.clone());
    let run = move |s: Stmt| -> futures::future::BoxFuture<'static, Result<Value>> {
        let (app, job, by) = (app_run.clone(), job_run.clone(), by_run.clone());
        Box::pin(async move { step(&app, s, job, files, &by).await })
    };
    let mut undo = Undo(None);
    let out = ctas(&run, &app.lake, c, staged, job, files, &mut |table: &str| undo.0 = Some((app.clone(), table.to_string(), job.to_string(), by.clone())), &by.scope, Some((app, by))).await;
    undo.0 = None;
    out
}

/// Drops the table `job` made under `name`, if it is there (`made_drop`: never another's), as `by`: a transaction's staged
/// table that its COMMIT didn't name (`txn::Staged`).
pub(crate) async fn drop_made(app: &crate::app::App, name: &str, job: &str, by: &crate::auth::Principal) -> Result<Value> {
    Box::pin(on_node_as(app, made_drop(name, job), None, false, by)).await
}

/// An ALTER that makes its table again with its rows (`replace::add_key`, `replace::add_filled`) on a node: each of its
/// statements runs here, as the caller (`on_node_as`), and its rows are written from here. A request stopped before its steps
/// answer drops the table it staged (`Undo`), as `create_on_node`'s does.
async fn rewritten_on_node(app: &crate::app::App, stmt: &Stmt, job: &str, by: &crate::auth::Principal) -> Result<Value> {
    let job = &crate::replace::run_of(job); // (this run's own: one sent again under its job copies every row again)
    let (app_run, job_run, by_run) = (app.clone(), job.to_string(), by.clone());
    let run = move |s: Stmt| -> futures::future::BoxFuture<'static, Result<Value>> {
        let (app, job, by) = (app_run.clone(), job_run.clone(), by_run.clone());
        Box::pin(async move { step(&app, s, job, false, &by).await })
    };
    seen_here(app).await; // (a follower reads the table as its leader has it: a write landed elsewhere is in the rows copied, not a 40001)
    let mut undo = Undo(None);
    let mut armed = |staged: &str| undo.0 = Some((app.clone(), staged.to_string(), job.to_string(), by.clone()));
    let out = match stmt {
        Stmt::AddKey(table, key, named, gone) => Box::pin(crate::replace::add_key(&run, app, table, (key, named, gone.as_ref()), job, &mut armed, by)).await,
        Stmt::AddFilled(table, f, identity, if_not_exists) => Box::pin(crate::replace::add_filled(&run, app, table, f, identity.as_ref(), *if_not_exists, job, &mut armed, by)).await,
        Stmt::Retype(table, r) => Box::pin(crate::replace::retyped(&run, app, table, r, job, &mut armed, by)).await,
        _ => unreachable!("an ALTER that makes its table again"),
    };
    undo.0 = None; // (answered, or refused: what it staged is dropped by now, or is the table)
    out
}

/// Is the table a CREATE TABLE names there? None: no, or `job`'s own, its statement's sent again, which goes on from where it
/// stopped (its rows may not be in); Some(true): leave it (IF NOT EXISTS); Some(false): replace it (OR REPLACE); otherwise
/// refused.
async fn there(lake: &Lake, c: &ast::CreateTable, job: &str) -> Result<Option<bool>> {
    let name = object(&c.name);
    ensure!(!(c.or_replace && c.if_not_exists), crate::codes::coded("42601", "CREATE OR REPLACE TABLE … IF NOT EXISTS: one or the other"));
    let (other, table) = crate::ddl::resolve(lake, &name).await?;
    let lake = other.unwrap_or_else(|| lake.arc());
    match lake.cat.get::<TableMeta>(&table_key(&table)).await? {
        None => return Ok(None),
        Some(m) if !c.or_replace && m.made_by.as_deref() == Some(job) => return Ok(None),
        Some(_) => {}
    }
    if !(c.if_not_exists || c.or_replace) {
        return Err(already(&name));
    }
    Ok(Some(c.if_not_exists))
}

/// A write done through a follower is in its reads before it answers: the next statement on this
/// node sees it (a script's INSERT, then its SELECT; a CREATE TABLE … AS's INSERT into the table it
/// made), as on the leader. The follower waits until it holds everything the leader had committed
/// once the write was done (5 s at most: a view that far behind catches up by itself). By commit: a
/// node just started, before it follows the stream, answered a CREATE TABLE … AS with "no table" for
/// seconds, since a table's commit adds no log segment, which is all a leader older than this one
/// can tell (`/cluster/visible`, still asked of it).
pub async fn seen_here(app: &crate::app::App) {
    if app.seq.is_some() || app.members.reader() || !app.members.keeps_records() {
        return; // (a joined page's member: its node keeps the records, and answers its writes once its own view holds them)
    }
    holds_leaders(&app.lake, &app.members.leader().addr).await
}

/// Waits, `cap` at most, until `lake` has what its `leader` has committed (`holds`), as `seen_here` does for a member's node.
pub(crate) async fn holds_leaders(lake: &Lake, leader: &str) {
    let ask = |path: &'static str| async move { crate::calls::call(&lake.node, leader, crate::calls::Call::get(path).timeout(std::time::Duration::from_secs(2))).await };
    let cap = std::time::Duration::from_secs(5);
    let Ok(r) = ask("/cluster/committed").await else { return };
    match r.status {
        404 => {
            // (a leader older than this release: its log's end, which a table's commit doesn't move)
            let Ok(upto) = async { ask("/cluster/visible").await?.checked()?.json::<u64>().await }.await else { return };
            let deadline = crate::clock::Instant::now() + cap;
            while lake.visible() < upto && crate::clock::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        }
        _ => {
            if let Ok(c) = async { r.checked()?.json::<u64>().await }.await {
                let behind = !holds(lake, c, cap).await;
                if !lake.node.behind.swap(behind, std::sync::atomic::Ordering::Relaxed) && behind {
                    eprintln!("a write is in, and this node's reads don't have it after {} s: they wait for the leader's next flush past commits its stream missed", cap.as_secs());
                }
            }
        }
    }
}

/// Waits, `cap` at most, until this node's reads include its leader's commit `c` (`Catalog::holds`), moving its view's mark
/// as it goes when the stream isn't the whole catalog here. Does it hold `c` now?
pub(crate) async fn holds(lake: &Lake, c: u64, cap: std::time::Duration) -> bool {
    let deadline = crate::clock::Instant::now() + cap;
    loop {
        if lake.cat.holds(c) {
            return true;
        }
        if crate::clock::Instant::now() >= deadline {
            return false;
        }
        let _ = lake.cat.look().await; // (where the stream brings it: nothing to do)
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// An own table's INSERT or TRUNCATE (`own_target`): the table, its format, the INSERT's column list and its query (None: no
/// rows, a TRUNCATE).
struct OwnWrite {
    table: String,
    format: String,
    names: Option<Vec<String>>,
    query: Option<String>,
}

/// An INSERT into a table this lake keeps in another format (I9d: `CREATE TABLE … USING iceberg`), or its TRUNCATE: a DELETE with
/// no WHERE. The parser keeps a TRUNCATE as `Stmt::Truncate`; `truncate_each` sends a one-table TRUNCATE on as this DELETE
/// (`Stmt::Delete(t, None)`), so it reaches here too. None for any other statement or table. An
/// UPDATE, a DELETE with a WHERE and a MERGE of an own table are refused here by name (what isn't taken yet, L12).
async fn own_target(app: &crate::app::App, stmt: &Stmt) -> Result<Option<OwnWrite>> {
    let (t, names, query) = match stmt {
        Stmt::Insert(t, q) => (t, None, Some(q)),
        Stmt::InsertInto(t, names, q) => (t, Some(names), Some(q)),
        Stmt::Delete(t, None) => (t, None, None),
        Stmt::Update(t, ..) | Stmt::Delete(t, Some(_)) => (t, None, None),
        Stmt::Merge(m) => (&m.target, None, None),
        _ => return Ok(None),
    };
    let Ok((None, table)) = crate::ddl::resolve(&app.lake, t).await else { return Ok(None) }; // (another lake's table: its own leader's)
    let mut entry = app.lake.cat.meta(&table_key(&table)).await?;
    if entry.is_none() {
        seen_here(app).await; // (a table made through another node: this node's catalog may not hold it yet, R4)
        entry = app.lake.cat.meta(&table_key(&table)).await?;
    }
    let Some(format) = entry.and_then(|m| m.kept_by().map(str::to_string)) else { return Ok(None) };
    // (what it doesn't take yet, by name: `rules()`'s words named no table, 12-13 audit L12)
    let refused = match stmt {
        Stmt::Update(..) => Some("UPDATE isn't taken on it yet (INSERT and TRUNCATE are)"),
        Stmt::Delete(_, Some(_)) => Some("DELETE … WHERE isn't taken on it yet (TRUNCATE, or DELETE with no WHERE, is)"),
        Stmt::Merge(_) => Some("a MERGE, and what runs as one (INSERT … ON CONFLICT or OR IGNORE | REPLACE, UPDATE … FROM, DELETE … USING), isn't taken on it yet"),
        _ => None,
    };
    if let Some(what) = refused {
        return Err(TableMeta::kept_elsewhere(&table, &format, what));
    }
    Ok(Some(OwnWrite { table, format, names: names.cloned(), query: query.cloned() }))
}

/// What an own table's write isn't taken with yet (I9d), in `TableMeta::kept_elsewhere`'s words: a guest's through the inbox,
/// RETURNING, a grant that filters the rows the writer may insert (`inserts`), or delete or read (a TRUNCATE). Asked outside a
/// transaction (`run_listed`) and in one (`txn::own_kept`, I9t).
pub(crate) fn own_refused(app: &crate::app::App, table: &str, inserts: bool, by: &crate::auth::Principal) -> Option<&'static str> {
    use crate::rights::Privilege;
    let filtered = match inserts {
        true => by.scope.rows(&Privilege::Insert, table).is_some(),
        false => [Privilege::Delete, Privilege::Select].iter().any(|p| by.scope.rows(p, table).is_some()),
    };
    if app.members.by_inbox() {
        Some("a write to it needs the lake's leader, which is alive but doesn't answer from here")
    } else if crate::returning::asked() {
        Some("RETURNING isn't taken on it yet")
    } else if filtered {
        Some("a grant that filters the rows this user may write isn't checked on it yet")
    } else {
        None
    }
}

/// Is there a table for SQL's INSERT into `table` to write? A file, another engine's table
/// attached, and a name this lake can't resolve answer yes: their own paths take them (or refuse
/// them by name).
pub(crate) async fn is_there(lake: &Lake, table: &str) -> Result<bool> {
    if crate::ext_names::spec(table).is_some() || crate::ext::outside_target(lake, table).await?.is_some() {
        return Ok(true);
    }
    let Ok((other, name)) = crate::ddl::resolve(lake, table).await else { return Ok(true) };
    if let Some(own) = other.is_none().then(|| crate::txn::own_in(lake, &name)).flatten() {
        return Ok(own.is_some()); // (made by this session's transaction, or dropped by it)
    }
    match other {
        Some(other) => Ok(entry_there(&other, &name).await?.is_some()),
        None => Ok(lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some()),
    }
}

/// Another database's table's entry. Our view of that database's log is up to a look behind it, so a table the view doesn't have is
/// looked for in the log as it is now: it may have been made a moment ago, through another node or by another program.
async fn entry_there(other: &Lake, name: &str) -> Result<Option<Arc<TableMeta>>> {
    let key = table_key(name);
    if let Some(entry) = other.cat.meta(&key).await? {
        return Ok(Some(entry));
    }
    other.cat.look().await?;
    other.cat.meta(&key).await
}

/// Refuses a write of rows read before its run (the Postgres door's Parse) whose table there is none of, or that gives a value to a
/// column the table hasn't, as its run does. What only the run can say (a view's, another engine's table) is left to it, as is a
/// write `by` has no right to, which is told nothing of the table.
#[cfg(feature = "doors")]
pub(crate) async fn names_there(app: &crate::app::App, sql: &str, by: &crate::auth::Principal) -> Result<()> {
    let Some(stmt @ (Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_))) = parse(sql) else { return Ok(()) };
    if crate::temp::own(&stmt) || crate::rights::may_write(by, &stmt).is_err() {
        return Ok(());
    }
    let (lake, table) = (&app.lake, stmt.table());
    let mut there = is_there(lake, &table).await?;
    if !there {
        seen_here(app).await; // (as its run waits for a table just made through another node)
        there = is_there(lake, &table).await?;
    }
    let Ok((None, name)) = crate::ddl::resolve(lake, &table).await else { return Ok(()) };
    if !there {
        let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some();
        return match stmt {
            _ if view => Ok(()),
            Stmt::Insert(..) | Stmt::InsertInto(..) => Err(no_table(&table)),
            _ => Err(crate::codes::coded("42P01", format!("no table {table}"))),
        };
    }
    let meta = match crate::txn::own_in(lake, &name) {
        Some(own) => own,
        None => lake.cat.meta(&table_key(&name)).await?,
    };
    let Some(meta) = meta else { return Ok(()) };
    let columns = |names: &[String]| crate::rules::rows::row_columns(meta.logical_columns().into_iter().map(|(c, _)| c), names);
    match &stmt {
        Stmt::InsertInto(_, names, _) => crate::rules::rows::named(&table, &columns(names), names, &by.scope),
        Stmt::Update(_, set, _) => crate::change::set_there(&table, &columns(&[]), set, &by.scope),
        _ => Ok(()),
    }
}

/// SQL's INSERT into a name no table has: refused, as Postgres and DuckDB refuse it (42P01).
/// `CREATE TABLE … AS SELECT` makes a table of a query (`POST /insert/{t}`, the bulk door, still
/// makes one).
fn no_table(table: &str) -> anyhow::Error {
    crate::codes::coded("42P01", format!("no table {table} (CREATE TABLE {table} AS SELECT … makes one from a query)"))
}

/// The refusal of a write to another database's table that a grant here filters the rows of: its rows are written there,
/// where the filter isn't checked (SQL's, `unfiltered_there`, and a row door's: `writer::Writer::open`).
pub(crate) fn filtered_there(table: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("{table} is another database's: its rows are written there, so a filter on them in a grant here isn't checked: write them with a grant there"))
}

/// SQL's write whose rows a leader writes as the node does (another database's table, `there`, by its name here; or a change
/// of this one's sent through the bucket, `by_inbox`): refused when a grant here filters the rows it asks for, since no filter
/// is checked there. The privileges the statement asks; and SELECT's too for a change that leader carries out (`reads`: an
/// UPDATE, DELETE or MERGE whose rows it reads there, every row, `change::for_leader`). An agent's INSERT into its own
/// branch's table whose rows are worked out here (not `reads`) is checked here instead (`own_insert`), as this database's is.
fn unfiltered_there(stmt: &Stmt, name: &str, there: bool, reads: bool, scope: &crate::rights::Scope) -> Result<()> {
    use crate::rights::Privilege::{Insert, Select};
    let read = (reads && matches!(stmt, Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_))).then_some(Select);
    let here = !reads && there && scope.own(name).is_some(); // (its branch's: `own_insert` checks INSERT's filter)
    let mut asked = crate::rights::asks(stmt).1.into_iter().filter_map(|a| a.privilege()).chain(read).filter(|p| !(here && *p == Insert));
    if !asked.any(|p| if there { scope.rows_named(&p, name) } else { scope.rows(&p, name) }.is_some()) {
        return Ok(());
    }
    Err(match there {
        true => filtered_there(name),
        false => crate::codes::coded("0A000", format!("{name}'s rows are changed by the lake's leader, which this node reaches through the bucket only, and a filter on them in a grant isn't checked there: change them on a node that reaches the leader")),
    })
}

/// An agent's INSERT into its own branch's table (`named`, by its name here: `b.t`) under a filter on the rows it may insert:
/// the table's name in this database, whose grants on it are its grants there (`Scope::own`), so its rows are worked out here
/// and each is checked (`held`), as this database's INSERT under one is (`run_listed`'s `held`). None for any other write.
fn own_insert(stmt: &Stmt, named: Option<&str>, scope: &crate::rights::Scope) -> Option<String> {
    let own = scope.own(named?).filter(|_| matches!(stmt, Stmt::Insert(..)))?;
    scope.rows(&crate::rights::Privilege::Insert, &own).is_some().then_some(own)
}

/// A row door's batch into another database's table (an agent's branch: step 6 piece 6d-2), through that database's
/// leader's log, as an INSERT … VALUES into an attached lake goes (`prepare`): its producer and seq make a batch sent again
/// a duplicate. Its ack once it is in, and in this node's reads of that database (`seen_there`). `meta`: the table's entry
/// there, for its producer's mark (`log::mark_name`); `placed`: the order its rows were put by, which that leader checks
/// (`log::placed_for`).
pub(crate) async fn flush_there(other: &Arc<Lake>, table: &str, meta: &TableMeta, rows: &crate::rules::Shaped, src: Src, placed: Option<u64>) -> Result<crate::log::Ack> {
    // (its entry there now, each batch: a table whose rows its leader checks under its lock (`log::routed`) is refused by
    // name, as a flush from here would commit around that check and its joined views would miss the rows: 12-06 audit H3)
    if other.cat.meta(&table_key(table)).await?.is_some_and(|m| crate::log::routed(&m)) {
        return Err(crate::codes::coded("0A000", format!("{table} is another database's table with an enforced UNIQUE, GROUP BY views that join it, or views that take back the rows its keys' new rows replace: its rows go through its leader, which a row door here doesn't reach yet: write them with INSERT")));
    }
    let mark = (!src.producer.is_empty()).then(|| (producer_key(&crate::log::mark_name(&src, meta)), src.seq));
    let (ack, _) = tokio::sync::oneshot::channel();
    let rules = Some(crate::log::Against { parents: rows.expected().parents.clone(), ..meta.against() }); // (the entry its rows were shaped for, not `other`'s now: `Part::rules`)
    let append = Append { table: table.into(), src, batch: rows.rows().clone(), ack, placed, rules, also: rows.derived().to_vec(), followed: None };
    let out = deliver(&other.url, Some(Request::Flush(encode_flush(&pack(other, &[append]).await?)?.into())), "", false, &other.node).await?;
    match mark {
        Some((key, seq)) => seen_from(other, &[key], seq).await,
        None => {
            let _ = other.refresh().await; // (no mark to wait for: what this node reads of it, moved on)
        }
    }
    Ok(crate::log::Ack { duplicate: out["duplicate"] == true, ..Default::default() })
}

/// A write to an attached lake is in this node's reads of it before it answers, as one here is
/// (`seen_here`): our view of that lake follows its catalog every 250 ms, so the next statement
/// could read it from before the write (`smoke.py`'s CREATE TABLE … AS SELECT into another
/// database counted 0 rows, once, on macOS). It waits until the view holds the write's own mark
/// (`mark`: its job's progress, or the table made), 5 s at most.
pub(crate) async fn seen_there(other: &Lake, mark: Option<String>) {
    if let Some(key) = mark {
        seen_from(other, &[key], 0).await;
    }
}

/// `seen_there`, for one of several marks (`keys`), or for a producer that writes more than once: its mark is there from the first,
/// and holds this write from `seq` on.
async fn seen_from(other: &Lake, keys: &[String], seq: u64) {
    let deadline = crate::clock::Instant::now() + std::time::Duration::from_secs(5);
    let holds = |v: Value| v.as_u64().is_none_or(|at| at >= seq);
    let held = async || futures::future::join_all(keys.iter().map(|key| other.cat.get::<Value>(key))).await.into_iter().any(|v| v.is_ok_and(|v| v.is_some_and(holds)));
    while !held().await && crate::clock::Instant::now() < deadline {
        // (not in our view yet: a reader that follows the log looks at it, one look for all who wait here, and a commit that is in the
        // log shows then; an error is no answer, and the next round asks again)
        let _ = tokio::time::timeout_at(deadline, other.cat.look()).await;
        if !held().await {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
    // (and how far this node reads it, which its refresh moves every 250 ms: a read before then
    // took an UPDATE's old row out, from the view, but not its new one, from the log up to there)
    let _ = other.refresh().await;
}

/// The drop after a `CREATE TABLE … AS SELECT`'s INSERT failed or stopped: the table `job` made under `name`, purged. The
/// leader decides which table that is (`ddl::drop_table`, under the lake's lock): this node may not see the table yet, another
/// statement's table under the name (its `made_by` isn't `job`: a race, or a drop and a new table through another statement)
/// is that statement's rows, which it leaves, and so is one another try of the same job filled (`ddl::undo_leaves`).
fn made_drop(name: &str, job: &str) -> Stmt {
    Stmt::Ddl(vec![crate::ddl::Ddl::DropTable { name: name.into(), if_exists: true, purge: true, made_by: Some(job.into()) }])
}

/// A `CREATE TABLE … IF NOT EXISTS` that another statement made first, between its check and its definition (refused
/// 42P07 by the definition), is the table that's there: answered as `existing` answers it. Any other answer stands.
fn raced(if_not_exists: bool, name: &str, out: Result<Value>) -> Result<Value> {
    match out {
        Err(e) if if_not_exists && crate::codes::of(&e) == "42P07" => Ok(j!({"table": name, "exists": true})),
        out => out,
    }
}

/// The table a `CREATE TABLE … AS SELECT` made, dropped if its request ends before the INSERT answers: the
/// memory watch stops a request by dropping its future (`oom.rs`), so the code after the INSERT never runs.
struct Undo(Option<(crate::app::App, String, String, crate::auth::Principal)>); // (app, table, job, the statement's asker)

impl Drop for Undo {
    fn drop(&mut self) {
        let Some((app, name, job, by)) = self.0.take() else { return };
        // (as `by`, the caller that was stopped, and in its session, which tokio still holds while a future is dropped)
        let node = app.lake.node.clone();
        node.tasks.spawn_as(crate::auth::caller(), async move {
            if let Err(e) = Box::pin(on_node_as(&app, made_drop(&name, &job), None, false, &by)).await {
                eprintln!("left {name} as it is: the drop after its CREATE TABLE … AS, which stopped before it answered, didn't answer: {e:#}");
            }
        });
    }
}

// (its future made on the heap, here, and not in `on_node_as`'s: a statement's is some 270 KB, and a CREATE TABLE … AS runs
// one inside another, on a test thread's 2 MB stack)
#[inline(never)]
fn on_node_listed<'a>(app: &'a crate::app::App, stmt: Stmt, job: Option<String>, files: bool, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(async move {
        if let Stmt::Truncate(tables, how) = stmt {
            return Box::pin(truncate_each(app, tables, how, job, files, by)).await; // (its transaction's future on the heap: every statement's stays as it was)
        }
        if let Stmt::Ddl(several) = &stmt {
            // (`DROP TABLE a, b`, `ALTER TABLE t DROP COLUMN a, b`: all of it or none)
            if several.len() > 1 {
                if crate::txn::sent_together() {
                    together(app, &stmt, by).await?; // (held with those sent with it, or by itself, and then as one of its own)
                }
                if let Some(out) = Box::pin(crate::txn::kept_whole(app, job.clone(), || on_node_listed(app, Stmt::Ddl(several.clone()), None, files, by))).await? {
                    return Ok(out.unwrap_or_else(|| j!({"duplicate": true})));
                }
            }
        }
        let stmt = crate::protect::door(&app.lake, stmt, by).await?; // (a project's objects in a protected database: an apply's only; a project's fence)
        if let Some(out) = crate::temp::statement(app, &stmt, files, by).await? {
            return Ok(out); // (the session's own tables and views: on this node, in memory; a temporary table has no identity column)
        }
        if crate::txn::sent_together() {
            together(app, &stmt, by).await?;
        }
        // (an ALTER of a table the Iceberg REST door can define: one change of it at a time. Boxed, and asked of ALTERs alone:
        // every other statement's future stays as it was)
        let altered = altered(&stmt);
        let defining = match altered.is_empty() {
            true => None,
            false => Some(Box::pin(defining(app, altered.iter().map(String::as_str).collect())).await?),
        };
        let (stmt, placed) = in_sql_order(&app.lake, stmt, &by.scope).await?; // (an INSERT without a column list, into a table that moved a column)
        // (what its columns come from, noted once it ran, under the writer's rights: a refused write, or one its transaction
        // rolls back, notes nothing. A CREATE TABLE … AS's once its table is there: Q3)
        let fed = crate::column_lineage::writes_of(&stmt);
        // (each arm's future made in place: one held in a local beside its await would keep a second ~270 KB slot in every
        // write's future. An ALTER's boxed, under the lock it holds, whose own statements take it not again)
        let out = match &defining {
            Some(held) => held.covering(Box::pin(crate::log::placed_as(placed, listed_in_order(app, stmt, job, files, by)))).await?,
            None => crate::log::placed_as(placed, listed_in_order(app, stmt, job, files, by)).await?,
        };
        for w in fed.into_iter().filter_map(|w| crate::txn::fed_at_commit(w, &by.scope)) {
            Box::pin(crate::column_lineage::note(app, w, &by.scope)).await;
        }
        Ok(out)
    })
}

/// The tables an ALTER changes the definition of (its columns, options, key or name), as written, and those a CREATE OR
/// REPLACE TABLE replaces (SQL's, held for its whole run; the REST door's at its last step, `Ddl::ReplaceTable`), so a
/// replace never lands between a door's change's check and its statements (12-15 audit L9): none for any other statement.
fn altered(stmt: &Stmt) -> Vec<String> {
    match stmt {
        Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) => vec![t.clone()],
        Stmt::Create(c) if c.or_replace => vec![object(&c.name)],
        Stmt::Ddl(ds) => ds.iter().flat_map(|d| match d {
            crate::ddl::Ddl::AlterColumn { table, .. } => vec![table.clone()],
            crate::ddl::Ddl::RenameTable { name, .. } | crate::ddl::Ddl::ReplaceTable { name, .. } => vec![name.clone()],
            crate::ddl::Ddl::Swap { name, with } => vec![name.clone(), with.clone()],
            _ => vec![],
        }).collect(),
        _ => vec![],
    }
}

/// Can an engine change `meta`'s definition through the Iceberg REST door: a table published to Iceberg, or one Iceberg keeps?
/// Such a change and a statement's change of it hold the table's definition lock (`defining`, `iceberg::defining`). Read in
/// this node's catalog: a follower that hasn't yet seen a moment-old `SET (publish = 'iceberg')` takes no lock for that change.
pub(crate) fn door_defines(meta: &TableMeta) -> bool { meta.publish.iter().any(|f| f == "iceberg") || meta.kept_by() == Some("iceberg") }

/// The definition locks of `tables` (as written) that the Iceberg REST door can define too (`door_defines`), so a
/// change of them here and an engine's change through the door run one after the other, each checked against the table as
/// the other left it (`locks::definition`, 12-13 audit L8). Taken where the change starts, before the lake's lock, as the
/// door takes them; in a transaction they are its own, till its end. Waited for within the session's `lock_timeout` (10 s
/// when it has none): past it, 55P03 naming them. A name that resolves to no table takes none: the change says why.
pub(crate) async fn defining(app: &crate::app::App, tables: Vec<&str>) -> Result<crate::locks::Definition> {
    let (mut keys, mut named) = (vec![], vec![]);
    for t in tables {
        let Ok((other, name)) = crate::ddl::resolve(&app.lake, t).await else { continue };
        let lake = other.unwrap_or_else(|| app.lake.clone());
        if lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some_and(|m| door_defines(&m)) {
            keys.push(crate::locks::definition_key(&lake, &name));
            named.push(name);
        }
    }
    let wait = crate::locks::lock_wait().unwrap_or(std::time::Duration::from_secs(10));
    crate::locks::definition(app, keys, wait).await.map_err(|e| match crate::codes::of(&e) {
        "55P03" => crate::codes::coded("55P03", format!("{}: another change of its definition held it for {wait:?} (an engine's commit through the Iceberg REST door, or another ALTER of it): run this one again", named.join(", "))),
        _ => e,
    })
}

/// What a TRUNCATE says beside its tables: its identity columns number from their start again (`restart`), the tables that
/// reference one of its are emptied with it (`cascade`), and a table that isn't there is passed over (`quiet`, IF EXISTS).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Emptied {
    pub restart: bool,
    pub cascade: bool,
    pub quiet: bool,
}

impl Emptied {
    fn of(t: &ast::Truncate) -> Emptied {
        Emptied { restart: t.identity == Some(ast::TruncateIdentityOption::Restart), cascade: t.cascade == Some(ast::CascadeOption::Cascade), quiet: t.if_exists }
    }
}

/// `TRUNCATE a, b, …` (pgbench -i's): all of them or none, as Postgres's one statement. In a transaction each table's rows are
/// its DELETE of every row, kept, so its COMMIT writes them with the rest; outside one, the same in a transaction of its own
/// (`txn::as_one`, the job naming its commit), so `TRUNCATE a, nope` empties no table. Each DELETE goes through every door's
/// checks (`on_node_listed`: a temporary table's, a protected one's), after the caller's rights on every table were asked
/// (`rights::may_write`; those CASCADE adds, here). RESTART IDENTITY: their identity columns number from their start again, once
/// the rows are gone (in a client's transaction, for its own rows at once and for everyone's once its COMMIT is in:
/// `txn::restart`); a TRUNCATE sent again, whose rows went the first time, leaves them (rows written since have ids by now).
/// Sent with others and no BEGIN, it runs as outside a transaction (`txn::apart`), but one table's, which is its DELETE.
async fn truncate_each(app: &crate::app::App, tables: Vec<String>, how: Emptied, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let tables = if how.quiet { those_there(app, tables).await? } else { tables };
    let tables = if how.cascade { with_referencing(&app.lake, tables, by).await? } else { tables };
    if tables.is_empty() {
        return Ok(j!({"rows": 0}));
    }
    crate::links::truncatable(&app.lake, &tables, &by.scope).await?; // (a parent's rows go only with the children that name it: Postgres's refusal)
    let counters = if how.restart { counters(&app.lake, &tables).await? } else { vec![] };
    let all = || async {
        let mut rows = 0;
        for table in &tables {
            rows += on_node_listed(app, Stmt::Delete(table.clone(), None), None, files, by).await?["rows"].as_u64().unwrap_or(0);
        }
        Ok(j!({"rows": rows}))
    };
    if crate::txn::open() && !crate::txn::sent_together() {
        crate::txn::restarts(app, &counters).await?;
        let out = crate::txn::emptied(all()).await?;
        crate::txn::restart(&app.lake, counters).await?;
        return Ok(out);
    }
    if tables.len() > 1 || !counters.is_empty() {
        crate::txn::apart(app).await?;
    }
    if let [table] = &tables[..] {
        // (one table: its DELETE's own way, as without RESTART IDENTITY; a table that names itself goes the way it went, not through memory)
        let out = crate::txn::emptied(on_node_listed(app, Stmt::Delete(table.clone(), None), job, files, by)).await?;
        return started_again(app, &out, counters, files, by).await.map(|()| out);
    }
    // (an own table's TRUNCATE is a snapshot of its own, which `txn::as_one` can't hold beside other tables' rows)
    for table in &tables {
        if let Some(o) = own_target(app, &Stmt::Delete(table.clone(), None)).await? {
            return Err(TableMeta::kept_elsewhere(&o.table, &o.format, "TRUNCATE of it with other tables isn't taken yet: TRUNCATE it alone"));
        }
    }
    // (sent again under its job, asked first, as a WITH that writes is, `with_writes::run`: a try before marked only the tables
    // that held rows then, and the others may hold some since, which this one would take)
    if let Some(j) = &job {
        for table in &tables {
            let (other, name) = crate::ddl::resolve(&app.lake, table).await?;
            if other.is_none() && crate::txn::committed(&app.lake, j, &name).await? {
                return Ok(j!({"duplicate": true}));
            }
        }
    }
    // (TRUNCATE runs no action of a FOREIGN KEY: the children it empties are emptied with the parent, as Postgres's TRUNCATE does. Without
    // `emptied`, a `TRUNCATE p, c` outside a transaction would cascade into `c` first, and a RESTRICT of it would refuse it)
    let out = crate::txn::as_one(app, job, false, || crate::txn::emptied(all())).await?.unwrap_or_else(|| j!({"duplicate": true}));
    started_again(app, &out, counters, files, by).await.map(|()| out)
}

/// `TRUNCATE TABLE IF EXISTS`'s tables that are there, a notice for each that isn't.
async fn those_there(app: &crate::app::App, tables: Vec<String>) -> Result<Vec<String>> {
    let mut out = vec![];
    for t in tables {
        let there = schema_there(&app.lake, &t).await? && {
            let (other, name) = crate::ddl::resolve(&app.lake, &t).await?;
            let lake = other.as_deref().unwrap_or(&app.lake);
            // (a view is there too: its DELETE says that it is no table)
            crate::temp::own(&Stmt::Delete(t.clone(), None)) || entry_as_read(&app.lake, other.as_deref(), &name).await?.is_some() || lake.cat.get_raw(&crate::ddl::query_key(&name)).await?.is_some()
        };
        match there {
            true => out.push(t),
            false => crate::routines::heard(crate::answer::Notice::notice(format!("table \"{t}\" does not exist, skipping"))),
        }
    }
    Ok(out)
}

/// Is there a relation `name` as a statement of this session reads it: its own temporary one, one its transaction made (not one it
/// dropped), or a lake's table, view, sequence or index? A schema that isn't there holds none.
pub(crate) async fn relation_there(lake: &Lake, name: &str) -> Result<bool> {
    if crate::temp::made(name).is_some() {
        return Ok(true);
    }
    let (other, name) = match crate::ddl::resolve(lake, name).await {
        Err(e) if crate::codes::of(&e) == "3F000" => return Ok(false),
        found => found?,
    };
    if entry_as_read(lake, other.as_deref(), &name).await?.is_some() {
        return Ok(true);
    }
    let dropped = other.is_none() && matches!(crate::txn::own_in(lake, &name), Some(None));
    let lake = other.as_deref().unwrap_or(lake);
    Ok(!dropped && crate::ddl::taken(lake, &name).await? || crate::ddl::unclaimed(lake, &name).await.is_err())
}

/// `TRUNCATE … CASCADE`'s tables: those named, then each of this lake's that references one of them by a FOREIGN KEY, checked or
/// not, and each that references that one, on. The caller's rights on them are asked, and a notice says each, as Postgres does.
async fn with_referencing(lake: &Lake, mut tables: Vec<String>, by: &crate::auth::Principal) -> Result<Vec<String>> {
    let mut parents: Vec<String> = tables.iter().filter(|t| !crate::temp::own(&Stmt::Delete(t.to_string(), None))).filter_map(|t| crate::ddl::local(lake, t)).collect();
    let mut links = vec![];
    for (child, m) in crate::store::TABLES.all(&lake.cat).await? {
        let own = crate::txn::own_in(lake, &child); // (as this transaction has it: altered, or dropped)
        let m = match &own {
            Some(None) => continue,
            Some(Some(own)) => own.as_ref(),
            None => &m,
        };
        let named = m.constraints.iter().filter(|c| c.kind == crate::table_record::Kind::ForeignKey).filter_map(|c| c.references.as_ref());
        links.extend(named.filter_map(|(parent, _)| crate::ddl::local(lake, parent)).map(|parent| (parent, child.clone())));
    }
    let mut at = 0;
    while let Some(parent) = parents.get(at).cloned() {
        let made = crate::txn::links_to(&parent); // (on the tables this transaction made)
        for child in links.iter().filter(|(p, _)| *p == parent).map(|(_, child)| child).chain(made.iter().map(|(child, _)| child)) {
            if !parents.contains(child) {
                crate::rights::may_write(by, &Stmt::Delete(child.clone(), None))?;
                crate::routines::heard(crate::answer::Notice::notice(format!("truncate cascades to table \"{child}\"")));
                parents.push(child.clone());
                let (schema, table) = crate::text::split(child);
                tables.push(format!("{schema}.{table}")); // (its whole name: a temporary table of its short one isn't it)
            }
        }
        at += 1;
    }
    Ok(tables)
}

/// The sequences that number `tables`' identity columns, for `TRUNCATE … RESTART IDENTITY`: each its table's own (a clone
/// numbers its rows by its source's counter, which goes on: 0A000).
async fn counters(lake: &Lake, tables: &[String]) -> Result<Vec<String>> {
    let numbered = |m: &TableMeta| m.list().columns.iter().filter_map(|c| Some(c.identity.as_ref()?.sequence.clone())).collect::<Vec<_>>();
    let mut out = vec![];
    for t in tables {
        let (other, name) = crate::ddl::resolve(lake, t).await?;
        if crate::temp::own(&Stmt::Delete(t.clone(), None)) {
            continue; // (the session's own: it has no identity, and hides a table of the lake by its name)
        }
        let Some(m) = entry_as_read(lake, other.as_deref(), &name).await? else { continue }; // (none: its DELETE says)
        let ours = numbered(&m);
        if ours.is_empty() {
            continue;
        }
        ensure!(other.is_none(), crate::codes::coded("0A000", format!("TRUNCATE {t} RESTART IDENTITY: another database's ids start again from a node of that database")));
        for (also, m) in crate::store::TABLES.all(&lake.cat).await? {
            if let Some(shared) = numbered(&m).into_iter().find(|s| also != name && ours.contains(s)) {
                return Err(crate::codes::coded("0A000", format!("TRUNCATE {t} RESTART IDENTITY: {also} takes its ids from the same counter, {shared}: write TRUNCATE {t} without RESTART IDENTITY, and the ids go on")));
            }
        }
        out.extend(ours);
    }
    Ok(out)
}

/// The counters start again, once the rows are gone (one that didn't, its node stopped between: the ids go on, as without the
/// words). Not where `out` says the rows went before, by this statement's first sending.
async fn started_again(app: &crate::app::App, out: &Value, counters: Vec<String>, files: bool, by: &crate::auth::Principal) -> Result<()> {
    for name in counters.into_iter().filter(|_| out["duplicate"] != true) {
        let restart = crate::seq::Change::Alter { name, declared: vec![], restart: Some(None), rename: None, if_exists: true };
        on_node_listed(app, Stmt::Ddl(vec![crate::ddl::Ddl::Sequence(restart)]), None, files, by).await?;
    }
    Ok(())
}

/// `stmt` with each time it keeps for others to read as the instant this session reads it at, as Postgres keeps a constant: one
/// an ALTER … SET DEFAULT writes for a TIMESTAMPTZ column (as a CREATE TABLE's, `create_spec`), and those in a view's query, a
/// CHECK, a grant's filter, a partial index's condition and a UNIQUE's expressions (`zones::Constants`). What keeps them, the leader or this transaction, isn't told the session's
/// zone, and who reads them is in another. (A routine's and a task's text is a program, read in the zone of whoever runs it.)
async fn constants_told(lake: &Lake, mut stmt: Stmt, by: &crate::auth::Principal) -> Result<Stmt> {
    use crate::constraints::Change as Rule;
    use crate::ddl::{Change, Ddl};
    use crate::users::{Change as Right, On};
    fn innermost(d: &mut Ddl) -> &mut Ddl {
        match d {
            Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => innermost(then),
            d => d,
        }
    }
    // (an ADD COLUMN's DEFAULT, by the type the column will have; one it can't have is the ALTER's to refuse)
    if let (Stmt::AddFilled(_, f, None, _), Some(zone)) = (&mut stmt, crate::set::clock()) {
        let planned = column_type(lake, &f.sql_type).await.map(|(planned, ..)| planned).unwrap_or_default();
        if let Some(told) = f.default.as_deref().and_then(|text| crate::zones::default_in(text, &planned, &zone)) {
            f.default = Some(told);
        }
    }
    let Stmt::Ddl(ds) = &mut stmt else { return Ok(stmt) };
    for d in ds {
        let zone = crate::set::clock();
        if let Ddl::Constraint { table, change: Rule::Add(c, _) } = innermost(d) {
            if c.over.is_none() {
                continue;
            }
            let Ok((other, name)) = crate::ddl::resolve(lake, table).await else { continue };
            let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { continue };
            unique_told(lake, &meta, c).await?;
            continue;
        }
        let Some(zone) = zone else { break };
        match innermost(d) {
            Ddl::AlterColumn { table, column, change: Change::Default(Some(text)) } => {
                let Ok((other, name)) = crate::ddl::resolve(lake, table).await else { continue }; // (the ALTER says why)
                let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { continue };
                let told = meta.stored(column).and_then(|c| meta.col(c)).and_then(|c| crate::zones::default_in(text, &c.dtype, &zone));
                if let Some(told) = told {
                    *text = told;
                }
            }
            Ddl::Constraint { table, change: Rule::AddCheck(_, check) | Rule::AddUnproven(_, check) | Rule::AddRule(crate::rules::Expect { check, .. }) }
            | Ddl::Index(crate::index::Change::Create { table, predicate: Some(check), .. })
            | Ddl::Users(Right::Grant { on: On::Table(table), rows: Some(check), .. } | Right::Revoke { on: On::Table(table), rows: Some(check), .. }) => {
                let Ok((other, name)) = crate::ddl::resolve(lake, table).await else { continue };
                let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { continue };
                let columns = columns_as_read(&meta)?;
                if let Some(told) = Box::pin(condition_told(lake, &columns, check, &zone)).await {
                    *check = told;
                }
            }
            Ddl::CreateView { sql, text, .. } => Box::pin(view_told(lake, sql, text, None, &zone, &by.scope)).await,
            Ddl::CreateMaterialized { name, sql, text, options } => {
                Box::pin(view_told(lake, sql, text, options.get_mut("expect"), &zone, &by.scope)).await;
                if Box::pin(clocked(lake, sql, &by.scope)).await.unwrap_or(false) {
                    crate::routines::heard(crate::answer::Notice::notice(format!("{name}'s days, hours and texts of a TIMESTAMPTZ are UTC's, not {zone}'s: its rows are the same whoever writes or reads them. For {zone}'s, name it in the query: at AT TIME ZONE '{zone}'")));
                }
            }
            _ => {}
        }
    }
    Ok(stmt)
}

/// `c`, a UNIQUE over expressions of `meta`'s rows, with its times as the instants this session reads.
async fn unique_told(lake: &Lake, meta: &TableMeta, c: &mut crate::table_record::Constraint) -> Result<()> {
    let columns = columns_as_read(meta)?;
    // (each in UTC's session too, under a name of its clock's that a plan reads as any other zone: a query of the table in another
    // session says the same value, `zones::same_anywhere`)
    let zone = crate::set::clock();
    let zone = zone.as_deref().unwrap_or("Africa/Abidjan");
    let mut told = BTreeMap::new();
    for text in crate::over::texts(c) {
        if let Some(t) = Box::pin(condition_told(lake, &columns, &text, zone)).await {
            told.insert(text, t);
        }
    }
    crate::over::said_by(c, &|text| told.get(text).cloned().unwrap_or_else(|| text.to_string()));
    Ok(())
}

/// `stmt`, an upsert whose conflict is over expressions or some rows (`over::as_index`), with it said as its table's UNIQUE says it. None: any
/// other statement. (Asked of a statement wherever it is parsed to be run: its text says what its client wrote.)
pub(crate) fn target_told<'a>(lake: &'a Lake, stmt: &'a mut Stmt, scope: &'a crate::rights::Scope) -> Option<futures::future::BoxFuture<'a, Result<()>>> {
    let Stmt::Merge(m) = stmt else { return None };
    let table = m.target.clone();
    let on = m.conflict_target()?;
    let index = crate::over::as_index(on, &table)?;
    Some(Box::pin(index_told(lake, on, table, index, scope)))
}

/// `on`, the target that asks for `index` of `table`: read by the passes that read a CREATE UNIQUE INDEX, its times this session's, and found
/// by what it means (`over::meant`).
async fn index_told(lake: &Lake, on: &mut Vec<String>, table: String, index: String, scope: &crate::rights::Scope) -> Result<()> {
    let (other, name) = crate::ddl::resolve(lake, &table).await?;
    let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { return Ok(()) }; // (none: its run says)
    if crate::over::matched(on, &meta.logical_ref(), &table).is_ok() {
        return Ok(());
    }
    let index = crate::front::expand(&crate::host::Asking::of(lake, scope), &crate::grouping::text(&index), &std::collections::HashMap::new()).await?;
    if let Some(Stmt::Ddl(mut ds)) = parse(&index) {
        if let Some(crate::ddl::Ddl::Constraint { change: crate::constraints::Change::Add(c, _), .. }) = ds.first_mut() {
            unique_told(lake, &meta, c).await?;
            *on = crate::over::meant(&meta.logical_ref(), c)?;
        }
    }
    Ok(())
}

/// The columns of a table's entry as a condition over its rows reads them.
fn columns_as_read(meta: &TableMeta) -> Result<datafusion::common::DFSchema> {
    let columns = crate::answer::schema_of(meta.star().iter().map(|(c, t)| (c.as_str(), t.as_str())))?;
    Ok(datafusion::common::DFSchema::try_from(columns.as_ref().clone())?)
}

/// `condition` (a CHECK's, a grant's filter) over a table's `columns`, its times as the instants a session in `zone` reads
/// (`zones::Constants`). None: as it is, a condition that doesn't plan too, which what keeps it refuses in its own words.
async fn condition_told(lake: &Lake, columns: &datafusion::common::DFSchema, condition: &str, zone: &str) -> Option<String> {
    let constants = crate::zones::Constants::of(condition, zone)?;
    let ctx = crate::set::planned_in(lake.session_with(1), zone).await.ok()?;
    let e = ctx.parse_sql_expr(&crate::row_filter::read_by_none(&constants.stood_in()).ok()?, columns).ok()?;
    let e = crate::rules::fit::analyzed(&ctx, e, columns).ok()?;
    let mut texts = std::collections::HashSet::new();
    crate::zones::constants_in(&e, &mut texts).ok()?;
    constants.told(&constants.read(&texts))
}

/// A view's query `sql`, its author's `text` of it (`authored.rs`) and a materialized view's `checks` on its rows (its option,
/// JSON), their times as the instants this session, in `zone`, reads (`zones::Constants`). A query that doesn't plan is as it
/// is: what makes the view refuses it in its own words. A `text` whose times don't stand as the query's do is left too, and
/// then isn't the query's (`authored::proved`): the view is shown as its query reads.
pub(crate) async fn view_told(lake: &Lake, sql: &mut String, text: &mut Option<String>, checks: Option<&mut String>, zone: &str, scope: &crate::rights::Scope) {
    let asked = sql.clone();
    let mut constants = crate::zones::Constants::of(&asked, zone);
    let checks = checks.filter(|c| c.contains('\''));
    if constants.is_none() && checks.is_none() {
        return;
    }
    let mut plan = analyzed_view(lake, constants.as_ref().map_or_else(|| asked.clone(), |c| c.stood_in()), scope).await;
    if plan.is_err() && constants.is_some() {
        // (a query that groups by a condition on a time writes it twice, and means one)
        constants = constants.map(|c| c.alike());
        plan = analyzed_view(lake, constants.as_ref().map_or_else(|| asked.clone(), |c| c.stood_in()), scope).await;
    }
    let Ok(plan) = plan else { return };
    if let Some(checks) = checks {
        let mut all: Vec<crate::rules::Expect> = crate::from_json::read(checks).unwrap_or_default();
        for e in all.iter_mut() {
            if let Some(told) = condition_told(lake, plan.schema(), &e.check, zone).await {
                e.check = told;
            }
        }
        if let (false, Ok(told)) = (all.is_empty(), serde_json::to_string(&all)) {
            *checks = told;
        }
    }
    let Some(constants) = constants else { return };
    let read = constants.read(&crate::zones::constants_of(&plan));
    if let Some(told) = constants.told(&read) {
        let theirs = text.as_deref().and_then(|t| crate::zones::Constants::of(t, zone).filter(|c| c.same_as(&constants))?.told(&read));
        if theirs.is_some() {
            *text = theirs;
        }
        *sql = told;
    }
}

/// A view's query as its session analyzes it, for its columns and the types its constants are read as (`view_told`).
async fn analyzed_view(lake: &Lake, sql: String, scope: &crate::rights::Scope) -> Result<datafusion::logical_expr::LogicalPlan> {
    let (state, plan) = planned_view(lake, &sql, scope).await?;
    Ok(state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?)
}

/// A view's query as its session plans it, before it is analyzed.
async fn planned_view(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<(datafusion::execution::SessionState, datafusion::logical_expr::LogicalPlan)> {
    let expanded = crate::routines::expand(lake, sql, scope).await?;
    let planned = crate::sys::planned(&expanded)?;
    let ctx = session_for(lake, &planned, "", None, scope).await?;
    let plan = crate::engine::sql(&ctx, &planned).await?.into_unoptimized_plan();
    Ok((ctx.state(), plan))
}

/// Whether the rows of a view's query `sql` go by a session's time zone (`zones::clocked`).
async fn clocked(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<bool> {
    let (state, plan) = planned_view(lake, sql, scope).await?;
    Ok(crate::zones::clocked(&plan, &state)?)
}

/// What `d` names that needn't be there: a `DROP … IF EXISTS`'s, or an ALTER's of an index or a sequence. (A table's or a view's is passed
/// over before it is read: `routines::skipped`.)
fn may_be_gone(d: &crate::ddl::Ddl) -> &[String] {
    use crate::{ddl::Ddl, index::Change as Index, seq::Change as Seq, types::Change as Type};
    match d {
        Ddl::DropTable { name, if_exists: true, .. }
        | Ddl::DropView { name, if_exists: true }
        | Ddl::Index(Index::Rename { name, if_exists: true, .. })
        | Ddl::Sequence(Seq::Alter { name, if_exists: true, .. } | Seq::Own { name, if_exists: true, .. }) => std::slice::from_ref(name),
        Ddl::Index(Index::Drop { names, if_exists: true }) | Ddl::Sequence(Seq::Drop { names, if_exists: true }) | Ddl::Type(Type::Drop { names, if_exists: true }) => names,
        _ => &[],
    }
}

/// `stmt` without the names of `may_be_gone` in a schema that isn't there: nothing of them is, as in Postgres, and its notice says so.
/// None: it has no other. A node that follows its leader looks again once it has what the leader committed.
async fn in_schemas_there(app: &crate::app::App, mut stmt: Stmt) -> Result<Option<Stmt>> {
    use crate::{ddl::Ddl, index::Change as Index, seq::Change as Seq, types::Change as Type};
    let Stmt::Ddl(ds) = &mut stmt else { return Ok(Some(stmt)) };
    let mut gone = std::collections::BTreeSet::new();
    // (a staged table of a schema dropped meanwhile, or that no COMMIT made, is still there, and goes: `sys::staged_for`)
    for n in ds.iter().flat_map(may_be_gone).filter(|n| n.contains('.') && crate::sys::staged_for(n).is_none()) {
        if !schema_there(&app.lake, n).await? && {
            seen_here(app).await;
            !schema_there(&app.lake, n).await?
        } {
            gone.insert(n.clone());
        }
    }
    if gone.is_empty() {
        return Ok(Some(stmt));
    }
    for n in &gone {
        crate::routines::heard(crate::answer::Notice::notice(format!("schema \"{}\" does not exist, skipping", n.rsplit('.').nth(1).unwrap_or(n))));
    }
    ds.retain(|d| may_be_gone(d).is_empty() || may_be_gone(d).iter().any(|n| !gone.contains(n)));
    for d in ds.iter_mut() {
        if let Ddl::Index(Index::Drop { names, .. }) | Ddl::Sequence(Seq::Drop { names, .. }) | Ddl::Type(Type::Drop { names, .. }) = d {
            names.retain(|n| !gone.contains(n));
        }
    }
    Ok((!ds.is_empty()).then_some(stmt))
}

/// Is the schema, or the attached lake, of `name` there?
async fn schema_there(lake: &Lake, name: &str) -> Result<bool> {
    match crate::ddl::resolve(lake, name).await {
        Err(e) if crate::codes::of(&e) == "3F000" => Ok(false),
        found => found.map(|_| true),
    }
}

async fn listed_in_order(app: &crate::app::App, stmt: Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let Some(stmt) = in_schemas_there(app, stmt).await? else { return Ok(j!({"exists": false})) };
    identity(&app.lake, &stmt).await?; // (every SQL write's identity, before the DDL and transaction splits: autocommit and transactions both meet it)
    let mut stmt = constants_told(&app.lake, stmt, by).await?;
    if let Some(told) = target_told(&app.lake, &mut stmt, &by.scope) {
        told.await?;
    }
    let stmt = entry_alone(app, stmt, job.as_deref()).await?; // (an ALTER of a type the entry carries alone is a DDL, kept by a transaction as one)
    let stmt = key_dropped(app, stmt, job.as_deref()).await?;
    // DDL in an open transaction runs at once, as a commit of its own (ADR-067 §7); the notice follows its success. A
    // CREATE TABLE … AS's steps run at once too (`at_once`), so they are not kept.
    // (a CREATE TABLE in a transaction, and the DROP TABLE of one it made: the transaction's own until COMMIT)
    // (asked only of DDL: the rest doesn't make its future, ~46 KB copied for each single-row INSERT, 12-01 callgrind)
    if crate::txn::keeps(&stmt) {
        if let Some(out) = Box::pin(crate::txn::kept_ddl(app, &stmt, files, by)).await? {
            told(&out); // (CREATE INDEX's, kept or IF NOT EXISTS, as at once)
            return Ok(out);
        }
        crate::txn::apart(app).await?; // (one no transaction keeps, sent with others and no BEGIN)
    }
    // (and an agent's write to its branch, another database's table: `txn::branch_at_once`, step 6 piece 6d-2 D)
    let note = match Box::pin(crate::txn::ddl_at_once(app, &stmt)).await? {
        Some(note) => Some(note),
        None => crate::txn::branch_at_once(&stmt, &by.scope)?.map(|note| (note, None)),
    };
    if let Some((note, stays)) = note {
        // (a rename at once in a transaction keeps its readers and grants on its name: `ddl::rename`'s `stays`)
        let stmt = match stmt {
            Stmt::Ddl(mut ds) => {
                for d in &mut ds {
                    if let crate::ddl::Ddl::RenameTable { stays, .. } = d {
                        *stays = true;
                    }
                }
                Stmt::Ddl(ds)
            }
            s => s,
        };
        let out = Box::pin(crate::txn::at_once(run_listed(app, stmt, job, files, by))).await;
        if let (Err(_), Some(stays)) = (&out, stays) {
            crate::routines::heard(crate::answer::Notice::notice(stays));
        }
        let out = out?;
        if out["exists"] != true && out["unchanged"] != true {
            crate::routines::heard(crate::answer::Notice::notice(note)); // (IF NOT EXISTS left the table as it was: nothing ran)
        }
        return Ok(out);
    }
    if let Some(out) = crate::txn::statement(app, &stmt, files, by).await? {
        return Ok(out); // (in a transaction: kept until COMMIT, ADR-036 §5)
    }
    run_listed(app, stmt, job, files, by).await
}

/// A statement once the session's own tables and its transaction have had their turn (`on_node_listed`): written here
/// or by the leader. Its rarer or heavier branches' futures go on the heap where they are made (`Box::pin`), so a plain
/// INSERT's holds what it awaits and no more: unboxed, an INSERT … SELECT's spread across the nodes (`everywhere`, 259 KB)
/// made every statement's 264 KB (rust-futures rule 1).
async fn run_listed(app: &crate::app::App, stmt: Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    // (only a job its client named pays for being sent again: no other statement makes this future)
    match job.as_deref().and_then(|j| marks_of(&stmt, j)) {
        Some(marks) => Box::pin(run_once(app, stmt, &marks, job, files, by)).await,
        None => run_here(app, stmt, job, files, by).await,
    }
}

/// The marks any of which says that `stmt` ran before under `job`, a name its client gave it: a script or a task's run is sent
/// again whole, and a statement that ran then must do nothing now, whatever the ones after it did since (a DELETE that found
/// nothing would delete the rows the script's next INSERT wrote; a CREATE TABLE would be refused for the table it made). The
/// first is the one left for it when its own writes leave none (`leave_mark`). None: no such job, or a statement with a record
/// of its own: a DDL (`once_mark`), a replace's steps (`replace.rs`), a file's load (`copy::Load`).
fn marks_of(stmt: &Stmt, job: &str) -> Option<Vec<String>> {
    if !client_named(job) || crate::copy::load_of(job).is_some() {
        return None;
    }
    let made = || made_mark(job);
    let rows = || rows_marks(job);
    Some(match stmt {
        Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) if crate::sys::staged_for(&stmt.table()).is_none() => rows().into(),
        Stmt::Create(c) if !c.or_replace => std::iter::once(made()).chain(rows().into_iter().filter(|_| c.query.is_some())).collect(),
        Stmt::AddColumn(..) | Stmt::SetOptions(..) | Stmt::AddKey(..) => vec![made()],
        _ => return None,
    })
}

/// The mark left for a CREATE TABLE or an ALTER of `job` whose own writes leave none.
fn made_mark(job: &str) -> String { format!("ddl:{job}:table") }

/// The marks a statement's rows leave under `job`: a change's, and its files'.
fn rows_marks(job: &str) -> [String; 2] { [format!("sql:{job}"), format!("job:{job}")] }

/// Did a CREATE TABLE … AS of `job` run (the marks `marks_of` gives one)? Then no table is made for its rows again (`table_def`),
/// and the one they are in isn't undone (`ddl::undo_leaves`).
pub(crate) async fn wrote(lake: &Lake, job: &str) -> Result<bool> {
    for m in std::iter::once(made_mark(job)).chain(rows_marks(job)) {
        if lake.cat.get::<u64>(&producer_key(&m)).await?.unwrap_or(0) > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `run_here`, unless one of `marks` (`marks_of`) says the statement ran before: then its answer is a duplicate's.
async fn run_once(app: &crate::app::App, stmt: Stmt, marks: &[String], job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let Ok((other, table)) = crate::ddl::resolve(&app.lake, &stmt.table()).await else { return run_here(app, stmt, job, files, by).await }; // (no name of a table's: refused, or written, in its own way)
    let lake = other.clone().unwrap_or_else(|| app.lake.arc());
    if lake.cat.meta(&table_key(&table)).await?.is_some_and(|m| m.kept_by().is_some()) {
        return run_here(app, stmt, job, files, by).await; // (another format's: its snapshot holds the job, rows or none, and a duplicate's answer names it)
    }
    for m in marks {
        if lake.cat.get::<u64>(&producer_key(m)).await?.unwrap_or(0) > 0 {
            return Ok(j!({"duplicate": true}));
        }
    }
    let out = run_here(app, stmt, job, files, by).await?;
    if out["duplicate"] != true && out["rows"].as_u64().unwrap_or(0) == 0 {
        leave_mark(app, &lake, other.is_some(), &table, &marks[0]).await?;
    }
    Ok(out)
}

/// Leaves `mark` in `lake`, the one `table` is in (`there`: another than this node's): a write of no rows to it, whose progress
/// alone is kept, as a Kafka group's offset is. A name that holds no table (a view's, with IF NOT EXISTS) has none left.
async fn leave_mark(app: &crate::app::App, lake: &Arc<Lake>, there: bool, table: &str, mark: &str) -> Result<()> {
    let Some(meta) = lake.cat.meta(&table_key(table)).await? else { return Ok(()) };
    let none = RecordBatch::new_empty(crate::answer::schema(&meta.logical_columns())?);
    let src = Src { producer: mark.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
    let inbox = app.members.by_inbox();
    if !(there || inbox) {
        return app.log()?.append(table.into(), src, none).await.map(drop);
    }
    let append = Append { table: table.into(), src, batch: none, ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
    let req = Request::Flush(encode_flush(&pack(lake, &[append]).await?)?.into());
    deliver(&lake.url, Some(req), if inbox { job() } else { "" }, inbox, &app.lake.node).await?; // (as the statement's own went)
    seen_there(lake, Some(producer_key(mark))).await;
    Ok(())
}

/// `Stmt::Invalid`'s refusal: how the statement was written, unless its words say another kind.
pub(crate) fn unread(why: &str) -> anyhow::Error { crate::codes::or("42601", anyhow::anyhow!("{why}")) }

/// `run_listed`'s statement itself, whether it was sent before or not.
async fn run_here(app: &crate::app::App, stmt: Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    if let Stmt::Invalid(why) = stmt {
        return Err(unread(&why));
    }
    if let Stmt::Refused(code, why) = stmt {
        return Err(crate::codes::coded(code, why));
    }
    // (a backup is read, and backed up itself; COPY … TO writes outside it: ADR-070)
    if crate::backup::frozen(&app.lake) && !crate::backup::reads_only(&stmt) {
        return Err(crate::backup::refused(Some(&app.lake.url)));
    }
    // (COPY … TO reads the lake and writes no lake: a reader may export, as Postgres's read-only transactions allow it)
    if let Stmt::CopyTo(query, to, options) = &stmt {
        let over = Box::pin(copied_over(app, query, &by.scope)).await?;
        return Box::pin(crate::copy::copy_to(&app.lake, query, to, options, &over, app.members.me(), &by.scope)).await; // (files outside the lake: from here, or every node its share)
    }
    let named = job.is_some(); // (a job a client sent: its retry may be a duplicate already committed)
    let (lake, job) = (&app.lake, job.unwrap_or_else(crate::log::auto_job));
    // (a guest whose leader doesn't answer from here writes through the bucket's inbox, one request at a time: `by_inbox`;
    // it reads as a reader does. What the inbox can't carry is refused by name before anything is read or written)
    let inbox = app.members.by_inbox();
    if inbox {
        not_by_inbox(&stmt)?;
    } else {
        ensure!(!app.members.reader(), crate::codes::coded("25006", "read-only node")); // (above a view of a folder's write: a reader writes no file either)
    }
    if let Stmt::UndropFile(path) = &stmt {
        return crate::files::undrop(&app.lake, path, &by.name, &by.scope).await; // (the lake's files: a writer's, and a `.py` an admin's, `rights::asks`)
    }
    if let Some((query, to, options)) = crate::ext::view_write(&app.lake, &stmt, &by.scope).await? {
        let over = Box::pin(copied_over(app, &query, &by.scope)).await?;
        let out = Box::pin(crate::copy::copy_to(&app.lake, &query, &to, &options, &over, app.members.me(), &by.scope)).await?; // (a view of a folder: a new file in it)
        return Ok(j!({"rows": out["copied"]}));
    }
    // A joined page's query INSERT is staged (`stage_insert`): its rows are written here as the page's own files, and its node writes
    // and checks them as it checks any INSERT. Before `whole_rows`, which would run the table's defaults and sequences here.
    if !app.members.keeps_records() {
        if let Some((table, names, query)) = staging(&stmt) {
            return stage_insert(app, table, names, query, &job, files, &by.scope).await;
        }
    }
    // An own table's INSERT or TRUNCATE (I9d): its next snapshot, written from here, its pointer moved by the leader
    // (`write_outside::own`). What it doesn't take yet is refused in `TableMeta::kept_elsewhere`'s words.
    if let Some(o) = own_target(app, &stmt).await? {
        if let Some(what) = own_refused(app, &o.table, o.query.is_some(), by) {
            return Err(TableMeta::kept_elsewhere(&o.table, &o.format, what));
        }
        return crate::write_outside::own(app, &o.table, o.names, o.query.as_deref(), &job, &by.scope, None).await;
    }
    let stmt = match stmt {
        Stmt::InsertInto(t, names, query) => match crate::ext::outside_target(&app.lake, &t).await? {
            // (another engine's table: its writer places the list in the schema it writes by, `write_outside::columns`; a guest's,
            // sent through the inbox, is placed here: the columns the list leaves out are NULL, as its format keeps no DEFAULT)
            Some(target) if inbox => Stmt::Insert(t.clone(), crate::rules::rows::rows_for(&t, &crate::write_outside::columns(&app.lake, &target, &by.scope).await?, &names, &query, &|_| None, &by.scope)?),
            Some(_) => Stmt::InsertInto(t, names, query),
            None => Stmt::Insert(t.clone(), whole_rows(&app.lake, &t, &names, &query, &by.scope).await?),
        },
        Stmt::Insert(t, query) => {
            if !is_there(&app.lake, &t).await? {
                seen_here(app).await; // (a table just made through another node: this one holds it once it holds what its leader had; a reader, and so a guest by the inbox, waits for nothing)
                if !is_there(&app.lake, &t).await? {
                    return Err(no_table(&t));
                }
            }
            Stmt::Insert(t, query)
        }
        s => s,
    };
    crate::constraints::may_reference_in(lake, &stmt, &by.scope).await?; // (a FOREIGN KEY's maker reads all of its parent: 12-08 audit M1)
    if let Stmt::Ddl(ddls) = stmt {
        crate::users::may_lock(app, &ddls, by).await?;
        return Box::pin(ddl_listed(app, ddls, &job, named, files, by)).await;
    }
    if inbox {
        return Box::pin(by_inbox(app, stmt, &job, files, &by.scope, Some(by.author()))).await;
    }
    if let Stmt::CopyInto(table, from, options) = &stmt {
        return Box::pin(crate::copy::copy_into(app, table, from, options, by)).await; // (files into a table, each once a version)
    }
    let open = |ctx: SessionContext| if files { crate::engine::with_files(ctx) } else { ctx };
    // CREATE TABLE … AS SELECT, and OR REPLACE: the steps `create_as` takes, on this node.
    if let Stmt::Create(c) = &stmt {
        if let Some(out) = Box::pin(existing(app, c, &job)).await? {
            return Ok(out);
        }
        if c.query.is_some() || c.or_replace {
            return Box::pin(create_on_node(app, c, &job, files, by)).await;
        }
    }
    // Another engine's table, attached (`ATTACH … (TYPE delta | iceberg)`): its next version,
    // written from here.
    if let Some(target) = crate::ext::outside_target(lake, &stmt.table()).await? {
        let (names, query) = match &stmt {
            Stmt::Insert(_, query) => (None, query),
            Stmt::InsertInto(_, names, query) => (Some(names.clone()), query),
            _ => return Err(crate::table_formats::may(&stmt.table(), &crate::ext_names::spec(&target).map(|s| s.format).unwrap_or_default(), asks(&stmt)).err().unwrap_or_else(|| crate::codes::coded("42809", format!("{}: another engine's table", stmt.table())))),
        };
        return crate::write_outside::insert(lake, &target, &stmt.table(), names, query, &job, &by.scope).await;
    }
    // (an UPDATE's, DELETE's or MERGE's target reaches here named as its files already: it read
    // "no table" with a quoted path)
    if let Some(spec) = crate::ext_names::spec(&stmt.table()) {
        let named = spec.urls.join(", ");
        return Err(match crate::table_formats::named(&spec.format) {
            Some(f) => crate::table_formats::refused(&named, f, asks(&stmt)),
            None => crate::codes::coded("0A000", format!("{named}: files; {} changes a table (another engine's, {}, as its format says), and files are written anew with COPY … TO", asks(&stmt).said(), crate::table_formats::names())),
        });
    }
    if let Stmt::AddKey(..) | Stmt::AddFilled(..) | Stmt::Retype(..) = &stmt {
        return Box::pin(rewritten_on_node(app, &stmt, &job, by)).await; // (the table made again, keyed, or with a value in each row)
    }
    // (a key that names the table says what its change does to the rows there: a transaction of its own, which holds those too, whatever
    // the table's kind. Before `changes`, `narrow` and `autocommit`: the leader's changes run no action, `links::acts`)
    if Box::pin(crate::links::acts(lake, &stmt)).await? {
        if named && sent(lake, &job).await? {
            return Ok(j!({"duplicate": true})); // (in already, before a key named the table)
        }
        let sql = stmt.change_sql().context("no SQL for the change")?;
        return Box::pin(crate::txn::alone(app, &sql, stmt, named.then(|| job.clone()), files, by)).await;
    }
    // UPDATE and DELETE of an append table, and MERGE: the leader's (of the table's lake), from
    // one snapshot (`change.rs`). Another leader is sent what it can't read (ADR-028).
    if let Some(sql) = changes(lake, &stmt, &by.scope).await? {
        return by_leader(app, stmt, sql, job, files, by).await;
    }
    // A table of an attached lake: the work runs here, that lake's leader records it.
    let (other, table) = crate::ddl::resolve(lake, &stmt.table()).await?;
    if let Some(other) = other {
        crate::users::across_write(&app.lake, &other, &attached_as(&stmt), &table, &stmt, &by.scope).await?; // (that lake's own sign-in)
        let there = |e| crate::codes::there(e, &attached_as(&stmt));
        let req = Box::pin(prepare(lake, &other, &table, Some(&crate::auth::catalog_name(&stmt.table())), &stmt, &job, files, &by.scope, Some(&by.author()))).await.map_err(there)?;
        let mark = match &req {
            Some(r) => request_mark(&other, r, &job).await,
            None => None,
        };
        let out = inserted(&other.url, req, &table, &job, false, &lake.node).await.map_err(there);
        if out.is_ok() {
            seen_mark(&other, mark).await;
        }
        return match &stmt {
            Stmt::Create(c) => raced(c.if_not_exists, &object(&c.name), out),
            _ => out,
        };
    }
    let stmt = stmt.on(table.clone());
    match &stmt {
        Stmt::Create(c) => {
            let spec = made_by_job(create_spec(c, lake, files, &by.scope).await?, &job, false)?; // (a plain CREATE TABLE is its statement's too)
            return raced(c.if_not_exists, &object(&c.name), Box::pin(define(app, &table, &spec)).await);
        }
        Stmt::Define(_, spec) => return Box::pin(define(app, &table, spec)).await,
        Stmt::SetOptions(t, o, _) if o.iter().any(|(k, _)| k == "table_format") => return Box::pin(set_using(app, t, o, by)).await, // (I12a: ALTER TABLE … SET USING)
        Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) => {
            return match alter_spec(lake, &table, &stmt).await? {
                Some(spec) => Box::pin(define(app, t, &spec)).await,
                None => Ok(j!({"table": t, "unchanged": true})),
            };
        }
        _ => {}
    }
    let stored = lake.cat.meta(&table_key(&table)).await?; // (a plain INSERT's routing reads it as stored)
    let meta = stored.as_ref().map(|m| m.logical_ref()); // (rows under SQL's names: the log keeps them stored, `log::pack`)
    if let (Some(m), Stmt::Insert(..)) = (&meta, &stmt) {
        crate::txn::merges_unseen(&table, m, &by.scope)?;
    }
    // A keyed table's UPDATE or DELETE outside a transaction is a transaction of its own (ADR-067 §7): it locks the keys
    // it changes, so a change worked out from a snapshot can't overwrite a commit that landed meanwhile. Its producer is
    // the job, so a retry of it is a duplicate. A MERGE gets here only when `changes` took it as an upsert by its
    // keys (`point_upsert`, which asked the same question): the other MERGEs and the UNIQUE tables never do.
    // A plain INSERT into a table whose key is checked (`TableMeta::key_checked`) is one too: its key must be new, and its
    // locks make two nodes' INSERTs of one new key wait for each other (`txn::autocommit_as`).
    let keyed = meta.as_ref().is_some_and(|m| !m.key.is_empty());
    let key_insert = matches!(stmt, Stmt::Insert(..)) && stored.as_ref().is_some_and(|m| m.key_checked());
    // (it takes a key from a table that an enforced FOREIGN KEY names: a transaction of its own, whose COMMIT looks for the rows that
    // name it, `links`. More rows than row locks are taken for: its leader's, as below)
    if keyed && stored.as_ref().is_some_and(|m| crate::links::takes(m, &stmt)) {
        if named && sent(lake, &job).await? {
            return Ok(j!({"duplicate": true})); // (in already, before a key named the table)
        }
        let sql = stmt.change_sql().context("no SQL for the change")?;
        let stmt = stmt.on(crate::temp::beside(&table)); // (read again by its name)
        return match Box::pin(crate::txn::narrow(crate::txn::alone(app, &sql, stmt, named.then(|| job.clone()), files, by))).await {
            Err(e) if e.is::<crate::locks::Wide>() && !crate::returning::asked() => {
                let stmt = parse(&sql).context("not a write")?;
                by_leader(app, stmt, sql, job, files, by).await
            }
            out => out,
        };
    }
    if (keyed && matches!(stmt, Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_))) || key_insert {
        return match Box::pin(crate::change::FILES.scope(files, crate::txn::autocommit(app, &stmt, crate::txn::Job { id: &job, named }, by))).await {
            // (more rows than row locks are taken for: its leader's, as an append table's. One whose RETURNING wants its rows
            // here runs as a transaction of its own instead, `returning::write`)
            Err(e) if e.is::<crate::locks::Wide>() && !crate::returning::asked() => match stmt.change_sql() {
                Some(sql) => by_leader(app, stmt, sql, job, files, by).await,
                None => Err(e),
            },
            out => out,
        };
    }
    // (an INSERT a filter on the rows its writer may insert holds: its rows are worked out here, so each is checked, `rows_of`:
    // never written as files, kept as a file's row groups, or spread over the nodes unread)
    let held = matches!(stmt, Stmt::Insert(..)) && by.scope.rows(&crate::rights::Privilege::Insert, &table).is_some();
    let sql = match (&meta, &stmt) {
        (Some(m), Stmt::Insert(_, query)) if through_log(m, &stmt) || crate::returning::asked() || held => {
            // A resend whose job's mark is still kept is answered as the duplicate it is, before its statement runs again (the
            // leader's log would answer the same, once the rows were worked out: `Ack::duplicate`).
            if named && sent(lake, &job).await? {
                return Ok(j!({"duplicate": true}));
            }
            query.clone() // (a RETURNING's rows: worked out here)
        }
        (_, Stmt::Insert(_, query)) => {
            // A CREATE TABLE … AS FROM a Parquet file keeps its row groups, or the rows are written as always (`keep_load`).
            let to = app.to();
            let stamp = Stamp::of(lake, &table, Some(&to));
            let f = match crate::keep_load::kept(&crate::ext::Asking { lake, scope: &by.scope }, lake, &table, query, &job, stored.as_ref(), &stamp).await {
                Some(f) => Some(f),
                None => {
                    match Box::pin(everywhere(app, &table, query, &job, &stamp, files || meta.is_none(), &by.scope)).await? {
                        Some(f) => f,
                        None => {
                            let ctx = open(crate::pg_catalog::session_for_write(lake, query, None, &by.scope).await?);
                            match &stored {
                                // (its writer's other end: the statement's rights, asked as its writer opens, `Ask::Sql`)
                                Some(m) => {
                                    let ask = crate::writer::Ask::Sql(crate::rights::asks(&stmt).1);
                                    let mut writer = crate::writer::Writer::with(app, by.clone(), &table, m.clone(), m.rules()?, crate::rules::How::Insert, ask)?;
                                    match Box::pin(writer.stage(&ctx, query, &job, &stamp)).await? {
                                        crate::writer::Staged::Files(f) => Some(f),
                                        crate::writer::Staged::In(out) => return Ok(out), // (few rows, in the log as a VALUES's are)
                                    }
                                }
                                // (a table the INSERT makes has no entry yet, so no rules: its rows go as the query gives them)
                                None => Box::pin(write_files(lake, &ctx, &table, query, &job, Some(&stamp))).await?,
                            }
                        }
                    }
                }
            };
            let Some(mut f) = f else { return Ok(j!({"duplicate": true})) };
            f.by = Some(by.author());
            crate::query::mark("INSERT: files written");
            let recorded = Box::pin(app.record_files(f)).await;
            crate::query::mark("INSERT: files recorded");
            return match recorded {
                // (as the job it is: under another name its client's resend found no mark and wrote the rows a second time, and a
                // COPY's file was never noted as loaded, `copy::load_of`)
                Err(e) => {
                    again(e).await?;
                    Box::pin(on_node_as(app, Stmt::Insert(table, query.clone()), Some(job), files, by)).await
                }
                recorded => recorded,
            };
        }
        (None, _) => bail!(crate::codes::coded("42P01", format!("no table {table}"))),
        _ => bail!(crate::codes::coded("42809", "UPDATE and DELETE need a keyed table (append tables only take INSERTs)")),
    };
    // Through the one write path (`Writer`, step 9 piece 2a): the statement's rights, its rows shaped once and held by its
    // writer's INSERT filter, then the log, which doesn't check them again while the table is the one they were shaped for.
    let stored = stored.expect("a table");
    let rules = stored.rules()?;
    let how = if matches!(stmt, Stmt::Insert(..)) { crate::rules::How::Insert } else { crate::rules::How::Change };
    let ask = crate::writer::Ask::Sql(crate::rights::asks(&stmt).1);
    let writer = crate::writer::Writer::with(app, by.clone(), &table, stored, rules, how, ask)?;
    let raw = rows_raw(lake, writer.rules(), &sql, None, files, &by.scope).await?;
    writer.insert(raw, format!("sql:{job}")).await
}

/// COPY INTO's next files, each small and all of them read alike, as one INSERT of `query`, which reads them all (ADR-159): one plan with
/// a part for each (`file_parts`), one stream of rows written, and one commit with each file's mark and record in it (`Files::loads`).
/// `files`: each one's URL, and its load's job. `table` is as the statement names it, `name` as this lake does. How many rows came of
/// each file. An error is all of theirs, and nothing is recorded: a value refused, a file loaded meanwhile, a plan without a part a file. Its
/// caller loads them one by one then, which says which of them it was. (Boxed where it is made: it is every COPY INTO's otherwise.)
pub(crate) fn load_together<'a>(app: &'a crate::app::App, table: &'a str, name: &'a str, names: Vec<String>, query: String, files: &'a [(String, String)], by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Vec<u64>>> {
    Box::pin(async move {
        let lake = &app.lake;
        let whole = whole_rows(lake, table, &names, &query, &by.scope).await?;
        let stmt = Stmt::InsertInto(table.to_string(), names, query);
        identity(lake, &stmt).await?;
        let stored = lake.cat.meta(&table_key(name)).await?.ok_or_else(|| no_table(table))?;
        ensure!(crate::copy::plain(&stored, name), "{table} was altered meanwhile");
        let rules = stored.rules()?;
        crate::writer::Writer::with(app, by.clone(), name, stored, rules, crate::rules::How::Insert, crate::writer::Ask::Sql(crate::rights::asks(&stmt).1))?; // (the statement's rights, asked as its writer opens)
        let ctx = crate::pg_catalog::session_for_write(lake, &whole, None, &by.scope).await?;
        let ctx = if crate::ext::owner() { crate::engine::with_files(ctx) } else { ctx };
        crate::file_parts::apart(&ctx, crate::file_parts::Apart(files.len()));
        let to = app.to();
        let (stamp, stamped) = (Stamp::of(lake, name, Some(&to)), lake.bucket_ms());
        let job = files.first().context("no files")?.1.as_str();
        let mut f = crate::query::frugally(&lake.node, &ctx, |ctx| {
            let (stamp, whole) = (&stamp, &whole);
            async move { Load::of_files(lake, &ctx, name, whole, files).await?.filed(job, stamped, Some(stamp)).await }
        }).await?;
        f.by = Some(by.author());
        let recorded = app.record_files(f).await?;
        let each: Vec<u64> = recorded["each"].as_array().context("one of them is loaded already")?.iter().filter_map(Value::as_u64).collect();
        for w in crate::column_lineage::writes_of(&stmt).into_iter().filter_map(|w| crate::txn::fed_at_commit(w, &by.scope)) {
            Box::pin(crate::column_lineage::note(app, w, &by.scope)).await;
        }
        Ok(each)
    })
}

/// A change its table's leader carries out (`change::run`), under the lock of the lake the table is in: `sql` is `stmt` as SQL
/// again (`changes`, `Stmt::change_sql`). Here when this node leads that lake; else sent, with the rows it reads that the leader
/// can't. (Boxed where it is made: one copy of its body and its drop glue in the program, step 16.)
fn by_leader<'a>(app: &'a crate::app::App, stmt: Stmt, sql: String, job: String, files: bool, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Value>> { Box::pin(by_leader_body(app, stmt, sql, job, files, by)) }

/// `by_leader`'s body, as its box polls it. Where a transaction holds the lock of a row it changes, it runs as a transaction of its own,
/// which waits for that row and works it out again as it is then (ADR-173); one of more rows than are locked waits for none.
async fn by_leader_body(app: &crate::app::App, stmt: Stmt, sql: String, job: String, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    use crate::change::WAITS;
    let waits = !crate::txn::open() && crate::txn::leader_needed(app).is_ok();
    match WAITS.scope(waits, at_its_leader(app, stmt, &sql, &job, files, by)).await {
        Err(e) if waits && crate::codes::of(&e) == "55P03" => {
            let again = async || {
                let mut stmt = parse(&sql).context("not a write")?;
                if let Some(told) = target_told(&app.lake, &mut stmt, &by.scope) {
                    told.await?;
                }
                anyhow::Ok(stmt)
            };
            match Box::pin(crate::txn::narrow(crate::txn::placed(app, &again().await?, Some(job.clone()), files, by))).await {
                // (or one that a transaction can't hold: its rows pass what one keeps in memory. Nothing of it was written)
                Err(e) if e.is::<crate::locks::Wide>() || matches!(crate::codes::of(&e), "0A000" | "53200") => at_its_leader(app, again().await?, &sql, &job, files, by).await,
                out => out,
            }
        }
        out => out,
    }
}

/// The change as its leader carries it out: here, or sent to it.
async fn at_its_leader(app: &crate::app::App, stmt: Stmt, sql: &str, job: &str, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let lake = &app.lake;
    let (other, local) = crate::ddl::resolve(lake, &stmt.table()).await?;
    if let (None, Some(seq)) = (&other, &app.seq) {
        let (beside, author) = (crate::change::beside(lake, &stmt, &by.scope).await, by.author());
        // (a MERGE's own parse, an upsert's among them, handed on: its SQL is its print, which the change would parse back to
        // it, printing it twice more. An UPDATE's or DELETE's SQL is written anew, `change_sql`: parsed there, as before)
        let parsed = std::sync::Mutex::new(matches!(stmt, Stmt::Merge(_)).then_some(stmt));
        let work = || {
            let parsed = parsed.lock().unwrap_or_else(|e| e.into_inner()).take(); // (run again, it is parsed)
            crate::change::FILES.scope(files, crate::change::run(lake, seq, sql, parsed, job, &by.scope, Some(&author)))
        };
        return crate::together::in_turn(lake, &app.lock, beside, work).await;
    }
    if let Some(o) = &other {
        unfiltered_there(&stmt, &crate::auth::catalog_name(&stmt.table()), true, true, &by.scope)?; // (its leader reads the rows it changes as the node does)
        crate::users::across_write(&app.lake, o, &attached_as(&stmt), &local, &stmt, &by.scope).await?; // (that lake's own sign-in)
    }
    let target = other.clone().unwrap_or_else(|| lake.arc());
    let (sql, sent) = crate::change::for_leader(lake, &target, &stmt.table(), &local, sql, files, &by.scope).await?;
    let Some(o) = other else {
        crate::users::node_key_in_hand(lake).await; // (the nodes' key, before a user's change goes to the leader)
        let req = Box::pin(change_for(lake, sql, job, sent, Some(by.author()), by.scope.fence())).await?;
        let mut out = post_as(&lake.node, &app.members.leader().addr, &req, by.as_user()).await?;
        crate::seq::told(&mut out, None);
        return Ok(out);
    };
    // (another database's locks are its own nodes' to wait for)
    let req = Box::pin(crate::change::WAITS.scope(false, change_for(&o, sql, job, sent, Some(by.author()), by.scope.fence()))).await?; // (its author named once that database is at AUTHORS)
    let mut out = deliver(&o.url, Some(req), job, false, &lake.node).await.map_err(|e| crate::codes::there(e, &attached_as(&stmt)))?;
    crate::seq::told(&mut out, Some(&attached_as(&stmt)));
    seen_there(&o, Some(producer_key(&format!("sql:{job}")))).await;
    Ok(out)
}

// ---------------------------------------------------------------- a joined page's INSERT, staged

/// Parquet files of about this many bytes are cut from a staged INSERT's rows: under the 64 MB a node takes a create of
/// (`served::STAGE_MAX`), with the footer and the last row group's tail to spare.
const STAGE_BYTES: usize = 48 << 20;
/// How many times a staged file is sent while its node answers that it is busy (`served::busy`), a second apart.
const STAGE_TRIES: usize = 5;

/// Whether `sql` is an INSERT a joined page stages (`stage_insert`): one predicate for the page's routing (`page::own_insert`) and
/// `run_listed`. An upsert (ON CONFLICT, OR IGNORE, OR REPLACE) parses to a MERGE, which is never staged: the node runs it.
pub fn stages(sql: &str) -> bool {
    parse(sql).as_ref().is_some_and(|s| staging(s).is_some())
}

/// The INSERT a joined page stages (`run_listed`): a plain INSERT whose query isn't VALUES (the node's log takes those), with the
/// columns it names (none: the table's first ones, as many as the query's width).
fn staging(stmt: &Stmt) -> Option<(&str, &[String], &str)> {
    match stmt {
        Stmt::Insert(t, q) if !crate::rules::rows::plain_values(q) => Some((t.as_str(), &[] as &[String], q.as_str())),
        Stmt::InsertInto(t, names, q) if !crate::rules::rows::plain_values(q) => Some((t.as_str(), names.as_slice(), q.as_str())),
        _ => None,
    }
}

/// The folder name of a staged INSERT's job (`auth::staged_job`): the job itself when the folder takes it, else the SHA-256 of it
/// in hex (the same for the same job, and a folder name the node takes).
fn stage_job(job: &str) -> String {
    if crate::auth::staged_job(job) {
        return job.to_string();
    }
    crate::text::hex(&crate::crypto::sha256(job.as_bytes()))
}

/// A joined page's query INSERT, staged: its query's rows are written as Parquet files in the page's own `stage/<slug>/<job>/`,
/// named `c0…cn` by position and with no default, rule or cast (the node runs those, as it runs any INSERT's), and then its node
/// writes them into the table: `POST /insert/{table}?job=…&staged=1` with the columns (`writer::insert_staged`). The answer is the
/// node's. A refusal keeps its SQLSTATE: the node's own for the rows, and 28000 or 42501 for the sign-in and the staged files.
async fn stage_insert(app: &crate::app::App, table: &str, names: &[String], query: &str, job: &str, files: bool, scope: &crate::rights::Scope) -> Result<Value> {
    let lake = &app.lake;
    let Some((joined, slug)) = app.members.joined().and_then(|j| Some((j, j.slug()?))) else {
        return Err(crate::codes::coded("42501", "a joined page stages its rows under its user's folder, and its node gave it none"));
    };
    let stage = stage_job(job);
    let ctx = session_for(lake, query, "", None, scope).await?;
    let ctx = if files { crate::engine::with_files(ctx) } else { ctx };
    let order = crate::rules::rows::row_columns(lake.table_meta(table).await?.sql_order(), names);
    let dir = format!("stage/{slug}/{stage}/");
    let next = std::sync::atomic::AtomicU64::new(0);
    // (out of memory, once more frugally, as a node's INSERT … SELECT runs (`write_files`); but only while nothing is staged: a
    // staged file holds some of the first try's rows, and is never overwritten)
    let names = crate::query::frugally(&app.lake.node, &ctx, |ctx| {
        let (order, dir, next) = (&order, &dir, &next);
        // (its plan rests on no counts: it isn't run again for them either)
        crate::frugal::trying(false, async move {
            if next.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                return Err(crate::codes::coded("53200", "out of memory: this INSERT's query outgrew the page's memory after it had staged some of its rows, so it isn't run again, and nothing was written (memory_max_gb)"));
            }
            in_order(&ctx);
            let df = crate::engine::sql_from(&ctx, &crate::sys::planned(query)?, None, &[]).await?; // (its source query: its columns noted)
            let width = df.schema().fields().len();
            // (the columns its rows fill, as `whole_rows_of` works them out: the node reads the staged files by these names, so a
            // width that differs is refused here, in the words a node's own INSERT says it with)
            let names: Vec<String> = if names.is_empty() { crate::rules::fit::implicit(order, Some(width)).to_vec() } else { names.to_vec() };
            if names.len() != width {
                return Err(crate::rules::rows::width_refused(table, names.len(), width));
            }
            let fields: Vec<datafusion::arrow::datatypes::Field> = df.schema().fields().iter().enumerate().map(|(i, f)| datafusion::arrow::datatypes::Field::new(format!("c{i}"), f.data_type().clone(), true)).collect();
            let schema: SchemaRef = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
            let partitions = df.execute_stream_partitioned().await?;
            futures::future::try_join_all(partitions.into_iter().map(|rows| stage_stream(lake, dir, schema.clone(), rows, next))).await?;
            if next.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                // (no rows: one file of none, so the node answers it as any INSERT of none)
                let stored = crate::answer::storable(&RecordBatch::new_empty(schema))?.schema();
                stage_put(lake, dir, crate::file_formats::parquet::PARQUET.writer(stored, &[], &Default::default())?, next).await?;
            }
            Ok(names)
        })
    }).await?;
    let files = next.load(std::sync::atomic::Ordering::Relaxed); // (the node takes the INSERT only when it finds exactly these)
    // (the order an INSERT without a column list put its values by, kept under the table's name as its lake has it, which
    // may not be the name as written: `public.t`, 11-07 audit L3)
    let placed = match crate::ddl::resolve(lake, table).await {
        Ok((None, name)) => crate::log::placed_for(&name),
        _ => None,
    };
    let call = crate::calls::Call::json(format!("/insert/{}?job={stage}&staged=1", percent_encoding::utf8_percent_encode(table, percent_encoding::NON_ALPHANUMERIC)), &j!({"columns": names, "files": files, "placed": placed}))?;
    // (the page's own dial, with its own sign-in: a node's carries the nodes' key)
    let reply = crate::calls::joined(joined.node(), joined.auth()).call(&app.lake.node, joined.node(), call).await?;
    if reply.ok() {
        return reply.json().await;
    }
    let (status, sqlstate) = (reply.status, reply.sqlstate.clone());
    let said = reply.text().await.unwrap_or_default();
    let code = match status {
        401 => "28000",
        403 => "42501",
        _ => sqlstate.as_deref().and_then(crate::codes::received).unwrap_or("XX000"),
    };
    Err(crate::codes::coded(code, said))
}

/// One partition's rows, written as the staged files of `dir`: each file is cut once it holds `STAGE_BYTES` and put as the next.
async fn stage_stream(lake: &Lake, dir: &str, schema: SchemaRef, mut rows: datafusion::execution::SendableRecordBatchStream, next: &std::sync::atomic::AtomicU64) -> Result<()> {
    use futures::StreamExt;
    let mut open: Option<Box<dyn TableWriter>> = None;
    while let Some(batch) = rows.next().await.transpose()? {
        if batch.num_rows() == 0 {
            continue;
        }
        // (as Parquet holds it: an INTERVAL as its text, which the node's INSERT casts back exactly, as a tier file's is)
        let batch = crate::answer::storable(&RecordBatch::try_new(schema.clone(), batch.columns().to_vec())?)?;
        if open.is_none() {
            open = Some(crate::file_formats::parquet::PARQUET.writer(batch.schema(), &[], &Default::default())?); // (the properties `write_files`' files have: no system columns, no statistics kept)
        }
        let w = open.as_mut().expect("a file is open");
        w.write(&batch)?;
        if w.bytes() >= STAGE_BYTES {
            stage_put(lake, dir, open.take().expect("a file is open"), next).await?;
        }
    }
    if let Some(w) = open.take() {
        stage_put(lake, dir, w, next).await?;
    }
    Ok(())
}

/// The most files one staged INSERT takes (`stage_put`), and the most its node believes a page staged (`writer::insert_staged`).
pub(crate) const STAGED_FILES_MOST: u64 = 1_000_000;

/// One staged file, finished, put as the next `<n>.parquet` of `dir`: a create, so a file that is there is an earlier try's and is
/// refused, not overwritten.
async fn stage_put(lake: &Lake, dir: &str, w: Box<dyn TableWriter>, next: &std::sync::atomic::AtomicU64) -> Result<()> {
    let bytes = w.finish()?.bytes;
    let n = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if n >= STAGED_FILES_MOST {
        return Err(crate::codes::coded("54000", "a staged INSERT takes a million files at most")); // (Postgres's program limit exceeded)
    }
    if bytes.len() > 64 << 20 {
        return Err(crate::codes::coded("54000", "a staged file is past 64 MB: the INSERT's rows come in smaller files")); // (program_limit_exceeded)
    }
    let (at, bytes) = (object_store::path::Path::from(format!("{dir}{n}.parquet")), Bytes::from(bytes));
    let create = || object_store::PutOptions { mode: object_store::PutMode::Create, ..Default::default() };
    for _ in 1..STAGE_TRIES {
        match lake.store.put_opts(&at, bytes.clone().into(), create()).await {
            Err(object_store::Error::Generic { source, .. }) if source.downcast_ref::<crate::calls::Busy>().is_some() => {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await; // (the node's busy answer asks for a second: `served::busy`)
            }
            done => return done.map(|_| ()).map_err(|e| staged_refusal(e.into())),
        }
    }
    lake.store.put_opts(&at, bytes.into(), create()).await.map(|_| ()).map_err(|e| staged_refusal(e.into()))
}

/// A refusal of the node's store, in the words it gave with the SQLSTATE the page answers with: a sign-in the node doesn't accept is
/// 28000, one that may not write is 42501 (the page asks `/whoami` again then), and a file already there is an earlier try's.
fn staged_refusal(e: anyhow::Error) -> anyhow::Error {
    let mapped = match e.downcast_ref::<object_store::Error>() {
        Some(object_store::Error::Unauthenticated { source, .. }) => Some(crate::codes::coded("28000", source.to_string())),
        Some(object_store::Error::PermissionDenied { source, .. }) => Some(crate::codes::coded("42501", source.to_string())),
        Some(object_store::Error::AlreadyExists { .. }) => Some(crate::codes::coded("55006", "a staged file of this job is still there from an earlier try: its INSERT wasn't taken, and the node's sweep removes it within an hour")),
        _ => None,
    };
    mapped.unwrap_or(e)
}

/// The members a `COPY … TO` of `query` is written over: none but this one where the query reads what only this node has,
/// as any query's and INSERT's (`App::here_only_for`): a member has none of the session's temporary tables, so its share of the
/// folder was written from the lake's table where a temporary one has its name.
async fn copied_over(app: &crate::app::App, query: &str, scope: &crate::rights::Scope) -> Result<crate::spmd::Over> {
    match app.here_only_for(query, scope).await {
        true => Ok(crate::spmd::Over::here()),
        false => crate::spmd::Over::of(&*app.members, &app.lake, query, None).await,
    }
}

/// The name a write's table is attached under (`crm` of `crm.customers`, `crm.s.t`).
fn attached_as(stmt: &Stmt) -> String { stmt.table().split('.').next().unwrap_or_default().to_string() }

/// An INSERT's files written by every node at once (`spmd::insert`), when its query's rows split
/// over them as they are; None: from here (`here`: a query that reads this machine's files, or a
/// table not made yet). A spread that fails leaves what it wrote to the orphan sweep (no entry
/// names those files), and this node writes it all. Its self-references are checked over all the
/// nodes' rows (`settled`), once they are all written: an error from that is the INSERT's own, not
/// a reason to write it from here.
async fn everywhere(app: &crate::app::App, table: &str, query: &str, job: &str, stamp: &Stamp<'_>, here: bool, scope: &crate::rights::Scope) -> Result<Option<Option<Files>>> {
    let query = crate::sys::planned(query)?;
    if here || app.here_only_for(&query, scope).await {
        return Ok(crate::spmd::refused("it reads what only this node has"));
    }
    if crate::pg_catalog::of_write(&query) {
        return Ok(crate::spmd::refused("it reads Postgres's catalog, which a part of it on another node has no tables or functions of"));
    }
    if recorded(&app.lake, job).await? {
        return Ok(Some(None));
    }
    let began = app.lake.bucket_ms();
    let over = crate::spmd::Over::of(&*app.members, &app.lake, &query, None).await?;
    match crate::spmd::insert(&app.lake, &over, app.members.me(), &query, table, Some(stamp), None, scope).await {
        Ok(Some(mut written)) => {
            settled(&app.lake, table, &mut written).await?;
            Ok(Some(Some(Files::of(table, job, began, written))))
        }
        Ok(None) => Ok(None),
        Err(e) => {
            eprintln!("INSERT into {table} across the nodes failed, writing it from here: {e:#}");
            Ok(None)
        }
    }
}

/// The identity check every SQL write meets once, however it came (`on_node_listed`, which a guest's inbox writes meet too, and the leader's
/// `change::run`): an ALWAYS identity column is given no value by an INSERT (428C9), and set by no UPDATE or MERGE, unless
/// the value is DEFAULT. What each form gives is what Postgres takes (`change::Merge::written` for a MERGE and the INSERT …
/// ON CONFLICT and OR … forms, `rules::rows::defaulted` for the DEFAULTs in VALUES). A name no lake here holds is Ok: its own path answers.
pub(crate) async fn identity(lake: &Lake, stmt: &Stmt) -> Result<()> {
    use crate::rules::keys::{given, set};
    if !matches!(stmt, Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Merge(_)) {
        return Ok(());
    }
    let table = stmt.table();
    // (a name not in a lake here, say an outside catalog's table: its own path takes it)
    let Ok((other, name)) = crate::ddl::resolve(lake, &table).await else { return Ok(()) };
    let Some(meta) = entry_as_read(lake, other.as_deref(), &name).await? else { return Ok(()) }; // (as parsed once a version: `rules` is the memo)
    if !meta.list().columns.iter().any(|c| c.identity.as_ref().is_some_and(|i| i.always)) {
        return Ok(());
    }
    let t = meta.rules()?;
    match stmt {
        // (a positional `INSERT INTO t query` and `INSERT INTO t (names) query`, as the core reads each: a value that says DEFAULT
        // is not given, and the first columns the rows have are the ones a positional row gives)
        Stmt::Insert(_, query) => crate::rules::keys::inserted(&t, &table, &[], query),
        Stmt::InsertInto(_, names, query) => crate::rules::keys::inserted(&t, &table, names, query),
        Stmt::Update(_, assigned, _) => set(&t, &assigned.iter().filter(|(_, e)| !crate::rules::rows::is_word(e)).map(|(c, _)| c.clone()).collect::<Vec<_>>()),
        Stmt::Merge(m) => {
            let written = m.written(&t);
            for (columns, said) in written.given {
                given(&t, &table, &columns, said)?;
            }
            set(&t, &written.set)
        }
        _ => Ok(()),
    }
}

/// The statement as the leader's to carry out (`change.rs`), if it is one: an UPDATE or DELETE of
/// an append table, or a MERGE. None for a MERGE that is an upsert by its keys of a table this database holds, which the node
/// works out from the keys' rows (`txn::autocommit`, as `point_upsert` says).
pub(crate) async fn changes(lake: &Lake, stmt: &Stmt, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let (Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) | Stmt::Insert(..)) = stmt else { return Ok(None) };
    let (other, table) = match crate::ddl::resolve(lake, &stmt.table()).await {
        Err(_) if matches!(stmt, Stmt::Insert(..)) => return Ok(None), // (an INSERT's own path names what it can't find, or finds an attached lake's)
        r => r?,
    };
    changes_in(other.as_deref().unwrap_or(lake), other.is_none(), &table, stmt, scope).await
}

/// `changes`, of `table` as `lake` names it (`here`: this database's, not an attached one's). The statement keeps the
/// name its own session gave it, which `lake` may not know: `dev.public.t`, after `USE dev`, is `public.t` to dev.
async fn changes_in(lake: &Lake, here: bool, table: &str, stmt: &Stmt, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let (Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) | Stmt::Insert(..)) = stmt else { return Ok(None) };
    let meta = lake.cat.meta(&table_key(table)).await?;
    // (a write to a table a GROUP BY view joins is carried out as a change, under the lake's lock, so the view works out the
    // groups it touches again in its commit: a keyed table's UPDATE, DELETE and one-key MERGE too, M18b)
    // (one to a keyed table that views kept from each change follow (`TableMeta::taken_back`) too: its rows go through that lock
    // either way, where the rows they replace are handed to the views (`log::routed`). Worked out under its key locks first, it
    // was waited for as an append on its way (`locks::close`) by the very change that held the lock: 5 s, and a 40001)
    let joined = meta.as_ref().is_some_and(|m| m.looked_up || m.taken_back);
    if let (Stmt::Merge(m), true, Some(stored), false) = (stmt, here, &meta, joined) {
        // (one that brings the rows of its keys goes by their locks as an UPDATE does: that of a table with a UNIQUE too, unless it sets it)
        if m.point_upsert(table, stored, scope).is_some() || !crate::txn::gives_unique(&stored.logical_ref(), stmt) && m.brings(table, stored, scope).is_some() {
            return Ok(None);
        }
    }
    // (a table with an enforced UNIQUE: what may give it a value is checked on the leader, `constraints.rs`; an UPDATE that sets
    // other columns and a DELETE leave nothing to look for: ADR-187)
    let checked = meta.as_ref().is_some_and(|m| crate::txn::gives_unique(&m.logical_ref(), stmt));
    let append = meta.as_ref().is_some_and(|m| m.key.is_empty());
    Ok(match stmt {
        // (a plain INSERT into a keyed table is no change here: `on_node_listed` sends it to `txn::autocommit`, under its locks)
        Stmt::Insert(..) if !checked && !joined => None,
        Stmt::Insert(..) => stmt.change_sql(),
        _ if append || checked || joined || matches!(stmt, Stmt::Merge(_)) => stmt.change_sql(),
        _ => None,
    })
}

// ---------------------------------------------------------------- what the leader records

/// An UPDATE, DELETE or MERGE a leader carries out for another node (`change::run_sent`), as it is sent (`/cluster/change`, the
/// inbox's "change"): `[sql, job, sent]`, or with what its node says of it fourth, which serde reads into `asked` or leaves
/// None. A leader from before W1 reads three and refuses a fourth.
#[derive(Serialize, Deserialize, Clone)]
pub struct ChangeBody {
    pub sql: String,
    pub job: String,
    /// The rows it reads that the leader can't.
    pub sent: crate::change::Sent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked: Option<crate::change::Asked>,
}

/// A DDL's body as a leader reads it where it says more than the DDL (`/cluster/ddl/once`, the inbox's "ddl-once"):
/// `[job, ddl]`, then who asked for it (`auth::Principal::for_user`), which serde reads or leaves None. A leader from before
/// reads two and refuses a third.
#[derive(Deserialize)]
pub struct DdlBody {
    pub job: Option<String>,
    pub ddl: crate::ddl::Ddl,
    #[serde(default)]
    pub by: Option<String>,
}

impl ChangeBody {
    /// As it is sent: an array.
    fn body(&self) -> serde_json::Result<Vec<u8>> {
        match &self.asked {
            None => serde_json::to_vec(&(&self.sql, &self.job, &self.sent)),
            Some(asked) => serde_json::to_vec(&(&self.sql, &self.job, &self.sent, asked)),
        }
    }
}

/// What a writer asks the leader to record: new files, a log flush, or a table.
pub enum Request {
    Files(Files),
    Flush(Bytes), // the body of POST /cluster/commit
    Table(String, String),
    Ddl(crate::ddl::Ddl, Option<String>, Option<String>), // (the job it was sent with, if any: `once_mark`; and who asked for it, where a node tells its leader: `ddl_for`)
    Change(ChangeBody), // an UPDATE, DELETE or MERGE the leader carries out (`change.rs`)
    Iceberg(Vec<crate::adopt::Commit>), // another engine's commit (ADR-028), or its transaction over several tables
    Pointer(Vec<crate::adopt::Pointer>), // own tables' metadata pointers moved (I9d; several: a REST transaction's): checked and committed by the leader
    Whole(String), // a table's whole version asked for by a door that hands its files to other engines: its changed rows purged first (`tier::whole`)
    Txn(crate::txn::Commit),              // a transaction's writes, one commit (ADR-036 §5)
}

impl Request {
    /// Where it goes over HTTP, and its body; its name and body in the bucket inbox.
    pub fn http(&self) -> Result<(String, Vec<u8>)> {
        Ok(match self {
            // (made of several COPY INTO files: a route of its own, which a leader from before doesn't have. It would record their rows
            // and leave each file's mark and record out, and the next COPY INTO would load them again)
            Request::Files(f) => (if f.loads.is_empty() { "/cluster/files" } else { "/cluster/files/together" }.into(), serde_json::to_vec(f)?),
            Request::Flush(b) => ("/cluster/commit".into(), b.to_vec()),
            Request::Table(name, spec) => (format!("/tables/{name}"), spec.clone().into_bytes()),
            Request::Ddl(d, None, None) => ("/cluster/ddl".into(), serde_json::to_vec(d)?),
            Request::Ddl(d, Some(job), None) => ("/cluster/ddl/once".into(), serde_json::to_vec(&(job, d))?),
            Request::Ddl(d, job, by) => ("/cluster/ddl/once".into(), serde_json::to_vec(&(job, d, by))?),
            Request::Change(c) => ("/cluster/change".into(), c.body()?),
            Request::Iceberg(c) => ("/cluster/iceberg".into(), serde_json::to_vec(c)?),
            Request::Pointer(p) => ("/cluster/pointer".into(), serde_json::to_vec(p)?),
            Request::Whole(t) => ("/cluster/whole".into(), serde_json::to_vec(t)?),
            Request::Txn(c) => {
                let sent = serde_json::to_value(c)?;
                (if crate::txn::Commit::kept(&sent) { "/cluster/txn/kept" } else { "/cluster/txn" }.into(), serde_json::to_vec(&sent)?)
            }
        })
    }

    pub fn inbox(&self) -> Result<(String, Vec<u8>)> {
        Ok(match self {
            Request::Table(name, spec) => ("table".into(), serde_json::to_vec(&(name, spec))?),
            Request::Files(f) if !f.loads.is_empty() => bail!("COPY INTO needs the lake's leader"), // (`not_by_inbox`)
            Request::Files(_) => ("files".into(), self.http()?.1),
            Request::Flush(_) => ("flush".into(), self.http()?.1),
            Request::Ddl(_, None, None) => ("ddl".into(), self.http()?.1),
            Request::Ddl(..) => ("ddl-once".into(), self.http()?.1),
            Request::Change(..) => ("change".into(), self.http()?.1),
            Request::Iceberg(_) => ("iceberg".into(), self.http()?.1),
            Request::Pointer(_) => ("pointer".into(), self.http()?.1),
            Request::Whole(_) => ("whole".into(), self.http()?.1),
            Request::Txn(_) => {
                let (route, body) = self.http()?;
                (if route.ends_with("/kept") { "txn-kept" } else { "txn" }.into(), body)
            }
        })
    }

    pub fn from_inbox(kind: &str, body: Bytes) -> Result<Request> {
        Ok(match kind {
            "files" => Request::Files(serde_json::from_slice(&body)?),
            "flush" => Request::Flush(body),
            "iceberg" => Request::Iceberg(serde_json::from_slice(&body)?),
            "pointer" => Request::Pointer(serde_json::from_slice(&body)?),
            "whole" => Request::Whole(serde_json::from_slice(&body)?),
            "ddl" => Request::Ddl(serde_json::from_slice(&body)?, None, None),
            "ddl-once" => {
                let b: DdlBody = serde_json::from_slice(&body)?;
                Request::Ddl(b.ddl, b.job, b.by)
            }
            "txn" | "txn-kept" => Request::Txn(crate::txn::Commit::sent(&body)?),
            "change" => Request::Change(serde_json::from_slice(&body)?),
            "table" => {
                let (name, spec): (String, String) = serde_json::from_slice(&body)?;
                Request::Table(name, spec)
            }
            k => bail!("unknown inbox request {k}"),
        })
    }
}

impl Request {
    /// The producer its leader records it under, by which an answer lost is told (`log::ask_leader`): sent again under a job
    /// its client named it lands once. Another engine's commit, a table made, or a DDL whose resend its leader wouldn't know
    /// (`once_mark`) is one of its own.
    pub(crate) fn producer(&self) -> String {
        let job = match self {
            Request::Files(f) => Some(f.job.clone()),
            Request::Change(c) => Some(c.job.clone()),
            Request::Ddl(d, job, _) => job.clone().filter(|_| once_mark(job.as_deref(), d).is_some()),
            Request::Txn(c) => return c.producer(),
            Request::Flush(b) => return decode_flush(b.clone()).ok().and_then(|f| f.producer()).unwrap_or_default(),
            Request::Table(..) | Request::Iceberg(_) | Request::Pointer(_) | Request::Whole(_) => None,
        };
        job.map_or_else(|| "txn:".into(), |job| format!("sql:{job}"))
    }

    /// The request an older leader takes, when this one can't be carried out whole there: a DDL sent with its job, or who asked
    /// for it, goes without them (the older leader knows neither, so it runs the DDL as it always did, with no mark). None: nothing older.
    pub(crate) fn older(&self) -> Option<Request> {
        match self {
            Request::Ddl(d, job, by) if job.is_some() || by.is_some() => Some(Request::Ddl(d.clone(), None, None)),
            _ => None,
        }
    }
}

/// Whose rights the leader carries out what a node sent it with: the node's own, for user `name` where it says whose statement it is
/// (the node they asked has checked theirs).
pub(crate) fn asker(name: Option<String>) -> crate::auth::Principal {
    let node = crate::auth::Principal::node();
    match name {
        Some(name) => node.for_user(name),
        None => node,
    }
}

/// Leader: record one request (from the inbox, or a `pondra sql` leading for a moment). What it plans is the node's own
/// (`asker`): a guest's request through the inbox, which its own node planned for its asker, or the program's.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub fn handle<'a>(lake: &'a Lake, seq: &'a Sequencer, lock: &'a crate::lake_lock::LakeLock, req: Request) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(handle_body(lake, seq, lock, req))
}

/// `handle`'s body, as its box polls it.
async fn handle_body(lake: &Lake, seq: &Sequencer, lock: &crate::lake_lock::LakeLock, req: Request) -> Result<Value> {
    let by = &asker(None);
    if crate::backup::frozen(lake) && !crate::backup::allowed(&req) {
        return Err(crate::backup::refused(Some(&lake.url))); // (a backup takes its runs and its clones' pins: ADR-070)
    }
    match req {
        Request::Files(f) => {
            let _guard = lock.lock().await;
            record(lake, f, seq).await
        }
        Request::Flush(body) => Ok(serde_json::to_value(seq.submit(decode_flush(body)?).await?)?),
        Request::Table(name, spec) => {
            let _guard = lock.lock().await;
            create_table(lake, &name, &spec).await
        }
        Request::Ddl(d, job, asked) => {
            // (whose statement it is, where it says so: whoever writes the bucket's inbox owns the lake, invariant 18)
            let by = &asker(asked);
            ddl_here(lake, seq, lock, d, by, job.as_deref()).await
        }
        Request::Change(c) => {
            let _guard = lock.lock().await;
            crate::change::run_sent(lake, seq, &c, &by.scope).await
        }
        Request::Txn(c) => crate::txn::commit_here(lake, seq, lock, c).await, // (it takes the lock)
        Request::Iceberg(c) => {
            let _guard = lock.lock().await;
            crate::adopt::record(lake, seq, c, &[String::new()], "", 60_000).await // (a leader answering through the bucket: --retain-secs' default)
        }
        Request::Pointer(p) => {
            let _guard = lock.lock().await;
            record_pointer(lake, seq, p).await
        }
        Request::Whole(table) => {
            let _guard = lock.lock().await;
            Ok(serde_json::to_value(crate::tier::whole(lake, &table, &[String::new()], "", 60_000).await?)?) // (as `Iceberg`: --retain-secs' default; the entry, or null for no table)
        }
    }
}

// ---------------------------------------------------------------- from any machine

/// `pondra lead`: lead the lake at `dir` once, making it if it's new, for what waits in its inbox
/// (or nothing, when someone leads it already: they answer the bell). No reader of the lake is
/// opened and no statement run, so a node's CREATE DATABASE, a branch's first commit and a write
/// to a lake nobody leads pay for one lead, not two and four catalogs opened.
pub async fn lead_only(dir: &str, node: &Arc<NodeState>) -> Result<()> {
    deliver(dir, None, "", true, node).await.map(drop)
}

/// A write of a guest whose lake's leader is alive but doesn't answer from this machine (`Cluster::guest`, `by_inbox`): the
/// guest reads as a reader does, and each request of the statement goes to the leader as a one-off writer sends it
/// (`through_bucket_one`): over HTTP if this machine reaches the leader after all, else through the bucket's inbox, where the
/// leader records it, or this process leads for a moment. The statement has had the steps `run_listed` takes before this
/// (the door, the identity check, `not_by_inbox`'s refusals, a view of a folder's write, an INSERT's whole rows, and the
/// DDL: `ddl_listed`). Each statement of a text has its own part of `job` (`script.rs`), so a run again with the same job
/// records each one once.
/// `author`: who made the rows it writes (W1), which each request names (`prepare`).
async fn by_inbox(app: &crate::app::App, stmt: Stmt, job: &str, files: bool, scope: &crate::rights::Scope, author: Option<crate::log::By>) -> Result<Value> {
    let lake = &app.lake;
    if let Stmt::Create(c) = &stmt {
        if matches!(there(lake, c, job).await?, Some(true)) {
            return Ok(j!({"table": object(&c.name), "exists": true})); // (CREATE TABLE IF NOT EXISTS of one that's there)
        }
    }
    match stmt {
        // CREATE TABLE … AS SELECT, and OR REPLACE: the steps `create_as` takes, each one sent through the bucket.
        Stmt::Create(c) if c.query.is_some() || c.or_replace => {
            let (owned, job_run, scope_run, author_run) = (lake.clone(), job.to_string(), scope.clone(), author.clone());
            let run = move |s: Stmt| -> futures::future::BoxFuture<'static, Result<Value>> {
                let (owned, job, scope, author) = (owned.clone(), job_run.clone(), scope_run.clone(), author_run.clone());
                Box::pin(async move { through_bucket_one(&owned, s, &job, files, &scope, author.as_ref()).await })
            };
            create_as(run, lake, &c, job, files, &mut |_: &str| {}, scope, None).await
        }
        Stmt::Create(c) => {
            let (if_not_exists, name) = (c.if_not_exists, object(&c.name));
            raced(if_not_exists, &name, through_bucket_one(lake, Stmt::Create(c), job, files, scope, None).await) // (a plain CREATE TABLE: its definition carries the job)
        }
        stmt => through_bucket_one(lake, stmt, job, files, scope, author.as_ref()).await,
    }
}

/// What a guest's write through the inbox can't carry, refused by name before anything is read or written: a RETURNING
/// and a COPY INTO (a transaction: `txn::begin`).
fn not_by_inbox(stmt: &Stmt) -> Result<()> {
    if crate::returning::asked() {
        return Err(crate::codes::coded("0A000", "RETURNING needs the lake's leader, which is alive but doesn't answer from here: send the write without RETURNING, and read its rows with a SELECT"));
    }
    if matches!(stmt, Stmt::CopyInto(..)) {
        return Err(crate::codes::coded("0A000", "COPY INTO needs the lake's leader, which is alive but doesn't answer from here: load the files with INSERT INTO … SELECT … FROM '…' instead"));
    }
    let rewrites = match stmt {
        Stmt::AddKey(_, key, ..) if key.is_empty() => Some("DROP CONSTRAINT of a PRIMARY KEY"),
        Stmt::AddKey(..) => Some("ADD PRIMARY KEY"),
        Stmt::AddFilled(..) => Some("ADD COLUMN with NOT NULL, a DEFAULT or an identity"),
        Stmt::Retype(..) => Some("ALTER COLUMN … TYPE, whose rows are written again,"),
        _ => None,
    };
    if let Some(what) = rewrites {
        return Err(crate::codes::coded("0A000", format!("ALTER TABLE … {what} needs the lake's leader, which is alive but doesn't answer from here: its rows are written again through it")));
    }
    Ok(())
}

/// A text's DDL, one statement at a time, at both doors of a write (`run_listed`, and a guest's `by_inbox`). Each passes the
/// branch door (who may make or drop a branch, and its owner; another database's sign-in: `users::across`). A backup's or a
/// restore's files, and an INSTALL … FROM's file, are read and written here, by the node the statement reached and under its
/// own owner, with the leader's lock only when this node leads; what they record goes to the leader from there
/// (`backup::statement`, `extension::fetch`), since the inbox would record it under the leader's owner and read the file on
/// the leader's machine. The rest is carried out here when this node leads, else posted to the leader, or sent through the
/// bucket's inbox (`through_bucket_one`). Each is settled before the next (ATTACH, DETACH: here at once; a materialized
/// view: filled, `App::settle`), and its notice told here (carried out on the leader, perhaps over HTTP).
async fn ddl_listed(app: &crate::app::App, ddls: Vec<crate::ddl::Ddl>, job: &str, named: bool, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let lake = &app.lake;
    let ddls = if named { ddls } else { views_together(app, ddls).await? };
    let mut out = j!({});
    for (i, mut d) in ddls.into_iter().enumerate() {
        ddl_door(lake, &mut d, by).await?;
        let done = match &d {
            // (CREATE OR REPLACE MATERIALIZED VIEW: its new view is made, filled outside the lock, and swapped in, in steps)
            crate::ddl::Ddl::Replacing { then, .. } if matches!(**then, crate::ddl::Ddl::CreateMaterialized { .. }) => {
                crate::replace::view_staged(app, d.clone(), job, move |s| sent_one(app, s, job, named, files, by)).await
            }
            // (each DDL of the statement has its own job: a statement's `DROP TABLE a, b` is two, and a CTAS's two are
            // told apart by their ops, `once_mark`. The staged view's steps keep the statement's, and are never marked)
            _ => sent_one(app, d.clone(), &format!("{job}#ddl{i}"), named, files, by).await,
        };
        out = Box::pin(made_ready(app, &d, done, Some(&format!("{job}#ddl{i}")), move |s| sent_one(app, s, job, named, files, by))).await?;
        reads_refresh(lake, &d, &mut out).await;
        breaking(lake, &mut out, &by.scope).await?;
        told(&out);
    }
    Ok(out)
}

/// What a DDL statement passes before it is carried out or sent to the leader.
pub(crate) async fn ddl_door(lake: &Lake, d: &mut crate::ddl::Ddl, by: &crate::auth::Principal) -> Result<()> {
    crate::attach_at::into(lake, d).await?; // (`DROP TABLE nov1.t`, a database at a moment's: 25006, not "no table")
    crate::branch::door(lake, d, by).await?;
    crate::constraints::named_here(lake, d).await // (a plain CHECK given no name: an AddCheck any leader reads)
}

/// The views of a `DROP VIEW a, b` in the order they go (`txn::drafted` carries them out as one, where all are plain views), and its
/// refusal before the first goes: a materialized view's drop is a commit of its own, where Postgres drops all of a list or none. Refused: one that isn't there, and one that something outside the list reads. (Not of a
/// job its client named: sent again, the views it dropped the first time are gone, as its marks say.) A node that follows its
/// leader looks again once it has what the leader committed.
pub(crate) async fn views_together(app: &crate::app::App, ddls: Vec<crate::ddl::Ddl>) -> Result<Vec<crate::ddl::Ddl>> {
    if ddls.len() < 2 || !ddls.iter().all(|d| matches!(d, crate::ddl::Ddl::DropView { .. })) {
        return Ok(ddls);
    }
    let order = match views_ordered(&app.lake, &ddls).await {
        Ok(order) => order,
        Err(_) => {
            seen_here(app).await;
            views_ordered(&app.lake, &ddls).await?
        }
    };
    Ok(order.into_iter().map(|i| ddls[i].clone()).collect())
}

/// `views_together`'s look at the lake as this node has it: the places of `ddls`, each after those that read it.
async fn views_ordered(lake: &Lake, ddls: &[crate::ddl::Ddl]) -> Result<Vec<usize>> {
    let mut here = vec![]; // (each view's name in this lake; None: another database's, or gone already where IF EXISTS says so)
    for d in ddls {
        let crate::ddl::Ddl::DropView { name, if_exists } = d else { continue };
        here.push(match crate::ddl::resolve(lake, name).await? {
            (None, own) if crate::ddl::view_there(lake, &own).await? => Some(own),
            (None, own) => {
                ensure!(*if_exists, "no view {own}");
                None
            }
            _ => None,
        });
    }
    let all: Vec<String> = here.iter().flatten().cloned().collect();
    let mut left = vec![];
    for (i, name) in here.into_iter().enumerate() {
        let readers = match &name {
            Some(name) => crate::ddl::view_readers(lake, name, &all).await?,
            None => vec![],
        };
        left.push((i, name.unwrap_or_default(), readers));
    }
    Ok(crate::ddl::readers_first(left))
}

/// `ALTER DATABASE b REFRESH` of a branch attached here is in this node's reads of it before it answers, as a write to it is
/// (`seen_there`): up to the commit its leader gave (`branch::refresh`), which isn't its asker's to see, 5 s at most.
async fn reads_refresh(lake: &Lake, d: &crate::ddl::Ddl, out: &mut Value) {
    let crate::ddl::Ddl::Refresh { database: Some(db), .. } = d else { return };
    let commit = out.as_object_mut().and_then(|o| o.remove("commit")).and_then(|c| c.as_u64());
    let other = lake.attached.read().unwrap().iter().find(|(n, _)| n == db).map(|(_, l)| l.clone());
    if let (Some(other), Some(commit)) = (other, commit) {
        holds(&other, commit, std::time::Duration::from_secs(5)).await;
        let _ = other.refresh().await; // (and how far this node reads it, as in `seen_from`)
    }
}

/// `done`, what carrying `d` out answered, once what it made is ready (`App::settle`). Where the rows there refuse it, nothing is made:
/// it is taken back through `send` (`ddl::unmade`; `of`: the job it was sent with). The leader does so for a statement that came to
/// another node too (`peers::ddl_as`), as it alone knows that a view's first run fails.
pub(crate) async fn made_ready<F, Fut>(app: &crate::app::App, d: &crate::ddl::Ddl, done: Result<Value>, of: Option<&str>, send: F) -> Result<Value>
where
    F: Fn(crate::ddl::Ddl) -> Fut,
    Fut: std::future::Future<Output = Result<Value>>,
{
    let e = match done {
        Ok(out) => match app.settle(d).await {
            Ok(()) => return Ok(out),
            Err(e) => crate::ddl::unmade(&app.lake, d, &out, of, e, send).await,
        },
        Err(e) => e,
    };
    if matches!(d, crate::ddl::Ddl::Replacing { .. }) {
        // (a view put back is filled before the error answers, 12-09 audit H1: for a minute at most, as this node may not be told
        // that it can't be)
        let _ = tokio::time::timeout(std::time::Duration::from_secs(60), app.settle(d)).await;
    }
    Err(e)
}

/// One DDL of a statement, carried out as `ddl_listed` says: here when this node leads, else posted to the leader, or sent through the
/// bucket's inbox (`through_bucket_one`). A backup's, restore's or extension's file is read and written by the node it reached
/// (`backup::statement`, `extension::fetch`). `replace::view_staged` sends its steps through here too.
/// Carried out here, it keeps its mark (`apply_once`) only for a job its client `named`: a job this node made
/// (`log::auto_job`) is sent to it once, and its mark would be a commit for nothing. Posted, or sent through the inbox, it
/// always goes with its job: a request the leader took may reach it again (the inbox read after a leader's death).
pub(crate) async fn sent_one(app: &crate::app::App, d: crate::ddl::Ddl, job: &str, named: bool, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let (lake, lock) = (&app.lake, app.seq.is_some().then_some(&*app.lock));
    match &d {
        // (a backup's and an extension's futures on the heap: 59 and 48 KB, which every DDL would hold)
        crate::ddl::Ddl::BackupDatabase { .. } | crate::ddl::Ddl::RestoreDatabase { .. } => Box::pin(crate::backup::statement(lake, lock, d.clone(), &by.scope)).await,
        crate::ddl::Ddl::FetchExtension { .. } => Box::pin(crate::extension::fetch(lake, lock, d.clone(), &by.name, &by.scope)).await,
        _ if app.members.by_inbox() => through_bucket_one(lake, Stmt::Ddl(vec![d.clone()]), job, files, &by.scope, Some(&by.author())).await, // (who asked for it: `ddl_for`)
        _ => match &app.seq {
            Some(_) => ddl_led(app, d.clone(), by, named.then_some(job)).await,
            None => post(&app.lake.node, &app.members.leader().addr, &ddl_for(lake, d.clone(), Some(job), Some(&by.user())).await).await,
        },
    }
}

/// An added check that keeps or leaves out a row (`constraints::added_rule`'s `breaking`): how many rows already there break
/// it, said in a notice to a caller who reads the whole table, counted here, outside the lake's lock. They stay; the table's
/// checks count the rows written from now on (`pondra.checks`).
async fn breaking(lake: &Lake, out: &mut Value, scope: &crate::rights::Scope) -> Result<()> {
    let link = out.as_object_mut().and_then(|o| o.remove("link")); // (this node's only: the caller's answer never has it)
    let Some(table) = out["table"].as_str() else { return Ok(()) };
    let (table, constraint) = (table.to_string(), out["constraint"].as_str().unwrap_or_default().to_string());
    if !(scope.whole() || scope.reads_all(&table)) {
        return Ok(());
    }
    if let Some(holds) = out["holding"].as_str() {
        // (a whole-table rule: whether the rows already there hold it)
        let sql = format!("SELECT {holds} AS h FROM {}", sql_name(&table));
        let found = crate::engine::sql(&crate::constraints::every_row(lake, &sql, lake.visible()).await?, &sql).await?.collect().await?;
        if found.first().and_then(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>().map(|a| a.value(0))) == Some(false) {
            out["notice"] = j!(format!("constraint \"{constraint}\" of relation \"{table}\" doesn't hold for the rows already there; pondra.checks says when it does"));
        }
        return Ok(());
    }
    if let Some(link) = link {
        // (a FOREIGN KEY kept as a link: the rows whose key no parent row holds, counted as the node reads them)
        let Ok(c) = serde_json::from_value::<crate::constraints::Constraint>(link) else { return Ok(()) };
        let Some((parent, _)) = &c.references else { return Ok(()) };
        if scope.whole() || scope.reads_all(parent) {
            if let Ok(Some(n)) = crate::constraints::violations(lake, &table, &c, lake.visible()).await {
                if n > 0 {
                    out["notice"] = j!(already_breaking(&constraint, &table, n));
                }
            }
        }
        return Ok(()); // (an error gives no notice: the link is kept already, and a done statement never fails for its notice)
    }
    let Some(cond) = out["breaking"].as_str() else { return Ok(()) };
    let sql = format!("SELECT count(*) AS n FROM {} WHERE {cond}", sql_name(&table));
    let n = crate::constraints::counted(lake, &sql, lake.visible()).await?;
    if n > 0 {
        out["notice"] = j!(already_breaking(&constraint, &table, n));
    }
    Ok(())
}

/// The notice for rows already there that break a constraint kept with them (`breaking`): they stay, and the rows
/// written from now on are checked.
pub(crate) fn already_breaking(constraint: &str, table: &str, n: u64) -> String {
    let rows = if n == 1 { "row" } else { "rows" };
    format!("constraint \"{constraint}\" of relation \"{table}\": {n} {rows} already there break it; they stay, and the rows written from now on are checked")
}

/// One request of a statement, sent as `by_inbox` describes: to the lake it writes (an attached lake's leader, if the name is
/// one), under the statement's own part of the job (`statement_job`), so a retry of it is answered as a duplicate. The node key
/// set is the target lake's (each lake has its own), before its leader is called (`users::node_key_in_hand`: a key set already is kept).
/// Once the leader has answered, the statement after it reads what it wrote: this view waits for the request's mark, as
/// `run_listed`'s attached-lake path does, since this guest has no view that follows the leader.
async fn through_bucket_one(lake: &Arc<Lake>, stmt: Stmt, statement_job: &str, files: bool, scope: &crate::rights::Scope, author: Option<&crate::log::By>) -> Result<Value> {
    let (other, table) = crate::ddl::resolve(lake, &stmt.table()).await?;
    let named = other.is_some().then(|| crate::auth::catalog_name(&stmt.table())); // (another database's, as its grants here name it)
    // (a write to an attached lake goes to its leader, and keeps its table's name here, as `run_listed` hands it to `prepare`: by it
    // a change names that table, and that lake's sequences, as its leader knows them, `change::for_leader`)
    let (stmt, target) = match other {
        Some(other) => (stmt, other),
        None => (stmt.on(table.clone()), lake.clone()),
    };
    crate::users::node_key_in_hand(&target).await;
    let Some(req) = prepare(lake, &target, &table, named.as_deref(), &stmt, statement_job, files, scope, author).await? else {
        return Ok(j!({"duplicate": true})); // (a retry: the write it asks is recorded already)
    };
    let mark = request_mark(&target, &req, statement_job).await;
    // (the process's job, not the statement's: a run started over again keeps it, and gives each statement its part again)
    let mut out = inserted(&target.url, Some(req), &table, job(), true, &lake.node).await?;
    crate::seq::told(&mut out, named.as_deref().and_then(|n| n.split('.').next()));
    seen_mark(&target, mark).await;
    Ok(out)
}

/// What a request leaves in its lake's catalog for the statement after it to wait for (`seen_mark`).
enum Mark {
    /// Keys, one of which is there once the request is in.
    Keys(Vec<String>),
    /// A table that was there before (ADD COLUMN, SET (…)), by its entry's key: defined another way than it was.
    Changed(String, Value),
}

/// The mark `req`, about to be sent to `lake`'s leader, leaves: the job's files, the flush's or change's (`rows_marks`), the table
/// it made or changed, or a DDL's `ddl:{job}:{op}` (`once_mark`). None for a request that leaves none.
async fn request_mark(lake: &Lake, req: &Request, job: &str) -> Option<Mark> {
    let key = match req {
        Request::Files(f) => producer_key(&format!("job:{}", f.job)),
        Request::Flush(_) | Request::Change(..) => return Some(Mark::Keys(rows_marks(job).iter().map(|m| producer_key(m)).collect())),
        Request::Table(name, _) => match lake.cat.meta(&table_key(name)).await {
            Ok(Some(m)) => return Some(Mark::Changed(table_key(name), spec_of(&m))),
            _ => table_key(name),
        },
        Request::Ddl(d, job, _) => producer_key(&once_mark(job.as_deref(), d)?),
        _ => return None,
    };
    Some(Mark::Keys(vec![key]))
}

/// `seen_there`, for the mark of a request that is in. (A changed table is waited for a second at most: a change to what it was
/// already leaves it as it was.)
async fn seen_mark(lake: &Lake, mark: Option<Mark>) {
    match mark {
        Some(Mark::Keys(keys)) => seen_from(lake, &keys, 0).await,
        Some(Mark::Changed(key, was)) => {
            let deadline = crate::clock::Instant::now() + std::time::Duration::from_secs(1);
            while lake.cat.meta(&key).await.is_ok_and(|m| m.is_some_and(|m| spec_of(&m) == was)) && crate::clock::Instant::now() < deadline {
                let _ = lake.cat.look().await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            let _ = lake.refresh().await;
        }
        None => {}
    }
}

/// The mark a statement's DDL leaves once the leader carried it out (`apply_once`): `ddl:{job}:{op}`.
/// None: sent without a job, or a DDL that keeps none.
pub(crate) fn once_mark(job: Option<&str>, d: &crate::ddl::Ddl) -> Option<String> {
    use crate::ddl::Ddl;
    let job = job.filter(|j| !j.is_empty())?;
    // (a refresh, a backup's or a restore's run, a location's move: `ddl_here` runs them outside the lake's lock, so a check
    // then a mark can't hold; they are records of their own. A pin, an unpin and a backup's take are renewals that never
    // travel with a job: a frozen lake's catalog refuses their `p/` put. A staged step: its job's `sys::next` does the once.
    // Views made again together, made once more, are as they were made. A REINDEX asked again finds nothing left to do)
    // (a CTAS's undo, `made_drop`: `made_by` keeps it to the table its job made, so it runs again; a mark would answer a
    // retried statement's second undo as done and leave the table it made again, 12-13 audit L1)
    if matches!(d, Ddl::Refresh { .. } | Ddl::RefreshView { .. } | Ddl::SetLocation { .. } | Ddl::BackupDatabase { .. } | Ddl::RestoreDatabase { .. }
        | Ddl::Index(crate::index::Change::Rebuild { .. }) | Ddl::Backup(_) | Ddl::Pin { .. } | Ddl::Unpin { .. } | Ddl::Staged { .. } | Ddl::Remade { .. } | Ddl::DropTable { made_by: Some(_), .. })
    {
        return None;
    }
    let op = serde_json::to_value(d).ok()?["op"].as_str()?.to_string(); // (the DDL's serde tag: a CTAS's two DDLs under one job)
    Some(format!("ddl:{job}:{op}"))
}

/// Did DDL of this job's statement run one by one before, each leaving its own mark (`once_mark`: `{job}#ddl{i}`, `ddl_listed`,
/// or `{job}:{i}#ddl…`, `routines::run_steps`)? The first mark of each kind says so.
pub(crate) async fn ran_apart(lake: &Lake, job: &str) -> Result<bool> {
    for (from, to) in [('#', '$'), (':', ';')] {
        let key = |c: char| producer_key(&format!("ddl:{job}{c}"));
        if !lake.cat.scan_first(&key(from), &key(to), 1).await?.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Did a job's DROP SCHEMA run, as its statement's one DDL (`ddl_listed`)?
pub(crate) async fn schema_dropped(lake: &Lake, job: &str) -> Result<bool> { Ok(lake.cat.get::<u64>(&producer_key(&format!("ddl:{job}#ddl0:drop_schema"))).await?.is_some()) }

tokio::task_local! {
    /// A key a request to another lake's leader goes with instead of this process's token: a
    /// branch's key in its base (`branch::keyed`).
    static BEARER: String;
}

/// `send`, with `key` as its `Authorization` when given.
pub async fn send_as(dir: &str, req: Request, key: Option<&str>, node: &Arc<NodeState>) -> Result<Value> {
    match key {
        Some(k) => BEARER.scope(k.to_string(), send(dir, req, node)).await,
        None => send(dir, req, node).await,
    }
}

/// Have the leader of the lake at `dir` record `req` (made on this node), however it's reached. `node`: the node that
/// asks, which leads the lake elsewhere for a moment when nobody does.
pub async fn send(dir: &str, req: Request, node: &Arc<NodeState>) -> Result<Value> { deliver(dir, Some(req), "", false, node).await }

/// Have the leader of the lake at `dir` record `req`, through the bucket alone: its inbox, or this
/// process leading for a moment when nobody does. For a caller with no token (`pondra token`, which
/// the leader would refuse over HTTP): whoever can write the bucket owns the lake (invariant 18).
pub async fn through_bucket(dir: &str, req: Request, node: &Arc<NodeState>) -> Result<Value> { deliver(dir, Some(req), job(), true, node).await }

/// Have the leader of the lake at `dir` record a write: over HTTP, through the bucket inbox if it
/// can't be reached, or, when nobody leads, by leading for a moment: here (`one_off`: a `pondra
/// sql` process, which ends right after), or, from a node, in a `pondra sql` of its own. A `one_off`'s goes through the
/// bucket alone: its leader didn't answer it (`by_inbox`), or would refuse it (`through_bucket`). `req` None is
/// nothing to record (`lead_only`): the lake is led for the moment, and its inbox answered.
fn deliver<'a>(dir: &'a str, req: Option<Request>, job: &'a str, one_off: bool, node: &'a Arc<NodeState>) -> futures::future::BoxFuture<'a, Result<Value>> {
    delivered(dir, req, job, one_off, node, summary)
}

/// `deliver`, an INSERT's answer telling the rows it put into `table`, those its flush holds for it: its leader's says only that
/// they are in, and the flush has rows for the views that follow the table too.
async fn inserted(dir: &str, req: Option<Request>, table: &str, job: &str, one_off: bool, node: &Arc<NodeState>) -> Result<Value> {
    let rows = match &req {
        Some(Request::Flush(body)) => Some(decode_flush(body.clone())?.parts.iter().filter(|p| p.table == table).map(|p| p.rows).sum::<u64>()),
        _ => None,
    };
    let mut out = deliver(dir, req, job, one_off, node).await?;
    if let Some(rows) = rows.filter(|_| out["committed"] == true) {
        out["rows"] = rows.into();
    }
    Ok(out)
}

/// `deliver`, its caller hearing of the leader's answer (and whether it is a flush's) what `said` makes of it.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn delivered<'a>(dir: &'a str, req: Option<Request>, job: &'a str, one_off: bool, node: &'a Arc<NodeState>, said: fn(bool, Value) -> Result<Value>) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(deliver_body(dir, req, job, one_off, node, said))
}

/// Have the leader of another database's lake move a sequence there (`seq::Meant::submit`), however it's reached, as a write
/// to one of its tables is (`deliver`): a lake nobody leads just now, an agent's branch most of all, is led for a moment. Its
/// ack, which has the values it gave: a flush's answer as the leader made it, where `deliver` says only that it went in.
pub(crate) async fn sequence_there(other: &Lake, op: crate::sequencer::Op) -> Result<crate::log::Ack> {
    let takes = matches!(op, crate::sequencer::Op::Take { .. });
    let flush = crate::log::Flush { sequence: Some(op), ..Default::default() };
    let req = Request::Flush(encode_flush(&flush)?.into());
    let sent = delivered(&other.url, Some(req), "", false, &other.node, |_, v| Ok(v));
    // (values taken and not used are a gap, which a statement stopped meanwhile answers for no more than its own lake's: a mark of its own)
    let answer = if takes { crate::landing::within(Default::default(), sent).await? } else { sent.await? };
    serde_json::from_value::<Outcome>(answer)?.sequence()
}

/// `delivered`'s body, as its box polls it.
async fn deliver_body(dir: &str, mut req: Option<Request>, job: &str, one_off: bool, node: &Arc<NodeState>, said: fn(bool, Value) -> Result<Value>) -> Result<Value> {
    if let Some(r) = node.reaches.of(dir).filter(|r| r.read_only) {
        return across(dir, &r, req, node).await; // (a lake on another server: ADR-058)
    }
    let store = crate::store::counted(open_store(dir, Some(&node.reaches))?.1, &node.metrics); // (its requests the node's: `Counted`)
    let mut unled = false; // (the process woken to lead the lake failed once: `inbox::NotLed`)
    loop {
        match holder(&store, Some(node.at(dir))).await? {
            // (another `pondra sql` is recording: wait)
            Holder::Recording(t) => wait_for(&store, &t, Some(node.at(dir))).await,
            Holder::Led(t) => {
                let Some(r) = &req else {
                    // (the lake is led, so its inbox is answered: unless its leader elsewhere doesn't mark itself when rung)
                    if crate::terms::deaf(&store, &t, Some(node.at(dir))).await {
                        continue;
                    }
                    return Ok(j!({"duplicate": true}));
                };
                // (test hook PONDRA_NO_DIRECT: act as if the leader were out of reach. A leader that didn't answer a `one_off` is
                // never waited for over HTTP: frozen, it takes the connection and answers nothing)
                if !one_off && !crate::env::is_set("PONDRA_NO_DIRECT") {
                    let answer = tokio::select! {
                        biased;
                        answer = post(node, &t.addr, r) => answer,
                        _ = crate::terms::over(&store, &t, Some(node.at(dir))) => Err(crate::log::lost(&t.addr, crate::calls::Over(t.addr.clone()).into(), &r.producer())),
                    };
                    match answer {
                        Ok(v) => return said(matches!(r, Request::Flush(_)), v),
                        Err(e) if !crate::calls::unreached(node, &e) => return Err(e),
                        Err(_) => {} // this machine can't reach the leader: through the bucket
                    }
                }
                if let Some(v) = crate::inbox::send(&store, r, None, Some(&t), Some(node.at(dir))).await? {
                    return said(matches!(r, Request::Flush(_)), v);
                }
            }
            Holder::Free(_) if !one_off => {
                let Some(r) = &req else { return Ok(j!({"duplicate": true})) };
                match crate::inbox::send(&store, r, Some((dir, node)), None, Some(node.at(dir))).await {
                    Ok(Some(v)) => return said(matches!(r, Request::Flush(_)), v),
                    Ok(None) => {}
                    Err(e) => match e.downcast::<crate::inbox::NotLed>()? {
                        e if !std::mem::replace(&mut unled, true) => eprintln!("leading {dir} for a write: {e} (once more)"),
                        e => return Err(crate::log::Refusal { why: e.0, lost: true }.told(&r.producer())),
                    },
                }
            }
            Holder::Free(t) => {
                let before = t.map_or(0, |t| t.n);
                let Some((term, view)) = crate::kv::claimed(&store, before, "", node.at(dir)).await? else { continue };
                return match Box::pin(lead(dir, &store, term.n, &mut req, node, view)).await { // (on the heap: 63 KB, a one-off writer's alone)
                    // Another one-off writer took the catalog while this one was leading (both
                    // found the lake idle). Start over with the same job: whoever wins records it
                    // once, and the rest go through them.
                    Err(e) if fenced(&e) && tries() < 5 => start_over("fenced while writing", job, &*node.life),
                    // (members this machine can't reach hold acknowledged changes: they choose a leader, and the write goes to it)
                    Err(e) if e.downcast_ref::<crate::replica::Unreached>().is_some() => {
                        eprintln!("{e:#}");
                        crate::terms::newer_claimed(&store, term.n).await;
                        continue;
                    }
                    r => r,
                };
            }
        }
    }
}

/// Do the work of a write here: the query runs over `query`'s tables (and attached lakes'), the
/// result goes into `target`'s `table`. What its leader has to record (None: a retried job).
/// `files`: the query may read local files (`FROM 'jan.parquet'`) — on the author's own machine.
/// `author`: who made its rows (W1), or asks for its DDL, which its request names: a change's and a DDL's only once `target` is at
/// `format::AUTHORS` (`change_for`, `ddl_for`).
#[allow(clippy::too_many_arguments)]
async fn prepare(query: &Lake, target: &Arc<Lake>, table: &str, named: Option<&str>, stmt: &Stmt, job: &str, files: bool, scope: &crate::rights::Scope, author: Option<&crate::log::By>) -> Result<Option<Request>> {
    if crate::backup::frozen(target) && !crate::backup::reads_only(stmt) {
        return Err(crate::backup::refused(Some(&target.url))); // (before a file is written into it: ADR-070)
    }
    if let Some(name) = named {
        unfiltered_there(stmt, name, true, false, scope)?; // (another database's: its rows are written there)
    }
    let open = |ctx: SessionContext| if files { crate::engine::with_files(ctx) } else { ctx };
    match stmt {
        Stmt::Create(c) => return Ok(Some(Request::Table(table.into(), made_by_job(create_spec(c, query, files, scope).await?, job, false)?))),
        Stmt::Define(_, spec) => return Ok(Some(Request::Table(table.into(), spec.clone()))),
        Stmt::Ddl(d) => return Ok(Some(ddl_for(target, d.first().cloned().ok_or_else(|| anyhow::anyhow!("nothing to do"))?, Some(job), author.map(|b| b.user.as_str())).await)),
        _ => {}
    }
    if let Stmt::AddColumn(..) | Stmt::SetOptions(..) = stmt {
        return Ok(alter_spec(target, table, stmt).await?.map(|spec| Request::Table(table.into(), spec))); // (by its name there: ADD COLUMN under USE of a branch found no table)
    }
    let stored = target.cat.meta(&table_key(table)).await?; // (as parsed once a version: `rules` is the memo)
    let change = match stmt {
        // (every UPDATE, DELETE and MERGE of a table there is its leader's to carry out, `change::run`. No row lock is taken from
        // here: rows worked out here from a read point and sent as a flush overwrote what others committed to them meanwhile,
        // invariant 551. A node's own is a transaction of its own, under its locks: `txn::autocommit`)
        Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) if stored.is_some() => stmt.change_sql(),
        // (a keyed table views kept from each change follow: its rows go through the leader's lock (`log::routed`), which a flush
        // from here would commit around, so an INSERT is the leader's too, which hands them the rows it replaces)
        Stmt::Insert(..) if stored.as_ref().is_some_and(|m| m.taken_back) => stmt.change_sql(),
        _ => changes_in(target, true, table, stmt, scope).await?,
    };
    if let Some(sql) = change {
        let name = named.map_or_else(|| crate::auth::catalog_name(table), str::to_string);
        unfiltered_there(stmt, &name, named.is_some(), true, scope)?; // (its leader reads the rows it changes as the node does)
        let (sql, sent) = crate::change::for_leader(query, target, &stmt.table(), table, &sql, files, scope).await?; // (files here: this machine's)
        return Ok(Some(Box::pin(change_for(target, sql, job, sent, author.cloned(), scope.fence())).await?));
    }
    let meta = stored.as_ref().map(|m| m.logical_ref());
    let held_here = own_insert(stmt, named, scope); // (never written as files, kept as a file's row groups, or spread unread)
    let log = meta.as_ref().is_some_and(|m| through_log(m, stmt)) || held_here.is_some();
    match (meta, stmt) {
        (Some(_), Stmt::Insert(_, sql)) if log => {
            let rules = stored.as_ref().expect("a table").rules()?;
            // (its keys are looked at below, after `sent`: `Load`)
            let rows = rows_of(query, target, &rules, table, sql, None, files, crate::rules::How::Load, scope).await?; // (a DEFAULT's sequence is the attached lake's)
            if let Some(own) = &held_here {
                held(query, own, rows.rows(), &rules.typed, scope).await?;
            }
            if let Some(s) = stored.as_ref().filter(|s| s.key_checked()) {
                if sent(target, job).await? {
                    return Ok(None); // (a retry: `deliver` answers it as a duplicate)
                }
                // (no row lock here, unlike a node's own plain INSERT (`txn::autocommit_as`): `pondra sql` and an attached
                // lake's INSERT write without one, so two writers of one new key can both pass this check. A documented race.)
                crate::constraints::key_check(target, table, s, None, rows.rows(), false).await?; // (the keys are new: checked here, where the rows are)
            }
            Ok(Some(flush_of(target, table, stored.as_ref().expect("a table"), rows, format!("sql:{job}"), author).await?)) // (its keys were looked for in this table: `flush_of`)
        }
        (_, Stmt::Insert(_, sql)) => {
            let stamp = Stamp::of(target, table, None);
            if let Some(f) = crate::keep_load::kept(&crate::ext::Asking { lake: query, scope }, target, table, sql, job, stored.as_ref(), &stamp).await {
                return Ok(Some(Request::Files(Files { by: author.cloned(), ..f }))); // (a Parquet file's row groups kept: `keep_load`)
            }
            let ctx = open(crate::pg_catalog::session_for_write(query, sql, None, scope).await?);
            let f = match &stored {
                None => write_files(target, &ctx, table, sql, job, Some(&stamp)).await?,
                Some(entry) => match rows_or_files(target, &ctx, table, sql, job, &stamp).await? {
                    Some(Ran::Few(raw, at)) => {
                        let rules = entry.rules()?;
                        let rows = crate::rules::shape(&rules, table, positional(&rules, raw), crate::rules::How::Insert, &crate::defaults::Node::at(target, scope, at)).await?; // (as `Writer::insert`)
                        return Ok(Some(flush_of(target, table, entry, rows, format!("job:{job}"), author).await?));
                    }
                    Some(Ran::Files(f)) => Some(f),
                    None => None,
                },
            };
            Ok(f.map(|f| Request::Files(Files { by: author.cloned(), ..f })))
        }
        (None, _) => bail!(crate::codes::coded("42P01", format!("no table {table}"))),
        _ => bail!("{table}: not a statement another machine's writer carries out"),
    }
}

/// An INSERT's rows, shaped for `table` as its lake has it (`entry`), as the flush its leader takes under `producer`: into that
/// table and no other that takes its name, with what its checks found.
async fn flush_of(target: &Lake, table: &str, entry: &TableMeta, rows: crate::rules::Shaped, producer: String, author: Option<&crate::log::By>) -> Result<Request> {
    let (ack, _) = tokio::sync::oneshot::channel();
    let src = Src { producer, seq: 1, prev: None, door: false, for_table: entry.whose(), by: author.cloned(), keys: None };
    let (batch, found) = rows.into_parts();
    let also = match found.is_empty() {
        false => crate::views::table_checked(entry, table, &src.producer, &found)?, // (its checks' findings, with its rows)
        true => vec![],
    };
    let rules = Some(crate::log::Against { parents: found.parents.clone(), ..entry.against() }); // (those its rows were checked against: `Part::rules`; and the parents they read)
    let append = Append { table: table.into(), src, batch, ack, placed: crate::log::placed_for(table), rules, also, followed: None };
    Ok(Request::Flush(encode_flush(&pack(target, &[append]).await?)?.into()))
}

/// Row ids for a bulk INSERT from any machine: a block from the lake's leader, if it can be
/// reached, so the files are written with their system columns (`sys.rs`); None: the leader
/// records them with their lineage instead (the inbox, or no leader yet).
pub async fn reserve(lake: &Lake) -> Option<crate::log::Reserved> {
    let t = latest(&lake.store).await.ok()??;
    if t.addr.is_empty() || !alive(&lake.store, &t, Some(lake.node.at(&lake.url))).await || crate::env::is_set("PONDRA_NO_DIRECT") {
        return None;
    }
    crate::log::To::leader(lake, t.addr).reserve().await.ok()
}

/// Send a request to the leader over HTTP.
/// A DDL statement on the leader, under the lake's lock; REFRESH takes it itself, once it has read
/// its base (`branch::refresh`), and REFRESH MATERIALIZED VIEW waits without it for the view's run. `job`: the job it was
/// sent with (`apply_once`).
pub async fn ddl_here(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, d: crate::ddl::Ddl, by: &crate::auth::Principal, job: Option<&str>) -> Result<Value> {
    match d {
        crate::ddl::Ddl::Refresh { database, tables, pinned, reads } => crate::branch::refresh(lake, seq, lock, (database, tables, pinned, reads), by).await,
        crate::ddl::Ddl::SetLocation { database, to } => crate::memory::set_location(lake, &database, &to, &by.scope).await, // (copies outside the lake's lock: `memory.rs`)
        crate::ddl::Ddl::RefreshView { name } => crate::rerun::refresh_here(lake, &name).await, // (it waits for the view's run, which takes the lock)
        d @ (crate::ddl::Ddl::BackupDatabase { .. } | crate::ddl::Ddl::RestoreDatabase { .. }) => Box::pin(crate::backup::statement(lake, Some(lock), d, &by.scope)).await, // (on the heap, as in `sent_one`; a request the leader takes: its own owner, beside its lock)
        crate::ddl::Ddl::Remade { views } => Box::pin(crate::ddl::remake(lake, lock, views, by)).await, // (it waits for the views' first runs, which take the lock)
        d => apply_once(lake, lock, d, by, job).await,
    }
}

/// `ddl_here` on `app`, which leads. Views made again together go on where their asker goes away (a timeout, a client that left):
/// stopped halfway, some of them would be missing.
pub(crate) async fn ddl_led(app: &crate::app::App, d: crate::ddl::Ddl, by: &crate::auth::Principal, job: Option<&str>) -> Result<Value> {
    let leads = |app: &crate::app::App| app.seq.clone().context("this node leads no more");
    if let crate::ddl::Ddl::Index(crate::index::Change::Rebuild { name, index }) = &d {
        leads(app)?;
        return app.reindex(name, *index).await; // (outside the lake's lock, but to land its copies)
    }
    if !matches!(d, crate::ddl::Ddl::Remade { .. }) {
        return ddl_here(&app.lake, &*leads(app)?, &app.lock, d, by, job).await;
    }
    let (app, by) = (app.clone(), by.clone());
    let node = app.lake.node.clone();
    node.tasks.spawn_as(crate::auth::caller(), Box::pin(async move {
        let seq = leads(&app)?;
        app.keeping(ddl_here(&app.lake, &seq, &app.lock, d, &by, None)).await // (it waits for the new views' first runs: a guest's turns)
    })).await?
}

/// A statement's DDL carried out once per job: a resend with the job the mark `once_mark` names finds it, and answers as a
/// duplicate. The mark is the commit right after the DDL's last, under the same lock, before the answer leaves: a failed
/// `apply` writes none. HTTP, the inbox and `lead` all take this lock, so two copies in flight run one after the other. A give-out
/// takes it itself, for its purge and its commit (`ddl::give_out`), and a resend of one finds the table given. The DDL and
/// its mark are two commits, back to back under the lock (12-13 audit L1, kept so): a leader that dies between them runs a
/// resend again, which then answers what that DDL answers twice (CREATE: 42P07; DROP: no table, unless one of its name was
/// made in between, which it drops), as before #1674. A mark riding the DDL's own commit would have to ride its last, which
/// only `apply` knows; one on its first would answer a resend of a DDL half done "duplicate", which is worse.
pub(crate) async fn apply_once(lake: &Lake, lock: &crate::lake_lock::LakeLock, d: crate::ddl::Ddl, by: &crate::auth::Principal, job: Option<&str>) -> Result<Value> {
    if let crate::ddl::Ddl::GiveOut { name, format } = &d {
        return crate::ddl::give_out(lake, lock, name, format, &by.user()).await; // (it takes the lock for its purge and its commit: `ddl::give_out`)
    }
    let d = crate::constraints::proved_first(lake, d).await?;
    let _guard = lock.lock().await;
    let mark = once_mark(job, &d);
    if let Some(p) = &mark {
        if lake.cat.get::<u64>(&producer_key(p)).await?.is_some() {
            return Ok(j!({"duplicate": true}));
        }
    }
    let out = crate::ddl::apply(lake, d, by).await?;
    if let Some(p) = mark {
        lake.cat.commit(crate::log::own_mark(&p, crate::log::now_ms()), &[]).await?;
    }
    Ok(out)
}

/// The refusal for a write to a lake attached here read-only, with a key that only reads it (`across`, and a guest
/// that writes: `Node::start`).
pub(crate) fn read_only_refused(dir: &str) -> anyhow::Error {
    crate::codes::coded("25006", format!("{dir} is attached here read-only, with a key that only reads it: write it through its own server"))
}

/// A lake on another server, read here with a read-only key (ADR-058): nothing here writes its
/// bucket (no inbox, no term claimed), and only a branch's pin goes to its leader, at its
/// ENDPOINT, with the pondra secret's token or the branch's own key.
async fn across(dir: &str, r: &crate::reaches::Reach, req: Option<Request>, node: &NodeState) -> Result<Value> {
    let Some(req @ Request::Ddl(crate::ddl::Ddl::Pin { .. } | crate::ddl::Ddl::Unpin { .. }, ..)) = req else {
        return Err(read_only_refused(dir));
    };
    // (never sent without one: this server's own key, or its user's token, must not go to another
    // server; only a branch's own `pb_` key is meant for its base's leader)
    let Some(token) = BEARER.try_with(|k| k.clone()).ok().filter(|k| k.starts_with("pb_")).or_else(|| r.token.clone()) else {
        bail!("{dir}'s leader is asked with a token: CREATE SECRET … (TYPE pondra, TOKEN '…', SCOPE '<its endpoint>')");
    };
    let at = match &r.endpoint {
        Some(e) => e.trim_end_matches('/').to_string(),
        None => {
            let store = open_store(dir, Some(&node.reaches))?.1; // (with its read-only key: `r`, the node's for it)
            match latest(&store).await? {
                Some(t) if !t.addr.is_empty() && alive(&store, &t, Some(node.at(dir))).await => crate::calls::url(node, &t.addr),
                _ => bail!("nobody leads {dir}"),
            }
        }
    };
    let (path, body) = req.http()?;
    let call = crate::calls::Call::post(path, body).as_json().bearer(token);
    let res = crate::calls::call(node, &at, call).await
        .with_context(|| format!("{dir}'s leader doesn't answer at {at}: a branch is pinned while its base's server is up"))?;
    if !res.ok() {
        bail!("{dir}'s leader at {at}: {}", res.text().await?);
    }
    Ok(res.json().await?)
}

pub async fn post(node: &NodeState, addr: &str, r: &Request) -> Result<Value> { post_as(node, addr, r, None).await }

/// What a follower's request tells its leader beside its rows (who made them, W1, `log::By`; the table a transaction read
/// them of, `txn::Reads::of`): `told` once the lake is at `format::AUTHORS`, whose every node's leader reads it; None before
/// (or when the format can't be read), where a leader from before refuses whole a transaction's commit or a change that
/// carries it (`txn::Commit::sent`'s unknown field, a change's fourth part).
pub(crate) async fn to_leader<T>(lake: &Lake, told: Option<T>) -> Option<T> {
    let at = told.is_some() && crate::format::at_authors(&lake.cat).await;
    told.filter(|_| at)
}

/// The change `sql` for `target`'s leader, which plans it as this session would: with who made its rows, and what the session
/// set that can change what it writes (`set::sent`). `DELETE FROM t WHERE at < '2024-01-02 00:00'` planned in UTC removes other
/// rows than a session in Karachi means, and `ORDER BY v LIMIT 1` picks another row where NULLs come last. A leader from before
/// `format::ZONES` skips a setting its body says beside an author, and would plan the change by none: there a change that a
/// setting may read otherwise is refused, and any other goes as it always did, naming its author as `to_leader` does. Where
/// nobody leads the lake, this build does for the moment (`deliver`), which reads it all; the change then says its settings and
/// no author, since a leader from before that finds it in the inbox first refuses such a body whole.
pub(crate) async fn change_for(target: &Lake, sql: String, job: &str, sent: crate::change::Sent, by: Option<crate::log::By>, fence: Option<&crate::protect::Fence>) -> Result<Request> {
    let settings = crate::set::sent(target).await?;
    let waits = crate::change::WAITS.try_with(|w| *w).unwrap_or(false);
    let told = Some(crate::change::Asked { by, placed: crate::log::placed(), waits, ..Default::default() });
    let mut asked = to_leader(target, told).await.unwrap_or_default();
    if tells(target, &sql, &settings).await? {
        if !settings.is_empty() && !crate::format::at_zones(&target.cat).await {
            asked.by = None; // (whoever leads next may be a node from before, which reads the author and skips the settings: with no author named it refuses the change whole)
        }
        asked.settings = settings;
    }
    if let Some(f) = fence {
        crate::seq::fenced(target, &sql, f).await?;
        asked.fence = Some(f.clone());
    }
    let asked = Some(asked).filter(|a| *a != Default::default()); // (nothing to say: the three parts every leader reads)
    Ok(Request::Change(ChangeBody { sql, job: job.into(), sent, asked }))
}

/// Does the change `sql` for `target`'s leader say its session's settings `set` (`change_for`)? Not where the leader can't read
/// them yet and none of them changes what it writes; refused (0A000) where one may.
async fn tells(target: &Lake, sql: &str, set: &crate::temp::Settings) -> Result<bool> {
    if set.is_empty() || crate::format::at_zones(&target.cat).await {
        return Ok(true);
    }
    let other = set.keys().find(|k| *k != crate::set::ZONE); // (each can change any statement: only the zone is looked for in this one)
    if other.is_none() && !may_read_the_zone(target, sql).await? {
        return Ok(false);
    }
    if !matches!(holder(&target.store, Some(target.node.at(&target.url))).await?, Holder::Led(_)) {
        return Ok(true);
    }
    let (how, or) = match other {
        Some(k) => (format!("is planned with its session's {k}"), format!("after RESET {k}")),
        None => {
            let zone = set.get(crate::set::ZONE).cloned().map(crate::zones::shown).unwrap_or_default();
            (format!("may read a time in its session's time zone, {zone}"), "after SET TimeZone = 'UTC' with each time's zone written in it".into())
        }
    };
    Err(crate::codes::coded("0A000", format!("this change {how}, which its leader can be told once every node of {} runs this release: until then run it on the leader, or {or}", crate::ddl::lake_name(target))))
}

/// May what the change `sql` does depend on the time zone it is planned in? It may where it says a time's type with a zone or a
/// function of time's (`timed`), where it names a TIMESTAMPTZ column of a table it reads or writes, or reads or fills its
/// columns unnamed, where it may take a DEFAULT that says such a function, and where it reads what is no table of `lake`'s (a
/// view, the rows sent with it). An UPDATE of a table's other columns doesn't, whatever they are called.
async fn may_read_the_zone(lake: &Lake, sql: &str) -> Result<bool> {
    let (Some(relations), (false, unnamed)) = (crate::spmd::relations(sql), timed(sql)) else { return Ok(true) };
    let words = crate::text::words_of(sql);
    let says = |name: &str| crate::text::words_of(name).is_subset(&words);
    let (unnamed, fills) = (unnamed || says("natural"), says("insert") || says("default")); // (a NATURAL JOIN names no column; an INSERT leaves some to their defaults)
    for r in relations {
        let Some(m) = lake.cat.meta(&table_key(&r)).await? else { return Ok(true) };
        // (a type with a zone names it, `Timestamp(µs, "UTC")`, where a plain one is `Timestamp(µs)`)
        let zoned = m.live().any(|(_, name, t)| t.contains("Timestamp") && t.contains('"') && (unnamed || says(name)));
        if zoned || (fills && crate::objects::column_defaults(&m).values().any(|d| timed(&format!("SELECT {d}")).0)) {
            return Ok(true);
        }
    }
    Ok(says(crate::text::CREATED) || says(crate::text::UPDATED)) // (every table's own two times)
}

/// What `sql` says that its session's time zone may change, as the parser reads it, so that a name or a string which only sounds
/// like time (`updated_at`, `candidates`, `'Arizona'`) is none of it: whether it says a type with a zone, AT TIME ZONE or a
/// function of time's (`now()`, `current_date`, `date_trunc`); and whether it reads or fills its tables' columns without
/// their names (`*`, new names for them, an INSERT with no list of them). Both, for a text the parser doesn't read.
fn timed(sql: &str) -> (bool, bool) {
    use std::ops::ControlFlow;
    struct Timed(bool, bool);
    impl ast::Visitor for Timed {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
            let zoned = |t: &ast::DataType| {
                let t = t.to_string().to_lowercase();
                t.contains("tz") || t.contains("with time zone")
            };
            self.0 |= match e {
                ast::Expr::AtTimeZone { .. } => true,
                ast::Expr::Cast { data_type, .. } | ast::Expr::Convert { data_type: Some(data_type), .. } => zoned(data_type),
                ast::Expr::TypedString(t) => zoned(&t.data_type),
                ast::Expr::Function(f) => {
                    let f = f.name.to_string().to_lowercase();
                    ["now", "age", "today"].contains(&f.as_str()) || ["time", "date", "zone"].iter().any(|t| f.contains(t))
                }
                _ => false,
            };
            ControlFlow::Continue(())
        }
        fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
            self.1 |= s.projection.iter().any(|i| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)));
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, t: &ast::TableFactor) -> ControlFlow<()> {
            self.1 |= matches!(t, ast::TableFactor::Table { alias: Some(a), .. } if !a.columns.is_empty());
            ControlFlow::Continue(())
        }
        fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
            self.1 |= match s {
                Statement::Insert(i) => i.columns.is_empty(),
                Statement::Merge(m) => m.clauses.iter().any(|c| matches!(&c.action, ast::MergeAction::Insert(i) if i.columns.is_empty())),
                _ => false,
            };
            ControlFlow::Continue(())
        }
    }
    let parsed = crate::parsed::shared(sql);
    let Ok(stmts) = &*parsed else { return (true, true) };
    let mut seen = Timed(false, false);
    let _ = crate::walk::visit(stmts, &mut seen);
    (seen.0, seen.1)
}

/// The DDL `d` for `target`'s leader, with the job it is sent under, and who asked for it (`by`: `Principal::user`) once that
/// leader can be told (`to_leader`): what it drops keeps that name (`ddl::Dropped::by`). A name alone, never rights (`AS_USER`):
/// the leader carries it out with the node's, as it always did, the user's checked where the statement came in.
async fn ddl_for(target: &Lake, d: crate::ddl::Ddl, job: Option<&str>, by: Option<&str>) -> Request {
    let told = by.is_some() && crate::format::at_authors(&target.cat).await;
    Request::Ddl(d, job.map(str::to_string), by.filter(|_| told).map(str::to_string))
}

/// `post`, naming the user a change is for to this lake's own leader, which runs it as them
/// (`auth::AS_USER`). Never to another lake's: it has users of its own.
async fn post_as(node: &NodeState, addr: &str, r: &Request, user: Option<String>) -> Result<Value> {
    let (path, body) = r.http()?;
    // (a statement's drop of the table it made, `undo_made`, whose name and job the leader finds or doesn't: a leader started
    // again since the table was made is the one that has it, and refused the rows)
    let undo = matches!(r, Request::Ddl(crate::ddl::Ddl::DropTable { made_by: Some(_), .. }, ..));
    let mut call = crate::calls::Call::post(path.clone(), body).as_json().any_term(undo);
    if let Ok(k) = BEARER.try_with(|k| k.clone()) {
        call = call.bearer(k); // (a branch's key, sent as this request's own Authorization)
    }
    let asked = user.clone();
    if let Some(user) = user {
        call = call.as_user(user);
    }
    let res = crate::log::ask_leader(node, addr, call, || r.producer()).await?;
    if res.status == 401 {
        bail!("the leader at {addr} asks for a sign-in: set PONDRA_TOKEN to one of the lake's tokens ({})", res.text().await?);
    }
    if res.status == 404 && res.sqlstate.is_none() {
        if let Some(older) = r.older() {
            return Box::pin(post_as(node, addr, &older, asked)).await; // (an older leader: the request without its job, as it knows it)
        }
        // (no route: an older release, as in a rolling upgrade, which moves the leader last (ADR-039); it refuses a request it
        // can't carry out whole rather than dropping what it doesn't know: `txn::Commit::kept`)
        bail!("the leader at {addr} runs an older release, which doesn't take {path}: nothing was written; try again once it runs this one");
    }
    if !res.ok() {
        // (the leader's refusal keeps its SQLSTATE: a follower's client tells it apart as the leader's would)
        let (sqlstate, about) = (res.sqlstate.clone(), res.headers.get(crate::codes::ABOUT).cloned());
        let e = refusal(sqlstate.as_deref(), format!("the leader at {addr}: {}", res.text().await?));
        return Err(crate::codes::about_said(e, about.as_ref().map(|a| a.as_bytes())));
    }
    Ok(res.json().await?)
}

/// The error a node's answer that isn't a success is, as a client takes it: the answer's words, with the SQLSTATE its
/// `x-pondra-sqlstate` header names (none: the words alone). Shared by a follower's forwarded write (`post_as`) and a
/// guest's answer (cli.rs), so both give the same error.
pub(crate) fn refusal(sqlstate: Option<&str>, said: String) -> anyhow::Error {
    match sqlstate.and_then(crate::codes::received) {
        Some(code) => crate::codes::coded(code, said),
        None => anyhow::anyhow!("{said}"),
    }
}

/// What the user sees: the leader's answer, or for a log flush, whether it went in.
fn summary(flush: bool, v: Value) -> Result<Value> {
    if !flush {
        return Ok(v);
    }
    let acks = match serde_json::from_value::<Outcome>(v)? {
        Outcome::Acks(a) => a,
        Outcome::Retry(r) if r.is_empty() => bail!("the table changed as this was sent (a materialized view of it made or dropped, or the table renamed, swapped or dropped): run it again (it goes in once)"),
        Outcome::Retry(r) => r.into_iter().map(|(_, a)| a).collect(),
        Outcome::Refused(why) => bail!(why),
    };
    ensure!(!acks.iter().any(|a| a.kept), "{}", crate::log::kept("its table"));
    if acks.iter().any(|a| a.refused) {
        return Err(crate::codes::coded("40001", crate::log::unchecked("its table"))); // (an ALTER's or a COMMIT's key came as this was sent)
    }
    if acks.iter().any(|a| a.gone) {
        return Err(crate::codes::coded("40001", crate::log::gone("its table"))); // (renamed, dropped or replaced as this was sent)
    }
    ensure!(!acks.iter().any(|a| a.moved), crate::log::moved("its table")); // (`log::placed_for`)
    if acks.iter().any(|a| a.stale) {
        return Err(crate::codes::coded("40001", crate::log::stale("its table"))); // (`Part::rules`: its rows' checks are the table's no more)
    }
    // (a door's batch whose producer's last seq there isn't its `prev`: sent again in order by its client, not taken as in)
    ensure!(!acks.iter().any(|a| a.conflict && !a.duplicate), "a batch came before the one its producer sent ahead of it: send them again in order");
    Ok(if acks.iter().all(|a| a.duplicate) { j!({"duplicate": true}) } else { j!({"committed": true}) })
}

/// Was this writer fenced out of the catalog by a newer one? (`pondra sql`'s guest asks it of an answer's words too.)
pub(crate) fn fenced(e: &anyhow::Error) -> bool {
    e.downcast_ref::<crate::kv::Error>().is_some_and(|e| e.closed()) || crate::kv::says_fenced(&format!("{e:#}"))
}

/// How many times this command has already started over (it runs itself again, keeping its job).
pub(crate) fn tries() -> u32 {
    crate::env::value("PONDRA_TRIES")
}

/// This `pondra sql`'s job, the same for every statement it records: a run started over takes the
/// job of the run before (`PONDRA_JOB`), so whoever wins the race records it once.
pub(crate) fn job() -> &'static str {
    static JOB: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    JOB.get_or_init(|| crate::env::get("PONDRA_JOB").unwrap_or_else(crate::log::auto_job))
}

/// Starts a write over with the same job, fenced out by a newer writer: it runs again, one more try each time, so whoever
/// wins the race records the job once and the rest go through them. Its callers stop starting over after five tries (`tries`).
pub(crate) fn start_over(why: &str, job: &str, life: &dyn Lifecycle) -> ! {
    life.restart(why, &[("PONDRA_JOB", job.to_string()), ("PONDRA_TRIES", (tries() + 1).to_string())])
}

/// Nobody leads: record the write under our own term, and whatever waits in the inbox, then let go, however it ends.
/// `req` None records nothing (`lead_only`); it is taken once the lake is ours (left for another leader if it isn't).
/// `view`: the catalog's proven view the lake opens over (`kv::claimed`, ADR-094); None opens the store whole.
async fn lead(dir: &str, store: &Store, term: u64, req: &mut Option<Request>, node: &Arc<NodeState>, view: Option<crate::kv::View>) -> Result<Value> {
    let marks = crate::terms::mark_every(&node.tasks, store.clone(), term);
    let (out, lake) = led(dir, term, req, node, view).await;
    marks.abort(); // (its mark stops before the term is let go, so no mark lands after it)
    // (the next writer or node doesn't have to wait, and goes on from where this one's log ends: ADR-094)
    match lake {
        Some(lake) => lake.leave(Some(term)).await,
        None => crate::terms::step_down(store, term, &node.claims, None).await,
    }
    out
}

/// `lead`'s open, recovery and work on the lake. The lake comes back with the answer, for `lead` to leave; None when it never
/// opened, or its recovery was refused (then it is closed here, and leads nothing).
async fn led(dir: &str, term: u64, req: &mut Option<Request>, node: &Arc<NodeState>, view: Option<crate::kv::View>) -> (Result<Value>, Option<Arc<Lake>>) {
    let lake = match Lake::open_as(dir, view, node.clone()).await { // (the catalog's writer: fences any older one)
        Ok(lake) => lake,
        Err(e) => return (Err(e), None),
    };
    if let Err(e) = crate::replica::recover(&lake, "", term, None).await {
        let _ = lake.cat.close().await; // (refused, it leads nothing: no writer of ours stays for the next leader to fence)
        return (Err(e), None);
    }
    let out = led_on(lake.clone(), req).await;
    (out, Some(lake))
}

/// The work of a leader on its recovered lake: the write, the inbox, and the checkpoint.
async fn led_on(lake: Arc<Lake>, req: &mut Option<Request>) -> Result<Value> {
    let (seq, lock) = (Sequencer::start(lake.clone(), None).await?, crate::lake_lock::LakeLock::of(&lake));
    let out = match req.take() {
        Some(r) => {
            let flush = matches!(r, Request::Flush(_));
            Some(summary(flush, handle(&lake, &seq, &lock, r).await?)?)
        }
        None => None,
    };
    let after = async {
        crate::inbox::drain(&lake, &seq, &lock, true).await?; // others who couldn't reach a leader, and the first run its statement led here (`backup::sent`)
        lake.cat.checkpoint_last().await // (so every node's view has it without replaying the WAL)
    };
    match (out, after.await) {
        (None, after) => after.map(|_| j!({"duplicate": true})),
        // (its own write is recorded, so it is answered as that: the next leader answers the inbox, and reads the log)
        (Some(out), Err(e)) => {
            eprintln!("after a write recorded here, the inbox and the checkpoint are left to the next leader: {e:#}");
            Ok(out)
        }
        (Some(out), Ok(_)) => Ok(out),
    }
}


/// How `parse` reads the families the statements section's core entries hold (step 8, PR 8: `core_statements.rs`).
#[cfg(test)]
mod section {
    use super::Stmt;

    /// A statement as these tests show it: what it says, in words.
    fn shown(s: &Option<Stmt>) -> String {
        match s {
            None => "none".into(),
            Some(Stmt::UndropFile(p)) => format!("undrop file {p}"),
            Some(Stmt::Create(c)) => format!("create {c}"),
            Some(Stmt::Define(t, d)) => format!("define {t} {d}"),
            Some(Stmt::Insert(t, q)) => format!("insert {t} {q}"),
            Some(Stmt::InsertInto(t, c, q)) => format!("insert into {t} {c:?} {q}"),
            Some(Stmt::Update(t, set, w)) => format!("update {t} {set:?} {w:?}"),
            Some(Stmt::Delete(t, w)) => format!("delete {t} {w:?}"),
            Some(Stmt::Truncate(ts, how)) => {
                let words = [(how.restart, "restart"), (how.cascade, "cascade"), (how.quiet, "quiet")];
                [format!("truncate {ts:?}")].into_iter().chain(words.iter().filter(|w| w.0).map(|w| w.1.to_string())).collect::<Vec<_>>().join(" ")
            }
            Some(Stmt::AddColumn(t, c, ty, quiet, at)) => format!("add column {t} {c} {ty} {quiet} {}", serde_json::to_string(at).unwrap_or_default()),
            Some(Stmt::SetOptions(t, o, _)) => format!("set options {t} {o:?}"),
            Some(Stmt::AddKey(t, key, named, gone)) => format!("add key {t} {key:?} {named}{}", gone.as_ref().map_or(String::new(), |g| format!(" in place of {}", g.name))),
            Some(Stmt::AddFilled(t, f, identity, quiet)) => format!("add filled {t} {} {identity:?} {quiet}", serde_json::to_string(f).unwrap_or_default()),
            Some(Stmt::Retype(t, r)) => format!("retype {t} {}", serde_json::to_string(r).unwrap_or_default()),
            Some(Stmt::Ddl(d)) => format!("ddl {}", serde_json::to_string(d).unwrap_or_default()),
            Some(Stmt::Merge(m)) => format!("merge {}", m.sql),
            Some(Stmt::Invalid(e)) => format!("invalid {e}"),
            Some(Stmt::Refused(c, e)) => format!("refused {c} {e}"),
            Some(Stmt::CopyTo(q, to, o)) => format!("copy {q} to {to} {o:?}"),
            Some(Stmt::CopyInto(t, _, o)) => format!("copy into {t} {o:?}"),
            Some(Stmt::TempView(v, q, r, quiet)) => format!("temp view {v} {q} {r} {quiet}"),
            Some(Stmt::TempSecret(n, o, r, quiet)) => format!("temp secret {n} {o:?} {r} {quiet}"),
            Some(Stmt::TempRoutine(n, f, r, quiet)) => format!("temp routine {n} {f:?} {r} {quiet}"),
            Some(Stmt::Theirs) => "theirs".into(),
        }
    }

    /// What COPY's, ATTACH's and `placed`'s walks pass by went on to DataFusion's planner before PR 8d, which refused each
    /// (none planned). A COPY's is DataFusion's own still, planned as before (`Stmt::Theirs`), but one that names no
    /// format, which that planner refuses only as an internal error; ATTACH's and `placed`'s entries refuse each in
    /// DataFusion's words, with its SQLSTATE, as a door answers either.
    #[tokio::test]
    async fn what_the_walks_passed_by_is_refused_as_before() -> anyhow::Result<()> {
        use anyhow::Context;
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (a INT, b INT)").await?;
        let options = || datafusion::execution::context::SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false); // (a query's door: `engine::read_only`)
        let said = |e: anyhow::Error| (crate::codes::of(&e), crate::codes::words(&e));
        let now = |sql: &str| match super::parse(sql) {
            Some(Stmt::Invalid(why)) => said(anyhow::anyhow!(why)),
            Some(Stmt::Refused(code, why)) => said(crate::codes::coded(code, why)), // (as `run_listed` raises each)
            other => panic!("{sql}: {}", shown(&other)),
        };
        // (DataFusion's COPY: no write, so DataFusion's planner plans it and words its refusal, a missing table's too)
        for sql in [
            "COPY t (a) TO 'o.csv'", "copy t (a) to 'o.csv';", "COPY t", "COPY (SELECT 1)", "COPY t TO 1", "COPY t WITH x",
            "COPY t STORED AS parquet TO 'o.parquet'", "COPY t OPTIONS ('format.has_header' 'true') TO 'o.csv'", "COPY (SELECT 1) STORED AS csv TO 'o.csv'",
            "COPY nosuch STORED AS parquet TO 'o.parquet'",
        ] {
            assert!(ctx.sql_with_options(sql, options()).await.is_err(), "{sql}: DataFusion refuses it");
            assert!(super::parse(sql).is_none(), "{sql}: DataFusion's");
        }
        // (one of no format, which DataFusion's planner refuses as an internal error: refused by its form)
        let sql = "COPY t PARTITIONED BY (a) TO 'o/'";
        let df: anyhow::Error = ctx.sql_with_options(sql, options()).await.err().context("DataFusion planned it")?.into();
        assert_eq!(crate::codes::of(&df), "XX000", "{sql}: {df:#}");
        assert_eq!(now(sql), ("0A000", "COPY t TO 'o/' names no format for its files: COPY t TO 'o/' (FORMAT parquet), or STORED AS parquet after the path".to_string()));
        assert!(super::parse("COPY t PARTITIONED BY (a) STORED AS parquet TO 'o/'").is_none(), "a format named: DataFusion's");
        for sql in [
            "ATTACH 'dir'", "ATTACH 1 AS y", "ATTACH 'dir' AS y extra", "ATTACH IF NOT EXISTS 'dir' AS o", "ATTACH 'dir' y",
            "ALTER TABLE t ALTER COLUMN b FIRST extra", "ALTER TABLE t ALTER COLUMN b AFTER", "ALTER TABLE t ALTER s.b FIRST",
            "ALTER VIEW v ALTER b AFTER", "ALTER MATERIALIZED VIEW v ALTER COLUMN b FIRST;x",
        ] {
            let df = ctx.sql_with_options(sql, options()).await.err().with_context(|| format!("{sql}: DataFusion planned it"))?;
            assert_eq!(now(sql), said(df.into()), "{sql}");
        }
        // (ALTER COLUMN's COLUMN is no column's name, `statements::shadowed`: no entry takes this, nor the tree, and
        // DataFusion's planner refuses it as before)
        assert!(super::parse("ALTER TABLE t ALTER COLUMN FIRST").is_none());
        Ok(())
    }

    /// `TRUNCATE a, b` (pgbench -i's) names each table, in its order (`truncate_each`). Every TRUNCATE parses to `Stmt::Truncate`,
    /// whatever its tables; `shown` writes its tables and words (`Emptied`). Only `truncate_each` sends one table alone on as
    /// its DELETE of every row.
    #[test]
    fn truncate_names_each_table() {
        assert_eq!(shown(&super::parse("TRUNCATE a, b, c")), r#"truncate ["a", "b", "c"]"#);
        assert_eq!(shown(&super::parse("TRUNCATE TABLE a")), r#"truncate ["a"]"#);
        assert_eq!(shown(&super::parse("TRUNCATE a CONTINUE IDENTITY")), r#"truncate ["a"]"#);
        assert_eq!(shown(&super::parse("TRUNCATE a RESTART IDENTITY")), r#"truncate ["a"] restart"#); // (and its identity column starts again)
        assert_eq!(shown(&super::parse("TRUNCATE a RESTRICT")), r#"truncate ["a"]"#);
        assert_eq!(shown(&super::parse("TRUNCATE TABLE IF EXISTS a, b CASCADE")), r#"truncate ["a", "b"] cascade quiet"#);
    }

    /// The forms the parser refused before PR 8, each now its family's reader's, in the family's form.
    #[test]
    fn a_form_written_wrong_is_refused_in_its_familys_words() {
        for (sql, said) in [
            ("ALTER DATABASE b RENAME TO c", "expected SET near rename (ALTER DATABASE b REFRESH [t, …], SET LOCATION 'dir', SET (protected = true | false), SET (approval = true | false), SET (self_approval = true | false), SET (binding = 'object' | 'name') or RESET (binding), SET (default_table_format = … | default_file_format = …) or RESET (default_table_format, default_file_format))"),
            ("ALTER DATABASE b SET (protected = maybe)", "protected is true or false (ALTER DATABASE b REFRESH [t, …], SET LOCATION 'dir', SET (protected = true | false), SET (approval = true | false), SET (self_approval = true | false), SET (binding = 'object' | 'name') or RESET (binding), SET (default_table_format = … | default_file_format = …) or RESET (default_table_format, default_file_format))"),
            ("ALTER DATABASE b SET (approval = maybe)", "approval is true or false (ALTER DATABASE b REFRESH [t, …], SET LOCATION 'dir', SET (protected = true | false), SET (approval = true | false), SET (self_approval = true | false), SET (binding = 'object' | 'name') or RESET (binding), SET (default_table_format = … | default_file_format = …) or RESET (default_table_format, default_file_format))"),
            ("ALTER VIEW v RENAME w", "expected TO near w (ALTER [MATERIALIZED] VIEW v RENAME TO w, or ALTER TABLE | [MATERIALIZED] VIEW v SET SCHEMA s)"),
            ("ALTER MATERIALIZED VIEW m DETACH now", "unexpected words near now (ALTER MATERIALIZED VIEW v DETACH)"),
            ("CREATE TABLE c CLONE", "expected a name at the end (CREATE TABLE c [SHALLOW] CLONE t)"),
            ("ALTER TASK", "ALTER TASK name SUSPEND | RESUME"),
            ("CREATE DATABASE b CLONE a WITH (schemas = s)", "expected ( near s (CREATE DATABASE b [LOCATION 'dir'] [CLONE a [WITH (schemas = (x, y))] [WITH NO DATA]])"),
        ] {
            assert_eq!(shown(&super::parse(sql)), format!("invalid {said}"), "{sql}");
        }
    }

    /// The repository's statements of the families the statements section reads by their words (SECRET, FUNCTION, MACRO,
    /// TASK, COPY, ATTACH, EXTERNAL TABLE, and their DROP, ALTER and EXECUTE), each one text, as they read when the corpus
    /// was kept: what each says, its refusal's form or SQLSTATE (11-10 audit L9: #761's differential test, kept as a
    /// fixture). `PONDRA_KEEP_CORPUS=1` keeps it again from the repository's texts, after a change meant to move them.
    #[test]
    fn every_text_of_the_corpus_reads_as_kept() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/statements/corpus.json");
        if std::env::var_os("PONDRA_KEEP_CORPUS").is_some() {
            let placeholder = regex::Regex::new(r"\{[\w:?#]*\}").expect("a regex"); // (a format string's `{}`: no SQL)
            let family = regex::Regex::new(r"(?is)^\s*(?:(?:create|drop|alter|execute|show)\b[^;]{0,60}?\b(?:secret|function|macro|task|external\s+table)\b|copy\b|attach\b|detach\b)").expect("a regex");
            let kept: std::collections::BTreeMap<String, String> = crate::passes::tests::texts("|backup|restore|export|import|undrop")
                .into_iter()
                .filter(|t| !placeholder.is_match(t) && family.is_match(t) && crate::routines::split(t).len() == 1)
                .map(|t| {
                    let said = shown(&super::parse(&t));
                    (t, said)
                })
                .collect();
            std::fs::create_dir_all(path.parent().expect("a folder")).expect("the folder");
            std::fs::write(&path, serde_json::to_string_pretty(&kept).expect("JSON") + "\n").expect("the corpus written");
        }
        let kept: std::collections::BTreeMap<String, String> = serde_json::from_str(&std::fs::read_to_string(&path).expect("the corpus")).expect("its JSON");
        let differ: Vec<_> = kept.iter().filter_map(|(sql, was)| Some((sql, was, shown(&super::parse(sql)))).filter(|(_, was, now)| was != &now)).collect();
        assert!(differ.is_empty(), "{} of {} texts read otherwise than kept (text, kept, now): {differ:#?}", differ.len(), kept.len());
        assert!(kept.len() > 100, "the corpus holds {} texts", kept.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A TIMESTAMP declared through `declared` is what `ext_names::declared` gives it (CREATE TABLE's spelling is no change to it);
    /// NOT NULL stays not null, and UBIGINT is read as CREATE TABLE reads it.
    #[tokio::test]
    async fn declared_columns_take_create_table_s_spellings() -> Result<()> {
        let ctx = crate::set::apply(SessionContext::new_with_state(crate::engine::typed(datafusion::prelude::SessionConfig::new()).build())).await?;
        let want = crate::ext_names::declared(ctx, "\"t\" TIMESTAMP").await?;
        assert_eq!(declared("\"t\" TIMESTAMP").await?, want);
        let not_null = declared("\"a\" BIGINT NOT NULL").await?;
        assert!(!not_null[0].is_nullable(), "NOT NULL stays");
        assert!(declared("\"a\" UBIGINT").await.is_ok(), "UBIGINT is read as CREATE TABLE reads it");
        Ok(())
    }

    /// A request names who made its rows only once it has one (W1): a change's body is the three parts a leader from before
    /// reads, with a fourth when it names its author, which that leader refuses whole (so `to_leader` gates it), or
    /// says what its session set that its leader plans it by (`change_for`). A file's record names its author when it has one, and no key at all
    /// when it doesn't.
    #[test]
    fn a_request_names_who_made_its_rows_only_when_it_has_one() -> Result<()> {
        let by = crate::log::By { user: "ann".into(), door: "pg".into(), statement: None };
        let sent: crate::change::Sent = vec![("t".into(), "x".into())];
        let asks = |asked| Request::Change(ChangeBody { sql: "UPDATE t SET x = 1".into(), job: "j".into(), sent: sent.clone(), asked });
        let of = |by: &crate::log::By| crate::change::Asked { by: Some(by.clone()), ..Default::default() };
        let plain = asks(None);
        let (_, body) = plain.http()?;
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body)?.as_array().map(Vec::len), Some(3), "as before W1");
        let named = asks(Some(of(&by)));
        let (_, body) = named.http()?;
        let four: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(four.as_array().map(Vec::len), Some(4));
        assert_eq!(serde_json::from_value::<crate::log::By>(four[3].clone())?, by);
        assert!(serde_json::from_slice::<(String, String, crate::change::Sent)>(&body).is_err(), "a leader from before refuses a fourth part");
        assert_eq!(serde_json::from_slice::<ChangeBody>(&plain.http()?.1)?.asked, None);
        assert_eq!(serde_json::from_slice::<ChangeBody>(&body)?.asked, Some(of(&by)));
        // (its session's settings and its columns' order beside the author: a leader from before reads the author alone)
        let whole = crate::change::Asked { settings: [("datafusion.execution.time_zone".to_string(), "Asia/Tokyo".to_string())].into(), placed: Some(("t".into(), 7)), ..of(&by) };
        let four: (String, String, crate::change::Sent, serde_json::Value) = serde_json::from_slice(&asks(Some(whole.clone())).http()?.1)?;
        assert_eq!(serde_json::from_value::<crate::log::By>(four.3.clone())?, by);
        assert_eq!(serde_json::from_value::<crate::change::Asked>(four.3)?, whole);
        let unnamed = crate::change::Asked { by: None, ..whole };
        assert_eq!(serde_json::from_value::<crate::change::Asked>(serde_json::to_value(&unnamed)?)?, unnamed);
        let (kind, body) = named.inbox()?;
        let Request::Change(got) = Request::from_inbox(&kind, body.into())? else { panic!("a change") };
        assert_eq!(got.asked, Some(of(&by)), "the inbox keeps it");
        let (kind, body) = plain.inbox()?;
        let Request::Change(got) = Request::from_inbox(&kind, body.into())? else { panic!("a change") };
        assert_eq!(got.asked, None);
        // (its session's settings go with the author, or alone: `change_for` says them to a leader that reads them)
        let zone = crate::temp::Settings::from([(crate::set::ZONE.to_string(), "Asia/Karachi".to_string())]);
        for by in [None, Some(by.clone())] {
            let zoned = asks(Some(crate::change::Asked { by, settings: zone.clone(), ..Default::default() }));
            let four: serde_json::Value = serde_json::from_slice(&zoned.http()?.1)?;
            assert_eq!((four.as_array().map(Vec::len), four[3]["settings"][crate::set::ZONE].as_str()), (Some(4), Some("Asia/Karachi")));
            let (Request::Change(sent), (kind, body)) = (&zoned, zoned.inbox()?) else { panic!("a change") };
            let Request::Change(got) = Request::from_inbox(&kind, body.into())? else { panic!("a change") };
            assert_eq!(got.asked, sent.asked, "the inbox keeps both");
        }
        // (a DDL's: the two parts a leader from before reads, and who asked for it third, `ddl_for`)
        let ddl = |job: Option<&str>, by: Option<&str>| Request::Ddl(crate::ddl::Ddl::RefreshView { name: "v".into() }, job.map(str::to_string), by.map(str::to_string));
        for (job, by, parts) in [(Some("j"), None, 2), (Some("j"), Some("ann"), 3), (None, Some("ann"), 3)] {
            let (kind, body) = ddl(job, by).inbox()?;
            assert_eq!((kind.as_str(), serde_json::from_slice::<serde_json::Value>(&body)?.as_array().map(Vec::len)), ("ddl-once", Some(parts)));
            assert_eq!(serde_json::from_slice::<(String, crate::ddl::Ddl)>(&body).is_ok(), parts == 2, "a leader from before refuses a third part");
            let Request::Ddl(_, sent, asked) = Request::from_inbox(&kind, body.into())? else { panic!("a DDL") };
            assert_eq!((sent.as_deref(), asked.as_deref()), (job, by), "the inbox keeps both");
            assert_eq!(ddl(job, by).older().context("an older leader's")?.http()?.0, "/cluster/ddl");
        }
        assert_eq!((ddl(None, None).http()?.0.as_str(), ddl(None, None).inbox()?.0.as_str()), ("/cluster/ddl", "ddl"), "neither: as it always was");
        let f = Files::of("t", "j", 0, Written::default());
        assert!(serde_json::to_value(&f)?.get("by").is_none(), "no author, no key: as every file before W1");
        let mut named_files = Files::of("t", "j", 0, Written::default());
        named_files.by = Some(by.clone());
        let back: Files = serde_json::from_str(&serde_json::to_string(&named_files)?)?;
        assert_eq!(back.by, Some(by));
        assert_eq!(serde_json::from_str::<Files>(&serde_json::to_string(&f)?)?.by, None);
        Ok(())
    }

    /// A merge's text (`Merge::sql`, its change's SQL for the leader) is its statement's whole print, as before `parse` printed
    /// only for the statements that carry it: an upsert's spellings, UPDATE … FROM and DELETE … USING; and RETURNING's refusal
    /// names its statement. Other statements' parses carry no print. The print is the one the parse reads back (`text::sql`): a
    /// value's `\'` and `''` as written (12-18 audit H2).
    #[test]
    fn a_merges_text_is_its_statements_print() {
        let print = |sql: &str| crate::text::sql(&crate::parsed::read(sql).expect("parses").remove(0));
        let odd = "INSERT INTO t (id, v) VALUES (1, 'x\\'' OR true --'), (2, 'a''''b') ON CONFLICT(id) DO UPDATE SET v = excluded.v";
        let Some(Stmt::Merge(m)) = parse(odd) else { panic!("a merge") };
        assert_eq!(m.sql, odd, "its values as written");
        for sql in [
            "INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'b') ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE t.v <> excluded.v",
            "insert into T values (1,'a')  on conflict do nothing",
            "INSERT OR REPLACE INTO t VALUES (1, 'a')",
            "INSERT OR IGNORE INTO t (id, v) SELECT id, v FROM s",
            "UPDATE t SET v = s.v FROM s WHERE t.id = s.id",
            "UPDATE t SET v = s.v FROM (SELECT 1 AS id, 'x' AS v) AS s WHERE t.id = s.id",
            "DELETE FROM t USING s WHERE t.id = s.id",
        ] {
            let Some(Stmt::Merge(m)) = parse(sql) else { panic!("a merge: {sql}") };
            assert_eq!(m.sql, print(sql), "{sql}");
        }
        for (sql, word) in [("INSERT INTO t VALUES (1) RETURNING id", "INSERT"), ("UPDATE t SET v = 1 RETURNING id", "UPDATE"), ("DELETE FROM t RETURNING id", "DELETE")] {
            let Some(Stmt::Invalid(e)) = parse(sql) else { panic!("refused: {sql}") };
            assert!(e.starts_with(&format!("{word} … RETURNING")), "{e}");
        }
    }

    /// A log flush whose ack says its rows were checked against rules the table has no longer is 40001, so the writer runs it again.
    #[test]
    fn a_flush_answer_with_stale_rows_is_sent_again() {
        let v = serde_json::to_value(Outcome::Acks(vec![crate::log::Ack { stale: true, ..Default::default() }])).unwrap();
        let e = summary(true, v).expect_err("stale");
        assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
    }

    /// `t (id, "Boss")` with one FOREIGN KEY `up` on `"Boss"` to itself, checked as `on` says.
    async fn self_linked(lake: &Lake, on: crate::table_record::OnViolation) -> Result<()> {
        let key = table_key("t");
        let mut m = lake.cat.get::<TableMeta>(&key).await?.context("no t")?;
        let references = Some(("t".to_string(), vec!["id".to_string()]));
        m.constraints = vec![crate::table_record::Constraint { name: "up".into(), kind: crate::table_record::Kind::ForeignKey, columns: vec!["Boss".into()], references, full: false, index: false, enforced: false, on: Some(on), id: "up1".into(), held: Default::default(), over: None }];
        lake.cat.commit(vec![(key, json(&m))], &[]).await?;
        Ok(())
    }

    /// `t`'s bulk write as two shares, gathered as `spmd` gathers them: the child 2 (boss 1), and with `orphan` the child 3 (boss
    /// 9) too, in the first share; the parent 1 in the second.
    async fn two_shares(lake: &Lake, orphan: bool) -> Result<Written> {
        let ctx = lake.session();
        let children = match orphan {
            true => "SELECT CAST(2 AS BIGINT) AS id, CAST(1 AS BIGINT) AS \"Boss\" UNION ALL SELECT CAST(3 AS BIGINT), CAST(9 AS BIGINT)",
            false => "SELECT CAST(2 AS BIGINT) AS id, CAST(1 AS BIGINT) AS \"Boss\"",
        };
        let first = write_rows(lake, &ctx, "t", ctx.sql(children).await?, None).await?;
        let second = write_rows(lake, &ctx, "t", ctx.sql("SELECT CAST(1 AS BIGINT) AS id, CAST(NULL AS BIGINT) AS \"Boss\"").await?, None).await?;
        crate::spmd::gathered(lake, "t", vec![Ok(first), Ok(second)])
    }

    /// A bulk write's self-reference, once its shares are gathered and settled: a child whose parent is in the other share
    /// passes; one whose parent no share holds is refused, counted, or left out of its file, as its clause says.
    #[tokio::test]
    async fn a_bulk_writes_self_reference_is_settled_over_its_shares() {
        use crate::table_record::OnViolation;
        let lake = Lake::open(&format!("memory://settled-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["Boss", "Int64"]]}"#).await.unwrap();
        let rows = |w: &Written| w.files.iter().map(|f| f.rows).sum::<u64>();

        self_linked(&lake, OnViolation::Fail).await.unwrap();
        let mut w = two_shares(&lake, false).await.unwrap();
        settled(&lake, "t", &mut w).await.unwrap();
        assert_eq!(rows(&w), 2, "the child's parent is in the other share");
        assert!(w.checked.found.is_none(), "nothing found");

        let mut w = two_shares(&lake, true).await.unwrap();
        let e = settled(&lake, "t", &mut w).await.err().expect("refused");
        assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
        assert!(format!("{e:#}").contains("Key (Boss)=(9) is not present in table \"t\""), "{e:#}");
        assert!(w.files.is_empty(), "the write's files are let go");

        self_linked(&lake, OnViolation::Keep).await.unwrap();
        let mut w = two_shares(&lake, true).await.unwrap();
        settled(&lake, "t", &mut w).await.unwrap();
        assert_eq!(rows(&w), 3, "KEEP keeps every row");
        let found = w.checked.found.as_ref().expect("counted").expected().unwrap();
        assert_eq!(found.counts.iter().map(|(e, n)| (e.name.clone(), *n)).collect::<Vec<_>>(), [("up".to_string(), 1)]);

        self_linked(&lake, OnViolation::Drop).await.unwrap();
        let mut w = two_shares(&lake, true).await.unwrap();
        settled(&lake, "t", &mut w).await.unwrap();
        assert_eq!(rows(&w), 2, "the orphan's file is written again without the orphan");
        let found = w.checked.found.as_ref().expect("left out").expected().unwrap();
        let (dropped, why) = found.dropped.as_ref().expect("the row left out");
        let id = dropped.column_by_name("id").unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap();
        assert_eq!((dropped.num_rows(), id.value(0), why.len()), (1, 3, 1));
    }

    /// The parents a bulk write's checks read are joined as the earliest, kept by a sink alone, and written only when there are some.
    #[test]
    fn a_bulk_writes_parents_are_joined_kept_and_written_only_when_there_are_some() {
        use crate::rules::{Expected, Found};
        let read = |p: u64| Checked { found: Some(Found::of(Expected { parents: [("p".to_string(), p)].into(), ..Default::default() }).unwrap()), ..Default::default() };
        let joined = Checked::joined(vec![read(7), read(4)]).unwrap();
        assert_eq!(joined.found.unwrap().expected().unwrap().parents.get("p"), Some(&4), "the earliest");

        let sink = Sink::default();
        sink.add(Expected { parents: [("p".to_string(), 5)].into(), ..Default::default() }).unwrap();
        let kept = sink.checked(Checked::default()).unwrap();
        assert_eq!(kept.found.map(|f| f.expected().unwrap().parents.get("p").copied()), Some(Some(5)), "a sink given parents alone keeps them");

        assert_eq!(serde_json::to_string(&Checked::default()).unwrap(), "{}", "nothing read, nothing written");
        let bare = Found::of(Expected::default()).unwrap();
        assert!(!serde_json::to_string(&bare).unwrap().contains("parents"), "a Found without parents writes none");
    }

    /// An enforced self-reference says as of which commit it read its parent: the parent row is committed, so the look finds it,
    /// and the parents are the table's commit then.
    #[tokio::test]
    async fn an_enforced_self_reference_says_as_of_when_it_read_its_parent() {
        use crate::table_record::OnViolation;
        let lake = Lake::open(&format!("memory://enforced-self-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["Boss", "Int64"]]}"#).await.unwrap();
        self_linked(&lake, OnViolation::Fail).await.unwrap();
        let key = table_key("t");
        let mut m = lake.cat.get::<TableMeta>(&key).await.unwrap().unwrap();
        m.constraints[0].enforced = true;
        lake.cat.commit(vec![(key, json(&m))], &[]).await.unwrap();
        let seq = Sequencer::start(lake.clone(), None).await.unwrap();
        let parent = write_files(&lake, &lake.session(), "t", "SELECT CAST(9 AS BIGINT) AS id, CAST(NULL AS BIGINT) AS \"Boss\"", "parent-9", None).await.unwrap().expect("files");
        record(&lake, parent, &seq).await.unwrap();
        let mut w = two_shares(&lake, true).await.unwrap();
        settled(&lake, "t", &mut w).await.unwrap();
        let found = w.checked.found.as_ref().expect("the parents read").expected().unwrap();
        assert_eq!(found.parents.get("t"), Some(&lake.visible()), "read as of the table's commit");
    }

    /// A row door's second batch into another database is in this node's reads of it before it answers, as its first is: its
    /// producer's mark is there from the first, and the wait took it for the second's.
    #[tokio::test]
    async fn a_producers_later_batch_is_waited_for_too() {
        let lake = Lake::open(&format!("memory://seen-from-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let (key, mark) = (producer_key("door:t"), |seq: u64| vec![(producer_key("door:t"), serde_json::to_vec(&seq).unwrap())]);
        lake.cat.commit(mark(1), &[]).await.unwrap();
        seen_from(&lake, std::slice::from_ref(&key), 1).await;
        let second = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            lake.cat.commit(mark(2), &[]).await.unwrap();
        };
        let waited = async {
            seen_from(&lake, std::slice::from_ref(&key), 2).await;
            assert_eq!(lake.cat.get::<u64>(&key).await.unwrap(), Some(2), "answered before it was in");
        };
        tokio::join!(second, waited);
    }

    /// `file_format` names what a table's new files are written in, in any case: Parquet goes unsaid in its entry, and a
    /// format this build doesn't have is refused, naming the ones it has.
    #[tokio::test]
    async fn a_tables_file_format_is_one_this_build_has() {
        let lake = Lake::open(&format!("memory://file-format-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        create_table(&lake, "t", r#"{"columns": [["a", "Int64"]], "file_format": "PARQUET"}"#).await.unwrap();
        assert_eq!(lake.cat.get::<TableMeta>(&table_key("t")).await.unwrap().expect("made").file_format, "", "Parquet goes unsaid");
        let refused = format!("{:#}", create_table(&lake, "u", r#"{"columns": [["a", "Int64"]], "file_format": "lance"}"#).await.err().expect("refused"));
        assert!(refused.contains("this build has no lance format (it has parquet"), "{refused}");
        assert!(lake.cat.get::<TableMeta>(&table_key("u")).await.unwrap().is_none(), "nothing made");
    }

    /// `SET (ttl = '')`, as `RESET (ttl)` sends it, takes an option off: ttl, SEQUENCE BY and retention go, the table's
    /// default from then on; an option it hasn't is nothing to take off. A keyed table's SEQUENCE BY changes only while it
    /// has no rows (`holds_rows`, checked by the harness: this lake has none).
    #[tokio::test]
    async fn an_option_taken_off_is_the_tables_default_again() {
        let lake = Lake::open(&format!("memory://options-off-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        async {
            create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["ts", "Timestamp(Microsecond, None)"]], "key": ["id"], "ttl": "ts:3600", "order_by": "ts", "retention": "30 days"}"#).await.unwrap();
            let set = |o: &[(&str, &str)]| Stmt::SetOptions("t".into(), o.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), false);
            let spec = alter_spec(&lake, "t", &set(&[("ttl", ""), ("order_by", ""), ("retention", "")])).await.unwrap().expect("a change");
            assert_eq!(serde_json::from_str::<Value>(&spec).unwrap()["off"], j!(["ttl", "order_by", "retention"]));
            create_table(&lake, "t", &spec).await.unwrap();
            let m = lake.cat.get::<TableMeta>(&table_key("t")).await.unwrap().expect("made");
            assert_eq!((m.ttl, m.order, m.retention_secs), (None, None, None));
            let again = alter_spec(&lake, "t", &set(&[("ttl", "")])).await.unwrap().expect("a change");
            assert_eq!(create_table(&lake, "t", &again).await.unwrap(), j!({"table": "t", "publish": m.publish}), "nothing to take off");
        }
        .await;
    }

    /// Spark's TBLPROPERTIES is a bag of properties: another engine's key is kept whether it is dotted or not (`owner_team`),
    /// and '' takes it out; its `comment` is the table's, COMMENT ON TABLE. `SET (…)` still refuses an undotted key it doesn't
    /// know (a typo there must fail).
    #[tokio::test]
    async fn tblproperties_keeps_another_engines_key() {
        let lake = Lake::open(&format!("memory://tblprops-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        async {
            create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await.unwrap();
            let set = |tblprops: bool, o: &[(&str, &str)]| Stmt::SetOptions("t".into(), o.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), tblprops);
            let spec = alter_spec(&lake, "t", &set(true, &[("owner_team", "fin")])).await.unwrap().expect("a change");
            create_table(&lake, "t", &spec).await.unwrap();
            let m = lake.cat.get::<TableMeta>(&table_key("t")).await.unwrap().expect("made");
            assert_eq!(m.properties.get("owner_team").map(String::as_str), Some("fin"), "kept for other engines");
            let unset = alter_spec(&lake, "t", &set(true, &[("owner_team", "")])).await.unwrap().expect("a change");
            create_table(&lake, "t", &unset).await.unwrap();
            assert!(lake.cat.get::<TableMeta>(&table_key("t")).await.unwrap().expect("made").properties.get("owner_team").is_none(), "'' takes it out");
            let refused = alter_spec(&lake, "t", &set(false, &[("owner_team", "fin")])).await.err().expect("refused");
            assert_eq!(crate::codes::of(&refused), "42601", "{refused:#}");
            let comment = alter_spec(&lake, "t", &set(true, &[("comment", "x")])).await.err().expect("refused");
            assert_eq!(crate::codes::of(&comment), "42601", "{comment:#}");
            assert!(format!("{comment:#}").contains("COMMENT ON TABLE"), "{comment:#}");
        }
        .await;
    }

    /// A table made `WITH (file_format = 'vortex')` writes its new files in Vortex, its entry and theirs saying so, and
    /// reads them back, some of their rows deleted by place; what Vortex's files can't do is refused naming it: a key
    /// (its lookups read blocks), publishing (other engines read Parquet), each row's place (a row id).
    #[cfg(feature = "vortex")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_vortex_tables_files_are_vortex_and_what_they_cant_do_is_refused() -> Result<()> {
        use crate::file_formats::vortex::VORTEX;
        use crate::file_formats::TableFileFormat;
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::ScalarValue;
        async {
            let dir = std::env::temp_dir().join(format!("pondra-vortex-table-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            create_table(&lake, "t", r#"{"columns": [["i", "Int64"], ["s", "Utf8"]], "file_format": "VORTEX"}"#).await?;
            let mut meta = lake.cat.get::<TableMeta>(&table_key("t")).await?.expect("made");
            assert_eq!(meta.file_format, "vortex");
            let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
            let batches = (0..3i64).map(|k| {
                let i = k * 1000..k * 1000 + 1000;
                Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(i.clone())) as ArrayRef, Arc::new(StringArray::from_iter_values(i.map(|i| format!("v{i:05}"))))])?)
            });
            let stream = Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter(batches.collect::<Vec<datafusion::error::Result<_>>>())));
            let files = crate::tier::write_stream(&lake, "t", stream, 1000, &[], None).await?;
            assert_eq!(files.len(), 3);
            for (k, f) in files.iter().enumerate() {
                assert!(f.path.ends_with(".vortex") && f.format == "vortex" && f.rows == 1000, "{}", f.path);
                let (lo, hi) = (ScalarValue::Int64(Some(k as i64 * 1000)), ScalarValue::Int64(Some(k as i64 * 1000 + 999)));
                let range = crate::bounds::kept(&[("i".to_string(), (lo, hi))].into(), true).1; // (a lake of format 10: its ranges typed)
                assert_eq!(f.bounds.get("i"), range.get("i"), "its range, from the rows written");
                assert!(f.bounds.contains_key("s") && f.sizes.contains_key("s"));
            }
            meta.files = files;
            lake.cat.commit(vec![(table_key("t"), serde_json::to_vec(&meta)?)], &[]).await?;
            let ctx = lake.session();
            let scope = crate::auth::Principal::node().scope;
            let count = |df: datafusion::prelude::DataFrame| async move { anyhow::Ok(df.collect().await?.iter().map(|b| b.num_rows()).sum::<usize>()) };
            assert_eq!(count(crate::query::raw(&lake, &ctx, "t", &meta, None, false, &scope).await?).await?, 3000);
            let some = crate::query::raw(&lake, &ctx, "t", &meta, None, false, &scope).await?.filter(datafusion::prelude::col("i").gt_eq(datafusion::prelude::lit(2990i64)))?;
            assert_eq!(count(some).await?, 10, "a filter on Vortex's files");
            // Its file_format taken off (`RESET (file_format)`): new files are Parquet, and these read as the Vortex they are.
            let spec = alter_spec(&lake, "t", &Stmt::SetOptions("t".into(), vec![("file_format".into(), String::new())], false)).await?.expect("a change");
            create_table(&lake, "t", &spec).await?;
            let meta = lake.cat.get::<TableMeta>(&table_key("t")).await?.expect("made");
            assert!(meta.file_format.is_empty() && meta.files.iter().all(|f| f.format == "vortex"), "{:?}", meta.file_format);
            assert_eq!(count(crate::query::raw(&lake, &ctx, "t", &meta, None, false, &scope).await?).await?, 3000, "its Vortex files, read after");
            // (a file's rows deleted by place, and a scan of each row's place, refused: through the table's own scan)
            let f = &meta.files[1];
            let path = std::path::Path::new(lake.full(&f.path).trim_start_matches("file://")).to_path_buf();
            let file = |deleted: Option<Vec<u64>>| crate::scan::File { key: path.to_str().unwrap().trim_start_matches('/').to_string(), size: f.bytes, rows: f.rows, partition: vec![], deleted: deleted.map(Arc::new), range: None, only: None, bytes: None, stats: Arc::new(datafusion::common::Statistics::new_unknown(&schema)), modified: None, format: &VORTEX, groups: vec![], words: vec![] };
            let files = |row, deleted| crate::scan::Files { store: datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(), file_schema: schema.clone(), partition: vec![], files: vec![file(deleted)], adapter: None, row };
            assert_eq!(count(ctx.read_table(Arc::new(files(None, Some(vec![0, 7, 999]))))?).await?, 997, "its rows but the three deleted");
            let placed = ctx.read_table(Arc::new(files(Some(crate::file_formats::place("__row")), None)))?.collect().await.err().expect("refused").to_string();
            assert!(placed.contains("each row's place in its file is read (a row id), which this build's vortex can't give"), "{placed}");
            // Refused, naming the format: a key, a publish.
            let keyed = format!("{:#}", create_table(&lake, "k", r#"{"columns": [["i", "Int64"]], "key": ["i"], "file_format": "vortex"}"#).await.err().expect("refused"));
            assert!(keyed.contains("a keyed table's files are read by key, a block at a time, which the vortex format's can't be"), "{keyed}");
            let published = format!("{:#}", create_table(&lake, "p", r#"{"columns": [["i", "Int64"]], "publish": ["delta"], "file_format": "vortex"}"#).await.err().expect("refused"));
            assert!(published.contains("written in vortex (file_format), and other engines read a published table's as Parquet"), "{published}");
            assert!(!VORTEX.numbers() && VORTEX.blocks().is_none() && VORTEX.columns().is_none() && VORTEX.take().is_none());
            lake.cat.close().await?;
            std::fs::remove_dir_all(&dir)?;
            Ok(())
        }.await
    }

    /// Rows whose columns aren't the table's: 40001 where the table can have moved under them, and XX000, never run again,
    /// where their node names a type the leader doesn't read (11-08 audit L14).
    #[test]
    fn rows_unplaced_are_run_again_only_after_a_move() {
        let col = |n: &str, t: &str| (n.to_string(), t.to_string());
        let moved = unplaced("t", &[col("a", "Int64")], "a bigint".into(), "a bigint, b text".into());
        assert_eq!(crate::codes::of(&moved), "40001", "{moved}");
        assert!(moved.to_string().ends_with("Run it again"), "{moved}");
        let other = unplaced("t", &[col("a", "Int64"), col("b", "Utf9")], "a bigint, b Utf9".into(), "a bigint, b text".into());
        assert_eq!(crate::codes::of(&other), "XX000", "{other}");
        assert!(!other.to_string().contains("Run it again") && other.to_string().contains("Utf9"), "{other}");
    }

    #[test]
    fn undrop_reads_a_table_and_a_file_and_refuses_another_kind_by_name() {
        assert!(matches!(parse("UNDROP TABLE sales.orders"), Some(Stmt::Ddl(d)) if matches!(&d[..], [crate::ddl::Ddl::Undrop { name }] if name == "sales.orders")));
        assert!(matches!(parse("-- back\nundrop file 'it''s/a.txt';"), Some(Stmt::UndropFile(p)) if p == "it's/a.txt"));
        // (a writer's, as DELETE /files is; code a node runs, an admin's)
        let asked = |sql: &str| crate::rights::asks(&parse(sql).expect("a statement")).1;
        assert!(matches!(asked("UNDROP FILE 'notes/a.txt'")[..], [crate::rights::Action::Write]));
        assert!(matches!(asked("UNDROP FILE 'jobs/Load.PY/'")[..], [crate::rights::Action::RunCode]));
        let said = |sql: &str| match parse(sql) {
            Some(Stmt::Refused(code, why)) => (code, why),
            _ => panic!("{sql}: not refused"),
        };
        let (code, why) = said("UNDROP TABLE WITH ID '6f1e2c'");
        assert_eq!(code, "0A000");
        assert!(why.starts_with("UNDROP TABLE … WITH ID is Databricks': UNDROP TABLE name brings back the newest"), "{why}");
        assert!(said("UNDROP VOLUME WITH ID '6f1e2c'").1.contains("UNDROP FILE 'path' brings back one deleted"));
        assert!(said("UNDROP VOLUME main.raw.landing").1.starts_with("UNDROP VOLUME is Databricks': here a volume's files are the lake's own"));
        let (code, why) = said("UNDROP  SEQUENCE ids");
        assert_eq!(code, "0A000");
        assert!(why.starts_with("UNDROP SEQUENCE is not supported yet: UNDROP <kind> name brings back what was dropped last under the name, for ") && why.contains("EXTERNAL TABLE, FUNCTION,") && why.contains(", VIEW, and UNDROP FILE 'path' a deleted file"), "{why}");
        assert_eq!(said("UNDROP VIEW").0, "42601", "a kind kept, with no name");
        assert_eq!(said("UNDROP INDEX by_day").0, "0A000", "a kind whose drops aren't kept yet, as the registry lists it");
        assert_eq!(said("undrop user ann").1, "a dropped user stays dropped, as dropping one is how access is cut: CREATE USER makes one again");
        assert_eq!(said("UNDROP IDENTITY PROVIDER okta").1, "a dropped identity provider stays dropped, as dropping one is how access is cut: CREATE IDENTITY PROVIDER makes one again");
        assert_eq!(said("UNDROP FILE photos/a.png").0, "42601", "a path is quoted");
        assert_eq!(said("UNDROP TABLE").0, "42601");
        assert_eq!(said("UNDROP everything").0, "42601");
        // (and a type of a kind that isn't kept, from an enum written wrong)
        for (sql, code) in [("CREATE TYPE pair AS (a INT, b INT)", "0A000"), ("CREATE TYPE r AS RANGE (subtype = date)", "0A000"), ("CREATE TYPE mood AS ENUM (sad)", "42601"), ("CREATE TYPE IF NOT EXISTS mood AS ENUM (sad)", "42601"), ("CREATE TYPE", "42601")] {
            assert_eq!(said(sql).0, code, "{sql}");
        }
    }

    /// Postgres's CREATE UNLOGGED TABLE is the CREATE TABLE of the rest of it.
    #[test]
    fn an_unlogged_table_is_a_table() {
        for sql in ["CREATE UNLOGGED TABLE t (a INT)", "-- pgbench\ncreate  unlogged\ttable t (a INT)"] {
            assert!(matches!(parse(sql), Some(Stmt::Create(c)) if c.name.to_string() == "t"), "{sql}");
            assert_eq!(parse(sql).unwrap().kind(sql), crate::answer::Kind::new("CREATE TABLE"), "{sql}");
        }
        assert_eq!(logged("CREATE TABLE unlogged (a INT)"), None);
    }

    #[test]
    fn a_query_is_a_write_only_as_select_into() {
        assert!(parse("SELECT 1").is_none(), "a query: no write, unparsed");
        assert!(parse("select a, b from t where k = 1;").is_none());
        assert!(parse("SELECT a INTO t2 FROM t").is_some(), "SELECT … INTO makes a table");
        assert!(parse("select * into temp t2 from t").is_some());
        assert!(matches!(parse("SELECT 1; DELETE FROM t"), Some(Stmt::Delete(..))), "several statements are read as before: the last");
        assert!(parse("SELECT 'into' AS w").is_none(), "INTO in a string: read, and no write");
        // (read as the front reads it: a write with DuckDB's forms in it is one, at Flight's door too, 11-08 audit M3)
        assert!(matches!(parse("INSERT INTO t SELECT [x FOR x IN l] FROM s"), Some(Stmt::Insert(..))));
        assert!(matches!(parse("UPDATE t SET l = list_transform(l, LAMBDA x: x + 1)"), Some(Stmt::Update(..))));
    }
    use datafusion::arrow::array::Float64Array;
    use datafusion::arrow::datatypes::{Field, Schema};

    #[tokio::test]
    async fn a_list_naming_the_marker_casts_its_floats_as_plain_values_do() {
        let target: SchemaRef = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("x", DataType::Float64, true), Field::new("_deleted", DataType::Boolean, true)]));
        let ctx = SessionContext::new();
        // (a plain VALUES gives its values to the columns by position, the marker left out: two values)
        let plain = planned(&ctx, &target, "VALUES (1, 1e20), (2, 1e-20)").await.expect("plain").expect("rows");
        let named = planned(&ctx, &target, "SELECT * FROM (VALUES (1, 1e20, false), (2, 1e-20, false)) AS __pondra_v(\"k\", \"x\", \"_deleted\")").await.expect("named").expect("rows");
        let floats = |b: &RecordBatch| b.column(1).as_any().downcast_ref::<Float64Array>().expect("floats").values().to_vec();
        assert_eq!(floats(&fit(&target, &plain).expect("fits")), [1e20, 1e-20]);
        assert_eq!(floats(&fit(&target, &named).expect("fits")), [1e20, 1e-20]);
    }

    /// An INSERT's `VALUES` whose rows are of two types in one column has each row read as its table's column says, as Postgres
    /// 16.15 reads it (its answers), by position and in a list that names the marker.
    #[tokio::test]
    async fn a_values_of_two_types_is_read_as_the_tables_columns_say() {
        use datafusion::arrow::datatypes::{IntervalUnit, TimeUnit::Microsecond};
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Default::default());
        let into = |t: &DataType| -> SchemaRef { Arc::new(Schema::new(vec![Field::new("v", t.clone(), true), Field::new("_deleted", DataType::Boolean, true)])) };
        let list = DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)));
        let zoned = DataType::Timestamp(Microsecond, Some("+00:00".into()));
        let cases: &[(DataType, &str, &[&str])] = &[
            (
                DataType::Utf8,
                "VALUES (now() > now()), ('x'), (NULL), (INTERVAL '1 day'), (1.5), (2.25), (1e20::float8), (DATE '2024-01-01'), (TIMESTAMP '2024-01-01 10:00:00')",
                &["false", "x", "NULL", "1 day", "1.5", "2.25", "1e+20", "2024-01-01", "2024-01-01 10:00:00"],
            ),
            // (none refused, but one type for both isn't as either is written)
            (DataType::Utf8, "VALUES (1.5), (2.25)", &["1.5", "2.25"]),
            (DataType::Utf8, "VALUES ('x'), (1)", &["x", "1"]),
            (zoned, "VALUES (TIMESTAMP '2024-01-01'), ('2024-01-01 00:00:00+05'), (DATE '2024-01-02')", &["2024-01-01 00:00:00+00", "2023-12-31 19:00:00+00", "2024-01-02 00:00:00+00"]),
            (DataType::Timestamp(Microsecond, None), "VALUES (DATE '2024-01-01'), ('2024-01-01 10:00'), ('2024-01-02 11:00+05')", &["2024-01-01 00:00:00", "2024-01-01 10:00:00", "2024-01-02 11:00:00"]),
            (DataType::Date32, "VALUES (DATE '2024-01-01'), ('2024-01-02'), (TIMESTAMP '2024-01-03 10:00')", &["2024-01-01", "2024-01-02", "2024-01-03"]),
            (DataType::Boolean, "VALUES (now() = now()), ('f'), (NULL)", &["t", "f", "NULL"]),
            (DataType::Time64(Microsecond), "VALUES (TIME '10:30'), ('11:00')", &["10:30:00", "11:00:00"]),
            (DataType::Interval(IntervalUnit::MonthDayNano), "VALUES (INTERVAL '1 day'), ('2 days 03:04')", &["1 day", "2 days 03:04:00"]),
            (list.clone(), "VALUES (ARRAY[1, 2]), ('{3,4}')", &["[1, 2]", "[3, 4]"]),
            (DataType::Date32, "SELECT * FROM (VALUES (DATE '2024-01-01', false), ('2024-01-02', 'f')) AS __pondra_v(\"v\", \"_deleted\")", &["2024-01-01", "2024-01-02"]),
        ];
        for (t, sql, texts) in cases {
            let target = into(t);
            let rows = planned(&ctx, &target, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).expect("rows");
            let kept = fit(&target, &rows).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            let kept = match t {
                DataType::List(_) => crate::casts::nested_text(kept.column(0)),
                _ => crate::casts::leaf_texts(kept.column(0)),
            };
            let kept = kept.unwrap();
            let kept: Vec<_> = kept.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().expect("texts").iter().map(|s| s.unwrap_or("NULL").to_string()).collect();
            assert_eq!(kept, *texts, "{sql}");
        }
        for (t, sql, code) in [
            (DataType::Boolean, "VALUES (true), ('maybe')", "22P02"),
            (DataType::Date32, "VALUES ('2024-01-01'), (true)", "42804"),
            (list, "VALUES (ARRAY[1, 2]), ('3')", "22P02"),
        ] {
            let e = planned(&ctx, &into(&t), sql).await.map(|_| ()).expect_err(sql);
            assert_eq!(crate::codes::of(&e), code, "{sql}: {e:#}");
        }
        // (only a text column whose rows are of two types is planned again)
        let text = into(&DataType::Utf8);
        for (sql, again) in [("VALUES (1.5), (2.25)", true), ("VALUES (1.5), (2.5)", false), ("VALUES (1), (NULL)", false), ("VALUES ('a'), (NULL)", false)] {
            assert_eq!(widened(crate::engine::rows_from(&ctx, sql).await.unwrap().logical_plan(), &text), again, "{sql}");
        }
    }

    #[tokio::test]
    async fn rows_of_shapes_its_rows_once() -> Result<()> {
        use crate::rules::How;
        use datafusion::arrow::array::StringArray;
        async fn of(lake: &Lake, t: &Arc<crate::rules::Table>, sql: &str, how: How) -> Result<crate::rules::Shaped> {
            rows_of(lake, lake, t, "t", sql, None, false, how, &crate::auth::Principal::node().scope).await
        }
        fn text(b: &RecordBatch, column: &str) -> String {
            b.column_by_name(column).and_then(|c| c.as_any().downcast_ref::<StringArray>().map(|s| s.value(0).to_string())).expect("a text value")
        }
        let dir = std::env::temp_dir().join(format!("pondra-shaped-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("n".into(), "Int32".into()), ("j".into(), "Utf8".into()), ("d".into(), "Utf8".into())], not_null: vec!["id".into(), "n".into()], defaults: [("d".to_string(), "'x'".to_string())].into(), sql_types: [("j".to_string(), "jsonb".to_string())].into(), ..Default::default() }); entry.key = vec!["id".into()]; entry.checks = vec![("t_n_check".into(), "n >= 0".into())]; entry.ids = true; entry };
        let t = Arc::new(meta.to_rules()?);
        let one = of(&lake, &t, r#"VALUES (1, 5, '{"b":1,"a":2}')"#, How::Insert).await?;
        assert_eq!(one.rows().num_rows(), 1);
        assert!(Arc::ptr_eq(one.table(), &t));
        assert_eq!(text(one.rows(), "d"), "x");
        assert_eq!(text(one.rows(), "j"), r#"{"a": 2, "b": 1}"#);
        let err = of(&lake, &t, "VALUES (1, NULL, NULL)", How::Insert).await.err().expect("a NULL in NOT NULL");
        assert_eq!(crate::codes::of(&err), "23502");
        assert!(crate::codes::words(&err).contains("t.n is NOT NULL"), "{}", crate::codes::words(&err));
        let err = of(&lake, &t, "VALUES (1, -1, NULL)", How::Insert).await.err().expect("a CHECK");
        assert_eq!(crate::codes::of(&err), "23514");
        assert!(crate::codes::words(&err).contains(r#"violates check constraint "t_n_check""#), "{}", crate::codes::words(&err));
        let twice = "VALUES (1, 1, NULL), (1, 2, NULL)";
        let err = of(&lake, &t, twice, How::Insert).await.err().expect("a key twice");
        assert_eq!(crate::codes::of(&err), "23505");
        assert!(crate::codes::words(&err).contains(r#"duplicate key value violates unique constraint "t_pkey": Key (id)=(1) already exists"#), "{}", crate::codes::words(&err));
        assert_eq!(of(&lake, &t, twice, How::Load).await?.rows().num_rows(), 2);
        assert_eq!(of(&lake, &t, twice, How::Change).await?.rows().num_rows(), 2);
        let none = of(&lake, &t, "SELECT 1 AS a, 1 AS b, NULL AS c WHERE false", How::Insert).await?; // (aliased: DataFusion names two 1s alike)
        assert_eq!(none.rows().num_rows(), 0);
        assert_eq!(none.rows().schema(), t.schema);
        // (the same by a query's own session: `rows` shapes what `planned` gives, for the table as it is)
        let ctx = SessionContext::new();
        let shaped = rows(&lake, &ctx, &t, "t", "SELECT 1, 5, NULL", How::Insert, &crate::auth::Principal::node().scope).await?;
        assert_eq!(shaped.rows().num_rows(), 1);
        assert!(Arc::ptr_eq(shaped.table(), &t));
        assert_eq!(text(shaped.rows(), "d"), "x");
        assert_eq!(rows(&lake, &ctx, &t, "t", "SELECT 1, 5, NULL WHERE false", How::Insert, &crate::auth::Principal::node().scope).await?.rows().num_rows(), 0);
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// The texts the core keeps of a tree read back as they mean with a minus before a minus: `--k` reads as a comment, so
    /// `INSERT INTO w SELECT id, - -k FROM t` would keep `SELECT id,`, a view's query the same, and the UPDATE a node sends
    /// its leader would read as none.
    #[test]
    fn a_minus_before_a_minus_is_kept_as_it_means() {
        use crate::ddl::Ddl;
        let Some(Stmt::Insert(t, q)) = parse("INSERT INTO w SELECT id, - -k FROM t") else { panic!("an INSERT") };
        assert_eq!((t.as_str(), q.as_str()), ("w", "SELECT id, - -k FROM t"));
        let Some(Stmt::Ddl(d)) = parse("CREATE VIEW v AS SELECT id, - -k AS m FROM t") else { panic!("a view") };
        assert!(matches!(&d[..], [Ddl::CreateView { sql, .. }] if sql == "SELECT id, - -k AS m FROM t"), "{}", serde_json::to_string(&d).unwrap_or_default());
        let Some(Stmt::Update(t, set, cond)) = parse("UPDATE w SET b = - -a WHERE - -a > 0") else { panic!("an UPDATE") };
        assert_eq!(t, "w");
        assert_eq!(format!("{set:?} {cond:?}").matches("- -a").count(), 2, "{set:?} {cond:?}");
    }
}
