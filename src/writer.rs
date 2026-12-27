//! The write path (design v2.1 §"The write path"; step 9, `l3/write-path-prep.md`). A door that takes rows opens a
//! [`Writer`] on its table and gives it the rows a batch at a time. The steps and their order are kept here, not at the
//! doors: the caller's rights first, then the columns a batch leaves out, the casts and the checks (`rules::shape`),
//! then the log. A door reads its own wire (COPY's text, Kafka's records, Flight's batches) and nothing else; HTTP's
//! `/append` body, an Arrow stream or NDJSON, is read by the table's columns, so the writer reads it (`Writer::read_sent`).
//! COPY, Kafka, Flight's DoPut and HTTP's `/append` write through it, and each load leaves its line in the audit log
//! ([`Load`]). So do SQL's writes of rows worked out on this node: an INSERT's (`write::run_listed`), and a keyed
//! table's INSERT, UPDATE, DELETE and one-key upsert, whose rows are shaped by one and, outside a transaction, queued by
//! it (`txn`). A bulk write's rows go the other way, as files the leader records ([`Writer::stage`]): an INSERT … SELECT
//! and `/insert` into a table there is. A transaction's COMMIT and an append table's changes follow
//! (l3/step9-piece2-plan.md). HTTP's `/insert` is here whole (`insert_rows`, and a joined page's staged rows:
//! `insert_staged`), and so are the definitions its leader takes (`define_table`, `define_task`, `define_view`) and its
//! changes to the lake's files (`put_file`, `restore_file`, `remove_file`): its door reads the request and calls them
//! (step 13-10).

use crate::app::App;
use crate::auth::Principal;
/// What a batch is answered with once the log has it (`log::Ack`: its segment, a duplicate, a conflict on `prev`): what
/// `Queued::ack` gives, and what a door that waits for it says (HTTP's `/append`).
pub use crate::log::Ack;
use crate::log::Src;
use crate::rules::{How, Rows, Shaped};
use crate::store::TableMeta;
use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::{json, Value};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The step that refused a write. Each door says each in its own words: Kafka a bad record or the topic's
/// authorization, Flight an invalid argument or permission denied.
pub enum Refused {
    /// Not the caller's to write ([`may`]).
    Rights(anyhow::Error),
    /// No such table, or its rules don't make.
    Table(anyhow::Error),
    /// Rows the table can't take: a value its column can't hold, NOT NULL, a CHECK.
    Rows(anyhow::Error),
    /// The log's: a read-only node, a frozen lake, a write the leader refused.
    Log(anyhow::Error),
}

impl From<Refused> for anyhow::Error {
    fn from(r: Refused) -> Self {
        match r {
            Refused::Rights(e) | Refused::Table(e) | Refused::Rows(e) | Refused::Log(e) => e,
        }
    }
}

/// The most bytes a request's body has.
pub const BODY: usize = 1 << 30;

/// Weighs the Arrow a door is sent before it is unpacked.
#[cfg(feature = "doors")]
pub use crate::sent::Unpacked;

/// A load's body, as it was sent: what `Writer::read_sent` makes the table's rows of.
pub enum Sent {
    /// An Arrow IPC stream's schema and batches, or why it isn't one.
    Arrow(Result<(datafusion::arrow::datatypes::SchemaRef, Vec<datafusion::arrow::record_batch::RecordBatch>)>),
    /// NDJSON's text, or a list of rows' (`json_lines::listed`).
    Json(bytes::Bytes),
}

/// A body of `len` bytes, refused past `BODY`.
fn within(len: usize) -> Result<()> {
    match len > BODY {
        true => Err(crate::codes::coded("54000", "a request's body is at most 1 GiB: send the rows in several")),
        false => Ok(()),
    }
}

impl Sent {
    /// Rows that lie in the memory of the program this node is in (`answer::Handed`), copied: it may change or free them once it is
    /// answered, and the lake keeps an append's rows.
    pub fn handed(rows: &[datafusion::arrow::record_batch::RecordBatch]) -> Result<Self> {
        within(rows.iter().map(crate::answer::size).sum())?;
        let schema = rows.first().map_or_else(|| Arc::new(datafusion::arrow::datatypes::Schema::empty()), |b| b.schema());
        Ok(Self::Arrow(crate::answer::all_owned(rows).map(|rows| (schema, rows))))
    }

    /// Reads `body` as its pieces come, `size` bytes in all as far as its sender says. A big Arrow stream's rows are read as they are
    /// here, never the stream beside them (`sent::SentReader`); a small one's once it is, from where they lie, which copies less.
    /// One that isn't one is read to its end all the same, so a sender still sending hears why. Past `BODY` bytes it is refused.
    pub async fn read<E: std::fmt::Display>(mut body: impl futures::Stream<Item = Result<bytes::Bytes, E>> + Unpin, size: u64, arrow: bool) -> Result<Self> {
        const SMALL: u64 = 32 << 20;
        let whole = !arrow || (1..=SMALL).contains(&size);
        let (mut rows, mut all, mut len) = (Ok(crate::sent::SentReader::of((size as usize).min(BODY))), bytes::BytesMut::new(), 0);
        while let Some(piece) = futures::StreamExt::next(&mut body).await {
            let piece = piece.map_err(|e| crate::codes::coded("08006", format!("the request's body broke off: {e}")))?;
            len += piece.len();
            within(len)?;
            if whole {
                all.reserve(if all.is_empty() { (size as usize).clamp(piece.len(), BODY) } else { piece.len() });
                all.extend_from_slice(&piece);
            } else if let Ok(reader) = &mut rows {
                if let Err(e) = crate::machine::own_work(len, || reader.push(piece)) {
                    rows = Err(e);
                }
            }
        }
        Ok(match (arrow, whole) {
            (true, true) => Self::Arrow(crate::sent::SentReader::whole(all.freeze())),
            (true, false) => Self::Arrow(crate::machine::own_work(len, || rows.and_then(|r| r.end()))),
            (false, _) => Self::Json(all.freeze()),
        })
    }
}

/// May `who` write rows into `table` (as the catalog names it)? What a row door asks: before it reads a row against the
/// table's columns, and again for each batch, so a grant taken back stops a load at its next batch. INSERT
/// (`rights::may`: a token that writes, or a user with the grant, and never a system table; under a filter on the rows it
/// may insert, each batch's rows meet it, `Writer::shape`) and, with the table's entry, what its rows change
/// (`rights::changing`): UPDATE for a keyed table (its rows replace their keys'), and DELETE when `deletes` (rows marked
/// `_deleted`, or a COPY that names that column). `who` is given by its door, never read off the task.
pub fn may(who: &Principal, table: &str, meta: Option<&TableMeta>, deletes: bool) -> Result<()> {
    load(meta, deletes).try_for_each(|action| crate::rights::may_via(who, action, crate::rights::Object::Table(table), crate::rights::Via::Writer))
}

/// May `who` commit another engine's files to `table`: an Iceberg engine's commit
/// through the REST catalog (ADR-029), whose rows go in as the engine wrote them, unread. INSERT, as a door that hands over
/// files asks it (`Ask::Files`, `Via::Door`), so a filter on the rows its caller may insert refuses it.
#[cfg(feature = "doors")]
pub fn may_commit(who: &Principal, table: &str) -> Result<()> { Ask::Files.asked(who, table, None, false) }

/// What another engine's commit does to a table beyond the rows it adds, once it is read (`may_commit_changes`).
#[derive(Clone, Copy, Default)]
pub struct Changes {
    /// A keyed table's rows replace their keys' (the published path's, `iceberg::prepare_as`): UPDATE.
    pub replaces: bool,
    /// Rows go: a file taken out, a delete file in or out: DELETE.
    pub deletes: bool,
    /// Its definition changes (an own table's schema or properties): DEFINE.
    pub defines: bool,
}

/// May `who` commit what another engine's commit does to `table` (`changes`), as a door
/// asks it (`Via::Door`, which refuses DELETE under a row filter): a published table's (`iceberg::prepare_as`) and an own
/// table's (`iceberg_own::prepare`) alike. The door asked INSERT first (`may_commit`), before it read the commit; SQL's
/// ALTER TABLE … ADD COLUMN (`iceberg_own::add_columns`) asks DEFINE alone.
pub fn may_commit_changes(who: &Principal, table: &str, changes: Changes) -> Result<()> {
    use crate::rights::Action;
    for (asks, action) in [(changes.replaces, Action::Update), (changes.deletes, Action::Delete), (changes.defines, Action::Define)] {
        if asks {
            crate::rights::may_via(who, action, crate::rights::Object::Table(table), crate::rights::Via::Door)?;
        }
    }
    Ok(())
}

/// May `who` make `table` for its rows, or drop it to make it again (ADBC's ingest, modes create and replace): DEFINE on it
/// (`rights::may`). A door that makes the table a load goes into asks it before it reads a row (`define_for_load`,
/// `drop_for_load`).
#[cfg(feature = "doors")]
pub fn may_define(who: &Principal, table: &str) -> Result<()> { Ok(crate::rights::may(who, crate::rights::Action::Define, crate::rights::Object::Table(table))?) }

/// May `who` change the lake's files (HTTP's `PUT`, `POST ?restore` and `DELETE` on `/files`)? A write to the lake where no
/// table is named (`rights::Action::Write` on the lake), refused as every write is at every door: to a READ ONLY role, and
/// to one whose writes go to its branch (WRITES TO BRANCH), since the files are the main database's (12-05 audit H1).
#[cfg(feature = "doors")]
pub fn may_change_files(who: &Principal) -> Result<()> { Ok(crate::rights::may(who, crate::rights::Action::Write, crate::rights::Object::Lake)?) }

/// A file put in the lake at `path` by `who` (HTTP's `PUT /files/<path>`), once it may change the lake's files
/// (`may_change_files`): `files::put`, which refuses a path that is there unless `if_match` names its version, and keeps
/// each save as a version. (A page's door calls `files` itself, as the lake's owner: `page::lake_principal`.)
#[cfg(feature = "doors")]
pub async fn put_file(lake: &crate::store::Lake, path: &str, if_match: Option<&str>, body: bytes::Bytes, who: &Principal) -> Result<crate::lake_files::Filed> {
    may_change_files(who)?;
    crate::files::put(lake, path, if_match, body, who).await
}

/// One of the versions the file at `path` keeps, made the file again by `who` (HTTP's `POST /files/<path>?restore=<id>`),
/// once it may change the lake's files: `files::restore`.
#[cfg(feature = "doors")]
pub async fn restore_file(lake: &crate::store::Lake, path: &str, q: &std::collections::HashMap<String, String>, who: &Principal) -> Result<crate::lake_files::Filed> {
    may_change_files(who)?;
    crate::files::restore(lake, path, q, who).await
}

/// The file at `path` deleted by `who` (HTTP's `DELETE /files/<path>`; its versions stay), once it may change the lake's
/// files: `files::remove`.
#[cfg(feature = "doors")]
pub async fn remove_file(lake: &crate::store::Lake, path: &str, who: &Principal) -> Result<crate::lake_files::Filed> {
    may_change_files(who)?;
    crate::files::remove(lake, path, &who.name).await
}

/// Drops `table` as `who`, on this node (`write::on_node`), for a load that replaces it (ADBC's ingest, mode replace),
/// once `may_define` said yes.
#[cfg(feature = "doors")]
pub async fn drop_for_load(app: &App, who: &Principal, table: &str) -> Result<()> {
    let drop = crate::write::parse(&format!("DROP TABLE {}", crate::text::sql_name(table))).ok_or_else(|| crate::codes::coded("XX000", "DROP TABLE"))?;
    crate::write::on_node(app, drop, None, who).await?;
    Ok(())
}

/// Makes `table` for a load from the columns of its first batch (ADBC's ingest, modes create and create_append), once
/// `may_define` said yes: each column under its name, of its Arrow type as the lake records one (`answer::type_name`:
/// strings as Utf8, times in µs).
#[cfg(feature = "doors")]
pub async fn define_for_load(app: &App, table: &str, schema: &datafusion::arrow::datatypes::Schema) -> Result<()> {
    let columns: Vec<(String, String)> = schema.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    crate::write::define(app, table, &serde_json::json!(columns).to_string()).await?;
    Ok(())
}

/// A table's name as a row door is sent it (`/append`'s, a DoPut's, COPY FROM STDIN's), placed by its caller's search
/// path as SQL's names are (`path::table`): an agent's `t` is its branch's. What the door opens its writer on.
pub async fn place(lake: &crate::store::Lake, name: &str, scope: &crate::rights::Scope) -> Result<String> { crate::path::table(lake, name, scope).await }

/// The first seq a door's producer sends (`/append`'s, a DoPut's): batches count from 1, as the log keeps them (0 is
/// "nothing yet", and its batch would be taken for a retry: `log::SEQ_FROM_1`). No producer (""): any. Refused 22023.
pub fn first_seq(producer: &str, first: u64) -> Result<()> {
    match !producer.is_empty() && first == 0 {
        true => Err(crate::codes::coded("22023", crate::log::SEQ_FROM_1)),
        false => Ok(()),
    }
}

/// A door's rows taken for `who` (`work`: `/append`'s, `/insert`'s), as the audit log keeps them: one line when it ends, the
/// INSERT it stands for (`audit::rows`, S23), through `door` into `table` as it was sent, with the words its caller was told
/// of its error (`told`), and whether it was told that a table it holds no privilege on isn't there (`rights::noting`).
pub async fn audited<T, E>(app: &App, who: &Principal, door: &str, table: &str, told: impl FnOnce(&E) -> String, work: impl Future<Output = Result<T, E>>) -> Result<T, E> {
    let start = crate::clock::Instant::now();
    let (out, unseen) = crate::rights::noting(work).await;
    crate::audit::rows(app, who, door, table, out.as_ref().err().map(told), unseen, start.elapsed());
    out
}

/// `/append`'s query: the producer and its seq (none: at least once, as a Kafka producer that isn't idempotent), and `prev`,
/// a compare-and-swap on the producer's last seq. A page's `/append` reads the same query.
#[derive(serde::Deserialize)]
pub struct AppendParams {
    #[serde(default)]
    pub producer: String, // (none: at least once, as a Kafka producer that isn't idempotent)
    #[serde(default)]
    pub seq: u64,
    pub prev: Option<u64>, // compare-and-swap on the producer's last seq
    #[serde(default)]
    pub ignore_unknown: bool, // (a name the table has no column for is left out, not refused: `Writer::read_sent`)
}

/// `/append/{name}`'s rows, appended for `who` from their `sent` body (NDJSON, or an Arrow IPC stream): the audit log's line for
/// them, with the words the caller is told of a refusal (`audited`). The HTTP door and a page both answer `/append` with it.
pub async fn append(app: &App, name: &str, p: AppendParams, sent: Sent, who: &Principal) -> Result<Ack> {
    let rows = async { append_rows(app, name, p, sent, who).await.map_err(|e| who.scope.told(e)) };
    audited(app, who, "/append", name, |e: &anyhow::Error| crate::codes::told(e, who.scope.shows_code()), rows).await
}

async fn append_rows(app: &App, name: &str, p: AppendParams, mut sent: Sent, who: &Principal) -> Result<Ack> {
    app.log()?; // (a read-only node refuses before anything is read)
    first_seq(&p.producer, p.seq)?;
    let name = &place(&app.lake, name, &who.scope).await?; // (an agent's `t` is its branch's: step 6 piece 6d-2)
    let mut writer = Writer::open_load(app, who.clone(), name).await?; // (the caller's rights first: `writer::may`)
    // (as the table's rows, or the sender's 22P02 or 42703: `Writer::read_sent`)
    let (batch, left_out) = match writer.read_sent(&mut sent, p.ignore_unknown) {
        Err(e) if crate::codes::of(&e) == "42703" => {
            writer = writer.as_now().await?;
            writer.read_sent(&mut sent, false).map_err(|e| match crate::codes::of(&e) {
                "42703" => crate::codes::coded("42703", format!("{}: ignore_unknown=true leaves it out", crate::codes::said(&e))),
                _ => e,
            })?
        }
        read => read?,
    };
    // (shaped, then the rights its rows ask: a keyed table's replace their keys', UPDATE too; marked _deleted, DELETE: S11)
    let queued = writer.put_sent(batch, left_out, p.producer, p.seq, p.prev).await?;
    Ok(queued.ack.await?)
}

/// A table made, or its definition sent again, from its JSON (`write::TableSpec`): HTTP's `POST /tables/{name}`, which a
/// follower's `write::define` sends its leader too, under the lock that serialises table rewrites. A hidden table is
/// Pondra's own: a replace's staged table is made here by the node its statement runs on, a follower too
/// (`replace::replacing_with`), under the name its job gives it (`sys::staged`), and by no other. A caller that isn't the
/// cluster's own (`cluster` false: a user's sign-in) is refused a protected database's table (`protect::check_table`),
/// since it may add columns to one. A spec that names no format takes its schema's or database's default (`write::with_default_format`),
/// unless the cluster's own sent it (`cluster`: a follower's, as SQL's CREATE resolved it).
#[cfg(feature = "doors")]
pub async fn define_table(app: &App, name: &str, body: &str, cluster: bool) -> Result<serde_json::Value> {
    let staged = crate::sys::staged_for(name).is_some_and(|t| serde_json::from_str::<serde_json::Value>(body).ok().and_then(|s| s["made_by"].as_str().map(|job| crate::sys::staged(t, job) == name)).unwrap_or(false));
    if crate::sys::hidden(name) && !staged {
        return Err(crate::codes::coded("42809", format!("{name} is written by Pondra alone")));
    }
    if !cluster {
        crate::protect::check_table(&app.lake, name).await?; // (it may add columns to a project's table)
        // (a table made on another engine's metadata is checked where its statement is planned, and its leader takes the check as said:
        // made by SQL's CREATE alone, on a node, C2)
        if serde_json::from_str::<serde_json::Value>(body).ok().is_some_and(|s| !s["registered"].is_null()) {
            return Err(crate::codes::coded("0A000", format!("POST /tables/{name} makes no table on another engine's metadata: CREATE TABLE {name} USING iceberg FROM '…' does, as the Iceberg REST catalog's register")));
        }
    }
    // (a client's: it may add columns to a table the Iceberg REST door can define, so it takes the table's definition lock
    // first, as an ALTER does, `write::defining`; the cluster's own call is a statement's, which took it where it ran)
    let _defining = match cluster {
        true => None,
        false => Some(crate::write::defining(app, vec![name]).await?),
    };
    let _guard = app.lock.lock().await;
    let body = match cluster {
        true => body.to_string(),
        false => crate::write::with_default_format(&app.lake, name, body).await?,
    };
    crate::write::create_table(&app.lake, name, &body).await
}

/// A task made from its JSON (`tasks::Task`: `{"source", "target", "sql"}`) for `scope`, its SQL expanded as `scope` reads
/// it (its macros, its files: `routines::expand`): HTTP's `POST /tasks/{name}`, on the leader.
#[cfg(feature = "doors")]
pub async fn define_task(app: &App, name: &str, body: &str, scope: &crate::rights::Scope) -> Result<()> {
    let mut task: crate::tasks::Task = crate::codes::body(body.as_bytes(), r#"{"source": "events", "target": "totals", "sql": "SELECT …"}"#)?;
    task.sql = crate::routines::expand(&app.lake, &task.sql, scope).await?;
    crate::tasks::create(&app.lake, name, &task, scope).await
}

/// A materialized view made from its query for `by`, as `CREATE MATERIALIZED VIEW name WITH (options) AS sql` makes it:
/// HTTP's `POST /views/{name}`, on the leader. The older window and session options are refused as SQL's are
/// (`views::retired`); a query that ends EMIT FINAL writes each group once, when it's over (`once::final_query`). It is
/// made under the lock that serialises table rewrites, then filled from the rows already there (`App::settle`).
#[cfg(feature = "doors")]
pub async fn define_view(app: &App, name: String, mut options: std::collections::BTreeMap<String, String>, sql: String, by: &Principal) -> Result<serde_json::Value> {
    crate::views::retired(&options)?; // (M16: each names the form that took its place)
    let sql = match crate::once::final_query(&sql) {
        Some(q) => {
            options.insert("emit".into(), "final".into());
            q
        }
        None => sql,
    };
    let (text, sql) = (Some(sql.clone()), crate::routines::expand(&app.lake, &sql, &by.scope).await?); // (as they are now: ADR-023; as written, if it reads so: `authored.rs`)
    let d = crate::ddl::Ddl::CreateMaterialized { name, sql, options, text };
    let out = {
        let _guard = app.lock.lock().await;
        crate::ddl::apply(&app.lake, d.clone(), by).await?
    };
    app.settle(&d).await?; // (once it's filled from the rows already there)
    Ok(out)
}

/// Table `name`'s entry, for rows a door sends. One made through another node a moment ago may not be in this node's catalog
/// yet: it is looked for again once this node holds what its leader has, as a statement's is (`write::seen_here`). This lake's
/// tables only: another database's are read from its own catalog, a look (250 ms) late at most.
async fn entry(app: &App, name: &str) -> Result<Option<Arc<TableMeta>>> {
    if let Some(meta) = app.lake.table_meta_if(name).await? {
        return Ok(Some(meta));
    }
    crate::write::seen_here(app).await;
    app.lake.table_meta_if(name).await
}

/// HTTP's bulk `/insert`: `INSERT INTO name <query>`, for `who`. This node runs the query and writes the Parquet (no log);
/// the leader records the files with `job`, so a retried job is applied once. Makes the table if it is missing.
#[cfg(feature = "doors")]
pub async fn insert_rows(app: &App, name: &str, job: String, query: String, who: &Principal) -> Result<serde_json::Value> {
    anyhow::ensure!(!app.members.reader(), "read-only node");
    let scope = &who.scope;
    // The name as SQL resolves it (`ddl::resolve`): a schema this lake doesn't have is refused, as CREATE TABLE refuses it,
    // and `public.t` is `t`. Another database's table (an agent's branch's) is SQL's INSERT … SELECT, which that database's
    // leader records, its job once (`write::on_node_as`, as a staged INSERT's). Taken as a name here, each made a table of
    // this lake (12-06: `/insert/other.t` hid the database's `t` from SQL, `public.t` was a second `t`).
    let name = &match crate::ddl::resolve(&app.lake, name).await? {
        (Some(_), _) => {
            let query = crate::routines::expand(&app.lake, &query, scope).await?; // (as SQL's text is, sent: its macros, its files)
            return insert_as(app, crate::write::Stmt::InsertInto(name.to_string(), vec![], query), job, false, who).await;
        }
        (None, local) => local,
    };
    // A table there is: its writer, whose rights are a door's that takes rows whole (`writer::Ask::Files`: INSERT, refused
    // under a filter on the rows its caller may insert). One it makes: CREATE TABLE's and INSERT's, and no writer yet, since
    // it has no entry and so no rules.
    let mut writer = match entry(app, name).await? {
        Some(_) => Some(Writer::open_files(app, who.clone(), name).await?), // (the rights before the rules)
        None => {
            let define = crate::rights::may(who, crate::rights::Action::Define, crate::rights::Object::Table(name)); // (making a table, as CREATE TABLE does)
            if define.is_err() && !scope.whole() {
                // (a user with grants who may not make it is told there is no such table, as of one it holds nothing on, so the
                // code never tells a missing table from a hidden one: 11-08 audit M5)
                return Err(crate::codes::coded("42P01", format!("no table {name}")));
            }
            define?;
            crate::rights::may(who, crate::rights::Action::Insert, crate::rights::Object::Table(name))?; // (its INSERT grant, as SQL's)
            None
        }
    };
    let query = crate::routines::expand(&app.lake, &query, scope).await?;
    // (a table that moved a column: the query's columns fill SQL's first ones, as an INSERT's do: `write::in_sql_order`)
    let query = match writer.as_ref().map(|w| w.meta()) {
        Some(m) if m.moved() => crate::write::whole_rows_of(&app.lake, name, m, &crate::write::filled(&app.lake, m, name, &query, scope).await?, &query, None, scope).await?,
        _ => query,
    };
    let ctx = crate::query::session_for(&app.lake, &query, "", None, scope).await?;
    loop {
        let to = app.to();
        let stamp = crate::write::Stamp::of(&app.lake, name, Some(&to));
        let staged = match &mut writer {
            Some(w) => w.stage(&ctx, &query, &job, &stamp).await?,
            None => crate::write::write_files(&app.lake, &ctx, name, &query, &job, Some(&stamp)).await?.map_or_else(|| Staged::In(json!({"duplicate": true})), Staged::Files),
        };
        let mut f = match staged {
            Staged::Files(f) => f,
            Staged::In(out) => return Ok(out),
        };
        f.by = Some(who.author()); // (the rows are the caller's: `Principal::author`, W1)
        match app.record_files(f).await {
            Err(e) => crate::write::again(e).await?,
            recorded => return recorded,
        }
    }
}

/// An INSERT `/insert` runs as SQL's statement (a staged page's rows, another database's table): its role's right to run
/// it asked first, as SQL's door asks it (`rights::may_write`), then written as SQL writes it, `job` once (`write::on_node_as`).
#[cfg(feature = "doors")]
async fn insert_as(app: &App, stmt: crate::write::Stmt, job: String, files: bool, who: &Principal) -> Result<serde_json::Value> {
    crate::rights::may_write(who, &stmt)?;
    crate::write::on_node_as(app, stmt, Some(job), files, who).await
}

/// A joined page's rows, staged (`staged=1`): this node runs `INSERT INTO name (columns) SELECT c0 AS "a", … FROM` the files the
/// page put in `stage/<slug>/<job>/` (`auth::page_creates`), as the signed-in user, through its own write (`write::on_node_as`):
/// the table's types, NOT NULL, CHECK, keys, identity and defaults, the INSERT grant, the job's duplicate answer and the record
/// are all this node's. The page's files are only a transport, so the node reads what they hold by position and checks it. The
/// staged files are deleted once the INSERT has answered, whatever the answer, or was stopped, so a resend finds none and is
/// answered by the job. `files` is how many the page staged: the node takes the INSERT only when exactly those are there, so a
/// file lost on the way (or swept: `tier::collect_orphans`) is a refusal, never a quiet loss of its rows. HTTP's `/insert` with
/// `staged=1`.
#[cfg(feature = "doors")]
pub async fn insert_staged(app: &App, name: &str, job: &str, body: &str, who: &Principal) -> Result<serde_json::Value> {
    #[derive(serde::Deserialize)]
    struct Staged { columns: Vec<String>, files: u64, #[serde(default)] placed: Option<u64> }
    anyhow::ensure!(!app.members.reader(), "read-only node");
    let Some(slug) = crate::auth::slug(who) else { return Err(crate::codes::coded("42501", "a staged INSERT is a user's: its sign-in has no name to stage under")) };
    if !crate::auth::staged_job(job) {
        return Err(crate::codes::coded("22023", "a staged INSERT's job is letters, digits and hyphens, 64 at most")); // (invalid_parameter_value)
    }
    crate::rights::may(who, crate::rights::Action::Insert, crate::rights::Object::Table(name))?; // (its INSERT grant, as SQL's)
    let Staged { columns, files, placed } = crate::from_json::read(body)?;
    if files > crate::write::STAGED_FILES_MOST {
        return Err(crate::codes::coded("54000", format!("a staged INSERT takes {} files at most, and this one says {files}", crate::write::STAGED_FILES_MOST)));
    }
    let dir = format!("stage/{slug}/{job}/");
    let unstage = Unstage(Some((app.lake.clone(), dir.clone()))); // (whether it answers, fails or is stopped: the page's files are its transport only)
    let there = staged_files(&app.lake, &dir).await?;
    // (none there: a resend after its INSERT took them, which the job answers as a duplicate, or nothing to take)
    // (compared in place: the count is the sender's, and a range collected from it was a vector as long as it says, which
    // for 2^40 files asked for 8 TiB and aborted the node: 11-02 audit H2)
    if !there.is_empty() && (there.len() as u64 != files || there.iter().enumerate().any(|(i, &n)| n != i as u64)) {
        return Err(crate::codes::coded("55000", format!("the page staged {files} files for this INSERT and {} are here: it is sent again whole", there.len())));
    }
    // (a column it doesn't have, or names twice, is refused by `whole_rows` as any INSERT's is, before the files are read)
    let picks: Vec<String> = columns.iter().enumerate().map(|(i, c)| format!("c{i} AS \"{}\"", c.replace('"', "\"\""))).collect();
    let url = format!("{}/stage/{slug}/{job}/*.parquet", app.lake.url.trim_end_matches('/')).replace('\'', "''");
    let stmt = crate::write::Stmt::InsertInto(name.to_string(), columns, format!("SELECT {} FROM '{url}'", picks.join(", ")));
    // (the page's INSERT without a column list: the order it put the values by, which the leader checks, `log::placed_for`)
    let placed = match (placed, crate::ddl::resolve(&app.lake, name).await) {
        (Some(p), Ok((None, table))) => Some((table, p)),
        _ => None,
    };
    let out = crate::log::placed_as(placed, insert_as(app, stmt, format!("staged:{slug}:{job}"), true, who)).await;
    unstage.now().await; // (before the answer, so a resend of the same job stages afresh)
    out
}

/// The numbers of the staged files in `dir` (`<n>.parquet`, `auth::page_creates`), in order.
#[cfg(feature = "doors")]
async fn staged_files(lake: &crate::store::Lake, dir: &str) -> anyhow::Result<Vec<u64>> {
    use futures::TryStreamExt;
    let listed = lake.store.list(Some(&object_store::path::Path::parse(dir)?)).try_collect::<Vec<_>>().await?;
    let mut n: Vec<u64> = listed.iter().filter_map(|o| o.location.filename()?.strip_suffix(".parquet")?.parse().ok()).collect();
    n.sort_unstable();
    Ok(n)
}

/// A staged INSERT's folder, deleted once its INSERT has answered (`now`), or in the background when it was dropped unanswered (a
/// stopped INSERT: `server::stoppable`). A failure is not the answer's, and the leader's orphan sweep takes what is left
/// (`tier::collect_orphans`).
#[cfg(feature = "doors")]
struct Unstage(Option<(Arc<crate::store::Lake>, String)>);

#[cfg(feature = "doors")]
impl Unstage {
    async fn now(mut self) {
        if let Some((lake, dir)) = self.0.take() {
            unstage(&lake, &dir).await;
        }
    }
}

#[cfg(feature = "doors")]
impl Drop for Unstage {
    fn drop(&mut self) {
        if let Some((lake, dir)) = self.0.take() {
            let node = lake.node.clone();
            node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { unstage(&lake, &dir).await });
        }
    }
}

/// Deletes what is stored under `dir`.
#[cfg(feature = "doors")]
async fn unstage(lake: &crate::store::Lake, dir: &str) {
    use futures::TryStreamExt;
    let Ok(at) = object_store::path::Path::parse(dir) else { return };
    let Ok(listed) = lake.store.list(Some(&at)).try_collect::<Vec<_>>().await else { return };
    for o in listed {
        let _ = object_store::ObjectStoreExt::delete(&lake.store, &o.location).await;
    }
}

/// What a load asks (`may`), in order: INSERT, then with the table's entry what its rows change (`rights::changing`).
fn load(meta: Option<&TableMeta>, deletes: bool) -> impl Iterator<Item = crate::rights::Action> {
    let keyed = meta.map(|m| !m.key.is_empty());
    std::iter::once(crate::rights::Action::Insert).chain(keyed.into_iter().flat_map(move |k| crate::rights::changing(k, deletes)))
}

/// One load at a row door that takes rows, not a statement (a DoPut's stream, a produce's partition; a COPY FROM STDIN is
/// a statement, `audit::Held`), as the audit log keeps it: one line when it ends, the INSERT it stands for (`audit::rows`,
/// as `/append`'s), in its caller's name, with the first error it met. A load dropped before it ended (its client went
/// away) ends as failed.
pub struct Load {
    app: App,
    who: Principal, // (whose load it is: its audit line's)
    door: &'static str,
    table: String,
    start: crate::clock::Instant,
    end: Option<Option<String>>,
}

impl Load {
    /// A load into `table` through `door`, by `who` (None: the caller in scope).
    pub fn new(app: &App, who: Principal, door: &'static str, table: &str) -> Load {
        Load { app: app.clone(), who, door, table: table.to_string(), start: crate::clock::Instant::now(), end: None }
    }

    /// It ended: well, or with `error`. The first end counts.
    pub fn end(&mut self, error: Option<String>) {
        self.end.get_or_insert(error);
    }

    /// A load refused before it began: its line now.
    pub fn refused(app: &App, who: Principal, door: &'static str, table: &str, error: &anyhow::Error) {
        Load::new(app, who, door, table).end(Some(error.to_string()));
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        let error = self.end.take().unwrap_or_else(|| Some("the client went away before the load ended".into()));
        crate::audit::rows(&self.app, &self.who, self.door, &self.table, error, false, self.start.elapsed());
    }
}

/// A batch on its way into the log: its ack, to wait for (COPY, `/append`), whose rows sent back for a parent's sake were looked
/// up and sent again by the time it answers (`looked_again`), or to read in order (Kafka and Flight pipeline theirs, and send
/// a batch again when the one after it overtook it: `in_order`), with what it was.
pub struct Queued {
    pub ack: Pin<Box<dyn Future<Output = Result<Ack>> + Send>>,
    pub src: Src,
    pub rows: Shaped,
}

/// `said`, an append's answer; but rows sent back since a parent of theirs let a key go after they read it (`Ack::stale`) are looked up
/// in their parents again, as they are now, and sent again as the same producer and seq, three times at most, after which their
/// sender is told (40001). What was sent back isn't in, so nothing goes in twice. A key that is gone by now is refused as the
/// first look refuses one (23503). Rows whose table's rules changed are their sender's to shape again. `placed`: the order
/// their INSERT put its values by (`log::placed`), which whoever waits for the answer may not have in scope.
async fn looked_again(app: &App, table: &str, src: &Src, rows: &Shaped, placed: Option<(String, u64)>, mut said: Result<Ack>) -> Result<Ack> {
    let mut rows = std::borrow::Cow::Borrowed(rows);
    for _ in 0..3 {
        if !holds(&rows) || !said.as_ref().is_err_and(|e| crate::codes::of(e) == "40001") {
            return said;
        }
        crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
        crate::write::seen_here(app).await; // (a follower waits for what its leader had when it sent them back)
        let Some(m) = app.lake.cat.meta(&crate::store::table_key(table)).await? else { return said };
        if !crate::rules::Table::same(rows.table(), &m.rules()?) {
            return said;
        }
        let own: crate::links::Own = [(table.to_string(), crate::links::as_kept(&m, &[], std::slice::from_ref(rows.rows()))?)].into();
        let parents = Box::pin(crate::links::again(&app.lake, &own, &|_, _| true)).await?.remove(table).unwrap_or_default();
        let again = rows.into_owned().read_at(parents);
        said = crate::log::placed_as(placed.clone(), app.log()?.append_shaped(table.to_string(), src.clone(), again.clone())).await;
        rows = std::borrow::Cow::Owned(again);
        // (a client that numbers its batches with no `prev` may have had a later one in meanwhile, whose mark answers for this one,
        // which isn't in: never told it is)
        if src.door && src.prev.is_none() && said.as_ref().is_ok_and(|a| a.duplicate) {
            return Err(crate::codes::coded("40001", crate::log::stale(table)));
        }
    }
    said
}

/// Do the rows' table's FOREIGN KEYs hold them to a parent (an enforced one)?
fn holds(rows: &Shaped) -> bool { rows.table().links.iter().any(|l| l.enforced) }

/// The answer of a batch at a door that pipelines (Kafka's, Flight's), read in the order they were sent: one overtaken on its way
/// to the leader by the batch after it goes again (`Log::sent_again`), and is looked up again if it is sent back then (`looked_again`).
#[cfg(feature = "doors")]
pub async fn in_order(app: &App, said: Result<Ack>, table: &str, src: &Src, rows: &Shaped) -> Result<Ack> {
    let said = app.log()?.sent_again(said, table, src, rows).await;
    looked_again(app, table, src, rows, None, said).await
}

/// What a writer asks of its caller's rights on its table.
pub enum Ask {
    /// A row door's load (COPY, Kafka's produce, Flight's DoPut, `/append`): what `may` asks, before the first batch and
    /// again for each (so a grant taken back stops a load at its next batch), with `deletes` or a batch's rows marked
    /// `_deleted` asking DELETE.
    Load { deletes: bool },
    /// SQL's own write: its statement's actions (`rights::asks`), as `rights::may_write` asks them: it reads the rows it
    /// changes through its writer's filters on them (`change.rs`), so those filters don't refuse it.
    Sql(Vec<crate::rights::Action>),
    /// A door that hands over a query whose rows are written as files (`/insert`, `Writer::stage`): INSERT, as a door asks
    /// it (`Via::Door`), so a filter on the rows its caller may insert refuses it: its rows aren't held one by one.
    Files,
}

impl Ask {
    /// Asked of `who` for `table` (as the catalog names it), with its entry once read;
    /// `marked`: the batch marks a row `_deleted`.
    fn asked(&self, who: &Principal, table: &str, meta: Option<&TableMeta>, marked: bool) -> Result<()> {
        match self {
            Ask::Load { deletes } => may(who, table, meta, *deletes || marked),
            // (a replace's rows go into the table it stages, which no statement names (`sys::hidden`): its statement was asked
            // at its door, as CREATE OR REPLACE TABLE, and its rows are asked for nothing more, as before the Writer)
            Ask::Sql(_) if crate::sys::staged_for(table).is_some() => Ok(()),
            Ask::Sql(actions) => actions.iter().try_for_each(|a| crate::rights::may_via(who, *a, crate::rights::Object::Table(table), crate::rights::Via::Sql)),
            Ask::Files => crate::rights::may_via(who, crate::rights::Action::Insert, crate::rights::Object::Table(table), crate::rights::Via::Door),
        }
    }

    /// What it asks of a table with this entry (`asked`'s actions), for another database's named grants (`users::named_there`).
    fn actions(&self, meta: &TableMeta, marked: bool) -> Vec<crate::rights::Action> {
        match self {
            Ask::Load { deletes } => load(Some(meta), *deletes || marked).collect(),
            Ask::Sql(actions) => actions.clone(),
            Ask::Files => vec![crate::rights::Action::Insert],
        }
    }
}

/// Another database's table: a grant here filtering the rows of what a batch asks (`actions`) refuses it, since its rows are
/// written there, where the filter isn't checked (`write::filtered_there`), but for INSERT's on an agent's own branch's table,
/// its grant here (`Scope::own`), which `shape` checks.
fn unfiltered_there(scope: &crate::rights::Scope, table: &str, actions: &[crate::rights::Action]) -> Result<(), Refused> {
    let name = crate::auth::catalog_name(table);
    let own = scope.own(&name).is_some();
    match actions.iter().filter_map(|a| a.privilege()).any(|p| !(own && p == crate::rights::Privilege::Insert) && scope.rows_named(&p, &name).is_some()) {
        true => Err(Refused::Rights(crate::write::filtered_there(table))),
        false => Ok(()),
    }
}

/// A write into one table, opened by one caller.
pub struct Writer {
    app: App,
    who: Principal, // (its door's caller, given: never read off the task)
    table: String,
    /// Another database's table (an agent's branch, step 6 piece 6d-2): that database, and the table's name there. None:
    /// this database's.
    there: Option<(Arc<crate::store::Lake>, String)>,
    meta: Arc<TableMeta>,
    rules: Arc<crate::rules::Table>,
    how: How,
    ask: Ask,
    at: Option<chrono::DateTime<chrono::Utc>>, // `now()` in a DEFAULT; none: each batch's own
    copies: bool, // (`copying`)
}

/// A table's rules for a row door or Kafka's produce, or why its rows don't go through Pondra's log, by name (12-13 audit L12).
pub(crate) fn door_rules(table: &str, meta: &Arc<TableMeta>) -> Result<Arc<crate::rules::Table>> {
    match meta.kept_by() {
        Some(f) => Err(TableMeta::kept_elsewhere(table, f, "rows a row door sends (Flight, /append, /insert, Kafka, COPY FROM STDIN) aren't taken on it yet: INSERT or COPY INTO writes them")),
        None => meta.rules(),
    }
}

impl Writer {
    /// `table` for `who`, written as `how` says. The caller's rights come first, so a caller without them learns
    /// nothing of the table, not even whether it is there. Then its entry (a follower catches up first: `entry`),
    /// then the rights the entry asks for (UPDATE, for a keyed table).
    ///
    /// Another database's table, named in full (a door places its name by the session's path, `path::table`: an agent's
    /// `t` is its branch's), is written there, through its own leader (`queue`), when that database opens to the caller
    /// (`users::across`: its own branch to an agent) and no grant here filters the rows it asks for (`unfiltered_there`).
    pub async fn open(app: &App, who: Principal, table: &str, how: How, ask: Ask) -> Result<Writer, Refused> {
        let name = crate::auth::catalog_name(table);
        ask.asked(&who, &name, None, false).map_err(Refused::Rights)?;
        let (other, local) = crate::ddl::resolve(&app.lake, table).await.map_err(Refused::Table)?;
        let Some(other) = other else {
            let there = entry(app, table).await.map_err(Refused::Table)?;
            let meta = there.ok_or_else(|| Refused::Table(anyhow::anyhow!("no table {table}")))?;
            let rules = door_rules(table, &meta).map_err(Refused::Table)?;
            return Self::with(app, who, table, meta, rules, how, ask);
        };
        let scope = who.scope.clone();
        let ns = table.split('.').next().unwrap_or_default();
        crate::users::across(&app.lake, &other, ns, &scope).await.map_err(Refused::Rights)?;
        let meta = other.table_meta(&local).await.map_err(Refused::Table)?;
        let actions = ask.actions(&meta, false);
        crate::users::named_there(ns, &local, &actions, &scope).map_err(Refused::Rights)?; // (as SQL's: `users::across_write`)
        unfiltered_there(&scope, table, &actions)?;
        let rules = door_rules(&local, &meta).map_err(Refused::Table)?;
        let mut w = Self::with(app, who, table, meta, rules, how, ask)?;
        w.there = Some((other, local));
        Ok(w)
    }

    /// The same, for a caller that has read the table's entry itself (Kafka once for a topic's partitions, SQL's statement).
    pub fn with(app: &App, who: Principal, table: &str, meta: Arc<TableMeta>, rules: Arc<crate::rules::Table>, how: How, ask: Ask) -> Result<Writer, Refused> {
        ask.asked(&who, &crate::auth::catalog_name(table), Some(&meta), false).map_err(Refused::Rights)?;
        crate::history::resolved(table, &meta.object_id.0); // (the table it writes, as its statement's history keeps it: `write_ids`)
        Ok(Writer { app: app.clone(), who, table: table.to_string(), there: None, meta, rules, how, ask, at: None, copies: false })
    }

    /// The same, for the rows of the table this one is made of (`replace::copy_rows`), in several batches: `now()` in a DEFAULT is
    /// `at`, one instant in all of them, and no row there is left out (`defaults::Node::copying`).
    pub(crate) fn copying(self, at: Option<chrono::DateTime<chrono::Utc>>) -> Writer { Writer { at, copies: true, ..self } }

    /// `open`, for a row door's load (Flight's DoPut, `/append`): its rows by name (`How::Load`), and a load's rights
    /// (`Ask::Load`: DELETE asked of a batch that marks a row `_deleted`).
    pub async fn open_load(app: &App, who: Principal, table: &str) -> Result<Writer, Refused> { Self::open(app, who, table, How::Load, Ask::Load { deletes: false }).await }

    /// `open`, for a door that hands over a query whose rows are written as files (`/insert`, `stage`): its rows by name
    /// (`How::Load`), and a door's INSERT (`Ask::Files`).
    #[cfg(feature = "doors")]
    pub async fn open_files(app: &App, who: Principal, table: &str) -> Result<Writer, Refused> { Self::open(app, who, table, How::Load, Ask::Files).await }

    /// The table's entry, for a door that reads its wire against it (Kafka's and JSON's rows without a key).
    pub fn meta(&self) -> &Arc<TableMeta> { &self.meta }

    /// Its table's name.
    pub fn table(&self) -> &str { &self.table }

    /// The table's rules: its columns under SQL's names (ADR-022), for a door's decoding.
    pub fn rules(&self) -> &Arc<crate::rules::Table> { &self.rules }

    /// The same writer over its table as it is now: a column added through another node a moment ago may not be in this node's
    /// catalog yet, so a door looks again here before it refuses a name the table hasn't (as `entry` does for a table).
    pub async fn as_now(self) -> Result<Writer, Refused> {
        crate::write::seen_here(&self.app).await;
        Self::open(&self.app, self.who, &self.table, self.how, self.ask).await
    }

    /// The columns rows of `given`'s leave out, which take their DEFAULT (`rules::left_out`): a door's Arrow batch's. A column the
    /// table hasn't is refused, as INSERT refuses one (42703), and a STRUCT's field its column hasn't; `ignore_unknown` leaves both out.
    pub fn left_out(&self, given: &datafusion::arrow::datatypes::Schema, ignore_unknown: bool) -> Result<crate::rules::LeftOut> {
        let lost = |f: &Arc<datafusion::arrow::datatypes::Field>| match self.rules.schema.column_with_name(f.name()) {
            Some((_, own)) => crate::leaves::left_out(f.data_type(), own.data_type()).map(String::from),
            None => Some(f.name().clone()),
        };
        if let Some(name) = given.fields().iter().filter(|_| !ignore_unknown).find_map(lost) {
            return Err(self.no_column(&name));
        }
        let names: Vec<String> = given.fields().iter().map(|f| f.name().clone()).collect();
        Ok(crate::rules::left_out(&self.rules, &names))
    }

    /// The refusal of rows that give `name`, which the table has no column for, or a STRUCT of it no field: 42703, as INSERT's.
    fn no_column(&self, name: &str) -> anyhow::Error {
        let columns: Vec<String> = self.rules.columns.iter().map(|c| c.name.clone()).collect();
        let what = match self.rules.schema.fields().iter().any(|f| f.data_type().is_nested()) {
            true => "column or field",
            false => "column",
        };
        crate::rules::rows::no_column(what, name, &self.table, &columns, &self.who.scope)
    }

    /// Does the table reference itself through a FOREIGN KEY (`rules::Table::self_linked`, by the name it has where the rows go)?
    pub fn self_linked(&self) -> bool { self.rules.self_linked(self.placed().1) }

    /// The lake the table is in and its name there: another database's by its own name (an agent's branch's), else this one's.
    fn placed(&self) -> (&crate::store::Lake, &str) {
        match &self.there {
            Some((other, local)) => (&**other, local.as_str()),
            None => (&*self.app.lake, self.table.as_str()),
        }
    }

    /// `e`, a row's or the log's refusal: of another database's table where that is the writer's (`codes::there`).
    fn said_of(&self, e: anyhow::Error) -> anyhow::Error {
        match &self.there {
            Some(_) => crate::codes::there(e, self.table.split('.').next().unwrap_or_default()),
            None => e,
        }
    }

    /// One batch: `shape`, then `queue`.
    pub async fn put(&self, rows: Rows, src: Src) -> Result<Queued, Refused> {
        let shaped = self.shape(rows).await?;
        self.queue(shaped, src).await
    }

    /// What a door was sent (`/append`'s body) as the table's rows: an Arrow stream's columns by name, cast to the table's types
    /// (pandas, Polars and Arrow differ in string types), or NDJSON or a JSON list (integers round as SQL writes them: invariant 293); and the
    /// columns it leaves out, which take their DEFAULT, or are null (as in JSON), e.g. `_deleted`, or one added since: an Arrow
    /// batch's by its columns (`left_out`), a JSON row's key by row. Rows that can't be read as the table's are the sender's:
    /// 22P02, never the node's 500. A name the table has no column for is refused, so a misspelt one never loses its values:
    /// 42703, and `sent` still holds its rows; `ignore_unknown` leaves it out. What `put_sent` takes.
    pub fn read_sent(&self, sent: &mut Sent, ignore_unknown: bool) -> Result<(datafusion::arrow::record_batch::RecordBatch, crate::rules::LeftOut)> {
        let schema = &self.rules.schema; // (rows come under SQL's names; the log keeps stored ones: ADR-022)
        let refused = |e: anyhow::Error| match crate::codes::of(&e) {
            "54000" => e, // (more than there is room for: `sent::Unpacked`)
            _ => crate::codes::coded("22P02", format!("the rows can't be read as {}'s: {}", self.table, crate::codes::said(&e))),
        };
        Ok(match sent {
            Sent::Arrow(read) => {
                let left_out = match read {
                    Ok((given, _)) => self.left_out(given, ignore_unknown)?,
                    Err(_) => crate::rules::LeftOut::None, // (refused below)
                };
                let (given, batches) = std::mem::replace(read, Err(anyhow::anyhow!("rows read once"))).map_err(refused)?;
                let bytes = batches.iter().map(crate::answer::size).sum();
                (crate::machine::own_work(bytes, || crate::rules::fit::joined(&given, batches, schema, bytes)).map_err(refused)?, left_out)
            }
            Sent::Json(text) => {
                *text = crate::json_lines::listed(std::mem::take(text)).map_err(|e| refused(anyhow::anyhow!(e)))?;
                let batch = match ignore_unknown {
                    true => crate::json_rows::from_json(text, schema),
                    false => crate::json_rows::from_json_known(text, schema),
                };
                let batch = batch.map_err(|e| match crate::json_rows::unknown_key(&e) {
                    Some(key) => self.no_column(key),
                    None => refused(e),
                })?;
                let left_out = match self.rules.fills() {
                    true => crate::rules::LeftOut::PerRow(crate::rules::absent_keys(&self.meta, text)?), // (a JSON row without the key)
                    false => crate::rules::LeftOut::None,
                };
                (batch, left_out)
            }
        })
    }

    /// `put`, for a batch a door was sent (Flight's DoPut, `/append`): its columns by name, those it leaves out
    /// (`left_out`, as `Writer::left_out` finds them) taking their DEFAULT, as seq `seq` of its client's producer (none:
    /// ""), after `prev`: a door's producer, whose mark is the table's (`log::Src::door`).
    pub async fn put_sent(&self, batch: datafusion::arrow::record_batch::RecordBatch, left_out: crate::rules::LeftOut, producer: String, seq: u64, prev: Option<u64>) -> Result<Queued, Refused> {
        self.put(Rows::Named(batch, left_out), Src { producer, seq, prev, door: true, for_table: None, by: None, keys: None }).await
    }

    /// One batch shaped for the table. First `rules::shape`: the columns it leaves out take their DEFAULT, the rest are
    /// cast to the table's types, and its checks run. Then a load's rights again, now that it is known whether any row is
    /// marked `_deleted`, and each row it inserts against the caller's filter on the rows it may insert (`write::held`):
    /// not a change's new versions (`How::Change`), whose rows the caller's filters read before it changed them, and whose
    /// inserted rows (a MERGE's, an upsert's) were checked as it proposed them (`change::proposed_rows`). A caller that
    /// sees the rows before they go (RETURNING) or checks them against others' (a key's lock) has them here.
    pub fn shape(&self, rows: Rows) -> impl Future<Output = Result<Shaped, Refused>> + Send + '_ { self.shape_over(rows, None) }

    /// `shape`, of a change's new rows, over the old ones they replace (`had`: their FOREIGN KEYs ask for the keys it changed).
    pub(crate) async fn shape_over(&self, rows: Rows, had: Option<&crate::links::Had>) -> Result<Shaped, Refused> {
        // (its DEFAULTs run for its scope, so an identity's or a default's `nextval` moves its sequence for whoever may move
        // it, `seq::may_move`: the writer's, given in hand, not read off the task; a door that holds its caller in hand, as
        // Postgres's COPY between its messages does, has it here)
        // (another database's table: its DEFAULTs' and identities' sequences are that database's, moved by the caller's grants on
        // its tables here)
        let (lake, table) = self.placed();
        let mut node = crate::defaults::Node::at(lake, &self.who.scope, self.at).copying(self.copies).over(had);
        if self.there.is_some() {
            node = node.of_database(&self.app.lake, self.table.split('.').next().unwrap_or_default());
        }
        let shaped = crate::rules::shape(&self.rules, table, rows, self.how, &node).await.map_err(|e| Refused::Rows(self.said_of(e)))?;
        let name = crate::auth::catalog_name(&self.table);
        if let Ask::Load { .. } = self.ask {
            let marked = shaped.rows().column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>()).is_some_and(|d| d.true_count() > 0);
            self.ask.asked(&self.who, &name, Some(&self.meta), marked).map_err(Refused::Rights)?;
            if let (Some((_, local)), true) = (&self.there, marked) {
                // (another database's table: DELETE named there too, as `open` asked the rest)
                let ns = self.table.split('.').next().unwrap_or_default();
                let (scope, actions) = (&self.who.scope, self.ask.actions(&self.meta, true));
                crate::users::named_there(ns, local, &actions, scope).map_err(Refused::Rights)?;
                unfiltered_there(scope, &self.table, &actions)?;
            }
        }
        // (the caller's: a door's COPY between its messages holds its caller in hand)
        if !matches!(self.how, How::Change) {
            let checked = self.who.scope.own(&name).unwrap_or(name); // (its branch's table: its grants here, `Scope::own`)
            crate::write::held(&self.app.lake, &checked, shaped.rows(), &self.rules.typed, &self.who.scope).await.map_err(Refused::Rights)?;
        }
        Ok(shaped)
    }

    /// Rows `shape` made, into the log's queue, with the rows their checks' findings make (`views::table_checked`), which
    /// commit with them. They name their caller as who made them (`Principal::author`, W1), unless `src` names someone already
    /// (a COPY's, under its statement's id).
    pub async fn queue(&self, shaped: Shaped, mut src: Src) -> Result<Queued, Refused> {
        if src.by.is_none() {
            src.by = Some(self.who.author());
        }
        let shaped = match shaped.expected().is_empty() {
            true => shaped,
            false => {
                let derived = crate::views::table_checked(&self.meta, self.placed().1, &src.producer, shaped.expected()).map_err(Refused::Rows)?; // (another database's: by its own name there, as SQL's write names it)
                shaped.with_derived(derived)
            }
        };
        if let Some((other, table)) = &self.there {
            // (another database's: through its leader's log, answered once in, so its ack is ready)
            let placed = crate::log::placed_for(&self.table); // (a COPY's without a column list: by the order of the columns there)
            // (its future on the heap: 66 KB, which every door's write would hold for this rare one)
            let ack = Box::pin(crate::write::flush_there(other, table, &self.meta, &shaped, src.clone(), placed)).await.map_err(|e| Refused::Log(self.said_of(e)))?;
            return Ok(Queued { ack: Box::pin(std::future::ready(Ok(ack))), src, rows: shaped });
        }
        let (log, placed) = (self.app.log().map_err(Refused::Log)?, crate::log::placed());
        let ack = log.queue_shaped(self.table.clone(), src.clone(), shaped.clone()).await.map_err(Refused::Log)?;
        // (rows held to a parent look it up again by themselves; a change's are worked out again whole by their statement, `txn::autocommit`)
        let ack: Pin<Box<dyn Future<Output = Result<Ack>> + Send>> = match holds(&shaped) && !matches!(self.how, How::Change) {
            true => {
                let (app, table, src, rows) = (self.app.clone(), self.table.clone(), src.clone(), shaped.clone());
                Box::pin(async move {
                    let said = ack.await;
                    looked_again(&app, &table, &src, &rows, placed, said).await
                })
            }
            false => Box::pin(ack),
        };
        Ok(Queued { ack, src, rows: shaped })
    }

    /// A statement's rows as their query gave them (`raw`, by position; None: it gave none), the whole way in: shaped once (each jsonb
    /// in its own form, so `RETURNING` answers what is held), queued under `producer`, and committed. Its answer.
    pub(crate) async fn insert(&self, raw: Option<RecordBatch>, producer: String) -> Result<Value> {
        let rows = self.shape(crate::write::positional(&self.rules, raw)).await?;
        crate::returning::wrote(&[], std::slice::from_ref(rows.rows())).await?;
        let n = rows.rows().num_rows();
        let ack = self.queue(rows, Src { producer, seq: 1, prev: None, door: false, for_table: self.meta.whose(), by: None, keys: None }).await?.ack.await?;
        Ok(if ack.duplicate { json!({"duplicate": true}) } else { json!({"rows": n}) })
    }

    /// A bulk write's end, beside `queue`: `query` runs here in `ctx`. While its rows are few they are held, and go into the log as a
    /// VALUES's do (`insert`), so small ones leave no file each; else each batch is shaped as a load's (`write::write_rows`,
    /// `rules::shape`) and written as Parquet into the table's folder, for the leader to record with `job`
    /// (`App::record_files`). Either way under `job`'s one mark, so a resend whose rows are many by then is a duplicate still.
    /// Out of memory, it runs once more, frugally (`query::frugally`). `stamp`: the rows' commit number and time, reserved
    /// only for rows written as files. Its rights were asked as it opened: a door's (`Ask::Files`) refuse a caller under a
    /// filter on the rows it may insert, and SQL's statement comes here only when no such filter holds (`write::on_node_as`).
    pub async fn stage(&mut self, ctx: &datafusion::prelude::SessionContext, query: &str, job: &str, stamp: &crate::write::Stamp<'_>) -> Result<Staged> {
        if self.there.is_some() {
            return Err(crate::codes::coded("0A000", format!("{}: another database's table takes a door's rows a batch at a time (`/append`, COPY, DoPut), or SQL's INSERT … SELECT", self.table)));
        }
        // (its DEFAULTs' `nextval` moves sequences for its scope, which the session `ctx` carries, as `shape`'s do)
        Ok(match crate::write::rows_or_files(&self.app.lake, ctx, &self.table, query, job, stamp).await.map_err(Refused::Rows)? {
            None => Staged::In(json!({"duplicate": true})),
            Some(crate::write::Ran::Files(files)) => Staged::Files(files),
            Some(crate::write::Ran::Few(rows, at)) => {
                self.at = at;
                Staged::In(self.insert(rows, format!("job:{job}")).await?)
            }
        })
    }
}

/// What a bulk write came to (`Writer::stage`).
pub enum Staged {
    /// Its files, for the leader to record (`App::record_files`).
    Files(crate::write::Files),
    /// In already: its rows, few, in the log, or its job was recorded before. Its answer.
    In(Value),
}

#[cfg(all(test, feature = "doors"))]
mod tests {
    use super::*;

    /// A load's body is read as it comes, in whatever pieces: JSON's text whole, and an Arrow stream that isn't one refused only
    /// once it was read to its end. One that breaks off, or passes the most a body has, is refused.
    #[tokio::test]
    async fn a_loads_body_is_read_to_its_end_or_refused() {
        type Piece = Result<bytes::Bytes, String>;
        let read = |pieces: Vec<Piece>, size: u64, arrow: bool| Sent::read(futures::stream::iter(pieces), size, arrow);
        let pieces = |n: usize, of: &'static [u8]| vec![Ok(bytes::Bytes::from_static(of)); n];
        for size in [0, 9, 27, u64::MAX] {
            let Ok(Sent::Json(text)) = read(pieces(3, b"{\"v\": 1}\n"), size, false).await else { panic!("a text") };
            assert_eq!(text, "{\"v\": 1}\n".repeat(3));
        }
        assert!(matches!(read(vec![], 0, true).await, Ok(Sent::Arrow(Err(_)))), "a stream with no schema");
        assert!(matches!(read(pieces(3, b"not one"), 21, true).await, Ok(Sent::Arrow(Err(_)))), "a small one, here whole");
        let left = std::sync::atomic::AtomicUsize::new(3);
        let body = futures::StreamExt::map(futures::stream::iter(pieces(3, b"not an Arrow stream, nor the start of one")), |p: Piece| {
            left.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            p
        });
        assert!(matches!(Sent::read(body, 0, true).await, Ok(Sent::Arrow(Err(_)))));
        assert_eq!(left.into_inner(), 0, "read to its end");
        let code = |r: Result<Sent>| crate::codes::of(&r.err().expect("refused"));
        for arrow in [true, false] {
            assert_eq!(code(read(vec![Ok(bytes::Bytes::from_static(b"{")), Err("reset".into())], 0, arrow).await), "08006");
        }
        let piece = bytes::Bytes::from(vec![0u8; 64 << 20]);
        assert_eq!(code(read(vec![Ok(piece); 17], 0, true).await), "54000");
    }

    /// Rows handed over in process are the lake's own: none of their memory is the program's.
    #[test]
    fn rows_handed_over_are_copied() {
        use datafusion::arrow::array::{Array, ArrayRef, Int64Array};
        let given: ArrayRef = Arc::new(Int64Array::from_iter_values(0..9));
        let rows = datafusion::arrow::record_batch::RecordBatch::try_from_iter([("x", given.slice(2, 5))]).expect("a batch");
        let Ok(Sent::Arrow(Ok((schema, kept)))) = Sent::handed(std::slice::from_ref(&rows)) else { panic!("rows") };
        assert_eq!((schema, &kept[..]), (rows.schema(), std::slice::from_ref(&rows)));
        let at = |c: &ArrayRef| c.to_data().buffers()[0].as_ptr();
        assert_ne!(at(kept[0].column(0)), at(rows.column(0)));
    }
}
