//! Backups (ADR-070): a backup is a lake. `BACKUP DATABASE [name] TO 'url'` pins the database,
//! then the backup's own leader (a `pondra lead` of its own when nobody leads it, as a branch's
//! first commit is made) reads the database's catalog at a version that holds the pin, copies every
//! object that version names and the backup doesn't have yet, and writes the whole catalog in one
//! commit. Run again, it copies only what is new; what a run no longer names stays for the
//! backup's retention, so a restore reads any run it keeps. A backup is read-only to everything
//! but its next run (`frozen`); `RESTORE DATABASE` (or `pondra restore`) copies a run into a lake
//! of its own.

use pondra_base::sorts::Sorts;
use crate::ddl::Ddl;
use crate::store::{json, DataFile, Lake, Segment, Store, TableMeta};
use crate::write::Request;
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;

/// The catalog entry that makes a lake a backup (the catalog's rule for one: `frozen.rs`).
pub use crate::frozen::KEY;

/// A backup's record in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: KEY, owner: "backup", holds: "the mark that makes a lake a backup" }];
/// Where each run's catalog is kept (a restore of an earlier run reads it), and the mark of a run
/// under way.
const RUNS: &str = "_backups";
const DAY_MS: u64 = 86_400_000;

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Backup {
    pub source: String,
    pub retention_days: u64,
    pub runs: Vec<Run>,
    /// Objects the newest run no longer names, and since when: deleted once past the retention
    /// (and older than every pin in the backup: a clone of it may read them).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub garbage: Vec<(String, u64)>,
}

/// One run: when, the source's commit it read, its catalog's object, and what it copied.
#[derive(Serialize, Deserialize, Clone)]
pub struct Run {
    pub ms: u64,
    pub commit: u64,
    pub next: u64,
    pub block: u64,
    pub catalog: String,
    pub tables: u64,
    pub objects: u64,
    pub bytes: u64,
    pub copied: u64,
    pub copied_bytes: u64,
}

/// What a lake's leader is asked to do: take a run of `source` (pinned there as `pin`) into this
/// backup, or (`restore`) make this new lake the backup at `source` as of its newest run at or
/// before `at` (None: its newest).
#[derive(Serialize, Deserialize, Clone)]
pub struct Take {
    pub source: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_days: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restore: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
    /// The place was empty when the statement asked: this run makes the lake. (A lake with only its own
    /// keys that someone made, as `pondra serve` makes one, is not a backup's to take over.)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fresh: bool,
}

/// Keys that are each lake's own, never carried from one to another: its counters, format and
/// members, its own keys (a backup never holds the key its source's nodes sign each other in with),
/// a branch's bases and a backup's entry, an apply under way, the pins others hold in it, and what
/// it published to Delta and Iceberg (a restored lake publishes anew).
fn own(k: &str) -> bool {
    matches!(k, "c" | "n" | "b" | "m" | "mt" | "format" | "dl" | KEY | crate::records::LAKE_KEYS | crate::store::QUIET | crate::branch::BASES | crate::branch::IDENTITY)
        || ["pn/", "x/", "i/"].iter().any(|p| k.starts_with(p))
}

pub use crate::frozen::{frozen, refused};

/// What a backup's leader still takes: a run, pins (a clone of it, a backup of it), and a backup of
/// it somewhere else, and a door's ask for a table whole (`tier::whole` refuses it by name when the table has changed rows
/// its files still hold, since a backup's tables never change).
pub fn allowed(req: &Request) -> bool {
    matches!(req, Request::Ddl(Ddl::Backup(_) | Ddl::Pin { .. } | Ddl::Unpin { .. } | Ddl::BackupDatabase { .. }, ..) | Request::Whole(_))
}

/// A statement a backup's nodes take: one that only reads it (COPY … TO files outside it, a backup
/// of it somewhere else).
pub fn reads_only(stmt: &crate::write::Stmt) -> bool {
    use crate::write::Stmt;
    matches!(stmt, Stmt::CopyTo(..)) || matches!(stmt, Stmt::Ddl(ds) if ds.iter().all(|d| matches!(d, Ddl::BackupDatabase { .. })))
}

/// When a backup's pins were last looked at (`tend`, hourly).
#[derive(Default)]
pub struct Tended(std::sync::Mutex<u64>);

impl crate::lake_state::LakeState for Tended {
    const NAME: &'static str = "backups";
    const ABOUT: &'static str = "when its backups' pins were last looked at (hourly)";
    fn make() -> Self { Tended::default() }
}

/// A backup's leader, in place of a tiering round: its tables never change, so only its readers
/// (its clones' pins) are kept as a lake keeps them, hourly: one on lease that wasn't renewed goes, and one whose
/// clone is gone (`pins::lapse`, `sweep`).
pub async fn tend(lake: &Lake) -> Result<()> {
    let tended = lake.state::<Tended>()?;
    let now = crate::log::now_ms();
    {
        let mut looked = tended.0.lock().unwrap();
        if *looked + 3_600_000 > now {
            return Ok(());
        }
        *looked = now;
    }
    crate::pins::lapse(lake).await?;
    crate::pins::sweep(lake).await
}

// ---------------------------------------------------------------- the statements

/// BACKUP and RESTORE DATABASE, on the node the statement reached (`write.rs`'s DDL loop), so that the
/// owner of that node decides the places on its own disk. `lock` is the leader's lock when this node
/// leads: a run takes long, and only a pin and an attachment take the lock, for a moment. Without it,
/// the pin and the attachment go to the leader as DDL.
pub async fn statement(lake: &Lake, lock: Option<&crate::lake_lock::LakeLock>, d: Ddl, scope: &crate::rights::Scope) -> Result<Value> {
    match d {
        Ddl::BackupDatabase { database, to, retention_days } => backup(lake, lock, database.as_deref(), &to, retention_days, scope).await,
        Ddl::RestoreDatabase { name, from, dir, at } => {
            crate::ddl::attachable(lake, &name, true).await?; // (before anything is copied)
            crate::ext::owners_only(&from, format!("RESTORE … FROM {from}: a path on the server's own disk, which only the node's owner restores from (the `pondra` shell, `pondra sql`, `connect()` of a lake): restore from a bucket (s3://, gs://, az://)"))?;
            if let Some(d) = &dir {
                crate::ext::owners_only(d, format!("RESTORE … LOCATION {d}: a path on the server's own disk, which only the node's owner restores into (the `pondra` shell, `pondra sql`, `connect()` of a lake): restore into a bucket (s3://, gs://, az://), or leave LOCATION out to restore beside this database"))?;
            }
            let to = crate::ddl::full(&dir.unwrap_or_else(|| crate::ddl::beside(&lake.url, &name)))?;
            apart(lake, &to)?;
            for place in [&crate::ddl::full(&from)?, &to] {
                crate::ext::reach_place(lake, place, scope).await?; // (a backup in another bucket: the secret that reaches it)
            }
            let mut out = restore(&from, &to, at, &lake.node).await?;
            let attach = Ddl::Attach { name: name.clone(), dir: to, read_only: false, endpoint: None };
            match lock {
                Some(lock) => {
                    let _guard = lock.lock().await;
                    crate::ddl::apply(lake, attach, &crate::auth::Principal::node()).await?; // (the node's own: it attaches what it restored)
                }
                None => {
                    Box::pin(crate::write::send(&lake.url, Request::Ddl(attach, None, None), &lake.node)).await?; // (the leader attaches it, under its lock; boxed: `send` leads back here)
                }
            }
            out["attached"] = name.into();
            Ok(out)
        }
        _ => anyhow::bail!("only BACKUP and RESTORE DATABASE are run by backup::statement"),
    }
}

/// A backup or a restored lake goes in a place of its own: never inside this lake or one attached
/// here, nor around one (their own collection of what they don't name would take its objects). A
/// backup attached here, to be read, takes its next run.
pub(crate) fn apart(lake: &Lake, to: &str) -> Result<()> {
    let mut lakes = vec![lake.arc()];
    lakes.extend(lake.attached.read().unwrap().iter().map(|(_, l)| l.clone()));
    for l in lakes.iter().filter(|l| !(l.url == to && frozen(l))) {
        ensure!(to != l.url && !to.starts_with(&format!("{}/", l.url)), crate::codes::coded("22023", format!("{to} is inside the database at {}: put it in a place of its own", l.url)));
        ensure!(!l.url.starts_with(&format!("{to}/")), crate::codes::coded("22023", format!("{to} holds the database at {}: put it in a place of its own", l.url)));
    }
    Ok(())
}

/// `BACKUP DATABASE [name] TO 'url'`: the database pinned (by its leader: this one, or an attached
/// database's), the run asked of the backup's leader, the pin let go.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn backup<'a>(lake: &'a Lake, lock: Option<&'a crate::lake_lock::LakeLock>, database: Option<&'a str>, to: &'a str, retention_days: Option<u64>, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(backup_body(lake, lock, database, to, retention_days, scope))
}

/// `backup`'s body, as its box polls it.
async fn backup_body(lake: &Lake, lock: Option<&crate::lake_lock::LakeLock>, database: Option<&str>, to: &str, retention_days: Option<u64>, scope: &crate::rights::Scope) -> Result<Value> {
    let source = match database.map(crate::text::database) {
        None => lake.arc(),
        Some(n) if n == crate::ddl::lake_name(lake) => lake.arc(),
        Some(n) => {
            let other = lake.attached.read().unwrap().iter().find(|(a, _)| *a == n).map(|(_, l)| l.clone());
            let other = other.ok_or_else(|| crate::codes::coded("3D000", format!("no database {n} here: a backup is of this database or one attached to it")))?;
            crate::users::across(lake, &other, &n, scope).await?; // (another database's own sign-in: invariant 240)
            other
        }
    };
    ensure!(source.node.reaches.of(&source.url).is_none(), crate::codes::coded("0A000", format!("{} is on another server: run its backup there", source.url)));
    ensure!(retention_days.is_none_or(|d| d > 0), crate::codes::coded("22023", "retention_days is at least 1"));
    let to = crate::ddl::full(to)?;
    crate::ext::owners_only(&to, format!("BACKUP … TO {to}: a path on the server's own disk, which only the node's owner backs up into (the `pondra` shell, `pondra sql`, `connect()` of a lake): back up to a bucket (s3://, gs://, az://)"))?;
    apart(lake, &to)?;
    crate::ext::reach_place(lake, &to, scope).await?; // (another bucket or provider: the secret whose SCOPE covers it)
    let fresh = empty(&to, Some(&lake.node.reaches)).await?; // (nothing there yet: this run makes the lake)
    ensure!(fresh || crate::ddl::has_catalog(&to, Some(&lake.node.reaches)).await?, crate::codes::coded("55000", format!("{to} holds other things: back up into a new place (or an empty folder)")));
    let pin = format!("{to}#backup");
    let take = Take { source: source.url.clone(), pin: pin.clone(), retention_days, restore: false, at: None, fresh };
    // (this lake pinned here, under its lock where this node leads it: its leader may be this process alone, a `pondra sql`
    // leading for a moment, which nothing else could reach; a node that doesn't lead it sends the pin to the leader)
    let here = source.url == lake.url;
    let ask = |d: Ddl| async {
        match lock.filter(|_| here) {
            Some(lock) => {
                let _guard = lock.lock().await;
                crate::ddl::apply(lake, d, &crate::auth::Principal::node()).await // (a pin: the node's own, as a leader takes it)
            }
            None => Box::pin(crate::write::send(&source.url, Request::Ddl(d, None, None), &lake.node)).await,
        }
    };
    let first = ask(Ddl::Pin { lake: pin.clone(), ms: None, lease: false, release: None, renewed: false, maker: None }).await.with_context(|| format!("pinning {}", source.url))?;
    let ms = first["ms"].as_u64();
    let renew = async {
        // (a pin whose lake isn't there is let go after an hour: `branch::sweep`)
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(20 * 60)).await;
            if let Err(e) = ask(Ddl::Pin { lake: pin.clone(), ms, lease: false, release: None, renewed: true, maker: None }).await {
                eprintln!("renewing the pin {pin} in {}: {e:#}", source.url);
            }
        }
    };
    let out = tokio::select! {
        // (a lake held in this process's memory is taken here: no `pondra lead` of its own can reach it)
        out = async { if crate::memory_lake::in_memory(&source.url) { take_here(&to, take, &lake.node).await } else { Box::pin(crate::write::send(&to, Request::Ddl(Ddl::Backup(take), None, None), &lake.node)).await } } => out, // (boxed: `send` leads back here through `deliver`)
        _ = renew => unreachable!(),
    };
    if let Err(e) = ask(Ddl::Unpin { lake: pin.clone() }).await {
        eprintln!("letting go of the pin {pin} in {}: {e:#} (its hourly sweep lets it go)", source.url);
    }
    out.with_context(|| format!("backing up {} to {to}", source.url))
}

/// A backup of a lake held in this process's memory, taken here: a `pondra lead` of its own can't reach that
/// memory (invariant 62's one exception). The backup is led for this run alone, as a one-off writer leads
/// (`write::deliver`): a term claimed with no address, its mark kept fresh, let go at the end. Its catalog's
/// writer is closed on every path, a panic's too, so no writer of another lake stays in this node for that
/// lake's next leader to fence.
pub(crate) async fn take_here(to: &str, t: Take, node: &std::sync::Arc<crate::node_state::NodeState>) -> Result<Value> {
    let store = crate::store::counted(crate::store::open_store(to, Some(&node.reaches))?.1, &node.metrics); // (its requests the node's: `Counted`)
    // (a term none holds, or that another one-off writer holds: waited for; a node serving the backup refuses)
    let term = crate::terms::claim_one_off(&store, |t| {
        ensure!(t.addr.is_empty(), crate::codes::coded("0A000", format!("{to} is served by a node, which can't read a lake in this process's memory: back up somewhere else, or stop that node")));
        Ok(())
    }, node.at(to))
    .await?;
    let marks = Marks(crate::terms::mark_every(&node.tasks, store.clone(), term.n)); // (it answers the bell, as its term says: `terms::deaf`)
    let out = match Lake::open(to, true, false, node.clone()).await {
        Ok(lake) => {
            let run = AssertUnwindSafe(take_led(&lake, t, term.n)).catch_unwind().await;
            drop(marks); // (its mark stops before the term is let go, so no mark lands after it)
            lake.leave(Some(term.n)).await;
            run
        }
        Err(e) => {
            drop(marks);
            crate::terms::step_down(&store, term.n, &node.claims, None).await;
            Ok(Err(e))
        }
    };
    match out {
        Ok(run) => run,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// A one-off writer's mark, kept fresh until it is dropped. Dropped with the run cancelled too, so the term
/// goes stale (as a crashed writer's does) rather than looking alive for ever: a dropped `JoinHandle` aborts nothing.
struct Marks(tokio::task::JoinHandle<()>);

impl Drop for Marks {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The run, led under `term` (a new leader recovers before it takes writes: invariant 15).
async fn take_led(lake: &Lake, t: Take, term: u64) -> Result<Value> {
    crate::replica::recover(lake, "", term, None).await?;
    take(lake, t).await
}

/// `RESTORE DATABASE name FROM 'url' [AT (TIMESTAMP => …)]` and `pondra restore`: a new lake at
/// `to`, made by its own leader from the backup's run. Only read from the backup: a backup on
/// storage that this machine may only read can be restored.
pub async fn restore(from: &str, to: &str, at: Option<u64>, node: &std::sync::Arc<crate::node_state::NodeState>) -> Result<Value> {
    let (from, to) = (crate::ddl::full(from)?, crate::ddl::full(to)?);
    let reaches = Some(&node.reaches); // (a place another bucket's secret covers: `ext::reach_place`)
    ensure!(crate::ddl::has_catalog(&from, reaches).await?, crate::codes::coded("3D000", format!("{from} holds no lake")));
    ensure!(!crate::ddl::has_catalog(&to, reaches).await?, crate::codes::coded("42P04", format!("a lake is at {to} already: restore into a new place")));
    ensure!(empty(&to, reaches).await?, crate::codes::coded("55000", format!("{to} holds other things: restore into a new place (or an empty folder)")));
    let take = Take { source: from, pin: String::new(), retention_days: None, restore: true, at, fresh: true }; // (checked empty above)
    let out = Box::pin(crate::write::send(&to, Request::Ddl(Ddl::Backup(take), None, None), node)).await;
    match out {
        Err(e) => Err(crate::ddl::never_was(&to, reaches, e).await.0),
        made => made,
    }
}

/// What a restore copies from a run's catalog: all but the keys a lake keeps of its own. `take` never puts
/// them in a run's catalog, so one that holds them (a tampered backup's `z/auth`, the source's signing key)
/// must not give the restored lake them. The counters, format and backup entry that `restore_into` sets itself
/// are among them.
fn carried(cat: &BTreeMap<String, Bytes>) -> Vec<(String, Vec<u8>)> {
    cat.iter().filter(|(k, _)| !own(k)).map(|(k, v)| (k.clone(), v.to_vec())).collect()
}

/// Nothing at `dir` yet (a restore that fails takes away what it made there, and only that), reached as `reaches` say.
pub(crate) async fn empty(dir: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<bool> {
    if !dir.contains("://") {
        let path = std::path::Path::new(dir);
        return Ok(!path.exists() || std::fs::read_dir(path)?.next().is_none());
    }
    let store = crate::store::open_store(dir, reaches)?.1;
    Ok(store.list(None).next().await.transpose()?.is_none())
}

/// A time a restore names: RFC 3339, `YYYY-MM-DD[ HH:MM:SS[.fff]]` (UTC), or milliseconds.
pub fn instant(s: &str) -> Result<u64> {
    let s = s.trim().trim_matches('\'');
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(ms);
    }
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(t.timestamp_millis() as u64);
    }
    for f in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M"] {
        if let Ok(t) = chrono::NaiveDateTime::parse_from_str(s, f) {
            return Ok(t.and_utc().timestamp_millis() as u64);
        }
    }
    let day = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").with_context(|| format!("{s}: a time is '2026-10-12 03:00:00' (UTC), RFC 3339 or milliseconds"))?;
    Ok(day.and_hms_opt(0, 0, 0).expect("midnight").and_utc().timestamp_millis() as u64)
}

// ---------------------------------------------------------------- the backup's leader

/// A backup's run that reached a node (its `/cluster/ddl`, or the inbox a node that lives drains), not the `pondra lead` the
/// statement started for a new place: only a later run of a backup the node holds (`take` checks its source) or one resuming.
/// A first run and a restore make a new lake in a place no node serves, after the statement's checks; one sent to a node
/// would choose what it copies in, from its own disk or with its own credentials (invariant 260).
pub(crate) fn sent(d: &Ddl) -> Result<()> {
    match d {
        Ddl::Backup(t) => ensure!(!t.fresh && !t.restore, crate::codes::coded("42501", "a backup's first run or a restore is led for its new place by the statement that asked (BACKUP DATABASE, RESTORE), never sent to a node")),
        Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => sent(then)?, // (what they wrap is applied as it is: ddl.rs)
        Ddl::Staged { step: crate::ddl::Step::Make(then), .. } => sent(then)?,
        Ddl::Remade { views, .. } => views.iter().try_for_each(sent)?,
        _ => {}
    }
    Ok(())
}

/// The backup's (or the restored lake's) leader: take the run.
pub async fn take(lake: &Lake, t: Take) -> Result<Value> {
    let mine = lake.cat.scan_raw("", "\x7f").await?;
    let kept: Option<Backup> = mine.get(KEY).map(|v| serde_json::from_slice(v)).transpose()?;
    if t.restore {
        if kept.is_some() || !mine.keys().all(|k| own(k)) {
            return Err(crate::codes::coded(crate::ddl::TAKEN, format!("a lake is at {} already: restore into a new place", lake.url)));
        }
        return restore_into(lake, &t).await;
    }
    let target = lake.store.clone();
    let running = Path::from(format!("{RUNS}/running"));
    let resuming = target.head(&running).await.is_ok();
    match &kept {
        Some(b) => ensure!(b.source == t.source, crate::codes::coded("55000", format!("{} is a backup of {}: back {} up somewhere else", lake.url, b.source, t.source))),
        // (a lake made for this backup holds only what every lake makes of its own, and what a first
        // run stopped half way copied; a lake with anything of its own would lose it. A lake someone
        // made before this run (`pondra serve`, say) holds its own keys and no data, which looks the
        // same: so it is taken only when the place was empty when asked, or a first run left its mark)
        None => ensure!(
            (t.fresh || resuming) && mine.keys().all(|k| own(k)) && (resuming || target.list(Some(&Path::from("files"))).next().await.is_none()), crate::codes::coded("55000", format!("a lake that isn't a backup is at {}: back up into a new place",
            lake.url))),
    }
    let source = Lake::open(&t.source, false, false, lake.node.clone()).await.with_context(|| format!("opening {}", t.source))?;
    let snap = crate::branch::snapshot(&source, &crate::branch::pin_key(&t.pin), 0).await?;
    let number = |k: &str| snap.get(k).and_then(|v| serde_json::from_slice::<u64>(v).ok()).unwrap_or(0);
    let (commit, next, block) = (number("c"), number("n").max(1), number("b"));
    // The source's catalog as the backup keeps it (a branch's base's files under `data/_bases/`),
    // and the objects it names: where each goes, and where it is in the source.
    let (cat, wanted, written) = placed(&source, &snap, &target).await?;
    let mut b = kept.unwrap_or_default();
    let have = paths(lake, &mine).await?;
    let held: BTreeSet<&String> = have.keys().chain(b.garbage.iter().map(|(p, _)| p)).collect();
    let mut copying: Vec<(String, String, Wanted)> = wanted.iter().filter(|(to, _)| !held.contains(to)).map(|(to, (from, w))| (to.clone(), from.clone(), *w)).collect();
    target.put(&running, Bytes::new().into()).await?;
    // The log's objects first: tiering lets them go once their rows are in files, which a pin
    // doesn't hold back, so they are copied while they are surely there; files the pin keeps.
    copying.order_by_key(|(_, _, w)| !w.log);
    let (copied, copied_bytes) = copy_all(&source, &target, copying, resuming).await?;
    let (files_copied, files_bytes) = workspace(&source, &target).await?;
    // Each run's catalog, as an object: a restore of an earlier run reads it.
    let ms = crate::log::now_ms();
    let catalog = format!("{RUNS}/{ms:013}-{commit}.json.zst");
    let packed: BTreeMap<&String, String> = cat.iter().map(|(k, v)| (k, B64.encode(v))).collect();
    put_new(&target, &catalog, zstd::encode_all(&json(&packed)[..], 3)?.into()).await?; // (a run's catalog: named by its time and commit)
    // One commit: the catalog as the source had it, what the backup named before and no longer
    // does (garbage, kept for the retention), the runs kept.
    b.source = t.source.clone();
    b.retention_days = t.retention_days.unwrap_or(if b.retention_days == 0 { 7 } else { b.retention_days });
    let names: BTreeSet<&String> = wanted.keys().chain(written.iter()).collect();
    b.garbage.retain(|(p, _)| !names.contains(p)); // (named again: a RESTORE TABLE of the source)
    let known: BTreeSet<String> = b.garbage.iter().map(|(p, _)| p.clone()).collect();
    b.garbage.extend(have.keys().filter(|p| !names.contains(p) && !known.contains(*p)).map(|p| (p.clone(), ms)));
    let keep_ms = b.retention_days * DAY_MS;
    let pins = crate::pins::held(lake).await?; // (what a reader of it still reads: a clone's files)
    let (gone, garbage): (Vec<_>, Vec<_>) = b.garbage.drain(..).partition(|(_, at)| ms >= at + keep_ms && pins.is_none_or(|p| *at < p.0));
    b.garbage = garbage;
    let (old, runs): (Vec<Run>, Vec<Run>) = b.runs.drain(..).partition(|r| ms >= r.ms + keep_ms && pins.is_none_or(|p| r.ms < p.0));
    b.runs = runs;
    let objects = (wanted.len() + written.len()) as u64;
    let bytes = wanted.values().map(|(_, w)| w.bytes).sum::<u64>();
    let tables = cat.keys().filter(|k| k.starts_with("t/") && !k.contains('$')).count() as u64; // (not the hidden `{t}$deleted`)
    b.runs.push(Run { ms, commit, next, block, catalog, tables, objects, bytes, copied: copied + files_copied, copied_bytes: copied_bytes + files_bytes });
    let mut puts: Vec<(String, Vec<u8>)> = cat.iter().map(|(k, v)| (k.clone(), v.to_vec())).collect();
    let n = |k: &str| mine.get(k).and_then(|v| serde_json::from_slice::<u64>(v).ok()).unwrap_or(0);
    puts.push(("n".into(), json(&next.max(n("n")))));
    puts.push(("b".into(), json(&block.max(n("b")))));
    // (its format is the newest of its runs': a release that can't read what a run holds refuses it)
    let format = |c: &BTreeMap<String, Bytes>| c.get("format").and_then(|v| serde_json::from_slice::<crate::format::Stamp>(v).ok()).unwrap_or_default();
    if format(&snap).format > format(&mine).format {
        puts.push(("format".into(), json(&format(&snap))));
    }
    puts.push((KEY.into(), json(&b)));
    let deletes: Vec<String> = mine.keys().filter(|k| !own(k) && !cat.contains_key(*k)).cloned().collect();
    lake.cat.start_after(commit).await;
    crate::frozen::run(lake.cat.commit(puts, &deletes)).await?;
    lake.cat.frozen.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = target.delete(&running).await;
    // What the retention let go, after the commit that stopped naming it. (A run stopped half way
    // leaves objects nothing names, which no later run knows of: they cost room, never a read.)
    let dead = gone.into_iter().map(|(p, _)| p).chain(old.into_iter().map(|r| r.catalog));
    futures::stream::iter(dead).for_each_concurrent(16, |p| { let target = target.clone(); async move { let _ = target.delete(&Path::from(p)).await; } }).await;
    let run = b.runs.last().expect("this run");
    Ok(j!({"backup": lake.url, "of": t.source, "run": when(run.ms), "tables": run.tables, "objects": run.objects, "bytes": run.bytes, "copied": run.copied, "copied_bytes": run.copied_bytes, "runs": b.runs.len()}))
}

/// A new lake's leader: the backup at `t.source` as of its newest run at or before `t.at`, copied
/// in. Its tasks are suspended (nothing a copy runs reaches the outside on its own: ALTER TASK …
/// RESUME), and it publishes to Delta and Iceberg anew.
async fn restore_into(lake: &Lake, t: &Take) -> Result<Value> {
    let backup = Lake::open(&t.source, false, false, lake.node.clone()).await.with_context(|| format!("opening {}", t.source))?;
    let b: Backup = backup.cat.get(KEY).await?.ok_or_else(|| crate::codes::coded("42809", format!("{} is not a backup (BACKUP DATABASE … TO makes one)", t.source)))?;
    let run = b.runs.iter().rev().find(|r| t.at.is_none_or(|at| r.ms <= at)).ok_or_else(|| {
        crate::codes::coded("22023", format!("{} has no run then: its first kept is {}", t.source, b.runs.first().map(|r| when(r.ms)).unwrap_or_default()))
    })?;
    let object = backup.store.get(&Path::from(run.catalog.as_str())).await.with_context(|| format!("{} of {}", run.catalog, t.source))?;
    let packed: BTreeMap<String, String> = serde_json::from_slice(&zstd::decode_all(&object.bytes().await?[..])?)?;
    let mut cat: BTreeMap<String, Bytes> = packed.into_iter().map(|(k, v)| Ok((k, Bytes::from(B64.decode(v)?)))).collect::<Result<_>>()?;
    let mut suspended = vec![];
    for (k, v) in cat.iter_mut().filter(|(k, _)| k.starts_with("j/")) {
        let mut task: crate::runs::Task = serde_json::from_slice(v).with_context(|| k.clone())?;
        if !task.suspended {
            task.suspended = true;
            suspended.push(k[2..].to_string());
            *v = Bytes::from(json(&task));
        }
    }
    // (and its topics' views: the copy would read each topic beside the database it was copied from)
    let mut held = vec![];
    for (k, v) in cat.iter_mut().filter(|(k, _)| k.starts_with(crate::views::FEEDS.prefix)) {
        if let Some(kept) = crate::views::held(v).with_context(|| k.clone())? {
            held.push(k[crate::views::FEEDS.prefix.len()..].to_string());
            *v = Bytes::from(kept);
        }
    }
    let wanted = paths(&backup, &cat).await?;
    let target = lake.store.clone();
    let mut copying: Vec<(String, String, Wanted)> = wanted.into_iter().map(|(p, w)| (p.clone(), p, w)).collect();
    copying.order_by_key(|(_, _, w)| !w.log);
    let (copied, copied_bytes) = copy_all(&backup, &target, copying, false).await.with_context(|| format!("restoring {} (a run past the backup's retention lets its files go)", when(run.ms)))?;
    let (files, files_bytes) = workspace(&backup, &target).await?;
    let mut puts = carried(&cat);
    puts.push(("n".into(), json(&run.next)));
    puts.push(("b".into(), json(&run.block)));
    // (never below the lake's own: a format moves one way, `format::set`. A restore's new place is led by `pondra lead`,
    // which doesn't raise it, so it is at 0 here and takes the backup's mark. A leader that raised it first, `format::alone`,
    // would have its entries written as lists, `store::listed`, and a lower mark would then let a node of that format fail
    // on each table instead of refusing the lake by name)
    let f = backup.cat.get::<crate::format::Stamp>("format").await?.unwrap_or_default();
    let least = if held.is_empty() { 0 } else { crate::format::HELD_FEEDS };
    let at = crate::format::Stamp { format: f.format.max(least), ..f };
    if at.format > crate::format::of(&lake.cat).await?.format {
        puts.push(("format".into(), json(&at)));
    }
    lake.cat.start_after(run.commit).await;
    lake.cat.commit(puts, &[]).await?;
    let mut out = j!({"restored": lake.url, "from": t.source, "run": when(run.ms), "tables": run.tables, "copied": copied + files, "copied_bytes": copied_bytes + files_bytes});
    if !suspended.is_empty() {
        out["notice"] = format!("tasks suspended, as in a backup: {} (ALTER TASK name RESUME, once this copy should run them)", suspended.join(", ")).into();
        out["suspended"] = j!(suspended);
    }
    if !held.is_empty() {
        let said = format!("views of topics suspended: {} (ALTER MATERIALIZED VIEW name RESUME, once this copy should read them)", held.join(", "));
        out["notice"] = match out["notice"].as_str() {
            Some(tasks) => format!("{tasks}; {said}"),
            None => said,
        }.into();
    }
    Ok(out)
}

fn when(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64).map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)).unwrap_or_default()
}

// ---------------------------------------------------------------- what a catalog names

/// An object a catalog names: its size (0 when not known); whether a read needs it (a file only a
/// log segment kept for the change feed names may be gone already); and whether it is the log's.
#[derive(Clone, Copy)]
struct Wanted {
    bytes: u64,
    needed: bool,
    log: bool,
}

const FILE: Wanted = Wanted { bytes: 0, needed: true, log: false };

/// A file of a keyed table's past (`TableMeta::versions`, 12-22 hunt C4). Not needed: a backup or a branch from before then
/// names files of it that it never copied, and is restored or backed up without them.
const PAST: Wanted = Wanted { needed: false, ..FILE };

/// Every object `cat` names, by its path in `lake` (its manifests read through it).
async fn paths(lake: &Lake, cat: &BTreeMap<String, Bytes>) -> Result<BTreeMap<String, Wanted>> {
    let mut out = BTreeMap::new();
    let all = tables(cat)?;
    for (name, meta) in &all {
        for (p, w) in table_objects(lake, name, meta).await? {
            out.insert(p, w);
        }
    }
    let marks = marks(cat)?;
    for (k, v) in cat.range("s/".to_string().."s0".to_string()) {
        let seg: Segment = serde_json::from_slice(v).with_context(|| k.clone())?;
        segment_objects(&seg, crate::log::holds_rows(&seg, k[2..].parse()?, |t| marks.get(t).copied()), &mut out);
    }
    Ok(out)
}

/// How far each live table is tiered: its log's rows after that are in no file yet (`log::holds_rows`). One dropped and kept
/// to be undropped has its rows in files (`ddl::to_files`), and holds no log back (`tier::expire`).
fn marks(cat: &BTreeMap<String, Bytes>) -> Result<BTreeMap<&str, u64>> {
    let live = cat.range("t/".to_string().."t0".to_string());
    live.map(|(k, v)| Ok((&k[2..], serde_json::from_slice::<TableMeta>(v).with_context(|| k.clone())?.tiered))).collect()
}

/// Every table entry of a catalog, by its name: the live ones, and those kept to be undropped (and their `$deleted`).
fn tables(cat: &BTreeMap<String, Bytes>) -> Result<Vec<(String, TableMeta)>> {
    let mut out = vec![];
    for (k, v) in cat.range("dt/".to_string().."dt0".to_string()) {
        let d: crate::ddl::Dropped = serde_json::from_slice(v).with_context(|| k.clone())?;
        let name = k[3..].rsplit_once('/').map_or(&k[3..], |(n, _)| n).to_string();
        out.extend(d.deleted.map(|m| (crate::sys::deleted(&name), m)));
        out.push((name, d.meta));
    }
    for (k, v) in cat.range("t/".to_string().."t0".to_string()) {
        out.push((k[2..].to_string(), serde_json::from_slice(v).with_context(|| k.clone())?));
    }
    Ok(out)
}

/// The objects under a table folder whose format keeps the table's versions (`kept_by`): its data and metadata, all of them
/// (only that format's manifests name them, so a table's files and manifests don't).
async fn kept_objects(lake: &Lake, folder: &str) -> Result<Vec<(String, Wanted)>> {
    let objects: Vec<object_store::ObjectMeta> = lake.store.list(Some(&Path::from(format!("data/{folder}")))).try_collect().await?;
    Ok(objects.into_iter().map(|o| (o.location.as_ref().to_string(), Wanted { bytes: o.size, ..FILE })).collect())
}

async fn table_objects(lake: &Lake, name: &str, meta: &TableMeta) -> Result<Vec<(String, Wanted)>> {
    if meta.kept_by().is_some() {
        return kept_objects(lake, meta.folder(name)).await;
    }
    let mut out = vec![];
    if let Some(s) = &meta.sealed {
        out.push((s.list.clone(), FILE));
    }
    let mut files = meta.files.clone();
    for m in crate::manifest::list(lake, meta).await? {
        files.extend(crate::manifest::files(lake, &m).await?);
        out.push((m.path, FILE));
    }
    for f in &files {
        file_objects(f, FILE, &mut out);
    }
    for f in &meta.versions {
        file_objects(f, PAST, &mut out);
    }
    Ok(out)
}

fn file_objects(f: &DataFile, w: Wanted, out: &mut impl Extend<(String, Wanted)>) {
    use crate::scan::Delete;
    out.extend([(f.path.clone(), Wanted { bytes: f.bytes, ..w })]);
    out.extend(f.deletes.iter().filter_map(|d| match d {
        Delete::Positions { path, bytes, .. } => Some((path.clone(), Wanted { bytes: *bytes, ..w })),
        Delete::Vector { path, .. } | Delete::Blob { path, .. } | Delete::Equality { path, .. } => Some((path.clone(), w)),
        Delete::Inline { .. } => None,
    }));
}

/// A segment's objects: its rows (when not inline: needed while a table they are of hasn't tiered past it), and
/// the files a file commit named, which only the log's readers read.
fn segment_objects(seg: &Segment, needed: bool, out: &mut BTreeMap<String, Wanted>) {
    if !seg.path.is_empty() {
        out.insert(seg.path.clone(), Wanted { bytes: 0, needed, log: true });
    }
    for filed in seg.files.values() {
        let mut v = vec![];
        for f in filed.added.iter().chain(&filed.removed).chain(filed.deleted.iter().map(|(f, _)| f)) {
            file_objects(f, Wanted { bytes: 0, needed: false, log: false }, &mut v);
        }
        for (p, w) in v {
            out.entry(p).or_insert(w);
        }
    }
}

// ---------------------------------------------------------------- paths

/// Where a backup keeps the files of a branch's bases, which any of its tables may name (`place`); a lake restored from it
/// holds them there on, and its sweep looks for each in every table (`tier::collect_orphans`).
pub(crate) const BASES: &str = "data/_bases";

/// Where a source's object goes in its backup: where it is, except a branch's base's file (under
/// `_base/<id>/`), which the backup keeps under `data/_bases/<id>/` (a backup has no bases).
fn place(path: &str) -> String {
    match crate::branch::split(path) {
        Some((id, rest)) => format!("{BASES}/{id}/{rest}"),
        None => path.to_string(),
    }
}

/// The source's catalog as a backup keeps it, what it names (by the backup's paths, each with
/// where it is in the source), and the manifests written here for it: a branch's base's sealed
/// files, whose manifests name the base's own paths, are sealed again under the backup's.
#[allow(clippy::type_complexity)]
async fn placed(source: &Lake, snap: &BTreeMap<String, Bytes>, target: &Store) -> Result<(BTreeMap<String, Bytes>, BTreeMap<String, (String, Wanted)>, Vec<String>)> {
    let (mut cat, mut wanted, mut written) = (BTreeMap::new(), BTreeMap::<String, (String, Wanted)>::new(), vec![]);
    let mut want = |objects: Vec<(String, Wanted)>| {
        for (from, w) in objects {
            let e = wanted.entry(place(&from)).or_insert((from, w));
            (e.1.needed, e.1.log, e.1.bytes) = (e.1.needed | w.needed, e.1.log | w.log, e.1.bytes.max(w.bytes)); // (a table's file a log segment names too)
        }
    };
    let marks = marks(snap)?;
    for (k, v) in snap {
        if own(k) {
            continue;
        }
        let value = match k.split_once('/').map_or("", |(p, _)| p) {
            "t" => {
                let (meta, objects) = table_placed(source, &k[2..], serde_json::from_slice(v).with_context(|| k.clone())?, target, &mut written).await?;
                want(objects);
                json(&meta)
            }
            "dt" => {
                let mut d: crate::ddl::Dropped = serde_json::from_slice(v).with_context(|| k.clone())?;
                let name = k[3..].rsplit_once('/').map_or(&k[3..], |(n, _)| n).to_string();
                let (meta, objects) = table_placed(source, &name, d.meta, target, &mut written).await?;
                want(objects);
                d.meta = meta;
                if let Some(m) = d.deleted.take() {
                    let (m, objects) = table_placed(source, &crate::sys::deleted(&name), m, target, &mut written).await?;
                    want(objects);
                    d.deleted = Some(m);
                }
                json(&d)
            }
            "s" => {
                let mut seg: Segment = serde_json::from_slice(v).with_context(|| k.clone())?;
                let mut objects = BTreeMap::new();
                segment_objects(&seg, crate::log::holds_rows(&seg, k[2..].parse()?, |t| marks.get(t).copied()), &mut objects);
                want(objects.into_iter().collect());
                for filed in seg.files.values_mut() {
                    filed.added.iter_mut().chain(filed.removed.iter_mut()).chain(filed.deleted.iter_mut().map(|(f, _)| f)).for_each(placed_file);
                }
                seg.path = place(&seg.path);
                json(&seg)
            }
            // (a key a branch was lent to read its base with: a backup has no base)
            "e" if serde_json::from_slice::<crate::ext::Secret>(v).is_ok_and(|s| s.lent) => continue,
            _ => {
                cat.insert(k.clone(), v.clone());
                continue;
            }
        };
        cat.insert(k.clone(), Bytes::from(value));
    }
    Ok((cat, wanted, written))
}

/// A table's entry as the backup keeps it (nothing the source has yet to delete), and what it names.
async fn table_placed(source: &Lake, name: &str, mut meta: TableMeta, target: &Store, written: &mut Vec<String>) -> Result<(TableMeta, Vec<(String, Wanted)>)> {
    if meta.kept_by().is_some() {
        let objects = kept_objects(source, meta.folder(name)).await?; // (its folder as it is: a format's, and nothing of ours to place)
        (meta.garbage, meta.garbage_deletes) = Default::default();
        return Ok((meta, objects));
    }
    let list = crate::manifest::list(source, &meta).await?;
    let mut sealed = vec![];
    for m in &list {
        sealed.extend(crate::manifest::files(source, m).await?);
    }
    let mut objects = vec![];
    for f in meta.files.iter().chain(&sealed) {
        file_objects(f, FILE, &mut objects);
    }
    for f in &meta.versions {
        file_objects(f, PAST, &mut objects);
    }
    let based = |p: &str| p.starts_with("_base/");
    match &meta.sealed {
        // (manifests that name a base's paths: sealed again here, naming the backup's)
        Some(s) if based(&s.list) || list.iter().any(|m| based(&m.path)) || sealed.iter().any(|f| based(&f.path) || f.delete_files().any(|p| based(p))) => {
            sealed.iter_mut().for_each(placed_file);
            let schema = crate::sys::with_sys(&meta).schema()?;
            meta.sealed = Some(crate::manifest::sealed_into(target, &format!("data/{}/_manifests", meta.folder(name)), &sealed, &schema, written).await?);
        }
        Some(s) => {
            objects.push((s.list.clone(), FILE));
            objects.extend(list.iter().map(|m| (m.path.clone(), FILE)));
        }
        None => {}
    }
    meta.files.iter_mut().chain(&mut meta.versions).chain(&mut meta.replaced).for_each(placed_file);
    (meta.garbage, meta.garbage_deletes) = Default::default(); // (the source's to delete: the backup keeps its own)
    Ok((meta, objects))
}

fn placed_file(f: &mut DataFile) {
    use crate::scan::Delete;
    f.path = place(&f.path);
    for d in &mut f.deletes {
        match d {
            Delete::Positions { path, .. } | Delete::Vector { path, .. } | Delete::Blob { path, .. } | Delete::Equality { path, .. } => *path = place(path),
            Delete::Inline { .. } => {}
        }
    }
}

// ---------------------------------------------------------------- copies

/// An object up to this size is copied whole; a bigger one in parts of it, never whole in memory.
const PIECE: usize = 8 << 20;

/// Copy `objects` (where each goes, where it is in `from`) to `to`, eight at a time (at most about
/// 128 MB in memory), each written only if it isn't there: an object never changes under its name
/// (invariant 6). Resuming a run that stopped, one that is there isn't read again.
async fn copy_all(from: &Lake, to: &Store, objects: Vec<(String, String, Wanted)>, resuming: bool) -> Result<(u64, u64)> {
    futures::stream::iter(objects)
        .map(|(dest, src, w)| async move {
            let dest = Path::from(dest.as_str());
            if resuming && to.head(&dest).await.is_ok() {
                return Ok((0, 0));
            }
            let (store, path) = from.reader(&src)?;
            let got = match store.get(&path).await {
                Ok(g) => g,
                Err(object_store::Error::NotFound { .. }) if !w.needed => return Ok((0, 0)), // (a log reader's file the source let go)
                Err(e) => return Err(anyhow::Error::new(e).context(format!("reading {src} of {}", from.url))),
            };
            let size = got.meta.size;
            if size <= PIECE as u64 {
                if !put_new(to, dest.as_ref(), got.bytes().await?).await? {
                    return Ok((0, 0)); // (a run stopped half way copied it)
                }
            } else if to.head(&dest).await.is_ok() {
                return Ok((0, 0));
            } else {
                let mut out = object_store::WriteMultipart::new_with_chunk_size(to.put_multipart(&dest).await?, PIECE);
                let mut pieces = got.into_stream();
                while let Some(piece) = pieces.next().await {
                    let piece: Bytes = piece?;
                    out.wait_for_capacity(1).await?;
                    out.write(&piece);
                }
                out.finish().await.with_context(|| format!("writing {dest}"))?;
            }
            Ok::<_, anyhow::Error>((1, size))
        })
        .buffer_unordered(8)
        .try_fold((0, 0), |(n, b), (n2, b2)| async move { Ok((n + n2, b + b2)) })
        .await
}

/// The workspace's files (`files/`, their kept versions too) and the extensions' (`ext/`, each named
/// by its hash, so an earlier run's record finds its own): each one that is new or changed since the
/// last run, and none that the source deleted. (Not in the catalog: a run copies them as they are
/// when it gets to them.)
async fn workspace(from: &Lake, to: &Store) -> Result<(u64, u64)> {
    let (mut copied, mut bytes) = (0, 0);
    for folder in ["files", "ext"] {
        let (c, b) = folder_of(from, to, folder).await?;
        (copied, bytes) = (copied + c, bytes + b);
    }
    Ok((copied, bytes))
}

/// One folder of `workspace`'s.
async fn folder_of(from: &Lake, to: &Store, folder: &str) -> Result<(u64, u64)> {
    let folder = Path::from(folder);
    let theirs: Vec<object_store::ObjectMeta> = from.store.list(Some(&folder)).try_collect().await?;
    let mine: std::collections::HashMap<String, object_store::ObjectMeta> = to.list(Some(&folder)).map_ok(|o| (o.location.to_string(), o)).try_collect().await?;
    let changed: Vec<_> = theirs.iter().filter(|o| mine.get(&o.location.to_string()).is_none_or(|m| m.size != o.size || m.last_modified < o.last_modified)).collect();
    let (mut copied, mut bytes) = (0, 0);
    for o in changed {
        let body = match from.store.get(&o.location).await {
            Ok(got) => got.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => continue, // (deleted since it was listed)
            Err(e) => return Err(anyhow::Error::new(e).context(format!("reading {} of {}", o.location, from.url))),
        };
        to.put(&o.location, body.into()).await.with_context(|| format!("writing {}", o.location))?;
        (copied, bytes) = (copied + 1, bytes + o.size);
    }
    let theirs: BTreeSet<String> = theirs.iter().map(|o| o.location.to_string()).collect();
    for gone in mine.keys().filter(|p| !theirs.contains(*p)) {
        if let Ok(at) = Path::parse(gone) {
            let _ = to.delete(&at).await;
        }
    }
    Ok((copied, bytes))
}

/// Write an object that never changes under its name: false if it is there already.
async fn put_new(store: &Store, path: &str, bytes: Bytes) -> Result<bool> {
    match store.put_opts(&Path::from(path), bytes.into(), PutOptions { mode: PutMode::Create, ..Default::default() }).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(e) => Err(anyhow::Error::new(e).context(format!("writing {path}"))),
    }
}

/// The head of a backup's statement (`backup_sql`, and a task's statement that makes one: `is_backup`).
const HEAD: &str = "BACKUP DATABASE TO";

/// The statement `pondra backup` runs on the lake: `BACKUP DATABASE TO 'to' [WITH (retention_days = n)]`, its place quoted
/// the way SQL quotes a string (a `'` doubled), which `write::parse` reads back. An environment's backup task runs it too
/// (`envs::backup_task`).
pub(crate) fn backup_sql(to: &str, retention_days: Option<u64>) -> String {
    let keep = retention_days.map(|d| format!(" WITH (retention_days = {d})")).unwrap_or_default();
    format!("{HEAD} '{}'{keep}", to.replace('\'', "''"))
}

/// Whether a task's statement is a backup of this database: it begins `BACKUP DATABASE TO`, in any case. Another
/// database's backup (`BACKUP DATABASE x TO …`) does not, so a task that runs it is not this database's.
pub(crate) fn is_backup(statement: &str) -> bool {
    statement.trim_start().get(..HEAD.len()).is_some_and(|h| h.eq_ignore_ascii_case(HEAD))
}

/// Whether a `CREATE TASK` text (`objects::task_sql`, which writes its statement after ` AS` on a line of its own) makes a backup.
pub(crate) fn creates_backup(create: &str) -> bool {
    create.split_once(" AS\n").is_some_and(|(_, statement)| is_backup(statement))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backup_names_its_place_as_sql_quotes_it() {
        assert_eq!(backup_sql("backups/till", None), "BACKUP DATABASE TO 'backups/till'");
        let sql = backup_sql("it's/here", Some(3));
        assert_eq!(sql, "BACKUP DATABASE TO 'it''s/here' WITH (retention_days = 3)");
        let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&sql) else { panic!("a backup statement: {sql}") };
        assert!(matches!(&ds[..], [Ddl::BackupDatabase { database: None, to, retention_days: Some(3) }] if to == "it's/here"), "{sql}");
    }

    /// A task makes this database's backup when its statement begins `BACKUP DATABASE TO`, in any case; another
    /// database's, or anything else, does not, and a `CREATE TASK` text is read by its statement after ` AS`.
    #[test]
    fn a_task_is_this_databases_backup_by_its_statement_alone() {
        assert!(is_backup("BACKUP DATABASE TO 's3://b/prod'"));
        assert!(is_backup("  backup database to 's3://b/prod' WITH (retention_days = 30)"));
        assert!(!is_backup("BACKUP DATABASE sales TO 's3://b/sales'"), "another database's");
        assert!(!is_backup("CALL nightly()"));
        assert!(!is_backup(""), "no statement, no backup");
        assert!(creates_backup("CREATE TASK backup SCHEDULE 'cron 0 3 * * * UTC' AS\nBACKUP DATABASE TO 's3://b/prod'"));
        assert!(!creates_backup("CREATE TASK backup SCHEDULE '5 minutes' AS\nCALL nightly()"));
    }

    #[test]
    fn a_lakes_own_keys_never_go() {
        for k in ["c", "n", "b", "m", "mt", "format", "dl", "bk", "z/auth", "z/identity", "quiet", "bs", "pn/x", "x/t", "i/t"] {
            assert!(own(k), "{k} is the lake's own");
        }
        for k in ["t/t", "dt/t/1", "s/00000000000000000001", "e/k", "u/ali", "j/nightly", "sh/s", "sr/r", "v/v", "f/f", "cm/table/t"] {
            assert!(!own(k), "{k} goes with a backup");
        }
    }

    #[test]
    fn a_base_file_goes_under_the_backups_bases() {
        assert_eq!(place("data/t/a.parquet"), "data/t/a.parquet");
        assert_eq!(place("_base/abc/data/t/a.parquet"), "data/_bases/abc/data/t/a.parquet");
    }

    #[test]
    fn times_a_restore_takes() {
        assert_eq!(instant("1760238000000").unwrap(), 1_760_238_000_000);
        assert_eq!(instant("2026-10-12 03:00:00").unwrap(), instant("2026-10-12T03:00:00Z").unwrap());
        assert_eq!(instant("'2026-10-12'").unwrap(), instant("2026-10-12 00:00").unwrap());
        assert!(instant("yesterday").is_err());
    }

    #[test]
    fn a_restore_gives_its_lake_none_of_the_backups_own_keys() {
        // (a run's catalog holding the source's signing key and counters, as a tampered backup's would)
        let cat: BTreeMap<String, Bytes> = ["z/auth", "c", "bk", "n", "format", "t/ev"].into_iter().map(|k| (k.to_string(), Bytes::from_static(b"x"))).collect();
        let kept: Vec<String> = carried(&cat).into_iter().map(|(k, _)| k).collect();
        assert_eq!(kept, ["t/ev"]);
    }

    #[test]
    fn a_place_on_this_machines_disk_is_the_owners_alone() {
        for place in ["/a", "a/b", "file:///a", "memory://x"] {
            assert!(crate::ext::on_disk(place), "{place} is this machine's");
        }
        for place in ["s3://b/a", "gs://b/a", "https://h/a"] {
            assert!(!crate::ext::on_disk(place), "{place} is a bucket or a server's");
        }
    }

    #[test]
    fn a_backup_sent_to_a_node_is_never_a_first_run_or_a_restore() {
        let run = |fresh: bool, restore: bool| Take { source: "/var/lib/pondra/other".into(), pin: "x#backup".into(), retention_days: None, restore, at: None, fresh };
        let refused = |d: Ddl| crate::codes::of(&sent(&d).unwrap_err());
        assert_eq!(refused(Ddl::Backup(run(true, false))), "42501", "a first run");
        assert_eq!(refused(Ddl::Backup(run(false, true))), "42501", "a restore");
        let unless = |then: Ddl| Ddl::Unless { name: "b".into(), kind: "relation".into(), then: Box::new(then) };
        assert_eq!(refused(unless(Ddl::Backup(run(true, false)))), "42501", "a first run, IF NOT EXISTS");
        assert_eq!(refused(Ddl::Replacing { name: "b".into(), then: Box::new(Ddl::Backup(run(false, true))) }), "42501", "a restore, OR REPLACE");
        assert!(sent(&Ddl::Backup(run(false, false))).is_ok(), "a later run of a backup");
        assert!(sent(&Ddl::Pin { lake: "x".into(), ms: None, lease: false, release: None, renewed: false, maker: None }).is_ok(), "another Ddl");
    }

    /// I9a (worker A): a table whose versions another format keeps is copied whole, its folder's objects (data and metadata),
    /// by `table_objects` (the restore's and the `have` list) and `table_placed` (what a backup copies), and its entry as it is.
    #[tokio::test]
    async fn a_kept_tables_whole_folder_is_what_a_backup_copies() -> Result<()> {
        use crate::store::{json, table_key, TableMeta};
        let dir = std::env::temp_dir().join(format!("pondra-backup-kept-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "ice", r#"{"columns": [["id", "Int64"]]}"#).await?;
        let mut meta = lake.cat.get::<TableMeta>(&table_key("ice")).await?.unwrap();
        let folder = format!("data/{}", meta.folder("ice"));
        meta.ext = Some(crate::table_record::Spec { format: "iceberg".into(), urls: vec![format!("{folder}/metadata/00001-x.metadata.json")], options: Default::default() });
        meta.files.clear();
        lake.cat.commit(vec![(table_key("ice"), json(&meta))], &[]).await?;
        let objects = [format!("{folder}/data/f.parquet"), format!("{folder}/metadata/00001-x.metadata.json")];
        for p in &objects {
            lake.store.put(&Path::from(p.as_str()), Bytes::from_static(b"xy").into()).await?;
        }
        let want: Vec<String> = objects.to_vec();
        let mut got: Vec<String> = table_objects(&lake, "ice", &meta).await?.into_iter().map(|(p, _)| p).collect();
        got.sort();
        assert_eq!(got, want, "the folder's objects, not its (empty) files");
        let (placed, copying) = table_placed(&lake, "ice", meta.clone(), &lake.store, &mut vec![]).await?;
        let mut copied: Vec<(String, u64)> = copying.iter().map(|(p, w)| (p.clone(), w.bytes)).collect();
        copied.sort();
        assert_eq!(copied, want.iter().map(|p| (p.clone(), 2)).collect::<Vec<_>>(), "what a backup copies: each object, its size");
        assert!(placed.ext.is_some() && placed.files.is_empty(), "its entry as it is");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
