//! One follow reader (step 13-3): a table's rows as they commit, for every door that hands them on. `/watch` (NDJSON),
//! Flight's table stream and MCP's `changes` tool each keep only their own marker (`{"_after":N}`, `{"after":N}`,
//! `position`) and their wire form; what is read, from where to where, and when, is here.

use crate::store::Lake;
use datafusion::arrow::record_batch::RecordBatch;
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

/// What a follow reads of each commit: the rows it added (`query::tail`), or its changes (`change::feed`: an UPDATE's and
/// a DELETE's too, each row with its system columns and what it is).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Rows,
    Changes,
}

/// May `who` follow `table`: its rows come whole, so it needs SELECT on every column and
/// every row of it (`Action::SelectAll`, as a filter on a grant's rows can't be kept on a stream of whole rows). One rule for
/// every door that hands a table's rows on (`/watch`, Flight's table stream and its schema, MCP's `changes`) or its files
/// whole (Iceberg REST's load, HEAD and scan planning: an engine reads them all), asked before
/// anything is read, so a table it may not read isn't told apart from one that isn't there.
pub fn may(who: &crate::auth::Principal, table: &str) -> anyhow::Result<()> {
    crate::rights::may_via(who, crate::rights::Action::SelectAll, crate::rights::Object::Table(table), crate::rights::Via::Door)
}

/// When `who`'s follow of `table` ends (`rights::follow_until`): at the commit that takes `may` away from it (a REVOKE, a
/// DROP USER, a session's end), or its credential's end. Its rows come after its request's scope has ended, so its sign-in
/// is checked again with each commit that moves the rights, the door's way (`header`, `operator`: 11-02 audit H3, 11-03 H1).
pub fn until(app: crate::app::App, who: Option<crate::auth::Principal>, operator: bool, header: Option<String>, table: &str) -> impl std::future::Future<Output = ()> + Send + 'static {
    let table = table.to_string();
    crate::rights::follow_until(app, who, operator, header, move |p| may(p, &table).is_ok())
}

/// `rights::followed`, for a stream that answers as its caller asks it rather than a table's rows (`/live`): when it ends
/// (as `until`), and whom it last signed in.
pub use crate::rights::followed;

/// What a query reads, to know when its answer may move (`/live`): this lake's tables it names, itself and through its
/// views (the session's temporary views too), and the attached lakes it names.
pub struct Sources {
    tables: Vec<String>,
    others: Vec<String>,
}

/// The tables `sql` reads here (itself and through its views, the session's too) and the attached lakes it names.
pub async fn sources(app: &crate::app::App, sql: &str, scope: &crate::rights::Scope) -> anyhow::Result<Sources> {
    let temps = crate::temp::views(sql).into_iter().fold(sql.to_string(), |t, (_, s)| format!("{t} {s}"));
    let views = crate::query::stored_views(&app.lake, &temps, false, scope).await?;
    let text = views.iter().fold(temps, |t, (_, s)| format!("{t} {s}"));
    let tables = crate::store::TABLES.all(&app.lake.cat).await?.into_iter().map(|(t, _)| t).filter(|t| crate::text::mentions(&text, t)).collect();
    let others = app.lake.attached.read().unwrap().iter().map(|(n, _)| n.clone()).filter(|n| crate::text::mentions(&text, n)).collect();
    Ok(Sources { tables, others })
}

/// What `print` found: the print, and the last commit it looked at.
pub struct Printed {
    pub print: u64,
    pub seen: u64,
}

/// What a query's tables are now (`sources`): a print of their definitions and files, of the commits since `seen` that
/// touched them, of the attached lakes' catalogs, and of its session's temporary tables (their version, `temps`). The same
/// print, the same answer.
pub async fn print(lake: &Lake, r: &Sources, seen: u64, temps: u64) -> anyhow::Result<Printed> {
    use std::hash::{Hash, Hasher};
    let now = lake.visible();
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for t in &r.tables {
        lake.cat.get_raw(&crate::store::table_key(t)).await?.hash(&mut h);
    }
    let mut touched = false;
    if now > seen {
        for (_, seg) in lake.cat.segments(&crate::store::seg_key(seen + 1), &crate::store::seg_key(now + 1)).await? {
            touched |= r.tables.iter().any(|t| seg.parts.contains_key(t) || seg.parts.contains_key(&crate::sys::deleted(t)));
        }
    }
    (touched.then_some(now)).hash(&mut h); // (a commit to its tables: a new print)
    for (name, other) in lake.attached.read().unwrap().iter().filter(|(n, _)| r.others.contains(n)) {
        (name, other.cat.version()).hash(&mut h);
    }
    temps.hash(&mut h);
    Ok(Printed { print: h.finish(), seen: now })
}

/// Refuses what has nothing to follow (`read`, `steps`, `some`): a table another format keeps, whose commits aren't in this
/// lake's log; the new rows of a GROUP BY view, which has none; and its changes where its answer can't tell them (`view_changes`).
async fn followable(lake: &Lake, table: &str, kind: Kind) -> anyhow::Result<()> {
    let Some(meta) = lake.cat.meta(&crate::store::table_key(table)).await? else { return Ok(()) };
    if let Some(f) = meta.kept_by() {
        return Err(crate::store::TableMeta::kept_elsewhere(table, f, "it can't be followed: its rows aren't in Pondra's log"));
    }
    match kind {
        Kind::Rows => refuse_grouped(lake, table, &meta).await,
        Kind::Changes if grouped(lake, table, &meta).await? => crate::view_changes::shown(table, &meta).map(|_| ()),
        Kind::Changes => Ok(()),
    }
}

/// Whether `table` (`meta`) keeps a GROUP BY view's partial groups, by the view's own name: its groups change as rows arrive, so
/// there are no new rows of it to follow, only changes (`view_changes`). A table beside a view (`v$held`, `v_final`) has no View record under its name, so
/// it is followed.
pub(crate) async fn grouped(lake: &Lake, table: &str, meta: &crate::store::TableMeta) -> anyhow::Result<bool> {
    Ok((!meta.merge.is_empty() || meta.finish.is_some()) && lake.cat.get::<crate::views::View>(&crate::views::view_key(table)).await?.is_some())
}

/// Refuses a GROUP BY view (`grouped`) where new rows are read.
pub(crate) async fn refuse_grouped(lake: &Lake, table: &str, meta: &crate::store::TableMeta) -> anyhow::Result<()> {
    if grouped(lake, table, meta).await? {
        return Err(crate::codes::coded("0A000", format!("{table} is a GROUP BY view: its groups change as rows arrive, so there are no new rows of it to follow: follow its changes (`changes({table})` in SQL, `changes=true` on /watch), or `/live?sql=SELECT …` sends its answer again as it changes")));
    }
    Ok(())
}

/// What `/watch` of `table` may follow, checked before its stream starts: a table that is there (a hidden name, `t$deleted`,
/// by its base table: its companion may not be made yet), not a plain view (`/live` answers it), and of a GROUP BY view only
/// its changes. A name that isn't there is 42P01, which the door answers as 404.
pub(crate) async fn watchable(lake: &Lake, table: &str, kind: Kind) -> anyhow::Result<()> {
    let base = table.split('$').next().unwrap_or(table);
    if lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(base)).await?.is_none() {
        if lake.cat.get_raw(&crate::ddl::query_key(base)).await?.is_some() {
            return Err(crate::codes::coded("0A000", format!("{base} is a view, which keeps no rows of its own to follow: `/live?sql=SELECT …` sends its answer again as it changes")));
        }
        return Err(crate::codes::coded("42P01", format!("no table {table}")));
    }
    followable(lake, table, kind).await
}

/// The rows of `table` committed after `after`, up to and with `upto`, as `kind` reads them.
pub async fn read(lake: &Lake, table: &str, after: u64, upto: u64, kind: Kind) -> anyhow::Result<Vec<RecordBatch>> {
    followable(lake, table, kind).await?;
    let rows = match kind {
        Kind::Rows => crate::query::tail(lake, table, after, Some(upto), false).await?,
        Kind::Changes => crate::change_feed::changes(lake, table, after, Some(upto), None).await?,
    };
    // (each column of a type whose storage isn't text marked as it, so an answer shows its text: an INET's address)
    match lake.cat.meta(&crate::store::table_key(table)).await? {
        Some(m) => rows.into_iter().map(|b| m.marked(b)).collect(), // (a view's changes are marked as they are made)
        None => Ok(rows),
    }
}

fn empty(rows: &[RecordBatch]) -> bool {
    rows.iter().all(|b| b.num_rows() == 0)
}

/// A step a follow takes: the rows of the commits after `from`, up to and with `to` (the `after` to go on from).
pub struct Step {
    pub rows: Vec<RecordBatch>,
    pub from: u64,
    pub to: u64,
}

/// A step kept for the followers still to ask for it is at most this big: a bigger one is read again by each follower
/// that comes after the others have theirs, so a bulk commit isn't held in memory until the lake's next.
const KEPT_BYTES: usize = 4 << 20;

/// The most rows a step takes where more are there: a follower far behind takes its backlog in steps of about this many
/// (each at least one commit's), not all at once.
const STEP_ROWS: u64 = 1 << 16;

/// A follower at most this many commits behind takes them all in one step, without looking at what they hold first (so the
/// many followers at the head share each step as before).
const NEAR: u64 = 64;

/// How many commits' segments `step_end` lists at once.
const LISTED: u64 = 4096;

/// What followers at one position ask for at once, made once (single-flight, as `cache`'s `in_flight` fetches a file's
/// ranges once): each step's rows (`Reads`), and a door's wire form of them (`Watched`), by the table, the step's ends
/// and what is read. Each follower read and encoded every commit's rows itself: with 1,000 followers of a table, a
/// one-row commit cost the node 30 ms of CPU, 28 µs a follower, where it cost 2 ms with none (12-04, step 13's gate,
/// `tools/follow_bench.py`).
///
/// A made step lives as long as a follower that took it holds it (`Held`): until that follower takes its next step or
/// leaves. So one that comes later to the same position finds it, and once the last that took it has moved on, it goes,
/// on an idle lake too (12-05 audit M11: kept until the lake moved, steps stayed after every follower had left). One past
/// `KEPT_BYTES` is shared only while it is made. A step that fails is tried again by the next follower, as each tried
/// its own before. What the kept steps hold is charged to the lake's line (`ledger::Charged`), as its caches are.
pub struct Shared<V> {
    steps: Mutex<HashMap<(String, u64, u64, Kind), Weak<Made<V>>>>,
}

/// A step as it is made, and once made, its value and the bytes it holds.
type Made<V> = tokio::sync::OnceCell<(V, usize)>;

/// A step a follower took, kept for the followers that come after it to the same position for as long as this is held:
/// a follower holds the last it took until it takes the next, or leaves.
#[derive(Default)]
pub struct Held(#[allow(dead_code)] Option<Arc<dyn std::any::Any + Send + Sync>>); // (never read: held, it keeps the step)

impl<V> Default for Shared<V> {
    fn default() -> Self {
        Shared { steps: Mutex::default() }
    }
}

impl<V: Clone + Send + Sync + 'static> Shared<V> {
    /// The step of `table` after `from` up to `to`, as `make` makes it: made once for every follower asking for it while
    /// one holds it. `bytes` is what a made one holds.
    pub async fn once<F: std::future::Future<Output = anyhow::Result<V>>>(&self, lake: &Lake, table: &str, (from, to, kind): (u64, u64, Kind), bytes: impl FnOnce(&V) -> usize, make: impl FnOnce() -> F) -> anyhow::Result<(V, Held)> {
        let key = (table.to_string(), from, to, kind);
        let step = {
            let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
            let now = lake.visible();
            steps.retain(|k, s| k.2 >= now && s.strong_count() > 0); // (steps the lake passed, or no follower holds)
            match steps.get(&key).and_then(Weak::upgrade) {
                Some(step) => step,
                None => {
                    let step = Arc::new(Made::new());
                    steps.insert(key.clone(), Arc::downgrade(&step));
                    step
                }
            }
        };
        let got = step.get_or_try_init(move || async move { make().await.map(|v| { let n = bytes(&v); (v, n) }) }).await.cloned();
        match got {
            Ok((v, n)) if n <= KEPT_BYTES => Ok((v, Held(Some(step)))),
            got => {
                let mut steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
                if steps.get(&key).is_some_and(|s| std::ptr::eq(s.as_ptr(), Arc::as_ptr(&step))) {
                    steps.remove(&key);
                }
                got.map(|(v, _)| (v, Held::default()))
            }
        }
    }

    /// The bytes the steps followers hold now keep.
    pub(crate) fn held(&self) -> usize {
        let steps = self.steps.lock().unwrap_or_else(|e| e.into_inner());
        steps.values().filter_map(|s| s.upgrade()?.get().map(|(_, n)| *n)).sum()
    }
}

/// A lake's steps' rows, each read once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Reads(Shared<Arc<Vec<RecordBatch>>>);

impl crate::lake_state::LakeState for Reads {
    const NAME: &'static str = "follow_reads";
    const ABOUT: &'static str = "each step its followers are taking, its rows read once for all of them, while a follower holds it";
    fn make() -> Self { Reads::default() }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Reads {
    fn held(&self) -> usize { self.0.held() }
}

/// A lake's steps as `/watch` writes them (NDJSON), each written once for the followers at its position (`Shared`).
#[derive(Default)]
pub struct Watched(pub Shared<bytes::Bytes>);

impl crate::lake_state::LakeState for Watched {
    const NAME: &'static str = "follow_watched";
    const ABOUT: &'static str = "each step /watch's followers are taking, its NDJSON written once for all of them, while a follower holds it";
    fn make() -> Self { Watched::default() }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Watched {
    fn held(&self) -> usize { self.0.held() }
}

/// `read`, once for every follower asking for the same step while one holds it (`Shared`).
async fn shared_read(lake: &Lake, table: &str, after: u64, upto: u64, kind: Kind) -> anyhow::Result<(Vec<RecordBatch>, Held)> {
    let size = |rows: &Arc<Vec<RecordBatch>>| rows.iter().map(RecordBatch::get_array_memory_size).sum();
    let (rows, held) = lake.state::<Reads>()?.0.once(lake, table, (after, upto, kind), size, || async { read(lake, table, after, upto, kind).await.map(Arc::new) }).await?;
    Ok((rows.as_ref().clone(), held)) // (each batch's columns are shared, not copied)
}

/// Where the step after `after` ends, the lake's newest commit being `now`: there when the follower is `NEAR` it, else at
/// the commit where this table's rows since `after` reach `STEP_ROWS` (`Segment::rows_of`; at least one commit's), the
/// segments listed `LISTED` commits at a time, so a follower far behind neither reads nor lists its whole backlog at once.
/// A live view of totals gives each group once however far behind (`view_changes`), so its step takes it to the head.
async fn step_end(lake: &Lake, table: &str, after: u64, now: u64) -> anyhow::Result<u64> {
    if now - after <= NEAR { return Ok(now); }
    if let Some(meta) = lake.cat.meta(&crate::store::table_key(table)).await? {
        if grouped(lake, table, &meta).await? { return Ok(now); }
    }
    let (mut from, mut rows) = (after, 0u64);
    while from < now {
        let to = now.min(from + LISTED);
        for (key, seg) in lake.cat.segments(&crate::store::seg_key(from + 1), &crate::store::seg_key(to + 1)).await? {
            rows += seg.rows_of(table);
            if rows >= STEP_ROWS { return Ok(key[2..].parse::<u64>()?); }
        }
        from = to;
    }
    Ok(now)
}

/// The rows of `table` committed after `after`, each step those of the commits since the last, as they land: the lake's
/// high-water mark wakes it. Commits that hold none of the table's rows (another table's) make no step. A follower far
/// behind takes its backlog in steps of about `STEP_ROWS` rows (`step_end`). It never ends by itself: its caller ends it
/// (its sign-in's `rights::follow_until`, its door's drain), but a read that fails is its last step. Followers at one
/// position share each step's read (`Shared`), each holding the last it took until its next.
pub fn steps(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<Step>> + Send + 'static {
    let hwm = lake.hwm.subscribe();
    futures::stream::unfold(Some((lake, hwm, after, table, Held::default())), move |state| async move {
        // (`_took`: the step this follower took last, held for the followers still to take it until it takes its next)
        let (lake, mut hwm, mut after, table, _took) = state?;
        if let Err(e) = followable(&lake, &table, kind).await {
            return Some((Err(e), None));
        }
        loop {
            hwm.borrow_and_update();
            let now = lake.visible();
            if now > after {
                let upto = match step_end(&lake, &table, after, now).await {
                    Ok(upto) => upto,
                    Err(e) => return Some((Err(e), None)),
                };
                match shared_read(&lake, &table, after, upto, kind).await {
                    Ok((rows, _)) if empty(&rows) => after = upto, // (nothing of this table's: no step)
                    Ok((rows, took)) => return Some((Ok(Step { rows, from: after, to: upto }), Some((lake, hwm, upto, table, took)))),
                    Err(e) => return Some((Err(e), None)),
                }
                continue;
            }
            hwm.changed().await.ok()?;
        }
    })
}

/// `steps`, each the rows and the position past them.
pub fn rows(lake: Arc<Lake>, table: String, after: u64, kind: Kind) -> impl Stream<Item = anyhow::Result<(Vec<RecordBatch>, u64)>> + Send + 'static {
    steps(lake, table, after, kind).map(|step| step.map(|s| (s.rows, s.to)))
}

/// The rows of `table` committed after `after` that are there now, read in steps of doubling commits until about `about`
/// rows are in hand (all of a step's are kept), and the position past them: a call that answers once and is asked again
/// from its position (MCP's `changes`).
pub async fn some(lake: &Lake, table: &str, after: Option<u64>, kind: Kind, about: usize) -> anyhow::Result<(Vec<RecordBatch>, u64)> {
    followable(lake, table, kind).await?;
    let now = lake.visible();
    let (mut at, mut step, mut got) = (after.unwrap_or(now).min(now), 16, vec![]);
    while at < now && got.iter().map(RecordBatch::num_rows).sum::<usize>() < about {
        let upto = now.min(at + step);
        got.extend(read(lake, table, at, upto, kind).await?);
        (at, step) = (upto, step * 2);
    }
    Ok((got, at))
}

/// `some`, of a table as a door's caller names it (MCP's `changes`): this lake's, or an attached lake's as `lake.table`
/// (the last attached lake whose name and a dot start it), once `who` may follow it (`may`, before anything is read) and,
/// on an attached lake that signs in on its own, has signed in there (`signin::across`, as queries do). A name that is no
/// table there is 42P01.
#[cfg(feature = "doors")]
pub async fn some_named(app: &crate::app::App, who: &crate::auth::Principal, table: &str, after: Option<u64>, kind: Kind, about: usize) -> anyhow::Result<(Vec<RecordBatch>, u64)> {
    let found = lakes(app).into_iter().rev().find_map(|(p, l)| Some((table.strip_prefix(p.as_str())?.to_string(), p, l)));
    let (name, prefix, lake) = found.ok_or_else(|| crate::codes::coded("42P01", format!("no table {table}")))?;
    may(who, table)?; // (a user's: every column of the rows, as `/watch` and Kafka need, before anything is read)
    if !prefix.is_empty() {
        crate::signin::across(&app.lake, &lake, prefix.trim_end_matches('.'), &who.scope).await?; // (an attached lake that signs in on its own: its own sign-in, as queries use)
    }
    if lake.cat.meta(&crate::store::table_key(&name)).await?.is_none() {
        return Err(crate::codes::coded("42P01", format!("no table {table}")));
    }
    some(&lake, &name, after, kind, about).await
}

/// This lake and the attached ones, with the prefix their tables go by (`some_named`).
#[cfg(feature = "doors")]
fn lakes(app: &crate::app::App) -> Vec<(String, Arc<Lake>)> {
    let attached = app.lake.attached.read().unwrap().iter().map(|(n, l)| (format!("{n}."), l.clone())).collect::<Vec<_>>();
    [(String::new(), app.lake.clone())].into_iter().chain(attached).collect()
}

/// `/watch`'s query: where the rows start (`after`, default: from now on), whether each batch ends with a `{"_after": N}` line to
/// resume from, and whether the change feed is followed (`changes`: old versions too, and what each row is).
#[derive(serde::Deserialize)]
pub struct WatchParams {
    pub after: Option<u64>, // default: from now on (earlier: a replay, as far back as the log is kept)
    #[serde(default)]
    pub marks: bool, // after each batch of rows, a `{"_after": N}` line: resume with `?after=N`
    #[serde(default)]
    pub changes: bool, // the change feed (`change::feed`): old versions too, and what each row is
}

/// New rows of `name` as NDJSON, pushed the moment they commit (a view's rows included); with `changes`, its changes: UPDATE's
/// and DELETE's too, with the rows' system columns. Refused before any line is made, as the caller is told: no one signed in, no
/// privilege on the table (`may`), a name that isn't there, a view or a GROUP BY view's new rows (`watchable`). The lines go on
/// until the caller's sign-in ends (`until`), or the node's door closes (`Drain::endless`); a page drops them, or ends them, the same way.
pub async fn watch(app: &crate::app::App, name: &str, p: WatchParams, who: Option<crate::auth::Principal>, header: Option<String>) -> anyhow::Result<impl Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static> {
    let may_follow = who.as_ref().map_or_else(|| Err(crate::codes::coded("42501", format!("permission denied: no one signed in to follow {name}"))), |w| may(w, name));
    may_follow?;
    let kind = if p.changes { Kind::Changes } else { Kind::Rows };
    // (before the stream starts, so a name that isn't there, a view, or a GROUP BY view's new rows answers its code, not 200)
    watchable(&app.lake, name, kind).await?;
    // (as `rights::follow_until` checks the caller again: one of the nodes' own, and its `Authorization`)
    let operator = who.as_ref().is_some_and(|w| w.operator);
    let revoked = until(app.clone(), who, operator, header, name);
    let after = p.after.unwrap_or_else(|| app.lake.visible());
    let marks = p.marks;
    let node = app.lake.node.clone(); // (its door closing ends the watch: `Drain::endless`)
    let lake = app.lake.clone();
    let took = Arc::new(Mutex::new(Held::default())); // (the last step's lines, held for the watches still to take them)
    let table = name.to_string();
    let rows = steps(app.lake.clone(), table.clone(), after, kind).then(move |step| {
        let (lake, name, took) = (lake.clone(), table.clone(), took.clone());
        async move {
            let Step { rows, from, to } = step?;
            // (written once for every watch at this step: `Shared`; a table that moved a column in SQL's order)
            let write = {
                let (lake, name) = (lake.clone(), name.clone());
                move || async move { Ok::<_, anyhow::Error>(bytes::Bytes::from(ndjson(&sql_ordered(&lake, &name, rows).await?)?)) }
            };
            let (lines, held) = lake.state::<Watched>()?.0.once(&lake, &name, (from, to, kind), bytes::Bytes::len, write).await?;
            *took.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = held;
            Ok::<_, anyhow::Error>(match marks && !lines.is_empty() {
                true => bytes::Bytes::from([lines.as_ref(), format!("{{\"_after\":{to}}}\n").as_bytes()].concat()),
                false => lines,
            })
        }
    });
    let rows = futures::TryStreamExt::map_err(rows, |e| std::io::Error::other(e.to_string())).filter(|c| std::future::ready(!matches!(c, Ok(b) if b.is_empty())));
    Ok(node.drain.endless(rows.take_until(revoked)))
}

/// A table's rows (`tail`'s, the change feed's) with its columns in SQL's order (`TableMeta::sql_order`), the system
/// columns where they are; as they are for a table that never moved a column.
async fn sql_ordered(lake: &Lake, table: &str, batches: Vec<RecordBatch>) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(meta) = lake.table_meta_if(table).await?.filter(|m| m.moved()) else { return Ok(batches) };
    batches.iter().map(|b| meta.in_sql_order(b)).collect()
}

fn ndjson(batches: &[RecordBatch]) -> anyhow::Result<Vec<u8>> { crate::answer::json_lines(batches) }

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// A step is made once for the followers that ask for it while one holds it, one that comes later too; once the
    /// last that took it lets go, it goes, though the lake didn't move (12-05 audit M11), and what is held is charged.
    /// One past `KEPT_BYTES` isn't kept.
    #[tokio::test]
    async fn a_step_is_kept_while_a_follower_holds_it_and_goes_with_the_last() {
        let lake = Lake::open(&format!("memory://follow-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let (now, shared, made) = (lake.visible(), Shared::<Vec<u8>>::default(), AtomicUsize::new(0));
        let ask = |n: usize, kind: Kind| {
            let made = &made;
            shared.once(&lake, "t", (0, now, kind), Vec::<u8>::len, move || async move {
                made.fetch_add(1, Relaxed);
                Ok::<_, anyhow::Error>(vec![0u8; n])
            })
        };
        let (a, b) = futures::join!(ask(10, Kind::Rows), ask(10, Kind::Rows));
        let ((_, a), (_, b)) = (a.unwrap(), b.unwrap());
        assert_eq!(made.load(Relaxed), 1, "two at once: made once");
        drop(a);
        let (_, c) = ask(10, Kind::Rows).await.unwrap();
        assert_eq!(made.load(Relaxed), 1, "one that comes later while another holds it finds it");
        assert_eq!(shared.held(), 10, "what the held step keeps is charged");
        drop((b, c));
        assert_eq!(shared.held(), 0, "the last let go: nothing is kept");
        let (_, d) = ask(10, Kind::Rows).await.unwrap();
        assert_eq!(made.load(Relaxed), 2, "asked again after: made again");
        drop(d);
        let (_, big) = ask(KEPT_BYTES + 1, Kind::Changes).await.unwrap();
        assert!(big.0.is_none() && shared.held() == 0, "a step past KEPT_BYTES isn't held");
        let _ = ask(1, Kind::Rows).await.unwrap(); // (each call drops the steps no one holds)
        assert_eq!(shared.steps.lock().unwrap().len(), 1, "only the step just taken is listed");
    }

    /// A follower far behind takes its backlog in steps of about `STEP_ROWS` rows, each going on from the last, every row
    /// once: 80 commits of 1,000 rows, more than `NEAR` commits and `STEP_ROWS` rows behind.
    #[tokio::test]
    async fn a_follower_far_behind_takes_its_backlog_in_steps() {
        use crate::log::{Append, Outcome, Sequencer, Src};
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let lake = Lake::open(&format!("memory://follow-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await.expect("a table");
        let seq = Sequencer::start(lake.clone(), None).await.expect("a sequencer");
        for k in 0..80i64 {
            let batch = RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values(k * 1000..k * 1000 + 1000)) as ArrayRef)]).expect("a batch");
            let src = Src { producer: format!("follow-test-{k}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
            let (ack, _) = tokio::sync::oneshot::channel();
            let flush = crate::log::pack(&lake, &[Append { table: "t".into(), src, batch, ack, placed: None, rules: None, also: vec![], followed: None }]).await.expect("packed");
            assert!(matches!(seq.submit(flush).await.expect("committed"), Outcome::Acks(_)), "commit {k}");
        }
        let mut stream = Box::pin(steps(lake.clone(), "t".into(), 0, Kind::Rows));
        let (mut sizes, mut total, mut from) = (vec![], 0usize, 0u64);
        while total < 80_000 { // (a step never ends by itself: no item is asked for once every row is in)
            let step = stream.next().await.expect("a step").expect("read");
            assert_eq!(step.from, from, "each step goes on from the last");
            from = step.to;
            let rows: usize = step.rows.iter().map(RecordBatch::num_rows).sum();
            total += rows;
            sizes.push(rows);
        }
        assert!(sizes.len() > 1, "more than one step: {sizes:?}");
        assert!(sizes[..sizes.len() - 1].iter().all(|&n| n <= STEP_ROWS as usize + 1_000), "{sizes:?}");
        assert_eq!(total, 80_000, "every row once");
    }

    /// `/watch` of a name that isn't there is 42P01 (404, as `/live`'s), and of a hidden name whose table is, followed: its
    /// companion (`t$deleted`) may not be made yet.
    #[tokio::test]
    async fn watch_answers_a_missing_name_as_missing_and_follows_a_hidden_one_by_its_table() {
        let lake = Lake::open(&format!("memory://follow-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        crate::write::create_table(&lake, "t", r#"{"columns": [["a", "Int64"]]}"#).await.expect("a table");
        let code = |r: anyhow::Result<()>| crate::codes::of(&r.expect_err("refused"));
        assert_eq!(code(watchable(&lake, "nope", Kind::Rows).await), "42P01");
        assert_eq!(code(watchable(&lake, "nope$deleted", Kind::Rows).await), "42P01");
        assert!(watchable(&lake, "t", Kind::Rows).await.is_ok());
        assert!(watchable(&lake, "t$deleted", Kind::Rows).await.is_ok(), "its companion may not be made yet");
    }
}
