//! A table's changes since a place, wherever they are kept now: the log holds each commit's as it was made (`change::feed`),
//! for a minute or as long as someone still reads it, and the table's files hold them as long as they hold its past
//! (`past.rs`: 7 days unless the table says otherwise): every row's version says the commit that made it, and the old
//! versions kept beside them the commit that ended it. So a reader who comes back after a day reads what a reader who
//! never left did, but for who made each change (`_changed_by`), which only the log says.
use crate::codes::coded;
use crate::past::At;
use crate::rights::Scope;
use crate::store::{seg_key, table_key, Lake, Segment, TableMeta};
use crate::text::{ROW_ID, UPDATED, VERSION};
use anyhow::Result;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, JoinType, Operator};
use datafusion::prelude::{col, ident, lit, when, DataFrame, SessionContext};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::sync::Arc;

/// How its reader asked, as a refusal says it: `changes(t, since => x)`, answered once, or `WATCH t SINCE x`, which goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Form {
    Changes,
    Watch,
}

impl Form {
    pub(crate) fn said(self, table: &str, since: Option<impl std::fmt::Display>) -> String {
        match (self, since) {
            (Form::Changes, None) => format!("changes({table})"),
            (Form::Changes, Some(x)) => format!("changes({table}, since => {x})"),
            (Form::Watch, None) => format!("WATCH {table}"),
            (Form::Watch, Some(x)) => format!("WATCH {table} SINCE {x}"),
        }
    }
}

/// What its reader has of a table already, as `since` says it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Since {
    /// Nothing (`since` left out, 0, NULL): the rows of the oldest commit kept come first, as it had them.
    Nothing,
    /// Every change of this commit and before.
    Commit(u64),
    /// Every change made until this time (microseconds since 1970).
    Time(i64),
    /// All there is now (`'now'`).
    Now,
}

impl Since {
    /// What `v` says: a commit's number, a time as a session in `zone` reads it, `'now'`, nothing. A text says what its words
    /// do (`'41'` is commit 41), as a client that binds every value as a text sends it.
    pub(crate) fn of(form: Form, table: &str, v: &ScalarValue, zone: &str) -> Result<Since> {
        let said = match v.try_as_str() {
            Some(Some(s)) => crate::text::plain_lit(s),
            _ => v.to_string(),
        };
        let refused = |why: &str| coded("22023", format!("{}: {why}", form.said(table, Some(&said))));
        let commit = |n: i64| match u64::try_from(n) {
            Ok(0) => Ok(Since::Nothing),
            Ok(n) => Ok(Since::Commit(n)),
            Err(_) => Err(refused("a commit's number isn't negative")),
        };
        let instant = |v: &ScalarValue| -> Result<Since> {
            let wanted = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, Some("+00:00".into()));
            let at = crate::zones::given_in(&v.to_array()?, zone, &wanted).and_then(|a| Ok(datafusion::arrow::compute::cast(&a, &wanted)?));
            match at.map(|a| ScalarValue::try_from_array(&a, 0)) {
                Ok(Ok(ScalarValue::TimestampMicrosecond(Some(us), _))) => Ok(Since::Time(us)),
                _ => Err(refused(FORMS)),
            }
        };
        match v {
            v if v.is_null() => Ok(Since::Nothing),
            v if v.data_type().is_integer() => match v.cast_to(&DataType::Int64) {
                Ok(ScalarValue::Int64(Some(n))) => commit(n),
                _ => Err(refused(FORMS)),
            },
            ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => match s.trim() {
                w if w.eq_ignore_ascii_case("now") => Ok(Since::Now),
                w if w.eq_ignore_ascii_case("last_run") => Err(coded("0A000", format!("{}: only a pipeline's step keeps its place by itself: give the place, a commit's number or a time", form.said(table, Some("'last_run'"))))),
                w => match w.parse::<i64>() {
                    Ok(n) => commit(n),
                    Err(_) => match crate::stamp_text::zoned(&crate::zones::text_in(w, zone)) {
                        Ok(at) => instant(&ScalarValue::from(&*at)), // (as a cast reads it: `2026-12-01 06:00+00` too)
                        Err(_) => Err(refused(FORMS)),
                    },
                },
            },
            v if matches!(v.data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) => instant(v),
            _ => Err(refused(FORMS)),
        }
    }
}

/// What `since` takes, as its refusals say.
const FORMS: &str = "since takes a commit's number (41), a time ('2026-12-01 10:00', now() - INTERVAL '1 hour'), 'now', or 0 for all of it";

/// The oldest segment still in the log (segments expire oldest first). Some numbers never hold
/// one (a commit number reserved, a big segment's rows running on: `log::span`), so the search
/// looks at a window of them at a time: the first window holding a segment is where it starts.
pub(crate) async fn first_segment(lake: &Lake) -> Result<u64> {
    const WINDOW: u64 = 4096;
    let first = |from: u64| async move { anyhow::Ok(lake.cat.scan_raw(&seg_key(from), &seg_key(from + WINDOW)).await?.keys().next().map(|k| k[2..].parse::<u64>()).transpose()?) }; // (keys only: nothing parsed)
    let (mut lo, mut hi) = (0, lake.visible() + 1); // the answer is in [lo, hi]
    while lo < hi {
        let mid = (lo + hi) / 2;
        match first(mid).await?.is_some() {
            true => hi = mid,
            false => lo = mid + 1,
        }
    }
    Ok(first(lo).await?.unwrap_or(lo))
}

/// The first segment of the log committed at or after `t_ms`.
pub(crate) async fn after_time(lake: &Lake, t_ms: i64) -> Result<u64> {
    let (mut lo, mut hi) = (first_segment(lake).await?, lake.visible() + 1);
    while lo < hi {
        let mid = (lo + hi) / 2;
        match lake.cat.get::<Segment>(&seg_key(mid)).await? {
            Some(s) if (s.ts_ms as i64) < t_ms => lo = mid + 1,
            _ => hi = mid,
        }
    }
    Ok(lo)
}

/// What a reader asks of a table's changes: those since its place, of the commits in (`after`, `upto`], the rows `filters`
/// keep (over the feed's columns; its reader applies each again) and of their columns those at `projection`.
#[derive(Clone, Debug)]
pub(crate) struct Asked {
    pub(crate) form: Form,
    pub(crate) table: String,
    pub(crate) since: Since,
    pub(crate) after: u64,
    pub(crate) upto: Option<u64>,
    pub(crate) filters: Vec<Expr>,
    pub(crate) projection: Option<Vec<usize>>,
}

/// The changes `asked` for, commit by commit, a commit's old versions first, in the feed's columns (`change::feed_schema`):
/// from the table's files up to where its log begins, and from its log after that. `ctx` runs what reads the files, as `scope`,
/// which may read every column of it (`change_feed::table`).
pub(crate) async fn read(lake: &Lake, ctx: &SessionContext, asked: &Asked, scope: &Scope) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let table = asked.table.as_str();
    let upto = asked.upto.unwrap_or_else(|| lake.visible());
    if let Since::Commit(n) = asked.since {
        reached(lake, asked, n).await?;
    }
    // (the log goes on as this reads it: what it let go meanwhile is in the files by then, so it is looked at again)
    let (meta, plan, log) = loop {
        let meta = there(lake, asked).await?;
        let begins = first_segment(lake).await?.saturating_sub(1).max(meta.begins()); // (each change after this commit is in the log)
        let plan = match asked.since {
            Since::Now => Plan { files: None, log: upto },
            // (a WATCH begins with the rows there are, not with how each came to be; a table with no past, with its files')
            Since::Nothing if asked.form == Form::Watch && crate::past::as_of(&meta, upto) => Plan { files: Some(Kept::Whole(upto)), log: upto },
            // (a time the log goes back to: from the first commit after it)
            Since::Time(us) => match after_time(lake, us.div_euclid(1000) + 1).await?.saturating_sub(1) {
                n if n > begins => Plan { files: None, log: n },
                _ => planned(asked, &meta, begins)?,
            },
            _ => planned(asked, &meta, begins)?,
        };
        let after = plan.log.max(asked.after);
        let log = match after < upto {
            true => crate::change::feed(lake, table, after, Some(upto)).await?,
            false => vec![],
        };
        if after >= upto || first_segment(lake).await? <= after + 1 {
            break (meta, plan, log);
        }
    };
    let projection = asked.projection.clone();
    let log = futures::stream::iter(log).map(move |b| projected(b, projection.as_deref()));
    let Some(from) = plan.files else { return Ok(log.boxed()) };
    let kept = from_files(lake, ctx, asked, &meta, from, plan.log.min(upto), scope).await?;
    Ok(kept.chain(log).boxed())
}

/// `asked`'s changes to now, and then each commit's as it is made, for as long as its reader takes them (`WATCH t`). It ends
/// by an error alone, which says how to go on: its table gone, made anew or with other columns, its reader no longer let read
/// it, its node stopping. What it waits for between commits is no work of its statement's: its turn is another's meanwhile.
pub(crate) async fn watch(lake: Arc<Lake>, ctx: SessionContext, asked: Asked, scope: Scope) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    if let Since::Commit(n) = asked.since {
        reached(&lake, &asked, n).await?;
    }
    let (rights, moved) = (lake.cat.rights_version(), lake.cat.rights_changed()); // (before what they are of is read: a change meanwhile is seen)
    let (at, standing) = (lake.visible(), crate::users::standing(&lake, &scope).await?);
    let meta = there(&lake, &asked).await?;
    let first = read(&lake, &ctx, &Asked { upto: Some(at), ..asked.clone() }, &scope).await?;
    let (hwm, schema) = (lake.hwm.subscribe(), crate::change::feed_schema(&meta)?);
    let begins = meta.begins();
    let on = Watch { lake, ctx, asked, scope, standing, rights, hwm, moved, at, begins, schema, _took: Default::default() };
    let later = futures::stream::try_unfold(on, |mut on| async move { anyhow::Ok(Some((on.next().await?, on))) });
    Ok(first.chain(later.try_flatten()).boxed())
}

/// The table `asked` reads, as it is now.
async fn there(lake: &Lake, asked: &Asked) -> Result<Arc<TableMeta>> {
    lake.cat.meta(&table_key(&asked.table)).await?.ok_or_else(|| coded("42P01", format!("no table {}", asked.table)))
}

/// A `WATCH` past its first part: every change up to commit `at` is sent.
struct Watch {
    lake: Arc<Lake>,
    ctx: SessionContext,
    asked: Asked,
    scope: Scope,
    standing: Option<std::collections::BTreeSet<String>>, // (what its reader's sign-in stands on, as it was at `rights`)
    rights: u64,
    hwm: tokio::sync::watch::Receiver<u64>,
    moved: tokio::sync::watch::Receiver<u64>, // (`Catalog::rights_changed`)
    at: u64,
    begins: u64, // (`TableMeta::begins` as it began: the table is another once it moves)
    schema: datafusion::arrow::datatypes::SchemaRef,
    _took: crate::follow::Held, // (the step it read last, held for the readers still to take it)
}

impl Watch {
    /// The next commits' changes of the table, once there are any.
    async fn next(&mut self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        loop {
            self.hwm.borrow_and_update();
            let now = self.lake.visible();
            if now == self.at {
                self.wait().await?;
                continue;
            }
            self.goes_on().await?;
            let upto = crate::follow::step_end(&self.lake, &self.asked.table, self.at, now).await?;
            let (rows, took) = crate::follow::shared_read(&self.lake, &self.asked.table, self.at, upto, crate::follow::Kind::Changes).await?;
            // (looked at once they are read, as the log lets go of its oldest meanwhile: a reader slower than it is kept
            // reads the rest from the files, as one who comes back does)
            if !holds_after(&self.lake, self.at).await? {
                let asked = Asked { since: Since::Commit(self.at), upto: Some(now), ..self.asked.clone() };
                self.at = now;
                return read(&self.lake, &self.ctx, &asked, &self.scope).await;
            }
            (self.at, self._took) = (upto, took);
            if rows.iter().any(|b| b.num_rows() > 0) {
                let projection = self.asked.projection.clone();
                return Ok(futures::stream::iter(rows).map(move |b| projected(b, projection.as_deref())).boxed());
            }
        }
    }

    /// Until the lake's next commit.
    async fn wait(&mut self) -> Result<()> {
        let node = self.lake.node.clone();
        let more = crate::audit::rests(crate::app::rests(self.hwm.changed()));
        let ends = self.scope.until().map(|at| std::time::Duration::from_millis((at + 1).saturating_sub(crate::clock::wall_ms())));
        let ended = async {
            match ends {
                Some(d) => tokio::time::sleep(d).await,
                None => std::future::pending().await,
            }
        };
        let on = tokio::select! {
            more = more => more.is_ok(),
            // (a change of who may do what; its reader's credential ends: looked at now, with no change of a table to wait for)
            moved = self.moved.changed() => {
                moved?;
                return self.goes_on().await;
            }
            () = ended => return self.goes_on().await,
            () = node.drain.closing() => false,
        };
        match on {
            true => Ok(()),
            false => Err(coded("57P01", format!("this node is stopping: go on at another, {}", self.from_here()))),
        }
    }

    /// Whether its reader may have the changes after `at`: the table is still the one it began with, its columns too, and
    /// its reader still who it was.
    async fn goes_on(&mut self) -> Result<()> {
        let table = &self.asked.table;
        let meta = there(&self.lake, &self.asked).await?;
        if meta.begins() != self.begins {
            return Err(coded("22023", format!("{table} is another table since commit {} (CREATE OR REPLACE, or a rename): read it from the start, {}", meta.begins(), self.asked.form.said(table, None::<u64>))));
        }
        if crate::change::feed_schema(&meta)? != self.schema {
            return Err(coded("0A000", format!("{table}'s columns changed: read on with the new ones, {}", self.from_here())));
        }
        if self.scope.until().is_some_and(|at| at <= crate::clock::wall_ms()) {
            return Err(coded("28000", format!("the sign-in of {} has ended: sign in again and go on, {}", self.scope.user(), self.from_here())));
        }
        let rights = self.lake.cat.rights_version();
        if rights != self.rights {
            let now = crate::users::standing(&self.lake, &self.scope).await?;
            if !self.standing.as_ref().is_none_or(|was| now.is_some_and(|now| was.is_subset(&now))) {
                return Err(coded("28000", format!("what {} may do here has changed: sign in again and go on, {}", self.scope.user(), self.from_here())));
            }
            self.rights = rights;
        }
        Ok(())
    }

    /// The statement that goes on where this one stops.
    fn from_here(&self) -> String { self.asked.form.said(&self.asked.table, Some(self.at)) }
}

/// A feed's batch with the columns at `projection` (all of them without one).
fn projected(b: RecordBatch, projection: Option<&[usize]>) -> Result<RecordBatch> {
    Ok(match projection {
        Some(p) => b.project(p)?,
        None => b,
    })
}

/// Whether the log holds every commit after `after`.
async fn holds_after(lake: &Lake, after: u64) -> Result<bool> {
    let next = lake.cat.scan_raw(&seg_key(after + 1), &seg_key(after + 2)).await?;
    Ok(!next.is_empty() || first_segment(lake).await? <= after + 1)
}

/// A commit still to come is no place to go on from: an empty answer would hide that it is another database's, or a table's
/// count of something else.
async fn reached(lake: &Lake, asked: &Asked, n: u64) -> Result<()> {
    if n > lake.visible() {
        lake.cat.settle().await?; // (a node behind the leader: another node's commit)
    }
    match lake.visible() {
        last if n > last => Err(coded("22023", format!("{}: there is no commit {n} yet, the last is {last}: give one the database has made", asked.form.said(&asked.table, Some(n))))),
        _ => Ok(()),
    }
}

/// Where a table's changes are read: of its files those `files` says, up to commit `log`, then the log's after it.
struct Plan {
    files: Option<Kept>,
    log: u64,
}

/// The changes a table's files are read for.
#[derive(Clone, Copy, Debug)]
enum Kept {
    /// The rows as this commit had them, each as made then, and every change after it.
    Whole(u64),
    /// Every change after this commit.
    After(u64),
    /// Every change made after this time (µs since 1970).
    Later(i64),
}

/// How the changes since `since`, of the commits after `after`, are read: the log is whole after commit `begins`, the files
/// as far back as the table's past is kept (`past::kept_since`). A place before that is refused, as what came between is gone.
fn planned(asked: &Asked, meta: &TableMeta, begins: u64) -> Result<Plan> {
    let (table, after) = (&asked.table, asked.after);
    let since = match asked.since {
        Since::Commit(n) => Since::Commit(n.max(after)),
        since => since,
    };
    let log = Plan { files: None, log: begins };
    match since {
        Since::Commit(n) if n >= begins => return Ok(Plan { files: None, log: n }),
        _ if after >= begins => return Ok(log),
        _ => {}
    }
    let whole_of = asked.form.said(table, None::<u64>);
    let said = || match since {
        Since::Time(us) => asked.form.said(table, Some(format!("'{}'", crate::past::stamp(us.div_euclid(1000) as u64)))),
        Since::Commit(n) => asked.form.said(table, Some(n)),
        _ => whole_of.clone(),
    };
    let before = |(v, ms): (u64, u64)| match since {
        Since::Commit(n) => n < v,
        Since::Time(us) => us < ms as i64 * 1000,
        _ => true,
    };
    let made = meta.made.unwrap_or_default();
    let whole = before(made); // (nothing of it was there yet: all of it came since)
    if whole && since != Since::Nothing && meta.in_place_of.is_some() {
        return Err(coded("22023", format!("{}: CREATE OR REPLACE made {table} anew at commit {} ({}), and what changed before that was another table: read it whole, {whole_of}", said(), made.0, crate::past::stamp(made.1))));
    }
    // (rows that add up by key (a MERGE table's), and a keyed table read by other engines or with a ttl, keep no old versions)
    if !meta.key.is_empty() && !crate::tier::keeps_past(meta) {
        if whole && meta.merge.is_empty() {
            let now = begins.max(meta.tiered).max(meta.rows_at);
            return Ok(Plan { files: Some(Kept::Whole(now)), log: now });
        }
        return Err(coded("22023", format!("{}: {table} keeps no past, so its changes are kept only as long as the log, since commit {begins}: read {table} itself, then its changes since last_commit()", said())));
    }
    let kept = crate::past::kept_since(meta);
    if let Some(kept) = kept.filter(|kept| !whole && before(*kept)) {
        return Err(coded("22023", format!("{}: the changes before commit {} ({}) are no longer kept: read it whole, {whole_of}, or ask for its past to be kept longer (retention)", said(), kept.0, crate::past::stamp(kept.1))));
    }
    if meta.files.is_empty() && meta.sealed.is_none() && meta.versions.is_empty() && !meta.changed {
        return Ok(log); // (all of it is in the log)
    }
    let files = match since {
        Since::Commit(n) if !whole => Kept::After(n),
        Since::Time(us) if !whole => Kept::Later(us),
        _ => Kept::Whole(kept.map_or(0, |(v, _)| v).max(made.0)),
    };
    Ok(Plan { files: Some(files), log: begins })
}

/// The changes `from` says that `meta`'s files hold (and its old versions', its log's rows still to tier beside them), of the
/// commits up to `upto`, as `read` gives them. Each stored column goes by its place in the feed here (`c0`, `c1`, …), so no
/// column of the table's can be taken for one of this read's own.
async fn from_files(lake: &Lake, ctx: &SessionContext, asked: &Asked, meta: &Arc<TableMeta>, from: Kept, upto: u64, scope: &Scope) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    const OLD: &str = "_old_version";
    let table = asked.table.as_str();
    let with_sys = crate::sys::with_sys(meta);
    let stored: Vec<&str> = with_sys.live().map(|(stored, _, _)| stored).collect();
    let at = |i: usize| format!("c{i}");
    let of = |name: &str| at(stored.iter().position(|s| *s == name).expect("a system column"));
    let (row, version, updated) = (of(ROW_ID), of(VERSION), of(UPDATED));
    let one = |i: i32| lit(i).alias("side");
    let text = |s: &str| lit(ScalarValue::Utf8(Some(s.into())));
    // (its columns by place, `version` read from another, with what each row is and its side of its commit: old versions first)
    let shown = |df: DataFrame, read: &str, kind: Expr, side: i32| -> Result<DataFrame> {
        let columns = stored.iter().enumerate().map(|(i, s)| if *s == VERSION { col(read) } else { ident(*s) }.alias(at(i)));
        Ok(df.select(columns.chain([kind.alias("kind"), one(side)]).collect::<Vec<_>>())?)
    };
    let within = |df: DataFrame| -> Result<DataFrame> {
        let after = match from {
            Kept::Whole(n) | Kept::After(n) => col(&version).gt(lit(n as i64)),
            Kept::Later(us) => col(&updated).gt(lit(ScalarValue::TimestampMicrosecond(Some(us), Some("UTC".into())))),
        };
        Ok(df.filter(after.and(col(&version).lt_eq(lit(upto as i64))))?)
    };
    let mut all = match meta.key.is_empty() {
        true => {
            let old = crate::query::stands(lake, table, meta).await?;
            let now = Some(lake.visible());
            let mut made = shown(ctx.read_table(crate::query::aside_view(lake, table, meta, old.clone(), now, scope).await?)?, VERSION, text("insert"), 1)?;
            match old {
                Some(old) => {
                    let old = ctx.read_table(crate::query::aside_view(lake, &crate::sys::deleted(table), &old, None, now, scope).await?)?;
                    made = made.union(shown(crate::past::made_at(old.clone(), &old)?, OLD, text("insert"), 1)?)?;
                    let (made, gone) = (within(made)?, within(shown(old, VERSION, text("delete"), 0)?)?);
                    // (a version made by the commit that ended another of the same row: an UPDATE's)
                    let updates = |of: DataFrame, beside: DataFrame, what: &str| -> Result<DataFrame> {
                        let beside = beside.select(vec![col(&row).alias("r"), col(&version).alias("v")])?;
                        let kind = when(col("mark"), text(what)).otherwise(col("kind"))?.alias("kind");
                        let columns = (0..stored.len()).map(|i| col(at(i))).chain([kind, col("side")]).collect::<Vec<_>>();
                        Ok(of.join(beside, JoinType::LeftMark, &[&row, &version], &["r", "v"], None)?.select(columns)?)
                    };
                    updates(gone.clone(), made.clone(), "update_preimage")?.union(updates(made, gone, "update_postimage")?)?
                }
                None => within(made)?,
            }
        }
        false => {
            let (tail, files) = crate::query::sources(lake, ctx, table, &with_sys, Some(lake.visible()), false, scope).await?;
            let mut parts: Vec<DataFrame> = tail.into_iter().chain(files).collect();
            if !with_sys.versions.is_empty() {
                parts.push(crate::query::files_once(lake, ctx, &with_sys.versions.iter().collect::<Vec<_>>(), &with_sys, &crate::tier::history_schema(&with_sys)?).await?);
            }
            let kind = match with_sys.columns().any(|(c, _)| c == "_deleted") {
                true => when(ident("_deleted").is_true(), text("delete")).otherwise(text("upsert"))?,
                false => text("upsert"),
            };
            let mut all = None;
            for part in parts {
                let part = within(shown(part, VERSION, kind.clone(), 1)?)?;
                all = Some(match all {
                    Some(all) => DataFrame::union(all, part)?,
                    None => part,
                });
            }
            match all {
                Some(all) => all,
                None => return Ok(futures::stream::empty().boxed()),
            }
        }
    };
    if let Kept::Whole(n) = from {
        let then = crate::past::rows_then(lake, ctx, table, meta, None, &At::Version(n as i64), None, true, scope).await?;
        all = all.union(shown(then, VERSION, text(if meta.key.is_empty() { "insert" } else { "upsert" }), 1)?)?;
    }
    // (in the feed's columns: the table's by their places, then `_change_type`, and `_changed_by`, which the files don't say)
    let schema = crate::change::feed_schema(meta)?;
    let named: Vec<Expr> = schema.fields().iter().enumerate().map(|(i, f)| match i < stored.len() {
        true => col(at(i)),
        false if f.name() == crate::text::CHANGED_BY => lit(ScalarValue::Utf8(None)),
        false => col("kind"),
    }).collect();
    let places: std::collections::HashMap<&str, &Expr> = schema.fields().iter().map(|f| f.name().as_str()).zip(&named).collect();
    for f in asked.filters.iter().filter(|f| simple(f)) {
        let f = f.clone().transform(|e| Ok(match &e {
            Expr::Column(c) => places.get(c.name.as_str()).map_or_else(|| Transformed::no(e.clone()), |p| Transformed::yes((*p).clone())),
            _ => Transformed::no(e),
        }))?.data;
        all = all.filter(f)?;
    }
    if asked.after > 0 {
        all = all.filter(col(&version).gt(lit(asked.after as i64)))?;
    }
    let projection = asked.projection.clone().unwrap_or_else(|| (0..named.len()).collect());
    if !projection.is_empty() {
        all = all.sort([&version, "side", &row].map(|c| col(c).sort(true, false)).to_vec())?; // (a count of them needs no order)
    }
    let columns: Vec<Expr> = projection.iter().enumerate().map(|(k, i)| named[*i].clone().alias(format!("p{k}"))).collect();
    let all = all.select(if columns.is_empty() { vec![col("side")] } else { columns })?;
    let projected = Arc::new(schema.project(&projection)?);
    let rows = all.execute_stream().await?;
    Ok(rows.map(move |b| {
        let b = b?;
        let columns = projected.fields().iter().zip(b.columns()).map(|(f, c)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<std::result::Result<Vec<_>, _>>()?;
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
        Ok(RecordBatch::try_new_with_options(projected.clone(), columns, &options)?)
    }).boxed())
}

/// Whether `e` only compares columns with constants: what a read of the files may filter by, whatever session asks.
fn simple(e: &Expr) -> bool {
    let mut only = true;
    let _ = e.apply(|e| {
        only &= match e {
            Expr::BinaryExpr(b) => b.op.is_logic_operator() || matches!(b.op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom),
            Expr::Column(_) | Expr::Literal(..) | Expr::Not(_) | Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::InList(_) | Expr::Between(_) => true,
            _ => false,
        };
        Ok(if only { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    only
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `since` says, whichever type a client binds it as: a commit, a time on the session's clock, `'now'`, nothing yet.
    #[test]
    fn a_place_is_a_commit_a_time_now_or_nothing() {
        let of = |v: ScalarValue| Since::of(Form::Changes, "t", &v, "Asia/Karachi");
        let at = 1_796_104_800_000_000; // (2026-12-01 06:00 UTC, 11:00 in Karachi)
        for (v, want) in [
            (ScalarValue::from(41i64), Since::Commit(41)),
            (ScalarValue::from(41i32), Since::Commit(41)),
            (ScalarValue::from("41"), Since::Commit(41)),
            (ScalarValue::from(0i64), Since::Nothing),
            (ScalarValue::from("0"), Since::Nothing),
            (ScalarValue::Null, Since::Nothing),
            (ScalarValue::Utf8(None), Since::Nothing),
            (ScalarValue::from("Now"), Since::Now),
            (ScalarValue::from("2026-12-01 11:00"), Since::Time(at)),
            (ScalarValue::from("2026-12-01 06:00+00"), Since::Time(at)),
            (ScalarValue::TimestampMicrosecond(Some(at), Some("+00:00".into())), Since::Time(at)),
            (ScalarValue::TimestampMicrosecond(Some(at + 5 * 3_600_000_000), None), Since::Time(at)),
            (ScalarValue::TimestampNanosecond(Some((at + 5 * 3_600_000_000) * 1000), None), Since::Time(at)),
            (ScalarValue::Date32(Some(20_788)), Since::Time(at - 11 * 3_600_000_000)),
        ] {
            assert_eq!(of(v.clone()).unwrap_or_else(|e| panic!("{v:?}: {e:#}")), want, "{v:?}");
        }
        for v in [ScalarValue::from(-1i64), ScalarValue::from("-1"), ScalarValue::from(2.5f64), ScalarValue::from(true), ScalarValue::from("yesterday"), ScalarValue::from("4.5"), ScalarValue::new_interval_dt(1, 0)] {
            let e = of(v.clone()).expect_err("no place");
            assert_eq!(crate::codes::of(&e), "22023", "{v:?}: {e:#}");
        }
        assert_eq!(crate::codes::of(&of(ScalarValue::from("last_run")).unwrap_err()), "0A000");
    }
}
