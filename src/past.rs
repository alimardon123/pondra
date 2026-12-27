//! A table's past (ADR-043): `FROM t AT (VERSION => n)`, `AT (TIMESTAMP => t)` and
//! `AT (OFFSET => -60)` (seconds before now) read an append table as it was then. Nothing is kept
//! for it but the rows: every row carries the commit that made it (`_version`) and when
//! (`_updated_at`), and a change keeps the versions it replaced in `{t}$deleted` (invariant 55),
//! for the table's retention (`tier::purge`).
//!
//! Where SQL comes in, `t AT (…)` is read as `pondra_at(t, version => …)` (`past_names::at`, a hook of the fallback
//! dialect), then a table of its own, `"at:<base64url JSON>"` (`past_names::table_factor`), which every
//! session reading it registers (`table`), as files anywhere are (`ext.rs`).
//! An own table's past (CREATE TABLE … USING iceberg) is its format's snapshots, read from its current metadata (`own_then`, I9f). A moment before its oldest snapshot kept, once its upkeep let older ones go, is refused (`past_from`, I9g).

use anyhow::{anyhow, bail, ensure, Result};
use crate::past_names::Spec;
use crate::store::{table_key, Lake, TableMeta};
use anyhow::Context;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::common::{JoinType, ScalarValue};
use datafusion::prelude::*;
use std::sync::Arc;

/// The moment a table is read as of.
pub(crate) enum At {
    Version(i64),
    Time(i64), // microseconds since 1970, UTC
}

/// The table `name` (`at:…`) stands for, read as of `upto` as any is: (the table's name as a grant names it, its rows
/// as they were). `sys`: with the system columns, which the query names. The name is the one a plain read is guarded
/// under (`t` for `public.t`, `b.t` for `b.public.t`), so a grant reads the same for both (11-06 audit L3: `b.public.t
/// AT (…)` was guarded as written, and a user granted `SELECT ON b.t` was refused).
///
/// As of commit `n`, an append table is its rows made by `n` (`_version <= n`), and the old
/// versions of rows changed since that were there at `n` (`{t}$deleted`: `_old_version <= n <
/// _version`). As of a time, the rows made by then, and, of a row changed since, the version its
/// first change after then replaced, if the row was made by then.
/// `attached`: the table is an attached lake's (`b.t AT (…)`, read as `SELECT … FROM b.t` reads it: that lake's sign-in and
/// newest commit, and only the grants that name it).
/// `inside`: a table a view read at a moment reads (`view`), which its reader reads as that view reads it, by a name no
/// query writes (`Spec::within`; a query that writes one is told there is no such table).
pub async fn table(lake: &Lake, ctx: &SessionContext, name: &str, upto: Option<u64>, sys: bool, scope: &crate::rights::Scope, inside: bool) -> Result<(String, Arc<dyn TableProvider>, bool)> {
    let spec = Spec::of(name)?;
    let t = &spec.table;
    ensure!(inside || spec.within.is_none(), "no table {t}");
    let (other, local) = crate::ddl::resolve(lake, t).await?;
    let attached = other.is_some();
    let named = match attached {
        true => format!("{}.{local}", t.split('.').next().unwrap_or_default()), // (the attached lake's name, then its table's as it keeps it)
        false => local.clone(),
    };
    // (a table or view the caller holds nothing on is one that isn't there, before anything is said of it: that it is a view,
    // keyed, or when it was made, as a plain read says "no table": 11-08 audit M4)
    ensure!(inside || if attached { scope.knows_named(&named) } else { scope.knows(&named) }, "no table {t}");
    let upto = match &other {
        Some(o) => {
            crate::users::across(lake, o, t.split('.').next().unwrap_or_default(), scope).await?; // (a lake that signs in on its own: refused, as its plain reads are)
            o.cat.settle().await?;
            Some(o.visible())
        }
        None => upto,
    };
    let (home, lake) = (lake, other.as_deref().unwrap_or(lake)); // (`home`: where the query was written, whose words AT's value is in)
    let Some(meta) = lake.cat.meta(&table_key(&local)).await? else {
        if lake.cat.get_raw(&crate::ddl::query_key(&local)).await?.is_some() {
            // (this lake's own views are read at a moment, `view`: another database's still name it)
            return Err(crate::codes::coded("0A000", format!("{t} AT (…): {t} is another database's view, and only its tables are read as they were: write the view's query with each of its tables AT (…)")));
        }
        bail!("no table {t}");
    };
    let mut given_at = None; // (I12b: a moment before ALTER TABLE … SET USING gave it to its format, read below as the Pondra table it was)
    if let Some(f) = meta.kept_by() {
        // (I9f: an own table's past is its format's snapshots, not Pondra's log: `own_then`)
        let at = when(home, &spec, scope).await?;
        if meta.in_place_of.is_some() && meta.made.is_some_and(|(v, ms)| before(&at, v, ms)) {
            // (I12b: its entry then, kept aside by its give-out (`ddl::give_out`): `was` reads it, for the table's own readers. An own table takes
            // no other's place (I9c, `replace::replaceable`), so its `in_place_of` is its give-out's; a database attached at a version before
            // stands where the table was Pondra's, and reads it so)
            given_at = Some(at);
        } else if spec.moment && matches!(at, At::Version(_)) {
            // (R1, L1: a database attached AT (VERSION => n) stands at its commit n, which is none of the table's snapshots, and no commit
            // maps to a time: refused by name, never read as a snapshot id)
            return Err(crate::codes::coded("0A000", format!("{t} AT (…): {t} is kept by {f}: a database's version isn't one of its snapshots; read it AT (TIMESTAMP => …), or AT (VERSION => one of its snapshot ids)")));
        } else {
            return Ok((named, own_then(lake, ctx, t, &local, &meta, &at, scope).await?, attached));
        }
    } else {
        readable(t, &meta)?;
    }
    let at = match given_at {
        Some(at) => at,
        None => when(home, &spec, scope).await?,
    };
    let Was { meta, deleted: kept, name: local, upto } = was(lake, t, meta, local, &at, upto, scope).await?;
    let kept: Option<Option<Arc<TableMeta>>> = kept.map(|d| d.map(Arc::new)); // (Some: a table set aside, and its `$deleted` kept with it)
    readable(t, &meta)?; // (the table it replaced, when the asked time is before that)
    // (a moment the table has no past for is a value out of its range: 22023, as a bad argument is)
    if let Some((v, ms)) = kept_since(&meta).filter(|(v, ms)| before(&at, *v, *ms)) {
        return Err(crate::codes::coded("22023", format!("{t} AT (…): its past is kept from version {v} ({}) on (its retention: ALTER TABLE {t} SET (retention = '7 days') keeps more from now on)", stamp(ms))));
    }
    if let Some((v, ms)) = meta.made.filter(|(v, ms)| before(&at, *v, *ms)) {
        // (strictly before `v`: at `v` itself the table may already be there, as after CREATE TABLE)
        return Err(unmade(t, v, ms));
    }
    let rows = rows_then(lake, ctx, &local, &meta, kept, &at, upto, sys, scope).await?;
    Ok((named, crate::query::named(rows.into_view(), &meta, false)?, attached))
}

/// An own table's past (I9f, `CREATE TABLE … USING iceberg`): its format's, read from the metadata its entry names now, whose snapshots are its
/// history (`table_formats::as_of`): `VERSION => n` is the snapshot whose id is n (an Iceberg table's version is its snapshot id), a time
/// (TIMESTAMP, OFFSET) the snapshot current then. A time before it was made is refused as a Pondra table's is (`made`: one made again under
/// its name has another folder and other snapshots); a time after, before its first snapshot, reads it empty, as it was (its first metadata
/// has none, I9c). Read as its current metadata is (`query::table_view_once`: no system columns, no log); the caller guards it. A time
/// before its oldest snapshot kept, once its upkeep let older ones go (`past_from`, I9g), is refused (22023).
async fn own_then(lake: &Lake, ctx: &SessionContext, t: &str, local: &str, meta: &Arc<TableMeta>, at: &At, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    use crate::table_formats::Past;
    if let (At::Time(_), Some((v, ms))) = (at, meta.made.filter(|(v, ms)| before(at, *v, *ms))) {
        return Err(unmade(t, v, ms)); // (R3)
    }
    if let (At::Time(_), Some((_, ms))) = (at, kept_since(meta).filter(|(v, ms)| before(at, *v, *ms))) {
        // (I9g: its upkeep let its snapshots before that go, `tier::own_upkeep`: a moment then is refused, never read empty)
        return Err(crate::codes::coded("22023", format!("{t} AT (…): its past is kept from {} on: its snapshots before that were let go once its retention passed", stamp(ms))));
    }
    let past = match at {
        At::Version(id) => Past::Snapshot(*id),
        At::Time(us) => Past::Time(*us),
    };
    let entry = match crate::table_formats::as_of(lake, local, meta, past, scope).await {
        Ok(entry) => entry,
        // (made by then, written only since: no snapshot that early, so it was empty. A time's only 22023 here is that one)
        Err(e) if matches!(at, At::Time(_)) && crate::codes::of(&e) == "22023" => {
            let mut empty = Arc::unwrap_or_clone(crate::table_formats::current(lake, local, meta, scope).await?);
            empty.files.clear();
            Arc::new(empty)
        }
        Err(e) => return Err(e.context(format!("{t} AT (…)"))),
    };
    crate::query::named(crate::query::table_view_once(lake, ctx, local, entry, None, None, scope).await?, meta, false)
}

/// `name` as a REPEATABLE READ transaction's snapshot, commit `n`, reads it once its files have rows of a commit after `n`
/// (a tier round or a file commit since) or let go of rows it had at `n` (a purge since): as `name AT (VERSION => n)`
/// reads it, in its stored names (`query::table_read`). Its files read now with the log to `n` would show those commits'
/// rows (12-02: a key another session updated read as updated once a tier round moved it). A table that can't be read as
/// it was at `n` (`as_of`: made since, its past kept from after `n`, or keyed with none kept: a ttl, a merge, published) refuses
/// the statement (40001), as a row it read that changed since would: run the transaction again.
pub(crate) async fn in_snapshot(lake: &Lake, ctx: &SessionContext, name: &str, meta: &Arc<TableMeta>, n: u64, sys: bool, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    if !as_of(meta, n) {
        return Err(crate::codes::coded("40001", format!("could not serialize access to {name}: rows of it moved into its files since this transaction's snapshot, and it keeps no past to read them as they were then. Run the transaction again")));
    }
    // (the log to the newest commit, and every change's old versions taken out: those alive at `n` come back from `$deleted`)
    Ok(rows_then(lake, ctx, name, meta, None, &At::Version(n as i64), None, sys, scope).await?.into_view())
}

/// Can `meta`'s table be read as it was at commit `n`: not made after it, its past kept from `n` or before (`kept_since`),
/// and, keyed, keeping its past (`tier::keeps_past`: none with a ttl, a merge, or published)? Where it can't, a REPEATABLE
/// READ snapshot's read refuses it (`in_snapshot`, 40001) and a run of a GROUP BY over joins works every key out
/// (`rerun::whole`).
pub(crate) fn as_of(meta: &TableMeta, n: u64) -> bool {
    let at = At::Version(n as i64);
    let since = |v: Option<(u64, u64)>| v.is_some_and(|(v, ms)| before(&at, v, ms));
    !(since(meta.made) || since(kept_since(meta)) || (!meta.key.is_empty() && !crate::tier::keeps_past(meta)))
}

/// `meta`'s rows at `at`, in its stored names: a keyed table's (`keyed`), or an append table's made by then and the old
/// versions of those changed since (`table`). `local`: the name its rows in the log are under. `kept`: a table set
/// aside's `$deleted`, kept with it (`Was`).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
#[allow(clippy::too_many_arguments)]
pub(crate) fn rows_then<'a>(lake: &'a Lake, ctx: &'a SessionContext, local: &'a str, meta: &'a Arc<TableMeta>, kept: Option<Option<Arc<TableMeta>>>, at: &'a At, upto: Option<u64>, sys: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<DataFrame>> {
    Box::pin(rows_then_body(lake, ctx, local, meta, kept, at, upto, sys, scope))
}

/// `rows_then`'s body, as its box polls it.
#[allow(clippy::too_many_arguments)]
async fn rows_then_body(lake: &Lake, ctx: &SessionContext, local: &str, meta: &Arc<TableMeta>, kept: Option<Option<Arc<TableMeta>>>, at: &At, upto: Option<u64>, sys: bool, scope: &crate::rights::Scope) -> Result<DataFrame> {
    use crate::text::{CREATED, ROW_ID, UPDATED, VERSION};
    if !meta.key.is_empty() {
        return keyed(lake, ctx, local, meta, kept.is_some(), at, upto, sys, scope).await;
    }
    let ts = |us: i64| lit(ScalarValue::TimestampMicrosecond(Some(us), Some("UTC".into())));
    let user: Vec<Expr> = meta.columns().map(|(c, _)| ident(c)).collect();
    let shown = |more: Vec<Expr>| user.iter().cloned().chain(more).collect::<Vec<_>>();
    let system = || if sys { [ROW_ID, VERSION, CREATED, UPDATED].map(col).to_vec() } else { vec![] };
    let upto = Some(upto.unwrap_or_else(|| lake.visible()));
    let dmeta = match kept {
        Some(d) => d, // (kept aside with the table it is the changed rows of)
        None => crate::query::stands(lake, local, meta).await?,
    };
    let rows = ctx.read_table(crate::query::aside_view(lake, local, meta, dmeta.clone(), upto, scope).await?)?;
    let made = match at {
        At::Version(n) => col(VERSION).lt_eq(lit(*n)),
        At::Time(us) => col(UPDATED).lt_eq(ts(*us)),
    };
    let mut out = rows.filter(made)?.select(shown(system()))?;
    if let Some(dmeta) = dmeta {
        let d = ctx.read_table(crate::query::aside_view(lake, &crate::sys::deleted(local), &dmeta, None, upto, scope).await?)?;
        let old = match at {
            At::Version(n) => d.clone().filter(col("_old_version").lt_eq(lit(*n)).and(col(VERSION).gt(lit(*n))))?,
            At::Time(us) => {
                let after = d.clone().filter(col(UPDATED).gt(ts(*us)).and(col(CREATED).lt_eq(ts(*us))))?;
                let first = after.clone().aggregate(vec![col(ROW_ID).alias("__r")], vec![datafusion::functions_aggregate::expr_fn::min(col(VERSION)).alias("__v")])?;
                after.join(first, JoinType::Inner, &[ROW_ID, VERSION], &["__r", "__v"], None)?
            }
        };
        let old = match sys {
            true => made_at(old, &d)?.select(shown(vec![col(ROW_ID), col("_old_version").alias(VERSION), col(CREATED), col(UPDATED)]))?,
            false => old.select(shown(vec![]))?,
        };
        out = out.union(old)?;
    }
    Ok(out)
}

/// `old`, rows of a table's changed ones (`{t}$deleted`, `all` of them), with the time each one's version was made as its
/// `_updated_at`, where they say when it ended: the time of the change before it, or, of a row's first, the row's own.
pub(crate) fn made_at(old: DataFrame, all: &DataFrame) -> Result<DataFrame> {
    use crate::text::{CREATED, ROW_ID, UPDATED, VERSION};
    let before = all.clone().select(vec![col(ROW_ID).alias("__r2"), col(VERSION).alias("__v2"), col(UPDATED).alias("__u2")])?;
    let made = datafusion::functions::expr_fn::coalesce(vec![col("__u2"), col(CREATED)]);
    Ok(old.join(before, JoinType::Left, &[ROW_ID, "_old_version"], &["__r2", "__v2"], None)?.with_column(UPDATED, made)?)
}

/// A keyed table as of `at` (I2, his pick 11-29: exact to the statement): of each key, the version that was its newest
/// then, unless that was a delete. Its files and its log hold each key's versions from its last fold or merge on, and
/// its history (`TableMeta::versions`) the ones those let go, each with the commit and time its next one came in
/// (`_dead_in`, `_dead_at`). As of commit `n`: the versions made by `n` from the files and the log (`_version <= n`),
/// and those from the history that were still the newest at `n` (`_dead_in > n` too); of each key, the newest of them.
/// As of a time, the same by `_updated_at` and `_dead_at`. Read as today's rows are (`query::newest_rows`), not by ranking
/// every version (a sort of the whole table: 1.06 s for 2M keys where today's read takes 0.06 s): each generation of its
/// files holds one row per key, newer ones newer versions, and the log's rows are newer than every file's; a history
/// version still the newest at `n` is newer than any file's version of its key made by then, and older than any of the
/// log's (the log's rows came after every fold), so it goes as a part between the log and the files: of each key, the
/// newest of those (a merge marks a version it lets go dead in the next one it read, maybe past a version in the history). Each key's newest
/// part is worked out from the keys of every part but the oldest, so a table of one file and a short past reads its file
/// once, less the keys the past or the log hold.
async fn keyed(lake: &Lake, ctx: &SessionContext, name: &str, table: &TableMeta, aside: bool, at: &At, upto: Option<u64>, sys: bool, scope: &crate::rights::Scope) -> Result<DataFrame> {
    use crate::text::{CREATED, ROW_ID, UPDATED, VERSION};
    use datafusion::functions_aggregate::expr_fn::first_value;
    let meta = crate::sys::with_sys(table);
    let ts = |us: i64| lit(ScalarValue::TimestampMicrosecond(Some(us), Some("UTC".into())));
    let columns: Vec<Expr> = meta.columns().map(|(c, _)| ident(c)).chain([col("_ord")]).collect();
    let made = match at {
        At::Version(n) => col(VERSION).lt_eq(lit(*n)),
        At::Time(us) => col(UPDATED).lt_eq(ts(*us)),
    };
    let (tail, files) = crate::query::sources(lake, ctx, name, &meta, upto, aside, scope).await?;
    let tail = tail.map(|t| t.filter(made.clone())).transpose()?;
    let mut parts = vec![];
    if !meta.versions.is_empty() {
        let history = crate::query::files_once(lake, ctx, &meta.versions.iter().collect::<Vec<_>>(), &meta, &crate::tier::history_schema(&meta)?).await?;
        let newest = match at {
            At::Version(n) => col("_dead_in").gt(lit(*n)),
            At::Time(us) => col("_dead_at").gt(ts(*us)),
        };
        // (a merge marks a version it lets go dead in the next one of its key that it read, which may be past one a fold
        // let go into the history before: so the history can hold more than one version of a key still the newest at `n`
        // by its mark, and the newest of them is the key's)
        let order = || vec![col(VERSION).sort(false, false), col("_ord").sort(false, false)];
        let key: Vec<Expr> = meta.key.iter().map(|k| ident(k)).collect();
        let rest = meta.columns().filter(|(c, _)| !meta.key.iter().any(|k| k == c)).chain([("_ord", "Int64")]);
        // (a BOOLEAN's as a TINYINT, as `query::newest` reads it)
        let truth = |t: &str| t == "Boolean";
        let newest_each: Vec<Expr> = rest.map(|(c, t)| first_value(if truth(t) { cast(ident(c), DataType::Int8) } else { ident(c) }, order()).alias(c)).collect();
        let read = meta.columns().map(|(c, t)| if truth(t) { cast(ident(c), DataType::Boolean).alias(c) } else { ident(c) }).chain([col("_ord")]);
        parts.push(history.filter(made.clone().and(newest))?.aggregate(key, newest_each)?.select(read.collect::<Vec<Expr>>())?);
    }
    for f in files {
        parts.push(f.filter(made.clone())?.select(columns.clone())?);
    }
    let rows = match crate::query::newest_rows(lake, &meta, tail, parts).await? {
        Some(rows) => ctx.read_table(rows.into_view())?,
        None => ctx.read_table(Arc::new(datafusion::datasource::MemTable::try_new(meta.read_schema()?, vec![vec![]])?))?,
    };
    let system = if sys { [ROW_ID, VERSION, CREATED, UPDATED].map(col).to_vec() } else { vec![] };
    Ok(rows.select(table.columns().map(|(c, _)| ident(c)).chain(system).collect::<Vec<Expr>>())?) // (the columns a plain read of it has)
}

/// Whether `meta`, `t`'s entry, is one read as it was: an append table, or a keyed one that keeps its past
/// (`tier::keeps_past`), and not a history view.
fn readable(t: &str, meta: &TableMeta) -> Result<()> {
    if let Some(f) = meta.kept_by() {
        return Err(TableMeta::kept_elsewhere(t, f, "AT comes in a later piece: its past is kept by that format, not Pondra's log"));
    }
    if !meta.key.is_empty() && meta.ttl.is_some() {
        // (its rows past the ttl leave the past when it is next tiered, not when they expired: as of a time between, a
        // row would be there that its ttl had taken out. So it keeps no past either, `tier::keeps_past`)
        return Err(crate::codes::coded("0A000", format!("{t} AT (…): a keyed table with a ttl isn't read as it was yet; one without a ttl is")));
    }
    if !meta.key.is_empty() && !crate::tier::keeps_past(meta) {
        return Err(crate::codes::coded("0A000", format!("{t} AT (…): a keyed table keeps only each key's newest version, so only append tables are read as they were")));
    }
    ensure!(meta.history.is_none(), crate::codes::coded("42809", format!("{t} AT (…): a history view keeps every version already (__start_at, __end_at)")));
    Ok(())
}

/// The table `t` was at `at`: its entry, or, when `at` is before a CREATE OR REPLACE made it, the entry it took the place
/// of (kept aside for its retention, as a drop keeps one: `replace::replace`), as far back as its replaces go (I2).
struct Was {
    meta: Arc<TableMeta>,
    deleted: Option<Option<TableMeta>>, // (a replaced one's changed rows, kept with it; None: the live table's, read by name)
    name: String,                       // (the name its rows in the log are under)
    upto: Option<u64>,                  // (the newest log rows to read: a replaced one's end at the replace)
}

/// The table it replaced is another object, as a dropped one is (11-29 audit H1): only one who may read every table (an
/// admin, a token, the node's own work) reads it. A grant on the name now is the new table's, and would show the old one's
/// columns and rows that a replace left out. (UNDROP's own right is Define's: taking it back is not reading it.)
/// An own table given to its format (I12b) reads the entry its give-out kept aside the same way, for whoever reads the table.
async fn was(lake: &Lake, t: &str, mut meta: Arc<TableMeta>, mut name: String, at: &At, mut upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Was> {
    let mut deleted = None;
    while let (Some((v, ms)), Some(key)) = (meta.made, meta.in_place_of.clone()) {
        if !before(at, v, ms) {
            break;
        }
        // (I12b: an own table's past before its give-out is its own, its readers': only a replaced table is another)
        if !scope.whole() && meta.kept_by().is_none() {
            return Err(crate::codes::coded("42501", format!("permission denied: {t} AT (…) before version {v} ({}) reads the table CREATE OR REPLACE replaced then, another table, which only one who may read every table reads: ask an admin, or read {t} AT a moment after the replace", stamp(ms))));
        }
        let Some(old) = lake.cat.get::<crate::ddl::Dropped>(&key).await? else {
            if let Some(f) = meta.kept_by() {
                return Err(crate::codes::coded("22023", format!("{t} AT (…): ALTER TABLE {t} SET USING {f} gave it to {f} at version {v} ({}), and its past before that is no longer kept (its retention passed)", stamp(ms))));
            }
            bail!(crate::codes::coded("22023", format!("{t} AT (…): CREATE OR REPLACE made {t} anew at version {v} ({}), and the table it replaced is no longer kept (it is kept for its retention, until UNDROP takes it back)", stamp(ms))));
        };
        name = crate::ddl::aside_name(&key).unwrap_or(&name).to_string();
        upto = Some(upto.map_or(v, |u| u.min(v)));
        deleted = Some(old.deleted);
        meta = Arc::new(old.meta);
    }
    Ok(Was { meta, deleted, name, upto })
}

/// A view read at a moment (`v AT (…)`, V4 of the views design, his yes 12-02): its query as it is now, each table,
/// materialized view and view it reads read at the one moment its `AT` comes to, worked out once (a version, or a time
/// to the microsecond, which every table it reads is then read at). Read as a plain read of the view reads its
/// tables: the caller plans `sql` over `inside`, registers each as it registers a view's tables, and takes them out
/// after (`query::view_at`). A subquery or a CTE read at a moment (`(SELECT …) AT (…)`) is read the same way, its
/// query as the statement has it (`past_names::queries`).
pub(crate) struct ViewAt {
    /// The view's name, as a grant names it; a query's alias.
    pub(crate) name: String,
    /// Its query, each table in it read as it was (`"at:…"`, `Spec::within` the view) and each view in it inlined.
    pub(crate) sql: String,
    /// The names of those tables as they were.
    pub(crate) inside: Vec<String>,
    /// A query's, which no grant names: each table in it is guarded as a plain read of it is.
    pub(crate) query: bool,
}

/// How deep views may read views in a view read at a moment (`view`), as in one read over another database
/// (`redirect.rs`).
const DEEPEST: usize = 8;

/// The view of this lake, or the query, that `name` (`at:…`) stands for, read at its moment (`ViewAt`); None for any
/// other name, which `table` reads or says why not. A view that reads a file or a topic, which keep no past, a system
/// or temporary table, or another database's table by this one's version, is refused, naming it (0A000). `inside`: one
/// that a view or a query read at a moment reads at a moment of its own (`Spec::within`), as `table`'s.
pub(crate) async fn view(lake: &Lake, name: &str, scope: &crate::rights::Scope, inside: bool) -> Result<Option<ViewAt>> {
    let spec = Spec::of(name)?;
    if spec.within.is_some() && !inside {
        return Ok(None); // (`table` says there is none)
    }
    let (shown, sql, query) = match &spec.query {
        Some(sql) => {
            if !inside && !scope.whole() {
                known(lake, sql, scope).await?;
            }
            (spec.table.clone(), sql.clone(), true) // (as every pass of the front left it)
        }
        None => {
            let (other, local) = crate::ddl::resolve(lake, &spec.table).await?;
            // (one the caller holds nothing on: `table` says there is none, before anything is said of it)
            if other.is_some() || !(inside || scope.knows(&local)) || lake.cat.meta(&table_key(&local)).await?.is_some() {
                return Ok(None);
            }
            let Some(raw) = lake.cat.get_raw(&crate::ddl::query_key(&local)).await? else { return Ok(None) };
            let stored: crate::ddl::StoredView = serde_json::from_slice(&raw)?;
            (local, crate::routines::expand_stored(lake, &stored.sql, scope).await?, false) // (its macros as they are now, as a plain read's)
        }
    };
    let (at, expr) = match when(lake, &spec, scope).await? {
        At::Version(n) => ("version", n.to_string()),
        At::Time(us) => ("timestamp", format!("to_timestamp_micros({us})")),
    };
    let (sql, mut inside) = read_at(lake, &shown, sql, (at, &expr, &shown), scope, 0).await?;
    inside.sort();
    inside.dedup();
    Ok(Some(ViewAt { name: shown, sql, inside, query }))
}

/// Every table and view that `sql` names, a query its asker wrote to be read at a moment, is one they know is there; else there is
/// no such table, as a plain read of it says, before anything is said of it. A query in it with a moment of its own is
/// theirs too.
fn known<'a>(lake: &'a Lake, sql: &'a str, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let names = crate::redirect::read_names(&crate::expander::parse_query(sql)?);
        for name in names {
            let name = match name.starts_with("at:").then(|| Spec::of(&name)).transpose()? {
                Some(Spec { query: Some(sql), .. }) => {
                    known(lake, &sql, scope).await?;
                    continue;
                }
                Some(own) => own.table,
                None => name,
            };
            if name.starts_with("ext:") || crate::redirect::temporary(&name) {
                continue;
            }
            let known = match crate::ddl::resolve(lake, &name).await {
                Ok((Some(_), local)) => scope.knows_named(&format!("{}.{local}", name.split('.').next().unwrap_or_default())), // (as `table` names it)
                Ok((None, local)) => scope.knows(&local),
                Err(_) => continue, // (a schema that isn't there: `read_at` says so)
            };
            if !known {
                crate::rights::told_unseen(); // (a refusal in the audit log, as a plain read's is)
                bail!("no table {name}");
            }
        }
        Ok(())
    })
}

/// A view's query `sql` read at a moment (`view`; `at` => `expr`, `within` the view read), expanded: each name it reads
/// looked up in the lake, a view's read the same way, then the query rewritten (`past_names::at_moment`). `shown`: the
/// view read, as its reader named it. The query, and the names of the tables in it as they were.
fn read_at<'a>(lake: &'a Lake, shown: &'a str, sql: String, (at, expr, within): (&'a str, &'a str, &'a str), scope: &'a crate::rights::Scope, depth: usize) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(String, Vec<String>)>> + Send + 'a>> {
    use crate::past_names::Inside;
    Box::pin(async move {
        let refused = |why: String| crate::codes::coded("0A000", format!("{shown} AT (…): {why}"));
        if depth > DEEPEST {
            return Err(crate::codes::coded("54000", format!("{shown} AT (…): its views read views more than {DEEPEST} deep")));
        }
        let mut q = crate::expander::parse_query(&sql).with_context(|| format!("{shown} AT (…)"))?;
        let (mut found, mut inside) = (std::collections::HashMap::new(), vec![]);
        for name in crate::redirect::read_names(&q) {
            if name.starts_with("at:") {
                continue; // (a table's own AT wins: `at_moment`)
            }
            if name.starts_with("ext:") {
                let files = crate::ext_names::readable(&format!("\"{name}\""));
                return Err(refused(format!("it reads {files}, and files and topics keep no past: read its tables AT (…) in a query of their own")));
            }
            let none = || refused(format!("it reads {name}, which keeps no past: only tables, materialized views and views do"));
            if crate::redirect::temporary(&name) {
                return Err(none());
            }
            match crate::ddl::resolve(lake, &name).await {
                Ok((Some(_), _)) if at == "version" => {
                    return Err(refused(format!("it reads {name}, another database's table, whose versions are its own: read it AT (TIMESTAMP => …)")));
                }
                Ok((Some(_), _)) => {
                    found.insert(name, Inside::Table); // (at the same time: `table` reads it there)
                }
                Ok((None, local)) if at == "version" && lake.cat.meta(&table_key(&local)).await?.is_some_and(|m| m.kept_by().is_some()) => {
                    // (I9f: an own table's versions are its format's snapshots, not this database's commits)
                    return Err(refused(format!("it reads {name}, whose versions are its format's snapshots, not this database's commits: read it AT (TIMESTAMP => …)")));
                }
                Ok((None, local)) if lake.cat.meta(&table_key(&local)).await?.is_some() => {
                    found.insert(name, Inside::Table);
                }
                Ok((None, local)) => match lake.cat.get_raw(&crate::ddl::query_key(&local)).await? {
                    Some(raw) => {
                        let v: crate::ddl::StoredView = serde_json::from_slice(&raw)?;
                        let sql = crate::routines::expand_stored(lake, &v.sql, scope).await?;
                        let (inner, theirs) = read_at(lake, &name, sql, (at, expr, within), scope, depth + 1).await?;
                        inside.extend(theirs);
                        found.insert(name, Inside::View(inner));
                    }
                    None => return Err(none()),
                },
                Err(_) => return Err(none()),
            }
        }
        inside.extend(crate::past_names::at_moment(&mut q, at, expr, within, &found)?);
        Ok((crate::text::print(&q), inside))
    })
}

/// Whether `at` is strictly before version `v`, made at `ms`.
fn before(at: &At, v: u64, ms: u64) -> bool {
    match at {
        At::Version(n) => *n < v as i64,
        At::Time(us) => *us < ms as i64 * 1000,
    }
}

/// A time in ms, as an error names it.
pub(crate) fn stamp(ms: u64) -> String { chrono::DateTime::from_timestamp_millis(ms as i64).map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap_or_default() }

/// A moment before `t` was made (version `v`, at `ms`): a value out of its range (22023). A Pondra table's (`table`) and an own one's
/// (`own_then`) in the same words.
fn unmade(t: &str, v: u64, ms: u64) -> anyhow::Error {
    crate::codes::coded("22023", format!("{t} AT (…): {t} was made at version {v} ({}); it has no past before that", stamp(ms)))
}

/// The version (and time, in ms) before which `meta`'s past is no longer whole: a purge has let
/// old versions go (`TableMeta::past_from`). A table changed before this was kept (legacy) is whole
/// from its oldest purge kept on.
pub(crate) fn kept_since(meta: &TableMeta) -> Option<(u64, u64)> {
    match meta.past_from {
        Some(b) => Some(b).filter(|b| *b != (0, 0)),
        None => meta.purges.first().copied().filter(|_| meta.changed),
    }
}

/// When `AT (at => expr)` comes to, worked out now, for `what` (its words, for its errors): `ATTACH … AT`'s moment
/// (`attach_at.rs`).
pub(crate) async fn moment(lake: &Lake, what: &str, at: &str, expr: &str, scope: &crate::rights::Scope) -> Result<crate::attach_at::When> {
    use crate::attach_at::When;
    let spec = Spec { table: what.into(), at: at.into(), expr: expr.into(), within: None, query: None, moment: false };
    Ok(match when(lake, &spec, scope).await? {
        At::Version(n) => When::Version(n),
        At::Time(us) => When::Time(us),
    })
}

/// Was the table `meta` is the entry of there at `when`? Not when it was made after it; one CREATE OR REPLACE made after
/// it is, as the table it replaced (`was`), which `table` reads.
pub(crate) fn there(meta: &TableMeta, when: crate::attach_at::When) -> bool {
    let at = match when {
        crate::attach_at::When::Version(n) => At::Version(n),
        crate::attach_at::When::Time(us) => At::Time(us),
    };
    meta.in_place_of.is_some() || meta.made.is_none_or(|(v, ms)| !before(&at, v, ms))
}

/// When the query asked for: a version, or a time (TIMESTAMP, or OFFSET seconds from now).
async fn when(lake: &Lake, spec: &Spec, scope: &crate::rights::Scope) -> Result<At> {
    use datafusion::arrow::array::AsArray;
    let (sql, ty) = match spec.at.as_str() {
        "version" => (format!("SELECT CAST(({}) AS BIGINT)", spec.expr), DataType::Int64),
        "offset" => (format!("SELECT CAST(({}) AS DOUBLE)", spec.expr), DataType::Float64),
        _ => (format!("SELECT CAST(({}) AS TIMESTAMP)", spec.expr), DataType::Timestamp(TimeUnit::Microsecond, None)),
    };
    let what = || format!("{} AT ({} => {})", spec.table, spec.at.to_uppercase(), spec.expr);
    // (as the rest of its query is read: other databases' functions, `DATEADD(hour, -1, GETDATE())`, `friendly.rs`. Its
    // routines were written in where it was written, `expander.rs`)
    let sql = crate::front::expand(&crate::host::Asking::of(lake, scope), &sql, &std::collections::HashMap::new()).await.with_context(what)?;
    // (worked out in a session with no table: a moment that read one would move with it, unseen by what keeps an answer or a view)
    let planned = lake.session().sql(&sql).await.map_err(anyhow::Error::from);
    let planned = planned.map_err(|e| match crate::codes::of(&e) {
        "42P01" => crate::codes::coded("0A000", format!("{}: its value reads a table, which AT doesn't: make it a variable first, SET VARIABLE v = (SELECT …), then AT ({} => $v)", what(), spec.at.to_uppercase())),
        _ => e.context(what()),
    });
    let b = planned?.collect().await.with_context(what)?;
    let v = b.first().filter(|b| b.num_rows() == 1).map(|b| datafusion::arrow::compute::cast(b.column(0), &ty)).transpose()?.filter(|c| c.is_valid(0));
    let v = v.ok_or_else(|| crate::codes::coded("22023", format!("{}: one value, not null", what())))?;
    Ok(match spec.at.as_str() {
        "version" => At::Version(v.as_primitive::<Int64Type>().value(0)),
        "offset" => At::Time(crate::log::now_ms() as i64 * 1000 + (v.as_primitive::<datafusion::arrow::datatypes::Float64Type>().value(0) * 1e6) as i64),
        _ => At::Time(v.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().value(0)),
    })
}

/// Whether the moment `spec` asks for is still to come, so that commits to its table change what it gives: a version not
/// committed yet, or a time that a commit may still come before (a minute, as the nodes' clocks differ). One that can't be
/// worked out counts as such: its query says why.
pub(crate) async fn ahead(lake: &Lake, spec: &Spec, scope: &crate::rights::Scope) -> bool {
    match when(lake, spec, scope).await {
        Ok(At::Version(v)) => v > lake.visible() as i64,
        Ok(At::Time(us)) => us > crate::log::now_ms() as i64 * 1000 - 60_000_000,
        Err(_) => true,
    }
}

/// `RESTORE TABLE t TO VERSION AS OF n` (or `TIMESTAMP AS OF …`, Delta's words): t's rows as they
/// were then, by one MERGE from `t AT (…)`. A row changed since gets its old values back (its
/// `_row_id` kept), a row made since goes, a row deleted since comes back as a new row. A keyed
/// table's rows are matched by their key. It is a change like any, so it can be undone the same
/// way. None: not a RESTORE.
pub async fn restore(lake: &Lake, sql: &str) -> Result<Option<String>> {
    if crate::text::head(sql) != "restore" {
        return Ok(None);
    }
    let Some(c) = crate::past_names::RESTORE.captures(sql) else { return Ok(None) };
    let name = crate::text::object_of(&c[1]);
    let t = crate::ddl::local(lake, &name).ok_or_else(|| crate::codes::coded("0A000", format!("RESTORE {name}: a table of this lake (run it on a node of {name}'s)")))?;
    let meta: TableMeta = lake.cat.get(&table_key(&t)).await?.ok_or_else(|| anyhow!("no table {name}"))?;
    if let Some(f) = meta.kept_by() {
        crate::table_formats::may(&name, f, crate::table_formats::Ability::Restore)?; // (I9f: a write of its past, which its format's entry doesn't take yet: by name, not as the MERGE below)
    }
    let cols: Vec<String> = meta.live().filter(|(_, n, _)| meta.key.is_empty() || *n != "_deleted").map(|(_, n, _)| format!("\"{}\"", n.replace('"', "\"\""))).collect();
    let all = |p: &str| cols.iter().map(|c| format!("{p}{c}")).collect::<Vec<_>>();
    let target = &c[1];
    // (a row by its `_row_id`; a keyed table's by its key, whose versions are its rows (I2), and whose key stays)
    let key: Vec<String> = meta.key.iter().map(|k| format!("\"{}\"", k.replace('"', "\"\""))).collect();
    let (row, on) = match key.is_empty() {
        true => ("_row_id AS __row, ".to_string(), "__now._row_id = __was.__row".to_string()),
        false => (String::new(), key.iter().map(|k| format!("__now.{k} = __was.{k}")).collect::<Vec<_>>().join(" AND ")),
    };
    let rest: Vec<&String> = cols.iter().filter(|c| !key.contains(c)).collect();
    let matched = match rest.is_empty() {
        true => String::new(), // (only its key: a row there then and now is the same)
        false => format!(
            "WHEN MATCHED AND ({}) THEN UPDATE SET {} ",
            rest.iter().map(|c| format!("(__now.{c} IS DISTINCT FROM __was.{c})")).collect::<Vec<_>>().join(" OR "),
            rest.iter().map(|c| format!("{c} = __was.{c}")).collect::<Vec<_>>().join(", ")
        ),
    };
    Ok(Some(format!(
        "MERGE INTO {target} AS __now USING (SELECT {row}{} FROM {target} AT ({} => {})) AS __was ON {on} \
         {matched}WHEN NOT MATCHED THEN INSERT ({}) VALUES ({}) WHEN NOT MATCHED BY SOURCE THEN DELETE",
        cols.join(", "), &c[2], &c[3], cols.join(", "), all("__was.").join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// J8 piece 2, F1: a table is read as of commit `n` (`as_of`: a REPEATABLE READ snapshot's read, a join's steps') unless
    /// it was made after `n`, its past is kept only from after `n`, or it is keyed and keeps none (a ttl, a merge, none kept
    /// yet).
    #[test]
    fn as_of_refuses_a_keyed_table_without_its_past() {
        let mut append = TableMeta::default();
        append.made = Some((3, 0));
        append.past_from = Some((0, 0));
        assert!(as_of(&append, 5) && as_of(&append, 3), "an append table made at 3, its past whole");
        assert!(!as_of(&append, 2), "made after 2");
        let let_go = { let mut entry = append.clone(); entry.past_from = Some((8, 0)); entry };
        assert!(!as_of(&let_go, 5) && as_of(&let_go, 8), "its past kept from 8 on");
        let keyed = { let mut entry = append.clone(); entry.key = vec!["id".into()]; entry };
        assert!(as_of(&keyed, 5), "keyed, keeping its past");
        assert!(!as_of(&{ let mut entry = keyed.clone(); entry.past_from = None; entry }, 5), "keyed, no past kept yet");
        assert!(!as_of(&{ let mut entry = keyed.clone(); entry.ttl = Some(("ts".into(), 60)); entry }, 5), "keyed with a ttl");
        assert!(!as_of(&{ let mut entry = keyed.clone(); entry.merge.insert("v".into(), "sum".into()); entry }, 5), "a merge table");
    }
}
