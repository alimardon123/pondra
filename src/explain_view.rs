//! `EXPLAIN [ANALYZE] CREATE MATERIALIZED VIEW …` (M11, approved 12-02): how the view would be kept, and why, making
//! nothing. Its CREATE runs as it would (`views::create`), with every check it makes, while the catalog keeps what it
//! would write aside (`store::Draft`); the answer says what that was: the way the view would be kept (from each change, by
//! key, or run whole) and why, the table it would keep, the change to its source it would refuse, and its checks.
//! ANALYZE also runs its query once over the rows there are now and keeps nothing: the rows the view would hold, the
//! rows each check drops or stops on, the time and the bytes read. (Postgres's EXPLAIN ANALYZE CREATE TABLE … AS makes
//! the table; DDL here can't be taken back, so ours never does.)
use crate::codes::{coded, Coded};
use crate::ddl::Ddl;
use crate::rights::Scope;
use crate::store::{table_key, Draft, Lake, TableMeta};
use crate::views::{view_key, Expect, OnViolation, View};
use crate::write::Stmt;
use anyhow::Result;

const SHAPE: &str = "EXPLAIN [ANALYZE] CREATE MATERIALIZED VIEW v AS SELECT …";

/// When `sql` is an `EXPLAIN [ANALYZE] CREATE MATERIALIZED VIEW`, the query that answers it: one row for each thing said,
/// as `plan_type` and `plan` (EXPLAIN's two columns).
pub async fn answer(lake: &Lake, sql: &str, scope: &Scope) -> Result<Option<String>> {
    static ASKED: crate::text::Look = crate::text::Look::new(&["explain"], || regex::Regex::new(r"(?is)^EXPLAIN\s+(ANALYZE\s+)?(CREATE\s+(?:OR\s+REPLACE\s+)?MATERIALIZED\s+VIEW\b.*?)[\s;]*$").expect("a regex"));
    let Some(c) = ASKED.captures(crate::text::first_word(sql)) else { return Ok(None) };
    let rows = Box::pin(explained(lake, &c[2], c.get(1).is_some(), scope)).await?;
    Ok(Some(said(&rows)))
}

/// The query that says `rows` (`plan_type`, `plan`: EXPLAIN's two columns, in their order), as a VALUES SELECT.
pub(crate) fn said(rows: &[(String, String)]) -> String {
    let values: Vec<String> = rows.iter().enumerate().map(|(i, (k, v))| format!("({i}, {}, {})", crate::text::literal(k), crate::text::literal(v))).collect();
    format!("SELECT plan_type, plan FROM (VALUES {}) AS said(n, plan_type, plan) ORDER BY n", values.join(", "))
}

/// Whether CREATE MATERIALIZED VIEW `name` of `sql`, with `options`, would be made: every check it makes, with nothing
/// made (`tried`), and what its outputs say inline (`said`) on the entry it would have (`about::said_fits`). A replace asks
/// it before the view it replaces goes, so a query that can't be kept (a typo too) leaves that view as it was. A topic's
/// view is tried as its feed is made (`ddl::feed_made`).
pub(crate) async fn plans(lake: &Lake, name: &str, sql: &str, options: &std::collections::BTreeMap<String, String>, said: &[crate::about::Change], scope: &Scope) -> Result<()> {
    let mut options = options.clone();
    let (facts, _) = crate::about::said_apart(&mut options)?;
    let scratch = scratch_for(lake, name).await?;
    let puts = match crate::views::topic(sql) {
        // (a topic's feed, made aside as CREATE makes it: its option, its columns planned over the topic's; 12-09 audit H1)
        Some(topic) => aside(lake, name, &scratch, Box::pin(crate::ddl::feed_made(lake, &scratch, sql, &topic, &options))).await?,
        None => {
            crate::views::followable(sql)?;
            crate::facts::measures_checked(lake, sql).await?;
            aside(lake, name, &scratch, Box::pin(crate::views::create(lake, &scratch, sql, crate::views::options(&options)?, scope))).await?
        }
    };
    // (what its outputs say inline, on the entry it would have: refused now, not once the view it replaces is gone, 12-08 audit H3)
    let key = table_key(&scratch);
    let Some((_, entry)) = puts.iter().rev().find(|(k, _)| *k == key) else {
        // (every view CREATE makes keeps one, a topic's too: 12-09 audit H1)
        anyhow::ensure!(facts.is_empty() && said.is_empty(), "{name} keeps no table under its own name: its key facts and what its outputs say have nowhere to go");
        return Ok(());
    };
    let entry: TableMeta = serde_json::from_slice(entry)?;
    let expect: Vec<String> = [view_key(&scratch), view_key(&crate::once::open(&scratch))].iter()
        .find_map(|k| puts.iter().rev().find(|(p, _)| p == k)).and_then(|(_, v)| serde_json::from_slice::<View>(v).ok())
        .map(|v| v.expect.into_iter().map(|e| e.name).collect()).unwrap_or_default(); // (as `facts::expectation_names` reads them)
    crate::facts::fits(name, entry.clone(), facts, &expect)?;
    crate::about::said_fits(lake, name, entry, said).await
}

/// Makes view `name` of `sql` with `o` as CREATE would (`views::create`), every check it makes, while the catalog keeps
/// what it would write aside (`Draft`): those writes, and the name it was made under, one no one has when `name` is taken.
/// A refusal names `name`.
async fn tried(lake: &Lake, name: &str, sql: &str, o: crate::views::Options, scope: &Scope) -> Result<(String, Vec<(String, Vec<u8>)>)> {
    let scratch = scratch_for(lake, name).await?;
    let puts = aside(lake, name, &scratch, Box::pin(crate::views::create(lake, &scratch, sql, o, scope))).await?;
    Ok((scratch, puts))
}

/// The name a trial of view `name` is made under: `name`, or one no one has when it is taken.
async fn scratch_for(lake: &Lake, name: &str) -> Result<String> {
    let taken = lake.cat.get::<serde_json::Value>(&table_key(name)).await?.is_some() || lake.cat.get::<serde_json::Value>(&view_key(name)).await?.is_some()
        || lake.cat.get::<serde_json::Value>(&view_key(&crate::once::open(name))).await?.is_some();
    Ok(match taken {
        true => match name.rsplit_once('.') {
            Some((schema, _)) => format!("{schema}.explained_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
            None => format!("explained_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
        },
        false => name.to_string(),
    })
}

/// What `made` (a CREATE under `scratch`) would write, kept aside (`Draft`). A refusal names `name`.
async fn aside(lake: &Lake, name: &str, scratch: &str, made: impl std::future::Future<Output = Result<()>>) -> Result<Vec<(String, Vec<u8>)>> {
    let draft = Draft::new(&lake.cat, Default::default(), lake.cat.draft());
    if let Err(e) = draft.writing(made).await {
        let words = format!("{e:#}").replace(scratch, name);
        return Err(match e.chain().find_map(|c| c.downcast_ref::<Coded>()) {
            Some(c) => coded(c.0, words),
            None => anyhow::anyhow!(words),
        });
    }
    Ok(draft.made().into_iter().filter_map(|(k, v)| Some((k, v?.to_vec()))).collect())
}

/// What `EXPLAIN [ANALYZE] <stmt>` says of the view `stmt` makes.
async fn explained(lake: &Lake, stmt: &str, analyze: bool, scope: &Scope) -> Result<Vec<(String, String)>> {
    // (read as the CREATE's own is: its query's macros, `AT` and FROM first)
    let stmt = crate::front::expand(&crate::host::Asking::of(lake, scope), stmt, &std::collections::HashMap::new()).await?;
    let made = match crate::write::parse(&stmt) {
        Some(Stmt::Ddl(d)) if d.len() == 1 => d.into_iter().next().expect("one"),
        Some(Stmt::Refused(code, said)) => return Err(coded(code, said)),
        Some(Stmt::Invalid(said)) => return Err(coded("42601", said)),
        _ => return Err(coded("42601", SHAPE)),
    };
    let made = match made {
        Ddl::Replacing { then, .. } | Ddl::Unless { then, .. } => *then,
        d => d,
    };
    let Ddl::CreateMaterialized { name, sql, mut options, .. } = made else { return Err(coded("42601", SHAPE)) };
    let name = crate::ddl::new_name(lake, &name).await?;
    crate::about::said_apart(&mut options)?; // (its facts and its outputs' meaning say nothing of how it is kept)
    if crate::views::topic(&sql).is_some() {
        return Ok(vec![("kept".into(), TOPIC.into())]);
    }
    crate::views::followable(&sql)?;
    let mut o = crate::views::options(&options)?;
    let checks = o.expect.clone();
    if analyze {
        // (a FAIL check is counted here, not refused: how it is kept doesn't hang on it)
        o.expect.iter_mut().filter(|e| e.on == OnViolation::Fail).for_each(|e| e.on = OnViolation::Drop);
    }
    let (scratch, puts) = tried(lake, &name, &sql, o, scope).await?;
    let taken = scratch != name;
    let said = |t: &str| t.replace(&scratch, &name);
    let entry = |key: &str| puts.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v.clone());
    let (view_name, view) = [scratch.clone(), crate::once::open(&scratch)].into_iter()
        .find_map(|n| entry(&view_key(&n)).and_then(|v| serde_json::from_slice::<View>(&v).ok()).map(|v| (n, v)))
        .ok_or_else(|| anyhow::anyhow!("{SHAPE}: no view was made"))?;
    let meta: TableMeta = match entry(&table_key(&view_name)) {
        Some(m) => serde_json::from_slice(&m)?,
        None => anyhow::bail!("{SHAPE}: the view {name} made no table"),
    };
    let mut rows = kept_as(&view, &meta);
    let source = lake.cat.meta(&table_key(&view.source)).await?;
    let append = source.as_ref().is_none_or(|s| s.key.is_empty());
    match crate::views::unfollowable(lake, &view, &meta, append).await? {
        Some(why) => rows.push(("refuses".into(), format!("an UPDATE or DELETE of {}: the view {why}", view.source))),
        // (a keyed table's change says which rows it replaces as an append table's does; one kept as partial rows takes none)
        None if source.as_ref().is_none_or(|s| s.merge.is_empty()) && view.inline() && !meta.merge.is_empty() && !crate::views::subtracts(&meta) => {
            rows.push(("changes".into(), format!("an UPDATE or DELETE of {}: {}", view.source, taken_by(&view, &meta, true)?)))
        }
        None => {}
    }
    if !view.looks_up.is_empty() {
        let shape = crate::rerun::shape(lake, &crate::sys::planned(&view.sql)?, &view.source, None, scope).await?.filter(|_| !meta.merge.is_empty());
        let mut told: Vec<(&str, Vec<&str>)> = vec![]; // (the tables a write reaches the view from in one way, by that way)
        for t in &view.looks_up {
            let how = taken_by(&view, &meta, shape.as_ref().is_some_and(|p| crate::rules_of_change::appends_alone(p, t)))?;
            match told.iter_mut().find(|(h, _)| *h == how) {
                Some((_, tables)) => tables.push(t),
                None => told.push((how, vec![t])),
            }
        }
        rows.extend(told.into_iter().map(|(how, tables)| ("changes".into(), format!("a write to {}: {how}", tables.join(", ")))));
    }
    if taken {
        rows.push(("note".into(), format!("{name} exists: CREATE makes nothing when it is this view, else is refused; CREATE OR REPLACE makes it again")));
    }
    let counted = match analyze && view.sessions.is_none() && view.matches.is_none() {
        true => Some(ran(lake, &sql, &checks, scope).await?),
        false => None,
    };
    for (i, e) in checks.iter().enumerate() {
        let mut said = format!("{} {}", e.name, crate::objects::expect_sql(e));
        if let Some((_, broken, _, _)) = &counted {
            let n = broken[i];
            said.push_str(&match e.on {
                OnViolation::Drop => format!(": drops {n} of the rows there are now"),
                OnViolation::Fail if n > 0 => format!(": {n} of the rows there are now break it, so CREATE would be refused"),
                OnViolation::Fail => ": no row there is now breaks it".into(),
                OnViolation::Keep => format!(": {n} of the rows there are now break it, kept and counted"),
            });
        }
        rows.push(("check".into(), said));
    }
    if let Some((held, _, ms, bytes)) = counted {
        rows.push(("rows".into(), format!("{held} from the rows there are now")));
        rows.push(("time".into(), format!("{ms} ms to run its query once")));
        if let Some(b) = bytes {
            rows.push(("bytes".into(), format!("{b} read from its tables' files")));
        }
    } else if analyze {
        rows.push(("rows".into(), "cut as each session or match closes: not counted ahead".into()));
    }
    Ok(rows.into_iter().map(|(k, v)| (k, said(&v))).collect())
}

/// How the view `v` (`meta`: its table) takes a write to a table it reads, in EXPLAIN's words; `by_itself`: that table's rows say
/// which of the query's rows come and go (`views::derive`, `rules_of_change::appends_alone`).
fn taken_by(v: &View, meta: &TableMeta, by_itself: bool) -> Result<&'static str> {
    Ok(match () {
        _ if v.once.is_some() => "the open groups it touches are worked out again in its own commit, and those kept already stay",
        _ if meta.merge.is_empty() => "the rows it touches are worked out again in its own commit",
        _ if !by_itself || crate::by_difference::takes(v, meta)?.is_none() => "the groups it touches are worked out again in its own commit",
        _ if crate::views::subtracts(meta) => "by its difference in its own commit",
        _ => "by its difference in its own commit; groups that lose their only, least or greatest value are worked out again",
    })
}

/// How view `v` is kept, and why: the words of EXPLAIN's "kept" row and of CREATE's notice (`notice`), said here only (M17).
pub(crate) fn way_of(v: &View) -> String {
    let secs = |s: u64| crate::objects::span(s);
    match () {
        _ if v.rerun.is_some() => {
            let r = v.rerun.as_ref().expect("a rerun");
            match &r.full {
                Some(_) => format!("run whole: {}", r.reason),
                None => format!("by key: {}", r.reason),
            }
        }
        _ if v.sessions.is_some() => {
            let s = v.sessions.as_ref().expect("sessions");
            format!("each session once it is over: rows of a key with no gap of {} in {}, rows up to {} late", secs(s.gap_secs), s.time, secs(s.lateness_secs))
        }
        _ if v.join.is_some() => {
            let j = v.join.as_ref().expect("a join");
            let within = j.within_secs.map_or(String::new(), |w| format!(", within {} of each other", secs(w)));
            format!("a stream join: rows of {} paired as they arrive on either side{within}", j.tables.join(" and "))
        }
        _ if v.matches.is_some() => "each match once, when it is decided (EMIT FINAL)".into(),
        _ if v.once.is_some() => {
            let o = v.once.as_ref().expect("once");
            format!("each {} group once it is over (EMIT FINAL): once the newest {} is past it, rows up to {} late counted", o.column, o.time, secs(o.lateness_secs))
        }
        _ if v.emit.is_some() => {
            let e = v.emit.as_ref().expect("windows");
            let slide = e.slide_secs.map_or(String::new(), |s| format!(", starting each {}", secs(s)));
            format!("windows of {} as {}{slide}, from each change", secs(e.size_secs), e.window)
        }
        _ => "from each change: a write's rows are worked into it in the write's own commit".into(),
    }
}

/// How a view over a topic is kept (it keeps no `View`): EXPLAIN's "kept" row for one, and CREATE's notice (M17).
pub(crate) const TOPIC: &str = "a topic's records, each once, as they arrive";

/// CREATE MATERIALIZED VIEW's notice (`ddl::apply`): how view `name` is kept and why, as EXPLAIN says it, from its entry
/// `v` (None: a view over a topic, `TOPIC`), and, for a view whose plan has steps (`View::how`), where to see how each is
/// kept.
pub(crate) fn notice(name: &str, v: Option<&View>) -> String {
    let Some(v) = v else { return format!("how {name} is kept: {TOPIC}") };
    let steps = if v.how.is_empty() { "" } else { "; EXPLAIN CREATE MATERIALIZED VIEW shows how each step is kept" };
    format!("how {name} is kept: {}{steps}", way_of(v))
}

/// How view `v` (its table `meta`) is kept, in words: the way and why (`way_of`), its key, its history, and each node of
/// its plan with its rule (`View::how`).
fn kept_as(v: &View, meta: &TableMeta) -> Vec<(String, String)> {
    let mut rows = vec![];
    let mut say = |k: &str, t: String| rows.push((k.to_string(), t));
    let secs = |s: u64| crate::objects::span(s);
    if let Some(r) = &v.rerun {
        if let Some(n) = &r.newest {
            let by = n.sequence_by.as_ref().map_or_else(|| "the commit that changed it".to_string(), |s| s.clone());
            let gone = n.delete_when.as_ref().map_or(String::new(), |d| format!("; a key whose newest row {d} holds for is gone"));
            let key = n.key.join(", ");
            say("history", match &r.versions {
                Some(vs) => format!("{}{gone}", vs.said(&key)), // (M10b)
                None => format!("the newest row of each {key}, by {by}{gone} (scd = 1)"),
            });
        }
    }
    say("kept", way_of(v));
    if let Some(r) = &v.rerun {
        // (when it runs: at its ticks or after its tasks, as its CREATE says (M17), else after a commit to what it reads,
        // at most once a lag: the guide's "When it moves")
        let runs = |reads: &[String], timed: bool| match (r.moves.words(None), r.moves.cron.is_some()) {
            (None, _) | (Some(_), true) if reads.is_empty() && !timed => "once, as it is made: what it reads is as it was at a moment gone by".into(),
            (Some(w), true) => format!("at each tick of {w}, if {} changed since its last run{}", reads.join(", "), if timed { " (or as time passes: now(), a TTL, another lake's table)" } else { "" }),
            (Some(w), false) => format!("once each task it follows has ended well in a run of their graph ({w}), never on a commit alone"),
            (None, _) => format!("after a commit to {}{}", reads.join(", "), if timed { ", and as time passes (now(), a TTL, another lake's table)" } else { "" }),
        };
        match &r.full {
            Some(f) => say("runs", runs(&f.reads, f.timed)),
            None => {
                if !r.keys.is_empty() {
                    say("key", format!("{}: the ones a change touches are worked out again", r.keys.join(", ")));
                }
                if !r.joins.is_empty() {
                    say("runs", runs(&r.joins, false));
                }
            }
        }
        if let Some(lag) = r.lag_secs {
            say("lag", format!("at most one run each {}", secs(lag)));
        }
    }
    if v.rerun.is_none() && !meta.merge.is_empty() {
        let kept: Vec<String> = meta.merge.iter().map(|(c, f)| format!("{c} ({f})")).collect();
        say("key", format!("{}: one row each, {} combined as they are read", meta.key.join(", "), kept.join(", ")));
    }
    if meta.finish.is_some() {
        say("finished", "as it is read, from the parts it keeps (avg, HAVING, …)".into());
    }
    if let Some(h) = &meta.history {
        let gone = if h.deletes { ", a version delete_when holds for ending its key" } else { "" };
        say("history", format!("every version of each {}, in the order of {}{gone}", h.key.join(", "), h.sequence_by));
    }
    if v.ids {
        say("follows", "row by row: each row follows its source row's changes".into());
    }
    for n in &v.how {
        say("node", n.clone()); // (G1f: each node of its plan, top down, with its rule and its cost per changed row)
    }
    rows
}

/// ANALYZE: view query `sql` run once over the rows there are now, keeping nothing: the rows it would hold (those its
/// DROP ROW checks let in), each check's rows that break it, its time in ms, and the bytes its scans read (None: files
/// that don't count them).
async fn ran(lake: &Lake, sql: &str, checks: &[Expect], scope: &Scope) -> Result<(i64, Vec<i64>, u128, Option<i64>)> {
    use datafusion::arrow::array::{Array, Int64Array};
    let sql = crate::views::written_in(lake, sql, scope).await?; // (its CTEs and the plain views it reads, as the view runs them)
    let drops: Vec<String> = checks.iter().filter(|e| e.on == OnViolation::Drop).map(|e| format!("({}) IS NOT FALSE", e.check)).collect();
    let held = match drops.is_empty() {
        true => "count(*)".to_string(),
        false => format!("count(*) FILTER (WHERE {})", drops.join(" AND ")),
    };
    let broken: String = checks.iter().map(|e| format!(", count(*) FILTER (WHERE ({}) IS FALSE)", e.check)).collect();
    let q = format!("SELECT {held}{broken} FROM ({sql}) AS __view");
    let planned = crate::sys::planned(&q)?;
    let ctx = crate::query::session_for(lake, &planned, "", None, scope).await?;
    let started = crate::clock::Instant::now();
    let plan = crate::engine::sql(&ctx, &planned).await?.create_physical_plan().await?;
    let batches = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?;
    let ms = started.elapsed().as_millis();
    let at = |c: usize| batches.first().and_then(|b| b.column(c).as_any().downcast_ref::<Int64Array>().map(|a| a.value(0))).unwrap_or(0);
    Ok((at(0), (1..=checks.len()).map(at).collect(), ms, crate::history::cost(&plan).1))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each way a view is kept is said, with its key, checks and what it would refuse, and nothing is made; a name taken
    /// is said as its own; a check CREATE would refuse on is refused here too, and counted by ANALYZE.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_explained_is_said_and_never_made() -> Result<()> {
        let lake = Lake::open(&format!("memory://explain-view-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = Scope::everything();
        crate::write::create_table(&lake, "orders", r#"{"columns": [["id", "Int64"], ["region", "Utf8"], ["amount", "Int64"]]}"#).await?;
        let said = |sql: &str, analyze: bool| { let (lake, scope, sql) = (lake.clone(), scope.clone(), sql.to_string()); async move { crate::context::scope(Box::pin(explained(&lake, &sql, analyze, &scope))).await } };
        let get = |rows: &[(String, String)], k: &str| rows.iter().filter(|(r, _)| r == k).map(|(_, v)| v.clone()).collect::<Vec<_>>();
        let sums = said("CREATE MATERIALIZED VIEW by_region AS SELECT region, sum(coalesce(amount, 0)) AS total, count(*) AS n FROM orders GROUP BY region", false).await?;
        assert!(get(&sums, "kept")[0].starts_with("from each change") && get(&sums, "key")[0].starts_with("region: one row each") && get(&sums, "refuses").is_empty() && get(&sums, "changes").is_empty(), "{sums:?}");
        // (G1f: each node of its plan, top down, with its rule and what a changed row costs it)
        assert_eq!(get(&sums, "node"), ["projection: row by row; per changed row, that row alone", "aggregate: adds up; per changed row, one merge into its group's row", "scan of its source: row by row; per changed row, that row alone"], "{sums:?}");
        // (a sum of what may be NULL doesn't subtract a change: a group whose values all go has the sum NULL, not 0, so its
        // groups are worked out again when none is left, `TableMeta::null_sums`)
        let nullable = said("CREATE MATERIALIZED VIEW by_region AS SELECT region, sum(amount) AS total, count(*) AS n FROM orders GROUP BY region", false).await?;
        assert!(get(&nullable, "changes")[0].contains("by its difference in its own commit"), "{nullable:?}");
        // (nor does a sum of DOUBLEs of what may be NULL, which rounds: every change works its groups out again)
        let rounded = said("CREATE MATERIALIZED VIEW by_region AS SELECT region, sum(amount * 0.5::DOUBLE) AS total, count(*) AS n FROM orders GROUP BY region", false).await?;
        assert!(get(&rounded, "changes")[0].ends_with("the groups it touches are worked out again in its own commit"), "{rounded:?}");
        // (but a sum of a column its table declares NOT NULL does: such a group with rows never sums to NULL)
        crate::write::create_table(&lake, "paid", r#"{"columns": [["id", "Int64"], ["region", "Utf8"], ["amount", "Int64"]], "not_null": ["amount"]}"#).await?;
        let not_null = said("CREATE MATERIALIZED VIEW by_region AS SELECT region, sum(amount) AS total, count(*) AS n FROM paid GROUP BY region", false).await?;
        assert!(get(&not_null, "kept")[0].starts_with("from each change") && get(&not_null, "changes").is_empty(), "{not_null:?}");
        let most = said("CREATE MATERIALIZED VIEW top AS SELECT region, max(amount) AS most FROM orders GROUP BY region", false).await?;
        assert!(get(&most, "refuses").is_empty() && get(&most, "changes")[0].contains("by its difference in its own commit"), "{most:?}");
        let median = said("CREATE MATERIALIZED VIEW mid AS SELECT region, median(amount) AS m FROM orders GROUP BY region", false).await?;
        assert!(get(&median, "kept")[0].starts_with("by key: ") && get(&median, "key")[0].starts_with("region"), "{median:?}");
        assert!(get(&median, "node").contains(&"aggregate: by key, median() needs every row of a group; per changed row, its key's rows read again".to_string()), "{median:?}");
        lake.advance(5); // (version 3 has gone by: a CREATE TABLE commits no rows, so it makes no version)
        // (a table's changes, or its past, by itself or beside a table's rows: no write's rows say what that gives next. A
        // moment that stands still beside them does nothing to that)
        for (query, read) in [
            ("SELECT id, amount FROM changes(orders)", "changes(orders)"),
            ("SELECT p.id, c.amount FROM paid p JOIN changes(orders) AS c ON c.id = p.id", "changes(orders)"),
            ("SELECT p.region, sum(c.amount) AS total FROM paid p JOIN changes(orders) AS c ON c.id = p.id GROUP BY p.region", "changes(orders)"),
            ("SELECT id, amount FROM orders AT (VERSION => 3)", "orders AT (VERSION => 3)"),
            ("SELECT p.id, c.amount FROM paid p JOIN orders AT (OFFSET => 0) AS c ON c.id = p.id", "orders AT (OFFSET => 0)"),
            // (a query read at a moment, whose alias is no table: the tables are its own)
            ("SELECT id FROM (SELECT id FROM orders) AT (VERSION => 3) AS paid", "(SELECT id FROM orders) AT (VERSION => 3)"),
            // (a moment still to come, and one of the clock in another database's words, move)
            ("SELECT id, amount FROM orders AT (VERSION => 1000000)", "orders AT (VERSION => 1000000)"),
            ("SELECT p.id, c.amount FROM paid p JOIN orders AT (TIMESTAMP => '2999-01-01') AS c ON c.id = p.id", "orders AT (TIMESTAMP => '2999-01-01')"),
            ("SELECT p.id, c.amount FROM paid p JOIN orders AT (TIMESTAMP => GETDATE()) AS c ON c.id = p.id", "orders AT (TIMESTAMP => GETDATE())"),
        ] {
            let feed = said(&format!("CREATE MATERIALIZED VIEW feed AS {query}"), false).await?;
            let runs = &get(&feed, "runs")[0]; // (a commit to any table it reads; none where all it reads stands still, 12-22 audit L10)
            let once = query.contains("VERSION => 3)");
            assert_eq!(runs.starts_with("once, as it is made"), once, "{query}: {feed:?}");
            assert!(once || runs.starts_with("after a commit to ") && runs.contains("orders") && runs.contains("paid") == query.contains("paid p"), "{query}: {feed:?}");
            assert_eq!(get(&feed, "kept"), [format!("run whole: it reads {read}, not a table's rows as they come: the whole query is run again")], "{query}: {feed:?}");
        }
        let then = said("CREATE MATERIALIZED VIEW feed AS SELECT p.id, c.amount FROM paid p JOIN orders AT (VERSION => 3) AS c ON c.id = p.id", false).await?;
        assert!(get(&then, "kept")[0].starts_with("from each change"), "{then:?}");
        // (M17: the way is chosen; asking for one is refused by name)
        let asked = said("CREATE MATERIALIZED VIEW mid WITH (refresh = 'by key') AS SELECT region, median(amount) AS m FROM orders GROUP BY region", false).await.expect_err("refresh is retired");
        assert!(crate::codes::of(&asked) == "0A000" && format!("{asked:#}").contains("refresh is retired:"), "{asked:#}");
        let ranked = said("CREATE MATERIALIZED VIEW ranked AS SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 2", false).await?;
        assert!(get(&ranked, "kept")[0].starts_with("run whole: ") && get(&ranked, "runs")[0] == "after a commit to orders", "{ranked:?}");
        assert!(get(&ranked, "node").iter().any(|n| n.starts_with("limit: first rows, ")) && get(&ranked, "node").iter().any(|n| n.starts_with("sort: first rows, ")), "{ranked:?}");
        // (a series reads nothing, so no time passes for it; one counted from today does)
        for (days, runs) in [("DATE '2026-01-01', DATE '2026-01-09'", "after a commit to orders"), ("current_date - 6, current_date", "after a commit to orders, and as time passes (now(), a TTL, another lake's table)")] {
            let daily = said(&format!("CREATE MATERIALIZED VIEW daily AS SELECT d.day, count(o.id) AS n FROM generate_series({days}, INTERVAL '1 day') AS d(day) LEFT JOIN orders o ON o.id = date_part('day', d.day) GROUP BY d.day"), false).await?;
            assert!(get(&daily, "kept")[0].starts_with("run whole: ") && get(&daily, "runs") == [runs], "{daily:?}");
        }
        // (one that moves at ticks or after tasks says so, not "after a commit" (M17); a lag's view still runs after a commit,
        // at most once a lag)
        let ticked = said("CREATE MATERIALIZED VIEW ranked SCHEDULE 'cron 0 2 * * * UTC' AS SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 2", false).await?;
        assert_eq!(get(&ticked, "runs"), ["at each tick of SCHEDULE 'cron 0 2 * * * UTC', if orders changed since its last run"], "{ticked:?}");
        let lagged = said("CREATE MATERIALIZED VIEW ranked SCHEDULE '1 minute' AS SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 2", false).await?;
        assert!(get(&lagged, "runs") == ["after a commit to orders"] && get(&lagged, "lag") == ["at most one run each 1 minute"], "{lagged:?}");
        // (a join's nodes, each side under it: its source's scan and the other table's)
        crate::write::create_table(&lake, "regions", r#"{"columns": [["region", "Utf8"], ["team", "Utf8"]]}"#).await?;
        let joined = said("CREATE MATERIALIZED VIEW teams AS SELECT r.team, max(o.amount) AS most FROM orders o JOIN regions r ON o.region = r.region GROUP BY r.team", false).await?;
        let row = "row by row; per changed row, that row alone";
        assert_eq!(get(&joined, "node"), [format!("projection: {row}"), "aggregate: adds up; per changed row, one merge into its group's row".into(), "inner join: the join rule; per changed row, the other side's rows it matches".into(),
            format!("alias: {row}"), format!("scan of its source: {row}"), format!("alias: {row}"), format!("scan of another table: {row}")], "{joined:?}");
        let checked = said("CREATE MATERIALIZED VIEW good (CHECK (amount > 0) ON VIOLATION DROP ROW, CHECK (id < 100)) AS SELECT * FROM orders", true).await?;
        assert_eq!(get(&checked, "check"), ["good_amount_check CHECK (amount > 0) ON VIOLATION DROP ROW: drops 0 of the rows there are now", "good_id_check CHECK (id < 100): no row there is now breaks it"], "{checked:?}");
        assert_eq!(get(&checked, "rows"), ["0 from the rows there are now"]);
        assert_eq!(get(&checked, "follows"), ["row by row: each row follows its source row's changes"], "{checked:?}");
        assert_eq!(get(&checked, "time").len(), 1, "{checked:?}");
        assert!(lake.cat.scan::<View>("v/", "v0").await?.is_empty() && lake.cat.get::<TableMeta>(&table_key("good")).await?.is_none(), "nothing made");
        let node = crate::auth::Principal::node();
        let Some(Stmt::Ddl(d)) = crate::write::parse("CREATE MATERIALIZED VIEW by_region AS SELECT region, sum(amount) AS total, count(*) AS n FROM orders GROUP BY region") else { panic!("a statement") };
        let made = crate::ddl::apply(&lake, d.into_iter().next().unwrap(), &node).await?;
        // (M17c: CREATE says how it is kept in EXPLAIN's words, and where to see each step)
        assert_eq!(made["notice"], serde_json::json!(format!("how by_region is kept: {}; EXPLAIN CREATE MATERIALIZED VIEW shows how each step is kept", get(&nullable, "kept")[0])), "{made}");
        // (a table with a column renamed is read through `query::named`: its plan inlined under its name, over a scan of no name
        // (`?table?`), said as the scan it is, of its source or of another table)
        crate::write::create_table(&lake, "moved", r#"{"columns": [["id", "Int64"], ["region", "Utf8"], ["amount", "Int64"]]}"#).await?;
        crate::write::create_table(&lake, "places", r#"{"columns": [["region", "Utf8"], ["team", "Utf8"]]}"#).await?;
        for alter in ["ALTER TABLE moved RENAME COLUMN amount TO total", "ALTER TABLE places RENAME COLUMN team TO crew"] {
            let Some(Stmt::Ddl(d)) = crate::write::parse(alter) else { panic!("{alter}") };
            crate::ddl::apply(&lake, d.into_iter().next().unwrap(), &node).await?;
        }
        let renamed = said("CREATE MATERIALIZED VIEW crews AS SELECT p.crew, max(m.total) AS most FROM moved m JOIN places p ON m.region = p.region GROUP BY p.crew", false).await?;
        let scans: Vec<String> = get(&renamed, "node").into_iter().filter(|n| ["scan", "alias"].iter().any(|w| n.starts_with(w))).collect();
        let alias = format!("alias: {row}"); // (`m` and `p`, as written: the steps of a table's own plan aren't said)
        assert_eq!(scans, [alias.clone(), format!("scan of its source: {row}"), alias, format!("scan of another table: {row}")], "{renamed:?}");
        let again = said("CREATE OR REPLACE MATERIALIZED VIEW by_region AS SELECT region, min(amount) AS least FROM orders GROUP BY region", false).await?;
        assert!(get(&again, "changes")[0].starts_with("an UPDATE or DELETE of orders") && get(&again, "note")[0].starts_with("by_region exists") && !format!("{again:?}").contains("explained_"), "{again:?}");
        let e = said("CREATE MATERIALIZED VIEW orders AS SELECT nope FROM orders", false).await.unwrap_err();
        assert!(!format!("{e:#}").contains("explained_"), "said with its own name: {e:#}");
        assert!(answer(&lake, "SELECT 1", &scope).await?.is_none());
        let q = answer(&lake, "-- a note\nexplain create materialized view n AS SELECT count(*) AS n FROM orders;", &scope).await?.expect("an answer");
        assert!(q.starts_with("SELECT plan_type, plan FROM (VALUES (0, 'kept', '") && q.ends_with("AS said(n, plan_type, plan) ORDER BY n"), "{q}");
        Ok(())
    }
}
