//! Runs one statement for any door: the steps every door used to run before the engine, in one place. A door reads
//! its wire into a `Request`, calls `run` with how it asks and what it takes of the answer (`answer::Takes`: a format, by
//! one rule for every door, `written`, or the rows), and sends the `answer::Answer` back. A plain query is answered by a key lookup, a remembered answer or a
//! run; anything else is a script. The steps every `/sql` takes are here too (`sql`), for every door that reads one.

use pondra_base::sorts::Sorts;
use crate::audit;
use crate::routines::{self};
/// What a door asks a statement with, and the node handle it asks: re-exported here so a door names the path's own input,
/// not the modules behind it (step 13-10's gate, `tools/layers.py`).
pub use crate::routines::{Request, Who};
/// A row of Arrow values as a request's parameters (`routines::arrow_params`): a Flight SQL prepared statement's.
#[cfg(feature = "doors")]
pub use crate::routines::arrow_params;
/// A JSON number's digits as sent (`routines::keep_digits`): the MCP door reads its tool arguments with them.
#[cfg(feature = "doors")]
pub(crate) use crate::routines::keep_digits;
use crate::answer::Takes;
pub use crate::app::App;
/// The node's lake as a door is handed it (`App::lake`), and each lake attached to it (`Lake::attached`): a door that says
/// which lake a name is in names the type from here (step 13-10's gate, `tools/layers.py`).
#[cfg(feature = "doors")]
pub use crate::store::Lake;
use crate::app::Kept;
use crate::languages::Language;
use crate::temp;
use anyhow::Result;
use bytes::Bytes;
use datafusion::arrow::record_batch::RecordBatch;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// How a door asks, beyond the text: a write's `job`, where it may run, how fresh it must be, and what its door did to the
/// text already.
pub struct How<'a> {
    pub job: Option<&'a str>,    // writes: a retry with the same job id is applied once
    pub spread: Option<&'a str>, // "1": run across the cluster even for small tables; "0": only here
    pub after: Option<u64>,      // read-your-writes: first wait until this node has seen segment `after` (from an ack)
    pub stale: Option<Duration>, // accept a cached result up to this old (see `Results`)
    pub read: Option<bool>,      // phase 1: Some(whether the door's own language read changed the text: the Postgres door reads its session's); None: `run_in` reads it (H2)
    pub placed: bool,            // its names placed by the session's search path already, or no path to place them by (the Postgres door's: `point_first` and `point_in_txn` may look it up without asking, Q4)
    pub types: bool,             // rows (`Takes::Rows`) whose header names their columns' types (MCP's): marked as a typed answer's are (`stamp`)
    pub trace: Option<&'a str>,  // the caller's W3C traceparent as it was sent (HTTP's header, MCP's `_meta`, Flight's metadata): the statement's span joins its trace (`telemetry`)
}

impl How<'_> {
    /// Asking nothing beyond the text: no job, where the node decides, as fresh as it is.
    pub const NONE: How<'static> = How { job: None, spread: None, after: None, stale: None, read: None, placed: false, types: false, trace: None };
}

/// Runs one statement a door was sent, for `who`, as `how` asks, and gives its answer as its door `takes` it (None: it
/// went to the door in pieces as its plan made them, `query::handed`, and the door has it). It is read in
/// a context of its own (`context::scope`), and a script's statements each in theirs (`routines::one`). An error that
/// stood at a spot in the text as sent says where (`parsed::located`, E1). Every door's entry, and through `run_rows`
/// every caller's inside the node: no other runs SQL from its start (step 8, l6/step8-run-plan.md; `only_run_starts_sql`).
pub async fn run(app: &App, req: Request, how: How<'_>, who: Who, takes: Takes<'_>) -> Result<Option<crate::answer::Answer>> {
    let sent = req.sql.clone();
    let (spread, job) = (how.spread == Some("1"), how.job); // (its writes' shuffles too: `spmd::SPREAD`)
    // (boxed: a statement's work held inline made every door's future several MB, and a Flight script's GetFlightInfo
    // overflowed its worker's 8 MB stack, moving it from frame to frame, 12-02: `flight::kept`. Boxed
    // where it is made, before the scopes take it by value, each holding it again)
    let parent = how.trace.and_then(crate::context::Traceparent::parse); // (read before `how` moves into `run_in`)
    let answer = crate::spmd::SPREAD.scope(spread, crate::context::scope_traced(parent, Box::pin(run_in(app, req, how, who, takes)))).await.map_err(|e| crate::parsed::located(&sent, e))?;
    acked(app, &sent, job).await?;
    Ok(answer)
}

/// A statement a door answers, answered once its writes are in the bucket when its session asked for durable acks (`SET
/// ack = 'durable'`), not once the nodes the node's `--ack` counts hold them: a write, a prepared one at its EXECUTE, one
/// in a transaction at its COMMIT (`durably`). `run` calls it for every door's statement (HTTP's, MCP's, Flight's, the
/// Postgres door's: 3c-2); the Postgres door's COPY and Flight's EndTransaction call `durably`.
/// (12-02 audit H4: the Postgres door answered its writes, COMMIT and COPY without it, so two nodes lost could lose one.)
async fn acked(app: &App, sql: &str, job: Option<&str>) -> Result<()> {
    if crate::set::durable() {
        if wrote(app, sql).await {
            durably(app, job).await?;
        }
    }
    Ok(())
}

/// Did `sql`, which ran, write? As `writes` says it of each statement with its clauses read (`WITH … INSERT … SESSIONIZE …` is a write
/// only then). A part that can't be asked again now fails nothing: its statement is taken for a write, and waited for.
pub(crate) async fn wrote(app: &App, sql: &str) -> bool {
    if writes(sql) || crate::extension::no_clauses(&app.lake) {
        return writes(sql);
    }
    for one in routines::split(sql) {
        if clauses_read(app, &one, None).await.map_or(true, |read| read.is_some_and(|read| writes(&read))) {
            return true;
        }
    }
    false
}

/// A write just answered, once every write acknowledged so far is in the bucket, when its session asked for durable acks
/// (`set::durable`); in a transaction, nothing until its COMMIT. The write is in, whatever ends the wait (its leader went, or its
/// term ended, `server::its_term`; a cancel or a timeout): told as an answer lost (`log::Refusal::told`) to a client that named
/// its `job` or didn't, never as one that never ran, nor as "canceled" (57014).
pub(crate) async fn durably(app: &App, job: Option<&str>) -> Result<()> {
    if crate::set::durable() && !crate::txn::open() {
        let known = tokio::select! {
            biased; // (what is known by then is no longer asked)
            known = app.durable() => known,
            () = crate::landing::asked() => Err(anyhow::anyhow!("the wait was stopped, by a cancel request, a timeout or the node's memory line")),
        };
        known.map_err(|e| {
            let why = format!("written and acknowledged by its nodes, but not yet known to be in the bucket, which this session asked for (SET ack = 'durable'): {e:#}");
            crate::log::Refusal { why, lost: true }.told(&job.map_or("copy:".into(), |j| format!("job:{j}")))
        })?;
    }
    Ok(())
}

async fn run_in(app: &App, mut req: Request, how: How<'_>, who: Who, takes: Takes<'_>) -> Result<Option<crate::answer::Answer>> {
    // (phase 1: the session's language read once, as the request arrives, unless its door read it already (`How::read`: the
    // Postgres door reads its own, `pg::Backend::language`); what follows reads Pondra's SQL)
    let read = match how.read {
        Some(changed) => changed,
        None => in_its_language(spoken(&who.scope), &mut req)?,
    };
    let scope = who.scope.clone(); // (whose a script's answer kept for its later pages is: `pages::keep`)
    Ok(match ran(app, req, how, who, takes, !read).await? {
        Ran::Plain(answer) => answer,
        // (a script's last answer as it said it, its status whole (kind, transaction), for a taker of rows; a door that
        // takes a format as before)
        Ran::Script(whole) => Some(match takes {
            Takes::Rows | Takes::KeptRows => whole.answer(),
            _ => match whole.status.said {
                Some(v) => crate::answer::Answer::done(v),
                None => written(whole.rows, takes, &app.lake, &scope)?.1, // (a script's last rows, as its door takes a query's)
            },
        }),
    })
}

/// `run` for a caller inside the node that takes the answer whole: a task's tick, a file's or a notebook's SQL, a
/// project's apply and its tests, Iceberg's REST, MCP's procedure tools. Its SQL is Pondra's, as stored or made, so no
/// session's language reads it (phase 1 is a door's: a procedure a Spark session calls runs as written). Nothing it
/// asks is answered from a door's results cache or kept in one (`Takes::Rows`).
pub async fn run_rows(app: &App, req: Request, how: How<'_>, who: Who) -> Result<crate::answer::Whole> {
    let sent = req.sql.clone(); // (an error that stood at a spot in the text as sent says where, as `run` says it: `parsed::located`)
    match crate::context::scope(ran(app, req, how, who, Takes::Rows, true)).await.map_err(|e| crate::parsed::located(&sent, e))? {
        Ran::Plain(answer) => whole(answer).await,
        Ran::Script(whole) => Ok(whole),
    }
}

/// An answer `run` gave rows for (`Takes::Rows`), whole: its rows, or what a statement that isn't a query said.
pub async fn whole(answer: Option<crate::answer::Answer>) -> Result<crate::answer::Whole> {
    match answer {
        Some(answer) => answer.whole().await,
        None => anyhow::bail!("an answer sent in pieces, which a caller of rows never asks for"),
    }
}

/// A write a door answers with how many rows it wrote (Flight SQL's update, and a write sent as its query: DB-API's
/// `execute`): `run`, its answer taken whole (`Takes::Rows`), and the rows it wrote (`Status::written`). A write with
/// RETURNING, bare or a writing WITH's, counts the rows it wrote, though `MAX_ROWS` may have sent fewer (12-13 audit M6,
/// 12-14 M9), as Postgres's tag counts them (`pg::counted`). A query and a CALL say none, their rows their own: 0.
#[cfg(feature = "doors")]
pub async fn run_count(app: &App, req: Request, how: How<'_>, who: Who) -> Result<i64> {
    let done = whole(run(app, req, how, who, Takes::Rows).await?).await?;
    Ok(done.status.written().map_or(0, |n| n as i64))
}

/// What a request ran as: one plain statement, its answer as its door takes it (`run`); or a script, its last answer whole.
enum Ran {
    Plain(Option<crate::answer::Answer>),
    Script(crate::answer::Whole),
}

/// Phases 2 to 8 on a request in Pondra's SQL: read-your-writes' wait, then a key lookup ahead of everything
/// (`point_first`), one plain statement through the plain path (the front, its class, the gate, the point lookup of a
/// text the front made one, the remembered answer, the run, its record), any other one statement as a script's statement is,
/// its front expanded once (`one_statement`), or anything else as a script whose statements
/// each take theirs (`routines::script`). `as_sent`: the text is the caller's own (no language
/// read changed it), so a plan error may say where it stood: a plain statement's (`spanned`), a script's statement's
/// (`codes::placed`), and one statement's as a plain statement's (`spanned`), E1.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn ran<'a>(app: &'a App, req: Request, how: How<'a>, who: Who, takes: Takes<'a>, as_sent: bool) -> futures::future::BoxFuture<'a, Result<Ran>> {
    Box::pin(ran_body(app, req, how, who, takes, as_sent))
}

/// `sql`, one statement, with the installed extensions' clauses read into Pondra's SQL (`clauses::read`), for a door that classes a
/// text before it runs it: None when nothing changed.
pub(crate) async fn clauses_read(app: &App, sql: &str, by: Option<&crate::auth::Principal>) -> Result<Option<String>> { crate::clauses::read(&app.lake, sql, by).await }

/// The installed extensions' clauses read into Pondra's SQL (`clauses::read`, P1) in the request's text, and in each of its frames
/// (`views`). True when nothing changed the text: the caller's own.
async fn read_clauses(app: &App, req: &mut Request, who: &Who, sql_too: bool) -> Result<bool> {
    let mut own = true;
    if sql_too {
        if let Some(sql) = read_text(app, who, &req.sql).await? {
            (req.sql, own) = (sql, false);
        }
    }
    for view in req.views.values_mut() {
        if let Some(sql) = read_text(app, who, view).await? {
            (*view, own) = (sql, false);
        }
    }
    Ok(own)
}

/// One statement read by the installed clauses, as it is about to run for `who`: its change, if any. One a clause made a write is
/// refused at a door that only reads (25006), which asked that of the text sent. A refusal goes through `routines::guarded`, so it
/// is audited and fails the transaction as a refused statement does.
pub(crate) async fn read_text(app: &App, who: &Who, sql: &str) -> Result<Option<String>> {
    let read = match clauses_read(app, sql, who.by.as_ref()).await {
        Ok(Some(read)) if who.scope.reads_only_door() && is_write(&read) => {
            Err(crate::codes::coded("25006", "this changes data once its clause is read, and it was sent to a door that only reads: send it as a write"))
        }
        read => read,
    };
    match read {
        Err(e) => routines::guarded(app, who.by.as_ref(), who.scope.shows_code(), sql, async move { Err(e) }).await,
        read => read,
    }
}

/// `ran`'s body, as its box polls it.
async fn ran_body(app: &App, mut req: Request, how: How<'_>, who: Who, takes: Takes<'_>, as_sent: bool) -> Result<Ran> {
    if let Some(seg) = how.after {
        let mut hwm = app.lake.hwm.subscribe();
        let _ = tokio::time::timeout(Duration::from_secs(30), async { while app.lake.visible() < seg { hwm.changed().await.ok()?; } Some(()) }).await;
    }
    // (the clauses of the installed extensions, read into Pondra's SQL before a key lookup, whose table's alias a clause's word could be:
    // a text the Postgres door read already is not read again)
    // (known at once where there is none, and boxed where there is: held inline, its future is copied with every statement's)
    let as_sent = match crate::extension::no_clauses(&app.lake) {
        true => as_sent,
        false => Box::pin(read_clauses(app, &mut req, &who, how.read.is_none())).await? && as_sent,
    };
    if let Some(answer) = point_first(app, &req, &who, takes, how.placed).await? {
        return Ok(Ran::Plain(Some(answer)));
    }
    // (in a transaction with the values sent apart: read by its text as it was sent, whatever they are, not once for each)
    let valued = !req.params.is_empty() && req.tables.is_empty() && req.views.is_empty(); // (with no rows or frames of its own)
    if valued && may_point_in_txn(app, &req.sql, &how, takes, &who.scope) {
        let sent = req.sql.trim().trim_end_matches(';').trim_end();
        if let Some(answer) = Box::pin(point_in_txn(app, sent, &req.params, &how, &who, takes)).await? {
            return Ok(Ran::Plain(answer));
        }
    }
    // (bound typed, a query runs here only, since the other members are sent its text: so only where it would run here
    // anyway, `spread` "0" or a lake of one node; and where `point_first` looked its key up already, its names placed by
    // the session's search path or no path to place them by)
    let here = || (how.spread == Some("0") || app.members.nodes().len() < 2) && (how.placed || crate::path::current(&app.lake, &who.scope).is_none());
    if let Some(params) = typed_params(&req, who.files).filter(|p| p.is_empty() || here()) {
        // (boxed: its 30 KB held inline was copied with every key lookup's future, which `point_first` answered)
        if let Some(ran) = Box::pin(one_statement(app, &req.sql, &params, &req.params, &how, &who, takes, as_sent)).await? {
            return Ok(ran);
        }
    }
    // (values a lone statement's plan binds typed in none of: bound into its text by its tree, as the script runner binds
    // them (`routines::bind_given`), and run as a statement sent with its values written in is, remembered, streamed, a
    // transaction's key lookup ahead of the front. A spot its plan says is one in the bound text, none in the caller's (E1).
    // The values are the run's given ones while it runs, as the script runner gives them (`vars::run`): a procedure's code
    // it calls reads them through its connection. A bind that fails or leaves the text as it was, and a statement
    // `one_statement` leaves to the script runner (several, a script's: its `single_statement`, one split), go there as
    // sent, which says the error)
    if valued {
        // (a write's written in where each `$n` stands, with no parse or print, `routines::bind_numbered`; else by the tree)
        let by_place = || writes_rows(&req.sql).then(|| routines::bind_numbered(&req.sql, &req.params)).flatten();
        let by_text = match by_place() {
            Some(bound) => Some(bound),
            None => routines::bind_given(&req.sql, &req.params).ok(),
        };
        if let Some(bound) = by_text.filter(|b| *b != req.sql) {
            let none = HashMap::new();
            let run = one_statement(app, &bound, &[], &none, &how, &who, takes, false);
            if let Some(ran) = Box::pin(crate::vars::run(req.params.clone(), run)).await? {
                return Ok(ran);
            }
        }
    }
    // (a block sent alone, `BEGIN … END`, is a CALL to its caller, as `routines::one_of` says one inside a script: its body's
    // last statement's kind is no tag of its own. Only the Postgres door reads a kind)
    let block = crate::script::is(&req.sql) && routines::split(&req.sql).len() == 1;
    // A script sent without a session is one of its own while it runs: its SET, PREPARE, BEGIN
    // and temporary tables last to its end.
    let own = (temp::current().is_none() && routines::split(&req.sql).len() > 1).then(|| temp::Owned::script(&app.lake, who.name())).flatten();
    // (rows in the memory of the program this node is in are read where they lie by a plain read alone. Anything else may keep
    // some past its end, in a temporary table, a cursor, a transaction or a typed answer's later pages: it reads a copy)
    let tables = match req.handed && (takes.names_types() || !reads_only(&req.sql)) {
        true => req.tables.into_iter().map(|(name, rows)| Ok((name, rows.iter().map(crate::answer::owned).collect::<Result<_>>()?))).collect::<Result<_>>()?,
        false => req.tables,
    };
    let script = crate::query::SENT.scope(Arc::new(tables), routines::script(app, &req.sql, &req.params, &req.views, who, how.job.map(str::to_string)));
    let out = match &own {
        Some(s) => temp::SESSION.scope(Some(s.named()), script).await,
        None => script.await,
    };
    // (a statement's plan's spot, counted in the script's text (`codes::lifted`), is one in the caller's where no
    // language read changed it: E1)
    let out = out.map_err(|e| match as_sent {
        true => crate::codes::placed(e, &req.sql),
        false => e,
    });
    let out = out?;
    Ok(Ran::Script(match block { true => routines::called(out), false => out }.whole().await?))
}

/// A request's parameters as `one_statement` binds them: typed, in the plan (`engine::bound`, phase 6), where that answers
/// as the script runner's binding them into the text does (`routines::bind_as`): one query, each `$name` it says sent with
/// it, each placeholder an operand of a comparison (`routines::binds_typed`), each value a literal (`routines::typed`); and
/// nothing that reads the text as bound (a session's DataFusion settings, a transaction, a language's call, `getvariable`,
/// the node's owner's files). None sent: none. None: bound into the text (`ran_body`), or the script runner's for several
/// statements and a request with rows or frames of its own.
fn typed_params(req: &Request, files: bool) -> Option<Vec<(String, datafusion::scalar::ScalarValue)>> {
    if !req.tables.is_empty() || !req.views.is_empty() {
        return None;
    }
    if req.params.is_empty() {
        return Some(vec![]);
    }
    if files || crate::txn::open() || crate::set::any() || crate::languages::calls(&req.sql) || crate::vars::calls_getvariable(&req.sql) {
        return None;
    }
    let sent = single_statement(&req.sql)?;
    let query = ["select", "with", "values", "from"].contains(&crate::text::head(&sent).as_str());
    if !query || crate::vars::names(&sent).iter().any(|n| !req.params.contains_key(n)) || !routines::binds_typed(&sent) {
        return None;
    }
    req.params.iter().map(|(k, v)| Some((k.clone(), routines::typed(v)?))).collect()
}

/// `sql`'s placeholders (`$1`, `$name`; one in a string is none), sorted: the front left each one where it was when the
/// statement it made has the same ones as the statement sent.
fn placeholders(sql: &str) -> Option<Vec<String>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let mut all: Vec<String> = crate::text::tokens(sql)?.solid_refs().into_iter().filter_map(|t| if let Token::Placeholder(p) = t { Some(p.clone()) } else { None }).collect();
    all.sort();
    Some(all)
}

/// Does `sql` take values by position (`$1`, `$2`: a placeholder of its own, outside its strings and comments)? A `$x` is a
/// session's variable, which the session binds. Flight SQL prepares only a statement that does (CreatePreparedStatement):
/// any other is sent as a statement, its one path.
#[cfg(feature = "doors")]
pub fn takes_values(sql: &str) -> bool { sql.contains('$') && placeholders(sql).is_some_and(|all| all.iter().any(|p| p[1..].starts_with(|c: char| c.is_ascii_digit()))) }

/// One statement sent alone (`single_statement`), run as the script runner would run it but without it, its front
/// expanded once (`front_of`): a transaction's word as it was sent, from its first word (`routines::one`); in a transaction, a key lookup ahead of the front (`point_in_txn`); a plain read through the plain
/// path, outside a transaction audited as sent with its remembered answer (`query`), in one, or where it may lock rows
/// (`txn::may_lock`), as the transaction takes a statement (`routines::guarded`): a locking read's rows
/// (`txn::locked_read`), else `query` (a transaction's reads run here: `App::here_only_for`); any other statement as a
/// script's statement is, under its text as sent (`authored::sent`), by `routines::one`. None: several statements, or an extension's statement, which the script
/// runner takes. A plan's error says where it stood in `sql` as the plain path says it (`spanned`, E1). `params`: the
/// request's, typed (`typed_params`), bound in the plain path's plan; with any, a statement the front makes no plain read,
/// or one answered from its text, is the script runner's too (None, and `ran_body` binds them into the text first: `routines::bind_given`). So is one whose front
/// moved a placeholder where its plan binds none (a MATCH_RECOGNIZE's DEFINE, read by the matcher as text). `sent_params`:
/// the same values as sent, bound into the text its audit line and history keep, as the script runner's are.
#[allow(clippy::too_many_arguments)]
async fn one_statement(app: &App, sql: &str, params: &crate::engine::Params, sent_params: &HashMap<String, serde_json::Value>, how: &How<'_>, who: &Who, takes: Takes<'_>, as_sent: bool) -> Result<Option<Ran>> {
    let job = || how.job.map(str::to_string);
    // (a write of rows whose form was read before: what its text says, with no look at it but its literals. A plain form is one
    // statement, whose names a session's path or its own tables could make others)
    let one = sql.trim().trim_end_matches(';').trim_end();
    let known = match params.is_empty() && (how.placed || crate::path::current(&app.lake, &who.scope).is_none()) && !temp::mentioned(one) && !crate::query::sent() {
        true => crate::forms::write(&app.lake, one)?,
        false => crate::forms::Known::Read,
    };
    if let crate::forms::Known::Write(stmt) = known {
        crate::query::mark("a write read before");
        let answer = crate::authored::sent(one, routines::write_boxed(app, one, stmt, who, job())).await.map_err(|e| match as_sent {
            true => spanned(sql, one, crate::codes::Places::Sent, e),
            false => e,
        })?;
        return Ok(Some(Ran::Script(answer.whole().await?)));
    }
    let Some(sent) = single_statement(sql) else { return Ok(None) };
    if crate::text::control(&sent).is_some() {
        crate::dialect_stmts::refused(sql)?; // (as `routines::script` refuses another database's statement)
        let answer = routines::one_boxed(app, crate::text::first_word(&sent), who.clone(), job()).await?;
        return Ok(Some(Ran::Script(answer.whole().await?)));
    }
    // (S1: a key lookup in a transaction, ahead of the front; its words tested first, so no other statement makes its future)
    if may_point_in_txn(app, &sent, how, takes, &who.scope) {
        if let Some(answer) = point_in_txn(app, &sent, &HashMap::new(), how, who, takes).await? {
            return Ok(Some(Ran::Plain(answer)));
        }
    }
    // (a placeholder compared with a uuid or a jsonb is read where its own value would be read were it written there: a uuid
    // spelled otherwise, JSON jsonb writes otherwise, by each value's placeholder (`pg_casts::Read`); only then is the front's
    // pass run for one)
    let read = crate::pg_casts::Read::of(params);
    let Some(one) = (match crate::pg_casts::PLACED_READ.scope(read, front_of(app, &sent, !params.is_empty(), &who.scope)).await {
        Err(_) if !params.is_empty() => None, // (said by the script runner, as it says it of the text bound)
        one => one?,
    }) else {
        return Ok(None);
    };
    let plain = plain_statement(&one.text);
    let locks = crate::txn::may_lock(&one.text); // (outside a transaction it is one of its own: run as a statement in one is)
    if !params.is_empty() && (!plain || locks || crate::app::postgres_catalog(&one.text) || !routines::binds_typed(&one.text) || placeholders(&one.text) != placeholders(&sent)) {
        return Ok(None);
    }
    crate::query::mark("classified");
    // (a place in its plan is one in the caller's text when no language read changed it, and the door and the front left
    // the text as it came, or changed only its tree: E1)
    let places = one.sent;
    let place = |e: anyhow::Error| match as_sent {
        true => spanned(sql, &sent, places, e),
        false => e,
    };
    if plain && !locks && !crate::txn::open() {
        crate::query::mark("request read and checked");
        // (the audit log and history keep it as it was sent, any values sent with it bound into its text, as the script
        // runner keeps them; `query` boxed where made, as each layer that takes a future holds it)
        let said = match params.is_empty() {
            true => Cow::Borrowed(sent.as_str()),
            false => match routines::bind(&sent, sent_params) {
                Ok(said) => Cow::Owned(said),
                Err(_) => return Ok(None), // (said by the script runner, which binds it so)
            },
        };
        let answer = audit::statement(app, who.by.as_ref(), &said, Box::pin(query_bound(app, &one, params, how, who.files, &who.scope, takes))).await;
        return answer.map(|a| Some(Ran::Plain(a))).map_err(place);
    }
    crate::dialect_stmts::refused(sql)?; // (as `routines::script` refuses another database's statement)
    if plain {
        // (a `dyn` future, as `routines::one_boxed` is: its locking read's and plan's drop glue made once, here)
        let read: futures::future::BoxFuture<'_, Result<Option<crate::answer::Answer>>> = Box::pin(async {
            match crate::txn::locked_read(app, &one.text, &who).await? {
                Some(rows) => Ok(Some(written(crate::app::cut(rows, who.scope.max_rows())?.0, takes, &app.lake, &who.scope)?.1)), // (`MAX_ROWS`: a door's answer, cut as a query's is)
                None => query(app, &one, how, who.files, &who.scope, takes).await,
            }
        });
        let read = routines::guarded(app, who.by.as_ref(), who.scope.shows_code(), &sent, read);
        return crate::authored::sent(&sent, read).await.map(|a| Some(Ran::Plain(a))).map_err(place);
    }
    // (from its first word, as a script's statement is: its leading comment is no part of what is audited and kept in
    // history; a read keeps it, as the plain path's does)
    let (stated, run) = (crate::text::first_word(&sent), crate::text::first_word(&one.text));
    if let crate::forms::Known::New = known {
        crate::forms::keep(&app.lake, run, places == crate::codes::Places::Sent && one.text == sent)?;
    }
    let answer = crate::authored::sent(stated, routines::one_boxed(app, run, who.clone(), job())).await.map_err(|e| match as_sent {
        true => spanned(sql, stated, places, e),
        false => e,
    })?;
    Ok(Some(Ran::Script(answer.whole().await?)))
}

/// `e` with the spot it stood at in `sql`, the text its caller sent, when its plan says one: `text`, the statement as the
/// caller sent it, stands once in `sql`, and `places` says how its plan's places stand in `text` (`codes::Places`). As
/// sent, any place does (DataFusion's span, `engine::spot`, or the spot the door that planned it said in `text`:
/// `App::query_as`, `codes::At::within`); in a tree only changed as a tree, the planner's place where `text` names there
/// what the error does (`codes::checked`). Else `e` as it is, and one placed already stays as it is. On an error's way
/// out only.
fn spanned(sql: &str, text: &str, places: crate::codes::Places, e: anyhow::Error) -> anyhow::Error {
    if crate::codes::at(&e).is_some() || places == crate::codes::Places::Lost {
        return e;
    }
    let mut stands = sql.match_indices(text).map(|(at, _)| at);
    let (Some(start), None) = (stands.next(), stands.next()) else { return e }; // (once: a comment before it that repeats it would take the spot)
    let position = match places {
        crate::codes::Places::Tree => crate::codes::checked(&e, text),
        _ if crate::codes::spotted(&e) => {
            // (its door said it in `text` already, which hides the plan's span from `engine::spot`: lifted into `sql`, said there)
            return crate::codes::placed(crate::codes::lifted(e, text, sql, start), sql);
        }
        _ => crate::engine::spot(&e).and_then(|place| crate::codes::position(text, Some(place))),
    };
    match position {
        Some(position) => crate::codes::At::on(e, sql[..start].chars().count() + position),
        None => e,
    }
}

/// A request as Pondra's SQL: its text and each of its frames read in `language` (`spoken`: the session's as it arrives),
/// so a frame answers as the same query sent alone does. Each door that runs a request reads it here.
/// Whether its text changed: a place in the text read is then no place in the caller's (E1).
pub(crate) fn in_its_language(language: &str, req: &mut crate::routines::Request) -> Result<bool> {
    let read = in_language(language, &req.sql)?;
    let changed = read.as_ref().is_some_and(|sql| *sql != req.sql);
    if let Some(sql) = read {
        req.sql = sql;
    }
    for frame in req.views.values_mut() {
        if let Some(sql) = in_language(language, frame)? {
            *frame = sql;
        }
    }
    Ok(changed)
}

/// The language a request from `scope` is read in: its session's (`set::language`). For whoever runs the nodes
/// (`Scope::operator`), what the session itself set, not what the node was started with: the cluster's own call names no
/// session, and is Pondra's SQL already, as the node that sent it read it.
fn spoken(scope: &crate::rights::Scope) -> &'static str {
    if scope.operator() { crate::set::own_language().unwrap_or(crate::parsed::LANGUAGE.name) } else { crate::set::language() }
}

/// A request's text in a language (`languages.rs`, the session's as it arrives: `set::language`) as Pondra's SQL: each
/// statement read by the language's parse and printed (`text::text_kept`, so the front takes its tree and doesn't parse
/// the print). A statement that changes the session's language has the statements after it read in the one it leaves, as
/// each would be sent on its own (`Reading`).
/// A text the language's grammar refuses is refused in its words (42601). Pondra's own statements are read as written in
/// every language (`pondra_s_own`). None: Pondra's SQL throughout.
/// A routine's or a task's body is read too (`carried`), and stored as Pondra's SQL: one body of several statements is refused.
pub(crate) fn in_language(name: &str, sql: &str) -> Result<Option<String>> {
    in_language_at(name, sql, &[])
}

/// `in_language`, in the session's settings where some are given (a language that reads them, `Language::settled`: Spark's
/// session zone and map key policy, as `spark_sql_text('…', zone, policy)` asks for them; 12-04 audit H3).
pub(crate) fn in_language_at(name: &str, sql: &str, settings: &[Option<&str>]) -> Result<Option<String>> {
    if other(name).is_none() && !sql.contains(';') {
        return Ok(None); // (one statement in Pondra's SQL: as written)
    }
    let mut reading = Reading::of(name, sql);
    let mut read = false;
    let mut out = vec![];
    for one in routines::split(sql) {
        let one = one.trim();
        if pondra_s_own(one) {
            reading.after(one);
            // (what it carries, in the session's language: DECLARE's query, PREPARE's statement, COPY's query, a
            // variable's value, a routine's or a task's body, so a cursor's or a prepared query's answer is the one the query
            // sent alone gives, 11-13 audit H1)
            let Some(l) = reading.now else {
                out.push(one.to_string());
                continue;
            };
            match carried(one) {
                Some(parts) => match read_parts(l, one, &parts, settings)? {
                    Some(text) => {
                        read = true;
                        out.push(text);
                    }
                    None => out.push(one.to_string()),
                },
                // (a routine or a task whose body can't be placed: as written when it is no valid statement, so its own
                // message stands when it runs; refused otherwise, as its body can't be read as the language's)
                None if crate::routines::statement(one).is_none_or(|s| matches!(s, crate::write::Stmt::Invalid(..))) => out.push(one.to_string()),
                None => return Err(crate::codes::coded("0A000", format!("{about}: this body can't be told apart from the rest of the statement: write it in Pondra's SQL (SET language = 'pondra')", about = l.about))),
            }
            continue;
        }
        let Some(l) = reading.now else {
            out.push(one.to_string());
            continue;
        };
        read = true;
        out.push(match parse(l, one, settings) {
            Ok(stmts) => crate::text::text_kept(stmts),
            Err(e) if e.downcast_ref::<datafusion::sql::sqlparser::parser::ParserError>().is_some() => return Err(crate::codes::coded("42601", format!("{e:#}"))),
            Err(e) => return Err(e),
        });
    }
    Ok(read.then(|| out.join(";\n")))
}

/// The language `name` names, but Pondra's SQL, which is read as written.
fn other(name: &str) -> Option<&'static Language> { crate::languages::get().named(name).filter(|l| !std::ptr::eq(*l, &crate::parsed::LANGUAGE)) }

/// The language a request's statements are read in as each comes (None: Pondra's SQL), followed through its text as the
/// session's settings change when it runs (`txn::Sets`): a SET LOCAL's holds to its transaction's end, a ROLLBACK undoes a
/// SET's, and a ROLLBACK TO goes back to its savepoint's. The text is read whole before its first statement runs, so what a
/// CALL, a DO or a block sets in it isn't seen: what follows one in the same request is read as if it set nothing.
struct Reading {
    now: Option<&'static Language>,
    kept: Option<&'static Language>,  // as a COMMIT leaves it
    began: Option<&'static Language>, // as a ROLLBACK does
    points: Vec<(String, Option<&'static Language>, Option<&'static Language>)>, // each savepoint's name, `now` and `kept`
}

impl Reading {
    /// Request `sql`'s, its session's language `name` as it arrives.
    fn of(name: &str, sql: &str) -> Reading {
        let now = other(name);
        // (in a transaction an earlier request began, its end puts back what was before it, and a savepoint what was then)
        let several = sql.contains(';');
        let (began, kept) = several.then(crate::set::language_ends).flatten().map_or((now, now), |(began, kept)| (other(began), other(kept)));
        let points = if several { crate::set::language_points() } else { vec![] };
        let points = points.into_iter().map(|(name, then)| {
            let (now, kept) = then.map_or((began, began), |(now, kept)| (other(now), other(kept)));
            (name, now, kept)
        });
        Reading { now, kept, began, points: points.collect() }
    }

    /// `one`, one of Pondra's own statements, is run.
    fn after(&mut self, one: &str) {
        if let Some((to, local)) = crate::set::language_change(one) {
            self.now = match to.as_deref() {
                Some(name) => other(name),
                None => other(crate::set::node_language()), // (the session's own let go)
            };
            if !local {
                self.kept = self.now;
            }
            return;
        }
        match crate::text::control(one) {
            Some("COMMIT" | "COMMIT AND CHAIN") => (self.now, self.began) = (self.kept, self.kept),
            Some("ROLLBACK" | "ROLLBACK AND CHAIN") => (self.now, self.kept) = (self.began, self.began),
            Some(control @ ("SAVEPOINT" | "RELEASE" | "ROLLBACK TO")) => {
                let Ok(name) = crate::rules::txn::savepoint_name(one) else { return }; // (refused as it runs)
                if control == "SAVEPOINT" {
                    return self.points.push((name, self.now, self.kept));
                }
                let Ok(i) = crate::rules::txn::mark_of(self.points.iter().map(|p| p.0.as_str()), &name) else { return };
                if control == "ROLLBACK TO" {
                    (self.now, self.kept) = (self.points[i].1, self.points[i].2);
                }
                self.points.truncate(i + (control == "ROLLBACK TO") as usize); // (released, it goes; gone back to, it stays)
            }
            _ => {}
        }
    }
}

/// A part of a statement's text that is SQL in the session's language: where it stands (its first token's start to its
/// last token's end, no space around), whether it is an expression or statements, and whether it stands inside a '…'
/// string (its quotes doubled).
pub(crate) struct Carried {
    pub(crate) span: std::ops::Range<usize>,
    pub(crate) expression: bool,
    pub(crate) quoted: bool,
}

/// The parts of one of Pondra's own statements that are SQL in the session's language (`in_language_at` reads them):
/// `DECLARE c [options] CURSOR [WITH[OUT] HOLD] FOR query`, `PREPARE p [(types)] AS statement`, `COPY (query) TO …`, and
/// a variable's value (`$v = …`, `SET [VARIABLE] $v = …`, `DECLARE $v [type] = …`), each as statements or an expression
/// as the statement has it; a routine's or a task's body (`routines::carried`). `Some(vec![])`: none to read; None: a
/// routine or a task whose body can't be placed.
fn carried(one: &str) -> Option<Vec<Carried>> {
    if crate::routines::makes_code(one) {
        return crate::routines::carried(one);
    }
    use std::sync::LazyLock;
    static DECLARE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?is)^declare\s+(?:"[^"]+"|\w+)\s+(?:\w+\s+)*?cursor\s+(?:with(?:out)?\s+hold\s+)?for\s+"#).expect("a regex"));
    static PREPARE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?is)^prepare\s+(?:"[^"]+"|\w+)\s*(?:\([^)]*\))?\s*as\s+"#).expect("a regex"));
    static COPY: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^copy\s*\(").expect("a regex"));
    static VALUE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^(?:\$|set\s+\$|set\s+variable\s+\$?|declare\s+(?:parameter\s+)?\$)[^\W\d]\w*\b[^=;]*?(?::=|=|\bto\b|\bdefault\b)\s*").expect("a regex"));
    let s = crate::text::first_word(one);
    let lead = one.len() - s.len();
    let end = one.trim_end().trim_end_matches(';').trim_end().len();
    let after = |m: regex::Match| lead + m.end();
    let part = |from: usize, to: usize, expression: bool| (from < to).then_some(Carried { span: from..to, expression, quoted: false }).into_iter().collect::<Vec<_>>();
    if let Some(m) = DECLARE.find(s).or_else(|| PREPARE.find(s)) {
        return Some(part(after(m), end, false));
    }
    if let Some(m) = COPY.find(s) {
        let Some(close) = crate::text::closing(&s[m.end() - 1..]) else { return Some(vec![]) };
        return Some(part(after(m), lead + m.end() - 1 + close, false));
    }
    Some(VALUE.find(s).map_or(vec![], |m| part(after(m), end, true)))
}

/// Text in language `l` as Pondra's statements: in the session's `settings` where some are given and `l` reads them.
fn parse(l: &crate::languages::Language, text: &str, settings: &[Option<&str>]) -> Result<Vec<datafusion::sql::sqlparser::ast::Statement>> {
    match l.settled {
        Some(settled) if settings.iter().any(Option::is_some) => settled(text, settings),
        _ => (l.parse)(text),
    }
}

/// One of Pondra's own statements, with the parts it carries (`carried`) read in `l` and spliced in place, last part first
/// so the places before it stay put. None when nothing changed. A body of several statements is refused (0A000): it
/// isn't read statement by statement.
fn read_parts(l: &crate::languages::Language, one: &str, parts: &[Carried], settings: &[Option<&str>]) -> Result<Option<String>> {
    let mut text = one.to_string();
    let mut changed = false;
    for part in parts.iter().rev() {
        let raw = &one[part.span.clone()];
        let inner = if part.quoted { raw.replace("''", "'") } else { raw.to_string() };
        let read = if part.expression {
            read_carried(l, &inner, settings)?
        } else {
            if crate::script::is(&inner) || crate::routines::split(&inner).len() > 1 {
                return Err(crate::codes::coded("0A000", format!("{a}: a body of several statements (BEGIN … END, IF, a loop) isn't read as {a}: write it in Pondra's SQL (SET language = 'pondra')", a = l.about)));
            }
            in_language_at(l.name, &inner, settings)?.unwrap_or_else(|| inner.clone())
        };
        let read = if part.quoted { read.replace('\'', "''") } else { read };
        if read != raw {
            text.replace_range(part.span.clone(), &read);
            changed = true;
        }
    }
    Ok(changed.then_some(text))
}

/// A value (`carried`, an expression) read with `l`'s parse, printed as Pondra's SQL: the one item of `SELECT value`.
fn read_carried(l: &crate::languages::Language, text: &str, settings: &[Option<&str>]) -> Result<String> {
    use datafusion::sql::sqlparser::ast::{SelectItem, SetExpr, Statement};
    let refused = |e: anyhow::Error| match e.downcast_ref::<datafusion::sql::sqlparser::parser::ParserError>() {
        Some(_) => crate::codes::coded("42601", format!("{e:#}")),
        None => e,
    };
    let stmts = parse(l, &format!("SELECT {text}"), settings).map_err(refused)?;
    let item = match &stmts[..] {
        [Statement::Query(q)] => match q.body.as_ref() {
            SetExpr::Select(s) if s.projection.len() == 1 => match &s.projection[0] {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(crate::text::print(e)),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    Ok(item.unwrap_or_else(|| text.to_string()))
}

/// `sql` from `scope` in its language (`spoken`) as Pondra's SQL (`in_language`): what `run` takes, and what a door's
/// look before the run reads (Flight plans a query's schema from it).
pub(crate) fn as_pondra<'a>(sql: &'a str, scope: &crate::rights::Scope) -> Result<Cow<'a, str>> {
    let read = in_language(spoken(scope), sql)?;
    Ok(read.map_or(Cow::Borrowed(sql), Cow::Owned))
}

/// Pondra's own statements, read as written whatever language a session's SQL is in: a session's (SET, SHOW, RESET,
/// PREPARE, DISCARD, USE, …, a `$variable`'s), a transaction's, a cursor's (DECLARE … CURSOR, FETCH, MOVE, CLOSE),
/// CHECKPOINT, and the statements section's (`statements::claims`: COPY, ATTACH, CREATE SEQUENCE, …). What such a statement
/// carries is read in the session's language all the same (`carried`); the words stay as written.
pub(crate) fn pondra_s_own(one: &str) -> bool {
    crate::set::is(one) || crate::text::head(one).eq_ignore_ascii_case("show") || crate::text::control(one).is_some() || crate::vars::change(one).is_some()
        || crate::rerun::refresh_of(one).is_some() || crate::cursors::of(one).is_some() || crate::write::checkpoint(one) || crate::statements::claims(one)
}

/// The text as sent, when it is one statement that is no variable's change and no script: the first half of the test
/// `run` makes of a request for a plain query. `pondra sql` makes it of its argument too (cli.rs).
pub(crate) fn single_statement(sql: &str) -> Option<String> {
    let [one] = &routines::split(sql)[..] else { return None };
    (crate::vars::change(sql).is_none() && !crate::script::is(sql)).then(|| one.clone())
}

/// Does `one` begin with INSERT, UPDATE, DELETE or MERGE (past a comment)? It writes rows, so it is no plain read:
/// `plain_statement` says so before `write::parse`, which `routines::one_of` asks once more (one `Stmt` built a write,
/// S2). The first word only, nothing allocated.
pub(crate) fn writes_rows(one: &str) -> bool {
    let word = crate::text::first_word(one).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default();
    ["insert", "update", "delete", "merge"].iter().any(|w| word.eq_ignore_ascii_case(w))
}

/// The second half, on the statement once its `$name`s and functions are expanded: none of a checkpoint, a procedure's
/// CALL, a write (a write of rows by its first word: `writes_rows`), transaction control, a setting, a cursor's statement
/// or several statements. Such a statement is answered from a read, and a `pondra sql` process leaves it to a guest that
/// reads (`node::Guest::Reads`).
pub(crate) fn plain_statement(one: &str) -> bool {
    if writes_rows(one) || crate::text::head(one) == "restore" {
        return false; // (told by its first word, however long it is; `RESTORE TABLE` is a MERGE once read, `past::restore`)
    }
    let one = &*crate::text::uncommented(one);
    !crate::write::checkpoint(one) && !routines::runs_procedure(one) && crate::write::parse(one).is_none() && !routines::several(one) && crate::text::control(one).is_none() && !crate::set::is(one) && crate::with_writes::of(one).is_none() && crate::cursors::of(one).is_none()
}

/// Does `sql` only read, as `pondra sql` asks it: one plain statement (`single_statement`, `plain_statement`) that locks
/// nothing (`txn::may_lock`: a lock is the leader's to give), or an export (`COPY … TO`)? Then its process opens a guest
/// that reads (`node::Guest::Reads`), and claims nothing; anything else may write. The sim's guest asks the same (`sim::cluster::Cluster::guest`).
pub(crate) fn reads_only(sql: &str) -> bool {
    single_statement(sql).is_some_and(|one| plain_statement(&one) && !crate::txn::may_lock(&one) && !unread_write(&one)) || matches!(crate::write::parse(sql), Some(crate::write::Stmt::CopyTo(..)))
}

/// May `one` be a write that only an installed extension's clause makes readable (`clauses.rs`)? Asked with no lake open yet, so by
/// its words: a text the parser refuses that begins as no query does, or a WITH that says a write. (One that is only a mistake
/// opens a guest that writes, and is refused there.)
fn unread_write(one: &str) -> bool { !crate::text::first_word(one).is_empty() && !begins_a_query(one) && crate::parsed::refuses(one) }

/// Does `one` begin as a query does, by its words alone? A WITH or an EXPLAIN does when it says no write.
pub(crate) fn begins_a_query(one: &str) -> bool {
    // (a loop, not a call per '(': a text of ten thousand of them would take as many frames)
    let mut one = crate::text::first_word(one);
    while let Some(inner) = one.strip_prefix('(') {
        one = crate::text::first_word(inner);
    }
    match crate::text::head(one).as_str() {
        "select" | "values" | "from" | "table" | "show" | "describe" | "summarize" => true,
        "with" | "explain" => !["insert", "update", "delete", "merge"].iter().any(|w| crate::text::mentions(one, w)),
        _ => false,
    }
}

/// What a program's guest is for, by the text it is given (`pondra sql`'s, and the sim's guest).
pub(crate) fn guest_for(sql: &str) -> crate::lifecycle::Guest {
    use crate::lifecycle::Guest;
    match reads_only(sql) {
        true => Guest::Reads,
        false if single_statement(sql).is_some_and(|one| writes_rows(&one)) => Guest::WritesOnce,
        false => Guest::Writes,
    }
}

/// Does `sql` need its lake led before it runs, on a node that leads late (ADR-105)? A script, or several statements, or anything
/// that is neither one plain read nor one write of rows, may write, so it waits for the claim; so does an export (`COPY … TO`), which
/// reads the whole lake. A plain read, or one write of rows, runs on the node's look (`guest_for`, as `pondra sql` judges its text).
pub(crate) fn leads_first(sql: &str) -> bool {
    guest_for(sql) == crate::lifecycle::Guest::Writes || matches!(crate::write::parse(sql), Some(crate::write::Stmt::CopyTo(..)))
}

/// `sql`'s answer with no plan: a point by another column than a key (`by_column`), or a row with its parents' columns (`joined`). None
/// where a plan answers it: a statement that is neither, a table that isn't the lake's, a join of one that the transaction changed,
/// a reader its rows are filtered or cut for, or a value, a sort or a page that isn't answered so.
pub(crate) async fn unplanned(lake: &crate::store::Lake, sql: &str, params: &crate::engine::Params, scope: &crate::rights::Scope) -> Result<Option<RecordBatch>> {
    use crate::serve::Plan;
    if temp::mentioned(sql) || crate::query::sent() || scope.max_rows().is_some() {
        return Ok(None); // (a session's own tables and a request's come before the lake's; a cut answer says so: `answer::cut`)
    }
    for _ in 0..2 {
        let at = lake.cat.version(); // (before the plan: a table changed since its entry was read is seen, `joined`)
        let Some(plan) = crate::serve::found(lake, sql, scope).await? else { return Ok(None) };
        if plan.tables().iter().any(|t| scope.filtered(t)) || (plan.first().unsure() && crate::set::any()) {
            return Ok(None);
        }
        // (a statement worked out over the rows found is, in a session in the lake's own settings: `serve::worked`)
        let (rows, over) = match &plan {
            Plan::Worked(_) if crate::set::any() || crate::set::clock().is_some() => return Ok(None),
            Plan::Worked(w) => (&w.rows, Some(w)),
            plan => (plan, None),
        };
        let found = match (rows, at) {
            (Plan::Point(p), _) => by_column(lake, p, params, over.is_some()).await?,
            (Plan::Joined(j), Some(at)) => match joined(lake, j, params, at, over.is_some()).await? {
                Tried::Changed => continue,
                Tried::Answer(rows) => rows,
            },
            _ => None,
        };
        return match (found, over) {
            (Some(rows), Some(w)) => w.over(lake, rows).await,
            (found, _) => Ok(found),
        };
    }
    Ok(None)
}

/// A point by another column than a key (`serve::by_column`): its rows as of the commit a plan would read them at. `few`: only where it
/// pays to look for them first (`Point::pays`).
async fn by_column(lake: &crate::store::Lake, p: &crate::serve::Point, params: &crate::engine::Params, few: bool) -> Result<Option<RecordBatch>> {
    if !p.by_column() {
        return Ok(None);
    }
    let values = asked_values(params);
    let (Some(checks), Some(cut)) = (p.checks(&values), p.cut(&values)) else { return Ok(None) };
    if few && !p.pays(&checks) {
        return Ok(None);
    }
    let (upto, rows) = match read_point(lake, &p.table).await? {
        Some(upto) => (upto, crate::serve::by_column::rows(lake, p, &checks, cut, upto, None).await?),
        None => match crate::txn::met_here(lake, p, &checks, cut).await? {
            Some((upto, rows)) => (upto, Some(rows)),
            None => return Ok(None),
        },
    };
    if rows.is_some() {
        crate::chosen::note(|| "a lookup by a column's value".into());
        crate::query::read_whole(&p.table);
        crate::history::looked_up(&p.uses, upto);
    }
    Ok(rows)
}

/// What came of a join's lookups: its answer (None: a plan's), or one of its tables changed while they were made.
enum Tried { Answer(Option<RecordBatch>), Changed }

/// A row with its parents' columns (`serve::joined`). Its tables are looked up one after another, each as it is by then, so the
/// answer counts only where none of them changed since `at`, the catalog's version before the plan was taken: they are then all as of
/// one commit (invariant 584). In a transaction that may be a later one than its snapshot, which READ COMMITTED takes anew for each statement.
/// `few`: only where it pays to look for the first table's rows first (`Joined::pays`).
async fn joined(lake: &crate::store::Lake, j: &crate::serve::joined::Joined, params: &crate::engine::Params, at: u64, few: bool) -> Result<Tried> {
    for t in j.tables() {
        if read_point(lake, t).await?.is_none() {
            return Ok(Tried::Answer(None));
        }
    }
    let Some(seen) = lake.cat.seen(j.tables().cloned(), crate::store::Part::Rows, at) else { return Ok(Tried::Changed) };
    let upto = lake.visible();
    if crate::txn::snapshot().is_some_and(|s| upto < s) {
        return Ok(Tried::Answer(None));
    }
    let values = asked_values(params);
    if few && !j.pays(&values) {
        return Ok(Tried::Answer(None));
    }
    let Some(rows) = j.rows(lake, &values, upto).await? else { return Ok(Tried::Answer(None)) };
    if !lake.cat.still(&seen) {
        return Ok(Tried::Changed);
    }
    crate::chosen::note(|| "a join by key".into());
    j.tables().for_each(|t| crate::query::read_whole(t));
    crate::history::looked_up(&j.uses, upto);
    Ok(Tried::Answer(Some(rows)))
}

/// The values a query is bound with, as the JSON values a point's checks and cut take (`Point::checks`): whole numbers, texts and
/// booleans. Any other type, or a NULL, is left out, so the checks it is in are SQL's.
fn asked_values(params: &crate::engine::Params) -> HashMap<String, serde_json::Value> {
    use datafusion::scalar::ScalarValue as S;
    use serde_json::Value;
    params.iter().filter_map(|(name, v)| {
        let value = match v {
            S::Int8(Some(n)) => Value::from(*n),
            S::Int16(Some(n)) => Value::from(*n),
            S::Int32(Some(n)) => Value::from(*n),
            S::Int64(Some(n)) => Value::from(*n),
            S::UInt8(Some(n)) => Value::from(*n),
            S::UInt16(Some(n)) => Value::from(*n),
            S::UInt32(Some(n)) => Value::from(*n),
            S::UInt64(Some(n)) => Value::from(*n),
            S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s)) => Value::from(s.clone()),
            S::Boolean(Some(b)) => Value::from(*b),
            _ => return None,
        };
        Some((name.clone(), value))
    }).collect()
}

/// The commit a plan of a read of `table` would read at (`query::sources_body`), for a point by another column: outside a
/// transaction, the lake's newest, with the log read as far as the catalog's entries say. In a transaction, its snapshot, for
/// READ COMMITTED and a table the transaction has nothing of its own in (no write, no change). None: a plan reads it.
async fn read_point(lake: &crate::store::Lake, table: &str) -> Result<Option<u64>> {
    if !crate::txn::open() {
        lake.cat.settle().await?;
        return Ok(Some(lake.visible()));
    }
    let own = crate::txn::own_in(lake, table).is_some() || crate::txn::touched(table);
    if own || crate::txn::repeatable().is_some() {
        return Ok(None);
    }
    Ok(crate::txn::snapshot())
}

/// A key lookup sent as SQL (`serve::Point`), answered ahead of the front, a plan and a script: its parameters bound from
/// the request (a prepared point plan, worked out once for its text whatever values it is sent with), audited as sent.
/// Only where nothing the front writes in could change what it reads, for a door's answer (`takes_point`): no search path of the
/// session's (`path.rs`) unless its door placed the text's names by it, or found none, already (`How::placed`: the Postgres door's, Q4), no temporary table, no client's tables or frames, no transaction (in one: `point_in_txn`, inside the transaction's guard). A text the front makes a lookup still is one, after it (`query`). L2's numbers, 12-02: a lookup sent with
/// its key as a parameter took the script's path (2.9 ms to 5.6 at p50, 16 while writes landed), one sent as a literal
/// the front's (3.4 ms where `/lookup` took 2.9).
async fn point_first(app: &App, req: &Request, who: &Who, takes: Takes<'_>, placed: bool) -> Result<Option<crate::answer::Answer>> {
    if !takes.takes_point() || !req.tables.is_empty() || !req.views.is_empty() || crate::txn::open() || (!placed && crate::path::current(&app.lake, &who.scope).is_some()) {
        return Ok(None);
    }
    let sent = req.sql.trim().trim_end_matches(';');
    let Some(l) = lookup(&app.lake, sent, &req.params, &who.scope).await? else { return Ok(None) };
    crate::query::mark("a key lookup");
    let Some(row) = audit::statement(app, who.by.as_ref(), sent, l.rows(&app.lake)).await? else { return Ok(None) };
    Ok(Some(pointed(app, &crate::front::Expanded::of_text(sent.to_string()), &who.scope, takes, row, "a key lookup").await?))
}

/// A key lookup's row, answered (phase 0): noted as the plan chosen (`why`), counted as the foreground the pacer watches
/// (`pace::slice`), as `takes` takes a query's answer (`written`; the Postgres door's, `KeptRows`, as rows, which it types itself),
/// its columns' types marked where the header names them. `front`: its statement. `point_first`, `point_in_txn` and `query` answer
/// one so.
async fn pointed(app: &App, front: &crate::front::Expanded, scope: &crate::rights::Scope, takes: Takes<'_>, row: RecordBatch, why: &'static str) -> Result<crate::answer::Answer> {
    crate::chosen::note(|| why.into());
    crate::metrics::add(&app.lake.node.metrics.begun, 1);
    let rows = match takes.names_types() {
        true => Box::pin(stamp(app, front, scope, vec![row])).await, // (boxed, so a lookup's future stays small)
        false => vec![row],
    };
    Ok(written(rows, takes, &app.lake, scope)?.1)
}

/// Might `sent` be a key lookup in a transaction (`point_in_txn`)? Its words only, before any future is made: a SELECT
/// (`serve::point` reads no other; `lookup` gates a transaction for any text), a door that takes a point, a transaction open,
/// its names placed or no path to place them by.
fn may_point_in_txn(app: &App, sent: &str, how: &How<'_>, takes: Takes<'_>, scope: &crate::rights::Scope) -> bool {
    let text = sent.trim_start();
    text.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select")) && takes.takes_point() && crate::txn::open() && (how.placed || crate::path::current(&app.lake, scope).is_none())
}

/// A key lookup in a transaction (phase 0, ADR-036 §6), as `point_first` is one outside: ahead of the front, the classes
/// and a plan, its row as the transaction has it (`lookup`: its own write, else its snapshot's), taken as the transaction
/// takes a statement (`routines::guarded`: gated, busy, audited as sent, a failure fails it). Its row changed since the
/// snapshot: planned as the plain path plans it, `params` written in. None: no key lookup (`one_statement` goes on).
async fn point_in_txn(app: &App, sent: &str, params: &HashMap<String, serde_json::Value>, how: &How<'_>, who: &Who, takes: Takes<'_>) -> Result<Option<Option<crate::answer::Answer>>> {
    let Some(l) = lookup(&app.lake, sent, params, &who.scope).await? else { return Ok(None) };
    crate::query::mark("a key lookup");
    // (the row and its fallback in one guard: HTTP has no audit around this, so two would log twice. Boxed where made, as
    // each of the guard's layers holds the future it takes: inline, it made `one_statement`'s future 14 KB, not 7)
    let read = routines::guarded(app, who.by.as_ref(), who.scope.shows_code(), sent, Box::pin(async {
        match l.rows(&app.lake).await? {
            Some(row) => Ok(Some(pointed(app, &crate::front::Expanded::of_text(sent.to_string()), &who.scope, takes, row, "a key lookup").await?)),
            // (its row changed since the snapshot: planned as the plain path plans it; boxed, as rare and large)
            None => Box::pin(async {
                let sent = &routines::bind_given(sent, params)?;
                let one = front_of(app, sent, false, &who.scope).await?.unwrap_or_else(|| crate::front::Expanded::of_text(sent.to_string()));
                query(app, &one, how, who.files, &who.scope, takes).await
            }).await,
        }
    }));
    Ok(Some(read.await?))
}

/// Phase 0 (ADR-036 §6): `sql` as a key lookup, answered with no planning, the same at every door and for every caller
/// (`point_first`, `point_in_txn`, `query`, `routines::one`): recognized here, read by `Lookup::rows`. In a transaction,
/// the row as it has it (`txn::lookup_rows`; a failed one's statements are SQL's, which refuses them); outside one, the lake's
/// newest. Its key's parameters are `params` (`Point::sought`). Of what `scope` may read (`serve::point`). None: SQL
/// answers it. `sql`'s names are as the session's search path places them: a caller that hasn't placed them asks only
/// with no path set (`point_first`).
pub(crate) async fn lookup(lake: &crate::store::Lake, sql: &str, params: &HashMap<String, serde_json::Value>, scope: &crate::rights::Scope) -> Result<Option<Lookup>> {
    let sql = sql.trim().trim_end_matches(';');
    if temp::mentioned(sql) || crate::query::sent() {
        return Ok(None); // (a request's own tables, `query::SENT`, come before the lake's: SQL reads them; `routines::one` can't see the request)
    }
    if crate::txn::open() {
        if crate::txn::gate(lake, sql).is_err() {
            return Ok(None);
        }
        return Ok(crate::txn::lookup_key(lake, sql, params, scope).await?.map(|(point, keys, checks)| Lookup { point, by: By::Txn(keys, checks) }).filter(|l| l.uncut(scope) && !l.planned_sooner(lake)));
    }
    let Some(point) = crate::serve::point(lake, sql, scope).await? else { return Ok(None) };
    if point.unsure() && crate::set::any() {
        return Ok(None); // (the session may sort NULLs its own way: SQL sorts them)
    }
    let Some(sought) = point.sought(params) else { return Ok(None) };
    Ok(Some(Lookup { point, by: By::Lake(sought) }).filter(|l| l.uncut(scope) && !l.planned_sooner(lake)))
}

/// A key lookup phase 0 recognized (`lookup`).
pub(crate) struct Lookup {
    pub point: Arc<crate::serve::Point>,
    by: By,
}

/// Where its rows are read from.
enum By {
    /// Outside a transaction: the lake's newest rows of these keys (`Point::rows`).
    Lake(crate::serve::Sought),
    /// In one: the keys as text and what else their rows are to meet, read as the transaction has them (`txn::lookup_rows`).
    Txn(Vec<Vec<String>>, Vec<crate::serve::Check>),
}

impl Lookup {
    /// Its rows there are, as its point's columns. None: SQL answers it after all (in a transaction, a row changed since its
    /// snapshot).
    pub(crate) async fn rows(&self, lake: &crate::store::Lake) -> Result<Option<RecordBatch>> {
        crate::history::looked_up(&self.point.uses, crate::txn::snapshot().unwrap_or_else(|| lake.visible()));
        match &self.by {
            By::Lake(sought) => self.point.rows(lake, sought).await.map(Some),
            By::Txn(keys, checks) => crate::txn::lookup_rows(lake, &self.point, keys, checks).await,
        }
    }

    /// Does `MAX_ROWS` leave its answer whole? One row always; several where `scope` has none (SQL's answer is cut).
    fn uncut(&self, scope: &crate::rights::Scope) -> bool { self.keys() <= 1 || scope.max_rows().is_none() }

    /// Is it a list that a plan answers sooner (`serve::planned_sooner`)?
    fn planned_sooner(&self, lake: &crate::store::Lake) -> bool { crate::serve::planned_sooner(lake, &self.point.meta, self.keys()) }

    fn keys(&self) -> usize {
        match &self.by {
            By::Lake(sought) => sought.keys.len(),
            By::Txn(keys, _) => keys.len(),
        }
    }
}

/// `name`'s current row of one key, for serving reads (HTTP's `GET /lookup/{table}/{key}`), as `SELECT … WHERE key = …`
/// answers it for `scope`: `key` is the key's values, comma-separated, in its columns' order (so a text value holding a comma
/// can't be asked for), each read as its column's type (`serve::typed`: a quote, a date or a decimal is a value like any
/// other; one its type can't read is refused, 22P02). `who` needs SELECT on the whole row. An upsert table's row is read with no SQL (`serve::lookup`); any other
/// table's rows of the key (a filter of typed values, never text) are combined as every read combines them, on one thread.
/// Its columns as `SELECT *` shows them. No rows: no such key.
pub async fn key_row(lake: &crate::store::Lake, name: &str, key: &str, who: &crate::auth::Principal) -> Result<Vec<RecordBatch>> {
    crate::query::again(|| key_row_once(lake, name, key, who)).await
}

/// `key_row`, refused (40001) where the table is replaced as it is read.
async fn key_row_once(lake: &crate::store::Lake, name: &str, key: &str, who: &crate::auth::Principal) -> Result<Vec<RecordBatch>> {
    use datafusion::prelude::{lit, Expr};
    let scope = &who.scope;
    crate::rights::may_via(who, crate::rights::Action::SelectAll, crate::rights::Object::Table(name), crate::rights::Via::Sql)?; // (a user's: the whole row. One row, an answer MAX_ROWS never cuts: asked as SQL, `rights::uncut`)
    let meta = lake.table_meta(name).await?;
    anyhow::ensure!(!meta.key.is_empty(), crate::codes::coded("42809", format!("{name} has no key: use /sql")));
    let parts: Vec<String> = key.split(',').map(str::to_string).collect();
    if parts.len() != meta.key.len() {
        // (invalid_parameter_value: a key of too few parts once read every row with the parts it had)
        return Err(crate::codes::coded("22023", format!("the key of {name} has {} parts, comma-separated in its columns' order ({}): {key:?} has {}", meta.key.len(), meta.key.join(", "), parts.len())));
    }
    // (each part as its key column holds it: a uuid or a jsonb key spelled as the table stores it, `serve::spelled`)
    let spelled = |(v, c): (String, &String)| crate::serve::spelled(&meta, c, v).ok_or_else(|| crate::codes::coded("22P02", format!("key column {c}: invalid input syntax for type json")));
    let parts = parts.into_iter().zip(&meta.key).map(spelled).collect::<Result<Vec<String>>>()?;
    // (SQL's order, for a table that moved a column: as `SELECT *` lists them; each column marked as its type)
    let in_order = |b: RecordBatch| -> Result<RecordBatch> { meta.marked(meta.in_sql_order(&b)?) };
    if meta.merge.is_empty() && meta.ttl.is_none() && meta.order.is_none() {
        let shown = crate::answer::schema_of(meta.columns().filter(|(c, _)| *c != "_deleted"))?; // (as `SELECT *` shows it)
        let row = crate::serve::lookup(lake, name, &meta, &parts).await?.map(|r| crate::query::conform(&r, &shown)).transpose()?; // (by name: a row from before an ADD COLUMN lacks it)
        let row = row.map(|r| meta.to_logical(&r).and_then(in_order)).transpose()?;
        if row.is_some() || !crate::serve::spelled_otherwise(&meta, &parts) {
            return Ok(row.into_iter().collect());
        }
    }
    let on = meta.key.iter().zip(crate::serve::typed(&meta, &parts)?).map(|(c, v)| Expr::Column(datafusion::common::Column::from_name(c)).eq(lit(v))).reduce(Expr::and).expect("(a key has a column)");
    let ctx = lake.session_with(1);
    ctx.register_table("__key", crate::query::raw(lake, &ctx, name, &meta, None, false, scope).await?.filter(on)?.into_view())?;
    let named = |c: &str| datafusion::sql::sqlparser::ast::Ident::with_quote('"', c).to_string();
    let sql = match meta.merge.is_empty() {
        // Upsert table: the newest version of the key wins (no window over the whole table).
        true => {
            let (cols, newest) = (meta.columns().map(|(c, _)| named(c)).collect::<Vec<_>>().join(", "), meta.order.as_deref().map(|o| format!("{} DESC NULLS LAST, ", named(o))).unwrap_or_default());
            format!("SELECT * FROM (SELECT {cols} FROM __key ORDER BY {newest}\"_ord\" DESC LIMIT 1){}", crate::query::live(&meta))
        }
        // Merge table: the key's partial rows, combined as every read combines them (markers, `_reset`, too).
        false => crate::query::latest_sql(&meta, "__key", false, false),
    };
    let shown = |b: &RecordBatch| b.project(&(0..b.num_columns()).filter(|&i| b.schema().field(i).name() != "_deleted").collect::<Vec<_>>());
    let batches = ctx.sql(&sql).await?.collect().await?.iter().map(|b| meta.to_logical(&shown(b)?).and_then(in_order)).collect::<Result<Vec<_>>>()?;
    Ok(batches)
}

/// A plain query's text as sent, and the statement it runs as (its `$name`s and macros expanded, `vars::bound` and
/// `expand`): the pair when `sql` is one plain statement (`single_statement`, `plain_statement`); None for a script, a
/// change or a write, which `run` runs whole. Flight plans a query from the second half without running it.
pub(crate) async fn plain_of(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<Option<(String, crate::front::Expanded)>> {
    let Some(sent) = single_statement(sql) else { return Ok(None) };
    let Some(one) = front_of(app, &sent, false, scope).await? else { return Ok(None) };
    let plain = plain_statement(&one.text);
    crate::query::mark("classified");
    Ok(plain.then_some((sent, one)))
}

/// `sent`, one statement (`single_statement`), as it runs: its `$name`s bound to the session's variables (`vars::bound`;
/// `typed`: the request's, which its plan binds, `typed_params`, so none here) and its front expanded
/// (`routines::expand_front`), with where its places stand in `sent` (E1). None: an installed
/// extension's statement, which `routines::one` carries out (never a query to plan).
async fn front_of(app: &App, sent: &str, typed: bool, scope: &crate::rights::Scope) -> Result<Option<crate::front::Expanded>> {
    if crate::statements::claimed(&app.lake, sent).await? {
        return Ok(None);
    }
    crate::query::mark("one statement");
    let bound = match typed {
        true => Cow::Borrowed(sent),
        false => crate::vars::bound(sent)?,
    };
    let mut one = routines::expand_front(&app.lake, &bound, scope).await?; // (`$name`: the session's variables)
    one.sent = one.sent.and(crate::codes::Places::of(&bound, sent)); // (a variable's value in its place: a place in the text is no longer the caller's)
    crate::query::mark("front");
    Ok(Some(one))
}

/// What a statement's answer will be, found without running it (Flight's `describe`, the Postgres door's `described_here`).
pub enum Described {
    /// A query: the columns of its rows, planned for the caller.
    Rows(datafusion::arrow::datatypes::SchemaRef),
    /// A query as it runs, its front expanded, for the Postgres door to plan as it plans any (`described_here`).
    Query(String),
    /// The columns of the rows it answers, known before it runs, though only running it answers them: a write's with
    /// RETURNING, a WITH's that writes and returns rows (the Postgres door's, `described_here`).
    Said(datafusion::arrow::datatypes::SchemaRef),
    /// A cursor's statement (the Postgres door's): FETCH's columns, its cursor's, which a DECLARE may change; none for DECLARE,
    /// MOVE and CLOSE.
    Cursor(Option<datafusion::arrow::datatypes::SchemaRef>),
    /// A write sent as a query (DB-API's `execute`): its answer is the count it wrote, once it has run.
    Count,
    /// It answers no rows (the Postgres door's): a transaction's or a session's word, SET, a variable's change, REFRESH,
    /// CHECKPOINT, a text of only comments.
    Nothing,
    /// Known only by running it: a CALL or DO, a script, several statements (and, for Flight, a write with RETURNING and
    /// everything above but a query and a write). The Postgres door's Describe says it answers none, and its Execute
    /// keeps to that (`pg::unsent`).
    Runs,
}

/// What `sql`'s answer will be, without running it, as `scope` would be answered: Flight's GetFlightInfo asks it. Phase 1
/// (the session's language), then for one plain statement the front and its class (`plain_of`) and its plan, refused as its
/// run would be; nothing runs, and nothing is audited. It is read as a statement of its own (`context::scope`), as `run`
/// reads one: what the front makes for its plan is kept there, so a `pondra.diff_steps` call is planned, not counted (11-30
/// audit M5). `given`: a prepared statement's values for its `$name`s, bound into its text as the script runner binds them,
/// so a value in a select list or a LIMIT is described as it runs, and one missing is refused in the words its run says
/// (`routines::unbound`). None: a statement sent alone. Anything but a query or a write is `Runs`, its columns not worked
/// out.
pub async fn describe(app: &App, sql: &str, given: Option<&HashMap<String, serde_json::Value>>, scope: &crate::rights::Scope) -> Result<Described> {
    crate::context::scope(crate::authored::door(sql, describe_in(app, sql, given, scope))).await // (as sent: a refusal names a column it names itself)
}

async fn describe_in(app: &App, sql: &str, given: Option<&HashMap<String, serde_json::Value>>, scope: &crate::rights::Scope) -> Result<Described> {
    let read = as_pondra(sql, scope)?;
    let read = match crate::clauses::read(&app.lake, &read, None).await? {
        Some(clauses) => Cow::Owned(clauses), // (a clause read into Pondra's SQL: the columns are its statement's, as its run has them)
        None => read,
    };
    let read = match given {
        None => read,
        Some(given) => Cow::Owned(routines::bind(&read, &crate::vars::values(given))?),
    };
    if routines::runs_procedure(&read) || crate::returning::of(&read).is_some() {
        return Ok(Described::Runs);
    }
    match crate::write::parse(&read) {
        Some(crate::write::Stmt::Refused(code, why)) => return Err(crate::codes::coded(code, why)), // (refused in its own words, as its run is: 11-30 audit L11)
        Some(_) => return Ok(Described::Count),
        None => {}
    }
    Ok(match plain_of(app, &read, scope).await? {
        Some((_, one)) => {
            let schema = crate::with_writes::planned(app, &one.text, scope).await?;
            Described::Rows(match one.headings() { Some(h) => h.of_schema(schema), None => schema }) // (headed as its run's rows are)
        }
        None => Described::Runs,
    })
}

/// The Postgres door's Describe of `read`, read as `run` reads it: its text in the session's language already (phase 1 at
/// its Parse), its Bind's values, or NULL, written in for its `$i`s. Classed in the order `routines::one_of` runs a statement
/// (a cursor's, a script, one that answers no rows, one that runs code; several statements refused, as Postgres refuses
/// them in a prepared statement), then its front expanded, as its run's is: a writing WITH's
/// or a RETURNING's columns, a write, or a query for the door to plan (`Query`). A write's refusal is its Execute's, which
/// fails its transaction, as its run's does. In its caller's context (its prepared statement's, `context::carried`), so the
/// Execute after it finds the parses it made.
#[cfg(feature = "doors")]
pub(crate) async fn described_here(app: &App, read: &str, scope: &crate::rights::Scope) -> Result<Described> {
    if let Some(cmd) = crate::cursors::of(read) {
        return Ok(Described::Cursor(crate::cursors::columns(&cmd?)?));
    }
    if crate::script::is(read) {
        return Ok(Described::Runs); // (before the words below: a block may begin with BEGIN)
    }
    if crate::text::control(read).is_some() || crate::set::is(read) || crate::vars::change(read).is_some() || crate::rerun::refresh_of(read).is_some() || crate::write::checkpoint(read) {
        return Ok(Described::Nothing);
    }
    if routines::runs_procedure(read) {
        return Ok(Described::Runs);
    }
    match routines::split(read).len() {
        0 => return Ok(Described::Nothing), // (only comments or blanks: Postgres's NoData, then its EmptyQueryResponse)
        1 => {}
        _ => return Err(crate::codes::coded("42601", "cannot insert multiple commands into a prepared statement")), // (Postgres's words)
    }
    let Some(one) = front_of(app, read, false, scope).await? else { return Ok(Described::Runs) }; // (an extension's statement)
    if let Some(w) = crate::with_writes::of(&one.text) {
        return Ok(match crate::with_writes::columns(app, &w?, scope).await? {
            Some(schema) => Described::Said(schema),
            None => Described::Count, // (a write with no RETURNING answers no columns)
        });
    }
    if let Some(r) = crate::returning::of(&one.text) {
        return Ok(Described::Said(crate::returning::columns(app, &r, scope).await?));
    }
    if crate::write::parse(&one.text).is_some() {
        return Ok(Described::Count); // (refused or not)
    }
    Ok(match plain_statement(&one.text) {
        true => Described::Query(one.text),
        false => Described::Runs,
    })
}

/// Can the run of `read`, a statement no parser takes as it was sent, only refuse it as that: a query or a write of rows whose
/// front, expanded, no parser takes either? The Postgres door asks it of a Query's statements before the first one runs
/// (`pg::Backend::read_ahead`). False for one that is read some way of its own, which `described_here` tells apart.
#[cfg(feature = "doors")]
pub(crate) async fn unreadable(app: &App, read: &str, scope: &crate::rights::Scope) -> bool {
    let left = match writes_rows(read) {
        true => front_of(app, read, false, scope).await.map(|one| one.map(|one| one.text).filter(|text| crate::write::parse(text).is_none() && crate::returning::of(text).is_none())),
        false => described_here(app, read, scope).await.map(|d| if let Described::Query(text) = d { Some(text) } else { None }),
    };
    match left {
        Ok(text) => text.is_some_and(|text| crate::sys::planned(&text).map_or(true, |text| crate::parsed::refuses(&text))),
        Err(e) => crate::codes::of(&e) == "42601",
    }
}

/// Changes data, the lake or a transaction (INSERT, CREATE, CALL, EXECUTE TASK, CHECKPOINT, BEGIN…) in any of `sql`'s
/// statements: anything but a query, or a setting or variable of the session's own, and a query that moves a sequence
/// (`nextval`, `setval`) or takes an advisory lock. A read door (MCP's query tool, a Flight ticket) refuses it by name, as Postgres's read-only
/// transaction does. (What it takes is listed, not what it refuses, so a statement kind added later is refused until it
/// is called a read.)
pub(crate) fn is_write(sql: &str) -> bool {
    routines::split(sql).iter().any(|one| {
        let one = &*crate::text::uncommented(one);
        crate::seq::calls(one) || crate::advisory::calls(one) || !(plain_statement(one) || crate::set::is(one) || crate::vars::change(one).is_some() || crate::cursors::of(one).is_some())
    })
}

/// `is_write`, or an EXECUTE of a statement this session prepared that is one (`set::executed`, which reads one statement, so
/// each is asked by itself).
pub(crate) fn writes(sql: &str) -> bool {
    routines::split(sql).iter().any(|one| is_write(one) || crate::set::executed(one).is_some_and(|run| is_write(&run)))
}

/// Does `sql` move a sequence (`nextval`, `setval`: `seq::calls`) or take an advisory lock? Such a query is a write (`is_write`):
/// a read door that answers a query from its plan alone, without running it (Flight's info for a JSON ticket), asks this first.
#[cfg(feature = "doors")]
pub fn moves_sequence(sql: &str) -> bool { crate::seq::calls(sql) || crate::advisory::calls(sql) }

/// The refusal a statement of `sql` gets at every door that runs it, if one is refused by its words (`write::parse`'s
/// `Refused`, as `routines::one_of` raises it: its code and its words). A read-only door asks it of a text `is_write`
/// says writes, so EXPORT DATABASE or ALTER TOKEN answers why it is refused, not "use the write tool" (25006).
pub(crate) fn refused(sql: &str) -> Option<anyhow::Error> {
    routines::split(sql).iter().find_map(|one| match crate::write::parse(one) {
        Some(crate::write::Stmt::Refused(code, why)) => Some(crate::codes::coded(code, why)),
        _ => None,
    })
}

/// Changes the session it runs in, in any of `sql`'s statements: a setting (SET, RESET, USE, DISCARD, PREPARE…), a
/// `$name`'s value or a cursor's statement. `is_write` lets each through, as a read door runs them in its own session; a
/// statement's query (an extension's `request@1`) runs in its caller's, so it refuses them too (audit 12-08 L1's review).
#[cfg(feature = "wasm-host")]
pub(crate) fn changes_session(sql: &str) -> bool {
    routines::split(sql).iter().any(|one| crate::set::is(one) || crate::vars::change(one).is_some() || crate::cursors::of(one).is_some())
}

/// Step 2's inside, on a statement already expanded (`run` makes it, inside `audit::statement`, or in a transaction inside
/// `routines::guarded`; the Postgres door's COPY TO, inside `pg::Backend::guarded`): the key lookup, the remembered answer
/// or the run, on the front's `Expanded` (its text is the key and what is audited).
pub(crate) async fn query(app: &App, front: &crate::front::Expanded, how: &How<'_>, files: bool, scope: &crate::rights::Scope, takes: Takes<'_>) -> Result<Option<crate::answer::Answer>> {
    query_bound(app, front, &[], how, files, scope, takes).await
}

/// `query`, its placeholders bound to `params` in its plan (`App::query_front`); with any, remembered under its text and its
/// values (`bound_key`).
async fn query_bound(app: &App, front: &crate::front::Expanded, params: &crate::engine::Params, how: &How<'_>, files: bool, scope: &crate::rights::Scope, takes: Takes<'_>) -> Result<Option<crate::answer::Answer>> {
    let one = front.text.as_str();
    if takes.takes_point() && !crate::temp::mentioned(one) {
        if let Some(l) = lookup(&app.lake, one, &HashMap::new(), scope).await? {
            if let Some(row) = l.rows(&app.lake).await? {
                return Ok(Some(pointed(app, front, scope, takes, row, "a key lookup, as the front wrote it").await?)); // a key lookup: no planning (phase 0)
            }
        }
    }
    // (the Postgres door's rows, `KeptRows`, past `query::stream_bytes`, go to `told` as the plan makes them: each waits
    // for the client as long as an idle session lives, so a portal suspended between Executes holds its answer until then)
    let _armed = matches!(takes, Takes::KeptRows).then(|| crate::query::arm_rows(|| crate::env::secs("PONDRA_SESSION_IDLE_SECS")));
    // The program that started the node (`files`) has its answers remembered apart, run with its
    // rights: a file here it reads is named in the statement as expanded, or in a view it reads, and
    // so never remembered.
    let remembered = match takes.kept_as() {
        // (a cut answer says so each time it is asked: `answer::cut`; a transaction reads its own writes, its snapshot, and in
        // Postgres's catalog its own state)
        Some(_) if scope.max_rows().is_some() || !crate::txn::reads_as_anyone() || (crate::txn::open() && crate::app::postgres_catalog(one)) => None,
        Some(kept) => match bound_key(params) {
            Some(values) => app.remembers(one, scope).await.map(|version| (kept, version, values)),
            None => None,
        },
        None => None,
    };
    let Some((kept, version, values)) = remembered else {
        crate::query::mark("answer kept?");
        let takes = match takes { Takes::KeptRows => Takes::Rows, takes => takes }; // (rows no cache keeps: never encoded)
        return Ok(run_once(app, how, front, params, files, scope, takes).await?.1);
    };
    // (a user granted some tables: kept under what it may read, `Scope::key`, so an answer made under other grants is never its)
    // (and under its headings where the front wrote its text: `Headings::key`)
    let headed = front.headings.as_ref().map(|h| h.key()).unwrap_or_default();
    let key = format!("{kept}|{}|{}|{}|{values}{headed}{one}", how.spread.unwrap_or(""), if files { "owner" } else { "" }, scope.key());
    let stale = how.stale.filter(|_| how.after.is_none()); // (read-your-writes wins)
    Ok(match app.remembered(key, one, version, stale, scope, || run_once(app, how, front, params, files, scope, takes)).await? {
        Kept::Bytes(kept) => Some(takes.kept(kept)?),
        Kept::Own(answer) => answer,
    })
}

/// The values a query is bound with (`typed_params`) as its remembered answer's key holds them, ahead of its text: each
/// `$"name"="value"|`, by name, the value with its type (`ScalarValue`'s Debug: `$1 = 1` and `$1 = '1'` are two answers),
/// that Debug quoted again, so no string value can spell another value set's key. No values: nothing, so a text with no
/// values keeps the key it had. None for a nested value (a list, a struct, a map), whose Debug prints its array cut in
/// the middle past 20 items, so two could share a key: no remembered answer then. (`routines::typed` binds none typed
/// today: a list goes into the text.) None too past `KEY_VALUES` bytes: a run over long values isn't what a dashboard
/// repeats, and each key is held beside its answer (`Results::put` counts it) and in the flights' map.
fn bound_key(params: &crate::engine::Params) -> Option<String> {
    use datafusion::scalar::ScalarValue;
    if params.iter().any(|(_, v)| v.data_type().is_nested()) {
        return None;
    }
    let mut bound: Vec<&(String, ScalarValue)> = params.iter().collect();
    bound.order_by(|a, b| a.0.cmp(&b.0));
    let key: String = bound.iter().map(|(name, value)| format!("${name:?}={:?}|", format!("{value:?}"))).collect();
    (key.len() <= KEY_VALUES).then_some(key)
}

/// The most bytes a remembered answer's key holds of the values it was bound with (`bound_key`).
const KEY_VALUES: usize = 4 << 10;

/// No columns: the schema of an answer that comes as bytes written whole, which carry their own.
fn empty() -> datafusion::arrow::datatypes::SchemaRef { Arc::new(datafusion::arrow::datatypes::Schema::empty()) }

/// One run of the query, as `remembered` runs it for everyone asking at the same moment: the answer as its door takes
/// it (inside the statement's audit), with the bytes to keep when it has them; None when the plan already handed the
/// answer to the door.
async fn run_once(app: &App, how: &How<'_>, front: &crate::front::Expanded, params: &crate::engine::Params, files: bool, scope: &crate::rights::Scope, takes: Takes<'_>) -> Result<(Option<Bytes>, Option<crate::answer::Answer>)> {
    let batches = if let Some(rows) = unplanned(&app.lake, &front.text, params, scope).await? {
        crate::metrics::add(&app.lake.node.metrics.begun, 1);
        // (its text's own headings, unless the front wrote that text otherwise: then those of the one that was sent)
        match &front.headings { Some(h) => h.on(vec![rows]), None => vec![rows] }
    } else {
        // (an answer in a format that streams may be sent to the door from its plan, `query::collect_or_send`; an
        // EXPLAIN's is collected)
        let _armed = takes.pieces().filter(|_| !crate::explain::asked(&front.text)).map(crate::query::arm);
        crate::app::answering(front.headings(), async {
            match files {
                true => {
                    // (a file here: this node only; planned from its tree, rewritten as `query_front` rewrites it, but with
                    // no second try without the system-column rewrite when the plan fails with an `excluded` error, as
                    // `query_front` makes one: there is none here)
                    let planned = crate::sys::planned_front(front, true)?;
                    app.query_as(&planned.text, planned.tree.as_ref(), Some("0"), true, scope).await
                }
                false => app.query_front(front, params, how.spread, scope).await, // (phase 6, step 8)
            }
        })
        .await?
    };
    if crate::query::handed().is_some() {
        return Ok((None, None)); // (its answer went to the door in pieces as its plan made them)
    }
    let batches = match takes.names_types() || (how.types && matches!(takes, Takes::Rows)) {
        true => stamp(app, front, scope, batches).await,
        false => batches,
    };
    let (keep, answer) = match takes {
        // (rows, kept as HTTP's Arrow answer's bytes, which the two share; none past what the cache keeps: `big`)
        Takes::KeptRows => ((!big(&batches)).then(|| crate::answer::render(&batches, Some("arrow"), &|_| None)).transpose()?, crate::answer::Answer::rows(batches)),
        takes => written(batches, takes, &app.lake, scope)?,
    };
    crate::query::mark("answer rendered");
    Ok((keep, Some(answer)))
}

/// `batches` with the column types the statement's tree gives marked on them (`Stamps`: the Postgres door's trace,
/// no second parse), for a header that names them (`Takes::names_types`, MCP's rows: `How::types`), so a declared uuid or
/// json column is named so at every door. Metadata only: the same arrays. A kept typed answer's later pages
/// (`pages::keep`) and the remembered bytes say the same.
async fn stamp(app: &App, front: &crate::front::Expanded, scope: &crate::rights::Scope, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    // (the front's tree, or the parse the statement's plan made of its text (`context::already`); rows found with no plan
    // had none, so one is made)
    let parsed = front.tree.clone().or_else(|| crate::context::already(&front.text)).unwrap_or_else(|| crate::parsed::shared(&front.text));
    let (Some(first), Ok(tree)) = (batches.first(), parsed.as_ref()) else { return batches };
    let [stmt] = tree.as_slice() else { return batches };
    let mut schema = first.schema();
    for stamp in crate::registry::get().find::<Stamps>().map_or(&[][..], |s| &s.0[..]) {
        schema = stamp(&app.lake, stmt, &front.text, scope, &schema).await;
    }
    if Arc::ptr_eq(&schema, first.schema_ref()) {
        return batches; // (nothing marked: no text column, or none traced to a type)
    }
    batches.into_iter().map(|b| b.clone().with_schema(schema.clone()).unwrap_or(b)).collect()
}

/// What marks an answer's columns with the types its statement gives them (`stamp`), each added to the registry by what
/// traces them (the postgres extension's: `pg_types::stamp`), so the statement path names no door's code. None: a header
/// names Arrow's types alone.
#[derive(Default)]
pub struct Stamps(Vec<Stamp>);

/// One of `Stamps`: the answer's schema, its columns marked where the statement `stmt` (as written, `text`, asked by `scope`)
/// types them, or the same schema when it marks none.
pub type Stamp = for<'a> fn(&'a crate::store::Lake, &'a datafusion::sql::sqlparser::ast::Statement, &'a str, &'a crate::rights::Scope, &'a datafusion::arrow::datatypes::SchemaRef) -> futures::future::BoxFuture<'a, datafusion::arrow::datatypes::SchemaRef>;

impl Stamps {
    pub fn add(&mut self, stamp: Stamp) { self.0.push(stamp); }
}

impl crate::registry::Section for Stamps {
    const NAME: &'static str = "stamps";
}

/// Rows as their door takes them, by one rule for every door that asks for a format (HTTP's `?format=`, the console's
/// typed page, Flight's Arrow): a typed answer's first page as many rows as `?rows=` says; past what the results cache
/// keeps (`big`), in pieces for a format that streams (`query::hand_out`), each written as its
/// client reads it, so its first bytes go before the last are written; else written whole (`render`), with the bytes
/// the results cache keeps. A door that takes rows (`Takes::Rows`) gets them as they are. A typed answer's rows are kept
/// for `scope`'s later pages.
fn written(batches: Vec<RecordBatch>, takes: Takes<'_>, lake: &crate::store::Lake, scope: &crate::rights::Scope) -> Result<(Option<Bytes>, crate::answer::Answer)> {
    let Takes::Format { format, rows } = takes else { return Ok((None, crate::answer::Answer::rows(batches))) };
    let schema = batches.first().map(|b| b.schema()).unwrap_or_else(empty);
    let keep = |b: &[RecordBatch]| crate::pages::keep(lake, scope, b); // (a typed answer's rows, kept by its lake for their later pages)
    let body: Bytes = match (format, rows) {
        (Some("typed"), Some(n)) => crate::answer::typed(&batches, n.clamp(1, crate::answer::MOST), &keep)?.into(),
        (format, _) if crate::answer::streams(format) && big(&batches) => return Ok((None, crate::query::hand_out(batches, format, crate::query::take_held(), &lake.node)?)),
        (format, _) => crate::answer::render(&batches, format, &keep)?,
    };
    Ok((Some(body.clone()), crate::answer::Answer::written(format, schema, body)))
}

/// `POST /sql`'s options, as the HTTP door reads them from its query string (`axum`'s `Query`): what each one asks is its comment.
#[derive(serde::Deserialize, Default)]
pub struct SqlParams {
    pub format: Option<String>, // json (default), table (text), arrow (Arrow IPC stream), typed (columns and types, then rows: the console's)
    pub after: Option<u64>,     // read-your-writes: first wait until this node has seen segment `after` (from an ack)
    pub spread: Option<String>, // "1": run across the cluster even for small tables; "0": only here
    pub stale_ms: Option<u64>,  // accept a cached result up to this old (see `Results`)
    pub job: Option<String>,    // writes: a retry with the same job id is applied once
    pub rows: Option<usize>,    // typed: the rows of the first page (the console's rows a page; `SHOWN` if not said)
    pub catalog: Option<String>, // "postgres": Postgres's catalog, as the Postgres port answers it (the DB-API, SQLAlchemy: `pg_catalog`)
}

/// Is this request from whoever started the node here (the shell's or `local()`'s `PONDRA_OWNER_KEY`, a
/// library's host's key: the node's `Auth::owned_by`)? Then its SQL may read files on this machine, as
/// `pondra sql` may (invariant 21: nobody else's).
pub(crate) fn owner(home: &crate::store::Lake, auth: &crate::auth::Auth, headers: &http::HeaderMap) -> bool {
    crate::auth::lent(home, crate::auth::Credential::of_headers(headers).token()).is_some_and(|l| l.1) // (a Python procedure the owner called)
        || headers.get("x-pondra-owner").and_then(|h| h.to_str().ok()).is_some_and(|h| auth.is_owner(h))
}

/// The header a `/sql` answer carries while its session holds temporary tables (`temp::Sessions::holds`): the client keeps to this
/// node meanwhile. Each door adds it (HTTP's `held_session`, a page's `lake_sql`).
pub const HELD_SESSION: (&str, &str) = ("x-pondra-session", "held");

/// The header a client sends once a node told it `HELD_SESSION`, until an answer doesn't: a node that no longer keeps the
/// session (it restarted, or the session went idle) refuses the request (`SESSION_GONE`, 08006). It would run it without the
/// session's transaction, settings and temporary tables: half a transaction committed, a write in another schema.
pub const WAS_HELD: &str = "x-pondra-held";
pub const SESSION_GONE: &str = "this node doesn't hold this connection's session any more (it restarted, or the session sat unused past PONDRA_SESSION_IDLE_SECS): its transaction, temporary tables, settings and variables are gone, and this statement was not run";

/// The mark that the session a request names is answering its client (`txn::Talking`): an HTTP reply holds it until its
/// last byte is written (`server::sql`), so its transaction isn't idle meanwhile.
#[cfg(feature = "doors")]
pub fn talking(home: &crate::store::Lake, headers: &http::HeaderMap, user: &str) -> crate::txn::Talking {
    crate::txn::talking(temp::named(home, temp::of(home, headers, user).ok().flatten()))
}

/// Whether a request that came while the node stops may be taken at all (ADR-079, piece B): a `/sql` one naming a session
/// (`x-pondra-session`) while a transaction of the node's sessions is at work. `server.rs`'s `guard` asks it before the
/// sign-in, and `stop_takes` after.
#[cfg(feature = "doors")]
pub fn stop_may_take(home: &crate::store::Lake, path: &str, headers: &http::HeaderMap) -> bool {
    path == "/sql"
        && home.node.drain.stopping()
        && headers.contains_key("x-pondra-session")
        && temp::sessions(home).is_some_and(|at| crate::txn::any_at_work(&at))
}

/// Takes a `/sql` request of a stopping node if its session's transaction is at work (`txn::taken_in_stop`), the session's
/// talking mark taken first: `/sql` marks its session only inside the handler, after the body is read, and in that gap the
/// sweep could roll the transaction back, so the statement would autocommit. Both are held until the answer is written
/// (`server.rs`). None: refused, and the session's transaction is rolled back by `taken_in_stop` when it was not taken.
#[cfg(feature = "doors")]
pub fn stop_takes(home: &crate::store::Lake, headers: &http::HeaderMap, user: &str) -> Option<(crate::node_state::Busy, crate::txn::Talking)> {
    let s = temp::of(home, headers, user).ok().flatten()?;
    let talking = crate::txn::talking(temp::named(home, Some(s.clone())));
    let at = temp::sessions(home)?;
    let busy = crate::txn::taken_in_stop(&home.node.drain, &at, &s)?;
    Some((busy, talking))
}

/// What a node says to every request but the cluster's own while it leads but can't reach the bucket
/// (`members::CUT_OFF_SAYS`, 57P03): it can't commit, and another node leads in a moment. A door that turns requests away
/// before they run says it (HTTP's `guard`).
#[cfg(feature = "doors")]
pub use crate::members::CUT_OFF_SAYS;

/// What a node that just started says while it still catches up with its leader (`store::CATCHING_UP`, 57P03): its catalog
/// may not hold its leader's users yet, so a caller it can't sign in isn't let in as an open node's (HTTP's `guard`).
#[cfg(feature = "doors")]
pub use crate::store::CATCHING_UP;

/// A statement the node stopped for memory fails its session's transaction, as an error does (`txn::failed`): the session is
/// found as `sql` finds it, for the caller that asked. Each door that stops one calls it (HTTP's `guard`, a page's `lake_sql`).
pub fn failed_for_memory(who: crate::auth::Principal, headers: &http::HeaderMap, lake: &crate::store::Lake) {
    if let Some(s) = crate::temp::of(lake, headers, &who.name).ok().flatten() {
        Session { name: s, at: temp::sessions(lake) }.failed(crate::oom::OOM);
    }
}

/// A client's session on this node, as a door names it on its wire (`/live`'s `x-pondra-session`, a Flight SQL transaction's
/// id, MCP's `Mcp-Session-Id`): its temporary tables, views, settings and open transaction, which the node keeps while the
/// session is used (`temp::reap` ends an idle one, its transaction rolled back). It is its user's: another user naming the
/// same id has a session of its own. A door asks the session these things, and runs a statement in it (`in_session`).
#[derive(Clone)]
pub struct Session {
    name: String,
    at: Option<Arc<temp::Sessions>>, // (the node's sessions: none only in a build that keeps none)
}

impl Session {
    /// The session `id` names for `user`, on this node.
    pub fn of(app: &App, user: &str, id: &str) -> Session { Session { name: temp::id(user, id), at: temp::sessions(&app.lake) } }

    /// Its name on this node (its user's and its id: `temp::id`), which what the session keeps beside its tables is kept
    /// under (its Python's variables: HTTP's `/sessions/{id}/python`).
    #[cfg(feature = "doors")]
    pub fn name(&self) -> &str { &self.name }

    /// The session a request's headers name for `user` (`x-pondra-session`, or that of the caller whose procedure sent it),
    /// if any. A name that isn't one is refused, saying what one is (22023): never ignored, which would run the request in no session.
    pub fn of_headers(app: &App, headers: &http::HeaderMap, user: &str) -> Result<Option<Session>> {
        Ok(temp::of(&app.lake, headers, user)?.map(|name| Session { name, at: temp::sessions(&app.lake) }))
    }

    /// The session the current work runs in (`in_session`), if any.
    pub fn current() -> Option<Session> { temp::here().map(|n| Session { name: n.name, at: Some(n.at) }) }

    /// Kept from now: until it is ended (`end`) or idle too long (`temp::reap`).
    pub fn open(&self) -> Result<()> { self.at.as_ref().map_or(Ok(()), |at| at.with(&self.name, false, |_| Ok(()))) }

    /// Is it kept here: opened, used within the idle time, and not ended?
    pub fn live(&self) -> bool { self.at.as_ref().is_some_and(|at| at.live(&self.name)) }

    /// It was used now: its idle time starts again.
    pub fn touch(&self) {
        if let Some(at) = &self.at {
            at.touch(&self.name);
        }
    }

    /// Ends it: its transaction rolled back, its temporary tables gone. False when it wasn't kept here.
    pub fn end(&self) -> bool { self.at.as_ref().is_some_and(|at| at.end(&self.name)) }

    /// Has it a transaction open (begun, not yet ended)?
    pub fn in_transaction(&self) -> bool { self.at.as_ref().is_some_and(|at| crate::txn::held(at, &self.name)) }

    /// The mark that it is answering its client (`txn::Talking`), for as long as the mark is held: a Flight answer's stream
    /// holds it (`flight::answered`), as an HTTP reply holds `talking`'s.
    #[cfg(feature = "doors")]
    pub fn talking(&self) -> crate::txn::Talking { crate::txn::talking(self.at.clone().map(|at| temp::Named::new(self.name.clone(), at))) }

    /// How many times its temporary tables, views and settings have changed (0 for one that holds none): a query that reads
    /// them may answer otherwise once this moves.
    pub fn version(&self) -> u64 { self.at.as_ref().map_or(0, |at| at.version(Some(&self.name))) }

    /// A statement of its stopped (the node stopped it for memory, or it panicked): its open transaction fails, as an
    /// error's does (`txn::failed`), and takes nothing more but a rollback.
    pub fn failed(&self, why: &str) {
        if let Some(n) = self.named() {
            temp::SESSION.sync_scope(Some(n), || crate::txn::failed(why));
        }
    }

    /// Begins its transaction as a protocol's own action (Flight SQL's BeginTransaction): BEGIN, COMMIT and ROLLBACK sent
    /// as SQL in it are then refused (`no_sql_transaction`).
    pub async fn begin(&self, app: &App) -> Result<()> { in_session(Some(self.clone()), crate::txn::protocol(app, "BEGIN")).await.map(|_| ()) }

    fn named(&self) -> Option<temp::Named> { Some(temp::Named::new(self.name.clone(), self.at.clone()?)) }
}

/// Ends the current session's transaction as a protocol's own action (Flight SQL's EndTransaction): `word` is COMMIT or
/// ROLLBACK, run in the session (`in_session`). Says how it ended: a failed transaction's COMMIT rolls back (ROLLBACK).
pub async fn end_transaction(app: &App, word: &str) -> Result<&'static str> { crate::txn::protocol(app, word).await.map(|(tag, _)| tag) }

/// Refuses transaction control sent as SQL (BEGIN, COMMIT, ROLLBACK, SAVEPOINT, in any statement of the text) to a door
/// whose transactions are its protocol's own actions (Flight SQL's): `SELECT 1; COMMIT` would commit (0A000).
pub fn no_sql_transaction(sql: &str) -> Result<()> {
    match routines::split(sql).iter().any(|one| crate::text::control(one).is_some()) {
        true => Err(crate::codes::coded("0A000", crate::txn::PROTOCOL_OWN)),
        false => Ok(()),
    }
}

/// Is `sql` one statement, and that one transaction control (BEGIN, COMMIT, ROLLBACK, SAVEPOINT, …)? A door with no
/// session to hold a transaction refuses it by name (MCP's write tool sent with no `Mcp-Session-Id`); several statements
/// (BEGIN; …; COMMIT) run as one script, in a session of their own (`run`), so they are a transaction.
#[cfg(feature = "doors")]
pub fn lone_transaction(sql: &str) -> bool { routines::split(sql).len() == 1 && crate::text::control(sql).is_some() }

/// This lake's stored procedures, each by name with its parameters, language and body (`routines::listed`'s of kind
/// PROCEDURE, in its order): what a door offers to be called with CALL (MCP's tools, ADR-023).
#[cfg(feature = "doors")]
pub async fn procedures(app: &App) -> Result<Vec<(String, crate::expander::Routine)>> {
    Ok(routines::listed(&app.lake).await?.iter().filter(|(_, r)| r.kind == crate::expander::Kind::Procedure).map(|(n, r)| (n.clone(), r.clone())).collect())
}

/// Every routine of this lake as a door lists them (HTTP's `GET /routines`): each one's name, parameters and result, and its
/// code only to whoever `scope` shows code (a user granted some tables needs the first three to call one, never the body:
/// S27).
#[cfg(feature = "doors")]
pub async fn routines_shown(app: &App, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    let all = routines::listed(&app.lake).await?;
    if scope.shows_code() {
        return Ok(serde_json::json!(*all));
    }
    let mut hidden = (*all).clone();
    for r in hidden.values_mut() {
        r.body.clear();
    }
    Ok(serde_json::json!(hidden))
}

/// The CALL of procedure `name` (as `procedures` names it) with `args`, a JSON object of its arguments by parameter name,
/// each written as SQL (`routines::literal`: JSON's strings, numbers, booleans, null and lists as literals, `{"sql": "…"}`
/// as the expression it is): Pondra's SQL, which a door runs with `run_rows` (MCP's procedure tools). A name and a string are
/// an agent's words, whatever they hold: each is written so that it reads back as itself, never as more of the CALL.
#[cfg(feature = "doors")]
pub fn call_sql(name: &str, args: &serde_json::Value) -> Result<String> {
    let given = args.as_object().into_iter().flatten().map(|(k, v)| Ok(format!("{} => {}", crate::measure_query::ident(k), crate::text::print(&routines::literal(v)?)))).collect::<Result<Vec<_>>>()?;
    Ok(format!("CALL {name}({})", given.join(", ")))
}

/// The folder under `data/` that CREATE TABLE gives a new table `name` in `lake` now: its name's, or a free one beside it
/// (`ddl::free_folder`). Where a door that stages a create tells its engine to write (Iceberg REST's `stage-create`), so the
/// files it writes are where the table's go once it is made.
#[cfg(feature = "doors")]
pub async fn table_folder(lake: &crate::store::Lake, name: &str) -> Result<String> {
    Ok(crate::ddl::free_folder(lake, name).await?.unwrap_or_else(|| name.to_string()))
}

/// `sql` as the host reads it for `scope` in `lake` (`front::expand`: RESTORE as the MERGE from the table AT (…) it is,
/// `past.rs`): for a door that runs what a statement comes to (Iceberg REST's rollback of main, run as the caller).
#[cfg(feature = "doors")]
pub async fn expanded(lake: &crate::store::Lake, scope: &crate::rights::Scope, sql: &str) -> Result<String> {
    crate::front::expand(&crate::host::Asking::of(lake, scope), sql, &HashMap::new()).await
}

/// `DROP TABLE IF EXISTS {target}` (`target` as SQL names it, so an attached lake's table too), as a statement drops the
/// table it made (`write::made_drop`): purged, and only while it is the one job `job` made (`made_by`), run as `who`. What
/// a door's staged create leaves when its commit is refused (Iceberg REST's `stage-create`: all or nothing, as a CREATE
/// TABLE … AS SELECT). None: the text isn't one DROP TABLE, and nothing is run.
#[cfg(feature = "doors")]
pub async fn drop_made(app: &App, who: &crate::auth::Principal, target: &str, job: &str) -> Option<Result<serde_json::Value>> {
    let Some(crate::write::Stmt::Ddl(mut ddl)) = crate::write::parse(&format!("DROP TABLE IF EXISTS {target}")) else { return None };
    let [crate::ddl::Ddl::DropTable { purge, made_by, .. }] = ddl.as_mut_slice() else { return None };
    (*purge, *made_by) = (true, Some(job.to_string()));
    Some(crate::write::on_node_as(app, crate::write::Stmt::Ddl(ddl), None, false, who).await)
}

/// `sql`, a CREATE OR REPLACE TABLE of table `name` in `lake`, run as `who` with `job`: its new table is filled by `fill`
/// (given the staged table's name; None from it: no rows) before it takes the old one's place in one commit
/// (`replace::replacing_with`). For a door whose rows are another engine's files, which it commits itself (Iceberg REST's
/// replace through the catalog). Its rights are asked first, as SQL asks a statement's (`rights::may_write`), and each of its
/// steps runs as `who`'s statement would (`write::on_node_as`). None: `sql` isn't one CREATE TABLE, and nothing is asked.
#[cfg(feature = "doors")]
pub async fn replace_filled<G>(app: &App, who: &crate::auth::Principal, sql: &str, lake: &crate::store::Lake, name: &str, job: &str, fill: G) -> Option<Result<serde_json::Value>>
where
    G: FnOnce(String) -> futures::future::BoxFuture<'static, Option<Result<serde_json::Value>>>,
{
    use crate::write::Stmt;
    let Some(Stmt::Create(c)) = crate::write::parse(sql) else { return None };
    if let Err(e) = crate::rights::may_write(who, &Stmt::Create(c.clone())) {
        return Some(Err(e));
    }
    let (app_, who_, job_) = (app.clone(), who.clone(), job.to_string());
    let run = move |stmt: Stmt| -> futures::future::BoxFuture<'static, Result<serde_json::Value>> {
        let (app, who, job) = (app_.clone(), who_.clone(), job_.clone());
        Box::pin(async move { crate::write::on_node_as(&app, stmt, Some(job), false, &who).await })
    };
    Some(crate::replace::replacing_with(&run, lake, crate::replace::New::Create(&c, None), name, job, false, &mut |_: &str| {}, &who.scope, fill).await)
}

/// Every session's changes on this node, as they are counted (`Session::version`): a door that watches what a session
/// holds (`/live`) wakes on each.
pub fn session_changes(app: &App) -> tokio::sync::watch::Receiver<u64> {
    temp::sessions(&app.lake).map_or_else(|| tokio::sync::watch::channel(0).1, |at| at.changes())
}

/// The HTTP routes a node's port serves beside its own, each added to the registry by what serves it: the doors' (MCP's
/// `/mcp`, the console's pages, Iceberg's REST catalog, …: step 13-10b) and the nodes' own (`/cluster/…`, `peers.rs`:
/// 13-10a). The node's router mounts them all (`server::router`), under one sign-in and one set of limits, so no door
/// names another's routes.
#[cfg(feature = "doors")]
#[derive(Default)]
pub struct Routes(Vec<(&'static str, fn(&App) -> axum::Router<App>)>);

#[cfg(feature = "doors")]
impl Routes {
    /// `door`'s routes (by its name, for what is said when two clash).
    pub fn add(&mut self, door: &'static str, routes: fn(&App) -> axum::Router<App>) { self.0.push((door, routes)); }
}

#[cfg(feature = "doors")]
impl crate::registry::Section for Routes {
    const NAME: &'static str = "routes";
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        match self.0.iter().find(|(door, _)| !seen.insert(*door)) {
            Some((door, _)) => Err(format!("two doors are named {door}")),
            None => Ok(()),
        }
    }
}

/// Every door's routes and the nodes' own (`Routes`), as one router for the node's port to mount.
#[cfg(feature = "doors")]
pub fn door_routes(app: &App) -> axum::Router<App> {
    let all = crate::registry::get().find::<Routes>().map_or(&[][..], |r| &r.0[..]);
    all.iter().fold(axum::Router::new(), |router, (_, routes)| router.merge(routes(app)))
}

/// What a node's port wears around every route, outside its sign-in and its limits, each added to the registry by what it
/// does: the CORS door for the origins its operator names (`origins::WEB_ORIGINS`). The node's router puts each around the
/// rest in the order they were added, so the last is the outermost (`server::router`), and no door names them.
#[cfg(feature = "doors")]
#[derive(Default)]
pub struct Wraps(Vec<fn(axum::Router<App>) -> axum::Router<App>>);

#[cfg(feature = "doors")]
impl Wraps {
    /// A layer around the node's routes, outside the ones added before it.
    pub fn add(&mut self, wrap: fn(axum::Router<App>) -> axum::Router<App>) { self.0.push(wrap); }
}

#[cfg(feature = "doors")]
impl crate::registry::Section for Wraps {
    const NAME: &'static str = "wraps";
}

/// The node's routes inside every layer added to `Wraps`, as its port serves them.
#[cfg(feature = "doors")]
pub fn wrapped(routes: axum::Router<App>) -> axum::Router<App> {
    let all = crate::registry::get().find::<Wraps>().map_or(&[][..], |w| &w.0[..]);
    all.iter().fold(routes, |routes, wrap| wrap(routes))
}

/// The tools an agent may call beyond a door's own (MCP's `tools/list` and `tools/call`), each set added to the registry by
/// what answers it (`find::FIND`: the catalog's), so a door lists and calls them without naming what answers them (step
/// 13-10's gate; ADR-075 §1: the MCP tools are one of the registries the core uses).
#[cfg(feature = "doors")]
#[derive(Default)]
pub struct Tools(Vec<ToolSet>);

#[cfg(feature = "doors")]
impl Tools {
    /// A set of tools, listed after the sets added before it.
    pub fn add(&mut self, set: ToolSet) { self.0.push(set); }
}

#[cfg(feature = "doors")]
impl crate::registry::Section for Tools {
    const NAME: &'static str = "tools";
}

/// Some tools an agent may call (`Tools`), as what answers them adds them.
#[cfg(feature = "doors")]
pub struct ToolSet {
    /// Each tool as `tools/list` gives it (MCP's form: name, annotations, inputSchema, description), in order.
    pub listed: fn() -> Vec<serde_json::Value>,
    /// Is `name` one of them?
    pub has: fn(&str) -> bool,
    /// What the tool `name` asks, from its arguments `args`, for a caller of `scope`.
    pub asks: for<'a> fn(&'a App, &'a crate::rights::Scope, &'a str, &'a serde_json::Value) -> futures::future::BoxFuture<'a, Result<Asked>>,
}

/// What a tool of `Tools` asks (`ToolSet::asks`).
#[cfg(feature = "doors")]
pub enum Asked {
    /// A query, run as the door runs its own query tool's; `shown`: its answer carries the query too.
    Query { sql: String, shown: bool },
    /// Rows it read itself, answered as a query's rows are.
    Rows(RecordBatch),
}

/// The set of `Tools` that has the tool `name`, if one has.
#[cfg(feature = "doors")]
fn tool_set(name: &str) -> Option<&'static ToolSet> {
    crate::registry::get().find::<Tools>().and_then(|t| t.0.iter().find(|s| (s.has)(name)))
}

/// Every tool of `Tools`, as `tools/list` gives them, in the order their sets were added.
#[cfg(feature = "doors")]
pub fn tools_listed() -> Vec<serde_json::Value> {
    crate::registry::get().find::<Tools>().map_or(vec![], |t| t.0.iter().flat_map(|s| (s.listed)()).collect())
}

/// Is `name` a tool of `Tools`?
#[cfg(feature = "doors")]
pub fn is_tool(name: &str) -> bool { tool_set(name).is_some() }

/// What the tool `name` of `Tools` asks with `args`, for a caller of `scope`.
#[cfg(feature = "doors")]
pub async fn ask_tool(app: &App, scope: &crate::rights::Scope, name: &str, args: &serde_json::Value) -> Result<Asked> {
    match tool_set(name) {
        Some(set) => (set.asks)(app, scope, name, args).await,
        None => anyhow::bail!(crate::codes::coded("42883", format!("no tool {name}"))),
    }
}

/// `f` in `session` (its temporary tables, settings and transaction, `Session`), or as it is when there is none.
pub async fn in_session<F: std::future::Future>(session: Option<Session>, f: F) -> F::Output {
    match session.and_then(|s| s.named()) {
        Some(n) => temp::SESSION.scope(Some(n), f).await,
        None => f.await,
    }
}

/// `f`, now, in `session` (`in_session`, for what doesn't wait), or in none: what a door reads of a session as it answers
/// (HTTP's agent page, in the answer budget its session sets).
#[cfg(feature = "doors")]
pub fn in_session_now<T>(session: Option<Session>, f: impl FnOnce() -> T) -> T { temp::SESSION.sync_scope(session.and_then(|s| s.named()), f) }

/// A door's statement work (`f`, boxed where it is made: a statement's future is big), as a request's: in `session`
/// (`in_session`), its run's record with it (`auth::carried`, which a spawned task would lose), and through `panics::work` on `node`,
/// where a panic is its error and the node stays up, the memory watch (`oom.rs`) may stop it, and a long one moves to the
/// queries' runtime (invariant 231). A statement the node stopped for memory fails its session's transaction, as on HTTP
/// and Postgres (`Session::failed`). Err: the panic's or the stop's words. (Not `routines::guarded`, a statement's gate.)
#[cfg(feature = "doors")]
pub fn guarded_work<T: Send + 'static>(node: &crate::node_state::NodeState, session: Option<Session>, f: impl std::future::Future<Output = T> + Send + 'static) -> impl std::future::Future<Output = std::result::Result<T, String>> + Send + 'static {
    let failing = session.clone();
    let work = crate::panics::work(node, true, crate::auth::carried(in_session(session, f))); // (counted, and its caller taken, as it comes)
    async move {
        let out = work.await;
        if let Err(m) = &out {
            if m == crate::oom::OOM {
                if let Some(s) = failing {
                    s.failed(m);
                }
            }
        }
        out
    }
}

/// A door's request (`f`: its handler's work, as its caller) under the node's guards, as HTTP's `guard` runs each: the
/// work of a project's apply when `applying` (a Python procedure of an apply calls back with its lent token, and those
/// calls are the apply's, as its statements are: `protect::APPLYING`); through `panics::work` when it is queries' work
/// (`work`: on their runtime), where the memory watch (`oom.rs`) may stop it when it names who asked and its headers
/// (`asked`), else through `panics::door`. A panic is its error, and the node stays up. One the node stopped for memory
/// fails the transaction of the session its headers name (`failed_for_memory`). Err: the panic's or the stop's words.
#[cfg(feature = "doors")]
pub async fn guarded_request<T: Send + 'static>(lake: &crate::store::Lake, work: bool, applying: bool, asked: Option<(crate::auth::Principal, http::HeaderMap)>, f: impl std::future::Future<Output = T> + Send + 'static) -> std::result::Result<T, String> {
    let f = async move {
        match applying {
            true => crate::protect::APPLYING.scope((), f).await,
            false => f.await,
        }
    };
    let out = match work {
        true => crate::panics::work(&lake.node, asked.is_some(), f).await,
        false => crate::panics::door(&lake.node, f).await,
    };
    if let (Err(m), Some((who, headers))) = (&out, asked) {
        if m == crate::oom::OOM {
            failed_for_memory(who, &headers, lake); // (the node stopped the statement: its transaction fails, as an error's does)
        }
    }
    out
}

/// Runs `f` and collects the notices its statements say (`routines::with_notices`): a door that answers them beside its
/// statement's answer (MCP's tools) runs the statement in it.
#[cfg(feature = "doors")]
pub use crate::routines::with_notices;

/// What the statement's procedures printed, for the caller: a JSON list of lines (all of it in ASCII, the first 32 KB of
/// it; the run log has the rest), as the text of the `x-pondra-notices` header. None when nothing was said.
pub fn notices(heard: &[crate::answer::Notice]) -> Option<String> {
    if heard.is_empty() {
        return None;
    }
    let (mut kept, mut size) = (vec![], 0);
    for n in heard.iter().map(ToString::to_string) {
        size += n.len() + 4;
        if size > 32 << 10 {
            kept.push("…".to_string());
            break;
        }
        kept.push(n);
    }
    Some(ascii_json(&serde_json::to_string(&kept).ok()?))
}

/// JSON text in ASCII alone, as a header's value holds it: each other character, and each control one, as `\uXXXX`.
pub fn ascii_json(text: &str) -> String {
    text.chars().map(|c| if c.is_ascii() && !c.is_ascii_control() { c.to_string() } else { c.encode_utf16(&mut [0; 2]).iter().map(|u| format!("\\u{u:04x}")).collect() }).collect()
}

/// What one `/sql` request answers, by any door that reads one (the HTTP door, a page): its reply, the notices its
/// statements said, and its session, which the door says it holds while it has temporary tables (`temp::Sessions::holds`).
pub struct Said {
    pub reply: anyhow::Result<crate::answer::Settled>,
    pub heard: Vec<crate::answer::Notice>,
    pub session: Option<String>,
}

impl Said {
    /// Does its session hold anything on `lake`'s node now (`temp::Sessions::holds`: temporary tables, views, settings, a
    /// transaction)? Its door then says so (`HELD_SESSION`), and the node keeps the session from then on (`hold`): the client
    /// keeps to this node meanwhile.
    pub fn held(&self, lake: &crate::store::Lake) -> bool { self.session.as_deref().is_some_and(|s| temp::sessions(lake).is_some_and(|at| at.hold(s))) }
}

/// `f` in the scope a `/sql` request's statement runs in: its session's temporary tables, views and variables (`session`), and
/// the variables of the code a lent token runs for (`vars`). A page's fallback (`page::node_part`) reads a statement's names in it too.
pub(crate) async fn scoped<F: std::future::Future>(session: Option<crate::temp::Named>, vars: Option<crate::vars::Lent>, f: F) -> F::Output {
    crate::vars::within(vars, temp::SESSION.scope(session, f)).await
}

/// One `/sql` request (its query, its headers, its body), for `role`, planned for `by`, the principal its door signed in, with every
/// step a `/sql` takes around `statement::run` (the session, the owner's files, …): server.rs's `sql`, moved.
pub async fn sql(app: App, p: SqlParams, role: crate::auth::Role, by: crate::auth::Principal, headers: http::HeaderMap, body: Bytes, handed: Option<Arc<crate::answer::Handed>>) -> Said {
    let files = owner(&app.lake, &app.auth, &headers); // (the program that started this node: its files, and URLs no secret covers)
    let node = app.lake.node.clone(); // (its rest, run on after the answer is handed over, is still in flight: `panics::work`)
    let session = match crate::temp::of(&app.lake, &headers, &by.name) { // (its temporary tables: `temp.rs`)
        Ok(session) => session,
        Err(e) => return Said { reply: Err(e), heard: vec![], session: None }, // (a session name that isn't one: refused, saying what one is)
    };
    let named = crate::temp::named(&app.lake, session.clone()); // (its node's sessions: the scope its statement runs in)
    let postgres = match p.catalog.as_deref() {
        None => false,
        Some("postgres") => true,
        Some(other) => return Said { reply: Err(crate::codes::coded("22023", format!("catalog={other}: the catalog a request may ask for is postgres (Postgres's, as the Postgres port answers it)"))), heard: vec![], session: None },
    };
    let vars = crate::auth::lent_vars(&app.lake, crate::auth::Credential::of_headers(&headers).token()); // (Python code a run lent a connection to: the run's variables)
    // (the answer's memory is counted here until its body is sent: `query::collect`, `answer`; the statement boxed where
    // it is made: its future is big, and each scope it went into would move it, on the stack: CALL 16 deep overflowed it)
    let go = crate::query::HELD.scope(Default::default(), scoped(named, vars.clone(), crate::ext::scope(files, crate::pg_catalog::speaking(postgres, Box::pin(sql_as(app, p, role, by, headers, body, handed))))));
    // (`guard` gave this request its principal and its apply flag, outside this handler: a request whose answer is
    // handed over runs on after it, and its history and audit still need who asked: the rest runs aside as its caller,
    // `auth::caller`)
    let applying = crate::protect::APPLYING.try_with(|_| ()).is_ok();
    let applied = async move { if applying { crate::protect::APPLYING.scope((), go).await } else { go.await } };
    // (a lent token's code holds a slot: what it calls takes none; traced with PONDRA_TRACE_QUERY; boxed where it is made: `query::told`)
    let statement = Box::pin(crate::query::traced(crate::routines::holder(vars.is_some(), applied)));
    // (what it said before its first piece is in the header; what it says later goes with its answer's End)
    match crate::query::told(&node, statement, true, ended).await {
        (crate::query::Told::Done(out), heard) => Said { reply: settled(out).await, heard, session },
        (crate::query::Told::Handed(h), heard) => Said { reply: Ok(crate::answer::Settled::Pieces(h)), heard, session },
    }
}

/// What a statement's answer settled as, as HTTP sends it (`Answer::settled`); `Sent` for one already handed to the door.
async fn settled(out: Result<Option<crate::answer::Answer>>) -> Result<crate::answer::Settled> {
    match out? {
        Some(answer) => answer.settled().await,
        None => Ok(crate::answer::Settled::Sent),
    }
}

/// How a statement whose answer was handed over ended, for its answer's `End` (`query::Pieces::end`): well, or with its
/// error, or a panic's words.
pub(crate) fn ended<T>(out: Result<anyhow::Result<T>, String>) -> anyhow::Result<()> {
    match out {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e), // (its code with it: a door that can say one does)
        Err(panicked) => Err(anyhow::anyhow!(panicked)),
    }
}

/// A door's statement whose answer may go to the door in pieces as its plan makes them (`query::told`, its rest's end
/// said by `ended`): its answer, whole or handed over, and what it said before its first row (what it says later goes
/// with the handed answer's `End`). Its error stays an error, its code with it, for the door to say.
#[cfg(feature = "doors")]
pub async fn told_answer<F>(node: &Arc<crate::node_state::NodeState>, statement: std::pin::Pin<Box<F>>) -> (Result<crate::answer::Answer>, Vec<crate::answer::Notice>)
where
    F: std::future::Future<Output = Result<crate::answer::Answer>> + Send + 'static,
{
    match crate::query::told(node, statement, true, ended).await {
        (crate::query::Told::Done(done), said) => (done, said),
        (crate::query::Told::Handed(answer), said) => (Ok(answer), said),
    }
}

/// For a door's tests: a statement whose rows go to its door in pieces as `plan` makes them (`query::arm`'s Arrow,
/// `collect_or_send`: a plan past `stream_bytes`), and that then fails with `error`, as one whose commit fails after its rows.
#[cfg(all(test, feature = "doors"))]
pub(crate) async fn handed_then_failed(plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>, task: Arc<datafusion::execution::TaskContext>, error: anyhow::Error) -> Result<crate::answer::Answer> {
    let armed = crate::query::arm(Some("arrow"));
    let kept = crate::query::collect_or_send(plan, task).await?;
    drop(armed);
    anyhow::ensure!(kept.is_empty() && crate::query::handed().is_some(), "its rows went to the door in pieces");
    Err(error)
}

/// `sql`'s statement, as HTTP asks it: its text as its content type says (`routines::Request`), how it asks (`How`), and who.
async fn sql_as(app: App, p: SqlParams, role: crate::auth::Role, by: crate::auth::Principal, headers: http::HeaderMap, body: Bytes, handed: Option<Arc<crate::answer::Handed>>) -> anyhow::Result<Option<crate::answer::Answer>> {
    let kind = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default();
    let req = routines::Request::read_with(kind, &body, handed.as_ref().map_or(&[], |h| &h.tables))?;
    // (a node that starts late claims its term before a statement that may write, or reads the whole lake: `leads_first`)
    if let Some(late) = app.lake.cat.late() {
        if leads_first(&req.sql) {
            late.leads().await?;
        }
    }
    // (a Python procedure's own calls, through the token lent to it; anyone else's is a first call)
    let lent = crate::auth::lent(&app.lake, crate::auth::Credential::of_headers(&headers).token()).is_some();
    let depth = headers.get("x-pondra-depth").filter(|_| lent).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0);
    let who = Who { depth, ..Who::signed(by, role, owner(&app.lake, &app.auth, &headers)) };
    let trace = headers.get("traceparent").and_then(|v| v.to_str().ok());
    let how = How { job: p.job.as_deref(), spread: p.spread.as_deref(), after: p.after, stale: p.stale_ms.map(Duration::from_millis), read: None, placed: false, types: false, trace };
    let run = crate::statement::run(&app, req, how, who, Takes::Format { format: p.format.as_deref(), rows: p.rows });
    match handed.and_then(|h| h.pieces) {
        Some(piece) => crate::query::HANDED_AS.scope(piece, run).await,
        None => run.await,
    }
}

/// A read a door asks again and again (`/live`): its text in the session's language (as `run` reads it), its parameters
/// bound and its macros expanded (`routines::prepare`); refused unless it is one query that writes nothing, and reads the
/// lake rather than rows sent with it, which would never change.
pub(crate) async fn one_read(app: &App, mut req: Request, scope: &crate::rights::Scope) -> Result<String> {
    in_its_language(spoken(scope), &mut req)?; // (the session's, as `run`)
    anyhow::ensure!(req.tables.is_empty(), crate::codes::coded("0A000", "a live query reads the lake: rows sent with it would never change"));
    // (the installed extensions' clauses, in the text and the frames, read into Pondra's SQL: `clauses::read`)
    if let Some(sql) = crate::clauses::read(&app.lake, &req.sql, None).await? {
        req.sql = sql;
    }
    for view in req.views.values_mut() {
        if let Some(sql) = crate::clauses::read(&app.lake, view, None).await? {
            *view = sql;
        }
    }
    let sql = routines::prepare(&app.lake, &req.sql, &req.params, &req.views, scope).await?;
    anyhow::ensure!(routines::split(&sql).len() == 1 && crate::write::parse(&sql).is_none(), crate::codes::coded("0A000", "a live query is one query: send one SELECT"));
    Ok(sql)
}

/// A query's answer now, as /live sends it (`live::lines`): its rows as JSON, and where MAX_ROWS cut them (`,"cut":n`, or none), as every
/// door's answer is cut (11-22 audit M1). Screens asking the same text under the same grants (`Scope::key`) share one run and
/// its bytes (review pick fapp1207/L1): 1,000 screens of one measure ran it 1,000 times a commit. They share it through the
/// results cache, as /sql's answers are shared (`App::remembered`: made once for every screen asking at the same moment, and
/// kept by what it read). An answer the cache keeps nothing of is run for its screen alone: one that `App::remembers` says
/// moves without a commit (the clock, the session's temporary tables or settings, whoever asks), or one cut or too big to keep.
pub(crate) async fn shared_json(app: &App, sql: &str, scope: &crate::rights::Scope) -> anyhow::Result<(bytes::Bytes, String)> {
    let run = || async {
        let batches = crate::app::answering(crate::headings::written(sql), app.query(sql, None, scope)).await?;
        let cut = batches.first().and_then(|b| crate::answer::cut_at(b.schema_ref())).map_or(String::new(), |n| format!(",\"cut\":{n}"));
        let rows = crate::answer::render(&batches, None, &|rows| crate::pages::keep(&app.lake, scope, rows))?;
        let keep = (cut.is_empty() && !big(&batches)).then(|| rows.clone());
        anyhow::Ok((keep, (rows, cut)))
    };
    let version = match scope.max_rows() {
        Some(_) => None, // (a role's own cut: said each time it is asked, as /sql's)
        None => app.remembers(sql, scope).await,
    };
    let Some(version) = version else { return Ok(run().await?.1) };
    Ok(match app.remembered(format!("live|{}|{sql}", scope.key()), sql, version, None, scope, run).await? {
        Kept::Bytes(kept) => (kept.body, String::new()),
        Kept::Own(own) => own,
    })
}

/// Is an answer too big for the results cache to keep (`Results::BIGGEST` of Arrow), or past `PONDRA_STREAM_MB` when that
/// is set lower, so it goes in pieces? (Written whole it would only wait for its last byte before its first: a 6 MB answer
/// over Flight took 17% longer.)
pub(crate) fn big(batches: &[RecordBatch]) -> bool {
    let most = crate::app::Results::BIGGEST.min(crate::query::stream_bytes());
    // (a few rows cut from a large block hold on to all of it, and are few still: a key lookup's one row)
    crate::query::answer_bytes(batches) > most && batches.iter().map(crate::answer::size).sum::<usize>() > most
}

#[cfg(test)]
mod tests {
    use super::{in_its_language, in_language, spanned, spoken};
    use crate::codes::Places::{Lost, Sent, Tree};

    /// An MCP tool's arguments are values and names of its CALL, whatever they hold: a quote after a backslash, which
    /// sqlparser prints as it is held, ended the string, and the rest was read as SQL.
    #[cfg(feature = "doors")]
    #[test]
    fn a_tools_arguments_are_only_values_of_its_call() -> anyhow::Result<()> {
        use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
        for held in [r"\'); DROP TABLE t; --", "a''b", "it's", "'", ""] {
            let args = serde_json::json!({"note": held, "tags": [held], "n": -3, "To Do": 1, "x => 1); DROP TABLE t; --": null});
            let sql = super::call_sql("shop.note_it", &args)?;
            let stmts = Parser::parse_sql(&GenericDialect {}, &sql)?;
            let [ast::Statement::Call(ast::Function { args: ast::FunctionArguments::List(given), .. })] = &stmts[..] else { panic!("one CALL: {sql}") };
            let given = crate::text::args("shop.note_it", &given.args)?;
            let mut names: Vec<&str> = given.named.iter().map(|(n, _)| n.as_str()).collect();
            names.sort_unstable();
            assert_eq!(names, ["To Do", "n", "note", "tags", "x => 1); DROP TABLE t; --"], "{sql}");
            let note = given.named.iter().find(|(n, _)| n == "note").map(|(_, e)| crate::text::print(*e));
            assert_eq!(note, Some(format!("'{}'", held.replace('\'', "''"))), "{sql}");
        }
        Ok(())
    }

    /// A remembered answer's key holds its values exactly (`bound_key`): by name in any order, each with its type, a string
    /// that spells another set's key its own; a list, whose Debug cuts its middle, none (not remembered), nor values past
    /// `KEY_VALUES`.
    #[test]
    fn a_remembered_answers_key_holds_its_values_exactly() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::scalar::ScalarValue::{Int64, List, Utf8};
        let key = |p: &[(&str, datafusion::scalar::ScalarValue)]| super::bound_key(&p.iter().map(|(n, v)| (n.to_string(), v.clone())).collect::<Vec<_>>());
        assert_eq!(key(&[]), Some(String::new()), "no values: the key it had");
        assert_eq!(key(&[("1", Int64(Some(1))), ("2", Utf8(Some("a".into())))]), key(&[("2", Utf8(Some("a".into()))), ("1", Int64(Some(1)))]), "by name, in any order");
        assert_ne!(key(&[("1", Int64(Some(1)))]), key(&[("1", Utf8(Some("1".into())))]), "1 and '1': two answers");
        let spelled = key(&[("1", Utf8(Some("x\")|$\"2\"=\"Int64(5)".into())))]);
        assert_ne!(spelled, key(&[("1", Utf8(Some("x".into()))), ("2", Int64(Some(5)))]), "a string spelling another set's key is its own");
        let list = |at: i64| List(datafusion::scalar::ScalarValue::new_list_nullable(&(0..25).map(|i| Int64(Some(if i == 12 { at } else { i }))).collect::<Vec<_>>(), &DataType::Int64));
        assert_eq!(key(&[("1", list(12))]), None, "a list: no key, so never remembered");
        assert_eq!(key(&[("1", list(99)), ("2", Int64(Some(1)))]), None, "nor with others beside it");
        let long = |n: usize| key(&[("1", Utf8(Some("x".repeat(n))))]);
        assert!(long(1000).is_some() && long(super::KEY_VALUES).is_none(), "values past KEY_VALUES: not remembered");
    }

    /// A statement takes values by position only with a `$1` of its own (`takes_values`): not one in a string or a comment,
    /// and not a session's `$x`. Flight SQL prepares only such a statement.
    #[cfg(feature = "doors")]
    #[test]
    fn a_statement_takes_values_only_by_a_numbered_placeholder_of_its_own() {
        for sql in ["SELECT $1", "SELECT * FROM t WHERE a = $x AND b > $2", "INSERT INTO t VALUES ($1, $2)"] {
            assert!(super::takes_values(sql), "{sql}");
        }
        for sql in ["SELECT 1", "SELECT '$1'", "SELECT 1 -- $1", "SELECT $x"] {
            assert!(!super::takes_values(sql), "{sql}");
        }
    }

    /// A request's parameters are bound typed in its plan (`typed_params`) only where that answers as binding them into
    /// the text does: one query, each `$name` it says sent, each placeholder a comparison's operand, each value a literal.
    /// Else the script runner binds them into the text (None). None sent: none to bind.
    #[test]
    fn parameters_are_bound_typed_only_where_they_answer_as_their_text_does() {
        use serde_json::json;
        let typed = |sql: &str, params: serde_json::Value, files: bool| {
            let req = super::Request { sql: sql.into(), params: serde_json::from_value(params).unwrap(), ..Default::default() };
            super::typed_params(&req, files).map(|p| p.len())
        };
        assert_eq!(typed("SELECT 1", json!({}), false), Some(0), "none sent");
        assert_eq!(typed("SELECT * FROM t WHERE id = $id AND s IN ($a, $1)", json!({"id": 3, "a": "x", "1": null}), false), Some(3));
        assert_eq!(typed("SELECT * FROM t WHERE id = $id", json!({"id": 3}), true), None, "the node's owner's: it may read files");
        for (sql, params, why) in [
            ("SELECT $id AS id", json!({"id": 3}), "in a select list: its column is named as written"),
            ("SELECT * FROM t WHERE id = $id + 1", json!({"id": 3}), "an operand of arithmetic"),
            ("SELECT * FROM t WHERE id = $id AND k = $k", json!({"id": 3}), "$k: a session's variable"),
            ("SELECT * FROM t WHERE d = $d", json!({"d": {"sql": "DATE '2026-01-01'"}}), "an expression"),
            ("SELECT * FROM t WHERE l = $l", json!({"l": [1, 2]}), "a list"),
            ("SELECT * FROM t; SELECT * FROM t WHERE id = $id", json!({"id": 3}), "a script"),
            ("DELETE FROM t WHERE id = $id", json!({"id": 3}), "a write"),
        ] {
            assert_eq!(typed(sql, params, false), None, "{why}");
        }
    }

    /// A plain statement's plan error says where it stood in the text sent, whether its spot comes as the plan's span or
    /// as the spot its door said in the text planned (`App::query_as`'s `At::within`, which hides the span): the CLI draws
    /// its caret from it (harness serverless g).
    #[test]
    fn a_spot_said_in_the_text_planned_stands_in_the_text_sent() {
        let text = "SELECT * FROM no_such_table";
        let within = || crate::codes::At::within(crate::codes::coded("42P01", "table 'no_such_table' not found"), text, 15);
        assert_eq!(crate::codes::at(&spanned(text, text, Sent, within())), Some(15), "the text as sent");
        let sql = format!("-- a note\n{text}");
        assert_eq!(crate::codes::at(&spanned(&sql, text, Sent, within())), Some(25), "after a comment: counted from the text's start");
        let placed = crate::codes::At::on(crate::codes::coded("42P01", "x"), 3);
        assert_eq!(crate::codes::at(&spanned(text, text, Sent, placed)), Some(3), "one placed already stays");
        let other = crate::codes::At::within(crate::codes::coded("42P01", "x"), "SELECT 1", 8);
        assert_eq!(crate::codes::at(&spanned(text, text, Sent, other)), None, "a spot in another text says nothing here");
    }

    /// Only `run` starts SQL from its start (step 8): a script's and a statement's way in (`routines::script`,
    /// `routines::one`) are run's own and a script's statements' (script.rs); the Postgres door's are `run`'s since step 10
    /// (3c-2). A new door or a runner inside the node calls `run`, or `run_rows`.
    #[test]
    fn only_run_starts_sql() {
        let allowed = ["statement.rs", "routines.rs", "script.rs"];
        let starts = regex::Regex::new(r"routines::(?:script|one)\s*\(").unwrap();
        let (mut found, mut dirs) = (vec![], vec![std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/src"))]);
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().and_then(|x| x.to_str()) == Some("rs") && !allowed.iter().any(|a| path.ends_with(a)) {
                    let text = std::fs::read_to_string(&path).unwrap();
                    found.extend(text.lines().enumerate().filter(|(_, l)| starts.is_match(l)).map(|(i, _)| format!("{}:{}", path.display(), i + 1)));
                }
            }
        }
        assert!(found.is_empty(), "these start SQL outside statement::run (call run, or run_rows inside the node): {found:?}");
    }

    /// `RESTORE TABLE` writes, a MERGE once read, so a lone `pondra sql` opens a guest that may write for it.
    #[test]
    fn a_restore_is_no_read() {
        use crate::lifecycle::Guest;
        for (sql, guest) in [("RESTORE TABLE t TO VERSION AS OF 1", Guest::Writes), ("-- back\nrestore table t to version as of 1", Guest::Writes), ("SELECT restore FROM t", Guest::Reads)] {
            assert!(super::guest_for(sql) == guest, "{sql}");
        }
    }

    /// A caller inside the node is answered from no door's results cache and keeps nothing in one, whole.
    #[tokio::test]
    async fn a_caller_inside_the_node_keeps_no_answer() {
        let rows = crate::answer::Takes::Rows;
        assert!(rows.kept_as().is_none() && rows.pieces().is_none() && !rows.takes_point());
        let said = serde_json::json!({"command": "INSERT 0 1"});
        let done = super::whole(Some(crate::answer::Answer::done(said.clone()))).await.unwrap();
        assert_eq!(done.status.said, Some(said));
        assert!(super::whole(None).await.is_err(), "an answer sent in pieces is never a caller's rows");
    }

    /// A Spark session's request is Pondra's SQL once read: each statement by Spark's grammar and turned, Pondra's own
    /// as written, a text Spark's grammar refuses in its words (42601), and Pondra's SQL as it is.
    /// A plan's error says where it stood in the text as sent when the plan has a span (DataFusion collects them with
    /// `sql_parser.collect_spans`): the statement's start in the request added, in characters; nowhere without a span,
    /// or where the statement stands twice in the request.
    #[tokio::test]
    async fn a_plan_error_says_where_it_stood_in_the_text_as_sent() {
        use datafusion::prelude::{SessionConfig, SessionContext};
        let text = "SELECT nope FROM (VALUES (1)) AS t(a)";
        let planned = |spans: bool| async move {
            let ctx = SessionContext::new_with_config(SessionConfig::new().set_bool("datafusion.sql_parser.collect_spans", spans));
            anyhow::Error::from(ctx.sql(text).await.expect_err("no column nope"))
        };
        let sent = format!("-- é\n{text}");
        assert_eq!(crate::codes::at(&spanned(&sent, text, Sent, planned(true).await)), Some(5 + 8), "nope, after the comment's 5 characters");
        assert_eq!(crate::codes::at(&spanned(&sent, text, Sent, planned(false).await)), None, "no span: nowhere");
        assert_eq!(crate::codes::at(&spanned(&format!("-- {text}\n{text}"), text, Sent, planned(true).await)), None, "a comment that repeats it: no spot rather than one in the comment");
        let placed = spanned(&sent, text, Sent, crate::codes::At::on(planned(true).await, 2));
        assert_eq!(crate::codes::at(&placed), Some(2), "a spot said already stays");
    }

    /// A statement whose tree the door or the front changed only as a tree (a name the path placed, a view put in) says
    /// its plan's place where the text as sent names there what the error does; a place another text's node brought
    /// (a view's query), which lands on no such name, says nothing, and nor does any place where a text pass changed the
    /// text before it was read (E1).
    #[tokio::test]
    async fn a_tree_changed_as_a_tree_keeps_the_places_that_name_what_its_error_does() {
        use datafusion::prelude::{SessionConfig, SessionContext};
        let planned = |text: &'static str| async move {
            let ctx = SessionContext::new_with_config(SessionConfig::new().set_bool("datafusion.sql_parser.collect_spans", true));
            anyhow::Error::from(ctx.sql(text).await.expect_err("no column nope"))
        };
        let text = "SELECT nope FROM (VALUES (1)) AS t(a)";
        let sent = format!("-- é\n{text}");
        assert_eq!(crate::codes::at(&spanned(&sent, text, Tree, planned(text).await)), Some(5 + 8), "nope, named there");
        assert_eq!(crate::codes::at(&spanned(&sent, text, Lost, planned(text).await)), None, "a text pass changed it: nowhere");
        // (the place a view's query gave, at its own `nope`: the caller's text has another word there)
        let view = "SELECT a, b, nope FROM (VALUES (1, 2)) AS t(a, b)";
        assert_eq!(crate::codes::at(&spanned(text, text, Tree, planned(view).await)), None, "another text's place: nowhere");
        // (under a spot the door said in the text it planned, `App::query_as`: the plan's place is still read)
        let within = crate::codes::At::within(planned(text).await, "SELECT nope FROM crm.t", 8);
        assert_eq!(crate::codes::at(&spanned(text, text, Tree, within)), Some(8), "read under the door's spot");
    }

    /// Whoever runs the nodes reads as anyone does in a session that set its language (a server's first user signs in with its
    /// admin token: `SET language = 'spark'` was answered, and `7 / 2` stayed 3); without one, it is the cluster's own call.
    #[tokio::test]
    async fn whoever_runs_the_nodes_is_read_in_the_language_their_session_set() {
        use crate::auth::{Principal, Role};
        let lake = crate::store::Lake::open(&format!("memory://spoken-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let (node, ann) = (Principal::token(Role::Admin), Principal::of(Role::Read));
        assert_eq!((spoken(&node.scope), spoken(&ann.scope)), ("pondra", crate::set::node_language()));
        let session = crate::temp::Named::new("s-language".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.scope(Some(session), async {
            crate::set::statement(&lake, "SET language = 'spark'", &node.scope).await.unwrap();
            assert_eq!((spoken(&node.scope), spoken(&ann.scope)), ("spark", "spark"));
        }).await;
    }

    #[test]
    fn a_request_is_read_in_its_language() {
        let read = |sql: &str| in_language("spark", sql).unwrap();
        assert_eq!(read(r#"SELECT "x" AS s, 7 / 2 AS h FROM t"#).as_deref(), Some("SELECT 'x' AS s, spark_divide(7, 2) AS h FROM t"));
        // (a statement that sets the language: the request's statements after it are read in the one it leaves)
        assert_eq!(read(r#"SELECT "x"; SET language = 'pondra'; SELECT "x"; CHECKPOINT"#).as_deref(), Some("SELECT 'x' AS \"x\";\nSET language = 'pondra';\nSELECT \"x\";\nCHECKPOINT"));
        assert_eq!(in_language("pondra", r#"SET language = 'spark'; SELECT "x""#).unwrap().as_deref(), Some("SET language = 'spark';\nSELECT 'x' AS \"x\""));
        assert_eq!(in_language("pondra", r#"SET datafusion.sql_parser.dialect = 'databricks'; SELECT "x"; RESET ALL; SELECT "x""#).unwrap().as_deref(), Some("SET datafusion.sql_parser.dialect = 'databricks';\nSELECT 'x' AS \"x\";\nRESET ALL;\nSELECT \"x\""));
        assert_eq!(read(r#"SET datafusion.sql_parser.dialect = 'mysql'; SELECT "x""#).as_deref(), Some("SET datafusion.sql_parser.dialect = 'mysql';\nSELECT 'x' AS \"x\""), "a name no language has changes nothing: its SET is refused as it runs");
        assert_eq!(read(r#"DISCARD ALL; SELECT "x""#), None);
        assert_eq!(in_language("pondra", r#"SET search_path = s; SELECT "x""#).unwrap(), None, "another setting: as written");
        // (a SET LOCAL's holds to its transaction's end, or the request's; what a ROLLBACK undoes is undone; each `?` is
        // `SELECT 7 / 2`, read as Spark SQL where the answer has an S, as Pondra's where it has a P)
        for (sql, want) in [
            ("?; SET LOCAL language = 'spark'; ?; ?", "PSS"), ("BEGIN; SET LOCAL language = 'spark'; ?; COMMIT; ?", "SP"), ("BEGIN; SET LOCAL language = 'spark'; ?; END; ?", "SP"),
            ("BEGIN; SET language = 'spark'; ?; COMMIT; ?; ROLLBACK; ?", "SSS"), ("BEGIN; SET LOCAL language = 'spark'; ?; COMMIT AND CHAIN; ?; COMMIT", "SP"), ("BEGIN; SET language = 'spark'; ?; ROLLBACK; ?", "SP"), ("SET language = 'spark'; ROLLBACK; ?", "P"),
            ("SET language = 'spark'; SET LOCAL language = 'pondra'; ?; COMMIT; ?", "PS"), ("SET language = 'spark'; ?; SET language = DEFAULT; ?", "SP"),
            ("BEGIN; SAVEPOINT a; SET language = 'spark'; ?; ROLLBACK TO a; ?; COMMIT; ?", "SPP"), ("BEGIN; SAVEPOINT a; SET language = 'spark'; SAVEPOINT a; ?; RELEASE a; ROLLBACK TO a; ?", "SP"),
        ] {
            let read = in_language("pondra", &sql.replace('?', "SELECT 7 / 2")).unwrap().unwrap_or_else(|| sql.replace('?', "SELECT 7 / 2"));
            let said: String = read.split(";\n").flat_map(|s| s.split("; ")).filter(|s| s.starts_with("SELECT")).map(|s| if s.contains("spark_divide") { 'S' } else { 'P' }).collect();
            assert_eq!(said, want, "{sql}: {read}");
        }
        // (a client's frames too: a frame answers as the same query sent alone, 11-14 audit H1)
        let mut req = crate::routines::Request { sql: "SELECT h FROM f".into(), views: [("f".to_string(), r#"SELECT 7 / 2 AS h, "x" AS s"#.to_string())].into(), ..Default::default() };
        in_its_language("spark", &mut req).unwrap();
        assert_eq!((req.sql.as_str(), req.views["f"].as_str()), ("SELECT h FROM f", "SELECT spark_divide(7, 2) AS h, 'x' AS s"));
        for own in ["SHOW language", "RESET language", "BEGIN", "COMMIT", "CHECKPOINT", "$n = 1", "CREATE SEQUENCE s", "COPY t TO 'x.csv'", "DISCARD ALL", "DECLARE c CURSOR WITH HOLD FOR SELECT x FROM t", "FETCH 1 FROM c", "CLOSE ALL"] {
            assert_eq!(read(own), None, "{own}: Pondra's own, as written");
        }
        // (what one carries is read in the language, so it answers as the same query sent alone: 11-13 audit H1)
        for (own, want) in [
            (r#"DECLARE c CURSOR WITH HOLD FOR SELECT "x", 7 / 2 AS h"#, r#"DECLARE c CURSOR WITH HOLD FOR SELECT 'x' AS "x", spark_divide(7, 2) AS h"#),
            (r#"/* psycopg */ declare "c 1" binary no scroll cursor without hold for select 7/2 AS h"#, r#"/* psycopg */ declare "c 1" binary no scroll cursor without hold for SELECT spark_divide(7, 2) AS h"#),
            (r#"PREPARE p (INT) AS SELECT "x" WHERE $1 > 0"#, r#"PREPARE p (INT) AS SELECT 'x' AS "x" WHERE $1 > 0"#),
            (r#"COPY (SELECT 7 / 2 AS h, ')' AS p) TO 'h.csv' (FORMAT csv)"#, r#"COPY (SELECT spark_divide(7, 2) AS h, ')' AS p) TO 'h.csv' (FORMAT csv)"#),
            (r#"$h = 7 / 2"#, r#"$h = spark_divide(7, 2)"#),
            (r#"SET VARIABLE h = "x""#, r#"SET VARIABLE h = 'x'"#),
        ] {
            assert_eq!(read(own).as_deref(), Some(want), "{own}");
        }
        assert_eq!(crate::codes::of(&in_language("spark", "PREPARE p AS FROM t SELECT a").unwrap_err()), "42601", "refused in Spark's words");
        assert_eq!(in_language("pondra", r#"SELECT "x" FROM t"#).unwrap(), None);
        assert_eq!(in_language(" Databricks ", "SELECT 1 / 2").unwrap().as_deref(), Some(r#"SELECT spark_divide(1, 2) AS "1 / 2""#)); // (its column named as Pondra's SQL names it)
        let refused = in_language("spark", "FROM t SELECT a").unwrap_err();
        assert_eq!(crate::codes::of(&refused), "42601", "{refused:#}");
        assert!(format!("{refused:#}").starts_with("Spark SQL: "), "{refused:#}");
    }

    /// A routine's or a task's body is read in the session's language and stored as Pondra's SQL: each translated text is
    /// a statement `routines::statement` reads (not refused), and a body it can't read is refused or left as it is.
    #[test]
    fn a_routines_and_a_tasks_body_is_read_in_its_language() {
        let read = |sql: &str| in_language("spark", sql).unwrap();
        let reads = |sql: &str| matches!(crate::routines::statement(sql), Some(s) if !matches!(s, crate::write::Stmt::Invalid(..)));
        let f = read("CREATE FUNCTION f(x INT) RETURNS DOUBLE RETURN x / 2").expect("read");
        assert_eq!(f, "CREATE FUNCTION f(x INT) RETURNS DOUBLE RETURN spark_divide(x, 2)");
        assert!(reads(&f));
        let f = read("CREATE OR REPLACE FUNCTION f(x INT) RETURNS BIGINT RETURN x DIV 2 IMMUTABLE").expect("read");
        assert!(f.starts_with("CREATE OR REPLACE FUNCTION f(x INT) RETURNS BIGINT RETURN CAST(pondra_truncate(") && f.ends_with(") AS BIGINT) IMMUTABLE"), "{f}");
        assert!(reads(&f));
        let g = read("CREATE FUNCTION g(x INT) RETURNS TABLE (d BIGINT) AS $$ SELECT x DIV 2 AS d $$").expect("read");
        assert!(g.starts_with("CREATE FUNCTION g(x INT) RETURNS TABLE (d BIGINT) AS $$ SELECT CAST(pondra_truncate(") && g.ends_with(" AS d $$"), "{g}");
        assert!(reads(&g));
        // (a quoted body: its quotes doubled, read, and doubled again)
        let h = read("CREATE FUNCTION h(x INT) RETURNS STRING AS 'SELECT ''a'' || CAST(x DIV 2 AS STRING) AS s'").expect("read");
        assert!(h.starts_with("CREATE FUNCTION h(x INT) RETURNS STRING AS 'SELECT spark_concat(''a'', CAST(") && h.ends_with(" AS STRING)) AS s'") && h.contains("pondra_truncate"), "{h}");
        assert!(reads(&h));
        // (Python's body is its own: as written)
        assert_eq!(read("CREATE FUNCTION p(x INT) RETURNS INT LANGUAGE python AS $$ return x // 2 $$"), None);
        assert_eq!(read("CREATE FUNCTION p2(x INT) RETURNS INT AS $$ return x // 2 $$ LANGUAGE python"), None);
        let t = read("CREATE TEMP FUNCTION t(x INT) AS x DIV 2").expect("read");
        assert!(t.starts_with("CREATE TEMP FUNCTION t(x INT) AS CAST(pondra_truncate(") && t.ends_with(") AS BIGINT)"), "{t}");
        assert!(matches!(crate::routines::statement(&t), Some(crate::write::Stmt::TempRoutine(..))));
        let tt = read("CREATE FUNCTION tt(x INT) AS TABLE SELECT x DIV 2 AS d").expect("read");
        assert!(tt.starts_with("CREATE FUNCTION tt(x INT) AS TABLE SELECT CAST(pondra_truncate(") && reads(&tt), "{tt}");
        let q = read("CREATE PROCEDURE q() AS INSERT INTO t SELECT a DIV 2 FROM s").expect("read"); // (what it writes read in UTC, as a session with no zone reads it: `zones::written`)
        assert!(q.starts_with("CREATE PROCEDURE q() AS INSERT INTO t SELECT spark_stored(CAST(pondra_truncate(") && reads(&q), "{q}");
        // (a body of several statements is refused, naming the language)
        for sql in ["CREATE PROCEDURE q() AS BEGIN INSERT INTO t VALUES (1); END", "CREATE PROCEDURE q() AS IF 1 = 1 THEN INSERT INTO t VALUES (1); END IF"] {
            let refused = in_language("spark", sql).unwrap_err();
            assert_eq!(crate::codes::of(&refused), "0A000", "{sql}");
            assert!(format!("{refused:#}").contains("Spark SQL"), "{refused:#}");
        }
        // (a task: its WHEN and its statement read, its head as written; a statement Pondra's own is kept as it is)
        let k = read("CREATE TASK k SCHEDULE '1 hour' WHEN (SELECT count(*) FROM s) / 2 > 0 AS INSERT INTO t SELECT a DIV 2 FROM s").expect("read");
        assert!(k.starts_with("CREATE TASK k SCHEDULE '1 hour' WHEN ") && k.contains(" > 0 AS INSERT INTO t SELECT spark_stored(CAST(pondra_truncate(") && reads(&k), "{k}");
        let k3 = read("CREATE TASK k3 SCHEDULE '1 hour' WITH (retries = 2) AS INSERT INTO t SELECT a DIV 2 FROM s").expect("read");
        assert!(k3.starts_with("CREATE TASK k3 SCHEDULE '1 hour' WITH (retries = 2) AS INSERT INTO t SELECT spark_stored(CAST(pondra_truncate(") && reads(&k3), "{k3}");
        assert_eq!(read("CREATE TASK k2 AFTER k AS REFRESH MATERIALIZED VIEW m"), None);
        assert_eq!(in_language("pondra", "CREATE FUNCTION f(x INT) RETURNS DOUBLE RETURN x / 2").unwrap(), None, "Pondra's own: as written");
        // (a parameter named `cost` stays in the body; COST after it is an option)
        assert_eq!(read("CREATE FUNCTION c(cost INT) RETURNS DOUBLE RETURN cost / 2 COST 10").as_deref(), Some("CREATE FUNCTION c(cost INT) RETURNS DOUBLE RETURN spark_divide(cost, 2) COST 10"));
    }

    /// A statement refused by its words is that refusal at a read-only door (0A000, in the entry's words), not 25006; a
    /// write that is taken has none to give.
    #[test]
    fn a_refused_statement_is_its_refusal_before_a_write() {
        let export = super::refused("EXPORT DATABASE 'x'").expect("refused");
        assert_eq!(crate::codes::of(&export), "0A000");
        assert!(crate::codes::words(&export).starts_with("EXPORT DATABASE and IMPORT DATABASE are not supported yet"), "{export:#}");
        let alter = super::refused("ALTER TOKEN t RENAME TO u").expect("refused");
        assert_eq!(crate::codes::of(&alter), "0A000");
        assert!(crate::codes::words(&alter).contains("a token is never changed"), "{alter:#}");
        assert!(super::refused("INSERT INTO t VALUES (1)").is_none());
        assert!(super::is_write("INSERT INTO t VALUES (1)"));
    }

    /// `writes` asks each statement of a text, so an EXECUTE of a prepared write is a write wherever it stands in the text
    /// (`EXECUTE p(1); SELECT 1` was missed when `set::executed` read only the last statement), and a text of queries and
    /// settings stays none. A name the session didn't prepare is no write.
    #[tokio::test] // (a session's end is a task's)
    async fn an_execute_of_a_prepared_write_is_a_write_wherever_it_stands() {
        let (s, at) = ("stmt-writes".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            crate::temp::with(&s, false, |x| Ok(x.prepared.insert("put".into(), "PREPARE put AS INSERT INTO t VALUES ($1)".into()))).unwrap();
            assert!(super::writes("EXECUTE put(1)"));
            assert!(super::writes("EXECUTE put(1); SELECT 1"), "the EXECUTE first");
            assert!(super::writes("SELECT 1; EXEC put(1)"), "EXEC is an EXECUTE too");
            assert!(!super::writes("EXECUTE other(1); SELECT 1"), "not prepared");
            assert!(!super::writes("SET x = 1; SELECT 1"));
        });
        at.end(&s);
        assert!(!super::writes("EXECUTE put(1)"), "no session, nothing it runs");
    }

    #[test]
    fn a_cursors_statement_is_no_plain_query_and_no_write() {
        for sql in ["DECLARE c CURSOR FOR SELECT 1", "DECLARE c CURSOR WITH HOLD FOR SELECT 1", "FETCH 2 FROM c", "MOVE 1 IN c", "CLOSE ALL"] {
            assert!(!super::plain_statement(sql) && !super::is_write(sql), "{sql}");
        }
        assert!(super::plain_statement("SELECT 1") && !super::is_write("SELECT 1"));
    }

    /// A comment beside a statement doesn't change what it is (`text::uncommented`).
    #[test]
    fn a_comment_beside_a_statement_leaves_it_what_it_is() {
        for (sql, plain, write) in [("CHECKPOINT", false, true), ("DO LANGUAGE sql $$ SELECT 1 $$", false, true), ("CALL f()", false, true), ("VACUUM", false, false), ("FETCH 2 FROM c", false, false),
                                    ("SET a.b = 1", false, false), ("SELECT 1", true, false)] {
            for sql in [sql.to_string(), format!("/* a /* b */ */ {sql}"), format!("{sql} -- c"), format!("-- a\n{sql} /* c */")] {
                assert_eq!((super::plain_statement(&sql), super::is_write(&sql)), (plain, write), "{sql}");
            }
        }
    }

    /// A write of rows is no plain read by its first word, before anything parses it (S2: `one_of` parses it once); a
    /// read, and a word that only starts like one, stay as they were.
    #[test]
    fn a_write_of_rows_is_no_plain_query_unparsed() {
        for sql in ["UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 7", "/* c */ insert into t values (1)", "DELETE FROM t WHERE a = 1",
                    "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE", "update t set a = 1"] {
            crate::context::sync_scope(|| {
                assert!(!super::plain_statement(sql), "{sql}");
                assert!(crate::context::already(sql).is_none(), "{sql}: parsed to be classed");
            });
            assert!(super::is_write(sql) && !super::reads_only(sql), "{sql}");
        }
        assert!(super::plain_statement("SELECT abalance FROM pgbench_accounts WHERE aid = 7"));
        for sql in ["WITH m AS (DELETE FROM t RETURNING *) SELECT * FROM m", "SELECT updated FROM t", "insertion", ""] {
            assert!(!super::writes_rows(sql), "{sql}");
        }
    }

    /// A statement with a clause that only an installed extension reads is classed by its words before it is read (no lake is open
    /// here): `WITH … INSERT … SESSIONIZE` and `CREATE VIEW … SESSIONIZE` don't read and may write (`Guest::Writes`), a SELECT with
    /// the clause reads, and the statements the other tests name keep their classes.
    #[test]
    fn a_clause_s_statement_is_classed_by_its_words_before_it_is_read() {
        use crate::lifecycle::Guest;
        for sql in ["WITH s AS (SELECT user, ts FROM t) INSERT INTO out SELECT user FROM s SESSIONIZE BY user GAP '30 minutes'", "CREATE VIEW v AS SELECT user FROM t SESSIONIZE BY user GAP '30 minutes'"] {
            assert!(!super::reads_only(sql), "{sql}: taken for a read before it is read: `acked` and the doors ask of the text read");
            assert_eq!(super::guest_for(sql), Guest::Writes, "{sql}");
            assert!(super::leads_first(sql), "a write that may land leads first: {sql}");
        }
        let read = "SELECT user FROM t SESSIONIZE BY user GAP '30 minutes'";
        assert!(super::reads_only(read) && !super::is_write(read), "{read}");
        assert_eq!(super::guest_for(read), Guest::Reads);
        assert_eq!(super::guest_for("INSERT INTO t VALUES (1)"), Guest::WritesOnce, "a write of rows, as before");
        assert_eq!(super::guest_for("SELECT 1"), Guest::Reads, "a plain query, as before");
    }
}
