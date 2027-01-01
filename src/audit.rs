//! The audit log (`pondra.audit`, ADR-035 §5): who did what, through which door, from where, and
//! what came of it, kept in a table of the lake's own (`pondra$audit`, hidden) for
//! `PONDRA_AUDIT_DAYS` (90). Only a superuser reads it.
//!
//! What is written is chosen by class, as pgaudit does (`PONDRA_AUDIT`, a list): `role` (users,
//! roles, grants, tokens, secrets), `ddl` (the rest of `CREATE`, `ALTER`, `DROP`, `ATTACH`…),
//! `write` (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`), `function` (`CALL`, `DO`), `read`
//! (queries), `misc` (`SET`, `BEGIN`…), `all`, or `off`. The default is `role,ddl,function`; a protected database
//! (`protect`) writes its row writes too, whatever the classes, unless the log is `off` (T15): its rows change outside an
//! apply, so each change is kept.
//! Refusals are always written (class `access`, or the statement's): a sign-in that failed, a
//! request its rights or its quota didn't cover.
//!
//! A statement's quoted values are written as `'***'` when it makes a user, a token or a secret.
//! Rows reach the log a moment later, in batches, from a writer on each node: nothing waits for it.
use crate::app::App;
use crate::auth::Principal;
use crate::store::{json, table_key, Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use futures::{Stream, StreamExt};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use crate::clock::Instant;
use std::time::Duration;

pub const TABLE: &str = crate::records::AUDIT;

/// One thing done, or refused.
struct Line {
    at: u64,
    user: String,
    door: &'static str,
    from: Option<String>,
    class: &'static str,
    statement: String,
    outcome: &'static str, // ok, failed, refused
    message: Option<String>,
    ms: Option<i64>,
}

fn columns() -> Vec<(String, String)> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    let ts = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    let text = |n: &str| (n.to_string(), "Utf8".to_string());
    vec![("at".into(), ts), text("user"), text("door"), text("from"), text("class"), text("statement"), text("outcome"), text("message"), ("ms".into(), "Int64".into()), text("node")]
}

/// Leader: the table, made the first time a node has a line for it (`Ddl::AuditLog`).
pub async fn create_log(lake: &Lake) -> Result<serde_json::Value> {
    if lake.cat.get::<TableMeta>(&table_key(TABLE)).await?.is_none() {
        let days: u64 = crate::env::value("PONDRA_AUDIT_DAYS");
        let meta = { let mut entry = TableMeta::with_columns(columns()); entry.ttl = Some(("at".into(), days * 86400)); entry.tiered = lake.visible(); entry };
        lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
    }
    Ok(serde_json::json!({"table": "pondra.audit"}))
}

/// The classes written (`PONDRA_AUDIT`).
fn classes() -> &'static [String] {
    static C: OnceLock<Vec<String>> = OnceLock::new();
    C.get_or_init(|| {
        let v = crate::env::text("PONDRA_AUDIT").to_lowercase();
        v.split(',').map(|c| c.trim().to_string()).filter(|c| !c.is_empty()).collect()
    })
}

fn on() -> bool { !classes().iter().any(|c| c == "off") }

fn written(class: &str) -> bool { on() && classes().iter().any(|c| c == class || c == "all") }

/// Are row writes written in `app`'s lake? When the `write` class is, and in a protected database always, unless the log
/// is off (T15). Its protection is read once per rights version, which a protection change moves (`protect::RIGHTS`).
async fn writes(app: &App) -> bool {
    if !on() || written("write") {
        return on();
    }
    let Ok(audit) = app.lake.state::<Audit>() else { return true };
    let at = app.lake.cat.rights_version();
    if let Some(p) = audit.protected_at(at) {
        return p;
    }
    match crate::protect::protected(&app.lake).await {
        Ok(p) => {
            *audit.protected.lock().unwrap_or_else(|e| e.into_inner()) = Some((at, p));
            p
        }
        Err(_) => true, // (unread: written, as a refusal is, and read again next time)
    }
}

/// The same where the caller can't wait (a load's line, written as it is dropped): as last read, and when the rights
/// version moved since, written, with the protection read again on a task of its own for the next line.
fn writes_known(app: &App) -> bool {
    if !on() || written("write") {
        return on();
    }
    let Ok(audit) = app.lake.state::<Audit>() else { return true };
    if let Some(p) = audit.protected_at(app.lake.cat.rights_version()) {
        return p;
    }
    if let Ok(rt) = tokio::runtime::Handle::try_current() {
        let app = app.clone();
        rt.spawn(async move { writes(&app).await });
    }
    true
}


/// A statement's class, by its first words. A text with MySQL's `/*! … */` in it (`text::hint`) has the most telling class
/// of the statements the parser reads in it, the comment's words among them, so a `DROP` hidden in one is never a read
/// (every door refuses such a text, `dialect_stmts.rs`, but a log that keeps it by its class must not take it for one).
pub fn class(sql: &str) -> &'static str {
    match crate::text::hint(sql).and_then(|_| crate::text::tokens(sql)) {
        Some(t) => as_parsed(&t),
        None => by_words(sql),
    }
}

/// The most telling class of the statements in `t`, each read by its words as the parser reads them (`class`).
fn as_parsed(t: &crate::text::Tokens) -> &'static str {
    use datafusion::sql::sqlparser::tokenizer::Token;
    const TELLING: [&str; 6] = ["read", "misc", "function", "write", "ddl", "role"];
    let solid = t.solid_refs();
    let text = |s: &[&Token]| {
        let mut out = String::new();
        for (i, t) in s.iter().enumerate() {
            if i > 0 && !matches!(t, Token::Period | Token::LParen) && *s[i - 1] != Token::Period {
                out.push(' ');
            }
            out.push_str(&t.to_string());
        }
        out
    };
    solid.split(|t| **t == Token::SemiColon).map(|s| by_words(&text(s))).max_by_key(|c| TELLING.iter().position(|t| t == c)).unwrap_or("read")
}

fn by_words(sql: &str) -> &'static str {
    let sql = crate::text::first_word(sql); // (past the comments and spaces before its first word: a comment first must not make a `GRANT` a read)
    let words: Vec<String> = sql.split(|c: char| c.is_whitespace() || c == '(' || c == ';').filter(|w| !w.is_empty()).take(6).map(|w| w.to_uppercase()).collect();
    let first = words.first().map_or("", |w| w.as_str());
    let about = |o: &[&str]| words.iter().skip(1).take(4).any(|w| o.contains(&w.as_str()));
    match first {
        "GRANT" | "REVOKE" => "role",
        "CREATE" | "ALTER" | "DROP" if about(&["USER", "ROLE", "TOKEN", "SECRET", "SHARE", "RECIPIENT", "PROVIDER"]) => "role",
        "ATTACH" if sql.to_uppercase().contains("TOKEN") => "role", // (a share's profile: its token is a secret)
        "ALTER" if about(&["DATABASE"]) && (sql.to_lowercase().contains("protected") || sql.to_lowercase().contains("approval")) => "role", // (who may change a protected database's projects: ADR-058; an approval too: E3)
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "ATTACH" | "DETACH" | "COMMENT" | "UNDROP" | "OPTIMIZE" | "VACUUM" | "REINDEX" | "CHECKPOINT" | "INSTALL" | "UNINSTALL" | "BACKUP" | "RESTORE" | "REFRESH" => "ddl",
        "FORCE" if about(&["INSTALL"]) => "ddl", // (FORCE INSTALL: an extension, as INSTALL is)
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY" | "UPSERT" => "write",
        "WITH" if crate::with_writes::writes(sql) => "write", // (`WITH d AS (DELETE …) INSERT …`: its writes, by their CTEs)
        "CALL" | "DO" => "function",
        _ if sql.to_lowercase().contains("pondra.start(") => "function",
        "SET" | "RESET" | "BEGIN" | "START" | "COMMIT" | "ROLLBACK" | "END" | "DISCARD" | "DEALLOCATE" | "UNLISTEN" | "USE" => "misc",
        _ => "read",
    }
}

/// `sql` as the log keeps it: quoted values hidden where they may be a password, a token or a
/// secret's; at most 4 KB.
pub fn redacted(sql: &str, class: &str) -> String {
    let mut out = String::with_capacity(sql.len().min(4096));
    let words: Vec<String> = crate::text::first_word(sql).split(|c: char| c.is_whitespace() || c == '(').filter(|w| !w.is_empty()).take(5).map(|w| w.to_uppercase()).collect();
    let secret = matches!(words.first().map(String::as_str), Some("CREATE" | "ALTER")) && words.iter().any(|w| w == "SECRET");
    match (class == "role", sql.find('(')) {
        // (a secret's options may be quoted either way, or not at all: every value but its TYPE is
        // kept as '***')
        (true, Some(open)) if secret => {
            let close = sql.rfind(')').filter(|&c| c > open).unwrap_or(sql.len());
            let options: Vec<String> = items(&sql[open + 1..close]).into_iter().map(|o| match o.split_once(char::is_whitespace) {
                Some((name, _)) if !name.eq_ignore_ascii_case("type") => format!("{name} '***'"),
                _ => o.to_string(),
            }).collect();
            out.push_str(&sql[..=open]);
            out.push_str(&options.join(", "));
            out.push_str(&sql[close..]);
        }
        (false, _) => out.push_str(sql),
        (true, _) => {
            let (mut quoted, mut chars) = (false, sql.chars().peekable());
            while let Some(c) = chars.next() {
                match (c, quoted) {
                    ('\'', false) => {
                        out.push_str("'***");
                        quoted = true;
                    }
                    ('\'', true) if chars.peek() == Some(&'\'') => drop(chars.next()), // (an escaped quote: still inside)
                    ('\'', true) => {
                        out.push('\'');
                        quoted = false;
                    }
                    (_, true) => {}
                    (c, false) => out.push(c),
                }
            }
        }
    }
    crate::history::cut(out, 4096)
}

/// A list's items, split at the commas outside quotes, trimmed.
fn items(list: &str) -> Vec<&str> {
    let (mut items, mut start, mut quote) = (vec![], 0, None);
    for (i, c) in list.char_indices() {
        match (c, quote) {
            ('\'' | '"', None) => quote = Some(c),
            (c, Some(q)) if c == q => quote = None,
            (',', None) => {
                items.push(list[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    items.push(list[start..].trim());
    items.into_iter().filter(|s| !s.is_empty()).collect()
}

tokio::task_local! {
    static INSIDE: Call; // (a statement's own statements, a procedure's: the call is what is written)
}

/// A client statement's reading (`readings::running`, 12-15 audit L8): held from its start until a statement of its own
/// begins (a procedure's, a script's: `round`). From then each of those holds its own while it runs, so a call that runs
/// for hours holds only the files let go of since its running statements began, not since it did.
struct Call(std::sync::Mutex<Option<crate::readings::Reading>>);

/// `f`, a client statement's run, holding `reading` until a statement of its own begins (`Call`).
fn called<F: Future>(reading: crate::readings::Reading, f: F) -> impl Future<Output = F::Output> { INSIDE.scope(Call(std::sync::Mutex::new(Some(reading))), f) }

/// Inside a client statement, a statement of its own begins: the call's reading goes (`Call`). False outside one.
fn round() -> bool { INSIDE.try_with(|c| drop(c.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take())).is_ok() }

/// Is this inside a client statement, which has its turn (`users::Quota`) already?
pub(crate) fn inside() -> bool { INSIDE.try_with(|_| ()).is_ok() }

tokio::task_local! {
    static STOP: Arc<AtomicBool>; // (a statement's stop flag: set when the statement is dropped before its work ends)
}

/// The stop flag of the statement this task runs, for the work it hands on (a MATCH_RECOGNIZE search, which runs after
/// the statement's planning, bound to it). None outside a statement.
pub fn stop() -> Option<Arc<AtomicBool>> { STOP.try_with(|s| s.clone()).ok() }

/// Sets its flag when dropped before it is marked done: the statement's future was dropped (a timeout, a Stop, a closed tab).
struct SetOnDrop {
    flag: Arc<AtomicBool>,
    done: bool,
}

impl SetOnDrop {
    fn new(flag: Arc<AtomicBool>) -> Self { SetOnDrop { flag, done: false } }

    /// The work ended: the drop that follows leaves the flag unset.
    fn mark_done(&mut self) { self.done = true; }
}

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        if !self.done {
            self.flag.store(true, Ordering::Relaxed);
        }
    }
}

/// `f`, with `flag` as its statement's stop flag (`stop`). The flag is set if `f` is dropped before it finishes. A `f` that
/// finishes leaves it unset, because a door may stream the rows the statement made after `statement` returns.
pub(crate) async fn stoppable<T>(flag: Arc<AtomicBool>, f: impl Future<Output = T>) -> T {
    let mut guard = SetOnDrop::new(flag.clone());
    let out = STOP.scope(flag, f).await;
    guard.mark_done();
    out
}

/// `s`, which sets `flag` when it is dropped before it ends. A door whose rows stream after `statement` returns (a
/// plan's pieces, read by the client as they come) is guarded so: a client that goes mid-stream stops the search still
/// running on those rows, as a statement dropped unfinished does (`stoppable`).
pub(crate) fn guarded<S: Stream>(flag: Arc<AtomicBool>, s: S) -> impl Stream<Item = S::Item> {
    futures::stream::unfold((Box::pin(s), SetOnDrop::new(flag)), |(mut s, mut guard)| async move {
        match s.next().await {
            Some(item) => Some((item, (s, guard))),
            None => {
                guard.mark_done(); // (read to its end: the drop that follows leaves the flag unset)
                None
            }
        }
    })
}

/// An error a door says: an error of its own kind (`code`: Postgres's SQLSTATE). Flight's statements fail as `anyhow::Error`s,
/// whose code `flight::Worded::status` turns into the gRPC code and `x-pondra-sqlstate`.
pub trait Refusal: Sized {
    fn refusal(code: &'static str, message: String) -> Self;
    /// The SQLSTATE of an error a statement failed with, for its span (`telemetry::statement_ended`); None where it has none.
    fn sqlstate(&self) -> Option<String>;
    /// This, as `scope`, its asker's, is told it (`Scope::told`).
    fn told(self, scope: &crate::rights::Scope) -> Self;
}

impl Refusal for anyhow::Error {
    // (coded, so HTTP, MCP and Flight answer the code too: a timeout is 57014 at every door, as Postgres's says, not XX000)
    fn refusal(code: &'static str, message: String) -> Self { crate::codes::coded(code, message) }
    fn sqlstate(&self) -> Option<String> { Some(crate::codes::of(self).to_string()) }
    fn told(self, scope: &crate::rights::Scope) -> Self { scope.told(self) }
}

#[cfg(feature = "doors")]
impl Refusal for pgwire::error::PgWireError {
    fn refusal(code: &'static str, message: String) -> Self { pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new("ERROR".into(), code.into(), message))) }
    fn sqlstate(&self) -> Option<String> {
        match self {
            pgwire::error::PgWireError::UserError(info) => Some(info.code.clone()),
            _ => None,
        }
    }
    fn told(self, _: &crate::rights::Scope) -> Self { self } // (told as its door worded it: `pg::Backend::err`)
}

/// A statement dropped before it ended, its client gone (a Stop, a closed tab, a timeout): a row of
/// the history all the same, `stopped`.
struct Stopped<'a>(Option<(&'a App, Option<&'a Principal>, &'static str, &'a str, Instant, Option<crate::telemetry::Begun>)>);

impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        if let Some((app, by, class, sql, start, begun)) = self.0.take() {
            crate::history::ended(app, by, class, sql, "stopped", Some("its client stopped waiting".into()), start.elapsed(), Default::default());
            if let Some(begun) = begun {
                let ended = crate::telemetry::Ended { door: by.map_or("node", |p| p.door), outcome: "stopped", code: None, rows: None, took: start.elapsed() };
                crate::telemetry::statement_ended(&app.lake, begun, sql, ended);
            }
        }
    }
}

/// A failure's message that is a refusal of rights or quota (written whatever the classes), not a
/// failure of the statement.
fn refusal(m: &str) -> bool { ["permission denied", "needs a", "needs more rights", "sign in", "quota:"].iter().any(|r| m.contains(r)) }

/// `e`, as `by`, whose statement it ended, is told it (none: the node, told all).
fn told<E: Refusal>(by: Option<&Principal>, e: E) -> E {
    match by {
        Some(by) => e.told(&by.scope),
        None => e,
    }
}

/// Run one statement a door was sent, within its user's quota (`users::Quota`), writing what
/// came of it when its class is written (and a refusal always), as `by` did it (its door's sign-in; none: the node). The lake it was
/// sent to is in scope while it runs (`ext::rooted`): every door's statement passes here, so each stores a
/// client's relative LOCATION as the same file of the lake's.
pub async fn statement<T, E: std::fmt::Display + Refusal>(app: &App, by: Option<&Principal>, sql: &str, f: impl Future<Output = std::result::Result<T, E>>) -> std::result::Result<T, E> {
    crate::landing::goes_on().await; // (a script's next one, a CALL's: a stop that waited for a commit of the one before it stops it here)
    if round() {
        let _reading = crate::readings::running(&app.lake); // (its own, while it runs: `Call`)
        return f.await.map_err(|e| told(by, e)); // (as the call's own is: a script's handler may answer it)
    }
    if app.members.cut_off() {
        return Err(E::refusal("57P03", crate::members::CUT_OFF_SAYS.into())); // (cannot_connect_now: every door's clients retry elsewhere)
    }
    let (class, start, quota) = (class(sql), Instant::now(), crate::users::quota(&app.lake, by));
    let begun = crate::telemetry::begin(&app.lake, sql); // (its span, when tracing is on and sampled; a statement inside this one has none of its own)
    let open = begun.as_ref().and_then(|b| crate::telemetry::open(app, b)); // (what a model call it makes joins: `telemetry::carry`)
    let mut stopped = Stopped(Some((app, by, class, sql, start, begun)));
    let ((out, note), unseen) = crate::rights::noting(crate::history::noted(crate::ext::rooted(&app.lake.url, called(crate::readings::running(&app.lake), crate::authored::door(sql, crate::context::scope_span(open, async {
        let _turn = quota.turn().await.map_err(|m| E::refusal("53000", m))?; // (insufficient_resources)
        let flag = Arc::new(AtomicBool::new(false)); // (set if the work is dropped first: a timeout drops it, inside the timeout)
        match quota.timeout {
            Some(t) => crate::landing::unless(crate::landing::Landing::inside(), Box::pin(stoppable(flag, f)), past(t)).await.unwrap_or_else(|| Err(E::refusal("57014", timed_out(&quota, t)))),
            None => stoppable(flag, f).await,
        }
    }))))))
    .await;
    let out = out.map_err(|e| told(by, e));
    if out.is_ok() {
        crate::landing::ended();
    }
    stopped.0 = None;
    let took = start.elapsed();
    let message = out.as_ref().err().map(|e| e.to_string());
    let refused = message.as_ref().filter(|m| refusal(m));
    let outcome = match (&out, &refused) {
        (Ok(_), _) => "ok",
        (_, Some(_)) => "refused",
        _ => "failed",
    };
    // (told that a table it holds no privilege on isn't there: refused in the audit log, which a superuser reads, and
    // failed in its own history, as for a table that isn't: `rights::noting`)
    let logged = if out.is_err() && unseen { "refused" } else { outcome };
    if on() && (written(class) || logged == "refused" || (class == "write" && Box::pin(writes(app)).await)) { // (boxed: the statement's future stays small)
        log(app, by, class, redacted(sql, class), logged, message.clone(), Some(took.as_millis() as i64));
    }
    if let Some(begun) = begun {
        let code = out.as_ref().err().and_then(Refusal::sqlstate);
        let ended = crate::telemetry::Ended { door: by.map_or("node", |p| p.door), outcome, code: code.as_deref(), rows: note.rows(), took };
        crate::telemetry::statement_ended(&app.lake, begun, sql, ended);
    }
    crate::history::ended(app, by, class, sql, outcome, message, took, note); // (`pondra.history`)
    out
}

tokio::task_local! {
    /// How long the statement this task runs has rested (`rests`), where its client asks for its rows a few at a time (`fetched`).
    static RESTED: Arc<Rested>;
}

/// The time a statement's client took from the rows it asked for to asking for more: in all, and since when it does now.
#[derive(Default)]
struct Rested(std::sync::Mutex<(Duration, Option<Instant>)>);

impl Rested {
    fn all(&self) -> std::sync::MutexGuard<'_, (Duration, Option<Instant>)> { self.0.lock().unwrap_or_else(|e| e.into_inner()) }

    fn so_far(&self) -> Duration {
        let (before, since) = *self.all();
        before + since.map_or(Duration::ZERO, |at| at.elapsed())
    }
}

/// `statement`, whose client asks for its rows a few at a time (an Execute with a limit: JDBC's fetchSize): what it does
/// between two of its asks is no time of the statement's, whose timeout stops what runs too long. Postgres's timer ends
/// with each of them. A client that asks for every row and reads slowly has its reading counted, there and here.
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the Postgres door's)
pub fn fetched<F: Future>(statement: F) -> impl Future<Output = F::Output> { RESTED.scope(Default::default(), statement) }

/// `wait`, for the client of the statement this task runs to take more of its answer: no time of a `fetched` one's.
pub async fn rests<T>(wait: impl Future<Output = T>) -> T {
    let Ok(rested) = RESTED.try_with(Arc::clone) else { return wait.await };
    rested.all().1 = Some(Instant::now());
    let out = wait.await;
    let mut all = rested.all();
    let took = all.1.take().map_or(Duration::ZERO, |at| at.elapsed());
    all.0 += took;
    out
}

/// Ends once a statement that begins now has run for `t`, its timeout: past it, unless it has rested meanwhile (`rests`).
fn past(t: Duration) -> impl Future<Output = ()> {
    let (begun, over) = (Instant::now(), tokio::time::sleep(t));
    async move {
        over.await;
        let Ok(rested) = RESTED.try_with(Arc::clone) else { return };
        while let Some(left) = (t + rested.so_far()).checked_sub(begun.elapsed()).filter(|left| !left.is_zero()) {
            tokio::time::sleep(left.max(Duration::from_millis(100))).await; // (one that rests with little left is looked at no oftener)
        }
    }
}

/// What a statement stopped past its timeout `t` says: Postgres's own words for a session's timeout (a client matches them),
/// else its user's quota.
fn timed_out(quota: &crate::users::Quota, t: Duration) -> String {
    match quota.by_session {
        true => "canceling statement due to statement timeout".to_string(),
        false => format!("quota: {}'s statements run at most {} s (STATEMENT_TIMEOUT); this one was stopped", quota.user, t.as_secs()),
    }
}

/// A statement whose work comes in several messages, held between them as `statement` holds one: a COPY FROM STDIN, whose
/// rows and end come after it starts. Refused while this node is cut off (57P03); its user's turn taken (53000) and kept
/// until it ends; past its timeout, it is stopped where it next goes on (`due`: 57014), or at it, by its door's timer
/// (`left`, `pg::Backend::copy_stops`); written once, as it ended (`end`) or when it is dropped (its client went away), to the
/// audit log by its class and to `pondra.history`.
pub struct Held {
    app: App,
    by: Principal,
    sql: String,
    class: &'static str,
    start: Instant,
    stop: Option<(Duration, String)>, // (its timeout, and what it says past it)
    _turn: Option<tokio::sync::OwnedSemaphorePermit>,
    end: Option<Option<String>>,
    unseen: bool, // (told that a table it holds no privilege on isn't there: `rights::noting`)
    written: bool, // (its class is written: a COPY's in a protected database too, `writes`)
    _reading: crate::readings::Reading, // (held while it is: the files let go of meanwhile stay, as a statement's do, `readings::running`)
    id: String, // (its id: its row's in `pondra.history`, and what its rows name, W1 `Held::author`)
    table: Option<String>, // (the table it writes, once its door has found it: `pondra.history`'s `writes`)
}

impl Held {
    /// `sql`, the statement as `by` sent it, begun.
    pub async fn new<E: Refusal>(app: &App, by: &Principal, sql: &str) -> std::result::Result<Held, E> {
        crate::landing::goes_on().await; // (as `statement` does)
        if app.members.cut_off() {
            return Err(E::refusal("57P03", crate::members::CUT_OFF_SAYS.into()));
        }
        let _reading = crate::readings::running(&app.lake);
        let quota = crate::users::quota(&app.lake, Some(by));
        let stop = quota.timeout.map(|t| (t, timed_out(&quota, t)));
        let class = class(sql);
        let written = written(class) || (class == "write" && Box::pin(writes(app)).await);
        let mut held = Held { app: app.clone(), by: by.clone(), sql: sql.to_string(), class, start: Instant::now(), stop, _turn: None, end: None, unseen: false, written, _reading, id: crate::runs::new_id(), table: None };
        match quota.turn().await {
            Ok(turn) => held._turn = turn,
            Err(m) => {
                held.end(Some(m.clone())); // (written as refused as it is dropped, as `statement` writes one)
                return Err(E::refusal("53000", m));
            }
        }
        Ok(held)
    }

    /// Whether it may go on: past its timeout it is stopped (57014), as `statement` stops one.
    pub fn due<E: Refusal>(&self) -> std::result::Result<(), E> {
        match &self.stop {
            Some((t, says)) if self.start.elapsed() > *t => Err(E::refusal("57014", says.clone())),
            _ => Ok(()),
        }
    }

    /// How long it may still go on before its timeout (`due`): None without one.
    pub fn left(&self) -> Option<Duration> { self.stop.as_ref().map(|(t, _)| t.saturating_sub(self.start.elapsed())) }

    /// Who made the rows it writes (W1): `who`, as its door signs it in again for each of its messages, under this statement's
    /// id, which no task holds between them (`Principal::author` finds none there).
    pub fn author(&self, who: &Principal) -> crate::log::By { crate::log::By { statement: Some(self.id.clone()), ..who.author() } }

    /// The table it writes, as its door resolved it.
    pub fn writes(&mut self, table: &str) { self.table = Some(table.into()); }

    /// It ended, with its first error if it failed: written when it is dropped.
    pub fn end(&mut self, error: Option<String>) {
        self.end.get_or_insert(error);
    }

    /// It was told that a table it holds no privilege on isn't there (`rights::noting`): failed, the audit log writes it
    /// as refused, as `statement` writes one.
    pub fn told_unseen(&mut self, unseen: bool) {
        self.unseen |= unseen;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let error = self.end.take().unwrap_or_else(|| Some("its client went away".into()));
        let took = self.start.elapsed();
        let outcome = match &error {
            None => "ok",
            Some(m) if refusal(m) => "refused",
            Some(_) => "failed",
        };
        let logged = if error.is_some() && self.unseen { "refused" } else { outcome };
        if on() && (self.written || logged == "refused") {
            log(&self.app, Some(&self.by), self.class, redacted(&self.sql, self.class), logged, error.clone(), Some(took.as_millis() as i64));
        }
        let note = crate::history::Note::of_statement(std::mem::take(&mut self.id), self.table.take()); // (under the id its rows name)
        crate::history::ended(&self.app, Some(&self.by), self.class, &self.sql, outcome, error, took, note); // (`pondra.history`)
    }
}

/// Rows a door took that takes rows, not SQL (`/append`, `/insert`): a line of the audit log as the
/// INSERT it stands for, when writes are written (`PONDRA_AUDIT=…,write`, or a protected database: `writes_known`), and
/// always when refused.
/// Not a statement, so not in `pondra.history` (an append can come thousands of times a second).
/// Rows for a table its sender (`by`) holds no privilege on, or reading one (`unseen`: `rights::noting`), told it isn't
/// there, are refused too.
pub fn rows(app: &App, by: &Principal, door: &str, table: &str, error: Option<String>, unseen: bool, took: std::time::Duration) {
    let refused = error.as_deref().is_some_and(|m| refusal(m) || unseen || !by.scope.knows(&crate::auth::catalog_name(table)));
    let outcome = match (&error, refused) {
        (None, _) => "ok",
        (_, true) => "refused",
        _ => "failed",
    };
    if on() && (refused || writes_known(app)) {
        log(app, Some(by), "write", format!("INSERT INTO {table} (rows through {door})"), outcome, error, Some(took.as_millis() as i64));
    }
}

/// A sign-in that failed, or a request its rights didn't cover (at a door, before any statement), from `from`. Its
/// client is the connection's: `refused_by` names another (behind a proxy, `Peer::client`).
pub async fn refused(app: &App, user: &str, door: &'static str, from: Option<std::net::SocketAddr>, what: &str, message: &str) {
    refused_by(app, user, door, from, from.map(|a| a.ip()), what, message).await
}

/// `refused`, counted by `client`. One that names a user of the lake is always written. Anyone may knock with no
/// user, or with a name that is none of its users, so past `KNOCKS` a minute from one client (an IPv6 one's /64)
/// those aren't written one by one: a row says how many weren't, once their minute has ended (at the next refusal).
pub async fn refused_by(app: &App, user: &str, door: &'static str, from: Option<std::net::SocketAddr>, client: Option<std::net::IpAddr>, what: &str, message: &str) {
    if !on() {
        return;
    }
    let Ok(audit) = app.lake.state::<Audit>() else { return };
    let known = !user.is_empty() && app.lake.cat.get::<crate::users::User>(&crate::users::user_key(user)).await.ok().flatten().is_some();
    let now = crate::log::now_ms();
    let (written, uncounted) = knocked(&audit, (!known).then_some(client), now);
    for (range, since, n) in uncounted {
        let since = chrono::DateTime::from_timestamp_millis(since as i64).map(|t| t.to_rfc3339()).unwrap_or_default();
        let message = format!("{n} more refusals naming no user of the lake from {range} in the minute from {since} weren't written one by one");
        write(app, Line { at: now, user: String::new(), door: "node", from: Some(range), class: "access", statement: "refusals".into(), outcome: "refused", message: Some(message), ms: None });
    }
    let message = match written {
        Some(false) => message.to_string(),
        Some(true) => format!("{message} (this client's refusals naming no user of the lake past {KNOCKS} a minute are counted, not written one by one, until its minute ends)"),
        None => return,
    };
    write(app, Line { at: now, user: user.to_string(), door, from: from.map(|a| a.to_string()), class: "access", statement: redacted(what, "role"), outcome: "refused", message: Some(message), ms: None });
}

/// A token that signed in under a name that isn't its principal's (redesign step 7: a token works under any name, and
/// signs in its own principal): a line naming both, at most once a minute for a principal, a name, a door and a client
/// (HTTP Basic signs in at every request).
pub fn signed_as(app: &App, principal: &str, given: &str, door: &'static str, from: Option<std::net::SocketAddr>, client: Option<std::net::IpAddr>) {
    if !on() || given.is_empty() || given.eq_ignore_ascii_case(principal) {
        return;
    }
    let Ok(audit) = app.lake.state::<Audit>() else { return };
    let now = crate::log::now_ms();
    {
        let mut seen = audit.signed_as.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if seen.len() >= CLIENTS {
            seen.retain(|_, at| now.saturating_sub(*at) < 60_000);
        }
        let key = (principal.to_string(), given.to_string(), door, client.map(range));
        if seen.get(&key).is_some_and(|at| now.saturating_sub(*at) < 60_000) {
            return;
        }
        if seen.len() < CLIENTS {
            seen.insert(key, now);
        }
    }
    let message = format!("a token signed in {principal} under the name {given}");
    write(app, Line { at: now, user: principal.to_string(), door, from: from.map(|a| a.to_string()), class: "access", statement: "sign in".into(), outcome: "ok", message: Some(message), ms: None });
}

type SignedAs = std::collections::HashMap<(String, String, &'static str, Option<std::net::IpAddr>), u64>; // (-> when last written)

/// Refusals naming no user of the lake written a minute from one client (security pass 2: 400 anonymous `/sso/…` calls
/// wrote 400 rows; audit 10-31 M6: as many with made-up user names did too).
const KNOCKS: u32 = 60;
const CLIENTS: usize = 10_000; // (the clients counted at once: when full, newcomers count together, and no count starts over)

#[derive(Default)]
struct Knocks {
    by: std::collections::HashMap<std::net::IpAddr, (u64, u32)>, // client's range -> its minute's start, refusals in it
    swept: u64,                                                  // (when the minutes that ended were last counted out)
}

/// What the audit log keeps for its lake: the writer of its rows, the refusals it counted by client (`knocked`), and when
/// it last named a token signed in under another name (`signed_as`).
#[derive(Default)]
pub struct Audit {
    knocked: std::sync::Mutex<Knocks>,
    signed_as: std::sync::Mutex<SignedAs>,
    writer: RwLock<Option<tokio::sync::mpsc::UnboundedSender<Line>>>,
    protected: std::sync::Mutex<Option<(u64, bool)>>, // (whether the lake is protected, as read at a rights version: `writes`)
}

impl Audit {
    /// Whether the lake is protected, as read at rights version `at` (None: not read at it).
    fn protected_at(&self, at: u64) -> Option<bool> {
        self.protected.lock().unwrap_or_else(|e| e.into_inner()).filter(|(v, _)| *v == at).map(|(_, p)| p)
    }
}

impl crate::lake_state::LakeState for Audit {
    const NAME: &'static str = "audit";
    const ABOUT: &'static str = "its audit log's writer, the refusals it counted by client, the tokens it saw signed in under another name, and whether the lake is protected (its row writes kept)";
    fn make() -> Self { Audit::default() }
}

/// The range a client's refusals are counted under: its address, an IPv6 one's /64 (what a network hands one machine).
fn range(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip.to_canonical() {
        std::net::IpAddr::V6(a) => std::net::IpAddr::V6((u128::from(a) & !(u64::MAX as u128)).into()),
        v4 => v4,
    }
}

/// Is a refusal at `now_ms` written: Some(false) yes, Some(true) yes and the last one written this minute, None no. Only
/// those naming no user of the lake are counted (`client` Some: its address, None when the door can't tell, counted under 0.0.0.0).
/// With it, the minutes that ended with refusals not written: (range, its minute's start, how many).
fn knocked(audit: &Audit, client: Option<Option<std::net::IpAddr>>, now_ms: u64) -> (Option<bool>, Vec<(String, u64, u32)>) {
    let Some(client) = client else { return (Some(false), vec![]) };
    let mut k = audit.knocked.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut ended = vec![];
    let shown = |ip: &std::net::IpAddr| if ip.is_ipv6() { format!("{ip}/64") } else { ip.to_string() };
    if now_ms.saturating_sub(k.swept) >= 60_000 || k.by.len() >= CLIENTS {
        k.swept = now_ms;
        k.by.retain(|ip, (since, n)| {
            let over = now_ms.saturating_sub(*since) >= 60_000;
            if over && *n > KNOCKS {
                ended.push((shown(ip), *since, *n - KNOCKS));
            }
            !over
        });
    }
    let unspecified = std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
    let key = client.map_or(unspecified, range);
    let key = if k.by.len() >= CLIENTS && !k.by.contains_key(&key) { unspecified } else { key };
    let (since, n) = k.by.entry(key).or_insert((now_ms, 0));
    if now_ms.saturating_sub(*since) >= 60_000 {
        if *n > KNOCKS {
            ended.push((shown(&key), *since, *n - KNOCKS));
        }
        (*since, *n) = (now_ms, 0);
    }
    *n += 1;
    let written = match *n {
        n if n < KNOCKS => Some(false),
        n if n == KNOCKS => Some(true),
        _ => None,
    };
    (written, ended)
}

/// A statement a joined page ran, as its node writes it (`page_records::record`, under the sign-in's name, as the door
/// `page-reported`): its line when its class is written, and always when refused.
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the node's half: `peers::records`)
pub(crate) fn page_statement(app: &App, by: &Principal, class: &'static str, sql: &str, outcome: &'static str, message: Option<String>, ms: i64) {
    if kept(classes(), class, outcome) {
        log(app, Some(by), class, redacted(sql, class), outcome, message, Some(ms));
    }
}

/// Whether a line of `class` and `outcome` is written, given the classes a node writes (`written`, and a refusal always).
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the node's half: `page_statement`)
fn kept(list: &[String], class: &str, outcome: &str) -> bool {
    !list.iter().any(|c| c == "off") && (outcome == "refused" || list.iter().any(|c| c == class || c == "all"))
}

/// A line the node writes as itself about a joined page's statements it did not record (`page_records::record`).
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the node's half: `peers::records`)
pub(crate) fn page_note(app: &App, message: String) {
    if on() {
        write(app, Line { at: crate::log::now_ms(), user: String::new(), door: "node", from: None, class: "access", statement: "page statements".into(), outcome: "refused", message: Some(message), ms: None });
    }
}

/// A request at the sharing door (`sharing.rs`), by a recipient: always written, as refusals are.
pub fn shared(app: &App, recipient: &str, from: Option<std::net::SocketAddr>, what: &str, outcome: &'static str, message: Option<String>) {
    if on() {
        write(app, Line { at: crate::log::now_ms(), user: format!("recipient {recipient}"), door: "sharing", from: from.map(|a| a.to_string()), class: "share", statement: what.to_string(), outcome, message, ms: None });
    }
}

/// A line, as `by` did it (none: the node).
/// The line an approval writes (E3, A5): class `role`, the plan's id and who approved it (`apply::approve`), whichever door asked.
pub(crate) fn approved(app: &App, by: &Principal, plan: &str, outcome: &'static str, message: Option<String>) {
    log(app, Some(by), "role", format!("APPROVE PLAN {plan}"), outcome, message, None);
}

fn log(app: &App, by: Option<&Principal>, class: &'static str, statement: String, outcome: &'static str, message: Option<String>, ms: Option<i64>) {
    let user = by.map_or(String::new(), |p| p.name.clone());
    let (door, from) = by.map_or(("node", None), |p| (p.door, p.from.map(|a| a.to_string())));
    write(app, Line { at: crate::log::now_ms(), user, door, from, class, statement, outcome, message, ms });
}

fn write(app: &App, line: Line) {
    if app.log.is_none() || !app.members.keeps_records() {
        return; // (a read-only node writes nothing: its own log says it; a joined page's node keeps the records)
    }
    let Ok(audit) = app.lake.state::<Audit>() else { return };
    let current = audit.writer.read().unwrap_or_else(|e| e.into_inner()).clone(); // (taken out before the write lock: no lock is held twice)
    let tx = match current {
        Some(tx) => tx,
        None => audit.writer.write().unwrap_or_else(|e| e.into_inner()).get_or_insert_with(|| crate::history::writer(app, TABLE, crate::ddl::Ddl::AuditLog, Duration::from_millis(50), batched)).clone(),
    };
    let _ = tx.send(line);
}

/// `batch` as a log writer takes it (`history::writer`: the history's looks ids up as it writes, `history::ids`).
fn batched<'a>(app: &'a App, lines: &'a [Line]) -> futures::future::BoxFuture<'a, Result<RecordBatch>> { Box::pin(async move { batch(app, lines) }) }

fn batch(app: &App, lines: &[Line]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&Line) -> Option<String>| Arc::new(lines.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let node = app.members.me().to_string();
    let arrays = vec![
        Arc::new(lines.iter().map(|l| Some(l.at as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef,
        text(&|l| Some(l.user.clone())),
        text(&|l| Some(l.door.to_string())),
        text(&|l| l.from.clone()),
        text(&|l| Some(l.class.to_string())),
        text(&|l| Some(l.statement.clone())),
        text(&|l| Some(l.outcome.to_string())),
        text(&|l| l.message.clone()),
        Arc::new(lines.iter().map(|l| l.ms).collect::<Int64Array>()) as ArrayRef,
        text(&|_| Some(node.clone())),
    ];
    Ok(RecordBatch::try_new(crate::answer::schema(&columns())?, arrays)?)
}

/// Is `sql` about the audit log, and may `scope` read it (the planning session's: a superuser's, `Scope::superuser`)? A
/// scope made without a principal is no one's, and is refused.
pub fn check(sql: &str, scope: &crate::rights::Scope) -> Result<bool> {
    if !sql.to_lowercase().contains("pondra.audit") {
        return Ok(false);
    }
    anyhow::ensure!(scope.superuser(), "permission denied: pondra.audit is the superusers'");
    Ok(true)
}

/// `pondra.audit` before its first row: the columns, no rows.
pub fn empty() -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    Ok(Arc::new(datafusion::datasource::MemTable::try_new(crate::query::read_schema(&columns())?, vec![vec![]])?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes_and_redaction() {
        assert_eq!(class("CREATE USER ana PASSWORD 'x'"), "role");
        assert_eq!(class("WITH d AS (DELETE FROM t WHERE id = 1 RETURNING *) INSERT INTO gone SELECT * FROM d"), "write"); // (11-01 audit M4)
        assert_eq!(class("WITH d AS (SELECT 1) SELECT * FROM d"), "read");
        assert_eq!(class("create or replace secret s (type s3, secret 'y')"), "role");
        assert_eq!(class("GRANT SELECT ON t TO ana"), "role");
        assert_eq!(class("/* a /* b */ GRANT */ SELECT 1"), "read"); // (a comment in a comment: its words are no statement's, 11-06 audit M7)
        assert_eq!(class("ALTER DATABASE prod SET (protected = false)"), "role");
        assert_eq!(class("ALTER DATABASE dev REFRESH t"), "ddl");
        assert_eq!(class("CREATE TABLE t (a INT)"), "ddl");
        assert_eq!((class("INSTALL words FROM 'https://x.org/words.wasm'"), class("force install words"), class("UNINSTALL words")), ("ddl", "ddl", "ddl"));
        assert_eq!((class("BACKUP DATABASE lake TO 's3://b/x'"), class("RESTORE TABLE t TO VERSION AS OF 3"), class("REFRESH MATERIALIZED VIEW m")), ("ddl", "ddl", "ddl"));
        assert_eq!(class("LOAD words"), "read");
        assert_eq!(class("insert into t values (1)"), "write");
        assert_eq!(class("CALL p(1)"), "function");
        assert_eq!(class("SELECT 1"), "read");
        assert_eq!(redacted("CREATE USER ana PASSWORD 'it''s' SUPERUSER", "role"), "CREATE USER ana PASSWORD '***' SUPERUSER");
        assert_eq!(redacted("INSERT INTO t VALUES ('a')", "write"), "INSERT INTO t VALUES ('a')");
        // (a comment first is still the statement it comments; a secret's values hidden however written)
        assert_eq!(class("/* x */ GRANT ALL ON t TO ana"), "role");
        assert_eq!(class("-- note\nCREATE USER ana PASSWORD 'x'"), "role");
        assert_eq!(redacted("CREATE SECRET s (TYPE s3, KEY_ID \"k\", SECRET xyz)", "role"), "CREATE SECRET s (TYPE s3, KEY_ID '***', SECRET '***')");
        assert_eq!(redacted("/* a */ create temporary secret t (type http, bearer_token 'a,b''c')", "role"), "/* a */ create temporary secret t (type http, bearer_token '***')");
        // (MySQL's `/*! … */`: its words are classed as the parser reads them, code, so a statement hidden in one is never a read, 11-07)
        assert_eq!(class("SELECT 1 AS x /*! ; DROP TABLE t */"), "ddl");
        assert_eq!(class("/*! GRANT ALL ON t TO ana */ SELECT 1"), "role");
        assert_eq!(class("SELECT 1; /*! DELETE FROM t */"), "write");
        assert_eq!(class("SELECT 1 /*! ; SELECT pondra.start('j') */"), "function");
        let hidden = "SELECT 1 /*! ; CREATE USER ana PASSWORD 'x' */";
        assert_eq!((class(hidden), redacted(hidden, class(hidden)).as_str()), ("role", "SELECT 1 /*! ; CREATE USER ana PASSWORD '***' */"));
        assert_eq!(class("SELECT /*! 1 + */ 2"), "read");
        assert_eq!((class("SELECT '/*! ; DROP TABLE t */'"), class("/* /*! DROP TABLE t */ */ SELECT 1")), ("read", "read"));
    }

    /// A joined page's line is written by its node by the node's own classes (`page_statement`): with the read class off, an ok
    /// SELECT is no audit line (its history row is kept all the same), a DDL is one, and a refusal always is.
    #[test]
    fn a_pages_line_is_written_by_the_nodes_classes_and_a_refusal_always() {
        let list = |s: &str| s.split(',').map(str::to_string).collect::<Vec<_>>();
        let node = list("role,ddl,function,write");
        assert!(!kept(&node, "read", "ok"), "the read class off: an ok SELECT is no line");
        assert!(kept(&node, "ddl", "ok"), "a DDL the node's class writes");
        assert!(kept(&node, "read", "refused"), "a refusal is written whatever its class");
        assert!(!kept(&list("off"), "ddl", "ok"), "off writes nothing at all");
        assert!(kept(&list("all"), "read", "ok"), "all writes every class");
    }

    /// A client statement holds its reading while it runs, until a statement of its own begins; each of those holds its own
    /// while it runs, so between them, and after its last, the call holds nothing (12-15 audit L8: a procedure that loops
    /// for hours holds no file let go of since it began).
    #[tokio::test]
    async fn a_calls_reading_goes_when_a_statement_of_its_own_begins() {
        let r = Arc::new(<crate::readings::Readings as crate::lake_state::LakeState>::make());
        assert!(!round(), "outside a statement: no call");
        called(r.begin(), async {
            assert!(r.oldest().is_some(), "the call holds while it runs");
            for _ in 0..2 {
                assert!(round(), "inside it: a round of its own");
                let own = r.begin(); // (the round's own, as `statement` takes it)
                assert!(r.oldest().is_some(), "a round holds while it runs");
                drop(own);
                assert_eq!(r.oldest(), None, "between rounds the call holds nothing");
            }
        })
        .await;
        let held = r.begin();
        called(held, async { assert!(r.oldest().is_some(), "a statement that runs none of its own holds to its end") }).await;
        assert_eq!(r.oldest(), None, "and ends with it");
    }

    #[tokio::test]
    async fn a_statements_flag_is_set_only_when_its_work_is_dropped() {
        assert!(stop().is_none(), "no flag outside a statement");
        let done = Arc::new(AtomicBool::new(false));
        let seen = stoppable(done.clone(), async { stop().expect("the statement's flag") }).await;
        assert!(Arc::ptr_eq(&seen, &done), "the work sees its statement's flag");
        assert!(!done.load(Ordering::Relaxed), "a statement whose work finishes leaves its flag unset");
        let early = Arc::new(AtomicBool::new(false));
        let cut = tokio::time::timeout(Duration::from_millis(10), stoppable(early.clone(), std::future::pending::<()>())).await;
        assert!(cut.is_err());
        assert!(early.load(Ordering::Relaxed), "a statement its timeout drops sets its flag");
    }

    #[test]
    fn a_client_has_its_refusals_naming_no_user_written_up_to_sixty_a_minute_and_the_rest_counted() {
        let audit = Audit::default();
        let (ip, other) = (Some("203.0.113.7".parse().unwrap()), Some("203.0.113.8".parse().unwrap()));
        let said: Vec<_> = (0..KNOCKS + 5).map(|_| knocked(&audit, Some(ip), 1_000).0).collect();
        assert!(said[..KNOCKS as usize - 1].iter().all(|s| *s == Some(false)), "the first 59 written");
        assert_eq!(said[KNOCKS as usize - 1], Some(true), "the 60th written, saying the rest are counted");
        assert!(said[KNOCKS as usize..].iter().all(Option::is_none), "the rest of the minute not written");
        assert_eq!(knocked(&audit, Some(other), 1_000).0, Some(false), "another client counts apart");
        assert_eq!(knocked(&audit, None, 1_000).0, Some(false), "one that names a user is always written");
        let (written, counted) = knocked(&audit, Some(ip), 61_000);
        assert_eq!(written, Some(false), "a new minute, written again");
        assert_eq!(counted, vec![("203.0.113.7".to_string(), 1_000, 5)], "the minute that ended: a count of the 5 not written");
        let v6 = |s: &str| Some(s.parse().unwrap());
        for _ in 0..KNOCKS {
            knocked(&audit, Some(v6("2001:db8:0:1::1")), 1_000);
        }
        assert_eq!(knocked(&audit, Some(v6("2001:db8:0:1:ffff::2")), 1_000).0, None, "an IPv6 client's /64 counts as one");
        assert_eq!(knocked(&audit, Some(v6("2001:db8:0:2::1")), 1_000).0, Some(false), "the next /64 apart");
    }

    #[tokio::test]
    async fn a_guarded_stream_dropped_after_one_item_sets_its_flag() {
        let flag = Arc::new(AtomicBool::new(false));
        let mut rows = Box::pin(guarded(flag.clone(), futures::stream::iter([1, 2, 3])));
        assert_eq!(rows.next().await, Some(1));
        drop(rows);
        assert!(flag.load(Ordering::Relaxed), "a stream its client drops after one of its three items sets its flag");
    }

    #[tokio::test]
    async fn a_guarded_stream_read_to_its_end_leaves_its_flag_unset() {
        let flag = Arc::new(AtomicBool::new(false));
        let rows: Vec<i32> = guarded(flag.clone(), futures::stream::iter([1, 2, 3])).collect().await;
        assert_eq!(rows, vec![1, 2, 3]);
        assert!(!flag.load(Ordering::Relaxed), "a stream read to its end leaves its flag unset");
    }

    #[tokio::test]
    async fn a_guarded_stream_never_polled_and_dropped_sets_its_flag() {
        let flag = Arc::new(AtomicBool::new(false));
        drop(guarded(flag.clone(), futures::stream::iter([1, 2, 3])));
        assert!(flag.load(Ordering::Relaxed), "a stream dropped unpolled sets its flag: its statement was dropped unfinished");
    }
}
