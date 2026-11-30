//! Runs one statement for any door: the steps every door used to run before the engine, in one place. A door reads
//! its wire into a `Request`, calls `run` with how it asks and what its encoding needs, and writes the `Answer` back
//! in its own encoding (HTTP's, `HttpWire`, is here, as `sql` is). A plain query is answered by a key lookup, a remembered answer or a
//! run; anything else is a script. The steps every `/sql` takes are here too (`sql`), for every door that reads one.

use crate::audit;
use crate::routines::{self, Request, Who};
use crate::app::{App, Kept};
use crate::temp;
use anyhow::Result;
use bytes::Bytes;
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

/// How a door asks, beyond the text: a write's `job`, where it may run, and how fresh it must be.
pub struct How<'a> {
    pub job: Option<&'a str>,    // writes: a retry with the same job id is applied once
    pub spread: Option<&'a str>, // "1": run across the cluster even for small tables; "0": only here
    pub after: Option<u64>,      // read-your-writes: first wait until this node has seen segment `after` (from an ack)
    pub stale: Option<Duration>, // accept a cached result up to this old (see `Results`)
}

impl How<'_> {
    /// Asking nothing beyond the text: no job, where the node decides, as fresh as it is.
    pub const NONE: How<'static> = How { job: None, spread: None, after: None, stale: None };
}

/// What a door's wire needs from the core's path, and nothing more.
pub trait Wire: Send + Sync {
    /// What this door's own caller takes: HTTP's `Rendered`, Postgres's and Flight's batches, MCP's JSON.
    type Own: Send;
    /// The results cache's name for this encoding (the key's start); None keeps nothing, and `remembers` isn't asked.
    fn kept_as(&self) -> Option<Cow<'_, str>>;
    /// This caller's answer from the rows, and the bytes to keep and share (None: not kept), as `App::remembered`'s
    /// run gives them. It runs inside `audit::statement`, so a refusal while writing the answer is the statement's.
    fn encode(&self, rows: Vec<RecordBatch>) -> Result<(Option<Bytes>, Self::Own)>;
    /// Does a key lookup's JSON answer this wire as it is (`serve::point_sql`: HTTP's JSON)?
    fn takes_point_json(&self) -> bool {
        false
    }
    /// The format a query's answer is handed over in, in pieces, as its plan makes them (`query::arm`); None: collected.
    fn pieces(&self, _query: &str) -> Option<Option<&str>> {
        None
    }
}

/// What `run` gives its door: the wire's own bytes (a key lookup's, or another run's remembered answer), this run's
/// answer as the wire's `encode` made it, the rows for the door to write (a script's last answer), a statement's
/// outcome that isn't rows, or `Sent`: the answer went to the door in pieces as its plan made them (`query::handed`).
pub enum Answer<O> {
    Kept(Bytes),
    Own(O),
    Rows(Vec<RecordBatch>),
    Done(Value),
    Sent,
}

/// Runs one statement a door was sent, for `who`, as `how` asks, and gives its answer as `wire` encodes it. It is read in
/// a context of its own (`context::scope`), and a script's statements each in theirs (`routines::one`). An error that
/// stood at a spot in the text as sent says where (`parsed::located`, E1). Every door's entry, and through `run_rows`
/// every caller's inside the node: no other runs SQL from its start (step 8, l6/step8-run-plan.md; `only_run_starts_sql`).
pub async fn run<W: Wire>(app: &App, req: Request, how: How<'_>, who: Who, wire: &W) -> Result<Answer<W::Own>> {
    let sent = req.sql.clone();
    crate::context::scope(run_in(app, req, how, who, wire)).await.map_err(|e| crate::parsed::located(&sent, e))
}

async fn run_in<W: Wire>(app: &App, mut req: Request, how: How<'_>, who: Who, wire: &W) -> Result<Answer<W::Own>> {
    let read = in_its_language(crate::set::language(), &mut req)?; // (phase 1: the session's language read once, as the request arrives; what follows reads Pondra's SQL)
    Ok(match ran(app, req, how, who, wire, !read).await? {
        Ran::Plain(answer) => answer,
        Ran::Script(whole) => match whole.status.said {
            Some(v) => Answer::Done(v),
            None => Answer::Rows(whole.rows),
        },
    })
}

/// `run` for a caller inside the node that takes the answer whole: a task's tick, a file's or a notebook's SQL, a
/// project's apply and its tests, Iceberg's REST, MCP's procedure tools. Its SQL is Pondra's, as stored or made, so no
/// session's language reads it (phase 1 is a door's: a procedure a Spark session calls runs as written). Nothing it
/// asks is answered from a door's results cache or kept in one (`Rows`).
pub async fn run_rows(app: &App, req: Request, how: How<'_>, who: Who) -> Result<crate::answer::Whole> {
    let sent = req.sql.clone(); // (an error that stood at a spot in the text as sent says where, as `run` says it: `parsed::located`)
    match crate::context::scope(ran(app, req, how, who, &Rows, true)).await.map_err(|e| crate::parsed::located(&sent, e))? {
        Ran::Plain(answer) => answer.whole(),
        Ran::Script(whole) => Ok(whole),
    }
}

/// The wire of a caller that takes the rows (`run_rows`, MCP's write tool): no results cache's name, so nothing is
/// remembered under a door's key or answered from one; no pieces.
pub struct Rows;

impl Wire for Rows {
    type Own = Vec<RecordBatch>;
    fn kept_as(&self) -> Option<Cow<'_, str>> { None }
    fn encode(&self, rows: Vec<RecordBatch>) -> Result<(Option<Bytes>, Vec<RecordBatch>)> { Ok((None, rows)) }
}

impl Answer<Vec<RecordBatch>> {
    /// The answer `Rows` gave, whole: its rows, or what a statement that isn't a query said.
    pub fn whole(self) -> Result<crate::answer::Whole> {
        match self {
            Answer::Own(rows) | Answer::Rows(rows) => Ok(crate::answer::Whole::rows(rows)),
            Answer::Done(said) => Ok(crate::answer::Whole::done(said)),
            Answer::Kept(_) | Answer::Sent => anyhow::bail!("an answer kept or sent in pieces, which a caller of rows never asks for"),
        }
    }
}

/// What a request ran as: one plain statement, its answer as its wire made it; or a script, its last answer whole.
enum Ran<O> {
    Plain(Answer<O>),
    Script(crate::answer::Whole),
}

/// Phases 2 to 8 on a request in Pondra's SQL: read-your-writes' wait, then one plain statement through the plain path
/// (the point lookup, the front, its class, the gate, the remembered answer, the run, its record), or anything else as
/// a script whose statements each take theirs (`routines::script`). `as_sent`: the text is the caller's own (no language
/// read changed it), so a plan error may say where it stood: a plain statement's (`spanned`), or a script's statement's
/// (`codes::placed`), E1.
async fn ran<W: Wire>(app: &App, req: Request, how: How<'_>, who: Who, wire: &W, as_sent: bool) -> Result<Ran<W::Own>> {
    if let Some(seg) = how.after {
        let mut hwm = app.lake.hwm.subscribe();
        let _ = tokio::time::timeout(Duration::from_secs(30), async { while app.lake.visible() < seg { hwm.changed().await.ok()?; } Some(()) }).await;
    }
    if req.params.is_empty() && req.tables.is_empty() && req.views.is_empty() {
        if let Some((sent, one)) = plain_of(app, &req.sql, &who.scope).await? {
            if !crate::txn::open() {
                crate::query::mark("request read and checked");
                let answer = audit::statement(app, who.by.as_ref(), &sent, query(app, &one, &how, who.files, &who.scope, wire)).await; // (the audit log and history keep it as it was sent)
                // (a place in its plan is one in the caller's text when no language read changed it, and the door and the
                // front left the text as it came, or changed only its tree: E1)
                return answer.map(Ran::Plain).map_err(|e| match as_sent {
                    true => spanned(&req.sql, &sent, one.sent, e),
                    false => e,
                });
            }
        }
    }
    // A script sent without a session is one of its own while it runs: its SET, PREPARE, BEGIN
    // and temporary tables last to its end.
    let own = (temp::current().is_none() && routines::split(&req.sql).len() > 1).then(|| temp::of_script(who.name()));
    let tables = Arc::new(req.tables);
    let script = crate::query::SENT.scope(tables, routines::script(app, &req.sql, &req.params, &req.views, who, how.job.map(str::to_string)));
    let out = match &own {
        Some(s) => temp::SESSION.scope(temp::named(&app.lake, Some(s.clone())), script).await,
        None => script.await,
    };
    own.inspect(|s| {
        if let Some(at) = temp::sessions(&app.lake) {
            at.end(s);
        }
    });
    // (a statement's plan's spot, counted in the script's text (`codes::lifted`), is one in the caller's where no
    // language read changed it: E1)
    let out = out.map_err(|e| match as_sent {
        true => crate::codes::placed(e, &req.sql),
        false => e,
    });
    Ok(Ran::Script(out?.whole().await?))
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

/// A request as Pondra's SQL: its text and each of its frames read in `language` (the session's as it arrives:
/// `set::language`), so a frame answers as the same query sent alone does. Each door that runs a request reads it here.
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

/// A request's text in a language (`languages.rs`, the session's as it arrives: `set::language`) as Pondra's SQL: each
/// statement read by the language's parse and printed (`text::text_kept`, so the front takes its tree and doesn't parse
/// the print). A statement that sets the session's language (`set::language_change`) has the statements after it read
/// in that one, as each would be sent on its own; one that lets the session's own go, in the node's (`set::node_language`).
/// A text the language's grammar refuses is refused in its words (42601). Pondra's own statements are read as written in
/// every language (`pondra_s_own`). None: Pondra's SQL throughout, or the cluster's own call (`auth::operator`), which is.
/// Not a routine's or a task's body, kept as Pondra's SQL: those run as they are (`routines::one`).
pub(crate) fn in_language(name: &str, sql: &str) -> Result<Option<String>> {
    let languages = crate::languages::get();
    let other = |name: &str| languages.named(name).filter(|l| !std::ptr::eq(*l, &crate::parsed::LANGUAGE));
    let mut language = other(name);
    if (language.is_none() && !sql.contains(';')) || crate::auth::operator() {
        return Ok(None); // (one statement in Pondra's SQL: as written)
    }
    let mut read = false;
    let mut out = vec![];
    for one in routines::split(sql) {
        let one = one.trim();
        if pondra_s_own(one) {
            if let Some(to) = crate::set::language_change(one) {
                language = match to.as_deref() {
                    Some(name) => other(name),
                    None => other(crate::set::node_language()),
                };
            }
            // (what it carries, in the session's language: DECLARE's query, PREPARE's statement, COPY's query, a
            // variable's value, so a cursor's or a prepared query's answer is the one the query sent alone gives, 11-13 audit H1)
            let carried = language.zip(carried(one)).map(|(l, (from, to, value))| read_carried(l, &one[from..to], value).map(|c| (from, to, c)));
            match carried.transpose()? {
                Some((from, to, c)) if c != one[from..to] => {
                    read = true;
                    out.push(format!("{}{c}{}", &one[..from], &one[to..]));
                }
                _ => out.push(one.to_string()),
            }
            continue;
        }
        let Some(l) = language else {
            out.push(one.to_string());
            continue;
        };
        read = true;
        out.push(match (l.parse)(one) {
            Ok(stmts) => crate::text::text_kept(stmts),
            Err(e) if e.downcast_ref::<datafusion::sql::sqlparser::parser::ParserError>().is_some() => return Err(crate::codes::coded("42601", format!("{e:#}"))),
            Err(e) => return Err(e),
        });
    }
    Ok(read.then(|| out.join(";\n")))
}

/// Where the statement or value one of Pondra's own statements carries stands in it (`from..to`), and whether it is a
/// value: `DECLARE c [options] CURSOR [WITH[OUT] HOLD] FOR query`, `PREPARE p [(types)] AS statement`, `COPY (query) TO …`,
/// and a variable's value (`$v = …`, `SET [VARIABLE] $v = …`, `DECLARE $v [type] = …`).
fn carried(one: &str) -> Option<(usize, usize, bool)> {
    use std::sync::LazyLock;
    static DECLARE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?is)^declare\s+(?:"[^"]+"|\w+)\s+(?:\w+\s+)*?cursor\s+(?:with(?:out)?\s+hold\s+)?for\s+"#).expect("a regex"));
    static PREPARE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?is)^prepare\s+(?:"[^"]+"|\w+)\s*(?:\([^)]*\))?\s*as\s+"#).expect("a regex"));
    static COPY: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^copy\s*\(").expect("a regex"));
    static VALUE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^(?:\$|set\s+\$|set\s+variable\s+\$?|declare\s+(?:parameter\s+)?\$)[a-z_]\w*\b[^=;]*?(?::=|=|\bto\b|\bdefault\b)\s*").expect("a regex"));
    let s = crate::text::first_word(one);
    let lead = one.len() - s.len();
    let end = one.trim_end().trim_end_matches(';').trim_end().len();
    let after = |m: regex::Match| lead + m.end();
    if let Some(m) = DECLARE.find(s).or_else(|| PREPARE.find(s)) {
        return Some((after(m), end, false)).filter(|(from, to, _)| from < to);
    }
    if let Some(m) = COPY.find(s) {
        let close = crate::text::closing(&s[m.end() - 1..])?;
        return Some((after(m), lead + m.end() - 1 + close, false));
    }
    VALUE.find(s).map(|m| (after(m), end, true)).filter(|(from, to, _)| from < to)
}

/// What one of Pondra's own statements carries (`carried`), read with `l`'s parse and printed as Pondra's SQL: a
/// statement as it is, a value as the one item of `SELECT value`.
fn read_carried(l: &crate::languages::Language, text: &str, value: bool) -> Result<String> {
    use datafusion::sql::sqlparser::ast::{SelectItem, SetExpr, Statement};
    let refused = |e: anyhow::Error| match e.downcast_ref::<datafusion::sql::sqlparser::parser::ParserError>() {
        Some(_) => crate::codes::coded("42601", format!("{e:#}")),
        None => e,
    };
    if !value {
        return (l.parse)(text).map(|stmts| stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join(";\n")).map_err(refused);
    }
    let stmts = (l.parse)(&format!("SELECT {text}")).map_err(refused)?;
    let item = match &stmts[..] {
        [Statement::Query(q)] => match q.body.as_ref() {
            SetExpr::Select(s) if s.projection.len() == 1 => match &s.projection[0] {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e.to_string()),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    Ok(item.unwrap_or_else(|| text.to_string()))
}

/// `sql` in the session's language (`set::language`) as Pondra's SQL (`in_language`): what `run` takes, and what a door's
/// look before the run reads (Flight plans a query's schema from it).
pub(crate) fn as_pondra(sql: &str) -> Result<Cow<'_, str>> {
    Ok(in_language(crate::set::language(), sql)?.map_or(Cow::Borrowed(sql), Cow::Owned))
}

/// Pondra's own statements, read as written whatever language a session's SQL is in: a session's (SET, SHOW, RESET,
/// PREPARE, DISCARD, USE, …, a `$variable`'s), a transaction's, a cursor's (DECLARE … CURSOR, FETCH, MOVE, CLOSE),
/// CHECKPOINT, and the statements section's (`statements::claims`: COPY, ATTACH, CREATE SEQUENCE, …).
pub(crate) fn pondra_s_own(one: &str) -> bool {
    crate::set::is(one) || crate::text::head(one).eq_ignore_ascii_case("show") || crate::text::control(one).is_some() || crate::vars::change(one).is_some()
        || crate::cursors::of(one).is_some() || crate::write::checkpoint(one) || crate::statements::claims(one)
}

/// The text as sent, when it is one statement that is no variable's change and no script: the first half of the test
/// `run` makes of a request for a plain query. `pondra sql` makes it of its argument too (cli.rs).
pub(crate) fn single_statement(sql: &str) -> Option<String> {
    let [one] = &routines::split(sql)[..] else { return None };
    (crate::vars::change(sql).is_none() && !crate::script::is(sql)).then(|| one.clone())
}

/// The second half, on the statement once its `$name`s and functions are expanded: none of a checkpoint, a procedure's
/// CALL, a write, transaction control, a setting or several statements. Such a statement is answered from a read, and a
/// `pondra sql` process leaves it to a guest that reads (`node::Guest::Reads`).
pub(crate) fn plain_statement(one: &str) -> bool {
    !crate::write::checkpoint(one) && !routines::runs_procedure(one) && crate::write::parse(one).is_none() && !routines::several(one) && crate::text::control(one).is_none() && !crate::set::is(one) && crate::with_writes::of(one).is_none()
}

/// Does `sql` only read, as `pondra sql` asks it: one plain statement (`single_statement`, `plain_statement`), or an
/// export (`COPY … TO`)? Then its process opens a guest that reads (`node::Guest::Reads`), and claims nothing; anything
/// else may write. The sim's guest asks the same (`sim::cluster::Cluster::guest`).
pub(crate) fn reads_only(sql: &str) -> bool {
    single_statement(sql).is_some_and(|one| plain_statement(&one)) || matches!(crate::write::parse(sql), Some(crate::write::Stmt::CopyTo(..)))
}

/// A plain query's text as sent, and the statement it runs as (its `$name`s and macros expanded, `vars::bound` and
/// `expand`): the pair when `sql` is one plain statement (`single_statement`, `plain_statement`); None for a script, a
/// change or a write, which `run` runs whole. Flight plans a query from the second half without running it.
pub(crate) async fn plain_of(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<Option<(String, crate::front::Expanded)>> {
    let Some(sent) = single_statement(sql) else { return Ok(None) };
    crate::query::mark("one statement");
    let bound = crate::vars::bound(&sent)?;
    let mut one = routines::expand_front(&app.lake, &bound, scope).await?; // (`$name`: the session's variables)
    one.sent = one.sent.and(crate::codes::Places::of(&bound, &sent)); // (a variable's value in its place: a place in the text is no longer the caller's)
    crate::query::mark("front");
    let plain = plain_statement(&one.text);
    crate::query::mark("classified");
    Ok(plain.then_some((sent, one)))
}

/// What a statement's answer will be, found without running it (`describe`).
pub enum Described {
    /// A query: the columns of its rows, planned for the caller.
    Rows(datafusion::arrow::datatypes::SchemaRef),
    /// A write sent as a query (DB-API's `execute`): its answer is the count it wrote, once it has run.
    Count,
    /// Known only by running it: a CALL or DO, a write with RETURNING, several statements.
    Runs,
}

/// What `sql`'s answer will be, without running it, as `scope` would be answered: Flight's GetFlightInfo asks it (and a
/// prepared statement's Describe may). Phase 1 (the session's language), then for one plain statement the front and its
/// class (`plain_of`) and its plan, refused as its run would be; nothing runs, and nothing is audited. It is read as a
/// statement of its own (`context::scope`), as `run` reads one: what the front makes for its plan is kept there, so a
/// `pondra.diff_steps` call is planned, not counted (11-30 audit M5).
pub async fn describe(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<Described> {
    crate::context::scope(describe_in(app, sql, scope)).await
}

async fn describe_in(app: &App, sql: &str, scope: &crate::rights::Scope) -> Result<Described> {
    let read = as_pondra(sql)?;
    if routines::runs_procedure(&read) || crate::returning::of(&read).is_some() {
        return Ok(Described::Runs);
    }
    match crate::write::parse(&read) {
        Some(crate::write::Stmt::Refused(code, why)) => return Err(crate::codes::coded(code, why)), // (refused in its own words, as its run is: 11-30 audit L11)
        Some(_) => return Ok(Described::Count),
        None => {}
    }
    Ok(match plain_of(app, &read, scope).await? {
        Some((_, one)) => Described::Rows(crate::with_writes::planned(app, &one.text, scope).await?),
        None => Described::Runs,
    })
}

/// Changes data, the lake or a transaction (INSERT, CREATE, CALL, EXECUTE TASK, CHECKPOINT, BEGIN…) in any of `sql`'s
/// statements: anything but a query, or a setting or variable of the session's own, and a query that moves a sequence
/// (`nextval`, `setval`). A read door (MCP's query tool, a Flight ticket) refuses it by name, as Postgres's read-only
/// transaction does. (What it takes is listed, not what it refuses, so a statement kind added later is refused until it
/// is called a read.)
pub(crate) fn is_write(sql: &str) -> bool {
    routines::split(sql).iter().any(|one| crate::seq::calls(one) || !(plain_statement(one) || crate::set::is(one) || crate::vars::change(one).is_some()))
}

/// The refusal a statement of `sql` gets at every door that runs it, if one is refused by its words (`write::parse`'s
/// `Refused`, as `routines::one_of` raises it: its code and its words). A read-only door asks it of a text `is_write`
/// says writes, so EXPORT DATABASE or ALTER TOKEN answers why it is refused, not "use the write tool" (25006).
pub(crate) fn refused(sql: &str) -> Option<anyhow::Error> {
    routines::split(sql).iter().find_map(|one| match crate::write::parse(one) {
        Some(crate::write::Stmt::Refused(code, why)) => Some(crate::codes::coded(code, why)),
        _ => None,
    })
}

/// Step 2's inside, on a statement already expanded (`run` makes it, inside `audit::statement`): the key lookup, the
/// remembered answer or the run, on the front's `Expanded` (its text is the key and what is audited).
pub(crate) async fn query<W: Wire>(app: &App, front: &crate::front::Expanded, how: &How<'_>, files: bool, scope: &crate::rights::Scope, wire: &W) -> Result<Answer<W::Own>> {
    let one = front.text.as_str();
    if wire.takes_point_json() && !crate::temp::mentioned(one) {
        if let Some(body) = crate::serve::point_sql(&app.lake, one, scope).await? {
            return Ok(Answer::Kept(body.into())); // a key lookup: no planning (of the columns its caller may read: `serve::point`)
        }
    }
    // The program that started the node (`files`) has its answers remembered apart, run with its
    // rights: a file here it reads is named in the statement as expanded, or in a view it reads, and
    // so never remembered.
    let remembered = match wire.kept_as() {
        Some(_) if scope.max_rows().is_some() => None, // (a cut answer says so each time it is asked: `answer::cut`)
        Some(kept) => app.remembers(one, scope).await.map(|version| (kept, version)),
        None => None,
    };
    let Some((kept, version)) = remembered else {
        crate::query::mark("answer kept?");
        return Ok(run_once(app, how, front, files, scope, wire).await?.1);
    };
    // (a user granted some tables: kept under what it may read, `Scope::key`, so an answer made under other grants is never its)
    let key = format!("{kept}|{}|{}|{}|{one}", how.spread.unwrap_or(""), if files { "owner" } else { "" }, scope.key());
    let stale = how.stale.filter(|_| how.after.is_none()); // (read-your-writes wins)
    Ok(match app.remembered(key, one, version, stale, scope, || run_once(app, how, front, files, scope, wire)).await? {
        Kept::Bytes(body) => Answer::Kept(body),
        Kept::Own(answer) => answer,
    })
}

/// One run of the query, as `remembered` runs it for everyone asking at the same moment: the answer encoded for the wire
/// (inside the statement's audit), with the bytes to keep when it has them; `Sent` when the plan already handed the
/// answer to the door.
async fn run_once<W: Wire>(app: &App, how: &How<'_>, front: &crate::front::Expanded, files: bool, scope: &crate::rights::Scope, wire: &W) -> Result<(Option<Bytes>, Answer<W::Own>)> {
    let batches = {
        // (an answer in a format that streams may be sent to the door from its plan: `query::collect_or_send`)
        let _armed = wire.pieces(&front.text).map(crate::query::arm);
        crate::app::answering(async {
            match files {
                true => app.query_as(&crate::sys::planned(&front.text)?, Some("0"), true, scope).await, // (a file here: this node only)
                false => app.query_front(front, &[], how.spread, scope).await, // (phase 6, step 8)
            }
        })
        .await?
    };
    if crate::query::handed().is_some() {
        return Ok((None, Answer::Sent)); // (its answer went to the door in pieces as its plan made them)
    }
    let (keep, own) = wire.encode(batches)?;
    crate::query::mark("answer rendered");
    Ok((keep, Answer::Own(own)))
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

/// A statement the node stopped for memory fails its session's transaction, as an error does (`txn::failed`): the session is
/// found as `sql` finds it, for the caller that asked. Each door that stops one calls it (HTTP's `guard`, a page's `lake_sql`).
pub fn failed_for_memory(who: crate::auth::Principal, headers: &http::HeaderMap, lake: &crate::store::Lake) {
    let session = crate::temp::of(lake, headers, &who.name).ok().flatten();
    if let Some(s) = session {
        crate::temp::SESSION.sync_scope(crate::temp::named(lake, Some(s)), || crate::txn::failed(crate::oom::OOM));
    }
}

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
    let text = serde_json::to_string(&kept).ok()?;
    let ascii: String = text.chars().map(|c| if c.is_ascii() && !c.is_ascii_control() { c.to_string() } else { c.encode_utf16(&mut [0; 2]).iter().map(|u| format!("\\u{u:04x}")).collect() }).collect();
    Some(ascii)
}

/// What one `/sql` request answers, by any door that reads one (the HTTP door, a page): its reply, the notices its
/// statements said, and its session, which the door says it holds while it has temporary tables (`temp::Sessions::holds`).
pub struct Said {
    pub reply: anyhow::Result<Reply>,
    pub heard: Vec<crate::answer::Notice>,
    pub session: Option<String>,
}

/// A `/sql` answer: rows as its wire renders them, or a statement's outcome that isn't rows (JSON).
pub enum Reply {
    Rendered(Rendered),
    Done(Value),
}

/// An answer as the HTTP door sends it: rendered whole (what `Results` keeps and the others asking at
/// the same moment share), or as a body in pieces, for an answer too big to render as one, or
/// `Sent`: its answer went to the door in pieces as its plan made them (`query::collect_or_send`), and the
/// door already has its body (`sql`).
pub enum Rendered {
    Whole(Bytes),
    /// An answer already collected, sent in pieces of about 1 MB of Arrow, each written as `render` writes its rows
    /// (`query::hand_out`), so the pieces together are the answer's bytes. The first piece is written before the body
    /// starts, so a format that can't write the answer's columns (a list in CSV) is refused as `render` refuses it,
    /// with its message; a failure later cuts the body short. (The door sends it: `server::pieces`.)
    Pieces(crate::answer::Answer),
    Sent,
}

/// `f` in the scope a `/sql` request's statement runs in: its session's temporary tables, views and variables (`session`), and
/// the variables of the code a lent token runs for (`vars`). A page's fallback (`page::node_part`) reads a statement's names in it too.
pub(crate) async fn scoped<F: std::future::Future>(session: Option<crate::temp::Named>, vars: Option<crate::vars::Lent>, f: F) -> F::Output {
    crate::vars::within(vars, temp::SESSION.scope(session, f)).await
}

/// One `/sql` request (its query, its headers, its body), for `role`, planned for `by`, the principal its door signed in, with every
/// step a `/sql` takes around `statement::run` (the session, the owner's files, …): server.rs's `sql`, moved.
pub async fn sql(app: App, p: SqlParams, role: crate::auth::Role, by: crate::auth::Principal, headers: http::HeaderMap, body: Bytes) -> Said {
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
    let go = crate::query::HELD.scope(Default::default(), scoped(named, vars.clone(), crate::ext::scope(files, crate::pg_catalog::speaking(postgres, Box::pin(sql_as(app, p, role, by, headers, body))))));
    // (`guard` gave this request its principal and its apply flag, outside this handler: a request whose answer is
    // handed over runs on after it, and its history and audit still need who asked: the rest runs aside as its caller,
    // `auth::caller`)
    let applying = crate::protect::APPLYING.try_with(|_| ()).is_ok();
    let applied = async move { if applying { crate::protect::APPLYING.scope((), go).await } else { go.await } };
    // (a lent token's code holds a slot: what it calls takes none; traced with PONDRA_TRACE_QUERY; boxed where it is made: `query::told`)
    let statement = Box::pin(crate::query::traced(crate::python::holder(vars.is_some(), applied)));
    // (what it said before its first piece is in the header; what it says later goes with its answer's End)
    match crate::query::told(&node, statement, true, ended).await {
        (crate::query::Told::Done(out), heard) => Said { reply: out, heard, session },
        (crate::query::Told::Handed(h), heard) => Said { reply: Ok(Reply::Rendered(Rendered::Pieces(h))), heard, session },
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

/// `sql`'s statement, as HTTP asks it: its text as its content type says (`routines::Request`), how it asks (`How`), and who.
async fn sql_as(app: App, p: SqlParams, role: crate::auth::Role, by: crate::auth::Principal, headers: http::HeaderMap, body: Bytes) -> anyhow::Result<Reply> {
    let kind = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default();
    let req = crate::routines::Request::read(kind, &body)?;
    // (a Python procedure's own calls, through the token lent to it; anyone else's is a first call)
    let lent = crate::auth::lent(&app.lake, crate::auth::Credential::of_headers(&headers).token()).is_some();
    let depth = headers.get("x-pondra-depth").filter(|_| lent).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0);
    let who = Who { depth, ..Who::signed(by, role, owner(&app.lake, &app.auth, &headers)) };
    let how = How { job: p.job.as_deref(), spread: p.spread.as_deref(), after: p.after, stale: p.stale_ms.map(Duration::from_millis) };
    Ok(match crate::statement::run(&app, req, how, who, &HttpWire(&p, &app.lake)).await? {
        Answer::Kept(body) => Reply::Rendered(Rendered::Whole(body)),
        Answer::Own(r) => Reply::Rendered(r),
        Answer::Rows(batches) => Reply::Rendered(answer(&batches, &p, &app.lake)?),
        Answer::Done(v) => Reply::Done(v),
        Answer::Sent => Reply::Rendered(Rendered::Sent),
    })
}

/// HTTP's encoding of an answer, for `statement::run`: JSON (or the format `?format=` names), with the console's typed
/// first page of `?rows=` rows.
struct HttpWire<'a>(&'a SqlParams, &'a crate::store::Lake);

impl Wire for HttpWire<'_> {
    type Own = Rendered;
    fn kept_as(&self) -> Option<Cow<'_, str>> {
        // (the key starts with the format, JSON when none is given, then a typed first page's rows; an agent answer's
        // budget is its session's, so one cut to another budget is never this one)
        let format = match self.0.format.as_deref().unwrap_or("json") {
            "agent" => Cow::Owned(format!("agent:{}", crate::answer::agent_budget())),
            format => Cow::Borrowed(format),
        };
        Some(match self.0.rows {
            None => format,
            Some(n) => Cow::Owned(format!("{format}:{n}")),
        })
    }
    fn encode(&self, rows: Vec<RecordBatch>) -> Result<(Option<Bytes>, Rendered)> {
        let r = answer(&rows, self.0, self.1)?;
        let keep = match &r {
            Rendered::Whole(b) => Some(b.clone()),
            Rendered::Pieces(_) | Rendered::Sent => None, // (a big answer: sent to its own caller only)
        };
        Ok((keep, r))
    }
    fn takes_point_json(&self) -> bool {
        self.0.format.as_deref().unwrap_or("json") == "json"
    }
    fn pieces(&self, query: &str) -> Option<Option<&str>> {
        (crate::answer::streams(self.0.format.as_deref()) && !crate::explain::asked(query)).then_some(self.0.format.as_deref())
    }
}

/// Rows as `p` asks: `render`'s, a typed answer's first page as many rows as `?rows=` says, or, from
/// `PONDRA_STREAM_MB` of Arrow up, in pieces (`query::hand_out`).
fn answer(batches: &[RecordBatch], p: &SqlParams, lake: &crate::store::Lake) -> Result<Rendered> {
    let keep = |b: &[RecordBatch]| crate::pages::keep(lake, b); // (a typed answer's rows, kept by its lake for their later pages)
    match (p.format.as_deref(), p.rows) {
        (Some("typed"), Some(n)) => Ok(Rendered::Whole(crate::answer::typed(batches, n.clamp(1, crate::answer::MOST), &keep)?.into())),
        (format, _) if crate::answer::streams(format) && big(batches) => Ok(Rendered::Pieces(crate::query::hand_out(batches.to_vec(), format, crate::query::take_held(), &lake.node)?)),
        (format, _) => Ok(Rendered::Whole(crate::answer::render(batches, format, &keep)?)),
    }
}

/// Is an answer big enough to send in pieces (`query::stream_bytes`: `PONDRA_STREAM_MB` of Arrow)?
fn big(batches: &[RecordBatch]) -> bool {
    let mut counted = datafusion::common::utils::memory::RecordBatchMemoryCounter::new(); // (as `query::collect` counts it)
    batches.iter().map(|b| counted.count_batch(b)).sum::<usize>() >= crate::query::stream_bytes()
}

#[cfg(test)]
mod tests {
    use super::{in_its_language, in_language, spanned};
    use crate::codes::Places::{Lost, Sent, Tree};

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
    /// `routines::one`) are run's own, a script's statements' (script.rs) and Postgres's until its door moves onto `run`
    /// (step 10). A new door or a runner inside the node calls `run`, or `run_rows`.
    #[test]
    fn only_run_starts_sql() {
        let allowed = ["statement.rs", "routines.rs", "script.rs", "pg.rs"];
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

    /// A caller inside the node is answered from no door's results cache and keeps nothing in one, whole.
    #[test]
    fn a_caller_inside_the_node_keeps_no_answer() {
        use super::Wire;
        assert!(super::Rows.kept_as().is_none() && super::Rows.pieces("SELECT 1").is_none() && !super::Rows.takes_point_json());
        let said = serde_json::json!({"command": "INSERT 0 1"});
        let done = super::Answer::<Vec<datafusion::arrow::record_batch::RecordBatch>>::Done(said.clone()).whole().unwrap();
        assert_eq!(done.status.said, Some(said));
        assert!(super::Answer::<Vec<datafusion::arrow::record_batch::RecordBatch>>::Sent.whole().is_err());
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

    #[test]
    fn a_request_is_read_in_its_language() {
        let read = |sql: &str| in_language("spark", sql).unwrap();
        assert_eq!(read(r#"SELECT "x" AS s, 7 / 2 AS h FROM t"#).as_deref(), Some("SELECT 'x' AS s, spark_divide(7, 2) AS h FROM t"));
        // (a statement that sets the language: the request's statements after it are read in the one it leaves)
        assert_eq!(read(r#"SELECT "x"; SET language = 'pondra'; SELECT "x"; CHECKPOINT"#).as_deref(), Some("SELECT 'x' AS \"x\";\nSET language = 'pondra';\nSELECT \"x\";\nCHECKPOINT"));
        assert_eq!(in_language("pondra", r#"SET language = 'spark'; SELECT "x""#).unwrap().as_deref(), Some("SET language = 'spark';\nSELECT 'x' AS \"x\""));
        assert_eq!(in_language("pondra", r#"SET datafusion.sql_parser.dialect = 'databricks'; SELECT "x"; RESET ALL; SELECT "x""#).unwrap().as_deref(), Some("SET datafusion.sql_parser.dialect = 'databricks';\nSELECT 'x' AS \"x\";\nRESET ALL;\nSELECT \"x\""));
        assert_eq!(read(r#"SET datafusion.sql_parser.dialect = 'mysql'; SELECT "x""#), None, "a dialect that names no language: the node's, Pondra's SQL");
        assert_eq!(read(r#"DISCARD ALL; SELECT "x""#), None);
        assert_eq!(in_language("pondra", r#"SET search_path = s; SELECT "x""#).unwrap(), None, "another setting: as written");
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
}
