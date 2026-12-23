//! A statement's context (redesign step 8, PR 9 (4)): what one statement was read as, made once and carried with it from
//! its door through the binder, the front and the planner, and gone with it. Each text the statement is read as (as sent,
//! its language's print, the front's print) is parsed once (`parsed::generic`, or a tree kept as a text's parse,
//! `parsed::keep`) and tokenized once (`text::tokens`) while the statement runs, and the engine plans from the front's
//! parse (`parsed::already`). Nothing in it is another statement's, but for the same text sent again by the same client
//! (`Context::beside`): before it, a process's last few texts were kept for
//! whichever statement asked next (`parsed::LAST`, `text::TOKENS`), so two statements running at once pushed each other's
//! out, and a text was kept past its statement's end.
//!
//! It goes with the statement's task, as the request's other state does (`temp::SESSION`, `rights`): each door scopes
//! one for each statement it runs (`scope`: `statement::run`, the Postgres door's messages, a script's or a procedure's
//! statements in `routines::one`, each finding what the request around it read), and work a statement hands to another
//! task takes it along (`carried`). A text read where no statement runs (a test, a background writer) is parsed each time
//! it is asked for.
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::parser::ParserError;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// A text's parse, as `Parser::parse_sql` gives it (`parsed::generic`).
pub type Parsed = Arc<Result<Vec<Statement>, ParserError>>;
/// A text's tokens, None where the tokenizer refuses it (`text::tokens`).
pub(crate) type Tokened = Option<Arc<crate::text::Tokens>>;
/// A text's shape, None where it is the text itself (`text::shape`).
pub(crate) type Shaped = Option<Arc<str>>;

/// The texts one statement keeps: a statement's looks come one after the other (its door, the binder, the front's passes,
/// the looks after it, the planner), and each reads the text the one before it printed, so the last few are what the
/// next look asks for. More than the process's four were: a statement that names views and macros reads their bodies too.
const KEPT: usize = 8;

tokio::task_local! {
    /// The statement this task runs, if any (`scope`).
    static THIS: Arc<Context>;
}

/// One statement's context. The rest of what step 8 listed for it (l6/step8-pr9-plan.md) is read from the trees kept
/// here: the door, the binder (`path::door`, `routines::bind`, both after `languages::inline`, which keeps its tree) and
/// the point lookup (`serve::point_of`) parse nothing of their own, a statement's kind is read from its kept parse
/// (`write::parse`), and the front's facts are the front's alone, as nothing after it reads them. A field joins when a
/// reader after the front needs one. For places (local-cloud C1, design only): each object it reads or writes with its
/// place and the version read there, and the places the request has passed.
#[derive(Default)]
pub struct Context {
    /// The statement it runs inside (a script's or a procedure's statement inside the request that sent it): what that one
    /// read, this one finds too, and what this one reads stays its own. A one-statement request run as a script reads its
    /// text once, not once at its door and again as the script's statement.
    within: Option<Arc<Context>>,
    /// The caller's trace, as the request sent it (`scope_traced`): its statement's span is a child of this one's span.
    parent: Option<Traceparent>,
    /// The span of the statement running here, as its tracer keeps it (`telemetry::Open`): its plan carries it to the tasks
    /// that run it (`span`).
    span: Option<Handed>,
    /// Each text it was parsed as, with its parse: the most recent last.
    parses: Ring<Parsed>,
    /// Each text it was tokenized as, with its tokens.
    tokens: Ring<Tokened>,
    /// Each text whose shape its looks read, with the shape: one a text, no longer than the text (`text::shape`).
    shapes: Ring<Shaped>,
    /// What its front made for its plan to find by an id (`hand`): `pondra.diff_steps`'s planned sides, which its plan's
    /// `StepsExec` counts when it runs.
    handed: Mutex<Vec<(String, Handed)>>,
}

/// A thing the front hands the plan (`hand`), or a statement's span (`scope_span`).
pub type Handed = Arc<dyn std::any::Any + Send + Sync>;

impl Context {
    /// A context for a statement about to run, on its own (a prepared statement's).
    pub fn new() -> Arc<Context> { Arc::default() }

    /// A context for a statement about to run inside the one running here, if any (`scope`).
    fn within_current() -> Arc<Context> { Arc::new(Context { within: current(), ..Default::default() }) }

    /// A context inside `of`, for what runs apart from it but finds what it keeps: a prepared statement's portal (its
    /// texts with its values written in go with it, not with its statement).
    pub fn inside(of: &Arc<Context>) -> Arc<Context> { Arc::new(Context { within: Some(of.clone()), ..Default::default() }) }

    /// A context for the same text again: it finds what `of` was read as, and holds nothing else of it. However many come one
    /// after another, each is inside the first, not inside the one before it.
    pub fn beside(of: &Arc<Context>) -> Arc<Context> { Self::inside(of.within.as_ref().unwrap_or(of)) }

    /// The bytes of the texts this context keeps itself (not the ones it runs inside).
    pub fn holds(&self) -> usize {
        fn bytes<T>(ring: &Ring<T>) -> usize { ring.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(text, _)| text.len()).sum() }
        bytes(&self.parses) + bytes(&self.tokens)
    }

    /// This statement's context, then the ones it runs inside.
    fn chain(&self) -> impl Iterator<Item = &Context> { std::iter::successors(Some(self), |c| c.within.as_deref()) }
}

/// A W3C trace context's `traceparent` (`00-<trace id>-<parent id>-<flags>`): the trace a statement joins and the span it
/// is a child of (`parse`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Traceparent {
    pub trace: [u8; 16],
    pub span: [u8; 8],
    pub sampled: bool, // (the flags' bit 0)
}

impl Traceparent {
    /// `text` read as a traceparent: `vv-<32 hex digits>-<16 hex digits>-<2 hex digits>`, the hex in either case. The
    /// version `ff` is refused, and version `00` is exactly these four fields; a later version is read by its first four,
    /// as the standard says it is to be. An all-zero trace or span id is refused. None for anything else.
    pub fn parse(text: &str) -> Option<Traceparent> {
        let fields: Vec<&str> = text.trim().split('-').collect();
        let version = fields.first()?;
        if version.len() != 2 || !version.bytes().all(|b| b.is_ascii_hexdigit()) || version.eq_ignore_ascii_case("ff") {
            return None;
        }
        if fields.len() < 4 || (version.eq_ignore_ascii_case("00") && fields.len() != 4) {
            return None;
        }
        let trace = unhex::<16>(fields[1])?;
        let span = unhex::<8>(fields[2])?;
        let flags = unhex::<1>(fields[3])?;
        if trace == [0; 16] || span == [0; 8] {
            return None;
        }
        Some(Traceparent { trace, span, sampled: flags[0] & 1 == 1 })
    }

    /// The traceparent a statement names in a sqlcommenter comment at its end (`/*traceparent='00-…-01'*/`, the form ORMs and
    /// OpenTelemetry's SQL instrumentation write): its `key='value'` pairs, comma-separated, each value URL-encoded with
    /// `\'` for a quote. None when the text doesn't end with such a comment (after spaces and a `;`), or names none valid.
    pub fn commented(sql: &str) -> Option<Traceparent> {
        let text = sql.trim_end_matches(|c: char| c.is_whitespace() || c == ';');
        if !text.ends_with("*/") {
            return None;
        }
        // (the comment the text ends with, as the tokenizer reads it (`text::stretches`): a `/*` in a string or in a `--`
        // comment begins none; read only for a text that ends with `*/`, so a statement without one pays nothing more)
        let mut last = None;
        crate::text::stretches(text, |s, r| last = Some((s, r)));
        let (crate::text::Stretch::Comment, r) = last? else { return None };
        let body = text[r].strip_prefix("/*")?.strip_suffix("*/")?;
        body.split(',').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            if key.trim() != "traceparent" {
                return None;
            }
            let value = value.trim().strip_prefix('\'')?.strip_suffix('\'')?;
            Traceparent::parse(&percent_decoded(&value.replace("\\'", "'"))?)
        })
    }
}

/// `text` as `N` bytes of hex, either case; None unless it is exactly `2 * N` hex digits.
fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// `text` with each `%XX` made the byte it names; None for a `%` not followed by two hex digits, or bytes that are not UTF-8.
fn percent_decoded(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let pair = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(unhex::<1>(pair)?[0]);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// `bytes` as lower case hex: a trace or span id as it is written in OTLP and the traceparent.
pub fn hex(bytes: &[u8]) -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() }

/// `go`, run as one statement: what it reads, it reads in a context of its own (a statement inside it, a script's or a
/// procedure's, in its own again).
pub fn scope<F: Future>(go: F) -> impl Future<Output = F::Output> { THIS.scope(Context::within_current(), go) }

/// `go` run as one statement that continues the caller's trace: `parent` is the traceparent the request sent (None: none,
/// or none valid), which the statement's span and those of the statements it runs inside take (`traceparent`).
pub fn scope_traced<F: Future>(parent: Option<Traceparent>, go: F) -> impl Future<Output = F::Output> {
    THIS.scope(Arc::new(Context { within: current(), parent, ..Default::default() }), go)
}

/// `go` run with `span` as its statement's open span (`span`); with None, `go` as it is, in no context of its own.
pub fn scope_span<F: Future>(span: Option<Handed>, go: F) -> impl Future<Output = F::Output> {
    match span {
        Some(span) => futures::future::Either::Left(THIS.scope(Arc::new(Context { within: current(), span: Some(span), ..Default::default() }), go)),
        None => futures::future::Either::Right(go),
    }
}

/// The open span of the statement running here, or of one it runs inside (`scope_span`).
pub fn span() -> Option<Handed> {
    current()?.chain().find_map(|c| c.span.clone())
}

/// The caller's trace for the statement running here: its own, else the first of the statements it runs inside that has one
/// (`scope_traced`). None where no traced statement runs.
pub fn traceparent() -> Option<Traceparent> {
    current()?.chain().find_map(|c| c.parent)
}

/// `go` run in `context`: a statement's, made before (a prepared statement's, for each message that works on it), or the
/// one running here (`current`), for a task it hands work to.
pub fn carried<F: Future>(context: Arc<Context>, go: F) -> impl Future<Output = F::Output> { THIS.scope(context, go) }

/// `f` run as one statement, for a caller that isn't async: a test's look at a text, or the history writer's at a line's
/// (`history::looked`), whose looks then share one tokenize and parse of it as a statement's do.
pub fn sync_scope<R>(f: impl FnOnce() -> R) -> R { THIS.sync_scope(Context::within_current(), f) }

/// The context of the statement this task runs, if one does.
pub(crate) fn current() -> Option<Arc<Context>> { THIS.try_with(Arc::clone).ok() }

/// `sql`'s parse: the one the running statement made of it, or `make`'s, kept for the statement's later looks. Where no
/// statement runs, `make`'s, kept nowhere.
pub(crate) fn parse(sql: &str, make: impl FnOnce(&str) -> Parsed) -> Parsed {
    match current() {
        Some(c) => kept(&c, |c| &c.parses, sql, make),
        None => make(sql),
    }
}

/// `sql`'s tokens, as `parse` does for its parse.
pub(crate) fn tokens(sql: &str, make: impl FnOnce(&str) -> Tokened) -> Tokened {
    match current() {
        Some(c) => kept(&c, |c| &c.tokens, sql, make),
        None => make(sql),
    }
}

/// `sql`'s shape, as `parse` does for its parse.
pub(crate) fn shape(sql: &str, make: impl FnOnce(&str) -> Shaped) -> Shaped {
    match current() {
        Some(c) => kept(&c, |c| &c.shapes, sql, make),
        None => make(sql),
    }
}

/// `sql`'s shape when the running statement made one (`shape`), and None when it didn't: nothing is shaped here.
pub(crate) fn shape_already(sql: &str) -> Option<Shaped> { THIS.try_with(|c| found(c, |c| &c.shapes, sql)).ok().flatten() }

/// `sql`'s parse when the running statement made one (`parse`, `keep`), and None when it didn't: nothing is parsed here.
pub fn already(sql: &str) -> Option<Parsed> {
    THIS.try_with(|c| found(c, |c| &c.parses, sql)).ok().flatten()
}

/// `sql`'s tokens when the running statement made them (`tokens`, `keep_tokens`), and None when it didn't: nothing is
/// tokenized here (`text::tokens` of a text past `parsed::SHORT`, which keeps only what `parsed::MOST_TOKENS` bounds).
pub(crate) fn tokens_already(sql: &str) -> Option<Tokened> { THIS.try_with(|c| found(c, |c| &c.tokens, sql)).ok().flatten() }

/// `made` kept as `sql`'s tokens in the running statement's context (none: nothing is kept).
pub(crate) fn keep_tokens(sql: &str, made: Tokened) { let _ = THIS.try_with(|c| kept(c, |c| &c.tokens, sql, |_| made)); }

/// `stmts` kept as `sql`'s parse in the running statement's context (none: nothing is kept).
pub(crate) fn keep(sql: &str, stmts: Vec<Statement>) { keep_parsed(sql, Arc::new(Ok(stmts))) }

/// `parsed` kept as `sql`'s parse, as `keep` keeps a tree.
pub(crate) fn keep_parsed(sql: &str, parsed: Parsed) { let _ = THIS.try_with(|c| kept(c, |c| &c.parses, sql, |_| parsed)); }

type Ring<T> = Mutex<VecDeque<(String, T)>>;

/// What `sql` was made into among the last texts of `context` (`ring` of it) or of a statement it runs inside.
fn found<T: Clone>(context: &Context, ring: impl Fn(&Context) -> &Ring<T>, sql: &str) -> Option<T> {
    context.chain().find_map(|c| ring(c).lock().unwrap_or_else(|e| e.into_inner()).iter().rev().find(|(text, _)| text == sql).map(|(_, made)| made.clone()))
}

/// `thing` kept in the running statement's context under a new id, for its plan to find (`handed`): None where no statement
/// runs, as nothing would keep it.
pub fn hand(thing: Handed) -> Option<String> {
    let c = current()?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    c.handed.lock().unwrap_or_else(|e| e.into_inner()).push((id.clone(), thing));
    Some(id)
}

/// What the front handed under `id` in the running statement or one it runs inside (`hand`).
pub fn handed(id: &str) -> Option<Handed> {
    let c = current()?;
    let found = c.chain().find_map(|c| c.handed.lock().unwrap_or_else(|e| e.into_inner()).iter().find(|(i, _)| i == id).map(|(_, t)| t.clone()));
    found
}

/// `make(sql)`, or what it made for `sql` before (`found`), kept among the last `KEPT` texts of `context`'s `ring`.
fn kept<T: Clone>(context: &Context, ring: impl Fn(&Context) -> &Ring<T>, sql: &str, make: impl FnOnce(&str) -> T) -> T {
    if let Some(made) = found(context, &ring, sql) {
        return made;
    }
    let made = make(sql); // (outside the lock: a look's parse holds up none of the statement's other looks)
    let mut last = ring(context).lock().unwrap_or_else(|e| e.into_inner());
    if last.len() == KEPT {
        last.pop_front();
    }
    last.push_back((sql.to_string(), made.clone()));
    made
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(n: &std::sync::atomic::AtomicUsize) -> impl FnOnce(&str) -> Parsed + '_ {
        move |sql| {
            n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Arc::new(crate::parsed::read(sql))
        }
    }

    #[test]
    fn a_statement_parses_a_text_once_and_keeps_it_to_itself() {
        let n = std::sync::atomic::AtomicUsize::new(0);
        let count = || n.load(std::sync::atomic::Ordering::Relaxed);
        sync_scope(|| {
            parse("SELECT 1", parsed(&n));
            parse("SELECT 1", parsed(&n));
            assert_eq!(count(), 1, "one parse in a statement");
            assert!(already("SELECT 1").is_some());
            let again = Context::beside(&Context::beside(&current().unwrap()));
            assert!(THIS.sync_scope(again.clone(), || already("SELECT 1").is_some()), "the same text sent again finds it");
            assert_eq!(again.chain().count(), 2, "inside the first, however many came between");
            sync_scope(|| {
                assert!(already("SELECT 1").is_some(), "a statement inside it reads what it read");
                parse("SELECT 4", parsed(&n));
            });
            assert!(already("SELECT 4").is_none(), "and keeps what it reads to itself");
            keep("SELECT 2", crate::parsed::read("SELECT 2").unwrap());
            assert!(already("SELECT 2").is_some(), "a tree kept is its text's parse");
        });
        assert!(already("SELECT 1").is_none(), "gone with its statement");
        sync_scope(|| assert!(already("SELECT 1").is_none(), "another statement's context has none of it"));
        parse("SELECT 1", parsed(&n));
        parse("SELECT 1", parsed(&n));
        assert_eq!(count(), 4, "where no statement runs, a text is parsed each time");
        keep("SELECT 3", vec![]);
        assert!(already("SELECT 3").is_none(), "and nothing is kept");
    }

    #[test]
    fn a_statement_keeps_its_last_texts() {
        let n = std::sync::atomic::AtomicUsize::new(0);
        sync_scope(|| {
            for i in 0..=KEPT {
                parse(&format!("SELECT {i}"), parsed(&n));
            }
            assert!(already("SELECT 0").is_none() && already(&format!("SELECT {KEPT}")).is_some(), "the oldest goes first");
        });
    }

    #[test]
    fn a_traceparent_is_read_as_the_standard_says() {
        let t = Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01").expect("a valid one");
        assert_eq!(hex(&t.trace), "0af7651916cd43dd8448eb211c80319c");
        assert_eq!(hex(&t.span), "b7ad6b7169203331");
        assert!(t.sampled);
        let upper = Traceparent::parse("00-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-00").expect("upper-case hex is taken");
        assert_eq!((upper.trace, upper.span, upper.sampled), (t.trace, t.span, false));
        assert!(!Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00").unwrap().sampled);
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-03").unwrap().sampled, "bit 0 only");
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-02").is_some_and(|t| !t.sampled));
        assert!(Traceparent::parse("ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01").is_none(), "version ff is refused");
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331").is_none(), "a short one");
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319-b7ad6b7169203331-01").is_none(), "a short trace id");
        assert!(Traceparent::parse("00-00000000000000000000000000000000-b7ad6b7169203331-01").is_none(), "an all-zero trace id");
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01").is_none(), "an all-zero span id");
        assert!(Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra").is_none(), "version 00 has four fields");
        assert!(Traceparent::parse("").is_none());
        let later = Traceparent::parse("01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-what-comes-next").expect("a later version is read by its first four fields");
        assert_eq!(hex(&later.trace), "0af7651916cd43dd8448eb211c80319c");
    }

    /// `scope_span` gives its statement the span it is given, which a statement inside it finds too; with None it adds no
    /// layer, and outside any statement there is none.
    #[test]
    fn a_statement_span_is_found_inside_it_and_not_outside() {
        let x: Handed = Arc::new(7u32);
        let found = || span().and_then(|s| s.downcast::<u32>().ok()).map(|s| *s);
        futures::executor::block_on(scope_span(Some(x.clone()), async {
            assert_eq!(found(), Some(7), "the statement's own");
            scope(async { assert_eq!(found(), Some(7), "a statement inside it finds it") }).await;
            scope_span(None, async { assert_eq!(found(), Some(7), "None adds no layer") }).await;
        }));
        futures::executor::block_on(scope_span(None, async { assert!(span().is_none()) }));
        assert!(span().is_none(), "outside any statement, none");
    }

    #[test]
    fn a_traceparent_is_read_from_a_sqlcommenter_comment_at_the_end() {
        const TP: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let want = Traceparent::parse(TP);
        let commented = |sql: &str| Traceparent::commented(sql);
        assert_eq!(commented(&format!("SELECT 1 /*traceparent='{TP}'*/")), want, "the plain form");
        assert_eq!(commented(&format!("SELECT 1 /*traceparent='{TP}'*/ ; \n ")), want, "with a `;` and spaces after");
        assert_eq!(commented(&format!("SELECT 1 /*action='x',traceparent='{TP}',tracestate='y'*/")), want, "among other keys");
        assert_eq!(commented(&format!("SELECT 1 /* a */ /*traceparent=' {TP} '*/")), want, "the last comment, its pairs' spaces trimmed");
        assert_eq!(commented("SELECT 1 /*traceparent='00%2D0af7651916cd43dd8448eb211c80319c%2Db7ad6b7169203331%2D01'*/"), want, "percent-encoded");
        assert_eq!(commented(&format!("SELECT 1 /*action='it\\'s',traceparent='{TP}'*/")), want, "a value with a quote elsewhere in the comment");
        assert!(commented(&format!("SELECT /*traceparent='{TP}'*/ 1")).is_none(), "not one in the middle");
        assert!(commented(&format!("SELECT 1 -- x /*traceparent='{TP}'*/")).is_none(), "not one in a `--` comment");
        assert_eq!(commented(&format!("SELECT '--' /*traceparent='{TP}'*/")), want, "a `--` in a string begins no comment");
        assert!(commented(&format!("SELECT '/*traceparent=''{TP}''*/'")).is_none(), "not one in a string");
        assert!(commented(&format!("SELECT 1 /*traceparent='{TP}'*/ 1")).is_none(), "not one with a statement after it");
        assert!(commented("SELECT 1 /*traceparent='00-00000000000000000000000000000000-b7ad6b7169203331-01'*/").is_none(), "a bad traceparent");
        assert!(commented(&format!("SELECT 1 /*traceparent='{TP}'")).is_none(), "an unclosed comment");
        assert!(commented("SELECT 1 /*traceparent='00%2G0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'*/").is_none(), "a bad % escape");
        assert!(commented("SELECT 1 /*traceparent='00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-%'*/").is_none(), "a % at the end");
    }

    #[test]
    fn a_statement_scoped_inside_a_traced_one_finds_its_parent() {
        let parent = Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        futures::executor::block_on(scope_traced(parent, async {
            assert_eq!(traceparent(), parent, "the traced statement's own");
            scope(async {
                assert_eq!(traceparent(), parent, "a statement inside it finds the outer parent");
                scope_traced(None, async { assert_eq!(traceparent(), parent, "one with no parent of its own finds the outer one's") }).await;
            })
            .await;
        }));
        futures::executor::block_on(scope(async { assert_eq!(traceparent(), None) }));
        assert_eq!(traceparent(), None, "no statement runs here");
    }
}
