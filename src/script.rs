//! Scripts that decide (ADR-045): blocks with handlers, `IF`, `CASE`, `WHILE`, `REPEAT`, `LOOP`,
//! `FOR r IN (query) [PARALLEL n]`, `LEAVE`, `ITERATE`, `RETURN`, `RAISE`, `PRINT`, `ASSERT`,
//! `EXECUTE IMMEDIATE`, `CALL … INTO`, `IDENTIFIER()`, `ASYNC` and `AWAIT`, the same at every
//! door (`routines::one` hands them here).
//!
//! - **One entry per kind** (`KINDS`): the word that opens it and how its head is read; what it does
//!   is its `Step`. A new kind is an entry and a step, not a branch through the runner.
//! - **A statement in a block is a statement** (`routines::one`): a query spreads when that pays, a
//!   write goes to the leader. Conditions and values are SQL expressions, bound as variables are.
//! - **Blocks keep their own.** A `DECLARE` in a `BEGIN … END` ends with it; a loop's row (`$r.col`)
//!   and a handler's `$error` and `$sqlstate` last while they run (ADR-045 §2).
//! - **Exactly once:** each statement's part of the job is its place, its loops' passes counted
//!   (`{job}:3.2#5.0`), so a run again with the same job writes once.
//! - **Splitting** (`depth`, `joined`): a block is one statement to every door's splitter, the
//!   console's too (`sqlfile.js` `blocks`), by the same words.
use crate::answer::Answer;
use crate::routines::Who;
use crate::app::App;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};
use std::task::Poll;

// ---------------------------------------------------------------- the text's words

#[derive(Clone, Copy, PartialEq, Debug)]
enum K {
    Word,
    Var,
    Semi,
    Open,
    Close,
    Colon,
    Comma,
    Other,
}

#[derive(Clone, Copy, Debug)]
struct Tok {
    k: K,
    at: usize,
    end: usize,
}

/// The words of `text` outside comments; a string, a quoted name or a `$tag$` body is one token. Strings and comments
/// as the tokenizer reads them (`text::stretches`), and a name runs on through `$`, `#` and `@` as its names do (`a$b`
/// uses no `$b`).
fn tokens(text: &str) -> Vec<Tok> {
    let mut out = vec![];
    crate::text::stretches(text, |s, r| match s {
        crate::text::Stretch::Comment => {}
        crate::text::Stretch::Quoted => out.push(Tok { k: K::Other, at: r.start, end: r.end }),
        crate::text::Stretch::Code => code(text, r, &mut out),
    });
    out
}

/// `tokens` of a stretch of code.
fn code(text: &str, r: std::ops::Range<usize>, out: &mut Vec<Tok>) {
    let (b, mut i) = (text.as_bytes(), r.start);
    let word = |s: &str| s.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(s.len());
    let name = |s: &str| s.find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '$' | '#' | '@'))).unwrap_or(s.len());
    while i < r.end {
        let rest = &text[i..r.end];
        let (n, k) = match b[i] {
            b'$' => (1 + word(&rest[1..]), Some(K::Var)),
            b';' => (1, Some(K::Semi)),
            b'(' => (1, Some(K::Open)),
            b')' => (1, Some(K::Close)),
            b':' => (1, Some(K::Colon)),
            b',' => (1, Some(K::Comma)),
            c if c.is_ascii_whitespace() => (1, None),
            c if c.is_ascii_digit() => (word(rest).max(1), Some(K::Other)),
            _ => match rest.chars().next() {
                Some(c) if c.is_alphanumeric() || c == '_' => (name(rest), Some(K::Word)),
                c => (c.map_or(1, char::len_utf8), Some(K::Other)),
            },
        };
        if let Some(k) = k {
            out.push(Tok { k, at: i, end: i + n });
        }
        i += n.max(1);
    }
}

/// What a piece of a script (the text between two `;`s) does to how deep in blocks it is: one more
/// for each block it opens, one less for each `END`. A block's word opens one only where a statement
/// starts (the piece's start, after `THEN`, `ELSE`, `DO`, `LOOP`, `REPEAT`, `BEGIN`, `ASYNC`,
/// `PARALLEL`, a label, or a task's or pipeline's first `AS` outside parentheses), so
/// `DROP TABLE IF EXISTS` opens nothing; `CASE` always does, as an expression's ends with `END` too;
/// `BEGIN;` and `BEGIN TRANSACTION` are a transaction's. A pipeline's `STEP a AS …` starts a statement
/// after its `AS` (outside parentheses: `WHEN cast(x AS int)` is an expression's), so its block is one statement.
pub fn depth(piece: &str) -> i32 {
    let t = tokens(piece);
    let word = |i: usize| t.get(i).filter(|x| x.k == K::Word).map(|x| piece[x.at..x.end].to_ascii_lowercase());
    let task = word(0).as_deref() == Some("create") && [1, 3].iter().any(|&i| matches!(word(i).as_deref(), Some("task" | "procedure" | "pipeline"))); // (`CREATE TASK … AS BEGIN …`, a procedure's and a pipeline's too)
    let (mut d, mut parens) = (0, 0);
    let mut step = false; // a STEP where a statement starts, its AS not yet seen
    let mut step_block: Option<usize> = None; // the word after a STEP's AS: where a statement starts
    let mut task_block: Option<usize> = None; // the word after a task's first AS outside parentheses: where its statement starts
    for i in 0..t.len() {
        match t[i].k {
            K::Open => parens += 1,
            K::Close => parens -= 1,
            _ => {}
        }
        let Some(w) = word(i) else { continue };
        let before = i.checked_sub(1).and_then(word);
        if w == "end" {
            d -= 1;
            continue;
        }
        if before.as_deref() == Some("end") {
            continue; // (END IF)
        }
        let starts = i == 0 || matches!(before.as_deref(), Some("then" | "else" | "do" | "loop" | "repeat" | "begin" | "async" | "parallel")) || labelled(&t, i) || task_block == Some(i) || step_block == Some(i);
        if w == "step" && starts {
            step = true;
        } else if w == "as" && step && parens == 0 {
            step = false;
            step_block = Some(i + 1);
        }
        if task && w == "as" && parens == 0 && task_block.is_none() {
            task_block = Some(i + 1); // (only the first: a column's `AS parallel` in the body starts nothing)
        }
        d += match w.as_str() {
            "case" => 1,
            "begin" => (starts && opens(piece, &t, i)) as i32,
            "if" => (starts && (i == 0 || !called(piece, &t, i))) as i32,
            "repeat" => (starts && t.get(i + 1).is_none_or(|x| x.k != K::Open)) as i32,
            "while" | "loop" => starts as i32,
            "for" => (starts && matches!(word(i + 2).as_deref(), Some("in" | "as"))) as i32,
            "parallel" => starts as i32, // (`PARALLEL … END PARALLEL`; `FOR … PARALLEL n DO` follows a `)`, not a statement's start)
            _ => 0,
        };
    }
    d
}

/// Is the `IF` at `i` the function (`ELSE if(a, b, c) END`), not the statement (`THEN IF (a) THEN`, `IF (n) > 0 THEN`)?
/// The statement is the one whose condition is followed by its own `THEN`: read on from the condition's
/// `(` at its own depth of parentheses, past whole `CASE … END`s, and the first of `then`, `when`, `else`,
/// `end` (or a `)` that closes more than was opened, or the piece's end) decides. (`CASE` in the condition
/// has its `WHEN`s and `THEN`s, which decide nothing.)
fn called(text: &str, t: &[Tok], i: usize) -> bool {
    if t.get(i + 1).is_none_or(|x| x.k != K::Open) {
        return false;
    }
    let (mut depth, mut cases) = (0, 0);
    for x in &t[i + 1..] {
        match x.k {
            K::Open => depth += 1,
            K::Close if depth == 0 => return true,
            K::Close => depth -= 1,
            K::Word => match text[x.at..x.end].to_ascii_lowercase().as_str() {
                "case" => cases += 1,
                "end" if cases > 0 => cases -= 1,
                w @ ("then" | "when" | "else" | "end") if depth == 0 && cases == 0 => return w != "then",
                _ => {}
            },
            _ => {}
        }
    }
    true
}

/// Is the word at `i` after a label (`outer: WHILE …`), not a cast (`x::int`)?
fn labelled(t: &[Tok], i: usize) -> bool { i >= 2 && t[i - 1].k == K::Colon && t[i - 2].k == K::Word && (i < 3 || t[i - 3].k != K::Colon) }

/// A statement that is one block (`BEGIN … END`, no label or handlers): what is inside it, whose
/// top is the script's (`vars::parameters` reads a file of one block's `DECLARE PARAMETER`s there).
pub fn inside(text: &str) -> Option<&str> {
    let t = tokens(text);
    let word = |x: &Tok| (x.k == K::Word).then(|| text[x.at..x.end].to_ascii_lowercase());
    let last = t.len().checked_sub(if t.last()?.k == K::Semi { 2 } else { 1 })?;
    let blocks = t.first().and_then(word).as_deref() == Some("begin") && opens(text, &t, 0) && word(&t[last]).as_deref() == Some("end");
    (blocks && last > 0 && t[last - 1].k == K::Semi && !t.iter().any(|x| word(x).as_deref() == Some("exception"))).then(|| &text[t[0].end..t[last].at])
}

/// Does the `BEGIN` at `i` open a block (`BEGIN` then a statement), not a transaction?
fn opens(text: &str, t: &[Tok], i: usize) -> bool {
    match t.get(i + 1) {
        None => false,
        Some(x) if x.k == K::Semi => false,
        Some(x) => !(x.k == K::Word && matches!(text[x.at..x.end].to_ascii_lowercase().as_str(), "transaction" | "tran" | "work" | "isolation" | "read" | "deferrable" | "not")),
    }
}

/// Pieces split at every `;` → statements, a block's pieces joined (`;` between them, as written);
/// and a block not closed yet, if the last one is.
pub fn joined(pieces: Vec<String>) -> (Vec<String>, Option<String>) {
    let (mut out, mut open, mut d) = (vec![], None::<String>, 0);
    for p in pieces {
        d = (d + depth(&p)).max(0);
        let whole = match open.take() {
            Some(o) => format!("{o};{p}"),
            None => p,
        };
        match d {
            0 => out.push(whole),
            _ => open = Some(whole),
        }
    }
    (out, open)
}

// ---------------------------------------------------------------- reading a script

/// A statement of a script: where it starts in the text, and what it does.
type Steps = Vec<(usize, Box<dyn Step>)>;

/// What a step says comes next.
enum Flow {
    Next,
    Leave(Option<String>),
    Iterate(Option<String>),
    Return,
}

trait Step: Send + Sync {
    /// Run it (`at`: where it starts; `path`: its place, for its statements' parts of the job).
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>>;
    /// A plain statement's text (None: a script's own kind).
    fn plain(&self) -> Option<&str> { None }
}

type Parse = fn(&mut Reader, Option<String>) -> Result<Option<Box<dyn Step>>>;

/// What `END` may name: a block that `END x` closes, so `END LOOP` where an IF ends is refused, never taken for a label.
const OPENED: &[&str] = &["if", "while", "for", "loop", "repeat", "case"];

/// The kinds of statement a script has besides SQL's: the word that opens each, and how it is read
/// (`None`: not this kind after all, a plain statement: `BEGIN;`, `EXECUTE name`, `CALL` without `INTO`).
const KINDS: &[(&str, Parse)] = &[
    ("begin", block),
    ("if", branch),
    ("case", case),
    ("while", while_),
    ("repeat", repeat),
    ("loop", loop_),
    ("for", for_),
    ("leave", leave),
    ("iterate", iterate),
    ("return", return_),
    ("raise", raise),
    ("print", print),
    ("assert", assert),
    ("execute", execute),
    ("call", call_into),
    ("async", async_),
    ("await", await_),
    ("step", pipeline_word), // (a pipeline's words, refused by name: `kept.rs`)
    ("parallel", pipeline_word),
    ("wait", pipeline_word),
];

/// Whether `word` opens a script's block (`KINDS`): a clause may not claim it (`clauses::reserved`).
pub(crate) fn opens_a_block(word: &str) -> bool { KINDS.iter().any(|(w, _)| w.eq_ignore_ascii_case(word)) }

struct Reader<'a> {
    text: &'a str,
    t: Vec<Tok>,
    i: usize,
    /// How many blocks, loops and branches the statement at `i` stands in.
    within: usize,
}

/// How deep a script's blocks may nest: each is read, and run, inside the one around it, and thousands took a node's stack.
const DEEPEST: usize = 100;

impl<'a> Reader<'a> {
    fn new(text: &'a str) -> Self { Reader { text, t: tokens(text), i: 0, within: 0 } }
    fn word_at(&self, i: usize) -> Option<String> { self.t.get(i).filter(|x| x.k == K::Word).map(|x| self.text[x.at..x.end].to_ascii_lowercase()) }
    fn is(&self, w: &str) -> bool { self.word_at(self.i).as_deref() == Some(w) }
    fn eat(&mut self, w: &str) -> bool {
        let yes = self.is(w);
        self.i += yes as usize;
        yes
    }
    fn at(&self) -> usize { self.t.get(self.i).map_or(self.text.len(), |x| x.at) }
    fn line(&self, at: usize) -> usize { self.text[..at.min(self.text.len())].matches('\n').count() + 1 }
    fn expect(&mut self, w: &str, after: &str) -> Result<()> {
        ensure!(self.eat(w), "line {}: {} after {after}", self.line(self.at()), w.to_uppercase());
        Ok(())
    }
    /// The text from here to a word of `stop` (or a `;`, or the end) outside parentheses and
    /// `CASE … END`; the stop not taken, nor a comment before it (`IF $n > 0 -- many`: a `--` would take the parenthesis
    /// that is put after a condition).
    fn until(&mut self, stop: &[&str]) -> String {
        let (from, mut depth, mut cases) = (self.at(), 0, 0);
        while let Some(x) = self.t.get(self.i) {
            match x.k {
                K::Open => depth += 1,
                K::Close if depth == 0 => break, // (the end of what it is inside: `IDENTIFIER(…)`)
                K::Close => depth -= 1,
                K::Semi if depth <= 0 => break,
                K::Word if depth <= 0 => match self.word_at(self.i).as_deref() {
                    Some("case") => cases += 1,
                    Some("end") if cases > 0 => cases -= 1,
                    Some(w) if cases == 0 && stop.contains(&w) => break,
                    _ => {}
                },
                _ => {}
            }
            self.i += 1;
        }
        let end = self.t[..self.i.min(self.t.len())].last().map_or(from, |x| x.end.max(from));
        self.text[from..end].to_string()
    }
    /// The text to the next `;` (taken) or the end.
    fn rest(&mut self) -> String {
        let s = self.until(&[]);
        self.eat_semi();
        s
    }
    fn eat_semi(&mut self) { self.i += self.t.get(self.i).is_some_and(|x| x.k == K::Semi) as usize; }
    /// `END [what] [label];`
    fn end(&mut self, what: &str, opened: usize) -> Result<()> {
        let open = |s: &Self| format!("{} on line {}", if what.is_empty() { "BEGIN".into() } else { what.to_uppercase() }, s.line(opened));
        ensure!(self.eat("end"), "line {}: the {} isn't closed (END{})", self.line(self.at()), open(self), if what.is_empty() { String::new() } else { format!(" {}", what.to_uppercase()) });
        let bare = self.t.get(self.i).is_none_or(|x| x.k == K::Semi); // (`END;` closes any block, as DuckDB would forgive)
        let other = self.word_at(self.i).filter(|w| w != what && OPENED.contains(&w.as_str()));
        if !what.is_empty() && !bare && (other.is_some() || !self.eat(what)) {
            let found = other.or_else(|| self.word_at(self.i)).map_or("…".into(), |w| w.to_uppercase());
            bail!("line {}: END {found} where the {} ends (END {}, or END)", self.line(self.at()), open(self), what.to_uppercase());
        }
        let label = self.t.get(self.i).is_some_and(|x| x.k == K::Word) && self.t.get(self.i + 1).is_none_or(|x| x.k == K::Semi);
        self.i += label as usize;
        self.eat_semi();
        Ok(())
    }
    /// Statements up to a word of `stop` where a statement starts (not taken), or the end.
    fn steps(&mut self, stop: &[&str]) -> Result<Steps> {
        ensure!(self.within <= DEEPEST, crate::codes::coded("54001", format!("line {}: blocks, loops and branches nest more than {DEEPEST} deep", self.line(self.at()))));
        self.within += 1;
        let steps = self.steps_here(stop);
        self.within -= 1;
        steps
    }
    fn steps_here(&mut self, stop: &[&str]) -> Result<Steps> {
        let mut out = vec![];
        loop {
            while self.t.get(self.i).is_some_and(|x| x.k == K::Semi) {
                self.i += 1;
            }
            if self.i >= self.t.len() || self.word_at(self.i).is_some_and(|w| stop.contains(&w.as_str())) {
                return Ok(out);
            }
            let (at, i) = (self.at(), self.i);
            out.push((at, self.step()?));
            // (a `)` with nothing open is where no step starts: taking none, the loop went on for good)
            if self.i == i {
                let x = self.t[i];
                bail!("line {}: {} where a statement starts (a statement starts with a word such as SELECT, IF or LOOP, or $x = …)", self.line(x.at), &self.text[x.at..x.end]);
            }
        }
    }
    fn step(&mut self) -> Result<Box<dyn Step>> {
        let start = self.i;
        let label = match (self.t.get(self.i), self.t.get(self.i + 1), self.t.get(self.i + 2)) {
            (Some(a), Some(b), c) if a.k == K::Word && b.k == K::Colon && c.is_none_or(|c| c.k != K::Colon) => {
                self.i += 2;
                self.word_at(start)
            }
            _ => None,
        };
        // `$h = ASYNC statement`: started, its handle in `$h`.
        if let (Some(v), Some(eq), Some("async"), None) = (self.t.get(self.i).copied(), self.t.get(self.i + 1).copied(), self.word_at(self.i + 2).as_deref(), &label) {
            if v.k == K::Var && &self.text[eq.at..eq.end] == "=" {
                self.i += 2;
                return async_(self, Some(self.text[v.at + 1..v.end].to_string()))?.context("an ASYNC statement");
            }
        }
        if let Some(parse) = self.word_at(self.i).and_then(|w| KINDS.iter().find(|(k, _)| *k == w)).map(|(_, p)| p) {
            let from = self.i;
            if let Some(step) = parse(self, label.clone())? {
                return Ok(step);
            }
            self.i = from;
        }
        ensure!(label.is_none(), "line {}: a label names a block or a loop", self.line(self.at()));
        // (a statement holding a block, as `CREATE TASK … AS BEGIN … END` does: to the block's end)
        let from = self.at();
        let mut d = depth(&self.until(&[]));
        while d > 0 && self.t.get(self.i).is_some_and(|x| x.k == K::Semi) {
            self.i += 1;
            d += depth(&self.until(&[]));
        }
        let s = self.text[from..self.at()].trim().to_string();
        self.eat_semi();
        Ok(Box::new(Plain(s)))
    }
    fn expr(&mut self, stop: &[&str], what: &str) -> Result<String> {
        let line = self.line(self.at());
        let e = self.until(stop);
        ensure!(!e.is_empty(), "line {line}: {what} needs a condition or a value");
        Ok(e)
    }
}

/// A script's statements, its blocks read.
fn parse(text: &str) -> Result<Steps> {
    Reader::new(text).steps(&[]).map_err(|e| crate::codes::or("42601", e))
}

static OPENER: LazyLock<regex::Regex> = LazyLock::new(|| {
    let words = KINDS.iter().map(|(w, _)| *w).collect::<Vec<_>>().join("|");
    regex::Regex::new(&format!(r"(?is)^(?:[^\W\d]\w*\s*:\s*)?(?:{words}|\$\w+\s*=\s*async)\b")).expect("a regex")
});

/// Is `sql` a statement only a script has (a block, a branch, a loop, `PRINT`, `RAISE`, …), or one
/// naming something by `IDENTIFIER(…)`? Then `run` takes it.
pub fn is(sql: &str) -> bool {
    let s = crate::text::first_word(sql);
    // (one that doesn't read is the runner's too: it says why)
    may_open(s) && OPENER.is_match(s) && parse(s).map_or(true, |all| !(all.len() == 1 && all[0].1.plain().is_some())) || names_identifier(s)
}

/// Might `s` open with one of OPENER's words, a label or a `$`? A plain statement opens with none of them, so OPENER's
/// regex is compiled for no query. (Non-ASCII is left to the regex: a label may hold it.)
fn may_open(s: &str) -> bool {
    let word = crate::text::head(s);
    !s.is_ascii() || s.starts_with('$') || s.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_').trim_start().starts_with(':') || KINDS.iter().any(|(w, _)| *w == word)
}

fn names_identifier(s: &str) -> bool {
    let b = s.as_bytes(); // (compared only where an `i` stands: a window compared at every byte cost ~35k instructions a TPC-H query)
    (0..b.len().saturating_sub(9)).any(|i| b[i] | 0x20 == b'i' && b[i..i + 10].eq_ignore_ascii_case(b"identifier")) && IDENTIFIER.is_match(s)
}

static IDENTIFIER: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\bidentifier\s*\(").expect("a regex"));

/// The names a script sets for itself inside its blocks (a loop's row, `INTO`, a block's `DECLARE`,
/// an assignment, a handler's `$error`), which are never its parameters (`vars::parameters`).
pub fn binds(sql: &str) -> Vec<String> {
    let t = tokens(sql);
    let w = |i: usize| t.get(i).filter(|x| x.k == K::Word).map(|x| sql[x.at..x.end].to_ascii_lowercase());
    let v = |i: usize| t.get(i).filter(|x| x.k == K::Var).map(|x| sql[x.at + 1..x.end].to_string());
    let mut out = vec!["error".to_string(), "sqlstate".to_string()];
    for i in 0..t.len() {
        match w(i).as_deref() {
            Some("for") if matches!(w(i + 2).as_deref(), Some("in" | "as")) => out.extend(w(i + 1).or_else(|| v(i + 1))), // (`FOR r`, `FOR $r`)
            Some("into") => out.extend((i + 1..t.len()).step_by(2).map_while(|j| v(j).filter(|_| j == i + 1 || t[j - 1].k == K::Comma))),
            Some("declare") => out.extend(v(i + 1).or_else(|| v(i + 2))),
            _ if t[i].k == K::Var && t.get(i + 1).is_some_and(|x| &sql[x.at..x.end] == "=" || x.k == K::Colon && t.get(i + 2).is_some_and(|y| &sql[y.at..y.end] == "=")) => out.extend(v(i)), // (`$x =`, `$x :=`)
            _ => {}
        }
    }
    out
}

// ---------------------------------------------------------------- running a script

/// A script being run: who for, its job, what it has said so far.
pub struct Runner<'a> {
    app: &'a App,
    who: Who,
    job: Option<String>,
    views: &'a HashMap<String, String>,
    /// Each block's variables as they were before its `DECLARE`s, to put back when it ends.
    blocks: Vec<Vec<(String, Option<crate::vars::Var>)>>,
    /// How deep in blocks and loops (a `DECLARE PARAMETER` only at the top).
    nested: usize,
    /// The script is one statement, and a block that is all of it is in force: its top is the
    /// script's (`CREATE TASK … AS BEGIN DECLARE PARAMETER …; … END`).
    sole: bool,
    whole: bool,
    /// A loop's row variables in force (`$r.col`).
    rows: Vec<String>,
    /// The errors handlers are handling (`RAISE;` raises the last again).
    caught: Vec<(&'static str, String)>,
    /// Where the step running starts (the line an error names).
    at: usize,
    /// The script's text, which each step's place counts in (`at`; a statement's spot, `codes::lifted`).
    text: &'a str,
    last: crate::answer::Whole, // (whole: a runner is shared across its steps' awaits, and a stream isn't `Sync`)
    /// Why `last` has no rows to give, when its statement gave them to an earlier send of the script (`returning::EARLIER`):
    /// the script's error if it ends there.
    lost: Option<anyhow::Error>,
    /// `ASYNC` statements going on beside the script, and how those ended went (`AWAIT` says): shared
    /// with what waits beside a step (`beside`), so an `AWAIT` in a block sees them too.
    started: Arc<std::sync::Mutex<Started<'a>>>,
    /// The statements of the script's that wrote, or may have (`stands`), whichever of its runners ran them.
    wrote: Arc<AtomicUsize>,
}

/// `ASYNC` statements going on, and what those ended said.
#[derive(Default)]
struct Started<'a> {
    /// Each where it starts, its handle (`$h = ASYNC …`), how it ended.
    going: FuturesUnordered<BoxFuture<'a, (usize, Option<String>, Result<()>)>>,
    /// Handles started and not ended.
    running: HashSet<String>,
    /// Handles ended: None if they did, else their error (`AWAIT $h` again says it again).
    ended: HashMap<String, Option<String>>,
    /// Failures not yet raised, where each started (`AWAIT ALL` raises the first).
    failed: Vec<(usize, Option<String>, anyhow::Error)>,
}

impl Started<'_> {
    /// Take in what has ended; Ready once nothing is going.
    fn poll(&mut self, cx: &mut std::task::Context) -> Poll<()> {
        loop {
            match self.going.poll_next_unpin(cx) {
                Poll::Ready(Some((at, h, out))) => {
                    if let Some(h) = &h {
                        self.running.remove(h);
                        self.ended.insert(h.clone(), out.as_ref().err().map(|e| format!("{e:#}")));
                    }
                    if let Err(e) = out {
                        self.failed.push((at, h, e));
                    }
                }
                Poll::Ready(None) => return Poll::Ready(()),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Run `sql`, a script: its statements in turn, blocks, branches and loops as they say. The answer
/// is its last statement's, or what `RETURN` gives.
pub async fn run(app: &App, sql: &str, views: &HashMap<String, String>, who: Who, job: Option<String>) -> Result<Answer> {
    let steps = parse(sql)?;
    let one = steps.len() == 1;
    let (wrote, again) = (Arc::new(AtomicUsize::new(0)), job.as_deref().is_some_and(|j| !crate::log::made_here(j)));
    let go = async {
        let mut r = Runner { app, who, job, views, blocks: vec![], nested: 0, sole: one, whole: false, rows: vec![], caught: vec![], at: 0, text: sql, last: crate::answer::Whole::done(serde_json::json!({})), lost: None, started: Default::default(), wrote: wrote.clone() };
        for (i, (at, s)) in steps.iter().enumerate() {
            r.at = *at;
            let path = if one { String::new() } else { i.to_string() };
            let flow = match r.beside(s.as_ref(), *at, path).await {
                Err(e) if one && s.plain().is_some() => return Err(e),
                Err(e) if one => return Err(e.context(format!("line {}", line(sql, r.at)))),
                Err(e) if s.plain().is_some() => return Err(e.context(statement(i, s.plain().unwrap_or_default()))),
                Err(e) => return Err(e.context(format!("line {}", line(sql, r.at))).context(statement(i, &sql[*at..end_of(&steps, i, sql)]))),
                Ok(f) => f,
            };
            match flow {
                Flow::Next => {}
                Flow::Return => break,
                Flow::Leave(l) | Flow::Iterate(l) => bail!(crate::codes::coded("42601", format!("LEAVE or ITERATE {} outside a loop or a block of that name (give the loop a label: outer: LOOP … END LOOP, and LEAVE outer inside it)", l.unwrap_or_default()))),
            }
        }
        r.settle().await.map_err(|e| e.context(format!("line {}", line(sql, r.at))))?; // (what it started with ASYNC ends before it does)
        match r.lost {
            Some(e) => Err(e),
            None => Ok(r.last.answer()),
        }
    };
    let ran = match (one && steps[0].1.plain().is_some(), crate::vars::scoped()) {
        (true, _) => go.await, // (a lone DECLARE with no session is refused: nothing would read it)
        (false, true) => crate::txn::in_block(app, go).await, // (several: what they SET LOCAL holds to the last, and an error undoes what they SET)
        (false, false) => crate::vars::local(crate::txn::in_block(app, go)).await, // (no session: the script's variables are its own)
    };
    ran.map_err(|e| if wrote.load(Relaxed) > 0 && !again { stands(e) } else { e })
}

/// A script's error once one of its statements has written, or may have (`log::stands`). Not when the client named its job,
/// whose part each statement has: sent again under it, each lands once.
fn stands(e: anyhow::Error) -> anyhow::Error {
    crate::log::stands(e, "what the statements before it wrote stands: look before sending the whole text again (sent with a job of its own, as `?job=` or the clients' `job=`, it lands once however often it is sent)")
}

/// A one-row column's value as text (NULL: None), as SQL casts it.
fn text_of(col: &dyn Array) -> Result<Option<String>> {
    let t = datafusion::arrow::compute::cast(&datafusion::arrow::array::make_array(col.to_data()), &datafusion::arrow::datatypes::DataType::Utf8)?;
    Ok(t.as_string_opt::<i32>().filter(|a| a.is_valid(0)).map(|a| a.value(0).to_string()))
}

fn end_of(steps: &Steps, i: usize, sql: &str) -> usize { steps.get(i + 1).map_or(sql.len(), |(at, _)| *at) }
fn line(text: &str, at: usize) -> usize { text[..at.min(text.len())].matches('\n').count() + 1 }

tokio::task_local! {
    /// Set while a stored procedure's statements run for a caller who isn't shown its code (S27).
    static UNSHOWN: ();
}

/// Run `go` with its errors quoting none of the code they come from: a statement is named by its
/// number (and line, in a block), a condition or a query as `…`. A stored procedure called by a user who isn't shown
/// its code (`rights::Scope::shows_code`) runs so, or a failed call would show that user what listings hide.
pub async fn unshown<T>(go: impl std::future::Future<Output = T>) -> T { UNSHOWN.scope((), go).await }

fn quoted() -> bool { UNSHOWN.try_with(|_| ()).is_err() }

/// The statement being run as whoever runs it wrote it (`authored::text`), whose names they know already: none of a text made
/// from it, whose passes wrote every column a `*` stands for, nor of a procedure's they aren't shown (`unshown`).
pub(crate) fn asked() -> std::sync::Arc<str> { crate::authored::text().filter(|_| quoted()).unwrap_or_else(|| std::sync::Arc::from("")) }

/// The `i`th statement, as an error names it: its number and its first 80 characters (its number alone inside `unshown`).
fn statement(i: usize, s: &str) -> String { if quoted() { format!("statement {}: {}", i + 1, short(s)) } else { format!("statement {}", i + 1) } }

/// A piece of the script, as an error quotes it: its first 80 characters, or `…` inside `unshown`.
fn short(s: &str) -> String {
    if !quoted() {
        return "…".into();
    }
    let s = s.trim().trim_end_matches(';').split_whitespace().collect::<Vec<_>>().join(" ");
    if s.chars().count() > 80 { format!("{}…", s.chars().take(80).collect::<String>()) } else { s }
}

impl<'a> Runner<'a> {
    /// The script's answer so far: `last`, or why it has none to give (`lost`).
    fn answered(&mut self, last: crate::answer::Whole, lost: Option<anyhow::Error>) { (self.last, self.lost) = (last, lost); }

    /// Steps in turn, until one says otherwise.
    fn list<'b>(&'b mut self, steps: &'b Steps, path: &'b str) -> BoxFuture<'b, Result<Flow>> {
        Box::pin(async move {
            for (j, (at, s)) in steps.iter().enumerate() {
                self.at = *at;
                let place = if path.is_empty() { j.to_string() } else { format!("{path}.{j}") };
                match self.beside(s.as_ref(), *at, place).await? {
                    Flow::Next => {}
                    other => return Ok(other),
                }
            }
            Ok(Flow::Next)
        })
    }

    fn started(&self) -> std::sync::MutexGuard<'_, Started<'a>> { self.started.lock().unwrap_or_else(|e| e.into_inner()) }

    /// A step run while the `ASYNC` statements started before it go on. (One task polls both, so
    /// the statements' state is locked only between polls, never held across one.)
    async fn beside(&mut self, s: &dyn Step, at: usize, place: String) -> Result<Flow> {
        if self.started().going.is_empty() {
            return s.run(self, at, place).await;
        }
        let started = self.started.clone();
        let going = std::future::poll_fn(move |cx| {
            let _ = started.lock().unwrap_or_else(|e| e.into_inner()).poll(cx);
            Poll::<()>::Pending
        });
        tokio::select! {
            out = s.run(self, at, place) => out,
            _ = going => unreachable!("it never ends"),
        }
    }

    /// Wait for every `ASYNC` statement (`AWAIT ALL`, and a script's end): the first failure's error,
    /// at its line.
    async fn settle(&mut self) -> Result<()> {
        let started = self.started.clone();
        std::future::poll_fn(|cx| started.lock().unwrap_or_else(|e| e.into_inner()).poll(cx)).await;
        let failed = std::mem::take(&mut self.started().failed);
        match failed.into_iter().next() {
            Some((at, _, e)) => {
                self.at = at;
                Err(e.context("ASYNC"))
            }
            None => Ok(()),
        }
    }

    /// Wait for `id`: an `ASYNC` statement of this script's (`$h = ASYNC …`), else a run in
    /// `pondra.runs` (`pondra.start`'s): its error if it failed.
    async fn wait(&mut self, id: &str) -> Result<()> {
        let started = self.started.clone();
        let ours = std::future::poll_fn(|cx| {
            let mut s = started.lock().unwrap_or_else(|e| e.into_inner());
            let _ = s.poll(cx);
            match (s.ended.get(id), s.running.contains(id)) {
                (Some(out), _) => Poll::Ready(Some(out.clone())),
                (None, true) => Poll::Pending,
                (None, false) => Poll::Ready(None),
            }
        })
        .await;
        match ours {
            None => crate::runs::wait(self.app, id, &self.who.scope).await,
            Some(None) => Ok(()),
            Some(Some(said)) => {
                let mut s = self.started();
                let i = s.failed.iter().position(|(_, h, _)| h.as_deref() == Some(id));
                let (at, e) = match i.map(|i| s.failed.remove(i)) {
                    Some((at, _, e)) => (Some(at), e),
                    None => (None, anyhow::anyhow!(said)), // (raised before: said again)
                };
                drop(s);
                self.at = at.unwrap_or(self.at);
                Err(e.context("ASYNC"))
            }
        }
    }

    /// A runner for work beside this one (a `PARALLEL` pass, an `ASYNC` statement): the same caller
    /// and job, the loops' rows in force, nothing else.
    fn child(&self) -> Runner<'a> {
        let (blocks, caught, last) = (vec![], self.caught.clone(), crate::answer::Whole::done(serde_json::json!({})));
        Runner { app: self.app, who: self.who.clone(), job: self.job.clone(), views: self.views, blocks, nested: self.nested + 1, sole: false, whole: false, rows: self.rows.clone(), caught, at: self.at, text: self.text, last, lost: None, started: Default::default(), wrote: self.wrote.clone() }
    }

    /// `FOR … PARALLEL n`: up to `n` passes at once, each with a copy of the variables (what it sets
    /// stays its own); new passes stop once one fails, and the loop fails with that pass's error after
    /// the others end. A pass's statements are its place in the job, as in a loop one at a time.
    async fn parallel(&self, var: &str, batches: &[RecordBatch], width: &str, body: &Steps, path: &str, label: &Option<String>) -> Result<Flow> {
        ensure!(!crate::txn::open(), crate::codes::coded("25001", "PARALLEL runs outside a transaction (its passes would share it): COMMIT first"));
        let width = self.texts(&[width.to_string()]).await?.pop().flatten().and_then(|w| w.parse::<usize>().ok()).filter(|w| (1..=64).contains(w));
        let width = width.ok_or_else(|| crate::codes::coded("22023", "PARALLEL takes how many passes run at once: 1 to 64"))?;
        let (mut passes, mut seen) = (vec![], HashMap::new());
        for b in batches {
            for row in 0..b.num_rows() {
                let schema = b.schema();
                let cols = schema.fields().iter().zip(b.columns()).filter(|(_, c)| !c.data_type().is_nested());
                let vars = cols.map(|(f, c)| Ok((format!("{var}__{}", f.name().to_lowercase()), crate::vars::of_column(c.slice(row, 1).as_ref())?)));
                passes.push((tag(b, row, &mut seen)?, vars.collect::<Result<Vec<_>>>()?));
            }
        }
        let stop = AtomicBool::new(false);
        let run = |(n, (tag, row)): (usize, (String, Vec<(String, crate::vars::Var)>))| {
            let (mut child, own, stop) = (self.child(), crate::vars::snapshot(), &stop);
            child.rows.push(var.to_string());
            own.own.lock().unwrap().extend(row);
            crate::vars::with_own(own, async move {
                if stop.load(Relaxed) {
                    return Ok(());
                }
                let out = child.pass(body, path, &tag, label).await;
                let out = match (out, child.settle().await) {
                    (Err(e), _) | (_, Err(e)) => Err(e),
                    (Ok(None), _) => Ok(()),
                    (Ok(Some(_)), _) => Err(crate::codes::coded("42601", "LEAVE and RETURN can't end a PARALLEL loop: its passes run apart (ITERATE ends a pass)")),
                };
                stop.fetch_or(out.is_err(), Relaxed);
                out.with_context(|| format!("FOR {var} … PARALLEL, pass {}", n + 1))
            })
        };
        let outs: Vec<Result<()>> = futures::stream::iter(passes.into_iter().enumerate()).map(run).buffer_unordered(width).collect().await;
        outs.into_iter().find_map(Result::err).map_or(Ok(Flow::Next), Err)
    }

    /// Steps in a scope of their own: its `DECLARE`s, and anything kept in `keep`, put back after.
    async fn scoped(&mut self, steps: &Steps, path: &str) -> Result<Flow> {
        self.blocks.push(vec![]);
        self.nested += 1;
        let out = self.list(steps, path).await;
        self.nested -= 1;
        self.unwind();
        out
    }

    fn unwind(&mut self) {
        for (name, was) in self.blocks.pop().unwrap_or_default().into_iter().rev() {
            crate::vars::put(&name, was);
        }
    }

    fn keep(&mut self, name: &str) {
        let was = crate::vars::get(name);
        match self.blocks.last_mut() {
            Some(b) => b.push((name.to_string(), was)),
            None => {}
        }
    }

    /// A statement as written made ready: a loop's `$r.col` its variable, `IDENTIFIER(…)` a name.
    async fn ready(&self, s: &str) -> Result<String> {
        let mut s = self.dotted(s);
        while names_identifier(&s) {
            let m = IDENTIFIER.find(&s).expect("a match");
            let mut r = Reader::new(&s[m.end()..]);
            let inner = r.until(&[]);
            let close = m.end() + r.at();
            ensure!(s[close..].starts_with(')'), crate::codes::coded("42601", "IDENTIFIER( without its )"));
            let row = self.select(&format!("SELECT ({inner})")).await?;
            let name = text_of(row.column(0).as_ref())?.with_context(|| format!("IDENTIFIER({inner}) is NULL"))?;
            let quoted = name.split('.').map(|p| format!("\"{}\"", p.replace('"', "\"\""))).collect::<Vec<_>>().join(".");
            s.replace_range(m.start()..close + 1, &quoted);
        }
        // (last: a statement's clauses of the installed extensions read into Pondra's SQL, so every statement of a script, a block,
        // a body or a loop's query meets them at its turn, after an INSTALL before it: `clauses::read`)
        Ok(self.clauses(&s).await?.unwrap_or(s))
    }

    /// The installed extensions' clauses read into Pondra's SQL in one statement of the script (`clauses::read`): None when no
    /// clause changed it.
    async fn clauses(&self, s: &str) -> Result<Option<String>> { crate::statement::read_text(self.app, &self.who, s).await }

    /// `$r.col` → `$r__col`, for the loops' rows in force.
    fn dotted(&self, s: &str) -> String {
        let mut s = s.to_string();
        if self.rows.is_empty() || !s.contains('.') {
            return s;
        }
        let t = tokens(&s);
        for i in (0..t.len().saturating_sub(2)).rev() {
            let (v, dot, col) = (t[i], t[i + 1], t[i + 2]);
            if v.k != K::Var {
                continue; // (and only a `$name` is cut after its `$`: a word may start with a wide character)
            }
            let row = &s[v.at + 1..v.end];
            if dot.at == v.end && &s[dot.at..dot.end] == "." && col.k == K::Word && col.at == dot.end && self.rows.iter().any(|r| r == row) {
                let to = format!("${row}__{}", s[col.at..col.end].to_lowercase());
                s.replace_range(v.at..col.end, &to);
            }
        }
        s
    }

    /// `sql` (a query, its loops' rows already in place), its `$name`s bound: one row.
    async fn select(&self, sql: &str) -> Result<RecordBatch> {
        let sql = crate::routines::prepare(&self.app.lake, &self.dotted(sql), &HashMap::new(), self.views, &self.who.scope).await?;
        let rows = crate::vars::answer(self.app, &sql, &self.who.scope).await?;
        ensure!(!rows.is_empty(), "no answer");
        let row = datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?;
        ensure!(row.num_rows() == 1, crate::codes::coded("21000", format!("one value, not {} rows", row.num_rows())));
        Ok(row)
    }

    /// `SELECT {select}`, made ready and bound: one row.
    async fn row(&self, select: &str) -> Result<RecordBatch> { self.select(&self.ready(&format!("SELECT {select}")).await?).await.with_context(|| short(select)) }

    /// Is `cond` true (NULL is not)?
    async fn truth(&self, cond: &str) -> Result<bool> {
        // (in a WHERE, where DataFusion plans EXISTS and IN as joins: not in a SELECT's list)
        let sql = self.ready(&format!("SELECT 1 AS t WHERE ({cond})")).await?;
        let sql = crate::routines::prepare(&self.app.lake, &sql, &HashMap::new(), self.views, &self.who.scope).await?;
        let rows = crate::vars::answer(self.app, &sql, &self.who.scope).await.with_context(|| format!("the condition {}", short(cond)))?;
        Ok(rows.iter().any(|b| b.num_rows() > 0))
    }

    /// Values as text (NULL: None).
    async fn texts(&self, exprs: &[String]) -> Result<Vec<Option<String>>> {
        if exprs.is_empty() {
            return Ok(vec![]);
        }
        let row = self.row(&exprs.iter().map(|e| format!("({e})")).collect::<Vec<_>>().join(", ")).await?;
        row.columns().iter().map(|c| text_of(c.as_ref())).collect()
    }

    /// A plain statement, as `routines::one` runs one; a `DECLARE` in a block is the block's. It is run as it reads here,
    /// before its macros are read in (`prepare`): a view made keeps its comments (`authored.rs`).
    /// `at`: where it starts in the script's text.
    async fn plain(&mut self, s: &str, at: usize, path: &str) -> Result<()> {
        // (the clauses are read first, so what a view or a procedure keeps as its text is the text its clauses made: `authored`)
        let read = self.clauses(s).await?.unwrap_or_else(|| s.to_string());
        crate::authored::sent(&read, self.plain_as_sent(s, &read, at, path)).await
    }

    /// `read`: the statement `written` with its clauses read, which runs.
    async fn plain_as_sent(&mut self, written: &str, read: &str, at: usize, path: &str) -> Result<()> {
        let s = self.ready(read).await?;
        let job = self.job.as_ref().map(|j| if path.is_empty() { j.clone() } else { format!("{j}:{path}") });
        let ready = crate::codes::Places::of(&s, written);
        let (s, sent) = match crate::vars::change(&s) {
            Some(crate::vars::Change::Declare { name, parameter, .. }) if self.nested > 0 => {
                ensure!(!parameter || (self.whole && self.nested == 1), "DECLARE PARAMETER ${name}: a script's parameters are declared at its top, not in a block or a loop");
                self.keep(&name);
                (s, crate::codes::Places::Lost)
            }
            Some(_) => (s, crate::codes::Places::Lost), // (`DECLARE $day …`, `$day = …`: worked out by `one`)
            None => crate::routines::prepare_sent(&self.app.lake, &s, &HashMap::new(), self.views, &self.who.scope).await?,
        };
        // (a place in its plan is one in the script's text where nothing changed it from the text as written there, or
        // only its tree did and the text there names what the error does: E1)
        let writes = crate::statement::writes(&s);
        self.wrote.fetch_add(usize::from(writes), Relaxed); // (from its start: one an ASYNC still runs may land as well)
        let ran = Box::pin(crate::routines::one(self.app, &s, self.who.clone(), job)).await;
        // (it wrote nothing: refused as never run, or kept by a transaction that is open still, which its COMMIT writes)
        if writes && (crate::txn::open() || ran.as_ref().is_err_and(|e| crate::codes::of(e) == "57P03")) {
            self.wrote.fetch_sub(1, Relaxed);
        }
        if let Err(e) = &ran {
            if format!("{e:#}").contains(crate::returning::EARLIER) {
                // (the script sent again: this write's rows went with its first answer, and only the last statement's are the script's)
                self.answered(crate::answer::Whole::done(serde_json::json!({"duplicate": true})), ran.err());
                return Ok(());
            }
        }
        let ran = ran.map_err(|e| match ready.and(sent) {
            crate::codes::Places::Sent => crate::codes::lifted(e, written, self.text, at),
            crate::codes::Places::Tree => crate::codes::lifted_checked(e, written, self.text, at),
            crate::codes::Places::Lost => e,
        });
        self.answered(ran?.whole().await?, None);
        Ok(())
    }

    /// Set `$name` from a one-row column (`INTO`): cast to its declared type, if it has one.
    async fn set(&self, name: &str, col: &dyn Array) -> Result<()> {
        let v = crate::vars::of_column(col)?;
        Box::pin(crate::vars::apply(self.app, crate::vars::Change::Set { name: name.to_string(), value: v.sql }, &self.who.scope)).await?;
        Ok(())
    }

    /// A loop's body, run as its pass says: `Some(flow)` ends the loop with that flow. `n` is the
    /// pass's place in the job (its number, or a FOR row's `tag`).
    async fn pass(&mut self, body: &Steps, path: &str, n: &str, label: &Option<String>) -> Result<Option<Flow>> {
        let ours = |l: &Option<String>| l.is_none() || l == label;
        // A pass that reads only variables never waits, so a loop would hold its thread for good:
        // nothing else would run there, and a task's timeout, or a caller gone, would never stop it.
        tokio::task::yield_now().await;
        Ok(match self.scoped(body, &format!("{path}#{n}")).await? {
            Flow::Next => None,
            Flow::Iterate(l) if ours(&l) => None,
            Flow::Leave(l) if ours(&l) => Some(Flow::Next),
            other => Some(other),
        })
    }
}

/// A FOR row's place in its loop's job: its values, hashed, and how many equal rows came before it,
/// never its number. A run retried with its job whose query gives the rows in another order (no
/// ORDER BY, a spread query) gives each row the place it had, so each row's statements write once.
fn tag(b: &RecordBatch, row: usize, seen: &mut HashMap<u64, usize>) -> Result<String> {
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    let mut h = 0xcbf29ce484222325u64; // (FNV-1a: the same in every build, as a job's parts must be)
    for c in b.columns() {
        let text = format!("{}:{}", c.data_type(), ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default().with_null("\\N"))?.value(row));
        h = text.bytes().chain([0]).fold(h, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
    }
    let k = seen.entry(h).or_insert(0);
    *k += 1;
    Ok(format!("{h:016x}.{}", *k - 1))
}

// ---------------------------------------------------------------- the kinds of statement

struct Plain(String);

impl Step for Plain {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            r.plain(&self.0, at, &path).await?;
            Ok(Flow::Next)
        })
    }
    fn plain(&self) -> Option<&str> { Some(&self.0) }
}

/// `BEGIN … [EXCEPTION WHEN … THEN …] END`
struct Block {
    label: Option<String>,
    body: Steps,
    handlers: Vec<(Vec<String>, Steps)>,
}

fn block(r: &mut Reader, label: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    if !opens(r.text, &r.t, r.i) {
        return Ok(None); // (BEGIN; BEGIN TRANSACTION: a transaction's)
    }
    r.i += 1;
    let body = r.steps(&["exception", "end"])?;
    let mut handlers = vec![];
    if r.eat("exception") {
        while r.eat("when") {
            let conditions = r.until(&["then"]).split(|c: char| c.is_whitespace()).filter(|w| !w.is_empty() && !w.eq_ignore_ascii_case("or")).map(|w| w.trim_matches('\'').to_lowercase()).collect::<Vec<_>>();
            r.expect("then", "EXCEPTION WHEN …")?;
            handlers.push((conditions, r.steps(&["when", "end"])?));
        }
    }
    r.end("", opened)?;
    Ok(Some(Box::new(Block { label, body, handlers })))
}

/// The SQLSTATEs a handler's words name: a code (`'40001'`, `SQLSTATE '40001'`), one of Postgres's
/// names (`serialization_failure`), `OTHERS` or `SQLEXCEPTION` (every error).
fn catches(words: &[String], code: &str) -> bool {
    words.iter().any(|w| matches!(w.as_str(), "others" | "sqlexception") || w == &code.to_lowercase() || crate::codes::named(w) == Some(code))
}

impl Step for Block {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            r.blocks.push(vec![]);
            let whole = std::mem::replace(&mut r.whole, r.sole && r.nested == 0);
            r.nested += 1;
            let out = r.list(&self.body, &path).await;
            r.whole = whole;
            let out = match out {
                Err(e) => match self.handlers.iter().find(|(w, _)| catches(w, crate::codes::of(&e))) {
                    Some((_, handler)) => {
                        let (code, said) = (crate::codes::of(&e), crate::codes::told(&e, r.who.scope.shows_code()));
                        r.at = at;
                        for (name, value) in [("error", said.clone()), ("sqlstate", code.to_string())] {
                            r.keep(name);
                            crate::vars::put(name, Some(crate::vars::text(&value)));
                        }
                        r.caught.push((code, said));
                        let out = r.list(handler, &format!("{path}!")).await;
                        r.caught.pop();
                        out
                    }
                    None => Err(e),
                },
                ok => ok,
            };
            r.nested -= 1;
            r.unwind();
            Ok(match out? {
                Flow::Leave(Some(l)) if Some(&l) == self.label.as_ref() => Flow::Next,
                f => f,
            })
        })
    }
}

/// `IF … THEN … ELSEIF … ELSE … END IF`, and `CASE` as one.
struct Branch {
    arms: Vec<(String, Steps)>,
    otherwise: Steps,
}

fn branch(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    r.i += 1;
    let mut arms = vec![];
    loop {
        let cond = r.expr(&["then"], "IF")?;
        r.expect("then", "IF …")?;
        arms.push((cond, r.steps(&["elseif", "elsif", "else", "end"])?));
        if !(r.eat("elseif") || r.eat("elsif")) {
            break;
        }
    }
    let otherwise = if r.eat("else") { r.steps(&["end"])? } else { vec![] };
    r.end("if", opened)?;
    Ok(Some(Box::new(Branch { arms, otherwise })))
}

/// `CASE [$x] WHEN … THEN … [ELSE …] END CASE`: a branch whose conditions are `$x = …` (or as written).
fn case(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    r.i += 1;
    let subject = Some(r.until(&["when"])).filter(|s| !s.is_empty());
    let mut arms = vec![];
    while r.eat("when") {
        let v = r.expr(&["then"], "WHEN")?;
        r.expect("then", "CASE … WHEN …")?;
        let cond = subject.as_ref().map_or(v.clone(), |s| format!("({s}) = ({v})"));
        arms.push((cond, r.steps(&["when", "else", "end"])?));
    }
    let otherwise = if r.eat("else") { r.steps(&["end"])? } else { vec![] };
    r.end("case", opened)?;
    Ok(Some(Box::new(Branch { arms, otherwise })))
}

impl Step for Branch {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            for (i, (cond, steps)) in self.arms.iter().enumerate() {
                r.at = at;
                if r.truth(cond).await? {
                    return r.scoped(steps, &format!("{path}.{i}")).await;
                }
            }
            r.scoped(&self.otherwise, &format!("{path}.e")).await
        })
    }
}

/// `WHILE … DO … END WHILE`, `REPEAT … UNTIL … END REPEAT`, `LOOP … END LOOP`, `FOR r IN (…) DO … END FOR`.
struct Loop {
    label: Option<String>,
    kind: Kind,
    body: Steps,
}

enum Kind {
    While(String),
    Until(String),
    Ever,
    /// The row's name, the query, and `PARALLEL n`'s n.
    For(String, String, Option<String>),
}

fn while_(r: &mut Reader, label: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    r.i += 1;
    let cond = r.expr(&["do"], "WHILE")?;
    r.expect("do", "WHILE …")?;
    let body = r.steps(&["end"])?;
    r.end("while", opened)?;
    Ok(Some(Box::new(Loop { label, kind: Kind::While(cond), body })))
}

fn repeat(r: &mut Reader, label: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    r.i += 1;
    let body = r.steps(&["until"])?;
    r.expect("until", "REPEAT …")?;
    let cond = r.expr(&["end"], "UNTIL")?;
    r.end("repeat", opened)?;
    Ok(Some(Box::new(Loop { label, kind: Kind::Until(cond), body })))
}

fn loop_(r: &mut Reader, label: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    r.i += 1;
    let body = r.steps(&["end"])?;
    r.end("loop", opened)?;
    Ok(Some(Box::new(Loop { label, kind: Kind::Ever, body })))
}

fn for_(r: &mut Reader, label: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let opened = r.at();
    let named = r.word_at(r.i + 1).or_else(|| r.t.get(r.i + 1).filter(|x| x.k == K::Var).map(|x| r.text[x.at + 1..x.end].to_lowercase())); // (`FOR r`, or `FOR $r` as every other variable)
    let (Some(var), Some("in" | "as")) = (named, r.word_at(r.i + 2).as_deref()) else { return Ok(None) };
    r.i += 3;
    let mut query = r.expr(&["do", "parallel"], "FOR … IN")?;
    if wrapped(&query) {
        query = query[1..query.len() - 1].trim().to_string(); // ((SELECT …): the query)
    }
    let parallel = match r.eat("parallel") {
        true => Some(r.expr(&["do"], "PARALLEL")?),
        false => None,
    };
    r.expect("do", "FOR … IN (query)")?;
    let body = r.steps(&["end"])?;
    r.end("for", opened)?;
    Ok(Some(Box::new(Loop { label, kind: Kind::For(var, query, parallel), body })))
}

/// Is `q` one pair of parentheses around the rest (`(SELECT …)`)?
fn wrapped(q: &str) -> bool {
    let t = tokens(q);
    let mut depth = 0;
    for (i, x) in t.iter().enumerate() {
        depth += (x.k == K::Open) as i32 - (x.k == K::Close) as i32;
        if depth == 0 {
            return i == t.len() - 1 && t[0].k == K::Open;
        }
    }
    false
}

impl Step for Loop {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            if let Kind::For(var, query, parallel) = &self.kind {
                r.at = at;
                let q = crate::routines::prepare(&r.app.lake, &r.ready(query).await?, &HashMap::new(), r.views, &r.who.scope).await?;
                let batches = Box::pin(r.app.query(&q, None, &r.who.scope)).await.with_context(|| format!("FOR {var} IN ({})", short(query)))?;
                if let Some(width) = parallel {
                    return r.parallel(var, &batches, width, &self.body, &path, &self.label).await;
                }
                let (mut n, mut seen) = (0, HashMap::new());
                r.rows.push(var.clone());
                r.blocks.push(vec![]);
                let out = async {
                    for b in &batches {
                        for row in 0..b.num_rows() {
                            let tag = tag(b, row, &mut seen)?;
                            for (f, col) in b.schema().fields().iter().zip(b.columns()) {
                                let name = format!("{var}__{}", f.name().to_lowercase());
                                if n == 0 {
                                    r.keep(&name);
                                }
                                if !col.data_type().is_nested() {
                                    crate::vars::put(&name, Some(crate::vars::of_column(col.slice(row, 1).as_ref())?));
                                }
                            }
                            if let Some(f) = r.pass(&self.body, &path, &tag, &self.label).await? {
                                return Ok(f);
                            }
                            n += 1;
                        }
                    }
                    Ok(Flow::Next)
                }
                .await;
                r.rows.pop();
                r.unwind();
                return out;
            }
            for n in 0.. {
                r.at = at;
                if let Kind::While(c) = &self.kind {
                    if !r.truth(c).await? {
                        break;
                    }
                }
                if let Some(f) = r.pass(&self.body, &path, &n.to_string(), &self.label).await? {
                    return Ok(f);
                }
                r.at = at;
                if let Kind::Until(c) = &self.kind {
                    if r.truth(c).await? {
                        break;
                    }
                }
            }
            Ok(Flow::Next)
        })
    }
}

/// `ASYNC statement`: started, and the script goes on; `AWAIT ALL` waits for it (and the script's
/// end does). It runs with a copy of the variables, as a `PARALLEL` pass does.
/// `ASYNC statement`, or `$h = ASYNC statement` (its handle in `$h`, for `AWAIT $h`).
struct Async(Arc<dyn Step>, Option<String>);

fn async_(r: &mut Reader, handle: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let line = r.line(r.at());
    r.i += 1;
    ensure!(r.t.get(r.i).is_some_and(|x| x.k != K::Semi), "line {line}: ASYNC starts a statement: ASYNC CALL load('orders'), ASYNC INSERT …, ASYNC BEGIN … END");
    Ok(Some(Box::new(Async(Arc::from(r.step()?), handle))))
}

impl Step for Async {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, at: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            ensure!(!crate::txn::open(), crate::codes::coded("25001", "ASYNC runs outside a transaction (it would share it): COMMIT first"));
            let handle = self.1.as_ref().map(|_| crate::runs::new_id());
            if let (Some(name), Some(h)) = (&self.1, &handle) {
                Box::pin(crate::vars::apply(r.app, crate::vars::Change::Set { name: name.clone(), value: format!("'{h}'") }, &r.who.scope)).await?;
            }
            let (step, mut child, own) = (self.0.clone(), r.child(), crate::vars::snapshot());
            let h = handle.clone();
            let going = Box::pin(crate::vars::with_own(own, async move {
                let out = step.run(&mut child, at, path).await;
                let out = match (out, child.settle().await) {
                    (Err(e), _) | (_, Err(e)) => Err(e),
                    (Ok(Flow::Next), _) => Ok(()),
                    (Ok(_), _) => Err(crate::codes::coded("42601", "LEAVE, ITERATE and RETURN can't leave an ASYNC statement: it runs apart (keep the loop inside it, as ASYNC BEGIN LOOP … END LOOP; END, and RETURN after AWAIT)")),
                };
                (at, h, out)
            }));
            let mut s = r.started();
            s.running.extend(handle);
            s.going.push(going);
            Ok(Flow::Next)
        })
    }
}

/// `AWAIT ALL`: the `ASYNC` statements started so far, ended; the first failure's error.
/// `AWAIT $h[, …]`: each one, a handle (`$h = ASYNC …`) or a run's id (`pondra.start`), ended.
struct Await(Vec<String>);

fn await_(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let line = r.line(r.at());
    r.i += 1;
    if r.eat("all") {
        ensure!(r.t.get(r.i).is_none_or(|x| x.k == K::Semi), "line {line}: AWAIT ALL; or AWAIT $handle, …");
        r.eat_semi();
        return Ok(Some(Box::new(Await(vec![]))));
    }
    Ok(Some(Box::new(Await(commas(&r.rest()))))) // (`AWAIT` alone: ALL)
}

impl Step for Await {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, _: usize, _: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            if self.0.is_empty() {
                r.settle().await?;
            }
            for (e, id) in self.0.iter().zip(r.texts(&self.0).await?) {
                let id = id.with_context(|| format!("AWAIT {e}: NULL, not a handle or a run's id"))?;
                r.wait(&id).await?;
            }
            Ok(Flow::Next)
        })
    }
}

/// `LEAVE [label]`, `ITERATE [label]`, `RETURN [value]`.
enum Jump {
    Leave(Option<String>),
    Iterate(Option<String>),
    Return(Option<String>),
}

/// A pipeline's statement in a script (`STEP`, `PARALLEL`, `WAIT FOR`), refused by name with its line: `kept.rs` says the words.
/// Any other `WAIT` is a statement like the rest, and is left to the plain statement it is.
fn pipeline_word(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let line = r.line(r.at());
    let (word, next) = (r.word_at(r.i), r.word_at(r.i + 1));
    match word.and_then(|w| crate::kept::pipeline_part(&w, next.as_deref())) {
        Some(why) => Err(crate::codes::coded("0A000", format!("line {line}: {why}"))),
        None => Ok(None),
    }
}

fn leave(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    Ok(Some(Box::new(Jump::Leave(Some(r.rest().to_lowercase()).filter(|l| !l.is_empty())))))
}

fn iterate(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    Ok(Some(Box::new(Jump::Iterate(Some(r.rest().to_lowercase()).filter(|l| !l.is_empty())))))
}

fn return_(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    Ok(Some(Box::new(Jump::Return(Some(r.rest()).filter(|v| !v.is_empty())))))
}

impl Step for Jump {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, _: usize, _: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            Ok(match self {
                Jump::Leave(l) => Flow::Leave(l.clone()),
                Jump::Iterate(l) => Flow::Iterate(l.clone()),
                Jump::Return(v) => {
                    let said = match v {
                        Some(v) => crate::answer::Whole::rows(vec![r.row(&format!("({v}) AS result")).await?]),
                        None => crate::answer::Whole::done(serde_json::json!({})),
                    };
                    r.answered(said, None);
                    Flow::Return
                }
            })
        })
    }
}

/// `RAISE 'text %', $x` (an error, P0001), `RAISE NOTICE …` (a notice), `RAISE;` (the error being
/// handled, again), `PRINT value`, `ASSERT cond [, 'text']` (P0004 unless it holds).
enum Say {
    Raise { level: Option<String>, args: Vec<String> },
    Print(String),
    Assert(String, Option<String>),
}

/// `a, b, c` at the top level (not inside parentheses or strings).
fn commas(s: &str) -> Vec<String> {
    let (t, mut out, mut from, mut to, mut depth) = (tokens(s), vec![], 0, 0, 0);
    for x in &t {
        match x.k {
            K::Open => depth += 1,
            K::Close => depth -= 1,
            K::Comma if depth == 0 => {
                out.push(s[from..to].trim().to_string()); // (`to`: a comment before the comma isn't in it)
                from = x.end;
            }
            _ => {}
        }
        to = x.end;
    }
    out.push(s[from..to.max(from)].trim().to_string());
    out.retain(|x| !x.is_empty());
    out
}

fn raise(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    let level = r.word_at(r.i).filter(|w| matches!(w.as_str(), "exception" | "notice" | "warning" | "info" | "log" | "debug"));
    r.i += level.is_some() as usize;
    Ok(Some(Box::new(Say::Raise { level: level.filter(|l| l != "exception"), args: commas(&r.rest()) })))
}

fn print(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    let e = r.expr(&[], "PRINT")?;
    r.eat_semi();
    Ok(Some(Box::new(Say::Print(e))))
}

fn assert(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    r.i += 1;
    let mut all = commas(&r.rest()).into_iter();
    let cond = all.next().context("ASSERT needs a condition")?;
    Ok(Some(Box::new(Say::Assert(cond, all.next()))))
}

/// `fmt`'s `%`s → the values in turn (`%%`: a `%`), as Postgres's RAISE does.
fn format(fmt: &str, values: &[Option<String>]) -> String {
    let (mut out, mut next, mut chars) = (String::new(), values.iter(), fmt.chars().peekable());
    while let Some(c) = chars.next() {
        match c {
            '%' if chars.peek() == Some(&'%') => {
                chars.next();
                out.push('%');
            }
            '%' => out.push_str(next.next().map_or("%", |v| v.as_deref().unwrap_or("NULL"))),
            c => out.push(c),
        }
    }
    out
}

impl Step for Say {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, _: usize, _: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            match self {
                Say::Raise { level: None, args } if args.is_empty() => {
                    let (code, said) = r.caught.last().cloned().ok_or_else(|| crate::codes::coded("0Z002", "RAISE; raises the error being handled, so it goes in an EXCEPTION handler"))?;
                    return Err(crate::codes::coded(code, said));
                }
                Say::Raise { level, args } => {
                    let all = r.texts(args).await?;
                    let text = format(all.first().cloned().flatten().as_deref().unwrap_or(""), all.get(1..).unwrap_or_default());
                    match level.as_deref() {
                        None => return Err(crate::codes::coded("P0001", text)),
                        Some("warning") => crate::routines::heard(crate::answer::Notice::warning(text)),
                        Some(_) => crate::routines::heard(crate::answer::Notice::notice(text)),
                    }
                }
                Say::Print(e) => {
                    let text = r.texts(std::slice::from_ref(e)).await?.pop().flatten();
                    crate::routines::heard(crate::answer::Notice::notice(text.as_deref().unwrap_or("NULL")));
                }
                Say::Assert(cond, text) => {
                    if !r.truth(cond).await? {
                        let said = match text {
                            Some(t) => r.texts(std::slice::from_ref(t)).await?.pop().flatten().unwrap_or_default(),
                            None => format!("assertion failed: {}", short(cond)),
                        };
                        return Err(crate::codes::coded("P0004", said));
                    }
                }
            }
            Ok(Flow::Next)
        })
    }
}

/// `EXECUTE IMMEDIATE 'sql' [INTO $a, …] [USING x, …]` (the values bound as `$1`, `$2`, …), and
/// `CALL p(…) INTO $x`: a statement's answer, its first row, into variables.
struct Execute {
    sql: Option<String>,
    call: Option<String>,
    into: Vec<String>,
    using: Vec<String>,
}

fn into(r: &mut Reader) -> Vec<String> {
    let mut out = vec![];
    if r.eat("into") {
        while let Some(x) = r.t.get(r.i).filter(|x| x.k == K::Var) {
            out.push(r.text[x.at + 1..x.end].to_string());
            r.i += 1;
            if !r.t.get(r.i).is_some_and(|x| x.k == K::Comma) {
                break;
            }
            r.i += 1;
        }
    }
    out
}

fn execute(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    if r.word_at(r.i + 1).as_deref() != Some("immediate") {
        return Ok(None); // (EXECUTE name: a prepared statement's)
    }
    r.i += 2;
    if r.eat("from") {
        // (Snowflake's way to run a file: `CALL run('path', name => value, …)`)
        let path = r.expr(&["using", "into"], "EXECUTE IMMEDIATE FROM")?;
        let usage = "EXECUTE IMMEDIATE FROM 'path' [USING (name => value, …)] [INTO $a, …]";
        let given = match r.eat("using") {
            true => r.until(&["into"]).strip_prefix('(').and_then(|g| g.strip_suffix(')')).map(|g| g.trim().to_string()).with_context(|| format!("line {}: {usage}", r.line(r.at())))?,
            false => String::new(),
        };
        let call = format!("CALL run({path}{}{given})", if given.is_empty() { "" } else { ", " });
        let x = Execute { sql: None, call: Some(call), into: into(r), using: vec![] };
        ensure!(r.i >= r.t.len() || r.t[r.i].k == K::Semi, "line {}: {usage}", r.line(r.at()));
        r.eat_semi();
        return Ok(Some(Box::new(x)));
    }
    let sql = r.expr(&["into", "using"], "EXECUTE IMMEDIATE")?;
    let mut x = Execute { sql: Some(sql), call: None, into: into(r), using: vec![] };
    if r.eat("using") {
        x.using = commas(&r.until(&["into"]));
    }
    if x.into.is_empty() {
        x.into = into(r);
    }
    ensure!(r.i >= r.t.len() || r.t[r.i].k == K::Semi, "line {}: EXECUTE IMMEDIATE 'sql' [INTO $a, …] [USING value, …]", r.line(r.at()));
    r.eat_semi();
    Ok(Some(Box::new(x)))
}

fn call_into(r: &mut Reader, _: Option<String>) -> Result<Option<Box<dyn Step>>> {
    let call = r.until(&["into"]);
    let vars = into(r);
    if vars.is_empty() || r.i < r.t.len() && r.t[r.i].k != K::Semi {
        return Ok(None); // (a CALL: a statement)
    }
    r.eat_semi();
    Ok(Some(Box::new(Execute { sql: None, call: Some(call), into: vars, using: vec![] })))
}

impl Step for Execute {
    fn run<'a>(&'a self, r: &'a mut Runner<'_>, _: usize, path: String) -> BoxFuture<'a, Result<Flow>> {
        Box::pin(async move {
            let job = r.job.as_ref().map(|j| if path.is_empty() { j.clone() } else { format!("{j}:{path}") });
            let out = match (&self.sql, &self.call) {
                (Some(sql), _) => {
                    let text = r.texts(std::slice::from_ref(sql)).await?.pop().flatten().context("EXECUTE IMMEDIATE NULL")?;
                    let row = r.row(&self.using.iter().enumerate().map(|(i, u)| format!("({u}) AS \"{}\"", i + 1)).collect::<Vec<_>>().join(", ")).await;
                    let mut given = HashMap::new();
                    if !self.using.is_empty() {
                        let row = row?;
                        for (i, col) in row.columns().iter().enumerate() {
                            given.insert((i + 1).to_string(), serde_json::json!({"sql": crate::vars::of_column(col.as_ref())?.sql}));
                        }
                    }
                    Box::pin(crate::routines::script(r.app, &text, &given, r.views, r.who.clone(), job)).await.with_context(|| format!("EXECUTE IMMEDIATE {}", short(&text)))?
                }
                (None, Some(call)) => {
                    let call = crate::routines::prepare(&r.app.lake, &r.ready(call).await?, &HashMap::new(), r.views, &r.who.scope).await?;
                    Box::pin(crate::routines::one(r.app, &call, r.who.clone(), job)).await?
                }
                _ => unreachable!("an EXECUTE runs SQL or a CALL"),
            };
            let out = out.whole().await?;
            if !self.into.is_empty() {
                let batches = match out.is_rows() {
                    true => &out.rows,
                    false => bail!(crate::codes::coded("P0002", format!("INTO ${}: the statement gave no rows", self.into[0]))),
                };
                let first = batches.iter().find(|b| b.num_rows() > 0);
                for (i, name) in self.into.iter().enumerate() {
                    match first {
                        Some(b) if i < b.num_columns() => r.set(name, b.column(i).slice(0, 1).as_ref()).await?,
                        Some(b) => bail!(crate::codes::coded("42601", format!("INTO ${name}: the answer has {} columns (one variable per column: INTO $a, $b for two columns)", b.num_columns()))),
                        None => Box::pin(crate::vars::apply(r.app, crate::vars::Change::Set { name: name.clone(), value: "NULL".into() }, &r.who.scope)).await.map(|_| ())?,
                    }
                }
            }
            r.answered(out, None);
            Ok(Flow::Next)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(s: &str) -> Vec<String> { crate::routines::split(s).into_iter().map(|x| x.trim().to_string()).collect() }

    #[test]
    fn identifier_is_found_wherever_it_is_called() {
        for named in ["identifier(", "SELECT * FROM IDENTIFIER('t')", "x Identifier ($t.name)", "SELECT 1 FROM identifier('a' || 'b')"] {
            assert!(names_identifier(named), "{named}");
        }
        for not in ["", "identifie(", "SELECT identifier FROM t", "SELECT my_identifier(1)", "SELECT 1"] {
            assert!(!names_identifier(not), "{not}");
        }
    }

    /// §2.2's whole example of a pipeline (design/etl-and-bi-tools.md), as written there.
    const PIPELINE_SECTION_2_2: &str = r#"
CREATE PIPELINE sales.orders (day DATE DEFAULT current_date - 1)
  SCHEDULE 'daily at 02:00 UTC'
  WITH (retries = 2, run_as = etl)
AS BEGIN
  PARALLEL                                                  -- side by side; the block waits for both
    STEP land_orders AS
      COPY INTO raw.orders FROM 's3://shop/drop/orders/' (FORMAT csv, HEADER true);
    STEP land_customers AS                                  -- another database, through a connection
      INSERT INTO raw.customers SELECT * FROM shop.public.customers WHERE updated >= $day;
  END PARALLEL;

  STEP enrich AS CALL run('etl/enrich.py', day => $day);    -- a code file, its parameters bound

  STEP score WITH (packages = ['scikit-learn==1.7']) AS     -- or the code itself, inline
    DO LANGUAGE python $$
      df = db.sql("SELECT * FROM sales.orders_enriched WHERE day = $day").to_pandas()
      db.append("sales.scores", df.assign(score=df.amount.rank(pct=True)))
    $$;

  STEP daily AS                                             -- sales.daily is keyed by (day, region)
    INSERT OR REPLACE INTO sales.daily
    SELECT day, region, sum(amount) AS revenue FROM sales.orders_enriched
    WHERE day = $day GROUP BY ALL;

  FOR r IN (SELECT DISTINCT region FROM sales.daily WHERE day = $day) PARALLEL 4 DO
    STEP export AS                                          -- one pass per region, four at once
      COPY (SELECT * FROM sales.daily WHERE region = $r.region AND day = $day)
      TO 's3://exports/' || $r.region || '/' || $day || '.parquet' (FORMAT parquet);
  END FOR;

  STEP report WHEN $daily.rows > 0 AS                       -- another pipeline, as a child run
    EXECUTE PIPELINE sales.monthly_report (day => $day) WAIT;

  STEP alert AFTER ANY FAILED AS
    CALL pondra.notify('team', 'orders failed at ' || $run.failed || ': ' || $run.error);
  STEP tidy AFTER ALL ALWAYS AS DELETE FROM raw.orders WHERE day < $day - 30;
END;
"#;

    /// Blocks in blocks to a set depth: past it they took the stack of the thread that read them, and with it the node.
    #[test]
    fn blocks_nest_to_a_set_depth() {
        let nested = |n: usize| Reader::new(&format!("{}SELECT 1; {}", "IF true THEN ".repeat(n), "END IF; ".repeat(n))).steps(&[]).map(|steps| steps.len());
        assert_eq!(nested(DEEPEST).unwrap(), 1);
        for n in [DEEPEST + 1, 50_000] {
            assert_eq!(crate::codes::of(&nested(n).unwrap_err()), "54001", "{n}");
        }
    }

    #[test]
    fn blocks_are_one_statement() {
        assert_eq!(split("SELECT 1; IF $n = 0 THEN PRINT 'a'; ELSE PRINT 'b'; END IF; SELECT 2").len(), 3);
        assert_eq!(split("BEGIN; INSERT INTO t VALUES (1); COMMIT;").len(), 3); // (a transaction)
        assert_eq!(split("BEGIN TRANSACTION; SELECT 1; COMMIT").len(), 3);
        assert_eq!(split("BEGIN TRAN; SELECT 1; COMMIT").len(), 3); // (SQL Server's: a transaction, not a block)
        assert_eq!(split("BEGIN TRAN sales; SELECT 1; COMMIT").len(), 3);
        assert_eq!(split("BEGIN SELECT 1; IF a THEN IF b THEN SELECT 2; END IF; END IF; END; SELECT 3").len(), 2);
        assert_eq!(split("CREATE PIPELINE p AS BEGIN PARALLEL STEP a AS BEGIN SELECT 1; SELECT 2; END; STEP b AS SELECT 3; END PARALLEL; END; SELECT 4").len(), 2);
        assert_eq!(split("CREATE TASK t SCHEDULE '1 hour' AS SELECT 1 AS parallel; SELECT 2").len(), 2);
        assert_eq!(split("DROP TABLE IF EXISTS t; SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t").len(), 2);
        assert_eq!(split("SELECT CASE WHEN a THEN if(b, 1, 2) ELSE repeat('x', 2) END; IF a THEN IF (b) THEN SELECT 1; END IF; END IF").len(), 2);
        assert_eq!(split("outer: WHILE true DO LEAVE outer; END WHILE outer; SELECT x::int FROM t").len(), 2);
        assert_eq!(split("FOR r IN (SELECT 1 AS a) DO PRINT $r.a; END FOR; SELECT repeat('a', 2)").len(), 2);
        assert_eq!(split("FOR r IN (SELECT 1 AS a) PARALLEL 4 DO SELECT 1; END FOR; ASYNC BEGIN SELECT 1; SELECT 2; END; AWAIT ALL").len(), 3);
        assert_eq!(split("CREATE TASK t AFTER a AS BEGIN INSERT INTO x VALUES (1); RETURN 2; END; EXECUTE TASK a (day => 1)").len(), 2);
        assert_eq!(split("CREATE OR REPLACE TASK t SCHEDULE '1 hour' AS SELECT 1; SELECT 2").len(), 2); // (AS with no block)
        // pipelines (1.1): a block after AS, a STEP's block, PARALLEL's, and a STEP's AS inside an expression
        assert_eq!(split("CREATE PIPELINE p AS BEGIN STEP a AS SELECT 1; STEP b AS BEGIN SELECT 2; SELECT 3; END; END; SELECT 4").len(), 2);
        assert_eq!(split(&format!("{}; SELECT 1", PIPELINE_SECTION_2_2)).len(), 2);
        assert_eq!(split("CREATE OR REPLACE PIPELINE p AS BEGIN PARALLEL STEP a AS SELECT 1; STEP b AS SELECT 2; END PARALLEL; FOR r IN (SELECT 1 AS x) PARALLEL 4 DO STEP e AS SELECT $r.x; END FOR; STEP t AFTER ALL ALWAYS AS SELECT 5; END; SELECT 6").len(), 2);
        assert_eq!(split("STEP a AS BEGIN SELECT 1; SELECT 2; END; SELECT 3").len(), 2);
        assert_eq!(split("PARALLEL SELECT 1; SELECT 2; END PARALLEL; SELECT 3").len(), 2);
        assert_eq!(split("STEP a WHEN cast($n AS int) > 0 AS BEGIN SELECT 1; SELECT 2; END; SELECT 3").len(), 2);
        assert_eq!(split("SELECT 1 AS parallel; SELECT 2").len(), 2);
        assert_eq!(split("SELECT step FROM t; SELECT 2").len(), 2);
        assert!(parse("CREATE TASK t AFTER a AS BEGIN SELECT 1; SELECT 2; END").is_ok_and(|s| s.len() == 1));
        assert_eq!(inside("-- a day's load\nBEGIN DECLARE PARAMETER $d DATE; SELECT $d; END;"), Some(" DECLARE PARAMETER $d DATE; SELECT $d; "));
        assert_eq!(inside("BEGIN; SELECT 1; END"), None); // (a transaction)
        assert_eq!(inside("BEGIN SELECT 1; EXCEPTION WHEN OTHERS THEN SELECT 2; END"), None);
        assert_eq!(inside("BEGIN IF a THEN SELECT 1; END IF"), None);
        let (done, rest) = crate::routines::statements("IF a THEN SELECT 1;");
        assert!(done.is_empty() && rest.contains("IF a")); // (the shell waits for END IF)
    }

    #[test]
    fn a_blocks_words_are_read_past_strings_and_comments_as_the_tokenizer_reads_them() {
        // (11-06 audit M7: the block reader ended a string at its next quote and a comment at its first `*/`)
        assert_eq!(split("IF a THEN SELECT E'it\\'s end'; END IF; SELECT 2").len(), 2);
        assert_eq!(split("IF a THEN SELECT 1 /* a /* b */ END IF */; END IF; SELECT 2").len(), 2);
        assert_eq!(split("IF a THEN SELECT `end` FROM t; END IF; SELECT 2").len(), 2);
        assert_eq!(split("IF a THEN SELECT X'\\' END IF' AS b; END IF; SELECT 2").len(), 2);
        assert_eq!(depth("SELECT x#end FROM t"), 0); // (`x#end` is one name)
        let vars: Vec<_> = tokens("SELECT a$b, $c FROM t").iter().filter(|t| t.k == K::Var).map(|t| t.at).collect();
        assert_eq!(vars, [12], "a$b is a name, not a's $b");
    }

    #[test]
    fn an_if_whose_condition_starts_with_parentheses_is_a_statement_when_its_then_follows() {
        // (`IF (…) …` after BEGIN: a statement, or `if(…)` the function inside a CASE or an ELSE)
        assert_eq!(depth("IF (SELECT count(*) FROM h) > 0 THEN"), 1);
        assert_eq!(depth("IF (a) AND (b) THEN"), 1);
        assert_eq!(depth("IF (a) = CASE WHEN x THEN 1 END THEN"), 1);
        assert_eq!(depth("IF (a = b) THEN"), 1);
        assert_eq!(depth("SELECT CASE WHEN x THEN if(a,b,c) WHEN y THEN 2 END"), 0);
        assert_eq!(depth("SELECT CASE WHEN x THEN 1 ELSE if(a, b, c) END"), 0);
        assert_eq!(split("BEGIN IF (SELECT count(*) FROM h) > 0 THEN DELETE FROM o; END IF; DELETE FROM p; END").len(), 1);
        assert_eq!(split("IF (a) AND (b) THEN SELECT 1; END IF; SELECT 2").len(), 2);
    }

    #[test]
    fn read() {
        assert!(is("IF $n = 0 THEN PRINT 'none'; END IF"));
        assert!(is("print 'x'") && is("RAISE NOTICE 'x %', 1") && is("CALL p() INTO $x") && is("SELECT * FROM IDENTIFIER('t')"));
        assert!(!is("BEGIN") && !is("CALL p()") && !is("EXECUTE q(1)") && !is("SELECT 1") && !is("FOR x"));
        assert!(is("ASYNC INSERT INTO t VALUES (1)") && is("AWAIT ALL") && is("AWAIT $x, 'run'") && is("$h = ASYNC CALL p()") && parse("AWAIT").is_ok()); // (`AWAIT` alone: ALL)
        assert_eq!(split("$h = ASYNC BEGIN SELECT 1; SELECT 2; END; AWAIT $h").len(), 2);
        assert!(binds("$h = ASYNC CALL p(); AWAIT $h").contains(&"h".to_string()));
        assert!(parse("IF a THEN SELECT 1;").err().unwrap().to_string().contains("isn't closed"));
        assert!(parse("WHILE a DO SELECT 1; END IF;").err().unwrap().to_string().contains("END IF where the WHILE on line 1 ends"));
        assert!(parse("WHILE a DO IF b THEN SELECT 1; END; END;").is_ok_and(|s| s.len() == 1)); // (a bare END closes any block)
        assert_eq!(binds("FOR $r IN (SELECT 1) DO $t := $r.a; END"), ["error", "sqlstate", "r", "t"]);
        assert_eq!(binds("FOR r IN (SELECT 1) DO $n = $n + 1; END FOR; CALL p() INTO $a, $b"), ["error", "sqlstate", "r", "n", "a", "b"]);
        assert_eq!(format("a % b %% c %", &[Some("1".into()), None]), "a 1 b % c NULL");
        assert_eq!(commas("'x %', f(a, b), $c"), ["'x %'", "f(a, b)", "$c"]);
        // (a comment after an expression isn't in it; one inside is)
        assert_eq!(commas("'x' -- a, b\n, $c /* d */"), ["'x'", "$c"]);
        let text = "$a > 1 -- many\n and $b /* all */ then";
        assert_eq!(Reader::new(text).until(&["then"]), "$a > 1 -- many\n and $b");
        assert_eq!(Reader::new("/* none */").until(&[]), "");
    }
}
