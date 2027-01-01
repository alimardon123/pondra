//! The registry's passes section (designs/redesign/redesign.md §5, the statement pipeline's front, and §6): each pass of
//! the front's text phase, what triggers it, and the one matcher that finds, in one scan of a statement's text, the passes
//! it may need. A pass runs only when its trigger is in the text, so a statement that triggers none pays one scan however
//! many passes the build's extensions add.
//!
//! A trigger is a superset of its pass's own look: its words, each where it stands as a whole word anywhere in the text
//! (in a string or a comment too), and its marks, each a run of symbols or letters anywhere. A pass whose trigger is not in
//! a text must have nothing to do there; the corpus test and the check (`checked`) hold every pass to that.
//!
//! The tree passes (`pondra.diff`, the measures, the expander, MATCH_RECOGNIZE, Postgres's casts, DuckDB's forms) are the
//! registry's too, in their own section (`front::Trees`, step 8's PR 9b): they take the host, which lives a floor above.
use crate::sorts::Sorts;
use aho_corasick::{AhoCorasick, AhoCorasickBuilder, AhoCorasickKind, MatchKind};
use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

/// Where a pass runs in the front, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    /// On the statement as it was sent: refuses one that is another database's, or 1.1's, with what to write.
    Refuse,
    /// Writes what the parser can't read as it is written into what it can, before anything is parsed.
    Text,
    /// Before the parse: whether one of the front's tree passes may have something to do in the text.
    Wants,
    /// In the parse: a hook of the fallback dialect (`dialect.rs`), which reads a form in a text GenericDialect refuses.
    Parse,
}

/// What a pass does: today's function of its module, unchanged.
#[derive(Clone, Copy)]
pub enum Run {
    Refuse(fn(&str) -> anyhow::Result<()>),
    Text(for<'a> fn(&'a str) -> anyhow::Result<Cow<'a, str>>),
    Wants(fn(&str) -> bool),
    Parse(Parse),
}

/// A hook of the fallback dialect: the token or keyword it claims (one hook a claim), the texts it reads (each one
/// GenericDialect refuses: a test holds it to that, so a sqlparser that starts reading one fails it, and the hook yields
/// or goes), and its parse.
#[derive(Clone, Copy, Debug)]
pub struct Parse {
    pub claims: &'static str,
    #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))] // (read by its test: `dialect::tests`)
    pub reads: &'static [&'static str],
    pub hook: Hook,
}

/// Where a hook reads, and its read: None leaves the parser where it was, for the dialect's own reading.
#[derive(Clone, Copy, Debug)]
pub enum Hook {
    /// At the start of an expression (sqlparser's `Dialect::parse_prefix`).
    Prefix(fn(&mut Parser) -> Option<Result<Expr, ParserError>>),
    /// At the start of a statement (sqlparser's `Dialect::parse_statement`), with the dialect, for a parse of its parts
    /// in which the other hooks read too.
    Statement(fn(&dyn Dialect, &mut Parser) -> Option<Result<Statement, ParserError>>),
    /// After an expression (sqlparser's `Dialect::get_next_precedence` and `parse_infix`): `next` says whether the tokens
    /// ahead are the hook's, and how tightly they bind, on sqlparser's scale (`Dialect::prec_value`: 1 takes the whole
    /// expression before them); `read` reads them, after that expression. `settle` then makes each statement the tree
    /// generic reads the form's stored text as, when the hook read part of it.
    Infix { next: fn(&Parser) -> Option<u8>, read: fn(&mut Parser, &Expr) -> Option<Result<Expr, ParserError>>, settle: fn(&mut Statement) },
}

/// A mark's piece that stands for a name: its parts quoted or not, with dots between them (`"s".t`), so that a mark can say
/// what comes after a table (`insert into <a name> as`).
pub const NAME: &str = "\0name";

/// A mark's piece that stands for one name or more, with commas between them.
pub const NAMES: &str = "\0names";

/// A pass: its name (`module.look`), its place (its run's phase, and its order in it: no two passes of a phase share
/// one), its trigger, and what it runs.
pub struct Pass {
    pub name: &'static str,
    pub order: u16,
    /// Lower-case words, each a trigger where it stands whole: no ASCII letter, digit or `_` just before or after it. One
    /// written `^from` triggers only where a query may begin: first in the text or after `;`, `(`, AS or FOR, with
    /// whitespace between (and anywhere in a text with a comment, which may stand between).
    pub words: Vec<&'static str>,
    /// Marks, each a trigger anywhere (case aside): pieces in a row, with any whitespace (or none) between two pieces,
    /// as `&[")", "."]` is `)` then `.` (`) .x`). One piece is a plain run: `&["::"]`. A piece after the first may be `NAME` or `NAMES`.
    pub marks: Vec<&'static [&'static str]>,
    /// Whether its look reads inside string literals. A pass that doesn't (false) has its words and marks matched in the
    /// text's shape, each literal's content taken out (`text::Shape`), and its `Wants` look reads the shape: a bulk
    /// INSERT's strings, most of its bytes, fire nothing and are read by nothing. True, the safe value, is matched in and
    /// reads the text itself: a pass is false only with its look audited for what it reads in a literal, and a test that
    /// a trigger only in a string fires nothing.
    pub literals: bool,
    pub run: Run,
}

impl Pass {
    pub fn phase(&self) -> Phase {
        match self.run {
            Run::Refuse(_) => Phase::Refuse,
            Run::Text(_) => Phase::Text,
            Run::Wants(_) => Phase::Wants,
            Run::Parse(_) => Phase::Parse,
        }
    }
}

/// The registry's passes section: every extension's passes, in their phases' order, and the one matcher over their triggers.
#[derive(Default)]
pub struct Passes {
    all: Vec<Pass>,
    matcher: Matcher,
}

impl crate::registry::Section for Passes {
    const NAME: &'static str = "passes";
}

impl Passes {
    /// Adds a pass. Two passes of one phase can't share an order, nor two passes a name: an extension's pass never lands
    /// in a place no one chose.
    pub fn add(&mut self, pass: Pass) {
        assert!(pass.words.iter().all(|w| !w.trim_start_matches('^').is_empty() && *w == w.to_ascii_lowercase()), "pass {}: a trigger word is lower-case", pass.name);
        assert!(pass.marks.iter().all(|m| !m.is_empty() && m.iter().all(|p| !p.is_empty())), "pass {}: a mark has pieces", pass.name);
        assert!(!pass.words.is_empty() || !pass.marks.is_empty(), "pass {}: it has a trigger", pass.name);
        assert!(self.all.iter().all(|p| p.name != pass.name), "two passes are named {}", pass.name);
        if let Some(other) = self.all.iter().find(|p| p.phase() == pass.phase() && p.order == pass.order) {
            panic!("passes {} and {} both take order {} of {:?}", other.name, pass.name, pass.order, pass.phase());
        }
        if let Run::Parse(h) = pass.run {
            if let Some(other) = self.all.iter().find(|p| matches!(p.run, Run::Parse(o) if o.claims.eq_ignore_ascii_case(h.claims))) {
                panic!("hooks {} and {} both claim {}", other.name, pass.name, h.claims);
            }
        }
        assert!(self.all.len() < 128, "at most 128 passes: `Fired` is a u128");
        self.all.push(pass);
        self.all.order_by_key(|p| (p.phase(), p.order));
    }

    /// Has a look (a `Wants` pass) this word alone as a mark (a language's table function, `languages.rs`)?
    pub fn marked(&self, word: &str) -> bool {
        self.all.iter().any(|p| matches!(p.run, Run::Wants(_)) && p.marks.iter().any(|m| *m == [word]))
    }

    /// What `sql` triggers, read without the table and with it: the same.
    #[cfg(any(test, feature = "testing"))]
    pub fn fired_both(&self, sql: &str) -> [Fired; 2] {
        let all = self.matcher.all.get_or_init(|| Automaton::new(&self.all, |_| true));
        [false, true].map(|table| Fired(all.fired_by(sql, table)))
    }

    /// The passes, in the order the front runs them.
    #[cfg(any(test, feature = "testing"))]
    pub fn all(&self) -> &[Pass] {
        &self.all
    }

    /// The passes whose trigger is in `sql`: one scan of it, or of the passes that read inside literals in it and of the
    /// rest in its shape (`text::shape`), when that isn't the text itself.
    pub fn fired(&self, sql: &str) -> Fired {
        self.fired_in(sql, &crate::text::shape(sql))
    }

    /// `fired`, with `sql`'s shape given.
    pub fn fired_in(&self, sql: &str, shape: &crate::text::Shape) -> Fired {
        let Matcher { all, full, shaped } = &self.matcher;
        match shape.is_itself() {
            true => Fired(all.get_or_init(|| Automaton::new(&self.all, |_| true)).fired(sql)),
            false => Fired(full.get_or_init(|| Automaton::new(&self.all, |p| p.literals)).fired(sql) | shaped.get_or_init(|| Automaton::new(&self.all, |p| !p.literals)).fired(shape.as_str())),
        }
    }

    /// Runs the `Refuse` passes on `sql`, each whose trigger fired; the passes it fired, for the phases after it on the same
    /// text (`text_from`).
    pub fn refuse(&self, sql: &str) -> anyhow::Result<Fired> {
        let fired = self.fired(sql);
        for (i, p) in self.all.iter().enumerate() {
            if let Run::Refuse(f) = p.run {
                match fired.has(i) {
                    true => f(sql)?,
                    false if checked() => anyhow::ensure!(f(sql).is_ok(), "{}", missed(p, sql)),
                    false => {}
                }
            }
        }
        Ok(fired)
    }

    /// Runs the `Text` passes on `sql` in order, each whose trigger fired in the text as the passes before it left it
    /// (scanned again after a pass rewrote it, so a trigger an earlier pass wrote in is seen).
    pub fn text<'a>(&self, sql: &'a str) -> anyhow::Result<Cow<'a, str>> {
        self.text_from(sql, None).map(|(out, _)| out)
    }

    /// `text`, from what `sql` fired already (`known`: `refuse`'s, when the text is the one it read), and the passes its
    /// answer fires, for `wants_from`: a text is scanned once for the three phases, not once a phase, unless a pass rewrote
    /// it (a bulk INSERT's text is long, and the scan reads all of it).
    pub fn text_from<'a>(&self, sql: &'a str, known: Option<Fired>) -> anyhow::Result<(Cow<'a, str>, Fired)> {
        let mut out = Cow::Borrowed(sql);
        let mut fired = known.unwrap_or_else(|| self.fired(sql));
        for (i, p) in self.all.iter().enumerate() {
            let Run::Text(f) = p.run else { continue };
            if !fired.has(i) {
                if checked() {
                    anyhow::ensure!(f(&out).is_ok_and(|t| t == out.as_ref()), "{}", missed(p, &out));
                }
                continue;
            }
            if let Cow::Owned(t) = f(&out)? {
                if t != out.as_ref() {
                    fired = self.fired(&t);
                    out = Cow::Owned(t);
                }
            }
        }
        Ok((out, fired))
    }

    /// What the `Wants` passes say of `sql`: each look asked once, only when its trigger fired, and only when the front
    /// needs it (`Wants`).
    pub fn wants<'s>(&'s self, sql: &'s str) -> Wants<'s> {
        self.wants_from(sql, self.fired(sql))
    }

    /// `wants`, with the passes `sql` fired already (`text_from`'s answer: the text it gave).
    pub fn wants_from<'s>(&'s self, sql: &'s str, fired: Fired) -> Wants<'s> {
        Wants { passes: self, sql, shape: crate::text::shape(sql), fired, asked: 0, said: 0 }
    }

    /// The `Wants` passes named, as bits by their place in the section (`Wants::any_of`); None when a name is no `Wants`
    /// pass's.
    pub fn wants_mask(&self, names: &[&str]) -> Option<u128> {
        names.iter().try_fold(0u128, |mask, name| {
            let i = self.all.iter().position(|p| p.name == *name && matches!(p.run, Run::Wants(_)))?;
            Some(mask | 1 << i)
        })
    }

    /// The fallback dialect's hooks, in their order.
    pub fn hooks(&self) -> impl Iterator<Item = (&'static str, Parse)> + '_ {
        self.all.iter().filter_map(|p| match p.run {
            Run::Parse(h) => Some((p.name, h)),
            _ => None,
        })
    }

    /// Each hook in `used` (the ones that read part of `sql`) had its trigger fired there: else the error that names it.
    pub fn hooks_fired(&self, sql: &str, used: &[&str]) -> anyhow::Result<()> {
        let fired = self.fired(sql);
        for (i, p) in self.all.iter().enumerate().filter(|(_, p)| used.contains(&p.name)) {
            anyhow::ensure!(fired.has(i), "{}", missed(p, sql));
        }
        Ok(())
    }
}

/// What the `Wants` passes say of one text (`Passes::wants`): first whether any has something to do (`any`), then, for a
/// tree pass, whether one of its looks has (`any_of`). Each look is asked once, and only when its trigger fired.
pub struct Wants<'s> {
    passes: &'s Passes,
    sql: &'s str,
    /// What a look that doesn't read inside literals reads (`Pass::literals`).
    shape: crate::text::Shape<'s>,
    fired: Fired,
    asked: u128,
    said: u128,
}

impl Wants<'_> {
    /// Whether the pass at `i` has something to do in the text: a `Wants` pass's look, or a hook's trigger in a text
    /// GenericDialect refuses (asked the first time only).
    fn says(&mut self, i: usize) -> anyhow::Result<bool> {
        let bit = 1u128 << i;
        if self.asked & bit == 0 {
            self.asked |= bit;
            let p = &self.passes.all[i];
            let read = if p.literals { self.sql } else { self.shape.as_str() };
            let yes = match (p.run, self.fired.has(i)) {
                (Run::Wants(f), true) => f(read),
                (Run::Wants(f), false) if checked() => {
                    anyhow::ensure!(!f(read), "{}", missed(p, read));
                    false
                }
                (Run::Parse(_), true) => crate::parsed::refuses(self.sql),
                _ => false,
            };
            if yes {
                self.said |= bit;
            }
        }
        Ok(self.said & bit != 0)
    }

    /// Whether any `Wants` pass has something to do in the text; or, when a hook's trigger fired, whether GenericDialect
    /// refuses it, so the front reads it with the fallback dialect. It stops at the first that has, unless checked.
    pub fn any(&mut self) -> anyhow::Result<bool> {
        let checked = checked();
        if !checked {
            // (unchecked, a pass whose trigger didn't fire has nothing to do (`says`): only the fired ones are asked, in order,
            // as the loop below asks them)
            let mut rest = self.fired.0;
            while rest != 0 {
                let i = rest.trailing_zeros() as usize;
                rest &= rest - 1;
                if matches!(self.passes.all[i].run, Run::Wants(_) | Run::Parse(_)) && self.says(i)? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let mut wanted = false;
        for i in 0..self.passes.all.len() {
            let ask = match self.passes.all[i].run {
                Run::Wants(_) => !wanted || checked, // (checked: every look, so one whose trigger missed is refused)
                Run::Parse(_) => !wanted,            // (a hook only when no look has: the text is parsed then anyway)
                _ => false,
            };
            if ask {
                wanted |= self.says(i)?;
            }
        }
        if !wanted && crate::parsed::refuses(self.sql) {
            self.passes.hooks_fired(self.sql, &crate::dialect::parse(self.sql).1)?; // (a hook that would read the text: its trigger fired)
        }
        Ok(wanted)
    }

    /// Whether one of the `Wants` passes in `mask` (`Passes::wants_mask`) has something to do in the text.
    pub fn any_of(&mut self, mask: u128) -> anyhow::Result<bool> {
        let mut rest = mask;
        while rest != 0 {
            if self.says(rest.trailing_zeros() as usize)? {
                return Ok(true);
            }
            rest &= rest - 1;
        }
        Ok(false)
    }
}

/// The section of this build's registry.
pub fn get() -> &'static Passes {
    crate::registry::get().section::<Passes>()
}

/// Whether a pass whose trigger didn't fire is run anyway, and its having something to do refused (`missed`):
/// `env::front_checked`.
pub fn checked() -> bool { crate::env::front_checked() }

fn missed(p: &Pass, sql: &str) -> String {
    format!("passes: {} had something to do in a text its trigger missed (its words and marks are short of its look): {sql}", p.name)
}

/// The passes a text triggered, by their place in the section.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fired(u128);

impl Fired {
    pub fn has(self, i: usize) -> bool {
        self.0 >> i & 1 == 1
    }
}

/// The passes' automatons: one over every pass's triggers, for a text that is its own shape, and, for one that isn't, one
/// over the triggers of the passes that read inside literals (matched in the text) and one over the rest's (in its shape).
/// Each is made by the first text that asks it.
#[derive(Default)]
struct Matcher {
    all: OnceLock<Automaton>,
    full: OnceLock<Automaton>,
    shaped: OnceLock<Automaton>,
}

/// One automaton over some passes' words and marks' first pieces (ASCII case aside), each pattern with the passes it
/// triggers.
struct Automaton {
    patterns: Vec<&'static str>,
    /// The patterns that are a word, by it, and the rest by the byte each begins with (in lower case): what a process of a few
    /// short statements is answered with (`pondra sql`), with nothing more to make.
    words: HashMap<&'static str, Vec<usize>>,
    marks: Vec<Vec<usize>>,
    /// A table over every state and byte, milliseconds to make: once `LEARNT` bytes were read, it is worth it.
    table: OnceLock<AhoCorasick>,
    read: AtomicUsize,
    /// For each pattern: whether it is a word (bounded) or a mark's first piece, the rest of the mark, and the passes.
    what: Vec<(Kind, &'static [&'static str], u128)>,
}

/// The bytes an automaton reads before its table is made.
const LEARNT: usize = 32 << 10;

/// Whether `c` is a word's (what is past ASCII is not).
fn in_word(c: u8) -> bool { c.is_ascii_alphanumeric() || c == b'_' }

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Word,
    /// A word that begins a query (`^from`).
    Start,
    Mark,
}

impl Automaton {
    fn new(all: &[Pass], these: impl Fn(&Pass) -> bool) -> Automaton {
        let mut patterns: Vec<&'static str> = vec![];
        let mut what: Vec<(Kind, &'static [&'static str], u128)> = vec![];
        let (mut words, mut marks) = (HashMap::<_, Vec<usize>>::new(), vec![vec![]; 256]);
        let mut add = |kind: Kind, first: &'static str, rest: &'static [&'static str], bit: u128| {
            let alike = match kind != Kind::Mark && first.bytes().all(in_word) {
                true => words.entry(first).or_default(),
                false => &mut marks[usize::from(first.as_bytes()[0].to_ascii_lowercase())],
            };
            match alike.iter().find(|&&k| patterns[k].eq_ignore_ascii_case(first) && what[k].0 == kind && what[k].1 == rest) {
                Some(&k) => what[k].2 |= bit,
                None => {
                    alike.push(patterns.len());
                    patterns.push(first);
                    what.push((kind, rest, bit));
                }
            }
        };
        for (i, p) in all.iter().enumerate().filter(|(_, p)| these(p)) {
            for w in &p.words {
                match w.strip_prefix('^') {
                    Some(w) => add(Kind::Start, w, &[], 1 << i),
                    None => add(Kind::Word, w, &[], 1 << i),
                }
            }
            for m in &p.marks {
                add(Kind::Mark, m[0], &m[1..], 1 << i);
            }
        }
        Automaton { patterns, words, marks, table: OnceLock::new(), read: AtomicUsize::new(0), what }
    }

    /// Every pattern in `sql`, whichever of them overlap: its number, and where it begins and ends. By the `table`, or without it.
    fn each(&self, sql: &str, table: bool, mut found: impl FnMut(usize, usize, usize)) {
        let b = sql.as_bytes();
        if table {
            // (a DFA: the triggers' words fire often in a long text's strings, and an overlapping scan of an NFA cost ~60 instructions a byte there)
            let made = || AhoCorasickBuilder::new().ascii_case_insensitive(true).match_kind(MatchKind::Standard).kind(Some(AhoCorasickKind::DFA)).build(&self.patterns);
            self.table.get_or_init(|| made().expect("the passes' triggers")).find_overlapping_iter(sql).for_each(|m| found(m.pattern().as_usize(), m.start(), m.end()));
            return;
        }
        for at in 0..b.len() {
            for &k in &self.marks[usize::from(b[at].to_ascii_lowercase())] {
                let end = at + self.patterns[k].len();
                if b.get(at..end).is_some_and(|here| here.eq_ignore_ascii_case(self.patterns[k].as_bytes())) {
                    found(k, at, end);
                }
            }
            if in_word(b[at]) && (at == 0 || !in_word(b[at - 1])) {
                let end = b[at..].iter().position(|c| !in_word(*c)).map_or(b.len(), |n| at + n);
                self.words.get(sql[at..end].to_ascii_lowercase().as_str()).into_iter().flatten().for_each(|&k| found(k, at, end));
            }
        }
    }

    fn fired(&self, sql: &str) -> u128 { self.fired_by(sql, self.table.get().is_some() || self.read.fetch_add(sql.len(), Ordering::Relaxed) + sql.len() >= LEARNT) }

    fn fired_by(&self, sql: &str, table: bool) -> u128 {
        if self.patterns.is_empty() {
            return 0;
        }
        // (a look's `(?i)` folds case as Unicode does, where `ſ` is an `s` and `K` (the Kelvin sign) a `k`: a text with
        // either fires every pass that has a trigger, so a trigger stays a superset of its look)
        if !sql.is_ascii() && sql.contains(['\u{17F}', '\u{212A}']) {
            return self.what.iter().fold(0, |all, (_, _, bits)| all | bits); // (the passes there are, and no more: `any` walks its bits)
        }
        let b = sql.as_bytes();
        let word = |i: usize| b.get(i).is_some_and(|c| in_word(*c));
        let commented = std::cell::OnceCell::new(); // (whether the text has a comment, read once: `begins`)
        let mut fired = 0u128;
        self.each(sql, table, |k, start, end| {
            let (kind, rest, bits) = self.what[k];
            if fired & bits == bits {
                return;
            }
            let whole = !(start > 0 && word(start - 1)) && !word(end);
            let hit = match kind {
                Kind::Word => whole,
                Kind::Start => whole && begins(sql, start, || *commented.get_or_init(|| sql.contains("--") || sql.contains("/*"))),
                Kind::Mark => follows(sql, end, rest),
            };
            if hit {
                fired |= bits;
            }
        });
        fired
    }
}

/// Whether a query may begin at `at` in `sql` (a `^word`'s trigger): first in the text, or after `;`, `(` or the word AS or
/// FOR (a cursor's query), with whitespace between; anywhere in a text with a comment (`--`, `/*`: `commented`, asked once a text), which may stand
/// between, so a trigger stays a superset of where its hook reads.
fn begins(sql: &str, at: usize, commented: impl Fn() -> bool) -> bool {
    let before = sql.get(..at).unwrap_or("").trim_end();
    let b = before.as_bytes();
    let after = |word: &[u8]| {
        let at = b.len().checked_sub(word.len());
        at.is_some_and(|at| b[at..].eq_ignore_ascii_case(word) && !(at > 0 && (b[at - 1].is_ascii_alphanumeric() || b[at - 1] == b'_')))
    };
    before.is_empty() || before.ends_with([';', '(']) || after(b"as") || after(b"for") || commented()
}

/// Whether `rest`'s pieces follow `at` in `sql`, in a row, with any whitespace or comment before each (case aside):
/// whitespace as the looks' `\s` reads it, U+00A0 too, so a trigger stays a superset of its look (11-08 audit L12); a
/// comment as a statement hook reads past it (`dialect::Rest`), so `VERSION AS /* … */ OF 3` fires `as of`.
fn follows(sql: &str, at: usize, rest: &[&str]) -> bool {
    let Some((piece, more)) = rest.split_first() else { return true };
    let tail = sql.get(at..).unwrap_or("");
    let at = at + tail.len() - tail.trim_start().len();
    let tail = &sql[at..];
    if let Some(line) = tail.strip_prefix("--") {
        return line.find('\n').is_some_and(|n| follows(sql, at + 3 + n, rest));
    }
    if tail.starts_with("/*") {
        return closed(tail).into_iter().flatten().any(|end| follows(sql, at + end, rest));
    }
    if *piece == NAME {
        return named(tail).is_some_and(|n| follows(sql, at + n, more));
    }
    if *piece == NAMES {
        let mut at = at;
        while let Some(n) = named(&sql[at..]) {
            at += n;
            if follows(sql, at, more) {
                return true;
            }
            at = solid(sql, at);
            if !sql[at..].starts_with(',') {
                return false;
            }
            at = solid(sql, at + 1);
        }
        return false;
    }
    sql.get(at..at + piece.len()).is_some_and(|s| s.eq_ignore_ascii_case(piece)) && follows(sql, at + piece.len(), more)
}

/// Where the text goes on from `at`, past whitespace and comments (read flat).
fn solid(sql: &str, mut at: usize) -> usize {
    loop {
        at = sql.len() - sql[at..].trim_start().len();
        let tail = &sql[at..];
        let past = match tail.get(..2) {
            Some("--") => tail.find('\n'),
            Some("/*") => tail.find("*/").map(|e| e + 2),
            _ => return at,
        };
        at = past.map_or(sql.len(), |n| at + n);
    }
}

/// Where the name at the start of `s` ends (`NAME`): its last part, a quoted one read to its own quote, a doubled one inside it.
fn named(s: &str) -> Option<usize> {
    let mut at = 0;
    loop {
        let part = &s[at..];
        let end = match part.chars().next()? {
            q @ ('"' | '`') => {
                let mut end = 1;
                loop {
                    end += part[end..].find(q)? + 1;
                    if !part[end..].starts_with(q) {
                        break end;
                    }
                    end += 1;
                }
            }
            _ => part.find(|c: char| !c.is_alphanumeric() && !"_$#@".contains(c)).unwrap_or(part.len()),
        };
        if end == 0 {
            return None;
        }
        match part[end..].trim_start().strip_prefix('.') {
            Some(more) => at = s.len() - more.trim_start().len(),
            None => return Some(at + end),
        }
    }
}

/// Where a `/* … */` comment at the start of `c` ends, read flat (its first `*/`) and nested (Postgres's): a dialect
/// reads it one way or the other.
fn closed(c: &str) -> [Option<usize>; 2] {
    let flat = c[2..].find("*/").map(|e| e + 4);
    let (b, mut depth, mut i) = (c.as_bytes(), 0, 0);
    while i + 1 < b.len() {
        match &b[i..i + 2] {
            b"/*" => (depth, i) = (depth + 1, i + 2),
            b"*/" if depth == 1 => return [flat, Some(i + 2)],
            b"*/" => (depth, i) = (depth - 1, i + 2),
            _ => i += 1,
        }
    }
    [flat, None]
}

#[cfg(any(test, feature = "testing"))]
pub mod tests {
    use super::*;

    #[cfg_attr(not(test), allow(dead_code))] // (base's own tests read these; the root crate's read `texts`)
    fn refuse_none(_: &str) -> anyhow::Result<()> { Ok(()) }
    #[cfg_attr(not(test), allow(dead_code))]
    fn text_none(s: &str) -> anyhow::Result<Cow<'_, str>> { Ok(Cow::Borrowed(s)) }
    fn wants_none(_: &str) -> bool { false }

    #[cfg_attr(not(test), allow(dead_code))]
    fn pass(name: &'static str, phase: Phase, order: u16, words: &[&'static str], marks: &[&'static [&'static str]]) -> Pass {
        let run = match phase {
            Phase::Refuse => Run::Refuse(refuse_none),
            Phase::Text => Run::Text(text_none),
            Phase::Wants => Run::Wants(wants_none),
            Phase::Parse => Run::Parse(Parse { claims: name, reads: &[], hook: Hook::Prefix(|_| None) }),
        };
        Pass { name, order, words: words.to_vec(), marks: marks.to_vec(), literals: true, run }
    }

    /// A word triggers where it stands whole, ASCII case aside, and `_` and digits are a word's: `my_pivot` and `pivot2`
    /// aren't `pivot`; anything not ASCII stands between words, so the trigger stays a superset of a look's `\b`. A mark
    /// triggers anywhere, its pieces with any whitespace or comment between them, Unicode's too.
    #[test]
    fn a_trigger_is_a_whole_word_or_a_mark() {
        let mut s = Passes::default();
        s.add(pass("a.pivot", Phase::Wants, 1, &["pivot"], &[]));
        s.add(pass("a.dot", Phase::Wants, 2, &[], &[&[")", "."], &["::"]]));
        s.add(pass("a.both", Phase::Wants, 3, &["pivot", "top"], &[]));
        let fired = |sql: &str| (0..3).filter(|&i| s.fired(sql).has(i)).collect::<Vec<_>>();
        assert_eq!(fired("PIVOT t ON g"), [0, 2]);
        assert_eq!(fired("SELECT my_pivot, pivot2, pivots FROM t"), Vec::<usize>::new());
        assert_eq!(fired("SELECT 'a pivot' -- top\n"), [0, 2], "in a string or a comment too");
        assert_eq!(fired("SELECT épivot"), [0, 2], "not ASCII: a boundary");
        assert_eq!(fired("SELECT (x) .a, (y).b"), [1]);
        assert_eq!(fired("SELECT (x)\n\t. a"), [1]);
        assert_eq!(fired("SELECT (x)\u{A0}.a, (y)\u{2003}. b"), [1], "whitespace as `\\s` reads it: U+00A0 too (11-08 audit L12)");
        assert_eq!(fired("SELECT (x) , .5"), Vec::<usize>::new());
        assert_eq!(fired("SELECT (x) /* a */ -- b\n .a"), [1], "a comment between a mark's pieces, as a hook reads past it");
        assert_eq!(fired("SELECT (y)/* /* c */ */.b"), [1], "a nested one, read nested");
        assert_eq!(fired("SELECT (y)/* /* c */.b"), [1], "or flat");
        assert_eq!(fired("SELECT (x) /* a .b"), Vec::<usize>::new(), "an open comment");
        assert_eq!(fired("SELECT (x) -- .a"), Vec::<usize>::new(), "a line comment to the end");
        assert_eq!(fired("SELECT x::INT"), [1]);
        assert_eq!(fired("SELECT \u{17F}ample"), [0, 1, 2], "Unicode's case folding: every pass");
        assert_eq!(s.fired("SELECT \u{17F}ample"), Fired(0b111), "and no other: `any` asks each that fired");
        assert_eq!(fired("SELECT TOP 1 x"), [2]);
        assert_eq!(s.fired("SELECT 1"), Fired(0));
    }

    /// An automaton reads its first `LEARNT` bytes without its table and the rest with it, and answers the same.
    #[test]
    fn a_text_fires_the_same_with_and_without_the_table() {
        let mut s = Passes::default();
        s.add(pass("a.pivot", Phase::Wants, 1, &["pivot", "^from"], &[]));
        s.add(pass("a.dot", Phase::Wants, 2, &["top"], &[&[")", "."], &["::"]]));
        let texts = ["FROM t", "SELECT (x) /* a */ .b, 'pivot'", "SELECT x::INT", "SELECT my_pivot FROM t", "SELECT \u{17F}ample", "SELECT TOP 1 x", "SELECT 1"];
        let read = |sql: &str| s.fired_in(sql, &crate::text::shape_always(sql)); // (a node shapes a long text in a statement alone)
        let fired = || texts.map(read);
        let tables = || [&s.matcher.all, &s.matcher.full].map(|a| a.get().is_some_and(|a| a.table.get().is_some()));
        let short = fired();
        assert_eq!(tables(), [false, false]);
        read(&"SELECT 1, ".repeat(LEARNT / 10 + 1));
        read(&"SELECT 'a', ".repeat(LEARNT / 12 + 1));
        assert_eq!(tables(), [true, true]);
        assert_eq!(fired(), short);
    }

    /// A word written `^from` triggers only where a query may begin: first, or after `;`, `(`, AS or FOR; anywhere once the
    /// text has a comment, which may stand between.
    #[test]
    fn a_start_word_triggers_where_a_query_begins() {
        let mut s = Passes::default();
        s.add(pass("a.first", Phase::Wants, 1, &["^from"], &[]));
        let fired = |sql: &str| s.fired(sql).has(0);
        for sql in ["FROM t WHERE x > 1", "  from t", "SELECT 1; FROM t", "SELECT * FROM (FROM t GROUP BY g) s", "CREATE VIEW v AS\n FROM t", "WITH c AS (FROM t) FROM c", "DECLARE c CURSOR FOR FROM t", "SELECT 1 -- x\nFROM t"] {
            assert!(fired(sql), "{sql}");
        }
        for sql in ["SELECT * FROM t", "SELECT trim(both FROM x)", "SELECT x alias FROM t", "SELECT 1 AS has_from FROM t", "SELECT a fromage", "SELECT x AS a_for FROM t"] {
            assert!(!fired(sql), "{sql}");
        }
    }

    /// A mark's `NAME` is a table's name however it is written, so `insert into <a name> as` triggers on an alias and on no
    /// other INSERT, however long (each fired one over 64 KB is parsed once more).
    #[test]
    fn a_marks_name_is_one_however_it_is_written() {
        let mut s = Passes::default();
        s.add(pass("a.alias", Phase::Wants, 1, &[], &[&["insert", "into", NAME, "as"]]));
        let fired = |sql: &str| s.fired(sql).has(0);
        for sql in ["INSERT INTO t AS x VALUES (1)", "insert into s.t\n as x", "INSERT INTO \"s\" . \"a \"\" b.c\"AS x", "INSERT INTO `t` AS x", "INSERT INTO /* a */ été -- b\n AS x", "EXPLAIN INSERT INTO t1 AS x", "SELECT 1; INSERT INTO t AS x"] {
            assert!(fired(sql), "{sql}");
        }
        for sql in ["INSERT INTO t VALUES (1)", "INSERT INTO t (a, as_b) VALUES ('t as x')", "INSERT INTO t SELECT a AS b FROM u", "INSERT INTO", "INSERT INTO \"t AS x", "INSERT INTO t.", "INSERT INTO (SELECT 1) AS x", "UPDATE t AS x SET a = 1"] {
            assert!(!fired(sql), "{sql}");
        }
        assert!(!fired(&format!("INSERT INTO {} VALUES (1)", "a.".repeat(100_000))), "a long name is read in a loop");
    }

    /// A mark's `NAMES` is each name of a list up to where the next piece stands.
    #[test]
    fn a_marks_names_are_a_list() {
        let mut s = Passes::default();
        s.add(pass("a.call", Phase::Wants, 1, &[], &[&["conflict", "(", NAMES, "("], &["conflict", "(", NAMES, ",", "("]]));
        let fired = |sql: &str| s.fired(sql).has(0);
        for sql in ["ON CONFLICT (lower(a))", "ON CONFLICT ( a, \"b \"\" c\" , lower (d))", "ON CONFLICT(a -- one\n , /* two, */ b, (c + 1))"] {
            assert!(fired(sql), "{sql}");
        }
        for sql in ["ON CONFLICT (a) DO UPDATE SET b = lower(c)", "ON CONFLICT (a, b) DO NOTHING", "ON CONFLICT DO UPDATE SET (a) = (1)", "ON CONFLICT (a,", "ON CONFLICT (a, 'b')", "ON CONFLICT (a /* b", "ON CONFLICT (a, -- b"] {
            assert!(!fired(sql), "{sql}");
        }
        assert!(!fired(&format!("ON CONFLICT ({}a) DO NOTHING", "a, ".repeat(100_000))), "a long list is read in a loop");
    }

    /// Two passes of one phase can't share an order, so no extension's pass lands where no one put it.
    #[test]
    #[should_panic(expected = "both take order 5 of Text")]
    fn two_passes_of_a_phase_in_one_place_are_refused() {
        let mut s = Passes::default();
        s.add(pass("a.one", Phase::Text, 5, &["x"], &[]));
        s.add(pass("b.two", Phase::Wants, 5, &["x"], &[]));
        s.add(pass("c.three", Phase::Text, 5, &["y"], &[]));
    }

    /// Two hooks can't claim one token or keyword: the fallback dialect would ask only the first.
    #[test]
    #[should_panic(expected = "hooks a.one and b.two both claim [")]
    fn two_hooks_claiming_one_token_are_refused() {
        let hook = |claims| Run::Parse(Parse { claims, reads: &[], hook: Hook::Prefix(|_| None) });
        let mut s = Passes::default();
        s.add(Pass { name: "a.one", order: 1, words: vec!["x"], marks: vec![], literals: true, run: hook("[") });
        s.add(Pass { name: "c.three", order: 3, words: vec!["x"], marks: vec![], literals: true, run: hook("lambda") });
        s.add(Pass { name: "b.two", order: 2, words: vec!["x"], marks: vec![], literals: true, run: hook("[") });
    }

    /// The repository's SQL: string literals that start as a statement does in src/ and tools/harness.py, the records of
    /// tests/forms/*.slt, the docs' sql blocks, TPC-H's queries and the texts recorded from Postgres (tools/pg16).
    pub fn corpus() -> Vec<String> { texts("") }

    /// The corpus, with the texts that start with these words too (`|backup|restore`).
    pub fn texts(more: &str) -> Vec<String> {
        use std::collections::BTreeSet;
        // (the checkout: base is one crate of the workspace, its manifest dir is `base/`)
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("the checkout");
        let read = |p: &std::path::Path| std::fs::read_to_string(p).unwrap_or_default();
        let files = |dir: &str, ext: &str| -> Vec<std::path::PathBuf> {
            let mut out = vec![];
            let mut todo = vec![root.join(dir)];
            while let Some(d) = todo.pop() {
                for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        todo.push(p);
                    } else if p.extension().is_some_and(|x| x == ext) {
                        out.push(p);
                    }
                }
            }
            out
        };
        let starts = regex::Regex::new(&format!(r"(?is)^\s*(?:--[^\n]*\n\s*)*(?:select|with|from|create|insert|update|delete|alter|drop|show|explain|pivot|unpivot|set|describe|desc|call|copy|summarize|values|table|merge|grant|revoke|pragma|upsert|replace|declare|prepare|execute|begin|comment|listen|notify|step|wait|parallel|use|attach|refresh|install|load{more})\b")).unwrap();
        let strings = regex::Regex::new(r#"(?s)r#"(.*?)"[#]|"""(.*?)"""|"((?:[^"\\\n]|\\.)*)""#).unwrap();
        let unescape = |s: &str| s.replace("\\n", "\n").replace("\\t", "\t").replace("\\\"", "\"").replace("\\'", "'").replace("\\\\", "\\");
        let mut out = BTreeSet::new();
        // (`INTERVAL (3) DAY`, which the front writes with no brackets before any parse, `friendly::units`: GenericDialect reads the type
        // INTERVAL(3) and a value DAY, and prints it without the 3)
        let counted = regex::Regex::new(r"(?i)\binterval\s*\(\s*\d+\s*\)\s*['a-z]").unwrap();
        let mut take = |t: String| {
            if starts.is_match(&t) && t.len() < crate::parsed::LONGEST && !counted.is_match(&t) {
                out.insert(t);
            }
        };
        // (the root crate's sources and base's: the same corpus as before the cut)
        for p in files("src", "rs").into_iter().chain(files("base/src", "rs")).chain([root.join("tools/harness.py")]) {
            for c in strings.captures_iter(&read(&p)) {
                match (c.get(1).or(c.get(2)), c.get(3)) {
                    (Some(raw), _) => take(raw.as_str().to_string()),
                    (None, Some(q)) => take(unescape(q.as_str())),
                    _ => {}
                }
            }
        }
        for p in files("tests/forms", "slt") {
            let text = read(&p);
            let mut record: Option<String> = None;
            for line in text.lines().chain([""]) {
                match &mut record {
                    Some(r) if line.trim().is_empty() || line.starts_with("----") => take(std::mem::take(r)),
                    Some(r) => {
                        r.push_str(line);
                        r.push('\n');
                    }
                    None => {}
                }
                if line.trim().is_empty() || line.starts_with("----") {
                    record = None;
                }
                if line.starts_with("statement ") || line.starts_with("query ") {
                    record = Some(String::new());
                }
            }
        }
        let sql_block = regex::Regex::new(r"(?s)```sql\n(.*?)```").unwrap();
        for p in files("docs", "mdx").into_iter().chain(files("docs", "md")).chain(files("site/src/content/docs", "mdx")) {
            for c in sql_block.captures_iter(&read(&p)) {
                take(c[1].to_string());
            }
        }
        for p in files("tools/bench/tpch-queries", "sql") {
            take(read(&p));
        }
        for p in files("tools/pg16", "json") {
            if let Ok(serde_json::Value::Object(m)) = serde_json::from_str::<serde_json::Value>(&read(&p)) {
                m.keys().for_each(|k| take(k.clone()));
            }
        }
        out.into_iter().collect()
    }

    /// The section's passes run in their phases' order, and a text pass sees the text the passes before it left: a
    /// trigger an earlier pass wrote in fires the later one.
    #[test]
    fn a_text_pass_sees_what_the_one_before_it_wrote() {
        fn one(s: &str) -> anyhow::Result<Cow<'_, str>> { Ok(match s.contains("one") { true => Cow::Owned(s.replace("one", "two")), false => Cow::Borrowed(s) }) }
        fn two(s: &str) -> anyhow::Result<Cow<'_, str>> { Ok(match s.contains("two") { true => Cow::Owned(s.replace("two", "three")), false => Cow::Borrowed(s) }) }
        let mut s = Passes::default();
        s.add(Pass { name: "b.two", order: 20, words: vec!["two"], marks: vec![], literals: true, run: Run::Text(two) });
        s.add(Pass { name: "a.one", order: 10, words: vec!["one"], marks: vec![], literals: true, run: Run::Text(one) });
        assert_eq!(s.all().iter().map(|p| p.name).collect::<Vec<_>>(), ["a.one", "b.two"]);
        assert_eq!(s.text("SELECT one").unwrap(), "SELECT three");
        assert!(matches!(s.text("SELECT 1").unwrap(), Cow::Borrowed(_)));
    }

    /// A pass that reads no literal (`Pass::literals` false) is triggered in a long text's shape, its strings' contents taken
    /// out, and its look reads the shape; one that does is triggered in the text and reads it. A short text, its own shape,
    /// triggers both as written.
    #[test]
    fn a_pass_that_reads_no_literal_is_triggered_in_the_shape() {
        fn says_update(s: &str) -> bool { s.contains("update") }
        let mut s = Passes::default();
        s.add(Pass { name: "a.code", order: 1, words: vec!["update"], marks: vec![], literals: false, run: Run::Wants(says_update) });
        s.add(Pass { name: "b.strings", order: 2, words: vec!["update"], marks: vec![], literals: true, run: Run::Wants(says_update) });
        let long = |code: &str| format!("INSERT INTO t VALUES ('{} please update', 1){code}", "word ".repeat(crate::text::SHAPED));
        let checked = checked();
        crate::context::sync_scope(|| {
            let inside = long("");
            let fired = s.fired(&inside);
            assert!(!fired.has(0) && fired.has(1), "inside a string: only the pass that reads literals");
            let mut wants = s.wants_from(&inside, Fired(0b11));
            assert!(!wants.any_of(0b01).unwrap() && wants.any_of(0b10).unwrap(), "each look reads what it is triggered in");
            let fired = s.fired(&long(" ON CONFLICT (id) DO UPDATE SET v = 2"));
            assert!(fired.has(0) && fired.has(1), "a word of the statement's own fires both");
            let fired = s.fired("SELECT 'update'");
            assert_eq!((fired.has(0), fired.has(1)), (!checked, true), "a short text is its own shape, unless checked");
        });
    }

    /// `text_from`, given what `refuse` fired on the same text, answers as `text` does, with the passes its answer fires:
    /// the ones a rewrite wrote in, for `wants_from`. A text is scanned again only after a pass rewrote it.
    #[test]
    fn one_scan_serves_the_phases_until_a_pass_rewrites() {
        fn one(s: &str) -> anyhow::Result<Cow<'_, str>> { Ok(match s.contains("one") { true => Cow::Owned(s.replace("one", "two")), false => Cow::Borrowed(s) }) }
        let mut s = Passes::default();
        s.add(Pass { name: "a.one", order: 10, words: vec!["one"], marks: vec![], literals: true, run: Run::Text(one) });
        s.add(Pass { name: "b.two", order: 20, words: vec!["two"], marks: vec![], literals: true, run: Run::Wants(wants_none) });
        for sql in ["SELECT one", "SELECT two", "SELECT 1"] {
            let (text, fired) = s.text_from(sql, Some(s.refuse(sql).unwrap())).unwrap();
            assert_eq!(text, s.text(sql).unwrap(), "{sql}");
            assert_eq!(fired, s.fired(&text), "{sql}: the answer's passes");
        }
        assert_ne!(s.fired("SELECT one"), s.fired("SELECT two"));
    }
}
