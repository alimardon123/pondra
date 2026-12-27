//! A statement's words, as a statement's reader takes them one at a time: the tokens `text::tokens` makes (one
//! tokenization per statement), without spaces and comments, so quoting is SQL's and never a pattern's. The readers of
//! Pondra's own statements (users, shares, identity providers) read with these, and step 8's PR 8 moves every reader
//! of a statement family onto them (l6/step8-pr8-plan.md).
use anyhow::{bail, Result};

/// A statement's tokens, last first (`next` takes the one after those taken), and the text they are of.
#[derive(Clone, Default)]
pub struct Words(pub Vec<W>, Text);

/// The text a statement's words are of, and where each starts and ends in it, in order: for a reader that hands what
/// follows some words to a parser of its own (`rest`), as COMMENT ON's name and text and CREATE OR ALTER's statement
/// are, and for one that reads words written together as one (`joined`).
#[derive(Clone, Default)]
pub(crate) struct Text {
    sql: std::sync::Arc<str>,
    starts: Vec<usize>,
    ends: Vec<usize>,
}

#[derive(Clone, Debug)]
pub enum W {
    Word(String, bool), // (its text as SQL resolves it, and whether it was quoted)
    Str(String),
    Num(String),
    Sym(char),
}

impl W {
    pub fn word(&self) -> String {
        match self {
            W::Word(w, false) => w.clone(),
            _ => String::new(),
        }
    }
}

impl Words {
    pub fn of(sql: &str) -> Option<Words> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let tokens = crate::text::tokens(sql)?;
        let (mut out, mut starts, mut ends) = (vec![], vec![], vec![]);
        for crate::text::Solid { token: t, start, end } in tokens.solid() {
            out.push(match t {
                Token::Word(w) if w.quote_style.is_some() => W::Word(w.value.clone(), true),
                Token::Word(w) => W::Word(w.value.to_ascii_lowercase(), false),
                Token::SingleQuotedString(s) => W::Str(s.clone()),
                Token::Number(n, _) => W::Num(n.clone()),
                // (`0x2` of a name such as `pondra-0x2g815l`, which the tokenizer reads as X'2'; a number in hexadecimal is decimal by now)
                Token::HexStringLiteral(n) if sql[start..].starts_with("0x") => W::Num(format!("0x{n}")),
                Token::Comma => W::Sym(','),
                Token::LParen => W::Sym('('),
                Token::RParen => W::Sym(')'),
                Token::Period => W::Sym('.'),
                Token::Eq => W::Sym('='),
                Token::RArrow => W::Sym('⇒'), // (`=>`)
                Token::Minus => W::Sym('-'),
                Token::Plus => W::Sym('+'),
                Token::SemiColon => continue,
                _ => W::Sym('?'),
            });
            starts.push(start);
            ends.push(end);
        }
        out.reverse(); // (taken from the end: the next is the last)
        Some(Words(out, Text { sql: sql.into(), starts, ends }))
    }
    /// Whether the word `k` after the next is written right after the one before it, with no space or comment between.
    fn tight(&self, k: usize) -> bool {
        let Text { starts, ends, .. } = &self.1;
        let i = starts.len() - self.0.len() + k; // (its place among all the statement's words)
        i > 0 && i < starts.len() && starts[i] == ends[i - 1]
    }
    /// The word `k` after the next (0: the next).
    fn ahead(&self, k: usize) -> Option<&W> { self.0.len().checked_sub(k + 1).map(|i| &self.0[i]) }
    /// A name that may be written as one word with `-` in it, as a lake's name is its folder's (`pondra-ab12`), beginning
    /// at the word `k` after the next: its first part (`part`), and the words, numbers and `-` written right after it with
    /// no space or comment between; its text, and how many words it is. A quoted part is the whole name, and a `-` ends none.
    fn joined_at(&self, k: usize) -> Option<(String, usize)> {
        let (mut name, quoted) = match self.ahead(k)? {
            W::Word(w, quoted) => (w.clone(), *quoted),
            _ => return None,
        };
        let piece = |w: Option<&W>| match w {
            Some(W::Word(w, false)) => Some(w.clone()),
            Some(W::Num(n)) if n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => Some(n.clone()),
            _ => None,
        };
        let mut n = 1;
        while !quoted && self.tight(k + n) {
            if let Some(p) = piece(self.ahead(k + n)) {
                name.push_str(&p); // (a word after a number, as the tokenizer splits `1a2b`)
                n += 1;
            } else if let (Some(W::Sym('-')), true, Some(p)) = (self.ahead(k + n), self.tight(k + n + 1), piece(self.ahead(k + n + 1))) {
                name.push('-');
                name.push_str(&p);
                n += 2;
            } else {
                break;
            }
        }
        Some((name, n))
    }
    /// The next name, as `joined_at` reads one (taken).
    pub fn joined(&mut self) -> Result<String> {
        let Some((name, n)) = self.joined_at(0) else { bail!("expected a name {}", self.near()) };
        self.0.truncate(self.0.len() - n);
        Ok(name)
    }
    /// Where the next word starts in the statement's text (its length, when every word is taken).
    pub fn at(&self) -> usize {
        let Text { sql, starts, .. } = &self.1;
        starts.len().checked_sub(self.0.len()).and_then(|i| starts.get(i)).copied().unwrap_or(sql.len())
    }
    /// The statement's text.
    pub fn sql(&self) -> &str { &self.1.sql }
    /// The text from the next word on, as it is written.
    pub fn rest(&self) -> &str { &self.sql()[self.at()..] }
    pub fn peek_word(&self) -> Option<String> { self.0.last().map(|w| w.word()) }
    pub fn next(&mut self) -> Option<W> { self.0.pop() }
    /// The next word, if it is `w` (taken).
    pub fn is(&mut self, w: &str) -> bool {
        let yes = self.peek_word().as_deref() == Some(w);
        if yes {
            self.0.pop();
        }
        yes
    }
    pub fn expect(&mut self, w: &str) -> Result<()> { if self.is(w) { Ok(()) } else { bail!("expected {} {}", w.to_uppercase(), self.near()) } }
    /// These words, in order (`["not", "exists"]`).
    pub fn expect_all(&mut self, words: &[&str]) -> Result<()> { words.iter().try_for_each(|w| self.expect(w)) }
    pub fn expect_sym(&mut self, c: char) -> Result<()> { if self.sym(c) { Ok(()) } else { bail!("expected {c} {}", self.near()) } }
    pub fn sym(&mut self, c: char) -> bool {
        let yes = matches!(self.0.last(), Some(W::Sym(s)) if *s == c);
        if yes {
            self.0.pop();
        }
        yes
    }
    pub fn near(&self) -> String {
        match self.0.last() {
            None => "at the end".into(),
            Some(W::Str(_)) => "near a text in quotes".into(), // (never which: it may be a password, and an error is logged)
            Some(W::Word(w, _)) | Some(W::Num(w)) => format!("near {w}"),
            Some(W::Sym(c)) => format!("near {c}"),
        }
    }
    /// One part of a name: `a`, `"A"`.
    pub fn part(&mut self) -> Result<String> {
        if let Some(W::Word(..)) = self.0.last() {
            if let Some(W::Word(w, _)) = self.0.pop() {
                return Ok(w);
            }
        }
        bail!("expected a name {}", self.near())
    }
    /// A name: `a`, `"A"`, or dotted (`s.t`, `lake.s.t`).
    pub fn name(&mut self) -> Result<String> {
        let mut parts = vec![];
        loop {
            match self.next() {
                Some(W::Word(w, _)) => parts.push(w),
                _ => bail!("expected a name {}", self.near()),
            }
            if !self.sym('.') {
                return Ok(parts.join("."));
            }
        }
    }
    pub fn names(&mut self) -> Result<Vec<String>> {
        let mut all = vec![self.name()?];
        while self.sym(',') {
            all.push(self.name()?);
        }
        Ok(all)
    }
    pub fn string(&mut self) -> Result<String> {
        match self.next() {
            Some(W::Str(s)) => Ok(s),
            _ => bail!("expected a quoted string {}", self.near()),
        }
    }
    /// Whether the words still to take begin with `pattern`'s, a statement entry's upper-cased words (`statements`):
    /// each is an unquoted word, in any case, `(` the parenthesis, and `*` a name (`a`, `"A"`, `s.t`, or written with `-` as a lake's folder
    /// names it, `pondra-ab12`: `joined`). Takes none.
    pub fn begins(&self, pattern: &[&str]) -> bool {
        let mut k = 0;
        for p in pattern {
            if *p == "*" {
                loop {
                    let Some((_, n)) = self.joined_at(k) else { return false };
                    k += n;
                    if !matches!(self.ahead(k), Some(W::Sym('.'))) {
                        break;
                    }
                    k += 1;
                }
            } else if matches!(self.ahead(k), Some(W::Word(w, false)) if w.eq_ignore_ascii_case(p)) {
                k += 1;
            } else if *p == "(" && matches!(self.ahead(k), Some(W::Sym('('))) {
                k += 1; // (`SET (` apart from `SET DEFAULT`: an option list's parenthesis)
            } else {
                return false;
            }
        }
        true
    }
    /// The words still to take as they are written, upper-cased, one a word: a number's sign joined to it (`-5`, `+5`), a
    /// quoted name and a string in their quotes. For a reader of a list of options word by word (`seq::read`).
    pub fn rest_upper(&mut self) -> Vec<String> {
        let mut out: Vec<String> = vec![];
        let mut signed = false;
        while let Some(t) = self.next() {
            let word = match t {
                W::Word(w, false) => w.to_uppercase(),
                W::Word(w, true) => format!("\"{}\"", w.replace('"', "\"\"")).to_uppercase(),
                W::Str(s) => format!("'{}'", s.replace('\'', "''")).to_uppercase(),
                W::Num(n) if signed => {
                    signed = false;
                    if let Some(last) = out.last_mut() {
                        last.push_str(&n);
                    }
                    continue;
                }
                W::Num(n) => n,
                W::Sym(c) => c.to_string(),
            };
            signed = word == "-" || word == "+";
            out.push(word);
        }
        out
    }
    pub fn done(&self) -> Result<()> { if self.0.is_empty() { Ok(()) } else { bail!("unexpected words {}", self.near()) } }
}
