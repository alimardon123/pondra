//! COPY's rows as Postgres reads and writes them: a COPY's options, in either spelling (`options`), the lines, fields,
//! escapes and quotes of its text and CSV formats (`Chunk`, `Lines::write`), where its whole rows and its data end
//! (`RowEnds`, `data_end`), its binary format's header and rows (`header`, `tuples_end`, `tuples`), and each field's text as
//! its column's type (`typed`), a bytea's as Postgres reads one.

use crate::codes::coded;
use crate::pg_bytea;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{Field, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::Ident;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{IsOptional, Parser};
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::BTreeMap;
use std::sync::Arc;

/// How a COPY's lines are written: its options, each as Postgres has it where the COPY doesn't say.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Lines {
    csv: bool,
    pub(crate) header: Header,
    delimiter: u8,
    null: String,
    /// CSV's alone, as the rest: the byte around a field, and the one before a quote (or itself) within quotes.
    quote: u8,
    escape: u8,
    force_quote_all: bool, // (FORCE_QUOTE *)
    force_quote: Vec<String>,
    force_not_null: Vec<String>,
    force_null: Vec<String>,
}

/// A COPY's HEADER: none, a line of the columns' names, or one that must name the COPY's columns in order (HEADER MATCH).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Header {
    No,
    Yes,
    Match,
}

/// What a COPY gives an option: nothing (`HEADER`), a word, a string or a number, `*`, or a list of columns.
#[derive(Debug, PartialEq)]
enum Given {
    Alone,
    Text(String),
    All,
    Columns(Vec<String>),
}

impl Given {
    /// The boolean Postgres reads it as, if it is one: alone is true.
    fn yes(&self) -> Option<bool> {
        match self {
            Given::Alone => Some(true),
            Given::Text(t) if ["true", "on", "1"].iter().any(|y| t.eq_ignore_ascii_case(y)) => Some(true),
            Given::Text(t) if ["false", "off", "0"].iter().any(|n| t.eq_ignore_ascii_case(n)) => Some(false),
            _ => None,
        }
    }
}

/// A COPY's options, from `p` to the statement's end: its format, and how its lines are written. Every option of Postgres
/// 16's is done, or refused by name; what Postgres refuses is refused in its words and with its SQLSTATE.
pub(crate) fn options(p: &mut Parser, to: bool) -> anyhow::Result<(String, Lines)> {
    let mut given = given(p)?;
    let mut text = |name: &str| match given.remove(name) {
        None => Ok(None),
        Some(Given::Text(t)) => Ok(Some(t)),
        Some(_) => Err(coded("42601", format!("{name} requires a parameter"))),
    };
    let format = text("format")?.unwrap_or_else(|| "text".into());
    let (delimiter, null, quote, escape, default, encoding) = (text("delimiter")?, text("null")?, text("quote")?, text("escape")?, text("default")?, text("encoding")?);
    let force_quote_all = given.get("force_quote") == Some(&Given::All) && given.remove("force_quote").is_some();
    let mut columns = |name: &str| match given.remove(name) {
        None => Ok(vec![]),
        Some(Given::Columns(c)) => Ok(c),
        Some(_) => Err(coded("22023", format!("argument to option \"{name}\" must be a list of column names"))),
    };
    let (force_quote, force_not_null, force_null) = (columns("force_quote")?, columns("force_not_null")?, columns("force_null")?);
    let header = match given.remove("header") {
        None => Header::No,
        Some(Given::Text(t)) if t.eq_ignore_ascii_case("match") => Header::Match,
        Some(v) => match v.yes().ok_or_else(|| coded("42601", "header requires a Boolean value or \"match\""))? {
            true => Header::Yes,
            false => Header::No,
        },
    };
    // (FREEZE is Postgres's heap's: read, and nothing to do here)
    if given.remove("freeze").is_some_and(|v| v.yes().is_none()) {
        return Err(coded("42601", "freeze requires a Boolean value"));
    }
    if let Some(name) = given.keys().next() {
        return Err(coded("42601", format!("option \"{name}\" not recognized")));
    }
    let csv = format == "csv";
    match format.as_str() {
        "text" | "csv" => {}
        "binary" => {
            if let Some((name, _)) = [("DELIMITER", delimiter.is_some()), ("NULL", null.is_some()), ("DEFAULT", default.is_some())].iter().find(|(_, given)| *given) {
                return Err(coded("42601", format!("cannot specify {name} in BINARY mode")));
            }
            if header != Header::No {
                return Err(coded("0A000", "cannot specify HEADER in BINARY mode")); // (Postgres's own words)
            }
        }
        _ => return Err(coded("22023", format!("COPY format \"{format}\" not recognized"))),
    }
    let quoting = !force_quote.is_empty() || force_quote_all;
    let csv_only = [("quote", quote.is_some()), ("escape", escape.is_some()), ("force quote", quoting), ("force not null", !force_not_null.is_empty()), ("force null", !force_null.is_empty())];
    if let Some((name, _)) = csv_only.iter().find(|(_, given)| *given && !csv) {
        return Err(coded("0A000", format!("COPY {name} available only in CSV mode")));
    }
    let one = |name: &str, given: &Option<String>, or: u8| match given.as_deref().map(str::as_bytes) {
        None => Ok(or),
        Some([b]) => Ok(*b),
        Some(_) => Err(coded("0A000", format!("COPY {name} must be a single one-byte character"))),
    };
    let delimiter = one("delimiter", &delimiter, if csv { b',' } else { b'\t' })?;
    let quote = one("quote", &quote, b'"')?;
    let escape = one("escape", &escape, quote)?;
    let null = null.unwrap_or_else(|| if csv { "" } else { "\\N" }.into());
    if format == "text" && b"\\.abcdefghijklmnopqrstuvwxyz0123456789".contains(&delimiter) {
        return Err(coded("22023", format!("COPY delimiter cannot be \"{}\"", char::from(delimiter))));
    }
    let wrong = [
        (b"\r\n".contains(&delimiter), "22023", "COPY delimiter cannot be newline or carriage return"),
        (null.contains(['\r', '\n']), "22023", "COPY null representation cannot use newline or carriage return"),
        (csv && delimiter == quote, "22023", "COPY delimiter and quote must be different"),
        (quoting && !to, "0A000", "COPY force quote only available using COPY TO"),
        (!force_not_null.is_empty() && to, "0A000", "COPY force not null only available using COPY FROM"),
        (!force_null.is_empty() && to, "0A000", "COPY force null only available using COPY FROM"),
        (null.as_bytes().contains(&delimiter), "0A000", "COPY delimiter must not appear in the NULL specification"),
        (csv && null.as_bytes().contains(&quote), "0A000", "CSV quote character must not appear in the NULL specification"),
        (header == Header::Match && to, "0A000", "cannot use \"match\" with HEADER in COPY TO"),
        (default.is_some() && to, "0A000", "COPY DEFAULT only available using COPY FROM"),
        (default.is_some(), "0A000", "COPY FROM's DEFAULT option isn't taken yet: a column left out of the COPY's column list takes its DEFAULT"),
    ];
    if let Some((_, code, words)) = wrong.into_iter().find(|(wrong, ..)| *wrong) {
        return Err(coded(code, words));
    }
    let utf8 = |name: &str| ["utf8", "unicode", "sqlascii"].contains(&name.to_ascii_lowercase().replace(['-', '_', ' '], "").as_str());
    if let Some(name) = encoding.filter(|name| !utf8(name)) {
        return Err(coded("0A000", format!("COPY ENCODING '{name}' isn't taken: a COPY's data is UTF-8 here")));
    }
    Ok((format, Lines { csv, header, delimiter, null, quote, escape, force_quote_all, force_quote, force_not_null, force_null }))
}

/// The options at `p`, by name: `[WITH] (FORMAT csv, QUOTE '|')`, or Postgres's old spelling, `[WITH] CSV QUOTE AS '|'`.
/// (Read here, not by sqlparser's own COPY, which knows no HEADER MATCH, DEFAULT, FORCE_QUOTE * nor FORCE NULL.)
fn given(p: &mut Parser) -> anyhow::Result<BTreeMap<String, Given>> {
    let near = |t: &Token| coded("42601", format!("syntax error at or near \"{t}\""));
    let list = |names: Vec<Ident>| Given::Columns(names.iter().map(crate::text::ident).collect());
    let mut given = BTreeMap::new();
    let mut add = |name: String, value: Given| match given.insert(name, value) {
        None => Ok(()),
        Some(_) => Err(coded("42601", "conflicting or redundant options")),
    };
    let _ = p.parse_keyword(Keyword::WITH);
    if p.consume_token(&Token::LParen) {
        loop {
            let name = crate::text::ident(&p.parse_identifier()?);
            let value = match p.peek_token().token {
                Token::Comma | Token::RParen => Given::Alone,
                Token::LParen => list(p.parse_parenthesized_column_list(IsOptional::Mandatory, false)?),
                _ => match p.next_token().token {
                    Token::Mul => Given::All,
                    Token::Word(w) if w.quote_style.is_none() && w.keyword != Keyword::NULL => Given::Text(w.value.to_lowercase()),
                    Token::Word(w) if w.quote_style.is_some() => Given::Text(w.value),
                    Token::SingleQuotedString(t) | Token::EscapedStringLiteral(t) | Token::Number(t, _) => Given::Text(t),
                    t => return Err(near(&t)),
                },
            };
            add(name, value)?;
            if p.consume_token(&Token::RParen) {
                break;
            }
            p.expect_token(&Token::Comma)?;
        }
    } else {
        while let Token::Word(w) = p.peek_token().token {
            let name = w.value.to_lowercase();
            if name == "where" {
                break;
            }
            p.next_token();
            let (name, value) = match name.as_str() {
                "binary" | "csv" => ("format", Given::Text(name.clone())),
                "header" | "freeze" => (name.as_str(), Given::Alone),
                "delimiter" | "null" | "quote" | "escape" | "encoding" => {
                    let _ = p.parse_keyword(Keyword::AS);
                    (name.as_str(), Given::Text(p.parse_literal_string()?))
                }
                "force" => {
                    let name = match (p.parse_keyword(Keyword::QUOTE), p.parse_keyword(Keyword::NOT), p.parse_keyword(Keyword::NULL)) {
                        (true, false, false) => "force_quote",
                        (false, true, true) => "force_not_null",
                        (false, false, true) => "force_null",
                        _ => return Err(near(&p.peek_token().token)),
                    };
                    match p.consume_token(&Token::Mul) {
                        true => (name, Given::All),
                        false => (name, list(p.parse_comma_separated(Parser::parse_identifier)?)),
                    }
                }
                _ => return Err(near(&Token::Word(w))),
            };
            add(name.to_string(), value)?;
        }
    }
    let _ = p.consume_token(&Token::SemiColon);
    match p.next_token().token {
        Token::EOF => Ok(given),
        Token::Word(w) if w.keyword == Keyword::WHERE => Err(coded("0A000", "COPY FROM's WHERE isn't taken: COPY into a temporary table, and INSERT the rows to keep from it")),
        t => Err(near(&t)),
    }
}

impl Lines {
    /// The options that name columns, and those each names.
    fn forces(&self) -> [(&'static str, &[String]); 3] {
        [("FORCE_QUOTE", &self.force_quote[..]), ("FORCE_NOT_NULL", &self.force_not_null[..]), ("FORCE_NULL", &self.force_null[..])]
    }

    /// The columns a COPY FROM's options name.
    pub(crate) fn named(&mut self) -> impl Iterator<Item = &mut String> { self.force_not_null.iter_mut().chain(&mut self.force_null) }

    /// Refuses a column that FORCE_QUOTE, FORCE_NOT_NULL or FORCE_NULL names and `table`, of the columns `all`, hasn't (42703,
    /// as a column list's: `rules::rows::named`), or a COPY's query where it is None.
    pub(crate) fn known(&self, table: Option<&str>, all: &[String], scope: &crate::rights::Scope) -> anyhow::Result<()> {
        self.forces().into_iter().try_for_each(|(_, names)| match (table, names.iter().find(|n| !all.contains(n))) {
            (Some(table), _) => crate::rules::rows::named(table, all, names, scope),
            (None, Some(n)) => Err(coded("42703", format!("column \"{n}\" does not exist"))),
            (None, None) => Ok(()),
        })
    }

    /// Refuses a column one of them names and the COPY, of `columns`, doesn't (42P10).
    pub(crate) fn names(&self, columns: &[String]) -> anyhow::Result<()> {
        match self.forces().into_iter().flat_map(|(option, names)| names.iter().map(move |n| (option, n))).find(|(_, n)| !columns.contains(n)) {
            Some((option, name)) => Err(coded("42P10", format!("{option} column \"{name}\" not referenced by COPY"))),
            None => Ok(()),
        }
    }

    /// Is the column `name` written in quotes whatever its value (FORCE_QUOTE)?
    pub(crate) fn quotes(&self, name: &str) -> bool { self.force_quote_all || self.force_quote.iter().any(|n| n == name) }

    /// Field `i` of the `n` of `line`, a value's text (None: NULL), as Postgres writes it: after a delimiter but for the first,
    /// and the last with the line's end. CSV puts it in quotes where it is `quoted` whatever it is, and where it would
    /// read back as another: the NULL text itself (so an empty string is `""`), one with a delimiter, a quote or a line's end
    /// in it, and `\.` alone on its line, which would end the data.
    pub(crate) fn write(&self, line: &mut bytes::BytesMut, (i, n): (usize, usize), value: Option<&[u8]>, quoted: bool) {
        if i > 0 {
            line.extend_from_slice(&[self.delimiter]);
        }
        match value {
            None => line.extend_from_slice(self.null.as_bytes()),
            Some(value) => self.value(line, value, quoted, n == 1),
        }
        if i + 1 == n {
            line.extend_from_slice(b"\n");
        }
    }

    fn value(&self, line: &mut bytes::BytesMut, mut value: &[u8], quoted: bool, alone: bool) {
        let splits = |b: &u8| [self.delimiter, self.quote, b'\r', b'\n'].contains(b);
        let quoted = self.csv && (quoted || value == self.null.as_bytes() || (alone && value == b"\\.") || value.iter().any(splits));
        let quote: &[u8] = if quoted { &[self.quote] } else { b"" };
        let control = 8..=13u8; // (what text format writes as \b, \t, \n, \v, \f and \r, in their order)
        let special = |b: &u8| match self.csv {
            true => quoted && (*b == self.quote || *b == self.escape),
            false => control.contains(b) || *b == b'\\' || *b == self.delimiter,
        };
        line.extend_from_slice(quote);
        while let Some(p) = value.iter().position(special) {
            let b = value[p];
            line.extend_from_slice(&value[..p]);
            line.extend_from_slice(&match self.csv {
                true => [self.escape, b],
                false if control.contains(&b) => [b'\\', b"btnvfr"[usize::from(b - 8)]],
                false => [b'\\', b],
            });
            value = &value[p + 1..];
        }
        line.extend_from_slice(value);
        line.extend_from_slice(quote);
    }
}

/// A line of a COPY's data that is refused, or a value of one: why, and where it is in its chunk.
pub(crate) struct Refused {
    pub(crate) error: anyhow::Error,
    line: usize, // (from 0)
    column: Option<String>,
    text: Option<String>, // (the line's, or the value's, as much of it as Postgres shows: nothing of a binary COPY's)
}

impl Refused {
    /// Where it is, as Postgres says it in an error's CONTEXT, `before` lines of the data read before its chunk.
    pub(crate) fn context(&self, table: &str, before: usize) -> String {
        let column = self.column.as_ref().map_or(String::new(), |c| format!(", column {c}"));
        let text = self.text.as_ref().map_or(String::new(), |t| format!(": \"{t}\""));
        format!("COPY {table}, line {}{column}{text}", before + self.line + 1)
    }
}

/// `text` as an error's CONTEXT shows it: its first 100 bytes.
fn shown(text: &str) -> String {
    let cut = (0..=100).rev().find(|i| text.is_char_boundary(*i)).filter(|i| *i < text.len());
    cut.map_or(text.to_string(), |i| format!("{}...", &text[..i]))
}

/// How many newlines `data` has, each a `\r` where the data's rows end at one alone (`cr`).
fn newlines(data: &[u8], cr: Option<bool>) -> usize {
    let end = if cr == Some(true) { b'\r' } else { b'\n' };
    data.iter().filter(|b| **b == end).count()
}

/// The first of `n` values that `read` refuses, and why, found by halves: `read(from, n)` reads the `n` from the `from`th on.
fn first_refused(mut n: usize, read: impl Fn(usize, usize) -> anyhow::Result<()>) -> Option<(usize, anyhow::Error)> {
    read(0, n).err()?;
    let mut from = 0;
    while n > 1 {
        let half = n / 2;
        match read(from, half).is_err() {
            true => n = half,
            false => (from, n) = (from + half, n - half),
        }
    }
    read(from, n).err().map(|e| (from, e))
}

/// The first value of `columns` that `read` refuses (given some of a column's, by the column's place), in the rows' order and
/// each row's, as Postgres reads them: its row, its column and why. None where it refuses none by itself. For an error's way
/// out: a column is read twice over, at most.
fn first_misread(columns: &[ArrayRef], read: impl Fn(usize, ArrayRef) -> anyhow::Result<()>) -> Option<(usize, usize, anyhow::Error)> {
    let mut found: Option<(usize, usize, anyhow::Error)> = None;
    for (c, column) in columns.iter().enumerate() {
        let before = found.as_ref().map_or(column.len(), |(row, ..)| *row); // (a later column's counts in an earlier row alone)
        if let Some((row, e)) = first_refused(before, |from, n| read(c, column.slice(from, n))) {
            found = Some((row, c, e));
        }
    }
    found
}

/// Whole lines of a COPY's data, written as `how` says.
pub(crate) struct Chunk<'a> {
    pub(crate) text: &'a str,
    pub(crate) how: &'a Lines,
    /// The data starts here, with its header line if it has one.
    pub(crate) first: bool,
    /// Does each line end at a `\r` alone, as the data's first one did (`RowEnds::cr`)? None: no line's end was seen yet.
    pub(crate) cr: Option<bool>,
}

impl Chunk<'_> {
    fn headed(&self) -> bool { self.first && self.how.header != Header::No }

    /// Its rows as one text array per column (`names`, which says how many), read as Postgres reads them: a line a row, and a
    /// field that is the NULL text as written is NULL.
    pub(crate) fn columns(&self, names: &[String]) -> Result<Vec<ArrayRef>, Refused> {
        let mut columns: Vec<StringBuilder> = names.iter().map(|_| StringBuilder::new()).collect();
        let (mut r, mut nth) = (Reader::new(self), 0);
        if self.headed() {
            r.header(names).map_err(|e| r.refused(0, nth, e))?;
            nth += 1;
        }
        while r.at < self.text.len() {
            let start = r.at;
            let mut left = columns.iter_mut();
            let read = r.line(|value| match left.next() {
                Some(column) => Ok(column.append_option(value)),
                None => Err(coded("22P04", "extra data after last expected column")),
            });
            let short = || names.get(names.len() - left.len()).map(|name| coded("22P04", format!("missing data for column \"{name}\"")));
            if let Some(e) = read.err().or_else(short) {
                return Err(r.refused(start, nth, e));
            }
            nth += 1;
        }
        Ok(columns.iter_mut().zip(names).map(|(column, name)| Arc::new(self.how.forced(column.finish(), name)) as ArrayRef).collect())
    }

    /// How many lines it holds, once `rows` rows were read from it: CSV's newlines in quotes end one too, as Postgres counts
    /// them, and text format's escaped ones don't.
    pub(crate) fn lines(&self, rows: usize) -> usize {
        match self.how.csv {
            true => newlines(self.text.as_bytes(), self.cr),
            false => rows + usize::from(self.headed()),
        }
    }

    /// The first value of `columns`, its rows as read, that `read` refuses (`first_misread`), and its line.
    pub(crate) fn misread(&self, columns: &[ArrayRef], names: &[String], read: impl Fn(usize, ArrayRef) -> anyhow::Result<()>) -> Option<Refused> {
        let (row, c, error) = first_misread(columns, read)?;
        let (mut r, nth) = (Reader::new(self), row + usize::from(self.headed()));
        (0..nth).try_for_each(|_| r.skip()).ok()?;
        let line = r.refused(r.at, nth, error);
        Some(Refused { column: Some(names[c].clone()), text: Some(shown(columns[c].as_string::<i32>().value(row))), ..line })
    }
}

impl Lines {
    /// The column `name` as read, under FORCE_NOT_NULL (its NULLs are the NULL text) and FORCE_NULL (that text is NULL in quotes too).
    fn forced(&self, column: StringArray, name: &str) -> StringArray {
        let among = |names: &[String]| names.iter().any(|n| n == name);
        let (not_null, null) = (among(&self.force_not_null), among(&self.force_null));
        if !not_null && !null {
            return column;
        }
        column.iter().map(|v| match v {
            None if not_null => Some(self.null.as_str()),
            Some(v) if null && v == self.null => None,
            v => v,
        }).collect()
    }
}

/// The lines of a chunk, one at a time.
struct Reader<'a> {
    chunk: &'a str,
    how: &'a Lines,
    /// Where the next line starts.
    at: usize,
    /// The bytes that end a piece of a field, by their number: a delimiter, a line's end, CSV's quote and text's backslash.
    ends: [bool; 256],
    /// Does a line end at a `\r` alone, as the data's first one did (`Chunk::cr`, or as the chunk's first does)?
    cr: Option<bool>,
    /// A CSV field without its quotes, while it is given.
    unquoted: String,
    /// A text field's bytes with its escapes read.
    unescaped: Vec<u8>,
}

impl<'a> Reader<'a> {
    fn new(&Chunk { text, how, cr, .. }: &Chunk<'a>) -> Reader<'a> {
        let mut ends = [false; 256];
        [how.delimiter, b'\n', b'\r', if how.csv { how.quote } else { b'\\' }].iter().for_each(|b| ends[usize::from(*b)] = true);
        Reader { chunk: text, how, at: 0, ends, cr, unquoted: String::new(), unescaped: vec![] }
    }

    /// The line at `at`, each of its fields given to `field` in turn (None: NULL), and `at` past it.
    #[inline(always)]
    fn line(&mut self, field: impl FnMut(Option<&str>) -> anyhow::Result<()>) -> anyhow::Result<()> {
        match self.how.csv {
            true => self.csv_line(field),
            false => self.text_line(field),
        }
    }

    /// The line at `at` read past, whatever its fields hold.
    fn skip(&mut self) -> anyhow::Result<()> {
        let end = self.end_of(self.at);
        self.line_end(end)
    }

    /// Where the line at `i` ends, before its `\n`, `\r\n` or `\r`: at the chunk's end where a quote stays open.
    fn end_of(&mut self, mut i: usize) -> usize {
        loop {
            i = self.piece(i);
            if self.how.csv && self.is(i, self.how.quote) {
                i = self.unquote(i, i).unwrap_or(self.chunk.len());
            } else if !self.how.csv {
                i = self.past_escapes(i);
            }
            if !self.is(i, self.how.delimiter) {
                return i;
            }
            i += 1;
        }
    }

    /// The line at `start`, the chunk's `nth` (from 0), refused with `error`. As Postgres numbers them, by where a line ends: a
    /// CSV one with newlines in its quotes ends on a later line than it starts; a text one is one line, whatever it escapes.
    fn refused(&mut self, start: usize, nth: usize, error: anyhow::Error) -> Refused {
        let end = self.end_of(start);
        let line = if self.how.csv { newlines(&self.chunk.as_bytes()[..end], self.cr) } else { nth };
        Refused { error, line, column: None, text: Some(shown(&self.chunk[start..end])) }
    }

    /// The header line, read past whatever it holds; under HEADER MATCH it must name `names`, the COPY's columns, in order.
    fn header(&mut self, names: &[String]) -> anyhow::Result<()> {
        if self.how.header != Header::Match {
            return self.skip();
        }
        let mut fields: Vec<Option<String>> = vec![];
        self.line(|f| Ok(fields.push(f.map(str::to_string))))?;
        if fields.len() != names.len() {
            return Err(coded("22P04", format!("wrong number of fields in header line: got {}, expected {}", fields.len(), names.len())));
        }
        let Some(i) = (0..names.len()).find(|i| fields[*i].as_ref() != Some(&names[*i])) else { return Ok(()) };
        let got = fields[i].as_ref().map_or_else(|| format!("null value (\"{}\")", self.how.null), |f| format!("\"{f}\""));
        Err(coded("22P04", format!("column name mismatch in header line field {}: got {got}, expected \"{}\"", i + 1, names[i])))
    }

    /// `line` in text format: fields split at the delimiter except where a backslash escapes it, then `\b \f \n \r \t \v`,
    /// a backslash and one to three octal digits, `\x` and one or two hex digits (a byte each), and a backslash before
    /// anything else, a newline too, is that thing.
    #[inline(always)]
    fn text_line(&mut self, mut field: impl FnMut(Option<&str>) -> anyhow::Result<()>) -> anyhow::Result<()> {
        let mut i = self.at;
        loop {
            let start = i;
            i = self.piece(i);
            let escaped = self.is(i, b'\\');
            if escaped {
                i = self.past_escapes(i);
            }
            let raw = &self.chunk[start..i];
            field(match raw == self.how.null {
                true => None,
                false if escaped => {
                    unescape(raw.as_bytes(), &mut self.unescaped);
                    Some(pg_bytea::checked_utf8(&self.unescaped).map_err(|b| coded(b.code, b.message))?)
                }
                false => Some(raw),
            })?;
            if !self.is(i, self.how.delimiter) {
                return self.line_end(i);
            }
            i += 1;
        }
    }

    /// Past the escapes from the backslash at `i`, each of which takes the byte after it (the chunk's last is itself): where
    /// the piece after the last one ends.
    #[inline(never)] // (most fields have none: their loop is kept short)
    fn past_escapes(&self, mut i: usize) -> usize {
        while self.is(i, b'\\') {
            i = self.piece((i + 2).min(self.chunk.len()));
        }
        i
    }

    /// `line` in CSV: fields split at the delimiter outside quotes, a field without a quote being NULL where it is the NULL
    /// text (one in quotes never is: `""` is an empty string).
    #[inline(always)]
    fn csv_line(&mut self, mut field: impl FnMut(Option<&str>) -> anyhow::Result<()>) -> anyhow::Result<()> {
        let mut i = self.at;
        loop {
            let start = i;
            i = self.piece(i);
            if self.is(i, self.how.quote) {
                i = self.unquote(start, i)?;
                field(Some(&self.unquoted))?;
            } else {
                field(Some(&self.chunk[start..i]).filter(|v| *v != self.how.null))?;
            }
            if !self.is(i, self.how.delimiter) {
                return self.line_end(i);
            }
            i += 1;
        }
    }

    fn is(&self, i: usize, b: u8) -> bool { self.chunk.as_bytes().get(i) == Some(&b) }

    /// Where the piece at `i` ends (`ends`), or the chunk does.
    #[inline(always)]
    fn piece(&self, mut i: usize) -> usize {
        let bytes = self.chunk.as_bytes();
        while i < bytes.len() && !self.ends[usize::from(bytes[i])] {
            i += 1;
        }
        i
    }

    /// The field at `start` whose first quote is at `i`, into `unquoted`; where it ends. A quote opens and closes anywhere in
    /// a field (`a"b,c"d` is `ab,cd`); within quotes an escape before a quote or an escape is that byte, and before anything else itself.
    fn unquote(&mut self, mut start: usize, mut i: usize) -> anyhow::Result<usize> {
        let (chunk, quote, escape) = (self.chunk, self.how.quote, self.how.escape);
        let bytes = chunk.as_bytes();
        self.unquoted.clear();
        while self.is(i, quote) {
            self.unquoted.push_str(&chunk[start..i]);
            (start, i) = (i + 1, i + 1);
            loop {
                i += bytes[i..].iter().position(|b| *b == quote || *b == escape).ok_or_else(|| coded("22P04", "unterminated CSV quoted field"))?;
                if bytes[i] == escape && (self.is(i + 1, escape) || self.is(i + 1, quote)) {
                    self.unquoted.push_str(&chunk[start..i]);
                    (start, i) = (i + 1, i + 2); // (the byte after the escape starts the next piece, as itself)
                } else if bytes[i] == quote {
                    break;
                } else {
                    i += 1;
                }
            }
            self.unquoted.push_str(&chunk[start..i]);
            start = i + 1;
            i = self.piece(start);
        }
        self.unquoted.push_str(&chunk[start..i]);
        Ok(i)
    }

    /// `at` past the line that ends at `i`: at a `\n` or a `\r\n`, or at a `\r` alone in data whose first line ends at one. The
    /// other of the two is no line's end but a value that needed quotes, or a backslash, refused as Postgres refuses it.
    #[inline(always)]
    fn line_end(&mut self, i: usize) -> anyhow::Result<()> {
        let two = self.is(i, b'\r') && self.is(i + 1, b'\n');
        let cr = self.is(i, b'\r') && !two;
        self.at = i + if two { 2 } else { 1 };
        if i < self.chunk.len() && *self.cr.get_or_insert(cr) != cr {
            return Err(coded("22P04", format!("{} {} found in data", if self.how.csv { "unquoted" } else { "literal" }, if cr { "carriage return" } else { "newline" })));
        }
        Ok(())
    }
}

/// A field's bytes with its escapes read, as Postgres's text format reads them (`out` is cleared and filled).
fn unescape(raw: &[u8], out: &mut Vec<u8>) {
    out.clear();
    let mut i = 0;
    while i < raw.len() {
        if raw[i] != b'\\' || i + 1 == raw.len() {
            out.push(raw[i]); // (a backslash last in the chunk is one)
            i += 1;
            continue;
        }
        let e = raw[i + 1];
        i += 2;
        match e {
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(11),
            b'0'..=b'7' => {
                let mut value = u32::from(e - b'0');
                for _ in 0..2 {
                    match raw.get(i) {
                        Some(&d) if (b'0'..=b'7').contains(&d) => {
                            value = value * 8 + u32::from(d - b'0');
                            i += 1;
                        }
                        _ => break,
                    }
                }
                out.push(value as u8);
            }
            b'x' => {
                let (mut value, mut digits) = (0u32, 0);
                while digits < 2 {
                    match raw.get(i).and_then(|&d| char::from(d).to_digit(16)) {
                        Some(d) => {
                            value = value * 16 + d;
                            i += 1;
                            digits += 1;
                        }
                        None => break,
                    }
                }
                if digits == 0 {
                    out.push(b'x'); // (`\x` with no digit after it is an x)
                } else {
                    out.push(value as u8);
                }
            }
            _ => out.push(e),
        }
    }
}

/// Whether the byte at `at` is not escaped: an even run of backslashes right before it.
fn unescaped(data: &[u8], at: usize) -> bool { data[..at].iter().rev().take_while(|&&b| b == b'\\').count() % 2 == 0 }

/// Where the whole rows of a COPY's data end, found as the data comes: each byte is looked at once. A row ends after
/// a newline that is no value's: in text format one that no backslash escapes, in CSV one outside quotes (`quote`
/// opens and closes them, but for one that `escape` escapes within them). `scanned` bytes of the data have been looked at,
/// `end` is where the last whole row ends (0 when none), and `quoted` and `escaped` (the next byte is) the state at `scanned`.
pub(crate) struct RowEnds {
    /// Is that newline a `\r` alone, as the one that ended the first row? None: none has ended yet.
    pub(crate) cr: Option<bool>,
    quote: u8,
    escape: u8,
    scanned: usize,
    end: usize,
    quoted: bool,
    escaped: bool,
}

impl RowEnds {
    pub(crate) fn of(how: &Lines) -> RowEnds { RowEnds { cr: None, quote: how.quote, escape: how.escape, scanned: 0, end: 0, quoted: false, escaped: false } }

    /// The end of the last whole row in `data` (0 when none), scanning only the bytes after the last call's.
    pub(crate) fn end(&mut self, data: &[u8], csv: bool) -> usize {
        // (a quote that is its own escape needs no look at the next byte: a doubled one closes the quotes and opens them again)
        let (quote, escape) = if csv { (self.quote, self.escape) } else { (b'\\', b'\\') };
        let next = |rest: &[u8], cr: Option<bool>| {
            let ends = if cr == Some(true) { b'\r' } else { b'\n' };
            match quote == escape {
                _ if cr.is_none() => rest.iter().position(|b| [b'\n', b'\r', escape, quote].contains(b)),
                true => rest.iter().position(|&b| b == ends || b == escape),
                false => rest.iter().position(|&b| b == ends || b == escape || b == quote),
            }
        };
        let mut at = self.scanned;
        while let Some(p) = next(&data[at..], self.cr) {
            let b = data[at + p];
            at += p + 1;
            if std::mem::take(&mut self.escaped) && p == 0 {
                continue; // (the byte an escape was right before)
            }
            if csv && b == quote {
                self.quoted = !self.quoted;
            } else if b == b'\n' || b == b'\r' {
                match data.get(at) {
                    _ if self.quoted => {}
                    Some(b'\n') if b == b'\r' && self.cr.is_none() => {} // (the two are one end, and the `\n` says so)
                    None if b == b'\r' && self.cr.is_none() => {
                        self.scanned = at - 1; // (looked at again once the byte after it comes, which says which end it is)
                        return self.end;
                    }
                    _ => (self.cr, self.end) = (Some(b == b'\r'), at),
                }
            } else if self.quoted || !csv {
                self.escaped = true;
            }
        }
        if at < data.len() {
            self.escaped = false; // (the bytes after the last of those are none of them, and the first was the escaped one)
        }
        self.scanned = data.len();
        self.end
    }

    /// The first `n` bytes, whole rows, were taken from the front of the data: what follows is a row's start, and
    /// what was scanned of it keeps its state. (`all` takes everything, scanned or not: the rest is none.)
    pub(crate) fn taken(&mut self, n: usize) {
        self.scanned = self.scanned.saturating_sub(n);
        self.end = self.end.saturating_sub(n);
    }
}

/// The first `\.` in `data` at or after `from`, at its backslash.
fn next_dot(data: &[u8], mut from: usize) -> Option<usize> {
    while let Some(p) = data.get(from..)?.iter().position(|&b| b == b'\\') {
        let at = from + p;
        if data.get(at + 1) == Some(&b'.') {
            return Some(at);
        }
        from = at + 1;
    }
    None
}

/// Where COPY's end marker `\.` starts in `data`, whole rows written as `how` says and ended as `cr` does (`RowEnds::cr`), or
/// None: in text format an unescaped one followed by a newline or the data's end (other text after it is 22P04), in CSV one
/// that is a line of its own outside quotes; any other `\.` is data.
pub(crate) fn data_end(data: &[u8], how: &Lines, cr: Option<bool>) -> anyhow::Result<Option<usize>> {
    if !data.contains(&b'\\') {
        return Ok(None); // (no backslash, no marker: a fast check first, since most COPY data has no escapes)
    }
    let (mut at, mut rows) = (0, RowEnds { cr, ..RowEnds::of(how) });
    while let Some(i) = next_dot(data, at) {
        let after = &data[i + 2..];
        let ends = matches!(after, [] | [b'\n', ..] | [b'\r', b'\n', ..]) || (cr != Some(false) && after[0] == b'\r');
        if how.csv {
            if ends && rows.end(&data[..i], true) == i {
                return Ok(Some(i));
            }
        } else if unescaped(data, i) {
            if ends {
                return Ok(Some(i));
            }
            return Err(coded("22P04", "end-of-copy marker corrupt"));
        }
        at = i + 1;
    }
    Ok(None)
}

/// What a binary COPY's data starts with, before its flags and its header's extension (each an int4 first).
const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

/// How long the header of a binary COPY's `data` is, or what is wrong with it, as Postgres says it (22P04). Its extension is
/// read past, as Postgres reads past it.
pub(crate) fn header(data: &[u8]) -> anyhow::Result<usize> {
    let invalid = |what: &str| coded("22P04", format!("invalid COPY file header ({what})"));
    if !data.starts_with(SIGNATURE) {
        return Err(coded("22P04", "COPY file signature not recognized"));
    }
    let mut r = Tuples { data, at: SIGNATURE.len() };
    let flags = r.word().ok_or_else(|| invalid("missing flags"))? as u32;
    if flags & (1 << 16) != 0 {
        return Err(invalid("WITH OIDS")); // (an oid before each row, as Postgres wrote them before 12)
    }
    if flags >> 17 != 0 {
        return Err(coded("22P04", "unrecognized critical flags in COPY file header"));
    }
    let more = r.word().and_then(|n| usize::try_from(n).ok()).ok_or_else(|| invalid("missing length"))?;
    r.take(more).ok_or_else(|| invalid("wrong length"))?;
    Ok(r.at)
}

/// Where the whole rows of a binary COPY's `data`, past its header, end. What is no row (the end marker, a count or a size no
/// row has) takes all that follows with it, for `tuples` to end at or to refuse.
pub(crate) fn tuples_end(data: &[u8]) -> usize {
    let mut r = Tuples { data, at: 0 };
    loop {
        let row = r.at;
        if r.skip().is_none() {
            return row;
        }
    }
}

/// A binary COPY's rows, past its header, as one text array per column (`names`), each value as the text Postgres writes it in
/// (`text`, given its column's place and its bytes: `pg_values::field_text`), so they go on as a text COPY's do; and has the
/// data's end marker come? Refused as Postgres refuses them (22P04): a row of another count, a field cut short, anything after
/// the marker.
pub(crate) fn tuples(data: &[u8], names: &[String], text: impl Fn(usize, &[u8]) -> anyhow::Result<String>) -> Result<(Vec<ArrayRef>, bool), Refused> {
    let mut columns: Vec<StringBuilder> = names.iter().map(|_| StringBuilder::new()).collect();
    let (mut r, mut line, mut ended) = (Tuples { data, at: 0 }, 0, false);
    let wrong = |line: usize, words: String| Refused { error: coded("22P04", words), line, column: None, text: None };
    while let Some(n) = r.count() {
        if n == -1 {
            if r.at < data.len() {
                return Err(wrong(line, "received copy data after EOF marker".into()));
            }
            ended = true;
            break;
        }
        if usize::try_from(n).ok() != Some(names.len()) {
            return Err(wrong(line, format!("row field count is {n}, expected {}", names.len())));
        }
        for (c, (column, name)) in columns.iter_mut().zip(names).enumerate() {
            let value = r.field().and_then(|raw| raw.map(|raw| text(c, raw)).transpose()).and_then(|value| match value {
                // (a value's text may be longer than its bytes, a bytea's twice, and a message is up to 1 GB: an array holds 2)
                Some(v) if column.values_slice().len() + v.len() > i32::MAX as usize => Err(coded("54000", "the rows of one message of COPY data are too long: send them in shorter messages")),
                value => Ok(value),
            });
            column.append_option(value.map_err(|error| Refused { error, line, column: Some(name.clone()), text: None })?);
        }
        line += 1;
    }
    Ok((columns.iter_mut().map(|c| Arc::new(c.finish()) as ArrayRef).collect(), ended))
}

/// The first value of a binary COPY's `columns`, as `tuples` read them, that `read` refuses (`first_misread`): Postgres shows
/// none of its bytes.
pub(crate) fn misread_tuple(columns: &[ArrayRef], names: &[String], read: impl Fn(usize, ArrayRef) -> anyhow::Result<()>) -> Option<Refused> {
    let (line, c, error) = first_misread(columns, read)?;
    Some(Refused { error, line, column: Some(names[c].clone()), text: None })
}

/// The rows of a binary COPY, read from `at`: each a count of its fields (an int2; -1 ends the data), then each field's size (an
/// int4; -1: NULL) and its bytes. None, wherever the data ends first.
struct Tuples<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Tuples<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(n)?;
        let bytes = self.data.get(self.at..end)?;
        self.at = end;
        Some(bytes)
    }

    fn count(&mut self) -> Option<i16> { self.take(2).map(|b| i16::from_be_bytes([b[0], b[1]])) }

    fn word(&mut self) -> Option<i32> { self.take(4).map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]])) }

    /// The field at `at`: its bytes, or None for NULL.
    fn field(&mut self) -> anyhow::Result<Option<&'a [u8]>> {
        let cut = || coded("22P04", "unexpected EOF in COPY data");
        match self.word().ok_or_else(cut)? {
            -1 => Ok(None),
            n => {
                let n = usize::try_from(n).map_err(|_| coded("22P04", "invalid field size"))?;
                self.take(n).ok_or_else(cut).map(Some)
            }
        }
    }

    /// Past the row at `at`, or past everything where there is none (`tuples_end`).
    fn skip(&mut self) -> Option<()> {
        let Ok(n) = usize::try_from(self.count()?) else { return self.rest() };
        for _ in 0..n {
            match self.word()? {
                -1 => {}
                n => match usize::try_from(n) {
                    Ok(n) => {
                        self.take(n)?;
                    }
                    Err(_) => return self.rest(),
                },
            }
        }
        Some(())
    }

    fn rest(&mut self) -> Option<()> {
        self.at = self.data.len();
        Some(())
    }
}

/// `columns`, text as a COPY's reader gave them, as `schema`'s columns: a column already of its type as it is, and
/// anything else cast as INSERT casts a value (`as_type`; a bytea's text is read as Postgres reads one there, and a
/// TIMESTAMPTZ's in the time zone of the session this runs in).
pub(crate) fn typed(columns: &[ArrayRef], schema: &SchemaRef) -> anyhow::Result<RecordBatch> {
    let zone = schema.fields().iter().any(|f| crate::zones::holds_instants(f.data_type())).then(crate::set::clock).flatten();
    let cols = columns.iter().zip(schema.fields()).map(|(column, field)| as_type(column, field.as_ref(), zone.as_deref())).collect::<anyhow::Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

/// `column` as `field`'s type, by `rules::fit::strict_to` (the write cast, which refuses a value as Postgres does: its
/// SQLSTATE kept; an INET's text read as one), or `strict_from` in a session whose zone isn't UTC (`zone`).
fn as_type(column: &ArrayRef, field: &Field, zone: Option<&str>) -> anyhow::Result<ArrayRef> {
    let target = field.data_type();
    if column.data_type() == target {
        return Ok(column.clone());
    }
    let read = match zone {
        Some(zone) => crate::rules::fit::strict_from(column, &crate::zones::given_field(column.data_type(), zone), field),
        None => crate::rules::fit::strict_to(column, field),
    };
    read.map_err(|e| {
        let e = anyhow::Error::from(e);
        coded(crate::codes::of(&e), crate::codes::words(&e))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Schema};
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;

    fn names() -> [String; 2] { ["id".to_string(), "s".to_string()] }

    /// The options `with` says after a COPY's STDIN or STDOUT.
    fn options_of(with: &str, to: bool) -> anyhow::Result<(String, Lines)> { options(&mut Parser::new(&PostgreSqlDialect {}).try_with_sql(with)?, to) }

    fn how(with: &str) -> Lines { options_of(with, false).expect("options").1 }

    /// The columns of `text` (delimited by `delimiter`), each as its values: None for a NULL.
    fn columns(text: &str, delimiter: u8) -> Vec<Vec<Option<String>>> { read(&format!("(DELIMITER '{}')", char::from(delimiter)), text, &names()).expect("columns") }

    /// All the data of a COPY FROM.
    fn chunk<'a>(text: &'a str, how: &'a Lines) -> Chunk<'a> { Chunk { text, how, first: true, cr: None } }

    /// `columns` of a COPY FROM's data under the options `with`, or its SQLSTATE and words.
    fn read(with: &str, text: &str, names: &[String]) -> Result<Vec<Vec<Option<String>>>, (&'static str, String)> {
        let given = chunk(text, &how(with)).columns(names).map_err(|r| (crate::codes::of(&r.error), r.error.to_string()))?;
        Ok(given.iter().map(|c| c.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect()).collect())
    }

    /// `read` of one column's data, each value as it is written in a test.
    fn csv(with: &str, text: &str) -> Vec<Option<String>> { read(&format!("CSV {with}"), text, &["s".to_string()]).expect("a column").remove(0) }

    /// Values as they are written in a test: `None` is NULL.
    fn sv(xs: &[Option<&str>]) -> Vec<Option<String>> { xs.iter().map(|x| x.map(str::to_string)).collect() }

    /// The SQLSTATE and message of a COPY text that is refused.
    fn refused(text: &str, delimiter: u8) -> (&'static str, String) { read(&format!("(DELIMITER '{}')", char::from(delimiter)), text, &names()).expect_err("refused") }

    fn one(name: &str, t: DataType) -> SchemaRef { Arc::new(Schema::new(vec![Field::new(name, t, true)])) }

    #[test]
    fn text_format_reads_escapes_as_postgres_does() {
        let text = r"1	a\tb
2	line\nbreak
3	back\\slash
4	\N
5	\\N
";
        let got = columns(text, b'\t');
        assert_eq!(got[0], sv(&[Some("1"), Some("2"), Some("3"), Some("4"), Some("5")]));
        assert_eq!(got[1], sv(&[Some("a\tb"), Some("line\nbreak"), Some(r"back\slash"), None, Some(r"\N")]));
    }

    #[test]
    fn octal_hex_and_an_escaped_delimiter_in_a_field() {
        let got = columns(r"1	a\|b\101\x41\q
", b'\t');
        assert_eq!(got[1], sv(&[Some("a|bAAq")]));
        let got = columns(r"x\|y|z
", b'|');
        assert_eq!(got[0], sv(&[Some("x|y")]));
        assert_eq!(got[1], sv(&[Some("z")]));
    }

    #[test]
    fn hex_takes_up_to_two_digits_and_an_x_without_one_is_an_x() {
        assert_eq!(columns(r"1	\x4g
", b'\t')[1], sv(&[Some("\u{4}g")]));
        assert_eq!(columns(r"1	\xg
", b'\t')[1], sv(&[Some("xg")]));
    }

    #[test]
    fn a_backslash_before_a_newline_puts_the_newline_in_the_field() {
        let got = columns(r"1	a\
b
2	c
", b'\t');
        assert_eq!(got[0], sv(&[Some("1"), Some("2")]));
        assert_eq!(got[1], sv(&[Some("a\nb"), Some("c")]));
    }

    /// Where the whole rows of `data` end, as one scan of all of it gives it.
    fn scan(data: &[u8], csv: bool) -> usize { RowEnds::of(&form(csv)).end(data, csv) }

    /// Text format or CSV, as a COPY that says no more has it.
    fn form(csv: bool) -> Lines { how(if csv { "CSV" } else { "" }) }

    fn data_end(data: &[u8], csv: bool) -> anyhow::Result<Option<usize>> {
        let mut rows = RowEnds::of(&form(csv));
        rows.end(data, csv);
        super::data_end(data, &form(csv), rows.cr)
    }

    /// `data` loaded as frames of the given sizes (cycled), each as `load` cuts it: the cut is checked against one
    /// scan of what is kept, and the rows taken from the front are what comes back.
    fn load_in_frames(data: &[u8], csv: bool, sizes: &[usize]) -> Vec<u8> {
        let (mut ends, mut kept, mut taken, mut at) = (RowEnds::of(&form(csv)), Vec::new(), Vec::new(), 0usize);
        for size in sizes.iter().cycle() {
            if at >= data.len() {
                break;
            }
            let to = (at + *size).min(data.len());
            kept.extend_from_slice(&data[at..to]);
            at = to;
            let cut = ends.end(&kept, csv);
            assert_eq!(cut, RowEnds { cr: ends.cr, ..RowEnds::of(&form(csv)) }.end(&kept, csv), "the cut after {at} bytes");
            taken.extend(kept.drain(..cut));
            ends.taken(cut);
        }
        taken
    }

    #[test]
    fn row_ends_in_frames_are_the_one_scans() {
        // (text with escaped newlines and backslash runs, odd and even; CSV with quoted newlines and doubled quotes)
        // (and rows that end at a `\r`, alone or with its `\n`, quoted and escaped ones too)
        let samples: [(&[u8], bool); 6] = [
            (b"1\tx\\\n2\ty\n\\\\\n3\tz\\\\\\\n4\tw", false),
            (b"\"a\nb\"\"c\"\n1,\"x\ny\"\n2,z", true),
            (b"1\tx\\\ry\r2\tz\r\\\\\r3", false),
            (b"1\tx\\\r\r\n2\ty\r\n3", false),
            (b"\"a\rb\"\r1,\"x\ny\"\r2,z", true),
            (b"\"a\r\nb\"\r\n1,\"x\ry\"\r\n2,z", true),
        ];
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for (data, csv) in samples {
            let whole = scan(data, csv);
            assert!(whole > 0 && whole < data.len());
            assert_eq!(load_in_frames(data, csv, &[1]), &data[..whole]); // (one byte at a time)
            for split in 1..data.len() {
                assert_eq!(load_in_frames(data, csv, &[split, data.len()]), &data[..whole], "split at {split}");
            }
            for _ in 0..50 {
                let sizes: Vec<usize> = (0..16).map(|_| 1 + (xorshift(&mut seed) % 9) as usize).collect();
                assert_eq!(load_in_frames(data, csv, &sizes), &data[..whole], "frames {sizes:?}");
            }
        }
    }

    fn xorshift(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    #[test]
    fn rows_end_is_after_the_last_row_a_newline_ends() {
        assert_eq!(scan(b"1\tx\n2\ty", false), 4);
        assert_eq!(scan(br"1	x\
", false), 0);
        let data = br"1	x\\
";
        assert_eq!(scan(data, false), data.len());
        assert_eq!(scan(b"1\tx", false), 0);
    }

    /// A `\r` alone ends the rows of data whose first row ends at one, and no other's: each is Postgres 16's answer.
    #[test]
    fn rows_that_end_at_a_carriage_return() {
        assert_eq!((scan(b"1\ta\r2\tb\r3", false), scan(b"1,a\r\"\r\n\"\r3", true)), (8, 9));
        assert_eq!((scan(b"1\ta\r", false), scan(b"1\ta\r\n2\tb\r3", false)), (0, 5)); // (a `\n` may come yet; and the first row ended at one)
        let text = |text: &str| read("", text, &names());
        assert_eq!(text("1\ta\r2\tb\\\rc\r"), Ok(vec![sv(&[Some("1"), Some("2")]), sv(&[Some("a"), Some("b\rc")])]));
        assert_eq!(text("1\ta\n2\tb\rc\n"), Err(("22P04", "literal carriage return found in data".to_string())));
        assert_eq!(text("1\ta\r2\tb\n"), Err(("22P04", "literal newline found in data".to_string())));
        // (a later chunk's rows end as the first's did)
        let later = Chunk { first: false, cr: Some(true), ..chunk("2,b\n", &how("CSV")) }.columns(&names()).map_err(|r| r.error.to_string());
        assert_eq!(later.expect_err("refused"), "unquoted newline found in data");
        // (and the end marker's line)
        assert_eq!(data_end(b"1\ta\r\\.\r2\tb\r", false).unwrap(), Some(4));
        assert_eq!(data_end(b"1,a\r\\.\r2,b\r", true).unwrap(), Some(4));
        assert_eq!(data_end(b"\\.\r", false).unwrap(), Some(0));
        assert_eq!(crate::codes::of(&data_end(b"1\ta\n\\.\r2\tb\n", false).expect_err("a line of another end")), "22P04");
    }

    #[test]
    fn csv_rows_end_is_after_the_last_newline_outside_quotes() {
        assert_eq!(scan(b"\"a\nb\"\nc", true), 6);
        assert_eq!(scan(b"\"a\nb\nc", true), 0);
        assert_eq!(scan(b"1,x\n2,\"y\n", true), 4);
    }

    #[test]
    fn data_end_in_text_format() {
        assert_eq!(data_end(b"\\.\n1\n", false).unwrap(), Some(0));
        assert_eq!(data_end(b"1\n\\.\n", false).unwrap(), Some(2));
        assert_eq!(data_end(b"1\n\\.", false).unwrap(), Some(2));
        assert_eq!(data_end(b"1\\.\n2\n", false).unwrap(), Some(1));
        assert_eq!(data_end(b"a\\\n\\.\nb\n", false).unwrap(), Some(3));
        assert_eq!(data_end(b"1\n\\\\.\n2\n", false).unwrap(), None);
        assert_eq!(data_end(b"1\n\\.\r\n2\n", false).unwrap(), Some(2));
        assert_eq!(data_end(b"1\n2\n", false).unwrap(), None);
        assert_eq!(crate::codes::of(&data_end(b"1\n\\.\\.\n", false).expect_err("\\.\\.")), "22P04");
        let e = data_end(b"1\\.x\n2\n", false).expect_err("\\.x");
        assert_eq!((crate::codes::of(&e), e.to_string()), ("22P04", "end-of-copy marker corrupt".to_string()));
    }

    #[test]
    fn data_end_in_csv_format() {
        assert_eq!(data_end(b"a\n\\.\n", true).unwrap(), Some(2));
        assert_eq!(data_end(b"a\n\\.\nb\n", true).unwrap(), Some(2));
        assert_eq!(data_end(b"a\r\n\\.\r\nb\n", true).unwrap(), Some(3));
        assert_eq!(data_end(b"a\n\\.x\nb\n", true).unwrap(), None);
        assert_eq!(data_end(b" \\.\nb\n", true).unwrap(), None);
        assert_eq!(data_end(b"\"a\n\\.\nb\"\nc\n", true).unwrap(), None);
        assert_eq!(data_end(b"\"a\n\"\n\\.\n", true).unwrap(), Some(5));
        assert_eq!(data_end(b"1,x\n2,y\n", true).unwrap(), None);
    }

    /// Each of these is Postgres 16's answer.
    #[test]
    fn csv_is_read_as_postgres_reads_it() {
        // (a field without a quote that is the NULL text is NULL; one in quotes never is)
        assert_eq!(csv("", "a\n\n\"\"\n \n"), sv(&[Some("a"), None, Some(""), Some(" ")]));
        assert_eq!(csv("NULL 'x'", "x\n\"x\"\nxx\n\n"), sv(&[None, Some("x"), Some("xx"), Some("")]));
        assert_eq!(csv("NULL 'x' FORCE NULL s", "x\n\"x\"\ny\n"), sv(&[None, None, Some("y")]));
        assert_eq!(csv("FORCE NOT NULL s", "\n\"\"\na\n"), sv(&[Some(""), Some(""), Some("a")]));
        // (quotes hold a delimiter and a line's end, doubled are one, and open and close anywhere in a field)
        assert_eq!(csv("", "\"a,b\"\n\"a\nb\"\n\"a\"\"b\"\n\"\"\"\"\na\"b,c\"d\n\"a\"b\"c\"\n"), sv(&[Some("a,b"), Some("a\nb"), Some("a\"b"), Some("\""), Some("ab,cd"), Some("abc")]));
        // (an escape of its own is one before a quote or itself, within quotes)
        assert_eq!(csv(r"ESCAPE '\'", "\"a\\\"b\"\n\"a\\\\\"\n\"a\\nb\"\na\\b\n"), sv(&[Some("a\"b"), Some("a\\"), Some("a\\nb"), Some("a\\b")]));
        assert_eq!(csv("QUOTE ''''", "'a,b'\n'it''s'\n\"a\"\n"), sv(&[Some("a,b"), Some("it's"), Some("\"a\"")]));
        assert_eq!(csv("DELIMITER ';'", "a,b\n\"a;b\"\né\"ü;\"\n"), sv(&[Some("a,b"), Some("a;b"), Some("éü;")]));
        // (a line ends at any of the three, the last at the data's end too)
        assert_eq!(csv("", "a\r\n\r\nb"), sv(&[Some("a"), None, Some("b")]));
        assert_eq!(csv("", "a\r\"b\rc\"\r\r"), sv(&[Some("a"), Some("b\rc"), None]));
        let two = read("CSV", "1,\n,\"\"\n", &names()).expect("two columns");
        assert_eq!(two, [sv(&[Some("1"), None]), sv(&[None, Some("")])]);
    }

    #[test]
    fn a_csv_line_that_is_none_is_22p04() {
        let refusal = |text: &str| read("CSV", text, &names()).expect_err("refused");
        for (text, words) in [
            ("1\n", "missing data for column \"s\""),
            ("\n", "missing data for column \"s\""),
            ("1,2,\n", "extra data after last expected column"),
            ("1,\"a\n2,b\n", "unterminated CSV quoted field"),
            ("1,\"a\"\"\n", "unterminated CSV quoted field"),
            ("1,a\n2,b\r3,c\n", "unquoted carriage return found in data"),
            ("1,a\r2,b\n3,c\r", "unquoted newline found in data"),
        ] {
            assert_eq!(refusal(text), ("22P04", words.to_string()), "{text:?}");
        }
    }

    /// A refused line is named by its number in all the data, and shown up to its end or its hundredth byte.
    #[test]
    fn a_refused_lines_context() {
        let context = |with: &str, text: &str, before: usize| chunk(text, &how(with)).columns(&names()).map(|_| ()).expect_err("refused").context("vv", before);
        assert_eq!(context("CSV", "1,a\n2\n3,b\n", 0), "COPY vv, line 2: \"2\"");
        assert_eq!(context("CSV HEADER", "id,s\n1,\"a\nb\"\n2\r\n", 10), "COPY vv, line 14: \"2\"");
        assert_eq!(context("", "1\ta\n2\n", 0), "COPY vv, line 2: \"2\"");
        assert_eq!(context("CSV", &"é".repeat(60), 0), format!("COPY vv, line 1: \"{}...\"", "é".repeat(50)));
        // (a CSV line is all of it, newlines in quotes too, and its number that of the line it ends on; in text format an
        // escaped newline is no line's end: Postgres 16's answers)
        assert_eq!(context("CSV", "1,a\n2,\"x\ny\",z\n", 0), "COPY vv, line 3: \"2,\"x\ny\",z\"");
        assert_eq!(context("CSV", "1,a\n2,\"b\n3,c\n", 0), "COPY vv, line 4: \"2,\"b\n3,c\n\"");
        assert_eq!(context("CSV", "1,a\r2,\"x\ry\",z\r", 0), "COPY vv, line 3: \"2,\"x\ry\",z\"");
        assert_eq!(context("", "1\ta\\\nb\n2\n", 0), "COPY vv, line 2: \"2\"");
        assert_eq!(context("", "1\ta\n2\\\nb\n", 3), "COPY vv, line 5: \"2\\\nb\"");
        // (what a later chunk's lines are counted from)
        let lines = |with: &str, text: &str, rows: usize| chunk(text, &how(with)).lines(rows);
        assert_eq!((lines("CSV", "1,a\n2,\"x\ny\"\n", 2), lines("HEADER", "id\ts\n1\ta\\\nb\n", 1)), (3, 2));
    }

    /// A value that isn't its column's is named by its column and its line, the first in the data's order: Postgres 16's answers.
    #[test]
    fn a_misread_values_context() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Date32, true)]));
        let names = ["a".to_string(), "b".to_string()];
        let misread = |with: &str, text: &str| {
            let how = how(with);
            let data = chunk(text, &how);
            let columns = data.columns(&names).map_err(|r| r.error).expect("columns");
            let one = |c: usize, values: ArrayRef| typed(&[values], &Arc::new(schema.project(&[c])?)).map(|_| ());
            data.misread(&columns, &names, one).map(|r| (r.error.to_string(), r.context("vv", 0)))
        };
        let integer = |value: &str, context: &str| Some((format!("invalid input syntax for type integer: \"{value}\""), context.to_string()));
        assert_eq!(misread("CSV", "1,2024-01-01\nz,2024-01-02\ny,\n"), integer("z", "COPY vv, line 2, column a: \"z\""));
        assert_eq!(misread("CSV HEADER", "a,b\n\"1\",\n\"x\n\",\n"), integer("x\n", "COPY vv, line 4, column a: \"x\n\""));
        assert_eq!(misread("HEADER", "a\tb\n1\t\\N\nz\t\\N\n"), integer("z", "COPY vv, line 3, column a: \"z\""));
        // (the row before the column: b's in line 2, though a is read first)
        let found = misread("CSV", "1,2024-01-01\n2,b\n3,\nz,\n").expect("found");
        assert_eq!(found.1, "COPY vv, line 2, column b: \"b\"");
        assert_eq!(misread("CSV", "1,2024-01-01\n"), None);
        for bad in 0..9 {
            let rows: Vec<&str> = (0..9).map(|i| if i >= bad { "z," } else { "1," }).collect();
            assert_eq!(misread("CSV", &rows.join("\n")).expect("found").1, format!("COPY vv, line {}, column a: \"z\"", bad + 1));
        }
    }

    /// A binary COPY's data is Postgres 16's, and refused in its words: its header, and each row's count and sizes.
    #[test]
    fn a_binary_copys_header_and_rows() {
        let named = |bytes: &[&[u8]]| header(&bytes.concat()).map_err(|e| (crate::codes::of(&e), e.to_string()));
        let (none, two) = (0_i32.to_be_bytes(), 2_i32.to_be_bytes());
        assert_eq!(named(&[SIGNATURE, &none, &none, b"rows"]), Ok(19));
        assert_eq!(named(&[SIGNATURE, &1_i32.to_be_bytes(), &two, b"exrows"]), Ok(21)); // (a flag below the 16th may be passed over)
        let invalid = |words: &str| -> Result<usize, (&'static str, String)> { Err(("22P04", words.to_string())) };
        for (data, words) in [
            (vec![], "COPY file signature not recognized"),
            (vec![&b"1\tx\n2\ty\n3\tz\n4\tw\n"[..]], "COPY file signature not recognized"),
            (vec![SIGNATURE], "invalid COPY file header (missing flags)"),
            (vec![SIGNATURE, &[0, 1, 0, 0], &none], "invalid COPY file header (WITH OIDS)"),
            (vec![SIGNATURE, &[0x80, 0, 0, 0], &none], "unrecognized critical flags in COPY file header"),
            (vec![SIGNATURE, &none], "invalid COPY file header (missing length)"),
            (vec![SIGNATURE, &none, &[0xff; 4]], "invalid COPY file header (missing length)"),
            (vec![SIGNATURE, &none, &two, b"x"], "invalid COPY file header (wrong length)"),
        ] {
            assert_eq!(named(&data), invalid(words), "{data:?}");
        }

        let row = |id: i32, s: Option<&[u8]>| {
            let s = s.map_or((-1_i32).to_be_bytes().to_vec(), |s| [&(s.len() as i32).to_be_bytes()[..], s].concat());
            [&[0, 2, 0, 0, 0, 4][..], &id.to_be_bytes(), &s].concat()
        };
        let (one, null, end) = (row(1, Some(b"a")), row(-2, None), [0xff_u8, 0xff]);
        let read = |data: &[u8]| {
            let said = tuples(data, &names(), |c, raw| Ok(match c {
                0 => i32::from_be_bytes(raw.try_into()?).to_string(),
                _ => String::from_utf8(raw.to_vec())?,
            }));
            said.map(|(columns, ended)| (columns.iter().map(|c| c.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect::<Vec<_>>()).collect::<Vec<_>>(), ended))
                .map_err(|r| (crate::codes::of(&r.error), r.error.to_string(), r.context("vv", 0)))
        };
        let both = vec![sv(&[Some("1"), Some("-2")]), sv(&[Some("a"), None])];
        assert_eq!(read(&[&one[..], &null, &end].concat()), Ok((both.clone(), true)));
        assert_eq!(read(&[&one[..], &null].concat()), Ok((both, false))); // (Postgres takes data with no end marker)
        assert_eq!(read(&end), Ok((vec![vec![], vec![]], true)));
        for (data, words, context) in [
            ([&one[..], &[0, 1], &one[2..]].concat(), "row field count is 1, expected 2", "COPY vv, line 2"),
            (vec![0xff, 0xfe], "row field count is -2, expected 2", "COPY vv, line 1"),
            ([&one[..], &end, b"x"].concat(), "received copy data after EOF marker", "COPY vv, line 2"),
            (one[..one.len() - 1].to_vec(), "unexpected EOF in COPY data", "COPY vv, line 1, column s"),
            (vec![0, 2, 0, 0], "unexpected EOF in COPY data", "COPY vv, line 1, column id"),
            ([&[0, 2][..], &[0xff, 0xff, 0xff, 0xfe]].concat(), "invalid field size", "COPY vv, line 1, column id"),
        ] {
            assert_eq!(read(&data), Err(("22P04", words.to_string(), context.to_string())), "{data:?}");
        }

        // (cut anywhere, the whole rows before the cut are taken, and what no row starts with takes the rest)
        let rows = [&one[..], &null].concat();
        for cut in 0..=rows.len() {
            let whole = [0, one.len(), rows.len()].into_iter().filter(|end| *end <= cut).max();
            assert_eq!(Some(tuples_end(&rows[..cut])), whole, "{cut}");
        }
        for rest in [&[0xff, 0xff][..], b"\xff\xffmore", &[0, 1, 0xff, 0xff, 0xff, 0xfe, 9]] {
            let data = [&one[..], rest].concat();
            assert_eq!(tuples_end(&data), data.len(), "{rest:?}");
        }
    }

    #[test]
    fn a_header_is_read_past_or_matched() {
        let header = |with: &str, text: &str| read(with, text, &names()).map(|c| c[0].clone());
        assert_eq!(header("CSV HEADER", "any,thing\n1,a\n"), Ok(sv(&[Some("1")])));
        assert_eq!(header("(HEADER)", "any\tthing\n1\ta\n"), Ok(sv(&[Some("1")])));
        assert_eq!(header("(FORMAT csv, HEADER match)", "id,\"s\"\n1,a\n"), Ok(sv(&[Some("1")])));
        assert_eq!(header("(HEADER match)", "id\ts\n1\ta\n"), Ok(sv(&[Some("1")])));
        let wrong = |text: &str| header("(FORMAT csv, HEADER match)", text).expect_err("refused");
        assert_eq!(wrong("id\n"), ("22P04", "wrong number of fields in header line: got 1, expected 2".to_string()));
        assert_eq!(wrong(""), ("22P04", "wrong number of fields in header line: got 1, expected 2".to_string())); // (no data has no header)
        assert_eq!(wrong("id,\"s\n1,a\n"), ("22P04", "unterminated CSV quoted field".to_string()));
        assert_eq!(header("CSV HEADER", "id,\"s\n1,a\n"), Ok(vec![])); // (one that needn't match isn't read: its open quote holds the rest)
        assert_eq!(wrong("id,S\n"), ("22P04", "column name mismatch in header line field 2: got \"S\", expected \"s\"".to_string()));
        assert_eq!(wrong("id,\n"), ("22P04", "column name mismatch in header line field 2: got null value (\"\"), expected \"s\"".to_string()));
        // (only the data's first line is one)
        let later = Chunk { first: false, ..chunk("1,a\n", &how("CSV HEADER")) }.columns(&names()).map_err(|r| r.error).expect("a later chunk");
        assert_eq!(later[0].len(), 1);
    }

    /// Postgres's old spelling of the options says what the new one does.
    #[test]
    fn a_copys_options_in_either_spelling() {
        for (new, old, to) in [
            ("", "", false),
            ("(FORMAT csv, HEADER, DELIMITER ';', NULL 'x', QUOTE '''', ESCAPE '\\')", "WITH CSV HEADER DELIMITER AS ';' NULL 'x' QUOTE '''' ESCAPE AS '\\'", false),
            ("WITH (FORMAT 'csv', FORCE_NOT_NULL (A, \"B\"), FORCE_NULL (c))", "DELIMITER ',' CSV FORCE NOT NULL a, \"B\" FORCE NULL c;", false),
            ("(FORMAT csv, FORCE_QUOTE *, HEADER 1)", "CSV HEADER FORCE QUOTE *", true),
            ("(FORMAT csv, FORCE_QUOTE (a), HEADER ON, FREEZE off)", "FREEZE CSV HEADER FORCE QUOTE a", true),
            ("(FORMAT binary)", "BINARY", true),
            ("(FORMAT binary)", "BINARY", false),
            ("(ENCODING 'UTF-8', HEADER false, DELIMITER E'\\x01')", "ENCODING 'utf8' DELIMITER E'\\x01'", false),
        ] {
            assert_eq!(options_of(new, to).expect(new), options_of(old, to).expect(old), "{new}");
        }
        assert_eq!(how("(FORMAT CSV, FORCE_NOT_NULL (A, \"B\"))").force_not_null, ["a", "B"]);
        let csv = how("CSV QUOTE '|'");
        assert_eq!((csv.quote, csv.escape, csv.delimiter, csv.null.as_str()), (b'|', b'|', b',', ""));
    }

    /// No option is dropped in silence: each is done or refused, with Postgres 16's SQLSTATE where Postgres refuses it.
    #[test]
    fn a_copys_options_refused() {
        for (with, to, code, words) in [
            ("(FORMAT nope)", false, "22023", "COPY format \"nope\" not recognized"),
            ("(FORMAT)", false, "42601", "format requires a parameter"),
            ("(FORMAT csv, FORMAT csv)", false, "42601", "conflicting or redundant options"),
            ("(NOPE 1)", false, "42601", "option \"nope\" not recognized"),
            ("(HEADER maybe)", false, "42601", "header requires a Boolean value or \"match\""),
            ("(FREEZE maybe)", false, "42601", "freeze requires a Boolean value"),
            ("(FORMAT csv, FORCE_NULL 'a')", false, "22023", "argument to option \"force_null\" must be a list of column names"),
            ("(DELIMITER 'é')", false, "0A000", "COPY delimiter must be a single one-byte character"),
            ("CSV QUOTE 'ab'", false, "0A000", "COPY quote must be a single one-byte character"),
            ("CSV ESCAPE ''", false, "0A000", "COPY escape must be a single one-byte character"),
            ("(DELIMITER 'a')", false, "22023", "COPY delimiter cannot be \"a\""),
            ("CSV DELIMITER E'\\n'", false, "22023", "COPY delimiter cannot be newline or carriage return"),
            ("CSV DELIMITER '\"'", false, "22023", "COPY delimiter and quote must be different"),
            ("NULL E'a\\n'", false, "22023", "COPY null representation cannot use newline or carriage return"),
            ("CSV NULL 'a,b'", false, "0A000", "COPY delimiter must not appear in the NULL specification"),
            ("CSV NULL '\"'", false, "0A000", "CSV quote character must not appear in the NULL specification"),
            ("(QUOTE '|')", false, "0A000", "COPY quote available only in CSV mode"),
            ("(ESCAPE '|')", false, "0A000", "COPY escape available only in CSV mode"),
            ("(FORCE_QUOTE *)", true, "0A000", "COPY force quote available only in CSV mode"),
            ("(FORCE_NULL (a))", false, "0A000", "COPY force null available only in CSV mode"),
            ("CSV FORCE QUOTE *", false, "0A000", "COPY force quote only available using COPY TO"),
            ("CSV FORCE NOT NULL a", true, "0A000", "COPY force not null only available using COPY FROM"),
            ("CSV FORCE NULL a", true, "0A000", "COPY force null only available using COPY FROM"),
            ("(HEADER match)", true, "0A000", "cannot use \"match\" with HEADER in COPY TO"),
            ("BINARY DELIMITER ','", true, "42601", "cannot specify DELIMITER in BINARY mode"),
            ("(FORMAT binary, HEADER)", true, "0A000", "cannot specify HEADER in BINARY mode"),
            ("(FORMAT binary, NULL '')", false, "42601", "cannot specify NULL in BINARY mode"),
            ("(DEFAULT 'd')", true, "0A000", "COPY DEFAULT only available using COPY FROM"),
            ("CSV FORCE a", false, "42601", "syntax error at or near \"a\""),
            ("CSV nope", false, "42601", "syntax error at or near \"nope\""),
            ("(FORMAT csv) HEADER", false, "42601", "syntax error at or near \"HEADER\""),
            // (what Postgres does and this doesn't, by its name)
            ("(DEFAULT 'd')", false, "0A000", "DEFAULT option isn't taken yet"),
            ("(ENCODING 'latin1')", false, "0A000", "ENCODING 'latin1' isn't taken"),
            ("CSV WHERE a > 1", false, "0A000", "WHERE isn't taken"),
        ] {
            let e = options_of(with, to).expect_err(with);
            assert_eq!((crate::codes::of(&e), e.to_string().contains(words)), (code, true), "{with}: {e}");
        }
        let forced = how("CSV FORCE NULL b");
        assert!(forced.names(&["a".into(), "b".into()]).is_ok());
        let e = forced.names(&["a".into()]).expect_err("b isn't copied");
        assert_eq!((crate::codes::of(&e), e.to_string()), ("42P10", "FORCE_NULL column \"b\" not referenced by COPY".to_string()));
    }

    /// A line as COPY TO writes it is Postgres 16's, and read back is what it was.
    #[test]
    fn a_line_written_as_postgres_writes_it() {
        let line = |with: &str, values: &[Option<&str>]| {
            let (how, mut line) = (options_of(with, true).expect(with).1, bytes::BytesMut::new());
            for (i, v) in values.iter().enumerate() {
                how.write(&mut line, (i, values.len()), v.map(str::as_bytes), how.quotes(&names()[i]));
            }
            String::from_utf8(line.to_vec()).expect("text")
        };
        for (with, values, want) in [
            ("CSV", [Some(""), None], "\"\",\n"),
            ("CSV", [Some("a,b"), Some("a\"b")], "\"a,b\",\"a\"\"b\"\n"),
            ("CSV", [Some("a\nb"), Some("a\rb")], "\"a\nb\",\"a\rb\"\n"),
            ("CSV", [Some("\\."), Some(" é")], "\\., é\n"),
            ("CSV NULL 'NA'", [Some("NA"), None], "\"NA\",NA\n"),
            ("CSV NULL 'NA'", [Some("BANANA"), Some("")], "BANANA,\n"),
            ("CSV FORCE QUOTE *", [Some("a"), None], "\"a\",\n"),
            ("CSV FORCE QUOTE s", [Some("a"), Some("b")], "a,\"b\"\n"),
            ("CSV ESCAPE '\\'", [Some("a\"b"), Some("a\\,")], "\"a\\\"b\",\"a\\\\,\"\n"),
            ("CSV QUOTE '''' DELIMITER ';'", [Some("a;b"), Some("it's")], "'a;b';'it''s'\n"),
            ("", [Some("a\tb\nc\rd\\e"), None], "a\\tb\\nc\\rd\\\\e\t\\N\n"),
            ("", [Some("\u{8}\u{b}\u{c}"), Some("")], "\\b\\v\\f\t\n"),
            ("DELIMITER '|' NULL ''", [Some("a|b"), None], "a\\|b|\n"),
        ] {
            assert_eq!(line(with, &values), want, "{with}");
            if !with.contains("QUOTE *") && !with.contains("QUOTE s") {
                let back = read(with, want, &names()).expect(with);
                assert_eq!(back, values.map(|v| sv(&[v])), "{with}: {want:?}");
            }
        }
        assert_eq!(line("CSV", &[Some("\\.")]), "\"\\.\"\n"); // (alone on its line it would end the data)
    }

    /// The rows' ends follow the COPY's own quote and escape, however the data are cut into frames.
    #[test]
    fn csv_rows_end_by_the_copys_quote_and_escape() {
        for (with, data, end) in [
            ("CSV QUOTE ''''", "1,'a\nb'\n2,\"\n3,'x\n", 12),
            (r"CSV ESCAPE '\'", "\"a\\\"\nb\"\nc\\\n\"d\\\\\"\n\"e\\\"\n", 17),
            (r"CSV ESCAPE '\'", "\"a\\nb\"\n\"c", 7),
        ] {
            assert_eq!(RowEnds::of(&how(with)).end(data.as_bytes(), true), end, "{with} {data:?}");
            for split in 1..data.len() {
                let mut ends = RowEnds::of(&how(with));
                ends.end(&data.as_bytes()[..split], true);
                assert_eq!(ends.end(data.as_bytes(), true), end, "{with} split at {split}");
            }
        }
        assert_eq!(super::data_end(b"'a\n\\.\n'\n\\.\n", &how("CSV QUOTE ''''"), Some(false)).expect("read"), Some(8));
    }

    #[test]
    fn csv_rows_end_counts_quotes_from_the_end() {
        assert_eq!(scan(b"\"a\nb\"\nc\n\"x\n", true), 8);
        assert_eq!(scan(b"a\n\"b\nc\n", true), 2);
        assert_eq!(scan(b"a\n\"b\nc\"\n", true), 8);
    }

    #[test]
    fn crlf_line_ends_and_the_end_marker() {
        let got = columns("1\tx\r\n2\ty\r\n", b'\t');
        assert_eq!(got[0], sv(&[Some("1"), Some("2")]));
        assert_eq!(got[1], sv(&[Some("x"), Some("y")]));
        let data = b"1\ta\n\\.\n2\tb\n";
        let end = data_end(data, false).expect("marker").expect("found");
        assert_eq!(columns(std::str::from_utf8(&data[..end]).unwrap(), b'\t')[0], sv(&[Some("1")]));
    }

    /// A TIMESTAMPTZ's text with no zone is read in the time zone of the session that sends it, as Postgres 16 reads it.
    #[tokio::test]
    async fn a_time_with_no_zone_is_read_in_the_sessions() {
        use datafusion::arrow::datatypes::{TimeUnit, TimestampMicrosecondType};
        let instants = || {
            let sent: ArrayRef = Arc::new(StringArray::from(vec!["2024-03-01 00:00:00", "2024-03-01 00:00:00Z"]));
            let b = typed(&[sent], &one("tz", DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())))).expect("instants");
            b.column(0).as_primitive::<TimestampMicrosecondType>().values().iter().map(|us| us / 1_000_000).collect::<Vec<_>>()
        };
        assert_eq!(crate::set::in_zone(Some("Asia/Karachi".into()), async { instants() }).await, [1709233200, 1709251200]);
        assert_eq!(instants(), [1709251200, 1709251200], "a session in UTC's");
    }

    #[test]
    fn an_out_of_range_number_is_22003_and_other_text_is_22p02() {
        let text = |xs: &[Option<&str>]| -> ArrayRef { Arc::new(StringArray::from(xs.to_vec())) };
        let refusal = |xs: &[Option<&str>], t: DataType| {
            let e = typed(&[text(xs)], &one("n", t)).expect_err("refused");
            (crate::codes::of(&e), e.to_string())
        };
        assert_eq!(refusal(&[Some("1"), Some("99999999999")], DataType::Int32), ("22003", "value \"99999999999\" is out of range for type integer".to_string()));
        assert_eq!(refusal(&[Some("40000")], DataType::Int16).0, "22003");
        assert_eq!(refusal(&[Some("-40000")], DataType::Int16), ("22003", "value \"-40000\" is out of range for type smallint".to_string()));
        assert_eq!(refusal(&[Some("99999999999999999999")], DataType::Int64), ("22003", "value \"99999999999999999999\" is out of range for type bigint".to_string()));
        assert_eq!(refusal(&[Some("12345")], DataType::Decimal128(3, 1)), ("22003", "numeric field overflow".to_string()));
        assert_eq!(refusal(&[Some("abc")], DataType::Int32), ("22P02", "invalid input syntax for type integer: \"abc\"".to_string()));
        assert_eq!(refusal(&[Some("99999999999"), Some("abc")], DataType::Int32).0, "22003", "the first refused text decides");
        assert_eq!(refusal(&[Some("abc"), Some("99999999999")], DataType::Int32).0, "22P02");
        assert!(typed(&[text(&[Some("1.2")])], &one("n", DataType::Decimal128(3, 1))).is_ok());
        match typed(&[text(&[Some(" 12 ")])], &one("n", DataType::Int32)) {
            Ok(b) => assert_eq!(b.column(0).as_primitive::<datafusion::arrow::datatypes::Int32Type>().value(0), 12),
            Err(e) => assert_eq!(crate::codes::of(&e), "22P02"),
        }
    }

    #[test]
    fn refusals_carry_postgres_codes_and_words() {
        assert_eq!(refused("1\n", b'\t'), ("22P04", "missing data for column \"s\"".to_string()));
        assert_eq!(refused("1\t2\t3\n", b'\t'), ("22P04", "extra data after last expected column".to_string()));
        assert_eq!(refused(r"1	\x80
", b'\t'), ("22021", "invalid byte sequence for encoding \"UTF8\": 0x80".to_string()));
        assert_eq!(refused(r"1	\000
", b'\t'), ("22021", "invalid byte sequence for encoding \"UTF8\": 0x00".to_string()));
    }

    #[test]
    fn checked_utf8_refuses_what_postgres_refuses() {
        let e = pg_bytea::checked_utf8(b"1\t\xc3(").unwrap_err();
        assert_eq!((e.code, e.message.as_str()), ("22021", "invalid byte sequence for encoding \"UTF8\": 0xc3 0x28"));
        assert_eq!(pg_bytea::checked_utf8("é".as_bytes()).unwrap(), "é");
    }

    #[test]
    fn typed_reads_bytea_text_and_refuses_what_it_cannot_read() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some(r"\x01ff"), Some("abc"), None]));
        let b = typed(&[text], &one("v", DataType::Binary)).expect("bytea");
        assert_eq!(b.column(0).as_binary::<i32>().iter().collect::<Vec<_>>(), vec![Some(&[1u8, 255][..]), Some(&b"abc"[..]), None]);
        let bad: ArrayRef = Arc::new(StringArray::from(vec![Some(r"ab\c")]));
        let e = typed(&[bad], &one("v", DataType::Binary)).expect_err("ab\\c");
        assert_eq!(crate::codes::of(&e), "22P02");
    }

    #[test]
    fn typed_casts_numbers_and_booleans_and_refuses_the_rest() {
        let text = |xs: &[Option<&str>]| -> ArrayRef { Arc::new(StringArray::from(xs.to_vec())) };
        let b = typed(&[text(&[Some("12")])], &one("n", DataType::Int32)).expect("int");
        assert_eq!(b.column(0).as_primitive::<datafusion::arrow::datatypes::Int32Type>().value(0), 12);
        let e = typed(&[text(&[Some("x")])], &one("n", DataType::Int32)).expect_err("x");
        assert_eq!(crate::codes::of(&e), "22P02");
        let b = typed(&[text(&[Some("t")])], &one("b", DataType::Boolean)).expect("bool");
        assert!(b.column(0).as_boolean().value(0));
    }

    #[test]
    fn a_column_already_of_its_type_is_kept_as_it_is() {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let b = typed(&[column.clone()], &one("n", DataType::Int64)).expect("kept");
        assert!(Arc::ptr_eq(b.column(0), &column));
    }
}
