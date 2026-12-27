//! JSON files read a row a line. Arrow's reader takes a row from each line, so a file of objects over several lines, or of one
//! list of objects (`[{…}, {…}]`), is first written here with each object on a line of its own. Only the brackets that open and
//! close an object, and the strings they hold, are followed: no value is parsed into a tree, and the reader still checks the
//! text of each object.
use bytes::Bytes;
use datafusion::error::DataFusionError;
use futures::stream::BoxStream;
use futures::StreamExt;

/// The bytes of a byte-order mark, which a file may start with.
const BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];

/// Where the reader is, outside an object.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    /// Before the first value: `bom` bytes of a mark are seen (all three once the file is past it).
    Start { bom: usize },
    /// Objects one after another, with no list around them.
    Lines,
    /// Inside a list's `[ … ]`: what comes next is `Gap`'s.
    List(Gap),
    /// After the list's `]`: only white space.
    Ended,
}

/// What a list takes next: an object or `]` after `[`, a comma or `]` after an object, an object after a comma.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Gap {
    Open,
    Object,
    Comma,
}

/// JSON text pushed in pieces of any size, and what it writes of each object: a line of its own.
#[derive(Debug)]
pub struct Rows {
    mode: Mode,
    /// The `{` and `[` still open in the object being read: 0 between objects.
    depth: usize,
    in_string: bool,
    /// The byte before was a backslash in a string, so this one is part of an escape.
    escaped: bool,
    /// Where the object being read starts in what is written.
    began: usize,
}

impl Rows {
    pub fn new() -> Rows { Rows { mode: Mode::Start { bom: 0 }, depth: 0, in_string: false, escaped: false, began: 0 } }

    /// The next piece of the text. Each object it ends is written to `out` on a line of its own. A line's end outside a string
    /// is a space, so `{"a": 1⏎2}` is `{"a": 1 2}` and the reader refuses it, where `12` would be read. Refused text is named.
    pub fn push(&mut self, bytes: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
        let mut at = 0;
        while at < bytes.len() {
            if self.depth > 0 {
                at = self.inside(bytes, at, out);
            } else {
                self.outside(bytes[at], out)?;
                at += 1;
            }
        }
        Ok(())
    }

    /// The end of the file: no object or list may be left open.
    pub fn finish(&self) -> Result<(), String> {
        match self.mode {
            _ if self.depth > 0 => Err("the JSON ends inside an object: its { or [ is never closed".to_string()),
            Mode::List(_) => Err("the JSON ends inside its list: the ] that closes it is missing".to_string()),
            Mode::Start { bom: 1 | 2 } => Err("the JSON starts with part of a byte-order mark".to_string()),
            _ => Ok(()),
        }
    }

    /// The bytes of an object from `at` on, copied to `out` in runs. The bracket that closes the object ends it, with a line's end
    /// after it. Returns where the bytes it used end.
    fn inside(&mut self, bytes: &[u8], at: usize, out: &mut Vec<u8>) -> usize {
        let mut run = at; // (the first byte not yet written)
        let mut i = at;
        while i < bytes.len() {
            // (a block's marks at once; one with a backslash, or behind one, a byte at a time, as is what is less than a block)
            let block = bytes[i..].first_chunk::<BLOCK>().filter(|_| !self.escaped).map(marks).filter(|m| !m.escapes);
            let Some(m) = block else {
                for &b in &bytes[i..(i + BLOCK).min(bytes.len())] {
                    i += 1;
                    if self.in_string {
                        self.string_byte(b);
                    } else if b == b'"' {
                        self.in_string = true;
                    } else if self.bracket(b, bytes, &mut run, i, out) {
                        return i;
                    }
                }
                continue;
            };
            let strings = m.strings(self.in_string);
            let mut left = m.others & !strings;
            while left != 0 {
                let at = i + left.trailing_zeros() as usize;
                left &= left - 1;
                if self.bracket(bytes[at], bytes, &mut run, at + 1, out) {
                    self.in_string = false;
                    return at + 1;
                }
            }
            self.in_string = strings >> (BLOCK - 1) == 1;
            i += BLOCK;
        }
        out.extend_from_slice(&bytes[run..]);
        i
    }

    /// `b`, the byte before `end` and outside any string: a bracket, a line's end, or nothing of note. True where it closes the object,
    /// whose bytes from `run` on are written then.
    #[inline(always)]
    fn bracket(&mut self, b: u8, bytes: &[u8], run: &mut usize, end: usize, out: &mut Vec<u8>) -> bool {
        match b {
            b'{' | b'[' => self.depth += 1,
            b'}' | b']' => {
                self.depth -= 1;
                if self.depth == 0 {
                    out.extend_from_slice(&bytes[*run..end]);
                    out.push(b'\n');
                    self.close_object();
                    return true;
                }
            }
            b'\n' | b'\r' => {
                out.extend_from_slice(&bytes[*run..end - 1]);
                out.push(b' ');
                *run = end;
            }
            _ => {}
        }
        false
    }

    /// A byte in a string. A quote ends the string, unless a backslash before it escapes it.
    fn string_byte(&mut self, b: u8) {
        if self.escaped {
            self.escaped = false;
        } else if b == b'\\' {
            self.escaped = true;
        } else if b == b'"' {
            self.in_string = false;
        }
    }

    /// An object closed: in a list, a comma or the `]` comes next.
    fn close_object(&mut self) {
        if matches!(self.mode, Mode::List(_)) {
            self.mode = Mode::List(Gap::Object);
        }
    }

    /// An object starts: its `{` is written, and the bytes after it are the object's.
    fn open(&mut self, out: &mut Vec<u8>) {
        self.depth = 1;
        self.began = out.len();
        out.push(b'{');
    }

    /// How much of the `written` bytes are whole objects. The caller takes those away, and leaves the one being read.
    fn ended(&mut self, written: usize) -> usize { if self.depth == 0 { written } else { std::mem::replace(&mut self.began, 0) } }

    /// A byte outside any object: white space, the start of an object, or what the list or the text around it allows. Refused
    /// as its words say.
    fn outside(&mut self, b: u8, out: &mut Vec<u8>) -> Result<(), String> {
        if let Mode::Start { bom } = self.mode {
            return self.start(b, bom, out);
        }
        if is_space(b) {
            return Ok(());
        }
        match (self.mode, b) {
            (Mode::Ended, _) => Err(format!("text after the list's ]: found {}", found(b))),
            (Mode::Lines | Mode::List(Gap::Open | Gap::Comma), b'{') => Ok(self.open(out)),
            (Mode::List(Gap::Object), b'{') => Err(format!("a list's objects need a comma between them: found {}", found(b))),
            (Mode::List(Gap::Object), b',') => {
                self.mode = Mode::List(Gap::Comma);
                Ok(())
            }
            (Mode::List(Gap::Open | Gap::Object), b']') => {
                self.mode = Mode::Ended;
                Ok(())
            }
            (Mode::List(Gap::Comma), b']') => Err("a comma with no object after it, before the ]".to_string()),
            (Mode::List(Gap::Open | Gap::Comma), b',') => Err(format!("a comma with no object before it: found {}", found(b))),
            (Mode::List(Gap::Open | Gap::Comma), _) => Err(format!("a list holds objects, {{…}}: found {}", found(b))),
            (Mode::List(Gap::Object), _) => Err(format!("after an object comes a comma or the list's ]: found {}", found(b))),
            _ => Err(format!("text between objects: found {}, and a list of objects goes in [ ]", found(b))),
        }
    }

    /// The file's first bytes: a byte-order mark is skipped (a second one is not), white space is too, and the first value says
    /// whether the file is a list.
    fn start(&mut self, b: u8, bom: usize, out: &mut Vec<u8>) -> Result<(), String> {
        if BOM.get(bom) == Some(&b) {
            self.mode = Mode::Start { bom: bom + 1 };
            return Ok(());
        }
        if bom == 1 || bom == 2 {
            return Err("the JSON starts with part of a byte-order mark".to_string());
        }
        self.mode = Mode::Start { bom: BOM.len() }; // (past the mark: no later one is skipped)
        if is_space(b) {
            return Ok(());
        }
        match b {
            b'[' => {
                self.mode = Mode::List(Gap::Open);
                Ok(())
            }
            b'{' => {
                self.mode = Mode::Lines;
                self.open(out);
                Ok(())
            }
            _ => Err(format!("a row is an object, {{…}}, or a list of them ([…]): found {}", found(b))),
        }
    }
}

/// The bytes looked at together.
const BLOCK: usize = 64;

/// Which bytes of a block say how its objects lie, the first in the lowest bit.
#[derive(Debug, PartialEq)]
struct Marks {
    quotes: u64,
    /// Brackets that open or close, and line ends.
    others: u64,
    /// It has a backslash.
    escapes: bool,
}

impl Marks {
    /// The bytes from each quote that opens a string to the one before its close, of a block that starts inside one or not.
    fn strings(&self, inside: bool) -> u64 {
        let strings = [1, 2, 4, 8, 16, 32].iter().fold(self.quotes, |m, by| m ^ m << by);
        if inside { !strings } else { strings }
    }
}

/// A block's marks. (Plain loops over arrays, with nothing between their steps: the compiler makes them compare sixteen bytes at once.
/// `array::map` with a closure is a call a byte where the closure lands in another of the crate's code units.)
#[inline(always)]
fn marks(block: &[u8; BLOCK]) -> Marks {
    let (mut quotes, mut others, mut escapes) = ([0; BLOCK], [0; BLOCK], 0);
    for i in 0..BLOCK {
        let b = block[i];
        quotes[i] = u8::from(b == b'"');
        escapes |= u8::from(b == b'\\');
        // (`[` is `{` but for 0x20, and `]` is `}`)
        others[i] = u8::from(b | 0x20 == b'{') | u8::from(b | 0x20 == b'}') | u8::from(b == b'\n') | u8::from(b == b'\r');
    }
    Marks { quotes: bits(&quotes), others: bits(&others), escapes: escapes != 0 }
}

/// A bit for each byte, which is 0 or 1, the first the lowest: eight of them come side by side by one multiplication.
#[inline(always)]
fn bits(is: &[u8; BLOCK]) -> u64 {
    let mut bits = 0;
    for (i, eight) in is.as_chunks().0.iter().enumerate() {
        bits |= (u64::from_le_bytes(*eight).wrapping_mul(0x0102_0408_1020_4080) >> 56) << (8 * i);
    }
    bits
}

fn is_space(b: u8) -> bool { matches!(b, b' ' | b'\t' | b'\n' | b'\r') }

/// A byte as a message shows it.
fn found(b: u8) -> String { format!("{:?}", char::from(b)) }

/// What a file's start shows of its form: `array` for a list, `unstructured` for an object that runs over lines, for two on one
/// line or for one after a byte-order mark, which only `Rows` skips, and None for one object a line, or for anything else the reader takes as it does now. `whole`: `head` is the whole file,
/// so a first line with no end is all of it.
pub fn form(head: &[u8], whole: bool) -> Option<&'static str> {
    let body = skip_start(head);
    match body.first()? {
        b'[' => Some("array"),
        b'{' if head.starts_with(&BOM) => Some("unstructured"),
        b'{' => {
            let end = body.iter().position(|&b| b == b'\n');
            let line = &body[..end.unwrap_or(body.len())];
            let (mut out, mut rows) = (vec![], Rows::new());
            if rows.push(line, &mut out).is_err() {
                return None;
            }
            if (end.is_some() || whole) && rows.finish().is_err() {
                return Some("unstructured");
            }
            (out.iter().filter(|&&b| b == b'\n').count() > 1).then_some("unstructured")
        }
        _ => None,
    }
}

/// `head` past a byte-order mark and the white space before its first value.
fn skip_start(head: &[u8]) -> &[u8] {
    let head = head.strip_prefix(&BOM[..]).unwrap_or(head);
    let at = head.iter().position(|&b| !is_space(b)).unwrap_or(head.len());
    &head[at..]
}

/// Rows sent whole: a list of them (`[{…}, {…}]`), as `JSON.stringify` writes one, with each on a line of its own; any other text as it came, less a byte-order mark.
pub fn listed(text: Bytes) -> Result<Bytes, String> {
    if skip_start(&text).first() != Some(&b'[') {
        return Ok(text.slice(if text.starts_with(&BOM) { BOM.len() } else { 0 }..));
    }
    let (mut rows, mut out) = (Rows::new(), Vec::with_capacity(text.len()));
    rows.push(&text, &mut out)?;
    rows.finish()?;
    Ok(out.into())
}

/// A file's pieces through `Rows`: the same bytes, each object a line of its own, or the refusal at the first text it can't take.
pub fn lines(bytes: Pieces) -> Pieces { whole_rows(bytes, Ends::Object(Rows::new()), 0) }

/// The pieces of a file.
pub type Pieces = BoxStream<'static, datafusion::error::Result<Bytes>>;

/// What ends a row of a file: an object's end, where they lie anyhow and go through `Rows` (`lines`), or what is asked of the bytes as
/// they come, the next ones each time: the place after the last row's end, where one ends in them.
pub enum Ends {
    Object(Rows),
    At(Box<dyn FnMut(&[u8]) -> Option<usize> + Send>),
}

/// A file's pieces joined and cut again, `least` bytes each or more, so that each ends where a row does.
pub fn whole_rows(bytes: Pieces, ends: Ends, least: usize) -> Pieces {
    let state = Whole { input: bytes, ends, out: vec![], ended: 0, least, done: false };
    futures::stream::unfold(state, |mut s| async move {
        while !s.done {
            let chunk = s.input.next().await;
            s.done = !matches!(chunk, Some(Ok(_)));
            let whole = match chunk {
                Some(Err(e)) => return Some((Err(e), s)),
                Some(Ok(chunk)) => {
                    match &mut s.ends {
                        Ends::Object(rows) => {
                            if let Err(words) = rows.push(&chunk, &mut s.out) {
                                s.done = true;
                                return Some((Err(refused(words)), s));
                            }
                        }
                        // (looked for in the bytes that came: a row may be a whole file)
                        Ends::At(end) => {
                            s.ended = end(&chunk).map_or(s.ended, |end| s.out.len() + end);
                            s.out.extend_from_slice(&chunk);
                        }
                    }
                    match &mut s.ends {
                        Ends::Object(rows) if s.out.len() >= s.least => rows.ended(s.out.len()),
                        Ends::At(_) if s.ended >= s.least => std::mem::take(&mut s.ended),
                        _ => 0,
                    }
                }
                None => {
                    if let Ends::Object(rows) = &s.ends {
                        if let Err(words) = rows.finish() {
                            return Some((Err(refused(words)), s));
                        }
                    }
                    s.out.len()
                }
            };
            if whole > 0 {
                let mut rest = Vec::with_capacity(s.least + s.least / 8);
                rest.extend_from_slice(&s.out[whole..]);
                s.out.truncate(whole);
                return Some((Ok(Bytes::from(std::mem::replace(&mut s.out, rest))), s));
            }
        }
        None
    })
    .boxed()
}

/// The state `whole_rows` carries from one piece to the next.
struct Whole {
    input: Pieces,
    ends: Ends,
    /// What isn't given yet.
    out: Vec<u8>,
    /// Where its last row's end is, but for objects that lie anyhow (`Rows::ended`).
    ended: usize,
    least: usize,
    done: bool,
}

/// A refused text, as a read refuses it: its words, with the code `file_refusals::late_key` gives its own.
fn refused(words: String) -> DataFusionError { DataFusionError::External(Box::new(crate::codes::Violation(words, "22P02"))) }

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;

    /// The text `Rows` writes of `text`, pushed in pieces of `size` bytes (0: whole), or the words that refuse it.
    fn rows_of(text: &[u8], size: usize) -> Result<String, String> {
        let mut rows = Rows::new();
        let mut out = vec![];
        let pieces: Vec<&[u8]> = if size == 0 { vec![text] } else { text.chunks(size).collect() };
        for piece in pieces {
            rows.push(piece, &mut out)?;
        }
        rows.finish()?;
        Ok(String::from_utf8(out).expect("the text was UTF-8, and its copy is"))
    }

    /// `text` gives `want` however it is pushed: whole, a byte at a time, and in pieces of 7.
    fn reads(text: &str, want: &str) {
        for size in [0, 1, 7] {
            assert_eq!(rows_of(text.as_bytes(), size), Ok(want.to_string()), "{text:?} pushed in pieces of {size}");
        }
    }

    /// `text` is refused however it is pushed.
    fn refuses(text: &str) {
        for size in [0, 1, 7] {
            assert!(rows_of(text.as_bytes(), size).is_err(), "{text:?} pushed in pieces of {size}");
        }
    }

    /// A list of objects is one object a line, its commas and brackets left out.
    #[test]
    fn a_list_of_objects_is_one_object_a_line() {
        reads(r#"[{"a":1},{"a":2}]"#, "{\"a\":1}\n{\"a\":2}\n");
        reads(" [ {\"a\": 1} ,\n {\"a\": 2} ] \n", "{\"a\": 1}\n{\"a\": 2}\n");
    }

    /// Objects over several lines, or several on one, are one object a line each.
    #[test]
    fn objects_over_several_lines_are_one_object_a_line_each() {
        reads("{\n  \"a\": 1\n}\n{\n  \"a\": 2\n}\n", "{   \"a\": 1 }\n{   \"a\": 2 }\n");
        reads("{\"a\":1} {\"a\":2}", "{\"a\":1}\n{\"a\":2}\n");
    }

    /// Brackets, commas, quotes and backslashes inside a string do not end or open an object.
    #[test]
    fn strings_hold_brackets_commas_quotes_and_backslashes() {
        reads(r#"[{"s": "[x, {y}]"}, {"t": "q\"}\\"}]"#, "{\"s\": \"[x, {y}]\"}\n{\"t\": \"q\\\"}\\\\\"}\n");
    }

    /// A line's end outside a string is a space, so two numbers never run together; inside a string it is kept as it is.
    #[test]
    fn a_line_end_inside_an_object_is_a_space_and_inside_a_string_is_kept() {
        reads("{\"a\": 1\n2}", "{\"a\": 1 2}\n");
        reads("[{\"a\":\n1}]", "{\"a\": 1}\n");
        reads("{\"s\": \"x\ny\"}", "{\"s\": \"x\ny\"}\n");
    }

    /// Nested lists and objects stay in the object they are in, however deep.
    #[test]
    fn nested_objects_and_lists_stay_inside_their_object() {
        reads(r#"[{"a": {"b": [1, {"c": []}]}}, {"d": [[]]}]"#, "{\"a\": {\"b\": [1, {\"c\": []}]}}\n{\"d\": [[]]}\n");
    }

    /// A byte-order mark and the white space before the first value are skipped; a second mark is not.
    #[test]
    fn a_byte_order_mark_and_white_space_before_the_first_value_are_skipped() {
        reads("\u{feff}\n  [{\"a\":1}]", "{\"a\":1}\n");
        reads("\u{feff}{\"a\":1}", "{\"a\":1}\n");
        assert!(rows_of(&[0xEF, 0xBB, 0xBF, 0xEF, 0xBB, 0xBF, b'{', b'}'], 0).is_err(), "a second mark is not a file's start");
        assert!(rows_of(b"\xEF\xBB [", 0).is_err(), "part of a mark is refused");
    }

    /// An empty list, and no text at all, have no rows and no refusal.
    #[test]
    fn rows_sent_whole_may_be_a_list() {
        let read = |text: &'static str| listed(Bytes::from_static(text.as_bytes())).map(|b| String::from_utf8_lossy(&b).into_owned());
        assert_eq!(read(" [{\"a\": [1]}, {\"a\": \"]\"}]\n").unwrap(), "{\"a\": [1]}\n{\"a\": \"]\"}\n");
        assert_eq!(read("[]").unwrap(), "");
        for text in ["", "{\"a\": 1}\n{\"a\": 2}", "{\"a\": 1} {\"a\": 2}"] {
            assert_eq!(read(text).unwrap(), text, "as it came");
        }
        assert_eq!(read("\u{feff}{\"a\": 1}\n").unwrap(), "{\"a\": 1}\n");
        assert!(read("[{\"a\": 1}, 2]").unwrap_err().starts_with("a list holds objects"));
        assert!(read("[{\"a\": 1}").unwrap_err().starts_with("the JSON ends inside its list"));
    }

    #[test]
    fn an_empty_list_and_no_text_at_all_have_no_rows() {
        reads("[]", "");
        reads(" [ \n ] ", "");
        reads("", "");
        reads(" \n\n", "");
    }

    /// A value in a list that isn't an object is refused, and says what it found.
    #[test]
    fn a_value_that_is_not_an_object_is_refused_by_name() {
        for text in ["[1]", "[\"a\"]", "[[{}]]", "1", "\"a\"", "[{}, 2]"] {
            refuses(text);
        }
        assert_eq!(rows_of(b"[1]", 0), Err("a list holds objects, {…}: found '1'".to_string()));
    }

    /// A missing comma, a doubled one, a leading one and a trailing one are each refused.
    #[test]
    fn a_missing_or_doubled_comma_is_refused() {
        for text in ["[{\"a\":1}{\"a\":2}]", "[{\"a\":1},,{\"a\":2}]", "[,{\"a\":1}]", "[{\"a\":1},]", "[{\"a\":1} 2]"] {
            refuses(text);
        }
    }

    /// Text after a list's `]`, or between objects that are not in a list, is refused.
    #[test]
    fn text_after_the_list_or_between_objects_is_refused() {
        refuses("[{\"a\":1}] {\"a\":2}");
        refuses("[{\"a\":1}] x");
        refuses("{\"a\":1},{\"a\":2}");
        refuses("{\"a\":1} x {\"a\":2}");
    }

    /// A file that ends inside an object, or inside its list, is refused.
    #[test]
    fn a_file_that_ends_inside_an_object_or_a_list_is_refused() {
        refuses("{\"a\": 1");
        refuses("{\"a\": \"unclosed");
        refuses("[{\"a\": 1}");
        refuses("[{\"a\": 1}, ");
        refuses("[");
    }

    /// What a file's start shows: a list, one object a line, objects over lines, two on a line; a BOM and blank lines are skipped
    /// first, and a whole file with no line's end is its one line.
    #[test]
    fn a_files_start_says_its_form() {
        let form_of = |head: &str, whole: bool| form(head.as_bytes(), whole);
        assert_eq!(form_of("[{\"a\":1}]", false), Some("array"));
        assert_eq!(form_of("\u{feff}\n\n  [", false), Some("array"), "a BOM and blank lines first");
        assert_eq!(form_of("\n{\"a\": 1}\n{\"a\": 2}\n", false), None, "one a line");
        assert_eq!(form_of("{\n \"a\": 1\n}\n", false), Some("unstructured"), "a first line that ends inside an object");
        assert_eq!(form_of("{\"a\": 1} {\"a\": 2}\n", false), Some("unstructured"), "two on a line");
        assert_eq!(form_of("\u{feff}\n  {\n\"a\"", false), Some("unstructured"), "a BOM and blank lines first");
        assert_eq!(form_of("{\"a\": 1}", true), None, "the whole file is one object");
        assert_eq!(form_of("{\"a\": 1} {\"a\": 2}", true), Some("unstructured"));
        assert_eq!(form_of("{\"a\": 1}", false), None, "no line's end, and not the whole file: as it is");
        assert_eq!(form_of("{\"a\": 1}{\"a\": 2}{\"a", false), Some("unstructured"), "two of them, all the same");
        assert_eq!(form_of("\u{feff}{\"a\": 1}\n", false), Some("unstructured"), "one a line, after a BOM");
        assert_eq!(form_of("1 2\n", false), None);
        assert_eq!(form_of("", true), None);
    }

    /// A stream is read as its rows, however its pieces cut them.
    #[tokio::test]
    async fn a_stream_is_read_as_its_rows_however_it_is_cut() {
        let pieces = ["[{\"a\": ", "1}, {\"a\": 2", "}]"];
        let input = futures::stream::iter(pieces.map(|p| -> datafusion::error::Result<Bytes> { Ok(Bytes::from(p)) })).boxed();
        let got: Vec<Bytes> = lines(input).try_collect().await.unwrap();
        let text: Vec<u8> = got.iter().flat_map(|b| b.iter().copied()).collect();
        assert_eq!(text, b"{\"a\": 1}\n{\"a\": 2}\n");
    }

    /// Pieces of so many bytes at least, each of them whole objects, however the file is cut and however its objects lie.
    #[tokio::test]
    async fn pieces_end_where_an_object_does() {
        let objects: Vec<String> = (0..200).map(|i| format!("{{\"a\": {i}, \"s\": \"{}\"}}", "}\\\"{".repeat(i % 7))).collect();
        let (list, a_line) = (format!("[{}]", objects.join(",\n")), objects.iter().map(|o| format!("{o}\n")).collect::<String>());
        for (text, rows) in [(&list, true), (&a_line, true), (&a_line, false)] {
            for (cut, least) in [(1, 0), (7, 100), (64, 100), (1000, 300), (100_000, 300), (64, 100_000)] {
                let input: Vec<_> = text.as_bytes().chunks(cut).map(|p| Ok(Bytes::copy_from_slice(p))).collect();
                let pieces: Vec<Bytes> = whole_rows(futures::stream::iter(input).boxed(), if rows { Ends::Object(Rows::new()) } else { Ends::At(Box::new(|bytes| bytes.iter().rposition(|b| *b == b'\n').map(|at| at + 1))) }, least).try_collect().await.unwrap();
                assert!(pieces.iter().all(|p| p.starts_with(b"{\"a\"") && p.ends_with(b"}\n")), "cut at {cut}, {least} or more");
                assert!(pieces[..pieces.len() - 1].iter().all(|p| p.len() + cut + 60 >= least), "cut at {cut}, {least} or more");
                assert_eq!(pieces.concat(), a_line.as_bytes(), "cut at {cut}, {least} or more");
            }
        }
    }

    /// Objects looked at 64 bytes at a time and a byte at a time are the same objects.
    #[test]
    fn blocks_are_read_as_bytes_are() {
        let mut seed = 5u64;
        let mut below = |n: usize| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize % n
        };
        let (mut read, mut refused) = (0, 0);
        for _ in 0..3000 {
            let mut text = String::from(["", "["][below(2)]);
            for _ in 0..below(4) {
                let mut open = vec!["}"];
                text.push('{');
                for _ in 0..below(50) {
                    match below(9) {
                        0 => (text.push('{'), open.push("}")).0,
                        1 => (text.push('['), open.push("]")).0,
                        2 if open.len() > 1 => text.push_str(open.pop().unwrap()),
                        3 | 4 => {
                            let inside: String = (0..below(40)).map(|_| ["a", "{", "}", "]", ",", "\\\"", "\\\\", "\n", "é"][below(9)]).collect();
                            text += &format!("\"{inside}\"");
                        }
                        _ => text.push_str(["\n", "\r\n ", "1", ", ", ": ", "null"][below(6)]),
                    }
                }
                text.extend(open.into_iter().rev());
                text.push_str([",", ",\n", "\n"][below(3)]);
            }
            text.push_str(["", "{}]", "]"][below(3)]);
            let (whole, bytes) = (rows_of(text.as_bytes(), 0), rows_of(text.as_bytes(), 1));
            assert_eq!(whole, bytes, "{text}");
            assert_eq!(rows_of(text.as_bytes(), 100), bytes, "{text}");
            *(if whole.is_ok() { &mut read } else { &mut refused }) += 1;
        }
        assert!(read > 500 && refused > 500, "{read} read, {refused} refused");
    }

    /// A stream that is refused ends with the refusal, its code 22P02, and nothing after it.
    #[tokio::test]
    async fn a_refused_stream_ends_with_its_refusal() {
        let input = futures::stream::iter(vec![Ok::<Bytes, DataFusionError>(Bytes::from("[1]"))]).boxed();
        let mut rows = lines(input);
        let Some(Err(DataFusionError::External(e))) = rows.next().await else { panic!("the text is refused") };
        let v = e.downcast_ref::<crate::codes::Violation>().expect("a violation");
        assert_eq!((v.1, v.0.as_str()), ("22P02", "a list holds objects, {…}: found '1'"));
        assert!(rows.next().await.is_none(), "nothing comes after a refusal");
    }
}
