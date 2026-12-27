//! A CSV's columns as its first records show them, in one pass over those: each cell says what it can be (`kinds`), and a column is
//! what all of its cells can be together.
//!
//! The types are those Arrow's reader infers, which then reads the rest of the file, but for two it got wrong. A number whose digits
//! start with a `0` is a code (`01234`, `00012`), so its column is text; `0.5`, `0` and `-012` are numbers. And a time that names its
//! zone (`2024-03-01T00:00:00Z`, `2024-03-01 00:00:00+02`) was a TIMESTAMP with no zone, the offset applied: a session elsewhere read
//! UTC's clock as its own, hours off. A column whose times all name one is a TIMESTAMPTZ, in every session, as DuckDB has it. One where
//! some do and some don't is text, which whatever takes it reads a value at a time (`zones::given_in`): no one type holds both.
//!
//! Arrow's own inference asks nine patterns of each cell, and was asked up to four times, each time with patterns to compile: 16 ms of a
//! query over a file of a thousand rows that took 21.
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::config::CsvOptions;
use regex::Regex;

/// What the cells of a column can be, a bit each: the types Arrow's reader infers, and what of their texts decides more.
type Kinds = u16;
const BOOLEAN: Kinds = 1;
const WHOLE: Kinds = 1 << 1;
const NUMBER: Kinds = 1 << 2;
const DATE: Kinds = 1 << 3;
const SECONDS: Kinds = 1 << 4;
const MILLIS: Kinds = 1 << 5;
const MICROS: Kinds = 1 << 6;
const NANOS: Kinds = 1 << 7;
const TEXT: Kinds = 1 << 8;
/// A number's digits start with a `0` that a digit follows; a time names its zone; a time, or a date, that names none.
const CODE: Kinds = 1 << 9;
const ZONED: Kinds = 1 << 10;
const PLAIN: Kinds = 1 << 11;

/// The first records of a CSV, read as they come (`feed`).
pub(crate) struct Guess {
    reader: csv_core::Reader,
    comments: bool, // (some lines may be comments, and the file's end isn't seen yet)
    null: Option<Regex>,
    any_length: bool, // (`null_padding`: a record may be shorter)
    out: Vec<u8>,
    ends: Vec<usize>,
    filled: (usize, usize), // (of `out` and `ends`, by the record that is being read)
    pub names: Vec<String>, // (the first record's cells)
    first: Vec<Kinds>,
    rest: Vec<Kinds>,
    records: Option<usize>, // (after the first one)
    pub read: u64, // (the bytes of the records that were read)
}

impl Guess {
    /// None where the options hold what this doesn't read.
    pub fn new(o: &CsvOptions) -> Option<Guess> {
        let end = o.terminator.map_or(csv_core::Terminator::CRLF, csv_core::Terminator::Any);
        let reader = csv_core::ReaderBuilder::new().delimiter(o.delimiter).quote(o.quote).escape(o.escape).comment(o.comment).terminator(end).build();
        let null = o.null_regex.as_ref().map(|r| Regex::new(r)).transpose().ok()?;
        let any_length = o.truncated_rows.unwrap_or(false);
        Some(Guess { reader, comments: o.comment.is_some(), null, any_length, out: vec![0; 1024], ends: vec![0; 64], filled: (0, 0), names: vec![], first: vec![], rest: vec![], records: None, read: 0 })
    }

    /// Reads the next bytes, or the file's end, until `most` records are read, a header not counted: whether they are. None for what a
    /// CSV's reader refuses: a record of another length than the first one's, or bytes that are no text.
    pub fn feed(&mut self, mut input: &[u8], end: bool, most: usize, header: bool) -> Option<bool> {
        use csv_core::ReadRecordResult::*;
        while self.records.is_none() || self.records(header) < most {
            if input.is_empty() && !end {
                return Some(false);
            }
            // (a comment that the file's end cuts is a record to csv-core, and none where its line ends)
            let cut = input.is_empty() && self.filled == (0, 0) && std::mem::take(&mut self.comments);
            let (got, read, wrote, ended) = self.reader.read_record(if cut { b"\n" } else { input }, &mut self.out[self.filled.0..], &mut self.ends[self.filled.1..]);
            if !cut {
                input = &input[read..];
                self.read += read as u64;
            }
            self.filled = (self.filled.0 + wrote, self.filled.1 + ended);
            match got {
                InputEmpty => {}
                OutputFull => self.out.resize(self.out.len() * 2, 0),
                OutputEndsFull => self.ends.resize(self.ends.len() * 2, 0),
                Record => self.record()?,
                End => return Some(true),
            }
        }
        Some(true)
    }

    /// The record that was just read.
    fn record(&mut self) -> Option<()> {
        let (len, columns) = std::mem::take(&mut self.filled);
        std::str::from_utf8(&self.out[..len]).ok()?;
        let null = |cell: &[u8]| match &self.null {
            Some(null) => std::str::from_utf8(cell).is_ok_and(|c| null.is_match(c)),
            None => cell.is_empty(),
        };
        let mut start = 0;
        let cells = self.ends[..columns].iter().map(|end| &self.out[std::mem::replace(&mut start, *end)..*end]);
        let shown = |cell: &[u8]| if null(cell) { 0 } else { kinds(cell) };
        match &mut self.records {
            None => {
                self.rest = vec![0; columns];
                (self.names, self.first) = cells.map(|c| (String::from_utf8_lossy(c).into_owned(), shown(c))).unzip();
                self.records = Some(0);
            }
            Some(n) => {
                if columns != self.rest.len() && !self.any_length {
                    return None;
                }
                self.rest.iter_mut().zip(cells).for_each(|(kinds, cell)| *kinds |= shown(cell));
                *n += 1;
            }
        }
        Some(())
    }

    /// How many records were read, the header left out where the first one is it.
    pub fn records(&self, header: bool) -> usize { self.records.map_or(0, |n| n + usize::from(!header)) }

    /// What each column's cells can be, the first record's among them unless it is a `header`.
    fn cells(&self, header: bool) -> impl Iterator<Item = (&String, Kinds)> {
        self.names.iter().zip(self.first.iter().zip(&self.rest).map(move |(first, rest)| if header { *rest } else { first | rest }))
    }

    /// The columns' types as Arrow's reader infers them, by the first record's cells: what tells a header from a row.
    pub fn plain(&self, header: bool) -> Vec<DataType> { self.cells(header).map(|(_, k)| arrow(k)).collect() }

    /// The columns, named by the first record's cells, of no type yet where none is asked for (`typed`: `all_varchar` reads no row).
    pub fn columns(&self, header: bool, typed: bool) -> Schema {
        let of = |k: Kinds| match arrow(k) {
            _ if !typed => DataType::Null,
            DataType::Int64 | DataType::Float64 if k & CODE != 0 => DataType::Utf8,
            DataType::Timestamp(_, None) if k & ZONED != 0 && k & PLAIN != 0 => DataType::Utf8,
            DataType::Timestamp(unit, None) if k & ZONED != 0 => DataType::Timestamp(unit, Some("+00:00".into())),
            t => t,
        };
        Schema::new(self.cells(header).map(|(name, k)| Field::new(name, of(k), true)).collect::<Vec<_>>())
    }
}

/// The type Arrow's reader gives a column of such cells.
fn arrow(k: Kinds) -> DataType {
    let k = k & !(CODE | ZONED | PLAIN);
    match k {
        0 => DataType::Null,
        BOOLEAN => DataType::Boolean,
        WHOLE => DataType::Int64,
        _ if k & !(WHOLE | NUMBER) == 0 => DataType::Float64,
        DATE => DataType::Date32,
        _ if k & !(DATE | SECONDS | MILLIS | MICROS | NANOS) == 0 => {
            let unit = [(NANOS, TimeUnit::Nanosecond), (MICROS, TimeUnit::Microsecond), (MILLIS, TimeUnit::Millisecond)].into_iter().find(|(u, _)| k & u != 0);
            DataType::Timestamp(unit.map_or(TimeUnit::Second, |(_, u)| u), None)
        }
        _ => DataType::Utf8,
    }
}

/// How many digits `b` starts with.
fn digits(b: &[u8]) -> usize { b.iter().take_while(|c| c.is_ascii_digit()).count() }

/// What a cell's text can be.
fn kinds(cell: &[u8]) -> Kinds {
    let is = |word: &[u8]| cell.eq_ignore_ascii_case(word);
    match cell.first() {
        Some(b'0'..=b'9') => moment(cell).unwrap_or_else(|| number(cell, cell)),
        Some(b'.') => number(cell, cell),
        Some(b'-') if cell == b"-inf" => NUMBER,
        Some(b'-') => number(&cell[1..], cell),
        Some(b't' | b'T' | b'f' | b'F') if is(b"true") || is(b"false") => BOOLEAN,
        Some(b'n' | b'N' | b'i') if [&b"NaN"[..], b"nan", b"inf"].contains(&cell) => NUMBER,
        _ => TEXT,
    }
}

/// A number's text without its sign (`5`, `.5`, `5.`, `1e-3`), `cell` with it: a whole number past a BIGINT is text.
fn number(b: &[u8], cell: &[u8]) -> Kinds {
    let code = if cell[0] == b'0' && cell.get(1).is_some_and(u8::is_ascii_digit) { CODE } else { 0 };
    let whole = digits(b);
    let mut rest = &b[whole..];
    if rest.is_empty() && whole > 0 {
        let fits = cell.len() < 19 || std::str::from_utf8(cell).is_ok_and(|c| c.parse::<i64>().is_ok());
        return if fits { WHOLE | code } else { TEXT };
    }
    if let Some(after) = rest.strip_prefix(b".") {
        let part = digits(after);
        if whole + part == 0 {
            return TEXT;
        }
        rest = &after[part..];
    }
    let power = match rest {
        [] if !b.is_empty() => return NUMBER | code,
        [b'e' | b'E', b'+' | b'-', power @ ..] | [b'e' | b'E', power @ ..] if rest.len() < b.len() => power,
        _ => return TEXT,
    };
    if !power.is_empty() && digits(power) == power.len() { NUMBER | code } else { TEXT }
}

/// A date's or a time's text (`2024-01-31`, `2024-01-31T10:00:00.5+02:00`), None for any other.
fn moment(b: &[u8]) -> Option<Kinds> {
    let like = |b: &[u8], as_: &[u8]| b.len() >= as_.len() && b.iter().zip(as_).all(|(c, a)| if *a == b'0' { c.is_ascii_digit() } else { c == a });
    if !like(b, b"0000-00-00") {
        return None;
    }
    let Some((mark, time)) = b[10..].split_first() else { return Some(DATE | PLAIN) };
    if !matches!(mark, b'T' | b' ') || !like(time, b"00:00:00") {
        return None;
    }
    let (unit, zone) = match time[8..].strip_prefix(b".") {
        None => (SECONDS, &time[8..]),
        Some(part) => (*[MILLIS, MICROS, NANOS].get(digits(part).checked_sub(1)? / 3)?, &part[digits(part)..]),
    };
    match zone.first() {
        None => Some(unit | PLAIN),
        Some(b'.') => None,
        Some(c) if c.is_ascii_digit() || zone.contains(&b'\n') => None,
        Some(_) => Some(unit | ZONED),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::datasource::file_format::csv::CsvFormat;
    use datafusion::prelude::SessionContext;

    fn guess(o: &CsvOptions, pieces: &[&[u8]], most: usize, header: bool) -> Option<Guess> {
        let mut g = Guess::new(o)?;
        for p in pieces {
            if g.feed(p, false, most, header)? {
                return Some(g);
            }
        }
        g.feed(b"", true, most, header)?;
        Some(g)
    }

    /// Each text alone, and each two of them in a column, are given the type Arrow's reader infers for them.
    #[tokio::test]
    async fn a_columns_type_is_the_one_arrow_infers() {
        let texts = ["", "true", "FALSE", "t", "5", "-5", "+5", "007", "-012", "0", "0.5", ".5", "5.", ".", "-", "-.5", "1e3", "1.5E-3", "1e", "e5", "1e+", "1.2.3", "1,5", "nan", "NaN", "inf", "-inf",
            "Infinity", "9223372036854775807", "9223372036854775808", "-9223372036854775808", "99999999999999999999.5", "2024-01-31", "2024-1-31", "2024-01-31x", "20240131", "2024-01-31T10:00:00",
            "2024-01-31 10:00:00", "2024-01-31 10:00", "2024-01-31 10:00:00.", "2024-01-31 10:00:00.5", "2024-01-31 10:00:00.1234", "2024-01-31 10:00:00.123456789", "2024-01-31 10:00:00.1234567891",
            "2024-01-31 10:00:00Z", "2024-01-31 10:00:00+02", "2024-01-31 10:00:00.5+02:00", "2024-01-31 10:00:005", "10:00:00", "abc", " 5", "5 ", "\"q\"", "\"5\"", "é"];
        let ctx = SessionContext::new();
        let state = ctx.state();
        for a in texts {
            for b in texts {
                let file = format!("k;v\n1;{a}\n2;{b}\n");
                let format = CsvFormat::default().with_delimiter(b';');
                let (theirs, n) = format.infer_schema_from_stream(&state, 1000, futures::stream::iter([Ok(bytes::Bytes::from(file.clone()))])).await.unwrap();
                let ours = guess(format.options(), &[file.as_bytes()], 1000, true).unwrap();
                assert_eq!((ours.plain(true)[1].clone(), ours.records(true)), (theirs.field(1).data_type().clone(), n), "{a:?} and {b:?}");
                assert_eq!(ours.names, ["k", "v"]);
            }
        }
    }

    #[test]
    fn codes_are_text_and_a_times_zone_counts() {
        let o = CsvOptions { delimiter: b';', ..Default::default() };
        let of = |cells: &[&str]| guess(&o, &[format!("v;w\n{}", cells.iter().map(|c| format!("{c};1\n")).collect::<String>()).as_bytes()], 1000, true).unwrap().columns(true, true).field(0).data_type().clone();
        let at = |zone: Option<&str>| DataType::Timestamp(TimeUnit::Second, zone.map(Into::into));
        for (cells, want) in [
            (&["5", "007"][..], DataType::Utf8),
            (&["00"], DataType::Utf8),
            (&["01.5"], DataType::Utf8),
            (&["0", "0.5", "-012"], DataType::Float64),
            (&["2024-01-31 10:00:00"], at(None)),
            (&["2024-01-31 10:00:00Z", "", "2024-01-31 10:00:00+02"], at(Some("+00:00"))),
            (&["2024-01-31 10:00:00Z", "2024-01-31 10:00:00"], DataType::Utf8),
            (&["2024-01-31", "2024-01-31 10:00:00Z"], DataType::Utf8),
            (&["2024-01-31", "2024-01-31 10:00:00"], at(None)),
        ] {
            assert_eq!(of(cells), want, "{cells:?}");
        }
    }

    /// A file's records come in any pieces; no more of them are read than asked; a first line is a header or a row; what a reader
    /// refuses is refused, a shorter record unless it may be one.
    #[test]
    fn records_are_read_as_they_come() {
        let o = CsvOptions::default();
        let file = "a,b\r\n1,\"x\ny\"\r\n2.5,\r\n,z".as_bytes();
        let whole = guess(&o, &[file], 1000, true).unwrap();
        assert_eq!((whole.plain(true), whole.records(true)), (vec![DataType::Float64, DataType::Utf8], 3));
        assert_eq!((whole.plain(false), whole.records(false)), (vec![DataType::Utf8, DataType::Utf8], 4));
        for at in 1..file.len() {
            let cut = guess(&o, &[&file[..at], &file[at..]], 1000, true).unwrap();
            assert_eq!((cut.plain(true), cut.records(true), &cut.names), (whole.plain(true), 3, &whole.names), "cut at {at}");
        }
        let one = guess(&o, &[file], 1, true).unwrap();
        assert_eq!((one.plain(true), one.records(true)), (vec![DataType::Int64, DataType::Utf8], 1));
        // (a last line that is a comment, its end missing, is no record)
        let o = CsvOptions { comment: Some(b'#'), ..Default::default() };
        for (file, rows) in [("a,b\n1,2\n# end", 1), ("a,b\n1,2\n#", 1), ("a,b\n1,2\n# one\n# two\n", 1), ("# first\na,b\n1,2", 1), ("a,b\n1,", 1), ("a,b\n# none", 0)] {
            for at in 1..file.len() {
                let (one, two) = file.as_bytes().split_at(at);
                let got = guess(&o, &[one, two], 1000, true).unwrap_or_else(|| panic!("{file:?} cut at {at}"));
                assert_eq!((got.names.len(), got.records(true)), (2, rows), "{file:?} cut at {at}");
            }
        }
        let none = guess(&o, &[file], 0, true).unwrap();
        assert_eq!((none.names.len(), none.records(true)), (2, 0));
        assert_eq!(none.columns(false, false).field(0).data_type(), &DataType::Null);
        assert_eq!(guess(&o, &[b""], 1000, true).unwrap().names.len(), 0);
        let long: String = (0..200).map(|i| format!("{i},")).collect::<String>() + &"x".repeat(5000) + "\n";
        assert_eq!(guess(&o, &[long.as_bytes()], 1000, false).unwrap().names.len(), 201);
        assert!(guess(&o, &[b"a,b\n1\n"], 1000, true).is_none() && guess(&o, &[b"a,b\n1,\xff\n"], 1000, true).is_none());
        let any = CsvOptions { truncated_rows: Some(true), ..Default::default() };
        assert_eq!(guess(&any, &[b"a,b\n1\n2,3\n"], 1000, true).unwrap().plain(true), [DataType::Int64, DataType::Int64]);
        let na = CsvOptions { null_regex: Some("^(NA|)$".into()), ..Default::default() };
        assert_eq!(guess(&na, &[b"a,b\nNA,1\n2,\n"], 1000, true).unwrap().plain(true), [DataType::Int64, DataType::Int64]);
    }
}
