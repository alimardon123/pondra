//! The word lists of a text column (ADR-138): for each stretch of rows, the words its text holds, so
//! that a `LIKE '%…%'` can tell which rows may hold what it asks and the scan reads only those. Pure: no file and no
//! format here. `Lists` builds a list as a column is written, `Segment` reads one back, `Needle` is what a pattern asks.
//!
//! A list only ever leaves out rows that cannot match. A word is a run of ASCII letters, digits and bytes ≥ 0x80, and
//! every other byte separates: case folding (ILIKE) never crosses a separator, and a needle is cut the same way, so the
//! words of a row and of a pattern agree.

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, AsArray};
use memchr::{memchr, memmem};
use regex::bytes::{Regex, RegexBuilder};
use std::io::{Read, Write};
use std::ops::Range;

/// How big a list may grow before its segment ends. `REAL` is the file's; tests pass smaller ones.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// A stretch ends after the row that brings it to this many rows.
    pub rows: usize,
    /// A stretch ends after the row that brings it to this many bytes of text.
    pub text: usize,
    /// Stretches in a segment: at most 64, since a word keeps one bit per stretch.
    pub stretches: usize,
    /// Bytes of distinct words a segment may hold; the segment ends at a stretch's end once it passes this.
    pub arena: usize,
    /// Distinct words a segment may hold; the segment ends at a stretch's end once it reaches this.
    pub words: usize,
}

pub const REAL: Limits = Limits { rows: 8192, text: 1 << 20, stretches: 64, arena: 16 << 20, words: 1 << 20 };

/// A word longer than this is not listed: its stretch is marked and always read. Keeps a word's length in a u16.
const MAX_WORD: usize = 256;
/// The shortest open-edged word a needle asks: a shorter one matches too many rows to be worth a list's time.
const MIN_PART: usize = 3;
/// What a list's decoded payload may be at most. A frame that claims more is damaged.
const MAX_PAYLOAD: usize = 256 << 20;
/// A free slot of the word table.
const EMPTY: u32 = u32::MAX;
/// zstd's level for a list: the same pace as the catalog's other compressed files.
const LEVEL: i32 = 3;
const DAMAGED: &str = "a word list is damaged";

fn in_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b >= 0x80
}

/// A hash of a word's bytes: a multiply and a rotate per eight bytes, then a finish that brings the high bits down,
/// since the table takes its slot from the low ones. Words are the list's own data, so no keyed hash is needed.
fn hash(b: &[u8]) -> u64 {
    const K: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut h = b.len() as u64;
    let mut chunks = b.chunks_exact(8);
    for c in &mut chunks {
        h = (h.rotate_left(5) ^ u64::from_le_bytes(c.try_into().unwrap())).wrapping_mul(K);
    }
    for &x in chunks.remainder() {
        h = (h.rotate_left(5) ^ x as u64).wrapping_mul(K);
    }
    h ^= h >> 29;
    h.wrapping_mul(K) ^ (h >> 32)
}

/// The segment being built: its finished stretches, the stretch in progress, and the words seen so far.
#[derive(Default)]
struct Build {
    /// Rows of each finished stretch.
    rows: Vec<u32>,
    /// Rows and bytes of text of the stretch in progress.
    cur_rows: u32,
    cur_text: usize,
    /// Bytes of text of the finished stretches.
    text: usize,
    /// Bit s: stretch s holds a word over `MAX_WORD`, so it is always read.
    unlisted: u64,
    /// Every distinct word, end to end, and where each one is: its offset and length.
    arena: Vec<u8>,
    at: Vec<(u32, u16)>,
    /// Each word's bit s: stretch s holds it.
    masks: Vec<u64>,
    /// The word table: a word's number, by its hash's slot (`EMPTY` when free). Its length is a power of two.
    slots: Vec<u32>,
}

impl Build {
    fn get(&self, id: usize) -> &[u8] {
        let (at, len) = self.at[id];
        &self.arena[at as usize..at as usize + len as usize]
    }

    /// The number of word `w`, added first if it is new. Open addressing: a probe walks on to the next slot.
    fn word_id(&mut self, w: &[u8]) -> usize {
        if (self.at.len() + 1) * 2 > self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut i = hash(w) as usize & mask;
        loop {
            let id = self.slots[i];
            if id == EMPTY {
                // Arena offsets are u32: a Parquet byte array is under 2 GB, and a stretch ends after its text
                // passes `Limits::text`, so an arena of a segment stays far below 4 GB.
                self.slots[i] = self.at.len() as u32;
                self.at.push((self.arena.len() as u32, w.len() as u16));
                self.arena.extend_from_slice(w);
                self.masks.push(0);
                return self.at.len() - 1;
            }
            if self.get(id as usize) == w {
                return id as usize;
            }
            i = (i + 1) & mask;
        }
    }

    fn grow(&mut self) {
        let n = (self.slots.len() * 2).max(1024);
        self.slots = vec![EMPTY; n];
        for id in 0..self.at.len() {
            let mut i = hash(self.get(id)) as usize & (n - 1);
            while self.slots[i] != EMPTY {
                i = (i + 1) & (n - 1);
            }
            self.slots[i] = id as u32;
        }
    }

    /// Adds the words of one row's text to stretch `stretch`.
    fn words_of(&mut self, text: &[u8], stretch: u32) {
        let mut i = 0;
        while i < text.len() {
            if !in_word(text[i]) {
                i += 1;
                continue;
            }
            let start = i;
            while i < text.len() && in_word(text[i]) {
                i += 1;
            }
            if i - start > MAX_WORD {
                self.unlisted |= 1u64 << stretch;
            } else {
                let id = self.word_id(&text[start..i]);
                self.masks[id] |= 1u64 << stretch;
            }
        }
    }

    /// The segment and its common words.
    fn encode(&self) -> Encoded {
        let mut order: Vec<usize> = (0..self.masks.len()).collect();
        order.sort_unstable_by(|&a, &b| self.get(a).cmp(self.get(b)));
        // (more words than a reader takes, as one row's may be: every stretch is marked, and read)
        let (held, text): (usize, usize) = (order.iter().map(|&i| self.get(i).len() + 9).sum(), self.text);
        if held > MAX_PAYLOAD / 2 {
            let none = Build { rows: self.rows.clone(), unlisted: mask_all(self.rows.len()), ..Build::default() }.frame(&[]);
            return Encoded { common: none.clone(), whole: none, held, text };
        }
        let whole = self.frame(&order);
        let n = self.rows.len();
        order.retain(|&i| n >= COMMON_FROM && self.masks[i].count_ones() as usize * 2 >= n);
        Encoded { whole, common: self.frame(&order), held, text }
    }

    /// The words of `order` (sorted) as bytes: a zstd frame of the stretches, the masks laid out as byte planes (zstd packs
    /// each plane well alone), then the words, each one set between `\n`s.
    fn frame(&self, order: &[usize]) -> Vec<u8> {
        let n = order.len();
        let mut p = Vec::new();
        p.extend((self.rows.len() as u32).to_le_bytes());
        for r in &self.rows {
            p.extend(r.to_le_bytes());
        }
        p.extend(self.unlisted.to_le_bytes());
        p.extend((n as u32).to_le_bytes());
        for plane in 0..8u32 {
            p.extend(order.iter().map(|&i| (self.masks[i] >> (8 * plane)) as u8));
        }
        p.push(b'\n');
        for &i in order {
            p.extend_from_slice(self.get(i));
            p.push(b'\n');
        }
        zstd_frame(&p)
    }
}

/// A payload as one zstd frame, at `LEVEL`, with its checksum. Writing into memory cannot fail.
fn zstd_frame(payload: &[u8]) -> Vec<u8> {
    let mut z = zstd::stream::Encoder::new(Vec::new(), LEVEL).expect("zstd encoder over memory");
    z.include_checksum(true).expect("zstd checksum flag");
    z.write_all(payload).expect("zstd write to memory");
    z.finish().expect("zstd finish to memory")
}

/// The payload of a frame. Reads at most `MAX_PAYLOAD` + 1 bytes and grows only as the bytes come, so a frame's claim
/// never sets the allocation.
fn unframe(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    zstd::stream::read::Decoder::new(bytes)?
        .take(MAX_PAYLOAD as u64 + 1)
        .read_to_end(&mut out)?;
    if out.len() > MAX_PAYLOAD {
        bail!("a word list decodes to more than {MAX_PAYLOAD} bytes");
    }
    Ok(out)
}

/// A segment as a file holds it, twice (each reads back as a `Segment`): whole, and with only the words in half of its
/// stretches or more. The rows the second may leave are among those the first does, and it is a few KB: read before, it
/// tells of a word most rows have that the lists aren't worth reading.
pub struct Encoded {
    pub whole: Vec<u8>,
    pub common: Vec<u8>,
    /// The bytes that a reader of `whole` goes through, and those of the text it is of: what asking costs beside what it may save.
    pub held: usize,
    pub text: usize,
}

/// The least stretches of a segment whose common words are listed apart: of a few, every word is common, and the segment is small.
const COMMON_FROM: usize = 8;

/// The words of a text column's rows, built as the column is written. A file's column may be added in several
/// batches: stretches and segments run on across them.
pub struct Lists {
    limits: Limits,
    finished: Vec<Encoded>,
    build: Build,
}

impl Default for Lists {
    fn default() -> Self {
        Self::new()
    }
}

impl Lists {
    pub fn new() -> Self {
        Self::with(REAL)
    }

    pub fn with(limits: Limits) -> Self {
        assert!((1..=64).contains(&limits.stretches), "a segment has 1 to 64 stretches");
        Lists { limits, finished: Vec::new(), build: Build::default() }
    }

    /// Adds the rows of a text column: Utf8, LargeUtf8 or Utf8View. A NULL is a row with no word.
    pub fn add(&mut self, column: &dyn Array) -> Result<()> {
        if let Some(a) = column.as_string_opt::<i32>() {
            self.add_rows(a.len(), |i| (!a.is_null(i)).then(|| a.value(i)));
        } else if let Some(a) = column.as_string_opt::<i64>() {
            self.add_rows(a.len(), |i| (!a.is_null(i)).then(|| a.value(i)));
        } else if let Some(a) = column.as_string_view_opt() {
            self.add_rows(a.len(), |i| (!a.is_null(i)).then(|| a.value(i)));
        } else {
            bail!("a word list takes a text column, not {}", column.data_type());
        }
        Ok(())
    }

    fn add_rows<'a>(&mut self, n: usize, text: impl Fn(usize) -> Option<&'a str>) {
        for i in 0..n {
            self.row(text(i));
        }
    }

    fn row(&mut self, text: Option<&str>) {
        let b = &mut self.build;
        let stretch = b.rows.len() as u32;
        b.cur_rows += 1;
        if let Some(t) = text {
            b.cur_text += t.len();
            b.words_of(t.as_bytes(), stretch);
        }
        if b.cur_rows as usize >= self.limits.rows || b.cur_text >= self.limits.text {
            self.end_stretch();
        }
    }

    /// Closes the stretch in progress; a segment that is full by its stretches, arena or words is encoded now.
    fn end_stretch(&mut self) {
        let b = &mut self.build;
        b.rows.push(std::mem::take(&mut b.cur_rows));
        b.text += std::mem::take(&mut b.cur_text);
        let full = b.rows.len() >= self.limits.stretches
            || b.arena.len() >= self.limits.arena
            || b.at.len() >= self.limits.words;
        if full {
            let segment = std::mem::take(&mut self.build);
            self.finished.push(segment.encode());
        }
    }

    /// The segments finished so far, encoded, taken out of the list: a writer stores them as it goes.
    pub fn done(&mut self) -> Vec<Encoded> {
        std::mem::take(&mut self.finished)
    }

    /// The rest: the segment in progress, and the ones before it that `done` has not taken.
    pub fn finish(mut self) -> Vec<Encoded> {
        if self.build.cur_rows > 0 {
            self.end_stretch();
        }
        if !self.build.rows.is_empty() {
            let segment = std::mem::take(&mut self.build);
            self.finished.push(segment.encode());
        }
        self.finished
    }
}

/// A segment read back: its stretches, and where each word is in the sorted blob.
pub struct Segment {
    /// Rows of each stretch, and the first row of each, counted from the segment's first.
    rows: Vec<usize>,
    first: Vec<usize>,
    total: usize,
    unlisted: u64,
    /// Each word's bit s, in the blob's order.
    masks: Vec<u64>,
    /// `\n` word `\n` word … `\n`: a word is found by its bytes, with `\n` on either side as needed.
    blob: Vec<u8>,
    /// Each word's first byte in the blob, and its end: the `\n` after it.
    starts: Vec<u32>,
    ends: Vec<u32>,
}

/// All the stretches' bits of a segment of `n` stretches.
fn mask_all(n: usize) -> u64 {
    if n >= 64 {
        !0
    } else {
        (1u64 << n) - 1
    }
}

fn take<'a>(p: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = at.checked_add(n).filter(|&e| e <= p.len()).context(DAMAGED)?;
    let s = &p[*at..end];
    *at = end;
    Ok(s)
}

fn u32_at(p: &[u8], at: &mut usize) -> Result<u32> {
    Ok(u32::from_le_bytes(take(p, at, 4)?.try_into()?))
}

fn u64_at(p: &[u8], at: &mut usize) -> Result<u64> {
    Ok(u64::from_le_bytes(take(p, at, 8)?.try_into()?))
}

/// The words of the blob: each one's first byte and its end. Every word must be non-empty, short enough, made of word
/// bytes, and strictly after the one before it, so that the search can rely on the order.
fn parse_blob(blob: &[u8], words: usize) -> Result<(Vec<u32>, Vec<u32>)> {
    if blob.first() != Some(&b'\n') {
        bail!(DAMAGED);
    }
    let mut starts = Vec::with_capacity(words);
    let mut ends = Vec::with_capacity(words);
    let mut pos = 1;
    let mut prev: &[u8] = &[];
    for k in 0..words {
        let end = pos + memchr(b'\n', blob.get(pos..).context(DAMAGED)?).context(DAMAGED)?;
        let w = &blob[pos..end];
        let ordered = k == 0 || prev < w;
        if w.is_empty() || w.len() > MAX_WORD || !w.iter().all(|&b| in_word(b)) || !ordered {
            bail!(DAMAGED);
        }
        starts.push(pos as u32);
        ends.push(end as u32);
        prev = w;
        pos = end + 1;
    }
    if pos != blob.len() {
        bail!(DAMAGED);
    }
    Ok((starts, ends))
}

impl Segment {
    /// A segment from its encoded bytes. Any damage is an error; nothing here panics on a bad frame.
    pub fn of(bytes: &[u8]) -> Result<Segment> {
        let mut payload = unframe(bytes)?;
        let mut at = 0;
        let stretches = u32_at(&payload, &mut at)? as usize;
        if !(1..=64).contains(&stretches) {
            bail!("a word list has {stretches} stretches");
        }
        let mut rows = Vec::with_capacity(stretches);
        let mut first = Vec::with_capacity(stretches);
        let mut total = 0usize;
        for _ in 0..stretches {
            let r = u32_at(&payload, &mut at)? as usize;
            if r == 0 {
                bail!(DAMAGED);
            }
            first.push(total);
            total += r;
            rows.push(r);
        }
        let all = mask_all(stretches);
        let unlisted = u64_at(&payload, &mut at)?;
        let words = u32_at(&payload, &mut at)? as usize;
        if unlisted & !all != 0 {
            bail!(DAMAGED);
        }
        let planes = take(&payload, &mut at, words.checked_mul(8).context(DAMAGED)?)?;
        let mut masks = vec![0u64; words];
        for (word, mask) in masks.iter_mut().enumerate() {
            for plane in 0..8 {
                *mask |= (planes[plane * words + word] as u64) << (8 * plane);
            }
        }
        if masks.iter().any(|m| m & !all != 0) {
            bail!(DAMAGED);
        }
        let blob = payload.split_off(at);
        let (starts, ends) = parse_blob(&blob, words)?;
        Ok(Segment { rows, first, total, unlisted, masks, blob, starts, ends })
    }

    pub fn rows(&self) -> usize {
        self.total
    }

    /// The rows that may hold what `ask` asks: ranges from this segment's first row, sorted, touching ones joined.
    pub fn may(&self, ask: &Needle) -> Vec<Range<usize>> {
        let mut mask = mask_all(self.rows.len());
        // Parts are ordered most selective first (`Needle::from_runs`): once no stretch is left, the rest is moot.
        for part in &ask.words {
            mask &= self.found(part, mask) | self.unlisted;
            if mask == 0 {
                break;
            }
        }
        self.ranges(mask)
    }

    fn ranges(&self, mask: u64) -> Vec<Range<usize>> {
        let mut out: Vec<Range<usize>> = Vec::new();
        for s in 0..self.rows.len() {
            if (mask >> s) & 1 == 0 {
                continue;
            }
            let r = self.first[s]..self.first[s] + self.rows[s];
            match out.last_mut() {
                Some(last) if last.end == r.start => last.end = r.end,
                _ => out.push(r),
            }
        }
        out
    }

    /// The stretches holding `part`'s text, stopping once they cover every bit of `want`.
    fn found(&self, part: &Part, want: u64) -> u64 {
        let mut acc = 0u64;
        let mut at = 0usize;
        while let Some(hit) = self.hit(part, at) {
            // A leading `\n` of the needle is the word's own separator: the word starts one byte later. Otherwise the
            // hit is inside a word, since the needle's text is word bytes.
            let p = hit + usize::from(part.starts);
            let Some(i) = self.starts.partition_point(|&s| s as usize <= p).checked_sub(1) else {
                break;
            };
            acc |= self.masks[i];
            if (acc | self.unlisted) & want == want {
                break;
            }
            // Resume at the `\n` that ends this word, not after it: that `\n` may open the next word's needle.
            at = self.ends[i] as usize;
        }
        acc
    }

    fn hit(&self, part: &Part, at: usize) -> Option<usize> {
        match &part.find {
            Find::Exact(f) => f.find(&self.blob[at..]).map(|p| at + p),
            Find::Fold(re) => re.find_at(&self.blob, at).map(|m| m.start()),
        }
    }
}

/// What a pattern asks of a list: its words, the most selective first.
#[derive(Debug)]
pub struct Needle {
    words: Vec<Part>,
}

/// One word a row must hold. `starts`/`ends`: the word's edge is a word's edge in the row (closed), not a cut in the
/// middle of one (open): a closed edge needs the `\n` separator in the list, an open one doesn't.
#[derive(Debug)]
struct Part {
    text: String,
    starts: bool,
    ends: bool,
    find: Find,
}

#[derive(Debug)]
enum Find {
    /// The exact bytes, with the separators the edges ask for.
    Exact(memmem::Finder<'static>),
    /// The same, case folded (ILIKE). Built once, here.
    Fold(Regex),
}

impl Part {
    /// None when a folded part's regex won't build: nothing is asked then.
    fn new(text: &str, starts: bool, ends: bool, fold: bool) -> Option<Part> {
        let edge = |on: bool| if on { "\n" } else { "" };
        let sought = format!("{}{}{}", edge(starts), text, edge(ends));
        let find = if fold {
            Find::Fold(RegexBuilder::new(&regex::escape(&sought)).case_insensitive(true).build().ok()?)
        } else {
            Find::Exact(memmem::Finder::new(&sought).into_owned())
        };
        Some(Part { text: text.to_string(), starts, ends, find })
    }
}

impl Needle {
    /// What a LIKE (or ILIKE, `fold`) pattern asks: `%` and `_` are gaps, `\` before `%`, `_` or `\` is that character,
    /// and any other `\` is a gap too (we don't rely on what the kernel makes of it). None: nothing worth asking.
    pub fn like(pattern: &str, fold: bool) -> Option<Needle> {
        let mut runs: Vec<String> = Vec::new();
        let mut run = String::new();
        let mut chars = pattern.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '%' | '_' => runs.push(std::mem::take(&mut run)),
                '\\' => match chars.peek() {
                    Some(&n @ ('%' | '_' | '\\')) => {
                        chars.next();
                        run.push(n);
                    }
                    _ => runs.push(std::mem::take(&mut run)),
                },
                c => run.push(c),
            }
        }
        runs.push(run);
        Needle::from_runs(&runs, fold)
    }

    /// What a `contains` of `literal` asks: the literal is one run.
    pub fn text(literal: &str, fold: bool) -> Option<Needle> {
        Needle::from_runs(&[literal.to_string()], fold)
    }

    fn from_runs(runs: &[String], fold: bool) -> Option<Needle> {
        let mut words = Vec::new();
        for run in runs {
            let b = run.as_bytes();
            let mut i = 0;
            while i < b.len() {
                if !in_word(b[i]) {
                    i += 1;
                    continue;
                }
                let start = i;
                while i < b.len() && in_word(b[i]) {
                    i += 1;
                }
                // A run's edge is a gap or the pattern's end: open. Next to a separator inside the run: closed.
                let (starts, ends) = (start > 0, i < b.len());
                if (starts && ends) || run[start..i].chars().count() >= MIN_PART {
                    words.push(Part::new(&run[start..i], starts, ends, fold)?);
                }
            }
        }
        if words.is_empty() {
            return None;
        }
        // Closed on both sides first, then longest first: the fewest rows left by the first search.
        words.sort_by_key(|p| (!(p.starts && p.ends), std::cmp::Reverse(p.text.chars().count())));
        Some(Needle { words })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{LargeStringArray, Scalar, StringArray, StringViewArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::compute::kernels::comparison::{ilike, like};
    use datafusion::arrow::datatypes::DataType;
    use std::time::Instant;

    /// A small xorshift: the tests' random numbers, seeded so a failure comes back.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    fn parts(n: &Option<Needle>) -> Vec<(String, bool, bool)> {
        n.as_ref()
            .map(|n| n.words.iter().map(|p| (p.text.clone(), p.starts, p.ends)).collect())
            .unwrap_or_default()
    }

    fn s(t: &str, starts: bool, ends: bool) -> (String, bool, bool) {
        (t.to_string(), starts, ends)
    }

    #[test]
    fn a_needle_is_cut_into_words() {
        let cases: Vec<(&str, Vec<(String, bool, bool)>)> = vec![
            // An open edge is a gap's or the pattern's; a closed one is next to a separator.
            ("%ERR-2471%", vec![s("2471", true, false), s("ERR", false, true)]),
            ("100\\%", vec![s("100", false, true)]),
            ("%-abc-%", vec![s("abc", true, true)]),
            ("%ERROR%", vec![s("ERROR", false, false)]),
            ("a\\_b%", vec![]),
            // Open-edged words under three characters are left out: nothing asked, nothing answered.
            ("%10.25%", vec![]),
            ("a_b%c", vec![]),
            ("%%", vec![]),
            ("%é%", vec![]),
            ("%\\a%", vec![]),
        ];
        for (pattern, want) in cases {
            assert_eq!(parts(&Needle::like(pattern, false)), want, "pattern {pattern:?}");
        }
        assert_eq!(parts(&Needle::text("ERR-2471", false)), vec![s("2471", true, false), s("ERR", false, true)]);
        assert!(Needle::text("", false).is_none());
    }

    #[test]
    fn a_folded_needle_builds_its_regexes_once() {
        let n = Needle::like("%ERR%", true).unwrap();
        assert!(matches!(n.words[0].find, Find::Fold(_)));
    }

    /// Neighbours `abc`, `abcd` and `ABC`: a search for one must not take another, nor skip the word after it.
    #[test]
    fn neighbours_are_told_apart() {
        let col = StringArray::from(vec![Some("abcd"), Some("ABC"), Some("abc"), Some("x-abc-y"), Some("abc abc")]);
        let mut lists = Lists::with(Limits { rows: 1, ..REAL });
        lists.add(&col).unwrap();
        let seg = Segment::of(&lists.finish()[0].whole).unwrap();
        let exact = Needle::text("abc", false).unwrap();
        assert_eq!(seg.may(&exact), vec![0..1, 2..5]);
        let folded = Needle::text("abc", true).unwrap();
        assert_eq!(seg.may(&folded), vec![0..5]);
        // A closed edge asks for the word, so whole words only: rows 2 to 4 hold the word `abc`, row 0 holds `abcd`.
        let whole = Needle::like("% abc %", false).unwrap();
        assert_eq!(seg.may(&whole), vec![2..5]);
        // Folded and closed on both sides: `ABC` counts too.
        let closed = Needle::like("%-abc-%", true).unwrap();
        assert_eq!(seg.may(&closed), vec![1..5]);
        // A word that is only a prefix of a listed one is a superset, never a miss: `abcd` is found by `abc`.
        let inside = Needle::like("%abc%", false).unwrap();
        assert_eq!(seg.may(&inside), vec![0..1, 2..5]);
        // Under three characters and open on both sides: nothing is asked.
        assert!(Needle::like("%ab%", false).is_none());
    }

    fn pieces() -> Vec<String> {
        let mut v: Vec<String> = [
            "ERR", "err", "Err", "2471", "10", "25", "-", " ", ".", "_", "%", "\\", "é", "É", "ß", "ẞ", "\u{212A}", "k", "ſ",
            "s", "İ", "i", "漢", "a", "abc", "ABC", "abcd", "Abcd", "", "\n", "x",
        ]
        .iter()
        .map(|p| p.to_string())
        .collect();
        v.push("q".repeat(300));
        v
    }

    fn random_text(rng: &mut Rng, pieces: &[String]) -> Option<String> {
        if rng.below(8) == 0 {
            return None;
        }
        let mut t = String::new();
        for _ in 0..rng.below(8) {
            t.push_str(&pieces[rng.below(pieces.len())]);
        }
        Some(t)
    }

    /// A pattern in the shape of the ones SQL is asked: pieces, gaps, escapes, and text cut from a real row.
    fn random_pattern(rng: &mut Rng, pieces: &[String], texts: &[Option<String>]) -> String {
        let mut out = String::new();
        for _ in 0..1 + rng.below(4) {
            match rng.below(6) {
                0 => out.push('%'),
                1 => out.push('_'),
                2 => out.push_str(["\\%", "\\_", "\\\\", "\\x", "\\", "\\ "][rng.below(6)]),
                3 => {
                    let rows: Vec<&String> = texts.iter().flatten().collect();
                    if rows.is_empty() {
                        out.push('a');
                        continue;
                    }
                    let t: Vec<char> = rows[rng.below(rows.len())].chars().collect();
                    let a = rng.below(t.len() + 1);
                    let b = a + rng.below(t.len() - a + 1);
                    out.extend(&t[a..b]);
                }
                _ => out.push_str(&pieces[rng.below(pieces.len())]),
            }
        }
        out
    }

    fn lists_of(col: &dyn Array, limits: Limits, rng: &mut Rng) -> Vec<Encoded> {
        let mut lists = Lists::with(limits);
        let mut at = 0;
        while at < col.len() {
            let n = (1 + rng.below(50)).min(col.len() - at);
            lists.add(col.slice(at, n).as_ref()).unwrap();
            at += n;
        }
        let mut out = lists.done();
        out.extend(lists.finish());
        out
    }

    /// The rows of a list may hold what LIKE and ILIKE say they hold: no row that matches is left out.
    #[test]
    fn a_list_never_leaves_out_a_row_that_matches() {
        let pieces = pieces();
        let mut rng = Rng(0x5eed_1234_abcd_0001);
        let mut said = 0;
        for trial in 0..150 {
            let n = 1 + rng.below(300);
            let texts: Vec<Option<String>> = (0..n).map(|_| random_text(&mut rng, &pieces)).collect();
            let col = StringArray::from(texts.clone());
            let limits = Limits {
                rows: 1 + rng.below(20),
                text: 1 + rng.below(200),
                stretches: 1 + rng.below(12),
                arena: 1 + rng.below(2000),
                words: 1 + rng.below(40),
            };
            let encoded = lists_of(&col, limits, &mut rng);
            let segments: Vec<Segment> = encoded.iter().map(|e| Segment::of(&e.whole).unwrap()).collect();
            let common: Vec<Segment> = encoded.iter().map(|e| Segment::of(&e.common).unwrap()).collect();
            assert_eq!(segments.iter().map(Segment::rows).sum::<usize>(), n);
            for _ in 0..25 {
                let pattern = random_pattern(&mut rng, &pieces, &texts);
                for fold in [false, true] {
                    let scalar = Scalar::new(StringArray::from(vec![pattern.as_str()]));
                    let truth = if fold { ilike(&col, &scalar) } else { like(&col, &scalar) }.unwrap();
                    let Some(needle) = Needle::like(&pattern, fold) else { continue };
                    let mut base = 0;
                    for (seg, common) in segments.iter().zip(&common) {
                        let ranges = seg.may(&needle);
                        let fewer = common.may(&needle);
                        assert_eq!(common.rows(), seg.rows());
                        assert!(fewer.iter().all(|f| ranges.iter().any(|g| g.start <= f.start && f.end <= g.end)), "{fewer:?} of the common words, {ranges:?} of all");
                        said += fewer.len();
                        for r in 0..seg.rows() {
                            let row = base + r;
                            if truth.is_valid(row) && truth.value(row) {
                                assert!(
                                    ranges.iter().any(|g| g.contains(&r)),
                                    "trial {trial}: row {row} {:?} matches {pattern:?} (fold {fold}) but its list leaves it out",
                                    texts[row]
                                );
                            }
                        }
                        base += seg.rows();
                    }
                }
            }
        }
        assert!(said > 0, "common words are listed apart");
    }

    /// Utf8, LargeUtf8 and Utf8View make the same list.
    #[test]
    fn the_three_text_types_make_one_list() {
        let pieces = pieces();
        let mut rng = Rng(7);
        let texts: Vec<Option<String>> = (0..400).map(|_| random_text(&mut rng, &pieces)).collect();
        let col = StringArray::from(texts);
        let limits = Limits { rows: 9, text: 90, stretches: 5, arena: 500, words: 30 };
        let all = |lists: Vec<Encoded>| lists.into_iter().map(|e| (e.whole, e.common)).collect::<Vec<_>>();
        let utf8 = all(lists_of(&col, limits, &mut Rng(9)));
        let large = cast(&col, &DataType::LargeUtf8).unwrap();
        let view = cast(&col, &DataType::Utf8View).unwrap();
        assert_eq!(utf8, all(lists_of(large.as_any().downcast_ref::<LargeStringArray>().unwrap(), limits, &mut Rng(9))));
        assert_eq!(utf8, all(lists_of(view.as_any().downcast_ref::<StringViewArray>().unwrap(), limits, &mut Rng(9))));
    }

    #[test]
    fn a_word_in_one_stretch_reads_that_stretch() {
        let col = StringArray::from(vec![Some("alpha one"), Some("one two"), Some("beta"), None, Some("gamma")]);
        let mut lists = Lists::with(Limits { rows: 2, ..REAL });
        lists.add(&col).unwrap();
        let seg = Segment::of(&lists.finish()[0].whole).unwrap();
        assert_eq!(seg.rows(), 5);
        let ask = |t: &str| seg.may(&Needle::text(t, false).unwrap());
        assert_eq!(ask("alpha"), vec![0..2]);
        assert_eq!(ask("two"), vec![0..2]);
        assert_eq!(ask("beta"), vec![2..4]);
        assert_eq!(ask("gamma"), vec![4..5]);
        assert_eq!(ask("zeta"), Vec::<Range<usize>>::new());
    }

    #[test]
    fn a_damaged_list_is_an_error() {
        let col = StringArray::from(vec![Some("alpha one"), Some("one two"), Some("beta"), None, Some("gamma")]);
        let mut lists = Lists::with(Limits { rows: 2, ..REAL });
        lists.add(&col).unwrap();
        let good = lists.finish().remove(0).whole;
        let want = Segment::of(&good).unwrap();
        let probes = ["alpha", "one", "beta", "gamma", "zeta"].map(|t| Needle::text(t, false).unwrap());
        let answers = |seg: &Segment| probes.iter().map(|p| seg.may(p)).collect::<Vec<_>>();
        for cut in 0..good.len() {
            assert!(Segment::of(&good[..cut]).is_err(), "a frame cut at {cut} of {} is read", good.len());
        }
        for i in 0..good.len() {
            for flip in [0x01u8, 0x80, 0xff] {
                let mut bad = good.clone();
                bad[i] ^= flip;
                // Never a panic; an error, or (should a flip pass the checksum) exactly the same list.
                if let Ok(seg) = Segment::of(&bad) {
                    assert_eq!(seg.rows(), want.rows());
                    assert_eq!(answers(&seg), answers(&want), "byte {i} flipped by {flip:#x}");
                }
            }
        }
    }

    /// A measure, not a check: `WORDS_FILE=/path cargo test … measure_words_of_a_file -- --ignored --nocapture`
    /// builds the lists of a file's lines and times the answers over them.
    #[test]
    #[ignore = "a measure over WORDS_FILE"]
    fn measure_words_of_a_file() {
        let Ok(path) = std::env::var("WORDS_FILE") else { return };
        let text = std::fs::read_to_string(path).unwrap();
        let col = StringArray::from(text.lines().map(Some).collect::<Vec<_>>());
        let t = Instant::now();
        let mut lists = Lists::new();
        lists.add(&col).unwrap();
        let mut segments = lists.done();
        segments.extend(lists.finish());
        let secs = t.elapsed().as_secs_f64();
        let list_bytes: usize = segments.iter().map(|e| e.whole.len() + e.common.len()).sum();
        println!(
            "build: {:.1} MB/s over {} rows, {} segments, list {} bytes ({:.2}% of text)",
            text.len() as f64 / 1e6 / secs,
            col.len(),
            segments.len(),
            list_bytes,
            100.0 * list_bytes as f64 / text.len() as f64
        );
        let decoded: Vec<Segment> = segments.iter().map(|e| Segment::of(&e.whole).unwrap()).collect();
        for pattern in ["%blk_%", "%ERROR%", "%Exception%", "%dfs.DataNode%", "%src: /10.250.%"] {
            let needle = Needle::like(pattern, false).unwrap();
            let t = Instant::now();
            let mut asked = 0usize;
            for seg in &decoded {
                asked += seg.may(&needle).iter().map(|r| r.len()).sum::<usize>();
            }
            println!("may {pattern:?}: {:.1} ms, {asked} of {} rows", t.elapsed().as_secs_f64() * 1e3, col.len());
        }
    }
}
