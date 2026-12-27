//! Slicing tables by a key's ranges, so that big tables meet on that key without a shuffle.
//!
//! Data that arrives in order — by time, by an id handed out in sequence — lands in files that
//! each hold a narrow range of it (`DataFile::stats`, kept narrow by `write::write_files` and
//! `tier`'s merges, which keep rows in the order they came). A distributed query can then slice
//! its biggest table by ranges of such a column, cut where its rows split evenly over the nodes,
//! and every other big table it reads by the same ranges of a matching column: node i holds every
//! row of each of them whose key is in range i, and a join, an aggregation or an `EXISTS` on that
//! key runs where the rows already are (`spmd::spread`, `Spread::Ranged`). TPC-H's `lineitem`
//! and `orders`, both in order-key order, meet this way.
//!
//! Each node reads the files that overlap its range and keeps the rows inside it (NULLs go to
//! the first range), so the ranges split a table exactly whatever its files hold. They are only
//! chosen where that is cheap: few files read by two nodes, and the nodes about even.
use pondra_base::sorts::Sorts;
use crate::bounds::Ranged;
use crate::manifest::Manifest;
use crate::spmd::Part;
use crate::store::{Col, DataFile, Lake, TableMeta};
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Expr;
use datafusion::prelude::{ident, lit};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};

/// One node's range of a key: [lo, hi), unbounded where None. The first range also holds NULLs.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Range {
    pub column: String,
    pub lo: Option<String>,
    pub hi: Option<String>,
    /// The column's type, as `parts` knows it: a coordinator that cuts the range again for a lost member's shares
    /// (`within`) reads the keys with it. Never sent: a member is told the range's keys as text.
    #[serde(skip)]
    pub t: Option<DataType>,
}

impl Range {
    /// The rows of a table in this range.
    pub fn expr(&self, t: &DataType) -> Result<Expr> {
        let value = |s: &String| -> Result<Expr> { Ok(lit(ScalarValue::try_from_string(s.clone(), t)?)) };
        let c = || ident(&self.column);
        Ok(match (&self.lo, &self.hi) {
            (None, None) => lit(true),
            (None, Some(hi)) => c().lt(value(hi)?).or(c().is_null()),
            (Some(lo), None) => c().gt_eq(value(lo)?),
            (Some(lo), Some(hi)) => c().gt_eq(value(lo)?).and(c().lt(value(hi)?)),
        })
    }

    /// Are all the rows of file `f` in this range, by the values the catalog keeps of it? Such a file is read as it is, nothing sifted out.
    pub fn holds(&self, f: &DataFile, t: &DataType) -> bool {
        let at = |s: &Option<String>| s.as_ref().map(|s| ScalarValue::try_from_string(s.clone(), t)).transpose();
        let span = spans(&[Piece::File(f.clone())], &self.column, t).and_then(|mut spans| spans.pop());
        let (Some(s), Ok(lo), Ok(hi)) = (span, at(&self.lo), at(&self.hi)) else { return false };
        (lo.is_none() || !s.nulls) && lo.is_none_or(|lo| s.lo >= lo) && hi.is_none_or(|hi| s.hi < hi) // (the first range holds the NULLs)
    }

    /// Share `j` of the `cuts.len() + 1` the cuts make of this range: from its own `lo` (or the cut before), to its own
    /// `hi` (or the cut after). Only the first share has no `lo`, so only it holds the NULLs.
    pub fn share(&self, cuts: &[String], j: usize) -> Range {
        Range {
            column: self.column.clone(),
            lo: if j == 0 { self.lo.clone() } else { Some(cuts[j - 1].clone()) },
            hi: if j == cuts.len() { self.hi.clone() } else { Some(cuts[j].clone()) },
            t: self.t.clone(),
        }
    }
}

/// How a query's big tables are sliced: where the ranges are cut, and each table's column.
pub struct Scheme {
    cuts: Vec<ScalarValue>,
    pub columns: BTreeMap<String, String>,
}

/// A piece of a table: a file, or a sealed manifest of them.
#[derive(Clone)]
enum Piece {
    File(DataFile),
    Sealed(Manifest),
}

impl Piece {
    /// What it weighs beside the table's others: its rows. (Its bytes say less: a few late rows' file is mostly footer, and
    /// numbers in order pack to almost nothing, so that file weighed as a fiftieth of a table it holds a hundred-thousandth of,
    /// and no cut was even: ADR-097.)
    fn rows(&self) -> u64 {
        match self { Piece::File(f) => f.rows, Piece::Sealed(m) => m.rows }.max(1)
    }
    fn ranged(&self) -> &dyn Ranged {
        match self { Piece::File(f) => f, Piece::Sealed(m) => m }
    }
    /// Whether it may hold a NULL in `column` (not knowing counts as yes).
    fn nulls(&self, column: &str) -> bool {
        let n = match self { Piece::File(f) => &f.nulls, Piece::Sealed(m) => &m.nulls };
        n.as_ref().is_none_or(|n| n.iter().any(|c| c == column))
    }
}

/// A piece and the range of a column it holds; whether it may hold NULLs in it too (the first
/// range's rows, so the first node reads it as well).
struct Span {
    piece: Piece,
    lo: ScalarValue,
    hi: ScalarValue,
    nulls: bool,
    /// The piece's rows, as `cuts` and `cost` spread them (`clipped` shrinks them to the part kept).
    rows: u64,
}

impl Span {
    /// The part of it in [lo, hi) (`within`): None when its keys lie past the range, though its NULLs be the first range's: they
    /// say nothing of where to cut. For whole numbers the keys are cut to the range, and the rows shrink with them (at least
    /// 1), as `cuts` and `cost` spread a piece's whole numbers evenly over its range; other types keep theirs, their cuts
    /// being where a piece starts.
    fn clipped(mut self, lo: Option<&ScalarValue>, hi: Option<&ScalarValue>) -> Option<Span> {
        if hi.is_some_and(|h| self.lo >= *h) || lo.is_some_and(|l| self.hi < *l) {
            return None;
        }
        if self.lo.data_type().is_integer() {
            let (a, b) = (int(&self.lo)?, int(&self.hi)?);
            let from = lo.and_then(int).map_or(a, |l| a.max(l));
            let to = hi.and_then(int).map_or(b, |h| b.min(h - 1));
            let share = (to - from + 1) as f64 / (b - a + 1) as f64;
            self.rows = ((self.rows as f64 * share) as u64).max(1);
            self.lo = whole(from, &self.lo.data_type())?;
            self.hi = whole(to, &self.hi.data_type())?;
        }
        Some(self)
    }
}

/// A table's pieces: its files, and its manifests whole when there are enough of them to go
/// round (as `spmd::deal` deals them).
async fn pieces(lake: &Lake, meta: &TableMeta, n: usize) -> Result<Vec<Piece>> {
    let manifests = crate::manifest::list(lake, meta).await?;
    let mut out: Vec<Piece> = meta.files.iter().cloned().map(Piece::File).collect();
    if manifests.len() >= 4 * n {
        out.extend(manifests.into_iter().map(Piece::Sealed));
        return Ok(out);
    }
    for m in manifests {
        out.extend(crate::manifest::files(lake, &m).await?.into_iter().map(Piece::File));
    }
    Ok(out)
}

/// Every piece with its range of `column` (None if any piece has none: its rows could be anywhere).
fn spans(pieces: &[Piece], column: &str, t: &DataType) -> Option<Vec<Span>> {
    let mut out: Vec<Span> = pieces.iter().map(|p| {
        let (lo, hi) = p.ranged().range(column, t)?;
        Some(Span { piece: p.clone(), lo, hi, nulls: p.nulls(column), rows: p.rows() })
    }).collect::<Option<_>>()?;
    out.order_by(|a, b| a.lo.partial_cmp(&b.lo).unwrap_or(Ordering::Equal));
    Some(out)
}

/// Where to cut the biggest table's pieces into `n` ranges of about equal rows: where a piece
/// starts, or — for whole numbers, when a piece is too big to leave whole — inside it, as if its
/// values were spread evenly.
fn cuts(spans: &[Span], n: usize) -> Option<Vec<ScalarValue>> {
    let total: u64 = spans.iter().map(|s| s.rows).sum();
    let (mut out, mut before): (Vec<ScalarValue>, u64) = (vec![], 0);
    for s in spans {
        let rows = s.rows;
        while out.len() + 1 < n {
            let want = total * (out.len() as u64 + 1) / n as u64; // (rows before the next cut)
            let cut = match want {
                w if w <= before => s.lo.clone(),
                w if w < before + rows && s.lo.data_type().is_integer() => {
                    let (lo, hi) = (int(&s.lo)?, int(&s.hi)?);
                    let at = lo + ((hi - lo) as f64 * (w - before) as f64 / rows as f64) as i128;
                    whole(at.max(lo + 1), &s.lo.data_type())?
                }
                _ => break,
            };
            if out.last().is_some_and(|l| l.partial_cmp(&cut) != Some(Ordering::Less)) {
                return None; // (two cuts at one value: too few distinct keys to go round)
            }
            out.push(cut);
        }
        before += rows;
    }
    (out.len() + 1 == n).then_some(out)
}

/// A whole number, wide enough that the distance between any two is one too: a hash kept as BIGINT spans the whole type.
fn int(v: &ScalarValue) -> Option<i128> {
    match v.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(Some(x)) => Some(x.into()),
        _ => None,
    }
}

/// `x` as a value of column type `t`.
fn whole(x: i128, t: &DataType) -> Option<ScalarValue> { ScalarValue::Int64(Some(x.try_into().ok()?)).cast_to(t).ok() }

/// What slicing a table's pieces by `cuts` costs: the rows every node reads, over the table's
/// (a piece two ranges share is read twice), and the most any node keeps, as a share of all
/// (splitting a piece's whole numbers evenly over its range).
fn cost(spans: &[Span], cuts: &[ScalarValue]) -> (f64, f64) {
    let n = cuts.len() + 1;
    let total: u64 = spans.iter().map(|s| s.rows).sum();
    let (mut read, mut kept) = (0f64, vec![0f64; n]);
    for s in spans {
        let nodes: Vec<usize> = (0..n).filter(|&i| overlaps(s, cuts, i)).collect();
        read += (s.rows * nodes.len() as u64) as f64;
        let (lo, hi) = (int(&s.lo), int(&s.hi));
        for &i in &nodes {
            let share = match (lo, hi) {
                (Some(lo), Some(hi)) if hi > lo => {
                    let a = if i == 0 { lo } else { int(&cuts[i - 1]).unwrap_or(lo).max(lo) };
                    let b = if i + 1 == n { hi + 1 } else { int(&cuts[i]).unwrap_or(hi).min(hi + 1) };
                    (b - a).max(0) as f64 / (hi + 1 - lo) as f64
                }
                _ => 1.0 / nodes.len() as f64,
            };
            kept[i] += s.rows as f64 * share;
        }
    }
    (read / total as f64, kept.iter().cloned().fold(0.0, f64::max) / total as f64)
}

/// The most a table's slicing may read, over its size: each cut through one piece (its biggest),
/// which both nodes read — and nothing more, which is what files that each hold a narrow range of
/// the key give. (Files holding all of it would be read by every node.)
fn straddled(spans: &[Span], n: usize) -> f64 {
    let total: u64 = spans.iter().map(|s| s.rows).sum();
    let biggest = spans.iter().map(|s| s.rows).max().unwrap_or(0);
    1.0 + (n - 1) as f64 * biggest as f64 / total.max(1) as f64 + 0.01
}

/// Whether a piece can hold rows of range `i` (between cut i-1 and cut i; the first one also
/// holds the NULLs).
fn overlaps(s: &Span, cuts: &[ScalarValue], i: usize) -> bool {
    let after_lo = i == 0 || s.hi.partial_cmp(&cuts[i - 1]) != Some(Ordering::Less);
    let before_hi = i == cuts.len() || s.lo.partial_cmp(&cuts[i]) == Some(Ordering::Less);
    (after_lo && before_hi) || (i == 0 && s.nulls)
}

/// The columns of `meta` a query can be sliced by: named in its text (by SQL's names), with an order that is their files'
/// too (`text_in_order`). Their stored names: files' ranges and a slice's scan know them so (ADR-022).
fn named(meta: &TableMeta, words: &HashSet<String>) -> Result<Vec<(String, DataType)>> {
    let schema = meta.read_schema()?;
    let key = |t: &DataType, c: &Col| match t {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Decimal128(..) => true,
        DataType::Utf8 | DataType::Utf8View => text_in_order(c),
        t => t.is_integer(),
    };
    let live = |f: &Field| meta.col(f.name()).is_some_and(|c| !c.dropped && words.contains(&c.name.to_lowercase()) && key(f.data_type(), c));
    Ok(schema.fields().iter().filter(|f| live(f)).map(|f| (f.name().clone(), f.data_type().clone())).collect())
}

/// Does SQL order a text column as its files do, by its bytes: a text, a VARCHAR(n) and a UUID. (An enum's labels have an
/// order of their own, and so has a jsonb: 10 is after 9 there.)
fn text_in_order(c: &Col) -> bool { c.labels.is_none() && c.held.as_deref().is_none_or(|t| t == "uuid" || t.starts_with("varchar")) }

/// How to slice a query's big tables by ranges (the biggest one first in `tables`), or None
/// when its biggest table has no column whose files hold narrow ranges of it. Every other table
/// is sliced by the same ranges of a column of the same type, if that reads it at most about
/// twice over and leaves no node much more than its share; else by size, as before.
pub async fn scheme(lake: &Lake, sql: &str, tables: &[(String, TableMeta)], n: usize) -> Result<Option<Scheme>> {
    let words: HashSet<String> = sql.split(|c: char| !(c.is_alphanumeric() || c == '_')).map(str::to_lowercase).collect();
    let Some((main, meta)) = tables.first() else { return Ok(None) };
    let main_pieces = pieces(lake, meta, n).await?;
    let mut best: Option<(f64, String, DataType, Vec<ScalarValue>)> = None;
    for (column, t) in named(meta, &words)? {
        let Some(spans) = spans(&main_pieces, &column, &t) else { continue };
        // (cuts are sent as text: a string too long to write down whole can't be one)
        let Some(cuts) = cuts(&spans, n).filter(|c| c.iter().all(|c| crate::manifest::text(c).is_some())) else { continue };
        let (read, _) = cost(&spans, &cuts);
        if read <= straddled(&spans, n) && best.as_ref().is_none_or(|b| read < b.0) {
            best = Some((read, column, t, cuts));
        }
    }
    let Some((_, column, t, cuts)) = best else { return Ok(None) };
    let mut columns = BTreeMap::from([(main.clone(), column)]);
    for (name, meta) in &tables[1..] {
        let theirs = pieces(lake, meta, n).await?;
        let mut pick: Option<(f64, String)> = None;
        for (column, _) in named(meta, &words)?.into_iter().filter(|(_, ct)| *ct == t) {
            let Some(spans) = spans(&theirs, &column, &t) else { continue };
            let (read, most) = cost(&spans, &cuts);
            if read <= straddled(&spans, n).max(2.0) && most <= 1.5 / n as f64 && pick.as_ref().is_none_or(|p| read < p.0) {
                pick = Some((read, column));
            }
        }
        if let Some((_, column)) = pick {
            columns.insert(name.clone(), column);
        }
    }
    Ok(Some(Scheme { cuts, columns }))
}

/// A table's parts by the scheme's ranges, one per node: the pieces overlapping its range (a
/// piece at a cut goes to both sides; each keeps its own rows), and the log tail for every node,
/// which each reads through its range.
pub async fn parts(lake: &Lake, meta: &TableMeta, table: &str, scheme: &Scheme, n: usize, tail: (u64, u64)) -> Result<Vec<Part>> {
    let column = &scheme.columns[table];
    let schema = meta.read_schema()?;
    let t = schema.field_with_name(column)?.data_type().clone();
    let spans = spans(&pieces(lake, meta, n).await?, column, &t).context("a piece without a range")?;
    let cuts: Vec<String> = scheme.cuts.iter().map(|c| crate::manifest::text(c).context("a cut that can't be written down")).collect::<Result<_>>()?;
    Ok((0..n).map(|i| {
        let mut part = Part { table: table.into(), tail: Some(tail), purged: meta.purged(), ..Default::default() };
        for s in spans.iter().filter(|s| overlaps(s, &scheme.cuts, i)) {
            match &s.piece {
                Piece::File(f) => part.files.push(f.clone()),
                Piece::Sealed(m) => part.manifests.push(m.clone()),
            }
        }
        let lo = (i > 0).then(|| cuts[i - 1].clone());
        let hi = (i + 1 < n).then(|| cuts[i].clone());
        part.range = Some(Range { column: column.clone(), lo, hi, t: Some(t.clone()) });
        part
    }).collect())
}

/// Where to cut the range a lost member's `parts` share into `k`, for the live members that each play a share of its scans:
/// at the `k - 1` keys that split its biggest table's rows in the range evenly (`cuts`), the same keys for every table, so
/// what met in the range meets in each share. None: too few distinct keys to go round.
pub fn within(parts: &[&Part], k: usize) -> Option<Vec<String>> {
    let biggest = parts.iter().max_by_key(|p| part_bytes(p))?;
    let r = biggest.range.as_ref()?;
    let t = r.t.as_ref()?;
    let lo = r.lo.as_ref().map(|s| ScalarValue::try_from_string(s.clone(), t)).transpose().ok()?;
    let hi = r.hi.as_ref().map(|s| ScalarValue::try_from_string(s.clone(), t)).transpose().ok()?;
    let files = biggest.files.iter().cloned().map(Piece::File);
    let pieces: Vec<Piece> = files.chain(biggest.manifests.iter().cloned().map(Piece::Sealed)).collect();
    let clip = |s: Span| s.clipped(lo.as_ref(), hi.as_ref());
    let kept: Vec<Span> = spans(&pieces, &r.column, t)?.into_iter().filter_map(clip).collect();
    let cut = cuts(&kept, k)?;
    let inside = |c: &ScalarValue| lo.as_ref().is_none_or(|l| c > l) && hi.as_ref().is_none_or(|h| c < h);
    if !cut.iter().all(inside) {
        return None; // (a cut at the range's end would give a share the next member's rows)
    }
    cut.iter().map(crate::manifest::text).collect()
}

/// A part's bytes in its files and manifests.
fn part_bytes(p: &Part) -> u64 {
    p.files.iter().map(|f| f.bytes).sum::<u64>() + p.manifests.iter().map(|m| m.bytes).sum::<u64>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::TimeUnit;

    /// A file of `rows` rows holding keys `lo` to `hi` of column `k` (as the catalog keeps them, as text), and whether it holds
    /// NULLs.
    fn file(lo: &str, hi: &str, rows: u64, nulls: bool) -> DataFile {
        DataFile {
            path: format!("{lo}.parquet"),
            rows,
            bytes: 2_000 + rows / 10, // (a footer, and numbers packed)
            stats: [("k".to_string(), (lo.to_string(), hi.to_string()))].into_iter().collect(),
            nulls: Some(if nulls { vec!["k".to_string()] } else { vec![] }),
            ..Default::default()
        }
    }

    /// A part of table `t` holding `files`, ranged over column `k` by `lo` and `hi`.
    fn ranged(lo: Option<&str>, hi: Option<&str>, t: DataType, files: Vec<DataFile>) -> Part {
        let range = Range { column: "k".into(), lo: lo.map(String::from), hi: hi.map(String::from), t: Some(t) };
        Part { table: "t".into(), files, range: Some(range), ..Default::default() }
    }

    /// A table is sliced by whole numbers and by texts whose files are in SQL's order, never by a jsonb or an enum.
    #[test]
    fn a_text_slices_a_table_where_its_bytes_are_in_order() {
        let text = |c: &str| (c.to_string(), "Utf8".to_string());
        let columns = vec![("n".to_string(), "Int64".to_string()), text("k"), text("u"), text("v"), text("doc"), text("mood")];
        let sql_types = [("u", "uuid"), ("v", "varchar(9)"), ("doc", "jsonb")].map(|(c, t)| (c.to_string(), t.to_string())).into();
        let enums = [("mood".to_string(), crate::types::Enum { of: None, labels: vec!["sad".into(), "ok".into()] })].into();
        let meta = TableMeta::made(crate::store::Made { columns, sql_types, enums, ..Default::default() });
        let words = ["n", "k", "u", "v", "doc", "mood"].map(String::from).into();
        assert_eq!(named(&meta, &words).unwrap().into_iter().map(|(c, _)| c).collect::<Vec<_>>(), ["n", "k", "u", "v"]);
    }

    /// Only a file whose rows are all in the range is read with nothing sifted out: not one that a cut goes through, one that may hold
    /// NULLs in a range after the first, nor one that doesn't say what it holds.
    #[test]
    fn a_file_within_a_range_is_held_whole() {
        let range = |lo: Option<&str>, hi: Option<&str>| Range { column: "k".into(), lo: lo.map(Into::into), hi: hi.map(Into::into), t: None };
        let held = |r: &Range, lo, hi, nulls| r.holds(&file(lo, hi, 9, nulls), &DataType::Int64);
        let (first, second, last) = (range(None, Some("10")), range(Some("10"), Some("20")), range(Some("20"), None));
        assert!(held(&first, "1", "9", false) && held(&first, "1", "9", true) && !held(&first, "1", "10", false), "the first holds the NULLs, and no cut's own key");
        assert!(held(&second, "10", "19", false) && !held(&second, "10", "20", false) && !held(&second, "9", "19", false) && !held(&second, "10", "19", true));
        assert!(held(&last, "20", "99", false) && !held(&last, "19", "99", false));
        assert!(second.holds(&file("100", "2", 9, false), &DataType::Utf8View) && !second.holds(&file("10", "3", 9, false), &DataType::Utf8View), "texts by their bytes: '100' is after '10', '2' before '20'");
        assert!(!second.holds(&DataFile { stats: Default::default(), ..file("10", "19", 9, false) }, &DataType::Int64), "one that says nothing");
    }

    /// A range cut again covers it once: its shares meet end to end, the first `lo` and the last `hi` are the range's own,
    /// every cut lies strictly inside it, and the shares' keys are about even. Three files of whole numbers, the middle one
    /// inside the range and the last straddling its end, with the range open below, above, or at both ends. A file kept
    /// only for its NULLs past the range's end moves no cut; a timestamp column is cut where a file starts; one distinct
    /// key gives no cut at all.
    #[test]
    fn a_range_cut_again_covers_it_once() {
        let files = || vec![file("0", "99", 100, false), file("100", "199", 100, false), file("200", "299", 100, false)];
        let key = |s: &Option<String>, unbounded: i64| s.as_ref().map_or(unbounded, |v| v.parse::<i64>().unwrap());
        for (lo, hi) in [(None, Some("250")), (Some("50"), Some("250")), (Some("50"), None)] {
            let part = ranged(lo, hi, DataType::Int64, files());
            let r = part.range.clone().unwrap();
            let cuts = within(&[&part], 3).expect("a cut for three shares");
            assert_eq!(cuts.len(), 2, "{cuts:?}");
            let shares: Vec<Range> = (0..3).map(|j| r.share(&cuts, j)).collect();
            assert_eq!(shares[0].lo, r.lo, "the first share takes the range's own lo: {shares:?}");
            assert_eq!(shares[2].hi, r.hi, "the last share takes the range's own hi: {shares:?}");
            assert!(shares.windows(2).all(|w| w[0].hi == w[1].lo), "the shares meet end to end: {shares:?}");
            for c in &cuts {
                let c = c.parse::<i64>().unwrap();
                assert!(c > key(&r.lo, i64::MIN) && c < key(&r.hi, i64::MAX), "cut {c} lies strictly inside {r:?}");
            }
            for s in &shares {
                let width = key(&s.hi, 300) - key(&s.lo, 0);
                assert!((60..=90).contains(&width), "about a third of the keys each: {shares:?}");
            }
        }

        // (a file of hashes kept as BIGINT: its keys span the whole type, whose width an i64 can't hold)
        let hashes = vec![file(&i64::MIN.to_string(), &i64::MAX.to_string(), 100, false)];
        assert_eq!(within(&[&ranged(None, None, DataType::Int64, hashes.clone())], 2), Some(vec!["0".to_string()]));
        let half = within(&[&ranged(Some("0"), None, DataType::Int64, hashes)], 2).expect("a cut inside the upper half");
        assert!((half[0].parse::<i64>().unwrap() - (1 << 62)).abs() < 1 << 40, "{half:?}");

        let mut with_nulls = files();
        with_nulls.push(file("300", "310", 100, true));
        let plain = ranged(None, Some("250"), DataType::Int64, files());
        let kept = ranged(None, Some("250"), DataType::Int64, with_nulls);
        assert_eq!(within(&[&plain], 2), Some(vec!["124".to_string()]));
        assert_eq!(within(&[&kept], 2), within(&[&plain], 2), "a NULL-only file past the range's end moves no cut");

        let t = DataType::Timestamp(TimeUnit::Microsecond, None);
        let stamps = vec![
            file("2024-01-01T00:00:00", "2024-01-01T23:59:59", 100, false),
            file("2024-01-02T00:00:00", "2024-01-02T23:59:59", 100, false),
            file("2024-01-03T00:00:00", "2024-01-03T23:59:59", 100, false),
        ];
        let cut = within(&[&ranged(None, None, t.clone(), stamps)], 2).expect("a cut where a file starts");
        let at = |s: &str| ScalarValue::try_from_string(s.to_string(), &t).unwrap();
        assert_eq!(at(cut[0].as_str()), at("2024-01-03T00:00:00"), "{cut:?}");

        let same = vec![file("5", "5", 100, false), file("5", "5", 100, false), file("5", "5", 100, false)];
        assert_eq!(within(&[&ranged(None, None, DataType::Int64, same)], 3), None, "one distinct key: no cut goes round");
    }

    /// A few late rows, one of them with no key, in a file that is mostly footer: the first range reads it for its NULL and the
    /// last for its keys, and the table is cut by its key's ranges all the same. By the files' bytes it was read too much over,
    /// and by none (12-23: `harness.py scale`, once numbers were packed, ADR-097).
    #[test]
    fn a_small_file_of_late_rows_leaves_a_table_cut_by_ranges() {
        let mut files: Vec<DataFile> = (0..4).map(|i| file(&(i * 50_000 + 1).to_string(), &((i + 1) * 50_000).to_string(), 200_000, false)).collect();
        files.push(file("200001", "200060", 200, true));
        let spans = |files: &[DataFile]| spans(&files.iter().cloned().map(Piece::File).collect::<Vec<_>>(), "k", &DataType::Int64).unwrap();
        let li = spans(&files);
        let cuts = cuts(&li, 3).expect("whole numbers are cut inside a file");
        assert!(cost(&li, &cuts).0 <= straddled(&li, 3), "read {} of {} times", cost(&li, &cuts).0, straddled(&li, 3));
        // (the table it is joined with, a quarter of its rows: no node gets much more than its share)
        let o: Vec<DataFile> = files.iter().map(|f| DataFile { rows: f.rows / 4, bytes: 2_000 + f.rows / 40, ..f.clone() }).collect();
        assert!(cost(&spans(&o), &cuts).1 <= 1.5 / 3.0);
    }
}
