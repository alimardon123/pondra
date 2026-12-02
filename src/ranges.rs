//! Slicing tables by a key's ranges, so that big tables meet on that key without a shuffle.
//!
//! Data that arrives in order — by time, by an id handed out in sequence — lands in files that
//! each hold a narrow range of it (`DataFile::stats`, kept narrow by `write::write_files` and
//! `tier`'s merges, which keep rows in the order they came). A distributed query can then slice
//! its biggest table by ranges of such a column, cut where its bytes split evenly, and every other
//! big table it reads by the same ranges of a matching column: node i holds every row of each of
//! them whose key is in one of its ranges, and a join, an aggregation or an `EXISTS` on that key
//! runs where the rows already are (`spmd::spread`, `Spread::Ranged`). TPC-H's `lineitem` and
//! `orders`, both in order-key order, meet this way.
//!
//! The ranges go to the nodes in turn — range j to node j mod n, up to four a node — not one
//! stretch a node: a key handed out in time order keeps, under a filter on time, one window of
//! itself, which in turn spreads over every node and in one stretch was one node's (TPC-DS q72's
//! `catalog_sales` by `cs_order_number`, one year of five: 4.8 M rows, 1.0 M and none).
//!
//! Each node reads the files that overlap its ranges and keeps the rows inside them (NULLs go to
//! the first range), so the ranges split a table exactly whatever its files hold. They are only
//! chosen where that is cheap: few files read by two nodes, and the nodes about even.
use crate::bounds::Ranged;
use crate::manifest::Manifest;
use crate::spmd::Part;
use crate::store::{DataFile, Lake, TableMeta};
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Expr;
use datafusion::prelude::{ident, lit};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};

/// One node's ranges of a key: each [lo, hi), unbounded where None. The first range (unbounded below) also holds NULLs.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Range {
    pub column: String,
    pub spans: Vec<(Option<String>, Option<String>)>,
}

impl Range {
    /// The rows of a table in these ranges.
    pub fn expr(&self, t: &DataType) -> Result<Expr> {
        let value = |s: &String| -> Result<Expr> { Ok(lit(ScalarValue::try_from_string(s.clone(), t)?)) };
        let c = || ident(&self.column);
        let one = |(lo, hi): &(Option<String>, Option<String>)| -> Result<Expr> {
            Ok(match (lo, hi) {
                (None, None) => lit(true),
                (None, Some(hi)) => c().lt(value(hi)?).or(c().is_null()),
                (Some(lo), None) => c().gt_eq(value(lo)?),
                (Some(lo), Some(hi)) => c().gt_eq(value(lo)?).and(c().lt(value(hi)?)),
            })
        };
        self.spans.iter().map(one).reduce(|a, b| Ok(a?.or(b?))).unwrap_or(Ok(lit(false)))
    }
}

/// How a query's big tables are sliced: where the ranges are cut (range j, between cut j-1 and cut j, is node j mod n's),
/// and each table's column.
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
    fn bytes(&self) -> u64 {
        match self { Piece::File(f) => f.bytes, Piece::Sealed(m) => m.bytes }.max(1)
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
        Some(Span { piece: p.clone(), lo, hi, nulls: p.nulls(column) })
    }).collect::<Option<_>>()?;
    out.sort_by(|a, b| a.lo.partial_cmp(&b.lo).unwrap_or(Ordering::Equal));
    Some(out)
}

/// Where to cut the biggest table's pieces into `m` ranges of about equal bytes: where a piece
/// starts, or — for whole numbers, when a piece is too big to leave whole — inside it, as if its
/// values were spread evenly.
fn cuts(spans: &[Span], m: usize) -> Option<Vec<ScalarValue>> {
    let total: u64 = spans.iter().map(|s| s.piece.bytes()).sum();
    let (mut out, mut before): (Vec<ScalarValue>, u64) = (vec![], 0);
    for s in spans {
        let bytes = s.piece.bytes();
        while out.len() + 1 < m {
            let want = total * (out.len() as u64 + 1) / m as u64; // (bytes before the next cut)
            let cut = match want {
                w if w <= before => s.lo.clone(),
                w if w < before + bytes && s.lo.data_type().is_integer() => {
                    let (lo, hi) = (int(&s.lo)?, int(&s.hi)?);
                    let at = lo + ((hi - lo) as f64 * (w - before) as f64 / bytes as f64) as i64;
                    ScalarValue::Int64(Some(at.max(lo + 1))).cast_to(&s.lo.data_type()).ok()?
                }
                _ => break,
            };
            if out.last().is_some_and(|l| l.partial_cmp(&cut) != Some(Ordering::Less)) {
                return None; // (two cuts at one value: too few distinct keys to go round)
            }
            out.push(cut);
        }
        before += bytes;
    }
    (out.len() + 1 == m).then_some(out)
}

fn int(v: &ScalarValue) -> Option<i64> {
    match v.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(Some(x)) => Some(x),
        _ => None,
    }
}

/// What slicing a table's pieces by `cuts` over `n` nodes costs: the bytes every node reads, over the table's (a piece
/// two nodes' ranges share is read twice), and the most any node keeps, as a share of all (splitting a piece's whole
/// numbers evenly over its range).
fn cost(spans: &[Span], cuts: &[ScalarValue], n: usize) -> (f64, f64) {
    let m = cuts.len() + 1;
    let total: u64 = spans.iter().map(|s| s.piece.bytes()).sum();
    let (mut read, mut kept) = (0f64, vec![0f64; n]);
    for s in spans {
        let ranges: Vec<usize> = (0..m).filter(|&j| overlaps(s, cuts, j)).collect();
        read += (s.piece.bytes() * ranges.iter().map(|j| j % n).collect::<HashSet<_>>().len() as u64) as f64;
        let (lo, hi) = (int(&s.lo), int(&s.hi));
        for &j in &ranges {
            let share = match (lo, hi) {
                (Some(lo), Some(hi)) if hi > lo => {
                    let a = if j == 0 { lo } else { int(&cuts[j - 1]).unwrap_or(lo).max(lo) };
                    let b = if j + 1 == m { hi + 1 } else { int(&cuts[j]).unwrap_or(hi).min(hi + 1) };
                    (b - a).max(0) as f64 / (hi + 1 - lo) as f64
                }
                _ => 1.0 / ranges.len() as f64,
            };
            kept[j % n] += s.piece.bytes() as f64 * share;
        }
    }
    (read / total as f64, kept.iter().cloned().fold(0.0, f64::max) / total as f64)
}

/// How many ranges `n` nodes' slicing of a table of `pieces` cuts: up to four a node, in turn (range j is node j mod n's),
/// so that a window of the key spreads over the nodes; but no more than about one a piece, so that a node's ranges
/// mostly hold whole pieces of its own, not a share of more of them.
fn ranges(pieces: usize, n: usize) -> usize {
    n * (pieces / n.max(1)).clamp(1, 4)
}

/// The most a table's slicing by `m` ranges may read, over its size: each cut through one piece (its biggest), which
/// the nodes on both sides read — and nothing more, which is what files that each hold a narrow range of the key give.
/// (Files holding all of it would be read by every node.)
fn straddled(spans: &[Span], m: usize) -> f64 {
    let total: u64 = spans.iter().map(|s| s.piece.bytes()).sum();
    let biggest = spans.iter().map(|s| s.piece.bytes()).max().unwrap_or(0);
    1.0 + (m - 1) as f64 * biggest as f64 / total.max(1) as f64 + 0.01
}

/// Whether a piece can hold rows of range `j` (between cut j-1 and cut j; the first one also
/// holds the NULLs).
fn overlaps(s: &Span, cuts: &[ScalarValue], j: usize) -> bool {
    let after_lo = j == 0 || s.hi.partial_cmp(&cuts[j - 1]) != Some(Ordering::Less);
    let before_hi = j == cuts.len() || s.lo.partial_cmp(&cuts[j]) == Some(Ordering::Less);
    (after_lo && before_hi) || (j == 0 && s.nulls)
}

/// The columns of `meta` a query can be sliced by: named in its text (by SQL's names), with an
/// order. Their stored names: files' ranges and a slice's scan know them so (ADR-022).
fn named(meta: &TableMeta, words: &HashSet<String>) -> Result<Vec<(String, DataType)>> {
    let schema = meta.read_schema()?;
    let key = |t: &DataType| t.is_integer() || matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Decimal128(..) | DataType::Utf8);
    let live = |c: &String| meta.col(c).is_some_and(|c| !c.dropped && words.contains(&c.name.to_lowercase()));
    Ok(schema.fields().iter().filter(|f| live(f.name()) && key(f.data_type())).map(|f| (f.name().clone(), f.data_type().clone())).collect())
}

/// How to slice a query's big tables by ranges (the biggest one first in `tables`), or None
/// when its biggest table has no column whose files hold narrow ranges of it. Every other table
/// is sliced by the same ranges of a column of the same type, if that reads it at most about
/// twice over and leaves no node much more than its share; else by size, as before.
pub async fn scheme(lake: &Lake, sql: &str, tables: &[(String, TableMeta)], n: usize) -> Result<Option<Scheme>> {
    let words: HashSet<String> = sql.split(|c: char| !(c.is_alphanumeric() || c == '_')).map(str::to_lowercase).collect();
    let Some((main, meta)) = tables.first() else { return Ok(None) };
    let main_pieces = pieces(lake, meta, n).await?;
    let mut best: Option<(f64, String, DataType)> = None;
    for (column, t) in named(meta, &words)? {
        let Some(spans) = spans(&main_pieces, &column, &t) else { continue };
        let Some(cuts) = cut(&spans, n) else { continue };
        let (read, _) = cost(&spans, &cuts, n);
        if read <= straddled(&spans, n) && best.as_ref().is_none_or(|b| read < b.0) {
            best = Some((read, column, t));
        }
    }
    let Some((_, column, t)) = best else { return Ok(None) };
    let mut others = vec![];
    for (name, meta) in &tables[1..] {
        let theirs = pieces(lake, meta, n).await?;
        others.push((name.clone(), named(meta, &words)?.into_iter().filter(|(_, ct)| *ct == t).filter_map(|(c, _)| Some((c.clone(), spans(&theirs, &c, &t)?))).collect()));
    }
    let main_spans = spans(&main_pieces, &column, &t).context("a piece without a range")?;
    Ok(choose((main, &column, &main_spans), &others, n, crate::skew::broadcast_bytes()))
}

/// `cuts`, if each can be sent as text (a string too long to write down whole can't be one).
fn cut(spans: &[Span], m: usize) -> Option<Vec<ScalarValue>> {
    cuts(spans, m).filter(|c| c.iter().all(|c| crate::manifest::text(c).is_some()))
}

/// The scheme for a main table sliced by `column` (its pieces' `spans`) and every other table that may be sliced too,
/// by one of its columns (each with its pieces' spans): a table whose files hold narrow ranges of the key (read about
/// once by one stretch a node, as before) and that leaves no node much more than its share. The ranges go in turn
/// (`ranges`; a piece more nodes share then is read by each for its own row groups only, which are narrow too), unless
/// one stretch a node slices more of the tables of at least `big` bytes (a smaller one is read whole by each node anyway).
fn choose(main: (&String, &String, &[Span]), others: &[(String, Vec<(String, Vec<Span>)>)], n: usize, big: u64) -> Option<Scheme> {
    let (name, column, spans) = main;
    let stretch = cut(spans, n)?;
    let narrow = |spans: &[Span]| cost(spans, &stretch, n).0 <= straddled(spans, n).max(2.0);
    let fine = ranges(spans.len(), n);
    let mut out: Option<(u64, Scheme)> = None;
    for m in std::iter::once(fine).chain((fine > n).then_some(n)) {
        let Some(cuts) = cut(spans, m).filter(|c| cost(spans, c, n).0 <= straddled(spans, m)) else { continue };
        let (mut columns, mut sliced) = (BTreeMap::from([(name.clone(), column.clone())]), 0);
        for (name, theirs) in others {
            let mut pick: Option<(f64, &String, u64)> = None;
            for (column, spans) in theirs.iter().filter(|(_, spans)| narrow(spans)) {
                let (read, most) = cost(spans, &cuts, n);
                if read <= straddled(spans, m).max(2.0) && most <= 1.5 / n as f64 && pick.is_none_or(|p| read < p.0) {
                    pick = Some((read, column, spans.iter().map(|s| s.piece.bytes()).sum()));
                }
            }
            if let Some((_, column, bytes)) = pick {
                columns.insert(name.clone(), column.clone());
                sliced += bytes * (bytes >= big) as u64;
            }
        }
        if out.as_ref().is_none_or(|o| sliced > o.0) {
            out = Some((sliced, Scheme { cuts, columns }));
        }
    }
    out.map(|o| o.1)
}

/// A table's parts by the scheme's ranges, one per node: the pieces overlapping its ranges (a
/// piece at a cut goes to both sides; each keeps its own rows), and the log tail for every node,
/// which each reads through its ranges.
pub async fn parts(lake: &Lake, meta: &TableMeta, table: &str, scheme: &Scheme, n: usize, tail: (u64, u64)) -> Result<Vec<Part>> {
    let column = &scheme.columns[table];
    let schema = meta.read_schema()?;
    let t = schema.field_with_name(column)?.data_type().clone();
    let spans = spans(&pieces(lake, meta, n).await?, column, &t).context("a piece without a range")?;
    let cuts: Vec<String> = scheme.cuts.iter().map(|c| crate::manifest::text(c).context("a cut that can't be written down")).collect::<Result<_>>()?;
    let m = cuts.len() + 1;
    Ok((0..n).map(|i| {
        let mut part = Part { table: table.into(), tail: Some(tail), purged: meta.purged(), ..Default::default() };
        let mine: Vec<usize> = (i..m).step_by(n).collect();
        for s in spans.iter().filter(|s| mine.iter().any(|&j| overlaps(s, &scheme.cuts, j))) {
            match &s.piece {
                Piece::File(f) => part.files.push(f.clone()),
                Piece::Sealed(m) => part.manifests.push(m.clone()),
            }
        }
        let spans = mine.iter().map(|&j| ((j > 0).then(|| cuts[j - 1].clone()), (j + 1 < m).then(|| cuts[j].clone()))).collect();
        part.range = Some(Range { column: column.clone(), spans });
        part
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file of `mb` megabytes holding keys `lo..=hi` of `column`, and no NULLs.
    fn piece(column: &str, lo: i64, hi: i64, mb: u64) -> Piece {
        Piece::File(DataFile { bytes: mb << 20, stats: [(column.to_string(), (lo.to_string(), hi.to_string()))].into(), nulls: Some(vec![]), ..Default::default() })
    }

    /// TPC-DS q72's `catalog_sales` by `cs_order_number`: twelve files in order-number order, which is time order, so a
    /// filter on a year keeps a window of three of them. Its twelve ranges go to the three nodes in turn, so the year
    /// spreads over all of them (one stretch a node put two of its files on one node and the third on another), and
    /// `catalog_returns`, six files in order too, is sliced by the same ranges; in four files each holding every order,
    /// it isn't. With too few distinct keys for twelve ranges, one stretch a node, as before.
    #[test]
    fn a_window_of_a_key_given_out_in_time_order_spreads_over_every_node() {
        let (sales, returns, column) = (String::from("catalog_sales"), String::from("catalog_returns"), String::from("cs_order_number"));
        let spans_of = |pieces: &[Piece], c: &str| spans(pieces, c, &DataType::Int64).expect("ranges");
        let main_spans = spans_of(&(0..12).map(|k| piece(&column, k * 1000, k * 1000 + 999, 100)).collect::<Vec<_>>(), &column);
        let returns_in = |files: i64, wide: bool| -> Vec<(String, Vec<(String, Vec<Span>)>)> {
            let width = 12_000 / files;
            let range = |k: i64| if wide { (0, 11_999) } else { (k * width, k * width + width - 1) };
            let pieces: Vec<Piece> = (0..files).map(|k| piece("cr_order_number", range(k).0, range(k).1, 100)).collect();
            vec![(returns.clone(), vec![("cr_order_number".into(), spans_of(&pieces, "cr_order_number"))])]
        };
        let scheme = choose((&sales, &column, &main_spans), &returns_in(6, false), 3, 0).expect("a scheme");
        assert_eq!(scheme.cuts.len() + 1, 12, "four ranges a node");
        assert!(scheme.columns.contains_key(&returns), "the returns sliced by the same ranges");
        let year = &main_spans[3..6]; // (keys 3000 to 5999)
        let most = cost(year, &scheme.cuts, 3).1;
        assert!(most < 0.34, "the year's three files, one a node: the most a node keeps of them is {most}");
        assert!(cost(year, &cut(&main_spans, 3).expect("cuts"), 3).1 > 0.6, "one stretch a node: two of them on one");
        let scheme = choose((&sales, &column, &main_spans), &returns_in(4, true), 3, 0).expect("a scheme");
        assert_eq!((scheme.cuts.len() + 1, scheme.columns.len()), (12, 1), "files holding every order: dealt by size");
        let few = spans_of(&(0..12).map(|k| piece(&column, k / 2, k / 2, 100)).collect::<Vec<_>>(), &column);
        assert_eq!(choose((&sales, &column, &few), &[], 3, 0).expect("a scheme").cuts.len() + 1, 3, "six keys: a stretch a node");
        let range = Range { column: column.clone(), spans: vec![(None, Some("1000".into())), (Some("3000".into()), Some("4000".into()))] };
        assert_eq!(range.expr(&DataType::Int64).expect("an expr").to_string(), "cs_order_number < Int64(1000) OR cs_order_number IS NULL OR cs_order_number >= Int64(3000) AND cs_order_number < Int64(4000)");
    }
}
