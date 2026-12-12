//! The one built-in seasonal detector (step 12, Q2: reviews/data-quality-governance-2026-11-08.md): what looks unusual
//! about a table now, from its versions as `pondra.table_metrics` tells them (the kept ones before), with no setup. A
//! table's usual is the same hour of the week in the weeks before, three at least; before it has three weeks, the same
//! hour of the day in the days before, seven at least; with less it says nothing. Each finding says what was seen, what
//! was usual and from how many samples:
//!
//! - `volume`: the rows the last whole hour added, outside the median ± 3 spreads (the median absolute deviation, scaled
//!   as a standard deviation) of the same hour's before.
//! - `freshness`: no write for two hours or more, where in nine of ten weeks (days) before the table was written in the
//!   same stretch of time.
//! - `out_of_range`: a column's least or greatest value now, past its range in the versions a day old and older (a week of
//!   them at least) by more than half that range: a key that grows adds less than that in a day once a week is behind it.
//! - `nulls`: a column that holds a NULL now and held none in a week of versions before.
//! - `schema`: a column added, dropped or renamed in the last day, or since the last version the monitors kept.
//!
//! Pure: the caller reads the versions (`anomalies.rs`) and gives the time.

use std::collections::HashMap;

pub(crate) const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// A version of a table, as `pondra.table_metrics` tells it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Version {
    pub at_ms: i64,
    pub rows: i64,
    /// `write`, `delete` or `rewrite` (files rewritten, no rows changed).
    pub change: String,
    pub columns: Vec<Column>,
}

/// A column of a version: its least and greatest values as numbers (where its type orders as one) and as text.
#[derive(Clone, Debug, Default)]
pub(crate) struct Column {
    pub name: String,
    pub min: Option<(f64, String)>,
    pub max: Option<(f64, String)>,
    pub has_nulls: Option<bool>,
}

/// Something that looks unusual about a table (`column` None) or one of its columns.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Finding {
    pub column: Option<String>,
    pub kind: &'static str,
    pub at_ms: i64,
    pub observed: String,
    pub expected: String,
    pub what: String,
    pub samples: i64,
}

/// Every finding about a table: `versions` oldest first; `kept`, the columns of each version the monitors kept (`at`,
/// oldest first), and `current`, its columns now, each as (stored name, name), for its schema's changes.
pub(crate) fn find(versions: &[Version], kept: &[(i64, Vec<(String, String)>)], current: &[(String, String)], now_ms: i64) -> Vec<Finding> {
    let mut out: Vec<Finding> = volume(versions, now_ms).into_iter().chain(freshness(versions, now_ms)).collect();
    out.extend(columns(versions));
    out.extend(schema(kept, current, now_ms));
    out
}

/// The median and the band of the usual: the median ± 3 spreads, a spread the median absolute deviation scaled as a
/// standard deviation, and at least a tenth of the median and at least 1 (samples all alike still allow some change).
fn band(samples: &[f64]) -> (f64, f64, f64) {
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        let n = v.len();
        if n % 2 == 1 { v[n / 2] } else { (v[n / 2 - 1] + v[n / 2]) / 2.0 }
    };
    let m = median(&mut samples.to_vec());
    let spread = (1.4826 * median(&mut samples.iter().map(|s| (s - m).abs()).collect())).max(0.1 * m.abs()).max(1.0);
    (m, m - 3.0 * spread, m + 3.0 * spread)
}

/// The same hour's samples before (`of(hours back)`, None where the history doesn't reach): the weeks' (three at least,
/// twelve at most), else the days' (seven at least, fourteen at most), with the word for them.
fn usual<T>(of: impl Fn(i64) -> Option<T>) -> Option<(Vec<T>, &'static str)> {
    let weeks: Vec<T> = (1..=12).map_while(|k| of(168 * k)).collect();
    if weeks.len() >= 3 {
        return Some((weeks, "week"));
    }
    let days: Vec<T> = (1..=14).map_while(|k| of(24 * k)).collect();
    (days.len() >= 7).then_some((days, "day"))
}

/// The table's rows at the end of hour `h` (hours since 1970): its newest version's then.
fn rows_by(versions: &[Version], h: i64) -> Option<i64> { versions.iter().take_while(|v| v.at_ms.div_euclid(HOUR_MS) <= h).last().map(|v| v.rows) }

/// The rows the last whole hour added, against the same hour's before.
fn volume(versions: &[Version], now_ms: i64) -> Option<Finding> {
    let added = |h: i64| Some(rows_by(versions, h)? - rows_by(versions, h - 1)?);
    let h = now_ms.div_euclid(HOUR_MS) - 1;
    let seen = added(h)?;
    let (samples, per) = usual(|back| added(h - back).map(|a| a as f64))?;
    let (m, mut low, high) = band(&samples);
    if samples.iter().all(|s| *s >= 0.0) {
        low = low.max(0.0); // (a table only added to: never fewer than none)
    }
    let seen_f = seen as f64;
    (seen_f < low || seen_f > high).then(|| Finding {
        column: None,
        kind: "volume",
        at_ms: h * HOUR_MS,
        observed: seen.to_string(),
        expected: format!("{} to {}", number(low), number(high)),
        what: format!("{seen} rows added in the hour from {}; usually {} ({} to {}) in that hour of the {per}, over {} {per}s", time(h * HOUR_MS), number(m), number(low), number(high), samples.len()),
        samples: samples.len() as i64,
    })
}

/// No write since the last one, where the weeks (days) before nearly always had one in the same stretch.
fn freshness(versions: &[Version], now_ms: i64) -> Option<Finding> {
    let writes: Vec<i64> = versions.iter().filter(|v| v.change != "rewrite").map(|v| v.at_ms).collect();
    let (first, last) = (*writes.first()?, *writes.last()?);
    if now_ms - last < 2 * HOUR_MS {
        return None; // (the versions kept are an hour apart: a shorter stretch can't tell)
    }
    // (each week or day back: whether the history reaches the stretch's start, then whether a write fell in it)
    let wrote = |back: i64| (first <= last - back * HOUR_MS).then(|| writes.iter().any(|&t| t > last - back * HOUR_MS && t <= now_ms - back * HOUR_MS));
    let (samples, per) = usual(wrote)?;
    let n = samples.iter().filter(|w| **w).count();
    (n * 10 >= samples.len() * 9).then(|| Finding {
        column: None,
        kind: "freshness",
        at_ms: last,
        observed: format!("no write for {} h", (now_ms - last) / HOUR_MS),
        expected: format!("a write by now in {n} of {} {per}s", samples.len()),
        what: format!("no write since {}; in {n} of the last {} {per}s it was written by this time", time(last), samples.len()),
        samples: samples.len() as i64,
    })
}

/// Each column's values past its range before, and NULLs where it held none: the newest version against the ones a day
/// older and more, a week of them at least.
fn columns(versions: &[Version]) -> Vec<Finding> {
    let Some(newest) = versions.last() else { return vec![] };
    let before: Vec<&Version> = versions.iter().filter(|v| v.at_ms <= newest.at_ms - DAY_MS).collect();
    if before.first().is_none_or(|v| v.at_ms > newest.at_ms - 8 * DAY_MS) {
        return vec![]; // (less than a week of versions before the last day)
    }
    let n = before.len() as i64;
    let named: Vec<HashMap<&str, &Column>> = before.iter().map(|v| v.columns.iter().map(|o| (o.name.as_str(), o)).collect()).collect(); // (each version's columns by name)
    let mut out = vec![];
    for c in &newest.columns {
        let then: Vec<&Column> = named.iter().filter_map(|m| m.get(c.name.as_str()).copied()).collect();
        let lo = then.iter().filter_map(|o| o.min.as_ref()).min_by(|a, b| a.0.total_cmp(&b.0));
        let hi = then.iter().filter_map(|o| o.max.as_ref()).max_by(|a, b| a.0.total_cmp(&b.0));
        if let (Some(lo), Some(hi)) = (lo, hi) {
            let margin = (hi.0 - lo.0) / 2.0;
            let usual = format!("{} to {}", lo.1, hi.1);
            let past = [(c.max.as_ref().filter(|m| m.0 > hi.0 + margin), "greatest"), (c.min.as_ref().filter(|m| m.0 < lo.0 - margin), "least")];
            for (seen, which) in past.into_iter().filter_map(|(s, w)| Some((s?, w))) {
                let what = format!("{which} {} is {}, past its usual {usual} by more than half that range", c.name, seen.1);
                out.push(Finding { column: Some(c.name.clone()), kind: "out_of_range", at_ms: newest.at_ms, observed: seen.1.clone(), expected: usual.clone(), what, samples: n });
            }
        }
        if c.has_nulls == Some(true) && !then.is_empty() && then.iter().all(|o| o.has_nulls == Some(false)) {
            let what = format!("{} holds NULLs; it held none in {n} versions before", c.name);
            out.push(Finding { column: Some(c.name.clone()), kind: "nulls", at_ms: newest.at_ms, observed: "NULLs".into(), expected: "no NULLs".into(), what, samples: n });
        }
    }
    out
}

/// Columns added, dropped or renamed: between the versions kept in the last day (and the one before them), and since the
/// last one kept (`current`: its columns now). A column is the same one by its stored name: one whose name changed is
/// renamed, and one dropped and added again under its name is two changes.
fn schema(kept: &[(i64, Vec<(String, String)>)], current: &[(String, String)], now_ms: i64) -> Vec<Finding> {
    let Some(last) = kept.last() else { return vec![] };
    let from = kept.iter().rposition(|(at, _)| *at < now_ms - DAY_MS).unwrap_or(0); // (the one before the last day's)
    let mut pairs: Vec<(&[(String, String)], &[(String, String)], i64, bool)> = kept[from..].windows(2).map(|w| (&w[0].1[..], &w[1].1[..], w[1].0, false)).collect();
    pairs.push((&last.1, current, last.0, true));
    let mut out = vec![];
    for (old, new, at, since) in pairs {
        let when = match since {
            true => format!("since {}", time(at)),
            false => format!("by {}", time(at)),
        };
        for (cols, others, did) in [(new, old, "added"), (old, new, "dropped")] {
            for (_, name) in cols.iter().filter(|(s, _)| !others.iter().any(|(o, _)| o == s)) {
                out.push(Finding { column: Some(name.clone()), kind: "schema", at_ms: at, observed: did.into(), expected: String::new(), what: format!("{name} {did} {when}"), samples: 0 });
            }
        }
        for (stored, now) in new.iter() {
            if let Some((_, was)) = old.iter().find(|(s, _)| s == stored).filter(|(_, was)| was != now) {
                out.push(Finding { column: Some(now.clone()), kind: "schema", at_ms: at, observed: "renamed".into(), expected: String::new(), what: format!("{now} renamed from {was} {when}"), samples: 0 });
            }
        }
    }
    out
}

/// A number as a person reads it: whole where it is.
fn number(x: f64) -> String {
    match x.fract() == 0.0 || x.abs() >= 100.0 {
        true => format!("{x:.0}"),
        false => format!("{x:.1}"),
    }
}

fn time(ms: i64) -> String { chrono::DateTime::from_timestamp_millis(ms).map_or(ms.to_string(), |t| t.format("%Y-%m-%d %H:%M UTC").to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 490_000 * HOUR_MS; // (2025-11-24 16:00 UTC: a whole hour)

    /// A table written once in each of the last `hours` hours, `per(back)` rows in the hour `back` hours ago (1: the last
    /// whole one).
    fn hourly(hours: i64, per: impl Fn(i64) -> i64) -> Vec<Version> {
        let mut rows = 0;
        (1..=hours).rev().map(|back| {
            rows += per(back);
            Version { at_ms: NOW - back * HOUR_MS + HOUR_MS / 2, rows, change: "write".into(), columns: vec![] }
        }).collect()
    }

    #[test]
    fn an_hour_far_from_its_usual_is_a_volume_finding() {
        let usual = hourly(24 * 30, |_| 1000);
        assert_eq!(volume(&usual, NOW), None, "the same as every week before");
        let low = hourly(24 * 30, |back| if back == 1 { 10 } else { 1000 + back % 7 });
        let f = volume(&low, NOW).expect("10 rows where 1,000 were usual");
        assert_eq!((f.kind, f.observed.as_str(), f.samples, f.at_ms), ("volume", "10", 4, NOW - HOUR_MS));
        assert!(f.what.contains("hour of the week, over 4 weeks"), "{}", f.what);
        let young = hourly(24 * 10, |back| if back == 1 { 10 } else { 1000 });
        assert!(volume(&young, NOW).unwrap().what.contains("hour of the day, over 9 days"), "ten days: the same hour of the day");
        assert_eq!(volume(&hourly(24 * 5, |back| if back == 1 { 10 } else { 1000 }), NOW), None, "five days: too little history");
        // (a table written only on weekdays' working hours: the same hour of the week, not of the day)
        let shaped = |back: i64| match (back / 24 + 3) % 7 < 5 && (back % 24) < 8 { true => 500, false => 0 };
        assert_eq!(volume(&hourly(24 * 30, shaped), NOW), None, "its weekly rhythm is usual");
    }

    #[test]
    fn no_write_in_a_stretch_that_usually_has_one_is_a_freshness_finding() {
        let mut v = hourly(24 * 30, |_| 10);
        v.retain(|x| x.at_ms < NOW - 5 * HOUR_MS);
        let f = freshness(&v, NOW).expect("written every hour, none for 5 hours");
        assert_eq!((f.kind, f.observed.as_str(), f.samples), ("freshness", "no write for 5 h", 4));
        // (a table written once a day at the same hour: a day without a write is usual until that hour comes)
        let daily: Vec<Version> = (1..30).rev().map(|d| Version { at_ms: NOW - d * DAY_MS + 2 * HOUR_MS, rows: 30 - d, change: "write".into(), columns: vec![] }).collect();
        assert_eq!(freshness(&daily, NOW + HOUR_MS), None, "its hour hasn't come yet");
        assert!(freshness(&daily, NOW + 3 * HOUR_MS).is_some(), "its hour passed with no write");
        assert!(freshness(&daily[..daily.len() - 1], NOW + HOUR_MS).is_some(), "yesterday's write never came");
        let mut compacted = v.clone();
        compacted.push(Version { at_ms: NOW - HOUR_MS, change: "rewrite".into(), ..compacted.last().unwrap().clone() });
        assert!(freshness(&compacted, NOW).is_some(), "a compaction is no write");
    }

    fn col(name: &str, lo: f64, hi: f64, nulls: bool) -> Column { Column { name: name.into(), min: Some((lo, lo.to_string())), max: Some((hi, hi.to_string())), has_nulls: Some(nulls) } }

    #[test]
    fn values_past_their_range_and_new_nulls_are_column_findings() {
        // (an id growing 100 a day, a price between 1 and 50, a flag never NULL)
        let mut v: Vec<Version> = (0..20).map(|d| Version { at_ms: NOW - (20 - d) * DAY_MS, rows: d, change: "write".into(),
            columns: vec![col("id", 1.0, 100.0 * (d + 1) as f64, false), col("price", 1.0, 50.0, false), col("flag", 0.0, 1.0, false)] }).collect();
        assert!(columns(&v).is_empty(), "the id grows as it did; nothing else changed");
        v.last_mut().unwrap().columns = vec![col("id", 1.0, 2000.0, false), col("price", 1.0, 5000.0, false), col("flag", 0.0, 1.0, true)];
        let found: Vec<_> = columns(&v).into_iter().map(|f| (f.kind, f.column.unwrap(), f.observed)).collect();
        assert_eq!(found, [("out_of_range", "price".into(), "5000".into()), ("nulls", "flag".into(), "NULLs".into())]);
        assert!(columns(&v[15..]).is_empty(), "less than a week before: nothing said");
    }

    #[test]
    fn columns_added_or_dropped_are_schema_findings() {
        let cols = |c: &[&str]| c.iter().map(|s| (s.to_string(), s.to_string())).collect::<Vec<_>>();
        let kept = vec![(NOW - 3 * DAY_MS, cols(&["a", "b"])), (NOW - 2 * HOUR_MS, cols(&["a", "b", "c"])), (NOW - HOUR_MS, cols(&["a", "c"]))];
        let found: Vec<_> = schema(&kept, &cols(&["a", "c", "d"]), NOW).into_iter().map(|f| (f.column.unwrap(), f.observed)).collect();
        assert_eq!(found, [("c".to_string(), "added".to_string()), ("b".into(), "dropped".into()), ("d".into(), "added".into())]);
        assert!(schema(&kept[..1], &cols(&["a", "b"]), NOW).is_empty(), "no change");
        assert!(schema(&[], &cols(&["a"]), NOW).is_empty(), "nothing kept: nothing to compare");
    }

    /// A column is the same one by its stored name: a renamed one is "renamed" (not added and dropped), and one dropped and
    /// added again under the same name (a new stored name) is "dropped" and "added".
    #[test]
    fn a_renamed_column_is_renamed_and_a_re_added_one_is_new() {
        let pair = |s: &str, n: &str| (s.to_string(), n.to_string());
        let kept = vec![(NOW - 2 * HOUR_MS, vec![pair("x", "x"), pair("y", "y")]), (NOW - HOUR_MS, vec![pair("x", "x"), pair("y", "w")])];
        let found: Vec<_> = schema(&kept, &[pair("x", "x"), pair("y", "w")], NOW).into_iter().map(|f| (f.column.unwrap(), f.observed)).collect();
        assert_eq!(found, [("w".to_string(), "renamed".to_string())], "y became w: its history is its own");
        let found: Vec<_> = schema(&kept[1..], &[pair("x~2", "x"), pair("y", "w")], NOW).into_iter().map(|f| (f.column.unwrap(), f.observed)).collect();
        assert_eq!(found, [("x".to_string(), "added".to_string()), ("x".into(), "dropped".into())], "x dropped, and x added as a new column");
    }
}
