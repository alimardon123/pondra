//! Spark's session time zone, as one rule both doors call (12-01 audit M2). A TIMESTAMP is an instant, as Pondra keeps
//! it (UTC's microseconds), so the session's zone matters only where Spark reads wall-clock time as an instant, or an
//! instant as wall-clock time (l2-wip/spark-tz-plan.md):
//! - `spark_wall(x, zone)`: a TIMESTAMP as its wall-clock time in `zone` (what `hour`, `date_format`, `to_date` and a
//!   shown row read); a date or text is wall-clock time already, and is as it was.
//! - `spark_instant(x, zone)`: wall-clock time in `zone` as its instant: a TIMESTAMP's own fields (what `date_trunc`
//!   makes of `spark_wall`'s), a date's midnight, or text's date and time (`'2015-07-22 10:00:00'`); text that names its
//!   own zone or offset (`…Z`, `…+02:00`) is that instant.
//! - `spark_timestamp(x, zone[, pattern])`: Spark's `CAST(x AS TIMESTAMP)` and `to_timestamp(x[, pattern])` in `zone`:
//!   a TIMESTAMP is the instant it is, a date or text as `spark_instant` reads it (text in Spark's `pattern`, Java's
//!   letters, `yyyy-MM-dd`, where one is given), and a number its seconds since 1970.
//!
//! In a gap (the hour a spring skips) wall-clock time is read with the offset before it, so it moves past the gap, and
//! in an overlap as the earlier instant, as Java's `ZonedDateTime.of` reads them.
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::compute::kernels::cast_utils::string_to_datetime;
use datafusion::arrow::datatypes::{DataType, Date32Type, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// Which way a function reads its value: see the module's words.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Way {
    Wall,
    Instant,
    Cast,
}

/// The three, by name.
pub(super) const ZONES: [(&str, Way); 3] = [("spark_wall", Way::Wall), ("spark_instant", Way::Instant), ("spark_timestamp", Way::Cast)];

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkZone {
    name: &'static str,
    way: Way,
    signature: Signature,
}

impl SparkZone {
    pub(super) fn new(name: &'static str, way: Way) -> Self {
        SparkZone { name, way, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// The instant of wall-clock time `local` in `tz`: in a gap, with the offset before it; in an overlap, the earlier.
pub(super) fn instant(local: NaiveDateTime, tz: &Tz) -> DateTime<Utc> {
    match tz.from_local_datetime(&local).earliest() {
        Some(at) => at.to_utc(),
        None => (local - tz.from_utc_datetime(&(local - chrono::Duration::days(1))).offset().fix()).and_utc(),
    }
}

/// The wall-clock time in `tz` of the instant `utc` (UTC's own wall-clock time).
pub(super) fn wall(utc: NaiveDateTime, tz: &Tz) -> NaiveDateTime {
    tz.from_utc_datetime(&utc).naive_local()
}

/// The short names Spark reads as Java does (`ZoneId.SHORT_IDS`), each one's zone: `PST` is `America/Los_Angeles`.
const SHORT: [(&str, &str); 28] = [
    ("ACT", "Australia/Darwin"), ("AET", "Australia/Sydney"), ("AGT", "America/Argentina/Buenos_Aires"), ("ART", "Africa/Cairo"),
    ("AST", "America/Anchorage"), ("BET", "America/Sao_Paulo"), ("BST", "Asia/Dhaka"), ("CAT", "Africa/Harare"),
    ("CNT", "America/St_Johns"), ("CST", "America/Chicago"), ("CTT", "Asia/Shanghai"), ("EAT", "Africa/Addis_Ababa"),
    ("ECT", "Europe/Paris"), ("EST", "-05:00"), ("HST", "-10:00"), ("IET", "America/Indiana/Indianapolis"), ("IST", "Asia/Kolkata"),
    ("JST", "Asia/Tokyo"), ("MIT", "Pacific/Apia"), ("MST", "-07:00"), ("NET", "Asia/Yerevan"), ("NST", "Pacific/Auckland"),
    ("PLT", "Asia/Karachi"), ("PNT", "America/Phoenix"), ("PRT", "America/Puerto_Rico"), ("PST", "America/Los_Angeles"),
    ("SST", "Pacific/Guadalcanal"), ("VST", "Asia/Ho_Chi_Minh"),
];

/// A zone as Spark names one: a region (`America/Los_Angeles`), an offset (`-08:00`, `+8:00`), or a short name Java reads
/// (`JST`).
pub(super) fn zone(z: &str) -> std::result::Result<Tz, String> {
    let t = z.trim();
    let t = SHORT.iter().find(|(short, _)| *short == t).map_or(t, |&(_, zone)| zone);
    // (an offset's one-digit hour as two, as Spark writes `+8:00` for Java: `+08:00`)
    let t = match t.as_bytes() {
        [s @ (b'+' | b'-'), h, b':', ..] if h.is_ascii_digit() => format!("{}0{}", *s as char, &t[1..]),
        _ => t.to_string(),
    };
    t.parse::<Tz>().map_err(|_| format!("'{z}' isn't a time zone (a region's name, America/Los_Angeles, an offset, -08:00, or a short name, PST)"))
}

/// The microseconds since 1970 of text, read in `tz` unless it names its own zone or offset; in chrono's `pattern` (a
/// date alone in one is its midnight) where one is given.
pub(super) fn text_instant(s: &str, tz: &Tz, pattern: Option<&str>) -> std::result::Result<i64, String> {
    let s = s.trim();
    if let Some(p) = pattern {
        let local = NaiveDateTime::parse_from_str(s, p)
            .or_else(|e| NaiveDate::parse_from_str(s, p).map(|d| d.and_time(NaiveTime::MIN)).map_err(|_| e))
            .map_err(|e| format!("'{s}' isn't a timestamp in its pattern ({e})"))?;
        return Ok(instant(local, tz).timestamp_micros());
    }
    let fixed = crate::optimize::seconds(s); // (`10:30` as `10:30:00`, as every reader of a timestamp's text takes it)
    let s = fixed.as_deref().unwrap_or(s);
    let read = |e: datafusion::arrow::error::ArrowError| format!("'{s}' isn't a timestamp ({e})");
    let utc = string_to_datetime(&Utc, s).map_err(read)?;
    let east = string_to_datetime(&FixedOffset::east_opt(3600).expect("an offset"), s).map_err(read)?;
    Ok(match utc.timestamp_micros() == east.timestamp_micros() {
        true => utc.timestamp_micros(), // (the same instant read in two zones: the text names its own)
        false => instant(utc.naive_utc(), tz).timestamp_micros(),
    })
}

/// A microsecond count as UTC's wall-clock time.
fn naive(micros: i64) -> std::result::Result<NaiveDateTime, String> {
    DateTime::from_timestamp_micros(micros).map(|d| d.naive_utc()).ok_or_else(|| format!("{micros} microseconds since 1970 is no timestamp"))
}

impl SparkZone {
    /// One value's answer in microseconds: `x` is row `r` of `xs`.
    fn one(&self, xs: &ArrayRef, r: usize, tz: &Tz, pattern: Option<&str>) -> std::result::Result<Option<i64>, String> {
        let midnight = |days: i32| days.checked_add(719_163).and_then(NaiveDate::from_num_days_from_ce_opt).map(|d| d.and_time(NaiveTime::MIN)).ok_or_else(|| format!("{days} days since 1970 is no date"));
        Ok(Some(match (xs.data_type(), self.way) {
            (DataType::Timestamp(..), Way::Wall) => wall(naive(xs.as_primitive::<TimestampMicrosecondType>().value(r))?, tz).and_utc().timestamp_micros(),
            (DataType::Timestamp(..), Way::Instant) => instant(naive(xs.as_primitive::<TimestampMicrosecondType>().value(r))?, tz).timestamp_micros(),
            (DataType::Timestamp(..), Way::Cast) => xs.as_primitive::<TimestampMicrosecondType>().value(r),
            (DataType::Date32, _) => instant(midnight(xs.as_primitive::<Date32Type>().value(r))?, tz).timestamp_micros(),
            (DataType::Utf8, _) => text_instant(xs.as_string::<i32>().value(r), tz, pattern)?,
            (DataType::Int64, _) => match xs.as_primitive::<Int64Type>().value(r).checked_mul(1_000_000) {
                Some(us) => us,
                None => return Err(format!("{} seconds since 1970 is no timestamp", xs.as_primitive::<Int64Type>().value(r))),
            },
            (DataType::Float64, _) => match xs.as_primitive::<Float64Type>().value(r) * 1e6 {
                us if us.is_finite() && us.abs() < 9.2e18 => us as i64, // (toward zero, as Spark's cast of a double)
                _ => return Ok(None),
            },
            (t, _) => return Err(format!("{} reads a timestamp, a date or text, not {t}", self.name)),
        }))
    }
}

impl ScalarUDFImpl for SparkZone {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let most = if self.way == Way::Cast { 3 } else { 2 };
        if !(2..=most).contains(&types.len()) {
            return plan_err!("{} takes a value and a time zone{}", self.name, if self.way == Way::Cast { ", and a pattern" } else { "" });
        }
        let x = match &types[0] {
            DataType::Timestamp(..) | DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Date32 | DataType::Date64 => DataType::Date32,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
            t if t.is_integer() && self.way == Way::Cast => DataType::Int64,
            t if t.is_numeric() && self.way == Way::Cast => DataType::Float64,
            t => return plan_err!("{} reads a timestamp, a date or text, not {t}", self.name),
        };
        Ok([x].into_iter().chain(types[1..].iter().map(|_| DataType::Utf8)).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(match (&types[0], self.way) {
            (DataType::Date32 | DataType::Utf8, Way::Wall) => types[0].clone(), // (wall-clock time already)
            _ => DataType::Timestamp(TimeUnit::Microsecond, None),
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        if self.way == Way::Wall && matches!(args.args[0].data_type(), DataType::Date32 | DataType::Utf8) {
            return Ok(args.args[0].clone());
        }
        let xs = args.args[0].to_array(n)?;
        let zones = args.args[1].to_array(n)?;
        let zones = zones.as_string::<i32>();
        let patterns = args.args.get(2).map(|p| p.to_array(n)).transpose()?;
        let patterns = patterns.as_ref().map(|p| p.as_string::<i32>());
        let mut out = Vec::with_capacity(n);
        let mut last: Option<(String, Tz)> = None; // (one zone's rules, read once: a literal's are every row's)
        let mut chrono: Option<(String, String)> = None; // (a Java pattern as chrono's, the same way)
        for r in 0..n {
            if xs.is_null(r) || zones.is_null(r) || patterns.is_some_and(|p| p.is_null(r)) {
                out.push(None);
                continue;
            }
            if let Some(p) = patterns.map(|p| p.value(r)) {
                if chrono.as_ref().is_none_or(|(java, _)| java != p) {
                    match crate::dialect_fns::java_format(p) {
                        Ok(c) => chrono = Some((p.to_string(), c)),
                        Err(e) => return exec_err!("{}: the pattern '{p}': {e}", self.name),
                    }
                }
            }
            let pattern = patterns.and(chrono.as_ref()).map(|(_, c)| c.as_str());
            let z = zones.value(r);
            if last.as_ref().is_none_or(|(name, _)| name != z) {
                match zone(z) {
                    Ok(tz) => last = Some((z.to_string(), tz)),
                    Err(why) => return exec_err!("{}: {why}", self.name),
                }
            }
            let tz = &last.as_ref().expect("read above").1;
            match self.one(&xs, r, tz, pattern) {
                Ok(v) => out.push(v),
                Err(why) => return exec_err!("{}: {why}", self.name),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(text: &str) -> i64 {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros()
    }

    #[test]
    fn wall_clock_and_instants_in_a_zone() {
        let la = zone("America/Los_Angeles").unwrap();
        let t = |text: &str| naive(utc(text)).unwrap();
        assert_eq!(wall(t("2015-07-22 17:00:00"), &la), t("2015-07-22 10:00:00")); // (PDT, -07:00)
        assert_eq!(wall(t("2014-12-28 14:30:00"), &la), t("2014-12-28 06:30:00")); // (PST, -08:00)
        assert_eq!(instant(t("2015-07-22 10:00:00"), &la).timestamp_micros(), utc("2015-07-22 17:00:00"));
        assert_eq!(instant(t("2021-03-14 02:30:00"), &la).timestamp_micros(), utc("2021-03-14 10:30:00")); // (in the gap: PST's offset, so 03:30 PDT)
        assert_eq!(instant(t("2021-11-07 01:30:00"), &la).timestamp_micros(), utc("2021-11-07 08:30:00")); // (in the overlap: the earlier, PDT)
        assert_eq!(instant(t("2021-11-07 01:30:00"), &zone("+05:30").unwrap()).timestamp_micros(), utc("2021-11-06 20:00:00"));
        assert!(zone("Mars/Olympus").is_err());
        let tokyo = |z: &str| wall(t("2016-08-31 00:00:00"), &zone(z).unwrap());
        assert_eq!((tokyo("JST"), tokyo("Asia/Tokyo"), tokyo("+9:00")), (t("2016-08-31 09:00:00"), t("2016-08-31 09:00:00"), t("2016-08-31 09:00:00"))); // (Java's short name, PySpark's from_utc_timestamp docstring)
    }

    #[test]
    fn text_in_a_zone_or_its_own() {
        let la = zone("America/Los_Angeles").unwrap();
        let read = |s: &str| text_instant(s, &la, None).unwrap();
        assert_eq!(read("2015-07-22 10:00:00"), utc("2015-07-22 17:00:00")); // (PySpark's unix_micros docstring: 1437584400000000)
        assert_eq!(read(" 2015-07-22T10:00:00 "), utc("2015-07-22 17:00:00"));
        assert_eq!(read("2015-07-22 10:00"), utc("2015-07-22 17:00:00"));
        assert_eq!(read("2015-04-08"), utc("2015-04-08 07:00:00"));
        assert_eq!(read("2015-07-22T10:00:00Z"), utc("2015-07-22 10:00:00")); // (its own zone)
        assert_eq!(read("2015-07-22 10:00:00+02:00"), utc("2015-07-22 08:00:00"));
        assert_eq!(read("2015-07-22 10:00:00.5"), utc("2015-07-22 17:00:00") + 500_000);
        assert!(text_instant("not a time", &la, None).is_err());
        let pattern = crate::dialect_fns::java_format("yyyy-MM-dd").unwrap();
        assert_eq!(text_instant("2015-04-08", &la, Some(&pattern)), Ok(1_428_476_400_000_000)); // (PySpark's unix_timestamp docstring)
        let pattern = crate::dialect_fns::java_format("yyyy-MM-dd HH:mm:ss").unwrap();
        assert_eq!(text_instant("2015-04-08 12:12:12", &la, Some(&pattern)), Ok(1_428_520_332_000_000));
        assert!(text_instant("2015-04-08", &la, Some(&pattern)).is_err());
    }
}
