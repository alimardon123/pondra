//! `x AT TIME ZONE z` and `timezone(z, x)`, as Postgres answers them: `pondra_at_time_zone(x, z)`. A zoned timestamp is
//! its wall clock in z; a plain timestamp is the instant at which z's clock reads it (a clock that never reads it, the
//! spring gap, is the offset in force before the change; one that reads it twice, the autumn repeat, the later instant);
//! a date is midnight in the session's zone first; text is read as a zoned timestamp. z is a name (`America/New_York`,
//! `UTC`), a zero offset, or an INTERVAL of hours and minutes (a fixed offset, east positive). `pondra_at_time_zone(x)` is
//! x's wall clock in the session's zone: the cast of a zoned timestamp to a plain TIMESTAMP in a session that isn't UTC
//! (`casts::TextCasts`). DuckDB agrees with this except for a date.
use chrono::{DateTime, LocalResult, Offset, TimeDelta, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

const MICROS_PER_SEC: i64 = 1_000_000;

/// The zone a row's clock is in: one offset (microseconds, east positive: UTC, a zero offset, an INTERVAL), or a named zone
/// whose offset changes with its rules.
#[derive(Debug, Clone, Copy)]
enum Zone {
    Fixed(i64),
    Named(Tz),
}

/// A refusal of a zone's words (SQLSTATE 22023), as DataFusion carries it.
fn refused(words: String) -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("22023", words))
}

fn not_recognized(z: &str) -> DataFusionError {
    refused(format!("time zone \"{z}\" not recognized"))
}

fn out_of_range() -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("22008", "timestamp out of range".to_string()))
}

/// The session's zone text: `execution.time_zone`, or '+00:00' when it is None or empty.
pub fn session_text(config: &ConfigOptions) -> String {
    config.execution.time_zone.clone().filter(|z| !z.is_empty()).unwrap_or_else(|| "+00:00".to_string())
}

/// Whether a zone is UTC's: None, empty, '+00:00', '+00', 'UTC' or 'Z', or its other names a machine's clock is set to
/// ('Etc/UTC', a container's; 'GMT'), which pgjdbc sends. A session in one keeps Arrow's casts as they are.
pub fn is_utc(zone: Option<&str>) -> bool {
    matches!(zone, None | Some("" | "+00:00" | "+00" | "UTC" | "Z" | "Etc/UTC" | "GMT" | "Etc/GMT"))
}

/// The session's zone as a zone (any offset too: SET takes one).
fn session(text: &str) -> Result<Zone> {
    if is_utc(Some(text)) {
        return Ok(Zone::Fixed(0));
    }
    text.parse::<Tz>().map(Zone::Named).map_err(|_| not_recognized(text))
}

/// Whether a zone text is an offset written out (`+05:00`, `-3`, `UTC+5`, `GMT-2`): None when it isn't, else whether it is zero.
fn written_offset(z: &str) -> Option<bool> {
    let rest = z.strip_prefix("UTC").or_else(|| z.strip_prefix("GMT")).unwrap_or(z);
    let digits = rest.strip_prefix(['+', '-'])?;
    let shaped = digits.starts_with(|c: char| c.is_ascii_digit()) && digits.chars().all(|c| c.is_ascii_digit() || c == ':');
    shaped.then(|| digits.chars().all(|c| c == '0' || c == ':'))
}

/// The zone a `z` text names: a name, UTC, or a zero offset. An offset written out is refused: Postgres reads `+05:00` as
/// west of Greenwich (POSIX's sign) where ISO 8601 reads it east (DuckDB has no such zone), so the zone is named or written
/// as an INTERVAL.
fn zone_text(z: &str) -> Result<Zone> {
    if is_utc(Some(z)) {
        return Ok(Zone::Fixed(0));
    }
    if let Some(zero) = written_offset(z) {
        if zero {
            return Ok(Zone::Fixed(0));
        }
        return Err(refused(format!("a time zone written as an offset ('{z}') reads as west of Greenwich in Postgres (POSIX's sign) and east in ISO 8601's: name the zone ('Asia/Karachi'), or write AT TIME ZONE INTERVAL '{z}'")));
    }
    z.parse::<Tz>().map(Zone::Named).map_err(|_| not_recognized(z))
}

/// An offset written after UTC or GMT as Postgres's SET reads it, in seconds east: by POSIX's sign, so `GMT-02:00` is two
/// hours east (what pgjdbc sends as it connects from a JVM whose zone is `GMT+02:00`), and `UTC+5` or `UTC5` five west. Its
/// minutes are two digits at most, under 60. None: not one.
#[cfg(feature = "lake")]
fn posix_offset(z: &str) -> Option<i64> {
    z.get(..3).filter(|w| w.eq_ignore_ascii_case("UTC") || w.eq_ignore_ascii_case("GMT"))?;
    let (east, rest) = match z[3..].strip_prefix('-') {
        Some(rest) => (1, rest),
        None => (-1, z[3..].strip_prefix('+').unwrap_or(&z[3..])),
    };
    let number = |s: &str| s.parse::<i64>().ok().filter(|_| s.len() <= 2 && s.bytes().all(|b| b.is_ascii_digit()));
    let (h, m) = rest.split_once(':').unwrap_or((rest, "0"));
    Some(east * (number(h)? * 3600 + number(m).filter(|m| *m < 60)? * 60))
}

/// A zone a session sets (`SET TIME ZONE`, `SET timezone`) as Postgres's SET reads it, in the text the session keeps
/// (Arrow's): a number of hours (`5`, `-3.5`) is east of Greenwich (`+05:00`, `-03:30`), and an offset after UTC or GMT is
/// POSIX's (`posix_offset`); one with a sign alone is refused as AT TIME ZONE refuses one (Postgres reads `+05:00` west),
/// but in Spark SQL (`spark`), whose `+05:00` is east as Arrow reads it. DEFAULT and LOCAL are UTC, the default, and a name
/// is its own in any case (`america/new_york`). Anything else is refused in Postgres's words at the SET (12-08 audit L8),
/// not at the next query. `shown` says it back.
#[cfg(feature = "lake")]
pub fn setting(z: &str, spark: bool) -> anyhow::Result<String> {
    let t = z.trim();
    if t.eq_ignore_ascii_case("default") || t.eq_ignore_ascii_case("local") {
        return Ok("UTC".into());
    }
    let invalid = || crate::codes::coded("22023", format!("invalid value for parameter \"TimeZone\": \"{t}\""));
    let hours = t.parse::<f64>().ok().filter(|h| h.is_finite()).map(|h| (h * 3600.0).round() as i64);
    if let Some(secs) = hours.or_else(|| posix_offset(t)).filter(|_| !spark) {
        if secs % 60 != 0 || secs.abs() >= 86_400 {
            return Err(invalid());
        }
        let m = secs.abs() / 60;
        return Ok(format!("{}{:02}:{:02}", if secs < 0 { '-' } else { '+' }, m / 60, m % 60));
    }
    match written_offset(t) {
        Some(true) => return Ok("+00:00".into()),
        Some(false) if !spark && t.starts_with(['+', '-']) => {
            let why = format!("a time zone written as an offset ('{t}') reads as west of Greenwich in Postgres (POSIX's sign) and east in ISO 8601's: name the zone ('Asia/Karachi'), or give its hours east (SET TIME ZONE 5)");
            return Err(crate::codes::coded("22023", why));
        }
        _ => {}
    }
    if is_utc(Some(t)) {
        return Ok(t.to_string());
    }
    if let Some(name) = chrono_tz::TZ_VARIANTS.iter().map(|z| z.name()).find(|n| n.eq_ignore_ascii_case(t)) {
        return Ok(name.to_string());
    }
    // (Spark's offset, as Arrow reads it)
    t.parse::<Tz>().map(|_| t.to_string()).map_err(|_| invalid())
}

/// A zone a session keeps (`setting`) as `SHOW`, `current_setting` and a Postgres client are told it: a name as it is, and
/// an offset in a spelling that means the same zone to whoever reads it back, since Postgres's SET reads `+05:00` west and
/// pgjdbc takes it, and Postgres's own `<+05>-05`, for no zone it knows (so UTC). Whole hours are the zone database's name,
/// `Etc/GMT-5` for five hours east (POSIX's sign), which Postgres, pgjdbc and Python's zoneinfo read alike (pgjdbc reads
/// `GMT-05:00` west). An offset with no such name (a half hour, 15 hours) is `GMT-05:30`, as Postgres shows it.
#[cfg(feature = "lake")]
pub fn shown(z: String) -> String {
    let parts = |z: &str| -> Option<(u32, u32)> {
        let (h, m) = z.strip_prefix(['+', '-'])?.split_once(':')?;
        Some((h.parse().ok()?, m.parse().ok()?))
    };
    let Some(offset) = parts(&z) else { return z };
    let (sign, named) = if z.starts_with('+') { ('-', 14) } else { ('+', 12) }; // (the database's names go that far each way)
    match offset {
        (0, 0) => "UTC".into(),
        (h, 0) if h <= named => format!("Etc/GMT{sign}{h}"),
        (h, m) => format!("GMT{sign}{h:02}:{m:02}"),
    }
}

/// An INTERVAL zone (its months, days and nanoseconds): a fixed offset of hours and minutes, east positive.
fn interval_zone(parts: (i32, i32, i64)) -> Result<Zone> {
    match parts {
        (0, 0, nanos) => Ok(Zone::Fixed(nanos / 1_000)),
        _ => Err(refused("a time zone interval holds hours and minutes only".to_string())),
    }
}

/// The wall clock in `zone` at the instant `us` (microseconds since 1970 UTC), as the microseconds of that naive time.
fn wall_of(us: i64, zone: Zone) -> Result<i64> {
    match zone {
        Zone::Fixed(off) => us.checked_add(off).ok_or_else(out_of_range),
        Zone::Named(tz) => {
            let at = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(out_of_range)?;
            Ok(at.with_timezone(&tz).naive_local().and_utc().timestamp_micros())
        }
    }
}

/// The instant (microseconds since 1970 UTC) at which `zone`'s wall clock reads `us` (a naive time, as microseconds since
/// 1970). A clock that reads it twice (the autumn repeat) gives the later instant; one that never reads it (the spring
/// gap) the offset in force just before the change.
fn instant_of(us: i64, zone: Zone) -> Result<i64> {
    let offset = match zone {
        Zone::Fixed(off) => return us.checked_sub(off).ok_or_else(out_of_range),
        Zone::Named(tz) => {
            let naive = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(out_of_range)?.naive_utc();
            match tz.from_local_datetime(&naive) {
                LocalResult::Single(t) => t.offset().fix(),
                LocalResult::Ambiguous(_, late) => late.offset().fix(),
                LocalResult::None => {
                    // (the offset two days before, as UTC reads it: past any gap a zone has had, Samoa's whole day in 2011 too)
                    let before = naive.checked_sub_signed(TimeDelta::days(2)).ok_or_else(out_of_range)?;
                    tz.offset_from_utc_datetime(&before).fix()
                }
            }
        }
    };
    us.checked_sub(offset.local_minus_utc() as i64 * MICROS_PER_SEC).ok_or_else(out_of_range)
}

/// How a row's x reads: a zoned timestamp (its instant), a plain one (its clock), or a date (midnight in the session's zone).
#[derive(Clone, Copy, PartialEq)]
enum Read {
    Zoned,
    Plain,
    Date,
}

/// The rows of `x` (microseconds, as `read` says) converted in the zone `zone` gives for each row (None for a NULL x or
/// zone): the wall clock for a zoned x and a date, the instant for a plain one, which is a zoned timestamp in the session's zone.
fn convert(x: &ArrayRef, read: Read, zone: impl Fn(usize) -> Result<Option<Zone>>, session: Zone, session_text: &str) -> Result<ArrayRef> {
    let out = x
        .as_primitive::<TimestampMicrosecondType>()
        .iter()
        .enumerate()
        .map(|(i, v)| -> Result<Option<i64>> {
            let Some(v) = v else { return Ok(None) };
            let Some(z) = zone(i)? else { return Ok(None) };
            Ok(Some(match read {
                Read::Zoned => wall_of(v, z)?,
                Read::Plain => instant_of(v, z)?,
                Read::Date => wall_of(instant_of(v, session)?, z)?,
            }))
        })
        .collect::<Result<PrimitiveArray<TimestampMicrosecondType>>>()?;
    let zone_out = (read == Read::Plain).then_some(session_text);
    let out: ArrayRef = Arc::new(out.with_timezone_opt(zone_out));
    Ok(out)
}

/// `convert` for one fixed offset (UTC, a zero offset, an INTERVAL): the whole array moved by it at once.
fn fixed(x: &ArrayRef, read: Read, off: i64, session_text: &str) -> Result<ArrayRef> {
    let shift = if read == Read::Plain { off.checked_neg().ok_or_else(out_of_range)? } else { off };
    let out: PrimitiveArray<TimestampMicrosecondType> = x.as_primitive::<TimestampMicrosecondType>().try_unary(|v| v.checked_add(shift).ok_or_else(out_of_range))?;
    Ok(Arc::new(out.with_timezone_opt((read == Read::Plain).then_some(session_text))))
}

/// The zone a scalar `z` names (None for NULL).
fn scalar_zone(z: &ScalarValue) -> Result<Option<Zone>> {
    Ok(match z {
        ScalarValue::Utf8(Some(s)) => Some(zone_text(s)?),
        ScalarValue::IntervalMonthDayNano(Some(v)) => Some(interval_zone(IntervalMonthDayNanoType::to_parts(*v))?),
        _ => None,
    })
}

/// The zone row `i` of a column `z` names (None for NULL).
fn array_zone(z: &ArrayRef, i: usize) -> Result<Option<Zone>> {
    if z.is_null(i) {
        return Ok(None);
    }
    Ok(Some(match z.data_type() {
        DataType::Utf8 => zone_text(z.as_string::<i32>().value(i))?,
        _ => interval_zone(IntervalMonthDayNanoType::to_parts(z.as_primitive::<IntervalMonthDayNanoType>().value(i)))?,
    }))
}

/// `pondra_at_time_zone(x, z)` and `pondra_at_time_zone(x)`. `session` is the session's zone text when the function was made.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AtTimeZone {
    session: String,
    signature: Signature,
}

/// The function for a session's settings (`with_updated_config` makes it again when they change).
pub fn udf(config: &ConfigOptions) -> ScalarUDF {
    ScalarUDF::new_from_impl(AtTimeZone { session: session_text(config), signature: Signature::user_defined(Volatility::Immutable) })
}

impl AtTimeZone {
    fn session_type(&self) -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(self.session.as_str())))
    }
}

impl ScalarUDFImpl for AtTimeZone {
    fn name(&self) -> &str {
        "pondra_at_time_zone"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if types.len() > 2 {
            return Err(DataFusionError::Plan(format!("AT TIME ZONE takes a timestamp and a zone, not {} arguments", types.len())));
        }
        let x = match types.first() {
            Some(DataType::Timestamp(_, zone)) => DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
            Some(t @ (DataType::Date32 | DataType::Date64)) => t.clone(),
            Some(DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null) => self.session_type(),
            Some(t) => return Err(DataFusionError::Plan(format!("AT TIME ZONE takes a timestamp, a date or text, not {t}"))),
            None => return Err(DataFusionError::Plan("AT TIME ZONE takes a timestamp, a date or text".to_string())),
        };
        let z = match types.get(1) {
            None => None,
            Some(DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null) => Some(DataType::Utf8),
            Some(DataType::Interval(_)) => Some(DataType::Interval(IntervalUnit::MonthDayNano)),
            Some(t) => return Err(DataFusionError::Plan(format!("AT TIME ZONE takes a zone as text or an interval, not {t}"))),
        };
        Ok(std::iter::once(x).chain(z).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        // (a plain clock is an instant, shown in the session's zone; a zoned one, or a date, gives a wall clock with no zone)
        Ok(match types.first() {
            Some(DataType::Timestamp(_, None)) => self.session_type(),
            _ => DataType::Timestamp(TimeUnit::Microsecond, None),
        })
    }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        Some(udf(config))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let session_zone = session(&self.session)?;
        let x = args.args[0].to_array(n)?;
        let read = match x.data_type() {
            DataType::Timestamp(_, Some(_)) => Read::Zoned,
            DataType::Timestamp(_, None) => Read::Plain,
            _ => Read::Date,
        };
        let x = if read == Read::Date { cast(&x, &DataType::Timestamp(TimeUnit::Microsecond, None))? } else { x };
        let out = match args.args.get(1) {
            None => match session_zone {
                Zone::Fixed(off) if read != Read::Date => fixed(&x, read, off, &self.session)?,
                zone => convert(&x, read, |_| Ok(Some(zone)), session_zone, &self.session)?,
            },
            Some(ColumnarValue::Scalar(z)) => match scalar_zone(z)? {
                Some(Zone::Fixed(off)) if read != Read::Date => fixed(&x, read, off, &self.session)?,
                zone => convert(&x, read, |_| Ok(zone), session_zone, &self.session)?,
            },
            Some(ColumnarValue::Array(z)) => convert(&x, read, |i| array_zone(z, i), session_zone, &self.session)?,
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// Registers `pondra_at_time_zone` for the session's settings.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(udf(ctx.copied_config().options()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::TimestampMicrosecondArray;

    /// A naive time (`2024-03-10 12:00:00`) as microseconds since 1970.
    fn us(s: &str) -> i64 {
        chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros()
    }

    /// Microseconds since 1970 as the naive time they are, `2024-03-10 16:00:00`.
    fn naive(us: i64) -> String {
        DateTime::<Utc>::from_timestamp_micros(us).unwrap().naive_utc().format("%Y-%m-%d %H:%M:%S").to_string()
    }

    fn zone(z: &str) -> Zone {
        zone_text(z).unwrap()
    }

    /// A zoned instant (`us`, read as UTC) on `z`'s clock.
    fn wall(at: &str, z: &str) -> String {
        naive(wall_of(us(at), zone(z)).unwrap())
    }

    /// A plain clock read in `z`, as the UTC instant it is.
    fn instant(plain: &str, z: &str) -> String {
        naive(instant_of(us(plain), zone(z)).unwrap())
    }

    #[test]
    fn a_zoned_timestamp_is_its_wall_clock_in_the_zone() {
        assert_eq!(wall("2024-03-10 12:00:00", "America/New_York"), "2024-03-10 08:00:00");
        assert_eq!(wall("2024-03-10 06:00:00", "America/New_York"), "2024-03-10 01:00:00");
        assert_eq!(wall("2024-03-10 12:00:00", "Europe/Berlin"), "2024-03-10 13:00:00");
        assert_eq!(wall("2024-01-01 12:00:00", "UTC"), "2024-01-01 12:00:00");
        assert_eq!(wall("2024-03-10 12:00:00", "+00:00"), "2024-03-10 12:00:00");
        let west = interval_zone((0, 0, -8 * 3_600_000_000_000)).unwrap();
        assert_eq!(naive(wall_of(us("2024-01-01 12:00:00"), west).unwrap()), "2024-01-01 04:00:00");
    }

    #[test]
    fn a_plain_timestamp_is_the_instant_its_zone_reads_it_at() {
        assert_eq!(instant("2024-03-10 12:00:00", "America/New_York"), "2024-03-10 16:00:00");
        assert_eq!(instant("2024-03-10 02:30:00", "America/New_York"), "2024-03-10 07:30:00", "the spring gap: the offset before");
        assert_eq!(instant("2024-11-03 01:30:00", "America/New_York"), "2024-11-03 06:30:00", "the autumn repeat: the later instant");
        let west = interval_zone((0, 0, -8 * 3_600_000_000_000)).unwrap();
        assert_eq!(naive(instant_of(us("2024-01-01 04:00:00"), west).unwrap()), "2024-01-01 12:00:00");
    }

    #[test]
    fn nulls_give_nulls_and_each_row_has_its_own_zone() {
        let x: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(us("2024-03-10 12:00:00")), None, Some(us("2024-03-10 12:00:00"))]));
        let zones = [Some(zone("America/New_York")), Some(zone("Europe/Berlin")), None];
        let out = convert(&x, Read::Zoned, |i| Ok(zones[i]), Zone::Fixed(0), "+00:00").unwrap();
        let out = out.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(out.iter().map(|v| v.map(naive)).collect::<Vec<_>>(), vec![Some("2024-03-10 08:00:00".to_string()), None, None]);
    }

    #[test]
    fn one_fixed_offset_moves_the_whole_array_as_each_row_would() {
        let x: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(us("2024-01-01 12:00:00")), None]));
        let off = -8 * 3_600_000_000;
        for read in [Read::Zoned, Read::Plain] {
            let (a, b) = (fixed(&x, read, off, "+00:00").unwrap(), convert(&x, read, |_| Ok(Some(Zone::Fixed(off))), Zone::Fixed(0), "+00:00").unwrap());
            assert_eq!((a.as_primitive::<TimestampMicrosecondType>().iter().collect::<Vec<_>>(), a.data_type()), (b.as_primitive::<TimestampMicrosecondType>().iter().collect::<Vec<_>>(), b.data_type()));
        }
        let last: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]));
        assert!(fixed(&last, Read::Zoned, 1, "+00:00").is_err(), "past the range: refused");
    }

    #[test]
    fn a_date_is_midnight_in_the_session_zone_first() {
        // (session UTC: 2024-03-10 00:00 UTC is 2024-03-09 19:00 in New York, as Postgres answers)
        let x: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(us("2024-03-10 00:00:00"))]));
        let out = convert(&x, Read::Date, |_| Ok(Some(zone("America/New_York"))), Zone::Fixed(0), "+00:00").unwrap();
        assert_eq!(out.as_primitive::<TimestampMicrosecondType>().value(0), us("2024-03-09 19:00:00"));
        assert_eq!(out.data_type(), &DataType::Timestamp(TimeUnit::Microsecond, None));
    }

    #[test]
    fn a_zone_it_does_not_read_or_an_offset_written_out_is_refused() {
        assert!(zone_text("Mars/Base").err().unwrap().to_string().contains("time zone \"Mars/Base\" not recognized"));
        assert!(zone_text("+05:00").err().unwrap().to_string().contains("written as an offset ('+05:00')"));
        assert!(zone_text("UTC+5").is_err() && zone_text("-3").is_err());
        assert!(matches!(zone_text("+00:00"), Ok(Zone::Fixed(0))) && matches!(zone_text("+00"), Ok(Zone::Fixed(0))));
        assert!(interval_zone((1, 0, 0)).err().unwrap().to_string().contains("holds hours and minutes only"));
    }

    #[test]
    fn a_spring_gap_longer_than_hours_reads_with_the_offset_before() {
        // (12-08 audit L8: Samoa skipped 2011-12-30; psql 16 reads its noon with -10, 2011-12-31 12:00:00+14; was 22008)
        assert_eq!(instant("2011-12-30 12:00:00", "Pacific/Apia"), "2011-12-30 22:00:00");
    }

    #[cfg(feature = "lake")]
    #[test]
    fn a_zone_set_reads_as_postgres_set_reads_it() {
        // (12-08 audit L8, psql 16: SET TIME ZONE 5 is +05, '-3.5' -03:30, '+05:00' and 'UTC+5' are -05 (POSIX's sign);
        // a name in any case; LOCAL the default; a zone no name or number reads was taken and failed at the next query)
        // (a JVM's own zone, `GMT+02:00`, comes from pgjdbc as 'GMT-02:00', and its connection was refused: 12-22)
        let set = |z: &str| setting(z, false).map_err(|e| format!("{} {e}", crate::codes::of(&e)));
        assert_eq!((set("5"), set("-3.5"), set("+05"), set("0")), (Ok("+05:00".into()), Ok("-03:30".into()), Ok("+05:00".into()), Ok("+00:00".into())));
        assert_eq!((set("utc"), set("america/new_york"), set("LOCAL"), set("UTC+0")), (Ok("UTC".into()), Ok("America/New_York".into()), Ok("UTC".into()), Ok("+00:00".into())));
        assert!(set("+05:00").unwrap_err().starts_with("22023 a time zone written as an offset ('+05:00')"));
        assert!(set("5.51").is_err() && set("30").is_err());
        assert_eq!(set("Mars/Base"), Err("22023 invalid value for parameter \"TimeZone\": \"Mars/Base\"".into()));
        assert_eq!(setting("+05:00", true).ok(), Some("+05:00".into()), "Spark SQL's offset is east, as Arrow reads it");
        assert!(setting("GMT-02:00", true).is_err(), "no POSIX sign in Spark SQL");
    }

    /// Each spelling with an offset, the offset a session keeps of it (Postgres 16.15's, each asked of it), and the zone it is
    /// told it has: a spelling that sets the same zone again, here and in Postgres.
    #[cfg(feature = "lake")]
    #[test]
    fn an_offset_after_utc_or_gmt_is_posixs_and_is_shown_as_it_reads_back() {
        let table = [
            ("GMT-02:00", "+02:00", "Etc/GMT-2"),
            ("GMT+02:00", "-02:00", "Etc/GMT+2"),
            ("UTC+5", "-05:00", "Etc/GMT+5"),
            ("gmt+3", "-03:00", "Etc/GMT+3"),
            ("UTC5", "-05:00", "Etc/GMT+5"),
            ("GMT-5:3", "+05:03", "GMT-05:03"),
            ("UTC-05:30", "+05:30", "GMT-05:30"),
            ("GMT-14", "+14:00", "Etc/GMT-14"),
            ("GMT-15", "+15:00", "GMT-15:00"),
            ("GMT+13", "-13:00", "GMT+13:00"),
            ("GMT0", "+00:00", "UTC"),
            ("GMT+00:00", "+00:00", "UTC"),
            ("5", "+05:00", "Etc/GMT-5"),
            ("-3.5", "-03:30", "GMT+03:30"),
            ("Etc/GMT-5", "Etc/GMT-5", "Etc/GMT-5"),
            ("Europe/Rome", "Europe/Rome", "Europe/Rome"),
        ];
        let east = |z: &str| z.parse::<Tz>().unwrap().offset_from_utc_datetime(&Default::default()).fix().local_minus_utc();
        for (sent, kept, told) in table {
            assert_eq!(setting(sent, false).unwrap(), kept, "{sent}");
            assert_eq!(shown(kept.into()), told, "{sent}");
            assert_eq!(east(&setting(told, false).unwrap()), east(kept), "{told}, set again");
        }
        for wrong in ["UTC-5:60", "UTC-530", "UTC++5", "UTC+", "GMT-24", "GMT-5foo"] {
            let why = setting(wrong, false).unwrap_err();
            assert_eq!((crate::codes::of(&why), why.to_string()), ("22023", format!("invalid value for parameter \"TimeZone\": \"{wrong}\"")));
        }
        assert!(zone_text("GMT-02:00").is_err(), "AT TIME ZONE's words are its own");
    }
}
