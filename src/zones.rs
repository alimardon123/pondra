//! `x AT TIME ZONE z` and `timezone(z, x)`, as Postgres answers them: `pondra_at_time_zone(x, z)`. A zoned timestamp is
//! its wall clock in z; a plain timestamp is the instant at which z's clock reads it (a clock that never reads it, the
//! spring gap, is the offset in force before the change; one that reads it twice, the autumn repeat, the later instant);
//! a date is midnight in the session's zone first; text is read as a zoned timestamp. z is a name (`America/New_York`,
//! `UTC`), a zero offset, or an INTERVAL of hours and minutes (a fixed offset, east positive). `pondra_at_time_zone(x)` is
//! x's wall clock in the session's zone. DuckDB agrees with this except for a date.
//!
//! A TIMESTAMPTZ is an instant, and a session reads and writes it in its own zone (`SET TIME ZONE`), as Postgres's does.
//! Its columns are kept and typed in UTC, so the zone comes in where one meets something that has none, and `InZone` is the
//! one place that says so for a statement's plan: it runs after type coercion, so it sees the casts a query writes and those
//! coercion adds, and gives each the session's clock. A text, a TIMESTAMP or a DATE cast to a TIMESTAMPTZ is the instant
//! the session's clock reads it; a TIMESTAMPTZ cast to a TIMESTAMP, a DATE, a TIME or text is its wall clock; a function
//! (`date_trunc`, `extract`, `to_char`) is given it labelled with the session's zone, which it reads; a day or a month is
//! added on the wall clock. Each expression keeps its type, so a table made from one, a view's columns and the answer's
//! types are what they are in UTC. `Paired` goes before coercion, for the two pairs it would match otherwise. What a
//! statement gives a table is cast to the column's type outside any plan (`rules::fit::strict_from`), so its fields carry
//! the zone (`given`) and are read there by the same functions (`given_in`). `to_timestamp(n)` is a TIMESTAMPTZ
//! in every session; its siblings (`to_timestamp_millis`), a TIMESTAMP on UTC's clock in a session in UTC, are one in any
//! other (`optimize::register_zoned`), so they stay the instant they were made from. A session in UTC has none of this: its
//! plans and its writes are what they were.
//!
//! What is kept never depends on who writes or reads it: a CHECK, a DEFAULT, a generated column, a grant's filter on rows
//! and a view's rows are worked out in sessions of the node's own, in UTC. A time one of them writes is its maker's, as
//! Postgres keeps it: a DEFAULT's (`default_in`), and a condition's or a view's query's (`Constants`), kept as the instant.
use crate::optimize::{any_expr, Looks};
use chrono::{DateTime, LocalResult, Offset, TimeDelta, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, FixedSizeListArray, Int64Array, LargeListArray, ListArray, PrimitiveArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Schema, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use pondra_base::zone_clock::{Clock, Kept};
use pondra_base::{columnar, date_trunc, nested};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SEC;
/// A plain TIMESTAMP in microseconds, as the clocks here are read and written.
const PLAIN: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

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

/// The session's zone where it isn't UTC: what a function made for the session keeps, and what a write's rows are marked with.
pub fn elsewhere(config: &ConfigOptions) -> Option<String> {
    config.execution.time_zone.clone().filter(|z| !is_utc(Some(z)))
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

/// `wall_of` and `instant_of` in one zone, for each row of a column: what its rules say is asked once for the rows near each other.
#[derive(Debug, Clone)]
struct Rows {
    zone: Zone,
    clock: Option<Clock>,
}

impl Rows {
    fn of(zone: Zone) -> Rows {
        let clock = match zone {
            Zone::Fixed(_) => None,
            Zone::Named(tz) => Some(Clock::of(tz)),
        };
        Rows { zone, clock }
    }

    #[inline]
    fn wall(&mut self, us: i64) -> Result<i64> {
        match self.clock.as_mut().and_then(|c| c.at(us.div_euclid(MICROS_PER_SEC))) {
            Some(east) => us.checked_add(east * MICROS_PER_SEC).ok_or_else(out_of_range),
            None => wall_of(us, self.zone),
        }
    }

    #[inline]
    fn instant(&mut self, us: i64) -> Result<i64> {
        match self.clock.as_mut().and_then(|c| c.reading(us.div_euclid(MICROS_PER_SEC))) {
            Some(east) => us.checked_sub(east * MICROS_PER_SEC).ok_or_else(out_of_range),
            None => instant_of(us, self.zone),
        }
    }
}

/// The instant at which the clock of the region `name`, in any case, reads `clock`, both microseconds since 1970
/// (`instant_of`); None where no region has the name.
pub(crate) fn instant(name: &str, clock: i64) -> Option<i64> {
    let region = chrono_tz::TZ_VARIANTS.iter().find(|z| z.name().eq_ignore_ascii_case(name))?;
    instant_of(clock, Zone::Named(region.name().parse().ok()?)).ok()
}

/// Whether `zone`'s clock keeps one offset for the two days before the instant `us` and the two after it.
fn steady(us: i64, zone: Zone) -> bool {
    let offset = |us: Option<i64>| us.and_then(|us| wall_of(us, zone).ok()?.checked_sub(us));
    let here = offset(Some(us));
    here.is_some() && (-2..=2).all(|d| offset(us.checked_add(d * MICROS_PER_DAY)) == here)
}

/// A text that names no zone as the text of the instant `zone`'s clock reads it at (`2024-02-29 19:00:00Z`): `instant_of`'s
/// rule beside a clock change. None for a text that names its own zone, or is no timestamp: it stays as it is, and is read
/// or refused as it is anywhere (`stamp_text`).
fn instant_text(s: &str, zone: Zone) -> Option<String> { crate::stamp_text::at(s, &|clock| instant_of(clock, zone).ok()) }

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

/// `convert` for one zone, `fixed` where it is one offset: a named one's rules are asked once for the rows near each other.
fn converted(x: &ArrayRef, read: Read, zone: Option<Zone>, session: Zone, session_text: &str) -> Result<ArrayRef> {
    let zone = match zone {
        Some(Zone::Fixed(off)) if read != Read::Date => return fixed(x, read, off, session_text),
        Some(zone) => zone,
        None => return convert(x, read, |_| Ok(None), session, session_text),
    };
    let (mut there, mut here) = (Rows::of(zone), Rows::of(session));
    let out = columnar::each_of(x.as_primitive::<TimestampMicrosecondType>(), |v| match read {
        Read::Zoned => there.wall(v),
        Read::Plain => there.instant(v),
        Read::Date => here.instant(v).and_then(|v| there.wall(v)),
    })?;
    Ok(Arc::new(out.with_timezone_opt((read == Read::Plain).then_some(session_text))))
}

/// The wall clock in `zone` of the zoned timestamps `x`, as plain ones in microseconds.
fn walls(x: &ArrayRef, zone: Zone) -> Result<ArrayRef> {
    converted(&cast(x, &DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())))?, Read::Zoned, Some(zone), zone, "")
}

/// Moments as the clock a function reads (`to_char`'s templates, `age`): plain timestamps in microseconds, a zoned one its
/// wall clock in the session's zone (`elsewhere`; None: a session in UTC, whose clock Arrow's cast gives).
pub fn clock(x: &ArrayRef, zone: Option<&str>) -> Result<ArrayRef> {
    match (x.data_type(), zone) {
        (DataType::Timestamp(_, Some(_)), Some(z)) => walls(x, session(z)?),
        _ => Ok(cast(x, &PLAIN)?),
    }
}

/// How far east of UTC the clock of the session's zone `text` is at an instant (microseconds since 1970), in seconds, and
/// what it is called there, `EST` (its offset for a zone with no names): what `to_char` writes of it.
pub fn offsets(text: &str) -> Result<impl Fn(i64) -> (i32, String)> {
    let zone = session(text)?;
    #[cfg(feature = "lake")]
    let named = text.parse::<chrono_tz::Tz>().ok(); // (Arrow's own zone writes its offset for its name; a page has that alone)
    Ok(move |us: i64| {
        let east = wall_of(us, zone).map_or(0, |wall| ((wall - us) / MICROS_PER_SEC) as i32);
        #[cfg(feature = "lake")]
        if let (Some(tz), Some(at)) = (named, DateTime::<Utc>::from_timestamp_micros(us)) {
            return (east, tz.offset_from_utc_datetime(&at.naive_utc()).to_string());
        }
        (east, crate::pg_formats::offset_text(east, false))
    })
}

/// `x` with `f` run over its values, or over a list's (at any depth), whose type becomes that of what `f` gives.
pub(crate) fn leaves(x: &ArrayRef, f: &dyn Fn(&ArrayRef) -> Result<ArrayRef>) -> Result<ArrayRef> {
    let item = |of: &FieldRef, v: &ArrayRef| Arc::new(of.as_ref().clone().with_data_type(v.data_type().clone()));
    Ok(match x.data_type() {
        DataType::List(of) => {
            let l = x.as_list::<i32>();
            let v = leaves(l.values(), f)?;
            Arc::new(ListArray::try_new(item(of, &v), l.offsets().clone(), v, l.nulls().cloned())?)
        }
        DataType::LargeList(of) => {
            let l = x.as_list::<i64>();
            let v = leaves(l.values(), f)?;
            Arc::new(LargeListArray::try_new(item(of, &v), l.offsets().clone(), v, l.nulls().cloned())?)
        }
        DataType::FixedSizeList(of, n) => {
            let l = x.as_fixed_size_list();
            let v = leaves(l.values(), f)?;
            Arc::new(FixedSizeListArray::try_new(item(of, &v), *n, v, l.nulls().cloned())?)
        }
        _ => f(x)?,
    })
}

/// The texts of `x`, each as `instant_text` gives it in `zone`, in the text type they came in.
fn texts_in(x: &ArrayRef, zone: Zone) -> Result<ArrayRef> {
    let texts = cast(x, &DataType::Utf8)?;
    let read: StringArray = texts.as_string::<i32>().iter().map(|s| s.map(|s| instant_text(s, zone).map_or(Cow::Borrowed(s), Cow::Owned))).collect();
    Ok(cast(&(Arc::new(read) as ArrayRef), x.data_type())?)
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
    /// `pondra_at_time_zone(x) >= a constant` as `x >= ` that constant on x's own clock, so a comparison of a TIMESTAMP
    /// column with a TIMESTAMPTZ (`ts >= now() - INTERVAL '1 day'`) still prunes files by it. Only where the zone's clock
    /// doesn't change near the constant (`steady`): beside a change the order of clocks isn't the order of instants, and
    /// each row is asked.
    fn preimage(&self, args: &[Expr], lit_expr: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        let ([x], Some(ScalarValue::TimestampMicrosecond(Some(at), _))) = (args, lit_expr.as_literal()) else { return Ok(PreimageResult::None) };
        let DataType::Timestamp(TimeUnit::Microsecond, label) = info.get_data_type(x)? else { return Ok(PreimageResult::None) };
        let zone = session(&self.session)?;
        let from = if label.is_some() { instant_of(*at, zone) } else { wall_of(*at, zone) }; // (the x that answers `at`)
        let Ok(from) = from else { return Ok(PreimageResult::None) };
        let instant = if label.is_some() { from } else { *at };
        let (true, Some(past)) = (steady(instant, zone), from.checked_add(1)) else { return Ok(PreimageResult::None) };
        let bound = |us: i64| ScalarValue::TimestampMicrosecond(Some(us), label.clone());
        Ok(PreimageResult::Range { expr: x.clone(), interval: Box::new(Interval::try_new(bound(from), bound(past))?) })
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
            None => converted(&x, read, Some(session_zone), session_zone, &self.session)?,
            Some(ColumnarValue::Scalar(z)) => converted(&x, read, scalar_zone(z)?, session_zone, &self.session)?,
            Some(ColumnarValue::Array(z)) => convert(&x, read, |i| array_zone(z, i), session_zone, &self.session)?,
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// `pondra_session_text(t)`: a column's texts (a list's too) as `instant_text` gives each in the session's zone.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SessionText {
    session: String,
    signature: Signature,
}

pub(crate) const SESSION_TEXT: &str = "pondra_session_text";

impl ScalarUDFImpl for SessionText {
    fn name(&self) -> &str {
        SESSION_TEXT
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let zone = session(&self.session)?;
        let x = args.args[0].to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(leaves(&x, &|x| texts_in(x, zone))?))
    }
}

/// `pondra_session_plus(t, i)` and `pondra_session_minus(t, i)`: a TIMESTAMPTZ and an interval as Postgres adds them, its
/// months and then its days on the session's wall clock (a day over a clock change is 23 or 25 hours, and a time the clock
/// skips or repeats reads as `instant_of` reads one, where Arrow's arithmetic refuses it), then its time.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Shift {
    session: String,
    minus: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Shift {
    fn name(&self) -> &str {
        if self.minus { "pondra_session_minus" } else { "pondra_session_plus" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let x = args.args[0].to_array(args.number_rows)?;
        let DataType::Timestamp(unit, _) = x.data_type() else { return Err(DataFusionError::Internal(format!("{} takes a timestamp, not {}", self.name(), x.data_type()))) };
        let one = matches!(args.args[1], ColumnarValue::Scalar(_));
        let mut shift = Shifted { rows: Rows::of(session(&self.session)?), unit: *unit, minus: self.minus, months: one.then(Kept::new) };
        let counts = cast(&x, &DataType::Int64)?;
        let counts = counts.as_primitive::<Int64Type>();
        let moved: Int64Array = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::IntervalMonthDayNano(Some(by))) => columnar::each_of(counts, |v| shift.of(v, *by))?,
            by => {
                let by = by.to_array(args.number_rows)?;
                let rows = counts.iter().zip(by.as_primitive::<IntervalMonthDayNanoType>().iter());
                rows.map(|(v, by)| v.zip(by).map(|(v, by)| shift.of(v, by)).transpose()).collect::<Result<_>>()?
            }
        };
        Ok(ColumnarValue::Array(cast(&(Arc::new(moved) as ArrayRef), x.data_type())?))
    }
}

/// What moves an instant, a count of `unit`s since 1970, by an interval, or back by it (`minus`), as `Shift` says.
#[derive(Debug, Clone)]
pub(crate) struct Shifted {
    rows: Rows,
    unit: TimeUnit,
    minus: bool,
    /// Where the interval's months take a day (counted from 1970). None where each row has an interval of its own.
    months: Option<Kept>,
}

impl Shifted {
    /// Of microseconds, on the clock of a zone by its name; UTC's where there is none.
    pub(crate) fn in_zone(name: Option<&str>) -> Result<Shifted> {
        let zone = name.map_or(Ok(Zone::Fixed(0)), session)?;
        Ok(Shifted { rows: Rows::of(zone), unit: TimeUnit::Microsecond, minus: false, months: None })
    }

    pub(crate) fn of(&mut self, v: i64, by: IntervalMonthDayNano) -> Result<i64> {
        // (whole microseconds, and the nanoseconds past them)
        let (us, past) = match self.unit {
            TimeUnit::Second => (v.checked_mul(MICROS_PER_SEC), 0),
            TimeUnit::Millisecond => (v.checked_mul(1_000), 0),
            TimeUnit::Microsecond => (Some(v), 0),
            TimeUnit::Nanosecond => (Some(v.div_euclid(1_000)), v.rem_euclid(1_000)),
        };
        let mut us = us.ok_or_else(out_of_range)?;
        let way = if self.minus { -1 } else { 1 };
        if by.months != 0 {
            let wall = self.rows.wall(us)?;
            let day = self.months_on(wall.div_euclid(MICROS_PER_DAY), by.months);
            us = self.rows.instant(day.checked_mul(MICROS_PER_DAY).and_then(|us| us.checked_add(wall.rem_euclid(MICROS_PER_DAY))).ok_or_else(out_of_range)?)?;
        }
        if by.days != 0 {
            let days = (way * i64::from(by.days)).checked_mul(MICROS_PER_DAY).ok_or_else(out_of_range)?;
            let wall = self.rows.wall(us)?.checked_add(days).ok_or_else(out_of_range)?;
            us = self.rows.instant(wall)?;
        }
        let past = past + way * by.nanoseconds.rem_euclid(1_000);
        us = us.checked_add(way * by.nanoseconds.div_euclid(1_000) + past.div_euclid(1_000)).ok_or_else(out_of_range)?;
        Ok(match self.unit {
            TimeUnit::Second => us.div_euclid(MICROS_PER_SEC),
            TimeUnit::Millisecond => us.div_euclid(1_000),
            TimeUnit::Microsecond => us,
            TimeUnit::Nanosecond => i64::try_from(i128::from(us) * 1_000 + i128::from(past.rem_euclid(1_000))).map_err(|_| out_of_range())?,
        })
    }

    /// The day `months` from `day`, or before it: a day past the month's last is its last.
    fn months_on(&mut self, day: i64, months: i32) -> i64 {
        let by = if self.minus { -i64::from(months) } else { i64::from(months) };
        match &mut self.months {
            Some(kept) => kept.get(day, |day| date_trunc::months_on(day, by)),
            None => date_trunc::months_on(day, by),
        }
    }
}

/// Whether a type is text.
pub(crate) fn worded(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

pub(crate) fn dated(t: &DataType) -> bool {
    matches!(t, DataType::Date32 | DataType::Date64)
}

/// Whether a type is, or holds at any depth, a TIMESTAMPTZ labelled with a zone that isn't UTC's.
pub(crate) fn of_another(t: &DataType) -> bool { pondra_base::nested::holds(t, &|t| utc_of(t).is_some()) }

/// The type of a TIMESTAMPTZ labelled with another zone as UTC labels it; None of any other.
fn utc_of(t: &DataType) -> Option<DataType> {
    match t {
        DataType::Timestamp(unit, Some(z)) if !is_utc(Some(z)) => Some(DataType::Timestamp(*unit, Some("+00:00".into()))),
        _ => None,
    }
}

/// `c`, rows no session gave, as a cast to a column of type `wanted` then reads them: on UTC's clock, whatever zone a frame or a
/// file labels them with (`names_another`). Of the same type they are kept as they are.
pub(crate) fn in_utc(c: &ArrayRef, wanted: &DataType) -> Result<ArrayRef> {
    if c.data_type() == wanted || !of_another(c.data_type()) {
        return Ok(c.clone());
    }
    Ok(cast(c, &pondra_base::nested::retyped(c.data_type(), &utc_of))?)
}

/// Whether a type is a TIMESTAMPTZ.
fn zoned(t: &DataType) -> bool {
    matches!(t, DataType::Timestamp(_, Some(_)))
}

/// A list's items' type.
fn item(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type()),
        _ => None,
    }
}

/// A type's values' type: a list's, at any depth, or its own.
pub(crate) fn leaf(t: &DataType) -> &DataType {
    item(t).map_or(t, leaf)
}

/// The type a cast from `from` to `to` reads texts as: `to`, or for a list of them its items' type, at any depth. None where
/// it reads no texts.
pub(crate) fn texts_to<'a>(from: &DataType, to: &'a DataType) -> Option<&'a DataType> {
    match (item(from), item(to)) {
        (Some(from), Some(to)) => texts_to(from, to),
        (None, None) => worded(from).then_some(to),
        _ => None,
    }
}

/// `t` with its TIMESTAMPTZ (or its lists' values) labelled with `zone`: the same instants, read on that zone's clock by the
/// casts and functions that read a clock. None where it changes nothing.
fn labelled(t: &DataType, zone: &Arc<str>) -> Option<DataType> {
    let of = |f: &FieldRef| labelled(f.data_type(), zone).map(|t| Arc::new(f.as_ref().clone().with_data_type(t)));
    match t {
        DataType::Timestamp(unit, Some(z)) if z != zone => Some(DataType::Timestamp(*unit, Some(zone.clone()))),
        DataType::List(f) => of(f).map(DataType::List),
        DataType::LargeList(f) => of(f).map(DataType::LargeList),
        DataType::FixedSizeList(f, n) => of(f).map(|f| DataType::FixedSizeList(f, *n)),
        _ => None,
    }
}

/// `e` cast to `t`.
fn to(e: Expr, t: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(e), t))
}

/// `e` as the type `was`, the one the expression it stands for had, so nothing above it changes type.
fn as_it_was(e: Expr, was: Option<DataType>, schema: &DFSchema) -> Expr {
    match (was, e.get_type(schema)) {
        (Some(was), Ok(now)) if now != was => to(e, was),
        _ => e,
    }
}

/// `plan` with the expressions of each step that has one `looked` is true of rewritten by `f`, under the names they had.
fn rewritten(looked: fn(&Expr) -> bool, plan: LogicalPlan, f: &dyn Fn(Expr, &DFSchema) -> Result<Transformed<Expr>>) -> Result<LogicalPlan> {
    crate::optimize::plans_told(plan, &mut |plan| {
        if !any_expr(&plan, &mut |e| looked(e)) {
            return Ok(Transformed::no(plan));
        }
        let schema = crate::casts::plan_schema(&plan)?;
        let names = NamePreserver::new(&plan);
        crate::optimize::exprs_mapped(plan, &mut |e| {
            let name = names.save(&e);
            let e = crate::optimize::expr_up(e, &mut |e| f(e, &schema))?;
            Ok(e.update_data(|e| name.restore(e)))
        })
    })
    .data()
}

/// The zone `plan`'s TIMESTAMPTZs are read in, where they need reading: the session's; and in a session in UTC, UTC, where the
/// plan reads a column that names another (`names_another`).
fn read_in(plan: &LogicalPlan, config: &ConfigOptions) -> Result<Option<String>> {
    if let Some(zone) = elsewhere(config) {
        return Ok(Some(zone));
    }
    let mut another = false;
    plan.apply_with_subqueries(|step| {
        another |= names_another(step);
        Ok(if another { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(another.then(|| session_text(config)))
}

/// Whether a step reads rows (a table's, or those an expression alone is worked out over, `fit::analyzed`) that have a TIMESTAMPTZ
/// labelled with a zone that isn't UTC's: a frame's, a Parquet file's, or that of a table made from one. Its label says where
/// its rows were made, not whose clock a query reads: Arrow's casts and functions would read that one's, in a session in UTC too.
fn names_another(step: &LogicalPlan) -> bool { step.inputs().is_empty() && step.schema().fields().iter().any(|f| of_another(f.data_type())) }

/// The operands type coercion would pair in UTC, paired in the session's zone before it runs. A DATE compared with a
/// TIMESTAMPTZ is cast to one (its midnight, which `InZone` reads in the session's zone), so the column stays bare and its
/// files are pruned: coercion cast both to a plain TIMESTAMP. A difference with a TIMESTAMPTZ on either side has both
/// labelled with the session's zone: Arrow's arithmetic refuses a column's `+00:00` with `now()`'s zone.
#[derive(Debug)]
pub struct Paired;

/// Whether `op` compares its sides.
fn compares(op: &Operator) -> bool {
    matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom)
}

/// Whether `e` pairs operands, as `Paired` looks at them.
fn pairs(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) => compares(&b.op) || b.op == Operator::Minus,
        Expr::Between(_) | Expr::InList(_) => true,
        _ => false,
    }
}

impl Looks for Paired {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { names_another(step) }

    fn looks_in(&self, e: &Expr, config: &ConfigOptions) -> bool { pairs(e) && !is_utc(config.execution.time_zone.as_deref()) }
}

impl AnalyzerRule for Paired {
    fn name(&self) -> &str {
        "pondra_session_pairs"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        match read_in(&plan, config)? {
            Some(zone) => {
                let zone: Arc<str> = zone.into();
                rewritten(pairs, plan, &|e, schema| Ok(paired(e, schema, &zone)))
            }
            None => Ok(plan),
        }
    }
}

/// `e` with its operands paired as `Paired` says.
fn paired(e: Expr, schema: &DFSchema, zone: &Arc<str>) -> Transformed<Expr> {
    let is = |e: &Expr| e.get_type(schema).unwrap_or(DataType::Null); // (a type not known yet pairs with nothing)
    match e {
        Expr::BinaryExpr(b) if b.op == Operator::Minus => {
            let (l, r) = (is(&b.left), is(&b.right));
            let moment = |t: &DataType| dated(t) || matches!(t, DataType::Timestamp(..));
            let label = |t: &DataType| match t {
                DataType::Timestamp(_, z) => z.clone(),
                _ => None,
            };
            if !(zoned(&l) || zoned(&r)) || !moment(&l) || !moment(&r) || label(&l) == label(&r) {
                return Transformed::no(Expr::BinaryExpr(b));
            }
            let side = |e: Expr, t: DataType| match t {
                DataType::Timestamp(_, Some(z)) if z == *zone => e,
                DataType::Timestamp(unit, _) => to(e, DataType::Timestamp(unit, Some(zone.clone()))),
                _ => to(e, DataType::Timestamp(TimeUnit::Microsecond, Some(zone.clone()))),
            };
            let was = Expr::BinaryExpr(b.clone()).get_type(schema).ok();
            let e = Expr::BinaryExpr(BinaryExpr::new(Box::new(side(*b.left, l)), b.op, Box::new(side(*b.right, r))));
            Transformed::yes(as_it_was(e, was, schema))
        }
        Expr::BinaryExpr(mut b) if compares(&b.op) => {
            let (l, r) = (is(&b.left), is(&b.right));
            if zoned(&l) && dated(&r) {
                b.right = Box::new(to(*b.right, l));
            } else if dated(&l) && zoned(&r) {
                b.left = Box::new(to(*b.left, r));
            } else {
                return Transformed::no(Expr::BinaryExpr(b));
            }
            Transformed::yes(Expr::BinaryExpr(b))
        }
        Expr::Between(mut b) => {
            let types = [is(&b.expr), is(&b.low), is(&b.high)];
            let Some(at) = among(&types) else { return Transformed::no(Expr::Between(b)) };
            let side = |e: Box<Expr>, t: &DataType| if dated(t) { Box::new(to(*e, at.clone())) } else { e };
            (b.expr, b.low, b.high) = (side(b.expr, &types[0]), side(b.low, &types[1]), side(b.high, &types[2]));
            Transformed::yes(Expr::Between(b))
        }
        Expr::InList(mut l) => {
            let types: Vec<DataType> = std::iter::once(is(&l.expr)).chain(l.list.iter().map(is)).collect();
            let Some(at) = among(&types) else { return Transformed::no(Expr::InList(l)) };
            let side = |e: Expr, t: &DataType| if dated(t) { to(e, at.clone()) } else { e };
            l.expr = Box::new(side(*l.expr, &types[0]));
            l.list = l.list.into_iter().zip(&types[1..]).map(|(e, t)| side(e, t)).collect();
            Transformed::yes(Expr::InList(l))
        }
        e => Transformed::no(e),
    }
}

/// The TIMESTAMPTZ among `types`, where a DATE stands beside it.
fn among(types: &[DataType]) -> Option<DataType> {
    types.iter().find(|t| zoned(t)).filter(|_| types.iter().any(dated)).cloned()
}

/// The one place a plan's TIMESTAMPTZs meet the session's zone (the module's text): the casts, calls and sums after type
/// coercion, in a session that isn't in UTC or a plan that reads a column labelled with another zone (`read_in`). Running it
/// again changes nothing.
#[derive(Debug)]
pub struct InZone;

/// Whether `e` may read a clock, as `InZone` looks at it.
fn reads(e: &Expr) -> bool {
    match e {
        Expr::Cast(_) | Expr::TryCast(_) | Expr::ScalarFunction(_) => true,
        Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus),
        _ => false,
    }
}

impl Looks for InZone {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { names_another(step) }

    fn looks_in(&self, e: &Expr, config: &ConfigOptions) -> bool { reads(e) && !is_utc(config.execution.time_zone.as_deref()) }
}

impl AnalyzerRule for InZone {
    fn name(&self) -> &str {
        "pondra_session_zone"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        match read_in(&plan, config)?.and_then(|zone| Here::new(zone, config)) {
            Some(here) => rewritten(reads, plan, &|e, schema| Ok(here.read(e, schema))),
            None => Ok(plan),
        }
    }
}

/// Whether what `plan`, not analyzed yet, gives goes by its session's time zone: a day or an hour of a TIMESTAMPTZ, or its text.
pub(crate) fn clocked(plan: &LogicalPlan, state: &SessionState) -> Result<bool> {
    let read = |zone: &str| {
        let mut config = state.config_options().as_ref().clone();
        config.execution.time_zone = Some(zone.into());
        Ok::<_, DataFusionError>(state.analyzer().execute_and_check(plan.clone(), &config, |_, _| {})?.display_indent().to_string())
    };
    Ok(read("UTC")? != read("Asia/Tashkent")?) // (any zone that isn't UTC)
}

/// Whether a function hands its arguments on, or says what type one is: it reads no clock, so they keep their label. So
/// does each of Pondra's own a rule writes (a join's marker, `InZone`'s, which know the zone) but the three that write text and
/// the two that count days (`date_diff`).
fn hands_on(name: &str) -> bool {
    match name.strip_prefix("pondra_") {
        Some(own) => !matches!(own, "leaf_text" | "nested_text" | "printf" | "date_diff" | "date_sub"),
        None => matches!(
            name,
            "coalesce" | "nullif" | "nvl" | "nvl2" | "greatest" | "least" | "make_array" | "named_struct" | "struct" | "row" | "map" | "make_map" | "get_field" | "array_element" | "arrow_cast" | "arrow_typeof"
        ),
    }
}

/// The session's zone, and the functions that read in it.
struct Here {
    zone: Zone,
    label: Arc<str>,
    wall: ScalarUDF,
    texts: ScalarUDF,
    plus: ScalarUDF,
    minus: ScalarUDF,
}

impl Here {
    /// The session's, its zone's text `text`; None for one Arrow doesn't know (its casts say so, as they did).
    fn new(text: String, config: &ConfigOptions) -> Option<Here> {
        let zone = session(&text).ok()?;
        let shift = |minus| ScalarUDF::new_from_impl(Shift { session: text.clone(), minus, signature: Signature::any(2, Volatility::Immutable) });
        Some(Here {
            zone,
            label: text.as_str().into(),
            wall: udf(config),
            texts: ScalarUDF::new_from_impl(SessionText { session: text.clone(), signature: Signature::any(1, Volatility::Immutable) }),
            plus: shift(false),
            minus: shift(true),
        })
    }

    /// `e` as the session's zone has it, of the type it had.
    fn read(&self, e: Expr, schema: &DFSchema) -> Transformed<Expr> {
        let read = match &e {
            Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => match self.value(expr, field.data_type(), schema) {
                // (a wall clock in microseconds is a TIMESTAMP's already)
                Some(v) if *field.data_type() == PLAIN => Some(v),
                Some(v) => Some(match &e {
                    Expr::TryCast(_) => Expr::TryCast(TryCast::new_from_field(Box::new(v), field.clone())),
                    _ => Expr::Cast(Cast::new_from_field(Box::new(v), field.clone())),
                }),
                None => None,
            },
            Expr::ScalarFunction(f) => self.call(f, schema),
            Expr::BinaryExpr(b) => self.sum(b, schema),
            _ => None,
        };
        read.map_or_else(|| Transformed::no(e), Transformed::yes)
    }

    /// The value a cast of `x` to `to` takes instead of `x`. None: `x` itself.
    fn value(&self, x: &Expr, wanted: &DataType, schema: &DFSchema) -> Option<Expr> {
        let t = &x.get_type(schema).ok()?;
        match (t, wanted) {
            (DataType::Timestamp(unit, Some(z)), DataType::Timestamp(_, None)) => {
                let us = DataType::Timestamp(TimeUnit::Microsecond, Some(z.clone()));
                Some(self.wall.call(vec![if *unit == TimeUnit::Microsecond { x.clone() } else { to(x.clone(), us) }]))
            }
            (DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => {
                Some(self.wall.call(vec![if *t == PLAIN { x.clone() } else { to(x.clone(), PLAIN) }]))
            }
            (t, wanted) if texts_to(t, wanted).is_some_and(zoned) => self.text(x),
            // (its date, its time or its text, on the clock its label names)
            (t, wanted) if worded(leaf(wanted)) || matches!(leaf(wanted), DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)) => Some(to(x.clone(), labelled(t, &self.label)?)),
            _ => None,
        }
    }

    /// The texts `x` as `instant_text` gives them: a literal's is worked out here, once, and stays a literal.
    fn text(&self, x: &Expr) -> Option<Expr> {
        match x {
            Expr::Literal(v, _) if v.is_null() => None,
            Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), meta) => Some(Expr::Literal(ScalarValue::Utf8(Some(instant_text(s, self.zone)?)), meta.clone())),
            // (one already: alone, or as its type's reader takes it, `leaves::spelled`)
            Expr::ScalarFunction(f) if f.func.name() == SESSION_TEXT || f.args.iter().any(|a| matches!(a, Expr::ScalarFunction(f) if f.func.name() == SESSION_TEXT)) => None,
            _ => Some(self.texts.call(vec![x.clone()])),
        }
    }

    /// A call given its TIMESTAMPTZs labelled with the session's zone. (One declared with its arguments' exact types, a
    /// user's own, is given what it declares.)
    fn call(&self, f: &ScalarFunction, schema: &DFSchema) -> Option<Expr> {
        if hands_on(f.func.name()) || matches!(f.func.signature().type_signature, TypeSignature::Exact(_)) {
            return None;
        }
        let labels: Vec<Option<DataType>> = f.args.iter().map(|a| labelled(&a.get_type(schema).ok()?, &self.label)).collect();
        if labels.iter().all(Option::is_none) {
            return None;
        }
        let was = Expr::ScalarFunction(f.clone()).get_type(schema).ok()?;
        let args = f.args.iter().cloned().zip(labels).map(|(a, t)| match t {
            Some(t) => to(a, t),
            None => a,
        });
        let e = Expr::ScalarFunction(ScalarFunction { func: f.func.clone(), args: args.collect() });
        e.get_type(schema).ok()?;
        Some(as_it_was(e, Some(was), schema))
    }

    /// A TIMESTAMPTZ and an interval added on the session's clock (`Shift`). An interval written without days or months is a
    /// span of time, the same in any zone: that sum stays as it is.
    fn sum(&self, b: &BinaryExpr, schema: &DFSchema) -> Option<Expr> {
        let (l, r) = (b.left.get_type(schema).ok()?, b.right.get_type(schema).ok()?);
        let (at, by, span) = match (&l, &b.op, &r) {
            (DataType::Timestamp(_, Some(_)), Operator::Plus | Operator::Minus, DataType::Interval(_)) => (&b.left, &b.right, &r),
            (DataType::Interval(_), Operator::Plus, DataType::Timestamp(_, Some(_))) => (&b.right, &b.left, &l),
            _ => return None,
        };
        if matches!(by.as_ref(), Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(i)), _) if i.months == 0 && i.days == 0) {
            return None;
        }
        let whole = DataType::Interval(IntervalUnit::MonthDayNano);
        let by = if *span == whole { by.as_ref().clone() } else { to(by.as_ref().clone(), whole) };
        let shift = if b.op == Operator::Minus { &self.minus } else { &self.plus };
        Some(shift.call(vec![at.as_ref().clone(), by]))
    }
}

/// Whether a type is a TIMESTAMPTZ, or a list of them (at any depth).
pub fn holds_instants(t: &DataType) -> bool {
    zoned(leaf(t))
}

/// A text given for a TIMESTAMPTZ that no plan reads (a key looked up, a parameter's value), as `instant_text` gives it in
/// `zone`: one that names its own zone, or is no timestamp, is as it is.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn text_in<'a>(s: &'a str, zone: &str) -> Cow<'a, str> {
    session(zone).ok().and_then(|z| instant_text(s, z)).map_or(Cow::Borrowed(s), Cow::Owned)
}

/// The DEFAULT `text` of a column of type `sql_type`, a TIMESTAMPTZ, whose text names no zone (`'2024-03-01 00:00'`, or
/// `TIMESTAMPTZ` before it, or a cast of it to one), as the instant `zone`'s clock reads it at, `'2024-02-29 19:00:00Z'`.
/// Postgres works a literal out once, in the session that gives it, so what the table keeps reads alike in every other.
/// None for any other: it stays as it is written.
#[cfg(feature = "lake")]
pub(crate) fn default_in(text: &str, sql_type: &str, zone: &str) -> Option<String> {
    use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
    if !text.contains('\'') || !zoned(&crate::answer::dtype(sql_type).ok()?) {
        return None;
    }
    let instants = |t: &ast::DataType| matches!(t, ast::DataType::Timestamp(_, ast::TimezoneInfo::Tz | ast::TimezoneInfo::WithTimeZone));
    let whole = Parser::new(&GenericDialect {}).try_with_sql(text).ok()?.parse_expr().ok()?;
    let mut e = &whole;
    let written = loop {
        match e {
            ast::Expr::Nested(inside) => e = inside.as_ref(),
            ast::Expr::Cast { expr, data_type, .. } if instants(data_type) => e = expr.as_ref(),
            ast::Expr::TypedString(typed) if instants(&typed.data_type) => break &typed.value.value,
            ast::Expr::Value(v) => break &v.value,
            _ => return None,
        }
    };
    let ast::Value::SingleQuotedString(s) = written else { return None };
    Some(format!("'{}'", instant_text(s, session(zone).ok()?)?))
}

/// The times a text writes as constants with no zone (`WHERE tz >= '2024-03-01'`), found in it as written. A view's query, a
/// CHECK and a grant's filter are kept and run for others, in the node's zone or their reader's, so there each that its
/// maker's session reads as a TIMESTAMPTZ is written as the instant it reads (`…Z`), as Postgres keeps such a constant. Which
/// are read so only a plan knows (a DATE's `'2024-03-01'` and a text's stay as they are), and a plan doesn't say where in the
/// text its constants stood: so the text is planned with a time of its own in the place of each (`stood_in`), and those the
/// plan holds as instants (`read`) are the ones (`told`). The rest of the text, its comments too, is kept to the letter.
#[cfg(feature = "lake")]
pub(crate) struct Constants<'a> {
    sql: &'a str,
    zone: Zone,
    all: Vec<Constant>,
}

/// One of a text's `Constants`: where it stands (its quotes too), the instant it is in the zone, and what stands in for it.
#[cfg(feature = "lake")]
struct Constant {
    at: std::ops::Range<usize>,
    instant: String,
    stand_in: String,
}

#[cfg(feature = "lake")]
impl<'a> Constants<'a> {
    /// `sql`'s, as a session in `zone` would read them. None: it writes none.
    pub fn of(sql: &'a str, zone: &str) -> Option<Constants<'a>> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        if !sql.contains('\'') {
            return None;
        }
        let (zone, tokens) = (session(zone).ok()?, crate::text::tokens(sql)?);
        let mut all = vec![];
        for (i, token) in tokens.toks.iter().enumerate() {
            let Token::SingleQuotedString(s) = token else { continue };
            let Some(instant) = instant_text(s, zone) else { continue };
            // (a day no other has, far from any a text writes, that nanoseconds still hold; with a time where this one has one)
            let day = chrono::NaiveDate::from_ymd_opt(2201, 1, 1)?.checked_add_days(chrono::Days::new(all.len() as u64))?;
            let stand_in = if s.trim().len() == 10 { day.to_string() } else { format!("{day} 00:00:00") };
            all.push(Constant { at: tokens.start[i]..tokens.end[i], instant, stand_in });
        }
        (!all.is_empty()).then_some(Constants { sql, zone, all })
    }

    /// The same time in two places standing as one, as a `GROUP BY tz >= '2024-03-01'` needs its select list's to.
    pub fn alike(mut self) -> Constants<'a> {
        let mut first: HashMap<String, String> = HashMap::new();
        for c in self.all.iter_mut() {
            c.stand_in = first.entry(self.sql[c.at.clone()].to_string()).or_insert_with(|| c.stand_in.clone()).clone();
        }
        self
    }

    /// The text to plan in the zone.
    pub fn stood_in(&self) -> String { self.with(|_, c| Some(&c.stand_in)) }

    /// Which of them are read as a TIMESTAMPTZ, from the `texts` that a plan of `stood_in` holds once it is analyzed (one of
    /// `alike`'s that is a text or a DATE elsewhere isn't: which is which can't be told).
    pub fn read(&self, texts: &std::collections::HashSet<String>) -> Vec<bool> {
        let instant = |c: &Constant| instant_text(&c.stand_in, self.zone).is_some_and(|t| texts.contains(&t));
        self.all.iter().map(|c| instant(c) && !texts.contains(&c.stand_in)).collect()
    }

    /// The text with those that are `read` as their instants. None: as it is.
    pub fn told(&self, read: &[bool]) -> Option<String> {
        read.contains(&true).then(|| self.with(|i, c| read[i].then_some(&c.instant)))
    }

    /// Does `other`, the same query written another way (its author's), write the same times in the same order?
    pub fn same_as(&self, other: &Constants) -> bool { self.all.iter().map(|c| &c.instant).eq(other.all.iter().map(|c| &c.instant)) }

    fn with<'b>(&'b self, of: impl Fn(usize, &'b Constant) -> Option<&'b String>) -> String {
        let (mut out, mut from) = (String::with_capacity(self.sql.len() + 16), 0);
        for (i, c) in self.all.iter().enumerate() {
            if let Some(text) = of(i, c) {
                out.push_str(&self.sql[from..c.at.start]);
                out.push_str(&format!("'{text}'"));
                from = c.at.end;
            }
        }
        out.push_str(&self.sql[from..]);
        out
    }
}

/// The texts `e` holds as constants, put in `out` (`Constants::read`).
#[cfg(feature = "lake")]
pub(crate) fn constants_in(e: &Expr, out: &mut std::collections::HashSet<String>) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
    crate::optimize::expr_seen(e, &mut |e| {
        if let Expr::Literal(v, _) = e {
            out.extend(v.try_as_str().flatten().map(str::to_string));
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
}

/// The texts an analyzed plan holds as constants, its subqueries' too (`constants_in`).
#[cfg(feature = "lake")]
pub(crate) fn constants_of(plan: &LogicalPlan) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    let _ = crate::optimize::steps_seen(plan, &mut |p| crate::optimize::exprs_seen(p, &mut |e| constants_in(e, &mut out)));
    out
}

/// Whether `e`, a value over `schema`'s columns worked out in a session in UTC (a point UPDATE's SET), is what it is in any
/// zone: a column, or an expression no part of which is a TIMESTAMPTZ. (`to_timestamp_millis` is one only in a session elsewhere.)
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn reads_no_clock(e: &Expr, schema: &DFSchema) -> bool {
    let clocked = |e: &Expr| match e {
        Expr::ScalarFunction(f) if f.func.name().starts_with("to_timestamp") || f.func.name() == "from_unixtime" => true,
        e => e.get_type(schema).map_or(true, |t| zoned(leaf(&t))),
    };
    matches!(e, Expr::Column(_)) || !crate::optimize::any_in(e, &mut |e| clocked(e))
}

/// Whether `e`, an index's over `schema`'s columns, analyzed in UTC, is what it is in any session's zone, as Postgres asks of one
/// (IMMUTABLE): a TIMESTAMPTZ in it is only compared with others, chosen among them, or read on the clock of a zone it names, and a text
/// that it reads as one names its own.
#[cfg(feature = "lake")]
pub(crate) fn same_anywhere(e: &Expr, schema: &DFSchema) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let is = |e: &Expr| e.get_type(schema).is_ok_and(|t| zoned(leaf(&t)));
    let takes = |e: &Expr| {
        let mut any = false;
        let _ = e.apply_children(|x| {
            any |= is(x); // (what is below it is asked by itself)
            Ok(TreeNodeRecursion::Continue)
        });
        any
    };
    let reads = |e: &Expr| {
        let utc = Zone::Fixed(0);
        match e {
            Expr::Column(_) | Expr::Literal(..) | Expr::Alias(_) | Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::Case(_) | Expr::Between(_) | Expr::InList(_) => false,
            Expr::BinaryExpr(b) if compares(&b.op) => false,
            Expr::BinaryExpr(b) if b.op == Operator::Minus => is(&b.left) != is(&b.right),
            Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) if is(e) => match expr.as_ref() {
                Expr::Literal(v, _) => v.try_as_str().flatten().is_some_and(|s| instant_text(s, utc).is_some()),
                from => !is(from),
            },
            Expr::ScalarFunction(f) => match f.func.name() {
                "coalesce" | "nullif" | "greatest" | "least" => false,
                "pondra_at_time_zone" => !matches!(f.args.as_slice(), [_, Expr::Literal(..)]),
                name if name.starts_with("to_timestamp") || name == "from_unixtime" => true,
                _ => is(e) || f.args.iter().any(is),
            },
            e => is(e) || takes(e),
        }
    };
    !crate::optimize::any_in(e, &mut |e| reads(e))
}

/// `fields`, a query's or a CREATE TABLE's as they are planned in a session whose zone is `zone` (`elsewhere`; None: one in
/// UTC, nothing), as a table keeps them: a TIMESTAMPTZ labelled with that zone (`TIMESTAMPTZ '…'`'s, a declared column's)
/// is `+00:00`'s, at any depth, so a table's types don't say who made it.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn kept(fields: Vec<FieldRef>, zone: Option<&str>) -> Vec<FieldRef> {
    let Some(zone) = zone else { return fields };
    fields.into_iter().map(|f| Arc::new(f.as_ref().clone().with_data_type(relabelled(f.data_type(), zone, "+00:00")))).collect()
}

/// `t` with each TIMESTAMPTZ labelled with the zone `from`, at any depth, labelled with `to`: the same instants, on another clock.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub(crate) fn relabelled(t: &DataType, from: &str, to: &str) -> DataType {
    let of = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(relabelled(f.data_type(), from, to)));
    match t {
        DataType::Timestamp(unit, Some(z)) if z.as_ref() == from => DataType::Timestamp(*unit, Some(to.into())),
        DataType::List(f) => DataType::List(of(f)),
        DataType::LargeList(f) => DataType::LargeList(of(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(of(f), *n),
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(of).collect()),
        DataType::Map(f, sorted) => DataType::Map(of(f), *sorted),
        t => t.clone(),
    }
}

/// `a` on the session's clock: each TIMESTAMPTZ in it, at any depth, labelled with the session's zone, which is the one its text is
/// written in. The same instants.
pub(crate) fn on_clock(a: &ArrayRef, config: &ConfigOptions) -> Result<ArrayRef> {
    let here = session_text(config);
    let another = |z: &str| z != here && !(is_utc(Some(z)) && is_utc(Some(&here)));
    let told = |t: &DataType| match t {
        DataType::Timestamp(unit, Some(z)) if another(z) => Some(DataType::Timestamp(*unit, Some(here.as_str().into()))),
        _ => None,
    };
    if !nested::holds(a.data_type(), &|t| told(t).is_some()) {
        return Ok(a.clone());
    }
    relabel(a, &nested::retyped(a.data_type(), &told))
}

/// `a` as `to`, its own type but for the zones its TIMESTAMPTZs are labelled with.
fn relabel(a: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    Ok(match a.data_type() {
        t if t == to => a.clone(),
        DataType::Timestamp(..) => cast(a, to)?, // (from one zone's label to another's: the same counts)
        _ => nested::rebuilt(a, to, &relabel)?,
    })
}

/// The mark on a field of what a statement gives a table (`given`), its value the statement's session's zone: `strict_from`
/// reads it there (`given_in`). A batch with none is read in UTC, as rows no session wrote are (an append's, a log's).
pub const GIVEN_IN: &str = "pondra.given_in";

/// The field of a value of type `t` a statement gives a column, marked as `given` marks a batch's.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn given_field(t: &DataType, zone: &str) -> Field {
    Field::new("given", t.clone(), true).with_metadata(HashMap::from([(GIVEN_IN.to_string(), zone.to_string())]))
}

/// `b`, rows a statement gives a table, its fields of text, dates and times marked with the session's zone (`elsewhere`;
/// None: a session in UTC, nothing). A Spark session's own mark stays (`casts::ZONE_MARK`), and a kept row's ids carry none.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub fn given(b: RecordBatch, zone: Option<&str>) -> Result<RecordBatch> {
    let Some(zone) = zone else { return Ok(b) };
    let read = |f: &FieldRef| {
        let t = leaf(f.data_type());
        (worded(t) || dated(t) || matches!(t, DataType::Timestamp(..))) && !f.metadata().contains_key(crate::casts::ZONE_MARK) && ![crate::text::ROW_ID, crate::text::CREATED].contains(&f.name().as_str())
    };
    let schema = b.schema();
    if !schema.fields().iter().any(read) {
        return Ok(b);
    }
    let marked = schema.fields().iter().map(|f| match read(f) {
        true => {
            let mut told = f.metadata().clone();
            told.insert(GIVEN_IN.to_string(), zone.to_string());
            Arc::new(f.as_ref().clone().with_metadata(told))
        }
        false => f.clone(),
    });
    let marked = Schema::new_with_metadata(marked.collect::<Vec<_>>(), schema.metadata().clone());
    Ok(RecordBatch::try_new_with_options(Arc::new(marked), b.columns().to_vec(), &RecordBatchOptions::new().with_row_count(Some(b.num_rows())))?)
}

/// `c`, a column a statement whose session is in `zone` gives, as what a cast to a column of type `wanted` then keeps: a
/// text, a TIMESTAMP or a DATE for a TIMESTAMPTZ as its instant (`InZone`'s rule for a plan's cast), a TIMESTAMPTZ for a
/// TIMESTAMP, a DATE or a TIME as its wall clock, and for a text labelled with the zone. Anything else is as it is.
pub fn given_in(c: &ArrayRef, zone: &str, wanted: &DataType) -> Result<ArrayRef> {
    let at = session(zone)?;
    let wanted = leaf(wanted);
    leaves(c, &|c| match (c.data_type(), wanted) {
        (t, DataType::Timestamp(_, Some(_))) if worded(t) => texts_in(c, at),
        (DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => converted(&cast(c, &PLAIN)?, Read::Plain, Some(at), at, "+00:00"),
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)) => walls(c, at),
        (DataType::Timestamp(unit, Some(_)), t) if worded(t) => Ok(cast(c, &DataType::Timestamp(*unit, Some(zone.into())))?),
        _ => Ok(c.clone()),
    })
}

/// `given_in` for a function's argument or its answer, a scalar staying one (`optimize::Zoned`).
pub fn value_in(x: &ColumnarValue, zone: &str, wanted: &DataType) -> Result<ColumnarValue> {
    Ok(match x {
        ColumnarValue::Array(a) => ColumnarValue::Array(given_in(a, zone, wanted)?),
        ColumnarValue::Scalar(s) => ColumnarValue::Scalar(ScalarValue::try_from_array(&given_in(&s.to_array()?, zone, wanted)?, 0)?),
    })
}

/// Whether a format reads a zone beside its time (chrono's `%z`, `%s`; a Postgres template's TZH), so what it reads is an
/// instant and not a clock's time.
pub fn names_zone(format: &str) -> bool {
    match format.contains('%') {
        true => ["%z", "%:z", "%#z", "%+", "%s"].iter().any(|z| format.contains(z)),
        false => ["TZH", "TZM"].iter().any(|z| format.to_ascii_uppercase().contains(z)),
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

    /// A column's label (a frame's or a file's `Europe/Paris`) never says whose clock a query reads: the same instants labelled
    /// with it and with UTC's answer alike, in a session in UTC and in another, in a table's column they are put in too.
    #[tokio::test]
    async fn a_columns_own_zone_is_read_as_any_other_columns() {
        use datafusion::arrow::array::TimestampMicrosecondArray;
        let at = [Some(1_711_839_723_000_000), Some(1_719_835_200_000_000), None]; // (2024-03-30 23:02:03 and 2024-07-01 12:00, UTC)
        let of = |zone: &str| Arc::new(TimestampMicrosecondArray::from(at.to_vec()).with_timezone(zone)) as ArrayRef;
        for zone in ["UTC", "America/New_York"] {
            let ctx = session_in(zone).await;
            for (name, label) in [("p", "Europe/Paris"), ("u", "+00:00")] {
                // (built as it is: arrow's own cast to a label takes a time without one for that zone's clock's)
                let (item, there) = (Arc::new(Field::new("item", of(label).data_type().clone(), true)), datafusion::arrow::buffer::NullBuffer::from(vec![true, true, false]));
                let list = Arc::new(ListArray::new(item, datafusion::arrow::buffer::OffsetBuffer::from_lengths([1, 1, 0]), of(label).slice(0, 2), Some(there))) as ArrayRef;
                let s = Arc::new(datafusion::arrow::array::StructArray::from(vec![(Arc::new(Field::new("at", of(label).data_type().clone(), true)), of(label))])) as ArrayRef;
                let rows = RecordBatch::try_from_iter([("v", of(label)), ("l", list), ("s", s)]).unwrap();
                // (a CHECK, an UPDATE's SET: an expression alone, over rows)
                let broken = crate::rules::fit::breaking(&session_in("UTC").await, &rows, "CAST(v AS DATE) = DATE '2024-03-30'").unwrap();
                assert_eq!(broken.iter().collect::<Vec<_>>(), [Some(false), Some(true), Some(false)], "a CHECK of {label}'s");
                ctx.register_batch(name, rows).unwrap();
            }
            for e in [
                "CAST(v AS DATE)", "CAST(v AS VARCHAR)", "CAST(v AS TIMESTAMP)", "CAST(v AS TIME)", "TRY_CAST(v AS DATE)", "CAST(date_trunc('day', v) AS VARCHAR)", "date_part('hour', v)", "to_char(v, '%d %H')",
                "CAST(v + INTERVAL '1 day' AS VARCHAR)", "CAST(v - INTERVAL '1 month' AS VARCHAR)", "v = '2024-03-30 23:02:03+00'", "v >= DATE '2024-03-31'", "v BETWEEN DATE '2024-03-30' AND DATE '2024-03-31'",
                "v IN (TIMESTAMPTZ '2024-03-30 23:02:03+00')", "CAST(v - (SELECT min(v) FROM u) AS VARCHAR)", "concat(v, '')", "CAST(l AS VARCHAR)", "CAST(s['at'] AS DATE)",
            ] {
                let mut seen = vec![];
                for t in ["p", "u"] {
                    let rows = ctx.sql(&format!("SELECT {e} AS x FROM {t}")).await.unwrap_or_else(|x| panic!("{e} of {t}: {x}")).collect().await.unwrap_or_else(|x| panic!("{e} of {t}: {x}"));
                    seen.push(datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string());
                }
                assert_eq!(seen[0], seen[1], "{e} in {zone}");
            }
            let plan = ctx.sql("SELECT v FROM u WHERE v > TIMESTAMPTZ '2024-01-01 00:00+00'").await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
            assert!(!plan.contains("pondra_"), "nothing to read: {plan}");
        }
        for t in [DataType::Date32, DataType::Utf8, PLAIN, DataType::Time64(TimeUnit::Microsecond), DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))] {
            let into = |label: &str| crate::rules::fit::strict_from(&of(label), &Field::new("v", of(label).data_type().clone(), true), &Field::new("c", t.clone(), true)).unwrap();
            assert_eq!(&into("Europe/Paris"), &into("+00:00"), "put into a {t}");
            let kept = |label: &str| crate::rules::fit::strict_to(&of(label), &Field::new("c", t.clone(), true)).unwrap();
            assert_eq!(&kept("Europe/Paris"), &into("+00:00"), "sent into a {t}");
        }
    }

    /// A session in `zone` with an empty table `t` of a TIMESTAMPTZ, a TIMESTAMP and a DATE.
    async fn session_in(zone: &str) -> SessionContext {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Default::default());
        ctx.sql(&format!("SET datafusion.execution.time_zone = '{zone}'")).await.unwrap().collect().await.unwrap();
        let columns = [("tz", DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))), ("ts", PLAIN), ("d", DataType::Date32), ("s", DataType::Utf8)];
        let schema = Schema::new(columns.map(|(n, t)| Field::new(n, t, true)).to_vec());
        ctx.register_table("t", Arc::new(datafusion::datasource::empty::EmptyTable::new(Arc::new(schema)))).unwrap();
        ctx
    }

    /// What `sql` plans to in `zone`, optimized.
    async fn plan_in(zone: &str, sql: &str) -> String {
        session_in(zone).await.sql(sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string()
    }

    /// In any zone a comparison of a TIMESTAMPTZ column with a constant is the bare column with an instant, so files are
    /// pruned by it and a key is looked up (invariant 507): midnight in Karachi is 19:00 the day before in UTC.
    #[tokio::test]
    async fn a_constant_beside_a_column_is_an_instant_before_the_query_runs() {
        let midnight = r#"TimestampMicrosecond(1709233200000000, Some("+00:00"))"#;
        for when in ["tz >= '2024-03-01 00:00'", "tz >= DATE '2024-03-01'", "tz >= '2024-02-29 19:00:00Z'"] {
            let plan = plan_in("Asia/Karachi", &format!("SELECT d FROM t WHERE {when}")).await;
            assert!(plan.contains(&format!("t.tz >= {midnight}")), "{when}: {plan}");
        }
        for when in ["tz = TIMESTAMP '2024-03-01 00:00:00'", "tz IN ('2024-03-01 00:00', '2024-03-02 00:00')", "tz BETWEEN DATE '2024-03-01' AND DATE '2024-03-02'"] {
            let plan = plan_in("Asia/Karachi", &format!("SELECT d FROM t WHERE {when}")).await;
            assert!(plan.contains("1709233200000000") && !plan.contains("CAST(") && !plan.contains("pondra_"), "{when}: {plan}");
        }
    }

    /// A TIMESTAMP column compared with an instant is the bare column with its zone's clock there, but beside a clock change,
    /// where each row is asked: New York's clock went from 02:00 to 03:00 on 2024-03-10.
    #[tokio::test]
    async fn a_plain_column_beside_an_instant_is_bare_away_from_a_clock_change() {
        let plan = plan_in("Asia/Karachi", "SELECT d FROM t WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00'").await;
        assert!(plan.contains("t.ts >= TimestampMicrosecond(1709251200000000, None)"), "{plan}");
        let plan = plan_in("America/New_York", "SELECT d FROM t WHERE ts >= TIMESTAMPTZ '2024-03-10 12:00'").await;
        assert!(plan.contains("pondra_at_time_zone"), "{plan}");
    }

    /// A session in UTC plans what it always did: nothing of this module is in its plans but what a statement calls.
    #[tokio::test]
    async fn a_session_in_utc_has_no_step_of_its_zone() {
        for zone in ["UTC", "+00:00", "Etc/UTC"] {
            let sql = "SELECT CAST(tz AS DATE) AS a, CAST(tz AS TIMESTAMP) AS b, CAST(s AS TIMESTAMPTZ) AS c, date_trunc('day', tz), tz + INTERVAL '1 day', tz - ts FROM t WHERE tz > ts AND tz >= DATE '2024-03-01'";
            let plan = plan_in(zone, sql).await;
            assert!(!plan.contains("pondra_session") && !plan.contains("pondra_at_time_zone"), "{zone}: {plan}");
        }
    }

    /// The rules run again on what they made change nothing (a plan is analyzed more than once: a view's, a spread one's), and
    /// each column keeps the type it has in UTC.
    #[tokio::test]
    async fn the_zone_is_put_in_a_plan_once_and_changes_no_type() {
        let sql = "SELECT CAST(tz AS DATE) AS a, CAST(tz AS VARCHAR) AS b, date_trunc('day', tz) AS c, tz + INTERVAL '1 day' AS e, tz - ts AS g, to_char(tz, 'YYYY') AS h FROM t WHERE tz > ts AND tz >= d AND tz < CAST(s AS TIMESTAMPTZ)";
        let (there, here) = (session_in("Asia/Karachi").await, session_in("UTC").await);
        let config = there.copied_config();
        let analyzed = |ctx: &SessionContext, plan: LogicalPlan| ctx.state().analyzer().execute_and_check(plan, ctx.copied_config().options(), |_, _| {}).unwrap();
        let once = analyzed(&there, there.sql(sql).await.unwrap().into_unoptimized_plan());
        assert!(once.display_indent().to_string().contains("pondra_session_plus"), "{}", once.display_indent());
        let twice = InZone.analyze(Paired.analyze(once.clone(), config.options()).unwrap(), config.options()).unwrap();
        assert_eq!(once.display_indent().to_string(), twice.display_indent().to_string());
        let types = |plan: &LogicalPlan| plan.schema().fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        let utc = analyzed(&here, here.sql(sql).await.unwrap().into_unoptimized_plan());
        assert_eq!(types(&once), types(&utc));
    }

    /// A text with no zone is the instant the session's clock reads it at (Postgres 16.15's, each asked of it); one that names
    /// its zone, or is no timestamp, is as it is.
    #[test]
    fn a_text_with_no_zone_is_read_on_the_sessions_clock() {
        for (text, zone, read) in [
            ("2024-03-01 00:00", "Asia/Karachi", "2024-02-29 19:00:00Z"),
            ("2024-03-01", "Asia/Karachi", "2024-02-29 19:00:00Z"),
            ("2024-03-01T00:00:00.123456", "Asia/Karachi", "2024-02-29 19:00:00.123456Z"),
            ("2024-03-10 02:30:00", "America/New_York", "2024-03-10 07:30:00Z"),
            ("2024-11-03 01:30:00", "America/New_York", "2024-11-03 06:30:00Z"),
            ("2024-03-01 00:00:00", "+05:30", "2024-02-29 18:30:00Z"),
            ("2024-03-01 00:00:00Z", "Asia/Karachi", "2024-03-01 00:00:00Z"),
            ("2024-03-01 00:00:00+02", "Asia/Karachi", "2024-03-01 00:00:00+02"),
            ("soon", "Asia/Karachi", "soon"),
        ] {
            assert_eq!(text_in(text, zone), read, "{text} in {zone}");
        }
        assert!(names_zone("%Y-%m-%d %z") && names_zone("YYYY-MM-DD TZH:TZM") && !names_zone("%Y-%m-%d %H:%M") && !names_zone("YYYY-MM-DD"));
    }

    /// A day added is a day on the clock and 24 hours are a span of time (Postgres 16.15): over New York's two changes.
    #[test]
    fn a_day_is_added_on_the_clock_and_an_hour_is_a_span() {
        let at = |t: &str, months, days, hours: i64, minus| {
            let by = IntervalMonthDayNano::new(months, days, hours * 3_600_000_000_000);
            let mut shift = Shifted { rows: Rows::of(zone("America/New_York")), unit: TimeUnit::Microsecond, minus, months: Some(Kept::new()) };
            naive(shift.of(us(t), by).unwrap())
        };
        assert_eq!(at("2024-03-09 17:00:00", 0, 1, 0, false), "2024-03-10 16:00:00");
        assert_eq!(at("2024-03-09 17:00:00", 0, 0, 24, false), "2024-03-10 17:00:00");
        assert_eq!(at("2024-03-09 07:30:00", 0, 1, 0, false), "2024-03-10 07:30:00", "02:30, which the clock skips");
        assert_eq!(at("2024-11-02 05:30:00", 0, 1, 0, false), "2024-11-03 06:30:00", "01:30, which it reads twice");
        assert_eq!(at("2024-11-04 06:30:00", 0, 1, 0, true), "2024-11-03 06:30:00");
        assert_eq!(at("2024-01-31 17:00:00", 1, 1, 1, false), "2024-03-01 18:00:00", "a month past its end is its last day, then the day");
    }

    /// What is kept from row to row changes no answer: 30,000 moments from 1890 to 2110, and each quarter hour about a few clock changes,
    /// read, converted and moved together as each is alone, by chrono's own months.
    #[test]
    fn many_rows_are_moved_as_each_is() {
        let far = (0..30_000i64).map(|i| (i * 7_919 * 1_000_003) % 7_000_000_000 - 2_500_000_000 + i);
        let near = [1_710_054_000i64, 1_730_613_600, 1_143_900_000, 1_162_089_060, 1_325_239_200].into_iter().flat_map(|c| (-200..200).map(move |i| c + i * 900));
        let moments: Vec<i64> = far.chain(near).map(|s| s * MICROS_PER_SEC + s.rem_euclid(1_000_003)).collect();
        let zoned: ArrayRef = Arc::new(TimestampMicrosecondArray::from(moments.clone()).with_timezone("+00:00"));
        let plain: ArrayRef = Arc::new(TimestampMicrosecondArray::from(moments.clone()));
        let named = ["America/New_York", "Australia/Lord_Howe", "America/St_Johns", "Pacific/Apia", "Africa/Casablanca"].map(|name| (name, zone(name)));
        for (name, here) in named.into_iter().chain([("+05:30", Zone::Fixed(19_800 * MICROS_PER_SEC))]) {
            for (x, read) in [(&zoned, Read::Zoned), (&plain, Read::Plain), (&plain, Read::Date)] {
                let each = convert(x, read, |_| Ok(Some(here)), zone("Asia/Karachi"), "+00:00").unwrap();
                assert_eq!(&converted(x, read, Some(here), zone("Asia/Karachi"), "+00:00").unwrap(), &each, "{name}");
            }
            for (months, days, nanos, minus) in [(1, 0, 0, false), (13, 0, 0, true), (-3, 1, 0, false), (0, 1, 0, false), (0, -40, 3_600_000_000_001, true), (0, 0, -1, false), (0, 0, 1, true)] {
                for (unit, each) in [(TimeUnit::Second, MICROS_PER_SEC), (TimeUnit::Millisecond, 1_000), (TimeUnit::Microsecond, 1)] {
                    let mut shift = Shifted { rows: Rows::of(here), unit, minus, months: Some(Kept::new()) };
                    for us in &moments {
                        let v = us.div_euclid(each);
                        let mut at = v * each;
                        if months != 0 {
                            let wall = DateTime::<Utc>::from_timestamp_micros(wall_of(at, here).unwrap()).unwrap();
                            let by = chrono::Months::new(i32::unsigned_abs(months));
                            let wall = if (months < 0) != minus { wall.checked_sub_months(by) } else { wall.checked_add_months(by) };
                            at = instant_of(wall.unwrap().timestamp_micros(), here).unwrap();
                        }
                        let way = if minus { -1 } else { 1 };
                        if days != 0 {
                            at = instant_of(wall_of(at, here).unwrap() + way * i64::from(days) * MICROS_PER_DAY, here).unwrap();
                        }
                        let at = (i128::from(at) * 1_000 + i128::from(way * nanos)).div_euclid(i128::from(each) * 1_000);
                        assert_eq!(i128::from(shift.of(v, IntervalMonthDayNano::new(months, days, nanos)).unwrap()), at, "{v} {unit:?} by {months} months, {days} days, {nanos} ns, back {minus}, in {name}");
                    }
                }
            }
        }
    }

    /// A filter on a moment's day is one on the moment, in any session's zone, and takes the rows whose day it is; so does one on a
    /// TIMESTAMPTZ's own day, and the parts of a moment are those of what the session's clock shows.
    #[tokio::test]
    async fn a_filter_on_a_day_is_asked_of_the_moment() {
        for zone in ["UTC", "America/New_York", "America/Sao_Paulo", "Asia/Karachi"] {
            let ctx = session_in(zone).await;
            let seconds: Vec<i64> = (0..20_000i64).map(|i| 1_538_000_000 + i * 613).collect();
            let at: Vec<Option<i64>> = seconds.iter().map(|s| (s % 11 != 0).then_some(s * MICROS_PER_SEC + 7)).collect();
            let rows: [(&str, ArrayRef); 2] = [
                ("tz", Arc::new(TimestampMicrosecondArray::from(at.clone()).with_timezone("+00:00"))),
                ("ts", Arc::new(TimestampMicrosecondArray::from(at))),
            ];
            ctx.deregister_table("t").unwrap();
            ctx.register_batch("t", RecordBatch::try_from_iter(rows).unwrap()).unwrap();
            let text = async |sql: String| {
                let rows = ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
                datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string()
            };
            for x in ["ts", "tz"] {
                // (2018-11-04: São Paulo's day has no midnight, New York's 25 hours)
                for test in ["= DATE '2018-11-04'", "= '2018-10-20'", "< DATE '2018-11-04'", "<= DATE '2018-11-05'", "> DATE '2018-11-03'", ">= DATE '2018-11-04'", "<> DATE '2018-11-04'", "BETWEEN DATE '2018-11-01' AND DATE '2018-11-04'", "IN (DATE '2018-11-04', DATE '2018-12-01')", "IS DISTINCT FROM DATE '2018-11-04'"] {
                    let asked = text(format!("SELECT count(*), min({x}), max({x}) FROM t WHERE {x}::DATE {test}")).await;
                    let each = text(format!("SELECT count(*), min({x}), max({x}) FROM t WHERE ({x}::DATE + 0 * extract(day FROM {x})::INT) {test}")).await;
                    assert_eq!(asked, each, "{x}::DATE {test} in {zone}");
                }
                let plan = ctx.sql(&format!("SELECT 1 FROM t WHERE {x}::DATE = DATE '2018-10-20'")).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
                assert!(!plan.contains("CAST") && !plan.contains("pondra_"), "{zone}: {plan}");
                // (a day no constant is beside is a cast, which a join's filter passes over files by as the query runs)
                for asked in [format!("SELECT 1 FROM t JOIN (VALUES (DATE '2018-10-20')) d (day) ON {x}::DATE = day"), format!("SELECT * FROM t ORDER BY {x}::DATE LIMIT 5")] {
                    let plan = ctx.sql(&asked).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string();
                    assert!(plan.contains(" AS Date32)") && !plan.contains("pondra_"), "{zone}: {plan}");
                }
                let turned = text(format!("SELECT day, other, n FROM (SELECT {x}::DATE AS day, date_trunc('day', {x})::DATE AS other, count(*) AS n FROM t GROUP BY 1, 2) WHERE day <> other")).await;
                assert!(!turned.contains("2018"), "{zone}: {turned}");
            }
            for part in ["hour", "dow", "day", "week", "isodow", "minute", "second", "year", "quarter", "millisecond", "doy"] {
                let sql = format!("SELECT count(*) FROM t WHERE extract({part} FROM tz) IS DISTINCT FROM extract({part} FROM tz::TIMESTAMP)");
                assert!(text(sql).await.contains("| 0 "), "{part} in {zone}");
            }
        }
    }

    /// The rows a statement gives a table say their session's zone (`given`), and are read there as they are fitted; those of a
    /// session in UTC say nothing, as rows no session wrote don't. A new table's types never do (`kept`).
    #[test]
    fn a_statements_rows_carry_its_zone_and_a_tables_types_do_not() {
        let zoned = |z: &str| DataType::Timestamp(TimeUnit::Microsecond, Some(z.into()));
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("2024-03-01 00:00"), Some("2024-03-01 00:00:00Z"), None]));
        let days = cast(&(Arc::new(StringArray::from(vec!["2024-03-01"; 3])) as ArrayRef), &DataType::Date32).unwrap();
        let counts: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true), Field::new("d", DataType::Date32, true), Field::new("n", DataType::Int64, true)]);
        let rows = RecordBatch::try_new(Arc::new(schema), vec![texts, days, counts]).unwrap();
        assert_eq!(given(rows.clone(), None).unwrap().schema(), rows.schema(), "a session in UTC's");
        let marked = given(rows, Some("Asia/Karachi")).unwrap();
        let told = |i: usize| marked.schema().field(i).metadata().get(GIVEN_IN).cloned();
        assert_eq!((told(0), told(1), told(2)), (Some("Asia/Karachi".into()), Some("Asia/Karachi".into()), None));
        let target = Field::new("tz", zoned("+00:00"), true);
        let read = |i: usize| crate::rules::fit::strict_from(marked.column(i), marked.schema().field(i), &target).unwrap().as_primitive::<TimestampMicrosecondType>().iter().map(|v| v.map(naive)).collect::<Vec<_>>();
        assert_eq!(read(0), [Some("2024-02-29 19:00:00".to_string()), Some("2024-03-01 00:00:00".to_string()), None]);
        assert_eq!(read(1), vec![Some("2024-02-29 19:00:00".to_string()); 3]);
        let made = |z: &str| vec![Arc::new(Field::new("a", zoned(z), true)), Arc::new(Field::new_list("b", Field::new("item", zoned(z), true), true))];
        assert_eq!(kept(made("Asia/Karachi"), Some("Asia/Karachi")), made("+00:00"));
        assert_eq!(kept(made("Europe/Rome"), Some("Asia/Karachi")), made("Europe/Rome"), "another's label is the query's own");
    }

    /// The times a kept text writes are its maker's instants where the maker's session reads a TIMESTAMPTZ, as Postgres 16.15
    /// keeps them, and as they are written anywhere else: a DATE's, a TIMESTAMP's, a text's, one that names its zone.
    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn a_kept_texts_times_are_its_makers_instants() {
        let ctx = session_in("Asia/Karachi").await;
        for (sql, kept) in [
            ("SELECT d FROM t WHERE tz >= '2024-03-01' -- since March", Some("SELECT d FROM t WHERE tz >= '2024-02-29 19:00:00Z' -- since March")),
            (
                "SELECT d FROM t WHERE d = '2024-03-01' AND tz < TIMESTAMPTZ '2024-03-01 10:00' AND s = '2024-03-01' AND ts > '2024-03-01'",
                Some("SELECT d FROM t WHERE d = '2024-03-01' AND tz < TIMESTAMPTZ '2024-03-01 05:00:00Z' AND s = '2024-03-01' AND ts > '2024-03-01'"),
            ),
            (
                "SELECT '2024-03-02'::timestamptz AS at FROM t WHERE d IN (SELECT d FROM t WHERE tz IN ('2024-03-01', '2024-03-02 00:00+05'))",
                Some("SELECT '2024-03-01 19:00:00Z'::timestamptz AS at FROM t WHERE d IN (SELECT d FROM t WHERE tz IN ('2024-02-29 19:00:00Z', '2024-03-02 00:00+05'))"),
            ),
            ("SELECT d FROM t WHERE tz >= DATE '2024-03-01' AND tz < TIMESTAMP '2024-03-02 00:00:00'", None),
            ("SELECT d FROM t WHERE ts >= '2024-03-01'", None),
        ] {
            let constants = Constants::of(sql, "Asia/Karachi").expect(sql);
            let plan = ctx.sql(&constants.stood_in()).await.unwrap_or_else(|e| panic!("{sql}: {e}")).into_unoptimized_plan();
            let state = ctx.state();
            let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}).unwrap();
            assert_eq!(constants.told(&constants.read(&constants_of(&plan))).as_deref(), kept, "{sql}: {}", plan.display_indent());
        }
        assert!(Constants::of("SELECT d FROM t WHERE tz > '2024-03-01 00:00Z' OR s = 'soon'", "Asia/Karachi").is_none(), "nothing to tell");
        let grouped = Constants::of("SELECT tz > '2024-03-01', count(*) FROM t GROUP BY tz > '2024-03-01'", "Asia/Karachi").unwrap();
        assert!(ctx.sql(&grouped.stood_in()).await.is_err(), "two times, where the text writes one");
        assert!(ctx.sql(&grouped.alike().stood_in()).await.is_ok());
    }

    /// The time a DEFAULT writes for a TIMESTAMPTZ is its maker's instant, as Postgres 16.15 keeps it; any other DEFAULT, and
    /// any other column's, is as it is written.
    #[cfg(feature = "lake")]
    #[test]
    fn a_defaults_time_is_its_makers_instant() {
        let zoned = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())));
        let told = |text: &str| default_in(text, &zoned, "Asia/Karachi");
        for text in ["'2024-03-01 00:00'", "TIMESTAMPTZ '2024-03-01 00:00'", "CAST('2024-03-01 00:00' AS TIMESTAMPTZ)", "('2024-03-01 00:00')"] {
            assert_eq!(told(text).as_deref(), Some("'2024-02-29 19:00:00Z'"), "{text}");
        }
        for text in ["'2024-03-01 00:00:00Z'", "now()", "NULL", "'soon'", "date_trunc('day', now())"] {
            assert_eq!(told(text), None, "{text}");
        }
        for plain in [&PLAIN, &DataType::Utf8] {
            assert_eq!(default_in("'2024-03-01 00:00'", &crate::answer::type_name(plain), "Asia/Karachi"), None);
        }
    }
}
