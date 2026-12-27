//! The Gregorian calendar's arithmetic: a day counted from 1970-01-01 as its year, month and day, and back. The calendar goes on to before
//! it was there, a year before 1 being 0 or less, as Postgres's and DuckDB's do. A year begins in March here, so that a leap day is its last.
//!
//! Nearly every day is worked out by a few multiplications in 32 bits (Neri and Schneider, "Euclidean affine functions and their
//! application to calendar algorithms", 2023), and one past what these hold by Howard Hinnant's divisions, which hold any.

/// So many eras of 400 years before the year 0, so that a day or a year long before 1970 counts from 0 too.
const ERAS: i64 = 82;
/// The days of an era, and those from the year 0's March to 1970.
const ERA: i64 = 146_097;
const TO_1970: i64 = 719_468;

/// Days in a month, from 1, of a year.
pub fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The day that a year's month (from 1) has at a place in it (from 1), counted from 1970-01-01.
#[inline]
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    if !(-ERAS * 400 + 1..2_000_000).contains(&year) || !(1..=12).contains(&month) {
        return far_from_civil(year, month, day);
    }
    let last = u32::from(month <= 2); // (January and February are the last year's)
    let (year, month) = ((year + ERAS * 400) as u32 - last, month as u32 + 12 * last);
    let century = year / 100;
    i64::from(1_461 * year / 4 - century + century / 4 + (979 * month - 2_919) / 32) - ERAS * ERA - TO_1970 + day - 1
}

/// The year, the month and the day, both from 1, that a day counted from 1970-01-01 is.
#[inline]
pub fn civil(days: i64) -> (i64, i64, i64) {
    let Some(n) = days.checked_add(TO_1970 + ERAS * ERA).and_then(|n| u32::try_from(n).ok()).filter(|n| *n < 1 << 30) else { return far(days) };
    let n = 4 * n + 3;
    let (century, day) = (n / ERA as u32, n % ERA as u32 / 4);
    let p = 2_939_745 * u64::from(4 * day + 3);
    let (year, day) = ((p >> 32) as u32, p as u32 / 2_939_745 / 4);
    let m = 2_141 * day + 197_913;
    let (month, next) = (m >> 16, u32::from(day >= 306)); // (January and February are the next year's)
    let year = i64::from(100 * century + year + next) - ERAS * 400;
    (year, i64::from(month - 12 * next), i64::from((m & 0xffff) / 2_141 + 1))
}

/// `civil` of any day.
#[cold]
fn far(days: i64) -> (i64, i64, i64) {
    let z = days + TO_1970;
    let era = z.div_euclid(ERA);
    let doe = z - era * ERA;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// `days_from_civil` of any year.
#[cold]
fn far_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * ERA + doe - TO_1970
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each day of 800 years around 1970, and days far off, by both ways.
    #[test]
    fn a_days_date_by_multiplications_is_the_calendars() {
        let far_off = [-12_699_422, -12_699_423, -719_468, -719_469, 1_061_042_401, 1_061_042_402, 1 << 30, i64::from(i32::MIN), i64::from(i32::MAX), 106_751_991, -106_751_991];
        for day in (-146_097..146_097).chain((-12_699_500..1_061_042_500).step_by(99_991)).chain(far_off) {
            let (y, m, d) = civil(day);
            assert_eq!((y, m, d), far(day), "{day}");
            assert_eq!(days_from_civil(y, m, d), day);
            assert_eq!(far_from_civil(y, m, d), day);
        }
        for year in (-32_801..-32_790).chain(1_999_990..2_000_010).chain([i64::from(i32::MIN), i64::from(i32::MAX)]) {
            (1..=12).for_each(|m| assert_eq!(days_from_civil(year, m, 1), far_from_civil(year, m, 1), "{year}-{m}"));
        }
    }
}
