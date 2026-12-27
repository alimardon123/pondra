//! What a calendar or a zone's rules answer for each row of a column, asked once for the rows that share the answer. A million moments
//! lie in a few hundred days, and a zone's clock changes twice a year: the walk over the calendar, or the search of the zone's rules,
//! is made once a batch for each day or stretch of hours there is in it, and the rows look the answer up.

use chrono::{DateTime, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;

const SLOTS: usize = 1 << 10;

/// The answers of a function of whole numbers, the last of them in the slot that a number's last bits name: days beside each other have
/// a slot each, nearly three years of them.
#[derive(Debug, Clone)]
pub struct Kept(Box<[(i64, i64); SLOTS]>);

impl Kept {
    pub fn new() -> Kept {
        // (a number that no slot of its own holds: no answer is there yet)
        Kept(Box::new(std::array::from_fn(|slot| (!(slot as i64), 0))))
    }

    /// What `f` answers for `n`.
    #[inline]
    pub fn get(&mut self, n: i64, f: impl FnOnce(i64) -> i64) -> i64 {
        let slot = &mut self.0[n as usize % SLOTS];
        if slot.0 != n {
            *slot = (n, f(n));
        }
        slot.1
    }
}

/// How long a stretch of time is whose offset is asked for at its two ends alone, as a power of two in seconds: 18 hours. No zone has
/// left an offset and come back to it in less than 167 (each was asked for every quarter of an hour from 1850 to 2100).
const STRETCH: u32 = 16;
/// An offset that is none: the clock changes in the stretch, or beside it.
const CHANGES: i64 = i64::MIN;
/// More than a clock can be from UTC, in seconds (the furthest was 15 h 13 min, in Alaska).
const FURTHEST: i64 = 16 * 3_600;

/// A zone's clock. Moments and clock times are counted in seconds from 1970, and so are its offsets, east of UTC.
#[derive(Debug, Clone)]
pub struct Clock {
    zone: Tz,
    moments: Kept,
    times: Kept,
}

impl Clock {
    pub fn of(zone: Tz) -> Clock { Clock { zone, moments: Kept::new(), times: Kept::new() } }

    /// Its offset at a moment. None past the calendar's range.
    #[inline]
    pub fn at(&mut self, moment: i64) -> Option<i64> {
        let zone = self.zone;
        match self.moments.get(moment >> STRETCH, |n| alike(zone, n)) {
            CHANGES => offset(zone, moment),
            east => Some(east),
        }
    }

    /// Its offset when it reads `time`, where it changes neither near that time nor within a day of it: it reads such a time once.
    /// Else None, and the zone's own rules say when it reads it, once, twice or never.
    #[inline]
    pub fn reading(&mut self, time: i64) -> Option<i64> {
        let zone = self.zone;
        // (three stretches side by side, each asked at its ends)
        let east = self.times.get(time >> STRETCH, |n| {
            let near = [n - 1, n, n + 1].map(|n| alike(zone, n));
            if near == [near[1]; 3] { near[1] } else { CHANGES }
        });
        (east != CHANGES).then_some(east)
    }
}

const _: () = assert!(FURTHEST < 1 << STRETCH); // (the moment a clock reads a time is in the stretch of that time or in one beside it)

/// The zone's offset at both ends of the `n`th stretch, where it is the same.
fn alike(zone: Tz, n: i64) -> i64 {
    let (first, last) = (n << STRETCH, n << STRETCH | ((1 << STRETCH) - 1));
    let at = offset(zone, first);
    at.filter(|_| at == offset(zone, last)).unwrap_or(CHANGES)
}

/// The zone's offset at a moment, by its rules.
fn offset(zone: Tz, moment: i64) -> Option<i64> {
    let at = DateTime::from_timestamp(moment, 0)?.naive_utc();
    Some(zone.offset_from_utc_datetime(&at).fix().local_minus_utc().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::LocalResult;

    /// Zones whose clocks change by an hour, by half of one or by a day, twice a year, four times or once in a century, and by offsets
    /// of odd seconds before there were zones.
    const ZONES: [&str; 16] = [
        "America/New_York", "Europe/London", "Asia/Kolkata", "Australia/Lord_Howe", "Africa/Casablanca", "Pacific/Apia", "America/St_Johns", "Asia/Gaza",
        "Antarctica/Troll", "Europe/Amsterdam", "Africa/Monrovia", "America/Juneau", "Asia/Tehran", "Pacific/Kwajalein", "UTC", "+05:45",
    ];

    /// The kept answers are the rules' own: at each moment, and at each time a clock reads.
    #[test]
    fn a_clock_says_what_its_zones_rules_say() {
        for name in ZONES {
            let zone: Tz = name.parse().unwrap();
            let (mut clock, mut never_near) = (Clock::of(zone), 0);
            // (1890 to 2040, every 4 hours and some; then every 17 minutes of a year)
            for second in (-2_524_521_600..2_208_988_800).step_by(14_657).chain((1_698_000_000..1_730_000_000).step_by(1_021)) {
                assert_eq!(clock.at(second), offset(zone, second), "{name} at {second}");
                let time = DateTime::from_timestamp(second, 0).unwrap().naive_utc();
                match (clock.reading(second), zone.from_local_datetime(&time)) {
                    (Some(east), LocalResult::Single(one)) => assert_eq!(second - east, one.timestamp(), "{name} reads {time}"),
                    (Some(_), other) => panic!("{name} reads {time} {other:?}, not once"),
                    (None, _) => never_near += 1,
                }
            }
            assert!(never_near < 7_000, "{name}: {never_near} times are left to its rules"); // (of 355,000)
        }
        let mut clock = Clock::of("Europe/Paris".parse().unwrap());
        assert_eq!((clock.at(i64::MAX), clock.reading(i64::MIN)), (None, None), "past the calendar");
    }

    #[test]
    fn an_answer_is_kept_under_its_own_number() {
        let (mut kept, mut asked) = (Kept::new(), 0);
        for n in [0, 0, 1, -1, 1_023, 1_024, 0, i64::MIN, i64::MAX, i64::MAX] {
            assert_eq!(kept.get(n, |n| { asked += 1; n ^ 5 }), n ^ 5);
        }
        assert_eq!(asked, 8, "0 once more after 1,024 took its slot");
    }
}
