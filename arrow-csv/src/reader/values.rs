// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
// Added for Pondra: https://github.com/alimardon123/pondra, ADR-158.

//! Reads the plain spelling of a value in few steps: `YYYY-MM-DD` as a date, that and `HH:MM:SS` as a time, up to 18 digits
//! as a whole number, up to 15 with a point as a float. `None` is any other spelling, which `arrow_cast` reads or refuses.

use arrow_schema::TimeUnit;

/// The days from 1970-01-01 to `YYYY-MM-DD`
#[inline]
pub fn date(text: &[u8]) -> Option<i32> {
    let text: &[u8; 10] = text.try_into().ok()?;
    let digits = [0, 1, 2, 3, 5, 6, 8, 9].map(|i| text[i].wrapping_sub(b'0'));
    if digits.iter().fold(0, |most: u8, d| most.max(*d)) > 9 || text[4] != b'-' || text[7] != b'-' {
        return None;
    }
    let [a, b, c, d, e, f, g, h] = digits.map(|d| d as i32);
    let (year, month, day) = (a * 1000 + b * 100 + c * 10 + d, e * 10 + f, g * 10 + h);
    let leap = if year % 100 == 0 {
        year % 400 == 0
    } else {
        year % 4 == 0
    };
    let last = match month {
        1..=12 if month != 2 => 30 | (month ^ (month >> 3)),
        2 => 28 + leap as i32,
        _ => return None,
    };
    if day == 0 || day > last {
        return None;
    }
    // (years that start in March, so that a leap day is a year's last; 400 years on, so that none is negative)
    let (year, month) = if month > 2 {
        (year + 400, month - 3)
    } else {
        (year + 399, month + 9)
    };
    let before = 365 * year + year / 4 - year / 100 + year / 400;
    Some(before + (153 * month + 2) / 5 + day - 1 - 719_468 - 146_097)
}

/// The milliseconds from 1970-01-01 to `YYYY-MM-DD`, or to that and a time in UTC
#[inline]
pub fn date_time(text: &[u8]) -> Option<i64> {
    match text.len() {
        10 => Some(date(text)? as i64 * 86_400_000),
        _ => time(text, TimeUnit::Millisecond, true),
    }
}

/// `YYYY-MM-DD HH:MM:SS`, or with a `T` between the two, and up to nine digits of a second after a point, as so many of
/// `unit` from 1970-01-01. A `Z` at its end says it is in UTC: without one it is only read where `utc` says so
#[inline]
pub fn time(text: &[u8], unit: TimeUnit, utc: bool) -> Option<i64> {
    let (text, utc) = match text {
        [text @ .., b'Z'] => (text, true),
        text => (text, utc),
    };
    let (whole, fraction) = text.split_at_checked(19)?;
    let whole: &[u8; 19] = whole.try_into().ok()?;
    if !utc || !matches!(whole[10], b' ' | b'T') || whole[13] != b':' || whole[16] != b':' {
        return None;
    }
    let digits = [11, 12, 14, 15, 17, 18].map(|i| whole[i].wrapping_sub(b'0'));
    if digits.iter().fold(0, |most: u8, d| most.max(*d)) > 9 {
        return None;
    }
    let [a, b, c, d, e, f] = digits.map(|d| d as i64);
    let (hour, minute, second) = (a * 10 + b, c * 10 + d, e * 10 + f);
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let seconds = date(&whole[..10])? as i64 * 86_400 + hour * 3600 + minute * 60 + second;
    let nanos = match fraction {
        [] => 0,
        [b'.', digits @ ..] if (1..=9).contains(&digits.len()) => {
            number(digits)? as i64 * 10i64.pow(9 - digits.len() as u32)
        }
        _ => return None,
    };
    match unit {
        TimeUnit::Second => Some(seconds),
        TimeUnit::Millisecond => Some(seconds * 1000 + nanos / 1_000_000),
        TimeUnit::Microsecond => Some(seconds * 1_000_000 + nanos / 1000),
        TimeUnit::Nanosecond => seconds.checked_mul(1_000_000_000)?.checked_add(nanos),
    }
}

/// A number of at most 15 digits, with a point among them or without: both it without its point and the power of ten
/// are floats exactly, so the one divided by the other is the float nearest to it
#[inline]
pub fn float(text: &[u8]) -> Option<f64> {
    const TENS: [f64; 16] = [
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
    ];
    let (negative, digits) = signed(text);
    if digits.is_empty() || digits.len() > 16 {
        return None;
    }
    let (mut number, mut point) = (0, None);
    for (i, byte) in digits.iter().enumerate() {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            if *byte != b'.' || point.is_some() || i == 0 || i + 1 == digits.len() {
                return None;
            }
            point = Some(digits.len() - 1 - i);
            continue;
        }
        number = number * 10 + digit as u64;
    }
    if point.is_none() && digits.len() > 15 {
        return None;
    }
    let number = number as f64 / TENS[point.unwrap_or(0)];
    Some(if negative { -number } else { number })
}

/// A whole number of at most 18 digits, with a `-` or without
#[inline]
pub fn whole(text: &[u8]) -> Option<i64> {
    let (negative, digits) = signed(text);
    let number = number(digits)? as i64;
    Some(if negative { -number } else { number })
}

/// Whether a `-` is before a number, and what is after it
fn signed(text: &[u8]) -> (bool, &[u8]) {
    match text {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    }
}

/// What at most 18 digits say
#[inline]
fn number(digits: &[u8]) -> Option<u64> {
    if digits.is_empty() || digits.len() > 18 {
        return None;
    }
    let mut number = 0;
    for byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        number = number * 10 + digit as u64;
    }
    Some(number)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::{Date32Type, Date64Type, Float64Type, Int64Type};
    use arrow_cast::parse::{Parser, string_to_datetime};
    use chrono::Utc;

    #[test]
    fn a_plain_date_is_what_the_parser_reads() {
        for year in 0..10_000 {
            for month in 0..=13 {
                for day in 0..=32 {
                    let text = format!("{year:04}-{month:02}-{day:02}");
                    assert_eq!(date(text.as_bytes()), Date32Type::parse(&text), "{text}");
                    assert_eq!(
                        date_time(text.as_bytes()),
                        Date64Type::parse(&text),
                        "{text}"
                    );
                }
            }
        }
        for other in [
            "",
            "2020-1-01",
            "2020/01/01",
            "2020-01/01",
            "20200101",
            "2020-01-0a",
            "2020-0:-01",
            "+020-01-01",
            "2020-01-01 ",
            " 2020-01-01",
            "2020-01-1",
            "2020-01-é",
        ] {
            assert_eq!(date(other.as_bytes()), None, "{other}");
        }
    }

    #[test]
    fn a_plain_number_is_what_the_parser_reads() {
        for text in [
            "0",
            "-0",
            "7",
            "-7",
            "0012",
            "123456789012345678",
            "-999999999999999999",
        ] {
            assert_eq!(whole(text.as_bytes()), Int64Type::parse(text), "{text}");
        }
        for other in [
            "",
            "-",
            "+1",
            "--1",
            "1 ",
            " 1",
            "1.0",
            "1e3",
            "12a",
            "1234567890123456789",
            "é",
        ] {
            assert_eq!(whole(other.as_bytes()), None, "{other}");
        }
    }

    #[test]
    fn a_plain_float_is_what_the_parser_reads() {
        let mut seed = 5u64;
        let mut next = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            seed >> 20
        };
        for _ in 0..200_000 {
            let digits = 1 + next() as usize % 15;
            let mut text = format!("{:0digits$}", next() % 10u64.pow(digits as u32));
            if digits > 1 && next() % 4 != 0 {
                text.insert(1 + next() as usize % (digits - 1), '.');
            }
            if next() % 2 == 0 {
                text.insert(0, '-');
            }
            let (read, parsed) = (
                float(text.as_bytes()).unwrap(),
                Float64Type::parse(&text).unwrap(),
            );
            assert_eq!(read.to_bits(), parsed.to_bits(), "{text}");
        }
        for text in [
            "0",
            "-0",
            "-0.0",
            "0.00000000000001",
            "999999999999999",
            "9.99999999999999",
        ] {
            assert_eq!(
                float(text.as_bytes()).unwrap().to_bits(),
                Float64Type::parse(text).unwrap().to_bits(),
                "{text}"
            );
        }
        for other in [
            "",
            "-",
            ".",
            "1.",
            ".5",
            "1.2.3",
            "1e5",
            "+1",
            " 1",
            "nan",
            "inf",
            "1234567890123456",
            "1.234567890123456",
        ] {
            assert_eq!(float(other.as_bytes()), None, "{other}");
        }
    }

    #[test]
    fn a_plain_time_is_what_the_parser_reads() {
        let units = [
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond,
        ];
        let mut read = 0;
        for day in [
            "1970-01-01",
            "1969-12-31",
            "2024-02-29",
            "2023-02-29",
            "0001-01-01",
            "9999-12-31",
            "2020-13-01",
            "1677-09-21",
        ] {
            for between in [" ", "T", "t", "  "] {
                for hour in [
                    "00:00:00", "23:59:59", "24:00:00", "12:60:00", "12:30:60", "9:30:00", "09:30",
                    "01:02:03",
                ] {
                    for rest in [
                        "",
                        ".5",
                        ".123",
                        ".123456",
                        ".999999999",
                        ".1234567890",
                        ".",
                        ".5a",
                        "Z",
                        ".25Z",
                        "+01:00",
                        "z",
                        " Z",
                    ] {
                        let text = format!("{day}{between}{hour}{rest}");
                        let parsed = string_to_datetime(&Utc, &text).ok();
                        for unit in units {
                            let Some(time) = time(text.as_bytes(), unit, true) else {
                                continue;
                            };
                            let at = parsed.unwrap_or_else(|| panic!("{text} was read"));
                            let want = match unit {
                                TimeUnit::Second => at.timestamp(),
                                TimeUnit::Millisecond => at.timestamp_millis(),
                                TimeUnit::Microsecond => at.timestamp_micros(),
                                TimeUnit::Nanosecond => at.timestamp_nanos_opt().unwrap(),
                            };
                            assert_eq!(time, want, "{text} in {unit:?}");
                            assert_eq!(
                                date_time(text.as_bytes()),
                                Date64Type::parse(&text),
                                "{text}"
                            );
                            read += 1;
                        }
                    }
                }
            }
        }
        assert!(read > 600, "{read}");
        assert_eq!(time(b"2024-02-29 01:02:03", TimeUnit::Second, false), None);
        assert_eq!(
            time(b"2024-02-29 01:02:03Z", TimeUnit::Second, false),
            Some(1_709_168_523)
        );
    }
}
