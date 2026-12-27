//! A format whose words are digits, names and plain text (`%Y-%m-%d`, `YYYY-MM-DD HH24:MI`), which most formats are: read once,
//! a column of moments is written by it a digit pair at a time, and a text is read by it byte for byte. chrono and
//! `pg_formats` look every row's format up again word by word: 0.3 to 3.4 microseconds a row.
//!
//! The words here mean in every language what they mean in this file. A format with any other word is None, and so is a text
//! that isn't digit for digit what the format writes (`2024-1-2` for `%Y-%m-%d`): the caller reads and writes those its own way.
use crate::moment_text::{pair, texts};
use crate::pg_formats::{Piece, Suffix, Template, DAYS, MONTHS};
use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::ColumnarValue;
use pondra_base::calendar::{civil, days_from_civil, days_in};
use std::collections::HashMap;

/// A format read, as `chrono` or `template` reads it.
#[derive(Debug, PartialEq)]
pub(crate) struct Format {
    parts: Vec<Part>,
}

/// What a word of a format writes. Every number has all its digits, zeros in front.
#[derive(Debug, Clone, PartialEq)]
enum Part {
    Text(String),
    /// Four digits, or more past 9999.
    Year,
    /// The year's last two.
    ShortYear,
    Month,
    Day,
    /// Three digits, the first of January 001.
    DayOfYear,
    Hour,
    /// 01 to 12.
    Hour12,
    Minute,
    Second,
    /// So many of a second's digits, cut.
    Fraction(usize),
    /// `AM` or `PM`.
    Half,
    /// `January`, or its first three letters.
    MonthName { short: bool },
    /// `Monday`, or its first three letters.
    DayName { short: bool },
}

impl Format {
    /// chrono's format `f` (`strftime`'s codes as `friendly` writes them).
    pub(crate) fn chrono(f: &str) -> Option<Format> {
        let mut parts = vec![];
        let mut rest = f;
        while let Some(at) = rest.find('%') {
            plain(&mut parts, &rest[..at]);
            let (part, len) = match rest[at + 1..].as_bytes() {
                [b'Y', ..] => (Part::Year, 1),
                [b'y', ..] => (Part::ShortYear, 1),
                [b'm', ..] => (Part::Month, 1),
                [b'd', ..] => (Part::Day, 1),
                [b'j', ..] => (Part::DayOfYear, 1),
                [b'H', ..] => (Part::Hour, 1),
                [b'I', ..] => (Part::Hour12, 1),
                [b'M', ..] => (Part::Minute, 1),
                [b'S', ..] => (Part::Second, 1),
                [b'f', ..] => (Part::Fraction(9), 1),
                [n @ (b'3' | b'6' | b'9'), b'f', ..] => (Part::Fraction((n - b'0') as usize), 2),
                [b'p', ..] => (Part::Half, 1),
                [b'B', ..] => (Part::MonthName { short: false }, 1),
                [b'b', ..] => (Part::MonthName { short: true }, 1),
                [b'A', ..] => (Part::DayName { short: false }, 1),
                [b'a', ..] => (Part::DayName { short: true }, 1),
                [b'%', ..] => (Part::Text("%".into()), 1),
                _ => return None,
            };
            parts.push(part);
            rest = &rest[at + 1 + len..];
        }
        plain(&mut parts, rest);
        Some(Format { parts })
    }

    /// Postgres's template `t`.
    pub(crate) fn template(t: &Template) -> Option<Format> {
        let mut parts = vec![];
        for piece in &t.pieces {
            let word = match piece {
                Piece::Text(c) => {
                    plain(&mut parts, c.encode_utf8(&mut [0; 4]));
                    continue;
                }
                Piece::Pat(word) if word.suffix == Suffix::None => word,
                Piece::Pat(_) => return None, // (1ST)
            };
            parts.push(match (word.kw, word.fm) {
                ("Mon", _) => Part::MonthName { short: true },
                ("Month", true) => Part::MonthName { short: false }, // (bare of its blanks: FM)
                ("Dy", _) => Part::DayName { short: true },
                ("Day", true) => Part::DayName { short: false },
                ("AM" | "PM", _) => Part::Half,
                (_, true) => return None, // (FM: a number bare of its zeros)
                ("YYYY" | "yyyy", _) => Part::Year,
                ("YY" | "yy", _) => Part::ShortYear,
                ("MM" | "mm", _) => Part::Month,
                ("DD" | "dd", _) => Part::Day,
                ("DDD" | "ddd", _) => Part::DayOfYear,
                ("HH24" | "hh24", _) => Part::Hour,
                ("HH12" | "hh12" | "HH" | "hh", _) => Part::Hour12,
                ("MI" | "mi", _) => Part::Minute,
                ("SS" | "ss", _) => Part::Second,
                ("MS" | "ms", _) => Part::Fraction(3),
                ("US" | "us", _) => Part::Fraction(6),
                _ => return None,
            });
        }
        Some(Format { parts })
    }

    /// `a`'s dates or timestamps as this format writes them; `other` writes those of a year before 1. None where `a`
    /// is neither, or has a zone that isn't UTC.
    pub(crate) fn write(&self, a: &ArrayRef, other: &dyn Fn(usize) -> Result<String>) -> Result<Option<ArrayRef>> {
        if matches!(a.data_type(), DataType::Time32(_) | DataType::Time64(_)) {
            return Ok(None);
        }
        texts(a, other, &|out, seconds, fraction, places| {
            let (days, second) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
            let (year, month, day) = civil(days);
            if year < 1 {
                return false;
            }
            for part in &self.parts {
                match part {
                    Part::Text(t) => out.extend_from_slice(t.as_bytes()),
                    Part::Year => {
                        if year > 9999 {
                            out.extend_from_slice((year / 10_000).to_string().as_bytes());
                        }
                        pair(out, year / 100 % 100);
                        pair(out, year % 100);
                    }
                    Part::ShortYear => pair(out, year % 100),
                    Part::Month => pair(out, month),
                    Part::Day => pair(out, day),
                    Part::DayOfYear => {
                        let day = days - days_from_civil(year, 1, 1) + 1;
                        out.push(b'0' + (day / 100) as u8);
                        pair(out, day % 100);
                    }
                    Part::Hour => pair(out, second / 3600),
                    Part::Hour12 => pair(out, (second / 3600 + 11) % 12 + 1),
                    Part::Minute => pair(out, second / 60 % 60),
                    Part::Second => pair(out, second % 60),
                    Part::Fraction(digits) => {
                        let digit = |n: usize| if n < places { fraction / 10i64.pow((places - 1 - n) as u32) % 10 } else { 0 };
                        out.extend((0..*digits).map(|n| b'0' + digit(n) as u8));
                    }
                    Part::Half => out.extend_from_slice(if second < 43_200 { b"AM" } else { b"PM" }),
                    Part::MonthName { short } => name(out, MONTHS[month as usize - 1], *short),
                    Part::DayName { short } => name(out, DAYS[(days + 4).rem_euclid(7) as usize], *short), // (1970 began on a Thursday)
                }
            }
            true
        })
    }

    /// Whether `read` reads any text by this format: its year, month and day are there, and each number once.
    pub(crate) fn reads(&self) -> bool {
        let count = |p: fn(&Part) -> bool| self.parts.iter().filter(|x| p(x)).count();
        let once = [count(|p| *p == Part::Year), count(|p| *p == Part::Month), count(|p| *p == Part::Day)] == [1; 3];
        let most_once = [count(|p| *p == Part::Hour), count(|p| *p == Part::Minute), count(|p| *p == Part::Second), count(|p| matches!(p, Part::Fraction(_)))].iter().all(|n| *n <= 1);
        let all = self.parts.iter().all(|p| matches!(p, Part::Text(_) | Part::Year | Part::Month | Part::Day | Part::Hour | Part::Minute | Part::Second | Part::Fraction(_)));
        once && most_once && all
    }

    /// The moment `s` tells, in microseconds since 1970, where it is what a format that `reads` writes for one, every digit there.
    pub(crate) fn read(&self, s: &str) -> Option<i64> {
        let mut rest = s.as_bytes();
        let (mut year, mut month, mut day, mut hour, mut minute, mut second, mut micros) = (0, 0, 0, 0, 0, 0, 0);
        for part in &self.parts {
            let (into, digits) = match part {
                Part::Text(t) => {
                    rest = rest.strip_prefix(t.as_bytes())?;
                    continue;
                }
                Part::Year => (&mut year, 4),
                Part::Month => (&mut month, 2),
                Part::Day => (&mut day, 2),
                Part::Hour => (&mut hour, 2),
                Part::Minute => (&mut minute, 2),
                Part::Second => (&mut second, 2),
                Part::Fraction(n) => (&mut micros, *n),
                _ => return None,
            };
            let (number, after) = rest.split_at_checked(digits)?;
            for d in number {
                if !d.is_ascii_digit() {
                    return None;
                }
                *into = *into * 10 + i64::from(d - b'0');
            }
            if let Part::Fraction(n) = part {
                micros = if *n > 6 { micros / 10i64.pow(*n as u32 - 6) } else { micros * 10i64.pow(6 - *n as u32) };
            }
            rest = after;
        }
        let told = rest.is_empty() && year > 0 && (1..=12).contains(&month) && (1..=days_in(year, month)).contains(&day) && hour < 24 && minute < 60 && second < 60;
        told.then(|| (((days_from_civil(year, month, day) * 24 + hour) * 60 + minute) * 60 + second) * 1_000_000 + micros)
    }
}

/// The formats of a call's rows, each different one read once: most calls have one.
pub(crate) struct Formats<F> {
    read: Vec<F>,
    /// Which of `read` a row has; one row's where the call has one format for all.
    rows: Vec<Option<usize>>,
    one: bool,
}

impl<F> Formats<F> {
    /// The formats `f` holds, a text or a column of them, as `read` reads each. None where it doesn't read one.
    pub(crate) fn of(f: &ColumnarValue, read: impl Fn(&str) -> Option<F>) -> Result<Option<Self>> {
        let one = matches!(f, ColumnarValue::Scalar(_));
        let texts = cast(&f.to_array(1)?, &DataType::Utf8)?;
        let (mut all, mut met, mut rows) = (vec![], HashMap::new(), Vec::with_capacity(texts.len()));
        for text in texts.as_string::<i32>() {
            let Some(text) = text else {
                rows.push(None);
                continue;
            };
            if !met.contains_key(text) {
                let Some(format) = read(text) else { return Ok(None) };
                met.insert(text, all.len());
                all.push(format);
            }
            rows.push(Some(met[text]));
        }
        Ok(Some(Formats { read: all, rows, one }))
    }

    /// Row `i`'s format; None for a NULL.
    pub(crate) fn at(&self, i: usize) -> Option<&F> { self.rows[if self.one { 0 } else { i }].map(|n| &self.read[n]) }

    /// The format of all the rows, where the call has one.
    pub(crate) fn one(&self) -> Option<&F> { if self.one { self.at(0) } else { None } }

    /// Every different format.
    pub(crate) fn each(&self) -> &[F] { &self.read }
}

/// Plain text after `parts`, joined to the plain text before it.
fn plain(parts: &mut Vec<Part>, text: &str) {
    match parts.last_mut() {
        Some(Part::Text(before)) => before.push_str(text),
        _ if text.is_empty() => {}
        _ => parts.push(Part::Text(text.into())),
    }
}

fn name(out: &mut Vec<u8>, name: &str, short: bool) { out.extend_from_slice(if short { &name.as_bytes()[..3] } else { name.as_bytes() }) }

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::format::StrftimeItems;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::TimeUnit;
    use std::sync::Arc;

    /// Moments of every kind: the ends of the years written here and past them, midnights, noons, leap days, and seeded ones.
    fn moments() -> Vec<i64> {
        let day = |y, m, d| days_from_civil(y, m, d) * 86_400_000_000;
        let mut at: Vec<i64> = [(1, 1, 1), (1582, 10, 15), (1899, 12, 31), (1970, 1, 1), (2000, 2, 29), (2023, 12, 31), (2024, 2, 29), (2024, 12, 31), (9999, 12, 31), (10_000, 1, 1), (0, 12, 31)]
            .into_iter()
            .flat_map(|(y, m, d)| [0, 1, 43_199_999_999, 43_200_000_000, 86_399_999_999].map(|us| day(y, m, d) + us))
            .collect();
        let mut s = 7u64;
        at.extend((0..3_000).map(|_| {
            s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (s >> 14) as i64 - (1 << 48)
        }));
        at
    }

    /// Each moment's text is chrono's, over timestamps of every unit and dates, and that text is read back as its moment.
    #[test]
    fn chronos_formats_are_written_and_read_as_chrono_does() {
        let formats = [
            "%Y-%m-%d", "%Y-%m-%d %H:%M:%S.%6f", "%d/%m/%Y %H:%M", "%Y%m%dT%H%M%S%3f", "%b %d, %Y at %I:%M %p", "%A, %B %d %%%%", "%a %j %y", "%H:%M:%S.%f|%9f", "année %Y", "%Y",
        ];
        let at: ArrayRef = Arc::new(Int64Array::from_iter(moments().into_iter().map(Some).chain([None])));
        for f in formats {
            let format = Format::chrono(f).expect(f);
            for t in [DataType::Timestamp(TimeUnit::Microsecond, None), DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), DataType::Timestamp(TimeUnit::Second, None), DataType::Date32] {
                let micros = cast(&at, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
                let a = cast(&micros, &t).unwrap();
                let back = cast(&cast(&a, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap(), &DataType::Int64).unwrap();
                let back = back.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                let chronos = |i: usize| chrono::DateTime::from_timestamp_micros(back.value(i)).unwrap().naive_utc().format_with_items(StrftimeItems::new(f)).to_string();
                let got = format.write(&a, &|i| Ok(format!("other {}", chronos(i)))).unwrap().expect("a moment's");
                let got = got.as_string::<i32>();
                assert!(got.is_null(a.len() - 1));
                for i in 0..a.len() - 1 {
                    let (text, wanted) = (got.value(i), chronos(i).replace('+', "")); // (a year past 9999 is written whole)
                    if let Some(theirs) = text.strip_prefix("other ") {
                        let at = back.value(i);
                        assert!(theirs == chronos(i) && !(-62_135_596_800_000_000..253_402_300_800_000_000).contains(&at), "{f} {wanted}");
                        continue;
                    }
                    assert_eq!(text, wanted, "{f} over {t}");
                    if format.reads() && f.contains("%6f") {
                        let read = (back.value(i) < 253_402_300_800_000_000).then(|| back.value(i)); // (a year has four digits; the caller reads the rest)
                        assert_eq!(format.read(text), read, "{text}");
                    }
                }
            }
        }
        for f in ["%Y-%-m-%d", "%F", "%s", "%z", "%Y %", "%5f", "%"] {
            assert_eq!(Format::chrono(f), None, "{f}");
        }
    }

    /// A text is read only where each digit is there and the moment is one there is; `None` is the caller's.
    #[test]
    fn a_text_is_read_digit_for_digit() {
        let (day, second) = (Format::chrono("%d.%m.%Y").unwrap(), Format::chrono("%Y-%m-%d %H:%M:%S.%3f").unwrap());
        assert!(day.reads() && second.reads());
        assert_eq!(day.read("29.02.2024"), Some(days_from_civil(2024, 2, 29) * 86_400_000_000));
        assert_eq!(second.read("1969-12-31 23:59:59.999"), Some(-1_000));
        for text in ["29.02.2023", "9.2.2024", "29.02.2024 ", " 29.02.2024", "29-02-2024", "31.04.2024", "00.01.2024", "01.13.2024", "01.01.0000", "01.01.20240", "٠١.01.2024", ""] {
            assert_eq!(day.read(text), None, "{text}");
        }
        for text in ["2024-01-01 24:00:00.000", "2024-01-01 23:60:00.000", "2024-01-01 23:59:60.000", "2024-01-01 23:59:59.99"] {
            assert_eq!(second.read(text), None, "{text}");
        }
        for f in ["%H:%M", "%Y-%m", "%Y-%m-%d %Y", "%y-%m-%d", "%Y-%b-%d", "%Y-%m-%d %I"] {
            assert!(!Format::chrono(f).unwrap().reads(), "{f}");
        }
    }
}
