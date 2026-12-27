//! A TIME's text, read as Postgres 16 reads it (`canonical`): `04:05`, `4:5:6.5`, `04:05 PM`, `040506`, `0405`, a zone after it
//! dropped (`04:05:06+02`, `04:05:06 EST`), `24:00:00` and a bare `123` refused. A text with a date is read as a timestamp's is
//! (`stamp_text::clock_of`): `2024-01-02 04:05:06+02` is 04:05:06, and `2024-13-01 04:05` is no day. Arrow's cast read a text of
//! digits alone as nanoseconds (`'040506'` was 00:00:00.000040506), refused one digit where two could stand, and kept digits
//! past the microsecond, which are cut here, as DuckDB cuts them (Postgres rounds).

/// Why a text was refused: it is no time (`Syntax`), or a field passed its range (`Range`).
enum Fail {
    Syntax,
    Range,
}

/// `text` as the text Arrow's cast reads as the time Postgres reads there, or why it is none, in Postgres's words
/// (`stamp_text::code` says their SQLSTATE).
pub fn canonical(text: &str) -> Result<String, String> {
    let us = micros(text)?;
    let (seconds, micros) = (us / 1_000_000, us % 1_000_000);
    let fraction = if micros == 0 { String::new() } else { format!(".{micros:06}") };
    Ok(format!("{:02}:{:02}:{:02}{fraction}", seconds / 3600, seconds / 60 % 60, seconds % 60))
}

/// The microseconds of the day `text` writes: a TIME's own value.
#[inline]
pub fn micros(text: &str) -> Result<i64, String> {
    plain(text.as_bytes()).map_or_else(|| spelled_micros(text), Ok)
}

/// `HH:MM:SS` or `H:MM:SS`, with a fraction of up to nine digits, those past the microsecond cut off.
pub(crate) fn plain(b: &[u8]) -> Option<i64> {
    let two = |tens: u8, ones: u8| {
        let (tens, ones) = (tens.wrapping_sub(b'0'), ones.wrapping_sub(b'0'));
        (tens <= 9 && ones <= 9).then(|| i64::from(tens) * 10 + i64::from(ones))
    };
    let (hour, rest) = match b {
        [ones, b':', rest @ ..] => (two(b'0', *ones)?, rest),
        [tens, ones, b':', rest @ ..] => (two(*tens, *ones)?, rest),
        _ => return None,
    };
    let ([a, b, colon, c, d], fraction) = rest.split_first_chunk()?;
    let (minute, second) = (two(*a, *b)?, two(*c, *d)?);
    if *colon != b':' || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut micros = 0;
    if let Some((dot, digits)) = fraction.split_first() {
        if *dot != b'.' || digits.is_empty() || digits.len() > 9 {
            return None;
        }
        let mut place = 100_000;
        for d in digits {
            let d = d.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            micros += i64::from(d) * place;
            place /= 10;
        }
    }
    Some((hour * 3600 + minute * 60 + second) * 1_000_000 + micros)
}

fn spelled_micros(text: &str) -> Result<i64, String> {
    read(text).or_else(|fail| match fail {
        Fail::Syntax => crate::stamp_text::clock_of(text),
        Fail::Range => Err(format!("date/time field value out of range: \"{text}\"")),
    })
}

/// The microseconds of the day `text` writes, a time alone.
fn read(text: &str) -> Result<i64, Fail> {
    let s = match text.trim() {
        s if s.len() > 1 && s.starts_with(['T', 't']) => &s[1..], // (ISO 8601's `T04:05`)
        s => s,
    };
    let end = s.find(|c: char| !(c.is_ascii_digit() || matches!(c, ':' | '.'))).unwrap_or(s.len());
    let (clock, rest) = (&s[..end], s[end..].trim());
    let (half, rest) = match rest.get(..2) {
        Some(h) if h.eq_ignore_ascii_case("am") => (Some(0), rest[2..].trim()),
        Some(h) if h.eq_ignore_ascii_case("pm") => (Some(12), rest[2..].trim()),
        _ => (None, rest),
    };
    // (a region's offset is a day's, so its name after a time alone says none: Postgres refuses it)
    let zone = |z: &str| !z.contains('/') && crate::casts::zone(z) || crate::stamp_text::is_offset(z);
    if !rest.is_empty() && !zone(rest) {
        return Err(Fail::Syntax);
    }
    let (whole, fraction) = clock.split_once('.').map_or((clock, None), |(w, f)| (w, Some(f)));
    let fields: Vec<&str> = match whole.contains(':') {
        true => whole.split(':').collect(),
        false if whole.len() == 6 || whole.len() == 4 && fraction.is_none() => (0..whole.len()).step_by(2).map(|i| &whole[i..i + 2]).collect(),
        false => return Err(Fail::Syntax),
    };
    if fields.iter().any(|f| f.is_empty() || f.len() > 2) || fraction.is_some_and(|f| f.contains(['.', ':'])) {
        return Err(Fail::Syntax);
    }
    let n = |i: usize| fields[i].parse::<i64>().map_err(|_| Fail::Syntax);
    let (hour, minute, second) = match fields.len() {
        3 => (n(0)?, n(1)?, n(2)?),
        2 if fraction.is_some() => (0, n(0)?, n(1)?), // (`04:05.5` is minutes and seconds)
        2 => (n(0)?, n(1)?, 0),
        _ => return Err(Fail::Syntax),
    };
    let hour = match half {
        Some(_) if hour > 12 => return Err(Fail::Range),
        Some(half) => hour % 12 + half,
        None => hour,
    };
    let seconds = hour * 3600 + minute * 60 + second;
    if minute > 59 || second > 60 || seconds >= 86_400 {
        return Err(Fail::Range);
    }
    let micros = (0..6).fold(0, |v, i| v * 10 + fraction.and_then(|f| f.as_bytes().get(i)).map_or(0, |c| i64::from(c - b'0')));
    Ok(seconds * 1_000_000 + micros)
}

#[cfg(test)]
mod tests {
    use super::*;

    // (Postgres 16's answers, but for the digits past the microsecond and 24:00:00, which a TIME here can't hold)
    #[test]
    fn a_time_is_read_as_postgres_reads_it() {
        for (text, want) in [
            ("04:05", "04:05:00"),
            ("4:5:6", "04:05:06"),
            ("4:05:06", "04:05:06"),
            ("4:05:06.25", "04:05:06.250000"),
            ("1:2", "01:02:00"),
            (" 04:05 ", "04:05:00"),
            ("040506", "04:05:06"),
            ("0405", "04:05:00"),
            ("040506.25", "04:05:06.250000"),
            ("04:05.5", "00:04:05.500000"),
            ("04:05:06.1234567", "04:05:06.123456"),
            ("04:05:60", "04:06:00"),
            ("04:05 PM", "16:05:00"),
            ("12:00 am", "00:00:00"),
            ("12:30pm", "12:30:00"),
            ("040506 PM", "16:05:06"),
            ("04:05:06-08", "04:05:06"),
            ("04:05:06 UTC", "04:05:06"),
            ("2024-01-02 04:05:06+02", "04:05:06"),
            ("2024-1-5 04:05", "04:05:00"),
            ("2024-01-05 4:05:06", "04:05:06"),
            ("1/5/2024 04:05", "04:05:00"),
            ("2024-01-05 04:05 America/New_York", "04:05:00"),
            ("04:05:06 EST", "04:05:06"),
            ("04:05:06 gmt+2", "04:05:06"),
            ("T04:05:06", "04:05:06"),
        ] {
            assert_eq!(canonical(text).as_deref(), Ok(want), "{text}");
        }
        for (text, want) in [("", "22007"), ("04", "22007"), ("123", "22007"), ("12345", "22007"), ("04 PM", "22007"), ("2024-01-02", "22007"), ("04:05:06.5.5", "22007"), ("04:05.5:6", "22007"), ("noon", "22007"), ("25:00", "22008"), ("24:00:00", "22008"), ("04:60", "22008"), ("04:05:61", "22008"), ("13:00 pm", "22008"), ("2024-13-01 10:30", "22008"), ("2024-02-30 10:00", "22008"), ("04:05:06 America/New_York", "22007"), ("04:05:06 abc", "22007")] {
            assert_eq!(crate::stamp_text::code(&canonical(text).unwrap_err()), want, "{text}");
        }
        assert_eq!(canonical("é").unwrap_err(), "invalid input syntax for type time: \"é\"");
    }
}
