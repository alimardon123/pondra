//! A TIME's text, read as Postgres 16 reads it (`canonical`): `04:05`, `4:5:6.5`, `04:05 PM`, `040506`, `0405`, a date before it
//! or a zone after it dropped (`2024-01-02 04:05:06+02` is 04:05:06), `24:00:00` and a bare `123` refused. Arrow's cast read a
//! text of digits alone as nanoseconds (`'040506'` was 00:00:00.000040506), refused one digit where two could stand, and
//! kept digits past the microsecond, which are cut here, as DuckDB cuts them (Postgres rounds).

/// Why a text was refused: it is no time (`Syntax`), or a field passed its range (`Range`).
enum Fail {
    Syntax,
    Range,
}

/// `text` as the text Arrow's cast reads as the time Postgres reads there, or why it is none, in Postgres's words.
pub fn canonical(text: &str) -> Result<String, String> {
    read(text).map_err(|fail| match fail {
        Fail::Syntax => format!("invalid input syntax for type time: \"{text}\""),
        Fail::Range => format!("date/time field value out of range: \"{text}\""),
    })
}

/// The SQLSTATE of `canonical`'s refusal: 22008 for a field past its range, 22007 for a text that is no time.
pub fn code(refusal: &str) -> &'static str {
    if refusal.starts_with("date/time field value out of range") { "22008" } else { "22007" }
}

fn read(text: &str) -> Result<String, Fail> {
    let s = undated(text.trim());
    let end = s.find(|c: char| !(c.is_ascii_digit() || matches!(c, ':' | '.'))).unwrap_or(s.len());
    let (clock, rest) = (&s[..end], s[end..].trim());
    let (half, rest) = match rest.get(..2) {
        Some(h) if h.eq_ignore_ascii_case("am") => (Some(0), rest[2..].trim()),
        Some(h) if h.eq_ignore_ascii_case("pm") => (Some(12), rest[2..].trim()),
        _ => (None, rest),
    };
    if !rest.is_empty() && !crate::casts::zone(rest) {
        return Err(Fail::Syntax);
    }
    let (whole, fraction) = clock.split_once('.').map_or((clock, None), |(w, f)| (w, Some(f)));
    let fields: Vec<&str> = match whole.contains(':') {
        true => whole.split(':').collect(),
        false if whole.len() == 6 || whole.len() == 4 && fraction.is_none() => (0..whole.len()).step_by(2).map(|i| &whole[i..i + 2]).collect(),
        false => return Err(Fail::Syntax),
    };
    if fields.iter().any(|f| f.is_empty() || f.len() > 2) || fraction.is_some_and(|f| f.contains('.')) {
        return Err(Fail::Syntax);
    }
    let n = |i: usize| fields[i].parse::<u32>().map_err(|_| Fail::Syntax);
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
    let fraction = fraction.map(|f| f.get(..6).unwrap_or(f)).filter(|f| !f.is_empty()).map(|f| format!(".{f}")).unwrap_or_default();
    Ok(format!("{:02}:{:02}:{:02}{fraction}", seconds / 3600, seconds / 60 % 60, seconds % 60))
}

/// `s` without the date before its time (`2024-01-02 04:05`, `2024-01-02T04:05`) or ISO 8601's `T`.
fn undated(s: &str) -> &str {
    let dated = |d: &[u8]| d.iter().enumerate().all(|(i, c)| if matches!(i, 4 | 7) { *c == b'-' } else { c.is_ascii_digit() });
    match s.as_bytes() {
        b if b.len() > 11 && dated(&b[..10]) && matches!(b[10], b' ' | b'T') => s[11..].trim_start(),
        [b'T' | b't', b'0'..=b'9', ..] => &s[1..],
        _ => s,
    }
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
            ("1:2", "01:02:00"),
            (" 04:05 ", "04:05:00"),
            ("040506", "04:05:06"),
            ("0405", "04:05:00"),
            ("040506.25", "04:05:06.25"),
            ("04:05.5", "00:04:05.5"),
            ("04:05:06.1234567", "04:05:06.123456"),
            ("04:05:60", "04:06:00"),
            ("04:05 PM", "16:05:00"),
            ("12:00 am", "00:00:00"),
            ("12:30pm", "12:30:00"),
            ("040506 PM", "16:05:06"),
            ("04:05:06-08", "04:05:06"),
            ("04:05:06 UTC", "04:05:06"),
            ("2024-01-02 04:05:06+02", "04:05:06"),
            ("T04:05:06", "04:05:06"),
        ] {
            assert_eq!(canonical(text).as_deref(), Ok(want), "{text}");
        }
        for (text, want) in [("", "22007"), ("04", "22007"), ("123", "22007"), ("12345", "22007"), ("04 PM", "22007"), ("2024-01-02", "22007"), ("04:05:06.5.5", "22007"), ("noon", "22007"), ("25:00", "22008"), ("24:00:00", "22008"), ("04:60", "22008"), ("04:05:61", "22008"), ("13:00 pm", "22008")] {
            assert_eq!(code(&canonical(text).unwrap_err()), want, "{text}");
        }
        assert_eq!(canonical("é").unwrap_err(), "invalid input syntax for type time: \"é\"");
    }
}
