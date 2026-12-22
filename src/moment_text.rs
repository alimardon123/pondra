//! A date's, a time's or a timestamp's text in the forms Postgres 16 reads and Arrow's parser doesn't, or takes for something
//! else, each written as the ISO text that parser reads: `Jan 5 2024`, `2024-01-05 24:00`, `2024-01-05 10:30`, `040506`.
//! Every reader of such a text asks here: a cast (`casts::wall_text`), a literal (`optimize::Seconds`), a session's zone
//! (`zones`), and a value written into a column (`rules::fit::strict`).

/// The months' names. Postgres reads one whole or as its first three letters, in any case, and `sept`.
const MONTHS: [&str; 12] = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];

/// A timestamp's text as Arrow's parser reads it: a month by its name (`date`), the end of a day (`midnight`), and seconds
/// left out (`optimize::seconds`), written as ISO has them. None for a text it reads as it stands, or refuses: nearly every
/// one is known by a look at a few of its bytes.
pub fn moment(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let plain = b.get(4) == Some(&b'-') && match b.len() {
        10 => b[7] == b'-',
        _ => b.get(13) == Some(&b':') && b.get(16) == Some(&b':') && b.get(11..13) != Some(&b"24"[..]),
    };
    if plain {
        return None;
    }
    let named = date(s);
    let whole = midnight(named.as_deref().unwrap_or(s)).or(named);
    crate::optimize::seconds(whole.as_deref().unwrap_or(s)).or(whole)
}

/// A date with its month by name, and what follows it, as `2024-01-05 …`: `Jan 5 2024`, `5 January, 2024`, `5-Jan-2024` and
/// `2024-Jan-05`. A year has its four digits here, so no text means another day by another `DateStyle` (`1/5/2024` does, and
/// is refused). None for any other text.
pub fn date(s: &str) -> Option<String> {
    if !s.bytes().any(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    let mut rest = s.trim();
    let mut word = || {
        let text = rest;
        let (word, after) = text.split_once(' ').unwrap_or((text, ""));
        rest = after.trim_start();
        word.trim_end_matches(',')
    };
    let first = word();
    let (a, b, c) = match first.split('-').collect::<Vec<_>>()[..] {
        [a, b, c] => (a, b, c),
        [a] => (a, word(), word()),
        _ => return None,
    };
    let (year, month, day) = match (month(a), month(b)) {
        (Some(m), _) => (c, m, b),
        (_, Some(m)) if a.len() == 4 => (a, m, c),
        (_, Some(m)) => (c, m, a),
        _ => return None,
    };
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    let read = year.len() == 4 && matches!(day.len(), 1 | 2) && digits(year) && digits(day);
    read.then(|| format!("{year}-{month:02}-{day:0>2}{}{rest}", if rest.is_empty() { "" } else { " " }))
}

/// The month a word names, from 1.
fn month(word: &str) -> Option<usize> {
    let word = word.to_ascii_lowercase();
    MONTHS.iter().position(|m| word == *m || word == m[..3] || (word == "sept" && *m == "september")).map(|i| i + 1)
}

/// The end of a day, `2024-01-05 24:00` or `… 24:00:00`, as the midnight it is, with the zone after it. Any later time that
/// day is none, and is left to be refused.
fn midnight(s: &str) -> Option<String> {
    let (day, time) = s.trim().split_once([' ', 'T'])?;
    let rest = time.strip_prefix("24:00")?;
    let zone = match rest.strip_prefix(":00") {
        Some(rest) => rest.strip_prefix('.').map_or(rest, |part| part.trim_start_matches('0')),
        None => rest,
    };
    let day = (day.as_bytes().get(4) == Some(&b'-')).then_some(day)?; // (`24-01-02` is no day of the year 24)
    let next = day.parse::<chrono::NaiveDate>().ok()?.succ_opt()?;
    (zone.is_empty() || zone.starts_with([' ', '+', '-', 'Z', 'z'])).then(|| format!("{next} 00:00:00{zone}"))
}

/// A time of day written in digits alone, `040506`, `040506.5` or `0405`, with its colons. Arrow's parser takes such a text
/// for a count of its smallest unit: `040506` was 00:00:00.00004. A whole number that is no time gets a space after it, which
/// that parser refuses. None for any other text.
pub fn clock(s: &str) -> Option<String> {
    let rest = s.trim_start_matches(|c: char| c.is_ascii_digit());
    let digits = &s[..s.len() - rest.len()];
    match digits.len() {
        6 if rest.is_empty() || rest.starts_with('.') => Some(format!("{}:{}:{}{rest}", &digits[..2], &digits[2..4], &digits[4..])),
        4 if rest.is_empty() => Some(format!("{}:{}:00", &digits[..2], &digits[2..])),
        _ => s.parse::<i64>().is_ok().then(|| format!("{s} ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Postgres 16.15's readings, written in the text Arrow's parser reads; None: the text goes to that parser as it is.
    #[test]
    fn a_text_postgres_reads_is_written_as_arrow_reads_it() {
        for (text, read) in [
            ("Jan 5 2024", Some("2024-01-05")),
            ("January 5, 2024", Some("2024-01-05")),
            ("5 JAN 2024", Some("2024-01-05")),
            ("2024 Jan 5", Some("2024-01-05")),
            ("8-Jan-1999", Some("1999-01-08")),
            ("Jan-08-1999", Some("1999-01-08")),
            ("1999-Jan-08", Some("1999-01-08")),
            (" sept 5, 2024  10:11:12.5+02 ", Some("2024-09-05 10:11:12.5+02")),
            ("Jan 5 2024 10:11", Some("2024-01-05 10:11:00")),
            ("Dec 31 2024 24:00", Some("2025-01-01 00:00:00")),
            ("2024-02-28 24:00", Some("2024-02-29 00:00:00")),
            ("2024-01-01T24:00:00", Some("2024-01-02 00:00:00")),
            ("2024-12-31 24:00:00.000Z", Some("2025-01-01 00:00:00Z")),
            ("2024-01-01 24:00 +02", Some("2024-01-02 00:00:00 +02")),
            ("2024-01-01 10:30", Some("2024-01-01 10:30:00")),
            // (as they stand: read by Arrow, or refused by it and by Postgres)
            ("2024-01-01 24:00:01", None),
            ("24-01-02 24:00", None),
            ("2024-01-01 24:00:00.5", None),
            ("Janu 5 2024", None),
            ("Jan Feb 2024", None),
            ("Jan 5", None),
            ("Jan 5-2024", None),
            ("2024-01-01", None),
            ("2024-01-01 10:11:12", None),
            // (read by Postgres alone: a year of two digits and a day and a month in digits, as its DateStyle says)
            ("08-Jan-99", None),
            ("1/8/1999", None),
        ] {
            assert_eq!(moment(text).as_deref(), read, "{text}");
        }
        for (text, read) in [("040506", Some("04:05:06")), ("040506.789", Some("04:05:06.789")), ("0405", Some("04:05:00")), ("5", Some("5 ")), ("12345", Some("12345 ")), ("-5", Some("-5 ")), ("04:05:06", None), ("4:05", None), ("", None)] {
            assert_eq!(clock(text).as_deref(), read, "{text}");
        }
    }
}
