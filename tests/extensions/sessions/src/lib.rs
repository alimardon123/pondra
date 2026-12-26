//! `sessions`: a clause of its own (P1). `FROM t SESSIONIZE BY col GAP 'n minutes'` reads `t` as its sessions: a table of its rows
//! with a `session_id`, one more each time a row's `ts` comes more than `n` minutes after the row before it within `col`. Where
//! the word isn't followed by BY it is a column named so, and the text is left as it is. `BABBLE` is the tests' clause (see
//! `babble`). Built to tests/fixtures/extensions/sessions-0.1.wasm by tools/extension_fixture.sh.
use pondra_extension::{setting, Extension};

fn sessions() -> Extension {
    Extension::new("sessions", "0.1")
        .setting("gap", "int", Some("30"), "the gap in minutes SESSIONIZE takes when a statement leaves GAP out")
        .clause("SESSIONIZE", "a table's rows in sessions, with a session_id", sessionize)
        .clause("BABBLE", "a clause that answers what its word after it says (tests: GROW, TWICE, WRITE, FAIL)", babble)
}

/// The tests' clause (`src/clauses.rs`): the word after BABBLE says what it answers. GROW adds to the text at each call, so no
/// round ever ends; LOOP never answers, so only the call's time ends it; TWICE answers two statements; WRITE answers an INSERT; FAIL refuses; LONG answers past `parsed::LONGEST`. Any other word leaves the text as it is.
fn babble(text: &str, at: &[usize]) -> Result<String, String> {
    let p = *at.first().ok_or("BABBLE has no place")?;
    let verb = ident(text[p + "BABBLE".len()..].trim_start()).map_or("", |(v, _)| v);
    match verb.to_ascii_uppercase().as_str() {
        "GROW" => Ok(format!("{text} grown")),
        "TWICE" => Ok("SELECT 1; SELECT 2".into()),
        "WRITE" => Ok("INSERT INTO t VALUES (1)".into()),
        "FAIL" => Err("no thanks".into()),
        // (a loop the optimizer can't drop: the host's clock is what stops it)
        "LOOP" => loop { std::hint::black_box(0u8); },
        "LONG" => Ok(format!("SELECT '{}'", "x".repeat(1 << 20))),
        _ => Ok(text.to_string()),
    }
}

/// Each place of the word, from the last to the first, so an earlier place's offset is still right after a later one is rewritten.
fn sessionize(text: &str, at: &[usize]) -> Result<String, String> {
    let mut out = text.to_string();
    for &p in at.iter().rev() {
        if let Some(rewritten) = one(&out, p)? {
            out = rewritten;
        }
    }
    Ok(out)
}

/// The table before the word at `p`, read as its sessions, or None when the word isn't followed by BY (a column named so).
fn one(text: &str, p: usize) -> Result<Option<String>, String> {
    let Some(rest) = keyword(text[p + "SESSIONIZE".len()..].trim_start(), "BY") else { return Ok(None) };
    let (col, rest) = ident(rest.trim_start()).ok_or("SESSIONIZE BY wants a column")?;
    // (without GAP the gap is the setting `gap`, whose declared default is 30: a session's SET of it never reaches a clause, which
    // is asked with the declared defaults only, so the text a statement means is the same in every session)
    let (minutes, tail) = match keyword(rest.trim_start(), "GAP") {
        Some(rest) => {
            let quoted = rest.trim_start().strip_prefix('\'').and_then(|r| r.split_once('\'')).ok_or("GAP wants a quoted 'n minutes'")?;
            let minutes: u32 = quoted.0.strip_suffix(" minutes").and_then(|n| n.trim().parse().ok()).ok_or("GAP wants 'n minutes'")?;
            (minutes, quoted.1)
        }
        None => (setting("gap").and_then(|n| n.parse().ok()).ok_or("the setting gap is not a number of minutes")?, rest),
    };
    let head = text[..p].trim_end();
    let start = head.char_indices().rev().find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '.')).map_or(0, |(i, c)| i + c.len_utf8());
    let table = &head[start..];
    if table.is_empty() {
        return Err("SESSIONIZE follows the name of a table".into());
    }
    // (a window may not sit in another's argument, so the new sessions are marked in a subquery, and summed over the rows in turn)
    let made = format!(
        "(SELECT *, sum(new_session) OVER (PARTITION BY {col} ORDER BY ts) AS session_id FROM (SELECT *, CASE WHEN lag(ts) OVER (PARTITION BY {col} ORDER BY ts) IS NULL OR ts - lag(ts) OVER (PARTITION BY {col} ORDER BY ts) > INTERVAL '{minutes} minutes' THEN 1 ELSE 0 END AS new_session FROM {table}) AS sized) AS {table}"
    );
    Ok(Some(format!("{}{made}{tail}", &text[..start])))
}

/// `word` at the start of `s`, whole, any case; what follows it.
fn keyword<'a>(s: &'a str, word: &str) -> Option<&'a str> {
    let head = s.get(..word.len())?;
    let tail = &s[word.len()..];
    (head.eq_ignore_ascii_case(word) && tail.starts_with(char::is_whitespace)).then_some(tail)
}

/// A name at the start of `s`, and what follows it.
fn ident(s: &str) -> Option<(&str, &str)> {
    let n = s.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(s.len());
    (n > 0).then(|| (&s[..n], &s[n..]))
}

pondra_extension::export_all!(sessions);
