//! A statement's words, read by hand, and the number that statements alike but for their values share: the query history's
//! fingerprint (`history::prints`) and what a write's column lineage is kept by (`column_lineage::Write::key`). Neither needs the
//! tokenizer, which takes about twenty times as long over a bulk write's rows and makes a text of its own for each of its words.

use crate::text::{stretches, Stretch};

/// A word of a statement as its text has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Said<'a> {
    /// A name or a keyword, without quotes.
    Word(&'a str),
    /// A name in quotes, with them.
    Named(&'a str),
    /// A string of any kind, with its quotes and without its prefix (`E'…'`).
    Text(&'a str),
    /// A number, or a parameter (`$1`, `$day`).
    Number(&'a str),
    /// A character of what is left: an operator's, a bracket, a comma.
    Sign(char),
}

/// `sql`'s words one after another, without its comments and the space between them.
pub fn words(sql: &str) -> Vec<Said<'_>> {
    let mut out = Vec::with_capacity(sql.len() / 4);
    let mut quoted = 0..0; // (the last quoted one)
    stretches(sql, |s, r| match s {
        Stretch::Comment => {}
        Stretch::Code => in_code(&sql[r], &mut out),
        Stretch::Quoted => {
            let (b, one) = (sql.as_bytes(), !quoted.is_empty() && quoted.end == r.start);
            let more = one && b[quoted.start] == b[r.start] && b[r.start] != b'$';
            if more {
                out.pop(); // (a quote doubled in one, `'it''s'`, is two stretches side by side)
                quoted.end = r.end;
            } else {
                quoted = r;
            }
            let named = sql[quoted.clone()].starts_with(['"', '`']);
            // (a string's prefix, right before it, is code to `stretches`)
            let before = &sql[..quoted.start];
            match out.as_slice() {
                _ if named || more => {}
                [.., Said::Word("U" | "u"), Said::Sign('&')] if before.ends_with("U&") || before.ends_with("u&") => out.truncate(out.len() - 2),
                [.., Said::Word("e" | "E" | "n" | "N" | "b" | "B" | "x" | "X" | "r" | "R")] if before.ends_with(|c: char| c.is_ascii_alphabetic()) => out.truncate(out.len() - 1),
                _ => {}
            }
            out.push(if named { Said::Named(&sql[quoted.clone()]) } else { Said::Text(&sql[quoted.clone()]) });
        }
    });
    out
}

/// The words of `code`, which has no string, quoted name or comment.
fn in_code<'a>(code: &'a str, out: &mut Vec<Said<'a>>) {
    let b = code.as_bytes();
    let named = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || !c.is_ascii();
    let end = |from: usize, of: &dyn Fn(usize) -> bool| (from..b.len()).find(|&i| !of(i)).unwrap_or(b.len());
    let mut at = 0;
    while at < b.len() {
        let c = b[at];
        let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
        let next = match c {
            _ if c.is_ascii_whitespace() => at + 1,
            b'$' if b.get(at + 1).is_some_and(|c| named(*c)) => {
                let next = end(at + 1, &|i| named(b[i]));
                out.push(Said::Number(&code[at..next]));
                next
            }
            b'0'..=b'9' | b'.' if digit(at + usize::from(c == b'.')) => {
                let next = match b.get(at + 1) {
                    Some(b'x' | b'X') if c == b'0' => end(at + 2, &|i| b[i].is_ascii_hexdigit()),
                    _ => {
                        // (`1_000.5`, and an exponent with its sign: `1.5e-3`. What else follows is a word, as in `1a`)
                        let digits = |from: usize| end(from, &|i| digit(i) || b[i] == b'_' && digit(i + 1));
                        let whole = digits(at);
                        let part = if b.get(whole) == Some(&b'.') { digits(whole + 1) } else { whole };
                        let power = part + 1 + usize::from(matches!(b.get(part + 1), Some(b'-' | b'+')));
                        if matches!(b.get(part), Some(b'e' | b'E')) && digit(power) { digits(power) } else { part }
                    }
                };
                out.push(Said::Number(&code[at..next]));
                next
            }
            _ if named(c) && c != b'$' => {
                let next = end(at + 1, &|i| named(b[i]));
                out.push(Said::Word(&code[at..next]));
                next
            }
            _ => {
                out.push(Said::Sign(c as char)); // (ASCII: every other byte is a word's)
                at + 1
            }
        };
        at = next;
    }
}

/// A number that `said`, a statement's words, shares with those it is alike but for their values: each number and string is one value,
/// and so are NULL, TRUE, FALSE and DEFAULT where a list's items stand, with a sign before one; words without quotes are read in any
/// letter case; and rows alike, one beside the other, are one row (`VALUES (1, 'a'), (2, NULL)`). `lists`: so are the values of a list
/// (`IN (1, 2, 3)`); not for one who counts them. `strings`: a string is told by what it says, as one after FROM names a file; not in the
/// rows of a VALUES.
pub fn alike(said: &[Said], lists: bool, strings: bool) -> u64 {
    const VALUE: u64 = 0;
    let sign = |c: char| 1 + c as u64;
    let (open, close, comma, minus, plus) = (sign('('), sign(')'), sign(','), sign('-'), sign('+'));
    let starts = |out: &[u64]| out.last().is_some_and(|l| *l == open || *l == comma);
    // (each bracket still open, by its place in `out`; and how many were when a VALUES came whose rows these are)
    let (mut out, mut opened, mut rows): (Vec<u64>, Vec<usize>, Option<usize>) = (vec![], vec![], None);
    for word in said {
        if rows == Some(opened.len()) && !matches!(word, Said::Sign('(' | ',')) {
            rows = None;
        }
        let value = match word {
            Said::Number(_) => true,
            Said::Text(_) => !strings || rows.is_some(),
            Said::Word(w) => starts(&out) && ["null", "default", "true", "false"].iter().any(|v| v.eq_ignore_ascii_case(w)),
            _ => false,
        };
        if value {
            if matches!(out.as_slice(), [.., before, s] if (*s == minus || *s == plus) && (*before == open || *before == comma)) {
                out.pop();
            }
            match out.as_slice() {
                [.., VALUE, last] if lists && *last == comma => drop(out.pop()),
                _ => out.push(VALUE),
            }
            continue;
        }
        match word {
            Said::Sign('(') => opened.push(out.len()),
            Said::Word(w) if w.eq_ignore_ascii_case("values") => rows = Some(opened.len()),
            Said::Word(w) if w.eq_ignore_ascii_case("select") => rows = None, // (a query among them reads what it names)
            _ => {}
        }
        out.push(match word {
            Said::Sign(c) => sign(*c),
            Said::Word(w) => crate::text::fnv_of(w.bytes().map(|b| b.to_ascii_lowercase())),
            Said::Named(s) | Said::Text(s) | Said::Number(s) => crate::text::fnv(s.as_bytes()),
        });
        if matches!(word, Said::Sign(')')) {
            let Some(from) = opened.pop() else { continue };
            let long = out.len() - from;
            // (as the one before it, `(…), (…)`: said once)
            if from > long && out[from - 1] == comma && out[from - 1 - long] == open && out[from - 1 - long..from - 1] == out[from..] {
                out.truncate(from - 1);
            }
            debug_assert_eq!(out.last(), Some(&close));
        }
    }
    crate::text::fnv_of(out.iter().flat_map(|w| w.to_le_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::tokenizer::Token;

    /// Read by hand, a statement has the words that the tokenizer reads in it: over the repository's SQL.
    #[test]
    fn the_words_read_by_hand_are_the_tokenizers() {
        // (left out: MySQL's hint, code to the tokenizer alone, `stretches`; a few signs, of a word or not; and what only one of the two
        // takes for a number's end: `1_000`, `0X1F`, `1L`, or for a string: `r"a"`)
        let own = regex::Regex::new(r#"/\*!|[^\x00-\x7F]|[#@]|\$(?:\W|$)|\d_\d|0X|\d[LYS]\b|[rRbB]"|[qQ]'"#).expect("a regex");
        let mut read = 0;
        for sql in crate::passes::tests::corpus().iter().map(|s| s.replace("!=", "<>")) {
            let Some(tokens) = crate::text::tokens(&sql) else { continue };
            if own.is_match(&sql) {
                continue;
            }
            read += 1;
            let said = |by: &mut dyn Iterator<Item = (char, String)>| -> Vec<(char, String)> {
                let mut out: Vec<(char, String)> = vec![];
                by.for_each(|(kind, text)| match out.last_mut() {
                    Some((k, t)) if kind == *k && kind == 's' => t.push_str(&text), // (an operator's characters)
                    _ => out.push((kind, text)),
                });
                out
            };
            let theirs = said(&mut (0..tokens.toks.len()).filter_map(|j| {
                if let Some((stretch, r)) = crate::text::quiet_token(&sql, &tokens, j) {
                    return (stretch == Stretch::Quoted).then(|| (if sql[r].starts_with(['"', '`']) { 'n' } else { 't' }, String::new()));
                }
                Some(match &tokens.toks[j] {
                    Token::Whitespace(_) => return None,
                    Token::Word(w) => ('w', w.value.clone()),
                    Token::Placeholder(p) if p == "?" => ('s', p.clone()),
                    Token::Number(..) | Token::Placeholder(_) | Token::HexStringLiteral(_) => ('0', String::new()),
                    t => ('s', t.to_string()),
                })
            }));
            let ours = said(&mut words(&sql).into_iter().map(|s| match s {
                Said::Word(w) => ('w', w.to_string()),
                Said::Named(_) => ('n', String::new()),
                Said::Number(_) => ('0', String::new()),
                Said::Text(_) => ('t', String::new()),
                Said::Sign(c) => ('s', c.to_string()),
            }));
            assert_eq!(ours, theirs, "{sql}");
        }
        assert!(read > 20_000, "{read}");
    }

    #[test]
    fn statements_alike_but_for_their_values_share_a_number() {
        let of = |sql: &str, lists: bool, strings: bool| alike(&words(sql), lists, strings);
        let same = |a: &str, b: &str| of(a, true, false) == of(b, true, false);
        for (a, b) in [
            ("SELECT * FROM t WHERE k IN (1, 2, 3) AND n = 'x'", "select *  from T where k in (4, 5) /* a */ and N = 'y''z' -- b"),
            ("INSERT INTO t VALUES (1, 'a', NULL), (-2, 'b', 3), (3, NULL, DEFAULT)", "INSERT INTO t VALUES (9, 'z', 1.5e-3)"),
            ("INSERT INTO t (a, b) VALUES ($1, now()), ($2, now()) RETURNING a", "INSERT INTO t (a, b) VALUES (1, now()) RETURNING a"),
            ("UPDATE t SET n = v.n FROM (VALUES (1, 2), (3, 4)) AS v (id, n)", "UPDATE t SET n = v.n FROM (VALUES (1, 2)) AS v (id, n)"),
            ("SELECT $1, E'a\\'b'", "SELECT 1, $$c$$"),
        ] {
            assert!(same(a, b), "{a}\n{b}");
        }
        for (a, b) in [
            ("SELECT a FROM t WHERE n = 1", "SELECT a FROM t WHERE n > 1"),
            ("SELECT * FROM \"T\"", "SELECT * FROM t"),
            ("SELECT a FROM t WHERE n IS NULL", "SELECT a FROM t WHERE n IS TRUE"),
            ("INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"),
            ("SELECT f(a), f(b)", "SELECT f(a)"),
        ] {
            assert!(!same(a, b), "{a}\n{b}");
        }
        assert!(of("SELECT 1, 2, a FROM s", false, false) != of("SELECT 1, a FROM s", false, false), "a list's values are counted where asked");
        let shape = |sql: &str| of(sql, true, true);
        assert!(shape("SELECT * FROM 'a.parquet' WHERE v = 1") != shape("SELECT * FROM 'b.parquet' WHERE v = 1"), "a string may name a file");
        assert_eq!(shape("INSERT INTO t VALUES (1, 'a'), (2, 'b')"), shape("INSERT INTO t VALUES (3, 'c')"), "none in a row of values does");
        assert!(shape("SELECT * FROM (VALUES (1)) v, 'a.parquet'") != shape("SELECT * FROM (VALUES (1)) v, 'b.parquet'"), "but one after them may");
        assert!(shape("INSERT INTO t VALUES ((SELECT max(a) FROM 'a.parquet'))") != shape("INSERT INTO t VALUES ((SELECT max(a) FROM 'b.parquet'))"), "or in a query among them");
    }
}
