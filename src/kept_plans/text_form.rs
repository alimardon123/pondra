//! The form of a statement whose values are written in its text, as psycopg2, Django and most tools that write SQL send it:
//! `WHERE id = 7 AND city IN ('a', 'b')` is `WHERE id = $1 AND city IN ($2, $3)` with three values, and has the plan kept for
//! that, whatever values the next one says.
//!
//! Only a value a comparison is made with is taken out: after `=`, `<`, LIKE and the like, in an IN's list, a BETWEEN's two, and
//! in a `lower(…)` or an `upper(…)` there, as an ORM compares without letter case. A list that any of is met is the IN it says
//! (`= ANY ('{1,2}'::int[])`, `= ANY (ARRAY[1, 2])`: `any_of`), as drivers send an array. Everything else (a LIMIT, a place in GROUP BY, a type's length, a typed text, `DATE '…'`) stays as written, so it is part of
//! the form. That is all a text can tell; what a value may stand for in a plan is `typed`'s to say, as for a driver's.
use super::LONGEST;
use crate::text::{tokens, Solid};
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::Token;

/// `sql` with the values it compares with taken out, and those values, each named by its place (`1`: `$1`); None where it has
/// none to take, has parameters of its own, or isn't told apart by its tokens.
pub(super) fn apart(sql: &str) -> Option<(String, Vec<(String, ScalarValue)>)> {
    let tokens = tokens(sql)?;
    let solid = tokens.solid();
    let (mut text, mut values, mut done) = (String::with_capacity(sql.len()), vec![], 0);
    // (each open bracket: is it an IN's list, or a function's that is compared with, and does a BETWEEN in it wait for its AND?)
    let mut open = vec![(false, false)];
    let mut after = false; // (does the token before stand where a value compared with would?)
    let word = |t: Option<&Solid>, k: Keyword| matches!(t.map(|t| t.token), Some(Token::Word(w)) if w.keyword == k && w.quote_style.is_none());
    let mut past = 0; // (the token past a list taken whole)
    for (i, t) in solid.iter().enumerate() {
        if i < past {
            continue;
        }
        if let Some((says, items, end)) = any_of(&solid[i..]) {
            text.push_str(&sql[done..t.start]);
            text.push_str(if text.ends_with(char::is_whitespace) { "" } else { " " }); // (`a=ANY(…)`)
            text.push_str(says);
            for (n, v) in items.into_iter().enumerate() {
                values.push(((values.len() + 1).to_string(), v));
                text.push_str(&format!("{}${}", if n == 0 { " (" } else { ", " }, values.len()));
            }
            text.push(')');
            (past, after) = (i + end, false);
            done = solid[past - 1].end;
            continue;
        }
        let before = i.checked_sub(1).map(|i| &solid[i]);
        let (listed, between) = open.last_mut()?;
        let compared = match before.map(|b| b.token) {
            Some(Token::Eq | Token::Neq | Token::Lt | Token::LtEq | Token::Gt | Token::GtEq) => true,
            Some(Token::LParen | Token::Comma) => *listed,
            _ => word(before, Keyword::LIKE) || word(before, Keyword::ILIKE) || word(before, Keyword::BETWEEN) || word(before, Keyword::AND) && std::mem::take(between),
        };
        let cased = std::mem::replace(&mut after, compared) && matches!(before.map(|b| b.token), Some(Token::Word(w)) if w.quote_style.is_none() && ["lower", "upper"].iter().any(|f| w.value.eq_ignore_ascii_case(f)));
        match t.token {
            Token::Placeholder(_) => return None,
            Token::LParen => open.push((cased || word(before, Keyword::IN), false)),
            Token::RParen => _ = open.pop(),
            Token::Word(w) if w.keyword == Keyword::BETWEEN && w.quote_style.is_none() => *between = true,
            _ => (),
        }
        // (two texts side by side are one: `'a' 'b'`)
        let next = solid.get(i + 1).map(|n| n.token);
        if let Some(v) = compared.then(|| value(t.token)).flatten().filter(|_| !matches!(next, Some(Token::SingleQuotedString(_)))) {
            values.push(((values.len() + 1).to_string(), v));
            text.push_str(&sql[done..t.start]);
            text.push_str(&format!("${}", values.len()));
            done = t.end;
        }
    }
    text.push_str(&sql[done..]);
    (!values.is_empty() && values.len() <= LONGEST.1).then_some((text, values))
}

/// `tokens` that begin with a list whose any item is met, or none (`= ANY ('{1,2}'::int[])`, `<> ALL (ARRAY['a', 'b'])`, a driver's
/// `= ANY ([1, 2])`), as the IN of the same items: its word, them, and how many tokens it took. None for a list with a NULL or
/// nothing in it, and for one whose items' type reads them by more than what they say (`'{…}'::uuid[]`).
fn any_of(tokens: &[Solid]) -> Option<(&'static str, Vec<ScalarValue>, usize)> {
    let at = |i: usize| tokens.get(i).map(|t| t.token);
    if !matches!(at(0)?, Token::Eq | Token::Neq) {
        return None;
    }
    let word = |i: usize| match at(i) {
        Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_lowercase()),
        _ => None,
    };
    let says = match (at(0)?, word(1)?.as_str()) {
        (Token::Eq, "any" | "some") => "IN",
        (Token::Neq, "all") => "NOT IN",
        _ => return None,
    };
    let (mut i, mut items) = (3, vec![]);
    let text = match (at(2)?, at(3)?) {
        (Token::LParen, Token::SingleQuotedString(s)) => Some(s),
        (Token::LParen, _) => None,
        _ => return None,
    };
    match text {
        Some(s) => items = crate::casts::list_literal(s).ok()?.into_iter().map(|x| x.map(ScalarValue::from)).collect::<Option<_>>()?,
        None => {
            i += word(3).is_some_and(|w| w == "array") as usize;
            let mut before = Token::LBracket;
            while at(i)? == &before {
                items.push(value(at(i + 1)?)?);
                (before, i) = (Token::Comma, i + 2);
            }
        }
    }
    (text.is_some() || at(i)? == &Token::RBracket).then_some(())?;
    i += 1;
    let mut of = None;
    if at(i)? == &Token::DoubleColon {
        of = Some(word(i + 1)?);
        (at(i + 2)? == &Token::LBracket && at(i + 3)? == &Token::RBracket).then_some(())?;
        i += 4;
    }
    let most = match of.as_deref() {
        None if text.is_some() => Some(i64::MAX), // (an unknown's items are whole numbers, or texts)
        Some("int2" | "smallint") => Some(i16::MAX as i64),
        Some("int4" | "int" | "integer") => Some(i32::MAX as i64),
        Some("int8" | "bigint") => Some(i64::MAX),
        None | Some("text" | "varchar") => None,
        _ => return None,
    };
    let whole = |v: &ScalarValue| match v {
        ScalarValue::Utf8(Some(s)) => s.parse::<i64>().ok().filter(|n| n.to_string() == *s), // (`01` is another text than `1`)
        ScalarValue::Int64(n) => *n,
        _ => None,
    }.filter(|n| most.is_some_and(|m| (-m..=m).contains(n)));
    match items.iter().map(whole).collect::<Option<Vec<_>>>() {
        Some(all) => items = all.into_iter().map(|n| ScalarValue::Int64(Some(n))).collect(),
        None if most.is_some() && of.is_some() => return None,
        None => (),
    }
    let alike = items.windows(2).all(|w| w[0].data_type() == w[1].data_type());
    (alike && !items.is_empty() && at(i)? == &Token::RParen).then_some((says, items, i + 1))
}

/// A literal's value, as the planner reads it (`parse_sql_number`, its decimals as DECIMALs); None for another token, and for a
/// number written otherwise (`1e3`, `1_000`, one past a BIGINT).
fn value(t: &Token) -> Option<ScalarValue> {
    match t {
        Token::SingleQuotedString(s) => Some(ScalarValue::from(s.as_str())),
        Token::Number(n, false) => match n.split_once('.') {
            None if n.bytes().all(|b| b.is_ascii_digit()) => n.parse().ok().map(|n| ScalarValue::Int64(Some(n))),
            Some((whole, part)) if !part.is_empty() && part.len() <= 38 && whole.bytes().chain(part.bytes()).all(|b| b.is_ascii_digit()) => {
                let v: i128 = format!("{whole}{part}").parse().ok()?;
                let digits = v.checked_ilog10().unwrap_or(0) as usize + 1;
                (digits <= 38).then_some(ScalarValue::Decimal128(Some(v), digits.max(part.len()) as u8, part.len() as i8))
            }
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::apart;

    #[test]
    fn a_texts_values_are_taken_out_where_it_compares_with_them() {
        let said = |sql: &str| {
            let (text, values) = apart(sql)?;
            Some(format!("{text} <- {}", values.iter().map(|(_, v)| format!("{v}:{}", v.data_type())).collect::<Vec<_>>().join(", ")))
        };
        for (sql, form) in [
            ("SELECT * FROM t WHERE id = 7", "SELECT * FROM t WHERE id = $1 <- 7:Int64"),
            ("SELECT 5, 'x' FROM t WHERE a<>'it''s' AND b >= 0.50 ORDER BY 1 LIMIT 20 OFFSET 40", "SELECT 5, 'x' FROM t WHERE a<>$1 AND b >= $2 ORDER BY 1 LIMIT 20 OFFSET 40 <- it's:Utf8, 0.50:Decimal128(2, 2)"),
            ("SELECT a FROM t WHERE a IN (1, 2, f(3, 4), 5) AND (b, c) IN ((1, 2))", "SELECT a FROM t WHERE a IN ($1, $2, f(3, 4), $3) AND (b, c) IN ((1, 2)) <- 1:Int64, 2:Int64, 5:Int64"),
            ("SELECT a FROM t WHERE a BETWEEN 1 AND 9 AND 3 < b AND \"in\" LIKE '%x' ESCAPE '!'", "SELECT a FROM t WHERE a BETWEEN $1 AND $2 AND 3 < b AND \"in\" LIKE $3 ESCAPE '!' <- 1:Int64, 9:Int64, %x:Utf8"),
            ("SELECT a FROM t WHERE UPPER(a) LIKE UPPER('%x') AND lower('Y') = a AND b = \"lower\"('z') AND c > abs(3)", "SELECT a FROM t WHERE UPPER(a) LIKE UPPER($1) AND lower('Y') = a AND b = \"lower\"('z') AND c > abs(3) <- %x:Utf8"),
            ("SELECT a FROM t WHERE a BETWEEN (1 + 2) AND 9 AND true", "SELECT a FROM t WHERE a BETWEEN (1 + 2) AND $1 AND true <- 9:Int64"),
            ("SELECT a FROM t WHERE d >= '2026-01-02'::date /* = 5 */ AND e = 'k' -- = 6", "SELECT a FROM t WHERE d >= $1::date /* = 5 */ AND e = $2 -- = 6 <- 2026-01-02:Utf8, k:Utf8"),
            ("SELECT a FROM t WHERE a = ANY('{1,-2}'::int2[]) AND b=ANY (ARRAY['x', 'y']) AND c <> ALL([7]) LIMIT 5", "SELECT a FROM t WHERE a IN ($1, $2) AND b IN ($3, $4) AND c NOT IN ($5) LIMIT 5 <- 1:Int64, -2:Int64, x:Utf8, y:Utf8, 7:Int64"),
            ("SELECT a FROM t WHERE a = any('{k,\"b c\"}') OR a = SOME ('{1,2}'::text[]) AND b = 3", "SELECT a FROM t WHERE a IN ($1, $2) OR a IN ($3, $4) AND b = $5 <- k:Utf8, b c:Utf8, 1:Utf8, 2:Utf8, 3:Int64"),
            ("SELECT a FROM t WHERE a = ANY('{01,2}') AND b = ANY('{3,4}')", "SELECT a FROM t WHERE a IN ($1, $2) AND b IN ($3, $4) <- 01:Utf8, 2:Utf8, 3:Int64, 4:Int64"),
        ] {
            assert_eq!(said(sql).as_deref(), Some(form), "{sql}");
        }
        for sql in ["SELECT 1", "SELECT a FROM t WHERE a = $1 AND b = 2", "SELECT a FROM t WHERE d = DATE '2026-01-02'", "SELECT a FROM t WHERE a = -5 AND b > 1e3 AND c < 99999999999999999999", "SELECT a::varchar(5) FROM t GROUP BY 1, 2", "SELECT a FROM t WHERE a = 'b' 'c'", "SELECT a FROM t WHERE a = E'b\\n'",
            "SELECT a FROM t WHERE a = ANY('{}')", "SELECT a FROM t WHERE a = ANY('{1,NULL}'::int[])", "SELECT a FROM t WHERE a = ANY('{70000}'::int2[])", "SELECT a FROM t WHERE a = ANY('{x}'::uuid[])", "SELECT a FROM t WHERE a = ANY(ARRAY[1, 1.5])", "SELECT a FROM t WHERE a = ANY(b)", "SELECT a FROM t WHERE a = ANY(ARRAY[[1, 2]])", "SELECT a FROM t WHERE a > ANY('{1}')", "SELECT a FROM t WHERE a = ANY(ARRAY[1] || b)"] {
            assert_eq!(said(sql), None, "{sql}");
        }
    }
}
