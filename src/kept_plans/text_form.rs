//! The form of a statement whose values are written in its text, as psycopg2, Django and most tools that write SQL send it:
//! `WHERE id = 7 AND city IN ('a', 'b')` is `WHERE id = $1 AND city IN ($2, $3)` with three values, and has the plan kept for
//! that, whatever values the next one says.
//!
//! Only a value a comparison is made with is taken out: after `=`, `<`, LIKE and the like, in an IN's list, a BETWEEN's two, and
//! in a `lower(…)` or an `upper(…)` there, as an ORM compares without letter case; and one that is a column of the answer in
//! brackets, `(5) AS n`, as an UPDATE's SET is read (`change::chosen`). (A driver's `= ANY ('{1,2}'::int[])` is an IN by
//! then: `friendly::over_a_list`.) Everything else (a LIMIT, a place in GROUP BY, a type's length, a typed text, `DATE '…'`) stays
//! as written, so it is part of the form. That is all a text can tell; what a value may stand for in a plan is `typed`'s to say, as for a driver's.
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
    for (i, t) in solid.iter().enumerate() {
        let before = i.checked_sub(1).map(|i| &solid[i]);
        let (listed, between) = open.last_mut()?;
        let compared = match before.map(|b| b.token) {
            Some(Token::Eq | Token::Neq | Token::Lt | Token::LtEq | Token::Gt | Token::GtEq) => true,
            Some(Token::LParen) if !*listed => {
                let item = i.checked_sub(2).is_none_or(|b| matches!(solid[b].token, Token::Comma) || word(solid.get(b), Keyword::SELECT));
                item && matches!(solid.get(i + 1).map(|n| n.token), Some(Token::RParen)) && word(solid.get(i + 2), Keyword::AS)
            }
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
            ("SELECT a, (5) AS n, ('x') AS \"m\", f(6) AS o, (7), (a = (8)) AS p FROM t WHERE id = 9", "SELECT a, ($1) AS n, ($2) AS \"m\", f(6) AS o, (7), (a = (8)) AS p FROM t WHERE id = $3 <- 5:Int64, x:Utf8, 9:Int64"),
            ("SELECT a FROM t WHERE a BETWEEN (1 + 2) AND 9 AND true", "SELECT a FROM t WHERE a BETWEEN (1 + 2) AND $1 AND true <- 9:Int64"),
            ("SELECT a FROM t WHERE d >= '2026-01-02'::date /* = 5 */ AND e = 'k' -- = 6", "SELECT a FROM t WHERE d >= $1::date /* = 5 */ AND e = $2 -- = 6 <- 2026-01-02:Utf8, k:Utf8"),
        ] {
            assert_eq!(said(sql).as_deref(), Some(form), "{sql}");
        }
        for sql in ["SELECT 1", "SELECT a FROM t WHERE a = $1 AND b = 2", "SELECT a FROM t WHERE d = DATE '2026-01-02'", "SELECT a FROM t WHERE a = -5 AND b > 1e3 AND c < 99999999999999999999", "SELECT a::varchar(5) FROM t GROUP BY 1, 2", "SELECT a FROM t WHERE a = 'b' 'c'", "SELECT a FROM t WHERE a = E'b\\n'"] {
            assert_eq!(said(sql), None, "{sql}");
        }
    }
}
