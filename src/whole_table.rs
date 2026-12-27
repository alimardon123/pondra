//! Postgres's and DuckDB's `TABLE t`, wherever a query may stand: `SELECT * FROM t`. It is read in the text, before a parse of it:
//! sqlparser knows it in a query's body alone, and takes two tokens after the name away with it (`… UNION ALL TABLE t LIMIT 5`
//! was every row). DuckDB's `FROM t` with no SELECT is the same, and is read so here where `expander::FROM_FIRST` doesn't look: after a
//! WITH, an EXPLAIN and a cursor's FOR, where it was a query of no columns.
use crate::text::Solid;
use datafusion::sql::sqlparser::keywords::Keyword as K;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan};
use std::borrow::Cow;

/// The front's pass (`passes.rs`). Its marks are what a query stands after; most texts with the word make a table or name one.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass {
        name: "whole_table.select",
        order: 30,
        words: vec!["^table", "^with"],
        marks: vec![
            &[")", "table"], &["union", "table"], &["except", "table"], &["intersect", "table"], &["all", "table"], &["distinct", "table"],
            &["explain", "table"], &["analyze", "table"], &["verbose", "table"], &["into", crate::passes::NAME, "table"], &["by", "name", "table"],
            &[")", "from"], &["explain", "from"], &["analyze", "from"], &["verbose", "from"], &["for", "from"],
        ],
        literals: false,
        run: crate::passes::Run::Text(select),
    }
}

/// `sql` with each `TABLE t` that is a query, and each `FROM t` with no SELECT after a WITH, as `SELECT * FROM t`.
pub(crate) fn select(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    static MAY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| crate::text::look(r"(?is)\btable\b|\bwith\b.*\)\s*(?:/\*.*\*/|--[^\n]*\n|\s)*from\b|\b(?:explain|declare)\b"));
    if !MAY.is_match(sql) {
        return Ok(Cow::Borrowed(sql)); // (most texts with `) FROM` are a function's call and its FROM)
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(Cow::Borrowed(sql)) };
    let tokens = tokens.solid();
    let edits: Vec<_> = (0..tokens.len()).filter(|&i| is_query(&tokens, i) || from_first(&tokens, i)).map(|i| (tokens[i].start, tokens[i].end, "SELECT * FROM".to_string())).collect();
    Ok(match edits.is_empty() {
        true => Cow::Borrowed(sql),
        false => crate::text::spliced(sql, edits).map_or(Cow::Borrowed(sql), Cow::Owned),
    })
}

/// The tokens of another grammar's text, Spark SQL's, with each `TABLE t` that is a query written so too, before a parse of them.
pub(crate) fn written(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let at: Vec<usize> = (0..tokens.len()).filter(|&i| !matches!(tokens[i].token, Token::Whitespace(_))).collect();
    let solid: Vec<Solid> = at.iter().map(|&i| Solid { token: &tokens[i].token, start: i, end: i }).collect();
    let queries: Vec<usize> = (0..solid.len()).filter(|&i| is_query(&solid, i)).map(|i| at[i]).collect();
    if queries.is_empty() {
        return tokens;
    }
    tokens.into_iter().enumerate().flat_map(|(i, t)| match queries.contains(&i) {
        true => [Token::make_keyword("SELECT"), Token::Mul, Token::make_keyword("FROM")].map(|k| TokenWithSpan::new(k, t.span)).to_vec(),
        false => vec![t],
    }).collect()
}

/// The word that token `i` is, if it is one without quotes.
fn word(tokens: &[Solid], i: usize) -> Option<K> {
    match tokens.get(i)?.token {
        Token::Word(w) if w.quote_style.is_none() => Some(w.keyword),
        _ => None,
    }
}

/// Is token `i` the FROM of a query with no SELECT, that stands after a WITH's list, an EXPLAIN or a cursor's FOR?
fn from_first(tokens: &[Solid], i: usize) -> bool {
    let word = |i: usize| word(tokens, i);
    let Some(last) = i.checked_sub(1).filter(|_| word(i) == Some(K::FROM)) else { return false };
    // (`FROM t SELECT a` is read as it is)
    let mut depth = 0;
    for (j, t) in tokens.iter().enumerate().skip(i + 1) {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen if depth > 0 => depth -= 1,
            Token::RParen | Token::SemiColon => break,
            _ if depth == 0 && word(j) == Some(K::SELECT) => return false,
            _ if depth == 0 && matches!(word(j), Some(K::UNION | K::EXCEPT | K::INTERSECT)) => break,
            _ => {}
        }
    }
    match word(last) {
        Some(w @ (K::EXPLAIN | K::ANALYZE | K::VERBOSE | K::FOR)) => return opens(tokens, last, w),
        _ if !matches!(tokens[last].token, Token::RParen) => return false,
        _ => {}
    }
    // (back over the WITH's list, `WITH [RECURSIVE] a [(x)] AS [[NOT] MATERIALIZED] (…), b AS (…)`, or an EXPLAIN's options, to their word)
    let mut depth = 0;
    for j in (0..i).rev() {
        match tokens[j].token {
            Token::RParen => depth += 1,
            Token::LParen if depth == 0 => return false,
            Token::LParen => depth -= 1,
            _ if depth > 0 => {}
            Token::SemiColon => return false,
            _ if word(j) == Some(K::EXPLAIN) => return true,
            _ if word(j) == Some(K::WITH) => return !matches!(tokens[j + 1].token, Token::LParen), // (`total WITH (label = '…') FROM t`: a column's options)
            Token::Comma => {}
            Token::Word(w) if w.quote_style.is_some() || matches!(w.keyword, K::NoKeyword | K::AS | K::NOT | K::MATERIALIZED | K::RECURSIVE | K::USING | K::KEY) || matches!(word(j + 1), Some(K::AS)) || matches!(tokens[j + 1].token, Token::LParen) && !matches!(w.keyword, K::IN | K::VALUES | K::SELECT) => {}
            _ => return false,
        }
    }
    false
}

/// Does a query stand after `w`, token `last`: EXPLAIN [ANALYZE] [VERBOSE], or `DECLARE c CURSOR FOR`?
fn opens(tokens: &[Solid], last: usize, w: K) -> bool {
    let before = || (0..last).rev().take_while(|&j| !matches!(tokens[j].token, Token::SemiColon));
    match w {
        K::EXPLAIN => true,
        K::FOR => before().last().and_then(|j| word(tokens, j)) == Some(K::DECLARE),
        K::ANALYZE | K::VERBOSE => before().map(|j| word(tokens, j)).find(|w| !matches!(w, Some(K::ANALYZE | K::VERBOSE))) == Some(Some(K::EXPLAIN)),
        _ => false,
    }
}

/// Is token `i` the word TABLE before a table's name, where a query may stand? (`CREATE TABLE t`, `COMMENT ON TABLE t` and a
/// call's `f(TABLE t)` are none.)
fn is_query(tokens: &[Solid], i: usize) -> bool {
    let word = |i: usize| word(tokens, i);
    let before = |i: usize, n: usize| i.checked_sub(n).and_then(word);
    // (DuckDB's `CREATE MACRO m() AS TABLE SELECT …` says that the macro gives a table)
    let named = matches!(tokens.get(i + 1).map(|t| t.token), Some(Token::Word(w)) if w.quote_style.is_some() || !matches!(w.keyword, K::SELECT | K::FROM | K::WITH | K::VALUES | K::TABLE | K::FUNCTION));
    if word(i) != Some(K::TABLE) || !named {
        return false;
    }
    let Some(last) = i.checked_sub(1) else { return true };
    let after_set = |w: Option<K>| matches!(w, Some(K::UNION | K::EXCEPT | K::INTERSECT));
    match (tokens[last].token, word(last)) {
        (Token::SemiColon, _) => true,
        // (`REINDEX (VERBOSE) TABLE t`: the options end there, and TABLE says what is named)
        (Token::RParen, _) => {
            let first = (0..last).rev().take_while(|&j| !matches!(tokens[j].token, Token::SemiColon)).last();
            !first.is_some_and(|j| matches!(tokens[j].token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("reindex")))
        }
        (Token::LParen, _) => last == 0 || !matches!(tokens[last - 1].token, Token::Word(_)) || before(last, 1).is_some_and(|w| {
            after_set(Some(w)) || matches!(w, K::IN | K::EXISTS | K::ANY | K::SOME | K::ALL | K::DISTINCT | K::FROM | K::JOIN | K::LATERAL | K::AS | K::MATERIALIZED | K::ARRAY | K::COPY
                | K::NOT | K::SELECT | K::WHERE | K::AND | K::OR | K::ON | K::USING | K::WHEN | K::THEN | K::ELSE | K::EXPLAIN)
        }),
        // (what a statement makes, `CREATE TABLE a AS TABLE t`, `PREPARE q AS TABLE t`: `SELECT 1 AS table ORDER BY 1` names a column)
        (_, Some(K::AS)) => {
            let told = |w: &K| matches!(w, K::CREATE | K::PREPARE | K::SELECT | K::FROM | K::UPDATE | K::DELETE | K::MERGE | K::INTO | K::MACRO | K::FUNCTION);
            let before = (0..last).rev().take_while(|&j| !matches!(tokens[j].token, Token::SemiColon));
            matches!(before.filter_map(word).find(told), Some(K::CREATE | K::PREPARE))
        }
        (_, Some(w @ (K::EXPLAIN | K::ANALYZE | K::VERBOSE | K::FOR))) => opens(tokens, last, w),
        (_, Some(K::ALL | K::DISTINCT)) => after_set(before(last, 1)),
        (_, Some(K::NAME)) if before(last, 1) == Some(K::BY) => true,
        (_, w) if after_set(w) => true,
        // (INSERT INTO s.t TABLE u)
        (Token::Word(_), _) => {
            let mut first = last;
            while first >= 2 && matches!(tokens[first - 1].token, Token::Period) {
                first -= 2;
            }
            before(first, 1) == Some(K::INTO) || before(first, 1) == Some(K::TABLE) && before(first, 2) == Some(K::INTO)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_table_named_where_a_query_stands_is_all_of_it() {
        for (sql, want) in [
            ("TABLE t", "SELECT * FROM t"),
            ("  /* a */ table s.\"T\" ORDER BY a LIMIT 1;", "  /* a */ SELECT * FROM s.\"T\" ORDER BY a LIMIT 1;"),
            ("WITH w AS (TABLE t) TABLE w LIMIT 5", "WITH w AS (SELECT * FROM t) SELECT * FROM w LIMIT 5"),
            ("SELECT 1 UNION ALL TABLE t EXCEPT TABLE u", "SELECT 1 UNION ALL SELECT * FROM t EXCEPT SELECT * FROM u"),
            ("(TABLE t) INTERSECT (TABLE u)", "(SELECT * FROM t) INTERSECT (SELECT * FROM u)"),
            ("SELECT * FROM (TABLE t) x WHERE a IN (TABLE u) AND NOT EXISTS (TABLE v)", "SELECT * FROM (SELECT * FROM t) x WHERE a IN (SELECT * FROM u) AND NOT EXISTS (SELECT * FROM v)"),
            ("CREATE TABLE a AS TABLE b", "CREATE TABLE a AS SELECT * FROM b"),
            ("PREPARE q (INT) AS TABLE b", "PREPARE q (INT) AS SELECT * FROM b"),
            ("SELECT 1 AS table ORDER BY 1", "SELECT 1 AS table ORDER BY 1"),
            ("CREATE TABLE a AS SELECT 1 AS table LIMIT 1", "CREATE TABLE a AS SELECT 1 AS table LIMIT 1"),
            ("UPDATE t AS table SET a = 1", "UPDATE t AS table SET a = 1"),
            ("INSERT INTO a.b TABLE c", "INSERT INTO a.b SELECT * FROM c"),
            ("INSERT INTO b (x) TABLE c; TABLE b", "INSERT INTO b (x) SELECT * FROM c; SELECT * FROM b"),
            ("INSERT INTO b BY NAME TABLE c", "INSERT INTO b BY NAME SELECT * FROM c"),
            ("EXPLAIN ANALYZE VERBOSE TABLE t", "EXPLAIN ANALYZE VERBOSE SELECT * FROM t"),
            ("EXPLAIN (FORMAT text) TABLE t", "EXPLAIN (FORMAT text) SELECT * FROM t"),
            ("DECLARE c CURSOR WITH HOLD FOR TABLE t", "DECLARE c CURSOR WITH HOLD FOR SELECT * FROM t"),
            ("COPY (TABLE t) TO 'f.csv'", "COPY (SELECT * FROM t) TO 'f.csv'"),
            ("WITH w AS (SELECT 1 AS a) FROM w", "WITH w AS (SELECT 1 AS a) SELECT * FROM w"),
            ("WITH RECURSIVE \"W\" (a, b) AS NOT MATERIALIZED (SELECT 1, 2), x AS (FROM t) /* all */ from x, t WHERE a IN (SELECT 1)", "WITH RECURSIVE \"W\" (a, b) AS NOT MATERIALIZED (SELECT 1, 2), x AS (FROM t) /* all */ SELECT * FROM x, t WHERE a IN (SELECT 1)"),
            ("SELECT * FROM (WITH w AS (SELECT 1) FROM w UNION SELECT 2) z", "SELECT * FROM (WITH w AS (SELECT 1) SELECT * FROM w UNION SELECT 2) z"),
            ("EXPLAIN FROM t WHERE a > 1", "EXPLAIN SELECT * FROM t WHERE a > 1"),
            ("EXPLAIN (FORMAT text) FROM t", "EXPLAIN (FORMAT text) SELECT * FROM t"),
            ("DECLARE c CURSOR FOR FROM t", "DECLARE c CURSOR FOR SELECT * FROM t"),
        ] {
            assert_eq!(crate::passes::get().text(sql).unwrap(), want);
        }
        for kept in [
            "EXPLAIN CREATE MATERIALIZED VIEW v AS SELECT sum(a) AS total WITH (label = 'Total') FROM t",
            "WITH w AS (SELECT 1 AS a) FROM w SELECT a", "WITH w AS (SELECT 1 AS a) SELECT count(*) FROM w", "WITH w AS (SELECT 1) SELECT now() FROM w", "SELECT substring(a FOR 2) FROM t",
            "WITH w AS (SELECT 1) DELETE FROM t USING w", "WITH w AS (SELECT count(*) FROM t) SELECT 1", "EXPLAIN SELECT max(a) FROM t",
            "CREATE TABLE t (a INT)", "DROP TABLE t", "ALTER TABLE t ADD COLUMN a INT", "COMMENT ON TABLE t IS 'x'", "INSERT INTO TABLE t SELECT 1", "ANALYZE TABLE t", "GRANT SELECT ON TABLE t TO ann",
            "CREATE FUNCTION f() RETURNS TABLE (a INT) RETURN SELECT 1", "CREATE MACRO m() AS TABLE SELECT 1", "CREATE MACRO m() AS TABLE pivot t ON a", "SELECT * FROM f(TABLE t)", "SELECT \"table\" t FROM x",
            "SELECT 'x' AS a, 'UNION TABLE t'", "DESCRIBE TABLE t", "TRUNCATE TABLE t", "SELECT 1; REINDEX (VERBOSE) TABLE t", "MERGE INTO TABLE t USING s ON true WHEN MATCHED THEN DELETE",
        ] {
            assert_eq!(crate::passes::get().text(kept).unwrap(), kept);
        }
    }
}
