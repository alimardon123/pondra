//! Postgres's and DuckDB's `TABLE t`, wherever a query may stand: `SELECT * FROM t`. It is read in the text, before a parse of it:
//! sqlparser knows it in a query's body alone, and takes two tokens after the name away with it (`… UNION ALL TABLE t LIMIT 5`
//! was every row).
use crate::text::Solid;
use datafusion::sql::sqlparser::keywords::Keyword as K;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::borrow::Cow;

/// The front's pass (`passes.rs`). Its marks are what a query stands after; most texts with the word make a table or name one.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass {
        name: "whole_table.select",
        order: 30,
        words: vec!["^table"],
        marks: vec![
            &[")", "table"], &["union", "table"], &["except", "table"], &["intersect", "table"], &["all", "table"], &["distinct", "table"],
            &["explain", "table"], &["analyze", "table"], &["verbose", "table"], &["into", crate::passes::NAME, "table"], &["by", "name", "table"],
        ],
        literals: false,
        run: crate::passes::Run::Text(select),
    }
}

/// `sql` with each `TABLE t` that is a query as `SELECT * FROM t`.
fn select(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(Cow::Borrowed(sql)) };
    let tokens = tokens.solid();
    let edits: Vec<_> = (0..tokens.len()).filter(|&i| is_query(&tokens, i)).map(|i| (tokens[i].start, tokens[i].end, "SELECT * FROM".to_string())).collect();
    Ok(match edits.is_empty() {
        true => Cow::Borrowed(sql),
        false => crate::text::spliced(sql, edits).map_or(Cow::Borrowed(sql), Cow::Owned),
    })
}

/// Is token `i` the word TABLE before a table's name, where a query may stand? (`CREATE TABLE t`, `COMMENT ON TABLE t` and a
/// call's `f(TABLE t)` are none.)
fn is_query(tokens: &[Solid], i: usize) -> bool {
    let word = |i: usize| match tokens.get(i)?.token {
        Token::Word(w) if w.quote_style.is_none() => Some(w.keyword),
        _ => None,
    };
    let before = |i: usize, n: usize| i.checked_sub(n).and_then(word);
    // (DuckDB's `CREATE MACRO m() AS TABLE SELECT …` says that the macro gives a table)
    let named = matches!(tokens.get(i + 1).map(|t| t.token), Some(Token::Word(w)) if w.quote_style.is_some() || !matches!(w.keyword, K::SELECT | K::FROM | K::WITH | K::VALUES | K::TABLE | K::FUNCTION));
    if word(i) != Some(K::TABLE) || !named {
        return false;
    }
    let Some(last) = i.checked_sub(1) else { return true };
    let after_set = |w: Option<K>| matches!(w, Some(K::UNION | K::EXCEPT | K::INTERSECT));
    match (tokens[last].token, word(last)) {
        (Token::SemiColon | Token::RParen, _) => true,
        (Token::LParen, _) => last == 0 || !matches!(tokens[last - 1].token, Token::Word(_)) || before(last, 1).is_some_and(|w| {
            after_set(Some(w)) || matches!(w, K::IN | K::EXISTS | K::ANY | K::SOME | K::ALL | K::DISTINCT | K::FROM | K::JOIN | K::LATERAL | K::AS | K::MATERIALIZED | K::ARRAY | K::COPY
                | K::NOT | K::SELECT | K::WHERE | K::AND | K::OR | K::ON | K::USING | K::WHEN | K::THEN | K::ELSE | K::EXPLAIN)
        }),
        (_, Some(K::AS)) => !(0..last).rev().take_while(|&j| !matches!(tokens[j].token, Token::SemiColon)).any(|j| matches!(word(j), Some(K::MACRO | K::FUNCTION))),
        (_, Some(K::EXPLAIN)) => true,
        // (`DECLARE c CURSOR FOR TABLE t`)
        (_, Some(K::FOR)) => (0..last).rev().take_while(|&j| !matches!(tokens[j].token, Token::SemiColon)).last().and_then(word) == Some(K::DECLARE),
        (_, Some(K::ANALYZE | K::VERBOSE)) => (0..last).rev().map(word).find(|w| !matches!(w, Some(K::ANALYZE | K::VERBOSE))) == Some(Some(K::EXPLAIN)),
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
            ("INSERT INTO a.b TABLE c", "INSERT INTO a.b SELECT * FROM c"),
            ("INSERT INTO b (x) TABLE c; TABLE b", "INSERT INTO b (x) SELECT * FROM c; SELECT * FROM b"),
            ("INSERT INTO b BY NAME TABLE c", "INSERT INTO b BY NAME SELECT * FROM c"),
            ("EXPLAIN ANALYZE VERBOSE TABLE t", "EXPLAIN ANALYZE VERBOSE SELECT * FROM t"),
            ("EXPLAIN (FORMAT text) TABLE t", "EXPLAIN (FORMAT text) SELECT * FROM t"),
            ("DECLARE c CURSOR WITH HOLD FOR TABLE t", "DECLARE c CURSOR WITH HOLD FOR SELECT * FROM t"),
            ("COPY (TABLE t) TO 'f.csv'", "COPY (SELECT * FROM t) TO 'f.csv'"),
        ] {
            assert_eq!(crate::passes::get().text(sql).unwrap(), want);
        }
        for kept in [
            "CREATE TABLE t (a INT)", "DROP TABLE t", "ALTER TABLE t ADD COLUMN a INT", "COMMENT ON TABLE t IS 'x'", "INSERT INTO TABLE t SELECT 1", "ANALYZE TABLE t", "GRANT SELECT ON TABLE t TO ann",
            "CREATE FUNCTION f() RETURNS TABLE (a INT) RETURN SELECT 1", "CREATE MACRO m() AS TABLE SELECT 1", "CREATE MACRO m() AS TABLE pivot t ON a", "SELECT * FROM f(TABLE t)", "SELECT \"table\" t FROM x",
            "SELECT 'x' AS a, 'UNION TABLE t'", "DESCRIBE TABLE t", "TRUNCATE TABLE t", "MERGE INTO TABLE t USING s ON true WHEN MATCHED THEN DELETE",
        ] {
            assert_eq!(crate::passes::get().text(kept).unwrap(), kept);
        }
    }
}
