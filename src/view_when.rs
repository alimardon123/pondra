//! When a materialized view moves (M17): `CREATE MATERIALIZED VIEW v … SCHEDULE '1 minute' AS …`, `SCHEDULE 'cron 0 2
//! * * * Asia/Samarkand'`, or `AFTER load_orders [, …]`, the words tasks take, between the view's name (its list and
//! `WITH`) and `AS`. The parser takes neither: they are read here, taken out, and given to the view as its options
//! `schedule` and `after` (`views::options`), which `rerun.rs` keeps as the view's `Moves`.

use crate::codes::coded;
use anyhow::Result;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::BTreeMap;

const USAGE: &str = "CREATE MATERIALIZED VIEW v [WITH (…)] SCHEDULE '1 minute' | 'cron 0 2 * * * UTC' | AFTER task [, …] AS SELECT …";

/// The statement without its `SCHEDULE …` or `AFTER …`, and them as options. None: a statement without them (any other
/// statement, as fast as before).
pub fn strip(sql: &str) -> Result<Option<(String, BTreeMap<String, String>)>> {
    let head = sql.trim_start().chars().take(64).collect::<String>().to_uppercase();
    if !head.starts_with("CREATE") || !head.contains("MATERIALIZED") {
        return Ok(None);
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(None) };
    let solid = tokens.solid();
    let word = |i: usize| match solid.get(i).map(|s| s.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_uppercase(),
        _ => String::new(),
    };
    let mut i = 0;
    for w in ["CREATE", "OR", "REPLACE", "MATERIALIZED", "VIEW"] {
        match (w, word(i) == w) {
            (_, true) => i += 1,
            ("OR" | "REPLACE", false) => {}
            _ => return Ok(None),
        }
    }
    // (IF NOT EXISTS as a whole: a view named not or exists is a name)
    if word(i) == "IF" && word(i + 1) == "NOT" && word(i + 2) == "EXISTS" {
        i += 3;
    }
    // (the view's name, one word or words joined by `.`, quoted or not, is passed over: a view may be named after or schedule)
    if matches!(solid.get(i).map(|s| s.token), Some(Token::Word(_))) {
        i += 1;
        while matches!(solid.get(i).map(|s| s.token), Some(Token::Period)) && matches!(solid.get(i + 1).map(|s| s.token), Some(Token::Word(_))) {
            i += 2;
        }
    }
    // (the words before AS at depth 0: the name, its list and WITH (…) are passed over)
    let (mut depth, mut found) = (0usize, None);
    let close = loop {
        let Some(s) = solid.get(i) else { return Ok(None) };
        match s.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Word(_) if depth == 0 && word(i) == "AS" => break i,
            Token::Word(_) if depth == 0 && matches!(word(i).as_str(), "SCHEDULE" | "AFTER") => {
                if found.is_some() {
                    return Err(coded("42601", format!("SCHEDULE or AFTER, once: {USAGE}")));
                }
                found = Some(i);
            }
            _ => {}
        }
        i += 1;
    };
    let Some(at) = found else { return Ok(None) };
    let mut options = BTreeMap::new();
    if word(at) == "SCHEDULE" {
        match solid.get(at + 1).map(|s| s.token) {
            Some(Token::SingleQuotedString(t)) if at + 2 == close => options.insert("schedule".to_string(), t.clone()),
            _ => return Err(coded("42601", format!("SCHEDULE takes how often, in quotes, then AS: {USAGE}"))),
        };
    } else {
        let mut names = vec![];
        let mut k = at + 1;
        while k < close {
            let start = k;
            while k < close && !matches!(solid[k].token, Token::Comma) {
                k += 1;
            }
            match (start < k).then(|| name(&sql[solid[start].start..solid[k - 1].end])).flatten() {
                Some(n) => names.push(n),
                None => return Err(coded("42601", format!("AFTER names the tasks it follows: {USAGE}"))),
            }
            k += 1;
        }
        if names.is_empty() {
            return Err(coded("42601", format!("AFTER names the tasks it follows: {USAGE}")));
        }
        options.insert("after".to_string(), names.join(", "));
    }
    let end = solid[close - 1].end;
    Ok(Some((format!("{}{}", &sql[..solid[at].start], &sql[end..]), options)))
}

/// A task's name as the catalog has it (`sales.load`, `"Load"`), if `text` is one and nothing more.
fn name(text: &str) -> Option<String> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(text).ok()?;
    let n = p.parse_object_name(false).ok()?;
    (p.peek_token().token == Token::EOF).then(|| crate::text::object(&n))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_and_after_are_taken_out_and_kept_as_options() {
        let (rest, o) = strip("CREATE MATERIALIZED VIEW s.top WITH (lateness = '1 minute') SCHEDULE '1 minute' AS SELECT 1 AS a").unwrap().unwrap();
        assert_eq!(rest, "CREATE MATERIALIZED VIEW s.top WITH (lateness = '1 minute')  AS SELECT 1 AS a");
        assert_eq!(o.get("schedule").map(String::as_str), Some("1 minute"));
        let (rest, o) = strip("create materialized view r (PRIMARY KEY (a)) AFTER load_orders, nightly.load AS SELECT 1 AS a").unwrap().unwrap();
        assert_eq!(rest, "create materialized view r (PRIMARY KEY (a))  AS SELECT 1 AS a");
        assert_eq!(o.get("after").map(String::as_str), Some("load_orders, nightly.load"));
        // (a column or alias named schedule, after AS, is the query's)
        assert!(strip("CREATE MATERIALIZED VIEW v AS SELECT 1 AS schedule").unwrap().is_none());
        assert!(strip("SELECT 'SCHEDULE'").unwrap().is_none());
        // (the name comes first: a view named after or schedule reads, quoted or not, and a quoted schedule or after is a name)
        assert!(strip("CREATE MATERIALIZED VIEW after AS SELECT 1").unwrap().is_none());
        assert!(strip("CREATE MATERIALIZED VIEW \"after\" AS SELECT 1").unwrap().is_none());
        let (rest, o) = strip("CREATE MATERIALIZED VIEW s.schedule SCHEDULE '1 hour' AS SELECT 1").unwrap().unwrap();
        assert_eq!(rest, "CREATE MATERIALIZED VIEW s.schedule  AS SELECT 1");
        assert_eq!(o.get("schedule").map(String::as_str), Some("1 hour"));
        let (rest, o) = strip("CREATE MATERIALIZED VIEW after AFTER t AS SELECT 1").unwrap().unwrap();
        assert_eq!(rest, "CREATE MATERIALIZED VIEW after  AS SELECT 1");
        assert_eq!(o.get("after").map(String::as_str), Some("t"));
        let (rest, o) = strip("CREATE MATERIALIZED VIEW IF NOT EXISTS \"schedule\" SCHEDULE '1 hour' AS SELECT 1").unwrap().unwrap();
        assert_eq!(rest, "CREATE MATERIALIZED VIEW IF NOT EXISTS \"schedule\"  AS SELECT 1");
        assert_eq!(o.get("schedule").map(String::as_str), Some("1 hour"));
        assert!(strip("CREATE MATERIALIZED VIEW not AS SELECT 1").unwrap().is_none());
        let code = |sql: &str| crate::codes::of(&strip(sql).unwrap_err()).to_string();
        assert_eq!(code("CREATE MATERIALIZED VIEW v SCHEDULE 1 minute AS SELECT 1"), "42601");
        assert_eq!(code("CREATE MATERIALIZED VIEW v SCHEDULE '1 minute' AFTER t AS SELECT 1"), "42601");
        assert_eq!(code("CREATE MATERIALIZED VIEW v AFTER AS SELECT 1"), "42601");
    }
}
