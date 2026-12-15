//! `view_check('v')` (M3): the rows where materialized view `v` as it is kept and a fresh run of its query (less the rows
//! its `ON VIOLATION DROP ROW` checks leave out) differ, as `pondra.diff('v', (its query))` gives them: `insert`, a row the fresh run has that `v` lacks; `delete`, one `v` keeps
//! that the fresh run lacks; on a key the view declares, `update_preimage` and `update_postimage`. Nothing when `v` is
//! right, so a test over it reads `SELECT * FROM view_check('dim.customers')` returns no rows.
//!
//! The node's own statements write each call as that diff (`host::own`) before the front reads the text, so the diff's
//! own pass answers it and its rights are the reader's: `v` and the tables its query reads.
use crate::codes::coded;
use crate::store::{table_key, Lake};
use crate::views::{view_key, View};
use anyhow::Result;

const SHAPE: &str = "view_check('v'): a materialized view's name, in quotes (view_check('dim.customers'))";

/// `sql` with each `view_check('v')` (or `pondra.view_check('v')`) written as the diff that answers it. None: `sql` has
/// none, and is as it was (a bulk INSERT's text isn't copied).
pub async fn calls_in(lake: &Lake, sql: &str) -> Result<Option<String>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    if !crate::text::contains_ci(sql, "view_check") {
        return Ok(None);
    }
    let calls = crate::find::calls_of_either(sql, "view_check");
    if calls.is_empty() {
        return Ok(None);
    }
    let (mut out, mut last) = (String::new(), 0);
    for (at, args) in calls {
        let name = match &args[..] {
            [Token::SingleQuotedString(name)] => name.clone(),
            words => dotted(words).ok_or_else(|| coded("42601", SHAPE))?,
        };
        out.push_str(&sql[last..at.start]);
        out.push_str(&diff(lake, &name).await?);
        last = at.end;
    }
    out.push_str(&sql[last..]);
    Ok(Some(out))
}

/// The name unquoted words joined by periods make (`dim.customers`), or None for any other tokens.
fn dotted(args: &[datafusion::sql::sqlparser::tokenizer::Token]) -> Option<String> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let mut parts = vec![];
    for (i, t) in args.iter().enumerate() {
        match (i % 2, t) {
            (0, Token::Word(w)) if w.quote_style.is_none() => parts.push(w.value.clone()),
            (1, Token::Period) => {}
            _ => return None,
        }
    }
    (args.len() % 2 == 1).then(|| parts.join("."))
}

/// The diff that answers `view_check('name')`: the view as kept, against its query run now. A view that keeps what is
/// over (EMIT FINAL), sessions, matches, a stream join's pairs or each version (history) holds by design rows a fresh
/// run doesn't, or lacks some it has: refused (0A000), as is a name that is no materialized view's (42P01).
async fn diff(lake: &Lake, name: &str) -> Result<String> {
    let local = crate::text::local_in(&crate::ddl::lake_name(lake), name).ok_or_else(|| coded("0A000", format!("view_check('{name}'): a materialized view of this lake")))?;
    let Some(v) = lake.cat.get::<View>(&view_key(&local)).await? else {
        if lake.cat.get::<View>(&view_key(&crate::once::open(&local))).await?.is_some() {
            return Err(coded("0A000", format!("view_check('{name}'): {name} keeps each group once it is over (EMIT FINAL), and a fresh run has the groups still open too: compare it with its query over the rows before its watermark")));
        }
        return Err(coded("42P01", format!("no materialized view {name}")));
    };
    let held = match () {
        _ if v.sessions.is_some() => Some("keeps each session once it is over"),
        _ if v.matches.is_some() => Some("keeps each match once it is over"),
        _ if v.join.is_some() => Some("pairs rows as they arrive, within its time bound"),
        _ if v.emit.is_some() => Some("keeps each window once it is over"),
        _ if lake.cat.meta(&table_key(&local)).await?.is_some_and(|m| m.history.is_some()) => Some("keeps every version of each key"),
        _ => None,
    };
    if let Some(why) = held {
        return Err(coded("0A000", format!("view_check('{name}'): {name} {why}, which a fresh run of its query doesn't give")));
    }
    // (its query as written, whose answer its table keeps (`View::written`), less the rows its DROP ROW checks leave out)
    let drops: Vec<String> = v.expect.iter().filter(|e| e.on == crate::views::OnViolation::Drop).map(|e| format!("({}) IS NOT FALSE", e.check)).collect();
    let fresh = match drops.is_empty() {
        true => v.query().to_string(),
        false => format!("SELECT * FROM ({}) AS __fresh WHERE {}", v.query(), drops.join(" AND ")),
    };
    Ok(format!("pondra.diff('{}', ({fresh}))", local.replace('\'', "''")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call becomes the diff of the view and its query; a view kept another way, or none, is refused by code.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_check_is_the_views_diff_with_its_query() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-view-check-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let sql = "SELECT region, sum(amount) AS total FROM orders GROUP BY region";
        let v: View = serde_json::from_value(serde_json::json!({"source": "orders", "sql": sql}))?;
        lake.cat.commit(vec![(view_key("totals"), crate::store::json(&v))], &[]).await?;
        let out = calls_in(&lake, "SELECT count(*) FROM view_check('totals') WHERE _change_type <> 'x'").await?;
        assert_eq!(out, Some(format!("SELECT count(*) FROM pondra.diff('totals', ({sql})) WHERE _change_type <> 'x'")));
        assert_eq!(calls_in(&lake, "SELECT * FROM pondra.view_check(totals)").await?, Some(format!("SELECT * FROM pondra.diff('totals', ({sql}))")));
        assert_eq!(calls_in(&lake, "SELECT 1").await?, None, "a text with none is as it was");
        assert_eq!(calls_in(&lake, "SELECT 'view_check(x)' AS s").await?, None, "nor one in a string");
        let said = |sql: &'static str| { let lake = lake.clone(); async move { format!("{:#}", calls_in(&lake, sql).await.unwrap_err()) } };
        assert!(said("SELECT * FROM view_check('nope')").await.contains("no materialized view nope"));
        assert!(said("SELECT * FROM view_check(1)").await.contains("in quotes"));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
