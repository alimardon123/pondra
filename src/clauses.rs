//! An installed extension's clauses (P1): a word an extension claims in a statement, which its part rewrites into Pondra's SQL
//! before the statement runs. `read` is the one reading of a statement's clauses. It runs on the statement's text after the
//! session's language has read it, so a clause is only ever Pondra's SQL: in a Spark session the text is still refused by
//! Spark's parser. The doors that run statements call it where they read a statement (`statement::ran_body`, `script`, the
//! Postgres door, `describe`, `/live`, an extension's answers: `statement.rs`'s `read_clauses` and the places in its module).

use crate::codes::coded;
use crate::extension::{Hosts, Installed};
use crate::store::Lake;
use anyhow::Result;
use datafusion::sql::sqlparser::keywords::ALL_KEYWORDS;
use datafusion::sql::sqlparser::tokenizer::Token;

/// The clause words of Pondra's own SQL that SQL's keywords don't have: no extension may claim one (INSTALL refuses it, 42710),
/// and a later release that takes one over an installed clause shadows it (`reserved`, `pondra.statements`). One list, with a
/// test that each is refused (`clash`) and none is a keyword of SQL's. A word that is a keyword is refused as one already.
pub(crate) const OWN: &[&str] = &["TTL", "EMIT", "EXPECT", "VIOLATION", "UNDROP", "MEASURE", "SCHEDULE", "RESTORE", "LATENESS", "RETENTION", "PUBLISH"];

/// How many rounds a statement's clauses are read in before the extension is blamed for changing its own answer forever.
const ROUNDS: usize = 8;

/// The longest text whose answer is kept (`Answers`): a column named so costs one call, not one a statement.
const KEPT_TEXT: usize = 16 * 1024;

/// How many answers are kept at once; past it the lake forgets them all, so memory stays bounded.
const KEPT: usize = 256;

/// Why `word` can't be a clause: SQL's own keyword, one of Pondra's words, a word a script begins with, or a statement's
/// leading word. None: it is free. INSTALL refuses a clause that is one of these, and `read` passes such a word over.
pub(crate) fn reserved(word: &str) -> Option<String> {
    let up = word.to_ascii_uppercase();
    if ALL_KEYWORDS.contains(&up.as_str()) {
        return Some("SQL keeps the word".into());
    }
    if OWN.contains(&up.as_str()) {
        return Some("Pondra keeps the word".into());
    }
    if crate::script::opens_a_block(word) {
        return Some("a script begins with the word".into());
    }
    if crate::dialect_stmts::names(word) {
        return Some("another database's statement has the word".into());
    }
    crate::statements::taken_by(&[up.as_str()]).map(|by| if by == crate::statements::CORE { "Pondra keeps the word".into() } else { format!("the built-in extension {by} has a statement that begins with the word") })
}

/// Answers the parts gave (`read`), kept by the part's file, the word and the text, so a statement read again is no new call.
#[derive(Default)]
pub struct Answers(std::sync::Mutex<Kept>);

type Kept = std::collections::HashMap<(String, String, String), String>;

impl Answers {
    fn locked(&self) -> std::sync::MutexGuard<'_, Kept> { self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }
    /// How many answers are kept now (a test's: the calls the parts were asked, one per text).
    #[cfg(test)]
    pub(crate) fn kept(&self) -> usize { self.locked().len() }
}

impl crate::lake_state::LakeState for Answers {
    const NAME: &'static str = "clause_answers";
    const ABOUT: &'static str = "the answers the installed extensions' clauses gave, by part, word and text";
    fn make() -> Self { Answers::default() }
}

/// `sql` with the installed extensions' clauses read into Pondra's SQL: None when nothing changed (no clause, or none in the
/// text). `by`: who sent it, whose quota the parts' time is taken from. A text of several statements, or a block, is None: the script runner reads each statement at its turn.
pub(crate) async fn read(lake: &Lake, sql: &str, by: Option<&crate::auth::Principal>) -> Result<Option<String>> {
    let installed = crate::extension::read(lake).await?;
    if !installed.clauses.iter().any(|(w, _)| hit(sql, w)) || crate::script::is(sql) || several(sql) {
        return Ok(None);
    }
    let mut time = Time { of: lake, by, ends: None };
    let mut now = std::borrow::Cow::Borrowed(sql);
    for _ in 0..ROUNDS {
        let mut moved = false;
        for (word, i) in &installed.clauses {
            let (ext, record) = &installed.all[*i];
            if let Some(next) = ask(lake, ext, record, word, &now, &mut time).await?.filter(|next| *next != *now) {
                (now, moved) = (next.into(), true);
            }
        }
        if !moved {
            return Ok((*now != *sql).then(|| now.into_owned()));
        }
    }
    let of = installed.clauses.iter().filter(|(w, _)| hit(&now, w)).map(|(w, i)| format!("{}'s {w}", installed.all[*i].0)).collect::<Vec<_>>().join(" and ");
    Err(coded("38000", format!("{of} still changed the statement after {ROUNDS} rounds: a clause's answer read again must come back as it is")))
}

/// The time one statement's clauses have, all their rounds together: a call's (`PONDRA_EXTENSION_SECS`), or less where its asker's
/// statements have less (`users::quota`). It begins with the first call, so a statement whose answers are kept looks up no quota.
struct Time<'a> {
    of: &'a Lake,
    by: Option<&'a crate::auth::Principal>,
    ends: Option<crate::clock::Instant>,
}

impl Time<'_> {
    /// `call`, given the seconds left, once its asker has a turn (`MAX_QUERIES`; one inside a statement that has its turn needs none).
    async fn call(&mut self, call: impl AsyncFnOnce(f64) -> Result<String>) -> Result<String> {
        let quota = crate::users::quota(self.of, self.by);
        let _turn = match crate::audit::inside() {
            true => None,
            false => quota.turn().await.map_err(|why| coded("53000", why))?,
        };
        let whole = crate::env::secs("PONDRA_EXTENSION_SECS");
        let ends = *self.ends.get_or_insert_with(|| crate::clock::Instant::now() + quota.timeout.map_or(whole, |t| t.min(whole)));
        let left = ends.saturating_duration_since(crate::clock::Instant::now());
        anyhow::ensure!(!left.is_zero(), coded("57014", "the statement's clauses took all the time it has"));
        call(left.as_secs_f64()).await
    }
}

/// What the part of `ext` answers for its `word` in `text`, checked (`fit`): None when the word is at no place in it.
async fn ask(lake: &Lake, ext: &str, r: &Installed, word: &str, text: &str, time: &mut Time<'_>) -> Result<Option<String>> {
    if !hit(text, word) {
        return Ok(None);
    }
    let at = places(text, word);
    if at.is_empty() {
        return Ok(None);
    }
    let kept = (text.len() <= KEPT_TEXT).then(|| lake.state::<Answers>()).transpose()?;
    let key = (r.sha256.clone(), word.to_string(), text.to_string());
    if let Some(answer) = kept.as_ref().and_then(|k| k.locked().get(&key).cloned()) {
        return Ok(Some(answer));
    }
    let host = Hosts::get().ok_or_else(|| coded("0A000", crate::extension::no_host()))?;
    let answer = time.call(async |secs| (host.clause)(lake, ext, r, word, text, at, secs).await).await?;
    if answer != text {
        fit(ext, word, text, &answer)?;
    }
    if let Some(kept) = kept.filter(|_| answer.len() <= KEPT_TEXT) {
        let mut kept = kept.locked();
        if kept.len() >= KEPT {
            kept.clear();
        }
        kept.insert(key, answer.clone());
    }
    Ok(Some(answer))
}

/// Is `word` in `sql` as a whole word, in any case, wherever it stands? A look that copies nothing, by its first letter: the
/// places are worked out only where this finds it (`places`).
fn hit(sql: &str, word: &str) -> bool {
    let (b, w) = (sql.as_bytes(), word.as_bytes());
    let part = |c: &u8| c.is_ascii_alphanumeric() || *c == b'_';
    let first = w[0].to_ascii_lowercase();
    b.iter().enumerate().filter(|(_, c)| **c | 0x20 == first | 0x20)
        .any(|(i, _)| b.get(i..i + w.len()).is_some_and(|s| s.eq_ignore_ascii_case(w)) && !b[..i].last().is_some_and(part) && !b.get(i + w.len()).is_some_and(part))
}

/// Where `word` is in `sql` as an unquoted word: its byte offsets, outside strings, comments and quoted names (the tokens'
/// places). A text the tokenizer refuses has none.
pub(crate) fn places(sql: &str, word: &str) -> Vec<u32> {
    let Some(t) = crate::text::tokens(sql) else { return vec![] };
    t.toks.iter().enumerate().filter_map(|(i, tok)| match tok {
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word) => Some(t.start[i] as u32),
        _ => None,
    }).collect()
}

/// Whether `sql` is more than one statement: a `;` with a statement after it.
fn several(sql: &str) -> bool {
    let Some(t) = crate::text::tokens(sql) else { return false };
    let solid = t.solid_refs();
    solid.iter().enumerate().any(|(i, tok)| matches!(tok, Token::SemiColon) && i + 1 < solid.len())
}

/// What an answer may be: one statement, no longer than `parsed::LONGEST` or twice the text sent, and none of what a statement of the text sent
/// wasn't (a transaction's word, a SET, a variable's change, a cursor, a block, a CALL), nor a write from a read.
fn fit(ext: &str, word: &str, sent: &str, answer: &str) -> Result<()> {
    let who = format!("{ext}'s {word}");
    let most = crate::parsed::LONGEST.max(2 * sent.len());
    if answer.len() > most {
        return Err(coded("54000", format!("{who} answered a statement longer than {most} bytes")));
    }
    if answer.trim().is_empty() || several(answer) {
        return Err(coded("38000", format!("{who} answered other than one statement")));
    }
    let kinds: [(&str, fn(&str) -> bool); 6] = [
        ("a transaction's word", |s| crate::text::control(s).is_some()),
        ("a SET", crate::set::is),
        ("a variable's change", |s| crate::vars::change(s).is_some()),
        ("a cursor's statement", |s| crate::cursors::of(s).is_some()),
        ("a block", crate::script::is),
        ("a CALL", crate::routines::runs_procedure),
    ];
    if let Some((what, _)) = kinds.iter().find(|(_, is)| is(answer) && !is(sent)) {
        return Err(coded("38000", format!("{who} answered {what}, which the text it was given wasn't")));
    }
    let reads = crate::statement::begins_a_query(sent);
    if reads && crate::statement::is_write(answer) {
        return Err(coded("38000", format!("{who} answered a write to a statement that reads")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_word_is_found_whole_in_any_case() {
        assert!(hit("select a from t sessionize by a", "SESSIONIZE"));
        assert!(hit("SessionIze", "sessionize"));
        assert!(!hit("select sessionizes from t", "SESSIONIZE"), "a word of a longer name");
        assert!(!hit("select my_sessionize from t", "SESSIONIZE"), "a word after an underscore is part of a name");
    }

    #[test]
    fn every_word_of_ours_is_no_keyword_of_sql_s_and_is_reserved() {
        for w in OWN {
            assert!(!ALL_KEYWORDS.contains(w), "{w} is a keyword already: it belongs to the keywords, not OWN");
            assert!(reserved(w).is_some(), "{w} is reserved");
        }
    }

    #[test]
    fn a_word_that_is_sql_s_or_ours_is_reserved() {
        for w in ["SELECT", "ttl", "Emit", "measure", "UNDROP", "sequence"] {
            assert!(reserved(w).is_some(), "{w} is reserved");
        }
        assert!(reserved("SESSIONIZE").is_none());
    }

    #[test]
    fn places_are_the_unquoted_words_outside_strings_and_comments() {
        assert_eq!(places("SELECT 'sessionize' FROM t -- sessionize\n", "SESSIONIZE"), Vec::<u32>::new(), "in a string or a comment");
        assert_eq!(places("SELECT \"sessionize\" FROM sessionize", "SESSIONIZE"), [25], "a quoted name is no place; the word after FROM is");
        assert_eq!(places("SELECT sessionize FROM t", "sessionize"), [7], "any case");
    }

    #[test]
    fn several_statements_are_told_apart_from_one_with_a_last_semicolon() {
        assert!(several("SELECT 1; SELECT 2"));
        assert!(!several("SELECT 1;"));
        assert!(!several("SELECT 1 -- done;\n"), "a `;` in a comment is no statement");
    }

    #[test]
    fn an_answer_that_is_not_one_statement_or_is_a_write_to_a_read_is_refused() {
        let who = |e: anyhow::Error| (crate::codes::of(&e).to_string(), format!("{e:#}"));
        let long = format!("SELECT {}", "1 ".repeat(crate::parsed::LONGEST));
        assert_eq!(who(fit("e", "W", "SELECT 1 FROM t", &long).unwrap_err()).0, "54000");
        assert_eq!(who(fit("e", "W", "SELECT 1 FROM t", "SELECT 1; SELECT 2").unwrap_err()).0, "38000");
        assert_eq!(who(fit("e", "W", "SELECT 1 FROM t", "").unwrap_err()).0, "38000");
        assert_eq!(who(fit("e", "W", "SELECT 1 FROM t", "BEGIN").unwrap_err()).0, "38000", "a transaction's word");
        assert_eq!(who(fit("e", "W", "SELECT 1 FROM t", "SET x = 1").unwrap_err()).0, "38000", "a SET");
        let e = fit("e", "W", "SELECT 1 FROM t", "INSERT INTO t VALUES (1)").unwrap_err();
        assert!(format!("{e:#}").contains("e's W"), "the extension and its word are named: {e:#}");
        assert!(fit("e", "W", "SELECT 1 FROM t", "SELECT 2 FROM t").is_ok());
        assert!(fit("e", "W", "BEGIN", "BEGIN").is_ok(), "a text that was a transaction's may answer one");
    }

    /// A write answered to a text that reads is 38000, whatever the text's shape: a WITH, brackets, a comment, TABLE, a bare FROM or EXPLAIN
    /// (`statement::begins_a_query`). A WITH that says a write may answer one.
    #[test]
    fn a_write_answered_to_a_text_that_reads_is_refused_whatever_its_shape() {
        let write = "INSERT INTO out SELECT 1 FROM t";
        for sent in ["WITH a AS (SELECT 1 FROM t) SELECT * FROM a", "(SELECT 1 FROM t)", "/* c */ SELECT 1 FROM t", "TABLE t", "FROM t", "EXPLAIN SELECT 1 FROM t"] {
            let e = fit("e", "W", sent, write).unwrap_err();
            assert_eq!(crate::codes::of(&e), "38000", "{sent}: {e:#}");
        }
        assert!(fit("e", "W", "WITH a AS (SELECT 1 FROM t) INSERT INTO out SELECT * FROM a", write).is_ok(), "a text that writes may answer one");
    }

    /// What `begins_a_query` says of a text's first words, past comments and brackets; a text of ten thousand brackets is taken as a loop,
    /// so it does not overflow the stack.
    #[test]
    fn begins_a_query_reads_past_comments_and_brackets_and_a_deep_text_is_no_stack() {
        use crate::statement::begins_a_query;
        for sql in ["WITH a AS (SELECT 1) SELECT 1", "(SELECT 1)", "/* c */ SELECT 1", "  -- x\nVALUES (1)", "TABLE t", "FROM t", "EXPLAIN SELECT 1"] {
            assert!(begins_a_query(sql), "{sql}");
        }
        for sql in ["WITH a AS (SELECT 1) INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1)", "", "(", "BEGIN"] {
            assert!(!begins_a_query(sql), "{sql:?}");
        }
        assert!(begins_a_query(&format!("{}SELECT 1", "(".repeat(10_000))));
        assert!(!begins_a_query(&"(".repeat(10_000)));
    }
}
