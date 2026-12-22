//! The statement template. Its register line is the owning extension's `Statements::add` (`mod.rs`'s `TEMPLATES` here;
//! `connect.rs`'s `CONNECTIONS` is the full model: a kind, its statements and its types). Copy this file to `src/<name>.rs`
//! and rename what it names.
use crate::codes::coded;
use crate::statements::{Parsed, Read, Right, Run, Statement};
use crate::store::Lake;
use anyhow::Result;
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
use futures::future::BoxFuture;
use serde_json::{json, Value};

/// What the docs say the statement does, in one line (`pondra.statements`' `about`).
pub const ABOUT: &str = "a template: notes a string, and answers it back as noted";
/// Its example script (`pondra.statements`' `example`), `{n}` a name part fresh for each run.
pub const EXAMPLE: &str = "TEMPLATE NOTE 'hello {n}'";

/// `TEMPLATE NOTE 'text'`.
pub const TEMPLATE: Statement = Statement {
    words: &["TEMPLATE", "NOTE"],
    read: Read::Text(parse),
    run: Run::Leader(run),
    right: Right::Admin,
    needs: &[],
    about: ABOUT,
    example: &[EXAMPLE],
    extension: "entry_templates",
};

/// The statement's text: its two words, then a string literal. Anything else is a syntax error that shows the form.
fn parse(sql: &str) -> Result<Parsed> {
    let form = "TEMPLATE NOTE 'text'";
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    for w in ["TEMPLATE", "NOTE"] {
        match p.next_token().token {
            Token::Word(x) if x.value.eq_ignore_ascii_case(w) => {}
            _ => return Err(coded("42601", form.to_string())),
        }
    }
    let text = p.parse_literal_string().map_err(|_| coded("42601", form.to_string()))?;
    while p.consume_token(&Token::SemiColon) {}
    if !matches!(p.peek_token().token, Token::EOF) {
        return Err(coded("42601", form.to_string()));
    }
    Ok(Parsed { object: "template".to_string(), tree: json!({"text": text}) })
}

/// The statement carried out by the leader: it changes nothing, and answers the text. (Its last argument, unused here: who
/// asks, which a DROP's kept copy says, `connect::remove`.)
fn run<'a>(_: &'a Lake, tree: Value, _: &'a str) -> BoxFuture<'a, Result<Value>> {
    Box::pin(async move { Ok(json!({"noted": tree["text"].clone()})) })
}
