//! The front's fallback dialect (step 8, PR 3a): GenericDialect, but for the hooks the registry's extensions add (the
//! passes section's `Parse` phase). The front parses a statement with GenericDialect, and parses again with this one only
//! a text that GenericDialect refuses (`parsed::read`). So a text generic reads never meets a hook, and its tree is
//! generic's: the one-parse path (the kept tree is DataFusion's parse) stays exact. Each hook reads only texts generic
//! refuses, and says which (`Parse::reads`, held to it by a test).
//!
//! Every other method is GenericDialect's (`generic!`), and so is its `TypeId`, which sqlparser's `dialect_of!` asks.
//! The corpus test holds the two to one reading of every text generic reads. Both read a column named `index` or `key`
//! as a column, where generic reads MySQL's index, and `RENAME CONSTRAINT` and `CREATE TABLE t (a, b) AS`, which it refuses
//! (`columns_named`).
//! Both read the clause behind a select list with no FROM (`is_select_item_alias`), DuckDB's `s.trim()` (`dot_call`) and a column
//! named `interval` (`form_word`).
use crate::sorts::Sorts;
use crate::passes::{Hook, Parse};
use datafusion::sql::sqlparser::ast::{Expr, Ident, ObjectName, Statement};
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect, PostgreSqlDialect};
use datafusion::sql::sqlparser::keywords::{Keyword, RESERVED_FOR_COLUMN_ALIAS};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use std::cell::RefCell;

/// The fallback dialect: this build's hooks, and the ones that read something in the text parsed with it.
#[derive(Debug)]
pub(crate) struct Fallback {
    hooks: Vec<(&'static str, Parse)>,
    used: RefCell<Vec<&'static str>>,
}

/// `sql` parsed with the fallback dialect and this build's hooks, and the names of the hooks that read part of it.
pub fn parse(sql: &str) -> (Result<Vec<Statement>, ParserError>, Vec<&'static str>) {
    let d = Fallback { hooks: crate::passes::get().hooks().collect(), used: RefCell::new(vec![]) };
    let mut parsed = Parser::new(&d).try_with_sql(sql).and_then(crate::parsed::whole);
    let used = d.used.into_inner();
    if let Ok(stmts) = &mut parsed {
        // (an infix hook's form, read as an expression, as generic reads its stored text: `AS MEASURE m`'s alias)
        for (name, h) in &d.hooks {
            if let Hook::Infix { settle, .. } = h.hook {
                if used.contains(name) {
                    stmts.iter_mut().for_each(settle);
                }
            }
        }
    }
    (parsed, used)
}

/// A statement's tokens, from a parser's place to its end (a `;` outside brackets, or the text's end), as a statement hook
/// looks for its form in them: counted by those that are no whitespace or comment. A form no hook place reaches (after a
/// table, inside a clause) is read so: the hook finds it here, and `spliced` reads the statement with it written as the
/// form the engine takes (`MATCH_CONDITION (pondra_duckdb_asof)` for DuckDB's ASOF JOIN … ON), from the statement's own
/// tokens, so every other token keeps its place in the text.
pub struct Rest<'p, 'd> {
    p: &'p Parser<'d>,
    solid: Vec<usize>, // (each one's place among the parser's tokens)
    end: usize,        // (the place of the `;` or the end that ends the statement)
}

impl<'p, 'd> Rest<'p, 'd> {
    pub fn of(p: &'p Parser<'d>) -> Self {
        let (mut solid, mut at, mut depth) = (Vec::new(), p.index(), 0usize);
        loop {
            match &p.token_at(at).token {
                Token::EOF => break,
                Token::SemiColon if depth == 0 => break,
                Token::Whitespace(_) => {}
                t => {
                    match t {
                        Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
                        Token::RParen | Token::RBracket | Token::RBrace => depth = depth.saturating_sub(1),
                        _ => {}
                    }
                    solid.push(at);
                }
            }
            at += 1;
        }
        Rest { p, solid, end: at }
    }

    /// How many tokens the statement has.
    pub fn len(&self) -> usize { self.solid.len() }

    /// Whether GenericDialect reads the statement from its own tokens as they stand, the text's other statements aside:
    /// a hook leaves such a statement as generic reads it, though another statement of the text sent it here.
    pub fn generic_reads(&self) -> bool {
        let mut toks: Vec<TokenWithSpan> = (self.p.index()..self.end).map(|at| self.p.token_at(at).clone()).collect();
        toks.push(TokenWithSpan::wrap(Token::EOF));
        let generic = GenericDialect {};
        let mut read = Parser::new(&generic).with_tokens_with_locations(toks);
        read.parse_statement().is_ok() && read.peek_token_ref().token == Token::EOF
    }

    /// Whether it has none.
    pub fn is_empty(&self) -> bool { self.solid.is_empty() }

    /// Its token at `i`: EOF past its end.
    pub fn token(&self, i: usize) -> &Token {
        match self.solid.get(i) {
            Some(&at) => &self.p.token_at(at).token,
            None => &Token::EOF,
        }
    }

    /// Where the token at `i` ends in the text, the last one's past the end: a refusal's place (its print is ` at Line: 1, Column: 8`).
    pub fn ends_at(&self, i: usize) -> Location { self.solid.get(i).or(self.solid.last()).map_or_else(Location::empty, |&at| self.p.token_at(at).span.end) }

    /// Whether the token at `i` is the keyword `kw`, unquoted.
    pub fn is(&self, i: usize, kw: Keyword) -> bool { matches!(self.token(i), Token::Word(w) if w.quote_style.is_none() && w.keyword == kw) }

    /// Whether the token at `i` is the word `word` (in any case), unquoted: for a word sqlparser has no keyword for.
    pub fn named(&self, i: usize, word: &str) -> bool { matches!(self.token(i), Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word)) }

    /// Where the bracket that opens at `open` (`(`, `[` or `{`) closes, counting every kind as one depth: None when it
    /// doesn't close before the statement ends.
    pub fn close_of(&self, open: usize) -> Option<usize> {
        let mut depth = 0usize;
        (open..self.len()).find(|&k| {
            match self.token(k) {
                Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
                Token::RParen | Token::RBracket | Token::RBrace => depth = depth.saturating_sub(1),
                _ => {}
            }
            depth == 0
        })
    }

    /// Where the bracket that closes at `close` opened: None when no bracket before it opens it.
    pub fn open_of(&self, close: usize) -> Option<usize> {
        let mut depth = 0usize;
        (0..=close.min(self.len().saturating_sub(1))).rev().find(|&k| {
            match self.token(k) {
                Token::RParen | Token::RBracket | Token::RBrace => depth += 1,
                Token::LParen | Token::LBracket | Token::LBrace => depth = depth.saturating_sub(1),
                _ => {}
            }
            depth == 0
        })
    }

    /// The places from `from` on at its own bracket depth, up to the bracket that closes one it stands in (or the
    /// statement's end): a bracket's own place, then past where it closes.
    pub fn level(&self, from: usize) -> impl Iterator<Item = usize> + '_ {
        let mut k = from;
        std::iter::from_fn(move || {
            let at = k;
            k = self.past(at)?;
            Some(at)
        })
    }

    /// Where `level(from)` stops: the bracket that closes one `from` stands in, or the statement's end.
    pub fn level_end(&self, from: usize) -> usize {
        let mut k = from;
        while let Some(next) = self.past(k) {
            k = next;
        }
        k.min(self.len())
    }

    /// The place after `at` at its depth (past a bracket that opens there, to after it closes); None at a bracket that
    /// closes, or the end.
    fn past(&self, at: usize) -> Option<usize> {
        match self.token(at) {
            Token::EOF | Token::RParen | Token::RBracket | Token::RBrace => None,
            Token::LParen | Token::LBracket | Token::LBrace => Some(self.close_of(at).map_or(self.len(), |c| c + 1)),
            _ => Some(at + 1),
        }
    }

    /// The tokens `from..to` as the text has them, with what stands between them.
    pub fn text(&self, from: usize, to: usize) -> String {
        match (self.solid.get(from), to.checked_sub(1).and_then(|last| self.solid.get(last))) {
            (Some(&a), Some(&b)) if from < to => (a..=b).map(|at| written(&self.p.token_at(at).token)).collect(),
            _ => String::new(),
        }
    }

    /// An edit: the tokens `from..to` (none, for words put in before `from`) for `with`.
    pub fn splice(&self, from: usize, to: usize, with: Vec<Piece>) -> Splice {
        let place = |i: usize| self.solid.get(i).copied().unwrap_or(self.end);
        let with = with.into_iter().map(|w| match w {
            Piece::Text(t) => Part::Text(t),
            Piece::Same(a, b) => Part::Same(place(a)..place(b)),
        });
        Splice { from: place(from), to: place(to), with: with.collect(), end: self.end }
    }
}

/// A token as the text has it: sqlparser prints a string's and a quoted name's own quotes once, where the text doubles them.
fn written(t: &Token) -> String {
    match t {
        Token::SingleQuotedString(s) => format!("'{}'", s.replace('\'', "''")),
        Token::NationalStringLiteral(s) => format!("N'{}'", s.replace('\'', "''")),
        Token::EscapedStringLiteral(s) => crate::text::literal(s),
        Token::Word(w) if w.quote_style == Some('"') => crate::text::quoted(&w.value),
        Token::Word(w) if w.quote_style == Some('`') => format!("`{}`", w.value.replace('`', "``")),
        t => t.to_string(),
    }
}

/// What an edit puts in: words (tokenized as GenericDialect tokenizes, each at the place of what it replaces), or the
/// statement's own tokens `a..b`, as they stand.
pub enum Piece {
    Text(String),
    Same(usize, usize),
}

/// An edit of a statement's tokens (`Rest::splice`): by their places among the parser's.
pub struct Splice {
    from: usize,
    to: usize,
    with: Vec<Part>,
    end: usize, // (where the statement ends: `Rest::end`)
}

enum Part {
    Text(String),
    Same(std::ops::Range<usize>),
}

/// The statement at `p`'s place read with `d` from its tokens with `edits` made, so its other hooks read in it too; None
/// when there are none, and `p` is left where it was. The tokens kept keep their places in the text, and those put in
/// take the place of what they replace, so an error or a span still points into the text. `p` is then past the
/// statement. (Words put in where another edit starts stand before it; edits inside one made already are left out.)
pub fn spliced(d: &dyn Dialect, p: &mut Parser, mut edits: Vec<Splice>) -> Option<Result<Statement, ParserError>> {
    if edits.is_empty() {
        return None;
    }
    edits.order_by_key(|e| (e.from, e.to > e.from));
    let (mut toks, mut at) = (Vec::new(), p.index());
    for e in &edits {
        if e.from < at {
            continue;
        }
        toks.extend((at..e.from).map(|i| p.token_at(i).clone()));
        let span = p.token_at(e.from).span;
        for part in &e.with {
            match part {
                Part::Text(t) => match Tokenizer::new(&GenericDialect {}, t).tokenize_with_location() {
                    // (no whitespace: the parse skips it, and one after the statement's last token would stand where it ends)
                    Ok(made) => toks.extend(made.into_iter().filter(|m| !matches!(m.token, Token::Whitespace(_))).map(|m| TokenWithSpan::new(m.token, span))),
                    Err(e) => return Some(Err(ParserError::TokenizerError(e.to_string()))),
                },
                Part::Same(r) => toks.extend(r.clone().map(|i| p.token_at(i).clone())),
            }
        }
        at = e.to;
    }
    // (then the rest of the statement as it is, to its `;` or the text's end: the whitespace before it goes, as the parse
    // stops before whitespace after a statement's last token)
    while toks.last().is_some_and(|t| matches!(t.token, Token::Whitespace(_))) {
        toks.pop();
    }
    let after = toks.len();
    let end = edits[0].end.max(at);
    toks.extend((at..end).map(|i| p.token_at(i).clone()));
    let cut = p.token_at(end).token != Token::EOF; // (at a `;`: the text goes on)
    let mut q = Parser::new(d).with_tokens_with_locations(if cut { toks.clone() } else { std::mem::take(&mut toks) });
    let read = match q.parse_statement() {
        Ok(read) => read,
        // (a statement whose parse reads past a `;` of its own, a block's BEGIN … END: read again with the rest of the text,
        // only then, so a script of many statements isn't copied whole for each)
        Err(_) if cut => {
            let mut i = end;
            while p.token_at(i).token != Token::EOF {
                toks.push(p.token_at(i).clone());
                i += 1;
            }
            q = Parser::new(d).with_tokens_with_locations(toks);
            match q.parse_statement() {
                Ok(read) => read,
                Err(e) => return Some(Err(e)),
            }
        }
        Err(e) => return Some(Err(e)),
    };
    let Some(past) = q.index().checked_sub(after) else {
        return Some(Err(ParserError::ParserError("a statement ends inside a form a hook wrote for it".into())));
    };
    while p.index() < at + past {
        p.next_token_no_skip();
    }
    Some(Ok(read))
}

/// GenericDialect's own answer to each method it answers otherwise than the trait's default (sqlparser 0.62's
/// `impl Dialect for GenericDialect`): those with `&self`, then those with a character. Copied by hand, so a sqlparser
/// with another version fails `the_generic_list_is_sqlparsers_own` until the list is compared with its impl again.
macro_rules! generic {
    ($($f:ident),* ; $($c:ident),*) => {
        $(fn $f(&self) -> bool { GenericDialect {}.$f() })*
        $(fn $c(&self, ch: char) -> bool { GenericDialect {}.$c(ch) })*
    };
}

/// GenericDialect's list for `generic!`, for each dialect that is GenericDialect but for what it says (`Fallback`, `Generic`).
macro_rules! generic_methods {
    () => {
        generic!(
            supports_unicode_string_literal, supports_partition_by_after_order_by, supports_array_join_syntax,
            supports_group_by_expr, supports_group_by_with_modifier, supports_left_associative_joins_without_parens,
            supports_connect_by, supports_match_recognize, supports_pipe_operator, supports_start_transaction_modifier,
            supports_window_function_null_treatment_arg, supports_dictionary_syntax,
            supports_window_clause_named_window_reference, supports_parenthesized_set_variables,
            supports_select_wildcard_except, support_map_literal_syntax, allow_extract_custom, allow_extract_single_quotes,
            supports_extract_comma_syntax, supports_create_view_comment_syntax, supports_parens_around_table_factor,
            supports_values_as_table_factor, supports_create_index_with_clause, supports_explain_with_utility_options,
            supports_limit_comma, supports_update_order_by, supports_from_first_select,
            supports_projection_trailing_commas, supports_asc_desc_in_column_definition, supports_try_convert,
            supports_bitwise_shift_operators, supports_comment_on, supports_load_extension,
            supports_named_fn_args_with_assignment_operator, supports_struct_literal, supports_empty_projections,
            supports_nested_comments, supports_multiline_comment_hints, supports_user_host_grantee,
            supports_string_escape_constant, supports_array_typedef_with_brackets, supports_match_against,
            supports_set_names, supports_comma_separated_set_assignments, supports_filter_during_aggregation,
            supports_select_wildcard_exclude, supports_data_type_signed_suffix, supports_interval_options,
            supports_quote_delimited_string, supports_select_wildcard_replace, supports_select_wildcard_ilike,
            supports_select_wildcard_rename, supports_optimize_table, supports_install, supports_detach, supports_prewhere,
            supports_with_fill, supports_limit_by, supports_interpolate, supports_settings, supports_select_format,
            supports_comment_optimizer_hint, supports_constraint_keyword_without_name, supports_key_column_option,
            supports_comma_separated_trim, supports_cte_without_as, supports_select_item_multi_column_alias,
            supports_xml_expressions
            ;
            is_delimited_identifier_start, is_identifier_start, is_identifier_part
        );

        // (FOR with another word behind it begins the clause after a select list, `SELECT 1 FOR UPDATE`, and names no item without
        // AS, as in Postgres; ON never names one: `names_an_item`)
        fn is_select_item_alias(&self, explicit: bool, kw: &Keyword, parser: &mut Parser) -> bool {
            let clause = *kw == Keyword::FOR && matches!(&parser.peek_token_ref().token, Token::Word(w) if w.keyword != Keyword::FROM);
            explicit || (!clause && names_an_item(kw))
        }
    };
}

/// Whether a select item may be called `kw` with no AS before it. GenericDialect takes ON too, a reserved word in Postgres and
/// DuckDB, so `INSERT INTO t SELECT unnest($1) ON CONFLICT DO NOTHING`, a SELECT with no FROM, was refused at CONFLICT.
fn names_an_item(kw: &Keyword) -> bool { *kw != Keyword::ON && !RESERVED_FOR_COLUMN_ALIAS.contains(kw) }

/// Whether `kw`, past a comma of a SELECT list, starts an item, with the parser past it: a list may end in a comma, and
/// GenericDialect ends one at each word of sqlparser's list, so `SELECT id, sort FROM t` was refused at a column whose name
/// `SELECT sort, id FROM t` reads. Postgres has a name in each of these (`view`, `top`, `cluster`), and a clause goes on past it.
fn starts_an_item(kw: &Keyword, p: &Parser) -> bool {
    let next = |is: &[Keyword]| matches!(&p.peek_token_ref().token, Token::Word(w) if is.contains(&w.keyword));
    let opens = p.peek_token_ref().token == Token::LParen;
    match kw {
        Keyword::VIEW | Keyword::TOP | Keyword::EXPLAIN | Keyword::EXCLUDE => true,
        Keyword::SORT | Keyword::CLUSTER | Keyword::DISTRIBUTE => !next(&[Keyword::BY]),
        Keyword::MINUS => !opens && !next(&[Keyword::SELECT, Keyword::WITH, Keyword::VALUES, Keyword::ALL, Keyword::DISTINCT]),
        Keyword::VALUES => !opens,
        Keyword::ON => !next(&[Keyword::CONFLICT, Keyword::DUPLICATE]), // (`pondra.about_options` has a column of the name)
        kw => names_an_item(kw),
    }
}

impl Dialect for Fallback {
    fn dialect(&self) -> std::any::TypeId { std::any::TypeId::of::<GenericDialect>() }

    // (these two as `Generic`)
    fn supports_alter_column_type_using(&self) -> bool { true }

    fn supports_select_expr_star(&self) -> bool { true }

    fn is_column_alias(&self, kw: &Keyword, p: &mut Parser) -> bool { starts_an_item(kw, p) }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        for (name, h) in &self.hooks {
            let Hook::Prefix(read) = h.hook else { continue };
            if let Some(read) = read(parser) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        own_prefix(parser)
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        self.hooks.iter().find_map(|(_, h)| match h.hook {
            Hook::Infix { next, .. } => next(parser).map(Ok),
            _ => None,
        })
    }

    fn parse_infix(&self, parser: &mut Parser, expr: &Expr, _precedence: u8) -> Option<Result<Expr, ParserError>> {
        for (name, h) in &self.hooks {
            let Hook::Infix { read, .. } = h.hook else { continue };
            if let Some(read) = read(parser, expr) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        None
    }

    fn parse_statement(&self, parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
        if let Some(read) = columns_named(self, parser) {
            return Some(read);
        }
        for (name, h) in &self.hooks {
            let Hook::Statement(read) = h.hook else { continue };
            if let Some(read) = read(self, parser) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        None
    }

    generic_methods!();
}

/// GenericDialect, with sqlparser's literal arm of `parse_prefix` taken before the type it tries first (`literal`): the front's
/// own parse of a text (`parsed::made`). Written against sqlparser 0.62.0, every method GenericDialect answers itself copied
/// (`generic_methods!`, `the_generic_list_is_sqlparsers_own`); its trees are GenericDialect's, held so over the corpus
/// (`built_tests::dialect::the_fronts_generic_reads_every_text_as_generic_does`), but for `columns_named`, `starts_an_item`, `is_select_item_alias`, `form_word`, `(s).*`, and an
/// ALTER COLUMN … TYPE's USING, which GenericDialect refuses: its expression is Pondra's to plan, as the copy of the rows reads it.
#[derive(Debug, Default)]
pub struct Generic;

impl Dialect for Generic {
    fn dialect(&self) -> std::any::TypeId { std::any::TypeId::of::<GenericDialect>() }

    fn supports_alter_column_type_using(&self) -> bool { true }

    // (Postgres's `(s).*`, a STRUCT's fields: `friendly::value_fields`)
    fn supports_select_expr_star(&self) -> bool { true }

    fn is_column_alias(&self, kw: &Keyword, p: &mut Parser) -> bool { starts_an_item(kw, p) }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> { own_prefix(parser) }

    fn parse_statement(&self, parser: &mut Parser) -> Option<Result<Statement, ParserError>> { columns_named(self, parser) }

    generic_methods!();
}

/// What `Generic` and `Fallback` read of an expression's start themselves.
fn own_prefix(p: &mut Parser) -> Option<Result<Expr, ParserError>> { literal(p).or_else(|| dot_call(p)).or_else(|| form_word(p)) }

/// A column named `interval`, `trim`, `exists` or `struct`, names like any other in Postgres and DuckDB, read with the word quoted.
/// sqlparser keeps the four for the forms they begin (`INTERVAL '1 day'`, `trim(BOTH …)`, `EXISTS (…)`, `STRUCT(…)`): it refused
/// `SELECT exists FROM t`, and read `SELECT interval FROM t` as an interval of a column named `from`.
fn form_word(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let at = p.peek_token_ref();
    let Token::Word(w) = &at.token else { return None };
    if w.quote_style.is_some() || !matches!(w.keyword, Keyword::INTERVAL | Keyword::TRIM | Keyword::EXISTS | Keyword::STRUCT) {
        return None;
    }
    let word = w.keyword;
    // (behind a dot, `t.interval`, as generic reads the name there)
    let name = match behind_a_dot(p) {
        true => w.to_ident(at.span),
        false => Ident { value: w.value.to_ascii_lowercase(), quote_style: Some('"'), span: at.span },
    };
    let mut form = false;
    // (looked at past the word, and the parser put back: `maybe_parse` does so after an error)
    let _ = p.maybe_parse(|p| -> Result<(), ParserError> {
        p.next_token();
        form = match word {
            Keyword::INTERVAL => is_interval(p),
            Keyword::STRUCT => matches!(p.peek_token_ref().token, Token::LParen | Token::Lt),
            _ => p.peek_token_ref().token == Token::LParen,
        };
        Err(ParserError::ParserError(String::new()))
    });
    if form {
        return None;
    }
    p.next_token();
    Some(Ok(Expr::Identifier(name)))
}

/// Whether what `p` stands before, behind the word INTERVAL, makes an interval of it: a text, a number, a parameter or a bracket, or a
/// sign or a name with a unit after it (`INTERVAL -1 DAY`, `INTERVAL f(x) DAY`). `interval - 1` counts from a column, and
/// `interval x` calls it `x`.
fn is_interval(p: &mut Parser) -> bool {
    use Keyword::*;
    let signed = p.consume_token(&Token::Minus) || p.consume_token(&Token::Plus);
    let open = match p.next_token().token {
        // (words that go on past a value, before what may be named as a unit is: `ON a.x = interval JOIN day`)
        Token::Word(w) if w.quote_style.is_none() && (RESERVED_FOR_COLUMN_ALIAS.contains(&w.keyword) || matches!(w.keyword, AS | IS | IN | NOT | LIKE | ILIKE | BETWEEN | AND | OR | XOR | DIV | THEN | WHEN | ELSE | ON | USING | JOIN | SET)) => return false,
        Token::Word(w) if w.quote_style.is_none() && w.keyword == CASE => return true,
        Token::Word(_) => {
            while p.consume_token(&Token::Period) {
                p.next_token();
            }
            p.consume_token(&Token::LParen)
        }
        Token::LParen if signed => true,
        Token::Number(..) | Token::SingleQuotedString(_) if signed => false,
        // (E'…' and U&'…' beside the literals: `:x` and `@x` are parameters too)
        t => return !signed && (is_literal(&t) || matches!(t, Token::LParen | Token::EscapedStringLiteral(_) | Token::UnicodeStringLiteral(_) | Token::Colon | Token::AtSign)),
    };
    let mut depth = u32::from(open);
    while depth > 0 {
        match p.next_token().token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::EOF => return true, // (sqlparser's to refuse)
            _ => {}
        }
    }
    p.next_token_is_temporal_unit()
}

/// Whether a dot is the last token before `p`'s place.
fn behind_a_dot(p: &Parser) -> bool { (0..p.index()).rev().map(|i| &p.token_at(i).token).find(|t| !matches!(t, Token::Whitespace(_))) == Some(&Token::Period) }

/// A call behind a dot of a function that sqlparser reads in a grammar of its own (`trim(BOTH …)`): DuckDB's `s.trim()` and
/// `s.substr(1, 2)`, whose first argument is what stands before the dot, read as any function's call is. GenericDialect
/// refused the first, and took the second's arguments for a text and a place in it.
fn dot_call(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    use Keyword::{CEIL, FLOOR, OVERLAY, SUBSTR, SUBSTRING, TRIM};
    let [name, open] = p.peek_tokens_ref::<2>();
    let Token::Word(w) = &name.token else { return None };
    if !matches!(w.keyword, CEIL | FLOOR | OVERLAY | SUBSTR | SUBSTRING | TRIM) || open.token != Token::LParen {
        return None;
    }
    let name = w.to_ident(name.span);
    if !behind_a_dot(p) {
        return None;
    }
    p.next_token();
    Some(p.parse_function(ObjectName::from(vec![name])))
}

/// A CREATE TABLE or ALTER TABLE at `p`'s place whose column is named `index`, `key`, `fulltext` or `spatial`, read with the
/// word quoted: None when it has none. The words are MySQL's, and a name like any other in Postgres, whose tables pandas and
/// others write with an `index` column. GenericDialect reads each as MySQL's index where a column may start: it refused
/// `index int`, and `key varchar(10)` was an index named `varchar` on a column named 10, so the table was made without it.
/// MySQL's own forms stay its indexes (`mysql_index`). `ALTER TABLE t RENAME CONSTRAINT a TO b` too, which sqlparser reads in its
/// Postgres dialect alone: generic reads a column named `constraint` there.
fn columns_named(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    if !matches!(&p.peek_token_ref().token, Token::Word(w) if matches!(w.keyword, Keyword::CREATE | Keyword::ALTER)) {
        return None;
    }
    let r = Rest::of(p);
    let create = r.is(0, Keyword::CREATE);
    let data = if create { with_data(&r) } else { vec![] };
    if !data.is_empty() {
        return spliced(d, p, data);
    }
    let mut at = 1 + (1..=4).find(|&i| r.is(i, Keyword::TABLE))?; // (CREATE OR REPLACE TEMP TABLE)
    while [Keyword::IF, Keyword::NOT, Keyword::EXISTS, Keyword::ONLY].iter().any(|&k| r.is(at, k)) {
        at += 1;
    }
    while *r.token(at + 1) == Token::Period {
        at += 2;
    }
    at += 1; // (past the table's name)
    if !create && r.is(at, Keyword::RENAME) && r.is(at + 1, Keyword::CONSTRAINT) && !r.is(at + 2, Keyword::TO) {
        let as_it_is = r.splice(at, at, vec![]);
        return spliced(&PostgreSqlDialect {}, p, vec![as_it_is]);
    }
    if create {
        if *r.token(at) != Token::LParen {
            return None;
        }
        let named = names_alone(&r, at);
        if !named.is_empty() {
            return spliced(d, p, named);
        }
        at += 1;
    }
    let mut edits = Vec::new();
    let mut begins = true; // (a column of the list, or an action of the ALTER)
    for i in r.level(at) {
        if std::mem::replace(&mut begins, *r.token(i) == Token::Comma) {
            if create && r.is(i, Keyword::LIKE) {
                edits.extend(like_table(&r, i));
                continue;
            }
            // (`DROP index` ends there, or in CASCADE or RESTRICT: MySQL's DROP INDEX names one)
            let ends = |i| matches!(r.token(i), Token::EOF | Token::Comma) || r.is(i, Keyword::CASCADE) || r.is(i, Keyword::RESTRICT);
            let named = match create {
                true => Some(i),
                false if r.is(i, Keyword::ADD) || (r.is(i, Keyword::DROP) && ends(i + 2)) => Some(i + 1),
                false => None,
            };
            let named = named.filter(|&i| [Keyword::INDEX, Keyword::KEY, Keyword::FULLTEXT, Keyword::SPATIAL].iter().any(|&k| r.is(i, k)) && !mysql_index(&r, i));
            if let Some(i) = named {
                edits.push(r.splice(i, i + 1, vec![Piece::Text(crate::text::quoted(&r.token(i).to_string().to_lowercase()))]));
            }
        }
    }
    spliced(d, p, edits)
}

/// The list at `open` of a `CREATE TABLE t (a, b) AS query`, where it is of names alone: they are those of the query's columns, as
/// a WITH's list says them, `CREATE TABLE t AS WITH __named (a, b) AS (query) SELECT * FROM __named`. (One that ends before the
/// query's does leaves the others their names.)
fn names_alone(r: &Rest, open: usize) -> Vec<Splice> {
    let Some(close) = r.close_of(open) else { return vec![] };
    let Some(query) = r.level(close + 1).find(|&i| r.is(i, Keyword::AS)) else { return vec![] };
    let mut names = Vec::new();
    for i in open + 1..close {
        match r.token(i) {
            Token::Word(w) if (i - open) % 2 == 1 => names.push(if w.quote_style.is_some() { w.value.clone() } else { w.value.to_ascii_lowercase() }),
            Token::Comma if (i - open) % 2 == 0 => {}
            _ => return vec![],
        }
    }
    if names.iter().enumerate().any(|(i, n)| names[..i].contains(n)) {
        // (a name twice is refused as any CREATE TABLE's is, by its list: a hook's own refusal would be said only where a look of the
        // front's found something in the text)
        let typed = (open + 1..close).step_by(2).map(|i| r.splice(i + 1, i + 1, vec![Piece::Text(" INT".into())]));
        return typed.chain([r.splice(query, r.len(), vec![])]).collect();
    }
    let list = vec![Piece::Text("WITH __named".into()), Piece::Same(open, close + 1), Piece::Text("AS (".into())];
    let end = vec![Piece::Text(") SELECT * FROM __named".into())];
    vec![r.splice(open, close + 1, vec![]), r.splice(query + 1, query + 1, list), r.splice(r.len(), r.len(), end)]
}

/// Postgres's `LIKE t [INCLUDING … | EXCLUDING …]` at `i` of a CREATE TABLE's list, as a column that GenericDialect reads: one
/// named `like` of the type `t(including, …, excluding, …)`, which `rules::create::like` takes apart. (Nothing else is: `like`
/// is a word Postgres and DuckDB keep, and one a user names a column by stands in quotes.) A table named as a type is
/// (`LIKE date`) goes in quotes. None where other words follow: sqlparser refuses them.
fn like_table(r: &Rest, i: usize) -> Vec<Splice> {
    let mut end = i + 2;
    while *r.token(end) == Token::Period {
        end += 2;
    }
    let mut words = Vec::new();
    let mut at = end;
    while (r.named(at, "including") || r.named(at, "excluding")) && matches!(r.token(at + 1), Token::Word(_)) {
        words.extend([r.token(at).to_string(), r.token(at + 1).to_string()]);
        at += 2;
    }
    if !matches!(r.token(at), Token::Comma | Token::RParen) {
        return vec![];
    }
    let mut edits = Vec::new();
    if let Token::Word(w) = r.token(i + 1) {
        if w.quote_style.is_none() && w.keyword != Keyword::NoKeyword {
            edits.push(r.splice(i + 1, i + 2, vec![Piece::Text(crate::text::quoted(&w.value.to_lowercase()))]));
        }
    }
    if !words.is_empty() {
        edits.push(r.splice(end, at, vec![Piece::Text(format!("({})", words.join(", ").to_lowercase()))]));
    }
    edits
}

/// Postgres's and DuckDB's `WITH DATA` and `WITH NO DATA` behind the query of a CREATE TABLE … AS or a CREATE MATERIALIZED VIEW:
/// the statement without them, a table's query with no row of it (`(q) LIMIT 0`). A materialized view is kept as its tables
/// change, so it holds its rows either way.
fn with_data(r: &Rest) -> Vec<Splice> {
    let n = r.len();
    let none = r.is(n.wrapping_sub(2), Keyword::NO);
    let with = n.wrapping_sub(if none { 3 } else { 2 });
    if !r.named(n.wrapping_sub(1), "data") || !r.is(with, Keyword::WITH) {
        return vec![];
    }
    let table = (1..=4).any(|i| r.is(i, Keyword::TABLE));
    if !table && !(1..=4).any(|i| r.is(i, Keyword::MATERIALIZED)) {
        return vec![];
    }
    let Some(query) = r.level(0).find(|&i| r.is(i, Keyword::AS)) else { return vec![] };
    match none && table {
        true => vec![r.splice(query + 1, query + 1, vec![Piece::Text("(".into())]), r.splice(with, n, vec![Piece::Text(") LIMIT 0".into())])],
        false => vec![r.splice(with, n, vec![])],
    }
}

/// Whether the word at `i` (`columns_named`'s) starts MySQL's index: `INDEX (a)`, `KEY k (a)`, `INDEX k USING BTREE (a)`,
/// `FULLTEXT KEY k (a)`. A type's parentheses hold a number (`key varchar(10)`), but for the few that hold types or names.
fn mysql_index(r: &Rest, i: usize) -> bool {
    const HOLD: [&str; 6] = ["struct", "map", "array", "union", "geometry", "geography"];
    let n = i + 1;
    let kind = !r.is(i, Keyword::INDEX) && !r.is(i, Keyword::KEY) && (r.is(n, Keyword::INDEX) || r.is(n, Keyword::KEY));
    let listed = matches!(r.token(n + 2), Token::Word(_)) && *r.token(n + 1) == Token::LParen && !HOLD.iter().any(|t| r.named(n, t));
    kind || listed || *r.token(n) == Token::LParen || r.is(n, Keyword::USING) || r.is(n + 1, Keyword::USING)
}

/// Postgres's words about the tables that inherit from one, `ONLY t` and `ONLY (t)` wherever it reads a table, and the `*` of
/// `UPDATE t *` and `DELETE FROM t *`: no table inherits here, so each says the table itself, and the statement is read without
/// it. A statement hook (`friendly.only`); `parsed::generic` refuses a text with the first (`names_only`), which it would read
/// as a table named `only`.
pub fn only(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let t: Vec<&Token> = (0..r.len()).map(|i| r.token(i)).collect();
    let mut gone = only_tables(&t);
    let written = match word(&t, 0) {
        Keyword::UPDATE => Some(1),
        Keyword::DELETE if word(&t, 1) == Keyword::FROM => Some(2),
        _ => None,
    };
    gone.extend(written.and_then(|at| table_end(&t, at)).filter(|&end| t.get(end) == Some(&&Token::Mul)));
    let edits = gone.into_iter().map(|i| r.splice(i, i + 1, vec![])).collect();
    spliced(d, p, edits)
}

/// Whether a text's tokens (those that are no whitespace or comment) have an ONLY before a table, or a BETWEEN that an unquoted
/// SYMMETRIC or ASYMMETRIC follows, or a value that ISNULL or NOTNULL does: GenericDialect reads that word as a name (`SYMMETRIC -3`
/// is a column less 3, and `SELECT x ISNULL` is x under that name), so the fallback dialect's hook reads the BETWEEN (`friendly`'s
/// `between`) or the test (its `nulls`).
pub(crate) fn names_only(t: &[&Token]) -> bool {
    !only_tables(t).is_empty()
        || t.windows(2).any(|w| matches!(w, [Token::Word(a), Token::Word(b)] if a.keyword == Keyword::BETWEEN && b.quote_style.is_none() && matches!(b.keyword, Keyword::SYMMETRIC | Keyword::ASYMMETRIC)))
        || (1..t.len()).any(|i| tests_null(t, i))
}

/// Where ISNULL and NOTNULL test the value before them, among a text's tokens (`names_only`'s): what `friendly`'s text pass writes
/// as IS NULL and IS NOT NULL.
pub fn null_tests(t: &[&Token]) -> Vec<usize> { (1..t.len()).filter(|&i| tests_null(t, i)).collect() }

/// Whether the token at `i` is ISNULL or NOTNULL after what ends a value: neither a name (`AS isnull`, `t.isnull`, `SELECT isnull`),
/// an alias of a FROM's (`FROM t isnull`, `JOIN (SELECT …) isnull`), nor a function's (`isnull(a, b)`). They are names Postgres
/// keeps for itself, and taken here where nothing else reads them.
fn tests_null(t: &[&Token], i: usize) -> bool {
    const BEGINS: [Keyword; 47] = [
        Keyword::SELECT, Keyword::DISTINCT, Keyword::ALL, Keyword::WHERE, Keyword::AND, Keyword::OR, Keyword::NOT, Keyword::AS, Keyword::BY, Keyword::ON, Keyword::HAVING, Keyword::QUALIFY, Keyword::WHEN, Keyword::THEN,
        Keyword::ELSE, Keyword::CASE, Keyword::IN, Keyword::IS, Keyword::LIKE, Keyword::ILIKE, Keyword::BETWEEN, Keyword::SET, Keyword::RETURNING, Keyword::FROM, Keyword::JOIN, Keyword::USING, Keyword::COLUMN, Keyword::ADD,
        Keyword::RENAME, Keyword::TO, Keyword::INTO, Keyword::UPDATE, Keyword::TABLE, Keyword::EXISTS, Keyword::DROP, Keyword::ALTER, Keyword::TRUNCATE, Keyword::WITH, Keyword::RECURSIVE, Keyword::WINDOW, Keyword::FOR,
        Keyword::LATERAL, Keyword::ONLY, Keyword::LIMIT, Keyword::OFFSET, Keyword::ESCAPE, Keyword::DESCRIBE,
    ];
    let named = matches!(t[i], Token::Word(w) if w.quote_style.is_none() && (w.keyword == Keyword::NOTNULL || w.value.eq_ignore_ascii_case("isnull")));
    if !named || matches!(t.get(i + 1), Some(Token::LParen | Token::Period)) {
        return false;
    }
    let before = |at: usize| at.checked_sub(1).map_or(Keyword::NoKeyword, |b| word(t, b));
    let ends = match t[i - 1] {
        Token::Word(w) if w.quote_style.is_some() => true,
        // (a thing's kind is a column's name too, `WHERE key ISNULL`, but after the word that makes or drops one)
        Token::Word(w) if matches!(w.keyword, Keyword::VIEW | Keyword::INDEX | Keyword::SCHEMA | Keyword::SEQUENCE | Keyword::FUNCTION | Keyword::MACRO) => {
            !matches!(before(i - 1), Keyword::CREATE | Keyword::DROP | Keyword::ALTER | Keyword::REPLACE | Keyword::MATERIALIZED | Keyword::TEMPORARY | Keyword::TEMP | Keyword::UNIQUE)
        }
        Token::Word(w) if w.keyword == Keyword::EXCLUDE => i < 2 || *t[i - 2] != Token::Mul,
        Token::Word(w) => !BEGINS.contains(&w.keyword),
        Token::Number(..) => before(i - 1) != Keyword::TOP,
        Token::RParen | Token::RBracket | Token::RBrace | Token::SingleQuotedString(_) | Token::EscapedStringLiteral(_) | Token::HexStringLiteral(_) | Token::NationalStringLiteral(_) | Token::DollarQuotedString(_) | Token::Placeholder(_) => true,
        _ => false,
    };
    ends && !aliased(t, i)
}

/// Whether the name at `i` stands after an item of a FROM's list, or after DISTINCT ON's brackets: an alias, or a column.
fn aliased(t: &[&Token], i: usize) -> bool {
    let mut at = i - 1; // (where what stands before it begins: a name, a call, a query in brackets)
    if *t[at] == Token::RParen {
        let mut depth = 0usize;
        loop {
            match t[at] {
                Token::RParen => depth += 1,
                Token::LParen => depth -= 1,
                _ => {}
            }
            match (depth, at) {
                (0, _) => break,
                (_, 0) => return false,
                _ => at -= 1,
            }
        }
        match at.checked_sub(1).map(|b| t[b]) {
            Some(Token::Word(w)) if w.keyword == Keyword::ON => return at > 1 && word(t, at - 2) == Keyword::DISTINCT,
            Some(Token::Word(w)) if !matches!(w.keyword, Keyword::FROM | Keyword::JOIN | Keyword::LATERAL) => at -= 1,
            _ => {}
        }
    }
    while at > 1 && *t[at - 1] == Token::Period {
        at -= 2;
    }
    match at.checked_sub(1).map_or(Keyword::NoKeyword, |b| word(t, b)) {
        Keyword::FROM => at < 2 || word(t, at - 2) != Keyword::DISTINCT, // (`a IS DISTINCT FROM b ISNULL`)
        Keyword::JOIN | Keyword::LATERAL | Keyword::INTO | Keyword::UPDATE => true,
        _ => false,
    }
}

/// A text's tokens without its ONLYs before a table: for a text read with no hook (`parsed::query`, a session's own dialect).
pub fn without_only(toks: &mut Vec<TokenWithSpan>) {
    if !toks.iter().any(|t| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::ONLY)) {
        return;
    }
    let solid: Vec<usize> = (0..toks.len()).filter(|&i| !matches!(toks[i].token, Token::Whitespace(_))).collect();
    let gone = only_tables(&solid.iter().map(|&i| &toks[i].token).collect::<Vec<_>>());
    let mut gone = gone.into_iter().map(|i| solid[i]).peekable(); // (in order, as the tokens are)
    let mut at = 0;
    toks.retain(|_| {
        at += 1;
        gone.next_if_eq(&(at - 1)).is_none()
    });
}

/// Where Postgres's ONLYs before a table's name are, in order: the places of the tokens that say no more than the name does, each
/// ONLY's own and the brackets of `ONLY (t)`. It is one where a statement reads a table: after FROM, JOIN, USING, UPDATE and
/// MERGE INTO, or a comma of such a list. (`TRUNCATE ONLY t` and `LOCK TABLE ONLY t` sqlparser reads itself, but for the
/// brackets.) Elsewhere it is a name like another: a column's, an alias, a function's. One pass, which keeps what each open
/// bracket's list reads: a client may send a list of any length.
fn only_tables(t: &[&Token]) -> Vec<usize> {
    const OTHERS: [Keyword; 8] = [Keyword::SELECT, Keyword::WHERE, Keyword::BY, Keyword::HAVING, Keyword::WINDOW, Keyword::SET, Keyword::VALUES, Keyword::RETURNING];
    let (mut gone, mut list, mut outer) = (vec![], None, vec![]); // (what the open list reads, and those around its bracket)
    for i in 0..t.len() {
        if word(t, i) == Keyword::ONLY {
            let reads = match i.checked_sub(1).map(|b| t[b]) {
                Some(Token::Comma) => list,
                Some(_) => reads_a_table(t, i - 1),
                None => None,
            };
            let bracket = t.get(i + 1) == Some(&&Token::LParen);
            let end = table_end(t, i + 1 + usize::from(bracket));
            let next = end.and_then(|end| t.get(end)).copied();
            // (`only(a, b)`, and `ONLY f(x)` and `ONLY t *`, which Postgres refuses, stay)
            match (reads, end) {
                (Some(_), Some(end)) if bracket && next == Some(&Token::RParen) => gone.extend([i, i + 1, end]),
                (Some(true), Some(_)) if !bracket && !matches!(next, Some(Token::LParen | Token::Mul)) => gone.push(i),
                _ => {}
            }
        }
        match t[i] {
            Token::LParen => outer.push(list.take()),
            Token::RParen => list = outer.pop().flatten(),
            Token::SemiColon => (list, outer) = (None, vec![]),
            _ => match reads_a_table(t, i) {
                Some(any) => list = Some(any || list == Some(true)),
                None if OTHERS.contains(&word(t, i)) => list = None,
                None => {}
            },
        }
    }
    gone
}

/// Whether a statement reads a table after the word at `i`: Some(true) where an ONLY before it is ours to read, Some(false) where
/// sqlparser reads one itself, but for its brackets.
fn reads_a_table(t: &[&Token], i: usize) -> Option<bool> {
    let after = |k: Keyword| i > 0 && word(t, i - 1) == k;
    match word(t, i) {
        Keyword::FROM if !after(Keyword::DISTINCT) => Some(true), // (`a IS DISTINCT FROM only`: a column)
        Keyword::JOIN | Keyword::USING | Keyword::UPDATE => Some(true),
        Keyword::INTO if after(Keyword::MERGE) => Some(true),
        Keyword::TRUNCATE | Keyword::LOCK => Some(false),
        Keyword::TABLE if after(Keyword::TRUNCATE) || after(Keyword::LOCK) => Some(false),
        _ => None,
    }
}

/// Where a table's name that starts at `at` ends (`s.t`, `"T"`): None where none does, at a word Postgres keeps, one that
/// goes on with the statement (`FROM only WHERE …` reads a table named `only`).
fn table_end(t: &[&Token], at: usize) -> Option<usize> {
    const KEPT: [Keyword; 28] = [
        Keyword::AS, Keyword::CROSS, Keyword::EXCEPT, Keyword::FETCH, Keyword::FOR, Keyword::FROM, Keyword::FULL, Keyword::GROUP, Keyword::HAVING, Keyword::INNER,
        Keyword::INTERSECT, Keyword::JOIN, Keyword::LATERAL, Keyword::LEFT, Keyword::LIMIT, Keyword::NATURAL, Keyword::OFFSET, Keyword::ON, Keyword::ONLY, Keyword::ORDER,
        Keyword::RETURNING, Keyword::RIGHT, Keyword::SET, Keyword::TABLESAMPLE, Keyword::UNION, Keyword::USING, Keyword::WHERE, Keyword::WINDOW,
    ];
    let named = |i: usize| matches!(t.get(i), Some(Token::Word(_)));
    if !named(at) || KEPT.contains(&word(t, at)) {
        return None;
    }
    let mut end = at + 1;
    while t.get(end) == Some(&&Token::Period) && named(end + 1) {
        end += 2;
    }
    Some(end)
}

/// The keyword at `i`, unquoted: none for any other token.
fn word(t: &[&Token], i: usize) -> Keyword {
    match t.get(i) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.keyword,
        _ => Keyword::NoKeyword,
    }
}

/// sqlparser 0.62's `Parser::parse_prefix` reads an expression's first token as a type before anything else, for a typed
/// string (`DATE '…'`), and only when that fails takes the token's own arm: for a literal, `self.prev_token();
/// Ok(Expr::Value(self.parse_value()?))`. The try fails at once on any token but a word (`parse_data_type_helper` matches
/// `Token::Word` alone), yet builds its error first, the token's whole text in it (`expected_at`): a keyed 100-row upsert's
/// values paid 24 M of its 1,506 M instructions for it (12-15). This takes that arm first, for the literals it reads: the same
/// tree, as what may follow a prefix (`.` and `[` access, COLLATE, `::`, operators) is `parse_subexpr`'s, after the prefix
/// returns, and adjacent strings are `parse_value`'s. E'…' and U&'…', whose arms ask the dialect, stay sqlparser's. On a
/// sqlparser upgrade (`the_generic_list_is_sqlparsers_own`), compare its `parse_prefix` with this.
fn literal(parser: &mut Parser) -> Option<Result<Expr, ParserError>> { is_literal(&parser.peek_token_ref().token).then(|| parser.parse_value().map(Expr::Value)) }

/// Whether `t` is a literal by itself, as `literal` reads one.
fn is_literal(t: &Token) -> bool {
    matches!(
        t,
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::DoubleQuotedString(_)
        | Token::TripleSingleQuotedString(_)
        | Token::TripleDoubleQuotedString(_)
        | Token::DollarQuotedString(_)
        | Token::SingleQuotedByteStringLiteral(_)
        | Token::DoubleQuotedByteStringLiteral(_)
        | Token::TripleSingleQuotedByteStringLiteral(_)
        | Token::TripleDoubleQuotedByteStringLiteral(_)
        | Token::SingleQuotedRawStringLiteral(_)
        | Token::DoubleQuotedRawStringLiteral(_)
        | Token::TripleSingleQuotedRawStringLiteral(_)
        | Token::TripleDoubleQuotedRawStringLiteral(_)
        | Token::NationalStringLiteral(_)
        | Token::QuoteDelimitedStringLiteral(_)
        | Token::NationalQuoteDelimitedStringLiteral(_)
        | Token::HexStringLiteral(_)
        | Token::Placeholder(_)
    )
}

#[cfg(test)]
mod tests {
    /// `generic!` copies the methods sqlparser 0.62.0's GenericDialect answers itself: a new override in another version
    /// would fall back to the trait's default here without a word. So this build's sqlparser must be the one the list was
    /// compared with; on an upgrade, compare `impl Dialect for GenericDialect` with the list, then change the version here.
    #[test]
    fn the_generic_list_is_sqlparsers_own() {
        let lock = include_str!("../../Cargo.lock");
        let version = lock.split("[[package]]").find_map(|p| p.contains("\nname = \"sqlparser\"\n").then(|| p.lines().find_map(|l| l.strip_prefix("version = "))).flatten());
        assert_eq!(version, Some("\"0.62.0\""), "a sqlparser of another version: compare GenericDialect's methods with `generic!`");
    }

    /// A literal read before its try as a type (`literal`) reads as GenericDialect reads it, in `Generic` and the fallback
    /// alike: plain and typed literals, a literal with what may follow it (COLLATE, `[`, `::`, IS, LIKE, operators), adjacent
    /// strings, the dialect-asked E'…' and U&'…', placeholders, and texts that stop at or after a literal (the same error).
    #[test]
    fn a_literal_reads_as_generic_reads_it() {
        use super::*;
        let texts = [
            "SELECT 1, -1, 1.5, 1e3, .5, 'a', '', 'it''s', 'a' 'b', - 'a', -(-1), +2",
            "SELECT DATE '2020-01-01', TIMESTAMP '2020-01-01 00:00:00', TIMESTAMP WITH TIME ZONE '2020-01-01 00:00:00+00', TIME '01:02'",
            "SELECT INTERVAL '1' DAY, INTERVAL '1 day', INTERVAL '2' HOUR TO SECOND, BOOL 'true', xml '<a/>', CAST('1' AS INT), '1'::INT",
            "SELECT 'a' COLLATE \"C\", '{1,2}'[1], '{\"a\": 1}'::JSON, 'x' IS NULL, NOT 'a' LIKE 'b', 'a' || 'b', 1 + 2 * 3",
            "SELECT E'a\\nb', U&'d\\0061t', $$dollar$$, $tag$x$tag$, X'ff', N'nat', B'0101', 1 BETWEEN 0 AND 2",
            "SELECT $1::int, $2, ? , 1 IN (1, 2), ARRAY[1, 'a'], (1, 'a'), CASE WHEN 1 = 1 THEN 'y' ELSE 'n' END",
            "INSERT INTO t (id, v, at, tags) VALUES (1, 'a', TIMESTAMP '2020-01-01 00:00:00', '[\"x\"]'), (2, NULL, NULL, '[]') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
            "SELECT 'a",
            "SELECT 1 'a' FROM",
            "SELECT 'a' 1",
            "SELECT DATE",
            "SELECT 'a' COLLATE",
            "SELECT 1, 'a' FROM t WHERE x = 'b' AND y > 2.5 ORDER BY 1 LIMIT 10 OFFSET 2",
        ];
        // (the fallback with no hooks: this crate's tests have no registry; the program's run it with its hooks over the corpus,
        // `built_tests::dialect::the_fallback_reads_what_generic_reads_as_generic_does`)
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        for sql in texts {
            let want = Parser::parse_sql(&GenericDialect {}, sql);
            assert_eq!(Parser::parse_sql(&Generic, sql), want, "Generic reads otherwise: {sql}");
            assert_eq!(Parser::parse_sql(&fallback, sql), want, "the fallback reads otherwise: {sql}");
        }
    }

    /// `WITH [NO] DATA` behind a query that makes a table is taken off, and gives it no row; another statement's stays.
    #[test]
    fn a_table_made_with_no_data_is_made_of_no_rows() {
        use super::*;
        let read = |sql: &str| Parser::parse_sql(&Generic, sql).map(|all| all[0].to_string()).map_err(|e| e.to_string());
        for (sql, want) in [
            ("CREATE TABLE a AS SELECT x FROM t ORDER BY x LIMIT 5 WITH NO DATA", "CREATE TABLE a AS (SELECT x FROM t ORDER BY x LIMIT 5) LIMIT 0"),
            ("CREATE TEMP TABLE a (y) AS WITH q AS (SELECT 1) SELECT * FROM q UNION SELECT 2 WITH NO DATA", "CREATE TEMPORARY TABLE a AS WITH __named (y) AS ((WITH q AS (SELECT 1) SELECT * FROM q UNION SELECT 2) LIMIT 0) SELECT * FROM __named"),
            ("CREATE TABLE IF NOT EXISTS s.a (y, \"Z\") AS FROM t SELECT x, z", "CREATE TABLE IF NOT EXISTS s.a AS WITH __named (y, \"Z\") AS (FROM t SELECT x, z) SELECT * FROM __named"),
            ("CREATE TABLE a AS SELECT g, count(*) FROM t GROUP BY g WITH DATA;", "CREATE TABLE a AS SELECT g, count(*) FROM t GROUP BY g"),
            ("CREATE MATERIALIZED VIEW a AS SELECT g FROM t GROUP BY g WITH NO DATA", "CREATE MATERIALIZED VIEW a AS SELECT g FROM t GROUP BY g"),
        ] {
            assert_eq!(read(sql).as_deref(), Ok(want), "{sql}");
        }
        assert!(read("CREATE VIEW a AS SELECT g FROM t GROUP BY g WITH NO DATA").is_err());
    }

    /// A call behind a dot of a function sqlparser reads in a grammar of its own is a call, as any other name's is
    /// (`s.upper()`), and what follows it is read on.
    #[test]
    fn a_special_functions_dot_call_is_a_call() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        // (each beside the same text with a name of no grammar in the function's place)
        for (sql, name) in [
            ("SELECT s.trim(), t.s.trim('h').upper(), 'x'.trim() || s FROM t WHERE -(s).trim()::INT > 1", "trim"),
            ("SELECT s.substr(1, 2), s.lower().substr(2)[1:1], (a || 'x').substr(1, 2).upper() FROM t", "substr"),
            ("SELECT s.substring(2) AS a FROM t ORDER BY t.s.substring(1)", "substring"),
            ("SELECT x.ceil(), (x + 1).ceil(2) FROM t", "ceil"),
        ] {
            for d in [&Generic as &dyn Dialect, &fallback] {
                let read = |sql: &str| Parser::parse_sql(d, sql).map(|all| all.iter().map(|s| s.to_string()).collect::<Vec<_>>()).map_err(|e| e.to_string());
                let other = Parser::parse_sql(&GenericDialect {}, &sql.replace(name, "upper")).unwrap_or_else(|e| panic!("{sql}: {e}"));
                assert_eq!(read(sql), Ok(vec![sql.to_string()]), "{sql}");
                assert_eq!(Parser::parse_sql(d, &sql.replace(name, "upper")), Ok(other), "{sql}");
            }
        }
        assert!(Parser::parse_sql(&Generic, "SELECT s.trim (1").is_err());
    }

    /// The clause after a select list with no FROM is one, in the front's parse and the fallback alike; a last item named with
    /// the clause's word alone keeps its name.
    #[test]
    fn a_clause_after_a_select_list_is_no_items_name() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        for (sql, reads) in [
            ("INSERT INTO k SELECT 1, 'x' ON CONFLICT (id) DO NOTHING", "INSERT INTO k SELECT 1, 'x' ON CONFLICT(id) DO NOTHING"),
            ("INSERT INTO k SELECT 1 UNION ALL SELECT 2 ON CONFLICT DO NOTHING", "INSERT INTO k SELECT 1 UNION ALL SELECT 2 ON CONFLICT DO NOTHING"),
            ("SELECT f(1) FOR UPDATE", "SELECT f(1) FOR UPDATE"),
            ("SELECT 1 window, 2 AS on, 3 for FROM t", "SELECT 1 AS window, 2 AS on, 3 AS for FROM t"),
        ] {
            for d in [&Generic as &dyn Dialect, &fallback] {
                let read: Vec<String> = Parser::parse_sql(d, sql).unwrap_or_else(|e| panic!("{sql}: {e}")).iter().map(|s| s.to_string()).collect();
                assert_eq!(read, [reads], "{sql}");
            }
        }
    }

    /// A column named as MySQL's INDEX, KEY, FULLTEXT or SPATIAL is the column Postgres reads, wherever one starts, in the
    /// front's parse and the fallback alike; MySQL's own forms stay the indexes GenericDialect reads.
    #[test]
    fn a_column_named_index_or_key_is_a_column() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        let both = |sql: &str| {
            let read = Parser::parse_sql(&Generic, sql);
            assert_eq!(read, Parser::parse_sql(&fallback, sql), "{sql}");
            read.unwrap_or_else(|e| panic!("{sql}: {e}")).iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")
        };
        for (sql, reads) in [
            ("CREATE TABLE t (index int, key text)", r#"CREATE TABLE t ("index" INT, "key" TEXT)"#),
            // (each of these parsed, and made the table without the column)
            ("create table t (key varchar(10))", r#"CREATE TABLE t ("key" VARCHAR(10))"#),
            ("CREATE TABLE t (a int, INDEX numeric(10,2), b int)", r#"CREATE TABLE t (a INT, "index" NUMERIC(10,2), b INT)"#),
            ("CREATE TABLE t (fulltext varchar(5), spatial char(1))", r#"CREATE TABLE t ("fulltext" VARCHAR(5), "spatial" CHAR(1))"#),
            ("CREATE TEMP TABLE IF NOT EXISTS s.t (Key text NOT NULL PRIMARY KEY, a int[] DEFAULT ARRAY[1, 2])", r#"CREATE TEMPORARY TABLE IF NOT EXISTS s.t ("key" TEXT NOT NULL PRIMARY KEY, a INT[] DEFAULT ARRAY[1, 2])"#),
            ("CREATE TABLE t (index geometry(Point, 4326), key time(3))", r#"CREATE TABLE t ("index" geometry(Point, 4326), "key" TIME(3))"#),
            ("SELECT 1; CREATE TABLE t (key text); SELECT 2", r#"SELECT 1; CREATE TABLE t ("key" TEXT); SELECT 2"#),
            ("ALTER TABLE t ADD index int, ADD key varchar(10)", r#"ALTER TABLE t ADD "index" INT, ADD "key" VARCHAR(10)"#),
            ("ALTER TABLE IF EXISTS ONLY s.t DROP index", r#"ALTER TABLE IF EXISTS ONLY s.t DROP "index""#),
            ("ALTER TABLE t DROP key CASCADE", r#"ALTER TABLE t DROP "key" CASCADE"#),
            ("alter table t rename constraint a to \"B c\"", r#"ALTER TABLE t RENAME CONSTRAINT a TO "B c""#),
            ("SELECT 1; ALTER TABLE IF EXISTS s.t RENAME CONSTRAINT a TO b ; SELECT 2", "SELECT 1; ALTER TABLE IF EXISTS s.t RENAME CONSTRAINT a TO b; SELECT 2"),
        ] {
            assert_eq!(both(sql), reads, "{sql}");
        }
        for sql in [
            "CREATE TABLE t (a int, INDEX (a), KEY k (a), INDEX k USING BTREE (a), INDEX USING BTREE (a), KEY k (a(10), b))",
            "CREATE TABLE t (a text, FULLTEXT (a), FULLTEXT k (a), FULLTEXT KEY k (a), SPATIAL INDEX (a))",
            "CREATE TABLE t (a int, \"index\" int, key_id int, PRIMARY KEY (a))",
            "CREATE TABLE t AS SELECT f(key, index) FROM (SELECT 1 AS key, 2 AS index)",
            "ALTER TABLE t ADD INDEX k (a), ADD KEY (a), DROP INDEX k, ADD PRIMARY KEY (a)",
            "ALTER TABLE t RENAME constraint TO b",
        ] {
            let want = Parser::parse_sql(&GenericDialect {}, sql);
            assert_eq!(Parser::parse_sql(&Generic, sql), want, "{sql}");
            assert_eq!(Parser::parse_sql(&fallback, sql), want, "{sql}");
        }
    }

    /// A column named as a word that sqlparser keeps for a form of its own is a column wherever the form doesn't begin, in both dialects;
    /// the forms are as GenericDialect reads them.
    #[test]
    fn a_column_named_as_a_forms_word_is_a_column() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        let both = |sql: &str| {
            let read = Parser::parse_sql(&Generic, sql);
            assert_eq!(read, Parser::parse_sql(&fallback, sql), "{sql}");
            read.unwrap_or_else(|e| panic!("{sql}: {e}")).iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")
        };
        for word in ["interval", "trim", "exists", "struct"] {
            for sql in [
                "SELECT § FROM t",
                "SELECT §, a FROM day",
                "SELECT max(§), f(§, 1), (§), [§], §::TEXT FROM t",
                "SELECT § AS day FROM t ORDER BY § DESC, §",
                "SELECT CASE § WHEN § THEN § ELSE § END FROM t",
                "SELECT a FROM t JOIN day ON a = § WHERE § = 'x' AND § IS NULL OR § IN (1) AND § LIKE 'a' OR § BETWEEN § AND §",
                "SELECT § || 'x', § + 1, 1 - §, § * 2, § <> 3 FROM t GROUP BY § HAVING § > 1",
                "SELECT row_number() OVER (PARTITION BY § ORDER BY §) FROM t",
                "UPDATE t SET a = § WHERE § = 1",
            ] {
                assert_eq!(both(&sql.replace('§', word)), sql.replace('§', &format!("\"{word}\"")), "{sql}: {word}");
            }
        }
        for (sql, reads) in [
            ("SELECT Interval - 1, interval - (a + b), interval - a - b FROM t", r#"SELECT "interval" - 1, "interval" - (a + b), "interval" - a - b FROM t"#),
            ("SELECT a.x FROM a JOIN b ON a.x = interval JOIN day ON true", r#"SELECT a.x FROM a JOIN b ON a.x = "interval" JOIN day ON true"#),
            ("SELECT interval['a'], struct.a FROM t", r#"SELECT "interval"['a'], "struct".a FROM t"#),
            ("SELECT interval /* the step */ , 1", r#"SELECT "interval", 1"#),
            ("SELECT t.Interval - 1, t.exists = 'a' FROM t", "SELECT t.Interval - 1, t.exists = 'a' FROM t"),
        ] {
            assert_eq!(both(sql), reads, "{sql}");
        }
        for sql in [
            "SELECT INTERVAL '1 day', INTERVAL 1 DAY, INTERVAL (a) DAY, INTERVAL a DAY, INTERVAL a.b DAY, INTERVAL f(a, (b)) HOUR, INTERVAL E'1 day', INTERVAL $1 DAY",
            "SELECT INTERVAL -1 DAY, INTERVAL -'1' DAY, INTERVAL - (a) DAY, INTERVAL CASE WHEN a THEN 1 END DAY, INTERVAL '1-2' YEAR TO MONTH",
            "SELECT trim(a), trim(BOTH 'x' FROM a), struct(1, 2), struct<a int>(1) FROM t WHERE EXISTS (SELECT 1) AND NOT EXISTS (SELECT 1)",
            r#"SELECT "interval", t.interval, a AS interval, a::interval FROM t"#,
        ] {
            let want = Parser::parse_sql(&GenericDialect {}, sql);
            assert!(want.is_ok(), "{sql}");
            assert_eq!(Parser::parse_sql(&Generic, sql), want, "{sql}");
            assert_eq!(Parser::parse_sql(&fallback, sql), want, "{sql}");
        }
    }

    /// ON after a select item starts the INSERT's ON CONFLICT, in both dialects; a quoted `"on"`, or one after AS, is a name.
    #[test]
    fn on_after_a_select_item_is_no_name_of_it() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        for d in [&Generic as &dyn Dialect, &fallback] {
            for sql in [
                "INSERT INTO t (id) SELECT unnest($1) ON CONFLICT DO NOTHING",
                "INSERT INTO t (id, v) SELECT 1, 'a' ON CONFLICT (id) DO UPDATE SET v = excluded.v",
                "INSERT INTO t SELECT 1 AS id, 'a' \"on\", 2 AS on ON CONFLICT DO NOTHING",
            ] {
                let printed = sql.replace("'a' \"on\"", "'a' AS \"on\"").replace("CONFLICT (", "CONFLICT(");
                assert_eq!(Parser::parse_sql(d, sql).map(|s| s[0].to_string()).as_deref(), Ok(printed.as_str()));
            }
            assert!(Parser::parse_sql(d, "SELECT 1 on").is_err());
        }
    }

    /// A column named `sort`, `view` or `cluster` is one wherever it stands in a SELECT list, in both dialects; a list may still end in
    /// a comma, and a clause that starts with the word stays the clause.
    #[test]
    fn a_word_past_a_comma_is_an_item() {
        use super::*;
        let fallback = Fallback { hooks: vec![], used: RefCell::new(vec![]) };
        for d in [&Generic as &dyn Dialect, &fallback] {
            let read = |sql: &str| Parser::parse_sql(d, sql).map(|s| s[0].to_string());
            for word in ["sort", "view", "top", "cluster", "distribute", "exclude", "explain", "minus", "values", "on", "Sort"] {
                for sql in [format!("SELECT id, {word} FROM t"), format!("SELECT id, {word}, x FROM t"), format!("SELECT * FROM (SELECT id, {word}) AS q"), format!("SELECT id, {word} + 1 AS n, {word} AS m FROM t ORDER BY id, {word}")] {
                    assert_eq!(read(&sql).as_deref(), Ok(sql.as_str()));
                }
            }
            assert_eq!(read("SELECT id, FROM t").as_deref(), Ok("SELECT id FROM t"));
            assert_eq!(read("SELECT a, b, EXCEPT SELECT 1, 2").as_deref(), Ok("SELECT a, b EXCEPT SELECT 1, 2"));
            assert_eq!(read("SELECT a, MINUS SELECT b").as_deref(), Ok("SELECT a MINUS SELECT b"));
            assert_eq!(read("SELECT * EXCLUDE (a), b FROM t").as_deref(), Ok("SELECT * EXCLUDE (a), b FROM t"));
            assert_eq!(read("SELECT a FROM t SORT BY a").as_deref(), Ok("SELECT a FROM t SORT BY a"));
            for sql in ["SELECT a, WHERE", "SELECT id, group FROM t", "SELECT id sort FROM t"] {
                assert!(read(sql).is_err(), "{sql}");
            }
        }
    }

    /// Postgres's `ONLY t` and `t *` read as the table wherever a statement reads one (`only`), and the front's parse refuses each
    /// text, rather than read a table named `only`. Where the word is a name, or where Postgres takes no ONLY, a text reads as
    /// GenericDialect reads it.
    #[test]
    fn only_before_a_table_is_the_table() {
        use super::*;
        let hook = Parse { claims: "only", reads: &[], hook: Hook::Statement(only) };
        let read = |sql: &str| Parser::parse_sql(&Fallback { hooks: vec![("only", hook)], used: RefCell::new(vec![]) }, sql);
        let generic = |sql: &str| Parser::parse_sql(&GenericDialect {}, sql);
        for (sql, says) in [
            ("SELECT * FROM ONLY t", "SELECT * FROM t"),
            ("select a.x from only s.t a, only (\"U\") as b left join only c on a.x = c.x", "select a.x from s.t a, \"U\" as b left join c on a.x = c.x"),
            ("SELECT * FROM a JOIN b ON f(a.x, b.x) = 1, ONLY /* its rows */ c", "SELECT * FROM a JOIN b ON f(a.x, b.x) = 1, c"),
            ("SELECT (SELECT max(x) FROM ONLY (t)) FROM u; DELETE FROM ONLY (t); SELECT 1", "SELECT (SELECT max(x) FROM t) FROM u; DELETE FROM t; SELECT 1"),
            ("CREATE VIEW v AS SELECT * FROM ONLY t WHERE a IS DISTINCT FROM 1", "CREATE VIEW v AS SELECT * FROM t WHERE a IS DISTINCT FROM 1"),
            ("INSERT INTO t SELECT * FROM ONLY settings", "INSERT INTO t SELECT * FROM settings"),
            ("UPDATE ONLY t SET v = 1", "UPDATE t SET v = 1"),
            ("UPDATE ONLY (t) AS a SET v = s.v FROM x, ONLY s WHERE a.id = s.id", "UPDATE t AS a SET v = s.v FROM x, s WHERE a.id = s.id"),
            ("DELETE FROM ONLY t USING ONLY s WHERE t.id = s.id", "DELETE FROM t USING s WHERE t.id = s.id"),
            ("MERGE INTO ONLY t USING ONLY s ON t.id = s.id WHEN MATCHED THEN DELETE", "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"),
            ("TRUNCATE ONLY (a), b, ONLY (s.c)", "TRUNCATE a, b, s.c"),
            ("LOCK TABLE a, ONLY (s.b) IN ACCESS SHARE MODE", "LOCK TABLE a, s.b IN ACCESS SHARE MODE"),
            ("UPDATE t * SET v = 1", "UPDATE t SET v = 1"),
            ("DELETE FROM s.t * AS a WHERE a.v = 1", "DELETE FROM s.t AS a WHERE a.v = 1"),
            ("DELETE FROM t *", "DELETE FROM t"),
        ] {
            assert!(generic(says).is_ok(), "{says}");
            assert_eq!(read(sql), generic(says), "{sql}");
            assert!(crate::parsed::refuses(sql), "the front's parse reads no table named only: {sql}");
        }
        for sql in [
            "SELECT only, a, only b, only (a), a IS DISTINCT FROM only c FROM t ORDER BY a, only",
            "SELECT * FROM only",
            "SELECT * FROM only WHERE x = 1",
            "SELECT * FROM only AS o JOIN u ON o.a = u.a",
            "SELECT * FROM \"only\" t, a.only u",
            "SELECT * FROM t FETCH FIRST 5 ROWS ONLY",
            "UPDATE only SET v = 1, only = 2",
            "CREATE TABLE only (a INT)",
            "TRUNCATE ONLY t, ONLY s.u",
            "LOCK TABLE t, ONLY s.u",
            "ALTER TABLE ONLY t DROP COLUMN a",
            // (refused in Postgres, and by generic)
            "INSERT INTO ONLY t VALUES (1)",
            "SELECT * FROM ONLY generate_series(1, 3)",
            "UPDATE ONLY t * SET v = 1",
        ] {
            assert_eq!(read(sql), generic(sql), "{sql}");
            assert_eq!(crate::parsed::refuses(sql), generic(sql).is_err(), "{sql}");
        }
        // (a function's body, read with no hook, had a table named `only` for each)
        assert_eq!(crate::parsed::query("SELECT x FROM ONLY t a, only (s.u) /* all */ WHERE a.y > 0"), crate::parsed::query("SELECT x FROM t a, s.u WHERE a.y > 0"));
        assert_eq!(crate::parsed::query("SELECT only, a FROM only").unwrap().to_string(), "SELECT only, a FROM only");
        // (a list of any length is looked at once: from each of its commas back to the clause, each took 60 billion steps)
        for (sql, n) in [("only a, ".repeat(200_000), 0), (format!("FROM {}", "only a, ".repeat(200_000)), 200_000)] {
            let toks = Tokenizer::new(&GenericDialect {}, &sql).tokenize().unwrap();
            let solid: Vec<&Token> = toks.iter().filter(|t| !matches!(t, Token::Whitespace(_))).collect();
            assert_eq!(only_tables(&solid).len(), n);
        }
    }
}
