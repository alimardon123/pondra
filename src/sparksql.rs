//! Spark SQL where PySpark code sends it (H8, round 31), a language of the registry's (`LANGUAGE`). A session's statements
//! in it (`SET language = 'spark'`), and `spark_sql('…')` in a FROM, are read with Spark's grammar and turned into Pondra's
//! SQL as they come in (`statement::in_language`, `languages::inline`), so what is built on them (a frame's steps, a join, a view)
//! is Pondra's SQL as everywhere else, and one text answers the same either way. What it turns: `"text"` (a string in
//! Spark), `a / b` (always fractional, `spark_divide`), `a DIV b`, `<=>`, `!`, `RLIKE`, `LATERAL VIEW [OUTER] explode(…)` and
//! `posexplode(…)`, those and `stack(n, …)` in a select's list, `range(…)` in a FROM (its column `id`, `RANGE` too), and the
//! functions both have with Spark's answers (`floor` a BIGINT, `substring`, `round`, …): Spark's
//! own, registered in every session as `spark_floor`, … (`SPARK`), so DataFusion's answers never change outside it
//! (invariant 190). A cast to an integer cuts its fraction toward zero, as Spark does (`pondra_truncate`: Pondra's own
//! casts round it), and so does a cast written as its type's name (`int(x)`, `float(x)`: `CASTS`). Backticks are names in
//! Pondra's SQL too.
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, CastKind, DataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, SetExpr, TableFactor, UnaryOperator, VisitorMut};
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect, SparkSqlDialect};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Tokenizer;
use std::collections::HashMap;
use std::ops::ControlFlow;

mod arrays;
mod bitmaps;
mod csv;
mod dates;
mod functions;
mod generate;
mod aes;
mod hash;
mod intervals;
mod json;
mod raise;
mod sentences;
mod moments;
mod numformat;
mod round;
mod rules;
mod sums;
mod text;
mod timewindows;
mod xpath;
mod xml;
mod zones;
pub use functions::{spark_functions, SPARK};

/// Spark SQL, as a language of the registry's (`languages.rs`): its text read with Spark's grammar and turned into
/// Pondra's statements, `spark_sql('…')` its table function in a FROM, and `spark_expr('…')` its expression function (an
/// expression where Pondra's statement has one: pondra.spark's `F.expr`, `selectExpr` and `filter` text). `databricks`
/// names it too, as DataFusion's dialect setting does.
pub static LANGUAGE: crate::languages::Language = crate::languages::Language { name: "spark", names: &["databricks", "sparksql"], parse: statements, settled: Some(statements_set), inline: Some("spark_sql"), expr: Some("spark_expr"), about: "Spark SQL", type_name: Some(functions::spark_type) };

/// `spark_sql_text(text[, zone[, policy]])`: Spark SQL's statements as Pondra's SQL text, read as a Spark session reads them
/// (`statement::in_language_at`: Pondra's own statements as written), in the session's time zone and map key policy where
/// they are given (NULL for one not given: `statements_set`).
/// pondra.spark's `spark.sql` runs a statement that isn't a query (INSERT, CREATE TABLE … AS, UPDATE, MERGE) as this text,
/// so a write reads text, parts and fields in the zone as its queries do (12-04 audit H3).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkSqlText {
    signature: datafusion::logical_expr::Signature,
}

impl SparkSqlText {
    pub(crate) fn new() -> Self {
        use datafusion::arrow::datatypes::DataType::Utf8;
        use datafusion::logical_expr::{Signature, Volatility};
        let exact = |n: usize| datafusion::logical_expr::TypeSignature::Exact(vec![Utf8; n]);
        SparkSqlText { signature: Signature::one_of(vec![exact(1), exact(2), exact(3)], Volatility::Immutable) }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for SparkSqlText {
    fn name(&self) -> &str {
        "spark_sql_text"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[datafusion::arrow::datatypes::DataType]) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }
    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, StringArray};
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<datafusion::common::Result<Vec<_>>>()?;
        let (texts, settings) = (arrays[0].as_string::<i32>(), arrays[1..].iter().map(|a| a.as_string::<i32>()).collect::<Vec<_>>());
        let mut out = Vec::with_capacity(n);
        for r in 0..n {
            if texts.is_null(r) {
                out.push(None);
                continue;
            }
            let (text, settings) = (texts.value(r), settings.iter().map(|a| a.is_valid(r).then(|| a.value(r))).collect::<Vec<_>>());
            if let Some(Some(z)) = settings.first() {
                zones::zone(z).map_err(|why| crate::codes::for_datafusion(crate::codes::coded("22023", format!("spark_sql_text: {why}"))))?;
            }
            let read = crate::statement::in_language_at(LANGUAGE.name, text, &settings).map_err(crate::codes::for_datafusion)?;
            out.push(Some(read.unwrap_or_else(|| text.to_string())));
        }
        Ok(datafusion::logical_expr::ColumnarValue::Array(std::sync::Arc::new(StringArray::from(out))))
    }
}

/// The front's look of this module (`passes.rs`): `spark_sql` or `spark_expr` in the text means its tree pass may have a
/// query or an expression to inline.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "sparksql.calls", order: 5, words: vec![], marks: vec![&["spark_sql"], &["spark_expr"]], literals: true, run: crate::passes::Run::Wants(crate::languages::calls) }
}

/// The front's tree pass of this module (`front::Trees`), first: each `spark_sql('…')` in a FROM as its query in Pondra's
/// SQL (`languages::inline_tree`), so every pass after it reads Pondra's SQL. It was a text pass that printed the
/// statement; on the tree, nothing before the front's own print rewrites the text (step 8).
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "sparksql.inline", order: 5, looks: &["sparksql.calls"], run: tree } }

/// The look for `spark_schema_of_xml(…)` or `spark_schema_of_csv(…)` in a text, which `schemas_tree_pass` writes as its schema.
pub(crate) fn schemas_pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "sparksql.schemas", order: 6, words: vec![], marks: vec![&["spark_schema_of_xml"], &["spark_schema_of_csv"]], literals: true, run: crate::passes::Run::Wants(|t| t.to_ascii_lowercase().contains("spark_schema_of_")) }
}

/// The front's tree pass that writes `spark_schema_of_xml` (or `_csv`) of a literal as its answer (`xml::fold`), after Spark
/// SQL is inlined (whose `schema_of_xml` is it) and before the query is planned: `from_xml`'s schema is then a literal, as Spark's.
pub(crate) fn schemas_tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "sparksql.schemas", order: 6, looks: &["sparksql.schemas"], run: schemas_tree } }

fn schemas_tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move { xml::fold(stmts) })
}

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let done = crate::languages::inline_tree(stmts)?;
        if done {
            facts.expand(); // (the query it put in may name views and macros, which the expander's pass then expands)
        }
        Ok(done)
    })
}

/// Spark SQL's statements as Pondra's: each read with Spark's grammar, and what Spark means by it turned into Pondra's SQL.
pub fn statements(text: &str) -> Result<Vec<ast::Statement>> {
    turned(text, None, false)
}

/// Spark SQL's statements as Pondra's, in the session's settings (`Language::settled`), each NULL where it isn't given: its
/// time zone (pondra.spark's `spark.sql`, `F.expr` and a filter's text send it where it isn't UTC: `spark_sql('…',
/// 'America/Los_Angeles')`; text and parts are read in it, and an instant's fields, format and date are its wall-clock
/// time there, as F's functions read them: `zones::before`), then its map key policy, `spark.sql.mapKeyDedupPolicy`: `EXCEPTION`, Spark's default, where
/// a map given a key twice raises, or `LAST_WIN`, where it keeps the key's first place and its last value (pondra.spark
/// sends it where its session set it: `spark_sql('…', NULL, 'LAST_WIN')`; `MAP_BUILDERS`).
pub fn statements_set(text: &str, settings: &[Option<&str>]) -> Result<Vec<ast::Statement>> {
    let (zone, policy) = match settings {
        [] => (None, None),
        [zone] => (*zone, None),
        [zone, policy] => (*zone, *policy),
        _ => bail!(crate::codes::coded("42883", "Spark SQL takes its text, then the session's time zone and map key policy: spark_sql('…', 'UTC', 'LAST_WIN')")),
    };
    if let Some(z) = zone {
        zones::zone(z).map_err(|why| crate::codes::coded("22023", format!("Spark SQL: {why}")))?;
    }
    let last_win = match policy.map(str::to_ascii_uppercase).as_deref() {
        None | Some("EXCEPTION") => false,
        Some("LAST_WIN") => true,
        Some(_) => bail!(crate::codes::coded("22023", format!("Spark SQL: the map key policy is EXCEPTION or LAST_WIN, not {}", policy.unwrap_or_default()))),
    };
    turned(text, zone, last_win)
}

fn turned(text: &str, zone: Option<&str>, last_win: bool) -> Result<Vec<ast::Statement>> {
    let mut stmts = crate::parsed::settled(parsed(&raw_strings(text)).context("Spark SQL")?)?;
    crate::grouping::spark(&mut stmts);
    if let Some(ast::Statement::Delete(d)) = stmts.iter().find(|s| matches!(s, ast::Statement::Delete(d) if !d.tables.is_empty())) {
        // (Spark's DELETE takes one table; `DELETE t FROM t JOIN …` is MySQL's, which Pondra's SQL refuses too: `dialect_stmts`)
        bail!(crate::codes::coded("42601", format!("DELETE {} FROM … is MySQL's and SQL Server's: Spark's DELETE is DELETE FROM t WHERE …", d.tables[0])));
    }
    let mut t = Turn { names: &spark_functions().names, zone, last_win, as_written: 0 };
    if let ControlFlow::Break(e) = crate::walk::visit_mut(&mut stmts, &mut t) {
        return Err(e);
    }
    for s in stmts.iter_mut() {
        // (what a write gives a TIMESTAMP column, read in the zone too, UTC's where none is given: 12-05 audit H3, 12-09 H2)
        zones::written(s, zone.unwrap_or("UTC"))?;
    }
    crate::grouping::spelled(&mut stmts);
    Ok(stmts)
}

/// `text` read by Spark's grammar. (Its `TABLE t` is a query as Pondra's is, `whole_table`: the parser takes the two words after
/// the name away, `TABLE t LIMIT 5`'s too.)
fn parsed(text: &str) -> std::result::Result<Vec<ast::Statement>, ParserError> {
    crate::parsed::whole(match crate::text::contains_ci(text, "table") {
        true => Parser::new(&Spark).with_tokens_with_locations(crate::whole_table::written(Tokenizer::new(&Spark, text).tokenize_with_location()?)),
        false => Parser::new(&Spark).try_with_sql(text)?,
    })
}

/// Spark's raw strings, `r'…'` and `r"…"` (no escapes: `r'\d'` is `\d`), written as ordinary strings that read back the same
/// text (each backslash doubled, a quote in one a `\'`), since the dialect reads escapes only. Only where `r` starts a token,
/// and not inside another string, a quoted name or a comment, which are copied as they are.
fn raw_strings(text: &str) -> std::borrow::Cow<'_, str> {
    if !["r'", "r\"", "R'", "R\""].iter().any(|r| text.contains(r)) {
        return text.into(); // (none here: the text as it is)
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let starts = i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
        if matches!(c, 'r' | 'R') && starts && matches!(chars.get(i + 1), Some('\'' | '"')) {
            if let Some(len) = chars[i + 2..].iter().position(|&x| x == chars[i + 1]) {
                out.push('\'');
                for &x in &chars[i + 2..i + 2 + len] {
                    match x {
                        '\\' => out.push_str("\\\\"),
                        '\'' => out.push_str("\\'"),
                        x => out.push(x),
                    }
                }
                out.push('\'');
                i += len + 3;
                continue;
            }
        }
        let end = match (c, chars.get(i + 1)) {
            ('\'' | '"' | '`', _) => quoted_end(&chars, i),
            ('-', Some('-')) => chars[i..].iter().position(|&x| x == '\n').map_or(chars.len(), |p| i + p),
            ('/', Some('*')) => comment_end(&chars, i),
            _ => i + 1,
        };
        out.extend(&chars[i..end]);
        i = end;
    }
    out.into()
}

/// The end of the quoted text that starts at `from`: a string, where a backslash takes the character after it, or a name in
/// backticks, where it doesn't.
fn quoted_end(chars: &[char], from: usize) -> usize {
    let quote = chars[from];
    let mut j = from + 1;
    while j < chars.len() {
        if chars[j] == '\\' && quote != '`' {
            j += 2;
            continue;
        }
        j += 1;
        if chars[j - 1] == quote {
            break;
        }
    }
    j.min(chars.len())
}

/// The end of the block comment that starts at `from` (Spark's comments nest, as sqlparser's Spark reads them).
fn comment_end(chars: &[char], from: usize) -> usize {
    let (mut depth, mut j) = (0, from);
    while j < chars.len() {
        if chars[j..].starts_with(&['/', '*']) {
            depth += 1;
            j += 2;
        } else if chars[j..].starts_with(&['*', '/']) {
            depth -= 1;
            j += 2;
            if depth == 0 {
                break;
            }
        } else {
            j += 1;
        }
    }
    j.min(chars.len())
}

/// Spark's grammar, as sqlparser's `SparkSqlDialect` reads it, with its strings as Spark reads them (its
/// `unescapeSQLString`): a backslash takes the character after it (`'\\d'` is `\d`, `'it\'s'`, `'\n'` a new line), but
/// `\%` and `\_` keep theirs, for LIKE. Printed as Pondra's SQL, whose strings take a backslash as it is, the text holds.
#[derive(Debug)]
struct Spark;

/// The precedence of Spark's shifts (`<<`, `>>`, `>>>`): above `&` (23) and below `+` and `-` (30).
const SHIFT: u8 = 25;

impl Dialect for Spark {
    fn dialect(&self) -> std::any::TypeId { SparkSqlDialect.dialect() } // (Spark's, wherever sqlparser asks which grammar)
    fn supports_string_literal_backslash_escape(&self) -> bool { true }
    fn ignores_wildcard_escapes(&self) -> bool { true }
    fn is_delimited_identifier_start(&self, ch: char) -> bool { SparkSqlDialect.is_delimited_identifier_start(ch) }
    fn is_identifier_start(&self, ch: char) -> bool { SparkSqlDialect.is_identifier_start(ch) }
    fn is_identifier_part(&self, ch: char) -> bool { SparkSqlDialect.is_identifier_part(ch) }
    fn supports_filter_during_aggregation(&self) -> bool { SparkSqlDialect.supports_filter_during_aggregation() }
    fn supports_group_by_expr(&self) -> bool { SparkSqlDialect.supports_group_by_expr() }
    fn supports_group_by_with_modifier(&self) -> bool { SparkSqlDialect.supports_group_by_with_modifier() }
    fn supports_lambda_functions(&self) -> bool { SparkSqlDialect.supports_lambda_functions() }
    fn supports_select_wildcard_except(&self) -> bool { SparkSqlDialect.supports_select_wildcard_except() }
    fn supports_struct_literal(&self) -> bool { SparkSqlDialect.supports_struct_literal() }
    fn supports_nested_comments(&self) -> bool { SparkSqlDialect.supports_nested_comments() }
    fn supports_create_table_using(&self) -> bool { SparkSqlDialect.supports_create_table_using() }
    fn supports_long_type_as_bigint(&self) -> bool { SparkSqlDialect.supports_long_type_as_bigint() }
    fn supports_values_as_table_factor(&self) -> bool { SparkSqlDialect.supports_values_as_table_factor() }
    /// Spark's interval literal takes its units in its text, or a unit after it (`interval '1 months'`), so the unit is optional.
    fn require_interval_qualifier(&self) -> bool { false }
    fn supports_bang_not_operator(&self) -> bool { SparkSqlDialect.supports_bang_not_operator() }
    fn supports_select_item_multi_column_alias(&self) -> bool { SparkSqlDialect.supports_select_item_multi_column_alias() }
    fn supports_cte_without_as(&self) -> bool { SparkSqlDialect.supports_cte_without_as() }
    fn supports_map_literal_with_angle_brackets(&self) -> bool { SparkSqlDialect.supports_map_literal_with_angle_brackets() }
    /// Spark's shifts are sqlparser's `<<` and `>>` (`turn` writes them as Spark's functions).
    fn supports_bitwise_shift_operators(&self) -> bool { true }
    /// Spark's shifts bind looser than `+` and `-`, and tighter than `&` and the comparisons: `SHIFT`.
    fn get_next_precedence(&self, parser: &Parser) -> Option<std::result::Result<u8, datafusion::sql::sqlparser::parser::ParserError>> {
        use datafusion::sql::sqlparser::tokenizer::Token;
        matches!(parser.peek_token_ref().token, Token::ShiftLeft | Token::ShiftRight).then_some(Ok(SHIFT))
    }
    /// Spark's exists(array, x -> …), a function where SQL's `EXISTS` takes a query (`exists` is `rules::HIGHER`'s).
    fn parse_prefix(&self, parser: &mut Parser) -> Option<std::result::Result<Expr, datafusion::sql::sqlparser::parser::ParserError>> {
        use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
        let word = |n: usize, k: Keyword| matches!(&parser.peek_nth_token_ref(n).token, Token::Word(w) if w.keyword == k);
        // (Spark's `X '1010'`, a space or none: the hex literal `X'1010'` where the text is hex digits; `x` alone stays a name)
        let hex = match (&parser.peek_nth_token_ref(0).token, &parser.peek_nth_token_ref(1).token) {
            (Token::Word(w), Token::SingleQuotedString(s)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("x") && s.chars().all(|c| c.is_ascii_hexdigit()) => Some(s.clone()),
            _ => None,
        };
        if let Some(s) = hex {
            parser.next_token();
            parser.next_token();
            return Some(Ok(Expr::Value(ast::Value::HexStringLiteral(s).with_empty_span())));
        }
        // (Spark's number suffixes, where the letters touch the number: `0.5d` is a DOUBLE, `1Y` a TINYINT; a minus written
        // before one is the negative number's, `-128Y` TINYINT -128, where a minus over a cast written out, `-CAST(128 AS
        // TINYINT)`, overflows first, as Spark's ANSI cast does: 12-09 audit L7)
        let minus = parser.peek_nth_token_ref(0).token == datafusion::sql::sqlparser::tokenizer::Token::Minus;
        if let Some(cast) = number_suffix(parser, usize::from(minus), minus) {
            for _ in 0..2 + usize::from(minus) {
                parser.next_token();
            }
            return Some(crate::parsed::expression(&cast));
        }
        // (Spark's `trim(BOTH FROM s)`, the spaces trimmed: sqlparser wants the characters to trim after the side, so the
        // space is written out, `TRIM(BOTH ' ' FROM s)`, which Pondra's SQL reads back)
        let side = [(Keyword::BOTH, ast::TrimWhereField::Both), (Keyword::LEADING, ast::TrimWhereField::Leading), (Keyword::TRAILING, ast::TrimWhereField::Trailing)]
            .into_iter()
            .find(|(k, _)| word(2, *k))
            .map(|(_, side)| side);
        if let (true, Some(side)) = (word(0, Keyword::TRIM) && parser.peek_nth_token_ref(1).token == Token::LParen && word(3, Keyword::FROM), side) {
            for _ in 0..4 {
                parser.next_token();
            }
            let from = match parser.parse_expr() {
                Ok(from) => from,
                Err(err) => return Some(Err(err)),
            };
            if let Err(err) = parser.expect_token(&Token::RParen) {
                return Some(Err(err));
            }
            let space = Expr::Value(ast::Value::SingleQuotedString(" ".into()).with_empty_span());
            return Some(Ok(Expr::Trim { expr: Box::new(from), trim_where: Some(side), trim_what: Some(Box::new(space)), trim_characters: None }));
        }
        // (Spark's `interval 5 days 3 hours 7 minutes`: two or more number-unit pairs, read as one interval of their text)
        if word(0, Keyword::INTERVAL) {
            let mut pairs: Vec<String> = vec![];
            loop {
                let (at, next) = (1 + 2 * pairs.len(), 2 + 2 * pairs.len());
                let pair = match (&parser.peek_nth_token_ref(at).token, &parser.peek_nth_token_ref(next).token) {
                    (Token::Number(n, false), Token::Word(u)) if interval_unit(&u.value) => Some(format!("{n} {}", u.value)),
                    _ => None,
                };
                match pair {
                    Some(pair) => pairs.push(pair),
                    None => break,
                }
            }
            if pairs.len() >= 2 {
                for _ in 0..=2 * pairs.len() {
                    parser.next_token();
                }
                return Some(Parser::new(&GenericDialect {}).try_with_sql(&format!("INTERVAL '{}'", pairs.join(" "))).and_then(|mut p| p.parse_expr()));
            }
        }
        let query = [Keyword::SELECT, Keyword::WITH, Keyword::VALUES].into_iter().any(|k| word(2, k)) || parser.peek_nth_token_ref(2).token == Token::LParen;
        if !word(0, Keyword::EXISTS) || parser.peek_nth_token_ref(1).token != Token::LParen || query {
            return None;
        }
        parser.next_token();
        Some(parser.parse_function(ast::ObjectName::from(vec![ast::Ident::new("exists")])))
    }
    /// Spark's `DIV`, which binds as `*` does: sqlparser's Spark reads all that follows it as its right side, `x DIV 2 > 0`
    /// as `x DIV (2 > 0)`.
    fn parse_infix(&self, parser: &mut Parser, expr: &Expr, _: u8) -> Option<std::result::Result<Expr, datafusion::sql::sqlparser::parser::ParserError>> {
        use datafusion::sql::sqlparser::{dialect::Precedence, keywords::Keyword, tokenizer::Token};
        // (Spark's `>>>`, an unsigned shift right: sqlparser's `>>` then a `>` with no space between; `turn` names it as Spark does)
        let (shift, gt) = (parser.peek_token_ref(), parser.peek_nth_token_ref(1));
        if shift.token == Token::ShiftRight && gt.token == Token::Gt && shift.span.end == gt.span.start {
            parser.next_token();
            parser.next_token();
            let right = parser.parse_subexpr(SHIFT);
            return Some(right.map(|right| crate::text::function("shiftrightunsigned", vec![expr.clone(), right])));
        }
        if !parser.parse_keyword(Keyword::DIV) {
            return None;
        }
        let right = parser.parse_subexpr(self.prec_value(Precedence::MulDivModOp));
        Some(right.map(|right| Expr::BinaryOp { left: Box::new(expr.clone()), op: BinaryOperator::MyIntegerDivide, right: Box::new(right) }))
    }
}

struct Turn<'a> {
    names: &'a HashMap<String, String>, // Spark's name (or alias) → the name its own version has here
    zone: Option<&'a str>, // the session's time zone, where it was given (`statements_set`)
    last_win: bool, // the session's map key policy is LAST_WIN (`statements_set`)
    as_written: u32, // inside a LATERAL subquery or a MERGE, whose equalities later passes read as written (`zones::before`)
}

impl VisitorMut for Turn<'_> {
    type Break = anyhow::Error;

    /// Before what is in it: its lateral views become what DataFusion runs (`unnest` in a select
    /// over the FROM), and a column a translation renames keeps the name Spark gives it.
    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        let mut views = HashMap::new();
        if let Err(e) = selects(&mut q.body, &mut |s| lateral(s, &mut views)) {
            return ControlFlow::Break(e);
        }
        if !views.is_empty() {
            let _ = crate::walk::visit_expressions_mut(q, |e| {
                if let Expr::CompoundIdentifier(parts) = e {
                    if let [view, _] = &mut parts[..] {
                        if let Some(to) = views.get(&view.value.to_lowercase()) {
                            *view = ast::Ident::new(to); // (`v.x`, the lateral view's column: the FROM's now)
                        }
                    }
                }
                ControlFlow::<()>::Continue(())
            });
        }
        let mut windowed = vec![];
        if let Err(e) = selects(&mut q.body, &mut |s| time_windows(s, &mut windowed)) {
            return ControlFlow::Break(e);
        }
        if let Some(order) = &mut q.order_by {
            windowed.iter().for_each(|name| quote_window(order, name)); // (`ORDER BY window.start`: the window column's field)
        }
        widen_values(&mut q.body);
        // (a select's `(a, 1)` is Spark's struct, its fields named as `struct(a, 1)` names them, `a` and `col2`: DataFusion's tuple
        // names them `c0`, `c1`, and takes names and literals alone, so `(DATE('2022-02-22'), 1)` was refused)
        let _ = selects(&mut q.body, &mut |s| {
            for item in s.projection.iter_mut() {
                if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
                    if let Expr::Tuple(values) = e {
                        *e = rules::struct_of(values);
                    }
                }
            }
            Ok(())
        });
        if let Err(e) = selects(&mut q.body, &mut json_tuples) {
            return ControlFlow::Break(e);
        }
        if let Err(e) = selects(&mut q.body, &mut generators) {
            return ControlFlow::Break(e);
        }
        if let Err(e) = selects(&mut q.body, &mut grouping_ids) {
            return ControlFlow::Break(e);
        }
        let (names, zone, last_win) = (self.names, self.zone, self.last_win);
        let _ = selects(&mut q.body, &mut |s| {
            // (the names the select's columns and aliases hold: a cast of a column named the column where none holds it already)
            let taken: std::collections::HashSet<String> = s.projection.iter().filter_map(|item| match item {
                SelectItem::UnnamedExpr(Expr::Identifier(id)) | SelectItem::ExprWithAlias { alias: id, .. } => Some(id.value.clone()),
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ids)) => ids.last().map(|id| id.value.clone()),
                _ => None,
            }).collect();
            for item in s.projection.iter_mut() {
                let SelectItem::UnnamedExpr(e) = item else { continue };
                if matches!(&*e, Expr::Function(f) if crate::text::object(&f.name) == generate::MARKER) {
                    continue; // (a generator: its columns are named as it is written out)
                }
                let was = e.to_string();
                // (the column's name, as Spark prints it: sqlparser's print is not that for every form)
                let named = match spark_name(e) {
                    n if matches!(e, Expr::Cast { .. }) && taken.contains(&n) => was.clone(), // (Pondra's columns take one name once)
                    n => n,
                };
                let mut now = e.clone();
                if let ControlFlow::Break(_) = crate::walk::visit_mut(&mut now, &mut Turn { names, zone, last_win, as_written: 0 }) {
                    continue; // (said when the walk reaches it)
                }
                // (a column of the same text as before, named as it is written and holding no literal, keeps DataFusion's own name,
                // which is that text; else it is aliased: DataFusion names a literal by its type, `Int64(0)`)
                let literal = crate::walk::visit_expressions(&*e, |x| if matches!(x, Expr::Value(_)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
                if (now.to_string() == was && named == was && !literal) || matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    continue;
                }
                let name = match &*e {
                    Expr::Value(v) => v.value.clone().into_string().unwrap_or(named), // (a literal: named its value, as Spark names it)
                    _ => named,
                };
                // (the expression as written: the walk turns it once, as a named one; a zone's wrap isn't turned twice)
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::with_quote('"', name) };
            }
            Ok(())
        });
        ControlFlow::Continue(())
    }

    /// Spark's `range(…)`, its name in any case, is its rows as `id`: a BIGINT from `start` (0) up to `end` by `step`, as
    /// DataFusion's `range` is with its column `value`. A fourth argument, the partitions, says nothing here.
    /// A LATERAL subquery's equalities are its correlation, whose bare columns a join takes as keys (`pushed`); a MERGE's ON, its key
    /// (`change::Merge::key_sources`): two columns there stay as they are (`zones::before`).
    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<Self::Break> {
        self.as_written += u32::from(matches!(t, TableFactor::Derived { lateral: true, .. }));
        ControlFlow::Continue(())
    }
    fn pre_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<Self::Break> {
        self.as_written += u32::from(matches!(s, ast::Statement::Merge(_)));
        ControlFlow::Continue(())
    }
    fn post_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<Self::Break> {
        match s {
            ast::Statement::CreateTable(c) => c.columns.iter_mut().for_each(|col| real(&mut col.data_type)),
            ast::Statement::AlterTable(a) => a.operations.iter_mut().for_each(|op| match op {
                ast::AlterTableOperation::AddColumn { column_def, .. } => real(&mut column_def.data_type),
                ast::AlterTableOperation::AlterColumn { op: ast::AlterColumnOperation::SetDataType { data_type, .. }, .. } => real(data_type),
                _ => {}
            }),
            _ => {}
        }
        self.as_written -= u32::from(matches!(s, ast::Statement::Merge(_)));
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<Self::Break> {
        self.as_written -= u32::from(matches!(t, TableFactor::Derived { lateral: true, .. }));
        if let TableFactor::Table { name, .. } = &mut *t {
            // (a table named `only`, which Spark has no other use for: Pondra's SQL reads the bare word before a name as Postgres's ONLY)
            if let [ast::ObjectNamePart::Identifier(only)] = &mut name.0[..] {
                if only.quote_style.is_none() && only.value.eq_ignore_ascii_case("only") {
                    *only = ast::Ident::with_quote('"', "only");
                }
            }
        }
        let TableFactor::Table { name, args: Some(args), alias, .. } = &*t else { return ControlFlow::Continue(()) };
        if crate::text::object(name) != "range" || args.args.is_empty() || args.args.len() > 4 {
            return ControlFlow::Continue(());
        }
        let given = args.args.iter().take(3).map(|a| crate::text::print(a)).collect::<Vec<_>>().join(", ");
        let named = alias.clone(); // (its own alias, else `range`, as Spark names it)
        match Parser::new(&GenericDialect {}).try_with_sql(&format!("(SELECT value AS id FROM range({given})) AS range")).and_then(|mut p| p.parse_table_factor()) {
            Ok(mut rows) => {
                if let (TableFactor::Derived { alias, .. }, Some(named)) = (&mut rows, named) {
                    *alias = Some(named);
                }
                *t = rows
            }
            Err(e) => return ControlFlow::Break(e.into()),
        }
        ControlFlow::Continue(())
    }

    /// Before its parts are turned, while they are Spark's words: the values Spark's array, map and if give one type, an
    /// interval's range and sign, a date's text and assert_true's message.
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
        // (a call of a function named SYMMETRIC or ASYMMETRIC is quoted, `"symmetric"(3)`: Pondra's SQL reads those words after a
        // BETWEEN as its SYMMETRIC bounds, `x BETWEEN SYMMETRIC(3) AND -1`, so the call would print as another tree)
        if let Expr::Function(f) = e {
            if let Some(ast::ObjectNamePart::Identifier(id)) = f.name.0.last_mut() {
                if id.quote_style.is_none() && matches!(id.value.to_ascii_lowercase().as_str(), "symmetric" | "asymmetric") {
                    id.quote_style = Some('"');
                }
            }
        }
        // (a column named END is quoted: Pondra's SQL takes the word after a SELECT list's comma for the end of a block, `parsed::whole`)
        if let Expr::Identifier(id) = e {
            if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("end") {
                *id = ast::Ident::with_quote('"', "end");
            }
        }
        // (a minus over a number's cast folds into the cast of the negative number before the number is turned, which would
        // write `128` past its cast's reach: `-128Y` is TINYINT -128, not `-CAST(128 AS TINYINT)`, which overflows first)
        let folded = match &*e {
            Expr::UnaryOp { op: UnaryOperator::Minus, expr: x } => folded_minus(x),
            _ => None,
        };
        if let Some(sql) = folded {
            match expr(&sql) {
                Ok(to) => *e = to,
                Err(err) => return ControlFlow::Break(err),
            }
        }
        // (an interval's text before its minus is turned: `-'1-1'` is read here, as its sign)
        match interval(e) {
            Ok(Some(to)) => *e = to,
            Ok(None) => {}
            Err(err) => return ControlFlow::Break(err),
        }
        if let Err(err) = zones::text_read(e) {
            return ControlFlow::Break(err); // (a text literal where the call reads a date or a timestamp: Spark's cast of it)
        }
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        let name = crate::text::object(&f.name);
        let FunctionArguments::List(l) = &mut f.args else { return ControlFlow::Continue(()) };
        let n = l.args.len();
        let mut args: Vec<&mut Expr> = l.args.iter_mut().filter_map(|a| if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a { Some(x) } else { None }).collect();
        if f.name.0.len() != 1 || args.len() != n {
            return ControlFlow::Continue(());
        }
        match (name.as_str(), n) {
            // (Spark's whole-number literal is an INT where it fits one: an array of those is an ARRAY<INT>, and hash's)
            ("array", _) if args.iter().all(|e| int_literal(e)) => int_literals(args),
            ("array", _) => widen(args),
            // (`typeof`, `xxhash64` and the `try_` forms of + - * read a whole-number literal as an INT too, as Spark's do)
            ("hash" | "xxhash64" | "typeof" | "try_add" | "try_subtract" | "try_multiply", _) => int_literals(args),
            ("map", n) if n % 2 == 0 => {
                let (keys, values): (Vec<_>, Vec<_>) = args.into_iter().enumerate().partition(|(i, _)| i % 2 == 0);
                widen(keys.into_iter().map(|(_, k)| k).collect());
                widen(values.into_iter().map(|(_, v)| v).collect());
            }
            ("if", 3) => widen(args.split_off(1)),
            // (`assert_true(c)`: Spark's message names the condition as Spark prints it, a comparison in parentheses)
            ("assert_true", 1) => {
                let shown = if matches!(*args[0], Expr::BinaryOp { .. }) { format!("({})", args[0]) } else { args[0].to_string() };
                drop(args);
                let message = ast::Value::SingleQuotedString(format!("'{shown}' is not true!")).with_empty_span();
                l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(message))));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    /// Spark's meaning of an expression, its parts turned already (`turn`); in a session zone, what reads it first
    /// (`zones::before`), and an answer of wall-clock time as its instant after (`zones::after`).
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
        // (before anything below can return: a cast's type is REAL whatever else the expression is)
        if let Expr::Cast { data_type, .. } = e {
            real(data_type);
        }
        let mut instant = None;
        // (Spark's examples run in UTC: a session with no zone reads these calls in it, and reads text as an instant there as
        // any zone does, an offset it names kept (12-09 audit H2); an instant's wall-clock time in UTC is itself, so nothing walls it)
        let (z, walls) = match self.zone.or_else(|| zone_read(e, self.names).then_some("UTC")) {
            Some(z) => (z, true),
            None => ("UTC", false),
        };
        match zones::before(e, z, self.as_written == 0, walls) {
            Ok(Some(to)) => {
                *e = to;
                return ControlFlow::Continue(());
            }
            Ok(None) if walls => instant = zones::after(e).map(|near| (z, near)),
            Ok(None) => {}
            Err(err) => return ControlFlow::Break(err),
        }
        match turn(e, self.names, self.last_win) {
            Ok(Some(to)) => *e = to,
            Ok(None) => {}
            Err(err) => return ControlFlow::Break(err),
        }
        if let Some((z, near)) = instant {
            match zones::instant_of(e, z, near.as_ref()) {
                Ok(to) => *e = to,
                Err(err) => return ControlFlow::Break(err),
            }
        }
        ControlFlow::Continue(())
    }
}

/// A call of one of the functions that read a timestamp's zone, which Spark's name map does not take: with no session
/// zone given they read it in UTC, as Spark's examples do (`zones::before`).
fn zone_read(e: &Expr, names: &HashMap<String, String>) -> bool {
    match e {
        Expr::Function(f) if f.name.0.len() == 1 => {
            let name = crate::text::object(&f.name);
            matches!(name.as_str(), "unix_timestamp" | "to_unix_timestamp" | "to_timestamp_ntz" | "to_timestamp_ltz" | "try_to_timestamp" | "convert_timezone") && !names.contains_key(&name)
        }
        _ => false,
    }
}

/// An `[i]` of Spark's that `spark_subscript` takes: any but a name in quotes (a struct's field, or a map's text key, which
/// the node's own `[…]` reads alike).
fn indexed(a: &ast::AccessExpr) -> bool {
    match a {
        ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => {
            !matches!(index, Expr::Value(v) if matches!(v.value, ast::Value::SingleQuotedString(_) | ast::Value::DoubleQuotedString(_)))
        }
        _ => false,
    }
}

/// A number as written, or as the turn writes one (`1e10`'s `CAST(1e10 AS DOUBLE)`): its minus sign stays its own.
fn number(x: &Expr) -> bool {
    match x {
        Expr::Value(v) => matches!(v.value, ast::Value::Number(..)),
        // (a number, or the text a number with an exponent is cast from: `1e300` is a DOUBLE read from its text, `literal`)
        Expr::Cast { expr, data_type, .. } => matches!(&**expr, Expr::Value(v) if matches!(&v.value, ast::Value::Number(..))
            || matches!(&v.value, ast::Value::SingleQuotedString(s) if s.contains(['e', 'E']) && s.parse::<f64>().is_ok() && data_type.to_string() == "DOUBLE")),
        Expr::Nested(x) => number(x),
        _ => false,
    }
}

/// An operand as a call's argument: its parentheses go, as the call's own hold it (`-(-k)`'s `negative(negative(k))`).
fn bare(x: &Expr) -> Expr {
    match x {
        Expr::Nested(x) => bare(x),
        x => x.clone(),
    }
}

/// `left || right` as Spark's `concat` of both, or of every part of a chain in one call, as its optimizer combines them: each part
/// is copied once.
fn concat(left: Expr, right: Expr) -> Expr {
    const NAME: &str = "spark_concat";
    match left {
        Expr::Function(mut f) if crate::text::object(&f.name) == NAME && matches!(f.args, FunctionArguments::List(_)) => {
            if let FunctionArguments::List(l) = &mut f.args {
                l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(right)));
            }
            Expr::Function(f)
        }
        left => crate::text::function(NAME, vec![left, right]),
    }
}

/// One expression, its parts turned already: Spark's meaning as Pondra's SQL (None: as it is).
fn turn(e: &mut Expr, names: &HashMap<String, String>, last_win: bool) -> Result<Option<Expr>> {
    let spark = |name: &str| names.get(name).cloned();
    Ok(match e {
        Expr::Value(v) => {
            match &v.value {
                ast::Value::DoubleQuotedString(s) => v.value = ast::Value::SingleQuotedString(s.clone()), // ("text" is a string in Spark)
                // (`1e3`: a DOUBLE in Spark, not a decimal; read from its text, as Pondra's decimal can't hold `1e300` or `1e-400`)
                ast::Value::Number(n, true) => return Ok(Some(expr(&format!("CAST({n} AS BIGINT)"))?)), // (`1L`, a BIGINT)
                ast::Value::Number(n, _) if n.contains(['e', 'E']) => return Ok(Some(expr(&format!("CAST('{n}' AS DOUBLE)"))?)),
                // (Spark's strings take a \' that its X'…' reads too, and a quote in one would print past its end)
                ast::Value::HexStringLiteral(s) if !s.chars().all(|c| c.is_ascii_hexdigit()) => {
                    bail!(crate::codes::coded("42601", format!("Spark SQL: X'{s}' is not hex: X'…' takes the digits 0-9 and a-f, as Spark's does")))
                }
                _ => {}
            }
            None
        }
        Expr::UnaryOp { op, .. } if *op == UnaryOperator::BangNot => {
            *op = UnaryOperator::Not;
            None
        }
        // (a lambda prints as Spark writes one, `x -> …`: Pondra's SQL reads DuckDB's `LAMBDA x: …` as that arrow, so a
        // body the turn changed prints as a text that reads back to it)
        Expr::Lambda(l) if matches!(l.syntax, ast::LambdaSyntax::LambdaKeyword) => {
            l.syntax = ast::LambdaSyntax::Arrow;
            None
        }
        // (Spark's `+`, `-` and `*` raise where whole numbers overflow, as ANSI's do: `spark_add`…, `functions::TryArith`;
        // and `-x` is Spark's `negative`, which does too. A number's own minus sign stays a literal's.)
        Expr::BinaryOp { left, op: op @ (BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply), right } => {
            let f = match op {
                BinaryOperator::Plus => "spark_add",
                BinaryOperator::Minus => "spark_subtract",
                _ => "spark_multiply",
            };
            Some(crate::text::function(f, vec![bare(left), bare(right)]))
        }
        // (Spark's `||` is its `concat`: of two bytes bytes, of a text and bytes the text they hold, where Pondra's `||` reads a
        // quoted text beside bytes as bytes and writes bytes beside a text as `\x` and their hex)
        Expr::BinaryOp { left, op: BinaryOperator::StringConcat, right } => Some(concat(bare(left), bare(right))),
        // (Spark's shifts are its functions, `shiftleft(a, b)` as written out: the name Spark's own map gives it)
        Expr::BinaryOp { left, op: op @ (BinaryOperator::PGBitwiseShiftLeft | BinaryOperator::PGBitwiseShiftRight), right } => {
            let f = if *op == BinaryOperator::PGBitwiseShiftLeft { "shiftleft" } else { "shiftright" };
            Some(crate::text::function(&spark(f).unwrap_or_else(|| f.into()), vec![bare(left), bare(right)]))
        }
        Expr::UnaryOp { op: UnaryOperator::Minus, expr: x } if !number(x) => {
            Some(crate::text::function(&spark("negative").unwrap_or_else(|| "negative".into()), vec![bare(x)]))
        }
        // (DIV of an interval literal: Spark's `div` of two intervals, `intervals::IntervalDiv`; a number's DIV is as it was)
        Expr::BinaryOp { left, op: BinaryOperator::MyIntegerDivide, right } if matches!(bare(&**left), Expr::Interval(_)) || matches!(bare(&**right), Expr::Interval(_)) => {
            Some(crate::text::function("spark_interval_div", vec![bare(left), bare(right)]))
        }
        Expr::BinaryOp { left, op: BinaryOperator::MyIntegerDivide, right } => Some(expr(&format!("CAST(pondra_truncate(({}) / ({})) AS BIGINT)", crate::text::print(&**left), crate::text::print(&**right)))?), // (DIV: a whole number, toward zero: the cut first, as Pondra's cast would round)
        // (Spark's cast to an integer cuts a fraction toward zero; Pondra's would round it, so the cut goes in first)
        // (a whole number written out needs no cut: `CAST(10 AS INT)` stays as it is)
        // (Spark's cast to a DECIMAL refuses a text with an underscore or a radix (`'1_000'`), where Pondra's reads it: its value
        // goes under `pondra_unread`, which leaves it as it is and cuts nothing, a decimal keeps its fraction. A number written out,
        // or a cast of a number, is no text: no call, so a constant stays a constant)
        Expr::Cast { kind, expr: x, data_type, array: false, format: None }
            if (whole_number(data_type) && !(self::kind(x) == Kind::Whole && x.to_string().parse::<i64>().is_ok()))
                || (decimal_type(data_type) && !matches!(self::kind(x), Kind::Whole | Kind::Decimal | Kind::Fractional)) =>
        {
            let cast = match kind {
                CastKind::TryCast | CastKind::SafeCast => "TRY_CAST",
                _ => "CAST",
            };
            let mark = if decimal_type(data_type) { "pondra_unread" } else { "pondra_truncate" };
            Some(expr(&format!("{cast}({mark}({}) AS {data_type})", crate::text::print(&**x)))?)
        }
        // (Spark's cast to text writes a struct, an array or a map as its values, `csv::SparkCastText` inside the cast; anything
        // else passes through it to the cast as it was, TRY_ kept. A CHAR(n) or VARCHAR(n) is a STRING in Spark's cast: no
        // length, so no cut and no padding)
        Expr::Cast { kind, expr: x, data_type: DataType::String(_) | DataType::Varchar(_) | DataType::Char(_), array: false, format: None }
            if !matches!(&**x, Expr::Function(f) if crate::text::object(&f.name) == "spark_cast_text") =>
        {
            let cast = match kind {
                CastKind::TryCast | CastKind::SafeCast => "TRY_CAST",
                _ => "CAST",
            };
            Some(expr(&format!("{cast}(spark_cast_text({}) AS STRING)", crate::text::print(&**x)))?)
        }
        // (Spark's LIKE and ILIKE: a literal pattern's escape must come before `_`, `%` or `\`, else Spark raises, `esc_in_middle`)
        Expr::Like { pattern, escape_char: None, .. } | Expr::ILike { pattern, escape_char: None, .. } => {
            esc_in_middle(&**pattern)?;
            None
        }
        // (Spark's `/` is always fractional, and two DECIMALs have Spark's places: `spark_divide`, `divide.rs`)
        Expr::BinaryOp { left, op: BinaryOperator::Divide, right } => Some(expr(&format!("{}({}, {})", crate::divide::SPARK_NAME, crate::text::print(&**left), crate::text::print(&**right)))?),
        Expr::BinaryOp { left, op: BinaryOperator::Spaceship, right } => Some(expr(&format!("({}) IS NOT DISTINCT FROM ({})", crate::text::print(&**left), crate::text::print(&**right)))?),
        // (Spark's `^` is a bitwise XOR, Pondra's a power as in Postgres and DuckDB: the XOR generic reads as a word)
        Expr::BinaryOp { left, op: BinaryOperator::BitwiseXor, right } => {
            let (l, r) = (crate::text::print(&**left), crate::text::print(&**right));
            Some(expr(&format!("(({l}) XOR ({r}))"))?)
        }
        Expr::RLike { negated, expr: x, pattern, .. } => {
            Some(expr(&format!("{}regexp_like({}, {}, 'p')", if *negated { "NOT " } else { "" }, crate::text::print(&**x), crate::text::print(&**pattern)))?)
        }
        // (Spark's `a[i]`: an array's element from 0, an error past its end, or a map's value at the key: `spark_subscript`;
        // a struct's field by its name in quotes, `s['f']`, stays as it is)
        Expr::CompoundFieldAccess { root, access_chain } if access_chain.iter().any(indexed) => {
            let (mut at, mut kept) = ((**root).clone(), vec![]);
            for a in access_chain.iter() {
                match a {
                    ast::AccessExpr::Subscript(ast::Subscript::Index { index }) if indexed(a) => {
                        if !kept.is_empty() {
                            at = Expr::CompoundFieldAccess { root: Box::new(at), access_chain: std::mem::take(&mut kept) };
                        }
                        at = crate::text::function("spark_subscript", vec![at, index.clone()]);
                    }
                    a => kept.push(a.clone()),
                }
            }
            Some(if kept.is_empty() { at } else { Expr::CompoundFieldAccess { root: Box::new(at), access_chain: kept } })
        }
        Expr::Substring { expr: x, substring_from, substring_for, .. } => match spark("substring") {
            Some(f) => {
                let from = substring_from.as_ref().map_or("1".to_string(), |f| crate::text::print(&**f));
                Some(expr(&format!("{f}({}, {from}{})", crate::text::print(&**x), substring_for.as_ref().map_or(String::new(), |n| format!(", {}", crate::text::print(&**n)))))?)
            }
            None => None,
        },
        // (`struct(a, 1)`, which Spark's grammar reads as a struct literal: its fields named as Spark names them, `a` and `col2`)
        Expr::Struct { values, fields } if fields.is_empty() && !values.is_empty() => Some(rules::struct_of(values)),
        // (`overlay(x PLACING r FROM p [FOR n])`: Spark's, of text or bytes, `rules.rs`)
        Expr::Overlay { expr: x, overlay_what, overlay_from, overlay_for } => {
            let (x, what, from) = (crate::text::print(&**x), crate::text::print(&**overlay_what), crate::text::print(&**overlay_from));
            Some(expr(&format!("spark_overlay({x}, {what}, {from}{})", overlay_for.as_ref().map_or(String::new(), |n| format!(", {}", crate::text::print(&**n)))))?)
        }
        Expr::Extract { field, expr: x, .. } => spark("date_part").map(|f| expr(&format!("{f}('{field}', {})", crate::text::print(&**x)))).transpose()?,
        // (the parser reads `floor(x)` and `ceil(x)` as expressions of their own, not calls)
        Expr::Floor { expr: x, field: ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime) } => spark("floor").map(|f| expr(&format!("{f}({})", crate::text::print(&**x)))).transpose()?,
        Expr::Ceil { expr: x, field: ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime) } => spark("ceil").map(|f| expr(&format!("{f}({})", crate::text::print(&**x)))).transpose()?,
        // (and with a scale, `ceil(3.1411, 3)`: Spark's function of two arguments, `round::CeilFloor`)
        Expr::Floor { expr: x, field: ast::CeilFloorKind::Scale(n) } => spark("floor").map(|f| expr(&format!("{f}({}, {n})", crate::text::print(&**x)))).transpose()?,
        Expr::Ceil { expr: x, field: ast::CeilFloorKind::Scale(n) } => spark("ceil").map(|f| expr(&format!("{f}({}, {n})", crate::text::print(&**x)))).transpose()?,
        Expr::Function(f) if f.name.0.len() == 1 => {
            let name = crate::text::object(&f.name);
            let args = match &f.args {
                FunctionArguments::List(l) => l.args.iter().map(|a| crate::text::print(a)).collect::<Vec<_>>(),
                _ => vec![],
            };
            // (a plain call of a type's name, one argument, is a cast: Spark's built-ins come before a user's function of the
            // same name, so a user's own `int(…)` is one too; `x.int(…)`, a name of two parts, is left as it is)
            let plain = f.over.is_none() && f.filter.is_none() && matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment.is_none() && l.clauses.is_empty());
            if let (true, [a]) = (plain, &args[..]) {
                if let Some(cast) = cast_as(&name, a) {
                    return Ok(Some(expr(&cast)?));
                }
            }
            // (`arrays_zip`: its fields named as Spark names them, a column's name or its place from 0; `zipped`)
            if let (true, "arrays_zip", FunctionArguments::List(l)) = (plain, name.as_str(), &f.args) {
                if !args.is_empty() {
                    return Ok(Some(zipped(&l.args, &args)?));
                }
            }
            match (name.as_str(), &args[..]) {
                ("map", []) => Some(expr("map(make_array(), make_array())")?), // (Spark's map(): no entries, which Pondra's map takes as two empty lists)
                // (`ifnull` and `nvl` are a coalesce, of any type: DataFusion's nvl takes scalars only, and made an array text)
                ("ifnull" | "nvl", [a, b]) if plain => Some(expr(&format!("coalesce({a}, {b})"))?),
                ("explode", [a]) => Some(expr(&format!("unnest({a})"))?), // (a row for each of an array's values; none for an empty or NULL one)
                ("grouping_id", []) => bail!("grouping_id(): a select grouped by columns (GROUP BY, CUBE, ROLLUP, GROUPING SETS) gives them"),
                ("grouping_id", columns) => Some(expr(&crate::dialect_fns::grouping_id(&columns.join(", ")))?), // (Spark's bits, DuckDB's too)
                // (`decode(x, search, result, …[, default])`: the first result whose search is x, NULL matching NULL; the
                // two-argument form is `decode(bytes, charset)`, Spark's own, `text::SparkDecode`)
                ("decode", [x, rest @ ..]) if plain && rest.len() >= 2 => {
                    let pairs = rest.chunks_exact(2).map(|p| format!(" WHEN ({x}) IS NOT DISTINCT FROM ({}) THEN {}", p[0], p[1])).collect::<String>();
                    let default = if rest.len() % 2 == 1 { format!(" ELSE {}", rest[rest.len() - 1]) } else { String::new() };
                    Some(expr(&format!("CASE{pairs}{default} END"))?)
                }
                ("explode_outer", [a]) => Some(expr(&format!("unnest(CASE WHEN cardinality({a}) > 0 THEN {a} ELSE make_array(NULL) END)"))?), // (…and a NULL for those)
                ("explode" | "explode_outer" | "posexplode" | "posexplode_outer" | "inline" | "inline_outer" | "stack", _) => {
                    bail!("{name}({}): a generator (explode, posexplode, inline, each one's _outer, and stack) goes alone in a select's list, as Spark's does", args.join(", "))
                }
                // (a map given a key twice, under the session's LAST_WIN policy: the key keeps its first place and its last value,
                // as Spark's map builder does, `functions::MAP_BUILDERS`; under Spark's default, EXCEPTION, it raises)
                ("map", entries) if last_win && plain && !entries.is_empty() && entries.len() % 2 == 0 => {
                    let (keys, values): (Vec<&str>, Vec<&str>) = entries.chunks_exact(2).map(|p| (p[0].as_str(), p[1].as_str())).unzip();
                    Some(expr(&format!("{}(make_array({}), make_array({}))", functions::last_win("map_from_arrays"), keys.join(", "), values.join(", ")))?)
                }
                (builder, _) if last_win && functions::MAP_BUILDERS.contains(&builder) => {
                    f.name = ast::ObjectName::from(vec![ast::Ident::new(functions::last_win(builder))]);
                    None
                }
                ("from_json", _) if last_win => {
                    f.name = ast::ObjectName::from(vec![ast::Ident::new("spark_from_json_last_win")]); // (a MAP's key given twice: `json::Options::last_win`)
                    None
                }
                // (`map_concat`: the maps' entries in one map, built as Spark's map builder builds one, so a key in two raises as
                // Spark's default does, or keeps its first place and last value under LAST_WIN; NULL where any map is)
                ("map_concat", []) if plain => Some(expr("map(make_array(), make_array())")?),
                ("map_concat", maps) if plain => {
                    let nulls = maps.iter().map(|m| format!("({m}) IS NULL")).collect::<Vec<_>>().join(" OR ");
                    let all = |part: &str| match maps {
                        [m] => format!("{part}({m})"),
                        _ => format!("array_concat({})", maps.iter().map(|m| format!("{part}({m})")).collect::<Vec<_>>().join(", ")),
                    };
                    let build = if last_win { functions::last_win("map_from_arrays") } else { "map_from_arrays".to_string() };
                    Some(expr(&format!("CASE WHEN {nulls} THEN NULL ELSE {build}({}, {}) END", all("map_keys"), all("map_values")))?)
                }
                _ => {
                    if let Some(to) = spark(&name) {
                        f.name = ast::ObjectName::from(vec![ast::Ident::new(to)]);
                    }
                    None
                }
            }
        }
        _ => None,
    })
}

/// Spark's `grouping_id()` in a grouped select: `grouping_id(c1, c2, …)` of its GROUP BY's columns (a cube's, a rollup's,
/// grouping sets', in their order, each once), which the turn writes as `grouping(c1, c2, …)`. A select item that holds
/// it keeps the name Spark gives it (`grouping_id()`).
fn grouping_ids(s: &mut ast::Select) -> Result<()> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { return Ok(()) };
    let bare = |e: &Expr| matches!(e, Expr::Function(f) if crate::text::object(&f.name) == "grouping_id" && matches!(&f.args, FunctionArguments::List(l) if l.args.is_empty()));
    let holds = |e: &Expr| crate::walk::visit_expressions(e, |x| if bare(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
    if !s.projection.iter().any(|i| matches!(i, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if holds(e))) && !s.having.as_ref().is_some_and(holds) {
        return Ok(()); // (most grouped selects: no grouping_id() to fill)
    }
    let mut columns: Vec<&Expr> = vec![];
    for e in by {
        let each: Vec<&Expr> = match e {
            Expr::Cube(sets) | Expr::Rollup(sets) | Expr::GroupingSets(sets) => sets.iter().flatten().collect(),
            e => vec![e],
        };
        for c in each {
            if !columns.contains(&c) {
                columns.push(c);
            }
        }
    }
    if columns.is_empty() {
        return Ok(());
    }
    // (the columns as Spark wrote them, not printed and read again: Pondra's grammar has no `a DIV 2`, which the turn writes
    // out after)
    let mut filled = expr("grouping_id()")?;
    if let Expr::Function(ast::Function { args: FunctionArguments::List(l), .. }) = &mut filled {
        l.args = columns.into_iter().map(|c| FunctionArg::Unnamed(FunctionArgExpr::Expr(c.clone()))).collect();
    }
    for item in s.projection.iter_mut() {
        if let SelectItem::UnnamedExpr(e) = item {
            if holds(e) {
                *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::with_quote('"', e.to_string()) };
            }
        }
    }
    let fill = |e: &mut Expr| {
        if bare(e) {
            *e = filled.clone();
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = crate::walk::visit_expressions_mut(&mut s.projection, fill);
    if let Some(h) = &mut s.having {
        let _ = crate::walk::visit_expressions_mut(h, fill);
    }
    Ok(())
}

/// What an expression is in Spark, as far as its own words tell: a whole number, a DECIMAL, a FLOAT or DOUBLE, or not known.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Whole,
    Decimal,
    Fractional,
    Unknown,
}

/// Spark's functions that give a DOUBLE whatever they are given.
const DOUBLES: &[&str] = &[
    "pi", "e", "sqrt", "cbrt", "exp", "expm1", "ln", "log", "log10", "log2", "log1p", "sin", "cos", "tan", "cot", "sec", "csc", "asin", "acos", "atan", "atan2",
    "sinh", "cosh", "tanh", "asinh", "acosh", "atanh", "degrees", "radians", "rand", "random", "randn", "pow", "power", "hypot", "rint", "signum", "sign",
];

/// An expression's `Kind`, from Spark's literals (`0.5` a DECIMAL, `1e3` a DOUBLE), casts (`CAST(… AS DOUBLE)`, `float(…)`), its
/// functions of a DOUBLE (`DOUBLES`) and arithmetic of these (`/` of whole numbers a DOUBLE, as Spark's is).
fn kind(e: &Expr) -> Kind {
    use Kind::*;
    match e {
        Expr::Value(v) => match &v.value {
            ast::Value::Number(n, _) if n.contains(['e', 'E']) => Fractional,
            ast::Value::Number(n, _) if n.contains('.') => Decimal,
            ast::Value::Number(..) => Whole,
            _ => Unknown,
        },
        Expr::Nested(x) | Expr::UnaryOp { op: UnaryOperator::Minus | UnaryOperator::Plus, expr: x } => kind(x),
        Expr::Cast { data_type, .. } => match data_type {
            DataType::Float(_) | DataType::Float4 | DataType::Float8 | DataType::Float32 | DataType::Float64 | DataType::Real | DataType::Double(_) | DataType::DoublePrecision => Fractional,
            DataType::Decimal(_) | DataType::Numeric(_) | DataType::Dec(_) | DataType::BigDecimal(_) | DataType::BigNumeric(_) => Decimal,
            t if whole_number(t) => Whole,
            _ => Unknown,
        },
        Expr::Function(f) if f.name.0.len() == 1 => match crate::text::object(&f.name).as_str() {
            "float" | "double" => Fractional,
            "decimal" => Decimal,
            "tinyint" | "smallint" | "int" | "bigint" => Whole,
            n if DOUBLES.contains(&n) => Fractional,
            _ => Unknown,
        },
        Expr::BinaryOp { left, op, right } if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply | BinaryOperator::Divide | BinaryOperator::Modulo) => {
            match (kind(left), kind(right)) {
                (Fractional, _) | (_, Fractional) => Fractional,
                (Whole, Whole) if *op == BinaryOperator::Divide => Fractional,
                (Whole, Whole) => Whole,
                (Whole | Decimal, Whole | Decimal) => Decimal,
                _ => Unknown,
            }
        }
        _ => Unknown,
    }
}

/// Values Spark gives one type (a VALUES column; an array's; a map's keys, and its values; if's two): where one is a FLOAT or
/// DOUBLE, each DECIMAL among them becomes a DOUBLE, as Spark's `findWiderType` widens the two. DataFusion's would widen the
/// double to the decimal, and fail on NaN or 1e300.
fn widen(values: Vec<&mut Expr>) {
    if !values.iter().any(|e| kind(e) == Kind::Fractional) {
        return;
    }
    for e in values {
        if kind(e) == Kind::Decimal {
            *e = Expr::Cast { kind: CastKind::Cast, expr: Box::new(e.clone()), data_type: DataType::Double(ast::ExactNumberInfo::None), array: false, format: None };
        }
    }
}

/// The SQL for a minus over `1L`, which the tokenizer reads as a long number and `post_visit_expr` casts later: the cast of
/// the negative number, `CAST(-9223372036854775808 AS BIGINT)`. (A minus before another suffix is read with it,
/// `number_suffix`; one over a cast written out is a minus over that cast.)
fn folded_minus(x: &Expr) -> Option<String> {
    match x {
        Expr::Value(v) => match &v.value {
            ast::Value::Number(n, true) if n.bytes().all(|b| b.is_ascii_digit()) => Some(format!("CAST(-{n} AS BIGINT)")),
            _ => None,
        },
        _ => None,
    }
}

/// A whole number without a suffix that fits an INT, as Spark's literal is one: Pondra's default is a BIGINT.
fn int_literal(e: &Expr) -> bool {
    kind(e) == Kind::Whole && e.to_string().parse::<i32>().is_ok()
}

/// Each of `values` that is an `int_literal` cast to an INT (Spark's type for it).
fn int_literals(values: Vec<&mut Expr>) {
    for e in values {
        if int_literal(e) {
            if let Ok(to) = expr(&format!("CAST({} AS INT)", crate::text::print(&*e))) {
                *e = to;
            }
        }
    }
}

/// Each VALUES of a query's body (through UNION and the like), its columns widened as Spark's are (`widen`).
fn widen_values(body: &mut SetExpr) {
    match body {
        SetExpr::Values(v) => {
            for j in 0..v.rows.first().map_or(0, |r| r.len()) {
                widen(v.rows.iter_mut().filter_map(|r| r.get_mut(j)).collect());
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            widen_values(left);
            widen_values(right);
        }
        _ => {}
    }
}

/// Spark's casts named by their type (`int(x)`, `float(x)`: its `castAlias` functions), each type as Pondra names it.
const CASTS: &[(&str, &str)] = &[
    ("boolean", "BOOLEAN"), ("tinyint", "TINYINT"), ("smallint", "SMALLINT"), ("int", "INT"), ("bigint", "BIGINT"), ("float", "REAL"), ("double", "DOUBLE"),
    ("decimal", "DECIMAL(10, 0)"), ("date", "DATE"), ("timestamp", "TIMESTAMP"), ("binary", "BYTEA"), ("string", "VARCHAR"),
];

/// Spark's FLOAT is 4 bytes, a REAL, where Pondra's FLOAT is 8 (Postgres's): a type as Spark writes it, and the types inside
/// it (an array's item, a struct's field, a map's key and value), turned to REAL.
fn real(t: &mut DataType) {
    use ast::ArrayElemTypeDef::{AngleBracket, Parenthesis, SquareBracket};
    if matches!(t, DataType::Float(_)) {
        *t = DataType::Real;
        return;
    }
    match t {
        DataType::Array(AngleBracket(item) | SquareBracket(item, _) | Parenthesis(item)) => real(item),
        DataType::Struct(fields, _) => fields.iter_mut().for_each(|f| real(&mut f.field_type)),
        DataType::Map(k, v) => {
            real(k);
            real(v);
        }
        _ => {}
    }
}

/// `int(x)` as Spark reads it: a cast, to a whole number with the fraction cut toward zero first, as Spark's cast does.
fn cast_as(name: &str, x: &str) -> Option<String> {
    let (_, to) = CASTS.iter().find(|(n, _)| *n == name)?;
    Some(match name {
        "tinyint" | "smallint" | "int" | "bigint" => format!("CAST(pondra_truncate({x}) AS {to})"),
        // (`string(x)` is the cast to STRING of `Turn`'s arm: a struct, an array or a map is its text)
        "string" => format!("CAST(spark_cast_text({x}) AS STRING)"),
        _ => format!("CAST({x} AS {to})"),
    })
}

fn expr(sql: &str) -> Result<Expr> {
    Ok(crate::parsed::expression(sql)?)
}

/// Spark's number suffixes where the letters touch the number (`SELECT 1 d` is the alias d): the cast the next token is
/// as text, from the number and the suffix (`0.5d` is `CAST(0.5 AS DOUBLE)`, `1.5BD` a DECIMAL of its digits and places).
fn number_suffix(parser: &Parser, at: usize, minus: bool) -> Option<String> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let (num, letters) = (parser.peek_nth_token_ref(at), parser.peek_nth_token_ref(at + 1));
    let (Token::Number(n, false), Token::Word(w)) = (&num.token, &letters.token) else { return None };
    if w.quote_style.is_some() || num.span.end != letters.span.start {
        return None;
    }
    let to = match w.value.to_ascii_lowercase().as_str() {
        "d" => "DOUBLE".to_string(),
        "f" => "FLOAT".to_string(),
        "y" => "TINYINT".to_string(),
        "s" => "SMALLINT".to_string(),
        "l" => "BIGINT".to_string(),
        "bd" => {
            let places = n.split_once('.').map_or(0, |(_, f)| f.len());
            let digits = n.replace('.', "");
            let digits = digits.trim_start_matches('0');
            format!("DECIMAL({}, {places})", digits.len().max(places).max(1))
        }
        _ => return None,
    };
    Some(format!("CAST({}{n} AS {to})", if minus { "-" } else { "" }))
}

/// A unit of Spark's interval strings, singular or plural (`5 days`, `1 millisecond`).
fn interval_unit(word: &str) -> bool {
    matches!(word.to_ascii_lowercase().trim_end_matches('s'), "year" | "month" | "week" | "day" | "hour" | "minute" | "second" | "millisecond" | "microsecond")
}

/// Spark's interval literals with a range of units, which Pondra's SQL reads only as one unit: `'y-m' YEAR TO MONTH` is
/// `INTERVAL 'y years m months'`, `'d h:m:s.f' DAY TO SECOND` is `INTERVAL 'd days h hours m minutes s.f seconds'`, and a
/// sign before the text (`-'1-1'`) or in it negates every part. A single unit's negative (`INTERVAL -'100' YEAR`) is its
/// text with the sign in it: the minus before the text is no value `sign` takes.
fn interval(e: &Expr) -> Result<Option<Expr>> {
    let Expr::Interval(i) = e else { return Ok(None) };
    let (minus, text) = match &*i.value {
        // (`INTERVAL (3) DAY`, whose print in brackets reads as the type INTERVAL(3))
        Expr::Nested(x) if matches!(**x, Expr::Value(_)) => return Ok(Some(Expr::Interval(ast::Interval { value: x.clone(), ..i.clone() }))),
        Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => (false, s.as_str()),
            _ => return Ok(None),
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr: x } => match &**x {
            Expr::Value(v) => match &v.value {
                ast::Value::SingleQuotedString(s) => (true, s.as_str()),
                _ => return Ok(None),
            },
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    let negative = minus != text.starts_with('-');
    let body = text.strip_prefix(['-', '+']).unwrap_or(text);
    if i.last_field.is_none() {
        if !negative {
            return Ok(None);
        }
        let mut to = e.clone();
        if let Expr::Interval(j) = &mut to {
            j.value = Box::new(Expr::Value(ast::Value::SingleQuotedString(format!("-{body}")).with_empty_span()));
        }
        return Ok(Some(to));
    }
    let sign = if negative { "-" } else { "" };
    let parts = match (&i.leading_field, &i.last_field) {
        (Some(ast::DateTimeField::Year), Some(ast::DateTimeField::Month)) => body.split_once('-').map(|(y, m)| format!("{sign}{y} years {sign}{m} months")),
        (Some(ast::DateTimeField::Day), Some(ast::DateTimeField::Second)) => body.split_once(' ').and_then(|(d, hms)| match hms.split(':').collect::<Vec<_>>().as_slice() {
            [h, m, s] => Some(format!("{sign}{d} days {sign}{h} hours {sign}{m} minutes {sign}{s} seconds")),
            _ => None,
        }),
        _ => None,
    };
    match parts {
        Some(text) => Ok(Some(expr(&format!("INTERVAL '{text}'"))?)),
        None => Ok(None),
    }
}

/// The name Spark gives a column that is an expression: its printed form as Spark prints it, where sqlparser's differs. A
/// string is its text, a decimal its digits without leading zeros, an interval's number quoted (`INTERVAL '2' MONTH`);
/// `make_dt_interval`, `make_interval`, `try_make_interval` and `make_ym_interval` have the parts left out as 0
/// (`make_dt_interval(2, 0, 0, 0.000000)`), `percentile` has its default frequency (`percentile(x, 0.5, 1)`), and
/// `from_csv` and `from_xml` are named by their text alone (`from_csv(26/08/2015)`).
fn spark_name(e: &Expr) -> String {
    // (a cast of a column is named the column, as Spark's analyzer names it: `CAST(id AS STRING)` is `id`)
    if let Expr::Cast { expr: x, .. } = e {
        match &**x {
            Expr::Identifier(id) => return id.value.clone(),
            Expr::CompoundIdentifier(ids) => return ids.last().map(|id| id.value.clone()).unwrap_or_default(),
            _ => {}
        }
    }
    let mut named = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut named, |x| {
        let bare = match &*x {
            Expr::Value(v) => match &v.value {
                ast::Value::SingleQuotedString(s) => Some(s.clone()),
                ast::Value::Number(n, false) if n.contains('.') && !n.contains(['e', 'E']) => Some(decimal(n)),
                _ => None,
            },
            _ => None,
        };
        if let Some(text) = bare {
            *x = Expr::Identifier(ast::Ident::new(text));
        }
        if let Expr::Interval(i) = x {
            let text = match &*i.value {
                Expr::Identifier(id) => Some(id.value.clone()),
                Expr::Value(v) => match &v.value {
                    ast::Value::Number(n, _) => Some(n.clone()),
                    _ => None,
                },
                // (`-'1-1'`: the sign goes into the text, as Spark prints it; the text is read by now, post-order)
                Expr::UnaryOp { op: UnaryOperator::Minus, expr: inner } => match &**inner {
                    Expr::Identifier(id) => Some(format!("-{}", id.value)),
                    Expr::Value(v) => match &v.value {
                        ast::Value::Number(n, _) => Some(format!("-{n}")),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            if let Some(text) = text {
                *i.value = Expr::Value(ast::Value::SingleQuotedString(text).with_empty_span());
            }
        }
        if let Expr::Function(f) = x {
            let name = crate::text::object(&f.name);
            if let FunctionArguments::List(l) = &mut f.args {
                if matches!(name.as_str(), "from_csv" | "from_xml" | "from_json") {
                    l.args.truncate(1);
                }
                // (`from_unixtime(x)` is named with Spark's default format, which the call does not give)
                if name == "from_unixtime" && l.args.len() == 1 {
                    l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ast::Ident::new("yyyy-MM-dd HH:mm:ss")))));
                }
                // (`percentile(col, 0.5)` is named with its default frequency, 1: `percentile(col, 0.5, 1)`)
                if name == "percentile" && l.args.len() == 2 {
                    l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ast::Ident::new("1")))));
                }
                let (parts, seconds) = match name.as_str() {
                    "make_dt_interval" => (4, true),
                    "make_interval" | "try_make_interval" => (7, true),
                    "make_ym_interval" => (2, false),
                    _ => (0, false),
                };
                for k in l.args.len()..parts {
                    let zero = if seconds && k + 1 == parts { "0.000000" } else { "0" }; // (the last part is the seconds, where it is)
                    l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ast::Ident::new(zero)))));
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    named.to_string()
}

/// A decimal as Spark prints it: its whole part without leading zeros (`01.5` is `1.5`), its places as they are.
fn decimal(n: &str) -> String {
    let (whole, places) = n.split_at(n.find('.').unwrap_or(n.len()));
    let whole = whole.trim_start_matches('0');
    format!("{}{places}", if whole.is_empty() { "0" } else { whole })
}

/// Spark's LIKE and ILIKE pattern as a literal, with the escape `\` (its default): an escape before a character other than
/// `_`, `%` or `\` is Spark's error, `[INVALID_FORMAT.ESC_IN_THE_MIDDLE]`, and an escape at the pattern's end, with nothing
/// after it, is `[INVALID_FORMAT.ESC_AT_THE_END]`. A pattern from a column is not read here.
fn esc_in_middle(pattern: &Expr) -> Result<()> {
    let Expr::Value(v) = pattern else { return Ok(()) };
    let ast::Value::SingleQuotedString(s) = &v.value else { return Ok(()) };
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            continue;
        }
        match chars.next() {
            Some(next) if !matches!(next, '_' | '%' | '\\') => {
                bail!(crate::codes::coded("42601", format!("[INVALID_FORMAT.ESC_IN_THE_MIDDLE] The format is invalid: '{s}'. The escape character is not allowed to precede '{next}'.")))
            }
            Some(_) => {}
            None => bail!(crate::codes::coded("42601", format!("[INVALID_FORMAT.ESC_AT_THE_END] The format is invalid: '{s}'. The escape character is not allowed to end with."))),
        }
    }
    Ok(())
}

/// Spark's `json_tuple(json, 'f1', 'f2', …)` in a select's list: one column each, `c0`, `c1`, … (Spark's generator, as
/// pondra.spark's `F.json_tuple` writes it).
fn json_tuples(s: &mut ast::Select) -> Result<()> {
    let mut items = Vec::with_capacity(s.projection.len());
    for item in std::mem::take(&mut s.projection) {
        match tuple_columns(&item)? {
            Some(columns) => items.extend(columns),
            None => items.push(item),
        }
    }
    s.projection = items;
    Ok(())
}

/// The columns of a `json_tuple` item (None where the item is none): each field's text, a string unquoted, and any other value
/// as Spark's JSON writer writes it (`json::SparkJsonText`: a number re-written, an object or an array compact), and NULL where
/// the field is missing or null, or the JSON is no object.
fn tuple_columns(item: &SelectItem) -> Result<Option<Vec<SelectItem>>> {
    let SelectItem::UnnamedExpr(Expr::Function(f)) = item else { return Ok(None) };
    let FunctionArguments::List(l) = &f.args else { return Ok(None) };
    if f.name.0.len() != 1 || crate::text::object(&f.name) != "json_tuple" {
        return Ok(None);
    }
    let texts: Vec<String> = l.args.iter().map(|a| crate::text::print(a)).collect();
    let [json, fields @ ..] = &texts[..] else { bail!("json_tuple(json, 'f1', …): a JSON text and its fields") };
    if fields.is_empty() {
        bail!("json_tuple(json, 'f1', …): at least one field, as a text literal");
    }
    let gate = format!("(json_length({json}) IS NOT NULL AND left(ltrim({json}), 1) = '{{')"); // (an object, not a scalar or text that is no JSON)
    let mut columns = vec![];
    for (i, field) in fields.iter().enumerate() {
        let raw = format!("json_get_json({json}, {field})");
        let value = format!("(CASE WHEN left({raw}, 1) = '\"' THEN json_get_str({json}, {field}) ELSE spark_json_text({raw}) END)");
        let column = expr(&format!("CAST((CASE WHEN {gate} THEN {value} END) AS VARCHAR)"))?;
        columns.push(SelectItem::ExprWithAlias { expr: column, alias: ast::Ident::new(format!("c{i}")) });
    }
    Ok(Some(columns))
}

/// Spark's `arrays_zip(a, b, …)` as its SQL: each position's struct, its field named by its argument where that is a column,
/// else by its place from 0 (`'0'`, `'1'`, …); NULL where any array is, as Spark's is.
fn zipped(args: &[FunctionArg], texts: &[String]) -> Result<Expr> {
    let names: Vec<String> = args
        .iter()
        .enumerate()
        .map(|(i, a)| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) => id.value.clone(),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::CompoundIdentifier(parts))) => parts.last().map_or_else(|| i.to_string(), |p| p.value.clone()),
            _ => i.to_string(),
        })
        .collect();
    let fields: Vec<String> = names.iter().enumerate().map(|(i, n)| format!("'{}', __zipped['{}']", n.replace('\'', "''"), i + 1)).collect();
    let nulls: Vec<String> = texts.iter().map(|t| format!("({t}) IS NULL")).collect();
    expr(&format!(
        "(CASE WHEN {} THEN NULL ELSE array_transform(arrays_zip({}), __zipped -> named_struct({})) END)",
        nulls.join(" OR "),
        texts.join(", "),
        fields.join(", ")
    ))
}

/// Spark's DECIMAL types (`NUMERIC` and `DEC` are its names too): what a cast to a decimal names.
fn decimal_type(t: &DataType) -> bool { matches!(t, DataType::Decimal(_) | DataType::Numeric(_) | DataType::Dec(_)) }

/// Spark's integer types, the unsigned forms too (sqlparser reads them): what a cast to an integer names.
fn whole_number(t: &DataType) -> bool {
    matches!(
        t,
        DataType::TinyInt(_) | DataType::TinyIntUnsigned(_) | DataType::UTinyInt | DataType::SmallInt(_) | DataType::SmallIntUnsigned(_) | DataType::USmallInt
            | DataType::Int(_) | DataType::IntUnsigned(_) | DataType::Integer(_) | DataType::IntegerUnsigned(_) | DataType::BigInt(_) | DataType::BigIntUnsigned(_) | DataType::UBigInt
    )
}

/// Each SELECT of a query's body (through UNION and the like, not into subqueries).
fn selects(body: &mut SetExpr, f: &mut dyn FnMut(&mut ast::Select) -> Result<()>) -> Result<()> {
    match body {
        SetExpr::Select(s) => f(s),
        SetExpr::SetOperation { left, right, .. } => {
            selects(left, f)?;
            selects(right, f)
        }
        SetExpr::Query(q) => selects(&mut q.body, f),
        _ => Ok(()),
    }
}

/// A select's generators (`explode`, `posexplode`, `inline`, each one's `_outer`, and `stack(n, …)`), each alone in its
/// list, as the marker the front's pass writes out by its source's type (`generate::MARKER`): the one rule pondra.spark's
/// select calls too. An alias names its columns: `AS x`, or `AS (k, v)`.
fn generators(s: &mut ast::Select) -> Result<()> {
    for item in s.projection.iter_mut() {
        let (e, names): (&Expr, Vec<String>) = match &*item {
            SelectItem::UnnamedExpr(e) => (e, vec![]),
            SelectItem::ExprWithAlias { expr, alias } => (expr, vec![alias.value.clone()]),
            SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.iter().map(|a| a.value.clone()).collect()),
            _ => continue,
        };
        let Expr::Function(f) = e else { continue };
        let args = match &f.args {
            FunctionArguments::List(l) if f.name.0.len() == 1 && f.over.is_none() && l.duplicate_treatment.is_none() && l.clauses.is_empty() => l.args.iter().map(source_text).collect::<Vec<_>>(),
            _ => continue,
        };
        let kind = crate::text::object(&f.name);
        let marked = match (kind.as_str(), &args[..]) {
            ("explode" | "explode_outer" | "posexplode" | "posexplode_outer" | "inline" | "inline_outer", [_]) => true,
            ("stack", [_, values @ ..]) => !values.is_empty(),
            _ => false,
        };
        if !marked {
            continue;
        }
        let names = names.iter().map(|n| format!("'{}'", n.replace('\'', "''"))).collect::<Vec<_>>().join(", ");
        *item = SelectItem::UnnamedExpr(expr(&format!("{}('{kind}', make_array({names}), {})", generate::MARKER, args.join(", ")))?);
    }
    Ok(())
}

/// A generator's argument as written, its source's: `collection => x` (explode, posexplode) and `input => x` (inline) are
/// their one argument, as the positional form is.
fn source_text(a: &FunctionArg) -> String {
    match a {
        FunctionArg::Named { name, arg: FunctionArgExpr::Expr(e), .. } if matches!(name.value.to_lowercase().as_str(), "collection" | "input") => crate::text::print(e),
        a => crate::text::print(a),
    }
}

/// Spark's time windows in a select (`timewindows`): `window(time, width[, slide[, start]])` or `session_window(time, gap)`,
/// called in its list or its GROUP BY, is a column of the FROM's, `window` or `session_window`, a row's window. The FROM is
/// a select of its rows with that column: `(SELECT t.*, unnest(spark_windows(…)) AS "window" FROM t WHERE …) AS t`, a row
/// for each window a time falls in; or, grouped by a session window, `spark_sessions(…) OVER (PARTITION BY the other keys)`,
/// the sessions of each group merged, and the rows without one left out. Each call is then that column, and `window.start`
/// its field, named `start` as Spark names it. The WHERE goes in with the FROM, so a session is of the rows it keeps. One
/// window a select, as Spark's (two would cross their rows), and not over a join, as LATERAL VIEW isn't. `windowed` gets
/// the column's name, for the query's ORDER BY.
fn time_windows(s: &mut ast::Select, windowed: &mut Vec<String>) -> Result<()> {
    let kind = |e: &Expr| match e {
        Expr::Function(f) if f.name.0.len() == 1 && f.over.is_none() && matches!(&f.args, FunctionArguments::List(_)) => {
            Some(crate::text::object(&f.name)).filter(|n| n == "window" || n == "session_window")
        }
        _ => None,
    };
    let mut calls: Vec<Expr> = vec![];
    {
        let mut find = |e: &Expr| {
            if kind(e).is_some() && !calls.contains(e) {
                calls.push(e.clone());
            }
            ControlFlow::<()>::Continue(())
        };
        let _ = crate::walk::visit_expressions(&s.projection, &mut find);
        let _ = crate::walk::visit_expressions(&s.group_by, &mut find);
    }
    let call = match &calls[..] {
        [] => return Ok(()),
        [call] => call.clone(),
        _ => bail!(crate::codes::coded("0A000", "Multiple time/session window expressions would result in a cartesian product of rows, therefore they are currently not supported.")),
    };
    let name = kind(&call).expect("a time window");
    let Expr::Function(f) = &call else { unreachable!("a call") };
    let FunctionArguments::List(l) = &f.args else { unreachable!("a call's list") };
    let args = l.args.iter().map(|a| crate::text::print(a)).collect::<Vec<_>>().join(", ");
    ensure!(s.from.len() == 1 && s.from[0].joins.is_empty(), "{name}(…) over a join or none: join in a subquery, then {name} over it");
    let grouped = matches!(&s.group_by, ast::GroupByExpr::Expressions(by, _) if by.contains(&call));
    let made = match name.as_str() {
        "window" => format!("unnest(spark_windows({args}))"),
        _ if grouped => {
            let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { unreachable!("grouped") };
            let others = by.iter().filter(|e| **e != call).map(|e| crate::text::print(e)).collect::<Vec<_>>();
            let partition = if others.is_empty() { String::new() } else { format!("PARTITION BY {}", others.join(", ")) };
            format!("spark_sessions({args}) OVER ({partition})")
        }
        _ => format!("unnest(spark_session_window({args}))"),
    };
    let rel = &mut s.from[0].relation;
    let alias = match rel {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } => Some(a.name.clone()),
        TableFactor::Table { name, alias: None, .. } => name.0.last().and_then(|p| p.as_ident()).cloned(),
        _ => None,
    };
    let all = alias.as_ref().map_or("*".to_string(), |a| format!("{a}.*"));
    let mut inner = *Parser::new(&SparkSqlDialect {}).try_with_sql(&format!("SELECT {all}, {made} AS w FROM t"))?.parse_query()?;
    let column = ast::Ident::with_quote('"', &name);
    if let SetExpr::Select(sel) = inner.body.as_mut() {
        sel.from[0].relation = rel.clone();
        sel.selection = s.selection.take();
        if let Some(SelectItem::ExprWithAlias { alias, .. }) = sel.projection.last_mut() {
            *alias = column.clone();
        }
    }
    *rel = TableFactor::Derived { lateral: false, subquery: Box::new(inner), alias: alias.map(|name| ast::TableAlias { explicit: true, name, columns: vec![], at: None }), sample: None };
    if name == "session_window" && grouped {
        s.selection = Some(Expr::IsNotNull(Box::new(Expr::Identifier(column.clone())))); // (the rows without a session)
    }
    let swap = |e: &mut Expr| {
        if *e == call {
            *e = Expr::Identifier(column.clone());
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = crate::walk::visit_expressions_mut(&mut s.projection, swap);
    let _ = crate::walk::visit_expressions_mut(&mut s.group_by, swap);
    if let Some(h) = &mut s.having {
        let _ = crate::walk::visit_expressions_mut(h, swap);
    }
    for item in s.projection.iter_mut() {
        if let SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) = item {
            if let [w, field] = &parts[..] {
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(&name) {
                    *item = SelectItem::ExprWithAlias { alias: ast::Ident::with_quote('"', &field.value), expr: Expr::CompoundIdentifier(parts.clone()) }; // (Spark names it its field)
                }
            }
        }
    }
    quote_window(&mut s.projection, &name);
    if let Some(h) = &mut s.having {
        quote_window(h, &name);
    }
    windowed.push(name);
    Ok(())
}

/// The window column's name quoted where `node` names it (`window`, `window.start`), so it reads as the column's however
/// it prints.
fn quote_window<N: ast::VisitMut>(node: &mut N, name: &str) {
    let _ = crate::walk::visit_expressions_mut(node, |e| {
        let first = match e {
            Expr::Identifier(w) => Some(w),
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => parts.first_mut(),
            _ => None,
        };
        if let Some(w) = first.filter(|w| w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name)) {
            *w = ast::Ident::with_quote('"', name);
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `posexplode(a)`'s two columns, each named and written: the position from 0, and the value; none for a NULL or empty array.
fn posexplode_of(a: &str) -> Vec<(String, String)> {
    vec![("pos".into(), format!("unnest(range(0, cardinality({a})))")), ("col".into(), format!("unnest({a})"))]
}

/// `posexplode_outer(a)`'s two columns: as posexplode's, but a NULL or empty array keeps its row, its position and value NULL.
fn posexplode_outer(a: &str) -> Vec<(String, String)> {
    let none = format!("{a} IS NULL OR cardinality({a}) = 0");
    vec![
        ("pos".into(), format!("unnest(CASE WHEN {none} THEN make_array(NULL) ELSE range(0, cardinality({a})) END)")),
        ("col".into(), format!("unnest(CASE WHEN {none} THEN make_array(NULL) ELSE {a} END)")),
    ]
}

/// `FROM t LATERAL VIEW [OUTER] explode(e) v AS x`: `FROM (SELECT t.*, explode(e) AS x FROM t) t`,
/// a view after another nested in it (two `unnest`s in one select would pair their values, not
/// cross them). `views` gets each view's name → the FROM's, for its columns' qualifiers.
fn lateral(s: &mut ast::Select, views: &mut HashMap<String, String>) -> Result<()> {
    if s.lateral_views.is_empty() {
        return Ok(());
    }
    ensure!(s.from.len() == 1 && s.from[0].joins.is_empty(), "LATERAL VIEW over a join: join in a subquery, then LATERAL VIEW over it");
    let rel = &mut s.from[0].relation;
    let alias = match rel {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } => a.name.clone(),
        TableFactor::Table { name, alias: None, .. } => name.0.last().and_then(|p| p.as_ident()).cloned().context("a table's name")?,
        _ => bail!("LATERAL VIEW over this FROM: name it (… AS t)"),
    };
    for v in std::mem::take(&mut s.lateral_views) {
        let Expr::Function(f) = &v.lateral_view else { bail!("LATERAL VIEW {}: a generator function, explode(…)", v.lateral_view) };
        let name = crate::text::object(&f.name);
        ensure!(["explode", "explode_outer", "posexplode", "posexplode_outer"].contains(&name.as_str()), "LATERAL VIEW {name}: Pondra takes explode and posexplode (and their _outer) of an array");
        let posexplode = name.starts_with("pos");
        // (a map's entry is two columns, key and value: one more name than an array's element takes)
        let map = v.lateral_col_alias.len() == if posexplode { 3 } else { 2 };
        ensure!(map || v.lateral_col_alias.len() == if posexplode { 2 } else { 1 }, "LATERAL VIEW {} {} AS …: {}",
            v.lateral_view, v.lateral_view_name, if posexplode { "its position and value (two names), or a map's position, key and value (three)" } else { "one name, or a map's key and value (two)" });
        views.insert(v.lateral_view_name.to_string().to_lowercase(), alias.value.clone());
        let mut call = v.lateral_view.clone();
        if v.outer {
            if let Expr::Function(f) = &mut call {
                f.name = ast::ObjectName::from(vec![ast::Ident::new(if posexplode { "posexplode_outer" } else { "explode_outer" })]);
            }
        }
        let _ = crate::walk::visit_expressions_mut(&mut call, |e| {
            if let Expr::CompoundIdentifier(parts) = e {
                if let [view, _] = &mut parts[..] {
                    if let Some(to) = views.get(&view.value.to_lowercase()) {
                        *view = ast::Ident::new(to); // (an earlier view's column)
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
        let made = match &call {
            Expr::Function(f) if map => {
                let FunctionArguments::List(l) = &f.args else { bail!("LATERAL VIEW {call}: {name} of a map") };
                let [a] = &l.args[..] else { bail!("LATERAL VIEW {call}: {name} of one map") };
                let a = crate::text::print(a);
                let kind = format!("{}{}", name.trim_end_matches("_outer"), if v.outer || name.ends_with("_outer") { "_outer" } else { "" });
                let columns = if posexplode { &[generate::POS, generate::KEY, generate::VALUE][..] } else { &[generate::KEY, generate::VALUE][..] };
                let rows = format!("unnest({}({a}, '{kind}'))", generate::NAME); // (one unnest: its fields paired row by row)
                columns.iter().zip(&v.lateral_col_alias).map(|(c, name)| format!("get_field({rows}, '{c}') AS {name}")).collect::<Vec<_>>().join(", ")
            }
            Expr::Function(f) if posexplode => {
                let FunctionArguments::List(l) = &f.args else { bail!("LATERAL VIEW {call}: posexplode of an array") };
                let [a] = &l.args[..] else { bail!("LATERAL VIEW {call}: posexplode of one array") };
                let a = crate::text::print(a);
                let parts = if v.outer || name.ends_with("_outer") { posexplode_outer(&a) } else { posexplode_of(&a) };
                parts.into_iter().zip(&v.lateral_col_alias).map(|((_, e), name)| format!("{e} AS {name}")).collect::<Vec<_>>().join(", ")
            }
            // (an array's element: its `unnest`, as the turn writes explode, so a select's own generator rule, which plans
            // the source's type, isn't needed here)
            Expr::Function(f) => {
                let FunctionArguments::List(l) = &f.args else { bail!("LATERAL VIEW {call}: explode of an array") };
                let [a] = &l.args[..] else { bail!("LATERAL VIEW {call}: explode of one array") };
                let a = crate::text::print(a);
                let rows = match crate::text::object(&f.name).as_str() {
                    "explode_outer" => format!("unnest(CASE WHEN cardinality({a}) > 0 THEN {a} ELSE make_array(NULL) END)"),
                    _ => format!("unnest({a})"),
                };
                format!("{rows} AS {}", v.lateral_col_alias[0])
            }
            _ => format!("{} AS {}", crate::text::print(&call), v.lateral_col_alias[0]),
        };
        // (read as `print` writes, a quote doubled and a backslash itself: Spark's own reading would take `\'` as a quote)
        let mut inner = *crate::parsed::query(&format!("SELECT {alias}.*, {made} FROM t"))?;
        if let SetExpr::Select(sel) = inner.body.as_mut() {
            sel.from[0].relation = rel.clone();
        }
        *rel = TableFactor::Derived { lateral: false, subquery: Box::new(inner), alias: Some(ast::TableAlias { explicit: true, name: alias.clone(), columns: vec![], at: None }), sample: None };
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The values of the single-quoted literals a Spark text reads to, in order.
    fn literals(s: &str) -> Vec<String> {
        let mut values = vec![];
        let _ = crate::walk::visit_expressions(&super::statements(s).unwrap(), |e| {
            if let super::ast::Expr::Value(v) = e {
                if let super::ast::Value::SingleQuotedString(t) = &v.value {
                    values.push(t.clone());
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        values
    }

    #[test]
    fn a_spark_rewrite_keeps_a_literals_doubled_quotes() {
        let want = literals("SELECT 'a''''b' AS x");
        assert_eq!(want.len(), 1);
        for s in [
            "SELECT 'a''''b' / 2 AS x FROM t",
            "SELECT 'a''''b' <=> x AS x FROM t",
            "SELECT CAST('a''''b' AS STRING) AS x FROM t",
            "SELECT ifnull(s, 'a''''b') AS x FROM t",
        ] {
            assert_eq!(literals(s), want, "{s}");
        }
    }

    #[test]
    fn spark_becomes_pondra() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q(r#"SELECT "a", `b c` FROM t WHERE !x AND y <=> 1"#), r#"SELECT 'a' AS "a", `b c` FROM t WHERE NOT x AND (y) IS NOT DISTINCT FROM (1)"#);
        assert_eq!(q("SELECT 5 ^ 3 AS x"), "SELECT ((5) XOR (3)) AS x"); // (Spark's XOR, not Pondra's power, D1)
        // (a select's generator: the marker its columns are written out from, by the source's type, `generate::MARKER`)
        assert_eq!(q("SELECT explode(xs) FROM t"), "SELECT spark_generator('explode', make_array(), xs) FROM t");
        assert_eq!(q("SELECT explode(m) AS (k, v), inline_outer(s) AS x FROM t"), "SELECT spark_generator('explode', make_array('k', 'v'), m), spark_generator('inline_outer', make_array('x'), s) FROM t");
        // (the named source of a generator, `collection =>` or `input =>`, is its one argument: the positional form's marker)
        assert_eq!(q("SELECT explode(collection => array(10, 20)), inline_outer(input => xs) FROM t"), "SELECT spark_generator('explode', make_array(), array(CAST(10 AS INT), CAST(20 AS INT))), spark_generator('inline_outer', make_array(), xs) FROM t");
        assert_eq!(q("SELECT 1e10 AS d, -2.5E-3 AS e, 2.5 AS m, 1e300 AS h FROM t"), "SELECT CAST('1e10' AS DOUBLE) AS d, -CAST('2.5E-3' AS DOUBLE) AS e, 2.5 AS m, CAST('1e300' AS DOUBLE) AS h FROM t"); // (a number's own `-` stays its own, a DOUBLE's written as a cast too)
        assert_eq!(q("SELECT MAP() AS m, map(1, 2) AS n FROM VALUES (map()) AS t(x)"), "SELECT map(make_array(), make_array()) AS m, map(1, 2) AS n FROM (VALUES (map(make_array(), make_array()))) AS t (x)"); // (an empty map)
        // (try_to_timestamp: the text in a pattern is NULL where it reads as none, else as `try_to_timestamp(x)` reads it: TRY_CAST)
        assert_eq!(q("SELECT try_to_timestamp('2016-12-31', 'yyyy-MM-dd') AS t, try_to_timestamp(s) AS u FROM t"),
            "SELECT spark_try_timestamp('2016-12-31', 'UTC', 'yyyy-MM-dd') AS t, (CASE WHEN TRY_CAST(s AS TIMESTAMP) IS NULL THEN NULL ELSE spark_timestamp(s, 'UTC') END) AS u FROM t");
        assert_eq!(q("SELECT id FROM RANGE(10)"), "SELECT id FROM (SELECT value AS id FROM range(10)) AS range"); // (Spark's range: `id`)
        // (an array's [i] from 0, ANSI's error past its end: spark_subscript; a name in quotes, a struct's field, as it is)
        assert_eq!(q("SELECT a[0] AS x, a[1][i + 1] AS y, m['k'] AS z, s['f'].g AS w FROM t"),
                   "SELECT spark_subscript(a, 0) AS x, spark_subscript(spark_subscript(a, 1), spark_add(i, 1)) AS y, m['k'] AS z, s['f'].g AS w FROM t");
        // (grouping_id(): the GROUP BY's columns, each once, named as Spark names it; decode's CASE form, NULL matching NULL)
        assert_eq!(q("SELECT c2, grouping_id(), grouping_id(c3) AS g FROM t GROUP BY CUBE(c2, c3)"),
            r#"SELECT c2, CAST(grouping(c2, c3) AS BIGINT) AS "grouping_id()", CAST(grouping(c3) AS BIGINT) AS g FROM t GROUP BY CUBE (c2, c3)"#);
        assert_eq!(q("SELECT decode(x, 1, 'one', NULL, 'none', 'other') AS d, decode(b, 'UTF-8') AS s FROM t"),
            "SELECT CASE WHEN (x) IS NOT DISTINCT FROM (1) THEN 'one' WHEN (x) IS NOT DISTINCT FROM (NULL) THEN 'none' ELSE 'other' END AS d, spark_decode(b, 'UTF-8') AS s FROM t");
        assert!(super::statements("SELECT grouping_id() FROM t").unwrap_err().to_string().contains("GROUP BY"));
        assert!(super::statements("DELETE t FROM t JOIN c ON c.id = t.id").unwrap_err().to_string().contains("Spark's DELETE is DELETE FROM t WHERE")); // (MySQL's)
        // (a GROUP BY's `a DIV 2` is turned as anywhere else: it was printed and read again with Pondra's grammar, which
        // refused DIV, 12-07)
        assert_eq!(q("SELECT count(*) AS n FROM t GROUP BY a DIV 2"), "SELECT count(*) AS n FROM t GROUP BY CAST(pondra_truncate((a) / (2)) AS BIGINT)");
        assert!(q("SELECT a DIV 2 AS d, grouping_id() AS g FROM t GROUP BY a DIV 2").ends_with("GROUP BY CAST(pondra_truncate((a) / (2)) AS BIGINT)"));
        assert_eq!(q("SELECT r.id FROM range(0, 10, 2, 4) AS r JOIN my.range(3) ON true"), "SELECT r.id FROM (SELECT value AS id FROM range(0, 10, 2)) AS r JOIN my.range(3) ON true");
        assert_eq!(q("SELECT a DIV 2 AS h FROM t"), "SELECT CAST(pondra_truncate((a) / (2)) AS BIGINT) AS h FROM t");
        assert_eq!(q("SELECT a DIV 2 > 0 AS h FROM t"), "SELECT CAST(pondra_truncate((a) / (2)) AS BIGINT) > 0 AS h FROM t"); // (DIV binds as `*`)
        for sql in ["SELECT a DIV 2 * 3 AS h FROM t", "SELECT 1 + a DIV 2 AS h FROM t"] {
            assert!(q(sql).contains("pondra_truncate((a) / (2))"), "{sql}: {}", q(sql)); // (`(a DIV 2) * 3`, `1 + (a DIV 2)`)
        }
        assert_eq!(q("SELECT int(a) AS i, FLOAT('NaN') AS f, string(a / 2) AS s, decimal(a) AS d, my.int(a) AS m, int(a, b) AS n FROM t"), // (a type's name, called: a cast)
            "SELECT CAST(pondra_truncate(a) AS INT) AS i, CAST('NaN' AS REAL) AS f, CAST(spark_cast_text(spark_divide(a, 2)) AS STRING) AS s, CAST(a AS DECIMAL(10,0)) AS d, my.int(a) AS m, int(a, b) AS n FROM t");
        // (a DECIMAL and a DOUBLE Spark gives one type widen to a DOUBLE: a VALUES column, an array's, a map's keys or values, if's)
        assert_eq!(q("SELECT * FROM VALUES (0.0), (FLOAT('NAN')), (NULL), (-1.5) AS t(v)"), "SELECT * FROM (VALUES (CAST(0.0 AS DOUBLE)), (CAST('NAN' AS REAL)), (NULL), (CAST(-1.5 AS DOUBLE))) AS t (v)");
        assert_eq!(q("VALUES (0.5, 1), (PI() / 4, 2.5)"), "VALUES (CAST(0.5 AS DOUBLE), 1), (spark_divide(PI(), 4), 2.5)");
        assert_eq!(q("SELECT array(0.5, 1e300) AS a, map(1, 0.5, 2.5, double(1)) AS m, if(c, 0.5, 1 / 2) AS i, array(1, 0.5) AS w FROM t"),
            "SELECT array(CAST(0.5 AS DOUBLE), CAST('1e300' AS DOUBLE)) AS a, map(1, CAST(0.5 AS DOUBLE), 2.5, CAST(1 AS DOUBLE)) AS m, if(c, CAST(0.5 AS DOUBLE), spark_divide(1, 2)) AS i, array(1, 0.5) AS w FROM t");
        assert_eq!(q("SELECT a / 2, CAST(a / b AS INT) AS i FROM t"), r#"SELECT spark_divide(a, 2) AS "a / 2", CAST(pondra_truncate(spark_divide(a, b)) AS INT) AS i FROM t"#); // (its column keeps the name Pondra's gave it)
        assert_eq!(q("SELECT CAST(a AS INT) AS i, a::BIGINT AS j, TRY_CAST(a AS SMALLINT) AS k, CAST(a AS DOUBLE) AS d, CAST(a AS STRING) AS s FROM t"),
            "SELECT CAST(pondra_truncate(a) AS INT) AS i, CAST(pondra_truncate(a) AS BIGINT) AS j, TRY_CAST(pondra_truncate(a) AS SMALLINT) AS k, CAST(a AS DOUBLE) AS d, CAST(spark_cast_text(a) AS STRING) AS s FROM t");
        assert_eq!(q("SELECT floor(d) AS f, CEIL(d) FROM t"), r#"SELECT spark_floor(d) AS f, spark_ceil(d) AS "CEIL(d)" FROM t"#);
        assert_eq!(q("SELECT year(d) AS y, dayofweek(d) AS w, DayName(d) AS n FROM t"), "SELECT spark_year(d) AS y, spark_dayofweek(d) AS w, spark_dayname(d) AS n FROM t"); // (Spark's date fields)
        assert_eq!(q("SELECT mask(a) AS m, try_element_at(a, 1) AS e FROM t"), "SELECT spark_mask(a) AS m, spark_try_element_at(a, 1) AS e FROM t"); // (Spark's functions of DataFusion-less names)
        // (Spark's rules by its names, `rules.rs`; exists of an array is its function, of a query SQL's EXISTS; a struct's fields as Spark names them)
        assert_eq!(q("SELECT count_if(a > 1) AS n, exists(b, x -> x > 1) AS e FROM t WHERE EXISTS (SELECT 1)"), "SELECT spark_count_if(a > 1) AS n, spark_exists(b, x -> x > 1) AS e FROM t WHERE EXISTS (SELECT 1 AS \"1\")");
        assert_eq!(q("SELECT struct(a, 1) AS s FROM t"), "SELECT named_struct('a', a, 'col2', 1) AS s FROM t");
        assert_eq!(q("SELECT struct(1 AS x, t.b) AS s FROM t"), "SELECT named_struct('x', 1, 'b', t.b) AS s FROM t");
        assert_eq!(super::statements(r"SELECT '\\d+' AS a, 'it\'s' AS b, 'a\_b' AS c").unwrap()[0].to_string(), r"SELECT '\d+' AS a, 'it''s' AS b, 'a\_b' AS c"); // (Spark's escapes read)
        assert_eq!(q("SELECT element_at(a, 1) AS e FROM t"), "SELECT spark_element_at(a, 1) AS e FROM t"); // (DataFusion's element_at is a map's only)
        assert_eq!(q("SELECT startswith(a, b) AS s, contains(a, b) AS c FROM t"), "SELECT spark_startswith(a, b) AS s, spark_contains(a, b) AS c FROM t"); // (and of bytes too)
        assert_eq!(q("SELECT try_add(a, b) AS s, try_divide(a, 0) AS d, try_avg(a) AS v FROM t"), "SELECT spark_try_add(a, b) AS s, spark_try_divide(a, 0) AS d, spark_try_avg(a) AS v FROM t"); // (and these: `TryArith`, `TryAvg`)
        assert_eq!(q("SELECT id, x FROM t LATERAL VIEW explode(xs) v AS x"), "SELECT id, x FROM (SELECT t.*, unnest(xs) AS x FROM t) AS t");
        // (Spark's generators of more columns than one: an `unnest` each, which DataFusion pairs row by row)
        assert_eq!(q("SELECT id, posexplode(xs / 2) FROM t"), "SELECT id, spark_generator('posexplode', make_array(), spark_divide(xs, 2)) FROM t");
        assert_eq!(q("SELECT stack(2, a, b, c) FROM t"), "SELECT spark_generator('stack', make_array(), 2, a, b, c) FROM t");
        assert_eq!(q("SELECT id, p, x FROM t LATERAL VIEW posexplode(xs) v AS p, x"),
            "SELECT id, p, x FROM (SELECT t.*, unnest(range(0, cardinality(xs))) AS p, unnest(xs) AS x FROM t) AS t");
        let outer = q("SELECT p FROM t LATERAL VIEW OUTER posexplode(xs) v AS p, x");
        assert!(outer.contains("ELSE range(0, cardinality(xs)) END) AS p, unnest(CASE WHEN xs IS NULL OR cardinality(xs) = 0 THEN make_array(NULL) ELSE xs END) AS x"), "{outer}");
        // (a map's entry, named key and value by the view's two names, or three with its position: `generate.rs`)
        assert_eq!(q("SELECT id, k, v FROM t LATERAL VIEW explode(m) e AS k, v"),
            "SELECT id, k, v FROM (SELECT t.*, get_field(unnest(spark_generate(m, 'explode')), 'key') AS k, get_field(unnest(spark_generate(m, 'explode')), 'value') AS v FROM t) AS t");
        let outer = q("SELECT p FROM t LATERAL VIEW OUTER posexplode(m) e AS p, k, v");
        assert!(outer.contains("get_field(unnest(spark_generate(m, 'posexplode_outer')), 'pos') AS p") && outer.contains("'value') AS v"), "{outer}");
        for refused in ["SELECT 1 + posexplode(xs) FROM t", "SELECT x FROM t LATERAL VIEW posexplode(xs) v AS x"] {
            assert!(super::statements(refused).is_err(), "{refused}");
        }
        assert_eq!(q("SELECT a.id, v.x FROM t a LATERAL VIEW OUTER explode(a.xs) v AS x"),
            "SELECT a.id, a.x FROM (SELECT a.*, unnest(CASE WHEN cardinality(a.xs) > 0 THEN a.xs ELSE make_array(NULL) END) AS x FROM t a) AS a");
        assert!(super::statements("SELECT * FROM a JOIN b LATERAL VIEW explode(xs) v AS x").is_err());
        assert_eq!(q("SELECT - -k AS m, - - -1 AS n, 2 - -k AS o FROM t"), "SELECT negative(negative(k)) AS m, negative(negative(-1)) AS n, spark_subtract(2, negative(k)) AS o FROM t"); // (`-x` is Spark's `negative` and `-` is `spark_subtract`, which raise on overflow; a number's own sign stays)
        assert_eq!(q("SELECT a + b AS s, a - b * c AS d, -a AS n, -1 AS m, sum(a) AS t FROM t"), "SELECT spark_add(a, b) AS s, spark_subtract(a, spark_multiply(b, c)) AS d, negative(a) AS n, -1 AS m, spark_sum(a) AS t FROM t"); // (Spark's `+`, `-`, `*`, `-x` and `sum`: `TryArith::strict`, `negative`, `sums.rs`)
        let hex = super::statements(r"SELECT X'\'' AS b").unwrap_err(); // (Spark's \' read into a hex literal: its quote would print past its end)
        assert_eq!((crate::codes::of(&hex), q("SELECT X'0aFF' AS b")), ("42601", "SELECT X'0aFF' AS b".to_string()));
        assert_eq!(q("INSERT INTO t SELECT a DIV 2 AS h FROM s WHERE b = \"x\""), "INSERT INTO t SELECT spark_stored(CAST(pondra_truncate((a) / (2)) AS BIGINT), 'UTC') AS h FROM s WHERE b = 'x'"); // (a statement's queries are turned too, and what it writes marked: `zones::written`)
    }

    /// Spark's shifts are its shift functions, looser than `+` and `-` and tighter than `&` and the comparisons (`1 + 2 << 1`
    /// is 6). Each function's name is the one Spark's own map gives it, as written out.
    #[test]
    fn spark_shifts_are_functions() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let shifted = q("SELECT 2 << 1 AS a, 4 >> 1 AS b, 4 >>> 1 AS c FROM t");
        assert!(shifted.contains("shiftleft(2, 1) AS a") && shifted.contains("shiftright(4, 1) AS b") && shifted.contains("shiftrightunsigned(4, 1) AS c"), "{shifted}");
        assert!(q("SELECT 1 + 2 << 1 AS d FROM t").contains("shiftleft(spark_add(1, 2), 1) AS d"), "{}", q("SELECT 1 + 2 << 1 AS d FROM t"));
        assert!(q("SELECT 1 << 2 = 4 AS e FROM t").contains("shiftleft(1, 2) = 4 AS e"), "{}", q("SELECT 1 << 2 = 4 AS e FROM t"));
        assert!(q("SELECT 1 << 2 & 3 AS f FROM t").contains("(shiftleft(1, 2)) & 3 AS f"), "{}", q("SELECT 1 << 2 & 3 AS f FROM t"));
    }

    /// Spark's `X '1010'`, with a space, is the hex literal `X'1010'` (bytes), where the text is hex digits; `x` alone and a
    /// name stay as they are.
    #[test]
    fn hex_literals_with_a_space() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let hex = q("SELECT bitmap_count(X '1010') AS n FROM VALUES (X '10'), (x '20') AS t(c)");
        assert!(hex.contains("(X'1010') AS n") && hex.contains("(X'10'), (X'20')"), "{hex}");
        assert_eq!(q("SELECT x FROM t"), "SELECT x FROM t");
        assert_eq!(q("SELECT X'0a' AS h"), "SELECT X'0a' AS h");
    }

    /// Spark's FLOAT is a REAL wherever it is written: in a cast, nested in one, as a header's cast, and in a table's columns.
    #[test]
    fn float_is_a_real_in_spark() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        for sql in [
            "SELECT CAST(a AS ARRAY<FLOAT>) AS x, CAST(a AS STRUCT<a: FLOAT>) AS y, CAST(a AS MAP<STRING, FLOAT>) AS z FROM t",
            "SELECT TRY_CAST(a AS FLOAT) AS w FROM t",
            "CREATE TABLE t (a FLOAT, b ARRAY<FLOAT>, c STRUCT<d: FLOAT>)",
            "ALTER TABLE t ADD COLUMN c FLOAT",
            "ALTER TABLE t ALTER COLUMN c TYPE FLOAT",
        ] {
            let out = q(sql);
            assert!(out.contains("REAL") && !out.contains("FLOAT"), "{sql}: {out}");
        }
        // (the header is Spark's text, as it was written: the cast itself is a REAL)
        assert_eq!(q("SELECT CAST(1.5 AS FLOAT) FROM t"), r#"SELECT CAST(1.5 AS REAL) AS "CAST(1.5 AS FLOAT)" FROM t"#);
    }

    /// Spark's number suffixes, where the letters touch the number, are casts (`0.5d` a DOUBLE, `1Y` a TINYINT, `1.5BD` a
    /// DECIMAL); `SELECT 1 d` is the column d.
    #[test]
    fn number_suffixes_are_casts() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT 0.5d AS a, 1F AS b, 1.5BD AS c, 2D AS e FROM t"), "SELECT CAST(0.5 AS DOUBLE) AS a, CAST(1 AS REAL) AS b, CAST(1.5 AS DECIMAL(2,1)) AS c, CAST(2 AS DOUBLE) AS e FROM t");
        assert_eq!(q("SELECT 1Y AS y, 1S AS s FROM t"), "SELECT CAST(1 AS TINYINT) AS y, CAST(1 AS SMALLINT) AS s FROM t");
        assert_eq!(q("SELECT 1L AS l FROM t"), "SELECT CAST(1 AS BIGINT) AS l FROM t");
        // (a minus over a suffixed number folds into the cast of the negative: Spark's `-128Y` is TINYINT -128, not an overflow)
        assert_eq!(q("SELECT -128Y AS y, -32768S AS s, -9223372036854775808L AS l, -1Y AS one, - 5L AS five FROM t"), "SELECT CAST(-128 AS TINYINT) AS y, CAST(-32768 AS SMALLINT) AS s, CAST(-9223372036854775808 AS BIGINT) AS l, CAST(-1 AS TINYINT) AS one, CAST(-5 AS BIGINT) AS five FROM t");
        assert_eq!(q("SELECT -(1Y) AS n FROM t"), "SELECT -(CAST(1 AS TINYINT)) AS n FROM t");
        // (a minus over a cast written out is a minus over it, which overflows as Spark's ANSI cast does: 12-09 audit L7)
        assert_eq!(q("SELECT -CAST(128 AS TINYINT) AS n, 2 * -128Y AS m, a -1Y AS d FROM t"), "SELECT -CAST(128 AS TINYINT) AS n, spark_multiply(2, CAST(-128 AS TINYINT)) AS m, spark_subtract(a, CAST(1 AS TINYINT)) AS d FROM t");
        assert_eq!(q("SELECT 1 d, 1 AS e FROM t"), "SELECT 1 AS d, 1 AS e FROM t");
    }

    /// Spark's raw strings, `r'…'` and `r"…"`, have no escapes (`r'\d'` is `\d`); a string holding `r'` is as it is.
    #[test]
    fn raw_strings_have_no_escapes() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q(r#"SELECT r'\d' AS d, R'(\d+)-(\d+)' AS e, r"it's" AS f FROM t"#), r#"SELECT '\d' AS d, '(\d+)-(\d+)' AS e, 'it''s' AS f FROM t"#);
        assert_eq!(q(r#"SELECT s RLIKE r'(\d+)-(\d+)' AS m FROM t"#), r#"SELECT regexp_like(s, '(\d+)-(\d+)', 'p') AS m FROM t"#);
        assert_eq!(q("SELECT 'a r' AS s, 'x' AS t FROM bar"), "SELECT 'a r' AS s, 'x' AS t FROM bar");
        assert_eq!(q("SELECT 'it''s r' AS s FROM t"), "SELECT 'it''s r' AS s FROM t");
    }

    /// Spark's `trim(BOTH FROM s)`, `LEADING` and `TRAILING` too, trims the spaces: the space written out as the character.
    #[test]
    fn trim_without_a_character() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT trim(BOTH FROM '    SparkSQL   ') AS t FROM t"), "SELECT TRIM(BOTH ' ' FROM '    SparkSQL   ') AS t FROM t");
        assert_eq!(q("SELECT trim(LEADING FROM s) AS l, trim(TRAILING FROM s) AS r FROM t"), "SELECT TRIM(LEADING ' ' FROM s) AS l, TRIM(TRAILING ' ' FROM s) AS r FROM t");
    }

    /// Spark's interval of several unquoted units (`interval 5 days 3 hours 7 minutes`) is one interval of its text; a single
    /// pair (`interval 2 month`) stays as it reads.
    #[test]
    fn unit_pairs_are_one_interval() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT interval 5 days 3 hours 7 minutes AS d FROM t"), "SELECT INTERVAL '5 days 3 hours 7 minutes' AS d FROM t");
        assert_eq!(q("SELECT interval 5 hours 30 seconds 1 milliseconds 1 microseconds AS i FROM t"), "SELECT INTERVAL '5 hours 30 seconds 1 milliseconds 1 microseconds' AS i FROM t");
        assert_eq!(q("SELECT interval 2 month AS i FROM t"), "SELECT INTERVAL 2 MONTH AS i FROM t");
    }

    /// Spark's `'y-m' YEAR TO MONTH` and `'d h:m:s.f' DAY TO SECOND` are intervals of their parts (a sign negating each);
    /// a negative single unit (`INTERVAL -'100' YEAR`) is its text with the sign.
    #[test]
    fn year_month_and_day_second_intervals() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT INTERVAL '2021-11' YEAR TO MONTH AS m FROM t"), "SELECT INTERVAL '2021 years 11 months' AS m FROM t");
        assert_eq!(q("SELECT interval '0-1' year to month AS m FROM t"), "SELECT INTERVAL '0 years 1 months' AS m FROM t");
        assert_eq!(q("SELECT INTERVAL -'1-1' YEAR TO MONTH AS m FROM t"), "SELECT INTERVAL '-1 years -1 months' AS m FROM t");
        assert_eq!(q("SELECT INTERVAL (3) DAY AS d FROM t"), "SELECT INTERVAL 3 DAY AS d FROM t"); // (its own print reads as the type INTERVAL(3))
        assert_eq!(q("SELECT INTERVAL '123 23:55:59.002001' DAY TO SECOND AS s FROM t"), "SELECT INTERVAL '123 days 23 hours 55 minutes 59.002001 seconds' AS s FROM t");
        assert!(q("SELECT sign(INTERVAL -'100' YEAR) AS s FROM t").contains("(INTERVAL '-100' YEAR) AS s FROM t"), "{}", q("SELECT sign(INTERVAL -'100' YEAR) AS s FROM t"));
    }

    /// Spark's interval functions at Spark SQL's door (`intervals.rs`): `date_part`, `datepart` and `extract` read an
    /// interval's field as `spark_date_part`, `abs` and `sign` take it, `DIV` of an interval literal is `spark_interval_div`
    /// (a number's DIV stays as it was), and `sequence` steps dates by the interval.
    #[test]
    fn spark_s_interval_functions_at_the_door() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let days = q("SELECT date_part('MINUTE', INTERVAL '123 23:55:59.002001' DAY TO SECOND) AS m, datepart('days', interval 5 days 3 hours 7 minutes) AS d FROM t");
        assert!(days.contains("spark_date_part('MINUTE', INTERVAL '123 days 23 hours 55 minutes 59.002001 seconds') AS m"), "{days}");
        assert!(days.contains("spark_date_part('days', INTERVAL '5 days 3 hours 7 minutes') AS d"), "{days}");
        let extracted = q("SELECT extract(MONTH FROM INTERVAL '2021-11' YEAR TO MONTH) AS e FROM t");
        assert!(extracted.contains("spark_date_part('MONTH', INTERVAL '2021 years 11 months') AS e"), "{extracted}");
        assert!(q("SELECT abs(INTERVAL -'1-1' YEAR TO MONTH) AS a, signum(INTERVAL -'100' YEAR) AS s FROM t").contains("spark_abs(") );
        assert!(q("SELECT signum(INTERVAL -'100' YEAR) AS s FROM t").contains("spark_sign("));
        assert!(q("SELECT INTERVAL '1-1' YEAR TO MONTH div INTERVAL '-1' MONTH AS d FROM t").starts_with("SELECT spark_interval_div(INTERVAL '1 years 1 months', "));
        assert!(q("SELECT sequence(to_date('2018-01-01'), to_date('2018-03-01'), interval 1 month) AS s FROM t").contains("spark_sequence("));
    }

    /// Spark's answers at this door, each one's SQL as the turn writes it (the rules' own SQL is written in the front's pass,
    /// tested in `rules.rs`): an interval's sign goes into its quoted text and `from_json` is named by its text alone, so a
    /// reference by that name finds the column (the `"`s in it doubled); `ifnull` and `nvl` are a coalesce; a cast of a
    /// nested value to STRING is `spark_cast_text`; `typeof` and `try_add` read a whole-number literal as an INT; `arrays_zip`
    /// names its fields by column; `json_tuple` is a column per field, `c0`, `c1`. A LIKE's literal escape is checked.
    #[test]
    fn spark_s_answers_at_the_door() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert!(q("SELECT abs(INTERVAL -'1-1' YEAR TO MONTH) FROM t").contains(r#"AS "abs(INTERVAL '-1-1' YEAR TO MONTH)""#), "{}", q("SELECT abs(INTERVAL -'1-1' YEAR TO MONTH) FROM t"));
        let json = q("SELECT from_json('{\"time\":\"26/08/2015\"}', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy')) FROM t");
        assert!(json.contains(r#"AS "from_json({""time"":""26/08/2015""})""#), "{json}");
        assert!(q("SELECT nvl(x, 1) FROM t").contains("coalesce(x, 1)"), "{}", q("SELECT nvl(x, 1) FROM t"));
        assert!(q("SELECT CAST(s AS STRING) AS t FROM t2").contains("CAST(spark_cast_text(s) AS STRING) AS t"), "{}", q("SELECT CAST(s AS STRING) AS t FROM t2"));
        // (`||` is `concat`, a chain of them one call)
        assert_eq!(q("SELECT a || '-' || (b || c) || concat(d, 'x') AS t FROM t2"), "SELECT spark_concat(a, '-', spark_concat(b, c), spark_concat(d, 'x')) AS t FROM t2");
        // (TRY_ kept; a cast of a column with no alias is named the column, as Spark names it)
        assert_eq!(q("SELECT TRY_CAST(b AS STRING), CAST(t2.s AS STRING) FROM t2"), r#"SELECT TRY_CAST(spark_cast_text(b) AS STRING) AS "b", CAST(spark_cast_text(t2.s) AS STRING) AS "s" FROM t2"#);
        let typed = q("SELECT typeof(1) AS a, try_add(2147483647, 1) AS b FROM t");
        assert!(typed.contains("spark_typeof(CAST(1 AS INT)) AS a") && typed.contains("CAST(2147483647 AS INT)"), "{typed}");
        let zip = q("SELECT arrays_zip(a, b) FROM t");
        assert!(zip.contains("arrays_zip(a, b)") && zip.contains("named_struct('a', __zipped['1'], 'b', __zipped['2'])"), "{zip}");
        let tuple = q("SELECT json_tuple(j, 'a', 'b') FROM t");
        assert!(tuple.contains("AS c0") && tuple.contains("AS c1") && !tuple.contains("json_tuple"), "{tuple}");
        // (a look-alike: a plain column's name and a plain cast, as they were)
        assert_eq!(q("SELECT a, CAST(a AS INT) FROM t"), r#"SELECT a, CAST(pondra_truncate(a) AS INT) AS "CAST(a AS INT)" FROM t"#);
    }

    /// Spark's LIKE and ILIKE: a literal pattern whose escape (`\`) comes before a character other than `_`, `%` or `\` raises
    /// `[INVALID_FORMAT.ESC_IN_THE_MIDDLE]`, as Spark's `'%SystemDrive%\Users\John' like '\%SystemDrive\%\\Users%'` does; the
    /// valid escapes stay as they are, and a pattern from a column is not read here.
    #[test]
    fn a_like_pattern_s_escape_is_checked_where_it_is_written() {
        use datafusion::sql::sqlparser::ast::{Expr, Value};
        let lit = |s: &str| Expr::Value(Value::SingleQuotedString(s.into()).with_empty_span());
        let refused = super::esc_in_middle(&lit(r"\%SystemDrive\%\Users%")).unwrap_err().to_string();
        assert!(refused.contains("[INVALID_FORMAT.ESC_IN_THE_MIDDLE]"), "{refused}");
        assert!(super::esc_in_middle(&lit(r"\%a\_b\\c\%%")).is_ok());
        assert!(super::esc_in_middle(&lit("a plain pattern%")).is_ok());
        assert!(super::esc_in_middle(&Expr::Identifier(datafusion::sql::sqlparser::ast::Ident::new("p"))).is_ok()); // (a column's pattern: as it is)
        // (an escape that ends the pattern, with nothing after it, is `ESC_AT_THE_END`; an escaped backslash is the valid one)
        let ends = super::esc_in_middle(&lit(r"ab\")).unwrap_err().to_string();
        assert!(ends.contains("[INVALID_FORMAT.ESC_AT_THE_END]"), "{ends}");
        assert!(super::esc_in_middle(&lit(r"ab\\")).is_ok());
        assert!(super::esc_in_middle(&lit(r"ab\\\")).is_err());
        // (Spark's string `'ab\\'` is the pattern `ab\`, refused at the door, LIKE and ILIKE alike; `'ab\\\\'` is `ab\\`)
        for op in ["LIKE", "ILIKE"] {
            assert!(super::statements(&format!(r"SELECT 'abc' {op} 'ab\\' AS m FROM t")).unwrap_err().to_string().contains("[INVALID_FORMAT.ESC_AT_THE_END]"));
            assert!(super::statements(&format!(r"SELECT 'abc' {op} 'ab\\\\' AS m FROM t")).is_ok());
        }
    }

    /// Spark's answers for four more forms: an interval literal whose units are all in its text (`interval '1 months'`) reads,
    /// as the ones with a unit after it did; `json_tuple` gives a value as Spark's JSON writer does (`spark_json_text`), a
    /// string unquoted; `string(x)` and a CHAR(n) or VARCHAR(n) cast are a cast to STRING (a struct's Spark text); and a
    /// one-argument `from_unixtime` is named with Spark's default format.
    #[test]
    fn spark_s_forms_read_as_spark_reads_them() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT interval '1 months' AS i FROM t"), "SELECT INTERVAL '1 months' AS i FROM t");
        assert_eq!(q("SELECT INTERVAL '2147483647 months' AS i FROM t"), "SELECT INTERVAL '2147483647 months' AS i FROM t");
        assert_eq!(q("SELECT INTERVAL '1 day 2 hours' AS i FROM t"), "SELECT INTERVAL '1 day 2 hours' AS i FROM t");
        // (the look-alikes, a unit after the literal, read as they did)
        assert_eq!(q("SELECT INTERVAL '1' DAY AS i FROM t"), "SELECT INTERVAL '1' DAY AS i FROM t");
        assert_eq!(q("SELECT INTERVAL 1 DAY AS i FROM t"), "SELECT INTERVAL 1 DAY AS i FROM t");
        assert_eq!(q("SELECT INTERVAL '1 2:03:04' DAY TO SECOND AS s FROM t"), "SELECT INTERVAL '1 days 2 hours 03 minutes 04 seconds' AS s FROM t");
        assert_eq!(q("SELECT INTERVAL '1' DAY + d AS i FROM t"), "SELECT spark_add(INTERVAL '1' DAY, d) AS i FROM t");
        // (json_tuple: a string field is its text, read as it was; any other value is Spark's writer's text)
        let tuple = q("SELECT json_tuple(j, 'a', 'b') FROM t");
        assert!(tuple.contains("json_get_str(j, 'a')") && tuple.contains("spark_json_text(json_get_json(j, 'b'))"), "{tuple}");
        // (`string(x)` and a CHAR or VARCHAR cast: a STRING cast of `spark_cast_text`, which takes no length; the names stay)
        assert_eq!(q("SELECT string(x) AS s, CAST(x AS VARCHAR(3)) AS v, TRY_CAST(x AS CHAR(2)) AS c FROM t"),
            "SELECT CAST(spark_cast_text(x) AS STRING) AS s, CAST(spark_cast_text(x) AS STRING) AS v, TRY_CAST(spark_cast_text(x) AS STRING) AS c FROM t");
        let named = q("SELECT string(x), CAST(x AS CHAR(2)) FROM t");
        assert!(named.contains(r#"AS "string(x)""#) && named.contains(r#"CAST(spark_cast_text(x) AS STRING) AS "x""#), "{named}");
        // (from_unixtime(x) is named with Spark's default format, which the call leaves out; a format given is named as written)
        let unix = q("SELECT from_unixtime(0), from_unixtime(0, 'yyyy') FROM t");
        assert!(unix.contains(r#"AS "from_unixtime(0, yyyy-MM-dd HH:mm:ss)""#) && unix.contains(r#"AS "from_unixtime(0, yyyy)""#), "{unix}");
    }

    /// A column that is an expression is named as Spark names it, the alias the one a reference to it holds: a string as its
    /// text, an interval's value quoted, `make_dt_interval` and `make_interval` with their parts left out, `from_csv` by its
    /// text alone. A look-alike, a plain column, keeps its name.
    #[test]
    fn columns_are_named_as_spark_names_them() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let named = q("SELECT make_dt_interval(2), make_dt_interval(1, 12, 30, 01.001001), make_interval(100, null, 3), from_csv('26/08/2015', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy')) FROM t");
        for name in ["make_dt_interval(2, 0, 0, 0.000000)", "make_dt_interval(1, 12, 30, 1.001001)", "make_interval(100, NULL, 3, 0, 0, 0, 0.000000)", "from_csv(26/08/2015)"] {
            assert!(named.contains(&format!("AS \"{name}\"")), "{name}: {named}");
        }
        let added = q("SELECT try_add(interval 1 year, interval 2 year) FROM t");
        assert!(added.contains("AS \"try_add(INTERVAL '1' YEAR, INTERVAL '2' YEAR)\""), "{added}");
        // (percentile with its default frequency, as Spark names it; a frequency given is named as written)
        let pct = q("SELECT percentile(x, 0.5), percentile(x, 0.5, 2) FROM t");
        assert!(pct.contains("AS \"percentile(x, 0.5, 1)\"") && pct.contains("AS \"percentile(x, 0.5, 2)\""), "{pct}");
        assert_eq!(q("SELECT x FROM t"), "SELECT x FROM t");
    }

    /// Spark's time windows (`time_windows`): the call a column of the FROM's, its rows a row per window (`spark_windows`)
    /// or, grouped by a session window, each row's merged session by the other keys (`spark_sessions`), the WHERE inside;
    /// `window.start` named `start`, as Spark names it. Two windows, or one over a join, are refused.
    #[test]
    fn time_windows_are_columns() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(q("SELECT a, window.start, window.end, count(*) AS cnt FROM VALUES ('A1', '2021-01-01 00:00:00') AS tab(a, b) GROUP BY a, window(b, '5 minutes') ORDER BY a, start"),
            concat!(r#"SELECT a, "window".start AS "start", "window".end AS "end", count(*) AS cnt FROM (SELECT tab.*, unnest(spark_windows(b, '5 minutes')) AS "window" "#,
                r#"FROM (VALUES ('A1', '2021-01-01 00:00:00')) AS tab (a, b)) AS tab GROUP BY a, "window" ORDER BY a, start"#));
        assert_eq!(q("SELECT a, session_window.start AS s, count(*) AS cnt FROM t GROUP BY a, session_window(b, '5 minutes')"),
            concat!(r#"SELECT a, "session_window".start AS s, count(*) AS cnt FROM (SELECT t.*, spark_sessions(b, '5 minutes') OVER (PARTITION BY a) AS "session_window" FROM t) AS t "#,
                r#"WHERE "session_window" IS NOT NULL GROUP BY a, "session_window""#));
        assert_eq!(q("SELECT v, window(ts, '10 seconds', '5 seconds') AS w FROM t WHERE v > 1"),
            r#"SELECT v, "window" AS w FROM (SELECT t.*, unnest(spark_windows(ts, '10 seconds', '5 seconds')) AS "window" FROM t WHERE v > 1) AS t"#);
        assert_eq!(q("SELECT window, count(*) AS n FROM t GROUP BY window(ts, '5 seconds') ORDER BY window.start"),
            r#"SELECT "window", count(*) AS n FROM (SELECT t.*, unnest(spark_windows(ts, '5 seconds')) AS "window" FROM t) AS t GROUP BY "window" ORDER BY "window".start"#);
        assert_eq!(q("SELECT session_window(ts, '5 seconds') FROM t"), r#"SELECT "session_window" FROM (SELECT t.*, unnest(spark_session_window(ts, '5 seconds')) AS "session_window" FROM t) AS t"#);
        assert_eq!(q("SELECT window_time(window) AS e FROM s"), "SELECT spark_window_time(window) AS e FROM s");
        let two = super::statements("SELECT window(ts, '5 seconds'), window(ts, '10 seconds') FROM t").unwrap_err();
        assert_eq!((crate::codes::of(&two), two.to_string().starts_with("Multiple time/session window expressions")), ("0A000", true));
        assert!(super::statements("SELECT count(*) FROM a JOIN b ON a.k = b.k GROUP BY window(a.ts, '5 seconds')").unwrap_err().to_string().contains("join in a subquery"));
    }

    /// `assert_true(c)`'s message names the condition as Spark does.
    #[test]
    fn assert_true_of_one_argument_names_its_condition() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert!(q("SELECT assert_true(0 < 1) AS a").contains("spark_assert_true(0 < 1, '''(0 < 1)'' is not true!')"), "{}", q("SELECT assert_true(0 < 1) AS a"));
    }

    /// Text where Spark's function reads a date or a timestamp is Spark's cast of it, and `ceil`/`floor` take a scale.
    #[test]
    fn text_read_as_a_date_and_a_scaled_ceil() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let read = q("SELECT add_months('2016-08-31', 1) AS a, hour('2009-07-30 12:58:59') AS h, to_date('2016-08-31') AS d");
        assert!(read.contains("CAST('2016-08-31' AS DATE), 1)") && read.contains("CAST('2009-07-30 12:58:59' AS TIMESTAMP)") && !read.contains("CAST('2016-08-31' AS DATE)) AS d"), "{read}");
        let scaled = q("SELECT ceil(3.1411, 3) AS c, floor(3.1411, -3) AS f");
        assert!(scaled.contains("ceil(3.1411, 3) AS c") && scaled.contains("floor(3.1411, -3) AS f"), "{scaled}");
    }

    #[test]
    fn zone_reads_with_no_session_zone_are_utc() {
        let q = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        // (Spark's examples run in UTC: these calls read their text in it, with no zone given)
        assert_eq!(q("SELECT unix_timestamp('2016-04-08', 'yyyy-MM-dd') AS u, to_timestamp_ntz('2016-12-31 00:12:00') AS t"),
            "SELECT unix_seconds(spark_timestamp('2016-04-08', 'UTC', 'yyyy-MM-dd')) AS u, spark_timestamp('2016-12-31 00:12:00', 'UTC') AS t");
    }

    /// In a session's time zone (`statements_set`, `spark_sql('…', zone)`), Spark SQL reads text, parts and fields as F's
    /// functions write them (`zones::before`): text and a timestamp's literal and cast are read in it, a field, a format, a
    /// date and a cast to text of an instant read its wall-clock time there, date_trunc's fields are read back in it, and
    /// make_timestamp's parts are in it. A zone that is none is refused; without one, nothing reads a zone.
    #[test]
    fn a_session_zone_is_read_as_f_reads_it() {
        let q = |s: &str| super::statements_set(s, &[Some("America/Los_Angeles")]).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let (z, w) = ("'America/Los_Angeles'", "spark_wall(ts, 'America/Los_Angeles')");
        assert_eq!(q("SELECT TIMESTAMP '2024-01-01 10:00:00' AS t, CAST(s AS TIMESTAMP) AS c, to_timestamp(s, 'yyyy-MM-dd') AS p, try_to_timestamp(s) AS r FROM t"),
            format!("SELECT spark_timestamp('2024-01-01 10:00:00', {z}) AS t, spark_timestamp(s, {z}) AS c, spark_timestamp(s, {z}, 'yyyy-MM-dd') AS p, \
                     (CASE WHEN TRY_CAST(s AS TIMESTAMP) IS NULL THEN NULL ELSE spark_timestamp(s, {z}) END) AS r FROM t"));
        assert_eq!(q("SELECT year(ts) AS y, CAST(ts AS DATE) AS d, string(ts) AS s, date_add(ts, 1) AS a, EXTRACT(DAY FROM ts) AS e, date_trunc('DAY', ts) AS r FROM t"),
            format!("SELECT spark_year({w}) AS y, CAST({w} AS DATE) AS d, CAST(spark_cast_text({w}) AS STRING) AS s, date_add({w}, 1) AS a, spark_date_part('DAY', {w}) AS e, \
                     spark_instant(spark_date_trunc('DAY', {w}), {z}, ts) AS r FROM t"));
        // (to a week or longer, its date's midnight: the earlier offset in an overlap, so no instant's to keep)
        assert_eq!(q("SELECT date_trunc('MONTH', ts) AS m FROM t"), format!("SELECT spark_instant(spark_date_trunc('MONTH', {w}), {z}) AS m FROM t"));
        assert_eq!(q("SELECT unix_timestamp(s, 'yyyy-MM-dd') AS u, from_unixtime(n) AS f, current_date() AS c, make_timestamp(2014, 12, 28, 6, 30, 45.887) AS m, \
                      from_utc_timestamp(s, 'Asia/Seoul') AS g FROM t"),
            format!("SELECT unix_seconds(spark_timestamp(s, {z}, 'yyyy-MM-dd')) AS u, date_format(spark_wall(to_timestamp_seconds(CAST(n AS BIGINT)), {z}), 'yyyy-MM-dd HH:mm:ss') AS f, \
                     CAST(spark_wall(now(), {z}) AS DATE) AS c, spark_make_timestamp(2014, 12, 28, 6, 30, 45.887, {z}) AS m, spark_wall(spark_timestamp(s, {z}), 'Asia/Seoul') AS g FROM t"));
        // (a column Spark names by its text keeps that name)
        assert_eq!(q("SELECT hour(ts) FROM t"), format!("SELECT hour({w}) AS \"hour(ts)\" FROM t"));
        // (the XML and CSV functions' timeZone option: added where there is none, to a literal map that has none, else as it is)
        assert_eq!(q("SELECT from_xml(x, 't TIMESTAMP') AS a, from_csv(c, 't TIMESTAMP', map('sep', ';')) AS b, from_xml(x, 't TIMESTAMP', map(make_array('rowTag'), make_array('p'))) AS d, \
                      from_xml(x, 't TIMESTAMP', map('timeZone', 'UTC')) AS e, to_xml(s) AS f FROM t"),
            "SELECT spark_from_xml(x, 't TIMESTAMP', map('timeZone', 'America/Los_Angeles')) AS a, spark_from_csv(c, 't TIMESTAMP', map('sep', ';', 'timeZone', 'America/Los_Angeles')) AS b, \
             spark_from_xml(x, 't TIMESTAMP', map('rowTag', 'p', 'timeZone', 'America/Los_Angeles')) AS d, spark_from_xml(x, 't TIMESTAMP', map('timeZone', 'UTC')) AS e, \
             spark_to_xml(s, map('timeZone', 'America/Los_Angeles')) AS f FROM t");
        // (text or a date compared with a TIMESTAMP is read in the zone as Spark reads it: each side that may be one, `spark_compared`)
        assert_eq!(q("SELECT * FROM t WHERE ts >= '2024-03-01'"), format!("SELECT * FROM t WHERE ts >= spark_compared('2024-03-01', ts, {z})"));
        assert_eq!(q("SELECT * FROM t WHERE ts BETWEEN '2024-03-01' AND DATE '2024-03-02'"),
            format!("SELECT * FROM t WHERE ts BETWEEN spark_compared('2024-03-01', ts, {z}) AND spark_compared(DATE '2024-03-02', ts, {z})"));
        assert_eq!(q("SELECT * FROM t WHERE ts IN ('2024-03-01 10:00:00')"), format!("SELECT * FROM t WHERE ts IN (spark_compared('2024-03-01 10:00:00', ts, {z}))"));
        // (two columns each read against the other, a number as it is, and a literal beside a column read against it)
        assert_eq!(q("SELECT * FROM t WHERE a = b AND n > 5 AND s = 'x'"),
            format!("SELECT * FROM t WHERE spark_compared(a, b, {z}) = spark_compared(b, a, {z}) AND n > 5 AND s = spark_compared('x', s, {z})"));
        // (…but not in a LATERAL subquery or a MERGE's ON, whose equalities are a correlation and a key later passes read as written)
        let lateral = q("SELECT * FROM c, LATERAL (SELECT * FROM o WHERE o.cid = c.id ORDER BY o.at LIMIT 1) AS top WHERE c.a = c.b");
        assert!(lateral.contains("WHERE o.cid = c.id") && lateral.contains(&format!("spark_compared(c.a, c.b, {z}) = spark_compared(c.b, c.a, {z})")), "{lateral}");
        // (a query's value, or IN its rows: its item and the other side marked, read once the query is typed, `Zoned`)
        assert_eq!(q("SELECT * FROM t WHERE ts >= (SELECT max(ts) FROM u) AND d IN (SELECT d AS e FROM u) AND n IN (SELECT * FROM u) AND 5 < (SELECT 4)"),
            format!("SELECT * FROM t WHERE spark_zoned(ts, {z}) >= (SELECT spark_zoned(max(ts), {z}) FROM u) AND spark_zoned(d, {z}) IN (SELECT spark_zoned(d, {z}) AS e FROM u) \
                     AND n IN (SELECT * FROM u) AND 5 < (SELECT 4 AS \"4\")"));
        assert!(super::statements_set("SELECT 1", &[Some("Mars/Olympus")]).unwrap_err().to_string().contains("'Mars/Olympus' isn't a time zone"));
        assert_eq!(super::statements("SELECT year(ts) AS y FROM t").unwrap()[0].to_string(), "SELECT spark_year(ts) AS y FROM t"); // (no zone: as it was)
    }

    /// `TABLE t` is a query wherever one may stand, with all that is written after it: a LIMIT after it was left out.
    #[test]
    fn a_table_named_where_a_query_stands_is_all_of_it() {
        assert!(super::parsed("DELETE FROM t END WHERE id = 1").is_err(), "all of a text is read (`parsed::whole`)");
        for (sql, want) in [
            ("TABLE t LIMIT 5", "SELECT * FROM t LIMIT 5"),
            ("SELECT a FROM t UNION ALL TABLE s.u ORDER BY 1", "SELECT a FROM t UNION ALL SELECT * FROM s.u ORDER BY 1"),
            ("SELECT * FROM (TABLE t) AS x WHERE a = 'it\\'s TABLE u'", "SELECT * FROM (SELECT * FROM t) AS x WHERE a = 'it''s TABLE u'"),
            ("INSERT INTO a TABLE b", "INSERT INTO a SELECT spark_stored(COLUMNS(*), 'UTC') FROM (SELECT * FROM b) AS __spark_written"),
        ] {
            assert_eq!(super::statements(sql).unwrap()[0].to_string(), want, "{sql}");
        }
    }

    /// In a session's zone, what a write gives a TIMESTAMP column is read there too (12-05 audit H3, `zones::written`): an
    /// INSERT's and a MERGE's INSERT's values marked (`spark_stored`; a DEFAULT among a VALUES column's values too, a column
    /// every row says DEFAULT for left as it is, any other query wrapped whole), an UPDATE's and a MERGE's SET read as a comparison with the column reads them
    /// (`spark_compared`, the column in the target's name in a MERGE). Without a zone, as written.
    #[test]
    fn a_session_zone_reads_what_a_write_gives() {
        let q = |s: &str| super::statements_set(s, &[Some("America/Los_Angeles")]).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        let z = "'America/Los_Angeles'";
        assert_eq!(q("INSERT INTO t VALUES (1, '2024-01-01 10:00:00'), (2, DEFAULT)"),
            format!("INSERT INTO t VALUES (spark_stored(1, {z}), spark_stored('2024-01-01 10:00:00', {z})), (spark_stored(2, {z}), spark_stored(DEFAULT, {z}))"));
        assert_eq!(q("INSERT INTO t VALUES (DEFAULT, '2024-01-01 10:00:00'), (DEFAULT, DEFAULT)"),
            format!("INSERT INTO t VALUES (DEFAULT, spark_stored('2024-01-01 10:00:00', {z})), (DEFAULT, spark_stored(DEFAULT, {z}))"), "(a column every row says DEFAULT for: the table's own)");
        assert_eq!(q("INSERT INTO t (id, ts) VALUES (1, '2024-01-01 10:00:00')"), format!("INSERT INTO t (id, ts) VALUES (spark_stored(1, {z}), spark_stored('2024-01-01 10:00:00', {z}))"));
        assert_eq!(q("INSERT INTO t SELECT id, d AS ts FROM s"), format!("INSERT INTO t SELECT spark_stored(id, {z}), spark_stored(d, {z}) AS ts FROM s"));
        assert_eq!(q("INSERT INTO t SELECT * FROM s"), format!("INSERT INTO t SELECT spark_stored(COLUMNS(*), {z}) FROM (SELECT * FROM s) AS __spark_written"));
        assert_eq!(q("INSERT INTO t SELECT id, d FROM s UNION ALL SELECT id, d FROM u"),
            format!("INSERT INTO t SELECT spark_stored(COLUMNS(*), {z}) FROM (SELECT id, d FROM s UNION ALL SELECT id, d FROM u) AS __spark_written"));
        assert_eq!(q("UPDATE t SET ts = '2024-01-01 10:00:00', n = 5 WHERE id = 1"), format!("UPDATE t SET ts = spark_compared('2024-01-01 10:00:00', ts, {z}), n = 5 WHERE id = 1"));
        assert_eq!(q("UPDATE t SET ts = DEFAULT WHERE id = 1"), "UPDATE t SET ts = DEFAULT WHERE id = 1", "(the column's own default)");
        assert_eq!(q("MERGE INTO t AS x USING s ON x.id = s.id WHEN MATCHED THEN UPDATE SET ts = s.v WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (s.id, s.v)"),
            format!("MERGE INTO t AS x USING s ON x.id = s.id WHEN MATCHED THEN UPDATE SET ts = spark_compared(s.v, x.ts, {z}) WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (spark_stored(s.id, {z}), spark_stored(s.v, {z}))"));
        assert_eq!(q("CREATE TABLE c AS SELECT d FROM s"), "CREATE TABLE c AS SELECT d FROM s", "(a new table's columns take the query's types: nothing to read)");
        // (no zone: UTC's, 12-09 audit H2. A literal Pondra's write reads as Spark does stays as it is, so a bulk INSERT's values
        // are plain; text that names an offset, or Spark's other forms, and a column's value are marked, as in any zone)
        let u = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(u("INSERT INTO t VALUES (1, '2024-01-01 10:00:00'), (2, DATE '2024-01-02')"), "INSERT INTO t VALUES (1, '2024-01-01 10:00:00'), (2, DATE '2024-01-02')");
        assert_eq!(u("INSERT INTO t VALUES (1, '2024-01-02 03:04:05+02'), (2, '2024-01-01')"),
            "INSERT INTO t VALUES (1, spark_stored('2024-01-02 03:04:05+02', 'UTC')), (2, spark_stored('2024-01-01', 'UTC'))");
        assert_eq!(u("INSERT INTO t SELECT 1, s FROM u"), "INSERT INTO t SELECT 1 AS \"1\", spark_stored(s, 'UTC') FROM u");
        assert_eq!(u("UPDATE t SET ts = s, n = '2024-01-01' WHERE id = 1"), "UPDATE t SET ts = spark_compared(s, ts, 'UTC'), n = '2024-01-01' WHERE id = 1");
    }

    /// With no session zone, UTC's, text and dates are read as instants as in any zone, an offset they name kept (12-09 audit
    /// H2): a TIMESTAMP literal, a cast and a comparison with one, where Pondra's own reading would differ (the text names an
    /// offset, or a column's could); an instant's wall-clock time in UTC is itself, so nothing walls it.
    #[test]
    fn with_no_zone_text_is_read_in_utc() {
        let u = |s: &str| super::statements(s).unwrap().iter().map(|s| s.to_string()).collect::<String>();
        assert_eq!(u("SELECT TIMESTAMP '2024-01-02 03:04:05+02' AS o, TIMESTAMP '2024-01-02 03:04:05' AS p, CAST(s AS TIMESTAMP) AS c, CAST('2024-01-02' AS TIMESTAMP) AS d, \
                      to_timestamp(s) AS t, year(ts) AS y, CAST(ts AS DATE) AS e FROM t WHERE ts >= '2024-01-02 03:04:05+02' AND ts < '2024-02-01' AND ts <> s"),
            "SELECT spark_timestamp('2024-01-02 03:04:05+02', 'UTC') AS o, TIMESTAMP '2024-01-02 03:04:05' AS p, spark_timestamp(s, 'UTC') AS c, CAST('2024-01-02' AS TIMESTAMP) AS d, \
             spark_timestamp(s, 'UTC') AS t, spark_year(ts) AS y, CAST(ts AS DATE) AS e FROM t \
             WHERE ts >= spark_compared('2024-01-02 03:04:05+02', ts, 'UTC') AND ts < '2024-02-01' AND spark_compared(ts, s, 'UTC') <> spark_compared(s, ts, 'UTC')");
    }

    /// The front inlines `spark_sql('…')` on the statement's tree (its tree pass, step 8): a text the door never placed,
    /// such as a view's body, reads as Pondra's SQL, planned from the front's tree; a text without one is as written.
    #[tokio::test]
    async fn the_front_inlines_a_spark_query_on_the_tree() -> anyhow::Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://spark-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        let (host, views) = (crate::host::Asking::of(&lake, &scope), std::collections::HashMap::new());
        let front = crate::context::scope(crate::front::expand_front(&host, r#"SELECT a FROM spark_sql('SELECT "x" AS a, 7 DIV 2 AS h') AS s WHERE a <> ''"#, &views)).await?; // (in a statement's context, which keeps the tree)
        assert_eq!(front.text, r#"SELECT a FROM (SELECT 'x' AS a, CAST(pondra_truncate((7) / (2)) AS BIGINT) AS h) AS s WHERE a <> ''"#);
        assert!(front.tree.is_some(), "planned from the front's tree");
        let plain = crate::front::expand_front(&host, "SELECT 'spark_sql' AS a", &views).await?;
        assert_eq!((plain.text.as_str(), plain.tree.is_none()), ("SELECT 'spark_sql' AS a", true));
        let refused = crate::front::expand_front(&host, "SELECT * FROM spark_sql('SELECT 1; SELECT 2')", &views).await.err().map(|e| e.to_string());
        assert!(refused.as_deref().is_some_and(|e| e.contains("spark_sql takes one query, not 2")), "{refused:?}");
        Ok(())
    }

    /// A statement in Spark SQL is planned from its tree printed (`languages::inline` prints the statement it is in, and
    /// from step 8's PR 7b a Spark session's statements go on so until PR 9 hands the tree over), so each tree a session or
    /// `spark_sql('…')` prints, prints as a text that means it: one that reads back as that tree, or reads as itself again
    /// (Pondra reads what it prints: `unnest` as its UNNEST, `user` as its USER), or is the statement as written, token for
    /// token (a form Pondra's other readers take). Of every Spark text the repository sends (harness.py's, spark_check.py's,
    /// the docs' and the client's `spark.sql(…)` and `spark_sql('…')`), TPC-H's queries, and every other text of its SQL that
    /// Spark's grammar reads (`passes::tests::texts`), each statement as a request's are split (`routines::split`). A sign's
    /// sign printed `--` once, a comment that ate the rest of its line.
    #[test]
    fn a_spark_tree_prints_as_its_text() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let called = regex::Regex::new(r#"(?s)spark\.sql\(\s*(?:"""(.*?)"""|"((?:[^"\\\n]|\\.)*)"|'((?:[^'\\\n]|\\.)*)')"#).unwrap();
        let inline = regex::Regex::new(r"spark_sql\('((?:[^']|'')*)'\)").unwrap();
        let unescape = |s: &str| s.replace("\\n", "\n").replace("\\\"", "\"").replace("\\'", "'").replace("\\\\", "\\");
        let mut spark = std::collections::BTreeSet::new();
        for f in ["tools/harness.py", "tools/spark_check.py", "docs/dataframe-api.md", "python/pondra/spark/__init__.py", "README.md"] {
            let text = std::fs::read_to_string(root.join(f)).unwrap_or_default();
            for c in called.captures_iter(&text) {
                spark.insert(unescape(c.get(1).or(c.get(2)).or(c.get(3)).map_or("", |m| m.as_str())));
            }
            for c in inline.captures_iter(&text) {
                spark.insert(c[1].replace("''", "'"));
            }
        }
        let read = spark.iter().filter(|t| super::statements(t).is_ok()).count();
        // (21 of the 28 found read when this was written: the floor catches a file or a pattern that stops finding them)
        assert!(read >= 20, "the Spark texts found: {read} of {} read", spark.len());
        let tokens = |sql: &str| -> Option<Vec<String>> {
            use datafusion::sql::sqlparser::{dialect::GenericDialect, tokenizer::{Token, Tokenizer}};
            let all = Tokenizer::new(&GenericDialect {}, sql).tokenize().ok()?;
            let mut out: Vec<String> = all.into_iter().filter(|t| !matches!(t, Token::Whitespace(_))).map(|t| match t {
                Token::Word(w) if w.quote_style.is_none() => w.value.to_lowercase(),
                t => t.to_string(),
            }).collect();
            while out.last().is_some_and(|t| t == ";") {
                out.pop();
            }
            Some(out)
        };
        let (mut trees, mut differ) = (0, vec![]);
        for t in spark.iter().cloned().chain(crate::passes::tests::texts("")) {
            for one in crate::routines::split(&t) {
                let Ok(stmts) = super::statements(&one) else { continue }; // (refused, by Spark's grammar or the turn)
                // (a query is what `spark_sql('…')` takes; a session prints each statement but Pondra's own, read as written)
                let printed_here = |s: &super::ast::Statement| matches!(s, super::ast::Statement::Query(_)) || !crate::statement::pondra_s_own(one.trim());
                for s in stmts.into_iter().filter(printed_here) {
                    trees += 1;
                    let printed = crate::text::print(&s); // (as the session prints it: `text::print`, under `text::text_kept`)
                    // (read back as the generic parser reads it, or as Pondra's SQL does, its dialect's hooks after: a lambda's
                    // `LAMBDA x: …` is the arrow there, and `unnest(…) AS u (v)` in FROM is another tree, which prints the same
                    // words but its keyword's case, `UNNEST(…)`)
                    let same = |back: Vec<super::ast::Statement>| back == [s.clone()] || tokens(&back.iter().map(|b| b.to_string()).collect::<Vec<_>>().join(";\n")).is_some_and(|b| tokens(&printed) == Some(b));
                    let reads = crate::parsed::generic(&printed).is_ok_and(|b| same(b)) || crate::parsed::pondra(&printed).is_ok_and(|b| same(b));
                    let as_written = tokens(&printed).is_some_and(|p| tokens(&one) == Some(p));
                    if !reads && !as_written {
                        differ.push((one.clone(), printed));
                    }
                }
            }
        }
        assert!(differ.is_empty(), "{} of {trees} trees print as a text that means otherwise, the first: {:#?}", differ.len(), &differ[..differ.len().min(8)]);
    }
}
