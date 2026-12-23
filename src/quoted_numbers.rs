//! A quoted number where a number belongs: `LIMIT '10'`, `round(x, '2')`, `left(s, '3')`. A client that writes a value into the
//! text quotes it whatever it is (PHP's PDO: `LIMIT '10' OFFSET '0'`), and Postgres and DuckDB read a quoted literal as the type
//! its place wants. DataFusion refuses these. Two halves: `Quoted`, an analyzer rule for a LIMIT's or OFFSET's text and a window
//! call's offset (`lag`, `lead`, `nth_value`), before type coercion; and `written`, which rewrites the arguments of the calls
//! `CALLS` names once the planner has refused a statement (`engine`'s `planned_in`).

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{lit, Expr, LogicalPlan, WindowFunctionDefinition};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, VisitorMut};
use std::num::IntErrorKind;
use std::ops::ControlFlow;

use crate::optimize::{self, expr_up, named_exprs, wants, Looks};

/// What a place of a call reads a quoted number as: a number (a point or an exponent too), or a whole number (an INTEGER).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Wants {
    Number,
    Whole,
}

/// The calls `written` reads, by their names (lower case, one part): each with the places (1 first) that take a quoted number,
/// and what each place reads it as. Every name is in one entry only.
const CALLS: &[(&[&str], &[(usize, Wants)])] = &[
    (&["round", "trunc"], &[(1, Wants::Number), (2, Wants::Whole)]),
    (&["left", "right", "repeat", "lpad", "rpad"], &[(2, Wants::Whole)]),
    (&["substr", "substring"], &[(2, Wants::Whole), (3, Wants::Whole)]),
    (&["split_part"], &[(3, Wants::Whole)]),
    (&["overlay"], &[(3, Wants::Whole), (4, Wants::Whole)]),
    (&["chr", "ntile"], &[(1, Wants::Whole)]),
    (&["abs", "ceil", "ceiling", "floor", "sqrt"], &[(1, Wants::Number)]),
    (&["power", "pow"], &[(1, Wants::Number), (2, Wants::Number)]),
    (&["mod", "gcd", "lcm"], &[(1, Wants::Whole), (2, Wants::Whole)]),
];

/// The places of `name`'s call that take a quoted number, `None` for a call the table doesn't name.
fn places_of(name: &str) -> Option<&'static [(usize, Wants)]> {
    CALLS.iter().find(|(names, _)| names.contains(&name)).map(|(_, places)| *places)
}

/// Whether `sql` may hold one of these calls with a quoted number: a quote before a letter, a digit, a blank, a sign or a point,
/// and one of the calls' names. It is the first test of a refused statement (`engine`), so one with no such text parses no more.
pub(crate) fn wanted(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    let quoted = lower.as_bytes().windows(2).any(|w| {
        w[0] == b'\'' && (w[1].is_ascii_alphanumeric() || matches!(w[1], b' ' | b'+' | b'-' | b'.'))
    });
    quoted && CALLS.iter().any(|(names, _)| names.iter().any(|n| lower.contains(n)))
}

/// `text` read as an integer of type `ty` (`bigint`, or `integer` for a window's offset and a call's place), as Postgres reads
/// one: blanks around it, a sign, digits. Any other text is 22P02, and a number past the type is 22003.
fn integer_of(text: &str, ty: &str) -> Result<i64> {
    let out_of_range = || crate::codes::refused("22003", format!("value \"{text}\" is out of range for type {ty}"));
    match text.trim().parse::<i64>() {
        Ok(n) if ty == "bigint" || i32::try_from(n).is_ok() => Ok(n),
        Ok(_) => Err(out_of_range()),
        Err(e) if matches!(e.kind(), IntErrorKind::PosOverflow | IntErrorKind::NegOverflow) => Err(out_of_range()),
        Err(_) => Err(crate::codes::refused("22P02", format!("invalid input syntax for type {ty}: \"{text}\""))),
    }
}

/// `text` read as a number, as Postgres reads one: blanks around it, a sign, digits with a point, an exponent. Its sign, and its
/// digits as a literal writes them (`.5` is `0.5`, `5.` is `5`). `None` for any other text.
fn decimal_of(text: &str) -> Option<(bool, String)> {
    let body = text.trim();
    let (neg, body) = match body.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, body.strip_prefix('+').unwrap_or(body)),
    };
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (body, None),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (int.is_empty() && frac.is_empty()) || !digits(int) || !digits(frac) {
        return None;
    }
    let mut out = if int.is_empty() { "0".to_string() } else { int.to_string() };
    if !frac.is_empty() {
        out.push('.');
        out.push_str(frac);
    }
    if let Some(exponent) = exponent {
        let (sign, d) = match exponent.strip_prefix('-') {
            Some(d) => ("-", d),
            None => ("", exponent.strip_prefix('+').unwrap_or(exponent)),
        };
        if d.is_empty() || !digits(d) {
            return None;
        }
        out.push_str(&format!("e{sign}{d}"));
    }
    Some((neg, out))
}

/// The text a quoted literal holds, `None` for any other expression.
fn quoted(e: &ast::Expr) -> Option<&str> {
    match e {
        ast::Expr::Value(ast::ValueWithSpan { value: ast::Value::SingleQuotedString(s), .. }) => Some(s.as_str()),
        _ => None,
    }
}

/// A number written without quotes: its digits, with a minus in front where it is negative.
fn signed(neg: bool, digits: String) -> ast::Expr {
    let number = ast::Expr::value(ast::Value::Number(digits, false));
    match neg {
        true => ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr: Box::new(number) },
        false => number,
    }
}

/// `e` as the whole number its quoted text is, where `e` is a quoted text (`None` where it isn't one). A text that isn't a whole
/// number, or one past an INTEGER, is refused as Postgres refuses it.
fn whole(e: &ast::Expr) -> Result<Option<ast::Expr>> {
    let Some(text) = quoted(e) else { return Ok(None) };
    let n = integer_of(text, "integer")?;
    Ok(Some(signed(n < 0, n.unsigned_abs().to_string())))
}

/// `e` as the number its quoted text is, where `e` is a quoted text that reads as one (`None` otherwise: it is left).
fn number(e: &ast::Expr) -> Option<ast::Expr> {
    let (neg, digits) = decimal_of(quoted(e)?)?;
    Some(signed(neg, digits))
}

/// `e` replaced by its whole number, where it is a quoted text: whether it was.
fn replace_whole(e: &mut ast::Expr) -> Result<bool> {
    match whole(e)? {
        Some(new) => {
            *e = new;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// `e` replaced by its number, where it is a quoted text that reads as one: whether it was.
fn replace_number(e: &mut ast::Expr) -> bool {
    match number(e) {
        Some(new) => {
            *e = new;
            true
        }
        None => false,
    }
}

/// The name of a call of one part, lower case, `None` for a name with more.
fn one_part(name: &ast::ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [ast::ObjectNamePart::Identifier(i)] => Some(i.value.to_lowercase()),
        _ => None,
    }
}

/// The expression of a positional argument, `None` for a named one or a wildcard.
fn arg(a: &ast::FunctionArg) -> Option<&ast::Expr> {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

/// `arg`, mutably.
fn arg_mut(a: &mut ast::FunctionArg) -> Option<&mut ast::Expr> {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

/// `f` with the quoted numbers in its places rewritten, as `CALLS` says: whether it changed. Only the calls of one-part names
/// the table holds are read. `SUBSTRING`'s two quoted places are Postgres's pattern form, and a `mod`, `gcd` or `lcm` with a
/// quoted other place is left (Postgres can't choose its function).
fn call(f: &mut ast::Function) -> Result<bool> {
    let Some(name) = one_part(&f.name) else { return Ok(false) };
    let Some(places) = places_of(&name) else { return Ok(false) };
    let ast::FunctionArguments::List(list) = &mut f.args else { return Ok(false) };
    let args = &mut list.args;
    let n = args.len();
    let quoted_at: Vec<bool> = args.iter().map(|a| arg(a).is_some_and(|e| quoted(e).is_some())).collect();
    if name == "substring" && (n != 3 || (quoted_at[1] && quoted_at[2])) {
        return Ok(false); // (Postgres's `substring(s, pattern, escape)`, which a text there is: not a position)
    }
    let mut changed = false;
    for &(place, wants) in places {
        let i = place - 1;
        let other_quoted = i < 2 && n == 2 && quoted_at[1 - i];
        if i >= n || (matches!(name.as_str(), "mod" | "gcd" | "lcm") && other_quoted) {
            continue;
        }
        let Some(e) = args.get_mut(i).and_then(arg_mut) else { continue };
        let new = match wants {
            Wants::Whole => whole(e)?,
            Wants::Number => number(e),
        };
        if let Some(new) = new {
            *e = new;
            changed = true;
        }
    }
    Ok(changed)
}

/// The parser's own forms of these calls: `SUBSTRING(s FROM n FOR m)`, `CEIL(x)`, `FLOOR(x)`,
/// `OVERLAY(s PLACING t FROM n FOR m)`,
/// rewritten as `call` rewrites a call's places: whether `e` changed. `SUBSTRING(s FROM n)` is a pattern, and is left.
fn form(e: &mut ast::Expr) -> Result<bool> {
    match e {
        ast::Expr::Substring { substring_from, substring_for: Some(for_), .. } => {
            let pattern = substring_from.as_deref().is_some_and(|f| quoted(f).is_some()) && quoted(&**for_).is_some();
            if pattern {
                return Ok(false); // (Postgres's pattern form: a text in both places)
            }
            let from = match substring_from.as_deref_mut() {
                Some(from) => replace_whole(from)?,
                None => false,
            };
            Ok(from | replace_whole(&mut **for_)?)
        }
        ast::Expr::Ceil { expr, .. } | ast::Expr::Floor { expr, .. } => Ok(replace_number(&mut **expr)),
        ast::Expr::Overlay { overlay_from, overlay_for, .. } => {
            let from = replace_whole(&mut **overlay_from)?;
            let for_ = match overlay_for {
                Some(for_) => replace_whole(&mut **for_)?,
                None => false,
            };
            Ok(from | for_)
        }
        _ => Ok(false),
    }
}

/// Each call and form of a statement, rewritten bottom-up (`written`): whether any changed, and the first refusal.
#[derive(Default)]
struct Quotes {
    changed: bool,
    refused: Option<DataFusionError>,
}

impl VisitorMut for Quotes {
    type Break = ();

    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        let done = match e {
            ast::Expr::Function(f) => call(f),
            _ => form(e),
        };
        match done {
            Ok(changed) => {
                self.changed |= changed;
                ControlFlow::Continue(())
            }
            Err(refused) => {
                self.refused = Some(refused);
                ControlFlow::Break(())
            }
        }
    }
}

/// `stmt` with each call of `CALLS` written with the number its quoted text is, in the places it names, and the parser's forms of
/// those calls too: whether it changed. A text in a whole number's place that isn't one is refused in Postgres's words, as
/// `integer_of` says. Called once the planner has refused `stmt` (`engine`), and only where `wanted` says so.
pub(crate) fn written(stmt: &mut Statement) -> Result<bool> {
    let Some(tree) = crate::untyped::tree(stmt) else { return Ok(false) };
    let mut quotes = Quotes::default();
    let _ = crate::walk::visit_mut(tree, &mut quotes);
    match quotes.refused {
        Some(refused) => Err(refused),
        None => Ok(quotes.changed),
    }
}

/// The text of a quoted offset, `None` for any other expression.
fn text_of(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _) => Some(s.as_str()),
        _ => None,
    }
}

/// The text of a window call's offset, where it is one: the second argument of `lag`, `lead` and `nth_value`. `ntile`'s first
/// argument is the planner's (`written`), not this rule's.
fn offset_text(w: &WindowFunction) -> Option<&str> {
    match &w.fun {
        WindowFunctionDefinition::WindowUDF(f) if matches!(f.name(), "lag" | "lead" | "nth_value") => {
            text_of(w.params.args.get(1)?)
        }
        _ => None,
    }
}

/// `e` with a quoted text written as the integer of type `ty` it reads as (`integer_of`); `e` as it was where it is no text.
fn offset(e: Expr, ty: &str) -> Result<Transformed<Expr>> {
    match text_of(&e).map(|text| integer_of(text, ty)) {
        Some(n) => Ok(Transformed::yes(lit(n?))),
        None => Ok(Transformed::no(e)),
    }
}

/// `e` with a window call's quoted offset written as its INTEGER (Postgres's type for it), where `e` is such a call.
fn window_offset(e: Expr) -> Result<Transformed<Expr>> {
    match e {
        Expr::WindowFunction(mut w) => {
            let n = match offset_text(&w) {
                Some(text) => integer_of(text, "integer")?,
                None => return Ok(Transformed::no(Expr::WindowFunction(w))),
            };
            if let Some(arg) = w.params.args.get_mut(1) {
                *arg = lit(n);
            }
            Ok(Transformed::yes(Expr::WindowFunction(w)))
        }
        e => Ok(Transformed::no(e)),
    }
}

/// The analyzer rule of an offset written as text: a LIMIT's or OFFSET's, and a window call's offset (`offset_text`), written as
/// the integer it reads as, in Postgres's words where it isn't one: a LIMIT's is BIGINT, a window's INTEGER, as Postgres has
/// them. It runs before type coercion, which refuses a text there.
#[derive(Debug)]
pub struct Quoted;

impl Looks for Quoted {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        matches!(step, LogicalPlan::Limit(l) if [&l.skip, &l.fetch].into_iter().flatten().any(|e| text_of(e).is_some()))
    }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        matches!(e, Expr::WindowFunction(w) if offset_text(w).is_some())
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        optimize::plans_told(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (nearly every step: no text offset in it)
            }
            match plan {
                LogicalPlan::Limit(mut limit) => {
                    let mut changed = false;
                    for slot in [&mut limit.skip, &mut limit.fetch] {
                        if let Some(e) = slot.take() {
                            let t = offset(*e, "bigint")?;
                            changed |= t.transformed;
                            *slot = Some(Box::new(t.data));
                        }
                    }
                    Ok(Transformed::new_transformed(LogicalPlan::Limit(limit), changed))
                }
                plan => named_exprs(plan, &mut |e| expr_up(e, &mut window_offset)), // (a window's name is its arguments': kept)
            }
        })
    }
}

impl AnalyzerRule for Quoted {
    fn name(&self) -> &str {
        "pondra_quoted_numbers"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(self.analyze_told(plan, config)?.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion::sql::parser::DFParser;

    /// `sql`'s one statement.
    fn parsed(sql: &str) -> Statement {
        DFParser::parse_sql(sql).unwrap().pop_front().unwrap()
    }

    /// `stmt` as SQL text, as the printer writes it.
    fn printed(stmt: &mut Statement) -> String {
        crate::untyped::tree(stmt).map(|t| crate::text::sql(t)).unwrap_or_default()
    }

    /// The SQLSTATE of a refusal of the planner's kind (`DataFusionError`), as the engine reads it.
    fn code_of(e: DataFusionError) -> &'static str {
        crate::codes::of(&anyhow::Error::new(e))
    }

    /// `sql` through `written` becomes `expected`, both printed the same way.
    fn becomes(sql: &str, expected: &str) {
        let mut stmt = parsed(sql);
        assert!(written(&mut stmt).unwrap(), "{sql}: nothing written");
        assert_eq!(printed(&mut stmt), printed(&mut parsed(expected)), "{sql}");
    }

    /// `sql` through `written` stays as it is.
    fn stays(sql: &str) {
        let mut stmt = parsed(sql);
        assert!(!written(&mut stmt).unwrap(), "{sql}: changed");
        assert_eq!(printed(&mut stmt), printed(&mut parsed(sql)), "{sql}");
    }

    /// `sql` through `written` is refused with `code`, and the words `message`.
    fn refused(sql: &str, code: &str, message: &str) {
        let e = written(&mut parsed(sql)).unwrap_err();
        let text = e.to_string();
        assert_eq!(code_of(e), code, "{sql}");
        assert!(text.contains(message), "{sql}: {text}");
    }

    /// The names of `CALLS`, each once, and every place in 1 to 4.
    #[test]
    fn the_table_names_each_call_once() {
        let names: Vec<&str> = CALLS.iter().flat_map(|(names, _)| names.iter().copied()).collect();
        let mut sorted = names.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), names.len(), "a name in two entries");
        assert!(CALLS.iter().flat_map(|(_, places)| places.iter()).all(|(p, _)| (1..=4).contains(p)));
        assert_eq!(places_of("round"), Some(&[(1, Wants::Number), (2, Wants::Whole)][..]));
        assert_eq!(places_of("ceiling"), Some(&[(1, Wants::Number)][..]));
        assert!(places_of("length").is_none());
    }

    /// Each place takes what the table says.
    #[test]
    fn each_place_reads_what_the_table_says() {
        becomes("SELECT round(2.345, '2')", "SELECT round(2.345, 2)");
        becomes("SELECT round('2.345', 1)", "SELECT round(2.345, 1)");
        becomes("SELECT left('abcd', '02')", "SELECT left('abcd', 2)");
        becomes("SELECT left('abcd', ' 2 ')", "SELECT left('abcd', 2)");
        becomes("SELECT repeat('5', '3')", "SELECT repeat('5', 3)");
        becomes("SELECT lpad('7', '3', '0')", "SELECT lpad('7', 3, '0')");
        becomes("SELECT split_part('1.50', '.', '2')", "SELECT split_part('1.50', '.', 2)");
        becomes("SELECT chr('65')", "SELECT chr(65)");
        becomes("SELECT abs('-2')", "SELECT abs(-2)");
        becomes("SELECT ceiling('1.2')", "SELECT ceiling(1.2)");
        becomes("SELECT power('2', 3)", "SELECT power(2, 3)");
        becomes("SELECT pow(2, '3')", "SELECT pow(2, 3)");
        becomes("SELECT mod(7, '3')", "SELECT mod(7, 3)");
        becomes("SELECT mod('7', 3)", "SELECT mod(7, 3)");
        becomes("SELECT gcd(12, '8')", "SELECT gcd(12, 8)");
        becomes("SELECT ntile('2') OVER (ORDER BY 1)", "SELECT ntile(2) OVER (ORDER BY 1)");
        becomes("SELECT substring('abcd', 2, '5')", "SELECT substring('abcd', 2, 5)");
    }

    /// What is left alone: a text in no place of the table, the places Postgres reads as a pattern, a `mod` with two quoted
    /// places, a text that is no number in a number's place, and a call the table doesn't name.
    #[test]
    fn what_is_left_alone() {
        stays("SELECT mod('7', '3')");
        stays("SELECT substring('abcd', '2')");
        stays("SELECT substring('abcd', '2', '2')");
        stays("SELECT substring('abcd' FROM '2' FOR '2')");
        stays("SELECT substring('abcd' FROM '2')");
        stays("SELECT abs('x')");
        stays("SELECT length('5')");
        stays("SELECT repeat('5', 3)");
        stays("SELECT sum('1')");
    }

    /// A whole number's place that holds a text that isn't one, or one past an INTEGER, is refused in Postgres's words.
    #[test]
    fn a_whole_place_refuses_what_postgres_refuses() {
        refused("SELECT left('abcd', 'x')", "22P02", "invalid input syntax for type integer: \"x\"");
        refused("SELECT round(2.345, '2.0')", "22P02", "invalid input syntax for type integer: \"2.0\"");
        refused("SELECT left('abcd', '99999999999')", "22003", "value \"99999999999\" is out of range for type integer");
    }

    /// The parser's own forms: `SUBSTRING` with a FOR (a pattern with both places quoted, left), `CEIL` and `FLOOR`.
    #[test]
    fn the_parsers_forms_are_rewritten() {
        becomes("SELECT substring('abcd' FROM '2' FOR 2)", "SELECT substring('abcd' FROM 2 FOR 2)");
        becomes("SELECT substring('abcd' FROM 2 FOR '2')", "SELECT substring('abcd' FROM 2 FOR 2)");
        becomes("SELECT ceil('1.5')", "SELECT ceil(1.5)");
        becomes("SELECT floor('1.5')", "SELECT floor(1.5)");
    }

    /// `wanted`: a quote before a letter, a digit, a blank, a sign or a point, and one of the names; nothing else.
    #[test]
    fn wanted_is_a_cheap_test_on_the_text() {
        assert!(wanted("SELECT round(x, '2')"));
        assert!(wanted("SELECT LEFT(s, ' 3')"));
        assert!(wanted("SELECT left(s, 'x')"));
        assert!(!wanted("SELECT round(x, 2)"));
        assert!(!wanted("SELECT x FROM t WHERE a = '2'"));
        assert!(!wanted("SELECT left(s, 3) FROM t WHERE a = ''"));
    }

    /// `integer_of`: Postgres's reading of an integer text, and its refusals.
    #[test]
    fn integer_texts_read_as_postgres_reads_them() {
        assert_eq!(integer_of(" 10 ", "bigint").unwrap(), 10);
        assert_eq!(integer_of("+2", "bigint").unwrap(), 2);
        assert_eq!(integer_of("-2", "integer").unwrap(), -2);
        assert_eq!(integer_of("02", "integer").unwrap(), 2);
        assert_eq!(integer_of("2147483647", "integer").unwrap(), 2147483647);
        assert_eq!(integer_of("2147483648", "bigint").unwrap(), 2147483648);
        assert_eq!(integer_of("9223372036854775807", "bigint").unwrap(), i64::MAX);
        assert_eq!(code_of(integer_of("1.5", "bigint").unwrap_err()), "22P02");
        assert_eq!(code_of(integer_of("", "bigint").unwrap_err()), "22P02");
        assert_eq!(code_of(integer_of("99999999999999999999", "bigint").unwrap_err()), "22003");
        assert_eq!(code_of(integer_of("2147483648", "integer").unwrap_err()), "22003");
    }

    /// `decimal_of`: a number's text as a literal writes it, and any other text left.
    #[test]
    fn number_texts_read_as_literals() {
        assert_eq!(decimal_of(" 2.345 "), Some((false, "2.345".to_string())));
        assert_eq!(decimal_of("-2.5"), Some((true, "2.5".to_string())));
        assert_eq!(decimal_of("+7"), Some((false, "7".to_string())));
        assert_eq!(decimal_of(".5"), Some((false, "0.5".to_string())));
        assert_eq!(decimal_of("5."), Some((false, "5".to_string())));
        assert_eq!(decimal_of("1e3"), Some((false, "1e3".to_string())));
        assert_eq!(decimal_of("2E-2"), Some((false, "2e-2".to_string())));
        for text in ["", "x", ".", "-", "1.2.3", "e3", "1e", "2 3", "--2"] {
            assert_eq!(decimal_of(text), None, "{text:?}");
        }
    }

    /// `rows` of `sql` in a session, or its refusal's SQLSTATE and words.
    async fn rows(ctx: &SessionContext, sql: &str) -> std::result::Result<usize, String> {
        let found = async { anyhow::Ok(crate::engine::sql(ctx, sql).await?.collect().await?) }.await;
        let words = |e: &anyhow::Error| format!("{} {}", crate::codes::of(e), crate::codes::words(e));
        found.map(|b| b.iter().map(|b| b.num_rows()).sum::<usize>()).map_err(|e| words(&e))
    }

    /// The analyzer rule: a LIMIT's and OFFSET's text as BIGINT, a window's offset as INTEGER, each as Postgres reads it.
    #[tokio::test]
    async fn a_quoted_offset_answers_as_postgres_answers() {
        let ctx = crate::engine::session(SessionConfig::new(), Default::default());
        let v = "(VALUES (1), (2), (3), (4)) AS v(x)";
        assert_eq!(rows(&ctx, &format!("SELECT x FROM {v} ORDER BY x LIMIT ' 2 ' OFFSET '1'")).await, Ok(2));
        assert_eq!(rows(&ctx, &format!("SELECT x FROM {v} ORDER BY x LIMIT '+3'")).await, Ok(3));
        let refusal = rows(&ctx, &format!("SELECT x FROM {v} ORDER BY x LIMIT '1.5'")).await.unwrap_err();
        assert!(refusal.starts_with("22P02") && refusal.contains("invalid input syntax for type bigint"), "{refusal}");
        let big = rows(&ctx, &format!("SELECT x FROM {v} ORDER BY x LIMIT '99999999999999999999'")).await.unwrap_err();
        assert!(big.starts_with("22003"), "{big}");
        assert_eq!(rows(&ctx, &format!("SELECT x, lag(x, '1') OVER (ORDER BY x) AS p FROM {v}")).await, Ok(4));
        assert_eq!(rows(&ctx, &format!("SELECT x, lead(x, ' 1 ') OVER (ORDER BY x) AS n FROM {v}")).await, Ok(4));
        let frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
        assert_eq!(rows(&ctx, &format!("SELECT x, nth_value(x, '2') OVER (ORDER BY x {frame}) AS m FROM {v}")).await, Ok(4));
        let refusal = rows(&ctx, &format!("SELECT x, lag(x, '1.5') OVER (ORDER BY x) AS p FROM {v}")).await.unwrap_err();
        assert!(refusal.starts_with("22P02") && refusal.contains("invalid input syntax for type integer"), "{refusal}");
    }
}
