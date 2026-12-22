//! Postgres's regular expressions where they are not compiled by `pg_matches`: the operators `~`, `~*`, `!~` and `!~*`, and the
//! functions `regexp_extract_all` and `string_split_regex` (`PATTERN_AT_1`). Their patterns are translated by `pg_patterns`
//! (Postgres's escapes, classes and brackets, in the `regex` crate's syntax), and `.` matches a newline as in Postgres: an
//! operator's literal pattern is written translated with `(?s)` in front where it has a `.`, and any other pattern becomes
//! `regexp_like(x, p)`, which `pg_matches` compiles. `PgRegex`, an analyzer rule, makes these. `substring(x FROM p)` is
//! planned in engine.rs to `pondra_substring` (`substring`): the first group of the first match, else the whole match, and
//! NULL where nothing matches or the group took no part.
use datafusion::arrow::array::{Array, AsArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{lit, ColumnarValue, Expr, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use pondra_base::{columnar, pg_matches, pg_patterns};
use std::sync::Arc;

/// The functions whose second argument (index 1) is a pattern and that `pg_matches` and `pondra_substring` don't compile.
const PATTERN_AT_1: &[&str] = &["regexp_extract_all", "string_split_regex"];

/// `pondra_substring(x, p)`: Postgres's `substring(x FROM p)` with a text `p`, a regular expression compiled as `pg_matches`
/// compiles one (engine.rs's
/// `plan_substring` plans to it, and `engine::own` registers it): the text of the first match's first group, or of the whole
/// match when `p` has no group; NULL where nothing matches or the group took no part (`substring('b' FROM '(a)?(b)')` is
/// NULL, as in Postgres 16), and where either argument is NULL.
pub fn substring() -> ScalarUDF {
    ScalarUDF::new_from_impl(Substring(Signature::string(2, Volatility::Immutable)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Substring(Signature);

impl ScalarUDFImpl for Substring {
    fn name(&self) -> &str {
        "pondra_substring"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let cols = crate::duck_text::columns(&args, &[DataType::Utf8, DataType::Utf8])?;
            let (s, p) = (cols[0].as_string::<i32>(), cols[1].as_string::<i32>());
            let mut out = StringBuilder::with_capacity(s.len(), 0);
            let mut compiled: Option<(&str, regex::Regex)> = None; // (the last row's pattern, kept for rows that share it)
            for i in 0..s.len() {
                if s.is_null(i) || p.is_null(i) {
                    out.append_null();
                    continue;
                }
                let pattern = p.value(i);
                let re = match compiled.take() {
                    Some((at, re)) if at == pattern => re,
                    _ => pg_matches::default_regex(pattern)?,
                };
                let group = usize::from(re.captures_len() > 1); // (group 1 where there is one, else the whole match)
                out.append_option(re.captures(s.value(i)).and_then(|c| c.get(group)).map(|m| m.as_str()));
                compiled = Some((pattern, re));
            }
            Ok(Arc::new(out.finish()))
        })
    }
}

/// The text of a string literal (any of the three string types).
pub(crate) fn text_of(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) => Some(s),
        _ => None,
    }
}

fn is_regex_op(op: Operator) -> bool {
    matches!(op, Operator::RegexMatch | Operator::RegexIMatch | Operator::RegexNotMatch | Operator::RegexNotIMatch)
}

fn is_pattern_fn(f: &ScalarFunction) -> bool {
    PATTERN_AT_1.contains(&f.func.name())
}

/// The literal `e` with its text `pattern` gives (None where it gives none), keeping its ScalarValue kind and metadata.
fn translated_literal(e: &Expr, pattern: fn(&str) -> Option<String>) -> Option<Expr> {
    let Expr::Literal(v, meta) = e else { return None };
    let out = pattern(text_of(e)?)?;
    let v = match v {
        ScalarValue::LargeUtf8(_) => ScalarValue::LargeUtf8(Some(out)),
        ScalarValue::Utf8View(_) => ScalarValue::Utf8View(Some(out)),
        _ => ScalarValue::Utf8(Some(out)),
    };
    Some(Expr::Literal(v, meta.clone()))
}

/// The pattern of an operator in the crate's syntax: translated, and `(?s)` in front where it has a `.` (Postgres's `.`
/// matches a newline). None when there is nothing to change, and for `.*` alone, which DataFusion reads as "is not NULL".
fn operator_pattern(p: &str) -> Option<String> {
    let t = pg_patterns::translated(p);
    let dot = p != ".*" && !p.starts_with("(?s)") && pg_patterns::has_dot(p);
    if t.is_none() && !dot {
        return None;
    }
    let body = t.unwrap_or_else(|| p.to_string());
    Some(if dot { format!("(?s){body}") } else { body })
}

/// What `PgRegex` rewrites in `e`: an operator whose literal pattern `operator_pattern` changes, an operator with a pattern
/// that is not a literal, and a function of `PATTERN_AT_1` whose literal pattern translates.
fn rewrites(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(BinaryExpr { op, right, .. }) if is_regex_op(*op) => match text_of(right) {
            Some(p) => operator_pattern(p).is_some(),
            None => true, // (a pattern from a column or an expression: `regexp_like`)
        },
        Expr::ScalarFunction(f) if is_pattern_fn(f) => f.args.get(1).and_then(|a| translated_literal(a, pg_patterns::translated)).is_some(),
        _ => false,
    }
}

/// `s ~ p` (`~*`, `!~`, `!~*`) over a pattern that is not a literal, as `regexp_like(s, p)`, with 'i' for `~*` and `!~*`, and
/// under NOT for `!~` and `!~*`: `pg_matches` compiles the pattern, translated.
fn like_call(b: BinaryExpr) -> Expr {
    let op = b.op;
    let mut args = vec![*b.left, *b.right];
    if matches!(op, Operator::RegexIMatch | Operator::RegexNotIMatch) {
        args.push(lit("i"));
    }
    let matched = pg_matches::regexp_like().call(args);
    if matches!(op, Operator::RegexNotMatch | Operator::RegexNotIMatch) { Expr::Not(Box::new(matched)) } else { matched }
}

/// The regular expressions `PgRegex` writes (`rewrites`), in the crate's syntax.
#[derive(Debug)]
pub struct PgRegex;

impl Looks for PgRegex {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        rewrites(e) // (its look, and the rule's skip, which asks `wants`)
    }
}

impl AnalyzerRule for PgRegex {
    fn name(&self) -> &str {
        "pondra_pg_regex"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        use crate::optimize::{expr_up, exprs_mapped, plans_up, wants};
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (nearly every step: no such literal in it)
            }
            let names = NamePreserver::new(&plan); // (a column keeps the name its expression gave it)
            let t = exprs_mapped(plan, &mut |e| {
                let name = names.save(&e);
                let e = expr_up(e, &mut |e| match e {
                    Expr::BinaryExpr(mut b) if is_regex_op(b.op) => {
                        let literal = text_of(&b.right).is_some();
                        match translated_literal(&b.right, operator_pattern) {
                            Some(lit) => {
                                b.right = Box::new(lit);
                                Ok(Transformed::yes(Expr::BinaryExpr(b)))
                            }
                            None if literal => Ok(Transformed::no(Expr::BinaryExpr(b))),
                            None => Ok(Transformed::yes(like_call(b))),
                        }
                    }
                    Expr::ScalarFunction(mut f) if is_pattern_fn(&f) => {
                        match f.args.get(1).and_then(|a| translated_literal(a, pg_patterns::translated)) {
                            Some(lit) => {
                                f.args[1] = lit;
                                Ok(Transformed::yes(Expr::ScalarFunction(f)))
                            }
                            None => Ok(Transformed::no(Expr::ScalarFunction(f))),
                        }
                    }
                    e => Ok(Transformed::no(e)),
                })?;
                Ok(e.update_data(|e| name.restore(e)))
            })?;
            if t.transformed { t.map_data(crate::optimize::settled) } else { Ok(t) } // (a node above reads the types its columns have now)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    fn session() -> datafusion::prelude::SessionContext {
        crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()))
    }

    /// The one column of `sql`'s rows as text (`NULL` for a NULL), or the error's words.
    async fn column(sql: &str) -> std::result::Result<Vec<String>, String> {
        let batches = crate::engine::sql(&session(), sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let mut out = vec![];
        for b in &batches {
            let c = b.column(0);
            for i in 0..c.len() {
                out.push(if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() });
            }
        }
        Ok(out)
    }

    #[tokio::test]
    async fn sql_regex_escapes_answer_as_postgres() {
        // (Postgres 16's answers, except `substring('abc' from '2')`, which is DuckDB's reading: Postgres gives NULL)
        let cases: &[(&str, &str)] = &[
            (r"SELECT 'hello world' ~ '\mworld'", "true"),
            (r"SELECT 'helloworld' ~ '\mworld'", "false"),
            (r"SELECT 'hello world' ~ 'hello\M'", "true"),
            (r"SELECT 'hello world' ~ '\yworld\y'", "true"),
            (r"SELECT 'helloworld' ~ '\Yworld'", "true"),
            (r"SELECT 'abc' ~ 'c\Z'", "true"),
            (r"SELECT 'a b' ~ '[[:<:]]b'", "true"),
            (r"SELECT ':' ~ '[[:<:]]'", "false"),
            (r"SELECT 'hello world' SIMILAR TO '%\mworld'", "true"),
            (r"SELECT 'hello world' !~ '\mxyz'", "true"),
            (r"SELECT regexp_replace('foo bar', '\mbar', 'X')", "foo X"),
            (r"SELECT substring('foo bar' from '\m(b..)')", "bar"),
            (r"SELECT substring('foobar' from 'o+')", "oo"),
            (r"SELECT substring('Thomas' from '...$')", "mas"),
            (r"SELECT substring('abc' from 'x')", "NULL"),
            (r"SELECT substring('b' from '(a)?(b)')", "NULL"),
            (r"SELECT substring('ab' from '(a)?(b)')", "a"),
            (r"SELECT substring('xab' from '(?:x)(a)')", "a"),
            (r"SELECT substring(NULL from '(a)')", "NULL"),
            (r"SELECT string_agg(coalesce(substring(x from '(\d+)'), '-'), ',' ORDER BY i) FROM (VALUES (1, 'a12'), (2, 'b'), (3, NULL), (4, 'c3')) AS t(i, x)", "12,-,-,3"),
            (r"SELECT substring('abc' from '2')", "bc"),
            (r"SELECT substring('Thomas' from 2 for 3)", "hom"),
        ];
        for (sql, want) in cases {
            let got = column(sql).await.unwrap_or_else(|e| vec![format!("error: {e}")]);
            assert_eq!(got, vec![want.to_string()], "{sql}");
        }
    }
}
