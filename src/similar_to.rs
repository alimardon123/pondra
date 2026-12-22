//! SIMILAR TO as Postgres reads it: the whole text against SQL's pattern, where `%` is any text, `_` one character and `.`
//! itself, and the rest is a regular expression; the escape is a backslash unless ESCAPE gives another. DataFusion's
//! SimilarTo took the pattern as a regular expression found anywhere in the text, so `'ab' SIMILAR TO 'a'` was true and
//! `'abc' SIMILAR TO 'a.c'` too (DuckDB reads a regular expression of the whole text: tools/duckdb_forms.py's GAPS).
//! `SimilarTo`, an analyzer rule before type coercion, makes each one `regexp_like(x, similar_to_escape(p[, e])[, 'i'])`;
//! `similar_to_escape(p[, e])`, the regular expression, is Postgres's function too (the `postgres` extension registers it).
use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, Result};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{lit, ColumnarValue, Expr, Like, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use pondra_base::{columnar, pg_patterns};
use std::sync::Arc;

/// `similar_to_escape(pattern[, escape])`: the regular expression a SIMILAR TO pattern means, as Postgres makes it (its
/// escape a backslash unless given; `''` none). NULL where either is.
pub fn udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Escape(Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Immutable))))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Escape(Signature);

impl ScalarUDFImpl for Escape {
    fn name(&self) -> &str { "similar_to_escape" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let n = args.number_rows; // (a pattern written in the query: one row, one answer)
            let text = |a: &ColumnarValue| -> Result<Vec<Option<String>>> {
                let c = datafusion::arrow::compute::cast(&a.to_array(n)?, &DataType::Utf8)?;
                Ok(c.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect())
            };
            let patterns = text(&args.args[0])?;
            let escapes = match args.args.get(1) {
                Some(e) => text(e)?,
                None => vec![Some("\\".to_string()); n],
            };
            let rows = (0..n).map(|i| -> Result<Option<String>> {
                let (Some(p), Some(e)) = (&patterns[i], &escapes[i]) else { return Ok(None) };
                let escape = escape_char(e).or_else(|m| exec_err!("similar_to_escape: {m}"))?;
                similar_regex(p, escape).map(Some).or_else(|m| exec_err!("similar_to_escape: {m}"))
            });
            let out: ArrayRef = Arc::new(StringArray::from_iter(rows.collect::<Result<Vec<_>>>()?));
            Ok(out)
        })
    }
}

/// Each `x SIMILAR TO p` as `regexp_like(x, similar_to_escape(p[, escape]))`, NOT for NOT SIMILAR TO and `'i'` as its flag if
/// it is case-insensitive: Postgres's meaning (the whole text matches, `%` and `_` are SQL's), which DataFusion's SimilarTo
/// doesn't have (its regular expression is unanchored). A plan with no SIMILAR TO is left as it is.
#[derive(Debug)]
pub struct SimilarTo;

impl Looks for SimilarTo {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        matches!(e, Expr::SimilarTo(_)) // (its look, and the rule's skip, which asks `wants`)
    }
}

impl AnalyzerRule for SimilarTo {
    fn name(&self) -> &str {
        "pondra_similar_to"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        use crate::optimize::{expr_up, exprs_mapped, plans_up, wants};
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (nearly every step: no SIMILAR TO in it)
            }
            let names = NamePreserver::new(&plan); // (a column keeps the name its expression gave it)
            let t = exprs_mapped(plan, &mut |e| {
                let name = names.save(&e);
                let e = expr_up(e, &mut |e| match e {
                    Expr::SimilarTo(like) => Ok(Transformed::yes(rewritten(like))),
                    e => Ok(Transformed::no(e)),
                })?;
                Ok(e.update_data(|e| name.restore(e)))
            })?;
            if t.transformed { t.map_data(crate::optimize::settled) } else { Ok(t) } // (a node above reads the types its columns have now)
        })
    }
}

/// The `regexp_like` call a SIMILAR TO is (`SimilarTo` above): the escape is a backslash unless ESCAPE says another.
fn rewritten(like: Like) -> Expr {
    let mut pattern_args = vec![*like.pattern];
    if let Some(c) = like.escape_char {
        pattern_args.push(lit(c.to_string()));
    }
    let mut args = vec![*like.expr, udf().call(pattern_args)];
    if like.case_insensitive {
        args.push(lit("i"));
    }
    let matched = datafusion::functions::regex::regexp_like().call(args);
    if like.negated { Expr::Not(Box::new(matched)) } else { matched }
}

/// A SIMILAR TO escape text: none for '', that one character, else an error (Postgres's "invalid escape string").
fn escape_char(e: &str) -> Result<Option<char>, String> {
    let mut cs = e.chars();
    match (cs.next(), cs.next()) {
        (None, _) => Ok(None),
        (Some(c), None) => Ok(Some(c)),
        _ => Err("invalid escape string: the escape must be empty or one character".into()),
    }
}

/// The regular expression Postgres makes of a SIMILAR TO pattern (`similar_escape_internal`, regexp.c), in the `regex`
/// crate's syntax and anchored, so the whole text must match: `%` is any text and `_` one character, `.` is literal, `[…]`
/// is kept, and the rest is a regular expression; the escape makes the next character literal (a trailing one is dropped,
/// as Postgres drops it). `\b` is a backspace, as Postgres's regex reads it (the `regex` crate reads a word boundary).
/// A `"` pair groups what is between, as substring's does; here the group is not captured. `(?s)` in front, so `%` and `_`
/// match a newline too, as they do in Postgres.
pub(crate) fn similar_regex(pattern: &str, escape: Option<char>) -> Result<String, String> {
    let mut out = String::from("(?s)^(?:");
    let (mut after, mut class, mut quotes) = (false, false, 0);
    for c in pattern.chars() {
        if std::mem::take(&mut after) {
            match c {
                '"' if !class => {
                    out.push_str(if quotes % 2 == 0 { "(?:" } else { ")" });
                    quotes += 1;
                }
                'b' => out.push_str("\\x08"),
                _ => {
                    out.push('\\');
                    out.push(c);
                }
            }
        } else if Some(c) == escape {
            after = true;
        } else if class {
            if c == '\\' {
                out.push('\\'); // (inside brackets a backslash is itself)
            }
            out.push(c);
            class = c != ']';
        } else {
            match c {
                '[' => {
                    out.push(c);
                    class = true;
                }
                '%' => out.push_str(".*"),
                '_' => out.push('.'),
                '(' => out.push_str("(?:"),
                '\\' | '.' | '^' | '$' => {
                    out.push('\\');
                    out.push(c);
                }
                _ => out.push(c),
            }
        }
    }
    if quotes % 2 == 1 {
        out.push(')');
    }
    out.push_str(")$");
    Ok(pg_patterns::translated(&out).unwrap_or(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn similar_to_escape_is_postgres_regex() {
        // (psql, Postgres 16: `SELECT similar_to_escape(p)`, with the escape given where it is; `\b` is Pondra's `\x08`)
        let cases: &[(&str, Option<char>, &str)] = &[
            ("a%", BS, "(?s)^(?:a.*)$"),
            ("a_", BS, "(?s)^(?:a.)$"),
            ("a.c", BS, "(?s)^(?:a\\.c)$"),
            ("a|b", BS, "(?s)^(?:a|b)$"),
            ("a*", BS, "(?s)^(?:a*)$"),
            ("ab+", BS, "(?s)^(?:ab+)$"),
            ("a?", BS, "(?s)^(?:a?)$"),
            ("a{2}", BS, "(?s)^(?:a{2})$"),
            ("(a|b)", BS, "(?s)^(?:(?:a|b))$"),
            ("[a-c]", BS, "(?s)^(?:[a-c])$"),
            ("a\\%", BS, "(?s)^(?:a\\%)$"),
            ("a#%", Some('#'), "(?s)^(?:a\\%)$"),
            ("a##%", Some('#'), "(?s)^(?:a\\#.*)$"),
            ("^a", BS, "(?s)^(?:\\^a)$"),
            ("a$", BS, "(?s)^(?:a\\$)$"),
            ("%a%", BS, "(?s)^(?:.*a.*)$"),
            ("a(b)?", BS, "(?s)^(?:a(?:b)?)$"),
            ("[^a]b_", BS, "(?s)^(?:[^a]b.)$"),
            ("[a%]x", BS, "(?s)^(?:[a%]x)$"),
            ("a\\", BS, "(?s)^(?:a)$"),
            ("a\\b", BS, "(?s)^(?:a\\x08)$"),
        ];
        for (p, e, want) in cases {
            assert_eq!(similar_regex(p, *e).unwrap(), *want, "pattern {p:?}");
        }
        assert_eq!(similar_regex("a%", None).unwrap(), "(?s)^(?:a.*)$");
        assert!(escape_char("##").is_err());
        assert_eq!(escape_char("").unwrap(), None);
    }

    /// The default escape, a backslash.
    const BS: Option<char> = Some('\\');

    #[test]
    fn similar_to_escape_matches_as_postgres_matches() {
        // (psql: `SELECT s SIMILAR TO p [ESCAPE e]`, the whole text against the pattern; `true` and `false` as Postgres answers)
        let cases: &[(&str, &str, Option<char>, bool)] = &[
            ("ab", "a", BS, false),
            ("ab", "a%", BS, true),
            ("a.c", "a.c", BS, true),
            ("abc", "a.c", BS, false),
            ("b", "a|b", BS, true),
            ("ab", "(a|b)+", BS, true),
            ("aa", "a{2}", BS, true),
            ("a", "a{2}", BS, false),
            ("ac", "a[a-c]", BS, true),
            ("a%", "a\\%", BS, true),
            ("a", "a\\%", BS, false),
            ("a%", "a#%", Some('#'), true),
            ("ax", "a#%", Some('#'), false),
            ("a%x", "a##%", Some('#'), false),
            ("a", "^a", BS, false),
            ("^a", "^a", BS, true),
            ("a$", "a\\$", BS, true),
            ("a", "a\\", BS, true),
            ("a\u{8}", "a\\b", BS, true),
            ("a.b", "a.b", None, true),
            ("a\nb", "a%", BS, true),
            ("a", "a|", BS, true),
            ("hello world", "%\\mworld", BS, true),
        ];
        for (s, p, e, want) in cases {
            let re = regex::Regex::new(&similar_regex(p, *e).unwrap()).unwrap();
            assert_eq!(re.is_match(s), *want, "{s:?} SIMILAR TO {p:?}");
        }
    }
}
