//! Postgres's regular expressions (ARE) where the `regex` crate refuses their escapes: `\m` and `\M` (a word's start and
//! end), `\y` and `\Y` (a word boundary and not one) and `\Z` (the text's end), and `[[:<:]]` and `[[:>:]]` (the same as
//! `\m` and `\M`, which the crate reads as a class of `:` and `<` or `>`). `PgRegex`, an analyzer rule, writes each literal
//! pattern in the crate's syntax (`~`, `~*`, `!~`, `!~*` and the pattern of each `regexp_*` function). Only refused escapes
//! are translated: `\b` and `\B` stay (Postgres reads backspace and backslash, DuckDB users a word boundary, and both parse).
//! A pattern that is not a literal (`x ~ col`) is not translated and errors as before. `substring(x FROM p)` is planned in
//! engine.rs to `pondra_substring` (`substring`): the first group of the first match, else the whole match, and NULL where
//! nothing matches or the group took no part.
use datafusion::arrow::array::{Array, AsArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{ColumnarValue, Expr, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use pondra_base::columnar;
use std::sync::Arc;

/// The functions whose second argument (index 1) is a pattern.
const PATTERN_AT_1: &[&str] = &["regexp_like", "regexp_match", "regexp_replace", "regexp_count", "regexp_instr", "regexp_substr", "regexp_extract_all", "regexp_split_to_array", "string_split_regex", "pondra_substring"];

/// `pondra_substring(x, p)`: Postgres's `substring(x FROM p)` with a text `p`, a regular expression (engine.rs's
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
                    _ => regex::Regex::new(pattern).map_err(|e| crate::codes::for_datafusion(crate::codes::coded("2201B", format!("invalid regular expression: {e}"))))?,
                };
                let group = usize::from(re.captures_len() > 1); // (group 1 where there is one, else the whole match)
                out.append_option(re.captures(s.value(i)).and_then(|c| c.get(group)).map(|m| m.as_str()));
                compiled = Some((pattern, re));
            }
            Ok(Arc::new(out.finish()))
        })
    }
}

/// A Postgres pattern (ARE) in the `regex` crate's syntax, where it has an escape that crate refuses or misreads (its own
/// reading otherwise): `\m` and `[[:<:]]` a word's start, `\M` and `[[:>:]]` a word's end, `\y` a word boundary, `\Y` not one,
/// `\Z` the text's end. None when it has none (the pattern is the crate's as it is). Inside a bracket expression nothing
/// is changed; `\\` is one escaped backslash.
pub(crate) fn escapes(p: &str) -> Option<String> {
    let mut out = String::with_capacity(p.len() + 8);
    let mut changed = false;
    let mut i = 0;
    while i < p.len() {
        let rest = &p[i..];
        let c = rest.chars().next().unwrap_or_default(); // (i is at a character's start)
        if c == '\\' {
            match rest[1..].chars().next() {
                None => {
                    out.push('\\'); // (a trailing lone backslash: copied)
                    i += 1;
                }
                Some(e) => {
                    let mapped = match e {
                        'm' => Some(r"\b{start}"),
                        'M' => Some(r"\b{end}"),
                        'y' => Some(r"\b"),
                        'Y' => Some(r"\B"),
                        'Z' => Some(r"\z"),
                        _ => None,
                    };
                    match mapped {
                        Some(m) => {
                            out.push_str(m);
                            changed = true;
                        }
                        None => {
                            out.push('\\');
                            out.push(e);
                        }
                    }
                    i += 1 + e.len_utf8();
                }
            }
        } else if rest.starts_with("[[:<:]]") {
            out.push_str(r"\b{start}");
            changed = true;
            i += 7;
        } else if rest.starts_with("[[:>:]]") {
            out.push_str(r"\b{end}");
            changed = true;
            i += 7;
        } else if c == '[' {
            let n = bracket_len(rest);
            out.push_str(&rest[..n]);
            i += n;
        } else {
            out.push(c);
            i += c.len_utf8();
        }
    }
    changed.then_some(out)
}

/// The byte length of the bracket expression that starts `s` (at its `[`): through its closing `]`, or all of `s` when it
/// is unclosed. Inside it nothing is an escape: `\c` pairs are copied whole, and `[:…:]`, `[.….]` and `[=…=]` too.
fn bracket_len(s: &str) -> usize {
    let b = s.as_bytes();
    let mut i = 1;
    if b.get(i) == Some(&b'^') {
        i += 1;
    }
    if b.get(i) == Some(&b']') {
        i += 1;
    }
    while i < b.len() {
        match b[i] {
            b'\\' => i += 2,
            b']' => return i + 1,
            b'[' if matches!(b.get(i + 1), Some(b':' | b'.' | b'=')) => {
                let closer = format!("{}]", b[i + 1] as char);
                match s[i + 2..].find(&closer) {
                    Some(k) => i += 2 + k + 2,
                    None => return s.len(),
                }
            }
            _ => i += 1,
        }
    }
    s.len()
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

/// The literal `e` with its text translated, keeping its ScalarValue kind and metadata; None when it is no literal to translate.
fn translated_literal(e: &Expr) -> Option<Expr> {
    let Expr::Literal(v, meta) = e else { return None };
    let out = escapes(text_of(e)?)?;
    let v = match v {
        ScalarValue::LargeUtf8(_) => ScalarValue::LargeUtf8(Some(out)),
        ScalarValue::Utf8View(_) => ScalarValue::Utf8View(Some(out)),
        _ => ScalarValue::Utf8(Some(out)),
    };
    Some(Expr::Literal(v, meta.clone()))
}

/// What `PgRegex` rewrites in `e`: a regular expression written as a literal with an escape `escapes` translates (the
/// pattern of `~`, `~*`, `!~`, `!~*` and of each function in `PATTERN_AT_1`).
fn rewrites(e: &Expr) -> bool {
    let pattern = match e {
        Expr::BinaryExpr(BinaryExpr { op, right, .. }) if is_regex_op(*op) => Some(&**right),
        Expr::ScalarFunction(f) if is_pattern_fn(f) => f.args.get(1),
        _ => None,
    };
    pattern.and_then(translated_literal).is_some()
}

/// The regular expressions written as literals with Postgres's escapes (`rewrites`), in the crate's syntax.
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
                    Expr::BinaryExpr(mut b) if is_regex_op(b.op) => match translated_literal(&b.right) {
                        Some(lit) => {
                            b.right = Box::new(lit);
                            Ok(Transformed::yes(Expr::BinaryExpr(b)))
                        }
                        None => Ok(Transformed::no(Expr::BinaryExpr(b))),
                    },
                    Expr::ScalarFunction(mut f) if is_pattern_fn(&f) => match f.args.get(1).and_then(translated_literal) {
                        Some(lit) => {
                            f.args[1] = lit;
                            Ok(Transformed::yes(Expr::ScalarFunction(f)))
                        }
                        None => Ok(Transformed::no(Expr::ScalarFunction(f))),
                    },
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

    #[test]
    fn escapes_translate_only_what_the_crate_refuses() {
        let cases: &[(&str, Option<&str>)] = &[
            (r"\mfoo\M", Some(r"\b{start}foo\b{end}")),
            (r"\yx\Y", Some(r"\bx\B")),
            (r"c\Z", Some(r"c\z")),
            (r"[[:<:]]a[[:>:]]", Some(r"\b{start}a\b{end}")),
            (r"a\d+", None),
            (r"\\m", None),
            (r"[\m]", None),
            (r"[]m]\m", Some(r"[]m]\b{start}")),
            (r"[[:alpha:]]\M", Some(r"[[:alpha:]]\b{end}")),
            (r"[[:alpha:", None),
            (r"\b", None),
            (r"abc\", None),
        ];
        for (p, want) in cases {
            assert_eq!(escapes(p).as_deref(), *want, "pattern {p:?}");
            if let Some(out) = escapes(p) {
                regex::Regex::new(&out).unwrap_or_else(|e| panic!("{out:?} from {p:?}: {e}"));
            }
        }
    }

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
