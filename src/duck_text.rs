//! DuckDB's text functions DataFusion hasn't: `regexp_extract_all`, `jaro_similarity`, `jaro_winkler_similarity`,
//! `damerau_levenshtein`, `hamming` (and `mismatches`), `jaccard`, `format_bytes` (and `formatreadablesize`),
//! `formatreadabledecimalsize` and `to_base`. Texts are counted in bytes where DuckDB counts them so, and in characters
//! where it does (`regexp_extract_all`'s pattern).

use crate::codes::{coded, for_datafusion};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use std::collections::HashSet;
use std::sync::Arc;

/// Registers the functions in `ctx`.
pub fn register(ctx: &SessionContext) {
    let arity = |ns: &[usize]| Signature::one_of(ns.iter().map(|&n| TypeSignature::Any(n)).collect(), Volatility::Immutable);
    ctx.register_udf(ScalarUDF::new_from_impl(RegexpExtractAll(arity(&[2, 3, 4]))));
    ctx.register_udf(ScalarUDF::new_from_impl(Pair { name: "jaro_similarity", which: Which::Jaro, signature: arity(&[2, 3]), aliases: vec![] }));
    ctx.register_udf(ScalarUDF::new_from_impl(Pair { name: "jaro_winkler_similarity", which: Which::JaroWinkler, signature: arity(&[2, 3]), aliases: vec![] }));
    ctx.register_udf(ScalarUDF::new_from_impl(Pair { name: "damerau_levenshtein", which: Which::Damerau, signature: Signature::string(2, Volatility::Immutable), aliases: vec![] }));
    ctx.register_udf(ScalarUDF::new_from_impl(Pair { name: "hamming", which: Which::Hamming, signature: Signature::string(2, Volatility::Immutable), aliases: vec!["mismatches".into()] }));
    ctx.register_udf(ScalarUDF::new_from_impl(Pair { name: "jaccard", which: Which::Jaccard, signature: Signature::string(2, Volatility::Immutable), aliases: vec![] }));
    ctx.register_udf(ScalarUDF::new_from_impl(FormatBytes { decimal: false, signature: Signature::uniform(1, vec![DataType::Int64], Volatility::Immutable), aliases: vec!["formatreadablesize".into()] }));
    ctx.register_udf(ScalarUDF::new_from_impl(FormatBytes { decimal: true, signature: Signature::uniform(1, vec![DataType::Int64], Volatility::Immutable), aliases: vec![] }));
    ctx.register_udf(ScalarUDF::new_from_impl(ToBase(arity(&[2, 3]))));
}

/// A refusal coded 22023, with DuckDB's words.
fn bad(message: impl Into<String>) -> DataFusionError { for_datafusion(coded("22023", message)) }

/// The arguments as arrays of the types given (one per argument, each `number_rows` long), and whether every argument was
/// a Scalar, so that the answer is one row's.
pub(crate) fn columns(args: &ScalarFunctionArgs, types: &[DataType]) -> Result<(Vec<ArrayRef>, bool)> {
    let one_row = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let cols = args.args.iter().zip(types).map(|(a, t)| a.cast_to(t, None)?.into_array(args.number_rows)).collect::<Result<Vec<_>>>()?;
    Ok((cols, one_row))
}

/// One answer per row, NULL where an argument is NULL: `value(i)` is row `i`'s, for a row none of whose arguments is.
fn rows<T>(cols: &[ArrayRef], n: usize, mut value: impl FnMut(usize) -> Result<T>) -> Result<Vec<Option<T>>> {
    (0..n).map(|i| match cols.iter().any(|c| c.is_null(i)) {
        true => Ok(None),
        false => value(i).map(Some),
    }).collect()
}

/// The column as it is, or one row's answer as a Scalar when every argument was a Scalar.
pub(crate) fn answer(array: ArrayRef, one_row: bool) -> Result<ColumnarValue> {
    Ok(match one_row {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?),
        false => ColumnarValue::Array(array),
    })
}

/// `regexp_extract_all(s, re[, group[, options]])`: the text of `group` (0, the whole match, by default) in each match of
/// `re` in `s`, left to right, as a list; a group that took no part is a NULL item. Options: `i` case-insensitive, `c`
/// case-sensitive (the last of the two counts), `l` the pattern as literal text.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpExtractAll(Signature);

impl ScalarUDFImpl for RegexpExtractAll {
    fn name(&self) -> &str { "regexp_extract_all" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (cols, one_row) = columns(&args, &[DataType::Utf8, DataType::Utf8, DataType::Int64, DataType::Utf8])?;
        let (s, p) = (cols[0].as_string::<i32>(), cols[1].as_string::<i32>());
        let groups = cols.get(2).map(|c| c.as_primitive::<Int64Type>());
        let flags = cols.get(3).map(|c| c.as_string::<i32>());
        let mut out = ListBuilder::new(StringBuilder::new());
        let mut compiled: Option<((&str, &str), regex::Regex)> = None; // (the last row's pattern and options, kept for rows that share them)
        for i in 0..s.len() {
            if cols.iter().any(|c| c.is_null(i)) {
                out.append(false);
                continue;
            }
            let (text, pattern) = (s.value(i), p.value(i));
            let options = flags.map_or("", |f| f.value(i));
            let re = match compiled.take() {
                Some((key, re)) if key == (pattern, options) => re,
                _ => compile(pattern, options)?,
            };
            let group = groups.map_or(0, |g| g.value(i));
            for caps in all_matches(&re, text) {
                if group < 0 {
                    continue;
                }
                let g = group as usize;
                if g >= re.captures_len() {
                    return Err(bad(format!("Pattern has {} groups. Cannot access group {group}", re.captures_len() - 1)));
                }
                out.values().append_option(caps.get(g).map(|m| m.as_str()));
            }
            out.append(true);
            compiled = Some(((pattern, options), re));
        }
        let array: ArrayRef = Arc::new(out.finish());
        answer(array, one_row)
    }
}

/// `re` with the options applied (`i`, `c`, `l` and `s`, in order; `m`, `n` and `p` are accepted and change nothing, as Rust's
/// regex is already newline-sensitive, the way DuckDB 2.0's are; `g` is refused as DuckDB refuses it outside regexp_replace,
/// 12-06 audit L15; any other letter is refused).
fn compile(pattern: &str, options: &str) -> Result<regex::Regex> {
    let (mut insensitive, mut literal, mut dot_all) = (false, false, false);
    for o in options.chars() {
        match o {
            'i' => insensitive = true,
            'c' => insensitive = false,
            'l' => literal = true,
            's' => dot_all = true,
            'm' | 'n' | 'p' => {}
            'g' => return Err(bad("Option 'g' (global replace) is only valid for regexp_replace")),
            other => return Err(bad(format!("Unrecognized Regex option {other}"))),
        }
    }
    let pattern = if literal { regex::escape(pattern) } else { pattern.to_string() };
    regex::RegexBuilder::new(&pattern).case_insensitive(insensitive).dot_matches_new_line(dot_all).build().map_err(|e| bad(format!("regexp_extract_all: {e}")))
}

/// The matches of `re` in `s` as RE2 gives them: an empty match right after a match that isn't empty is kept (`a*` in
/// 'aaa' matches 'aaa' and then ''), which the regex crate's iterator drops.
fn all_matches<'h>(re: &regex::Regex, s: &'h str) -> Vec<regex::Captures<'h>> {
    let (mut out, mut at, mut empty_at) = (Vec::new(), 0, None);
    while at <= s.len() {
        let Some(caps) = re.captures_at(s, at) else { break };
        let Some(whole) = caps.get(0) else { break };
        let start = whole.start();
        if whole.is_empty() && empty_at == Some(start) {
            at = s[start..].chars().next().map_or(s.len() + 1, |c| start + c.len_utf8());
            continue;
        }
        empty_at = whole.is_empty().then_some(start);
        at = whole.end();
        out.push(caps);
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Which { Jaro, JaroWinkler, Damerau, Hamming, Jaccard }

/// The two-text measures: `jaro_similarity` and `jaro_winkler_similarity` (a cutoff third), `damerau_levenshtein`,
/// `hamming` and `jaccard`, each over the texts' bytes as DuckDB counts them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Pair { name: &'static str, which: Which, signature: Signature, aliases: Vec<String> }

impl ScalarUDFImpl for Pair {
    fn name(&self) -> &str { self.name }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.which {
            Which::Damerau | Which::Hamming => DataType::Int64,
            Which::Jaro | Which::JaroWinkler | Which::Jaccard => DataType::Float64,
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (cols, one_row) = columns(&args, &[DataType::Utf8, DataType::Utf8, DataType::Float64])?;
        let (a, b) = (cols[0].as_string::<i32>(), cols[1].as_string::<i32>());
        let cutoff = cols.get(2).map(|c| c.as_primitive::<Float64Type>());
        let n = a.len();
        let array: ArrayRef = match self.which {
            Which::Jaro | Which::JaroWinkler => {
                let winkler = self.which == Which::JaroWinkler;
                Arc::new(Float64Array::from(rows(&cols, n, |i| {
                    let (x, y) = (a.value(i), b.value(i));
                    let score = if x.is_empty() || y.is_empty() { 0.0 } else { similarity(x, y, winkler) };
                    let cut = cutoff.map_or(0.0, |c| c.value(i));
                    Ok(if score < cut { 0.0 } else { score })
                })?))
            }
            Which::Damerau => Arc::new(Int64Array::from(rows(&cols, n, |i| damerau(a.value(i), b.value(i)))?)),
            Which::Hamming => Arc::new(Int64Array::from(rows(&cols, n, |i| hamming(a.value(i), b.value(i)))?)),
            Which::Jaccard => Arc::new(Float64Array::from(rows(&cols, n, |i| jaccard(a.value(i), b.value(i)))?)),
        };
        answer(array, one_row)
    }
}

/// The most cells `damerau_levenshtein`'s table may have (64 MB of them): two texts of about 2,900 bytes each.
const DAMERAU_CELLS: usize = 1 << 23;

/// The Damerau-Levenshtein distance of two texts' bytes, as DuckDB's: any two letters swapped count one edit, wherever
/// they stand, so the table is both lengths multiplied (strsim's, as DuckDB's). Past `DAMERAU_CELLS` it is refused (54000)
/// before any of it is made: two 100,000-byte texts would ask for 80 GB (12-11 audit H2).
fn damerau(x: &str, y: &str) -> Result<i64> {
    let cells = (x.len() + 2).saturating_mul(y.len() + 2);
    if cells > DAMERAU_CELLS {
        return Err(for_datafusion(coded("54000", format!(
            "damerau_levenshtein compares two texts through a table of their lengths multiplied: {} and {} bytes make {cells} cells, past its {DAMERAU_CELLS}: compare shorter texts, or use levenshtein, which keeps two rows",
            x.len(), y.len()))));
    }
    Ok(strsim::generic_damerau_levenshtein(x.as_bytes(), y.as_bytes()) as i64)
}

/// Jaro or Jaro-Winkler similarity over the texts' bytes, as strsim computes them.
fn similarity(x: &str, y: &str, winkler: bool) -> f64 {
    // (each byte as the one char of its value, so strsim's char measures count bytes)
    let (x, y): (String, String) = (x.bytes().map(char::from).collect(), y.bytes().map(char::from).collect());
    match winkler {
        true => strsim::jaro_winkler(&x, &y),
        false => strsim::jaro(&x, &y),
    }
}

/// The bytes at which two texts of one length differ.
fn hamming(x: &str, y: &str) -> Result<i64> {
    let (x, y) = (x.as_bytes(), y.as_bytes());
    if x.len() != y.len() {
        return Err(bad("Mismatch Function: Strings must be of equal length!"));
    }
    if x.is_empty() {
        return Err(bad("Mismatch Function: Strings must be of length > 0!"));
    }
    Ok(x.iter().zip(y).filter(|(a, b)| a != b).count() as i64)
}

/// The bytes both texts have, over the bytes either has; a text can't be empty.
fn jaccard(x: &str, y: &str) -> Result<f64> {
    if x.is_empty() || y.is_empty() {
        return Err(bad("Jaccard Function: An argument too short!"));
    }
    let (x, y): (HashSet<u8>, HashSet<u8>) = (x.bytes().collect(), y.bytes().collect());
    Ok(x.intersection(&y).count() as f64 / x.union(&y).count() as f64)
}

/// `format_bytes(n)` (and `formatreadablesize`), or `formatreadabledecimalsize(n)`: `n` bytes as DuckDB writes them, the
/// largest unit whose size `n` reaches (KiB to PiB by 1024, or kB to PB by 1000), with one decimal, truncated.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FormatBytes { decimal: bool, signature: Signature, aliases: Vec<String> }

impl ScalarUDFImpl for FormatBytes {
    fn name(&self) -> &str { if self.decimal { "formatreadabledecimalsize" } else { "format_bytes" } }
    fn aliases(&self) -> &[String] { &self.aliases }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (cols, one_row) = columns(&args, &[DataType::Int64])?;
        let n = cols[0].as_primitive::<Int64Type>();
        let array = StringArray::from(rows(&cols, n.len(), |i| Ok(readable(n.value(i), self.decimal)))?);
        answer(Arc::new(array), one_row)
    }
}

fn readable(n: i64, decimal: bool) -> String {
    let (base, units): (i128, [&str; 5]) = match decimal {
        true => (1000, ["kB", "MB", "GB", "TB", "PB"]),
        false => (1024, ["KiB", "MiB", "GiB", "TiB", "PiB"]),
    };
    let (n, size) = (n as i128, (n as i128).abs());
    if size < base {
        return match size {
            1 => format!("{n} byte"),
            _ => format!("{n} bytes"),
        };
    }
    let k = (1..=5u32).rev().find(|&k| size >= base.pow(k)).unwrap_or(1);
    // (DuckDB 2.0's rule, checked on 14 values and at each tenth's threshold, 12-06 audit L15: each unit below the one shown is
    // divided out by integer division, then the whole part is x / base and the tenth (x % base) * 10 / base, both floored:
    // 1258292 is 1.1 MiB (its KiB count is 1228, tenth 1), 1572863 is 1.4 MiB, its KiB count 1535, not the exact 1.4999 rounded up)
    let x = size / base.pow(k - 1);
    let sign = if n < 0 { "-" } else { "" };
    format!("{sign}{}.{} {}", x / base, (x % base) * 10 / base, units[k as usize - 1])
}

/// `to_base(n, radix[, min_length])`: `n` in `radix` (2 to 36), its digits upper-case, padded on the left with zeros to
/// `min_length`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToBase(Signature);

impl ScalarUDFImpl for ToBase {
    fn name(&self) -> &str { "to_base" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (cols, one_row) = columns(&args, &[DataType::Int64, DataType::Int64, DataType::Int64])?;
        let (n, radix) = (cols[0].as_primitive::<Int64Type>(), cols[1].as_primitive::<Int64Type>());
        let min_length = cols.get(2).map(|c| c.as_primitive::<Int64Type>());
        let array = StringArray::from(rows(&cols, n.len(), |i| to_base(n.value(i), radix.value(i), min_length.map_or(0, |m| m.value(i))))?);
        answer(Arc::new(array), one_row)
    }
}

fn to_base(n: i64, radix: i64, min_length: i64) -> Result<String> {
    const DIGITS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    if n < 0 {
        return Err(bad("'to_base' number must be greater than or equal to 0"));
    }
    if !(2..=36).contains(&radix) {
        return Err(bad("'to_base' radix must be between 2 and 36"));
    }
    if !(0..=64).contains(&min_length) {
        return Err(bad("'to_base' min_length must be between 0 and 64"));
    }
    let (base, mut m, mut digits) = (radix as u64, n as u64, Vec::new());
    loop {
        digits.push(DIGITS[(m % base) as usize] as char);
        m /= base;
        if m == 0 {
            break;
        }
    }
    while (digits.len() as i64) < min_length {
        digits.push('0');
    }
    Ok(digits.iter().rev().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    /// A query's one answer as its text, or its error's text.
    async fn ask(ctx: &SessionContext, sql: &str) -> std::result::Result<String, String> {
        let batches = ctx.sql(sql).await.map_err(|e| e.to_string())?.collect().await.map_err(|e| e.to_string())?;
        datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).map_err(|e| e.to_string())
    }

    async fn refused(ctx: &SessionContext, sql: &str) -> String { ask(ctx, sql).await.err().expect(sql) }

    #[tokio::test]
    async fn regexp_extract_all_answers_as_duckdb_does() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let cases = [
            ("SELECT regexp_extract_all('a1b22', '\\d+')", "[1, 22]"),
            ("SELECT regexp_extract_all('a1b22c', '([a-z])(\\d+)', 2)", "[1, 22]"),
            ("SELECT regexp_extract_all('AbA', 'a', 0, 'i')", "[A, A]"),
            ("SELECT regexp_extract_all('ABC', 'b', 0, 'ci')", "[B]"),
            ("SELECT regexp_extract_all('ABC', 'b', 0, 'ic')", "[]"),
            ("SELECT regexp_extract_all('xyz', '\\d')", "[]"),
            ("SELECT regexp_extract_all('xyz', '\\d', 5)", "[]"),
            ("SELECT regexp_extract_all('a.c', '.', 0, 'l')", "[.]"),
            ("SELECT regexp_extract_all('héllo', '.')", "[h, é, l, l, o]"),
            ("SELECT regexp_extract_all('a1b22', '\\d+', 0)", "[1, 22]"),
            ("SELECT regexp_extract_all('ab', '(a)|(b)', 0)", "[a, b]"),
            ("SELECT array_element(regexp_extract_all('ab', '(a)|(b)', 2), 2)", "b"),
            ("SELECT array_element(regexp_extract_all('ab', '(a)|(b)', 2), 1) IS NULL", "true"),
            ("SELECT len(regexp_extract_all('aaa', 'a*')) = 2 AND array_element(regexp_extract_all('aaa', 'a*'), 1) = 'aaa' AND array_element(regexp_extract_all('aaa', 'a*'), 2) = ''", "true"),
            ("SELECT len(regexp_extract_all('abc', '')) = 4", "true"),
            ("SELECT regexp_extract_all(NULL, 'a') IS NULL", "true"),
            ("SELECT regexp_extract_all('abc', 'b', NULL) IS NULL", "true"),
            ("SELECT regexp_extract_all('abc', 'b', 0, NULL) IS NULL", "true"),
        ];
        for (sql, want) in cases {
            assert_eq!(ask(&ctx, sql).await.expect(sql), want, "{sql}");
        }
        assert!(refused(&ctx, "SELECT regexp_extract_all('abc', 'a', 1)").await.contains("Pattern has 0 groups. Cannot access group 1"));
        assert!(refused(&ctx, "SELECT regexp_extract_all('ab', '(a)(b)', 3)").await.contains("Pattern has 2 groups. Cannot access group 3"));
        assert!(refused(&ctx, "SELECT regexp_extract_all('abc', 'a', 0, 'e')").await.contains("Unrecognized Regex option e"));
        // (DuckDB 2.0: `.` stops at a newline unless s lets it take one; m, n and p change nothing, 12-06 audit L15)
        let (m, n, dot_all) = (ask(&ctx, "SELECT regexp_extract_all('a\nb', 'a.b', 0, 'm')").await.unwrap(), ask(&ctx, "SELECT regexp_extract_all('a\nb', 'a.b', 0, 'n')").await.unwrap(), ask(&ctx, "SELECT regexp_extract_all('a\nb', 'a.b', 0, 's')").await.unwrap());
        assert_eq!(m, n);
        assert_ne!(m, dot_all);
        // (DuckDB 2.0's words for g, which only regexp_replace takes)
        assert!(refused(&ctx, "SELECT regexp_extract_all('abc', 'a', 0, 'g')").await.contains("Option 'g' (global replace) is only valid for regexp_replace"));
    }

    #[tokio::test]
    async fn jaro_and_the_distances_count_bytes_as_duckdb_does() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let number = |sql: &'static str, want: f64| {
            let ctx = ctx.clone();
            async move {
                let got: f64 = ask(&ctx, sql).await.expect(sql).parse().expect(sql);
                assert!((got - want).abs() < 1e-12, "{sql}: {got}");
            }
        };
        number("SELECT jaro_similarity('martha', 'marhta')", 0.9444444444444445).await;
        number("SELECT jaro_winkler_similarity('martha', 'marhta')", 0.9611111111111111).await;
        number("SELECT jaro_winkler_similarity('martha', 'marhta', 0.97)", 0.0).await;
        number("SELECT jaro_similarity('martha', 'marhta', 0.94)", 0.9444444444444445).await;
        number("SELECT jaro_winkler_similarity('abc', 'abc', 1.0)", 1.0).await;
        number("SELECT jaro_similarity('hello', 'héllo')", 0.8222222222222223).await;
        number("SELECT jaro_winkler_similarity('héllo', 'hello')", 0.8400000000000001).await;
        number("SELECT jaro_similarity('', 'abc')", 0.0).await;
        number("SELECT jaro_similarity('', '')", 0.0).await;
        number("SELECT damerau_levenshtein('CA', 'ABC')", 2.0).await;
        number("SELECT damerau_levenshtein('héllo', 'hello')", 2.0).await;
        number("SELECT damerau_levenshtein('', '')", 0.0).await;
        number("SELECT hamming('karolin', 'kathrin')", 3.0).await;
        number("SELECT mismatches('abc', 'abd')", 1.0).await;
        number("SELECT hamming('éa', 'aé')", 3.0).await;
        number("SELECT jaccard('abc', 'abd')", 0.5).await;
        number("SELECT jaccard('aab', 'ab')", 1.0).await;
        number("SELECT jaccard('héllo', 'hello')", 0.5).await;
        number("SELECT jaccard('é', 'è')", 1.0 / 3.0).await;
        for sql in ["SELECT jaro_similarity(NULL, 'abc') IS NULL", "SELECT damerau_levenshtein('a', NULL) IS NULL", "SELECT hamming(NULL, 'a') IS NULL", "SELECT jaccard('a', NULL) IS NULL"] {
            assert_eq!(ask(&ctx, sql).await.expect(sql), "true", "{sql}");
        }
        assert!(refused(&ctx, "SELECT hamming('héllo', 'hello')").await.contains("Mismatch Function: Strings must be of equal length!"));
        // (its table is both lengths multiplied: past its line refused before any of it is made, 12-11 audit H2)
        let e = anyhow::Error::from(ctx.sql("SELECT damerau_levenshtein(repeat('a', 100000), repeat('b', 100000))").await.unwrap().collect().await.unwrap_err());
        assert_eq!(crate::codes::of(&e), "54000", "{e:#}");
        assert!(format!("{e:#}").contains("100000 and 100000 bytes"), "{e:#}");
        number("SELECT damerau_levenshtein(repeat('a', 2000), repeat('b', 2000))", 2000.0).await;
        assert!(refused(&ctx, "SELECT hamming('', '')").await.contains("Mismatch Function: Strings must be of length > 0!"));
        assert!(refused(&ctx, "SELECT jaccard('', 'abc')").await.contains("Jaccard Function: An argument too short!"));
    }

    #[tokio::test]
    async fn format_bytes_and_to_base_answer_as_duckdb_does() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let cases = [
            ("SELECT format_bytes(1)", "1 byte"),
            ("SELECT format_bytes(1000)", "1000 bytes"),
            ("SELECT format_bytes(1023)", "1023 bytes"),
            ("SELECT format_bytes(1024)", "1.0 KiB"),
            ("SELECT formatreadablesize(1536)", "1.5 KiB"),
            ("SELECT format_bytes(1048575)", "1023.9 KiB"),
            // (the tenth floors: DuckDB 2.0's answers, 12-06 audit L15)
            ("SELECT format_bytes(1258292)", "1.1 MiB"),
            ("SELECT format_bytes(1572863)", "1.4 MiB"),
            ("SELECT format_bytes(2097151)", "1.9 MiB"),
            ("SELECT format_bytes(1073741824)", "1.0 GiB"),
            ("SELECT format_bytes(0)", "0 bytes"),
            ("SELECT format_bytes(-1024)", "-1.0 KiB"),
            ("SELECT format_bytes(9223372036854775807)", "8191.9 PiB"),
            ("SELECT formatreadabledecimalsize(999)", "999 bytes"),
            ("SELECT formatreadabledecimalsize(1000)", "1.0 kB"),
            ("SELECT formatreadabledecimalsize(999999)", "999.9 kB"),
            ("SELECT formatreadabledecimalsize(1234567)", "1.2 MB"),
            ("SELECT formatreadabledecimalsize(-1500)", "-1.5 kB"),
            ("SELECT formatreadabledecimalsize(1000000000000)", "1.0 TB"),
            ("SELECT formatreadabledecimalsize(9223372036854775807)", "9223.3 PB"),
            ("SELECT to_base(10, 2)", "1010"),
            ("SELECT to_base(255, 16)", "FF"),
            ("SELECT to_base(5, 2, 8)", "00000101"),
            ("SELECT to_base(0, 36)", "0"),
            ("SELECT to_base(35, 36)", "Z"),
            ("SELECT to_base(10, 2, 0)", "1010"),
            ("SELECT format_bytes(NULL) IS NULL", "true"),
            ("SELECT to_base(NULL, 2) IS NULL", "true"),
            ("SELECT to_base(10, 2, NULL) IS NULL", "true"),
        ];
        for (sql, want) in cases {
            assert_eq!(ask(&ctx, sql).await.expect(sql), want, "{sql}");
        }
        assert!(refused(&ctx, "SELECT to_base(-1, 2)").await.contains("'to_base' number must be greater than or equal to 0"));
        assert!(refused(&ctx, "SELECT to_base(10, 1)").await.contains("'to_base' radix must be between 2 and 36"));
        assert!(refused(&ctx, "SELECT to_base(10, 37)").await.contains("'to_base' radix must be between 2 and 36"));
        assert!(refused(&ctx, "SELECT to_base(10, 2, -3)").await.contains("'to_base' min_length must be between 0 and 64"));
    }
}
