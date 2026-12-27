//! Friendly SQL, where SQL comes in (round 34; the parity list in
//! `designs/scripting-design-review.md`): what users of DuckDB, Snowflake and Postgres type and
//! DataFusion doesn't plan, rewritten into SQL it does before anything else sees it
//! (`routines::expand`), as `FROM`-first and `ASOF JOIN` already are. A view, a frame, a spread
//! query and every door then get plain SQL.
//!
//! - In the text, before it is parsed (`text`): the forms generic's tokenizer reads otherwise, digit groups
//!   (`1_000_000`), `^`, `0x1F`, a prefix alias (`d: id`): one text pass until after 1.0, counted
//!   (`built_tests::dialect::the_lexer_forms_are_one_counted_text_pass`).
//! - In the parse, hooks of the fallback dialect (`dialect.rs`): list comprehensions (`[x * 2 FOR x IN l IF x > 0]`) as
//!   `array_transform(…, x -> …)`, `LAMBDA x: …` as `x -> …`, DuckDB's `PIVOT` and `UNPIVOT` statements as the
//!   standard's (`reordered`), and `x [NOT] IN [list]` and `x [NOT] GLOB 'pattern'`; and, read from the statement's
//!   tokens where no hook place reaches (`dialect::spliced`), DuckDB's FROM first with a WHERE and no SELECT, its
//!   `ASOF JOIN … ON a.t >= b.t` as Snowflake's, `USING SAMPLE`, Postgres's `FOR NO KEY UPDATE` and `FOR KEY SHARE`, and
//!   the forms other bases spell their own way (`respelled`: `LIMIT 25%`, `TABLESAMPLE 10%`, `STRUCT(a INT)`, a CTE's
//!   `AS MATERIALIZED`, `FILTER (cond)`, dotted TBLPROPERTIES keys, `top` as a name, `* LIKE '…'`).
//! - In the syntax tree (`rewrite`): `FETCH FIRST`, `ORDER BY ALL`, `({…}).a`, `max_by` and
//!   `arg_max`, `split`, `::json`, `json_extract`, `payload->>'$.a'`, `PIVOT`, `UNPIVOT`, `TABLESAMPLE` (which
//!   DataFusion ignored), `COLUMNS(…)`, `* RENAME`, `* ILIKE '…'`, `@@version`, POSITIONAL JOIN refused, a select's
//!   alias in its WHERE.
//! - Whole statements: `SUMMARIZE` (`summarize`).
//! - Where a query is planned (`lambdas`): a higher-order function's `x -> …` as a lambda.
//!
//! What needs the data (a PIVOT's values, a FROM's columns) is asked with a query of its own, as
//! the caller, before the tree is rewritten: a first pass collects the questions, a second takes
//! the answers in the same order (`Asks`).
use pondra_base::sorts::Sorts;
use crate::asks::{Ask, Asks, Column};
use crate::expander::grouped; // (a call written as an expression: in parentheses inside an operator)
use crate::refusals::{Named, RefusedName};
use crate::text::ident;
use anyhow::{anyhow, bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast::*;
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan};
use datafusion::sql::sqlparser::keywords::Keyword;
use pondra_base::dialect::{spliced, Piece, Rest, Splice};
use regex::Regex;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::LazyLock;

fn expr(sql: &str) -> Result<Expr> { Ok(crate::parsed::expression(sql)?) }
/// The literal `n`, made without a parse: `ORDER BY ALL` writes one for each column of its answer.
pub(crate) fn number(n: impl std::fmt::Display) -> Expr { Expr::value(Value::Number(n.to_string(), false)) }
/// An expression as the front reads it back (`text::print`), for the text a rewrite writes and parses again (`expr`):
/// sqlparser's own print keeps a literal's `''` as it is, which reads back as another value (12-11 audit M2:
/// `struct_pack(a := 'x''''y')` was `x'y`).
struct Printed<'a>(&'a Expr);

impl std::fmt::Display for Printed<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&crate::text::print(self.0)) }
}
pub(crate) fn query(sql: &str) -> Result<Query> { Ok(*crate::parsed::query(sql)?) }
pub(crate) fn quote(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }
fn name(s: &str) -> String { format!("\"{}\"", s.replace('"', "\"\"")) }

/// Whether `sql` may hold any of them: a look before anything is parsed. The front asks its four parts (`passes`), each
/// only where its trigger is in the text; this module's tests ask the four at once.
#[cfg(test)]
fn wanted(sql: &str) -> bool {
    wants_forms(sql) || wants_marked(sql) || wants_aliases(sql) || wants_methods(sql)
}

/// The calls this module writes out (`name(…)`) beside `dialect_fns::NAMES`, each a form the front's passes name and a
/// trigger of `wants_forms`: one list for both, so neither misses one (12-07 audit M8).
const CALLS: &[&str] = &[
    "columns", "filter", "list", "split", "lateral", "strftime", "strptime", "try_strptime", "epoch",
    "regexp_extract", "dateadd", "date_add", "date_subtract", "timestampadd", "timeadd", "group_concat", "array_agg", "convert",
    "first", "last", "approx_count_distinct", "list_value", "list_pack", "struct_pack", "mode", "list_min",
    "list_avg", "list_product", "unnest", "fsum", "sumkahan", "kahan_sum", "favg", "struct_insert", "struct_update",
    "transform", "len", "alias", "try", "argmax", "argmin", "arg_max_null", "arg_min_null", "arg_max_nulls_last",
    "arg_min_nulls_last", "listagg", "count_star", "arbitrary", "sum_no_overflow", "overlaps", "count_if", "countif",
    "make_interval", "regr_avgx", "regr_avgy", "any_value", "printf", "string_agg",
];

/// The functions that give quantiles of their first argument's values, in an order of its own (`within_group`).
const QUANTILES: &[&str] = &["quantile", "quantile_cont", "quantile_disc", "percentile_cont", "percentile_disc", "approx_percentile_cont", "approx_percentile_cont_with_weight"];

/// Postgres's bytea-only functions (`pg_bytea`), whose string literal reads as a bytea: a look's and a trigger's.
const TAKES_BYTEA: &[&str] = crate::pg_bytea::TAKES_BYTEA;

/// The front's passes of this module (`passes.rs`): the text's rewrite, and the four looks `wanted` makes, each with a
/// trigger that holds every text its look finds.
pub(crate) fn passes() -> Vec<crate::passes::Pass> {
    use crate::passes::{Hook, Parse, Pass, Run};
    let tables = DUCKDB_TYPES.iter().map(|(n, _)| *n).chain(OTHER_TYPES.iter().map(|t| t.name)).chain(crate::dialect_fns::OURS.iter().map(|f| f.name)).chain(TAKES_BYTEA.iter().copied());
    // (the words that aren't calls; the calls are `CALLS` and `dialect_fns::NAMES`)
    let mut forms = vec![
        "fetch", "all", "max_by", "min_by", "arg_max", "arg_min", "json", "jsonb", "json_value", "get_json_object",
        "tablesample", "sample", "pondra_sample", "pondra_limit_percent", "pivot", "unpivot", "rename", "apply",
        "list_apply", "array_apply", "top", "int64", "float64", "float", "number", "byteint", "within", "safe",
        "materialized", "timestamp_ntz", "timestamp", "timestamptz", "time", "vector", "interval", "max", "min",
        "semi", "anti", "generate_series", "range", "positional", "ilike", "any", "some", "distinct", "replace", "notnull",
    ];
    forms.extend(CALLS);
    forms.extend(crate::dialect_fns::NAMES);
    forms.extend(QUANTILES);
    forms.extend(tables);
    vec![
        // (a digit group's trigger: a digit and `_` in a row, as every group has, `1_000`, `1.000_5`; a radix's, `0x`, `0o`, `0b`)
        Pass {
            name: "friendly.text",
            order: 40,
            words: vec!["isnull", "notnull", "quarters", "decades", "centuries", "millennia"],
            marks: vec![&["interval", "("], &["^"], &[":"], &["0x"], &["0o"], &["0b"], &["0_"], &["1_"], &["2_"], &["3_"], &["4_"], &["5_"], &["6_"], &["7_"], &["8_"], &["9_"]],
            literals: false,
            run: Run::Text(text),
        },
        // (forms no hook place reaches, read from the statement's tokens: `dialect::spliced`; before the other hooks, so a
        // PIVOT's or a comprehension's parts are read with the form already written as the engine takes it)
        Pass {
            name: "friendly.from_first",
            order: 1,
            words: vec!["^from"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse { claims: "from", reads: &["FROM t WHERE x > 1", "SELECT * FROM (FROM t GROUP BY g) AS s", "CREATE VIEW v AS FROM t WHERE x > 1 ORDER BY x"], hook: Hook::Statement(from_first) }),
        },
        Pass {
            name: "friendly.asof",
            order: 2,
            words: vec!["asof"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse { claims: "asof", reads: &["SELECT * FROM a ASOF JOIN b ON a.k = b.k AND a.t >= b.t", "SELECT * FROM a ASOF LEFT OUTER JOIN b USING (k, t)"], hook: Hook::Statement(asof_on) }),
        },
        Pass {
            name: "friendly.sample",
            order: 3,
            words: vec!["sample"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse { claims: "using sample", reads: &["SELECT * FROM t USING SAMPLE 10%", "SELECT x FROM t USING SAMPLE 10 ROWS WHERE x > 1 ORDER BY x", "SELECT * FROM (SELECT * FROM t USING SAMPLE reservoir(5 ROWS)) AS s"], hook: Hook::Statement(using_sample) }),
        },
        Pass {
            name: "friendly.locks",
            order: 4,
            words: vec!["key"],
            marks: vec![
                &["update", "limit"], &["share", "limit"], &["nowait", "limit"], &["locked", "limit"],
                &["update", "offset"], &["share", "offset"], &["nowait", "offset"], &["locked", "offset"],
                &["update", "fetch"], &["share", "fetch"], &["nowait", "fetch"], &["locked", "fetch"],
                &["update", "of"], &["share", "of"],
            ],
            literals: true,
            run: Run::Parse(Parse { claims: "for key", reads: &["SELECT * FROM t FOR NO KEY UPDATE", "SELECT * FROM t WHERE id = 1 FOR KEY SHARE NOWAIT", "DELETE FROM t WHERE id = (SELECT id FROM t ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1)"], hook: Hook::Statement(lock_words) }),
        },
        Pass {
            name: "friendly.spelled",
            order: 7,
            words: vec!["percent", "tablesample", "struct", "materialized", "filter", "tblproperties", "top", "like", "ilike", "similar", "value", "using", "nothing"],
            // (an INSERT with an alias, not each INSERT: a hook's trigger has its text parsed once more, a bulk INSERT's too)
            marks: vec![&["%"], &["reset", "time"], &["insert", "into", crate::passes::NAME, "as"], &["insert", "into", "table", crate::passes::NAME, "as"]],
            literals: true,
            run: Run::Parse(Parse {
                claims: "spelled",
                reads: &[
                    "SELECT id FROM t ORDER BY id LIMIT 25%",
                    "SELECT x FROM t TABLESAMPLE BERNOULLI (10%)",
                    "SELECT CAST(NULL AS STRUCT(a INTEGER, b STRUCT(c VARCHAR))) AS s",
                    "WITH c AS NOT MATERIALIZED (SELECT 1 AS x) SELECT x FROM c",
                    "SELECT count(*) FILTER (x > 1) AS n FROM t",
                    "ALTER TABLE t SET TBLPROPERTIES (write.delete.mode = 'merge-on-read', c = 2)",
                    "SELECT top.amount FROM t AS top",
                    "SELECT x, * NOT ILIKE 'a%' FROM t",
                    "SELECT t.* LIKE 'a%', (s).* SIMILAR TO 'b' FROM t",
                    "SELECT sum(CASE value WHEN 3 THEN 1 ELSE 0 END) AS n FROM range(0, 5)",
                    "INSERT INTO t AS x (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = x.n + excluded.n",
                    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.v IS NULL THEN DO NOTHING WHEN MATCHED THEN DELETE",
                    "RESET TIME ZONE",
                ],
                hook: Hook::Statement(respelled),
            }),
        },
        // (Postgres's `ONLY t`, and the `*` of `UPDATE t *` and `DELETE FROM t *`: `dialect::only`)
        Pass {
            name: "friendly.only",
            order: 9,
            words: vec!["only"],
            marks: vec![&["update", crate::passes::NAME, "*"], &["delete", "from", crate::passes::NAME, "*"]],
            literals: false,
            run: Run::Parse(Parse { claims: "only", reads: &["SELECT * FROM ONLY t AS a", "UPDATE ONLY t AS a SET v = 1", "TRUNCATE ONLY (t)", "UPDATE t * SET v = 1", "DELETE FROM t * AS a WHERE a.v = 1"], hook: Hook::Statement(crate::dialect::only) }),
        },
        // (`json_extract…` is a word's start, so a mark; `).a`, Snowflake's `payload:page`)
        Pass { name: "friendly.forms", order: 10, words: forms, marks: vec![&["json_extract"], &[")", "."], &[":"], &["//"], &[".", "*"], &["@@"]], literals: false, run: Run::Wants(wants_forms) },
        Pass {
            name: "friendly.marked",
            order: 20,
            // (`zone`: `x AT TIME ZONE z`, which `wants_marked`'s `at time zone` finds too)
            words: vec!["bytea", "character", "zone"],
            // (`CHAR VARYING`, `DEFAULT VALUES`, `ESCAPE '…'`, an array literal or
            // `ARRAY[`, a JSONPath after `->` or `->>`, a national string `N'…'`, DuckDB's `#n`)
            marks: vec![&["+0'"], &["+1'"], &["+2'"], &["+3'"], &["+4'"], &["+5'"], &["+6'"], &["+7'"], &["+8'"], &["+9'"], &["-0'"], &["-1'"], &["-2'"], &["-3'"], &["-4'"], &["-5'"], &["-6'"], &["-7'"], &["-8'"], &["-9'"],
                &["0e"], &["1e"], &["2e"], &["3e"], &["4e"], &["5e"], &["6e"], &["7e"], &["8e"], &["9e"], &["char", "varying"], &["default", "values"], &["with", "rollup"], &["with", "cube"], &["escape", "'"],
                &["["], &["->", "'$"], &["->>", "'$"], &["n'"], &["~"], &["#"]],
            literals: true,
            run: Run::Wants(wants_marked),
        },
        Pass { name: "friendly.aliases", order: 30, words: vec!["where", "delete", "update", "as"], marks: vec![], literals: false, run: Run::Wants(wants_aliases) },
        // (DuckDB's dot call, `y.upper()`: a dot, then a name and `(`)
        Pass { name: "friendly.methods", order: 35, words: vec![], marks: vec![&["."]], literals: false, run: Run::Wants(wants_methods) },
        Pass {
            name: "friendly.comprehension",
            order: 10,
            words: vec!["for"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "[",
                reads: &["SELECT [x * 2 FOR x IN [1, 2, 3]] AS v", "SELECT [x FOR x IN l IF x > 1] FROM t", "SELECT [[y FOR y IN x] FOR x IN [[1, 2], [3]]] AS v"],
                hook: Hook::Prefix(comprehension),
            }),
        },
        // (Postgres's `trim(LEADING FROM x)` and `trim(FROM x, 'ab')`: sqlparser wants the characters before the FROM)
        Pass {
            name: "friendly.trim_from",
            order: 21,
            words: vec!["trim"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "trim",
                reads: &["SELECT trim(LEADING FROM s) FROM t", "SELECT TRIM ( FROM s ) || 'x', trim(BOTH FROM s, 'ab') FROM t"],
                hook: Hook::Prefix(trim_from),
            }),
        },
        Pass {
            name: "friendly.pivot",
            order: 30,
            words: vec!["pivot"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "pivot",
                reads: &["PIVOT t ON g USING sum(x) GROUP BY id", "PIVOT t ON g IN ('a', 'b') USING sum(x) AS s ORDER BY 1 LIMIT 3", "PIVOT (SELECT * FROM t) ON g"],
                hook: Hook::Statement(pivot_statement),
            }),
        },
        Pass {
            name: "friendly.unpivot",
            order: 40,
            words: vec!["unpivot"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse { claims: "unpivot", reads: &["UNPIVOT t ON a, b INTO NAME k VALUE v ORDER BY 1", "UNPIVOT t ON a, b"], hook: Hook::Statement(unpivot_statement) }),
        },
        Pass {
            name: "friendly.power",
            order: 45,
            words: vec![],
            marks: vec![&["**"]],
            literals: true,
            run: Run::Parse(Parse {
                claims: "**",
                reads: &["SELECT 2 ** 10", "SELECT 2 * x ** 2 + 1 FROM t", "SELECT -2 ** 2", "SELECT 2 ** 3 ** 2"],
                hook: Hook::Infix { next: power_next, read: power_read, settle: powers },
            }),
        },
        // (`x IN [` and `x NOT IN [`: the marks `in` then `[`, as the list's text has them; `glob` is a word)
        Pass {
            name: "friendly.in_list",
            order: 53,
            words: vec![],
            marks: vec![&["in", "["], &["in", crate::passes::NAME]],
            literals: true,
            run: Run::Parse(Parse {
                claims: "in [",
                reads: &["SELECT 2 IN [1, 2]", "SELECT x NOT IN [1, 2] FROM t", "SELECT * FROM t WHERE x IN [1.0, 2.0] AND x > 0", "SELECT 2 IN l, 'a' NOT IN u.tags FROM u"],
                hook: Hook::Infix { next: in_list_next, read: in_list_read, settle: |_| {} },
            }),
        },
        Pass {
            name: "friendly.glob",
            order: 54,
            words: vec!["glob"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "glob",
                reads: &["SELECT y GLOB 'p*' FROM u", "SELECT 'a' NOT GLOB 'b'"],
                hook: Hook::Infix { next: glob_next, read: glob_read, settle: |_| {} },
            }),
        },
        // (Postgres's `a # b`, bitwise XOR: sqlparser reads `#` so in Postgres's dialect only)
        Pass {
            name: "friendly.xor",
            order: 55,
            words: vec![],
            marks: vec![&["#"]],
            literals: true,
            run: Run::Parse(Parse {
                claims: "#",
                reads: &["SELECT 5 # 3", "SELECT x # 1 FROM t", "SELECT 1 + 2 # 4 << 1"],
                hook: Hook::Infix { next: xor_next, read: xor_read, settle: |_| {} },
            }),
        },
        // (a window frame's `EXCLUDE CURRENT ROW | GROUP | TIES | NO OTHERS`, read with its call)
        Pass {
            name: "friendly.exclude",
            order: 56,
            words: vec!["exclude"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "exclude",
                reads: &[
                    "SELECT sum(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM t",
                    "SELECT count(*) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) + 1 FROM t",
                    "SELECT first_value(x) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE TIES) FROM t",
                ],
                hook: Hook::Prefix(excluded_frame),
            }),
        },
        // (`x IN ((SELECT …), y)`: sqlparser reads the list's first subquery as all of it, and refuses the comma)
        Pass {
            name: "friendly.in_subquery",
            order: 57,
            words: vec![],
            marks: vec![&["in", "(", "("]],
            literals: true,
            run: Run::Parse(Parse {
                claims: "in ((",
                reads: &["SELECT 2 IN ((SELECT 1), 2)", "SELECT x NOT IN ((SELECT 1) + 1, 2) FROM t", "SELECT * FROM t WHERE x IN ((SELECT 1), (SELECT 2)) AND x > 0"],
                hook: Hook::Infix { next: in_subquery_next, read: in_subquery_read, settle: |_| {} },
            }),
        },
        // (`x [NOT] BETWEEN SYMMETRIC a AND b`, and ASYMMETRIC, which is BETWEEN's own: GenericDialect reads SYMMETRIC as a name,
        // so `dialect::names_only` sends a BETWEEN that one follows to this hook. The words are not marks: a string's words fire nothing)
        Pass {
            name: "friendly.between",
            order: 58,
            words: vec!["symmetric", "asymmetric"],
            marks: vec![],
            literals: false,
            run: Run::Parse(Parse {
                claims: "between",
                reads: &["SELECT 2 BETWEEN SYMMETRIC 3 AND 1", "SELECT 2 NOT BETWEEN SYMMETRIC 3 AND 1", "SELECT x FROM t WHERE x BETWEEN SYMMETRIC 3 AND 1"],
                hook: Hook::Infix { next: between_next, read: between_read, settle: |_| {} },
            }),
        },
        // (Postgres's and DuckDB's `x ISNULL` and `x NOTNULL`, which GenericDialect reads as x under that name: `dialect::names_only`
        // sends a value that one follows here)
        Pass {
            name: "friendly.nulls",
            order: 61,
            words: vec!["isnull", "notnull"],
            marks: vec![],
            literals: false,
            run: Run::Parse(Parse {
                claims: "isnull notnull",
                reads: &["SELECT 1 FROM t WHERE x ISNULL", "SELECT count(*) FROM t WHERE x + 1 NOTNULL AND NOT y ISNULL", "SELECT sum(x) NOTNULL AS any FROM t"],
                hook: Hook::Infix { next: nulls_next, read: nulls_read, settle: |_| {} },
            }),
        },
        // (Postgres's `|/ x` square root, `||/ x` cube root and `@ x` absolute value, which sqlparser's generic dialect reads
        // none of. `literals: false`: an e-mail address in a string has an `@`, and an INSERT of one would be
        // read once more with the statement's own text, for nothing)
        Pass {
            name: "friendly.roots",
            order: 59,
            words: vec![],
            marks: vec![&["|/"], &["@"]],
            literals: false,
            run: Run::Parse(Parse {
                claims: "|/ @",
                reads: &["SELECT |/ 25.0", "SELECT ||/ 27.0", "SELECT @ -5 + 2", "SELECT 1 + |/ 4 + 1"],
                hook: Hook::Prefix(root_prefix),
            }),
        },
        Pass {
            name: "friendly.lambda",
            order: 20,
            words: vec!["lambda"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "lambda",
                reads: &["SELECT list_transform(l, LAMBDA x: x + 1) FROM t", "SELECT list_reduce(l, LAMBDA a, b: a + b) FROM t"],
                hook: Hook::Prefix(lambda_words),
            }),
        },
    ]
}

/// Another database's word, function or type, a dbt view in parentheses, or a call Pondra refuses by name.
fn wants_forms(sql: &str) -> bool {
    if crate::meant::on_a_place(sql) {
        return true; // (the place may stand behind a star, which is then written out)
    }
    // (the last alternatives: BigQuery's `SAFE.f(`, and Snowflake's `payload:page` (a colon after a word or a closing
    // bracket, then a letter, `_`, a quote or `[`: not `x::INT`, nor `a = :p`, a parameter))
    static WORDS: LazyLock<Regex> = LazyLock::new(|| {
        crate::text::look(r#"(?i)\b(?:fetch|order\s+by\s+all|max_by|min_by|arg_max|arg_min|jsonb?|json_extract\w*|json_value|get_json_object|tablesample|sample|pondra_sample|pondra_limit_percent|pivot|unpivot|rename|apply|list_apply|array_apply)\b|\b(?:max|min)\s*\([^()]*,|\bselect\s+(?:all\s+|distinct\s+)?top\b|\b(?:int64|float64|number|byteint)\b|\bwithin\s+group\b|\b(?:isnull|notnull)\b|\)\s*\.\s*[a-z_"]|\bsafe\s*\.\s*\w+\s*\(|//|\b(?:semi|anti|positional)\s+join\b|\*\s*ilike\b|\*[^*]*\breplace\s*\(|\b(?:any|all|some)\s*\(|\bdistinct\s+from\s+'|'\s+is\s+(?:not\s+)?distinct\b|@@\w|\blocaltime(?:stamp)?\b|\binterval\b\s*(?:\(|-|[a-z_"$]|\d*\.\d|\d+\s+(?:quarter|millen|\w+\s+(?:preceding|following)))|\b(?:generate_series|range)\s*\(|(?:[\w)\]"])\s*:(?:[A-Za-z_"\[])|\[\s*:|:\s*\]|[\w")]\s*\.\s*\*"#)
    });
    // (a type DuckDB names otherwise, or one Pondra refuses by name: `DUCKDB_TYPES`, `OTHER_TYPES`, and the ones sqlparser
    // reads as its own; only where a type stands, after AS or `::`, before a literal's text, or in a CREATE, ALTER or
    // DECLARE: `year`, `long` or `money` as a column's name sends a query through no parse)
    static TYPES: LazyLock<Regex> = LazyLock::new(|| {
        let names: Vec<&str> = DUCKDB_TYPES.iter().map(|(n, _)| *n).chain(OTHER_TYPES.iter().map(|t| t.name)).collect();
        let t = format!(r"(?:{}|timestamp(?:tz|_ntz)?|time\s+with\s+time\s+zone|vector|interval|float\s*\(\s*\d+)", names.join("|")); // (and pgvector's VECTOR(n): `vector`; an INTERVAL's text: `interval_text`; FLOAT(n))
        crate::text::look(&format!(r"(?i)(?:\bas\s+|::\s*){t}\b|\b{t}\s*'|(?:^|;)\s*(?:--[^\n]*\n\s*)*(?:create|alter|declare)\b[^;]*\b{t}\b"))
    });
    // (a materialized view whose query is in parentheses, dbt's `AS (SELECT …)`: nothing else in its
    // text is a friendly form, so `unparen` is what it needs)
    static PAREN_VIEW: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?is)^\s*create\s+(?:or\s+replace\s+)?materialized\s+view\b.*?\bas\s*\(").expect("a regex"));
    // (the calls the rewrites take, those of another database that Pondra refuses by name, and those of Postgres's bytea-only
    // functions, whose string literal `expression` reads as a bytea)
    static CALLED: LazyLock<HashSet<&str>> = LazyLock::new(|| {
        let ours = crate::dialect_fns::OURS.iter().map(|f| f.name);
        [CALLS, crate::dialect_fns::NAMES, TAKES_BYTEA].into_iter().flatten().copied().chain(ours).collect()
    });
    // (a quantile with an ORDER BY, which may be its own)
    let ordered = || crate::text::contains_any_ci(sql, &["order"]) && crate::text::calls_any(sql, |name| QUANTILES.contains(&name));
    crate::text::calls_any(sql, |name| CALLED.contains(name)) || ordered() || WORDS.is_match(sql) || PAREN_VIEW.is_match(sql) || TYPES.is_match(sql)
}

/// A form a rewrite takes that a symbol marks: a zone, an exponent, a bytea, an array literal, a JSONPath.
fn wants_marked(sql: &str) -> bool {
    // (the forms the rewrites below take: a timestamp's one-digit zone, a number with an exponent, a bytea
    // literal in either of its forms (matched by the word, since the escape form has no `\x` to match),
    // a character type's Postgres name, DEFAULT VALUES, GROUP BY … WITH ROLLUP, LIKE … ESCAPE, an array literal
    // `[…]` or `ARRAY[…]` (a `[` straight after a word, `)`, `]` or `"` is a subscript, `arr[1]`), and a JSONPath
    // after `->` or `->>` (`payload->>'$.a'`, DuckDB's and MySQL's), a national string `N'…'`, a bitwise NOT `~x`
    // (a `~` where an expression starts, not Postgres's `a ~ 'regex'`), DuckDB's `#n`, and `AT TIME ZONE`)
    static MORE: LazyLock<Regex> = LazyLock::new(|| {
        crate::text::look(r#"(?i)[+-]\d'|\d[e][+-]?\d|\bbytea\b|\bcharacter\b|\bchar\s+varying\b|\bdefault\s+values\b|\bwith\s+(?:rollup|cube)\b|\bescape\s+'|\barray\s*\[|(?:^|[^\w)\]"])\[|->>?\s*'\$|(?:^|[^\w'])[nN]'|(?:^|[(,=<>+\-*/%|&^]|\b(?:select|where|and|or|not|then|else|when|by|on|having|return))\s*~[^~*=]|(?:^|[^\w#])#\d|\bat\s+time\s+zone\b"#)
    });
    MORE.is_match(sql)
}

/// A function called after a dot, `y.upper()`, `'abc'.length()`, `f(x).g()`, `s.f(x)`: `methods` tells a schema's
/// function from DuckDB's dot call once the text is parsed.
fn wants_methods(sql: &str) -> bool {
    static DOT_CALL: LazyLock<Regex> = LazyLock::new(|| crate::text::look(r#"(?:([^\W\d]\w*)|[\w"')\]])\s*\.\s*[^\W\d]\w*\s*\("#));
    // (a schema's call, `pondra.diff(…)`, `pg_catalog.upper(…)`, is no dot call: `qualified_call` leaves it as written)
    DOT_CALL.captures_iter(sql).any(|c| c.get(1).is_none_or(|w| !SCHEMAS.iter().any(|s| s.eq_ignore_ascii_case(w.as_str()))))
}

/// Whether `sql` may hold one of `regex_aliases`' aliases: a look before the four. A short text with no quoted name is asked
/// `alias_after_table` first, where a DELETE's or UPDATE's table alias is read alone, and then `as_name_met_again`; where
/// that can't rule the rest out, the four run as they are.
fn wants_aliases(sql: &str) -> bool {
    if sql.len() > SHORT_LOOK || sql.contains('"') {
        return regex_aliases(sql);
    }
    // (a DELETE's or UPDATE's table alias is the one look `as_name_met_again` doesn't cover: read alone, first)
    if (starts_delete_or_update(sql) || with_and_write(sql)) && alias_after_table(sql) {
        return true;
    }
    as_name_met_again(sql) && regex_aliases(sql)
}

/// The longest text `wants_aliases` reads before the regexes: a long one, a bulk INSERT's, keeps them, whose prefilters
/// skip its bytes faster than a byte scan does.
const SHORT_LOOK: usize = 4 << 10;

/// A select's alias read in its WHERE, or a DELETE's or UPDATE's table with one, or a name a select's list gives twice.
fn regex_aliases(sql: &str) -> bool {
    alias_read_again(sql) || alias_after_table(sql) || alias_twice(sql)
}

/// Whether a name given with AS is a word again in `sql`. True for every text that `alias_read_again` or `alias_twice` says yes to, when the text has no quoted name: each of those looks reads the name after an AS and finds it
/// as a word elsewhere. (Non-ASCII text is true too: `(?i)` folds `ſ` and the Kelvin sign onto `s` and `k`, so an AS of
/// the regex may be a word of none here.)
fn as_name_met_again(sql: &str) -> bool {
    if !sql.is_ascii() {
        return true;
    }
    let mut names: Vec<&str> = Vec::new();
    let mut after_as = false;
    for w in ascii_words(sql) {
        if after_as {
            names.push(w);
        }
        after_as = w.eq_ignore_ascii_case("as");
    }
    names.iter().any(|&n| ascii_words(sql).filter(|w| w.eq_ignore_ascii_case(n)).take(2).count() == 2)
}

/// The words of `sql` as `[A-Za-z_][A-Za-z0-9_]*` finds them (`alias_twice`'s): a byte that is not an ASCII letter or
/// `_` is no start, and a non-ASCII byte ends a word.
fn ascii_words<'a>(sql: &'a str) -> impl Iterator<Item = &'a str> {
    let mut i = 0;
    std::iter::from_fn(move || {
        let b = sql.as_bytes();
        while i < b.len() && !(b[i].is_ascii_alphabetic() || b[i] == b'_') {
            i += 1;
        }
        if i == b.len() {
            return None;
        }
        let start = i;
        while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
            i += 1;
        }
        Some(&sql[start..i])
    })
}

/// Whether `sql` starts with DELETE or UPDATE, in any case: a superset of `alias_after_table`'s start.
fn starts_delete_or_update(sql: &str) -> bool {
    let head = sql.trim_start().get(..6).unwrap_or("");
    head.eq_ignore_ascii_case("delete") || head.eq_ignore_ascii_case("update")
}

/// Whether `sql` starts with a WITH and has a word that may write a table by its alias.
fn with_and_write(sql: &str) -> bool { sql.trim_start().get(..4).is_some_and(|w| w.eq_ignore_ascii_case("with")) && crate::text::contains_any_ci(sql, &["update", "delete"]) }

/// Whether a name given with AS is given with AS again, or is a word before it in its select's list (`SELECT x, 1 AS x`):
/// two columns that may be named alike (`distinct_aliases`).
fn alias_twice(sql: &str) -> bool {
    static AS: LazyLock<Regex> = LazyLock::new(|| crate::text::look(r#"(?i)\bas\s+("(?:[^"]|"")*"|[^\W\d]\w*)"#));
    static SELECT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bselect\b").expect("a regex"));
    static WORD: LazyLock<Regex> = LazyLock::new(|| crate::text::look(r"[^\W\d]\w*"));
    let mut given = HashSet::new();
    AS.captures_iter(sql).any(|c| {
        let (Some(all), Some(name)) = (c.get(0), c.get(1)) else { return false };
        let quoted = name.as_str().starts_with('"');
        let key = if quoted { name.as_str().to_string() } else { name.as_str().to_lowercase() };
        if !given.insert(key) {
            return true;
        }
        let from = SELECT.find_iter(&sql[..all.start()]).last().map_or(0, |s| s.end());
        !quoted && WORD.find_iter(&sql[from..all.start()]).any(|w| w.as_str().eq_ignore_ascii_case(name.as_str()))
    })
}

/// Whether a name given with AS, in quotes or not, is read again where a select may read its own alias: after it in the same
/// list, or in that select's WHERE (`later_aliases`, `aliases`). One walk over the text's words, which knows the parentheses it is
/// in: a subquery's FROM doesn't end the list it is an item of. A name after a dot is a column of what stands before it.
fn alias_read_again(sql: &str) -> bool {
    static AS: crate::text::Look = crate::text::Look::new(&["as"], || crate::text::look(r#"(?i)\bas\s+(?:"|[^\W\d])"#));
    // (strings and comments are read whole, so that no word or parenthesis in them counts)
    static WORDS: LazyLock<Regex> = LazyLock::new(|| {
        crate::text::look(r#"(?s)[Ee]'(?:[^'\\]|\\.)*'|'[^']*'|--[^\n]*|/\*.*?\*/|"(?:[^"]|"")*"|[^\W\d]\w*|[()]"#)
    });
    if !crate::text::contains_any_ci(sql, &["select"]) || !AS.is_match(sql) {
        return false;
    }
    // (of the text and of each parenthesis open: the names its select's list has given, and whether they are read where the walk is)
    let mut open: Vec<(HashSet<String>, bool)> = vec![(HashSet::new(), true)];
    let (mut named, mut distinct) = (false, false);
    for m in WORDS.find_iter(sql) {
        let word = m.as_str();
        let is = |w: &str| word.eq_ignore_ascii_case(w);
        match word.as_bytes()[0] {
            b'(' => open.push((HashSet::new(), true)),
            b')' if open.len() > 1 => _ = open.pop(),
            b')' | b'\'' | b'-' | b'/' => {}
            _ if word.ends_with('\'') => {} // (an E'…' string)
            _ => {
                let name = || word.trim_matches('"').to_lowercase();
                let here = open.last_mut().expect("the text's own");
                match () {
                    _ if named => _ = here.0.insert(name()),
                    _ if is("as") => {}
                    _ if is("select") => here.0.clear(),
                    _ if is("where") => here.1 = true,
                    _ if is("from") => here.1 &= distinct, // (`x IS DISTINCT FROM y` ends no list)
                    _ if sql[..m.start()].ends_with('.') => {}
                    _ if open.iter().any(|(names, read)| *read && !names.is_empty() && names.contains(&name())) => return true,
                    _ => {}
                }
                (named, distinct) = (!named && is("as"), is("distinct"));
            }
        }
    }
    false
}

/// Whether a DELETE or UPDATE's table has an alias (`UPDATE t AS u`, `UPDATE t u`, `DELETE FROM t AS d`): the statement's, or, where
/// it starts with a WITH, one in that or after it.
fn alias_after_table(sql: &str) -> bool {
    static TABLE: crate::text::Look = crate::text::Look::new(&["delete", "update"], || Regex::new(&format!(r"(?i)^\s*{ALIASED}")).expect("a regex"));
    static IN_WITH: crate::text::Look = crate::text::Look::new(&["delete", "update"], || Regex::new(&format!(r"(?i)[()]\s*{ALIASED}")).expect("a regex"));
    let table = if with_and_write(sql) { &IN_WITH } else { &TABLE };
    table.captures_iter(sql).any(|c| c.get(1).is_some() || !["set", "where", "using", "from", "returning"].contains(&c[2].to_lowercase().as_str()))
}

/// A DELETE's or UPDATE's table and the word after it, `AS` before it or not (`alias_after_table`).
const ALIASED: &str = r#"(?:delete\s+from|update)\s+(?:"[^"]*"|[\w.])+\s+(as\s+)?("|\w+\b)"#;

// ---------------------------------------------------------------- the text

/// `sql` with what the parser can't read as it is written turned into what it can.
pub fn text(sql: &str) -> Result<Cow<'_, str>> {
    static LOOK: LazyLock<Regex> = LazyLock::new(|| crate::text::look(r#"(?i)\binterval\s*\(|\b(?:quarters|decades|centuries|millennia)\b|\^|\b(?:is|not)null\b|\d_\d|\b0(?:x[0-9a-f_]+|o[0-7_]+|b[01_]+)\b|(?:\bselect|\bfrom|\bjoin|\bdistinct|\ball|,)\s*(?:"(?:[^"]|"")+"|[^\W\d]\w*)\s*:[^:=]"#));
    // (a radix number whole, its digits to a word's end: a uuid's `'0b4e…'` is none, and was tokenized for it, 12-15)
    if !LOOK.is_match(sql) {
        return Ok(Cow::Borrowed(sql));
    }
    let mut s = sql.to_string();
    // (each pass reads the text as the passes before it left it, tokenized again only after one of them changed it: a
    // `top` that is only a word in a string costs one tokenize, audit 11-02 L13)
    let passes = [prefix_aliases, carets, digit_groups, radix_numbers, units, null_tests];
    let mut next = 0;
    while next < passes.len() {
        let Some(t) = Tokens::of(&s) else { break };
        let mut edited = None;
        while edited.is_none() && next < passes.len() {
            let edits = passes[next](&t)?;
            next += 1;
            edited = (!edits.is_empty()).then(|| t.edit(edits));
        }
        match edited {
            Some(e) => s = e,
            None => break,
        }
    }
    Ok(Cow::Owned(s))
}

/// A text and its tokens (`text::tokens`, shared with every other look at the statement), so edits keep the rest of it
/// as written.
struct Tokens<'a> {
    sql: &'a str,
    t: std::sync::Arc<crate::text::Tokens>,
}

impl std::ops::Deref for Tokens<'_> {
    type Target = crate::text::Tokens; // (`toks`, `start`, `next`, `word`)
    fn deref(&self) -> &Self::Target { &self.t }
}

impl<'a> Tokens<'a> {
    fn of(sql: &'a str) -> Option<Self> { Some(Tokens { sql, t: crate::text::tokens(sql)? }) }
    fn end(&self, i: usize) -> usize { self.t.end.get(i).copied().unwrap_or(self.sql.len()) }
    fn edit(&self, mut edits: Vec<(usize, usize, String)>) -> String {
        let mut out = self.sql.to_string();
        edits.order_by_key(|e| std::cmp::Reverse(e.0));
        for (from, to, with) in edits {
            out.replace_range(from..to, &with);
        }
        out
    }
}

/// DuckDB's `LAMBDA x, y: body`, read by the fallback dialect (`dialect.rs`) as `(x, y) -> body`: the tree GenericDialect
/// reads the old text pass's `(x, y) -> body` to, JSON's arrow at its precedence, which `lambdas` takes as a lambda where
/// the query is planned (`lambda` gives the body what follows an AND or OR, as it does for `x -> …`). None when the word is
/// not one: the dialect reads it as a name. (At the start of an expression the arrow takes what follows it there: `a +
/// LAMBDA x: x` is `a + (x -> x)`, where the text read `(a + x) -> x`; no function takes either.) `LAMBDA (x): …` is not
/// one: DuckDB refuses it, and GenericDialect reads it as a call of `lambda`, so no hook is asked.
fn lambda_words(p: &mut Parser) -> Option<Result<Expr, datafusion::sql::sqlparser::parser::ParserError>> {
    use datafusion::sql::sqlparser::dialect::{Dialect, Precedence};
    if !matches!(&p.peek_token_ref().token, Token::Word(w) if w.keyword == Keyword::LAMBDA) {
        return None;
    }
    let before_lambda = match p.index() {
        0 => Token::EOF,
        _ => p.get_current_token().token.clone(), // (the token read last: `(` or `,` before a function's argument)
    };
    let mut params = match p.maybe_parse(|p| {
        p.expect_keyword_is(Keyword::LAMBDA)?;
        let params = p.parse_comma_separated(|p| p.parse_identifier())?;
        p.expect_token(&Token::Colon)?;
        Ok(params)
    }) {
        Ok(Some(params)) => params,
        Ok(None) => return None,
        Err(e) => return Some(Err(e)),
    };
    let left = match params.len() {
        1 => Expr::Identifier(params.remove(0)),
        _ => Expr::Tuple(params.into_iter().map(Expr::Identifier).collect()),
    };
    let arrow = GenericDialect {}.prec_value(Precedence::PgOther);
    Some(p.parse_subexpr(arrow).map(|body| {
        let lambda = Expr::BinaryOp { left: Box::new(left), op: BinaryOperator::Arrow, right: Box::new(body) };
        // (outside a function's argument the arrow is grouped, so the tree prints as itself, as `text_kept` keeps it:
        // `a + (x -> x)` and `x -> (y -> x + y)`, where `a + x -> x` would read `(a + x) -> x`)
        match matches!(before_lambda, Token::LParen | Token::Comma) {
            true => lambda,
            false => Expr::Nested(Box::new(lambda)),
        }
    }))
}

/// A list comprehension, `[expr FOR x IN list IF cond]`, read by the fallback dialect (`dialect.rs`) as
/// `array_transform(array_filter(list, x -> (cond)), x -> (expr))` (`array_transform((list), x -> (expr))` without IF):
/// the tree GenericDialect reads that text to, so the tree passes and the engine take it as they took the text.
/// None when the bracket is not one (`comprehends`): the dialect reads it as an array.
/// `**` (two `*` with nothing between, and `^` as `carets` writes it): a power, binding tighter than `*` and `/` and
/// looser than a cast or a subscript, as Postgres's `^` does, from the left (`2 ** 3 ** 2` is 64).
fn power_next(p: &Parser) -> Option<u8> {
    let [a, b] = p.peek_tokens_ref::<2>();
    (matches!(a.token, Token::Mul) && matches!(b.token, Token::Mul) && a.span.end == b.span.start).then_some(POWER)
}

/// sqlparser's precedence of a power: above `*`, `/` and `%` (40), below `::` and `[` (50).
const POWER: u8 = 45;

fn power_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    power_next(p)?;
    p.next_token();
    p.next_token();
    Some(p.parse_subexpr(POWER).map(|right| crate::text::function(POWER_MARK, vec![left.clone(), right])))
}

/// The name `power_read` gives a power until `powers` settles it: a sign before one is its base's (`-2 ** 2` is 4, as in
/// Postgres and DuckDB; the parser read it as `-(2 ** 2)`), then it is `power`.
const POWER_MARK: &str = "pondra_power";

fn powers(s: &mut Statement) {
    let _ = crate::walk::visit_expressions_mut(s, |e| {
        if let Expr::UnaryOp { op: op @ (UnaryOperator::Minus | UnaryOperator::Plus), expr: inner } = e {
            if matches!(&**inner, Expr::Function(f) if function_name(f) == POWER_MARK) {
                let (op, mut chain) = (*op, std::mem::replace(&mut **inner, Expr::value(Value::Null)));
                signed_base(&mut chain, op);
                *e = chain;
            }
        }
        ControlFlow::<()>::Continue(())
    });
    let _ = crate::walk::visit_expressions_mut(s, |e| {
        if let Expr::Function(f) = e {
            if function_name(f) == POWER_MARK {
                f.name = ObjectName::from(vec![Ident::new("power")]);
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// A sign put on a chain of powers' first base: `-(2 ** 2 ** 3)` as the parser read `-2 ** 2 ** 3` is `((-2) ** 2) ** 3`.
fn signed_base(e: &mut Expr, op: UnaryOperator) {
    if let Expr::Function(f) = e {
        if function_name(f) == POWER_MARK {
            if let FunctionArguments::List(l) = &mut f.args {
                if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(first))) = l.args.first_mut() {
                    return signed_base(first, op);
                }
            }
        }
    }
    let base = std::mem::replace(e, Expr::value(Value::Null));
    *e = Expr::UnaryOp { op, expr: Box::new(base) };
}

/// DuckDB's `x IN [list]` and `x NOT IN [list]`, a list in brackets where SQL takes a parenthesis: `array_has(list, x)`,
/// which DataFusion answers as DuckDB does (false where the list holds no `x`, NULL for a NULL `x`); and `x IN l`, a list by its
/// name or a text (`'a' IN s`), `contains(l, x)`. IN binds where
/// sqlparser's own IN does, `Precedence::Between` (`prec_value` in dialect/mod.rs: 20), and the list is read at that too.
const IN_LIST: u8 = 20;

/// Whether the tokens ahead are `IN [` or `IN l`, or `NOT IN` them (unquoted words, any case; `IN UNNEST(l)` is generic's own).
fn in_list_next(p: &Parser) -> Option<u8> {
    let [a, b, c] = p.peek_tokens_ref::<3>();
    let list = |t: &TokenWithSpan| match &t.token {
        Token::LBracket => true,
        Token::Word(w) => w.keyword != Keyword::UNNEST,
        _ => false,
    };
    ((word_is(a, "in") && list(b)) || (word_is(a, "not") && word_is(b, "in") && list(c))).then_some(IN_LIST)
}

/// `x [NOT] IN [list]` as `array_has(list, x)`, NOT wrapped as NOT's (`Expr::Nested`).
fn in_list_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    in_list_next(p)?;
    let not = p.parse_keyword(Keyword::NOT);
    p.next_token(); // (the IN that `in_list_next` saw)
    let holds = if p.peek_token_ref().token == Token::LBracket { "array_has($_1, $_2)" } else { "contains($_1, $_2)" };
    Some(p.parse_subexpr(IN_LIST).map(|list| negated(not, templated(holds, &[list, left.clone()]))))
}

/// Whether the tokens ahead are `[NOT] IN (` and a list whose first value begins with a query in parentheses: one of those
/// around it closes with a comma or an operator after it. Where each closes on another, or on what goes on with a query
/// (`UNION`, `ORDER BY`, …), the list is one subquery, whose rows it means; and where the first to close has more after it
/// (`((SELECT 1) + 1) * 2`), it is no query to sqlparser either: both are its own to read. One look along the value's
/// tokens, so a subquery inside it is read once.
fn in_subquery_next(p: &Parser) -> Option<u8> {
    let [a, b, c] = p.peek_tokens_ref::<3>();
    let opens = |t: &Token| matches!(t, Token::LParen);
    if !((word_is(a, "in") && opens(&b.token)) || (word_is(a, "not") && word_is(b, "in") && opens(&c.token))) {
        return None;
    }
    let word = |t: &Token, of: &[Keyword]| matches!(t, Token::Word(w) if of.contains(&w.keyword));
    let ahead = (0..).map(|n| p.peek_nth_token_no_skip(n).token).filter(|t| !matches!(t, Token::Whitespace(_)));
    let mut ahead = ahead.skip_while(|t| !opens(t)).skip(1).peekable(); // (past the list's own parenthesis)
    let mut around = 0; // the parentheses around the query, those not closed yet
    while ahead.next_if(opens).is_some() {
        around += 1;
    }
    if around == 0 || !word(ahead.peek()?, &[Keyword::SELECT, Keyword::WITH]) {
        return None;
    }
    let mut depth = around;
    loop {
        match ahead.next()? {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::EOF => return None,
            _ => continue,
        }
        if depth < around {
            around = depth;
            let next = ahead.peek()?;
            let query = matches!(next, Token::RParen | Token::EOF)
                || word(next, &[Keyword::UNION, Keyword::INTERSECT, Keyword::EXCEPT, Keyword::MINUS, Keyword::ORDER, Keyword::LIMIT, Keyword::OFFSET, Keyword::FETCH]);
            match (around, query) {
                (0, _) => return (!query).then_some(IN_LIST),
                (_, false) => return None,
                _ => {}
            }
        }
    }
}

/// `x [NOT] IN ((SELECT …), …)` as a list of values, its first in a `coalesce` of its own, which is that value: what goes to
/// another node, or is kept, is the statement's print, and there generic would read the list as the first's query again.
fn in_subquery_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    in_subquery_next(p)?;
    let negated = p.parse_keyword(Keyword::NOT);
    p.next_token(); // (the IN and the parenthesis that `in_subquery_next` saw)
    p.next_token();
    let list = p.parse_comma_separated(Parser::parse_expr).and_then(|list| p.expect_token(&Token::RParen).map(|_| list));
    Some(list.map(|mut list| {
        let first = list.remove(0);
        list.insert(0, crate::text::function("coalesce", vec![first]));
        Expr::InList { expr: Box::new(left.clone()), list, negated }
    }))
}

/// `found`, under NOT when `not` (`Expr::Nested`, as NOT's own is read): `[NOT] IN [list]`'s and `[NOT] GLOB`'s.
fn negated(not: bool, found: Expr) -> Expr {
    match not {
        true => Expr::UnaryOp { op: UnaryOperator::Not, expr: Box::new(Expr::Nested(Box::new(found))) },
        false => found,
    }
}

/// DuckDB's `GLOB`, which binds as LIKE does: `Precedence::Like`, 19 (`prec_value` in dialect/mod.rs).
const GLOB: u8 = 19;

/// Whether the tokens ahead are `GLOB` or `NOT GLOB` (unquoted words, any case).
fn glob_next(p: &Parser) -> Option<u8> {
    let [a, b] = p.peek_tokens_ref::<2>();
    (word_is(a, "glob") || (word_is(a, "not") && word_is(b, "glob"))).then_some(GLOB)
}

/// `x [NOT] GLOB 'pattern'` as `regexp_like(x, …)`, the regex `glob_regex` makes of the literal pattern (NOT wrapped as
/// NOT's). A pattern that is not a literal is refused: its regex is not known until the query runs.
fn glob_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    glob_next(p)?;
    let not = p.parse_keyword(Keyword::NOT);
    p.next_token(); // (the GLOB that `glob_next` saw)
    Some(p.parse_subexpr(GLOB).and_then(|pattern| {
        let Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(glob), .. }) = &pattern else {
            return Err(ParserError::ParserError("GLOB takes its pattern as a literal here: write regexp_like(x, '^…$')".into()));
        };
        Ok(negated(not, templated("regexp_like($_1, $_2)", &[left.clone(), Expr::value(Value::SingleQuotedString(glob_regex(glob)))])))
    }))
}

/// Whether the token ahead is Postgres's `#`, bitwise XOR, which binds here as generic binds the word `XOR` it is written as
/// (`xor_read`), just below `+` and `-`; `grouping.rs` then groups it among the other bit operators as Postgres does.
fn xor_next(p: &Parser) -> Option<u8> {
    use datafusion::sql::sqlparser::dialect::Precedence;
    matches!(p.peek_token_ref().token, Token::Sharp).then(|| GenericDialect {}.prec_value(Precedence::Xor))
}

/// `a # b` as `a XOR b`, the bitwise XOR DataFusion plans and generic reads: a tree with `PGBitwiseXor` prints `#`, which
/// generic refuses, so a view, a write or another node that read the statement's text refused it.
fn xor_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    let at = xor_next(p)?;
    p.next_token(); // (the `#`)
    Some(p.parse_subexpr(at).map(|right| Expr::BinaryOp { left: Box::new(left.clone()), op: BinaryOperator::Xor, right: Box::new(right) }))
}

/// Whether the tokens ahead are `[NOT] BETWEEN SYMMETRIC` or `[NOT] BETWEEN ASYMMETRIC` (unquoted words, any case), and at what
/// precedence: sqlparser's own BETWEEN, which generic reads for the rest of the BETWEENs.
fn between_next(p: &Parser) -> Option<u8> {
    use datafusion::sql::sqlparser::dialect::Precedence;
    let [a, b, c] = p.peek_tokens_ref::<3>();
    let [between, symmetry] = if word_is(a, "not") { [b, c] } else { [a, b] };
    (word_is(between, "between") && (word_is(symmetry, "symmetric") || word_is(symmetry, "asymmetric"))).then(|| GenericDialect {}.prec_value(Precedence::Between))
}

/// `x [NOT] BETWEEN SYMMETRIC a AND b` as `(x BETWEEN a AND b) OR (x BETWEEN b AND a)`, in one nested expression, so that NOT
/// takes all of it (and its NULLs are Postgres's); `x [NOT] BETWEEN ASYMMETRIC a AND b` as sqlparser's own BETWEEN. `a` and `b`
/// are read as sqlparser reads BETWEEN's bounds: `parse_subexpr` at BETWEEN's precedence.
fn between_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    let at = between_next(p)?;
    let not = p.parse_keyword(Keyword::NOT);
    p.next_token(); // (the BETWEEN that `between_next` saw)
    let symmetric = word_is(p.peek_token_ref(), "symmetric");
    p.next_token(); // (SYMMETRIC or ASYMMETRIC)
    let bounds = |p: &mut Parser| -> Result<(Expr, Expr), ParserError> {
        let low = p.parse_subexpr(at)?;
        p.expect_keyword_is(Keyword::AND)?;
        Ok((low, p.parse_subexpr(at)?))
    };
    Some(bounds(p).map(|(low, high)| {
        if symmetric {
            Expr::Nested(Box::new(negated(not, templated("(($_1 BETWEEN $_2 AND $_3) OR ($_1 BETWEEN $_3 AND $_2))", &[left.clone(), low, high]))))
        } else {
            Expr::Between { expr: Box::new(left.clone()), negated: not, low: Box::new(low), high: Box::new(high) }
        }
    }))
}

/// Whether the token ahead is ISNULL or NOTNULL, which bind as `IS NULL` does.
fn nulls_next(p: &Parser) -> Option<u8> {
    use datafusion::sql::sqlparser::dialect::Precedence;
    let next = p.peek_token_ref();
    (word_is(next, "isnull") || word_is(next, "notnull")).then(|| GenericDialect {}.prec_value(Precedence::Is))
}

/// `x ISNULL` as `x IS NULL`, and `x NOTNULL` as `x IS NOT NULL`.
fn nulls_read(p: &mut Parser, left: &Expr) -> Option<Result<Expr, ParserError>> {
    nulls_next(p)?;
    let null = word_is(p.peek_token_ref(), "isnull");
    p.next_token(); // (the word)
    let left = Box::new(left.clone());
    Some(Ok(if null { Expr::IsNull(left) } else { Expr::IsNotNull(left) }))
}

/// `|/ x`, `||/ x` and `@ x` as `sqrt`, `cbrt` and `abs` of `x`. `x` is read to the rank Postgres's prefix operators take
/// (XOR's here, as `xor_read` reads it): `+`, `-`, `*` and `/` are in it, `=` and the rest are not. `@` is an operator only where
/// whitespace follows it: `@x`, `@(` and `@5` read as they did (a name, a parameter).
fn root_prefix(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    use datafusion::sql::sqlparser::dialect::Precedence;
    let name = match &p.peek_token_ref().token {
        Token::PGSquareRoot => "sqrt",
        Token::PGCubeRoot => "cbrt",
        Token::AtSign if whitespace_after_next(p) => "abs",
        _ => return None,
    };
    p.next_token(); // (the operator)
    Some(p.parse_subexpr(GenericDialect {}.prec_value(Precedence::Xor)).map(|x| crate::text::function(name, vec![x])))
}

/// Whether whitespace follows the next token, which is the one `peek_token_ref` reads. The parser may have left whitespace
/// before it, which `peek_nth_token_no_skip` counts from, so the count starts past any.
fn whitespace_after_next(p: &Parser) -> bool {
    let mut n = 0;
    while matches!(p.peek_nth_token_no_skip(n).token, Token::Whitespace(_)) {
        n += 1;
    }
    matches!(p.peek_nth_token_no_skip(n + 1).token, Token::Whitespace(_))
}

/// The regex a GLOB pattern means, against the whole text (`^(?s:` … `)$`, case counts): `*` any run, `?` one character,
/// `[…]` a class, `[!…]` a class of the characters not in it (an unclosed `[` is a plain one), `\x` the character `x`,
/// and every other character as itself.
fn glob_regex(p: &str) -> String {
    let chars: Vec<char> = p.chars().collect();
    let mut out = String::from("^(?s:");
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => out.push_str(".*"),
            '?' => out.push('.'),
            '\\' if i + 1 < chars.len() => {
                i += 1;
                out.push_str(&regex::escape(&chars[i].to_string()));
            }
            '[' => {
                // (a `]` first in the class, after the `!` too, is one of its characters; inside the class `&`, `~` and `[` are
                // escaped, as Rust's regex reads `&&`, `~~` and a nested `[` as set operations, where DuckDB 2.0 reads them as
                // characters: `'&' GLOB '[a&&b]'` is true, `'x' GLOB '[a&&b]'` false, 12-06 audit L16. `-` is left as it is)
                let negated = chars.get(i + 1) == Some(&'!');
                let body = i + 1 + usize::from(negated);
                let first = body + usize::from(chars.get(body) == Some(&']'));
                match chars[first..].iter().position(|&c| c == ']') {
                    Some(k) => {
                        out.push_str(if negated { "[^" } else { "[" });
                        for &c in &chars[body..first + k] {
                            if matches!(c, '\\' | '[' | ']' | '^' | '&' | '~') {
                                out.push('\\');
                            }
                            out.push(c);
                        }
                        out.push(']');
                        i = first + k;
                    }
                    None => out.push_str(r"\["),
                }
            }
            c => out.push_str(&regex::escape(&c.to_string())),
        }
        i += 1;
    }
    out.push_str(")$");
    out
}

/// Whether the token is the unquoted word `word` (any case).
fn word_is(t: &TokenWithSpan, word: &str) -> bool { matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word)) }

/// `trim([BOTH | LEADING | TRAILING] FROM x[, chars])`, Postgres's with nothing before its FROM: x without the blanks, or those
/// characters, at that end or both.
fn trim_from(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let [name, open, a, b] = p.peek_tokens_ref::<4>();
    if !word_is(name, "trim") || open.token != Token::LParen {
        return None;
    }
    let (side, skipped) = match (word_is(a, "from"), word_is(b, "from")) {
        (true, _) => (None, 3),
        (_, true) if word_is(a, "both") => (Some(TrimWhereField::Both), 4),
        (_, true) if word_is(a, "leading") => (Some(TrimWhereField::Leading), 4),
        (_, true) if word_is(a, "trailing") => (Some(TrimWhereField::Trailing), 4),
        _ => return None,
    };
    (0..skipped).for_each(|_| drop(p.next_token()));
    let mut read = || {
        let expr = Box::new(p.parse_expr()?);
        let chars = p.consume_token(&Token::Comma).then(|| p.parse_expr()).transpose()?;
        p.expect_token(&Token::RParen)?;
        Ok(Expr::Trim { expr, trim_where: side.or(chars.is_some().then_some(TrimWhereField::Both)), trim_what: chars.map(Box::new), trim_characters: None })
    };
    Some(read())
}

fn comprehension(p: &mut Parser) -> Option<Result<Expr, datafusion::sql::sqlparser::parser::ParserError>> {
    use datafusion::sql::sqlparser::parser::ParserError;
    if p.peek_token_ref().token != Token::LBracket || !comprehends(p) {
        return None;
    }
    // (said where the name should be, as sqlparser says where it stopped)
    let one_name = |at| ParserError::ParserError(format!("a list comprehension takes one name: [… FOR x IN list]{at}"));
    let read = |p: &mut Parser| -> Result<Expr, ParserError> {
        p.expect_token(&Token::LBracket)?;
        let body = p.parse_expr()?;
        p.expect_keyword_is(Keyword::FOR)?;
        let at = p.peek_token_ref().span.start;
        let var = match p.parse_identifier() {
            Ok(v) if v.quote_style.is_none() && v.value.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') && v.value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => v,
            _ => return Err(one_name(at)),
        };
        if !p.parse_keyword(Keyword::IN) {
            return Err(one_name(p.peek_token_ref().span.start));
        }
        let list = p.parse_expr()?;
        let cond = match p.parse_keyword(Keyword::IF) {
            true => Some(p.parse_expr()?),
            false => None,
        };
        p.expect_token(&Token::RBracket)?;
        let var = Expr::Identifier(var);
        Ok(match cond {
            Some(cond) => templated("array_transform(array_filter($_1, $_2 -> ($_3)), $_2 -> ($_4))", &[list, var, cond, body]),
            None => templated("array_transform(($_1), $_2 -> ($_3))", &[list, var, body]),
        })
    };
    Some(read(p))
}

/// DuckDB's PIVOT statement, read by the fallback dialect as the standard's (`reordered`).
fn pivot_statement(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> { reordered(d, p, Keyword::PIVOT) }

/// DuckDB's UNPIVOT statement, read by the fallback dialect as the standard's (`reordered`).
fn unpivot_statement(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> { reordered(d, p, Keyword::UNPIVOT) }

/// DuckDB's PIVOT and UNPIVOT statements as the standard's table factors, their tokens put in that order and read once
/// by the dialect (so the other hooks read in them too). The tree is the one GenericDialect reads that text to, which the
/// tree passes take as they took the old text pass's (a PIVOT's ANY asks the data, `rewrite`):
/// - `PIVOT rel ON col [IN (v, …)] [USING aggs] [GROUP BY g, …] [ORDER BY …] [LIMIT …]` as `SELECT * FROM rel PIVOT
///   (aggs FOR col IN (v, … | ANY)) [ORDER BY …] [LIMIT …]`, `count(*)` when USING doesn't say, and with a GROUP BY its
///   source narrowed to `(SELECT g, …, col, the columns aggs name FROM rel) AS __pivot`, as the standard groups by the
///   columns it is given;
/// - `UNPIVOT rel ON a, … [INTO NAME n VALUE v] [ORDER BY …] [LIMIT …]` as `SELECT * FROM rel UNPIVOT (v FOR n IN (a,
///   …)) [ORDER BY …] [LIMIT …]`, `name` and `value` when INTO doesn't say.
///
/// None when the statement's first word is not `word`.
fn reordered(d: &dyn Dialect, p: &mut Parser, word: Keyword) -> Option<Result<Statement, ParserError>> {
    if !matches!(&p.peek_token_ref().token, Token::Word(w) if w.keyword == word) {
        return None;
    }
    let first = p.next_token();
    // (the statement's tokens, to its `;`, left for the parser, or its end)
    let (mut toks, mut depth) = (Vec::new(), 0i32);
    loop {
        match p.peek_token_ref().token {
            Token::EOF => break,
            Token::SemiColon if depth == 0 => break,
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        toks.push(p.next_token());
    }
    let end = toks.last().unwrap_or(&first).span.end;
    Some(reorder(d, word == Keyword::PIVOT, &toks, end))
}

fn reorder(d: &dyn Dialect, pivot: bool, toks: &[TokenWithSpan], end: Location) -> Result<Statement, ParserError> {
    use Keyword::{BY, GROUP, INTO, LIMIT, ON, ORDER, USING};
    let is = |i: usize, k: Keyword| matches!(toks.get(i).map(|t| &t.token), Some(Token::Word(w)) if w.keyword == k);
    let word = |s: &str| TokenWithSpan::wrap(Token::make_word(s, None));
    let keyword = |s: &str| TokenWithSpan::wrap(Token::make_keyword(s));
    let token = |t: Token| TokenWithSpan::wrap(t);
    // the statement's clauses, each where its words are at the top level, in their order
    let words: &[&[Keyword]] = match pivot {
        true => &[&[ON], &[USING], &[GROUP, BY], &[ORDER, BY], &[LIMIT]],
        false => &[&[ON], &[INTO], &[ORDER, BY], &[LIMIT]],
    };
    let mut found: Vec<Option<(usize, usize)>> = vec![None; words.len()]; // (its words, its body)
    let mut depth = 0i32;
    for k in 0..toks.len() {
        match toks[k].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ if depth == 0 => {
                for (w, ws) in words.iter().enumerate() {
                    if found[w..].iter().all(Option::is_none) && ws.iter().enumerate().all(|(n, &x)| is(k + n, x)) {
                        found[w] = Some((k, k + ws.len()));
                    }
                }
            }
            _ => {}
        }
    }
    let ends: Vec<usize> = (0..words.len()).map(|w| found[w + 1..].iter().flatten().map(|f| f.0).next().unwrap_or(toks.len())).collect();
    let part = |w: usize| found[w].map(|(_, from)| &toks[from..ends[w]]);
    let tail = |from: usize| (from..words.len()).filter_map(|w| found[w].map(|(at, _)| &toks[at..ends[w]])).flatten().cloned().collect::<Vec<_>>();
    let said = |what: &str| ParserError::ParserError(format!("{what}{end}"));
    let Some((on_at, _)) = found[0] else {
        return Err(said(match pivot {
            true => "PIVOT: ON names the column (PIVOT orders ON item USING sum(amount))",
            false => "UNPIVOT: ON names the columns (UNPIVOT orders ON qty, amount INTO NAME field VALUE value)",
        }));
    };
    let rel = &toks[..on_at];
    let on = part(0).unwrap_or_default();
    // (a part read alone: an expression, or the select items of a query)
    let sub = |t: Vec<TokenWithSpan>| Parser::new(d).with_tokens_with_locations(t);
    let mut out = vec![keyword("SELECT"), token(Token::Mul), keyword("FROM")];
    if !pivot {
        let (mut n, mut v) = (word("name"), word("value"));
        if let Some(into) = part(1) {
            let named = |t: &TokenWithSpan, s: &str| matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(s));
            match into {
                [a, x @ TokenWithSpan { token: Token::Word(_), .. }, b, y @ TokenWithSpan { token: Token::Word(_), .. }] if named(a, "name") && named(b, "value") => (n, v) = (x.clone(), y.clone()),
                _ => return Err(said("UNPIVOT … INTO NAME n VALUE v")),
            }
        }
        out.extend(rel.iter().cloned());
        out.extend([keyword("UNPIVOT"), token(Token::LParen), v, keyword("FOR"), n, keyword("IN"), token(Token::LParen)]);
        out.extend(on.iter().cloned());
        out.extend([token(Token::RParen), token(Token::RParen)]);
        out.extend(tail(2));
    } else {
        let mut read = sub(on.to_vec());
        let col = read.parse_expr().and_then(|e| match read.peek_token_ref().token {
            Token::EOF => Ok(e),
            _ => read.expected_ref("the end of PIVOT's ON", read.peek_token_ref()),
        })?;
        // (`col IN (v, …)`: its column, and the values in its parentheses; a column: ANY)
        let (col, col_toks, values) = match col {
            Expr::InList { expr, negated: false, .. } => {
                let mut depth = 0;
                let at = (0..on.len()).filter(|&i| {
                    depth += matches!(on[i].token, Token::LParen) as i32 - matches!(on[i].token, Token::RParen) as i32;
                    depth == 0 && matches!(&on[i].token, Token::Word(w) if w.keyword == Keyword::IN)
                });
                let at = at.last().unwrap_or(on.len());
                (*expr, &on[..at], on.get(at + 2..on.len().saturating_sub(1)).unwrap_or_default().to_vec())
            }
            e @ (Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => (e, on, vec![keyword("ANY")]),
            _ => return Err(said("PIVOT … ON one column (and IN its values); a pivot on several columns isn't taken yet")),
        };
        let using = part(1).map(<[_]>::to_vec).unwrap_or_else(|| vec![word("count"), token(Token::LParen), token(Token::Mul), token(Token::RParen)]);
        match part(2) {
            // (the columns it is grouped by, its column, and the ones its aggregates name, each once)
            Some(group) => {
                let mut cols: Vec<(String, Vec<TokenWithSpan>)> = Vec::new();
                let mut add = |key: String, t: Vec<TokenWithSpan>| {
                    if !cols.iter().any(|(k, _)| *k == key) {
                        cols.push((key, t));
                    }
                };
                let mut depth = 0;
                for g in group.split(|t| {
                    depth += matches!(t.token, Token::LParen) as i32 - matches!(t.token, Token::RParen) as i32;
                    depth == 0 && t.token == Token::Comma
                }) {
                    let key = sub(g.to_vec()).parse_expr().map(|e| e.to_string()).unwrap_or_else(|_| g.iter().map(|t| t.to_string()).collect());
                    add(key, g.to_vec());
                }
                add(col.to_string(), col_toks.to_vec());
                let aggs = sub([keyword("SELECT")].into_iter().chain(using.iter().cloned()).collect()).parse_query()?;
                let _ = crate::walk::visit_expressions(&*aggs, |e| {
                    let parts = match e {
                        Expr::Identifier(i) => std::slice::from_ref(i),
                        Expr::CompoundIdentifier(is) => is.as_slice(),
                        _ => return ControlFlow::<()>::Continue(()),
                    };
                    let t = parts.iter().enumerate().flat_map(|(n, i)| (n > 0).then(|| token(Token::Period)).into_iter().chain([TokenWithSpan::new(Token::make_word(&i.value, i.quote_style), i.span)])).collect();
                    add(e.to_string(), t);
                    ControlFlow::Continue(())
                });
                out.extend([token(Token::LParen), keyword("SELECT")]);
                for (n, (_, t)) in cols.into_iter().enumerate() {
                    if n > 0 {
                        out.push(token(Token::Comma));
                    }
                    out.extend(t);
                }
                out.push(keyword("FROM"));
                out.extend(rel.iter().cloned());
                out.extend([token(Token::RParen), keyword("AS"), word("__pivot")]);
            }
            None => out.extend(rel.iter().cloned()),
        }
        out.extend([keyword("PIVOT"), token(Token::LParen)]);
        out.extend(using);
        out.push(keyword("FOR"));
        out.extend(col_toks.iter().cloned());
        out.extend([keyword("IN"), token(Token::LParen)]);
        out.extend(values);
        out.extend([token(Token::RParen), token(Token::RParen)]);
        out.extend(tail(3));
    }
    let mut read = sub(out);
    let statement = read.parse_statement()?;
    match read.peek_token_ref().token {
        Token::EOF => Ok(statement),
        _ => read.expected_ref("the end of the statement", read.peek_token_ref()),
    }
}

/// Whether the bracket at `p` is a comprehension: of `,`, `]` and FOR, the first it holds outside the brackets, braces and
/// parentheses within it is FOR. An array's element holds no FOR there (sqlparser reads one only inside parentheses, as
/// `substring(s FROM 1 FOR 2)`), so a bracket is read once, as one or the other: reading its first element, finding no
/// FOR and reading it again as an array doubled the time at each bracket it was nested in (`SELECT [[[…1]]] +`). One
/// look over its first element, where `p` stays.
fn comprehends(p: &mut Parser) -> bool {
    let mut is = false;
    let _ = p.try_parse(|p| {
        let mut depth = 0usize;
        loop {
            match &p.next_token().token {
                Token::LBracket | Token::LParen | Token::LBrace => depth += 1,
                Token::RBracket | Token::RParen | Token::RBrace if depth > 1 => depth -= 1,
                Token::Word(w) if depth == 1 && w.keyword == Keyword::FOR => {
                    is = true;
                    break;
                }
                Token::Comma if depth == 1 => break,
                Token::RBracket | Token::RParen | Token::RBrace | Token::SemiColon | Token::EOF => break,
                _ => {}
            }
        }
        Err::<(), _>(ParserError::ParserError(String::new())) // (so `try_parse` puts `p` back where it was)
    });
    is
}

/// `template`, read by GenericDialect, with each `$_n` the nth of `parts` as it stands (`expander::filled`).
fn templated(template: &str, parts: &[Expr]) -> Expr { crate::expander::filled(template, parts, |e| e).expect("a template that parses") }

/// DuckDB's `a ASOF [LEFT [OUTER]] JOIN b ON a.k = b.k AND a.t >= b.t`, and its `USING (k, t)`, read as `a ASOF JOIN b
/// MATCH_CONDITION (pondra_duckdb_asof) ON …` (`…_left` for LEFT), the marker `asof::as_of_tree` takes the inequality of
/// for Snowflake's MATCH_CONDITION, keeping a row with no match only for LEFT, as DuckDB does: generic reads Snowflake's
/// form alone. A statement hook (`friendly.asof`).
fn asof_on(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let mut edits = Vec::new();
    for i in (0..r.len()).filter(|&i| r.is(i, Keyword::ASOF)) {
        let mut j = i + 1;
        let left = r.is(j, Keyword::LEFT);
        if left {
            j += 1;
            if r.is(j, Keyword::OUTER) {
                j += 1;
            }
        }
        if !r.is(j, Keyword::JOIN) {
            continue;
        }
        let on = r.level(j + 1).find(|&k| r.is(k, Keyword::ON) || r.is(k, Keyword::MATCH_CONDITION) || r.is(k, Keyword::USING));
        let Some(on) = on.filter(|&k| r.is(k, Keyword::ON) || r.is(k, Keyword::USING)) else { continue };
        if left {
            edits.push(r.splice(i + 1, j, vec![]));
        }
        let marker = if left { "pondra_duckdb_asof_left" } else { "pondra_duckdb_asof" };
        edits.push(r.splice(on, on, vec![Piece::Text(format!("MATCH_CONDITION ({marker})"))]));
    }
    spliced(d, p, edits)
}

/// DuckDB 1.2's prefix alias, `name: expr` in a SELECT list and `name: table` in a FROM list, as the AS form DuckDB reads
/// it to be: `SELECT d: id * 2 FROM u` is `SELECT id * 2 AS d FROM u`, `SELECT v.id FROM v: u` is `SELECT v.id FROM u AS v`,
/// `SELECT d:1+2` is `SELECT 1+2 AS d`. A name before a colon is one when a space follows the colon, or the value after it
/// starts with neither a word nor `[`: Snowflake's path `payload:page` and `payload:[0]` are left as they are, and so are a
/// cast `x::INT`, a named argument `a := 1`, and a colon in braces, brackets, parentheses or a string.
fn prefix_aliases(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    #[derive(Clone, Copy, PartialEq)]
    enum List {
        Neither,
        Select,
        From,
    }
    // (one frame per open bracket, the statement's at the bottom: the list its items are in, and whether the next
    // significant token starts an item)
    let mut frames = vec![(List::Neither, false)];
    let mut edits = Vec::new();
    for i in 0..t.toks.len() {
        if matches!(t.toks[i], Token::Whitespace(_)) {
            continue;
        }
        let top = frames.len() - 1;
        let (list, item) = frames[top];
        if item && list != List::Neither {
            if let Some(alias) = prefix_alias_at(t, i, list == List::From) {
                edits.extend(alias);
            }
        }
        match &t.toks[i] {
            Token::LParen | Token::LBracket | Token::LBrace => {
                frames[top].1 = false;
                frames.push((List::Neither, false));
            }
            Token::RParen | Token::RBracket | Token::RBrace => {
                if top > 0 {
                    frames.pop();
                }
                let top = frames.len() - 1;
                frames[top].1 = false;
            }
            Token::Comma => frames[top].1 = list != List::Neither,
            Token::SemiColon => frames[top] = (List::Neither, false),
            Token::Word(w) if w.quote_style.is_none() => match w.value.to_uppercase().as_str() {
                "SELECT" => frames[top] = (List::Select, true),
                "FROM" if !preceded_by(t, i, "DISTINCT") => frames[top] = (List::From, true),
                "JOIN" => frames[top].1 = list == List::From,
                "DISTINCT" | "ALL" => frames[top].1 = preceded_by(t, i, "SELECT"),
                "WHERE" | "GROUP" | "HAVING" | "QUALIFY" | "WINDOW" | "ORDER" | "LIMIT" | "OFFSET" | "FETCH" | "UNION" | "EXCEPT" | "INTERSECT" | "INTO" | "RETURNING" => {
                    frames[top] = (List::Neither, false)
                }
                _ => frames[top].1 = false,
            },
            _ => frames[top].1 = false,
        }
    }
    Ok(edits)
}

/// The edits that make the prefix alias at `i` (a word, unquoted or double-quoted) the AS form, or None when the word is
/// not one. Its item runs from the value after the colon to the first comma or clause word that ends an item of its list
/// (`from`: a FROM list, else a SELECT list) at the same bracket depth; the AS goes after the item's last token.
fn prefix_alias_at(t: &Tokens, i: usize, from: bool) -> Option<[(usize, usize, String); 2]> {
    let Token::Word(w) = &t.toks[i] else { return None };
    if matches!(w.quote_style, Some(q) if q != '"') {
        return None;
    }
    let colon = t.next(i);
    if !matches!(t.toks.get(colon), Some(Token::Colon)) {
        return None;
    }
    let value = t.next(colon);
    if value >= t.toks.len() {
        return None;
    }
    let spaced = matches!(t.toks.get(colon + 1), Some(Token::Whitespace(_)));
    let path = matches!(t.toks[value], Token::Word(_) | Token::LBracket);
    if !spaced && path {
        return None;
    }
    let mut depth = 0usize;
    let end = (value..t.toks.len())
        .find(|&k| match &t.toks[k] {
            Token::LParen | Token::LBracket | Token::LBrace => {
                depth += 1;
                false
            }
            Token::RParen | Token::RBracket | Token::RBrace if depth == 0 => true,
            Token::RParen | Token::RBracket | Token::RBrace => {
                depth -= 1;
                false
            }
            _ if depth > 0 => false,
            Token::Comma | Token::SemiColon => true,
            _ => ends_item(t, k, from),
        })
        .unwrap_or(t.toks.len());
    if end == value {
        return None;
    }
    let last = (value..end).rev().find(|&k| !matches!(t.toks[k], Token::Whitespace(_))).unwrap_or(value);
    let name = &t.sql[t.start[i]..t.end(i)];
    Some([(t.start[i], t.start[value], String::new()), (t.end(last), t.end(last), format!(" AS {name}"))])
}

/// Whether the token at `k` ends an item of a prefix alias's list: in a FROM list, a join or a clause; in a SELECT list, a
/// FROM (not one after DISTINCT, as in `a IS DISTINCT FROM b`) or a clause.
fn ends_item(t: &Tokens, k: usize, from: bool) -> bool {
    let Token::Word(w) = &t.toks[k] else { return false };
    if w.quote_style.is_some() {
        return false;
    }
    let word = w.value.to_uppercase();
    if from {
        ["JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "ON", "USING", "WHERE", "GROUP", "HAVING", "QUALIFY", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "EXCEPT", "INTERSECT", "PIVOT", "UNPIVOT", "TABLESAMPLE", "POSITIONAL", "ASOF", "SEMI", "ANTI"].contains(&word.as_str())
    } else {
        ["WHERE", "GROUP", "HAVING", "QUALIFY", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "EXCEPT", "INTERSECT", "INTO"].contains(&word.as_str()) || (word == "FROM" && !preceded_by(t, k, "DISTINCT"))
    }
}

/// Whether the significant token before `i` is the unquoted word `word` (in any case).
fn preceded_by(t: &Tokens, i: usize, word: &str) -> bool {
    (0..i).rev().find(|&j| !matches!(t.toks[j], Token::Whitespace(_))).is_some_and(|j| matches!(&t.toks[j], Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word)))
}

/// Postgres's and DuckDB's `^`, a power, written `**` (DuckDB's other spelling of it), which the fallback dialect reads
/// with Postgres's precedence (`power_next`): GenericDialect reads `^` as a bitwise XOR, below `*` and `+`, so `2 ^ 10`
/// answered 8 (scales1201/D1). A MATCH_RECOGNIZE's `PATTERN (^ …)`, where `^` is the partition's start, is left as it is.
fn carets(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    let (mut edits, mut depth, mut pattern) = (Vec::new(), 0usize, None);
    for i in 0..t.toks.len() {
        match &t.toks[i] {
            Token::LParen => depth += 1,
            Token::RParen => {
                if pattern == Some(depth) {
                    pattern = None;
                }
                depth = depth.saturating_sub(1);
            }
            Token::Word(_) if pattern.is_none() && t.word(i, Keyword::PATTERN) && matches!(t.toks.get(t.next(i)), Some(Token::LParen)) => pattern = Some(depth + 1),
            Token::Caret if pattern.is_none() => edits.push((t.start[i], t.end(i), "**".to_string())),
            _ => {}
        }
    }
    Ok(edits)
}

/// DuckDB's and Postgres 16's digit groups, `1_000_000` and `1.000_5`: a number whose digits are grouped by underscores,
/// written without them, as the number it is (`1_000` was read as `1 AS _000`). The group is the number's token and the
/// word the tokenizer reads straight after it, so `1_000.5` is `1000.5`.
fn digit_groups(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    static GROUPS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(?:_[0-9]+)+$").expect("a regex"));
    let mut edits = Vec::new();
    for i in 0..t.toks.len().saturating_sub(1) {
        let (Token::Number(..), Token::Word(w)) = (&t.toks[i], &t.toks[i + 1]) else { continue };
        if w.quote_style.is_none() && t.end(i) == t.start[i + 1] && GROUPS.is_match(&w.value) {
            edits.push((t.start[i], t.end(i + 1), t.sql[t.start[i]..t.end(i + 1)].replace('_', "")));
        }
    }
    Ok(edits)
}

/// Postgres's and DuckDB's `x ISNULL` and `x NOTNULL`: written `x IS NULL` and `x IS NOT NULL` before anything reads the text, so a
/// statement of Pondra's own (`CREATE TASK … AS DELETE FROM t WHERE x ISNULL`) and a function's body have them too.
fn null_tests(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    let solid = t.solid();
    let at = crate::dialect::null_tests(&solid.iter().map(|s| s.token).collect::<Vec<_>>());
    Ok(at.into_iter().map(|i| (solid[i].start, solid[i].end, if matches!(solid[i].token, Token::Word(w) if w.value.eq_ignore_ascii_case("isnull")) { "IS NULL" } else { "IS NOT NULL" }.to_string())).collect())
}

/// Postgres 16's whole numbers in hexadecimal, octal and binary, `0x1F`, `0o17` and `0b101` (`_` between digit groups too):
/// written as the decimal number they are (`radix::decimal`). The tokenizer read `0x1F` as MySQL's binary string `X'1F'`,
/// and `0b101` as `0 AS b101`. A `0` with a word glued to it that isn't such a number is left as it was.
fn radix_numbers(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    let mut edits = Vec::new();
    for i in 0..t.toks.len() {
        let (start, mut end, mut j) = match &t.toks[i] {
            Token::HexStringLiteral(_) if t.sql[t.start[i]..].starts_with("0x") => (t.start[i], t.end(i), i + 1),
            Token::Number(n, _) if n == "0" && matches!(t.toks.get(i + 1), Some(Token::Word(w)) if w.quote_style.is_none()) && t.end(i) == t.start[i + 1] => (t.start[i], t.end(i + 1), i + 2),
            _ => continue,
        };
        // (the tokens that touch it go on with its digits: `0xFF_FF` is X'FF' and then the word `_FF`)
        while j < t.toks.len() && t.start[j] == end && matches!(&t.toks[j], Token::Word(w) if w.quote_style.is_none()) | matches!(&t.toks[j], Token::Number(..)) {
            end = t.end(j);
            j += 1;
        }
        if let Some(d) = crate::radix::decimal(&t.sql[start + 1..end]) {
            edits.push((start, end, d));
        }
    }
    Ok(edits)
}

/// What the parser misreads of an INTERVAL: DuckDB's plurals (`INTERVAL 2 QUARTERS` was 2 seconds named "quarters"), its number in
/// brackets (`INTERVAL (3) DAY` lost the 3), and Postgres's digits of a second before the text, `INTERVAL (2) '1.234'` (dropped).
fn units(t: &Tokens) -> Result<Vec<(usize, usize, String)>> {
    const UNITS: [&str; 20] = [
        "year", "years", "quarter", "month", "months", "week", "weeks", "day", "days", "hour", "hours", "minute", "minutes", "second", "seconds", "millisecond", "milliseconds",
        "microsecond", "microseconds", "decade",
    ];
    let word = |i: usize| match t.toks.get(i) {
        Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_lowercase()),
        _ => None,
    };
    let one = |unit: &str| match unit {
        "quarters" => Some("QUARTER"),
        "decades" => Some("DECADE"),
        "centuries" => Some("CENTURY"),
        "millennia" => Some("MILLENNIUM"),
        _ => None,
    };
    let is_unit = |i: usize| word(i).is_some_and(|w| UNITS.contains(&w.as_str()) || matches!(w.as_str(), "century" | "millennium") || one(&w).is_some());
    let closed = |open: usize| {
        let mut depth = 0;
        (open..t.toks.len()).find(|&k| {
            depth += i32::from(t.toks[k] == Token::LParen) - i32::from(t.toks[k] == Token::RParen);
            depth == 0
        })
    };
    let (mut edits, mut before) = (vec![], None);
    for i in 0..t.toks.len() {
        if matches!(t.toks[i], Token::Whitespace(_)) {
            continue;
        }
        let named = before.replace(i).is_some_and(|b: usize| t.toks[b] == Token::DoubleColon || word(b).as_deref() == Some("as")); // (a type)
        if named || word(i).as_deref() != Some("interval") {
            continue;
        }
        let mut first = t.next(i);
        if matches!(t.toks.get(first), Some(Token::Minus | Token::Plus)) {
            first = t.next(first);
        }
        let mut last = match t.toks.get(first) {
            Some(Token::LParen) => closed(first),
            Some(Token::Word(w)) if w.keyword == Keyword::NoKeyword => Some(first),
            Some(Token::Number(..) | Token::SingleQuotedString(_)) => Some(first),
            _ => None,
        };
        // (a column with its table's name, or a call)
        while let Some(l) = last {
            let next = t.next(l);
            last = match t.toks.get(next) {
                Some(Token::Period) => Some(t.next(next)),
                Some(Token::LParen) if matches!(t.toks[l], Token::Word(_)) => closed(next),
                _ => break,
            };
        }
        let Some(last) = last else { continue };
        let (unit, inner) = (t.next(last), t.next(first));
        if t.toks[first] == Token::LParen && matches!(t.toks.get(inner), Some(Token::Number(..))) && t.next(inner) == last {
            let n = &t.sql[t.start[inner]..t.end(inner)];
            if is_unit(unit) {
                edits.push((t.start[first], t.end(last), format!(" {n} ")));
            } else if matches!(t.toks.get(unit), Some(Token::SingleQuotedString(_))) && !is_unit(t.next(unit)) {
                edits.push((t.start[first], t.end(last), " ".into()));
                edits.push((t.end(unit), t.end(unit), format!(" SECOND({n})")));
            }
        }
        if let Some(one) = word(unit).as_deref().and_then(one) {
            edits.push((t.start[unit], t.end(unit), one.into()));
        }
    }
    Ok(edits)
}

/// DuckDB's `FROM … USING SAMPLE 10%` (or `10 ROWS`, `reservoir(10%)`) read as a marker in the WHERE that `sample` takes
/// out again: `WHERE pondra_sample('10%') [AND …]`. A count or a method's call follows SAMPLE, so Postgres's `DELETE FROM t
/// USING sample WHERE …` (a table named sample) is not one. A statement hook (`friendly.sample`).
fn using_sample(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    const ENDS: [Keyword; 13] = [Keyword::WHERE, Keyword::GROUP, Keyword::HAVING, Keyword::QUALIFY, Keyword::WINDOW, Keyword::ORDER, Keyword::LIMIT, Keyword::OFFSET, Keyword::FETCH, Keyword::UNION, Keyword::EXCEPT, Keyword::INTERSECT, Keyword::FOR];
    let r = Rest::of(p);
    let mut edits = Vec::new();
    for i in (0..r.len()).filter(|&i| r.is(i, Keyword::USING) && r.is(i + 1, Keyword::SAMPLE)) {
        let from = i + 2;
        let counted = matches!(r.token(from), Token::Number(..)) || matches!((r.token(from), r.token(from + 1)), (Token::Word(_), Token::LParen));
        if !counted {
            continue;
        }
        let end = r.level(from).find(|&k| ENDS.iter().any(|&e| r.is(k, e))).unwrap_or_else(|| r.level_end(from));
        let spec = quote(r.text(from, end).trim());
        edits.push(match r.is(end, Keyword::WHERE) {
            true => r.splice(i, end + 1, vec![Piece::Text(format!("WHERE pondra_sample({spec}) AND"))]),
            false => r.splice(i, end, vec![Piece::Text(format!("WHERE pondra_sample({spec})"))]),
        });
    }
    spliced(d, p, edits)
}

/// Forms other bases spell their own way, read as the spelling generic reads (a statement hook, `friendly.spelled`: `respelled`):
/// - DuckDB's `LIMIT 25%` (and `LIMIT 25 PERCENT`), a share of the rows, as `LIMIT pondra_limit_percent(25)`, which
///   `kept_share` makes the query's share. A `%` with an operand after it (`LIMIT 25 % 7`, `% -3`, `% $1`) is a
///   remainder, which generic reads.
/// - DuckDB's `TABLESAMPLE 10%` (a `BERNOULLI`, `SYSTEM` or `RESERVOIR` before the count, a parenthesis around it) as
///   `TABLESAMPLE 10 PERCENT`, which the tree takes as a sample.
/// - DuckDB's `STRUCT(a INTEGER, b VARCHAR)` as a type: `STRUCT<a INTEGER, b VARCHAR>`. A STRUCT whose parenthesis opens on a
///   name and then a word is a type. The function `struct(a, b)` has a comma, an operator or AS after its first value,
///   or a word that goes on with an expression (`struct(x IS NULL)`, `struct(ts AT TIME ZONE 'UTC')`) or begins one
///   (`struct(CASE WHEN …)`, `struct(NOT x)`): those are values, not names (12-05 audit L5).
/// - A CTE's `AS MATERIALIZED (…)` or `AS NOT MATERIALIZED (…)` (Postgres's and DuckDB's), its query as any CTE's: the
///   words say how to plan it, and the planner decides that here.
/// - DuckDB's `agg(…) FILTER (cond)`, the WHERE left out: `FILTER (WHERE cond)`.
/// - Spark's `TBLPROPERTIES (write.delete.mode = 'merge-on-read')`: a dotted key written bare, which the parser reads only
///   quoted, quoted, so the property is refused or kept by its name as the quoted one is.
/// - SQL Server's `TOP` where it is a name generic refuses (`SELECT top.amount`, `SELECT top()`, `) top ON true`, `x top`): quoted, so the
///   parser reads an alias, a column or a table. After SELECT, DISTINCT, ALL, UPDATE, DELETE or INSERT, a `TOP` before a
///   number or a parenthesis is SQL Server's own (`SELECT TOP 3`, `TOP (3)`, `TOP 10 PERCENT`), and stays.
/// - DuckDB's `SELECT * [NOT] LIKE | NOT ILIKE | [NOT] SIMILAR TO 'p'`, a select's columns whose names match: `COLUMNS('…')`
///   over the names, LIKE's pattern as an anchored regular expression (`%` and `_`; ILIKE without case), SIMILAR TO's as
///   written, matching anywhere in a name as DuckDB's does; NOT's as `COLUMNS(pondra_unlike('…'))`. Only a select item's
///   `*` (after SELECT, DISTINCT, ALL or a comma) before a string; one with ESCAPE is left for generic to refuse. A plain
///   `* ILIKE 'p'` (Snowflake's too) generic reads: `select_forms` takes it. `t.* LIKE 'p'`, of a table or a STRUCT, keeps its
///   star, with the pattern in an ILIKE's place (`STAR_PATTERNS`).
/// - A column named `value` right after CASE or NOT in a call's parentheses (`sum(CASE value WHEN 3 THEN 1 END)`,
///   `coalesce(NOT value IS NULL, false)`; `range()` and `generate_series()` name their column `value`): generic reads
///   `CASE VALUE …` there as a named argument, JSON's `key VALUE value`, and fails at what follows. Quoted, as the name
///   it is.
/// - Postgres's `INSERT INTO t AS x …` (`insert_alias`).
/// - A `MERGE`'s `WHEN … THEN DO NOTHING`, Postgres's and DuckDB's: `nothing_done`.
/// - Postgres's `RESET TIME ZONE`: `RESET timezone`.
///
/// The statement's own tokens are kept wherever the spelling keeps them, so an error points into the text. A statement
/// generic reads as its tokens stand is left as generic reads it (`Rest::generic_reads`), whatever the forms in it: that
/// holds only for forms generic never reads with another meaning, as each one here is. A form generic reads otherwise
/// (`* ILIKE`, `@@version`, POSITIONAL JOIN) is the tree's to rewrite, not this hook's: check a new form against that.
fn respelled(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    use Keyword as K;
    let r = Rest::of(p);
    let mut edits = nothing_done(&r);
    if r.named(0, "reset") && r.named(1, "time") && r.named(2, "zone") {
        edits.push(r.splice(1, 3, vec![Piece::Text("timezone".into())]));
    }
    let word = |i: usize| matches!(r.token(i), Token::Word(w) if w.quote_style.is_none());
    // (where a `%` ends a share, not a remainder: the statement's end, a bracket's, or a clause after it)
    let ends = |k: usize, clauses: &[Keyword]| matches!(r.token(k), Token::EOF | Token::SemiColon | Token::RParen) || clauses.iter().any(|&c| r.is(k, c));
    for i in 0..r.len() {
        // (LIMIT n% where the LIMIT ends after it, as DuckDB reads it, and LIMIT n PERCENT)
        if r.is(i, K::LIMIT) && matches!(r.token(i + 1), Token::Number(..)) {
            let ends = ends(i + 3, &[K::OFFSET, K::UNION, K::EXCEPT, K::INTERSECT, K::FETCH, K::FOR]);
            if (matches!(r.token(i + 2), Token::Mod) && ends) || r.is(i + 2, K::PERCENT) {
                edits.push(r.splice(i + 1, i + 3, vec![Piece::Text("pondra_limit_percent(".into()), Piece::Same(i + 1, i + 2), Piece::Text(")".into())]));
            }
        }
        // (TABLESAMPLE [method] [(] n%)
        if r.is(i, K::TABLESAMPLE) {
            let mut at = i + 1;
            if ["bernoulli", "system", "reservoir"].iter().any(|m| r.named(at, m)) {
                at += 1;
            }
            if matches!(r.token(at), Token::LParen) {
                at += 1;
            }
            let clauses = [K::REPEATABLE, K::WHERE, K::GROUP, K::HAVING, K::QUALIFY, K::WINDOW, K::ORDER, K::LIMIT, K::OFFSET, K::FETCH, K::UNION, K::EXCEPT, K::INTERSECT, K::JOIN, K::INNER, K::LEFT, K::RIGHT, K::FULL, K::CROSS, K::NATURAL, K::ON, K::USING];
            if matches!(r.token(at), Token::Number(..)) && matches!(r.token(at + 1), Token::Mod) && (matches!(r.token(at + 2), Token::Comma) || ends(at + 2, &clauses)) {
                edits.push(r.splice(at + 1, at + 2, vec![Piece::Text("PERCENT".into())]));
            }
        }
        // (STRUCT(name type, …) as a type)
        if r.named(i, "struct") && matches!(r.token(i + 1), Token::LParen) {
            let begins = |k: Keyword| matches!(k, K::CASE | K::NOT | K::EXISTS | K::INTERVAL | K::CAST | K::TRY_CAST | K::ARRAY | K::DISTINCT);
            let goes_on = |k: Keyword| {
                matches!(k, K::AS | K::IS | K::AT | K::AND | K::OR | K::NOT | K::IN | K::LIKE | K::ILIKE | K::SIMILAR | K::BETWEEN | K::COLLATE | K::DIV
                    | K::REGEXP | K::RLIKE | K::XOR | K::ESCAPE | K::NOTNULL | K::OVERLAPS | K::OPERATOR)
            };
            let typed = matches!(r.token(i + 2), Token::Word(n) if n.quote_style.is_some() || !begins(n.keyword))
                && matches!(r.token(i + 3), Token::Word(x) if x.quote_style.is_none() && !goes_on(x.keyword) && !["glob", "isnull"].iter().any(|w| x.value.eq_ignore_ascii_case(w)));
            if let (true, Some(close)) = (typed, r.close_of(i + 1)) {
                edits.push(r.splice(i + 1, i + 2, vec![Piece::Text("<".into())]));
                edits.push(r.splice(close, close + 1, vec![Piece::Text(">".into())]));
            }
        }
        // (AS [NOT] MATERIALIZED ( : the words left out)
        if r.is(i, K::AS) {
            let j = if r.named(i + 1, "not") { i + 2 } else { i + 1 };
            if r.named(j, "materialized") && matches!(r.token(j + 1), Token::LParen) {
                edits.push(r.splice(i + 1, j + 1, vec![]));
            }
        }
        // (an aggregate's `) FILTER (cond)`: the `)` closes a call, not a FROM item's subquery, `(…) filter (b)` an alias)
        let call = |close: usize| r.open_of(close).and_then(|o| o.checked_sub(1)).is_some_and(|n| matches!(r.token(n), Token::Word(w) if ![K::FROM, K::JOIN, K::LATERAL].contains(&w.keyword)));
        if i > 0 && r.named(i, "filter") && matches!(r.token(i - 1), Token::RParen) && call(i - 1) && matches!(r.token(i + 1), Token::LParen) && !r.is(i + 2, K::WHERE) {
            edits.push(r.splice(i + 2, i + 2, vec![Piece::Text("WHERE".into())]));
        }
        // (TBLPROPERTIES (a.b.c = …, …): each dotted key quoted)
        if r.is(i, K::TBLPROPERTIES) && matches!(r.token(i + 1), Token::LParen) {
            let mut first = i + 2;
            loop {
                let mut last = first;
                while word(last) && matches!(r.token(last + 1), Token::Period) {
                    last += 2;
                }
                // (one key written whole: `a. b` or a comment inside is no dotted key)
                let key = r.text(first, last + 1);
                if last > first && word(last) && matches!(r.token(last + 1), Token::Eq) && !key.contains(|c: char| c.is_whitespace() || c == '/' || c == '-') {
                    edits.push(r.splice(first, last + 1, vec![Piece::Text(format!("'{key}'"))]));
                }
                match r.level(first).find(|&k| matches!(r.token(k), Token::Comma)) {
                    Some(comma) => first = comma + 1,
                    None => break,
                }
            }
        }
        // (a select item's star before a pattern: generic reads only a plain `* ILIKE`, `select_forms`'s and `star`'s)
        let of = i > 1 && matches!(r.token(i - 1), Token::Period); // (`t.*`, `(s).*`)
        if matches!(r.token(i), Token::Mul) && i > 0 && (of || matches!(r.token(i - 1), Token::Comma) || [K::SELECT, K::DISTINCT, K::ALL].iter().any(|&k| r.is(i - 1, k))) {
            let not = r.is(i + 1, K::NOT);
            let at = i + 1 + not as usize;
            let (how, lit) = match () {
                _ if r.is(at, K::LIKE) => ("like", at + 1),
                _ if r.is(at, K::ILIKE) && not => ("ilike", at + 1),
                _ if r.is(at, K::SIMILAR) && r.is(at + 1, K::TO) => ("similar", at + 2),
                _ => ("", at),
            };
            if let (false, Token::SingleQuotedString(p), false) = (how.is_empty(), r.token(lit), r.is(lit + 1, K::ESCAPE)) {
                // (DuckDB's patterns, the only base with this form: its SIMILAR TO a regular expression anywhere in the name
                // (`* SIMILAR TO 'num'` takes num, number1 and acct_num_x, checked 12-06), its LIKE with no escape (`* LIKE
                // 'a\_b'` takes the column named `a\_b`, checked 12-07); one that is no regular expression is written as it
                // is, for `select_forms` to refuse)
                let re = match how {
                    "similar" => Ok(format!("(?:{p})")),
                    _ => like_regex(p, how == "ilike", None),
                };
                if let Ok(re) = re {
                    let call = match (of, not) {
                        (true, not) => format!("* ILIKE {}", quote(&format!("{}{re}", STAR_PATTERNS[not as usize]))),
                        (false, true) => format!("COLUMNS(pondra_unlike({}))", quote(&re)),
                        (false, false) => format!("COLUMNS({})", quote(&re)),
                    };
                    edits.push(r.splice(i, lit + 1, vec![Piece::Text(call)]));
                }
            }
        }
        if r.is(i, K::INSERT) && r.is(i + 1, K::INTO) {
            edits.extend(insert_alias(&r, i + 2));
        }
        // (`CASE value` and `NOT value`: the column, not a named argument's VALUE)
        if (r.is(i, K::CASE) || r.is(i, K::NOT)) && r.is(i + 1, K::VALUE) {
            edits.push(r.splice(i + 1, i + 2, vec![Piece::Text("\"value\"".into())]));
        }
        // (`top` as a name, not SQL Server's TOP n)
        if r.named(i, "top") {
            let after_select = i > 0 && matches!(r.token(i - 1), Token::Word(p) if p.quote_style.is_none() && matches!(p.keyword, K::SELECT | K::DISTINCT | K::ALL | K::UPDATE | K::DELETE | K::INSERT));
            let call = matches!((r.token(i + 1), r.token(i + 2)), (Token::LParen, Token::RParen)); // (`SELECT top()`, a function's)
            if call || !(after_select && matches!(r.token(i + 1), Token::Number(..) | Token::LParen)) {
                edits.push(r.splice(i, i + 1, vec![Piece::Text("\"top\"".into())]));
            }
        }
    }
    // (a statement generic reads as its tokens stand is generic's, though another statement of the text came here: it
    // reads `top` as a name in most places (`FROM top`, `AS top`), `(…) filter (b)` as an alias and `(10 % 3)` as a
    // remainder)
    if !edits.is_empty() && r.generic_reads() {
        return None;
    }
    spliced(d, p, edits)
}

/// A word as SQL reads a name: in lower case unless quoted.
fn name_read(t: &Token) -> Option<String> {
    match t {
        Token::Word(w) if w.quote_style.is_some() => Some(w.value.clone()),
        Token::Word(w) => Some(w.value.to_lowercase()),
        _ => None,
    }
}

/// `INSERT INTO t AS x …`, its table's name from the token `from` on: the alias left out, and each `x.c` of its ON CONFLICT and
/// RETURNING written `t.c`, as the row is called there with no alias. No edit, so the syntax error it was, where that could
/// mean another row: an alias `excluded`, or a subquery there that has an `x` or a `t` of its own.
fn insert_alias(r: &Rest, from: usize) -> Vec<Splice> {
    use Keyword as K;
    let mut table = from + r.is(from, K::TABLE) as usize;
    while matches!(r.token(table + 1), Token::Period) {
        table += 2;
    }
    let taken = [K::SELECT, K::WITH, K::VALUES, K::TABLE, K::DEFAULT].iter().any(|&k| r.is(table + 2, k)); // (`INSERT INTO t AS SELECT …`: no alias)
    let (Some(t), true, false, Some(x)) = (name_read(r.token(table)), r.is(table + 1, K::AS), taken, name_read(r.token(table + 2)).filter(|x| x != "excluded")) else { return vec![] };
    let mut edits = vec![r.splice(table + 1, table + 3, vec![])];
    let Some(after) = r.level(table + 3).find(|&k| r.is(k, K::RETURNING) || (r.is(k, K::ON) && r.is(k + 1, K::CONFLICT))) else { return edits };
    let subquery = (after..r.len()).any(|k| r.is(k, K::SELECT));
    for k in after..r.len() {
        let Some(word) = name_read(r.token(k)) else { continue };
        let qualifies = matches!(r.token(k + 1), Token::Period) && !matches!(r.token(k - 1), Token::Period);
        if subquery && (word == t || (word == x && !qualifies)) {
            return vec![];
        }
        if word == x && qualifies {
            edits.push(r.splice(k, k + 1, vec![Piece::Same(table, table + 1)]));
        }
    }
    edits
}

/// A `MERGE`'s clauses that do nothing, written with the clauses that do something: the parser takes UPDATE, DELETE and INSERT
/// alone. `WHEN MATCHED AND p THEN DO NOTHING` keeps the rows of `p` from each clause of its kind after it, so it goes, and
/// each of those is asked `AND p IS NOT TRUE` first. A MERGE left with no clause changes no row: one that never holds stands
/// in for it. After a clause that does nothing on every row of its kind, another of that kind could never run: both databases
/// refuse it (42601), and so does the parser, for the statement stays as it is.
fn nothing_done(r: &Rest) -> Vec<Splice> {
    use Keyword as K;
    struct When {
        from: usize,
        kind: usize, // (where its kind's words end: `[NOT] MATCHED [BY SOURCE | TARGET]`)
        of: &'static str,
        when: Option<(usize, usize)>,
        then: usize,
    }
    let Some(merge) = r.level(0).find(|&i| r.is(i, K::MERGE)) else { return vec![] };
    let mut whens: Vec<When> = Vec::new();
    let mut cases = 0usize; // (a CASE's own WHEN and THEN aren't the statement's)
    for i in r.level(merge) {
        if r.is(i, K::CASE) {
            cases += 1;
        } else if r.is(i, K::END) {
            cases = cases.saturating_sub(1);
        } else if cases == 0 && r.is(i, K::WHEN) {
            let not = r.is(i + 1, K::NOT);
            let matched = i + 1 + not as usize;
            let by = r.is(matched + 1, K::BY);
            let of = if !not { "matched" } else if by && r.is(matched + 2, K::SOURCE) { "by source" } else { "not matched" };
            whens.push(When { from: i, kind: if by { matched + 3 } else { matched + 1 }, of, when: None, then: 0 });
        } else if let (0, true, Some(w)) = (cases, r.is(i, K::THEN), whens.last_mut().filter(|w| w.then == 0)) {
            w.then = i;
            w.when = r.is(w.kind, K::AND).then_some((w.kind + 1, i));
        }
    }
    let idle = |w: &When| r.is(w.then + 1, K::DO) && r.is(w.then + 2, K::NOTHING);
    if !whens.iter().any(idle) {
        return vec![];
    }
    let mut edits = Vec::new();
    for (n, w) in whens.iter().enumerate() {
        let before: Vec<&When> = whens[..n].iter().filter(|b| b.of == w.of && idle(b)).collect();
        if before.iter().any(|b| b.when.is_none()) {
            return vec![];
        }
        if idle(w) {
            edits.push(r.splice(w.from, w.then + 3, vec![]));
            continue;
        }
        let mut asked = Vec::new();
        for (from, to) in before.iter().filter_map(|b| b.when) {
            asked.extend([Piece::Text("AND (".into()), Piece::Same(from, to), Piece::Text(") IS NOT TRUE".into())]);
        }
        if let (false, Some((from, to))) = (asked.is_empty(), w.when) {
            // (its own condition in parentheses: it may hold an OR)
            asked.extend([Piece::Text("AND (".into()), Piece::Same(from, to), Piece::Text(")".into())]);
            edits.push(r.splice(w.kind, w.then, asked));
        } else if !asked.is_empty() {
            edits.push(r.splice(w.kind, w.kind, asked));
        }
    }
    if whens.iter().all(idle) {
        let last = whens.len() - 1;
        edits[last] = r.splice(whens[last].from, whens[last].then + 3, vec![Piece::Text("WHEN MATCHED AND false THEN DELETE".into())]);
    }
    edits
}

/// Postgres's weaker row locks, `FOR NO KEY UPDATE` and `FOR KEY SHARE`, read as the `FOR UPDATE` and `FOR SHARE` generic
/// reads: they take the same locks here (ADR-067 §3). And a lock clause before the LIMIT, OFFSET or FETCH, which Postgres
/// takes in either order (`FOR UPDATE SKIP LOCKED LIMIT 1`, as many a job queue has it), read after it, as generic does. And
/// `OF a, b`, a clause for each, as generic takes one name. A statement hook (`friendly.locks`).
fn lock_words(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let (mut edits, mut i) = (Vec::new(), 0);
    while i < r.len() {
        // (the lock clauses that stand here in a row, as generic reads them)
        let (mut at, mut locks, mut said) = (i, vec![], false);
        while let Some(LockWords { kind, names, tail, end }) = lock_clause(&r, at) {
            match names.as_slice() {
                [] | [_] => locks.extend([Piece::Same(at, at + 1), Piece::Same(kind, end)]),
                names => names.iter().for_each(|&(from, to)| locks.extend([Piece::Same(at, at + 1), Piece::Same(kind, kind + 2), Piece::Same(from, to), Piece::Same(tail, end)])),
            }
            said |= kind > at + 1 || names.len() > 1;
            at = end;
        }
        if !locks.is_empty() {
            let page = [Keyword::LIMIT, Keyword::OFFSET, Keyword::FETCH].iter().any(|&k| r.is(at, k));
            // (up to the INSERT's own clauses, where the query is one's)
            let after = |k: usize| r.is(k, Keyword::RETURNING) || r.is(k, Keyword::ON) && r.is(k + 1, Keyword::CONFLICT);
            let end = if page { r.level(at).find(|&k| after(k)).unwrap_or_else(|| r.level_end(at)) } else { at };
            if page {
                locks.insert(0, Piece::Same(at, end));
            }
            if page || said {
                edits.push(r.splice(i, end, locks));
            }
            at = end;
        }
        i = at.max(i + 1);
    }
    spliced(d, p, edits)
}

/// A lock clause's places: its UPDATE or SHARE, its `OF`'s names, the words after them (NOWAIT, SKIP LOCKED) and its end.
struct LockWords {
    kind: usize,
    names: Vec<(usize, usize)>,
    tail: usize,
    end: usize,
}

/// The lock clause at `at`: `FOR [NO KEY] UPDATE | [KEY] SHARE [OF t, …] [NOWAIT | SKIP LOCKED]`.
fn lock_clause(r: &Rest, at: usize) -> Option<LockWords> {
    let kind = match r.is(at, Keyword::FOR) {
        true if r.is(at + 1, Keyword::UPDATE) || r.is(at + 1, Keyword::SHARE) => at + 1,
        true if r.named(at + 1, "key") && r.is(at + 2, Keyword::SHARE) => at + 2,
        true if r.named(at + 1, "no") && r.named(at + 2, "key") && r.is(at + 3, Keyword::UPDATE) => at + 3,
        _ => return None,
    };
    let (mut tail, mut names) = (kind + 1, vec![]);
    while r.is(tail, Keyword::OF) && names.is_empty() || !names.is_empty() && matches!(r.token(tail), Token::Comma) {
        let from = tail + 1;
        tail = from + 1;
        while matches!(r.token(tail), Token::Period) {
            tail += 2;
        }
        names.push((from, tail));
    }
    let end = match r.is(tail, Keyword::SKIP) && r.is(tail + 1, Keyword::LOCKED) {
        true => tail + 2,
        false => tail + usize::from(r.is(tail, Keyword::NOWAIT)),
    };
    Some(LockWords { kind, names, tail, end })
}

/// DuckDB's FROM first with no SELECT and a clause of a select after its FROM list (`FROM t WHERE …`, GROUP BY, HAVING,
/// QUALIFY, WINDOW), read as `SELECT * FROM t WHERE …`: at the statement's start, after `(` (a subquery's, a CTE's) and
/// after AS (a view's, a table's query). generic reads one with no such clause (`FROM t`, `FROM t ORDER BY x`), as a
/// FROM first with no SELECT, which `expander::select_star` makes `SELECT *`. A statement hook (`friendly.from_first`).
fn from_first(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    const ENDS: [Keyword; 8] = [Keyword::SELECT, Keyword::UNION, Keyword::EXCEPT, Keyword::INTERSECT, Keyword::ORDER, Keyword::LIMIT, Keyword::OFFSET, Keyword::FETCH];
    const CLAUSES: [Keyword; 5] = [Keyword::WHERE, Keyword::GROUP, Keyword::HAVING, Keyword::QUALIFY, Keyword::WINDOW];
    let r = Rest::of(p);
    let mut edits = Vec::new();
    for i in (0..r.len()).filter(|&i| r.is(i, Keyword::FROM) && (i == 0 || matches!(r.token(i - 1), Token::LParen) || r.is(i - 1, Keyword::AS))) {
        // (up to its parentheses' close: it has its SELECT, or ends with no clause, or has a clause a select has)
        if let Some(k) = r.level(i + 1).find(|&k| ENDS.iter().chain(&CLAUSES).any(|&e| r.is(k, e))) {
            if CLAUSES.iter().any(|&c| r.is(k, c)) {
                edits.push(r.splice(i, i, vec![Piece::Text("SELECT *".into())]));
            }
        }
    }
    spliced(d, p, edits)
}

/// A call whose window frame ends in `EXCLUDE CURRENT ROW | GROUP | TIES | NO OTHERS` (SQL's, as Postgres and DuckDB
/// read it), read by the fallback dialect: the call is parsed as GenericDialect reads it without those words, and its
/// first argument marked `pondra_excluding(x, 'current row')`, which `window_exclude::Excluded` makes the call over its
/// frame less those rows (`count(*)` marks a 1; a call with no argument, `rank()`, reads no frame, so there is nothing to
/// mark; NO OTHERS is the frame as written). None when the expression isn't such a call. (A WINDOW clause's frame with
/// EXCLUDE isn't read: write it in the call's OVER.)
fn excluded_frame(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let (end, cut, mode) = frame_excluded(p)?;
    let mut tokens: Vec<TokenWithSpan> = (0..=end).filter(|n| !cut.contains(n)).map(|n| p.peek_nth_token_ref(n).clone()).collect();
    tokens.push(TokenWithSpan::wrap(Token::EOF));
    let generic = GenericDialect {};
    let mut call = Parser::new(&generic).with_tokens_with_locations(tokens);
    let read = match call.parse_expr() {
        Ok(e) if call.peek_token_ref().token == Token::EOF => e,
        Ok(_) => return None,
        Err(e) => return Some(Err(e)),
    };
    (0..=end).for_each(|_| drop(p.next_token()));
    Some(match (read, mode) {
        (Expr::Function(f), Some(mode)) => excluding(f, mode).map(Expr::Function),
        (read, _) => Ok(read),
    })
}

/// Where a call `name(…) [FILTER (…)] [IGNORE | RESPECT NULLS] OVER (… frame EXCLUDE …)` starting at the parser's next
/// token ends, the tokens of its EXCLUDE, and the rows it leaves out (None for NO OTHERS); None when it isn't one.
fn frame_excluded(p: &Parser) -> Option<(usize, std::ops::RangeInclusive<usize>, Option<&'static str>)> {
    let tok = |n: usize| &p.peek_nth_token_ref(n).token;
    let is = |n: usize, w: &str| matches!(tok(n), Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let closing = |open: usize| {
        let (mut depth, mut k) = (0usize, open);
        loop {
            match tok(k) {
                Token::LParen => depth += 1,
                Token::RParen if depth <= 1 => return Some(k),
                Token::RParen => depth -= 1,
                Token::EOF => return None,
                _ => {}
            }
            k += 1;
        }
    };
    if !matches!(tok(0), Token::Word(_)) || !matches!(tok(1), Token::LParen | Token::Period) {
        return None; // (nearly every expression: no call)
    }
    let mut n = 0;
    while matches!(tok(n + 1), Token::Period) && matches!(tok(n + 2), Token::Word(_)) {
        n += 2;
    }
    if tok(n + 1) != &Token::LParen {
        return None;
    }
    n = closing(n + 1)? + 1;
    if is(n, "filter") && tok(n + 1) == &Token::LParen {
        n = closing(n + 1)? + 1;
    }
    if (is(n, "ignore") || is(n, "respect")) && is(n + 1, "nulls") {
        n += 2;
    }
    if !is(n, "over") || tok(n + 1) != &Token::LParen {
        return None;
    }
    let (open, end) = (n + 1, closing(n + 1)?);
    let mut depth = 0i32;
    for k in open + 1..end {
        match tok(k) {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            // (after a frame's end, at the window's own depth)
            _ if depth == 0 && is(k, "exclude") && (is(k - 1, "row") || is(k - 1, "preceding") || is(k - 1, "following")) => {
                let (last, mode) = if is(k + 1, "current") && is(k + 2, "row") {
                    (k + 2, Some("current row"))
                } else if is(k + 1, "group") || is(k + 1, "ties") {
                    (k + 1, Some(if is(k + 1, "group") { "group" } else { "ties" }))
                } else if is(k + 1, "no") && is(k + 2, "others") {
                    (k + 2, None)
                } else {
                    return None;
                };
                return Some((end, k..=last, mode));
            }
            _ => {}
        }
    }
    None
}

/// `f` with its first argument marked `pondra_excluding(x, 'mode')` (a `*` as 1). A call with no argument is left as it
/// is; one whose first argument is named is refused, never run without its EXCLUDE.
fn excluding(mut f: Function, mode: &str) -> Result<Function, ParserError> {
    let FunctionArguments::List(list) = &mut f.args else { return Ok(f) };
    let Some(first) = list.args.first_mut() else { return Ok(f) };
    let x = match first {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => std::mem::replace(x, Expr::value(Value::Null)),
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => number(1),
        _ => return Err(ParserError::ParserError(format!("EXCLUDE {}: {}'s first argument is named; write it as the first one, unnamed", mode.to_uppercase(), f.name))),
    };
    let mark = crate::text::function("pondra_excluding", vec![x, Expr::value(Value::SingleQuotedString(mode.into()))]);
    *first = FunctionArg::Unnamed(FunctionArgExpr::Expr(mark));
    Ok(f)
}

/// What `respelled` writes before the regular expression that stands for the pattern of `t.* LIKE 'p'` and of `t.* NOT LIKE 'p'`,
/// in the one pattern a star's tree holds, its ILIKE's (`star_pattern`).
const STAR_PATTERNS: [&str; 2] = ["pondra_like:", "pondra_unlike:"];

/// The names a star's ILIKE takes: its pattern, and whether a name is to match it.
fn star_pattern(p: &str) -> Result<(Regex, bool)> {
    let (re, like) = match STAR_PATTERNS.map(|m| p.strip_prefix(m)) {
        [Some(re), _] => (re.to_string(), true),
        [_, Some(re)] => (re.to_string(), false),
        _ => (like_regex(p, true, None)?, true),
    };
    let read = Regex::new(&re).map_err(|e| crate::codes::coded("2201B", format!("*: its pattern is no regular expression ({})", e.to_string().lines().last().unwrap_or_default().trim())))?;
    Ok((read, like))
}

/// A LIKE pattern as an anchored regular expression: `%` any run, `_` one character, the `escape` making the next character
/// itself (Postgres's backslash unless ESCAPE gives another, `None` for DuckDB's star, which has none), the rest as written;
/// `ilike` without case. The one LIKE reader of the star and the lambda (12-07 audit M6). A pattern ending in its escape is
/// refused (22025), as Postgres refuses it.
fn like_regex(p: &str, ilike: bool, escape: Option<char>) -> Result<String> {
    let (mut body, mut chars) = (String::new(), p.chars());
    while let Some(c) = chars.next() {
        match c {
            c if Some(c) == escape => match chars.next() {
                Some(next) => body.push_str(&regex::escape(&next.to_string())),
                None => bail!(crate::codes::coded("22025", format!("LIKE pattern must not end with escape character: {}", quote(p)))),
            },
            '%' => body.push_str(".*"),
            '_' => body.push('.'),
            c => body.push_str(&regex::escape(&c.to_string())),
        }
    }
    Ok(format!("{}^(?s:{body})$", if ilike { "(?i)" } else { "" }))
}

/// A LIKE's or a SIMILAR TO's ESCAPE in a lambda: Postgres's backslash when none is given, none for `''`, else its one
/// character (22019 for a longer one, as Postgres says).
fn escape_of(e: &Option<ValueWithSpan>) -> Result<Option<char>> {
    let Some(v) = e else { return Ok(Some('\\')) };
    let Value::SingleQuotedString(s) = &v.value else { bail!(crate::codes::coded("22019", format!("invalid escape string: {v}"))) };
    let mut cs = s.chars();
    match (cs.next(), cs.next()) {
        (None, _) => Ok(None),
        (Some(c), None) => Ok(Some(c)),
        _ => bail!(crate::codes::coded("22019", format!("invalid escape string: {}", quote(s)))),
    }
}

// ---------------------------------------------------------------- the tree

#[derive(Default)]
struct Friendly {
    asks: Asks,
    orders: Vec<Option<usize>>,
    selects: Vec<Option<Vec<Column>>>,
    names: Vec<Vec<Option<String>>>,
    /// Each enclosing select's FROM tables and subqueries (a join's too), as text, and whether each is LATERAL (parallel to `selects`).
    froms: Vec<Vec<(String, bool)>>,
    /// The enclosing FROM items' columns that a select's later alias must lose to (parallel to `selects`).
    outer: Vec<Vec<Column>>,
    /// The fields of each `(e).*` in a select's list, in the list's order (parallel to `selects`).
    starred: Vec<Vec<Vec<Column>>>,
    /// Each relation's own columns where a select's FROM joins by names and a `t.*` of it says more (`apart`; parallel to `selects`).
    apart: Vec<Vec<Column>>,
    /// Whether what is visited is a MATCH_RECOGNIZE's (`NAVIGATIONS`).
    matching: bool,
    /// Whether two columns named alike in one list are left to the planner (`named_apart`).
    left_alike: bool,
}

/// MATCH_RECOGNIZE's own calls, which its clause reads its match with: no other database's names for a function there. (Only
/// an EMIT FINAL view still holds a clause here, whose matches are worked out as they end; any other is SQL by now.)
const NAVIGATIONS: [&str; 6] = ["first", "last", "prev", "next", "classifier", "match_number"];

/// The front's tree pass (`front::Trees`): DuckDB's and Snowflake's forms (`rewrite`), last.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "friendly.rewrite", order: 60, looks: &["friendly.forms", "friendly.marked", "friendly.aliases", "friendly.methods"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    // (two columns named alike with no AS, `SELECT 1 a, 2 a`, are no look's: the planner refuses them, and `named_apart` names them)
    let alike = facts.expands() || wants_aliases(crate::text::shape(facts.sql).as_str());
    Box::pin(rewrite(front, stmts, Friendly { left_alike: !alike, ..Friendly::default() }))
}

/// `stmts` with every friendly form in them rewritten, asking the host what they need to know;
/// whether any was.
async fn rewrite<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement], mut with: Friendly) -> Result<bool> {
    let before = stmts.to_vec();
    for s in stmts.iter_mut() {
        default_values(host, s).await?;
    }
    methods(host, stmts).await?;
    // (dbt's `AS (SELECT …)`: a materialized view's query is read as `first_table` reads it, a SELECT
    // of its own; done here, not in the visitor, which doesn't reach a view's query)
    for s in stmts.iter_mut() {
        if let Statement::CreateView(CreateView { materialized: true, query, .. }) = s {
            unparen(query);
        }
        names_twice(s)?; // (a name given twice: refused where it is read, before `distinct_aliases` names the later one)
        unalias(s)?; // (`DELETE FROM t AS d`: `d.col` is `t.col` in the rows' query, which names the table)
        if let Statement::Query(q) = s {
            // (a WITH's writes and the one after it, each run as its own statement: `with_writes`)
            let ctes = q.with.iter_mut().flat_map(|w| &mut w.cte_tables).map(|c| &mut c.query.body);
            for body in ctes.chain([&mut q.body]) {
                if let SetExpr::Update(s) | SetExpr::Delete(s) = body.as_mut() {
                    unalias(s)?;
                }
            }
        }
        series_names(s);
    }
    // (a stored view keeps its text: it is expanded as it is read, as its functions are)
    crate::asks::walk(host, stmts, &mut with).await?;
    Ok(before != stmts)
}

/// Postgres's and DuckDB's name for the column of `generate_series(…)`, and DuckDB's for `range(…)`, in a FROM: the
/// function's name, or the table's alias when it has one and no column list (`FROM generate_series(1, 3) AS bid` is a
/// column `bid`), where DataFusion names it `value`. A statement that reads a `value` anywhere keeps DataFusion's name,
/// so a query written for it (`range(1, 40000) a … a.value`) answers as it did (scales1201/D1, and L3's ask).
fn series_names(s: &mut Statement) {
    let mut reads_value = false;
    let _ = crate::walk::visit_expressions(s, |e| {
        reads_value |= match e {
            Expr::Identifier(i) => i.value.eq_ignore_ascii_case("value"),
            Expr::CompoundIdentifier(p) => p.last().is_some_and(|i| i.value.eq_ignore_ascii_case("value")),
            _ => false,
        };
        ControlFlow::<()>::Continue(())
    });
    if reads_value {
        return;
    }
    struct Named;
    impl VisitorMut for Named {
        type Break = ();
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, args: Some(_), alias, .. } = t {
                let called = match name.0.as_slice() {
                    [p] => p.as_ident().filter(|i| i.quote_style.is_none()).map(|i| i.value.to_lowercase()),
                    _ => None,
                };
                if let Some(f @ ("generate_series" | "range")) = called.as_deref() {
                    match alias {
                        Some(a) if a.columns.is_empty() => a.columns = vec![TableAliasColumnDef { name: a.name.clone(), data_type: None }],
                        Some(_) => {}
                        None => *alias = Some(TableAlias { explicit: true, name: Ident::with_quote('"', f), columns: vec![TableAliasColumnDef { name: Ident::with_quote('"', f), data_type: None }], at: None }),
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let _ = crate::walk::visit_mut(s, &mut Named);
}

impl crate::asks::Asking for Friendly {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Friendly {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.enter(q);
        // ORDER BY ALL over `*`: how many columns the answer has
        let n = match all_of(q) == Some(true) {
            true => {
                let probe = self.asks.over(format!("SELECT * FROM ({}) AS __all LIMIT 0", crate::text::print(&*q.body)));
                self.asks.ask(|| Ask::Columns(probe)).map(|c| c.len())
            }
            false => None,
        };
        self.orders.push(n);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        let n = self.orders.pop().flatten();
        if self.asks.collecting() {
            return ControlFlow::Continue(());
        }
        or_break(top(q).and_then(|_| fetch(q)).and_then(|_| order_by_all(q, n)).and_then(|_| order_positions(q)).and_then(|_| distinct_order(q)).and_then(|_| kept_share(q)))
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        if let Err(e) = select_forms(s) {
            return ControlFlow::Break(e);
        }
        // (DuckDB's `SEMI JOIN` and `ANTI JOIN`: Spark's `LEFT SEMI` and `LEFT ANTI`, which the planner has: the left side's
        // rows with a match, or with none (a NULL key matching nothing, as NOT EXISTS has it))
        for j in s.from.iter_mut().flat_map(|t| t.joins.iter_mut()) {
            match &j.join_operator {
                JoinOperator::Semi(c) => j.join_operator = JoinOperator::LeftSemi(c.clone()),
                JoinOperator::Anti(c) => j.join_operator = JoinOperator::LeftAnti(c.clone()),
                _ => {}
            }
        }
        // (DuckDB's `alias(x) AS name`, the whole of a select's item, is the name it is given; inside another call, x's own)
        for item in s.projection.iter_mut() {
            if let SelectItem::ExprWithAlias { expr: e @ Expr::Function(_), alias } = item {
                if matches!(&*e, Expr::Function(f) if function_name(f) == "alias" && args(f).len() == 1 && f.over.is_none()) {
                    *e = Expr::value(Value::SingleQuotedString(alias.value.clone()));
                }
            }
        }
        self.names.push(s.projection.iter().map(|i| match i {
            SelectItem::UnnamedExpr(e) => Some(e.to_string()),
            _ => None,
        }).collect());
        let typed = renames(s) || has_columns(s) || !struct_stars(s).is_empty() || value_stars(s).next().is_some() || positional(s) || crate::meant::behind_a_star(s);
        let helped = replaces(s) || s.projection.iter().any(|i| unnested(i).is_some());
        let needed = typed || !aliases(s).is_empty() || later_aliases(s);
        let wanted = needed || helped;
        let from = s.from.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
        // (each table or subquery of the FROM, a join's too, and whether it is LATERAL: what a select inside one can read, `scope_items`)
        let items: Vec<(String, bool)> = s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).map(|r| (crate::text::print(r), matches!(r, TableFactor::Derived { lateral: true, .. }))).collect();
        let cols = match wanted && !from.is_empty() {
            true => {
                // (an alias's reader asks no more than whether a column has its name)
                let names = (!typed && !helped).then(|| self.asks.names(&s.from, false)).flatten();
                let ask = names.unwrap_or_else(|| {
                    let probe = self.asks.over(format!("SELECT * FROM {from} LIMIT 0"));
                    if needed { Ask::Columns(probe) } else { Ask::Maybe(probe) }
                });
                self.asks.ask(|| ask).or_else(|| (!self.asks.collecting()).then(Vec::new))
            }
            false => wanted.then(Vec::new),
        };
        let apart = wanted.then(|| both_sides(s)).flatten().map(|from| {
            let probe = self.asks.over(format!("SELECT * FROM {from} LIMIT 0"));
            self.asks.ask(|| Ask::Maybe(probe)).unwrap_or_default()
        });
        self.apart.push(apart.unwrap_or_default());
        // (a later alias here may name a column an enclosing select's FROM has, which then wins: the FROM items that select's
        // columns come from are probed here, whether or not it probed them itself, since its FROM may hold this select: `scope_items`)
        let outer = match later_aliases(s) {
            true => {
                let inner = crate::text::print(&*s); // (as `items` prints each FROM item: `scope_items` finds them in it)
                let probes: Vec<String> = self.froms.iter().map(|f| scope_items(f, &inner)).filter(|i| !i.is_empty()).map(|i| format!("SELECT * FROM {} LIMIT 0", i.join(", "))).collect();
                let mut outer = Vec::new();
                for probe in probes {
                    let probe = self.asks.over(probe);
                    outer.extend(self.asks.ask(|| Ask::Columns(probe)).unwrap_or_default());
                }
                outer
            }
            false => Vec::new(),
        };
        let of = if from.is_empty() { from.clone() } else { format!(" FROM {from}") };
        let starred = value_stars(s).map(|e| {
            let probe = self.asks.over(format!("SELECT * FROM (SELECT {} AS s{of}) AS q LIMIT 0", crate::text::print(e)));
            self.asks.ask(|| Ask::Columns(probe)).unwrap_or_default()
        }).collect();
        self.starred.push(starred);
        self.selects.push(cols);
        self.froms.push(items);
        self.outer.push(outer);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        let (cols, names) = (self.selects.pop().flatten(), self.names.pop().unwrap_or_default());
        let outer = self.outer.pop().unwrap_or_default();
        let starred = self.starred.pop().unwrap_or_default();
        let apart = self.apart.pop().unwrap_or_default();
        self.froms.pop();
        if self.asks.collecting() {
            return ControlFlow::Continue(());
        }
        // a column of the answer keeps the name it was written as
        for (item, was) in s.projection.iter_mut().zip(names) {
            if let (SelectItem::UnnamedExpr(e), Some(was)) = (&*item, was) {
                if e.to_string() != was {
                    *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', was) };
                }
            }
        }
        or_break((|| {
            value_fields(s, starred, cols.as_deref().unwrap_or_default())?;
            if let Some(cols) = cols {
                let scope: Vec<Column> = cols.iter().chain(&outer).cloned().collect(); // (what a later alias may not hide: the FROM's, and the outer's)
                let items = item_names(s);
                lateral(s, &scope, &items);
                with_aliases(s, &cols, &items)?;
                positions(s, &cols)?;
                expand_columns(s, &cols)?;
                star_fields(s, &cols)?;
                rename(s, &cols, &apart)?;
            }
            if !self.left_alike {
                distinct_aliases(s);
            }
            sample(s)
        })())
    }

    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        self.matching |= matches!(t, TableFactor::MatchRecognize { .. });
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        self.matching &= !matches!(t, TableFactor::MatchRecognize { .. });
        match t {
            TableFactor::Pivot { value_source, value_column, table, .. } => {
                let dynamic = match value_source {
                    PivotValueSource::List(_) => None,
                    PivotValueSource::Any(order) => {
                        let col = value_column.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
                        let order = match order.is_empty() {
                            true => "1".to_string(),
                            false => order.iter().map(crate::text::print).collect::<Vec<_>>().join(", "),
                        };
                        Some(self.asks.over(format!("SELECT DISTINCT {col} FROM {} ORDER BY {order}", crate::text::print(&**table))))
                    }
                    PivotValueSource::Subquery(q) => Some(self.asks.over(crate::text::print(&**q))),
                };
                let values = match dynamic {
                    Some(q) => self.asks.ask(|| Ask::Values(q)),
                    None => None,
                };
                if self.asks.collecting() {
                    return ControlFlow::Continue(());
                }
                or_break(pivot(t, values).map(|p| *t = p))
            }
            TableFactor::Unpivot { columns, table, .. } => {
                let probe = columns.iter().any(|c| columns_call(&c.expr).is_some()).then(|| self.asks.over(format!("SELECT * FROM {} LIMIT 0", crate::text::print(&**table))));
                let cols = probe.and_then(|p| self.asks.ask(|| Ask::Columns(p)));
                if self.asks.collecting() {
                    return ControlFlow::Continue(());
                }
                or_break(unpivot(t, cols).map(|u| *t = u))
            }
            TableFactor::Table { sample: Some(_), .. } | TableFactor::Derived { lateral: false, sample: Some(_), .. } if !self.asks.collecting() => or_break(table_sample(t)),
            _ => ControlFlow::Continue(()),
        }
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if self.asks.collecting() || self.matching && matches!(e, Expr::Function(f) if NAVIGATIONS.contains(&function_name(f).as_str())) {
            return ControlFlow::Continue(());
        }
        or_break(expression(e))
    }

    fn post_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<anyhow::Error> {
        if self.asks.collecting() {
            return ControlFlow::Continue(());
        }
        if let Err(e) = no_positional_join_in_writes(s) {
            return ControlFlow::Break(e);
        }
        arrays(s); // (after the select's COLUMNS are expanded: `COLUMNS([…])` reads its list as written)
        // (a share of the rows is a query's: a DELETE's or an UPDATE's LIMIT, MySQL's, takes a number of rows)
        if let Statement::Delete(Delete { limit: Some(Expr::Function(f)), .. }) | Statement::Update(Update { limit: Some(Expr::Function(f)), .. }) = &*s {
            if function_name(f) == "pondra_limit_percent" {
                let share = args(f).first().map(|a| a.to_string()).unwrap_or_default();
                return ControlFlow::Break(crate::codes::coded("0A000", format!("LIMIT {share}%: a share of the rows is a query's; a DELETE's or an UPDATE's LIMIT takes a number of rows; write LIMIT n")));
            }
        }
        match s {
            Statement::CreateTable(c) => {
                for col in c.columns.iter_mut() {
                    // (a JSON column keeps its type: `pg_casts::rewrite` holds it as text, checked)
                    if let Err(e) = spell_column(&mut col.data_type) {
                        return ControlFlow::Break(e);
                    }
                }
            }
            Statement::AlterTable(a) => {
                for op in a.operations.iter_mut() {
                    let spelled = match op {
                        AlterTableOperation::AddColumn { column_def, .. } => spell_column(&mut column_def.data_type),
                        AlterTableOperation::AlterColumn { op: AlterColumnOperation::SetDataType { data_type, .. }, .. } => spell_column(data_type),
                        _ => Ok(()),
                    };
                    if let Err(e) = spelled {
                        return ControlFlow::Break(e);
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn or_break(r: Result<()>) -> ControlFlow<anyhow::Error> { r.map_or_else(ControlFlow::Break, ControlFlow::Continue) }

/// Two items of a SELECT list named alike where one of them is no bare column (`SELECT 1 AS a, 2 AS a`, `SELECT x, 1 AS x`):
/// Postgres and Spark answer both columns, where DataFusion refuses the list. The later one gets a name of its own, the
/// next free `a_1`, `a_2`…, as DataFusion names a second bare `x` itself. The Postgres port still sends Postgres's names,
/// read from the statement as written (`pg_names`); a reference to the name is refused (`names_twice`), as Postgres's is.
pub(crate) fn distinct_aliases(s: &mut Select) { apart(s, given_name) }

/// `distinct_aliases`, of the names `name` reads off the items.
fn apart(s: &mut Select, name: fn(&SelectItem) -> Option<(String, &Expr)>) {
    let bare = |i: &SelectItem| matches!(i, SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_)));
    let names: Vec<Option<(String, bool)>> = s.projection.iter().map(|i| name(i).map(|(name, _)| (name, !bare(i)))).collect();
    let mut taken: HashSet<String> = names.iter().flatten().map(|(n, _)| n.clone()).collect();
    let mut seen: HashMap<String, bool> = HashMap::new(); // (each name so far: whether one of its items is no bare column)
    for (item, name) in s.projection.iter_mut().zip(names) {
        let Some((name, aliased)) = name else { continue };
        let Some(before) = seen.get_mut(&name) else {
            seen.insert(name, aliased);
            continue;
        };
        *before |= aliased;
        if !*before {
            continue; // (two bare columns: DataFusion names the second)
        }
        let (SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr)) = item else { continue };
        let fresh = (1..).map(|k| format!("{name}_{k}")).find(|n| !taken.contains(n)).expect("a free name");
        taken.insert(fresh.clone());
        *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias: Ident::with_quote('"', fresh) };
    }
}

/// Each item of a SELECT list that is no column, after the first such, named by its own text (in quotes, `_1`, `_2`… where the
/// list has that name already): two calls of one function (`trim(both 'x' from s)` beside `btrim(s, 'x')`) plan to one name,
/// which the planner refuses. Only a statement the planner refused is changed (`named_apart`). `every`: the first too.
fn texts_apart(s: &mut Select, every: bool) {
    let mut taken: HashSet<String> = s.projection.iter().filter_map(|i| item_name(i).map(|(n, _)| n)).collect();
    let mut first = !every;
    for item in s.projection.iter_mut() {
        if item_name(item).is_some() {
            continue;
        }
        let SelectItem::UnnamedExpr(expr) = item else { continue };
        let text = crate::text::print(&*expr);
        if std::mem::replace(&mut first, false) {
            taken.insert(text); // (the first keeps the name the planner gives it, and no later one takes that text)
            continue;
        }
        let fresh = std::iter::once(text.clone()).chain((1..).map(|k| format!("{text}_{k}"))).find(|n| !taken.contains(n)).expect("a free name");
        taken.insert(fresh.clone());
        *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias: Ident::with_quote('"', fresh) };
    }
}

/// Every item that is no column of the later SELECTs of a set operation named (`texts_apart`). The planner gives one with no name
/// the name of the first SELECT's column in its place, which may be one the later list has already: `SELECT 1 AS a, 2 AS b UNION
/// ALL SELECT 5, a FROM t`. The names of a later SELECT are never seen.
fn later_named(body: &mut SetExpr, later: bool) {
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            later_named(left, later);
            later_named(right, true);
        }
        SetExpr::Select(s) if later => texts_apart(s, true),
        SetExpr::Query(q) => later_named(&mut q.body, later),
        _ => {}
    }
}

/// Did the planner refuse a statement (`said`) that `distinct_aliases` may have it take: one whose list names a column twice, a
/// name given with no AS among them (`SELECT 1 a, 2 a`), which `alias_twice` doesn't look for? Every statement would pay for it.
pub(crate) fn alike(said: &str) -> bool { said.contains("require unique expression names") || said.contains("which would be ambiguous") }

/// Each list of `stmt`, which the planner refused (`alike`), with its names apart (`item_name`'s, then `texts_apart`), a name read
/// that two items have refused first, as `rewrite` does it for those given with AS. Whether any was named again.
pub(crate) fn named_apart(stmt: &mut Statement) -> Result<bool> {
    struct Apart;
    impl VisitorMut for Apart {
        type Break = ();
        fn post_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
            apart(s, item_name);
            texts_apart(s, false);
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            later_named(&mut q.body, false);
            ControlFlow::Continue(())
        }
    }
    names_twice(stmt)?;
    let before = stmt.clone();
    let _ = crate::walk::visit_mut(stmt, &mut Apart);
    Ok(*stmt != before)
}

/// A name given twice in one SELECT list, as Postgres reads it (12-09 audit M6): each output name, a bare column's own or an
/// AS, is the column a reference to it reads, so a name two items have is refused where it is read, not read as the first
/// quietly (`distinct_aliases` names the later one only so the planner takes the list):
/// - a table's, a view's or a materialized view's columns made from the list (`CREATE TABLE … AS`, `CREATE VIEW`), `*` or `s.*`
///   included over a subquery or CTE that gives a name twice (`twice_seen`): 42701;
/// - a reference to it, alone or with the subquery's name, from the SELECT whose FROM has a subquery or a CTE that gives it
///   twice (`SELECT a FROM (SELECT 1 AS a, 2 AS a) s`), or a USING naming it: 42702;
/// - the query's own ORDER BY naming it where the two items are not one expression (`SELECT x, 1 AS x … ORDER BY x`): 42702.
/// A query's answer still has both columns; `*` over such a subquery reads both.
pub(crate) fn names_twice(stmt: &Statement) -> Result<()> {
    let made = match stmt {
        Statement::CreateTable(c) if c.columns.is_empty() => c.query.as_deref(),
        Statement::CreateView(v) if v.columns.is_empty() => Some(&*v.query),
        _ => None,
    };
    made.map_or(Ok(()), made_twice)?;
    let mut v = Twice { ctes: Vec::new() };
    match crate::walk::visit(stmt, &mut v) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// Refused (42701) where `q`, which a table's or a view's columns are made of, gives a name twice.
pub(crate) fn made_twice(q: &Query) -> Result<()> { twice_seen(q, &[]).first().map_or(Ok(()), |name| Err(given_twice(name))) }

pub(crate) fn given_twice(name: &str) -> anyhow::Error { crate::codes::coded("42701", format!("column \"{name}\" specified more than once")).into() }

/// The name a SELECT's item is written with: its AS, or a bare column's name (the last part); a quoted name as written, any
/// other in lower case.
fn given_name(i: &SelectItem) -> Option<(String, &Expr)> {
    match i {
        SelectItem::ExprWithAlias { alias, expr } => Some((ident(alias), expr)),
        SelectItem::UnnamedExpr(e @ Expr::Identifier(id)) => Some((ident(id), e)),
        SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(ids)) => ids.last().map(|id| (ident(id), e)),
        _ => None,
    }
}

/// A SELECT item's output name: the one it is written with (`given_name`), or a subquery's column's
/// (`sort_names::named_within`). None for any other item (`*`, an expression, which the planner names).
pub(crate) fn item_name(i: &SelectItem) -> Option<(String, &Expr)> {
    given_name(i).or_else(|| match i {
        SelectItem::UnnamedExpr(e) => crate::sort_names::named_within(e).map(|name| (name, e)),
        _ => None,
    })
}

/// The SELECT a query's columns are named by: its own, or a set operation's leftmost.
pub(crate) fn naming_select(q: &Query) -> Option<&Select> {
    let mut body = q.body.as_ref();
    loop {
        match body {
            SetExpr::Select(s) => return Some(s),
            SetExpr::Query(q) => body = q.body.as_ref(),
            SetExpr::SetOperation { left, .. } => body = left.as_ref(),
            _ => return None,
        }
    }
}

/// The output names a query's columns have twice (`item_name`), in the order they first come.
fn twice(q: &Query) -> Vec<String> {
    naming_select(q).map_or(vec![], twice_items)
}

/// The names a SELECT's named items give twice (`item_name`), in the order they first come.
fn twice_items(s: &Select) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (name, _) in s.projection.iter().filter_map(item_name) {
        if !seen.insert(name.clone()) && !out.contains(&name) {
            out.push(name);
        }
    }
    out
}

/// Refused (42701) where a planned query's outputs, which a table's or a view's columns are made of, give a name twice, as
/// Postgres refuses them. The tree shows most (`names_twice`), but a `*` over two tables that share a column only once they
/// are read: `CREATE TABLE x AS SELECT * FROM a JOIN b ON a.id = b.id` (12-11 audit L10).
pub(crate) fn planned_twice<'a>(names: impl IntoIterator<Item = &'a str>) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    match names.into_iter().find(|n| !seen.insert(*n)) {
        Some(name) => Err(given_twice(name)),
        None => Ok(()),
    }
}

/// The output names a query gives twice, seeing through `*` and `s.*` over a subquery or a CTE that gives a name twice.
/// `ctes` are the CTEs in scope, with the names each gives twice; the query's own are added to them.
fn twice_seen(q: &Query, ctes: &[(String, Vec<String>)]) -> Vec<String> {
    let mut ctes = ctes.to_vec();
    for c in q.with.iter().flat_map(|w| &w.cte_tables) {
        // (a CTE with a column list is renamed, so it gives nothing; it still hides an outer CTE of the same name)
        let names = if c.alias.columns.is_empty() { twice_seen(&c.query, &ctes) } else { Vec::new() };
        ctes.push((ident(&c.alias.name), names));
    }
    let Some(s) = naming_select(q) else { return vec![] };
    let mut out = twice_items(s);
    let star = |i: &SelectItem| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
    if !s.projection.iter().any(star) {
        return out;
    }
    let mut rels = Vec::new();
    for t in &s.from {
        relations_twice(&t.relation, &ctes, &mut rels);
        for j in &t.joins {
            relations_twice(&j.relation, &ctes, &mut rels);
        }
    }
    for item in &s.projection {
        let picked: Vec<&Vec<String>> = match item {
            SelectItem::Wildcard(_) => rels.iter().map(|(_, names)| names).collect(),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) => {
                let Some(qualifier) = n.0.last().and_then(|p| p.as_ident()).map(ident) else { continue };
                rels.iter().filter(|(by, _)| by.as_ref() == Some(&qualifier)).map(|(_, names)| names).collect()
            }
            _ => continue,
        };
        for name in picked.into_iter().flatten() {
            if !out.contains(name) {
                out.push(name.clone());
            }
        }
    }
    out
}

/// The names a FROM relation gives twice, with the name its references qualify it by (a subquery's alias, or a CTE's alias or
/// its own name), pushed to `out`; a nested join's relations are their own. Only a subquery or a CTE gives any.
fn relations_twice(r: &TableFactor, ctes: &[(String, Vec<String>)], out: &mut Vec<(Option<String>, Vec<String>)>) {
    let (by, names) = match r {
        TableFactor::Derived { subquery, alias, .. } if alias.as_ref().is_none_or(|a| a.columns.is_empty()) => {
            (alias.as_ref().map(|a| ident(&a.name)), twice_seen(subquery, ctes))
        }
        TableFactor::Table { name, alias, .. } if name.0.len() == 1 && alias.as_ref().is_none_or(|a| a.columns.is_empty()) => {
            let Some(called) = name.0[0].as_ident().map(ident) else { return };
            let Some(names) = ctes.iter().rev().find(|(c, _)| *c == called).map(|(_, n)| n.clone()) else { return };
            (Some(alias.as_ref().map_or(called, |a| ident(&a.name))), names)
        }
        TableFactor::NestedJoin { table_with_joins, .. } => {
            for inner in std::iter::once(&table_with_joins.relation).chain(table_with_joins.joins.iter().map(|j| &j.relation)) {
                relations_twice(inner, ctes, out);
            }
            return;
        }
        _ => return,
    };
    if !names.is_empty() {
        out.push((by, names));
    }
}

/// The walk `names_twice` makes: each query's CTEs that give a name twice, in scope for the SELECTs inside it.
struct Twice {
    ctes: Vec<Vec<(String, Vec<String>)>>,
}

impl Twice {
    /// The names an item of a FROM gives twice, by the name a reference qualifies them with: a subquery's alias, or a CTE's
    /// alias or its own name.
    fn given(&self, r: &TableFactor) -> Option<(Option<String>, Vec<String>)> {
        let (alias, names) = match r {
            TableFactor::Derived { subquery, alias, .. } if alias.as_ref().is_none_or(|a| a.columns.is_empty()) => (alias.as_ref().map(|a| ident(&a.name)), twice(subquery)),
            TableFactor::Table { name, alias, .. } if name.0.len() == 1 && alias.as_ref().is_none_or(|a| a.columns.is_empty()) => {
                let called = name.0[0].as_ident().map(ident)?;
                let names = self.ctes.iter().rev().flatten().find(|(c, _)| *c == called).map(|(_, n)| n.clone())?;
                (Some(alias.as_ref().map_or(called, |a| ident(&a.name))), names)
            }
            _ => return None,
        };
        (!names.is_empty()).then_some((alias, names))
    }
}

impl Visitor for Twice {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<anyhow::Error> {
        let ctes = q.with.iter().flat_map(|w| &w.cte_tables).filter(|c| c.alias.columns.is_empty()).map(|c| (ident(&c.alias.name), twice(&c.query)));
        self.ctes.push(ctes.filter(|(_, n)| !n.is_empty()).collect());
        // (ORDER BY a name two items have that are not one expression)
        if let (Some(s), Some(OrderBy { kind: OrderByKind::Expressions(by), .. })) = (naming_select(q), &q.order_by) {
            let items: Vec<(String, &Expr)> = s.projection.iter().filter_map(item_name).collect();
            for o in by {
                let Expr::Identifier(id) = &o.expr else { continue };
                let name = ident(id);
                let mut given = items.iter().filter(|(n, _)| *n == name).map(|(_, e)| *e);
                if let Some(first) = given.next() {
                    if given.any(|e| e != first) {
                        return ControlFlow::Break(crate::codes::coded("42702", format!("ORDER BY \"{name}\" is ambiguous")).into());
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<anyhow::Error> {
        self.ctes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<anyhow::Error> {
        let froms: Vec<_> = s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).filter_map(|r| self.given(r)).collect();
        if froms.is_empty() {
            return ControlFlow::Continue(());
        }
        let ambiguous = |name: &str| crate::codes::coded("42702", format!("column reference \"{name}\" is ambiguous"));
        // (a USING that names it, of the items its join joins)
        for t in &s.from {
            let mut left: Vec<String> = self.given(&t.relation).map(|(_, twice)| twice).unwrap_or_default();
            for j in &t.joins {
                let right = self.given(&j.relation).map(|(_, twice)| twice).unwrap_or_default();
                if let Some(JoinConstraint::Using(names)) = crate::pg_trace::constraint(&j.join_operator) {
                    for n in names.iter().filter_map(|n| n.0.last()?.as_ident().map(ident)) {
                        for (side, twice) in [("left", &left), ("right", &right)] {
                            if twice.contains(&n) {
                                return ControlFlow::Break(crate::using::given_twice(&n, side));
                            }
                        }
                    }
                }
                left.extend(right);
            }
        }
        // (a reference in this SELECT's own expressions, not in a query inside them, which has a FROM of its own)
        let mut reads = Reads { depth: 0, found: None, froms: &froms, params: Vec::new() };
        let mut exprs: Vec<&Expr> = s.projection.iter().filter_map(|i| match i {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
            _ => None,
        }).collect();
        exprs.extend(s.selection.iter().chain(&s.having).chain(&s.qualify));
        if let GroupByExpr::Expressions(by, _) = &s.group_by {
            exprs.extend(by);
        }
        for j in s.from.iter().flat_map(|t| &t.joins) {
            if let JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Left(JoinConstraint::On(e)) | JoinOperator::LeftOuter(JoinConstraint::On(e))
                | JoinOperator::Right(JoinConstraint::On(e)) | JoinOperator::RightOuter(JoinConstraint::On(e)) | JoinOperator::FullOuter(JoinConstraint::On(e)) = &j.join_operator {
                exprs.push(e);
            }
        }
        for e in exprs {
            let _ = crate::walk::visit(e, &mut reads);
            if let Some(name) = reads.found.take() {
                return ControlFlow::Break(ambiguous(&name).into());
            }
        }
        ControlFlow::Continue(())
    }
}

/// A SELECT's expressions read for a name its FROM's items give twice (`Twice::froms`): alone, or after that item's name.
struct Reads<'a> {
    depth: usize,
    found: Option<String>,
    froms: &'a [(Option<String>, Vec<String>)],
    /// The parameters of the lambdas the walk is inside (`x -> …`), which a name alone reads first.
    params: Vec<String>,
}

/// A lambda's parameters' names, in lower case.
pub(crate) fn lambda_params(l: &LambdaFunction) -> Vec<String> {
    let ps: Vec<&LambdaFunctionParameter> = match &l.params {
        OneOrManyWithParens::One(p) => vec![p],
        OneOrManyWithParens::Many(ps) => ps.iter().collect(),
    };
    ps.iter().map(|p| p.name.value.to_lowercase()).collect()
}

/// The names `node`'s expressions read alone or before a dot, in lower case, added to `names`.
pub(crate) fn names_read(node: &impl Visit, names: &mut HashSet<String>) {
    let _ = crate::walk::visit_expressions(node, |e| {
        if let Expr::Identifier(i) = e {
            names.insert(i.value.to_lowercase());
        } else if let Expr::CompoundIdentifier(ids) = e {
            names.extend(ids.first().map(|i| i.value.to_lowercase()));
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `node` with a name of its own for a lambda's parameter (`x_1`) before the names in `given` are put as their values, which read the
/// names in `read`: the values go in the lambda's body and still mean what they meant outside, so `x -> x + b` with a column `x`
/// for `b` is `x_1 -> x_1 + x`. A lambda that reads none of `given` keeps its text, which a GROUP BY may say again. One whose parameter
/// is itself in `given` is told apart where `all`: what puts the values there doesn't see that the lambda hides it.
pub(crate) fn lambdas_apart(node: &mut impl VisitMut, given: &HashSet<String>, read: &HashSet<String>, all: bool) {
    // (from the inside out: once the lambdas in a lambda have names of their own, each `x` left in it is its own)
    let _ = crate::walk::visit_expressions_mut(node, |e| {
        let Expr::Function(f) = e else { return ControlFlow::<()>::Continue(()) };
        let name = f.name.0.last().and_then(|p| p.as_ident()).map(ident).unwrap_or_default();
        let (takes, may) = (crate::grouping::LAMBDAS.contains(&name.as_str()), crate::grouping::OTHER_LAMBDAS.contains(&name.as_str()));
        let FunctionArguments::List(l) = &mut f.args else { return ControlFlow::Continue(()) };
        for (k, a) in l.args.iter_mut().enumerate().filter(|_| takes || may) {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a else { continue };
            let Some(Expr::Lambda(l)) = lambda(x).or_else(|| matches!(x, Expr::Lambda(_)).then(|| x.clone())) else { continue };
            let (mut params, mut body) = (lambda_params(&l), HashSet::new());
            names_read(&*l.body, &mut body);
            // (an arrow may be JSON's in a function of the user's, `apply('v', doc -> k)`, and in a call's first argument, which a dot
            // call's lambda is)
            let own = params.iter().any(|p| body.contains(p));
            if !own && (k == 0 || !takes && params.iter().any(|p| given.contains(p))) {
                continue;
            }
            let reads_one = body.iter().any(|n| given.contains(n) && !params.contains(n));
            params.retain(|p| reads_one && read.contains(p) || all && given.contains(p));
            if params.is_empty() {
                continue;
            }
            let mut used: HashSet<String> = given.union(read).cloned().collect();
            names_read(&*x, &mut used);
            let own: HashMap<String, String> = params.into_iter().filter_map(|p| {
                let name = (1..).map(|n| format!("{p}_{n}")).find(|n| !used.contains(n))?;
                used.insert(name.clone());
                Some((p, name))
            }).collect();
            let named = |i: &mut Ident| {
                if let Some(name) = own.get(&i.value.to_lowercase()) {
                    i.value.clone_from(name);
                }
            };
            // (one still written as JSON's arrow holds its parameters as expressions too)
            let _ = crate::walk::visit_expressions_mut(x, |e| {
                match e {
                    Expr::Identifier(i) => named(i),
                    Expr::CompoundIdentifier(ids) => ids.first_mut().into_iter().for_each(named),
                    Expr::Lambda(l) => match &mut l.params {
                        OneOrManyWithParens::One(p) => named(&mut p.name),
                        OneOrManyWithParens::Many(ps) => ps.iter_mut().for_each(|p| named(&mut p.name)),
                    },
                    _ => {}
                }
                ControlFlow::<()>::Continue(())
            });
        }
        ControlFlow::Continue(())
    });
}

impl Visitor for Reads<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if let Expr::Lambda(l) = e {
            self.params.extend(lambda_params(l));
        }
        if self.depth > 0 {
            return ControlFlow::Continue(());
        }
        let (by, name) = match e {
            Expr::Identifier(id) if self.params.contains(&id.value.to_lowercase()) => return ControlFlow::Continue(()),
            Expr::Identifier(id) => (None, ident(id)),
            Expr::CompoundIdentifier(ids) if ids.len() == 2 => (Some(ident(&ids[0])), ident(&ids[1])),
            _ => return ControlFlow::Continue(()),
        };
        if self.froms.iter().any(|(alias, twice)| twice.contains(&name) && (by.is_none() || by == *alias)) {
            self.found = Some(name);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if let Expr::Lambda(l) = e {
            let n = lambda_params(l).len();
            self.params.truncate(self.params.len().saturating_sub(n));
        }
        ControlFlow::Continue(())
    }
}

/// `(SELECT …)` as a query is the query itself: Postgres takes both, and a view's query must be a
/// SELECT. Only a query with nothing of its own around the parentheses (WITH, ORDER BY, LIMIT,
/// OFFSET, FETCH, locks) is taken out of them; repeated while it is still one.
fn unparen(q: &mut Query) {
    while let SetExpr::Query(inner) = q.body.as_ref() {
        if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
            return;
        }
        *q = (**inner).clone();
    }
}

/// `DELETE FROM t AS d …` and `UPDATE t AS u …`: the target's alias comes off, and the references to it are written as the
/// table's own name, which is what change.rs builds its query over (`d.id` had no `d` there, so a correlated EXISTS failed).
/// With the alias off, the table's name is not visible in the statement (Postgres), so each relation of the statement that is
/// visibly named as the table is given a name of its own (`t_1`) and the references to it with that name. A reference to the
/// table's name where no relation named so is in its query or around it is refused (42P01). A relation visibly named as the
/// alias is refused: the rename would be caught by it. Names are compared as SQL means them, and the table's is written as its
/// statement writes it, quoted or not (Entity Framework's `UPDATE "Books" AS b … WHERE b."Price" > 2`).
fn unalias(s: &mut Statement) -> Result<()> {
    let target = match s {
        Statement::Delete(d) => match &mut d.from {
            FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t.first_mut(),
        },
        Statement::Update(u) => Some(&mut u.table),
        _ => None,
    };
    let Some(TableWithJoins { relation: TableFactor::Table { name, alias, .. }, .. }) = target else { return Ok(()) };
    ensure!(alias.as_ref().is_none_or(|a| a.columns.is_empty()), crate::codes::coded("42601", format!("{name} AS a(…): the alias of the table that is written names no columns")));
    let Some(alias) = alias.take() else { return Ok(()) };
    let Some(table) = name.0.last().and_then(|p| p.as_ident()).cloned() else { return Ok(()) };
    let alias = ident(&alias.name);
    if alias == ident(&table) {
        return Ok(());
    }
    // (a new name must be none of the statement's words: its text as it reads now, in lower case)
    let mut a = Aliased { key: ident(&table), alias, table, taken: crate::text::sql(s).to_lowercase(), fresh: 0, named: false, bare: false, params: vec![], scopes: vec![], queries: vec![] };
    match s {
        Statement::Delete(d) => a.delete(d)?,
        Statement::Update(u) => a.update(u)?,
        _ => {}
    }
    // (the table's name alone, a whole row or a column, with a relation named so: refused as it was)
    if a.bare && a.named {
        return Err(a.shadow(&a.key));
    }
    Ok(())
}

/// The walk that writes an aliased target's references as its table's name (`unalias`), with the scope of each query it is in.
struct Aliased {
    alias: String,              // the target's alias, as SQL means it
    table: Ident,               // the table's name, as written
    key: String,                // the table's name, as SQL means it
    taken: String,              // the statement's text in lower case: a new name is none of its words
    fresh: usize,               // the last number a new name was given
    named: bool,                // a relation of the statement is visibly named as the table
    bare: bool,                 // the table's name stands alone somewhere (a whole row, or a column of that name)
    params: Vec<String>,        // the lambda parameters the walk is inside, which shadow a name
    scopes: Vec<Option<Ident>>, // per query the walk is inside: its relation named as the table, given its new name
    queries: Vec<(usize, bool)>, // per query the walk is inside: the scopes open before it, and whether its body is one SELECT
}

impl Aliased {
    fn delete(&mut self, d: &mut Delete) -> Result<()> {
        let mut found = None;
        if let Some(using) = &mut d.using {
            self.froms(using, &mut found)?;
        }
        self.scopes.push(found);
        self.walk(&mut d.selection)?;
        self.walk(&mut d.using)?;
        self.items(&mut d.returning)?;
        self.scopes.pop();
        Ok(())
    }

    fn update(&mut self, u: &mut Update) -> Result<()> {
        let mut found = None;
        if let Some(UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from)) = &mut u.from {
            self.froms(from, &mut found)?;
        }
        self.scopes.push(found);
        self.walk(&mut u.assignments)?;
        self.walk(&mut u.from)?;
        self.walk(&mut u.selection)?;
        self.items(&mut u.returning)?;
        self.scopes.pop();
        Ok(())
    }

    /// The relations of one FROM or USING, each visibly named as the table given its name (`factor`).
    fn froms(&mut self, tables: &mut [TableWithJoins], found: &mut Option<Ident>) -> Result<()> {
        for t in tables.iter_mut() {
            self.factor(&mut t.relation, found)?;
            for j in t.joins.iter_mut() {
                self.factor(&mut j.relation, found)?;
            }
        }
        Ok(())
    }

    /// One relation: a join's inside first, then the relation itself if its visible name is the table's (renamed, and kept in
    /// `found`, the query's one) or the alias's (refused).
    fn factor(&mut self, f: &mut TableFactor, found: &mut Option<Ident>) -> Result<()> {
        if let TableFactor::NestedJoin { table_with_joins, .. } = f {
            self.froms(std::slice::from_mut(&mut **table_with_joins), found)?;
        }
        let Some(shown) = visible(f) else { return Ok(()) };
        if shown == self.alias {
            return Err(self.shadow(&shown));
        }
        if shown != self.key {
            return Ok(());
        }
        ensure!(found.is_none(), crate::codes::coded("42712", format!("table name \"{}\" specified more than once", self.table.value)));
        let new = self.fresh();
        self.named = true;
        if let Some(slot) = alias_slot(f) {
            match slot.as_mut() {
                Some(a) => a.name = new.clone(),
                None => *slot = Some(TableAlias { explicit: true, name: new.clone(), columns: vec![], at: None }),
            }
        }
        *found = Some(new);
        Ok(())
    }

    /// The next name a relation may be given: the table's name and a number, one that no word of the statement is.
    fn fresh(&mut self) -> Ident {
        loop {
            self.fresh += 1;
            let name = format!("{}_{}", self.table.value, self.fresh);
            if !self.taken.contains(&name.to_lowercase()) {
                let mut new = Ident::new(name);
                new.quote_style = self.table.quote_style;
                return new;
            }
        }
    }

    /// The name a qualifier of the table's name means here: the nearest query with a relation named so.
    fn resolve(&self) -> Result<Ident> {
        match self.scopes.iter().rev().find_map(|s| s.clone()) {
            Some(new) => Ok(new),
            None => Err(crate::codes::coded("42P01", format!("invalid reference to FROM-clause entry for table \"{}\": write {}, the alias it has here", self.table.value, self.alias))),
        }
    }

    fn shadow(&self, other: &str) -> anyhow::Error {
        crate::codes::coded("0A000", format!("{} is the alias of {} here, and another relation of this statement is named {other}: give that one another name", self.alias, self.table.value))
    }

    fn shadowed(&self, part: &Ident) -> bool {
        let name = ident(part);
        self.params.contains(&name)
    }

    /// One reference: the alias's `x.c` and `x.s.a` written as the table's name, the table's `t.c` (`main.t.c` too) written as
    /// the relation's name, and a bare table name noted (`bare`).
    fn refer(&mut self, e: &mut Expr) -> Result<()> {
        match e {
            // (the row of `x.*`, `whole_rows::by_a_star`)
            Expr::Identifier(id) if crate::whole_rows::by_a_star(&ident(id)).is_some_and(|parts| parts == [self.alias.clone()]) => {
                *id = Ident::with_quote('"', format!("{}{}", self.key, crate::text::STAR));
            }
            Expr::Identifier(id) => {
                if ident(id) == self.key && !self.shadowed(id) {
                    self.bare = true;
                }
            }
            Expr::CompoundIdentifier(parts) => {
                if parts.len() < 2 || self.shadowed(&parts[0]) {
                    return Ok(());
                }
                let first = ident(&parts[0]);
                if first == self.alias {
                    parts[0] = self.table.clone();
                } else if first == self.key {
                    parts[0] = self.resolve()?;
                } else if parts.len() == 3 && ident(&parts[1]) == self.key {
                    *parts = vec![self.resolve()?, parts[2].clone()];
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// A `x.*` or `t.*` (a select list's, a RETURNING's, a call's argument), written as `refer` writes a reference.
    fn wildcard(&mut self, n: &mut ObjectName) -> Result<()> {
        let parts: Vec<Ident> = n.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
        match parts.as_slice() {
            [q] if ident(q) == self.alias => *n = ObjectName::from(vec![self.table.clone()]),
            [q] if ident(q) == self.key => *n = ObjectName::from(vec![self.resolve()?]),
            [_, q] if ident(q) == self.key => *n = ObjectName::from(vec![self.resolve()?]),
            _ => {}
        }
        Ok(())
    }

    fn wildcards(&mut self, items: &mut [SelectItem]) -> Result<()> {
        for item in items.iter_mut() {
            if let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) = item {
                self.wildcard(n)?;
            }
        }
        Ok(())
    }

    /// A RETURNING list: its wildcards, then its references.
    fn items(&mut self, items: &mut Option<Vec<SelectItem>>) -> Result<()> {
        if let Some(list) = items.as_mut() {
            self.wildcards(list)?;
        }
        self.walk(items)
    }

    /// `n` walked with this visitor, which breaks with the refusal it makes.
    fn walk<N: VisitMut>(&mut self, n: &mut N) -> Result<()> {
        match crate::walk::visit_mut(n, self) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(()),
        }
    }

    /// A call's `t.*` argument (`count(t.*)`), as `wildcard` writes it.
    fn function(&mut self, f: &mut Function) -> Result<()> {
        if let FunctionArguments::List(l) = &mut f.args {
            for a in l.args.iter_mut() {
                if let FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(n)) = a {
                    self.wildcard(n)?;
                }
            }
        }
        Ok(())
    }
}

impl VisitorMut for Aliased {
    type Break = anyhow::Error;

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        // (the query's own relations are named before its list and its expressions are read: they say which name `t.` means)
        let mut found = None;
        match self.froms(&mut s.from, &mut found) {
            Ok(()) => {
                self.scopes.push(found);
                or_break(self.wildcards(&mut s.projection))
            }
            Err(e) => ControlFlow::Break(e),
        }
    }

    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<anyhow::Error> {
        // (a query that is one SELECT reads its ORDER BY, LIMIT and FETCH after the SELECT, with the SELECT's relations in scope:
        // its scope stays open until `post_visit_query` cuts it)
        if !self.queries.last().is_some_and(|(_, one)| *one) {
            self.scopes.pop();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.queries.push((self.scopes.len(), matches!(*q.body, SetExpr::Select(_))));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        if let Some((open, _)) = self.queries.pop() {
            self.scopes.truncate(open);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        // (a FROM's relations are named as their query opens; one still named so here is one this walk doesn't reach, refused)
        match visible(f) {
            Some(n) if n == self.alias || n == self.key => ControlFlow::Break(self.shadow(&n)),
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        match e {
            Expr::Lambda(l) => {
                self.params.extend(lambda_params(l));
                ControlFlow::Continue(())
            }
            Expr::Function(f) => or_break(self.function(f)),
            _ => ControlFlow::Continue(()),
        }
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if let Expr::Lambda(l) = e {
            let n = lambda_params(l).len();
            self.params.truncate(self.params.len().saturating_sub(n));
            return ControlFlow::Continue(());
        }
        or_break(self.refer(e))
    }
}

/// The name a relation is visible by in its statement, as SQL means it: its alias, else a table's last name part.
fn visible(t: &mut TableFactor) -> Option<String> {
    let last = match t {
        TableFactor::Table { name, .. } => name.0.last().and_then(|p| p.as_ident()).map(ident),
        _ => None,
    };
    match alias_slot(t)? {
        Some(a) => Some(ident(&a.name)),
        None => last,
    }
}

/// The alias slot of a FROM item, which every kind of one has (empty where it has none yet).
fn alias_slot(t: &mut TableFactor) -> Option<&mut Option<TableAlias>> {
    match t {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => Some(alias),
    }
}

/// DuckDB's names for types Pondra has under another name (each DuckDB's own alias: DATETIME is TIMESTAMP, …), by their
/// lower-cased name as sqlparser leaves it (a type it doesn't know is `Custom`).
const DUCKDB_TYPES: &[(&str, &str)] = &[("datetime", "TIMESTAMP(6)"), ("bpchar", "VARCHAR"), ("logical", "BOOLEAN"), ("int1", "TINYINT"), ("short", "SMALLINT"),
    ("long", "BIGINT"), ("utinyint", "TINYINT UNSIGNED"), ("usmallint", "SMALLINT UNSIGNED"), ("uinteger", "INT UNSIGNED"), ("ubigint", "BIGINT UNSIGNED"),
    ("timestamp_s", "TIMESTAMP(0)"), ("timestamp_ms", "TIMESTAMP(3)"), ("timestamp_ns", "TIMESTAMP(9)"), ("blob", "BYTEA"),
    ("varbinary", "BYTEA"), ("binary", "BYTEA")];

/// The type that DuckDB's `name` is here (`DUCKDB_TYPES`).
pub(crate) fn duckdbs(name: &str) -> Option<DataType> {
    let (_, ours) = DUCKDB_TYPES.iter().find(|(n, _)| name.eq_ignore_ascii_case(n))?;
    datatype(ours).ok()
}

/// Types Pondra doesn't have, each refused by name (0A000) with what to write (`{}` the name), and listed by the refusals
/// section.
pub(crate) static OTHER_TYPES: &[RefusedName] = &[
    other("hugeint", "{} is DuckDB's 128-bit integer: write DECIMAL(38, 0)"),
    other("uhugeint", "{} is DuckDB's 128-bit integer: write DECIMAL(38, 0)"),
    other("varint", "{} is DuckDB's integer of any size: write DECIMAL(38, 0)"),
    other("bit", "{} is a bit string in Postgres and DuckDB, and SQL Server's boolean: write BOOLEAN, or BYTEA for bits"),
    other("bitstring", "{} is DuckDB's bit string: write BYTEA"),
    other("varbit", "{} is Postgres's bit string: write BYTEA"),
    other("timetz", "{} is a time of day with a zone: write TIME, or TIMESTAMPTZ for an instant"),
    other("datetime2", "{} is SQL Server's: write TIMESTAMP"),
    other("smalldatetime", "{} is SQL Server's: write TIMESTAMP"),
    other("datetimeoffset", "{} is SQL Server's: write TIMESTAMPTZ"),
    other("uniqueidentifier", "{} is SQL Server's: write UUID"),
    other("money", "{} is SQL Server's and Postgres's: write DECIMAL(19, 4)"),
    other("smallmoney", "{} is SQL Server's: write DECIMAL(10, 4)"),
    other("tinytext", "{} is MySQL's: write TEXT"),
    other("mediumtext", "{} is MySQL's: write TEXT"),
    other("longtext", "{} is MySQL's: write TEXT"),
    other("tinyblob", "{} is MySQL's: write BYTEA"),
    other("mediumblob", "{} is MySQL's: write BYTEA"),
    other("longblob", "{} is MySQL's: write BYTEA"),
    other("year", "{} is MySQL's: write SMALLINT"),
];

/// One of `OTHER_TYPES`.
const fn other(name: &'static str, says: &'static str) -> RefusedName {
    RefusedName { kind: Named::Type, name, says, code: "0A000", extension: "engine" }
}

/// Postgres's names for types DataFusion doesn't read as written, as the names it reads (and a few of BigQuery's and
/// Snowflake's, and DuckDB's own aliases, `DUCKDB_TYPES`); a type Pondra doesn't have is refused by name (`OTHER_TYPES`).
fn spell(t: &mut DataType) -> Result<()> {
    let named = |name: &str| -> Result<Option<DataType>> {
        match OTHER_TYPES.iter().find(|t| name.eq_ignore_ascii_case(t.name)) {
            Some(refused) => Err(refused.error()),
            None => Ok(duckdbs(name)),
        }
    };
    let spelled = match t {
        DataType::CharacterVarying(n) | DataType::CharVarying(n) => Some(DataType::Varchar(n.take())),
        DataType::Character(n) => Some(DataType::Char(n.take())),
        // (BigQuery's INT64 and FLOAT64, Snowflake's NUMBER(p, s) (38, 0 when not given) and BYTEINT)
        DataType::Int64 => Some(DataType::BigInt(None)),
        DataType::Float64 => Some(DataType::Double(ExactNumberInfo::None)),
        // (FLOAT(n) names the digits it keeps, in bits: past a REAL's 24 it is a DOUBLE, as in Postgres and DuckDB, where
        // DataFusion made every one a REAL and half the digits of pandas's `FLOAT(53)` columns were lost)
        DataType::Float(ExactNumberInfo::Precision(n)) => match n {
            1..=24 => Some(DataType::Real),
            25..=53 => Some(DataType::Double(ExactNumberInfo::None)),
            _ => return Err(crate::codes::coded("22023", format!("FLOAT({n}) keeps no number of bits there is: write FLOAT(1) to FLOAT(24) for a REAL, FLOAT(25) to FLOAT(53) for a DOUBLE"))),
        },
        DataType::Custom(name, args) if name.to_string().eq_ignore_ascii_case("number") => {
            let at = |i: usize| args.get(i).and_then(|a| a.trim().parse::<u64>().ok());
            Some(DataType::Decimal(ExactNumberInfo::PrecisionAndScale(at(0).unwrap_or(38), at(1).unwrap_or(0) as i64)))
        }
        DataType::Custom(name, args) if args.is_empty() && name.to_string().eq_ignore_ascii_case("byteint") => Some(DataType::TinyInt(None)),
        // (DuckDB's names sqlparser reads as its own types, and the ones it leaves as written; Spark's and Snowflake's
        // TIMESTAMP_NTZ is TIMESTAMP too, nearly free and common in their DDL)
        DataType::Datetime(p) | DataType::TimestampNtz(p) => Some(DataType::Timestamp(p.or(Some(6)), TimezoneInfo::None)),
        // (a TIMESTAMP of no precision is microseconds, as Postgres's, DuckDB's and Spark's are and as a table keeps it:
        // DataFusion reads it as nanoseconds, whose years end at 1677 and 2262, so '9999-12-31', an open version's end,
        // was an overflow)
        DataType::Timestamp(None, tz) => Some(DataType::Timestamp(Some(6), tz.clone())),
        DataType::Blob(_) | DataType::Binary(_) | DataType::Varbinary(_) => Some(DataType::Bytea),
        DataType::UTinyInt => Some(DataType::TinyIntUnsigned(None)),
        DataType::USmallInt => Some(DataType::SmallIntUnsigned(None)),
        DataType::UBigInt => Some(DataType::BigIntUnsigned(None)),
        DataType::HugeInt => named("hugeint")?,
        DataType::UHugeInt => named("uhugeint")?,
        DataType::Bit(_) => named("bit")?,
        DataType::BitVarying(_) => named("varbit")?,
        DataType::Time(_, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => named("timetz")?,
        DataType::Custom(name, args) if name.to_string().eq_ignore_ascii_case("vector") => Some(vector(args)?),
        DataType::Custom(name, args) if args.is_empty() => named(&name.to_string())?,
        _ => None,
    };
    if let Some(s) = spelled {
        *t = s;
    }
    Ok(())
}

/// `spell` of a column's own type. A TIMESTAMP written without its digits stays so, where a cast's becomes TIMESTAMP(6): a table keeps
/// both in microseconds, and says the digits back only where they were written (`rules::create::places_of`), as Postgres does.
fn spell_column(t: &mut DataType) -> Result<()> {
    let written = matches!(t, DataType::Timestamp(Some(_), _) | DataType::Datetime(Some(_)) | DataType::TimestampNtz(Some(_)));
    spell(t)?;
    if let (false, DataType::Timestamp(p @ Some(6), _)) = (written, t) {
        *p = None;
    }
    Ok(())
}

/// pgvector's `VECTOR(n)`: `REAL[n]`, DuckDB's `REAL[n]`, one type (a lake at format 8 keeps its size: `answer::fixed_name`),
/// n from 1 to 16000 as pgvector takes, refused in its words (22023); `VECTOR` alone is `REAL[]`, of any length.
fn vector(args: &[String]) -> Result<DataType> {
    let real = |n| DataType::Array(ArrayElemTypeDef::SquareBracket(Box::new(DataType::Real), n));
    let refused = |m: String| Err(crate::codes::coded("22023", m));
    match args {
        [] => Ok(real(None)),
        [n] => match n.trim().parse::<u64>() {
            Ok(0) => refused("dimensions for type vector must be at least 1".into()),
            Ok(n) if n > 16000 => refused("dimensions for type vector cannot exceed 16000".into()),
            Ok(n) => Ok(real(Some(n))),
            Err(_) => refused(format!("VECTOR({n}): its dimensions are a whole number, 1 to 16000")),
        },
        _ => refused(format!("VECTOR({}): one number, its dimensions (1 to 16000)", args.join(", "))),
    }
}

/// A type as a routine's parameter or its RETURNS writes it (routines.rs keeps types as text), spelled as a column's
/// type is: DuckDB's DATETIME is TIMESTAMP, and a type Pondra doesn't have is refused by name. A type `spell` leaves
/// is kept as written.
pub(crate) fn spelled(t: &str) -> Result<String> {
    let Ok(mut ty) = datatype(t) else { return Ok(t.to_string()) };
    let was = ty.clone();
    spell(&mut ty)?;
    // (a TIMESTAMP of no precision is microseconds wherever the routine's text is read: kept as written)
    Ok(if ty == was || matches!(was, DataType::Timestamp(None, _)) { t.to_string() } else { ty.to_string() })
}

/// The type `sql` names (`TIMESTAMP(3)`, `INT UNSIGNED`), as sqlparser reads it.
fn datatype(sql: &str) -> Result<DataType> { Ok(Parser::new(&GenericDialect {}).try_with_sql(sql)?.parse_data_type()?) }

/// A string literal written the way its type reads it, where DataFusion doesn't read Postgres's
/// spelling: a timestamp's zone of one hour digit (`-0`, `+5`) gets two (`-00:00`, `+05:00`), since
/// Arrow reads `±HH`, `±HHMM` and `±HH:MM` only; a NUMERIC's exponent is written out (`1E-7` is
/// `0.0000001`); a bytea literal in either of Postgres's forms (`\xff00`, or `a\\b` with its escapes) is
/// its `X'…'` (`pg_bytea`); an INTERVAL's text is the one Arrow reads as the interval Postgres reads
/// (`interval_text::canonical`).
fn literal(t: &DataType, s: &str) -> Result<Read> {
    Ok(match t {
        DataType::Timestamp(..) => {
            static ZONE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(.*\d:\d{2}(?::\d{2}(?:\.\d+)?)?)([+-])(\d)$").expect("a regex"));
            ZONE.captures(s).map_or(Read::Same, |c| Read::Text(format!("{}{}0{}:00", &c[1], &c[2], &c[3])))
        }
        // (`'1.5'::INTERVAL DAY`, `CAST('1-5' AS INTERVAL YEAR TO MONTH)`: as the INTERVAL written so, `interval_of`)
        DataType::Interval { fields: Some(units), precision } => {
            let units = units.to_string().to_lowercase();
            let (first, least) = units.split_once(" to ").unwrap_or((&units, &units));
            let text = crate::interval_text::counted(s, least, first == "minute" && least == "second", precision.map(|d| d as u32));
            Read::Whole(format!("INTERVAL '{}'", text.map_err(|e| crate::codes::coded(crate::interval_text::code(&e), e))?))
        }
        DataType::Interval { fields: None, .. } => Read::Text(crate::interval_text::canonical(s).map_err(|e| crate::codes::coded(crate::interval_text::code(&e), e))?),
        DataType::Bytea => Read::Whole(crate::pg_bytea::parse(s).map(|b| crate::pg_bytea::sql(&b)).map_err(|e| crate::codes::coded(e.code, e.message))?),
        _ if numeric(t) => plain_decimal(s)?.map_or(Read::Same, Read::Text),
        _ => Read::Same,
    })
}

/// What `literal` makes of a literal: it stays as it is, another text stands in its place, or the whole cast is this SQL.
enum Read {
    Same,
    Text(String),
    Whole(String),
}

/// `e`, a text literal (in brackets or not) read as a `t`, as `literal` reads it. Some(text): the cast is `text` instead.
fn read_literal(e: &mut Expr, t: &DataType) -> Result<Option<String>> {
    let Some(s) = string_of(e) else { return Ok(None) };
    match literal(t, s)? {
        Read::Same => Ok(None),
        Read::Text(s) => {
            *e = Expr::value(Value::SingleQuotedString(s));
            Ok(None)
        }
        Read::Whole(text) => Ok(Some(text)),
    }
}

/// What an array type is one of, at any depth.
fn item_of(t: &mut DataType) -> Option<&mut DataType> {
    let DataType::Array(ArrayElemTypeDef::AngleBracket(item) | ArrayElemTypeDef::SquareBracket(item, _) | ArrayElemTypeDef::Parenthesis(item)) = t else { return None };
    match item.as_ref() {
        DataType::Array(_) => item_of(item),
        _ => Some(item),
    }
}

/// NUMERIC or DECIMAL, with or without its precision and scale.
fn numeric(t: &DataType) -> bool { matches!(t, DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_)) }

/// A typed literal or cast in Postgres's spelling (`literal`, `spell`), fixed in place; Some(text)
/// when the whole expression is `text` instead.
fn typed_literal(e: &mut Expr) -> Result<Option<String>> {
    match e {
        Expr::Cast { kind, data_type, expr: inner, .. } => {
            spell(data_type)?;
            if let Some(item @ DataType::Timestamp(None, _)) = item_of(data_type) {
                spell(item)?; // (`'{9999-12-31}'::timestamp[]`: its items are microseconds, as a TIMESTAMP is)
            }
            let lenient = matches!(kind, CastKind::TryCast | CastKind::SafeCast) && matches!(data_type, DataType::Interval { .. } | DataType::Bytea);
            match inner.as_mut() {
                // (`1E-7::numeric`: the number itself, as its plain digits)
                Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) if numeric(data_type) => {
                    if let Some(plain) = plain_decimal(n)? {
                        *n = plain;
                    }
                    Ok(None)
                }
                e => match read_literal(e, data_type) {
                    Err(_) if lenient => Ok(None), // (`TRY_CAST('abc' AS INTERVAL)`: a text that is no interval, or no bytea, is left to the cast, which makes it NULL)
                    r => r,
                },
            }
        }
        Expr::TypedString(TypedString { data_type, value, .. }) => {
            spell(data_type)?;
            let Some(s) = crate::untyped::text_of(&value.value) else { return Ok(None) };
            match literal(data_type, s)? {
                Read::Same => Ok(None),
                Read::Text(s) => {
                    value.value = Value::SingleQuotedString(s);
                    Ok(None)
                }
                Read::Whole(text) => Ok(Some(text)),
            }
        }
        // (`INTERVAL '…'` with no field after it: its text as Postgres reads it, `interval_text`)
        Expr::Interval(Interval { value, leading_field: None, leading_precision: None, last_field: None, fractional_seconds_precision: None }) => read_literal(value, &DataType::Interval { fields: None, precision: None }),
        _ => Ok(None),
    }
}

/// An `INTERVAL` that DataFusion doesn't read, or reads otherwise than Postgres and DuckDB do: a text or a number that its unit
/// cuts (`INTERVAL '1.5' DAY` is 1 day), one of several units (`INTERVAL '1-5' YEAR TO MONTH`) or of a unit that is
/// DuckDB's alone, as the text of that interval (`interval_text::counted`); and a number of units that is worked out, DuckDB's
/// `INTERVAL (n * 5) MINUTE` and BigQuery's `INTERVAL n DAY`. None: as it is written.
fn interval_of(i: &Interval) -> Result<Option<Expr>> {
    fn written(e: &Expr) -> Option<String> {
        match e {
            Expr::Nested(e) => written(e),
            Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. }) => Some(s.clone()),
            Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) if !n.contains(['e', 'E']) => Some(n.to_string()),
            Expr::UnaryOp { op: UnaryOperator::Minus, expr } => written(expr).filter(|n| n.starts_with(|c: char| c.is_ascii_digit() || c == '.')).map(|n| format!("-{n}")),
            _ => None,
        }
    }
    let unit = |f: &DateTimeField| f.to_string().to_lowercase().trim_end_matches('s').to_string();
    let Some(first) = &i.leading_field else {
        // (`INTERVAL (n || ' days')`: a text that is worked out; one written out has its place in `typed_literal`)
        return Ok(match (written(&i.value), &*i.value) {
            (None, Expr::Nested(e)) => Some(Expr::Nested(Box::new(templated("CAST($_1 AS INTERVAL)", &[(**e).clone()])))),
            _ => None,
        });
    };
    let first = unit(first);
    let least = i.last_field.as_ref().map_or_else(|| first.clone(), unit);
    // (`SECOND(2)`: the digits of a second, which the standard's `SECOND(4, 2)` says second)
    let digits = i.fractional_seconds_precision.or(i.leading_precision);
    match written(&i.value) {
        Some(n) => {
            let whole = n.strip_prefix('-').unwrap_or(&n).bytes().all(|b| b.is_ascii_digit());
            if whole && i.last_field.is_none() && digits.is_none() && !matches!(least.as_str(), "quarter" | "millennium" | "millenium") && matches!(*i.value, Expr::Value(_)) {
                // (`INTERVAL '3' DAY`, as a window's frame takes it alone)
                let quoted = || Expr::Interval(Interval { value: Box::new(Expr::value(Value::SingleQuotedString(n))), ..i.clone() });
                return Ok(matches!(&*i.value, Expr::Value(v) if matches!(v.value, Value::Number(..))).then(quoted));
            }
            let least = if least == "millenium" { "millennium" } else { &least };
            let text = crate::interval_text::counted(&n, least, first == "minute" && least == "second", digits.map(|d| d as u32)).map_err(|e| crate::codes::coded(crate::interval_text::code(&e), e))?;
            Ok(Some(Expr::Interval(Interval { value: Box::new(Expr::value(Value::SingleQuotedString(text))), leading_field: None, leading_precision: None, last_field: None, fractional_seconds_precision: None })))
        }
        None => {
            let Some((one, whole)) = crate::dialect_fns::one_of(&least).filter(|_| i.last_field.is_none() && digits.is_none()) else { return Ok(None) };
            let form = if whole { format!("(trunc(CAST($_1 AS DOUBLE)) * INTERVAL '{one}')") } else { format!("(CAST($_1 AS DOUBLE) * INTERVAL '{one}')") };
            Ok(Some(templated(&form, &[(*i.value).clone()])))
        }
    }
}

/// Whether an argument is an INTERVAL as it is written: a literal, a cast to one, or a number of units (`interval_of`).
pub(crate) fn an_interval(e: &Expr) -> bool {
    match e {
        Expr::Interval(_) | Expr::Cast { data_type: DataType::Interval { .. }, .. } => true,
        Expr::Nested(e) => an_interval(e),
        Expr::BinaryOp { op: BinaryOperator::Multiply, right, .. } => matches!(&**right, Expr::Interval(_)),
        _ => false,
    }
}

/// What a number written with an exponent reads as where DataFusion's decimal can't hold it or add to it: past 76 digits
/// (its scale, `1e-77`, or its whole number, `1e308`), the double its text is, as DuckDB reads it; a whole number past 38
/// digits (`1e40`), its digits, the DECIMAL(41, 0) they read as, as Postgres's numeric (DataFusion's DECIMAL(1, -40) can't
/// take `1e40 + 1`). None for one a decimal holds as written (`1e15`, `2.5e3`, `1e-76`).
fn past_decimal(n: &str) -> Result<Option<String>> {
    let Some((mant, exp)) = n.split_once(['e', 'E']) else { return Ok(None) };
    let Ok(exp) = exp.parse::<i64>() else { return Ok(None) };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    let digits = format!("{int}{frac}").trim_start_matches('0').len().max(1) as i64;
    let scale = frac.len() as i64 - exp;
    let whole = digits - scale.min(0);
    Ok(if digits.max(scale).max(whole) > 76 {
        Some(format!("CAST('{n}' AS DOUBLE)"))
    } else if scale < 0 && whole > 38 {
        plain_decimal(n)?
    } else {
        None
    })
}

/// A number written with an exponent, as plain digits (`1E-7` is `0.0000001`, `-2.5e3` is `-2500`):
/// the digits move, no float, so it is exact. None when `s` isn't such a number. Past 10,000 digits
/// of shift it is refused (22003), as Postgres's own limit is far beyond what this would write out.
fn plain_decimal(s: &str) -> Result<Option<String>> {
    let t = s.trim();
    let (sign, body) = match t.strip_prefix('-') {
        Some(b) => ("-", b),
        None => ("", t.strip_prefix('+').unwrap_or(t)),
    };
    let Some((mant, exp)) = body.split_once(['e', 'E']) else { return Ok(None) };
    let Ok(exp) = exp.parse::<i64>() else { return Ok(None) };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if (int.is_empty() && frac.is_empty()) || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    if exp.abs() > 10_000 {
        return Err(crate::codes::coded("22003", "numeric field overflow: an exponent past 10,000 digits"));
    }
    let digits = format!("{int}{frac}");
    let point = int.len() as i64 + exp; // (where the decimal point falls among `digits`)
    let out = if point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}", "0".repeat(point as usize - digits.len()))
    } else {
        format!("{}.{}", &digits[..point as usize], &digits[point as usize..])
    };
    // (no leading zeros left over from the digits' own: `0001E2` is 100)
    let trimmed = out.trim_start_matches('0');
    let out = if trimmed.is_empty() || trimmed.starts_with('.') { format!("0{trimmed}") } else { trimmed.to_string() };
    Ok(Some(format!("{sign}{out}")))
}

/// `x LIKE 'p' ESCAPE '/'` (ILIKE and NOT LIKE alike), rewritten to LIKE's own backslash escape: the
/// pattern's `/%` becomes `\%`, and the ESCAPE goes. A pattern of literals joined by `||` is one
/// literal (SQLAlchemy's `startswith` sends `$1::VARCHAR || '%'`, its value bound in place); any other
/// pattern (a column's) is rewritten row by row, `pondra_like_pattern(p, '/')`. ESCAPE '\' is already
/// LIKE's; ESCAPE '' turns escapes off.
fn like_escape(pattern: &mut Box<Expr>, escape: &mut Option<ValueWithSpan>) -> Result<()> {
    let esc = match escape.as_ref().map(|e| &e.value) {
        Some(Value::SingleQuotedString(c)) if c.as_str() != "\\" => c.clone(),
        _ => return Ok(()),
    };
    let esc_char = match (esc.chars().next(), esc.chars().nth(1)) {
        (None, _) => None,
        (Some(c), None) => Some(c),
        _ => return Err(crate::codes::coded("22025", "invalid escape string: an ESCAPE is one character, or '' for none")),
    };
    if let Some(p) = written(pattern) {
        **pattern = Expr::Value(Value::SingleQuotedString(p).into());
    }
    match pattern.as_mut() {
        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(p), .. }) => *p = backslash_pattern(p, esc_char)?,
        p => *p = templated("pondra_like_pattern($_1, $_2)", &[p.clone(), Expr::Value(Value::SingleQuotedString(esc).into())]),
    }
    *escape = None;
    Ok(())
}

/// A pattern's text when it is string literals joined by `||`, each perhaps cast to a text type.
fn written(e: &Expr) -> Option<String> {
    match e {
        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s), .. }) => Some(s.clone()),
        Expr::BinaryOp { left, op: BinaryOperator::StringConcat, right } => Some(written(left)? + &written(right)?),
        Expr::Nested(e) => written(e),
        Expr::Cast { expr, data_type: DataType::Varchar(_) | DataType::Text | DataType::String(_) | DataType::CharacterVarying(_), .. } => written(expr),
        _ => None,
    }
}

/// A LIKE pattern written with `esc` as its escape, as one with backslash: `esc%` is a literal `%`,
/// a literal `\` is `\\`, the rest as written.
pub(crate) fn backslash_pattern(pattern: &str, esc: Option<char>) -> Result<String> {
    let mut out = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == esc {
            let Some(next) = chars.next() else {
                return Err(crate::codes::coded("22025", "LIKE pattern must not end with escape character"));
            };
            if matches!(next, '%' | '_' | '\\') {
                out.push('\\'); // (the next one is a literal here, not a wildcard)
            }
            out.push(next);
        } else if c == '\\' {
            out.push_str("\\\\");
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

/// `INSERT INTO t DEFAULT VALUES` as `INSERT INTO t VALUES (DEFAULT, …)`, one DEFAULT per column, so
/// defaults and identity columns fill the row as they do for any INSERT. Only a table the host has; a
/// temporary table's INSERT is its own path (`temp.rs`), so it is left as it is.
/// DuckDB's dot call, `y.upper()`, `'abc'.length()`, `l.list_transform(x -> x + 1).list_sum()`: the function called with
/// what stands before its dot as its first argument, `upper(y)`. A name of more parts is a schema's function where one is
/// made with it (`CREATE FUNCTION s.f`), and Pondra's own (`pondra.cut(…)`), Postgres's catalogs' and BigQuery's `SAFE.`
/// (which `expression` refuses by name) are left as they are. A stored view's text is kept, as everywhere here.
async fn methods<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement]) -> Result<()> {
    if !stmts.iter().filter(|s| !kept_text(s)).any(|s| crate::walk::visit_expressions(s, |e| if dot_called(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()) {
        return Ok(());
    }
    let (routines, lake) = (host.routines().await?, host.name());
    let here = made_here(stmts, &lake);
    dot_calls(stmts, &|f| crate::text::local_in(&lake, &crate::text::object(&f.name)).is_some_and(|n| here.contains(&n) || routines.own.contains_key(&n) || routines.lake.contains_key(&n)));
    Ok(())
}

/// The functions and macros a request makes, by their names in `lake` (`s.f`): a call of one after them is its own, not a
/// dot call (`CREATE FUNCTION s.f …; SELECT s.f(1)`, 12-06 audit L13).
fn made_here(stmts: &[Statement], lake: &str) -> BTreeSet<String> {
    stmts
        .iter()
        .filter_map(|s| match s {
            Statement::CreateFunction(f) => Some(&f.name),
            Statement::CreateMacro { name, .. } => Some(name),
            _ => None,
        })
        .filter_map(|n| crate::text::local_in(lake, &crate::text::object(n)))
        .collect()
}

/// A stored view's or function's text, kept as it was written: it is rewritten where it is read.
pub(crate) fn kept_text(s: &Statement) -> bool { matches!(s, Statement::CreateMacro { .. } | Statement::CreateView(CreateView { materialized: false, .. })) }

/// A name of more parts called (not Pondra's own, Postgres's catalogs' or BigQuery's `SAFE.`), or a call after a dot in
/// an access (`'abc'.length()`, `x.lower().upper()`): `methods`' to read.
fn dot_called(e: &Expr) -> bool {
    match e {
        Expr::Function(f) => qualified_call(f),
        Expr::CompoundFieldAccess { access_chain, .. } => access_chain.iter().any(|a| matches!(a, AccessExpr::Dot(Expr::Function(_)))),
        _ => false,
    }
}

/// The schemas whose calls are never a dot call: Pondra's, Postgres's catalogs, BigQuery's `SAFE.`.
const SCHEMAS: [&str; 4] = ["pondra", "pg_catalog", "information_schema", "safe"];

fn qualified_call(f: &Function) -> bool {
    f.name.0.len() > 1
        && matches!(f.args, FunctionArguments::List(_))
        && f.name.0.iter().all(|p| p.as_ident().is_some())
        && !f.name.0[0].as_ident().is_some_and(|i| SCHEMAS.iter().any(|s| i.value.eq_ignore_ascii_case(s)))
}

/// `methods` over a parse, `made` telling a schema's function made with its name.
fn dot_calls(stmts: &mut [Statement], made: &dyn Fn(&Function) -> bool) {
    for s in stmts.iter_mut().filter(|s| !kept_text(s)) {
        let _ = crate::walk::visit_expressions_mut(s, |e| {
            match e {
                Expr::Function(f) if qualified_call(f) && !made(f) => {
                    let mut parts: Vec<Ident> = f.name.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                    let name = parts.pop().expect("a name of two parts or more");
                    f.name = ObjectName::from(vec![name]);
                    let first = parts.remove(0);
                    called(f, compound(Expr::Identifier(first), parts.into_iter().map(|i| AccessExpr::Dot(Expr::Identifier(i))).collect()));
                    as_called(e);
                }
                Expr::CompoundFieldAccess { .. } if dot_called(e) => {
                    let Expr::CompoundFieldAccess { root, access_chain } = std::mem::replace(e, Expr::value(Value::Null)) else { unreachable!() };
                    let (mut on, mut pending) = (*root, Vec::new());
                    for a in access_chain {
                        match a {
                            AccessExpr::Dot(Expr::Function(mut f)) if matches!(f.args, FunctionArguments::List(_)) => {
                                called(&mut f, compound(on, std::mem::take(&mut pending)));
                                on = Expr::Function(f);
                                as_called(&mut on);
                            }
                            a => pending.push(a),
                        }
                    }
                    *e = compound(on, pending);
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
    }
}

/// A call of a function sqlparser reads in a grammar of its own (`trim(s)`, `ceil(x)`) as the tree its text reads as.
fn as_called(e: &mut Expr) {
    let own = matches!(e, Expr::Function(f) if ["ceil", "floor", "overlay", "substr", "substring", "trim"].contains(&function_name(f).as_str()));
    if let Some(read) = own.then(|| expr(&crate::text::print(&*e)).ok()).flatten() {
        *e = read;
    }
}

/// `f` with `first` before its other arguments (its arguments are a list: `methods` asks).
fn called(f: &mut Function, first: Expr) {
    if let FunctionArguments::List(l) = &mut f.args {
        l.args.insert(0, FunctionArg::Unnamed(FunctionArgExpr::Expr(first)));
    }
}

/// `root` with `chain` after it: a name of parts where every step is a name (`u.y`), else the access.
fn compound(root: Expr, chain: Vec<AccessExpr>) -> Expr {
    if chain.is_empty() {
        return root;
    }
    match root {
        Expr::Identifier(first) if chain.iter().all(|a| matches!(a, AccessExpr::Dot(Expr::Identifier(_)))) => {
            Expr::CompoundIdentifier(std::iter::once(first).chain(chain.into_iter().filter_map(|a| match a { AccessExpr::Dot(Expr::Identifier(i)) => Some(i), _ => None })).collect())
        }
        root => Expr::CompoundFieldAccess { root: Box::new(root), access_chain: chain },
    }
}

async fn default_values<H: crate::front::Host + ?Sized>(host: &H, s: &mut Statement) -> Result<bool> {
    let Statement::Insert(ins) = s else { return Ok(false) };
    if ins.source.is_some() || !ins.assignments.is_empty() {
        return Ok(false);
    }
    let TableObject::TableName(name) = &ins.table else { return Ok(false) };
    let table = crate::text::object(name);
    let Some(names) = host.columns(BTreeSet::from([table.clone()])).await?.remove(&table) else { return Ok(false) };
    let columns = names.iter().filter(|c| !crate::text::NAMES.contains(&c.as_str()) && c.as_str() != "_deleted").count();
    let Statement::Query(query) = crate::parsed::once(&format!("VALUES ({})", vec!["DEFAULT"; columns].join(", ")))?.remove(0) else { return Ok(false) };
    ins.source = Some(query);
    Ok(true)
}

/// SQL Server's `SELECT TOP n [PERCENT] [WITH TIES] …` (or `TOP (n)`) as the standard's `FETCH FIRST n [PERCENT] ROWS ONLY | WITH
/// TIES`, where the query is that select: whoever wraps the select next leaves the rows to keep to the query. A TOP in a UNION's
/// branch is left to DataFusion's refusal.
pub(crate) fn top(q: &mut Query) -> Result<()> {
    let SetExpr::Select(s) = &mut *q.body else { return Ok(()) };
    let Some(t) = s.top.take() else { return Ok(()) };
    ensure!(q.fetch.is_none() && !matches!(&q.limit_clause, Some(LimitClause::LimitOffset { limit: Some(_), .. } | LimitClause::OffsetCommaLimit { .. })), crate::codes::coded("42601", "SELECT TOP and LIMIT together: write one of them (LIMIT n)"));
    let n = match t.quantity {
        Some(TopQuantity::Expr(e)) => e,
        Some(TopQuantity::Constant(c)) => number(c),
        None => return Err(crate::codes::coded("42601", "SELECT TOP without a number: LIMIT n")),
    };
    q.fetch = Some(Fetch { with_ties: t.with_ties, percent: t.percent, quantity: Some(n) });
    Ok(())
}

/// `FETCH FIRST n ROWS ONLY` as `LIMIT n`; the others are `kept_share`'s.
fn fetch(q: &mut Query) -> Result<()> {
    let Some(f) = q.fetch.take_if(|f| !f.with_ties && !f.percent) else { return Ok(()) };
    let n = f.quantity.unwrap_or_else(|| number(1));
    match &mut q.limit_clause {
        None => q.limit_clause = Some(LimitClause::LimitOffset { limit: Some(n), offset: None, limit_by: vec![] }),
        Some(LimitClause::LimitOffset { limit: l @ None, .. }) => *l = Some(n),
        _ => return Err(crate::codes::coded("42601", "FETCH FIRST and LIMIT together: write one of them (LIMIT n, or FETCH FIRST n ROWS ONLY)")),
    }
    Ok(())
}

/// Whether `q` is ordered `BY ALL`, and if so whether its answer's columns are a `*`'s (whose
/// number only a query of it tells).
fn all_of(q: &Query) -> Option<bool> {
    let Some(OrderBy { kind: OrderByKind::Expressions(es), .. }) = &q.order_by else { return None };
    let [OrderByExpr { expr: Expr::Identifier(i), .. }] = es.as_slice() else { return None };
    if i.quote_style.is_some() || !i.value.eq_ignore_ascii_case("all") {
        return None;
    }
    let mut body = &*q.body;
    while let SetExpr::SetOperation { left, .. } = body {
        body = left;
    }
    Some(!matches!(body, SetExpr::Select(s) if !s.projection.iter().any(|p| matches!(p, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)))))
}

/// `ORDER BY ALL`: by every column of the answer, left to right (`n` of them, for a `*`).
fn order_by_all(q: &mut Query, n: Option<usize>) -> Result<()> {
    let Some(wild) = all_of(q) else { return Ok(()) };
    let items = match (wild, &*q.body) {
        (false, SetExpr::Select(s)) => s.projection.len(),
        (false, SetExpr::SetOperation { .. }) => {
            let mut body = &*q.body;
            while let SetExpr::SetOperation { left, .. } = body {
                body = left;
            }
            let SetExpr::Select(s) = body else { unreachable!() };
            s.projection.len()
        }
        _ => n.context("ORDER BY ALL: the answer's columns weren't found")?,
    };
    let Some(OrderBy { kind: OrderByKind::Expressions(es), .. }) = &mut q.order_by else { unreachable!() };
    let options = es[0].options;
    *es = (1..=items).map(|n| OrderByExpr { expr: number(n), options, with_fill: None }).collect();
    Ok(())
}

/// How many of its rows a query keeps, past its OFFSET, where a LIMIT can't say it: a share of them, or as many and those that
/// tie with the last.
pub(crate) struct Share {
    n: Expr,
    /// Of a hundred: what makes the share a whole number.
    percent: Option<&'static str>,
    ties: bool,
}

/// `q`'s, where it says one: DuckDB's `LIMIT 25%` (`LIMIT pondra_limit_percent(25)` from the hook `respelled`), whose share is cut
/// to a whole number, or `FETCH FIRST n [PERCENT] ROWS ONLY | WITH TIES` (the standard's; SQL Server's TOP by `top`), whose share
/// goes up to one.
pub(crate) fn share_of(q: &Query) -> Option<Share> {
    if let Some(LimitClause::LimitOffset { limit: Some(Expr::Function(f)), .. }) = &q.limit_clause {
        if let ("pondra_limit_percent", [n]) = (function_name(f).as_str(), args(f).as_slice()) {
            return Some(Share { n: (*n).clone(), percent: Some("floor"), ties: false });
        }
    }
    let f = q.fetch.as_ref().filter(|f| f.with_ties || f.percent)?;
    Some(Share { n: f.quantity.clone().unwrap_or_else(|| number(1)), percent: f.percent.then_some("ceil"), ties: f.with_ties })
}

/// A query that keeps a share of its rows, or those that tie with its last too (`share_of`). A share is from 0% to 100% (22003 past
/// it, as DuckDB): of the query's n rows, in its order and past its OFFSET k, the first `floor(n * 25 / 100)`. The query is numbered
/// by its ORDER BY's keys, read as its answer's columns (`ORDER BY 2` the second's name; one the answer doesn't have is selected
/// beside it and left out at the end, `sort_names::keys`), and counted, beside its own rows:
/// `SELECT * EXCLUDE (__pondra_n, __pondra_c) FROM (SELECT *, row_number() OVER (ORDER BY keys) AS __pondra_n, count(*)
/// OVER () AS __pondra_c FROM (query) …) … WHERE __pondra_n > k AND __pondra_n <= k + floor(__pondra_c * 25 / 100.0)`.
/// WITH TIES the last one kept is told by `rank()` over the same keys, one number for all rows that tie.
fn kept_share(q: &mut Query) -> Result<()> {
    let Some(Share { n, percent, ties }) = share_of(q) else { return Ok(()) };
    // (while the query says its share: `keys` then gives an item with no name one)
    let mut hidden = None;
    if let Some((kind, more)) = crate::sort_names::keys(q, None, false) {
        q.order_by = Some(OrderBy { kind, interpolate: None });
        hidden = if more.is_empty() { None } else { crate::sort_names::hide(q, more) };
    }
    let limit = match q.limit_clause.take() {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => {
            ensure!(limit.is_none() || q.fetch.is_none(), crate::codes::coded("42601", "FETCH FIRST and LIMIT together: write one of them (LIMIT n, or FETCH FIRST n ROWS ONLY)"));
            offset.map(|o| o.value)
        }
        _ => None,
    };
    let (said, k) = (n.to_string(), limit.map(|k| if matches!(k, Expr::Value(_)) { k.to_string() } else { format!("coalesce({k}, 0)") }));
    if percent.is_some() {
        // (a NULL share is no rows, as the share's sum makes it)
        ensure!(said.eq_ignore_ascii_case("null") || said.parse::<f64>().is_ok_and(|p| (0.0..=100.0).contains(&p)), crate::codes::coded("22003", format!("LIMIT {said}%: a share of the rows is from 0% to 100%")));
    } else {
        ensure!(!said.starts_with('-'), crate::codes::coded("2201W", "LIMIT must not be negative"));
        ensure!(!said.eq_ignore_ascii_case("null"), crate::codes::coded("2201W", "row count cannot be null in FETCH FIRST ... WITH TIES clause"));
    }
    ensure!(!ties || q.order_by.is_some(), crate::codes::coded("42601", "WITH TIES cannot be specified without ORDER BY clause"));
    let form = if percent.is_some() { "LIMIT …%" } else { "WITH TIES" };
    let keys = match q.order_by.take() {
        Some(OrderBy { kind: OrderByKind::Expressions(es), .. }) => es,
        Some(_) => bail!(crate::codes::coded("0A000", format!("{form}: ORDER BY ALL over * names no column here; order by the columns' names"))),
        None => vec![],
    };
    let keys = keys.into_iter().map(|mut o| {
        o.expr = match o.expr {
            Expr::Value(ValueWithSpan { value: Value::Number(i, _), .. }) => match i.parse().ok().and_then(|i| output_name(&q.body, i)) {
                Some(name) => Expr::Identifier(name),
                None => bail!(crate::codes::coded("0A000", format!("{form} ordered by column {i}: it has no name here; order by its name, or give it one (AS …)"))),
            },
            Expr::CompoundIdentifier(mut names) => Expr::Identifier(names.pop().expect("a name")),
            e => e,
        };
        Ok(o)
    }).collect::<Result<Vec<_>>>()?;
    // (only what is asked for is worked out: `rank() <= n` alone is a first rows' step)
    let numbers = [
        (k.is_some() || !ties).then_some("row_number() OVER () AS __pondra_n"),
        ties.then_some("rank() OVER () AS __pondra_t"),
        percent.map(|_| "count(*) OVER () AS __pondra_c"),
    ];
    let numbers: Vec<&str> = numbers.into_iter().flatten().collect();
    let names: Vec<&str> = numbers.iter().filter_map(|n| n.rsplit(' ').next()).collect();
    let most = percent.map_or_else(|| said.clone(), |whole| format!("{whole}(__pondra_c * {said} / 100.0)"));
    let (first, last) = (names[0], if ties { "__pondra_t" } else { "__pondra_n" });
    let kept = match k {
        None => format!("{last} <= {most}"),
        // (none kept: nor those that tie with the last one passed over)
        Some(k) => format!("__pondra_n > {k} AND {last} <= {k} + {most}{}", if ties { format!(" AND {most} > 0") } else { String::new() }),
    };
    let template = format!("SELECT * EXCLUDE ({}) FROM (SELECT *, {} FROM (SELECT 1) AS __pondra_q) AS __pondra_r WHERE {kept} ORDER BY {first}", names.join(", "), numbers.join(", "));
    let Statement::Query(mut w) = crate::parsed::once(&template)?.remove(0) else { unreachable!("a query") };
    let SetExpr::Select(outer) = &mut *w.body else { unreachable!("a select") };
    if let (SelectItem::Wildcard(WildcardAdditionalOptions { opt_exclude: Some(ExcludeSelectItem::Multiple(own)), .. }), Some(ExcludeSelectItem::Multiple(more))) = (&mut outer.projection[0], hidden) {
        own.extend(more);
    }
    let TableFactor::Derived { subquery: numbered, .. } = &mut outer.from[0].relation else { unreachable!("a derived table") };
    let SetExpr::Select(inner) = &mut *numbered.body else { unreachable!("a select") };
    for item in &mut inner.projection {
        // (each number goes by the query's keys, but the rows' count)
        if let SelectItem::ExprWithAlias { expr: Expr::Function(Function { over: Some(WindowType::WindowSpec(spec)), .. }), alias } = item {
            if alias.value != "__pondra_c" {
                spec.order_by = keys.clone();
            }
        }
    }
    let TableFactor::Derived { subquery: rows, .. } = &mut inner.from[0].relation else { unreachable!("a derived table") };
    std::mem::swap(&mut rows.body, &mut q.body);
    (q.body, q.order_by, q.limit_clause, q.fetch) = (w.body, w.order_by, None, None);
    Ok(())
}

/// The name of the answer's column `i` (from 1) as the query writes it (its alias, or the column it is), where the columns
/// before it are written one by one; None for an expression without an alias, or past a `*`.
fn output_name(body: &SetExpr, i: usize) -> Option<Ident> {
    let mut b = body;
    while let SetExpr::SetOperation { left, .. } = b {
        b = left;
    }
    let SetExpr::Select(s) = b else { return None };
    let before = s.projection.get(..i.checked_sub(1)?)?;
    if before.iter().any(|p| matches!(p, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) {
        return None;
    }
    match s.projection.get(i - 1)? {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.clone()),
        SelectItem::UnnamedExpr(Expr::Identifier(n)) => Some(n.clone()),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ns)) => ns.last().cloned(),
        _ => None,
    }
}

pub(crate) fn function_name(f: &Function) -> String { f.name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.to_lowercase()).unwrap_or_default() }

fn args(f: &Function) -> Vec<&Expr> {
    match &f.args {
        FunctionArguments::List(l) => l.args.iter().filter_map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        }).collect(),
        _ => vec![],
    }
}

/// SQL Server's and Snowflake's `string_agg(x, sep) WITHIN GROUP (ORDER BY y)` (`listagg` too, which is `string_agg` here):
/// the ORDER BY is the aggregate's own, as `string_agg(x, sep ORDER BY y)` takes it. And Postgres's `mode() WITHIN GROUP
/// (ORDER BY x)`, DuckDB's `mode(x)`. Other aggregates keep their WITHIN GROUP.
///
/// `quantile_cont(x, 0.5 ORDER BY y DESC)` gives a quantile of x's values, as DuckDB does, which reads only the direction of one
/// key: the planner took y's for them.
fn within_group(f: &mut Function) -> Result<()> {
    let n = function_name(f);
    if let (true, FunctionArguments::List(FunctionArgumentList { args, clauses, .. })) = (QUANTILES.contains(&n.as_str()), &mut f.args) {
        let ordered = clauses.iter().position(|c| matches!(c, FunctionArgumentClause::OrderBy(_)));
        if let (Some(at), [FunctionArg::Unnamed(FunctionArgExpr::Expr(x)), _, ..]) = (ordered, &args[..]) {
            match &mut clauses[at] {
                FunctionArgumentClause::OrderBy(by) if by.len() == 1 => by[0].expr = x.clone(),
                _ => drop(clauses.remove(at)),
            }
        }
    }
    if n == "mode" && f.within_group.len() == 1 && args(f).is_empty() {
        // (the first of the values that tie, by the order it says: with DESC the greatest, which `spark_mode` reads so; or the least)
        if f.within_group[0].options.asc == Some(false) {
            f.name = ObjectName::from(vec![Ident::new("spark_mode")]);
            return Ok(());
        }
        let x = f.within_group.remove(0).expr;
        f.args = FunctionArguments::List(FunctionArgumentList { duplicate_treatment: None, args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(x))], clauses: vec![] });
        return Ok(());
    }
    if f.within_group.is_empty() || !matches!(n.as_str(), "string_agg" | "listagg") {
        return Ok(());
    }
    let FunctionArguments::List(list) = &mut f.args else { return Err(crate::codes::coded("42601", format!("{n}(x, sep) WITHIN GROUP (ORDER BY y): the arguments come first"))) };
    if list.clauses.iter().any(|c| matches!(c, FunctionArgumentClause::OrderBy(_))) {
        return Err(crate::codes::coded("42601", format!("{n}: an ORDER BY among its arguments and one in WITHIN GROUP: write one of them")));
    }
    list.clauses.push(FunctionArgumentClause::OrderBy(std::mem::take(&mut f.within_group)));
    f.name = ObjectName::from(vec![Ident::new("string_agg")]);
    Ok(())
}

/// MySQL's and DuckDB's `group_concat(x [ORDER BY …] [SEPARATOR ', '])`, and DuckDB's `group_concat(x, sep)` and
/// `listagg(x[, sep])`: `string_agg(x, ', ' [ORDER BY …])`, its separator `,` when none is given, `string_agg(x)`'s too.
fn group_concat(f: &mut Function) {
    if !matches!(function_name(f).as_str(), "group_concat" | "listagg" | "string_agg") {
        return;
    }
    let FunctionArguments::List(l) = &mut f.args else { return };
    if l.args.len() == 2 {
        f.name = ObjectName::from(vec![Ident::new("string_agg")]);
    }
    if l.args.len() != 1 {
        return;
    }
    let sep = l.clauses.iter().position(|c| matches!(c, FunctionArgumentClause::Separator(_))).map(|i| l.clauses.remove(i));
    let sep = match sep {
        Some(FunctionArgumentClause::Separator(v)) => Expr::Value(v),
        _ => expr("','").expect("a literal"),
    };
    l.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(sep)));
    f.name = ObjectName::from(vec![Ident::new("string_agg")]);
}

/// BigQuery's `array_agg(x ORDER BY y LIMIT n)`: the first `n` of the list, `array_slice(array_agg(x ORDER BY y), 1, n)`.
fn array_agg_limit(f: &mut Function) -> Option<String> {
    if function_name(f) != "array_agg" {
        return None;
    }
    let FunctionArguments::List(l) = &mut f.args else { return None };
    let i = l.clauses.iter().position(|c| matches!(c, FunctionArgumentClause::Limit(_)))?;
    let FunctionArgumentClause::Limit(n) = l.clauses.remove(i) else { return None };
    Some(format!("array_slice({}, 1, {})", crate::text::print(&*f), Printed(&n)))
}

/// A list of text literals, `['a', 'b']` or the `make_array('a', 'b')` it is written as: the texts, or None.
fn literal_texts(e: &Expr) -> Option<Vec<String>> {
    let items: Vec<&Expr> = match e {
        Expr::Array(a) => a.elem.iter().collect(),
        Expr::Function(f) if function_name(f) == "make_array" => Some(args(f)).filter(|a| matches!(&f.args, FunctionArguments::List(l) if l.args.len() == a.len()))?, // (each argument a plain one)
        _ => return None,
    };
    items.into_iter().map(|i| string_of(i).map(str::to_string)).collect()
}

pub(crate) fn string_of(e: &Expr) -> Option<&str> { crate::untyped::quoted(e) }

/// A date part as DuckDB, Snowflake and SQL Server spell it (`'day'`, `dd`, `HOURS`): its name in `date_trunc`, or
/// None for any other expression. A string that isn't a part is refused by name, and so are the letters the databases
/// read apart: `m` (DuckDB's minute, SQL Server's month), `y` (DuckDB's year, SQL Server's day of the year) and `w`
/// (DuckDB's week, SQL Server's weekday).
pub(crate) fn part_word(e: &Expr, call: &str) -> Result<Option<&'static str>> {
    let (w, word) = match e {
        Expr::Identifier(i) if i.quote_style.is_none() => (i.value.to_lowercase(), true),
        _ => match string_of(e) {
            Some(s) => (s.trim().to_lowercase(), false),
            None => return Ok(None),
        },
    };
    match pondra_base::date_diff::part_named(&w, call)? {
        None if !word => Err(pondra_base::date_diff::no_part(&w, call).into()),
        part => Ok(part),
    }
}

/// Whose format codes a `strftime` or `strptime` takes.
#[derive(Clone, Copy, PartialEq)]
enum Codes {
    DuckDb,
    Sqlite,
}
use Codes::{DuckDb, Sqlite};

/// A format in DuckDB's codes (or SQLite's) as chrono's, which `to_char` and `to_timestamp` read. Most are the same;
/// DuckDB's `%f` is microseconds, `%g` milliseconds and `%n` nanoseconds (chrono's `%6f`, `%3f`, `%9f`), its `%c` and
/// `%x` ISO's date and time; SQLite's `%f` is the seconds with their milliseconds. A code the other database hasn't is
/// refused by name (22023), as DuckDB refuses it.
fn strftime_codes(f: &str, from: Codes, call: &str) -> Result<String> {
    const SAME: &str = "aAwdbhBmyYHIpMSjUWXGVuzZ";
    const SQLITE_TOO: &str = "eFkPlRsTg";
    let (mut out, mut chars) = (String::new(), f.chars().peekable());
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let dash = chars.next_if_eq(&'-').is_some();
        let k = chars.next().unwrap_or('%');
        let code = match (from, k) {
            (_, '%') => "%%".to_string(),
            (DuckDb, 'f') => "%6f".into(),
            (DuckDb, 'g') => "%3f".into(),
            (DuckDb, 'n') => "%9f".into(),
            (DuckDb, 'c') => "%Y-%m-%d %H:%M:%S".into(),
            (DuckDb, 'x') => "%Y-%m-%d".into(),
            (Sqlite, 'f') => "%S%.3f".into(),
            (_, k) if SAME.contains(k) || (from == Sqlite && SQLITE_TOO.contains(k)) => format!("%{}{k}", if dash { "-" } else { "" }),
            (_, k) => {
                let whose = if from == DuckDb { "DuckDB's" } else { "SQLite's" };
                return Err(crate::codes::coded("22023", format!("{call}: %{}{k} isn't one of {whose} format codes (%Y %m %d %H %M %S %f, …)", if dash { "-" } else { "" })));
            }
        };
        out += &code;
    }
    Ok(out)
}

/// DuckDB's `strftime(ts, '%Y-%m')` (SQLite's `strftime('%Y', ts)` too), `strptime(text, format)`, `epoch(ts)` and
/// `regexp_extract(s, pattern[, group[, flags]])` (the group's text, '' with no match); `date_diff(part, a, b)` (also
/// `datediff`: Snowflake's and SQL Server's), the part boundaries from `a` to `b` as DuckDB counts them (a week is 7 of
/// the days between, whole ones); `dateadd(part, n, ts)` (Snowflake's and SQL Server's, and `timestampadd`); `date_add(ts, INTERVAL …)` and
/// `date_sub` (DuckDB's and MySQL's). The text each is, or None: Spark's own `date_add(d, n)` and `datediff(end, start)`
/// stay as they are, `date_add`'s days as an INT (a literal is a BIGINT, which Spark's doesn't take).
fn dates(name: &str, a: &[&Expr]) -> Result<Option<String>> {
    // (each argument as the front reads it back, for the text a rewrite writes: `Printed`)
    let t: Vec<Printed> = a.iter().map(|e| Printed(e)).collect();
    Ok(Some(match (name, a.len()) {
        // (each format's codes as chrono's: DuckDB's `%f` is microseconds, SQLite's seconds with milliseconds)
        // (a format with no code is its text, as DuckDB writes it: `to_char` would read it as a Postgres template, where
        // `strftime(d, 'day')` is `sunday`; DuckDB refuses an empty format)
        ("strftime", 2) => {
            let (x, chrono) = match (string_of(a[0]), string_of(a[1])) {
                (_, Some("")) => return Err(crate::codes::coded("22023", format!("{name}: the format is empty"))),
                (Some(f), None) if f.contains('%') => (&t[1], strftime_codes(f, Sqlite, name)?),
                (_, Some(f)) => (&t[0], strftime_codes(f, DuckDb, name)?),
                _ => return Ok(Some(format!("to_char({}, {})", t[0], t[1]))),
            };
            match chrono.contains('%') {
                true => format!("to_char({x}, {})", quote(&chrono)),
                false => format!("CASE WHEN ({x}) IS NULL THEN NULL ELSE {} END", quote(&chrono)),
            }
        }
        // (a literal format is read by `duck_strptime` (`try_strptime`: NULL where the text doesn't match), which fills the parts
        // a format leaves out; a format that is a column is Postgres's to_timestamp, and try_strptime's must be a literal)
        // (a list of literal formats, DuckDB's: the first that fits, in order. Each is read as the one-format form reads it;
        // strptime's last one errors where none fits, as DuckDB's does, and the others and try_strptime's are NULL there)
        ("strptime" | "try_strptime", 2) => match (string_of(a[1]), literal_texts(a[1])) {
            (Some(f), _) => format!("{}({}, {})", if name == "strptime" { "duck_strptime" } else { name }, t[0], quote(&strftime_codes(f, DuckDb, name)?)),
            (None, Some(fs)) if !fs.is_empty() => {
                let last = fs.len() - 1;
                let mut tries = Vec::new();
                for (i, f) in fs.iter().enumerate() {
                    let codes = quote(&strftime_codes(f, DuckDb, name)?);
                    tries.push(match name == "strptime" && i == last {
                        true => format!("duck_strptime({}, {codes})", t[0]),
                        false => format!("try_strptime({}, {codes})", t[0]),
                    });
                }
                match tries.len() {
                    1 => tries.remove(0),
                    _ => format!("coalesce({})", tries.join(", ")),
                }
            }
            _ if name == "strptime" => format!("to_timestamp({}, {})", t[0], t[1]),
            _ => return Err(crate::codes::coded("0A000", "try_strptime(s, format): the format is a literal, as DuckDB's codes are read")),
        },
        ("epoch", 1) => format!("date_part('epoch', {})", t[0]),
        ("regexp_extract", 2..=4) => {
            // (the third argument a group's number, DuckDB's list of names for a struct of groups, or the options when it
            // is text: `regexp_extract(s, p, 'i')` is the whole match, case aside)
            let (group, names, flags) = match (a.get(2), a.get(3)) {
                (None, _) => (1, None, None),
                (Some(Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. })), f) => match n.parse::<u64>() {
                    Ok(g) => (g + 1, None, f),
                    Err(_) => return Ok(None),
                },
                (Some(o), None) if string_of(o).is_some() => (1, None, Some(o)),
                (Some(l), f) => match literal_texts(l) {
                    Some(names) => (1, Some(names), f),
                    None => return Ok(None),
                },
            };
            // (a NULL pattern is a NULL answer, as a NULL text is)
            let (pattern, given) = match string_of(a[1]) {
                Some(p) => (quote(&format!("({p})")), format!("({}) IS NOT NULL", t[0])), // (the whole match is the first group: the pattern's own come after)
                None => (format!("('(' || {} || ')')", t[1]), format!("({}) IS NOT NULL AND ({}) IS NOT NULL", t[0], t[1])), // (`||`, as concat would read a NULL as '')
            };
            let flags = flags.map(|f| format!(", {}", Printed(f))).unwrap_or_default();
            let at = |g: usize| format!("coalesce(regexp_match({s}, {pattern}{flags})[{g}], CASE WHEN {given} THEN '' END)", s = t[0]);
            let Some(names) = names else { return Ok(Some(at(group as usize))) };
            // (a struct of the groups by those names, each `''` where nothing matches, NULL for a NULL text)
            if let Some(groups) = string_of(a[1]).and_then(|p| regex::Regex::new(p).ok()).map(|r| r.captures_len() - 1) {
                if names.len() > groups {
                    return Err(crate::codes::coded("22023", format!("regexp_extract: the pattern has {groups} groups for {} names", names.len())));
                }
            }
            let fields: Vec<String> = names.iter().enumerate().map(|(i, n)| format!("{}, {}", quote(n), at(i + 2))).collect();
            format!("CASE WHEN {given} THEN named_struct({}) END", fields.join(", "))
        }
        ("date_diff" | "datediff", 3) => {
            let part = part_word(a[0], name)?; // (None: a column of parts)
            // (the part a bare word: Snowflake's and SQL Server's DATEDIFF, which count week boundaries, from Monday in
            // Snowflake and from Sunday in SQL Server; DuckDB's `date_diff('week', …)` counts whole weeks)
            if part == Some("week") && matches!(a[0], Expr::Identifier(i) if i.quote_style.is_none()) {
                return Err(crate::codes::coded("22023", format!("{name}(week, a, b) counts Sundays crossed in SQL Server and Mondays in Snowflake, so it isn't guessed: date_diff('week', a, b) counts whole weeks, as DuckDB does, and date_diff('day', date_trunc('week', a), date_trunc('week', b)) / 7 the Mondays crossed")));
            }
            format!("pondra_date_diff({}, {}, {})", part.map_or_else(|| t[0].to_string(), quote), t[1], t[2])
        }
        ("dateadd" | "date_add" | "timestampadd" | "timeadd", 3) => {
            let Some(part) = part_word(a[0], name)? else { return Ok(None) };
            let (n, one) = match part {
                "quarter" => (format!("CAST({} AS BIGINT) * 3", t[1]), "month"),
                "week" => (format!("CAST({} AS BIGINT) * 7", t[1]), "day"),
                p => (format!("CAST({} AS BIGINT)", t[1]), p),
            };
            format!("({}) + {n} * INTERVAL '1 {one}'", t[2])
        }
        ("date_subtract", 2) => format!("({}) - ({})", t[0], t[1]), // (Postgres's: of an interval alone)
        ("date_add" | "date_sub", 2) if an_interval(a[1]) => format!("({}) {} {}", t[0], if name == "date_add" { "+" } else { "-" }, t[1]),
        ("date_add" | "date_sub", 2) if !matches!(a[1], Expr::Cast { .. }) => format!("{name}({}, CAST({} AS INT))", t[0], t[1]),
        _ => return Ok(None),
    }))
}

/// The items of a list written out in a statement, as an IN's: `ARRAY['a', 'b']`, `[1, 2]`, and what drivers send for an array,
/// `'{1,2}'::int4[]`. None for one with a NULL in it, with nothing or with very many, and one of a type that reads its items by
/// more than what they say (`'{…}'::uuid[]`).
fn listed(list: &Expr) -> Option<Vec<Expr>> {
    let whole = |e: &Expr| {
        let e = match e { Expr::UnaryOp { op: UnaryOperator::Minus, expr } => expr, e => e };
        matches!(e, Expr::Value(v) if matches!(&v.value, Value::Number(n, _) if n.bytes().all(|b| b.is_ascii_digit())))
    };
    let text = |e: &Expr| matches!(e, Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_)));
    let said = |s: &str| crate::casts::list_literal(s).ok()?.into_iter().collect::<Option<Vec<_>>>();
    let quoted = |s: String| Expr::value(Value::SingleQuotedString(s));
    let items = match list {
        Expr::Nested(inner) => listed(inner)?,
        Expr::Array(a) if a.elem.iter().all(whole) || a.elem.iter().all(text) => a.elem.clone(),
        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. }) => said(s)?.into_iter().map(quoted).collect(),
        Expr::Cast { expr, data_type: DataType::Array(ArrayElemTypeDef::SquareBracket(of, None)), format: None, .. } => {
            let texts = literal_texts(expr).or_else(|| said(string_of(expr)?))?;
            let most = match **of {
                DataType::Int2(None) | DataType::SmallInt(None) => i16::MAX as i64,
                DataType::Int4(None) | DataType::Int(None) | DataType::Integer(None) => i32::MAX as i64,
                DataType::Int8(None) | DataType::BigInt(None) => i64::MAX,
                DataType::Text | DataType::Varchar(None) => 0, // (texts)
                _ => return None,
            };
            let item = |s: String| match (most, s.parse::<i64>()) {
                (0, _) => Some(Expr::Cast { kind: CastKind::DoubleColon, expr: Box::new(quoted(s)), data_type: DataType::Text, array: false, format: None }),
                (most, Ok(n)) if (-most..=most).contains(&n) => Some(match n < 0 {
                    true => Expr::UnaryOp { op: UnaryOperator::Minus, expr: Box::new(number(-n)) },
                    false => number(n),
                }),
                _ => None,
            };
            texts.into_iter().map(item).collect::<Option<_>>()?
        }
        _ => return None,
    };
    (1..=200).contains(&items.len()).then_some(items)
}

/// `x = ANY(list)` and `x <> ALL(list)` over a list written out (`listed`) as the IN and the NOT IN they are, which is planned
/// and looked up by its key as one. None for any other expression.
fn as_an_in(e: &Expr) -> Option<Expr> {
    let (left, list, negated) = match e {
        Expr::AnyOp { left, compare_op: BinaryOperator::Eq, right, .. } => (left, right, false),
        Expr::AllOp { left, compare_op: BinaryOperator::NotEq, right } => (left, right, true),
        _ => return None,
    };
    Some(Expr::InList { expr: left.clone(), list: listed(list)?, negated })
}

/// Every such list in `s` as its IN (`as_an_in`): whether there was one. Ahead of what reads an IN's strings as the column they are
/// compared with does (`pg_trace::rewrite`): `id = ANY('{A0EE…}')` finds `a0ee…`.
pub(crate) fn lists_as_ins(s: &mut Statement) -> bool {
    let mut any = false;
    let _ = crate::walk::visit_expressions_mut(s, |e| {
        if let Some(it) = as_an_in(e) {
            *e = it;
            any = true;
        }
        ControlFlow::<()>::Continue(())
    });
    any
}

/// `x op ANY(list)` and `x op ALL(list)` over a list as `pondra_any(x, list, op)` and `pondra_all(x, list, op)` (`any_of`), or as an
/// IN (`as_an_in`), and `x LIKE ANY (…)`, whose patterns are a list too: an array, or written one after another as Snowflake's. None
/// over a subquery's rows, which DataFusion plans, and for an operator it refuses by name.
fn over_a_list(e: &Expr) -> Option<Expr> {
    use datafusion::sql::sqlparser::ast::Array;
    let rows = |list: &Expr| {
        let mut list = list;
        while let Expr::Nested(inner) = list {
            list = inner;
        }
        matches!(list, Expr::Subquery(_))
    };
    let call = |name: &str, x: &Expr, list: Expr, op: &str| templated(&format!("{name}($_1, $_2, '{op}')"), &[x.clone(), list]);
    if let Some(it) = as_an_in(e) {
        return Some(it);
    }
    match e {
        Expr::AnyOp { left, compare_op, right, .. } | Expr::AllOp { left, compare_op, right } if !rows(right) => {
            use BinaryOperator as B;
            let any = matches!(e, Expr::AnyOp { .. });
            let op = match compare_op {
                B::Eq => "=",
                B::NotEq => "<>",
                B::Lt => "<",
                B::LtEq => "<=",
                B::Gt => ">",
                B::GtEq => ">=",
                _ => return None,
            };
            Some(call(if any { "pondra_any" } else { "pondra_all" }, left, (**right).clone(), op))
        }
        Expr::Like { any, negated, expr, pattern, escape_char: None } | Expr::ILike { any, negated, expr, pattern, escape_char: None } if !rows(pattern) => {
            // (the parser knows LIKE ANY; `ALL (…)` and `SOME (…)` it reads as calls)
            let (name, mut patterns) = match &**pattern {
                Expr::Tuple(many) if *any => ("pondra_any", many.clone()),
                Expr::Nested(one) if *any => ("pondra_any", vec![(**one).clone()]),
                list if *any => ("pondra_any", vec![list.clone()]),
                Expr::Function(f) if function_name(f) == "all" => ("pondra_all", args(f).into_iter().cloned().collect()),
                Expr::Function(f) if function_name(f) == "some" => ("pondra_any", args(f).into_iter().cloned().collect()),
                _ => return None,
            };
            if patterns.iter().any(rows) {
                return None;
            }
            // (one text is a pattern, unless it is an array's text: `LIKE ANY ('{a%,b%}')`)
            let text = |e: &Expr| matches!(e, Expr::Value(v) if !matches!(&v.value, Value::SingleQuotedString(s) if s.starts_with('{')));
            let list = if patterns.len() == 1 && !text(&patterns[0]) { patterns.swap_remove(0) } else { Expr::Array(Array { elem: patterns, named: true }) };
            let word = if matches!(e, Expr::Like { .. }) { "like" } else { "ilike" };
            Some(call(name, expr, list, &if *negated { format!("not {word}") } else { word.into() }))
        }
        _ => None,
    }
}

/// `e` with its calls as the front writes them for the engine (`expression`). One it refuses is left as it stands: the front
/// refuses the statement that has it.
pub(crate) fn calls_written(e: &mut Expr) {
    let _ = crate::walk::visit_expressions_mut(e, |x| {
        let _ = expression(x);
        ControlFlow::<()>::Continue(())
    });
}

/// One expression's own forms (a call's FILTER goes with what it is written as: `dropped_clauses`).
fn expression(e: &mut Expr) -> Result<()> {
    let filtered = match e {
        Expr::Function(f) => f.filter.clone().map(|only| (crate::text::object(&f.name), only)),
        _ => None,
    };
    respelt(e)?;
    filtered.map_or(Ok(()), |(name, only)| crate::dropped_clauses::kept(&name, &only, e))
}

fn respelt(e: &mut Expr) -> Result<()> {
    // (`x = ANY(list)`, `x <> ALL(list)`, `x LIKE ANY (…)`: `any_of`)
    if let Some(call) = over_a_list(e) {
        *e = call;
        return Ok(());
    }
    if let Expr::Like { pattern, escape_char, .. } | Expr::ILike { pattern, escape_char, .. } = e {
        return like_escape(pattern, escape_char);
    }
    // (`ok IS DISTINCT FROM 'yes'`: the text is no NULL, so it is `(ok = 'yes') IS NOT TRUE`, and `quoted` reads the text)
    let unlike = matches!(e, Expr::IsDistinctFrom(..));
    if let Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) = e {
        let text = |e: &Expr| matches!(e, Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(_), .. }));
        if text(a) != text(b) {
            let form = if unlike { "($_1 = $_2) IS NOT TRUE" } else { "($_1 = $_2) IS TRUE" };
            *e = Expr::Nested(Box::new(templated(form, &[(**a).clone(), (**b).clone()])));
            return Ok(());
        }
    }
    // (SQL Server's `@@version`, which generic reads as a name: Pondra's version(); another `@@x` refused by name)
    if let Expr::Identifier(Ident { value, quote_style: None, .. }) = e {
        if let Some(name) = value.strip_prefix("@@") {
            ensure!(name.eq_ignore_ascii_case("version"), crate::codes::coded("0A000", format!("@@{name} is SQL Server's: Pondra's settings are SHOW {lower} / current_setting('{lower}')", lower = name.to_lowercase())));
            *e = templated("version()", &[]);
            return Ok(());
        }
    }
    // (Postgres's and DuckDB's `~x`, bitwise NOT, which DataFusion's SQL has no operator for: `pondra_bit_not`, in x's type)
    if let Expr::UnaryOp { op: UnaryOperator::BitwiseNot, expr } = e {
        *e = templated("pondra_bit_not($_1)", &[(**expr).clone()]);
        return Ok(());
    }
    if let Expr::Interval(i) = e {
        if let Some(read) = interval_of(i)? {
            *e = read;
            return Ok(());
        }
    }
    // (DataFusion's planner puts the sign in the text, so `-INTERVAL '1 day 2 hours'` lost it past the first field: in
    // parentheses it is negated whole, as every database has it)
    if let Expr::UnaryOp { op: UnaryOperator::Minus, expr } = e {
        if matches!(&**expr, Expr::Interval(_)) {
            let interval = std::mem::replace(&mut **expr, Expr::value(Value::Null));
            **expr = Expr::Nested(Box::new(interval));
            return Ok(());
        }
    }
    // (Postgres's `(start, end) OVERLAPS (start, end)`: a function of the four, `duck_dates::Overlaps`)
    if let Expr::BinaryOp { left, op: BinaryOperator::Overlaps, right } = e {
        let [Expr::Tuple(l), Expr::Tuple(r)] = [&**left, &**right] else { return Err(crate::codes::coded("42601", "OVERLAPS compares two pairs: (start, end) OVERLAPS (start, end)")) };
        let [a, b, c, d]: [Expr; 4] = [&l[..], &r[..]].concat().try_into().map_err(|_| crate::codes::coded("42601", "wrong number of parameters on a side of OVERLAPS: (start, end) OVERLAPS (start, end)"))?;
        *e = templated("pondra_overlaps($_1, $_2, $_3, $_4)", &[a, b, c, d]);
        return Ok(());
    }
    // (`x AT TIME ZONE z`, which DataFusion plans as a cast to x's zone and not as Postgres answers: `pondra_at_time_zone(x, z)`)
    if let Expr::AtTimeZone { timestamp, time_zone } = e {
        *e = templated("pondra_at_time_zone($_1, $_2)", &[(**timestamp).clone(), (**time_zone).clone()]);
        return Ok(());
    }
    // (DuckDB's `a // b`: a whole number of two whole numbers, toward zero, and a plain division of any other two, which is
    // Postgres's `/`: -7 // 2 is -3, 7.5 // 2 is 3.75, as DuckDB answers)
    if let Expr::BinaryOp { op: op @ BinaryOperator::DuckIntegerDivide, .. } = e {
        *op = BinaryOperator::Divide;
        return Ok(());
    }
    // (a number no decimal holds, `1e308` or `1e-200`, is the float its text is, as DuckDB reads it: DataFusion refuses it;
    // `1e40` its digits)
    if let Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) = e {
        if let Some(text) = past_decimal(n)? {
            *e = expr(&text)?;
            return Ok(());
        }
    }
    if let Some(text) = typed_literal(e)? {
        *e = grouped(expr(&text)?); // (a literal in Postgres's spelling, as the expression DataFusion reads)
        return Ok(());
    }
    if let Some(text) = json_arrow(e)? {
        *e = grouped(expr(&text)?);
        return Ok(());
    }
    // (a slice with a bound left out, `l[:2]`, `l[2:]`, as DuckDB and Postgres read it: from the first, to the last)
    if let Expr::CompoundFieldAccess { access_chain, .. } = e {
        for a in access_chain.iter_mut() {
            if let AccessExpr::Subscript(Subscript::Slice { lower_bound, upper_bound, .. }) = a {
                if lower_bound.is_none() {
                    *lower_bound = Some(expr("1")?);
                }
                if upper_bound.is_none() {
                    *upper_bound = Some(expr("-1")?);
                }
            }
        }
    }
    match e {
        // (Postgres's `N'…'`, the standard's national character string: a string, as Postgres reads it)
        Expr::Value(ValueWithSpan { value: v @ Value::NationalStringLiteral(_), .. }) => {
            let Value::NationalStringLiteral(s) = std::mem::replace(v, Value::Null) else { unreachable!() };
            *v = Value::SingleQuotedString(s);
        }
        // (`LAMBDA (x): …`, which GenericDialect reads as a call of lambda and a path, so no hook is asked for it: DuckDB
        // refuses it too, as its LAMBDA's names have no parentheses)
        Expr::JsonAccess { value, .. } if matches!(&**value, Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("lambda")) => {
            let Expr::Function(f) = &**value else { unreachable!() };
            let names = match &f.args {
                FunctionArguments::List(l) => l.args.iter().map(|a| a.to_string()).collect::<Vec<_>>().join(", "),
                _ => "x".to_string(),
            };
            return Err(crate::codes::coded("42601", format!("a LAMBDA's names take no parentheses: LAMBDA {names}: …")));
        }
        // (Snowflake's `payload:page::STRING`: DataFusion can't plan it, and Pondra's JSON is text, so it is refused with
        // the forms that read it: `->>` for a key, json_extract_string for a path. The path is written as it was)
        Expr::JsonAccess { value, path } => {
            let steps: String = path.path.iter().map(json_step).collect();
            let first = match path.path.first() {
                Some(JsonPathElem::Dot { key, .. }) => key.clone(),
                Some(elem) => format!("${}", json_step(elem)),
                None => String::new(),
            };
            return Err(crate::codes::coded("0A000", format!("{value}{path} is Snowflake's path: Pondra's JSON is text, read with {value}->>'{first}' or json_extract_string({value}, '${steps}')")));
        }
        // `({'a': 1}).a`, `f(x).a`: a field of a struct that isn't a column, as `…['a']`
        Expr::CompoundFieldAccess { root, access_chain } if !matches!(**root, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => {
            for a in access_chain.iter_mut() {
                if let AccessExpr::Dot(Expr::Identifier(i)) = a {
                    *a = AccessExpr::Subscript(Subscript::Index { index: expr(&quote(&i.value))? });
                }
            }
        }
        // (SQL Server's `CONVERT(INT, x)` and MySQL's `CONVERT(x, SIGNED)` put the type on either side, so neither is
        // guessed: CAST names it one way. A `TRY_CONVERT(type, 'literal')` the parser reads as a call is `dialect_fns`')
        Expr::Convert { is_try, .. } => {
            let (name, cast) = if *is_try { ("TRY_CONVERT", "TRY_CAST") } else { ("CONVERT", "CAST") };
            return Err(crate::codes::coded("0A000", format!("{name}(…) puts the type first in SQL Server and last in MySQL, so it isn't guessed: write {cast}(x AS type)")));
        }
        Expr::Function(f) => {
            // (BigQuery's `SAFE.f(…)`, its NULL-on-error prefix, which Pondra doesn't have: a name of two parts, the first `safe`)
            if let [first, last] = f.name.0.as_slice() {
                if first.as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case("safe")) {
                    let name = last.as_ident().map(|i| i.value.to_uppercase()).unwrap_or_default();
                    return Err(crate::codes::coded("0A000", format!("SAFE.{name}(…) is BigQuery's NULL-on-error prefix, which Pondra doesn't have: TRY_CAST(x AS type) is NULL where a cast fails, and SAFE_DIVIDE(a, b) where b is 0")));
                }
            }
            within_group(f)?;
            group_concat(f);
            if let Some(text) = array_agg_limit(f) {
                *e = grouped(expr(&text)?);
                return Ok(());
            }
            let n = function_name(f);
            let a = args(f);
            // (other databases' names for Pondra's functions, a plain call: unqualified (BigQuery's `SAFE.` and a schema's own
            // function are left as written), no OVER, FILTER, DISTINCT or named argument)
            let plain = f.name.0.len() == 1 && f.over.is_none() && f.filter.is_none() && match &f.args {
                FunctionArguments::List(l) => l.args.len() == a.len() && l.duplicate_treatment.is_none() && l.clauses.is_empty(),
                FunctionArguments::None => true,
                FunctionArguments::Subquery(_) => false,
            };
            if plain {
                if let Some(text) = crate::dialect_fns::call(&n, &a)? {
                    *e = grouped(expr(&text)?);
                    return Ok(());
                }
            }
            match (n.as_str(), a.len()) {
                // (DuckDB's `TRY(x)`, NULL where x fails: around a cast, as it is mostly written, TRY_CAST; around anything else,
                // a lambda `tried::Tried` works out row by row where the batch fails)
                ("try", 1) if f.name.0.len() == 1 && f.over.is_none() => match a[0] {
                    Expr::Cast { kind: CastKind::Cast | CastKind::DoubleColon, expr: x, data_type, array, format } => {
                        *e = Expr::Cast { kind: CastKind::TryCast, expr: x.clone(), data_type: data_type.clone(), array: *array, format: format.clone() };
                    }
                    x => *e = grouped(expr(&format!("pondra_try(NULL, __tried -> ({}))", crate::text::print(x)))?), // (as the front reads it back: a literal holding '' keeps its value)
                },
                // (DuckDB's `arg_max(arg, val)` (max_by, argmax; and the min's): the arg at the greatest val, the rows with a NULL
                // arg or val left out; `arg_max_null` keeps a NULL arg, `arg_max_nulls_last` a NULL val too, sorted last. With an
                // n, `arg_max(arg, val, n)` and `max(x, n)`, the n greatest, a list, the first first)
                ("max" | "min", 2)
                | ("max_by" | "arg_max" | "argmax" | "min_by" | "arg_min" | "argmin" | "arg_max_nulls_last" | "arg_min_nulls_last", 2 | 3)
                | ("arg_max_null" | "arg_min_null", 2) => {
                    let many = a.len() == 3 || matches!(n.as_str(), "max" | "min");
                    let hint = if many { "use the n greatest or least in a GROUP BY, and join them to the rows" } else { "use the window's form, first_value(a) OVER (… ORDER BY b DESC)" };
                    // (over a whole partition it is the first of the partition by the same order)
                    let whole = match &f.over {
                        None => None,
                        Some(WindowType::WindowSpec(w)) if !many && w.window_name.is_none() && w.order_by.is_empty() && w.window_frame.is_none() => Some(match w.partition_by.as_slice() {
                            [] => String::new(),
                            by => format!("PARTITION BY {}", by.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")),
                        }),
                        Some(_) => return Err(crate::codes::coded("0A000", format!("{n}(…) OVER (…): {hint}"))),
                    };
                    let once = matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment == Some(DuplicateTreatment::Distinct));
                    ensure!(!once || a.len() == 2, crate::codes::coded("0A000", format!("{n}(DISTINCT …, n): select the distinct rows in a subquery")));
                    let desc = n.starts_with("max") || n.starts_with("arg_max") || n == "argmax";
                    let (x, by) = (crate::text::print(a[0]), crate::text::print(if matches!(n.as_str(), "max" | "min") { a[0] } else { a[1] }));
                    let mut only: Vec<String> = f.filter.iter().map(|w| format!("({})", Printed(w))).collect();
                    if !n.ends_with("_nulls_last") {
                        only.push(format!("({by}) IS NOT NULL"));
                    }
                    if x != by && !n.ends_with("_null") && !n.ends_with("_nulls_last") {
                        only.push(format!("({x}) IS NOT NULL"));
                    }
                    let order = format!("{by} {} NULLS LAST", if desc { "DESC" } else { "ASC" });
                    let only = only.join(" AND ");
                    let filter = if only.is_empty() { String::new() } else { format!(" FILTER (WHERE {only})") };
                    let counts = if only.is_empty() { "true" } else { &only };
                    *e = grouped(expr(&match whole {
                        Some(parts) => format!("first_value(CASE WHEN {counts} THEN {x} END) OVER ({parts} ORDER BY CASE WHEN {counts} THEN 0 END NULLS LAST, {order} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"),
                        None if many => format!("array_slice(array_agg({}{x} ORDER BY {order}){filter}, 1, {})", if once { "DISTINCT " } else { "" }, Printed(a[a.len() - 1])),
                        None => format!("first_value({x} ORDER BY {order}){filter}"),
                    })?);
                }
                ("split", 2) => f.name = ObjectName::from(vec![Ident::new("string_split")]), // (DuckDB's: `dialect_fns`' string_split)
                // (DuckDB's names for what Pondra's functions do, the call as written otherwise: its ORDER BY, FILTER, OVER)
                ("first" | "arbitrary", 1) => f.name = ObjectName::from(vec![Ident::new("first_value")]),
                // (`any_value(x ORDER BY y)`, the first x that is not NULL by y, where DataFusion's any_value passes its ORDER BY by)
                ("any_value", 1) if f.over.is_none() && matches!(&f.args, FunctionArguments::List(l) if l.clauses.iter().any(|c| matches!(c, FunctionArgumentClause::OrderBy(_)))) => {
                    let some = format!("({}) IS NOT NULL", crate::text::print(a[0]));
                    let only = expr(&f.filter.iter().map(|w| format!("({}) AND ", Printed(w))).chain([some]).collect::<String>())?;
                    (f.name, f.filter) = (ObjectName::from(vec![Ident::new("first_value")]), Some(Box::new(only)));
                }
                ("sum_no_overflow", 1) => f.name = ObjectName::from(vec![Ident::new("sum")]),
                // (`count_if(x)` is `count` of a CASE that is 1 where x is true, so DISTINCT, FILTER and OVER stay as written)
                ("count_if" | "countif", 1) if f.name.0.len() == 1 => {
                    let case = expr(&format!("CASE WHEN {} THEN 1 END", crate::text::print(a[0])))?;
                    f.name = ObjectName::from(vec![Ident::new("count")]);
                    if let FunctionArguments::List(l) = &mut f.args {
                        l.args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(case))];
                    }
                }
                // (`regr_avgx(y, x)` is the mean of x over the rows where y is not NULL, and `regr_avgy` of y where x is: an `avg` of a CASE,
                // so an infinity or a NaN is the average it is, as DOUBLE; DISTINCT stays DataFusion's, as the pairs are not values)
                ("regr_avgx" | "regr_avgy", 2) if f.name.0.len() == 1 && matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment.is_none()) => {
                    let (value, cond) = if n == "regr_avgx" { (a[1], a[0]) } else { (a[0], a[1]) };
                    let case = expr(&format!("CASE WHEN ({}) IS NOT NULL THEN CAST(({}) AS DOUBLE) END", crate::text::print(cond), crate::text::print(value)))?;
                    f.name = ObjectName::from(vec![Ident::new("avg")]);
                    if let FunctionArguments::List(l) = &mut f.args {
                        l.args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(case))];
                    }
                }
                ("count_star", 0) => {
                    f.name = ObjectName::from(vec![Ident::new("count")]);
                    if let FunctionArguments::List(l) = &mut f.args {
                        l.args = vec![FunctionArg::Unnamed(FunctionArgExpr::Wildcard)];
                    }
                }
                // (DuckDB's alias(x): the name DuckDB gives the column x would have, as text: `x` for a column, `(x + 1)` for a binary operation)
                ("alias", 1) => {
                    let text = match a[0] {
                        Expr::BinaryOp { .. } => format!("({})", a[0]),
                        Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()).unwrap_or_default(),
                        x => x.to_string(),
                    };
                    *e = grouped(expr(&quote(&text))?);
                }
                ("last", 1) => f.name = ObjectName::from(vec![Ident::new("last_value")]),
                ("approx_count_distinct", 1) => f.name = ObjectName::from(vec![Ident::new("approx_distinct")]),
                ("mode", 1) => f.name = ObjectName::from(vec![Ident::new("spark_mode")]), // (the most frequent value, the least of a tie)
                // (Postgres's `make_interval(days => 5, hours => 2)`: each part in its place, 0 where it is left out)
                ("make_interval", _) if matches!(&f.args, FunctionArguments::List(l) if l.args.iter().any(|x| matches!(x, FunctionArg::Named { .. }))) => {
                    const PARTS: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
                    let FunctionArguments::List(l) = &mut f.args else { unreachable!() };
                    let (mut parts, mut names): ([Option<FunctionArgExpr>; 7], Vec<String>) = Default::default();
                    for (i, x) in std::mem::take(&mut l.args).into_iter().enumerate() {
                        let (place, value) = match x {
                            FunctionArg::Named { name, arg, .. } => {
                                let name = ident(&name);
                                if names.contains(&name) {
                                    return Err(crate::codes::coded("42601", format!("argument name \"{name}\" used more than once")));
                                }
                                names.push(name);
                                (PARTS.iter().position(|p| Some(*p) == names.last().map(String::as_str)), arg)
                            }
                            FunctionArg::Unnamed(arg) if names.is_empty() => (Some(i), arg),
                            FunctionArg::Unnamed(_) => return Err(crate::codes::coded("42601", "positional argument cannot follow named argument")),
                            _ => (None, FunctionArgExpr::Wildcard),
                        };
                        match place.and_then(|i| parts.get_mut(i)).filter(|part| part.is_none()) {
                            Some(part) => *part = Some(value),
                            None => return Err(crate::codes::coded("42883", format!("make_interval takes its parts in order, then by name, each once: {}", PARTS.join(", ")))),
                        }
                    }
                    l.args = parts.into_iter().map(|p| FunctionArg::Unnamed(p.unwrap_or_else(|| FunctionArgExpr::Expr(number(0))))).collect();
                }
                ("list_value" | "list_pack", _) => f.name = ObjectName::from(vec![Ident::new("make_array")]),
                ("list_min" | "list_avg" | "list_product", 1) => f.name = ObjectName::from(vec![Ident::new(n.replacen("list_", "array_", 1))]),
                // (DuckDB's sum and mean in floating point, a DOUBLE answer: its FILTER, OVER and DISTINCT kept)
                ("fsum" | "sumkahan" | "kahan_sum" | "favg", 1) => {
                    let x = format!("CAST({} AS DOUBLE)", Printed(a[0]));
                    f.name = ObjectName::from(vec![Ident::new(if n == "favg" { "avg" } else { "sum" })]);
                    if let FunctionArguments::List(l) = &mut f.args {
                        if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(v))) = l.args.first_mut() {
                            *v = expr(&x)?;
                        }
                    }
                }
                // (DuckDB's `struct_pack(a := 1, b := 'x')`, each field a named argument: named_struct('a', 1, 'b', 'x'))
                ("struct_pack", _) => {
                    let FunctionArguments::List(l) = &f.args else { bail!(crate::codes::coded("42601", "struct_pack(name := value, …): each field is a named argument")) };
                    let fields = l.args.iter().map(|x| match x {
                        FunctionArg::Named { name, arg: FunctionArgExpr::Expr(v), .. } => Ok(format!("{}, {}", quote(&name.value), Printed(v))),
                        _ => Err(crate::codes::coded("42601", "struct_pack(name := value, …): each field is a named argument, as struct_pack(a := 1, b := 'x')")),
                    }).collect::<Result<Vec<_>>>()?;
                    ensure!(!fields.is_empty(), crate::codes::coded("42601", "struct_pack(name := value, …): a struct has at least one field"));
                    *e = grouped(expr(&format!("named_struct({})", fields.join(", ")))?);
                }
                // (DuckDB's `struct_insert(s, b := 2)` and `struct_update(s, b := 2)`: each name a literal, `struct_insert(s, 'b', 2)`, as the function takes it)
                ("struct_insert" | "struct_update", _) if matches!(&f.args, FunctionArguments::List(l) if l.args.iter().any(|x| matches!(x, FunctionArg::Named { .. }))) => {
                    let FunctionArguments::List(l) = &f.args else { unreachable!() };
                    let parts = l.args.iter().enumerate().map(|(i, x)| match (i, x) {
                        (0, FunctionArg::Unnamed(FunctionArgExpr::Expr(s))) => Ok(crate::text::print(s)),
                        (_, FunctionArg::Named { name, arg: FunctionArgExpr::Expr(v), .. }) if i > 0 => Ok(format!("{}, {}", quote(&name.value), Printed(v))),
                        _ => Err(crate::codes::coded("42601", format!("{n}(s, name := value, …): the struct first, then each field a named argument"))),
                    }).collect::<Result<Vec<_>>>()?;
                    *e = grouped(expr(&format!("{n}({})", parts.join(", ")))?);
                }
                // (DuckDB's `unnest(x, max_depth := n)`, n levels of a list of lists, and `unnest(x, recursive := true)`, every
                // level: x flattened, once for each level after the first (a list of no lists is its own flatten) or to its
                // last (`unnest_deep`), and unnested once. With max_depth, recursive says nothing more, as in DuckDB)
                ("unnest", 1) if matches!(&f.args, FunctionArguments::List(l) if l.args.iter().any(|x| matches!(x, FunctionArg::Named { .. }))) => {
                    let FunctionArguments::List(l) = &f.args else { unreachable!() };
                    let (mut depth, mut every) = (None, false);
                    for x in &l.args {
                        let FunctionArg::Named { name, arg: FunctionArgExpr::Expr(v), .. } = x else { continue };
                        match (name.value.to_lowercase().as_str(), v) {
                            ("recursive", Expr::Value(ValueWithSpan { value: Value::Boolean(b), .. })) => every = *b,
                            ("recursive", Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. })) => every = n.parse::<f64>().is_ok_and(|n| n != 0.0),
                            ("max_depth", Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. })) => match n.parse::<u32>() {
                                Ok(n @ 1..) => depth = Some(n),
                                _ => return Err(crate::codes::coded("22023", format!("unnest's max_depth is a whole number of levels, from 1: not {n}"))),
                            },
                            _ => return Err(crate::codes::coded("42601", format!("unnest(x, …) takes recursive := true or false, and max_depth := n: not {x}"))),
                        }
                    }
                    let x = crate::text::print(a[0]);
                    let inner = match depth {
                        Some(n) => (1..n).fold(x, |x, _| format!("flatten({x})")),
                        None if every => format!("pondra_unnest_deep({x})"),
                        None => x,
                    };
                    if let FunctionArguments::List(l) = &mut f.args {
                        l.args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(expr(&inner)?))];
                    }
                }
                // (DuckDB's dates and patterns, and the part-first DATEDIFF and DATEADD of Snowflake and SQL Server: `dates`)
                ("strftime" | "strptime" | "try_strptime" | "epoch" | "regexp_extract" | "date_diff" | "datediff" | "dateadd" | "date_add" | "date_sub" | "date_subtract" | "timestampadd" | "timeadd", _) => {
                    if let Some(text) = dates(&n, &a)? {
                        *e = grouped(expr(&text)?);
                    }
                }
                ("list", 1) => f.name = ObjectName::from(vec![Ident::new("array_agg")]), // (DuckDB's name for it)
                ("printf", _) if cfg!(feature = "spark") => f.name = ObjectName::from(vec![Ident::new("pondra_printf")]),
                ("apply" | "list_apply" | "array_apply", 2) => f.name = ObjectName::from(vec![Ident::new("array_transform")]),
                ("filter", 2) if matches!(a[1], Expr::BinaryOp { op: BinaryOperator::Arrow, .. }) => f.name = ObjectName::from(vec![Ident::new("array_filter")]),
                ("transform", 2) if matches!(a[1], Expr::BinaryOp { op: BinaryOperator::Arrow, .. }) => f.name = ObjectName::from(vec![Ident::new("array_transform")]), // (Spark's `transform(arr, x -> …)`)
                // (Spark's get_json_object and BigQuery's json_extract_scalar give a string, as json_as_text does)
                // (DuckDB's grammar for the first four; Spark's and BigQuery's, and json_extract_path_text's, keep the one they had)
                ("json_extract" | "json_extract_string" | "json_extract_path_text" | "json_value" | "get_json_object" | "json_extract_scalar", 2) => {
                    let duck = !matches!(n.as_str(), "get_json_object" | "json_extract_scalar" | "json_extract_path_text");
                    let text = json_call(&n, a[0], a[1], duck)?;
                    *e = grouped(expr(&text)?);
                }
                // (Postgres's bytea-only functions read a string literal as their first argument as a bytea, of any
                // arity: `sha256('\x01')` hashes the byte 0x01, and `encode('\x01', 'hex')` is `01`, as Postgres does;
                // a column or any other expression is left as it is)
                (fname, _) if TAKES_BYTEA.contains(&fname) => {
                    if let Some(s) = a.first().and_then(|e| string_of(e)) {
                        let bytes = crate::pg_bytea::parse(s).map_err(|e| crate::codes::coded(e.code, e.message))?;
                        let lit = expr(&crate::pg_bytea::sql(&bytes))?;
                        if let FunctionArguments::List(l) = &mut f.args {
                            let first = l.args.iter_mut().find_map(|x| match x {
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) => Some(arg),
                                _ => None,
                            });
                            if let Some(arg) = first {
                                *arg = lit;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        _ => {}
    }
    Ok(())
}

/// Every array literal in `s` as the call it stands for: `[…]` and `ARRAY[…]` are `make_array(…)`. Run
/// once the statement's COLUMNS lists are expanded (`expand_columns` reads a list as it is written, and
/// a select's names keep its text). DataFusion plans a literal's elements with no outer columns, CTEs or
/// parameter types (`sql_array_literal`); a call with them is planned with the query's own, as any call is.
fn arrays(s: &mut Statement) {
    let _ = crate::walk::visit_expressions_mut(s, |e| {
        if let Expr::Array(Array { elem, .. }) = e {
            *e = make_array(std::mem::take(elem)); // (post-order: a nested literal is already a call)
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `make_array(elem, …)`: the call an array literal stands for (`make_array()` when it is empty).
fn make_array(elem: Vec<Expr>) -> Expr { crate::text::function("make_array", elem) }

/// One step of a JSON path, as the path grammar reads it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PathStep {
    /// An object's member by name: a quoted or bare key, or a pointer's part that isn't digits.
    Key(String),
    /// An array's element by position, from the end when negative (`[-1]`, `[#-1]`).
    Index(i64),
    /// A pointer's part that may name a place, as written: an object's member, or an array's element when its digits spell
    /// an index (`-` is the place past the end).
    Digits(String),
    /// `[#]`, the place past an array's end: nothing is there to read, and `json_set` and `json_insert` add there.
    End,
}

/// A JSON path as its steps. `duck` reads DuckDB's grammar, which json_extract and json_extract_string take: `$.a.b[0]`,
/// `$.1` (a key), `$[-1]` and `$[#-1]` (from the end), `$[#]` (past the end), `$."a b"`, `$['a']`, a pointer `/a/0` (`~0` and
/// `~1` escapes, a part that may name a place as `Digits`), `''` (the document itself) and a bare text (one key). Without it,
/// the grammar of `json_path`: a pointer's digits are indexes, and a bare text is one key. A name after a dot goes on to the
/// next dot or bracket (`$.a-b`, `$.@id`). A wildcard (`*`, `..`) answers a list, so it is refused in both.
pub(crate) fn json_steps(path: &str, duck: bool) -> Result<Vec<PathStep>> {
    let wildcard = || crate::codes::coded("0A000", format!("{path}: a wildcard (* or ..) path answers a list, which Pondra doesn't read: name each key or index"));
    if duck && path == "*" {
        return Err(wildcard());
    }
    if duck && path.is_empty() {
        return Ok(vec![]);
    }
    if let Some(p) = path.strip_prefix('/') {
        return Ok(p
            .split('/')
            .map(|k| {
                let key = k.replace("~1", "/").replace("~0", "~");
                match (duck, k.parse::<u64>()) {
                    (true, _) if k == "-" || (!k.is_empty() && k.bytes().all(|b| b.is_ascii_digit())) => PathStep::Digits(k.to_string()),
                    (true, _) => PathStep::Key(key),
                    (false, Ok(n)) => PathStep::Digits(n.to_string()),
                    (false, Err(_)) => PathStep::Key(key),
                }
            })
            .collect());
    }
    let Some(mut p) = path.strip_prefix('$') else { return Ok(vec![PathStep::Key(path.to_string())]) };
    // (groups: 1 a name after a dot, 2 a number after a dot, 3 a double-quoted key after a dot, 4 an index, 5 `#-n`,
    // 6 and 7 a quoted key in brackets, 8 `#`)
    static PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"^(?:\.([^."'\[*\d][^.\[]*)|\.(\d[^.\[]*)|\."((?:[^"\\]|\\.)*)"|\[(-?\d+)\]|\[#(-\d+)\]|\['((?:[^'\\]|\\.)*)'\]|\["((?:[^"\\]|\\.)*)"\]|\[(#)\])"#).expect("a regex"));
    let mut steps = Vec::new();
    while !p.is_empty() {
        if duck && [".*", "[*", ".."].iter().any(|w| p.starts_with(w)) {
            return Err(wildcard());
        }
        let m = PART.captures(p).ok_or_else(|| crate::codes::coded("22023", format!("a JSON path the json functions take: $.a.b[0] (not {path})")))?;
        let group = |i: usize| m.get(i).map(|g| g.as_str());
        let key = group(1).or(group(3)).or(group(6)).or(group(7)).or(group(2).filter(|_| duck));
        let index = group(4).filter(|n| duck || !n.starts_with('-'));
        let from_end = group(5).filter(|_| duck);
        steps.push(match (key, index, from_end) {
            (Some(k), _, _) => PathStep::Key(k.to_string()),
            (None, Some(n), _) if duck => PathStep::Index(n.parse::<i64>().with_context(|| format!("a JSON path's index is too large: {path}"))?),
            (None, Some(n), _) => PathStep::Digits(n.to_string()),
            (None, None, Some(n)) => PathStep::Index(n.parse::<i64>().with_context(|| format!("a JSON path's index is too large: {path}"))?),
            (None, None, None) if duck && group(8).is_some() => PathStep::End,
            (None, None, None) => bail!(crate::codes::coded("22023", format!("a JSON path the json functions take: $.a.b[0] (not {path})"))),
        });
        p = &p[m.get(0).expect("a match").end()..];
    }
    Ok(steps)
}

/// The steps as the SQL keys of `json_get_json` and `json_as_text`: a key quoted, an index or a digit part as written.
fn json_keys(steps: &[PathStep]) -> Vec<String> {
    steps
        .iter()
        .map(|s| match s {
            PathStep::Key(k) => quote(k),
            PathStep::Index(n) => n.to_string(),
            PathStep::Digits(d) => d.clone(),
            PathStep::End => i64::MAX.to_string(), // (no array has an element there)
        })
        .collect()
}

/// A JSON path (`$.a.b[0]`, `$."a b"`, or a pointer `/a/0`) as json_get's keys, in `json_path`'s grammar.
pub(crate) fn json_path(path: &str) -> Result<Vec<String>> { json_steps(path, false).map(|steps| json_keys(&steps)) }

/// Whether `e` is a whole number: an integer literal, or a minus in front of one (`-1`).
fn whole_number(e: &Expr) -> bool {
    match e {
        Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) => n.parse::<i64>().is_ok(),
        Expr::UnaryOp { op: UnaryOperator::Minus, expr: inner } => {
            matches!(&**inner, Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) if n.parse::<i64>().is_ok())
        }
        _ => false,
    }
}

/// The SQL of a read of a JSON path: `json_extract` (`json_get_json`, the JSON as it is) or a text read (`json_as_text`) with
/// the keys of a literal path. A path worked out at run time goes to `pondra_json_at` (its text: `pondra_json_at_text`): an
/// expression, a list, and a literal whose key needs it (a digit part, or a key that spells an integer, which `json_get_json`
/// reads as an index). A list is `make_array` of such reads, where the document is a column or a literal. `duck` reads
/// DuckDB's grammar (`json_steps`); without it a path is a literal, as `json_path` takes it.
fn json_call(name: &str, doc: &Expr, path: &Expr, duck: bool) -> Result<String> {
    let (fast, run) = match name {
        "json_extract" => (Some("json_get_json"), "pondra_json_at"),
        "json_value" => (None, "pondra_json_value"), // (a scalar's text: NULL where the path reaches an object or an array)
        _ => (Some("json_as_text"), "pondra_json_at_text"),
    };
    if matches!(doc, Expr::Value(ValueWithSpan { value: Value::Null, .. })) {
        return Ok("CAST(NULL AS TEXT)".into()); // (a bare NULL has no type of its own, which the reads want)
    }
    let at = |p: &Expr| format!("{run}({}, {})", Printed(doc), Printed(p));
    let refused = || crate::codes::coded("22023", format!("{name}(json, path): the path is a literal, such as '$.a.b'; json_get(json, key, …) takes expressions"));
    match path {
        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(p), .. }) => {
            let steps = json_steps(p, duck)?;
            let at_run_time = steps.iter().any(|s| match s {
                PathStep::Key(k) => k.parse::<isize>().is_ok(),
                PathStep::Digits(_) | PathStep::End => true,
                PathStep::Index(_) => false,
            });
            let Some(fast) = fast.filter(|_| !(duck && (at_run_time || steps.is_empty()))) else { return Ok(at(path)) };
            let keys = json_keys(&steps);
            Ok(match keys.is_empty() {
                true => Printed(doc).to_string(),
                false => format!("{fast}({}, {})", Printed(doc), keys.join(", ")),
            })
        }
        _ if duck && whole_number(path) => Ok(format!("{}({}, {})", fast.unwrap_or(run), Printed(doc), Printed(path))),
        Expr::Array(Array { elem, .. }) if duck && matches!(doc, Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Value(_)) => {
            let calls = elem
                .iter()
                .map(|p| -> Result<String> {
                    if let Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. }) = p {
                        json_steps(s, true)?; // (refused here, as a literal path is, rather than in every row)
                    }
                    Ok(at(p))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("CASE WHEN {} IS NULL THEN NULL ELSE make_array({}) END", Printed(doc), calls.join(", ")))
        }
        Expr::Array(_) | Expr::Value(ValueWithSpan { value: Value::Number(..), .. }) => Err(refused()),
        _ if duck => Ok(at(path)),
        _ => Err(refused()),
    }
}

/// `payload->>'$.a.b'` (DuckDB's and MySQL's JSONPath after `->>`) as `json_as_text(payload, 'a', 'b')`; after `->` it is
/// `json_get_json`, which keeps the JSON, and `'$'` alone is the value itself. A key that isn't a path (Postgres's
/// `->> 'a'`, or a key such as MongoDB's `'$oid'` or `'$ref'`: `$` then neither `.` nor `[`) is None, as it is.
fn json_arrow(e: &Expr) -> Result<Option<String>> {
    let Expr::BinaryOp { left, op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow), right } = e else { return Ok(None) };
    let Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(path), .. }) = &**right else { return Ok(None) };
    if !(path == "$" || path.starts_with("$.") || path.starts_with("$[")) {
        return Ok(None);
    }
    let keys = json_path(path)?.join(", ");
    let text = match (keys.is_empty(), matches!(op, BinaryOperator::LongArrow)) {
        (true, false) => crate::text::print(&**left),
        (true, true) => format!("json_as_text({})", Printed(left)),
        (false, false) => format!("json_get_json({}, {keys})", Printed(left)),
        (false, true) => format!("json_as_text({}, {keys})", Printed(left)),
    };
    Ok(Some(text))
}

/// One step of a Snowflake path as a JSON path writes it: `.key`, `[n]`, `['key']`.
fn json_step(elem: &JsonPathElem) -> String {
    match elem {
        JsonPathElem::Dot { key, .. } => format!(".{key}"),
        JsonPathElem::Bracket { key } | JsonPathElem::ColonBracket { key } => match key {
            Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. }) => format!("[{n}]"),
            _ => format!("['{}']", key.to_string().trim_matches('\'')),
        },
    }
}

/// A table's or a subquery's `TABLESAMPLE` / `SAMPLE`, which DataFusion ignores, as a subquery that samples.
fn table_sample(t: &mut TableFactor) -> Result<()> {
    let (sample, alias, name) = match t {
        TableFactor::Table { sample, alias, name, .. } => (sample, alias, name.0.last().and_then(|p| p.as_ident()).cloned()),
        TableFactor::Derived { lateral: false, sample, alias, .. } => (sample, alias, None),
        _ => return Ok(()),
    };
    let s = match sample.take() {
        Some(TableSampleKind::BeforeTableAlias(s) | TableSampleKind::AfterTableAlias(s)) => s,
        None => return Ok(()),
    };
    if s.seed.is_some() || s.bucket.is_some() || s.offset.is_some() {
        return Err(crate::codes::coded("0A000", "a sample with a seed, a bucket or an offset isn't taken: leave them out, as TABLESAMPLE takes a size alone"));
    }
    let q = s.quantity.context("TABLESAMPLE (n PERCENT) or (n ROWS)")?;
    let rows = matches!(q.unit, Some(TableSampleUnit::Rows));
    let named = alias.take().unwrap_or_else(|| TableAlias { explicit: true, name: name.unwrap_or_else(|| Ident::new("t")), columns: vec![], at: None });
    let (from, value) = (crate::text::print(&*t), crate::text::print(&q.value));
    *t = sampled(&from, &value, rows, named)?;
    Ok(())
}

/// `from` sampled: a share of its rows (Bernoulli: each row on its own), or n of them.
fn sampled(from: &str, n: &str, rows: bool, alias: TableAlias) -> Result<TableFactor> {
    let q = match rows {
        true => format!("SELECT * FROM {from} ORDER BY random() LIMIT {n}"),
        false => format!("SELECT * FROM {from} WHERE random() < ({n}) / 100.0"),
    };
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(query(&q)?), alias: Some(alias), sample: None })
}

/// `USING SAMPLE …`'s marker (`using_sample`) taken out of a select's WHERE and done.
fn sample(s: &mut Select) -> Result<()> {
    fn marker(e: &Expr) -> Option<String> {
        match e {
            Expr::Function(f) if function_name(f) == "pondra_sample" => match args(f).as_slice() {
                [Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. })] => Some(s.clone()),
                _ => None,
            },
            _ => None,
        }
    }
    // the marker is the WHERE's first term: `marker AND rest` parses with it leftmost under ANDs
    fn take(e: &mut Expr) -> Option<(String, Option<Expr>)> {
        if let Some(spec) = marker(e) {
            return Some((spec, None));
        }
        let Expr::BinaryOp { left, op, right } = e else { return None };
        if *op == BinaryOperator::And {
            if let Some(spec) = marker(left) {
                return Some((spec, Some((**right).clone())));
            }
        }
        if matches!(op, BinaryOperator::And | BinaryOperator::Or) {
            let (spec, rest) = take(left)?;
            *left = Box::new(rest?);
            return Some((spec, Some(e.clone())));
        }
        None
    }
    let Some(w) = &mut s.selection else { return Ok(()) };
    let Some((spec, rest)) = take(w) else { return Ok(()) };
    s.selection = rest;
    static SPEC: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^(?:(?:reservoir|bernoulli|system)\s*\(\s*)?(\d+(?:\.\d+)?)\s*(%|percent|rows)?\s*\)?(?:\s*\(\s*(?:reservoir|bernoulli|system)\s*\))?$").expect("a regex"));
    let m = SPEC.captures(spec.trim()).ok_or_else(|| crate::codes::coded("22023", format!("USING SAMPLE {spec}: n% or n ROWS (a seed isn't taken)")))?;
    let n = m[1].to_string();
    match m.get(2).map(|u| u.as_str().to_lowercase()).as_deref() {
        Some("%" | "percent") => {
            let keep = expr(&format!("random() < ({n}) / 100.0"))?;
            s.selection = Some(match s.selection.take() {
                Some(w) => Expr::BinaryOp { left: Box::new(keep), op: BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(w))) },
                None => keep,
            });
        }
        _ => {
            ensure!(s.from.len() == 1 && s.from[0].joins.is_empty(), crate::codes::coded("0A000", format!("USING SAMPLE {n} ROWS over a join: sample a subquery of it, or a share (n%)")));
            let r = &mut s.from[0].relation;
            let alias = match r {
                TableFactor::Table { alias: a, name, .. } => a.take().unwrap_or_else(|| TableAlias { explicit: true, name: name.0.last().and_then(|p| p.as_ident()).cloned().unwrap_or_else(|| Ident::new("t")), columns: vec![], at: None }),
                TableFactor::Derived { alias: Some(a), .. } => a.clone(),
                _ => TableAlias { explicit: true, name: Ident::new("__sample"), columns: vec![], at: None },
            };
            let from = crate::text::print(&*r);
            *r = sampled(&from, &n, true, alias)?;
        }
    }
    Ok(())
}

/// The standard's PIVOT as an aggregation, a FILTER per value: `(SELECT * EXCLUDE (g, x), sum(x)
/// FILTER (WHERE g = 'a') AS a, … FROM t GROUP BY ALL)`. `found` are the values a dynamic one's
/// query found.
fn pivot(t: &TableFactor, found: Option<Vec<Column>>) -> Result<TableFactor> {
    let TableFactor::Pivot { table, aggregate_functions, value_column, value_source, default_on_null, alias } = t else { unreachable!() };
    let [col] = value_column.as_slice() else { bail!(crate::codes::coded("0A000", "PIVOT … FOR one column IN (…); several aren't taken yet: join them into one, a || '-' || b, in a subquery")) };
    let values: Vec<(String, String)> = match (value_source, found) {
        (PivotValueSource::List(l), _) => l.iter().map(|v| {
            let label = match (&v.alias, &v.expr) {
                (Some(a), _) => a.value.clone(),
                (None, Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. })) => s.clone(),
                (None, e) => e.to_string(),
            };
            (crate::text::print(&v.expr), label)
        }).collect(),
        (_, Some(found)) => found.into_iter().map(|c| (quote(&c.name), c.name)).collect(),
        (_, None) => bail!(crate::codes::coded("22023", "PIVOT: no values found")),
    };
    let mut used: Vec<String> = vec![col.to_string()];
    for a in aggregate_functions {
        let _ = crate::walk::visit_expressions(&a.expr, |e| {
            if let Expr::Identifier(_) | Expr::CompoundIdentifier(_) = e {
                let e = e.to_string();
                if !used.contains(&e) {
                    used.push(e);
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let mut items = Vec::new();
    for (v, label) in &values {
        for a in aggregate_functions {
            let total = total_where(&a.expr, &format!("{} = {v}", Printed(col)))?;
            let agg = match default_on_null {
                Some(d) => format!("COALESCE({}, {})", Printed(&total), Printed(d)),
                None => crate::text::print(&total),
            };
            let named = match (&a.alias, aggregate_functions.len()) {
                (Some(n), _) => format!("{label}_{}", n.value),
                (None, 1) => label.clone(),
                (None, _) => format!("{label}_{}", a.expr),
            };
            items.push(format!("{agg} AS {}", name(&named)));
        }
    }
    ensure!(!items.is_empty(), crate::codes::coded("22023", "PIVOT: no values to pivot on"));
    let q = query(&format!("SELECT * EXCLUDE ({}), {} FROM {} GROUP BY ALL", used.join(", "), items.join(", "), crate::text::print(&**table)))?;
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(q), alias: alias.clone(), sample: None })
}

/// `total`, a PIVOT's, of the rows where `only` holds: the condition is each aggregate's own, wherever it stands in the total
/// (`coalesce(sum(x), 0)`, `round(avg(x), 1)`), beside a FILTER it has. A call the engine has no function for, a user's, is the
/// aggregate where there is no other.
fn total_where(total: &Expr, only: &str) -> Result<Expr> {
    let named = |f: &Function| crate::text::object(&f.name);
    let has = |v: &FunctionArguments, is: &dyn Fn(&Function) -> bool| crate::walk::visit_expressions(v, |e| match e {
        Expr::Function(f) if is(f) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break();
    let aggregate = |f: &Function| crate::engine::own_aggregate(&named(f));
    let users = |f: &Function| !crate::engine::own_functions().contains(&named(f));
    for is in [&aggregate as &dyn Fn(&Function) -> bool, &users] {
        let (mut total, mut found) = (total.clone(), false);
        let narrowed = crate::walk::visit_expressions_mut(&mut total, |e| match e {
            Expr::Function(f) if is(f) && !has(&f.args, is) => {
                found = true;
                or_break((|| {
                    f.filter = Some(Box::new(match f.filter.take() {
                        Some(w) => expr(&format!("({}) AND {only}", Printed(&w)))?,
                        None => expr(only)?,
                    }));
                    Ok(())
                })())
            }
            _ => ControlFlow::Continue(()),
        });
        if let ControlFlow::Break(e) = narrowed {
            return Err(e);
        }
        if found {
            return Ok(total);
        }
    }
    bail!(crate::codes::coded("42803", format!("PIVOT … USING takes a total, sum(x) or round(avg(x), 1): {} adds nothing up", Printed(total))))
}

/// The standard's UNPIVOT as two lists unnested side by side: `(SELECT * EXCLUDE (a, b),
/// unnest(['a', 'b']) AS name, unnest([a, b]) AS value FROM t)`, rows whose value is NULL left out
/// unless `INCLUDE NULLS`. `cols` are the table's, for `COLUMNS(…)` in its list.
fn unpivot(t: &TableFactor, cols: Option<Vec<Column>>) -> Result<TableFactor> {
    let TableFactor::Unpivot { table, value, name: n, columns, null_inclusion, alias } = t else { unreachable!() };
    ensure!(matches!(value, Expr::Identifier(_)), crate::codes::coded("0A000", "UNPIVOT (value FOR name IN (…)): one value column"));
    let mut list: Vec<(String, String)> = Vec::new();
    for c in columns {
        match (columns_call(&c.expr), &cols) {
            (Some(pattern), Some(cols)) => list.extend(matching(&pattern, cols)?.into_iter().map(|c| (name(&c.name), c.name.clone()))),
            _ => {
                let label = match (&c.alias, &c.expr) {
                    (Some(a), _) => a.value.clone(),
                    (None, Expr::Identifier(i)) => i.value.clone(),
                    (None, e) => e.to_string(),
                };
                list.push((crate::text::print(&c.expr), label));
            }
        }
    }
    ensure!(!list.is_empty(), crate::codes::coded("22023", "UNPIVOT: no columns to unpivot"));
    let names = list.iter().map(|(c, _)| c.as_str()).collect::<Vec<_>>().join(", ");
    let labels = list.iter().map(|(_, l)| quote(l)).collect::<Vec<_>>().join(", ");
    let inner = format!("SELECT * EXCLUDE ({names}), unnest([{labels}]) AS {n}, unnest([{names}]) AS {value} FROM {}", crate::text::print(&**table));
    let q = match null_inclusion {
        Some(NullInclusion::IncludeNulls) => inner,
        _ => format!("SELECT * FROM ({inner}) AS __unpivot WHERE {value} IS NOT NULL"),
    };
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(query(&q)?), alias: alias.clone(), sample: None })
}

/// The forms generic reads in a select with another meaning: DuckDB's POSITIONAL JOIN, which it reads as a table named
/// `positional` joined to the next (refused by name, D1), and Snowflake's `* ILIKE 'p'`, which it reads and DataFusion
/// ignored (every column, a silent wrong answer): `COLUMNS('…')`, the columns whose names match, as DuckDB's `* LIKE`
/// (the hook `friendly.spelled`'s, `respelled`). A `COLUMNS('…')` whose pattern is no regular expression is refused (2201B):
/// a `* SIMILAR TO` the hook read among them.
///
/// And MySQL's `GROUP BY a, b WITH ROLLUP`, SQL Server's `WITH CUBE`: all its keys rolled up, `ROLLUP (a, b)` (`rolled`).
fn select_forms(s: &mut Select) -> Result<()> {
    s.from.iter().try_for_each(no_positional_join)?;
    rolled(&mut s.group_by);
    for item in s.projection.iter_mut() {
        if let SelectItem::Wildcard(WildcardAdditionalOptions { opt_ilike: Some(IlikeSelectItem { pattern }), opt_exclude: None, opt_except: None, opt_replace: None, opt_rename: None, opt_alias: None, .. }) = item {
            *item = SelectItem::UnnamedExpr(templated("COLUMNS($_1)", &[Expr::value(Value::SingleQuotedString(like_regex(pattern, true, None)?))]));
        }
        if let SelectItem::UnnamedExpr(Expr::Function(f)) | SelectItem::ExprWithAlias { expr: Expr::Function(f), .. } = item {
            if function_name(f) == "columns" {
                let pattern = match args(f).as_slice() {
                    [Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(re), .. })] => Some(re.clone()),
                    [Expr::Function(g)] if function_name(g) == "pondra_unlike" => match args(g).as_slice() {
                        [Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(re), .. })] => Some(re.clone()),
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(Err(e)) = pattern.as_deref().map(Regex::new) {
                    bail!(crate::codes::coded("2201B", format!("{f}: its pattern is no regular expression ({})", e.to_string().lines().last().unwrap_or_default().trim())));
                }
            }
        }
    }
    Ok(())
}

/// `GROUP BY a, b WITH ROLLUP` (or WITH CUBE) as `GROUP BY ROLLUP (a, b)`: the planner reads neither word, and gave no total.
/// Beside a set of its own, and over GROUP BY ALL, it stays as written, and `dropped_clauses` refuses it.
fn rolled(by: &mut GroupByExpr) {
    let GroupByExpr::Expressions(keys, with) = by else { return };
    let ([GroupByWithModifier::Rollup | GroupByWithModifier::Cube], false) = (&with[..], keys.iter().any(|k| matches!(k, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)))) else { return };
    let keys = std::mem::take(keys).into_iter().map(|k| vec![k]).collect();
    let set = if with[0] == GroupByWithModifier::Rollup { Expr::Rollup(keys) } else { Expr::Cube(keys) };
    *by = GroupByExpr::Expressions(vec![set], vec![]);
}

/// The FROM items of an UPDATE's FROM and a DELETE's FROM and USING, with no POSITIONAL JOIN (12-10 audit L8).
fn no_positional_join_in_writes(s: &Statement) -> Result<()> {
    match s {
        Statement::Update(u) => {
            no_positional_join(&u.table)?;
            if let Some(UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from)) = &u.from {
                from.iter().try_for_each(no_positional_join)?;
            }
        }
        Statement::Delete(d) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &d.from;
            from.iter().try_for_each(no_positional_join)?;
            if let Some(using) = &d.using {
                using.iter().try_for_each(no_positional_join)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A FROM item with no POSITIONAL JOIN, in parentheses too: a relation whose alias is a bare `positional` (no AS, no
/// quotes) before a JOIN is one. (An UPDATE's FROM and a DELETE's FROM and USING are checked too: `no_positional_join_in_writes`.)
fn no_positional_join(t: &TableWithJoins) -> Result<()> {
    let relations = || std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation));
    for r in relations() {
        if let TableFactor::NestedJoin { table_with_joins, .. } = r {
            no_positional_join(table_with_joins)?;
        }
    }
    for (r, j) in relations().zip(&t.joins) {
        let alias = match r {
            TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } | TableFactor::NestedJoin { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } => alias.as_ref(),
            _ => None,
        };
        let positional = alias.is_some_and(|a| !a.explicit && a.columns.is_empty() && a.name.quote_style.is_none() && a.name.value.eq_ignore_ascii_case("positional"));
        ensure!(!(positional && matches!(j.join_operator, JoinOperator::Join(_))), crate::codes::coded("0A000", "POSITIONAL JOIN is DuckDB's: a table's rows have no order of their own in Pondra, so number each side's rows by what orders them and join on the number: SELECT * FROM (SELECT *, row_number() OVER (ORDER BY …) AS n FROM a) FULL JOIN (SELECT *, row_number() OVER (ORDER BY …) AS n FROM b) USING (n)"));
    }
    Ok(())
}

/// What a `COLUMNS(…)` call picks: a regular expression over the names, or every column.
enum Pattern {
    All,
    Like(Regex),
    Names(Vec<String>),
    /// `COLUMNS(* EXCLUDE (a, b))`: every column but these.
    AllBut(Vec<String>),
    /// `COLUMNS(pondra_unlike('…'))`, `* NOT LIKE 'p'` as the text pass writes it: every column whose name doesn't match.
    Unlike(Regex),
    /// DuckDB's `COLUMNS(c -> c LIKE 'i%')`: every column whose name the lambda's body holds for (`name_holds`).
    Lambda(String, Box<Expr>),
}

fn columns_call(e: &Expr) -> Option<Pattern> {
    let Expr::Function(f) = e else { return None };
    if function_name(f) != "columns" {
        return None;
    }
    let FunctionArguments::List(l) = &f.args else { return None };
    match l.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] => Some(Pattern::All),
        [FunctionArg::Unnamed(FunctionArgExpr::WildcardWithOptions(o))] if o.opt_ilike.is_none() && o.opt_replace.is_none() && o.opt_rename.is_none() && o.opt_alias.is_none() => {
            let mut but: Vec<String> = match &o.opt_exclude {
                Some(ExcludeSelectItem::Single(n)) => vec![n.to_string()],
                Some(ExcludeSelectItem::Multiple(ns)) => ns.iter().map(|n| n.to_string()).collect(),
                None => vec![],
            };
            if let Some(e) = &o.opt_except {
                but.extend(std::iter::once(&e.first_element).chain(&e.additional_elements).map(|i| i.value.clone()));
            }
            Some(Pattern::AllBut(but.into_iter().map(|n| n.trim_matches('"').to_string()).collect()))
        }
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(re), .. })))] => Regex::new(re).ok().map(Pattern::Like),
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(g)))] if function_name(g) == "pondra_unlike" => match &g.args {
            FunctionArguments::List(a) => match a.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(re), .. })))] => Regex::new(re).ok().map(Pattern::Unlike),
                _ => None,
            },
            _ => None,
        },
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(x))] if matches!(x, Expr::Lambda(_)) || lambda(x).is_some() => match x {
            Expr::Lambda(l) => Some(l.clone()),
            x => match lambda(x) {
                Some(Expr::Lambda(l)) => Some(l),
                _ => None,
            },
        }
        .and_then(|l| match l.params {
            OneOrManyWithParens::One(p) => Some(Pattern::Lambda(p.name.value.clone(), l.body)),
            OneOrManyWithParens::Many(_) => None,
        }),
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Array(Array { elem, .. })))] => Some(Pattern::Names(elem.iter().map(|e| match e {
            Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. }) => s.clone(),
            e => e.to_string(),
        }).collect())),
        _ => None,
    }
}

fn matching<'c>(p: &Pattern, cols: &'c [Column]) -> Result<Vec<&'c Column>> {
    if let Pattern::Lambda(param, body) = p {
        let mut picked = vec![];
        for c in cols {
            if name_holds(body, param, &c.name)? {
                picked.push(c);
            }
        }
        ensure!(!picked.is_empty(), crate::codes::coded("42703", "COLUMNS(…) matches no column"));
        return Ok(picked);
    }
    let picked: Vec<&Column> = cols.iter().filter(|c| match p {
        Pattern::Lambda(..) => unreachable!("matched above"),
        Pattern::All => true,
        Pattern::Like(re) => re.is_match(&c.name),
        Pattern::Names(n) => n.iter().any(|n| n.eq_ignore_ascii_case(&c.name)),
        Pattern::AllBut(n) => !n.iter().any(|n| n.eq_ignore_ascii_case(&c.name)),
        Pattern::Unlike(re) => !re.is_match(&c.name),
    }).collect();
    ensure!(!picked.is_empty(), crate::codes::coded("42703", "COLUMNS(…) matches no column"));
    Ok(picked)
}

/// A value of a `COLUMNS(c -> …)` body, read over one column's name.
#[derive(Clone, Debug, PartialEq)]
enum Held {
    Text(String),
    Number(f64),
    Bool(bool),
    Null,
}

/// Whether a `COLUMNS(c -> …)` lambda's body holds for a column's name: `c` is the name, read with what DuckDB's bodies
/// are written with (LIKE, ILIKE, SIMILAR TO, `=`, `<>`, IN, `||`, starts_with, ends_with, contains, prefix, suffix,
/// regexp_matches, regexp_full_match, lower, upper, length, NOT, AND, OR); anything else is refused by name, never
/// guessed. NULL holds for no column, as a WHERE's does.
fn name_holds(body: &Expr, param: &str, name: &str) -> Result<bool> {
    fn text(v: Held, e: &Expr) -> Result<String> {
        match v {
            Held::Text(t) => Ok(t),
            _ => Err(crate::codes::coded("42804", format!("COLUMNS(… -> …): {e} is no text"))),
        }
    }
    fn eval(e: &Expr, param: &str, name: &str) -> Result<Held> {
        let ev = |x: &Expr| eval(x, param, name);
        let truth = |v: Held, x: &Expr| -> Result<Option<bool>> {
            match v {
                Held::Bool(b) => Ok(Some(b)),
                Held::Null => Ok(None),
                _ => Err(crate::codes::coded("42804", format!("COLUMNS(… -> …): {x} is no boolean"))),
            }
        };
        let matched = |x: &Expr, re: String, negated: bool| -> Result<Held> {
            match ev(x)? {
                Held::Null => Ok(Held::Null),
                v => {
                    let re = Regex::new(&re).map_err(|err| crate::codes::coded("2201B", format!("COLUMNS(… -> …): {err}")))?;
                    Ok(Held::Bool(re.is_match(&text(v, x)?) != negated))
                }
            }
        };
        let pattern = |p: &Expr| -> Result<Option<String>> {
            match ev(p)? {
                Held::Null => Ok(None),
                v => Ok(Some(text(v, p)?)),
            }
        };
        Ok(match e {
            Expr::Identifier(i) if i.value.eq_ignore_ascii_case(param) => Held::Text(name.to_string()),
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(t) | Value::DoubleQuotedString(t) => Held::Text(t.clone()),
                Value::Number(n, _) => Held::Number(n.parse().map_err(|_| crate::codes::coded("22023", format!("COLUMNS(… -> …): {n} is no number")))?),
                Value::Boolean(b) => Held::Bool(*b),
                Value::Null => Held::Null,
                _ => bail!(refused_body(e)),
            },
            Expr::Nested(x) => ev(x)?,
            Expr::UnaryOp { op: UnaryOperator::Not, expr: x } => match truth(ev(x)?, x)? {
                Some(b) => Held::Bool(!b),
                None => Held::Null,
            },
            Expr::IsNull(x) => Held::Bool(ev(x)? == Held::Null),
            Expr::IsNotNull(x) => Held::Bool(ev(x)? != Held::Null),
            Expr::BinaryOp { left, op: op @ (BinaryOperator::And | BinaryOperator::Or), right } => {
                let (l, r) = (truth(ev(left)?, left)?, truth(ev(right)?, right)?);
                match (op, l, r) {
                    (BinaryOperator::And, Some(false), _) | (BinaryOperator::And, _, Some(false)) => Held::Bool(false),
                    (BinaryOperator::Or, Some(true), _) | (BinaryOperator::Or, _, Some(true)) => Held::Bool(true),
                    (BinaryOperator::And, Some(_), Some(_)) => Held::Bool(true), // (neither false: both true)
                    (_, Some(_), Some(_)) => Held::Bool(false),                  // (OR, neither true: both false)
                    _ => Held::Null,
                }
            }
            Expr::BinaryOp { left, op: BinaryOperator::StringConcat, right } => match (ev(left)?, ev(right)?) {
                (Held::Null, _) | (_, Held::Null) => Held::Null,
                (a, b) => Held::Text(format!("{}{}", text(a, left)?, text(b, right)?)),
            },
            Expr::BinaryOp { left, op, right } if matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq) => {
                let ord = match (ev(left)?, ev(right)?) {
                    (Held::Null, _) | (_, Held::Null) => return Ok(Held::Null),
                    (Held::Text(a), Held::Text(b)) => a.cmp(&b),
                    (Held::Number(a), Held::Number(b)) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
                    (Held::Bool(a), Held::Bool(b)) => a.cmp(&b),
                    _ => bail!(crate::codes::coded("42804", format!("COLUMNS(… -> …): {e} compares a text with a number"))),
                };
                Held::Bool(match op {
                    BinaryOperator::Eq => ord.is_eq(),
                    BinaryOperator::NotEq => ord.is_ne(),
                    BinaryOperator::Lt => ord.is_lt(),
                    BinaryOperator::LtEq => ord.is_le(),
                    BinaryOperator::Gt => ord.is_gt(),
                    _ => ord.is_ge(),
                })
            }
            // (LIKE, ILIKE and SIMILAR TO answer as a query's do, Postgres's, so a name passes the lambda where the same
            // text passes a WHERE: the backslash escapes, and SIMILAR TO is SQL's pattern of the whole name, `similar_to`'s
            // own reading, 12-07 audit M6; `* LIKE` and `* SIMILAR TO` are DuckDB's star's, above)
            Expr::Like { negated, any: false, expr: x, pattern: p, escape_char: esc } => match pattern(p)? {
                Some(p) => matched(x, like_regex(&p, false, escape_of(esc)?)?, *negated)?,
                None => Held::Null,
            },
            Expr::ILike { negated, any: false, expr: x, pattern: p, escape_char: esc } => match pattern(p)? {
                Some(p) => matched(x, like_regex(&p, true, escape_of(esc)?)?, *negated)?,
                None => Held::Null,
            },
            Expr::SimilarTo { negated, expr: x, pattern: p, escape_char: esc } => match pattern(p)? {
                Some(p) => matched(x, crate::similar_to::similar_regex(&p, escape_of(esc)?).map_err(|why| crate::codes::coded("2201B", format!("COLUMNS(… -> …): {why}")))?, *negated)?,
                None => Held::Null,
            },
            Expr::InList { expr: x, list, negated } => match ev(x)? {
                Held::Null => Held::Null,
                v => {
                    let items = list.iter().map(ev).collect::<Result<Vec<_>>>()?;
                    Held::Bool(items.contains(&v) != *negated)
                }
            },
            Expr::Function(f) if f.over.is_none() && f.filter.is_none() && f.name.0.len() == 1 => {
                let a = args(f);
                let n = function_name(f);
                let vals = a.iter().map(|x| ev(x)).collect::<Result<Vec<_>>>()?;
                if vals.contains(&Held::Null) {
                    return Ok(Held::Null);
                }
                let t = |i: usize| text(vals[i].clone(), a[i]);
                match (n.as_str(), vals.len()) {
                    ("lower" | "lcase", 1) => Held::Text(crate::letter_case::lower_text(&t(0)?)),
                    ("upper" | "ucase", 1) => Held::Text(crate::letter_case::upper_text(&t(0)?)),
                    ("length" | "len" | "char_length" | "character_length", 1) => Held::Number(t(0)?.chars().count() as f64),
                    ("strlen" | "octet_length", 1) => Held::Number(t(0)?.len() as f64), // (bytes, as DuckDB's strlen counts them)
                    ("starts_with" | "prefix" | "startswith", 2) => Held::Bool(t(0)?.starts_with(&t(1)?)),
                    ("ends_with" | "suffix" | "endswith", 2) => Held::Bool(t(0)?.ends_with(&t(1)?)),
                    ("contains", 2) => Held::Bool(t(0)?.contains(&t(1)?)),
                    // (as written, or both as a regexp_like by the time they are read: `lambda_matches`, `dialect_fns::call`)
                    ("regexp_matches" | "regexp_like", 2) => matched(a[0], t(1)?, false)?,
                    ("regexp_full_match", 2) => matched(a[0], full_match(&t(1)?), false)?,
                    _ => bail!(refused_body(e)),
                }
            }
            _ => bail!(refused_body(e)),
        })
    }
    match eval(body, param, name)? {
        Held::Bool(b) => Ok(b),
        Held::Null => Ok(false),
        _ => Err(crate::codes::coded("42804", format!("COLUMNS(… -> {body}): the body says whether to take a column, true or false"))),
    }
}

/// A regular expression that must match a whole name: the lambda's regexp_full_match (DuckDB's, anchored).
fn full_match(p: &str) -> String {
    format!(r"\A(?:{p})\z")
}

/// What a `COLUMNS(c -> …)` body may be written with, for a part it can't read.
fn refused_body(e: &Expr) -> anyhow::Error {
    crate::codes::coded("0A000", format!("COLUMNS(c -> …) reads {e} nowhere: write its body to take c with LIKE, ILIKE, SIMILAR TO, =, <>, <, >, IN, ||, starts_with, ends_with, contains, regexp_matches, regexp_full_match, lower, upper, length, IS NULL, NOT, AND and OR"))
}

/// A column as the query should name it: by its table too where two have its name.
fn reference(c: &Column, cols: &[Column]) -> String {
    match (&c.table, cols.iter().filter(|o| o.name == c.name).count() > 1) {
        (Some(t), true) => format!("{}.{}", name(t), name(&c.name)),
        _ => name(&c.name),
    }
}

/// The names a select's FROM gives its tables, in lower case.
fn tables_named(s: &Select) -> Vec<String> {
    let alias = |a: &Option<TableAlias>| a.as_ref().map(|a| a.name.value.to_lowercase());
    let named = |t: &TableFactor| match t {
        TableFactor::Table { name, alias: a, .. } => alias(a).or_else(|| name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.to_lowercase())),
        TableFactor::Derived { alias: a, .. } | TableFactor::TableFunction { alias: a, .. } | TableFactor::Function { alias: a, .. } | TableFactor::UNNEST { alias: a, .. } | TableFactor::NestedJoin { alias: a, .. } => alias(a),
        _ => None,
    };
    fn relations<'t>(t: &'t TableWithJoins, out: &mut Vec<&'t TableFactor>) {
        for r in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            match r {
                TableFactor::NestedJoin { table_with_joins, alias: None } => relations(table_with_joins, out),
                r => out.push(r),
            }
        }
    }
    let mut all = vec![];
    s.from.iter().for_each(|t| relations(t, &mut all));
    all.into_iter().filter_map(named).collect()
}

/// The names of a select's `x.*` items where `x` is no table of its FROM: DuckDB's STRUCT column's fields (`s.*`).
fn struct_stars(s: &Select) -> Vec<String> {
    let tables = tables_named(s);
    s.projection.iter().filter_map(|i| match i {
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) if n.0.len() == 1 => n.0[0].as_ident().map(|i| i.value.clone()),
        _ => None,
    }).filter(|n| !tables.contains(&n.to_lowercase())).collect()
}

/// A select's items `(e).*`, Postgres's fields of a STRUCT that any expression gives.
fn value_stars(s: &Select) -> impl Iterator<Item = &Expr> {
    s.projection.iter().filter_map(|i| match i {
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(e), _) => Some(e),
        _ => None,
    })
}

/// Each `(e).*` of `value_stars` as `(e)['a'] AS a, (e)['b'] AS b`, `of` its value's one column; `(t).*` of a table, where no
/// column has its name, is `t.*`. An `e` that is no STRUCT is refused, 42809 as in Postgres.
fn value_fields(s: &mut Select, of: Vec<Vec<Column>>, cols: &[Column]) -> Result<()> {
    if of.is_empty() {
        return Ok(());
    }
    let (tables, mut of) = (tables_named(s), of.into_iter());
    let mut out = Vec::with_capacity(s.projection.len());
    for item in std::mem::take(&mut s.projection) {
        let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(e), o) = item else {
            out.push(item);
            continue;
        };
        let given = of.next().unwrap_or_default();
        let named = |i: &Ident| tables.contains(&i.value.to_lowercase()) && !cols.iter().any(|c| c.name.eq_ignore_ascii_case(&i.value));
        match (crate::sort_names::bare_key(&e), given.as_slice()) {
            (Expr::Identifier(i), _) if named(i) => out.push(SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![i.clone()])), o)),
            (_, [c]) if !c.fields.is_empty() => out.extend(fields_of(e, &c.fields, &o)?),
            (_, [c]) => bail!(crate::codes::coded("42809", format!("{e}.*: type {} is not composite: .* gives the fields of a STRUCT", c.sql_type))),
            _ => bail!(crate::codes::coded("0A000", format!("{e}.* isn't read here: name the fields, {e}.a"))),
        }
    }
    s.projection = out;
    Ok(())
}

/// The fields of the STRUCT `of`, each under its name, with what the star says of them (`star`).
fn fields_of(of: Expr, fields: &[String], o: &WildcardAdditionalOptions) -> Result<Vec<SelectItem>> {
    options_known(o, &fields.iter().map(|f| f.as_str()).collect::<Vec<_>>())?;
    // (`(t.s)['a']`: without its parentheses `t.s['a']` reads back as a field of `t`)
    let root = if matches!(of, Expr::CompoundIdentifier(_)) { Expr::Nested(Box::new(of)) } else { of };
    star(o, fields.iter().map(|f| {
        let field = AccessExpr::Subscript(Subscript::Index { index: Expr::value(Value::SingleQuotedString(f.clone())) });
        (f.clone(), Expr::CompoundFieldAccess { root: Box::new(root.clone()), access_chain: vec![field] })
    }))
}

/// Each `s.*` of `struct_stars` as its STRUCT's fields, `s['a'] AS a, s['b'] AS b` (`fields_of`); one that names no STRUCT column is
/// left as written (DataFusion then says there's no table of that name). DuckDB's `unnest(s)` of a STRUCT the same way
/// (DataFusion named its columns `t.s.a`), the item's own alias left out as DuckDB leaves it: `s` a column of the FROM,
/// or a literal (`unnest({'a': 1})`); an `unnest` of anything else is left as written.
fn star_fields(s: &mut Select, cols: &[Column]) -> Result<()> {
    let stars = struct_stars(s);
    if stars.is_empty() && !s.projection.iter().any(|i| unnested(i).is_some()) {
        return Ok(());
    }
    let column = |e: &Expr| -> Option<&Column> {
        let held = |c: &&Column| !c.fields.is_empty();
        match e {
            Expr::Identifier(n) => cols.iter().filter(held).find(|c| c.name.eq_ignore_ascii_case(&n.value)),
            Expr::CompoundIdentifier(ns) if ns.len() == 2 => cols.iter().filter(held).find(|c| c.name.eq_ignore_ascii_case(&ns[1].value) && c.table.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(&ns[0].value))),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(s.projection.len());
    for item in std::mem::take(&mut s.projection) {
        let whole = WildcardAdditionalOptions::default();
        let given: Option<(Expr, Vec<String>, &WildcardAdditionalOptions)> = match &item {
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) if n.0.len() == 1 => {
                let star = n.0[0].as_ident().map(|i| i.value.clone()).unwrap_or_default();
                let c = stars.contains(&star).then(|| cols.iter().find(|c| c.name.eq_ignore_ascii_case(&star) && !c.fields.is_empty())).flatten();
                c.map(|c| expr(&name(&c.name)).map(|e| (e, c.fields.clone(), o))).transpose()?
            }
            i => match unnested(i) {
                Some(Expr::Dictionary(d)) => Some((Expr::Nested(Box::new(Expr::Dictionary(d.clone()))), d.iter().map(|f| f.key.value.clone()).collect(), &whole)),
                Some(e) => column(e).map(|c| (e.clone(), c.fields.clone(), &whole)),
                None => None,
            },
        };
        match given {
            Some((of, fields, o)) => out.extend(fields_of(of, &fields, o)?),
            None => out.push(item),
        }
    }
    s.projection = out;
    Ok(())
}

/// A select item `unnest(x)` (aliased or not), x a name or a struct literal: what it unnests.
fn unnested(item: &SelectItem) -> Option<&Expr> {
    let (SelectItem::UnnamedExpr(Expr::Function(f)) | SelectItem::ExprWithAlias { expr: Expr::Function(f), .. }) = item else { return None };
    let FunctionArguments::List(l) = &f.args else { return None };
    match l.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(e @ (Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Dictionary(_))))] if function_name(f) == "unnest" => Some(e),
        _ => None,
    }
}

/// Has a select's list or WHERE a `COLUMNS(…)`?
pub(crate) fn has_columns(s: &Select) -> bool {
    let found = |e: &Expr| crate::walk::visit_expressions(e, |e| match columns_call(e) {
        Some(_) => ControlFlow::Break(()),
        None => ControlFlow::Continue(()),
    }).is_break();
    s.projection.iter().any(|i| match i {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => found(e),
        _ => false,
    }) || s.selection.as_ref().is_some_and(found)
}

/// DuckDB's `#n`, the n-th column of a select's FROM (`SELECT #1, #3 FROM t`), which the parser reads as a name.
pub(crate) fn position(e: &Expr) -> Option<usize> {
    match e {
        Expr::Identifier(i) if i.quote_style.is_none() => i.value.strip_prefix('#').filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))?.parse().ok(),
        _ => None,
    }
}

/// Whether a select's list, WHERE or GROUP BY reads a `#n` (a subquery's too: it only asks for the FROM's columns). An ORDER BY's
/// `#n` is the select list's item, a number, and needs no FROM's columns, so it is not asked here (`order_positions`).
fn positional(s: &Select) -> bool {
    let found = |e: &Expr| crate::walk::visit_expressions(e, |e| if position(e).is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
    s.projection.iter().any(|i| matches!(i, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if found(e))) || s.selection.as_ref().is_some_and(found)
        || crate::walk::visit_expressions(&s.group_by, |e| if position(e).is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

/// Each `#n` of a select's list, WHERE and GROUP BY (not of its subqueries, whose FROMs are their own) as its FROM's n-th
/// column, named as it is (DuckDB 2.0: `SELECT #2, count(*) FROM t GROUP BY #2` groups by the second column, 12-06 audit L12).
fn positions(s: &mut Select, cols: &[Column]) -> Result<()> {
    struct Own<'a>(&'a [Column], usize);
    impl VisitorMut for Own<'_> {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
            self.1 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
            self.1 -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
            match position(e).filter(|_| self.1 == 0) {
                Some(n) => match n.checked_sub(1).and_then(|i| self.0.get(i)) {
                    Some(c) => or_break(expr(&reference(c, self.0)).map(|r| *e = r)),
                    None => ControlFlow::Break(crate::codes::coded("42703", format!("#{n}: the FROM has {} columns", self.0.len()))),
                },
                None => ControlFlow::Continue(()),
            }
        }
    }
    if !positional(s) {
        return Ok(());
    }
    let mut own = Own(cols, 0);
    for part in s.projection.iter_mut() {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(part, &mut own) {
            return Err(e);
        }
    }
    if let ControlFlow::Break(e) = crate::walk::visit_mut(&mut s.selection, &mut own) {
        return Err(e);
    }
    match crate::walk::visit_mut(&mut s.group_by, &mut own) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// An ORDER BY's `#n` is the select list's n-th item, as `ORDER BY n` (DuckDB 2.0: `SELECT k, s FROM t ORDER BY #2 DESC, #1`
/// sorts by s descending, then k; 12-06 audit L12). Each position is read against this query's own list (its subqueries'
/// are rewritten by theirs), and a number past the list is refused as 42703.
fn order_positions(q: &mut Query) -> Result<()> {
    let width = match &*q.body {
        SetExpr::Select(s) => Some(s.projection.len()),
        _ => None,
    };
    let Some(OrderBy { kind: OrderByKind::Expressions(es), .. }) = &mut q.order_by else { return Ok(()) };
    for e in es.iter_mut() {
        let r = crate::walk::visit_expressions_mut(&mut e.expr, |x| {
            let Some(n) = position(x) else { return ControlFlow::Continue(()) };
            match width {
                _ if n == 0 => ControlFlow::Break(crate::codes::coded("42703", "ORDER BY #0: the positions start at #1".to_string())),
                Some(w) if n > w => ControlFlow::Break(crate::codes::coded("42703", format!("ORDER BY #{n}: the select list has {w} items"))),
                _ => or_break(expr(&n.to_string()).map(|v| *x = v)),
            }
        });
        if let ControlFlow::Break(err) = r {
            return Err(err);
        }
    }
    Ok(())
}

/// The ORDER BY of a DISTINCT ON whose list had a star written out, as `meant` writes it where there is none.
fn distinct_order(q: &mut Query) -> Result<()> {
    if let (SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (&mut *q.body, &mut q.order_by) {
        crate::meant::distinct_order(s, keys);
    }
    Ok(())
}

/// Every `COLUMNS(…)` in `e` replaced by `col`.
fn substituted(e: &Expr, col: &str) -> Result<Expr> {
    let mut e = e.clone();
    let col = expr(col)?;
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if columns_call(x).is_some() {
            *x = col.clone();
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(e)
}

/// `COLUMNS('re')`, `COLUMNS(*)` and `COLUMNS(['a', 'b'])`: a select item once per column it
/// picks (`min(COLUMNS(*))` a min of each); in a WHERE, each picked column's condition, ANDed.
fn expand_columns(s: &mut Select, cols: &[Column]) -> Result<()> {
    let pattern_in = |e: &Expr| {
        let mut p = None;
        let _ = crate::walk::visit_expressions(e, |x| {
            if let Some(found) = columns_call(x) {
                p = Some(found);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        p
    };
    let mut out = Vec::new();
    for item in std::mem::take(&mut s.projection) {
        let (e, alias) = match &item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => {
                out.push(item);
                continue;
            }
        };
        let Some(p) = pattern_in(e) else {
            out.push(item);
            continue;
        };
        let picked = matching(&p, cols)?;
        ensure!(alias.is_none() || picked.len() == 1, crate::codes::coded("42601", format!("COLUMNS(…) AS a name: it picks {} columns", picked.len())));
        for c in picked {
            let replaced = substituted(e, &reference(c, cols))?;
            // (each named after its column, `min(COLUMNS(*))` too, as DuckDB names them)
            out.push(SelectItem::ExprWithAlias { expr: replaced, alias: alias.cloned().unwrap_or_else(|| Ident::with_quote('"', &c.name)) });
        }
    }
    s.projection = out;
    if let Some(w) = s.selection.take() {
        let mut terms = Vec::new();
        let mut stack = vec![w];
        while let Some(t) = stack.pop() {
            match t {
                Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                    stack.push(*right);
                    stack.push(*left);
                }
                t => match pattern_in(&t) {
                    Some(p) => terms.extend(matching(&p, cols)?.into_iter().map(|c| substituted(&t, &reference(c, cols)).map(|e| Expr::Nested(Box::new(e)))).collect::<Result<Vec<_>>>()?),
                    None => terms.push(t),
                },
            }
        }
        s.selection = terms.into_iter().reduce(|a, b| Expr::BinaryOp { left: Box::new(a), op: BinaryOperator::And, right: Box::new(b) });
    }
    Ok(())
}

/// Refuses a name that a `*`'s EXCLUDE, EXCEPT, REPLACE or RENAME writes and that no column it reaches has (42703), in the words
/// DataFusion's refusal of it has: a join's `*` answers every column when it is written so, where DuckDB refuses it.
fn unknown_options(s: &Select, cols: &[Column], apart: &[Column]) -> Result<()> {
    if cols.is_empty() {
        return Ok(()); // (nothing tells what the FROM's are)
    }
    for item in &s.projection {
        let (o, table) = match item {
            SelectItem::Wildcard(o) => (o, None),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => (o, n.0.last().and_then(|p| p.as_ident()).map(|i| i.value.clone())),
            _ => continue,
        };
        options_known(o, &reached(table.as_deref(), cols, apart).map(|c| c.name.as_str()).collect::<Vec<_>>())?;
    }
    Ok(())
}

/// A star's EXCLUDE, EXCEPT, REPLACE and RENAME each name one of `held`, or are refused as DataFusion refuses an EXCLUDE's.
fn options_known(o: &WildcardAdditionalOptions, held: &[&str]) -> Result<()> {
    let of_name = |n: &ObjectName| n.0.last().and_then(|p| p.as_ident()).map(|i| i.value.clone());
    let mut written: Vec<String> = Vec::new();
    match &o.opt_exclude {
        Some(ExcludeSelectItem::Single(n)) => written.extend(of_name(n)),
        Some(ExcludeSelectItem::Multiple(ns)) => written.extend(ns.iter().filter_map(of_name)),
        None => {}
    }
    if let Some(e) = &o.opt_except {
        written.extend(std::iter::once(&e.first_element).chain(&e.additional_elements).map(|i| i.value.clone()));
    }
    written.extend(o.opt_replace.iter().flat_map(|r| r.items.iter().map(|i| i.column_name.value.clone())));
    match &o.opt_rename {
        Some(RenameSelectItem::Single(r)) => written.push(r.ident.value.clone()),
        Some(RenameSelectItem::Multiple(rs)) => written.extend(rs.iter().map(|r| r.ident.value.clone())),
        None => {}
    }
    match written.iter().find(|n| !held.iter().any(|h| h.eq_ignore_ascii_case(n))) {
        Some(n) => bail!(crate::codes::coded("42703", format!("No field named {n}. Valid fields are {}.", held.join(", ")))),
        None => Ok(()),
    }
}

/// Whether a `*` has a REPLACE, which DataFusion passes by where it names no column (an EXCLUDE's name it refuses itself).
fn replaces(s: &Select) -> bool {
    s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) if o.opt_replace.is_some()))
}

/// Whether a `*` has a RENAME or a pattern, which DataFusion passes by.
fn renames(s: &Select) -> bool {
    s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) if written_out(o)))
}

fn written_out(o: &WildcardAdditionalOptions) -> bool { o.opt_rename.is_some() || o.opt_ilike.is_some() }

/// The columns a `*` (`of` none) or a `t.*` reaches: the FROM's, or `t`'s own of them, which a join by names doesn't show all
/// of (`both_sides`).
fn reached<'c>(of: Option<&'c str>, cols: &'c [Column], apart: &'c [Column]) -> impl Iterator<Item = &'c Column> {
    let cols = if of.is_some() && !apart.is_empty() { apart } else { cols };
    cols.iter().filter(move |c| of.is_none_or(|t| c.table.as_deref().is_some_and(|ct| ct.eq_ignore_ascii_case(t))))
}

/// The FROM of `s` with each join by names (USING, NATURAL) as one that keeps both sides' columns, where a `t.*` of `s` says
/// more than itself, or is written out (`rename`): `*` shows a shared column once, as the left side's, so `r.* RENAME (v AS w)` over `l JOIN r USING (k)`
/// left `r.k` out, and `r.* RENAME (k AS id)` was refused. None where its `*` shows every column.
fn both_sides(s: &Select) -> Option<String> {
    let more = |o: &WildcardAdditionalOptions| written_out(o) || o.opt_exclude.is_some() || o.opt_except.is_some() || o.opt_replace.is_some();
    let all = crate::meant::behind_a_star(s);
    if !s.projection.iter().any(|i| matches!(i, SelectItem::QualifiedWildcard(_, o) if all || more(o))) || !s.from.iter().any(crate::using::shares) {
        return None;
    }
    let mut from = s.from.clone();
    from.iter_mut().for_each(|t| crate::using::by_an_on(t, &mut std::iter::repeat_with(|| Some(Expr::value(Value::Boolean(true))))));
    Some(from.iter().map(crate::text::print).collect::<Vec<_>>().join(", "))
}

/// `* RENAME (a AS b)`, `t.* ILIKE 'a%'`: the columns the star gives, in their order, the renamed ones under their new
/// names (and EXCLUDE, EXCEPT, REPLACE with it, as they are). And every star of a list whose DISTINCT ON has a key by a place
/// behind one, which is then its item (`meant::distinct_by_places`).
fn rename(s: &mut Select, cols: &[Column], apart: &[Column]) -> Result<()> {
    unknown_options(s, cols, apart)?;
    let all = crate::meant::behind_a_star(s);
    if !all && !renames(s) {
        return Ok(());
    }
    let mut out = Vec::new();
    for item in std::mem::take(&mut s.projection) {
        let (o, of) = match &item {
            SelectItem::Wildcard(o) if all || written_out(o) => (o, None),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) if all || written_out(o) => (o, n.0.last().and_then(|p| p.as_ident()).map(|i| i.value.clone())),
            _ => {
                out.push(item);
                continue;
            }
        };
        let mut given = Vec::new();
        for c in reached(of.as_deref(), cols, apart) {
            let value = match &of {
                Some(t) => format!("{}.{}", name(t), name(&c.name)),
                None => reference(c, cols),
            };
            given.push((c.name.clone(), expr(&value)?));
        }
        out.extend(star(o, given)?);
    }
    s.projection = out;
    if all {
        crate::meant::distinct_by_places(s)?;
    }
    Ok(())
}

/// The items `*` stands for, with what is written after it (a pattern, EXCLUDE, EXCEPT, REPLACE, RENAME): `cols`, each its name
/// and what it is, in their order, under their names.
pub(crate) fn star(o: &WildcardAdditionalOptions, cols: impl IntoIterator<Item = (String, Expr)>) -> Result<Vec<SelectItem>> {
    if o.opt_alias.is_some() {
        bail!(crate::codes::coded("0A000", format!("*{o} isn't supported here; name the columns")));
    }
    let like = o.opt_ilike.as_ref().map(|i| star_pattern(&i.pattern)).transpose()?;
    let to: HashMap<String, Ident> = match &o.opt_rename {
        Some(RenameSelectItem::Single(r)) => [(r.ident.value.to_lowercase(), r.alias.clone())].into(),
        Some(RenameSelectItem::Multiple(rs)) => rs.iter().map(|r| (r.ident.value.to_lowercase(), r.alias.clone())).collect(),
        None => HashMap::new(),
    };
    let out = match &o.opt_exclude {
        Some(ExcludeSelectItem::Single(n)) => std::slice::from_ref(n),
        Some(ExcludeSelectItem::Multiple(ns)) => ns,
        None => &[],
    };
    let mut gone: HashSet<String> = HashSet::new();
    for n in out {
        match n.0.as_slice() {
            [p] => gone.extend(p.as_ident().map(|i| i.value.to_lowercase())),
            _ => bail!(crate::codes::coded("0A000", format!("EXCLUDE ({n}) isn't supported here; name the columns"))), // (one table's column of two of that name)
        }
    }
    if let Some(e) = &o.opt_except {
        gone.extend(std::iter::once(&e.first_element).chain(&e.additional_elements).map(|i| i.value.to_lowercase()));
    }
    let replaced: HashMap<String, &Expr> = o.opt_replace.iter().flat_map(|r| r.items.iter().map(|i| (i.column_name.value.to_lowercase(), &i.expr))).collect();
    let kept = cols.into_iter().filter(|(name, _)| !gone.contains(&name.to_lowercase()) && like.as_ref().is_none_or(|(re, held)| re.is_match(name) == *held));
    let out: Vec<SelectItem> = kept.map(|(name, is)| {
        let key = name.to_lowercase();
        SelectItem::ExprWithAlias { expr: replaced.get(&key).map_or(is, |e| (*e).clone()), alias: to.get(&key).cloned().unwrap_or_else(|| Ident::with_quote('"', name)) }
    }).collect();
    ensure!(like.is_none() || !out.is_empty(), crate::codes::coded("42703", "a star's pattern matches no column"));
    Ok(out)
}

/// The select's aliases its WHERE names (DuckDB lets a WHERE use them): alias → expression, leaving out an alias that is the
/// column of its name.
fn aliases(s: &Select) -> HashMap<String, Expr> {
    let Some(w) = &s.selection else { return HashMap::new() };
    let named: HashMap<String, &Expr> = s.projection.iter().filter_map(|i| match i {
        SelectItem::ExprWithAlias { expr, alias } if !matches!(expr, Expr::Identifier(i) if ident(i) == ident(alias)) => Some((ident(alias), expr)),
        _ => None,
    }).collect();
    if named.is_empty() {
        return HashMap::new();
    }
    let mut used = HashMap::new();
    let _ = crate::walk::visit_expressions(w, |e| {
        if let Expr::Identifier(i) = e {
            if let Some((name, x)) = meant(&named, i) {
                used.insert(name.clone(), (*x).clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
    used
}

/// Whether an item of a SELECT list reads the alias of an item before it (DuckDB's `SELECT x + 1 AS a, a * 2 AS b`).
fn later_aliases(s: &Select) -> bool {
    let mut named: Vec<String> = Vec::new();
    for item in &s.projection {
        let e = match item {
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => expr,
            _ => continue,
        };
        if !named.is_empty() && !shallow_names(e).iter().all(|n| !named.contains(n)) {
            return true;
        }
        if let SelectItem::ExprWithAlias { alias, .. } = item {
            named.push(alias.value.to_lowercase());
        }
    }
    false
}

/// The plain names an expression reads outside its subqueries, in lower case.
fn shallow_names(e: &Expr) -> Vec<String> {
    struct Names(Vec<String>, usize);
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.1 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.1 -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if let (0, Expr::Identifier(i)) = (self.1, e) {
                self.0.push(i.value.to_lowercase());
            }
            ControlFlow::Continue(())
        }
    }
    let mut n = Names(vec![], 0);
    let _ = crate::walk::visit(e, &mut n);
    n.0
}

/// The FROM items (as text: each table or subquery, a join's too) of an enclosing select that a select written as `inner` can
/// read: all of them when `inner` is not in one (it is in the select's list or WHERE), those before its item when that is a
/// LATERAL subquery (`t, LATERAL (…)` and `t CROSS JOIN LATERAL (…)` alike), none when a plain subquery holds it (it reads no
/// FROM item of its enclosing select, as in DuckDB).
fn scope_items<'a>(froms: &'a [(String, bool)], inner: &str) -> Vec<&'a str> {
    match froms.iter().position(|(t, _)| t.contains(inner)) {
        None => froms.iter().map(|(t, _)| t.as_str()).collect(),
        Some(k) if froms[k].1 => froms[..k].iter().map(|(t, _)| t.as_str()).collect(),
        Some(_) => Vec::new(),
    }
}

/// DuckDB's alias read by a later item of the same SELECT list: the earlier item's expression in its place (`SELECT x + 1
/// AS a, a * 2 AS b` is `SELECT x + 1 AS a, (x + 1) * 2 AS b`), unless a column of `cols` has that name: `cols` are the
/// select's FROM's and the enclosing FROMs' that it can read, and a column wins, as in DuckDB, as in a WHERE (`with_aliases`). So does
/// an item of the FROM called so (`items`), whose name is its row (`whole_rows`).
fn lateral(s: &mut Select, cols: &[Column], items: &[String]) {
    let mut named: HashMap<String, Expr> = HashMap::new();
    for item in s.projection.iter_mut() {
        let e = match item {
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => expr,
            _ => continue,
        };
        if !named.is_empty() {
            put(&named, e);
        }
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            let name = ident(alias);
            if !items.contains(&name) && !hidden(&name, expr, cols) {
                named.insert(name, expr.clone());
            }
        }
    }
}

/// The names of the items of `s`'s FROM.
fn item_names(s: &Select) -> Vec<String> {
    s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).filter_map(crate::whole_rows::item_name).collect()
}

/// Which alias of `named` the name `i` is: the one of its spelling (`text::ident`: as written in quotes, else in lower case), or,
/// for one without quotes, the only one that differs in its letters' case alone, as DuckDB's names do.
fn meant<'a, T>(named: &'a HashMap<String, T>, i: &Ident) -> Option<(&'a String, &'a T)> {
    named.get_key_value(&ident(i)).or_else(|| {
        let mut alike = named.iter().filter(|(n, _)| i.quote_style.is_none() && n.eq_ignore_ascii_case(&i.value));
        alike.next().filter(|_| alike.next().is_none())
    })
}

/// Whether the name `alias`, given to `e`, reads a column of `cols` and not `e`: one of that name in any letters wins, as in
/// DuckDB, but where `e` is that very column under a name of other letters (`SELECT id AS "ID" … WHERE "ID" = 1`).
fn hidden(alias: &str, e: &Expr, cols: &[Column]) -> bool {
    let own = crate::text::column_of(e).map(ident);
    cols.iter().any(|c| c.name.eq_ignore_ascii_case(alias) && (c.name == alias || own.as_ref() != Some(&c.name)))
}

/// A WHERE naming the select's aliases: each name the FROM has no column of becomes its expression (a column of that name wins,
/// as in DuckDB: `hidden`; so does an item of the FROM, one of `items`, as in Postgres and DuckDB both). Subqueries in it keep their
/// own names.
fn with_aliases(s: &mut Select, cols: &[Column], items: &[String]) -> Result<()> {
    let mut used = aliases(s);
    used.retain(|a, e| !items.contains(a) && !hidden(a, e, cols));
    if used.is_empty() {
        return Ok(());
    }
    if let Some(w) = &mut s.selection {
        put(&used, w);
    }
    Ok(())
}

/// Each name of an alias in `named` read in an expression of the select's own (`lateral`, `with_aliases`) as the
/// alias's expression.
fn put(named: &HashMap<String, Expr>, e: &mut Expr) {
    let (given, mut read) = (named.keys().map(|k| k.to_lowercase()).collect(), HashSet::new());
    named.values().for_each(|x| names_read(x, &mut read));
    lambdas_apart(e, &given, &read, false);
    read_as(e, &|i| meant(named, i).map(|(_, x)| Expr::Nested(Box::new(x.clone()))));
}

/// Each name read alone in `node` that `is` knows, as what it is: not in a subquery, nor where a higher-order function's
/// lambda names it (`list_reduce(l, (a, b) -> a + b) AS a, … AS b`: its `a` and `b` are the lambda's). Whether any was.
fn read_as(node: &mut impl VisitMut, is: &dyn Fn(&Ident) -> Option<Expr>) -> bool { read_names(node, &mut &*is) }

/// What `read_names` asks for each name read alone, and tells of each query in the expressions it reads (whose names it leaves).
pub(crate) trait Names {
    fn means(&mut self, name: &Ident) -> Option<Expr>;
    fn query(&mut self, _: &mut Query) {}
}

impl Names for &dyn Fn(&Ident) -> Option<Expr> {
    fn means(&mut self, name: &Ident) -> Option<Expr> { self(name) }
}

/// `read_as`, by whoever answers for more than names.
pub(crate) fn read_names(node: &mut impl VisitMut, names: &mut dyn Names) -> bool {
    let mut walk = ReadAs { names, own: vec![], depth: 0, held: 0, any: false };
    let _ = crate::walk::visit_mut(node, &mut walk);
    walk.any
}

/// `read_names`'s walk. `own` holds the names of the lambdas it is in; `held` counts the higher-order calls it is in, whose
/// arguments were done as it reached them.
struct ReadAs<'a> {
    names: &'a mut dyn Names,
    own: Vec<String>,
    depth: usize,
    held: usize,
    any: bool,
}

/// Whether `e` is a higher-order function's call (`grouping::LAMBDAS`).
fn higher(e: &Expr) -> bool { matches!(e, Expr::Function(f) if crate::grouping::LAMBDAS.contains(&function_name(f).as_str())) }

impl VisitorMut for ReadAs<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if (self.depth, self.held) == (0, 0) {
            self.names.query(q);
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if !higher(e) {
            return ControlFlow::Continue(());
        }
        if let (0, 0, Expr::Function(f)) = (self.depth, self.held, &mut *e) {
            if let FunctionArguments::List(l) = &mut f.args {
                for (k, a) in l.args.iter_mut().enumerate() {
                    let (FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(x), .. }) = a else { continue };
                    // (its lambda may still be written as JSON's arrow)
                    let mut own = self.own.clone();
                    if let Expr::Lambda(l) = (k > 0).then(|| lambda(x)).flatten().as_ref().unwrap_or(x) {
                        own.extend(lambda_params(l));
                    }
                    let mut within = ReadAs { names: &mut *self.names, own, depth: 0, held: 0, any: false };
                    let _ = crate::walk::visit_mut(x, &mut within);
                    self.any |= within.any;
                }
            }
        }
        self.held += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if higher(e) {
            self.held -= 1;
        } else if let (0, 0, Expr::Identifier(i)) = (self.depth, self.held, &*e) {
            if self.own.contains(&i.value.to_lowercase()) {
                return ControlFlow::Continue(());
            }
            if let Some(x) = self.names.means(i) {
                (*e, self.any) = (x, true);
            }
        }
        ControlFlow::Continue(())
    }
}

// ---------------------------------------------------------------- DESCRIBE

/// DuckDB's `DESCRIBE t`, `DESCRIBE 'f.csv'` and `DESCRIBE SELECT …` (`DESC` too): a row per column, in order, with its name, its type as SQL
/// names it, whether it takes a NULL, its key (`PRI`, `UNI`) and its DEFAULT, in DuckDB's six columns (`extra` NULL, as there).
/// DataFusion's answer named Arrow's types (`Int32`, `Utf8View`) in three (scales1201/D1). Another form (`DESCRIBE SHARE s`,
/// Spark's `DESCRIBE EXTENDED t`) is left to whoever reads it.
pub async fn describe<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    let Some(from) = described(sql) else { return Ok(None) };
    let cols = described_columns(host, &from).await?;
    if cols.is_empty() {
        return Ok(None);
    }
    let none = "CAST(NULL AS VARCHAR)";
    let said = |v: Option<&str>| v.map_or_else(|| none.to_string(), quote);
    let rows = cols.iter().enumerate().map(|(i, c)| format!("({i}, {}, {}, '{}', {}, {}, {none})", quote(&c.name), quote(&c.sql_type), c.takes_null(), said(c.key), said(c.default.as_deref())));
    Ok(Some(format!(
        "SELECT column_name, column_type, \"null\", \"key\", \"default\", extra FROM (VALUES {}) AS __describe(n, column_name, column_type, \"null\", \"key\", \"default\", extra) ORDER BY n",
        rows.collect::<Vec<_>>().join(", ")
    )))
}

/// `SHOW COLUMNS FROM t` (`IN t`) as DESCRIBE answers it, in DataFusion's six columns: the lake, the table's schema and name,
/// and each column its asker may read, with its one name (`described_columns`) and whether it takes a NULL. (DataFusion
/// planned it over `information_schema.columns`, whose words are Postgres's catalog's: `character varying`, `ARRAY`.)
/// `SHOW FULL COLUMNS` and another form are left to DataFusion.
pub async fn show_columns<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    static SHOW: crate::text::Look = crate::text::Look::new(&["show"], || Regex::new(r#"(?is)^\s*show\s+columns\s+(?:from|in)\s+((?:[^\W\d][\w$-]*|"(?:[^"]|"")+")(?:\s*\.\s*(?:[^\W\d][\w$-]*|"(?:[^"]|"")+")){0,2})\s*;?\s*$"#).expect("a regex"));
    let Some(m) = SHOW.captures(crate::text::first_word(sql)) else { return Ok(None) };
    let from = m[1].to_string();
    let cols = described_columns(host, &from).await?;
    if cols.is_empty() {
        return Ok(None); // (no table, or none of its columns the asker's: DataFusion's own answer, or its refusal)
    }
    let named = crate::text::object_of(&from);
    let (catalog, schema, table) = match named.split('.').collect::<Vec<_>>()[..] {
        [c, s, t] => (c.to_string(), s.to_string(), t.to_string()),
        [s, t] => (host.name(), s.to_string(), t.to_string()),
        _ => (host.name(), "public".to_string(), named.clone()),
    };
    let rows = cols.iter().enumerate().map(|(i, c)| format!("({i}, {}, {}, {}, {}, {}, '{}')", quote(&catalog), quote(&schema), quote(&table), quote(&c.name), quote(&c.sql_type), c.takes_null()));
    Ok(Some(format!(
        "SELECT table_catalog, table_schema, table_name, column_name, data_type, is_nullable FROM (VALUES {}) AS __columns(n, table_catalog, table_schema, table_name, column_name, data_type, is_nullable) ORDER BY n",
        rows.collect::<Vec<_>>().join(", ")
    )))
}

/// A column as DESCRIBE and SHOW COLUMNS say it.
struct Described {
    name: String,
    sql_type: String,
    nullable: bool,
    key: Option<&'static str>,
    default: Option<String>,
}

impl Described {
    fn takes_null(&self) -> &'static str { if self.nullable { "YES" } else { "NO" } }
}

/// The columns DESCRIBE and SHOW COLUMNS name for `from` (a table's name, a quoted file name or a query in parentheses), in
/// order, each its asker may read (`asks::showing`): its name, its type's one name (a table's column by the type it was declared as
/// where its Arrow type doesn't say it, else `type_names::name`), whether it takes a NULL, its key and its DEFAULT. A table's
/// say what it was declared with (`Host::declared`, from the catalog: a plan says every stored column may be NULL).
async fn described_columns<H: crate::front::Host + ?Sized>(host: &H, from: &str) -> Result<Vec<Described>> {
    let cols = crate::asks::shown(host, Ask::Columns(format!("SELECT * FROM {from} LIMIT 0"))).await?; // (the columns its asker may read: `asks::showing`)
    let mut declared = match from.starts_with(['(', '\'']) {
        true => Default::default(),
        false => host.declared(&crate::text::object_of(from)).await,
    };
    Ok(cols.into_iter().map(|c| {
        let d = declared.remove(&c.name).unwrap_or_default();
        Described { name: c.name, sql_type: d.sql_type.unwrap_or(c.sql_type), nullable: c.nullable && !d.not_null, key: d.key, default: d.default }
    }).collect())
}

/// What a DESCRIBE reads, as the FROM its columns are asked of: a table's name, a quoted file name (as a FROM reads it), or a query
/// in parentheses. None for another statement, or another form. It reads past the comments before the statement (`text::first_word`).
fn described(sql: &str) -> Option<String> {
    static DESCRIBE: crate::text::Look = crate::text::Look::new(&["desc"], || Regex::new(r"(?is)^\s*desc(?:ribe)?\s+(.+?)\s*;?\s*$").expect("a regex"));
    static QUERY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^(?:select|from|with|values)\b").expect("a regex"));
    static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"^(?:[^\W\d][\w$-]*|"(?:[^"]|"")+")(?:\s*\.\s*(?:[^\W\d][\w$-]*|"(?:[^"]|"")+")){0,3}$"#).expect("a regex"));
    static FILE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^'(?:[^']|'')+'$").expect("a regex"));
    let m = DESCRIBE.captures(crate::text::first_word(sql))?;
    let what = m[1].trim();
    match (QUERY.is_match(what), NAME.is_match(what)) {
        (true, _) => Some(format!("({}) AS __described", crate::headings::spelled(what))),
        (false, true) if !["share", "table", "extended", "formatted", "history", "detail"].contains(&what.to_lowercase().as_str()) => Some(what.to_string()),
        (false, false) if FILE.is_match(what) => Some(what.to_string()),
        _ => None,
    }
}

/// DuckDB's `INSERT INTO t BY NAME SELECT …` (or `FROM …`): each of the query's columns into the table's column of its
/// name, as `INSERT INTO t (y, id) SELECT …` names them. None for any other text.
pub async fn by_name<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    static BY_NAME: crate::text::Look = crate::text::Look::new(&["insert"], || {
        crate::text::look(r#"(?is)^(\s*insert\s+(?:or\s+\w+\s+)?into\s+(?:"(?:[^"]|"")+"|[\w$-]+)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[\w$-]+))*)\s+by\s+name\s+(.+?)\s*;?\s*$"#)
    });
    let Some(m) = BY_NAME.captures(sql) else { return Ok(None) };
    let (into, rows) = (&m[1], &m[2]);
    let cols = Box::pin(crate::asks::answer(host, Ask::Columns(format!("SELECT * FROM ({rows}) AS __by_name LIMIT 0")))).await?;
    ensure!(!cols.is_empty(), crate::codes::coded("42703", "INSERT … BY NAME: the query has no columns to match by name"));
    Ok(Some(format!("{into} ({}) {rows}", cols.iter().map(|c| name(&c.name)).collect::<Vec<_>>().join(", "))))
}

// ---------------------------------------------------------------- DESCRIBE, SHOW and SUMMARIZE in a FROM

/// DuckDB's `FROM (DESCRIBE t)`, `(SUMMARIZE t)` and `(SHOW TABLES)`, as a query of their rows: each as the query the statement
/// itself is answered by. None where `sql` has none.
pub async fn told_within<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    static TOLD: crate::text::Look = crate::text::Look::new(&["describe", "summarize", "show"], || Regex::new(r"(?i)\(\s*(?:describe|summarize|show)\b").expect("a regex"));
    if !TOLD.is_match(sql) {
        return Ok(None);
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(None) };
    let solid = tokens.solid();
    let is = |i: usize, among: &[&str]| matches!(solid.get(i).map(|t| t.token), Some(Token::Word(w)) if w.quote_style.is_none() && among.iter().any(|k| w.value.eq_ignore_ascii_case(k)));
    let mut edits = vec![];
    for i in 1..solid.len() {
        if !matches!(solid[i].token, Token::LParen) || !is(i + 1, &["describe", "summarize", "show"]) || !(is(i - 1, &["from", "join", "as"]) || matches!(solid[i - 1].token, Token::Comma)) {
            continue;
        }
        let Some(end) = crate::text::closing(&sql[solid[i].start..]).map(|n| solid[i].start + n) else { continue };
        let own = match crate::front::Host::own(host, &sql[solid[i + 1].start..end]).await? {
            crate::front::Own::Answer(q) => Some(q),
            crate::front::Own::Go(said) => match (summarize(host, &said).await?, describe(host, &said).await?) {
                (None, None) => show_columns(host, &said).await?,
                (summary, columns) => summary.or(columns),
            },
        };
        if let Some(q) = own {
            edits.push((solid[i].end, end, q));
        }
    }
    Ok(if edits.is_empty() { None } else { crate::text::spliced(sql, edits) })
}

// ---------------------------------------------------------------- SUMMARIZE

/// DuckDB's `SUMMARIZE t` (or `SUMMARIZE SELECT …`): a row per column (its type, least and
/// greatest value, distinct values about, mean, standard deviation, quartiles, count and share
/// of NULLs), from one pass over the rows.
pub async fn summarize<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    static SUMMARIZE: crate::text::Look = crate::text::Look::new(&["summarize"], || Regex::new(r"(?is)^\s*summarize\s+(.+?)\s*;?\s*$").expect("a regex"));
    let Some(m) = SUMMARIZE.captures(sql) else { return Ok(None) };
    let what = m[1].trim();
    let from = match Regex::new(r"(?i)^(select|from|with|values)\b").expect("a regex").is_match(what) {
        true => format!("({}) AS __summarized", crate::headings::spelled(what)),
        false => what.to_string(),
    };
    let cols = Box::pin(crate::asks::answer(host, Ask::Columns(format!("SELECT * FROM {from} LIMIT 0")))).await?;
    ensure!(!cols.is_empty(), crate::codes::coded("42703", "SUMMARIZE: no columns"));
    let list = |f: &dyn Fn(&Column) -> String| format!("[{}]", cols.iter().map(f).collect::<Vec<_>>().join(", "));
    let c = |col: &Column| name(&col.name);
    let numeric = |col: &Column, e: String, or: &str| if col.numeric { e } else { or.to_string() };
    let quartile = |q: f64| move |col: &Column| numeric(col, format!("CAST(approx_percentile_cont({}, {q}) AS VARCHAR)", c(col)), "CAST(NULL AS VARCHAR)");
    let stats = [
        ("mins", list(&|col| format!("CAST(min({}) AS VARCHAR)", c(col)))),
        ("maxs", list(&|col| format!("CAST(max({}) AS VARCHAR)", c(col)))),
        ("uniques", list(&|col| format!("approx_distinct(CAST({} AS VARCHAR))", c(col)))),
        ("avgs", list(&|col| numeric(col, format!("avg(CAST({} AS DOUBLE))", c(col)), "CAST(NULL AS DOUBLE)"))),
        ("stds", list(&|col| numeric(col, format!("stddev(CAST({} AS DOUBLE))", c(col)), "CAST(NULL AS DOUBLE)"))),
        ("q25s", list(&quartile(0.25))),
        ("q50s", list(&quartile(0.5))),
        ("q75s", list(&quartile(0.75))),
        ("nulls", list(&|col| format!("round(100.0 * (count(*) - count({})) / NULLIF(count(*), 0), 2)", c(col)))),
    ];
    let inner = stats.iter().map(|(n, l)| format!("{l} AS {n}")).collect::<Vec<_>>().join(", ");
    Ok(Some(format!(
        "SELECT unnest({}) AS column_name, unnest({}) AS column_type, unnest(mins) AS min, unnest(maxs) AS max, unnest(uniques) AS approx_unique, \
         unnest(avgs) AS avg, unnest(stds) AS std, unnest(q25s) AS q25, unnest(q50s) AS q50, unnest(q75s) AS q75, unnest(counts) AS count, \
         unnest(nulls) AS null_percentage FROM (SELECT {inner}, {} AS counts FROM {from}) AS __summary",
        list(&|col| quote(&col.name)),
        list(&|col| quote(&col.sql_type)),
        list(&|_| "count(*)".into()),
    )))
}

// ---------------------------------------------------------------- lambdas

/// A query whose text holds a higher-order function's `x -> …`, as a statement whose lambdas are
/// lambdas. SQL's text keeps them as `->` everywhere (the generic dialect reads that as JSON's
/// arrow, which `->` elsewhere still is), so such a query, an EXPLAIN's and a PREPARE's too, is planned from this tree
/// (`engine::sql`), the same way on every node. Read from `tree`, the query's parse, where its caller hands one down (a door's query:
/// `engine::planned_from`), else from its text's. None for any other text.
pub fn lambdas(sql: &str, tree: Option<&crate::context::Parsed>) -> Option<datafusion::sql::parser::Statement> {
    if !sql.contains("->") {
        return None;
    }
    let mut stmts = match tree {
        Some(tree) => (**tree).as_ref().ok()?.clone(), // (its own copy of the parse handed down)
        None => crate::parsed::generic(sql).ok()?, // (the statement's kept parse, its own copy)
    };
    let [stmt @ (Statement::Query(_) | Statement::Insert(_) | Statement::Explain { .. } | Statement::Prepare { .. })] = stmts.as_mut_slice() else { return None };
    let mut found = false;
    let _ = crate::walk::visit_expressions_mut(stmt, |e| {
        let mut with_index = None;
        if let Expr::Function(f) = e {
            if crate::grouping::LAMBDAS.contains(&function_name(f).as_str()) {
                if let FunctionArguments::List(l) = &mut f.args {
                    for a in l.args.iter_mut().skip(1) {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a {
                            if let Some(lambda) = lambda(x) {
                                *x = lambda;
                                fields_of_params(x);
                                found = true;
                            }
                        }
                    }
                }
                with_index = indexed(f);
            }
        }
        if let Some(x) = with_index {
            *e = x;
        }
        ControlFlow::<()>::Continue(())
    });
    found.then(|| datafusion::sql::parser::Statement::Statement(Box::new(stmts.remove(0))))
}

/// A lambda's `x.a`, `x` its parameter, as the field `x['a']` (DuckDB's), where SQL would read table x's column a.
fn fields_of_params(e: &mut Expr) {
    let Expr::Lambda(l) = e else { return };
    let names: Vec<String> = match &l.params {
        OneOrManyWithParens::One(p) => vec![ident(&p.name)],
        OneOrManyWithParens::Many(ps) => ps.iter().map(|p| ident(&p.name)).collect(),
    };
    let _ = crate::walk::visit_expressions_mut(&mut *l.body, |e| {
        if let Expr::CompoundIdentifier(ids) = e {
            if ids.len() > 1 && names.contains(&ident(&ids[0])) {
                let field = |id: &Ident| AccessExpr::Subscript(Subscript::Index { index: Expr::value(Value::SingleQuotedString(ident(id))) });
                *e = Expr::CompoundFieldAccess { root: Box::new(Expr::Identifier(ids[0].clone())), access_chain: ids[1..].iter().map(field).collect() };
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// DuckDB's lambda that takes each element's position too (`list_transform(l, (x, i) -> x + i)`, `list_filter(l, (x, i)
/// -> i > 1)`, from 1), as a lambda of one parameter, which is what DataFusion's take: over the list zipped with its
/// positions, `x` each pair's first field and `i` its second; a filter's pairs are then read back to their elements.
/// None for any other call, and for a body with a lambda of its own that names `x` or `i` again.
fn indexed(f: &Function) -> Option<Expr> {
    let filter = match function_name(f).as_str() {
        "array_transform" | "list_transform" => false,
        "array_filter" | "list_filter" => true,
        _ => return None,
    };
    let FunctionArguments::List(l) = &f.args else { return None };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(list)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Lambda(lambda)))] = l.args.as_slice() else { return None };
    let OneOrManyWithParens::Many(params) = &lambda.params else { return None };
    let [x, i] = params.as_slice() else { return None };
    let (x, i) = (ident(&x.name), ident(&i.name));
    let mut body = (*lambda.body).clone();
    let named_again = crate::walk::visit_expressions(&body, |e| match e {
        Expr::Lambda(inner) => match &inner.params {
            OneOrManyWithParens::One(p) => [p].into_iter().any(|p| [&x, &i].contains(&&ident(&p.name))),
            OneOrManyWithParens::Many(ps) => ps.iter().any(|p| [&x, &i].contains(&&ident(&p.name))),
        }
        .then_some(ControlFlow::Break(()))
        .unwrap_or(ControlFlow::Continue(())),
        _ => ControlFlow::Continue(()),
    });
    if named_again.is_break() {
        return None;
    }
    const PAIR: &str = "__pair";
    let field = |n: &str| Expr::CompoundFieldAccess {
        root: Box::new(Expr::Identifier(Ident::new(PAIR))),
        access_chain: vec![AccessExpr::Subscript(Subscript::Index { index: Expr::value(Value::SingleQuotedString(n.into())) })],
    };
    let _ = crate::walk::visit_expressions_mut(&mut body, |e| {
        let read = match e {
            Expr::Identifier(id) if ident(id) == x => Some(field("1")),
            Expr::Identifier(id) if ident(id) == i => Some(field("2")),
            Expr::CompoundIdentifier(ids) if ids.len() > 1 && ident(&ids[0]) == x => Some(Expr::CompoundFieldAccess {
                root: Box::new(field("1")),
                access_chain: ids[1..].iter().map(|id| AccessExpr::Dot(Expr::Identifier(id.clone()))).collect(),
            }),
            _ => None,
        };
        if let Some(read) = read {
            *e = read;
        }
        ControlFlow::<()>::Continue(())
    });
    let one = |body: Expr| Expr::Lambda(LambdaFunction { params: OneOrManyWithParens::One(LambdaFunctionParameter { name: Ident::new(PAIR), data_type: None }), body: Box::new(body), syntax: LambdaSyntax::Arrow });
    let pairs = templated("arrays_zip($_1, range(1, CAST(array_length($_1) AS BIGINT) + 1))", &[list.clone()]);
    let call = |name: &str, args: Vec<Expr>| {
        let mut g = f.clone();
        if let Some(last) = g.name.0.last_mut() {
            *last = ObjectNamePart::Identifier(Ident::new(name));
        }
        if let FunctionArguments::List(l) = &mut g.args {
            l.args = args.into_iter().map(|a| FunctionArg::Unnamed(FunctionArgExpr::Expr(a))).collect();
        }
        Expr::Function(g)
    };
    Some(if filter {
        call("array_transform", vec![call("array_filter", vec![pairs, one(body)]), one(field("1"))])
    } else {
        call("array_transform", vec![pairs, one(body)])
    })
}

/// `regexp_matches` in a call's lambda (`COLUMNS(c -> …)`, `list_filter(l, x -> …)`) is DuckDB's, as the lambda is: whether the
/// text matches, `regexp_like` here. Anywhere else it is Postgres's set of rows (`pg_json_sets`). Whether `e` had one.
pub(crate) fn lambda_matches(e: &mut Expr) -> bool {
    let mut any = false;
    let Expr::Function(Function { args: FunctionArguments::List(list), .. }) = e else { return false };
    for a in &mut list.args {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a else { continue };
        if !is_lambda(x) {
            continue;
        }
        let _ = crate::walk::visit_expressions_mut(x, |e| {
            if let Expr::Function(f) = e {
                if function_name(f) == "regexp_matches" {
                    f.name = ObjectName::from(vec![Ident::new("regexp_like")]);
                    any = true;
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    any
}

/// Whether an argument is a lambda, or one that came as JSON's arrow (`lambda`), whose body takes the ANDs and ORs after it.
/// (A loop, as a condition may be a chain of thousands.)
fn is_lambda(e: &Expr) -> bool {
    let mut first = e;
    while let Expr::BinaryOp { left, op: BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor, .. } = first {
        first = left;
    }
    match first {
        Expr::Lambda(_) => true,
        Expr::BinaryOp { left, op: BinaryOperator::Arrow, .. } => matches!(**left, Expr::Identifier(_) | Expr::Nested(_) | Expr::Tuple(_)),
        _ => false,
    }
}

/// `x -> body` (or `(x, y) -> body`) read as JSON's arrow, as a lambda. The arrow binds tighter
/// than AND and OR, so `x -> a AND b` came as `(x -> a) AND b`: the body takes what follows.
pub(crate) fn lambda(e: &Expr) -> Option<Expr> {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::Arrow, right } => {
            let param = |i: &Ident| LambdaFunctionParameter { name: i.clone(), data_type: None };
            let params = match &**left {
                Expr::Identifier(i) => OneOrManyWithParens::One(param(i)),
                Expr::Nested(n) => match &**n {
                    Expr::Identifier(i) => OneOrManyWithParens::One(param(i)),
                    _ => return None,
                },
                Expr::Tuple(t) => OneOrManyWithParens::Many(t.iter().map(|x| match x {
                    Expr::Identifier(i) => Some(param(i)),
                    _ => None,
                }).collect::<Option<Vec<_>>>()?),
                _ => return None,
            };
            Some(Expr::Lambda(LambdaFunction { params, body: right.clone(), syntax: LambdaSyntax::Arrow }))
        }
        Expr::BinaryOp { left, op: op @ (BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor), right } => {
            let Expr::Lambda(l) = lambda(left)? else { return None };
            Some(Expr::Lambda(LambdaFunction { params: l.params, body: Box::new(Expr::BinaryOp { left: l.body, op: op.clone(), right: right.clone() }), syntax: LambdaSyntax::Arrow }))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An aliased write's references as Postgres 16 answers them, once the alias is off: each relation named as the table gets a
    /// name of its own (`t_1`), a qualifier of the table's name with no such relation is refused (42P01), and a relation named as
    /// the alias is refused (0A000). The statement in and the statement out, both read the same way, so only what they mean is compared.
    #[test]
    fn aliased_writes_name_the_table_as_postgres_does() {
        let written = |sql: &str| -> Result<String> {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
            unalias(&mut stmts[0])?;
            Ok(crate::text::sql(&stmts[0]))
        };
        for (sql, wanted) in [
            ("DELETE FROM t AS x WHERE x.id > 1", "DELETE FROM t WHERE t.id > 1"),
            ("DELETE FROM t AS x WHERE \"x\u{1}\" IS NOT NULL", "DELETE FROM t WHERE \"t\u{1}\" IS NOT NULL"),
            ("UPDATE t AS x SET id = x.id + 1 WHERE x.id = 1 RETURNING x.id, x.*", "UPDATE t SET id = t.id + 1 WHERE t.id = 1 RETURNING t.id, t.*"),
            ("UPDATE t AS x SET c = (SELECT t.c FROM t WHERE t.id = 2) WHERE id = 1", "UPDATE t SET c = (SELECT t_1.c FROM t AS t_1 WHERE t_1.id = 2) WHERE id = 1"),
            ("DELETE FROM t AS x WHERE EXISTS (SELECT 1 FROM t WHERE t.id > x.id)", "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t AS t_1 WHERE t_1.id > t.id)"),
            ("UPDATE t AS x SET id = 1 FROM t WHERE t.id = x.id AND t.id = 2", "UPDATE t SET id = 1 FROM t AS t_1 WHERE t_1.id = t.id AND t_1.id = 2"),
            ("DELETE FROM t AS x USING t WHERE t.id = x.id AND t.id = 2", "DELETE FROM t USING t AS t_1 WHERE t_1.id = t.id AND t_1.id = 2"),
            ("DELETE FROM t AS x WHERE t = 1", "DELETE FROM t WHERE t = 1"),
            ("DELETE FROM main.t AS x WHERE x.id = 1 AND (SELECT count(*) FROM main.t WHERE main.t.id > 1) > 0", "DELETE FROM main.t WHERE t.id = 1 AND (SELECT count(*) FROM main.t AS t_1 WHERE t_1.id > 1) > 0"),
            ("DELETE FROM t AS x WHERE x.s.a = 1", "DELETE FROM t WHERE t.s.a = 1"),
            ("DELETE FROM t WHERE t.id > 1", "DELETE FROM t WHERE t.id > 1"),
        ] {
            let got = written(sql).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            assert_eq!(got, written(wanted).unwrap(), "{sql}");
        }
        let refused = |sql: &str| {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
            let e = unalias(&mut stmts[0]).expect_err(sql);
            (crate::codes::of(&e).to_string(), e.to_string())
        };
        for (sql, code, said) in [
            ("UPDATE t AS x SET id = t.id + 1 WHERE x.id = 1", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("DELETE FROM t AS x WHERE t.id > 1", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("UPDATE t AS x SET c = 'q' RETURNING t.*", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("UPDATE t AS x SET c = (SELECT t.c FROM t WHERE t.id = 2) WHERE t.id = 1", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("DELETE FROM main.t AS x WHERE main.t.id = 1", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("DELETE FROM t AS x WHERE x.s.a = 1 AND t.s.a = 2", "42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"),
            ("UPDATE t AS x SET id = 1 FROM u AS x", "0A000", "x is the alias of t here, and another relation of this statement is named x: give that one another name"),
            ("DELETE FROM t AS x USING t WHERE t = 1", "0A000", "x is the alias of t here, and another relation of this statement is named t: give that one another name"),
        ] {
            let (got, text) = refused(sql);
            assert_eq!((got.as_str(), text.as_str()), (code, said), "{sql}");
        }
    }

    /// A subquery's ORDER BY, LIMIT and FETCH read the subquery's own relations, as Postgres 16 and DuckDB answer them. Each
    /// statement is checked against its alias-free form (`t_1`, `t_2`: the relations named as the table, in the order they are read),
    /// which both databases answer alike; the UNION's ORDER BY that names a relation is refused as Postgres refuses it.
    #[test]
    fn aliased_subqueries_order_by_their_own_relations() {
        let written = |sql: &str| -> Result<String> {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
            unalias(&mut stmts[0])?;
            Ok(crate::text::sql(&stmts[0]))
        };
        for (sql, wanted) in [
            ("DELETE FROM t AS x WHERE id IN (SELECT t.id FROM t WHERE t.c = (SELECT t.c FROM t ORDER BY t.id DESC LIMIT 1))",
                "DELETE FROM t WHERE id IN (SELECT t_1.id FROM t AS t_1 WHERE t_1.c = (SELECT t_2.c FROM t AS t_2 ORDER BY t_2.id DESC LIMIT 1))"),
            ("UPDATE t AS x SET c = (SELECT t.c FROM t ORDER BY t.id DESC LIMIT 1) FROM t WHERE t.id = x.id AND t.id = 1",
                "UPDATE t SET c = (SELECT t_2.c FROM t AS t_2 ORDER BY t_2.id DESC LIMIT 1) FROM t AS t_1 WHERE t_1.id = t.id AND t_1.id = 1"),
            ("DELETE FROM t AS x WHERE id = (SELECT t.id FROM t ORDER BY t.c LIMIT 1)",
                "DELETE FROM t WHERE id = (SELECT t_1.id FROM t AS t_1 ORDER BY t_1.c LIMIT 1)"),
            ("DELETE FROM t AS x WHERE id IN (SELECT t.id FROM t WHERE t.id > 1 UNION SELECT t.id FROM t WHERE t.id < x.id ORDER BY id DESC LIMIT 1)",
                "DELETE FROM t WHERE id IN (SELECT t_1.id FROM t AS t_1 WHERE t_1.id > 1 UNION SELECT t_2.id FROM t AS t_2 WHERE t_2.id < t.id ORDER BY id DESC LIMIT 1)"),
            ("DELETE FROM t AS x WHERE id IN (WITH q AS (SELECT t.id, t.c FROM t ORDER BY t.c DESC LIMIT 2) SELECT t.id FROM q AS t ORDER BY t.id)",
                "DELETE FROM t WHERE id IN (WITH q AS (SELECT t_1.id, t_1.c FROM t AS t_1 ORDER BY t_1.c DESC LIMIT 2) SELECT t_2.id FROM q AS t_2 ORDER BY t_2.id)"),
            ("DELETE FROM t AS x WHERE id = (SELECT t.id FROM t WHERE t.c = (SELECT t.c FROM t ORDER BY t.id DESC LIMIT 1) ORDER BY t.id LIMIT 1)",
                "DELETE FROM t WHERE id = (SELECT t_1.id FROM t AS t_1 WHERE t_1.c = (SELECT t_2.c FROM t AS t_2 ORDER BY t_2.id DESC LIMIT 1) ORDER BY t_1.id LIMIT 1)"),
        ] {
            let got = written(sql).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            assert_eq!(got, written(wanted).unwrap(), "{sql}");
        }
        let mut stmts = Parser::parse_sql(&GenericDialect {}, "DELETE FROM t AS x WHERE id IN (SELECT t.id FROM t UNION SELECT t.id FROM t ORDER BY t.id)").unwrap();
        let e = unalias(&mut stmts[0]).expect_err("a UNION's ORDER BY naming a relation");
        let (code, text) = (crate::codes::of(&e).to_string(), e.to_string());
        assert_eq!((code.as_str(), text.as_str()), ("42P01", "invalid reference to FROM-clause entry for table \"t\": write x, the alias it has here"));
    }

    /// A pivot's condition is its aggregate's, also inside another call: `coalesce(sum(x), 0) FILTER (…)` was every value's total.
    #[test]
    fn a_pivots_condition_is_its_aggregates() {
        for (total, said) in [
            ("sum(x)", "sum(x) FILTER (WHERE g = 1)"),
            ("coalesce(sum(x), 0)", "coalesce(sum(x) FILTER (WHERE g = 1), 0)"),
            ("round(sum(x) FILTER (WHERE a OR b) / count(*), 1)", "round(sum(x) FILTER (WHERE (a OR b) AND g = 1) / count(*) FILTER (WHERE g = 1), 1)"),
            ("round(my_total(x), 1)", "round(my_total(x) FILTER (WHERE g = 1), 1)"),
            ("string_agg(upper(k), ',')", "string_agg(upper(k), ',') FILTER (WHERE g = 1)"),
        ] {
            assert_eq!(crate::text::print(&total_where(&expr(total).unwrap(), "g = 1").unwrap()), said, "{total}");
        }
        let e = total_where(&expr("round(x, 1)").unwrap(), "g = 1").unwrap_err().to_string();
        assert!(e.contains("round(x, 1) adds nothing up"), "{e}");
    }

    /// DuckDB's PIVOT and UNPIVOT statements read as the old text pass wrote them (`reordered`), its clauses in any case,
    /// a FROM item of any kind, with a hook's form inside; and refused where it refused them, said where the parse stopped.
    #[test]
    fn pivot_statements_read_as_the_text_pass_wrote() {
        for (sql, wrote) in [
            ("PIVOT t ON g USING sum(x) GROUP BY id", "SELECT * FROM (SELECT id, g, x FROM t) AS __pivot PIVOT (sum(x) FOR g IN (ANY))"),
            ("PIVOT t ON g IN ('a', 'b') USING sum(x) AS s ORDER BY 1 LIMIT 3", "SELECT * FROM t PIVOT (sum(x) AS s FOR g IN ('a', 'b')) ORDER BY 1 LIMIT 3"),
            ("PIVOT (SELECT * FROM t) ON g", "SELECT * FROM (SELECT * FROM t) PIVOT (count(*) FOR g IN (ANY))"),
            ("PIVOT t ON g", "SELECT * FROM t PIVOT (count(*) FOR g IN (ANY))"),
            ("pivot t on g using sum(x) as total, max(y) group by id, k order by id", "SELECT * FROM (SELECT id, k, g, x, y FROM t) AS __pivot PIVOT (sum(x) as total, max(y) FOR g IN (ANY)) order by id"),
            ("PIVOT t ON t.g USING sum(t.x) GROUP BY t.id, t.g", "SELECT * FROM (SELECT t.id, t.g, t.x FROM t) AS __pivot PIVOT (sum(t.x) FOR t.g IN (ANY))"),
            ("PIVOT t ON g IN (1, 2) USING count(*) GROUP BY id LIMIT 5", "SELECT * FROM (SELECT id, g FROM t) AS __pivot PIVOT (count(*) FOR g IN (1, 2)) LIMIT 5"),
            ("PIVOT s.t AS a ON g USING avg(x)", "SELECT * FROM s.t AS a PIVOT (avg(x) FOR g IN (ANY))"),
            ("PIVOT t ON g USING max(cardinality(list_filter(l, LAMBDA x: x > 1)))", "SELECT * FROM t PIVOT (max(cardinality(list_filter(l, x -> x > 1))) FOR g IN (ANY))"),
            ("PIVOT t ON g USING sum(x) GROUP BY coalesce(a, b), id", "SELECT * FROM (SELECT coalesce(a, b), id, g, x FROM t) AS __pivot PIVOT (sum(x) FOR g IN (ANY))"),
            ("UNPIVOT t ON a, b INTO NAME k VALUE v ORDER BY 1", "SELECT * FROM t UNPIVOT (v FOR k IN (a, b)) ORDER BY 1"),
            ("UNPIVOT t ON a, b", "SELECT * FROM t UNPIVOT (value FOR name IN (a, b))"),
            ("unpivot (SELECT * FROM t) on a, b into name \"K\" value v limit 2", "SELECT * FROM (SELECT * FROM t) UNPIVOT (v FOR \"K\" IN (a, b)) limit 2"),
            ("UNPIVOT t ON a ORDER BY 1 LIMIT 3; SELECT 1", "SELECT * FROM t UNPIVOT (value FOR name IN (a)) ORDER BY 1 LIMIT 3; SELECT 1"),
        ] {
            assert_eq!(crate::parsed::read(sql).unwrap(), Parser::parse_sql(&GenericDialect {}, wrote).unwrap(), "{sql}");
        }
        for (sql, said) in [
            ("PIVOT t USING sum(x)", "PIVOT: ON names the column (PIVOT orders ON item USING sum(amount)) at Line: 1, Column: 21"),
            ("PIVOT t ON g, h", "PIVOT's ON"),
            ("PIVOT t ON g + 1", "PIVOT … ON one column (and IN its values); a pivot on several columns isn't taken yet at Line: 1, Column: 17"),
            ("UNPIVOT t ON a INTO k v", "UNPIVOT … INTO NAME n VALUE v at Line: 1, Column: 24"),
        ] {
            let e = crate::parsed::read(sql).unwrap_err().to_string();
            assert!(e.contains(said), "{sql}: {e}");
        }
    }

    #[test]
    fn a_columns_lambda_reads_each_name() {
        let body = |sql: &str| -> (String, Box<Expr>) {
            let e = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_expr()).expect("parses");
            match lambda(&e) {
                Some(Expr::Lambda(LambdaFunction { params: OneOrManyWithParens::One(p), body, .. })) => (p.name.value, body),
                _ => panic!("{sql}: no lambda"),
            }
        };
        let names = ["id", "idx", "Name", "y"];
        let held = |sql: &str| {
            let (p, b) = body(sql);
            names.iter().filter(|n| name_holds(&b, &p, n).unwrap_or_else(|e| panic!("{sql}: {e}"))).copied().collect::<Vec<_>>()
        };
        assert_eq!(held("c -> c LIKE 'i%'"), ["id", "idx"]);
        assert_eq!(held("c -> c ILIKE 'n%' OR c = 'y'"), ["Name", "y"]);
        assert_eq!(held("c -> NOT c IN ('id', 'y')"), ["idx", "Name"]);
        assert_eq!(held("c -> length(c) > 2 AND lower(c) <> 'name'"), ["idx"]);
        assert_eq!(held("c -> regexp_matches(c, 'd')"), ["id", "idx"]);
        assert_eq!(held(r"c -> (regexp_like(c, '\A(?:id|y)\z'))"), ["id", "y"]); // (`regexp_full_match(c, 'id|y')`, written so too)
        // (a lambda's SIMILAR TO matches the whole name, as DuckDB 2.0 answers it: `'i'` takes none of these, 12-06 audit M2)
        assert_eq!(held("c -> c SIMILAR TO 'id|y'"), ["id", "y"]);
        assert_eq!(held("c -> c SIMILAR TO 'i'"), Vec::<&str>::new());
        // (Postgres's SIMILAR TO and LIKE, as a WHERE reads them: `%` any text, a backslash escaping; 12-07 audit M6)
        assert_eq!(held("c -> c SIMILAR TO 'i%'"), ["id", "idx"]);
        assert_eq!(held("c -> c SIMILAR TO 'i.%'"), Vec::<&str>::new());
        assert_eq!(held("c -> c LIKE 'id\\_'"), Vec::<&str>::new());
        assert_eq!(held("c -> c LIKE 'i!d%' ESCAPE '!'"), ["id", "idx"]);
        assert_eq!(held("c -> regexp_full_match(c, 'i.*')"), ["id", "idx"]);
        assert_eq!(held("c -> starts_with(c, 'i') AND NOT ends_with(c, 'x')"), ["id"]);
        let (p, b) = body("c -> md5(c) = 'x'");
        assert!(name_holds(&b, &p, "id").unwrap_err().to_string().contains("reads md5"));
        let (p, b) = body("c -> length(c)");
        assert!(name_holds(&b, &p, "id").unwrap_err().to_string().contains("true or false"));
    }

    #[test]
    fn a_dot_call_is_the_function_of_what_stands_before_it() {
        let read = |sql: &str, made: &dyn Fn(&Function) -> bool| {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parses");
            dot_calls(&mut stmts, made);
            stmts[0].to_string()
        };
        let none = |_: &Function| false;
        assert_eq!(read("SELECT y.upper() AS a FROM u", &none), "SELECT upper(y) AS a FROM u");
        assert_eq!(read("SELECT y.repeat(2), y.concat('!', 'x') FROM u", &none), "SELECT repeat(y, 2), concat(y, '!', 'x') FROM u");
        assert_eq!(read("SELECT u.y.upper() FROM u", &none), "SELECT upper(u.y) FROM u");
        assert_eq!(read("SELECT 'abc'.length() AS b", &none), "SELECT length('abc') AS b");
        assert_eq!(read("SELECT y.lower().upper() FROM u", &none), "SELECT upper(lower(y)) FROM u");
        assert_eq!(read("SELECT upper(y).length() FROM u", &none), "SELECT length(upper(y)) FROM u");
        // (a function sqlparser reads in a grammar of its own: the tree its text reads as)
        for (sql, wrote) in [
            ("SELECT s.trim(), u.s.substr(1, 2).upper(), ('a' || s).trim('a') FROM u", "SELECT TRIM(s), upper(SUBSTR(u.s, 1, 2)), TRIM(('a' || s), 'a') FROM u"),
            ("SELECT x.ceil(), (x + 1).floor() FROM u", "SELECT CEIL(x), FLOOR((x + 1)) FROM u"),
        ] {
            let mut stmts = crate::parsed::once(sql).expect("parses");
            dot_calls(&mut stmts, &none);
            assert_eq!(stmts, crate::parsed::once(wrote).expect("parses"), "{sql}: {}", stmts[0]);
        }
        assert_eq!(read("SELECT l.list_transform(x -> x + 1).list_sum() FROM t", &none), "SELECT list_sum(list_transform(l, x -> x + 1)) FROM t");
        // (a schema's own function, Pondra's, Postgres's catalogs' and BigQuery's SAFE.: as written)
        assert_eq!(read("SELECT s.f(x) FROM t", &|f| f.name.to_string() == "s.f"), "SELECT s.f(x) FROM t");
        assert_eq!(read("SELECT pg_catalog.upper(y), pondra.cut(1), SAFE.divide(1, 0) FROM u", &none), "SELECT pg_catalog.upper(y), pondra.cut(1), SAFE.divide(1, 0) FROM u");
        // (a stored view's text is kept: it is read again where it is read)
        assert_eq!(read("CREATE VIEW v AS SELECT y.upper() FROM u", &none), "CREATE VIEW v AS SELECT y.upper() FROM u");
        // (a function or macro the same request makes first is its own: 12-06 audit L13)
        let macros = Parser::parse_sql(&datafusion::sql::sqlparser::dialect::DuckDbDialect {}, "CREATE MACRO s.f(x) AS x + 1; SELECT s.f(1)").expect("parses");
        assert_eq!(made_here(&macros, "lake"), BTreeSet::from([crate::text::local_in("lake", "s.f").unwrap()]));
        let functions = Parser::parse_sql(&GenericDialect {}, "CREATE FUNCTION s.g(x INT) RETURNS INT AS 'SELECT x'; SELECT s.f(1)").expect("parses");
        assert_eq!(made_here(&functions, "lake"), BTreeSet::from([crate::text::local_in("lake", "s.g").unwrap()]));
        assert!(wants_methods("SELECT y.upper() FROM u") && wants_methods("SELECT 'abc' . length()") && !wants_methods("SELECT u.y, 1.5 FROM u"));
        assert!(!wants_methods("SELECT * FROM pondra.diff('a', 'b')") && !wants_methods("SELECT PG_CATALOG.upper(y) FROM u") && wants_methods("SELECT pondra.x.upper() FROM u"));
    }

    #[test]
    fn a_position_is_the_froms_column() {
        let col = |t: &str, n: &str| Column { table: Some(t.into()), name: n.into(), numeric: false, sql_type: "VARCHAR".into(), nullable: true, fields: vec![] };
        let cols = [col("u", "id"), col("u", "y"), col("w", "id")];
        let read = |sql: &str| -> Result<String> {
            let Statement::Query(mut q) = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").remove(0) else { panic!() };
            let SetExpr::Select(s) = q.body.as_mut() else { panic!() };
            positions(s, &cols)?;
            Ok(q.to_string())
        };
        assert_eq!(read("SELECT #1, #2 || 'x' AS z FROM u JOIN w ON true WHERE #3 > 1").unwrap(), r#"SELECT "u"."id", "y" || 'x' AS z FROM u JOIN w ON true WHERE "w"."id" > 1"#);
        // (a subquery's #n is its own FROM's, and a quoted "#1" is a name)
        assert_eq!(read(r##"SELECT #2, (SELECT max(#1) FROM w) AS m, "#1" FROM u"##).unwrap(), r##"SELECT "y", (SELECT max(#1) FROM w) AS m, "#1" FROM u"##);
        assert_eq!(crate::codes::of(&read("SELECT #4 FROM u").unwrap_err()), "42703");
        // (GROUP BY reads #n as the select list does; ORDER BY's #n is the list's item, as a number: DuckDB 2.0's answers, 12-06 audit L12)
        assert_eq!(read("SELECT #2, count(*) FROM u GROUP BY #2").unwrap(), r#"SELECT "y", count(*) FROM u GROUP BY "y""#);
        let order = |sql: &str| -> Result<String> {
            let Statement::Query(mut q) = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").remove(0) else { panic!() };
            order_positions(&mut q)?;
            Ok(q.to_string())
        };
        assert_eq!(order("SELECT k, s FROM t ORDER BY #2 DESC, #1").unwrap(), "SELECT k, s FROM t ORDER BY 2 DESC, 1");
        assert_eq!(crate::codes::of(&order("SELECT k, s FROM t ORDER BY #3").unwrap_err()), "42703");
    }

    #[test]
    fn a_limit_of_a_share_is_the_share_of_the_rows() {
        // (read by the hook `friendly.spelled` as its old text pass wrote: `built_tests::dialect::the_spelled_forms_read_as_their_text_pass_wrote`)
        let read = |sql| crate::parsed::read(sql).unwrap();
        let generic = |sql: &str| Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        assert_eq!(read("SELECT id FROM t ORDER BY id LIMIT 25%"), generic("SELECT id FROM t ORDER BY id LIMIT pondra_limit_percent(25)"));
        assert!(wanted("SELECT id FROM t ORDER BY id LIMIT pondra_limit_percent(25)")); // (the hook's call is the tree pass's look)
        // (a remainder: generic reads it, and the hook leaves it as generic reads it when the fallback dialect is asked)
        for q in ["SELECT id % 3 FROM t LIMIT 2", "SELECT id FROM t LIMIT 25 % 7", "SELECT id FROM t LIMIT 10 % -3", "SELECT id FROM t LIMIT 10 % $1", "SELECT id FROM t LIMIT 10 % +3", "SELECT id FROM t LIMIT 10 % abs(-3)", "SELECT id FROM t LIMIT 10 % '3'", "SELECT * FROM t TABLESAMPLE (10 PERCENT) LIMIT 3"] {
            assert_eq!(read(q), generic(q), "{q}");
            assert_eq!(crate::dialect::parse(q).0.unwrap(), generic(q), "{q}");
        }
        let shared = |sql: &str| -> Result<String> {
            let mut q = query(sql)?;
            kept_share(&mut q)?;
            Ok(q.to_string())
        };
        let s = shared("SELECT id, t.name AS n FROM t ORDER BY 2 DESC, t.id LIMIT pondra_limit_percent(25) OFFSET 2").unwrap();
        for part in ["SELECT * EXCLUDE (__pondra_n, __pondra_c, __pondra_order_0) FROM (SELECT *, row_number() OVER (ORDER BY n DESC, __pondra_order_0) AS __pondra_n, count(*) OVER () AS __pondra_c FROM (SELECT id, t.name AS n, t.id AS __pondra_order_0 FROM t) AS __pondra_q) AS __pondra_r", "WHERE __pondra_n > 2 AND __pondra_n <= 2 + FLOOR(__pondra_c * 25 / 100.0) ORDER BY __pondra_n"] {
            assert!(s.contains(part) && !s.contains("LIMIT"), "{s}");
        }
        let s = shared("WITH w AS (SELECT 1 AS id) SELECT id FROM w UNION ALL SELECT 2 LIMIT pondra_limit_percent(50)").unwrap();
        assert!(s.starts_with("WITH w AS (SELECT 1 AS id) SELECT * EXCLUDE") && s.contains("row_number() OVER () AS __pondra_n") && s.contains("FROM (SELECT id FROM w UNION ALL SELECT 2) AS __pondra_q"), "{s}");
        // (an item with no name is ordered by as a copy of it, but in a DISTINCT, whose rows a copy might change)
        assert!(shared("SELECT id + 1 FROM t ORDER BY 1 LIMIT pondra_limit_percent(10)").unwrap().contains("FROM (SELECT id + 1, id + 1 AS __pondra_order_0 FROM t)"));
        assert_eq!(crate::codes::of(&shared("SELECT DISTINCT id + 1 FROM t ORDER BY 1 LIMIT pondra_limit_percent(10)").unwrap_err()), "0A000");
        // (a share from 0% to 100%, a number: the call's share is written into the query)
        for past in ["SELECT id FROM t LIMIT pondra_limit_percent(150)", "SELECT id FROM t LIMIT pondra_limit_percent(-1)", "SELECT id FROM t LIMIT pondra_limit_percent((SELECT 1))"] {
            assert_eq!(crate::codes::of(&shared(past).unwrap_err()), "22003", "{past}");
        }
        assert_eq!(shared("SELECT id FROM t LIMIT 3").unwrap(), "SELECT id FROM t LIMIT 3");
        // (a NULL share is no rows, as it was before the check)
        assert!(shared("SELECT id FROM t LIMIT pondra_limit_percent(NULL)").unwrap().contains("FLOOR(__pondra_c * NULL / 100.0)"));
    }

    /// Those that tie with the last row kept have its rank, so one number tells them; `TOP` is a `FETCH`.
    #[test]
    fn with_ties_keeps_what_ties_with_the_last() {
        let kept = |sql: &str| -> Result<String> {
            let mut q = query(sql)?;
            top(&mut q).and_then(|_| fetch(&mut q)).and_then(|_| kept_share(&mut q))?;
            Ok(q.to_string())
        };
        for (sql, want) in [
            ("SELECT id FROM t ORDER BY v DESC FETCH FIRST 2 ROWS WITH TIES", "SELECT * EXCLUDE (__pondra_t, __pondra_order_0) FROM (SELECT *, rank() OVER (ORDER BY __pondra_order_0 DESC) AS __pondra_t FROM (SELECT id, v AS __pondra_order_0 FROM t) AS __pondra_q) AS __pondra_r WHERE __pondra_t <= 2 ORDER BY __pondra_t"),
            ("SELECT TOP 2 WITH TIES id FROM t ORDER BY id", "SELECT * EXCLUDE (__pondra_t) FROM (SELECT *, rank() OVER (ORDER BY id) AS __pondra_t FROM (SELECT id FROM t) AS __pondra_q) AS __pondra_r WHERE __pondra_t <= 2 ORDER BY __pondra_t"),
            ("SELECT id FROM t ORDER BY id OFFSET 1 ROW FETCH NEXT ROW WITH TIES", "SELECT * EXCLUDE (__pondra_n, __pondra_t) FROM (SELECT *, row_number() OVER (ORDER BY id) AS __pondra_n, rank() OVER (ORDER BY id) AS __pondra_t FROM (SELECT id FROM t) AS __pondra_q) AS __pondra_r WHERE __pondra_n > 1 AND __pondra_t <= 1 + 1 AND 1 > 0 ORDER BY __pondra_n"),
            ("SELECT TOP 10 PERCENT id FROM t", "SELECT * EXCLUDE (__pondra_n, __pondra_c) FROM (SELECT *, row_number() OVER () AS __pondra_n, count(*) OVER () AS __pondra_c FROM (SELECT id FROM t) AS __pondra_q) AS __pondra_r WHERE __pondra_n <= CEIL(__pondra_c * 10 / 100.0) ORDER BY __pondra_n"),
        ] {
            assert_eq!(kept(sql).unwrap(), want, "{sql}");
        }
        for (sql, code) in [
            ("SELECT id FROM t FETCH FIRST 2 ROWS WITH TIES", "42601"), ("SELECT id FROM t ORDER BY id LIMIT 3 FETCH FIRST 2 ROWS WITH TIES", "42601"),
            ("SELECT TOP 2 WITH TIES id FROM t ORDER BY id LIMIT 3", "42601"),
            ("SELECT id FROM t ORDER BY id FETCH FIRST NULL ROWS WITH TIES", "2201W"), ("SELECT TOP 101 PERCENT id FROM t", "22003"),
        ] {
            assert_eq!(crate::codes::of(&kept(sql).unwrap_err()), code, "{sql}");
        }
    }

    /// What generic reads in a select with another meaning, as the rewrite's visitor takes it: DuckDB's POSITIONAL JOIN
    /// (read as `t AS positional JOIN q`, every row with every row) refused by name, D1; Snowflake's and DuckDB's `* ILIKE`
    /// (read, and ignored by DataFusion: every column) as COLUMNS(…), a COLUMNS whose pattern is no regular expression
    /// refused; SQL Server's `@@version` (read as a name) as version(), another `@@x` refused by name.
    #[test]
    fn select_forms_and_at_at_words() {
        let forms = |sql: &str| -> Result<String> {
            let mut q = query(sql)?;
            let SetExpr::Select(s) = q.body.as_mut() else { panic!("{sql}: a select") };
            select_forms(s)?;
            Ok(q.to_string())
        };
        let refused = forms("SELECT * FROM t POSITIONAL JOIN q").unwrap_err();
        assert_eq!(crate::codes::of(&refused), "0A000");
        assert!(refused.to_string().starts_with("POSITIONAL JOIN is DuckDB's"), "{refused}");
        for sql in ["select * from t positional\njoin q", "SELECT * FROM a, t positional JOIN q", "SELECT * FROM a JOIN (SELECT 1) positional JOIN q ON true", "SELECT * FROM (t positional JOIN q)", "SELECT * FROM t positional JOIN q ON true"] {
            assert!(forms(sql).is_err(), "{sql}");
        }
        let same = |sql: &str, wrote: &str| assert_eq!(forms(sql).unwrap(), query(wrote).unwrap().to_string(), "{sql}");
        for kept in [
            "SELECT positional FROM t JOIN q ON true", "SELECT * FROM t \"positional\" JOIN q ON true", "SELECT * FROM t AS positional JOIN q ON true",
            "SELECT * FROM t positional LEFT JOIN q ON true", "SELECT * FROM t positional, q", "SELECT * EXCLUDE (a) FROM t", "SELECT COLUMNS('^i') FROM t",
        ] {
            same(kept, kept);
        }
        same("SELECT a, b, sum(n) FROM t GROUP BY a, b WITH ROLLUP HAVING sum(n) > 1", "SELECT a, b, sum(n) FROM t GROUP BY ROLLUP (a, b) HAVING sum(n) > 1");
        same("SELECT 1 AS k, sum(n) FROM t GROUP BY 1 WITH CUBE", "SELECT 1 AS k, sum(n) FROM t GROUP BY CUBE (1)");
        for kept in ["SELECT a, sum(n) FROM t GROUP BY ROLLUP (a), b WITH CUBE", "SELECT a, sum(n) FROM t GROUP BY ALL WITH ROLLUP"] {
            same(kept, kept);
        }
        same("SELECT DISTINCT * ILIKE 'A_' FROM t", "SELECT DISTINCT COLUMNS('(?i)^(?s:A.)$') FROM t");
        same("SELECT x, * ILIKE 'a.b%' FROM t", "SELECT x, COLUMNS('(?i)^(?s:a\\.b.*)$') FROM t");
        for bad in ["SELECT COLUMNS('(?:()') FROM t", "SELECT x, COLUMNS(pondra_unlike('(?:(')) AS y FROM t"] {
            assert_eq!(crate::codes::of(&forms(bad).unwrap_err()), "2201B", "{bad}");
        }
        // (a code position's, any case; not in a string or a quoted name; a call `@@x(…)` is a function's name)
        let at_at = |sql: &str| -> Result<String> {
            let mut e = expr(sql)?;
            expression(&mut e)?;
            Ok(e.to_string())
        };
        assert_eq!(at_at("@@VERSION").unwrap(), "version()");
        assert_eq!(at_at("@@Version").unwrap(), "version()");
        for kept in ["'@@x'", "\"@@x\"", "@@x(1)"] {
            assert_eq!(at_at(kept).unwrap(), expr(kept).unwrap().to_string(), "{kept}");
        }
        let spid = at_at("@@spid").unwrap_err();
        assert_eq!(crate::codes::of(&spid), "0A000");
        assert!(spid.to_string().contains("@@spid is SQL Server's: Pondra's settings are SHOW spid"), "{spid}");
    }

    #[test]
    fn a_positional_join_in_a_write_is_refused() {
        let writes = |sql: &str| -> Result<()> {
            let stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
            stmts.iter().try_for_each(no_positional_join_in_writes)
        };
        for sql in ["UPDATE t SET x = 1 FROM a positional JOIN b WHERE t.id = a.id", "DELETE FROM t USING a positional JOIN b WHERE t.id = a.id"] {
            let refused = writes(sql).unwrap_err();
            assert_eq!(crate::codes::of(&refused), "0A000", "{sql}");
            assert!(refused.to_string().starts_with("POSITIONAL JOIN is DuckDB's"), "{sql}: {refused}");
        }
        for sql in ["UPDATE t SET x = 1 FROM a AS positional JOIN b ON true WHERE t.id = a.id", "DELETE FROM t USING a positional, b WHERE t.id = a.id"] {
            assert!(writes(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn texts() {
        // (list comprehensions and LAMBDA are the fallback dialect's: `dialect::tests`)
        assert_eq!(text("SELECT [x * 2 FOR x IN l IF x > 1] FROM t").unwrap(), "SELECT [x * 2 FOR x IN l IF x > 1] FROM t");
        assert_eq!(text("SELECT list_transform(l, LAMBDA x: x + 1)").unwrap(), "SELECT list_transform(l, LAMBDA x: x + 1)");
        let read = |sql| crate::parsed::read(sql).unwrap();
        assert_eq!(read("SELECT list_transform(l, LAMBDA x: x + 1)"), read("SELECT list_transform(l, x -> x + 1)"));
        assert_eq!(read("SELECT [x * 2 FOR x IN l IF x > 1] FROM t"), read("SELECT array_transform(array_filter(l, x -> (x > 1)), x -> (x * 2)) FROM t"));
        assert_eq!(read("SELECT [[y FOR y IN x] FOR x IN l]"), read("SELECT array_transform((l), x -> (array_transform((x), y -> (y))))"));
        // (DuckDB's ASOF JOIN … ON, USING SAMPLE and FROM first with a WHERE, and Postgres's weaker locks, are statement
        // hooks of the fallback dialect: `built_tests::dialect::the_spliced_forms_read_as_their_text_pass_wrote`)
        assert_eq!(text("SELECT * FROM t USING SAMPLE 10% WHERE x > 1").unwrap(), "SELECT * FROM t USING SAMPLE 10% WHERE x > 1");
        // (POSITIONAL JOIN, `* LIKE` and `@@version` are the parse's and the tree's: `select_forms_and_at_at_words`)
        // (DuckDB's PIVOT and UNPIVOT statements are the fallback dialect's: `pivot_hooks_read_as_the_old_pass_wrote`)
        assert_eq!(text("PIVOT t ON g USING sum(x) GROUP BY id").unwrap(), "PIVOT t ON g USING sum(x) GROUP BY id");
        assert_eq!(text("SELECT 'a lambda: no', 1").unwrap(), "SELECT 'a lambda: no', 1");
        // (Spark's dotted TBLPROPERTIES keys are the hook `friendly.spelled`'s: `built_tests::dialect`)
        // (a window frame's EXCLUDE, read by the fallback dialect with its call: the call's first argument marked)
        assert_eq!(
            read("SELECT sum(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM t"),
            read("SELECT sum(pondra_excluding(x, 'current row')) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t")
        );
        assert_eq!(
            read("SELECT count(*) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING exclude group) + 1, string_agg(DISTINCT g, ',') FILTER (WHERE v > 1) OVER (ORDER BY v RANGE UNBOUNDED PRECEDING EXCLUDE TIES) FROM t"),
            read("SELECT count(pondra_excluding(1, 'group')) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) + 1, string_agg(DISTINCT pondra_excluding(g, 'ties'), ',') FILTER (WHERE v > 1) OVER (ORDER BY v RANGE UNBOUNDED PRECEDING) FROM t")
        );
        assert_eq!(
            read("SELECT rank() OVER (ORDER BY v ROWS UNBOUNDED PRECEDING EXCLUDE GROUP), last_value(x) OVER (ORDER BY v ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE NO OTHERS) FROM t"),
            read("SELECT rank() OVER (ORDER BY v ROWS UNBOUNDED PRECEDING), last_value(x) OVER (ORDER BY v ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM t")
        );
        // (DuckDB's `* EXCLUDE ties` leaves a column out, as generic reads it; a named first argument is refused)
        assert!(crate::parsed::read("SELECT * EXCLUDE ties FROM t").is_ok());
        assert!(crate::parsed::read("SELECT f(a => x) OVER (ORDER BY v ROWS UNBOUNDED PRECEDING EXCLUDE TIES) FROM t").is_err());
    }

    /// `= ANY` and `<> ALL` over a list written out are the IN and the NOT IN of its items, each of its list's type; over any other
    /// list, and by any other operator, they are asked of the list.
    #[test]
    fn a_list_written_out_is_an_ins() {
        let read = |sql: &str| {
            let mut e = crate::parsed::expression(sql).unwrap();
            super::calls_written(&mut e);
            crate::text::print(&e)
        };
        for (sql, is) in [
            ("a = ANY('{1,-2}'::int2[])", "a IN (1, -2)"),
            ("a+1=ANY (CAST('{7}' AS bigint[]))", "a + 1 IN (7)"),
            ("a <> ALL (ARRAY['x', 'it''s'])", "a NOT IN ('x', 'it''s')"),
            ("NOT a = SOME (([1, 2])) IS NULL", "NOT a IN (1, 2) IS NULL"),
            ("a = ANY('{1,\"b, c\"}')", "a IN ('1', 'b, c')"),
            ("a = ANY('{1,b}'::text[])", "a IN ('1'::TEXT, 'b'::TEXT)"),
            ("a = ANY(CAST(make_array('1', '-2') AS INT4[]))", "a IN (1, -2)"),
            ("a = ANY(ARRAY['1', 'b']::varchar[])", "a IN ('1'::TEXT, 'b'::TEXT)"),
        ] {
            assert_eq!(read(sql), is, "{sql}");
        }
        for sql in ["a = ANY('{}'::int[])", "a = ANY('{1,NULL}'::int[])", "a = ANY(CAST(make_array('1', NULL) AS INT[]))", "a = ANY('{70000}'::int2[])", "a = ANY('{x}'::uuid[])", "a = ANY(ARRAY[1, 1.5])", "a = ANY(ARRAY[[1, 2]])", "a = ANY(b)", "a = ANY(ARRAY[1] || b)", "a > ANY('{1}')", "a <> ANY('{1}')", "a = ALL('{1}')"] {
            assert!(read(sql).starts_with(if sql.contains("ALL") { "pondra_all(" } else { "pondra_any(" }), "{sql}: {}", read(sql));
        }
        assert!(read(&format!("a = ANY('{{{}}}')", vec!["1"; 201].join(","))).starts_with("pondra_any("));
    }

    /// DuckDB 1.2's prefix alias, in a SELECT list and a FROM: the AS form; a Snowflake path, a cast, a named argument,
    /// a struct, a slice and a lambda are left as they are.
    #[test]
    fn a_prefix_alias_is_read_as_an_as() {
        assert_eq!(text("SELECT d: id * 2 FROM u").unwrap(), "SELECT id * 2 AS d FROM u");
        assert_eq!(text("SELECT e: 1 + 2, f: len('asdf')").unwrap(), "SELECT 1 + 2 AS e, len('asdf') AS f");
        assert_eq!(text("SELECT v.id FROM v: u").unwrap(), "SELECT v.id FROM u AS v");
        assert_eq!(text("SELECT * FROM a: (SELECT x: 1) JOIN b: w ON a.x = b.id").unwrap(), "SELECT * FROM (SELECT 1 AS x) AS a JOIN w AS b ON a.x = b.id");
        assert_eq!(text(r#"SELECT "my col": 1"#).unwrap(), r#"SELECT 1 AS "my col""#);
        assert_eq!(text("SELECT DISTINCT d: k FROM u").unwrap(), "SELECT DISTINCT k AS d FROM u");
        assert_eq!(text("SELECT d: a IS DISTINCT FROM b FROM t").unwrap(), "SELECT a IS DISTINCT FROM b AS d FROM t");
        assert_eq!(text("SELECT d:1+2").unwrap(), "SELECT 1+2 AS d");
        assert_eq!(text("SELECT payload:page FROM t").unwrap(), "SELECT payload:page FROM t");
        assert_eq!(text(r#"SELECT payload:"page" FROM t"#).unwrap(), r#"SELECT payload:"page" FROM t"#);
        assert_eq!(text("SELECT payload:[0] FROM t").unwrap(), "SELECT payload:[0] FROM t");
        assert_eq!(text("SELECT x::INT FROM t").unwrap(), "SELECT x::INT FROM t");
        assert_eq!(text("SELECT struct_pack(a := 1)").unwrap(), "SELECT struct_pack(a := 1)");
        assert_eq!(text("SELECT {'a': 1, 'b': 2}").unwrap(), "SELECT {'a': 1, 'b': 2}");
        assert_eq!(text("SELECT l[1:2] FROM t").unwrap(), "SELECT l[1:2] FROM t");
        assert_eq!(text("SELECT list_transform(l, LAMBDA x: x + 1) FROM t").unwrap(), "SELECT list_transform(l, LAMBDA x: x + 1) FROM t");
        assert_eq!(text("SELECT 'a: b' AS s").unwrap(), "SELECT 'a: b' AS s");
        assert_eq!(text("SELECT a, :p FROM t").unwrap(), "SELECT a, :p FROM t");
    }

    /// DuckDB's units in the plural and a number in brackets; Postgres's digits of a second before the text.
    #[test]
    fn an_intervals_unit_brackets_and_digits() {
        for (sql, read) in [
            ("SELECT d + INTERVAL 2 QUARTERS FROM t", "SELECT d + INTERVAL 2 QUARTER FROM t"),
            ("SELECT INTERVAL '2' DECADES AS d", "SELECT INTERVAL '2' DECADE AS d"),
            ("SELECT INTERVAL (t.n + 1) centuries, INTERVAL -f(n) MILLENNIA", "SELECT INTERVAL (t.n + 1) CENTURY, INTERVAL -f(n) MILLENNIUM"),
            ("SELECT INTERVAL (3) DAY", "SELECT INTERVAL  3  DAY"),
            ("SELECT INTERVAL (2) '1.234'", "SELECT INTERVAL   '1.234' SECOND(2)"),
            ("SELECT x::interval AS quarters", "SELECT x::interval AS quarters"),
            ("SELECT CAST(x AS interval(3)) FROM t", "SELECT CAST(x AS interval(3)) FROM t"),
            ("SELECT interval, quarters FROM t", "SELECT interval, quarters FROM t"),
        ] {
            assert_eq!(text(sql).unwrap(), read);
        }
    }

    /// DuckDB's digit groups and GLOB's pattern as a regex (TABLESAMPLE n% is the hook `friendly.spelled`'s: `built_tests::dialect`).
    #[test]
    fn digit_groups_and_glob() {
        assert_eq!(text("SELECT 1_000_000 AS n").unwrap(), "SELECT 1000000 AS n");
        assert_eq!(text("SELECT 1.000_5 AS n").unwrap(), "SELECT 1.0005 AS n");
        assert_eq!(text("SELECT 1_000.5").unwrap(), "SELECT 1000.5");
        assert_eq!(text("SELECT t1_000 FROM t").unwrap(), "SELECT t1_000 FROM t");
        assert_eq!(text("SELECT '1_000'").unwrap(), "SELECT '1_000'");
        assert_eq!(text("CREATE TASK k SCHEDULE '1 day' AS DELETE FROM t WHERE x ISNULL AND (y)notnull").unwrap(), "CREATE TASK k SCHEDULE '1 day' AS DELETE FROM t WHERE x IS NULL AND (y)IS NOT NULL");
        assert_eq!(text("SELECT f(a, (b)) ISNULL, {'a': 1} NOTNULL, E'x' ISNULL FROM t WHERE key ISNULL OR a IS DISTINCT FROM (b) ISNULL").unwrap(), "SELECT f(a, (b)) IS NULL, {'a': 1} IS NOT NULL, E'x' IS NULL FROM t WHERE key IS NULL OR a IS DISTINCT FROM (b) IS NULL");
        for kept in [
            "SELECT x AS isnull, isnull, t.isnull FROM t",
            "SELECT isnull(a, b)",
            "SELECT x \"isnull\", 'x ISNULL' FROM t",
            "SELECT DISTINCT ON (k, f(j)) isnull FROM t",
            "SELECT TOP 1 isnull FROM t",
            "SELECT * EXCLUDE isnull FROM t",
            "SELECT * FROM (SELECT (1) a) isnull JOIN s.d notnull ON true",
            "SELECT * FROM range(3) isnull WINDOW notnull AS (ORDER BY s)",
            "WITH isnull AS (SELECT 1 a) SELECT [notnull + 1 FOR notnull IN [1, 2]] FROM isnull",
            "INSERT INTO isnull SELECT 1",
            "UPDATE notnull SET isnull = 3",
            "ALTER TABLE t DROP COLUMN IF EXISTS isnull",
            "CREATE OR REPLACE VIEW notnull AS SELECT 1",
            "DROP TABLE isnull",
        ] {
            assert_eq!(text(kept).unwrap(), kept);
        }
        assert_eq!(text("SELECT 10 % 3").unwrap(), "SELECT 10 % 3");
        assert_eq!(glob_regex("p*"), "^(?s:p.*)$");
        assert_eq!(glob_regex("a?c"), "^(?s:a.c)$");
        assert_eq!(glob_regex("[!x]y"), "^(?s:[^x]y)$");
        assert_eq!(glob_regex(r"a\*"), r"^(?s:a\*)$");
        assert_eq!(glob_regex("a.b"), r"^(?s:a\.b)$");
        assert_eq!(glob_regex("[abc"), r"^(?s:\[abc)$");
        // (set operators and a nested `[` are characters in a class, as DuckDB 2.0 reads them, 12-06 audit L16)
        assert_eq!(glob_regex("[a&&b]"), r"^(?s:[a\&\&b])$");
        assert_eq!(glob_regex("[a~~b]"), r"^(?s:[a\~\~b])$");
        assert_eq!(glob_regex("[a[]"), r"^(?s:[a\[])$");
    }

    #[test]
    fn a_call_written_as_an_expression_keeps_its_place_inside_an_operator() {
        // (11-03 audit H4: `SAFE_DIVIDE(10, 100) / SAFE_DIVIDE(5, 100)` was written `CAST(10 AS DOUBLE) / nullif(100, 0) /
        // CAST(5 AS DOUBLE) / nullif(100, 0)`, 0.0002, and `x - DATEADD(day, 1, d)` subtracted d and added the day)
        let all = |sql: &str| {
            let mut e = expr(sql).unwrap();
            let _ = crate::walk::visit_expressions_mut(&mut e, |x| match expression(x) {
                Ok(()) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            });
            e.to_string()
        };
        assert_eq!(all("x - DATEADD(day, 1, d)"), "x - ((d) + CAST(1 AS BIGINT) * INTERVAL '1 day')");
        assert_eq!(all("ts - TIMESTAMP_TRUNC(ts, WEEK)"), "ts - (date_trunc('day', ts) - CAST(date_part('dow', ts) AS BIGINT) * INTERVAL '1 day')");
        // (a call that stays a call, or a cast, needs none; SAFE_DIVIDE is a function of its own since the 11-03 audit's L8)
        assert_eq!(all("8 / SAFE_DIVIDE(a, b)"), "8 / SAFE_DIVIDE(a, b)");
        assert_eq!(all("2 * ZEROIFNULL(n)"), "2 * coalesce(n, 0)");
        assert_eq!(all("1 + DATE(ts)"), "1 + CAST(ts AS DATE)");
    }

    #[test]
    fn top_is_a_name_unless_it_is_sql_servers_top() {
        // (a LATERAL named top is an alias: quoted, so it parses; SELECT TOP n, TOP (n) and TOP … PERCENT are left as they are)
        // (the hook `friendly.spelled`'s, which reads the name quoted)
        let generic = |sql: &str| Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        let lateral = "SELECT c.name, top.amount FROM customers c LEFT JOIN LATERAL (SELECT o.amount FROM orders o WHERE o.customer_id = c.id ORDER BY o.amount DESC LIMIT 1) top ON true";
        assert_eq!(crate::parsed::read(lateral).unwrap(), generic(&lateral.replace("top", "\"top\"")));
        assert_eq!(crate::parsed::read("SELECT top(), 1").unwrap(), generic("SELECT \"top\"(), 1")); // (a function of one's own)
        for kept in ["SELECT TOP 3 * FROM t", "SELECT DISTINCT TOP (2) x FROM t", "SELECT TOP 10 PERCENT x FROM t"] {
            assert_eq!(crate::parsed::read(kept).unwrap(), generic(kept), "{kept}");
        }
        // (beside a name, in one statement the hook reads: SQL Server's TOP stays)
        assert_eq!(crate::parsed::read("SELECT TOP 3 top.x FROM t AS top TABLESAMPLE 10%").unwrap(), generic("SELECT TOP 3 \"top\".x FROM t AS \"top\" TABLESAMPLE 10 PERCENT"));
    }

    /// A literal holding `''` keeps its value through each rewrite that writes its arguments as text and parses them again
    /// (12-11 audit M2): `x''y` stays `x''y`, where sqlparser's own print made it `x'y`. Printed with `text::print`, which
    /// writes that value back as `'x''''y'`.
    #[test]
    fn a_literal_holding_two_quotes_keeps_them_through_each_rewrite() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| crate::text::print(&e))
        };
        for sql in [
            "strftime('x''''y', f)",
            "strptime('x''''y', '%Y')",
            "strptime('x''''y', f)",
            "epoch('x''''y')",
            "regexp_extract('x''''y', '(.)')",
            "regexp_extract(s, '(.)', 'x''''y')",
            "date_diff('day', 'x''''y', b)",
            "dateadd(day, 1, 'x''''y')",
            "date_add('x''''y', 1)",
            "arg_max('x''''y', v)",
            "arg_max(a, v) FILTER (WHERE b = 'x''''y')",
            "fsum(length('x''''y'))",
            "struct_pack(a := 'x''''y')",
            "struct_insert(s, b := 'x''''y')",
            "struct_insert(named_struct('a', 'x''''y'), b := 1)",
            "unnest(['x''''y'], max_depth := 2)",
            "json_extract_string('x''''y', '$.a')",
            "json_extract_string('x''''y', '$')",
            "('x''''y', b) IN (SELECT 1, 2)",
            "(a, b) IN (SELECT 'x''''y', 2)",
            "array_agg('x''''y' ORDER BY y LIMIT 2)",
            "'x''''y' ->> '$.a'",
            "'x''''y' -> '$'",
        ] {
            let out = call(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(out.contains("'x''''y'"), "{sql} is {out}");
        }
        // (a PIVOT's values and its default, as `pivot` writes its GROUP BY)
        let q = Parser::new(&GenericDialect {}).try_with_sql("SELECT * FROM t PIVOT (sum(x) FOR g IN ('x''''y') DEFAULT ON NULL ('x''''y'))").unwrap().parse_query().unwrap();
        let SetExpr::Select(select) = &*q.body else { panic!("a select") };
        let pivoted = crate::text::print(&pivot(&select.from[0].relation, None).unwrap());
        assert_eq!(pivoted.matches("'x''''y'").count(), 2, "{pivoted}");
    }

    /// `last(x)` is DuckDB's name for last_value outside a MATCH_RECOGNIZE's clause, and the clause's own LAST inside it, which an
    /// EMIT FINAL view keeps here (#1968's CI: written last_value, the matches' query nested one in another).
    #[test]
    fn a_pattern_clauses_own_calls_keep_their_names() {
        let mut f = Friendly { asks: Asks::answered(vec![]), ..Default::default() };
        let clause = "t MATCH_RECOGNIZE(PARTITION BY k ORDER BY ts MEASURES FIRST(a.x) AS f, LAST(b.x) AS l PATTERN (a b+) DEFINE b AS b.x > PREV(b.x))";
        let mut stmts = crate::parsed::read(&format!("SELECT last(m.f), first(m.l) FROM {clause} AS m")).unwrap();
        assert!(crate::walk::visit_mut(&mut stmts[0], &mut f).is_continue());
        assert_eq!(crate::text::print(&stmts[0]), format!("SELECT last_value(m.f) AS \"last(m.f)\", first_value(m.l) AS \"first(m.l)\" FROM {clause} AS m"));
    }

    /// A literal holding `''` keeps its value through a TABLESAMPLE, a USING SAMPLE over one relation, a dynamic PIVOT's
    /// values query and a CTE's probe (12-15 audit, M2's class: each printed a parsed tree with sqlparser's Display and
    /// parsed it again, which lost a quote). With no host to answer, the sample is the tree's visit alone, and the probes
    /// are collected (`Asks`) as `rewrite` collects them before it answers.
    #[test]
    fn a_literal_holding_two_quotes_keeps_them_through_a_sample_a_dynamic_pivot_and_a_ctes_probe() {
        let friendly = |asks: Asks| Friendly { asks, ..Default::default() };
        let visit = |sql: &str, f: &mut Friendly| {
            let mut stmts = crate::parsed::read(sql).unwrap();
            for s in stmts.iter_mut() {
                if let ControlFlow::Break(e) = crate::walk::visit_mut(s, f) {
                    panic!("{sql}: {e:#}");
                }
            }
            stmts
        };
        // (the sample's own text, and the statement's: `USING SAMPLE` over a subquery writes that subquery's text again)
        for sql in ["SELECT * FROM t AS a TABLESAMPLE 10 PERCENT WHERE a.s = 'x''''y'", "SELECT * FROM (SELECT * FROM t WHERE s = 'x''''y') AS a USING SAMPLE 2 ROWS"] {
            let out = crate::text::print(&visit(sql, &mut friendly(Asks::answered(vec![])))[0]);
            assert!(out.contains("'x''''y'"), "{sql} is {out}");
        }
        // (a dynamic PIVOT's values query, and a CTE's probe that names the CTE: the probes are what `over` writes)
        let mut collect = friendly(Asks::default());
        visit("WITH c AS (SELECT * FROM t WHERE s = 'x''''y') SELECT * FROM c PIVOT (sum(v) FOR k IN (ANY ORDER BY k))", &mut collect);
        let probes = collect.asks.asked();
        assert!(probes.iter().any(|q| q.contains("WITH c AS") && q.contains("'x''''y'")), "{probes:?}");
    }

    #[test]
    fn duckdbs_dates_and_patterns_and_the_part_first_datediff() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("strftime(created_at, '%Y-%m-%d')").unwrap(), "to_char(created_at, '%Y-%m-%d')");
        assert_eq!(call("strftime('%Y', created_at)").unwrap(), "to_char(created_at, '%Y')");
        // (a format with no code is its text, never a Postgres template; an empty one refused, as DuckDB refuses it)
        assert_eq!(call("strftime(d, 'day')").unwrap(), "CASE WHEN (d) IS NULL THEN NULL ELSE 'day' END");
        assert_eq!(call("strftime(d, 'Q %%')").unwrap(), "to_char(d, 'Q %%')");
        assert!(call("strftime(d, '')").unwrap_err().to_string().contains("the format is empty"));
        assert_eq!(call("strptime('01/03/2026', '%d/%m/%Y')").unwrap(), "duck_strptime('01/03/2026', '%d/%m/%Y')");
        assert_eq!(call("epoch(ts)").unwrap(), "date_part('epoch', ts)");
        assert_eq!(call("split(tags, ',')").unwrap(), "string_split(tags, ',')");
        assert_eq!(call("make_interval(1, days => 5, \"secs\" := x)").unwrap(), "make_interval(1, 0, 0, 5, 0, 0, x)");
        assert_eq!(call("make_interval(1, 2)").unwrap(), "make_interval(1, 2)");
        for (wrong, why) in [
            ("make_interval(dayz => 5)", "make_interval takes its parts"),
            ("make_interval(1, years => 5)", "make_interval takes its parts"),
            ("make_interval(days => 5, DAYS => 6)", "argument name \"days\" used more than once"),
            ("make_interval(days => 5, 3)", "positional argument cannot follow named argument"),
        ] {
            assert!(call(wrong).unwrap_err().to_string().contains(why), "{wrong}");
        }
        assert_eq!(call("regexp_extract(email, '@(.+)$', 1)").unwrap(), "coalesce(regexp_match(email, '(@(.+)$)')[2], CASE WHEN (email) IS NOT NULL THEN '' END)");
        assert_eq!(call("regexp_extract(email, p)").unwrap(), "coalesce(regexp_match(email, ('(' || p || ')'))[1], CASE WHEN (email) IS NOT NULL AND (p) IS NOT NULL THEN '' END)");
        // (DuckDB's options in the third place, and its names of groups for a struct)
        assert_eq!(call("regexp_extract(s, '[a-z]', 'i')").unwrap(), "coalesce(regexp_match(s, '([a-z])', 'i')[1], CASE WHEN (s) IS NOT NULL THEN '' END)");
        let named = call("regexp_extract(s, '(\\d+)-(\\d+)', ['y', 'm'], 'i')").unwrap();
        assert_eq!(named, "CASE WHEN (s) IS NOT NULL THEN named_struct('y', coalesce(regexp_match(s, '((\\d+)-(\\d+))', 'i')[2], CASE WHEN (s) IS NOT NULL THEN '' END), 'm', coalesce(regexp_match(s, '((\\d+)-(\\d+))', 'i')[3], CASE WHEN (s) IS NOT NULL THEN '' END)) END");
        let short = call("regexp_extract(s, '(a)', ['x', 'y'])").unwrap_err().to_string();
        assert!(short.contains("the pattern has 1 groups for 2 names"), "{short}");
        assert_eq!(call("date_diff('week', a, b)").unwrap(), "pondra_date_diff('week', a, b)");
        assert_eq!(call("DATEDIFF(mm, a, b)").unwrap(), "pondra_date_diff('month', a, b)");
        assert_eq!(call("date_diff('Decades', a, b)").unwrap(), "pondra_date_diff('decade', a, b)");
        assert_eq!(call("DATEADD(week, 2, ts)").unwrap(), "((ts) + CAST(2 AS BIGINT) * 7 * INTERVAL '1 day')");
        assert_eq!(call("date_add(d, INTERVAL 7 DAY)").unwrap(), "((d) + INTERVAL 7 DAY)");
        assert_eq!(call("date_sub(d, INTERVAL '1 month')").unwrap(), "((d) - INTERVAL '1 month')");
        assert_eq!(call("date_add(d, INTERVAL (n) DAY)").unwrap(), "((d) + INTERVAL (n) DAY)"); // (its interval was read before it)
        assert_eq!(call("date_add(d, '1 day'::interval)").unwrap(), "((d) + '1 day'::INTERVAL)");
        assert_eq!(call("date_subtract(d, i)").unwrap(), "((d) - (i))");
        // (Spark's own: its days as an INT, once; the part may be a column)
        assert_eq!(call("date_add(d, 7)").unwrap(), "date_add(d, CAST(7 AS INT))");
        assert_eq!(call("date_add(d, CAST(7 AS INT))").unwrap(), "date_add(d, CAST(7 AS INT))");
        assert_eq!(call("datediff(b, a)").unwrap(), "datediff(b, a)");
        assert_eq!(call("date_diff(unit, a, b)").unwrap(), "pondra_date_diff(unit, a, b)");
        let m = call("date_diff('m', a, b)").unwrap_err();
        assert!(crate::codes::of(&m) == "22023" && m.to_string().contains("'m' is DuckDB's minute and SQL Server's month"), "{m:#}");
        assert!(call("DATEDIFF(y, a, b)").unwrap_err().to_string().contains("'y' is DuckDB's year and SQL Server's day of the year"));
        assert!(call("date_diff('fortnight', a, b)").unwrap_err().to_string().contains("'fortnight' isn't a date part here"));
        assert!(wanted("SELECT strftime(ts, '%Y') FROM t") && wanted("SELECT DATEDIFF (day, a, b) FROM t") && !wanted("SELECT epoch FROM t"));
        // (11-01 audit M6, M7: DuckDB's and SQLite's codes as chrono's; a part-first week refused by name)
        assert_eq!(call("strftime(ts, '%S.%f %g %n %c|%x %-d %%')").unwrap(), "to_char(ts, '%S.%6f %3f %9f %Y-%m-%d %H:%M:%S|%Y-%m-%d %-d %%')");
        assert_eq!(call("strftime('%H:%M:%f %s', ts)").unwrap(), "to_char(ts, '%H:%M:%S%.3f %s')");
        assert_eq!(call("strptime(s, '%d.%m.%Y %H:%M:%S.%f')").unwrap(), "duck_strptime(s, '%d.%m.%Y %H:%M:%S.%6f')");
        let f = call("strftime(ts, '%F')").unwrap_err();
        assert!(crate::codes::of(&f) == "22023" && f.to_string().contains("%F isn't one of DuckDB's format codes"), "{f:#}");
        let w = call("DATEDIFF(week, a, b)").unwrap_err();
        assert!(crate::codes::of(&w) == "22023" && w.to_string().contains("Sundays crossed in SQL Server and Mondays in Snowflake"), "{w:#}");
        assert!(call("datediff('week', a, b)").is_ok()); // (DuckDB's, the part a string)
    }

    #[test]
    fn top_group_concat_array_agg_limit_and_other_databases_types() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("GROUP_CONCAT(status ORDER BY id SEPARATOR ', ')").unwrap(), "string_agg(status, ', ' ORDER BY id)");
        assert_eq!(call("group_concat(status)").unwrap(), "string_agg(status, ',')");
        assert_eq!(call("string_agg(DISTINCT status ORDER BY status)").unwrap(), "string_agg(DISTINCT status, ',' ORDER BY status)");
        assert_eq!(call("string_agg(status, ';')").unwrap(), "string_agg(status, ';')");
        assert_eq!(call("ARRAY_AGG(x ORDER BY y DESC LIMIT 2)").unwrap(), "array_slice(ARRAY_AGG(x ORDER BY y DESC), 1, 2)");
        assert_eq!(call("CAST(x AS INT64)").unwrap(), "CAST(x AS BIGINT)");
        assert_eq!(call("CAST(x AS FLOAT(53))").unwrap(), "CAST(x AS DOUBLE)");
        assert_eq!(call("CAST(x AS FLOAT(24))").unwrap(), "CAST(x AS REAL)");
        assert!(call("CAST(x AS FLOAT(54))").unwrap_err().to_string().contains("FLOAT(54) keeps no number of bits there is"));
        assert_eq!(call("x::NUMBER(10,2)").unwrap(), "x::DECIMAL(10,2)");
        assert_eq!(call("CAST(x AS NUMBER)").unwrap(), "CAST(x AS DECIMAL(38,0))");
        assert_eq!(call("CAST(x AS FLOAT64)").unwrap(), "CAST(x AS DOUBLE)");
        let mut q = query("SELECT TOP 3 id FROM t ORDER BY id DESC").unwrap();
        top(&mut q).and_then(|_| fetch(&mut q)).unwrap();
        assert_eq!(q.to_string(), "SELECT id FROM t ORDER BY id DESC LIMIT 3");
        let mut q = query("SELECT TOP (2) PERCENT id FROM t").unwrap();
        top(&mut q).unwrap();
        assert_eq!(q.to_string(), "SELECT id FROM t FETCH FIRST 2 PERCENT ROWS ONLY");
        let mut q = query("SELECT TOP 2 id FROM t LIMIT 3").unwrap();
        assert_eq!(crate::codes::of(&top(&mut q).unwrap_err()), "42601");
        assert!(wanted("SELECT TOP 3 id FROM t") && wanted("SELECT CAST(x AS INT64)") && wanted("SELECT CAST(x AS FLOAT(53))") && wanted("SELECT x::float ( 53 )") && !wanted("SELECT x::float") && wanted("SELECT GROUP_CONCAT(s) FROM t") && !wanted("SELECT topping FROM t"));
    }

    #[test]
    fn duckdbs_function_names_are_pondras() {
        // (scales1201/D1: each against DuckDB in `harness.py duckdb_forms`)
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("max(x, 2)").unwrap(), "array_slice(array_agg(x ORDER BY x DESC NULLS LAST) FILTER (WHERE (x) IS NOT NULL), 1, 2)");
        assert_eq!(call("arg_min(y, x, 3) FILTER (WHERE k > 1)").unwrap(), "array_slice(array_agg(y ORDER BY x ASC NULLS LAST) FILTER (WHERE (k > 1) AND (x) IS NOT NULL AND (y) IS NOT NULL), 1, 3)");
        // (DuckDB's arg_max leaves a NULL arg out too; arg_max_null keeps it, arg_max_nulls_last a NULL val too, last)
        assert_eq!(call("argmax(y, x)").unwrap(), "first_value(y ORDER BY x DESC NULLS LAST) FILTER (WHERE (x) IS NOT NULL AND (y) IS NOT NULL)");
        assert_eq!(call("arg_min_null(y, x)").unwrap(), "first_value(y ORDER BY x ASC NULLS LAST) FILTER (WHERE (x) IS NOT NULL)");
        assert_eq!(call("arg_max_nulls_last(y, x, 2)").unwrap(), "array_slice(array_agg(y ORDER BY x DESC NULLS LAST), 1, 2)");
        assert_eq!(call("count_star() FILTER (WHERE k > 1)").unwrap(), "count(*) FILTER (WHERE k > 1)");
        assert_eq!(call("arbitrary(k)").unwrap(), "first_value(k)");
        assert_eq!(call("any_value(k)").unwrap(), "any_value(k)");
        assert_eq!(call("any_value(k ORDER BY v DESC) FILTER (WHERE a OR b)").unwrap(), "first_value(k ORDER BY v DESC) FILTER (WHERE (a OR b) AND (k) IS NOT NULL)");
        assert_eq!(call("sum_no_overflow(k)").unwrap(), "sum(k)");
        assert_eq!(call("group_concat(DISTINCT s, ';')").unwrap(), "string_agg(DISTINCT s, ';')");
        assert_eq!(call("listagg(s)").unwrap(), "string_agg(s, ',')");
        assert!(call("max(x, 2) OVER ()").unwrap_err().to_string().contains("use the n greatest or least in a GROUP BY"));
        assert_eq!(call("arg_max(y, x) OVER (PARTITION BY k)").unwrap(), "first_value(CASE WHEN (x) IS NOT NULL AND (y) IS NOT NULL THEN y END) OVER (PARTITION BY k ORDER BY CASE WHEN (x) IS NOT NULL AND (y) IS NOT NULL THEN 0 END NULLS LAST, x DESC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)");
        assert!(call("arg_max(y, x) OVER (ORDER BY k)").unwrap_err().to_string().contains("use the window's form"));
        assert_eq!(call("max(x)").unwrap(), "max(x)");
        assert_eq!(call("first(id ORDER BY id)").unwrap(), "first_value(id ORDER BY id)");
        assert_eq!(call("last(x) OVER (ORDER BY id)").unwrap(), "last_value(x) OVER (ORDER BY id)");
        assert_eq!(call("approx_count_distinct(k)").unwrap(), "approx_distinct(k)");
        assert_eq!(call("mode(k)").unwrap(), "spark_mode(k)");
        assert_eq!(call("list_value(1, 2)").unwrap(), "make_array(1, 2)");
        assert_eq!(call("struct_pack(a := 1, b := 'x')").unwrap(), "named_struct('a', 1, 'b', 'x')");
        assert_eq!(crate::codes::of(&call("struct_pack(1, b := 'x')").unwrap_err()), "42601");
        assert_eq!(call("count_if(k = 1)").unwrap(), "count(CASE WHEN k = 1 THEN 1 END)");
        assert_eq!(call("count_if(DISTINCT k = 1)").unwrap(), "count(DISTINCT CASE WHEN k = 1 THEN 1 END)");
        assert_eq!(call("count_if(k = 1) FILTER (WHERE j > 0)").unwrap(), "count(CASE WHEN k = 1 THEN 1 END) FILTER (WHERE j > 0)");
        assert_eq!(call("count_if(k = 1) OVER (ORDER BY j)").unwrap(), "count(CASE WHEN k = 1 THEN 1 END) OVER (ORDER BY j)");
        assert_eq!(call("countif(k)").unwrap(), "count(CASE WHEN k THEN 1 END)");
        assert_eq!(call("isodow(d)").unwrap(), "CAST((CAST(date_part('dow', d) AS BIGINT) + 6) % 7 + 1 AS BIGINT)");
        assert_eq!(call("regexp_full_match(y, '[pq]')").unwrap(), "regexp_like(y, '\\A(?:[pq])\\z')");
        assert_eq!(call("regexp_full_match(y, p, 'i')").unwrap(), "regexp_like(y, '\\A(?:' || (p) || ')\\z', 'i')");
        assert_eq!(call("make_timestamp(1000000)").unwrap(), "to_timestamp_micros(1000000)");
        // (DuckDB's names: their answers are in `tests/forms/duck_names.slt`)
        assert_eq!(call("editdist3(a, b)").unwrap(), "levenshtein(a, b)");
        assert_eq!(call("list_unique(l)").unwrap(), "CAST(array_length(array_filter(array_distinct(l), __v -> __v IS NOT NULL)) AS BIGINT UNSIGNED)");
        assert_eq!(call("list_reverse_sort(l)").unwrap(), "array_sort(l, 'DESC', 'NULLS LAST')");
        assert_eq!(call("not_like_escape(s, 'a$%c', '$')").unwrap(), "(s NOT LIKE 'a\\%c')");
        assert_eq!(call("like_escape(s, 'a$$\\b', '$')").unwrap(), "(s LIKE 'a\\$\\\\b')"); // (the escape escaped, a backslash doubled)
        assert_eq!(call("ilike_escape(s, p, '$')").unwrap(), "(s ILIKE p ESCAPE '$')");
        assert_eq!(call("constant_or_null(a, b, c)").unwrap(), "CASE WHEN b IS NULL OR c IS NULL THEN NULL ELSE a END");
        assert_eq!(call("try_strptime(s, '%Y')").unwrap(), "try_strptime(s, '%Y')");
        assert!(call("alias(x + 1)").unwrap().contains("'(x + 1)'"), "{:?}", call("alias(x + 1)"));
        assert!(call("alias(x)").unwrap().contains("'x'"));
        // (DuckDB's dates, quotients and maps as the SQL they mean: `duck_misc` has the functions that can't be written so)
        assert_eq!(call("dayofweek(d)").unwrap(), "CAST(date_part('dow', d) AS BIGINT)");
        assert_eq!(call("fdiv(7, 2)").unwrap(), "(FLOOR(CAST(7 AS DOUBLE) / CAST(2 AS DOUBLE)))");
        assert_eq!(call("add(a, b)").unwrap(), "(a + b)");
        assert_eq!(call("map_contains_value(m, 1)").unwrap(), "array_has(map_values(m), 1)");
        assert!(wanted("SELECT dayofyear(d), from_hex(h) FROM t") && wanted("SELECT date_diff('day', a, b) FROM t"));
        assert!(wanted("SELECT max(x, 2) FROM t") && wanted("SELECT first(x) FROM t") && !wanted("SELECT max(x), min(y) FROM t") && !wanted("SELECT x FROM t ORDER BY x NULLS FIRST"));
    }

    #[test]
    fn duckdbs_struct_types_slices_buckets_and_float_sums() {
        // (scales1201/D1, tier 1: each against DuckDB in `harness.py duckdb_forms`; STRUCT(…) as a type is the hook
        // `spelled`'s: `built_tests::dialect::the_spelled_forms_read_as_their_text_pass_wrote`)
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("l[:2]").unwrap(), "l[1:2]");
        assert_eq!(call("l[2:]").unwrap(), "l[2:-1]");
        assert_eq!(call("l[2:3]").unwrap(), "l[2:3]");
        assert_eq!(call("fsum(x) FILTER (WHERE k > 1)").unwrap(), "sum(CAST(x AS DOUBLE)) FILTER (WHERE k > 1)");
        assert_eq!(call("favg(x)").unwrap(), "avg(CAST(x AS DOUBLE))");
        assert_eq!(call("list_min(l)").unwrap(), "array_min(l)");
        assert_eq!(call("time_bucket(INTERVAL '1 week', ts)").unwrap(), "date_bin(INTERVAL '1 week', ts, TIMESTAMP '2000-01-03 00:00:00')");
        assert_eq!(call("time_bucket(INTERVAL '1 month', DATE '2026-03-17')").unwrap(), "CAST(date_bin(INTERVAL '1 month', CAST(DATE '2026-03-17' AS TIMESTAMP(6)), TIMESTAMP '2000-01-01 00:00:00') AS DATE)");
        assert_eq!(call("make_timestamptz(1710032523000000)").unwrap(), "CAST(to_timestamp_micros(1710032523000000) AS TIMESTAMP(6) WITH TIME ZONE)");
        assert!(call("make_timestamp(2024, 1, 1, 0, 0, 0)").unwrap().starts_with("(CAST(make_date(2024, 1, 1) AS TIMESTAMP(6)) + "));
        assert_eq!(call("strptime(s, ['%d/%m/%Y', '%Y-%m-%d'])").unwrap(), "coalesce(try_strptime(s, '%d/%m/%Y'), duck_strptime(s, '%Y-%m-%d'))");
        assert_eq!(call("try_strptime(s, ['%d/%m/%Y', '%Y-%m-%d'])").unwrap(), "coalesce(try_strptime(s, '%d/%m/%Y'), try_strptime(s, '%Y-%m-%d'))");
        assert_eq!(call("strptime(s, ['%Y-%m-%d'])").unwrap(), "duck_strptime(s, '%Y-%m-%d')");
        assert_eq!(call("strptime(s, col)").unwrap(), "to_timestamp(s, col)"); // (a column of formats is Postgres's, as before)
        assert_eq!(call("aggregate(l, 'sum')").unwrap(), "array_sum(l)");
        assert_eq!(call("date_part(NULL, d)").unwrap(), "CAST(NULL AS DOUBLE)");
        assert_eq!(call("datepart(NULL, d)").unwrap(), "CAST(NULL AS DOUBLE)");
        assert_eq!(call("date_trunc(NULL, d)").unwrap(), "CAST(NULL AS TIMESTAMP(6))");
        assert_eq!(call("datetrunc(NULL, d)").unwrap(), "CAST(NULL AS TIMESTAMP(6))");
        assert_eq!(call("datediff(NULL, a, b)").unwrap(), "CAST(NULL AS BIGINT)");
        assert_eq!(call("date_sub(NULL, a, b)").unwrap(), "CAST(NULL AS BIGINT)");
        assert_eq!(call("list_aggregate(l, 'max')").unwrap(), "array_max(l)");
        assert_eq!(call("list_aggregate(l, 'median')").unwrap(), "list_median(l)");
        assert_eq!(call("list_last(l)").unwrap(), "array_element(l, -1)");
        assert_eq!(call("list_string_agg(l)").unwrap(), "CASE WHEN array_length(array_filter(l, __v -> __v IS NOT NULL)) > 0 THEN array_to_string(l, ',') END");
        assert_eq!(crate::codes::of(&call("list_aggregate(l, 'nosuch')").unwrap_err()), "42883");
        assert!(wanted("SELECT l[:2] FROM t") && wanted("SELECT l[2:] FROM t") && wanted("SELECT time_bucket(i, ts) FROM t") && wanted("SELECT fsum(x) FROM t"));
        // (`s.*` of a STRUCT column: a qualifier that names no table of the FROM)
        let select = |sql: &str| match *crate::expander::parse_query(sql).unwrap().body {
            SetExpr::Select(s) => *s,
            _ => unreachable!(),
        };
        assert_eq!(struct_stars(&select("SELECT s.*, t.*, x.*, T.* FROM t JOIN u AS x ON true")), vec!["s".to_string()]);
        assert!(struct_stars(&select("SELECT d.* FROM (SELECT 1 AS a) AS d")).is_empty());
        assert!(wanted("SELECT s.* FROM t"));
        assert_eq!(call("struct_insert(s, b := 2, \"C\" := 'x')").unwrap(), "struct_insert(s, 'b', 2, 'C', 'x')");
        assert_eq!(call("struct_update(s, b := 2)").unwrap(), "struct_update(s, 'b', 2)");
        assert_eq!(call("struct_insert(s, 'b', 2)").unwrap(), "struct_insert(s, 'b', 2)");
    }

    #[test]
    fn a_caret_and_two_stars_are_a_power_and_two_slashes_a_division() {
        // (scales1201/D1: `^` was a bitwise XOR, so `2 ^ 10` answered 8; Postgres and DuckDB answer 1024)
        assert_eq!(text("SELECT 2 ^ 10, x^2 FROM t WHERE s ~ '^a'").unwrap(), "SELECT 2 ** 10, x**2 FROM t WHERE s ~ '^a'");
        let pattern = "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (^ a b+) DEFINE b AS x > 2 ^ 1)";
        assert_eq!(text(pattern).unwrap(), "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (^ a b+) DEFINE b AS x > 2 ** 1)");
        assert_eq!(text("SELECT 'a' ^@ 'b'").unwrap(), "SELECT 'a' ^@ 'b'");
        let read = |sql| crate::parsed::read(sql).unwrap();
        assert_eq!(read("SELECT 2 ** 10"), read("SELECT power(2, 10)"));
        assert_eq!(read("SELECT 2 * x ** 2 + 1 FROM t"), read("SELECT 2 * power(x, 2) + 1 FROM t"));
        assert_eq!(read("SELECT 2 ** 3 ** 2"), read("SELECT power(power(2, 3), 2)"));
        assert_eq!(read("SELECT -2 ** 2, -(2 ** 2), - x ** 2 ** 3 FROM t"), read("SELECT power(-2, 2), -(power(2, 2)), power(power(- x, 2), 3) FROM t"));
        assert_eq!(read("SELECT x::INT ** 2 FROM t"), read("SELECT power(x::INT, 2) FROM t"));
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("7 // 2").unwrap(), "7 / 2");
    }

    #[test]
    fn a_hash_is_a_bitwise_xor_and_a_tilde_a_bitwise_not() {
        // (Postgres's `a # b`, which GenericDialect doesn't read, as `a XOR b`, which it does; and Postgres's and DuckDB's `~x`,
        // which DataFusion doesn't plan, as `pondra_bit_not(x)`)
        let read = |sql| crate::parsed::read(sql).unwrap();
        let stmts = read("SELECT 1 + 2 # 4 << 1");
        let Statement::Query(q) = &stmts[0] else { panic!("a query") };
        let SetExpr::Select(s) = &*q.body else { panic!("a select") };
        let SelectItem::UnnamedExpr(Expr::BinaryOp { left, op: BinaryOperator::PGBitwiseShiftLeft, .. }) = &s.projection[0] else { panic!("a shift: {s}") };
        assert!(matches!(&**left, Expr::BinaryOp { op: BinaryOperator::Xor, left, .. } if matches!(&**left, Expr::BinaryOp { op: BinaryOperator::Plus, .. })), "{left}");
        let mut e = Parser::new(&GenericDialect {}).try_with_sql("~x + ~(y - 1)").unwrap().parse_expr().unwrap();
        let _ = crate::walk::visit_expressions_mut(&mut e, |e| {
            expression(e).unwrap();
            ControlFlow::<()>::Continue(())
        });
        assert_eq!(e.to_string(), "pondra_bit_not(x) + pondra_bit_not((y - 1))");
        assert!(wanted("SELECT ~x FROM t") && wanted("SELECT 1, ~(x + 1) FROM t") && wanted("SELECT x FROM t WHERE ~x = 0"));
    }

    #[test]
    fn an_at_time_zone_is_pondra_at_time_zone() {
        // (`x AT TIME ZONE z` as `pondra_at_time_zone(x, z)`, a text that `wants_marked` finds by its words, and no other)
        let mut e = Parser::new(&GenericDialect {}).try_with_sql("ts AT TIME ZONE 'UTC'").unwrap().parse_expr().unwrap();
        let _ = crate::walk::visit_expressions_mut(&mut e, |e| {
            expression(e).unwrap();
            ControlFlow::<()>::Continue(())
        });
        assert_eq!(e.to_string(), "pondra_at_time_zone(ts, 'UTC')");
        assert!(wants_marked("SELECT ts AT TIME ZONE 'UTC' FROM t"));
        assert!(!wants_marked("SELECT zone FROM t"));
    }

    #[test]
    fn a_select_reads_an_alias_of_its_own_list_unless_a_column_has_the_name() {
        // (DuckDB's lateral column alias, scales1201/D1)
        let col = |name: &str| Column { table: None, name: name.into(), numeric: true, sql_type: "INTEGER".into(), nullable: true, fields: Vec::new() };
        let select = |sql: &str| match *query(sql).unwrap().body {
            SetExpr::Select(s) => *s,
            _ => unreachable!(),
        };
        let mut s = select("SELECT id + 1 AS a, a * 10 AS b, b - a AS c, (SELECT a FROM w) AS d, \"a\" AS e, \"A\" AS f FROM u");
        assert!(later_aliases(&s));
        lateral(&mut s, &[col("id"), col("y")], &[]);
        assert_eq!(s.to_string(), "SELECT id + 1 AS a, (id + 1) * 10 AS b, ((id + 1) * 10) - (id + 1) AS c, (SELECT a FROM w) AS d, (id + 1) AS e, \"A\" AS f FROM u");
        let mut s = select("SELECT id + 1 AS y, y * 2 AS z FROM u");
        lateral(&mut s, &[col("id"), col("y")], &[]);
        assert_eq!(s.to_string(), "SELECT id + 1 AS y, y * 2 AS z FROM u"); // (u's y wins, as in DuckDB)
        assert!(!later_aliases(&select("SELECT id AS a, y FROM u ORDER BY a")));
        assert!(wants_aliases("SELECT id + 1 AS a, a * 10 AS b FROM u") && !wants_aliases("SELECT id AS a FROM u ORDER BY a"));
    }

    #[test]
    fn the_alias_first_look_reads_its_cases_as_the_regexes_do() {
        for (sql, said) in [
            ("SELECT id, v * 2 AS w FROM t WHERE name = 'alice' AND id > 0 ORDER BY id", false),
            ("SELECT a + 1 AS b FROM t WHERE b > 2", true),
            ("SELECT id + 1 AS a, a * 10 AS b FROM u", true),
            ("SELECT 1 AS a, 2 AS a", true),
            ("SELECT x, 1 AS x FROM t", true),
            ("SELECT id AS a FROM u ORDER BY a", false),
            ("UPDATE t AS u SET x = 1", true),
            ("UPDATE t SET a = 1 WHERE b = 2", false),
            ("UPDATE t u SET x = 1", true),
            ("DELETE FROM t d WHERE d.x = 1", true),
            ("DELETE FROM t WHERE x IN (SELECT y AS z FROM s WHERE z > 0)", true),
            ("DELETE FROM t WHERE x IN (SELECT y AS z, z + 1 AS w FROM s)", true),
            ("update pgbench_accounts set abalance = abalance + -5 where aid = 7", false),
            ("select count(*) as n from t where n > 1", true),
            ("SELECT 1 AS \"b c\", 2 AS \"b c\"", true),
            // (a subquery's FROM ends no list but its own, and `IS DISTINCT FROM` none)
            ("SELECT v + 1 AS b, (SELECT max(v) FROM h) AS m, b + 1 AS c FROM h", true),
            ("SELECT v + 1 AS b, v IS DISTINCT FROM 3 AS d, b + 1 AS c FROM h", true),
            ("SELECT v + 1 AS b, ')' || k AS c, b FROM h", true),
            ("SELECT v AS b FROM (SELECT v, k AS b FROM h) q WHERE b > 1", true),
            ("SELECT v AS b FROM h UNION SELECT b FROM g", false),
            // (a name in quotes, and one that a dot stands before)
            ("SELECT v AS \"b c\" FROM h WHERE \"b c\" > 1", true),
            ("SELECT v AS \"Q\", \"Q\" + 1 FROM h", true),
            ("SELECT \"h\".\"v\" AS \"v\", \"h\".\"k\" AS \"k\" FROM \"h\" WHERE \"h\".\"v\" > 1", false),
            ("SELECT h.v AS w FROM h WHERE h.w > 1 -- w", false),
        ] {
            assert_eq!(regex_aliases(sql), said, "{sql}");
            assert_eq!(wants_aliases(sql), said, "{sql}");
        }
        assert!(!as_name_met_again("SELECT id, v * 2 AS w FROM t WHERE name = 'alice' AND id > 0 ORDER BY id"));
        let odd = "SELECT x AS é1, é1 FROM t";
        assert_eq!(wants_aliases(odd), regex_aliases(odd), "{odd}");
    }

    #[test]
    fn the_alias_first_look_never_hides_an_alias() {
        let corpus = crate::passes::tests::corpus();
        let mut skipped = 0;
        for t in &corpus {
            assert!(!regex_aliases(t) || wants_aliases(t), "{t}");
            assert_eq!(wants_aliases(t), regex_aliases(t), "{t}");
            if t.len() <= SHORT_LOOK && !t.contains('"') && !alias_after_table(t) && !as_name_met_again(t) {
                skipped += 1;
            }
        }
        eprintln!("the alias first look skips the regexes on {skipped} of {} texts", corpus.len());
    }

    #[test]
    fn two_items_named_alike_get_names_of_their_own() {
        // (Postgres and Spark answer `SELECT 1 AS a, 2 AS a`, where DataFusion refuses it: the later one is `a_1`, the next
        // free name; two bare columns are DataFusion's to name; a quoted name is its own)
        let select = |sql: &str| match *query(sql).unwrap().body {
            SetExpr::Select(s) => *s,
            _ => unreachable!(),
        };
        let named = |sql: &str| {
            let mut s = select(sql);
            distinct_aliases(&mut s);
            s.to_string()
        };
        assert_eq!(named("SELECT 1 AS a, 2 AS A, 3 AS a_1"), "SELECT 1 AS a, 2 AS \"a_2\", 3 AS a_1");
        assert_eq!(named("SELECT x, 1 AS x FROM t"), "SELECT x, 1 AS \"x_1\" FROM t");
        assert_eq!(named("SELECT 1 AS x, t.x FROM t"), "SELECT 1 AS x, t.x AS \"x_1\" FROM t");
        assert_eq!(named("SELECT x, x, 1 AS \"X\" FROM t"), "SELECT x, x, 1 AS \"X\" FROM t");
        assert_eq!(named("SELECT 1 AS \"S LIKE \\abc\", 2 AS \"S LIKE \\abc\""), "SELECT 1 AS \"S LIKE \\abc\", 2 AS \"S LIKE \\abc_1\"");
        assert!(alias_twice("SELECT 1 AS a, 2 AS a") && alias_twice("SELECT x, 1 AS x FROM t") && alias_twice("SELECT 1 AS \"b c\", 2 AS \"b c\""));
        assert!(!alias_twice("SELECT x AS a, y AS b FROM t") && !alias_twice("SELECT 1 AS a UNION SELECT y AS b FROM t"));
        // (a name given with no AS, once the planner refused the list: each list's, a reference to it refused)
        let apart = |sql: &str| {
            let mut stmt = Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0);
            named_apart(&mut stmt).map(|any| any.then(|| stmt.to_string())).map_err(|e| crate::codes::of(&e).to_string())
        };
        assert_eq!(apart("SELECT * FROM (SELECT 1 a, 2 a) s").unwrap().unwrap(), "SELECT * FROM (SELECT 1 AS a, 2 AS \"a_1\") s");
        assert_eq!(apart("SELECT 1 AS a, 2 AS b UNION ALL SELECT 5, a FROM t").unwrap().unwrap(), "SELECT 1 AS a, 2 AS b UNION ALL SELECT 5 AS \"5\", a FROM t");
        assert_eq!(apart("SELECT 1 AS \"1\", 2 AS y UNION (SELECT 1, 1 AS \"1\")").unwrap().unwrap(), "SELECT 1 AS \"1\", 2 AS y UNION (SELECT 1 AS \"1_1\", 1 AS \"1\")");
        assert_eq!((apart("SELECT 1 a, 2 b").unwrap(), apart("SELECT 1 a, 2 a ORDER BY a").unwrap_err().as_str()), (None, "42702"));
    }

    #[test]
    fn a_name_given_twice_is_refused_where_it_is_read() {
        // (12-09 audit M6, as Postgres refuses them: 42701 for a table's or a view's columns, 42702 for a reference to the name)
        let refused = |sql: &str| {
            let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
            names_twice(&stmts[0]).err().map(|e| (crate::codes::of(&e).to_string(), e.to_string()))
        };
        let given = |n: &str| format!("column \"{n}\" specified more than once");
        let ambiguous = |n: &str| format!("column reference \"{n}\" is ambiguous");
        let shared = |side: &str| format!("common column name \"a\" appears more than once in {side} table");
        for (sql, want) in [
            ("CREATE TABLE t2 AS SELECT 1 AS a, 2 AS a", ("42701", given("a"))),
            ("CREATE VIEW v AS SELECT x, 1 AS x FROM t", ("42701", given("x"))),
            ("CREATE MATERIALIZED VIEW v AS SELECT t.x, u.x FROM t, u", ("42701", given("x"))),
            ("CREATE TABLE t2 AS SELECT * FROM (SELECT 1 AS a, 2 AS a) s", ("42701", given("a"))),
            ("CREATE VIEW v AS WITH c AS (SELECT 1 AS a, 2 AS a) SELECT * FROM c", ("42701", given("a"))),
            ("CREATE MATERIALIZED VIEW v AS SELECT s.* FROM t, (SELECT 1 AS b, 2 AS b) s", ("42701", given("b"))),
            ("CREATE TABLE t2 AS SELECT * FROM (SELECT * FROM (SELECT 1 AS a, 2 AS a) x) y", ("42701", given("a"))),
            ("CREATE TABLE t2 AS WITH s AS (SELECT 1 AS a, 2 AS a) SELECT * FROM s", ("42701", given("a"))),
            ("SELECT a FROM (SELECT 1 AS a, 2 AS a) s", ("42702", ambiguous("a"))),
            ("SELECT s.a FROM (SELECT 1 AS a, 2 AS A) s", ("42702", ambiguous("a"))),
            ("SELECT 1 FROM (SELECT 1 AS a, 2 AS a) AS s WHERE a > 0", ("42702", ambiguous("a"))),
            ("SELECT count(*) FROM (SELECT 1 AS a, 2 AS a) s GROUP BY a", ("42702", ambiguous("a"))),
            ("WITH c AS (SELECT 1 AS a, 2 AS a) SELECT x.a FROM c AS x", ("42702", ambiguous("a"))),
            ("SELECT * FROM t JOIN (SELECT 1 AS a, 2 AS a) s USING (a)", ("42702", shared("right"))),
            ("WITH s AS (SELECT 1 AS a, 2 AS a) SELECT * FROM t JOIN s ON true FULL JOIN u USING (a)", ("42702", shared("left"))),
            ("SELECT x, 1 AS x FROM t ORDER BY x", ("42702", "ORDER BY \"x\" is ambiguous".into())),
        ] {
            assert_eq!(refused(sql), Some((want.0.to_string(), want.1)), "{sql}");
        }
        // (the answer itself, `*` over it, another column, one expression twice ordered by, another relation's own column, a
        // query inside with a FROM of its own, a column list naming them, and a write's positions are as they were)
        for sql in [
            "SELECT 1 AS a, 2 AS a",
            "SELECT * FROM (SELECT 1 AS a, 2 AS a) s",
            "SELECT b FROM (SELECT 1 AS a, 2 AS a, 3 AS b) s",
            "SELECT x, x FROM t ORDER BY x",
            "SELECT t.a FROM t, (SELECT 1 AS a, 2 AS a) s",
            "SELECT b FROM t JOIN u USING (a) JOIN (SELECT 1 AS a, 2 AS a) s ON true",
            "SELECT (SELECT max(a) FROM u) FROM (SELECT 1 AS a, 2 AS a) s",
            "CREATE VIEW v (p, q) AS SELECT 1 AS a, 2 AS a",
            "INSERT INTO t SELECT 1 AS a, 2 AS a",
            "WITH c (p, q) AS (SELECT 1 AS a, 2 AS a) SELECT p FROM c",
            "CREATE TABLE t2 AS SELECT t.* FROM t, (SELECT 1 AS a, 2 AS a) s",
            "CREATE VIEW v AS WITH c (p, q) AS (SELECT 1 AS a, 2 AS a) SELECT * FROM c",
            "CREATE TABLE t2 AS SELECT * FROM (SELECT 1 AS a, 2 AS a) s (p, q)",
        ] {
            assert_eq!(refused(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_later_alias_in_a_lateral_loses_to_a_column_of_the_outer_from() {
        // (12-05 audit L7: `FROM t, LATERAL (SELECT 1 AS total, total + 1 AS n)` reads `total` as t.total, as Postgres does)
        let col = |name: &str| Column { table: None, name: name.into(), numeric: true, sql_type: "INTEGER".into(), nullable: true, fields: Vec::new() };
        let select = |sql: &str| match *query(sql).unwrap().body {
            SetExpr::Select(s) => *s,
            _ => unreachable!(),
        };
        let mut s = select("SELECT 1 AS total, total + 1 AS n");
        lateral(&mut s, &[col("total")], &[]);
        assert_eq!(s.to_string(), "SELECT 1 AS total, total + 1 AS n");
        let inner = "SELECT 1 AS total, total + 1 AS n";
        let lateral_from = [("t".to_string(), false), (format!("LATERAL ({inner}) x"), true)];
        assert_eq!(scope_items(&lateral_from, inner), vec!["t"], "the items before a LATERAL are its scope");
        let plain_from = [("t".to_string(), false), (format!("({inner}) x"), false)];
        assert!(scope_items(&plain_from, inner).is_empty(), "a plain subquery reads no FROM item of its own select");
        assert_eq!(scope_items(&lateral_from, "SELECT 2"), vec!["t", "LATERAL (SELECT 1 AS total, total + 1 AS n) x"], "a select not in a FROM item reads them all");
    }

    #[test]
    fn describe_reads_past_comments_and_a_file_as_a_table_does() {
        // (12-05 audit L10: a DESCRIBE after a comment, or of a file, answered DataFusion's three columns)
        assert_eq!(described("-- a comment\nDESCRIBE t").as_deref(), Some("t"));
        assert_eq!(described("/* a */ desc t;").as_deref(), Some("t"));
        assert_eq!(described("DESCRIBE 'foods.csv'").as_deref(), Some("'foods.csv'"));
        assert_eq!(described("DESCRIBE SELECT * FROM 'foods.csv'").as_deref(), Some("(SELECT * FROM 'foods.csv') AS __described"));
        assert_eq!(described("DESCRIBE SHARE s"), None);
        assert_eq!(described("SELECT 1"), None);
    }

    #[test]
    fn a_series_column_is_named_by_its_function_or_its_alias() {
        // (Postgres's and DuckDB's names, where DataFusion's is `value`; a statement that reads `value` keeps it)
        let named = |sql: &str| {
            let mut st = crate::parsed::read(sql).unwrap().remove(0);
            series_names(&mut st);
            st.to_string()
        };
        assert_eq!(named("SELECT bid FROM generate_series(1, 3) AS bid"), "SELECT bid FROM generate_series(1, 3) AS bid (bid)");
        assert_eq!(named("SELECT * FROM range(3)"), "SELECT * FROM range(3) AS \"range\" (\"range\")");
        assert_eq!(named("SELECT * FROM generate_series(1, 2) t(v)"), "SELECT * FROM generate_series(1, 2) t (v)");
        assert_eq!(named("SELECT a.value FROM range(1, 4) a"), "SELECT a.value FROM range(1, 4) a");
        assert_eq!(named("SELECT value FROM generate_series(1, 3)"), "SELECT value FROM generate_series(1, 3)");
    }

    #[test]
    fn duckdbs_type_names_are_pondras_and_others_are_refused_by_name() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("CAST(x AS DATETIME)").unwrap(), "CAST(x AS TIMESTAMP(6))");
        // (a TIMESTAMP of no precision is microseconds, as a table keeps it; one written keeps its own)
        assert_eq!(call("CAST(x AS TIMESTAMP)").unwrap(), "CAST(x AS TIMESTAMP(6))");
        assert_eq!(call("x::timestamptz").unwrap(), "x::TIMESTAMPTZ(6)");
        assert_eq!(call("TIMESTAMP '9999-12-31'").unwrap(), "TIMESTAMP(6) '9999-12-31'");
        assert_eq!(call("CAST(x AS TIMESTAMP(9))").unwrap(), "CAST(x AS TIMESTAMP(9))");
        assert!(wanted("SELECT CAST(x AS TIMESTAMP) FROM t") && wanted("SELECT x::timestamptz FROM t") && wanted("SELECT TIMESTAMP '2026-01-01'"));
        assert!(!wanted("SELECT timestamp FROM t"), "a column named so is no reason to parse");
        // (looked for only where a type stands: `year` or `money` as a column's name is no reason to parse)
        assert!(!wanted("SELECT year, long, short, money FROM t WHERE bit = 1"));
        assert!(wanted("SELECT CAST(x AS ubigint) FROM t") && wanted("SELECT x::Datetime FROM t") && wanted("SELECT DATETIME '2026-01-01 10:00'"));
        assert!(wanted("CREATE TABLE t (a INT, b MONEY)") && wanted("SELECT 1; ALTER TABLE t ADD COLUMN y HUGEINT") && wanted("-- made\nCREATE TABLE t (y year)"));
        assert_eq!(call("CAST(x AS UBIGINT)").unwrap(), "CAST(x AS BIGINT UNSIGNED)");
        assert_eq!(call("CAST(x AS UINTEGER)").unwrap(), "CAST(x AS INT UNSIGNED)");
        assert_eq!(call("CAST(x AS TIMESTAMP_MS)").unwrap(), "CAST(x AS TIMESTAMP(3))");
        assert_eq!(call("x::BLOB").unwrap(), "x::BYTEA");
        assert_eq!(call("CAST(x AS LOGICAL)").unwrap(), "CAST(x AS BOOLEAN)");
        let e = call("CAST(x AS HUGEINT)").unwrap_err();
        assert!(crate::codes::of(&e) == "0A000" && e.to_string().contains("HUGEINT is DuckDB's 128-bit integer: write DECIMAL(38, 0)"), "{e:#}");
        assert!(call("CAST(x AS DATETIME2)").unwrap_err().to_string().contains("DATETIME2 is SQL Server's: write TIMESTAMP"));
        assert!(call("CAST(x AS TIME WITH TIME ZONE)").unwrap_err().to_string().contains("TIMETZ is a time of day with a zone"));
        assert!(wanted("CREATE TABLE t (a UBIGINT, b DATETIME)") && wanted("SELECT CAST(x AS hugeint)") && !wanted("SELECT datetimes FROM t"));
    }

    #[test]
    fn within_group_is_the_aggregates_own_order() {
        // (SQL Server's and Snowflake's string_agg and listagg WITHIN GROUP: the ORDER BY moves into the arguments, as
        // string_agg(x, sep ORDER BY y) has it; another aggregate keeps its WITHIN GROUP)
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("STRING_AGG(status, ', ') WITHIN GROUP (ORDER BY id)").unwrap(), "string_agg(status, ', ' ORDER BY id)");
        assert_eq!(call("LISTAGG(status, ',') WITHIN GROUP (ORDER BY id DESC)").unwrap(), "string_agg(status, ',' ORDER BY id DESC)");
        assert_eq!(call("percentile_cont(0.5) WITHIN GROUP (ORDER BY amount)").unwrap(), "percentile_cont(0.5) WITHIN GROUP (ORDER BY amount)");
        // (the values are the first argument's, whatever it is ordered by: 12-26 they were the order's)
        assert_eq!(call("quantile_cont(d, 0.5 ORDER BY z DESC)").unwrap(), "quantile_cont(d, 0.5 ORDER BY d DESC)");
        assert_eq!(call("quantile_disc(d + 1, [0.1, 0.9] ORDER BY z, y)").unwrap(), "quantile_disc(d + 1, [0.1, 0.9])");
        assert!(wanted("SELECT quantile_cont(abs(d), 0.5\n ORDER BY z) FROM t") && !wanted("SELECT quantile_cont(d, 0.5) FROM t"));
        assert_eq!(call("mode() WITHIN GROUP (ORDER BY status)").unwrap(), "spark_mode(status)");
        assert_eq!(call("mode() WITHIN GROUP (ORDER BY status DESC)").unwrap(), "spark_mode() WITHIN GROUP (ORDER BY status DESC)");
        assert_eq!(call("(a, b) OVERLAPS (c, INTERVAL '1 day')").unwrap(), "pondra_overlaps(a, b, c, INTERVAL '1 day')");
        assert!(call("(a, b, c) OVERLAPS (d)").is_err() && wanted("SELECT (a, b) OVERLAPS (c, d) FROM t"));
        assert!(wanted("SELECT STRING_AGG(status, ', ') WITHIN GROUP (ORDER BY id) FROM orders"));
    }

    #[test]
    fn parenthesized_queries() {
        // (dbt's `AS (SELECT …)`: the parentheses come off, as many as there are, and nothing else does)
        let mut q = query("((SELECT a FROM t))").unwrap();
        unparen(&mut q);
        assert_eq!(q.to_string(), "SELECT a FROM t");
        let mut q = query("(SELECT a FROM t ORDER BY a)").unwrap();
        unparen(&mut q);
        assert_eq!(q.to_string(), "SELECT a FROM t ORDER BY a");
        let mut q = query("(SELECT a FROM t) ORDER BY a").unwrap();
        unparen(&mut q);
        assert!(q.to_string().starts_with("(SELECT"), "{q}");
    }

    #[test]
    fn exponents_bytea_and_like_escapes() {
        // (a number with an exponent is its plain digits, exactly; None when it has none)
        assert_eq!(plain_decimal("1E-7").unwrap().as_deref(), Some("0.0000001"));
        assert_eq!(plain_decimal("-2.5e3").unwrap().as_deref(), Some("-2500"));
        assert_eq!(plain_decimal("0001e2").unwrap().as_deref(), Some("100"));
        assert_eq!(plain_decimal("12.5").unwrap(), None);
        // (past 76 digits: a float; a whole number past 38 digits: its digits; `1e-76`, `1e38` a decimal still, as `1e15` is)
        let past = |n: &str| past_decimal(n).unwrap();
        for n in ["1e308", "1.5E-200", "1e129", "1e-77", "1e76"] {
            assert_eq!(past(n), Some(format!("CAST('{n}' AS DOUBLE)")), "{n}");
        }
        assert_eq!(past("1e40").as_deref(), Some(format!("1{}", "0".repeat(40)).as_str()));
        assert_eq!(past("2.5e74").map(|t| t.len()), Some(75));
        assert_eq!(past("0e50").as_deref(), Some("0"));
        for n in ["1e37", "1e-76", "1e15", "12.5", "0.5e2", "2.5e3"] {
            assert_eq!(past(n), None, "{n}");
        }
        // (a bytea literal in either of Postgres's forms is its X'…': `\xff00`, and the escape form's `a\\b`, whose
        // `\\` is one backslash; a refusal is Postgres's own code and message, and the gate looks at the word)
        let bytea = |sql: &str| typed_literal(&mut expr(sql).unwrap()).unwrap();
        assert_eq!((bytea("CAST('\\xff00' AS BYTEA)"), bytea("CAST('a\\\\b' AS BYTEA)")), (Some("X'ff00'".to_string()), Some("X'615c62'".to_string())));
        assert_eq!(typed_literal(&mut expr("CAST('a\\b' AS BYTEA)").unwrap()).unwrap_err().to_string(), "invalid input syntax for type bytea");
        // (a literal in brackets is the literal: `('\xff00')::bytea` was the text's own six bytes)
        assert_eq!((bytea("CAST(('\\xff00') AS BYTEA)"), bytea("(('a'))::BYTEA")), (Some("X'ff00'".to_string()), Some("X'61'".to_string())));
        assert!(wanted("SELECT 'a\\\\b'::bytea"));
        // (LIKE's pattern with `/` as the escape, as backslash: `/%` is a literal %, `//` a literal /)
        assert_eq!(backslash_pattern("a/%b", Some('/')).unwrap(), "a\\%b");
        assert_eq!(backslash_pattern("a//b", Some('/')).unwrap(), "a/b");
        assert_eq!(backslash_pattern("a\\b", Some('/')).unwrap(), "a\\\\b");
        assert_eq!(backslash_pattern("a\\b", None).unwrap(), "a\\\\b");
        assert!(backslash_pattern("a/", Some('/')).is_err());
        // (a pattern that isn't written out, a column's, is rewritten row by row; ILIKE and NOT LIKE alike)
        for (sql, want) in [("a LIKE b ESCAPE '/'", "a LIKE pondra_like_pattern(b, '/')"), ("a NOT ILIKE b ESCAPE '$'", "a NOT ILIKE pondra_like_pattern(b, '$')")] {
            let mut e = expr(sql).unwrap();
            expression(&mut e).unwrap();
            assert_eq!(e.to_string(), want);
        }
        // (Postgres's N'…' is a string; the gate sees it after a space or a bracket, and not inside a word or a string)
        let mut n = expr("N'gift'").unwrap();
        expression(&mut n).unwrap();
        assert_eq!(n.to_string(), "'gift'");
        assert!(wanted("INSERT INTO t VALUES (1, N'gift')") && wanted("SELECT n'x'"));
        assert!(!wanted("SELECT 'ann' AS x") && !wanted("SELECT 'it''s' AS x"));
    }

    #[test]
    fn sha_functions_take_a_bytea_literal() {
        // (Postgres's sha functions take only a bytea: a string literal in their call is one, in either form; a column,
        // another function and a literal that isn't a bytea are as Postgres answers them)
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("sha256('\\x01')").unwrap(), "sha256(X'01')");
        assert_eq!(call("encode('\\x01', 'hex')").unwrap(), "encode(X'01', 'hex')");
        assert_eq!(call("get_byte('ab', 0)").unwrap(), "get_byte(X'6162', 0)");
        assert_eq!(call("decode('ff', 'hex')").unwrap(), "decode('ff', 'hex')");
        assert_eq!(call("sha512('a\\\\b')").unwrap(), "sha512(X'615c62')");
        assert_eq!(call("sha256(t.a)").unwrap(), "sha256(t.a)");
        assert_eq!(call("md5('\\x01')").unwrap(), "md5('\\x01')");
        let refusal = call("sha256('\\x0')").unwrap_err();
        assert_eq!((crate::codes::of(&refusal), refusal.to_string()), ("22023", "invalid hexadecimal data: odd number of digits".to_string()));
        assert!(wanted("SELECT sha256('\\x01')"));
    }

    #[test]
    fn an_update_or_delete_has_an_alias_only_when_one_is_written() {
        // (the word after a DELETE's or UPDATE's table is an alias unless it is one that can follow the table there)
        for sql in [
            "UPDATE k SET v = v + 1 WHERE id = 1",
            r#"update "s"."k" set v = 0"#,
            "DELETE FROM k WHERE id = 1",
            "DELETE FROM k USING j WHERE k.id = j.id",
            "DELETE FROM k RETURNING id",
            r#"DELETE FROM "a-b" USING j WHERE "a-b".id = j.id"#,
            "WITH j AS (DELETE FROM k WHERE id = 1) UPDATE l SET v = 0 WHERE id = 1",
        ] {
            assert!(!wanted(sql), "{sql}");
        }
        for sql in [r#"UPDATE "a-b" AS u SET v = 0"#, r#"UPDATE k "U" SET v = 0"#, "WITH j AS (UPDATE k u SET v = 0 WHERE u.id = 1 RETURNING u.id) SELECT * FROM j", "WITH j AS (SELECT 1 AS n) DELETE FROM k d WHERE d.id IN (SELECT n FROM j)",
            "UPDATE k AS u SET v = 0", "UPDATE k u SET v = 0", "DELETE FROM k AS d WHERE d.id = 1", "DELETE FROM k d WHERE d.id = 1"] {
            assert!(wanted(sql), "{sql}");
        }
    }

    #[test]
    fn paths() {
        assert_eq!(json_path("$.a.b[0]").unwrap(), ["'a'", "'b'", "0"]);
        assert_eq!(json_path("/a/1").unwrap(), ["'a'", "1"]);
        assert_eq!(json_path("$").unwrap(), Vec::<String>::new());
        assert!(json_path("$.a[*]").is_err());
    }

    /// An INTERVAL's text is cut at its unit, as Postgres and DuckDB cut it, and a number of units may be worked out.
    #[test]
    fn an_interval_is_read_in_its_unit() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| crate::text::print(&e))
        };
        for (sql, read) in [
            ("INTERVAL '3' DAY", "INTERVAL '3' DAY"),
            ("INTERVAL 3 DAYS", "INTERVAL '3' DAYS"),
            ("INTERVAL '1.5' DAY", "INTERVAL '1 days'"),
            ("INTERVAL 1.5 HOUR", "INTERVAL '3600000000000 nanoseconds'"),
            ("INTERVAL -2 DAY", "INTERVAL '-2 days'"),
            ("INTERVAL 2 QUARTER", "INTERVAL '6 months'"),
            ("INTERVAL '1-5' YEAR TO MONTH", "INTERVAL '17 months'"),
            ("INTERVAL '04:05' MINUTE TO SECOND", "INTERVAL '245000000000 nanoseconds'"),
            ("INTERVAL '1.23456' SECOND(2)", "INTERVAL '1230000000 nanoseconds'"),
            ("INTERVAL (n * 5) MINUTE", "(trunc(CAST((n * 5) AS DOUBLE)) * INTERVAL '1 minute')"),
            ("INTERVAL n SECOND", "(CAST(n AS DOUBLE) * INTERVAL '1 second')"),
            ("INTERVAL (n || ' days')", "(CAST(n || ' days' AS INTERVAL))"),
            ("'1.5'::INTERVAL DAY", "(INTERVAL '1 days')"),
        ] {
            assert_eq!(call(sql).unwrap(), read, "{sql}");
        }
        assert_eq!(crate::codes::of(&call("INTERVAL 'x' DAY").unwrap_err()), "22007");
    }

    /// DuckDB's grammar (`json_extract`): a negative or `#-` index counts from the end, a digit after a dot is a key, a
    /// pointer's digits are a key or an index (`Digits`), `~0` and `~1` escape, `''` is the document, and `*` is refused.
    /// Without it (`json_path`, Spark's), a dot digit and a negative index are refused and a pointer's digits are indexes.
    #[test]
    fn duckdb_paths_are_read_as_duckdb_reads_them() {
        use PathStep::{Digits, End, Index, Key};
        assert_eq!(json_steps("$[-1]", true).unwrap(), [Index(-1)]);
        assert_eq!(json_steps("$[#-2]", true).unwrap(), [Index(-2)]);
        assert_eq!(json_steps("$.1", true).unwrap(), [Key("1".into())]);
        assert_eq!(json_steps("/1", true).unwrap(), [Digits("1".into())]);
        assert_eq!(json_steps("/a/01", true).unwrap(), [Key("a".into()), Digits("01".into())]);
        assert_eq!(json_steps("/a/-1", true).unwrap(), [Key("a".into()), Key("-1".into())]);
        assert_eq!(json_steps("/a~1b/e~0f", true).unwrap(), [Key("a/b".into()), Key("e~f".into())]);
        assert_eq!(json_steps("a", true).unwrap(), [Key("a".into())]);
        assert!(json_steps("", true).unwrap().is_empty());
        assert_eq!(crate::codes::of(&json_steps("*", true).unwrap_err()), "0A000");
        for wild in ["$.*", "$[*]", "$.a[*].b", "$..a"] {
            assert_eq!(crate::codes::of(&json_steps(wild, true).unwrap_err()), "0A000", "{wild}");
        }
        // (a name after a dot goes on to the next dot or bracket; `[#]` and a pointer's `-` are the place past an array's end)
        assert_eq!(json_steps("$.a-b.@id[0]", true).unwrap(), [Key("a-b".into()), Key("@id".into()), Index(0)]);
        assert_eq!(json_path("$.a-b c").unwrap(), ["'a-b c'"]);
        assert_eq!(json_steps("$.a[#]", true).unwrap(), [Key("a".into()), End]);
        assert_eq!(json_steps("/a/-", true).unwrap(), [Key("a".into()), Digits("-".into())]);
        assert!(json_steps("$[#]", false).is_err() && json_steps("$.a[", true).is_err() && json_steps("$.'a'", true).is_err());
        assert!(json_steps("$.1", false).is_err() && json_steps("$[-1]", false).is_err() && json_steps("$[#-1]", false).is_err());
        assert_eq!(json_path("/1").unwrap(), ["1"]);
        assert_eq!(json_path("/a/+1").unwrap(), ["'a'", "1"]);
        assert_eq!(json_path("").unwrap(), ["''"]);
    }

    #[test]
    fn json_extract_reads_a_literal_path_a_run_time_path_and_a_list_of_them() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        // (a literal's keys go to json_get_json or json_as_text; a whole number is the index, from the end when negative)
        assert_eq!(call("json_extract(j, '$.a.b')").unwrap(), "json_get_json(j, 'a', 'b')");
        assert_eq!(call("json_extract(j, '$[-1]')").unwrap(), "json_get_json(j, -1)");
        assert_eq!(call("json_extract(j, 1)").unwrap(), "json_get_json(j, 1)");
        assert_eq!(call("json_extract(j, -1)").unwrap(), "json_get_json(j, -1)");
        assert_eq!(call("json_extract_string(j, '$.a')").unwrap(), "json_as_text(j, 'a')");
        // (a scalar's text is read by its own function, which leaves out an object and an array)
        assert_eq!(call("json_value(j, '$.a')").unwrap(), "pondra_json_value(j, '$.a')");
        assert_eq!(call("json_value(j, 0)").unwrap(), "pondra_json_value(j, 0)");
        // (a digit part, a key that spells an integer, the document itself and an expression are read at run time)
        assert_eq!(call("json_extract(j, '/1')").unwrap(), "pondra_json_at(j, '/1')");
        assert_eq!(call("json_extract(j, '$.1')").unwrap(), "pondra_json_at(j, '$.1')");
        assert_eq!(call("json_extract(j, '')").unwrap(), "pondra_json_at(j, '')");
        assert_eq!(call("json_extract_string(j, '')").unwrap(), "pondra_json_at_text(j, '')");
        assert_eq!(call("json_extract(j, p)").unwrap(), "pondra_json_at(j, p)");
        assert_eq!(call("json_extract_string(j, p)").unwrap(), "pondra_json_at_text(j, p)");
        // (a list: each path's read, the list NULL where the document is)
        let list = call("json_extract(j, ['$.a', '$.b'])").unwrap();
        assert!(list.starts_with("CASE WHEN j IS NULL THEN NULL ELSE") && list.contains("make_array(pondra_json_at(j, '$.a'), pondra_json_at(j, '$.b'))"), "{list}");
        assert!(call("json_extract(j, [])").unwrap().contains("make_array()"));
        // (refused as they were: a wildcard, a list of an expression's document, a fraction, and the functions that take literals)
        assert_eq!(crate::codes::of(&call("json_extract(j, '*')").unwrap_err()), "0A000");
        assert!(call("json_extract(j, '$.a[*]')").is_err());
        assert!(call("json_extract(f(x), ['$.a'])").unwrap_err().to_string().contains("takes expressions"));
        assert!(call("json_extract(j, 1.5)").is_err());
        assert!(call("get_json_object(j, p)").is_err());
        assert_eq!(call("json_extract_path_text(j, 'a')").unwrap(), "json_as_text(j, 'a')");
        assert_eq!(call("get_json_object(j, '$.a')").unwrap(), "json_as_text(j, 'a')");
    }

    #[test]
    fn json_arrows_read_jsonpaths_and_other_databases_names_are_refused() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        // (DuckDB's and MySQL's JSONPath after the arrows; Postgres's key after `->>` is as it was)
        assert_eq!(call("j->>'$.a.b'").unwrap(), "json_as_text(j, 'a', 'b')");
        assert_eq!(call("j->'$[0].x'").unwrap(), "json_get_json(j, 0, 'x')");
        assert_eq!(call("j->>'$'").unwrap(), "json_as_text(j)");
        assert_eq!(call("j->'$'").unwrap(), "j");
        assert_eq!(call("j->>'page'").unwrap(), "j ->> 'page'");
        assert_eq!(call("doc->'_id'->>'$oid'").unwrap(), "doc -> '_id' ->> '$oid'"); // (a key starting with `$`, MongoDB's: Postgres's key)
        assert_eq!(call("s->>'$ref'").unwrap(), "s ->> '$ref'");
        // (Spark's get_json_object and Spark's transform; a transform whose second argument isn't a lambda is as it was)
        assert_eq!(call("get_json_object(j, '$.a')").unwrap(), "json_as_text(j, 'a')");
        assert_eq!(call("transform(l, x -> x + 1)").unwrap(), "array_transform(l, x -> x + 1)");
        assert_eq!(call("transform(l, 1)").unwrap(), "transform(l, 1)");
        // (Snowflake's path, and BigQuery's SAFE. prefix, refused with what to write)
        let refusal = call("p:a.b").unwrap_err();
        assert!(crate::codes::of(&refusal) == "0A000" && refusal.to_string().contains("p->>'a'") && refusal.to_string().contains("json_extract_string(p, '$.a.b')"), "{refusal:#}");
        let refusal = call("LAMBDA (x, i): x").unwrap_err();
        assert!(crate::codes::of(&refusal) == "42601" && refusal.to_string().contains("LAMBDA x, i: …"), "{refusal:#}");
        let refusal = call("SAFE.PARSE_DATE('%Y', s)").unwrap_err();
        assert!(crate::codes::of(&refusal) == "0A000" && refusal.to_string().contains("SAFE.PARSE_DATE(…) is BigQuery's"), "{refusal:#}");
        // (the look: a colon after a word and before a letter is a path, not `x::INT` nor a parameter `:p`)
        assert!(wanted("SELECT p:a FROM t") && !wanted("SELECT x::INT FROM t") && !wanted("SELECT * FROM t WHERE a = :p"));
        assert!(wanted("SELECT payload->>'$.a', payload -> '$.a' FROM t") && !wanted("SELECT payload->>'page' FROM t"));
        assert!(wanted("SELECT SAFE.PARSE_DATE('%Y', s) FROM t") && wanted("SELECT PARSE_JSON(p) FROM t") && wanted("SELECT format(ts, 'yyyy') FROM t"));
    }

    #[test]
    fn array_literals_are_make_array() {
        // (where SQL comes in, an array literal is the `make_array` call it stands for, nested ones too;
        // a subscript is still a subscript)
        let mut stmts = Parser::parse_sql(&GenericDialect {}, "SELECT [1, [z.n]], ARRAY[z.n], [], arr[1], [10, 20, 30][2] FROM z").unwrap();
        arrays(&mut stmts[0]);
        assert_eq!(stmts[0].to_string(), "SELECT make_array(1, make_array(z.n)), make_array(z.n), make_array(), arr[1], make_array(10, 20, 30)[2] FROM z");
        // (a COLUMNS list is read as written, before the statement's arrays are rewritten)
        let stmts = Parser::parse_sql(&GenericDialect {}, "SELECT COLUMNS(['a', b]) FROM t").unwrap();
        let Statement::Query(q) = &stmts[0] else { panic!("a query") };
        let SetExpr::Select(s) = &*q.body else { panic!("a select") };
        let SelectItem::UnnamedExpr(e) = &s.projection[0] else { panic!("an item") };
        assert!(matches!(columns_call(e), Some(Pattern::Names(n)) if n == ["a", "b"]));
    }

    /// DuckDB's `TRY(x)`: a cast is TRY_CAST; anything else a lambda of `tried`'s, which the planner reads as one.
    #[test]
    fn a_try_is_a_try_cast_or_a_lambda_worked_out_row_by_row() {
        let call = |sql: &str| {
            let mut e = expr(sql).unwrap();
            expression(&mut e).map(|_| e.to_string())
        };
        assert_eq!(call("TRY(CAST(s AS INT))").unwrap(), "TRY_CAST(s AS INT)");
        let t = call("TRY(100 / x)").unwrap();
        assert!(t.contains("pondra_try(NULL, __tried -> (100 / x))"), "{t}");
        assert!(lambdas(&format!("SELECT {t} AS b FROM t")).unwrap().to_string().contains("pondra_try(NULL, __tried -> (100 / x))"), "{t}");
        // (a literal holding '' keeps its value through the rewrite, as `text::print` writes it: 12-11 audit M2)
        let q = call("TRY('it''s' || x)").unwrap();
        let inner = q.split_once("__tried -> (").map(|(_, i)| i.trim_end_matches(')')).unwrap_or_default();
        assert_eq!(expr(inner).unwrap(), expr("'it''s' || x").unwrap(), "{q}");
    }

    #[test]
    fn a_structs_unnest_is_its_fields_by_name() {
        let col = |n: &str, fields: &[&str]| Column { table: Some("u".into()), name: n.into(), numeric: false, sql_type: "STRUCT".into(), nullable: true, fields: fields.iter().map(|f| f.to_string()).collect() };
        let cols = [col("s", &["a", "b"]), col("l", &[])];
        let read = |sql: &str| -> String {
            let Statement::Query(mut q) = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").remove(0) else { panic!() };
            let SetExpr::Select(s) = q.body.as_mut() else { panic!() };
            star_fields(s, &cols).unwrap();
            q.to_string()
        };
        // (DuckDB's names, the fields', and its alias left out; a list's unnest and a name no column has are as written)
        assert_eq!(read("SELECT id, unnest(s) AS q, unnest(l), unnest(z) FROM u"), r#"SELECT id, s['a'] AS "a", s['b'] AS "b", unnest(l), unnest(z) FROM u"#);
        assert!(wanted("SELECT id, unnest(s) AS q FROM u") && wanted("SELECT unnest({'a': 1})")); // (the front's look reads an unnest)
        let s = read("SELECT unnest(u.s), unnest({'x': 1}) FROM u");
        assert!(s.contains(r#"(u.s)['a'] AS "a", (u.s)['b'] AS "b", "#) && s.contains(r#"['x'] AS "x""#) && !s.contains("unnest"), "{s}");
    }

    /// What a STRUCT's star leaves out, replaces and renames, and `(e).*`, the fields of what any expression gives.
    #[test]
    fn a_structs_star_is_its_fields() {
        let col = |n: &str, fields: &[&str]| Column { table: Some("u".into()), name: n.into(), numeric: false, sql_type: "INTEGER".into(), nullable: true, fields: fields.iter().map(|f| f.to_string()).collect() };
        let cols = [col("s", &["a", "b"]), col("n", &[])];
        let read = |sql: &str, of: &[Column]| -> Result<String> {
            let Statement::Query(mut q) = Parser::parse_sql(&crate::dialect::Generic, sql).expect("parses").remove(0) else { panic!() };
            let SetExpr::Select(s) = q.body.as_mut() else { panic!() };
            value_fields(s, of.iter().map(|c| vec![c.clone()]).collect(), &cols)?;
            star_fields(s, &cols)?;
            Ok(q.to_string())
        };
        assert_eq!(read("SELECT s.* EXCLUDE (a) FROM u", &[]).unwrap(), r#"SELECT "s"['b'] AS "b" FROM u"#);
        assert_eq!(read("SELECT s.* REPLACE (n AS a) FROM u", &[]).unwrap(), r#"SELECT n AS "a", "s"['b'] AS "b" FROM u"#);
        assert_eq!(read("SELECT s.* RENAME (a AS z) FROM u", &[]).unwrap(), r#"SELECT "s"['a'] AS z, "s"['b'] AS "b" FROM u"#);
        assert_eq!(crate::codes::of(&read("SELECT s.* EXCLUDE (nope) FROM u", &[]).unwrap_err()), "42703");
        assert_eq!(read("SELECT s.* ILIKE 'B%' FROM u", &[]).unwrap(), r#"SELECT "s"['b'] AS "b" FROM u"#);
        assert_eq!(read("SELECT s.* ILIKE 'pondra_unlike:^b$' FROM u", &[]).unwrap(), r#"SELECT "s"['a'] AS "a" FROM u"#);
        assert_eq!(crate::codes::of(&read("SELECT s.* ILIKE 'z%' FROM u", &[]).unwrap_err()), "42703");
        assert_eq!(read("SELECT n, (l[1]).* EXCLUDE (b), (u).* FROM u", &[col("s", &["a", "b"]), col("s", &["s", "n"])]).unwrap(), r#"SELECT n, (l[1])['a'] AS "a", u.* FROM u"#);
        assert_eq!(crate::codes::of(&read("SELECT (n).* FROM u", &[col("s", &[])]).unwrap_err()), "42809");
        assert!(wanted("SELECT (s).* FROM u") && wanted("SELECT (s).\"a\" FROM u"));
    }

    /// `lambdas` as a caller with no parse handed down calls it: from its text.
    fn lambdas(sql: &str) -> Option<datafusion::sql::parser::Statement> { super::lambdas(sql, None) }

    #[test]
    fn lambdas_read() {
        let s = lambdas("SELECT array_filter(l, x -> x > 1 AND x < 5), j -> 'a' FROM t").unwrap().to_string();
        assert!(s.contains("x -> x > 1 AND x < 5"), "{s}");
        assert!(lambdas("SELECT j -> 'a' FROM t").is_none());
        let s = lambdas("SELECT list_filter(l, x -> x.a = 2 AND t.b = x.\"C\".d) FROM t").unwrap().to_string();
        assert!(s.contains("x -> x['a'] = 2 AND t.b = x['C']['d']"), "{s}");
        // (a door's query: read from the parse handed down, not its text's)
        let tree = std::sync::Arc::new(crate::parsed::generic("SELECT array_filter(l, x -> x > 2) FROM t"));
        let s = super::lambdas("SELECT array_filter(l, x -> x > 1) FROM t", Some(&tree)).unwrap().to_string();
        assert!(s.contains("x -> x > 2"), "{s}");
    }

    /// A lambda that takes each element's position too reads the list zipped with its positions, from 1: a transform
    /// maps the pairs, a filter keeps pairs and reads their elements back. A lambda inside that names `x` again keeps it.
    #[test]
    fn a_lambdas_second_parameter_is_the_position() {
        let pairs = "arrays_zip(l, range(1, CAST(array_length(l) AS BIGINT) + 1))";
        for (sql, wrote) in [
            ("SELECT list_transform(l, (x, i) -> x + i) FROM t", format!("array_transform({pairs}, __pair -> __pair['1'] + __pair['2'])")),
            ("SELECT list_filter(l, (x, I) -> i % 2 = 0 AND x > 1) FROM t", format!("array_transform(array_filter({pairs}, __pair -> __pair['2'] % 2 = 0 AND __pair['1'] > 1), __pair -> __pair['1'])")),
            ("SELECT list_transform(s, (x, i) -> x.a * i) FROM t", "array_transform(arrays_zip(s, range(1, CAST(array_length(s) AS BIGINT) + 1)), __pair -> __pair['1']['a'] * __pair['2'])".into()),
        ] {
            let s = lambdas(sql).unwrap().to_string();
            assert!(s.contains(&wrote), "{sql}: {s}");
        }
        let kept = lambdas("SELECT list_transform(l, (x, i) -> list_transform(m, x -> x + i)) FROM t").unwrap().to_string();
        assert!(kept.contains("list_transform(l, (x, i) -> list_transform(m, x -> x + i))"), "{kept}");
        assert!(lambdas("SELECT list_transform(l, x -> x + 1) FROM t").unwrap().to_string().contains("list_transform(l, x -> x + 1)"));
    }

    /// A BETWEEN's SYMMETRIC and a root's `|/` or `@` fire their passes where they are written, and nothing in a bulk INSERT's
    /// strings: `'a@b'` and `'|/'` are values (the passes read no literal, `Pass::literals` false), and `@` is an operator only
    /// before a space.
    #[test]
    fn between_and_roots_fire_where_written_and_nowhere_in_a_string() {
        let passes = crate::passes::get();
        let fires = |name: &str, sql: &str| {
            let at = passes.all().iter().position(|p| p.name == name).expect(name);
            passes.fired(sql).has(at)
        };
        assert!(fires("friendly.roots", "SELECT |/ 25.0, @ -5 + 2"));
        assert!(fires("friendly.between", "SELECT 2 BETWEEN SYMMETRIC 3 AND 1"));
        // (a long text is read in its shape, its strings' contents out of it: a bulk INSERT's strings fire nothing, as a short one's do not)
        let long = format!("INSERT INTO t VALUES ('{}', 'a@b', '|/', 'x BETWEEN SYMMETRIC 1 AND 2')", "x ".repeat(crate::text::SHAPED));
        // (in a statement's context, which keeps the shape: an unchecked build makes none outside one)
        crate::context::sync_scope(|| assert!(!fires("friendly.roots", &long) && !fires("friendly.between", &long), "a bulk INSERT's strings fire nothing"));
    }
}
