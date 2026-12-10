//! The base floor's tests that read the whole build's registry: the passes, languages, answer formats and settings that
//! the floors above base fill. Base's own test binary links no program, so they run in the program's (redesign step 16).

mod answer {
    use crate::answer::*;
    use datafusion::arrow::array::{Float64Array, Int64Array, StringViewArray};
    use datafusion::arrow::array::ArrayRef;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    /// `rows` rows: an integer, a text (one value with a comma and a quote in it), a float with a null.
    fn sample(rows: usize) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
            Field::new("f", DataType::Float64, true),
        ]);
        let ints = Int64Array::from_iter_values(0..rows as i64);
        let texts = StringViewArray::from_iter((0..rows).map(|i| Some(if i % 7 == 0 { "a, \"quoted\"" } else { "plain" })));
        let floats = Float64Array::from_iter((0..rows).map(|i| (i % 5 != 0).then_some(i as f64 / 4.0)));
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(ints) as ArrayRef, Arc::new(texts) as ArrayRef, Arc::new(floats) as ArrayRef]).unwrap()
    }

    #[test]
    fn each_format_is_one_entry_and_json_is_the_default() {
        let names: Vec<&str> = all().map(|f| f.name).collect();
        assert!(names.iter().enumerate().all(|(i, n)| !names[..i].contains(n)), "a name twice: {names:?}");
        assert!(names.contains(&"xlsx"), "an extension's format is one too: {names:?}");
        assert_eq!(format(None).name, "json");
        assert_eq!(format(Some("nope")).name, "json", "a format this build doesn't have is JSON, as before");
        let streamed: Vec<&str> = all().filter(|f| f.shape.is_some()).map(|f| f.name).collect();
        assert_eq!(streamed, ["json", "arrow", "csv", "tsv", "ndjson"]);
        assert_eq!(content_type(Some("typed")), "application/json");
        assert_eq!(content_type(Some("csv")), "text/csv; charset=utf-8");
        // (every format writes an answer with no rows, and one with rows)
        for f in all() {
            render(&[], Some(f.name), &|_| None).unwrap_or_else(|e| panic!("{}: no rows: {e}", f.name));
            assert!(!render(&[sample(3)], Some(f.name), &|_| None).unwrap().is_empty(), "{}", f.name);
        }
    }
}


mod dialect {
    use crate::dialect::*;
    use datafusion::sql::sqlparser::ast::{Statement};
    use datafusion::sql::sqlparser::dialect::{GenericDialect};
    use datafusion::sql::sqlparser::parser::{Parser, ParserError};

    fn generic(sql: &str) -> Result<Vec<Statement>, ParserError> { Parser::parse_sql(&GenericDialect {}, sql) }

    /// Each hook of this build reads only texts GenericDialect refuses: every text it says it reads (`Parse::reads`) is
    /// refused by generic and read by the fallback dialect, with that hook. When a sqlparser upgrade starts reading one,
    /// this fails, and the hook yields to sqlparser's reading or goes.
    #[test]
    fn a_hook_reads_only_what_generic_refuses() {
        let hooks = crate::passes::get().hooks().collect::<Vec<_>>();
        assert!(!hooks.is_empty(), "this build has hooks");
        for (name, h) in hooks {
            assert!(!h.reads.is_empty(), "{name}: it says what it reads");
            for sql in h.reads {
                assert!(generic(sql).is_err(), "{name}: generic reads {sql}, so the hook must not");
                let (read, used) = parse(sql);
                assert!(read.is_ok(), "{name}: the fallback reads {sql}: {read:?}");
                assert!(used.contains(&name), "{name}: it read part of {sql} (used: {used:?})");
            }
        }
    }

    /// The fallback dialect reads every text GenericDialect reads as generic does, no hook asked: over the repository's
    /// SQL (`passes::tests::corpus`), so a statement that mixes a hook's form with `col -> 'k'` reads the rest as generic.
    #[test]
    fn the_fallback_reads_what_generic_reads_as_generic_does() {
        let corpus = crate::passes::tests::corpus();
        let mut read = 0;
        for sql in &corpus {
            let Ok(want) = generic(sql) else { continue };
            let (theirs, used) = parse(sql);
            assert_eq!(theirs.as_ref(), Ok(&want), "the fallback reads otherwise: {sql}");
            assert!(used.is_empty(), "a hook read a text generic reads: {used:?} in {sql}");
            read += 1;
        }
        assert!(read > 4000, "the corpus's texts generic reads: {read}");
    }

    /// A list comprehension reads as the tree generic reads the text its old text pass wrote (`array_transform(…)`), so the
    /// tree passes and the engine take it as before: inside out, with IF as `array_filter`.
    #[test]
    fn a_comprehension_reads_as_its_text_pass_wrote() {
        for (sql, wrote) in [
            ("SELECT [x * 2 FOR x IN [1, 2, 3]] AS v", "SELECT array_transform(([1, 2, 3]), x -> (x * 2)) AS v"),
            ("SELECT [x FOR x IN l IF x > 1] FROM t", "SELECT array_transform(array_filter(l, x -> (x > 1)), x -> (x)) FROM t"),
            ("SELECT [[y * 2 FOR y IN x] FOR x IN [[1, 2], [3]]] AS v", "SELECT array_transform(([[1, 2], [3]]), x -> (array_transform((x), y -> (y * 2)))) AS v"),
            ("SELECT [x FOR x IN [[1], [2]][1]] AS v, x -> 'k' AS j FROM t", "SELECT array_transform(([[1], [2]][1]), x -> (x)) AS v, x -> 'k' AS j FROM t"),
            ("SELECT ['a' FOR x IN [1]] AS v, '[a for b in c]' AS s", "SELECT array_transform(([1]), x -> ('a')) AS v, '[a for b in c]' AS s"),
        ] {
            assert_eq!(crate::parsed::read(sql), generic(wrote), "{sql}");
        }
        // (DuckDB's LAMBDA, read as the old text pass's arrow: an AND after the body is the lambda's at planning, `lambda`)
        for (sql, wrote) in [
            ("SELECT list_transform(l, LAMBDA x: x + 1) FROM t", "SELECT list_transform(l, x -> x + 1) FROM t"),
            ("SELECT list_reduce(l, LAMBDA a, b: a + b) FROM t", "SELECT list_reduce(l, (a, b) -> a + b) FROM t"),
            ("SELECT list_transform(l, LAMBDA x: x * 3), lambda FROM t", "SELECT list_transform(l, x -> x * 3), lambda FROM t"),
            ("SELECT list_filter(l, LAMBDA x: x > 1 AND x < 5) FROM t", "SELECT list_filter(l, x -> x > 1 AND x < 5) FROM t"),
            ("SELECT list_transform(l, LAMBDA x: [y FOR y IN x]) FROM t", "SELECT list_transform(l, x -> array_transform((x), y -> (y))) FROM t"),
        ] {
            assert_eq!(crate::parsed::read(sql), generic(wrote), "{sql}");
        }
        // (outside a function's argument a LAMBDA is grouped, so its tree prints as itself: the text it is kept under,
        // `text::text_kept`, reads back to it. 11-08 audit L11)
        for (sql, prints) in [
            ("SELECT list_transform(l, LAMBDA x: LAMBDA y: x + y) FROM t", "SELECT list_transform(l, x -> (y -> x + y)) FROM t"),
            ("SELECT a + LAMBDA x: x FROM t", "SELECT a + (x -> x) FROM t"),
            ("SELECT LAMBDA x: x AS f", "SELECT (x -> x) AS f"),
        ] {
            let tree = crate::parsed::read(sql).unwrap();
            assert_eq!(crate::text::text(&tree), prints, "{sql}");
            assert_eq!(generic(prints).unwrap(), tree, "{sql}");
        }
        // (a FOR in parentheses is its function's: the bracket's own decides)
        let sub = "SELECT [substring(s FROM 1 FOR 2) FOR s IN l] AS v";
        assert_eq!(crate::parsed::read(sub), generic("SELECT array_transform((l), s -> (substring(s FROM 1 FOR 2))) AS v"));
        // (an array is an array: the hook leaves it to the dialect)
        for sql in ["SELECT [1, 2] AS a, [x, y][1] AS b", "SELECT [substring(s FROM 1 FOR 2), 'x'] AS a, [{'k': 1}, [2]] AS b, [] AS c"] {
            assert_eq!(parse(sql).0, generic(sql), "{sql}");
        }
    }

    /// The forms a statement hook reads from the statement's tokens (`dialect::spliced`) read as the trees generic reads the
    /// text their old text passes wrote, so the tree passes and the engine take them as before; each where it stands in a
    /// longer statement too, and two in one; a word that only looks like one is left to the parse.
    #[test]
    fn the_spliced_forms_read_as_their_text_pass_wrote() {
        for (sql, wrote) in [
            ("SELECT * FROM a ASOF JOIN b ON a.k = b.k AND a.t >= b.t", "SELECT * FROM a ASOF JOIN b MATCH_CONDITION (pondra_duckdb_asof) ON a.k = b.k AND a.t >= b.t"),
            ("SELECT * FROM a ASOF LEFT OUTER JOIN b USING (k, t)", "SELECT * FROM a ASOF JOIN b MATCH_CONDITION (pondra_duckdb_asof_left) USING (k, t)"),
            ("SELECT * FROM (SELECT * FROM a ASOF LEFT JOIN b ON a.t >= b.t) AS s", "SELECT * FROM (SELECT * FROM a ASOF JOIN b MATCH_CONDITION (pondra_duckdb_asof_left) ON a.t >= b.t) AS s"),
            ("SELECT * FROM t USING SAMPLE 10%", "SELECT * FROM t WHERE pondra_sample('10%')"),
            ("SELECT x FROM t USING SAMPLE 10 ROWS WHERE x > 1 ORDER BY x", "SELECT x FROM t WHERE pondra_sample('10 ROWS') AND x > 1 ORDER BY x"),
            ("SELECT * FROM (SELECT * FROM t USING SAMPLE reservoir(5 ROWS)) AS s", "SELECT * FROM (SELECT * FROM t WHERE pondra_sample('reservoir(5 ROWS)')) AS s"),
            ("SELECT * FROM t FOR NO KEY UPDATE", "SELECT * FROM t FOR UPDATE"),
            ("SELECT * FROM t WHERE id = 1 for key share nowait", "SELECT * FROM t WHERE id = 1 FOR SHARE NOWAIT"),
            ("FROM t WHERE x > 1", "SELECT * FROM t WHERE x > 1"),
            ("FROM t GROUP BY g HAVING count(*) > 1 ORDER BY g", "SELECT * FROM t GROUP BY g HAVING count(*) > 1 ORDER BY g"),
            ("SELECT * FROM (FROM t WHERE x > 1) AS s, (FROM u QUALIFY 1 = 1) AS v", "SELECT * FROM (SELECT * FROM t WHERE x > 1) AS s, (SELECT * FROM u QUALIFY 1 = 1) AS v"),
            ("CREATE VIEW v AS FROM t WHERE x > 1", "CREATE VIEW v AS SELECT * FROM t WHERE x > 1"),
            // (two forms, and a form beside another hook's: each read in turn)
            ("FROM a ASOF JOIN b ON a.t >= b.t WHERE a.x > 1", "SELECT * FROM a ASOF JOIN b MATCH_CONDITION (pondra_duckdb_asof) ON a.t >= b.t WHERE a.x > 1"),
            ("SELECT [x FOR x IN l] AS v FROM t USING SAMPLE 1% FOR KEY SHARE", "SELECT array_transform((l), x -> (x)) AS v FROM t WHERE pondra_sample('1%') FOR SHARE"),
            // (a form's words in a string, a quoted name or a comment are no form: only the tokens are read)
            ("SELECT 'USING SAMPLE 10%', \"asof\" /* FOR KEY SHARE */ FROM t FOR NO KEY UPDATE", "SELECT 'USING SAMPLE 10%', \"asof\" /* FOR KEY SHARE */ FROM t FOR UPDATE"),
            ("SELECT 'FROM t WHERE x' AS a, \"from\" FROM t -- FROM u WHERE y\nWHERE x > 1 FOR KEY SHARE", "SELECT 'FROM t WHERE x' AS a, \"from\" FROM t WHERE x > 1 FOR SHARE"),
        ] {
            assert_eq!(crate::parsed::read(sql), generic(wrote), "{sql}");
        }
        // (a statement after one: each its own, and the error stands in the text where it is)
        let two = crate::parsed::read("FROM t WHERE x > 1; SELECT * FROM u FOR NO KEY UPDATE").unwrap();
        assert_eq!(two, generic("SELECT * FROM t WHERE x > 1; SELECT * FROM u FOR UPDATE").unwrap());
        // (a statement read again is read to its `;`; one whose parse reads past its own `;`, a block, with the rest)
        let many = "SELECT 1 FROM t FOR KEY SHARE; ".repeat(50) + "SELECT 2";
        assert_eq!(crate::parsed::read(&many).unwrap().len(), 51);
        let block = "CREATE PROCEDURE p AS BEGIN SELECT x FROM t FOR KEY SHARE; SELECT 1; END";
        let written = generic(&block.replace("FOR KEY SHARE", "FOR SHARE"));
        assert!(written.is_ok(), "generic reads a block past its `;`: {written:?}");
        assert_eq!(crate::parsed::read(block), written, "{block}");
        let e = crate::parsed::read("SELECT * FROM t USING SAMPLE 10% WHERE x > ORDER BY 1").unwrap_err().to_string();
        assert!(e.contains("found: BY at Line: 1, Column: 50"), "{e}");
        // (FROM first that generic reads, a FROM inside a call, a table named sample after Postgres's USING: not the hooks')
        for sql in ["FROM t ORDER BY x", "SELECT trim(FROM ' a ')", "DELETE FROM t USING sample WHERE t.k = sample.k", "FROM t SELECT x WHERE x > 1"] {
            assert_eq!(parse(sql).1, Vec::<&str>::new(), "{sql}");
        }
    }

    /// MATCH_RECOGNIZE's forms sqlparser refuses read, from the statement's tokens (`pattern::spelled`), as the trees
    /// generic reads of forms it takes: FINAL and RUNNING as calls, WITHIN as the first DEFINE, and in the PATTERN an
    /// exclusion of more than a symbol or after another part, and PERMUTE of more than symbols; all at once beside the
    /// hook `hoist`. A form's words in a string or a comment are none, and an error stands where it is in the text.
    #[test]
    fn the_pattern_forms_read_as_forms_generic_reads() {
        for (sql, reads) in [
            (
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS y, RUNNING count(*) AS n PATTERN (a b+) DEFINE b AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES pondra_final(last(b.x)) AS y, pondra_running(count(*)) AS n PATTERN (a b+) DEFINE b AS true)",
            ),
            (
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a b+) WITHIN INTERVAL '1' HOUR DEFINE b AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a b+) DEFINE __mr_within AS INTERVAL '1' HOUR, b AS true)",
            ),
            ("SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a {- b -} c) DEFINE b AS true)", "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a ({- b -}) c) DEFINE b AS true)"),
            (
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a {- b c+ -}* d) DEFINE b AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a (({- b -}) ({- c -})+)* d) DEFINE b AS true)",
            ),
            (
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (PERMUTE(a | b, c)) DEFINE b AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (((a | b) (c) | (c) (a | b))) DEFINE b AS true)",
            ),
            (
                "SELECT * FROM (SELECT * FROM t) x MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS y PATTERN (a {- b -}) WITHIN INTERVAL '1' HOUR DEFINE b AS true) m",
                "SELECT * FROM (WITH __mr_input AS (SELECT * FROM t) SELECT * FROM __mr_input x MATCH_RECOGNIZE (ORDER BY ts MEASURES pondra_final(last(b.x)) AS y PATTERN (a ({- b -})) DEFINE __mr_within AS INTERVAL '1' HOUR, b AS true)) m",
            ),
            (
                "SELECT 'FINAL f(x)' AS s FROM t MATCH_RECOGNIZE (ORDER BY ts /* WITHIN x */ MEASURES FINAL f(x) AS y -- {- a b -}\n PATTERN (a {- b c -}) DEFINE b AS true)",
                "SELECT 'FINAL f(x)' AS s FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES pondra_final(f(x)) AS y PATTERN (a (({- b -}) ({- c -}))) DEFINE b AS true)",
            ),
        ] {
            assert_eq!(crate::parsed::read(sql), generic(reads), "{sql}");
        }
        // (an error in a statement read again stands in the text: here at the DEFINE's last `)`)
        let bad = "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS y PATTERN (a {- b c -}) DEFINE b AS )";
        let e = crate::parsed::read(bad).unwrap_err().to_string();
        assert!(e.contains(&format!("Line: 1, Column: {}", bad.len())), "{e}");
        // (forms generic reads are its own: a hook never meets them)
        for sql in [
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN ({- a -}+ b | PERMUTE(c, d)) DEFINE b AS true)",
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES last(b.x) AS final PATTERN (a b*?) DEFINE b AS true)",
        ] {
            assert!(generic(sql).is_ok(), "{sql}");
        }
    }

    /// The forms other bases spell their own way, read by the hook `friendly.spelled` (`friendly::respelled`) from the statement's
    /// tokens as the trees generic reads the text their old text passes wrote; two in one statement, beside SQL Server's TOP,
    /// and a word that only looks like one (in a string, a quoted name, a comment, a remainder) left as generic reads it.
    #[test]
    fn the_spelled_forms_read_as_their_text_pass_wrote() {
        for (sql, wrote) in [
            ("SELECT id FROM t ORDER BY id LIMIT 25%", "SELECT id FROM t ORDER BY id LIMIT pondra_limit_percent(25)"),
            ("SELECT id FROM t LIMIT 12.5 PERCENT OFFSET 2", "SELECT id FROM t LIMIT pondra_limit_percent(12.5) OFFSET 2"),
            ("SELECT * FROM (SELECT id FROM t LIMIT 10%) s", "SELECT * FROM (SELECT id FROM t LIMIT pondra_limit_percent(10)) s"),
            ("SELECT id FROM t LIMIT 10% OFFSET 1", "SELECT id FROM t LIMIT pondra_limit_percent(10) OFFSET 1"),
            ("SELECT id FROM t LIMIT 150%", "SELECT id FROM t LIMIT pondra_limit_percent(150)"), // (22003 at the tree pass, `limit_percent_of`)
            ("SELECT x FROM t TABLESAMPLE 10%", "SELECT x FROM t TABLESAMPLE 10 PERCENT"),
            ("SELECT x FROM t TABLESAMPLE BERNOULLI (10%)", "SELECT x FROM t TABLESAMPLE BERNOULLI (10 PERCENT)"),
            ("CREATE TABLE st (s STRUCT(a INTEGER, b VARCHAR(3)), n STRUCT(\"in\" STRUCT(c INT)))", "CREATE TABLE st (s STRUCT<a INTEGER, b VARCHAR(3)>, n STRUCT<\"in\" STRUCT<c INT>>)"),
            ("SELECT struct(a, b), CAST(x AS STRUCT(a INT)) FROM t", "SELECT struct(a, b), CAST(x AS STRUCT<a INT>) FROM t"),
            ("SELECT CAST(x AS STRUCT(key INTEGER, m mood, u UUID))", "SELECT CAST(x AS STRUCT<key INTEGER, m mood, u UUID>)"),
            // (a value that goes on, or begins, with a keyword is the function's, not a field's name: 12-05 audit L5)
            (
                "SELECT struct(a AS x), struct(x IS NULL), struct(CASE WHEN x > 1 THEN 1 END), struct(ts AT TIME ZONE 'UTC'), struct(NOT b), struct(y LIKE 'p%'), CAST(z AS STRUCT(a INT)) FROM t",
                "SELECT struct(a AS x), struct(x IS NULL), struct(CASE WHEN x > 1 THEN 1 END), struct(ts AT TIME ZONE 'UTC'), struct(NOT b), struct(y LIKE 'p%'), CAST(z AS STRUCT<a INT>) FROM t",
            ),
            ("WITH m AS MATERIALIZED (SELECT 1), n AS NOT MATERIALIZED (SELECT 2) SELECT 1", "WITH m AS (SELECT 1), n AS (SELECT 2) SELECT 1"),
            ("SELECT count(*) FILTER (k = 1), sum(x) FILTER (WHERE k = 2), filter(l, y -> y > 0) FROM t", "SELECT count(*) FILTER (WHERE k = 1), sum(x) FILTER (WHERE k = 2), filter(l, y -> y > 0) FROM t"),
            ("ALTER TABLE t SET TBLPROPERTIES (write.delete.mode = 'merge-on-read', 'a.b' = '1', c = 2)", "ALTER TABLE t SET TBLPROPERTIES ('write.delete.mode' = 'merge-on-read', 'a.b' = '1', c = 2)"),
            ("CREATE TABLE t (x INT) TBLPROPERTIES (write.format.default = 'parquet', k = 1)", "CREATE TABLE t (x INT) TBLPROPERTIES ('write.format.default' = 'parquet', k = 1)"),
            ("SELECT top.x FROM t AS top", "SELECT \"top\".x FROM t AS \"top\""),
            ("SELECT top FROM t", "SELECT \"top\" FROM t"),
            // (a column named `value` after CASE or NOT in a call: generic reads a named argument's VALUE there)
            ("SELECT sum(CASE value WHEN 3 THEN 1 ELSE 0 END), coalesce(NOT VALUE IS NULL, false) FROM range(0, 5)", "SELECT sum(CASE \"value\" WHEN 3 THEN 1 ELSE 0 END), coalesce(NOT \"value\" IS NULL, false) FROM range(0, 5)"),
            // (DuckDB's star before a pattern: COLUMNS over the names, NOT's through pondra_unlike; one that is no regular
            // expression is written as it is, for the tree pass to refuse, 2201B: `friendly::select_forms`)
            ("SELECT * LIKE 'i%' FROM t", "SELECT COLUMNS('^(?s:i.*)$') FROM t"),
            ("SELECT x, * NOT LIKE 'a.b%' FROM t", "SELECT x, COLUMNS(pondra_unlike('^(?s:a\\.b.*)$')) FROM t"),
            ("SELECT DISTINCT * NOT ILIKE 'A_' FROM t", "SELECT DISTINCT COLUMNS(pondra_unlike('(?i)^(?s:A.)$')) FROM t"),
            ("SELECT * SIMILAR TO '(id|k)' FROM t", "SELECT COLUMNS('(?:(id|k))') FROM t"),
            ("SELECT x, * NOT SIMILAR TO 'id' FROM t", "SELECT x, COLUMNS(pondra_unlike('(?:id)')) FROM t"),
            ("SELECT * SIMILAR TO '(' FROM t", "SELECT COLUMNS('(?:()') FROM t"),
            // (two forms in one, and SQL Server's TOP beside a name)
            ("SELECT count(*) FILTER (x > 1) AS n FROM t TABLESAMPLE 10% LIMIT 50%", "SELECT count(*) FILTER (WHERE x > 1) AS n FROM t TABLESAMPLE 10 PERCENT LIMIT pondra_limit_percent(50)"),
            ("SELECT DISTINCT TOP (2) top.x FROM t AS top TABLESAMPLE 10%", "SELECT DISTINCT TOP (2) \"top\".x FROM t AS \"top\" TABLESAMPLE 10 PERCENT"),
            // (a text's statements each read on their own: one generic reads as it stands is generic's, beside one it refuses;
            // a remainder in a TABLESAMPLE and an alias `filter (b)` beside a form are no form)
            ("SELECT id FROM t LIMIT 10%; SELECT 1", "SELECT id FROM t LIMIT pondra_limit_percent(10); SELECT 1"),
            ("SELECT x AS top FROM t; SELECT 1 FROM t LIMIT 25%", "SELECT x AS top FROM t; SELECT 1 FROM t LIMIT pondra_limit_percent(25)"),
            ("SELECT * FROM (SELECT 1 AS a) filter (b); SELECT 1 LIMIT 5%", "SELECT * FROM (SELECT 1 AS a) filter (b); SELECT 1 LIMIT pondra_limit_percent(5)"),
            ("SELECT * FROM (SELECT 1 AS a) filter (b) LIMIT 5%", "SELECT * FROM (SELECT 1 AS a) filter (b) LIMIT pondra_limit_percent(5)"),
            ("SELECT * FROM t TABLESAMPLE BERNOULLI (10 % 3) LIMIT 5%", "SELECT * FROM t TABLESAMPLE BERNOULLI (10 % 3) LIMIT pondra_limit_percent(5)"),
            // (a form's words in a string, a quoted name or a comment are no form)
            ("SELECT 'LIMIT 25%', \"struct\" /* STRUCT(a INT) */ FROM t LIMIT 25%", "SELECT 'LIMIT 25%', \"struct\" /* STRUCT(a INT) */ FROM t LIMIT pondra_limit_percent(25)"),
        ] {
            assert_eq!(crate::parsed::read(sql), generic(wrote), "{sql}");
        }
        // (what generic reads is generic's, no hook asked: a remainder, SQL Server's TOP, a function named struct, `top` where
        // generic reads it as a name)
        for sql in [
            "SELECT id FROM t LIMIT 25 % 7", "SELECT id FROM t LIMIT 10 % abs(-3)", "SELECT TOP 10 PERCENT x FROM t", "SELECT struct(x IS NULL) FROM t",
            "SELECT tblproperties.x FROM tblproperties", "SELECT TOP 3 top.x FROM t AS top", "SELECT x AS top FROM top JOIN u ON top.k = u.k WHERE top.y = 1",
            "SELECT * FROM (SELECT 1 AS a) filter (b)", "SELECT * FROM t TABLESAMPLE BERNOULLI (10 % 3)",
            "SELECT * ILIKE 'a%' FROM t", "SELECT x, * ILIKE 'a%' FROM t", "SELECT * FROM t WHERE y LIKE 'a%' AND z NOT ILIKE 'b'",
        ] {
            assert_eq!(parse(sql), (generic(sql), Vec::new()), "{sql}");
        }
        assert!(parse("ALTER TABLE t SET TBLPROPERTIES (a. b = 1)").0.is_err(), "a key with a space in it is no dotted key");
        assert!(parse("SELECT * LIKE 'a!%' ESCAPE '!' FROM t").0.is_err(), "a star's pattern with an ESCAPE is left for generic to refuse");
        // (an error stands in the text as sent: its BY at column 49, not 56 where the written `10 PERCENT` would put it)
        let e = crate::parsed::read("SELECT x FROM t TABLESAMPLE 10% WHERE x > ORDER BY 1").unwrap_err().to_string();
        assert!(e.contains("found: BY at Line: 1, Column: 49"), "{e}");
    }

    /// A bracket is read once (`friendly::comprehends`), so nested ones take time in proportion to the text, with or
    /// without a FOR in each: reading each one's first element twice doubled the time at each, 2^24 steps at 24.
    #[test]
    fn nested_brackets_are_read_once() {
        for depth in [20, 24] {
            let (open, plain) = ("[".repeat(depth), "]".repeat(depth));
            for sql in [
                format!("SELECT {open}1{plain} +"),
                format!("SELECT {open}1{}", ", 1 FOR x IN l]".repeat(depth)),
                format!("SELECT {open}1{}", " j FOR x IN l]".repeat(depth)),
            ] {
                let t = std::time::Instant::now();
                assert!(parse(&sql).0.is_err(), "{sql}");
                assert!(t.elapsed() < std::time::Duration::from_millis(500), "{depth} brackets: {:?} for {sql}", t.elapsed());
            }
        }
        let deep = format!("SELECT {}x * 2{} AS v", "[".repeat(16), " FOR x IN l]".repeat(16)); // (each one's body the next)
        assert!(parse(&deep).0.is_ok(), "{deep}");
    }

    /// When both refuse, the error is the one of the parse that read further: a missing `]` after a comprehension points
    /// past it, where generic stopped at its FOR. On a tie, generic's.
    #[test]
    fn the_error_is_the_one_that_read_further() {
        let e = crate::parsed::read("SELECT [x * 2 FOR x IN [1,2,3] AS v").unwrap_err().to_string();
        assert!(e.contains("Expected: ], found: AS at Line: 1, Column: 32"), "{e}");
        let e = crate::parsed::read("SELECT [x FOR (a, b) IN l] AS v").unwrap_err().to_string();
        assert!(e.contains("a list comprehension takes one name: [… FOR x IN list] at Line: 1, Column: 15"), "{e}");
        assert_eq!(crate::parsed::read("SELEC 1"), generic("SELEC 1"));
        assert_eq!(crate::parsed::read("SELECT 1 +"), generic("SELECT 1 +"));
    }

    /// The forms the front still writes in the text before the parse, each with its pass and the upstream proposal that
    /// would end it; and ALTER COLUMN's place, which a statement entry with two names reads by a walk (`write::placed`).
    /// (A form no hook place reaches is read by a statement hook from the statement's tokens: `dialect::spliced`.) A baseline that may only fall: when sqlparser reads one, its example
    /// parses, this fails, and the pass's part for it is deleted (for ALTER COLUMN's place, the entry is the tree's, with
    /// one name).
    #[test]
    fn the_text_forms_left_are_counted_and_still_refused() {
        const LEFT: &[(&str, &str, &str, &str)] = &[
            ("ALTER TABLE t ALTER COLUMN c FIRST | AFTER b", "write::placed", "ALTER TABLE t ALTER COLUMN c AFTER b", "MySQL's column place, which it reads for ADD and MODIFY, in ALTER COLUMN"),
        ];
        assert!(LEFT.len() <= 1, "the forms left may only fall: {}", LEFT.len());
        for (form, pass, example, upstream) in LEFT {
            assert!(generic(example).is_err(), "sqlparser reads {form} now ({upstream}): delete {pass}'s part for it");
            assert!(parse(example).0.is_err(), "no hook reads {form}: it is {pass}'s");
        }
    }
}

/// The forms generic's tokenizer reads otherwise, which only the text pass `friendly.text` (`friendly::text`) writes before
/// the parse: digit groups (generic reads `1_000` as `1 AS _000`), `0x`, `0o` and `0b` numbers (`0x1F` as MySQL's
/// `X'1F'`), `^` as Postgres's power (generic's XOR) and DuckDB's prefix alias `d: id`. A hook reads tokens, so these
/// stay one text pass until after 1.0, in the order they are read now (step 8, 12-09); a count that may only fall.
mod lexed {
    #[test]
    fn the_lexer_forms_are_one_counted_text_pass() {
        const LEXED: &[(&str, &str, &str)] = &[
            ("digit groups", "SELECT 1_000_000 AS n", "SELECT 1000000 AS n"),
            ("0x, 0o and 0b numbers", "SELECT 0x1F", "SELECT 31"),
            ("^ as a power", "SELECT 2 ^ 10 FROM t", "SELECT 2 ** 10 FROM t"),
            ("a prefix alias", "SELECT d: id * 2 FROM u", "SELECT id * 2 AS d FROM u"),
        ];
        assert!(LEXED.len() <= 4, "the lexer forms may only fall: {}", LEXED.len());
        for (form, sql, wrote) in LEXED {
            assert_eq!(crate::friendly::text(sql).unwrap(), *wrote, "{form}");
        }
        let text: Vec<_> = crate::passes::get().all().iter().filter(|p| matches!(p.run, crate::passes::Run::Text(_)) && p.name.starts_with("friendly.")).map(|p| p.name).collect();
        assert_eq!(text, ["friendly.text"], "friendly's one text pass");
    }
}

mod machine {
    /// The program's unit tests are a floor's (`registry::unit_tests`): with no machine installed, theirs is a test's
    /// fixed one, as base's own are.
    #[test]
    fn the_programs_unit_tests_are_a_floors() {
        assert!(crate::registry::unit_tests());
    }
}

mod env {
    use crate::env::*;
    use std::time::Duration;

    #[test]
    fn values() {
        std::env::set_var("PONDRA_DRAIN_GRACE_SECS", "-1");
        assert_eq!(secs("PONDRA_DRAIN_GRACE_SECS"), Duration::ZERO, "a negative time is the default");
        std::env::set_var("PONDRA_DRAIN_GRACE_SECS", " 0.25 ");
        assert_eq!(secs("PONDRA_DRAIN_GRACE_SECS"), Duration::from_millis(250));
        std::env::set_var("PONDRA_TEMP_MB", "lots");
        assert_eq!(value::<u64>("PONDRA_STREAM_MB") + value::<u64>("PONDRA_TEMP_MB"), 1 + 1024, "unset, or not a number: the table's");
        std::env::set_var("PONDRA_AI_MODEL", " m ");
        assert_eq!((text("PONDRA_AI_MODEL"), text("PONDRA_EMBED_MODEL")), (" m ".to_string(), "nomic-embed-text".to_string()), "as given");
        std::env::set_var("PONDRA_LEARN", "On");
        assert!(flag("PONDRA_LEARN"));
        std::env::set_var("PONDRA_LEARN", "off");
        assert!(!flag("PONDRA_LEARN") && is_set("PONDRA_LEARN"));
        std::env::set_var("PONDRA_DEBUG_PG", "");
        assert!(!is_set("PONDRA_DEBUG_PG"), "empty is unset");
    }
}


mod grouping {
    use crate::grouping::*;
    use std::borrow::Cow;

    /// A tree only the fallback dialect reads (FROM first) is regrouped as generic's is: `text` hands such text back as it
    /// was, so the front groups the tree it read (`front::expand`), in every form (11-10 audit H3).
    #[test]
    fn a_tree_the_fallback_read_is_regrouped() {
        let sql = "SELECT [x FOR x IN l] AS d, a IS DISTINCT FROM b OR c FROM t";
        assert!(crate::parsed::generic(sql).is_err() && matches!(text(sql), Cow::Borrowed(_)) && wanted(sql), "generic can't read it; the front's look can");
        let mut stmts = crate::parsed::read(sql).unwrap();
        assert!(regroup(&mut stmts));
        assert!(written(&stmts).contains("(a IS DISTINCT FROM b) OR c"), "{}", written(&stmts));
        let mut again = crate::parsed::read(&written(&stmts)).unwrap();
        assert!(!regroup(&mut again), "its print reads grouped");
        assert!(!wanted("SELECT DISTINCT * FROM t"));
    }
}


mod languages {
    use crate::languages::*;

    #[test]
    fn the_builds_languages() {
        let l = get();
        assert_eq!(l.named("pondra").map(|l| l.name), Some("pondra"));
        assert_eq!(l.named(" Spark ").map(|l| l.name), Some("spark"));
        assert_eq!(l.named("DATABRICKS").map(|l| l.name), Some("spark"));
        assert!(l.named("mysql").is_none() && l.named("generic").is_none());
        assert_eq!(l.listed(), "pondra (Pondra's SQL) or spark (Spark SQL)");
    }

    #[test]
    fn a_languages_query_in_a_from_is_pondras() {
        assert_eq!(inline("SELECT * FROM spark_sql('SELECT a FROM t ORDER BY b')").unwrap(), "SELECT a FROM t ORDER BY b"); // (its sort holds)
        // (and with a WITH before it, the frames and views its text reads: theirs first, then its own; a name both define keeps
        // the query in its FROM)
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('SELECT a FROM d ORDER BY a DESC')").unwrap(), "WITH d AS (SELECT 1 AS a) SELECT a FROM d ORDER BY a DESC");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH e AS (SELECT a FROM d) SELECT a FROM e ORDER BY a')").unwrap(),
            "WITH d AS (SELECT 1 AS a), e AS (SELECT a FROM d) SELECT a FROM e ORDER BY a");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH d AS (SELECT 2 AS a) SELECT a FROM d')").unwrap(),
            "WITH d AS (SELECT 1 AS a) SELECT * FROM (WITH d AS (SELECT 2 AS a) SELECT a FROM d) AS spark_sql");
        // (a WITH RECURSIVE on one side only is not merged: in one it would make a CTE that names its own table a self-reference)
        assert_eq!(inline("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM spark_sql('WITH x AS (SELECT 1 AS a) SELECT * FROM x')").unwrap(),
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM (WITH x AS (SELECT 1 AS a) SELECT * FROM x) AS spark_sql");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r')").unwrap(),
            "WITH d AS (SELECT 1 AS a) SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT spark_add(n, 1) AS \"n + 1\" FROM r WHERE n < 3) SELECT n FROM r) AS spark_sql");
        assert_eq!(inline("SELECT a FROM spark_sql('SELECT a FROM t') s WHERE a > 1").unwrap(), "SELECT a FROM (SELECT a FROM t) s WHERE a > 1");
        assert_eq!(inline("SELECT a FROM SPARK_SQL('SELECT \"x\" AS a')").unwrap(), "SELECT a FROM (SELECT 'x' AS a) AS spark_sql");
        assert_eq!(inline("SELECT 'spark_sql' AS a").unwrap(), "SELECT 'spark_sql' AS a");
        // (an expression in Spark SQL, where Pondra's statement has one: Spark's `/`, its double-quoted string, its alias dropped)
        assert_eq!(inline(r#"SELECT spark_expr('a / 2 AS h') AS h FROM t WHERE spark_expr('b = "x"')"#).unwrap(), "SELECT (spark_divide(a, 2)) AS h FROM t WHERE (b = 'x')");
        // (and in the session's time zone, its second string: `sparksql::statements_set`)
        assert_eq!(inline("SELECT spark_expr('year(ts)', 'PST') AS y FROM spark_sql('SELECT ts FROM t WHERE ts > TIMESTAMP ''2024-01-01''', 'PST') s").unwrap(),
                   "SELECT (spark_year(spark_wall(ts, 'PST'))) AS y FROM (SELECT ts FROM t WHERE spark_compared(ts, spark_timestamp('2024-01-01', 'PST'), 'PST') > spark_timestamp('2024-01-01', 'PST')) s");
        // (a column compared with a timestamp is read in the zone if it is text or a date: `spark_compared`, gone once planned)
        for (sql, said) in [
            ("SELECT * FROM spark_sql('INSERT INTO t SELECT 1')", "spark_sql takes a query (SELECT, WITH, VALUES)"),
            ("SELECT * FROM spark_sql('SELECT 1; SELECT 2')", "spark_sql takes one query, not 2"),
            ("SELECT * FROM spark_sql(1)", "spark_sql takes the query as a string: spark_sql('SELECT …')"),
            ("SELECT spark_expr(1)", "spark_expr takes the expression as a string"),
            ("SELECT spark_expr('a', 1)", "spark_expr takes the expression as a string"),
            ("SELECT spark_expr('a', 'UTC', 'EXCEPTION', 'c')", "Spark SQL takes its text, then the session's time zone and map key policy"),
            ("SELECT spark_expr('a', NULL, 'FIRST_WIN')", "the map key policy is EXCEPTION or LAST_WIN"),
            ("SELECT spark_expr('a FROM t')", "spark_expr takes one expression"),
            ("SELECT spark_expr('a, b')", "spark_expr takes one expression"),
        ] {
            assert!(inline(sql).is_err_and(|e| e.to_string().contains(said)), "{sql}");
        }
    }
}


mod parsed {
    use crate::parsed::*;
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::{Parser};

    /// A parse error says where it stood in the text as sent: where that text's own parse stops with the same words, a
    /// script's counted from its start; nowhere when the text as sent stops elsewhere, or parses.
    #[test]
    fn a_parse_error_says_where_it_stood_in_the_text_as_sent() {
        let failed = |sql: &str| anyhow::Error::from(datafusion::error::DataFusionError::SQL(Box::new(generic(sql).unwrap_err()), None));
        let at = |sent: &str, parsed: &str| crate::codes::at(&located(sent, failed(parsed)));
        assert_eq!(at("SELEC 1", "SELEC 1"), Some(1));
        assert_eq!(at("SELECT 1 FORM t", "SELECT 1 FORM t"), Some(15));
        assert_eq!(at("SELECT 1;\nSELECT 2 3", "SELECT 2 3"), Some(20), "a script's second statement: from the script's start");
        assert_eq!(at("SELECT (1", "SELECT (1"), Some(10), "the end");
        assert_eq!(at("SELECT 1", "SELEC 1"), None, "the text as sent parses: the spot is in another text");
        assert_eq!(at("SELECT (1", "SELEC 1"), None, "it stops elsewhere, in other words");
        assert_eq!(crate::codes::at(&located("SELECT 1", anyhow::anyhow!("no table t"))), None, "not the parser's");
        let twice = located("SELECT 1 FORM t", crate::codes::At::on(failed("SELEC 1"), 3));
        assert_eq!(crate::codes::at(&twice), Some(3), "a spot said already stays");
        assert_eq!(crate::codes::words(&located("SELEC 1", failed("SELEC 1"))), crate::codes::words(&failed("SELEC 1")), "in the same words");
    }

    /// A minus before a minus (`- -k`) is printed `-(-k)`, not `--k`, a comment to the line's end, by every tree a text
    /// parses to (the statements the core keeps as text: `write::tests::a_minus_before_a_minus_is_kept_as_it_means`).
    #[test]
    fn a_minus_before_a_minus_prints_as_it_means() {
        let one = |sql: &str| generic(sql).unwrap().remove(0);
        let q = one("SELECT - -k AS m, - - -1 AS n, 2 - -k AS o, -1 AS p, -k AS r FROM t");
        assert_eq!(q.to_string(), "SELECT -(-k) AS m, -(-(-1)) AS n, 2 - -k AS o, -1 AS p, -k AS r FROM t");
        assert!(reads_back(&q));
        assert_eq!(generic(&q.to_string()).unwrap(), [q.clone()], "the print parses to the tree");
        let plain = "SELECT -1 AS p, -k AS r, 2 - -k AS o FROM t WHERE x > -3";
        assert_eq!(generic(plain), Parser::parse_sql(&GenericDialect {}, plain), "no minus before a minus: sqlparser's own tree");
        // (sqlparser's own tree prints the comment: what the check holds a query to)
        let raw = Parser::parse_sql(&GenericDialect {}, "SELECT 1 AS id, - -k AS m FROM t").unwrap();
        assert!(raw[0].to_string().contains("--k") && !reads_back(&raw[0]), "{}", raw[0]);
        // (the fallback dialect's hooks: a list comprehension is read as array_transform)
        assert_eq!(read("SELECT [- -x FOR x IN [1, 2]] AS l").unwrap()[0].to_string(), "SELECT array_transform(([1, 2]), x -> (-(-x))) AS l");
    }
}


mod passes {
    use crate::passes::*;

    /// Every pass of this build is quiet where its trigger is not in the text: a refusal lets the text go, a text pass gives
    /// it back as it was, a look finds nothing. Over a corpus of the SQL this repository holds (its tests' strings, the
    /// harness's, the conformance files, the docs' examples, TPC-H, the answers recorded from Postgres), each pass on the
    /// text as the passes before it left it, as the front runs them.
    #[test]
    fn a_pass_whose_trigger_is_not_in_a_text_has_nothing_to_do_there() {
        let s = get();
        let quiet = |p: &Pass, sql: &str| match p.run {
            Run::Refuse(f) => f(sql).is_ok(),
            Run::Text(f) => f(sql).is_ok_and(|t| t == sql),
            Run::Wants(f) => !f(sql),
            Run::Parse(_) => true, // (a hook reads in the parse: `dialect::tests`)
        };
        let corpus = crate::passes::tests::corpus();
        assert!(corpus.len() > 5000, "the corpus is the repository's SQL: {} texts", corpus.len());
        let mut missed: Vec<String> = vec![];
        let ran = std::cell::Cell::new(0);
        for sql in &corpus {
            let look = |text: &str, phase: Phase, missed: &mut Vec<String>| {
                let fired = s.fired(text);
                for (_, p) in s.all().iter().enumerate().filter(|(i, p)| p.phase() == phase && !fired.has(*i)) {
                    ran.set(ran.get() + 1);
                    if !quiet(p, text) {
                        missed.push(format!("{}: {text}", p.name));
                    }
                }
            };
            look(sql, Phase::Refuse, &mut missed);
            let mut text = sql.clone();
            for (i, p) in s.all().iter().enumerate().filter(|(_, p)| p.phase() == Phase::Text) {
                match s.fired(&text).has(i) {
                    true => {
                        if let Run::Text(f) = p.run {
                            if let Ok(t) = f(&text) {
                                text = t.into_owned();
                            }
                        }
                    }
                    false if !quiet(p, &text) => missed.push(format!("{}: {text}", p.name)),
                    false => ran.set(ran.get() + 1),
                }
            }
            look(&text, Phase::Wants, &mut missed);
        }
        assert!(missed.is_empty(), "{} misses over {} texts (a trigger short of its look), the first: {:#?}", missed.len(), corpus.len(), &missed[..missed.len().min(20)]);
        assert!(ran.get() > corpus.len(), "the passes ran where their triggers were not");
    }

    /// This build's passes run in the order the front ran them when each was named in `front::expand`: the refusals, the
    /// text's rewrites, then the tree passes' looks. A new pass takes a place of its own (`Passes::add`).
    #[test]
    fn this_builds_passes_run_in_the_fronts_order() {
        let names = get().all().iter().map(|p| (p.phase(), p.name)).collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                (Phase::Refuse, "kept.refused"),
                (Phase::Refuse, "dialect_stmts.refused"),
                (Phase::Refuse, "dialect_stmts.skip_locked"),
                (Phase::Refuse, "pattern.refused"),
                (Phase::Refuse, "create.toast"),
                (Phase::Text, "friendly.text"),
                (Phase::Wants, "sparksql.calls"), // (a tree pass's look since step 8: `spark_sql('…')` inlined on the tree)
                (Phase::Wants, "sparksql.schemas"), // (a tree pass's look: Spark's `schema_of_xml` of a literal, folded to its own)
                (Phase::Wants, "sparksql.rules"), // (Spark's functions that are Pondra's SQL, `spark_count_if(…)` written out)
                (Phase::Wants, "sparksql.generators"), // (a tree pass's look: a select's generator, its columns by its source's type)
                (Phase::Wants, "friendly.forms"),
                (Phase::Wants, "friendly.marked"),
                (Phase::Wants, "friendly.aliases"),
                (Phase::Wants, "friendly.methods"), // (DuckDB's dot call, `y.upper()`)
                (Phase::Wants, "diff.diffs"), // (a tree pass since Trellis T1a: the parse reads a side that is a query)
                (Phase::Wants, "measures.asked"), // (`pondra.measures(…)`: its query in its place, S1-7c)
                (Phase::Wants, "agent_checks.joins"), // (an aggregate across a join, told of its fan-out: semantic S3-7)
                (Phase::Wants, "pattern.wanted"),
                (Phase::Wants, "pg_casts.names_a_type"),
                (Phase::Wants, "lateral.implicit"), // (DuckDB's LATERAL without the word: a FROM's subquery reading an earlier item)
                (Phase::Wants, "grouping.regroups"),
                (Phase::Parse, "friendly.from_first"),
                (Phase::Parse, "friendly.asof"),
                (Phase::Parse, "friendly.sample"),
                (Phase::Parse, "friendly.locks"),
                (Phase::Parse, "past_names.at"),
                (Phase::Parse, "pattern.hoist"),
                (Phase::Parse, "friendly.spelled"),
                (Phase::Parse, "pattern.spelled"),
                (Phase::Parse, "friendly.comprehension"),
                (Phase::Parse, "friendly.lambda"),
                (Phase::Parse, "friendly.pivot"),
                (Phase::Parse, "friendly.unpivot"),
                (Phase::Parse, "friendly.power"),
                (Phase::Parse, "about.inline"),
                (Phase::Parse, "measures.as_measure"),
                (Phase::Parse, "at.at"),
                (Phase::Parse, "at.current"),
                (Phase::Parse, "friendly.in_list"),
                (Phase::Parse, "friendly.glob"),
                (Phase::Parse, "friendly.xor"),
                (Phase::Parse, "friendly.exclude"),
            ]
        );
    }
}

