//! The base and catalog floors' tests that read the whole build's registry: the passes, languages, answer formats and settings that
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
                for s in read.unwrap().iter().filter(|s| matches!(s, Statement::Query(_))) {
                    assert!(crate::parsed::reads_back(s), "{name}: a view, a write or another node reads {sql} by its print, which generic must read as it means: {s}");
                }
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
            if names_a_column(sql) || crate::parsed::refuses(sql) {
                continue; // (which generic reads as an index; `FROM ONLY t`, which the front's parse leaves to the hook `friendly.only`)
            }
            let (theirs, used) = parse(sql);
            assert_eq!(theirs.as_ref(), Ok(&want), "the fallback reads otherwise: {sql}");
            assert!(used.is_empty(), "a hook read a text generic reads: {used:?} in {sql}");
            read += 1;
        }
        assert!(read > 4000, "the corpus's texts generic reads: {read}");
    }

    /// Whether a CREATE TABLE or an ALTER TABLE of `sql` has a column named as MySQL's INDEX or KEY, or renames a constraint,
    /// which the front's parse and the fallback read as Postgres does (`dialect::columns_named`): its own test holds what they read.
    fn names_a_column(sql: &str) -> bool {
        let one = regex::Regex::new(r#"(?i)[(,]\s*"(?:index|key|fulltext|spatial)"|\b(?:add|drop)\s+"(?:index|key|fulltext|spatial)""#).expect("a regex");
        let renames = |s: &Statement| matches!(s, Statement::AlterTable(a) if a.operations.iter().any(|o| matches!(o, datafusion::sql::sqlparser::ast::AlterTableOperation::RenameConstraint { .. })));
        let ddl = |s: &Statement| matches!(s, Statement::CreateTable(_) | Statement::AlterTable(_)) && (renames(s) || one.is_match(&crate::text::print(s)));
        Parser::parse_sql(&Generic, sql).is_ok_and(|stmts| stmts.iter().any(ddl))
    }

    /// The parses that need this build's hooks read a text to its end too (`parsed::whole`).
    #[test]
    fn a_text_goes_on_past_an_end_for_the_hooks() {
        let sql = "DELETE FROM t END WHERE id = 1";
        for read in [crate::parsed::read(sql), crate::dialect::parse(sql).0] {
            assert!(read.as_ref().is_err_and(|e| e.to_string().contains("end of statement, found: ")), "{read:?}");
        }
    }

    /// Does a parser's error stand at a comma of `sql`, or at the word right after one?
    fn found_at_a_comma(error: &str, sql: &str) -> bool {
        let place = regex::Regex::new(r"found: \S+ at Line: (\d+), Column: (\d+)$").expect("a regex").captures(error).map(|c| [1, 2].map(|i| c[i].parse::<usize>().expect("a place")));
        place.is_some_and(|[line, column]| {
            let lines: Vec<&str> = sql.split('\n').collect();
            let before: String = lines[..line - 1].iter().flat_map(|l| l.chars().chain(['\n'])).chain(lines[line - 1].chars().take(column - 1)).collect();
            before.trim_end().ends_with(',')
        }) || error.contains("found: , at")
    }

    /// The front's own parse (`Generic`: a literal read before its try as a type) reads every text of the repository's SQL
    /// (`passes::tests::corpus`) as GenericDialect does: the same statements, or the same error.
    #[test]
    fn the_fronts_generic_reads_every_text_as_generic_does() {
        let corpus = crate::passes::tests::corpus();
        // (an ALTER with a USING, which GenericDialect refuses at that word: `an_alters_using_is_kept_as_it_is`)
        let using = |want: &Result<Vec<Statement>, ParserError>, sql: &str| matches!(want, Err(ParserError::ParserError(e)) if e.contains("found: USING")) && sql.to_ascii_uppercase().contains("ALTER");
        // (`(s).*`, a STRUCT's fields, which GenericDialect refuses at the dot)
        let star = |want: &Result<Vec<Statement>, ParserError>, sql: &str| matches!(want, Err(ParserError::ParserError(e)) if e.contains("found: .")) && sql.contains(").*");
        // (`s.trim()` and `s.substr(1, 2)`, which GenericDialect refuses or reads as `substr` of a text and a place: `dot_call`)
        let dot = |sql: &str| [".trim", ".substr", ".ceil", ".floor", ".overlay"].iter().any(|f| crate::text::contains_ci(sql, f));
        // (a clause behind a select list with no FROM, and `SELECT 1 on` alone, where GenericDialect calls the item ON:
        // `dialect::names_an_item`, `is_select_item_alias`)
        let on = |read: &Result<Vec<Statement>, ParserError>, found: &[&str]| matches!(read, Err(ParserError::ParserError(e)) if found.iter().any(|f| e.to_ascii_uppercase().contains(&format!("FOUND: {f}"))));
        // (`CREATE TABLE a (LIKE b INCLUDING ALL)`: `like_table`)
        let like = |sql: &str| crate::text::contains_ci(sql, "CREATE ") && crate::text::contains_ci(sql, " TABLE ") && ["(LIKE ", ", LIKE "].iter().any(|l| crate::text::contains_ci(sql, l));
        // (a query's `WITH [NO] DATA`: `with_data`)
        let data = |want: &Result<Vec<Statement>, ParserError>, sql: &str| matches!(want, Err(ParserError::ParserError(e)) if ["NO", "DATA", "WITH"].iter().any(|w| e.contains(&format!("found: {w} ")))) && ["WITH DATA", "WITH NO DATA"].iter().any(|w| crate::text::contains_ci(sql, w));
        // (`CREATE TABLE t (a, b) AS query`, a list of names alone: `names_alone`)
        let named = |want: &Result<Vec<Statement>, ParserError>, sql: &str| matches!(want, Err(ParserError::ParserError(e)) if e.contains("a data type name, found: ")) && crate::text::contains_ci(sql, " AS ");
        // (`SELECT id, cluster FROM t`, where GenericDialect ends the list at the comma: `dialect::starts_an_item`)
        let past = |want: &Result<Vec<Statement>, ParserError>, sql: &str| matches!(want, Err(ParserError::ParserError(e)) if found_at_a_comma(e, sql));
        for sql in corpus.iter().filter(|sql| !names_a_column(sql)) {
            let (want, ours) = (generic(sql), Parser::parse_sql(&Generic, sql));
            if !using(&want, sql) && !star(&want, sql) && !past(&want, sql) && !dot(sql) && !on(&want, &["CONFLICT", "UPDATE", "W "]) && !on(&ours, &["ON "]) && !data(&want, sql) && !named(&want, sql) && !like(sql) {
                assert_eq!(ours, want, "Generic reads otherwise: {sql}");
            }
        }
        assert!(corpus.len() > 4000, "the corpus: {}", corpus.len());
    }

    /// An ALTER COLUMN … TYPE's USING, an expression of Pondra's SQL, is read by the front's own parse with no hook asked, and
    /// its text is read again, wherever it is asked for, as the same tree.
    #[test]
    fn an_alters_using_is_kept_as_it_is() {
        for sql in [
            "ALTER TABLE \"t\" ALTER COLUMN \"c\" TYPE bigint USING (\"c\"::bigint)",
            "ALTER TABLE t ALTER c SET DATA TYPE NUMERIC(10, 2) USING CAST((c) AS numeric(10, 2))",
            "ALTER TABLE t ALTER COLUMN type TYPE INT USING ((type))",
            "ALTER TABLE t ALTER COLUMN c TYPE TEXT USING upper(a || - -b)",
        ] {
            let kept = crate::parsed::generic(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(crate::parsed::once(sql).as_ref(), Ok(&kept), "{sql}");
            assert_eq!(parse(sql).1, Vec::<&str>::new(), "no hook: {sql}");
            assert!(kept[0].to_string().contains(" USING "), "{sql}: {}", kept[0]);
            assert!(crate::parsed::reads_back(&kept[0]), "its print reads as it: {sql}");
        }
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
            // (a lock clause before the page, as Postgres takes it too: at the end, in a subquery, over a schema's table, each of two)
            ("SELECT * FROM t ORDER BY id FOR UPDATE LIMIT 1", "SELECT * FROM t ORDER BY id LIMIT 1 FOR UPDATE"),
            ("DELETE FROM t WHERE id = (SELECT id FROM t ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING *", "DELETE FROM t WHERE id = (SELECT id FROM t ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING *"),
            ("INSERT INTO u SELECT id FROM t FOR UPDATE LIMIT 1 ON CONFLICT DO NOTHING RETURNING id", "INSERT INTO u SELECT id FROM t LIMIT 1 FOR UPDATE ON CONFLICT DO NOTHING RETURNING id"),
            ("SELECT * FROM t FOR NO KEY UPDATE OF t NOWAIT OFFSET 1 ROW FETCH FIRST ROW ONLY", "SELECT * FROM t OFFSET 1 ROW FETCH FIRST ROW ONLY FOR UPDATE OF t NOWAIT"),
            ("SELECT * FROM a JOIN b ON a.x = b.x FOR UPDATE OF a, b", "SELECT * FROM a JOIN b ON a.x = b.x FOR UPDATE OF a FOR UPDATE OF b"),
            ("SELECT * FROM a, b, c WHERE a.x = b.x FOR NO KEY UPDATE OF a, \"B\" SKIP LOCKED FOR SHARE OF c LIMIT 1", "SELECT * FROM a, b, c WHERE a.x = b.x LIMIT 1 FOR UPDATE OF a SKIP LOCKED FOR UPDATE OF \"B\" SKIP LOCKED FOR SHARE OF c"),
            ("SELECT * FROM t FOR SHARE NOWAIT FOR KEY SHARE LIMIT 2", "SELECT * FROM t LIMIT 2 FOR SHARE NOWAIT FOR SHARE"),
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
        for sql in ["FROM t ORDER BY x", "SELECT substring(s FROM 2) FROM t", "DELETE FROM t USING sample WHERE t.k = sample.k", "FROM t SELECT x WHERE x > 1"] {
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
            ("SELECT id FROM t LIMIT 150%", "SELECT id FROM t LIMIT pondra_limit_percent(150)"), // (22003 at the tree pass, `friendly::kept_share`)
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
            // (Postgres's INSERT … AS x: its conflict's and RETURNING's `x.` the table's name; the rows' own names as they are)
            ("INSERT INTO s.t AS x (id, x) SELECT y.id, 1 FROM y ON CONFLICT (id) DO UPDATE SET x = x.x + excluded.x WHERE X.x > 1 RETURNING x.*, id", "INSERT INTO s.t (id, x) SELECT y.id, 1 FROM y ON CONFLICT (id) DO UPDATE SET x = t.x + excluded.x WHERE t.x > 1 RETURNING t.*, id"),
            ("INSERT INTO \"T t\" AS x VALUES (1) RETURNING x.id", "INSERT INTO \"T t\" VALUES (1) RETURNING \"T t\".id"),
            ("INSERT INTO t AS x VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = (SELECT max(u.n) FROM u WHERE u.id = x.id)", "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = (SELECT max(u.n) FROM u WHERE u.id = t.id)"),
            ("INSERT INTO t AS x VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE x.id IN (SELECT id FROM t)", "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE t.id IN (SELECT id FROM t)"),
            ("INSERT INTO t AS x VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE EXISTS (SELECT 1 FROM t z WHERE z.n > x.n)", "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE EXISTS (SELECT 1 FROM t z WHERE z.n > t.n)"),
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
        // (an alias a subquery of the conflict's could mean otherwise, `excluded`, and none after AS, are left for generic to refuse)
        for sql in [
            "INSERT INTO t AS x VALUES (1) ON CONFLICT (id) DO UPDATE SET n = (SELECT max(x.n) FROM u AS x)", "INSERT INTO t AS x VALUES (1) ON CONFLICT (id) DO UPDATE SET n = (SELECT max(t.n) FROM t WHERE t.id = x.id)",
            "INSERT INTO t AS excluded VALUES (1) ON CONFLICT (id) DO UPDATE SET n = excluded.n", "INSERT INTO t AS SELECT 1", "INSERT INTO t x VALUES (1)", 
        ] {
            assert!(parse(sql).0.is_err(), "{sql}");
        }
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

    /// `x IN ((SELECT …), y)`, one inside another's first subquery: each is read once, not once for the query and again for
    /// the list, so the time grows with the text.
    #[test]
    fn a_lists_first_subquery_is_read_once() {
        let nested = |depth: usize| format!("SELECT 1 WHERE {}1{}", "1 IN ((SELECT 1 WHERE ".repeat(depth), " = 1), 2)".repeat(depth));
        assert!(parse(&nested(4)).0.is_ok());
        let t = std::time::Instant::now();
        let _ = parse(&nested(24)); // (past the depth a statement may have it is refused, as fast)
        assert!(t.elapsed() < std::time::Duration::from_millis(500), "{:?}", t.elapsed());
        // (what is one subquery stays one)
        for one in ["(SELECT 1)", "((SELECT 1))", "(SELECT 1) UNION (SELECT 2)", "(SELECT 1) ORDER BY 1 LIMIT 1"] {
            let with = format!("SELECT 1 IN ({one}), 1 IN ((SELECT 1), 2)");
            let text = parse(&with).0.unwrap()[0].to_string();
            assert!(text.contains(&format!("IN ({one})")) && text.contains("IN (coalesce((SELECT 1)), 2)"), "{text}");
        }
        // (and what generic reads as a list is left to it)
        for list in ["((SELECT 1) + 1) * 2, 3", "(1, 2), (3, 4)", "(1), (SELECT 2)"] {
            assert!(parse(&format!("SELECT 1 IN ({list})")).1.is_empty(), "{list}");
        }
    }

    /// The parentheses of an `ALTER … USING (c::type)` are taken off in time that doesn't grow with them, however many there are:
    /// past a few the statement is refused as it stands.
    #[test]
    fn a_usings_parentheses_are_taken_off_a_few_at_most() {
        let using = |n: usize| format!("ALTER TABLE t ALTER COLUMN c TYPE INT USING {}c::INT{}", "(".repeat(n), ")".repeat(n));
        assert!(parse(&using(20)).0.is_ok());
        let t = std::time::Instant::now();
        assert!(parse(&using(20_000)).0.is_err());
        assert!(t.elapsed() < std::time::Duration::from_secs(2), "{:?}", t.elapsed());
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
        assert!(l.named("mysql").is_none() && l.named("bigquery").is_none());
        assert_eq!(l.named("generic").map(|l| l.name), Some("pondra"), "Pondra's SQL's own names");
        assert_eq!(l.named("duckdb").map(|l| l.name), Some("pondra"));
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
        assert_eq!(crate::codes::of(&inline("SELECT * FROM spark_sql('SHOW TABLES')").unwrap_err()), "42601", "the statement's mistake, no fault of the node's");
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

    /// A minus before a minus (`- -k`) is printed with its space, not `--k`, a comment to the line's end, by every tree a text
    /// parses to (the statements the core keeps as text: `write::tests::a_minus_before_a_minus_is_kept_as_it_means`).
    #[test]
    fn a_minus_before_a_minus_prints_as_it_means() {
        let one = |sql: &str| generic(sql).unwrap().remove(0);
        let q = one("SELECT - -k AS m, - - -1 AS n, 2 - -k AS o, -1 AS p, -k AS r FROM t");
        assert_eq!(q.to_string(), "SELECT - -k AS m, - - -1 AS n, 2 - -k AS o, -1 AS p, -k AS r FROM t");
        assert!(reads_back(&q));
        assert_eq!(generic(&q.to_string()).unwrap(), [q.clone()], "the print parses to the tree");
        let plain = "SELECT -1 AS p, -k AS r, 2 - -k AS o FROM t WHERE x > -3";
        assert_eq!(generic(plain), Parser::parse_sql(&GenericDialect {}, plain), "no minus before a minus: sqlparser's own tree");
        // (the fallback dialect's hooks: a list comprehension is read as array_transform)
        assert_eq!(read("SELECT [- -x FOR x IN [1, 2]] AS l").unwrap()[0].to_string(), "SELECT array_transform(([1, 2]), x -> (- -x)) AS l");
    }
}


mod passes {
    use crate::passes::*;

    /// Every pass of this build is quiet where its trigger is not in the text: a refusal lets the text go, a text pass gives
    /// it back as it was, a look finds nothing. Over a corpus of the SQL this repository holds (its tests' strings, the
    /// harness's, the conformance files, the docs' examples, TPC-H, the answers recorded from Postgres), each pass on the
    /// text as the passes before it left it, as the front runs them. Each text is read in its shape too, at any size (a
    /// pass that reads no literal is triggered in it, and its look reads it: `Pass::literals`), as a checked node reads it.
    #[test]
    fn a_pass_whose_trigger_is_not_in_a_text_has_nothing_to_do_there() {
        let s = get();
        let quiet = |p: &Pass, sql: &str| match p.run {
            Run::Refuse(f) => f(sql).is_ok(),
            Run::Text(f) => f(sql).is_ok_and(|t| t == sql),
            Run::Wants(f) => {
                let shape = crate::text::shape_always(sql);
                !f(if p.literals { sql } else { shape.as_str() })
            }
            Run::Parse(_) => true, // (a hook reads in the parse: `dialect::tests`)
        };
        let fired = |sql: &str| s.fired_in(sql, &crate::text::shape_always(sql));
        let corpus = crate::passes::tests::corpus();
        assert!(corpus.len() > 5000, "the corpus is the repository's SQL: {} texts", corpus.len());
        let mut missed: Vec<String> = vec![];
        let ran = std::cell::Cell::new(0);
        for sql in &corpus {
            let [by_words, by_table] = s.fired_both(sql);
            assert_eq!(by_words, by_table, "a short text's triggers, read word by word and by the automaton's table: {sql}");
            let look = |text: &str, phase: Phase, missed: &mut Vec<String>| {
                let fired = fired(text);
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
                match fired(&text).has(i) {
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

    /// A pass that reads no literal (`Pass::literals` false) is not triggered by its words and marks inside a string, as
    /// long as a bulk INSERT's (`text::SHAPED`), nor by them all in one: a string's words are a value's, not the statement's.
    #[test]
    fn a_pass_that_reads_no_literal_is_not_triggered_inside_one() {
        let s = get();
        let shaped: Vec<(usize, &Pass)> = s.all().iter().enumerate().filter(|(_, p)| !p.literals).collect();
        assert!(shaped.len() >= 10, "the passes that read the shape: {}", shaped.len());
        let pieces = |p: &Pass| p.words.iter().map(|w| w.trim_start_matches('^').to_string()).chain(p.marks.iter().map(|m| m.join(" "))).collect::<Vec<_>>();
        let all: Vec<String> = shaped.iter().flat_map(|(_, p)| pieces(p)).collect();
        let long = |words: &[String]| {
            let inside = words.join(" ").replace('\'', "''");
            format!("INSERT INTO t VALUES (1, '{}', '{inside}')", "x ".repeat(crate::text::SHAPED))
        };
        crate::context::sync_scope(|| {
            for (i, p) in &shaped {
                let sql = long(&pieces(p));
                assert!(!crate::text::shape(&sql).is_itself(), "a long text with strings is shaped: {}", p.name);
                assert!(!s.fired(&sql).has(*i), "{} fired on its words inside a string", p.name);
            }
            let sql = long(&all);
            let fired = s.fired(&sql);
            assert!(shaped.iter().all(|(i, _)| !fired.has(*i)), "all their words in one string fire none of them");
            // (and the same words written as the statement's own fire each: after a comment, a `^word` fires anywhere)
            let plain = format!("-- the words\n{} ; SELECT 1", all.join(" "));
            let fired = s.fired_in(&plain, &crate::text::shape_always(&plain));
            assert!(shaped.iter().all(|(i, _)| fired.has(*i)), "outside a string they fire");
        });
    }

    /// An INSERT fires the hook that reads its alias only where it has one: a hook that fired has the text parsed once more,
    /// and a bulk INSERT's is megabytes.
    #[test]
    fn an_insert_fires_the_hook_of_its_alias_only_where_it_has_one() {
        let s = get();
        let hook = s.all().iter().position(|p| p.name == "friendly.spelled").expect("the hook");
        let rows = vec!["(1, 'x')"; 10_000].join(", ");
        for table in ["t", "s.t", "\"My t\"", "TABLE t"] {
            assert!(!s.fired(&format!("INSERT INTO {table} (id, v) VALUES {rows}")).has(hook), "{table}");
            assert!(s.fired(&format!("INSERT INTO {table} AS x (id, v) VALUES {rows} ON CONFLICT (id) DO UPDATE SET v = x.v")).has(hook), "{table}");
        }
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
                (Phase::Refuse, "pattern.refused"),
                (Phase::Refuse, "create.toast"),
                (Phase::Text, "whole_table.select"),
                (Phase::Text, "friendly.text"),
                (Phase::Wants, "brackets.names"), // (a look of the front's own: a name in brackets of its own, `(id)::text`)
                (Phase::Wants, "dotted_keys.quoted"), // (a look of the front's own: a key of a JSON column or a STRUCT's field read by a dot)
                (Phase::Wants, "collations.named"), // (a tree pass's look: COLLATE, taken, noticed or refused by its name)
                (Phase::Wants, "headings.made"), // (a tree pass's look: the columns of a table made of a query, named as they were written)
                (Phase::Wants, "folded.capitals"), // (a look of the front's own: capitals in a name the planner reads as written)
                (Phase::Wants, "sparksql.calls"), // (a tree pass's look since step 8: `spark_sql('…')` inlined on the tree)
                (Phase::Wants, "sparksql.schemas"), // (a tree pass's look: Spark's `schema_of_xml` of a literal, folded to its own)
                (Phase::Wants, "sparksql.rules"), // (Spark's functions that are Pondra's SQL, `spark_count_if(…)` written out)
                (Phase::Wants, "sparksql.generators"), // (a tree pass's look: a select's generator, its columns by its source's type)
                (Phase::Wants, "friendly.forms"),
                (Phase::Wants, "friendly.marked"),
                (Phase::Wants, "friendly.aliases"),
                (Phase::Wants, "meant.forms"),
                (Phase::Wants, "sort_names.forms"), // (an ORDER BY key that reads the FROM's column beside an alias of its name)
                (Phase::Wants, "friendly.methods"), // (DuckDB's dot call, `y.upper()`)
                (Phase::Wants, "diff.diffs"), // (a tree pass since Trellis T1a: the parse reads a side that is a query)
                (Phase::Wants, "twins.looks"), // (a tree pass's look: two schemas' tables of one name, or a column named with its schema)
                (Phase::Wants, "temp.schema"), // (a tree pass's look: `pg_temp.t`)
                (Phase::Wants, "measures.asked"), // (`pondra.measures(…)`: its query in its place, S1-7c)
                (Phase::Wants, "agent_checks.joins"), // (an aggregate across a join, told of its fan-out: semantic S3-7)
                (Phase::Wants, "pattern.wanted"),
                (Phase::Wants, "using.joins"), // (a join by its columns' names: the one column is written as the side's it is)
                (Phase::Wants, "pg_casts.placed"), // (a compared placeholder, while a value sent with it would be read written there)
                (Phase::Wants, "pg_casts.names_a_type"),
                (Phase::Wants, "lateral.implicit"), // (DuckDB's LATERAL without the word: a FROM's subquery reading an earlier item)
                (Phase::Wants, "grouping.regroups"),
                (Phase::Parse, "view_clauses.read"), // (first: the other hooks then read in a statement the parser takes)
                (Phase::Parse, "friendly.from_first"),
                (Phase::Parse, "friendly.asof"),
                (Phase::Parse, "friendly.sample"),
                (Phase::Parse, "friendly.locks"),
                (Phase::Parse, "past_names.at"),
                (Phase::Parse, "pattern.hoist"),
                (Phase::Parse, "friendly.spelled"),
                (Phase::Parse, "pattern.spelled"),
                (Phase::Parse, "friendly.only"),
                (Phase::Parse, "friendly.comprehension"),
                (Phase::Parse, "over.target"),
                (Phase::Parse, "friendly.lambda"),
                (Phase::Parse, "friendly.trim_from"),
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
                (Phase::Parse, "friendly.in_subquery"),
                (Phase::Parse, "friendly.between"),
                (Phase::Parse, "friendly.roots"),
                (Phase::Parse, "friendly.nulls"), // (`x ISNULL`, `x NOTNULL`)
                (Phase::Parse, "friendly.any_values"),
            ]
        );
    }
}


#[cfg(test)]
mod column_types {
    use crate::column_types::*;
    use datafusion::arrow::array::ArrayRef;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    /// The build's types: Postgres's held as text, each marked on a field and read back from it, its metadata kept.
    #[test]
    fn the_builds_types_mark_a_field_and_read_back() {
        for name in ["uuid", "json", "jsonb", "inet", "file"] {
            let t = named(name).unwrap_or_else(|| panic!("{name}: an entry"));
            let field = Field::new("c", (t.storage)(&[]), true).with_metadata([("x".to_string(), "y".to_string())].into());
            let marked = mark(field, t);
            assert_eq!(of(&marked).map(|t| t.name), Some(name));
            assert_eq!(marked.metadata().get("x").map(String::as_str), Some("y"), "{name}: its other metadata kept");
            assert_eq!(marked.metadata().get(EXTENSION).map(String::as_str), Some(t.extension), "{name}: its Arrow extension name");
        }
        assert_eq!(named("json").map(|t| t.extension), Some("arrow.json"));
        assert!(named("varchar(3)").is_none() && of(&Field::new("c", DataType::Utf8, true)).is_none());
        assert_eq!((stored("inet"), stored("uuid"), stored("varchar(3)")), (Some(DataType::FixedSizeBinary(inet::WIDTH as i32)), None, None));
    }

    /// A write's schema marks the columns whose storage isn't text, and text given for one is read as its type; any other
    /// column, or a value that isn't text, is the write's own cast's.
    #[test]
    fn text_written_into_a_typed_column_is_read_as_its_type() {
        use datafusion::arrow::array::{Array, AsArray, Int32Array, StringArray};
        let schema = Arc::new(Schema::new(vec![Field::new("ip", DataType::FixedSizeBinary(inet::WIDTH as i32), true), Field::new("u", DataType::Utf8, true)]));
        let held = |n: &str| match n { "ip" => Some("inet"), "u" => Some("uuid"), _ => None };
        let marked = parsing(schema.clone(), held);
        assert_eq!((of(marked.field(0)).map(|t| t.name), of(marked.field(1)).map(|t| t.name)), (Some("inet"), None));
        assert!(Arc::ptr_eq(&parsing(schema.clone(), |_| None), &schema), "none marked: the same schema");
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("10.0.0.1"), None]));
        let read = parsed(&text, marked.field(0)).expect("text for an inet").expect("an address");
        assert_eq!((read.data_type(), read.is_null(1)), (&DataType::FixedSizeBinary(inet::WIDTH as i32), true));
        assert_eq!(show_of(marked.field(0)).expect("inet shows")(&read).unwrap().as_string::<i32>().value(0), "10.0.0.1");
        assert!(parsed(&text, marked.field(1)).is_none() && parsed(&(Arc::new(Int32Array::from(vec![1])) as ArrayRef), marked.field(0)).is_none());
        let refused = parsed(&(Arc::new(StringArray::from(vec!["10.0.0.256"])) as ArrayRef), marked.field(0)).unwrap().unwrap_err();
        assert_eq!(crate::codes::of(&refused), "22P02");
    }
}

#[cfg(test)]
mod file_formats {
    use crate::file_formats::*;
    use datafusion::arrow::datatypes::{Schema};
    use std::sync::Arc;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ScalarValue;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};

    /// The engine's default is Parquet's entry, from the registry, and a file written through it reads back with its rows,
    /// its columns' ranges and sizes.
    #[test]
    fn parquet_is_the_default_and_its_file_keeps_ranges() {
        let f = default();
        assert_eq!((f.name(), f.ending()), ("parquet", "parquet"));
        assert!(named("parquet").is_some() && named("lance").is_none());
        assert_eq!(named("vortex").is_some(), cfg!(feature = "vortex"), "Vortex's entry: only in a build with its feature");
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![Some(3), None, Some(-2)])), Arc::new(StringArray::from(vec!["b", "a", "c"]))];
        let mut w = f.writer(schema.clone(), &[], &Indexed::default()).unwrap();
        w.write(&RecordBatch::try_new(schema.clone(), columns).unwrap()).unwrap();
        assert!(w.bytes() > 0);
        let done = w.finish().unwrap();
        assert_eq!(done.stats.range(&schema, "i"), Some((ScalarValue::Int64(Some(-2)), ScalarValue::Int64(Some(3)))));
        assert_eq!(done.stats.range(&schema, "s"), Some((ScalarValue::from("a"), ScalarValue::from("c"))));
        assert!(done.stats.sizes().contains_key("s") && !done.stats.sizes().contains_key("i"));
        let read = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(done.bytes)).unwrap().build().unwrap();
        assert_eq!(read.map(|b| b.unwrap().num_rows()).sum::<usize>(), 3);
    }
}

#[cfg(test)]
mod format {
    use crate::format::*;
    use crate::store::{Lake};
    use anyhow::Result;
    use crate::store::{json, table_key, TableMeta};

    /// What this process holds of a lake's format is the lake's own (invariant 301): a lake made here says so, and a
    /// folder's lake made before, opened beside it, doesn't, so a form alone moves the first on and leaves the second as a
    /// release before left it (11-07 audit L2). Under one static for the process, the second was taken for one made here.
    #[tokio::test]
    async fn a_lake_made_here_says_so_and_one_made_before_beside_it_doesnt() -> Result<()> {
        let dir = |n: &str| std::env::temp_dir().join(format!("pondra-made-{n}-{}", uuid::Uuid::new_v4()));
        let (before, here) = (dir("before"), dir("here"));
        let (b, h) = (before.to_str().expect("a path"), here.to_str().expect("a path"));
        let old = Lake::open(b, true, false, crate::node_state::NodeState::unhosted()).await?;
        old.cat.commit(vec![(KEY.into(), serde_json::to_vec(&Stamp { format: 5, by: "0.80.0".into() })?)], &[]).await?; // (as 0.80 left it)
        old.cat.close().await?;
        drop(old);
        let new = Lake::open(h, true, false, crate::node_state::NodeState::unhosted()).await?;
        let old = Lake::open(b, true, false, crate::node_state::NodeState::unhosted()).await?;
        assert!(made(&new) && !made(&old));
        // (a fixed-size list's size: kept in the lake made here before its format is committed, not in the other)
        assert_eq!((fixed(&new).await?, fixed(&old).await?), (true, false), "REAL[3] keeps its size in the lake made here at once");
        alone(&new).await?;
        alone(&old).await?;
        assert_eq!((of(&new.cat).await?.format, of(&old.cat).await?.format), (PACKED, 5), "the lake made here moves on, the other stays");
        for (lake, d) in [(new, here), (old, before)] {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(d);
        }
        Ok(())
    }

    /// A lake's commit streams count for its own format alone (invariant 301): a node of format 5 streaming one lake holds
    /// back that lake's raise (`raise`), not a lake beside it, and it counts no more once its stream ends. Under one static
    /// for the node, a follower of either lake held back both.
    #[tokio::test]
    async fn a_lakes_commit_streams_are_its_own() -> Result<()> {
        let dir = |n: &str| std::env::temp_dir().join(format!("pondra-streams-{n}-{}", uuid::Uuid::new_v4()));
        let (one, two) = (dir("one"), dir("two"));
        let a = Lake::open(one.to_str().expect("a path"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let b = Lake::open(two.to_str().expect("a path"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let (old, newer) = (Streamed::to(&a, 5), Streamed::to(&a, 7));
        assert_eq!((a.format.streamed(), b.format.streamed()), (Some(5), None), "a's streams are a's alone");
        drop(old);
        assert_eq!(a.format.streamed(), Some(7), "an ended stream counts no more");
        drop(newer);
        assert_eq!(a.format.streamed(), None);
        for (lake, d) in [(a, one), (b, two)] {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(d);
        }
        Ok(())
    }

    /// Format 6 is one small commit: a format-5 lake's entries stay in their shape and answer as before, and each becomes
    /// its list at its next write (`Catalog::write`), as does an entry made in format 5's shape after it.
    #[tokio::test]
    async fn format_6_turns_each_entry_into_its_list_at_its_next_write() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-lists-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit(vec![(KEY.into(), serde_json::to_vec(&Stamp { format: 5, by: "0.80.0".into() })?)], &[]).await?;
        let entry = |i: usize| {
            let mut t = TableMeta::with_columns((0..8).map(|c| (format!("c{c}"), if c % 2 == 0 { "Int64" } else { "Utf8" }.to_string())).collect());
            t.rename_column("c1", "renamed");
            t.drop_column("c2");
            t.set_not_null("c0", true);
            t.set_default("c3", Some(format!("'{i}'")));
            t.set_order(vec!["c7".into()]);
            t
        };
        // (one entry read as its list, from another lake: below format 6 it is written as format 5's fields too)
        let mut puts: Vec<_> = (0..300).map(|i| (table_key(&format!("t{i}")), json(&entry(i)))).collect();
        puts[299].1 = json(&entry(299).as_list());
        lake.cat.commit(puts, &[]).await?;
        let shapes = |raw: &std::collections::BTreeMap<String, bytes::Bytes>| raw.values().filter(|v| v.starts_with(br#"{"list":"#)).count();
        let at5 = lake.cat.scan_raw("t/", "t0").await?;
        assert!(at5.len() == 300 && at5.values().all(|v| v.starts_with(br#"{"columns":"#)), "below format 6, each as 0.80 wrote it");
        let mut t3: TableMeta = serde_json::from_slice(&at5[&table_key("t3")])?;
        t3.set_default("c5", Some("'y'".into())); // (a write of an entry read in format 5's shape, below format 6)
        lake.cat.commit(vec![(table_key("t3"), json(&t3))], &[]).await?;
        assert!(lake.cat.get_raw(&table_key("t3")).await?.is_some_and(|v| v.starts_with(br#"{"columns":"#)), "and written in it again");
        set(&lake, LISTS).await?;
        assert_eq!(of(&lake.cat).await?.format, LISTS);
        let raised = lake.cat.scan_raw("t/", "t0").await?;
        assert_eq!(shapes(&raised), 0, "the raise sets the format alone");
        let again = |k: &str| -> Result<TableMeta> { Ok(serde_json::from_slice(&raised[k])?) };
        let mut t7 = again(&table_key("t7"))?;
        t7.set_not_null("c4", true); // (a write of an entry read in format 5's shape, after the raise)
        lake.cat.commit(vec![(table_key("t7"), json(&t7)), (table_key("made"), json(&entry(0)))], &[]).await?;
        let after = lake.cat.scan_raw("t/", "t0").await?;
        assert_eq!(shapes(&after), 2, "the entry written, and the one made: each its list");
        assert!(after[&table_key("t7")].starts_with(br#"{"list":"#) && after[&table_key("made")].starts_with(br#"{"list":"#));
        for (k, v) in &after {
            let (t, was): (TableMeta, TableMeta) = match k.as_str() {
                "t/t7" => (serde_json::from_slice(v)?, t7.clone()),
                "t/t3" => (serde_json::from_slice(v)?, t3.clone()),
                _ => (serde_json::from_slice(v)?, entry(k[3..].parse().unwrap_or(0))),
            };
            assert_eq!((t.sql_columns(), t.column_list(), t.logical().list()), (was.sql_columns(), was.column_list(), was.logical().list()), "{k}: as before");
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}

#[cfg(test)]
mod log {
    use crate::log::*;
    use crate::store::*;
    use crate::log::Part;
    use anyhow::{Result};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use tokio::sync::{oneshot};
    use datafusion::arrow::array::{ArrayRef, Int64Array};

    /// The tests' clock: a commit runs at the time its test set with `at`.
    fn clock() -> u64 { NOW.with(|n| n.get()) }

    thread_local! {
        static NOW: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    fn at(ms: u64) { NOW.with(|n| n.set(ms)); }

    fn duplicate(o: &Outcome) -> bool { matches!(o, Outcome::Acks(a) if a.iter().any(|a| a.duplicate)) }

    async fn fresh() -> Result<(std::path::PathBuf, Arc<Lake>)> {
        let dir = std::env::temp_dir().join(format!("pondra-marks-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        Ok((dir, lake))
    }

    async fn done(lake: Arc<Lake>, dir: std::path::PathBuf) -> Result<()> {
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    async fn mark(lake: &Lake, producer: &str) -> Option<u64> { lake.cat.get::<u64>(&producer_key(producer)).await.expect("a read") }

    async fn expiry(lake: &Lake, due: u64, producer: &str) -> Option<u64> { lake.cat.get::<u64>(&expiry_key(due, producer)).await.expect("a read") }

    /// A sequencer on `lake`, started at `now` as a leader starts.
    struct Seq {
        lake: Arc<Lake>,
        next: u64,
        block: u64,
        producers: Producers,
        sequences: crate::sequencer::Held,
        held: Held,
        written: Written,
        ms: Arc<Mutex<Vec<f64>>>,
    }

    impl Seq {
        async fn start(lake: &Arc<Lake>, now: u64) -> Result<Seq> {
            at(now);
            let producers = Producers::start(lake, clock).await?;
            Ok(Seq { lake: lake.clone(), next: 1, block: 1, producers, sequences: Default::default(), held: Default::default(), written: Default::default(), ms: Default::default() })
        }

        /// One commit at `now`: each of `marks` is a producer's batch with no rows, at its seq.
        async fn send(&mut self, now: u64, marks: &[(&str, u64)]) -> Outcome { self.send_as(now, marks, false).await }

        /// `send`, from a door's producers (`Src::door`) when `door`, to table `t`.
        async fn send_as(&mut self, now: u64, marks: &[(&str, u64)], door: bool) -> Outcome {
            at(now);
            let parts = marks.iter().map(|(p, seq)| Part { table: "t".into(), off: 0, len: 0, rows: 0, src: Some(Src { producer: p.to_string(), seq: *seq, prev: None, door, for_table: None, by: None, keys: None }), placed: None, rules: None, held: None, parents: Default::default(), locked: None }).collect();
            let (reply, answer) = oneshot::channel();
            let slot = Arc::new(tokio::sync::Semaphore::new(1)).acquire_owned().await.expect("open");
            commit(&self.lake, &mut self.next, &mut self.block, &mut self.producers, &mut self.sequences, &self.held, &mut self.written, vec![(Flush { parts, ..Default::default() }, reply)], &self.ms, slot).await.expect("a commit");
            answer.await.expect("its answer")
        }

        /// One commit of `f`, at the clock as it is.
        async fn commit(&mut self, f: Flush) -> Outcome {
            let (reply, answer) = oneshot::channel();
            let slot = Arc::new(tokio::sync::Semaphore::new(1)).acquire_owned().await.expect("open");
            commit(&self.lake, &mut self.next, &mut self.block, &mut self.producers, &mut self.sequences, &self.held, &mut self.written, vec![(f, reply)], &self.ms, slot).await.expect("a commit");
            answer.await.expect("its answer")
        }

        /// One commit of `fs`, all in one batch (in order), at the clock as it is: their answers, in the same order.
        async fn commit_all(&mut self, fs: Vec<Flush>) -> Vec<Outcome> {
            let (mut batch, mut answers) = (vec![], vec![]);
            for f in fs {
                let (reply, answer) = oneshot::channel();
                batch.push((f, reply));
                answers.push(answer);
            }
            let slot = Arc::new(tokio::sync::Semaphore::new(1)).acquire_owned().await.expect("open");
            commit(&self.lake, &mut self.next, &mut self.block, &mut self.producers, &mut self.sequences, &self.held, &mut self.written, batch, &self.ms, slot).await.expect("a commit");
            let mut out = vec![];
            for answer in answers {
                out.push(answer.await.expect("its answer"));
            }
            out
        }

        /// The marks' upkeep at `now`, as the sequencer runs it between commits (`tend`), and the records it wrote.
        async fn tend(&mut self, now: u64) -> u64 {
            at(now);
            let before = self.lake.node.metrics.catalog_writes.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(durable) = tend(&self.lake, &mut self.producers).await.expect("an upkeep commit") {
                durable.await.expect("committed");
            }
            self.lake.node.metrics.catalog_writes.load(std::sync::atomic::Ordering::Relaxed) - before
        }
    }

    /// A table with a FOREIGN KEY checked on writes (`on` set), as an ALTER TABLE … ADD CONSTRAINT leaves it, whose rule is `id`.
    fn linked(id: &str) -> TableMeta {
        let mut m = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        m.constraints.push(crate::table_record::Constraint { name: "k".into(), kind: crate::table_record::Kind::ForeignKey, columns: vec!["a".into()], references: Some(("p".into(), vec!["id".into()])), full: false, index: false, enforced: false, on: Some(crate::table_record::OnViolation::Fail), id: id.into(), held: Default::default(), over: None });
        m
    }

    /// An append of one row of column `a` into `table`, from `producer`, checked against the rules of these ids (`Part::rules`).
    fn one_row(table: &str, producer: &str, ids: Option<Vec<String>>) -> Append {
        let rules = ids.map(|ids| crate::log::Against { ids, ..Default::default() });
        let batch = RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values([1])) as ArrayRef)]).unwrap();
        Append { table: table.into(), src: Src { producer: producer.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, batch, ack: oneshot::channel().0, placed: None, rules, also: vec![], followed: None }
    }

    #[test]
    fn commits_call_the_hooks_the_registry_has() {
        assert_eq!(hooks().iter().map(|h| h.name).collect::<Vec<_>>(), ["views"], "the engine adds the views' hook, and nothing else adds one yet");
        let twice = crate::registry::BuiltIn { name: "twice", requires: &[], register: |r| {
            let hooks = r.section_mut::<CommitHooks>();
            hooks.add(crate::log::hooks()[0]); // (the views', as the engine added it)
            hooks.add(crate::log::hooks()[0]);
        } };
        let built = std::panic::catch_unwind(|| crate::registry::Registry::build(&[&twice]));
        let why = built.err().and_then(|e| e.downcast_ref::<String>().cloned()).unwrap_or_default();
        assert!(why.contains("commit hooks section: views twice"), "{why}");
    }

    /// Two lakes in one process keep their forgets apart: a producer forgotten by one lake's view drop is not the other's.
    #[tokio::test]
    async fn a_forget_is_its_lakes_alone() -> Result<()> {
        let open = || async { crate::store::Lake::open(&format!("memory://forget-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await };
        let (a, b) = (open().await?, open().await?);
        forget_producers(&a, ["job:x".to_string()]);
        assert_eq!(a.log.forgotten.lock().unwrap().as_slice(), ["job:x"]);
        assert!(b.log.forgotten.lock().unwrap().is_empty());
        Ok(())
    }

    /// A RENAME's or a DROP's hold (`Sequencer::hold`) is answered once the flushes before it are committed, and makes no
    /// commit of its own when nothing else is in its batch: it made one, and dbt sends two RENAMEs and a DROP a model.
    #[tokio::test]
    async fn a_hold_alone_writes_no_commit() -> Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://hold-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        seq.number().await?;
        let (n, at) = (lake.cat.get::<u64>("n").await?, lake.cat.committed());
        drop(seq.hold(&["t".to_string()]).await?);
        assert_eq!((lake.cat.get::<u64>("n").await?, lake.cat.committed()), (n, at), "no commit");
        let before = seq.enqueue(Flush { reserve: 1, ..Default::default() }).await?.outcome();
        let mut before = std::pin::pin!(before);
        drop(seq.hold(&["t".to_string()]).await?);
        assert!(futures::poll!(before.as_mut()).is_ready(), "the flush before the hold is answered first");
        assert!(lake.cat.committed() > at, "and committed");
        Ok(())
    }

    /// Flushes of one table in one batch are numbered in the order they came, a small one before a big one too (its segment an
    /// object of its own): a key's newest row is the one with the highest number. The small ones shared a segment numbered after
    /// every big one, so the older row stayed. Those of other tables still share one.
    #[tokio::test]
    async fn a_batchs_flushes_of_a_table_are_numbered_as_they_came() -> Result<()> {
        let (dir, lake) = fresh().await?;
        for t in ["t", "u"] {
            lake.cat.commit(vec![(table_key(t), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        }
        let mut s = Seq::start(&lake, 0).await?;
        let small = async |table: &str, producer: &str| pack(&lake, &[one_row(table, producer, None)]).await;
        let big = async |table: &str, producer: &str| {
            let mut f = small(table, producer).await?;
            f.path = format!("log/{producer}.seg");
            lake.put(&f.path, std::mem::take(&mut f.data)).await?;
            anyhow::Ok(f)
        };
        let batch = vec![small("t", "1").await?, small("u", "2").await?, big("t", "3").await?, small("t", "4").await?, small("u", "5").await?, big("u", "6").await?];
        let n: Vec<u64> = s.commit_all(batch).await.iter().map(acked).collect();
        assert!(n[0] < n[2] && n[2] < n[3], "t's: {n:?}");
        assert!(n[1] < n[4] && n[4] < n[5], "u's: {n:?}");
        assert_eq!((n[0], n[3]), (n[1], n[4]), "small ones with no big one of theirs between share a segment");
        for (at, tables) in [(n[0], vec!["t", "u"]), (n[2], vec!["t"]), (n[3], vec!["t", "u"]), (n[5], vec!["u"])] {
            assert_eq!(segment(&lake, at).await?.parts.into_keys().collect::<Vec<_>>(), tables);
        }
        done(lake, dir).await
    }

    /// A flush of a commit that makes table `c` (`Flush::defined`) is what a later flush of the same commit checks its rows of `c`
    /// against: the catalog has no `c` until the commit writes it, so `log::commit` reads the made entry (its `made`, Part 0 of piece 4).
    /// Rows checked against rules `c` doesn't have are stale and not in; rows checked against the made rule are in. A table made in an
    /// earlier commit alone is read from the catalog as before.
    #[tokio::test]
    async fn a_flush_of_a_commit_checks_against_the_table_an_earlier_flush_of_it_made() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        let made = Flush { defined: vec![("c".into(), Arc::new(linked("k1")))], ..Default::default() };
        let stale = pack(&lake, &[one_row("c", "old", Some(vec![]))]).await?;
        let answers = s.commit_all(vec![made, stale]).await;
        assert!(matches!(&answers[1], Outcome::Acks(a) if a[0].stale && !a[0].gone), "checked against no rule of the table the flush before made: stale, not gone");
        assert_eq!(mark(&lake, "old").await, None, "the stale rows are not in");
        // (the same with the rule the made table has: in, in the same commit)
        let made = Flush { defined: vec![("d".into(), Arc::new(linked("k2")))], ..Default::default() };
        let fresh_rows = pack(&lake, &[one_row("d", "fresh", Some(vec!["k2".into()]))]).await?;
        let answers = s.commit_all(vec![made, fresh_rows]).await;
        assert!(matches!(&answers[1], Outcome::Acks(a) if !a[0].stale && !a[0].gone), "checked against the made table's rule: in");
        assert_eq!(mark(&lake, "fresh").await, Some(1), "in once");
        done(lake, dir).await
    }

    /// While a table's appends are paused (`Sequencer::pause`), a flush with rows for it waits in its place, and so does a later one
    /// for a table it writes: they go in as they came once the pause ends. One made under the lake's lock goes in at once, and so
    /// does one of other tables. (A hold sent them back, and each came again when its own wait was over: a later one first.)
    #[tokio::test]
    async fn paused_flushes_go_in_as_they_came() -> Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://pause-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        for t in ["t", "u", "x"] {
            lake.cat.commit(vec![(table_key(t), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        }
        let seq = Sequencer::start(lake.clone(), None).await?;
        let flush = async |tables: &[&str], producer: &str| pack(&lake, &tables.iter().map(|t| one_row(t, producer, None)).collect::<Vec<_>>()).await;
        let paused = (seq.pause(&["t".to_string()]).await?, seq.pause(&["t".to_string()]).await?);
        let mut waiting = vec![];
        for (tables, producer) in [(vec!["t"], "1"), (vec!["t", "u"], "2"), (vec!["u"], "3")] {
            waiting.push(Box::pin(seq.enqueue(flush(&tables, producer).await?).await?.outcome()));
            seq.submit(Flush::default()).await?; // (it was seen, and waits, before the next one comes)
        }
        let mine = acked(&seq.submit(Flush { checked: true, ..flush(&["t"], "4").await? }).await?);
        let other = acked(&seq.submit(flush(&["x"], "5").await?).await?);
        drop(paused.0);
        seq.submit(Flush::default()).await?;
        for w in &mut waiting {
            assert!(futures::poll!(w.as_mut()).is_pending(), "one pause is left");
        }
        drop(paused.1);
        let mut n = vec![mine, other];
        for w in waiting {
            n.push(acked(&w.await?));
        }
        assert!(n.is_sorted(), "{n:?}");
        assert!(other < n[2], "nothing of another table's waits: {n:?}");
        Ok(())
    }

    /// A flush landed alone (`Flush::alone`) is made under its own hold (`Sequencer::alone`), so it passes that hold, but it waits for
    /// a pause, as the flushes after it do. An ordinary flush waits for that hold as well as for a pause.
    #[tokio::test]
    async fn a_flush_landed_alone_passes_its_hold_and_waits_for_a_pause() -> Result<()> {
        let lake = Lake::open(&format!("memory://alone-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        for t in ["t", "u"] {
            lake.cat.commit(vec![(table_key(t), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        }
        let seq = Sequencer::start(lake.clone(), None).await?;
        let flush = async |table: &str, producer: &str| pack(&lake, &[one_row(table, producer, None)]).await;
        let alone = |f: Flush| Flush { alone: true, ..f };
        let (t, hold) = (["t".to_string()], seq.alone(&["t".to_string()]).await?);
        let first = acked(&seq.submit(alone(flush("t", "1").await?)).await?); // (it passes the hold: its own)
        let paused = seq.pause(&t).await?;
        let mut waiting = Box::pin(seq.enqueue(alone(flush("t", "2").await?)).await?.outcome());
        seq.submit(Flush::default()).await?; // (it was seen, and waits for the pause)
        assert!(futures::poll!(waiting.as_mut()).is_pending(), "a flush landed alone waits for a pause");
        let mut ordinary = Box::pin(seq.enqueue(flush("t", "3").await?).await?.outcome());
        seq.submit(Flush::default()).await?;
        assert!(futures::poll!(ordinary.as_mut()).is_pending(), "an ordinary flush waits for the pause and the hold");
        drop(paused);
        let second = acked(&waiting.await?);
        assert!(first < second, "the first went in before the second: {first} {second}");
        assert!(futures::poll!(ordinary.as_mut()).is_pending(), "the hold is left");
        drop(hold);
        seq.submit(Flush::default()).await?;
        let third = acked(&ordinary.await?);
        assert!(second < third, "the ordinary flush came after them: {second} {third}");
        Ok(())
    }

    /// A door's producer's sequence is the table's, as it was made (`mark_name`): another table, or one dropped and made
    /// again under the name, starts it over, where its batches were taken for the old table's retries and lost (12-01 GCP
    /// benchmark). A table made before keeps the lake's marks, by name alone (a batch sent again across an upgrade is the
    /// duplicate it was), and the node's own producers keep their names whatever the table.
    #[tokio::test]
    async fn a_doors_producer_starts_over_in_a_table_made_again() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let made = |marks: Option<&str>| {
            let mut m = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
            m.marks = marks.map(String::from);
            (table_key("t"), json(&m))
        };
        lake.cat.commit(vec![made(Some("one"))], &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        assert!(!duplicate(&s.send_as(1, &[("bench", 1), ("bench", 2)], true).await));
        assert!(duplicate(&s.send_as(2, &[("bench", 2)], true).await), "a retry");
        assert_eq!((mark(&lake, "@one/bench").await, mark(&lake, "bench").await), (Some(2), None));
        lake.cat.commit(vec![made(Some("two"))], &[]).await?; // (dropped and made again)
        assert!(!duplicate(&s.send_as(3, &[("bench", 1)], true).await), "the new table's first batch");
        assert!(duplicate(&s.send_as(4, &[("bench", 1)], true).await));
        assert_eq!(mark(&lake, "@two/bench").await, Some(1));
        lake.cat.commit(vec![made(None)], &[]).await?; // (a table made before 12-01)
        assert!(!duplicate(&s.send_as(5, &[("bench", 1)], true).await));
        assert!(duplicate(&s.send_as(6, &[("bench", 1)], true).await));
        assert_eq!(mark(&lake, "bench").await, Some(1), "the lake's, by its name");
        lake.cat.commit(vec![made(Some("three"))], &[]).await?;
        assert!(duplicate(&s.send(7, &[("bench", 1)]).await), "the node's own producer: its name, whatever the table");
        done(lake, dir).await
    }

    /// The segment `n` as the catalog has it, and the segment an `Outcome`'s first ack names.
    async fn segment(lake: &Lake, n: u64) -> Result<Segment> { Ok(lake.cat.get::<Segment>(&seg_key(n)).await?.expect("a segment")) }

    fn acked(o: &Outcome) -> u64 {
        match o {
            Outcome::Acks(a) => a[0].seg,
            _ => panic!("an ack"),
        }
    }

    /// W1 (`Src::by`, `Segment::authors`, `by` and `Filed::by`): a segment names who made each of its parts' rows, each
    /// author once, in the order first named; a part with no author, or no rows, names none; an inline segment's flushes
    /// share one list; an object segment has its own; a file commit names who made its files; and a segment where no one
    /// said keeps no field at all, as before.
    #[tokio::test]
    async fn a_segment_names_who_made_its_rows() -> Result<()> {
        let (dir, lake) = fresh().await?;
        for t in ["t", "u"] {
            lake.cat.commit(vec![(table_key(t), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        }
        let who = |user: &str, door: &str| By { user: user.into(), door: door.into(), statement: None };
        let (a, b, c) = (who("ann", "pg"), who("bo", "http"), who("cy", "flight"));
        let by = |table: &str, producer: &str, by: Option<&By>| {
            let mut x = one_row(table, producer, None);
            x.src.by = by.cloned();
            x
        };
        let mut s = Seq::start(&lake, 0).await?;

        // Two inline flushes, and an object flush with a file of its own, in one commit. The first inline flush has a
        // part with no rows from C: it must name no one (its place is not counted).
        let mut empty = by("t", "c", Some(&c));
        empty.batch = empty.batch.slice(0, 0);
        let inline_1 = pack(&lake, &[by("t", "p1", Some(&a)), by("t", "p2", None), empty]).await?;
        let inline_2 = pack(&lake, &[by("u", "p3", Some(&b))]).await?;
        let mut object = pack(&lake, &[by("t", "p4", Some(&a)), by("u", "p5", None)]).await?;
        object.path = "log/w1-test.seg".into();
        lake.put(&object.path, std::mem::take(&mut object.data)).await?;
        let outs = s.commit_all(vec![inline_1, inline_2, object]).await;
        let (inline, object) = (segment(&lake, acked(&outs[0])).await?, segment(&lake, acked(&outs[2])).await?);
        assert_eq!(acked(&outs[1]), acked(&outs[0]), "the two inline flushes share one segment");

        assert_eq!(inline.authors, [a.clone(), b.clone()], "each author once, in the order first named");
        assert_eq!(inline.by["t"], [Some(0), None], "t's parts: A, then none");
        assert_eq!(inline.by["u"], [Some(1)], "u's part: B");
        assert!(inline.author("t", 1).is_none());
        assert_eq!(inline.author("u", 0), Some(&b));
        assert_eq!(inline.author("t", 0), Some(&a));
        assert!(!inline.by.values().flatten().any(|at| *at == Some(2)), "C's zero-row part names no one");

        assert_eq!(object.authors, [a.clone()], "the object segment's own list");
        assert_eq!(object.by["t"], [Some(0)]);
        assert!(!object.by.contains_key("u"), "u's part with no author is left out");
        assert!(object.author("u", 0).is_none());
        for seg in [&inline, &object] {
            assert!(seg.by.iter().all(|(t, v)| v.len() == seg.parts[t].len()), "a table's places are as long as its parts");
        }

        // A segment where no part said: no field in its JSON (its bytes are as before).
        let plain = acked(&s.commit(pack(&lake, &[by("u", "p6", None)]).await?).await);
        let json_of = lake.cat.get::<serde_json::Value>(&seg_key(plain)).await?.expect("a segment");
        assert!(!json_of.as_object().expect("an object").keys().any(|k| k == "authors" || k == "by"));
        // A segment from before the fields: it parses, with them empty.
        let old: Segment = serde_json::from_str(r#"{"path":"","parts":{},"ts_ms":1}"#)?;
        assert!(old.authors.is_empty() && old.by.is_empty() && old.author("t", 0).is_none());

        // A file commit names who made its files, by its place in the segment's authors.
        let meta = (*lake.cat.meta(&table_key("t")).await?.expect("t's entry")).clone();
        let filing = Filing { table: "t".into(), meta, added: vec![DataFile { path: "x.parquet".into(), rows: 1, ..Default::default() }], removed: vec![], deleted: vec![], also: vec![], gone: vec![], by: Some(a.clone()) };
        // (a file commit has no parts, so no acks name its segment: its number is the sequencer's `next`, as it stands)
        let file_seg = s.next;
        assert!(matches!(s.commit(Flush { filed: vec![filing], ..Default::default() }).await, Outcome::Acks(a) if a.is_empty()));
        let files = segment(&lake, file_seg).await?;
        assert_eq!(files.authors, [a.clone()]);
        assert_eq!(files.files["t"].by, Some(0));
        assert_eq!(files.filed_by("t"), Some(&a));
        assert!(files.by.is_empty(), "no part said: no per-table list");
        done(lake, dir).await
    }

    /// Step 9 Q1: an append's derived rows (`Append::also`) are packed after every append's part, so part i is still append
    /// i (`send` takes a retried append out by its part's index); a flush whose first append is a duplicate goes back naming
    /// that index alone, and its derived rows leave the flush with it.
    #[tokio::test]
    async fn an_appends_derived_rows_follow_every_append_and_go_with_a_duplicate() -> Result<()> {
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(table_key("t"), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        let rows = |n: i64| RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        let counts = "pondra$expectations"; // (`views::EXPECTED`)
        let append = |p: &str, n: i64| Append { table: "t".into(), src: Src { producer: p.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, batch: rows(1), ack: oneshot::channel().0, placed: None, rules: None, also: vec![(counts.to_string(), rows(n))], followed: None };
        let f = pack(&lake, &[append("a", 1), append("b", 2)]).await?;
        let parts: Vec<(&str, bool, u64)> = f.parts.iter().map(|p| (p.table.as_str(), p.src.is_some(), p.rows)).collect();
        assert_eq!(parts, [("t", true, 1), ("t", true, 1), (counts, false, 1), (counts, false, 2)]);
        let mut s = Seq::start(&lake, 0).await?;
        assert!(matches!(s.commit(pack(&lake, &[append("a", 1)]).await?).await, Outcome::Acks(_)));
        match s.commit(pack(&lake, &[append("a", 1), append("b", 2)]).await?).await {
            Outcome::Retry(r) => assert_eq!(r.iter().map(|(i, a)| (*i, a.duplicate)).collect::<Vec<_>>(), [(0, true)]),
            _ => panic!("a flush with derived rows and a duplicate goes back to be packed again"),
        }
        assert!(matches!(s.commit(pack(&lake, &[append("b", 2)]).await?).await, Outcome::Acks(_)), "the rest, packed again");
        done(lake, dir).await
    }

    /// A `Src` with no `keys` is written as it was before the field: no `keys` in its JSON, and a text without one reads back as None.
    /// A look as of 7 not under a lock says `at` alone: `unlocked` is left out when it is false.
    #[test]
    fn src_without_keys_is_written_as_before() {
        use crate::log::Looked;
        let src = |keys: Option<Looked>| Src { producer: "a".into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys };
        let text = serde_json::to_string(&src(None)).unwrap();
        assert!(!text.contains("\"keys\""), "{text}");
        assert_eq!(serde_json::from_str::<Src>(&text).unwrap().keys, None);
        let looked = serde_json::to_string(&src(Some(Looked { at: 7, unlocked: false, alone: false, uniques: 0 }))).unwrap();
        assert!(looked.contains(r#""keys":{"at":7}"#), "{looked}");
    }

    /// A keyed write whose rows came after its keys were looked up (`Src::keys`) is met, not written: `Ack::met`, and its mark stays,
    /// so it is sent again with its keys looked up again. The same is so for a write met by a row of its own flush, and the other
    /// parts of that flush go in.
    #[tokio::test]
    async fn a_keyed_write_met_by_rows_after_its_look_is_not_written() -> Result<()> {
        use crate::log::Looked;
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(table_key("t"), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        let rows = |n: i64| RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        let append = |p: &str, keys: Option<Looked>| Append { table: "t".into(), src: Src { producer: p.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys }, batch: rows(1), ack: oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
        let looked = |at: u64, unlocked: bool| Some(Looked { at, unlocked, alone: false, uniques: 0 });
        let met = |o: &Outcome| match o {
            Outcome::Acks(a) => a.iter().map(|a| a.met).collect::<Vec<_>>(),
            _ => panic!("acks, not a retry or a refusal"),
        };
        let mut s = Seq::start(&lake, 0).await?;
        // (the first commit is number 1: a row no key lock held, after `at` 0)
        assert_eq!(met(&s.commit(pack(&lake, &[append("a", None)]).await?).await), [false]);
        assert_eq!(s.next - 1, 1, "the commit a wrote");
        // (looked up as of 0, an unlocked write meets the row of commit 1; its mark does not move)
        assert_eq!(met(&s.commit(pack(&lake, &[append("b", looked(0, true))]).await?).await), [true], "met by a row after its look");
        assert_eq!(met(&s.commit(pack(&lake, &[append("b", looked(0, true))]).await?).await), [true], "still met: its mark stayed at 0");
        assert_eq!(met(&s.commit(pack(&lake, &[append("b", looked(1, true))]).await?).await), [false], "looked up as of 1, it goes in");
        // (a met part goes beside its flush's others: the others go in)
        assert_eq!(met(&s.commit(pack(&lake, &[append("c", looked(1, true)), append("d", None)]).await?).await), [true, false], "a met part goes beside its flush's others");
        // (met by a row of its own flush: the look is as of now, so only the row before it in the flush can meet it)
        let now = s.next - 1;
        assert_eq!(met(&s.commit(pack(&lake, &[append("e", None), append("f", looked(now, true))]).await?).await), [false, true], "met by the row of the flush before it");
        // (so does a row whose sender names no producer, which nothing else is asked of)
        let now = s.next - 1;
        assert_eq!(met(&s.commit(pack(&lake, &[append("", None), append("g", looked(now, true))]).await?).await), [false, true], "met by a nameless row of its flush");
        done(lake, dir).await
    }

    /// A locked keyed write (`Looked::unlocked` false: under its key locks) is met only by unlocked rows after its look: the locks
    /// order the rest.
    #[tokio::test]
    async fn a_locked_keyed_write_is_met_only_by_an_unlocked_row() -> Result<()> {
        use crate::log::Looked;
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(table_key("t"), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        let rows = |n: i64| RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        let append = |p: &str, keys: Option<Looked>| Append { table: "t".into(), src: Src { producer: p.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys }, batch: rows(1), ack: oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
        let met = |o: &Outcome| match o {
            Outcome::Acks(a) => a[0].met,
            _ => panic!("acks, not a retry or a refusal"),
        };
        let locked = |at: u64| Some(Looked { at, unlocked: false, alone: false, uniques: 0 });
        let mut s = Seq::start(&lake, 0).await?;
        assert!(!met(&s.commit(pack(&lake, &[append("a", None)]).await?).await));
        assert!(!met(&s.commit(pack(&lake, &[append("b", locked(0))]).await?).await), "a row under a lock after its look doesn't meet a lock");
        assert!(!met(&s.commit(pack(&lake, &[append("c", locked(0))]).await?).await), "nor a second one");
        // (an unlocked row looked up as of now is written; a locked write looked up as of 0 then meets it, and no other row of a lock)
        let now = s.next - 1;
        assert!(!met(&s.commit(pack(&lake, &[append("u", Some(Looked { at: now, unlocked: true, alone: false, uniques: 0 }))]).await?).await), "unlocked, looked up as of now: in");
        assert!(met(&s.commit(pack(&lake, &[append("d", locked(0))]).await?).await), "met by the unlocked row");
        done(lake, dir).await
    }

    /// Rows changed under row locks go in only while their leader has those locks (`Landing::orders`, invariant 675): not where their lease ran
    /// out on the way, nor where a leader before this one gave them. Such rows are met, and their mark stays: worked out again, they go in.
    #[tokio::test]
    async fn rows_whose_locks_ran_out_on_their_way_are_not_written() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let meta = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        lake.cat.commit(vec![(table_key("t"), json(&meta))], &[]).await?;
        let against = || Some(crate::log::Against { locked: Some("A".into()), ..meta.against() });
        let rows = || RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap();
        let append = || Append { table: "t".into(), src: Src { producer: "sql:a".into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, batch: rows(), ack: oneshot::channel().0, placed: None, rules: against(), also: vec![], followed: None };
        let packed = || async { pack(&lake, &[append()]).await };
        let said = |o: &Outcome| match o {
            Outcome::Acks(a) => (a[0].met, a[0].duplicate),
            _ => panic!("acks, not a retry or a refusal"),
        };
        let mut s = Seq::start(&lake, 0).await?;
        assert_eq!(said(&s.commit(packed().await?).await), (true, false), "no lock of this leader's");
        let row = crate::locks::resources("t", &[vec!["7".into()]]);
        crate::locks::take(&lake.node, &lake, "A", &row, None, None).await?;
        assert_eq!(said(&s.commit(packed().await?).await), (true, false), "nor one it holds that isn't appending to the table");
        crate::locks::take(&lake.node, &lake, "A", &row, None, Some("t")).await?;
        assert_eq!(said(&s.commit(packed().await?).await), (false, false), "under its locks, by the same mark: in");
        crate::locks::release(&lake, "A");
        assert_eq!(said(&s.commit(packed().await?).await), (false, true), "sent again, its locks gone with its answer: in already");
        done(lake, dir).await
    }

    /// Rows of a table with an enforced UNIQUE go in from a node only where the change says that it gives the UNIQUEs the table has
    /// now no value (`Looked::uniques`): not where it says nothing, nor of the UNIQUEs it had before.
    #[tokio::test]
    async fn a_change_that_gives_no_unique_a_value_goes_in_from_its_node() -> Result<()> {
        use crate::log::Looked;
        let (dir, lake) = fresh().await?;
        let unique = |columns: &[&str]| crate::constraints::Constraint { name: "u".into(), kind: crate::constraints::Kind::Unique, columns: columns.iter().map(|c| c.to_string()).collect(), references: None, enforced: true, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None };
        let with = |columns: &[&[&str]]| {
            let mut m = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Int64".into())]);
            m.constraints = columns.iter().map(|c| unique(c)).collect();
            m
        };
        let (one, both) = (with(&[&["a"]]), with(&[&["a"], &["b"]]));
        assert_eq!(with(&[]).uniques(), 0);
        assert!(one.uniques() != 0 && one.uniques() != both.uniques() && both.uniques() != with(&[&["a", "b"]]).uniques());
        let rows = RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef), ("b", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])?;
        let append = |p: &str, uniques: u64| Append { table: "t".into(), src: Src { producer: p.into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: Some(Looked { at: 1, unlocked: false, alone: false, uniques }) }, batch: rows.clone(), ack: oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
        lake.cat.commit(vec![(table_key("t"), json(&one))], &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let mut refused = vec![];
        for (p, uniques) in [("a", one.uniques()), ("b", 0), ("c", both.uniques())] {
            match s.commit(pack(&lake, &[append(p, uniques)]).await?).await {
                Outcome::Acks(a) => refused.push(a[0].refused),
                _ => panic!("acks, not a retry or a refusal"),
            }
        }
        assert_eq!(refused, [false, true, true]);
        done(lake, dir).await
    }

    /// A part checked against rules the table has no longer is refused as stale and not committed; a node from before the
    /// field (`None`), the leader's checked flush, and another table's part in the same flush all commit.
    #[tokio::test]
    async fn a_part_checked_against_other_rules_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(table_key("t"), json(&linked("k1")))], &[]).await?;
        lake.cat.commit(vec![(table_key("u"), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        assert!(matches!(s.commit(pack(&lake, &[one_row("t", "fresh", Some(vec!["k1".into()]))]).await?).await, Outcome::Acks(a) if !a[0].stale), "checked against the table's rules: committed");
        assert_eq!(mark(&lake, "fresh").await, Some(1));
        match s.commit(pack(&lake, &[one_row("t", "old", Some(vec![])), one_row("u", "other", Some(vec![]))]).await?).await {
            Outcome::Acks(a) => assert_eq!(a.iter().map(|a| (a.stale, a.duplicate)).collect::<Vec<_>>(), [(true, false), (false, false)]),
            _ => panic!("a flush with a stale part is answered per part"),
        }
        assert_eq!(mark(&lake, "old").await, None, "the stale rows are not committed");
        assert_eq!(mark(&lake, "other").await, Some(1), "another table's part in the same flush commits");
        assert!(matches!(s.commit(pack(&lake, &[one_row("t", "before", None)]).await?).await, Outcome::Acks(a) if !a[0].stale), "None: a node from before the field, not checked");
        assert_eq!(mark(&lake, "before").await, Some(1));
        let mut f = pack(&lake, &[one_row("t", "leader", Some(vec![]))]).await?;
        f.checked = true;
        assert!(matches!(s.commit(f).await, Outcome::Acks(a) if !a[0].stale), "a leader's checked flush is not checked again here");
        assert_eq!(mark(&lake, "leader").await, Some(1));
        // (a column that gives each row a value came while the rows were on their way: they would read NULL in it for good, 535)
        let mut filled = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        filled.filled = Some("c1".into());
        lake.cat.commit(vec![(table_key("f"), json(&filled))], &[]).await?;
        assert!(matches!(s.commit(pack(&lake, &[one_row("f", "without", Some(vec![]))]).await?).await, Outcome::Acks(a) if a[0].stale), "shaped before the column came");
        assert!(matches!(s.commit(pack(&lake, &[one_row("f", "with", Some(vec!["c1".into()]))]).await?).await, Outcome::Acks(a) if !a[0].stale), "shaped with it");
        // (an enforced FOREIGN KEY that came to name `k` since the rows were worked out: they are sent again, as a new column's are)
        let mut kept = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        kept.kept_for = Some("fk1".into());
        lake.cat.commit(vec![(table_key("k"), json(&kept))], &[]).await?;
        assert!(matches!(s.commit(pack(&lake, &[one_row("k", "without", Some(vec![]))]).await?).await, Outcome::Acks(a) if a[0].stale), "shaped before the key came");
        assert!(matches!(s.commit(pack(&lake, &[one_row("k", "with", Some(vec!["fk1".into()]))]).await?).await, Outcome::Acks(a) if !a[0].stale), "shaped with it");
        let mut derived = one_row("t", "derived", Some(vec![]));
        derived.also = vec![("pondra$expectations".into(), RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values([2])) as ArrayRef)]).unwrap())]; // (a view's rows: `views::EXPECTED`)
        // (step 0 sends a flush whose derived part no view owes back to be packed again, before step 2 looks at the rows: so
        // the derived rows never commit without their append, whichever step refuses them)
        assert!(matches!(s.commit(pack(&lake, &[derived]).await?).await, Outcome::Retry(_)), "a flush with a derived part and a stale append goes back to be packed again");
        assert_eq!(mark(&lake, "derived").await, None);
        done(lake, dir).await
    }

    /// Rows checked before a CHECK or a NOT NULL came, went or changed are refused as stale too, though neither has an id
    /// (`Part::held`, invariant 553): a node that hadn't seen the ALTER put a row that breaks it beside one that says it holds.
    /// Rows that say nothing of it (a node from before) are taken, as they were.
    #[tokio::test]
    async fn a_part_checked_before_a_check_or_a_not_null_came_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let plain = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
        let with = |f: fn(&mut TableMeta)| {
            let mut m = plain.clone();
            f(&mut m);
            m
        };
        // (a VARCHAR(n) column's length counts in what a row is held to, and a NOT NULL `a` never hashes as a VARCHAR `a`)
        let kinds = [
            plain.clone(),
            with(|m| m.checks.push(("c".into(), "a > 0".into()))),
            with(|m| m.checks.push(("c".into(), "a > 1".into()))),
            with(|m| m.set_not_null("a", true)),
            with(|m| m.hold_column("a", Some("varchar(3)".into()))),
            with(|m| m.hold_column("a", Some("varchar(2)".into()))),
        ];
        assert_eq!(plain.held_to(), 0, "no CHECK, NOT NULL or length: held to nothing");
        assert!(kinds[4].held_to() != kinds[3].held_to() && kinds[4].held_to() != kinds[5].held_to(), "a length is told apart");
        let mut s = Seq::start(&lake, 0).await?;
        for (i, now) in kinds.iter().enumerate() {
            lake.cat.commit(vec![(table_key("t"), json(now))], &[]).await?;
            for (j, then) in kinds.iter().enumerate() {
                let mut a = one_row("t", &format!("p{i}-{j}"), None);
                a.rules = Some(then.against());
                assert!(matches!(s.commit(pack(&lake, &[a]).await?).await, Outcome::Acks(a) if a[0].stale == (i != j)), "checked by {j}, into {i}");
            }
            let mut f = pack(&lake, &[one_row("t", &format!("old{i}"), Some(vec![]))]).await?;
            f.parts[0].held = None;
            assert!(matches!(s.commit(f).await, Outcome::Acks(a) if !a[0].stale), "a node from before says nothing of them");
        }
        done(lake, dir).await
    }

    /// Audit 12-09 M3: rows made for one table (`Src::for_table`, its `TableMeta::marks`) go into no other that took its name
    /// since (`Ack::gone`, not committed, its producer's mark stays); the table they were made for takes them, and so does
    /// whichever table has the name when they name none (a node from before).
    #[tokio::test]
    async fn rows_made_for_a_table_go_into_no_other_under_its_name() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let made = |marks: &str| {
            let mut m = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
            m.marks = Some(marks.into());
            (table_key("t"), json(&m))
        };
        lake.cat.commit(vec![made("one")], &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let batch = |src: Src| {
            let mut a = one_row("t", "task:x", None);
            a.src = src;
            a
        };
        let src = |seq: u64, prev: Option<u64>, for_table: Option<&str>| Src { producer: "task:x".into(), seq, prev, door: false, for_table: for_table.map(String::from), by: None, keys: None };
        assert!(matches!(s.commit(pack(&lake, &[batch(src(1, None, Some("one")))]).await?).await, Outcome::Acks(a) if !a[0].gone), "made for t's table: committed");
        assert_eq!(mark(&lake, "task:x").await, Some(1));
        lake.cat.commit(vec![made("two")], &[]).await?; // (a new table under the name: the old one was renamed away)
        match s.commit(pack(&lake, &[batch(src(2, Some(1), Some("one")))]).await?).await {
            Outcome::Acks(a) => assert!(a[0].gone, "made for the table renamed away: not taken into the new one"),
            _ => panic!("a flush whose part is gone is answered per part"),
        }
        assert_eq!(mark(&lake, "task:x").await, Some(1), "its mark does not move");
        assert!(matches!(s.commit(pack(&lake, &[batch(src(2, Some(1), Some("two")))]).await?).await, Outcome::Acks(a) if !a[0].gone), "made for the new table: committed");
        assert_eq!(mark(&lake, "task:x").await, Some(2));
        assert!(matches!(s.commit(pack(&lake, &[batch(src(3, Some(2), None))]).await?).await, Outcome::Acks(a) if !a[0].gone), "no table named: whichever has the name");
        assert_eq!(mark(&lake, "task:x").await, Some(3));
        done(lake, dir).await
    }

    /// A part for a table GROUP BY views joined after the node packed it (it was not `looked_up` then), or for a keyed table views
    /// kept from each change followed meanwhile (`taken_back`: an INSERT's, a loader's or a change's rows alike), is stale in an
    /// unchecked flush and not committed; the same rows in the leader's checked flush commit.
    #[tokio::test]
    async fn a_part_packed_before_a_table_was_joined_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        for (t, flag) in [("j", (|m: &mut TableMeta| m.looked_up = true) as fn(&mut TableMeta)), ("k", |m| m.taken_back = true)] {
            let mut flagged = TableMeta::with_columns(vec![("a".into(), "Int64".into())]);
            flag(&mut flagged);
            lake.cat.commit(vec![(table_key(t), json(&flagged))], &[]).await?;
        }
        let mut s = Seq::start(&lake, 0).await?;
        for t in ["j", "k"] {
            let early = format!("early-{t}");
            match s.commit(pack(&lake, &[one_row(t, &early, None)]).await?).await {
                Outcome::Acks(a) => assert_eq!(a.iter().map(|a| a.stale).collect::<Vec<_>>(), [true], "{t}"),
                _ => panic!("a flush with a stale part is answered per part"),
            }
            assert_eq!(mark(&lake, &early).await, None, "{t}: the rows packed before the flag are not committed");
            let mut f = pack(&lake, &[one_row(t, &early, None)]).await?;
            f.checked = true;
            assert!(matches!(s.commit(f).await, Outcome::Acks(a) if !a[0].stale), "{t}: the leader's checked flush commits");
            assert_eq!(mark(&lake, &early).await, Some(1));
        }
        done(lake, dir).await
    }

    /// Tables `t` and `p` of one column `a`, as a CREATE TABLE leaves them.
    async fn two_tables(lake: &Lake) -> Result<()> {
        for t in ["t", "p"] {
            lake.cat.commit(vec![(table_key(t), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        }
        Ok(())
    }

    /// A row of `t` from `producer` at `seq`, read as of `parents` (`Part::parents`): what a node's enforced keys say.
    fn child(producer: &str, seq: u64, parents: &[(&str, u64)]) -> Append {
        let parents = parents.iter().map(|(t, at)| (t.to_string(), *at)).collect();
        Append { src: Src { producer: producer.into(), seq, prev: None, door: false, for_table: None, by: None, keys: None }, rules: Some(Against { parents, ..Default::default() }), ..one_row("t", producer, None) }
    }

    /// A checked flush of one row of `p` that lets go of `p`'s keys (`Flush::lets_go`): a new producer each call.
    async fn lets_go(lake: &Lake, producer: &str) -> Result<Flush> {
        Ok(Flush { checked: true, lets_go: vec!["p".into()], ..pack(lake, &[one_row("p", producer, None)]).await? })
    }

    /// A part whose parent `p` let a key go since its rows read it (as of `at`) is stale; the same rows read later are in, and
    /// one already in is a duplicate, whatever `p` let go since.
    #[tokio::test]
    async fn a_part_whose_parent_let_a_key_go_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        assert!(matches!(s.commit(pack(&lake, &[child("c0", 1, &[("p", 0)])]).await?).await, Outcome::Acks(a) if !a[0].stale), "nothing let go: in");
        let n = acked(&s.commit(lets_go(&lake, "x1").await?).await);
        assert!(matches!(s.commit(pack(&lake, &[child("c1", 1, &[("p", n - 1)])]).await?).await, Outcome::Acks(a) if a[0].stale), "read before the key went: stale");
        assert_eq!(mark(&lake, "c1").await, None, "its mark is not taken");
        assert!(matches!(s.commit(pack(&lake, &[child("c1", 1, &[("p", n)])]).await?).await, Outcome::Acks(a) if !a[0].stale), "read after it: in");
        assert_eq!(mark(&lake, "c1").await, Some(1));
        let before = s.next - 1;
        let answers = s.commit_all(vec![pack(&lake, &[child("c2", 1, &[("p", before)])]).await?, lets_go(&lake, "x2").await?]).await;
        assert!(matches!(&answers[0], Outcome::Acks(a) if !a[0].stale), "before the flush that lets go, in one commit: in");
        let before = s.next - 1;
        let answers = s.commit_all(vec![lets_go(&lake, "x3").await?, pack(&lake, &[child("c3", 1, &[("p", before)])]).await?]).await;
        assert!(matches!(&answers[1], Outcome::Acks(a) if a[0].stale), "after the flush that lets go, in one commit: stale");
        let two = pack(&lake, &[child("c4", 1, &[("p", n - 1)]), child("c5", 1, &[])]).await?;
        assert!(matches!(s.commit(two).await, Outcome::Acks(a) if a[0].stale && !a[1].stale), "two parts, one lost: that one alone is stale");
        assert_eq!(mark(&lake, "c5").await, Some(1), "the other is in");
        assert!(matches!(s.commit(pack(&lake, &[child("", 1, &[("p", n - 1)])]).await?).await, Outcome::Acks(a) if a[0].stale), "no producer's name: stale too");
        done(lake, dir).await
    }

    /// A part already in is a duplicate, not stale, whatever its parent let go since.
    #[tokio::test]
    async fn a_part_already_in_is_a_duplicate_whatever_its_parent_let_go() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let before = s.next - 1;
        assert!(matches!(s.commit(pack(&lake, &[child("d1", 1, &[("p", before)])]).await?).await, Outcome::Acks(a) if !a[0].stale && !a[0].duplicate));
        s.commit(lets_go(&lake, "x1").await?).await;
        let answer = s.commit(pack(&lake, &[child("d1", 1, &[("p", before)])]).await?).await;
        assert!(matches!(&answer, Outcome::Acks(a) if a[0].duplicate && !a[0].stale), "duplicate, not stale");
        done(lake, dir).await
    }

    /// A leader's own checked flush goes back, when its parent let a key go since it read it; one that lets go itself and
    /// carries a child read before it is in, since a flush doesn't send itself back.
    #[tokio::test]
    async fn a_leaders_own_flush_goes_back_when_a_parent_let_a_key_go() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let before = s.next - 1;
        s.commit(lets_go(&lake, "x1").await?).await;
        let mut f = pack(&lake, &[child("e1", 1, &[("p", before)])]).await?;
        f.checked = true;
        let answer = s.commit(f).await;
        assert!(matches!(&answer, Outcome::Acks(a) if a[0].stale), "lost: stale");
        assert_eq!(mark(&lake, "e1").await, None, "no mark");
        let before = s.next - 1;
        let mut g = pack(&lake, &[child("e3", 1, &[("p", before)])]).await?;
        g.checked = true;
        g.lets_go = vec!["p".into()];
        assert!(matches!(s.commit(g).await, Outcome::Acks(a) if !a[0].stale), "lets go and carries a child read before it: in");
        done(lake, dir).await
    }

    /// A part that looked under a table's old name is stale: what its new name lets go is not known to it. Again, read after
    /// the rename, it is in.
    #[tokio::test]
    async fn a_part_that_looked_under_a_parents_old_name_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        tables_renamed(&lake, [("p".into(), "q".into())]);
        let before = s.next - 1;
        assert!(matches!(s.commit(pack(&lake, &[child("r1", 1, &[("p", before)])]).await?).await, Outcome::Acks(a) if a[0].stale), "under the old name: stale");
        let after = s.next - 1;
        assert!(matches!(s.commit(pack(&lake, &[child("r2", 1, &[("p", after)])]).await?).await, Outcome::Acks(a) if !a[0].stale), "again, at the new number: in");
        done(lake, dir).await
    }

    /// A part that read a table before a key named it is stale: the leader may hold a read from before the key let its rows go.
    #[tokio::test]
    async fn a_part_that_read_a_table_before_a_key_named_it_is_stale() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let_go(&lake, &["p".into()]);
        let before = s.next - 1;
        assert!(matches!(s.commit(pack(&lake, &[child("r1", 1, &[("p", before)])]).await?).await, Outcome::Acks(a) if a[0].stale), "read before the key: stale");
        let after = s.next - 1;
        assert!(matches!(s.commit(pack(&lake, &[child("r2", 1, &[("p", after)])]).await?).await, Outcome::Acks(a) if !a[0].stale), "read after it: in");
        done(lake, dir).await
    }

    /// A part read before this leader's first commit is stale: what the leader holds from before may have let a key go.
    #[tokio::test]
    async fn a_part_read_before_this_leaders_first_commit_goes_back() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        lake.cat.commit(vec![("n".into(), json(&50u64))], &[]).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        let answer = seq.submit(pack(&lake, &[child("f1", 1, &[("p", 48)])]).await?).await?;
        assert!(matches!(&answer, Outcome::Acks(a) if a[0].stale), "read at 48, before 50: stale");
        let answer = seq.submit(pack(&lake, &[child("f2", 1, &[("p", 49)])]).await?).await?;
        assert!(matches!(&answer, Outcome::Acks(a) if !a[0].stale), "read at 49: in");
        done(lake, dir).await
    }

    /// A flush that looked in a child for rows that name a key it takes away (`Flush::children`) goes back when the child took a
    /// row or a file since it looked: a loading door's row, or a checked one of the child (which `Flush::read` doesn't see).
    #[tokio::test]
    async fn a_flush_that_looked_in_a_child_goes_back_when_it_took_rows_since() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        let mut s = Seq::start(&lake, 0).await?;
        let mut f = pack(&lake, &[one_row("p", "p1", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), s.next - 1)].into();
        assert!(matches!(s.commit(f).await, Outcome::Acks(a) if !a[0].behind), "t took nothing since it looked: in");
        assert_eq!(mark(&lake, "p1").await, Some(1));
        let at = s.next - 1;
        let mut door = pack(&lake, &[one_row("t", "door", None)]).await?;
        door.checked = false;
        s.commit(door).await;
        let mut f = pack(&lake, &[one_row("p", "p2", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), at)].into();
        assert!(matches!(s.commit(f).await, Outcome::Acks(a) if a[0].behind), "a loading door's row of t since: behind");
        assert_eq!(mark(&lake, "p2").await, None);
        let at = s.next - 1;
        let mut t_row = pack(&lake, &[one_row("t", "t-checked", None)]).await?;
        t_row.checked = true;
        s.commit(t_row).await;
        let mut f = pack(&lake, &[one_row("p", "p3", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), at)].into();
        assert!(matches!(s.commit(f).await, Outcome::Acks(a) if a[0].behind), "a checked row of t since: behind, as children says");
        let mut f = pack(&lake, &[one_row("p", "p4", None)]).await?;
        f.checked = true;
        f.read = [("t".to_string(), at)].into();
        assert!(matches!(s.commit(f).await, Outcome::Acks(a) if !a[0].behind), "the same read of t: in, a checked row is not in its read");
        // (in one batch: a child's row before the look, then after it)
        let at = s.next - 1;
        let mut t_row = pack(&lake, &[one_row("t", "t-batch", None)]).await?;
        t_row.checked = true;
        let mut f = pack(&lake, &[one_row("p", "p5", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), at)].into();
        let outs = s.commit_all(vec![t_row, f]).await;
        assert!(matches!(&outs[1], Outcome::Acks(a) if a[0].behind), "a row of t before it in the batch: behind");
        let now = s.next - 1;
        let mut f = pack(&lake, &[one_row("p", "p6", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), now)].into();
        let mut t_row = pack(&lake, &[one_row("t", "t-after", None)]).await?;
        t_row.checked = true;
        let outs = s.commit_all(vec![f, t_row]).await;
        assert!(matches!(&outs[0], Outcome::Acks(a) if !a[0].behind), "read at the new number, before the row: in");
        done(lake, dir).await
    }

    /// A flush whose children look is read at the number the sequencer started from: a number below its first commit's, less
    /// one, is behind (`Flush::children`'s check is `Flush::read`'s); the one at it is in.
    #[tokio::test]
    async fn a_look_in_a_child_before_this_leaders_first_commit_goes_back() -> Result<()> {
        let (dir, lake) = fresh().await?;
        two_tables(&lake).await?;
        lake.cat.commit(vec![("n".into(), json(&50u64))], &[]).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        let mut f = pack(&lake, &[one_row("p", "f1", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), 48)].into();
        assert!(matches!(&seq.submit(f).await?, Outcome::Acks(a) if a[0].behind), "read at 48, before 50: behind");
        let mut f = pack(&lake, &[one_row("p", "f2", None)]).await?;
        f.checked = true;
        f.children = [("t".to_string(), 49)].into();
        assert!(matches!(&seq.submit(f).await?, Outcome::Acks(a) if !a[0].behind), "read at 49: in");
        done(lake, dir).await
    }

    /// A mark goes at its window's end (its commit plus `kept_ms`), and only then: its key is what says when.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mark_goes_once_its_window_is_up() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        assert!(!duplicate(&s.send(0, &[("sql:auto-py-a-1", 1)]).await));
        assert_eq!(expiry(&lake, retry_ms(), "sql:auto-py-a-1").await, Some(1), "its expiry key, due its window from its commit");
        s.tend(retry_ms() - 1).await;
        assert_eq!(mark(&lake, "sql:auto-py-a-1").await, Some(1), "not due yet");
        s.send(retry_ms(), &[("kafka:k", 2)]).await;
        assert_eq!(mark(&lake, "sql:auto-py-a-1").await, Some(1), "due, but a commit takes only its own marks");
        s.tend(retry_ms()).await;
        assert_eq!(mark(&lake, "sql:auto-py-a-1").await, None, "due: gone, in the upkeep's commit");
        assert_eq!(expiry(&lake, retry_ms(), "sql:auto-py-a-1").await, None, "and its key with it");
        assert!(!duplicate(&s.send(retry_ms() + 1, &[("sql:auto-py-a-1", 1)]).await), "past its window a resend is taken as new");
        done(lake, dir).await
    }

    /// A Kafka producer's numbers go round at 2^31 (`Src::stands`): its batches go on being taken, each once, across the
    /// round and past it, and a client's own producer, whose numbers don't go round, is read as it says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kafka_producers_numbers_go_round_and_its_batches_still_land_once() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        const ROUND: u64 = 1 << 31;
        let batch = |producer: &str, prev: Option<u64>, seq: u64| {
            let src = Src { producer: producer.into(), seq, prev, door: false, for_table: None, by: None, keys: None };
            Flush { parts: vec![Part { table: "t".into(), off: 0, len: 0, rows: 0, src: Some(src), placed: None, rules: None, held: None, parents: Default::default(), locked: None }], ..Default::default() }
        };
        let conflict = |o: &Outcome| matches!(o, Outcome::Acks(a) if a.iter().any(|a| a.conflict));
        for rounds in 0..2 {
            let from = rounds * ROUND;
            assert!(!duplicate(&s.commit(batch("kafka:7:t", None, from + ROUND - 5)).await), "where two billion records left it");
            // (the batch that goes over the end, its answer lost, then the two after it, the second sent first)
            assert!(!duplicate(&s.commit(batch("kafka:7:t", Some(ROUND - 5), ROUND + 5)).await));
            assert!(duplicate(&s.commit(batch("kafka:7:t", Some(ROUND - 5), ROUND + 5)).await), "sent again, it is in once");
            assert!(conflict(&s.commit(batch("kafka:7:t", Some(15), 25)).await), "ahead of the one before it");
            let next = s.commit(batch("kafka:7:t", Some(5), 15)).await;
            assert!(!duplicate(&next) && !conflict(&next), "numbered from 0 again, it is new");
            assert!(!duplicate(&s.commit(batch("kafka:7:t", Some(15), 25)).await));
            assert!(duplicate(&s.commit(batch("kafka:7:t", Some(5), 15)).await), "and an older one sent again is still in once");
            assert_eq!(mark(&lake, "kafka:7:t").await, Some(from + ROUND + 25), "the mark only goes up");
        }
        s.commit(batch("sql:nightly", None, ROUND + 5)).await;
        assert!(duplicate(&s.commit(batch("sql:nightly", Some(5), 15)).await));
        done(lake, dir).await
    }

    /// A producer committed again keeps its mark until its last commit's window: the earlier key goes at its
    /// own time, and only the later one takes the mark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_producer_committed_again_keeps_its_mark_to_the_last_window() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.send(0, &[("sql:auto-py-b-1", 1)]).await;
        s.send(100_000, &[("sql:auto-py-b-1", 2)]).await;
        s.tend(retry_ms() + 5_000).await;
        assert_eq!(expiry(&lake, retry_ms(), "sql:auto-py-b-1").await, None, "the first key went");
        assert_eq!(mark(&lake, "sql:auto-py-b-1").await, Some(2), "the mark stays");
        s.tend(100_000 + retry_ms() - 1).await;
        assert_eq!(mark(&lake, "sql:auto-py-b-1").await, Some(2), "its last window is not up");
        s.tend(100_000 + retry_ms()).await;
        assert_eq!(mark(&lake, "sql:auto-py-b-1").await, None, "its last window is up");
        done(lake, dir).await
    }

    /// A commit writes its own marks' records only, however many others are due: those go in the upkeep's commit of its
    /// own (`tend`), which a user's statement doesn't wait on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_writes_only_its_own_marks_while_others_are_due() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.tend(0).await; // (the old marks' pass: none here)
        for i in 0..200 {
            let producer = format!("sql:auto-py-{i}");
            s.send(i, &[(producer.as_str(), 1)]).await;
        }
        let writes = || lake.node.metrics.catalog_writes.load(std::sync::atomic::Ordering::Relaxed);
        let before = writes();
        s.send(retry_ms() + 200, &[("sql:auto-py-x", 1)]).await;
        let one = writes() - before;
        assert!(one < 10, "a commit wrote {one} records with 200 marks due");
        assert_eq!(mark(&lake, "sql:auto-py-0").await, Some(1), "due, and still there");
        let tended = s.tend(retry_ms() + 200).await;
        assert!(tended >= 400, "the upkeep took the 200 marks and their keys: {tended} records");
        assert_eq!((mark(&lake, "sql:auto-py-0").await, mark(&lake, "sql:auto-py-199").await), (None, None));
        assert_eq!(mark(&lake, "sql:auto-py-x").await, Some(1), "not due yet");
        done(lake, dir).await
    }

    /// Inside its window a resend of a committed batch is a duplicate: the mark is still there to say so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resend_inside_the_window_is_a_duplicate() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.send(0, &[("sql:auto-py-c-1", 1)]).await;
        assert!(duplicate(&s.send(retry_ms() / 2, &[("sql:auto-py-c-1", 1)]).await));
        done(lake, dir).await
    }

    /// A write whose answer is lost is resent by a client that set `retry_secs` to 300 three minutes on, and it is
    /// applied once: its id says its last resend time (S, its first send at 1 s plus 300 s), so its mark is kept to S
    /// plus the window. Past that, a resend is taken as new (no client sends it then). An older client's id, with no
    /// deadline, keeps the short window only, so the same resend finds no mark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resend_three_minutes_on_is_applied_once_with_the_clients_deadline() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        let job = "sql:auto-until301-py-abc-1";
        assert!(!duplicate(&s.send(1_000, &[(job, 1)]).await), "the first attempt commits; its answer is lost");
        assert!(duplicate(&s.send(180_000, &[(job, 1)]).await), "resent at 3 minutes: a duplicate, applied once");
        assert_eq!(mark(&lake, job).await, Some(1), "still kept: the deadline is 301 s");
        assert!(duplicate(&s.send(301_000 + retry_ms() - 1, &[(job, 1)]).await), "inside the window after the deadline");
        s.tend(301_000 + retry_ms()).await; // (the upkeep at the mark's due time settles it: then it is gone)
        assert!(!duplicate(&s.send(301_000 + retry_ms() + 1_000, &[(job, 1)]).await), "past it, no client sends it: taken as new");
        let older = "sql:auto-py-old-1";
        assert!(!duplicate(&s.send(400_000, &[(older, 1)]).await));
        s.tend(400_000 + retry_ms()).await;
        assert!(!duplicate(&s.send(580_000, &[(older, 1)]).await), "an id with no deadline keeps the short window only");
        done(lake, dir).await
    }

    /// A mark whose `kept_ms` is 0 (a Kafka producer, say) is kept for good, as every mark was.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mark_kept_for_good_stays() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.send(0, &[("kafka:k", 1)]).await;
        s.send(10_000_000, &[("kafka:z", 1)]).await;
        s.tend(10_000_000).await;
        assert_eq!(mark(&lake, "kafka:k").await, Some(1));
        assert_eq!(expiry(&lake, 0, "kafka:k").await, None, "no expiry key");
        assert!(duplicate(&s.send(10_000_001, &[("kafka:k", 1)]).await), "still a duplicate, long after");
        done(lake, dir).await
    }

    /// A new sequencer expires nothing in its first retry window, though a key an earlier leader wrote is due.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nothing_expires_in_a_new_sequencers_first_window() -> Result<()> {
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(producer_key("sql:auto-py-old"), json(&1u64)), (expiry_key(100_000, "sql:auto-py-old"), json(&1u64))], &[]).await?;
        let mut s = Seq::start(&lake, 50_000).await?;
        s.tend(100_500).await;
        assert_eq!(mark(&lake, "sql:auto-py-old").await, Some(1), "due, but inside this sequencer's first window");
        s.tend(50_000 + retry_ms() - 1).await;
        assert_eq!(mark(&lake, "sql:auto-py-old").await, Some(1), "still inside it");
        s.tend(50_000 + retry_ms()).await;
        assert_eq!(mark(&lake, "sql:auto-py-old").await, None, "past it, the due mark goes");
        done(lake, dir).await
    }

    /// A lake nobody writes to gets no commit of its sequencer's: the old marks' pass that found nothing leaves its state
    /// to the first commit (a backup's first run takes a place that holds only a new lake's keys, `backup::own`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lake_nobody_writes_to_gets_no_upkeep_commit() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        assert_eq!(s.tend(0).await, 0, "the pass found nothing");
        assert_eq!(s.tend(retry_ms() + 1).await, 0, "nor is anything due");
        assert_eq!(lake.cat.get::<serde_json::Value>(OLD_MARKS).await?, None, "nothing written");
        s.send(retry_ms() + 2, &[("sql:auto-py-a-1", 1)]).await;
        assert_eq!(lake.cat.get::<serde_json::Value>(OLD_MARKS).await?, Some(serde_json::json!("Done")), "the first commit carries the pass's state");
        let mut again = Seq::start(&lake, retry_ms() + 3).await?; // (a new leader: the pass is done)
        assert_eq!(again.tend(retry_ms() + 3).await, 0, "the mark isn't keyed a second time");
        done(lake, dir).await
    }

    /// A backup's lake (`frozen`) takes no commit of its sequencer's, so its upkeep writes nothing, its marks due or not,
    /// and isn't due again for a minute: no write refused over and over, no loop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_backups_upkeep_writes_nothing() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.tend(0).await;
        s.send(1, &[("sql:auto-py-a-1", 1)]).await;
        lake.cat.frozen.store(true, std::sync::atomic::Ordering::Relaxed);
        let now = retry_ms() + 10;
        assert_eq!(s.tend(now).await, 0, "nothing written");
        assert_eq!(mark(&lake, "sql:auto-py-a-1").await, Some(1), "the due mark stays");
        assert!(s.producers.wait(now, true).is_some_and(|ms| ms >= RECHECK), "a look again in a minute: {:?}", s.producers.wait(now, true));
        done(lake, dir).await
    }

    /// The old marks' pass: marks written before this code get expiry keys in the first upkeep commit that runs it,
    /// once, and then it is done for good.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_old_marks_pass_keys_each_mark_once() -> Result<()> {
        let (dir, lake) = fresh().await?;
        lake.cat.commit(vec![(producer_key("sql:auto-py-a-1"), json(&1u64)), (producer_key("sql:nightly"), json(&3u64)), (producer_key("kafka:k"), json(&1u64))], &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.tend(0).await;
        assert_eq!(expiry(&lake, retry_ms(), "sql:auto-py-a-1").await, Some(1), "a retry-window mark, due its window from the pass");
        assert_eq!(expiry(&lake, crate::store::retention_ms(), "sql:nightly").await, Some(3), "a named job's mark, due the named window");
        assert_eq!(expiry(&lake, retry_ms(), "kafka:k").await, None, "kept for good: no key");
        assert_eq!(lake.cat.get::<serde_json::Value>(OLD_MARKS).await?, Some(serde_json::json!("Done")), "the pass is finished");
        assert_eq!(s.tend(1).await, 0, "a finished pass writes nothing more");
        assert_eq!(lake.cat.tallies().map(|t| t.1), Some(2));
        s.tend(retry_ms()).await;
        assert_eq!(mark(&lake, "sql:auto-py-a-1").await, None, "its key is due: the mark goes");
        assert_eq!(mark(&lake, "sql:nightly").await, Some(3), "a named job's mark stays for its window");
        done(lake, dir).await
    }

    /// The gauges (`Catalog::tallies`) are the scan's counts after commits, expiries and a restart: the overlay counts its keys
    /// as they change, so a scrape reads two numbers and no range is scanned under the lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_gauges_are_the_scans_counts_after_commits_and_expiries() -> Result<()> {
        // (marks: `p/` keys, expiries: `g/` keys before the old marks' marker, counted as a scan counts them)
        async fn scanned(lake: &Lake) -> Result<Option<(usize, usize)>> {
            let marks = lake.cat.scan_first("p/", "p0", usize::MAX).await?.len();
            let expiries = lake.cat.scan_first(EXPIRY, "g/~", usize::MAX).await?.len();
            Ok(Some((marks, expiries)))
        }
        let (dir, lake) = fresh().await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.tend(0).await; // (the old marks' pass, as a sequencer's start runs it: none yet)
        s.send(0, &[("sql:auto-py-a-1", 1), ("kafka:k", 1)]).await;
        s.send(10, &[("sql:auto-py-b-1", 1)]).await;
        s.send(20, &[("sql:auto-py-a-1", 2)]).await; // (a's next mark: its first expiry stays until it is due)
        lake.cat.commit(vec![(producer_key("emit:v"), json(&1u64))], &[]).await?; // (a view's progress: a `p/` key too)
        assert_eq!(lake.cat.tallies(), Some((4, 3)), "four marks, three expiries");
        assert_eq!(lake.cat.tallies(), scanned(&lake).await?);
        s.tend(120_010).await; // (due: a's first expiry, whose seq is gone, and b's, which goes with b's mark)
        assert_eq!(lake.cat.tallies(), Some((3, 1)));
        assert_eq!(lake.cat.tallies(), scanned(&lake).await?);
        s.tend(200_000).await; // (a's last expiry is due: its mark goes)
        assert_eq!(lake.cat.tallies(), Some((2, 0)));
        assert_eq!(lake.cat.tallies(), scanned(&lake).await?);
        drop(s);
        lake.cat.close().await?;
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?; // (a restart as the leader counts what the catalog holds)
        assert_eq!(lake.cat.tallies(), scanned(&lake).await?, "after a restart");
        done(lake, dir).await
    }

    /// The pass takes `PER_COMMIT` keys an upkeep commit, its cursor in the marker, and a new leader resumes from it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_old_marks_pass_takes_ten_thousand_a_commit_and_resumes() -> Result<()> {
        let (dir, lake) = fresh().await?;
        lake.cat.commit((0..=PER_COMMIT).map(|i| (producer_key(&format!("sql:auto-py-py-{i:05}")), json(&1u64))).collect(), &[]).await?;
        let mut s = Seq::start(&lake, 0).await?;
        s.tend(0).await;
        assert_eq!(lake.cat.tallies().map(|t| t.1), Some(PER_COMMIT), "the first 10 000 keyed by one upkeep commit");
        assert_ne!(lake.cat.get::<serde_json::Value>(OLD_MARKS).await?, Some(serde_json::json!("Done")), "not finished yet");
        let mut s = Seq::start(&lake, 1).await?; // (a new leader: the cursor is in the catalog)
        s.tend(1).await;
        assert_eq!(lake.cat.tallies().map(|t| t.1), Some(PER_COMMIT + 1), "the rest keyed, each once");
        assert_eq!(lake.cat.get::<serde_json::Value>(OLD_MARKS).await?, Some(serde_json::json!("Done")));
        done(lake, dir).await
    }

    /// A leader's start counts the rows still to tier (`lake.backlog`, which backpressure waits on): each table's rows in
    /// the log after its own mark, read from its entry's mark alone. A table with no entry (dropped) counts none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leaders_start_counts_each_tables_rows_after_its_mark() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let entry = |tiered: u64| {
            let mut m = TableMeta::default();
            m.tiered = tiered;
            json(&m)
        };
        let seg = |parts: &[(&str, u64)]| json(&Segment { path: "x".into(), parts: parts.iter().map(|(t, rows)| (t.to_string(), vec![(0, 1, *rows)])).collect(), ts_ms: 1, ..Default::default() });
        let puts = vec![
            (table_key("a"), entry(2)), // (its files hold the log to segment 2)
            (table_key("b"), entry(0)),
            (seg_key(1), seg(&[("a", 10)])),
            (seg_key(2), seg(&[("a", 5), ("b", 7), ("gone", 100)])),
            (seg_key(3), seg(&[("b", 3)])),
            (seg_key(4), seg(&[("a", 2)])),
            ("n".to_string(), json(&5u64)),
        ];
        lake.cat.commit(puts, &[]).await?;
        let marks: Vec<u64> = lake.cat.scan::<TableMeta>("t/", "t0").await?.into_iter().map(|(_, m)| m.tiered).collect();
        assert_eq!(marks, [2, 0], "the entries' marks, parsed whole");
        let leads = Sequencer::start(lake.clone(), None).await?;
        assert_eq!(lake.backlog.rows(), 2 + 7 + 3, "a's after segment 2, all of b's, none of the dropped table's");
        drop(leads);
        done(lake, dir).await
    }
}

#[cfg(test)]
mod manifest {

    /// A file a write puts in isn't sealed before its commit stamps it (`stamps::stamp` reads no manifest), so each sealed
    /// file carries the commit that put it in; a record not stamped yet seals as before.
    #[tokio::test]
    async fn a_file_is_sealed_once_its_commit_has_stamped_it() -> anyhow::Result<()> {
        use crate::store::{DataFile, Made, TableMeta};
        let lake = crate::store::Lake::open(&format!("memory://seal-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = |n: usize, since: u64| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 1, bytes: 10, ord: n as u64, since, ..Default::default() };
        for stamped in [5, 0] {
            let mut meta = TableMeta::made(Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
            meta.stamped = stamped;
            meta.files = (0..crate::manifest::INLINE).map(|n| file(n, stamped)).chain((crate::manifest::INLINE..crate::manifest::INLINE + 100).map(|n| file(n, 0))).collect();
            let told: std::collections::BTreeSet<u64> = crate::manifest::to_seal(&meta).iter().map(|f| f.ord).collect();
            let all: std::collections::BTreeSet<u64> = meta.files.iter().map(|f| f.ord).collect();
            assert!(crate::manifest::seal(&lake, &format!("t{stamped}"), &mut meta).await?);
            let inline: Vec<u64> = meta.files.iter().map(|f| f.ord).collect();
            assert_eq!(told, all.difference(&inline.iter().copied().collect()).copied().collect(), "to_seal tells what seal takes (12-07 audit L1)");
            match stamped {
                0 => assert_eq!(inline, (crate::manifest::INLINE + 100 - crate::manifest::SEAL..crate::manifest::INLINE + 100).map(|n| n as u64).collect::<Vec<_>>(), "the newest SEAL"),
                _ => assert_eq!(inline, (crate::manifest::INLINE..crate::manifest::INLINE + 100).map(|n| n as u64).collect::<Vec<_>>(), "the new ones, all of them"),
            }
        }
        Ok(())
    }

    /// A merge whose round seals in the same write (`tier::tidy`): its merged file takes an old file's place in the order,
    /// yet stays inline till its commit has stamped it, so an earlier version doesn't hold it beside the files it replaced
    /// (daily audit 12-06 H1: a share read at a past version counted the merged rows twice).
    #[tokio::test]
    async fn a_merge_sealed_in_its_round_is_not_in_the_versions_before_it() -> anyhow::Result<()> {
        use crate::store::{json, table_key, DataFile, Made, TableMeta};
        let lake = crate::store::Lake::open(&format!("memory://merge-seal-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::format::alone(&lake).await?; // (format 17: every entry stamped)
        let file = |n: usize| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 2, bytes: 10, ord: n as u64, ..Default::default() };
        let commit = async |meta: &TableMeta| -> anyhow::Result<TableMeta> {
            lake.cat.commit(vec![(table_key("t"), json(meta))], &[]).await?;
            Ok((*lake.table_meta_if("t").await?.expect("there")).clone())
        };
        let mut meta = TableMeta::made(Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        meta.files = (0..crate::manifest::INLINE + 40).map(file).collect();
        let mut meta = commit(&meta).await?;
        let first = meta.at;
        // (the two oldest merged into one that takes the first's place in the order, then sealed in the same write)
        let gone: Vec<DataFile> = meta.files.drain(..2).collect();
        meta.discard(&gone);
        meta.files.push(DataFile { path: "data/t/data/merged.parquet".into(), rows: 4, ord: 0, ..file(0) });
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await?);
        let meta = commit(&meta).await?;
        let mut held: Vec<String> = crate::stamps::files_at(&meta, first).expect("told").map(|f| f.path.clone()).collect();
        for m in crate::manifest::list(&lake, &meta).await? {
            held.extend(crate::manifest::files(&lake, &m).await?.into_iter().filter(|f| crate::stamps::held_at(f, first)).map(|f| f.path));
        }
        held.sort();
        let mut want: Vec<String> = (0..crate::manifest::INLINE + 40).map(|n| file(n).path).collect();
        want.sort();
        assert_eq!(held, want, "the first version's files: not the merged one");
        Ok(())
    }

    /// A lake's manifests are its own (`Lake::manifests`): the same path in two lakes of one process reads each lake's object,
    /// and what one lake reads is kept in its cache alone. (They were the node's, keyed by path alone: a second lake with an
    /// object at the same path read the first one's.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_same_path_in_two_lakes_reads_each_lakes_own_object() -> anyhow::Result<()> {
        use crate::ledger::Charged;
        let dirs = [0, 1].map(|_| std::env::temp_dir().join(format!("pondra-manifests-{}", uuid::Uuid::new_v4())));
        let a = crate::store::Lake::open(dirs[0].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let b = crate::store::Lake::open(dirs[1].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let path = "tables/t/list-of-a-test.zst";
        for (lake, words) in [(&a, "a's"), (&b, "b's")] {
            lake.put(path, zstd::encode_all(words.as_bytes(), 3)?).await?;
        }
        assert_eq!(crate::manifest::object(&a, path).await?.as_slice(), b"a's");
        assert!(a.manifests.held() > 0 && b.manifests.held() == 0, "a's read is kept in a's cache alone");
        assert_eq!(crate::manifest::object(&b, path).await?.as_slice(), b"b's", "b reads its own object at the same path");
        for (lake, dir) in [a, b].into_iter().zip(&dirs) {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(dir);
        }
        Ok(())
    }
}

#[cfg(test)]
mod partition {
    use crate::partition::*;
    use datafusion::arrow::array::{ArrayRef, RecordBatch};
    use datafusion::arrow::datatypes::{DataType};
    use std::sync::Arc;
    use datafusion::arrow::array::{StringArray};

    #[test]
    fn reads_every_form() {
        let s = Spec::parse("day(ts), bucket(16, id), truncate(3, \"Name\"), region").unwrap();
        assert_eq!(s.fields.iter().map(text_of).collect::<Vec<_>>(), ["day(ts)", "bucket(16, id)", "truncate(3, Name)", "region"]);
        assert_eq!(s.columns(), ["ts", "id", "Name", "region"]);
        let cols = |t: &str| vec![("ts".to_string(), "Timestamp(Microsecond, None)".to_string()), ("id".to_string(), "Int64".to_string()), ("Name".to_string(), t.to_string()), ("region".to_string(), "Utf8".to_string())];
        s.check(&cols("Utf8")).unwrap();
        assert!(s.check(&cols("Float64")).is_err(), "truncate of a float");
        assert!(Spec::parse("bucket(0, id)").is_err() && Spec::parse("bucket(id)").is_err() && Spec::parse("week(ts)").is_err() && Spec::parse("day(ts").is_err());
        assert!(Spec::parse("id, id").unwrap().check(&cols("Utf8")).is_err(), "a field twice");
        assert!(Spec::parse("day(id)").unwrap().check(&cols("Utf8")).is_err(), "day of a number");
        assert!(Spec::parse("bucket(4, Name)").unwrap().check(&cols("Date64")).is_err(), "a bucket no write could work out");
        let file = crate::column_types::stored("file").map(|t| crate::answer::type_name(&t)).expect("FILE's struct");
        assert!(Spec::parse("Name").unwrap().check(&cols(&file)).is_err(), "a FILE's struct names no part");
    }

    /// An INET column's part is its address as the type shows it, never its bytes cast to text (which Arrow refuses).
    #[test]
    fn an_inet_column_splits_by_its_address() {
        use datafusion::arrow::datatypes::{Field as F, Schema};
        let field = crate::column_types::mark(F::new("ip", DataType::FixedSizeBinary(crate::column_types::inet::WIDTH as i32), true), &crate::column_types::INET);
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("10.0.0.1"), Some("2001:db8::1"), None, Some("10.0.0.1")]));
        let ip = crate::column_types::parsed(&text, &field).expect("a type with parse").unwrap();
        let b = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![ip]).unwrap();
        let parts = split("ip", vec![b]).unwrap().into_iter().map(|(p, r)| (p, r[0].num_rows())).collect::<Vec<_>>();
        assert_eq!(parts, [("10.0.0.1".into(), 2), ("2001:db8::1".into(), 1), ("null".into(), 1)]);
    }
}

#[cfg(test)]
mod pins {
    use crate::pins::*;

    #[test]
    fn the_oldest_reader_of_any_kind_holds_and_none_holds_nothing() {
        assert_eq!(span([None, None]), None);
        assert_eq!(span([Some((5, 9)), None, Some((3, 7))]), Some((3, 9)));
        let names: Vec<_> = crate::registry::get().section::<Pins>().names().collect();
        for kind in ["branches", "tasks", "views run again", #[cfg(feature = "doors")] "consumer groups"] {
            assert!(names.contains(&kind), "{kind} are a kind of reader: {names:?}");
        }
    }
}

#[cfg(test)]
mod records {
    use crate::records::*;
    use crate::registry::{Section};

    #[test]
    fn this_builds_prefixes_are_one_owners_each() {
        let r = crate::registry::get();
        assert!(Prefixes::check(r.section::<Prefixes>(), r).is_ok());
        for (key, owner) in [("t/orders", "kind table"), ("q/eu", "kind view, external table"), ("s/00000000000000000001", "store"), ("c", "store"), ("pn/7", "branch"), ("ex/geo/cells", "records"), ("dep/t/q/v", "ddl")] {
            assert_eq!(crate::records::owner(key).as_deref(), Some(owner), "{key}");
        }
        assert_eq!(crate::records::owner("cx"), None, "a single key covers only itself");
        assert_eq!(of_extension("geo"), "ex/geo/");
        assert!(rows(r).iter().any(|row| row["prefix"] == "fd/" && row["owner"] == "feeds"));
    }

    #[test]
    fn the_rights_are_marked_by_their_owners() {
        let r = crate::registry::get();
        let mut marked = r.section::<Rights>().0.clone();
        marked.sort();
        assert_eq!(marked, ["ip/", "tg/", "u/", "z/auth", "z/protect", "z/signed"], "users and roles, identity providers, tags (which rules on tagged columns read), the lake's keys, its protection and its signed mark");
        let rights = r.section::<Rights>();
        for (key, moves) in [("u/ann", true), ("ip/acme", true), ("z/auth", true), ("z/signed", true), ("tg/at", true), ("z/protect", true), ("z/authx", false), ("t/orders", false), ("c", false)] {
            assert_eq!(rights.moves(key), moves, "{key}");
        }
    }

    #[tokio::test]
    async fn a_kinds_records_are_read_and_written_one_way() {
        assert_eq!(end("t/"), "t0");
        assert_eq!(crate::store::TABLES.name_of("t/a.b"), Some("a.b"));
        assert_eq!(crate::store::TABLES.name_of("v/a"), None);
        assert_eq!(crate::kinds::kind("table").unwrap().prefix, crate::store::TABLES.prefix);
        let lake = crate::store::Lake::open(&format!("memory://records-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let (ka, va) = crate::store::TABLES.put("a", &crate::store::TableMeta::default());
        let (kb, vb) = crate::store::TABLES.put("b", &crate::store::TableMeta::default());
        lake.cat.commit(vec![(ka, va), (kb, vb)], &[]).await.expect("a commit in memory");
        assert!(crate::store::TABLES.get(&lake.cat, "a").await.expect("a read").is_some());
        let names: Vec<String> = crate::store::TABLES.all(&lake.cat).await.expect("a scan").into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["a", "b"]);
    }
}

#[cfg(test)]
mod replica {
    use crate::store::{Delta, Lake};
    use std::sync::{Arc};
    use crate::replica::{recover, ReplicaLog};

    /// A new leader reads what it recovered at once: the log segments the old leader's followers held are under its read
    /// mark (`Lake::visible`) as `recover` ends, as a follower's commit puts them there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_leader_reads_what_it_recovered() -> anyhow::Result<()> {
        let url = format!("memory://recovered-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit(vec![("m".into(), crate::store::json(&["me"]))], &[]).await?; // (its followers: with none listed no copy counts, invariant 532)
        let (at, n, before) = (lake.cat.committed(), lake.cat.get::<u64>("n").await?.unwrap_or(1), lake.visible());
        let held = ReplicaLog::open(std::env::temp_dir().join(format!("pondra-recovered-{}", uuid::Uuid::new_v4().simple())))?;
        for i in 1..=3 {
            held.hold(6, &Arc::new(Delta { id: at + i, puts: vec![("n".into(), serde_json::to_vec(&(n + i))?.into())], deletes: vec![] }))?;
        }
        assert_eq!(recover(&lake, "me", 7, Some(&held)).await?, 3, "the three commits the bucket lacked");
        assert_eq!(lake.visible(), before + 3, "their log segments are read at once");
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }
}

#[cfg(test)]
mod store {
    use crate::store::*;
    use anyhow::{Result};
    use bytes::Bytes;
    use datafusion::arrow::record_batch::RecordBatch;
    use object_store::{ObjectStore};
    use crate::kv::{self, Kv, Written};
    use std::collections::{BTreeMap};
    use std::sync::atomic::{Ordering::Relaxed};
    use std::sync::{Arc};
    use crate::clock::Instant;
    use std::time::Duration;

    /// Format 5's fields as 0.80 wrote them, `columns` first and always, each other one only when it holds anything: what
    /// `Record` writes from the list, without making the fields.

    /// The engine gives every lake its sessions and the memory watch (`EngineHooks`), and Delta and Iceberg say which of
    /// a lake's files they publish (`Published`): the catalog names none of them.
    #[test]
    fn the_engine_and_the_extensions_give_a_lake_what_it_doesnt_name() {
        let e = engine().expect("the engine registers its hooks");
        assert!(e.session.is_some() && e.on_a_page.is_some() && e.roots.is_some() && e.wake.is_some());
        assert!(published("data/t/_delta_log/00000000000000000000.json"), "Delta's log");
        assert!(published("data/t/metadata/v1.metadata.json"), "Iceberg's metadata");
        assert!(!published("data/t/part-0.parquet") && !published("files/notes.csv") && !published("log/00000000000000000001"));
    }

    /// A commit that changes who may do what moves the rights version (`moves_rights`): users, roles, grants and tokens,
    /// identity providers, the lake's keys and its signed mark, put or deleted, and a change of tags (`about::TAGGED`). A
    /// table's rows or entry don't.
    #[test]
    fn rights_move_with_users_providers_and_keys() {
        let d = |puts: &[&str], deletes: &[&str]| Delta { id: 9, puts: puts.iter().map(|k| (k.to_string(), Bytes::new())).collect(), deletes: deletes.iter().map(|k| k.to_string()).collect() };
        for (puts, deletes, moves) in [
            (&["u/ann", "c"][..], &[][..], true),
            (&["c"], &["u/ann"], true),
            (&["ip/acme", "c"], &[], true),
            (&["z/auth"], &[], true),
            (&["z/signed"], &[], true),
            (&["t/orders", "d/3", "s/3", "c", "n"], &[], false),
            (&["c"], &["p/sql:1"], false),
            (&["e/stripe", "v/u_view"], &[], false),
            (&["t/orders", "tg/at"], &[], true),
        ] {
            assert_eq!(moves_rights(crate::registry::get().find::<crate::records::Rights>(), &d(puts, deletes)), moves, "{puts:?} {deletes:?}");
        }
    }

    /// Whoever follows the rights (`rights_changed`) is told of a commit that moves them once it is applied, with the
    /// version it moved them to; a commit that moves none tells nobody (a stream that goes on wakes for a revoke, not for
    /// every write: `rights::follow_until`, step 6 piece 4).
    #[tokio::test]
    async fn a_commit_that_moves_the_rights_tells_whoever_follows_them() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-rights-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let mut moved = lake.cat.rights_changed();
        assert_eq!(*moved.borrow(), lake.cat.rights_version(), "the version as it opened");
        assert!(!moved.has_changed()?, "nothing moved since it asked");
        lake.cat.commit(vec![("t/x".into(), b"1".to_vec())], &[]).await?;
        assert!(!moved.has_changed()?, "a table's entry moves no rights");
        lake.cat.commit(vec![("u/ann".into(), b"{}".to_vec())], &[]).await?;
        assert!(moved.has_changed()?, "a user's record does");
        assert_eq!(*moved.borrow_and_update(), lake.cat.rights_version());
        assert_eq!(lake.cat.rights_version(), lake.cat.committed(), "to the commit that moved them");
        lake.cat.commit(vec![], &["u/ann".to_string()]).await?;
        assert!(moved.has_changed()?, "and so does its delete");
        drop(lake);
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A follower that missed commits in its stream moves its rights, and wakes whoever follows them, only once its view
    /// has passed the gap: a REVOKE among the missed commits is in place before a stream signs in again (11-30 audit M3:
    /// it was woken at once, signed in again on the old grants, and stamped with the new version).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gap_in_the_stream_tells_the_rights_once_the_view_has_passed_it() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-gap-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        writer.cat.commit(vec![("t/x".into(), b"1".to_vec())], &[]).await?;
        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        let moved = reader.cat.rights_changed();
        let before = reader.cat.rights_version();
        // Two commits that move rights; the reader's stream brings only the second.
        writer.cat.commit(vec![("u/ann".into(), b"{}".to_vec())], &[]).await?;
        writer.cat.commit(vec![("u/bob".into(), b"{}".to_vec())], &[]).await?;
        let n = writer.cat.committed();
        reader.cat.apply(&Delta { id: n, puts: vec![("u/bob".into(), Bytes::from_static(b"{}")), ("c".into(), Bytes::from(json(&n)))], deletes: vec![] });
        assert!(!moved.has_changed()?, "nobody is told while the commit before {n} is not readable here");
        assert_eq!(reader.cat.rights_version(), before, "the rights stay where they were");
        writer.cat.checkpoint().await?;
        let since = Instant::now();
        while reader.cat.view_now().await? < n - 1 {
            anyhow::ensure!(since.elapsed() < Duration::from_secs(10), "the reader's view never passed the gap");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        reader.cat.refresh().await?;
        assert!(moved.has_changed()?, "told once the view has passed the gap");
        assert_eq!(reader.cat.rights_version(), n, "to the last commit that moved them");
        reader.cat.close().await?;
        writer.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// The segments a table's read looks at (`segments_naming`, step 5 piece 10): among 200 of another table's since its
    /// mark, its own one alone, at one record read; its new one once written again; every one where none are known (commits
    /// that never arrived); on a follower, none of its seed's or the streamed ones naming another table past its last; on a
    /// leader just started, none of its catalog's naming another (`Touched::log_from`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tables_read_skips_the_segments_naming_it_not() -> Result<()> {
        // (the segments read, by number, and the catalog records it took)
        async fn naming(lake: &Lake, table: &str, after: u64) -> (Vec<u64>, u64) {
            let reads = || lake.node.metrics.catalog_reads.load(Relaxed);
            let before = reads();
            let got = lake.cat.segments_naming(table, after, "s0").await.unwrap();
            (got.iter().map(|(k, _)| k[2..].parse().unwrap()).collect(), reads() - before)
        }
        let put = |n: u64, table: &str| {
            let seg = Segment { parts: BTreeMap::from([(table.to_string(), vec![(0, 0, 1)])]), ..Default::default() };
            vec![(seg_key(n), json(&seg)), ("n".to_string(), json(&(n + 1)))]
        };
        let dir = std::env::temp_dir().join(format!("pondra-naming-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        writer.cat.commit(put(1, "a"), &[]).await?;
        for n in 2..=201 {
            writer.cat.commit(put(n, "b"), &[]).await?;
        }
        assert_eq!(naming(&writer, "a", 0).await, (vec![1], 1), "a's one segment, not b's 200 after it");
        assert_eq!(naming(&writer, "a", 1).await, (vec![], 0), "none after a's last");
        assert_eq!(naming(&writer, "b", 0).await.0, (1..=201).collect::<Vec<u64>>(), "b's last is the log's newest: every one");
        assert_eq!(naming(&writer, "c", 0).await, (vec![], 0), "a table no segment names");
        writer.cat.commit(put(202, "a"), &[]).await?;
        writer.cat.commit(put(203, "b"), &[]).await?;
        assert_eq!(naming(&writer, "a", 201).await, (vec![202], 1), "a written again: its new one");
        writer.cat.touched.lock().unwrap().all(writer.cat.committed()); // (as after commits that never arrived)
        assert_eq!(naming(&writer, "a", 0).await.0.len(), 203, "none known: every one");

        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(naming(&reader, "a", 0).await.0, (1..=202).collect::<Vec<u64>>(), "a follower's seed notes every one: to a's last, not b's after it");
        assert_eq!(naming(&reader, "a", 202).await, (vec![], 0), "its seed's segments, each noted: none after a's last names it");
        assert_eq!(naming(&reader, "b", 202).await, (vec![203], 1), "b's last, from its seed");
        let n = writer.cat.committed() + 1;
        let streamed = put(204, "b").into_iter().map(|(k, v)| (k, Bytes::from(v))).chain([("c".to_string(), Bytes::from(json(&n)))]).collect();
        reader.cat.apply(&Delta { id: n, puts: streamed, deletes: vec![] });
        assert_eq!(naming(&reader, "a", 203).await, (vec![], 0), "the streamed one names b, not a");
        assert_eq!(naming(&reader, "b", 203).await.0, vec![204], "and b reads it");
        let whole = |keys: &[&str]| keys.iter().map(|k| (k.to_string(), Bytes::new())).collect::<BTreeMap<String, Bytes>>();
        assert_eq!(last_segment(&whole(&["c", &seg_key(7), &seg_key(9), "t/a"]), 1), 9, "a segment past its \"n\" (put without it)");
        assert_eq!(last_segment(&whole(&["c", &seg_key(7)]), 12), 11, "its \"n\" past its last segment (a commit's numbers)");
        reader.cat.close().await?;
        writer.cat.close().await?;
        let again = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(naming(&again, "a", 202).await, (vec![], 0), "a leader's start notes every segment its catalog holds");
        assert_eq!(naming(&again, "b", 202).await, (vec![203], 1), "and b's last");
        again.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A kept answer's stamp (`seen`, `still`) holds until what it read changes: a commit to another table, a table's rows
    /// where it read only the entry, or a quiet commit where it read the rows, keeps it; a view, a table's entry, or a commit
    /// that never arrived (the gap) doesn't.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stamp_holds_until_what_it_read_changes() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-stamp-{}", uuid::Uuid::new_v4()));
        let seg = |table: &str| json(&Segment { parts: BTreeMap::from([(table.to_string(), vec![(0, 0, 1)])]), ..Default::default() });
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        writer.cat.commit(vec![("t/a".into(), b"1".to_vec())], &[]).await?;
        let at = writer.cat.version().expect("a leader's version");
        let (rows, entry) = (writer.cat.seen(["a".to_string()], Part::Rows, at).expect("read at its version"), writer.cat.seen(["a".to_string()], Part::Entries, at).expect("read at its version"));
        assert!(writer.cat.still(&rows) && writer.cat.still(&entry), "as made");
        writer.cat.commit(vec![("s/3".into(), seg("b"))], &[]).await?;
        assert!(writer.cat.still(&rows), "a segment for b changes nothing a read of a sees");
        writer.cat.commit(vec![("s/4".into(), seg("a"))], &[]).await?;
        assert!(!writer.cat.still(&rows), "a segment for a changes its rows");
        assert!(writer.cat.still(&entry), "and not its entry");
        writer.cat.commit(vec![("t/a".into(), b"2".to_vec())], &[]).await?;
        assert!(!writer.cat.still(&entry), "a table's entry does");
        let at = writer.cat.version().expect("a leader's version");
        let fresh = writer.cat.seen(["a".to_string()], Part::Rows, at).expect("read at its version");
        writer.cat.commit(vec![("q/v".into(), b"{}".to_vec())], &[]).await?;
        assert!(!writer.cat.still(&fresh), "a view's record changes what a read may see");
        let at = writer.cat.version().expect("a leader's version");
        writer.cat.commit(vec![("s/5".into(), seg("a"))], &[]).await?;
        assert!(writer.cat.seen(["a".to_string()], Part::Rows, at).is_none(), "a commit to a after the version it was made at: not kept");
        // A quiet commit (a round's marks moved, a segment let go: tier.rs) puts a's entry and changes no rows a read sees.
        let at = writer.cat.version().expect("a leader's version");
        let (rows, entry) = (writer.cat.seen(["a".to_string()], Part::Rows, at).expect("read at its version"), writer.cat.seen(["a".to_string()], Part::Entries, at).expect("read at its version"));
        writer.cat.commit(vec![("t/a".into(), b"3".to_vec()), (QUIET.into(), json(&true))], &["s/5".into()]).await?;
        assert!(writer.cat.still(&rows), "a quiet commit keeps what read a's rows");
        assert!(!writer.cat.still(&entry), "and not what read its entry");
        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        let at = reader.cat.version().expect("a streamed reader holds the whole catalog");
        let kept = reader.cat.seen(["a".to_string()], Part::Rows, at).expect("read at its version");
        let n = writer.cat.committed() + 1;
        reader.cat.apply(&Delta { id: n, puts: vec![("q/v".into(), Bytes::from_static(b"{}")), ("c".into(), Bytes::from(json(&n)))], deletes: vec![] });
        assert!(!reader.cat.still(&kept), "a view's record streamed to it does too"); // (a gap in the stream: `a_gap_in_the_stream_takes_no_read_back`)
        reader.cat.close().await?;
        writer.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// `scan_first` is the first keys of a range, in key order, and `count` counts the range as the catalog holds it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scan_first_takes_the_first_keys_of_a_range() -> Result<()> {
        // (a lake opened to write: its commits are applied by `Lake::open`'s `commits`, which a bare
        // `Catalog::writer` never starts, so its `commit` would wait for ever)
        let dir = std::env::temp_dir().join(format!("pondra-scan-first-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit((0..5u8).map(|i| (format!("g/{i}"), vec![i])).chain([("h/x".to_string(), vec![9])]).collect(), &[]).await?;
        let first: Vec<String> = lake.cat.scan_first("g/", "g0", 3).await?.into_iter().map(|(k, _)| k).collect();
        assert_eq!(first, ["g/0", "g/1", "g/2"]);
        assert_eq!(lake.cat.scan_first("g/", "g0", 99).await?.len(), 5);
        assert_eq!(lake.cat.tallies().map(|t| t.1), Some(5), "five expiries; `h/x` is neither");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// `scan_page` pages a range by the keys `keep` allows: nothing lost or doubled, the keys it refuses between the pages
    /// don't stop it, and every page reads the one commit (on a memory lake, which the overlay answers).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scan_page_pages_a_range_past_the_keys_it_refuses() -> Result<()> {
        let url = format!("memory://scan-page-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit((0..12u8).map(|i| (format!("g/{i:02}"), vec![i])).collect(), &[]).await?;
        let may = |k: &str| !matches!(k, "g/03" | "g/04" | "g/05" | "g/10");
        let (mut got, mut from, mut ats) = (Vec::new(), "g/".to_string(), Vec::new());
        loop {
            let (page, at) = lake.cat.scan_page(&from, "g0", 3, may).await?;
            ats.push(at);
            let Some(last) = page.last().map(|(k, _)| k.clone()) else { break };
            from = format!("{last}\0"); // (the next key past this page's last)
            got.extend(page.into_iter().map(|(k, _)| k));
        }
        assert_eq!(got, ["g/00", "g/01", "g/02", "g/06", "g/07", "g/08", "g/09", "g/11"], "the kept keys, once each, in order");
        assert!(ats.iter().all(|&a| a == lake.cat.committed()) && ats.len() == 4, "three pages and the empty one, all as of the one commit");
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// `moved_since`: a commit outside the range doesn't move a read of it since an earlier commit, and one inside does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn moved_since_sees_a_commit_in_the_range_and_not_one_outside() -> Result<()> {
        let url = format!("memory://moved-since-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit(vec![("g/1".to_string(), vec![1])], &[]).await?;
        let since = lake.cat.committed();
        lake.cat.commit(vec![("h/x".to_string(), vec![2])], &[]).await?;
        let all = |_: &str| true;
        let mid = lake.cat.committed();
        assert!(!lake.cat.moved_since("g/", "g0", since, mid, all), "a commit outside the range doesn't move it");
        lake.cat.commit(vec![("g/2".to_string(), vec![3])], &[]).await?;
        let now = lake.cat.committed();
        assert!(lake.cat.moved_since("g/", "g0", since, now, all), "a commit inside it does");
        assert!(lake.cat.moved_since("g/", "g0", now, since, all), "read the other way round too");
        assert!(!lake.cat.moved_since("g/", "g0", since, mid, all), "one past both reads is in neither");
        assert!(!lake.cat.moved_since("g/", "g0", since, now, |k: &str| k != "g/2"), "one the reader may not see doesn't");
        assert!(lake.cat.moved_since("x/", "x0", now, now + 2, all), "commits `recent` doesn't hold can't be told apart");
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// Two lakes a node opens share its one budget for query memory (`ledger::Ledger`): each lake's pool is its share of
    /// it, and each lake's `memory` reads the line and what every lake holds on it. Another node's lake has a budget of its
    /// own, on the same process's root (`ledger::Root`), which counts both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_lakes_of_a_node_share_its_one_line_for_queries() -> Result<()> {
        use datafusion::execution::memory_pool::MemoryConsumer;
        let dirs = [0, 1, 2].map(|_| std::env::temp_dir().join(format!("pondra-ledger-{}", uuid::Uuid::new_v4())));
        let node = crate::node_state::NodeState::unhosted();
        let a = Lake::open(dirs[0].to_str().unwrap(), true, false, node.clone()).await?;
        let b = Lake::open(dirs[1].to_str().unwrap(), true, false, node.clone()).await?;
        let other = Lake::open(dirs[2].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let ledger = |l: &Lake| l.rt.memory_pool.downcast_ref::<crate::ledger::LakePool>().expect("a lake's pool is its share of the line").ledger().clone();
        assert!(Arc::ptr_eq(&ledger(&a), &ledger(&b)), "one budget for both");
        assert!(Arc::ptr_eq(node.line.get().expect("made with the node's first lake"), &ledger(&a)), "the node's");
        assert!(!Arc::ptr_eq(&ledger(&a), &ledger(&other)) && Arc::ptr_eq(ledger(&a).root(), ledger(&other).root()), "another node's: its own, on the one root");
        let held = MemoryConsumer::new("a test's").register(&a.rt.memory_pool);
        held.try_grow(1 << 20)?;
        assert_eq!(b.memory(), (1 << 20, memory_limit()), "a's reservation counts on the budget b reads");
        assert_eq!(b.rt.memory_pool.reserved(), 0, "and not in b's own pool");
        assert_eq!(other.memory().0, 0, "nor on the other node's budget");
        assert!(ledger(&other).root().reserved() >= 1 << 20, "but on the root (other tests' lakes may hold some of it meanwhile)");
        drop(held);
        for (lake, dir) in [a, b, other].into_iter().zip(&dirs) {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(dir);
        }
        Ok(())
    }

    /// What sizes itself by the queries' memory goes by its node's, not the process's (11-09 audit M9): a lake of a node
    /// given 0.25 GB reads that line, its sessions carry it (`env::NodeMemory`) in its partitions, and its `string_agg`
    /// refuses a group of 10 MB, past an eighth of a partition's share of it, which the process's memory would hold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lake_goes_by_its_nodes_memory_not_the_processes() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-node-memory-{}", uuid::Uuid::new_v4()));
        let node = crate::node_state::NodeState::starting(crate::lifecycle::unhosted(), crate::settings::Values::of(&[("PONDRA_MEMORY_GB", "0.25")]));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, node.clone()).await?;
        assert_eq!((node_memory(&node), lake.memory().1), (1 << 28, 1 << 28), "the node's own line");
        let ctx = lake.session();
        assert_eq!(crate::env::node_memory_of(ctx.state_ref().read().config(), || 0), 1 << 28, "its sessions carry it");
        assert_eq!((lake.partitions(), ctx.state_ref().read().config().target_partitions()), (partitions_of(1 << 28), partitions_of(1 << 28)));
        let long = "SELECT length(string_agg(repeat('x', 1000), ',')) AS n FROM generate_series(1, 10000)";
        let e = match ctx.sql(long).await { Ok(df) => df.collect().await.map(|_| ()), Err(e) => Err(e) }.expect_err("a group past the node's cap").to_string();
        assert!(e.contains("one group's string_agg passed"), "{e}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A lake a process opens to write (a backup taken in it: `backup::take_here`) is let go with its
    /// last handle: the loops `Lake::open` starts hold it weakly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lake_opened_to_write_goes_with_its_last_handle() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-dropped-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit(vec![("t/a".into(), b"1".to_vec())], &[]).await?;
        lake.cat.close().await?;
        let gone = Arc::downgrade(&lake);
        drop(lake);
        for _ in 0..100 {
            if gone.upgrade().is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(gone.upgrade().is_none(), "the lake is still held");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A catalog that holds what it was given and takes no writes, as a node's catalog reads to a joined page. What is `coming` is in it
    /// from the next look (`Kv::ahead`), and `looks` counts them.
    #[derive(Default)]
    struct Given {
        all: std::sync::Mutex<BTreeMap<String, Bytes>>,
        coming: std::sync::Mutex<BTreeMap<String, Bytes>>,
        looks: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Kv for Given {
        async fn get(&self, key: &str, _: bool) -> Result<Option<Bytes>, kv::Error> {
            Ok(self.all.lock().unwrap().get(key).cloned())
        }
        async fn ahead(&self) -> Result<(), kv::Error> {
            self.looks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.all.lock().unwrap().append(&mut self.coming.lock().unwrap());
            Ok(())
        }
        async fn scan(&self, range: std::ops::Range<Vec<u8>>, _: bool) -> Result<BTreeMap<String, Bytes>, kv::Error> {
            Ok(self.all.lock().unwrap().iter().filter(|(k, _)| range.contains(&k.as_bytes().to_vec())).map(|(k, v)| (k.clone(), v.clone())).collect())
        }
        fn is_writer(&self) -> bool {
            false
        }
        async fn write(&self, _: &[(String, Bytes)], _: &[String]) -> Result<Arc<dyn Written>, kv::Error> {
            Err(kv::Error::new(false, "a joined page's catalog takes no writes"))
        }
        async fn checkpoint(&self) -> Result<(), kv::Error> {
            Ok(())
        }
        async fn close(&self) -> Result<(), kv::Error> {
            Ok(())
        }
    }

    impl crate::ledger::Charged for Given {
        fn held(&self) -> usize {
            0
        }
    }

    /// What waits for a write into another lake looks at that lake only when the write's mark isn't in this node's view yet, and has it
    /// from that look: no wait for the next poll, and no request where the mark is there.
    #[tokio::test]
    async fn a_write_into_another_lake_asks_for_a_look_only_when_its_mark_isnt_there() -> Result<()> {
        let kv = Arc::new(Given::default());
        let looks = || kv.looks.load(std::sync::atomic::Ordering::Relaxed);
        let other = Lake::open_on(&format!("memory://seen-there-{}", uuid::Uuid::new_v4().simple()), false, kv.clone(), crate::node_state::NodeState::unhosted()).await?;
        kv.coming.lock().unwrap().insert("mark".into(), "1".into());
        let was = looks();
        crate::write::seen_there(&other, Some("mark".into())).await;
        assert_eq!(other.cat.get::<u64>("mark").await?, Some(1), "answered before it was in");
        assert_eq!(looks() - was, 1, "one look brings it");
        crate::write::seen_there(&other, Some("mark".into())).await;
        assert_eq!(looks() - was, 1, "there already: nothing asked");
        Ok(())
    }

    /// A joined page's reader (`open_on`): its catalog is the kv it is given (a node's, over `kv::remote`), and its tables
    /// are listed from that. Here the kv holds a folder lake's catalog as the writer sees it, and the folder is the files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_on_lists_the_tables_of_the_catalog_it_is_given() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-joined-{}", uuid::Uuid::new_v4()));
        let folder = dir.to_str().unwrap().to_string();
        let writer = Lake::open(&folder, true, false, crate::node_state::NodeState::unhosted()).await?;
        writer.cat.commit(vec![(table_key("t"), json(&TableMeta::with_columns(vec![("a".into(), "Int64".into())])))], &[]).await?;
        let copied = writer.cat.kv.scan(b"".to_vec()..vec![0xff], false).await?;
        assert!(copied.contains_key(&table_key("t")), "the writer's catalog holds its table");

        let reader = Lake::open_on(&folder, false, Arc::new(Given { all: copied.into(), ..Default::default() }), crate::node_state::NodeState::unhosted()).await?;
        let tables = reader.cat.scan::<TableMeta>("t/", "t0").await?;
        assert_eq!(tables.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(), vec![table_key("t").as_str()]);

        reader.cat.close().await?;
        writer.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A leader's snapshot of its catalog (`Catalog::snapshot`, `kv::snapshot`) holds what a read of the whole store finds
    /// at its commit, byte for byte: entries flushed, in the WAL, changed and deleted, inline data too. A reader lays over it
    /// the store's log after its mark (`kv::slate::log_after`): a commit, a flush or a writer's open, put, changed or
    /// deleted, comes out the same as a whole read. A hole in that log, or more than `LOG_FILES` files of it, is not read
    /// over the snapshot. One is written only when the catalog changed, and the newest two are kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_and_the_log_after_it_are_the_whole_catalog() -> Result<()> {
        use object_store::ObjectStoreExt;
        let dir = std::env::temp_dir().join(format!("pondra-snapshot-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let commit = |puts: Vec<(&str, &str)>, deletes: &[&str]| {
            let puts = puts.into_iter().map(|(k, v)| (k.to_string(), v.as_bytes().to_vec())).collect();
            let deletes: Vec<String> = deletes.iter().map(|k| k.to_string()).collect();
            let writer = writer.clone();
            async move {
                writer.cat.commit(puts, &deletes).await?;
                writer.cat.wait_durable(writer.cat.committed()).await; // (in the bucket: nothing in flight)
                anyhow::Ok(())
            }
        };
        let many: Vec<(String, String)> = (0..400).map(|i| (format!("t/s{i:04}"), format!("{{\"i\":{i}}}"))).collect();
        commit(many.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect(), &[]).await?;
        writer.cat.checkpoint().await?; // (some flushed, the rest in the WAL)
        commit(vec![("t/s0001", "{\"i\":-1}"), ("d/00000000000000000009", "\u{1}inline")], &["t/s0002"]).await?;
        assert!(writer.cat.snapshot(7).await?, "the leader's first");
        assert!(!writer.cat.snapshot(7).await?, "nothing changed since");
        let store = writer.store.clone();
        let opened = || crate::kv::snapshot::opened(&store, false, None);
        let all = || b"".to_vec()..vec![0xff];
        let whole = writer.cat.kv.scan_whole(all()).await?;
        assert!(whole.contains_key("d/00000000000000000009") && !whole.contains_key("t/s0002"));
        let read = opened().await?.expect("trusted: nothing after its mark");
        assert_eq!(read.scan(all(), false).await?, whole, "what a whole read finds, byte for byte");
        assert_eq!(read.get("t/s0001", false).await?.as_deref(), Some(&b"{\"i\":-1}"[..]));
        // (a put, a change and a delete after the snapshot: the log's files laid over it)
        commit(vec![("t/later", "{}"), ("t/s0003", "{\"i\":-3}")], &["t/s0004"]).await?;
        let laid = opened().await?.expect("the commits after it are laid over");
        assert_eq!(laid.scan(all(), false).await?, writer.cat.kv.scan_whole(all()).await?, "a put, a change and a delete after it");
        assert_eq!(laid.get("t/s0003", false).await?.as_deref(), Some(&b"{\"i\":-3}"[..]));
        assert!(laid.get("t/s0004", false).await?.is_none(), "deleted after it");
        writer.cat.checkpoint().await?; // (flushed: its log files still there)
        assert_eq!(opened().await?.expect("after a checkpoint").scan(all(), false).await?, writer.cat.kv.scan_whole(all()).await?, "flushed, its log still there");
        // (a hole: the first of the log's two files after the mark gone, as the collector takes the older ones and never the
        // last, so the log is not laid over the snapshot; back in place, it is)
        commit(vec![("t/last", "{}")], &[]).await?;
        let snapshots: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(store.list(Some(&object_store::path::Path::from(crate::kv::snapshot::DIR)))).await?;
        let mark: u64 = snapshots[0].location.as_ref().rsplit('-').next().unwrap().parse()?; // (the only one yet)
        let first = object_store::path::Path::from(format!("catalog/wal/{:020}.sst", mark + 1));
        let kept_file = store.get(&first).await?.bytes().await?;
        store.delete(&first).await?;
        assert!(opened().await?.is_none(), "a hole in the log after the mark");
        store.put(&first, kept_file.into()).await?;
        assert!(opened().await?.is_some(), "the file back");
        // (a second writer opens while the first still stands: its fence, an empty file, and its commit are laid over, also
        // over a snapshot the first writes late, fenced out and not knowing it)
        let second = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(opened().await?.expect("after a writer's open").scan(all(), false).await?, second.cat.kv.scan_whole(all()).await?, "a writer's open, its fence laid over");
        second.cat.commit(vec![("t/seconds".to_string(), b"{}".to_vec())], &["t/s0005".to_string()]).await?;
        second.cat.wait_durable(second.cat.committed()).await;
        assert!(writer.cat.snapshot(7).await?, "the first's late one");
        assert_eq!(opened().await?.expect("over a late snapshot").scan(all(), false).await?, second.cat.kv.scan_whole(all()).await?, "the second's commit is laid over the first's late snapshot");
        let _ = writer.cat.close().await; // (fenced out: its last flush is refused)
        // (more than `LOG_FILES` commits after the snapshot: the store is opened, not the snapshot)
        for i in 0..=crate::kv::slate::LOG_FILES {
            second.cat.commit(vec![(format!("t/more{i:03}"), b"{}".to_vec())], &[]).await?;
            second.cat.wait_durable(second.cat.committed()).await;
        }
        assert!(opened().await?.is_none(), "more than {} log files after it", crate::kv::slate::LOG_FILES);
        for round in 0..2 {
            second.cat.commit(vec![("t/round".to_string(), format!("{round}").into_bytes())], &[]).await?;
            second.cat.wait_durable(second.cat.committed()).await;
            assert!(second.cat.snapshot(7).await?, "round {round}: changed");
        }
        let kept: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(store.list(Some(&object_store::path::Path::from(crate::kv::snapshot::DIR)))).await?;
        assert_eq!(kept.len(), 2, "the newest two: {kept:?}");
        let read = opened().await?.expect("the newest");
        assert_eq!(read.scan(all(), false).await?, second.cat.kv.scan_whole(all()).await?, "as it stands now");
        second.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A read of the whole catalog (`Kv::scan_whole`: a node's catalog in memory as it starts) reads in large pieces,
    /// several at a time, and finds what a plain scan finds: over several flushed files, with entries changed and
    /// deleted in later ones, on the writer and on a follower that seeds from it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_whole_read_finds_what_a_scan_finds() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-whole-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let value = |i: usize, round: usize| format!("{{\"round\":{round},\"pad\":\"{}\"}}", "x".repeat(700 + i % 300)).into_bytes();
        let mut model = BTreeMap::new(); // (what the entries should be)
        for round in 0..4 {
            // (each round a flushed file of its own: the later ones change a third of the entries and delete a tenth)
            let puts: Vec<_> = (0..3000).filter(|i| round == 0 || i % 3 == round % 3).map(|i| (format!("t/w{i:05}"), value(i, round))).collect();
            let deletes: Vec<String> = (0..3000).filter(|i| round > 0 && i % 10 == round).map(|i| format!("t/w{i:05}")).collect();
            model.extend(puts.iter().map(|(k, v)| (k.clone(), Bytes::from(v.clone()))));
            for k in &deletes {
                model.remove(k);
            }
            writer.cat.commit(puts, &deletes).await?;
            writer.cat.checkpoint().await?;
        }
        let ours = |all: BTreeMap<String, Bytes>| all.into_iter().filter(|(k, _)| k.starts_with("t/w")).collect::<BTreeMap<_, _>>();
        let all = || b"".to_vec()..vec![0xff];
        let scanned = writer.cat.kv.scan(all(), false).await?;
        assert_eq!(writer.cat.kv.scan_whole(all()).await?, scanned, "the writer's whole read");
        let entries = ours(scanned);
        assert_eq!(entries, model, "each entry as its last change left it");

        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        assert!(reader.cat.mirror.load(Relaxed), "a streamed reader holds the whole catalog once it opens");
        let viewed = reader.cat.kv.scan(all(), false).await?;
        assert_eq!(reader.cat.kv.scan_whole(all()).await?, viewed, "the follower's whole read");
        let seeded: BTreeMap<String, Bytes> = reader.cat.overlay.lock().unwrap().iter().filter_map(|(k, (_, v))| v.clone().map(|v| (k.clone(), v))).collect();
        assert_eq!(seeded, viewed.into_iter().filter(|(k, _)| !k.starts_with("d/")).collect::<BTreeMap<_, _>>(), "what the follower seeded is its view");
        assert_eq!(ours(seeded), entries, "and the writer's entries");

        reader.cat.close().await?;
        writer.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A leader makes its catalog hooks' records whole from its catalog in memory (`keep_records`, `entries_under`): what
    /// it reads there is what its store holds, every write before included, and the records it keeps are those the
    /// store's entries make, a record no entry makes any more gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_keeps_its_records_from_its_catalog_in_memory() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-kept-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let hooks = catalog_hooks();
        assert!(!hooks.is_empty(), "the engine's folder records (`ddl::folder_hook`)");
        let entry = |i: usize| serde_json::json!({"folder": format!("f{}", i % 700), "shares": if i % 5 == 0 { vec![format!("s{i}")] } else { vec![] }}).to_string().into_bytes();
        for round in 0..3 {
            // (each round a flushed file of its own: the later ones move a third of the tables and drop an eleventh)
            let mut puts: Vec<_> = (0..2000).filter(|i| round == 0 || i % 3 == round).map(|i| (format!("t/k{i:05}"), entry(i + round))).collect();
            let deletes: Vec<String> = (0..2000).filter(|i| round > 0 && i % 11 == round).map(|i| format!("t/k{i:05}")).collect();
            if round == 0 { // (views and tasks: the records of who reads what, `ddl::depends_hook`)
                puts.extend((0..2000).map(|i| (format!("q/s{i:05}"), serde_json::json!({"sql": format!("SELECT * FROM t{i:05}")}).to_string().into_bytes())));
                puts.push(("v/mv".to_string(), br#"{"source": "t00001", "sql": "SELECT * FROM t00001 JOIN public.t00002 ON 1 = 1"}"#.to_vec()));
                puts.push(("k/feed".to_string(), br#"{"source": "t00003", "target": "feed", "sql": "SELECT * FROM t00003"}"#.to_vec()));
            }
            if round == 1 {
                puts.push(("dt/gone/7".to_string(), br#"{"meta": {"folder": "kept"}, "deleted": {}}"#.to_vec())); // (a dropped table, kept)
                puts.extend(hooks.iter().map(|h| (format!("{}stale/t/old", h.records), b"\"own\"".to_vec()))); // (no entry makes it now)
            }
            lake.cat.commit(puts, &deletes).await?;
            lake.cat.checkpoint().await?;
        }
        let next = *lake.cat.order.lock().await;
        lake.cat.durable.subscribe().wait_for(|d| *d + 1 >= next).await?; // (a write is acknowledged a moment before `durable` says so)
        for p in hooks.iter().flat_map(|h| (h.reads)(crate::registry::get()).into_iter().chain([h.records])) {
            assert!(lake.cat.in_memory(p, next), "{p}: a leader reads it in memory, every write before in it");
            assert_eq!(lake.cat.entries_under(p, next).await?, lake.cat.kv.scan_whole(range_of(p)).await?, "{p}: in memory as in the store");
        }
        assert!(!lake.cat.in_memory("d/", next), "inline data isn't in a leader's memory");
        assert!(!lake.cat.in_memory("t/", next + 1), "nor a write it hasn't committed");

        lake.cat.keep_records().await?;
        for h in hooks {
            let mut want = BTreeMap::new();
            for p in (h.reads)(crate::registry::get()) {
                for (k, v) in lake.cat.kv.scan(range_of(p), false).await? {
                    want.extend((h.derive)(&k, &v));
                }
            }
            let kept: BTreeMap<String, Vec<u8>> = lake.cat.kv.scan(range_of(h.records), false).await?.into_iter().map(|(k, v)| (k, v.to_vec())).collect();
            assert!(want.len() > 1500, "{}: {} records", h.name, want.len());
            assert_eq!(kept, want, "{}: the records the store's entries make", h.name);
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// Many segments' rows, read together: each segment's its own and in its order, whether it is a row, a big append of row
    /// slices (unpacked on several cores, the small ones done first) or two parts; some columns first, of which none is kept,
    /// then all of them, which the next read finds kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn segments_read_together_are_each_as_they_were_appended() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        let dir = std::env::temp_dir().join(format!("pondra-segments-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let rows = |from: i64, n: i64| {
            let texts = StringArray::from_iter_values((from..from + n).map(|i| format!("{:x}", i.wrapping_mul(-0x61c8_8646_80b5_83eb))));
            RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from_iter_values(from..from + n)) as ArrayRef), ("b", Arc::new(texts) as ArrayRef)])
        };
        let (mut want, mut segs) = (vec![], vec![]);
        for (i, parts) in [vec![1], vec![90_000], vec![2, 40_000], vec![], vec![3]].into_iter().enumerate() {
            let (n, mut bytes, mut placed, mut all) = (100 + i as u64, vec![], vec![], vec![rows(0, 0)?]);
            for len in parts {
                let part = rows(1_000_000 * n as i64 + bytes.len() as i64, len)?;
                let ipc = crate::log::encode_sliced(std::slice::from_ref(&part), |_| if len > 9 { 4 } else { 1 })?;
                placed.push((bytes.len() as u64, ipc.len() as u64, len as u64));
                bytes.extend(ipc);
                all.push(part);
            }
            lake.cat.commit(vec![(data_key(n), bytes)], &[]).await?;
            segs.push((n, Segment { parts: BTreeMap::from([("t".to_string(), placed)]), ..Default::default() }));
            want.push(datafusion::arrow::compute::concat_batches(&all[0].schema(), &all)?);
        }
        let segs: Vec<(u64, &Segment)> = segs.iter().map(|(n, s)| (*n, s)).collect();
        let b = Arc::new(want[0].schema().project(&[1])?);
        for (only, kept) in [(Some(&b), false), (None, true), (None, true), (Some(&b), true)] {
            let read = lake.segments_rows(&segs, "t", only).await?;
            for ((rows, want), (n, seg)) in read.iter().zip(&want).zip(&segs) {
                let columns: &[usize] = if only.is_some() && !kept { &[1] } else { &[0, 1] };
                let want = want.project(columns)?;
                assert_eq!(datafusion::arrow::compute::concat_batches(&want.schema(), rows.iter())?, want, "segment {n}");
                assert_eq!(lake.at_hand(*n, "t"), kept && !seg.parts["t"].is_empty(), "segment {n}");
            }
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A listed segment's inline rows can reach a reader a moment late, while its view is behind the
    /// commit number it has streamed (a new writer opening the lake): the read waits for them. A writer's
    /// miss is an error at once (`Catalog::inline`; a reader's after 10 s, which no test waits out).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listed_segment_waits_for_its_inline_rows() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let dir = std::env::temp_dir().join(format!("pondra-inline-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        writer.cat.commit(vec![("t/x".into(), b"1".to_vec())], &[]).await?;
        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        assert!(reader.cat.mirror.load(Relaxed), "a streamed reader holds the whole catalog once it opens");

        // The next commit, streamed to the reader with its segment and inline rows.
        let batch = RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)])?;
        let ipc = crate::log::encode_ipc(&[batch])?;
        let n = writer.cat.committed() + 1;
        let seg = Segment { parts: BTreeMap::from([("t".to_string(), vec![(0, ipc.len() as u64, 3)])]), ..Default::default() };
        let streamed = vec![
            (seg_key(n), Bytes::from(json(&seg))),
            (data_key(n), Bytes::from(ipc.clone())),
            ("n".to_string(), Bytes::from(json(&(n + 1)))),
            ("c".to_string(), Bytes::from(json(&n))),
        ];
        reader.cat.apply(&Delta { id: n, puts: streamed, deletes: vec![] });

        // Commit n reaches the writer's next flush without its inline rows, so the reader's view takes
        // its commit number and not the rows.
        writer.cat.commit(vec![("t/y".into(), b"2".to_vec())], &[]).await?;
        writer.cat.checkpoint().await?;
        let since = Instant::now();
        while reader.cat.view_now().await? < n {
            anyhow::ensure!(since.elapsed() < Duration::from_secs(10), "the reader's view never reached commit {n}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        reader.cat.refresh().await?; // (the streamed copy of `d/n` goes: the view has its commit)
        assert!(reader.cat.get_raw(&data_key(n)).await?.is_none(), "the view holds no inline rows of commit {n} yet");

        // The rows land 300 ms later. The read below starts first, so it has to wait for them.
        let late = writer.clone();
        let before = Instant::now();
        let landing = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            late.cat.commit(vec![(data_key(n), ipc.clone())], &[]).await?;
            late.cat.checkpoint().await
        });
        let rows = reader.segment_rows(n, &seg, "t").await?;
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 3, "the segment's rows, once they arrive");
        assert!(before.elapsed() >= Duration::from_millis(300), "the read answered before its rows were written");
        landing.await??;

        // A writer has the whole catalog: its miss is an error at once.
        let quick = Instant::now();
        let miss = writer.cat.inline(&data_key(999_999)).await.unwrap_err();
        assert_eq!(miss.to_string(), "missing inline segment 999999");
        assert!(quick.elapsed() < Duration::from_secs(1), "a writer's miss waited");

        reader.cat.close().await?;
        writer.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}

mod entries {
    use crate::lists::{Lists, Rows};
    use crate::registry::{Extension, Registry};
    use serde_json::Value;

    /// This build with each entry template: the registry the lists are read from.
    fn registry() -> Registry {
        let mut exts: Vec<&dyn Extension> = crate::built_in().extensions.to_vec();
        exts.push(&crate::entry_templates::TEMPLATES);
        Registry::build(&exts)
    }

    /// The rows of the list `name` in `r`, as its build gives them.
    fn list_rows(r: &Registry, name: &str) -> Vec<Value> {
        let list = r.section::<Lists>().all().iter().find(|l| l.name == name).unwrap_or_else(|| panic!("pondra.{name} is listed"));
        let Rows::Built(rows) = list.rows else { panic!("pondra.{name} is the build's") };
        rows(r)
    }

    /// The rows `agent:functions` (the agent guide) selects: an extension's, not refused, not `pondra_`-named.
    fn own(f: &Value) -> bool {
        f["refused"].is_null() && !matches!(f["source"].as_str(), Some("datafusion" | "postgres" | "spark")) && !f["name"].as_str().is_some_and(|n| n.starts_with("pondra_"))
    }

    /// One file and one register line reach every list: each template's entry is a row of its list with what its template
    /// says, and passes the filters the generated tables select by (`agent:functions`, `statements:all`).
    #[test]
    fn one_file_and_one_register_line_reach_every_list() {
        let r = registry();
        let functions = list_rows(&r, "functions");
        let f = functions.iter().find(|f| f["name"] == "template_double").expect("the function template is listed");
        assert_eq!((f["kind"].as_str(), f["source"].as_str()), (Some("scalar"), Some("entry_templates")), "{f}");
        assert_eq!(f["about"], crate::entry_templates::function::ABOUT, "{f}");
        assert_eq!(f["example"], crate::entry_templates::function::EXAMPLE, "{f}");
        assert!(own(f), "{f} is in the agent guide's functions");

        let formats = list_rows(&r, "file_formats");
        let t = formats.iter().find(|t| t["name"] == "template").expect("the file format template is listed");
        let parquet = formats.iter().find(|t| t["name"] == "parquet").expect("Parquet is listed");
        assert_eq!((t["ending"].as_str(), t["about"].as_str()), (Some("template"), Some(crate::entry_templates::file_format::ABOUT)), "{t}");
        for flag in ["late_rows", "key_lookups", "hot_tier", "row_ids", "split_files"] {
            assert_eq!(t[flag], parquet[flag], "{flag}: the template's is Parquet's, as it delegates");
        }

        #[cfg(feature = "lake")]
        {
            let statements = list_rows(&r, "statements");
            let s = statements.iter().find(|s| s["statement"] == "TEMPLATE NOTE").expect("the statement template is listed");
            assert_eq!((s["extension"].as_str(), s["about"].as_str(), s["example"].as_str()), (Some("entry_templates"), Some(crate::entry_templates::statement::ABOUT), Some(crate::entry_templates::statement::EXAMPLE)), "{s}");
            assert!(s["refused"].is_null(), "{s} is taken, so on statements:all's page");
        }
    }

    /// Each template's first doc line says where its register line goes, so a copy is one file and one line.
    #[test]
    fn each_kinds_template_says_where_its_line_goes() {
        for (name, text) in [
            ("function.rs", include_str!("entry_templates/function.rs")),
            ("file_format.rs", include_str!("entry_templates/file_format.rs")),
            ("statement.rs", include_str!("entry_templates/statement.rs")),
        ] {
            let first = text.lines().next().unwrap_or("");
            assert!(first.starts_with("//!") && first.contains("register line"), "{name}: its first doc line says where its register line goes: {first}");
        }
    }

    /// Every setting of this build but a test's says what it is, in `pondra.settings`: its topic, and an about of one line
    /// (no newline, at most 300 chars). A set by Pondra is a starter's, or one `serve`, `sql` or `connect` sets.
    #[test]
    fn every_setting_says_what_it_is() {
        let rows = list_rows(&registry(), "settings");
        assert!(rows.len() > 150, "the build's settings are listed: {}", rows.len());
        for row in rows.iter().filter(|x| x["who"] != "test") {
            let name = row["name"].as_str().unwrap_or_default();
            let about = row["about"].as_str().unwrap_or_default();
            assert!(row["topic"].is_string(), "{name} has no topic");
            assert!(!about.is_empty() && !about.contains('\n') && about.chars().count() <= 300, "{name} says {about:?}");
            if row["topic"] == "set_by_pondra" {
                assert!(row["who"] == "starter" || matches!(row["variable"].as_str(), Some("PONDRA_ACK" | "PONDRA_REPLICAS" | "PONDRA_LAUNCHER" | "PONDRA_TRIES")), "{name} is told as set by Pondra");
            }
        }
    }
}
