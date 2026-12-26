//! A statement's form: its text with the literals taken out. An application sends one statement again and again with other values, so
//! what is worked out from a text and not from its values is worked out once for all the texts of its form, and kept in one place
//! (`Forms`): a write that says only names, literals and operators, as the statement it is (`write`: no front and no parse for the
//! next one), the key its WHERE names (`asks`), and the sum its SET makes of a row (`sum`).

use crate::rules::fit;
use crate::serve::{schema_bytes, Asked, Rest};
use crate::store::{Lake, TableMeta};
use crate::write::Stmt;
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, NullArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator as Op, Expr, Statement, UnaryOperator, Value};
use crate::ledger::ByteLru;
use std::sync::{Arc, Mutex, Weak};

/// The longest text a form is made of: past it a statement's values are most of it, and its parse is no part worth keeping.
const LONGEST: usize = 4096;

/// A text's form: the text with each number and plain string literal taken out (`\u{1}n` for a number, `\u{1}s` for a
/// string), and each literal's text in order. Two texts of one form parse to the same tree but for their literals' values,
/// so what is worked out for one serves the other. The kind of each literal is in the form; a LIMIT's and an OFFSET's
/// number stays as written, since whether the row is answered is its to say (`serve::Point`), and so does a `SELECT 1`'s, the answer. This is an allow
/// list, and conservative: None for anything it doesn't read as plain SQL (a `$`, a comment, a backtick, a `;`, a
/// backslash, a non-ASCII byte outside quotes), so such a text is parsed as before. It is its own pass over the bytes,
/// not `text::tokens`: a pass over a short text's bytes costs far less than the tokenizer, which the profile names
/// inside the parse's 9.5 µs. The tests tie it to the tokenizer.
pub(crate) fn form(sql: &str) -> Option<(String, Vec<&str>)> {
    if sql.len() > LONGEST || sql.bytes().any(|b| b == 1 || b == b'\\') {
        return None;
    }
    let b = sql.as_bytes();
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let pages = |before: &[u8]| {
        let word = before.trim_ascii_end();
        [&b"limit"[..], b"offset", b"select"].iter().any(|w| word.len() >= w.len() && word[word.len() - w.len()..].eq_ignore_ascii_case(w))
    };
    let (mut out, mut lits, mut copied, mut i) = (String::with_capacity(sql.len()), vec![], 0, 0);
    while i < b.len() {
        match b[i] {
            b'\'' => {
                if i > 0 && ident(b[i - 1]) {
                    return None; // (E'…', N'…', B'…', X'…': not a plain string)
                }
                let end = i + 1 + b.get(i + 1..)?.iter().position(|&c| c == b'\'')?;
                if b.get(end + 1) == Some(&b'\'') {
                    return None; // (an escaped quote, `'a''b'`)
                }
                out.push_str(sql.get(copied..i)?);
                out.push_str("\u{1}s");
                lits.push(sql.get(i + 1..end)?);
                i = end + 1;
                copied = i;
            }
            b'"' => i = i + 1 + b.get(i + 1..)?.iter().position(|&c| c == b'"')? + 1, // (a quoted name: its digits are no literal)
            b'0'..=b'9' if i > 0 && ident(b[i - 1]) => i += 1, // (a digit in a name: `t1`, `a_3`)
            b'0'..=b'9' if i > 0 && b[i - 1] == b'.' => return None, // (`.5`)
            b'0'..=b'9' => {
                let end = i + b[i..].iter().take_while(|c| c.is_ascii_digit()).count();
                if b.get(end).is_some_and(|&c| c == b'.' || ident(c)) {
                    return None; // (`1.5`, `1e3`, `0x1F`, `5abc`)
                }
                if pages(&b[..i]) {
                    i = end;
                    continue;
                }
                out.push_str(sql.get(copied..i)?);
                out.push_str("\u{1}n");
                lits.push(sql.get(i..end)?);
                i = end;
                copied = i;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => return None, // (a comment; a sign or a minus stays in the form, its number a literal)
            c if ident(c) || matches!(c, b' ' | b'\t' | b'\n' | b'\r' | b'=' | b',' | b'.' | b'(' | b')' | b'*' | b'+' | b'-' | b'<' | b'>' | b'!') => i += 1,
            _ => return None,
        }
    }
    out.push_str(sql.get(copied..)?);
    Some((out, lits))
}

/// A form with `lits`, the next of them for each literal it had, in place again.
fn filled<'a>(form: &str, lits: &mut impl Iterator<Item = &'a str>) -> Option<String> {
    let mut parts = form.split('\u{1}');
    let mut out = String::with_capacity(form.len() + 16);
    out.push_str(parts.next()?);
    for part in parts {
        let lit = lits.next()?;
        match part.split_at_checked(1)? {
            ("n", rest) => out.extend([lit, rest]),
            (_, rest) => out.extend(["'", lit, "'", rest]),
        }
    }
    Some(out)
}

/// What a lake keeps by its texts' forms: the newest 1024, each charged to the lake's line (`cache_bytes{cache="forms"}`).
pub(crate) struct Forms(Arc<Mutex<ByteLru<String, Kept>>>);

#[derive(Clone)]
enum Kept {
    /// A write, each literal of its parts' texts taken out. None: a statement of this form is read each time.
    Write(Option<Arc<Stmt>>),
    /// What a WHERE asks of a table, as the table's entry was, which literal each of its values is (`asks`), and whether to look for the
    /// rows of one that doesn't name a key.
    Asks(Weak<TableMeta>, Arc<(Asked, Vec<usize>)>, Arc<Rest>),
    /// A SET's sum over rows of the first schema, planned over the second, which has a column for each literal too. None: SQL's.
    Sum(SchemaRef, Option<(SchemaRef, Arc<dyn PhysicalExpr>)>),
}

impl crate::lake_state::LakeState for Forms {
    const NAME: &'static str = "forms";
    const ABOUT: &'static str = "what was read of writes, their keys and their sums, by their text's form (its literals taken out), so one that differs only in its values is not read again";

    fn make() -> Self { Forms(Arc::new(Mutex::new(ByteLru::new(usize::MAX).with_count(1024)))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self.0.clone()) }
}

impl Forms {
    fn get(&self, key: &str) -> Option<Kept> { self.0.lock().unwrap().get(key).cloned() }

    /// `more`: what `kept` holds besides what its text bounds.
    fn put(&self, key: String, kept: Kept, more: usize) {
        let bytes = 256 + 3 * key.len() + more;
        let left = self.0.lock().unwrap().put(key, kept, bytes);
        drop(left); // (after the lock)
    }
}

/// What is known of a statement's text before it is read.
pub(crate) enum Known {
    /// It is this write: one of its form was read before.
    Write(Stmt),
    /// None of its form was: the first is read, and kept (`keep`).
    New,
    /// It is read as any statement is.
    Read,
}

/// The write that `sql` is, one statement, if one of its form was read before (`keep`).
pub(crate) fn write(lake: &Lake, sql: &str) -> Result<Known> {
    if !crate::statement::writes_rows(sql) {
        return Ok(Known::Read);
    }
    let Some((form, lits)) = form(sql).filter(|(_, lits)| lits.iter().all(|l| crate::pg_casts::read_as_written(l))) else { return Ok(Known::Read) };
    Ok(match lake.state::<Forms>()?.get(&form) {
        Some(Kept::Write(Some(stmt))) => refilled(&stmt, &lits).map_or(Known::Read, Known::Write),
        Some(_) => Known::Read,
        None => Known::New,
    })
}

/// Keeps what `sql`, a `New` one, was read as, for the next of its form: the write it parses to, where the front left it as it came
/// (`as_it_came`) and what it says is its form's alone (`plain`). Any other is kept as one that is read each time.
pub(crate) fn keep(lake: &Lake, sql: &str, as_it_came: bool) -> Result<()> {
    let Some((form, lits)) = form(sql) else { return Ok(()) };
    let stmt = (as_it_came && plain_write(sql)).then(|| crate::write::parse(sql)).flatten().and_then(|stmt| emptied(&stmt, &lits));
    lake.state::<Forms>()?.put(form, Kept::Write(stmt.map(Arc::new)), 0);
    Ok(())
}

/// Is `sql` an UPDATE, a DELETE or an INSERT … VALUES of `plain` expressions alone?
fn plain_write(sql: &str) -> bool {
    let Ok(stmts) = crate::parsed::generic(sql) else { return false };
    let one = |t: &ast::TableWithJoins| t.joins.is_empty() && matches!(t.relation, ast::TableFactor::Table { args: None, version: None, .. });
    match stmts.as_slice() {
        [Statement::Update(u)] => one(&u.table) && u.from.is_none() && u.returning.is_none() && u.assignments.iter().all(|a| plain(&a.value)) && u.selection.as_ref().is_none_or(plain),
        [Statement::Delete(d)] => d.using.is_none() && d.returning.is_none() && d.selection.as_ref().is_none_or(plain),
        [Statement::Insert(i)] => {
            let rows = i.source.as_ref().filter(|q| q.with.is_none()).and_then(|q| crate::rules::rows::values_of(q));
            i.on.is_none() && i.returning.is_none() && rows.is_some_and(|v| v.rows.iter().flat_map(|r| r.iter()).all(|e| plain(e) || is_now(e)))
        }
        _ => false,
    }
}

/// Does `e` say only what operators make of names and literals: no call, no cast, no query, nothing a name in the catalog or a
/// literal's own words could make another expression of?
fn plain(e: &Expr) -> bool {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Value(v) => matches!(v.value, Value::Number(_, false) | Value::SingleQuotedString(_) | Value::Boolean(_) | Value::Null),
        Expr::Nested(e) | Expr::IsNull(e) | Expr::IsNotNull(e) | Expr::IsTrue(e) | Expr::IsFalse(e) => plain(e),
        Expr::UnaryOp { op: UnaryOperator::Plus | UnaryOperator::Minus | UnaryOperator::Not, expr } => plain(expr),
        Expr::BinaryOp { left, op: Op::Plus | Op::Minus | Op::Multiply | Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq | Op::And | Op::Or, right } => plain(left) && plain(right),
        Expr::InList { expr, list, .. } => plain(expr) && list.iter().all(plain),
        _ => false,
    }
}

/// The statement's own time, as SQL's words say it (no call a routine could answer: they take no parentheses).
fn is_now(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && ["current_timestamp", "current_date", "localtimestamp"].iter().any(|w| f.name.to_string().eq_ignore_ascii_case(w)))
}

/// `stmt` with each literal of its parts taken out, when they are `lits`, the text's own, in its order. None: another statement.
fn emptied(stmt: &Stmt, lits: &[&str]) -> Option<Stmt> {
    let mut left = lits.iter();
    let out = parts(stmt, &mut |text| {
        let (form, of) = form(text)?;
        of.iter().all(|l| left.next() == Some(l)).then_some(form)
    })?;
    left.next().is_none().then_some(out)
}

/// `stmt`, whose literals are taken out, with `lits` in their places.
fn refilled(stmt: &Stmt, lits: &[&str]) -> Option<Stmt> {
    let mut lits = lits.iter().copied();
    parts(stmt, &mut |form| filled(form, &mut lits))
}

/// `stmt`, an UPDATE, a DELETE or an INSERT, with the text of each of its parts as `f` gives it, in the order its text has them.
fn parts(stmt: &Stmt, f: &mut dyn FnMut(&str) -> Option<String>) -> Option<Stmt> {
    let each = |e: &Option<String>, f: &mut dyn FnMut(&str) -> Option<String>| match e {
        Some(e) => f(e).map(Some),
        None => Some(None),
    };
    Some(match stmt {
        Stmt::Update(t, set, cond) => {
            let set = set.iter().map(|(c, e)| Some((c.clone(), f(e)?))).collect::<Option<_>>()?;
            Stmt::Update(t.clone(), set, each(cond, f)?)
        }
        Stmt::Delete(t, cond) => Stmt::Delete(t.clone(), each(cond, f)?),
        Stmt::Insert(t, rows) => Stmt::Insert(t.clone(), f(rows)?),
        Stmt::InsertInto(t, columns, rows) => Stmt::InsertInto(t.clone(), columns.clone(), f(rows)?),
        _ => return None,
    })
}

/// What `cond` asks of `meta`'s table, `name` in the lake, as `read` reads it: read once for the condition's form while the table's entry
/// is the same, where each value it names is one of its literals (`Asked::slots`). With it, the form's `Rest`.
pub(crate) fn asks(lake: &Lake, meta: &Arc<TableMeta>, name: &str, cond: &str, read: impl FnOnce() -> Option<Asked>) -> Result<Option<(Asked, Arc<Rest>)>> {
    let Some((form, lits)) = form(cond).filter(|(_, lits)| !lits.is_empty()) else { return Ok(read().map(|asked| (asked, Default::default()))) };
    let (forms, key) = (lake.state::<Forms>()?, format!("{name}\u{2}{form}"));
    let mut rest = Arc::new(Rest::default());
    if let Some(Kept::Asks(of, kept, had)) = forms.get(&key) {
        if std::ptr::eq(of.as_ptr(), Arc::as_ptr(meta)) {
            return Ok(kept.0.refilled(meta, &kept.1, &lits).map(|asked| (asked, had)));
        }
        rest = had; // (each fold gives the table another entry: a look that gave up before one likely would after it)
    }
    let Some(asked) = read() else { return Ok(None) };
    if let Some(slots) = asked.slots(meta, &lits) {
        let more = asked.bytes(meta) + std::mem::size_of_val(&slots[..]) + std::mem::size_of::<Rest>();
        forms.put(key, Kept::Asks(Arc::downgrade(meta), Arc::new((asked.clone(), slots)), rest.clone()), more);
    }
    Ok(Some((asked, rest)))
}

/// The value `expr` is for each of `n` rows, when it is a literal alone, as `fit::evaluate_in` works it out: a whole number, a string, a
/// boolean or NULL. None: another expression, or a literal SQL reads (an escape, a number of more digits than a BIGINT holds).
pub(crate) fn literal(expr: &str, n: usize) -> Option<ArrayRef> {
    let digits = expr.strip_prefix('-').unwrap_or(expr);
    Some(match expr {
        _ if (1..=18).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit()) => Arc::new(Int64Array::from(vec![expr.parse::<i64>().ok()?; n])),
        "NULL" => Arc::new(NullArray::new(n)),
        "true" | "false" => Arc::new(BooleanArray::from(vec![expr == "true"; n])),
        _ => {
            let text = expr.strip_prefix('\'')?.strip_suffix('\'')?;
            if text.contains(['\'', '\\']) {
                return None;
            }
            Arc::new(StringArray::from(vec![text; n]))
        }
    })
}

/// A SET's sum over `rows` of table `name`: what `+`, `-` and `*` make of its numbers and whole-number literals (`n + 5`, `stock - 1`,
/// `a - b`), as `fit::evaluate_in` works it out, but planned once for its form with a column in each literal's place. None: another
/// expression, or one whose rows it refuses (a number out of range): SQL works it out, or says what is wrong.
pub(crate) fn sum(lake: &Lake, name: &str, rows: &RecordBatch, expr: &str) -> Result<Option<ArrayRef>> {
    let Some((form, lits)) = form(expr) else { return Ok(None) };
    let (forms, key) = (lake.state::<Forms>()?, format!("{name}\u{3}{form}"));
    let kept = match forms.get(&key) {
        Some(Kept::Sum(of, kept)) if of == rows.schema() => kept,
        _ => {
            let kept = summed(name, &rows.schema(), &form, lits.len()).ok().flatten();
            let more = schema_bytes(&rows.schema()) + kept.as_ref().map_or(0, |(s, _)| schema_bytes(s));
            forms.put(key, Kept::Sum(rows.schema(), kept.clone()), more);
            kept
        }
    };
    let Some((schema, plan)) = kept else { return Ok(None) };
    let Some(given) = lits.iter().map(|l| literal(l, rows.num_rows())).collect::<Option<Vec<_>>>() else { return Ok(None) };
    let columns = rows.columns().iter().cloned().chain(given).collect();
    let value = plan.evaluate(&RecordBatch::try_new(schema, columns)?).and_then(|v| v.into_array(rows.num_rows()));
    Ok(value.ok())
}

/// `sum`'s plan for the expression of `form` over rows of `schema`, with the rows it reads: `schema`'s columns, then a BIGINT for each
/// of its `n` literals. None: it is more than sums of numbers.
fn summed(name: &str, schema: &SchemaRef, form: &str, n: usize) -> Result<Option<(SchemaRef, Arc<dyn PhysicalExpr>)>> {
    use datafusion::common::{DFSchema, TableReference};
    // (each literal's column, by a name of a mark: SQL works out an expression or a table that has the mark in a name too)
    if form.contains('\u{2}') || schema.fields().iter().any(|f| f.name().starts_with('\u{2}')) {
        return Ok(None);
    }
    let named = (0..n).fold(form.to_string(), |text, i| text.replacen("\u{1}n", &format!("\"\u{2}{i}\""), 1));
    let sums = |e: &Expr| -> bool {
        fn sums(e: &Expr) -> bool {
            match e {
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
                Expr::Nested(e) | Expr::UnaryOp { op: UnaryOperator::Minus, expr: e } => sums(e),
                Expr::BinaryOp { left, op: Op::Plus | Op::Minus | Op::Multiply, right } => sums(left) && sums(right),
                _ => false,
            }
        }
        sums(e)
    };
    if named.contains('\u{1}') || !sums(&crate::parsed::expression(&named)?) {
        return Ok(None);
    }
    let literals = Schema::new((0..n).map(|i| Field::new(format!("\u{2}{i}"), DataType::Int64, false)).collect::<Vec<_>>());
    let (of, table) = crate::text::split(name);
    let mut over = DFSchema::try_from_qualified_schema(TableReference::partial(of, table), schema)?;
    over.merge(&DFSchema::try_from(literals)?);
    let all = Arc::new(over.as_arrow().clone());
    let Some(plan) = fit::planned(crate::defaults::base(), &over, &named, crate::clock::wall())? else { return Ok(None) };
    let numbers = datafusion::physical_expr::utils::collect_columns(&plan).iter().all(|c| {
        let t = all.field(c.index()).data_type();
        t.is_integer() || t.is_floating() || t.is_decimal()
    });
    Ok(numbers.then_some((all, plan)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `form` takes each number and plain string literal out, in order, and says None for any text it doesn't read as plain
    /// SQL: each None case is one a comment, a dollar, an escape or a number's shape would change.
    #[test]
    fn a_text_is_its_form_with_its_literals_taken_out() {
        assert_eq!(form("SELECT v FROM k WHERE id = 48213"), Some(("SELECT v FROM k WHERE id = \u{1}n".into(), vec!["48213"])));
        assert_eq!(form("SELECT v FROM k WHERE name = 'ab c'"), Some(("SELECT v FROM k WHERE name = \u{1}s".into(), vec!["ab c"])));
        assert_eq!(form("SELECT t1, \"col 2\", a_3 FROM k WHERE id = 7"), Some(("SELECT t1, \"col 2\", a_3 FROM k WHERE id = \u{1}n".into(), vec!["7"])));
        assert_eq!(form("SELECT v FROM k WHERE a = 1 AND b = 'x'").map(|(_, l)| l), Some(vec!["1", "x"]));
        assert_eq!(form("UPDATE k SET n = n + -12, m = m-3 WHERE id = -5"), Some(("UPDATE k SET n = n + -\u{1}n, m = m-\u{1}n WHERE id = -\u{1}n".into(), vec!["12", "3", "5"])), "a sign is the form's");
        assert_eq!(form("SELECT v FROM k WHERE id IS NULL"), Some(("SELECT v FROM k WHERE id IS NULL".into(), vec![])));
        let long = format!("SELECT v FROM k WHERE id = 1 {}", "x".repeat(4096));
        let none = ["SELECT v FROM k WHERE id = $1", "SELECT v FROM k WHERE n = 'a''b'", "SELECT v FROM k WHERE n = E'x'", "SELECT v FROM k WHERE id = 1.5",
                    "SELECT v FROM k WHERE id = 1e3", "SELECT v FROM k WHERE id = 0x1F", "SELECT v FROM k WHERE id = .5",
                    "SELECT v FROM k WHERE id = 5 -- c", "SELECT v FROM k WHERE id = 5; SELECT 1", "SELECT v FROM k WHERE id = 5 /* c */", "SELECT v FROM k WHERE `id` = 5",
                    "SELECT v FROM k WHERE id = 5::int", "SELECT v FROM k WHERE n = 'x", "SELECT v FROM k WHERE \"n = 'x'", "SELECT v FROM k WHERE id = 1 AND \"x",
                    "SELECT v FROM k WHERE id = 5\\", long.as_str(), "SELECT v FROM k WHERE id = 1 é"];
        for sql in none {
            assert_eq!(form(sql), None, "{sql:.60}");
        }
    }

    /// `form`'s literals are the tokenizer's: for each text it reads, the number and string tokens are its literals, in order.
    #[test]
    fn a_forms_literals_are_the_tokenizers() {
        use datafusion::sql::sqlparser::tokenizer::Token;
        let texts = ["SELECT v FROM k WHERE id = 48213", "SELECT v FROM k WHERE name = 'ab c'", "SELECT t1, \"col 2\", a_3 FROM k WHERE id = 7",
                     "SELECT v FROM k WHERE a = 1 AND b = 'x' AND c = 22", "SELECT v FROM k WHERE id = (5)", "SELECT v FROM k WHERE id = 5*1 AND w = 'a b'",
                     "UPDATE k SET n = n + -12, m = m-3, w = 'é' WHERE id = -5 AND a<>7 AND b >= 8", "INSERT INTO k VALUES (1, NULL, 'x'), (-2, true, '')"];
        for sql in texts {
            let (_, lits) = form(sql).unwrap_or_else(|| panic!("{sql}: a form"));
            let toks = crate::text::tokens(sql).unwrap();
            let got: Vec<&str> = toks.toks.iter().filter_map(|t| match t {
                Token::Number(n, _) => Some(n.as_str()),
                Token::SingleQuotedString(s) => Some(s.as_str()),
                _ => None,
            }).collect();
            assert_eq!(got, lits, "{sql}");
        }
    }

    async fn lake() -> Arc<Lake> { Lake::open(&format!("memory://forms-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap() }

    /// All that a write says.
    fn said(stmt: &Stmt) -> String {
        match stmt {
            Stmt::Update(t, set, cond) => format!("update {t} {set:?} {cond:?}"),
            Stmt::Delete(t, cond) => format!("delete {t} {cond:?}"),
            Stmt::Insert(t, rows) => format!("insert {t} {rows}"),
            Stmt::InsertInto(t, columns, rows) => format!("insert {t} {columns:?} {rows}"),
            _ => panic!("another statement"),
        }
    }

    /// A write of a form kept is the statement its own text parses to: its names as they are, and each of its values in its place.
    #[tokio::test]
    async fn a_write_of_a_form_kept_is_what_its_text_parses_to() -> Result<()> {
        let lake = lake().await;
        let texts = [
            ["UPDATE k SET n = n + 5 WHERE id = 7", "UPDATE k SET n = n + 120 WHERE id = 48213"],
            ["UPDATE s.k SET n = n + -5, \"W x\" = 'a' WHERE id = 7 AND v = 3", "UPDATE s.k SET n = n + -6, \"W x\" = '' WHERE id = 1 AND v = 9999999999999999999999"],
            ["UPDATE k SET n = NULL, b = true, w = 'x' WHERE id IN (1, 2) AND NOT b", "UPDATE k SET n = NULL, b = true, w = 'é ;-- x' WHERE id IN (2, 1) AND NOT b"],
            ["DELETE FROM k WHERE id = 1 AND w IS NULL OR n < 3", "DELETE FROM k WHERE id = 20 AND w IS NULL OR n < 0"],
            ["INSERT INTO k (id, w, at) VALUES (1, 'a', CURRENT_TIMESTAMP)", "INSERT INTO k (id, w, at) VALUES (22, 'b c', CURRENT_TIMESTAMP)"],
            ["INSERT INTO k VALUES (1, -2, DEFAULT), (3, 4, 'x')", "INSERT INTO k VALUES (10, -20, DEFAULT), (30, 40, 'y')"],
        ];
        for [first, next] in texts {
            assert!(matches!(write(&lake, first)?, Known::New), "{first}");
            keep(&lake, first, true)?;
            for sql in [first, next] {
                let Known::Write(stmt) = write(&lake, sql)? else { panic!("{sql}: kept") };
                assert_eq!(said(&stmt), said(&crate::write::parse(sql).unwrap()), "{sql}");
            }
        }
        Ok(())
    }

    /// What a form doesn't say alone is read each time: a call, a cast or a query, an upsert, a text the front changed, and a string some
    /// column reads otherwise than as written, which is no reason to read the next of its form.
    #[tokio::test]
    async fn a_write_whose_form_does_not_say_all_of_it_is_read_each_time() -> Result<()> {
        let lake = lake().await;
        let each = ["UPDATE k SET n = abs(n) WHERE id = 7", "UPDATE k SET w = '2024-01-01'::date WHERE id = 7", "UPDATE k SET n = (SELECT 5) WHERE id = 7", "UPDATE k SET n = 1 FROM j WHERE k.id = 7",
                    "UPDATE k SET n = 1 WHERE id = 7 RETURNING n", "UPDATE k SET n = CASE WHEN n = 1 THEN 2 END WHERE id = 7", "DELETE FROM k USING j WHERE k.id = 7", "INSERT INTO k VALUES (1) ON CONFLICT DO NOTHING",
                    "INSERT INTO k SELECT 1", "INSERT INTO k VALUES (now(), 1)", "WITH a AS (SELECT 1) DELETE FROM k WHERE id = 7", "UPDATE k SET w = w || 'x' WHERE id = 7"];
        for sql in each {
            if let Known::New = write(&lake, sql)? {
                keep(&lake, sql, true)?;
            }
            assert!(matches!(write(&lake, sql)?, Known::Read), "{sql}");
        }
        keep(&lake, "UPDATE k SET a = 1 WHERE id = 7", false)?;
        assert!(matches!(write(&lake, "UPDATE k SET a = 2 WHERE id = 7")?, Known::Read), "the front changed it");
        for odd in ["{\"a\": 1}", "1e2", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"] {
            assert!(matches!(write(&lake, &format!("UPDATE k SET w = '{odd}' WHERE id = 7"))?, Known::Read), "{odd}");
        }
        assert!(matches!(write(&lake, "UPDATE k SET w = 'x' WHERE id = 7")?, Known::New));
        assert!(matches!(write(&lake, "SELECT v FROM k WHERE id = 7")?, Known::Read));
        Ok(())
    }

    /// A literal and a sum are what `fit::evaluate_in` works out for them, of every type of number, and one it refuses is refused.
    #[tokio::test]
    async fn a_literal_and_a_sum_are_what_planning_them_gives() -> Result<()> {
        use datafusion::common::{DFSchema, TableReference};
        let lake = lake().await;
        let columns = [("i", DataType::Int32), ("b", DataType::Int64), ("s", DataType::Int16), ("f", DataType::Float64), ("r", DataType::Float32), ("d", DataType::Decimal128(10, 2)), ("w", DataType::Utf8), ("t", DataType::Date32)];
        let schema = Arc::new(Schema::new(columns.iter().map(|(n, t)| Field::new(*n, t.clone(), true)).collect::<Vec<_>>()));
        let text = |v: [&str; 8]| RecordBatch::try_new(schema.clone(), v.iter().zip(&columns).map(|(v, (_, t))| {
            let v: ArrayRef = Arc::new(StringArray::from(vec![(!v.is_empty()).then_some(*v)]));
            datafusion::arrow::compute::cast(&v, t).unwrap()
        }).collect()).unwrap();
        let rows = [text(["5", "9223372036854775800", "7", "1.5", "2.5", "12.34", "x", "2024-01-01"]), text(["", "", "", "", "", "", "", ""])];
        let named = DFSchema::try_from_qualified_schema(TableReference::partial("public", "k"), &schema)?;
        let planned = |rows: &RecordBatch, e: &str| fit::evaluate_in(crate::defaults::base(), rows, &named, e, crate::clock::wall()).ok().flatten();
        for e in ["i + 5", "i - 5", "i * 3 + 1", "b + 7", "b + 8", "s + 1", "f * 2", "r - 1", "d + 5", "d * 2", "i + -5", "-i", "k.i + b", "(i + 2) * (s - 1)", "i + 999999999999999999", "d - i", "i"] {
            for rows in &rows {
                let sum = sum(&lake, "k", rows, e)?;
                assert_eq!(sum, planned(rows, e), "{e}");
                assert!(sum.is_some() || e == "b + 8", "{e}");
            }
        }
        for e in ["t + 1", "w + 1", "abs(i)", "i / 2", "i + 9999999999999999999", "i + 1.5", "i + '5'", "i = 5", "nope + 1"] {
            assert_eq!(sum(&lake, "k", &rows[0], e)?, None, "{e}: SQL's");
        }
        for e in ["5", "-5", "0", "007", "'x'", "''", "'a b é'", "NULL", "true", "false"] {
            assert_eq!(literal(e, 1), planned(&rows[0], e), "{e}");
        }
        for e in ["9999999999999999999", "1.5", "'a''b'", "'a\\b'", "E'x'", "- 5", "DEFAULT", "i", "'a' || 'b'", "-"] {
            assert_eq!(literal(e, 1), None, "{e}: SQL's");
        }
        // (a name with the mark the literals' columns are named by is another's: SQL's)
        assert_eq!(sum(&lake, "k", &rows[0], "\"\u{2}0\" + 3")?, None);
        let marked = RecordBatch::try_from_iter([("\u{2}0", Arc::new(Int64Array::from(vec![1])) as ArrayRef), ("n", Arc::new(Int64Array::from(vec![2])) as ArrayRef)])?;
        assert_eq!(sum(&lake, "m", &marked, "n + 3")?, None);
        Ok(())
    }
}
