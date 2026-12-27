//! Postgres's grouping of what sqlparser's generic dialect groups otherwise, where SQL comes in (`path::door`) and where
//! a stored text is read again (a routine's body, a view's CHECK, `pg_trace`). Each part generic groups otherwise is
//! regrouped the way Postgres groups it and nested, so the text reads the same under the generic dialect in every later
//! stage, DataFusion's own parse too. Text with nothing to regroup is never parsed here.
//!
//! - **The JSON operators** (round 35). Generic ranks `->` and its kin below `=`, `IS`, `LIKE`, `IN`, `BETWEEN` and
//!   `||`. Postgres ranks them above all of those (its `Op`, 70, with `||`, `|`, `&`, `#`, `<<` and `>>`), and below
//!   `+`. So `doc ->> 'a' = 'x'` would read as `doc ->> ('a' = 'x')` and fail.
//! - **`IS [NOT] DISTINCT FROM`'s right side.** Generic reads the whole rest of the expression there, so
//!   `a IS DISTINCT FROM b OR c` would read as `a IS DISTINCT FROM (b OR c)`: an error, or with booleans a wrong answer
//!   and no error. Postgres and DuckDB end the right side at anything as loose as `IS` or looser (`AND`, `OR`,
//!   `IS NULL`, …), and read `(a IS DISTINCT FROM b) OR c`; and what stood before the IS then ends there too:
//!   `(p AND a IS DISTINCT FROM b) OR c`.
//! - **The bit operators, `~` and `||`.** Generic gives each a rank of its own, so `8 >> 1 & 3` would read as
//!   `8 >> (1 & 3)`, a wrong answer and no error, and `'x' || a - b` as `('x' || a) - b`. Postgres and DuckDB give them all
//!   one rank (`Op`), left to right, below `+` and `-`, and `~` is a prefix of that rank: `(8 >> 1) & 3`, `'x' || (a - b)`,
//!   `~1 + 3` as `~(1 + 3)`. (The regex operators `~`, `~*`, `!~` stay below `||`, as DuckDB groups them: Postgres has them at `Op`
//!   too, where `x ~ '^' || y` is a text, which no condition takes.) Spark SQL has ranks of its own (`spark`), kept in parentheses for Pondra to read (`spelled`).
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, VisitorMut};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::borrow::Cow;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// Postgres's rank of `Op`: the JSON operators and `||` share it, and it is left-associative.
const OP: u8 = 70;

/// The text grouped as Postgres groups it: `doc ->> 'a' = 'x'` reads as `(doc ->> 'a') = 'x'`, `doc ? 'a'` as
/// `jsonb_exists(doc, 'a')`, and `a IS DISTINCT FROM b OR c` as `(a IS DISTINCT FROM b) OR c`. Text that needs none of
/// it (and any text neither dialect reads) comes back borrowed, as it was.
pub fn text(sql: &str) -> Cow<'_, str> {
    let sql = apart(sql);
    match grouped(&sql) {
        Some(grouped) => Cow::Owned(grouped),
        None => sql,
    }
}

/// `text`'s own, of a text whose operators stand apart from its names.
fn grouped(sql: &str) -> Option<String> {
    if !wanted(sql) || (!marked(sql) && !wanted(crate::text::shape(sql).as_str())) {
        return None;
    }
    // (the statement's own parse, kept in its context: the front and the engine take it, or the regrouped text's, again)
    match crate::parsed::generic(sql) {
        Ok(stmts) => regrouped(stmts),
        // (the generic dialect reads `?` as a placeholder, so text with one is read as Postgres's dialect reads it)
        Err(_) if sql.contains('?') => questions(sql),
        Err(_) => None,
    }
}

/// Postgres's operators written with no blank beside a name: the tokenizer lets a name hold a `#` or an `@`, so it read
/// `tags@>'{a}'` as `tags@` and then `>`, `doc#>>'{a,b}'` as `doc#`, and `5 #3` as 5 named `#3`. A name that ends in the
/// first sign of `@>`, `#>`, `#>>` or `#-` ends before it, but where a number follows (`emp#>0`: no path, so Oracle's name `emp#`);
/// a `#` after a value and before another is XOR (after a word such as SELECT or a comma, DuckDB's `#1` stays the column at that
/// place), and `@(x)` is an absolute value.
pub fn apart(sql: &str) -> Cow<'_, str> {
    static LOOK: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r#"[\w)\]"'$]\s*#[^>\-]|\w@>|\w#[>\-]|@\("#));
    /// The words that something of its own follows: any other is a value's end (`year #3`, `5::int #3`, `CASE … END #3`).
    const OPEN: [Keyword; 52] = [
        Keyword::SELECT, Keyword::DISTINCT, Keyword::ALL, Keyword::TOP, Keyword::BY, Keyword::WHERE, Keyword::HAVING, Keyword::QUALIFY, Keyword::ON, Keyword::USING, Keyword::AND, Keyword::OR, Keyword::XOR,
        Keyword::NOT, Keyword::CASE, Keyword::WHEN, Keyword::THEN, Keyword::ELSE, Keyword::IN, Keyword::IS, Keyword::LIKE, Keyword::ILIKE, Keyword::RLIKE, Keyword::REGEXP, Keyword::TO, Keyword::ESCAPE,
        Keyword::BETWEEN, Keyword::ANY, Keyword::SOME, Keyword::DIV, Keyword::INTERVAL, Keyword::RETURNING, Keyword::SET, Keyword::LIMIT, Keyword::OFFSET, Keyword::VALUES, Keyword::AS, Keyword::WITH,
        Keyword::RECURSIVE, Keyword::FROM, Keyword::JOIN, Keyword::LATERAL, Keyword::INTO, Keyword::UPDATE, Keyword::TABLE, Keyword::VIEW, Keyword::EXISTS, Keyword::FOR, Keyword::CALL, Keyword::TRUNCATE,
        Keyword::DESCRIBE, Keyword::SHOW,
    ];
    if !(sql.contains('#') || sql.contains('@')) || !LOOK.is_match(sql) {
        return Cow::Borrowed(sql);
    }
    let Some(t) = crate::text::tokens(sql) else { return Cow::Borrowed(sql) };
    let mut edits = Vec::new();
    let mut value = false; // (whether what stands before the token is a value)
    for (i, token) in t.toks.iter().enumerate() {
        let Token::Word(w) = token else {
            value = match token {
                Token::Whitespace(_) => value,
                Token::RParen | Token::RBracket | Token::Number(..) | Token::Placeholder(_) => true,
                Token::SingleQuotedString(_) | Token::EscapedStringLiteral(_) | Token::UnicodeStringLiteral(_) | Token::NationalStringLiteral(_) | Token::HexStringLiteral(_) => true,
                _ => false,
            };
            continue;
        };
        let (start, end) = (t.start[i], t.end[i]);
        let next = || sql[end..].as_bytes();
        match &sql[start..end] {
            _ if w.quote_style.is_some() => {}
            name if name.starts_with("@(") => edits.push((start, start + 1, "@ ".into())),
            name if name.starts_with('#') => {
                if value {
                    edits.push((start, end, name.replace('#', " # ")));
                }
            }
            name if name.ends_with('@') && next().starts_with(b">") => edits.push((end - 1, end - 1, " ".into())),
            name if name.ends_with('#') && matches!(next(), [b'>' | b'-', c, ..] if !c.is_ascii_digit()) => {
                edits.push((start, end, format!("{} #", name[..name.len() - 1].replace('#', " # "))));
            }
            name if name.ends_with('#') && !next().starts_with(b"(") => {} // (Oracle's `emp#`, a name)
            name if name.contains('#') => edits.push((start, end, name.replace('#', " # "))),
            _ => {}
        }
        value = w.quote_style.is_some() || !OPEN.contains(&w.keyword);
    }
    match edits.is_empty() {
        true => Cow::Borrowed(sql),
        false => crate::text::spliced(sql, edits).map_or(Cow::Borrowed(sql), Cow::Owned),
    }
}

/// One expression (a CHECK, an expectation, a SQL function's body) grouped as `text` groups a statement's: read as the
/// one value of a SELECT, in parentheses, so a bare `?` is no select item to be named.
pub fn expression(e: &str) -> Cow<'_, str> {
    let e = e.trim();
    match text(&format!("SELECT ({e})")) {
        Cow::Owned(s) => s.strip_prefix("SELECT (").and_then(|s| s.strip_suffix(')')).map_or(Cow::Borrowed(e), |s| Cow::Owned(s.to_string())),
        Cow::Borrowed(_) => Cow::Borrowed(e),
    }
}

/// Whether `sql` may hold something generic groups otherwise: a JSON operator, or `IS [NOT] DISTINCT FROM`. A look
/// before anything is parsed, here and for the front (`front::expand`, which groups every form's and dialect's tree).
pub fn wanted(sql: &str) -> bool { marked(sql) || bits(sql) }

/// Whether `sql` has a JSON operator or an `IS [NOT] DISTINCT FROM`: the marks `wanted` looks for besides the bit operators.
fn marked(sql: &str) -> bool {
    const OPERATORS: [&str; 6] = ["->", "#>", "@>", "<@", "?", "#-"];
    OPERATORS.iter().any(|op| sql.contains(op)) || distinct_from(sql)
}

/// Whether the text has a bit operator generic groups otherwise: `~`, `&`, `#`, `<<` or `>>`, a single `|`, or a `||` with one of
/// `+ - * / %` or the word `xor` (any case).
fn bits(sql: &str) -> bool {
    let b = sql.as_bytes();
    if b.iter().any(|c| matches!(c, b'~' | b'&' | b'#')) || sql.contains("<<") || sql.contains(">>") {
        return true;
    }
    let (mut i, mut concat) = (0, false);
    while i < b.len() {
        if b[i] == b'|' {
            if b.get(i + 1) != Some(&b'|') {
                return true;
            }
            concat = true;
            i += 1;
        }
        i += 1;
    }
    concat && (b.iter().any(|c| matches!(c, b'+' | b'-' | b'*' | b'/' | b'%')) || sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).any(|w| w.eq_ignore_ascii_case("xor")))
}

/// The statements with each JSON operator and each `IS [NOT] DISTINCT FROM` regrouped where Postgres groups it
/// differently, as text kept as its parse (`text::text_kept`), so the front reads the regrouped tree without a parse of
/// its own. None when none was.
fn regrouped(mut stmts: Vec<ast::Statement>) -> Option<String> { regroup(&mut stmts).then(|| crate::text::text_kept(stmts)) }

/// `regrouped` in place, on a tree whichever dialect read (the front's: generic's, or the fallback's for FROM first), or on a
/// client's frame as it is inlined (`expander.rs`).
/// Whether any was. (The walk visits an expression after its operands, so an inner one is regrouped first.)
pub fn regroup<V: ast::VisitMut>(stmts: &mut V) -> bool {
    let mut r = Regrouped::default();
    let _ = crate::walk::visit_mut(stmts, &mut r);
    if r.ended {
        nest_distincts(stmts);
    }
    if r.reflowed {
        nest(stmts, &[&GENERIC, &POSTGRES]);
    }
    if r.moved || r.ended {
        crate::balanced::rechain(stmts);
    }
    r.moved || r.ended || r.reflowed
}

/// `regroup`'s walk: what it moved, and the arrows that are lambdas, by where they stand (`lambda`).
#[derive(Default)]
struct Regrouped {
    moved: bool,
    ended: bool,
    reflowed: bool,
    lambdas: Vec<*const ast::Expr>,
}

impl VisitorMut for Regrouped {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        let ast::Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        let ast::FunctionArguments::List(l) = &mut f.args else { return ControlFlow::Continue(()) };
        let name = f.name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.to_ascii_lowercase()).unwrap_or_default();
        for (k, a) in l.args.iter_mut().enumerate() {
            let (ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x)) | ast::FunctionArg::Named { arg: ast::FunctionArgExpr::Expr(x), .. }) = a else { continue };
            // (a dot call's list stands before the dot, `l.list_filter(x -> …)`, so its first argument may be one, by what it reads)
            let by_name = LAMBDAS.contains(&name.as_str());
            if by_name || OTHER_LAMBDAS.contains(&name.as_str()) {
                self.lambdas.extend(lambda(x, by_name && k > 0, &mut self.moved));
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if !is_json_op(e) {
            distinct_at(e, &mut self.ended);
            self.reflowed |= reflow(e, &POSTGRES);
        } else if !self.lambdas.contains(&std::ptr::from_ref(e)) {
            self.moved |= regroup_at(e);
        }
        ControlFlow::Continue(())
    }
}

/// What Postgres's dialect read (a grant's filter, a driver's catalog query), nested so the generic dialect reads its print
/// as this tree: that dialect ranks the operators as Postgres does, all but the ones `Questions` and `reflow` mend.
pub fn printable<V: ast::VisitMut>(read: &mut V) {
    let mut q = Questions::default();
    let _ = crate::walk::visit_mut(read, &mut q);
    if q.ended {
        nest_distincts(read);
        crate::balanced::rechain(read);
    }
    reflow_all(read, &POSTGRES);
    nest(read, &[&GENERIC, &POSTGRES]);
}

/// The front's look for `regroup` (`passes.rs`): a text that may hold what generic groups otherwise.
pub fn pass() -> crate::passes::Pass {
    use crate::passes::{Pass, Run};
    let marks: Vec<&'static [&'static str]> = vec![&["->"], &["#>"], &["@>"], &["<@"], &["?"], &["#-"], &["|"], &["&"], &["<<"], &[">>"], &["~"], &["#"]];
    Pass { name: "grouping.regroups", order: 85, words: vec!["distinct"], marks, literals: false, run: Run::Wants(wanted) }
}

/// Text with a `?`, `?|` or `?&`, read as Postgres's dialect reads it (so its JSON operators are grouped right).
/// Each `?` becomes the call Postgres names it for, a top-level `?` in a SELECT list or a RETURNING is named `?column?`, and every
/// other JSON operator is nested, so the generic dialect reads the text the same way.
fn questions(sql: &str) -> Option<String> {
    let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    crate::balanced::settle(&mut stmts).ok()?;
    printable(&mut stmts);
    Some(written(&stmts))
}

/// The rewrite `questions` makes, in one walk over the statements. `ended`: an `IS [NOT] DISTINCT FROM` was (`distinct_at`).
#[derive(Default)]
struct Questions {
    ended: bool,
}

impl VisitorMut for Questions {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        if let ast::SetExpr::Select(select) = q.body.as_mut() {
            name_questions(&mut select.projection);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<()> {
        let returning = match s {
            ast::Statement::Insert(i) => i.returning.as_mut(),
            ast::Statement::Update(u) => u.returning.as_mut(),
            ast::Statement::Delete(d) => d.returning.as_mut(),
            _ => None,
        };
        if let Some(items) = returning {
            name_questions(items);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if is_question(e) {
            *e = unquestion(take(e));
        } else if is_json_op(e) {
            *e = ast::Expr::Nested(Box::new(take(e)));
        } else {
            distinct_at(e, &mut self.ended);
        }
        ControlFlow::Continue(())
    }
}

/// A select list's or a RETURNING's items with each bare `?`, `?|` or `?&` named as Postgres names it, `?column?` (the call it
/// becomes would otherwise name the column after itself).
fn name_questions(items: &mut Vec<ast::SelectItem>) {
    *items = std::mem::take(items)
        .into_iter()
        .map(|item| match item {
            ast::SelectItem::UnnamedExpr(e) if is_question(&e) => ast::SelectItem::ExprWithAlias { expr: unquestion(e), alias: ast::Ident::with_quote('"', "?column?") },
            other => other,
        })
        .collect();
}

pub fn written(stmts: &[ast::Statement]) -> String { stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join(";\n") }

/// Regroups one JSON operator node in place. True when its grouping changed; the node is then nested where it was moved.
fn regroup_at(e: &mut ast::Expr) -> bool {
    let ast::Expr::BinaryOp { left, op, right } = e else { return false };
    let (l, r) = (take(&mut **left), take(&mut **right));
    let mut moved = false;
    let out = group(op, l, r, &mut moved);
    *e = if moved { out } else { unnest(out) };
    moved
}

/// `left op right` for a JSON operator, grouped as Postgres groups it. `moved` is set when the grouping changed. A JSON
/// operator built here is nested (`json`), so the generic dialect reads it as one operand.
fn group(op: &BinaryOperator, left: ast::Expr, right: ast::Expr, moved: &mut bool) -> ast::Expr {
    // A left operand that binds looser than `op` gives it its own right-most operand: `x = doc -> 'a' || 'b'` is
    // `x = ((doc -> 'a') || 'b')`. Checked first, since the operator's key runs on through the right side.
    if rank(&left).is_some_and(|r| r < OP) && last(&left).is_some() {
        *moved = true;
        return settled(map_last(left, |operand| group(op, operand, right, moved)));
    }
    // A right operand that binds looser than `op` gives it its own left-most operand: `doc -> 'a' || 'b' = 'x'` is
    // `((doc -> 'a') || 'b') = 'x'`.
    if rank(&right).is_some_and(|r| r <= OP) && first(&right).is_some() {
        *moved = true;
        return map_first(right, |operand| group(op, left, operand, moved));
    }
    json(op, left, right)
}

/// A JSON operator as the text writes it: nested, so the generic dialect reads it as one operand.
fn json(op: &BinaryOperator, left: ast::Expr, right: ast::Expr) -> ast::Expr {
    ast::Expr::Nested(Box::new(ast::Expr::BinaryOp { left: Box::new(left), op: op.clone(), right: Box::new(right) }))
}

fn unnest(e: ast::Expr) -> ast::Expr {
    match e {
        ast::Expr::Nested(inner) => *inner,
        other => other,
    }
}

/// The functions that take lambdas, by every name the engine has for them: any argument after the first may be one.
pub const LAMBDAS: &[&str] = &["array_transform", "list_transform", "array_filter", "list_filter", "array_any_match", "any_match", "list_any_match", "array_first", "list_first", "list_reduce", "array_reduce", "reduce", "spark_fold", "spark_sort_by", "pondra_try"];

/// Names a statement may also call them by, before the front respells them (`friendly.rs`), and `COLUMNS(c -> …)`: a user's
/// own function may have one of these, so an arrow there is a lambda only when its body reads its name.
const OTHER_LAMBDAS: &[&str] = &["apply", "list_apply", "array_apply", "transform", "filter", "columns"];

/// Where `x`, an argument of a function that takes lambdas, is one written with an arrow (`e -> …`, `(e) -> …`, `(e, i) -> …`),
/// its arrow, which is not JSON's. No other place has a lambda, so `doc -> 'a' = doc -> 'b'` is JSON's twice, though the
/// second reads the name the first arrow stands after.
///
/// Generic groups arrows from the left, a lambda's own among them: `d -> d ->> 'n' = '1'` came as `(d -> d) ->> ('n' = '1')`.
/// Its body is all that follows its arrow, so it is made `d -> (d ->> ('n' = '1'))`, and the walk regroups that body next. What
/// follows an AND or an OR (`x -> a AND b`, read as `(x -> a) AND b`) stays there, where a lambda's reader takes it from.
fn lambda(x: &mut ast::Expr, by_name: bool, moved: &mut bool) -> Option<*const ast::Expr> {
    use BinaryOperator::{And, Arrow, Or, Xor};
    let (mut at, mut over) = (&*x, 0); // (over: the JSON operators generic put over the lambda's arrow)
    let names = loop {
        let ast::Expr::BinaryOp { left, op, .. } = at else { return None };
        match (op, lambda_names(left)) {
            (Arrow, Some(names)) => break names,
            (And | Or | Xor, _) if over == 0 => {}
            _ if is_json_op(at) => over += 1,
            _ => return None,
        }
        at = &**left;
    };
    if !by_name && reads(x, &names) == names.len() {
        return None; // (named beside the arrow alone)
    }
    let mut at = x;
    while matches!(at, ast::Expr::BinaryOp { op: And | Or | Xor, .. }) {
        at = left_of(at);
    }
    if over > 0 {
        let mut body = take(at);
        let arrow = (0..over).fold(&mut body, |e, _| left_of(e));
        let ast::Expr::BinaryOp { left, op, right } = take(arrow) else { return None };
        *arrow = *right;
        *at = ast::Expr::BinaryOp { left, op, right: Box::new(ast::Expr::Nested(Box::new(body))) };
        *moved = true;
    }
    Some(std::ptr::from_ref(at))
}

/// The names a lambda's parameters may be written as before its arrow: `e`, `(e)`, `(e, i)`.
fn lambda_names(left: &ast::Expr) -> Option<Vec<String>> {
    use ast::Expr as X;
    let one = |e: &X| match e {
        X::Identifier(n) => Some(crate::text::ident(n)),
        _ => None,
    };
    match left {
        X::Nested(n) => Some(vec![one(n)?]),
        X::Tuple(t) => t.iter().map(one).collect(),
        e => Some(vec![one(e)?]),
    }
}

/// How often `e` reads one of `names`, as itself or for a field (`x`, `x.a`).
fn reads(e: &ast::Expr, names: &[String]) -> usize {
    let mut n = 0;
    let _ = crate::walk::visit_expressions(e, |e| {
        n += usize::from(match e {
            ast::Expr::Identifier(i) => names.contains(&crate::text::ident(i)),
            ast::Expr::CompoundIdentifier(ids) => ids.first().is_some_and(|i| names.contains(&crate::text::ident(i))),
            _ => false,
        });
        ControlFlow::<()>::Continue(())
    });
    n
}

fn left_of(e: &mut ast::Expr) -> &mut ast::Expr {
    match e {
        ast::Expr::BinaryOp { left, .. } => left,
        other => other,
    }
}

/// Postgres's rank of an operator or predicate (`gram.y`, as sqlparser's PostgreSQL dialect numbers it); None for an
/// operand.
fn rank(e: &ast::Expr) -> Option<u8> {
    use ast::Expr as X;
    Some(match e {
        X::BinaryOp { op, .. } | X::AnyOp { compare_op: op, .. } | X::AllOp { compare_op: op, .. } => pg_rank(op),
        X::IsNull(_) | X::IsNotNull(_) | X::IsTrue(_) | X::IsFalse(_) | X::IsNotTrue(_) | X::IsNotFalse(_) | X::IsUnknown(_) | X::IsNotUnknown(_) | X::IsDistinctFrom(..) | X::IsNotDistinctFrom(..) => IS,
        X::Like { .. } | X::ILike { .. } | X::SimilarTo { .. } | X::InList { .. } | X::InSubquery { .. } | X::Between { .. } => LIKE,
        X::UnaryOp { op: ast::UnaryOperator::Not, .. } => 30,
        _ => return None,
    })
}

fn pg_rank(op: &BinaryOperator) -> u8 {
    match op {
        BinaryOperator::Or => OR,
        BinaryOperator::And => 20,
        BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::Gt | BinaryOperator::LtEq | BinaryOperator::GtEq => COMPARE,
        BinaryOperator::Plus | BinaryOperator::Minus => 80,
        BinaryOperator::Multiply | BinaryOperator::Divide | BinaryOperator::Modulo | BinaryOperator::DuckIntegerDivide | BinaryOperator::MyIntegerDivide => 90,
        BinaryOperator::PGExp | BinaryOperator::BitwiseXor => 100, // (`^`: generic's XOR, a power in Pondra's SQL, `friendly::carets`)
        _ => OP, // (`||`, `|`, `&`, `#`, `<<`, `>>` and the JSON operators: Postgres's `Op`)
    }
}

/// The operand at the left end of an operator or predicate (for `IS NULL`, its one operand).
fn first(e: &ast::Expr) -> Option<&ast::Expr> {
    use ast::Expr as X;
    match e {
        X::BinaryOp { left: x, .. } | X::AnyOp { left: x, .. } | X::AllOp { left: x, .. } | X::IsDistinctFrom(x, _) | X::IsNotDistinctFrom(x, _) | X::Between { expr: x, .. } | X::Like { expr: x, .. } | X::ILike { expr: x, .. } | X::SimilarTo { expr: x, .. } | X::InList { expr: x, .. } | X::InSubquery { expr: x, .. } => Some(&**x),
        X::IsNull(x) | X::IsNotNull(x) | X::IsTrue(x) | X::IsFalse(x) | X::IsNotTrue(x) | X::IsNotFalse(x) | X::IsUnknown(x) | X::IsNotUnknown(x) => Some(&**x),
        _ => None,
    }
}

/// The operand at the right end of an operator or predicate, or a NOT's one operand. A LIKE with an escape character has none (its escape is
/// a value, not an operand), nor does a list or an `IS` test.
fn last(e: &ast::Expr) -> Option<&ast::Expr> {
    use ast::Expr as X;
    match e {
        X::BinaryOp { right: x, .. } | X::IsDistinctFrom(_, x) | X::IsNotDistinctFrom(_, x) | X::Between { high: x, .. } | X::UnaryOp { op: ast::UnaryOperator::Not, expr: x } => Some(&**x),
        X::Like { pattern: x, escape_char: None, .. } | X::ILike { pattern: x, escape_char: None, .. } | X::SimilarTo { pattern: x, escape_char: None, .. } => Some(&**x),
        _ => None,
    }
}

/// `e` with its left-most operand replaced by `f` of it. Called only where `first` finds one.
fn map_first(e: ast::Expr, f: impl FnOnce(ast::Expr) -> ast::Expr) -> ast::Expr {
    use ast::Expr as X;
    match e {
        X::BinaryOp { left, op, right } => X::BinaryOp { left: Box::new(f(*left)), op, right },
        X::AnyOp { left, compare_op, right, is_some } => X::AnyOp { left: Box::new(f(*left)), compare_op, right, is_some },
        X::AllOp { left, compare_op, right } => X::AllOp { left: Box::new(f(*left)), compare_op, right },
        X::IsDistinctFrom(l, r) => X::IsDistinctFrom(Box::new(f(*l)), r),
        X::IsNotDistinctFrom(l, r) => X::IsNotDistinctFrom(Box::new(f(*l)), r),
        X::Between { expr, negated, low, high } => X::Between { expr: Box::new(f(*expr)), negated, low, high },
        X::Like { negated, any, expr, pattern, escape_char } => X::Like { negated, any, expr: Box::new(f(*expr)), pattern, escape_char },
        X::ILike { negated, any, expr, pattern, escape_char } => X::ILike { negated, any, expr: Box::new(f(*expr)), pattern, escape_char },
        X::SimilarTo { negated, expr, pattern, escape_char } => X::SimilarTo { negated, expr: Box::new(f(*expr)), pattern, escape_char },
        X::InList { expr, list, negated } => X::InList { expr: Box::new(f(*expr)), list, negated },
        X::InSubquery { expr, subquery, negated } => X::InSubquery { expr: Box::new(f(*expr)), subquery, negated },
        X::IsNull(x) => X::IsNull(Box::new(f(*x))),
        X::IsNotNull(x) => X::IsNotNull(Box::new(f(*x))),
        X::IsTrue(x) => X::IsTrue(Box::new(f(*x))),
        X::IsFalse(x) => X::IsFalse(Box::new(f(*x))),
        X::IsNotTrue(x) => X::IsNotTrue(Box::new(f(*x))),
        X::IsNotFalse(x) => X::IsNotFalse(Box::new(f(*x))),
        X::IsUnknown(x) => X::IsUnknown(Box::new(f(*x))),
        X::IsNotUnknown(x) => X::IsNotUnknown(Box::new(f(*x))),
        other => other,
    }
}

/// `e` with its right-most operand replaced by `f` of it. Called only where `last` finds one.
fn map_last(e: ast::Expr, f: impl FnOnce(ast::Expr) -> ast::Expr) -> ast::Expr {
    use ast::Expr as X;
    match e {
        X::BinaryOp { left, op, right } => X::BinaryOp { left, op, right: Box::new(f(*right)) },
        X::UnaryOp { op, expr } => X::UnaryOp { op, expr: Box::new(f(*expr)) },
        X::IsDistinctFrom(l, r) => X::IsDistinctFrom(l, Box::new(f(*r))),
        X::IsNotDistinctFrom(l, r) => X::IsNotDistinctFrom(l, Box::new(f(*r))),
        X::Between { expr, negated, low, high } => X::Between { expr, negated, low, high: Box::new(f(*high)) },
        X::Like { negated, any, expr, pattern, escape_char } => X::Like { negated, any, expr, pattern: Box::new(f(*pattern)), escape_char },
        X::ILike { negated, any, expr, pattern, escape_char } => X::ILike { negated, any, expr, pattern: Box::new(f(*pattern)), escape_char },
        X::SimilarTo { negated, expr, pattern, escape_char } => X::SimilarTo { negated, expr, pattern: Box::new(f(*pattern)), escape_char },
        other => other,
    }
}

/// Postgres's ranks of OR, of `IS` (with `ISNULL` and `NOTNULL`), which `IS [NOT] DISTINCT FROM` takes, of the comparisons, and of LIKE,
/// IN and BETWEEN.
const OR: u8 = 10;
const IS: u8 = 40;
const COMPARE: u8 = 50;
const LIKE: u8 = 60;

/// Whether the text has `IS [NOT] DISTINCT FROM`, in any case and with any space between: only such text is parsed for
/// it. (`SELECT DISTINCT * FROM t` has a DISTINCT before a FROM too, and isn't: 11-10 audit L8.)
fn distinct_from(sql: &str) -> bool {
    if !crate::text::contains_ci(sql, "distinct") {
        return false; // (one automaton's read of a long text: its words walked only when one is DISTINCT)
    }
    // (how far into `IS [NOT] DISTINCT FROM` the words so far reach: 1 after IS, 2 after NOT, 3 after DISTINCT)
    let mut reached = 0;
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).filter(|w| !w.is_empty()).any(|w| {
        let is = |word: &str| w.eq_ignore_ascii_case(word);
        reached = match reached {
            1 if is("not") => 2,
            1 | 2 if is("distinct") => 3,
            3 if is("from") => return true,
            _ if is("is") => 1,
            _ => 0,
        };
        false
    })
}

/// Regroups one node in place where an `IS [NOT] DISTINCT FROM` runs on past where Postgres ends it: the IS itself, and then
/// (`ended`, set by the first) each operator whose last operand that IS was: `p AND a IS DISTINCT FROM b OR c` is read as
/// `p AND (a IS DISTINCT FROM (b OR c))`, and is `(p AND a IS DISTINCT FROM b) OR c`. The operands come first.
fn distinct_at(e: &mut ast::Expr, ended: &mut bool) {
    use ast::{Expr as X, UnaryOperator as U};
    let took = match e {
        X::IsDistinctFrom(..) | X::IsNotDistinctFrom(..) => true,
        X::BinaryOp { op: BinaryOperator::And | BinaryOperator::Or, .. } | X::UnaryOp { op: U::Not, .. } => *ended,
        _ => false, // (an operator tighter than IS never has one as its last operand; the JSON operators' is `group`'s)
    };
    if took && runs_on(e) {
        *e = settled(take(e));
        *ended = true;
    }
}

/// Whether the last operand of `e` binds no tighter than `e` does, and so belongs above it: Postgres's operators group from
/// the left. Parentheses the text has are kept, since a nested expression has no rank. An OR in an OR stands: a long chain
/// of them is a balanced tree (`balanced`), and `rechain` has the last word on every chain.
fn runs_on(e: &ast::Expr) -> bool { rank(e).filter(|k| *k > OR).zip(last(e)).is_some_and(|(k, x)| rank(x).is_some_and(|r| r <= k) && first(x).is_some()) }

/// `e` with its last operand ended where Postgres ends it (`runs_on`): what goes on past there has `e` as its left-most operand
/// (a LIKE before a comparison in `Nested`, as generic reads a comparison into its pattern).
fn settled(e: ast::Expr) -> ast::Expr {
    if !runs_on(&e) {
        return e;
    }
    let mut on = ast::Expr::value(ast::Value::Null);
    let e = map_last(e, |x| std::mem::replace(&mut on, x));
    let compared = rank(&on) == Some(COMPARE) && rank(&e) == Some(LIKE);
    map_first(on, |operand| {
        let e = settled(map_last(e, |_| operand));
        if compared { ast::Expr::Nested(Box::new(e)) } else { e }
    })
}

/// Each `IS [NOT] DISTINCT FROM` with something after it in its own expression goes in `Nested`: the generic dialect would
/// read that as its right side's.
fn nest_distincts<V: ast::VisitMut>(stmts: &mut V) {
    fn at_the_end(e: ast::Expr) -> ast::Expr {
        match e {
            ast::Expr::IsDistinctFrom(..) | ast::Expr::IsNotDistinctFrom(..) => ast::Expr::Nested(Box::new(e)),
            e if rank(&e).is_some() && last(&e).is_some() => map_last(e, at_the_end),
            e => e,
        }
    }
    let _ = crate::walk::visit_expressions_mut(stmts, |e| {
        if rank(e).is_some() && first(e).is_some_and(|x| rank(x).is_some()) {
            *e = map_first(take(e), at_the_end);
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The JSON operators Postgres groups as its `Op` (`->` and `->>`, `#>` and `#>>`, `@>`, `<@`, `?`, `?|` and `?&`).
fn is_json_op(e: &ast::Expr) -> bool {
    matches!(
        e,
        ast::Expr::BinaryOp {
            op: BinaryOperator::Arrow
                | BinaryOperator::LongArrow
                | BinaryOperator::HashArrow
                | BinaryOperator::HashLongArrow
                | BinaryOperator::AtArrow
                | BinaryOperator::ArrowAt
                | BinaryOperator::Question
                | BinaryOperator::QuestionPipe
                | BinaryOperator::QuestionAnd
                | BinaryOperator::HashMinus,
            ..
        }
    )
}

fn is_question(e: &ast::Expr) -> bool { matches!(e, ast::Expr::BinaryOp { op: BinaryOperator::Question | BinaryOperator::QuestionPipe | BinaryOperator::QuestionAnd, .. }) }

/// `?`, `?|` or `?&` as the call Postgres names for it; any other expression as it is.
fn unquestion(e: ast::Expr) -> ast::Expr {
    match e {
        ast::Expr::BinaryOp { left, op: BinaryOperator::Question, right } => crate::text::function("jsonb_exists", vec![*left, *right]),
        ast::Expr::BinaryOp { left, op: BinaryOperator::QuestionPipe, right } => crate::text::function("jsonb_exists_any", vec![*left, *right]),
        ast::Expr::BinaryOp { left, op: BinaryOperator::QuestionAnd, right } => crate::text::function("jsonb_exists_all", vec![*left, *right]),
        other => other,
    }
}

/// The expression at `e`, leaving a NULL behind (for a rewrite that moves it).
fn take(e: &mut ast::Expr) -> ast::Expr { std::mem::replace(e, ast::Expr::value(ast::Value::Null)) }

/// How tightly a reader binds the bit operators, `||` and arithmetic (the family): an operator's rank, None for any other,
/// and `~`'s, which takes the operators ranked above it.
struct Ranks {
    op: fn(&BinaryOperator) -> Option<u8>,
    not: u8,
}

/// Postgres's and DuckDB's (`pg_rank`).
const POSTGRES: Ranks = Ranks { op: postgres, not: OP };

/// Spark's (its grammar's `valueExpression`): `~` binds tightest, and each bit operator has a rank of its own.
const SPARK: Ranks = Ranks { op: spark_rank, not: 95 };

/// How generic reads a print (sqlparser's `prec_value`; its `~` takes the operators above `+`).
const GENERIC: Ranks = Ranks { op: generic_rank, not: 30 };

fn postgres(op: &BinaryOperator) -> Option<u8> {
    use BinaryOperator as B;
    matches!(op, B::PGExp | B::BitwiseXor | B::Multiply | B::Divide | B::Modulo | B::DuckIntegerDivide | B::MyIntegerDivide | B::Plus | B::Minus | B::StringConcat | B::BitwiseOr | B::BitwiseAnd | B::Xor | B::PGBitwiseXor | B::PGBitwiseShiftLeft | B::PGBitwiseShiftRight).then(|| pg_rank(op))
}

fn spark_rank(op: &BinaryOperator) -> Option<u8> {
    use BinaryOperator as B;
    Some(match op {
        B::Multiply | B::Divide | B::Modulo | B::MyIntegerDivide => 90,
        B::Plus | B::Minus | B::StringConcat => 80,
        B::PGBitwiseShiftLeft | B::PGBitwiseShiftRight => 70,
        B::BitwiseAnd => 60,
        B::BitwiseXor => 50,
        B::BitwiseOr => 40,
        _ => return None,
    })
}

fn generic_rank(op: &BinaryOperator) -> Option<u8> {
    use BinaryOperator as B;
    Some(match op {
        B::Multiply | B::Divide | B::Modulo | B::StringConcat | B::DuckIntegerDivide | B::MyIntegerDivide => 40,
        B::Plus | B::Minus => 30,
        B::Xor | B::PGBitwiseXor => 24,
        B::BitwiseAnd => 23,
        B::PGBitwiseShiftLeft | B::PGBitwiseShiftRight | B::BitwiseXor | B::PGExp => 22,
        B::BitwiseOr => 21,
        _ => return None,
    })
}

/// The rank of `e` as a family BinaryOp under `r`; None for any other expression.
fn family_rank(r: &Ranks, e: &ast::Expr) -> Option<u8> {
    match e {
        ast::Expr::BinaryOp { op, .. } => (r.op)(op),
        _ => None,
    }
}

/// Whether the right end of `e` is a `~`: followed down family BinaryOps' right operands and signs' operands, unnested.
fn ends_in_not(r: &Ranks, mut e: &ast::Expr) -> bool {
    use ast::{Expr as X, UnaryOperator as U};
    loop {
        match e {
            X::BinaryOp { right, .. } if family_rank(r, e).is_some() => e = &**right,
            X::UnaryOp { op: U::Minus | U::Plus, expr } => e = &**expr,
            X::UnaryOp { op: U::BitwiseNot, .. } => return true,
            _ => return false,
        }
    }
}

/// Whether the left and the right operand of the one node `e` would be read otherwise under `r`, each operand being
/// right itself. A prefix (`~`, a sign) is misread at its operand: a `~` whose operand is a family BinaryOp ranked not
/// above `~`, or a `~`; a sign whose operand is a family BinaryOp. `(false, false)` for any other expression.
fn misread(r: &Ranks, e: &ast::Expr) -> (bool, bool) {
    use ast::{Expr as X, UnaryOperator as U};
    match e {
        X::BinaryOp { left, op, right } => {
            let Some(rank) = (r.op)(op) else { return (false, false) };
            let left_bad = family_rank(r, left).is_some_and(|k| k < rank) || (r.not < rank && ends_in_not(r, left));
            (left_bad, family_rank(r, right).is_some_and(|k| k <= rank))
        }
        X::UnaryOp { op: U::BitwiseNot, expr } => (family_rank(r, expr).is_some_and(|k| k <= r.not) || matches!(&**expr, X::UnaryOp { op: U::BitwiseNot, .. }), false),
        X::UnaryOp { op: U::Minus | U::Plus, expr } => (family_rank(r, expr).is_some(), false),
        _ => (false, false),
    }
}

/// One token of a region of the family: an operand, a prefix, or a binary operator with its rank.
enum Item {
    Atom(ast::Expr),
    Pre(ast::UnaryOperator),
    Bin(BinaryOperator, u8),
}

/// `e`'s region in text order, its operands, prefixes and operators moved out of the tree (an operand is taken whole).
fn flatten(e: ast::Expr, r: &Ranks, out: &mut Vec<Item>) {
    use ast::{Expr as X, UnaryOperator as U};
    match e {
        X::BinaryOp { left, op, right } => match (r.op)(&op) {
            Some(rank) => {
                flatten(*left, r, out);
                out.push(Item::Bin(op, rank));
                flatten(*right, r, out);
            }
            None => out.push(Item::Atom(X::BinaryOp { left, op, right })),
        },
        X::UnaryOp { op: op @ (U::BitwiseNot | U::Minus | U::Plus), expr } => {
            out.push(Item::Pre(op));
            flatten(*expr, r, out);
        }
        other => out.push(Item::Atom(other)),
    }
}

type Items = std::iter::Peekable<std::vec::IntoIter<Item>>;

/// The operators of `items` above `above`, grouped by their ranks, left to right: a `~` takes the operators above `r.not`,
/// a sign takes the next prefix operand only.
fn climb(items: &mut Items, r: &Ranks, above: u8) -> ast::Expr {
    let mut left = unary(items, r);
    while let Some(Item::Bin(op, rank)) = items.next_if(|i| matches!(i, Item::Bin(_, k) if *k > above)) {
        let right = climb(items, r, rank);
        left = ast::Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) };
    }
    left
}

/// The next prefix operand with its prefixes (`climb`'s).
fn unary(items: &mut Items, r: &Ranks) -> ast::Expr {
    match items.next() {
        Some(Item::Pre(op)) => {
            let inner = if matches!(op, ast::UnaryOperator::BitwiseNot) { climb(items, r, r.not) } else { unary(items, r) };
            ast::Expr::UnaryOp { op, expr: Box::new(inner) }
        }
        Some(Item::Atom(e)) => e,
        _ => unreachable!("a region's items alternate operands and prefixes with operators"),
    }
}

/// Regroups one node of the family under `r` where one of its operands would be read otherwise: its region is built again,
/// by precedence, in its text order. True when it was.
fn reflow(e: &mut ast::Expr, r: &Ranks) -> bool {
    let (left, right) = misread(r, e);
    if !(left || right) {
        return false;
    }
    let mut items = Vec::new();
    flatten(take(e), r, &mut items);
    *e = climb(&mut items.into_iter().peekable(), r, 0);
    true
}

/// `reflow` at every node of the statements, the operands first. True when any node moved.
fn reflow_all<V: ast::VisitMut>(stmts: &mut V, r: &Ranks) -> bool {
    let mut moved = false;
    let _ = crate::walk::visit_expressions_mut(stmts, |e| {
        moved |= reflow(e, r);
        ControlFlow::<()>::Continue(())
    });
    moved
}

/// Each operand that one of `tables` would read otherwise goes in `Nested`, so the print reads back as this tree.
fn nest<V: ast::VisitMut>(stmts: &mut V, tables: &[&Ranks]) {
    let _ = crate::walk::visit_expressions_mut(stmts, |e| {
        let (left, right) = tables.iter().fold((false, false), |(a, b), r| {
            let (x, y) = misread(r, e);
            (a || x, b || y)
        });
        match e {
            ast::Expr::BinaryOp { left: l, right: r, .. } => {
                if left {
                    wrap(&mut **l);
                }
                if right {
                    wrap(&mut **r);
                }
            }
            ast::Expr::UnaryOp { expr, .. } if left => wrap(&mut **expr),
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

fn wrap(e: &mut ast::Expr) {
    let inner = take(e);
    *e = ast::Expr::Nested(Box::new(inner));
}

/// The statements of a Spark parse, grouped as Spark groups them (`sparksql::turned`, right after the parse): the bit
/// operators regrouped, and nested where generic would read them otherwise.
pub fn spark(stmts: &mut Vec<ast::Statement>) {
    reflow_all(stmts, &SPARK);
    nest(stmts, &[&GENERIC]);
}

/// The statements of a Spark parse, nested where Postgres would read their operators otherwise, so Pondra reads Spark's
/// grouping (`sparksql::turned`, last).
pub fn spelled(stmts: &mut Vec<ast::Statement>) { nest(stmts, &[&GENERIC, &POSTGRES]); }

#[cfg(test)]
mod tests {
    use super::*;

    fn grouped(sql: &str) -> String { text(sql).into_owned() }

    /// An operator written with no blank beside a name is that operator, and grouped as one.
    #[test]
    fn operators_glued_to_names_stand_apart() {
        for (sql, want) in [
            ("SELECT tags@>'{a}', t.\"T\"@>x, doc#>'{a}', doc#>>'{a,b}', doc#-'{a}'", "SELECT tags @>'{a}', t.\"T\"@>x, doc #>'{a}', doc #>>'{a,b}', doc #-'{a}'"),
            ("SELECT 5 #3, a#b, t.a #(b), (a)#(b), a#2|1, @(-5)", "SELECT 5  # 3, a # b, t.a  # (b), (a) # (b), a # 2|1, @ (-5)"),
            ("SELECT #1, emp# FROM t WHERE emp#>0 AND emp#-1 = 2 ORDER BY #2", "SELECT #1, emp# FROM t WHERE emp#>0 AND emp#-1 = 2 ORDER BY #2"),
            ("SELECT 5::int #3, '5' #3, CASE WHEN a THEN #1 END #3, year #b, t.value #3", "SELECT 5::int  # 3, '5'  # 3, CASE WHEN a THEN #1 END  # 3, year  # b, t.value  # 3"),
            ("SELECT DISTINCT #1 FROM t GROUP BY #1 HAVING #1 > 2 AND #2", "SELECT DISTINCT #1 FROM t GROUP BY #1 HAVING #1 > 2 AND #2"),
            ("SELECT '#1 a#b' AS \"x#y\"", "SELECT '#1 a#b' AS \"x#y\""),
        ] {
            assert_eq!(apart(sql), want, "{sql}");
        }
        assert_eq!(grouped("SELECT j#>'{a}'->'b', j#>>'{a}' || 'x' FROM t"), grouped("SELECT j #> '{a}' -> 'b', j #>> '{a}' || 'x' FROM t"));
        assert_ne!(grouped("SELECT j#>'{a}'->'b'"), "SELECT j#>'{a}'->'b'");
    }

    #[test]
    fn text_groups_right_side_operators_as_postgres_does() {
        assert_eq!(grouped("SELECT doc ->> 'a' = 'x' FROM t"), "SELECT (doc ->> 'a') = 'x' FROM t");
        assert_eq!(grouped("SELECT * FROM t WHERE doc -> 'zz' IS NULL"), "SELECT * FROM t WHERE (doc -> 'zz') IS NULL");
        assert_eq!(grouped("SELECT doc #>> '{b,0}' = '1' FROM t"), "SELECT (doc #>> '{b,0}') = '1' FROM t");
        assert_eq!(grouped("SELECT doc ->> 'a' LIKE 'x%' FROM t"), "SELECT (doc ->> 'a') LIKE 'x%' FROM t");
        assert_eq!(grouped("SELECT doc ->> 'a' IN ('x', 'y') FROM t"), "SELECT (doc ->> 'a') IN ('x', 'y') FROM t");
        assert_eq!(grouped("SELECT doc ->> 'a' || 'y' FROM t"), "SELECT (doc ->> 'a') || 'y' FROM t");
        assert_eq!(grouped("SELECT doc -> 'a' || 'b' = 'x' FROM t"), "SELECT (doc -> 'a') || 'b' = 'x' FROM t");
        assert_eq!(grouped("SELECT doc ->> 'a' = ANY(ARRAY['x']) FROM t"), "SELECT (doc ->> 'a') = ANY(ARRAY['x']) FROM t");
        assert_eq!(grouped("SELECT * FROM t WHERE doc -> 'n' >= ALL(SELECT doc -> 'n' FROM t)"), "SELECT * FROM t WHERE (doc -> 'n') >= ALL(SELECT doc -> 'n' FROM t)");
    }

    #[test]
    fn text_groups_left_side_operators_as_postgres_does() {
        assert_eq!(grouped("SELECT * FROM t WHERE 'x' = doc ->> 'a'"), "SELECT * FROM t WHERE 'x' = (doc ->> 'a')");
        assert_eq!(grouped("SELECT x = doc -> 'a' || 'b' FROM t"), "SELECT x = (doc -> 'a') || 'b' FROM t");
        assert_eq!(grouped("SELECT doc -> 'a' -> 'b' = 'x' FROM t"), "SELECT (doc -> 'a' -> 'b') = 'x' FROM t");
        assert_eq!(grouped("SELECT 'z' || doc -> 'a' = 'x' FROM t"), "SELECT ('z' || doc -> 'a') = 'x' FROM t");
    }

    #[test]
    fn text_reads_question_operators_as_postgres_does() {
        // (`?` is a placeholder to the generic dialect, and so is the `?` of `?|` and `?&`: text with any of them is
        // read as Postgres's dialect reads it, each operator becoming the call Postgres names for it)
        assert_eq!(grouped("SELECT doc ? 'a' FROM t"), r#"SELECT jsonb_exists(doc, 'a') AS "?column?" FROM t"#);
        assert_eq!(grouped("SELECT * FROM t WHERE doc ? 'a' AND doc ->> 'a' = 'x'"), "SELECT * FROM t WHERE jsonb_exists(doc, 'a') AND (doc ->> 'a') = 'x'");
        assert_eq!(grouped("SELECT * FROM t WHERE doc ?| ARRAY['a', 'b']"), "SELECT * FROM t WHERE jsonb_exists_any(doc, ARRAY['a', 'b'])");
        assert_eq!(grouped("SELECT * FROM t WHERE doc ?& '{a}'"), "SELECT * FROM t WHERE jsonb_exists_all(doc, '{a}')");
        // (a RETURNING's items are named as a select list's: Postgres 16 names `RETURNING id, doc ? 'a'` id and ?column?)
        assert_eq!(grouped("DELETE FROM t WHERE doc ? 'a' RETURNING id, doc ? 'a'"), r#"DELETE FROM t WHERE jsonb_exists(doc, 'a') RETURNING id, jsonb_exists(doc, 'a') AS "?column?""#);
        assert_eq!(grouped("UPDATE t SET n = 1 RETURNING doc ?| ARRAY['a']"), r#"UPDATE t SET n = 1 RETURNING jsonb_exists_any(doc, ARRAY['a']) AS "?column?""#);
    }

    #[test]
    fn an_expression_is_grouped_as_postgres_groups_it() {
        // (a CHECK's, an expectation's or a SQL function's: Postgres 16 groups the same text this way, and names nothing)
        assert_eq!(expression("doc ? 'a'"), "jsonb_exists(doc, 'a')");
        assert_eq!(expression(" doc ->> 'a' = 'x' "), "(doc ->> 'a') = 'x'");
        assert_eq!(expression("doc ?| ARRAY['a'] AND n > 1"), "jsonb_exists_any(doc, ARRAY['a']) AND n > 1");
        assert!(matches!(expression("amount > 0"), Cow::Borrowed("amount > 0")), "nothing of JSON's: as written");
    }

    #[test]
    fn text_groups_column_keys_as_postgres_does() {
        // (no lambda form: `->>` and `#>>` take any key, a column too)
        assert_eq!(grouped("SELECT * FROM t WHERE doc ->> col = 'x'"), "SELECT * FROM t WHERE (doc ->> col) = 'x'");
        assert_eq!(grouped("SELECT * FROM t WHERE doc -> col = 'x'"), "SELECT * FROM t WHERE (doc -> col) = 'x'");
        assert_eq!(grouped("SELECT * FROM t WHERE doc #>> keys = 'x'"), "SELECT * FROM t WHERE (doc #>> keys) = 'x'");
    }

    #[test]
    fn lambdas_are_left_alone() {
        let lambda = "SELECT list_filter(l, y -> y > 0 AND y < 4) FROM t";
        assert!(matches!(text(lambda), Cow::Borrowed(_)), "a lambda's body is a column, never a key");
        assert!(matches!(text("SELECT list_transform(l, x -> 'p' || x) FROM t"), Cow::Borrowed(_)), "a lambda whose body uses its name");
        assert!(matches!(text("SELECT list_transform(l, x -> x * 2) FROM t"), Cow::Borrowed(_)));
        assert!(matches!(text("SELECT COLUMNS(C -> c LIKE 'a%') FROM t"), Cow::Borrowed(_)), "its name, in other letters");
        assert_eq!(grouped("SELECT list_transform(l, x -> col || x) FROM t"), "SELECT list_transform(l, x -> col || x) FROM t", "a lambda whose body uses its name, with a column in it: as it was");
        // (its names in parentheses, or a field of its name, with a comparison in the body: each a lambda, as it was)
        for sql in ["SELECT list_filter(l, (x) -> x = 1) FROM t", "SELECT list_filter(l, (x, i) -> i % 2 = 1 AND x <> 'c') FROM t", "SELECT list_filter(l, x -> x.a = 1) FROM t", "SELECT list_filter(l, x -> x IS NULL) FROM t"] {
            assert!(matches!(text(sql), Cow::Borrowed(_)), "{sql}");
        }
        // (DuckDB's dot call has its list before the dot)
        for sql in ["SELECT n.list_filter(y -> y > 1) FROM t", "SELECT [1, 2].list_filter(y -> y > 1) FROM t", "SELECT n.list_filter(y -> y = 1 OR y = 2).len() FROM t", "SELECT n.list_transform(y -> y || 'z').list_filter(z -> z <> 'az') FROM t"] {
            assert!(matches!(text(sql), Cow::Borrowed(_)), "{sql}");
        }
        assert_eq!(grouped("SELECT l.list_filter(d -> d ->> 'n' = '1') FROM t"), "SELECT l.list_filter(d -> ((d ->> 'n') = '1')) FROM t");
        assert_eq!(grouped("SELECT * FROM t WHERE (doc) -> 'a' = 'x'"), "SELECT * FROM t WHERE ((doc) -> 'a') = 'x'", "a name in parentheses the key doesn't use: JSON's");
        // (only a function that takes lambdas has one, so a second read of the name is JSON's anywhere else)
        assert_eq!(grouped("SELECT * FROM t WHERE doc -> 'a' = doc -> 'b'"), "SELECT * FROM t WHERE (doc -> 'a') = (doc -> 'b')");
        assert_eq!(grouped("SELECT coalesce(doc -> 'a' < doc -> 'b', true) FROM t"), "SELECT coalesce((doc -> 'a') < (doc -> 'b'), true) FROM t");
        assert_eq!(grouped("SELECT * FROM t WHERE doc -> 'a' IN (SELECT doc -> 'a' FROM t)"), "SELECT * FROM t WHERE (doc -> 'a') IN (SELECT doc -> 'a' FROM t)");
        assert_eq!(grouped("SELECT filter(doc, doc -> 'a' = 'x') FROM t"), "SELECT filter(doc, (doc -> 'a') = 'x') FROM t", "a name a user's function may have");
        // (a lambda's body is all that follows its arrow, JSON's operators in it grouped as elsewhere)
        assert_eq!(grouped("SELECT list_filter(l, d -> d ->> 'n' = '1') FROM t"), "SELECT list_filter(l, d -> ((d ->> 'n') = '1')) FROM t");
        assert_eq!(grouped("SELECT list_filter(l, d -> d ->> 'n' = d ->> 'm' AND d ->> 'k' <> '') FROM t"), "SELECT list_filter(l, d -> ((d ->> 'n') = (d ->> 'm')) AND (d ->> 'k') <> '') FROM t");
        assert_eq!(grouped("SELECT list_transform(l, d -> d -> 'a' ->> 'b') FROM t"), "SELECT list_transform(l, d -> (d -> 'a' ->> 'b')) FROM t");
        assert!(matches!(text("SELECT list_transform(l, x -> 1 || 'a') FROM t"), Cow::Borrowed(_)), "a lambda that doesn't read its name");
    }

    #[test]
    fn text_without_a_rewrite_is_borrowed() {
        assert!(matches!(text("SELECT ARRAY[1,2] @> ARRAY[1]"), Cow::Borrowed(_)), "an array's containment is DataFusion's");
        assert!(matches!(text("SELECT doc -> 'a' FROM t"), Cow::Borrowed(_)), "a JSON operator already grouped the way Postgres groups it");
        assert!(matches!(text("SELECT 1 FROM t"), Cow::Borrowed(_)), "no JSON operator at all");
        assert!(matches!(text("SELECT doc ->> 'a' = 'x' FROM t WHERE doc"), Cow::Owned(_)));
    }

    #[test]
    fn text_groups_path_deletion_as_postgres_does() {
        assert_eq!(grouped("SELECT doc #- '{a}' = '{}' FROM t"), "SELECT (doc #- '{a}') = '{}' FROM t");
        assert_eq!(grouped("SELECT doc #- '{a}' FROM t"), "SELECT doc #- '{a}' FROM t", "alone, it reads as it is");
    }

    #[test]
    fn distinct_from_ends_where_postgres_ends_it() {
        // (DuckDB 2.0 answers each the way Postgres groups it: `true IS DISTINCT FROM 1 = 1 AND false` is false)
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b OR c FROM t"), "SELECT (a IS DISTINCT FROM b) OR c FROM t");
        assert_eq!(grouped("SELECT * FROM t WHERE a IS NOT DISTINCT FROM b AND c = d"), "SELECT * FROM t WHERE (a IS NOT DISTINCT FROM b) AND c = d");
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b AND c OR d FROM t"), "SELECT (a IS DISTINCT FROM b) AND c OR d FROM t");
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b IS NULL FROM t"), "SELECT (a IS DISTINCT FROM b) IS NULL FROM t");
        assert_eq!(grouped("SELECT * FROM t JOIN u ON t.a IS NOT DISTINCT FROM u.a AND t.b IS NOT DISTINCT FROM u.b"), "SELECT * FROM t JOIN u ON (t.a IS NOT DISTINCT FROM u.a) AND t.b IS NOT DISTINCT FROM u.b");
        assert_eq!(grouped("SELECT a is distinct\n from b or c FROM t"), "SELECT (a IS DISTINCT FROM b) OR c FROM t", "any case, any space");
        // (what binds tighter than IS stays on the right side: a comparison, IN, BETWEEN and arithmetic)
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b IN (1, 2) OR c FROM t"), "SELECT (a IS DISTINCT FROM b IN (1, 2)) OR c FROM t");
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b BETWEEN 1 AND 2 AND c FROM t"), "SELECT (a IS DISTINCT FROM b BETWEEN 1 AND 2) AND c FROM t");
        assert_eq!(grouped("SELECT a IS DISTINCT FROM b OR c IS DISTINCT FROM d AND e FROM t"), "SELECT (a IS DISTINCT FROM b) OR (c IS DISTINCT FROM d) AND e FROM t");
        assert_eq!(expression("x IS DISTINCT FROM y OR z"), "(x IS DISTINCT FROM y) OR z");
        // (what stands before the IS ends with it, #1969's review H2)
        assert_eq!(grouped("SELECT p AND a IS DISTINCT FROM b OR c"), "SELECT p AND (a IS DISTINCT FROM b) OR c");
        assert_eq!(grouped("SELECT NOT a IS DISTINCT FROM b AND c"), "SELECT NOT (a IS DISTINCT FROM b) AND c");
        assert_eq!(grouped("SELECT doc ->> 'a' IS DISTINCT FROM 'x' OR c"), "SELECT ((doc ->> 'a') IS DISTINCT FROM 'x') OR c");
        assert_eq!(grouped("SELECT '2' = doc ->> 'a' IS NOT NULL"), "SELECT '2' = (doc ->> 'a') IS NOT NULL");
        assert_eq!(grouped("SELECT x LIKE doc ->> 'a' = true"), "SELECT (x LIKE (doc ->> 'a')) = true");
    }

    /// Every way to put an IS [NOT] DISTINCT FROM among ANDs, ORs, NOTs and `IS NULL`s: the tree is the one Postgres's rules
    /// build (each operator pops what binds no looser, from the left), and its print reads back as itself.
    #[test]
    fn random_conditions_with_distinct_from_group_as_postgres_does() {
        use datafusion::sql::sqlparser::dialect::GenericDialect;
        let mut seed = 11u64;
        let mut pick = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        for _ in 0..4_000 {
            // (the words, and beside them the text fully in parentheses as an operator-precedence reader builds it)
            let (mut text, mut operands, mut ops) = (String::new(), Vec::<String>::new(), Vec::<&str>::new());
            let binds = |op: &str| match op { "OR" => 10, "AND" => 20, "NOT" => 30, _ => IS };
            fn pop(operands: &mut Vec<String>, op: &str) {
                let r = operands.pop().unwrap();
                let all = if op == "NOT" { format!("(NOT {r})") } else { format!("({} {op} {r})", operands.pop().unwrap()) };
                operands.push(all);
            }
            for i in 0..2 + pick(5) {
                if i > 0 {
                    // (IS is not associative: one after another is a syntax error there, so it follows no other IS here)
                    let after_is = ops.last().is_some_and(|o| binds(o) == IS);
                    let op = match pick(4) { 0 | 1 if !after_is => ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"][pick(2) as usize], 0 | 2 => "AND", _ => "OR" };
                    while ops.last().is_some_and(|o| binds(o) >= binds(op)) {
                        pop(&mut operands, ops.pop().unwrap());
                    }
                    text += &format!(" {op} ");
                    ops.push(op);
                }
                if ops.last().is_none_or(|o| binds(o) < IS) && pick(3) == 0 {
                    text += "NOT ";
                    ops.push("NOT");
                }
                let name = ["a", "b", "c", "d"][pick(4) as usize].to_string();
                text += &name;
                operands.push(name);
            }
            while let Some(op) = ops.pop() {
                pop(&mut operands, op);
            }
            let want = operands.pop().unwrap();
            let read = |sql: &str| Parser::parse_sql(&GenericDialect {}, &format!("SELECT {sql}")).unwrap();
            let bare = |stmts: &[ast::Statement]| { // (the tree in parentheses everywhere: `Nested` or not is no difference)
                let mut s = stmts.to_vec();
                let _ = crate::walk::visit_expressions_mut(&mut s, |e| {
                    if rank(e).is_some() {
                        let inner = take(e);
                        *e = ast::Expr::Nested(Box::new(inner));
                    } else if matches!(e, ast::Expr::Nested(n) if matches!(**n, ast::Expr::Nested(_))) {
                        *e = unnest(take(e));
                    }
                    ControlFlow::<()>::Continue(())
                });
                written(&s)
            };
            let mut got = read(&text);
            regroup(&mut got);
            assert_eq!(bare(&got), bare(&read(&want)), "{text}");
            assert_eq!(bare(&read(&expression(&text))), bare(&got), "{text}: its print");
            assert_eq!(expression(&expression(&text)), expression(&text), "{text}: twice");
        }
    }

    #[test]
    fn distinct_from_already_ended_is_as_written() {
        assert!(matches!(text("SELECT a IS DISTINCT FROM b FROM t"), Cow::Borrowed(_)), "nothing after its right side");
        assert!(matches!(text("SELECT a IS DISTINCT FROM (b OR c) FROM t"), Cow::Borrowed(_)), "parentheses the text has");
        assert!(matches!(text("SELECT a IS DISTINCT FROM b + 1 = c FROM t"), Cow::Borrowed(_)), "tighter than IS: Postgres reads it so too");
        assert!(matches!(text("SELECT (a IS DISTINCT FROM b) OR c FROM t"), Cow::Borrowed(_)));
        assert!(matches!(text("SELECT DISTINCT a FROM t WHERE a OR b"), Cow::Borrowed(_)), "SELECT DISTINCT is no DISTINCT FROM");
        assert!(!distinct_from("SELECT DISTINCT from_date FROM t") && distinct_from("a IS NOT DISTINCT/**/FROM b"));
        assert!(!distinct_from("SELECT DISTINCT * FROM t") && !distinct_from("SELECT DISTINCT ON (a) a FROM t"), "no IS before it (11-10 audit L8)");
        assert!(!distinct_from("SELECT a IS NOT NULL, DISTINCT FROM t") && distinct_from("x is\n distinct from y"));
    }

    /// Each grouping answers as DuckDB 2.0 does, run: with booleans the old reading answered otherwise, with no error.
    #[tokio::test]
    async fn distinct_from_answers_as_postgres_does() {
        let ctx = datafusion::prelude::SessionContext::new();
        for (sql, want) in [
            ("SELECT true IS DISTINCT FROM false OR true", "true"),
            ("SELECT true IS DISTINCT FROM 1 = 1 AND false", "false"),
            ("SELECT true IS NOT DISTINCT FROM false AND false OR true", "true"),
            ("SELECT 1 IS DISTINCT FROM 2 IS NULL", "false"),
            ("SELECT NOT 1 IS DISTINCT FROM 1", "true"),
            ("SELECT 1 = 2 AND 1 IS DISTINCT FROM 1 OR 1 = 1", "true"),
            ("SELECT NOT 1 IS DISTINCT FROM 1 AND false", "false"),
        ] {
            let batches = ctx.sql(&text(sql)).await.unwrap().collect().await.unwrap();
            let got = datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap();
            assert_eq!(got, want, "{sql}");
        }
    }

    #[test]
    fn bit_operators_group_as_postgres_does() {
        for (sql, want) in [
            ("SELECT 8 >> 1 & 3", "SELECT (8 >> 1) & 3"),
            ("SELECT 4 | 5 & 3", "SELECT (4 | 5) & 3"),
            ("SELECT 5 | 3 << 1", "SELECT (5 | 3) << 1"),
            ("SELECT 1 | 2 << 1 & 7", "SELECT ((1 | 2) << 1) & 7"),
            ("SELECT ~1 + 3", "SELECT ~(1 + 3)"),
            ("SELECT 2 * ~1 + 3", "SELECT 2 * ~(1 + 3)"),
            ("SELECT ~1 || 'x'", "SELECT (~1) || 'x'"),
            ("SELECT 'x' || a - b", "SELECT 'x' || (a - b)"),
            ("SELECT a + b || 'x'", "SELECT (a + b) || 'x'"),
            ("SELECT 'x' || 5 - 2 ^ 2", "SELECT 'x' || (5 - (2 ^ 2))"),
            ("SELECT doc -> 'a' | 5 & 3", "SELECT ((doc -> 'a') | 5) & 3"),
        ] {
            assert_eq!(grouped(sql), want, "{sql}");
        }
        for sql in ["SELECT a || b || c", "SELECT 1 + 2 * 3", "SELECT (4 | 5) & 3", "SELECT 4 & 5 | 3", "SELECT 'a & b' || c"] {
            assert_eq!(grouped(sql), sql, "{sql}: as written");
        }
    }

    /// The statements of a Spark text, read by the Spark grammar and grouped as `spark` and `spelled` make them.
    fn spark_set(sql: &str) -> String {
        let mut stmts = Parser::parse_sql(&datafusion::sql::sqlparser::dialect::SparkSqlDialect {}, sql).unwrap();
        spark(&mut stmts);
        spelled(&mut stmts);
        written(&stmts)
    }

    #[test]
    fn spark_bit_operators_are_read_as_spark_groups_them() {
        assert_eq!(spark_set("SELECT ~2 * 3"), "SELECT (~2) * 3");
        assert_eq!(spark_set("SELECT 4 | 5 & 3"), "SELECT 4 | (5 & 3)");
        assert_eq!(spark_set("SELECT 'x' || 5 - 3"), "SELECT ('x' || 5) - 3");
        assert_eq!(spark_set("SELECT 1 + 2 || 'x'"), "SELECT (1 + 2) || 'x'");
    }

    /// Strips every `Nested`, as the parse of the same text without its parentheses has none.
    fn unnested(stmts: &mut Vec<ast::Statement>) {
        let _ = crate::walk::visit_expressions_mut(stmts, |e| {
            if matches!(e, ast::Expr::Nested(_)) {
                *e = unnest(take(e));
            }
            ControlFlow::<()>::Continue(())
        });
    }

    /// A random expression of 2-7 operands over `ops`, with parentheses; `prefixes` adds `~` and `-` before some operands.
    fn random_expr(state: &mut u64, prefixes: bool) -> String {
        let mut next = || {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        };
        let ops = ["+", "-", "*", "/", "%", "||", "|", "&", "<<", ">>"];
        let leaves = ["1", "2", "a", "b", "7"];
        let n = 2 + (next() % 6) as usize;
        let (mut out, mut depth) = (String::new(), 0);
        for i in 0..n {
            if next() % 4 == 0 {
                out.push_str("( ");
                depth += 1;
            }
            if prefixes && next() % 5 == 0 {
                out.push_str("~ ");
            }
            if prefixes && next() % 8 == 0 {
                out.push_str("- ");
            }
            out.push_str(leaves[(next() % 5) as usize]);
            if depth > 0 && next() % 3 == 0 {
                out.push_str(" )");
                depth -= 1;
            }
            if i + 1 < n {
                out.push_str(&format!(" {} ", ops[(next() % ops.len() as u64) as usize]));
            }
        }
        for _ in 0..depth {
            out.push_str(" )");
        }
        out
    }

    #[test]
    fn random_bit_expressions_group_as_postgres_does() {
        use datafusion::sql::sqlparser::dialect::{GenericDialect, PostgreSqlDialect};
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        for _ in 0..4_000 {
            let sql = format!("SELECT {}", random_expr(&mut state, false));
            let mut generic = Parser::parse_sql(&GenericDialect {}, &sql).unwrap();
            regroup(&mut generic);
            unnested(&mut generic);
            let mut pg = Parser::parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
            unnested(&mut pg);
            assert_eq!(format!("{generic:?}"), format!("{pg:?}"), "{sql}");
        }
    }

    #[test]
    fn random_prefixed_expressions_print_as_their_tree() {
        use datafusion::sql::sqlparser::dialect::GenericDialect;
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..4_000 {
            let sql = format!("SELECT {}", random_expr(&mut state, true));
            let mut stmts = Parser::parse_sql(&GenericDialect {}, &sql).unwrap();
            regroup(&mut stmts);
            let printed = written(&stmts);
            let mut reparsed = Parser::parse_sql(&GenericDialect {}, &printed).unwrap();
            assert_eq!(written(&reparsed), printed, "{sql} printed as {printed}");
            assert!(!regroup(&mut reparsed), "{sql}: the print {printed} is regrouped again");
        }
    }
}
