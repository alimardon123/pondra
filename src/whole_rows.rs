//! A table's name as its row. Postgres and DuckDB read a relation's bare name as the row it stands for: `count(b)`, `b IS NULL`,
//! `SELECT b FROM b`, `array_agg(b)`. DataFusion refuses those ("No field named b"), and `count(b.*)` after a LEFT JOIN, which it
//! makes `count(1)`, counts the rows with no `b` where both databases count the rows with a `b`. Here the planner's refusal of
//! `count(b.*)` (`counts`) is taken, and each statement the planner refuses for a name is written with the rows those names are
//! (`written`, from `engine`'s `planned_in`): an ordinary statement pays nothing.
//!
//! Postgres says a row by a star too, wherever a value stands: `row_to_json(t.*)`, `WHERE a.* IS DISTINCT FROM b.*`,
//! `md5(t.*::text)`. The parser reads a star in a list alone, so such a one is written in the text, before a parse, as a name that
//! no column has (`starred`, `STAR`), which the planner refuses and `written` makes the row.

use datafusion::execution::SessionState;
use datafusion::common::TableReference;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawAggregateExpr};
use datafusion::logical_expr::Expr;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast;
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::keywords::Keyword as K;
use datafusion::sql::sqlparser::tokenizer::Token;
use futures::future::BoxFuture;
use std::borrow::Cow;
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::text::{self, Solid, STAR};

/// What a name ends in where its row is compared with another one (`Write::compared`), after any `STAR`: the row's fields then have
/// their places' names, as a comparison takes them.
const PLACED: char = '\u{2}';

/// The parts of the name of the relation whose row `name` is by a star: `t` of `t.*`, `s` and `t` of `s.t.*`.
pub(crate) fn by_a_star(name: &str) -> Option<Vec<String>> { Some(name.strip_suffix(STAR)?.split(STAR).map(str::to_string).collect()) }

/// The name of a column that `i` alone gives a query: a row said by a star is called as its relation is.
pub(crate) fn name_of(i: &ast::Ident) -> String {
    let name = text::ident(i);
    by_a_star(&name).and_then(|mut parts| parts.pop()).unwrap_or(name)
}

/// A refusal with such a name in it, in the statement's words.
pub(crate) fn told(e: datafusion::error::DataFusionError) -> datafusion::error::DataFusionError {
    match e.to_string() {
        said if said.contains(STAR) => crate::codes::refused("42703", text::as_said(said)),
        _ => e,
    }
}

/// The front's pass (`passes.rs`) over a text with a star after a dot.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "whole_rows.starred", order: 35, words: vec![], marks: vec![&[".", "*"]], literals: false, run: crate::passes::Run::Text(starred) }
}

/// `sql` with each `t.*` that is a value, and no item of a list, as a name of its own (`STAR`).
fn starred(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    // (after a comparison's sign, a word, a bracket or a comma, or before a sign: a star right after SELECT is a list's, most are)
    static MAY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        let name = r#"(?:(?:"[^"]*"|\w+)\s*\.\s*)+\*"#;
        crate::text::look(&format!(r"(?i)\.\s*\*\s*(?:::|[=<>!]|is\b|in\b|not\s+in\b)|(?:[=<>(\[:]|\b(?:from|and|or|not|where|on|having|when|then|else|by|distinct|all)\b)\s*\(*\s*{name}|,\s*{name}\s*(?:[),;\]]|order\b|asc\b|desc\b|nulls\b|limit\b|offset\b|$)"))
    });
    if !MAY.is_match(sql) {
        return Ok(Cow::Borrowed(sql));
    }
    let Some(tokens) = text::tokens(sql) else { return Ok(Cow::Borrowed(sql)) };
    let t = tokens.solid();
    let mut edits = vec![];
    for star in 2..t.len() {
        if !matches!((t[star - 2].token, t[star - 1].token, t[star].token), (Token::Word(_), Token::Period, Token::Mul)) {
            continue;
        }
        let mut first = star - 2;
        while first >= 2 && matches!((t[first - 1].token, t[first - 2].token), (Token::Period, Token::Word(_))) {
            first -= 2;
        }
        if !(first > 0 && matches!(t[first - 1].token, Token::Period)) && is_value(&t, first, star) {
            let part = |i: usize| match t[i].token {
                Token::Word(w) if w.quote_style.is_some() => format!("{}{STAR}", w.value),
                part => format!("{}{STAR}", part.to_string().to_ascii_lowercase()),
            };
            edits.push((t[first].start, t[star].end, text::quoted(&(first..star).step_by(2).map(part).collect::<String>())));
        }
    }
    Ok(match edits.is_empty() {
        true => Cow::Borrowed(sql),
        false => text::spliced(sql, edits).map_or(Cow::Borrowed(sql), Cow::Owned),
    })
}

/// The word that token `i` is, if it is one without quotes.
fn word(t: &[Solid], i: usize) -> Option<K> {
    match t.get(i)?.token {
        Token::Word(w) if w.quote_style.is_none() => Some(w.keyword),
        _ => None,
    }
}

/// Is the star of tokens `first` to `last`, which are `t.*` or that in brackets, a value: compared or cast, an argument of a call, an
/// item of a list in brackets, a key to sort, group or partition by? Else it is an item of a SELECT's or a RETURNING's list, or none
/// that a row may be (`count(t.*)`, `COLUMNS(t.*)`, `rows_behind(sales.*)`, a view's measures; `row(t.*)`, whose fields are the row's
/// own, is refused).
fn is_value(t: &[Solid], first: usize, last: usize) -> bool {
    let word = |i: usize| word(t, i);
    let signed = |i: usize| matches!(t.get(i).map(|t| t.token), Some(Token::Eq | Token::DoubleEq | Token::Neq | Token::Lt | Token::Gt | Token::LtEq | Token::GtEq));
    let after = last + 1;
    if signed(after) || matches!(t.get(after).map(|t| t.token), Some(Token::DoubleColon)) || matches!(word(after), Some(K::IS | K::IN)) || word(after) == Some(K::NOT) && word(after + 1) == Some(K::IN) {
        return true;
    }
    let Some(before) = first.checked_sub(1) else { return false };
    if signed(before) || matches!(t[before].token, Token::RArrow | Token::Assignment) {
        return true;
    }
    match word(before) {
        Some(K::AND | K::OR | K::NOT | K::WHERE | K::ON | K::HAVING | K::QUALIFY | K::WHEN | K::THEN | K::ELSE) => return true,
        Some(K::FROM) => return before >= 2 && word(before - 1) == Some(K::DISTINCT) && matches!(word(before - 2), Some(K::IS | K::NOT)), // (`IS DISTINCT FROM t.*`)
        _ => {}
    }
    // (back to what opens the list it is in)
    let mut depth = 0;
    for j in (0..first).rev() {
        match t[j].token {
            Token::RParen | Token::RBracket | Token::RBrace => depth += 1,
            Token::LParen | Token::LBracket | Token::LBrace if depth > 0 => depth -= 1,
            Token::LBracket | Token::LBrace => return true,
            Token::LParen => {
                let alone = first == j + 1 && matches!(t.get(after).map(|t| t.token), Some(Token::RParen));
                let called = match j.checked_sub(1).map(|j| t[j].token) {
                    Some(Token::Word(w)) if w.quote_style.is_some() || !BEFORE_BRACKETS.contains(&w.keyword) => Some(w.value.to_ascii_lowercase()),
                    _ => None,
                };
                return match called {
                    Some(name) => !["count", "columns", "row", "struct", "rows_behind"].contains(&name.as_str()),
                    None => alone && is_value(t, j, after),
                };
            }
            Token::SemiColon if depth == 0 => return false,
            _ if depth > 0 => {}
            _ => match word(j) {
                Some(K::SELECT | K::RETURNING | K::VALUES | K::SET | K::FROM) => return false,
                Some(K::BY) => return j > 0 && matches!(word(j - 1), Some(K::ORDER | K::PARTITION | K::GROUP)),
                _ => {}
            },
        }
    }
    false
}

/// The words a bracket after which is no call's.
const BEFORE_BRACKETS: &[K] = &[
    K::SELECT, K::DISTINCT, K::ALL, K::ANY, K::SOME, K::FROM, K::WHERE, K::AND, K::OR, K::NOT, K::ON, K::HAVING, K::QUALIFY, K::WHEN, K::THEN, K::ELSE, K::CASE, K::IN, K::BETWEEN, K::LIKE, K::IS, K::BY, K::USING,
    K::VALUES, K::AS, K::JOIN, K::LATERAL, K::RETURNING, K::SET, K::OVER, K::FILTER, K::LIMIT, K::OFFSET, K::INTO, K::EXISTS, K::UNION, K::EXCEPT, K::INTERSECT, K::EXCLUDE, K::REPLACE,
];

/// Whether the planner's words refuse a name (`No field named X`), which `written` may answer.
pub(crate) fn refused(said: &str) -> bool { said.contains("No field named ") }

/// The planner's refusal of `count(b.*)` (`plan_aggregate`), before DataFusion's own planner counts it as `count(1)`: `written`
/// then writes it. `count(*)` and every other call go on as they are.
pub(crate) fn counts() -> Arc<dyn ExprPlanner> {
    #[derive(Debug)]
    struct Counts;
    impl ExprPlanner for Counts {
        #[expect(deprecated)]
        fn plan_aggregate(&self, raw: RawAggregateExpr) -> datafusion::error::Result<PlannerResult<RawAggregateExpr>> {
            if let ([Expr::Wildcard { qualifier: Some(q), .. }], "count") = (raw.args.as_slice(), raw.func.name()) {
                return datafusion::common::plan_err!("No field named {}.", dotted(q));
            }
            Ok(PlannerResult::Original(raw))
        }
    }
    Arc::new(Counts)
}

/// A relation's name as `Item::said` has it.
fn dotted(q: &TableReference) -> String { [q.catalog(), q.schema(), Some(q.table())].into_iter().flatten().collect::<Vec<_>>().join(".") }

/// A FROM item: the name the statement knows it by, its columns as the planner reads them (`None` where it can't say), and
/// whether an outer join pads it with NULLs.
struct Item {
    name: String,
    /// The parts of its whole name: a table's with no alias as the FROM writes it (`sales.orders`), else `name` alone.
    whole: Vec<String>,
    padded: bool,
    /// Whether it is a call that gives a value a row (`generate_series(1, 3)`, `unnest(l)`): its row is that value, as Postgres has it,
    /// under whatever name (`AS g(x)`).
    value: bool,
    /// The item as `SELECT * FROM <item> LIMIT 0`, under the WITH it sits in.
    probe: ast::Query,
    /// The names a subquery's own list says for all of its columns: what a LATERAL one's are, whose probe, alone, can't be planned.
    listed: Option<Vec<String>>,
    columns: Option<Vec<String>>,
}

impl Item {
    /// Whether `parts` name it: its whole name, or the end of it; and `public.t` a table the FROM says as `t`.
    fn is(&self, parts: &[String]) -> bool { self.whole.ends_with(parts) || parts.first().is_some_and(|s| s == text::PUBLIC) && self.whole == parts[1..] }
}

/// The FROM items a SELECT reads, and the names its list gives (a name of the query's own, which is an alias before it is a row).
#[derive(Default)]
struct Scope {
    items: Vec<Item>,
    aliases: Vec<String>,
    /// A FROM item with no name of its own (an UNNEST, a table function's alias-less call): no name of the query is written.
    opaque: bool,
}

/// Each query's scope, and that of each SELECT of a set operation, in the order the walk enters them (`Write` walks them in the same
/// order). A query of one SELECT shares its scope: its ORDER BY reads what the SELECT does.
#[derive(Default)]
struct Gather {
    scopes: Vec<Scope>,
    /// The CTEs the query entered may read, each with where its query stands in the statement, and whether any of them is RECURSIVE.
    ctes: Vec<(usize, ast::Cte)>,
    recursive: bool,
    /// Each open query's CTE count and RECURSIVE flag before it, and the CTEs it can't read: what leaving it puts back. And whether it
    /// is a set operation.
    open: Vec<(usize, bool, Vec<(usize, ast::Cte)>, bool)>,
}

impl ast::Visitor for Gather {
    type Break = ();

    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
        let at = |q: &ast::Query| std::ptr::from_ref(q) as usize;
        // (a CTE's own query reads the CTEs before it: one that read itself could never be planned, so its items had no columns)
        let own = self.ctes.iter().position(|(i, _)| *i == at(q)).filter(|_| !self.recursive);
        let hidden = own.map_or_else(Vec::new, |i| self.ctes.split_off(i));
        let sets = is_set(&q.body);
        self.open.push((self.ctes.len(), self.recursive, hidden, sets));
        if let Some(with) = &q.with {
            self.ctes.extend(with.cte_tables.iter().map(|c| (at(&c.query), c.clone())));
            self.recursive |= with.recursive;
        }
        self.scopes.push(match &*q.body {
            ast::SetExpr::Select(s) => scope_of(s, &|factor| self.read_by(factor)),
            _ => Scope { aliases: first_aliases(&q.body), ..Scope::default() },
        });
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
        if self.open.last().is_some_and(|open| open.3) {
            self.scopes.push(scope_of(s, &|factor| self.read_by(factor)));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        if let Some((n, recursive, hidden, _)) = self.open.pop() {
            self.ctes.truncate(n);
            self.ctes.extend(hidden);
            self.recursive = recursive;
        }
        ControlFlow::Continue(())
    }
}

impl Gather {
    /// The WITH that `factor` is read in: the CTEs it names, and those that these name. (One it doesn't name may hold a name still to
    /// be written, a RECURSIVE one the very query that `factor` is in, and could not be planned.)
    fn read_by(&self, factor: &ast::TableFactor) -> Option<ast::With> {
        if self.ctes.is_empty() {
            return None;
        }
        fn names<N: ast::Visit>(node: &N) -> Vec<String> {
            let mut names = vec![];
            let _ = crate::walk::visit_relations(node, |name| {
                names.extend(crate::star_names::parts(name).filter(|parts| parts.len() == 1).into_iter().flatten());
                ControlFlow::<()>::Continue(())
            });
            names
        }
        let mut read: Vec<Option<ast::Cte>> = vec![None; self.ctes.len()];
        let mut open: Vec<(String, usize)> = names(factor).into_iter().map(|name| (name, self.ctes.len())).collect();
        while let Some((name, before)) = open.pop() {
            let Some(i) = self.ctes[..before].iter().rposition(|(_, c)| text::ident(&c.alias.name) == name) else { continue };
            if read[i].is_none() {
                let mut c = self.ctes[i].1.clone();
                // (the first rows of one that reads itself name its columns; the others may hold a name still to be written)
                if self.recursive && names(&c.query).contains(&name) {
                    if let ast::SetExpr::SetOperation { left, .. } = c.query.body.as_ref() {
                        let first = left.clone();
                        c.query.body = first;
                    }
                }
                let before = if self.recursive { self.ctes.len() } else { i };
                open.extend(names(&c.query).into_iter().map(|name| (name, before)));
                read[i] = Some(c);
            }
        }
        let cte_tables: Vec<ast::Cte> = read.into_iter().flatten().collect();
        (!cte_tables.is_empty()).then(|| ast::With { with_token: AttachedToken::empty(), recursive: self.recursive, cte_tables })
    }
}

/// Whether a query's body is a set operation, whose SELECTs each read a FROM of their own.
fn is_set(body: &ast::SetExpr) -> bool { matches!(body, ast::SetExpr::SetOperation { .. }) }

/// The names that `s`'s list gives by an AS.
fn aliases(s: &ast::Select) -> Vec<String> {
    s.projection.iter().filter_map(|item| match item {
        ast::SelectItem::ExprWithAlias { alias, .. } => Some(text::ident(alias)),
        _ => None,
    }).collect()
}

/// The names a set operation's rows have by an AS: its first SELECT's.
fn first_aliases(body: &ast::SetExpr) -> Vec<String> {
    match body {
        ast::SetExpr::Select(s) => aliases(s),
        ast::SetExpr::SetOperation { left, .. } => first_aliases(left),
        _ => vec![],
    }
}

/// The scope of `s`; `with` tells the WITH that an item is read in.
fn scope_of(s: &ast::Select, with: &dyn Fn(&ast::TableFactor) -> Option<ast::With>) -> Scope {
    let mut from = vec![];
    let mut scope = Scope { aliases: aliases(s), ..Scope::default() };
    s.from.iter().for_each(|twj| relations(twj, &mut from));
    for (factor, padded) in from {
        let whole = match &factor {
            ast::TableFactor::Table { name, alias: None, .. } => crate::star_names::parts(name),
            _ => None,
        };
        let (value, listed) = (gives_a_value(&factor), listed(&factor));
        match (item_name(&factor), probe_of(with(&factor), factor)) {
            (Some(name), Some(probe)) => scope.items.push(Item { whole: whole.unwrap_or_else(|| vec![name.clone()]), name, padded, value, probe, listed, columns: None }),
            _ => scope.opaque = true,
        }
    }
    scope
}

/// The columns of the subquery `f`, where its list names each one: by an AS, or as the column it is.
fn listed(f: &ast::TableFactor) -> Option<Vec<String>> {
    let ast::TableFactor::Derived { subquery, alias, .. } = f else { return None };
    let ast::SetExpr::Select(s) = subquery.body.as_ref() else { return None };
    let given: Vec<String> = alias.iter().flat_map(|a| &a.columns).map(|c| text::ident(&c.name)).collect();
    let own = s.projection.iter().map(|item| match item {
        ast::SelectItem::ExprWithAlias { alias, .. } | ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(alias)) => Some(text::ident(alias)),
        ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(parts)) => parts.last().map(text::ident),
        _ => None,
    }).collect::<Option<Vec<String>>>()?;
    let named = given.len();
    Some(given.into_iter().chain(own.into_iter().skip(named)).collect())
}

/// Whether `f` is `generate_series(…)` or the `unnest` of one list, with no number beside each value.
pub(crate) fn gives_a_value(f: &ast::TableFactor) -> bool {
    match f {
        ast::TableFactor::Table { name, args: Some(_), with_ordinality: false, .. } => matches!(text::object(name).as_str(), "generate_series" | "unnest"),
        ast::TableFactor::UNNEST { array_exprs, with_offset: false, with_ordinality: false, .. } => array_exprs.len() == 1,
        ast::TableFactor::Derived { subquery, .. } => matches!(subquery.body.as_ref(), ast::SetExpr::Select(s) if s.optimizer_hints.iter().any(|h| h.text == crate::lateral::VALUE)),
        _ => false,
    }
}

/// `twj`'s items, each with whether an outer join pads it: the right side of a LEFT, the left of a RIGHT, both of a FULL, and all
/// that is inside a padded side. An operator not known to be inner pads both sides (the answer is the same, only slower).
fn relations(twj: &ast::TableWithJoins, out: &mut Vec<(ast::TableFactor, bool)>) {
    let start = out.len();
    factor(&twj.relation, out);
    for join in &twj.joins {
        let (left, right) = pads(&join.join_operator);
        if left {
            out[start..].iter_mut().for_each(|(_, p)| *p = true);
        }
        let at = out.len();
        factor(&join.relation, out);
        if right {
            out[at..].iter_mut().for_each(|(_, p)| *p = true);
        }
    }
}

/// `f` as items: a nested join's own, else `f` itself.
fn factor(f: &ast::TableFactor, out: &mut Vec<(ast::TableFactor, bool)>) {
    match f {
        ast::TableFactor::NestedJoin { table_with_joins, .. } => relations(table_with_joins, out),
        f => out.push((f.clone(), false)),
    }
}

/// Which sides of a join an outer join pads: (left, right).
fn pads(op: &ast::JoinOperator) -> (bool, bool) {
    match op {
        ast::JoinOperator::Join(_) | ast::JoinOperator::Inner(_) | ast::JoinOperator::CrossJoin(_) => (false, false),
        ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_) => (false, true),
        ast::JoinOperator::Right(_) | ast::JoinOperator::RightOuter(_) => (true, false),
        _ => (true, true),
    }
}

/// The name a FROM item is known by in the statement, as the session folds it: its alias, or a table's last name.
pub(crate) fn item_name(f: &ast::TableFactor) -> Option<String> {
    match f {
        ast::TableFactor::Table { alias: Some(a), .. } | ast::TableFactor::Derived { alias: Some(a), .. } | ast::TableFactor::UNNEST { alias: Some(a), .. } => Some(text::ident(&a.name)),
        ast::TableFactor::Table { name, alias: None, .. } => match name.0.last()? {
            ast::ObjectNamePart::Identifier(id) => Some(text::ident(id)),
            _ => None,
        },
        _ => None,
    }
}

/// `SELECT * FROM <factor> LIMIT 0` under `with`: how the planner reads the item's columns.
fn probe_of(with: Option<ast::With>, factor: ast::TableFactor) -> Option<ast::Query> {
    let ast::Statement::Query(mut q) = Parser::new(&GenericDialect {}).try_with_sql("SELECT * FROM t LIMIT 0").ok()?.parse_statement().ok()? else { return None };
    let ast::SetExpr::Select(select) = q.body.as_mut() else { return None };
    select.from.first_mut()?.relation = factor;
    q.with = with;
    Some(*q)
}

/// The columns the planner gives `probe`'s rows (None for none, or a probe it refuses: an item that reads an outer row, or one with
/// a name in it that a further round writes).
async fn columns_of(state: &SessionState, probe: ast::Query) -> Option<Vec<String>> {
    let sql = text::print(&probe);
    let plan = match state.statement_to_plan(DfStatement::Statement(Box::new(ast::Statement::Query(Box::new(probe))))).await {
        Ok(plan) => plan,
        Err(e) if refused(&e.to_string()) => return None,
        // (what a statement's other refusals are answered by: a VALUES of two types, two columns of one name)
        Err(_) => crate::engine::probed(state, &sql).await.ok()?,
    };
    let mut names: Vec<String> = plan.schema().fields().iter().map(|f| f.name().to_string()).collect();
    if names.len() > text::NAMES.len() && text::NAMES.iter().all(|n| names.iter().any(|name| name == n)) {
        names.retain(|n| !text::NAMES.contains(&n.as_str()) && n != "_deleted"); // (the table a write changes, which the write reads with what Pondra keeps of each row)
    }
    (!names.is_empty()).then_some(names)
}

/// Each statement's names of FROM items, written as the rows they are, where the refusal `said` is of such a name. `stmt` is changed
/// where a name is written; the answer says whether any was. MERGE, UPDATE and DELETE are left as they are.
pub fn written<'a>(state: &'a SessionState, stmt: &'a mut DfStatement, said: &'a str) -> BoxFuture<'a, bool> { Box::pin(written_in(state, stmt, said)) }

async fn written_in(state: &SessionState, stmt: &mut DfStatement, said: &str) -> bool {
    let Some(tree) = crate::untyped::tree(stmt) else { return false };
    if matches!(tree, ast::Statement::Update(_) | ast::Statement::Delete(_) | ast::Statement::Merge(_)) {
        return false;
    }
    // (a name of a CTE whose own query names a row is written once that query is: each round writes what the one before let be read,
    // and none writes a name anew)
    let mut changed = false;
    while written_once(state, tree, said).await {
        changed = true;
    }
    changed
}

/// One round of `written_in`: each name of a FROM item that `said` refuses is written as its row, the planner's columns of the
/// items deciding it. Whether any name was written.
async fn written_once(state: &SessionState, tree: &mut ast::Statement, said: &str) -> bool {
    let mut gather = Gather::default();
    let _ = crate::walk::visit(&*tree, &mut gather);
    let mut scopes = gather.scopes;
    // (a column no table has, a slip nearly always: its refusal costs no look at the tables)
    let refused = |name: &str| [format!("No field named {name}."), format!("No field named {}.", text::quoted(name))].iter().any(|w| said.contains(w));
    if !said.contains(STAR) && !scopes.iter().flat_map(|s| &s.items).any(|it| refused(&it.name) || refused(&it.whole.join("."))) {
        return false;
    }
    for item in scopes.iter_mut().flat_map(|s| s.items.iter_mut()) {
        item.columns = columns_of(state, item.probe.clone()).await.or_else(|| item.listed.take());
    }
    let mut write = Write { scopes, ..Write::default() };
    // (an item written anew keeps its name: `SELECT b FROM b` is a column named b)
    text::names_kept(tree, |tree| {
        let _ = crate::walk::visit_mut(tree, &mut write);
        write.changed
    })
}

/// What a SELECT holds up to its GROUP BY.
struct Apart {
    distinct: Option<ast::Distinct>,
    top: Option<ast::Top>,
    list: Vec<ast::SelectItem>,
    from: Vec<ast::TableWithJoins>,
    selection: Option<ast::Expr>,
}

/// The walk that writes the names: each query's scope is the one `Gather` made for it.
#[derive(Default)]
struct Write {
    scopes: Vec<Scope>,
    /// The index of the next scope to be entered, and the indexes of those open, innermost last, each with whether the walk is in its
    /// SELECT list: an alias of the list is a name of the query's own after it, and in the list none.
    next: usize,
    open: Vec<(usize, bool)>,
    /// Whether each open query is a set operation, whose SELECTs have scopes of their own.
    sets: Vec<bool>,
    /// What stands in each open SELECT up to its GROUP BY, which is read before the rest (`pre_visit_select`).
    apart: Vec<Apart>,
    /// The parameters of the lambdas open, and each lambda's count of them before it.
    lambdas: Vec<String>,
    lambda_marks: Vec<usize>,
    /// Each open call of a function: whether it is a `count` left as it is (`count`), whose arguments are left too.
    left_fns: Vec<bool>,
    changed: bool,
}

impl Write {
    /// The item a bare name counts (`count(b)`): the innermost query's own item of that name, as `item` reads it. An item of an
    /// outer query is no row of this one: its total is the outer query's, so the call is left to be refused (`outer_totals`).
    fn count_item(&self, name: &str) -> Option<&Item> {
        let scope = self.scopes.get(self.open.last()?.0)?;
        if scope.items.iter().any(|it| it.name == name) {
            self.item(name)
        } else {
            None
        }
    }

    /// The item a qualifier names in the innermost query (`b.*`, `sales.b.*`), whatever its columns: a count of it reads none where
    /// no join pads it. An outer query's item is left as `count_item` leaves it.
    fn own_relation(&self, name: &[String]) -> Option<&Item> {
        let scope = self.scopes.get(self.open.last()?.0)?;
        let only = |is: &dyn Fn(&[String]) -> bool| {
            let mut named = scope.items.iter().filter(|it| is(&it.whole));
            named.next().filter(|_| named.next().is_none())
        };
        only(&|whole| whole == name).or_else(|| only(&|whole| whole.ends_with(name)))
    }

    /// The FROM item a bare name stands for, if it is one: the innermost query with a column, an alias or a lambda's parameter of
    /// that name decides it (a column wins), else the one item of that name it reads. Said by a star (`STAR`), it is the item whatever
    /// else has the name. Anything unclear is None.
    fn item(&self, name: &str) -> Option<&Item> { self.item_from(name, None) }

    /// `item`, read in the SELECT list of the scope `inner` where one is given, which the walk is about to enter.
    fn item_from(&self, name: &str, inner: Option<usize>) -> Option<&Item> {
        let star = by_a_star(name);
        if star.is_none() && self.lambdas.iter().any(|l| l == name) {
            return None;
        }
        for (i, list) in inner.map(|i| (i, true)).into_iter().chain(self.open.iter().rev().copied()) {
            let scope = self.scopes.get(i)?;
            let column = |it: &Item| it.columns.as_ref().map_or(true, |cs| cs.iter().any(|c| c == name));
            if star.is_none() && (scope.opaque || !list && scope.aliases.iter().any(|a| a == name) || scope.items.iter().any(column)) {
                return None;
            }
            let mut named = scope.items.iter().filter(|it| star.as_ref().map_or(it.name == name, |parts| it.is(parts)));
            match (named.next(), named.next()) {
                (None, _) => continue,
                (Some(one), None) => return Some(one),
                _ => return None,
            }
        }
        None
    }

    /// Says whether the walk is where no alias of the innermost query's list is read.
    fn no_alias(&mut self, none: bool) {
        if let Some(open) = self.open.last_mut() {
            open.1 = none;
        }
    }

    /// Whether a query open here reads an item of that name.
    fn knows(&self, name: &str) -> bool { self.open.iter().filter_map(|&(i, _)| self.scopes.get(i)).flat_map(|s| &s.items).any(|it| it.name == name) }

    /// The columns of the item whose row the GROUP BY's key `key` is: the row tells them, and what the list makes of the row
    /// (`to_json(a)`) may read them one by one.
    fn told_by(&self, key: &ast::Expr) -> Vec<ast::Expr> {
        let ast::Expr::Identifier(id) = bare(key) else { return vec![] };
        let Some(item) = self.item(&text::ident(id)).filter(|it| !it.value) else { return vec![] };
        item.columns.iter().flatten().filter_map(|c| parse(&column(item, c))).collect()
    }

    /// Two rows are compared field by field in their order, whatever their columns are called: where every side of a comparison is
    /// one the statement says (a relation's row, `ROW(…)`, or a query of such a one), each has its fields named by their places.
    fn compared(&self, e: &mut ast::Expr) {
        use ast::{BinaryOperator as Op, Expr};
        let mut sides: Vec<&mut Expr> = match e {
            Expr::BinaryOp { left, op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, right } | Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => vec![left, right],
            Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => vec![left, right],
            Expr::InList { expr, list, .. } => std::iter::once(&mut **expr).chain(list).collect(),
            Expr::InSubquery { expr, subquery, .. } => {
                if self.is_row(expr, None) && self.gives_rows(subquery) {
                    placed(expr);
                    lists(&mut subquery.body, &mut |s| s.projection.iter_mut().for_each(|i| placed_item(i)));
                }
                return;
            }
            _ => return,
        };
        if !sides.iter().any(|x| self.is_row(x, None) && matches!(bare(x), Expr::Identifier(_))) {
            return;
        }
        // (a query's scope is the next one where no other query comes before it)
        let query = |x: &Expr| matches!(bare(x), Expr::Subquery(_));
        let whole = |x: &Expr| match bare(x) {
            Expr::Subquery(q) => self.gives_rows(q),
            x => self.is_row(x, None),
        };
        let one = !sides.iter().any(|x| query(x)) || sides.len() == 2 && sides.iter().any(|x| matches!(bare(x), Expr::Identifier(_)));
        if one && sides.iter().all(|x| whole(x)) {
            for x in sides.iter_mut() {
                match bare_mut(x) {
                    Expr::Subquery(q) => lists(&mut q.body, &mut |s| s.projection.iter_mut().for_each(|i| placed_item(i))),
                    x => placed(x),
                }
            }
        }
    }

    /// Whether `e` is a row whose fields may be named by their places: a relation's whose columns are known, or `ROW(…)` and `(a, b)`.
    fn is_row(&self, e: &ast::Expr, inner: Option<usize>) -> bool {
        match bare(e) {
            ast::Expr::Identifier(i) => self.item_from(&text::ident(i), inner).is_some_and(|item| item.columns.is_some() && !item.value),
            ast::Expr::Tuple(_) => true,
            ast::Expr::Function(f) => matches!(text::object(&f.name).as_str(), "row" | "struct"),
            _ => false,
        }
    }

    /// Whether the query about to be entered is one SELECT of one item, a row.
    fn gives_rows(&self, q: &ast::Query) -> bool {
        let ast::SetExpr::Select(s) = &*q.body else { return false };
        // (its scope is the next one, unless a query of its WITH comes before it)
        matches!(s.projection.as_slice(), [ast::SelectItem::UnnamedExpr(x) | ast::SelectItem::ExprWithAlias { expr: x, .. }] if self.is_row(x, Some(self.next)))
    }

    /// `count(b)` and `count(b.*)`, without DISTINCT, count the rows: `count(*)` for an item no join pads, which reads no column,
    /// else the rows with a value in some column. With DISTINCT the row itself is counted (`row`). The call's FILTER, OVER and
    /// ORDER BY stay.
    fn count(&self, f: &mut ast::Function) -> Option<()> {
        if !is_count(f) {
            return None;
        }
        let ast::FunctionArguments::List(list) = &mut f.args else { return None };
        let [ast::FunctionArg::Unnamed(arg)] = list.args.as_slice() else { return None };
        let item = match arg {
            ast::FunctionArgExpr::Expr(ast::Expr::Identifier(id)) => self.count_item(&text::ident(id))?,
            ast::FunctionArgExpr::QualifiedWildcard(name) => self.own_relation(&crate::star_names::parts(name)?)?,
            _ => return None,
        };
        let distinct = matches!(list.duplicate_treatment, Some(ast::DuplicateTreatment::Distinct));
        let new = match (distinct, item.padded) {
            (false, false) => ast::FunctionArgExpr::Wildcard,
            // (the other forms read the item's columns: until the planner has them, the call is left as it is)
            _ if item.columns.is_none() => return None,
            (false, true) => ast::FunctionArgExpr::Expr(parse(&format!("CASE WHEN {} THEN NULL ELSE 1 END", every(item, "IS NULL")))?),
            (true, _) => ast::FunctionArgExpr::Expr(parse(&row(item, false))?),
        };
        list.args = vec![ast::FunctionArg::Unnamed(new)];
        Some(())
    }

    /// `b IS NULL` and `b IS NOT NULL` read the row: every column NULL, or every column not.
    fn test(&self, e: &ast::Expr) -> Option<ast::Expr> {
        let (ast::Expr::IsNull(inner) | ast::Expr::IsNotNull(inner)) = e else { return None };
        let null = matches!(e, ast::Expr::IsNull(_));
        let ast::Expr::Identifier(id) = inner.as_ref() else { return None };
        let item = self.item(&text::ident(id))?;
        parse(&format!("({})", every(item, if null { "IS NULL" } else { "IS NOT NULL" })))
    }
}

impl ast::VisitorMut for Write {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        self.open.push((self.next, false));
        self.next += 1;
        self.sets.push(is_set(&q.body));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.open.pop();
        self.sets.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
        if self.sets.last() == Some(&true) {
            self.open.push((self.next, false));
            self.next += 1;
        }
        // (in the order of the walk, by which each query finds its scope)
        let mut apart = Apart { distinct: s.distinct.take(), top: s.top.take(), list: std::mem::take(&mut s.projection), from: std::mem::take(&mut s.from), selection: s.selection.take() };
        let _ = crate::walk::visit_mut(&mut apart.distinct, self);
        let _ = crate::walk::visit_mut(&mut apart.top, self);
        self.no_alias(true);
        let _ = crate::walk::visit_mut(&mut apart.list, self);
        let _ = crate::walk::visit_mut(&mut apart.from, self);
        let _ = crate::walk::visit_mut(&mut apart.selection, self);
        self.no_alias(false);
        if let ast::GroupByExpr::Expressions(keys, _) = &mut s.group_by {
            let told: Vec<_> = keys.iter().flat_map(|k| self.told_by(k)).collect();
            keys.extend(told);
        }
        self.apart.push(apart);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
        if let Some(a) = self.apart.pop() {
            (s.distinct, s.top, s.projection, s.from, s.selection) = (a.distinct, a.top, a.list, a.from, a.selection);
        }
        if self.sets.last() == Some(&true) {
            self.open.pop();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if let ast::Expr::Lambda(l) = e {
            self.lambda_marks.push(self.lambdas.len());
            self.lambdas.extend(l.params.iter().map(|p| text::ident(&p.name)));
        } else if let ast::Expr::Function(f) = e {
            let counted = self.count(f).is_some();
            self.changed |= counted;
            // (a count of a name, left as it is, reads no name of this query: that name is made no row)
            self.left_fns.push(!counted && counts_a_name(f));
        } else if let Some(new) = self.test(e) {
            *e = new;
            self.changed = true;
        } else {
            self.compared(e);
        }
        ControlFlow::Continue(())
    }

    /// A bare name that is a row is the row: `named_struct` of its columns (`row`).
    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        match e {
            ast::Expr::Lambda(_) => {
                if let Some(mark) = self.lambda_marks.pop() {
                    self.lambdas.truncate(mark);
                }
            }
            ast::Expr::Function(_) => {
                self.left_fns.pop();
            }
            ast::Expr::Identifier(_) if self.left_fns.contains(&true) => {}
            ast::Expr::Identifier(id) => {
                let mut name = text::ident(id);
                let placed = name.ends_with(PLACED);
                if placed {
                    name.pop();
                    id.value.pop();
                }
                let new = match (self.item(&name), by_a_star(&name)) {
                    (Some(item), _) => item.columns.as_ref().and_then(|_| parse(&row(item, placed))),
                    // (no relation of that name: a STRUCT's column, or a name that the planner refuses as any other)
                    (None, Some(parts)) if !parts.last().is_some_and(|name| self.knows(name)) => {
                        let mut parts: Vec<ast::Ident> = parts.into_iter().map(|p| ast::Ident::with_quote('"', p)).collect();
                        if parts.len() == 1 { parts.pop().map(ast::Expr::Identifier) } else { Some(ast::Expr::CompoundIdentifier(parts)) }
                    }
                    _ => None,
                };
                if let Some(new) = new {
                    *e = new;
                    self.changed = true;
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Whether `f` is a call of `count`, by its name.
fn is_count(f: &ast::Function) -> bool { matches!(f.name.0.as_slice(), [ast::ObjectNamePart::Identifier(fname)] if text::ident(fname) == "count") }

/// Whether `f` counts a name alone, `count(b)` or `count(b.*)`.
fn counts_a_name(f: &ast::Function) -> bool {
    use ast::{Expr::Identifier, FunctionArg::Unnamed, FunctionArgExpr::{Expr, QualifiedWildcard}};
    is_count(f) && matches!(&f.args, ast::FunctionArguments::List(l) if matches!(l.args.as_slice(), [Unnamed(Expr(Identifier(_)) | QualifiedWildcard(_))]))
}

/// `"item"."column"`, the item by its whole name: two schemas may each have a table of one name in a FROM.
fn column(item: &Item, c: &str) -> String { item.whole.iter().map(String::as_str).chain([c]).map(text::quoted).collect::<Vec<_>>().join(".") }

/// Every column of `item` with `test` (`IS NULL` or `IS NOT NULL`), joined with AND.
fn every(item: &Item, test: &str) -> String {
    let columns = item.columns.as_deref().unwrap_or(&[]);
    columns.iter().map(|c| format!("{} {test}", column(item, c))).collect::<Vec<_>>().join(" AND ")
}

/// `e` with no brackets round it.
fn bare(e: &ast::Expr) -> &ast::Expr { if let ast::Expr::Nested(e) = e { bare(e) } else { e } }

fn bare_mut(e: &mut ast::Expr) -> &mut ast::Expr {
    match e {
        ast::Expr::Nested(e) => bare_mut(e),
        e => e,
    }
}

/// Marks the relation's name `e` as a row to be compared (`PLACED`).
fn placed(e: &mut ast::Expr) {
    if let ast::Expr::Identifier(i) = bare_mut(e) {
        *i = ast::Ident::with_quote('"', format!("{}{PLACED}", text::ident(i)));
    }
}

fn placed_item(i: &mut ast::SelectItem) {
    if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } = i {
        placed(e);
    }
}

/// `f` on the SELECT that a query's body is.
fn lists(body: &mut ast::SetExpr, f: &mut dyn FnMut(&mut ast::Select)) {
    if let ast::SetExpr::Select(s) = body {
        f(s);
    }
}

/// The row of `item`: `named_struct` of its columns by name, or by place (`placed`: `c0`, `c1`, as `ROW(…)` names them), and for a
/// padded item NULL where no column has a value; the value, of an item that gives one a row.
fn row(item: &Item, placed: bool) -> String {
    if let (true, Some([c])) = (item.value, item.columns.as_deref()) {
        return column(item, c);
    }
    let name = |i: usize, c: &str| if placed { format!("c{i}") } else { c.to_string() };
    let fields: Vec<String> = item.columns.as_deref().unwrap_or(&[]).iter().enumerate().map(|(i, c)| format!("{}, {}", text::plain_lit(&name(i, c)), column(item, c))).collect();
    let row = format!("named_struct({})", fields.join(", "));
    match item.padded {
        true => format!("(CASE WHEN {} THEN NULL ELSE {row} END)", every(item, "IS NULL")),
        false => row,
    }
}

/// `text` as an expression, if it reads as one.
fn parse(text: &str) -> Option<ast::Expr> { Parser::new(&GenericDialect {}).try_with_sql(text).ok()?.parse_expr().ok() }

#[cfg(test)]
mod tests {
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each statement and the rows it answers, each row's cells joined by `|` (sorted). `a(k, v)` = (1,10),(2,20),(3,30);
    /// `b(k, w)` = (1,5),(2,NULL),(9,7); `price(price)` = 1, NULL, 3; `total(v)` = 10, 20.
    const CASES: &[(&str, &[&str])] = &[
        ("SELECT a.k, count(b.*) FROM a LEFT JOIN b ON a.k = b.k GROUP BY 1 ORDER BY 1", &["1|1", "2|1", "3|0"]),
        ("SELECT price \"price\", \"price\u{1}\" FROM price WHERE price = 1", &["1|{price: 1}"]),
        ("SELECT CAST(a AS VARCHAR) AS a FROM a WHERE k = 1", &["{'k': 1, 'v': 10}"]),
        ("SELECT CAST(a AS VARCHAR) AS t, a.v + count(*) FROM a WHERE k < 3 GROUP BY a", &["{'k': 1, 'v': 10}|11", "{'k': 2, 'v': 20}|21"]),
        ("SELECT g + 1, \"g\u{1}\" FROM generate_series(1, 2) AS g(x)", &["2|1", "3|2"]),
        ("SELECT a.k, count(b) FROM a LEFT JOIN b ON a.k = b.k GROUP BY 1 ORDER BY 1", &["1|1", "2|1", "3|0"]),
        ("SELECT count(a.*), count(b.*), count(DISTINCT b.*) FROM a FULL JOIN b ON a.k = b.k", &["3|3|3"]),
        ("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE b IS NULL", &["3"]),
        ("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE b IS NOT NULL", &["1"]),
        ("SELECT count(DISTINCT a) FROM a", &["3"]),
        ("SELECT count(*) FROM (SELECT a FROM a ORDER BY a.k) s", &["3"]),
        ("SELECT len(array_agg(a ORDER BY k)) FROM a", &["3"]),
        ("SELECT count(*) FROM a x JOIN a y ON x.k = y.k WHERE x IS DISTINCT FROM y", &["0"]),
        ("SELECT count(count_b) FROM (SELECT count(b) AS count_b FROM b) s", &["1"]),
        ("WITH c AS (SELECT k FROM a) SELECT count(c) FROM c", &["3"]),
        ("SELECT count(s) FROM (SELECT k FROM a) s", &["3"]),
        ("SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND a IS NOT NULL)", &["2"]),
        ("SELECT count(price) FROM price", &["2"]),
        ("SELECT sum(v) AS total FROM total ORDER BY total", &["30"]),
        ("SELECT count(b.*) FROM b", &["3"]),
        ("SELECT count(*) FROM a x LEFT JOIN b ON x.k = b.k WHERE b IS NULL", &["1"]),
        ("SELECT len(array_agg(b ORDER BY k)) FROM b", &["3"]),
        ("SELECT count(DISTINCT b) FROM b", &["3"]),
        ("WITH x AS (SELECT count(a.*) AS n FROM a) SELECT * FROM x", &["3"]),
        ("WITH x AS (SELECT a FROM a) SELECT count(*) FROM x", &["3"]),
        ("SELECT count(x.*) FROM a, LATERAL (SELECT a.k + 1 AS q) x", &["3"]),
        // (a schema's table by its last name and by its whole one)
        ("SELECT a.k, count(b.*) AS one, count(sales.b.*) AS two, count(*) FROM a LEFT JOIN sales.b ON a.k = b.k GROUP BY a.k", &["1|0|0|1", "2|1|1|1", "3|0|0|1"]),
        ("SELECT count(b.*) AS one, count(DISTINCT sales.b.*) AS two FROM a LEFT JOIN sales.b ON a.k = b.k", &["1|1"]),
        ("SELECT count(b), count(b.*) FROM sales.b FULL JOIN a ON a.k = b.k", &["1|1"]),
        // (in a WITH RECURSIVE, whose own rows are rows too, and beside what the planner answers only when asked again)
        ("WITH RECURSIVE r AS (SELECT count(b.*) AS n, 1 AS d FROM a LEFT JOIN b ON a.k = b.k UNION ALL SELECT n, d + 1 FROM r WHERE d < 3 AND r IS NOT NULL) SELECT count(r), sum(n) FROM r", &["3|6"]),
        ("WITH RECURSIVE r(n, d) AS (SELECT 1 AS a, 1 AS b UNION SELECT n, d + 1 FROM r WHERE d < 3 AND NOT (r IS NULL)) SELECT count(*), sum(n) FROM r", &["3|3"]),
        ("WITH y AS (SELECT count(a) AS n FROM a), x AS (SELECT n, 1 AS n2 FROM y) SELECT count(x), count(b) FROM x, b", &["3|3"]),
        ("SELECT count(q), count(*) FROM (VALUES (DATE '2024-01-01', 1), ('2024-02-01', 2)) q(d, n)", &["2|2"]),
        ("SELECT count(q) FROM (SELECT 1 AS a, 1 AS b UNION ALL SELECT 1 AS a, 1 AS b) q(x, y)", &["2"]),
        // (a subquery whose columns the planner names alike, or that a quoted number is mended in: mended, and then the row)
        ("SELECT count(q), max(q.x), max(q.y) FROM (SELECT a.k, b.k FROM a JOIN b ON a.k = b.k) q(x, y)", &["2|2|2"]),
        ("SELECT count(q), max(y) FROM (SELECT abs('2'), abs(2)) q(x, y)", &["1|2"]),
    ];

    /// The rows of one statement as the engine plans it, each row's cells joined by `|`, sorted.
    async fn rows(sql: &str) -> anyhow::Result<Vec<String>> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (name, sql) in [
            ("a", "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) t(k, v)"),
            ("b", "SELECT * FROM (VALUES (1, 5), (2, NULL), (9, 7)) t(k, w)"),
            ("price", "SELECT * FROM (VALUES (1), (NULL), (3)) t(price)"),
            ("total", "SELECT * FROM (VALUES (10), (20)) t(v)"),
        ] {
            let view = ctx.sql(sql).await?;
            ctx.register_table(name, view.into_view())?;
        }
        ctx.sql("CREATE SCHEMA sales").await?.collect().await?;
        let other = ctx.sql("SELECT * FROM (VALUES (2, NULL)) t(k, w)").await?;
        ctx.register_table("sales.b", other.into_view())?;
        let plan = crate::engine::planned(&ctx, sql).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        let mut out = vec![];
        for b in batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, r).unwrap_or_default()).collect();
                out.push(cells.join("|"));
            }
        }
        out.sort();
        Ok(out)
    }

    /// A star that is a value is a name of its own, and one of a list, a count's or of another's form stays.
    #[test]
    fn a_star_where_a_value_stands_is_a_row() {
        let said = regex::Regex::new("\"([^\"]*)\u{1}\"").unwrap();
        for (sql, want) in [
            ("SELECT row_to_json(t.*) FROM t", "SELECT row_to_json(<t>) FROM t"),
            ("SELECT json_agg(DISTINCT s.\"T\".*), f(1, t.*), f(t . *, 1) FROM t", "SELECT json_agg(DISTINCT <s.T>), f(1, <t>), f(<t>, 1) FROM t"),
            ("SELECT a.*, json_agg(a.* ORDER BY a.id) FROM a", "SELECT a.*, json_agg(<a> ORDER BY a.id) FROM a"),
            ("SELECT a.id FROM a JOIN b ON a.* = b.* WHERE a.* IS DISTINCT FROM b.* AND NOT (a.*) IS NULL", "SELECT a.id FROM a JOIN b ON <a> = <b> WHERE <a> IS DISTINCT FROM <b> AND NOT (<a>) IS NULL"),
            ("SELECT md5(T.*::text), (t.*)::text, ARRAY[t.*], {'r': t.*} FROM t", "SELECT md5(<t>::text), (<t>)::text, ARRAY[<t>], {'r': <t>} FROM t"),
            ("SELECT id FROM t ORDER BY t.* DESC", "SELECT id FROM t ORDER BY <t> DESC"),
            ("SELECT count(*) FROM t GROUP BY t.*, ROLLUP (t.*)", "SELECT count(*) FROM t GROUP BY <t>, ROLLUP (<t>)"),
            ("SELECT rank() OVER (PARTITION BY a, t.* ORDER BY t.*) FROM t", "SELECT rank() OVER (PARTITION BY a, <t> ORDER BY <t>) FROM t"),
            ("SELECT CASE WHEN a THEN t.* ELSE t.* END FROM t WHERE t.* IN (SELECT u FROM u)", "SELECT CASE WHEN a THEN <t> ELSE <t> END FROM t WHERE <t> IN (SELECT u FROM u)"),
            ("MERGE INTO t USING s ON t.a = s.a WHEN MATCHED AND t.* IS DISTINCT FROM s.* THEN DELETE", "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED AND <t> IS DISTINCT FROM <s> THEN DELETE"),
        ] {
            let written = super::starred(sql).unwrap();
            assert_eq!(said.replace_all(&written, "<$1>").replace('\u{1}', "."), want, "{sql}");
            assert!(crate::parsed::read(&written).is_ok(), "{written}");
        }
        for sql in [
            "SELECT t.* FROM t", "SELECT DISTINCT t.*, u.* FROM t, u", "SELECT DISTINCT ON (a) t.* FROM t", "SELECT (t.*) FROM t", "SELECT (SELECT t.* FROM t)", "SELECT a IN (SELECT t.* FROM t) FROM u",
            "SELECT count(t.*), count(DISTINCT t.*) FROM t", "SELECT t.* EXCLUDE (a), COLUMNS(t.*) FROM t", "DELETE FROM t USING u WHERE t.a = u.a RETURNING t.*, u.*", "SELECT t.* LIKE 'a%' FROM t",
            "SELECT a.b * 2, (a.b) * (3), 't.* = 1', count(*) FROM a -- t.* = u.*", "SELECT (s).*, (f(x)).* FROM t", "SELECT row(t.*) FROM t", "INSERT INTO t VALUES (t.*)", "SELECT * FROM pondra.rows_behind(crm.sales.*)",
        ] {
            assert_eq!(super::starred(sql).unwrap(), sql);
        }
        assert_eq!(crate::text::as_said(format!("to_json(\"t{0}\") = \"a\".\"My \"\"T{0}\"", super::STAR)), "to_json(t.*) = \"a\".\"My \"\"T\".*");
    }

    #[tokio::test]
    async fn a_bare_name_or_a_joined_side_is_its_row() {
        for (sql, want) in CASES {
            let mut want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
            want.sort();
            assert_eq!(rows(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")), want, "{sql}");
        }
    }

    /// A count of an outer query's table is that query's total, which a subquery can't give a row for each of its rows: it is
    /// left to be refused, by the name it reads.
    #[tokio::test]
    async fn a_count_of_an_outer_table_is_left_to_be_refused() {
        for sql in ["SELECT (SELECT count(b)) FROM b", "SELECT (SELECT count(b) FROM a LIMIT 1) FROM b"] {
            let err = rows(sql).await.expect_err(sql);
            assert!(err.to_string().contains("No field named b"), "{sql}: {err}");
        }
    }

    #[tokio::test]
    async fn a_name_that_is_no_relation_keeps_its_refusal() {
        let err = rows("SELECT nope FROM a").await.expect_err("an unknown column");
        assert!(err.to_string().contains("No field named nope"), "{err}");
    }
}
