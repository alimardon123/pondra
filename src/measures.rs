//! Measures in views (ADR-065 §3): `expr AS MEASURE name` in a view's SELECT.
//!
//! A view keeps its measures as aliases `AS "pondra_measure:name"`, so its stored SQL is still SQL and an older reader sees
//! plain columns. A plain read gives the dimensions and measures worked out, grouped by the dimensions (`default_form`). A
//! query naming a measure (`MEASURE(name)`, `AGG(name)`, `sum(name)` or the bare name) aggregates the view's base rows, so a
//! measure means the same wherever it is used. `facts::measures_checked` checks the view's own joins where it is made
//! (each onto a key of the joined table). A query joining views with measures to each other on dimensions that link to one
//! key is a drill-across (`across.rs`); joining one to anything else is refused by name in the rewrite.

use anyhow::{anyhow, ensure, Result};
use datafusion::sql::sqlparser::{
    ast::{self, Expr, ObjectName, OrderBy, OrderByKind, SelectItem},
    ast::{SetExpr, Statement, TableFactor, VisitorMut},
    dialect::GenericDialect,
    keywords::RESERVED_FOR_COLUMN_ALIAS,
    parser::Parser,
    tokenizer::Token,
};
use std::{borrow::Cow, collections::{BTreeSet, HashMap, HashSet}, ops::ControlFlow, sync::{Arc, LazyLock}};

use crate::text;

/// The alias a measure is stored under: `sum(x) AS MEASURE m` is kept as `sum(x) AS "pondra_measure:m"`.
pub const MARK: &str = crate::store::MEASURE;
/// `MEASURE`, `AGG` and `AGGREGATE` take one measure by name, unless the lake has a function of that name (see `measure_call`).
const CALLS: &str = "measure agg aggregate";
/// Aggregates BI tools put around a measure (`sum(m)`): what they mean is the measure itself.
const PLAIN_USES: &str = "sum min max avg any_value";
/// Aggregates: a measure inside one (other than those uses) is refused, since it is already an aggregate.
const AGGREGATES: &str = "count sum min max avg median stddev stddev_pop stddev_samp variance var_pop var_samp \
    string_agg array_agg listagg approx_distinct approx_median approx_percentile_cont first_value last_value \
    bool_and bool_or corr covar_pop covar_samp any_value count_distinct";
/// Words that end a name: in `x AS measure FROM t` the alias is `measure` and names no measure.
const ENDS_A_NAME: &str = "from where group having order limit offset union except intersect window qualify into as on join";

fn listed_in(list: &str, word: &str) -> bool {
    list.split_whitespace().any(|w| w == word)
}

/// Whether a function is an aggregate, as measures name them (`pg_json_sets` refuses a set-returning call in one).
pub(crate) fn aggregate(name: &datafusion::sql::sqlparser::ast::ObjectName) -> bool { listed_in(AGGREGATES, &text::object(name)) }

/// A plain lower-case name, which SQL reads back the same bare.
static BARE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"^[a-z_][a-z0-9_]*$").expect("a regex"));
/// A measure's stored alias, as sqlparser writes it.
static STORED: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(&format!(r#""{}((?:[^"]|"")*)""#, regex::escape(MARK))).expect("a regex"));

// The text: `AS MEASURE name`, read by the fallback dialect as the alias `AS "pondra_measure:name"` (step 8, PR 3d), and
// back again for display.

/// The semantic layer's built-in extension (`crate::built_in`, after the engine's): its passes, `AS MEASURE` today
/// (semantic-layer-plan's `semantic`).
pub static SEMANTIC: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "semantic",
    requires: &["engine"],
    register: |r| {
        passes().into_iter().chain(crate::at::passes()).chain([asked_look(), crate::agent_checks::look()]).for_each(|p| r.section_mut::<crate::passes::Passes>().add(p));
        r.section_mut::<crate::front::Trees>().add(tree_pass());
        r.section_mut::<crate::front::Trees>().add(calls_pass());
        r.section_mut::<crate::front::Trees>().add(crate::agent_checks::tree_pass());
        #[cfg(feature = "lake")] // (a materialized view with measures keeps its grain's GROUP BY: M8)
        r.section_mut::<crate::views::Keeps>().0.push(kept);
        #[cfg(feature = "lake")] // (a view's text as written: its measures' rewrite taken back first, `views::shown`)
        r.section_mut::<crate::views::TakenBack>().add(10, crate::measures::written);
        ABOUT.iter().for_each(|k| r.section_mut::<crate::about::Keys>().add(k));
        #[cfg(feature = "lake")] // (SHOW CREATE is a node's: `objects.rs`)
        r.section_mut::<crate::objects::Publishers>().add(&crate::publish::MERMAID);
        #[cfg(feature = "lake")]
        r.section_mut::<crate::objects::Publishers>().add(&crate::publish::OSSIE);
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "about_options", columns: crate::about::COLUMNS, rows: crate::lists::Rows::Built(crate::about::rows) });
    },
};

/// What a column, a table, a view or a schema may say it means (`ALTER … [ALTER COLUMN c] SET (…)`, `about.rs`):
/// semantic-layer-plan §5's keys. A measure's own (`over_time`, `private`) are said of a measure only (`Part::Measure`).
static ABOUT: &[&crate::about::Key] = {
    use crate::about::{Holds, Key, Part, EVERY};
    &[
        &Key { name: "label", holds: Holds::Text, about: "the name people see (Net revenue)", on: EVERY, later: None },
        &Key { name: "synonyms", holds: Holds::Texts, about: "other words people use for it, which find matches", on: EVERY, later: None },
        &Key { name: "format", holds: Holds::Text, about: "how a value is shown (currency, percent, accounting)", on: &[Part::Column], later: None },
        &Key { name: "unit", holds: Holds::Text, about: "what a number counts (USD, ms, orders)", on: &[Part::Column], later: None },
        &Key { name: "instructions", holds: Holds::Text, about: "guidance for agents (only paid orders count; the fiscal year starts in April)", on: EVERY, later: None },
        &Key { name: "hierarchy", holds: Holds::Levels, about: "its drill levels, coarsest first, which dashboards and agents break a number down along", on: &[Part::Table, Part::View], later: None },
        &Key { name: "over_time", holds: Holds::OneOf(&["last", "first", "avg"]), about: "how a measure of a balance or a level adds up over the view's time column: its value at the group's last or first time, or the average over its times, not the sum over every row", on: &[Part::Measure], later: None },
        &Key { name: "private", holds: Holds::Hides, about: "a measure only the view's other measures read: queries, SELECT * and the listings (find, describe, MCP, the published metrics) don't show it", on: &[Part::Measure], later: None },
        &Key { name: "time", holds: Holds::Column, about: "its time column, a dimension of the view: running and rolling totals (AT (WHERE day <= CURRENT day)) take their periods from its calendar, so a period with no rows is still one", on: &[Part::View], later: None },
    ]
};

/// The passes measures add: `expr AS MEASURE name`, a hook of the fallback dialect (`dialect.rs`), so only a text
/// GenericDialect refuses meets it, and strings and comments are the tokenizer's.
pub(crate) fn passes() -> Vec<crate::passes::Pass> {
    use crate::passes::{Hook, Parse, Pass, Run};
    vec![Pass {
        name: "measures.as_measure",
        order: 50,
        words: vec!["measure"],
        marks: vec![],
        run: Run::Parse(Parse {
            claims: "as measure",
            reads: &["SELECT sum(x) AS MEASURE revenue FROM t", "SELECT region, sum(x) / count(*) AS MEASURE \"Per Order\" FROM t", "CREATE VIEW v AS SELECT d, sum(x) AS MEASURE m FROM t", "CREATE VIEW v AS SELECT d, sum(x) AS MEASURE m WITH (label = 'Revenue', synonyms = ['sales']) FROM t"],
            hook: Hook::Infix { next: |p| measure_name(p).map(|_| 1), read: as_measure, settle: |s| crate::about::aliased(s, |n| n.starts_with(MARK)) },
        }),
    }]
}

/// The name after the tokens ahead, if they are `AS MEASURE name`: as written when quoted, in lower case when bare (a
/// bare word that ends a name, `FROM`, is none).
fn measure_name(parser: &Parser) -> Option<String> {
    let [a, m, n] = parser.peek_tokens_ref::<3>().map(|t| &t.token);
    let plain = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    if !plain(a, "as") || !plain(m, "measure") {
        return None;
    }
    match n {
        Token::Word(w) if w.quote_style.is_some() => Some(w.value.clone()),
        Token::Word(w) if !listed_in(ENDS_A_NAME, &w.value.to_lowercase()) => Some(w.value.to_lowercase()),
        _ => None,
    }
}

/// `expr AS MEASURE name [WITH (…)]`, after `expr`: the expression named `"pondra_measure:name"`, which the settle
/// (`about::aliased`) makes the select item's alias, so the stored text (`expr AS "pondra_measure:name"`) and the tree
/// kept for it are one. A `WITH (…)` after it says what the measure means (`about::listed`).
fn as_measure(parser: &mut Parser, expr: &Expr) -> Option<Result<Expr, datafusion::sql::sqlparser::parser::ParserError>> {
    let name = measure_name(parser)?;
    for _ in 0..3 {
        parser.next_token();
    }
    let alias = crate::about::listed(parser, ast::Ident::with_quote('"', format!("{MARK}{name}")), name);
    Some(alias.map(|name| Expr::Named { expr: Box::new(expr.clone()), name }))
}

/// Does a statement hold a measure, an alias `"pondra_measure:…"` in a SELECT?
pub(crate) fn marked(stmts: &[Statement]) -> bool {
    struct Marked;
    impl ast::Visitor for Marked {
        type Break = ();
        fn pre_visit_select(&mut self, select: &ast::Select) -> ControlFlow<()> {
            match select.projection.iter().any(|i| matches!(i, SelectItem::ExprWithAlias { alias, .. } if alias.value.starts_with(MARK))) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }
    stmts.iter().any(|s| crate::walk::visit(s, &mut Marked).is_break())
}

/// The reverse, for showing a stored view: `AS "pondra_measure:name"` reads `AS MEASURE name`.
pub fn written(sql: &str) -> Cow<'_, str> {
    if !sql.contains(MARK) {
        return Cow::Borrowed(sql);
    }
    let named = STORED.replace_all(sql, |c: &regex::Captures| format!("MEASURE {}", bare_or_quoted(&c[1].replace("\"\"", "\""))));
    match named.contains("pondra_") {
        true => Cow::Owned(crate::at::shown(&named)), // (`AT (…)` and `CURRENT d`, kept as calls)
        false => named,
    }
}

/// A name as SQL reads it: bare when plain, quoted otherwise.
/// A key as links name it: `table.column`, lower case, a table of the `public` schema by its bare name.
pub(crate) fn key_of(table: &str, column: &str) -> String {
    let table = table.replace('"', "").to_lowercase();
    let table = table.strip_prefix("public.").unwrap_or(&table);
    format!("{table}.{}", column.replace('"', "").to_lowercase())
}

fn bare_or_quoted(name: &str) -> String {
    if BARE.is_match(name) { name.to_string() } else { format!("\"{}\"", name.replace('"', "\"\"")) }
}

// The definition: a view's SELECT, split into its dimensions and its measures.

/// A view with measures: its one SELECT, its dimensions and its measures (each a name and an expression, as written).
#[derive(Clone, Debug)]
pub struct Definition {
    pub select: ast::Select,
    pub dimensions: Vec<(String, Expr)>,
    pub measures: Vec<(String, Expr)>,
    /// Its time column (`ALTER VIEW v SET (time = 'day')`): what the view's entry says, not its SQL
    /// (`host::own_measure_views`). None for a query's.
    pub time: Option<String>,
    /// How each semi-additive measure adds up over the time column (`WITH (over_time = 'last' | 'first' | 'avg')`), by
    /// name: what the view's entry says of its columns (`host::own_measure_views`). Empty for a query's.
    pub over_time: std::collections::BTreeMap<String, String>,
    /// Each dimension that links to a key, and the key (`regions.code`): what its entry's FOREIGN KEY facts say, or its own
    /// one-column PRIMARY KEY or UNIQUE (it is the key, `Definition::linked`). Two views join on dimensions that link to
    /// one key (drill-across, `across.rs`). Empty for a query's.
    pub links: Vec<(String, String)>,
    /// Its private measures (`WITH (private = true)`): the view's other measures read them, and nothing else does, so a
    /// query naming one finds no measure of that name, and its plain read leaves them out (`about::hidden`, read from the
    /// view's entry: `host::own_measure_views`). Empty for a query's.
    pub private: std::collections::BTreeSet<String>,
    /// A materialized view's own rows, when they answer for its measures at its grain or coarser (M8b/M8c, `from_rows`): its
    /// table, whose kept parts each measure's answer is worked out from. None for a view, or one whose rows lag (`host.rs`).
    pub stored: Option<Arc<Stored>>,
}

/// A materialized view's table, read for its measures at a coarser grain (`from_rows`): its partial rows (`query::PARTS`).
pub struct Stored {
    /// The view's name in the catalog (`local`), read as `"parts:<table>"`.
    pub table: String,
    pub meta: Arc<crate::store::TableMeta>,
}

impl std::fmt::Debug for Stored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_struct("Stored").field("table", &self.table).finish() }
}

impl Definition {
    /// Its measures a query may name: all but the private ones.
    pub fn shown(&self) -> impl Iterator<Item = &String> { self.measures.iter().map(|(n, _)| n).filter(|n| !self.private.contains(*n)) }

    /// Might a view's stored entry, as its bytes are, hold a measure? Not without the mark: its entry is never parsed.
    pub fn marked(entry: &[u8]) -> bool { entry.windows(MARK.len()).any(|w| w == MARK.as_bytes()) }

    /// The definition in a view's stored SQL, or None when it has no measure (a plain view's columns are not read).
    pub fn parse(sql: &str) -> Result<Option<Definition>> {
        if !sql.contains(MARK) {
            return Ok(None);
        }
        match Parser::parse_sql(&GenericDialect {}, sql)?.as_slice() {
            [Statement::Query(q)] => Definition::of(q),
            _ => Err(invalid("a view with measures is one SELECT")),
        }
    }

    /// Its links (`links`), from the view's key facts: a one-column FOREIGN KEY on a dimension links it to the key it
    /// references; a one-column PRIMARY KEY or UNIQUE on a dimension makes it a key of its own (`view.column`), which
    /// another view's FOREIGN KEY can reference.
    pub fn linked(&mut self, view: &str, facts: &[crate::table_record::Constraint]) {
        use crate::table_record::Kind;
        let dim = |c: &str| self.dimensions.iter().find(|(n, _)| n.eq_ignore_ascii_case(c)).map(|(n, _)| n.clone());
        let one = |f: &crate::table_record::Constraint| match f.columns.as_slice() {
            [c] => dim(c),
            _ => None,
        };
        let mut links: Vec<(String, String)> = facts
            .iter()
            .filter(|f| f.kind == Kind::ForeignKey)
            .filter_map(|f| match &f.references {
                Some((table, cols)) if cols.len() == 1 => Some((one(f)?, key_of(table, &cols[0]))),
                _ => None,
            })
            .collect();
        for f in facts.iter().filter(|f| matches!(f.kind, Kind::PrimaryKey | Kind::Unique)) {
            if let Some(d) = one(f).filter(|d| !links.iter().any(|(n, _)| n == d)) {
                let key = key_of(view, &d);
                links.push((d, key));
            }
        }
        self.links = links;
    }

    /// The key a dimension links to, when it links to one.
    pub fn link_of(&self, dim: &str) -> Option<&str> { self.links.iter().find(|(n, _)| n == dim).map(|(_, k)| k.as_str()) }

    /// The definition of a parsed query, or None when its SELECT has no measure. A set operation can't hold one.
    pub fn of(query: &ast::Query) -> Result<Option<Definition>> {
        let query = &*inlined(query)?; // (its WITH written into its FROM: V6)
        let SetExpr::Select(select) = &*query.body else {
            ensure!(!has_marks(query), invalid("a view with measures is one SELECT (no UNION, INTERSECT or EXCEPT)"));
            return Ok(None);
        };
        if !select.projection.iter().any(|i| matches!(i, SelectItem::ExprWithAlias { alias, .. } if alias.value.starts_with(MARK))) {
            return Ok(None);
        }
        let (mut dimensions, mut measures) = (Vec::new(), Vec::new());
        for item in &select.projection {
            match item {
                SelectItem::ExprWithAlias { expr, alias } => match alias.value.strip_prefix(MARK) {
                    Some(name) => measures.push((name.to_string(), expr.clone())),
                    None => dimensions.push((text::ident(alias), expr.clone())),
                },
                SelectItem::UnnamedExpr(expr) => dimensions.push((dimension_name(expr)?, expr.clone())),
                _ => {} // a wildcard: `shape` refuses it
            }
        }
        Ok(Some(Definition { select: (**select).clone(), dimensions, measures, time: None, over_time: Default::default(), links: vec![], private: Default::default(), stored: None }))
    }
}

/// A stored view's measures, each with its expression as written, for listings (`pondra.parts`): none for a plain view.
pub fn listed(sql: &str) -> Vec<(String, String)> {
    match Definition::parse(sql) {
        Ok(Some(d)) => d.measures.iter().map(|(name, e)| (name.clone(), crate::at::shown(&e.to_string()))).collect(),
        _ => vec![],
    }
}

/// A dimension without an alias is named by its column: `c.region` is `region`.
fn dimension_name(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Identifier(i) => Ok(text::ident(i)),
        Expr::CompoundIdentifier(parts) => parts.last().map(text::ident).ok_or_else(|| invalid(format!("name the dimension {expr} (... AS name)"))),
        // (`e.user`: a word that is also a function with no arguments, `user`, makes the parser read the
        // whole name as a call of it, which SQL plans as the column)
        Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && f.name.0.len() > 1 && f.over.is_none() => {
            f.name.0.last().and_then(|p| p.as_ident()).map(text::ident).ok_or_else(|| invalid(format!("name the dimension {expr} (... AS name)")))
        }
        _ => Err(invalid(format!("name the dimension {expr} (... AS name)"))),
    }
}

/// Whether a query's text carries a measure.
fn has_marks(query: &ast::Query) -> bool {
    query.to_string().contains(MARK)
}

// Shape: what a view with measures can't be, refused by name with what to write instead.

/// A view with measures that can't be as written: invalid_object_definition (42P17), as Postgres says of a view it can't
/// make, at every door (a code a client reads, not an internal error's XX000).
fn invalid(words: impl Into<String>) -> anyhow::Error { crate::codes::coded("42P17", words) }

/// A query that reads a measure where a measure has no value: grouping_error (42803), as Postgres says of an aggregate
/// in a WHERE or a GROUP BY, or of a column beside one that isn't grouped.
fn grouping(words: impl Into<String>) -> anyhow::Error { crate::codes::coded("42803", words) }

/// Refuses the shapes a view with measures can't take; each refusal says what to write instead.
pub fn shape(d: &Definition, query: &ast::Query) -> Result<()> {
    let query = &*inlined(query)?; // (a WITH is its parts, each read where it is named: V6)
    ensure!(query.order_by.is_none() && query.limit_clause.is_none() && query.fetch.is_none(), invalid("a view with measures has no ORDER BY, LIMIT or FETCH: put them in the query that reads it"));
    select_shape(d)
}

/// The shapes a SELECT with measures can't take, a view's or one run alone (M20: a query's own ORDER BY, LIMIT and FETCH
/// order and cut its rows, which only a view's readers would lose).
fn select_shape(d: &Definition) -> Result<()> {
    let s = &d.select;
    ensure!(s.distinct.is_none(), invalid("a view with measures has no DISTINCT: a distinct count is a measure, count(DISTINCT x) AS MEASURE n"));
    ensure!(!is_grouped(s), invalid("a view with measures has no GROUP BY: its dimensions are its grouping"));
    ensure!(s.having.is_none(), invalid("a view with measures has no HAVING: put the condition in the query that reads it"));
    ensure!(s.qualify.is_none(), invalid("a view with measures has no QUALIFY: put the condition in the query that reads it"));
    ensure!(!s.projection.iter().any(is_wildcard), invalid("name the dimensions of a view with measures (no *)"));
    ensure!(s.from.len() == 1, invalid("a view with measures reads one FROM item: write its tables as JOIN ... ON"));
    for join in &s.from[0].joins {
        if matches!(join.join_operator, ast::JoinOperator::AsOf { .. }) {
            continue; // (each row finds at most one: `joins_checked`)
        }
        let Some(c) = constraint_of(&join.join_operator) else { return Err(invalid("a view with measures joins with JOIN, INNER JOIN, LEFT JOIN or ASOF JOIN, not RIGHT, FULL, CROSS, SEMI or ANTI")) };
        ensure!(matches!(c, ast::JoinConstraint::On(_) | ast::JoinConstraint::Using(_)), invalid("a join in a view with measures names its keys: ON or USING"));
    }
    let mut seen = HashSet::new();
    for (name, _) in d.dimensions.iter().chain(&d.measures) {
        ensure!(seen.insert(name.as_str()), invalid(format!("the view names {name} twice: each column and measure needs a name of its own")));
    }
    for (name, expr) in &d.dimensions {
        ensure!(!any_expr(expr, is_aggregate_or_window), invalid(format!("dimension {name} is an aggregate or a window function: a dimension is one value per row")));
    }
    for (name, expr) in &d.measures {
        ensure!(!any_expr(expr, is_subquery_or_window), invalid(format!("measure {name} has a subquery or a window function: a measure is an aggregate over the view's rows")));
    }
    inline(d)?; // refuses measures that name each other in a loop
    crate::at::checked(d)
}

/// A query's WITH written into its FROM (V6, approved 12-02 02:49): each part a subquery where it is read, under its
/// name (and its columns, `WITH p(a, b) AS …`), a later part reading an earlier one, so a view with measures may name
/// its parts in a WITH as it may in a derived table. The view keeps its text as written; its definition is read from
/// this. WITH RECURSIVE is refused, naming what to write.
pub(crate) fn inlined(query: &ast::Query) -> Result<Cow<'_, ast::Query>> {
    let Some(with) = &query.with else { return Ok(Cow::Borrowed(query)) };
    if !has_marks(query) {
        return Ok(Cow::Borrowed(query)); // (a plain query keeps its WITH: only a view with measures reads it so)
    }
    if with.recursive {
        return Err(crate::codes::coded("0A000", "a view with measures has no WITH RECURSIVE: make the recursive part a view of its own"));
    }
    struct Put<'a> {
        parts: &'a [(String, ast::TableAlias, ast::Query)],
    }
    impl VisitorMut for Put<'_> {
        type Break = ();
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            let TableFactor::Table { name, alias, args: None, .. } = t else { return ControlFlow::Continue(()) };
            let [part] = name.0.as_slice() else { return ControlFlow::Continue(()) };
            let Some(named) = part.as_ident().map(text::ident) else { return ControlFlow::Continue(()) };
            let Some((_, as_named, q)) = self.parts.iter().find(|(n, ..)| *n == named) else { return ControlFlow::Continue(()) };
            let alias = match alias.take() {
                Some(a) if a.columns.is_empty() => ast::TableAlias { columns: as_named.columns.clone(), ..a },
                Some(a) => a,
                None => as_named.clone(),
            };
            *t = TableFactor::Derived { lateral: false, subquery: Box::new(q.clone()), alias: Some(alias), sample: None };
            ControlFlow::Continue(())
        }
    }
    let mut parts: Vec<(String, ast::TableAlias, ast::Query)> = vec![];
    for cte in &with.cte_tables {
        let mut q = (*cte.query).clone();
        let _ = crate::walk::visit_mut(&mut q, &mut Put { parts: &parts });
        parts.push((text::ident(&cte.alias.name), cte.alias.clone(), q));
    }
    let mut out = query.clone();
    out.with = None;
    let _ = crate::walk::visit_mut(&mut out, &mut Put { parts: &parts });
    Ok(Cow::Owned(out))
}

/// Whether a SELECT groups its rows (GROUP BY ALL, or with expressions).
fn is_grouped(s: &ast::Select) -> bool {
    match &s.group_by {
        ast::GroupByExpr::Expressions(e, m) => !e.is_empty() || !m.is_empty(),
        _ => true,
    }
}

fn is_wildcard(item: &SelectItem) -> bool {
    matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))
}

fn is_window(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if f.over.is_some())
}

fn is_aggregate_or_window(e: &Expr) -> bool {
    is_window(e) || matches!(e, Expr::Function(f) if listed_in(AGGREGATES, &text::object(&f.name)))
}

fn is_subquery_or_window(e: &Expr) -> bool {
    is_window(e) || matches!(e, Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. })
}

/// Whether any node of `e`, itself included, passes `pred` (subqueries too).
fn any_expr(e: &Expr, pred: fn(&Expr) -> bool) -> bool {
    matches!(crate::walk::visit_expressions(e, |x| if pred(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }), ControlFlow::Break(_))
}

// Inlining: a measure's expression with the measures it names written in.

/// Each measure's expression with the measures it names written in (`revenue / customers` becomes `(sum(o.amount)) /
/// (count(DISTINCT o.customer_id))`). Only bare names are replaced, so a column named like a measure is written qualified.
pub fn inline(d: &Definition) -> Result<Vec<(String, Expr)>> {
    d.measures.iter().map(|(name, _)| expanded(d, name, &mut Vec::new()).map(|e| (name.clone(), e))).collect()
}

/// A measure's expression with the measures it names worked in; `path` holds those being worked in now, so a loop is refused.
fn expanded(d: &Definition, name: &str, path: &mut Vec<String>) -> Result<Expr> {
    if path.iter().any(|p| p == name) {
        return Err(invalid(format!("measures {} and {name} refer to each other", path.last().map_or(name, String::as_str))));
    }
    let Some((_, expr)) = d.measures.iter().find(|(n, _)| n == name) else { return Err(crate::codes::coded("42703", format!("no measure named {name}"))) };
    path.push(name.to_string());
    let mut e = expr.clone();
    let worked = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
        let Expr::Identifier(id) = x else { return ControlFlow::Continue(()) };
        let inner = text::ident(id);
        if !d.measures.iter().any(|(n, _)| *n == inner) {
            return ControlFlow::Continue(());
        }
        match expanded(d, &inner, path) {
            Ok(w) => {
                *x = Expr::Nested(Box::new(w));
                ControlFlow::Continue(())
            }
            Err(err) => ControlFlow::Break(err),
        }
    });
    path.pop();
    match worked {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(e),
    }
}

// The default form: what a plain read of the view gives.

/// The view read as it is: its dimensions and measures worked out, grouped by the dimensions (`SELECT * FROM sales`).
pub fn default_form(d: &Definition) -> Result<ast::Query> {
    if d.measures.iter().any(|(n, _)| crate::at::measure_holds_at(d, n)) {
        return crate::at::default_form(d, "__pondra_v"); // (a measure at a changed context: its own side query)
    }
    let mut select = d.select.clone();
    let measures: Vec<(String, Expr)> = inline(d)?.into_iter().filter(|(n, _)| !d.private.contains(n)).collect(); // (a private one: other measures' only)
    select.projection = d.dimensions.iter().chain(&measures).map(|(name, expr)| named(expr, name)).collect();
    // GROUP BY 1, ..., k over the dimensions; with none, there is no GROUP BY and one row in all.
    select.group_by = ast::GroupByExpr::Expressions((1..=d.dimensions.len()).map(position).collect(), vec![]);
    Ok(as_query(select))
}

/// What a materialized view with measures keeps (M8): its plain read, each dimension and measure worked out and grouped
/// by its dimensions, its grain (`default_form`), which the GROUP BY view keeps from each change as any. None for a query
/// with no measure. Shaped as a view with measures is (`shape`); a measure with AT (…) isn't taken yet.
pub fn kept(sql: &str) -> Result<Option<String>> {
    if !sql.contains(MARK) {
        return Ok(None);
    }
    let stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
    let [Statement::Query(query)] = stmts.as_slice() else { return Err(invalid("a view with measures is one SELECT")) };
    let Some(d) = Definition::of(query)? else { return Err(invalid("a materialized view's measures are in its own SELECT (… AS MEASURE m), not in a subquery")) };
    shape(&d, query)?;
    if d.measures.iter().any(|(n, _)| crate::at::measure_holds_at(&d, n)) {
        return Err(crate::codes::coded("0A000", "a measure with AT (…) in a materialized view isn't taken yet: make it a view with measures, and read it there"));
    }
    Ok(Some(default_form(&d)?.to_string()))
}

fn position(n: usize) -> Expr {
    Expr::value(ast::Value::Number(n.to_string(), false))
}

/// An expression as a named select item.
fn named(expr: &Expr, name: &str) -> SelectItem {
    SelectItem::ExprWithAlias { expr: expr.clone(), alias: ident_for(name) }
}

/// A query made of one SELECT and nothing else.
fn as_query(select: ast::Select) -> ast::Query {
    ast::Query { with: None, body: Box::new(SetExpr::Select(Box::new(select))), order_by: None, limit_clause: None, fetch: None, locks: vec![], for_clause: None, settings: None, format_clause: None, pipe_operators: vec![] }
}

/// A query of one SELECT, for the `AT` rewrite (`at.rs`).
pub(crate) fn query_of(select: ast::Select) -> ast::Query { as_query(select) }

/// A SELECT of nothing yet, its parts to fill.
pub(crate) fn empty_select() -> ast::Select {
    let q = Parser::new(&GenericDialect {}).try_with_sql("SELECT 1").and_then(|mut p| p.parse_query()).expect("SELECT 1 parses");
    let SetExpr::Select(s) = *q.body else { unreachable!("SELECT 1 is a SELECT") };
    ast::Select { projection: vec![], ..*s }
}

/// `count(*)`.
pub(crate) fn count_star() -> Expr {
    Parser::new(&GenericDialect {}).try_with_sql("count(*)").and_then(|mut p| p.parse_expr()).expect("count(*) parses")
}

/// `MEASURE(name)`, a use of a measure by name.
pub(crate) fn call_of(name: &str) -> Expr {
    Parser::new(&GenericDialect {}).try_with_sql(&format!("MEASURE({})", ident_for(name))).and_then(|mut p| p.parse_expr()).expect("MEASURE(name) parses")
}

/// The measure `MEASURE(name)`, `AGG(name)` or `AGGREGATE(name)` names, when `e` is one of them.
pub(crate) fn called(e: &Expr) -> Option<String> {
    let Expr::Function(f) = e else { return None };
    if !listed_in(CALLS, &text::object(&f.name)) {
        return None;
    }
    match single_arg(f)? {
        Expr::Identifier(i) => Some(text::ident(i)),
        _ => None,
    }
}

/// The argument of `MEASURE(x)`, `AGG(x)` or `AGGREGATE(x)` when `e` is one, whatever `x` is (`sales.revenue` too).
pub(crate) fn measure_arg(e: &Expr) -> Option<&Expr> {
    let Expr::Function(f) = e else { return None };
    if !listed_in(CALLS, &text::object(&f.name)) {
        return None;
    }
    single_arg(f)
}

/// Whether `e` is an aggregate call, not a window: what a query works out per group beside its measures.
pub(crate) fn is_aggregate_call(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if f.over.is_none() && listed_in(AGGREGATES, &text::object(&f.name)))
}

/// A name as an identifier, bare when SQL reads it back the same.
pub(crate) fn ident_of(name: &str) -> ast::Ident { ident_for(name) }

/// The terms of an ORDER BY, when it lists any (`at.rs`).
pub(crate) fn order_terms(order: Option<&mut OrderBy>) -> Vec<&mut Expr> { order_list(order) }

/// A name as an identifier: bare when SQL reads it back the same (a plain, unreserved name), quoted otherwise.
fn ident_for(name: &str) -> ast::Ident {
    let reserved = RESERVED_FOR_COLUMN_ALIAS.iter().any(|k| k.to_string().eq_ignore_ascii_case(name));
    if BARE.is_match(name) && !reserved { ast::Ident::new(name) } else { ast::Ident::with_quote('"', name) }
}

// The base: the rows a query's measures are worked out over.

/// The base's hidden column `n` (`__pondra_m0`, ...).
fn hidden(n: usize) -> ast::Ident {
    ident_for(&format!("__pondra_m{n}"))
}

/// The base rows a query's measures are worked out over: the view's FROM and WHERE, with the dimensions the query uses and the
/// columns the measures read under hidden names. The measures come back over those names, so the query aggregates by its own grouping.
pub(crate) fn base(d: &Definition, used_dims: &HashSet<String>, used: &[String], alias: &str) -> Result<(ast::Query, HashMap<String, Expr>)> {
    let inlined: HashMap<String, Expr> = inline(d)?.into_iter().collect();
    let mut refs: Vec<Expr> = Vec::new();
    for m in used {
        let body = inlined.get(m).ok_or_else(|| anyhow!("no measure {m}"))?;
        let _ = crate::walk::visit_expressions(body, |x| {
            if matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) && !refs.iter().any(|r| r.to_string() == x.to_string()) {
                refs.push(x.clone());
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let hidden_refs: Vec<(String, Expr)> = refs.iter().enumerate().map(|(n, r)| (r.to_string(), Expr::CompoundIdentifier(vec![ident_for(alias), hidden(n)]))).collect();
    let mut over = HashMap::new();
    for m in used {
        let mut e = inlined[m].clone();
        let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
            if let Some((_, h)) = hidden_refs.iter().find(|(k, _)| *k == x.to_string()) {
                *x = h.clone();
            }
            ControlFlow::<()>::Continue(())
        });
        over.insert(m.clone(), e);
    }
    let dims: Vec<&(String, Expr)> = d.dimensions.iter().filter(|(n, _)| used_dims.contains(n)).collect();
    let mut items: Vec<SelectItem> = dims.iter().map(|(n, e)| named(e, n)).collect();
    items.extend(refs.iter().enumerate().map(|(n, r)| SelectItem::ExprWithAlias { expr: r.clone(), alias: hidden(n) }));
    // Nothing is read (count(*)): one row per base row still counts them.
    if items.is_empty() {
        items.push(SelectItem::ExprWithAlias { expr: position(1), alias: ident_for("__pondra_rows") });
    }
    let mut others: Vec<Expr> = dims.iter().map(|(_, e)| e.clone()).collect();
    others.extend(refs.iter().cloned().chain(d.select.selection.iter().cloned()));
    let mut select = d.select.clone();
    select.projection = items;
    select.group_by = ast::GroupByExpr::Expressions(vec![], vec![]);
    select.having = None;
    select.qualify = None;
    drop_unread_joins(&mut select, &others);
    Ok((as_query(select), over))
}

/// The rows a query's measures are worked out over, when a materialized view's parts add them up (M8b/M8c, `stored`): the
/// dimensions the query uses, and for each measure its answer with each partial column it reads replaced by that column's merge
/// over the view's parts, under hidden names (a sum of sums, a count's sum, the query's own average state combined, ...). None
/// when a used measure reads anything else: `base` then.
fn from_rows(d: &Definition, stored: &Stored, used_dims: &HashSet<String>, used: &[String], alias: &str) -> Result<Option<(ast::Query, HashMap<String, Expr>)>> {
    let meta = &stored.meta;
    let Some(answers) = answers(meta) else { return Ok(None) };
    // (a count is 0 over no rows where a sum is NULL: a partial count, `__count…` with a finish, or a measure that is a count)
    let counts = |c: &str| c.starts_with("__count") || d.measures.iter().any(|(n, e)| n == c && count_call(e));
    let mut dims = Vec::new();
    for (n, _) in d.dimensions.iter().filter(|(n, _)| used_dims.contains(n)) {
        // (a dimension answers as a key column of the view, named as the query names it)
        let Some(Expr::Identifier(key)) = answers.get(n) else { return Ok(None) };
        let key = text::ident(key);
        if !meta.key.contains(&key) {
            return Ok(None);
        }
        dims.push(named(&Expr::Identifier(ident_for(&key)), n));
    }
    let mut cols: Vec<String> = Vec::new(); // the partial columns read, each a hidden column (numbered as `base` numbers its refs)
    let mut over = HashMap::new();
    for m in used {
        let Some(answer) = answers.get(m).filter(|_| !d.private.contains(m)) else { return Ok(None) };
        if any_expr(answer, is_aggregate_or_window) {
            return Ok(None);
        }
        let mut e = answer.clone();
        let mut replaced = 0;
        let mut refused = false;
        let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
            let col = match x {
                Expr::Identifier(i) => text::ident(i),
                Expr::CompoundIdentifier(_) => {
                    refused = true;
                    return ControlFlow::Break(());
                }
                _ => return ControlFlow::Continue(()),
            };
            let Some(kind) = meta.merge.get(&col) else {
                refused = true; // (a key column, or none: the parts don't hold it)
                return ControlFlow::Break(());
            };
            let n = cols.iter().position(|c| *c == col).unwrap_or_else(|| {
                cols.push(col.clone());
                cols.len() - 1
            });
            let t = meta.columns().find(|(c, _)| *c == col).map_or("", |(_, t)| t);
            let h = format!("{}.{}", ident_for(alias), hidden(n));
            let merge = crate::finish::merged(kind, &h, t);
            let combine = if counts(&col) { format!("coalesce({merge}, 0)") } else { merge };
            match Parser::new(&GenericDialect {}).try_with_sql(&combine).and_then(|mut p| p.parse_expr()) {
                Ok(c) => {
                    *x = c;
                    replaced += 1;
                    ControlFlow::Continue(())
                }
                Err(_) => {
                    refused = true;
                    ControlFlow::Break(())
                }
            }
        });
        // (nothing replaced, `42 AS MEASURE k`: the parts don't hold it, so the base reads it)
        if refused || replaced == 0 {
            return Ok(None);
        }
        over.insert(m.clone(), e);
    }
    // (the parts are read through `SELECT *`, so a later pass doesn't take their names for measure uses)
    let parts = TableFactor::Table { name: ObjectName::from(vec![ast::Ident::with_quote('"', format!("{}{}", crate::finish::PARTS, stored.table))]), alias: None, args: None, with_hints: vec![], version: None, with_ordinality: false, partitions: vec![], json_path: None, sample: None, index_hints: vec![] };
    let mut star = empty_select();
    star.projection = vec![SelectItem::Wildcard(Default::default())];
    star.from = vec![ast::TableWithJoins { relation: parts, joins: vec![] }];
    let mut select = empty_select();
    select.projection = dims;
    select.projection.extend(cols.iter().enumerate().map(|(n, c)| SelectItem::ExprWithAlias { expr: Expr::Identifier(ast::Ident::with_quote('"', c)), alias: hidden(n) }));
    let derived = TableFactor::Derived { lateral: false, subquery: Box::new(as_query(star)), alias: Some(ast::TableAlias { explicit: true, name: ident_for(alias), columns: vec![], at: None }), sample: None };
    select.from = vec![ast::TableWithJoins { relation: derived, joins: vec![] }];
    Ok(Some((as_query(select), over)))
}

/// A materialized view's answers by name, each as its finish writes it over the partial rows (`finish::PARTIAL`). With no finish,
/// each column answers as itself. None for a finish that is more than a list of `expr AS name` (`from_rows`).
fn answers(meta: &crate::store::TableMeta) -> Option<HashMap<String, Expr>> {
    let Some(f) = &meta.finish else {
        return Some(meta.columns().map(|(c, _)| (c.to_string(), Expr::Identifier(ast::Ident::with_quote('"', c)))).collect());
    };
    let stmts = Parser::parse_sql(&GenericDialect {}, &f.sql).ok()?;
    let [Statement::Query(q)] = stmts.as_slice() else { return None };
    let SetExpr::Select(s) = q.body.as_ref() else { return None };
    let grouped = matches!(&s.group_by, ast::GroupByExpr::Expressions(g, _) if !g.is_empty());
    let plain = q.with.is_none() && q.order_by.is_none() && q.limit_clause.is_none() && q.fetch.is_none() && s.selection.is_none() && !grouped && s.having.is_none() && s.qualify.is_none() && s.distinct.is_none() && s.named_window.is_empty();
    if !plain {
        return None;
    }
    s.projection.iter().map(|item| match item {
        SelectItem::ExprWithAlias { expr, alias } => Some((text::ident(alias), expr.clone())),
        _ => None,
    }).collect()
}

/// Whether `e` is a count, under any parentheses.
fn count_call(e: &Expr) -> bool {
    let mut e = e;
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    matches!(e, Expr::Function(f) if text::object(&f.name) == "count")
}

/// Drops each LEFT JOIN that nothing the base reads: a LEFT JOIN keeps every row of its left side and adds only columns.
fn drop_unread_joins(s: &mut ast::Select, others: &[Expr]) {
    loop {
        let Some(i) = (0..s.from[0].joins.len()).find(|&i| unread(s, i, others)) else { break };
        s.from[0].joins.remove(i);
    }
}

/// Whether join `i` is a LEFT JOIN that no column of the base, or of another join's condition, reads. An unqualified column
/// could be any relation's, so it keeps every join.
fn unread(s: &ast::Select, i: usize, others: &[Expr]) -> bool {
    let joins = &s.from[0].joins;
    let join = &joins[i];
    if !matches!(join.join_operator, ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_)) {
        return false;
    }
    let Some(name) = relation_name(&join.relation) else { return false };
    let mut reads = Vec::new();
    for e in others {
        qualifiers(e, &mut reads);
    }
    for (_, other) in joins.iter().enumerate().filter(|&(j, _)| j != i) {
        match constraint_of(&other.join_operator) {
            Some(ast::JoinConstraint::On(cond)) => qualifiers(cond, &mut reads),
            _ => reads.push(None), // USING and NATURAL name columns with no qualifier
        }
    }
    reads.iter().all(|q| q.as_deref().is_some_and(|q| q != name.as_str()))
}

/// The qualifier of each column an expression reads (None for a bare name).
fn qualifiers(e: &Expr, out: &mut Vec<Option<String>>) {
    let _ = crate::walk::visit_expressions(e, |x| {
        match x {
            Expr::Identifier(_) => out.push(None),
            Expr::CompoundIdentifier(p) if p.len() >= 2 => out.push(Some(text::ident(&p[p.len() - 2]))),
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The name a relation is known by in a query: its alias, or the last part of its table name.
fn relation_name(f: &TableFactor) -> Option<String> {
    match f {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } => Some(text::ident(&a.name)),
        TableFactor::Table { name, alias: None, .. } => Some(last_part(name)),
        _ => None,
    }
}

/// The last part of a name, as SQL resolves it (`customers` of `public.customers`).
pub(crate) fn last_part(name: &ObjectName) -> String {
    name.0.last().and_then(|p| p.as_ident()).map(text::ident).unwrap_or_default()
}

/// A join's condition, for the joins that have one.
fn constraint_of(op: &ast::JoinOperator) -> Option<&ast::JoinConstraint> {
    match op {
        ast::JoinOperator::Join(c) | ast::JoinOperator::Inner(c) | ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => Some(c),
        _ => None,
    }
}

// The rewrite: a query that names a measure reads the base, and aggregates it.

/// The measure uses in one part of a select. Each is noted in `found`; with `over`, it is replaced by its measure over the base.
/// `depth` counts the queries the walk is inside: a subquery has its own rewrite.
pub(crate) struct Uses<'a> {
    d: &'a Definition,
    alias: &'a str,
    over: Option<&'a HashMap<String, Expr>>,
    routine: &'a dyn Fn(&str) -> bool,
    found: Vec<String>,
    /// An aggregate that is no measure's use (`count(*)` beside one): worked out per group over the base rows (M8b).
    plain_aggregate: bool,
    depth: usize,
}

impl<'a> Uses<'a> {
    pub(crate) fn new(d: &'a Definition, alias: &'a str, over: Option<&'a HashMap<String, Expr>>, routine: &'a dyn Fn(&str) -> bool) -> Self {
        Uses { d, alias, over, routine, found: Vec::new(), plain_aggregate: false, depth: 0 }
    }

    /// The measure a bare reference names: `revenue`, or `v.revenue` where `v` is the view's name here.
    fn measure_ref(&self, e: &Expr) -> Option<String> {
        let name = match e {
            Expr::Identifier(m) => text::ident(m),
            Expr::CompoundIdentifier(p) => match p.as_slice() {
                [.., q, m] if text::ident(q) == self.alias => text::ident(m),
                _ => return None,
            },
            _ => return None,
        };
        self.d.shown().any(|n| *n == name).then_some(name) // (a private measure is no measure a query may name)
    }

    /// The first measure named anywhere inside `e`.
    fn measure_inside(&self, e: &Expr) -> Option<String> {
        let mut found = None;
        let _ = crate::walk::visit_expressions(e, |x| match self.measure_ref(x) {
            Some(m) => {
                found = Some(m);
                ControlFlow::Break(())
            }
            None => ControlFlow::Continue(()),
        });
        found
    }

    /// The measure a use names: `MEASURE(m)`, `AGG(m)`, `AGGREGATE(m)`, `sum(m)` and the other BI aggregates (no DISTINCT, FILTER
    /// or OVER), or the bare `m`.
    pub(crate) fn use_of(&self, e: &Expr) -> Result<Option<String>> {
        if let Some(m) = self.measure_ref(e) {
            return Ok(Some(m));
        }
        let Expr::Function(f) = e else { return Ok(None) };
        let name = text::object(&f.name);
        let arg = single_arg(f);
        if measure_call(f, self.routine) {
            let Some(arg) = arg else { return Err(crate::codes::coded("42883", format!("{name}() takes one measure of {}", self.alias))) };
            return self.measure_ref(arg).map(Some).ok_or_else(|| crate::codes::coded("42703", format!("no measure {arg} in {} (its measures: {})", self.alias, self.names())));
        }
        let plain = listed_in(PLAIN_USES, &name) && f.filter.is_none() && f.over.is_none();
        Ok(arg.filter(|_| plain).and_then(|a| self.measure_ref(a)))
    }

    /// The view's measure names, for a message.
    fn names(&self) -> String {
        self.d.shown().map(String::as_str).collect::<Vec<_>>().join(", ")
    }

    /// One expression, before the parts inside it: a use is noted (and replaced, with `over`); an aggregate holding a measure
    /// that isn't a use is refused.
    fn step(&mut self, e: &mut Expr) -> Result<()> {
        if let Some(m) = self.use_of(e)? {
            if let Some(over) = self.over {
                // In brackets, so the replacement stays one value.
                *e = over.get(&m).map(|o| Expr::Nested(Box::new(o.clone()))).ok_or_else(|| anyhow!("no measure {m} to replace"))?;
            }
            self.found.push(m);
            return Ok(());
        }
        let name = match &*e {
            Expr::Function(f) => text::object(&f.name),
            _ => String::new(),
        };
        if !listed_in(AGGREGATES, &name) {
            return Ok(());
        }
        match self.measure_inside(e) {
            Some(m) => Err(grouping(format!("measure {m} inside {name}(...): use MEASURE({m}) alone, or a measure of its own"))),
            None => {
                self.plain_aggregate = true;
                Ok(())
            }
        }
    }
}

impl VisitorMut for Uses<'_> {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<anyhow::Error> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<anyhow::Error> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if self.depth > 0 {
            return ControlFlow::Continue(());
        }
        match self.step(e) {
            Ok(()) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    }
}

/// The one argument of a call with nothing else on it: no DISTINCT, no ORDER BY inside, no FILTER and no OVER.
/// A call of `MEASURE`, `AGG` or `AGGREGATE` with one argument at most, unless the lake has a function of that name. With more,
/// it is another engine's function of that name (Spark's and DuckDB's `aggregate(list, …)`), left for the planner to answer.
fn measure_call(f: &ast::Function, routine: &dyn Fn(&str) -> bool) -> bool {
    let name = text::object(&f.name);
    let one = match &f.args {
        ast::FunctionArguments::List(list) => list.args.len() <= 1,
        ast::FunctionArguments::None => true,
        ast::FunctionArguments::Subquery(_) => false,
    };
    one && listed_in(CALLS, &name) && !routine(&name)
}

fn single_arg(f: &ast::Function) -> Option<&Expr> {
    let ast::FunctionArguments::List(list) = &f.args else { return None };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() || f.filter.is_some() || f.over.is_some() {
        return None;
    }
    match list.args.as_slice() {
        [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))] => Some(e),
        _ => None,
    }
}

/// Runs the walk over one part of a select, stopping at the first refusal.
fn walk(part: &mut impl ast::VisitMut, uses: &mut Uses<'_>) -> Result<()> {
    match crate::walk::visit_mut(part, uses) {
        ControlFlow::Break(err) => Err(err),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The terms of an ORDER BY, when it lists any.
fn order_list(order: Option<&mut OrderBy>) -> Vec<&mut Expr> {
    match order.map(|o| &mut o.kind) {
        Some(OrderByKind::Expressions(list)) => list.iter_mut().map(|o| &mut o.expr).collect(),
        _ => vec![],
    }
}

/// Every column name a select reads: the dimensions among them are the ones the base must project.
fn names_used(s: &ast::Select, order: Option<&OrderBy>) -> HashSet<String> {
    let mut exprs: Vec<&Expr> = s.projection.iter().filter_map(|i| match i {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    }).collect();
    exprs.extend(s.selection.iter().chain(s.having.iter()).chain(s.qualify.iter()));
    if let ast::GroupByExpr::Expressions(group, _) = &s.group_by {
        exprs.extend(group.iter());
    }
    if let Some(OrderBy { kind: OrderByKind::Expressions(list), .. }) = order {
        exprs.extend(list.iter().map(|o| &o.expr));
    }
    let mut names = HashSet::new();
    for e in exprs {
        let _ = crate::walk::visit_expressions(e, |x| {
            match x {
                Expr::Identifier(i) => {
                    names.insert(text::ident(i));
                }
                Expr::CompoundIdentifier(p) => {
                    if let Some(l) = p.last() {
                        names.insert(text::ident(l));
                    }
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
    }
    names
}

fn unique(names: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    names.into_iter().filter(|n| seen.insert(n.clone())).collect()
}

/// Rewrites one SELECT that reads a view with measures and names one of them; returns whether it did. The first pass finds the
/// uses (a bare use in an item is named after its measure); the base then replaces the FROM, and the second pass replaces each
/// use by its measure over the base.
fn rewrite_select(d: &Definition, alias: &str, s: &mut ast::Select, mut order: Option<&mut OrderBy>, routine: &dyn Fn(&str) -> bool, kept: Option<Expr>, rows: bool) -> Result<bool> {
    let mut found = Uses::new(d, alias, None, routine);
    let mut plain: Vec<usize> = Vec::new();
    for (i, item) in s.projection.iter_mut().enumerate() {
        let before = found.found.len();
        let exact = match item {
            SelectItem::UnnamedExpr(e) => found.use_of(e)?.map(|m| (e.clone(), m)),
            _ => None,
        };
        if let Some((expr, m)) = exact {
            *item = SelectItem::ExprWithAlias { expr, alias: ident_for(&m) };
        }
        walk(item, &mut found)?;
        let aggregate = matches!(item, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if any_expr(e, is_aggregate_or_window));
        if found.found.len() == before && !aggregate {
            plain.push(i + 1); // (an aggregate beside a measure, `count(*)`, is worked out per group, not grouped by)
        }
    }
    for e in s.having.iter_mut().chain(s.qualify.iter_mut()).chain(order_list(order.as_deref_mut())) {
        walk(e, &mut found)?;
    }
    if let Some(m) = s.selection.as_ref().and_then(|w| found.measure_inside(w)) {
        return Err(grouping(format!("measure {m} has no value per row: filter it in HAVING")));
    }
    if let ast::GroupByExpr::Expressions(exprs, _) = &s.group_by {
        if let Some(m) = exprs.iter().find_map(|e| found.measure_inside(e)) {
            return Err(grouping(format!("measure {m} can't group rows: group by a dimension instead")));
        }
    }
    if found.found.is_empty() {
        return Ok(false);
    }
    if let Some(w) = kept {
        // (read through a CTE that kept some of the view's rows: its WHERE is the query's too)
        if let Some(m) = found.measure_inside(&w) {
            return Err(grouping(format!("measure {m} has no value per row: filter it in HAVING")));
        }
        s.selection = Some(match s.selection.take() {
            Some(x) => Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(x))), op: ast::BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(w))) },
            None => w,
        });
    }
    ensure!(s.from.len() == 1 && s.from[0].joins.is_empty(), crate::codes::coded("0A000", "a query with measures reads its view alone: join inside the view, where its joins are checked"));
    ensure!(!s.projection.iter().any(is_wildcard), grouping("name the dimensions beside a measure: a * can't be used with one"));
    // (a kept view's parts answer for its measures, unless a plain aggregate beside them is worked out over the base rows)
    // (and not read at a version: its rows then are not its base's then)
    let used = unique(found.found);
    let names = names_used(s, order.as_deref());
    let used_dims: HashSet<String> = d.dimensions.iter().map(|(n, _)| n.clone()).filter(|n| names.contains(n)).collect();
    let kept_rows = match d.stored.as_deref() {
        Some(stored) if rows && !found.plain_aggregate && matches!(s.from[0].relation, TableFactor::Table { version: None, args: None, .. }) => from_rows(d, stored, &used_dims, &used, alias)?,
        _ => None,
    };
    let (inner, over) = match kept_rows {
        Some(x) => x,
        None => base(d, &used_dims, &used, alias)?,
    };
    let alias_name = Some(ast::TableAlias { explicit: true, name: ident_for(alias), columns: vec![], at: None });
    s.from[0].relation = TableFactor::Derived { lateral: false, subquery: Box::new(inner), alias: alias_name, sample: None };
    let mut replace = Uses::new(d, alias, Some(&over), routine);
    for item in s.projection.iter_mut() {
        walk(item, &mut replace)?;
    }
    for e in s.having.iter_mut().chain(s.qualify.iter_mut()).chain(order_list(order.as_deref_mut())) {
        walk(e, &mut replace)?;
    }
    // Without a GROUP BY, the query groups by the items that read no measure (none: one row in all).
    if let ast::GroupByExpr::Expressions(exprs, _) = &mut s.group_by {
        if exprs.is_empty() && !plain.is_empty() {
            *exprs = plain.iter().map(|&i| position(i)).collect();
        }
    }
    if let Some((flat, flat_order)) = flattened(s, order.as_deref(), alias) {
        *s = flat;
        if let (Some(o), Some(f)) = (order, flat_order) {
            *o = f;
        }
    }
    Ok(true)
}

/// The rewritten SELECT with its base written in place of the subquery: the GROUP BY a person would write by hand, planned
/// as one (planning the subquery cost each query on three nodes about 3 ms more). Each of the base's columns the query names
/// becomes its expression. None, and the subquery stays, when anything in the query could mean something else without it: a
/// name the base doesn't have (outside ORDER BY's names of the query's own columns), a subquery, a window, DISTINCT, or an
/// unnamed item that isn't a plain column (its name would change).
fn flattened(s: &ast::Select, order: Option<&OrderBy>, alias: &str) -> Option<(ast::Select, Option<OrderBy>)> {
    let TableFactor::Derived { subquery, .. } = &s.from[0].relation else { return None };
    let SetExpr::Select(inner) = &*subquery.body else { return None };
    let plain_inner = inner.distinct.is_none() && inner.top.is_none() && inner.having.is_none() && inner.qualify.is_none() && inner.lateral_views.is_empty() && inner.named_window.is_empty() && inner.prewhere.is_none();
    if !plain_inner || s.distinct.is_some() || s.qualify.is_some() || !s.named_window.is_empty() || subquery.with.is_some() {
        return None;
    }
    let columns: HashMap<String, Expr> = inner.projection.iter().filter_map(|i| match i {
        SelectItem::ExprWithAlias { expr, alias } => Some((text::ident(alias), expr.clone())),
        _ => None,
    }).collect();
    let mut flat = s.clone();
    // Items first: a plain column keeps its name as an alias; any other unnamed item would be named after its new text.
    for item in flat.projection.iter_mut() {
        if let SelectItem::UnnamedExpr(e) = item {
            let name = match e {
                Expr::Identifier(i) => text::ident(i),
                Expr::CompoundIdentifier(p) => text::ident(p.last()?),
                _ => return None,
            };
            *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: ident_for(&name) };
        }
    }
    let outputs: HashSet<String> = flat.projection.iter().filter_map(|i| match i {
        SelectItem::ExprWithAlias { alias, .. } => Some(text::ident(alias)),
        _ => None,
    }).collect();
    let mut flat_order = order.cloned();
    let mut parts: Vec<&mut Expr> = flat.projection.iter_mut().filter_map(|i| match i {
        SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }).collect();
    parts.extend(flat.selection.iter_mut().chain(flat.having.iter_mut()));
    if let ast::GroupByExpr::Expressions(exprs, _) = &mut flat.group_by {
        parts.extend(exprs.iter_mut());
    }
    for e in parts {
        written_in(e, &columns, alias, None)?;
    }
    for e in order_list(flat_order.as_mut()) {
        written_in(e, &columns, alias, Some(&outputs))?;
    }
    flat.from = inner.from.clone();
    flat.selection = match (inner.selection.clone(), flat.selection.take()) {
        (Some(a), Some(b)) => Some(Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a))), op: ast::BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(b))) }),
        (a, b) => a.or(b),
    };
    Some((flat, flat_order))
}

/// Writes each of the base's columns that `e` names (`region`, `sales.region`, `sales.__pondra_m0`) as its expression. None
/// when `e` names anything else (in an ORDER BY, the query's own columns, `ours`, may be named) or holds a subquery or a window.
fn written_in(e: &mut Expr, columns: &HashMap<String, Expr>, alias: &str, ours: Option<&HashSet<String>>) -> Option<()> {
    let done = crate::walk::visit_expressions_mut(e, |x: &mut Expr| {
        let name = match &*x {
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } | Expr::Lambda(_) => return ControlFlow::Break(()),
            Expr::Function(f) if f.over.is_some() => return ControlFlow::Break(()),
            Expr::Identifier(i) => text::ident(i),
            Expr::CompoundIdentifier(p) => match p.as_slice() {
                [q, n] if text::ident(q) == alias => text::ident(n),
                _ => return ControlFlow::Break(()),
            },
            _ => return ControlFlow::Continue(()),
        };
        match columns.get(&name) {
            Some(c) if !(matches!(x, Expr::Identifier(_)) && ours.is_some_and(|o| o.contains(&name))) => {
                *x = Expr::Nested(Box::new(c.clone()));
                ControlFlow::Continue(())
            }
            _ if matches!(x, Expr::Identifier(_)) && ours.is_some_and(|o| o.contains(&name)) => ControlFlow::Continue(()), // (ORDER BY a column of the query's own, by its name)
            _ => ControlFlow::Break(()),
        }
    });
    matches!(done, ControlFlow::Continue(())).then_some(())
}

/// Walks a statement's queries from the inside out, so a subquery is rewritten before the query around it. `view` finds a view
/// with measures by the name a query gives it; `routine` says whether the lake has a function of a name.
struct Rewrite<'a> {
    view: &'a dyn Fn(&ObjectName) -> Option<Arc<Definition>>,
    routine: &'a dyn Fn(&str) -> bool,
    changed: bool,
    /// The CTEs in scope, innermost last, that read a view with measures as it is, a WHERE aside (`WITH f AS (SELECT * FROM sales
    /// WHERE day > …)`, as a frame's steps are): a query reading one reads the view, with that WHERE. Every other CTE is there as
    /// None: it hides a view of its name.
    passes: Vec<HashMap<String, Option<Passing>>>,
    /// Whether the statement being rewritten reads a kept view's rows for its measures (not a materialized view's own query, M8b).
    rows: bool,
}

/// A view with measures, and the WHERE of the CTEs it was read through.
type Passing = (Arc<Definition>, Option<Expr>);

impl VisitorMut for Rewrite<'_> {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<anyhow::Error> {
        let mut scope = HashMap::new();
        for cte in query.with.iter().flat_map(|w| w.cte_tables.iter()) {
            // (a part holding measures is a view with measures to the query it is in, M20; else one passing a view's rows on)
            let found = match own_part(&cte.query) {
                Ok(own) => own.or_else(|| self.passing(&scope, &cte.query)),
                Err(e) => return ControlFlow::Break(e),
            };
            scope.insert(text::ident(&cte.alias.name), found);
        }
        self.passes.push(scope);
        // (views with measures joined to each other: each at the query's grain, then joined, `across.rs`; the sides are
        // queries of one view, which this walk then goes into)
        let found = |n: &ObjectName| self.found(&HashMap::new(), n).map(|(d, _)| d);
        match crate::across::rewrite(query, &found, self.routine) {
            Ok(true) => self.changed = true,
            Ok(false) => {}
            Err(e) => return ControlFlow::Break(e),
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<anyhow::Error> {
        let done = self.query(query);
        self.passes.pop();
        match done {
            Ok(()) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    }
}

impl Rewrite<'_> {
    /// One query: a view with measures read as stored becomes its default form; otherwise its SELECT is rewritten if it names one.
    fn query(&mut self, query: &mut ast::Query) -> Result<()> {
        if let Some(d) = Definition::of(query)? {
            // (a SELECT with measures run alone answers at its own grain, then its own ORDER BY, LIMIT and FETCH order and
            // cut those rows, M20; a view's has none, `shape`, and a WITH part's is a view's, `own_part`)
            select_shape(&d)?;
            let mut form = default_form(&d)?;
            (form.order_by, form.limit_clause, form.fetch) = (query.order_by.take(), query.limit_clause.take(), query.fetch.take());
            *query = form;
            self.changed = true;
            return Ok(());
        }
        let order = query.order_by.as_mut();
        self.body(&mut query.body, order)
    }

    /// A query body: a SELECT, or each arm of a set operation (which has no ORDER BY of its own).
    fn body(&mut self, body: &mut SetExpr, order: Option<&mut OrderBy>) -> Result<()> {
        match body {
            SetExpr::Select(select) => self.select(select, order),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, None)?;
                self.body(right, None)
            }
            _ => Ok(()),
        }
    }

    /// One SELECT, rewritten when it reads a view with measures.
    fn select(&mut self, select: &mut ast::Select, order: Option<&mut OrderBy>) -> Result<()> {
        let Some(((d, kept), alias)) = self.measured(select) else { return Ok(()) };
        let mut order = order;
        if crate::at::lift_select(&d, &alias, select, order.as_deref_mut(), self.routine)? {
            crate::at::rewrite(&d, &alias, select, order, self.routine, kept)?;
            self.changed = true;
            return Ok(());
        }
        if rewrite_select(&d, &alias, select, order, self.routine, kept, self.rows)? {
            self.changed = true;
        }
        Ok(())
    }

    /// The view with measures a SELECT reads as its one FROM item (itself, or through CTEs that pass its rows on), and the name it
    /// reads it by.
    fn measured(&self, select: &ast::Select) -> Option<(Passing, String)> {
        let [item] = select.from.as_slice() else { return None };
        let TableFactor::Table { name, alias, .. } = &item.relation else { return None };
        let alias = alias.as_ref().map_or_else(|| last_part(name), |a| text::ident(&a.name));
        Some((self.found(&HashMap::new(), name)?, alias))
    }

    /// The view with measures a name reads: a CTE in scope (`scope`, the one being made, first), else a view.
    fn found(&self, scope: &HashMap<String, Option<Passing>>, name: &ObjectName) -> Option<Passing> {
        if let [part] = name.0.as_slice() {
            let cte = part.as_ident().map(text::ident).unwrap_or_default();
            if let Some(p) = std::iter::once(scope).chain(self.passes.iter().rev()).find_map(|s| s.get(&cte)) {
                return p.clone();
            }
        }
        Some(((self.view)(name)?, None))
    }

    /// A CTE that passes a view's rows on as they are, a WHERE aside: `SELECT * FROM v [WHERE …]`, the WHERE naming columns bare.
    fn passing(&self, scope: &HashMap<String, Option<Passing>>, q: &ast::Query) -> Option<Passing> {
        let plain = q.with.is_none() && q.order_by.is_none() && q.limit_clause.is_none() && q.fetch.is_none();
        let SetExpr::Select(s) = &*q.body else { return None };
        let ([item], [SelectItem::Wildcard(_)]) = (s.from.as_slice(), s.projection.as_slice()) else { return None };
        let TableFactor::Table { name, alias: None, .. } = &item.relation else { return None };
        let bare = s.selection.as_ref().is_none_or(|w| !any_expr(w, |e| matches!(e, Expr::CompoundIdentifier(_))));
        if !plain || !bare || !item.joins.is_empty() || is_grouped(s) || s.having.is_some() || s.qualify.is_some() || s.distinct.is_some() {
            return None;
        }
        let (d, before) = self.found(scope, name)?;
        let kept = match (before, s.selection.clone()) {
            (Some(a), Some(b)) => Some(Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a))), op: ast::BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(b))) }),
            (a, b) => a.or(b),
        };
        Some((d, kept))
    }
}

/// A WITH part holding measures (`WITH s AS (SELECT region, sum(amount) AS MEASURE revenue FROM orders)`): a view with
/// measures to the query it is in (M20), shaped as a view is, so its readers read its measures at their own grain.
fn own_part(q: &ast::Query) -> Result<Option<Passing>> {
    let Some(d) = Definition::of(q)? else { return Ok(None) };
    shape(&d, q)?;
    Ok(Some((Arc::new(d), None)))
}

/// The WITH parts holding measures, anywhere in the statements: what `tree` checks the joins of, as CREATE VIEW checks a
/// view's (`facts::measures_checked`), before they are read as views.
fn own_parts(stmts: &[Statement]) -> Result<Vec<Definition>> {
    struct Parts(Vec<Definition>);
    impl ast::Visitor for Parts {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<anyhow::Error> {
            for cte in q.with.iter().flat_map(|w| w.cte_tables.iter()) {
                match Definition::of(&cte.query) {
                    Ok(Some(d)) => self.0.push(d),
                    Ok(None) => {}
                    Err(e) => return ControlFlow::Break(e),
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut parts = Parts(vec![]);
    for s in stmts {
        if let ControlFlow::Break(e) = crate::walk::visit(s, &mut parts) {
            return Err(e);
        }
    }
    Ok(parts.0)
}

/// The tables a view with measures joins, by the names it gives them: what its join check asks the keys of.
pub(crate) fn joined(d: &Definition) -> BTreeSet<String> {
    d.select.from.iter().flat_map(|f| f.joins.iter()).filter_map(|j| match &j.relation {
        TableFactor::Table { name, .. } => Some(text::object(name)),
        _ => None,
    }).collect()
}

/// A `MEASURE`, `AGG` or `AGGREGATE` call the rewrite left alone reads a measure of a view that has none: refused, not run.
struct Leftover<'a> {
    routine: &'a dyn Fn(&str) -> bool,
}

impl VisitorMut for Leftover<'_> {
    type Break = anyhow::Error;

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if crate::at::is_at(e) {
            return ControlFlow::Break(crate::codes::coded("42601", "AT (…) follows a measure of a view with measures, and this query reads none"));
        }
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        if text::object(&f.name).eq_ignore_ascii_case(crate::at::CURRENT) {
            return ControlFlow::Break(crate::codes::coded("42601", "CURRENT d is read inside AT (SET …) or AT (WHERE …), after a measure"));
        }
        if measure_call(f, self.routine) {
            return ControlFlow::Break(crate::codes::coded("42883", "MEASURE(...) reads a measure of a view with measures, and this query reads none")); // (undefined_function, as Postgres says for a function it hasn't: a client's mistake, not a fault)
        }
        ControlFlow::Continue(())
    }
}

/// The front's tree pass (`front::Trees`): the measures a statement reads, at its own grain (ADR-065 §3), before the
/// expander's pass expands what they put in (a view's FROM, its macros).
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "measures.rewrite", order: 20, looks: &[], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        if !facts.measured {
            return Ok(false);
        }
        let me = format!("{}.", facts.name);
        let view = |n: &ObjectName| candidates(&crate::text::object(n), &me).iter().find_map(|c| facts.measure_views.get(c).cloned());
        if marked(stmts) {
            // (a WITH part with measures joins by keys, as a view with measures does: M20)
            let parts = own_parts(stmts)?;
            let names: BTreeSet<String> = parts.iter().flat_map(joined).collect();
            if !names.is_empty() {
                let facts = front.key_facts(names).await?;
                let keys = |n: &ObjectName| facts.get(&text::object(n)).map(|f| f.iter().filter(|c| matches!(c.kind, crate::table_record::Kind::PrimaryKey | crate::table_record::Kind::Unique)).map(|c| c.columns.clone()).collect());
                for d in &parts {
                    joins_checked(d, &keys)?;
                }
            }
        }
        let done = rewrite_with(stmts, &view, &|n| facts.routines.own.contains_key(n))?;
        if done {
            facts.expand();
        }
        Ok(done)
    })
}

/// Rewrites the statements in place and returns whether anything changed. `view` finds a view with measures by the name a query
/// gives it; `routine` says whether the lake has a function or macro of a name. CREATE VIEW (not materialized), CREATE MACRO and
/// CREATE FUNCTION are stored as written: their queries are rewritten when read. A materialized view with measures is kept
/// as written too: `views::Keeps` makes its GROUP BY (M8).
pub fn rewrite_with(stmts: &mut [Statement], view: &dyn Fn(&ObjectName) -> Option<Arc<Definition>>, routine: &dyn Fn(&str) -> bool) -> Result<bool> {
    let mut rewrite = Rewrite { view, routine, changed: false, passes: vec![], rows: false };
    for stmt in stmts.iter_mut() {
        let stored = match stmt {
            Statement::CreateMacro { .. } | Statement::CreateFunction(_) => true,
            Statement::CreateView(v) => {
                ensure!(v.columns.is_empty() || !has_marks(&v.query), invalid("a view with measures names its columns in its SELECT (... AS name, ... AS MEASURE name), not in a list after its name"));
                !v.materialized || has_marks(&v.query)
            }
            _ => false,
        };
        if stored {
            continue;
        }
        // (a materialized view's own query reads the base rows: its GROUP BY over a kept view's rows is refused, views.rs)
        rewrite.rows = !matches!(stmt, Statement::CreateView(v) if v.materialized);
        if let ControlFlow::Break(err) = crate::walk::visit_mut(stmt, &mut rewrite) {
            return Err(err);
        }
        if let ControlFlow::Break(err) = crate::walk::visit_mut(stmt, &mut Leftover { routine }) {
            return Err(err);
        }
    }
    Ok(rewrite.changed)
}

/// Whether `sql` may need the measure rewrite: it names a measure (`MARK`, a `MEASURE(…)` call), or names one of
/// `views` (every name a view with measures can be read by); or the checks on it may find a measure computed by hand
/// (`agent_checks::hand_wanted`: the rewrite finds nothing there, and leaves it as it is).
pub(crate) fn wanted(sql: &str, views: &HashMap<String, Arc<Definition>>) -> bool {
    sql.contains(MARK) || text::calls_measure(sql) || asked(sql) || crate::at::wanted(sql) || views.keys().any(|n| text::mentions(sql, n)) || crate::agent_checks::hand_wanted(sql, views)
}

// `pondra.measures('sales', ['revenue'], by => ['region'])` (S1-7c): the query `measure_query::sql` writes, in the
// call's place, before the pass above reads its `MEASURE(…)` calls.

/// The look of `calls_pass`: a text that calls `pondra.measures(`, `pondra.rows_behind(` or `pondra.from_ossie(`.
fn asked_look() -> crate::passes::Pass {
    crate::passes::Pass { name: "measures.asked", order: 45, words: vec![], marks: vec![&["pondra", ".", "measures"], &["pondra", ".", "rows_behind"], &["pondra", ".", "from_ossie"], &["pondra", ".", "calendar"], &["pondra", ".", "bus_matrix"]], run: crate::passes::Run::Wants(asked) }
}

/// Does `sql` call `pondra.measures(…)`, `pondra.rows_behind(…)` or `pondra.from_ossie(…)`?
fn asked(sql: &str) -> bool {
    static CALL: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\bpondra\s*\.\s*(measures|rows_behind|from_ossie|calendar|bus_matrix)\s*\(").expect("a regex"));
    CALL.is_match(sql)
}

/// The front's tree pass for `pondra.measures(…)` and `pondra.rows_behind(…)` in a FROM: each call becomes its query,
/// under the call's alias.
pub(crate) fn calls_pass() -> crate::front::TreePass { crate::front::TreePass { name: "measures.calls", order: 18, looks: &["measures.asked"], run: calls_tree } }

fn calls_tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let me = format!("{}.", facts.name);
        let view = |n: &str| candidates(&text::object_of(n), &me).iter().find_map(|c| facts.measure_views.get(c).cloned());
        // (the tables the views asked for rows behind read, with their columns: which is a table, which holds a column)
        let mut tables = std::collections::BTreeSet::new();
        let (names, ctes) = behind_calls(stmts);
        for parts in names {
            // (a WITH query of the statement by its name, wherever it is: here only to learn the tables it reads)
            let cte = |n: &str| ctes.get(n).cloned();
            if let Ok((d, _)) = crate::behind::asked(&parts, &cte, &view) {
                tables.extend(d.select.from.iter().flat_map(|f| std::iter::once(&f.relation).chain(f.joins.iter().map(|j| &j.relation))).filter_map(|r| match r {
                    TableFactor::Table { name, args: None, .. } => Some(text::object(name)),
                    _ => None,
                }));
            }
        }
        let columns = if tables.is_empty() { HashMap::new() } else { front.columns(tables).await? };
        let mut done = calls_in(stmts, &view, &columns)?;
        if crate::across::matrix_asked(stmts) {
            // (`pondra.bus_matrix()`: the views the asker may read, as the catalog's listing shows them)
            let seen = seen_views(front, &facts.name).await?;
            done |= crate::across::matrix_in(stmts, &facts.measure_views, &|n| seen.contains(n))?;
        }
        if done {
            facts.expand();
        }
        Ok(done)
    })
}

/// The views with measures of this lake (`lake`) that the statement's asker may read, by local name: what the catalog's
/// listing of parts shows them (`pondra.parts`, which keeps to the asker's rights).
async fn seen_views(front: &dyn crate::front::Front, lake: &str) -> Result<HashSet<String>> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::DataType;
    let sql = format!("SELECT DISTINCT \"schema\", object FROM pondra.parts WHERE kind = 'measure' AND lake = '{}'", lake.replace('\'', "''"));
    let mut out = HashSet::new();
    for b in front.collect(front.ask(&sql).await?).await? {
        let (schema, object) = (datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?, datafusion::arrow::compute::cast(b.column(1), &DataType::Utf8)?);
        let (schema, object) = (schema.as_string::<i32>(), object.as_string::<i32>());
        for i in 0..b.num_rows() {
            out.insert(match schema.value(i) {
                "public" => object.value(i).to_string(),
                s => format!("{s}.{}", object.value(i)),
            });
        }
    }
    Ok(out)
}

/// The name each `pondra.rows_behind(…)` call of the statements gives (a call that can't be read is refused when it is
/// put in its place), and every WITH query of them by its name.
fn behind_calls(stmts: &[Statement]) -> (Vec<Vec<String>>, HashMap<String, ast::Query>) {
    let mut calls = BehindCalls(vec![], HashMap::new());
    for stmt in stmts {
        let _ = crate::walk::visit(stmt, &mut calls);
    }
    (calls.0, calls.1)
}

struct BehindCalls(Vec<Vec<String>>, HashMap<String, ast::Query>);

impl ast::Visitor for BehindCalls {
    type Break = ();
    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
        for cte in q.with.iter().flat_map(|w| w.cte_tables.iter()) {
            self.1.insert(text::ident(&cte.alias.name), (*cte.query).clone());
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table { name, args: Some(args), .. } = t {
            if text::object(name).eq_ignore_ascii_case("pondra.rows_behind") {
                self.0.extend(crate::measure_query::Behind::named(&args.args).ok());
            }
        }
        ControlFlow::Continue(())
    }
}

/// Puts each `pondra.measures(…)` and `pondra.rows_behind(…)` call's query in its place, and says whether there was one.
/// `view` finds a view with measures by the name a call gives; `columns` holds the tables the views asked for rows behind
/// read (`behind::sql`). A view, a macro or a function is stored as written, as the measure rewrite leaves them: its calls
/// are read when it is. `SELECT *` of the call alone, ordering nothing itself, takes the call's order: a subquery's ORDER
/// BY doesn't order what reads it.
pub(crate) fn calls_in(stmts: &mut [Statement], view: &dyn Fn(&str) -> Option<Arc<Definition>>, columns: &HashMap<String, Vec<String>>) -> Result<bool> {
    struct Calls<'a> {
        changed: bool,
        made: Vec<ast::Query>,
        view: &'a dyn Fn(&str) -> Option<Arc<Definition>>,
        columns: &'a HashMap<String, Vec<String>>,
        /// The WITH queries in scope, innermost last.
        ctes: Vec<HashMap<String, ast::Query>>,
        /// Each query's WHERE over a `pondra.rows_behind(…)` call it reads alone, innermost last: the cell, which the call
        /// takes in (a measure at a changed context reads another cell's rows, S3-8).
        cells: Vec<Option<Expr>>,
    }
    impl VisitorMut for Calls<'_> {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<anyhow::Error> {
            self.ctes.push(q.with.iter().flat_map(|w| w.cte_tables.iter()).map(|c| (text::ident(&c.alias.name), (*c.query).clone())).collect());
            self.cells.push(behind_cell(q));
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<anyhow::Error> {
            self.ctes.pop();
            self.cells.pop();
            let SetExpr::Select(s) = &*q.body else { return ControlFlow::Continue(()) };
            let [only] = &s.from[..] else { return ControlFlow::Continue(()) };
            let TableFactor::Derived { subquery, .. } = &only.relation else { return ControlFlow::Continue(()) };
            let plain = s.projection.iter().all(is_wildcard) && s.distinct.is_none() && !is_grouped(s) && s.having.is_none();
            if plain && q.order_by.is_none() && only.joins.is_empty() && subquery.order_by.is_some() && self.made.iter().any(|m| m == &**subquery) {
                q.order_by = subquery.order_by.clone();
            }
            ControlFlow::Continue(())
        }
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
            let TableFactor::Table { name, args: Some(args), alias, .. } = t else { return ControlFlow::Continue(()) };
            let called = text::object(name).to_lowercase();
            let written = match called.as_str() {
                "pondra.measures" => crate::measure_query::Ask::of_call(&args.args).and_then(|a| crate::measure_query::sql(&a)),
                "pondra.rows_behind" => crate::measure_query::Behind::named(&args.args).and_then(|parts| {
                    let ctes = &self.ctes;
                    let cte = |n: &str| ctes.iter().rev().find_map(|scope| scope.get(n).cloned());
                    let (d, mut a) = crate::behind::asked(&parts, &cte, self.view)?;
                    if let Some(w) = self.cells.last_mut().and_then(Option::take) {
                        a.filter = Some(match a.filter.take() {
                            Some(f) => format!("({f}) AND ({w})"),
                            None => w.to_string(),
                        });
                    }
                    crate::behind::sql(&d, &a, self.columns)
                }),
                "pondra.calendar" => calendar_call(&args.args, self.view),
                #[cfg(feature = "lake")] // (an Ossie document's statements, as rows: `ossie.rs`)
                "pondra.from_ossie" => crate::ossie::of_call(&args.args).and_then(|(doc, into)| Ok(crate::ossie::sql(&crate::ossie::read(&doc, into.as_deref())?))),
                _ => return ControlFlow::Continue(()),
            };
            let query = written.and_then(|q| crate::expander::parse_query(&q).map_err(|e| crate::codes::coded("42601", format!("{called}: {e:#} in {q}"))));
            match query {
                Ok(q) => {
                    let named = called.strip_prefix("pondra.").unwrap_or("measures");
                    let alias = alias.take().or_else(|| Some(ast::TableAlias { explicit: true, name: ast::Ident::new(named), columns: vec![], at: None }));
                    self.made.push(q.clone());
                    *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
                    self.changed = true;
                    ControlFlow::Continue(())
                }
                Err(e) => ControlFlow::Break(e),
            }
        }
    }
    let mut calls = Calls { changed: false, made: vec![], view, columns, ctes: vec![], cells: vec![] };
    for stmt in stmts.iter_mut() {
        if matches!(stmt, Statement::CreateMacro { .. } | Statement::CreateFunction(_)) || matches!(stmt, Statement::CreateView(v) if !v.materialized) {
            continue;
        }
        if let ControlFlow::Break(e) = crate::walk::visit_mut(stmt, &mut calls) {
            return Err(e);
        }
    }
    Ok(calls.changed)
}

/// A SELECT that reads a `pondra.rows_behind(…)` call alone, with a WHERE: the WHERE, taken out, its columns named bare (it
/// reads the call's columns, which the call's own query names so). The call takes it in as its cell.
fn behind_cell(q: &mut ast::Query) -> Option<Expr> {
    let SetExpr::Select(s) = &mut *q.body else { return None };
    let [only] = &s.from[..] else { return None };
    let TableFactor::Table { name, args: Some(_), alias, .. } = &only.relation else { return None };
    if !only.joins.is_empty() || !text::object(name).eq_ignore_ascii_case("pondra.rows_behind") || s.selection.is_none() {
        return None;
    }
    let qualifier = alias.as_ref().map_or_else(|| "rows_behind".to_string(), |a| text::ident(&a.name));
    let mut w = s.selection.take()?;
    let _ = crate::walk::visit_expressions_mut(&mut w, |x: &mut Expr| {
        if let Expr::CompoundIdentifier(p) = x {
            if let [q, c] = p.as_slice() {
                if text::ident(q) == qualifier {
                    *x = Expr::Identifier(c.clone());
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    Some(w)
}

/// `pondra.calendar(view [, grain])` (S3-3): the periods of a view's time column, from its first row's to its last's, a
/// grain apart: the dimension's own (`day::date` is a day, `date_trunc('month', …)` a month), or the one named, each
/// period then truncated to it. One column, named after the time column. Running and rolling totals take their groups
/// from the same periods (`at::calendar`), so a tile and a query share one calendar.
fn calendar_call(args: &[ast::FunctionArg], view: &dyn Fn(&str) -> Option<Arc<Definition>>) -> Result<String> {
    use crate::codes::coded;
    const FORM: &str = "pondra.calendar(view [, 'day' | 'week' | 'month' | 'quarter' | 'year'])";
    let (first, grain) = match args {
        [v] => (v, None),
        [v, ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Expr::Value(g)))] => match &g.value {
            ast::Value::SingleQuotedString(g) => (v, Some(g.clone())),
            _ => return Err(coded("22023", format!("pondra.calendar: the grain is a quoted unit, not {g}: {FORM}"))),
        },
        _ => return Err(coded("42601", format!("pondra.calendar takes a view's name and, if you like, a grain: {FORM}"))),
    };
    let parts = crate::measure_query::Behind::named(std::slice::from_ref(first))
        .ok()
        .filter(|p| !p.iter().any(|x| x == "*"))
        .ok_or_else(|| coded("42601", format!("pondra.calendar: the first argument is the view's name, not {first}: {FORM}")))?;
    let name = parts.iter().map(|p| crate::measure_query::ident(p)).collect::<Vec<_>>().join(".");
    let d = view(&name).ok_or_else(|| coded("42P01", format!("pondra.calendar: no view with measures named {name} that you may see")))?;
    let Some(t) = d.time.as_deref() else {
        return Err(coded("42P17", format!("pondra.calendar: {name} has no time column: ALTER VIEW {name} SET (time = 'day') names one")));
    };
    let Some((_, e)) = d.dimensions.iter().find(|(n, _)| n == t) else {
        let names = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
        return Err(coded("42703", format!("pondra.calendar: {name}'s time column {t} is none of its dimensions ({names})")));
    };
    let own = crate::at::grain(&d, t);
    let (step, value) = match grain {
        Some(g) => {
            let step = crate::at::step_of(&g).ok_or_else(|| coded("22023", format!("pondra.calendar: no grain '{g}': {FORM}")))?;
            let value = if own == Some(step) { e.to_string() } else { format!("date_trunc('{}', {e})", g.trim().to_lowercase()) };
            (step, value)
        }
        None => (own.ok_or_else(|| coded("22023", format!("pondra.calendar: {name}'s time column {t} ({e}) says no grain: name one, pondra.calendar({name}, 'day')")))?, e.to_string()),
    };
    let from = d.select.from.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(", ");
    let kept = d.select.selection.as_ref().map(|w| format!(" WHERE {w}")).unwrap_or_default();
    Ok(crate::at::periods(&format!("min({value})"), &format!("max({value})"), step, &crate::measure_query::ident(t), &format!("FROM {from}{kept}")))
}

/// The names a view may be found under for a name a statement gives: with `public.` and this lake's own name optional.
pub(crate) fn candidates(full: &str, me: &str) -> Vec<String> {
    let inner = full.strip_prefix(me).unwrap_or(full);
    let mut out = vec![full.to_string(), inner.to_string()];
    if let Some(rest) = inner.strip_prefix("public.") {
        out.push(rest.to_string());
    }
    out
}

// Joins: a view with measures joins each table onto one of its keys, so no row of the view is counted twice.

/// Checks that each join of a view with measures is onto a key of the table it joins. `keys` gives a table's keys (PRIMARY KEY
/// and UNIQUE columns, as SQL names) by the name SQL gives it. A query joining a view to something else is refused by the rewrite.
pub fn joins_checked(d: &Definition, keys: &dyn Fn(&ObjectName) -> Option<Vec<Vec<String>>>) -> Result<()> {
    let joins: &[ast::Join] = match d.select.from.first() {
        Some(item) => &item.joins,
        None => &[],
    };
    for join in joins {
        // (an ASOF JOIN finds each row at most one row, the latest at or before its time: no row is counted twice, keyed
        // or not, so a customer as of the order's time joins a measure view (S3-6); its LEFT JOIN form, `asof.rs`, too)
        let marked = matches!(constraint_of(&join.join_operator), Some(ast::JoinConstraint::On(on)) if on.to_string().contains("pondra_asof"));
        if matches!(join.join_operator, ast::JoinOperator::AsOf { .. }) || marked {
            continue;
        }
        let TableFactor::Table { name, alias, .. } = &join.relation else { return Err(invalid(format!("a view with measures joins tables by their keys: {} is not a table", join.relation))) };
        let full = text::object(name);
        let Some(found) = keys(name).filter(|k| !k.is_empty()) else { return Err(invalid(format!("{full} has no key (a PRIMARY KEY or UNIQUE; NOT ENFORCED is enough): a join to it could count rows twice"))) };
        let rel = alias.as_ref().map_or_else(|| last_part(name), |a| text::ident(&a.name));
        let covered = covered_by(constraint_of(&join.join_operator), &rel);
        let keys_text = found.iter().map(|k| format!("({})", k.join(", "))).collect::<Vec<_>>().join(", ");
        ensure!(found.iter().any(|k| k.iter().all(|c| covered.contains(c))), invalid(format!("{full} is joined on ({}), not on a key ({keys_text}): a join in a view with measures must be many-to-one", covered.join(", "))));
    }
    Ok(())
}

/// The columns of the joined relation `rel` that a join condition equates to another column; USING names its columns outright.
fn covered_by(constraint: Option<&ast::JoinConstraint>, rel: &str) -> Vec<String> {
    match constraint {
        Some(ast::JoinConstraint::On(cond)) => conjuncts(cond).into_iter().filter_map(|c| equal_column(c, rel)).collect(),
        Some(ast::JoinConstraint::Using(cols)) => cols.iter().map(last_part).collect(),
        _ => vec![],
    }
}

/// The conditions a condition is ANDed from.
fn conjuncts(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => [conjuncts(left), conjuncts(right)].concat(),
        Expr::Nested(inner) => conjuncts(inner),
        _ => vec![e],
    }
}

/// The column of `rel` that an equality names (`o.customer_id = c.id` names `id`); an equality between two of its columns pins neither.
fn equal_column(e: &Expr, rel: &str) -> Option<String> {
    let Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = e else { return None };
    match (column_of(left, rel), column_of(right, rel)) {
        (Some(c), None) | (None, Some(c)) => Some(c),
        _ => None,
    }
}

/// The column a qualified reference names, when its qualifier is `rel`.
fn column_of(e: &Expr, rel: &str) -> Option<String> {
    match e {
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [.., q, c] if text::ident(q) == rel => Some(text::ident(c)),
            _ => None,
        },
        _ => None,
    }
}

// Tests: the text, the default form, the rewrite, the refusals, the shape and the joins.

#[cfg(test)]
mod tests {
    use super::*;

    /// The sales view, as the user writes it.
    const SALES: &str = "SELECT o.ordered_at::date AS day, c.region, sum(o.amount) AS MEASURE revenue, count(DISTINCT o.customer_id) AS MEASURE customers, revenue / customers AS MEASURE per_customer FROM orders o LEFT JOIN customers c ON o.customer_id = c.id";

    fn sales() -> Arc<Definition> {
        Arc::new(Definition::parse(&stored(SALES)).expect("parses").expect("has measures"))
    }

    /// Rewrites statements where `sales` is the only view with measures and the lake's functions are `routine`.
    fn rewritten_with(sql: &str, routine: &dyn Fn(&str) -> bool) -> Result<(bool, String)> {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
        let view = |name: &ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "sales").then(sales) };
        let changed = rewrite_with(&mut stmts, &view, routine)?;
        Ok((changed, stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")))
    }

    fn rewritten(sql: &str) -> Result<(bool, String)> {
        rewritten_with(sql, &|_: &str| false)
    }

    #[test]
    fn a_qualified_column_names_its_dimension() {
        // (`user` after the dot is read as a call of the function `user`: still the column's name)
        let d = Definition::parse(&stored("SELECT e.user, e.region, sum(e.amount) AS MEASURE total FROM events e")).expect("parses").expect("has measures");
        assert_eq!(d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["user", "region"]);
        assert!(Definition::parse(&stored("SELECT e.x + 1, sum(e.amount) AS MEASURE total FROM events e")).is_err());
    }

    #[test]
    fn a_frame_step_reads_the_view_through_its_ctes() {
        let sql = "WITH _1 AS (SELECT * FROM sales WHERE day >= DATE '2026-01-01'), _2 AS (SELECT * FROM _1 WHERE region = 'north') SELECT day, MEASURE(revenue) AS r FROM _2 GROUP BY day";
        let (changed, sql) = rewritten(sql).expect("rewrites");
        assert!(changed);
        assert!(sql.contains(">= DATE '2026-01-01'") && sql.contains("(c.region) = 'north'"), "{sql}");
        assert!(sql.contains("sum((o.amount))") && sql.contains("LEFT JOIN customers") && !sql.contains("__pondra"), "{sql}");
    }

    /// M20: a WITH part holding measures is a view with measures to its query: read as the stored view of its text is, at
    /// the reader's grain, through a part passing its rows on too.
    #[test]
    fn a_with_part_with_measures_is_a_view_with_measures() {
        for read in ["SELECT region, MEASURE(revenue) FROM v", "SELECT MEASURE(per_customer) AS p FROM v WHERE region = 'north'", "SELECT * FROM v"] {
            let (_, as_view) = rewritten(&read.replace("FROM v", "FROM sales")).expect("rewrites");
            let part = format!("WITH other AS (SELECT 1 AS a), sales AS ({}) {}", stored(SALES), read.replace("FROM v", "FROM sales"));
            let (changed, as_part) = rewrite_only(&part).expect("rewrites");
            assert!(changed, "{part}");
            let (_, tail) = as_part.rsplit_once(") SELECT").unwrap_or_else(|| panic!("{as_part}"));
            assert_eq!(format!("SELECT{tail}"), as_view, "{read}");
        }
        let passed = format!("WITH s AS ({}), n AS (SELECT * FROM s WHERE region = 'north') SELECT day, MEASURE(revenue) FROM n", stored(SALES));
        let (_, sql) = rewrite_only(&passed).expect("rewrites");
        assert!(sql.contains("(c.region) = 'north'") && sql.contains("sum((o.amount))") && sql.contains("GROUP BY"), "{sql}");
        // (shaped as a view: its ORDER BY belongs to the query reading it)
        let ordered = format!("WITH s AS ({} ORDER BY day) SELECT MEASURE(revenue) FROM s", stored(SALES));
        assert!(rewrite_only(&ordered).expect_err("refused").to_string().contains("no ORDER BY"));
    }

    /// M20: a SELECT with measures run alone answers at its own grain, then its own ORDER BY, LIMIT and FETCH.
    #[test]
    fn a_select_with_measures_run_alone_keeps_its_order_and_limit() {
        let (changed, sql) = rewrite_only(&format!("{} ORDER BY revenue DESC LIMIT 2", stored(SALES))).expect("rewrites");
        assert!(changed && sql.contains("GROUP BY 1, 2 ") && sql.ends_with("ORDER BY revenue DESC LIMIT 2"), "{sql}");
        let (_, sql) = rewrite_only(&format!("SELECT * FROM ({} FETCH FIRST 1 ROWS ONLY) AS s", stored("SELECT region, sum(x) AS MEASURE m FROM t"))).expect("rewrites");
        assert!(sql.contains("GROUP BY 1") && sql.contains("FETCH FIRST 1 ROWS ONLY) AS s"), "{sql}");
    }

    /// Rewrites statements with no view with measures but what they hold themselves.
    fn rewrite_only(sql: &str) -> Result<(bool, String)> {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
        let changed = rewrite_with(&mut stmts, &|_: &ObjectName| None, &|_: &str| false)?;
        Ok((changed, stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")))
    }

    #[test]
    fn a_cte_of_a_view_s_name_hides_the_view() {
        let (changed, _) = rewritten("WITH sales AS (SELECT 1 AS revenue) SELECT sum(revenue) FROM sales").expect("parses");
        assert!(!changed);
    }

    /// The shape check, on a view as the user writes it.
    fn shaped(sql: &str) -> Result<()> {
        let stmts = crate::parsed::read(sql)?;
        let [Statement::Query(query)] = stmts.as_slice() else { return Err(anyhow!("one query")) };
        shape(&Definition::of(query)?.ok_or_else(|| anyhow!("no measure"))?, query)
    }

    /// A view's text as it is stored: read as the front reads it, with the fallback dialect's `AS MEASURE name`, printed.
    fn stored(sql: &str) -> String { crate::parsed::read(sql).expect("reads").iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ") }

    /// `AS MEASURE name` reads as the tree generic reads its stored text as (each measure an alias `"pondra_measure:name"`),
    /// in a view, a subquery, beside another hook's form and an alias named measure, so the kept tree is the stored text's.
    #[test]
    fn a_measure_reads_as_its_stored_text() {
        for (sql, kept) in [
            ("SELECT sum(x) AS MEASURE revenue FROM t", "SELECT sum(x) AS \"pondra_measure:revenue\" FROM t"),
            ("SELECT sum(x) AS MEASURE \"Revenue\" FROM t", "SELECT sum(x) AS \"pondra_measure:Revenue\" FROM t"),
            ("SELECT sum(x) AS MEASURE a, count(*) AS MEASURE B FROM t", "SELECT sum(x) AS \"pondra_measure:a\", count(*) AS \"pondra_measure:b\" FROM t"),
            ("SELECT d, sum(x) - 1 AS MEASURE m, NOT bool_or(y) AS MEASURE n, CASE WHEN a THEN 1 END AS MEASURE c FROM t", "SELECT d, sum(x) - 1 AS \"pondra_measure:m\", NOT bool_or(y) AS \"pondra_measure:n\", CASE WHEN a THEN 1 END AS \"pondra_measure:c\" FROM t"),
            ("CREATE VIEW v AS SELECT d, sum(x) AS MEASURE m, m / count(*) AS MEASURE per FROM t", "CREATE VIEW v AS SELECT d, sum(x) AS \"pondra_measure:m\", m / count(*) AS \"pondra_measure:per\" FROM t"),
            ("SELECT * FROM (SELECT sum(x) AS MEASURE m FROM t) AS s", "SELECT * FROM (SELECT sum(x) AS \"pondra_measure:m\" FROM t) AS s"),
            ("SELECT x AS measure, sum(y) AS MEASURE m, 'a as measure b' AS s FROM t", "SELECT x AS measure, sum(y) AS \"pondra_measure:m\", 'a as measure b' AS s FROM t"),
            ("SELECT [v FOR v IN l] AS l2, sum(y) AS MEASURE m FROM t", "SELECT array_transform((l), v -> (v)) AS l2, sum(y) AS \"pondra_measure:m\" FROM t"),
        ] {
            let (read, used) = crate::dialect::parse(sql);
            assert_eq!(read.as_ref().map_err(|e| e.to_string()), Ok(&Parser::parse_sql(&GenericDialect {}, kept).expect("generic reads the stored text")), "{sql}");
            assert!(used.contains(&"measures.as_measure"), "{sql}: {used:?}");
            assert_eq!(stored(sql), kept, "{sql}");
        }
    }

    /// Generic reads an alias named measure, and the words in a string or a comment: no hook meets them, and no measure.
    #[test]
    fn an_alias_named_measure_is_an_alias() {
        for sql in ["SELECT x AS measure FROM t", "SELECT x AS measure, y FROM t", "SELECT x AS MEASURE FROM t WHERE y", "SELECT 'x as measure foo' AS s FROM t", "SELECT 1 AS n -- as measure bar\nFROM t"] {
            assert!(crate::parsed::generic(sql).is_ok(), "{sql}");
            assert!(!marked(&crate::parsed::read(sql).unwrap()), "{sql}");
        }
        // (a measure where no select item is: refused, as the stored text would be)
        assert!(crate::parsed::read("SELECT a FROM t WHERE x AS MEASURE m").is_ok_and(|s| !marked(&s)));
    }

    #[test]
    fn written_shows_a_measure_again() {
        let kept = stored("SELECT sum(x) AS MEASURE revenue, y AS MEASURE \"Per Day\" FROM t");
        assert_eq!(&*written(&kept), "SELECT sum(x) AS MEASURE revenue, y AS MEASURE \"Per Day\" FROM t");
    }

    #[test]
    fn a_plain_view_is_not_a_definition() {
        assert!(Definition::parse("SELECT o.x AS x FROM orders AS o").expect("parses").is_none());
    }

    #[test]
    fn a_plain_read_gives_the_dimensions_and_the_measures_grouped() {
        let read = default_form(&sales()).expect("builds").to_string();
        assert!(read.contains("(sum(o.amount)) / (count(DISTINCT o.customer_id)) AS per_customer"), "{read}");
        assert!(read.contains("LEFT JOIN customers"), "{read}");
        assert!(read.ends_with("GROUP BY 1, 2"), "{read}");
    }

    #[test]
    fn a_query_naming_a_measure_reads_the_base_with_the_join_it_needs() {
        let (changed, sql) = rewritten("SELECT region, MEASURE(per_customer) FROM sales GROUP BY region").expect("rewrites");
        assert!(changed && sql.contains("LEFT JOIN customers"), "{sql}");
        assert!(sql.contains("count(DISTINCT (o.customer_id))") && sql.contains("AS per_customer"), "{sql}");
        assert!(sql.ends_with("GROUP BY (c.region)"), "{sql}");
    }

    #[test]
    fn a_query_naming_a_measure_is_the_group_by_written_by_hand() {
        let (changed, sql) = rewritten("SELECT region, MEASURE(revenue) AS r FROM sales WHERE day > DATE '2026-01-01' GROUP BY region ORDER BY r DESC").expect("rewrites");
        assert!(changed && !sql.contains("__pondra") && !sql.contains("(SELECT"), "{sql}");
        assert!(sql.contains("(c.region) AS region") && sql.contains("sum((o.amount))") && sql.contains("AS r") && sql.contains("FROM orders o LEFT JOIN customers"), "{sql}");
        assert!(sql.contains("GROUP BY (c.region) ORDER BY r DESC"), "{sql}");
    }

    #[test]
    fn a_query_that_needs_the_base_as_a_subquery_keeps_it() {
        for sql in [
            "SELECT region, MEASURE(revenue) AS r FROM sales GROUP BY region HAVING r > 5", // (an alias in HAVING)
            "SELECT upper(region), MEASURE(revenue) FROM sales GROUP BY 1",                 // (an unnamed item would change its name)
            "SELECT region, MEASURE(revenue) FROM sales WHERE region IN (SELECT region FROM regions) GROUP BY 1",
            "SELECT region, MEASURE(revenue), rank() OVER (ORDER BY MEASURE(revenue)) FROM sales GROUP BY 1",
        ] {
            let (changed, out) = rewritten(sql).expect(sql);
            assert!(changed && out.contains("__pondra_m0") && out.contains("AS sales"), "{sql}: {out}");
        }
    }

    #[test]
    fn a_measure_alone_drops_the_join_nothing_reads() {
        let (changed, sql) = rewritten("SELECT MEASURE(revenue) FROM sales").expect("rewrites");
        assert!(changed && !sql.contains("customers") && !sql.contains("GROUP BY") && sql.contains("AS revenue"), "{sql}");
    }

    #[test]
    fn a_column_beside_a_measure_groups_by_its_position() {
        let (changed, sql) = rewritten("SELECT day, revenue FROM sales").expect("rewrites");
        assert!(changed && sql.ends_with("GROUP BY 1") && !sql.contains("LEFT JOIN"), "{sql}");
    }

    #[test]
    fn an_aggregate_beside_a_measure_is_not_grouped_by() {
        let (changed, sql) = rewritten("SELECT day, revenue, count(*) AS n FROM sales").expect("rewrites");
        assert!(changed && sql.ends_with("GROUP BY 1"), "{sql}");
    }

    #[test]
    fn a_sum_of_a_measure_is_the_measure_itself() {
        let (changed, sql) = rewritten("SELECT region, sum(revenue) AS total FROM sales GROUP BY 1").expect("rewrites");
        assert!(changed && sql.contains("sum((o.amount))") && sql.contains("AS total") && sql.ends_with("GROUP BY 1"), "{sql}");
    }

    #[test]
    fn a_plain_read_of_the_view_is_left_alone() {
        assert!(!rewritten("SELECT * FROM sales").expect("parses").0);
    }

    #[test]
    fn a_stored_view_keeps_its_measure_calls_as_written() {
        let (changed, out) = rewritten("CREATE VIEW top AS SELECT region, MEASURE(revenue) FROM sales GROUP BY region").expect("stored as written");
        assert!(!changed && out.contains("MEASURE(revenue)"), "{out}");
    }

    /// A call becomes its query in place; `SELECT *` of it alone keeps its order, an aggregate of it isn't ordered, and a
    /// stored view keeps the call as written.
    #[test]
    fn a_measures_call_becomes_its_query() {
        let out = |sql: &str| {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parses");
            let changed = calls_in(&mut stmts, &|_: &str| None, &HashMap::new()).expect("rewrites");
            (changed, stmts[0].to_string())
        };
        let (changed, sql) = out("SELECT * FROM pondra.measures('sales', ['revenue'], by => ['region'], order => ['region'])");
        assert!(changed && sql.contains("FROM (SELECT region, MEASURE(revenue) AS revenue FROM sales GROUP BY region ORDER BY region) AS measures ORDER BY region"), "{sql}");
        let (_, sql) = out("SELECT count(*) FROM pondra.measures('sales', 'revenue', by => 'region', order => 'region')");
        assert!(!sql.ends_with(") AS measures ORDER BY region"), "{sql}");
        let (changed, sql) = out("CREATE VIEW top AS SELECT * FROM pondra.measures('sales', ['revenue'])");
        assert!(!changed && sql.contains("pondra.measures("), "{sql}");
    }

    #[test]
    fn a_function_of_the_lake_named_agg_is_no_measure_call() {
        let agg = |name: &str| name == "agg";
        let (changed, sql) = rewritten_with("SELECT agg(x) FROM orders", &agg).expect("left alone");
        assert!(!changed && sql.contains("agg(x)"), "{sql}");
        assert!(rewritten("SELECT agg(x) FROM orders").is_err(), "without the function, a call of no measure is refused");
    }

    #[test]
    fn an_aggregate_of_several_arguments_is_another_engines_function() {
        let sql = "SELECT aggregate(array(1, 2, 3), 0, (acc, x) -> acc + x) AS total";
        let (changed, out) = rewritten(sql).expect("left for the planner");
        assert!(!changed && out.contains("aggregate("), "{out}");
    }

    #[test]
    fn a_query_with_measures_refuses_what_it_cannot_say() {
        for (sql, why, code) in [
            ("SELECT region FROM sales WHERE revenue > 5", "no value per row", "42803"),
            ("SELECT region, MEASURE(revenue) FROM sales GROUP BY revenue", "can't group rows", "42803"),
            ("SELECT sum(revenue * 2) FROM sales", "inside sum", "42803"),
            ("SELECT *, MEASURE(revenue) FROM sales", "a * can't be used", "42803"),
            ("SELECT MEASURE(revenue) FROM sales AS s JOIN customers AS c ON s.customer_id = c.id", "reads its view alone", "0A000"),
            ("SELECT MEASURE(nothing) FROM sales", "no measure nothing", "42703"),
            ("SELECT MEASURE() FROM sales", "takes one measure", "42883"),
            ("SELECT MEASURE(revenue) FROM orders", "reads none", "42883"),
        ] {
            let err = rewritten(sql).expect_err(sql);
            assert!(err.to_string().contains(why), "{sql}: {err}");
            assert_eq!(crate::codes::of(&err), code, "{sql}: {err}"); // (a client's mistake says its code, never XX000)
        }
    }

    #[test]
    fn a_definition_refuses_the_shapes_it_cannot_take() {
        for (sql, why) in [
            ("SELECT region, sum(x) AS MEASURE m FROM t GROUP BY region", "GROUP BY"),
            ("SELECT *, sum(x) AS MEASURE m FROM t", "no *"),
            ("SELECT sum(x) AS MEASURE m FROM a RIGHT JOIN b ON a.id = b.id", "LEFT JOIN"),
            ("SELECT y AS m, sum(x) AS MEASURE m FROM t", "twice"),
            ("SELECT x + b AS MEASURE a, a + 1 AS MEASURE b FROM t", "refer to each other"),
            ("SELECT sum(x) OVER () AS MEASURE m FROM t", "window"),
            ("SELECT sum(x) AS d, sum(y) AS MEASURE m FROM t", "aggregate"),
            ("SELECT DISTINCT d, sum(x) AS MEASURE m FROM t", "DISTINCT"),
            ("SELECT d, sum(x) AS MEASURE m FROM t ORDER BY d", "ORDER BY"),
            ("SELECT d, sum(x) AS MEASURE m FROM t UNION ALL SELECT d, sum(x) AS MEASURE m FROM t", "one SELECT"),
        ] {
            let err = shaped(sql).expect_err(sql);
            assert!(err.to_string().contains(why), "{sql}: {err}");
            assert_eq!(crate::codes::of(&err), "42P17", "{sql}: {err}"); // (invalid_object_definition, as Postgres says of a view it can't make)
        }
    }

    #[test]
    fn a_view_joins_only_onto_keys() {
        let by_id = |n: &ObjectName| (text::object(n) == "customers").then(|| vec![vec!["id".to_string()]]);
        joins_checked(&sales(), &by_id).expect("the join is onto the key");

        let on_name = "SELECT o.region AS region, sum(o.amount) AS MEASURE revenue FROM orders o LEFT JOIN customers c ON o.name = c.name";
        let d = Definition::parse(&stored(on_name)).expect("parses").expect("has measures");
        let err = joins_checked(&d, &by_id).expect_err("not a key");
        assert!(err.to_string().contains("not on a key") && crate::codes::of(&err) == "42P17", "{err}");

        let no_keys = |_: &ObjectName| -> Option<Vec<Vec<String>>> { None };
        let err = joins_checked(&sales(), &no_keys).expect_err("no key");
        assert!(err.to_string().contains("has no key") && crate::codes::of(&err) == "42P17", "{err}");
        // (an ASOF JOIN finds each row at most one row, so it needs no key: S3-6)
        let asof = "SELECT t.tier, sum(b.amount) AS MEASURE revenue FROM bought b ASOF JOIN tiers t MATCH_CONDITION (b.at >= t.since) ON b.customer = t.customer";
        let d = Definition::parse(&stored(asof)).expect("parses").expect("has measures");
        joins_checked(&d, &no_keys).expect("ASOF needs no key");
        shaped(asof).expect("ASOF is a join a view with measures takes");
    }

    /// A materialized view with measures keeps its grain's GROUP BY: each measure worked out, grouped by the dimensions (M8).
    #[test]
    fn a_materialized_view_keeps_its_grain() {
        let joined = stored("SELECT o.day, c.region, sum(o.amount) AS MEASURE revenue, count(*) AS MEASURE orders, revenue / orders AS MEASURE per_order FROM orders o JOIN customers c ON o.customer = c.id");
        assert_eq!(kept(&joined).expect("kept").as_deref(), Some("SELECT o.day AS day, c.region AS region, sum(o.amount) AS revenue, count(*) AS orders, (sum(o.amount)) / (count(*)) AS per_order FROM orders o JOIN customers c ON o.customer = c.id GROUP BY 1, 2"));
        assert_eq!(kept("SELECT a, sum(b) FROM t GROUP BY a").expect("no measure"), None);
        let no_group = kept(&stored("SELECT region, sum(amount) AS MEASURE r FROM sold GROUP BY region")).expect_err("a GROUP BY is refused");
        assert!(format!("{no_group:#}").contains("has no GROUP BY"), "{no_group:#}");
        assert_eq!(crate::codes::of(&no_group), "42P17", "{no_group:#}");
        for (sql, why) in [
            ("SELECT region, sum(amount) AS MEASURE r FROM sold; SELECT 1", "is one SELECT"),
            ("SELECT * FROM (SELECT region, sum(amount) AS MEASURE r FROM sold) s", "in its own SELECT"),
        ] {
            let err = kept(&stored(sql)).expect_err(sql);
            assert!(format!("{err:#}").contains(why), "{sql}: {err:#}");
            assert_eq!(crate::codes::of(&err), "42P17", "{sql}: {err:#}");
        }
    }

    /// A kept materialized view's measures are read from its parts where they add up (M8b/M8c): a sum, a count, an average's own
    /// state, an expression over them, and what is worked out of those; else from the base rows, as a view that isn't kept is.
    #[test]
    fn a_kept_view_reads_its_rows_where_they_add_up() {
        let sql = "SELECT day, region, sum(amount) AS MEASURE revenue, count(*) AS MEASURE orders, avg(amount) AS MEASURE avg_order, revenue / orders AS MEASURE per_order FROM sold";
        let d = Definition::parse(&stored(sql)).expect("parses").expect("has measures");
        // (the table a kept view keeps, its finish as `finish::split` makes it over the kept query)
        let names: Vec<String> = ["day", "region", "revenue", "orders", "avg_order", "per_order"].map(String::from).into();
        let aggregates: HashSet<String> = ["count", "sum", "min", "max", "avg"].map(String::from).into();
        let split = crate::finish::split(&kept(&stored(sql)).expect("kept").expect("a view with measures"), &names, &aggregates, true).expect("splits").expect("needs a finish");
        let finish = split.finish(|_| false, &[]);
        let stored_with = |finish: &str, d: &Definition| -> Arc<Definition> {
            let mut meta = crate::store::TableMeta::with_columns(vec![("day".into(), "Date32".into()), ("region".into(), "Utf8".into()), ("__sum_1".into(), "Float64".into()), ("__count".into(), "Int64".into()), ("__mean_parts_3".into(), "Utf8".into())]);
            meta.key = vec!["day".into(), "region".into()];
            meta.merge = [("__sum_1", "sum"), ("__count", "count"), ("__mean_parts_3", "pondra_mean_parts")].map(|(c, k)| (c.to_string(), k.to_string())).into();
            meta.finish = Some(crate::finish::Finish { sql: finish.to_string(), ..Default::default() });
            Arc::new(Definition { stored: Some(Arc::new(Stored { table: "daily".into(), meta: Arc::new(meta) })), ..d.clone() })
        };
        let rewritten = |view: Arc<Definition>, sql: &str| -> Result<String> {
            let mut stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
            let found = |name: &ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "daily").then(|| view.clone()) };
            rewrite_with(&mut stmts, &found, &|_: &str| false)?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        let kept = stored_with(&finish, &d);
        let by_region = rewritten(kept.clone(), "SELECT region, MEASURE(avg_order), MEASURE(per_order) FROM daily GROUP BY region").expect("rewrites");
        assert!(by_region.contains("\"parts:daily\"") && by_region.contains("pondra_parts_answer(pondra_mean_parts(") && by_region.contains("coalesce(sum(") && !by_region.contains("sold"), "{by_region}");
        assert!(rewritten(kept.clone(), "SELECT day, revenue, count(*) FROM daily").expect("rewrites").contains("sold"));
        assert!(rewritten(kept.clone(), "CREATE MATERIALIZED VIEW m AS SELECT region, revenue FROM daily").expect("rewrites").contains("sold"));
        assert!(rewritten(Arc::new(d.clone()), "SELECT region, MEASURE(per_order) FROM daily").expect("rewrites").contains("sold"));
        // (a measure whose answer reads a key column, and a private one, stay on the base rows)
        let peak = Definition::parse(&stored("SELECT day, region, sum(amount) AS MEASURE revenue, count(*) AS MEASURE orders, avg(amount) AS MEASURE avg_order, revenue / orders AS MEASURE per_order, day AS MEASURE peak FROM sold")).expect("parses").expect("has measures");
        let with_peak = stored_with(&finish.replace("FROM __partial", ", \"day\" AS \"peak\" FROM __partial"), &peak);
        let read = rewritten(with_peak, "SELECT region, MEASURE(peak) FROM daily GROUP BY region").expect("rewrites");
        assert!(read.contains("sold") && !read.contains("parts:"), "{read}");
        // (a private measure is one only the view's other measures read: a query names none, so `from_rows` is called for it)
        let mut private = d.clone();
        private.private.insert("orders".into());
        let parts = stored_with(&finish, &private).stored.clone().expect("stored");
        assert!(from_rows(&private, &parts, &HashSet::new(), &["orders".to_string()], "daily").expect("reads").is_none());
    }
}
