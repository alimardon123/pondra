//! A view with measures as the engine reads it (ADR-065 §3): its SELECT split into dimensions and measures
//! (`Definition`). The semantic part (`measures.rs`) rewrites the queries that read one, through `Semantic`.

use anyhow::{ensure, Result};
use datafusion::sql::sqlparser::{
    ast::{self, Expr, SelectItem},
    ast::{SetExpr, Statement, TableFactor, VisitorMut},
};
use std::{borrow::Cow, ops::ControlFlow, sync::Arc};

use crate::text;

/// The alias a measure is stored under: `sum(x) AS MEASURE m` is kept as `sum(x) AS "pondra_measure:m"`.
pub const MARK: &str = crate::store::MEASURE;

/// Aggregates: a measure inside one (other than the uses BI tools put around one, `measures::PLAIN_USES`) is refused, since it is
/// already an aggregate (`measures`), and so is a set-returning call inside one, as Postgres does (`pg_json_sets`).
const AGGREGATES: &str = "count sum min max avg median stddev stddev_pop stddev_samp variance var_pop var_samp \
    string_agg array_agg listagg approx_distinct approx_median approx_percentile_cont first_value last_value \
    bool_and bool_or corr covar_pop covar_samp any_value count_distinct";

/// Whether a function is one of the `AGGREGATES`.
pub fn aggregate(name: &ast::ObjectName) -> bool { is_aggregate(&text::object(name)) }

/// The same of a name in lower case.
pub fn is_aggregate(name: &str) -> bool { AGGREGATES.split_whitespace().any(|w| w == name) }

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
        match crate::parsed::once(sql)?.as_slice() {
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

/// A key as links name it: `table.column`, lower case, a table of the `public` schema by its bare name.
pub(crate) fn key_of(table: &str, column: &str) -> String {
    let table = table.replace('"', "").to_lowercase();
    let table = table.strip_prefix("public.").unwrap_or(&table);
    format!("{table}.{}", column.replace('"', "").to_lowercase())
}

/// A dimension without an alias is named by its column: `c.region` is `region`.
fn dimension_name(expr: &Expr) -> Result<String> {
    text::column_of(expr).map(text::ident).ok_or_else(|| invalid(format!("name the dimension {expr} (... AS name)")))
}

/// Whether a query's text carries a measure.
pub(crate) fn has_marks(query: &ast::Query) -> bool {
    query.to_string().contains(MARK)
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

/// A view with measures that can't be as written: invalid_object_definition (42P17), as Postgres says of a view it can't
/// make, at every door (a code a client reads, not an internal error's XX000).
pub(crate) fn invalid(words: impl Into<String>) -> anyhow::Error { crate::codes::coded("42P17", words) }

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

/// What the semantic part does with views with measures (`measures.rs`): one, or none. Without it a view's measures are
/// plain columns: nothing reads a query as naming one, checks a view's shape or lists its measures.
pub struct Semantic {
    /// Whether `sql` may need the measure rewrite, given the views with measures it may read (`measures::wanted`).
    pub wanted: fn(&str, &std::collections::HashMap<String, Arc<Definition>>) -> bool,
    /// Refuses the shapes a view with measures can't take (`measures::shape`).
    pub shape: fn(&Definition, &ast::Query) -> Result<()>,
    /// Refuses a view's join that is not onto a key of the table it joins, given each joined table's keys
    /// (`measures::joins_checked`).
    pub joins: fn(&Definition, &dyn Fn(&ast::ObjectName) -> Option<Vec<Vec<String>>>) -> Result<()>,
    /// A stored view's measures, each with its expression as shown (`measures::listed`).
    pub listed: fn(&str) -> Vec<(String, String)>,
    /// Reads the measures a function's body names, at its own query's grain, as a statement's are (`measures::of_a_call`).
    pub called: fn(&Called<'_>, &mut dyn crate::walk::Part) -> Result<()>,
}

/// What a function's body reads its measures with.
#[derive(Clone, Copy)]
pub struct Called<'a> {
    /// The views with measures the statement may read, by every name each has.
    pub views: &'a std::collections::HashMap<String, Arc<Definition>>,
    /// This lake's name.
    pub lake: &'a str,
    /// Whether the lake has a function or macro of a name.
    pub routine: &'a dyn Fn(&str) -> bool,
    /// Whether a kept view's rows may answer (not in a materialized view's own query, `measures::Rewrite`).
    pub rows: bool,
}

/// The registry's semantic part: one, or none.
#[derive(Default)]
pub struct Semantics(Option<&'static Semantic>);

impl crate::registry::Section for Semantics {
    const NAME: &'static str = "semantic";
}

impl Semantics {
    pub fn set(&mut self, s: &'static Semantic) { self.0 = Some(s) }
    /// This build's semantic part, if it has one.
    pub fn get() -> Option<&'static Semantic> { crate::registry::get().find::<Semantics>().and_then(|s| s.0) }
}

/// A stored view's measures, each with its expression as shown (`pondra.parts`, a view's columns): none without the
/// semantic part.
pub fn listed(sql: &str) -> Vec<(String, String)> { Semantics::get().map_or_else(Vec::new, |s| (s.listed)(sql)) }
