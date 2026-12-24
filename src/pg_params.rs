//! The types Postgres gives a statement's parameters (`$1`, `$2`…) by where they stand, for those its client left to the
//! statement: what a Describe says of them, and what a Bind's values are read as (`pg::Backend::param_types`). A few are read
//! from the statement's tree alone (`stands`); the rest from plans made and never run (`implied`), of texts where each
//! parameter stands beside what types it (`probes`): DataFusion plans no ON CONFLICT and no RETURNING, and its own
//! typing (`Expr::infer_placeholder_types`) reads operators, not functions, a CASE or an INSERT's SELECT.

use crate::pg_trace::{args, first_arg, param};
use crate::text::print;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::{utils::merge_schema, Expr as Planned, ExprSchemable, LogicalPlan, Operator, WriteOp};
use datafusion::sql::sqlparser::ast::{self, Assignment, AssignmentTarget, BinaryOperator as Op, Expr, LimitClause, Query, Select, SelectItem, SetExpr, Statement, TableFactor, Visitor};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

/// Where a parameter stands in its statement, for what no plan says of it.
#[derive(Clone, Copy, Default)]
pub(crate) struct Stands {
    /// It is a LIMIT's, an OFFSET's or a FETCH's count: a bigint.
    pub(crate) count: bool,
    /// Its own type is an answer's, or one is worked out from it (`SELECT i + $1`, `max($1)`), or a division's answer is
    /// (`$1 / 2`): the digits of a value alone would be a bigint's (`pg_values::exact`).
    pub(crate) computed: bool,
    /// It stands anywhere in an answer but beside what it is compared with (`round($1, 2)`): a numeric is one there,
    /// whatever its digits. Beside a column they stay bare, as a key lookup reads them.
    pub(crate) shown: bool,
    /// It stands where its text is no value untyped: a list (`= ANY($1)`), a side of an operator on lists or JSON.
    pub(crate) listed: bool,
    /// Its places, and those of them that are an item of an INSERT's rows, in a column of values alone.
    places: usize,
    rows: usize,
}

impl Stands {
    /// Is it an item of an INSERT's rows, among values alone, and nothing else?
    pub(crate) fn row(&self) -> bool { self.places > 0 && self.places == self.rows }

    fn worked_out(&mut self) { (self.computed, self.shown) = (true, true) }
}

/// Where each parameter of `statement` stands, by its number less one (`$1` is 0).
pub(crate) fn stands(statement: &Statement) -> Vec<Stands> {
    let mut read = Read::default();
    let _ = crate::walk::visit(statement, &mut read);
    read.stands
}

/// The functions whose answer is of their arguments' type, or a list of it: an int4's `max($1)` is an int4. (Another's stay as
/// a run has them: `round(n, $1)` reads its digits as a constant, which a cast isn't.)
const AS_ITS_ARGUMENT: [&str; 18] = ["coalesce", "greatest", "least", "nullif", "abs", "max", "min", "any_value", "array_agg", "first_value", "last_value", "nth_value", "lag", "lead",
    "bit_and", "bit_or", "bit_xor", "mod"];

#[derive(Default)]
struct Read {
    stands: Vec<Stands>,
    /// Is the next query an INSERT's rows?
    rows: bool,
}

impl Read {
    /// Says `what` of each parameter of `which`.
    fn mark(&mut self, which: impl IntoIterator<Item = usize>, what: impl Fn(&mut Stands)) {
        for i in which.into_iter().filter(|i| *i < usize::from(u16::MAX)) { // (as many as a Bind has)
            if self.stands.len() <= i {
                self.stands.resize(i + 1, Stands::default());
            }
            what(&mut self.stands[i]);
        }
    }

    /// An item of an answer: a select's, a RETURNING's, or a value of a VALUES.
    fn item(&mut self, item: &impl ast::Visit) {
        let mut first = true; // (the item itself is met first)
        // (those met beside what they are compared with, by how many of their own places are still to come)
        let mut compared: HashMap<usize, usize> = HashMap::new();
        let beside = |compared: &mut HashMap<usize, usize>, i: Option<usize>| i.into_iter().for_each(|i| *compared.entry(i).or_default() += 1);
        let _ = crate::walk::visit_expressions(item, |e| {
            if std::mem::take(&mut first) {
                self.mark(param(e), Stands::worked_out);
            }
            match e {
                Expr::Value(_) => {
                    let Some(i) = param(e) else { return ControlFlow::Continue(()) };
                    match compared.get_mut(&i).filter(|n| **n > 0) {
                        Some(n) => *n -= 1,
                        None => self.mark([i], |s| s.shown = true),
                    }
                }
                Expr::BinaryOp { left, op, right } if crate::pg::is_arithmetic(op) => self.mark([left, right].into_iter().filter_map(|e| param(e)), Stands::worked_out),
                Expr::BinaryOp { left, op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, right } | Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                    [left, right].into_iter().for_each(|e| beside(&mut compared, param(e)));
                }
                Expr::Between { expr, low, high, .. } => [expr, low, high].into_iter().for_each(|e| beside(&mut compared, param(e))),
                Expr::InList { expr, list, .. } => std::iter::once(expr.as_ref()).chain(list).for_each(|e| beside(&mut compared, param(e))),
                Expr::UnaryOp { expr, .. } => self.mark(param(expr), Stands::worked_out),
                Expr::Array(a) => self.mark(a.elem.iter().filter_map(param), Stands::worked_out),
                Expr::Case { conditions, else_result, .. } => self.mark(conditions.iter().map(|w| &w.result).chain(else_result.as_deref()).filter_map(param), Stands::worked_out),
                Expr::Function(f) if AS_ITS_ARGUMENT.iter().any(|n| f.name.to_string().eq_ignore_ascii_case(n)) => {
                    // (how many rows away a lag, a lead or an nth_value reads, its second, is a constant, as a round's digits are)
                    let away = ["lag", "lead", "nth_value"].iter().any(|n| f.name.to_string().eq_ignore_ascii_case(n));
                    self.mark(args(f).unwrap_or_default().into_iter().enumerate().filter(|(i, _)| !(away && *i == 1)).filter_map(|(_, e)| param(e)), Stands::worked_out);
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
    }
}

impl Visitor for Read {
    type Break = ();

    fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
        let returned = match s {
            Statement::Insert(i) => {
                self.rows = i.source.as_ref().is_some_and(|q| matches!(q.body.as_ref(), SetExpr::Values(_)));
                &i.returning
            }
            Statement::Update(u) => &u.returning,
            Statement::Delete(d) => &d.returning,
            _ => return ControlFlow::Continue(()),
        };
        returned.iter().flatten().for_each(|item| self.item(item));
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        let (limit, offset) = match &q.limit_clause {
            Some(LimitClause::LimitOffset { limit, offset, .. }) => (limit.as_ref(), offset.as_ref().map(|o| &o.value)),
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => (Some(limit), Some(offset)),
            None => (None, None),
        };
        let fetched = q.fetch.as_ref().and_then(|f| f.quantity.as_ref());
        self.mark([limit, offset, fetched].into_iter().flatten().filter_map(param), |s| s.count = true);
        let inserted = std::mem::take(&mut self.rows);
        let SetExpr::Values(v) = q.body.as_ref() else { return ControlFlow::Continue(()) };
        if !inserted {
            v.rows.iter().flat_map(|row| row.iter()).for_each(|e| self.item(e));
            return ControlFlow::Continue(());
        }
        for at in 0..v.rows.first().map_or(0, |row| row.len()) {
            let column = || v.rows.iter().filter_map(|row| row.get(at));
            // (beside another row's `ARRAY[…]` a list stays one: a text and a list make no column)
            if column().all(|e| matches!(e, Expr::Value(_))) {
                self.mark(column().filter_map(param), |s| s.rows += 1);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
        s.projection.iter().for_each(|item| self.item(item));
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
        // (a FROM's rows made of a list are an answer's as a select's item made of it is: `SELECT * FROM unnest($1)`)
        if let TableFactor::UNNEST { array_exprs, .. } = t {
            self.mark(array_exprs.iter().filter_map(param), Stands::worked_out);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            Expr::Value(_) => self.mark(param(e), |s| s.places += 1),
            Expr::BinaryOp { left, op: Op::Divide, right } => self.mark([left, right].into_iter().filter_map(|e| param(e)), Stands::worked_out),
            Expr::BinaryOp { left, op: Op::AtArrow | Op::ArrowAt | Op::QuestionPipe | Op::QuestionAnd | Op::HashArrow | Op::HashLongArrow | Op::HashMinus | Op::PGOverlap, right } => {
                self.mark([left, right].into_iter().filter_map(|e| param(e)), |s| s.listed = true);
            }
            Expr::AnyOp { right, .. } | Expr::AllOp { right, .. } => self.mark(param(right), |s| s.listed = true),
            Expr::Like { .. } | Expr::ILike { .. } => self.mark(patterns(e).and_then(|(_, list)| param(list)), |s| s.listed = true),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// What a `LIKE ANY (list)`, `SOME` or `ALL` matches, and its list of patterns: sqlparser reads the ANY into the LIKE, and the
/// others as a call. None for a LIKE of one pattern.
fn patterns(like: &Expr) -> Option<(&Expr, &Expr)> {
    let (Expr::Like { any, expr, pattern, .. } | Expr::ILike { any, expr, pattern, .. }) = like else { return None };
    match pattern.as_ref() {
        Expr::Function(f) if ["all", "some"].iter().any(|n| f.name.to_string().eq_ignore_ascii_case(n)) => Some((expr.as_ref(), first_arg(f)?)),
        list => any.then_some((expr.as_ref(), list)),
    }
}

/// What is planned for the types of a statement's parameters.
pub(crate) struct Probes {
    pub(crate) texts: Vec<String>,
    /// The parameters that are lists (`x = ANY($1)`, `s LIKE ANY ($1)`), each planned as one of its values.
    pub(crate) lists: Vec<usize>,
    /// The operands of `+ - * / %`, with their operator, each planned as another of what it is worked out with
    /// (`coalesce(x, $1, NULL)`): DataFusion types it so too, but then plans no `timestamp + timestamp` (`Implied::operand`).
    pub(crate) worked: Vec<(usize, Op)>,
}

/// `sql`'s probes, `statement` its tree: a query is its own text; an INSERT is planned without what comes after its rows,
/// and what that takes, as what an UPDATE and a DELETE take, as a query's of its table (`taken`). Both with a list's
/// parameter and a row's beside the one value that types them (`beside`).
pub(crate) fn probes(sql: &str, statement: Option<&Statement>) -> Probes {
    let mut probes = Probes { texts: vec![], lists: vec![], worked: vec![] };
    let Some(mut statement) = statement.cloned() else { return Probes { texts: vec![sql.to_string()], ..probes } };
    let changed = beside(&mut statement, &mut probes);
    probes.texts = match &statement {
        Statement::Query(q) => match in_parts(q) {
            Some(texts) => texts,
            None if changed => vec![crate::text::sql(&statement)],
            None => vec![sql.to_string()],
        },
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => of_write(&statement, None),
        _ => vec![sql.to_string()],
    };
    probes.texts.retain(|t| t.contains('$'));
    probes
}

/// The probes of a WITH that writes (`WITH a AS (INSERT … RETURNING id) SELECT … FROM a`), or that a write reads (`WITH a AS (…)
/// UPDATE …`), in the order Postgres reads its parts: each CTE under those before it, then the statement itself. A CTE that
/// writes stands there as the query of what it returns, as DataFusion plans no write in a WITH. None: `q` writes nowhere.
fn in_parts(q: &Query) -> Option<Vec<String>> {
    let writes = |q: &Query| match q.body.as_ref() {
        SetExpr::Insert(s) | SetExpr::Update(s) | SetExpr::Delete(s) => Some(s.clone()),
        _ => None,
    };
    let with = q.with.as_ref()?;
    if writes(q).is_none() && with.cte_tables.iter().all(|c| writes(&c.query).is_none()) {
        return None;
    }
    let mut before = ast::With { cte_tables: vec![], ..with.clone() };
    let mut texts = vec![];
    for cte in &with.cte_tables {
        let mut cte = cte.clone();
        match writes(&cte.query) {
            Some(write) => {
                let own = cte.query.with.take();
                texts.extend(of_write(&write, under(Some(&before), own.clone()).as_ref()));
                let Some(answers) = returned(&write) else { continue }; // (nothing reads one that returns nothing)
                cte.query = Box::new(Query { with: own, ..answers });
                before.cte_tables.push(cte);
            }
            None => {
                let (reads, name) = (print(&cte).contains('$'), print(&cte.alias.name));
                before.cte_tables.push(cte);
                if reads {
                    texts.push(format!("{} SELECT * FROM {name}", print(&before)));
                }
            }
        }
    }
    let before = under(Some(&before), None);
    match writes(q) {
        Some(write) => texts.extend(of_write(&write, before.as_ref())),
        None => {
            let rest = Query { with: None, ..q.clone() };
            if print(&rest).contains('$') {
                texts.push(print(&Query { with: before, ..rest }));
            }
        }
    }
    Some(texts)
}

/// `own`'s names after `outer`'s, as a statement with a WITH of its own inside another's reads them. None: neither has any.
fn under(outer: Option<&ast::With>, own: Option<ast::With>) -> Option<ast::With> {
    let Some(outer) = outer.filter(|w| !w.cte_tables.is_empty()) else { return own };
    let mut all = outer.clone();
    if let Some(own) = own {
        all.recursive |= own.recursive;
        all.cte_tables.extend(own.cte_tables);
    }
    Some(all)
}

/// What a write returns, as a query of its table. None: it returns nothing, or stands where no query can be made of it.
fn returned(write: &Statement) -> Option<Query> {
    let items = match write {
        Statement::Insert(i) => i.returning.as_ref(),
        Statement::Update(u) => u.returning.as_ref(),
        Statement::Delete(d) => d.returning.as_ref(),
        _ => None,
    }?;
    let items = items.iter().map(print).collect::<Vec<_>>().join(", ");
    match crate::pg_types::one(&format!("SELECT {items} FROM {}", from_of(write)?))? {
        Statement::Query(q) => Some(*q),
        _ => None,
    }
}

/// The FROM a write's items and its WHERE are read in: its table, by the name it gives it, and those it reads beside it.
fn from_of(write: &Statement) -> Option<String> {
    let tables = |t: &[ast::TableWithJoins]| t.iter().map(print).collect::<Vec<_>>().join(", ");
    Some(match write {
        Statement::Insert(i) => {
            let ast::TableObject::TableName(name) = &i.table else { return None };
            i.table_alias.as_ref().map_or_else(|| name.to_string(), |a| format!("{name} AS {}", a.alias))
        }
        Statement::Update(u) => match &u.from {
            Some(ast::UpdateTableFromKind::BeforeSet(t) | ast::UpdateTableFromKind::AfterSet(t)) => format!("{}, {}", print(&u.table), tables(t)),
            None => print(&u.table),
        },
        Statement::Delete(d) => {
            let (ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from)) = &d.from;
            d.using.as_ref().map_or_else(|| tables(from), |t| format!("{}, {}", tables(from), tables(t)))
        }
        _ => return None,
    })
}

/// Rewrites `statement` where its plan would type no parameter, or not be made: `x = ANY($1)` as `x = $1` (`Probes::lists`),
/// `x + $1` as `coalesce(x, $1, NULL)` (`Probes::worked`, the NULL telling it from one written so), and a row's comparison as
/// its values' (`(a, b) = ($1, $2)` as `a = $1 AND b = $2`). Did it change?
fn beside(statement: &mut Statement, probes: &mut Probes) -> bool {
    let compared = |a: &Expr, op: &Op, b: &Expr| Expr::Nested(Box::new(Expr::BinaryOp { left: Box::new(a.clone()), op: op.clone(), right: Box::new(b.clone()) }));
    let all = |each: Vec<Expr>| each.into_iter().reduce(|a, b| compared(&a, &Op::And, &b));
    let mut changed = false;
    let _ = crate::walk::visit_expressions_mut(statement, |e| {
        let now = match &*e {
            Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => param(right).map(|i| {
                probes.lists.push(i);
                compared(left, &Op::Eq, right)
            }),
            like @ (Expr::Like { .. } | Expr::ILike { .. }) => patterns(like).and_then(|(x, list)| {
                probes.lists.push(param(list)?);
                Some(compared(x, &Op::Eq, list))
            }),
            Expr::BinaryOp { left, op, right } if crate::pg::is_arithmetic(op) => {
                let operands: Vec<usize> = [left, right].into_iter().filter_map(|e| param(e)).collect();
                probes.worked.extend(operands.iter().map(|i| (*i, op.clone())));
                (!operands.is_empty()).then(|| crate::text::function("coalesce", vec![left.as_ref().clone(), right.as_ref().clone(), Expr::Value(ast::Value::Null.into())]))
            }
            Expr::BinaryOp { left, op, right } => match (left.as_ref(), right.as_ref()) {
                (Expr::Tuple(a), Expr::Tuple(b)) => all(a.iter().zip(b).map(|(a, b)| compared(a, op, b)).collect()),
                _ => None,
            },
            Expr::InList { expr, list, .. } => match expr.as_ref() {
                Expr::Tuple(a) => all(list.iter().filter_map(|row| if let Expr::Tuple(b) = row { Some(b) } else { None }).flat_map(|b| a.iter().zip(b)).map(|(a, b)| compared(a, &Op::Eq, b)).collect()),
                _ => None,
            },
            _ => None,
        };
        if let Some(now) = now {
            (*e, changed) = (now, true);
        }
        ControlFlow::<()>::Continue(())
    });
    changed
}

/// The probes of a write of rows, under `with`'s names.
fn of_write(write: &Statement, with: Option<&ast::With>) -> Vec<String> {
    let named = with.map_or(String::new(), |w| format!("{} ", print(w)));
    let Some(from) = from_of(write) else { return vec![] };
    // (what a statement calls its table: its alias, else the name's last part)
    let called = |t: &ast::TableFactor| match t {
        ast::TableFactor::Table { alias: Some(a), .. } => a.name.to_string(),
        ast::TableFactor::Table { name, .. } => last(name),
        _ => String::new(),
    };
    match write {
        Statement::Insert(i) => {
            let ast::TableObject::TableName(name) = &i.table else { return vec![] };
            let mut plain = i.clone();
            (plain.on, plain.returning, plain.table_alias) = (None, None, None);
            if let Some(source) = plain.source.as_mut() {
                source.with = under(with, source.with.take());
                if let SetExpr::Values(v) = source.body.as_mut() {
                    v.rows.iter_mut().flat_map(|row| row.iter_mut()).filter(|e| is_default(e)).for_each(|e| *e = Expr::Value(ast::Value::Null.into()));
                }
            }
            let mut texts = vec![crate::text::sql(&Statement::Insert(plain))];
            let called = i.table_alias.as_ref().map_or_else(|| last(name), |a| a.alias.to_string());
            if let Some(ast::OnInsert::OnConflict(ast::OnConflict { action: ast::OnConflictAction::DoUpdate(to), .. })) = &i.on {
                texts.extend(taken(&named, &called, &to.assignments, &[], &format!("{from}, {name} AS excluded"), to.selection.as_ref()));
            }
            texts.extend(taken(&named, &called, &[], i.returning.as_deref().unwrap_or_default(), &from, None));
            texts
        }
        Statement::Update(u) => taken(&named, &called(&u.table.relation), &u.assignments, u.returning.as_deref().unwrap_or_default(), &from, u.selection.as_ref()).into_iter().collect(),
        Statement::Delete(d) => taken(&named, "", &[], d.returning.as_deref().unwrap_or_default(), &from, d.selection.as_ref()).into_iter().collect(),
        _ => vec![],
    }
}

/// What a write takes parameters for beside its rows, as a query of `from`: each value it sets beside its column of the
/// table `called` so, the items it returns and its WHERE, those with a parameter alone. None: it takes none there.
fn taken(with: &str, called: &str, set: &[Assignment], returned: &[SelectItem], from: &str, condition: Option<&Expr>) -> Option<String> {
    let values = set.iter().flat_map(|a| match (&a.target, &a.value) {
        (AssignmentTarget::ColumnName(c), e) => vec![(c, e)],
        (AssignmentTarget::Tuple(columns), Expr::Tuple(es)) => columns.iter().zip(es).collect(),
        _ => vec![],
    });
    let set = values.filter(|(_, e)| !is_default(e)).map(|(c, e)| format!("{called}.{} = ({})", last(c), print(e)));
    let items: Vec<String> = set.chain(returned.iter().map(print)).filter(|item| item.contains('$')).collect();
    let condition = condition.map(print).filter(|c| c.contains('$'));
    if items.is_empty() && condition.is_none() {
        return None;
    }
    let items = if items.is_empty() { "1".to_string() } else { items.join(", ") };
    Some(format!("{with}SELECT {items} FROM {from}{}", condition.map_or(String::new(), |c| format!(" WHERE {c}"))))
}

/// A name's last part, as written.
fn last(name: &ast::ObjectName) -> String { name.0.last().map(ToString::to_string).unwrap_or_default() }

/// `DEFAULT`, which only a write reads.
fn is_default(e: &Expr) -> bool { matches!(e, Expr::Identifier(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("default")) }

/// The field each parameter of `plan` has by where it stands, by its number less one, as Postgres types it: as what it is
/// compared, added or listed with, a condition a boolean, a function's argument as the function takes it, an INSERT's
/// item as its column; else as DataFusion typed it. Where two places differ, the first one Postgres reads (`Implied::query`).
/// `worked`: the operands its text has as another's kind (`Probes::worked`).
pub(crate) fn implied(plan: &LogicalPlan, worked: &[(usize, Op)]) -> HashMap<usize, FieldRef> {
    let mut found = Implied { worked, ..Default::default() };
    found.query(plan);
    let Implied { by_place, mut typed, .. } = found;
    typed.extend(by_place); // (where it stands says more than DataFusion's typing)
    typed
}

#[derive(Default)]
struct Implied<'a> {
    worked: &'a [(usize, Op)],
    by_place: HashMap<usize, FieldRef>,
    /// Those DataFusion typed as it planned: an INSERT's VALUES, an `IN (SELECT …)`.
    typed: HashMap<usize, FieldRef>,
}

impl Implied<'_> {
    /// A query's places in the order Postgres reads them: its FROM, its items, its WHERE, its HAVING and its ORDER BY, each
    /// with its subqueries; then the columns an INSERT puts it in. DataFusion's plan has them from the last to the first.
    fn query(&mut self, plan: &LogicalPlan) {
        let (mut own, mut reads) = (vec![plan], plan.inputs());
        while reads.len() == 1 && !matches!(own[own.len() - 1], LogicalPlan::SubqueryAlias(_)) {
            let next = reads[0];
            own.push(next);
            reads = next.inputs();
        }
        reads.into_iter().for_each(|from| self.query(from));
        own.reverse();
        own.sort_by_key(|node| match node {
            LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => 1,
            LogicalPlan::Filter(_) => 2,
            LogicalPlan::Sort(_) | LogicalPlan::Dml(_) => 3,
            _ => 0, // (what it reads: a join's ON, a UNION's queries)
        });
        for node in own {
            self.node(node);
            let _ = node.apply_subqueries(|q| {
                self.query(q);
                Ok(TreeNodeRecursion::Continue)
            });
        }
    }

    /// The places of one node of a plan, its inputs' and its subqueries' apart.
    fn node(&mut self, node: &LogicalPlan) {
        let schema = merge_schema(&node.inputs());
        match node {
            LogicalPlan::Filter(f) => self.is(&f.predicate, DataType::Boolean),
            LogicalPlan::Dml(d) if matches!(d.op, WriteOp::Insert(_)) => self.inserted(&d.input),
            LogicalPlan::Union(u) => {
                for i in 0..u.schema.fields().len() {
                    if let Some(f) = u.inputs.iter().map(|x| x.schema().field(i)).find(|f| !f.data_type().is_null()) {
                        self.item(node, i, f);
                    }
                }
            }
            _ => {}
        }
        let _ = crate::optimize::exprs_seen(node, &mut |e| {
            crate::optimize::expr_seen(e, &mut |e| {
                self.within(e, &schema);
                Ok(TreeNodeRecursion::Continue)
            })
        });
    }

    /// `e` is of type `t`, if it is a parameter.
    fn is(&mut self, e: &Planned, t: DataType) { self.as_field(e, &Arc::new(Field::new("", t, true))) }

    fn as_field(&mut self, e: &Planned, f: &FieldRef) {
        if let Some(i) = number(e) {
            self.by_place.entry(i).or_insert_with(|| f.clone());
        }
    }

    /// What `e` is in `schema`: None for a NULL, and for a parameter no place read before has typed. A whole number that fits
    /// one is an int4, and whole numbers worked out together are as wide as the widest of them, as Postgres reads them
    /// (`pg::number_type`), not the engine's bigint.
    fn field(&self, e: &Planned, schema: &DFSchema) -> Option<FieldRef> {
        if let Some(i) = number(e) {
            return self.by_place.get(&i).cloned();
        }
        let together: Vec<&Planned> = match e {
            Planned::Literal(ScalarValue::Int64(Some(n)), _) if i32::try_from(*n).is_ok() => return Some(Arc::new(Field::new("", DataType::Int32, true))),
            Planned::BinaryExpr(b) if b.op.is_numerical_operators() => vec![b.left.as_ref(), b.right.as_ref()],
            Planned::ScalarFunction(f) if f.name() == "coalesce" => f.args.iter().collect(),
            Planned::Negative(x) => vec![x.as_ref()],
            _ => vec![],
        };
        let width = |f: &FieldRef| match f.data_type() {
            DataType::Int16 => 2,
            DataType::Int32 => 4,
            DataType::Int64 => 8,
            _ => 0,
        };
        let sides: Vec<FieldRef> = together.into_iter().filter_map(|e| self.field(e, schema)).collect();
        match sides.iter().all(|f| width(f) > 0) {
            true if !sides.is_empty() => sides.into_iter().max_by_key(width),
            _ => e.to_field(schema).ok().map(|(_, f)| f).filter(|f| !f.data_type().is_null()),
        }
    }

    /// The parameters among `es` are of the type the others are.
    fn alike<'a>(&mut self, es: impl Iterator<Item = &'a Planned> + Clone, schema: &DFSchema) {
        if !es.clone().any(|e| number(e).is_some()) {
            return;
        }
        if let Some(f) = es.clone().find_map(|e| self.field(e, schema)) {
            es.for_each(|e| self.as_field(e, &f));
        }
    }

    /// `list` holds values as `item` is.
    fn holds(&mut self, list: &Planned, item: &Planned, schema: &DFSchema) {
        if number(item).is_some() {
            if let Some(DataType::List(of) | DataType::LargeList(of) | DataType::FixedSizeList(of, _)) = self.field(list, schema).map(|f| f.data_type().clone()) {
                self.as_field(item, &of);
            }
        }
        if number(list).is_some() {
            if let Some(f) = self.field(item, schema) {
                self.is(list, DataType::List(f));
            }
        }
    }

    /// `e` is worked out with `other` by one of `+ - * / %`: it is as that is, but a time is moved by an interval (`t + $1`),
    /// and an interval multiplied by a number (`iv * $1`).
    fn operand(&mut self, e: &Planned, other: &Planned, schema: &DFSchema) {
        let Some(i) = number(e) else { return };
        let Some(f) = self.field(other, schema) else { return };
        let worked = self.worked;
        let by = |ops: &[Op]| worked.iter().any(|(j, op)| *j == i && ops.contains(op));
        match f.data_type() {
            DataType::Timestamp(..) | DataType::Date32 | DataType::Time64(_) if by(&[Op::Plus]) => self.is(e, DataType::Interval(IntervalUnit::MonthDayNano)),
            DataType::Interval(_) if by(&[Op::Multiply, Op::Divide]) => self.is(e, DataType::Float64),
            _ => self.as_field(e, &f),
        }
    }

    fn within(&mut self, e: &Planned, schema: &DFSchema) {
        match e {
            Planned::BinaryExpr(b) => {
                for (one, other) in [(&b.left, &b.right), (&b.right, &b.left)] {
                    if number(one).is_none() {
                        continue; // (asking what its other side is walks all of that)
                    }
                    match (b.op, self.field(other, schema)) {
                        (Operator::And | Operator::Or, _) => self.is(one, DataType::Boolean),
                        (Operator::StringConcat, Some(f)) if !f.data_type().is_list() => self.is(one, DataType::Utf8),
                        (_, Some(f)) => self.as_field(one, &f),
                        (_, None) => {}
                    }
                }
            }
            Planned::Not(x) => self.is(x, DataType::Boolean),
            Planned::Case(c) => {
                match &c.expr {
                    Some(of) => self.alike(std::iter::once(of).chain(c.when_then_expr.iter().map(|(when, _)| when)).map(|e| e.as_ref()), schema),
                    None => c.when_then_expr.iter().for_each(|(when, _)| self.is(when, DataType::Boolean)),
                }
                self.alike(c.when_then_expr.iter().map(|(_, then)| then).chain(&c.else_expr).map(|e| e.as_ref()), schema);
            }
            Planned::InList(l) => self.alike(std::iter::once(l.expr.as_ref()).chain(&l.list), schema),
            Planned::Between(b) => self.alike([&b.expr, &b.low, &b.high].into_iter().map(|e| e.as_ref()), schema),
            Planned::ScalarFunction(f) => self.argument(f.name(), &f.args, schema),
            Planned::WindowFunction(w) => match (w.fun.name(), w.params.args.as_slice()) {
                ("ntile", [n, ..]) | ("lag" | "lead" | "nth_value", [_, n]) => self.is(n, DataType::Int32),
                ("lag" | "lead", [x, n, default]) => {
                    self.is(n, DataType::Int32);
                    self.alike([x, default].into_iter(), schema);
                }
                _ => {}
            },
            Planned::Placeholder(p) => {
                if let (Some(i), Some(f)) = (number(e), &p.field) {
                    self.typed.entry(i).or_insert_with(|| f.clone());
                }
            }
            _ => {}
        }
    }

    /// The arguments of a function whose signature says no type a plan has: those Postgres's has another argument's type, a
    /// list's, a place or a count (an int4) or a path (a `text[]`) for.
    fn argument(&mut self, name: &str, args: &[Planned], schema: &DFSchema) {
        let counts: &[usize] = match (name, args) {
            ("coalesce", [left, right, Planned::Literal(ScalarValue::Null, _)]) => {
                self.operand(left, right, schema);
                return self.operand(right, left, schema);
            }
            ("coalesce" | "greatest" | "least" | "nullif" | "pondra_holds" | "array_has_all" | "array_has_any" | "array_concat", _) => return self.alike(args.iter(), schema),
            ("array_has" | "array_append" | "array_remove" | "array_position" | "array_positions", [list, item, ..]) | ("array_prepend", [item, list]) | ("pondra_any" | "pondra_all", [item, list, ..]) => return self.holds(list, item, schema),
            ("array_replace", [list, from, to]) => {
                self.holds(list, from, schema);
                return self.holds(list, to, schema);
            }
            ("pondra_json_path" | "pondra_json_path_text" | "jsonb_exists_any" | "jsonb_exists_all" | "jsonb_delete_path", [_, path]) => {
                return self.is(path, DataType::new_list(DataType::Utf8, true));
            }
            ("pondra_uuids" | "pondra_jsons" | "pondra_jsonbs", [list, ..]) => return self.is(list, DataType::new_list(DataType::Utf8, true)), // (`$1::uuid[]`)
            ("make_interval", _) => {
                args.get(6).into_iter().for_each(|secs| self.is(secs, DataType::Float64));
                &[0, 1, 2, 3, 4, 5]
            }
            (n, [k]) if n.contains("advisory") => return self.is(k, DataType::Int64), // (`pg_advisory_lock($1)`: a bigint, as asyncpg and pgx tell it)
            (n, [_, _]) if n.contains("advisory") => &[0, 1],
            ("chr", _) => &[0],
            ("round" | "trunc" | "left" | "right" | "repeat" | "lpad" | "rpad" | "array_element", _) => &[1],
            ("substr", _) => &[1, 2],
            ("split_part", _) => &[2],
            _ => &[],
        };
        counts.iter().filter_map(|i| args.get(*i)).for_each(|e| self.is(e, DataType::Int32));
    }

    /// An INSERT's rows, `input`: DataFusion's projection of them into the table's columns, over the statement's own query.
    fn inserted(&mut self, input: &LogicalPlan) {
        let LogicalPlan::Projection(p) = input else { return };
        for (e, column) in p.expr.iter().zip(p.schema.fields()) {
            let mut from = e;
            if let Planned::Alias(a) = from {
                from = &a.expr;
            }
            if let Planned::Cast(c) = from {
                from = &c.expr;
            }
            if let Planned::Column(c) = from {
                if let Some(i) = p.input.schema().maybe_index_of_column(c) {
                    self.item(&p.input, i, column);
                }
            }
        }
    }

    /// Column `i` of `plan`'s rows is `f`: a query's item there, in each query of a UNION.
    fn item(&mut self, plan: &LogicalPlan, i: usize, f: &FieldRef) {
        match plan {
            LogicalPlan::Projection(p) => p.expr.get(i).into_iter().for_each(|e| self.as_field(e, f)),
            LogicalPlan::Union(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Distinct(_) | LogicalPlan::SubqueryAlias(_) => {
                plan.inputs().into_iter().for_each(|input| self.item(input, i, f));
            }
            _ => {}
        }
    }
}

/// The number less one of the parameter `e` is, under a name of its own or not.
fn number(e: &Planned) -> Option<usize> {
    match e {
        Planned::Placeholder(p) => p.id.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1),
        Planned::Alias(a) => number(&a.expr),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probed(sql: &str) -> Probes { probes(sql, crate::pg_types::one(sql).as_ref()) }

    /// A query is planned as it was sent; a write by what types its parameters: its rows, then each value it sets beside its
    /// column, what it returns and its WHERE, those with a parameter alone.
    #[test]
    fn a_write_is_probed_by_what_takes_its_parameters() {
        let texts = |sql: &str| probed(sql).texts;
        assert_eq!(texts("select  i from t where i = $1"), ["select  i from t where i = $1"], "as sent");
        assert_eq!(texts("INSERT INTO t (a, b) VALUES ($1, DEFAULT) RETURNING a"), ["INSERT INTO t (a, b) VALUES ($1, NULL)"]);
        assert_eq!(texts("INSERT INTO t AS x (a) VALUES ($1) ON CONFLICT (a) DO UPDATE SET b = x.b + $2, c = 1 WHERE x.c < $3 RETURNING a + $4"),
            ["INSERT INTO t (a) VALUES ($1)", "SELECT t.b = (coalesce(t.b, $2, NULL)) FROM t, t AS excluded WHERE t.c < $3", "SELECT coalesce(a, $4, NULL) FROM t"]);
        assert_eq!(texts("UPDATE s.t SET a = $1, (b, c) = ($2, 3), d = DEFAULT FROM u WHERE t.id = u.id"), ["SELECT t.a = ($1), t.b = ($2) FROM s.t, u"]);
        assert_eq!(texts("DELETE FROM t AS x USING u WHERE x.id = u.id AND u.n = $1"), ["SELECT 1 FROM t AS x, u WHERE x.id = u.id AND u.n = $1"]);
        assert_eq!(texts("WITH a AS (SELECT 1 AS id) UPDATE t SET b = $1 FROM a WHERE t.id = a.id"), ["WITH a AS (SELECT 1 AS id) SELECT t.b = ($1) FROM t, a"]);
        assert_eq!(texts("WITH a AS (INSERT INTO t (b) VALUES ($1) RETURNING id) SELECT id FROM a"), ["INSERT INTO t (b) VALUES ($1)"]);
        // (a WITH's parts, each under those before it, one that writes as the query of what it returns)
        assert_eq!(texts("WITH a AS (INSERT INTO t AS x (b) VALUES ($1) RETURNING x.id) SELECT id + $2 FROM a"),
            ["INSERT INTO t (b) VALUES ($1)", "WITH a AS (SELECT t.id FROM t) SELECT coalesce(id, $2, NULL) FROM a"]);
        assert_eq!(texts("WITH a AS (DELETE FROM t USING u WHERE t.id = u.id RETURNING t.id), n AS (SELECT id FROM a WHERE id > $1), w AS (UPDATE v SET k = 1) INSERT INTO log SELECT id, $2 FROM n"),
            ["WITH a AS (SELECT t.id FROM t, u), n AS (SELECT id FROM a WHERE id > $1) SELECT * FROM n",
             "INSERT INTO log WITH a AS (SELECT t.id FROM t, u), n AS (SELECT id FROM a WHERE id > $1) SELECT id, $2 FROM n"]);
        assert!(texts("UPDATE t SET a = 1").is_empty(), "nothing to type");
    }

    /// A list's parameter is planned as one of its values, and a row's as its columns'.
    #[test]
    fn a_lists_parameter_stands_as_one_of_its_values() {
        let read = |sql: &str| {
            let p = probed(sql);
            (p.texts, p.lists)
        };
        let worked = probed("SELECT t + $1, t - $2, iv * $3, t + $4 * iv FROM t");
        assert_eq!(worked.texts, ["SELECT coalesce(t, $1, NULL), coalesce(t, $2, NULL), coalesce(iv, $3, NULL), t + coalesce($4, iv, NULL) FROM t"]);
        assert_eq!(worked.worked, [(0, Op::Plus), (1, Op::Minus), (2, Op::Multiply), (3, Op::Multiply)]);
        assert_eq!(read("SELECT 1 FROM t WHERE a = ANY($2) AND b <> ALL($1)"), (vec!["SELECT 1 FROM t WHERE (a = $2) AND (b = $1)".to_string()], vec![1, 0]));
        assert_eq!(read("SELECT 1 FROM t WHERE a = ANY($1::int[])").1, Vec::<usize>::new(), "a cast says its own");
        assert_eq!(read("SELECT 1 FROM t WHERE s LIKE ANY ($1) OR s NOT ILIKE ALL ($2) OR s LIKE $3"), (vec!["SELECT 1 FROM t WHERE (s = ($1)) OR (s = $2) OR s LIKE $3".to_string()], vec![0, 1]));
        assert_eq!(read("SELECT 1 FROM t WHERE (a, b) > ($1, $2)").0, ["SELECT 1 FROM t WHERE ((a > $1) AND (b > $2))"]);
        assert_eq!(read("SELECT 1 FROM t WHERE (a, b) IN (($1, 2), (3, $2))").0, ["SELECT 1 FROM t WHERE ((((a = $1) AND (b = 2)) AND (a = 3)) AND (b = $2))"]);
    }

    /// What the tree says alone: a LIMIT's, an OFFSET's and a FETCH's counts; the parameters whose own type is an answer's, in a
    /// query's items, in a RETURNING's and either side of a division, and those an answer shows wherever they stand in it but
    /// beside what they are compared with; the lists; and those that are only an INSERT's rows.
    #[test]
    fn a_tree_says_where_each_parameter_stands() {
        let read = |sql: &str, is: fn(&Stands) -> bool| -> Vec<usize> {
            let stands = stands(&crate::pg_types::one(sql).expect(sql));
            stands.iter().enumerate().filter(|(_, s)| is(s)).map(|(i, _)| i).collect()
        };
        let (count, computed, shown, listed, row) = (|s: &Stands| s.count, |s: &Stands| s.computed, |s: &Stands| s.shown, |s: &Stands| s.listed, Stands::row);
        assert_eq!(read("SELECT i FROM t WHERE i + $1 > 2 LIMIT $2 OFFSET $3", count), [1, 2]);
        assert_eq!(read("SELECT i FROM (SELECT i FROM t LIMIT $1) x FETCH FIRST $2 ROWS ONLY", count), [0, 1]);
        assert_eq!(read("SELECT i FROM t WHERE i + $1 > 2 LIMIT $2 OFFSET $3", shown), [0usize; 0], "beside what it is compared with, or a count");
        assert_eq!(read("SELECT $1, i + $2, coalesce($3, i), length($4) FROM t", computed), [0, 1, 2]);
        assert_eq!(read("SELECT lag(i, $1, $2) OVER (ORDER BY i), nth_value($3, $4) OVER (ORDER BY i) FROM t", computed), [1, 2], "not how many rows away");
        assert_eq!(read("SELECT max($1), MIN($2) OVER (), round(n, $3), array_agg($4 ORDER BY i) FROM t HAVING max($5) > 1", computed), [0, 1, 3]);
        assert_eq!(read("SELECT $1, round($2, 2), CASE WHEN n > $3 THEN n END, n IN ($4, $5), $6 = ANY(l), sum(n) FILTER (WHERE n BETWEEN $7 AND 9) FROM t WHERE n = $8", shown), [0, 1]);
        assert_eq!(read("SELECT $1 FROM t WHERE n = $1", shown), [0], "in one of its places");
        assert_eq!(read("UPDATE t SET i = i + $1, n = $2 / 2", computed), [1]);
        assert_eq!(read("UPDATE t SET i = $1 RETURNING i + $2", computed), [1]);
        assert_eq!(read("INSERT INTO t (i) VALUES ($1) RETURNING $2", shown), [1]);
        assert_eq!(read("DELETE FROM t WHERE i = $1 RETURNING round($2, 1)", shown), [1]);
        assert_eq!(read("VALUES ($1), ($2)", computed), [0, 1], "a query's own rows");
        assert_eq!(read("INSERT INTO t (i, n, s) VALUES ($1, $2 + 1, $3), ($4, 1, $3) ON CONFLICT (i) DO UPDATE SET n = $4", row), [0, 2]);
        assert_eq!(read("INSERT INTO t (i, l) VALUES ($1, ARRAY['a']), ($2, $3)", row), [0, 1], "a list beside a list");
        assert_eq!(read("INSERT INTO t (i) SELECT x FROM (VALUES ($1)) v (x)", computed), [0]);
        assert_eq!(read("INSERT INTO t (i) SELECT unnest($1)", shown), [0]);
        assert_eq!(read("SELECT * FROM t JOIN unnest($1, $2::INT[]) u (x, y) ON t.i = u.x WHERE y = $3", computed), [0], "a cast says its own type");
        for sql in ["DELETE FROM t WHERE i = ANY($1)", "SELECT 1 FROM t WHERE tags @> $1", "SELECT tags && $1 FROM t", "SELECT 1 FROM t WHERE s LIKE ANY ($1)", "SELECT 1 FROM t WHERE s NOT ILIKE ALL ($1)"] {
            assert_eq!(read(sql, listed), [0], "{sql}");
        }
        assert!(stands(&crate::pg_types::one("SELECT $4294967295").unwrap()).is_empty(), "past what a Bind has");
    }
}
