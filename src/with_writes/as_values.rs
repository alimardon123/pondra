//! The rows of a step written into the UPDATE or DELETE after it, as values (ADR-166): a job queue's `UPDATE jobs … FROM next
//! WHERE jobs.id = next.id` is then the change of a few keys that it is, which needs no plan (`txn::point_change`), where
//! planning a join with the step's rows took ten times as long.

use crate::text::{ident, object};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Expr, Ident, ObjectName, Query, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor, UpdateTableFromKind, Visitor, VisitorMut};
use std::ops::ControlFlow;

/// The most rows written so: of more, a plan costs little beside what they are read for, and a column that isn't the key's is asked
/// of a longer list no faster than of a join.
const FEW: usize = 100;

/// The rows bound for a statement, by name (`query::SENT`).
type Bound = [(String, Vec<RecordBatch>)];

/// `sql`, an UPDATE or a DELETE, with the rows of `sent` that its WHERE asks for a column of alone written in it. Its answer is the same. None: it asks for
/// none so, or for more of them than their values.
pub(super) fn written(sql: &str, sent: &Bound) -> Option<String> {
    if !sent.iter().any(|(_, rows)| rows.iter().map(|b| b.num_rows()).sum::<usize>() <= FEW) {
        return None;
    }
    let mut stmt = crate::pg_types::one(sql)?;
    let write = match &mut stmt {
        Statement::Query(q) if q.with.is_none() => match &mut *q.body {
            SetExpr::Update(s) | SetExpr::Delete(s) => s,
            _ => return None,
        },
        s => s,
    };
    let joined = beside(write, sent);
    let filter = match write {
        Statement::Update(u) => u.selection.as_mut(),
        Statement::Delete(d) => d.selection.as_mut(),
        _ => return None,
    };
    let mut lists = Lists { sent, any: false };
    if let Some(f) = filter {
        let _ = crate::walk::visit_mut(f, &mut lists);
    }
    (joined || lists.any).then(|| crate::text::sql(&stmt))
}

/// `x IN (SELECT c FROM next)` as `x IN (1, 2)`, and `x = (SELECT c FROM next)` as `x = 1`, in a WHERE.
struct Lists<'a> {
    sent: &'a Bound,
    any: bool,
}

impl VisitorMut for Lists<'_> {
    type Break = ();

    /// (a WITH of its own may give a name another meaning)
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> { if q.with.is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }

    /// (`= ANY (SELECT …)` asks for a list, which one value isn't)
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> { if matches!(e, Expr::AnyOp { .. } | Expr::AllOp { .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let as_values = match e {
            Expr::InSubquery { expr, subquery, negated } => selected(subquery, self.sent).filter(|v| !v.is_empty()).map(|list| Expr::InList { expr: expr.clone(), list, negated: *negated }),
            // (of two rows and more it is refused as it runs: 21000)
            Expr::Subquery(q) => selected(q, self.sent).filter(|v| v.len() < 2).map(|mut v| match v.pop() {
                // (in the parentheses the subquery had: `-7::text` is no number's text)
                Some(v) if v.to_string().starts_with('-') => Expr::Nested(Box::new(v)),
                v => v.unwrap_or(Expr::Value(ast::Value::Null.into())),
            }),
            _ => None,
        };
        if let Some(values) = as_values {
            (*e, self.any) = (values, true);
        }
        ControlFlow::Continue(())
    }
}

/// The values `q` reads, where it is no more than one column of a step's rows.
fn selected(q: &Query, sent: &Bound) -> Option<Vec<Expr>> {
    let SetExpr::Select(s) = &*q.body else { return None };
    let ([from], [item]) = (s.from.as_slice(), s.projection.as_slice()) else { return None };
    let TableFactor::Table { name, .. } = &from.relation else { return None };
    let (rows, columns) = found(name, sent)?;
    let column = match item {
        SelectItem::Wildcard(_) if columns.len() == 1 => 0,
        SelectItem::UnnamedExpr(Expr::Identifier(c)) => columns.iter().position(|n| *n == ident(c))?,
        _ => return None,
    };
    // (told by its whole text, so that whatever else a query may have is left to the engine)
    (q.to_string() == format!("SELECT {item} FROM {name}")).then(|| values(rows, column)).flatten()
}

/// The rows bound as `name`, and their columns' names.
fn found<'a>(name: &ObjectName, sent: &'a Bound) -> Option<(&'a [RecordBatch], Vec<String>)> {
    let name = object(name);
    let (_, rows) = sent.iter().rev().find(|(n, _)| *n == name)?;
    Some((rows, rows.first()?.schema().fields().iter().map(|f| f.name().clone()).collect()))
}

/// Column `c` of `rows` as SQL's values, each of its type. None: too many, or of a type whose text may be read as another value.
fn values(rows: &[RecordBatch], c: usize) -> Option<Vec<Expr>> {
    if rows.iter().map(|b| b.num_rows()).sum::<usize>() > FEW {
        return None;
    }
    let mut out = vec![];
    for b in rows {
        let (schema, column) = (b.schema(), b.column(c));
        let of = crate::column_types::of(schema.field(c)).map(|t| t.name);
        let number = matches!(column.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64) && of.is_none();
        let text = matches!(column.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) && matches!(of, None | Some("uuid"));
        if !number && !text {
            return None;
        }
        let as_type = if number { DataType::Int64 } else { DataType::Utf8 };
        let column = datafusion::arrow::compute::cast(column, &as_type).ok()?;
        for i in 0..column.len() {
            out.push(match (column.is_null(i), number) {
                (true, _) => Expr::Value(ast::Value::Null.into()),
                (_, true) => Expr::Value(ast::Value::Number(column.as_primitive::<Int64Type>().value(i).to_string(), false).into()),
                _ => crate::text::cast(Expr::Value(ast::Value::SingleQuotedString(column.as_string::<i32>().value(i).to_string()).into()), ast::DataType::Text),
            });
        }
    }
    Some(out)
}

/// Takes a step's rows out of `write`'s FROM or USING, where they are all it holds and the WHERE compares one of their columns
/// with one of the table's (`WHERE jobs.id = next.id`) and nothing else in the statement names them: the condition is `jobs.id IN (…)` then.
fn beside(write: &mut Statement, sent: &Bound) -> bool { beside_of(write, sent).unwrap_or(false) }

fn beside_of(write: &mut Statement, sent: &Bound) -> Option<bool> {
    let from = match &*write {
        Statement::Update(u) => match u.from.as_ref()? { UpdateTableFromKind::AfterSet(from) => from, _ => return None },
        Statement::Delete(d) => d.using.as_ref()?,
        _ => return None,
    };
    let [one] = from.as_slice() else { return None };
    let TableFactor::Table { name, alias, .. } = &one.relation else { return None };
    let (rows, columns) = found(name, sent)?;
    let called = alias.as_ref().map_or_else(|| object(name), |a| ident(&a.name));
    let (whole, plain) = (one.to_string(), alias.as_ref().map_or_else(|| name.to_string(), |a| format!("{name} {}{}", if a.explicit { "AS " } else { "" }, a.name)));
    if whole != plain {
        return None; // (a column list, a sample, a join)
    }
    let theirs = |e: &Expr| match e {
        Expr::CompoundIdentifier(parts) => match parts.as_slice() { [t, c] if ident(t) == called => columns.iter().position(|n| *n == ident(c)), _ => None },
        _ => None,
    };
    let mut changed = write.clone();
    let filter = match &mut changed {
        Statement::Update(u) => {
            u.from = None;
            u.selection.as_mut()?
        }
        Statement::Delete(d) => {
            d.using = None;
            d.selection.as_mut()?
        }
        _ => return None,
    };
    let conjunct = conjunct(filter, &|e| matches!(e, Expr::BinaryOp { left, op: BinaryOperator::Eq, right } if theirs(left).is_some() != theirs(right).is_some()))?;
    let Expr::BinaryOp { left, right, .. } = &*conjunct else { return None };
    let (ours, column) = match (theirs(left), theirs(right)) {
        (Some(c), None) => (right.clone(), c),
        (None, Some(c)) => (left.clone(), c),
        _ => return None,
    };
    let mut list = values(rows, column)?;
    if list.is_empty() {
        list.push(Expr::Value(ast::Value::Null.into())); // (no rows to meet: none does)
    }
    *conjunct = Expr::InList { expr: ours, list, negated: false };
    let mut named = Named { called: &called, columns: &columns };
    if crate::walk::visit(&changed, &mut named).is_break() || returned(&changed).iter().any(|i| shows(i, &called)) {
        return None;
    }
    *write = changed;
    Some(true)
}

/// The first condition of `filter`, all of which are to be met, that `is` says.
fn conjunct<'a>(filter: &'a mut Expr, is: &dyn Fn(&Expr) -> bool) -> Option<&'a mut Expr> {
    let mut at = filter;
    loop {
        if is(at) {
            return Some(at);
        }
        at = match at {
            Expr::Nested(e) => e,
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => match conjunct(right, is) {
                Some(found) => return Some(found),
                None => left,
            },
            _ => return None,
        };
    }
}

fn returned(write: &Statement) -> &[SelectItem] {
    match write {
        Statement::Update(u) => u.returning.as_deref(),
        Statement::Delete(d) => d.returning.as_deref(),
        _ => None,
    }
    .unwrap_or_default()
}

/// Does a RETURNING's item show the rows called `called` too (`*`, `next.*`)?
fn shows(item: &SelectItem, called: &str) -> bool {
    match item {
        SelectItem::Wildcard(_) => true,
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) => object(n) == called,
        _ => false,
    }
}

/// Breaks at a name of the rows called `called`: theirs, or one of their columns', which may mean theirs.
struct Named<'a> {
    called: &'a str,
    columns: &'a [String],
}

impl Named<'_> {
    fn of(&self, name: &Ident) -> bool {
        let name = ident(name);
        name == self.called || self.columns.contains(&name)
    }
}

impl Visitor for Named<'_> {
    type Break = ();

    fn pre_visit_relation(&mut self, r: &ObjectName) -> ControlFlow<()> { if object(r) == self.called { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        let theirs = match e {
            Expr::Identifier(c) => self.of(c),
            Expr::CompoundIdentifier(parts) => parts.first().is_some_and(|t| ident(t) == self.called),
            _ => false,
        };
        if theirs { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use std::sync::Arc;

    /// A step's rows in the statement after it: written in where they are all it asks of them, and left to the engine where anything
    /// else in it may mean them.
    #[test]
    fn a_steps_rows_are_written_in_as_values() {
        let batch = |of: Vec<(&str, ArrayRef)>| vec![RecordBatch::try_from_iter_with_nullable(of.into_iter().map(|(n, a)| (n, a, true))).unwrap()];
        let ids = |v: Vec<Option<i64>>| -> ArrayRef { Arc::new(Int64Array::from(v)) };
        let sent = vec![
            ("next".to_string(), batch(vec![("id", ids(vec![Some(4), None, Some(-7)])), ("k", Arc::new(StringArray::from(vec!["a", "it's", "c"])))])),
            ("one".to_string(), batch(vec![("id", ids(vec![Some(4)]))])),
            ("minus".to_string(), batch(vec![("id", ids(vec![Some(-7)]))])),
            ("empty".to_string(), batch(vec![("id", ids(vec![]))])),
            ("half".to_string(), batch(vec![("id", Arc::new(Float64Array::from(vec![0.5])))])),
            ("many".to_string(), batch(vec![("id", ids((0..200).map(Some).collect()))])),
        ];
        for (sql, wanted) in [
            ("UPDATE jobs SET state = 'on' FROM next WHERE jobs.id = next.id RETURNING jobs.*", "UPDATE jobs SET state = 'on' WHERE jobs.id IN (4, NULL, -7) RETURNING jobs.*"),
            ("UPDATE jobs AS j SET n = j.n + 1 FROM next AS x WHERE x.k = j.k AND j.state = 'new' RETURNING j.id", "UPDATE jobs AS j SET n = j.n + 1 WHERE j.k IN (CAST('a' AS TEXT), CAST('it''s' AS TEXT), CAST('c' AS TEXT)) AND j.state = 'new' RETURNING j.id"),
            ("DELETE FROM jobs USING one WHERE (jobs.a > 1 AND job = one.id)", "DELETE FROM jobs WHERE (jobs.a > 1 AND job IN (4))"),
            ("DELETE FROM jobs USING empty WHERE jobs.id = empty.id RETURNING *, jobs.id", "same"),
            ("DELETE FROM jobs USING empty WHERE jobs.id = empty.id RETURNING jobs.id", "DELETE FROM jobs WHERE jobs.id IN (NULL) RETURNING jobs.id"),
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT id FROM next) AND b NOT IN (SELECT * FROM one)", "UPDATE jobs SET a = 1 WHERE id IN (4, NULL, -7) AND b NOT IN (4)"),
            ("UPDATE jobs SET a = 1 WHERE id = (SELECT * FROM one) OR id = (SELECT id FROM empty)", "UPDATE jobs SET a = 1 WHERE id = 4 OR id = NULL"),
            ("UPDATE jobs SET a = 1 WHERE b = (SELECT id FROM minus)::TEXT", "UPDATE jobs SET a = 1 WHERE b = (-7)::TEXT"),
            // (what else in it names them, or may)
            ("UPDATE jobs SET state = next.k FROM next WHERE jobs.id = next.id", "same"),
            ("UPDATE jobs SET a = k FROM next WHERE jobs.id = next.id", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.id RETURNING *", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.id RETURNING next.*", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.id AND jobs.k = next.k", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.id AND EXISTS (SELECT 1 FROM next WHERE a > 1)", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.id OR jobs.a = 2", "same"),
            ("UPDATE jobs SET a = 1 FROM next, one WHERE jobs.id = next.id", "same"),
            ("UPDATE jobs SET a = 1 FROM next JOIN one ON true WHERE jobs.id = next.id", "same"),
            ("UPDATE jobs SET a = 1 FROM next AS n (x) WHERE jobs.id = n.x", "same"),
            ("UPDATE jobs SET a = 1 FROM s.next WHERE jobs.id = next.id", "same"),
            ("UPDATE jobs SET a = 1 FROM next WHERE jobs.id = next.nope", "same"),
            // (another query than a column of theirs; more rows than one; none, whose NOT IN is true)
            ("UPDATE jobs SET a = 1 WHERE id = (SELECT id FROM next)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id NOT IN (SELECT id FROM empty)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT id FROM next WHERE id > 1)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT id FROM next LIMIT 1)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT * FROM next)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id = ANY (SELECT id FROM one)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id IN (WITH next AS (SELECT 1 AS id) SELECT id FROM next)", "same"),
            ("UPDATE jobs SET a = (SELECT id FROM one)", "same"),
            ("SELECT * FROM jobs WHERE id IN (SELECT id FROM next)", "same"),
            // (a type whose text may be another value's, and too many)
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT id FROM half)", "same"),
            ("UPDATE jobs SET a = 1 WHERE id IN (SELECT id FROM many)", "same"),
        ] {
            assert_eq!(written(sql, &sent).as_deref().unwrap_or("same"), wanted, "{sql}");
        }
    }
}
