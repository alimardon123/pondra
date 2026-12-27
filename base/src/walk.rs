//! Every walk of the SQL tree in the core goes through here, so the tree is compiled twice, once to read it and once
//! to change it, and not once per visitor (`tools/per_node_check.py` checks it).
//!
//! sqlparser's `Visit` and `VisitMut` are generic over the visitor, so each walk is compiled again for every
//! visitor type, and every closure or visitor struct is a type of its own: about 9,000 functions, each time.
//! Here a walk hands its visitor over as a `dyn` one that breaks with `()` (`Erased`: the visitor's own break is kept
//! beside the walk), so the tree is compiled once for each direction, whatever the break type (`ControlFlow<B>`; it was
//! once per break type, five trees of 66 to 96 K lines of IR each, step 16). A call through `dyn` costs a little per
//! node, which planning doesn't measure. Each hook is forwarded where sqlparser calls it, in sqlparser's order, so a
//! visitor does what it did before. sqlparser's other helpers (`visit_relations_mut`, `visit_statements(_mut)`) join
//! these here the day a module needs one.

use core::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, ObjectName, Query, Select, Statement, TableFactor, ValueWithSpan, Visit, VisitMut, Visitor, VisitorMut,
};

/// A visitor walked as `Visit` walks a tree: every hook is passed on to the visitor it holds, one that breaks with `()`.
pub(crate) struct Dyn<'a>(&'a mut dyn Visitor<Break = ()>);

impl Visitor for Dyn<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        self.0.pre_visit_query(query)
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        self.0.post_visit_query(query)
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.0.pre_visit_select(select)
    }

    fn post_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.0.post_visit_select(select)
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        self.0.pre_visit_relation(relation)
    }

    fn post_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        self.0.post_visit_relation(relation)
    }

    fn pre_visit_table_factor(&mut self, table_factor: &TableFactor) -> ControlFlow<()> {
        self.0.pre_visit_table_factor(table_factor)
    }

    fn post_visit_table_factor(&mut self, table_factor: &TableFactor) -> ControlFlow<()> {
        self.0.post_visit_table_factor(table_factor)
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.0.pre_visit_expr(expr)
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.0.post_visit_expr(expr)
    }

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        self.0.pre_visit_statement(statement)
    }

    fn post_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        self.0.post_visit_statement(statement)
    }

    fn pre_visit_value(&mut self, value: &ValueWithSpan) -> ControlFlow<()> {
        self.0.pre_visit_value(value)
    }

    fn post_visit_value(&mut self, value: &ValueWithSpan) -> ControlFlow<()> {
        self.0.post_visit_value(value)
    }
}

/// A mutable visitor walked as `VisitMut` walks a tree: every hook is passed on to the visitor it holds, one that breaks
/// with `()`.
pub(crate) struct DynMut<'a>(&'a mut dyn VisitorMut<Break = ()>);

impl VisitorMut for DynMut<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        self.0.pre_visit_query(query)
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        self.0.post_visit_query(query)
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        self.0.pre_visit_select(select)
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        self.0.post_visit_select(select)
    }

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        self.0.pre_visit_relation(relation)
    }

    fn post_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        self.0.post_visit_relation(relation)
    }

    fn pre_visit_table_factor(&mut self, table_factor: &mut TableFactor) -> ControlFlow<()> {
        self.0.pre_visit_table_factor(table_factor)
    }

    fn post_visit_table_factor(&mut self, table_factor: &mut TableFactor) -> ControlFlow<()> {
        self.0.post_visit_table_factor(table_factor)
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        self.0.pre_visit_expr(expr)
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        self.0.post_visit_expr(expr)
    }

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        self.0.pre_visit_statement(statement)
    }

    fn post_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        self.0.post_visit_statement(statement)
    }

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<()> {
        self.0.pre_visit_value(value)
    }

    fn post_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<()> {
        self.0.post_visit_value(value)
    }
}

/// A visitor of any break type as one that breaks with `()`: the walk stops where it did, and the break it gave is kept in
/// `broke`. Its hooks are compiled once per break type; the tree they're called from, once (`Dyn`).
struct Erased<'a, B> {
    v: &'a mut dyn Visitor<Break = B>,
    broke: Option<B>,
}

/// `Erased`'s, for a walk that may change the tree.
struct ErasedMut<'a, B> {
    v: &'a mut dyn VisitorMut<Break = B>,
    broke: Option<B>,
}

/// A hook's answer as a walk with no break type of its own takes it: a break kept in `broke`.
fn kept<B>(broke: &mut Option<B>, flow: ControlFlow<B>) -> ControlFlow<()> {
    match flow {
        ControlFlow::Continue(()) => ControlFlow::Continue(()),
        ControlFlow::Break(b) => {
            *broke = Some(b);
            ControlFlow::Break(())
        }
    }
}

/// Each hook of `Erased` (`ErasedMut`): the visitor's own, its break kept.
macro_rules! kept_hooks {
    ($($hook:ident($node:ty)),* $(,)?) => {
        $(fn $hook(&mut self, node: $node) -> ControlFlow<()> {
            kept(&mut self.broke, self.v.$hook(node))
        })*
    };
}

impl<B> Visitor for Erased<'_, B> {
    type Break = ();

    kept_hooks!(
        pre_visit_query(&Query), post_visit_query(&Query), pre_visit_select(&Select), post_visit_select(&Select),
        pre_visit_relation(&ObjectName), post_visit_relation(&ObjectName), pre_visit_table_factor(&TableFactor),
        post_visit_table_factor(&TableFactor), pre_visit_expr(&Expr), post_visit_expr(&Expr), pre_visit_statement(&Statement),
        post_visit_statement(&Statement), pre_visit_value(&ValueWithSpan), post_visit_value(&ValueWithSpan),
    );
}

impl<B> VisitorMut for ErasedMut<'_, B> {
    type Break = ();

    kept_hooks!(
        pre_visit_query(&mut Query), post_visit_query(&mut Query), pre_visit_select(&mut Select), post_visit_select(&mut Select),
        pre_visit_relation(&mut ObjectName), post_visit_relation(&mut ObjectName), pre_visit_table_factor(&mut TableFactor),
        post_visit_table_factor(&mut TableFactor), pre_visit_expr(&mut Expr), post_visit_expr(&mut Expr),
        pre_visit_statement(&mut Statement), post_visit_statement(&mut Statement), pre_visit_value(&mut ValueWithSpan),
        post_visit_value(&mut ValueWithSpan),
    );
}

/// Walks `node` with `v`: the one way a read-only walk of the tree is made.
pub fn visit<N: Visit, B>(node: &N, v: &mut dyn Visitor<Break = B>) -> ControlFlow<B> {
    let mut erased = Erased { v, broke: None };
    let _ = Visit::visit(node, &mut Dyn(&mut erased));
    erased.broke.map_or(ControlFlow::Continue(()), ControlFlow::Break)
}

/// Walks `node` with `v`, which may change it: the one way a mutable walk of the tree is made.
pub fn visit_mut<N: VisitMut, B>(node: &mut N, v: &mut dyn VisitorMut<Break = B>) -> ControlFlow<B> {
    let mut erased = ErasedMut { v, broke: None };
    let _ = VisitMut::visit(node, &mut DynMut(&mut erased));
    erased.broke.map_or(ControlFlow::Continue(()), ControlFlow::Break)
}

/// A part of a tree whose kind its walker isn't told (a function's body is a query or an expression), for a hook that is one `fn`.
pub trait Part {
    fn read(&self, v: &mut dyn Visitor<Break = anyhow::Error>) -> ControlFlow<anyhow::Error>;
    fn change(&mut self, v: &mut dyn VisitorMut<Break = anyhow::Error>) -> ControlFlow<anyhow::Error>;
}

impl<N: Visit + VisitMut> Part for N {
    fn read(&self, v: &mut dyn Visitor<Break = anyhow::Error>) -> ControlFlow<anyhow::Error> { visit(self, v) }
    fn change(&mut self, v: &mut dyn VisitorMut<Break = anyhow::Error>) -> ControlFlow<anyhow::Error> { visit_mut(self, v) }
}

/// The closure of `visit_relations` as a visitor. It is one type for each break type, whatever the closure is.
struct Relations<'a, E>(&'a mut dyn FnMut(&ObjectName) -> ControlFlow<E>);

impl<E> Visitor for Relations<'_, E> {
    type Break = E;

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<E> {
        (self.0)(relation)
    }
}

/// The closure of `visit_expressions` as a visitor (see `Relations`).
struct Expressions<'a, E>(&'a mut dyn FnMut(&Expr) -> ControlFlow<E>);

impl<E> Visitor for Expressions<'_, E> {
    type Break = E;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<E> {
        (self.0)(expr)
    }
}

/// The closure of `visit_expressions_mut` as a visitor (see `Relations`).
struct ExpressionsMut<'a, E>(&'a mut dyn FnMut(&mut Expr) -> ControlFlow<E>);

impl<E> VisitorMut for ExpressionsMut<'_, E> {
    type Break = E;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<E> {
        (self.0)(expr)
    }
}

/// sqlparser's `visit_relations`: `f` sees each relation (table name) before its children, until it breaks.
pub fn visit_relations<V, E, F>(v: &V, mut f: F) -> ControlFlow<E>
where
    V: Visit,
    F: FnMut(&ObjectName) -> ControlFlow<E>,
{
    visit(v, &mut Relations(&mut f))
}

/// sqlparser's `visit_expressions`: `f` sees each expression before its children, until it breaks.
pub fn visit_expressions<V, E, F>(v: &V, mut f: F) -> ControlFlow<E>
where
    V: Visit,
    F: FnMut(&Expr) -> ControlFlow<E>,
{
    visit(v, &mut Expressions(&mut f))
}

/// sqlparser's `visit_expressions_mut`: `f` may change each expression, after its children, until it breaks.
pub fn visit_expressions_mut<V, E, F>(v: &mut V, mut f: F) -> ControlFlow<E>
where
    V: VisitMut,
    F: FnMut(&mut Expr) -> ControlFlow<E>,
{
    visit_mut(v, &mut ExpressionsMut(&mut f))
}
