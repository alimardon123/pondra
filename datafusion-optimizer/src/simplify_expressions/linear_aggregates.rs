// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-099.

//! Simplification to refactor multiple aggregate functions to use the same aggregate function

use arrow::datatypes::DataType;
use datafusion_common::{DFSchema, HashMap, Result};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::{BinaryExpr, Expr, ExprSchemable, cast};
use datafusion_expr_common::operator::Operator;

/// Threshold of the number of aggregates that share similar arguments before
/// triggering rewrite.
///
/// There is a threshold because the canonical SUM rewrite described in
/// [`AggregateUDFImpl::simplify_expr_op_literal`] actually results in more
/// aggregates (2) for each original aggregate. It is important that CSE then
/// eliminate them.
///
/// [`AggregateUDFImpl::simplify_expr_op_literal`]: datafusion_expr::AggregateUDFImpl::simplify_expr_op_literal
const DUPLICATE_THRESHOLD: usize = 2;

/// Rewrites multiple aggregate expressions that have a common linear component
/// into multiple aggregate expressions that share that common component.
///
/// For example, rewrites patterns such as
/// * `SUM(x + 1), SUM(x + 2), ...`
///
/// Into
/// * `SUM(x) + 1 * COUNT(x), SUM(x) + 2 * COUNT(x), ...`
///
/// See the background [`AggregateUDFImpl::simplify_expr_op_literal`] for details.
///
/// Returns `true` if any of the arguments are rewritten (modified), `false`
/// otherwise.
///
/// ## Design goals:
/// 1. Keep the aggregate specific logic out of the optimizer (can't depend directly on SUM)
/// 2. Optimize for the case that this rewrite will not apply (it almost never does)
///
/// [`AggregateUDFImpl::simplify_expr_op_literal`]: datafusion_expr::AggregateUDFImpl::simplify_expr_op_literal
pub(super) fn rewrite_multiple_linear_aggregates(
    agg_expr: &mut [Expr],
    input: &DFSchema,
) -> Result<bool> {
    // map <expr>: count of expressions that have a common argument
    let mut common_args = HashMap::new();

    // First pass -- figure out any aggregates that can be split and have common
    // expressions.
    for agg in agg_expr.iter() {
        if let Some((agg_function, of, _)) = linear(agg, input)? {
            *common_args.entry((&agg_function.func, of)).or_insert(0) += 1;
        }
    }

    // (agg_index, new_expr)
    let mut new_aggs = vec![];

    // Second pass, actually rewrite any aggregates that have a common
    // expression and enough duplicates.
    for (idx, agg) in agg_expr.iter().enumerate() {
        let Some((agg_function, of, Some(expr_literal))) = linear(agg, input)? else {
            continue;
        };

        // Not enough common expressions to make it worth rewriting
        let common = (&agg_function.func, of);
        if common_args.get(&common).unwrap_or(&0) < &DUPLICATE_THRESHOLD
            || !sums_alone(&expr_literal, input)?
        {
            continue;
        }

        if let Some(new_agg_function) = agg_function.func.simplify_expr_op_literal(
            agg_function,
            expr_literal.expr(),
            expr_literal.op(),
            expr_literal.lit(),
            expr_literal.arg_is_left(),
        )? {
            // (a DECIMAL's sum put together of its parts may have more digits)
            let (was, now) = (agg.get_type(input)?, new_agg_function.get_type(input)?);
            new_aggs.push((
                idx,
                if was == now {
                    new_agg_function
                } else {
                    cast(new_agg_function, was)
                },
            ));
        }
    }

    if new_aggs.is_empty() {
        return Ok(false);
    }

    // Otherwise replace the aggregate expressions
    drop(common_args); // release borrow
    for (idx, new_agg) in new_aggs {
        if let Expr::Alias(alias) = &mut agg_expr[idx] {
            *alias.expr = new_agg;
            continue;
        }
        let orig_name = agg_expr[idx].name_for_alias()?;
        agg_expr[idx] = new_agg.alias_if_changed(orig_name)?
    }

    Ok(true)
}

/// The aggregate that `expr` is, what it is of, and the constant beside that, where the
/// rewrite may take it or count it.
///
/// A DECIMAL's `sum(x)` counts beside `sum(x + 1)`, which has the sum already, and so does
/// one under the name that a pass before gave it as it wrote its argument anew. Another
/// type's don't: a sum put together of its parts isn't always what it is added up row by
/// row (a DOUBLE's last digit, a BIGINT past its range on the way), so an answer would
/// change with the sums beside it.
fn linear<'a>(
    expr: &'a Expr,
    input: &DFSchema,
) -> Result<Option<(&'a AggregateFunction, &'a Expr, Option<ExprLiteral<'a>>)>> {
    let (function, renamed) = match expr {
        Expr::AggregateFunction(function) => (function, false),
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::AggregateFunction(function) => (function, true),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    let Some(arg) = candidate_linear_param(&function.params) else {
        return Ok(None);
    };
    let literal = ExprLiteral::try_new(arg);
    let of = literal.as_ref().map_or(arg, |literal| literal.expr());
    let adds_exactly = || {
        of.get_type(input)
            .map(|t| matches!(t, DataType::Decimal128(..)))
    };
    Ok(match (literal.is_none() || renamed) && !adds_exactly()? {
        true => None,
        false => Some((function, of, literal)),
    })
}

/// Whether a DECIMAL argument's own sum stays within 38 digits, however many rows it is
/// of: `sum(x - c)` may where `sum(x)`, written with as many places, doesn't.
fn sums_alone(of: &ExprLiteral, input: &DFSchema) -> Result<bool> {
    let DataType::Decimal128(digits, places) = of.expr().get_type(input)? else {
        return Ok(true);
    };
    let more = match of.lit().get_type(input)? {
        DataType::Decimal128(_, wanted) => (wanted as i16 - places as i16).max(0),
        _ => 0,
    };
    Ok(digits as i16 + more <= 20) // (and 10^18 rows)
}

/// Returns Some(&Expr) with the single argument if this is a suitable candidate
/// for the  linear rewrite
fn candidate_linear_param(params: &AggregateFunctionParams) -> Option<&Expr> {
    // Explicitly destructure to ensure we check all relevant fields
    let AggregateFunctionParams {
        args,
        distinct,
        filter,
        order_by,
        null_treatment,
    } = params;

    // Disqualify anything "non standard"
    if *distinct
        || filter.is_some()
        || !order_by.is_empty()
        || null_treatment.is_some()
        || args.len() != 1
    {
        return None;
    }
    let arg = args.first()?;
    if arg.is_volatile() {
        return None;
    };
    Some(arg)
}

/// A view into a [`Expr::BinaryExpr`]  that is arbitrary expression and a
/// literal
///
/// This is an enum to distinguish the direction of the operator arguments
#[derive(Debug, Clone)]
pub enum ExprLiteral<'a> {
    /// if the expression is `<arg> <op> <lit>`
    ArgOpLit {
        arg: &'a Expr,
        op: Operator,
        lit: &'a Expr,
    },
    /// if the expression is `<lit> <op> <arg>`
    LitOpArg {
        lit: &'a Expr,
        op: Operator,
        arg: &'a Expr,
    },
}

impl<'a> ExprLiteral<'a> {
    /// Try and split the Expr into its parts
    fn try_new(expr: &'a Expr) -> Option<Self> {
        match expr {
            // <lit> <op> <expr>
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if matches!(left.as_ref(), Expr::Literal(..)) =>
            {
                Some(Self::LitOpArg {
                    arg: right,
                    lit: left,
                    op: *op,
                })
            }

            // <expr> + <lit>
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if matches!(right.as_ref(), Expr::Literal(..)) =>
            {
                Some(Self::ArgOpLit {
                    arg: left,
                    lit: right,
                    op: *op,
                })
            }
            _ => None,
        }
    }

    fn expr(&self) -> &'a Expr {
        match self {
            Self::ArgOpLit { arg, .. } => arg,
            Self::LitOpArg { arg, .. } => arg,
        }
    }

    fn lit(&self) -> &'a Expr {
        match self {
            Self::ArgOpLit { lit, .. } => lit,
            Self::LitOpArg { lit, .. } => lit,
        }
    }

    fn op(&self) -> Operator {
        match self {
            Self::ArgOpLit { op, .. } => *op,
            Self::LitOpArg { op, .. } => *op,
        }
    }

    fn arg_is_left(&self) -> bool {
        matches!(self, Self::ArgOpLit { .. })
    }
}
