//! `x op ANY(list)` and `x op ALL(list)` over a list (not a subquery's rows), as Postgres and DuckDB answer them: ANY is true
//! where one item compares true, ALL false where one compares false, and else NULL where x or an item is NULL, so `NOT (x =
//! ANY(l))` keeps no row that a NULL in l leaves open. An empty list is false for ANY and true for ALL, a NULL list NULL.
//! The operator is the third argument: a comparison, or LIKE and ILIKE. DataFusion wrote `x = ANY(l)` as `array_has(l, x)`,
//! which passes a NULL item over, and refused a list whose items' type isn't exactly x's.
use crate::codes::coded;
use crate::order_keys::{keyed, keys};
use crate::united::{items, listed};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Datum, ListArray, Scalar, UInt32Array};
use datafusion::arrow::compute::kernels::boolean::{and_kleene, or_kleene};
use datafusion::arrow::compute::kernels::cmp;
use datafusion::arrow::compute::{ilike, like, nilike, nlike, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// `pondra_any(x, list, op)` and `pondra_all(x, list, op)`.
pub fn functions() -> [ScalarUDF; 2] { [false, true].map(|all| ScalarUDF::new_from_impl(Of { all, signature: Signature::user_defined(Volatility::Immutable) })) }

#[derive(Debug, PartialEq, Eq, Hash)]
struct Of {
    all: bool,
    signature: Signature,
}

fn text(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }

impl ScalarUDFImpl for Of {
    fn name(&self) -> &str { if self.all { "pondra_all" } else { "pondra_any" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }

    /// x and the items as the one type they unite as. A text is read as the other's type: `'2024-01-01' = ANY(dates)`, and a
    /// driver's `id = ANY('{1,2}')`.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [x, list, _] = types else { return Err(refused(&format!("{} takes a value, a list and an operator", self.name()))) };
        let item = match list {
            t if text(t) => x.clone(),
            DataType::Null => x.clone(),
            t => match items(t) {
                Some(f) => f.data_type().clone(),
                None => return Err(datafusion::common::DataFusionError::External(coded("42809", format!("op ANY/ALL (array) requires array on right side, not {t}")).into())),
            },
        };
        let of = |t: &DataType| vec![t.clone(), DataType::new_list(t.clone(), true), DataType::Utf8];
        let address = |t: &DataType| matches!(t, DataType::FixedSizeBinary(crate::type_names::INET_BYTES));
        // (an INET beside a text: `column_sql::among` reads the text, which no cast of DataFusion's does)
        if address(x) && (text(list) || text(&item)) || text(x) && address(&item) {
            return Ok(types.to_vec());
        }
        Ok(match (text(x), text(&item)) {
            (true, true) => of(&DataType::Utf8),
            (true, false) if !item.is_null() => of(&item),
            (false, true) if !x.is_null() => of(x),
            _ => match listed(&DataType::new_list(item.clone(), true), x) {
                Some([list, one]) => vec![one, list, DataType::Utf8],
                None => return Err(refused(&format!("operator does not exist: {x} and an array of {item}"))),
            },
        })
    }

    /// `x = ANY([1, 2])` as `x IN (1, 2)`, and `x <> ALL([1, 2])` as `x NOT IN (1, 2)`, which a key's search and a file's
    /// statistics read, and which have the same NULLs. A type whose values compare by a key isn't IN's (`order_keys`).
    fn simplify(&self, mut args: Vec<Expr>, _: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let list = match (args.get(1), args.get(2).and_then(operator)) {
            (Some(Expr::Literal(ScalarValue::List(l), _)), Some(op)) if op == if self.all { "<>" } else { "=" } => l.clone(),
            _ => return Ok(ExprSimplifyResult::Original(args)),
        };
        if list.is_null(0) {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(ScalarValue::Boolean(None), None)));
        }
        let items = list.value(0);
        if items.is_empty() {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(ScalarValue::Boolean(Some(self.all)), None)));
        }
        if items.data_type().is_nested() || items.data_type().is_floating() || keyed(items.data_type()) {
            return Ok(ExprSimplifyResult::Original(args));
        }
        let items = (0..items.len()).map(|i| Ok(Expr::Literal(ScalarValue::try_from_array(&items, i)?, None))).collect::<Result<Vec<_>>>()?;
        Ok(ExprSimplifyResult::Simplified(Expr::InList(InList::new(Box::new(args.swap_remove(0)), items, self.all))))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        crate::columnar::answered(args, |args| {
            let ColumnarValue::Scalar(op) = &args.args[2] else { return Err(refused("the operator before ANY or ALL is written in the query")) };
            let op = op.try_as_str().flatten().unwrap_or_default();
            let x = keys_for(op, &args.args[0].to_array(args.number_rows)?)?;
            Ok(Arc::new(match &args.args[1] {
                // (one list for every row: an item at a time over the whole column, no copy of the list a row)
                ColumnarValue::Scalar(l) => self.constant(&x, &l.to_array()?, op)?,
                ColumnarValue::Array(l) => self.column(&x, l.as_list::<i32>(), op)?,
            }) as ArrayRef)
        })
    }
}

impl Of {
    fn constant(&self, x: &ArrayRef, list: &ArrayRef, op: &str) -> Result<BooleanArray> {
        let list = list.as_list::<i32>();
        if list.is_null(0) {
            return Ok(BooleanArray::new_null(x.len()));
        }
        let items = keys_for(op, &list.value(0))?;
        let mut answer = BooleanArray::from(vec![self.all; x.len()]);
        for i in 0..items.len() {
            let one = compared(op, x, &Scalar::new(items.slice(i, 1)))?;
            answer = if self.all { and_kleene(&answer, &one)? } else { or_kleene(&answer, &one)? };
        }
        Ok(answer)
    }

    fn column(&self, x: &ArrayRef, list: &ListArray, op: &str) -> Result<BooleanArray> {
        let offsets = list.offsets();
        let (first, last) = (offsets[0] as usize, offsets[offsets.len() - 1] as usize);
        let rows = UInt32Array::from_iter_values((0..list.len()).flat_map(|i| std::iter::repeat_n(i as u32, (offsets[i + 1] - offsets[i]) as usize)));
        let items = keys_for(op, &list.values().slice(first, last - first))?;
        let each = compared(op, &take(x, &rows, None)?, &items)?;
        Ok((0..list.len()).map(|i| {
            if list.is_null(i) {
                return None;
            }
            let mut open = false;
            for j in offsets[i] as usize - first..offsets[i + 1] as usize - first {
                match each.is_valid(j) {
                    true if each.value(j) != self.all => return Some(!self.all),
                    true => {}
                    false => open = true,
                }
            }
            (!open).then_some(self.all)
        }).collect())
    }
}

/// The operator an expression names.
fn operator(e: &Expr) -> Option<&str> { if let Expr::Literal(v, _) = e { v.try_as_str().flatten() } else { None } }

/// The values as `op` compares them: their keys (`order_keys`), or their text for LIKE.
fn keys_for(op: &str, a: &ArrayRef) -> Result<ArrayRef> { if op.ends_with("like") { Ok(a.clone()) } else { keys(a) } }

fn compared(op: &str, x: &dyn Datum, item: &dyn Datum) -> Result<BooleanArray> {
    Ok(match op {
        "=" => cmp::eq(x, item)?,
        "<>" => cmp::neq(x, item)?,
        "<" => cmp::lt(x, item)?,
        "<=" => cmp::lt_eq(x, item)?,
        ">" => cmp::gt(x, item)?,
        ">=" => cmp::gt_eq(x, item)?,
        "like" => like(x, item)?,
        "not like" => nlike(x, item)?,
        "ilike" => ilike(x, item)?,
        "not ilike" => nilike(x, item)?,
        op => return Err(refused(&format!("{op} ANY and {op} ALL over a list aren't supported: =, <>, <, <=, >, >=, LIKE and ILIKE are"))),
    })
}

fn refused(words: &str) -> datafusion::common::DataFusionError { datafusion::common::DataFusionError::External(coded("42883", words).into()) }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Int32Type};

    fn asked(all: bool, x: ArrayRef, list: ColumnarValue, op: &str) -> Vec<Option<bool>> {
        let n = x.len();
        let f = &functions()[all as usize];
        let args = vec![ColumnarValue::Array(x), list, ColumnarValue::Scalar(ScalarValue::from(op))];
        let arg_fields = args.iter().map(|a| Arc::new(Field::new("a", a.data_type(), true))).collect();
        let args = ScalarFunctionArgs { args, arg_fields, number_rows: n, return_field: Arc::new(Field::new("r", DataType::Boolean, true)), config_options: Default::default() };
        f.invoke_with_args(args).unwrap().into_array(n).unwrap().as_boolean().iter().collect()
    }

    /// Each row of a column of lists, and of the same list as a constant, against Postgres's answers.
    #[test]
    fn a_null_leaves_it_open_unless_another_item_decides() {
        let rows = [Some(vec![Some(1), None]), Some(vec![Some(1), None]), Some(vec![]), None, Some(vec![Some(1), Some(2)]), Some(vec![Some(3)])];
        let x: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(4), Some(4), None, Some(2)]));
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows.clone()));
        for (all, op, want) in [
            (false, "=", [Some(true), None, Some(false), None, None, Some(false)]),
            (false, "<>", [None, Some(true), Some(false), None, None, Some(true)]),
            (false, "<", [None, None, Some(false), None, None, Some(true)]),
            (false, ">=", [Some(true), Some(true), Some(false), None, None, Some(false)]),
            (true, "=", [None, Some(false), Some(true), None, None, Some(false)]),
            (true, "<>", [Some(false), None, Some(true), None, None, Some(true)]),
            (true, "<=", [None, Some(false), Some(true), None, None, Some(true)]),
        ] {
            assert_eq!(asked(all, x.clone(), ColumnarValue::Array(lists.clone()), op), want, "{op} all={all}");
            assert_eq!(asked(all, x.slice(1, 4), ColumnarValue::Array(lists.slice(1, 4)), op), want[1..5], "a slice: {op} all={all}");
            for (i, row) in rows.iter().enumerate() {
                let one = ScalarValue::try_from_array(&(Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([row.clone()])) as ArrayRef), 0).unwrap();
                let x = datafusion::arrow::compute::concat(&[&x.slice(i, 1), &x.slice(i, 1)]).unwrap();
                assert_eq!(asked(all, x, ColumnarValue::Scalar(one), op), [want[i]; 2], "constant {i}: {op} all={all}");
            }
        }
    }

    #[test]
    fn like_any_and_the_types_two_sides_meet_as() {
        let x: ArrayRef = Arc::new(StringArray::from(vec![Some("apple"), Some("Pear"), None]));
        let patterns = ScalarValue::List(ScalarValue::new_list_nullable(&[ScalarValue::from("a%"), ScalarValue::from("p%")], &DataType::Utf8));
        assert_eq!(asked(false, x.clone(), ColumnarValue::Scalar(patterns.clone()), "like"), [Some(true), Some(false), None]);
        assert_eq!(asked(false, x, ColumnarValue::Scalar(patterns), "ilike"), [Some(true), Some(true), None]);
        let f = &functions()[0];
        let list = |t: &DataType| DataType::new_list(t.clone(), true);
        let met = |x: DataType, l: DataType| f.coerce_types(&[x, l, DataType::Utf8]).map(|t| t[0].clone()).ok();
        assert_eq!(met(DataType::Int32, list(&DataType::Int64)), Some(DataType::Int64));
        assert_eq!(met(DataType::Decimal128(2, 1), list(&DataType::Float64)), Some(DataType::Float64));
        assert_eq!(met(DataType::Utf8, list(&DataType::Date32)), Some(DataType::Date32));
        assert_eq!(met(DataType::Int64, DataType::Utf8), Some(DataType::Int64), "a driver's '{{1,2}}'");
        assert_eq!(met(DataType::Int64, DataType::Int64), None, "no list");
    }
}
