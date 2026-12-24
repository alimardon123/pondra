//! A list or a joined text that puts its own rows in order.
//!
//! `array_agg(x ORDER BY a), array_agg(y ORDER BY b)` ask for one step's rows in two orders, and the rows come in one. The one
//! they come in is the first's (`ordered_aggs::ListsInOrder`); the other holds its rows, each batch as it came, and sorts them
//! when their groups are asked for. DataFusion's own keeps every value and every key as a value alone and puts them in a tree:
//! 17 s of CPU for two orders of 3 M rows, and DuckDB took 1.8.
//!
//! The rows a step hands on are sorted by group, so a group is whole when the next begins, and what is held is a batch's groups.
use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, lexsort_to_indices, not, take_record_batch, SortColumn, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use std::sync::{Arc, LazyLock};

/// `inner`, whose answer goes by the order of its rows, over rows that come in any. Its arguments are `inner`'s and then the
/// keys of its order. It runs in one step: it has no state to hand on.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OwnOrder {
    inner: AggregateUDF,
    order: Vec<SortOptions>,
}

/// `inner` of `args` in `order`, and the arguments it then has.
pub(crate) fn sorted(inner: AggregateUDF, mut args: Vec<Arc<dyn PhysicalExpr>>, order: &[PhysicalSortExpr]) -> (AggregateUDF, Vec<Arc<dyn PhysicalExpr>>) {
    args.extend(order.iter().map(|o| Arc::clone(&o.expr)));
    (AggregateUDF::from(OwnOrder { inner, order: order.iter().map(|o| o.options).collect() }), args)
}

static ANY: LazyLock<Signature> = LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

impl OwnOrder {
    /// How many of `n` arguments are `inner`'s.
    fn args(&self, n: usize) -> usize { n - self.order.len() }

    fn inner<'a>(&self, args: AccumulatorArgs<'a>) -> AccumulatorArgs<'a> {
        let n = self.args(args.exprs.len());
        AccumulatorArgs { exprs: &args.exprs[..n], expr_fields: &args.expr_fields[..n], order_bys: &[], is_reversed: false, ..args }
    }

    fn held(&self, args: &AccumulatorArgs) -> Held {
        let columns: Vec<Field> = args.expr_fields.iter().enumerate().map(|(i, f)| Field::new(i.to_string(), f.data_type().clone(), true)).collect();
        Held { schema: Arc::new(Schema::new(columns)), order: self.order.clone(), batches: vec![], groups: vec![], bytes: 0 }
    }
}

impl AggregateUDFImpl for OwnOrder {
    fn name(&self) -> &str { self.inner.name() }
    fn signature(&self) -> &Signature { &ANY } // (`inner`'s arguments were checked when it was planned)
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(&types[..self.args(types.len())]) }
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { self.inner.return_field(&args[..self.args(args.len())]) }
    fn is_nullable(&self) -> bool { self.inner.is_nullable() }
    fn default_value(&self, t: &DataType) -> Result<ScalarValue> { self.inner.default_value(t) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let n = self.args(args.input_fields.len());
        self.inner.state_fields(StateFieldsArgs { input_fields: &args.input_fields[..n], ordering_fields: &[], ..args })
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(One { held: self.held(&args), inner: self.inner.accumulator(self.inner(args))? })) }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { self.inner.groups_accumulator_supported(self.inner(args)) }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Groups { held: self.held(&args), met: 0, inner: self.inner.create_groups_accumulator(self.inner(args))? }))
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { AggregateOrderSensitivity::Insensitive }
    fn supports_null_handling_clause(&self) -> bool { self.inner.supports_null_handling_clause() }
}

/// Rows as they came: the arguments, the keys of `order` last, and each row's group (none, where there is one group).
struct Held {
    schema: SchemaRef,
    order: Vec<SortOptions>,
    batches: Vec<RecordBatch>,
    groups: Vec<usize>,
    bytes: usize,
}

impl Held {
    fn push(&mut self, values: &[ArrayRef], only: Option<&BooleanArray>) -> Result<()> {
        let mut b = RecordBatch::try_new(Arc::clone(&self.schema), values.to_vec())?;
        if let Some(only) = only {
            b = filter_record_batch(&b, only)?;
        }
        if b.num_rows() > 0 {
            let b = crate::answer::compact(b);
            self.bytes += crate::answer::size(&b);
            self.batches.push(b);
        }
        Ok(())
    }

    /// The arguments of the rows of the first `n` groups, sorted by group and then by the order, and their groups. The rows of
    /// the others stay, as rows of the groups from 0.
    fn first(&mut self, n: usize) -> Result<(Vec<ArrayRef>, Vec<usize>)> {
        let mut rows = concat_batches(&self.schema, &std::mem::take(&mut self.batches))?;
        let mut of = std::mem::take(&mut self.groups);
        self.bytes = 0;
        if of.iter().any(|g| *g >= n) {
            let now: BooleanArray = of.iter().map(|g| Some(*g < n)).collect();
            let later = filter_record_batch(&rows, &not(&now)?)?;
            self.groups = of.iter().filter(|g| **g >= n).map(|g| g - n).collect();
            rows = filter_record_batch(&rows, &now)?;
            of.retain(|g| *g < n);
            self.batches.push(crate::answer::compact(later));
            self.bytes = self.batches.iter().map(crate::answer::size).sum();
        }
        let args = rows.num_columns() - self.order.len();
        let mut by: Vec<SortColumn> = vec![];
        if !of.is_empty() {
            by.push(SortColumn { values: Arc::new(UInt64Array::from_iter_values(of.iter().map(|g| *g as u64))), options: None });
        }
        by.extend(self.order.iter().enumerate().map(|(i, o)| SortColumn { values: Arc::clone(rows.column(args + i)), options: Some(*o) }));
        let places: UInt32Array = lexsort_to_indices(&by, None)?;
        let sorted = take_record_batch(&rows.project(&(0..args).collect::<Vec<_>>())?, &places)?;
        Ok((sorted.columns().to_vec(), if of.is_empty() { of } else { places.values().iter().map(|p| of[*p as usize]).collect() }))
    }

    fn size(&self) -> usize { self.bytes + self.groups.capacity() * size_of::<usize>() }
}

/// All rows, with no GROUP BY.
struct One {
    held: Held,
    inner: Box<dyn Accumulator>,
}

impl std::fmt::Debug for One {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "OwnOrder of {:?}", self.inner) }
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.held.push(values, None) }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let (rows, _) = self.held.first(1)?;
        self.inner.update_batch(&rows)?;
        self.inner.evaluate()
    }
    fn size(&self) -> usize { size_of::<Self>() + self.held.size() + self.inner.size() }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { in_one_step() }
    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> { in_one_step() }
}

struct Groups {
    held: Held,
    met: usize, // (the groups there are)
    inner: Box<dyn GroupsAccumulator>,
}

impl GroupsAccumulator for Groups {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], only: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.met = self.met.max(total);
        match only {
            Some(only) => self.held.groups.extend(groups.iter().zip(only).filter(|(_, o)| *o == Some(true)).map(|(g, _)| *g)),
            None => self.held.groups.extend_from_slice(groups),
        }
        self.held.push(values, only)
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let n = match emit {
            EmitTo::All => self.met,
            EmitTo::First(n) => n,
        };
        self.met -= n;
        let (rows, groups) = self.held.first(n)?;
        self.inner.update_batch(&rows, &groups, None, n)?;
        self.inner.evaluate(EmitTo::All)
    }

    fn size(&self) -> usize { size_of::<Self>() + self.held.size() + self.inner.size() }
    fn state(&mut self, _: EmitTo) -> Result<Vec<ArrayRef>> { in_one_step() }
    fn merge_batch(&mut self, _: &[ArrayRef], _: &[usize], _: usize) -> Result<()> { in_one_step() }
    fn convert_to_state(&self, _: &[ArrayRef], _: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> { in_one_step() }
}

fn in_one_step<T>() -> Result<T> { internal_err!("an aggregate that sorts its own rows runs in one step") }
