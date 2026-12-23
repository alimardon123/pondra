//! `string_agg` whose one group's string is held to a share of the query memory, refused by name past it (53200).
//!
//! A group's answer is one string, built whole in memory: no pool can spill it, and DataFusion's accumulator grows it by
//! doubling, so a string of n bytes takes up to 3n while it grows (the old buffer and the new one), and n again when it is
//! copied out as the answer. Over a huge group the node was killed before its memory watch could look (B50, 10-31:
//! `string_agg(l_comment, ',')` over TPC-H SF10's 3 return flags, 550 MB a group, killed in 0.6 s under a 2 GB cap; DuckDB
//! 2.0.0 is killed too). So each group's bytes are counted as they arrive, and a group past an eighth of a partition's
//! share of the query memory (`cap`: 21 MB of a 683 MB pool on 4 partitions, 680 MB of 21 GB on 4) stops the query with
//! words saying what to do; the pool is told what the strings hold, not only their lengths (`Groups::size`). A group's partial string is never longer than its whole one, so a partial aggregate that
//! passes the cap refuses early, for the right reason. Every other group, however many there are, is DataFusion's own:
//! the pool sees their total and spills them. Not retried frugally (`query::exhausted`): a group is as long the second
//! time.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{internal_err, not_impl_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::functions_aggregate::string_agg::StringAgg;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF, Signature, Volatility};
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Replaces `string_agg` in a session, capped by the memory its node has for queries (`env::NodeMemory`).
pub fn register(ctx: &SessionContext) {
    let cap = cap(ctx.state_ref().read().config());
    ctx.register_udaf(AggregateUDF::from(Capped::new(cap)));
}

/// How long one group's string may grow in a session of `config`, in bytes: an eighth of a partition's share of its node's
/// memory for queries (11-09 audit M9), as it takes up to three times its length while it grows and its length again as
/// the answer, in a partial aggregate and a final one at once. A build with no lake has no pool to share. Spark's
/// `sequence` holds one batch's arrays to it too, and Spark's XML functions a document's nodes (`sparksql::arrays::SparkSequence`,
/// `sparksql::xpath::Doc::read`): values no pool can spill.
pub(crate) fn cap(config: &datafusion::prelude::SessionConfig) -> usize {
    #[cfg(feature = "lake")]
    return {
        let memory = crate::env::node_memory_of(config, crate::store::memory_limit);
        (memory / crate::store::partitions_of(memory).max(1) / 8).max(1 << 20)
    };
    #[cfg(not(feature = "lake"))]
    {
        let _ = config;
        usize::MAX
    }
}

/// What a query whose group passed `cap` answers ("out of memory": 53200 at every door, `codes::by_words`).
fn refused(cap: usize) -> DataFusionError {
    DataFusionError::Execution(format!(
        "out of memory: one group's string_agg passed {} MB, an eighth of a partition's share of this node's memory for queries: group by more columns, or {}",
        cap >> 20,
        crate::env::raise_memory()
    ))
}

/// DataFusion's `string_agg`, and the cap of its session (`cap`). Its signature is `UserDefined`, so `coerce_types` decides
/// the arguments: text as DataFusion's `string_agg` takes it, and a BINARY first argument as BINARY (`binary`), so its
/// answer is BINARY, as Postgres's and Spark's `string_agg` over bytes answer it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Capped(StringAgg, usize, Signature);

impl Capped {
    fn new(cap: usize) -> Self { Capped(StringAgg::default(), cap, Signature::user_defined(Volatility::Immutable)) }
}

impl AggregateUDFImpl for Capped {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { &self.2 }

    // A BINARY first argument is cast to BINARY (from LargeBinary or BinaryView); its delimiter stays as it is. Text is
    // coerced as DataFusion's `string_agg` coerces it. A BINARY delimiter with any other first argument is refused here.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [first, delim] if binary(first) => {
                if !(binary(delim) || matches!(delim, DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)) {
                    return plan_err!("string_agg of BINARY takes a BINARY, text or NULL delimiter, not {delim}");
                }
                Ok(vec![DataType::Binary, delim.clone()])
            }
            [first, delim] if binary(delim) => plan_err!("string_agg with a BINARY delimiter takes a BINARY first argument, not {first}"),
            _ => {
                let fields: Vec<_> = types.iter().map(|t| Arc::new(Field::new("a", t.clone(), true))).collect();
                Ok(fields_with_udf(&fields, &AggregateUDF::from(StringAgg::default()))?.iter().map(|f| f.data_type().clone()).collect())
            }
        }
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types.first().is_some_and(binary) {
            true => Ok(DataType::Binary),
            false => self.0.return_type(types),
        }
    }

    // The state of a BINARY string_agg is the joined bytes so far (or, with DISTINCT or ORDER BY, ArrayAgg's list).
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if !of_bytes(args.input_fields) {
            return self.0.state_fields(args);
        }
        if !args.is_distinct && args.ordering_fields.is_empty() {
            Ok(vec![Field::new(format_state_name(args.name, "string_agg"), DataType::Binary, true).into()])
        } else {
            ArrayAgg::default().state_fields(args)
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let inner = crate::ordered_aggs::upright(args, |args| match of_bytes(args.expr_fields) {
            true => bytes_accumulator(args),
            false => self.0.accumulator(args),
        })?;
        Ok(Box::new(One { inner, cap: self.1 }))
    }

    // (a BINARY string_agg has no groups accumulator: each group takes its own accumulator, as DISTINCT's do)
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { !of_bytes(args.expr_fields) && self.0.groups_accumulator_supported(args) }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        if of_bytes(args.expr_fields) {
            return not_impl_err!("string_agg of BINARY has no groups accumulator");
        }
        Ok(Box::new(Groups::new(self.0.create_groups_accumulator(args)?, self.1)))
    }

    // (DataFusion's reversed `string_agg` is its own, uncapped: this one, reversed, is this one)
    fn reverse_expr(&self) -> ReversedUDAF { ReversedUDAF::Reversed(Arc::new(AggregateUDF::from(Capped::new(self.1)))) }
    // (its ORDER BY is best met by rows that come so, and isn't owed: `ArrayAgg` sorts a group's own values, so two aggregates
    // of one GROUP BY may each ask for another order, which DataFusion refused beside its `string_agg`)
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { AggregateOrderSensitivity::SoftRequirement }
    // (rows that come so or not, the same function: `ArrayAgg` sorts either way)
    fn with_beneficial_ordering(self: Arc<Self>, _: bool) -> Result<Option<Arc<dyn AggregateUDFImpl>>> { Ok(Some(self)) }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
}

/// BINARY, LargeBinary or BinaryView: what a `string_agg` of these answers BINARY for.
fn binary(t: &DataType) -> bool { matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) }

fn of_bytes(fields: &[FieldRef]) -> bool { fields.first().is_some_and(|f| binary(f.data_type())) }

/// A BINARY `string_agg`'s accumulator: joined as the values arrive, or for DISTINCT or ORDER BY, the values kept in order
/// by `ArrayAgg` (as text's are) and then joined.
fn bytes_accumulator(args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
    let delim = delimiter_bytes(&args)?;
    if !args.is_distinct && args.order_bys.is_empty() {
        return Ok(Box::new(Joined { value: None, delim }));
    }
    let inner = ArrayAgg::default().accumulator(AccumulatorArgs {
        return_field: Field::new("f", DataType::new_list(DataType::Binary, true), true).into(),
        exprs: &without_delimiter(args.exprs),
        expr_fields: &without_delimiter(args.expr_fields),
        schema: args.schema,
        ignore_nulls: args.ignore_nulls,
        order_bys: args.order_bys,
        is_reversed: args.is_reversed,
        name: args.name,
        is_distinct: args.is_distinct,
    })?;
    Ok(Box::new(JoinedList { inner, delim }))
}

/// The bytes between a BINARY `string_agg`'s values: a BINARY delimiter's, a text's UTF-8, or none for NULL.
fn delimiter_bytes(args: &AccumulatorArgs) -> Result<Vec<u8>> {
    let Some(lit) = args.exprs[1].downcast_ref::<Literal>() else {
        return not_impl_err!("string_agg delimiter must be a literal");
    };
    Ok(match lit.value() {
        ScalarValue::Binary(b) | ScalarValue::LargeBinary(b) | ScalarValue::BinaryView(b) => b.clone().unwrap_or_default(),
        v if v.is_null() => vec![],
        v => match v.try_as_str() {
            Some(s) => s.unwrap_or("").as_bytes().to_vec(),
            None => return not_impl_err!("string_agg delimiter \"{v}\" is not bytes or text"),
        },
    })
}

/// The arguments without the delimiter (the second), as `ArrayAgg` takes the values.
fn without_delimiter<T: Clone>(values: &[T]) -> Vec<T> {
    values.iter().enumerate().filter(|(i, _)| *i != 1).map(|(_, v)| v.clone()).collect()
}

/// A BINARY `string_agg` with no DISTINCT and no ORDER BY: its values joined as they arrive, NULLs left out.
#[derive(Debug)]
struct Joined {
    value: Option<Vec<u8>>, // (None until a value: no values answer NULL)
    delim: Vec<u8>,
}

impl Joined {
    fn push(&mut self, values: &[ArrayRef]) {
        for v in values[0].as_binary::<i32>().iter().flatten() {
            match &mut self.value {
                Some(joined) => {
                    joined.extend_from_slice(&self.delim);
                    joined.extend_from_slice(v);
                }
                slot => *slot = Some(v.to_vec()),
            }
        }
    }
}

impl Accumulator for Joined {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.push(values);
        Ok(())
    }
    // (a partial's bytes are joined with the same delimiter: the same answer, as one aggregate's)
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.push(states);
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { Ok(vec![self.evaluate()?]) }
    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Binary(self.value.clone())) }
    fn size(&self) -> usize { size_of::<Self>() + self.value.as_ref().map_or(0, Vec::capacity) + self.delim.capacity() }
}

/// A BINARY `string_agg` with DISTINCT or ORDER BY: the values as `ArrayAgg` keeps them, joined at the end.
#[derive(Debug)]
struct JoinedList {
    inner: Box<dyn Accumulator>,
    delim: Vec<u8>,
}

impl Accumulator for JoinedList {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.inner.update_batch(&without_delimiter(values)) }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> { self.inner.merge_batch(states) }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { self.inner.state() }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.inner.evaluate()? {
            ScalarValue::List(list) => {
                let mut joined = Joined { value: None, delim: self.delim.clone() };
                joined.update_batch(std::slice::from_ref(list.values()))?;
                joined.evaluate()
            }
            other => internal_err!("ArrayAgg of BINARY answered {}, not a list", other.data_type()),
        }
    }

    fn size(&self) -> usize { size_of::<Self>() + self.inner.size() + self.delim.capacity() }
}

/// One group's `string_agg` (no GROUP BY; or one with DISTINCT or its own ORDER BY, kept as a list): its own size, the
/// string's capacity, is the measure.
#[derive(Debug)]
struct One {
    inner: Box<dyn Accumulator>,
    cap: usize,
}

impl One {
    fn held(&self) -> Result<()> {
        match self.inner.size() > self.cap {
            true => Err(refused(self.cap)),
            false => Ok(()),
        }
    }
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(values)?;
        self.held()
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)?;
        self.held()
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.inner.retract_batch(values) }
    fn supports_retract_batch(&self) -> bool { self.inner.supports_retract_batch() }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { self.inner.state() }
    fn evaluate(&mut self) -> Result<ScalarValue> { self.inner.evaluate() }
    fn size(&self) -> usize { self.inner.size() + size_of::<Self>() }
}

/// A `string_agg` per group: each group's bytes so far, counted from the strings as they arrive (the accumulator keeps
/// only their total), and what their strings hold, which the pool is told (`size`).
struct Groups {
    inner: Box<dyn GroupsAccumulator>,
    bytes: Vec<usize>,
    cap: usize,
    lens: usize,   // (Σ bytes)
    held: usize,   // (Σ room(bytes)): what the strings hold
    widest: usize, // (the largest room: its next doubling holds it and twice it at once)
}

/// What a string grown by doubling holds for `b` bytes, at most.
fn room(b: usize) -> usize {
    if b == 0 { 0 } else { b.next_power_of_two() }
}

impl Groups {
    fn new(inner: Box<dyn GroupsAccumulator>, cap: usize) -> Self { Groups { inner, bytes: vec![], cap, lens: 0, held: 0, widest: 0 } }

    /// Counts `values` (strings, or the partial strings of a state) into their groups, the rows `filter` passes.
    fn count(&mut self, values: &ArrayRef, groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.bytes.resize(total, 0);
        let lengths: Box<dyn Iterator<Item = Option<usize>>> = match values.data_type() {
            DataType::Utf8 => Box::new(values.as_string::<i32>().iter().map(|s| s.map(str::len))),
            DataType::LargeUtf8 => Box::new(values.as_string::<i64>().iter().map(|s| s.map(str::len))),
            DataType::Utf8View => Box::new(values.as_string_view().iter().map(|s| s.map(str::len))),
            _ => return Ok(()), // (DataFusion's own refuses it)
        };
        for (i, (len, &g)) in lengths.zip(groups).enumerate() {
            let (Some(len), true) = (len, filter.is_none_or(|f| f.is_valid(i) && f.value(i))) else { continue };
            let (was, now) = (self.bytes[g], self.bytes[g] + len + 1); // (a separator's byte, near enough)
            if now > self.cap {
                return Err(refused(self.cap));
            }
            self.bytes[g] = now;
            self.lens += len + 1;
            self.held += room(now) - room(was);
            self.widest = self.widest.max(room(now));
        }
        Ok(())
    }

    /// The groups an emit takes out stop counting.
    fn emitted(&mut self, emit: EmitTo) {
        let gone = emit.take_needed(&mut self.bytes);
        self.lens -= gone.iter().sum::<usize>();
        self.held -= gone.iter().map(|&b| room(b)).sum::<usize>();
        self.widest = self.bytes.iter().map(|&b| room(b)).max().unwrap_or(0);
    }
}

impl GroupsAccumulator for Groups {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.count(&values[0], groups, filter, total)?;
        self.inner.update_batch(values, groups, filter, total)
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.count(&states[0], groups, None, total)?;
        self.inner.merge_batch(states, groups, total)
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        self.emitted(emit);
        self.inner.evaluate(emit)
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        self.emitted(emit);
        self.inner.state(emit)
    }

    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, filter)
    }

    // (DataFusion tells the pool the strings' lengths; they hold up to twice that, and the widest one's next doubling holds
    // it and twice it at once: under a 2 GB cap three groups' strings killed the node while the pool was told their
    // lengths. Told what they hold, a partial aggregate sends its groups on early and a final one spills them.)
    fn size(&self) -> usize { self.inner.size().saturating_sub(self.lens) + self.held + 2 * self.widest + self.bytes.capacity() * size_of::<usize>() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{LargeStringArray, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    /// The batches of one SQL query, in a session with `string_agg` registered (`engine::session`).
    async fn rows(sql: &str) -> Vec<RecordBatch> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        ctx.sql(sql).await.unwrap().collect().await.unwrap()
    }

    #[tokio::test]
    async fn bytes_are_joined_as_bytes_and_answer_bytes() {
        let got = rows("SELECT string_agg(col, X'42') FROM (VALUES (X'01'), (X'02'), (NULL), (X'03')) t(col)").await;
        assert_eq!(got[0].column(0).data_type(), &DataType::Binary);
        assert_eq!(got[0].column(0).as_binary::<i32>().value(0), &[0x01, 0x42, 0x02, 0x42, 0x03][..], "NULL left out");
    }

    #[tokio::test]
    async fn distinct_bytes_in_order_join_as_text_does() {
        let got = rows("SELECT string_agg(DISTINCT col, X'42' ORDER BY col) FROM (VALUES (X'01'), (X'02'), (X'01'), (NULL)) t(col)").await;
        assert_eq!(got[0].column(0).as_binary::<i32>().value(0), &[0x01, 0x42, 0x02][..]);
    }

    #[tokio::test]
    async fn bytes_ordered_descending_answer_in_that_order() {
        let got = rows("SELECT string_agg(col, X'2C' ORDER BY col DESC) FROM (VALUES (X'01'), (X'03'), (X'02')) t(col)").await;
        assert_eq!(got[0].column(0).as_binary::<i32>().value(0), &[0x03, 0x2C, 0x02, 0x2C, 0x01][..]);
    }

    #[tokio::test]
    async fn a_text_or_null_delimiter_joins_bytes_with_its_bytes_or_none() {
        let got = rows("SELECT string_agg(col, '') AS a, string_agg(col, NULL) AS b FROM (VALUES (X'01'), (X'02')) t(col)").await;
        assert_eq!(got[0].column(0).as_binary::<i32>().value(0), &[0x01, 0x02][..], "'' is no bytes");
        assert_eq!(got[0].column(1).as_binary::<i32>().value(0), &[0x01, 0x02][..], "NULL is no bytes");
    }

    #[tokio::test]
    async fn all_null_bytes_answer_null() {
        let got = rows("SELECT string_agg(col, X'42') FROM (VALUES (arrow_cast(NULL, 'Binary')), (arrow_cast(NULL, 'Binary'))) t(col)").await;
        assert_eq!(got[0].column(0).data_type(), &DataType::Binary);
        assert!(got[0].column(0).is_null(0));
    }

    #[tokio::test]
    async fn text_is_unchanged() {
        let got = rows("SELECT string_agg(s, ', ') AS j, arrow_typeof(string_agg(s, ', ')) AS t FROM (VALUES ('a'), ('b')) v(s)").await;
        assert_eq!(array_value_to_string(got[0].column(0), 0).unwrap(), "a, b");
        assert_eq!(array_value_to_string(got[0].column(1), 0).unwrap(), "LargeUtf8");
    }

    #[tokio::test]
    async fn bytes_per_group_join_within_their_group() {
        let got = rows("SELECT k, string_agg(col, X'2C') FROM (VALUES (1, X'01'), (1, X'02'), (2, X'03'), (2, NULL)) t(k, col) GROUP BY k ORDER BY k").await;
        assert_eq!(got[0].num_rows(), 2);
        assert_eq!(got[0].column(1).as_binary::<i32>().value(0), &[0x01, 0x2C, 0x02][..]);
        assert_eq!(got[0].column(1).as_binary::<i32>().value(1), &[0x03][..]);
    }

    #[tokio::test]
    async fn a_bytes_delimiter_needs_bytes_first() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let planned = ctx.sql("SELECT string_agg(s, X'42') FROM (VALUES ('a')) t(s)").await;
        assert!(planned.is_err(), "text with a BINARY delimiter is refused at planning");
    }

    fn groups(cap: usize) -> Groups { Groups::new(Box::new(Nothing), cap) }

    /// An accumulator that keeps nothing: the wrapper's counting alone is under test.
    struct Nothing;
    impl GroupsAccumulator for Nothing {
        fn update_batch(&mut self, _: &[ArrayRef], _: &[usize], _: Option<&BooleanArray>, _: usize) -> Result<()> { Ok(()) }
        fn merge_batch(&mut self, _: &[ArrayRef], _: &[usize], _: usize) -> Result<()> { Ok(()) }
        fn evaluate(&mut self, _: EmitTo) -> Result<ArrayRef> { Ok(Arc::new(LargeStringArray::from(Vec::<Option<String>>::new()))) }
        fn state(&mut self, _: EmitTo) -> Result<Vec<ArrayRef>> { Ok(vec![]) }
        fn convert_to_state(&self, values: &[ArrayRef], _: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> { Ok(values.to_vec()) }
        fn size(&self) -> usize { 0 }
    }

    #[test]
    fn a_group_past_its_cap_is_refused_by_name_and_others_are_not() {
        let mut g = groups(10);
        let three: ArrayRef = Arc::new(StringArray::from(vec![Some("abc"), Some("abc"), None, Some("abc")]));
        // (groups 0 and 1 take 4 bytes a value with the separator's: 8 and 4, under 10)
        g.update_batch(&[three.clone()], &[0, 0, 0, 1], None, 2).unwrap();
        assert_eq!((&g.bytes[..], g.lens, g.held, g.widest), (&[8, 4][..], 12, 12, 8));
        // (a filtered row isn't counted)
        let skip = BooleanArray::from(vec![false, false, true, true]);
        g.update_batch(&[three.clone()], &[0, 0, 0, 1], Some(&skip), 2).unwrap();
        assert_eq!((&g.bytes[..], g.held), (&[8, 8][..], 16));
        // (emitted groups start again)
        g.evaluate(EmitTo::First(1)).unwrap();
        assert_eq!((&g.bytes[..], g.lens, g.held, g.widest), (&[8][..], 8, 8, 8));
        let err = g.merge_batch(&[Arc::new(LargeStringArray::from(vec!["abc"]))], &[0], 1).unwrap_err().to_string();
        assert!(err.contains("out of memory: one group's string_agg passed 0 MB"), "{err}");
    }

    #[test]
    fn its_cap_is_an_eighth_of_a_partitions_share() {
        use datafusion::prelude::SessionConfig;
        assert!(cap(&SessionConfig::new()) >= 1 << 20, "a session of no lake's: the process's memory");
        // (a node's own memory, as its lake's sessions carry it: 400 MB over its partitions, at most one per 24 MB)
        let node = SessionConfig::new().with_extension(Arc::new(crate::env::NodeMemory(400 << 20)));
        let parts = crate::store::partitions_of(400 << 20);
        assert_eq!(cap(&node), ((400 << 20) / parts / 8).max(1 << 20), "the node's, not the process's");
    }
}
