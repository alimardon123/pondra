//! Spark's bitmap aggregates, `bitmap_construct_agg(position)` and `bitmap_or_agg(bitmap)`, as `spark_bitmap_construct_agg` and
//! `spark_bitmap_or_agg` (Spark SQL's names are these, through `Spark::names`; F writes the `spark_` ones). A bitmap is Spark's
//! BINARY of 4096 bytes, 32768 bits: the bit of a position is bit `position % 8` of byte `position / 8`, so position 0 is the
//! lowest bit of the first byte. `bitmap_bit_position`, `bitmap_bucket_number` and `bitmap_count` are datafusion-spark's.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// A bitmap's bytes, and its bits (Spark's `NUM_BYTES` and `NUM_BITS`).
const BYTES: usize = 4096;
const BITS: i64 = BYTES as i64 * 8;

/// Which of the two aggregates: the bits of positions, or the bitmaps ORed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Agg {
    Construct,
    Or,
}

/// Spark's names for `BitmapAgg`, with the aggregate each is.
pub(super) const NAMES: [(&str, Agg); 2] = [("bitmap_construct_agg", Agg::Construct), ("bitmap_or_agg", Agg::Or)];

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct BitmapAgg {
    agg: Agg,
    signature: Signature,
}

impl BitmapAgg {
    pub(super) fn udaf(agg: Agg) -> AggregateUDF {
        AggregateUDF::new_from_impl(BitmapAgg { agg, signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for BitmapAgg {
    fn name(&self) -> &str {
        match self.agg {
            Agg::Construct => "spark_bitmap_construct_agg",
            Agg::Or => "spark_bitmap_or_agg",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let short = &self.name()["spark_".len()..];
        match (self.agg, types) {
            (Agg::Construct, [DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64]) => Ok(vec![DataType::Int64]),
            (Agg::Or, [DataType::Null | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)]) => Ok(vec![DataType::Binary]),
            (Agg::Construct, [t]) => plan_err!("{short}(position): the position is an integer, not {}", super::functions::spark_type(t)),
            (Agg::Or, [t]) => plan_err!("{short}(bitmap): the bitmap is binary, not {}", super::functions::spark_type(t)),
            _ => plan_err!("{short} takes one argument: {short}(x)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Bitmap { agg: self.agg, bytes: vec![0; BYTES] }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "bitmap"), DataType::Binary, false))])
    }
}

/// A group's bitmap: all zeros for no rows (Spark's buffer, which is its answer too), each row's bits or bytes ORed in.
#[derive(Debug)]
struct Bitmap {
    agg: Agg,
    bytes: Vec<u8>,
}

impl Bitmap {
    /// Sets the bit of a position; a position outside 0..32768 is refused in Spark's words (INVALID_BITMAP_POSITION, 22003).
    fn set(&mut self, p: i64) -> Result<()> {
        if !(0..BITS).contains(&p) {
            let said = format!("[INVALID_BITMAP_POSITION] The 0-indexed bitmap position {p} is out of bounds. The bitmap has {BITS} bits ({BYTES} bytes).");
            return Err(datafusion::common::DataFusionError::External(Box::new(crate::codes::Coded("22003", said)))); // (Spark's words and SQLSTATE)
        }
        self.bytes[(p / 8) as usize] |= 1u8 << (p % 8);
        Ok(())
    }

    /// Ors each bitmap of the column into this one, the first bytes of a shorter one (a longer one's past the 4096th is left out).
    fn or_all(&mut self, xs: &BinaryArray) {
        for r in (0..xs.len()).filter(|&r| !xs.is_null(r)) {
            for (b, x) in self.bytes.iter_mut().zip(xs.value(r)) {
                *b |= *x;
            }
        }
    }
}

impl Accumulator for Bitmap {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.agg {
            Agg::Construct => {
                for p in values[0].as_primitive::<Int64Type>().iter().flatten() {
                    self.set(p)?;
                }
            }
            Agg::Or => self.or_all(values[0].as_binary::<i32>()),
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.or_all(states[0].as_binary::<i32>());
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.bytes.clone()))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bytes.clone())))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.bytes.capacity()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    /// Spark's functions, and the casts Spark SQL's turn writes (`pondra_truncate` for a whole cast of a value).
    fn session() -> SessionContext {
        let ctx = super::super::functions::add(SessionContext::new());
        crate::casts::register(&ctx);
        ctx
    }

    /// A Spark SQL query's first value as text (`NULL` where it is), or its error.
    async fn text_of(ctx: &SessionContext, spark: &str) -> datafusion::common::Result<String> {
        use datafusion::arrow::array::Array;
        let mut stmts = crate::sparksql::statements(spark).unwrap();
        super::super::rules::written(&mut stmts).unwrap(); // (the front's pass that writes Spark's rules out)
        let sql: String = stmts.iter().map(|s| s.to_string()).collect();
        let batches = ctx.sql(&sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { "NULL".into() } else { datafusion::arrow::util::display::array_value_to_string(c, 0)? })
    }

    /// Spark's examples: each position's bit in the bitmap, and the bitmaps ORed.
    #[tokio::test]
    async fn construct_and_or_aggregates_answer_as_spark_s_examples() {
        let ctx = session();
        let want = "SELECT substring(hex(bitmap_construct_agg(bitmap_bit_position(col))), 0, 6) AS s FROM VALUES (1), (2), (3) AS tab(col)";
        assert_eq!(text_of(&ctx, want).await.unwrap(), "070000");
        let want = "SELECT substring(hex(bitmap_or_agg(col)), 0, 6) AS s FROM VALUES (X '10'), (X '20'), (X '40') AS tab(col)";
        assert_eq!(text_of(&ctx, want).await.unwrap(), "700000");
    }

    /// No rows make an all-zero bitmap (count 0, not NULL); a NULL row is passed over.
    #[tokio::test]
    async fn an_empty_input_is_an_empty_bitmap_and_a_null_row_is_passed_over() {
        let ctx = session();
        let empty = "SELECT CAST(bitmap_count(bitmap_construct_agg(col)) AS STRING) AS s FROM VALUES (CAST(1 AS BIGINT)) AS tab(col) WHERE col < 0";
        assert_eq!(text_of(&ctx, empty).await.unwrap(), "0");
        let null = "SELECT substring(hex(bitmap_construct_agg(col)), 0, 6) AS s FROM VALUES (CAST(NULL AS BIGINT)), (2) AS tab(col)";
        assert_eq!(text_of(&ctx, null).await.unwrap(), "040000");
        let null = "SELECT substring(hex(bitmap_or_agg(col)), 0, 6) AS s FROM VALUES (X '10'), (CAST(NULL AS BINARY)), (X '20') AS tab(col)";
        assert_eq!(text_of(&ctx, null).await.unwrap(), "300000");
    }

    /// A position outside 0..32768 is refused, as Spark refuses it.
    #[tokio::test]
    async fn a_position_out_of_range_is_refused() {
        let ctx = session();
        for pos in ["32768", "-1"] {
            let sql = format!("SELECT bitmap_construct_agg(col) AS b FROM VALUES (CAST({pos} AS BIGINT)) AS tab(col)");
            let err = text_of(&ctx, &sql).await.unwrap_err().to_string();
            assert!(err.contains(&format!("[INVALID_BITMAP_POSITION] The 0-indexed bitmap position {pos} is out of bounds")), "{err}");
        }
    }
}
