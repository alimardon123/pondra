//! The function template. Its register line goes in `engine::own` (src/engine.rs), one line with its comment, as the
//! others there: `crate::<name>::register(&ctx); // <name>(x): what it does`. Copy this file beside the set it joins.
use datafusion::arrow::array::{Array, Int64Array, Int64Builder};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, DocSection, Documentation, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// What the docs say the function does, in one line (`pondra.functions`' `about`).
pub const ABOUT: &str = "doubles a whole number: x * 2, and null for null";
/// Its syntax example (`pondra.functions`' `example`).
pub const EXAMPLE: &str = "template_double(x)";

/// `template_double(x)`: x * 2, for a BIGINT x.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Double {
    signature: Signature,
    docs: Documentation,
}

impl ScalarUDFImpl for Double {
    fn name(&self) -> &str { "template_double" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let x = args.args[0].to_array(args.number_rows)?;
        let x = x.as_any().downcast_ref::<Int64Array>().expect("a BIGINT, by the signature");
        let mut out = Int64Builder::with_capacity(x.len());
        for v in x.iter() {
            match v {
                Some(v) => out.append_value(v.checked_mul(2).ok_or_else(|| DataFusionError::Execution(format!("template_double({v}) is too big for a BIGINT")))?),
                None => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
    fn documentation(&self) -> Option<&Documentation> { Some(&self.docs) }
}

/// The function, on the session it joins.
pub fn register(ctx: &SessionContext) {
    let docs = Documentation::builder(DocSection { include: true, label: "Pondra", description: None }, ABOUT, EXAMPLE).build();
    let signature = Signature::exact(vec![DataType::Int64], Volatility::Immutable);
    ctx.register_udf(ScalarUDF::new_from_impl(Double { signature, docs }));
}
