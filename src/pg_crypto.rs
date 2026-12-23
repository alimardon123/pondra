//! pgcrypto's `gen_random_bytes(n)` and `hmac(data, key, type)`: the platform's crypto (`crate::crypto`), which only a host
//! reaches (layers.txt), so these are a function set of their own that the host adds, as `pg_functions::POSTGRES` adds the
//! rest. A build without the lake has none of them.

use crate::pg_bytea::{binaries, bytes_arg, value};
use crate::pg_functions::{function, int_arg, text_arg};
use crate::pg_json_make::refuse;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Signature, Volatility};
use datafusion::prelude::SessionContext;

/// The functions of this set, registered on a session as the `pgcrypto` set (`engine::Functions`).
pub static PGCRYPTO: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "pgcrypto",
    requires: &["engine"],
    register: |r| {
        r.section_mut::<crate::engine::Functions>().add("pgcrypto", |ctx| {
            register(&ctx);
            ctx
        });
    },
};

/// The two functions, added to a session.
fn register(ctx: &SessionContext) {
    ctx.register_udf(function("gen_random_bytes", Signature::any(1, Volatility::Volatile), |_| DataType::Binary, random_bytes));
    ctx.register_udf(function("hmac", Signature::any(3, Volatility::Immutable), |_| DataType::Binary, hmac));
}

/// `gen_random_bytes(n)`: `n` random bytes, a new value on each row. pgcrypto takes 1 to 1024 of them, 22023 beyond that.
fn random_bytes(a: &[ArrayRef], n: usize) -> DfResult<ArrayRef> {
    let lengths = int_arg(&a[0])?;
    let answers = (0..n)
        .map(|i| -> DfResult<Option<Vec<u8>>> {
            match lengths[i] {
                Some(k) if (1..=1024).contains(&k) => {
                    let mut buf = vec![0u8; k as usize];
                    crate::crypto::random(&mut buf).map_err(|e| refuse("XX000", e.to_string()))?;
                    Ok(Some(buf))
                }
                Some(_) => Err(refuse("22023", "Length not in range")),
                None => Ok(None),
            }
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(binaries(answers))
}

/// `hmac(data, key, type)`: the HMAC of `data` under `key` (each text or bytea), with SHA-256 or SHA-512 as pgcrypto takes
/// them. Another type is 22023, which names the two.
fn hmac(a: &[ArrayRef], n: usize) -> DfResult<ArrayRef> {
    let (data, key, kinds) = (bytes_arg("hmac", &a[0])?, bytes_arg("hmac", &a[1])?, text_arg(&a[2])?);
    let answers = (0..n)
        .map(|i| -> DfResult<Option<Vec<u8>>> {
            match (value(&data, i), value(&key, i), &kinds[i]) {
                (Some(d), Some(k), Some(kind)) => match kind.to_ascii_lowercase().as_str() {
                    "sha256" => Ok(Some(crate::crypto::hmac_sha256(k, d).to_vec())),
                    "sha512" => Ok(Some(crate::crypto::hmac_sha512(k, d).to_vec())),
                    _ => Err(refuse("22023", format!("hmac: type \"{kind}\" is not sha256 or sha512"))),
                },
                _ => Ok(None),
            }
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(binaries(answers))
}
