//! Spark's `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt`, as `spark_aes_encrypt`, `spark_aes_decrypt` and
//! `spark_try_aes_decrypt` (Pondra's own SQL keeps the names free; Spark SQL's and `F.aes_encrypt`, … are these, through
//! `Spark::names`). The cipher is the process's (`cipher::process`): a node's aws-lc-rs; a page has none, and says so.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, plan_err, DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use crate::cipher::Cipher;
use std::sync::Arc;

/// A mode and padding Spark's AES takes: GCM without padding, CBC and ECB with PKCS's (`DEFAULT` is each mode's own).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Gcm,
    Cbc,
    Ecb,
}

/// Spark's `mode` and `padding`, read as Spark reads them (either case); an error names what Spark takes.
fn mode_of(mode: &str, padding: &str) -> Result<Mode> {
    match (mode.to_ascii_uppercase().as_str(), padding.to_ascii_uppercase().as_str()) {
        ("GCM", "NONE" | "DEFAULT") => Ok(Mode::Gcm),
        ("CBC", "PKCS" | "DEFAULT") => Ok(Mode::Cbc),
        ("ECB", "PKCS" | "DEFAULT") => Ok(Mode::Ecb),
        _ => exec_err!("aes: the mode {mode} with the padding {padding} isn't one Spark takes: GCM with NONE, CBC or ECB with PKCS (DEFAULT is each mode's own)"),
    }
}

fn key_ok(key: &[u8]) -> Result<()> {
    match key.len() {
        16 | 24 | 32 => Ok(()),
        n => exec_err!("aes: the key is {n} bytes; AES takes 16, 24 or 32"),
    }
}

/// `input` encrypted under `key` as Spark's `aes_encrypt` writes it: GCM's 12-byte IV, the cipher text and its 16-byte tag; CBC's
/// 16-byte IV and the padded cipher text; ECB's padded cipher text. An empty `iv` is a random one (ECB takes none); `aad` is
/// GCM's alone.
fn encrypt(aes: &dyn Cipher, input: &[u8], key: &[u8], mode: Mode, iv: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
    key_ok(key)?;
    let crypto = |e: anyhow::Error| DataFusionError::Execution(format!("aes_encrypt: {e}"));
    if mode != Mode::Gcm && !aad.is_empty() {
        return exec_err!("aes_encrypt: additional authenticated data (aad) is GCM's alone, not {mode:?}'s");
    }
    match mode {
        Mode::Gcm => {
            let mut nonce = [0u8; 12];
            match iv.len() {
                0 => aes.random(&mut nonce).map_err(crypto)?,
                12 => nonce.copy_from_slice(iv),
                n => return exec_err!("aes_encrypt: GCM's IV is 12 bytes, not {n}"),
            }
            let mut data = input.to_vec();
            aes.gcm_seal(key, nonce, aad, &mut data).map_err(crypto)?;
            Ok([&nonce[..], &data].concat())
        }
        Mode::Cbc => {
            let mut at = [0u8; 16];
            match iv.len() {
                0 => aes.random(&mut at).map_err(crypto)?,
                16 => at.copy_from_slice(iv),
                n => return exec_err!("aes_encrypt: CBC's IV is 16 bytes, not {n}"),
            }
            let mut data = input.to_vec();
            aes.pkcs7_encrypt(key, Some(at), &mut data).map_err(crypto)?;
            Ok([&at[..], &data].concat())
        }
        Mode::Ecb => {
            if !iv.is_empty() {
                return exec_err!("aes_encrypt: ECB takes no IV");
            }
            let mut data = input.to_vec();
            aes.pkcs7_encrypt(key, None, &mut data).map_err(crypto)?;
            Ok(data)
        }
    }
}

/// `input` (as `encrypt` writes it) decrypted under `key`; an error where it doesn't decrypt (a wrong key, a changed text,
/// another `aad`).
fn decrypt(aes: &dyn Cipher, input: &[u8], key: &[u8], mode: Mode, aad: &[u8]) -> Result<Vec<u8>> {
    key_ok(key)?;
    let crypto = |e: anyhow::Error| DataFusionError::Execution(format!("aes_decrypt: {e}"));
    if mode != Mode::Gcm && !aad.is_empty() {
        return exec_err!("aes_decrypt: additional authenticated data (aad) is GCM's alone, not {mode:?}'s");
    }
    match mode {
        Mode::Gcm if input.len() >= 12 + 16 => {
            let nonce: [u8; 12] = input[..12].try_into().expect("12 bytes");
            let mut data = input[12..].to_vec();
            Ok(aes.gcm_open(key, nonce, aad, &mut data).map_err(crypto)?.to_vec())
        }
        Mode::Cbc if input.len() >= 16 => {
            let at: [u8; 16] = input[..16].try_into().expect("16 bytes");
            let mut data = input[16..].to_vec();
            Ok(aes.pkcs7_decrypt(key, Some(at), &mut data).map_err(crypto)?.to_vec())
        }
        Mode::Ecb => {
            let mut data = input.to_vec();
            Ok(aes.pkcs7_decrypt(key, None, &mut data).map_err(crypto)?.to_vec())
        }
        _ => exec_err!("aes_decrypt: the input is too short to be {mode:?}'s cipher text"),
    }
}

/// Which of Spark's three this is, and so its arguments: `aes_encrypt(input, key[, mode[, padding[, iv[, aad]]]])`,
/// `aes_decrypt(input, key[, mode[, padding[, aad]]])`, and `try_aes_decrypt` as `aes_decrypt`, NULL where it fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Op {
    Encrypt,
    Decrypt,
    TryDecrypt,
}

/// Spark's AES: `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt` as `spark_<name>` (`Op`). Bytes in, bytes out; a text
/// argument is its UTF-8 bytes, as Spark casts it. A NULL argument is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkAes {
    op: Op,
    name: &'static str,
    signature: Signature,
}

impl SparkAes {
    pub(super) fn all() -> [SparkAes; 3] {
        // (encrypting draws a random IV where none is given: volatile; decrypting is a function of its arguments)
        let one = |op, name| SparkAes { op, name, signature: Signature::user_defined(if op == Op::Encrypt { Volatility::Volatile } else { Volatility::Immutable }) };
        [one(Op::Encrypt, "spark_aes_encrypt"), one(Op::Decrypt, "spark_aes_decrypt"), one(Op::TryDecrypt, "spark_try_aes_decrypt")]
    }
}

impl ScalarUDFImpl for SparkAes {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    // (input, key, then mode and padding as text, then iv and aad (encrypt) or aad (decrypt) as bytes)
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let most = if self.op == Op::Encrypt { 6 } else { 5 };
        if types.len() < 2 || types.len() > most {
            let shape = if self.op == Op::Encrypt { "aes_encrypt(input, key[, mode[, padding[, iv[, aad]]]])" } else { "aes_decrypt(input, key[, mode[, padding[, aad]]])" };
            return plan_err!("{} takes 2 to {most} arguments: {shape}", &self.name["spark_".len()..]);
        }
        Ok((0..types.len()).map(|i| if i == 2 || i == 3 { DataType::Utf8 } else { DataType::Binary }).collect())
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let bytes = |i: usize| arrays.get(i).map(|a| a.as_binary::<i32>());
        let text = |i: usize| arrays.get(i).map(|a| a.as_string::<i32>());
        let (input, key, mode, padding) = (bytes(0).expect("input"), bytes(1).expect("key"), text(2), text(3));
        let (iv, aad) = match self.op {
            Op::Encrypt => (bytes(4), bytes(5)),
            _ => (None, bytes(4)),
        };
        let null = |r: usize| arrays.iter().any(|a| a.is_null(r));
        let aes = crate::cipher::process().map_err(|e| DataFusionError::Execution(format!("{}: {e}", &self.name["spark_".len()..])))?;
        let mut out = BinaryBuilder::new();
        for r in 0..n {
            if null(r) {
                out.append_null();
                continue;
            }
            let answer = mode_of(mode.map_or("GCM", |m| m.value(r)), padding.map_or("DEFAULT", |p| p.value(r))).and_then(|m| match self.op {
                Op::Encrypt => encrypt(aes, input.value(r), key.value(r), m, iv.map_or(&[][..], |a| a.value(r)), aad.map_or(&[][..], |a| a.value(r))),
                _ => decrypt(aes, input.value(r), key.value(r), m, aad.map_or(&[][..], |a| a.value(r))),
            });
            match (answer, self.op) {
                (Ok(b), _) => out.append_value(b),
                (Err(_), Op::TryDecrypt) => out.append_null(),
                (Err(e), _) => return Err(e),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in cipher that shows the frame Spark's bytes are written in (`crypto`'s tests check AES's own bytes, and
    /// the harness `sparksql` Spark's whole answers): GCM's "tag" is 16 bytes of the key's first, PKCS's padding is
    /// PKCS #7's, and the text is XORed with the key's first byte. A random IV is 7s.
    struct Framed;

    impl Cipher for Framed {
        fn gcm_seal(&self, key: &[u8], _: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> anyhow::Result<()> {
            data.iter_mut().for_each(|b| *b ^= key[0]);
            data.extend([key[0] ^ aad.len() as u8; 16]);
            Ok(())
        }
        fn gcm_open<'a>(&self, key: &[u8], _: [u8; 12], aad: &[u8], data: &'a mut [u8]) -> anyhow::Result<&'a [u8]> {
            let n = data.len() - 16;
            anyhow::ensure!(data[n..].iter().all(|b| *b == key[0] ^ aad.len() as u8), "doesn't open");
            data[..n].iter_mut().for_each(|b| *b ^= key[0]);
            Ok(&data[..n])
        }
        fn pkcs7_encrypt(&self, key: &[u8], _: Option<[u8; 16]>, data: &mut Vec<u8>) -> anyhow::Result<()> {
            let pad = 16 - data.len() % 16;
            data.extend(std::iter::repeat_n(pad as u8, pad));
            data.iter_mut().for_each(|b| *b ^= key[0]);
            Ok(())
        }
        fn pkcs7_decrypt<'a>(&self, key: &[u8], _: Option<[u8; 16]>, data: &'a mut [u8]) -> anyhow::Result<&'a [u8]> {
            data.iter_mut().for_each(|b| *b ^= key[0]);
            let pad = *data.last().ok_or_else(|| anyhow::anyhow!("empty"))? as usize;
            anyhow::ensure!((1..=16).contains(&pad) && pad <= data.len(), "bad padding");
            Ok(&data[..data.len() - pad])
        }
        fn random(&self, buf: &mut [u8]) -> anyhow::Result<()> {
            buf.fill(7);
            Ok(())
        }
    }

    #[test]
    fn aes_is_written_as_spark_writes_it() {
        let aes = &Framed;
        let key = b"abcdefghijklmnop12345678ABCDEFGH";
        let sealed = encrypt(aes, b"Spark", key, Mode::Gcm, &[1; 12], b"aad").unwrap();
        assert_eq!(sealed.len(), 12 + 5 + 16, "GCM: the IV, the text, the tag");
        assert_eq!(&sealed[..12], &[1; 12]);
        assert_eq!(decrypt(aes, &sealed, key, Mode::Gcm, b"aad").unwrap(), b"Spark");
        assert!(decrypt(aes, &sealed, key, Mode::Gcm, b"another").is_err());
        assert_eq!(&encrypt(aes, b"Spark", key, Mode::Gcm, &[], &[]).unwrap()[..12], &[7; 12], "an empty IV is a random one");
        let cbc = encrypt(aes, b"Spark SQL", key, Mode::Cbc, &[], &[]).unwrap();
        assert_eq!((cbc.len(), &cbc[..16]), (16 + 16, &[7; 16][..]), "CBC: the IV, the padded text");
        assert_eq!(decrypt(aes, &cbc, key, Mode::Cbc, &[]).unwrap(), b"Spark SQL");
        let ecb = encrypt(aes, b"Spark SQL", &key[..16], Mode::Ecb, &[], &[]).unwrap();
        assert_eq!(ecb.len(), 16, "ECB: the padded text alone");
        assert_eq!(decrypt(aes, &ecb, &key[..16], Mode::Ecb, &[]).unwrap(), b"Spark SQL");
        assert!(decrypt(aes, &[0; 20], key, Mode::Gcm, &[]).is_err(), "too short for GCM");
        assert!(encrypt(aes, b"x", b"short", Mode::Gcm, &[], &[]).is_err());
        assert!(encrypt(aes, b"x", b"0000111122223333", Mode::Gcm, &[0; 16], &[]).is_err(), "GCM's IV is 12 bytes");
        assert!(encrypt(aes, b"x", b"0000111122223333", Mode::Ecb, &[0; 16], &[]).is_err());
        assert!(encrypt(aes, b"x", b"0000111122223333", Mode::Cbc, &[], b"aad").is_err());
        assert!(mode_of("gcm", "default").is_ok() && mode_of("GCM", "PKCS").is_err() && mode_of("CTR", "NONE").is_err());
    }
}
