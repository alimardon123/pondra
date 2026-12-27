//! A record read from its JSON by the one reader that reads it from bytes. serde makes a reader of each record for each kind of source it is
//! read from (bytes, a text, a `Value`), and those of the biggest records are 20 to 50 KB each: read in one way they are in the program, and
//! in a page's module, once.

use serde::de::DeserializeOwned;
use serde_json::{Result, Value};

/// The record `text` holds.
pub fn read<T: DeserializeOwned>(text: &str) -> Result<T> { serde_json::from_slice(text.as_bytes()) }

/// The record `value` holds, written out and read again: for a small one, not on the way of rows.
pub fn held<T: DeserializeOwned>(value: &Value) -> Result<T> { serde_json::from_slice(&serde_json::to_vec(value)?) }
