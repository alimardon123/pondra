//! A record read from its JSON by the one reader that reads it from bytes. serde makes a reader of each record for each kind of source it is
//! read from (bytes, a text, a `Value`), and those of the biggest records are 20 to 50 KB each: read in one way they are in the program, and
//! in a page's module, once.

use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use serde_json::{Map, Result, Value};

/// The record `text` holds.
pub fn read<T: DeserializeOwned>(text: &str) -> Result<T> { serde_json::from_slice(text.as_bytes()) }

/// The record `value` holds, written out and read again: for a small one, not on the way of rows.
pub fn held<T: DeserializeOwned>(value: &Value) -> Result<T> { serde_json::from_slice(&serde_json::to_vec(value)?) }

/// An enum written with its kind among its fields, `{"op": "drop_view", "name": "v"}`, as `#[serde(tag = "op")]` writes it. serde reads
/// that form through a copy of the fields of its own, and so makes a second reader of every record that a kind holds: 340 KB of them in
/// a page. Here the kind is moved out, and the record read as any other: `{"drop_view": {"name": "v"}}`. The enum derives serde's
/// traits with `#[serde(remote = "Self")]`, which makes them functions of its own for these to call; `reads`: Deserialize alone.
#[macro_export]
macro_rules! kind_inside {
    ($t:ty, $field:literal) => {
        impl serde::Serialize for $t {
            fn serialize<S: serde::Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
                let mut text = vec![];
                <$t>::serialize(self, &mut serde_json::Serializer::new(&mut text)).map_err(serde::ser::Error::custom)?;
                serde::Serialize::serialize(&*$crate::from_json::moved_in(text, $field).map_err(serde::ser::Error::custom)?, to)
            }
        }
        $crate::kind_inside!(reads $t, $field);
    };
    (reads $t:ty, $field:literal) => {
        impl<'de> serde::Deserialize<'de> for $t {
            fn deserialize<D: serde::Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
                let record = <serde_json::Value as serde::Deserialize>::deserialize(from)?;
                $crate::from_json::moved_out(record, $field, |from| <$t>::deserialize(from)).map_err(serde::de::Error::custom)
            }
        }
    };
}

/// `{"kind": {…}}`, or `"kind"` of one that has no fields, as `{"field": "kind", …}`.
pub fn moved_in(record: Vec<u8>, field: &str) -> Result<Box<RawValue>> {
    let text = String::from_utf8(record).expect("JSON is UTF-8");
    let (kind, fields) = match text.strip_prefix('{').and_then(|t| t.strip_suffix('}')).and_then(|t| t.split_once(':')) {
        Some((kind, fields)) => (kind, fields.strip_prefix('{').expect("a kind holds fields")), // (`fields`: with the `}` that ends them)
        None => (&*text, "}"),
    };
    let comma = if fields == "}" { "" } else { "," };
    RawValue::from_string(format!("{{\"{field}\":{kind}{comma}{fields}"))
}

/// The record that `{"field": "kind", …}` holds, read by `read` as `{"kind": {…}}`, or as `"kind"` where it has no fields.
pub fn moved_out<T>(record: Value, field: &str, read: impl Fn(&mut serde_json::Deserializer<serde_json::de::SliceRead>) -> Result<T>) -> Result<T> {
    let missing = || serde::de::Error::custom(format!("missing field `{field}`"));
    let Value::Object(mut fields) = record else { return Err(missing()) };
    let Some(Value::String(kind)) = fields.shift_remove(field) else { return Err(missing()) };
    let of = |record: Value| read(&mut serde_json::Deserializer::from_slice(&serde_json::to_vec(&record)?));
    let bare = fields.is_empty();
    let whole = || Value::Object(Map::from_iter([(kind.clone(), Value::Object(fields.clone()))]));
    match bare {
        true => of(Value::String(kind.clone())).or_else(|_| of(whole())), // (a kind with no fields, or one whose fields are all left out)
        false => of(whole()),
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
    #[serde(tag = "op", rename_all = "snake_case")]
    enum Theirs {
        Bare,
        Made { name: String, n: u64, #[serde(default, skip_serializing_if = "Option::is_none")] text: Option<String> },
        Empty { #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] left: BTreeMap<String, f64> },
        Held(Held),
        Both { then: Box<Theirs>, all: Vec<Theirs> },
    }

    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
    #[serde(remote = "Self", rename_all = "snake_case")]
    enum Ours {
        Bare,
        Made { name: String, n: u64, #[serde(default, skip_serializing_if = "Option::is_none")] text: Option<String> },
        Empty { #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] left: BTreeMap<String, f64> },
        Held(Held),
        Both { then: Box<Ours>, all: Vec<Ours> },
    }
    crate::kind_inside!(Ours, "op");

    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct Held { op_of: String, bytes: Vec<u8> }

    /// It writes what serde writes with the kind among the fields, letter for letter, and reads it whichever field comes first.
    #[test]
    fn a_kind_inside_is_written_and_read_as_serde_does() {
        let made = |name: &str| (Theirs::Made { name: name.into(), n: u64::MAX, text: None }, Ours::Made { name: name.into(), n: u64::MAX, text: None });
        let held = Held { op_of: "a \"b\": {c}".into(), bytes: vec![0, 255] };
        let left = BTreeMap::from([("x".to_string(), 0.1 + 0.2)]);
        let ((a, b), (c, d)) = (made("ü}{\\"), made(""));
        let pairs = [
            (Theirs::Bare, Ours::Bare),
            (a.clone(), b.clone()),
            (Theirs::Empty { left: BTreeMap::new() }, Ours::Empty { left: BTreeMap::new() }),
            (Theirs::Empty { left: left.clone() }, Ours::Empty { left }),
            (Theirs::Held(held.clone()), Ours::Held(held)),
            (Theirs::Both { then: Box::new(Theirs::Bare), all: vec![a, c] }, Ours::Both { then: Box::new(Ours::Bare), all: vec![b, d] }),
        ];
        for (theirs, ours) in pairs {
            let text = serde_json::to_string(&theirs).unwrap();
            assert_eq!(serde_json::to_string(&ours).unwrap(), text);
            assert_eq!(serde_json::to_value(&ours).unwrap(), serde_json::to_value(&theirs).unwrap());
            assert_eq!(serde_json::from_str::<Ours>(&text).unwrap(), ours);
            assert_eq!(serde_json::from_value::<Ours>(serde_json::from_str(&text).unwrap()).unwrap(), ours);
        }
        assert_eq!(serde_json::from_str::<Ours>(r#"{"n": 1, "name": "v", "op": "made"}"#).unwrap(), Ours::Made { name: "v".into(), n: 1, text: None });
        for wrong in [r#"{"n": 1}"#, r#"{"op": "other"}"#, r#"{"op": "made", "n": 1}"#, "3"] {
            let (ours, theirs) = (serde_json::from_str::<Ours>(wrong).unwrap_err().to_string(), serde_json::from_str::<Theirs>(wrong));
            assert!(theirs.is_err() && !ours.is_empty(), "{wrong}: {ours}");
        }
    }
}
