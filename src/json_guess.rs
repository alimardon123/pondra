//! A JSON file's columns as its first objects show them, in one pass over their text: nothing is made of a value but what it adds to
//! what its column can be (`Shape`). Arrow's inference makes every value first, and a set of types for each, which took 6 ms of a query
//! over a file of a thousand objects that took 10.
//!
//! A column is what holds all its values: whole numbers and others are numbers, a list's items and an object's fields are looked at
//! alike, and where a value is a list or an object and another is not, or no one type holds two, it is text, the JSON text of each.
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use std::fmt;

const BOOLEAN: u8 = 1;
const WHOLE: u8 = 1 << 1;
const NUMBER: u8 = 1 << 2;
const TEXT: u8 = 1 << 3;

/// What the values of a column, of a list's items or of an object's field have been so far: nothing but nulls, single values (of which
/// kinds), lists, or objects, their fields in the order they first came in.
#[derive(Default)]
enum Shape {
    #[default]
    Unknown,
    One(u8),
    List(Box<Shape>),
    Object(Vec<(String, Shape)>),
}

impl Shape {
    /// A single value of the kind `kind`.
    fn one(&mut self, kind: u8) {
        *self = Shape::One(match self {
            Shape::Unknown => kind,
            Shape::One(kinds) => *kinds | kind,
            Shape::List(_) | Shape::Object(_) => TEXT,
        });
    }

    fn data_type(&self) -> DataType {
        match self {
            Shape::Unknown => DataType::Null,
            Shape::One(BOOLEAN) => DataType::Boolean,
            Shape::One(WHOLE) => DataType::Int64,
            Shape::One(kinds) if kinds & !(WHOLE | NUMBER) == 0 => DataType::Float64,
            Shape::One(_) => DataType::Utf8,
            Shape::List(item) => DataType::new_list(item.data_type(), true),
            Shape::Object(fields) => DataType::Struct(fields.iter().map(|(name, f)| Field::new(name, f.data_type(), true)).collect()),
        }
    }
}

/// The columns of the first `most` objects of `text`, one a line, and how many it holds of them. None where a line isn't one, which is
/// Arrow's to refuse, in its words.
pub(crate) fn guess(text: &[u8], most: usize) -> Option<(Schema, usize)> {
    let (mut all, mut read) = (Shape::Object(vec![]), 0);
    for line in text.split(|b| *b == b'\n').map(<[u8]>::trim_ascii).filter(|l| !l.is_empty()).take(most) {
        if line[0] != b'{' {
            return None;
        }
        let mut json = serde_json::Deserializer::from_slice(line);
        Seen(&mut all).deserialize(&mut json).ok()?;
        json.end().ok()?;
        read += 1;
    }
    let Shape::Object(fields) = all else { return None };
    Some((Schema::new(fields.iter().map(|(name, f)| Field::new(name, f.data_type(), true)).collect::<Vec<_>>()), read))
}

/// Reads one value into what its place has held.
struct Seen<'a>(&'a mut Shape);

impl<'de> DeserializeSeed<'de> for Seen<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, value: D) -> Result<(), D::Error> { value.deserialize_any(self) }
}

impl<'de> Visitor<'de> for Seen<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result { f.write_str("a JSON value") }

    fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        self.0.one(BOOLEAN);
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        self.0.one(WHOLE);
        Ok(())
    }

    fn visit_u64<E>(self, n: u64) -> Result<(), E> {
        self.0.one(if i64::try_from(n).is_ok() { WHOLE } else { NUMBER });
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        self.0.one(NUMBER);
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        self.0.one(TEXT);
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        if let Shape::Unknown = self.0 {
            *self.0 = Shape::List(Box::default());
        }
        match self.0 {
            Shape::List(item) => while items.next_element_seed(Seen(item))?.is_some() {},
            other => {
                other.one(TEXT);
                while items.next_element::<IgnoredAny>()?.is_some() {}
            }
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<(), A::Error> {
        if let Shape::Unknown = self.0 {
            *self.0 = Shape::Object(vec![]);
        }
        match self.0 {
            Shape::Object(fields) => {
                let mut next = 0;
                while let Some(at) = entries.next_key_seed(Key { fields, next })? {
                    entries.next_value_seed(Seen(&mut fields[at].1))?;
                    next = at + 1;
                }
            }
            other => {
                other.one(TEXT);
                while entries.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            }
        }
        Ok(())
    }
}

/// Reads a key as the place of its field, a new one at the end. Objects mostly have the same keys in the same order, so the field after
/// the last one read (`next`) is looked at first.
struct Key<'a> {
    fields: &'a mut Vec<(String, Shape)>,
    next: usize,
}

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, key: D) -> Result<usize, D::Error> { key.deserialize_str(self) }
}

impl Visitor<'_> for Key<'_> {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result { f.write_str("a key") }

    fn visit_str<E>(self, key: &str) -> Result<usize, E> {
        if self.fields.get(self.next).is_some_and(|(name, _)| name == key) {
            return Ok(self.next);
        }
        Ok(self.fields.iter().position(|(name, _)| name == key).unwrap_or_else(|| {
            self.fields.push((key.to_string(), Shape::Unknown));
            self.fields.len() - 1
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::json::reader::infer_json_schema;

    /// Files whose values Arrow infers a type for are given the same one, and their keys in the same order.
    #[test]
    fn a_files_columns_are_those_arrow_infers() {
        let values = ["null", "true", "5", "-5", "9223372036854775807", "9223372036854775808", "1.5", "1e3", "\"a\"", "\"\"", "\"\\u00e9\\n\"", "[]", "[null]", "[1, 2.5]", "[1, null, 2]", "[\"a\", true]", "[[1], [], [2.5]]",
            "[{\"p\": 1}, {\"q\": [true]}]", "{}", "{\"p\": 1, \"q\": null}", "{\"q\": 2.5, \"p\": {\"r\": []}}"];
        let mut same = 0;
        for a in values {
            for b in values {
                let text = format!("{{\"k\": 1, \"v\": {a}}}\n\n  {{\"w\": {b}, \"v\": {b}, \"k\": 2}}  \n{{\"k\": {a}, \"v\": null}}");
                let ours = guess(text.as_bytes(), 1000).unwrap();
                // (it refuses, or gives text for, a list or an object beside another value: this gives text)
                let theirs = infer_json_schema(text.as_bytes(), Some(1000));
                let nested = |v: &str| v.starts_with(['[', '{']);
                if nested(a) == nested(b) && a.starts_with('[') == b.starts_with('[') && !nested(a) {
                    assert_eq!(ours, theirs.unwrap(), "{text}");
                    same += 1;
                } else if let Ok(theirs) = theirs {
                    let kept = theirs.0.field(1).data_type() == ours.0.field(1).data_type();
                    assert!(kept || *ours.0.field(1).data_type() == DataType::Utf8, "{text}: {:?} for {:?}", ours.0.field(1), theirs.0.field(1));
                }
            }
        }
        assert_eq!(same, 121);
        assert_eq!(guess(b"{\"a\": 1}\n{\"a\": 2.5}\n", 1).unwrap().0.field(0).data_type(), &DataType::Int64, "no more objects than asked");
        for bad in ["{\"a\": 1", "{\"a\": 1} {\"a\": 2}", "[1]", "5", "{\"a\": \"\\q\"}", "{\"a\": 1}\n{a: 2}"] {
            assert!(guess(bad.as_bytes(), 1000).is_none(), "{bad}");
        }
        assert_eq!(guess(b"\n \n", 1000).unwrap(), (Schema::empty(), 0));
    }
}
