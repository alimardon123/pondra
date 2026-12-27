//! What the reader of a CSV or JSON file refuses, said as Pondra says a refusal: Postgres's words and SQLSTATE for the value, then its
//! file, its column, and how to read it where the column's type is a guess from the file's first rows.
//!
//! Arrow's readers say it in words of their own (`Parser error: Error while parsing value 'x' as type 'Int64' for column 1 at line 3`,
//! the line counted from where a piece of the file begins), which has no code: a client got it as an internal error.
use crate::codes::Violation;
use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use std::collections::BTreeMap;
use std::sync::Arc;

/// What a reader is told of a file whose quoted values hold line ends.
pub const LINES_IN_VALUES: &str = "read it with newlines_in_values => true";

/// A value that its column's type doesn't take.
#[derive(Debug)]
pub struct Unread {
    /// What a cast of the value says.
    pub why: Violation,
    pub value: String,
    /// Its column as the file names it (a JSON key inside others by its path, `o.a`).
    pub column: String,
    place: String,
}

impl std::fmt::Display for Unread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} ({})", self.why, self.place) }
}

impl std::error::Error for Unread {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.why) }
}

impl From<Unread> for DataFusionError {
    fn from(u: Unread) -> DataFusionError { DataFusionError::External(Box::new(u)) }
}

impl Unread {
    /// `value` of `column`, whose type is `t`, in `file` where it is known.
    pub fn of(value: &str, t: &DataType, column: &str, file: Option<&str>) -> Unread {
        let place = file.map(|f| format!("{f}, ")).unwrap_or_default() + &format!("column {column}");
        Unread { why: why(value, t), value: value.to_string(), column: column.to_string(), place }
    }
}

/// Why `value` is none of `t`: what its cast says, or, of a text that only the file's reader refuses, that it isn't one.
fn why(value: &str, t: &DataType) -> Violation {
    let t = if *t == DataType::Date64 { &DataType::Date32 } else { t }; // (a guessed DATE, read with its time: `ext_names::read_files`)
    let name = || crate::answer::cast_named(&crate::answer::type_name(t));
    let one: ArrayRef = Arc::new(StringArray::from(vec![value]));
    match crate::leaves::cast_as(&one, t, false).map_err(anyhow::Error::from) {
        Err(e) if !t.is_nested() => Violation(crate::codes::words(&e), crate::codes::of(&e)),
        _ if t.is_nested() || t.is_string() => Violation(format!("{value} is no {}", name()), "22P02"),
        _ => Violation(format!("invalid input syntax for type {}: \"{value}\"", name().to_lowercase()), "22P02"),
    }
}

/// What a statement says of the columns of the text files it reads: `columns` names them all, `types` some of them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Said {
    all: bool,
    types: String,
}

impl Said {
    pub fn of(options: &BTreeMap<String, String>) -> Said { Said { all: options.contains_key("columns"), types: options.get("types").cloned().unwrap_or_default() } }

    /// Whether the type of `column` is a guess from the files' first rows.
    pub fn guessed(&self, column: &str) -> bool { !self.all && !self.types.contains(&format!("{} ", crate::text::quoted(column))) } // (`"at" TIMESTAMP`)
}

/// The files of a scan, as their refusals need them.
#[derive(Clone)]
pub struct Files {
    /// The function that reads them, `read_csv`.
    pub function: &'static str,
    /// The columns their reader is given.
    pub columns: SchemaRef,
    pub said: Said,
}

impl Files {
    /// `e` of the reader of `file` (its name alone: a client isn't told the server's folders). `inside`: it reads a piece of the file that
    /// starts after its first byte, which begins with half of a row where that is inside a quoted value. (The piece before, which ends
    /// there, is refused; the two are read at once.)
    pub fn refused(&self, e: DataFusionError, file: &str, inside: bool) -> DataFusionError {
        let DataFusionError::ArrowError(e, trace) = e else { return e };
        let told = match &*e {
            ArrowError::ParseError(words) => cell(words).and_then(|(at, value)| {
                let field = self.columns.fields().get(at)?;
                Some(self.unread(&[field.name()], value, field.data_type(), file))
            }),
            ArrowError::JsonError(words) => self.json(words, file),
            _ => None,
        };
        match (told, *e) {
            (Some(told), _) => told,
            (None, ArrowError::CsvError(words)) => {
                let hint = if inside { format!("(if a quoted value of {file} holds line ends, {LINES_IN_VALUES})") } else { format!("({file})") };
                DataFusionError::ArrowError(Box::new(ArrowError::CsvError(format!("{words} {hint}"))), trace)
            }
            (None, e) => DataFusionError::ArrowError(Box::new(e), trace),
        }
    }

    /// What the JSON reader refuses with `words`: a value, or a key that no column has.
    fn json(&self, words: &str, file: &str) -> Option<DataFusionError> {
        let (mut path, mut rest) = (vec![], words);
        while let Some((field, tail)) = rest.strip_prefix("whilst decoding field '").and_then(|r| r.split_once("': ")) {
            path.push(field);
            rest = tail;
        }
        if let Some(key) = rest.strip_prefix("column '").and_then(|r| r.strip_suffix("' missing from schema")) {
            return Some(late_key(&path, key));
        }
        let list = rest.starts_with("expected [ ");
        let decimal = || rest.strip_prefix("can't parse the string value ").and_then(|r| r.strip_suffix(" to decimal")).or_else(|| rest.strip_prefix("parse decimal overflow (")?.strip_suffix(')'));
        let value = match (rest.strip_prefix("failed to parse "), decimal()) {
            (Some(of), _) => match of.strip_prefix('"') {
                Some(text) => text.split_once("\" as ")?.0,
                None => of.split_once(" as ")?.0,
            },
            (None, Some(text)) => text,
            (None, None) => {
                let value = rest.strip_prefix("expected ")?.split_once(" got ")?.1;
                value.strip_prefix('"').and_then(|v| v.strip_suffix('"')).unwrap_or(value)
            }
        };
        let mut t = self.columns.field_with_name(path.first()?).ok()?.data_type();
        for key in &path[1..] {
            let DataType::Struct(fields) = item(t) else { return None };
            t = fields.find(key)?.1.data_type();
        }
        Some(self.unread(&path, value, if list { t } else { item(t) }, file))
    }

    /// `value` at `path` in the files' columns, refused as a `t`, with the way to read it where the type is a guess.
    fn unread(&self, path: &[impl AsRef<str>], value: &str, t: &DataType, file: &str) -> DataFusionError {
        let column = path.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(".");
        let mut out = Unread::of(value, t, &column, Some(file));
        let top = path[0].as_ref();
        if self.said.guessed(top) && !t.is_nested() && !value.starts_with(['{', '[']) {
            let number = t.is_integer() && value.parse::<f64>().is_ok_and(f64::is_finite);
            let to = if number { "DOUBLE" } else { "VARCHAR" };
            let whole = self.columns.field_with_name(top).map(|f| f.data_type());
            out.place += &match whole {
                Ok(DataType::List(of)) if path.len() == 1 && !of.data_type().is_nested() => self.way(top, &format!("{to}[]")),
                Ok(whole) if whole.is_nested() => self.way(top, "STRUCT(…)"),
                _ => self.way(top, to),
            };
        }
        out.into()
    }

    /// How a column whose type is a guess is read as `t`.
    fn way(&self, column: &str, t: &str) -> String { format!(", whose type is guessed from the first rows: name it, {}(…, types => {{'{column}': '{t}'}})", self.function) }
}

/// `e` of a piece of a CSV file that has `lines` lines before it: the line it names is counted from the file's start.
pub fn further(e: DataFusionError, lines: usize) -> DataFusionError {
    let DataFusionError::ArrowError(e, trace) = e else { return e };
    let counted = |words: &str| {
        let (head, rest) = words.split_once(" line ")?;
        let tail = rest.trim_start_matches(|c: char| c.is_ascii_digit());
        let line: usize = rest[..rest.len() - tail.len()].parse().ok()?;
        Some(format!("{head} line {}{tail}", line + lines))
    };
    let e = match *e {
        ArrowError::CsvError(words) => ArrowError::CsvError(counted(&words).unwrap_or(words)),
        e => e,
    };
    DataFusionError::ArrowError(Box::new(e), trace)
}

/// The type of a list's values, at any depth, or the type itself.
fn item(t: &DataType) -> &DataType {
    match t {
        DataType::List(f) | DataType::LargeList(f) => item(f.data_type()),
        t => t,
    }
}

/// The column (from 0) and the text that the CSV reader refuses with `words`.
fn cell(words: &str) -> Option<(usize, &str)> {
    if let Some(rest) = words.strip_prefix("Error while parsing value '") {
        let (value, rest) = rest.split_once("' as type '")?;
        let (_, rest) = rest.split_once("' for column ")?;
        return Some((rest.split_once(' ')?.0.parse().ok()?, value));
    }
    let (column, rest) = words.strip_prefix("Error parsing column ")?.split_once(" at line ")?;
    let (_, rest) = rest.split_once("Error parsing timestamp from '")?;
    Some((column.parse().ok()?, rest.rsplit_once("': ")?.0))
}

/// A key no column has, inside the objects `path`, which the strict reader refuses: named, with the way out. The sample is the first
/// rows, so a key that comes later is the file's, not a fault of the query.
fn late_key(path: &[&str], key: &str) -> DataFusionError {
    let words = match path.first() {
        None => format!("{key}: a key the first rows don't have: name it, read_json(…, types => {{'{key}': 'VARCHAR'}}), or every column you want, columns => {{…}}, or leave such keys out, union_by_name => true"),
        Some(top) => format!("{}.{key}: a key the first rows don't have: name {top}'s type, read_json(…, types => {{'{top}': 'STRUCT(…)'}}) (STRUCT(…)[] for a list of them), or every column you want, columns => {{…}}, or leave such keys out, union_by_name => true", path.join(".")),
    };
    DataFusionError::External(Box::new(Violation(words, "22P02")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::json::ReaderBuilder;

    /// The rows Arrow's reader reads of `text` with `schema`, strict or not: the error it gives as it gives it.
    fn decode(schema: SchemaRef, strict: bool, text: &str) -> Result<usize, ArrowError> {
        let reader = ReaderBuilder::new(schema).with_strict_mode(strict).build(text.as_bytes())?;
        Ok(reader.collect::<Result<Vec<_>, ArrowError>>()?.iter().map(|b| b.num_rows()).sum())
    }

    #[test]
    fn a_key_no_column_has_is_refused_by_name_when_every_column_is_read() {
        let id = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let late = "{\"id\": 1, \"late\": 2}\n{\"id\": 2}\n";
        // (the whole file's columns, `id` alone: the strict reader refuses `late`; with `strict` off it is left out, as a partial read has it)
        assert_eq!(decode(id.clone(), false, late).ok(), Some(2));
        let Err(e) = decode(id.clone(), true, late) else { panic!("a key no column has is read") };
        assert_eq!(e.to_string(), "Json error: column 'late' missing from schema");
        let DataFusionError::External(v) = files(&id).refused(e.into(), "a.json", false) else { panic!("refused as a value, not as a read") };
        let v = v.downcast_ref::<crate::codes::Violation>().expect("a violation");
        assert_eq!((v.0.as_str(), v.1), ("late: a key the first rows don't have: name it, read_json(…, types => {'late': 'VARCHAR'}), or every column you want, columns => {…}, or leave such keys out, union_by_name => true", "22P02"));
        // (a key the schema has is read, so a whole file's keys that all have a column are fine)
        assert_eq!(decode(Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("late", DataType::Int64, true)])), true, late).ok(), Some(2));
    }

    #[test]
    fn a_nested_key_no_column_has_is_named_by_its_object() {
        let o = |fields: Vec<Field>| Field::new_struct("o", fields, true);
        let whole = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), o(vec![Field::new("a", DataType::Int64, true)])]));
        let text = "{\"id\": 1, \"o\": {\"a\": 1, \"b\": 2}}\n";
        let Err(e) = decode(whole.clone(), true, text) else { panic!("a nested key no column has is read") };
        assert_eq!(e.to_string(), "Json error: whilst decoding field 'o': column 'b' missing from schema");
        let DataFusionError::External(v) = files(&whole).refused(e.into(), "a.json", false) else { panic!("refused as a value, not as a read") };
        let v = v.downcast_ref::<crate::codes::Violation>().expect("a violation");
        assert_eq!(v.1, "22P02");
        assert!(v.0.starts_with("o.b: a key the first rows don't have: name o's type, read_json(…, types => {'o': 'STRUCT(…)'}) (STRUCT(…)[] for a list of them), or every column you want"), "{}", v.0);
        // (every key of the object has a field: read)
        let all = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), o(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Int64, true)])]));
        assert_eq!(decode(all, true, text).ok(), Some(1));
    }

    /// The files of `columns`, their types guessed but for those `types` names.
    fn scan(function: &'static str, columns: &SchemaRef, types: &str) -> Files {
        let said = Said::of(&BTreeMap::from([("types".to_string(), types.to_string())]));
        Files { function, columns: columns.clone(), said }
    }

    fn files(columns: &SchemaRef) -> Files { scan("read_json", columns, "") }

    /// What `f` says of the reader's error `e`, and the code.
    fn told(f: &Files, e: ArrowError) -> (String, &'static str) {
        let e = anyhow::Error::from(f.refused(e.into(), "a.x", false));
        (crate::codes::words(&e), crate::codes::of(&e))
    }

    #[test]
    fn a_json_value_that_is_not_its_columns_type_is_named() {
        let inner = Field::new_struct("o", vec![Field::new("a", DataType::Boolean, true)], true);
        let list = Field::new_list("l", Field::new_list_field(DataType::Int64, true), true);
        let columns: SchemaRef = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true), Field::new("s", DataType::Utf8, true), inner, list]));
        let f = files(&columns);
        let refused = |row: &str| told(&f, decode(columns.clone(), true, row).expect_err(row));
        let name = |column: &str, t: &str| format!("whose type is guessed from the first rows: name it, read_json(…, types => {{'{column}': '{t}'}}))");
        for (row, want) in [
            (r#"{"v": 7.5}"#, format!(r#"invalid input syntax for type bigint: "7.5" (a.x, column v, {}"#, name("v", "DOUBLE"))),
            (r#"{"v": "x' as "}"#, format!(r#"invalid input syntax for type bigint: "x' as " (a.x, column v, {}"#, name("v", "VARCHAR"))),
            (r#"{"v": true}"#, format!(r#"invalid input syntax for type bigint: "true" (a.x, column v, {}"#, name("v", "VARCHAR"))),
            (r#"{"v": {"b": 1}}"#, r#"invalid input syntax for type bigint: "{"b": 1}" (a.x, column v)"#.to_string()),
            (r#"{"s": [1]}"#, r#"[1] is no VARCHAR (a.x, column s)"#.to_string()),
            (r#"{"o": {"a": "x"}}"#, format!(r#"invalid input syntax for type boolean: "x" (a.x, column o.a, {}"#, name("o", "STRUCT(…)"))),
            (r#"{"l": [1, 2.5]}"#, format!(r#"invalid input syntax for type bigint: "2.5" (a.x, column l, {}"#, name("l", "DOUBLE[]"))),
            (r#"{"l": 1}"#, r#"1 is no BIGINT[] (a.x, column l)"#.to_string()),
        ] {
            assert_eq!(refused(row), (want, "22P02"), "{row}");
        }
        assert_eq!(refused(r#"{"v": 99999999999999999999}"#).1, "22003");
        let said = scan("read_json", &columns, r#""v" BIGINT"#);
        assert_eq!(told(&said, decode(columns.clone(), true, r#"{"v": "x"}"#).unwrap_err()).0, r#"invalid input syntax for type bigint: "x" (a.x, column v)"#, "a type the statement names is no guess");
        // (a decimal in an object, whose text the parser refuses)
        let columns: SchemaRef = Arc::new(Schema::new(vec![Field::new_struct("o", vec![Field::new("d", DataType::Decimal128(9, 2), true)], true)]));
        let said = scan("read_json", &columns, r#""o" STRUCT(d DECIMAL(9,2))"#);
        let refused = |row: &str| told(&said, decode(columns.clone(), true, row).expect_err(row));
        assert_eq!(refused(r#"{"o": {"d": "abc"}}"#), (r#"invalid input syntax for type numeric: "abc" (a.x, column o.d)"#.to_string(), "22P02"));
        assert_eq!(refused(r#"{"o": {"d": 12345678901}}"#), ("numeric field overflow (a.x, column o.d)".to_string(), "22003"));
        // (any other error is the reader's)
        assert!(!matches!(f.refused(ArrowError::JsonError("no value".to_string()).into(), "a.x", false), DataFusionError::External(_)));
        assert!(!matches!(f.refused(ArrowError::ParseError("x".to_string()).into(), "a.x", false), DataFusionError::External(_)));
    }

    #[test]
    fn a_csv_value_that_is_not_its_columns_type_is_named() {
        use datafusion::arrow::datatypes::TimeUnit;
        let columns: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("day", DataType::Date64, true),
        ]));
        let f = scan("read_csv", &columns, "");
        let refused = |row: &str| {
            let mut rows = datafusion::arrow::csv::ReaderBuilder::new(columns.clone()).build(row.as_bytes()).unwrap();
            told(&f, rows.next().unwrap().expect_err(row))
        };
        let name = |column: &str, t: &str| format!("(a.x, column {column}, whose type is guessed from the first rows: name it, read_csv(…, types => {{'{column}': '{t}'}}))");
        assert_eq!(refused("7.5,,"), (format!(r#"invalid input syntax for type bigint: "7.5" {}"#, name("v", "DOUBLE")), "22P02"));
        assert_eq!(refused("x,,"), (format!(r#"invalid input syntax for type bigint: "x" {}"#, name("v", "VARCHAR")), "22P02"));
        assert_eq!(refused(",soon,"), (format!(r#"invalid input syntax for type timestamp: "soon" {}"#, name("at", "VARCHAR")), "22007"));
        assert_eq!(refused(",,soon"), (format!(r#"invalid input syntax for type date: "soon" {}"#, name("day", "VARCHAR")), "22007"));
        assert_eq!(refused("1,"), ("Csv error: incorrect number of fields for line 1, expected 3 got 2 (a.x)".to_string(), "22P04"));
    }
}
