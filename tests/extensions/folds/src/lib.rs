//! `folds`: the extension the host's tests load for an aggregate. `geo_mean(x)` is the geometric mean of a group's positive
//! numbers, kept as the sum of their logs and their count (`sum_ln`, `n`), so a partial state merges with another's. Built
//! for `wasm32-unknown-unknown` and made a component (tools/extension_fixture.sh), so it imports nothing.
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, UInt32Array};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

wit_bindgen::generate!({ path: "../../../wit", world: "extension-with-aggregates", generate_all });

struct Folds;

const DESCRIBE: &str = r#"{"name": "folds", "version": "0.1", "functions": [], "aggregates": [{"name": "geo_mean", "arguments": ["Float64"], "returns": "Float64", "state": ["Float64", "Int64"]}]}"#;

const AGGREGATE: &str = "geo_mean";

impl Guest for Folds {
    fn describe() -> String {
        DESCRIBE.to_string()
    }

    fn call(name: String, _batch: Vec<u8>) -> Result<Vec<u8>, String> {
        Err(format!("folds has no function {name}"))
    }

    fn update(name: String, states: Vec<u8>, rows: Vec<u8>) -> Result<Vec<u8>, String> {
        check(&name)?;
        let (mut sums, mut counts) = state_vectors(&read(&states)?)?;
        let rows = read(&rows)?;
        let values = floats(&rows, 0)?;
        let groups = groups(&rows)?;
        if values.len() != groups.len() {
            return Err("a row needs a value and a group".to_string());
        }
        let states = sums.len();
        for (value, group) in values.into_iter().zip(groups) {
            let Some(v) = value else { continue };
            let g = group.ok_or("a row names no group")? as usize;
            if v <= 0.0 {
                return Err(format!("geo_mean takes positive numbers, not {v}"));
            }
            let (sum, count) = sums.get_mut(g).zip(counts.get_mut(g)).ok_or_else(|| format!("a row names group {g}, not one of the {states} states"))?;
            *sum += v.ln();
            *count += 1;
        }
        write_states(&sums, &counts)
    }

    fn merge(name: String, states: Vec<u8>, partials: Vec<u8>) -> Result<Vec<u8>, String> {
        check(&name)?;
        let (mut sums, mut counts) = state_vectors(&read(&states)?)?;
        let partials = read(&partials)?;
        let partial_sums = floats(&partials, 0)?;
        let partial_counts = ints(&partials, 1)?;
        let groups = groups(&partials)?;
        if partial_sums.len() != groups.len() || partial_counts.len() != groups.len() {
            return Err("a partial needs a sum, a count and a group".to_string());
        }
        let states = sums.len();
        for ((sum, count), group) in partial_sums.into_iter().zip(partial_counts).zip(groups) {
            let (Some(sum), Some(count)) = (sum, count) else { continue };
            let g = group.ok_or("a partial names no group")? as usize;
            let (s, c) = sums.get_mut(g).zip(counts.get_mut(g)).ok_or_else(|| format!("a partial names group {g}, not one of the {states} states"))?;
            *s += sum;
            *c += count;
        }
        write_states(&sums, &counts)
    }

    fn finish(name: String, states: Vec<u8>) -> Result<Vec<u8>, String> {
        check(&name)?;
        let (sums, counts) = state_vectors(&read(&states)?)?;
        let answers: Vec<Option<f64>> = sums
            .iter()
            .zip(&counts)
            .map(|(sum, count)| (*count > 0).then(|| (sum / *count as f64).exp()))
            .collect();
        write(vec![Field::new("geo_mean", DataType::Float64, true)], vec![Arc::new(Float64Array::from(answers)) as ArrayRef])
    }
}

fn check(name: &str) -> Result<(), String> {
    if name == AGGREGATE {
        Ok(())
    } else {
        Err(format!("folds has no aggregate {name}"))
    }
}

/// The states as they are: a NULL state (a group not yet seen) is a sum of 0 over a count of 0.
fn state_vectors(states: &[RecordBatch]) -> Result<(Vec<f64>, Vec<i64>), String> {
    let sums = floats(states, 0)?.into_iter().map(|s| s.unwrap_or(0.0)).collect();
    let counts = ints(states, 1)?.into_iter().map(|c| c.unwrap_or(0)).collect();
    Ok((sums, counts))
}

/// The states to answer: a group with no count stays NULL in both columns.
fn write_states(sums: &[f64], counts: &[i64]) -> Result<Vec<u8>, String> {
    let sum_ln: Vec<Option<f64>> = sums.iter().zip(counts).map(|(s, c)| (*c > 0).then_some(*s)).collect();
    let n: Vec<Option<i64>> = counts.iter().map(|c| (*c > 0).then_some(*c)).collect();
    write(
        vec![Field::new("sum_ln", DataType::Float64, true), Field::new("n", DataType::Int64, true)],
        vec![Arc::new(Float64Array::from(sum_ln)) as ArrayRef, Arc::new(Int64Array::from(n))],
    )
}

fn read(bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    StreamReader::try_new(bytes, None)
        .map_err(|e| e.to_string())?
        .map(|batch| batch.map_err(|e| e.to_string()))
        .collect()
}

fn floats(batches: &[RecordBatch], column: usize) -> Result<Vec<Option<f64>>, String> {
    let mut out = vec![];
    for batch in batches {
        let array = batch.column(column).as_any().downcast_ref::<Float64Array>().ok_or_else(|| format!("column {column} is not Float64"))?;
        out.extend(array.iter());
    }
    Ok(out)
}

fn ints(batches: &[RecordBatch], column: usize) -> Result<Vec<Option<i64>>, String> {
    let mut out = vec![];
    for batch in batches {
        let array = batch.column(column).as_any().downcast_ref::<Int64Array>().ok_or_else(|| format!("column {column} is not Int64"))?;
        out.extend(array.iter());
    }
    Ok(out)
}

/// The last column of each batch: the group a row belongs to.
fn groups(batches: &[RecordBatch]) -> Result<Vec<Option<u32>>, String> {
    let mut out = vec![];
    for batch in batches {
        let column = batch.num_columns().checked_sub(1).ok_or("a batch has a group column")?;
        let array = batch.column(column).as_any().downcast_ref::<UInt32Array>().ok_or("the group column is not UInt32")?;
        out.extend(array.iter());
    }
    Ok(out)
}

fn write(fields: Vec<Field>, columns: Vec<ArrayRef>) -> Result<Vec<u8>, String> {
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?;
    let mut out = vec![];
    let mut writer = StreamWriter::try_new(&mut out, &schema).map_err(|e| e.to_string())?;
    writer.write(&batch).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    drop(writer);
    Ok(out)
}

export!(Folds);
