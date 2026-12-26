// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
// Added for Pondra: https://github.com/alimardon123/pondra, ADR-166.

//! Decimals of more digits than 8 bytes hold, as fixed runs of big-endian bytes, straight from Arrow's numbers: no value is made bytes
//! of its own on the way. They have a dictionary with either version of the writer (every reader of Parquet takes one).

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::Array;
use arrow_schema::DataType;

use crate::arrow::schema::decimal_length_from_precision;
use crate::basic::Encoding;
use crate::bloom_filter::Sbbf;
use crate::column::writer::encoder::{ColumnValueEncoder, DataPageValues, DictionaryPage, create_bloom_filter};
use crate::data_type::{ByteArray, FixedLenByteArray};
use crate::encodings::rle::RleEncoder;
use crate::errors::{ParquetError, Result};
use crate::file::properties::{EnabledStatistics, WriterProperties};
use crate::geospatial::statistics::GeospatialStatistics;
use crate::schema::types::ColumnDescPtr;
use crate::util::bit_util::num_required_bits;
use crate::util::seen::Seen;

/// The column's dictionary, and the places in it of the page under way.
#[derive(Default)]
struct Dictionary {
    seen: Seen<[u64; 2]>,
    values: Vec<i128>,
    places: Vec<u64>,
}

pub struct DecimalEncoder {
    /// How many bytes a value takes: the last ones of its 16.
    width: usize,
    dictionary: Option<Dictionary>,
    /// The page under way once there is no dictionary.
    plain: Vec<u8>,
    count: usize,
    statistics: bool,
    range: Option<(i128, i128)>,
    bloom_filter: Option<Sbbf>,
    bloom_filter_target_fpp: f64,
}

impl DecimalEncoder {
    /// Does it write a column of these properties? (Asked for another encoding than PLAIN, the general writer does.)
    pub fn takes(descr: &ColumnDescPtr, props: &WriterProperties) -> bool {
        let encoding = props.encoding(descr.path()).unwrap_or(match props.writer_version() {
            crate::file::properties::WriterVersion::PARQUET_1_0 => Encoding::PLAIN,
            crate::file::properties::WriterVersion::PARQUET_2_0 => Encoding::DELTA_BYTE_ARRAY,
        });
        encoding == Encoding::PLAIN && (9..=16).contains(&descr.type_length())
    }

    fn bytes(&self) -> Range<usize> {
        16 - self.width..16
    }

    fn put(&mut self, values: impl Iterator<Item = i128> + Clone) {
        if self.statistics {
            let (min, max) = self.range.unwrap_or((i128::MAX, i128::MIN));
            let (min, max) = values.clone().fold((min, max), |(min, max), v| (min.min(v), max.max(v)));
            self.range = (min <= max).then_some((min, max));
        }
        let bytes = self.bytes();
        if let Some(filter) = &mut self.bloom_filter {
            values.clone().for_each(|v| filter.insert(&v.to_be_bytes()[bytes.clone()]));
        }
        let Some(Dictionary { seen, values: all, places }) = &mut self.dictionary else {
            // (whole numbers are appended, and what a shorter one leaves over is written over by the next)
            for v in values {
                let start = self.plain.len();
                self.plain.extend_from_slice(&(v << (8 * bytes.start)).to_be_bytes());
                self.plain.truncate(start + self.width);
            }
            return;
        };
        for v in values {
            let word = [v as u64, (v >> 64) as u64];
            let place = seen.find(word, |_| true).unwrap_or_else(|slot| {
                let place = all.len() as u32;
                all.push(v);
                seen.add(slot, word, place);
                place
            });
            places.push(place as u64);
        }
    }

    fn value(&self, v: i128) -> FixedLenByteArray {
        ByteArray::from(v.to_be_bytes()[self.bytes()].to_vec()).into()
    }
}

impl Dictionary {
    fn bit_width(&self) -> u8 {
        num_required_bits(self.values.len().saturating_sub(1) as u64)
    }
}

impl ColumnValueEncoder for DecimalEncoder {
    type T = FixedLenByteArray;
    type Values = dyn Array;

    fn try_new(descr: &ColumnDescPtr, props: &WriterProperties) -> Result<Self> {
        let (bloom_filter, bloom_filter_target_fpp) = create_bloom_filter(props, descr)?;
        Ok(Self {
            width: descr.type_length() as usize,
            dictionary: props.dictionary_enabled(descr.path()).then(Dictionary::default),
            plain: vec![],
            count: 0,
            statistics: props.statistics_enabled(descr.path()) != EnabledStatistics::None,
            range: None,
            bloom_filter,
            bloom_filter_target_fpp,
        })
    }

    fn write(&mut self, _values: &Self::Values, _offset: usize, _len: usize) -> Result<()> {
        unreachable!("should call write_gather instead")
    }

    fn write_gather(&mut self, values: &Self::Values, indices: &[usize]) -> Result<()> {
        let Some(values) = values.as_primitive_opt::<Decimal128Type>() else {
            return Err(general_err!("A column of decimals was given {} values", values.data_type()));
        };
        let values = values.values();
        // (a number of more digits than its type has, which Arrow lets in, is the one its bytes say)
        let cut = 8 * (16 - self.width);
        let of = |v: i128| v << cut >> cut;
        self.count += indices.len();
        let first = indices.first().copied().unwrap_or(0);
        let run = indices.iter().enumerate().fold(true, |all, (i, idx)| all & (*idx == first + i));
        match values.get(first..first + indices.len()) {
            Some(run_of) if run => self.put(run_of.iter().map(|v| of(*v))),
            _ => self.put(indices.iter().map(|idx| of(values[*idx]))),
        }
        Ok(())
    }

    fn count_values_within_byte_budget_gather(values: &Self::Values, indices: &[usize], byte_budget: usize) -> Option<usize> {
        let DataType::Decimal128(precision, _) = values.data_type() else {
            return None;
        };
        Some((byte_budget / decimal_length_from_precision(*precision) + 1).min(indices.len()))
    }

    fn num_values(&self) -> usize {
        self.count
    }

    fn has_dictionary(&self) -> bool {
        self.dictionary.is_some()
    }

    fn estimated_memory_size(&self) -> usize {
        let dictionary = self.dictionary.as_ref().map_or(0, |d| d.seen.bytes() + d.values.capacity() * 16 + d.places.capacity() * 8);
        dictionary + self.plain.capacity() + self.bloom_filter.as_ref().map_or(0, |f| f.estimated_memory_size())
    }

    fn estimated_dict_page_size(&self) -> Option<usize> {
        Some(self.dictionary.as_ref()?.values.len() * self.width)
    }

    fn estimated_data_page_size(&self) -> usize {
        match &self.dictionary {
            Some(d) => RleEncoder::max_buffer_size(d.bit_width(), d.places.len()),
            None => self.plain.len(),
        }
    }

    fn flush_dict_page(&mut self) -> Result<Option<DictionaryPage>> {
        let Some(d) = self.dictionary.take() else {
            return Ok(None);
        };
        if !d.places.is_empty() {
            return Err(general_err!("Must flush data pages before flushing dictionary"));
        }
        let mut page = Vec::with_capacity(d.values.len() * self.width);
        let bytes = self.bytes();
        d.values.iter().for_each(|v| page.extend_from_slice(&v.to_be_bytes()[bytes.clone()]));
        Ok(Some(DictionaryPage { buf: page.into(), num_values: d.values.len(), is_sorted: false }))
    }

    fn flush_data_page(&mut self) -> Result<DataPageValues<FixedLenByteArray>> {
        let range = self.range.take();
        let (buf, encoding) = match &mut self.dictionary {
            Some(d) => {
                let width = d.bit_width();
                let mut page = Vec::with_capacity(1 + RleEncoder::max_buffer_size(width, d.places.len()));
                page.push(width);
                let mut encoder = RleEncoder::new_from_buf(width, page);
                encoder.put_all(&d.places);
                d.places.clear();
                (encoder.consume(), Encoding::RLE_DICTIONARY)
            }
            None => {
                let next = Vec::with_capacity(self.plain.len());
                (std::mem::replace(&mut self.plain, next), Encoding::PLAIN)
            }
        };
        Ok(DataPageValues {
            buf: buf.into(),
            num_values: std::mem::take(&mut self.count),
            encoding,
            min_value: range.map(|(min, _)| self.value(min)),
            max_value: range.map(|(_, max)| self.value(max)),
            variable_length_bytes: None,
        })
    }

    fn flush_bloom_filter(&mut self) -> Option<Sbbf> {
        let mut filter = self.bloom_filter.take()?;
        filter.fold_to_target_fpp(self.bloom_filter_target_fpp);
        Some(filter)
    }

    fn flush_geospatial_statistics(&mut self) -> Option<Box<GeospatialStatistics>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef, Decimal128Array, RecordBatch};

    use crate::arrow::ArrowWriter;
    use crate::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use crate::basic::Encoding;
    use crate::file::properties::WriterProperties;
    use crate::file::statistics::Statistics;

    /// Few values, many (the dictionary is given up midway), none, and NULLs, of each width: read back as they were, with their
    /// least and greatest beside them.
    #[test]
    fn long_decimals_are_read_back_as_written() {
        for precision in [19u8, 21, 25, 30, 38] {
            let most = 10i128.pow(precision as u32) - 1;
            for (kinds, dictionary) in [(1i128, true), (300, true), (300, false), (40_000, true)] {
                let at = |i: i128| (i % kinds) * (most / kinds) * if i % 2 == 0 { 1 } else { -1 };
                for nulls in [1i128, 7, 0] {
                    let n = 50_000;
                    let values = Decimal128Array::from_iter((0..n).map(|i| (nulls == 0 || i % 7 < nulls - 1 || nulls == 1).then(|| at(i))));
                    let values: ArrayRef = Arc::new(if nulls == 1 { Decimal128Array::new_null(n as usize) } else { values }.with_precision_and_scale(precision, 4).unwrap());
                    let batch = RecordBatch::try_from_iter([("c", values.clone())]).unwrap();
                    let props = WriterProperties::builder().set_dictionary_enabled(dictionary).set_dictionary_page_size_limit(100_000).set_bloom_filter_enabled(true);
                    let mut w = ArrowWriter::try_new(vec![], batch.schema(), Some(props.build())).unwrap();
                    (0..n as usize).step_by(8192).for_each(|i| w.write(&batch.slice(i, 8192.min(n as usize - i))).unwrap());
                    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(w.into_inner().unwrap())).unwrap().with_batch_size(n as usize);
                    let column = reader.metadata().row_group(0).column(0).clone();
                    assert_eq!(column.dictionary_page_offset().is_some(), dictionary, "{precision} {kinds}");
                    assert_eq!(column.encodings().any(|e| e == Encoding::PLAIN), true);
                    let Some(Statistics::FixedLenByteArray(s)) = column.statistics() else { panic!("no statistics") };
                    let of = |b: &[u8]| b.iter().skip(1).fold(b[0] as i8 as i128, |v, b| v << 8 | *b as i128);
                    let there = values.as_any().downcast_ref::<Decimal128Array>().unwrap();
                    assert_eq!(s.min_opt().map(|v| of(v.data())), there.iter().flatten().min());
                    assert_eq!(s.max_opt().map(|v| of(v.data())), there.iter().flatten().max());
                    let back = reader.build().unwrap().next().unwrap().unwrap();
                    assert_eq!(back.column(0).as_ref(), values.as_ref(), "{precision} {kinds} {nulls}");
                }
            }
        }
    }

    /// Pages and the dictionary end at the sizes that the properties give them, however many rows come at once, and a number of
    /// more digits than its type has counts as what its bytes say.
    #[test]
    fn pages_keep_their_size_and_statistics_their_order() {
        let write = |values: Vec<i128>, props: crate::file::properties::WriterPropertiesBuilder| {
            let values: ArrayRef = Arc::new(Decimal128Array::from(values).with_precision_and_scale(19, 1).unwrap());
            let batch = RecordBatch::try_from_iter([("c", values)]).unwrap();
            let mut w = ArrowWriter::try_new(vec![], batch.schema(), Some(props.set_data_page_row_count_limit(usize::MAX).build())).unwrap();
            w.write(&batch).unwrap();
            let meta = w.finish().unwrap();
            (meta.offset_index().unwrap()[0][0].page_locations().len(), meta.row_group(0).column(0).clone())
        };
        let distinct = || (0..100_000i128).map(|i| i * 1_000_003).collect::<Vec<_>>();
        let props = || WriterProperties::builder().set_data_page_size_limit(50_000);
        let pages = write(distinct(), props().set_dictionary_enabled(false)).0;
        assert!((16..=20).contains(&pages), "900 KB in pages of 50: {pages}");
        let (_, column) = write(distinct(), props().set_dictionary_page_size_limit(50_000));
        let dictionary = column.data_page_offset() - column.dictionary_page_offset().unwrap();
        assert!((50_000..70_000).contains(&dictionary), "{dictionary}");
        let (_, column) = write(vec![1 << 71, 0, 5], props());
        let Some(Statistics::FixedLenByteArray(s)) = column.statistics() else { panic!("no statistics") };
        assert_eq!((s.min_opt().unwrap().data(), s.max_opt().unwrap().data()), (&(1u128 << 127).to_be_bytes()[..9], &5i128.to_be_bytes()[7..]));
    }
}
