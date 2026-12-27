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

// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-099.
//! DECIMALs that a file holds in 32 or 64 bits, read as the 128-bit ones of a batch at once: a
//! dictionary's values are widened when it is read, others a thousand at a time. A column was
//! read whole in its own width before, and then written again, every value of it.

use crate::arrow::array_reader::{ArrayReader, read_records, skip_records};
use crate::arrow::decoder::DictIndexDecoder;
use crate::arrow::record_reader::GenericRecordReader;
use crate::basic::Encoding;
use crate::column::page::PageIterator;
use crate::column::reader::decoder::{ColumnValueDecoder, ColumnValueDecoderImpl};
use crate::data_type::DataType;
use crate::encodings::decoding::{Decoder, PlainDecoder};
use crate::encodings::rle::past_dictionary;
use crate::errors::{ParquetError, Result};
use crate::schema::types::ColumnDescPtr;
use arrow_array::{ArrayRef, Decimal128Array};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::DataType as ArrowType;
use bytes::Bytes;
use std::any::Any;
use std::sync::Arc;

/// Reads a column of `T` (INT32 or INT64) as Decimal128.
pub(super) struct DecimalArrayReader<T: DataType>
where
    T::T: Copy + Default + Into<i128>,
{
    data_type: ArrowType,
    pages: Box<dyn PageIterator>,
    def_levels_buffer: Option<Vec<i16>>,
    rep_levels_buffer: Option<Vec<i16>>,
    record_reader: GenericRecordReader<Vec<i128>, WideDecoder<T>>,
}

impl<T: DataType> DecimalArrayReader<T>
where
    T::T: Copy + Default + Into<i128>,
{
    /// `data_type` is a Decimal128; the rest is as `PrimitiveArrayReader::new` takes it.
    pub(super) fn new(
        pages: Box<dyn PageIterator>,
        column_desc: ColumnDescPtr,
        data_type: ArrowType,
        batch_size: usize,
        padding_threshold: Option<i16>,
    ) -> Self {
        let mut record_reader = GenericRecordReader::new(column_desc, batch_size);
        if let Some(threshold) = padding_threshold {
            record_reader.set_padding_threshold(threshold);
        }
        Self {
            data_type,
            pages,
            def_levels_buffer: None,
            rep_levels_buffer: None,
            record_reader,
        }
    }
}

impl<T: DataType> ArrayReader for DecimalArrayReader<T>
where
    T::T: Copy + Default + Into<i128>,
{
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn read_records(&mut self, batch_size: usize) -> Result<usize> {
        read_records(&mut self.record_reader, self.pages.as_mut(), batch_size)
    }

    fn consume_batch(&mut self) -> Result<ArrayRef> {
        let len = self.record_reader.values_written();
        let mut values = self.record_reader.consume_record_data();
        if values.len() < values.capacity() / 2 {
            values.shrink_to_fit(); // (a row group's last few rows)
        }
        let nulls = self
            .record_reader
            .consume_compact_bitmap()
            .and_then(|b| NullBuffer::from_unsliced_buffer(b, len));
        let array = Decimal128Array::try_new(ScalarBuffer::from(values), nulls)?
            .with_data_type(self.data_type.clone());
        self.def_levels_buffer = self.record_reader.consume_def_levels();
        self.rep_levels_buffer = self.record_reader.consume_rep_levels();
        self.record_reader.reset();
        Ok(Arc::new(array))
    }

    fn skip_records(&mut self, num_records: usize) -> Result<usize> {
        skip_records(&mut self.record_reader, self.pages.as_mut(), num_records)
    }

    fn get_def_levels(&self) -> Option<&[i16]> {
        self.def_levels_buffer.as_deref()
    }

    fn get_rep_levels(&self) -> Option<&[i16]> {
        self.rep_levels_buffer.as_deref()
    }

    fn max_def_level(&self) -> i16 {
        self.record_reader.max_def_level()
    }
}

/// The values of a column of `T`, widened.
struct WideDecoder<T: DataType> {
    /// What reads the pages that name no dictionary.
    narrow: ColumnValueDecoderImpl<T>,
    part: Vec<T::T>,
    dictionary: Option<Vec<i128>>,
    /// The current page's places in the dictionary; None: it is one of `narrow`'s.
    places: Option<DictIndexDecoder>,
}

/// How many values `narrow` reads at a time: they stay in the processor's cache until widened.
const PART: usize = 1024;

fn by_dictionary(encoding: Encoding) -> bool {
    #[allow(deprecated)] // (what version 1 of the format calls it)
    let first = Encoding::PLAIN_DICTIONARY;
    encoding == first || encoding == Encoding::RLE_DICTIONARY
}

impl<T: DataType> ColumnValueDecoder for WideDecoder<T>
where
    T::T: Copy + Default + Into<i128>,
{
    type Buffer = Vec<i128>;

    fn new(col: &ColumnDescPtr) -> Self {
        Self {
            narrow: ColumnValueDecoderImpl::new(col),
            part: vec![],
            dictionary: None,
            places: None,
        }
    }

    fn set_dict(
        &mut self,
        buf: Bytes,
        num_values: u32,
        encoding: Encoding,
        is_sorted: bool,
    ) -> Result<()> {
        if encoding != Encoding::PLAIN && !by_dictionary(encoding) {
            return self.narrow.set_dict(buf, num_values, encoding, is_sorted); // (it says no)
        }
        if self.dictionary.is_some() {
            return Err(general_err!("Column cannot have more than one dictionary"));
        }
        let mut plain = PlainDecoder::<T>::new(0);
        plain.set_data(buf, num_values as usize)?;
        let mut values = vec![T::T::default(); num_values as usize];
        let read = plain.get(&mut values)?;
        self.dictionary = Some(values[..read].iter().map(|v| (*v).into()).collect());
        Ok(())
    }

    fn set_data(
        &mut self,
        encoding: Encoding,
        data: Bytes,
        num_levels: usize,
        num_values: Option<usize>,
    ) -> Result<()> {
        self.places = None;
        if !by_dictionary(encoding) {
            return self.narrow.set_data(encoding, data, num_levels, num_values);
        }
        if self.dictionary.is_none() {
            return Err(general_err!(
                "a page of dictionary indices has no dictionary"
            ));
        }
        let bit_width = *data
            .first()
            .ok_or_else(|| eof_err!("Not enough bytes to decode bit_width"))?;
        if bit_width > 32 {
            return Err(general_err!(
                "Invalid or corrupted RLE bit width {}. Max allowed is 32",
                bit_width
            ));
        }
        self.places = Some(DictIndexDecoder::new(data, num_levels, num_values)?);
        Ok(())
    }

    fn read(&mut self, out: &mut Vec<i128>, num_values: usize) -> Result<usize> {
        let start = out.len();
        out.reserve(num_values);
        if let (Some(places), Some(dictionary)) = (&mut self.places, &self.dictionary) {
            return places.read(num_values, |places| {
                if past_dictionary(places, dictionary.len()) {
                    let past = places.iter().map(|&i| i as u32).max().unwrap_or(0);
                    return Err(general_err!(
                        "a place past the dictionary's {} values: {past}",
                        dictionary.len()
                    ));
                }
                // SAFETY: each place was checked to be one of the dictionary's
                out.extend(
                    places
                        .iter()
                        .map(|&i| unsafe { *dictionary.get_unchecked(i as usize) }),
                );
                Ok(())
            });
        }
        while out.len() < start + num_values {
            self.part.clear();
            let asked = PART.min(start + num_values - out.len());
            let read = self.narrow.read(&mut self.part, asked)?;
            out.extend(self.part.iter().map(|v| -> i128 { (*v).into() }));
            if read < asked {
                break;
            }
        }
        Ok(out.len() - start)
    }

    fn skip_values(&mut self, num_values: usize) -> Result<usize> {
        match &mut self.places {
            Some(places) => places.skip(num_values),
            None => self.narrow.skip_values(num_values),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::ArrowWriter;
    use crate::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
    use crate::file::properties::{WriterProperties, WriterVersion};
    use arrow_array::RecordBatch;
    use arrow_array::builder::{Decimal128Builder, ListBuilder};
    use arrow_select::concat::concat_batches;
    use arrow_select::filter::filter_record_batch;

    /// Decimals of 32 and 64 bits, by a dictionary and in each other encoding, with NULLs and in lists, are read as they
    /// were written: whole, a few rows at a time, and with rows left out.
    #[test]
    fn decimals_are_read_as_they_were_written() {
        let rows = 5_000i128;
        let value = |n: i128, few: bool| (n * 7_919 % if few { 90 } else { 1_000_003 } - 40) * 11;
        let column = |precision, few, nulls: i128| -> ArrayRef {
            let values = (0..rows).map(|n| (n % nulls != 1).then(|| value(n, few)));
            let values = values.collect::<Decimal128Array>();
            Arc::new(values.with_precision_and_scale(precision, 2).unwrap())
        };
        let of = Decimal128Builder::new().with_data_type(ArrowType::Decimal128(12, 2));
        let mut lists = ListBuilder::new(of);
        for n in 0..rows {
            for i in 0..n % 4 {
                lists
                    .values()
                    .append_option((i != 2).then(|| value(n + i, true)));
            }
            lists.append(n % 7 != 0);
        }
        let none: i128 = 1 << 60;
        let columns: [(&str, ArrayRef); 7] = [
            ("few of 32 bits", column(9, true, none)),
            ("many of 32 bits", column(9, false, 5)),
            ("few of 64 bits", column(15, true, none)),
            ("few of 64 bits, and NULLs", column(18, true, 3)),
            ("many of 64 bits", column(10, false, none)),
            ("many of 64 bits, and NULLs", column(18, false, 4)),
            ("lists", Arc::new(lists.finish())),
        ];
        let written = RecordBatch::try_from_iter(columns).unwrap();
        let kept = (0..rows)
            .map(|n| Some(n / 37 % 3 == 1 || n > 4_800))
            .collect();
        let selected = RowSelection::from_filters(&[kept]);
        let kept = (0..rows)
            .map(|n| Some(n / 37 % 3 == 1 || n > 4_800))
            .collect();
        let selected_rows = filter_record_batch(&written, &kept).unwrap();
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for encoding in [
                None,
                Some(Encoding::PLAIN),
                Some(Encoding::DELTA_BINARY_PACKED),
                Some(Encoding::BYTE_STREAM_SPLIT),
            ] {
                let mut properties = WriterProperties::builder()
                    .set_writer_version(version)
                    .set_data_page_row_count_limit(700)
                    .set_write_batch_size(100)
                    .set_dictionary_page_size_limit(3_000) // (a dictionary, and then values past it)
                    .set_dictionary_enabled(encoding.is_none());
                if let Some(encoding) = encoding {
                    properties = properties.set_encoding(encoding);
                }
                let mut file = vec![];
                let mut writer =
                    ArrowWriter::try_new(&mut file, written.schema(), Some(properties.build()))
                        .unwrap();
                writer.write(&written).unwrap();
                writer.close().unwrap();
                let file = Bytes::from(file);
                let read = |rows: usize, selected: Option<&RowSelection>| {
                    let mut reader = ParquetRecordBatchReaderBuilder::try_new(file.clone())
                        .unwrap()
                        .with_batch_size(rows);
                    if let Some(selected) = selected {
                        reader = reader.with_row_selection(selected.clone());
                    }
                    let batches = reader
                        .build()
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    concat_batches(&written.schema(), &batches).unwrap()
                };
                for rows in [1, 100, 1_024, 5_000] {
                    assert_eq!(read(rows, None), written, "{version:?} {encoding:?} {rows}");
                    let some = read(rows, Some(&selected));
                    assert_eq!(some, selected_rows, "{version:?} {encoding:?} {rows}");
                }
                let last =
                    RowSelection::from(vec![RowSelector::skip(4_990), RowSelector::select(10)]);
                assert_eq!(read(3, Some(&last)), written.slice(4_990, 10));
            }
        }
    }
}
