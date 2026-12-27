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
// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-158.

use crate::reader::plain::{self, Double, Plain, Read, Span};
use arrow_schema::ArrowError;
use csv_core::{ReadRecordResult, Reader};

/// The estimated length of a field in bytes
const AVERAGE_FIELD_SIZE: usize = 8;

/// The minimum amount of data in a single read
const MIN_CAPACITY: usize = 1024;

/// [`RecordDecoder`] provides a push-based interface to decoder [`StringRecords`]
#[derive(Debug)]
pub struct RecordDecoder {
    delimiter: Reader,

    /// What splits whole records, many bytes at a time
    plain: Option<Plain>,

    /// The quotes to take out of the fields being split
    doubled: Vec<Double>,

    /// Whether `delimiter` may be part way through a record
    within: bool,

    /// What ends a line, if `delimiter` passes over lines of comment and the input's end isn't seen yet
    comments: Option<u8>,

    /// Whether the spans are of records given already
    flushed: bool,

    /// Whether `delimiter` read any of the records, whose fields have nothing between them
    joined: bool,

    /// The expected number of fields per row
    num_columns: usize,

    /// The current line number
    line_number: usize,

    /// Where in `data` each field read is
    spans: Vec<Span>,

    /// The ends of the current record's fields as `delimiter` tells them, from where the record's data starts
    ends: Vec<usize>,

    /// Where in `data` the record `delimiter` is part way through starts
    record_start: usize,

    /// The number of fields read for the current record
    current_field: usize,

    /// The number of rows buffered
    num_rows: usize,

    /// Decoded field data
    data: Vec<u8>,

    /// Offsets into data
    ///
    /// We track this independently of Vec to avoid re-zeroing memory
    data_len: usize,

    /// Whether rows with less than expected columns are considered valid
    ///
    /// Default value is false
    /// When enabled fills in missing columns with null
    truncated_rows: bool,
}

impl RecordDecoder {
    pub fn new(
        delimiter: Reader,
        plain: Option<Plain>,
        num_columns: usize,
        truncated_rows: bool,
    ) -> Self {
        Self {
            delimiter,
            plain,
            doubled: vec![],
            flushed: false,
            joined: false,
            within: true, // The first record goes to `delimiter`, which takes a byte order mark off
            comments: None,
            num_columns,
            line_number: 1,
            spans: vec![],
            ends: vec![0; num_columns],
            record_start: 0,
            current_field: 0,
            data_len: 0,
            data: vec![],
            num_rows: 0,
            truncated_rows,
        }
    }

    /// What ends a line, where `delimiter` takes some lines for comments
    pub fn with_comments(mut self, comments: Option<u8>) -> Self {
        self.comments = comments;
        self
    }

    /// Decodes records from `input` returning the number of records and bytes read
    ///
    /// Note: this expects to be called with an empty `input` to signal EOF
    pub fn decode(&mut self, input: &[u8], to_read: usize) -> Result<(usize, usize), ArrowError> {
        if to_read == 0 {
            return Ok((0, 0));
        }

        // A comment that the input's end cuts is a record of one empty field to csv-core, and none
        // where its line ends. (Nothing of a record is decoded yet, so an end of line adds nothing.)
        let between = self.current_field == 0 && self.data_len == self.record_start;
        if let (true, true, Some(end)) = (input.is_empty(), between, self.comments) {
            self.comments = None;
            let (read, _) = self.decode(&[end], to_read)?;
            if read > 0 {
                return Ok((read, 0));
            }
            self.data_len = self.record_start; // (the end of line went into a quote left open)
        }

        if std::mem::take(&mut self.flushed) {
            self.spans.clear();
        }
        self.spans.reserve(to_read * self.num_columns);

        // The current offset into `input`
        let mut input_offset = 0;

        // The number of rows decoded in this pass
        let mut read = 0;

        // The fields of a record begun in the pass before
        let carried = self.current_field;

        loop {
            if let (false, Some(plain)) = (self.within, self.plain) {
                let rows = to_read - read;
                let Read { records, bytes } = plain::records(
                    plain,
                    &input[input_offset..],
                    rows,
                    self.num_columns,
                    self.data_len,
                    &mut self.spans,
                    &mut self.doubled,
                );
                // (the records as they came, the marks between their fields too: a span says where each field is)
                self.data.truncate(self.data_len);
                if records > 0 {
                    // (blank lines alone are not kept)
                    self.data
                        .extend_from_slice(&input[input_offset..input_offset + bytes]);
                    plain::undouble(&mut self.doubled, &mut self.data, &mut self.spans);
                    self.data_len += bytes;
                }
                input_offset += bytes;
                read += records;
                self.num_rows += records;
                self.line_number += records;
                if read == to_read || (input_offset == input.len() && !input.is_empty()) {
                    return Ok((read, input_offset));
                }
            }

            // Reserve necessary space in output data based on best estimate
            let capacity = match self.plain {
                Some(_) => self.num_columns * AVERAGE_FIELD_SIZE,
                None => (to_read - read) * self.num_columns * AVERAGE_FIELD_SIZE,
            };
            let estimated_data = capacity.max(MIN_CAPACITY);
            if self.data.len() < self.data_len + estimated_data {
                self.data.resize(self.data_len + estimated_data, 0);
            }

            // Try to read a record
            loop {
                if self.current_field == 0 && !self.within {
                    self.record_start = self.data_len;
                }
                let (result, bytes_read, bytes_written, end_positions) =
                    self.delimiter.read_record(
                        &input[input_offset..],
                        &mut self.data[self.data_len..],
                        &mut self.ends[self.current_field..],
                    );
                self.within = true;

                self.current_field += end_positions;
                input_offset += bytes_read;
                self.data_len += bytes_written;

                match result {
                    ReadRecordResult::End | ReadRecordResult::InputEmpty => {
                        // Reached end of input
                        return Ok((read, input_offset));
                    }
                    // Need to allocate more capacity
                    ReadRecordResult::OutputFull => break,
                    ReadRecordResult::OutputEndsFull => {
                        let most = carried + (to_read - read) * self.num_columns;
                        if self.ends.len() < most {
                            self.ends.resize(most, 0); // (to tell how many fields it has)
                            continue;
                        }
                        return Err(ArrowError::CsvError(format!(
                            "incorrect number of fields for line {}, expected {} got more than {}",
                            self.line_number, self.num_columns, self.current_field
                        )));
                    }
                    ReadRecordResult::Record => {
                        if self.current_field != self.num_columns
                            && !(self.truncated_rows && self.current_field < self.num_columns)
                        {
                            return Err(ArrowError::CsvError(format!(
                                "incorrect number of fields for line {}, expected {} got {}",
                                self.line_number, self.num_columns, self.current_field
                            )));
                        }
                        // If the number of fields is less than expected, pad with nulls
                        let last = self.ends[..self.current_field].last().copied().unwrap_or(0);
                        self.ends[self.current_field..self.num_columns.max(self.current_field)]
                            .fill(last);
                        plain::keep(
                            &self.ends[..self.num_columns],
                            self.record_start,
                            &mut self.spans,
                        )?;
                        self.record_start = self.data_len;
                        self.joined = true;

                        read += 1;
                        self.current_field = 0;
                        self.within = false;
                        self.line_number += 1;
                        self.num_rows += 1;

                        if read == to_read {
                            // Read sufficient rows
                            return Ok((read, input_offset));
                        }

                        if input.len() == input_offset {
                            // Input exhausted, need to read more
                            // Without this read_record will interpret the empty input
                            // byte array as indicating the end of the file
                            return Ok((read, input_offset));
                        }
                        if self.plain.is_some() {
                            break;
                        }
                    }
                }
            }
        }
    }

    /// Returns the current number of buffered records
    pub fn len(&self) -> usize {
        self.num_rows
    }

    /// Returns true if the decoder is empty
    pub fn is_empty(&self) -> bool {
        self.num_rows == 0
    }

    /// Clears the current contents of the decoder
    pub fn clear(&mut self) {
        // This does not reset current_field to allow clearing part way through a record
        self.spans.clear();
        self.record_start = 0;
        self.data_len = 0;
        self.num_rows = 0;
    }

    /// Flushes the current contents of the reader
    pub fn flush(&mut self) -> Result<StringRecords<'_>, ArrowError> {
        if self.current_field != 0 {
            return Err(ArrowError::CsvError(
                "Cannot flush part way through record".to_string(),
            ));
        }

        // Need to truncate data t1o the actual amount of data read
        let invalid = |idx: usize| {
            let field = idx % self.num_columns + 1;
            let line_offset = self.line_number - self.num_rows;
            let line = line_offset + idx / self.num_columns;

            ArrowError::CsvError(format!(
                "Encountered invalid UTF-8 data for line {line} and field {field}"
            ))
        };
        let data = std::str::from_utf8(&self.data[..self.data_len]).map_err(|e| {
            let valid_up_to = e.valid_up_to();

            // We can't use binary search because of empty fields
            let idx = self
                .spans
                .iter()
                .rposition(|x| x.start as usize <= valid_up_to)
                .unwrap_or(0);
            invalid(idx)
        })?;
        // `delimiter` writes fields with nothing between them, so half a character at the end of one and half at the
        // start of the next are text together, though neither is
        if self.joined {
            let cut = |x: &Span| !data.is_char_boundary(x.start as usize);
            if let Some(idx) = self.spans.iter().position(cut) {
                return Err(invalid(idx - 1));
            }
        }

        let num_rows = self.num_rows;

        // Reset state (the spans go as the next records are read)
        self.data_len = 0;
        self.record_start = 0;
        self.num_rows = 0;
        self.joined = false;
        self.flushed = true;

        Ok(StringRecords {
            num_rows,
            num_columns: self.num_columns,
            spans: &self.spans,
            data,
        })
    }
}

/// A collection of parsed, UTF-8 CSV records
#[derive(Debug)]
pub struct StringRecords<'a> {
    num_columns: usize,
    num_rows: usize,
    spans: &'a [Span],
    data: &'a str,
}

impl<'a> StringRecords<'a> {
    fn get(&self, index: usize) -> StringRecord<'a> {
        let field_idx = index * self.num_columns;
        StringRecord {
            data: self.data,
            spans: &self.spans[field_idx..field_idx + self.num_columns],
        }
    }

    pub fn len(&self) -> usize {
        self.num_rows
    }

    pub fn iter(&self) -> impl Iterator<Item = StringRecord<'a>> + '_ {
        (0..self.num_rows).map(|x| self.get(x))
    }
}

/// A single parsed, UTF-8 CSV record
#[derive(Debug, Clone, Copy)]
pub struct StringRecord<'a> {
    data: &'a str,
    spans: &'a [Span],
}

impl<'a> StringRecord<'a> {
    pub fn get(&self, index: usize) -> &'a str {
        let Span { start, end } = self.spans[index];

        // SAFETY:
        // Parsing produces spans within the data, at valid byte boundaries
        unsafe { self.data.get_unchecked(start as usize..end as usize) }
    }
}

impl std::fmt::Display for StringRecord<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let num_fields = self.spans.len();
        write!(f, "[")?;
        for i in 0..num_fields {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{}", self.get(i))?;
        }
        write!(f, "]")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::reader::plain::{self, Plain};
    use crate::reader::records::RecordDecoder;
    use csv_core::Reader;
    use std::io::{BufRead, BufReader, Cursor};

    #[test]
    fn test_basic() {
        let csv = [
            "foo,bar,baz",
            "a,b,c",
            "12,3,5",
            "\"asda\"\"asas\",\"sdffsnsd\", as",
        ]
        .join("\n");

        let mut expected = vec![
            vec!["foo", "bar", "baz"],
            vec!["a", "b", "c"],
            vec!["12", "3", "5"],
            vec!["asda\"asas", "sdffsnsd", " as"],
        ]
        .into_iter();

        let mut reader = BufReader::with_capacity(3, Cursor::new(csv.as_bytes()));
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 3, false);

        loop {
            let to_read = 3;
            let mut read = 0;
            loop {
                let buf = reader.fill_buf().unwrap();
                let (records, bytes) = decoder.decode(buf, to_read - read).unwrap();

                reader.consume(bytes);
                read += records;

                if read == to_read || bytes == 0 {
                    break;
                }
            }
            if read == 0 {
                break;
            }

            let b = decoder.flush().unwrap();
            b.iter().zip(&mut expected).for_each(|(record, expected)| {
                let actual = (0..3)
                    .map(|field_idx| record.get(field_idx))
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected)
            });
        }
        assert!(expected.next().is_none());
    }

    #[test]
    fn test_invalid_fields() {
        let csv = "a,b\nb,c\na\n";
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 2, false);
        let err = decoder.decode(csv.as_bytes(), 4).unwrap_err().to_string();

        let expected = "Csv error: incorrect number of fields for line 3, expected 2 got 1";

        assert_eq!(err, expected);

        // Test with initial skip
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 2, false);
        let (skipped, bytes) = decoder.decode(csv.as_bytes(), 1).unwrap();
        assert_eq!(skipped, 1);
        decoder.clear();

        let remaining = &csv.as_bytes()[bytes..];
        let err = decoder.decode(remaining, 3).unwrap_err().to_string();
        assert_eq!(err, expected);
    }

    #[test]
    fn test_skip_insufficient_rows() {
        let csv = "a\nv\n";
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 1, false);
        let (read, bytes) = decoder.decode(csv.as_bytes(), 3).unwrap();
        assert_eq!(read, 2);
        assert_eq!(bytes, csv.len());
    }

    #[test]
    fn test_truncated_rows() {
        let csv = "a,b\nv\n,1\n,2\n,3\n";
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 2, true);
        let (read, bytes) = decoder.decode(csv.as_bytes(), 5).unwrap();
        assert_eq!(read, 5);
        assert_eq!(bytes, csv.len());
    }

    /// A record that would end past what a span can say is an error, never a field cut short.
    #[test]
    fn test_record_past_a_span_returns_csv_error() {
        let mut spans = vec![];
        for (ends, start) in [
            ([1, 2], u32::MAX as usize - 1),
            ([0, 1], u32::MAX as usize),
            ([0, 0], 1 << 40),
        ] {
            let err = plain::keep(&ends, start, &mut spans).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Csv error: a batch of CSV records is over 4 GB"
            );
        }
        plain::keep(&[1, 1], u32::MAX as usize - 1, &mut vec![]).unwrap();
    }

    /// Half a character at the end of a field and half at the start of the next are refused, whoever split them
    #[test]
    fn test_a_character_cut_by_a_delimiter_is_refused() {
        for (data, plain) in [
            (&b"a,b\n\"x\"\"\xc3\",\xa9y\n"[..], None),
            (b"a,b\nx\xc3,\xa9y\n", None),
            (b"a,b\nx\xc3,\xa9y\n", Some(Plain::new(b',', b'"'))),
        ] {
            let mut decoder = RecordDecoder::new(Reader::new(), plain, 2, false);
            assert_eq!(decoder.decode(data, 2).unwrap(), (2, data.len()));
            // (asked again, it says so again)
            for _ in 0..2 {
                let err = decoder.flush().unwrap_err().to_string();
                assert_eq!(
                    err,
                    "Csv error: Encountered invalid UTF-8 data for line 2 and field 1"
                );
            }
        }
    }

    /// Blank lines, however many, are read past and not held until the batch is whole
    #[test]
    fn test_blank_lines_are_not_held() {
        let mut decoder = RecordDecoder::new(Reader::new(), Some(Plain::new(b',', b'"')), 1, false);
        assert_eq!(decoder.decode(b"x\n", 2).unwrap(), (1, 2));
        let blank = vec![b'\n'; 1 << 16];
        for _ in 0..8 {
            assert_eq!(decoder.decode(&blank, 1).unwrap(), (0, blank.len()));
        }
        assert!(decoder.data.len() < blank.len());
        assert_eq!(decoder.decode(b"y\n", 1).unwrap(), (1, 2));
        let read = decoder.flush().unwrap();
        assert_eq!((read.get(0).get(0), read.get(1).get(0)), ("x", "y"));
    }

    /// Made-up files, whole and cut in pieces: the same fields, or the same refusal, as `csv_core` alone reads
    #[test]
    fn test_plain_records_are_what_csv_core_reads() {
        let mut seed = 99u64;
        let mut next = |n: usize| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as usize % n
        };
        let read = |data: &[u8], columns, piece: usize, rows, plain, truncated| {
            let mut decoder = RecordDecoder::new(Reader::new(), plain, columns, truncated);
            let mut out = vec![];
            for piece in data.chunks(piece).chain([&[][..]]) {
                let mut at = 0;
                loop {
                    let (records, bytes) = match decoder.decode(&piece[at..], rows - decoder.len())
                    {
                        Ok(read) => read,
                        Err(e) => return Err((out, e.to_string())),
                    };
                    at += bytes;
                    if decoder.len() == rows || piece.is_empty() {
                        let batch = decoder.flush().map_err(|e| (out.clone(), e.to_string()))?;
                        out.extend(batch.iter().map(|r| {
                            (0..columns)
                                .map(|i| r.get(i).to_string())
                                .collect::<Vec<_>>()
                        }));
                    }
                    if at == piece.len() && (records, bytes) != (rows, 0) {
                        break;
                    }
                }
            }
            Ok(out)
        };
        let mut whole = 0;
        for _ in 0..20_000 {
            let columns = 1 + next(4);
            let mut data = vec![];
            let ends = ["\n", "\r\n", "\r"][next(3)];
            for _ in 0..next(30) {
                let fields = if next(100) == 0 { next(6) } else { columns };
                for i in 0..fields {
                    data.extend_from_slice(if i > 0 { b"," } else { b"" });
                    let quoted = next(3) == 0;
                    data.extend_from_slice(if quoted { b"\"" } else { b"" });
                    for _ in 0..next(9) * next(9) {
                        let text = if quoted {
                            ["a", ",", "\"\"", "\r\n", "é"][next(5)]
                        } else {
                            ["a", "b", "é", " ", "-"][next(5)]
                        };
                        data.extend_from_slice(text.as_bytes());
                    }
                    data.extend_from_slice(if quoted { b"\"" } else { b"" });
                    data.extend_from_slice(if next(400) == 0 { b"\"x" } else { b"" });
                }
                data.extend_from_slice(ends.as_bytes());
            }
            data.truncate(data.len() - next(2).min(data.len()));
            let (piece, rows, truncated) = (1 + next(200), 1 + next(20), next(4) == 0);
            let plain = Some(Plain::new(b',', b'"'));
            let split = read(&data, columns, piece, rows, plain, truncated);
            let expected = read(&data, columns, piece, rows, None, truncated);
            assert_eq!(split, expected, "{:?}", String::from_utf8_lossy(&data));
            whole += split.is_ok() as usize;
        }
        assert!(whole > 10_000, "{whole}");
    }
}
