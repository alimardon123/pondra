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
use crate::aggregates::group_values::GroupValues;
use crate::aggregates::group_values::texts::Texts;
use arrow::array::{Array, ArrayRef};
use arrow::datatypes::DataType;
use datafusion_common::Result;
use datafusion_expr::EmitTo;
use std::mem::size_of;

/// A [`GroupValues`] storing single column of Utf8View/BinaryView values: each text's number
/// in [`Texts`] is its group's.
pub struct GroupValuesBytesView {
    texts: Texts,
    data_type: DataType,
}

impl GroupValuesBytesView {
    pub fn new(data_type: DataType) -> Self {
        Self {
            texts: Texts::default(),
            data_type,
        }
    }
}

impl GroupValues for GroupValuesBytesView {
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        assert_eq!(cols.len(), 1);
        // (what goes out is said to be of this type, and not looked at again)
        assert_eq!(cols[0].data_type(), &self.data_type);
        self.texts.numbers(&cols[0], groups)
    }

    fn size(&self) -> usize {
        self.texts.size() + size_of::<Self>()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        self.texts.len()
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let texts = self.texts.take(&self.data_type);
        let EmitTo::First(n) = emit_to else {
            return Ok(vec![texts]);
        };
        // the rest get their numbers again, from 0 on
        let left = texts.slice(n, texts.len() - n);
        self.texts.numbers(&left, &mut Vec::new())?;
        Ok(vec![texts.slice(0, n)])
    }

    fn clear_shrink(&mut self, _num_rows: usize) {
        self.texts = Texts::default();
    }
}
