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
//! Compare retained keys in their SQL domain and preserve the first strict winner.
use crate::aggregate_value_codec::{EncodeBuffer, decode_optional, encode_optional, malformed};
use arrow_array::ArrayRef;
use novarocks_functions::FunctionValueType;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_scalar::{
    self as scalar, AggScalarValue, ScalarStateAllocator, ScalarWork, TrackedAggScalarValue,
};
use novarocks_scalar_types::ValueTypeRef;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
pub enum ByDirection {
    Maximum,
    Minimum,
}
#[derive(Clone, Debug)]
pub(super) struct ByArguments {
    value: ValueTypeRef,
    order: scalar::RetainedOrder,
    improves: Ordering,
}

impl ByArguments {
    pub(super) fn new(
        value: &FunctionValueType,
        key: &FunctionValueType,
        direction: ByDirection,
    ) -> Self {
        // Unordered values lose to ordinary keys for both extrema.
        let maximum = matches!(direction, ByDirection::Maximum);
        Self {
            value: value.value_type().clone(),
            order: scalar::RetainedOrder::new(key, true, maximum),
            improves: if maximum {
                Ordering::Greater
            } else {
                Ordering::Less
            },
        }
    }
}

#[derive(Debug)]
pub struct ByState<A: ScalarStateAllocator> {
    pub allocator: A,
    pub key: Option<TrackedAggScalarValue<A>>,
    pub value: Option<TrackedAggScalarValue<A>>,
    pub failed: bool,
    retained: usize,
}
impl<A: ScalarStateAllocator> ByState<A> {
    pub fn new(allocator: A) -> Self {
        Self {
            allocator,
            key: None,
            value: None,
            failed: false,
            retained: 0,
        }
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained
    }
    pub fn latch_failure(&mut self) {
        self.failed = true;
        self.key = None;
        self.value = None;
        self.retained = 0;
    }
    fn admit_candidate(
        &mut self,
        args: &ByArguments,
        key: TrackedAggScalarValue<A>,
        value: Option<TrackedAggScalarValue<A>>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<bool, KernelFailure> {
        // A repeated (value, key) ties the earlier key. It can never improve
        // on the best key so far, even if the first winner has a NULL value.
        let should_update = match self.key.as_ref() {
            None => true,
            Some(current) => {
                args.order.compare_refs(Some(&key), Some(current), work)? == args.improves
            }
        };
        if should_update {
            let retained = scalar::tracked_scalar_heap_capacity(&key, work)?
                .checked_add(match &value {
                    Some(value) => scalar::tracked_scalar_heap_capacity(value, work)?,
                    None => 0,
                })
                .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
            self.key = Some(key);
            self.value = value;
            self.retained = retained;
        }
        Ok(should_update)
    }
    /// Whether the current position won, including candidates with NULL values.
    pub(crate) fn update_candidate(
        &mut self,
        args: &ByArguments,
        values: &ArrayRef,
        value_row: usize,
        keys: &ArrayRef,
        key_row: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<bool, KernelFailure> {
        let key = args.order.read(keys, key_row, &self.allocator, work)?;
        let Some(key) = key else {
            return Ok(false);
        };
        // Preserve the original candidate allocation even for a losing key.
        let value = scalar::tracked_scalar_from_typed_array(
            values,
            value_row,
            Some(&args.value),
            &self.allocator,
            work,
        )?;
        self.admit_candidate(args, key, value, work)
    }
    pub(crate) fn merge_bytes(
        &mut self,
        args: &ByArguments,
        bytes: &[u8],
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let mut slice = bytes;
        let key = decode_optional(&mut slice, args.order.declaration(), &self.allocator, work)?
            .ok_or_else(|| malformed("max_by/min_by merge missing key"))?;
        let value = decode_optional(&mut slice, &args.value, &self.allocator, work)?;
        if !slice.is_empty() {
            return Err(malformed("max_by/min_by merge input has trailing bytes"));
        }
        self.admit_candidate(args, key, value, work).map(|_| ())
    }
    /// Empty states remain NULL Binary rows; no alternate empty byte encoding.
    pub fn serialize<B: EncodeBuffer>(
        &self,
        output: &mut B,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<bool, KernelFailure> {
        if self.key.is_none() {
            return Ok(false);
        }
        encode_optional(&self.key, output, work)?;
        encode_optional(&self.value, output, work)?;
        Ok(true)
    }
    pub fn output(
        &self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<AggScalarValue>, KernelFailure> {
        if self.key.is_some() {
            self.value
                .as_ref()
                .map(|value| scalar::tracked_scalar_to_output(value, work))
                .transpose()
        } else {
            Ok(None)
        }
    }
}
