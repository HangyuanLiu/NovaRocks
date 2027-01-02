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
//! Top-N limit, stable ordering and the outer aggregate state frame.
use super::aggregate_value_codec::EncodeBuffer;
use crate::aggregate_value_codec::{decode_value, encode_value};
use allocator_api2::vec::Vec as ScalarVec;
use arrow_array::{Array, ArrayRef, BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
use arrow_schema::DataType;
use novarocks_functions::aggregate_scalar::{
    self as scalar, AggScalarValue, RetainedOrder, ScalarStateAllocator, ScalarWork,
    TrackedAggScalarValue,
};
use novarocks_scalar_types::ValueTypeRef;
use std::cmp::Ordering;
#[path = "aggregate_n_source_failure.rs"]
mod source_failure;

const MAX_TOP_N: i64 = 10_000;

/// Decoded N state containing its source slot and allocator-owned values.
#[expect(
    type_alias_bounds,
    reason = "The allocator bound is required to form the decoded allocator-backed values"
)]
pub type DecodedNValue<A: ScalarStateAllocator> =
    Option<(usize, ScalarVec<TrackedAggScalarValue<A>, A>)>;

/// Source-qualified consumers provide an owned scope around the original sort.
/// This interface does not itself grant memory or cover other N operations.
pub trait NSortResources {
    type Reservation;
    fn before_sort(
        &mut self,
        len: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, novarocks_functions::KernelFailure>;

    /// Optional source work around a reached comparison. The normal scalar
    /// comparator produces a partial-order value without allocating a diagnostic;
    /// its production adapter needs no per-comparison memory grant.
    fn before_comparison(
        &mut self,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<Self::Reservation>, novarocks_functions::KernelFailure> {
        Ok(None)
    }
}
struct NoopSortResources;
impl NSortResources for NoopSortResources {
    type Reservation = ();
    fn before_sort(
        &mut self,
        _len: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
}
#[derive(Debug)]
pub struct NState<A: ScalarStateAllocator> {
    pub allocator: A,
    pub initialized: bool,
    pub limit: usize,
    pub values: ScalarVec<TrackedAggScalarValue<A>, A>,
    pub failed: bool,
    payload_bytes: usize,
}
impl<A: ScalarStateAllocator> NState<A> {
    pub fn new(allocator: A) -> Self {
        Self {
            values: ScalarVec::new_in(allocator.clone()),
            allocator,
            initialized: false,
            limit: 0,
            failed: false,
            payload_bytes: 0,
        }
    }
    pub fn retained_bytes(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<TrackedAggScalarValue<A>>()
            + self.payload_bytes
    }
    pub fn latch_failure(&mut self) {
        self.failed = true;
        self.payload_bytes = 0;
        self.values = ScalarVec::new_in(self.allocator.clone());
    }
    pub fn init_limit_if_needed(
        &mut self,
        limit: usize,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if !self.initialized {
            self.initialized = true;
            self.limit = limit;
            return Ok(());
        }
        if self.limit != limit {
            return Err(source_failure::value(format_args!(
                "min_n/max_n limit mismatch while merging states: {} vs {}",
                self.limit, limit
            )));
        }
        Ok(())
    }
    pub fn update_from_arrays(
        &mut self,
        values: &ArrayRef,
        value_row: usize,
        limits: &ArrayRef,
        limit_row: usize,
        order: &RetainedOrder,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.update_from_arrays_with_sort_resources(
            values,
            value_row,
            limits,
            limit_row,
            order,
            &mut NoopSortResources,
            work,
        )
    }
    pub fn update_from_arrays_with_sort_resources<R: NSortResources>(
        &mut self,
        values: &ArrayRef,
        value_row: usize,
        limits: &ArrayRef,
        limit_row: usize,
        order: &RetainedOrder,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if value_row >= values.len() || limit_row >= limits.len() {
            return Err(source_failure::contract(
                "min/max Top N input address is out of bounds",
            ));
        }
        if limits.is_null(limit_row)
            || values.is_null(value_row)
            || limits.data_type() == &DataType::Null
            || values.data_type() == &DataType::Null
        {
            return Ok(());
        }
        if !self.initialized {
            self.init_limit_if_needed(parse_limit(limits, limit_row, work)?)?;
        }
        let Some(value) = scalar::tracked_scalar_from_typed_array(
            values,
            value_row,
            Some(order.declaration()),
            &self.allocator,
            work,
        )?
        else {
            return Ok(());
        };
        self.push_value_with_sort_resources(value, order, resources, work)
    }
    pub fn merge_from_array(
        &mut self,
        array: &ArrayRef,
        row: usize,
        order: &RetainedOrder,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.merge_from_array_with_sort_resources(array, row, order, &mut NoopSortResources, work)
    }
    pub fn merge_from_array_with_sort_resources<R: NSortResources>(
        &mut self,
        array: &ArrayRef,
        row: usize,
        order: &RetainedOrder,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        let Some((limit, values)) =
            decode_payload_at(array, row, order.declaration(), &self.allocator, work)?
        else {
            return Ok(());
        };
        if limit == 0 {
            return Ok(());
        }
        self.init_limit_if_needed(limit)?;
        for value in values {
            work.step()?;
            self.push_value_with_sort_resources(value, order, resources, work)?;
        }
        Ok(())
    }
    fn sort_values<R: NSortResources>(
        &mut self,
        order: &RetainedOrder,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        work.flush()?;
        let lease = resources.before_sort(self.values.len(), work)?;
        let mut primary = None;
        self.values.sort_by(|left, right| {
            if primary.is_some() {
                return Ordering::Equal;
            }
            let comparison_lease = match resources.before_comparison(work) {
                Ok(lease) => lease,
                Err(cause) => {
                    primary = Some(cause);
                    return Ordering::Equal;
                }
            };
            let ordering = match order.compare_refs(Some(left), Some(right), work) {
                Ok(ordering) => ordering,
                Err(error) => {
                    primary = Some(error);
                    Ordering::Equal
                }
            };
            drop(comparison_lease);
            ordering
        });
        // The library's scratch has ended before the caller's owned scope.
        drop(lease);
        if let Some(error) = primary {
            return Err(error);
        }
        work.flush()?;
        Ok(())
    }
    pub fn push_value(
        &mut self,
        value: TrackedAggScalarValue<A>,
        order: &RetainedOrder,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.push_value_with_sort_resources(value, order, &mut NoopSortResources, work)
    }
    pub fn push_value_with_sort_resources<R: NSortResources>(
        &mut self,
        value: TrackedAggScalarValue<A>,
        order: &RetainedOrder,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if self.limit == 0 {
            return Ok(());
        }
        work.flush()?;
        self.values.try_reserve(1).map_err(|source| {
            self.values
                .allocator()
                .scalar_allocation_error("reserve min_n/max_n values", source)
        })?;
        work.flush()?;
        let retained = scalar::tracked_scalar_heap_capacity(&value, work)?;
        self.values.push(value);
        self.payload_bytes = self
            .payload_bytes
            .checked_add(retained)
            .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
        self.sort_values(order, resources, work)?;
        if self.values.len() > self.limit {
            for value in &self.values[self.limit..] {
                work.step()?;
                self.payload_bytes -= scalar::tracked_scalar_heap_capacity(value, work)?;
            }
            work.flush()?;
            self.values.truncate(self.limit);
            work.flush()?;
        }
        Ok(())
    }
    pub fn serialize<B: EncodeBuffer>(
        &self,
        out: &mut B,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        out.append(
            &source_failure::encoded_len(source_failure::Length::Limit, self.limit)?.to_le_bytes(),
            work,
        )?;
        out.append(
            &source_failure::encoded_len(source_failure::Length::Count, self.values.len())?
                .to_le_bytes(),
            work,
        )?;
        for value in &self.values {
            work.step()?;
            encode_value(value, out, work)?;
        }
        Ok(())
    }
    pub fn output(
        &self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<AggScalarValue>, novarocks_functions::KernelFailure> {
        if self.values.is_empty() {
            return Ok(None);
        }
        let mut list = Vec::with_capacity(self.values.len());
        for value in &self.values {
            work.step()?;
            list.push(Some(scalar::tracked_scalar_to_output(value, work)?));
        }
        Ok(Some(AggScalarValue::List(list)))
    }
}
pub fn parse_limit(
    array: &ArrayRef,
    row: usize,
    work: &mut ScalarWork<'_, '_>,
) -> Result<usize, novarocks_functions::KernelFailure> {
    let Some(value) = scalar::scalar_from_array(array, row, work)? else {
        return Err(source_failure::value("min_n/max_n limit cannot be null"));
    };
    let AggScalarValue::Int64(value) = value else {
        return Err(source_failure::contract(
            "min_n/max_n limit must be integer",
        ));
    };
    if !(1..=MAX_TOP_N).contains(&value) {
        return Err(source_failure::argument(format_args!(
            "min/max number of values must be between 1 and {MAX_TOP_N}, got {value}"
        )));
    }
    usize::try_from(value).map_err(source_failure::numeric_conversion)
}
pub fn decode_payload_at<A: ScalarStateAllocator>(
    array: &ArrayRef,
    row: usize,
    declaration: &ValueTypeRef,
    allocator: &A,
    work: &mut ScalarWork<'_, '_>,
) -> Result<DecodedNValue<A>, novarocks_functions::KernelFailure> {
    work.step()?;
    let payload = match array.data_type() {
        DataType::Binary => {
            let array = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be BinaryArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row))
        }
        DataType::Utf8 => {
            let array = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be StringArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row).as_bytes())
        }
        DataType::LargeBinary => {
            let array = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be LargeBinaryArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row))
        }
        DataType::LargeUtf8 => {
            let array = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be LargeStringArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row).as_bytes())
        }
        other => {
            return Err(source_failure::contract(format_args!(
                "min_n/max_n merge input must be binary-like, got {:?}",
                other
            )));
        }
    };
    let Some(payload) = payload else {
        return Ok(None);
    };

    let mut pos = 0usize;
    let limit = read_u32(payload, &mut pos, "limit")? as usize;
    let count = read_u32(payload, &mut pos, "count")? as usize;
    let mut input = &payload[pos..];
    // Each retained non-null value has at least a type tag.
    if limit > MAX_TOP_N as usize || count > limit || count > input.len() {
        return Err(source_failure::malformed(
            "invalid min_n/max_n limit or value count",
        ));
    }
    let mut values = scalar::aggregate_vec_with_capacity(
        allocator,
        count,
        "reserve decoded min_n/max_n values",
        work,
    )?;
    for _ in 0..count {
        work.step()?;
        values.push(decode_value(&mut input, declaration, allocator, work)?);
    }
    if !input.is_empty() {
        return Err(source_failure::malformed(
            "min_n/max_n state has trailing bytes",
        ));
    }
    Ok(Some((limit, values)))
}

fn read_u32(
    bytes: &[u8],
    pos: &mut usize,
    label: &str,
) -> Result<u32, novarocks_functions::KernelFailure> {
    need_len(bytes, *pos, 4, label)?;
    let value = u32::from_le_bytes(
        bytes[*pos..*pos + 4]
            .try_into()
            .map_err(|source| source_failure::slice(label, source))?,
    );
    *pos += 4;
    Ok(value)
}

fn need_len(
    bytes: &[u8],
    pos: usize,
    need: usize,
    label: &str,
) -> Result<(), novarocks_functions::KernelFailure> {
    if pos.checked_add(need).is_none_or(|end| end > bytes.len()) {
        return Err(source_failure::malformed(format_args!(
            "min_n/max_n decode {} overflow: pos={} need={} len={}",
            label,
            pos,
            need,
            bytes.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "aggregate_n_core/sort_resource_tests.rs"]
mod sort_resource_tests;

#[cfg(test)]
#[path = "aggregate_n_core/comparison_resource_tests.rs"]
mod comparison_resource_tests;
