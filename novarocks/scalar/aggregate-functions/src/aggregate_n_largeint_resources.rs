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
//! Resource reservations for top-N sorting and LARGEINT emission.
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarWork;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};

/// Two actual checkpoint/cause diagnostics plus one original error String.
pub(super) fn operation_prefix_bytes() -> Result<usize, KernelFailure> {
    novarocks_functions::MAX_ROW_ERROR_MESSAGE_BYTES
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(768))
        .ok_or(KernelFailure::ResourceExhausted)
}
pub(super) fn add(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_add(b).ok_or(KernelFailure::ResourceExhausted)
}
fn mul(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_mul(b).ok_or(KernelFailure::ResourceExhausted)
}
fn bytes<T>(count: usize) -> Result<usize, KernelFailure> {
    std::alloc::Layout::array::<T>(count)
        .map(|layout| layout.size())
        .map_err(|_| KernelFailure::ResourceExhausted)
}
/// Separate named estimates for the original stable sort and Arrow work unit.
/// They are neither measured rates nor private allocation upper bounds.
pub(super) struct NLibraryBudgetPolicyV1;
impl NLibraryBudgetPolicyV1 {
    fn sort(elements: usize) -> Result<usize, KernelFailure> {
        add(
            4096,
            mul(
                2,
                bytes::<
                    novarocks_functions::aggregate_scalar::TrackedAggScalarValue<
                        HostAggregateAllocator,
                    >,
                >(elements)?,
            )?,
        )
    }
    fn arrow(
        rows: usize,
        values: usize,
        payload: usize,
        nodes: usize,
        buffers: usize,
    ) -> Result<usize, KernelFailure> {
        add(
            add(
                add(add(16384, mul(64, add(rows, values)?)?)?, mul(2, payload)?)?,
                mul(2048, nodes)?,
            )?,
            mul(1024, buffers)?,
        )
    }
}
pub(super) struct BoundNSortResources<'a> {
    pub(super) charge: &'a OpaqueRetainedCharge,
    pub(super) allocator: &'a HostAggregateAllocator,
}
impl super::aggregate_n_core::NSortResources for BoundNSortResources<'_> {
    type Reservation = OpaqueReservation;
    fn before_sort(
        &mut self,
        len: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, KernelFailure> {
        let loan = self
            .charge
            .reserve_operation(NLibraryBudgetPolicyV1::sort(len)?)?;
        if !loan.belongs_to_allocator(self.allocator) {
            return Err(invalid(
                "min_n/max_n sort reservation uses another host authority",
            ));
        }
        Ok(loan)
    }
}

#[derive(Default)]
pub(super) struct NEmissionGeometry {
    pub(super) rows: usize,
    pub(super) values: usize,
    encoded: usize,
    has_empty_state: bool,
}
impl NEmissionGeometry {
    pub(super) fn add_state(
        &mut self,
        core: &super::aggregate_n_core::NState<HostAggregateAllocator>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        use novarocks_functions::aggregate_scalar::TrackedAggScalarValue as V;
        self.rows = add(self.rows, 1)?;
        self.values = add(self.values, core.values.len())?;
        self.encoded = add(self.encoded, 8)?;
        self.has_empty_state |= core.values.is_empty();
        for value in &core.values {
            work.step()?;
            // Both update and the typed decoder retain LARGEINT in 16 bytes.
            if !matches!(value, V::Decimal128(_)) {
                return Err(internal("invalid retained LARGEINT value"));
            }
            self.encoded = add(self.encoded, 17)?;
        }
        Ok(())
    }
    pub(super) fn facts(&self, final_result: bool) -> Result<NEmissionFacts, KernelFailure> {
        use arrow_array::{BinaryArray, FixedSizeBinaryArray, ListArray};
        use novarocks_functions::aggregate_scalar::AggScalarValue;
        use novarocks_functions::arrow_result_custody::custody_node_metadata_upper_bound as node;
        let (own_peak, payload, metadata, bodies, nodes, buffers) = if final_result {
            let offsets = bytes::<i32>(add(self.rows, 1)?)?;
            let values = bytes::<u8>(mul(16, self.values)?)?;
            let validity = if self.has_empty_state {
                mul(self.rows.div_ceil(8).div_ceil(64), 64)?
            } else {
                0
            };
            let flat = bytes::<Option<AggScalarValue>>(self.values)?;
            let mut own = add(
                bytes::<Option<AggScalarValue>>(self.rows)?,
                bytes::<Option<AggScalarValue>>(self.values)?,
            )?;
            for term in [
                flat,
                bytes::<Option<i128>>(self.values)?,
                offsets,
                values,
                validity,
                size_of::<ListArray>(),
                size_of::<FixedSizeBinaryArray>(),
            ] {
                own = add(own, term)?;
            }
            (
                own,
                add(add(offsets, values)?, validity)?,
                add(node(1, self.has_empty_state, 1)?, node(1, false, 0)?)?,
                add(size_of::<ListArray>(), size_of::<FixedSizeBinaryArray>())?,
                2,
                2 + usize::from(self.has_empty_state),
            )
        } else {
            let (data_peak, data_capacity) = default_vector::<u8>(1024, self.encoded)?;
            let (offset_peak, offset_capacity) = default_vector::<i32>(1025, add(self.rows, 1)?)?;
            // Finish resets the offsets with one i32 sentinel.
            let own = add(
                add(add(data_peak, offset_peak)?, size_of::<i32>())?,
                size_of::<BinaryArray>(),
            )?;
            (
                own,
                add(data_capacity, offset_capacity)?,
                node(2, false, 0)?,
                size_of::<BinaryArray>(),
                1,
                2,
            )
        };
        let library_invoice =
            NLibraryBudgetPolicyV1::arrow(self.rows, self.values, payload, nodes, buffers)?;
        let settlement = add(add(payload, bodies)?, metadata)?;
        // The SAME reservation passed to custody has enough UNUSED backing for
        // its complete stock/metadata transfer, independently of transient peak.
        Ok(NEmissionFacts {
            operation: add(own_peak, library_invoice)?.max(settlement),
        })
    }
}
// Arrow's default constructor and the estimated payload can coexist.
// Its private capacity and intermediate reallocations belong to the library.
fn default_vector<T>(initial: usize, demand: usize) -> Result<(usize, usize), KernelFailure> {
    let retained = bytes::<T>(initial.max(demand))?;
    let peak = if demand > initial {
        add(bytes::<T>(initial)?, retained)?
    } else {
        retained
    };
    Ok((peak, retained))
}
pub(super) struct NEmissionFacts {
    pub(super) operation: usize,
}

#[cfg(test)]
pub(super) mod tests;
