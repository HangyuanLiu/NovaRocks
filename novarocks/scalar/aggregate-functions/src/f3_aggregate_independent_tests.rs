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
//! Independent values retained before removing Execution differential oracles.
//! Test-only storage delegates exactly to Global; it grants no production scope.
use allocator_api2::alloc::{AllocError, Allocator, Global};
use novarocks_functions::aggregate_scalar::{
    ScalarStateAllocator, ScalarWork, TrackedAggScalarValue as T,
};
use std::{alloc::Layout, ptr::NonNull};
#[derive(Clone, Debug)]
struct TestAllocator;
// SAFETY: Both allocation and release delegate unchanged layouts and pointers
// to the same Global allocator. No ownership or pointer translation is added.
unsafe impl Allocator for TestAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        Global.allocate(layout)
    }
    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(pointer, layout) }
    }
}
impl ScalarStateAllocator for TestAllocator {
    fn scalar_allocation_error<
        E: novarocks_functions::allocation_failure::AllocationRefusalSource,
    >(
        &self,
        operation: &str,
        source: E,
    ) -> novarocks_functions::KernelFailure {
        novarocks_functions::KernelFailure::from_domain(
            novarocks_functions::allocation_failure::AllocationRefusal::new(operation, source),
        )
    }
}
#[test]
fn f3_approx_top_k_uncontended_counters_have_exact_value_and_frequency_oracles() {
    // Derivation: with more counters than distinct keys, no eviction occurs:
    // value 7 contributes twice, value 2 once. Counts descend in final order.
    use novarocks_functions::approx_top_k_core::{
        ApproxTopKState, sorted_top_entries_observed, update_one,
    };
    let mut state = ApproxTopKState::new(TestAllocator);
    for value in [7, 2, 7] {
        update_one(&mut state, Some(T::Int64(value)), 1).unwrap();
    }
    let entries = sorted_top_entries_observed(&state, &mut ScalarWork::new(None)).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].1.count, 2);
    assert_eq!(entries[1].1.count, 1);
    assert!(matches!(entries[0].1.value.as_ref(), Some(T::Int64(7))));
    assert!(matches!(entries[1].1.value.as_ref(), Some(T::Int64(2))));
}
