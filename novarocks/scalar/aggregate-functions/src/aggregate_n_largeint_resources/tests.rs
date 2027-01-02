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
//! Source-local functional witnesses for external codec admission and cleanup.
//! N maintains these on codec/resource changes. No fixture or historical run is
//! required. Host ledgers observe grants and typed blocks, not library bytes.
use super::*;
use crate::aggregate_n_core::{NState, decode_payload_at};
use crate::aggregate_value_codec::EncodeBuffer;
use arrow_array::{ArrayRef, BinaryArray};
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_functions::FunctionValueType;
use novarocks_functions::aggregate_scalar::{self as scalar, TrackedAggScalarValue};
use novarocks_functions::opaque_memory::OpaqueAllocationHost;
use novarocks_functions::{AggregateStateAllocator, KernelDiagnostic, KernelEvaluationControl};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
pub(crate) struct Ledger {
    pub(crate) blocks: Vec<(usize, Layout)>,
    pub(crate) loans: Vec<usize>,
    pub(crate) attempts: usize,
    pub(crate) typed_attempts: usize,
    pub(crate) grants: usize,
    pub(crate) releases: usize,
    pub(crate) granted_bytes: usize,
    pub(crate) released_bytes: usize,
}
#[derive(Default)]
pub(crate) struct Host {
    pub(crate) ledger: Mutex<Ledger>,
    pub(crate) refusal: Option<(usize, KernelFailure)>,
    pub(crate) armed_opaque: Mutex<Option<(usize, KernelFailure)>>,
    pub(crate) armed_typed: Mutex<Option<(usize, KernelFailure)>>,
}
impl AggregateStateAllocator for Host {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        assert_ne!(layout.size(), 0);
        {
            let mut ledger = self.ledger.lock().unwrap();
            let at = ledger.typed_attempts;
            ledger.typed_attempts += 1;
            if let Some((stop, cause)) = self.armed_typed.lock().unwrap().as_ref() {
                assert!(at <= *stop, "typed allocation after primary refusal");
                if at == *stop {
                    return Err(cause.clone());
                }
            }
        }
        let pointer = NonNull::new(unsafe { std::alloc::alloc(layout) })
            .ok_or(KernelFailure::ResourceExhausted)?;
        self.ledger
            .lock()
            .unwrap()
            .blocks
            .push((pointer.as_ptr().addr(), layout));
        Ok(pointer)
    }
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        let mut ledger = self.ledger.lock().unwrap();
        let index = ledger
            .blocks
            .iter()
            .position(|entry| *entry == (pointer.as_ptr().addr(), layout))
            .expect("exact typed block released once");
        ledger.blocks.swap_remove(index);
        unsafe {
            std::alloc::dealloc(pointer.as_ptr(), layout);
        }
    }
}
impl OpaqueAllocationHost for Host {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        if bytes == 0 {
            return Ok(());
        }
        let mut ledger = self.ledger.lock().unwrap();
        let at = ledger.attempts;
        ledger.attempts += 1;
        let refusal = self
            .refusal
            .clone()
            .or_else(|| self.armed_opaque.lock().unwrap().clone());
        if let Some((stop, cause)) = &refusal {
            assert!(at <= *stop, "admission after primary refusal");
            if at == *stop {
                return Err(cause.clone());
            }
        }
        ledger.loans.push(bytes);
        ledger.grants += 1;
        ledger.granted_bytes += bytes;
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut ledger = self.ledger.lock().unwrap();
        // The opaque port grants fungible bytes. Custody may split a prior
        // operation loan into retained output and an unused remainder.
        let available: usize = ledger.loans.iter().sum();
        assert!(
            bytes <= available,
            "opaque release exceeds actual live funding"
        );
        ledger.released_bytes += bytes;
        let mut remaining = bytes;
        while remaining != 0 {
            let index = ledger
                .loans
                .iter()
                .position(|entry| *entry == remaining)
                .unwrap_or(ledger.loans.len() - 1);
            let released = remaining.min(ledger.loans[index]);
            ledger.loans[index] -= released;
            remaining -= released;
            if ledger.loans[index] == 0 {
                ledger.loans.swap_remove(index);
                ledger.releases += 1;
            }
        }
    }
}
pub(crate) struct Control {
    host: Arc<Host>,
    pub(crate) refusal: Option<(usize, KernelFailure)>,
    pub(crate) checks: Mutex<Vec<(u32, usize)>>,
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        let mut checks = self.checks.lock().unwrap();
        let at = checks.len();
        if let Some((stop, _)) = &self.refusal {
            assert!(at <= *stop, "callback after refusal");
        }
        checks.push((units, self.host.ledger.lock().unwrap().loans.len()));
        match &self.refusal {
            Some((stop, cause)) if *stop == at => Err(cause.clone()),
            _ => Ok(()),
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("N codec never waits")
    }
}
pub(crate) fn control(host: &Arc<Host>, refusal: Option<(usize, KernelFailure)>) -> Control {
    Control {
        host: Arc::clone(host),
        refusal,
        checks: Mutex::new(Vec::new()),
    }
}
fn allocator(host: &Arc<Host>) -> HostAggregateAllocator {
    HostAggregateAllocator::try_new(Arc::clone(host) as Arc<dyn AggregateStateAllocator>).unwrap()
}
fn charge(host: &Arc<Host>) -> OpaqueRetainedCharge {
    OpaqueRetainedCharge::try_new(Arc::clone(host) as Arc<dyn AggregateStateAllocator>).unwrap()
}
pub(crate) fn causes() -> [KernelFailure; 7] {
    [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        invalid("codec original cause"),
        internal("codec original cause"),
        KernelFailure::Operational(KernelDiagnostic::new("codec original cause")),
        KernelFailure::InstanceFailed,
    ]
}
pub(crate) fn clean(host: &Host) {
    let ledger = host.ledger.lock().unwrap();
    assert!(ledger.blocks.is_empty());
    assert!(ledger.loans.is_empty());
    assert_eq!(ledger.grants, ledger.releases);
    assert_eq!(ledger.granted_bytes, ledger.released_bytes);
}
fn state(
    allocator: &HostAggregateAllocator,
    values: Vec<TrackedAggScalarValue<HostAggregateAllocator>>,
) -> NState<HostAggregateAllocator> {
    let mut state = NState::new(allocator.clone());
    state.initialized = true;
    state.limit = 17;
    state.values.try_reserve_exact(values.len()).unwrap();
    state.values.extend(values);
    state
}
#[derive(Default)]
struct Writer {
    bytes: Vec<u8>,
    appends: usize,
    pub(crate) refusal: Option<(usize, KernelFailure)>,
}
impl EncodeBuffer for Writer {
    fn push(&mut self, byte: u8) -> Result<(), KernelFailure> {
        self.bytes.push(byte);
        Ok(())
    }
    fn append(&mut self, bytes: &[u8], _: &mut ScalarWork<'_, '_>) -> Result<(), KernelFailure> {
        let at = self.appends;
        self.appends += 1;
        if let Some((stop, cause)) = &self.refusal {
            assert!(at <= *stop, "append after primary refusal");
            if at == *stop {
                return Err(cause.clone());
            }
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}
#[test]
fn decimal_state_uses_fixed_width_and_propagates_append_refusals() {
    let host = Arc::new(Host::default());
    {
        let allocator = allocator(&host);
        let ty = FunctionValueType::new(DataType::Decimal256(76, 0), false);
        let state = state(
            &allocator,
            vec![
                TrackedAggScalarValue::Decimal256(i256::MIN),
                TrackedAggScalarValue::Decimal256(i256::MAX),
            ],
        );
        let mut writer = Writer::default();
        let mut work = ScalarWork::new(None);
        state.serialize(&mut writer, &mut work).unwrap();
        assert_eq!(writer.bytes.len(), 8 + 2 * 33);
        let array: ArrayRef = Arc::new(BinaryArray::from(vec![writer.bytes.as_slice()]));
        let (limit, values) = decode_payload_at(&array, 0, ty.value_type(), &allocator, &mut work)
            .unwrap()
            .unwrap();
        assert_eq!(limit, 17);
        assert!(
            matches!(&values[..], [TrackedAggScalarValue::Decimal256(lo), TrackedAggScalarValue::Decimal256(hi)] if *lo == i256::MIN && *hi == i256::MAX)
        );
        for cause in causes() {
            for index in 0..writer.appends {
                let mut out = Writer {
                    refusal: Some((index, cause.clone())),
                    ..Writer::default()
                };
                assert_eq!(state.serialize(&mut out, &mut work).unwrap_err(), cause);
            }
        }
        assert!(host.ledger.lock().unwrap().loans.is_empty());
    }
    clean(&host);
}

#[test]
fn reject_invalid_top_n_frames_and_release_partial_values() {
    let host = Arc::new(Host::default());
    {
        let allocator = allocator(&host);
        let ty = FunctionValueType::new(DataType::Decimal256(76, 0), false);
        let state = state(
            &allocator,
            vec![TrackedAggScalarValue::Decimal256(i256::from_i128(9))],
        );
        let mut writer = Writer::default();
        let mut work = ScalarWork::new(None);
        state.serialize(&mut writer, &mut work).unwrap();
        let reject = |bytes: &[u8]| {
            let array: ArrayRef = Arc::new(BinaryArray::from(vec![bytes]));
            assert!(
                decode_payload_at(
                    &array,
                    0,
                    ty.value_type(),
                    &allocator,
                    &mut ScalarWork::new(None)
                )
                .is_err()
            );
        };
        for n in 0..writer.bytes.len() {
            reject(&writer.bytes[..n]);
        }
        writer.bytes.push(0);
        reject(&writer.bytes);
        writer.bytes[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        reject(&writer.bytes);
    }
    clean(&host);
}

#[test]
fn sort_rejects_foreign_grants_and_preserves_refusals() {
    use crate::aggregate_n_core::NSortResources;
    let first = Arc::new(Host::default());
    let other = Arc::new(Host::default());
    {
        let charge = charge(&first);
        let allocator = allocator(&other);
        let mut resources = BoundNSortResources {
            charge: &charge,
            allocator: &allocator,
        };
        assert!(
            resources
                .before_sort(4, &mut ScalarWork::new(None))
                .is_err()
        );
    }
    clean(&first);
    clean(&other);
    for cause in causes() {
        let host = Arc::new(Host::default());
        {
            let charge = charge(&host);
            let allocator = allocator(&host);
            let mut resources = BoundNSortResources {
                charge: &charge,
                allocator: &allocator,
            };
            let at = host.ledger.lock().unwrap().attempts;
            *host.armed_opaque.lock().unwrap() = Some((at, cause.clone()));
            let result = resources.before_sort(4, &mut ScalarWork::new(None));
            assert!(matches!(result, Err(actual) if actual == cause));
        }
        clean(&host);
    }
}

#[test]
fn production_n_sort_admits_library_work_without_grants_for_discarded_comparison_text() {
    for include_nan in [false, true] {
        let host = Arc::new(Host::default());
        {
            let allocator = allocator(&host);
            let charge = charge(&host);
            let values = (0..512)
                .rev()
                .map(|value| {
                    TrackedAggScalarValue::Float64(if include_nan && value == 257 {
                        f64::NAN
                    } else {
                        f64::from(value)
                    })
                })
                .collect();
            let mut state = state(&allocator, values);
            let before = host.ledger.lock().unwrap().attempts;
            state
                .push_value_with_sort_resources(
                    TrackedAggScalarValue::Float64(-1.0),
                    &scalar::RetainedOrder::new(
                        &FunctionValueType::new(DataType::Float64, false),
                        true,
                        false,
                    ),
                    &mut BoundNSortResources {
                        charge: &charge,
                        allocator: &allocator,
                    },
                    &mut ScalarWork::new(None),
                )
                .unwrap();
            let ledger = host.ledger.lock().unwrap();
            assert_eq!(
                ledger.attempts - before,
                1,
                "one real scope for the directional sort; comparisons create no discarded diagnostic allocation"
            );
            assert!(
                ledger.loans.is_empty(),
                "the library sort scope actually ended"
            );
            assert_eq!(state.values.len(), 17);
        }
        clean(&host);
    }
}
