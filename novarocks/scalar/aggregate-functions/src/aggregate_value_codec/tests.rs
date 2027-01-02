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

use super::*;
use novarocks_failure_types::FailureProjection;
use novarocks_functions::testkit::CountingAllocator;
use novarocks_scalar_types::{
    MAX_VALUE_TYPE_DEPTH, TemporalPrecision, ValueField, ValueTypeStorageLifetime,
};
use std::{error::Error, sync::Arc};

fn declaration(kind: ValueKind) -> ValueTypeRef {
    ValueTypeRef::try_new(kind, false, ValueTypeStorageLifetime::pure()).unwrap()
}

#[test]
fn utf8_source_outlives_the_input_without_retaining_the_host() {
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let weak = Arc::downgrade(&host);
    let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
    let error = {
        let bytes = vec![4, 1, 0, 0, 0, 0xff];
        decode_value(
            &mut bytes.as_slice(),
            &declaration(ValueKind::String),
            &allocator,
            &mut ScalarWork::new(None),
        )
        .unwrap_err()
    };
    drop(allocator);
    assert_eq!(host.outstanding(), 0);
    drop(host);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        error.failure_fact(),
        novarocks_functions::DataFailureReason::InvalidEncoding.failure_fact()
    );
    let mut source = error.source();
    while let Some(actual) = source {
        if actual.is::<std::str::Utf8Error>() {
            return;
        }
        source = actual.source();
    }
    panic!("missing UTF-8 source");
}

#[test]
fn malformed_lengths_are_rejected_before_allocating_children() {
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
    let item = declaration(ValueKind::Scalar(DataType::Boolean));
    let field = ValueField::new("f", item.clone(), ValueTypeStorageLifetime::pure());
    let before = host.reservation_totals();
    for (tag, ty) in [
        (8, ValueKind::Struct(Box::new([field]))),
        (
            9,
            ValueKind::Map {
                key: item.clone(),
                value: item.clone(),
            },
        ),
        (10, ValueKind::List(item)),
    ] {
        let bytes = [tag, 255, 255, 255, 255, 0];
        let err = decode_value(
            &mut bytes.as_slice(),
            &declaration(ty),
            &allocator,
            &mut ScalarWork::new(None),
        )
        .unwrap_err();
        assert_eq!(
            err.failure_fact(),
            novarocks_functions::DataFailureReason::InvalidEncoding.failure_fact()
        );
        assert_eq!(host.reservation_totals(), before);
    }
}

#[test]
fn nested_state_cannot_exceed_the_declared_type() {
    let host = Arc::new(CountingAllocator::new(usize::MAX));
    let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
    let mut ty = declaration(ValueKind::Scalar(DataType::Boolean));
    let mut bytes = Vec::new();
    for _ in 1..MAX_VALUE_TYPE_DEPTH {
        ty = declaration(ValueKind::List(ty));
        bytes.extend_from_slice(&[10, 1, 0, 0, 0, 1]);
    }
    bytes.extend_from_slice(&[1, 1]);
    let mut work = ScalarWork::new(None);
    let mut valid = bytes.as_slice();
    decode_value(&mut valid, &ty, &allocator, &mut work).unwrap();
    assert!(valid.is_empty());
    bytes.truncate(bytes.len() - 2);
    bytes.extend_from_slice(&[10, 1, 0, 0, 0, 1, 1, 1]);
    assert!(matches!(
        decode_value(&mut bytes.as_slice(), &ty, &allocator, &mut work),
        Err(KernelFailure::Internal(_))
    ));
    drop(allocator);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn fixed_values_round_trip_without_decimal_text_or_time_normalization() {
    let allocator =
        HostAggregateAllocator::try_new(Arc::new(CountingAllocator::new(usize::MAX))).unwrap();
    let time = TemporalType::TimeWithTimeZone(TemporalPrecision::new(12).unwrap());
    let local = TemporalValue::TimeWithTimeZone {
        picos: 13,
        offset_minutes: 60,
    };
    let mut work = ScalarWork::new(None);
    for (kind, value) in [
        (
            ValueKind::Scalar(DataType::Decimal256(76, 1)),
            Value::<HostAggregateAllocator>::Decimal256(i256::from_i128(-47)),
        ),
        (ValueKind::Temporal(time), Value::Temporal(time, local)),
    ] {
        let mut writer = HostBuffer(HostVec::new_in(allocator.clone()));
        encode_value(&value, &mut writer, &mut work).unwrap();
        let ty = declaration(kind);
        let mut bytes = writer.0.as_slice();
        let decoded = decode_value(&mut bytes, &ty, &allocator, &mut work).unwrap();
        assert!(bytes.is_empty());
        match decoded {
            Value::Decimal256(v) => assert_eq!(v, i256::from_i128(-47)),
            Value::Temporal(t, v) => assert_eq!((t, v), (time, local)),
            other => panic!("unexpected value {other:?}"),
        }
        for end in 0..writer.0.len() {
            let mut truncated = &writer.0[..end];
            let err = decode_value(&mut truncated, &ty, &allocator, &mut work).unwrap_err();
            assert_eq!(
                err.failure_fact(),
                novarocks_functions::DataFailureReason::InvalidEncoding.failure_fact()
            );
        }
    }
}
