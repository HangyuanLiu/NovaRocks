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

use crate::emission::declared_call;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array};
use arrow_array::{
    BinaryArray, Float64Array, Int32Array, ListArray, MapArray, StructArray, UInt32Array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_functions::signature::{declared_list, declared_struct};
use novarocks_functions::{
    AggregateKernelPhase::{Final, Intermediate, Partial, Single},
    FunctionValueType,
};
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::{
    TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
    ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

type Input = (FunctionValueType, ArrayRef);

fn check(name: &'static str, args: &[Input], expected: ArrayRef) {
    let single = declared_call(name, args, Single, None);
    assert_eq!(single.to_data(), expected.to_data(), "{name}");
    let mut states = Vec::new();
    for row in 0..args[0].1.len() {
        let batch: Vec<_> = args
            .iter()
            .map(|(ty, column)| (ty.clone(), column.slice(row, 1)))
            .collect();
        states.push(declared_call(name, &batch, Partial, None));
    }
    let refs: Vec<&dyn Array> = states.iter().map(AsRef::as_ref).collect();
    let merged = arrow_select::concat::concat(&refs).unwrap();
    let combined = declared_call(
        name,
        args,
        Intermediate,
        Some(std::slice::from_ref(&merged)),
    );
    let result = declared_call(name, args, Final, Some(&[combined]));
    assert_eq!(result.to_data(), expected.to_data(), "{name} after merge");
}

fn ints(values: Vec<i64>) -> Input {
    (
        FunctionValueType::new(DataType::Int64, false),
        Arc::new(Int64Array::from(values)),
    )
}

#[test]
fn nominal_keys_order_the_high_bit_as_unsigned() {
    for domain in [ValueLogicalType::Uuid, ValueLogicalType::IpAddress] {
        let ty =
            FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain)
                .unwrap();
        let mut low = [0; 16];
        low[15] = 1;
        let mut high = [0; 16];
        high[0] = 0xff;
        let mut middle = [0; 16];
        middle[0] = 0x7f;
        let keys = FixedSizeBinaryArray::try_from_iter([low, high, middle].into_iter()).unwrap();
        let args = [ints(vec![1, 2, 3]), (ty, Arc::new(keys))];
        check("max_by", &args, ints(vec![2]).1);
        check("min_by", &args, ints(vec![1]).1);
    }
}

fn list(values: ArrayRef) -> ArrayRef {
    let offsets = OffsetBuffer::from_lengths([values.len()]);
    let item = Field::new("item", values.data_type().clone(), true);
    Arc::new(ListArray::new(Arc::new(item), offsets, values, None))
}

fn take(values: &ArrayRef, rows: Vec<Option<u32>>) -> ArrayRef {
    arrow_select::take::take(values.as_ref(), &UInt32Array::from(rows), None).unwrap()
}

#[test]
fn first_present_and_array_order_preserve_nulls_and_duplicates() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7), Some(2), Some(7)]));
    let args = [(
        FunctionValueType::new(DataType::Int64, true),
        values.clone(),
    )];
    check("any_value", &args, ints(vec![7]).1);
    check("array_agg", &args, list(values));
    let empty = [(args[0].0.clone(), args[0].1.slice(0, 0))];
    assert!(declared_call("any_value", &empty, Single, None).is_null(0));
}

#[test]
fn top_n_keeps_duplicates_in_best_first_order() {
    let values = Int64Array::from(vec![Some(7), None, Some(-2), Some(9), Some(7)]);
    let args = [
        (
            FunctionValueType::new(DataType::Int64, true),
            Arc::new(values) as ArrayRef,
        ),
        ints(vec![2; 5]),
    ];
    check("min", &args, list(ints(vec![-2, 7]).1));
    check("max", &args, list(ints(vec![9, 7]).1));
}

// The two rows are ascending, independent of their physical representation.
fn temporal(ty: TemporalType) -> Input {
    let storage = ValueTypeStorageLifetime::pure();
    let declaration = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(ty), false, storage.clone()).unwrap(),
        ValueLayout::try_new(&ty.carrier(), storage).unwrap(),
    )
    .unwrap();
    let bytes = [false, true].into_iter().map(|later| {
        let fraction = if later {
            ty.precision().picosecond_step()
        } else {
            0
        };
        let instant = TemporalMicros::from_picos(i128::from(fraction)).unwrap();
        let offset = if later { 0 } else { 60 };
        let value = match ty {
            TemporalType::TimeWithTimeZone(_) => TemporalValue::TimeWithTimeZone {
                picos: i64::from(offset) * 60_000_000_000_000 + fraction,
                offset_minutes: offset,
            },
            TemporalType::TimestampWithTimeZone(_) => TemporalValue::TimestampWithTimeZone {
                instant,
                zone: TimeZoneKey::from_offset_minutes(offset).unwrap(),
            },
            TemporalType::Timestamp(_) => TemporalValue::Timestamp(instant),
            _ => unreachable!(),
        };
        match value.to_carrier(ty).unwrap() {
            TemporalCarrier::ZonedTime(v) => v.to_vec(),
            TemporalCarrier::Wide(v) => v.to_vec(),
            TemporalCarrier::ZonedTimestamp(v) => v.to_vec(),
            _ => unreachable!(),
        }
    });
    (
        declaration,
        Arc::new(FixedSizeBinaryArray::try_from_iter(bytes).unwrap()),
    )
}

fn nested((ty, values): &Input) -> [Input; 3] {
    let nullable = ty.with_nullable(true).unwrap();
    let row = declared_struct(
        vec![("v".into(), nullable.clone()), ("missing".into(), nullable)],
        false,
    )
    .unwrap();
    let DataType::Struct(fields) = row.data_type() else {
        unreachable!()
    };
    let nulls = arrow_array::new_null_array(values.data_type(), 2);
    let rows = StructArray::new(fields.clone(), vec![values.clone(), nulls], None);
    let array = declared_list(ty, false).unwrap();
    let DataType::List(item) = array.data_type() else {
        unreachable!()
    };
    let items = take(values, vec![Some(0), None, Some(1), None]);
    let offsets = OffsetBuffer::from_lengths([2, 2]);
    let arrays = ListArray::new(item.clone(), offsets.clone(), items.clone(), None);
    let map = crate::binding::map_of(ty);
    let DataType::Map(entry, sorted) = map.data_type() else {
        unreachable!()
    };
    let DataType::Struct(pair) = entry.data_type() else {
        unreachable!()
    };
    let keys = Arc::new(Int32Array::from(vec![1, 2, 1, 2]));
    let entries = StructArray::new(pair.clone(), vec![keys, items], None);
    let maps = MapArray::new(entry.clone(), offsets, entries, None, *sorted);
    [
        (row, Arc::new(rows)),
        (array, Arc::new(arrays)),
        (map, Arc::new(maps)),
    ]
}

fn check_payload(value: &Input) {
    let first = value.1.slice(0, 1);
    let last = value.1.slice(1, 1);
    for name in ["any_value", "arbitrary"] {
        check(name, std::slice::from_ref(value), first.clone());
    }
    check(
        "array_agg",
        std::slice::from_ref(value),
        list(value.1.clone()),
    );
    let args = [value.clone(), ints(vec![1, 2])];
    check("min_by", &args, first);
    check("max_by", &args, last);
}

fn check_order(input: &Input) {
    let args = [ints(vec![1, 2]), input.clone()];
    check("min_by", &args, ints(vec![1]).1);
    check("max_by", &args, ints(vec![2]).1);
    let args = [input.clone(), ints(vec![3, 3])];
    check("min", &args, list(input.1.clone()));
    check("max", &args, list(take(&input.1, vec![Some(1), Some(0)])));
}

#[test]
fn retained_values_round_trip_by_declaration() {
    let mut inputs = Vec::new();
    for p in [0, 3, 6, 9, 12] {
        let precision = TemporalPrecision::new(p).unwrap();
        inputs.push(temporal(TemporalType::TimeWithTimeZone(precision)));
        inputs.push(temporal(TemporalType::TimestampWithTimeZone(precision)));
    }
    for p in [7, 9, 12] {
        inputs.push(temporal(TemporalType::Timestamp(
            TemporalPrecision::new(p).unwrap(),
        )));
    }
    for domain in [ValueLogicalType::Uuid, ValueLogicalType::IpAddress] {
        let ty =
            FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain)
                .unwrap();
        inputs.push((
            ty,
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([[0; 16], [255; 16]].into_iter()).unwrap(),
            ),
        ));
    }
    for bytes in [[b"".as_slice(), b"\x00"], [b"\x00".as_slice(), b"\xff"]] {
        inputs.push((
            FunctionValueType::new(DataType::Binary, false),
            Arc::new(BinaryArray::from_iter_values(bytes)),
        ));
    }
    for input in inputs {
        let [row, array, map] = nested(&input);
        for ordered in [&input, &row, &array] {
            check_payload(ordered);
            check_order(ordered);
        }
        check_payload(&map);
    }
}

#[test]
fn empty_temporal_partial_does_not_supply_a_required_argument() {
    let value = temporal(TemporalType::TimestampWithTimeZone(
        TemporalPrecision::DEFAULT,
    ));
    let empty = [(value.0.clone(), value.1.slice(0, 0))];
    let absent = declared_call("any_value", &empty, Partial, None);
    assert!(absent.is_null(0));
    let args = std::slice::from_ref(&value);
    let present = declared_call("any_value", args, Partial, None);
    let merged = arrow_select::concat::concat(&[absent.as_ref(), present.as_ref()]).unwrap();
    let result = declared_call("any_value", args, Final, Some(&[merged]));
    assert_eq!(result.to_data(), value.1.slice(0, 1).to_data());
}

#[test]
fn by_disfavors_unordered_keys_and_keeps_the_first_tie() {
    let ty = FunctionValueType::new(DataType::Float64, true);
    let keys: ArrayRef = Arc::new(Float64Array::from(vec![
        None,
        Some(f64::NAN),
        Some(2.),
        Some(2.),
    ]));
    let row_ty = declared_struct(vec![("key".into(), ty.clone())], false).unwrap();
    let DataType::Struct(fields) = row_ty.data_type() else {
        unreachable!()
    };
    let rows: ArrayRef = Arc::new(StructArray::new(fields.clone(), vec![keys.clone()], None));
    for input in [(ty, keys), (row_ty, rows)] {
        let args = [ints(vec![1, 2, 3, 4]), input];
        for name in ["min_by", "max_by"] {
            check(name, &args, ints(vec![3]).1);
        }
    }
}
