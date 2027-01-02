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
use arrow_schema::DataType;
use novarocks_functions::{
    AggregateKernelPhase::{Final, Partial, Single},
    FunctionValueType,
};
use novarocks_scalar_types::ValueLogicalType;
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
    let result = declared_call(name, args, Final, Some(&[merged]));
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
