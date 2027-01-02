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

// Test the private key check before a grouping expression is substituted.
use super::*;
use crate::column_id::ColumnId;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    DecimalOverflowPolicy, FunctionValueType, TrinoCastMode, ValueLogicalType,
};

#[test]
fn a_null_test_can_observe_a_float_key_but_not_its_rendering_or_json() {
    let mut arena = ScalarArena::new();
    let key = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(1)),
        FunctionValueType::new(DataType::Float64, true),
    );
    let rendered = arena.intern(
        ScalarNode::Cast {
            child: key,
            cast_mode: Some(TrinoCastMode::Explicit),
            target: DataType::Utf8,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        },
        FunctionValueType::new(DataType::Utf8, true),
    );
    let json = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(2)),
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap(),
    );
    for (child, allowed) in [(key, true), (rendered, false), (json, false)] {
        let test = arena.intern(
            ScalarNode::IsNull {
                child,
                negated: false,
            },
            FunctionValueType::new(DataType::Boolean, false),
        );
        assert_eq!(key_allows(&arena, test), allowed);
    }
}

#[test]
fn direct_comparisons_are_invariant_but_division_can_observe_signed_zero() {
    use crate::analysis::BinOp;
    use DecimalOverflowPolicy::OutputNull;
    let mut arena = ScalarArena::new();
    let [x, y] = [1, 2].map(|id| {
        arena.intern(
            ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
            FunctionValueType::new(DataType::Float64, true),
        )
    });
    let direct = arena.test_intern_operator(BinOp::Le, x, y, OutputNull);
    let ratio = arena.test_intern_operator(BinOp::Div, x, y, OutputNull);
    let sensitive = arena.test_intern_operator(BinOp::Le, ratio, x, OutputNull);
    assert!(key_allows(&arena, direct));
    assert!(!key_allows(&arena, sensitive));
    let either =
        arena.test_intern_operator(crate::common::BooleanOp::Or, direct, sensitive, OutputNull);
    assert!(!key_allows(&arena, either));
}
