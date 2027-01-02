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

//! Exchange can widen nested fields without changing the declared state.
use super::*;
use AggregateKernelPhase::{Final, Intermediate, Partial, Single};
use arrow_array::{Array, ListArray};
use arrow_buffer::OffsetBuffer;
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::array_projection::rebuild_array_observed;

fn transport_type(ty: &DataType) -> DataType {
    fn field(original: &Field, nullable: bool) -> Arc<Field> {
        Arc::new(
            original
                .clone()
                .with_data_type(transport_type(original.data_type()))
                .with_nullable(nullable),
        )
    }
    match ty {
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| field(f, true)).collect())
        }
        DataType::List(item) => DataType::List(field(item, true)),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(pair) = entries.data_type() else {
                unreachable!()
            };
            let children = vec![field(&pair[0], false), field(&pair[1], true)];
            let entries = entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(children.into()));
            DataType::Map(Arc::new(entries), *sorted)
        }
        _ => ty.clone(),
    }
}

fn exchanged(input: &ArrayRef) -> ArrayRef {
    rebuild_array_observed::<KernelFailure, _>(
        input,
        &transport_type(input.data_type()),
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn row(values: ArrayRef, nullable: bool) -> ArrayRef {
    let field = Field::new("id", values.data_type().clone(), nullable);
    Arc::new(StructArray::new(vec![field].into(), vec![values], None))
}

fn lists(values: ArrayRef) -> ArrayRef {
    let field = Field::new("item", values.data_type().clone(), true);
    let offsets = OffsetBuffer::from_lengths(vec![1; values.len()]);
    Arc::new(ListArray::new(Arc::new(field), offsets, values, None))
}

fn numbers() -> ArrayRef {
    Arc::new(Int64Array::from(vec![7, 3, 9]))
}

fn check(call: &RequiredCall) {
    let expected = call.run(Single, &call.columns);
    // The first two arrivals share a local group. The final arrival comes
    // from another partition, and both states reach the same final group.
    let partial = if call.columns[0].len() == 3 {
        run_batches(
            &call.prepare(Partial),
            &[(&call.columns, &[0, 1, 2], &[0, 0, 1])],
            2,
        )
    } else {
        call.run(Partial, &call.columns)
    };
    let state = exchanged(&partial);
    let final_value = call.run(Final, std::slice::from_ref(&state));
    assert_eq!(final_value.to_data(), expected.to_data(), "{}", call.name);
    let combined = call.run(Intermediate, &[state]);
    let final_value = call.run(Final, &[exchanged(&combined)]);
    assert_eq!(final_value.to_data(), expected.to_data(), "{}", call.name);
}

#[test]
fn representatives_keep_the_original_row() {
    for nullable in [false, true] {
        let value = row(numbers(), nullable);
        for name in ["__json_group_representative", "any_value", "arbitrary"] {
            check(&required(name, &[&value]));
        }
    }
}

#[test]
fn map_states_preserve_required_keys_and_row_values() {
    for nullable in [false, true] {
        let value = row(numbers(), nullable);
        let keys = numbers();
        let map = required("map_agg", &[&keys, &value]);
        check(&map);
        let values = map.run(Single, &map.columns);
        for name in ["map_union", "any_value", "arbitrary", "array_agg", "count"] {
            check(&required(name, &[&values]));
        }
    }
}

#[test]
fn row_arguments_survive_state_exchange() {
    for nullable in [false, true] {
        let value = row(numbers(), nullable);
        for input in [
            value.clone(),
            row(value.clone(), nullable),
            lists(value.clone()),
            row(lists(numbers()), nullable),
        ] {
            for name in [
                "min",
                "max",
                "count",
                "any_value",
                "arbitrary",
                "array_agg",
                "array_agg_distinct",
                "histogram",
                "multi_distinct_count",
                "approx_distinct",
                "checksum",
            ] {
                check(&required(name, &[&input]));
            }
            for name in ["max_by", "min_by", "multimap_agg", "map_agg"] {
                check(&required(name, &[&numbers(), &input]));
            }
            for name in ["max_by", "min_by", "map_agg", "multimap_agg"] {
                check(&required(name, &[&input, &numbers()]));
            }
        }
    }
}

#[test]
fn extrema_emit_the_declared_type_even_beside_a_null_group() {
    let value = row(numbers(), false);
    let rows = &[0, 1, 2];
    let groups = &[0, 0, 0];
    for name in ["max", "min"] {
        let call = required(name, &[&value]);
        let run = |phase, input: &ArrayRef, rows: &[usize], groups: &[usize]| {
            run_batches(
                &call.prepare(phase),
                &[(std::slice::from_ref(input), rows, groups)],
                2,
            )
        };
        let expected = run(Single, &value, rows, groups);
        assert!(expected.is_valid(0) && expected.is_null(1));
        let wide = exchanged(&value);
        assert_ne!(wide.data_type(), value.data_type());
        assert_eq!(
            run(Single, &wide, rows, groups).to_data(),
            expected.to_data()
        );
        let partial = run(Partial, &value, rows, groups);
        let result = run(Final, &exchanged(&partial), &[0, 1], &[0, 1]);
        assert_eq!(result.to_data(), expected.to_data());
    }
}

#[test]
fn a_real_null_in_a_required_field_is_an_invariant_failure() {
    let call = required("max", &[&row(numbers(), false)]);
    let invalid = row(Arc::new(Int64Array::from(vec![None])), true);
    let error = try_emit_batches(&call.prepare(Final), &[(&[invalid], &[0], &[0])], 1).unwrap_err();
    let EvaluationFailure::Kernel(failure) = error else {
        panic!("{error:?}")
    };
    assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
}
