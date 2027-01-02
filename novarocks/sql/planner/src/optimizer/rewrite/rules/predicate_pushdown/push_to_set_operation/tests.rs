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

//! Inspect branch-local scalar identities, casts and physical declarations.

use super::*;
use crate::analysis::BinOp;
use crate::optimizer::operator::{ExceptOp, FilterOp, IntersectOp, UnionOp, ValuesOp};
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
use std::{cell::RefCell, rc::Rc};

fn column(id: u32, ty: DataType, nullable: bool) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: format!("c{id}"),
        value_type: FunctionValueType::new(ty, nullable),
        is_internal: false,
    }
}

fn filter(predicate: ScalarId, op: Operator, branches: Vec<Vec<OutputColumn>>) -> OptExpr {
    let children = branches
        .into_iter()
        .map(|columns| {
            OptExpr::leaf(Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns,
            }))
        })
        .collect();
    OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate }),
        vec![OptExpr::new(op, children)],
    )
}

#[test]
fn maps_by_position_and_aligns_each_branch_before_comparison() {
    let output = vec![
        column(1, DataType::Int64, true),
        column(2, DataType::Int64, true),
    ];
    let branches = vec![
        vec![
            column(4, DataType::Int64, true),
            column(3, DataType::Int32, false),
        ],
        vec![
            column(5, DataType::Int64, true),
            column(6, DataType::Int64, true),
        ],
        vec![
            column(7, DataType::Int64, true),
            column(8, DataType::Int64, false),
        ],
    ];
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    let mut arena = ScalarArena::new();
    let child = make_column_ref_expr(&mut arena, &output[1], &ctx.control_view()).unwrap();
    let predicate = arena.intern(
        ScalarNode::IsNull {
            child,
            negated: true,
        },
        FunctionValueType::new(DataType::Boolean, false),
    );
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    for all in [true, false] {
        for op in [
            Operator::LogicalUnion(UnionOp {
                all,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            Operator::LogicalIntersect(IntersectOp {
                all,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            Operator::LogicalExcept(ExceptOp {
                all,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
        ] {
            let plan = filter(predicate, op, branches.clone());
            let rule = PushDownPredicateSetOperation;
            assert!(rule.matches(&plan, &ctx));
            let RewriteResult::Changed(out) = rule.apply(plan, &mut ctx).unwrap() else {
                panic!("expected every branch to receive the predicate")
            };
            let arena = ctx.scalar_arena();
            let arena = arena.borrow();
            assert_eq!(out.children.len(), branches.len());
            for (branch, source) in out.children.iter().zip(&branches) {
                let Operator::LogicalFilter(f) = &branch.op else {
                    panic!("missing branch filter")
                };
                let ScalarNode::IsNull { child, .. } = arena.node(f.predicate) else {
                    panic!("missing null test")
                };
                let local = &source[1];
                assert_eq!(
                    arena.value_type(*child),
                    &FunctionValueType::new(DataType::Int64, local.value_type.nullable())
                );
                let reference = if local.value_type.data_type() == &DataType::Int32 {
                    let ScalarNode::Cast {
                        child,
                        cast_mode: None,
                        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                        ..
                    } = arena.node(*child)
                    else {
                        panic!("expected a widening cast")
                    };
                    *child
                } else {
                    *child
                };
                assert_eq!(
                    scalar_expr::column_id(&arena, reference),
                    Some(local.column_id)
                );
                assert_eq!(arena.value_type(reference), &local.value_type);
            }
        }
    }
}

#[test]
fn only_union_all_can_filter_by_the_sign_of_a_zero_before_combining_inputs() {
    let output = vec![column(1, DataType::Float64, true)];
    let branches = vec![
        vec![column(2, DataType::Float64, true)],
        vec![column(3, DataType::Float64, true)],
    ];
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    let mut arena = ScalarArena::new();
    let x = make_column_ref_expr(&mut arena, &output[0], &ctx.control_view()).unwrap();
    let one = arena.intern(
        ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
            crate::analysis::LiteralValue::Float(1.0),
        )),
        FunctionValueType::new(DataType::Float64, false),
    );
    let ratio = arena.test_intern_operator(BinOp::Div, one, x, DecimalOverflowPolicy::OutputNull);
    let predicate =
        arena.test_intern_operator(BinOp::Gt, ratio, one, DecimalOverflowPolicy::OutputNull);
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    for (op, passes) in [
        (
            Operator::LogicalUnion(UnionOp {
                all: true,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            true,
        ),
        (
            Operator::LogicalUnion(UnionOp {
                all: false,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            false,
        ),
        (
            Operator::LogicalIntersect(IntersectOp {
                all: true,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            false,
        ),
        (
            Operator::LogicalExcept(ExceptOp {
                all: false,
                output_columns: output.clone(),
                child_output_columns: branches.clone(),
            }),
            false,
        ),
    ] {
        let result = PushDownPredicateSetOperation
            .apply(filter(predicate, op, branches.clone()), &mut ctx)
            .unwrap();
        assert_eq!(matches!(result, RewriteResult::Changed(_)), passes);
    }
}
