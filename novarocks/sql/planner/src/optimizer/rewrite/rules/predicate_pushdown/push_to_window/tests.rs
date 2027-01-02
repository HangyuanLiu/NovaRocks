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

// Inspect ownership of the ordering, which is not part of the public plan.
use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, ScalarWindowSpec, SortOp, ValuesOp};
use crate::optimizer::scalar::{ScalarNode, SortKey};
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
use std::{cell::RefCell, rc::Rc};

#[test]
fn moves_only_the_partition_term_and_crosses_only_an_owned_unlimited_sort() {
    for (owned, limit, crosses) in [
        (true, None, true),
        (false, None, false),
        (true, Some(1), false),
    ] {
        let mut arena = ScalarArena::new();
        let [key, rank] = [1, 2].map(ColumnId::new_for_test);
        let ty = FunctionValueType::new(DataType::Int64, false);
        let [p, r] = [key, rank].map(|id| arena.intern(ScalarNode::ColumnRef(id), ty.clone()));
        let [a, b] = [p, r].map(|child| {
            arena.intern(
                ScalarNode::IsNull {
                    child,
                    negated: true,
                },
                FunctionValueType::new(DataType::Boolean, false),
            )
        });
        let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
        let predicate = scalar_expr::combine_conjuncts(&mut arena, vec![a, b], &ctx.control_view())
            .unwrap()
            .unwrap();
        ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
        let output = |column_id, name: &str| OutputColumn {
            column_id,
            name: name.into(),
            value_type: ty.clone(),
            is_internal: false,
        };
        let input = OptExpr::leaf(Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![output(key, "p")],
        }));
        let sort = OptExpr::new(
            Operator::LogicalSort(SortOp {
                items: vec![SortKey {
                    expr: p,
                    asc: true,
                    nulls_first: true,
                    display: None,
                }],
                analytic_partition_exprs: vec![p],
                partition_limit: limit,
                topn_type: limit.map(|_| crate::common::SqlTopNType::RowNumber),
            }),
            vec![input],
        );
        let row = ScalarWindowSpec {
            output_column_id: rank,
            name: "row_number".into(),
            args: vec![],
            distinct: false,
            binding: crate::analysis::test_window_binding(
                "row_number",
                &[],
                DataType::Int64,
                false,
            ),
            function_order_by: vec![],
            aggregate_binding: None,
            partition_by: vec![p],
            order_by: vec![],
            window_frame: None,
            ignore_nulls: false,
        };
        let window = OptExpr::new(
            Operator::LogicalWindow(WindowOp {
                planning: Default::default(),
                owns_sort: owned,
                window_exprs: vec![row],
                output_columns: vec![output(key, "p"), output(rank, "rn")],
            }),
            vec![sort],
        );
        let plan = OptExpr::new(
            Operator::LogicalFilter(FilterOp { predicate }),
            vec![window],
        );
        let RewriteResult::Changed(out) = PushDownPredicateWindow.apply(plan, &mut ctx).unwrap()
        else {
            panic!("expected a partition filter")
        };
        assert!(matches!(&out.op,Operator::LogicalFilter(f) if f.predicate==b));
        let below = out.unary_input().unary_input();
        assert_eq!(matches!(below.op, Operator::LogicalSort(_)), crosses);
        let pushed = if crosses { below.unary_input() } else { below };
        assert!(matches!(&pushed.op,Operator::LogicalFilter(f) if f.predicate==a));
    }
}
