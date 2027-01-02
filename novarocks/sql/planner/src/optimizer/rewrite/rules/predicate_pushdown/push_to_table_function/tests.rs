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

//! Check the input and both kinds of generated output on the same UNNEST.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, TableFunctionOp, ValuesOp};
use crate::optimizer::scalar::{ScalarArena, ScalarNode, test_table_binding};
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
use std::{cell::RefCell, rc::Rc};

#[test]
fn generated_values_and_ordinality_stay_above_each_kind_of_unnest() {
    for is_left_join in [false, true] {
        let mut arena = ScalarArena::new();
        let [input, item, pos] = [1, 2, 3].map(|id| OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: format!("c{id}"),
            value_type: FunctionValueType::new(DataType::Int64, true),
            is_internal: false,
        });
        let [guard, element, ordinal] = [&input, &item, &pos].map(|col| {
            let child = arena.intern(ScalarNode::ColumnRef(col.column_id), col.value_type.clone());
            arena.intern(
                ScalarNode::IsNull {
                    child,
                    negated: true,
                },
                FunctionValueType::new(DataType::Boolean, false),
            )
        });
        let unnest = OptExpr::new(
            Operator::LogicalTableFunction(TableFunctionOp {
                function_name: "unnest".into(),
                args: vec![],
                binding: test_table_binding(
                    &arena,
                    "unnest",
                    &[],
                    std::slice::from_ref(&item.value_type),
                ),
                alias: None,
                ordinality: Some(pos.column_id),
                output_columns: vec![item, pos],
                is_left_join,
            }),
            vec![OptExpr::leaf(Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![input],
            }))],
        );
        let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
        let predicate = scalar_expr::combine_conjuncts(
            &mut arena,
            vec![element, guard, ordinal],
            &ctx.control_view(),
        )
        .unwrap()
        .unwrap();
        let filter = OptExpr::new(
            Operator::LogicalFilter(FilterOp { predicate }),
            vec![unnest],
        );
        ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
        let rule = PushDownPredicateTableFunction;
        assert!(rule.matches(&filter, &ctx));
        let RewriteResult::Changed(out) = rule.apply(filter, &mut ctx).unwrap() else {
            panic!("expected the input predicate below UNNEST")
        };
        let Operator::LogicalFilter(residual) = &out.op else {
            panic!("missing residual")
        };
        assert_eq!(
            scalar_expr::conjuncts(&ctx.scalar_arena().borrow(), residual.predicate),
            [element, ordinal]
        );
        assert!(
            matches!(&out.unary_input().unary_input().op, Operator::LogicalFilter(f) if f.predicate==guard)
        );
    }
}
