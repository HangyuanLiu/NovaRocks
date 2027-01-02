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

// Inspect the order of scalar IDs before later scan rewrites.
use super::*;
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarNode};
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
use std::{cell::RefCell, rc::Rc};

#[test]
fn inner_terms_precede_new_terms_and_keep_the_first_shared_use() {
    let mut arena = ScalarArena::new();
    let [policy, shared, user] = [1, 2, 3].map(|id| {
        arena.intern(
            ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
            FunctionValueType::new(DataType::Boolean, true),
        )
    });
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    let mut filter = |terms, children| {
        let predicate = scalar_expr::combine_conjuncts(&mut arena, terms, &ctx.control_view())
            .unwrap()
            .unwrap();
        OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), children)
    };
    let inner = filter(vec![policy, shared], vec![]);
    let outer = filter(vec![user, shared], vec![inner]);
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    let RewriteResult::Changed(out) = MergeFilters.apply(outer, &mut ctx).unwrap() else {
        panic!("expected one filter")
    };
    let Operator::LogicalFilter(merged) = out.op else {
        panic!("missing filter")
    };
    assert_eq!(
        scalar_expr::conjuncts(&ctx.scalar_arena().borrow(), merged.predicate),
        [policy, shared, user]
    );
}
