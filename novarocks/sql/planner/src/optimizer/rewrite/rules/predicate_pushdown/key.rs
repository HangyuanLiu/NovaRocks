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

//! A filter crossing a grouping boundary must agree on every
//! representation of a key. Check the output keys before substitution.
use crate::common::binary_operator::{scalar_comparison, scalar_in_list};
use crate::common::group_representative::ambiguous_group_representative;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use novarocks_scalar_types::OperatorFunction;

pub(crate) fn key_allows(arena: &ScalarArena, term: ScalarId) -> bool {
    scalar_expr::all_column_refs_match(arena, term, |_, ty| !ty.value_type().contains_json_leaf())
        && invariant(arena, term)
}

fn independent(arena: &ScalarArena, root: ScalarId) -> bool {
    scalar_expr::all_column_refs_match(arena, root, |_, ty| {
        !ambiguous_group_representative(ty.value_type())
    })
}

fn operand(arena: &ScalarArena, root: ScalarId) -> bool {
    let mut id = root;
    while let ScalarNode::Nested(inner) = arena.node(id) {
        id = *inner;
    }
    scalar_expr::column_id(arena, id).is_some() || independent(arena, id)
}

#[recursive::recursive]
fn invariant(arena: &ScalarArena, root: ScalarId) -> bool {
    if let Some((_, args)) = scalar_comparison(arena, root) {
        return args.into_iter().all(|id| operand(arena, id));
    }
    if let Some((probe, list)) = scalar_in_list(arena, root) {
        return operand(arena, probe) && list.iter().all(|&id| operand(arena, id));
    }
    match arena.node(root) {
        ScalarNode::Nested(child) => invariant(arena, *child),
        ScalarNode::IsNull { child, .. } => operand(arena, *child),
        ScalarNode::BooleanConnective { left, right, .. } => {
            invariant(arena, *left) && invariant(arena, *right)
        }
        ScalarNode::FunctionCall { binding, args, .. }
            if args.len() == 1
                && OperatorFunction::from_function_id(&binding.function_id)
                    == Some(OperatorFunction::BooleanNot) =>
        {
            invariant(arena, args[0])
        }
        _ => independent(arena, root),
    }
}

#[cfg(test)]
mod tests;
