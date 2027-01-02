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

//! OQ-2: derive `IS NOT NULL` predicates on equi-join keys for null-rejecting
//! join types (Inner / LeftSemi / RightSemi), mirroring StarRocks
//! `JoinPredicatePushdown.deriveIsNotNullPredicate`. The derived `Filter` is
//! pushed to the scan by the existing PredicatePushdownPostJoin pushdown rules
//! running in the same fixed-point loop.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::predicate_pushdown::row_guarantee::subtree_guarantees_predicate;
use crate::optimizer::rewrite::rules::utils::{
    join_equi_keys_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

pub(crate) struct DeriveJoinNotNullPredicate;

/// `(derive_left, derive_right)`: which sides' equi-keys may receive IS NOT NULL.
/// Mirrors StarRocks: inner -> both; left-semi -> right; right-semi -> left.
/// Anti / null-aware-anti / outer / cross -> neither (see spec §3.1).
fn safe_sides(join_type: JoinKind) -> (bool, bool) {
    match join_type {
        JoinKind::Inner => (true, true),
        JoinKind::LeftSemi => (false, true),
        JoinKind::RightSemi => (true, false),
        JoinKind::LeftMark { .. }
        | JoinKind::LeftAnti
        | JoinKind::RightAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftOuter
        | JoinKind::RightOuter
        | JoinKind::FullOuter
        | JoinKind::Cross => (false, false),
    }
}

impl LogicalRewriteRule for DeriveJoinNotNullPredicate {
    fn name(&self) -> &'static str {
        "DeriveJoinNotNullPredicate"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Join,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalJoin(join) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 2 {
            return Ok(RewriteResult::Unchanged);
        }
        let right = children.remove(1);
        let left = children.remove(0);
        let (derive_left, derive_right) = safe_sides(join.join_type);
        if !derive_left && !derive_right {
            return Ok(RewriteResult::Unchanged);
        }
        let arena_rc = ctx.scalar_arena();
        let (left_preds, right_preds) = {
            let mut arena = arena_rc.borrow_mut();
            let keys = join_equi_keys_opt(&join, &left, &right, &arena);
            let left_preds = if derive_left {
                eligible_not_null(
                    &left,
                    keys.iter().map(|key| key.left),
                    &mut arena,
                    &ctx.control_view(),
                )?
            } else {
                Vec::new()
            };
            let right_preds = if derive_right {
                eligible_not_null(
                    &right,
                    keys.iter().map(|key| key.right),
                    &mut arena,
                    &ctx.control_view(),
                )?
            } else {
                Vec::new()
            };
            (left_preds, right_preds)
        };
        if left_preds.is_empty() && right_preds.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let new_left = wrap_remaining_filter_opt_scalar(
            left,
            left_preds,
            &mut arena_rc.borrow_mut(),
            &ctx.control_view(),
        )?;
        let new_right = wrap_remaining_filter_opt_scalar(
            right,
            right_preds,
            &mut arena_rc.borrow_mut(),
            &ctx.control_view(),
        )?;

        let result = OptExpr {
            op: Operator::LogicalJoin(join),
            children: vec![new_left, new_right],
            required_output_columns,
        };
        Ok(RewriteResult::Changed(result))
    }
}

/// For each candidate key operand (a ColumnRef from `child`), build the
/// `IS NOT NULL` predicates to add: keep only operands that are (a) nullable and
/// (b) not already guaranteed non-null by `child`. Dedupe by
/// column identity within the side.
fn eligible_not_null(
    child: &OptExpr,
    operands: impl Iterator<Item = ScalarId>,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarId>, SqlCompileError> {
    let mut seen_ids: HashSet<ColumnId> = HashSet::new();
    let mut preds = Vec::new();
    for operand in operands {
        if !arena.nullable(operand) {
            continue;
        }
        let ScalarNode::ColumnRef(column_id) = arena.node(operand) else {
            continue;
        };
        if *column_id == ColumnId::UNSET {
            continue;
        }
        if seen_ids.insert(*column_id) {
            let predicate = is_not_null(arena, operand, control)?;
            if !subtree_guarantees_predicate(arena, child, predicate, control)? {
                preds.push(predicate);
            }
        }
    }
    Ok(preds)
}

fn is_not_null(
    arena: &mut ScalarArena,
    operand: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    arena.intern_observed(
        ScalarNode::IsNull {
            child: operand,
            negated: true,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        control,
    )
}

#[cfg(test)]
mod tests;
