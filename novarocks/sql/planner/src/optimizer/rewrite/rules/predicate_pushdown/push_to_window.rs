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

//! Only whole partitions can be removed before a window runs.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{Operator, WindowOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::required_columns::can_drop_window_sort;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::wrap_remaining_filter_opt_scalar;
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr;

pub(crate) struct PushDownPredicateWindow;

pub(super) fn uses_partition_keys(arena: &ScalarArena, window: &WindowOp, term: ScalarId) -> bool {
    scalar_expr::all_column_refs_match(arena, term, |id, ty| {
        window.window_exprs.iter().all(|call| {
            call.partition_by.iter().any(|&key| {
                scalar_expr::column_id(arena, key) == Some(id) && arena.value_type(key) == ty
            })
        })
    })
}

impl LogicalRewriteRule for PushDownPredicateWindow {
    fn name(&self) -> &'static str {
        "PushDownPredicateWindow"
    }
    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }
    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Window,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }
    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        expr.unary_input().children.len() == 1
    }
    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalFilter(filter) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let mut child = expr.children.remove(0);
        let Operator::LogicalWindow(window) = &child.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let (moved, remaining): (Vec<_>, Vec<_>) = scalar_expr::conjuncts(&arena, filter.predicate)
            .into_iter()
            .partition(|&term| {
                super::can_pass(arena.effects(term))
                    && uses_partition_keys(&arena, window, term)
                    && super::key_allows(&arena, term)
            });
        if moved.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        // Keep a dedicated sort adjacent to its ranking functions. A reused
        // ordering or a partition limit remains an independent boundary.
        let target = if can_drop_window_sort(window, &child.children[0].op) {
            &mut child.children[0]
        } else {
            &mut child
        };
        let input = target.children.remove(0);
        let control = ctx.control_view();
        target.children.push(wrap_remaining_filter_opt_scalar(
            input, moved, &mut arena, &control,
        )?);
        Ok(RewriteResult::Changed(wrap_remaining_filter_opt_scalar(
            child, remaining, &mut arena, &control,
        )?))
    }
}

#[cfg(test)]
mod tests;
