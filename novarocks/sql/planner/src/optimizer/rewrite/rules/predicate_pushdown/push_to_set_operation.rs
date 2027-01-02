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

//! Translate a predicate to every branch using the set operation's
//! positional mapping. Only UNION ALL preserves individual occurrences.
use std::collections::{HashMap, HashSet};

use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;
use crate::optimizer::logical_props::make_column_ref_expr;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::wrap_remaining_filter_opt_scalar;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use novarocks_scalar_types::{DecimalOverflowPolicy, PureCompileControl};

use super::push_through_project::remap_scalar;

pub(crate) struct PushDownPredicateSetOperation;

impl LogicalRewriteRule for PushDownPredicateSetOperation {
    fn name(&self) -> &'static str {
        "PushDownPredicateSetOperation"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Leaf],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        matches!(
            expr.unary_input().op,
            Operator::LogicalUnion(_) | Operator::LogicalIntersect(_) | Operator::LogicalExcept(_)
        )
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalFilter(filter) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let mut set = expr.children.remove(0);
        let (union_all, output, branches) = match &set.op {
            Operator::LogicalUnion(op) => (op.all, &op.output_columns, &op.child_output_columns),
            Operator::LogicalIntersect(op) => (false, &op.output_columns, &op.child_output_columns),
            Operator::LogicalExcept(op) => (false, &op.output_columns, &op.child_output_columns),
            _ => return Ok(RewriteResult::Unchanged),
        };
        if branches.is_empty() || branches.len() != set.children.len() {
            return Ok(RewriteResult::Unchanged);
        }
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let control = ctx.control_view();
        let referenced = scalar_expr::collect_column_ids(&arena, filter.predicate);
        let bindings = branches
            .iter()
            .map(|branch| branch_bindings(&mut arena, output, branch, &referenced, &control))
            .collect::<Result<Vec<_>, _>>()?;
        let mut pushed = vec![Vec::new(); bindings.len()];
        let mut remaining = Vec::new();
        for term in scalar_expr::conjuncts(&arena, filter.predicate) {
            let effects = arena.effects(term);
            let movable = if union_all {
                !effects.has_internal_assertion
            } else {
                super::can_pass(effects) && super::key_allows(&arena, term)
            };
            if !movable {
                remaining.push(term);
                continue;
            }
            // A partial move changes multiplicities and can introduce
            // rows into EXCEPT. Commit translations together or not at all.
            let translated = bindings
                .iter()
                .map(|mapping| remap_scalar(&mut arena, term, mapping, &control))
                .collect::<Result<Option<Vec<_>>, _>>()?;
            if let Some(terms) = translated {
                for (branch, predicate) in pushed.iter_mut().zip(terms) {
                    branch.push(predicate);
                }
            } else {
                remaining.push(term);
            }
        }
        if pushed[0].is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        set.children = set
            .children
            .into_iter()
            .zip(pushed)
            .map(|(child, terms)| {
                wrap_remaining_filter_opt_scalar(child, terms, &mut arena, &control)
            })
            .collect::<Result<_, _>>()?;
        Ok(RewriteResult::Changed(wrap_remaining_filter_opt_scalar(
            set, remaining, &mut arena, &control,
        )?))
    }
}

/// Match contract_lowering::align_set_op_branch. The comparison type
/// preserves the branch's root nullability, including on implicit casts.
pub(super) fn branch_bindings(
    arena: &mut ScalarArena,
    output: &[OutputColumn],
    branch: &[OutputColumn],
    referenced: &HashSet<ColumnId>,
    control: &dyn PureCompileControl,
) -> Result<HashMap<ColumnId, Option<ScalarId>>, SqlCompileError> {
    let mut bindings = HashMap::with_capacity(referenced.len());
    for (published, source) in output.iter().zip(branch) {
        if !referenced.contains(&published.column_id) {
            continue;
        }
        let child = make_column_ref_expr(arena, source, control)?;
        let target = published
            .value_type
            .with_nullable(source.value_type.nullable())
            .expect("validated root NULL contract");
        let value = if source.value_type == target {
            child
        } else {
            arena.intern_observed(
                ScalarNode::Cast {
                    child,
                    target: target.data_type().clone(),
                    cast_mode: None,
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                },
                target,
                control,
            )?
        };
        bindings.insert(published.column_id, Some(value));
    }
    Ok(bindings)
}

#[cfg(test)]
mod tests;
