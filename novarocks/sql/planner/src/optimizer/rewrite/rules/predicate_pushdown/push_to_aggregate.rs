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

//! Filter whole nonempty groups by their original grouping expressions.
//! For grouping sets the predicate must also survive every Repeat copy.

use std::collections::{HashMap, HashSet};

use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{AggStage, LogicalAggregateOp, Operator, RepeatOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr;

use super::push_through_project::{inline_predicate, project_bindings};

pub(crate) struct PushDownPredicateAggregate;

impl LogicalRewriteRule for PushDownPredicateAggregate {
    fn name(&self) -> &'static str {
        "PushDownPredicateAggregate"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Aggregate,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        matches!(&expr.unary_input().op, Operator::LogicalAggregate(agg)
            if agg.stage == AggStage::Single && !agg.group_by.is_empty() && agg.output_layout.empty_groups.is_empty())
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        if !self.matches(&expr, ctx) {
            return Ok(RewriteResult::Unchanged);
        }
        let Operator::LogicalFilter(filter) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let mut aggregate = expr.children.remove(0);
        let Operator::LogicalAggregate(agg) = &aggregate.op else {
            unreachable!()
        };
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let control = ctx.control_view();
        let effects = ScalarEffectQuery {
            functions: None,
            control: &control,
        };
        for call in &agg.aggregates {
            if let Some(filter) = call.source.filter()
                && effects.typed(filter)?.has_internal_assertion
            {
                return Ok(RewriteResult::Unchanged);
            }
            if call
                .source
                .arguments()
                .iter()
                .chain(call.source.order_by().iter().map(|key| &key.expr))
                .any(|&id| arena.effects(id).has_internal_assertion)
            {
                return Ok(RewriteResult::Unchanged);
            }
        }

        let mut input = aggregate.unary_input();
        let mut mappings = vec![group_bindings(&arena, agg, input)];
        let repeat = grouping_sets(input);
        // A raw aggregate may materialize its keys between Aggregate and
        // Repeat. Follow these projections without removing any of them.
        let mut depth = 0;
        if let Some((_, above)) = repeat {
            for _ in 0..above {
                if let Operator::LogicalProject(project) = &input.op {
                    mappings.push(project_bindings(
                        &arena,
                        &project.items,
                        input.unary_input(),
                    ));
                }
                input = input.unary_input();
            }
            depth = above + 1;
        }
        let common = repeat.map(|(sets, _)| common_group_columns(sets));

        let mut pushed = Vec::new();
        let mut remaining = Vec::new();
        'terms: for term in scalar_expr::conjuncts(&arena, filter.predicate) {
            if !super::can_pass(arena.effects(term)) || !super::key_allows(&arena, term) {
                remaining.push(term);
                continue;
            }
            let mut rewritten = term;
            for mapping in &mappings {
                let Some(input) = inline_predicate(&mut arena, rewritten, mapping, ctx)? else {
                    remaining.push(term);
                    continue 'terms;
                };
                rewritten = input;
            }
            if super::can_pass(arena.effects(rewritten))
                && common.as_ref().is_none_or(|keys| {
                    scalar_expr::all_column_refs_match(&arena, rewritten, |id, _| {
                        keys.contains(&id)
                    })
                })
            {
                pushed.push(rewritten);
            } else {
                remaining.push(term);
            }
        }
        if pushed.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        let mut parent = &mut aggregate;
        for _ in 0..depth {
            parent = &mut parent.children[0];
        }
        let child = parent.children.remove(0);
        parent.children.push(wrap_remaining_filter_opt_scalar(
            child, pushed, &mut arena, &control,
        )?);
        Ok(RewriteResult::Changed(wrap_remaining_filter_opt_scalar(
            aggregate, remaining, &mut arena, &control,
        )?))
    }
}

/// A grouping expression may have a different symbol from the published key.
/// The layout preserves this association by position even after pruning.
pub(super) fn group_bindings(
    arena: &ScalarArena,
    aggregate: &LogicalAggregateOp,
    input: &OptExpr,
) -> HashMap<ColumnId, Option<ScalarId>> {
    if !aggregate.output_layout.empty_groups.is_empty() {
        return HashMap::new();
    }
    let input_ids = collect_output_ids_opt(input);
    aggregate
        .group_by
        .iter()
        .zip(&aggregate.output_layout.group_key_columns)
        .filter(|&(&key, _)| {
            super::can_pass(arena.effects(key))
                && scalar_expr::all_column_refs_match(arena, key, |id, _| input_ids.contains(&id))
        })
        .map(|(&key, output)| (output.column_id, Some(key)))
        .collect()
}

/// Only these materialized keys retain the same value on every copy.
/// GROUPING() results and columns padded with NULL cannot be used here.
pub(super) fn common_group_columns(repeat: &RepeatOp) -> HashSet<ColumnId> {
    let mut sets = repeat.repeat_column_ref_ids.iter();
    let mut common: HashSet<_> = sets.next().into_iter().flatten().copied().collect();
    for set in sets {
        common.retain(|id| set.contains(id));
    }
    common
}

/// A raw-input projection or a filter may separate Repeat from Aggregate.
fn grouping_sets(mut input: &OptExpr) -> Option<(&RepeatOp, usize)> {
    let mut depth = 0;
    while matches!(
        input.op,
        Operator::LogicalFilter(_) | Operator::LogicalProject(_)
    ) {
        input = input.children.first()?;
        depth += 1;
    }
    match &input.op {
        Operator::LogicalRepeat(repeat) => Some((repeat, depth)),
        _ => None,
    }
}

pub(in crate::optimizer::rewrite::rules) fn aggregate_child_is_repeat(expr: &OptExpr) -> bool {
    grouping_sets(expr).is_some()
}

#[cfg(test)]
mod tests;
