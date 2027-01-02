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

//! Inline deterministic projection items one conjunct at a time.
//! A computed item must have one use, including a shared BETWEEN probe.

use crate::compiler::SqlCompileError;
use std::collections::HashMap;

use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode, SortKey};
use crate::optimizer::scalar_expr;

pub(crate) struct PushDownPredicateProject;

impl LogicalRewriteRule for PushDownPredicateProject {
    fn name(&self) -> &'static str {
        "PushDownPredicateProject"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Project,
                children: vec![Pattern::MultiLeaf],
            }],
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
            required_output_columns: _,
        } = expr;
        let Operator::LogicalFilter(filter) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let project_expr = children.remove(0);
        let OptExpr {
            op: project_op,
            children: mut project_children,
            required_output_columns,
        } = project_expr;
        let Operator::LogicalProject(proj) = project_op else {
            return Ok(RewriteResult::Unchanged);
        };
        if project_children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let project_input = project_children.remove(0);

        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();
        // A rank bound cannot bypass a projection that must still see
        // all rows. Independent partition predicates can cross it.
        let protected_window = match &project_input.op {
            Operator::LogicalWindow(window)
                if !super::super::ranking_window_predicate_pushdown::permits_rank_limit(
                    &proj,
                    &arena,
                    window.unordered_row_number(&arena),
                ) =>
            {
                Some(window)
            }
            _ => None,
        };
        // A derived table renames UNION ALL outputs with a column-only
        // projection. This does not change occurrences or evaluate values.
        let forwards_union_all = matches!(&project_input.op, Operator::LogicalUnion(set) if set.all)
            && proj
                .items
                .iter()
                .all(|item| scalar_expr::column_id(&arena, item.expr).is_some());
        let movable = |effects: crate::analysis::scalar_effects::ScalarEffects| {
            super::can_pass(effects) || (forwards_union_all && !effects.has_internal_assertion)
        };
        let bindings = project_bindings(&arena, &proj.items, &project_input);
        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(&arena, filter.predicate, &mut conjuncts);
        let mut pushable = Vec::new();
        let mut remaining = Vec::new();

        for conjunct in conjuncts {
            if movable(arena.effects(conjunct))
                && let Some(rewritten) = inline_predicate(&mut arena, conjunct, &bindings, ctx)?
                && movable(arena.effects(rewritten))
                && protected_window.is_none_or(|window| {
                    scalar_expr::all_column_refs_match(&arena, rewritten, |id, _| {
                        !window
                            .window_exprs
                            .iter()
                            .any(|call| call.output_column_id == id)
                    })
                })
            {
                pushable.push(rewritten);
            } else {
                remaining.push(conjunct);
            }
        }

        if pushable.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let Some(pushed_id) =
            scalar_expr::combine_conjuncts(&mut arena, pushable, &ctx.control_view())?
        else {
            return Ok(RewriteResult::Unchanged);
        };
        let new_child = OptExpr::new(
            Operator::LogicalFilter(FilterOp {
                predicate: pushed_id,
            }),
            vec![project_input],
        );
        let new_project = OptExpr {
            op: Operator::LogicalProject(ProjectOp {
                items: proj.items,
                output_qualifier: proj.output_qualifier,
            }),
            children: vec![new_child],
            required_output_columns,
        };
        let result = wrap_remaining_filter_opt_scalar(
            new_project,
            remaining,
            &mut arena,
            &ctx.control_view(),
        )?;
        Ok(RewriteResult::Changed(result))
    }
}

// A rejected candidate short-circuits separately from a typed control failure.
macro_rules! candidate_or_none {
    ($candidate:expr) => {
        match $candidate {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

pub(super) fn project_bindings(
    arena: &ScalarArena,
    project_items: &[ScalarProjectItem],
    input: &OptExpr,
) -> HashMap<ColumnId, Option<ScalarId>> {
    let input_ids = collect_output_ids_opt(input);
    // A correlated scalar subquery publishes any_value and its count check as
    // siblings. The value looks like a bare column but is not yet usable.
    let checked_outer = if project_items
        .iter()
        .any(|item| arena.effects(item.expr).has_internal_assertion)
    {
        // COUNT restoration may introduce a projection between the
        // assertion and the left join. Only unmodified outer symbols can
        // pass the assertion. A predicate on any_value must wait for it.
        let mut source = input;
        let mut forwarded = input_ids.clone();
        while let Operator::LogicalProject(project) = &source.op {
            forwarded.retain(|id| {
                project.items.iter().any(|item| {
                    item.output_column_id == *id
                        && scalar_expr::column_id(arena, item.expr) == Some(*id)
                })
            });
            source = source.unary_input();
        }
        let outer = match &source.op {
            Operator::LogicalJoin(join) if join.join_type == crate::common::JoinKind::LeftOuter => {
                collect_output_ids_opt(source.left())
            }
            Operator::LogicalAggregate(group) => group
                .group_by
                .iter()
                .filter_map(|root| scalar_expr::column_id(arena, *root))
                .collect(),
            _ => return HashMap::new(),
        };
        forwarded.retain(|id| outer.contains(id));
        Some(forwarded)
    } else {
        None
    };
    // A FULL JOIN cannot accept filters from above. Keep computed
    // outputs (including its USING columns) materialized once here.
    // Design: ADR-0390 (docs/adr/ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)
    let full_join = matches!(&input.op, Operator::LogicalJoin(join) if join.join_type == crate::common::JoinKind::FullOuter);
    let mut bindings = HashMap::new();
    for item in project_items {
        if item.output_column_id == ColumnId::UNSET {
            continue;
        }
        let input = match arena.node(item.expr) {
            ScalarNode::ColumnRef(input_id)
                if *input_id != ColumnId::UNSET
                    && input_ids.contains(input_id)
                    && checked_outer.as_ref().is_none_or(|outer| {
                        item.output_column_id == *input_id && outer.contains(input_id)
                    }) =>
            {
                Some(item.expr)
            }
            _ if !full_join
                && checked_outer.is_none()
                && super::can_pass(arena.effects(item.expr))
                && scalar_expr::all_column_refs_match(arena, item.expr, |id, _| {
                    input_ids.contains(&id)
                }) =>
            {
                Some(item.expr)
            }
            _ => None,
        };
        bindings
            .entry(item.output_column_id)
            .and_modify(|binding| *binding = None)
            .or_insert(input);
    }
    bindings
}

pub(super) fn inline_predicate(
    arena: &mut ScalarArena,
    term: ScalarId,
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    ctx: &RewriteContext,
) -> Result<Option<ScalarId>, SqlCompileError> {
    let mut uses = HashMap::new();
    if !scalar_expr::all_column_refs_match(arena, term, |id, _| {
        let Some(&Some(input)) = bindings.get(&id) else {
            return false;
        };
        if !matches!(
            arena.node(input),
            ScalarNode::ColumnRef(_) | ScalarNode::Literal(_) | ScalarNode::Constant(_)
        ) {
            *uses.entry(id).or_insert(0usize) += 1;
        }
        true
    }) {
        return Ok(None);
    }
    let mut repeated = uses.into_iter().filter(|(_, count)| *count > 1);
    let Some((id, count)) = repeated.next() else {
        return remap_scalar(arena, term, bindings, &ctx.control_view());
    };
    // The analyzer expands a bare BETWEEN probe to two references.
    // Restore its single evaluation when it becomes a computed expression.
    if count != 2
        || repeated.next().is_some()
        || crate::common::binary_operator::scalar_inclusive_range(arena, term)
            .and_then(|(probe, _, _)| scalar_expr::column_id(arena, probe))
            != Some(id)
    {
        return Ok(None);
    }
    let initializer = bindings[&id].expect("checked reference");
    let factory = ctx.column_ref_factory().ok_or_else(|| {
        SqlCompileError::InvalidRequest(
            "BETWEEN substitution requires the query column factory".into(),
        )
    })?;
    let binding = factory
        .borrow_mut()
        .create_local_binding()
        .ok_or(SqlCompileError::ResourceExhausted)?;
    let control = ctx.control_view();
    let local = arena.intern_observed(
        ScalarNode::LocalValue(binding),
        arena.value_type(initializer).clone(),
        &control,
    )?;
    let mut inputs = bindings.clone();
    inputs.insert(id, Some(local));
    let body = candidate_or_none!(remap_scalar(arena, term, &inputs, &control)?);
    Ok(Some(arena.intern_observed(
        ScalarNode::Let {
            binding,
            initializer,
            body,
        },
        arena.value_type(body).clone(),
        &control,
    )?))
}

#[recursive::recursive]
pub(super) fn remap_scalar(
    arena: &mut ScalarArena,
    expr: ScalarId,
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, SqlCompileError> {
    let node = arena.node(expr).clone();
    let value_type = arena.value_type(expr).clone();
    Ok(match node {
        ScalarNode::StaticMark => None,
        ScalarNode::LocalValue(_) => Some(expr),
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => {
            let initializer =
                candidate_or_none!(remap_scalar(arena, initializer, bindings, control)?);
            let body = candidate_or_none!(remap_scalar(arena, body, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::Let {
                    binding,
                    initializer,
                    body,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::ColumnRef(column_id) => {
            let input = candidate_or_none!(bindings.get(&column_id).copied().flatten());
            value_type
                .same_physical_binding_ignoring_root_nullability_observed(
                    arena.value_type(input),
                    || Ok::<(), SqlCompileError>(()),
                )?
                .then_some(input)
        }
        ScalarNode::LambdaParamRef { .. } | ScalarNode::Literal(_) | ScalarNode::Constant(_) => {
            Some(expr)
        }
        ScalarNode::BooleanConnective { op, left, right } => {
            let left = candidate_or_none!(remap_scalar(arena, left, bindings, control)?);
            let right = candidate_or_none!(remap_scalar(arena, right, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::BooleanConnective { op, left, right },
                value_type,
                control,
            )?)
        }
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => {
            let args = candidate_or_none!(remap_scalar_vec(arena, args, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::FunctionCall {
                    name,
                    args,
                    distinct,
                    binding,
                    volatility,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::LambdaFunction { params, body } => {
            let body = candidate_or_none!(remap_scalar(arena, body, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::LambdaFunction { params, body },
                value_type,
                control,
            )?)
        }
        ScalarNode::AggregateCall {
            occurrence,
            filter,
            name,
            args,
            distinct,
            order_by,
            resolved,
        } => {
            if filter.is_some() {
                return Ok(None);
            }
            let args = candidate_or_none!(remap_scalar_vec(arena, args, bindings, control)?);
            let order_by = candidate_or_none!(remap_sort_keys(arena, order_by, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::AggregateCall {
                    occurrence,
                    filter,
                    name,
                    args,
                    distinct,
                    order_by,
                    resolved,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => {
            let child = candidate_or_none!(remap_scalar(arena, child, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::Cast {
                    cast_mode,
                    child,
                    target,
                    decimal_overflow_policy,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::IsNull { child, negated } => {
            let child = candidate_or_none!(remap_scalar(arena, child, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::IsNull { child, negated },
                value_type,
                control,
            )?)
        }
        ScalarNode::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => {
            let operand =
                candidate_or_none!(remap_optional_scalar(arena, operand, bindings, control)?);
            let mut rewritten_pairs = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                let when = candidate_or_none!(remap_scalar(arena, when, bindings, control)?);
                let then = candidate_or_none!(remap_scalar(arena, then, bindings, control)?);
                rewritten_pairs.push((when, then));
            }
            let when_then = rewritten_pairs;
            let else_expr =
                candidate_or_none!(remap_optional_scalar(arena, else_expr, bindings, control)?);
            Some(arena.intern_observed(
                ScalarNode::Case {
                    ieee_float_equality,
                    operand,
                    when_then,
                    else_expr,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::Nested(child) => {
            let child = candidate_or_none!(remap_scalar(arena, child, bindings, control)?);
            Some(arena.intern_observed(ScalarNode::Nested(child), value_type, control)?)
        }
        ScalarNode::WindowCall {
            name,
            args,
            distinct,
            binding,
            function_order_by,
            aggregate_binding,
            partition_by,
            order_by,
            window_frame,
            ignore_nulls,
        } => {
            let args = candidate_or_none!(remap_scalar_vec(arena, args, bindings, control)?);
            let function_order_by = candidate_or_none!(remap_sort_keys(
                arena,
                function_order_by,
                bindings,
                control
            )?);
            let partition_by =
                candidate_or_none!(remap_scalar_vec(arena, partition_by, bindings, control)?);
            let order_by = candidate_or_none!(remap_sort_keys(arena, order_by, bindings, control)?);
            let mut window_frame = window_frame;
            for root in window_frame.iter_mut().flat_map(|f| f.inputs_mut()) {
                *root = candidate_or_none!(remap_scalar(arena, *root, bindings, control)?);
            }
            Some(arena.intern_observed(
                ScalarNode::WindowCall {
                    name,
                    args,
                    distinct,
                    binding,
                    function_order_by,
                    aggregate_binding,
                    partition_by,
                    order_by,
                    window_frame,
                    ignore_nulls,
                },
                value_type,
                control,
            )?)
        }
        ScalarNode::Lambda { params, body } => {
            let body = candidate_or_none!(remap_scalar(arena, body, bindings, control)?);
            Some(arena.intern_observed(ScalarNode::Lambda { params, body }, value_type, control)?)
        }
    })
}

fn remap_scalar_vec(
    arena: &mut ScalarArena,
    exprs: Vec<ScalarId>,
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<ScalarId>>, SqlCompileError> {
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let Some(expr) = remap_scalar(arena, expr, bindings, control)? else {
            return Ok(None);
        };
        out.push(expr);
    }
    Ok(Some(out))
}

fn remap_optional_scalar(
    arena: &mut ScalarArena,
    expr: Option<ScalarId>,
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Option<ScalarId>>, SqlCompileError> {
    Ok(match expr {
        Some(expr) => Some(Some(candidate_or_none!(remap_scalar(
            arena, expr, bindings, control
        )?))),
        None => Some(None),
    })
}

fn remap_sort_keys(
    arena: &mut ScalarArena,
    keys: Vec<SortKey>,
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<Vec<SortKey>>, SqlCompileError> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(expr) = remap_scalar(arena, key.expr, bindings, control)? else {
            return Ok(None);
        };
        out.push(SortKey {
            expr,
            asc: key.asc,
            nulls_first: key.nulls_first,
            display: key.display,
        });
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests;
