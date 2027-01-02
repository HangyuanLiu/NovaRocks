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

//! What the rows of an unmemoized subtree already satisfy.
//!
//! Only filters that remove rows count. A scan's `predicates` are such
//! filters; constraints the connector merely uses to skip files are not part
//! of the plan and prove nothing about the surviving rows.

use std::collections::{HashMap, HashSet};

use crate::column_id::ColumnId;
use crate::common::{JoinKind, OutputColumn};
use crate::compiler::SqlCompileError;
use crate::optimizer::logical_props::collect_strict_column_equalities;
use crate::optimizer::operator::{AggStage, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::property::{ColumnIdSet, EquivalenceClasses};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use novarocks_scalar_types::{OperatorFunction, PureCompileControl};

use super::super::subquery::rewrite_scalar_children;
use super::super::utils::collect_output_ids_opt;
use super::deriver::{column_id_of, extract_column_literal_constraint, varchar_source};
use super::predicate_group::same_elidable_predicate;
use super::push_through_project::{project_bindings, remap_scalar};
use super::push_to_aggregate::{common_group_columns, group_bindings};
use super::push_to_set_operation::branch_bindings;
use super::push_to_window::uses_partition_keys;

/// Whether every row produced by `subtree` already satisfies `predicate`.
///
/// Column equalities are compared up to operand order and transitivity, and
/// comparisons with literals up to operand order and literal storage. `false`
/// only means that no such filter was found. The arena is mutable because a
/// predicate is renamed when the search passes a projection.
pub(crate) fn subtree_guarantees_predicate(
    arena: &mut ScalarArena,
    subtree: &OptExpr,
    predicate: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    if !arena.effects(predicate).can_share() {
        return Ok(false);
    }
    let mut equalities = None;
    for term in row_terms(arena, predicate) {
        if let [(left, right)] = collect_strict_column_equalities(arena, term).as_slice()
            && equalities
                .get_or_insert_with(|| guaranteed_column_equalities(arena, subtree))
                .class_containing(*left)
                .is_some_and(|class| class.contains(*right))
        {
            continue;
        }
        if !subtree_filters_by(arena, subtree, term, control)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Output columns that ordinary equality has proved equal on every row.
pub(crate) fn guaranteed_column_equalities(
    arena: &ScalarArena,
    subtree: &OptExpr,
) -> EquivalenceClasses {
    let mut classes = EquivalenceClasses::default();
    match &subtree.op {
        Operator::LogicalScan(scan) => {
            for &predicate in &scan.predicates {
                merge_equalities(arena, predicate, &mut classes);
            }
        }
        Operator::LogicalFilter(filter) => {
            classes = guaranteed_column_equalities(arena, subtree.unary_input());
            merge_equalities(arena, filter.predicate, &mut classes);
        }
        Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalWindow(_)
        | Operator::LogicalTableFunction(_) => {
            classes = guaranteed_column_equalities(arena, subtree.unary_input());
        }
        Operator::LogicalProject(project) => {
            let input = subtree.unary_input();
            classes =
                rename_equalities(arena, input, project_bindings(arena, &project.items, input));
        }
        Operator::LogicalAggregate(aggregate) if aggregate.stage == AggStage::Single => {
            let input = subtree.unary_input();
            classes = rename_equalities(arena, input, group_bindings(arena, aggregate, input));
        }
        Operator::LogicalRepeat(repeat) => {
            classes = guaranteed_column_equalities(arena, subtree.unary_input());
            classes.retain_subset_of(&ColumnIdSet::from_columns(common_group_columns(repeat)));
        }
        Operator::LogicalJoin(join) => {
            for child in row_preserving_inputs(join.join_type, subtree) {
                classes.extend_from(&guaranteed_column_equalities(arena, child));
            }
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
                && let Some(condition) = join.condition
            {
                merge_equalities(arena, condition, &mut classes);
            }
        }
        _ => {}
    }
    classes
}

fn rename_equalities(
    arena: &ScalarArena,
    input: &OptExpr,
    bindings: HashMap<ColumnId, Option<ScalarId>>,
) -> EquivalenceClasses {
    let below = guaranteed_column_equalities(arena, input);
    let mut outputs: Vec<_> = bindings
        .into_iter()
        .filter_map(|(output, source)| Some((output, scalar_expr::column_id(arena, source?)?)))
        .collect();
    outputs.sort_unstable();
    let mut classes = EquivalenceClasses::default();
    for class in below.classes() {
        let mut members = outputs
            .iter()
            .filter(|(_, source)| class.contains(*source))
            .map(|(output, _)| *output);
        if let Some(first) = members.next() {
            members.for_each(|other| classes.merge_pair(first, other));
        }
    }
    classes
}

fn merge_equalities(arena: &ScalarArena, predicate: ScalarId, classes: &mut EquivalenceClasses) {
    for (left, right) in collect_strict_column_equalities(arena, predicate) {
        classes.merge_pair(left, right);
    }
}

/// Inputs whose own filters still hold on the rows, and for the columns,
/// that this join passes on. A NULL-extended or existence-only side is not one.
fn row_preserving_inputs(join_type: JoinKind, join: &OptExpr) -> Vec<&OptExpr> {
    match join_type {
        JoinKind::Inner | JoinKind::Cross => vec![join.left(), join.right()],
        JoinKind::LeftOuter
        | JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftMark { .. } => vec![join.left()],
        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => vec![join.right()],
        JoinKind::FullOuter => Vec::new(),
    }
}

#[recursive::recursive]
fn subtree_filters_by(
    arena: &mut ScalarArena,
    subtree: &OptExpr,
    term: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    match &subtree.op {
        Operator::LogicalScan(scan) => {
            for &predicate in &scan.predicates {
                if filter_includes(arena, predicate, term) {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Operator::LogicalFilter(filter) => Ok(filter_includes(arena, filter.predicate, term)
            || subtree_filters_by(arena, subtree.unary_input(), term, control)?),
        Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalTableFunction(_) => {
            subtree_filters_by(arena, subtree.unary_input(), term, control)
        }
        Operator::LogicalWindow(window) => Ok(uses_partition_keys(arena, window, term)
            && super::key_allows(arena, term)
            && subtree_filters_by(arena, subtree.unary_input(), term, control)?),
        Operator::LogicalRepeat(repeat) => {
            let common = common_group_columns(repeat);
            Ok(
                scalar_expr::all_column_refs_match(arena, term, |id, _| common.contains(&id))
                    && subtree_filters_by(arena, subtree.unary_input(), term, control)?,
            )
        }
        Operator::LogicalUnion(_) | Operator::LogicalIntersect(_) | Operator::LogicalExcept(_) => {
            SetInputs::new(subtree).guarantees(arena, term, control)
        }
        Operator::LogicalProject(project) => {
            let input = subtree.unary_input();
            let bindings = project_bindings(arena, &project.items, input);
            match remap_scalar(arena, term, &bindings, control)? {
                Some(renamed) => subtree_filters_by(arena, input, renamed, control),
                None => Ok(false),
            }
        }
        Operator::LogicalAggregate(aggregate) if aggregate.stage == AggStage::Single => {
            let input = subtree.unary_input();
            let keys = group_bindings(arena, aggregate, input);
            if keys.is_empty() || !super::key_allows(arena, term) {
                return Ok(false);
            }
            let Some(mapped) = remap_scalar(arena, term, &keys, control)? else {
                return Ok(false);
            };
            subtree_filters_by(arena, input, mapped, control)
        }
        Operator::LogicalJoin(join) => {
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
                && let Some(condition) = join.condition
                && filter_includes(arena, condition, term)
            {
                return Ok(true);
            }
            for child in row_preserving_inputs(join.join_type, subtree) {
                if subtree_filters_by(arena, child, term, control)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}

/// Filters available to a parent join, expressed in this node's output
/// symbols. Unlike movement, using a premise requires a total, shareable term.
#[recursive::recursive]
pub(crate) fn guaranteed_predicates(
    arena: &mut ScalarArena,
    tree: &OptExpr,
    control: &dyn PureCompileControl,
) -> Result<Vec<ScalarId>, SqlCompileError> {
    let mut facts = Vec::new();
    match &tree.op {
        Operator::LogicalScan(scan) => {
            for &predicate in &scan.predicates {
                facts.extend(scalar_expr::conjuncts(arena, predicate));
            }
        }
        Operator::LogicalFilter(filter) => {
            facts.extend(scalar_expr::conjuncts(arena, filter.predicate));
            facts.extend(guaranteed_predicates(arena, tree.unary_input(), control)?);
        }
        Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalTableFunction(_) => {
            return guaranteed_predicates(arena, tree.unary_input(), control);
        }
        Operator::LogicalWindow(window) => {
            facts = guaranteed_predicates(arena, tree.unary_input(), control)?;
            facts.retain(|&term| {
                uses_partition_keys(arena, window, term) && super::key_allows(arena, term)
            });
        }
        Operator::LogicalRepeat(repeat) => {
            let common = common_group_columns(repeat);
            facts = guaranteed_predicates(arena, tree.unary_input(), control)?;
            facts.retain(|&term| {
                scalar_expr::all_column_refs_match(arena, term, |id, _| common.contains(&id))
            });
        }
        Operator::LogicalJoin(join) => {
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
                && let Some(condition) = join.condition
            {
                facts.extend(scalar_expr::conjuncts(arena, condition));
            }
            for input in row_preserving_inputs(join.join_type, tree) {
                facts.extend(guaranteed_predicates(arena, input, control)?);
            }
        }
        Operator::LogicalProject(project) => {
            let input = tree.unary_input();
            let below = guaranteed_predicates(arena, input, control)?;
            if !below.is_empty() {
                let bindings = project_bindings(arena, &project.items, input);
                let outputs = super::super::utils::opt_output_columns(tree, arena)?;
                facts = output_predicates(arena, below, &outputs, &bindings, control)?;
            }
        }
        Operator::LogicalAggregate(agg) if agg.stage == AggStage::Single => {
            let input = tree.unary_input();
            let bindings = group_bindings(arena, agg, input);
            if !bindings.is_empty() {
                let below = guaranteed_predicates(arena, input, control)?;
                facts = output_predicates(arena, below, &agg.output_columns, &bindings, control)?;
                facts.retain(|&term| super::key_allows(arena, term));
            }
        }
        Operator::LogicalUnion(_) | Operator::LogicalIntersect(_) | Operator::LogicalExcept(_) => {
            let set = SetInputs::new(tree);
            // Collect shareable premises separately in each branch. A
            // fallible implementation may suffice to avoid re-installing
            // an identical filter, but cannot seed a join inference.
            for (index, (child, columns)) in set.inputs().enumerate() {
                let below = guaranteed_predicates(arena, child, control)?;
                let sources: HashSet<_> = below
                    .iter()
                    .flat_map(|&term| scalar_expr::collect_column_ids(arena, term))
                    .collect();
                let refs = set
                    .output
                    .iter()
                    .zip(columns)
                    .filter_map(|(output, source)| {
                        sources
                            .contains(&source.column_id)
                            .then_some(output.column_id)
                    })
                    .collect();
                let bindings = branch_bindings(arena, set.output, columns, &refs, control)?;
                let branch = output_predicates(arena, below, set.output, &bindings, control)?;
                if index == 0 || matches!(tree.op, Operator::LogicalIntersect(_)) {
                    facts.extend(branch.into_iter().filter(|&term| set.allows(arena, term)));
                } else {
                    facts.retain(|&term| {
                        branch
                            .iter()
                            .any(|&other| filter_includes(arena, other, term))
                    });
                }
                if matches!(tree.op, Operator::LogicalExcept(_))
                    || (matches!(tree.op, Operator::LogicalUnion(_)) && facts.is_empty())
                {
                    break;
                }
            }
        }
        _ => {}
    }
    if !facts.is_empty() {
        let outputs = collect_output_ids_opt(tree);
        let mut seen = HashSet::new();
        facts.retain(|&term| {
            arena.effects(term).can_share()
                && scalar_expr::all_column_refs_match(arena, term, |id, _| outputs.contains(&id))
                && seen.insert(term)
        });
    }
    Ok(facts)
}

/// A branch fact is about an output value only if it refers to the
/// expression that produced that value, including any set-operation cast.
fn output_predicates(
    arena: &mut ScalarArena,
    below: Vec<ScalarId>,
    output: &[OutputColumn],
    bindings: &HashMap<ColumnId, Option<ScalarId>>,
    control: &dyn PureCompileControl,
) -> Result<Vec<ScalarId>, SqlCompileError> {
    if below.is_empty() {
        return Ok(below);
    }
    let mut names: HashMap<OutputExpression, Vec<&OutputColumn>> = HashMap::new();
    for column in output {
        if let Some(&Some(source)) = bindings.get(&column.column_id)
            && !matches!(
                arena.node(source),
                ScalarNode::Constant(_) | ScalarNode::Literal(_)
            )
        {
            names
                .entry(output_expression(arena, source))
                .or_default()
                .push(column);
        }
    }
    let mut out = Vec::new();
    for term in below {
        // A key may have several output aliases. Cover every alias
        // without enumerating their Cartesian product for multi-key terms.
        let mut rename = OutputNames {
            names: &names,
            alias: 0,
            count: 1,
            visible: true,
        };
        while rename.alias < rename.count {
            // Keep the predicate itself even if a projection also
            // publishes its boolean result (e.g. k, k IS NOT NULL).
            let renamed = if matches!(arena.node(term), ScalarNode::ColumnRef(_)) {
                rename.apply(arena, term, control)?
            } else {
                rewrite_scalar_children(
                    arena,
                    term,
                    &mut |arena, child| rename.apply(arena, child, control),
                    control,
                )?
            };
            if !rename.visible {
                break;
            }
            out.push(renamed);
            rename.alias += 1;
        }
    }
    Ok(out)
}

// The comparison and the set operation can select different cast modes
// for a lossless VARCHAR widening. Match its source and complete result.
#[derive(PartialEq, Eq, Hash)]
enum OutputExpression {
    Exact(ScalarId),
    Varchar(ScalarId, novarocks_scalar_types::FunctionValueType),
}

fn output_expression(arena: &ScalarArena, root: ScalarId) -> OutputExpression {
    match varchar_source(arena, root) {
        Some(source) => OutputExpression::Varchar(source, arena.value_type(root).clone()),
        None => OutputExpression::Exact(root),
    }
}

struct OutputNames<'a> {
    names: &'a HashMap<OutputExpression, Vec<&'a OutputColumn>>,
    alias: usize,
    count: usize,
    visible: bool,
}

impl OutputNames<'_> {
    #[recursive::recursive]
    fn apply(
        &mut self,
        arena: &mut ScalarArena,
        expr: ScalarId,
        control: &dyn PureCompileControl,
    ) -> Result<ScalarId, SqlCompileError> {
        if let Some(columns) = self.names.get(&output_expression(arena, expr)) {
            self.count = self.count.max(columns.len());
            let column = columns.get(self.alias).unwrap_or(&columns[0]);
            return arena.intern_observed(
                ScalarNode::ColumnRef(column.column_id),
                column.value_type.clone(),
                control,
            );
        }
        if matches!(arena.node(expr), ScalarNode::ColumnRef(_)) {
            self.visible = false;
            return Ok(expr);
        }
        rewrite_scalar_children(
            arena,
            expr,
            &mut |arena, child| self.apply(arena, child, control),
            control,
        )
    }
}

struct SetInputs<'a> {
    tree: &'a OptExpr,
    output: &'a [OutputColumn],
    branches: &'a [Vec<OutputColumn>],
}

impl<'a> SetInputs<'a> {
    fn new(tree: &'a OptExpr) -> Self {
        let (output, branches) = match &tree.op {
            Operator::LogicalUnion(op) => (&op.output_columns, &op.child_output_columns),
            Operator::LogicalIntersect(op) => (&op.output_columns, &op.child_output_columns),
            Operator::LogicalExcept(op) => (&op.output_columns, &op.child_output_columns),
            _ => unreachable!("set operation"),
        };
        Self {
            tree,
            output,
            branches,
        }
    }

    fn inputs(&self) -> impl Iterator<Item = (&OptExpr, &[OutputColumn])> {
        self.tree
            .children
            .iter()
            .zip(self.branches.iter().map(Vec::as_slice))
    }

    fn allows(&self, arena: &ScalarArena, term: ScalarId) -> bool {
        matches!(&self.tree.op, Operator::LogicalUnion(op) if op.all)
            || super::key_allows(arena, term)
    }

    fn guarantees(
        &self,
        arena: &mut ScalarArena,
        term: ScalarId,
        control: &dyn PureCompileControl,
    ) -> Result<bool, SqlCompileError> {
        if self.branches.is_empty() || self.branches.len() != self.tree.children.len() {
            return Ok(false);
        }
        if !self.allows(arena, term) {
            return Ok(false);
        }
        let refs = scalar_expr::collect_column_ids(arena, term);
        let every = matches!(self.tree.op, Operator::LogicalUnion(_));
        for (child, columns) in self.inputs() {
            let bindings = branch_bindings(arena, self.output, columns, &refs, control)?;
            let holds = match remap_scalar(arena, term, &bindings, control)? {
                Some(mapped) => subtree_filters_by(arena, child, mapped, control)?,
                None => false,
            };
            // A difference is a subset of its left input. An intersection
            // is a subset of each input up to grouping-key equivalence.
            if matches!(self.tree.op, Operator::LogicalExcept(_)) || holds != every {
                return Ok(holds);
            }
        }
        Ok(every)
    }
}

/// Independent terms of a filter. An inclusive range counts as its two bounds,
/// so it is recognized however its bounds were combined.
fn row_terms(arena: &ScalarArena, predicate: ScalarId) -> Vec<ScalarId> {
    let mut conjuncts = Vec::new();
    scalar_expr::split_conjuncts(arena, predicate, &mut conjuncts);
    let mut terms = Vec::with_capacity(conjuncts.len());
    for conjunct in conjuncts {
        match arena.node(conjunct) {
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::ExpandedConjunction,
                left,
                right,
            } => terms.extend([*left, *right]),
            _ => terms.push(conjunct),
        }
    }
    terms
}

fn filter_includes(arena: &ScalarArena, filter: ScalarId, term: ScalarId) -> bool {
    row_terms(arena, filter).into_iter().any(|existing| {
        // An output term is shareable before translation. Its exact
        // implementation below a projection may include a fallible CAST.
        (existing == term && super::can_pass(arena.effects(term)))
            || same_elidable_predicate(arena, existing, term)
            || is_swapped_comparison(arena, existing, term)
            || same_literal_constraint(arena, existing, term)
    })
}

fn is_swapped_comparison(arena: &ScalarArena, existing: ScalarId, term: ScalarId) -> bool {
    use crate::common::binary_operator::scalar_operands;
    let (Some((first, [a, b])), Some((second, [c, d]))) = (
        scalar_operands(arena, existing),
        scalar_operands(arena, term),
    ) else {
        return false;
    };
    first == second
        && matches!(first, OperatorFunction::Equal | OperatorFunction::Identical)
        && a == d
        && b == c
        && arena.effects(existing).can_share()
        && arena.effects(term).can_share()
}

/// The arena interns equal literals once, so their identities can be compared.
fn same_literal_constraint(arena: &ScalarArena, existing: ScalarId, term: ScalarId) -> bool {
    let (Some(existing), Some(term)) = (
        extract_column_literal_constraint(arena, existing),
        extract_column_literal_constraint(arena, term),
    ) else {
        return false;
    };
    // The operand is the column itself or a lossless widening of it, so its
    // column and its type together fix the compared value.
    column_id_of(arena, existing.column) == column_id_of(arena, term.column)
        && arena.value_type(existing.column) == arena.value_type(term.column)
        && existing.kind == term.kind
}

#[cfg(test)]
mod tests;
