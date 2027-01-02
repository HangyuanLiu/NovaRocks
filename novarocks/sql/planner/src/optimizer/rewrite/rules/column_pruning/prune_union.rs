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

//! PruneUnionColumns — Phase 2 rule for Union nodes.
//!
//! Filters `UnionOp.output_columns` to only those whose `column_id`
//! is in `required_output_columns`. Keeps at least one column to preserve
//! a valid output schema (Gap 4).
//!
//! The set-op node's `output_columns` and `child_output_columns` metadata must
//! be pruned by the same output positions. Branch inputs are NOT modified here
//! — the Phase-1 tagging pass has already tagged each branch with the
//! position-restricted required set, and the branches' own prune rules handle
//! their pruning independently.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

#[cfg(test)]
use arrow::datatypes::DataType;

use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::column_pruning::keep_at_least_one;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_ordered_opt;

pub(crate) struct PruneUnionColumns;

impl LogicalRewriteRule for PruneUnionColumns {
    fn name(&self) -> &'static str {
        "PruneUnionColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Union,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        _ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalUnion(mut node) = op else {
            unreachable!()
        };

        if !node.all {
            return Ok(RewriteResult::Unchanged);
        }

        // None means Phase 1 hasn't tagged this node — no-op.
        let Some(needed) = required_output_columns.clone() else {
            return Ok(RewriteResult::Unchanged);
        };

        let original_len = node.output_columns.len();

        // Determine which ids to keep.
        let filtered: HashSet<ColumnId> = node
            .output_columns
            .iter()
            .map(|c| c.column_id)
            .filter(|id| needed.contains(id))
            .collect();

        // Ensure at least one column survives.
        let fallback = node
            .output_columns
            .first()
            .map(|c| c.column_id)
            .unwrap_or(ColumnId::UNSET);
        let keep_ids = keep_at_least_one(filtered, fallback);

        let keep_positions: Vec<usize> = node
            .output_columns
            .iter()
            .enumerate()
            .filter_map(|(idx, column)| keep_ids.contains(&column.column_id).then_some(idx))
            .collect();

        let new_output_columns: Vec<_> = keep_positions
            .iter()
            .map(|idx| node.output_columns[*idx].clone())
            .collect();

        // Branch projections may already have removed unneeded columns.
        // Select original positions once, then synchronize renamed symbols
        // with the branch at its actual width.
        let mut new_child_output_columns = Vec::new();
        for (child, existing) in children.iter().zip(&node.child_output_columns) {
            let ids = collect_output_ids_ordered_opt(child);
            let mut retained = Vec::with_capacity(keep_positions.len());
            for (ordinal, &position) in keep_positions.iter().enumerate() {
                let mut column = existing
                    .get(position)
                    .ok_or("Missing UNION input column")?
                    .clone();
                if ids.len() == existing.len() {
                    column.column_id = ids[position];
                } else if ids.len() == keep_positions.len() {
                    column.column_id = ids[ordinal];
                }
                retained.push(column);
            }
            new_child_output_columns.push(retained);
        }
        let output_changed = new_output_columns.len() != original_len;
        let child_output_changed = !node.child_output_columns.is_empty()
            && !nested_output_column_ids_eq(&node.child_output_columns, &new_child_output_columns);

        if !output_changed && !child_output_changed {
            return Ok(RewriteResult::Unchanged);
        }

        if !node.child_output_columns.is_empty() {
            node.child_output_columns = new_child_output_columns;
        }
        node.output_columns = new_output_columns;
        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalUnion(node),
            children,
            required_output_columns,
        }))
    }
}

fn nested_output_column_ids_eq(left: &[Vec<OutputColumn>], right: &[Vec<OutputColumn>]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right.iter()).all(|(left, right)| {
            left.iter()
                .map(|column| column.column_id)
                .eq(right.iter().map(|column| column.column_id))
        })
}

#[cfg(test)]
mod tests;
