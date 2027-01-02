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

//! Interpret the selected output without changing the statistics used to
//! compare candidate plans. In particular, a filter can be useful to the
//! optimizer even when only some of its conjuncts are estimable.
use super::*;
use crate::optimizer::OptimizedOperatorNode;

pub(crate) fn display_statistics(
    tree: &OptimizedOperatorNode,
    control: &dyn PureCompileControl,
) -> Result<Statistics, SqlCompileError> {
    let arena = tree
        .execution_props
        .scalar_arena
        .as_deref()
        .ok_or_else(|| {
            SqlCompileError::Compilation("Missing scalar arena for statistics output".into())
        })?;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let output = selected_output(tree, arena, &mut work)?;
    work.finish()?;
    Ok(output)
}

#[recursive::recursive]
fn selected_output(
    tree: &OptimizedOperatorNode,
    arena: &ScalarArena,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    work.step()?;
    // Preserve the chosen estimates of joins, aggregates and other input
    // relations. Follow the actual projection, including repeated aliases.
    if let [child] = tree.children.as_slice() {
        match &tree.op {
            Operator::PhysicalProject(project) => {
                let input = selected_output(child, arena, work)?;
                let mut output = project_statistics(arena, input, &project.items);
                for item in &project.items {
                    work.step()?;
                    if let Some(facts) = filter::constant_facts(arena, item.expr, work)? {
                        let column = output
                            .column_statistics
                            .get_mut(&item.output_column_id)
                            .ok_or_else(|| {
                                SqlCompileError::Compilation(
                                    "Missing statistics for a projected output".into(),
                                )
                            })?;
                        column.grounded = facts;
                    }
                }
                return Ok(output);
            }
            Operator::PhysicalDistribution(_) => return selected_output(child, arena, work),
            Operator::PhysicalSort(sort) if sort.partition_limit.is_none() => {
                return selected_output(child, arena, work);
            }
            Operator::PhysicalLimit(limit) => {
                return Ok(window_statistics(
                    selected_output(child, arena, work)?,
                    limit.limit.filter(|_| !limit.with_ties),
                    limit.offset,
                ));
            }
            _ => {}
        }
    }
    let mut result = tree.stats.clone();
    if matches!(tree.op, Operator::PhysicalScan(_))
        && result.filter.is_none()
        && result.grounded_rows.value().is_some()
    {
        // TableScanStatsRule can estimate a missing null fraction from the
        // reported row count and NDV. Use that estimate only on this copy of
        // the selected scan. Filter and join costing still need to know
        // whether the connector actually measured the fraction.
        for column in result.column_statistics.values_mut() {
            work.step()?;
            if column.grounded.nulls.is_none() && column.grounded.ndv.is_some() {
                column.grounded.nulls = column.estimated_null_fraction();
            }
        }
    }
    filtered_output(result, arena, work)
}

pub(super) fn filtered_output(
    mut result: Statistics,
    arena: &ScalarArena,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    if let Some(filter) = result.filter.take() {
        result.reported_scan_rows = None;
        let original = &filter.input;
        let mut predicates = Vec::new();
        for &id in &filter.conjuncts {
            work.step()?;
            if crate::optimizer::scalar_expr::is_true_literal(arena, id, work.control())? {
                continue;
            }
            if crate::optimizer::scalar_expr::literal_cannot_match(arena, id, work.control())? {
                result.grounded_rows = GroundedRows::Known(0.);
                return Ok(result);
            }
            predicates.push(id);
        }
        let estimate = filter::grounded_output(arena, &original.columns, &predicates, work)?;
        result.grounded_rows = if estimate.complete || original.grounded_rows.value() == Some(0.) {
            original.grounded_rows.map(|rows| rows * estimate.ratio)
        } else {
            GroundedRows::without_bound(&[original.grounded_rows])
        };
        for (id, column) in &mut result.column_statistics {
            work.step()?;
            if !estimate.complete {
                column.grounded = GroundedColumn::default();
                column.reported_width_source = None;
            } else if let Some(facts) = estimate.columns.get(id) {
                column.grounded = *facts;
            } else if estimate.ratio < 1. {
                column.grounded.bounds = Default::default();
            }
        }
    }
    Ok(result)
}
