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

//! Predicate pushdown query rewrite rules. Each sub-module is a small bottom-up
//! rewrite matching a specific `LogicalFilter(X)` shape (or, for the
//! SEMI/ANTI case, a `LogicalJoin(...)` with an inner condition that can
//! be partly pushed into the right child).
//!
//! Unlike `PruneColumns` (documented exception — top-down, recurses
//! internally), these rules follow the convention: `apply` performs one
//! shape rewrite at this node only; the rewrite pipeline's bottom-up + fixed-point
//! walker handles traversal and repeated firing.
//!
//! Replaces the legacy `src/sql/optimizer/predicate_pushdown.rs` single
//! recursive function. The semantic target: every conjunct of every Filter
//! lands as close to the Scan as safely possible, respecting
//! SEMI/ANTI/OUTER null-preservation constraints.

pub(crate) mod classifier;
pub(crate) mod deriver;
mod key;
pub(crate) mod merge_filters;
pub(crate) mod move_around;
pub(crate) mod predicate_group;
pub(crate) mod push_through_project;
pub(crate) mod push_to_aggregate;
pub(crate) mod push_to_join;
pub(crate) mod push_to_scan;
pub(crate) mod push_to_set_operation;
pub(crate) mod push_to_table_function;
pub(crate) mod push_to_window;
pub(crate) mod row_guarantee;
pub(crate) mod semi_anti_condition;

use crate::optimizer::rewrite::rule::LogicalRewriteRule;

// Design: ADR-0505 (docs/adr/ADR-0505-move-filters-by-input-and-determinism.md)
/// Moving a conjunct does not create a new implication. Join matching
/// and inference have additional requirements at their respective sites.
pub(crate) fn can_pass(effects: crate::analysis::scalar_effects::ScalarEffects) -> bool {
    effects.is_deterministic() && !effects.has_internal_assertion
}

pub(crate) use key::key_allows;

/// The same unary rules run before deciding which marks become semi joins.
pub(crate) fn unary_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![
        Box::new(merge_filters::MergeFilters),
        Box::new(push_through_project::PushDownPredicateProject),
        Box::new(push_to_aggregate::PushDownPredicateAggregate),
        Box::new(push_to_window::PushDownPredicateWindow),
        Box::new(push_to_table_function::PushDownPredicateTableFunction),
        Box::new(push_to_set_operation::PushDownPredicateSetOperation),
    ]
}

pub(crate) fn with_join_rule(
    join: push_to_join::PushDownPredicateJoin,
) -> Vec<Box<dyn LogicalRewriteRule>> {
    let mut rules = unary_rules();
    rules.push(Box::new(push_to_scan::PushDownPredicateScan));
    rules.push(Box::new(join));
    rules.push(Box::new(
        semi_anti_condition::PushSemiAntiRightOnlyCondition,
    ));
    rules
}

pub(crate) fn predicate_pushdown_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    with_join_rule(push_to_join::PushDownPredicateJoin::AfterReorder)
}

pub(crate) fn predicate_move_around_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![Box::new(move_around::JoinPredicateMoveAround)]
}
