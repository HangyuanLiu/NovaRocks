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

//! Every UNNEST row, including a LEFT join's null-extended row, carries
//! the input columns unchanged. The element and ordinality belong above it.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar_expr;

pub(crate) struct PushDownPredicateTableFunction;

impl LogicalRewriteRule for PushDownPredicateTableFunction {
    fn name(&self) -> &'static str {
        "PushDownPredicateTableFunction"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::TableFunction,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        matches!(&expr.unary_input().op, Operator::LogicalTableFunction(function) if function.function_name == "unnest")
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalFilter(filter) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let mut unnest = expr.children.remove(0);
        let input = unnest.children.remove(0);
        let columns = collect_output_ids_opt(&input);
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let (pushed, remaining): (Vec<_>, Vec<_>) =
            scalar_expr::conjuncts(&arena, filter.predicate)
                .into_iter()
                .partition(|&term| {
                    super::can_pass(arena.effects(term))
                        && scalar_expr::all_column_refs_match(&arena, term, |id, _| {
                            columns.contains(&id)
                        })
                });
        if pushed.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        let control = ctx.control_view();
        unnest.children.push(wrap_remaining_filter_opt_scalar(
            input, pushed, &mut arena, &control,
        )?);
        Ok(RewriteResult::Changed(wrap_remaining_filter_opt_scalar(
            unnest, remaining, &mut arena, &control,
        )?))
    }
}

#[cfg(test)]
mod tests;
