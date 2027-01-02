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

//! Keep inner filters first, including row policies already applied to the input.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use crate::optimizer::operator::{FilterOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

use crate::optimizer::scalar_expr;

pub(crate) struct MergeFilters;

impl LogicalRewriteRule for MergeFilters {
    fn name(&self) -> &'static str {
        "MergeFilters"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Filter,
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
        let Operator::LogicalFilter(outer) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let [mut child]: [OptExpr; 1] = match expr.children.try_into() {
            Ok(children) => children,
            Err(_) => return Ok(RewriteResult::Unchanged),
        };
        let Operator::LogicalFilter(inner) = &child.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let mut terms = scalar_expr::conjuncts(&arena, inner.predicate);
        scalar_expr::split_conjuncts(&arena, outer.predicate, &mut terms);
        let mut seen = HashSet::new();
        terms.retain(|&id| !arena.effects(id).can_share() || seen.insert(id));
        let predicate = scalar_expr::combine_conjuncts(&mut arena, terms, &ctx.control_view())?
            .expect("two filters always supply a conjunct");
        child.op = Operator::LogicalFilter(FilterOp { predicate });
        child.required_output_columns = expr.required_output_columns;
        Ok(RewriteResult::Changed(child))
    }
}

#[cfg(test)]
mod tests;
