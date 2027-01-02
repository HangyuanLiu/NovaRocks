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

// Inspect rule-local scalar identities and residual locations before further rewrites.

use super::*;
use crate::analysis::TypedExpr;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    AggregateOutputLayout, FilterOp, LogicalAggregateOp, ProjectOp, RepeatOp, ScalarAggregateSpec,
    ScalarProjectItem, ScanOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;
use novarocks_catalog_types::schema::ColumnDef;

use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;
use std::cell::RefCell;
use std::rc::Rc;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "a" => ColumnId::new_for_test(1),
        "b" => ColumnId::new_for_test(2),
        "sum_b" => ColumnId::new_for_test(3),
        _ => ColumnId::new_for_test(100),
    }
}

fn col_typed_expr(name: &str) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.into(),
        },
    }
}

fn int_lit_expr(v: i64) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        kind: ExprKind::Literal(LiteralValue::Int(v)),
    }
}

fn eq_expr(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        a,
        b,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn output_col(name: &str) -> OutputColumn {
    OutputColumn {
        column_id: test_col_id(name),
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn make_scan(_arena: &mut ScalarArena) -> OptExpr {
    let table = TableDef {
        name: "t".into(),
        columns: vec![
            ColumnDef {
                name: "a".into(),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            },
            ColumnDef {
                name: "b".into(),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            },
        ],
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    };
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table,
        alias: None,
        stats_ref: None,
        columns: vec![output_col("a"), output_col("b")],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn make_repeat(input: OptExpr) -> OptExpr {
    OptExpr::new(
        Operator::LogicalRepeat(RepeatOp {
            repeat_column_ref_list: vec![vec!["a".into(), "b".into()], vec!["a".into()]],
            repeat_column_ref_ids: vec![
                vec![test_col_id("a"), test_col_id("b")],
                vec![test_col_id("a")],
            ],
            all_rollup_columns: vec!["a".into(), "b".into()],
            all_rollup_column_ids: vec![test_col_id("a"), test_col_id("b")],
            grouping_key_aliases: vec![],
            grouping_fn_args: vec![],
            grouping_fn_arg_ids: vec![],
            grouping_fn_ids: vec![],
        }),
        vec![input],
    )
}

fn make_agg(arena: &mut ScalarArena, input: OptExpr) -> OptExpr {
    let group_by = vec![
        intern_typed(
            arena,
            &col_typed_expr("a"),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap(),
    ];
    let count_spec = ScalarAggregateSpec {
        output_column_id: test_col_id("sum_b"),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![
                intern_typed(
                    arena,
                    &col_typed_expr("b"),
                    crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
                )
                .unwrap(),
            ],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    };
    let aggregates = vec![count_spec];
    let output_columns = vec![output_col("a"), output_col("sum_b")];
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    let agg_op = LogicalAggregateOp::single(group_by, aggregates, output_layout, output_columns);
    OptExpr::new(Operator::LogicalAggregate(agg_op), vec![input])
}

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

// Test 1: WHERE a = 1, GROUP BY a, SUM(b) → predicate is pushable below the aggregate.
// Expected shape: Aggregate(Filter(Scan))
#[test]
fn pushes_group_by_column_predicate() {
    let mut arena = ScalarArena::new();
    let scan = make_scan(&mut arena);
    let agg = make_agg(&mut arena, scan);
    let filter_pred = intern_typed(
        &mut arena,
        &eq_expr(col_typed_expr("a"), int_lit_expr(1)),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp {
            predicate: filter_pred,
        }),
        vec![agg],
    );

    let rule = PushDownPredicateAggregate;
    let mut ctx = make_ctx(arena);
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(rule.matches(&filter, &ctx));
    let result = rule.apply(filter, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };

    // Expected: Aggregate(Filter(Scan))
    match &out.op {
        Operator::LogicalAggregate(_) => match &out.unary_input().op {
            Operator::LogicalFilter(_) => match &out.unary_input().unary_input().op {
                Operator::LogicalScan(_) => {}
                other => panic!("expected Scan under Filter, got {:?}", other),
            },
            other => panic!("expected Filter under Aggregate, got {:?}", other),
        },
        other => panic!("expected Aggregate at top, got {:?}", other),
    }
}

#[test]
fn aggregate_moves_independent_group_guards_in_both_orders() {
    for guard_first in [true, false] {
        let mut arena = ScalarArena::new();
        let scan = make_scan(&mut arena);
        let aggregate = make_agg(&mut arena, scan);
        let total = col_typed_expr("sum_b");
        let checked = eq_expr(
            crate::common::binary_operator::test_operator(
                BinOp::Div,
                int_lit_expr(12),
                total,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            int_lit_expr(4),
        );
        let control = crate::optimizer::rewrite::context::unbounded_rewrite_test_control();
        let checked = intern_typed(&mut arena, &checked, control).unwrap();
        let guard = intern_typed(
            &mut arena,
            &eq_expr(col_typed_expr("a"), int_lit_expr(1)),
            control,
        )
        .unwrap();
        let checked_key = eq_expr(
            crate::common::binary_operator::test_operator(
                BinOp::Div,
                int_lit_expr(10),
                col_typed_expr("a"),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            int_lit_expr(5),
        );
        let checked_key = intern_typed(&mut arena, &checked_key, control).unwrap();
        let conjuncts = if guard_first {
            vec![guard, checked, checked_key]
        } else {
            vec![checked, guard, checked_key]
        };
        let predicate = scalar_expr::combine_conjuncts(&mut arena, conjuncts, control)
            .unwrap()
            .unwrap();
        let filter = OptExpr::new(
            Operator::LogicalFilter(FilterOp { predicate }),
            vec![aggregate],
        );
        let mut ctx = make_ctx(arena);
        let result = PushDownPredicateAggregate.apply(filter, &mut ctx).unwrap();
        match result {
            RewriteResult::Changed(out) => {
                let Operator::LogicalFilter(residual) = &out.op else {
                    panic!("checked predicate remains above the Aggregate");
                };
                let mut terms = Vec::new();
                scalar_expr::split_conjuncts(
                    &ctx.scalar_arena().borrow(),
                    residual.predicate,
                    &mut terms,
                );
                assert_eq!(terms, [checked]);
                let aggregate = out.unary_input();
                assert!(matches!(aggregate.op, Operator::LogicalAggregate(_)));
                let Operator::LogicalFilter(pushed) = &aggregate.unary_input().op else {
                    panic!("guard moves below the Aggregate");
                };
                assert_eq!(
                    scalar_expr::conjuncts(&ctx.scalar_arena().borrow(), pushed.predicate),
                    [guard, checked_key]
                );
            }
            other => panic!("unexpected rewrite: {other:?}"),
        }
    }
}

// Test 2: WHERE sum_b = 100, GROUP BY a, SUM(b)
// sum_b is an aggregate output column, not a GROUP BY key → not pushable.
// Rule must return Unchanged.
#[test]
fn does_not_push_aggregate_output_predicate() {
    let mut arena = ScalarArena::new();
    let scan = make_scan(&mut arena);
    let agg = make_agg(&mut arena, scan);
    let filter_pred = intern_typed(
        &mut arena,
        &eq_expr(col_typed_expr("sum_b"), int_lit_expr(100)),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp {
            predicate: filter_pred,
        }),
        vec![agg],
    );

    let rule = PushDownPredicateAggregate;
    let mut ctx = make_ctx(arena);
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(rule.matches(&filter, &ctx));
    let result = rule.apply(filter, &mut ctx).unwrap();
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "aggregate output predicate must not be pushed below the aggregate"
    );
}

#[test]
fn constants_cross_grouped_but_not_global_or_empty_groups() {
    let mut arena = ScalarArena::new();
    let scan = make_scan(&mut arena);
    let grouped = make_agg(&mut arena, scan);
    let mut global = grouped.clone();
    let Operator::LogicalAggregate(agg) = &mut global.op else {
        unreachable!()
    };
    agg.group_by.clear();
    agg.output_layout.group_key_columns.clear();
    agg.output_columns.remove(0);
    let mut empty = grouped.clone();
    let Operator::LogicalAggregate(agg) = &mut empty.op else {
        unreachable!()
    };
    agg.output_layout.empty_groups = vec![vec![None]];
    let predicate = scalar_expr::bool_literal(
        &mut arena,
        false,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let mut ctx = make_ctx(arena);
    for (input, expected) in [(grouped, true), (global, false), (empty, false)] {
        let plan = OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![input]);
        let result = PushDownPredicateAggregate.apply(plan, &mut ctx).unwrap();
        assert_eq!(matches!(result, RewriteResult::Changed(_)), expected);
    }
}

#[test]
fn only_the_common_group_key_crosses_the_projection_and_repeat() {
    let mut arena = ScalarArena::new();
    let scan = make_scan(&mut arena);
    let repeat = make_repeat(scan);
    let control = crate::optimizer::test_optimizer_control();
    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: [("a", "projected_a"), ("b", "b")]
                .map(|(source, output)| ScalarProjectItem {
                    expr: intern_typed(&mut arena, &col_typed_expr(source), control).unwrap(),
                    output_name: output.into(),
                    output_column_id: test_col_id(output),
                    expr_display: None,
                })
                .to_vec(),
            output_qualifier: None,
        }),
        vec![repeat],
    );
    let keys = vec![output_col("projected_a"), output_col("b")];
    let group = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            ["projected_a", "b"]
                .map(|name| intern_typed(&mut arena, &col_typed_expr(name), control).unwrap())
                .to_vec(),
            vec![],
            AggregateOutputLayout::new(keys.clone(), vec![]),
            keys,
        )),
        vec![project],
    );
    let [a, b, expected] = ["projected_a", "b", "a"].map(|name| {
        intern_typed(
            &mut arena,
            &eq_expr(col_typed_expr(name), int_lit_expr(1)),
            control,
        )
        .unwrap()
    });
    let predicate = scalar_expr::combine_conjuncts(&mut arena, vec![a, b], control)
        .unwrap()
        .unwrap();
    let filter = OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![group]);
    let RewriteResult::Changed(out) = PushDownPredicateAggregate
        .apply(filter, &mut make_ctx(arena))
        .unwrap()
    else {
        panic!("expected a pushed common key")
    };
    assert!(matches!(&out.op,Operator::LogicalFilter(f) if f.predicate==b));
    let group = out.unary_input();
    assert!(matches!(group.op, Operator::LogicalAggregate(_)));
    let project = group.unary_input();
    assert!(matches!(project.op, Operator::LogicalProject(_)));
    let repeat = project.unary_input();
    assert!(matches!(repeat.op, Operator::LogicalRepeat(_)));
    assert!(matches!(&repeat.unary_input().op,Operator::LogicalFilter(f) if f.predicate==expected));
}
