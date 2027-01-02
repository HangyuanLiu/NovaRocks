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

//! Check filter placement on the public plan after the complete optimizer.
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::NodeKind;
use novarocks_sql_testkit::{fixture_optimizer_settings, try_sql_source_with_optimizer_in};

#[track_caller]
fn compile(sql: &str) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    let fields = [
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("dt", DataType::Utf8, true),
    ];
    try_sql_source_with_optimizer_in(
        installed![
            Window, Aggregate, Numeric, Value, Conversion, System, Temporal, Text, Collection, Json
        ],
        sql,
        &fields,
        Default::default(),
        fixture_optimizer_settings(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

#[track_caller]
fn scans(sql: &str) -> Vec<usize> {
    let source = compile(sql);
    let mut counts: Vec<_> = source
        .plan()
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
        .filter_map(|n| match &n.kind {
            NodeKind::Scan { residuals, .. } => Some(residuals.len()),
            _ => None,
        })
        .collect();
    counts.sort_unstable();
    counts
}

#[test]
fn a_predicate_on_a_computed_alias_reaches_the_scan() {
    for predicate in ["d = 7", "d BETWEEN 1 AND 10"] {
        let sql = format!(
            "SELECT k FROM (SELECT k, CAST(dt AS bigint) AS d FROM fixture.source) t WHERE {predicate}"
        );
        assert_eq!(scans(&sql), [1], "{sql}");
    }
}

mod relations;

#[test]
fn partition_filters_cross_only_windows_that_preserve_complete_partitions() {
    for (sql, expected) in [
        (
            "SELECT n FROM (SELECT k,row_number() OVER (PARTITION BY k ORDER BY v) n FROM fixture.source) w WHERE k = 7 AND n = 1",
            1,
        ),
        (
            "SELECT n FROM (SELECT v,row_number() OVER (PARTITION BY k ORDER BY v) n FROM fixture.source) w WHERE v = 7",
            0,
        ),
        (
            "SELECT n FROM (SELECT k,row_number() OVER (PARTITION BY k) n,rank() OVER (PARTITION BY v ORDER BY k) unused FROM fixture.source) w WHERE k = 7",
            1,
        ),
        (
            "SELECT n, m FROM (SELECT k,n,row_number() OVER (PARTITION BY k ORDER BY n) m FROM (SELECT k,rank() OVER (PARTITION BY k ORDER BY v) n FROM fixture.source) x) w WHERE k = 7",
            1,
        ),
        (
            "WITH w AS (SELECT CAST(dt AS bigint) d,rank() OVER (PARTITION BY CAST(dt AS bigint) ORDER BY v) n FROM fixture.source) SELECT n FROM w WHERE d = 7",
            1,
        ),
        (
            "SELECT n FROM (SELECT dt,row_number() OVER (PARTITION BY CAST(dt AS bigint)) n FROM fixture.source) w WHERE dt = '7'",
            0,
        ),
        (
            "SELECT n FROM (SELECT k,row_number() OVER (PARTITION BY k) n FROM fixture.source LIMIT 2) w WHERE k = 7",
            0,
        ),
    ] {
        assert_eq!(scans(sql), [expected], "{sql}");
    }
}

#[test]
fn a_project_that_can_fail_cannot_be_bypassed_by_a_rank_limit() {
    use novarocks_physical_plan::SortMode;
    for (value, limited) in [("v", true), ("CAST(dt AS bigint)", false)] {
        let sql = format!(
            "SELECT x FROM (SELECT {value} x, k, row_number() OVER (PARTITION BY k ORDER BY v) n FROM fixture.source) w WHERE k > 0 AND n <= 1"
        );
        let plan = compile(&sql);
        let nodes = plan
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values());
        assert_eq!(
            nodes.clone().any(|n| matches!(
                &n.kind,
                NodeKind::Sort {
                    mode: SortMode::PartitionTopN { limit: 1, .. },
                    ..
                }
            )),
            limited,
            "{sql}"
        );
        assert!(
            nodes
                .clone()
                .any(|n| matches!(&n.kind,NodeKind::Scan{residuals,..} if residuals.len()==1)),
            "{sql}"
        );
    }
}

mod guarantees;

#[test]
fn membership_and_existence_are_distinct_before_semi_join_selection() {
    let guard = "CAST(e.dt AS bigint) = 7";
    for (where_clause, pushed) in [
        ("e.k IN (SELECT d.v FROM fixture.source d)", true),
        ("e.k NOT IN (SELECT d.v FROM fixture.source d)", true),
        (
            "NOT EXISTS (SELECT 1 FROM fixture.source d WHERE d.v = e.k)",
            true,
        ),
        (
            "EXISTS (SELECT 1 FROM fixture.source d WHERE d.v = e.k)",
            false,
        ),
        (
            "(e.k IN (SELECT d.v FROM fixture.source d) OR e.v = 0)",
            true,
        ),
    ] {
        let base = format!("SELECT e.k FROM fixture.source e WHERE {where_clause}");
        let filtered = format!("{base} AND {guard}");
        let count = |sql: &str| scans(sql).into_iter().sum::<usize>();
        assert_eq!(
            count(&filtered),
            count(&base) + usize::from(pushed),
            "{filtered}"
        );
    }
    for sql in [
        "SELECT e.k,(SELECT max(d.v) FROM fixture.source d) FROM fixture.source e WHERE CAST(e.dt AS bigint) = 7",
        "SELECT e.k,(SELECT d.dt FROM fixture.source d WHERE d.v = e.k) FROM fixture.source e WHERE CAST(e.dt AS bigint) = 7",
    ] {
        assert!(scans(sql).into_iter().sum::<usize>() > 0, "{sql}");
    }
}

#[test]
fn a_table_policy_reaches_the_scan_before_the_user_filter() {
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_expression_types::ExprKind;
    use novarocks_sql::compiler::{SqlCompileControl, SqlCompileIntent, SqlStatementInput};
    let control = SqlCompileControl::unbounded();
    let mut session = crate::fixtures::session(Default::default(), true);
    session.current_catalog = Some("lakehouse".into());
    let request = crate::fixtures::plan_request(
        installed![Value, Numeric, Conversion],
        SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(
            "SELECT qty FROM orders WHERE qty > 7",
        )),
        SqlCompileIntent::Query,
        session,
        &control,
    )
    .require_relation_access();
    let fields = ["k", "qty"].map(|name| ColumnDef {
        name: name.into(),
        data_type: DataType::Int32,
        nullable: true,
        write_default: None,
        logical_type: None,
    });
    let completed = crate::connector_predicates::finish_read(
        request,
        control,
        &fields,
        Some("k IS NOT NULL"),
        |_| None,
    );
    for fragment in completed.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan { residuals, .. } = &node.kind {
                let unit = fragment.unit(node.id).unwrap();
                let [policy, user] = residuals.as_ref() else {
                    panic!("expected both scan filters, got {residuals:?}")
                };
                let root = |ordinal| {
                    &unit
                        .definition(unit.root(ordinal).unwrap().definition)
                        .unwrap()
                        .kind
                };
                assert!(matches!(root(*policy), ExprKind::IsNull { .. }));
                assert!(matches!(root(*user), ExprKind::FunctionCall { .. }));
                return;
            }
        }
    }
    panic!("expected one orders scan")
}
