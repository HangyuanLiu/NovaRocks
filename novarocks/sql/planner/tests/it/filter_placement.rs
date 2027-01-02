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
