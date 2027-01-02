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
fn scans(sql: &str) -> Vec<usize> {
    let fields = [
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("dt", DataType::Utf8, true),
    ];
    let source = try_sql_source_with_optimizer_in(
        installed![
            Window, Aggregate, Numeric, Value, Conversion, System, Temporal, Text
        ],
        sql,
        &fields,
        Default::default(),
        fixture_optimizer_settings(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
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
