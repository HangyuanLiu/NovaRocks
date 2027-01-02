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

//! Non-nullable join keys isolate equality propagation from non-null inference.
use super::{DataType, NodeKind};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_sql::compiler::SqlCompileIntent;

fn scan_filters(sql: &str) -> Vec<usize> {
    // A connector that accepts exact filters would erase the residuals being counted.
    let fields = [("dt", DataType::Utf8, false), ("v", DataType::Int64, true)].map(
        |(name, data_type, nullable)| ColumnDef {
            name: name.into(),
            data_type,
            nullable,
            write_default: None,
            logical_type: None,
        },
    );
    let plan = crate::connector_predicates::compile_with(
        sql,
        SqlCompileIntent::Query,
        &fields,
        installed![Value, Window, Numeric, Conversion, Text, Aggregate],
        true,
        false,
        |_| None,
    );
    let mut counts: Vec<_> = plan
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::Scan { residuals, .. } => Some(residuals.len()),
            _ => None,
        })
        .collect();
    counts.sort_unstable();
    counts
}

#[test]
fn a_partition_filter_reaches_the_other_join_input() {
    let sql = "SELECT w.n, b.v FROM
             (SELECT dt, row_number() OVER (PARTITION BY dt ORDER BY v) n
              FROM fixture.source WHERE dt = '2026-11-03') w
             JOIN fixture.other b ON w.dt = b.dt";
    assert_eq!(scan_filters(sql), [1, 1]);
}

#[test]
fn one_union_branch_is_not_a_premise_for_the_other_join_input() {
    for (other, expected) in [("", [0, 0, 1]), ("WHERE dt = '2026-11-03'", [1, 1, 1])] {
        let sql = format!(
            "SELECT b.v FROM
             (SELECT dt FROM fixture.source WHERE dt = '2026-11-03'
              UNION ALL SELECT dt FROM fixture.second {other}) u
             JOIN fixture.other b ON u.dt = b.dt"
        );
        assert_eq!(scan_filters(&sql), expected, "{sql}");
    }
}

#[test]
fn a_truncating_cast_is_not_a_join_key_constraint() {
    let sql = "SELECT w.n, b.v FROM
             (SELECT dt, row_number() OVER (PARTITION BY dt ORDER BY v) n
              FROM fixture.source WHERE CAST(dt AS VARCHAR(4)) = '2026') w
             JOIN fixture.other b ON w.dt = b.dt";
    assert_eq!(scan_filters(sql), [0, 1]);
}
