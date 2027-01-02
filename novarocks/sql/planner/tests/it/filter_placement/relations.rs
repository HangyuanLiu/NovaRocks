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

//! Inspect the final placements after column pruning and physical lowering.
use super::{NodeKind, compile, scans};

#[test]
fn unnest_preserves_input_filters_including_on_a_left_join() {
    for join in [
        "CROSS JOIN UNNEST(ARRAY[k, v]) AS u(element)",
        "LEFT JOIN UNNEST(ARRAY[k, v]) AS u(element) ON TRUE",
        "CROSS JOIN UNNEST(ARRAY[k, v]) WITH ORDINALITY AS u(element, pos)",
    ] {
        let sql = format!(
            "SELECT element FROM fixture.source {join} WHERE element > 0 AND CAST(dt AS bigint) = 7"
        );
        assert_eq!(scans(&sql), [1], "{sql}");
    }
}

#[test]
fn every_branch_reads_its_own_position_and_type() {
    // Fixture scans accept exact typed domains. Keep an INTEGER literal
    // against the BIGINT result so both branch comparisons stay visible.
    for op in [
        "UNION ALL",
        "UNION",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ] {
        let sql = format!(
            "SELECT x FROM (SELECT k AS y, CAST(v AS integer) AS x FROM fixture.source \
             {op} SELECT v, k FROM fixture.source) t WHERE x = 7"
        );
        assert_eq!(scans(&sql), [1, 1], "{sql}");
    }
    let sql = "SELECT x FROM (SELECT k AS x FROM fixture.source UNION ALL SELECT BIGINT '7' FROM fixture.source) t WHERE x = 7";
    assert_eq!(scans(sql), [1, 1], "{sql}");
}

#[test]
fn a_volatile_filter_can_split_only_across_union_all() {
    for (op, expected) in [("UNION ALL", 2), ("UNION", 1)] {
        let sql = format!(
            "SELECT k FROM (SELECT k FROM fixture.source {op} SELECT v FROM fixture.source) u WHERE random() < 2"
        );
        let source = compile(&sql);
        let count = source
            .plan()
            .fragments()
            .values()
            .flat_map(|f| f.nodes().values())
            .filter(|n| matches!(n.kind, NodeKind::Filter { .. }))
            .count();
        assert_eq!(count, expected, "{sql}");
    }
}

#[test]
fn independent_group_keys_reach_scans_without_filtering_subtotals() {
    for (sql, expected) in [
        (
            "SELECT n FROM (SELECT CAST(dt AS bigint) d,count(*) n FROM fixture.source GROUP BY CAST(dt AS bigint)) g WHERE n > 1 AND d = 7",
            1,
        ),
        (
            "SELECT j,n FROM (SELECT dt,json_parse(dt) j,count(*) n FROM fixture.source GROUP BY dt,json_parse(dt)) g WHERE dt = '7'",
            1,
        ),
        (
            "SELECT s FROM (SELECT dt,sum(random()) s FROM fixture.source GROUP BY dt) g WHERE dt = '7'",
            1,
        ),
        (
            "SELECT n FROM (SELECT dt,k,count(*) n FROM fixture.source GROUP BY GROUPING SETS ((dt,k),(dt))) g WHERE k IS NULL AND dt = '7'",
            1,
        ),
        (
            "SELECT count(*) FROM fixture.source GROUP BY GROUPING SETS ((dt,k),(dt)) HAVING grouping(k) = 0",
            0,
        ),
        (
            "SELECT dt,count(*) FROM fixture.source GROUP BY GROUPING SETS ((dt),()) HAVING dt = '7'",
            0,
        ),
        ("SELECT count(*) FROM fixture.source HAVING false", 0),
    ] {
        assert_eq!(scans(sql), [expected], "{sql}");
    }
}
