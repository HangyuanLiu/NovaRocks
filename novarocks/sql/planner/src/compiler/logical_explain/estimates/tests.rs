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

//! Exercise the actual policy closure, logical plan and final column identities.
use super::*;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, ExplainLevel, RelationPolicyFacts, SelectedPolicy, SqlCompileControl,
    SqlLogicalExplainCatalog, SqlPlanningEnvironment, SqlSessionContext,
};
use crate::planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef};
use crate::{binding::SqlTableBindingId, compiler::SqlBoundQuery};
use arrow::datatypes::DataType;

fn binding() -> SqlTableBindingId {
    SqlTableBindingId::new_for_test(1)
}

fn bind(filter: Option<&str>, mask: Option<&str>) -> SqlBoundQuery {
    let installation = installation![Identity, Value, Numeric, Collection];
    let mut logical = SqlLogicalExplainCatalog::try_new(
        novarocks_sql_parser::parser::parse_query("SELECT * FROM ice.db.orders").unwrap(),
        SqlSessionContext {
            current_catalog: Some("ice".into()),
            current_database: "db".into(),
            optimizer_settings: Default::default(),
            sql_semantics: Default::default(),
        },
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let table = TableDef {
        name: "orders".into(),
        columns: ["id", "amount"]
            .into_iter()
            .map(|name| novarocks_catalog_types::schema::ColumnDef {
                name: name.into(),
                data_type: DataType::Int64,
                nullable: true,
                logical_type: None,
                write_default: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            binding(),
            SqlTableIdentity::try_new("ice".into(), "db".into(), "orders".into()).unwrap(),
            SqlScanKind::ConnectorRead,
        )),
    };
    let mut fact = CatalogRelationFact::resolved(
        &logical.needs()[0],
        ResolvedAnalyzerTable::from_planner(Some("ice"), "db", table),
    )
    .unwrap();
    fact.request_read_policies(
        novarocks_access_control::AccessSubject::new("alice", vec![]).unwrap(),
    );
    logical = logical.continue_catalog(Box::from([fact])).unwrap();
    let policy = |sql: &str| SelectedPolicy {
        sql: sql.into(),
        subject: None,
    };
    let response = CatalogRelationFact::policies(
        &logical.needs()[0],
        RelationPolicyFacts {
            filters: filter.into_iter().map(policy).collect(),
            masks: mask
                .into_iter()
                .map(|sql| ("amount".into(), policy(sql)))
                .collect(),
            ..Default::default()
        },
    );
    logical = logical.continue_catalog(Box::from([response])).unwrap();
    let bound = logical
        .bind_with_table_arguments(
            &[],
            installation.metadata(),
            installation.clone(),
            crate::constant::test_constant_policy(),
            SqlPlanningEnvironment::Distributed,
            |_| unreachable!(),
        )
        .unwrap();
    assert_eq!(bound.policy_applied(), filter.is_some() || mask.is_some());
    bound
}

#[test]
fn logical_explain_shows_the_same_bound_filter_and_mask() {
    let lines = bind(Some("id = 2"), Some("789"))
        .explain(ExplainLevel::Normal)
        .unwrap();
    assert!(
        lines
            .iter()
            .any(|line| line.contains("predicate") && line.contains('2')),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("PROJECT") && line.contains("789")),
        "{lines:?}"
    );
    let plain = bind(None, None).explain(ExplainLevel::Normal).unwrap();
    assert!(plain.iter().all(|line| !line.contains("predicate")));
}

#[test]
fn root_evidence_is_positional_and_independent_of_reported_rows() {
    use crate::{
        column_id::ColumnId,
        optimizer::statistics::{ColumnStatistic, GroundedRows},
    };
    let outputs = [1, 2, 1].map(|n| OutputColumn {
        column_id: ColumnId(n),
        name: "internal".into(),
        value_type: FunctionValueType::new(DataType::Int64, true),
        is_internal: false,
    });
    let mut column = ColumnStatistic::unknown();
    column.grounded.ndv = Some(5.);
    column.grounded.nulls = Some(0.);
    column.grounded.bounds = Some((0., 4.));
    let mut root = Statistics {
        output_row_count: 1_000_000.,
        grounded_rows: GroundedRows::MissingBase,
        ..Default::default()
    };
    root.column_statistics.insert(ColumnId(1), column);
    let names = [Some("same".into()), Some("same".into()), None];
    let estimates =
        SqlOutputEstimates::from_root(&root, &outputs, &names, &SqlCompileControl::unbounded())
            .unwrap();
    assert_eq!(estimates.row_count, None);
    let columns = estimates.columns;
    assert_eq!(columns[0].name, columns[1].name);
    assert_eq!(columns[0].ndv, Some(5.));
    assert_eq!(columns[0].null_fraction, Some(0.));
    assert_eq!(columns[0].bounds, Some((0., 4.)));
    assert_eq!(columns[1].ndv, None);
    assert_eq!(columns[1].bounds, None);
    assert_eq!(columns[2].name.as_ref(), "_col2");
    assert_eq!(columns[2].ndv, Some(5.));
}
