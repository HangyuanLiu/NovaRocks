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

//! Coordinator-owned typed executor for durable statistics commands.

use crate::application::{StatisticsApplicationPort, StatisticsTableTarget};
use novarocks_catalog_types::naming::{normalize_catalog_name, normalize_identifier};
use std::sync::Arc;
#[derive(Clone)]
pub struct StatisticsCommandExecutor {
    application: Arc<dyn StatisticsApplicationPort>,
}
fn statistics_application_target(
    parts: &[String],
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<StatisticsTableTarget, String> {
    let default_catalog = current_catalog.unwrap_or("default_catalog");
    let (catalog, namespace, table) = match parts {
        [table] => (default_catalog, current_database, table.as_str()),
        [namespace, table] => (default_catalog, namespace.as_str(), table.as_str()),
        [catalog, namespace, table] => (catalog.as_str(), namespace.as_str(), table.as_str()),
        _ => {
            return Err(format!(
                "statistics table name must be table, db.table, or catalog.db.table: {}",
                parts.join(".")
            ));
        }
    };
    Ok(StatisticsTableTarget {
        catalog: normalize_catalog_name(catalog)?,
        namespace: normalize_identifier(namespace)?,
        table: normalize_identifier(table)?,
    })
}

impl StatisticsCommandExecutor {
    pub fn new(application: Arc<dyn StatisticsApplicationPort>) -> Self {
        Self { application }
    }
}

use novarocks_query::api::StatisticsCommandConsumer;
impl StatisticsCommandConsumer for StatisticsCommandExecutor {
    fn prepare_trino_analyze(
        &self,
        properties: crate::analyze_property_computation::AnalyzeProperties,
        admission: &novarocks_query::admitted_query_context::RequestContext,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::api::CommandError,
    > {
        let name = novarocks_query::sql::lower_object_name(&properties.syntax.table_name);
        let target = statistics_application_target(
            &name.parts,
            admission.session().current_catalog(),
            admission.session().current_database(),
        )?;
        self.application
            .prepare_analyze(target, Box::new(properties), admission.execution(), context)
            .map_err(crate::application::StatisticsApplicationError::into_command_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn analyze_keeps_the_session_target() {
        let statement = novarocks_query::sql::parse_single_statement(
            "ANALYZE orders WITH (columns = ARRAY['order_id'])",
        )
        .unwrap();
        let novarocks_sql_parser::ast::TrinoStatement::Analyze(statement) = statement else {
            panic!("statistics command")
        };
        let name = novarocks_query::sql::lower_object_name(&statement.table_name);
        assert_eq!(
            statistics_application_target(&name.parts, Some("ice"), "analytics").unwrap(),
            StatisticsTableTarget {
                catalog: "ice".into(),
                namespace: "analytics".into(),
                table: "orders".into()
            }
        );
    }
}
