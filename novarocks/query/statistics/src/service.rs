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

//! Original statement statistics composition.
use super::{application, attempt_executor::StatisticsStatementExecutor};
use std::sync::Arc;
pub struct CoordinatorStatisticsApplicationPort {
    statement_executor: Arc<dyn StatisticsStatementExecutor>,
    target_resolver: Arc<dyn application::StatisticsTargetResolver>,
}
impl CoordinatorStatisticsApplicationPort {
    pub fn new(
        target_resolver: Arc<dyn application::StatisticsTargetResolver>,
        statement_executor: Arc<dyn StatisticsStatementExecutor>,
    ) -> Self {
        Self {
            statement_executor,
            target_resolver,
        }
    }
}
impl application::StatisticsApplicationPort for CoordinatorStatisticsApplicationPort {
    fn prepare_analyze(
        &self,
        target: application::StatisticsTableTarget,
        columns: Box<novarocks_query::api::AnalyzeProperties>,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        application::StatisticsApplicationError,
    > {
        check_target(&target)?;
        self.statement_executor.prepare_statement(
            self.target_resolver.clone(),
            target,
            columns,
            execution,
            context,
        )
    }
}

fn check_target(
    target: &application::StatisticsTableTarget,
) -> Result<(), application::StatisticsApplicationError> {
    if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.namespace) {
        return Err(
            application::StatisticsApplicationError::from_connector_error(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "statistics collection on system tables is unsupported",
                ),
            ),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;

    #[test]
    fn system_analyze_refuses_before_capacity_connector_io_and_capture() {
        for (catalog, namespace) in [
            ("system", "metadata"),
            ("SYSTEM", "INFORMATION_SCHEMA"),
            ("catalog", "information_schema"),
        ] {
            let target = application::StatisticsTableTarget {
                catalog: catalog.into(),
                namespace: namespace.into(),
                table: "tables".into(),
            };
            let error = check_target(&target).unwrap_err().into_command_error();
            let cause = error.failure_cause().unwrap();
            let original = cause
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .unwrap();
            assert_eq!(
                original.kind(),
                novarocks_connector_types::ConnectorErrorKind::Unsupported
            );
            assert_eq!(cause.failure_fact(), original.failure_fact());
            let service = novarocks_query::command_result::product_command_service_error(error);
            assert_eq!(
                service
                    .execution_failure()
                    .unwrap()
                    .descriptor()
                    .descriptor
                    .code
                    .as_str(),
                "query.execution.unsupported"
            );
            assert!(service.failure_cause().is_some());
        }
        check_target(&application::StatisticsTableTarget {
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "orders".into(),
        })
        .unwrap();
    }
}
