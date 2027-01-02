// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Preserve the original scoped snapshot failure through metadata CPU work.
use super::*;
use crate::read_snapshot::scoped_capture::ReadFailure;
use novarocks_connector_api::connector::OriginalResultCheckClass;

const READ_QUOTA_DETAIL: &str = "statistics read original payload check failed";
#[derive(Debug)]
struct ReadQuotaFailure {
    original: novarocks_connector_api::connector::OriginalResultCheckError,
}
impl std::fmt::Display for ReadQuotaFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(READ_QUOTA_DETAIL)
    }
}
impl std::error::Error for ReadQuotaFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.original)
    }
}
impl novarocks_failure_types::FailureProjection for ReadQuotaFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        self.original.failure_fact()
    }
}
pub(super) fn checked_read(error: ReadFailure) -> ConnectorError {
    use novarocks_connector_api::connector::ConnectorScopedBeginCause;
    match error.into_cause() {
        ConnectorScopedBeginCause::Connector(error) => error,
        ConnectorScopedBeginCause::OriginalResult(error) => {
            let kind = match error.class() {
                OriginalResultCheckClass::Control => ConnectorErrorKind::Interrupted,
                OriginalResultCheckClass::Admission | OriginalResultCheckClass::Coverage => {
                    ConnectorErrorKind::ResourceExhausted
                }
                OriginalResultCheckClass::Identity => ConnectorErrorKind::InvalidRequest,
            };
            ConnectorError::from_domain_static(
                kind,
                ReadQuotaFailure { original: error },
                READ_QUOTA_DETAIL,
            )
        }
    }
}
pub(super) fn error_backing_bytes() -> Result<usize, ConnectorError> {
    ConnectorError::static_domain_backing_bytes::<ReadQuotaFailure>(READ_QUOTA_DETAIL)
        .map_err(|_| internal("statistics error carrier layout overflow"))
}

#[cfg(test)]
mod failure_geometry_tests {
    use super::*;
    use novarocks_connector_api::connector::OriginalResultCheckError;
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
    use std::{
        error::Error,
        sync::atomic::{AtomicUsize, Ordering},
    };

    #[derive(Debug)]
    struct OriginalRefusal(Arc<AtomicUsize>);
    impl std::fmt::Display for OriginalRefusal {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("original scope refusal must not be formatted")
        }
    }
    impl Error for OriginalRefusal {}
    impl novarocks_failure_types::FailureProjection for OriginalRefusal {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            novarocks_failure_types::FailureProjection::failure_fact(
                &ConnectorErrorKind::ResourceExhausted,
            )
        }
    }

    impl Drop for OriginalRefusal {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[test]
    fn original_quota_refusal_moves_once_and_retains_its_typed_source() {
        let drops = Arc::new(AtomicUsize::new(0));
        let input = OriginalResultCheckError::new(
            OriginalResultCheckClass::Control,
            OriginalRefusal(drops.clone()),
        );
        let error = checked_read(ReadFailure::Original(input.into()));
        assert_eq!(error.kind(), ConnectorErrorKind::Interrupted);
        assert_eq!(
            error.failure_fact(),
            ConnectorErrorKind::ResourceExhausted.failure_fact()
        );
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert_eq!(error.failure_fact().reason().code(), 7);
        assert_eq!(error.message(), READ_QUOTA_DETAIL);
        let shared = error
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        let quota = shared.downcast_ref::<ReadQuotaFailure>().unwrap();
        assert_eq!(quota.original.class(), OriginalResultCheckClass::Control);
        assert!(
            quota
                .original
                .source()
                .unwrap()
                .downcast_ref::<OriginalRefusal>()
                .is_some()
        );
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(
            error_backing_bytes().unwrap(),
            ConnectorError::static_domain_backing_bytes::<ReadQuotaFailure>(READ_QUOTA_DETAIL)
                .unwrap()
        );
        drop(error);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn connector_error_is_moved_without_another_cause_or_diagnostic_carrier() {
        let input = super::super::scoped_snapshot::raw_read_failure(crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::TableNotFound,
            "private original table",
        ));
        let fact = input.failure_fact();
        let original = input
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let output = checked_read(ReadFailure::Original(input.into()));
        assert_eq!(output.failure_fact(), fact);
        assert_eq!(
            output
                .source()
                .unwrap()
                .downcast_ref::<SharedFailureCause>(),
            Some(&original)
        );
        assert_eq!(output.message(), original.detail());
    }
}
