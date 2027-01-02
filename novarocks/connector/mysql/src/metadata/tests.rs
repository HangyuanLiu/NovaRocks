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

use super::*;
#[test]
fn metadata_search_uses_exact_bound_names_even_for_like_characters() {
    let (point, params) = column_query("d_b", &["t%".into()]);
    assert!(point.contains("TABLE_NAME = CAST(? AS BINARY)"));
    assert!(!point.contains("t%"));
    assert!(point.contains("k.ORDINAL_POSITION AS PRIMARY_KEY_ORDINAL"));
    assert!(point.contains("k.CONSTRAINT_NAME='PRIMARY'"));
    assert_eq!(params, [Value::from("d_b"), Value::from("t%")]);
    let (page, params) = column_query("d", &["a".into(), "b".into()]);
    assert!(page.contains("TABLE_NAME IN (CAST(? AS BINARY),CAST(? AS BINARY))"));
    assert_eq!(params.len(), 3);
    assert!(!page.contains("LIKE"));
}
#[test]
fn missing_entries_are_distinct_from_uncached_and_expire() {
    let mut cache = Cache::new(1);
    let ttl = Duration::from_secs(60);
    cache.insert("table", None::<u32>, ttl);
    assert_eq!(cache.get(&"table", ttl), Some(None));
    cache.entries.get_mut("table").unwrap().0 -= ttl;
    assert_eq!(cache.get(&"table", ttl), None);
    cache.insert("other", Some(42), ttl);
    assert_eq!(cache.entries.len(), 1);
    assert_eq!(cache.get(&"other", ttl), Some(Some(42)));
    cache.insert("disabled", Some(44), Duration::ZERO);
    assert_eq!(cache.get(&"disabled", ttl), None);
}
#[test]
fn command_rejection_reports_the_error_code_without_the_server_state() {
    let error = remote(Failure::Rejected {
        stage: crate::Stage::Execute,
        code: 1062,
        state: "private-server-state".into(),
    });
    assert_eq!(
        error.public_failure_detail(),
        Some("MySQL command rejected (error 1062)")
    );
    assert!(error.message().contains("private-server-state"));
}

#[test]
fn access_denial_and_transient_failures_are_not_absence() {
    let rejected = |stage| {
        remote(Failure::Rejected {
            stage,
            code: 1045,
            state: "private-server-state".into(),
        })
    };
    let login = rejected(crate::Stage::Connect);
    assert_eq!(login.kind(), Kind::PermissionDenied);
    assert_eq!(
        login.public_failure_detail(),
        Some("MySQL connection rejected (error 1045)")
    );
    assert_eq!(rejected(crate::Stage::Read).public_failure_detail(), None);
    let certificate = remote(Failure::CertificateRejected);
    assert_eq!(certificate.kind(), Kind::Unavailable);
    assert_eq!(
        certificate.public_failure_detail(),
        Some("MySQL connection failed (CertificateRejected)")
    );
    assert_eq!(remote(Failure::Interrupted).kind(), Kind::Unavailable);
}

fn catalog(properties: &[(&str, &str)]) -> Catalog {
    use novarocks_connector_types::{CatalogName, CatalogVersion, LocalConnectorBindingEpoch};

    let name = CatalogName::parse("shop").unwrap();
    let handle = CatalogHandle::new(name.clone(), CatalogVersion::from_bytes([1; 32]));
    Catalog::new(
        handle,
        LocalConnectorBindingKey {
            catalog_name: name,
            incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
        },
        ConnectorControlRuntimeId::from_bytes([1; 16]),
        Arc::new(crate::config::tests::parse(properties).unwrap()),
    )
}

fn original() -> ConnectorRequestContext {
    use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
    use novarocks_resource_api::stop::StopSource;

    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        OperationIdentity::Statement(ConnectorIdentity::new("lake", vec![]).unwrap()),
    )
    .unwrap()
}

// Exercise the original lookup's private name cache and column selection without remote I/O.
#[tokio::test]
async fn metadata_refusals_publish_only_fixed_reasons() {
    let catalog = catalog(&[
        ("case-insensitive-name-matching", "true"),
        ("decimal-mapping", "STRICT"),
    ]);
    let context = original();
    let lookup = catalog.operation(&context).await.unwrap();
    lookup.cache.lock().unwrap().matching.insert(
        Some("shop".into()),
        Arc::from(["PrivateName".into(), "privatename".into()]),
        catalog.config.names_ttl,
    );
    let ambiguous = lookup
        .resolve(Some("shop"), "privatename")
        .await
        .unwrap_err();
    assert_eq!(ambiguous.kind(), Kind::InvalidRequest);
    assert_eq!(
        ambiguous.public_failure_detail(),
        Some("Ambiguous MySQL identifier")
    );
    let decimal = crate::config::tests::column("decimal", "decimal(40,8)");
    let Err(ignored) = lookup.bind(&[decimal]) else {
        panic!("strict mapping must omit the oversized decimal");
    };
    assert_eq!(ignored.kind(), Kind::Unsupported);
    assert_eq!(
        ignored.public_failure_detail(),
        Some("Table has no supported columns")
    );
}

#[test]
fn login_overrides_keep_positive_and_negative_cache_entries_in_the_original_request() {
    use novarocks_connector_types::{LoginOverride, QueryCredentials};

    let catalog = catalog(&[
        ("user-credential-name", "shop_user"),
        ("password-credential-name", "shop_password"),
        ("metadata.cache-ttl", "1m"),
        ("metadata.cache-missing", "true"),
    ]);
    let ttl = catalog.config.cache.definitions;
    let object: Object = ("shop".into(), "cost".into());
    let cached = |context: &ConnectorRequestContext| {
        catalog
            .cache_for(context)
            .lock()
            .unwrap()
            .definitions
            .get(&object, ttl)
    };
    for fields in [
        LoginOverride {
            user: Some("reader".into()),
            password: None,
        },
        LoginOverride {
            user: None,
            password: Some("".into()),
        },
    ] {
        let local = catalog.cache_for(&original());
        local
            .lock()
            .unwrap()
            .definitions
            .insert(object.clone(), Some(Arc::from([])), ttl);
        let selected = QueryCredentials::new(BTreeMap::from([(catalog.handle.clone(), fields)]));
        let context = original().with_query_credentials(selected.clone());
        assert!(cached(&context).is_none());
        catalog
            .cache_for(&context)
            .lock()
            .unwrap()
            .definitions
            .insert(object.clone(), None, ttl);
        let nested = context
            .clone()
            .with_earlier_deadline(Instant::now() + Duration::from_secs(30));
        assert!(matches!(cached(&nested), Some(None)));
        let repeated = original().with_query_credentials(selected);
        assert!(cached(&repeated).is_none());
        assert!(matches!(cached(&original()), Some(Some(_))));
        catalog.invalidate(&context);
        assert!(cached(&context).is_none());
        assert!(cached(&original()).is_none());
    }
}
