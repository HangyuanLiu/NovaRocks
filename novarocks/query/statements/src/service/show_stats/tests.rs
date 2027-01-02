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

//! Pure input vectors protect the Trino normalization and formatting contract.
//! The oracle is Trino 484's captured A03/A07/E03/F03/F06/F09/X04/X06/X10
//! results, not a candidate output. These local tests need no external fixture.
use super::*;
#[test]
fn captured_bound_spellings_are_exact() {
    for (kind, value, expected) in [
        (Kind::Integer, 1.0, "1"),
        (
            Kind::Integer,
            9007199254740993u64 as f64,
            "9007199254740992",
        ),
        (Kind::Double, 1.5, "1.5"),
        (Kind::Double, 1e-5, "1.0E-5"),
        (Kind::Double, 12345678.9, "1.23456789E7"),
        (Kind::Decimal { scale: 2 }, 1.25, "1.25"),
        (Kind::Decimal { scale: 1 }, 2.5, "2.5"),
        (Kind::Decimal { scale: 4 }, -0.0001, "-1.0E-4"),
        (Kind::Decimal { scale: 4 }, 12345678.9012, "1.23456789012E7"),
        (
            Kind::Decimal { scale: 2 },
            1234567890123456800.0,
            "1.2345678901234568E18",
        ),
        (Kind::Real, 1.5, "1.5"),
        (Kind::Real, f64::from(3.4e10f32), "3.4E10"),
        (Kind::Boolean, 0.0, "false"),
        (Kind::Boolean, 1.0, "true"),
        (Kind::Date, 20454.0, "2026-01-01"),
        (
            Kind::Timestamp {
                precision: 6,
                with_time_zone: false,
            },
            1767323045123456.0,
            "2026-01-02 03:04:05.123456",
        ),
        (
            Kind::Timestamp {
                precision: 6,
                with_time_zone: true,
            },
            1767326400123.0,
            "2026-01-02 04:00:00.123 UTC",
        ),
    ] {
        assert_eq!(
            render_bound(kind, value).unwrap().as_deref(),
            Some(expected),
            "{kind:?} {value}"
        );
    }
    assert_eq!(java_round(-1.5), -1);
    assert_eq!(java_round(-1.6), -2);
}
#[test]
fn result_has_seven_typed_columns_and_a_last_summary_row() {
    let value = novarocks_sql::compiler::SqlColumnEstimates {
        name: "k".into(),
        value_type: FunctionValueType::new(DataType::Int64, true),
        data_size: None,
        ndv: Some(3.),
        null_fraction: Some(0.),
        low: Some(1.),
        high: Some(3.),
    };
    use crate::api::LocalColumnKind;
    use crate::cancellation::deadlines::StatementService;
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowClass;
    use novarocks_result_render::RenderTurnStatus;
    use novarocks_result_types::ClientPresentationFamily;

    let host = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

    host.admission.open();
    let (root, window) = host.test_window(ResultWindowClass::Local);
    let window = window.retain_alias();
    let producer = LocalResultProducer::try_new_with_error(
        &root.statement.clone(),
        window.clone(),
        ClientPresentationFamily::TrinoJson(Default::default()),
    )
    .unwrap();
    let result = render_local(
        producer,
        &SqlOutputEstimates {
            row_count: Some(4.5),
            columns: vec![value],
        },
    )
    .unwrap();
    assert_eq!(result.row_count(), 2);
    assert_eq!(
        result
            .columns()
            .map(|field| (field.name, field.kind))
            .collect::<Vec<_>>(),
        vec![
            ("column_name", LocalColumnKind::Utf8),
            ("data_size", LocalColumnKind::Float64),
            ("distinct_values_count", LocalColumnKind::Float64),
            ("nulls_fraction", LocalColumnKind::Float64),
            ("row_count", LocalColumnKind::Float64),
            ("low_value", LocalColumnKind::Utf8),
            ("high_value", LocalColumnKind::Utf8),
        ],
    );
    let mut cursor = result.into_cursor();
    let mut bytes = [0u8; 512];
    let turn = cursor.step(&mut bytes).unwrap();
    assert_eq!(turn.status, RenderTurnStatus::InputComplete);
    let mut bytes = &bytes[..turn.emitted_bytes];
    let mut rows = Vec::new();
    while !bytes.is_empty() {
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        rows.push(serde_json::from_slice::<serde_json::Value>(&bytes[4..4 + len]).unwrap());
        bytes = &bytes[4 + len..];
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_str(), Some("k"));
    assert!(rows[0][4].is_null());
    assert_eq!(rows[1][4].as_f64(), Some(4.5));
    for ordinal in [0, 1, 2, 3, 5, 6] {
        assert!(rows[1][ordinal].is_null());
    }
    drop(cursor);
    assert_eq!(window.retained_payload_bytes(), 0);
    root.statement.settle();
}

#[test]
fn calendar_formatting_preserves_the_actual_date_and_timestamp_carrier_ranges() {
    // Independent expectations use java.time.LocalDate.ofEpochDay and
    // LocalDateTime.ofEpochSecond, formatted with uuuu-MM-dd HH:mm:ss.SSSSSS.
    for (days, expected) in [
        (0, "1970-01-01"),
        (-719528, "0000-01-01"),
        (2932897, "+10000-01-01"),
        (i64::from(i32::MIN), "-5877641-06-23"),
        (i64::from(i32::MAX), "+5881580-07-11"),
    ] {
        assert_eq!(calendar_date(days), expected);
    }
    assert_eq!(
        render_bound(
            Kind::Timestamp {
                precision: 6,
                with_time_zone: false
            },
            i64::MIN as f64
        )
        .unwrap()
        .as_deref(),
        Some("-290308-12-21 19:59:05.224192")
    );
    assert_eq!(
        render_bound(
            Kind::Timestamp {
                precision: 6,
                with_time_zone: false
            },
            i64::MAX as f64
        )
        .unwrap()
        .as_deref(),
        Some("+294247-01-10 04:00:54.775807")
    );
}
