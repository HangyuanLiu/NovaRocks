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

//! Iceberg display metrics use the same pinned files and registered sketches
//! as planning. Optional counts accumulate across the files reporting them.
use super::*;
use crate::catalog_control::statistics::temporal_bounds::identity_value;
use crate::iceberg::spec::{Literal, PrimitiveLiteral, PrimitiveType, TableMetadata};

pub(super) fn metrics<F: StatisticsFileFacts>(
    metadata: &TableMetadata,
    schema: &crate::iceberg::spec::Schema,
    request: &StatisticsReadRequest,
    files: &[IndexedFile<'_, F>],
    rows: u64,
    has_deletes: bool,
) -> Result<BTreeMap<StatisticsMetric, StatisticsMetricState>, ConnectorError> {
    let mut columns = HashMap::new();
    for field in schema.as_struct().fields() {
        request.context.check_active()?;
        columns.insert(
            field.name.to_ascii_lowercase(),
            column_facts(metadata, field, files, || request.context.check_active())?,
        );
    }
    let mut metrics = BTreeMap::new();
    for metric in request.metrics.metrics() {
        use StatisticsMetric::*;
        let value = match metric {
            RowCount => Some(StatisticsMetricValue::U64(rows)),
            ThetaNdv { .. } => continue,
            DataFileBytes => return Err(invalid("Display statistics cannot request file volume")),
            NullCount { column }
            | AverageSize { column }
            | Minimum { column }
            | Maximum { column } => {
                let facts = columns.get(&column.to_ascii_lowercase());
                facts.and_then(|(nulls, size, lo, hi)| match metric {
                    NullCount { .. } => nulls.map(StatisticsMetricValue::U64),
                    AverageSize { .. } => size
                        .filter(|_| rows > 0)
                        .map(|n| StatisticsMetricValue::F64(n as f64 / rows as f64)),
                    Minimum { .. } => lo.map(StatisticsMetricValue::Coordinate),
                    Maximum { .. } => hi.map(StatisticsMetricValue::Coordinate),
                    _ => unreachable!(),
                })
            }
        };
        let state = match value {
            Some(value) => StatisticsMetricState::Available(StatisticsMetricObservation::new(
                value,
                request.data_version.clone(),
                StatisticsMetricSource::CurrentManifest,
                if matches!(metric, RowCount) {
                    manifest_numeric_nature(metric, has_deletes)
                } else {
                    StatisticsNumericNature::TwoSidedApproximate
                },
            )),
            None => incomplete("No display metric for this Iceberg column"),
        };
        metrics.insert(metric.clone(), state);
    }
    Ok(metrics)
}

pub(super) fn physical_row_count<F: StatisticsFileFacts>(
    files: &[F],
    mut active: impl FnMut() -> Result<(), ConnectorError>,
) -> Result<u64, ConnectorError> {
    files.iter().try_fold(0u64, |sum, file| {
        active()?;
        let count = count(file.record_count())?
            .ok_or_else(|| corrupt("Iceberg data file is missing its record count"))?;
        sum.checked_add(count)
            .ok_or_else(|| corrupt("Iceberg statistics row count overflow"))
    })
}

fn count(value: Option<i64>) -> Result<Option<u64>, ConnectorError> {
    value
        .map(|value| {
            u64::try_from(value).map_err(|_| corrupt("Iceberg statistics contain a negative count"))
        })
        .transpose()
}
fn add(sum: &mut Option<u64>, value: Option<u64>) -> Result<(), ConnectorError> {
    if let Some(value) = value {
        *sum = Some(
            sum.unwrap_or(0)
                .checked_add(value)
                .ok_or_else(|| corrupt("Iceberg column statistics count overflow"))?,
        );
    }
    Ok(())
}
pub(super) type ColumnFacts = (Option<u64>, Option<u64>, Option<f64>, Option<f64>);
pub(super) fn column_facts<F: StatisticsFileFacts>(
    metadata: &TableMetadata,
    field: &crate::iceberg::spec::NestedField,
    files: &[IndexedFile<'_, F>],
    mut active: impl FnMut() -> Result<(), ConnectorError>,
) -> Result<ColumnFacts, ConnectorError> {
    let Type::Primitive(primitive) = field.field_type.as_ref() else {
        return Ok((None, None, None, None));
    };
    let mut nulls = None;
    let mut size = None;
    let temporal = TemporalTarget::new(metadata, primitive);
    let mut lower = None::<f64>;
    let mut upper = None::<f64>;
    let mut missing_lower = false;
    let mut missing_upper = false;
    for file in files {
        active()?;
        let rows = count(file.facts.record_count())?
            .ok_or_else(|| corrupt("Iceberg data file is missing its record count"))?;
        let stats = file.column_stats(field.id);
        let identity = identity_value(metadata, file.facts, field.id)?;
        let file_nulls = count(stats.and_then(|stats| stats.null_count))?.or_else(|| {
            identity
                .is_some_and(|value| value.is_none())
                .then_some(rows)
        });
        add(&mut nulls, file_nulls)?;
        add(&mut size, count(stats.and_then(|stats| stats.column_size))?)?;
        if file_nulls == Some(rows) {
            continue;
        }
        let (file_lower, file_upper) = if let Some(target) = &temporal {
            let display = |ticks: i64| display_ticks(ticks, primitive);
            (
                target
                    .bound(file.facts, field.id, true, identity)?
                    .map(display),
                target
                    .bound(file.facts, field.id, false, identity)?
                    .map(display),
            )
        } else {
            let identity_bound = identity.flatten().and_then(|literal| match literal {
                Literal::Primitive(value) => primitive_bound(
                    &crate::manifest::partition_types::resolved_partition_primitive(
                        value, primitive,
                    ),
                    primitive,
                ),
                _ => None,
            });
            let file_lower = bound(
                stats.and_then(|stats| stats.lower_bound.as_deref()),
                primitive,
            )?
            .or(identity_bound);
            let file_upper = bound(
                stats.and_then(|stats| stats.upper_bound.as_deref()),
                primitive,
            )?
            .or(identity_bound);
            (file_lower, file_upper)
        };
        match file_lower {
            Some(value) => lower = Some(lower.map_or(value, |current| current.min(value))),
            None => missing_lower = true,
        }
        match file_upper {
            Some(value) => upper = Some(upper.map_or(value, |current| current.max(value))),
            None => missing_upper = true,
        }
    }
    Ok((
        nulls,
        size,
        (!missing_lower).then_some(lower).flatten(),
        (!missing_upper).then_some(upper).flatten(),
    ))
}

pub(super) fn bound(
    bytes: Option<&[u8]>,
    primitive: &PrimitiveType,
) -> Result<Option<f64>, ConnectorError> {
    if matches!(
        primitive,
        PrimitiveType::String
            | PrimitiveType::Binary
            | PrimitiveType::Fixed(_)
            | PrimitiveType::Uuid
            | PrimitiveType::Time
    ) {
        return Ok(None);
    }
    bytes
        .map(|bytes| {
            let value = crate::iceberg::spec::Datum::try_from_bytes(bytes, primitive.clone())
                .map_err(|error| corrupt(error.to_string()))?;
            Ok(primitive_bound(value.literal(), primitive))
        })
        .transpose()
        .map(Option::flatten)
}
// SHOW exposes microseconds on the local timeline and milliseconds on
// the zoned timeline. The optimizer retains the full declared precision.
fn display_ticks(ticks: i64, primitive: &PrimitiveType) -> f64 {
    match primitive {
        PrimitiveType::TimestampNs | PrimitiveType::Timestamptz => ticks.div_euclid(1_000) as f64,
        PrimitiveType::TimestamptzNs => ticks.div_euclid(1_000_000) as f64,
        _ => ticks as f64,
    }
}

pub(super) fn primitive_bound(value: &PrimitiveLiteral, primitive: &PrimitiveType) -> Option<f64> {
    let value = match (value, primitive) {
        (PrimitiveLiteral::Boolean(value), PrimitiveType::Boolean) => f64::from(u8::from(*value)),
        (PrimitiveLiteral::Int(value), PrimitiveType::Int | PrimitiveType::Date) => {
            f64::from(*value)
        }
        (
            PrimitiveLiteral::Long(value),
            PrimitiveType::Long
            | PrimitiveType::Timestamp
            | PrimitiveType::TimestampNs
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestamptzNs,
        ) => display_ticks(*value, primitive),
        (PrimitiveLiteral::Float(value), PrimitiveType::Float) => f64::from(value.0),
        (PrimitiveLiteral::Double(value), PrimitiveType::Double) => value.0,
        (PrimitiveLiteral::Int128(value), PrimitiveType::Decimal { scale, .. }) => {
            format!("{value}e-{scale}").parse().ok()?
        }
        _ => return None,
    };
    value.is_finite().then_some(value)
}

#[cfg(test)]
#[path = "summary/tests.rs"]
mod tests;
