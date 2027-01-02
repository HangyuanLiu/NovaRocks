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

//! The optimizer owns estimates. SHOW STATS reads the chosen root once,
//! matching names by occurrence and evidence by column identity.
use crate::common::OutputColumn;
use crate::compiler::{SqlCompileControl, SqlCompileError};
use crate::optimizer::statistics::{ColumnWidth, GroundedColumn, GroundedRows, Statistics};
use arrow::datatypes::DataType;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, FunctionValueType};
use std::sync::Arc;

#[derive(Debug)]
pub struct SqlOutputEstimates {
    pub row_count: Option<f64>,
    pub columns: Vec<SqlColumnEstimates>,
}

#[derive(Debug)]
pub struct SqlColumnEstimates {
    pub name: Arc<str>,
    pub value_type: FunctionValueType,
    pub data_size: Option<f64>,
    pub ndv: Option<f64>,
    pub null_fraction: Option<f64>,
    pub low: Option<f64>,
    pub high: Option<f64>,
}

/// Trino normalizes discrete ranges before balancing distinct values against
/// the non-null population. An absent count does not invalidate other facts.
fn normalize(
    ty: &FunctionValueType,
    rows: Option<f64>,
    mut facts: GroundedColumn,
) -> GroundedColumn {
    // A published count can predate the current all-NULL snapshot. Without
    // a published count the distinct-value metric stays unknown.
    if rows == Some(0.) || facts.ndv == Some(0.) || (facts.ndv.is_some() && facts.nulls == Some(1.))
    {
        return GroundedColumn {
            ndv: Some(0.),
            nulls: Some(1.),
            bounds: Default::default(),
        };
    }
    let Some(mut distinct) = facts.ndv else {
        return facts;
    };
    if let Some((lo, hi)) = facts.bounds.pair() {
        let width = match ty.data_type() {
            _ if lo == hi => Some(1.),
            DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => {
                Some(((hi - lo) * 10f64.powf(f64::from(*scale)) + 1.).floor())
            }
            ty if ty.is_integer() || matches!(ty, DataType::Date32 | DataType::Boolean) => {
                Some((hi - lo + 1.).floor())
            }
            _ => None,
        };
        if let Some(width) = width {
            distinct = distinct.min(width);
        }
    }
    if let Some(rows) = rows {
        distinct = distinct.min(rows);
        if let Some(nulls) = facts.nulls {
            let non_null = rows * (1. - nulls);
            if distinct > non_null {
                let adjustment = (distinct - non_null) / 2.;
                distinct -= adjustment;
                facts.nulls = Some(1. - (non_null + adjustment) / rows);
            }
        }
    }
    facts.ndv = Some(distinct);
    facts
}

impl SqlOutputEstimates {
    pub(crate) fn from_root(
        root: &Statistics,
        outputs: &[OutputColumn],
        names: &[Option<String>],
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        // A live connector may estimate zero without proving emptiness.
        let rows = match root.grounded_rows {
            GroundedRows::Known(n) => Some(n),
            _ => None,
        };
        let row_count = rows.or_else(|| root.reported_scan_rows.filter(|n| *n == 0.));
        let mut columns = Vec::with_capacity(outputs.len());
        for (ordinal, (output, name)) in outputs.iter().zip(names).enumerate() {
            work.step()?;
            let stat = root.column_statistics.get(&output.column_id);
            let facts = normalize(
                &output.value_type,
                rows,
                stat.map(|c| c.grounded).unwrap_or_default(),
            );
            let data_size = if facts.nulls == Some(1.) {
                Some(0.)
            } else {
                stat.and_then(|column| {
                    column.reported_width_source?;
                    let ColumnWidth::Variable { non_null_average } = column.width else {
                        return None;
                    };
                    Some(non_null_average * rows? * (1. - facts.nulls?))
                })
            };
            columns.push(SqlColumnEstimates {
                name: name
                    .as_deref()
                    .map(Arc::from)
                    .unwrap_or_else(|| format!("_col{ordinal}").into()),
                value_type: output.value_type.clone(),
                data_size,
                ndv: facts.ndv,
                null_fraction: facts.nulls,
                low: facts.bounds.low,
                high: facts.bounds.high,
            });
        }
        work.finish()?;
        Ok(Self { row_count, columns })
    }
}

#[cfg(test)]
mod tests;
