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
//! Retained value encoding shared by BY and top-N extrema. The enclosing
//! state supplies each value's SQL declaration, including nested children.
use allocator_api2::vec::Vec as HostVec;
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::{
    self as scalar, ScalarStateAllocator, ScalarWork, TrackedAggScalarValue as Value,
};
use novarocks_functions::kernel_control::internal;
use novarocks_scalar_types::{
    TemporalCarrier, TemporalType, TemporalValue, ValueKind, ValueLogicalType, ValueTypeRef,
};

mod source_failure;
pub(crate) use source_failure::malformed;
#[cfg(test)]
mod tests;

/// A fallible writer for host-allocated aggregate state bytes.
pub trait EncodeBuffer {
    fn push(&mut self, byte: u8) -> Result<(), KernelFailure>;
    fn append(&mut self, bytes: &[u8], work: &mut ScalarWork<'_, '_>) -> Result<(), KernelFailure>;
}

pub(super) struct HostBuffer(pub(super) HostVec<u8, HostAggregateAllocator>);
impl EncodeBuffer for HostBuffer {
    fn push(&mut self, byte: u8) -> Result<(), KernelFailure> {
        self.0
            .try_reserve(1)
            .map_err(|_| self.0.allocator().take_failure())?;
        self.0.push(byte);
        Ok(())
    }
    fn append(&mut self, bytes: &[u8], work: &mut ScalarWork<'_, '_>) -> Result<(), KernelFailure> {
        work.flush()?;
        self.0
            .try_reserve(bytes.len())
            .map_err(|_| self.0.allocator().take_failure())?;
        work.flush()?;
        for byte in bytes {
            work.step()?;
            self.0.push(*byte);
        }
        Ok(())
    }
}

pub(crate) fn encode_value<A: ScalarStateAllocator, B: EncodeBuffer>(
    value: &Value<A>,
    output: &mut B,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    work.step()?;
    match value {
        Value::Bool(value) => {
            output.push(1)?;
            output.push(*value as u8)?;
        }
        Value::Int64(value) => {
            output.push(2)?;
            output.append(&value.to_le_bytes(), work)?;
        }
        Value::Float64(value) => {
            output.push(3)?;
            output.append(&value.to_bits().to_le_bytes(), work)?;
        }
        Value::Utf8(value) => {
            output.push(4)?;
            let len = source_failure::encoded_len(source_failure::ValueLength::Utf8, value.len())?;
            output.append(&len.to_le_bytes(), work)?;
            output.append(value, work)?;
        }
        Value::Date32(value) => {
            output.push(5)?;
            output.append(&value.to_le_bytes(), work)?;
        }
        Value::Timestamp(value) => {
            output.push(6)?;
            output.append(&value.to_le_bytes(), work)?;
        }
        Value::Decimal128(value) => {
            output.push(7)?;
            output.append(&value.to_le_bytes(), work)?;
        }
        Value::Struct(values) => {
            output.push(8)?;
            let len =
                source_failure::encoded_len(source_failure::ValueLength::Struct, values.len())?;
            output.append(&len.to_le_bytes(), work)?;
            for value in values {
                encode_optional(value, output, work)?;
            }
        }
        Value::Map(entries) => {
            output.push(9)?;
            let len = source_failure::encoded_len(source_failure::ValueLength::Map, entries.len())?;
            output.append(&len.to_le_bytes(), work)?;
            for (key, value) in entries {
                encode_optional(key, output, work)?;
                encode_optional(value, output, work)?;
            }
        }
        Value::List(values) => {
            output.push(10)?;
            let len = source_failure::encoded_len(source_failure::ValueLength::List, values.len())?;
            output.append(&len.to_le_bytes(), work)?;
            for value in values {
                encode_optional(value, output, work)?;
            }
        }
        Value::Decimal256(value) => {
            output.push(11)?;
            output.append(&value.to_le_bytes(), work)?;
        }
        Value::Binary(value) => {
            output.push(12)?;
            let len =
                source_failure::encoded_len(source_failure::ValueLength::Binary, value.len())?;
            output.append(&len.to_le_bytes(), work)?;
            output.append(value, work)?;
        }
        Value::Temporal(ty, value) => {
            output.push(13)?;
            // Equality keys discard the zone. Transfer the original carrier.
            match value
                .to_carrier(*ty)
                .map_err(|_| scalar::temporal_scalar_contract())?
            {
                TemporalCarrier::I32(v) => output.append(&v.to_le_bytes(), work)?,
                TemporalCarrier::I64(v) | TemporalCarrier::TimestampMicros(v) => {
                    output.append(&v.to_le_bytes(), work)?
                }
                TemporalCarrier::ZonedTime(bytes) => output.append(&bytes, work)?,
                TemporalCarrier::Wide(bytes) => output.append(&bytes, work)?,
                TemporalCarrier::ZonedTimestamp(bytes) => output.append(&bytes, work)?,
            }
        }
    }
    Ok(())
}

pub(crate) fn encode_optional<A: ScalarStateAllocator, B: EncodeBuffer>(
    value: &Option<Value<A>>,
    output: &mut B,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    work.step()?;
    match value {
        Some(value) => {
            output.push(1)?;
            encode_value(value, output, work)
        }
        None => {
            output.push(0)?;
            Ok(())
        }
    }
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], KernelFailure> {
    let (head, rest) = input
        .split_at_checked(len)
        .ok_or_else(|| malformed("truncated aggregate state value"))?;
    *input = rest;
    Ok(head)
}

fn fixed<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], KernelFailure> {
    let (head, rest) = input
        .split_first_chunk::<N>()
        .ok_or_else(|| malformed("truncated aggregate state value"))?;
    *input = rest;
    Ok(*head)
}

fn count(input: &mut &[u8], minimum_width: usize) -> Result<usize, KernelFailure> {
    let len = u32::from_le_bytes(fixed(input)?) as usize;
    // Each child needs a null flag. Reject impossible extents before reserving.
    if len > input.len() / minimum_width {
        return Err(malformed(
            "aggregate state length exceeds the remaining bytes",
        ));
    }
    Ok(len)
}

fn temporal(input: &mut &[u8], ty: TemporalType) -> Result<TemporalValue, KernelFailure> {
    match ty.carrier() {
        DataType::Int32 => TemporalValue::from_i32_carrier(ty, i32::from_le_bytes(fixed(input)?)),
        DataType::Int64 | DataType::Timestamp(..) => {
            TemporalValue::from_i64_carrier(ty, i64::from_le_bytes(fixed(input)?))
        }
        DataType::FixedSizeBinary(width) => {
            TemporalValue::from_fixed_carrier(ty, take(input, width as usize)?)
        }
        _ => return Err(scalar::temporal_scalar_contract()),
    }
    .map_err(|cause| malformed(format_args!("invalid aggregate temporal state: {cause}")))
}

pub(crate) fn decode_optional<A: ScalarStateAllocator>(
    input: &mut &[u8],
    ty: &ValueTypeRef,
    allocator: &A,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Option<Value<A>>, KernelFailure> {
    work.step()?;
    match fixed::<1>(input)?[0] {
        0 if ty.nullable() => Ok(None),
        0 => Err(internal("required aggregate state value is null")),
        1 => decode_value(input, ty, allocator, work).map(Some),
        _ => Err(malformed("invalid aggregate state null flag")),
    }
}

fn binary_value(kind: &ValueKind) -> bool {
    match kind {
        ValueKind::Binary | ValueKind::Scalar(DataType::FixedSizeBinary(_)) => true,
        ValueKind::Nominal(domain) => {
            domain.validate_carrier(&DataType::Binary).is_ok()
                || domain.validate_carrier(&DataType::LargeBinary).is_ok()
        }
        _ => false,
    }
}

pub(crate) fn decode_value<A: ScalarStateAllocator>(
    input: &mut &[u8],
    ty: &ValueTypeRef,
    allocator: &A,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Value<A>, KernelFailure> {
    use DataType as D;
    use ValueKind as K;
    use ValueLogicalType as L;
    work.step()?;
    // A recursive call must descend into the frozen SQL type. The byte stream
    // cannot introduce a deeper structure or a different child declaration.
    let tag = fixed::<1>(input)?[0];
    Ok(match (tag, ty.kind()) {
        (1, K::Scalar(D::Boolean)) => match fixed::<1>(input)?[0] {
            0 => Value::Bool(false),
            1 => Value::Bool(true),
            _ => return Err(malformed("invalid aggregate state boolean")),
        },
        (2, K::Scalar(D::Int8 | D::Int16 | D::Int32 | D::Int64) | K::Nominal(L::Color)) => {
            Value::Int64(i64::from_le_bytes(fixed(input)?))
        }
        (3, K::Scalar(D::Float32 | D::Float64)) => {
            Value::Float64(f64::from_le_bytes(fixed(input)?))
        }
        (4, K::String | K::BoundedCharacter(_)) => {
            let len = count(input, 1)?;
            let bytes = take(input, len)?;
            let value = scalar::scalar_bytes(allocator.clone(), bytes, work)?;
            for _ in &value {
                work.step()?;
            }
            work.flush()?;
            std::str::from_utf8(&value).map_err(source_failure::utf8)?;
            Value::Utf8(scalar::ScalarSlice::from_exact(value))
        }
        (5, K::Scalar(D::Date32)) => Value::Date32(i32::from_le_bytes(fixed(input)?)),
        (6, K::Scalar(D::Timestamp(..))) => Value::Timestamp(i64::from_le_bytes(fixed(input)?)),
        (
            7,
            K::Scalar(D::Decimal128(..) | D::FixedSizeBinary(16))
            | K::Nominal(L::LargeInt | L::Uuid | L::IpAddress),
        ) => Value::Decimal128(i128::from_le_bytes(fixed(input)?)),
        (8, K::Struct(fields)) => {
            let len = count(input, 1)?;
            if fields.len() != len {
                return Err(malformed(
                    "aggregate state row width differs from its declaration",
                ));
            }
            let mut values = scalar::aggregate_vec_with_capacity(
                allocator,
                len,
                "reserve tracked aggregate struct decode",
                work,
            )?;
            for field in fields {
                values.push(decode_optional(input, field.value_type(), allocator, work)?);
            }
            Value::Struct(scalar::ScalarSlice::from_exact(values))
        }
        (9, K::Map { key, value }) => {
            let len = count(input, 2)?;
            let mut entries = scalar::aggregate_vec_with_capacity(
                allocator,
                len,
                "reserve tracked aggregate map decode",
                work,
            )?;
            for _ in 0..len {
                entries.push((
                    decode_optional(input, key, allocator, work)?,
                    decode_optional(input, value, allocator, work)?,
                ));
            }
            Value::Map(scalar::ScalarSlice::from_exact(entries))
        }
        (10, K::List(item) | K::FixedSizeList { item, .. }) => {
            let len = count(input, 1)?;
            if matches!(ty.kind(), K::FixedSizeList {length, ..} if *length as usize != len) {
                return Err(malformed(
                    "aggregate state array length differs from its declaration",
                ));
            }
            let mut values = scalar::aggregate_vec_with_capacity(
                allocator,
                len,
                "reserve tracked aggregate list decode",
                work,
            )?;
            for _ in 0..len {
                values.push(decode_optional(input, item, allocator, work)?);
            }
            Value::List(scalar::ScalarSlice::from_exact(values))
        }
        (11, K::Scalar(D::Decimal256(..))) => Value::Decimal256(i256::from_le_bytes(fixed(input)?)),
        (12, kind) if binary_value(kind) => {
            let len = count(input, 1)?;
            if matches!(ty.kind(), K::Scalar(D::FixedSizeBinary(width)) if *width == 16 || *width as usize != len)
            {
                return Err(malformed(
                    "aggregate state bytes differ from their fixed width",
                ));
            }
            Value::Binary(scalar::ScalarSlice::from_exact(scalar::scalar_bytes(
                allocator.clone(),
                take(input, len)?,
                work,
            )?))
        }
        (13, K::Temporal(ty)) => Value::Temporal(*ty, temporal(input, *ty)?),
        (1..=13, _) => {
            return Err(internal(
                "aggregate state tag differs from its declared type",
            ));
        }
        _ => return Err(malformed("unknown aggregate state value tag")),
    })
}
