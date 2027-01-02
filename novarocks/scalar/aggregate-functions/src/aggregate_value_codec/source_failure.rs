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
//! State byte validity and representation limits for retained values.
use novarocks_failure_types::{
    BoundedDetail, FailureClass, FailureFact, FailureProjection, FailureReason,
    OuterFailureProjection, RepresentationBoundary, RepresentationFacts, RepresentationLayout,
    domain,
};
use novarocks_functions::KernelFailure;
use std::{error::Error, fmt, num::NonZeroU16};
#[derive(Clone, Copy, Debug)]
pub(super) enum ValueLength {
    Utf8,
    Struct,
    Map,
    List,
    Binary,
}
impl ValueLength {
    fn code(self) -> u16 {
        match self {
            Self::Utf8 => 68,
            Self::Struct => 69,
            Self::Map => 70,
            Self::List => 71,
            Self::Binary => 73,
        }
    }
}
#[derive(Debug)]
enum StateFailure {
    Malformed(BoundedDetail),
    Utf8(std::str::Utf8Error),
    Format {
        kind: ValueLength,
        required: usize,
        source: std::num::TryFromIntError,
    },
}
impl fmt::Display for StateFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(detail) => detail.fmt(f),
            Self::Utf8(source) => source.fmt(f),
            Self::Format { kind, required, .. } => write!(
                f,
                "aggregate {kind:?} length {required} exceeds u32 state encoding"
            ),
        }
    }
}
impl Error for StateFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Utf8(source) => Some(source),
            Self::Format { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl FailureProjection for StateFailure {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Malformed(_) | Self::Utf8(_) => {
                novarocks_functions::DataFailureReason::InvalidEncoding.failure_fact()
            }
            Self::Format { kind, required, .. } => FailureFact::new(
                FailureClass::Representation,
                FailureReason::new(domain::KERNEL, NonZeroU16::new(330).unwrap()),
            )
            .with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::KERNEL,
                    code: NonZeroU16::new(kind.code()).unwrap(),
                },
                required: u64::try_from(*required).ok(),
                extent_limit: Some(u64::from(u32::MAX)),
                representable_prefix: None,
            }),
        }
    }
}
impl OuterFailureProjection for StateFailure {}
pub(crate) fn malformed(detail: impl fmt::Display) -> KernelFailure {
    KernelFailure::from_domain(StateFailure::Malformed(BoundedDetail::truncating_display(
        detail,
    )))
}
pub(super) fn utf8(source: std::str::Utf8Error) -> KernelFailure {
    KernelFailure::from_domain(StateFailure::Utf8(source))
}
pub(super) fn encoded_len(kind: ValueLength, required: usize) -> Result<u32, KernelFailure> {
    u32::try_from(required).map_err(|source| {
        KernelFailure::from_domain(StateFailure::Format {
            kind,
            required,
            source,
        })
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn state_length_words_keep_real_conversion_sources_and_distinct_layouts() {
        for kind in [
            ValueLength::Utf8,
            ValueLength::Struct,
            ValueLength::Map,
            ValueLength::List,
            ValueLength::Binary,
        ] {
            let Ok(limit) = usize::try_from(u32::MAX) else {
                continue;
            };
            assert_eq!(encoded_len(kind, limit).unwrap(), u32::MAX);
            let Some(required) = limit.checked_add(1) else {
                continue;
            };
            let cause = encoded_len(kind, required).unwrap_err();
            let fact = cause.failure_fact();
            assert_eq!(fact.class(), FailureClass::Representation);
            let representation = fact.representation().unwrap();
            assert_eq!(representation.layout.code.get(), kind.code());
            assert_eq!(representation.required, Some(required as u64));
            assert_eq!(representation.extent_limit, Some(u64::from(u32::MAX)));
            assert_eq!(representation.representable_prefix, None);
            let mut source = cause.source();
            let mut real_conversion = false;
            while let Some(actual) = source {
                real_conversion |= actual.is::<std::num::TryFromIntError>();
                source = actual.source();
            }
            assert!(real_conversion);
        }
    }
}
