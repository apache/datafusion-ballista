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

//! The minimum and maximum of a shuffle output column, kept by shuffle writers
//! and merged by the scheduler.

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::Accumulator;
use datafusion_proto_common::ScalarValue as ProtoScalarValue;

/// A column's running minimum and maximum.
#[derive(Debug, Clone)]
pub struct ColumnRange {
    min: MinAccumulator,
    max: MaxAccumulator,
}

impl ColumnRange {
    /// An empty range for a column of `data_type`, `None` for the types that
    /// don't get one: strings, binary and floating point among them.
    pub fn new(data_type: &DataType) -> Option<Self> {
        let ranged = data_type.is_integer()
            || matches!(
                data_type,
                DataType::Boolean
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
                    | DataType::Decimal32(_, _)
                    | DataType::Decimal64(_, _)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
            );
        if !ranged {
            return None;
        }
        Self::try_new(data_type).ok()
    }

    /// Adds every value of `array`.
    pub fn update(&mut self, array: &ArrayRef) -> Result<()> {
        self.min.update_batch(std::slice::from_ref(array))?;
        self.max.update_batch(std::slice::from_ref(array))
    }

    /// Folds `other` into this range.
    pub fn merge(&mut self, other: &mut Self) -> Result<()> {
        let (min, max) = other.evaluate()?;
        self.add(&min, &max)
    }

    /// The minimum and maximum, `None` if no value was added.
    pub fn bounds(&mut self) -> Option<(ScalarValue, ScalarValue)> {
        let (min, max) = self.evaluate().ok()?;
        (!min.is_null() && !max.is_null()).then_some((min, max))
    }

    /// The range as the executor reports it. A range with no values reports
    /// typed nulls, so the scheduler can tell it apart from a missing report.
    pub fn to_proto(&mut self) -> Option<(ProtoScalarValue, ProtoScalarValue)> {
        let (min, max) = self.evaluate().ok()?;
        Some(((&min).try_into().ok()?, (&max).try_into().ok()?))
    }

    /// A range restored from [`Self::to_proto`].
    pub fn from_proto(
        min: Option<&ProtoScalarValue>,
        max: Option<&ProtoScalarValue>,
    ) -> Option<Self> {
        let min: ScalarValue = min?.try_into().ok()?;
        let max: ScalarValue = max?.try_into().ok()?;
        let mut range = Self::try_new(&min.data_type()).ok()?;
        range.add(&min, &max).ok()?;
        Some(range)
    }

    fn try_new(data_type: &DataType) -> Result<Self> {
        Ok(Self {
            min: MinAccumulator::try_new(data_type)?,
            max: MaxAccumulator::try_new(data_type)?,
        })
    }

    fn add(&mut self, min: &ScalarValue, max: &ScalarValue) -> Result<()> {
        self.min.update_batch(&[min.to_array()?])?;
        self.max.update_batch(&[max.to_array()?])
    }

    fn evaluate(&mut self) -> Result<(ScalarValue, ScalarValue)> {
        Ok((self.min.evaluate()?, self.max.evaluate()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;
    use std::sync::Arc;

    fn range_of(values: Vec<Option<i32>>) -> ColumnRange {
        let mut range = ColumnRange::new(&DataType::Int32).unwrap();
        range
            .update(&(Arc::new(Int32Array::from(values)) as ArrayRef))
            .unwrap();
        range
    }

    fn int32(value: i32) -> ScalarValue {
        ScalarValue::Int32(Some(value))
    }

    #[test]
    fn only_some_types_get_a_range() {
        for data_type in [DataType::Int32, DataType::UInt64, DataType::Date32] {
            assert!(ColumnRange::new(&data_type).is_some(), "{data_type}");
        }
        for data_type in [DataType::Utf8, DataType::Binary, DataType::Float64] {
            assert!(ColumnRange::new(&data_type).is_none(), "{data_type}");
        }
    }

    #[test]
    fn bounds_skip_nulls_and_merge_widens_them() {
        let mut range = range_of(vec![Some(5), None, Some(10)]);
        range.merge(&mut range_of(vec![Some(-3), Some(7)])).unwrap();
        assert_eq!(range.bounds(), Some((int32(-3), int32(10))));
    }

    #[test]
    fn a_range_without_values_has_no_bounds_but_still_merges() {
        let mut empty = range_of(vec![None]);
        assert_eq!(empty.bounds(), None);
        let mut range = range_of(vec![Some(1), Some(2)]);
        range.merge(&mut empty).unwrap();
        assert_eq!(range.bounds(), Some((int32(1), int32(2))));
    }

    #[test]
    fn round_trips_through_proto() {
        for mut range in [range_of(vec![Some(1), Some(9)]), range_of(vec![None])] {
            let (min, max) = range.to_proto().unwrap();
            let mut restored = ColumnRange::from_proto(Some(&min), Some(&max)).unwrap();
            assert_eq!(restored.bounds(), range.bounds());
        }
        assert!(ColumnRange::from_proto(None, None).is_none());
    }
}
