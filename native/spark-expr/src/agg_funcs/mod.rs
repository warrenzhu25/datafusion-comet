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

use arrow::array::{Array, ArrayRef};
use arrow::compute::concat;
use arrow::error::ArrowError;
use arrow::row::{Row, RowConverter};
use datafusion::common::{internal_datafusion_err, Result};

mod approx_percentile;
mod avg;
mod avg_decimal;
mod collect;
mod correlation;
mod covariance;
mod hll_plus_plus;
mod hll_plus_plus_const;
mod hll_sketch;
mod hll_sketch_agg;
mod hll_union_agg;
mod list_agg;
mod max_min_by;
mod min_max;
mod min_max_struct;
mod mode;
mod percentile;
mod pivot_first;
mod quantile_summaries;
mod regr;
mod stddev;
mod sum_decimal;
mod sum_int;
mod variance;
mod welford;

pub use approx_percentile::ApproxPercentile;
pub use avg::Avg;
pub use avg_decimal::AvgDecimal;
pub use collect::{CometCollectList, CometCollectSet};
pub use correlation::Correlation;
pub use covariance::Covariance;
pub use hll_plus_plus::{hllpp_precision, HllPlusPlus};
pub use hll_sketch::{estimate_from_bytes, SparkHllSketch, SparkHllUnion};
pub use hll_sketch_agg::HllSketchAgg;
pub use hll_union_agg::HllUnionAgg;
pub use list_agg::SparkListAgg;
pub use max_min_by::MaxMinBy;
pub use min_max::SparkMinMax;
pub use min_max_struct::SparkStructMinMax;
pub use mode::Mode;
pub use percentile::{SparkPercentile, ZeroOrder};
pub use pivot_first::SparkPivotFirst;
pub use regr::{Regr, RegrType};
pub use stddev::Stddev;
pub use sum_decimal::SumDecimal;
pub use sum_int::SumInteger;
pub use variance::Variance;

/// Maximum byte length of an Arrow 32-bit variable-length array (`Utf8` / `Binary`).
pub(super) const MAX_BYTE_ARRAY_LEN: usize = i32::MAX as usize;

/// Decodes a single-column `RowConverter` stream without panicking inside `arrow-row`
/// when variable-length data exceeds `i32::MAX` bytes.
///
/// A decoded value is never longer than its row-encoded bytes, so decoding in chunks of
/// at most `i32::MAX` encoded bytes keeps every `convert_rows` call in range and lets
/// `arrow::compute::concat` return `ArrowError::OffsetOverflowError` on a real overflow.
pub(super) fn convert_rows_checked<'a>(
    converter: &RowConverter,
    rows: impl IntoIterator<Item = Row<'a>>,
) -> Result<ArrayRef> {
    convert_rows_checked_with_limit(converter, rows, MAX_BYTE_ARRAY_LEN)
}

pub(super) fn convert_rows_checked_with_limit<'a>(
    converter: &RowConverter,
    rows: impl IntoIterator<Item = Row<'a>>,
    max_chunk_bytes: usize,
) -> Result<ArrayRef> {
    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut chunk: Vec<Row<'a>> = Vec::new();
    let mut chunk_bytes: usize = 0;

    for row in rows {
        let row_len = row.as_ref().len();
        if !chunk.is_empty() && chunk_bytes.saturating_add(row_len) > max_chunk_bytes {
            let mut cols = converter.convert_rows(chunk.drain(..))?;
            if cols.is_empty() {
                return Err(internal_datafusion_err!(
                    "RowConverter::convert_rows decoded no columns"
                ));
            }
            chunks.push(cols.swap_remove(0));
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes.saturating_add(row_len);
        chunk.push(row);
    }

    if chunks.is_empty() {
        let cols = converter.convert_rows(chunk)?;
        return cols.into_iter().next().ok_or_else(|| {
            internal_datafusion_err!("RowConverter::convert_rows decoded no columns")
        });
    }

    if !chunk.is_empty() {
        let mut cols = converter.convert_rows(chunk)?;
        if cols.is_empty() {
            return Err(internal_datafusion_err!(
                "RowConverter::convert_rows decoded no columns"
            ));
        }
        chunks.push(cols.swap_remove(0));
    }

    let refs: Vec<&dyn Array> = chunks.iter().map(|a| a.as_ref()).collect();
    Ok(concat(&refs)?)
}

pub(super) fn check_byte_array_len(total_bytes: usize, max_bytes: usize) -> Result<()> {
    if total_bytes > max_bytes {
        return Err(ArrowError::OffsetOverflowError(total_bytes).into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray, StructArray};
    use arrow::datatypes::{DataType, Field, Fields};
    use arrow::row::SortField;
    use datafusion::common::DataFusionError;
    use std::sync::Arc;

    #[test]
    fn convert_rows_checked_splits_chunks_and_matches_direct_decode() -> Result<()> {
        // Variable-length Utf8 with nulls, empty string, and values larger than `max_chunk_bytes`.
        let strings: ArrayRef = Arc::new(StringArray::from(vec![
            Some("hello world"),
            None,
            Some(""),
            Some("a slightly longer string value"),
            Some("x"),
        ]));
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)])?;
        let rows = converter.convert_columns(&[Arc::clone(&strings)])?;

        // Empty input produces an empty array of the converter's type.
        let empty = convert_rows_checked_with_limit(&converter, std::iter::empty(), 8)?;
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.data_type(), &DataType::Utf8);

        // Multiple chunk sizes, including smaller than a single encoded row (1 byte).
        for limit in [1usize, 8, 32, 1024] {
            let decoded = convert_rows_checked_with_limit(&converter, rows.iter(), limit)?;
            assert_eq!(decoded.as_ref(), strings.as_ref());
        }

        // Struct containing a variable-length child column and nulls.
        let fields = Fields::from(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("i", DataType::Int32, true),
        ]);
        let struct_arr: ArrayRef = Arc::new(StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None])),
            ],
            None,
        )?);
        let struct_converter = RowConverter::new(vec![SortField::new(DataType::Struct(fields))])?;
        let struct_rows = struct_converter.convert_columns(&[Arc::clone(&struct_arr)])?;
        let decoded_struct =
            convert_rows_checked_with_limit(&struct_converter, struct_rows.iter(), 1)?;
        assert_eq!(decoded_struct.as_ref(), struct_arr.as_ref());

        Ok(())
    }

    #[test]
    fn check_byte_array_len_returns_offset_overflow_error() {
        assert!(check_byte_array_len(10, 10).is_ok());
        let err = check_byte_array_len(11, 10).unwrap_err();
        assert!(
            matches!(
                err,
                DataFusionError::ArrowError(ref inner, _)
                    if matches!(inner.as_ref(), ArrowError::OffsetOverflowError(11))
            ),
            "expected ArrowError::OffsetOverflowError(11), got {err:?}"
        );
    }
}
