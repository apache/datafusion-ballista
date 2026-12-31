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

//! Fixtures shared by tests and benchmarks across the Ballista crates.

pub mod logical_plan_hook;
pub mod tpch;

#[cfg(test)]
pub(crate) fn update_hll_reference(
    sketch: &mut datasketches::hll::HllSketch,
    array: &dyn datafusion::arrow::array::Array,
) -> datafusion::common::Result<()> {
    use datafusion::common::hash_utils::{HLL_RANDOM_STATE, create_hashes};

    let mut hashes = vec![0; array.len()];
    create_hashes([array], &HLL_RANDOM_STATE, &mut hashes)?;
    let nulls = array.logical_nulls();
    for (row, hash) in hashes.into_iter().enumerate() {
        if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)) {
            sketch.update(hash);
        }
    }
    Ok(())
}
