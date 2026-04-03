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

//! Ballista MapPartition SO Library
//!
//! This library provides custom business logic for distributed computation.
//! Functions are called by Ballista executors to process data partitions.

use std::slice;

/// Identity function - passes Arrow IPC data through unchanged
///
/// This is useful for testing the distributed computation pipeline.
///
/// # Arguments
/// * `partition_idx` - The partition being processed
/// * `input_data` - Pointer to Arrow IPC input data
/// * `input_len` - Length of input data
/// * `output_data` - Pointer to output buffer
/// * `output_len` - Pointer to output length
///
/// # Returns
/// 0 on success, non-zero on error
#[no_mangle]
pub extern "C" fn identity(
    partition_idx: i32,
    input_data: *const u8,
    input_len: i64,
    output_data: *mut u8,
    output_len: *mut i64,
) -> i32 {
    if input_data.is_null() || output_data.is_null() || output_len.is_null() {
        return -1;
    }

    unsafe {
        let input = slice::from_raw_parts(input_data, input_len as usize);
        let output = slice::from_raw_parts_mut(output_data, input_len as usize);
        output.copy_from_slice(input);
        *output_len = input_len;
    }

    println!("[SO:identity] Partition {} processed {} bytes", partition_idx, input_len);
    0
}

/// Filter function - keeps only rows where c11 > threshold
///
/// This demonstrates a filter operation in the SO library.
/// Note: This is a simplified implementation that passes through
/// data unchanged. A full implementation would parse Arrow IPC,
/// apply the filter, and write new Arrow IPC data.
///
/// # Arguments
/// * `partition_idx` - The partition being processed
/// * `input_data` - Pointer to Arrow IPC input data
/// * `input_len` - Length of input data
/// * `output_data` - Pointer to output buffer
/// * `output_len` - Pointer to output length
///
/// # Returns
/// 0 on success, non-zero on error
#[no_mangle]
pub extern "C" fn filter_c11(
    partition_idx: i32,
    input_data: *const u8,
    input_len: i64,
    output_data: *mut u8,
    output_len: *mut i64,
) -> i32 {
    if input_data.is_null() || output_data.is_null() || output_len.is_null() {
        return -1;
    }

    // For now, pass through - full implementation would filter
    unsafe {
        let input = slice::from_raw_parts(input_data, input_len as usize);
        let output = slice::from_raw_parts_mut(output_data, input_len as usize);
        output.copy_from_slice(input);
        *output_len = input_len;
    }

    println!("[SO:filter_c11] Partition {} processed {} bytes", partition_idx, input_len);
    0
}

/// Transform function - adds a computed column
///
/// This demonstrates adding a new column based on existing data.
/// A full implementation would parse Arrow IPC, add the column,
/// and write new Arrow IPC data.
///
/// # Arguments
/// * `partition_idx` - The partition being processed
/// * `input_data` - Pointer to Arrow IPC input data
/// * `input_len` - Length of input data
/// * `output_data` - Pointer to output buffer
/// * `output_len` - Pointer to output length
///
/// # Returns
/// 0 on success, non-zero on error
#[no_mangle]
pub extern "C" fn add_computed_column(
    partition_idx: i32,
    input_data: *const u8,
    input_len: i64,
    output_data: *mut u8,
    output_len: *mut i64,
) -> i32 {
    if input_data.is_null() || output_data.is_null() || output_len.is_null() {
        return -1;
    }

    // For now, pass through - full implementation would add column
    unsafe {
        let input = slice::from_raw_parts(input_data, input_len as usize);
        let output = slice::from_raw_parts_mut(output_data, input_len as usize);
        output.copy_from_slice(input);
        *output_len = input_len;
    }

    println!("[SO:add_computed_column] Partition {} processed {} bytes", partition_idx, input_len);
    0
}
