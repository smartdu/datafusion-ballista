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

//! Ballista Distributed MapPartition SO Example
//!
//! This example demonstrates:
//! 1. Reading CSV data in a distributed Ballista cluster
//! 2. Using DataFrame.map_partition_so for custom SO-based computation
//! 3. Writing results back to CSV
//!
//! Prerequisites:
//! 1. Build the SO library: cd examples/map_partition_so && cargo build --release
//! 2. Start Ballista cluster: scheduler and executor(s)
//!
//! Usage:
//!   cargo run --example distributed-map-partition-so

use ballista::prelude::*;
use ballista_examples::test_util;
use datafusion::{
    arrow::datatypes::SchemaRef,
    common::Result,
    execution::SessionStateBuilder,
    prelude::{CsvReadOptions, SessionConfig, SessionContext},
};

#[tokio::main]
async fn main() -> Result<()> {
    // Setup Ballista configuration
    let config = SessionConfig::new_with_ballista()
        .with_target_partitions(4)
        .with_ballista_job_name("Distributed MapPartition SO Example");

    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();

    // Connect to Ballista scheduler
    let ctx = SessionContext::remote_with_state("df://localhost:50050", state).await?;

    // Step 1: Read CSV data
    println!("=== Step 1: Reading CSV data ===");
    let test_data = test_util::examples_test_data();
    let csv_path = format!("{test_data}/aggregate_test_100.csv");

    println!("Input CSV: {}", csv_path);

    // Let DataFusion infer the schema automatically
    ctx.register_csv("test_data", &csv_path, CsvReadOptions::new().has_header(true))
        .await?;

    let df = ctx.table("test_data").await?;

    // Get the inferred schema
    let schema: SchemaRef = df.schema().clone().into();

    println!("Original data (first 5 rows):");
    df.clone().limit(0, Some(5))?.show().await?;

    // Step 2: Apply map_partition_so for distributed computation
    println!("\n=== Step 2: Applying map_partition_so ===");

    // SO library configuration
    // Note: The path needs to be accessible from Ballista executors
    let so_path = "/workspace/datafusion-ballista/examples/map_partition_so/target/release/libballista_map_partition_so.so".to_string();
    let function_name = "identity".to_string();

    // Output schema - for identity function, same as input
    let output_schema = schema.clone();

    println!("SO Library: {}", so_path);
    println!("Function: {}", function_name);
    println!("Partitions: 4");

    // Use DataFrame.map_partition_so for distributed computation
    // This will distribute the SO function across all partitions
    let df_result = df.map_partition_so(
        output_schema,
        so_path,
        function_name,
    ).await?;

    // Collect results locally (map_partition_so already collected data)
    let results = df_result.collect().await?;

    println!("\nResult data:");
    println!("Total batches: {}", results.len());
    
    // Show first batch
    if !results.is_empty() {
        println!("\nFirst batch ({} rows):", results[0].num_rows());
        datafusion::arrow::util::pretty::print_batches(&[results[0].clone()])?;
    }

    // Step 3: Write results to CSV
    println!("\n=== Step 3: Writing results to CSV ===");
    let output_path = "/tmp/ballista_map_partition_result.csv";
    
    // Write results using local context
    let local_ctx = datafusion::prelude::SessionContext::new();
    let schema = results[0].schema();
    let provider = datafusion::datasource::MemTable::try_new(schema, vec![results])?;
    local_ctx.register_table("result", std::sync::Arc::new(provider))?;
    
    let result_df = local_ctx.table("result").await?;
    result_df.write_csv(
        output_path,
        datafusion::dataframe::DataFrameWriteOptions::new(),
        None,
    ).await?;

    println!("Results written to: {}", output_path);

    println!("\n=== Example completed ===");
    println!("This example demonstrated:");
    println!("1. Reading CSV data in distributed Ballista cluster");
    println!("2. Using DataFrame.map_partition_so for custom SO computation");
    println!("3. Writing results back to CSV");

    Ok(())
}
