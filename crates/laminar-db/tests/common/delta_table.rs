//! Reads a local Delta table that a killed pipeline's sink writes.

use std::path::Path;

use arrow::array::RecordBatch;

use super::killed_pipeline::location;

/// The result of `query` over the table at `path`, registered as `t`; empty until the sink
/// created the table.
// The Delta provider takes its storage options as a std `HashMap`.
#[allow(clippy::disallowed_types)]
pub async fn query_table(path: &Path, query: &str) -> Vec<RecordBatch> {
    let ctx = datafusion::prelude::SessionContext::new();
    if laminar_connectors::lakehouse::delta_table_provider::register_delta_table(
        &ctx,
        "t",
        &location(path),
        std::collections::HashMap::new(),
    )
    .await
    .is_err()
    {
        return Vec::new();
    }
    ctx.sql(query)
        .await
        .expect("plan the output scan")
        .collect()
        .await
        .expect("read the output table")
}
