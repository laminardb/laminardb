//! A grouped view's sum and count per group, for the CDC tests that compare a view over a
//! changelog with its source.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Int64Type};
use laminar_db::LaminarDB;

/// `group -> (sum, count)`.
pub type Totals = BTreeMap<String, (i64, i64)>;

/// Read `query`, whose columns are a text group, a sum and a count, within `timeout`.
pub async fn read(db: &LaminarDB, query: &str, timeout: Duration) -> Totals {
    let laminar_db::ExecuteResult::Query(mut result) =
        db.execute(query).await.expect("query the view")
    else {
        panic!("expected a query result");
    };
    let batches = tokio::time::timeout(
        timeout,
        result.subscribe_raw().expect("subscribe").read_all(),
    )
    .await
    .expect("the view read in time")
    .expect("read the view");
    let mut totals = Totals::new();
    for batch in &batches {
        let column = |index: usize, kind: &DataType| {
            arrow::compute::cast(batch.column(index), kind).expect("view column type")
        };
        let (groups, sums, counts) = (
            column(0, &DataType::Utf8),
            column(1, &DataType::Int64),
            column(2, &DataType::Int64),
        );
        let (groups, sums, counts) = (
            groups.as_string::<i32>(),
            sums.as_primitive::<Int64Type>(),
            counts.as_primitive::<Int64Type>(),
        );
        for row in 0..batch.num_rows() {
            totals.insert(
                groups.value(row).to_string(),
                (sums.value(row), counts.value(row)),
            );
        }
    }
    totals
}
