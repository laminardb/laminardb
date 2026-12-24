//! Sliding-window `CORR`/`COVAR_SAMP`/`COVAR_POP` operator.
//!
//! `DataFusion`'s accumulators for these have no `retract_batch`, so they can't
//! slide natively. This operator recomputes them per window over a bounded buffer
//! using two-pass mean-centered moments, which avoids precision loss at large magnitudes.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Float64Builder, RecordBatch};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;

use laminar_core::serialization::{deserialize_detached_batch, serialize_batch_stream};

use crate::error::DbError;
use crate::operator::ProjectingJoinState;
use crate::operator_graph::{GraphOperator, ManagedStateAccountingSnapshot, OperatorCheckpoint};
use crate::sql_analysis::FRAME_TMP_TABLE;

/// Which bivariate statistic to compute over the sliding frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MomentFn {
    Corr,
    CovarSamp,
    CovarPop,
}

impl MomentFn {
    fn finalize(self, n: f64, cxx: f64, cyy: f64, cxy: f64) -> Option<f64> {
        match self {
            MomentFn::Corr => {
                (n >= 2.0 && cxx > 0.0 && cyy > 0.0).then(|| cxy / (cxx * cyy).sqrt())
            }
            MomentFn::CovarSamp => (n >= 2.0).then_some(cxy / (n - 1.0)),
            MomentFn::CovarPop => (n >= 1.0).then_some(cxy / n),
        }
    }
}

/// Frame config: which statistic, its argument columns, output column, and preceding-row count.
pub(crate) struct MomentFrameConfig {
    pub func: MomentFn,
    pub x_column: String,
    pub y_column: String,
    pub output_column: String,
    pub retain: usize, // max(PRECEDING) — rows to carry across cycles
}

/// Streams a sliding-window bivariate statistic.
pub(crate) struct WindowFrameOperator {
    config: MomentFrameConfig,
    history: Option<RecordBatch>, // newest `config.retain` rows carried across cycles
    history_bytes: usize,
    projection: ProjectingJoinState,
}

impl WindowFrameOperator {
    pub(crate) fn new(
        name: &str,
        config: MomentFrameConfig,
        projection_sql: Arc<str>,
        ctx: SessionContext,
    ) -> Self {
        Self {
            config,
            history: None,
            history_bytes: 0,
            projection: ProjectingJoinState::new(name, ctx, Some(projection_sql), FRAME_TMP_TABLE),
        }
    }

    fn tail(batch: &RecordBatch, n: usize) -> RecordBatch {
        let rows = batch.num_rows();
        if rows <= n {
            batch.clone()
        } else {
            batch.slice(rows - n, n)
        }
    }

    fn f64_column(batch: &RecordBatch, name: &str) -> Result<Float64Array, DbError> {
        let column = batch.column_by_name(name).ok_or_else(|| {
            DbError::InvalidOperation(format!("window frame: argument '{name}' not found"))
        })?;
        let casted = cast(column, &DataType::Float64).map_err(|e| {
            DbError::InvalidOperation(format!(
                "window frame: argument '{name}' is not numeric: {e}"
            ))
        })?;
        Ok(casted
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("cast to Float64 yields a Float64Array")
            .clone())
    }

    fn stat_window(&self, x: &Float64Array, y: &Float64Array, lo: usize, hi: usize) -> Option<f64> {
        let (mut n, mut sx, mut sy) = (0.0_f64, 0.0, 0.0);
        for i in lo..=hi {
            if x.is_null(i) || y.is_null(i) {
                continue;
            }
            n += 1.0;
            sx += x.value(i);
            sy += y.value(i);
        }
        if n < 1.0 {
            return None;
        }
        let (mx, my) = (sx / n, sy / n);
        let (mut cxx, mut cyy, mut cxy) = (0.0_f64, 0.0, 0.0);
        for i in lo..=hi {
            if x.is_null(i) || y.is_null(i) {
                continue;
            }
            let (dx, dy) = (x.value(i) - mx, y.value(i) - my);
            cxx += dx * dx;
            cyy += dy * dy;
            cxy += dx * dy;
        }
        self.config.func.finalize(n, cxx, cyy, cxy)
    }

    fn enrich(&self, new: &RecordBatch, buffer: &RecordBatch) -> Result<RecordBatch, DbError> {
        let x = Self::f64_column(buffer, &self.config.x_column)?;
        let y = Self::f64_column(buffer, &self.config.y_column)?;
        let k = new.num_rows();
        let first_new = buffer.num_rows() - k;

        let mut builder = Float64Builder::with_capacity(k);
        for j in 0..k {
            let hi = first_new + j;
            let lo = hi.saturating_sub(self.config.retain);
            match self.stat_window(&x, &y, lo, hi) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }

        let mut fields: Vec<Field> = new
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(
            &self.config.output_column,
            DataType::Float64,
            true,
        ));
        let mut columns: Vec<ArrayRef> = new.columns().to_vec();
        columns.push(Arc::new(builder.finish()));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| DbError::InvalidOperation(format!("window frame: build output: {e}")))
    }
}

#[async_trait]
impl GraphOperator for WindowFrameOperator {
    fn cluster_capability(&self) -> crate::operator::capability::OperatorCapability {
        crate::operator::capability::OperatorCapability::fixed(
            crate::operator::capability::OperatorImplementation::WindowFrame,
        )
    }

    // A tail slice keeps its whole concatenated buffer alive, and its memory size reports that.
    fn managed_state_accounting(&self) -> Option<ManagedStateAccountingSnapshot> {
        Some(ManagedStateAccountingSnapshot {
            live: self.history_bytes,
            ..ManagedStateAccountingSnapshot::default()
        })
    }

    async fn process(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        _watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        let batches = inputs.first().map_or(&[][..], Vec::as_slice);
        let Some(schema) = batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .map(RecordBatch::schema)
        else {
            return Ok(Vec::new());
        };

        let new = concat_batches(&schema, batches.iter())
            .map_err(|e| DbError::Pipeline(format!("window frame: concat input: {e}")))?;

        let buffer = match &self.history {
            Some(h) => concat_batches(&schema, [h, &new])
                .map_err(|e| DbError::Pipeline(format!("window frame: concat buffer: {e}")))?,
            None => new.clone(),
        };

        let enriched = self.enrich(&new, &buffer)?;
        let next_history = Self::tail(&buffer, self.config.retain);
        let output = self.projection.apply(vec![enriched]).await?;
        self.history_bytes = next_history.get_array_memory_size();
        self.history = Some(next_history);
        Ok(output)
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        let Some(history) = &self.history else {
            return Ok(None);
        };
        let data = serialize_batch_stream(history)
            .map_err(|e| DbError::Pipeline(format!("window frame: checkpoint: {e}")))?;
        Ok(Some(OperatorCheckpoint { data }))
    }

    fn restore(&mut self, checkpoint: OperatorCheckpoint) -> Result<(), DbError> {
        let batch = deserialize_detached_batch(&checkpoint.data)
            .map_err(|e| DbError::Checkpoint(format!("window frame: restore: {e}")))?;
        self.history_bytes = batch.get_array_memory_size();
        self.history = Some(batch);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn batch(buckets: &[i64], x: &[f64], y: &[f64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bucket", DataType::Int64, false),
            Field::new("price", DataType::Float64, false),
            Field::new("sentiment", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(buckets.to_vec())),
                Arc::new(Float64Array::from(x.to_vec())),
                Arc::new(Float64Array::from(y.to_vec())),
            ],
        )
        .unwrap()
    }

    fn operator_with(func: MomentFn, retain: usize) -> WindowFrameOperator {
        // Residual passes the bucket + the appended statistic column through.
        WindowFrameOperator::new(
            "stat_test",
            MomentFrameConfig {
                func,
                x_column: "price".to_string(),
                y_column: "sentiment".to_string(),
                output_column: "stat".to_string(),
                retain,
            },
            Arc::from("SELECT bucket, stat FROM __frame_tmp"),
            laminar_sql::create_session_context(),
        )
    }

    fn last_stat(batches: &[RecordBatch]) -> Option<f64> {
        let b = batches.last().expect("a batch");
        let c = b
            .column_by_name("stat")
            .expect("stat column")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        let i = c.len() - 1;
        (!c.is_null(i)).then(|| c.value(i))
    }

    /// The sliding `CORR` must equal the analytical Pearson coefficient, computed
    /// across the cross-cycle window (rows arrive in two cycles), not per cycle.
    /// x=[1..5], y=[2,4,5,4,5] → r = 6/√60.
    #[tokio::test]
    async fn windowed_corr_matches_analytical_value_across_cycles() {
        let mut op = operator_with(MomentFn::Corr, 30);

        let out1 = op
            .process(
                &[vec![batch(&[1, 2, 3], &[1.0, 2.0, 3.0], &[2.0, 4.0, 5.0])]],
                &[0],
            )
            .await
            .unwrap();
        assert_eq!(out1.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        let out2 = op
            .process(&[vec![batch(&[4, 5], &[4.0, 5.0], &[4.0, 5.0])]], &[0])
            .await
            .unwrap();
        assert_eq!(out2.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

        let expected = 6.0 / 60.0_f64.sqrt();
        let got = last_stat(&out2).expect("correlation present");
        assert!(
            (got - expected).abs() < 1e-9,
            "got {got}, expected {expected}"
        );
    }

    /// The same moments drive the covariance family: for x=[1..5], y=[2,4,5,4,5]
    /// the cross-deviation sum is 6, so population covariance is 6/5, sample 6/4.
    #[tokio::test]
    async fn windowed_covariance_matches_analytical_values() {
        let rows = [vec![batch(
            &[1, 2, 3, 4, 5],
            &[1.0, 2.0, 3.0, 4.0, 5.0],
            &[2.0, 4.0, 5.0, 4.0, 5.0],
        )]];

        let mut pop = operator_with(MomentFn::CovarPop, 30);
        let out = pop.process(&rows, &[0]).await.unwrap();
        assert!((last_stat(&out).unwrap() - 6.0 / 5.0).abs() < 1e-9);

        let mut samp = operator_with(MomentFn::CovarSamp, 30);
        let out = samp.process(&rows, &[0]).await.unwrap();
        assert!((last_stat(&out).unwrap() - 6.0 / 4.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn retained_history_is_charged_through_restore() {
        let mut op = operator_with(MomentFn::Corr, 2);
        assert_eq!(op.managed_state_accounting().unwrap().live, 0);
        op.process(
            &[vec![batch(&[1, 2, 3], &[1.0, 2.0, 3.0], &[2.0, 4.0, 6.0])]],
            &[0],
        )
        .await
        .unwrap();
        let charged = op.managed_state_accounting().unwrap().live;
        assert!(charged > 0);

        let checkpoint = op.checkpoint().unwrap().expect("history present");
        let mut restored = operator_with(MomentFn::Corr, 2);
        restored.restore(checkpoint).unwrap();
        assert!(restored.managed_state_accounting().unwrap().live > 0);
    }

    /// A single point gives no sample statistic (n < 2) — null, not a panic/NaN.
    #[tokio::test]
    async fn single_point_is_null() {
        let mut op = operator_with(MomentFn::Corr, 30);
        let out = op
            .process(&[vec![batch(&[1], &[1.0], &[2.0])]], &[0])
            .await
            .unwrap();
        assert!(last_stat(&out).is_none());
    }

    /// The frame slides: only the last `retain` rows bound a row's window.
    #[tokio::test]
    async fn frame_is_bounded_by_retain() {
        let mut op = operator_with(MomentFn::Corr, 2);
        // Window of the last row = rows {3,4,5} (retain=2 → 2 preceding + current).
        let out = op
            .process(
                &[vec![batch(
                    &[1, 2, 3, 4, 5],
                    &[100.0, 100.0, 1.0, 2.0, 3.0],
                    &[0.0, 0.0, 1.0, 2.0, 3.0],
                )]],
                &[0],
            )
            .await
            .unwrap();
        // Rows 3,4,5 are perfectly correlated → r = 1.0, unaffected by rows 1,2.
        assert!((last_stat(&out).unwrap() - 1.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn projection_failure_does_not_advance_frame_history() {
        let mut op = operator_with(MomentFn::Corr, 2);
        op.process(&[vec![batch(&[1, 2], &[1.0, 2.0], &[2.0, 4.0])]], &[0])
            .await
            .unwrap();

        op.projection = ProjectingJoinState::new(
            "stat_test",
            laminar_sql::create_session_context(),
            Some(Arc::from("SELECT missing FROM __frame_tmp")),
            FRAME_TMP_TABLE,
        );
        let error = op
            .process(&[vec![batch(&[3], &[3.0], &[6.0])]], &[0])
            .await
            .expect_err("invalid residual projection must fail");

        assert!(!error.requires_pipeline_recovery());
        let history = op.history.as_ref().expect("prior history must remain");
        let buckets = history
            .column_by_name("bucket")
            .expect("bucket history")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64 buckets");
        assert_eq!(buckets.values().as_ref(), &[1, 2]);
    }
}
