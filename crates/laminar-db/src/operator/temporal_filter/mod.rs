//! Retracting temporal-filter operator: `WHERE time_col CMP now() ± INTERVAL`
//! as a Z-set changelog (+1 on entry, -1 on age-out). `now()` is the
//! second-floored watermark; aging is event-time driven so silent sources
//! never retract.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;

use crate::engine_metrics::EngineMetrics;
use crate::error::DbError;
use crate::operator_graph::{GraphOperator, ManagedStateAccountingSnapshot, OperatorCheckpoint};
use crate::sql_analysis::TemporalFilterConfig;

/// Live buffer encoded as one Arrow IPC batch.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct TemporalFilterCheckpoint {
    fingerprint: u64,
    last_frontier: i64,
    batch_ipc: Vec<u8>,
}

#[derive(Clone)]
struct BufferedRow {
    batch: Arc<RecordBatch>,
    row_idx: u32,
    batch_slot: u32,
    enter_key: i64,
    exit_key: i64,
}

// Rows of one ingested batch share its allocation, so the whole batch stays charged until its
// last buffered row leaves.
struct BatchCharge {
    rows: u32,
    bytes: usize,
}

// `len` and `batch_bytes` are maintained at every push/remove so the per-cycle buffered-row
// metric and the managed-state accounting are O(1).
struct TfState {
    by_enter: BTreeMap<i64, Vec<BufferedRow>>,
    by_exit: BTreeMap<i64, Vec<BufferedRow>>,
    last_frontier: i64, // i64::MIN = no frontier seen yet
    len: usize,
    batches: Vec<BatchCharge>,
    free_slots: Vec<u32>,
    batch_bytes: usize,
}

impl Default for TfState {
    fn default() -> Self {
        Self {
            by_enter: BTreeMap::new(),
            by_exit: BTreeMap::new(),
            last_frontier: i64::MIN,
            len: 0,
            batches: Vec::new(),
            free_slots: Vec::new(),
            batch_bytes: 0,
        }
    }
}

impl TfState {
    #[inline]
    fn buffered_rows(&self) -> usize {
        self.len
    }
    fn accounted_bytes(&self) -> usize {
        self.batch_bytes
            .saturating_add(self.len.saturating_mul(std::mem::size_of::<BufferedRow>()))
    }
    fn open_batch(&mut self, bytes: usize) -> Result<u32, DbError> {
        let charge = BatchCharge { rows: 0, bytes };
        if let Some(slot) = self.free_slots.pop() {
            self.batches[slot as usize] = charge;
            return Ok(slot);
        }
        let slot = u32::try_from(self.batches.len())
            .map_err(|_| DbError::Pipeline("temporal filter batch roster overflow".into()))?;
        self.batches.push(charge);
        Ok(slot)
    }
    fn close_batch_if_empty(&mut self, slot: u32) {
        if self.batches[slot as usize].rows == 0 {
            self.free_slots.push(slot);
        }
    }
    fn charge(&mut self, slot: u32) {
        let charge = &mut self.batches[slot as usize];
        charge.rows += 1;
        if charge.rows == 1 {
            self.batch_bytes = self.batch_bytes.saturating_add(charge.bytes);
        }
        self.len += 1;
    }
    fn release(&mut self, row: &BufferedRow) {
        let charge = &mut self.batches[row.batch_slot as usize];
        charge.rows -= 1;
        if charge.rows == 0 {
            self.batch_bytes = self.batch_bytes.saturating_sub(charge.bytes);
            self.free_slots.push(row.batch_slot);
        }
        self.len -= 1;
    }
    #[inline]
    fn push_enter(&mut self, key: i64, row: BufferedRow) {
        self.charge(row.batch_slot);
        self.by_enter.entry(key).or_default().push(row);
    }
    #[inline]
    fn push_exit(&mut self, key: i64, row: BufferedRow) {
        self.charge(row.batch_slot);
        self.by_exit.entry(key).or_default().push(row);
    }
    #[inline]
    fn remove_from(map: &mut BTreeMap<i64, Vec<BufferedRow>>, k: i64) -> Vec<BufferedRow> {
        map.remove(&k).unwrap_or_default()
    }
}

fn keys_for(t_ms: i64, cfg: &TemporalFilterConfig) -> (i64, i64) {
    // exit_key: first frontier where the row is no longer a member (lower-bound constraint).
    let exit_key = match cfg.lower {
        Some(b) => {
            let base = t_ms.saturating_sub(b.off_ms);
            if b.strict {
                base
            } else {
                base.saturating_add(1)
            }
        }
        None => i64::MAX,
    };
    // enter_key: first frontier where the row becomes a member (upper-bound constraint).
    let enter_key = match cfg.upper {
        Some(b) => {
            let base = t_ms.saturating_sub(b.off_ms);
            if b.strict {
                base.saturating_add(1)
            } else {
                base
            }
        }
        None => i64::MIN,
    };
    (enter_key, exit_key)
}

fn take_for_schema(
    batch: &RecordBatch,
    indices: &[u32],
    schema: &SchemaRef,
) -> Result<RecordBatch, DbError> {
    let idx_arr = UInt32Array::from(indices.to_vec());
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| arrow::compute::take(c, &idx_arr, None))
        .collect::<Result<_, _>>()
        .map_err(|e| DbError::Pipeline(format!("temporal filter take: {e}")))?;
    RecordBatch::try_new(Arc::clone(schema), cols)
        .map_err(|e| DbError::Pipeline(format!("temporal filter take batch: {e}")))
}

fn take_with_weights(
    batch: &RecordBatch,
    indices: &[u32],
    weights: &[i64],
    output_schema: &SchemaRef,
) -> Result<RecordBatch, DbError> {
    let idx_arr = UInt32Array::from(indices.to_vec());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + 1);
    for col in batch.columns() {
        cols.push(
            arrow::compute::take(col, &idx_arr, None)
                .map_err(|e| DbError::Pipeline(format!("temporal filter take: {e}")))?,
        );
    }
    cols.push(Arc::new(Int64Array::from(weights.to_vec())));
    RecordBatch::try_new(Arc::clone(output_schema), cols)
        .map_err(|e| DbError::Pipeline(format!("temporal filter delta batch: {e}")))
}

fn time_col_to_ms(col: &ArrayRef) -> Result<Vec<Option<i64>>, DbError> {
    macro_rules! map_ts {
        ($arr:ty, $f:expr) => {{
            let a = col
                .as_any()
                .downcast_ref::<$arr>()
                .ok_or_else(|| DbError::Pipeline("temporal filter: time column downcast".into()))?;
            #[allow(clippy::redundant_closure_call)]
            Ok(a.iter().map(|v| v.map($f)).collect())
        }};
    }
    match col.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            map_ts!(TimestampNanosecondArray, |v: i64| v.div_euclid(1_000_000))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            map_ts!(TimestampMicrosecondArray, |v: i64| v.div_euclid(1_000))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            map_ts!(TimestampMillisecondArray, |v: i64| v)
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            map_ts!(TimestampSecondArray, |v: i64| v.saturating_mul(1_000))
        }
        // Epoch milliseconds, consistent with the engine's watermark unit.
        DataType::Int64 => map_ts!(Int64Array, |v: i64| v),
        other => Err(DbError::Unsupported(format!(
            "[LDB-1001] retracting temporal filter time column has unsupported \
             type {other:?}; expected a TIMESTAMP or INT64 (epoch-ms) column"
        ))),
    }
}

pub(crate) struct TemporalFilterOperator {
    op_name: Arc<str>,
    sql: String,
    cfg: TemporalFilterConfig,
    input_schema: Option<SchemaRef>,
    // May be set early by `restore` before the first batch arrives.
    row_schema: Option<SchemaRef>,
    output_schema: Option<SchemaRef>,
    proj_indices: Vec<usize>, // empty for SELECT *
    time_idx: usize,
    state: TfState,
    prom: Option<Arc<EngineMetrics>>,
}

impl TemporalFilterOperator {
    pub(crate) fn new(
        name: &str,
        sql: &str,
        cfg: TemporalFilterConfig,
        prom: Option<Arc<EngineMetrics>>,
    ) -> Self {
        Self {
            op_name: Arc::from(name),
            sql: sql.to_string(),
            cfg,
            input_schema: None,
            row_schema: None,
            output_schema: None,
            proj_indices: Vec::new(),
            time_idx: usize::MAX,
            state: TfState::default(),
            prom,
        }
    }

    // Matches the floor in `apply_dynamic_now_filter`.
    fn floor_frontier(wm_ms: i64) -> i64 {
        wm_ms.div_euclid(1000).saturating_mul(1000)
    }

    fn resolve_schema(&mut self, batch: &RecordBatch) -> Result<(), DbError> {
        if self.input_schema.is_some() {
            return Ok(());
        }
        let schema = batch.schema();
        let col_idx = |name: &str| -> Option<usize> {
            schema
                .fields()
                .iter()
                .position(|f| f.name() == name)
                .or_else(|| {
                    schema
                        .fields()
                        .iter()
                        .position(|f| f.name().eq_ignore_ascii_case(name))
                })
        };
        self.time_idx = col_idx(&self.cfg.time_col).ok_or_else(|| {
            DbError::Unsupported(format!(
                "[LDB-1001] retracting temporal filter time column `{}` not \
                 found in source `{}`",
                self.cfg.time_col, self.cfg.source_table
            ))
        })?;
        self.proj_indices = if self.cfg.proj_cols.is_empty() {
            (0..schema.fields().len()).collect()
        } else {
            let mut idx = Vec::with_capacity(self.cfg.proj_cols.len());
            for name in &self.cfg.proj_cols {
                idx.push(col_idx(name).ok_or_else(|| {
                    DbError::Unsupported(format!(
                        "[LDB-1001] retracting temporal filter projected column \
                         `{name}` not found in source `{}`",
                        self.cfg.source_table
                    ))
                })?);
            }
            idx
        };
        let live_row_fields: Vec<Field> = self
            .proj_indices
            .iter()
            .map(|&i| schema.field(i).clone())
            .collect();
        if let Some(saved) = &self.row_schema {
            // Shape must match the restored checkpoint's columns so old and new rows are compatible.
            if saved.fields() != &live_row_fields.clone().into() {
                return Err(DbError::Pipeline(format!(
                    "[LDB-1001] temporal filter '{}' source schema diverged \
                     from checkpoint: saved={:?} live={:?}",
                    self.op_name,
                    saved.fields(),
                    live_row_fields,
                )));
            }
        } else {
            let mut out_fields = live_row_fields.clone();
            out_fields.push(Field::new(
                crate::aggregate_state::WEIGHT_COLUMN,
                DataType::Int64,
                false,
            ));
            self.row_schema = Some(Arc::new(Schema::new(live_row_fields)));
            self.output_schema = Some(Arc::new(Schema::new(out_fields)));
        }
        self.input_schema = Some(schema);
        Ok(())
    }

    fn output_schema(&self) -> Result<&SchemaRef, DbError> {
        self.output_schema.as_ref().ok_or_else(|| {
            DbError::Pipeline(format!(
                "[LDB-1001] temporal filter '{}' schema unresolved",
                self.op_name
            ))
        })
    }

    fn fingerprint(&self) -> Result<u64, DbError> {
        let schema = self.output_schema()?;
        Ok(crate::aggregate_state::query_fingerprint(&self.sql, schema))
    }

    fn build_delta(
        &self,
        retracts: &[BufferedRow],
        inserts: &[BufferedRow],
    ) -> Result<Vec<RecordBatch>, DbError> {
        if retracts.is_empty() && inserts.is_empty() {
            return Ok(Vec::new());
        }
        let schema = self.output_schema()?;
        let mut out_batches = Vec::new();
        let mut cur_batch: Option<Arc<RecordBatch>> = None;
        let mut cur_idx: Vec<u32> = Vec::new();
        let mut cur_w: Vec<i64> = Vec::new();
        let iter = retracts
            .iter()
            .map(|r| (r, -1_i64))
            .chain(inserts.iter().map(|r| (r, 1_i64)));
        for (row, weight) in iter {
            if let Some(cb) = &cur_batch {
                if Arc::ptr_eq(cb, &row.batch) {
                    cur_idx.push(row.row_idx);
                    cur_w.push(weight);
                    continue;
                }
                let flushed = take_with_weights(cb, &cur_idx, &cur_w, schema)?;
                out_batches.push(flushed);
                cur_idx.clear();
                cur_w.clear();
            }
            cur_batch = Some(Arc::clone(&row.batch));
            cur_idx.push(row.row_idx);
            cur_w.push(weight);
        }
        if let Some(cb) = cur_batch {
            out_batches.push(take_with_weights(&cb, &cur_idx, &cur_w, schema)?);
        }
        Ok(out_batches)
    }

    fn ingest(
        &mut self,
        batch: &RecordBatch,
        has_frontier: bool,
        w: i64,
        inserts: &mut Vec<BufferedRow>,
        dropped: &mut u64,
    ) -> Result<(), DbError> {
        self.resolve_schema(batch)?;
        let t_ms = time_col_to_ms(batch.column(self.time_idx))?;
        let projected = if self.proj_indices.len() == batch.num_columns()
            && self.proj_indices.iter().enumerate().all(|(i, &p)| i == p)
        {
            batch.clone()
        } else {
            batch
                .project(&self.proj_indices)
                .map_err(|e| DbError::Pipeline(format!("temporal filter project: {e}")))?
        };
        let batch_slot = self.state.open_batch(projected.get_array_memory_size())?;
        let shared = Arc::new(projected);
        for (r, t) in t_ms.iter().enumerate() {
            let Some(t) = *t else {
                *dropped += 1; // null time → drop
                continue;
            };
            let (enter_key, exit_key) = keys_for(t, &self.cfg);
            if enter_key >= exit_key {
                *dropped += 1; // empty validity window → never a member
                continue;
            }
            if has_frontier && w >= exit_key {
                *dropped += 1; // already aged out
                continue;
            }
            let row = BufferedRow {
                batch: Arc::clone(&shared),
                row_idx: u32::try_from(r).unwrap_or(u32::MAX),
                batch_slot,
                enter_key,
                exit_key,
            };
            if has_frontier && w >= enter_key {
                inserts.push(row.clone());
                self.state.push_exit(exit_key, row);
            } else {
                self.state.push_enter(enter_key, row);
            }
        }
        self.state.close_batch_if_empty(batch_slot);
        Ok(())
    }

    fn advance(
        &mut self,
        w: i64,
        inserts: &mut Vec<BufferedRow>,
        retracts: &mut Vec<BufferedRow>,
        dropped: &mut u64,
    ) {
        let entered: Vec<i64> = self.state.by_enter.range(..=w).map(|(k, _)| *k).collect();
        for k in entered {
            for row in TfState::remove_from(&mut self.state.by_enter, k) {
                if w >= row.exit_key {
                    *dropped += 1;
                    self.state.release(&row);
                    continue;
                }
                inserts.push(row.clone());
                self.state
                    .by_exit
                    .entry(row.exit_key)
                    .or_default()
                    .push(row);
            }
        }
        let exited: Vec<i64> = self.state.by_exit.range(..=w).map(|(k, _)| *k).collect();
        for k in exited {
            let drained = TfState::remove_from(&mut self.state.by_exit, k);
            for row in &drained {
                self.state.release(row);
            }
            retracts.extend(drained);
        }
        self.state.last_frontier = w;
    }

    fn rebuild_state(
        batch: &RecordBatch,
        ncols: usize,
        last_frontier: i64,
    ) -> Result<TfState, DbError> {
        let i64col = |idx: usize, name: &str| -> Result<&Int64Array, DbError> {
            batch
                .column(idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DbError::Pipeline(format!("temporal filter restore: {name}")))
        };
        let enter = i64col(ncols, "__tf_enter")?;
        let exit = i64col(ncols + 1, "__tf_exit")?;
        let inserted = batch
            .column(ncols + 2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DbError::Pipeline("temporal filter restore: __tf_inserted".into()))?;

        let row_schema: SchemaRef = Arc::new(Schema::new(
            (0..ncols)
                .map(|c| batch.schema().field(c).clone())
                .collect::<Vec<_>>(),
        ));
        let row_cols: Vec<ArrayRef> = (0..ncols).map(|c| Arc::clone(batch.column(c))).collect();
        let shared = Arc::new(
            RecordBatch::try_new(row_schema, row_cols)
                .map_err(|e| DbError::Pipeline(format!("temporal filter rebuild batch: {e}")))?,
        );

        let mut state = TfState {
            last_frontier,
            ..TfState::default()
        };
        let batch_slot = state.open_batch(shared.get_array_memory_size())?;
        for r in 0..batch.num_rows() {
            let row = BufferedRow {
                batch: Arc::clone(&shared),
                row_idx: u32::try_from(r).unwrap_or(u32::MAX),
                batch_slot,
                enter_key: enter.value(r),
                exit_key: exit.value(r),
            };
            if inserted.value(r) {
                state.push_exit(row.exit_key, row);
            } else {
                state.push_enter(row.enter_key, row);
            }
        }
        Ok(state)
    }
}

#[async_trait]
impl GraphOperator for TemporalFilterOperator {
    fn cluster_capability(&self) -> crate::operator::capability::OperatorCapability {
        crate::operator::capability::OperatorCapability::fixed(
            crate::operator::capability::OperatorImplementation::TemporalFilter,
        )
    }

    fn managed_state_accounting(&self) -> Option<ManagedStateAccountingSnapshot> {
        Some(ManagedStateAccountingSnapshot {
            live: self.state.accounted_bytes(),
            ..ManagedStateAccountingSnapshot::default()
        })
    }

    async fn process(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        let wm = watermarks.first().copied().unwrap_or(i64::MIN);
        let has_frontier = wm != i64::MIN;
        let w = if has_frontier {
            Self::floor_frontier(wm)
        } else {
            i64::MIN
        };

        let mut inserts: Vec<BufferedRow> = Vec::new();
        let mut retracts: Vec<BufferedRow> = Vec::new();
        let mut dropped = 0u64;

        for batch in inputs.first().map(Vec::as_slice).unwrap_or_default() {
            if batch.num_rows() > 0 {
                self.ingest(batch, has_frontier, w, &mut inserts, &mut dropped)?;
            }
        }
        if has_frontier && w > self.state.last_frontier {
            self.advance(w, &mut inserts, &mut retracts, &mut dropped);
        }

        if let Some(prom) = &self.prom {
            let n = |x: usize| u64::try_from(x).unwrap_or(u64::MAX);
            prom.temporal_filter_inserts.inc_by(n(inserts.len()));
            prom.temporal_filter_retracts.inc_by(n(retracts.len()));
            prom.temporal_filter_dropped.inc_by(dropped);
            prom.temporal_filter_buffered
                .set(i64::try_from(self.state.buffered_rows()).unwrap_or(i64::MAX));
        }

        self.build_delta(&retracts, &inserts)
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        let live: Vec<(&BufferedRow, bool)> = self
            .state
            .by_enter
            .values()
            .flat_map(|v| v.iter().map(|r| (r, false)))
            .chain(
                self.state
                    .by_exit
                    .values()
                    .flat_map(|v| v.iter().map(|r| (r, true))),
            )
            .collect();
        if live.is_empty() {
            return Ok(None);
        }
        let Some(row_schema) = self.row_schema.as_ref() else {
            return Err(DbError::Pipeline(
                "temporal filter checkpoint: buffered rows but unresolved schema".into(),
            ));
        };
        let mut data_batches: Vec<RecordBatch> = Vec::new();
        let mut cur_batch: Option<Arc<RecordBatch>> = None;
        let mut cur_idx: Vec<u32> = Vec::new();
        for (row, _) in &live {
            if let Some(cb) = &cur_batch {
                if Arc::ptr_eq(cb, &row.batch) {
                    cur_idx.push(row.row_idx);
                    continue;
                }
                data_batches.push(take_for_schema(cb, &cur_idx, row_schema)?);
                cur_idx.clear();
            }
            cur_batch = Some(Arc::clone(&row.batch));
            cur_idx.push(row.row_idx);
        }
        if let Some(cb) = cur_batch {
            data_batches.push(take_for_schema(&cb, &cur_idx, row_schema)?);
        }
        let data_batch = arrow::compute::concat_batches(row_schema, &data_batches)
            .map_err(|e| DbError::Pipeline(format!("temporal filter ckpt concat: {e}")))?;

        let mut data_arrays: Vec<ArrayRef> = data_batch.columns().to_vec();
        data_arrays.push(Arc::new(Int64Array::from_iter_values(
            live.iter().map(|(r, _)| r.enter_key),
        )));
        data_arrays.push(Arc::new(Int64Array::from_iter_values(
            live.iter().map(|(r, _)| r.exit_key),
        )));
        let inserted: BooleanArray = live.iter().map(|(_, ins)| *ins).collect();
        data_arrays.push(Arc::new(inserted));

        let mut fields: Vec<Field> = row_schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("__tf_enter", DataType::Int64, false));
        fields.push(Field::new("__tf_exit", DataType::Int64, false));
        fields.push(Field::new("__tf_inserted", DataType::Boolean, false));
        let ckpt_schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(ckpt_schema, data_arrays)
            .map_err(|e| DbError::Pipeline(format!("temporal filter ckpt batch: {e}")))?;
        let batch_ipc = laminar_core::serialization::serialize_batch_stream(&batch)
            .map_err(|e| DbError::Pipeline(format!("temporal filter ckpt IPC: {e}")))?;

        let env = TemporalFilterCheckpoint {
            fingerprint: self.fingerprint()?,
            last_frontier: self.state.last_frontier,
            batch_ipc,
        };
        let data = rkyv::to_bytes::<rkyv::rancor::Error>(&env)
            .map(|v| v.to_vec())
            .map_err(|e| {
                DbError::Pipeline(format!(
                    "temporal filter checkpoint serialize for '{}': {e}",
                    self.op_name
                ))
            })?;
        Ok(Some(OperatorCheckpoint { data }))
    }

    fn restore(&mut self, checkpoint: OperatorCheckpoint) -> Result<(), DbError> {
        let env: TemporalFilterCheckpoint =
            rkyv::from_bytes::<TemporalFilterCheckpoint, rkyv::rancor::Error>(&checkpoint.data)
                .map_err(|e| {
                    DbError::Checkpoint(format!(
                        "temporal filter checkpoint deserialize for '{}': {e}",
                        self.op_name
                    ))
                })?;
        if env.batch_ipc.is_empty() {
            return Err(DbError::Checkpoint(format!(
                "temporal filter checkpoint for '{}' has no buffered-state payload",
                self.op_name
            )));
        }
        let batch = laminar_core::serialization::deserialize_detached_batch(&env.batch_ipc)
            .map_err(|e| DbError::Checkpoint(format!("temporal filter restore IPC: {e}")))?;
        let total = batch.num_columns();
        if total < 4 {
            return Err(DbError::Checkpoint(
                "temporal filter restore: malformed checkpoint batch".into(),
            ));
        }
        let ncols = total - 3;

        let row_fields: Vec<Field> = (0..ncols)
            .map(|c| batch.schema().field(c).clone())
            .collect();
        let row_schema: SchemaRef = Arc::new(Schema::new(row_fields.clone()));
        let mut out_fields = row_fields;
        out_fields.push(Field::new(
            crate::aggregate_state::WEIGHT_COLUMN,
            DataType::Int64,
            false,
        ));
        let out_schema: SchemaRef = Arc::new(Schema::new(out_fields));

        let current_fp = crate::aggregate_state::query_fingerprint(&self.sql, &out_schema);
        if current_fp != env.fingerprint {
            return Err(DbError::Checkpoint(format!(
                "temporal filter checkpoint fingerprint mismatch for '{}': \
                 saved={}, current={}",
                self.op_name, env.fingerprint, current_fp
            )));
        }

        let state = Self::rebuild_state(&batch, ncols, env.last_frontier).map_err(|error| {
            DbError::Checkpoint(format!("temporal filter checkpoint restore: {error}"))
        })?;
        self.state = state;
        self.row_schema = Some(row_schema);
        self.output_schema = Some(out_schema);
        Ok(())
    }
}

/// Surfaces planner-level rejections at run time (matches `nonwhere_now`).
pub(crate) struct RejectingOperator {
    message: String,
}

impl RejectingOperator {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[async_trait]
impl GraphOperator for RejectingOperator {
    fn cluster_capability(&self) -> crate::operator::capability::OperatorCapability {
        crate::operator::capability::OperatorCapability::fixed(
            crate::operator::capability::OperatorImplementation::Rejecting,
        )
    }

    async fn process(
        &mut self,
        _inputs: &[Vec<RecordBatch>],
        _watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        Err(DbError::Unsupported(self.message.clone()))
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
