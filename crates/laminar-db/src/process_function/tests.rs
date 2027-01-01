use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use laminar_connectors::connector::DeliveryGuarantee;
use rustc_hash::FxHashMap;

use super::each_activation::{Activation, EachActivation, Proposal};
use super::{
    LateRowPolicy, NativeProcessFunction, ProcessFunctionDescriptor, ProcessFunctionLimits,
    ProcessFunctionOperator, ProcessFunctionRegistration, ProcessHandler, ProcessRuntime,
    RecordErrorPolicy, TimerOperation,
};
use crate::error::DbError;
use crate::operator_graph::{GraphOperator, GraphStateCapture, InputFrontier, OperatorGraph};
use crate::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal};
use crate::LaminarDB;

/// A source whose broker does not answer.
#[cfg(feature = "kafka")]
pub(crate) const KAFKA_SOURCE: &str =
    "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
     ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
     FROM KAFKA ('bootstrap.servers' = '127.0.0.1:1', 'group.id' = 'process-admission', \
     'topic' = 'events', 'startup.mode' = 'earliest') FORMAT JSON";

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("total", DataType::Int64, false),
        Field::new("crossed", DataType::Boolean, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

/// The state schema of every handler that keeps one total.
pub(crate) fn total_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "running_total",
        DataType::Int64,
        true,
    )]))
}

pub(crate) fn rename_state(schema: &SchemaRef) -> SchemaRef {
    let renamed = schema.field(0).clone().with_name("other");
    Arc::new(Schema::new(vec![renamed]))
}

pub(crate) fn descriptor() -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "account_activity".into(),
        pipeline_state_id: "test_pipeline_v1".into(),
        implementation_digest: "a".repeat(64),
        input_schema: input_schema(),
        output_schema: output_schema(),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: total_schema(),
        added_state_columns: Vec::new(),
        timer_names: vec!["inactive".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
        named_outputs: Vec::new(),
    }
}

#[test]
fn manifest_round_trips_supported_arrow_types_and_binds_semantics() {
    let mut descriptor = descriptor();
    descriptor.output_schema = Arc::new(Schema::new(vec![
        Field::new("boolean", DataType::Boolean, true),
        Field::new("int8", DataType::Int8, true),
        Field::new("int16", DataType::Int16, true),
        Field::new("int32", DataType::Int32, true),
        Field::new("int64", DataType::Int64, true),
        Field::new("float32", DataType::Float32, true),
        Field::new("float64", DataType::Float64, true),
        Field::new("utf8", DataType::Utf8, true),
        Field::new("binary", DataType::Binary, true),
        Field::new("decimal", DataType::Decimal128(20, 4), true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let bytes = descriptor.to_manifest_json().unwrap();
    let restored = ProcessFunctionDescriptor::from_manifest_json(&bytes).unwrap();
    assert_eq!(restored.input_schema, descriptor.input_schema);
    assert_eq!(restored.output_schema, descriptor.output_schema);
    assert_eq!(restored.to_manifest_json().unwrap(), bytes);
    descriptor.runtime = ProcessRuntime::RemoteRust;
    let bytes = descriptor.to_manifest_json().unwrap();
    assert_eq!(
        ProcessFunctionDescriptor::from_manifest_json(&bytes)
            .unwrap()
            .runtime,
        ProcessRuntime::RemoteRust
    );
}

#[test]
fn only_a_python_manifest_names_its_handler_function() {
    let native = descriptor();
    let python = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython {
            handler_function: "handle".into(),
        },
        ..descriptor()
    };
    let bytes = python.to_manifest_json().unwrap();
    let restored = ProcessFunctionDescriptor::from_manifest_json(&bytes).unwrap();
    assert_eq!(restored.runtime, python.runtime);
    let renamed = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython {
            handler_function: "renamed".into(),
        },
        ..descriptor()
    };
    assert_ne!(renamed.to_manifest_json().unwrap(), bytes);

    for (descriptor, handler_function) in [
        (&python, None),
        (&python, Some("")),
        (&python, Some("handler:handle")),
        (&native, Some("handle")),
    ] {
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&descriptor.to_manifest_json().unwrap()).unwrap();
        manifest["handler_function"] = handler_function.into();
        let error =
            ProcessFunctionDescriptor::from_manifest_json(&serde_json::to_vec(&manifest).unwrap())
                .unwrap_err();
        assert!(error.to_string().contains("handler"), "{error}");
    }
}

#[test]
fn a_manifest_holds_the_ttl_and_the_timers_of_both_clocks() {
    let earlier: serde_json::Value =
        serde_json::from_slice(&descriptor().to_manifest_json().unwrap()).unwrap();
    assert_eq!(earlier["version"], 2);
    assert!(earlier.get("state_ttl_us").is_none());
    assert!(earlier.get("processing_time_timer_names").is_none());

    let with_both = ProcessFunctionDescriptor {
        processing_time_timer_names: vec!["retry".into()],
        state_ttl: Some(Duration::from_secs(90)),
        ..descriptor()
    };
    let bytes = with_both.to_manifest_json().unwrap();
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(manifest["version"], 3);
    assert_eq!(manifest["state_ttl_us"], 90_000_000);
    let restored = ProcessFunctionDescriptor::from_manifest_json(&bytes).unwrap();
    assert_eq!(restored.state_ttl, with_both.state_ttl);
    assert_eq!(restored.processing_time_timer_names, ["retry"]);
    assert_eq!(restored.to_manifest_json().unwrap(), bytes);

    let of_both_clocks = ProcessFunctionDescriptor {
        processing_time_timer_names: vec!["inactive".into()],
        ..descriptor()
    };
    let error = of_both_clocks.to_manifest_json().unwrap_err();
    assert!(
        error.to_string().contains("unique over both clocks"),
        "{error}"
    );
    for ttl in [Duration::ZERO, Duration::from_nanos(999), Duration::MAX] {
        let refused = ProcessFunctionDescriptor {
            state_ttl: Some(ttl),
            ..descriptor()
        };
        let error = refused.to_manifest_json().unwrap_err();
        assert!(error.to_string().contains("state_ttl"), "{error}");
    }
}

#[test]
fn state_contract_covers_the_state_and_not_the_handler() {
    let original = descriptor();
    let contract = original.state_contract_sha256().unwrap();

    let mut upgraded = original.clone();
    upgraded.runtime = ProcessRuntime::RemotePython {
        handler_function: "handle".into(),
    };
    upgraded.implementation_digest = "b".repeat(64);
    upgraded.timer_names.push("another_timer".into());
    upgraded
        .processing_time_timer_names
        .push("a_third_timer".into());
    upgraded.state_ttl = Some(Duration::from_secs(1));
    upgraded.limits.max_output_rows -= 1;
    upgraded.record_error_policy = RecordErrorPolicy::Skip;
    assert_eq!(upgraded.state_contract_sha256().unwrap(), contract);

    let rename_amount = |schema: &SchemaRef| {
        let mut fields = schema.fields().to_vec();
        fields[1] = Arc::new(fields[1].as_ref().clone().with_name("renamed"));
        Arc::new(Schema::new(fields))
    };
    let others = [
        ProcessFunctionDescriptor {
            function_id: "other".into(),
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            pipeline_state_id: "other".into(),
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            state_schema: rename_state(&original.state_schema),
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            key_columns: vec!["other".into()],
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            event_time_column: "other".into(),
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            input_schema: rename_amount(&original.input_schema),
            ..original.clone()
        },
        ProcessFunctionDescriptor {
            output_schema: rename_amount(&original.output_schema),
            ..original
        },
    ];
    for other in others {
        assert_ne!(
            other.state_contract_sha256().unwrap(),
            contract,
            "{other:?}"
        );
    }
}

#[test]
fn manifest_rejects_unknown_or_incompatible_contracts() {
    let bytes = descriptor().to_manifest_json().unwrap();
    let original: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut cases = Vec::new();
    for (field, replacement) in [
        ("protocol_version", serde_json::json!(1)),
        ("runtime", serde_json::json!("unsupported_runtime")),
        ("partitioning_abi", serde_json::json!(999)),
        ("record_error_policy", serde_json::json!("ignore")),
    ] {
        let mut value = original.clone();
        value[field] = replacement;
        cases.push(value);
    }
    for value in cases {
        assert!(ProcessFunctionDescriptor::from_manifest_json(
            &serde_json::to_vec(&value).unwrap()
        )
        .is_err());
    }
    let mut earlier = original.clone();
    earlier["version"] = serde_json::json!(1);
    earlier["determinism"] = serde_json::json!("undeclared");
    let error =
        ProcessFunctionDescriptor::from_manifest_json(&serde_json::to_vec(&earlier).unwrap())
            .unwrap_err();
    assert!(
        error.to_string().contains("version 1 is not supported"),
        "{error}"
    );
    let mut unknown = original.clone();
    unknown["unrecognised"] = serde_json::json!(true);
    assert!(
        ProcessFunctionDescriptor::from_manifest_json(&serde_json::to_vec(&unknown).unwrap())
            .is_err()
    );
    let mut unsupported_type = original;
    unsupported_type["output_schema"][0]["data_type"] = serde_json::json!({"type":"list"});
    assert!(ProcessFunctionDescriptor::from_manifest_json(
        &serde_json::to_vec(&unsupported_type).unwrap()
    )
    .is_err());
    let mut duplicate_field = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();
    duplicate_field["output_schema"][0]["name"] = serde_json::json!("kind");
    assert!(ProcessFunctionDescriptor::from_manifest_json(
        &serde_json::to_vec(&duplicate_field).unwrap()
    )
    .is_err());
    let mut invalid_decimal = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();
    invalid_decimal["output_schema"][0]["data_type"] =
        serde_json::json!({"type":"decimal128", "precision":40, "scale":2});
    assert!(ProcessFunctionDescriptor::from_manifest_json(
        &serde_json::to_vec(&invalid_decimal).unwrap()
    )
    .is_err());
    assert!(ProcessFunctionDescriptor::from_manifest_json(&vec![b' '; 64 * 1024 + 1]).is_err());
    let mut oversized = descriptor();
    oversized.output_schema = Arc::new(Schema::new(vec![
        Field::new("x".repeat(64 * 1024), DataType::Int64, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    assert!(oversized.to_manifest_json().is_err());
}

#[test]
fn checkpoint_rejects_a_changed_state_contract() {
    let mut first =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    let checkpoint = first.checkpoint().unwrap().unwrap();
    let mut changed = descriptor();
    changed.state_schema = rename_state(&changed.state_schema);
    let mut replacement =
        ProcessFunctionOperator::new(changed, Arc::new(AccountActivity), 4).unwrap();
    let error = replacement.restore(checkpoint).unwrap_err();
    assert!(error.to_string().contains("state contract"), "{error}");
}

#[tokio::test]
async fn a_stored_timer_that_the_handler_no_longer_declares_is_named() {
    let mut original = build_graph(descriptor(), Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap();
    original
        .execute_cycle(&source(&[("a", 3, 100_000)]), 100, None)
        .await
        .unwrap();
    let (whole, vnodes) = materialize(original.capture_state(u64::MAX).unwrap());
    let mut binding = descriptor();
    binding.timer_names = vec!["renamed".into()];
    let error = build_graph(binding, Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&whole, &vnodes, 256)
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("no longer declares timer 'inactive'"),
        "{error}"
    );
}

#[test]
fn checkpoint_restore_rejects_oversized_metadata_before_decode() {
    let mut original =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    let checkpoint = original.checkpoint().unwrap().unwrap();
    let mut frame: serde_json::Value = serde_json::from_slice(&checkpoint.data).unwrap();
    frame["watermark_us"] = serde_json::json!(1_000);
    let mut oversized = serde_json::to_vec(&frame).unwrap();
    oversized.resize(4_096, b' ');

    let mut replacement =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    let before = replacement.checkpoint().unwrap().unwrap().data;
    let error = replacement
        .restore(crate::operator_graph::OperatorCheckpoint { data: oversized })
        .unwrap_err();
    assert!(error.to_string().contains("metadata frame exceeds"));
    assert_eq!(replacement.checkpoint().unwrap().unwrap().data, before);
}

pub(crate) fn input_batch(rows: &[(&str, i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        input_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn delivery_across_failures_requires_a_connector_source() {
    for delivery in [
        DeliveryGuarantee::AtLeastOnce,
        DeliveryGuarantee::ExactlyOnce,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let db = LaminarDB::builder()
            .storage_dir(directory.path())
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
            .delivery_guarantee(delivery)
            .build()
            .await
            .unwrap();
        db.execute(
            "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        let error = db
            .register_native_process_function(
                "activity",
                "events",
                descriptor(),
                Arc::new(AccountActivity),
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("requires a connector source"),
            "{error}"
        );
        assert!(db.process_functions().is_empty());
        db.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_function_registered_after_a_committed_checkpoint_does_not_run() {
    let directory = tempfile::tempdir().unwrap();
    let db = LaminarDB::builder()
        .storage_dir(directory.path())
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    db.execute("CREATE SOURCE events FROM GENERATOR ('max.rows' = '1')")
        .await
        .unwrap();
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    db.stop_pipeline().await.unwrap();

    let handler = Arc::new(AccountActivity);
    db.register_native_process_function("activity", "events", descriptor(), handler)
        .await
        .unwrap();
    db.start().await.unwrap();
    assert_eq!(db.process_functions().len(), 1);
    assert!(db.streams().is_empty());
    db.shutdown().await.unwrap();
}

pub(crate) fn output_row(
    account: &str,
    kind: &str,
    total: i64,
    crossed: bool,
    ts: i64,
) -> RecordBatch {
    RecordBatch::try_new(
        output_schema(),
        vec![
            Arc::new(StringArray::from(vec![account])),
            Arc::new(StringArray::from(vec![kind])),
            Arc::new(Int64Array::from(vec![total])),
            Arc::new(BooleanArray::from(vec![crossed])),
            Arc::new(TimestampMicrosecondArray::from(vec![ts])),
        ],
    )
    .unwrap()
}

pub(crate) struct AccountActivity;

impl EachActivation for AccountActivity {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let prior = activation.state.unwrap_or(0);
        let row = |kind, total, crossed| {
            output_row(
                &activation.key,
                kind,
                total,
                crossed,
                activation.event_time_us,
            )
        };
        let Some(amount) = activation.amount else {
            return Ok(Proposal {
                output: vec![row("inactive", prior, false)],
                ..Proposal::default()
            });
        };
        let total = prior
            .checked_add(amount)
            .ok_or_else(|| DbError::InvalidOperation("account total overflow".into()))?;
        Ok(Proposal {
            output: vec![row("running", total, prior < 100 && total >= 100)],
            state: Some(Some(total)),
            timers: vec![(
                "inactive",
                TimerOperation::Set {
                    at_us: activation.event_time_us + 10_000,
                },
            )],
            ..Proposal::default()
        })
    }
}

pub(crate) fn build_graph(
    descriptor: ProcessFunctionDescriptor,
    handler: Arc<dyn NativeProcessFunction>,
) -> OperatorGraph {
    let mut graph = OperatorGraph::new(laminar_sql::create_session_context());
    graph.set_query_budget_ns(5_000_000_000);
    graph.register_source_schema("events".into(), input_schema());
    graph
        .add_process_function(&ProcessFunctionRegistration {
            output_name: "activity".into(),
            input_name: "events".into(),
            descriptor,
            handler: Some(ProcessHandler::Native(handler)),
            catalog_generation: 1,
        })
        .unwrap();
    graph
}

pub(super) fn source(rows: &[(&str, i64, i64)]) -> FxHashMap<Arc<str>, Vec<RecordBatch>> {
    let mut source = FxHashMap::default();
    source.insert(Arc::from("events"), vec![input_batch(rows)]);
    source
}

pub(crate) const TICK_US: i64 = 1_000;

/// One slow timer callback per key for every period the watermark passes. Remembers the key and
/// time of every callback and of every row.
#[derive(Default)]
pub(crate) struct SlowTicks {
    ticks: parking_lot::Mutex<Vec<(String, i64)>>,
    rows: parking_lot::Mutex<Vec<(String, i64)>>,
}

impl SlowTicks {
    pub(crate) fn descriptor() -> ProcessFunctionDescriptor {
        let mut binding = descriptor();
        binding.timer_names = vec!["tick".into()];
        binding.limits.max_timer_callbacks_per_step = 16;
        binding
    }

    pub(crate) fn fired(&self) -> usize {
        self.ticks.lock().len()
    }

    pub(crate) fn times_of(&self, key: &str) -> Vec<i64> {
        Self::of_key(&self.ticks, key)
    }

    pub(crate) fn rows_of(&self, key: &str) -> Vec<i64> {
        Self::of_key(&self.rows, key)
    }

    fn of_key(activations: &parking_lot::Mutex<Vec<(String, i64)>>, key: &str) -> Vec<i64> {
        activations
            .lock()
            .iter()
            .filter(|(activated, _)| activated == key)
            .map(|(_, at_us)| *at_us)
            .collect()
    }

    pub(crate) async fn begin(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.fired() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

impl EachActivation for SlowTicks {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let activations = if activation.amount.is_some() {
            &self.rows
        } else {
            std::thread::sleep(Duration::from_millis(1));
            &self.ticks
        };
        activations
            .lock()
            .push((activation.key.clone(), activation.event_time_us));
        let at_us = activation.event_time_us + TICK_US;
        Ok(Proposal {
            state: Some(Some(0)),
            timers: vec![("tick", TimerOperation::Set { at_us })],
            ..Proposal::default()
        })
    }
}

pub(crate) fn materialize(
    capture: GraphStateCapture,
) -> (
    Vec<(String, bytes::Bytes)>,
    Vec<(String, u32, bytes::Bytes)>,
) {
    let mut staged = capture.retained_bytes();
    let whole = capture
        .whole
        .into_iter()
        .map(|frame| {
            (
                frame.operator_id,
                frame.state.materialize(&mut staged, u64::MAX).unwrap(),
            )
        })
        .collect();
    let vnodes = capture
        .vnodes
        .into_iter()
        .map(|(name, frame)| {
            let state = frame.state.unwrap();
            (
                name,
                frame.vnode,
                state.materialize(&mut staged, u64::MAX).unwrap(),
            )
        })
        .collect();
    (whole, vnodes)
}

pub(crate) fn totals(output: &[RecordBatch]) -> Vec<i64> {
    output
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..values.len())
                .map(|row| values.value(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

pub(crate) fn activity_rows(output: &[RecordBatch]) -> Vec<(String, String, i64, bool, i64)> {
    let mut rows = Vec::new();
    for batch in output {
        let account = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let kind = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let total = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let crossed = batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let time = batch
            .column(4)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                account.value(row).to_string(),
                kind.value(row).to_string(),
                total.value(row),
                crossed.value(row),
                time.value(row),
            ));
        }
    }
    rows
}

#[tokio::test]
async fn batch_splits_and_independent_key_order_preserve_results() {
    let ordered = [
        ("a", 60, 100_000),
        ("b", 5, 100_000),
        ("c", 9, 100_000),
        ("a", 50, 101_000),
        ("b", 10, 101_000),
        ("c", 1, 101_000),
        ("a", 1, 102_000),
        ("b", 20, 102_000),
        ("c", 3, 102_000),
    ];
    let permuted = [
        ordered[2], ordered[0], ordered[1], ordered[5], ordered[3], ordered[4], ordered[8],
        ordered[6], ordered[7],
    ];
    let cases = [
        (vec![input_batch(&ordered)], 256),
        (
            vec![input_batch(&ordered[..4]), input_batch(&ordered[4..])],
            2,
        ),
        (permuted.iter().map(|row| input_batch(&[*row])).collect(), 1),
    ];
    let mut expected = vec![
        ("a".into(), "running".into(), 60, false, 100_000),
        ("a".into(), "running".into(), 110, true, 101_000),
        ("a".into(), "running".into(), 111, false, 102_000),
        ("a".into(), "inactive".into(), 111, false, 112_000),
        ("b".into(), "running".into(), 5, false, 100_000),
        ("b".into(), "running".into(), 15, false, 101_000),
        ("b".into(), "running".into(), 35, false, 102_000),
        ("b".into(), "inactive".into(), 35, false, 112_000),
        ("c".into(), "running".into(), 9, false, 100_000),
        ("c".into(), "running".into(), 10, false, 101_000),
        ("c".into(), "running".into(), 13, false, 102_000),
        ("c".into(), "inactive".into(), 13, false, 112_000),
    ];
    expected.sort_unstable();
    for (batches, max_batch_rows) in cases {
        let mut binding = descriptor();
        binding.limits.max_batch_rows = max_batch_rows;
        let mut graph = build_graph(binding, Arc::new(AccountActivity))
            .initialize_managed_state()
            .await
            .unwrap();
        let mut inputs = FxHashMap::default();
        inputs.insert(Arc::from("events"), batches);
        let first = graph.execute_cycle(&inputs, 95, None).await.unwrap();
        let timers = graph
            .execute_cycle(&FxHashMap::default(), 120, None)
            .await
            .unwrap();
        let mut actual = activity_rows(&first["activity"]);
        actual.extend(activity_rows(&timers["activity"]));
        actual.sort_unstable();
        assert_eq!(actual, expected, "max_batch_rows={max_batch_rows}");
    }
}

struct StateEcho;

impl EachActivation for StateEcho {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let state = match activation.amount {
            Some(1) => Some(None),
            Some(2) => None,
            Some(3) => Some(Some(42)),
            _ => return Err(DbError::InvalidOperation("unknown test command".into())),
        };
        let (kind, value) = match activation.state {
            None => ("absent", 0),
            Some(value) => ("value", value),
        };
        let output = output_row(
            &activation.key,
            kind,
            value,
            false,
            activation.event_time_us,
        );
        Ok(Proposal {
            output: vec![output],
            state,
            ..Proposal::default()
        })
    }
}

#[tokio::test]
async fn unchanged_and_cleared_state_survive_restore_without_key_leakage() {
    let mut binding = descriptor();
    binding.timer_names.clear();
    let mut graph = build_graph(binding.clone(), Arc::new(StateEcho))
        .initialize_managed_state()
        .await
        .unwrap();
    let first = graph
        .execute_cycle(&source(&[("a", 1, 100_000), ("b", 3, 100_000)]), 100, None)
        .await
        .unwrap();
    assert_eq!(
        activity_rows(&first["activity"])
            .into_iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![("a".into(), "absent".into()), ("b".into(), "absent".into())]
    );
    let (whole, vnodes) = materialize(graph.capture_state(u64::MAX).unwrap());
    let mut restored = build_graph(binding, Arc::new(StateEcho))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&whole, &vnodes, 256)
        .unwrap()
        .0;
    let after = restored
        .execute_cycle(
            &source(&[
                ("a", 2, 101_000),
                ("b", 2, 101_000),
                ("a", 3, 102_000),
                ("b", 1, 102_000),
                ("a", 2, 103_000),
                ("b", 2, 103_000),
            ]),
            103,
            None,
        )
        .await
        .unwrap();
    let actual = activity_rows(&after["activity"])
        .into_iter()
        .map(|(key, state, value, _, _)| (key, state, value))
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            ("a".into(), "absent".into(), 0),
            ("b".into(), "value".into(), 42),
            ("a".into(), "absent".into(), 0),
            ("b".into(), "value".into(), 42),
            ("a".into(), "value".into(), 42),
            ("b".into(), "absent".into(), 0),
        ]
    );
}

#[tokio::test]
async fn same_function_identity_in_two_pipelines_has_independent_state() {
    let mut graph = build_graph(descriptor(), Arc::new(AccountActivity));
    let mut second = descriptor();
    second.pipeline_state_id = "other_pipeline_v1".into();
    graph
        .add_process_function(&ProcessFunctionRegistration {
            output_name: "other_activity".into(),
            input_name: "events".into(),
            descriptor: second,
            handler: Some(ProcessHandler::Native(Arc::new(AccountActivity))),
            catalog_generation: 1,
        })
        .unwrap();
    let mut graph = graph.initialize_managed_state().await.unwrap();
    let first = graph
        .execute_cycle(&source(&[("a", 7, 100_000)]), 95, None)
        .await
        .unwrap();
    assert_eq!(totals(&first["activity"]), vec![7]);
    assert_eq!(totals(&first["other_activity"]), vec![7]);
    let second = graph
        .execute_cycle(&source(&[("a", 5, 101_000)]), 96, None)
        .await
        .unwrap();
    assert_eq!(totals(&second["activity"]), vec![12]);
    assert_eq!(totals(&second["other_activity"]), vec![12]);
}

#[tokio::test]
async fn keyed_state_and_timer_survive_graph_checkpoint_restore() {
    let mut graph = build_graph(descriptor(), Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap();
    let first = graph
        .execute_cycle(
            &source(&[("a", 60, 100_000), ("b", 5, 101_000), ("a", 50, 102_000)]),
            105,
            None,
        )
        .await
        .unwrap();
    assert_eq!(totals(&first["activity"]), vec![60, 5, 110]);
    let capture = graph.capture_state(u64::MAX).unwrap();
    let (whole, vnodes) = materialize(capture);
    let restored = build_graph(descriptor(), Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&whole, &vnodes, 256)
        .unwrap()
        .0;
    let mut restored = restored;
    let timers = restored
        .execute_cycle(&FxHashMap::default(), 112, None)
        .await
        .unwrap();
    assert_eq!(totals(&timers["activity"]), vec![5, 110]);
    let continued = restored
        .execute_cycle(&source(&[("a", 1, 120_000)]), 120, None)
        .await
        .unwrap();
    assert_eq!(totals(&continued["activity"]), vec![111]);
}

#[tokio::test]
async fn vnode_restore_rejects_missing_descriptor_metadata() {
    let mut binding = descriptor();
    binding.timer_names.clear();
    let mut original = build_graph(binding.clone(), Arc::new(StateEcho))
        .initialize_managed_state()
        .await
        .unwrap();
    original
        .execute_cycle(&source(&[("a", 3, 100_000)]), 100, None)
        .await
        .unwrap();
    let (whole, vnodes) = materialize(original.capture_state(u64::MAX).unwrap());
    let restored = build_graph(binding.clone(), Arc::new(StateEcho))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&[], &vnodes, 256);
    let error = restored.err().unwrap();
    assert!(error.to_string().contains("validated metadata"), "{error}");

    // State-only frames must not bypass the state contract either.
    binding.pipeline_state_id.push('x');
    let restored = build_graph(binding, Arc::new(StateEcho))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&whole, &vnodes, 256);
    let error = restored.err().unwrap();
    assert!(error.to_string().contains("state contract"), "{error}");
}

#[tokio::test]
async fn metadata_restore_is_single_use_and_rejects_live_state() {
    let mut original =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    let whole = original.checkpoint().unwrap().unwrap().data;
    let mut restored =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    let mut invalid: serde_json::Value = serde_json::from_slice(&whole).unwrap();
    invalid["state_contract_sha256"] = serde_json::Value::String("f".repeat(64));
    assert!(restored
        .restore(crate::operator_graph::OperatorCheckpoint {
            data: serde_json::to_vec(&invalid).unwrap(),
        })
        .is_err());
    restored
        .restore(crate::operator_graph::OperatorCheckpoint {
            data: whole.clone(),
        })
        .unwrap();
    let error = restored
        .restore(crate::operator_graph::OperatorCheckpoint {
            data: whole.clone(),
        })
        .unwrap_err();
    assert!(error.to_string().contains("fresh operator"), "{error}");

    original
        .process_with_frontiers(
            &[vec![input_batch(&[("a", 7, 100_000)])]],
            &[InputFrontier {
                watermark: Some(100),
                idle: false,
            }],
        )
        .await
        .unwrap();
    let before = original.checkpoint().unwrap().unwrap().data;
    let accounting = original.managed_state_accounting();
    let error = original
        .restore(crate::operator_graph::OperatorCheckpoint { data: whole })
        .unwrap_err();
    assert!(error.to_string().contains("fresh operator"), "{error}");
    assert_eq!(original.checkpoint().unwrap().unwrap().data, before);
    assert_eq!(original.managed_state_accounting(), accounting);
    let output = original
        .process_with_frontiers(
            &[vec![input_batch(&[("a", 5, 101_000)])]],
            &[InputFrontier {
                watermark: Some(101),
                idle: false,
            }],
        )
        .await
        .unwrap();
    assert_eq!(totals(&output), vec![12]);
}

#[tokio::test]
async fn due_timers_remain_scheduled_after_callback_limit() {
    let mut binding = descriptor();
    binding.limits.max_timer_callbacks_per_step = 1;
    let mut graph = build_graph(binding, Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap();
    graph
        .execute_cycle(&source(&[("a", 1, 100_000), ("b", 2, 101_000)]), 105, None)
        .await
        .unwrap();
    let first = graph
        .execute_cycle(&FxHashMap::default(), 112, None)
        .await
        .unwrap();
    assert_eq!(totals(&first["activity"]), vec![1]);
    assert!(graph.has_deferred_work());
    assert!(graph.has_runnable_deferred_work());
    assert!(
        !graph.has_runnable_drain_work(),
        "a drain leaves due timers to the cut, so it has nothing to run"
    );
    let second = graph
        .execute_cycle(&FxHashMap::default(), 112, None)
        .await
        .unwrap();
    assert_eq!(totals(&second["activity"]), vec![2]);
    assert!(!graph.has_deferred_work());
}

#[tokio::test]
async fn a_watermark_that_arrives_during_a_timer_catch_up_is_applied_after_it() {
    let mut binding = descriptor();
    binding.limits.max_timer_callbacks_per_step = 1;
    let mut graph = build_graph(binding, Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap();
    let rows = source(&[("a", 1, 100_000), ("b", 2, 101_000), ("c", 3, 108_000)]);
    graph.execute_cycle(&rows, 105, None).await.unwrap();

    let mut fired = Vec::new();
    for watermark in [112, 120] {
        let output = graph
            .execute_cycle(&FxHashMap::default(), watermark, None)
            .await
            .unwrap();
        fired.extend(totals(&output["activity"]));
    }
    assert_eq!(
        fired,
        [1, 2],
        "the second step continues the first catch-up"
    );
    assert!(graph.has_runnable_deferred_work(), "120 still waits");
    let output = graph
        .execute_cycle(&FxHashMap::default(), 120, None)
        .await
        .unwrap();
    assert_eq!(totals(&output["activity"]), [3]);
    assert!(!graph.has_deferred_work());
}

async fn assert_native_state_and_timer_budget_across_churn() {
    let mut binding = descriptor();
    binding.limits.max_keys = 64;
    binding.limits.max_timers = 64;
    binding.limits.max_state_bytes = 16 * 1024;
    binding.limits.max_input_rows = 64;
    let keys = (0..64)
        .map(|index| format!("account_{index}"))
        .collect::<Vec<_>>();
    let mut operator =
        ProcessFunctionOperator::new(binding.clone(), Arc::new(AccountActivity), 4).unwrap();

    for round in 0..64 {
        let time_us = 100_000 + round * 1_000;
        let rows = keys
            .iter()
            .map(|key| (key.as_str(), 1, time_us))
            .collect::<Vec<_>>();
        let output = operator
            .process_with_frontiers(
                &[vec![input_batch(&rows)]],
                &[InputFrontier {
                    watermark: Some(time_us / 1_000),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), vec![round + 1; keys.len()]);
        assert!(operator.managed_state_accounting().unwrap().live <= 16 * 1024);

        if (round + 1) % 16 == 0 {
            let whole = operator.checkpoint().unwrap().unwrap();
            let frames = operator
                .checkpoint_vnodes(&[0, 1, 2, 3], 4, 64 * 1024)
                .unwrap()
                .unwrap();
            let mut replacement =
                ProcessFunctionOperator::new(binding.clone(), Arc::new(AccountActivity), 4)
                    .unwrap();
            replacement.restore(whole).unwrap();
            for frame in frames {
                let bytes = frame.state.unwrap().materialize(&mut 0, u64::MAX).unwrap();
                replacement.restore_vnode(frame.vnode, 4, &bytes).unwrap();
            }
            assert_eq!(
                replacement.managed_state_accounting(),
                operator.managed_state_accounting()
            );
            operator = replacement;
        }
    }

    let callbacks = operator
        .process_with_frontiers(
            &[Vec::new()],
            &[InputFrontier {
                watermark: Some(173),
                idle: false,
            }],
        )
        .await
        .unwrap();
    assert_eq!(totals(&callbacks), vec![64; keys.len()]);
    assert!(operator.managed_state_accounting().unwrap().live <= 16 * 1024);
    assert!(!operator.deferred_work_is_runnable());

    let overload_rows = keys
        .iter()
        .map(|key| (key.as_str(), 1, 174_000))
        .chain(std::iter::once(("extra", 1, 174_000)))
        .collect::<Vec<_>>();
    let frontier = [InputFrontier {
        watermark: Some(174),
        idle: false,
    }];
    let applied = operator
        .process_with_frontiers(&[vec![input_batch(&overload_rows)]], &frontier)
        .await
        .unwrap();
    assert_eq!(totals(&applied).len(), keys.len());
    let before = operator.managed_state_accounting();
    let error = operator
        .process_with_frontiers(&[], &frontier)
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("managed state or timer budget exceeded"));
    assert!(error.requires_pipeline_halt());
    assert_eq!(operator.managed_state_accounting(), before);
}

#[tokio::test]
async fn native_state_and_timer_budget_stays_bounded_across_churn_and_restore() {
    assert_native_state_and_timer_budget_across_churn().await;
}

#[tokio::test]
#[ignore = "manual sustained resource qualification"]
async fn native_state_and_timer_budget_resource_stress() {
    for _ in 0..2_700 {
        assert_native_state_and_timer_budget_across_churn().await;
    }
}

#[tokio::test]
async fn restore_rejects_state_over_declared_key_budget() {
    let mut original = build_graph(descriptor(), Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap();
    original
        .execute_cycle(&source(&[("a", 1, 100_000), ("b", 1, 100_000)]), 100, None)
        .await
        .unwrap();
    let (whole, vnodes) = materialize(original.capture_state(u64::MAX).unwrap());
    let mut smaller = descriptor();
    smaller.limits.max_keys = 1;
    let result = build_graph(smaller, Arc::new(AccountActivity))
        .initialize_managed_state()
        .await
        .unwrap()
        .restore_state_frames(&whole, &vnodes, 256);
    let error = result.err().unwrap();
    assert!(error.to_string().contains("budget exceeded"), "{error}");
}

#[tokio::test]
async fn vnode_restore_accepts_escaped_key_with_tight_state_budget() {
    let mut binding = descriptor();
    binding.timer_names.clear();
    binding.limits.max_state_bytes = 256;
    let key = "\u{0001}".repeat(64);
    let mut original =
        ProcessFunctionOperator::new(binding.clone(), Arc::new(StateEcho), 4).unwrap();
    original
        .process_with_frontiers(
            &[vec![input_batch(&[(key.as_str(), 3, 100_000)])]],
            &[InputFrontier {
                watermark: Some(100),
                idle: false,
            }],
        )
        .await
        .unwrap();
    let whole = original.checkpoint().unwrap().unwrap();
    let frames = original
        .checkpoint_vnodes(&[0, 1, 2, 3], 4, u64::MAX)
        .unwrap()
        .unwrap();
    let mut restored = ProcessFunctionOperator::new(binding, Arc::new(StateEcho), 4).unwrap();
    restored.restore(whole).unwrap();
    for frame in frames {
        let mut staged_bytes = 0;
        let bytes = frame
            .state
            .unwrap()
            .materialize(&mut staged_bytes, u64::MAX)
            .unwrap();
        restored.restore_vnode(frame.vnode, 4, &bytes).unwrap();
    }
    assert_eq!(
        restored.managed_state_accounting(),
        original.managed_state_accounting()
    );
}

#[tokio::test]
async fn vnode_capture_budget_failure_preserves_live_state() {
    let mut binding = descriptor();
    binding.timer_names.clear();
    let key = "x".repeat(8 * 1024);
    let mut operator = ProcessFunctionOperator::new(binding, Arc::new(StateEcho), 4).unwrap();
    operator
        .process_with_frontiers(
            &[vec![input_batch(&[(key.as_str(), 3, 100_000)])]],
            &[InputFrontier {
                watermark: Some(100),
                idle: false,
            }],
        )
        .await
        .unwrap();
    let before = operator.managed_state_accounting();
    let baseline = operator
        .checkpoint_vnodes(&[0, 1, 2, 3], 4, u64::MAX)
        .unwrap()
        .unwrap();
    let populated_vnode = baseline
        .iter()
        .max_by_key(|frame| frame.state.as_ref().unwrap().retained_bytes())
        .unwrap()
        .vnode;
    let original_bytes = baseline
        .into_iter()
        .find(|frame| frame.vnode == populated_vnode)
        .unwrap()
        .state
        .unwrap()
        .materialize(&mut 0, u64::MAX)
        .unwrap();
    let error = operator
        .checkpoint_vnodes(&[populated_vnode], 4, 128)
        .unwrap_err();
    assert!(error.to_string().contains("capture budget exceeded"));
    assert_eq!(operator.managed_state_accounting(), before);
    let retry = operator
        .checkpoint_vnodes(&[populated_vnode], 4, u64::MAX)
        .unwrap()
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .state
        .unwrap()
        .materialize(&mut 0, u64::MAX)
        .unwrap();
    assert_eq!(original_bytes, retry);
}

#[test]
fn vnode_restore_rejects_oversized_frame_before_decoding() {
    let mut operator =
        ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 4).unwrap();
    operator.set_managed_state_budget(1024);
    let whole = operator.checkpoint().unwrap().unwrap();
    operator.restore(whole).unwrap();
    let error = operator
        .restore_vnode(0, 4, &vec![0; 1024 * 1024])
        .unwrap_err();
    assert!(error.to_string().contains("frame exceeds state budget"));
    assert_eq!(operator.managed_state_accounting().unwrap().live, 0);
}

struct InvalidSecondResponse;

impl EachActivation for InvalidSecondResponse {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let at_us = activation.event_time_us + 10_000;
        let timers = if activation.key == "b" {
            vec![("undeclared", TimerOperation::Set { at_us })]
        } else {
            Vec::new()
        };
        Ok(Proposal {
            state: Some(Some(99)),
            timers,
            ..Proposal::default()
        })
    }
}

#[tokio::test]
async fn invalid_batch_response_applies_no_state_or_timer() {
    let mut operator =
        super::ProcessFunctionOperator::new(descriptor(), Arc::new(InvalidSecondResponse), 256)
            .unwrap();
    operator.initialize_managed_state().await.unwrap();
    let result = operator
        .process_with_frontiers(
            &[vec![input_batch(&[("a", 1, 100_000), ("b", 1, 100_000)])]],
            &[InputFrontier {
                watermark: Some(100),
                idle: false,
            }],
        )
        .await;
    assert!(result.is_err());
    assert_eq!(operator.managed_state_accounting().unwrap().live, 0);
}

#[tokio::test]
async fn native_function_emits_through_running_database() {
    let db = LaminarDB::open().unwrap();
    db.execute(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
    )
    .await
    .unwrap();
    db.register_native_process_function(
        "activity",
        "events",
        descriptor(),
        Arc::new(AccountActivity),
    )
    .await
    .unwrap();
    db.execute(
        "CREATE STREAM high_activity AS SELECT account, total FROM activity WHERE total >= 50",
    )
    .await
    .unwrap();
    assert_eq!(db.process_functions().len(), 1);
    db.start().await.unwrap();
    let mut portal = db
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    let mut downstream = db
        .open_subscription("high_activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    db.source_untyped("events")
        .unwrap()
        .push_arrow(input_batch(&[("a", 60, 100_000), ("b", 5, 101_000)]))
        .unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(3), async {
        let mut values = Vec::new();
        while values.len() < 2 {
            match portal.next_frame().await {
                Some(PortalFrame::Batch { batch, .. }) => values.extend(totals(&[batch])),
                Some(PortalFrame::Barrier { .. }) => {}
                Some(PortalFrame::Error { .. }) | Some(PortalFrame::Lagged(_)) | None => break,
            }
        }
        values
    })
    .await
    .unwrap();
    assert_eq!(rows, vec![60, 5]);
    let forwarded = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match downstream.next_frame().await {
                Some(PortalFrame::Batch { batch, .. }) => break batch,
                Some(PortalFrame::Barrier { .. }) => {}
                other => panic!("downstream process output unavailable: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    let values = forwarded
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(forwarded.num_rows(), 1);
    assert_eq!(values.value(0), 60);
    db.shutdown().await.unwrap();
}

pub(super) async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(40), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pipeline did not reach the expected state");
}

pub(super) async fn wait_for_fault(db: &LaminarDB) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(fault) = db.last_fault() {
                return fault;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pipeline did not fault")
}

pub(super) async fn received_rows(
    portal: &mut SubscriptionPortal,
    rows: usize,
) -> Vec<RecordBatch> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut batches = Vec::new();
        while batches.iter().map(RecordBatch::num_rows).sum::<usize>() < rows {
            match portal.next_frame().await {
                Some(PortalFrame::Batch { batch, .. }) => batches.push(batch),
                Some(PortalFrame::Barrier { .. }) => {}
                other => panic!("process output unavailable: {other:?}"),
            }
        }
        batches
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_burst_of_several_steps_runs_through_the_database() {
    let db = LaminarDB::open().unwrap();
    db.execute(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
    )
    .await
    .unwrap();
    db.register_native_process_function(
        "activity",
        "events",
        descriptor(),
        Arc::new(AccountActivity),
    )
    .await
    .unwrap();
    db.start().await.unwrap();
    let mut portal = db
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    let accounts = (0..1_000)
        .map(|index| format!("account-{index}"))
        .collect::<Vec<_>>();
    let rows = accounts
        .iter()
        .cycle()
        .take(8_000)
        .map(|account| (account.as_str(), 1, 100_000))
        .collect::<Vec<_>>();
    assert!(rows.len() > descriptor().limits.max_input_rows);
    db.source_untyped("events")
        .unwrap()
        .push_arrow(input_batch(&rows))
        .unwrap();
    let received = totals(&received_rows(&mut portal, 8_000).await);
    assert_eq!(received.len(), 8_000);
    assert_eq!(received.iter().filter(|&&total| total == 8).count(), 1_000);
    assert!(db.last_fault().is_none());
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_function_restores_from_database_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let build = || async {
        let db = LaminarDB::builder()
            .storage_dir(directory.path())
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
            .build()
            .await
            .unwrap();
        db.execute(
            "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        db.register_native_process_function(
            "activity",
            "events",
            descriptor(),
            Arc::new(AccountActivity),
        )
        .await
        .unwrap();
        db.start().await.unwrap();
        db
    };
    let first = build().await;
    let mut first_portal = first
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    first
        .source_untyped("events")
        .unwrap()
        .push_arrow(input_batch(&[("a", 60, 100_000)]))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match first_portal.next_frame().await {
                Some(PortalFrame::Batch { .. }) => break,
                Some(PortalFrame::Barrier { .. }) => {}
                other => panic!("first process output unavailable: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    first.checkpoint().await.unwrap();
    first.shutdown().await.unwrap();
    drop(first_portal);
    drop(first);

    let restored = build().await;
    let mut portal = restored
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    restored
        .source_untyped("events")
        .unwrap()
        .push_arrow(input_batch(&[("a", 50, 102_000)]))
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match portal.next_frame().await {
                Some(PortalFrame::Batch { batch, .. }) => break batch,
                Some(PortalFrame::Barrier { .. }) => {}
                other => panic!("restored process output unavailable: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(totals(&[result]), vec![110]);
    restored
        .source_untyped("events")
        .unwrap()
        .push_arrow(input_batch(&[("b", 1, 115_000)]))
        .unwrap();
    let mut seen = Vec::new();
    let timer = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match portal.next_frame().await {
                Some(PortalFrame::Batch { batch, .. }) => {
                    let kinds = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    seen.extend((0..kinds.len()).map(|row| kinds.value(row).to_string()));
                    if (0..kinds.len()).any(|row| kinds.value(row) == "inactive") {
                        break batch;
                    }
                }
                Some(PortalFrame::Barrier { .. }) => {}
                other => panic!("restored timer output unavailable: {other:?}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timer output missing; saw {seen:?}; fault: {:?}",
            restored.last_fault()
        )
    });
    assert_eq!(totals(&[timer]).last(), Some(&110));
    restored.shutdown().await.unwrap();
}

#[cfg(feature = "cluster")]
mod vnode_transition {
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    use laminar_core::checkpoint::{CheckpointAssignmentFence, CheckpointParticipant};
    use laminar_core::state::{NodeId, PartitionKeyCodecV1};
    use rustc_hash::FxHashSet;
    use uuid::Uuid;

    use super::*;
    use crate::operator_graph::{
        ManagedVnodeRestore, ManagedVnodeTransition, ManagedVnodeTransitionMode,
        ManagedWholeRestore, OperatorCheckpoint,
    };

    fn vnode(key: &str) -> u32 {
        let codec = PartitionKeyCodecV1::try_new([DataType::Utf8]).unwrap();
        let encoded = codec
            .encode_columns(&[Arc::new(StringArray::from(vec![key]))])
            .unwrap();
        PartitionKeyCodecV1::vnode_for_encoded(encoded.row(0).data(), NonZeroU32::new(256).unwrap())
    }

    fn fence(version: u64, owners: &[NodeId]) -> CheckpointAssignmentFence {
        let participants = owners
            .iter()
            .map(|owner| owner.0)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|node_id| CheckpointParticipant {
                node_id,
                boot_incarnation: Uuid::from_u128(u128::from(node_id)),
            })
            .collect();
        CheckpointAssignmentFence::from_owner_map(
            version,
            &owners.iter().map(|owner| owner.0).collect::<Vec<_>>(),
            participants,
        )
        .unwrap()
    }

    fn image(operator: &mut ProcessFunctionOperator) -> (Vec<u8>, Vec<(u32, Vec<u8>)>) {
        let mut required = vec![vnode("a"), vnode("b"), vnode("c")];
        required.sort_unstable();
        let frames = operator
            .checkpoint_vnodes(&required, 256, u64::MAX)
            .unwrap()
            .unwrap()
            .into_iter()
            .map(|frame| {
                (
                    frame.vnode,
                    frame
                        .state
                        .unwrap()
                        .materialize(&mut 0, u64::MAX)
                        .unwrap()
                        .to_vec(),
                )
            })
            .collect();
        (operator.checkpoint().unwrap().unwrap().data, frames)
    }

    #[derive(Clone)]
    struct Fixture {
        owners: Vec<NodeId>,
        predecessor: CheckpointAssignmentFence,
        installed: CheckpointAssignmentFence,
        target: CheckpointAssignmentFence,
        donor_metadata: Vec<u8>,
        acquired_metadata: Vec<u8>,
        original: Vec<(u32, Vec<u8>)>,
        acquired: Vec<u8>,
    }

    impl Fixture {
        async fn new(binding: ProcessFunctionDescriptor) -> Self {
            Self::with_handler(binding, Arc::new(AccountActivity)).await
        }

        async fn with_handler(
            binding: ProcessFunctionDescriptor,
            handler: Arc<dyn NativeProcessFunction>,
        ) -> Self {
            assert_ne!(vnode("a"), vnode("b"));
            assert_ne!(vnode("a"), vnode("c"));
            assert_ne!(vnode("b"), vnode("c"));
            let mut donor =
                ProcessFunctionOperator::new(binding.clone(), Arc::clone(&handler), 256).unwrap();
            let mut acquired = ProcessFunctionOperator::new(binding, handler, 256).unwrap();
            let frontier = [InputFrontier {
                watermark: Some(105),
                idle: false,
            }];
            donor
                .process_with_frontiers(
                    &[vec![input_batch(&[
                        ("a", 60, 100_000),
                        ("b", 5, 101_000),
                        ("a", 50, 102_000),
                    ])]],
                    &frontier,
                )
                .await
                .unwrap();
            acquired
                .process_with_frontiers(&[vec![input_batch(&[("c", 9, 102_000)])]], &frontier)
                .await
                .unwrap();
            let (donor_metadata, mut original) = image(&mut donor);
            original.retain(|(slot, _)| *slot != vnode("c"));
            let (acquired_metadata, acquired) = image(&mut acquired);
            let acquired = acquired
                .into_iter()
                .find(|(slot, _)| *slot == vnode("c"))
                .unwrap()
                .1;
            let mut owners = vec![NodeId(7); 256];
            owners[vnode("c") as usize] = NodeId(8);
            let predecessor = fence(6, &owners);
            let installed = fence(7, &owners);
            let mut target_owners = owners.clone();
            target_owners[vnode("b") as usize] = NodeId(8);
            target_owners[vnode("c") as usize] = NodeId(7);
            let target = fence(8, &target_owners);
            Self {
                owners,
                predecessor,
                installed,
                target,
                donor_metadata,
                acquired_metadata,
                original,
                acquired,
            }
        }

        fn bootstrap(&self, operator: &mut ProcessFunctionOperator) -> Result<(), DbError> {
            let restores = self
                .original
                .iter()
                .map(|(vnode, state)| ManagedVnodeRestore {
                    participant_id: 7,
                    vnode: *vnode,
                    state,
                })
                .collect::<Vec<_>>();
            let whole = [ManagedWholeRestore {
                participant_id: 7,
                state: &self.donor_metadata,
            }];
            operator.prepare_vnode_transition(ManagedVnodeTransition {
                predecessor: &self.predecessor,
                target: &self.installed,
                revoked: &FxHashSet::default(),
                restores: &restores,
                whole_restores: &whole,
                mode: ManagedVnodeTransitionMode::CheckpointBootstrap {
                    predecessor_owners: &self.owners,
                },
            })
        }

        fn transfer(&self, operator: &mut ProcessFunctionOperator) -> Result<(), DbError> {
            operator.prepare_vnode_transition(ManagedVnodeTransition {
                predecessor: &self.installed,
                target: &self.target,
                revoked: &FxHashSet::from_iter([vnode("b")]),
                restores: &[ManagedVnodeRestore {
                    participant_id: 8,
                    vnode: vnode("c"),
                    state: &self.acquired,
                }],
                whole_restores: &[ManagedWholeRestore {
                    participant_id: 8,
                    state: &self.acquired_metadata,
                }],
                mode: ManagedVnodeTransitionMode::Live,
            })
        }

        fn installed_operator(
            &self,
            binding: ProcessFunctionDescriptor,
        ) -> ProcessFunctionOperator {
            let mut operator =
                ProcessFunctionOperator::new(binding, Arc::new(AccountActivity), 256).unwrap();
            self.bootstrap(&mut operator).unwrap();
            operator.publish_vnode_transition();
            operator.finish_vnode_transition();
            operator
        }
    }

    #[tokio::test]
    async fn a_new_handler_version_continues_the_state_of_a_stopped_cluster() {
        let fixture = Fixture::new(descriptor()).await;
        let mut upgraded = descriptor();
        upgraded.implementation_digest = "b".repeat(64);
        upgraded.timer_names.push("second".into());
        let mut operator = fixture.installed_operator(upgraded.clone());
        let output = operator
            .process_with_frontiers(
                &[vec![input_batch(&[("a", 1, 106_000)])]],
                &[InputFrontier {
                    watermark: Some(106),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), [111]);

        upgraded.timer_names = vec!["second".into()];
        let mut operator =
            ProcessFunctionOperator::new(upgraded, Arc::new(AccountActivity), 256).unwrap();
        let error = fixture.bootstrap(&mut operator).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no longer declares timer 'inactive'"),
            "{error}"
        );
    }

    /// Also has a timer of the wall clock that never comes due.
    struct AuditedActivity;

    impl EachActivation for AuditedActivity {
        fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
            let mut proposal = AccountActivity.activate(activation)?;
            if activation.amount.is_some() {
                let audit = TimerOperation::Set { at_us: i64::MAX };
                proposal.timers.push(("audit", audit));
            }
            Ok(proposal)
        }
    }

    #[tokio::test]
    async fn a_moved_key_keeps_its_expiry_and_the_timers_of_both_clocks() {
        let binding = ProcessFunctionDescriptor {
            processing_time_timer_names: vec!["audit".into()],
            state_ttl: Some(Duration::from_millis(10)),
            ..descriptor()
        };
        let fixture = Fixture::with_handler(binding.clone(), Arc::new(AuditedActivity)).await;
        let mut operator =
            ProcessFunctionOperator::new(binding, Arc::new(AuditedActivity), 256).unwrap();
        for step in [Fixture::bootstrap, Fixture::transfer] {
            step(&fixture, &mut operator).unwrap();
            operator.publish_vnode_transition();
            operator.finish_vnode_transition();
        }
        let size = |operator: &ProcessFunctionOperator| {
            let size = operator.process_state_size().unwrap();
            (size.keys, size.timers)
        };
        assert_eq!(size(&operator), (2, 4));
        let frame_of = |frames: &[(u32, Vec<u8>)], key: &str| {
            let frame = frames.iter().find(|(slot, _)| *slot == vnode(key));
            frame.unwrap().1.clone()
        };
        let (_, frames) = image(&mut operator);
        assert_eq!(frame_of(&frames, "a"), frame_of(&fixture.original, "a"));
        assert_eq!(frame_of(&frames, "c"), fixture.acquired);

        // The timer at the expiry still finds the state. The key is gone in the step after it.
        let mut output = Vec::new();
        for watermark in [111, 112, 113] {
            let frontier = InputFrontier {
                watermark: Some(watermark),
                idle: false,
            };
            let step = operator.process_with_frontiers(&[], &[frontier]).await;
            output.extend(step.unwrap());
        }
        let mut fired = activity_rows(&output);
        fired.sort();
        assert_eq!(
            fired,
            [
                ("a".into(), "inactive".into(), 110, false, 112_000),
                ("c".into(), "inactive".into(), 9, false, 112_000),
            ]
        );
        assert_eq!(size(&operator), (0, 0));
        let live = operator.managed_state_accounting().unwrap().live;
        assert!(live < 1_024, "{live} bytes are left");
    }

    #[tokio::test]
    async fn bootstrap_abort_retry_and_publish_preserve_state_and_timers() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        let before = image(&mut operator);
        fixture.bootstrap(&mut operator).unwrap();
        let staged = operator.managed_state_accounting().unwrap();
        assert_eq!(staged.live, 0);
        assert!(staged.prepared > 0);
        assert_eq!(staged.retired, 0);
        assert_eq!(image(&mut operator), before);
        assert!(fixture.bootstrap(&mut operator).is_err());
        assert!(operator
            .restore(OperatorCheckpoint {
                data: before.0.clone()
            })
            .is_err());
        assert!(operator
            .restore_vnode(before.1[0].0, 256, &before.1[0].1)
            .is_err());
        operator.abort_vnode_transition();
        assert_eq!(operator.managed_state_accounting().unwrap(), staged);
        assert_eq!(image(&mut operator), before);
        assert!(fixture.bootstrap(&mut operator).is_err());
        operator.finish_vnode_transition();
        assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        fixture.bootstrap(&mut operator).unwrap();
        operator.publish_vnode_transition();
        let published = operator.managed_state_accounting().unwrap();
        assert!(published.live > 0);
        assert_eq!(published.prepared, 0);
        assert!(published.retired > 0);
        operator.finish_vnode_transition();
        assert_eq!(operator.managed_state_accounting().unwrap().retired, 0);
        let output = operator
            .process_with_frontiers(
                &[],
                &[InputFrontier {
                    watermark: Some(112),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&output),
            vec![
                ("b".into(), "inactive".into(), 5, false, 111_000),
                ("a".into(), "inactive".into(), 110, false, 112_000),
            ]
        );
        let output = operator
            .process_with_frontiers(
                &[vec![input_batch(&[("a", 1, 120_000)])]],
                &[InputFrontier {
                    watermark: Some(120),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), vec![111]);
    }

    #[tokio::test]
    async fn startup_assignment_binds_restored_state_without_changing_its_cut() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        operator
            .restore(OperatorCheckpoint {
                data: fixture.donor_metadata.clone(),
            })
            .unwrap();
        for (vnode, frame) in &fixture.original {
            operator.restore_vnode(*vnode, 256, frame).unwrap();
        }
        let before = image(&mut operator);
        let accounting = operator.managed_state_accounting();
        let owned = (0..256)
            .filter(|slot| *slot != vnode("c"))
            .collect::<Vec<_>>();
        operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .unwrap();
        operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .unwrap();
        assert_eq!(image(&mut operator), before);
        assert_eq!(operator.managed_state_accounting(), accounting);
        assert!(operator
            .bind_startup_assignment(&fixture.target, &owned)
            .is_err());
        fixture.transfer(&mut operator).unwrap();
        operator.abort_vnode_transition();
        operator.finish_vnode_transition();
        let output = operator
            .process_with_frontiers(
                &[],
                &[InputFrontier {
                    watermark: Some(112),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&output),
            vec![
                ("b".into(), "inactive".into(), 5, false, 111_000),
                ("a".into(), "inactive".into(), 110, false, 112_000),
            ]
        );
    }

    #[tokio::test]
    async fn startup_assignment_rejects_foreign_state_and_invalid_rosters_atomically() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        operator
            .restore(OperatorCheckpoint {
                data: fixture.donor_metadata.clone(),
            })
            .unwrap();
        for (vnode, frame) in &fixture.original {
            operator.restore_vnode(*vnode, 256, frame).unwrap();
        }
        let before = image(&mut operator);
        let mut owned = vec![vnode("a"), vnode("b")];
        owned.sort_unstable();
        for invalid in [
            vec![],
            vec![vnode("a")],
            vec![vnode("b")],
            vec![256],
            vec![0, 0],
        ] {
            assert!(operator
                .bind_startup_assignment(&fixture.installed, &invalid)
                .is_err());
            assert_eq!(image(&mut operator), before);
        }
        let mut reversed = owned.clone();
        reversed.reverse();
        assert!(operator
            .bind_startup_assignment(&fixture.installed, &reversed)
            .is_err());
        assert!(operator
            .bind_startup_assignment(&fence(7, &[NodeId(7); 4]), &owned)
            .is_err());
        let mut malformed = fixture.installed.clone();
        malformed.participants.clear();
        assert!(operator
            .bind_startup_assignment(&malformed, &owned)
            .is_err());
        assert_eq!(image(&mut operator), before);
        operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .unwrap();
        assert_eq!(image(&mut operator), before);
        fixture.transfer(&mut operator).unwrap();
        operator.abort_vnode_transition();
        operator.finish_vnode_transition();
    }

    #[tokio::test]
    async fn startup_assignment_requires_fresh_state_and_finished_transition_cleanup() {
        let fixture = Fixture::new(descriptor()).await;
        let owned = (0..256)
            .filter(|slot| *slot != vnode("c"))
            .collect::<Vec<_>>();
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        let before = image(&mut operator);
        fixture.bootstrap(&mut operator).unwrap();
        assert!(operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .is_err());
        operator.abort_vnode_transition();
        assert!(operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .is_err());
        operator.finish_vnode_transition();
        operator
            .bind_startup_assignment(&fixture.installed, &owned)
            .unwrap();
        assert_eq!(image(&mut operator), before);
        let mut running =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        assert!(operator
            .restore(OperatorCheckpoint {
                data: before.0.clone()
            })
            .is_err());
        assert!(operator
            .restore_vnode(before.1[0].0, 256, &before.1[0].1)
            .is_err());
        assert_eq!(image(&mut operator), before);
        running
            .process_with_frontiers(
                &[vec![input_batch(&[("a", 1, 100_000)])]],
                &[InputFrontier {
                    watermark: Some(95),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        let before = image(&mut running);
        assert!(running
            .bind_startup_assignment(&fixture.installed, &owned)
            .is_err());
        assert_eq!(image(&mut running), before);
    }

    #[tokio::test]
    async fn live_transfer_preserves_retained_key_and_retires_revoked_timer() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator = fixture.installed_operator(descriptor());
        let before = image(&mut operator);
        fixture.transfer(&mut operator).unwrap();
        assert_eq!(image(&mut operator), before);
        operator.abort_vnode_transition();
        operator.finish_vnode_transition();
        assert_eq!(image(&mut operator), before);
        fixture.transfer(&mut operator).unwrap();
        operator.publish_vnode_transition();
        assert!(operator.managed_state_accounting().unwrap().retired > 0);
        assert!(fixture.transfer(&mut operator).is_err());
        operator.finish_vnode_transition();
        let after = image(&mut operator);
        assert_eq!(before.0, after.0);
        assert_ne!(before.1, after.1);
        let output = operator
            .process_with_frontiers(
                &[],
                &[InputFrontier {
                    watermark: Some(112),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&output),
            vec![
                ("a".into(), "inactive".into(), 110, false, 112_000),
                ("c".into(), "inactive".into(), 9, false, 112_000),
            ]
        );
        let output = operator
            .process_with_frontiers(
                &[vec![input_batch(&[("a", 1, 120_000), ("c", 1, 120_000)])]],
                &[InputFrontier {
                    watermark: Some(120),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), vec![111, 10]);
    }

    #[tokio::test]
    async fn transition_rejects_stale_fence_and_unbound_live_operator() {
        let fixture = Fixture::new(descriptor()).await;
        let mut unbound =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        assert!(fixture
            .transfer(&mut unbound)
            .unwrap_err()
            .to_string()
            .contains("installed assignment"));
        let mut operator = fixture.installed_operator(descriptor());
        let before = image(&mut operator);
        for change in 0..3 {
            let mut invalid = fixture.clone();
            match change {
                0 => invalid.installed.assignment_version -= 1,
                1 => invalid.installed.participants[0].boot_incarnation = Uuid::from_u128(100),
                2 => invalid.target.assignment_version += 1,
                _ => unreachable!(),
            }
            assert!(invalid.transfer(&mut operator).is_err());
            assert_eq!(image(&mut operator), before);
            assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        }
        fixture.transfer(&mut operator).unwrap();
        operator.abort_vnode_transition();
        operator.finish_vnode_transition();
    }

    #[tokio::test]
    async fn bootstrap_rejects_invalid_donor_binding_and_vnode_frames_atomically() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        let before = image(&mut operator);
        for change in 0..6 {
            let mut invalid = fixture.clone();
            match change {
                0 => {
                    let mut metadata: serde_json::Value =
                        serde_json::from_slice(&invalid.donor_metadata).unwrap();
                    metadata["state_contract_sha256"] = serde_json::json!("f".repeat(64));
                    invalid.donor_metadata = serde_json::to_vec(&metadata).unwrap();
                }
                1 => invalid.original.last_mut().unwrap().1 = b"{".to_vec(),
                2 => invalid.original.push(invalid.original[0].clone()),
                3 => invalid.original[0].0 = 256,
                4 => invalid.owners[vnode("a") as usize] = NodeId(8),
                5 => invalid.donor_metadata.clear(),
                _ => unreachable!(),
            }
            assert!(invalid.bootstrap(&mut operator).is_err(), "case {change}");
            assert_eq!(image(&mut operator), before, "case {change}");
            assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        }
        fixture.bootstrap(&mut operator).unwrap();
        operator.abort_vnode_transition();
        operator.finish_vnode_transition();
    }

    #[tokio::test]
    async fn bootstrap_merges_donors_and_needs_the_metadata_of_each_once() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator =
            ProcessFunctionOperator::new(descriptor(), Arc::new(AccountActivity), 256).unwrap();
        let before = image(&mut operator);
        let target = fence(7, &vec![NodeId(7); 256]);
        for change in 0..3 {
            let mut frames = fixture.original.clone();
            frames.push((vnode("c"), fixture.acquired.clone()));
            frames.sort_unstable_by_key(|(vnode, _)| *vnode);
            let mut whole = vec![
                (7, fixture.donor_metadata.clone()),
                (8, fixture.acquired_metadata.clone()),
            ];
            match change {
                0 => {
                    whole.pop();
                }
                1 => whole.push(whole[0].clone()),
                2 => whole[1].0 = 9,
                _ => unreachable!(),
            }
            let restores = frames
                .iter()
                .map(|(slot, state)| ManagedVnodeRestore {
                    participant_id: if *slot == vnode("c") { 8 } else { 7 },
                    vnode: *slot,
                    state,
                })
                .collect::<Vec<_>>();
            let whole_restores = whole
                .iter()
                .map(|(participant_id, state)| ManagedWholeRestore {
                    participant_id: *participant_id,
                    state,
                })
                .collect::<Vec<_>>();
            assert!(
                operator
                    .prepare_vnode_transition(ManagedVnodeTransition {
                        predecessor: &fixture.predecessor,
                        target: &target,
                        revoked: &FxHashSet::default(),
                        restores: &restores,
                        whole_restores: &whole_restores,
                        mode: ManagedVnodeTransitionMode::CheckpointBootstrap {
                            predecessor_owners: &fixture.owners
                        },
                    })
                    .is_err(),
                "case {change}"
            );
            assert_eq!(image(&mut operator), before);
            assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        }
        let mut frames = fixture.original.clone();
        frames.push((vnode("c"), fixture.acquired.clone()));
        frames.sort_unstable_by_key(|(slot, _)| *slot);
        let restores = frames
            .iter()
            .map(|(slot, state)| ManagedVnodeRestore {
                participant_id: if *slot == vnode("c") { 8 } else { 7 },
                vnode: *slot,
                state,
            })
            .collect::<Vec<_>>();
        let whole_restores = [
            ManagedWholeRestore {
                participant_id: 7,
                state: &fixture.donor_metadata,
            },
            ManagedWholeRestore {
                participant_id: 8,
                state: &fixture.acquired_metadata,
            },
        ];
        operator
            .prepare_vnode_transition(ManagedVnodeTransition {
                predecessor: &fixture.predecessor,
                target: &target,
                revoked: &FxHashSet::default(),
                restores: &restores,
                whole_restores: &whole_restores,
                mode: ManagedVnodeTransitionMode::CheckpointBootstrap {
                    predecessor_owners: &fixture.owners,
                },
            })
            .unwrap();
        operator.publish_vnode_transition();
        operator.finish_vnode_transition();
        let output = operator
            .process_with_frontiers(
                &[],
                &[InputFrontier {
                    watermark: Some(112),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), vec![5, 110, 9]);
    }

    #[tokio::test]
    async fn a_live_transfer_leaves_each_key_at_the_watermark_it_had() {
        let mut fixture = Fixture::new(descriptor()).await;
        let mut operator = fixture.installed_operator(descriptor());
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&fixture.acquired_metadata).unwrap();
        assert_eq!(metadata["watermark_us"], 105_000);
        metadata["watermark_us"] = serde_json::json!(103_000);
        fixture.acquired_metadata = serde_json::to_vec(&metadata).unwrap();
        fixture.transfer(&mut operator).unwrap();
        operator.publish_vnode_transition();
        operator.finish_vnode_transition();
        let output = operator
            .process_with_frontiers(
                &[vec![input_batch(&[
                    ("a", 1, 104_000),
                    ("a", 2, 105_000),
                    ("c", 1, 104_000),
                    ("c", 1, 102_000),
                ])]],
                &[InputFrontier {
                    watermark: Some(104),
                    idle: false,
                }],
            )
            .await
            .unwrap();
        // The donor of `c` was at 103 ms, and this node at 105 ms.
        assert_eq!(totals(&output), vec![112, 10]);
    }

    #[tokio::test]
    async fn transition_reserves_temporary_state_and_checks_final_key_timer_limits() {
        let fixture = Fixture::new(descriptor()).await;
        let mut operator = fixture.installed_operator(descriptor());
        let before = image(&mut operator);
        operator.set_managed_state_budget(operator.managed_state_accounting().unwrap().live);
        assert!(matches!(
            fixture.transfer(&mut operator),
            Err(DbError::ManagedStateBudgetExceeded { .. })
        ));
        assert_eq!(image(&mut operator), before);
        assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        for change in 0..3 {
            let mut binding = descriptor();
            match change {
                0 => binding.limits.max_keys = 2,
                1 => binding.limits.max_timers = 2,
                2 => binding.limits.max_state_bytes = 512,
                _ => unreachable!(),
            }
            let fixture = Fixture::new(binding.clone()).await;
            let mut operator = fixture.installed_operator(binding);
            let before = image(&mut operator);
            let mut target_owners = fixture.owners.clone();
            target_owners[vnode("c") as usize] = NodeId(7);
            let target = fence(8, &target_owners);
            let result = operator.prepare_vnode_transition(ManagedVnodeTransition {
                predecessor: &fixture.installed,
                target: &target,
                revoked: &FxHashSet::default(),
                restores: &[ManagedVnodeRestore {
                    participant_id: 8,
                    vnode: vnode("c"),
                    state: &fixture.acquired,
                }],
                whole_restores: &[ManagedWholeRestore {
                    participant_id: 8,
                    state: &fixture.acquired_metadata,
                }],
                mode: ManagedVnodeTransitionMode::Live,
            });
            assert!(result.is_err(), "case {change}");
            assert_eq!(image(&mut operator), before);
            assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        }
    }
}

mod shared_checkpoint {
    use std::collections::{BTreeMap, HashMap};

    use bytes::Bytes;
    use laminar_core::checkpoint::{
        checkpoint_manifest_bytes, checkpoint_sha256, ByteRange, ChannelProgress,
        CheckpointAssignmentFence, CheckpointManifest, CheckpointParticipant, CheckpointScope,
        CheckpointStore, CommittedCheckpointIndex, CommittedParticipantRef, ConnectorCheckpoint,
        LeaderProof, LeaderProofOwner, ObjectStoreCheckpointStore, StateFrame, StateFrameKey,
        COMMITTED_CHECKPOINT_INDEX_VERSION,
    };
    use laminar_core::checkpoint_decision::{CheckpointOutcome, CheckpointVerdict};
    use laminar_core::state::KeyGroupCount;
    use object_store::local::LocalFileSystem;
    use uuid::Uuid;

    use super::*;
    use crate::recovery_manager::{ClusterRecoveryTarget, RecoveredState, RecoveryManager};

    const DEPLOYMENT: &str = "00000000-0000-0000-0000-000000000001";
    const OWNER: u64 = 7;

    pub(super) struct Fixture {
        directory: tempfile::TempDir,
        committed: CommittedCheckpointIndex,
        outcome: CheckpointOutcome,
    }

    impl Fixture {
        fn store(&self) -> ObjectStoreCheckpointStore {
            ObjectStoreCheckpointStore::new(
                Arc::new(LocalFileSystem::new_with_prefix(self.directory.path()).unwrap()),
                "process-recovery",
            )
            .with_key_group_count(KeyGroupCount::try_from(256_u16).unwrap())
            .with_participant_id(OWNER)
        }

        fn target(&self) -> ClusterRecoveryTarget {
            ClusterRecoveryTarget {
                assignment: self.committed.assignment_fence.clone().unwrap(),
                owned_vnodes: (0..256).collect(),
                max_graph_payload_bytes: 1024 * 1024,
            }
        }

        async fn recover(&self, target: ClusterRecoveryTarget) -> Result<RecoveredState, DbError> {
            let store = self.store();
            RecoveryManager::new(
                &store,
                &self.committed.pipeline_identity,
                DEPLOYMENT,
                CheckpointScope::Cluster,
            )
            .recover_committed_for_target(&self.outcome, &self.committed, Some(target))
            .await
        }

        pub(super) async fn restore_graph(
            &self,
            graph: OperatorGraph,
        ) -> Result<OperatorGraph, DbError> {
            let recovered = self.recover(self.target()).await?;
            let mut whole = Vec::new();
            let mut vnodes = Vec::new();
            for frame in recovered.state_frames {
                assert_eq!(frame.participant_id, OWNER);
                match frame.key {
                    StateFrameKey::OperatorWhole { operator_id } => whole.push((
                        operator_id.strip_prefix("graph:").unwrap().to_owned(),
                        frame.payload,
                    )),
                    StateFrameKey::Vnode { operator_id, vnode } => vnodes.push((
                        operator_id.strip_prefix("graph:").unwrap().to_owned(),
                        u32::from(vnode),
                        frame.payload,
                    )),
                }
            }
            graph
                .restore_state_frames(&whole, &vnodes, 256)
                .map(|(graph, _)| graph)
        }
    }

    pub(super) async fn persist(graph: &mut OperatorGraph) -> Fixture {
        let key_groups = KeyGroupCount::try_from(256_u16).unwrap();
        let boot = Uuid::from_u128(7);
        let fence = CheckpointAssignmentFence::from_owner_map(
            7,
            &[OWNER; 256],
            vec![CheckpointParticipant {
                node_id: OWNER,
                boot_incarnation: boot,
            }],
        )
        .unwrap();
        let mut manifest = CheckpointManifest::new_with_key_group_count(1, 1, key_groups);
        manifest.bind_participant(OWNER);
        manifest.deployment_id = DEPLOYMENT.into();
        manifest.assignment_fence = Some(fence.clone());
        manifest.reassignment_portable = true;
        manifest.owned_vnodes = (0..256).collect();
        manifest.source_names = vec!["events".into()];
        manifest.source_offsets.insert(
            "events".into(),
            ConnectorCheckpoint::with_offsets(HashMap::from([("partition-0".into(), "3".into())])),
        );
        manifest.channel_progress.push(ChannelProgress {
            participant_id: OWNER,
            source_name: "events".into(),
            input_channel: b"partition-0".to_vec(),
            watermark: Some(105),
            idle: false,
        });
        manifest.checkpoint_watermark = Some(105);
        let (whole, vnodes) = materialize(graph.capture_state(1024 * 1024).unwrap());
        let frames = whole
            .into_iter()
            .map(|(name, payload)| {
                (
                    StateFrameKey::OperatorWhole {
                        operator_id: format!("graph:{name}"),
                    },
                    payload,
                )
            })
            .chain(vnodes.into_iter().map(|(name, vnode, payload)| {
                (
                    StateFrameKey::Vnode {
                        operator_id: format!("graph:{name}"),
                        vnode: u16::try_from(vnode).unwrap(),
                    },
                    payload,
                )
            }));
        let mut data = Vec::new();
        for (key, payload) in frames {
            manifest.state_frames.push(StateFrame {
                key,
                chunk: manifest.node_data.chunk,
                range: ByteRange {
                    offset: data.len() as u64,
                    length: payload.len() as u64,
                },
                sha256: checkpoint_sha256(&payload),
            });
            data.extend_from_slice(&payload);
        }
        manifest.node_data.object_length = data.len() as u64;
        manifest.node_data.sha256 = checkpoint_sha256(&data);
        let participant = CommittedParticipantRef::from_manifest(
            &manifest,
            &checkpoint_manifest_bytes(&manifest).unwrap(),
        )
        .unwrap();
        let committed = CommittedCheckpointIndex {
            version: COMMITTED_CHECKPOINT_INDEX_VERSION,
            deployment_id: DEPLOYMENT.into(),
            pipeline_identity: manifest.pipeline_identity.clone(),
            epoch: 1,
            checkpoint_id: 1,
            predecessor: None,
            scope: CheckpointScope::Cluster,
            vnode_count: 256,
            assignment_fence: Some(fence.clone()),
            reassignment_portable: true,
            participants: vec![participant],
            source_names: manifest.source_names.clone(),
            source_offsets: BTreeMap::from([(
                "events".into(),
                manifest.source_offsets["events"].clone(),
            )]),
            channel_progress: manifest.channel_progress.clone(),
            source_watermarks: BTreeMap::from([("events".into(), 105)]),
            checkpoint_watermark: Some(105),
            view_frontiers: Default::default(),
        };
        let (_, reference) = committed.encode_and_reference().unwrap();
        let fixture = Fixture {
            directory: tempfile::tempdir().unwrap(),
            committed,
            outcome: CheckpointOutcome {
                version: 3,
                scope: CheckpointScope::Cluster,
                epoch: 1,
                checkpoint_id: 1,
                deployment_id: DEPLOYMENT.into(),
                assignment_fence: Some(fence),
                leader_proof: Some(LeaderProof {
                    owner: LeaderProofOwner {
                        node_id: OWNER,
                        boot_id: boot,
                        process_term: 1,
                    },
                    fencing_token: 1,
                }),
                committed_checkpoint: Some(reference),
                verdict: CheckpointVerdict::Commit,
            },
        };
        fixture
            .store()
            .save_checkpoint(&manifest, &[Bytes::from(data)])
            .await
            .unwrap();
        fixture
    }

    #[tokio::test]
    async fn one_owner_checkpoint_restores_process_state_timers_and_source_cut() {
        let mut original = build_graph(descriptor(), Arc::new(AccountActivity))
            .initialize_managed_state()
            .await
            .unwrap();
        original
            .execute_cycle(
                &source(&[("a", 60, 100_000), ("b", 5, 101_000), ("a", 50, 102_000)]),
                105,
                None,
            )
            .await
            .unwrap();
        let fixture = persist(&mut original).await;
        drop(original);
        let recovered = fixture.recover(fixture.target()).await.unwrap();
        assert_eq!(
            recovered.source_offsets()["events"].offsets["partition-0"],
            "3"
        );
        assert_eq!(recovered.checkpoint_watermark(), Some(105));
        assert_eq!(recovered.state_frames.len(), 257);
        assert!(!recovered.reassigned);
        let fresh = build_graph(descriptor(), Arc::new(AccountActivity))
            .initialize_managed_state()
            .await
            .unwrap();
        let mut restored = fixture.restore_graph(fresh).await.unwrap();
        let output = restored
            .execute_cycle(&FxHashMap::default(), 112, None)
            .await
            .unwrap();
        let mut rows = activity_rows(&output["activity"]);
        rows.sort();
        assert_eq!(
            rows,
            vec![
                ("a".into(), "inactive".into(), 110, false, 112_000),
                ("b".into(), "inactive".into(), 5, false, 111_000),
            ]
        );
        let output = restored
            .execute_cycle(&source(&[("a", 1, 120_000)]), 120, None)
            .await
            .unwrap();
        assert_eq!(totals(&output["activity"]), vec![111]);
    }

    #[tokio::test]
    async fn one_owner_checkpoint_rejects_changed_authority_roster_and_state_contract() {
        let mut original = build_graph(descriptor(), Arc::new(AccountActivity))
            .initialize_managed_state()
            .await
            .unwrap();
        original
            .execute_cycle(
                &source(&[("a", 60, 100_000), ("b", 5, 101_000), ("a", 50, 102_000)]),
                105,
                None,
            )
            .await
            .unwrap();
        let fixture = persist(&mut original).await;
        for (version, boot) in [(6, 7), (7, 8)] {
            let mut target = fixture.target();
            target.assignment = CheckpointAssignmentFence::from_owner_map(
                version,
                &[OWNER; 256],
                vec![CheckpointParticipant {
                    node_id: OWNER,
                    boot_incarnation: Uuid::from_u128(boot),
                }],
            )
            .unwrap();
            assert!(fixture.recover(target).await.is_err());
        }
        let mut target = fixture.target();
        target.owned_vnodes.pop();
        assert!(fixture.recover(target).await.is_err());
        let mut target = fixture.target();
        target.max_graph_payload_bytes = 1;
        let error = fixture.recover(target).await.unwrap_err();
        assert!(matches!(error, DbError::ManagedStateBudgetExceeded { .. }));

        let mut changed = descriptor();
        changed.pipeline_state_id.push('x');
        let fresh = build_graph(changed, Arc::new(AccountActivity))
            .initialize_managed_state()
            .await
            .unwrap();
        let error = fixture.restore_graph(fresh).await.err().unwrap();
        assert!(error.to_string().contains("state contract"), "{error}");
        assert!(fixture.recover(fixture.target()).await.is_ok());
    }
}

#[cfg(feature = "process-remote")]
pub(crate) mod remote_pipeline {
    use std::path::Path;

    use async_trait::async_trait;
    use laminar_connectors::checkpoint::SourceCheckpoint;
    use laminar_connectors::config::{ConnectorConfig, ConnectorInfo};
    use laminar_connectors::connector::{
        SourceBatch, SourceConnector, SourceConsistency, SourceContract, SourceInputMode,
        SourcePosition, SourceStart, SourceTopology,
    };
    use laminar_connectors::error::ConnectorError;
    use laminar_connectors::registry::ConnectorRegistry;
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::process_function::remote::{
        LocalPythonWorker, LocalPythonWorkerConfig, RemoteProcessClient, RustReferenceWorker,
    };
    use crate::process_function::{KeyedRows, ProcessCall};

    pub(crate) async fn worker_client(
        descriptor: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
        timeout: Duration,
    ) -> (
        Arc<RemoteProcessClient>,
        CancellationToken,
        tokio::task::JoinHandle<Result<(), DbError>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let worker = RustReferenceWorker::new(descriptor.clone(), handler, 4).unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(worker.serve_loopback(listener, shutdown.clone()));
        let client =
            RemoteProcessClient::connect(&format!("http://{address}"), descriptor, 4, timeout)
                .await
                .unwrap();
        (Arc::new(client), shutdown, task)
    }

    fn remote_graph(
        binding: ProcessFunctionDescriptor,
        client: Arc<RemoteProcessClient>,
        runtime: tokio::runtime::Handle,
    ) -> OperatorGraph {
        let mut graph = OperatorGraph::new(laminar_sql::create_session_context());
        graph.set_runtime_handle(runtime);
        graph.set_query_budget_ns(5_000_000_000);
        graph.register_source_schema("events".into(), input_schema());
        graph
            .add_process_function(&ProcessFunctionRegistration {
                output_name: "activity".into(),
                input_name: "events".into(),
                descriptor: binding,
                handler: Some(ProcessHandler::Remote(client)),
                catalog_generation: 1,
            })
            .unwrap();
        graph
    }

    async fn drain(graph: &mut OperatorGraph, watermark_ms: i64) -> Vec<RecordBatch> {
        let wake = graph.work_arrival_wake().unwrap();
        let mut output = Vec::new();
        for _ in 0..32 {
            if !graph.has_runnable_deferred_work() {
                tokio::time::timeout(Duration::from_secs(3), wake.notified())
                    .await
                    .unwrap();
            }
            let mut result = graph
                .execute_cycle(&FxHashMap::default(), watermark_ms, None)
                .await
                .unwrap();
            output.extend(result.remove("activity").unwrap_or_default());
            if graph.checkpoint_is_quiescent() && !graph.has_runnable_deferred_work() {
                return output;
            }
        }
        panic!("remote graph did not drain within 32 completion steps");
    }

    fn python_config(python: String) -> LocalPythonWorkerConfig {
        let repository = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let example = repository.join("examples/process_python");
        let mut python_paths = vec![repository.join("python/laminardb_process")];
        if let Some(dependencies) = std::env::var_os("LAMINAR_PROCESS_PYTHON_DEPS") {
            let path = std::path::PathBuf::from(dependencies);
            python_paths.push(if path.is_absolute() {
                path
            } else {
                repository.join(path)
            });
        }
        LocalPythonWorkerConfig {
            python: python.into(),
            manifest: example.join("handler.manifest.json"),
            handler_file: example.join("handler.py"),
            python_paths,
            max_in_flight: 2,
            timeout: Duration::from_secs(5),
        }
    }

    fn python_input(key: &str, amount: i64, at_us: i64) -> RecordBatch {
        RecordBatch::try_new(
            input_schema_for_python(),
            vec![
                Arc::new(StringArray::from(vec![key])),
                Arc::new(Int64Array::from(vec![amount])),
                Arc::new(TimestampMicrosecondArray::from(vec![at_us])),
            ],
        )
        .unwrap()
    }

    /// A worker that exits at the second input as often as `crashes` says. Also returns the file with
    /// the count of crashes that are left.
    fn crash_on_second_python_config(
        python: &str,
        directory: &Path,
        crashes: usize,
    ) -> (LocalPythonWorkerConfig, std::path::PathBuf) {
        let crashes_left = directory.join("crashes-left");
        std::fs::write(&crashes_left, crashes.to_string()).unwrap();
        let crashes_literal = serde_json::to_string(&crashes_left.to_string_lossy()).unwrap();
        let handler = format!(
            r#"import os
from pathlib import Path
import pyarrow as pa
from laminardb_process import ActivationRows, Changes

CRASHES_LEFT = Path({crashes_literal})

OUTPUT_SCHEMA = pa.schema([
    pa.field("key", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])

def handle(call):
    amounts = call.rows.column("amount").to_pylist()
    crashes_left = int(CRASHES_LEFT.read_text())
    if 50 in amounts and crashes_left > 0:
        CRASHES_LEFT.write_text(str(crashes_left - 1))
        os._exit(47)
    totals_by_key = call.state.column("total").to_pylist()
    totals = []
    for key, amount in zip(call.key_indices.to_pylist(), amounts):
        totals_by_key[key] = (totals_by_key[key] or 0) + amount
        totals.append(totals_by_key[key])
    totals = pa.array(totals, pa.int64())
    output = [call.rows.column("key"), totals, call.rows.column("ts")]
    return Changes(
        output=ActivationRows(pa.record_batch(output, schema=OUTPUT_SCHEMA)),
        state=ActivationRows(pa.record_batch([totals], schema=call.state.schema)),
    )
"#
        );
        let config = python_test_handler_config(python, directory, &handler);
        (config, crashes_left)
    }

    fn python_test_handler_config(
        python: &str,
        directory: &Path,
        handler: &str,
    ) -> LocalPythonWorkerConfig {
        let handler_path = directory.join("replay_handler.py");
        std::fs::write(&handler_path, handler).unwrap();
        let repository = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut descriptor = ProcessFunctionDescriptor::from_manifest_json(
            &std::fs::read(repository.join("examples/process_python/handler.manifest.json"))
                .unwrap(),
        )
        .unwrap();
        descriptor.runtime = ProcessRuntime::RemotePython {
            handler_function: "handle".into(),
        };
        descriptor.implementation_digest = format!("{:x}", Sha256::digest(handler.as_bytes()));
        let manifest_path = directory.join("manifest.json");
        std::fs::write(&manifest_path, descriptor.to_manifest_json().unwrap()).unwrap();
        let mut config = python_config(python.to_string());
        config.manifest = manifest_path;
        config.handler_file = handler_path;
        config.timeout = Duration::from_secs(15);
        config
    }

    fn pending_invocation_python_config(python: &str, directory: &Path) -> LocalPythonWorkerConfig {
        let entered =
            serde_json::to_string(&directory.join("invocation-entered").to_string_lossy()).unwrap();
        let release =
            serde_json::to_string(&directory.join("release-invocation").to_string_lossy()).unwrap();
        let handler = format!(
            r#"from pathlib import Path
import time
from handler import RunningTotal
from laminardb_process import KeyedRows

ENTERED = Path({entered})
RELEASE = Path({release})
running_total = RunningTotal()

def handle(call):
    if isinstance(call, KeyedRows) and 50 in call.rows.column("amount").to_pylist():
        with ENTERED.open("a", encoding="utf-8") as calls:
            calls.write("entered\n")
        deadline = time.monotonic() + 25
        while not RELEASE.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("pending invocation was not released")
            time.sleep(0.01)
    return running_total(call)
"#
        );
        let mut config = python_test_handler_config(python, directory, &handler);
        let repository = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        config
            .python_paths
            .push(repository.join("examples/process_python"));
        config
    }

    const REPLAY_SOURCE: &str = "process-replay-test";

    #[derive(Clone)]
    struct ReplaySourceControl {
        ready: tokio::sync::watch::Sender<usize>,
        starts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }

    impl ReplaySourceControl {
        fn new() -> Self {
            let (ready, _) = tokio::sync::watch::channel(0);
            Self {
                ready,
                starts: Arc::new(parking_lot::Mutex::new(Vec::new())),
            }
        }

        fn release(&self) {
            self.ready.send_modify(|cut| *cut += 1);
        }

        fn register(&self, registry: &ConnectorRegistry) -> Result<(), ConnectorError> {
            let ready = self.ready.subscribe();
            let starts = Arc::clone(&self.starts);
            registry.register_source(
                REPLAY_SOURCE,
                ConnectorInfo {
                    schema_capabilities:
                        laminar_connectors::schema::resolution::SchemaCapabilities::declared(false),
                    name: REPLAY_SOURCE.into(),
                    display_name: "Process replay test source".into(),
                    version: "1".into(),
                    is_source: true,
                    is_sink: false,
                    config_keys: Vec::new(),
                },
                Arc::new(move |_| {
                    Ok(Box::new(ReplaySource {
                        cursor: 0,
                        ready: ready.clone(),
                        starts: Arc::clone(&starts),
                    }))
                }),
            )
        }
    }

    struct ReplaySource {
        cursor: usize,
        ready: tokio::sync::watch::Receiver<usize>,
        starts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }

    impl ReplaySource {
        fn checkpoint_at(&self) -> SourceCheckpoint {
            let mut checkpoint = SourceCheckpoint::new();
            checkpoint.set_offset("cursor", self.cursor.to_string());
            checkpoint
                .set_input_channels(vec![b"events".to_vec()])
                .unwrap();
            checkpoint
        }
    }

    #[async_trait]
    impl SourceConnector for ReplaySource {
        fn contract(&self, _: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
            Ok(SourceContract::new(
                SourceConsistency::Replayable,
                SourceTopology::Singleton,
                SourceInputMode::AppendOnly,
            ))
        }

        async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
            let (_, position, _) = request.into_parts();
            self.cursor = match position {
                SourcePosition::Initial => 0,
                SourcePosition::Initialized { .. } => {
                    return Err(ConnectorError::ConfigurationError(
                        "process replay fixture does not support sealed topology startup".into(),
                    ));
                }
                SourcePosition::Resume { checkpoint, .. } => checkpoint
                    .get_offset("cursor")
                    .and_then(|cursor| cursor.parse::<usize>().ok())
                    .filter(|cursor| *cursor <= 2)
                    .ok_or_else(|| {
                        ConnectorError::ConfigurationError(
                            "process replay checkpoint has no valid cursor".into(),
                        )
                    })?,
            };
            self.starts.lock().push(self.cursor);
            Ok(())
        }

        async fn poll_batch(&mut self, _: usize) -> Result<Option<SourceBatch>, ConnectorError> {
            if *self.ready.borrow() <= self.cursor {
                return Ok(None);
            }
            let batch = match self.cursor {
                0 => python_input("a", 60, 100_000),
                1 => python_input("a", 50, 100_050),
                _ => return Ok(None),
            };
            self.cursor += 1;
            Ok(Some(
                SourceBatch::new(batch).with_checkpoint(self.checkpoint_at()),
            ))
        }

        fn schema(&self) -> SchemaRef {
            input_schema_for_python()
        }

        fn checkpoint(&self) -> SourceCheckpoint {
            self.checkpoint_at()
        }

        async fn close(&mut self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    async fn replayable_python_database(
        path: &Path,
        source: &ReplaySourceControl,
        worker: &LocalPythonWorker,
    ) -> Arc<LaminarDB> {
        let source = source.clone();
        let db = LaminarDB::builder()
            .storage_dir(path)
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
                interval_ms: None,
                ..Default::default()
            })
            .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
            .register_connector(move |registry| source.register(registry))
            .build()
            .await
            .unwrap();
        db.execute(&format!(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
             FROM \"{REPLAY_SOURCE}\""
        ))
        .await
        .unwrap();
        db.register_remote_process_function(
            "activity",
            "events",
            worker.client().descriptor().clone(),
            worker.client(),
        )
        .await
        .unwrap();
        db.start().await.unwrap();
        db
    }

    #[cfg(feature = "files")]
    async fn file_source_database(
        checkpoint_dir: &Path,
        input_dir: &Path,
        key_column: &str,
    ) -> Arc<LaminarDB> {
        let db = LaminarDB::builder()
            .storage_dir(checkpoint_dir)
            .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
                interval_ms: None,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let input_path = input_dir.display().to_string().replace('\\', "/");
        db.execute(&format!(
            "CREATE SOURCE events ({key_column} VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
             FROM FILES ('path' = '{input_path}', 'glob_pattern' = '*.json', \
             'stabilisation_delay' = '100ms') FORMAT JSON"
        ))
        .await
        .unwrap();
        db
    }

    #[cfg(feature = "files")]
    async fn add_file_sink(db: &LaminarDB, output_dir: &Path) {
        let output_path = output_dir.display().to_string().replace('\\', "/");
        db.execute(&format!(
            "CREATE SINK activity_files FROM activity INTO FILES ('path' = '{output_path}') FORMAT JSON"
        ))
        .await
        .unwrap();
    }

    #[cfg(feature = "files")]
    async fn file_remote_process_database(
        checkpoint_dir: &Path,
        input_dir: &Path,
        output_dir: &Path,
        key_column: &str,
        client: Arc<RemoteProcessClient>,
    ) -> Arc<LaminarDB> {
        let db = file_source_database(checkpoint_dir, input_dir, key_column).await;
        db.register_remote_process_function(
            "activity",
            "events",
            client.descriptor().clone(),
            client,
        )
        .await
        .unwrap();
        add_file_sink(&db, output_dir).await;
        db
    }

    #[cfg(feature = "files")]
    async fn file_native_process_database(
        checkpoint_dir: &Path,
        input_dir: &Path,
        output_dir: &Path,
        handler: Arc<dyn NativeProcessFunction>,
    ) -> Arc<LaminarDB> {
        let db = file_source_database(checkpoint_dir, input_dir, "account").await;
        db.register_native_process_function("activity", "events", descriptor(), handler)
            .await
            .unwrap();
        add_file_sink(&db, output_dir).await;
        db
    }

    #[cfg(feature = "files")]
    fn publish_file_input(staging: &Path, input_dir: &Path, name: &str, row: serde_json::Value) {
        let staged = staging.join(name);
        let mut json = serde_json::to_vec(&row).unwrap();
        json.push(b'\n');
        std::fs::write(&staged, json).unwrap();
        std::fs::rename(staged, input_dir.join(name)).unwrap();
    }

    #[cfg(feature = "files")]
    fn published_file_totals(output_dir: &Path) -> Vec<i64> {
        let mut totals = Vec::new();
        for entry in std::fs::read_dir(output_dir).unwrap() {
            let path = entry.unwrap().path();
            if path
                .extension()
                .is_none_or(|extension| extension != "jsonl")
            {
                continue;
            }
            for line in std::fs::read_to_string(path).unwrap().lines() {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                totals.push(value["total"].as_i64().unwrap());
            }
        }
        totals.sort_unstable();
        totals
    }

    #[cfg(feature = "files")]
    #[derive(Clone, Copy)]
    enum HostFailureCut {
        PendingInvocation,
        PublishedOutput,
    }

    #[cfg(feature = "files")]
    #[derive(Clone, Copy)]
    enum FileHostRuntime {
        NativeRust,
        RemoteRust,
    }

    #[cfg(feature = "files")]
    struct MarkSecondFile {
        entered: std::path::PathBuf,
        cut: HostFailureCut,
    }

    #[cfg(feature = "files")]
    impl EachActivation for MarkSecondFile {
        fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
            if activation.amount == Some(50) {
                std::fs::write(&self.entered, []).map_err(|error| {
                    DbError::Pipeline(format!("mark pending process invocation: {error}"))
                })?;
                if matches!(self.cut, HostFailureCut::PendingInvocation) {
                    std::thread::sleep(Duration::from_secs(25));
                }
            }
            AccountActivity.activate(activation)
        }
    }

    #[cfg(feature = "files")]
    struct CaptureAmounts(Arc<parking_lot::Mutex<Vec<i64>>>);

    #[cfg(feature = "files")]
    impl EachActivation for CaptureAmounts {
        fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
            self.0.lock().extend(activation.amount);
            AccountActivity.activate(activation)
        }
    }

    #[cfg(feature = "files")]
    async fn run_host_failure_child(root: &Path, cut: HostFailureCut, runtime: FileHostRuntime) {
        let input_dir = root.join("input");
        let output_dir = root.join("output");
        let checkpoint_dir = root.join("checkpoint");
        let handler: Arc<dyn NativeProcessFunction> = Arc::new(MarkSecondFile {
            entered: root.join("invocation-entered"),
            cut,
        });
        let worker = match runtime {
            FileHostRuntime::RemoteRust => {
                let mut binding = descriptor();
                binding.runtime = ProcessRuntime::RemoteRust;
                Some(worker_client(binding, Arc::clone(&handler), Duration::from_secs(30)).await)
            }
            FileHostRuntime::NativeRust => None,
        };
        let db = if let Some((client, _, _)) = &worker {
            file_remote_process_database(
                &checkpoint_dir,
                &input_dir,
                &output_dir,
                "account",
                Arc::clone(client),
            )
            .await
        } else {
            file_native_process_database(&checkpoint_dir, &input_dir, &output_dir, handler).await
        };
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        db.start().await.unwrap();
        publish_file_input(
            root,
            &input_dir,
            "first.json",
            serde_json::json!({"account": "a", "amount": 60, "ts": 100_000}),
        );
        assert_eq!(next_process_total(&mut portal).await, 60);
        assert!(db.checkpoint().await.unwrap().success);
        assert_eq!(published_file_totals(&output_dir), vec![60]);
        publish_file_input(
            root,
            &input_dir,
            "second.json",
            serde_json::json!({"account": "a", "amount": 50, "ts": 100_005}),
        );
        if matches!(cut, HostFailureCut::PublishedOutput) {
            assert_eq!(next_process_total(&mut portal).await, 110);
            tokio::time::timeout(Duration::from_secs(10), async {
                while published_file_totals(&output_dir) != [60, 110] {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "second file output was not durably published: {error}; totals={:?}; fault={:?}",
                    published_file_totals(&output_dir),
                    db.last_fault()
                )
            });
            std::fs::write(root.join("output-published"), b"ready").unwrap();
        }
        tokio::time::sleep(Duration::from_secs(20)).await;
        panic!("host failure test child was not terminated at the selected cut");
    }

    async fn next_process_total(portal: &mut SubscriptionPortal) -> i64 {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match portal.next_frame().await {
                    Some(PortalFrame::Batch { batch, .. }) => {
                        assert_eq!(batch.num_rows(), 1);
                        let total_column = batch.schema().index_of("total").unwrap();
                        return batch
                            .column(total_column)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(0);
                    }
                    Some(PortalFrame::Barrier { .. }) => {}
                    other => panic!("process output unavailable: {other:?}"),
                }
            }
        })
        .await
        .unwrap()
    }

    async fn checkpointed_python_database(
        path: &Path,
        worker: &LocalPythonWorker,
    ) -> Arc<LaminarDB> {
        let db = LaminarDB::builder()
            .storage_dir(path)
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
            .build()
            .await
            .unwrap();
        db.execute(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        db.register_remote_process_function(
            "activity",
            "events",
            worker.client().descriptor().clone(),
            worker.client(),
        )
        .await
        .unwrap();
        db.start().await.unwrap();
        db
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_graph_serializes_keys_and_drains_before_checkpoint() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        binding.limits.max_batch_rows = 2;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let mut graph = remote_graph(binding, client, tokio::runtime::Handle::current())
            .initialize_managed_state()
            .await
            .unwrap();
        let first = graph
            .execute_cycle(
                &source(&[("a", 60, 100_000), ("b", 5, 100_000), ("a", 50, 101_000)]),
                95,
                None,
            )
            .await
            .unwrap();
        assert!(first.get("activity").is_none_or(Vec::is_empty));
        assert!(!graph.checkpoint_is_quiescent());
        let (deferred, sources) = graph.take_cycle_deferrals();
        assert!(deferred);
        assert!(sources.contains("events"));
        let mut actual = activity_rows(&drain(&mut graph, 95).await);
        actual.sort_unstable();
        assert_eq!(
            actual,
            vec![
                ("a".into(), "running".into(), 60, false, 100_000),
                ("a".into(), "running".into(), 110, true, 101_000),
                ("b".into(), "running".into(), 5, false, 100_000),
            ]
        );
        assert!(graph.checkpoint_is_quiescent());

        let first_timer = graph
            .execute_cycle(&FxHashMap::default(), 112, None)
            .await
            .unwrap();
        assert!(first_timer.get("activity").is_none_or(Vec::is_empty));
        let mut timers = activity_rows(&drain(&mut graph, 112).await);
        timers.sort_unstable();
        assert_eq!(
            timers,
            vec![
                ("a".into(), "inactive".into(), 110, false, 111_000),
                ("b".into(), "inactive".into(), 5, false, 110_000),
            ]
        );
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn outputs_that_share_a_worker_have_their_own_series() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(crate::engine_metrics::EngineMetrics::new(&registry));
        let mut graph = OperatorGraph::new(laminar_sql::create_session_context());
        graph.set_runtime_handle(tokio::runtime::Handle::current());
        graph.set_metrics(Arc::clone(&metrics));
        for (output, source) in [("activity", "events"), ("other_activity", "other_events")] {
            graph.register_source_schema(source.into(), input_schema());
            graph
                .add_process_function(&ProcessFunctionRegistration {
                    output_name: output.into(),
                    input_name: source.into(),
                    descriptor: binding.clone(),
                    handler: Some(ProcessHandler::Remote(Arc::clone(&client))),
                    catalog_generation: 1,
                })
                .unwrap();
        }
        let mut graph = graph.initialize_managed_state().await.unwrap();
        graph
            .execute_cycle(&source(&[("a", 60, 100_000)]), 95, None)
            .await
            .unwrap();
        drain(&mut graph, 95).await;

        let calls = |output| {
            let calls = metrics.flow.process_worker.calls(output);
            calls.duration.get_sample_count()
        };
        assert_eq!((calls("activity"), calls("other_activity")), (1, 0));
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_graph_restore_replays_saved_timer_and_state() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let mut original = remote_graph(
            binding.clone(),
            Arc::clone(&client),
            tokio::runtime::Handle::current(),
        )
        .initialize_managed_state()
        .await
        .unwrap();
        original
            .execute_cycle(&source(&[("a", 60, 100_000)]), 100, None)
            .await
            .unwrap();
        assert_eq!(totals(&drain(&mut original, 100).await), vec![60]);
        let (whole, vnodes) = materialize(original.capture_state(u64::MAX).unwrap());
        drop(original);

        let mut restored = remote_graph(binding, client, tokio::runtime::Handle::current())
            .initialize_managed_state()
            .await
            .unwrap()
            .restore_state_frames(&whole, &vnodes, 256)
            .unwrap()
            .0;
        restored
            .execute_cycle(&FxHashMap::default(), 112, None)
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&drain(&mut restored, 112).await),
            vec![("a".into(), "inactive".into(), 60, false, 110_000)]
        );
        restored
            .execute_cycle(&source(&[("a", 50, 120_000)]), 120, None)
            .await
            .unwrap();
        assert_eq!(totals(&drain(&mut restored, 120).await), vec![110]);
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    /// Holds a row with the amount 999 until the test releases it.
    pub(crate) struct DelayedActivity {
        pub(crate) entered: tokio::sync::Notify,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl DelayedActivity {
        pub(crate) fn new() -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
            let (release, receiver) = std::sync::mpsc::channel();
            let handler = Self {
                entered: tokio::sync::Notify::new(),
                release: std::sync::Mutex::new(receiver),
            };
            (Arc::new(handler), release)
        }
    }

    impl EachActivation for DelayedActivity {
        fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
            if activation.amount == Some(999) {
                self.entered.notify_one();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(8))
                    .unwrap();
            }
            AccountActivity.activate(activation)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_restore_rejects_pending_work_without_discarding_its_result() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (handler, release) = DelayedActivity::new();
        let (client, shutdown, worker) =
            worker_client(binding.clone(), handler.clone(), Duration::from_secs(5)).await;
        let wake = Arc::new(tokio::sync::Notify::new());
        let mut operator = ProcessFunctionOperator::new_remote(
            binding,
            &client,
            tokio::runtime::Handle::current(),
            Arc::clone(&wake),
            4,
        )
        .unwrap();
        let metadata = operator.checkpoint().unwrap().unwrap().data;
        let frame = operator
            .checkpoint_vnodes(&[0], 4, 1024)
            .unwrap()
            .unwrap()
            .pop()
            .unwrap()
            .state
            .unwrap()
            .materialize(&mut 0, 1024)
            .unwrap();
        operator
            .restore(crate::operator_graph::OperatorCheckpoint {
                data: metadata.clone(),
            })
            .unwrap();
        let frontier = InputFrontier {
            watermark: Some(95),
            idle: false,
        };
        operator
            .process_with_frontiers(&[vec![input_batch(&[("a", 999, 100_000)])]], &[frontier])
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), handler.entered.notified())
            .await
            .unwrap();
        assert!(operator.checkpoint_drain_pending());
        let error = operator
            .restore(crate::operator_graph::OperatorCheckpoint { data: metadata })
            .unwrap_err();
        assert!(error.to_string().contains("fresh operator"), "{error}");
        let error = operator.restore_vnode(0, 4, &frame).unwrap_err();
        assert!(
            error.to_string().contains("no pending invocation"),
            "{error}"
        );
        #[cfg(feature = "cluster")]
        {
            use crate::operator_graph::{ManagedVnodeTransition, ManagedVnodeTransitionMode};
            use laminar_core::checkpoint::{CheckpointAssignmentFence, CheckpointParticipant};
            let participant = CheckpointParticipant {
                node_id: 7,
                boot_incarnation: uuid::Uuid::from_u128(7),
            };
            let predecessor =
                CheckpointAssignmentFence::from_owner_map(1, &[7; 4], vec![participant]).unwrap();
            let target =
                CheckpointAssignmentFence::from_owner_map(2, &[7; 4], vec![participant]).unwrap();
            let error = operator
                .bind_startup_assignment(&predecessor, &[0, 1, 2, 3])
                .unwrap_err();
            assert!(error.to_string().contains("drained invocations"), "{error}");
            let error = operator
                .prepare_vnode_transition(ManagedVnodeTransition {
                    predecessor: &predecessor,
                    target: &target,
                    revoked: &rustc_hash::FxHashSet::default(),
                    restores: &[],
                    whole_restores: &[],
                    mode: ManagedVnodeTransitionMode::Live,
                })
                .unwrap_err();
            assert!(error.to_string().contains("drained invocations"), "{error}");
            assert_eq!(operator.managed_state_accounting().unwrap().prepared, 0);
        }
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake.notified())
            .await
            .unwrap();
        let output = operator
            .process_with_frontiers(&[Vec::new()], &[frontier])
            .await
            .unwrap();
        assert_eq!(totals(&output), vec![999]);
        assert!(!operator.checkpoint_drain_pending());
        assert!(operator.checkpoint().is_ok());
        drop(operator);
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn delayed_old_graph_reply_cannot_mutate_shared_checkpoint_recovery() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (handler, release) = DelayedActivity::new();
        let (client, shutdown, worker) =
            worker_client(binding.clone(), handler.clone(), Duration::from_secs(5)).await;
        let mut original = remote_graph(
            binding.clone(),
            Arc::clone(&client),
            tokio::runtime::Handle::current(),
        )
        .initialize_managed_state()
        .await
        .unwrap();
        original
            .execute_cycle(
                &source(&[("a", 60, 100_000), ("b", 5, 101_000), ("a", 50, 102_000)]),
                105,
                None,
            )
            .await
            .unwrap();
        let mut values = totals(&drain(&mut original, 105).await);
        values.sort_unstable();
        assert_eq!(values, vec![5, 60, 110]);
        let fixture = shared_checkpoint::persist(&mut original).await;
        original
            .execute_cycle(&source(&[("a", 999, 106_000)]), 105, None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), handler.entered.notified())
            .await
            .unwrap();
        assert!(!original.checkpoint_is_quiescent());
        let old_wake = original.work_arrival_wake().unwrap();

        let fresh = remote_graph(binding, client, tokio::runtime::Handle::current())
            .initialize_managed_state()
            .await
            .unwrap();
        let mut restored = fixture.restore_graph(fresh).await.unwrap();
        restored
            .execute_cycle(&source(&[("a", 1, 106_000)]), 105, None)
            .await
            .unwrap();
        assert_eq!(totals(&drain(&mut restored, 105).await), vec![111]);
        release.send(()).unwrap();
        // Keep the old graph idle until its real RPC reply reaches its completion channel.
        // Dropping it then discards that proposal while the restored graph keeps its own state.
        tokio::time::timeout(Duration::from_secs(3), async {
            while !original.has_runnable_deferred_work() {
                old_wake.notified().await;
            }
        })
        .await
        .unwrap();
        drop(original);
        restored
            .execute_cycle(&FxHashMap::default(), 113, None)
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&drain(&mut restored, 113).await),
            vec![("b".into(), "inactive".into(), 5, false, 111_000),]
        );
        restored
            .execute_cycle(&FxHashMap::default(), 117, None)
            .await
            .unwrap();
        assert_eq!(
            activity_rows(&drain(&mut restored, 117).await),
            vec![("a".into(), "inactive".into(), 111, false, 116_000),]
        );
        restored
            .execute_cycle(&source(&[("a", 1, 120_000)]), 120, None)
            .await
            .unwrap();
        assert_eq!(totals(&drain(&mut restored, 120).await), vec![112]);
        drop(restored);
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    /// The error of the cycle that takes up the result of the call in progress.
    async fn error_of_the_worker_call(graph: &mut OperatorGraph) -> DbError {
        let wake = graph.work_arrival_wake().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !graph.has_runnable_deferred_work() {
                wake.notified().await;
            }
        })
        .await
        .unwrap();
        graph
            .execute_cycle(&FxHashMap::default(), 95, None)
            .await
            .unwrap_err()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lost_worker_fences_unaccepted_remote_result() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let mut graph = remote_graph(binding, client, tokio::runtime::Handle::current())
            .initialize_managed_state()
            .await
            .unwrap();
        graph
            .execute_cycle(&source(&[("a", 7, 100_000)]), 95, None)
            .await
            .unwrap();
        assert_eq!(totals(&drain(&mut graph, 95).await), vec![7]);
        // Aborting the accept loop can leave tonic's connection tasks alive. Its shutdown
        // signal closes those accepted connections before the server task completes.
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        graph
            .execute_cycle(&source(&[("a", 1, 101_000)]), 95, None)
            .await
            .unwrap();
        assert!(!graph.checkpoint_is_quiescent());
        let error = error_of_the_worker_call(&mut graph).await;
        assert!(error.requires_pipeline_recovery(), "{error}");
    }

    struct LargeOutput;

    impl EachActivation for LargeOutput {
        fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
            let account = "a".repeat(4 * 1_024 * 1_024);
            Ok(Proposal {
                output: vec![output_row(
                    &account,
                    "running",
                    1,
                    false,
                    activation.event_time_us,
                )],
                ..Proposal::default()
            })
        }
    }

    #[tokio::test]
    async fn a_worker_reply_above_the_message_bound_halts_the_pipeline() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        binding.limits.max_input_bytes = 64 * 1_024;
        binding.limits.max_output_bytes = 64 * 1_024;
        binding.limits.max_state_bytes = 64 * 1_024;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(LargeOutput),
            Duration::from_secs(3),
        )
        .await;
        let mut graph = remote_graph(binding, client, tokio::runtime::Handle::current())
            .initialize_managed_state()
            .await
            .unwrap();
        graph
            .execute_cycle(&source(&[("a", 1, 100_000)]), 95, None)
            .await
            .unwrap();
        let error = error_of_the_worker_call(&mut graph).await;
        assert!(error.requires_pipeline_halt(), "{error}");
        assert!(
            error.to_string().contains("message length too large"),
            "{error}"
        );
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn invalid_remote_input_halts_before_dispatch() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let mut operator = ProcessFunctionOperator::new_remote(
            binding,
            &client,
            tokio::runtime::Handle::current(),
            Arc::new(tokio::sync::Notify::new()),
            4,
        )
        .unwrap();
        let wrong_schema = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let error = operator
            .process_with_frontiers(
                &[vec![wrong_schema]],
                &[InputFrontier {
                    watermark: None,
                    idle: false,
                }],
            )
            .await
            .unwrap_err();
        assert!(error.requires_pipeline_halt(), "{error}");
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stopped_worker_runtime_wakes_graph_with_recovery_fault() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        runtime.shutdown_background();
        let mut graph = remote_graph(binding, client, handle)
            .initialize_managed_state()
            .await
            .unwrap();
        graph
            .execute_cycle(&source(&[("a", 7, 100_000)]), 95, None)
            .await
            .unwrap();
        let wake = graph.work_arrival_wake().unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake.notified())
            .await
            .unwrap();
        let error = graph
            .execute_cycle(&FxHashMap::default(), 95, None)
            .await
            .unwrap_err();
        assert!(error.requires_pipeline_recovery(), "{error}");
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remote_function_emits_through_running_database() {
        let mut binding = descriptor();
        binding.runtime = ProcessRuntime::RemoteRust;
        let (client, shutdown, worker) = worker_client(
            binding.clone(),
            Arc::new(AccountActivity),
            Duration::from_secs(3),
        )
        .await;
        let db = LaminarDB::open().unwrap();
        db.execute(
            "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        db.register_remote_process_function("activity", "events", binding, client)
            .await
            .unwrap();
        assert_eq!(db.process_functions().len(), 1);
        db.start().await.unwrap();
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        db.source_untyped("events")
            .unwrap()
            .push_arrow(input_batch(&[("a", 60, 100_000), ("a", 50, 101_000)]))
            .unwrap();
        let mut values = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            while values.len() < 2 {
                match portal.next_frame().await {
                    Some(PortalFrame::Batch { batch, .. }) => values.extend(totals(&[batch])),
                    Some(PortalFrame::Barrier { .. }) => {}
                    other => panic!("remote process output unavailable: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(values, vec![60, 110]);
        db.shutdown().await.unwrap();
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn supervised_python_worker_emits_through_running_database() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let worker = LocalPythonWorker::start(python_config(python))
            .await
            .unwrap();
        assert!(worker.is_alive());
        let descriptor = worker.client().descriptor().clone();
        let db = LaminarDB::open().unwrap();
        db.execute(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        db.register_remote_process_function("activity", "events", descriptor, worker.client())
            .await
            .unwrap();
        db.start().await.unwrap();
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            input_schema_for_python(),
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(Int64Array::from(vec![60, 50])),
                Arc::new(TimestampMicrosecondArray::from(vec![100_000, 101_000])),
            ],
        )
        .unwrap();
        db.source_untyped("events")
            .unwrap()
            .push_arrow(batch)
            .unwrap();
        let mut values = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while values.len() < 2 {
                match portal.next_frame().await {
                    Some(PortalFrame::Batch { batch, .. }) => {
                        let total = batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        values.extend((0..total.len()).map(|row| total.value(row)));
                    }
                    Some(PortalFrame::Barrier { .. }) => {}
                    other => panic!("Python process output unavailable: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(values, vec![60, 110]);
        db.shutdown().await.unwrap();
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn python_worker_takes_a_burst_of_several_steps() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let worker = LocalPythonWorker::start(python_config(python))
            .await
            .unwrap();
        let db = LaminarDB::open().unwrap();
        db.execute(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        db.register_remote_process_function(
            "activity",
            "events",
            worker.client().descriptor().clone(),
            worker.client(),
        )
        .await
        .unwrap();
        db.start().await.unwrap();
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        assert!(5_000 > worker.client().descriptor().limits.max_input_rows);
        db.source_untyped("events")
            .unwrap()
            .push_arrow(
                RecordBatch::try_new(
                    input_schema_for_python(),
                    vec![
                        Arc::new(StringArray::from_iter_values(
                            (0..5_000).map(|index| format!("key-{index}")),
                        )),
                        Arc::new(Int64Array::from(vec![1; 5_000])),
                        Arc::new(TimestampMicrosecondArray::from(vec![100_000; 5_000])),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        let rows = received_rows(&mut portal, 5_000)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>();
        assert_eq!(rows, 5_000);
        assert!(db.last_fault().is_none());
        db.shutdown().await.unwrap();
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn python_worker_restart_restores_state_and_timer_from_database_checkpoint() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let first_worker = LocalPythonWorker::start(python_config(python.clone()))
            .await
            .unwrap();
        let first = checkpointed_python_database(directory.path(), &first_worker).await;
        let mut first_portal = first
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        first
            .source_untyped("events")
            .unwrap()
            .push_arrow(python_input("a", 60, 100_000))
            .unwrap();
        assert_eq!(next_process_total(&mut first_portal).await, 60);
        first
            .source_untyped("events")
            .unwrap()
            .push_arrow(python_input("c", 7, 100_000))
            .unwrap();
        assert_eq!(next_process_total(&mut first_portal).await, 7);
        first.checkpoint().await.unwrap();
        first.shutdown().await.unwrap();
        drop(first_portal);
        drop(first);
        first_worker.shutdown().await.unwrap();

        let second_worker = LocalPythonWorker::start(python_config(python))
            .await
            .unwrap();
        let restored = checkpointed_python_database(directory.path(), &second_worker).await;
        let mut portal = restored
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        restored
            .source_untyped("events")
            .unwrap()
            .push_arrow(python_input("a", 50, 100_050))
            .unwrap();
        assert_eq!(next_process_total(&mut portal).await, 110);
        restored
            .source_untyped("events")
            .unwrap()
            .push_arrow(python_input("b", 1, 101_000))
            .unwrap();
        assert_eq!(next_process_total(&mut portal).await, 1);
        restored.checkpoint().await.unwrap();
        restored
            .source_untyped("events")
            .unwrap()
            .push_arrow(python_input("c", 1, 102_000))
            .unwrap();
        assert_eq!(next_process_total(&mut portal).await, 1);
        restored.shutdown().await.unwrap();
        second_worker.shutdown().await.unwrap();
    }

    #[cfg(any(unix, windows))]
    fn kill_python_worker(process_id: u32) {
        #[cfg(unix)]
        let output = std::process::Command::new("kill")
            .args(["-KILL", &process_id.to_string()])
            .output()
            .unwrap();
        #[cfg(windows)]
        let output = std::process::Command::new("taskkill")
            .args(["/F", "/PID", &process_id.to_string()])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "kill Python worker: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_worker_that_does_not_become_ready_is_reaped() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let is_running = |process_id: &str| {
            std::process::Command::new("kill")
                .args(["-0", process_id])
                .stderr(std::process::Stdio::null())
                .status()
                .unwrap()
                .success()
        };
        let patient = Duration::from_secs(15);
        for (action, timeout, expected) in [
            (
                "raise RuntimeError('startup')",
                patient,
                Some("closed before readiness"),
            ),
            (
                "time.sleep(25)",
                Duration::from_secs(3),
                Some("readiness timed out"),
            ),
            ("time.sleep(25)", patient, None),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let marker = directory.path().join("process-id");
            let marker_literal = serde_json::to_string(&marker.to_string_lossy()).unwrap();
            let mut config = python_test_handler_config(
                &python,
                directory.path(),
                &format!(
                    "import os, time\nfrom pathlib import Path\n\
                     Path({marker_literal}).write_text(str(os.getpid()))\n{action}\n\
                     def handle(_call):\n    pass\n"
                ),
            );
            config.timeout = timeout;
            let startup = tokio::spawn(LocalPythonWorker::start(config));
            let process_id = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    match std::fs::read_to_string(&marker) {
                        Ok(process_id) if !process_id.is_empty() => break process_id,
                        _ => tokio::time::sleep(Duration::from_millis(10)).await,
                    }
                }
            })
            .await
            .unwrap();
            if let Some(expected) = expected {
                let error = startup.await.unwrap().err().unwrap();
                assert!(error.to_string().contains(expected), "{error}");
            } else {
                startup.abort();
                assert!(startup.await.err().unwrap().is_cancelled());
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while is_running(&process_id) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the startup worker was not reaped");
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_killed_python_worker_is_replaced_under_a_running_database() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let worker = LocalPythonWorker::start(python_config(python))
            .await
            .unwrap();
        let db = checkpointed_python_database(directory.path(), &worker).await;
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        let events = db.source_untyped("events").unwrap();
        events.push_arrow(python_input("a", 60, 100_000)).unwrap();
        assert_eq!(next_process_total(&mut portal).await, 60);

        let killed = worker.process_id();
        kill_python_worker(killed);
        events.push_arrow(python_input("a", 50, 100_050)).unwrap();
        assert_eq!(next_process_total(&mut portal).await, 110);
        assert_ne!(worker.process_id(), killed);
        assert!(worker.is_alive());
        assert!(db.checkpoint().await.unwrap().success);
        assert!(db.last_fault().is_none());
        db.shutdown().await.unwrap();
        worker.shutdown().await.unwrap();
    }

    fn one_row_call(client: &RemoteProcessClient) -> ProcessCall {
        let state_schema = Arc::clone(&client.descriptor().state_schema);
        let no_total = arrow::array::new_null_array(state_schema.field(0).data_type(), 1);
        ProcessCall::Rows(KeyedRows {
            rows: python_input("a", 50, 100_000),
            key_indices: vec![0],
            state: RecordBatch::try_new(state_schema, vec![no_total]).unwrap(),
            processing_time_us: None,
        })
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_python_worker_that_stops_but_does_not_exit_is_replaced_within_the_call() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let mut config = pending_invocation_python_config(&python, directory.path());
        config.timeout = Duration::from_secs(10);
        let worker = LocalPythonWorker::start(config).await.unwrap();
        let client = worker.client();
        let call = one_row_call(&client);
        let stopping = worker.process_id();
        let entered = directory.path().join("invocation-entered");
        let calls_entered = |count| {
            let entered = &entered;
            async move {
                while std::fs::read_to_string(entered)
                    .unwrap_or_default()
                    .lines()
                    .count()
                    < count
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };

        let replaced = tokio::time::timeout(Duration::from_secs(20), async {
            calls_entered(1).await;
            let terminated = std::process::Command::new("kill")
                .args(["-TERM", &stopping.to_string()])
                .status();
            assert!(terminated.unwrap().success());
            calls_entered(2).await;
            std::fs::write(directory.path().join("release-invocation"), []).unwrap();
        });
        let (answer, replaced) = tokio::join!(client.invoke(&call), replaced);
        answer.unwrap();
        replaced.unwrap();
        assert_ne!(worker.process_id(), stopping);
        worker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_python_worker_that_leaves_a_call_unanswered_is_replaced() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let mut config = pending_invocation_python_config(&python, directory.path());
        config.max_in_flight = 1;
        config.timeout = Duration::from_secs(3);
        let worker = LocalPythonWorker::start(config).await.unwrap();
        let client = worker.client();
        let call = one_row_call(&client);
        let stuck = worker.process_id();
        let error = client.invoke(&call).await.unwrap_err();
        assert!(matches!(error, DbError::Pipeline(_)), "{error}");
        assert!(error.to_string().contains("timed out"), "{error}");

        std::fs::write(directory.path().join("release-invocation"), []).unwrap();
        client.invoke(&call).await.unwrap();
        assert_ne!(worker.process_id(), stuck);
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn replayable_source_replays_pending_input_once_the_python_worker_was_given_up() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        // One for the first process and one for each restart that the supervisor allows.
        let (worker_config, crashes_left) =
            crash_on_second_python_config(&python, directory.path(), 6);

        let source = ReplaySourceControl::new();
        let worker = LocalPythonWorker::start(worker_config.clone())
            .await
            .unwrap();
        let first = replayable_python_database(directory.path(), &source, &worker).await;
        let mut portal = first
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        source.release();
        assert_eq!(next_process_total(&mut portal).await, 60);
        let checkpoint = first.checkpoint().await.unwrap();
        assert!(checkpoint.success, "{checkpoint:?}");

        source.release();
        tokio::time::timeout(Duration::from_secs(15), worker.wait_for_exit())
            .await
            .expect("the supervisor did not give up on the Python worker");
        assert_eq!(std::fs::read_to_string(crashes_left).unwrap(), "0");
        let error = worker.shutdown().await.unwrap_err();
        assert!(error.to_string().contains("after 5 restarts"), "{error}");
        let fault = super::wait_for_fault(&first).await;
        assert!(fault.contains("process worker is stopped"), "{fault}");
        let error = first.shutdown().await.unwrap_err();
        assert!(
            error.to_string().contains("process worker is stopped"),
            "{error}"
        );
        drop(portal);
        drop(first);

        let replacement = LocalPythonWorker::start(worker_config).await.unwrap();
        let restored = replayable_python_database(directory.path(), &source, &replacement).await;
        assert_eq!(source.starts.lock().as_slice(), &[0, 1]);
        let mut restored_portal = restored
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        assert_eq!(next_process_total(&mut restored_portal).await, 110);
        let checkpoint = restored.checkpoint().await.unwrap();
        assert!(checkpoint.success, "{checkpoint:?}");
        restored.shutdown().await.unwrap();
        replacement.shutdown().await.unwrap();
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_call_that_loses_its_python_worker_is_answered_by_the_next_one() {
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let input_dir = directory.path().join("input");
        let output_dir = directory.path().join("output");
        let checkpoint_dir = directory.path().join("checkpoint");
        std::fs::create_dir(&input_dir).unwrap();
        std::fs::create_dir(&output_dir).unwrap();
        let (config, crashes_left) = crash_on_second_python_config(&python, directory.path(), 1);

        let worker = LocalPythonWorker::start(config).await.unwrap();
        let db = file_remote_process_database(
            &checkpoint_dir,
            &input_dir,
            &output_dir,
            "key",
            worker.client(),
        )
        .await;
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        db.start().await.unwrap();
        publish_file_input(
            directory.path(),
            &input_dir,
            "first.json",
            serde_json::json!({"key": "a", "amount": 60, "ts": 100_000}),
        );
        assert_eq!(next_process_total(&mut portal).await, 60);
        let checkpoint = db.checkpoint().await.unwrap();
        assert!(checkpoint.success, "{checkpoint:?}");
        assert_eq!(published_file_totals(&output_dir), vec![60]);

        publish_file_input(
            directory.path(),
            &input_dir,
            "second.json",
            serde_json::json!({"key": "a", "amount": 50, "ts": 100_050}),
        );
        assert_eq!(next_process_total(&mut portal).await, 110);
        assert_eq!(std::fs::read_to_string(crashes_left).unwrap(), "0");
        let checkpoint = db.checkpoint().await.unwrap();
        assert!(checkpoint.success, "{checkpoint:?}");
        assert!(db.last_fault().is_none());
        assert_eq!(published_file_totals(&output_dir), vec![60, 110]);
        db.shutdown().await.unwrap();
        worker.shutdown().await.unwrap();
    }

    #[cfg(feature = "files")]
    async fn assert_file_replay_after_host_termination(
        cut: HostFailureCut,
        runtime: FileHostRuntime,
        test_name: &str,
    ) {
        const CHILD_ENV: &str = "LAMINAR_PROCESS_HOST_FAILURE_TEST_CHILD";
        if let Some(root) = std::env::var_os(CHILD_ENV) {
            run_host_failure_child(Path::new(&root), cut, runtime).await;
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let input_dir = root.join("input");
        let output_dir = root.join("output");
        let checkpoint_dir = root.join("checkpoint");
        std::fs::create_dir(&input_dir).unwrap();
        std::fs::create_dir(&output_dir).unwrap();
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", test_name, "--nocapture"])
            .env(CHILD_ENV, root)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let mut child = child.spawn().unwrap();
        let marker = match cut {
            HostFailureCut::PendingInvocation => "invocation-entered",
            HostFailureCut::PublishedOutput => "output-published",
        };
        let entered = tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if root.join(marker).exists() {
                    return;
                }
                if let Some(status) = child.try_wait().unwrap() {
                    panic!("host failure child exited before {marker}: {status}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if entered.is_err() {
            child.start_kill().unwrap();
            let _ = child.wait().await;
            panic!("host failure child did not reach {marker}");
        }
        child.start_kill().unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(!status.success());
        let before_replay = match cut {
            HostFailureCut::PendingInvocation => vec![60],
            HostFailureCut::PublishedOutput => vec![60, 110],
        };
        assert_eq!(published_file_totals(&output_dir), before_replay);

        let replayed_amounts = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let handler: Arc<dyn NativeProcessFunction> =
            Arc::new(CaptureAmounts(Arc::clone(&replayed_amounts)));
        let worker = match runtime {
            FileHostRuntime::RemoteRust => {
                let mut binding = descriptor();
                binding.runtime = ProcessRuntime::RemoteRust;
                Some(worker_client(binding, Arc::clone(&handler), Duration::from_secs(5)).await)
            }
            FileHostRuntime::NativeRust => None,
        };
        let restored = if let Some((client, _, _)) = &worker {
            file_remote_process_database(
                &checkpoint_dir,
                &input_dir,
                &output_dir,
                "account",
                Arc::clone(client),
            )
            .await
        } else {
            file_native_process_database(&checkpoint_dir, &input_dir, &output_dir, handler).await
        };
        let mut portal = restored
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        restored.start().await.unwrap();
        assert_eq!(next_process_total(&mut portal).await, 110);
        assert!(restored.checkpoint().await.unwrap().success);
        restored.shutdown().await.unwrap();
        if let Some((_, shutdown, worker)) = worker {
            shutdown.cancel();
            worker.await.unwrap().unwrap();
        }
        let after_replay = match cut {
            HostFailureCut::PendingInvocation => vec![60, 110],
            HostFailureCut::PublishedOutput => vec![60, 110, 110],
        };
        assert_eq!(published_file_totals(&output_dir), after_replay);
        assert_eq!(replayed_amounts.lock().as_slice(), &[50]);
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn file_source_and_sink_replay_the_same_activation_after_host_termination() {
        assert_file_replay_after_host_termination(
            HostFailureCut::PendingInvocation,
            FileHostRuntime::RemoteRust,
            "process_function::tests::remote_pipeline::file_source_and_sink_replay_the_same_activation_after_host_termination",
        )
        .await;
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn file_sink_republishes_after_uncheckpointed_host_termination() {
        assert_file_replay_after_host_termination(
            HostFailureCut::PublishedOutput,
            FileHostRuntime::RemoteRust,
            "process_function::tests::remote_pipeline::file_sink_republishes_after_uncheckpointed_host_termination",
        )
        .await;
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn native_function_replays_pending_file_after_host_termination() {
        assert_file_replay_after_host_termination(
            HostFailureCut::PendingInvocation,
            FileHostRuntime::NativeRust,
            "process_function::tests::remote_pipeline::native_function_replays_pending_file_after_host_termination",
        )
        .await;
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn native_function_republishes_file_after_host_termination() {
        assert_file_replay_after_host_termination(
            HostFailureCut::PublishedOutput,
            FileHostRuntime::NativeRust,
            "process_function::tests::remote_pipeline::native_function_republishes_file_after_host_termination",
        )
        .await;
    }

    #[cfg(feature = "files")]
    async fn run_python_host_loss_child(
        root: &Path,
        endpoint: &str,
        manifest: &Path,
        cut: HostFailureCut,
    ) {
        let descriptor =
            ProcessFunctionDescriptor::from_manifest_json(&std::fs::read(manifest).unwrap())
                .unwrap();
        let client = RemoteProcessClient::connect(endpoint, descriptor, 2, Duration::from_secs(15))
            .await
            .unwrap();
        let input_dir = root.join("input");
        let output_dir = root.join("output");
        let checkpoint_dir = root.join("checkpoint");
        let db = file_remote_process_database(
            &checkpoint_dir,
            &input_dir,
            &output_dir,
            "key",
            Arc::new(client),
        )
        .await;
        let mut portal = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        db.start().await.unwrap();
        publish_file_input(
            root,
            &input_dir,
            "first.json",
            serde_json::json!({"key": "a", "amount": 60, "ts": 100_000}),
        );
        assert_eq!(next_process_total(&mut portal).await, 60);
        assert!(db.checkpoint().await.unwrap().success);
        assert_eq!(published_file_totals(&output_dir), vec![60]);
        publish_file_input(
            root,
            &input_dir,
            "second.json",
            serde_json::json!({"key": "a", "amount": 50, "ts": 100_050}),
        );
        if matches!(cut, HostFailureCut::PublishedOutput) {
            assert_eq!(next_process_total(&mut portal).await, 110);
            tokio::time::timeout(Duration::from_secs(10), async {
                while published_file_totals(&output_dir) != [60, 110] {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("second Python output was not durably published");
            std::fs::write(root.join("output-published"), b"ready").unwrap();
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        panic!("Python host loss test child was not terminated");
    }

    #[cfg(feature = "files")]
    async fn assert_python_replay_after_host_termination(cut: HostFailureCut, test_name: &str) {
        const CHILD_ENV: &str = "LAMINAR_PROCESS_PYTHON_HOST_LOSS_CHILD";
        const ENDPOINT_ENV: &str = "LAMINAR_PROCESS_PYTHON_HOST_LOSS_ENDPOINT";
        const MANIFEST_ENV: &str = "LAMINAR_PROCESS_PYTHON_HOST_LOSS_MANIFEST";
        if let Some(root) = std::env::var_os(CHILD_ENV) {
            let endpoint = std::env::var(ENDPOINT_ENV).unwrap();
            let manifest = std::env::var_os(MANIFEST_ENV).unwrap();
            run_python_host_loss_child(Path::new(&root), &endpoint, Path::new(&manifest), cut)
                .await;
            return;
        }
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let input_dir = root.join("input");
        let output_dir = root.join("output");
        let checkpoint_dir = root.join("checkpoint");
        std::fs::create_dir(&input_dir).unwrap();
        std::fs::create_dir(&output_dir).unwrap();

        let config = match cut {
            HostFailureCut::PendingInvocation => pending_invocation_python_config(&python, root),
            HostFailureCut::PublishedOutput => {
                let mut config = python_config(python);
                config.timeout = Duration::from_secs(15);
                config
            }
        };
        let worker = LocalPythonWorker::start(config.clone()).await.unwrap();
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", test_name, "--nocapture"])
            .env(CHILD_ENV, root)
            .env(ENDPOINT_ENV, worker.loopback_endpoint())
            .env(MANIFEST_ENV, &config.manifest)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let mut child = child.spawn().unwrap();
        let marker = match cut {
            HostFailureCut::PendingInvocation => "invocation-entered",
            HostFailureCut::PublishedOutput => "output-published",
        };
        let reached = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                // The file exists before its content does.
                if std::fs::metadata(root.join(marker)).is_ok_and(|file| file.len() > 0) {
                    return;
                }
                if let Some(status) = child.try_wait().unwrap() {
                    panic!("Python host loss child exited before {marker}: {status}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if reached.is_err() {
            child.start_kill().unwrap();
            let _ = child.wait().await;
            panic!("Python host loss child did not reach {marker}");
        }
        child.start_kill().unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(!status.success());
        assert!(worker.is_alive());
        let expected_before_replay = match cut {
            HostFailureCut::PendingInvocation => vec![60],
            HostFailureCut::PublishedOutput => vec![60, 110],
        };
        assert_eq!(published_file_totals(&output_dir), expected_before_replay);
        if matches!(cut, HostFailureCut::PendingInvocation) {
            assert_eq!(
                std::fs::read_to_string(root.join("invocation-entered"))
                    .unwrap()
                    .lines()
                    .collect::<Vec<_>>(),
                ["entered"]
            );
        }
        worker.shutdown().await.unwrap();
        if matches!(cut, HostFailureCut::PendingInvocation) {
            std::fs::write(root.join("release-invocation"), b"ready").unwrap();
        }

        let replacement = LocalPythonWorker::start(config).await.unwrap();
        let restored = file_remote_process_database(
            &checkpoint_dir,
            &input_dir,
            &output_dir,
            "key",
            replacement.client(),
        )
        .await;
        let mut portal = restored
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        restored.start().await.unwrap();
        assert_eq!(next_process_total(&mut portal).await, 110);
        assert!(restored.checkpoint().await.unwrap().success);
        restored.shutdown().await.unwrap();
        replacement.shutdown().await.unwrap();
        let expected_after_replay = match cut {
            HostFailureCut::PendingInvocation => vec![60, 110],
            HostFailureCut::PublishedOutput => vec![60, 110, 110],
        };
        assert_eq!(published_file_totals(&output_dir), expected_after_replay);
        if matches!(cut, HostFailureCut::PendingInvocation) {
            assert_eq!(
                std::fs::read_to_string(root.join("invocation-entered"))
                    .unwrap()
                    .lines()
                    .collect::<Vec<_>>(),
                ["entered", "entered"]
            );
        }
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn python_file_sink_replays_after_separately_supervised_host_loss() {
        assert_python_replay_after_host_termination(
            HostFailureCut::PublishedOutput,
            "process_function::tests::remote_pipeline::python_file_sink_replays_after_separately_supervised_host_loss",
        )
        .await;
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn python_pending_invocation_replays_after_separately_supervised_host_loss() {
        assert_python_replay_after_host_termination(
            HostFailureCut::PendingInvocation,
            "process_function::tests::remote_pipeline::python_pending_invocation_replays_after_separately_supervised_host_loss",
        )
        .await;
    }

    #[tokio::test]
    async fn local_python_worker_rejects_changed_handler_before_spawn() {
        let repository = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let example = repository.join("examples/process_python");
        let directory = tempfile::tempdir().unwrap();
        let changed = directory.path().join("handler.py");
        let mut bytes = std::fs::read(example.join("handler.py")).unwrap();
        bytes.extend_from_slice(b"\n# changed after packaging\n");
        std::fs::write(&changed, bytes).unwrap();
        let error = LocalPythonWorker::start(LocalPythonWorkerConfig {
            python: "python".into(),
            manifest: example.join("handler.manifest.json"),
            handler_file: changed,
            python_paths: Vec::new(),
            max_in_flight: 1,
            timeout: Duration::from_secs(1),
        })
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("digest differs"), "{error}");
    }

    #[tokio::test]
    async fn local_python_worker_caps_inherited_compute_threads() {
        const CHILD_ROOT: &str = "LAMINAR_PROCESS_COMPUTE_THREADS_CHILD";
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let root = Path::new(&root);
            let bootstrap =
                serde_json::to_string(&root.join("bootstrap.json").to_string_lossy()).unwrap();
            let config = python_test_handler_config(
                &python,
                root,
                &format!(
                    "import json\nfrom pathlib import Path\n\
                     observed = json.loads(Path({bootstrap}).read_text())\n\
                     assert observed == ['1', '1', False], observed\n\
                     def handle(_call):\n    pass\n"
                ),
            );
            // sitecustomize runs before the SDK imports NumPy through PyArrow.
            std::fs::write(
                root.join("sitecustomize.py"),
                format!(
                    "import json, os, sys\nfrom pathlib import Path\n\
                     Path({bootstrap}).write_text(json.dumps([\
                     os.environ.get('OMP_NUM_THREADS'), \
                     os.environ.get('OPENBLAS_NUM_THREADS'), 'numpy' in sys.modules]))\n"
                ),
            )
            .unwrap();
            LocalPythonWorker::start(config)
                .await
                .unwrap()
                .shutdown()
                .await
                .unwrap();
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process_function::tests::remote_pipeline::local_python_worker_caps_inherited_compute_threads",
                "--nocapture",
            ])
            .env(CHILD_ROOT, directory.path())
            .env("OMP_NUM_THREADS", "24")
            .env("OPENBLAS_NUM_THREADS", "24")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child test failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn local_python_worker_ignores_ambient_pythonpath() {
        const CHILD_ROOT: &str = "LAMINAR_PROCESS_AMBIENT_PATH_CHILD";
        let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let handler_dir = Path::new(&root).join("handler");
            let baseline =
                python_test_handler_config(&python, &handler_dir, "def handle(_call):\n    pass\n");
            LocalPythonWorker::start(baseline)
                .await
                .unwrap()
                .shutdown()
                .await
                .unwrap();
            let imported = python_test_handler_config(
                &python,
                &handler_dir,
                "import laminar_process_ambient_path_fixture\n\ndef handle(_call):\n    pass\n",
            );
            assert!(LocalPythonWorker::start(imported).await.is_err());
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let handler_dir = directory.path().join("handler");
        let ambient_dir = directory.path().join("ambient");
        std::fs::create_dir(&handler_dir).unwrap();
        std::fs::create_dir(&ambient_dir).unwrap();
        std::fs::write(
            ambient_dir.join("laminar_process_ambient_path_fixture.py"),
            "VALUE = 1\n",
        )
        .unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process_function::tests::remote_pipeline::local_python_worker_ignores_ambient_pythonpath",
                "--nocapture",
            ])
            .env(CHILD_ROOT, directory.path())
            .env("PYTHONPATH", ambient_dir)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child test failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("No module named 'laminar_process_ambient_path_fixture'"),
            "unexpected child stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn input_schema_for_python() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
        ]))
    }
}
