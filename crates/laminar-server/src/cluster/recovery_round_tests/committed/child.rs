use super::*;
use arrow_array::{Array as _, Int64Array};
use connectors::ReplayProbe;
use laminar_db::CommittedRead;

/// A view subscription and the rows it has folded so far, by their kept columns.
struct ViewSubscription {
    columns: Vec<String>,
    portal: laminar_db::subscription::SubscriptionPortal,
    rows: BTreeMap<Vec<i64>, i64>,
}

struct DatabasePeer {
    peer: Peer,
    subscriptions: BTreeMap<String, ViewSubscription>,
    probe: Arc<ReplayProbe>,
    sender: Option<Arc<ShuffleSender>>,
    registry: Option<Arc<VnodeRegistry>>,
    assignments: Arc<AssignmentSnapshotStore>,
    rebalance_shutdown: CancellationToken,
    rebalance_tasks: Vec<tokio::task::JoinHandle<()>>,
    runtime: Runtime,
    #[cfg(feature = "process-remote")]
    worker: Option<tokio::task::JoinHandle<Result<(), laminar_db::DbError>>>,
}

impl DatabasePeer {
    fn clear_process_observation(&self) {
        self.probe.callbacks.lock().clear();
        self.probe.activity.lock().clear();
    }

    async fn install_process_catalog(&mut self) -> Result<()> {
        use laminar_db::process_function::NativeProcessFunction;
        let binding = process::descriptor();
        let handler: Arc<dyn NativeProcessFunction> =
            Arc::new(process::Activity(Arc::clone(&self.probe)));
        match self.runtime {
            Runtime::Native => {
                self.db()?
                    .register_native_process_function(
                        "recovery_output",
                        "recovery_input",
                        binding,
                        handler,
                    )
                    .await?
            }
            #[cfg(feature = "process-remote")]
            Runtime::RemoteRust => {
                let mut binding = binding;
                use laminar_db::process_function::{
                    remote::{RemoteProcessClient, RustReferenceWorker},
                    ProcessRuntime,
                };
                binding.runtime = ProcessRuntime::RemoteRust;
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let address = listener.local_addr()?;
                let worker = RustReferenceWorker::new(binding.clone(), handler, 4)?;
                self.worker = Some(tokio::spawn(
                    worker.serve_loopback(listener, self.peer.shutdown.clone()),
                ));
                let client = RemoteProcessClient::connect(
                    &format!("http://{address}"),
                    binding.clone(),
                    4,
                    Duration::from_secs(5),
                )
                .await?;
                self.db()?
                    .register_remote_process_function(
                        "recovery_output",
                        "recovery_input",
                        binding,
                        Arc::new(client),
                    )
                    .await?;
            }
            Runtime::Aggregate | Runtime::Windows | Runtime::Sequence(_) => {
                return Err(anyhow!("this fixture cannot install process code"))
            }
        }
        let mut ddl = vec![
            "CREATE SOURCE recovery_input (account VARCHAR NOT NULL, amount BIGINT NOT NULL, ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '1' MILLISECOND) FROM \"recovery-cut-probe\" ('fixture' = 'process-fixed-v1')".into(),
        ];
        ddl.extend(
            self.db()?
                .process_function_bootstrap_sql("recovery_output")?,
        );
        ddl.push("CREATE SINK recovery_probe FROM recovery_output INTO \"recovery-output-probe\" ('fixture' = 'process-fixed-v1')".into());
        self.db()?.execute_cluster_bootstrap_batch(&ddl).await?;
        Ok(())
    }

    async fn initialize(
        &mut self,
        config: &PeerConfig,
        objects: Arc<dyn object_store::ObjectStore>,
        root: &Path,
    ) -> Result<()> {
        self.peer.controller.install_local_leader_proof_provider();
        self.peer
            .controller
            .start_leased_barrier_server("127.0.0.1:0".parse()?, None, &self.peer.lease)
            .await
            .map_err(anyhow::Error::msg)?;
        let (sender, address, registry) = self
            .peer
            .initialize(
                Arc::clone(&objects),
                &config.assignment,
                Arc::clone(&self.assignments),
                connectors::register(
                    Arc::clone(&self.probe),
                    root.join("output.jsonl"),
                    self.runtime,
                ),
            )
            .await?;
        self.sender = Some(sender);
        self.registry = Some(registry);
        write_message(
            &root.join("ready.json"),
            &Response::Ready {
                pid: std::process::id(),
                address,
            },
        )
    }

    fn db(&self) -> Result<&Arc<LaminarDB>> {
        self.peer
            .db
            .as_ref()
            .ok_or_else(|| anyhow!("fixture database is not initialized"))
    }

    async fn observe(&self) -> Result<Observation> {
        let controller = &self.peer.controller;
        let registry = self
            .registry
            .as_ref()
            .ok_or_else(|| anyhow!("fixture registry is absent"))?;
        let starts = self.probe.starts.lock().clone();
        let output = self.probe.output.lock().clone();
        let authority = controller.checkpoint_authority()?;
        let version = registry.assignment_version();
        let handoff = if version > 1 {
            match authority.assignment_recovery_decision(version).await {
                Ok(decision) => {
                    decision.and_then(|decision| decision.recovery_checkpoint.checkpoint().cloned())
                }
                // A drain, not recovery, settled a live handoff's assignment.
                Err(_)
                    if authority
                        .assignment_drain_decision(version)
                        .await?
                        .is_some() =>
                {
                    None
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            None
        };
        Ok(Observation {
            fenced: self.db()?.cluster_intake_fenced(),
            polls: self.probe.polls.load(Ordering::Acquire),
            delivered: self.probe.delivered.load(Ordering::Acquire),
            starts,
            output,
            assignment: controller.checkpoint_assignment_fence(registry.assignment_version()),
            handoff,
            intent: controller
                .observe_recover()
                .await
                .map_err(anyhow::Error::msg)?,
            release: controller.latest_committed_recover_release().await?,
            fault: self.db()?.last_fault(),
            leader: controller.is_leader(),
            callbacks: self.probe.callbacks.lock().clone(),
            activity: self.probe.activity.lock().clone(),
        })
    }

    async fn checkpoint(&self) -> Result<Response> {
        let result = self.db()?.checkpoint_with_timeout(DEADLINE).await?;
        if !result.success || result.error.is_some() {
            return Err(anyhow!("fixture checkpoint failed: {result:?}"));
        }
        let authority = self.peer.controller.checkpoint_authority()?;
        let (outcome, index) = authority
            .cluster_outcome_with_committed_checkpoint(result.epoch)
            .await?
            .ok_or_else(|| anyhow!("checkpoint has no exact cluster outcome"))?;
        let index = index.ok_or_else(|| anyhow!("checkpoint has no committed index"))?;
        index.validate().map_err(anyhow::Error::msg)?;
        let source = match self.runtime {
            Runtime::Sequence(sequence) => sequence.source(),
            _ => "recovery_input".to_owned(),
        };
        if !outcome.is_commit() || !index.reassignment_portable {
            return Err(anyhow!(
                "fixture checkpoint is not a portable committed cut"
            ));
        }
        Ok(Response::Committed {
            reference: outcome
                .committed_checkpoint
                .ok_or_else(|| anyhow!("checkpoint reference is absent"))?,
            offsets: index.source_offsets[&source]
                .offsets
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            participants: index
                .participants
                .iter()
                .map(|participant| participant.participant_id)
                .collect(),
            channels: index.source_offsets[&source]
                .input_channels
                .clone()
                .unwrap_or_default(),
            watermark: index
                .channel_progress
                .iter()
                .find(|channel| channel.input_channel == process::CHANNEL)
                .and_then(|channel| channel.watermark),
        })
    }

    async fn read_view(&self, sql: &str, epoch: Option<u64>) -> Result<Response> {
        let at = epoch.map_or(CommittedRead::Latest, CommittedRead::Exact);
        let read = self.db()?.query_committed(sql, at).await?;
        let mut rows = Vec::new();
        for batch in &read.batches {
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    column
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .filter(|column| column.null_count() == 0)
                        .ok_or_else(|| anyhow!("fixture views read only non-null BIGINT columns"))
                })
                .collect::<Result<Vec<_>>>()?;
            rows.extend((0..batch.num_rows()).map(|row| {
                columns
                    .iter()
                    .map(|column| column.value(row))
                    .collect::<Vec<_>>()
            }));
        }
        rows.sort_unstable();
        Ok(Response::Rows(rows))
    }

    async fn subscribe(&mut self, view: String, columns: Vec<String>) -> Result<()> {
        let portal = self
            .db()?
            .open_subscription(&view, None, laminar_db::subscription::SubscribeStart::Tail)
            .await?;
        let subscription = ViewSubscription {
            columns,
            portal,
            rows: BTreeMap::new(),
        };
        self.subscriptions.insert(view, subscription);
        Ok(())
    }

    /// Fold `view`'s frames until its progress reaches `through`; each row repeats by its count.
    async fn read_subscription(&mut self, view: &str, through: u64) -> Result<Response> {
        use laminar_db::subscription::PortalFrame;
        let subscription = self
            .subscriptions
            .get_mut(view)
            .ok_or_else(|| anyhow!("no subscription to {view}"))?;
        loop {
            let frame = tokio::time::timeout(DEADLINE, subscription.portal.next_frame())
                .await
                .with_context(|| format!("{view} delivered nothing through {through}"))?
                .ok_or_else(|| anyhow!("subscription to {view} closed"))?;
            match frame {
                PortalFrame::Batch { batch, .. } => fold_frame(subscription, &batch)?,
                PortalFrame::Barrier { epoch, .. } if epoch >= through => break,
                PortalFrame::Barrier { .. } => {}
                other => return Err(anyhow!("subscription to {view} failed: {other:?}")),
            }
        }
        let mut rows = Vec::new();
        for (row, count) in &subscription.rows {
            let count = usize::try_from(*count)
                .map_err(|_| anyhow!("{view} folded to a negative count of {row:?}"))?;
            rows.extend(std::iter::repeat_n(row.clone(), count));
        }
        Ok(Response::Rows(rows))
    }

    async fn migrate(&self, operation: u128, statements: Vec<String>) -> Result<()> {
        let parent = self
            .db()?
            .cluster_topology_status()
            .await?
            .committed_version
            .ok_or_else(|| anyhow!("fixture migrates only a sealed topology"))?;
        self.db()?
            .submit_cluster_topology_change(&laminar_db::ClusterTopologyRequest {
                operation_id: Uuid::from_u128(operation).try_into()?,
                expected_parent_version: parent,
                statements,
            })
            .await?;
        Ok(())
    }

    async fn topology(&self, operation: u128) -> Result<Response> {
        let db = self.db()?;
        let phase = db
            .cluster_topology_operation_status(Uuid::from_u128(operation).try_into()?)
            .await?
            .map(|status| status.phase);
        let status = db.cluster_topology_status().await?;
        Ok(Response::Topology {
            phase,
            committed: status.committed_version,
            active: status.locally_active_version,
        })
    }

    /// Start rebalancing after one membership change: `node` failed and left the membership,
    /// or it is `Draining` and hands its vnodes over live.
    fn change_membership(&mut self, node: u64, state: Option<NodeState>) -> Result<()> {
        if (state.is_none() && self.peer.controller.instance_id() == NodeId(node))
            || !self.rebalance_tasks.is_empty()
        {
            return Err(anyhow!(
                "fixture accepts one membership change, and a failed peer only on the survivor"
            ));
        }
        let db = Arc::clone(self.db()?);
        let registry = Arc::clone(
            self.registry
                .as_ref()
                .ok_or_else(|| anyhow!("fixture registry is absent"))?,
        );
        self.peer._membership.send(
            membership()
                .into_iter()
                .filter_map(|mut member| {
                    if member.id != NodeId(node) {
                        return Some(member);
                    }
                    member.state = state?;
                    Some(member)
                })
                .collect(),
        )?;
        let config = laminar_db::rebalance::RebalanceConfig::test_defaults();
        self.rebalance_tasks = vec![
            laminar_db::rebalance::spawn_snapshot_watcher(
                Arc::clone(&db),
                Arc::clone(&self.assignments),
                Arc::clone(&registry),
                self.rebalance_shutdown.clone(),
                config,
                Some(Arc::clone(&self.peer.controller)),
            ),
            laminar_db::rebalance::spawn_rebalance_controller(
                db,
                Arc::clone(&self.peer.controller),
                Arc::clone(&self.assignments),
                registry,
                self.rebalance_shutdown.clone(),
                config,
            ),
        ];
        Ok(())
    }

    async fn command(&mut self, command: Command) -> Result<Response> {
        match command {
            Command::Connect(node, address) => self
                .sender
                .as_ref()
                .ok_or_else(|| anyhow!("fixture sender is absent"))?
                .register_peer(node, address),
            Command::Catalog => {
                match self.runtime {
                    Runtime::Aggregate => {}
                    Runtime::Windows => {
                        let ddl = [
                            "CREATE SOURCE recovery_input (account BIGINT, amount BIGINT, ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts) FROM \"recovery-cut-probe\" ('fixture' = 'bounded-replay-v1')".into(),
                            // Each record opens its own window, which closes once the frontier of
                            // every database passes its end.
                            "CREATE STREAM recovery_windows AS SELECT account, tumble(ts, INTERVAL '1' MILLISECOND) AS w, SUM(amount) AS total FROM recovery_input GROUP BY account, tumble(ts, INTERVAL '1' MILLISECOND) EMIT ON WINDOW CLOSE".into(),
                            "CREATE SINK recovery_window_probe FROM recovery_windows INTO \"recovery-window-probe\" ('fixture' = 'bounded-replay-v1')".into(),
                        ];
                        self.db()?.execute_cluster_bootstrap_batch(&ddl).await?;
                        return Ok(Response::Done);
                    }
                    Runtime::Sequence(sequence) => {
                        self.db()?
                            .execute_cluster_bootstrap_batch(&sequence.catalog())
                            .await?;
                        return Ok(Response::Done);
                    }
                    Runtime::Native => {
                        self.install_process_catalog().await?;
                        return Ok(Response::Done);
                    }
                    #[cfg(feature = "process-remote")]
                    Runtime::RemoteRust => {
                        self.install_process_catalog().await?;
                        return Ok(Response::Done);
                    }
                }
                let ddl = [
                    "CREATE SOURCE recovery_input (account BIGINT, amount BIGINT, ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) FROM \"recovery-cut-probe\" ('fixture' = 'bounded-replay-v1')".into(),
                    // Split into a stage and an owner, so both take over the lost vnodes.
                    "CREATE STREAM recovery_output AS SELECT account, SUM(total) AS total FROM (SELECT account, SUM(amount) AS total FROM recovery_input GROUP BY account) per_account GROUP BY account".into(),
                    "CREATE SINK recovery_probe FROM recovery_output INTO \"recovery-output-probe\" ('fixture' = 'bounded-replay-v1')".into(),
                    // A keyed view, a view placed by its full row, and an append view: the
                    // survivor restores the first two's lost slices and adopts the third's log.
                    "CREATE MATERIALIZED VIEW recovery_totals AS SELECT account, SUM(amount) AS total, COUNT(*) AS n FROM recovery_input GROUP BY account".into(),
                    "CREATE MATERIALIZED VIEW recovery_amounts AS SELECT total FROM recovery_totals".into(),
                    "CREATE MATERIALIZED VIEW recovery_rows AS SELECT account, amount, ts FROM recovery_input WITH (retention = '1 hour')".into(),
                    "CREATE STREAM chain_mid AS SELECT account, amount, ts FROM recovery_input".into(),
                    "CREATE STREAM chain_right AS SELECT account, amount, ts FROM recovery_input".into(),
                    // Two join stages and an aggregate over them, repartitioned by account, then
                    // amount, then account.
                    "CREATE MATERIALIZED VIEW recovery_chain_totals AS SELECT c.account AS account, SUM(a.amount) AS total, COUNT(*) AS n FROM recovery_input a JOIN chain_mid b ON a.account = b.account AND b.ts BETWEEN a.ts AND a.ts + INTERVAL '2' MILLISECOND JOIN chain_right c ON b.amount = c.amount AND c.ts BETWEEN a.ts AND a.ts + INTERVAL '2' MILLISECOND GROUP BY c.account".into(),
                    // One join stage; the owner runs the last join, reading chain_right directly.
                    "CREATE MATERIALIZED VIEW recovery_chain_rows AS SELECT a.account AS account, a.amount AS left_amount, c.amount AS right_amount FROM recovery_input a JOIN chain_mid b ON a.account = b.account AND b.ts BETWEEN a.ts AND a.ts + INTERVAL '2' MILLISECOND JOIN chain_right c ON b.amount = c.amount AND c.ts BETWEEN a.ts AND a.ts + INTERVAL '2' MILLISECOND WITH (retention = '1000 rows')".into(),
                ];
                self.db()?.execute_cluster_bootstrap_batch(&ddl).await?;
            }
            Command::Start => {
                self.db()?.fence_cluster_startup();
                self.db()?
                    .prepare_cluster_startup_recovery_generation(
                        tokio::time::Instant::now() + DEADLINE,
                    )
                    .await?;
                if self.peer.controller.instance_id() == NodeId(7) {
                    let request = self
                        .peer
                        .controller
                        .next_recovery_fault_request()
                        .map_err(anyhow::Error::msg)?;
                    self.peer
                        .controller
                        .report_fault(request)
                        .await
                        .map_err(anyhow::Error::msg)?;
                }
                self.db()?.start().await?;
                self.db()?.enable_coordinated_recovery()?;
            }
            Command::Prefix(prefix) => {
                let bound = match self.runtime {
                    Runtime::Aggregate | Runtime::Windows => 4,
                    Runtime::Native => 7,
                    #[cfg(feature = "process-remote")]
                    Runtime::RemoteRust => 7,
                    Runtime::Sequence(_) => 0,
                };
                if prefix > bound {
                    return Err(anyhow!("fixture source prefix exceeds its record bound"));
                }
                self.probe.prefix.store(prefix, Ordering::Release);
            }
            Command::HoldRecovery => {
                self.probe.hold.store(true, Ordering::Release);
                self.probe.output.lock().clear();
                self.clear_process_observation();
            }
            Command::RemoveFailedPeer(failed) => self.change_membership(failed, None)?,
            Command::Drain(node) => self.change_membership(node, Some(NodeState::Draining))?,
            Command::ClearProcessObservation => self.clear_process_observation(),
            Command::Observe => return Ok(Response::Observed(Box::new(self.observe().await?))),
            Command::ReadWindows => return Ok(Response::Rows(self.probe.windows.lock().clone())),
            Command::Checkpoint => return self.checkpoint().await,
            Command::ReadView(sql, epoch) => return self.read_view(&sql, epoch).await,
            Command::Subscribe(view, columns) => self.subscribe(view, columns).await?,
            Command::ReadSubscription(view, through) => {
                return self.read_subscription(&view, through).await
            }
            Command::Migrate(operation, statements) => self.migrate(operation, statements).await?,
            Command::Topology(operation) => return self.topology(operation).await,
            Command::Release => self.probe.hold.store(false, Ordering::Release),
            Command::Stop => return Err(anyhow!("the peer lifecycle owns Stop")),
        }
        Ok(Response::Done)
    }

    async fn serve(&mut self, root: &Path) -> Result<u32> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        let mut sequence = 0_u32;
        while tokio::time::Instant::now() < deadline && sequence < 1024 {
            let request = root.join(format!("request-{sequence}.json"));
            if request.exists() {
                let command = read_message(&request)?;
                if matches!(command, Command::Stop) {
                    return Ok(sequence);
                }
                let response = self.command(command).await?;
                write_message(&root.join(format!("response-{sequence}.json")), &response)?;
                sequence += 1;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err(anyhow!("fixture command loop expired"))
    }

    async fn close(&mut self) -> Vec<String> {
        self.probe.hold.store(false, Ordering::Release);
        let mut errors = Vec::new();
        if !crate::cluster::stop_rebalance_tasks(
            &mut self.rebalance_tasks,
            &self.rebalance_shutdown,
        )
        .await
        {
            errors.push("rebalance task cleanup failed".into());
        }
        errors.extend(self.peer.close().await);
        #[cfg(feature = "process-remote")]
        if let Some(mut worker) = self.worker.take() {
            match tokio::time::timeout(DEADLINE, &mut worker).await {
                Ok(Ok(Ok(()))) => {}
                result @ Ok(_) => errors.push(format!("process worker cleanup: {result:?}")),
                Err(error) => {
                    errors.push(format!("process worker cleanup: {error}"));
                    worker.abort();
                    if let Err(error) = worker.await {
                        if !error.is_cancelled() {
                            errors.push(error.to_string());
                        }
                    }
                }
            }
        }
        errors
    }
}

pub(super) async fn run(root: &Path) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .try_init();
    let config: PeerConfig = read_message(&root.join("config.json"))?;
    let objects = shared_store(&config.namespace)?;
    let peer = Peer::acquire(config.node, Arc::clone(&objects), PROCESS_TTL).await?;
    let mut owner = DatabasePeer {
        peer,
        subscriptions: BTreeMap::new(),
        probe: Arc::new(ReplayProbe::default()),
        sender: None,
        registry: None,
        assignments: Arc::new(AssignmentSnapshotStore::new(Arc::clone(&objects))),
        rebalance_shutdown: CancellationToken::new(),
        rebalance_tasks: Vec::new(),
        runtime: config.runtime,
        #[cfg(feature = "process-remote")]
        worker: None,
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        owner.initialize(&config, objects, root).await?;
        owner.serve(root).await
    })
    .catch_unwind()
    .await;
    let cleanup = owner.close().await;
    match outcome {
        Ok(Ok(sequence)) if cleanup.is_empty() => write_message(
            &root.join(format!("response-{sequence}.json")),
            &Response::Done,
        ),
        Ok(Ok(_)) => Err(anyhow!("database peer cleanup failed: {cleanup:?}")),
        Ok(Err(error)) => Err(error.context(format!("database peer cleanup: {cleanup:?}"))),
        Err(primary) => {
            if !cleanup.is_empty() {
                eprintln!("database peer cleanup: {cleanup:?}");
            }
            std::panic::resume_unwind(primary);
        }
    }
}

fn fold_frame(subscription: &mut ViewSubscription, batch: &arrow_array::RecordBatch) -> Result<()> {
    let column = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("subscription frame has no BIGINT column {name}"))
    };
    let kept = subscription
        .columns
        .iter()
        .map(|name| column(name))
        .collect::<Result<Vec<_>>>()?;
    let weights = batch
        .column_by_name("__weight")
        .map(|_| column("__weight"))
        .transpose()?;
    for row in 0..batch.num_rows() {
        let values = kept.iter().map(|column| column.value(row)).collect();
        let weight = weights.map_or(1, |weights| weights.value(row));
        *subscription.rows.entry(values).or_default() += weight;
    }
    subscription.rows.retain(|_, count| *count != 0);
    Ok(())
}
