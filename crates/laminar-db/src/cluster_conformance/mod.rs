//! Cluster SQL conformance: one query either produces the embedded result on three in-process
//! cluster nodes or is rejected at `CREATE`. Embedded output is also checked against batch SQL
//! over the complete input, so a defect shared by both modes cannot pass as agreement.

mod changelog_sources;
mod cluster;
mod functions;
mod oracle;
mod source;
mod tests;
mod views;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;

use crate::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal, SubscriptionReader};
use crate::LaminarDB;
use cluster::{Cluster, Startup};
use oracle::{Consolidated, OutputForm};
use source::{Delivery, FixtureKind, FixtureSource};

pub(super) const DEADLINE: Duration = Duration::from_secs(40);
const NODES: u64 = 3;
const VNODES: u32 = 12;
/// How long a failed checkpoint waits for the nodes to record the fault behind it.
const FAULT_RECORD_WAIT: Duration = Duration::from_secs(2);
/// Long enough that no temporal join history is evicted while a case runs.
const TEMPORAL_RETENTION: Duration = Duration::from_secs(60);

struct Case {
    name: &'static str,
    sources: Vec<FixtureSource>,
    streams: Vec<String>,
    observe: &'static str,
    form: OutputForm,
    /// Batch SQL over the complete input whose rows equal the consolidated stream output.
    ground_truth: Option<&'static str>,
    /// Checkpoint repeatedly while the sources deliver; in cluster mode some checkpoint flush
    /// must move rows across an exchange.
    checkpoint_under_load: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Cluster output equals embedded output.
    Equal,
    /// Cluster admission rejected the catalog before any node started.
    Rejected(String),
    /// Embedded rejects it too, so it is not a cluster gap.
    UnsupportedEverywhere(String),
}

impl Case {
    fn ddl(&self) -> Vec<String> {
        self.sources
            .iter()
            .map(FixtureSource::ddl)
            .chain(self.streams.iter().cloned())
            .collect()
    }

    fn batch_count(&self) -> u64 {
        self.sources.iter().map(FixtureSource::batch_count).sum()
    }

    /// Classify the case; `Err` is a conformance bug with its evidence.
    async fn run(&self) -> Result<Verdict, String> {
        let truth = match self.ground_truth {
            Some(sql) => Some(oracle::ground_truth(&self.sources, sql).await?),
            None => None,
        };
        let embedded = match self.run_embedded(truth.as_ref()).await? {
            Ok(output) => output,
            Err(reason) => return Ok(Verdict::UnsupportedEverywhere(reason)),
        };
        if embedded.is_empty() {
            return Err(format!(
                "{}: empty embedded output proves nothing",
                self.name
            ));
        }
        if let Some(source) = self.sources.iter().find(|source| {
            source.kind == FixtureKind::Generated
                && (0..NODES)
                    .filter(|node| reads_channel(source, *node))
                    .count()
                    < 2
        }) {
            return Err(format!(
                "{}: every split of '{}' lands on one node",
                self.name, source.name
            ));
        }
        if let Some(truth) = truth {
            if truth != embedded {
                return Err(format!(
                    "{}: embedded output diverges from batch ground truth; {}",
                    self.name,
                    oracle::diff(&truth, &embedded)
                ));
            }
        }
        let cluster = match Cluster::start(NODES, VNODES, &self.sources, &self.ddl()).await {
            Startup::Running(cluster) => cluster,
            Startup::Rejected(error) => return Ok(Verdict::Rejected(error.to_string())),
        };
        let observed = self.observe_cluster(&cluster, &embedded).await;
        cluster.shutdown().await;
        let observed = observed?;
        if observed != embedded {
            return Err(format!(
                "{}: cluster output diverges from embedded; {}",
                self.name,
                oracle::diff(&embedded, &observed)
            ));
        }
        Ok(Verdict::Equal)
    }

    /// `Ok(Err(reason))` when embedded DDL rejects the catalog. A generator delivers no
    /// countable batches, so with one the output settles on `truth` instead.
    async fn run_embedded(
        &self,
        truth: Option<&Consolidated>,
    ) -> Result<Result<Consolidated, String>, String> {
        let generated = self
            .sources
            .iter()
            .any(|source| source.kind == FixtureKind::Generated);
        let truth = match truth {
            Some(truth) => Some(truth),
            None if generated => {
                return Err(format!(
                    "{}: a generated source needs ground truth",
                    self.name
                ));
            }
            None => None,
        };
        let directory = tempfile::tempdir().map_err(|e| e.to_string())?;
        let polled = Arc::new(AtomicU64::new(0));
        let db = embedded_db(&self.sources, &polled, directory.path()).await?;
        for statement in self.ddl() {
            if let Err(error) = functions::define(&db, &statement).await {
                let _ = db.shutdown().await;
                return Ok(Err(error.to_string()));
            }
        }
        let reader = self.subscribe(&db)?;
        let started = db.start().await.map_err(|e| format!("embedded start: {e}"));
        let output = match started.and_then(|()| self.portal(&db, reader)) {
            Ok(portal) => {
                let (dbs, mut portals, mut published) = ([Arc::clone(&db)], [portal], [0]);
                let delivery = Delivery::unlimited();
                let output = self
                    .drain(&dbs, &mut portals, &[polled], &delivery, &mut published)
                    .await;
                match (output, truth.filter(|_| generated)) {
                    (Ok(mut output), Some(truth)) => self
                        .settle(&dbs, &mut portals, &mut output, &mut published, truth)
                        .await
                        .map(|_| output),
                    (output, _) => output,
                }
            }
            Err(error) => Err(error),
        };
        let _ = tokio::time::timeout(DEADLINE, db.shutdown()).await;
        Ok(Ok(oracle::consolidate(&output?, self.form)
            .map_err(|e| format!("{}: embedded {e}", self.name))?))
    }

    async fn observe_cluster(
        &self,
        cluster: &Cluster,
        embedded: &Consolidated,
    ) -> Result<Consolidated, String> {
        let readers = cluster
            .dbs
            .iter()
            .map(|db| self.subscribe(db))
            .collect::<Result<Vec<_>, _>>()?;
        if self.checkpoint_under_load {
            // A slow start must not deliver every batch before the first checkpoint.
            cluster.delivery.allow(0);
            cluster.delivery.slow_reads.store(true, Ordering::Release);
        }
        cluster
            .activate()
            .await
            .map_err(|e| format!("{}: cluster runtime failure at start: {e}", self.name))?;
        let mut portals = cluster
            .dbs
            .iter()
            .zip(readers)
            .map(|(db, reader)| self.portal(db, reader))
            .collect::<Result<Vec<_>, _>>()?;
        let mut published = vec![0; cluster.dbs.len()];
        cluster.delivery.allow(u64::MAX);
        let mut output = self
            .drain(
                &cluster.dbs,
                &mut portals,
                &cluster.polled,
                &cluster.delivery,
                &mut published,
            )
            .await?;
        if self.checkpoint_under_load && !cluster.dbs.iter().any(|db| flush_crossed_exchange(db)) {
            return Err(format!(
                "{}: no checkpoint flush ran past its first wave and idle confirmation",
                self.name
            ));
        }
        if let Some((idle, _)) = (0..NODES).zip(&cluster.polled).find(|(node, polled)| {
            self.reads_fixture_input(*node) && polled.load(Ordering::Acquire) == 0
        }) {
            return Err(format!("{}: node {} read no input", self.name, idle + 1));
        }
        let observed = self
            .settle(
                &cluster.dbs,
                &mut portals,
                &mut output,
                &mut published,
                embedded,
            )
            .await?;
        // A node without input is only tested if its own operators emit; a diverging output is
        // reported as such by the caller.
        if let Some((idle, _)) = (0..NODES)
            .zip(&published)
            .find(|(node, rows)| observed == *embedded && !self.reads_input(*node) && **rows == 0)
        {
            return Err(format!(
                "{}: node {} owns no partition and published no rows, so the case does not test \
                 its frontier",
                self.name,
                idle + 1
            ));
        }
        Ok(observed)
    }

    /// Whether node `node` (0-based) owns a partition of any source.
    fn reads_input(&self, node: u64) -> bool {
        self.sources
            .iter()
            .any(|source| reads_channel(source, node))
    }

    /// Whether node `node` (0-based) owns a partition the fixture connector delivers.
    fn reads_fixture_input(&self, node: u64) -> bool {
        self.sources
            .iter()
            .any(|source| source.kind != FixtureKind::Generated && reads_channel(source, node))
    }

    /// A cluster window closes only once its input's frontier has crossed each exchange, which the
    /// checkpoint taken right after delivery need not include. Checkpoint until the output equals
    /// `expected` or the deadline passes, and return the last observation for the caller to
    /// compare.
    async fn settle(
        &self,
        dbs: &[Arc<LaminarDB>],
        portals: &mut [SubscriptionPortal],
        batches: &mut Vec<RecordBatch>,
        published: &mut [usize],
        expected: &Consolidated,
    ) -> Result<Consolidated, String> {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let observed = oracle::consolidate(batches, self.form)
                .map_err(|e| format!("{}: cluster {e}", self.name))?;
            if observed == *expected || tokio::time::Instant::now() >= deadline {
                return Ok(observed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.checkpoint(dbs).await?;
            self.read_portals(portals, batches, published)?;
        }
    }

    /// Read what every portal published, counting rows per portal in `published`.
    fn read_portals(
        &self,
        portals: &mut [SubscriptionPortal],
        batches: &mut Vec<RecordBatch>,
        published: &mut [usize],
    ) -> Result<(), String> {
        for (portal, rows) in portals.iter_mut().zip(published.iter_mut()) {
            let before = batches.len();
            read_published(portal, batches).map_err(|e| format!("{}: {e}", self.name))?;
            *rows += batches[before..]
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>();
        }
        Ok(())
    }

    /// Owner-local observation of the stream log, attached before start so no output is missed;
    /// it makes no distributed delivery claim.
    fn subscribe(&self, db: &LaminarDB) -> Result<SubscriptionReader, String> {
        db.subscription_registry
            .subscribe(self.observe, SubscribeStart::Tail)
            .map_err(|e| format!("{}: subscribe: {e:?}", self.name))
    }

    /// Stream schemas resolve at launch, so the portal wraps the reader after start.
    fn portal(
        &self,
        db: &LaminarDB,
        reader: SubscriptionReader,
    ) -> Result<SubscriptionPortal, String> {
        let schema = db
            .lookup_subscription_schema(self.observe)
            .ok_or_else(|| format!("{}: stream '{}' has no schema", self.name, self.observe))?;
        Ok(SubscriptionPortal::open(self.observe, schema, reader))
    }

    /// Wait until every fixture batch is delivered, commit a checkpoint on the first (leader)
    /// node, and read everything each portal published before it.
    async fn drain(
        &self,
        dbs: &[Arc<LaminarDB>],
        portals: &mut [SubscriptionPortal],
        polled: &[Arc<AtomicU64>],
        delivery: &Delivery,
        published: &mut [usize],
    ) -> Result<Vec<RecordBatch>, String> {
        let total = self.batch_count();
        let delivered = || -> u64 { polled.iter().map(|p| p.load(Ordering::Acquire)).sum() };
        if self.checkpoint_under_load {
            let under_load = async {
                while delivered() < total {
                    self.checkpoint(dbs).await?;
                    // Slow reads to the end would multiply the time that the large cases take.
                    if dbs.iter().any(|db| flush_crossed_exchange(db)) {
                        delivery.slow_reads.store(false, Ordering::Release);
                    }
                }
                Ok::<_, String>(())
            };
            tokio::time::timeout(DEADLINE, under_load)
                .await
                .map_err(|_| {
                    format!("{}: sources did not finish under checkpoints", self.name)
                })??;
        }
        wait_until(DEADLINE, || delivered() >= total)
            .await
            .map_err(|()| {
                format!(
                    "{}: sources delivered {} of {total} batches",
                    self.name,
                    delivered()
                )
            })?;
        self.checkpoint(dbs).await?;
        let mut batches = Vec::new();
        self.read_portals(portals, &mut batches, published)?;
        Ok(batches)
    }

    /// Commit a checkpoint from the first (leader) node. A failed checkpoint reports each node's
    /// pipeline fault, which a faulted pipeline records just after it fails the checkpoint.
    async fn checkpoint(&self, dbs: &[Arc<LaminarDB>]) -> Result<(), String> {
        let checkpoint = match dbs[0].checkpoint_with_timeout(DEADLINE).await {
            Ok(checkpoint) => checkpoint,
            Err(error) => {
                let faulted = || dbs.iter().any(|db| db.last_fault().is_some());
                let _ = wait_until(FAULT_RECORD_WAIT, faulted).await;
                let faults: Vec<_> = dbs.iter().map(|db| db.last_fault()).collect();
                return Err(format!(
                    "{}: checkpoint on {} node(s): {error}; node faults {faults:?}",
                    self.name,
                    dbs.len()
                ));
            }
        };
        if !checkpoint.success {
            return Err(format!("{}: checkpoint failed: {checkpoint:?}", self.name));
        }
        Ok(())
    }
}

/// Whether node `node` (0-based) owns a partition of `source`. The conformance assignment gives
/// vnode `v` to node `v % NODES`. The fixture connector reads partition `p` on the owner of vnode
/// `p % VNODES`; the generator's splits follow the engine's channel route.
fn reads_channel(source: &FixtureSource, node: u64) -> bool {
    let vnodes = std::num::NonZeroU32::new(VNODES).expect("the conformance cluster has vnodes");
    let partitions = u32::try_from(source.partitions.len()).expect("fixture partitions fit in u32");
    (0..partitions).any(|partition| {
        let vnode = match source.kind {
            FixtureKind::Partitioned => partition % VNODES,
            FixtureKind::Generated => {
                laminar_core::state::SourceChannelRoute::V1.vnode(source.name, partition, vnodes)
            }
            FixtureKind::Queue { .. } => {
                laminar_core::state::SourceChannelRoute::V1.vnode(source.name, 0, vnodes)
            }
        };
        u64::from(vnode) % NODES == node
    })
}

/// An embedded database that reads every fixture partition and checkpoints into `directory`.
async fn embedded_db(
    sources: &[FixtureSource],
    polled: &Arc<AtomicU64>,
    directory: &std::path::Path,
) -> Result<Arc<LaminarDB>, String> {
    LaminarDB::builder()
        .delivery_guarantee(laminar_connectors::connector::DeliveryGuarantee::AtLeastOnce)
        .temporal_join_idle_history_retention(TEMPORAL_RETENTION)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            data_dir: Some(directory.into()),
            interval_ms: None,
            ..Default::default()
        })
        .register_connector(source::register(
            sources.to_vec(),
            Arc::clone(polled),
            Delivery::unlimited(),
            source::Queues::new(sources),
        ))
        .build()
        .await
        .map_err(|e| e.to_string())
}

/// Whether a checkpoint flush on `db` ran past its first wave and idle confirmation, i.e. moved
/// rows across a remote exchange while the sources were held.
fn flush_crossed_exchange(db: &LaminarDB) -> bool {
    let Some(metrics) = db.engine_metrics() else {
        return false;
    };
    let families = prometheus::core::Collector::collect(&metrics.checkpoint_shuffle_flush_waves);
    let histogram = families[0].get_metric()[0].get_histogram();
    let within_two_waves = histogram
        .get_bucket()
        .iter()
        .find(|bucket| bucket.upper_bound() >= 2.0)
        .map_or(0, prometheus::proto::Bucket::cumulative_count);
    within_two_waves < histogram.get_sample_count()
}

async fn wait_until(deadline: Duration, mut done: impl FnMut() -> bool) -> Result<(), ()> {
    tokio::time::timeout(deadline, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| ())
}

/// Every row published before a committed checkpoint is already in the log: the cut drains the
/// graph and publishes cycle output before capture. Cluster barriers go to the distributed
/// subscription gateway, not this owner-local log, so no barrier frame is awaited.
fn read_published(
    portal: &mut SubscriptionPortal,
    batches: &mut Vec<RecordBatch>,
) -> Result<(), String> {
    while let Some(frame) = portal.try_next_frame() {
        match frame {
            PortalFrame::Batch { batch, .. } => batches.push(batch),
            PortalFrame::Barrier { .. } => {}
            terminal => return Err(format!("terminal portal frame: {terminal:?}")),
        }
    }
    Ok(())
}
