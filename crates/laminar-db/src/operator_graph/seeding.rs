//! A view that a topology migration adds over a changelog the migration keeps starts from that
//! changelog's rows at the migration's cut.

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::RecordBatch;

use super::input_admission::retained_input_bytes;
use super::{DbError, OperatorGraph};

impl OperatorGraph {
    /// Seed every view the migration adds over a changelog it preserves, when restoring the
    /// parent's checkpoint. A target checkpoint's state already holds the seed.
    #[cfg(feature = "cluster")]
    pub(super) fn seed_views_at_cut(
        &mut self,
        recovered: &crate::recovery_manager::RecoveredState,
        input: &laminar_core::cluster::control::TopologyRestoreInput,
    ) -> Result<(), DbError> {
        use laminar_core::cluster::control::topology::{
            ClusterTopologyObjectTransition, TopologyInitialization,
        };
        use laminar_core::cluster::control::CatalogObjectKind;

        let descriptor = input.descriptor();
        if recovered.committed.pipeline_identity != descriptor.parent_pipeline {
            return Ok(());
        }
        for view in descriptor
            .objects
            .iter()
            .filter(|object| object.initialization == TopologyInitialization::SeedFromUpstreamAtCut)
        {
            let upstreams: Vec<&str> = view
                .dependencies
                .iter()
                .filter(|dependency| {
                    descriptor.objects.iter().any(|object| {
                        &object.name == *dependency
                            && object.transition == ClusterTopologyObjectTransition::Preserve
                            && object.kind != CatalogObjectKind::Source
                    })
                })
                .map(String::as_str)
                .collect();
            self.seed_view_at_cut(&view.name, &upstreams)?;
        }
        Ok(())
    }

    /// Seed each of `views`, which a local topology migration adds at the restored cut, from
    /// every stream it reads that is not one of `added` and that keeps its changelog's rows: a
    /// changelog aggregate's emitted rows, or a changelog view's slices. Returns the streams each
    /// view was seeded from. A migration runs this on its candidate graph, whose managed state is
    /// empty, to learn which reads the start will seed.
    pub(crate) fn seed_added_views(
        &mut self,
        views: &BTreeSet<String>,
        added: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, DbError> {
        let mut seeded = BTreeMap::new();
        for view in views {
            let mut upstreams = BTreeSet::new();
            for (node, port, source) in self.view_input_ports(view) {
                let upstream = &self.nodes[source].name;
                if added.contains(laminar_core::catalog::operator_owner(upstream)) {
                    continue;
                }
                let Some(changelog) = self.changelog_at_cut(source) else {
                    continue;
                };
                upstreams.insert(upstream.to_string());
                self.queue_seed(view, node, port, changelog?)?;
            }
            if !upstreams.is_empty() {
                seeded.insert(view.clone(), upstreams);
            }
        }
        Ok(seeded)
    }

    /// Queue, on each input port of `view`'s operators that reads one of `upstreams`, the rows
    /// that upstream holds at the restored cut on this node, ahead of any later input.
    #[cfg(feature = "cluster")]
    fn seed_view_at_cut(&mut self, view: &str, upstreams: &[&str]) -> Result<(), DbError> {
        let ports: Vec<_> = self
            .view_input_ports(view)
            .into_iter()
            .filter(|&(_, _, source)| upstreams.contains(&self.nodes[source].name.as_ref()))
            .collect();
        if ports.is_empty() {
            return Err(DbError::Checkpoint(format!(
                "view '{view}' reads none of the changelogs it seeds from"
            )));
        }
        for (node, port, source) in ports {
            let changelog = self.changelog_at_cut(source).unwrap_or_else(|| {
                Err(DbError::Checkpoint(format!(
                    "'{}' keeps no rows at the cut for a new view to seed from",
                    self.nodes[source].name
                )))
            })?;
            self.queue_seed(view, node, port, changelog)?;
        }
        Ok(())
    }

    /// Each input port of `view`'s operators, its stages' included, with the node it reads.
    fn view_input_ports(&self, view: &str) -> Vec<(usize, usize, usize)> {
        let mut ports = Vec::new();
        for (node, sources) in self.input_sources.iter().enumerate() {
            let name = &self.nodes[node].name;
            if self.nodes[node].removed
                || (name.as_ref() != view && crate::sql_analysis::stage_owner(name) != Some(view))
            {
                continue;
            }
            for (port, &source) in sources.iter().enumerate() {
                if source < self.nodes.len() {
                    ports.push((node, port, source));
                }
            }
        }
        ports
    }

    /// Queue `changelog` on input `port` of `node`, one of `view`'s operators, ahead of any later
    /// input.
    fn queue_seed(
        &mut self,
        view: &str,
        node: usize,
        port: usize,
        changelog: Vec<RecordBatch>,
    ) -> Result<(), DbError> {
        let port = u8::try_from(port).map_err(|_| {
            DbError::Checkpoint(format!("view '{view}' has an input port above 255"))
        })?;
        let bytes = retained_input_bytes(&changelog);
        self.require_port_capacity(node, port, changelog.len(), bytes)?;
        self.push_to_port(node, port, changelog, bytes);
        Ok(())
    }

    /// The rows stream node `upstream` holds at the restored cut as a changelog: an aggregate's
    /// emitted rows, or else the slices of the view it materializes; `None` when it keeps none.
    fn changelog_at_cut(&self, upstream: usize) -> Option<Result<Vec<RecordBatch>, DbError>> {
        let result = laminar_core::mv::view_result_operator(&self.nodes[upstream].name);
        self.nodes[upstream]
            .operator
            .changelog_at_cut()
            .or_else(|| {
                self.find_node(&result)
                    .and_then(|node| self.nodes[node].operator.changelog_at_cut())
            })
    }
}
