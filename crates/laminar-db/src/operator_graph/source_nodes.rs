//! The nodes that hand a source's rows to the graph.

use std::sync::Arc;

use arrow_array::RecordBatch;
use async_trait::async_trait;

use super::{GraphNode, GraphOperator, OperatorCheckpoint, OperatorGraph};
use crate::error::DbError;
use crate::operator::capability::{OperatorCapability, OperatorImplementation};

#[derive(Clone, Copy)]
pub(super) enum SourceBatchView {
    Visible,
    Positioned,
    /// Rows that the source found late, which are staged before the cycle.
    Late,
}

pub(super) struct SourceRoute {
    pub(super) name: Arc<str>,
    pub(super) node_id: usize,
    pub(super) view: SourceBatchView,
}

/// Hands its one input on unchanged.
pub(super) struct SourcePassthrough;

#[async_trait]
impl GraphOperator for SourcePassthrough {
    fn cluster_capability(&self) -> OperatorCapability {
        OperatorCapability::fixed(OperatorImplementation::SourcePassthrough)
    }

    async fn process(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        _watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        Ok(inputs.first().cloned().unwrap_or_default())
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        Ok(None)
    }
}

impl OperatorGraph {
    pub(super) fn ensure_source_node(&mut self, table_name: &str) -> usize {
        if let Some(&id) = self.source_map.get(table_name) {
            return id;
        }
        let node_id = self.allocate_source_node(table_name);
        self.source_map.insert(Arc::from(table_name), node_id);
        node_id
    }

    pub(super) fn ensure_positioned_source_node(&mut self, table_name: &str) -> usize {
        if let Some(&id) = self.positioned_source_map.get(table_name) {
            return id;
        }
        let node_id = self.allocate_source_node(&format!("__positioned_source::{table_name}"));
        self.positioned_source_map
            .insert(Arc::from(table_name), node_id);
        node_id
    }

    pub(super) fn ensure_late_source_node(&mut self, table_name: &str) -> usize {
        if let Some(&id) = self.late_source_map.get(table_name) {
            return id;
        }
        let node_id = self.allocate_source_node(&format!("__late_rows::{table_name}"));
        self.late_source_map.insert(Arc::from(table_name), node_id);
        node_id
    }

    fn allocate_source_node(&mut self, node_name: &str) -> usize {
        let operator = Box::new(SourcePassthrough);
        let node_id = self.allocate_node(GraphNode::new(Arc::from(node_name), operator, 1));
        self.source_node_ids.insert(node_id);
        node_id
    }

    pub(super) fn list_source_routes(&mut self) {
        self.source_list.clear();
        for (nodes, view) in [
            (&self.source_map, SourceBatchView::Visible),
            (&self.positioned_source_map, SourceBatchView::Positioned),
            (&self.late_source_map, SourceBatchView::Late),
        ] {
            self.source_list
                .extend(nodes.iter().map(|(name, &node_id)| SourceRoute {
                    name: Arc::clone(name),
                    node_id,
                    view,
                }));
        }
    }
}
