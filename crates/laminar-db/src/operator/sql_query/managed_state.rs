//! The managed state a SQL query owns once it is planned.

use super::{QueryState, SqlQueryOperator};
use crate::aggregate_state::IncrementalAggState;
use crate::error::DbError;
use crate::operator::capability::{ManagedStateContract, OperatorCapability, OperatorStateClass};

impl SqlQueryOperator {
    /// Plan the query and adopt the managed state its plan has. Only a planned incremental
    /// aggregate owns managed state. The classifier reads only the SQL text: it can declare state
    /// that the plan lacks, and it leaves unclassified some queries that plan an aggregate, such
    /// as an aggregate over a subquery.
    pub(super) async fn plan_managed_state(&mut self) -> Result<(), DbError> {
        if matches!(self.state, QueryState::Uninit) {
            if let Err(error) = self.lazy_init().await {
                // A query that declared no state reports its planning error on its first cycle,
                // where the graph isolates it, instead of failing the whole pipeline's start.
                if self.capability.managed_state.is_some() || error.requires_pipeline_halt() {
                    return Err(error);
                }
                return Ok(());
            }
        }
        match &self.state {
            QueryState::Agg(aggregate) if self.capability.managed_state.is_none() => {
                self.capability = OperatorCapability {
                    state_class: aggregate_state_class(aggregate),
                    managed_state: Some(ManagedStateContract::SqlAggregateV1),
                    ..self.capability
                };
            }
            QueryState::Agg(_) => {}
            _ => self.capability.managed_state = None,
        }
        Ok(())
    }
}

pub(super) fn aggregate_state_class(aggregate: &IncrementalAggState) -> OperatorStateClass {
    if aggregate.num_group_cols() == 0 {
        OperatorStateClass::GlobalSingleton
    } else {
        OperatorStateClass::VnodeKeyed
    }
}
