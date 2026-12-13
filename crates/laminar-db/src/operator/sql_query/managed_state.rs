//! The managed state a SQL query owns once it is planned.

use super::{QueryState, SqlQueryOperator};
use crate::aggregate_state::IncrementalAggState;
use crate::error::DbError;
use crate::operator::capability::{ManagedStateContract, OperatorCapability, OperatorStateClass};

impl SqlQueryOperator {
    /// Plan the query and adopt the managed state its plan has. Only a planned incremental
    /// aggregate owns managed state; any other query runs over each cycle's input alone and keeps
    /// nothing from one cycle to the next. The classifier reads only the SQL text: it can declare
    /// state that the plan lacks, and it leaves unclassified some queries that plan an aggregate,
    /// such as an aggregate over a subquery. A query it declared no state for plans only an
    /// aggregate here; any other plans on its first cycle, where the graph isolates a planning
    /// error.
    pub(super) async fn plan_managed_state(&mut self) -> Result<(), DbError> {
        let mut is_planned = true;
        if matches!(self.state, QueryState::Uninit) {
            if self.capability.managed_state.is_some() {
                self.lazy_init().await?;
            } else if let Err(error) = self.init_aggregate().await {
                if error.requires_pipeline_halt() {
                    return Err(error);
                }
                is_planned = false;
            }
        }
        match &mut self.state {
            QueryState::Agg(aggregate) if self.capability.managed_state.is_none() => {
                // Startup loads reference tables after this, so plan the input again on first use.
                aggregate.discard_pre_aggregate_plan();
                self.capability = OperatorCapability {
                    state_class: aggregate_state_class(aggregate),
                    managed_state: Some(ManagedStateContract::SqlAggregateV1),
                    ..self.capability
                };
            }
            QueryState::Agg(_) => {}
            // A query whose planning failed keeps the classifier's verdict until it plans.
            _ if !is_planned => {}
            _ => {
                self.capability.managed_state = None;
                self.capability.state_class = OperatorStateClass::Stateless;
            }
        }
        Ok(())
    }

    /// Plan the query as an incremental aggregate, if it is one.
    pub(super) async fn init_aggregate(&mut self) -> Result<bool, DbError> {
        self.invalidate_local_aggregate_output_cache();
        let Some(aggregate) = IncrementalAggState::try_from_sql(
            &self.ctx,
            &self.sql,
            self.emit_changelog,
            self.key_group_count,
        )
        .await?
        else {
            return Ok(false);
        };
        if self.emit_changelog && aggregate.having_filter().is_some() {
            return Err(DbError::Pipeline(format!(
                "aggregate '{}' cannot use HAVING with changelog output until transition-aware HAVING retractions are implemented",
                self.op_name
            )));
        }
        #[cfg(feature = "cluster")]
        self.validate_cluster_aggregate(&aggregate)?;
        self.log_execution_path(aggregate.compiled_projection().is_some());
        self.state = QueryState::Agg(Box::new(aggregate));
        Ok(true)
    }
}

pub(super) fn aggregate_state_class(aggregate: &IncrementalAggState) -> OperatorStateClass {
    if aggregate.num_group_cols() == 0 {
        OperatorStateClass::GlobalSingleton
    } else {
        OperatorStateClass::VnodeKeyed
    }
}
