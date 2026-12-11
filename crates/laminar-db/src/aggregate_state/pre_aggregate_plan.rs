//! The physical plan an aggregate runs over its input when no compiled projection covers it.

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use super::{DbError, IncrementalAggState};
use crate::operator::create_cached_physical_plan;

impl IncrementalAggState {
    /// Drop the pre-aggregate plan: it holds the rows of every reference table it read when it
    /// was planned.
    pub(crate) fn discard_pre_aggregate_plan(&mut self) {
        self.cached_pre_agg_physical = None;
    }

    /// Plan the pre-aggregate query again after [`Self::discard_pre_aggregate_plan`].
    pub(crate) async fn replan_pre_aggregate(
        &mut self,
        ctx: &SessionContext,
    ) -> Result<&Arc<dyn ExecutionPlan>, DbError> {
        let physical = plan(ctx, &self.pre_agg_sql).await?;
        Ok(self.cached_pre_agg_physical.insert(physical))
    }
}

pub(super) async fn plan(
    ctx: &SessionContext,
    pre_agg_sql: &str,
) -> Result<Arc<dyn ExecutionPlan>, DbError> {
    let logical = ctx.sql(pre_agg_sql).await.map_err(|e| {
        DbError::Pipeline(format!("pre-agg SQL planning failed for aggregate: {e}"))
    })?;
    create_cached_physical_plan(ctx, logical.logical_plan())
        .await
        .map_err(|e| DbError::Pipeline(format!("pre-agg physical planning failed: {e}")))
}
