//! The query and physical plan an aggregate runs over its input when no compiled projection covers
//! it.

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

pub(crate) async fn plan(
    ctx: &SessionContext,
    pre_agg_sql: &str,
) -> Result<Arc<dyn ExecutionPlan>, DbError> {
    let logical = ctx
        .sql(pre_agg_sql)
        .await
        .map_err(|e| DbError::Pipeline(format!("pre-agg SQL planning failed: {e}")))?;
    create_cached_physical_plan(ctx, logical.logical_plan())
        .await
        .map_err(|e| DbError::Pipeline(format!("pre-agg physical planning failed: {e}")))
}

pub(crate) struct SqlClauses {
    ctes: String,
    pub(crate) from_clause: String,
    pub(crate) where_clause: String,
}

impl SqlClauses {
    /// The query that computes `select_items` over the rows the aggregate reads.
    pub(crate) fn pre_aggregate_sql(&self, select_items: &[String]) -> String {
        format!(
            "{}SELECT {} FROM {}{}",
            self.ctes,
            select_items.join(", "),
            self.from_clause,
            self.where_clause,
        )
    }
}

pub(crate) fn extract_clauses(sql: &str) -> SqlClauses {
    if let Ok(clauses) = extract_clauses_ast(sql) {
        return clauses;
    }
    // Fallback for non-standard SQL.
    SqlClauses {
        ctes: String::new(),
        from_clause: extract_from_clause_heuristic(sql),
        where_clause: extract_where_clause_heuristic(sql),
    }
}

fn extract_clauses_ast(sql: &str) -> Result<SqlClauses, DbError> {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let dialect = GenericDialect {};
    let stmts = Parser::parse_sql(&dialect, sql)
        .map_err(|e| DbError::Pipeline(format!("SQL parse error: {e}")))?;

    let stmt = stmts
        .into_iter()
        .next()
        .ok_or_else(|| DbError::Pipeline("empty SQL statement".to_string()))?;

    let sqlparser::ast::Statement::Query(query) = stmt else {
        return Err(DbError::Pipeline("expected SELECT statement".to_string()));
    };

    let ctes = query
        .with
        .as_ref()
        .map(|with| format!("{with} "))
        .unwrap_or_default();
    let sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return Err(DbError::Pipeline("expected simple SELECT".to_string()));
    };

    let from_clause = select
        .from
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");

    let where_clause = select
        .selection
        .as_ref()
        .map(|expr| format!(" WHERE {expr}"))
        .unwrap_or_default();

    Ok(SqlClauses {
        ctes,
        from_clause,
        where_clause,
    })
}

fn extract_from_clause_heuristic(sql: &str) -> String {
    let upper = sql.to_uppercase();
    let from_pos = upper.find(" FROM ").map(|p| p + 6);
    let Some(start) = from_pos else {
        return String::new();
    };
    let rest = &sql[start..];
    let end_keywords = [" WHERE ", " GROUP ", " ORDER ", " LIMIT ", " HAVING "];
    let end = end_keywords
        .iter()
        .filter_map(|kw| rest.to_uppercase().find(kw))
        .min()
        .unwrap_or(rest.len());
    rest[..end].trim().to_string()
}

fn extract_where_clause_heuristic(sql: &str) -> String {
    let upper = sql.to_uppercase();
    let where_pos = upper.find(" WHERE ");
    let Some(start) = where_pos else {
        return String::new();
    };
    let rest = &sql[start..];
    let end_keywords = [" GROUP ", " ORDER ", " LIMIT ", " HAVING "];
    let end = end_keywords
        .iter()
        .filter_map(|kw| rest[7..].to_uppercase().find(kw).map(|p| p + 7))
        .min()
        .unwrap_or(rest.len());
    format!(" {}", rest[..end].trim())
}
