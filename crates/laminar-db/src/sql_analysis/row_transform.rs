//! Stateless row transforms, proven on the `DataFusion` logical plan: every node is a projection,
//! filter, `UNNEST` or subquery alias over one scan of a graph input. Each output row then depends
//! only on the input row it came from, so any node may run the query over the rows it holds.
//!
//! INVARIANT: the node list is an allowlist. Expression subqueries are visited as plan nodes and
//! fail it, as does any node `DataFusion` adds later.

use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::TableReference;
use datafusion_expr::LogicalPlan;

/// Whether `plan` is a stateless row transform over exactly one scan of a table `is_input`
/// accepts.
pub(crate) fn is_stateless_row_transform(
    plan: &LogicalPlan,
    is_input: impl Fn(&TableReference) -> bool,
) -> bool {
    let mut scans = 0_usize;
    let mut stateless = true;
    let _ = plan.apply_with_subqueries(|node| {
        stateless = match node {
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::SubqueryAlias(_) => true,
            LogicalPlan::TableScan(scan) => {
                scans += 1;
                scan.fetch.is_none() && scan.filters.is_empty() && is_input(&scan.table_name)
            }
            _ => false,
        };
        Ok(if stateless {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    stateless && scans == 1
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn context() -> SessionContext {
        let ctx = laminar_sql::create_session_context();
        let leg = Fields::from(vec![
            Field::new("side", DataType::Utf8, true),
            Field::new("qty", DataType::Int64, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "legs",
                DataType::List(Arc::new(Field::new("item", DataType::Struct(leg), true))),
                true,
            ),
        ]));
        for table in ["rfqs", "quotes", "reference"] {
            ctx.register_table(table, Arc::new(EmptyTable::new(Arc::clone(&schema))))
                .unwrap();
        }
        ctx
    }

    async fn certified(sql: &str) -> bool {
        let plan = context().state().create_logical_plan(sql).await.unwrap();
        is_stateless_row_transform(&plan, |table| matches!(table.table(), "rfqs" | "quotes"))
    }

    #[tokio::test]
    async fn projections_filters_and_unnest_over_one_input_are_certified() {
        for sql in [
            "SELECT id, ts FROM rfqs",
            "SELECT id, ts, unnest(legs) AS leg FROM rfqs",
            "SELECT id, ts, unnest(legs)['side'] AS side FROM rfqs WHERE id <> 'x'",
            "SELECT id, ts, unnest(unnest(legs)) FROM rfqs",
            "SELECT id, leg['qty'] AS qty FROM (SELECT id, unnest(legs) AS leg FROM rfqs) AS x \
             WHERE leg['qty'] > 0",
            "WITH x AS (SELECT id, ts, unnest(legs) AS leg FROM rfqs) SELECT id, leg FROM x",
            "SELECT id, random() AS r, upper(id) AS loud FROM rfqs",
        ] {
            assert!(certified(sql).await, "{sql}");
        }
    }

    #[tokio::test]
    async fn state_joins_subqueries_and_other_inputs_are_not_certified() {
        for sql in [
            "SELECT DISTINCT id FROM rfqs",
            "SELECT id FROM rfqs GROUP BY id",
            "SELECT id, count(*) FROM rfqs GROUP BY id",
            "SELECT unnest(legs) AS leg, count(*) FROM rfqs GROUP BY 1",
            "SELECT id, row_number() OVER (PARTITION BY id ORDER BY ts) FROM rfqs",
            "SELECT id FROM rfqs ORDER BY id",
            "SELECT id FROM rfqs LIMIT 1",
            "SELECT id FROM rfqs WHERE id IN (SELECT id FROM quotes)",
            "SELECT id FROM rfqs WHERE EXISTS (SELECT 1 FROM quotes WHERE quotes.id = rfqs.id)",
            "SELECT id, (SELECT max(ts) FROM quotes) FROM rfqs",
            "SELECT r.id, l.leg FROM rfqs r CROSS JOIN UNNEST(r.legs) AS l(leg)",
            "SELECT r.id FROM rfqs r JOIN quotes q ON r.id = q.id",
            "SELECT id FROM rfqs UNION ALL SELECT id FROM quotes",
            "SELECT id FROM reference",
            "SELECT * FROM generate_series(1, 3)",
            "SELECT 1",
        ] {
            assert!(!certified(sql).await, "{sql}");
        }
    }
}
