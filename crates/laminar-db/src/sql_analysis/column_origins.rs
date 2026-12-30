//! The columns that a plan computes its output from, traced by position on the `DataFusion` logical
//! plan.

use std::collections::BTreeSet;

use datafusion_expr::logical_plan::Distinct;
use datafusion_expr::{Expr, JoinType, LogicalPlan};

/// A column of a table, source or stream that a plan scans.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ScanColumn {
    pub(crate) table: String,
    pub(crate) column: String,
}

/// The columns that a value is computed from. A row of a union comes from one of its branches, so
/// a value above unions has origins for each branch that its row can come from.
pub(crate) type Origins = BTreeSet<ScanColumn>;

/// The origins of the output columns `names` taken together, or `None` when a scalar subquery, a
/// grouping set or an unknown node takes part.
pub(crate) fn output_column_origins(
    plan: &LogicalPlan,
    names: &BTreeSet<String>,
) -> Option<Vec<Origins>> {
    let outputs = names
        .iter()
        .map(|name| plan.schema().index_of_column_by_name(None, name))
        .collect::<Option<_>>()?;
    trace(plan, &outputs)
}

/// The origins of the time of `plan`'s window. `None` as in [`output_column_origins`], or when the
/// plan has no window.
pub(crate) fn window_time_origins(plan: &LogicalPlan) -> Option<Vec<Origins>> {
    if let LogicalPlan::Aggregate(aggregate) = plan {
        if let Some(time) = aggregate.group_expr.iter().find_map(window_time) {
            let inputs = columns_read([time], &aggregate.input)?;
            return trace(&aggregate.input, &inputs);
        }
    }
    plan.inputs().into_iter().find_map(window_time_origins)
}

fn window_time(group: &Expr) -> Option<&Expr> {
    crate::exchange_plan::window_boundary(group)?;
    let Expr::ScalarFunction(marker) = super::unaliased(group) else {
        return None;
    };
    marker.args.first()
}

/// The origins of the `outputs` of `plan`, given by position.
fn trace(plan: &LogicalPlan, outputs: &BTreeSet<usize>) -> Option<Vec<Origins>> {
    if outputs.is_empty() {
        return Some(vec![Origins::new()]);
    }
    match plan {
        LogicalPlan::Projection(projection) => {
            let inputs = columns_read(at(&projection.expr, outputs)?, &projection.input)?;
            trace(&projection.input, &inputs)
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => trace(plan.inputs().first()?, outputs),
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            let inputs = columns_read(at(&distinct.select_expr, outputs)?, &distinct.input)?;
            trace(&distinct.input, &inputs)
        }
        LogicalPlan::Unnest(unnest) => {
            let inputs = at(&unnest.dependency_indices, outputs)?;
            trace(&unnest.input, &inputs.into_iter().copied().collect())
        }
        LogicalPlan::Window(window) => {
            let (mut inputs, computed) = split_at(outputs, window.input.schema().fields().len());
            inputs.extend(columns_read(
                at(&window.window_expr, &computed)?,
                &window.input,
            )?);
            trace(&window.input, &inputs)
        }
        LogicalPlan::Aggregate(aggregate) => {
            if matches!(aggregate.group_expr.as_slice(), [Expr::GroupingSet(_)]) {
                return None;
            }
            let (groups, computed) = split_at(outputs, aggregate.group_expr.len());
            let mut exprs = at(&aggregate.group_expr, &groups)?;
            exprs.extend(at(&aggregate.aggr_expr, &computed)?);
            trace(&aggregate.input, &columns_read(exprs, &aggregate.input)?)
        }
        LogicalPlan::Join(join) => {
            if matches!(join.join_type, JoinType::RightSemi | JoinType::RightAnti) {
                return trace(&join.right, outputs);
            }
            let (left, right) = split_at(outputs, join.left.schema().fields().len());
            let (left, right) = (trace(&join.left, &left)?, trace(&join.right, &right)?);
            let pairs = left
                .iter()
                .flat_map(|left| right.iter().map(move |right| left | right));
            Some(pairs.collect())
        }
        LogicalPlan::Union(union) => {
            let branches = union.inputs.iter().map(|branch| trace(branch, outputs));
            Some(branches.collect::<Option<Vec<_>>>()?.concat())
        }
        LogicalPlan::TableScan(scan) => {
            let table = super::table_refs::catalog_object_name(&scan.table_name)?;
            let columns = at(scan.projected_schema.fields(), outputs)?;
            let origins = columns.into_iter().map(|column| ScanColumn {
                table: table.to_owned(),
                column: column.name().clone(),
            });
            Some(vec![origins.collect()])
        }
        _ => None,
    }
}

fn at<'a, T>(items: &'a [T], positions: &BTreeSet<usize>) -> Option<Vec<&'a T>> {
    positions
        .iter()
        .map(|&position| items.get(position))
        .collect()
}

/// The positions below `width`, and the others counted from it.
fn split_at(positions: &BTreeSet<usize>, width: usize) -> (BTreeSet<usize>, BTreeSet<usize>) {
    let below = positions.range(..width).copied().collect();
    let above = positions
        .range(width..)
        .map(|position| position - width)
        .collect();
    (below, above)
}

/// The positions of the columns of `input` that `exprs` read.
fn columns_read<'a>(
    exprs: impl IntoIterator<Item = &'a Expr>,
    input: &LogicalPlan,
) -> Option<BTreeSet<usize>> {
    let mut positions = BTreeSet::new();
    for expr in exprs {
        if expr.contains_scalar_subquery() {
            return None;
        }
        for column in expr.column_refs() {
            positions.insert(input.schema().index_of_column(column).ok()?);
        }
    }
    Some(positions)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::datasource::empty::EmptyTable;

    use super::*;

    async fn plan(sql: &str) -> LogicalPlan {
        let time = DataType::Timestamp(TimeUnit::Microsecond, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", time.clone(), false),
            Field::new("created", time.clone(), true),
            Field::new("stamps", DataType::new_list(time, true), true),
        ]));
        let ctx = laminar_sql::create_session_context();
        laminar_sql::register_streaming_functions(&ctx);
        for table in ["orders", "fills"] {
            ctx.register_table(table, Arc::new(EmptyTable::new(Arc::clone(&schema))))
                .unwrap();
        }
        ctx.state().create_logical_plan(sql).await.unwrap()
    }

    /// The columns of each branch, with the branches separated by a bar.
    fn names(branches: Option<Vec<Origins>>) -> Option<String> {
        let branches = branches?.into_iter().map(|origins| {
            let names = origins
                .into_iter()
                .map(|ScanColumn { table, column }| format!("{table}.{column}"));
            names.collect::<Vec<_>>().join(" ")
        });
        Some(branches.collect::<Vec<_>>().join(" | "))
    }

    async fn origins_of_t(sql: &str) -> Option<Vec<Origins>> {
        output_column_origins(&plan(sql).await, &BTreeSet::from(["t".to_string()]))
    }

    #[tokio::test]
    async fn an_output_is_traced_to_the_columns_that_it_is_computed_from() {
        for (sql, expected) in [
            ("SELECT created AS t FROM orders", "orders.created"),
            (
                "SELECT t FROM (SELECT id, created AS t FROM orders WHERE id > 1) ORDER BY t LIMIT 5",
                "orders.created",
            ),
            ("WITH x AS (SELECT DISTINCT ts AS t FROM orders) SELECT t FROM x", "orders.ts"),
            ("SELECT DISTINCT ON (id) id, ts AS t FROM orders ORDER BY id", "orders.ts"),
            ("SELECT COALESCE(created, ts) AS t FROM orders", "orders.created orders.ts"),
            ("SELECT id, unnest(stamps) AS t FROM orders", "orders.stamps"),
            ("SELECT id, MAX(created) AS t FROM orders GROUP BY id", "orders.created"),
            ("SELECT date_trunc('hour', ts) AS t FROM orders GROUP BY 1", "orders.ts"),
            ("SELECT o.id, f.created AS t FROM orders o JOIN fills f ON o.id = f.id", "fills.created"),
            ("SELECT id, ts AS t FROM fills f RIGHT SEMI JOIN orders o USING (id)", "orders.ts"),
            (
                "SELECT ts AS t FROM orders UNION ALL SELECT created FROM fills",
                "orders.ts | fills.created",
            ),
            (
                "SELECT COALESCE(created, ts) AS t FROM \
                 (SELECT created, ts FROM orders UNION ALL SELECT ts, created FROM fills)",
                "orders.created orders.ts | fills.created fills.ts",
            ),
            (
                "SELECT COALESCE(o.t, f.created) AS t FROM (SELECT id, ts AS t FROM orders \
                 UNION ALL SELECT id, created FROM orders) o JOIN fills f ON o.id = f.id",
                "fills.created orders.ts | fills.created orders.created",
            ),
            (
                "SELECT t FROM (SELECT created AS t, ROW_NUMBER() OVER (ORDER BY ts) FROM orders)",
                "orders.created",
            ),
            (
                "SELECT LAG(created) OVER (ORDER BY id) AS t FROM orders",
                "orders.created orders.id",
            ),
            ("SELECT now() AS t FROM orders", ""),
        ] {
            let origins = names(origins_of_t(sql).await);
            assert_eq!(origins.as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            "SELECT (SELECT MAX(ts) FROM fills) AS t FROM orders",
            "SELECT id, created AS t FROM orders GROUP BY ROLLUP (id, created)",
        ] {
            assert_eq!(origins_of_t(sql).await, None, "{sql}");
        }
    }

    #[tokio::test]
    async fn a_window_is_traced_to_the_columns_that_its_time_is_computed_from() {
        for (from, time, expected) in [
            ("orders", "created", "orders.created"),
            (
                "(SELECT id, created AS ts FROM orders)",
                "ts",
                "orders.created",
            ),
            ("orders o JOIN fills f ON o.id = f.id", "f.ts", "fills.ts"),
        ] {
            let sql = format!(
                "SELECT COUNT(*) + 1 FROM {from} GROUP BY tumble({time}, INTERVAL '1' MINUTE) \
                 HAVING COUNT(*) > 1"
            );
            let origins = names(window_time_origins(&plan(&sql).await));
            assert_eq!(origins.as_deref(), Some(expected), "{sql}");
        }
        let grouped = plan("SELECT created, COUNT(*) FROM orders GROUP BY created").await;
        assert_eq!(window_time_origins(&grouped), None);
    }
}
