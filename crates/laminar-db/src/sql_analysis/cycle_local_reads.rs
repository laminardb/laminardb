//! Stream reads no operator keeps state for: a join between streams below a statement's top-level
//! `SELECT` (in a subquery, a CTE or a set operation branch), a subquery expression that reads a
//! stream, and an `INTERSECT`, `EXCEPT` or `UNION` without `ALL` between streams. Such a read runs
//! inside one cycle's plan, so it sees only that cycle's rows.

use std::ops::ControlFlow;

use rustc_hash::FxHashSet;
use sqlparser::ast::{
    Ident, Query, Select, SetExpr, SetOperator, SetQuantifier, TableFactor, TableWithJoins, Visit,
    Visitor,
};

use super::ast::{alias_names, parse_standard_query};
use super::table_refs::{is_window_tvf, resolve_tvf_source};
use crate::error::DbError;

/// Refuses a stream read in `sql` that would see only one cycle's rows. `streams` holds the
/// catalog's source, stream and view names, lowercased.
pub(crate) fn reject_cycle_local_stream_reads(
    sql: &str,
    streams: &FxHashSet<String>,
) -> Result<(), DbError> {
    let Some(query) = parse_standard_query(sql) else {
        return Ok(());
    };
    let mut reads = StreamReads {
        streams,
        ctes: Vec::new(),
    };
    reads.query(&query, true).map(drop)
}

struct StreamReads<'a> {
    streams: &'a FxHashSet<String>,
    /// CTEs in scope, innermost last, and whether each reads a stream.
    ctes: Vec<(Ident, bool)>,
}

impl StreamReads<'_> {
    /// The first stream `query` reads.
    fn query(&mut self, query: &Query, top_level: bool) -> Result<Option<String>, DbError> {
        let scope = self.ctes.len();
        for cte in query.with.iter().flat_map(|with| &with.cte_tables) {
            let reads_stream = self.query(&cte.query, false)?.is_some();
            self.ctes.push((cte.alias.name.clone(), reads_stream));
        }
        let stream = self.set_expr(&query.body, top_level);
        self.ctes.truncate(scope);
        stream
    }

    fn set_expr(&mut self, body: &SetExpr, top_level: bool) -> Result<Option<String>, DbError> {
        match body {
            SetExpr::Select(select) => self.select(select, top_level),
            SetExpr::Query(query) => self.query(query, top_level),
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                let left = self.set_expr(left, false)?;
                let right = self.set_expr(right, false)?;
                let is_union_all = *op == SetOperator::Union
                    && matches!(
                        set_quantifier,
                        SetQuantifier::All | SetQuantifier::AllByName
                    );
                match (left, right) {
                    (Some(left), Some(right)) if !is_union_all => {
                        Err(DbError::Unsupported(format!(
                            "[{}] {op} of '{left}' and '{right}' compares the rows of two streams \
                             within one cycle; use UNION ALL, or a SEMI or ANTI join with a time \
                             bound",
                            laminar_core::error_codes::SQL_UNSUPPORTED
                        )))
                    }
                    (left, right) => Ok(left.or(right)),
                }
            }
            _ => Ok(None),
        }
    }

    fn select(&mut self, select: &Select, top_level: bool) -> Result<Option<String>, DbError> {
        let mut streams = Vec::new();
        for from in &select.from {
            self.table_with_joins(from, &mut streams)?;
        }
        if let (false, [left, right, ..]) = (top_level, streams.as_slice()) {
            return Err(DbError::Unsupported(format!(
                "[{}] '{left}' and '{right}' are joined inside a subquery, CTE or set operation, \
                 where each cycle would join only its own rows; join them in a named stream with a \
                 time bound or a lookup table, and read that stream",
                laminar_core::error_codes::SQL_UNSUPPORTED
            )));
        }
        let mut subqueries = ExpressionSubqueries {
            reads: self,
            nesting: 0,
        };
        if let ControlFlow::Break(error) = select.visit(&mut subqueries) {
            return Err(error);
        }
        Ok(streams.into_iter().next())
    }

    fn table_with_joins(
        &mut self,
        from: &TableWithJoins,
        streams: &mut Vec<String>,
    ) -> Result<(), DbError> {
        self.relation(&from.relation, streams)?;
        for join in &from.joins {
            self.relation(&join.relation, streams)?;
        }
        Ok(())
    }

    fn relation(&mut self, factor: &TableFactor, streams: &mut Vec<String>) -> Result<(), DbError> {
        match factor {
            TableFactor::Table { name, args, .. } => {
                let function = name.0.last().and_then(|part| part.as_ident());
                if args.is_some() && !function.is_some_and(|ident| is_window_tvf(&ident.value)) {
                    return Ok(());
                }
                let source = resolve_tvf_source(name, args.as_ref());
                if self.reads_stream(&source) {
                    streams.push(source);
                }
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                if let Some(stream) = self.query(subquery, false)? {
                    streams.push(
                        alias
                            .as_ref()
                            .map_or(stream, |alias| alias.name.value.clone()),
                    );
                }
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.table_with_joins(table_with_joins, streams)?,
            TableFactor::Pivot { table, .. }
            | TableFactor::Unpivot { table, .. }
            | TableFactor::MatchRecognize { table, .. } => self.relation(table, streams)?,
            _ => {}
        }
        Ok(())
    }

    fn reads_stream(&self, relation: &str) -> bool {
        let cte = self
            .ctes
            .iter()
            .rev()
            .find(|(alias, _)| alias_names(alias, relation));
        if let Some((_, reads_stream)) = cte {
            return *reads_stream;
        }
        let name = relation.rsplit('.').next().unwrap_or(relation);
        self.streams.contains(&name.to_ascii_lowercase())
    }
}

/// Visits the queries a `SELECT` holds outside its `FROM` subqueries, refusing one that reads a
/// stream.
struct ExpressionSubqueries<'r, 'a> {
    reads: &'r mut StreamReads<'a>,
    nesting: usize,
}

impl Visitor for ExpressionSubqueries<'_, '_> {
    type Break = DbError;

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<DbError> {
        if matches!(factor, TableFactor::Derived { .. }) {
            self.nesting += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<DbError> {
        if matches!(factor, TableFactor::Derived { .. }) {
            self.nesting -= 1;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<DbError> {
        self.nesting += 1;
        if self.nesting > 1 {
            return ControlFlow::Continue(());
        }
        match self.reads.query(query, false) {
            Ok(None) => ControlFlow::Continue(()),
            Ok(Some(stream)) => ControlFlow::Break(DbError::Unsupported(format!(
                "[{}] a subquery expression cannot read stream '{stream}': each cycle would see \
                 only its own rows of it; read a reference table, or join the stream with a time \
                 bound",
                laminar_core::error_codes::SQL_UNSUPPORTED
            ))),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<DbError> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(sql: &str) -> Result<(), String> {
        let streams = FxHashSet::from_iter(["a".to_string(), "b".to_string()]);
        reject_cycle_local_stream_reads(sql, &streams).map_err(|error| error.to_string())
    }

    #[test]
    fn joins_between_streams_below_the_top_level_select_are_refused() {
        for sql in [
            "SELECT k FROM (SELECT a.k FROM a JOIN b ON a.k = b.k) AS j",
            "WITH j AS (SELECT a.k FROM a JOIN b ON a.k = b.k) SELECT k, COUNT(*) FROM j GROUP BY k",
            "SELECT k FROM a UNION ALL SELECT a.k FROM a JOIN b ON a.k = b.k",
            "SELECT k, COUNT(*) FROM (SELECT k FROM a UNION ALL SELECT a.k FROM a, b) GROUP BY k",
            "WITH p AS (SELECT k FROM a) SELECT k FROM (SELECT p.k FROM p JOIN b ON p.k = b.k) AS j",
            "SELECT k FROM (SELECT x.k FROM (a JOIN b ON a.k = b.k) AS x) AS j",
            "SELECT k FROM (SELECT a.k FROM TUMBLE(a, ts, INTERVAL '1' MINUTE) JOIN b ON a.k = b.k)",
            "SELECT k FROM (SELECT x.k FROM public.a AS x JOIN B ON x.k = B.k) AS j",
        ] {
            let error = check(sql).unwrap_err();
            assert!(error.contains("joined inside a subquery"), "{sql}: {error}");
        }
    }

    #[test]
    fn set_operations_that_compare_two_streams_are_refused() {
        for sql in [
            "SELECT k FROM a INTERSECT SELECT k FROM b",
            "SELECT k FROM a EXCEPT SELECT k FROM b",
            "SELECT k FROM a UNION SELECT k FROM b",
            "SELECT k, COUNT(*) FROM (SELECT k FROM a INTERSECT SELECT k FROM b) GROUP BY k",
        ] {
            let error = check(sql).unwrap_err();
            assert!(
                error.contains("compares the rows of two streams"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn subquery_expressions_over_streams_are_refused() {
        for sql in [
            "SELECT k FROM a WHERE k IN (SELECT k FROM b)",
            "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)",
            "SELECT k, (SELECT MAX(v) FROM b) AS top FROM a",
            "WITH p AS (SELECT k FROM b) SELECT k FROM a WHERE k IN (SELECT k FROM p)",
            "SELECT k FROM (SELECT k FROM a WHERE k IN (SELECT k FROM b)) AS j",
        ] {
            let error = check(sql).unwrap_err();
            assert!(error.contains("subquery expression"), "{sql}: {error}");
        }
    }

    #[test]
    fn reads_within_one_cycle_are_accepted() {
        for sql in [
            "SELECT a.k FROM a JOIN b ON a.k = b.k",
            "SELECT k FROM (SELECT a.k FROM a JOIN dim ON a.k = dim.k) AS j",
            "SELECT k FROM (SELECT a.k FROM a JOIN public.dim AS d ON a.k = d.k) AS j",
            "WITH d AS (SELECT k FROM dim) SELECT k FROM (SELECT a.k FROM a JOIN d ON a.k = d.k)",
            "SELECT k FROM a WHERE k IN (SELECT k FROM dim)",
            "SELECT k FROM a WHERE k IN (SELECT 1)",
            "SELECT k FROM a UNION ALL SELECT k FROM b",
            "SELECT k FROM a UNION SELECT k FROM dim",
            "WITH p AS (SELECT k FROM a), q AS (SELECT k FROM p) SELECT k, COUNT(*) FROM q GROUP BY k",
            "SELECT k FROM (SELECT k FROM a) AS p, unnest(make_array(1, 2)) AS u(x)",
            "SELECT k FROM (SELECT a.k FROM a, generate_series(1, 3) AS g) AS j",
            "WITH p AS (SELECT k FROM a) SELECT p.k FROM p JOIN b ON p.k = b.k",
        ] {
            check(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }
}
