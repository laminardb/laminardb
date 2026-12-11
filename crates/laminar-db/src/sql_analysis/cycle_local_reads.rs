//! Stream reads no operator keeps state for: a join between streams below a statement's top-level
//! `SELECT` (in a subquery, a CTE or a set operation branch), a subquery expression that reads a
//! stream, and an `INTERSECT`, `EXCEPT` or `UNION` without `ALL` between streams. Such a read runs
//! inside one cycle's plan, so it sees only that cycle's rows.

use std::ops::ControlFlow;

use rustc_hash::FxHashSet;
use sqlparser::ast::{
    ObjectName, Query, Select, SetExpr, SetOperator, SetQuantifier, TableFactor, TableFunctionArgs,
    TableWithJoins, Visit, Visitor,
};

use super::ast::parse_standard_query;
use super::table_refs::{relation_ref, RelationRef};
use crate::error::DbError;

/// Refuses a stream read in `sql` that would see only one cycle's rows. `streams` holds the
/// catalog's source, stream and view names.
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
    ctes: Vec<(String, bool)>,
}

impl StreamReads<'_> {
    /// The first stream `query` reads.
    fn query(&mut self, query: &Query, top_level: bool) -> Result<Option<String>, DbError> {
        let scope = self.ctes.len();
        let recursive = query.with.as_ref().is_some_and(|with| with.recursive);
        for cte in query.with.iter().flat_map(|with| &with.cte_tables) {
            let name = &cte.alias.name.value;
            let reads_stream = if recursive {
                self.recursive_cte_reads_stream(name, &cte.query)?
            } else {
                self.query(&cte.query, false)?.is_some()
            };
            self.ctes.push((name.clone(), reads_stream));
        }
        let stream = self.set_expr(&query.body, top_level)?;
        self.refuse_stream_subqueries(&query.order_by)?;
        self.refuse_stream_subqueries(&query.limit_clause)?;
        self.refuse_stream_subqueries(&query.fetch)?;
        self.ctes.truncate(scope);
        Ok(stream)
    }

    /// A recursive CTE's references to itself read what its body reads, so a body that reads a
    /// stream is checked again with them as stream reads.
    fn recursive_cte_reads_stream(&mut self, name: &str, body: &Query) -> Result<bool, DbError> {
        for self_reference_reads_stream in [false, true] {
            self.ctes
                .push((name.to_owned(), self_reference_reads_stream));
            let reads_stream = self.query(body, false)?.is_some();
            self.ctes.pop();
            if !reads_stream {
                return Ok(false);
            }
        }
        Ok(true)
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
        self.refuse_stream_subqueries(select)?;
        Ok(streams.into_iter().next())
    }

    fn refuse_stream_subqueries(&mut self, node: &impl Visit) -> Result<(), DbError> {
        let mut subqueries = ExpressionSubqueries {
            reads: self,
            nesting: 0,
        };
        match node.visit(&mut subqueries) {
            ControlFlow::Break(error) => Err(error),
            ControlFlow::Continue(()) => Ok(()),
        }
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
                if let Some(stream) = self.stream_read_by(name, args.as_ref()) {
                    streams.push(stream);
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

    /// The stream a named relation reads: a stream, a CTE that reads one, or a window function's
    /// input. Names match exactly, as the session does not normalize identifiers.
    fn stream_read_by(
        &self,
        name: &ObjectName,
        args: Option<&TableFunctionArgs>,
    ) -> Option<String> {
        let (relation, reads_stream) = match relation_ref(name, args) {
            RelationRef::Unqualified(table) => {
                let reads_stream = self.reads_stream(&table);
                (table, reads_stream)
            }
            RelationRef::Catalog(table) => {
                let reads_stream = self.streams.contains(&table);
                (table, reads_stream)
            }
            RelationRef::Other(_) => return None,
        };
        reads_stream.then_some(relation)
    }

    fn reads_stream(&self, relation: &str) -> bool {
        match self.ctes.iter().rev().find(|(alias, _)| alias == relation) {
            Some((_, reads_stream)) => *reads_stream,
            None => self.streams.contains(relation),
        }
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
            "SELECT k FROM (SELECT x.k FROM public.a AS x JOIN b ON x.k = b.k) AS j",
            "SELECT k FROM (SELECT b.k FROM TUMBLE(public.a, ts, INTERVAL '1' MINUTE) JOIN b ON true)",
            "WITH a AS (SELECT k FROM dim) SELECT k FROM (SELECT x.k FROM public.a x JOIN b ON true)",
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
            "SELECT k FROM a ORDER BY (SELECT MAX(v) FROM b WHERE b.k = a.k) LIMIT 1",
            "SELECT k FROM a LIMIT (SELECT COUNT(*) FROM b)",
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
            "SELECT k FROM (SELECT x.k FROM laminar.a AS x JOIN b ON x.k = b.k) AS j",
        ] {
            check(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    #[test]
    fn recursive_ctes_are_checked_with_their_self_references_as_stream_reads() {
        for (sql, refusal) in [
            (
                "WITH RECURSIVE r AS (SELECT k FROM a UNION SELECT k + 1 FROM r WHERE k < 3) \
                 SELECT k FROM r",
                "compares the rows of two streams",
            ),
            (
                "WITH RECURSIVE r AS (SELECT k FROM dim UNION ALL \
                 SELECT b.k FROM b JOIN r ON b.k = r.k + 1) SELECT k FROM r",
                "joined inside a subquery",
            ),
        ] {
            let error = check(sql).unwrap_err();
            assert!(error.contains(refusal), "{sql}: {error}");
        }
        for sql in [
            "WITH RECURSIVE p AS (SELECT k FROM a) SELECT k FROM p",
            "WITH RECURSIVE r AS (SELECT k FROM a UNION ALL SELECT k + 1 FROM r WHERE k < 3) \
             SELECT k FROM r",
            "WITH RECURSIVE r AS (SELECT k FROM dim UNION ALL SELECT k + 1 FROM r WHERE k < 3) \
             SELECT a.k FROM a JOIN r ON a.k = r.k",
        ] {
            check(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    #[test]
    fn stream_and_cte_names_match_exactly() {
        let streams = FxHashSet::from_iter(["Foo".to_string(), "a.b".to_string()]);
        let analyze = |sql: &str| reject_cycle_local_stream_reads(sql, &streams);
        for sql in [
            "SELECT id FROM Foo WHERE id IN (SELECT id FROM Foo)",
            "SELECT id FROM \"a.b\" WHERE id IN (SELECT id FROM \"a.b\")",
            "WITH Foo AS (SELECT id FROM Foo), foo AS (SELECT id FROM dim) \
             SELECT id FROM dim WHERE id IN (SELECT id FROM Foo)",
        ] {
            assert!(analyze(sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT id FROM Foo WHERE id IN (SELECT id FROM foo)",
            "SELECT id FROM Foo WHERE id IN (SELECT id FROM b)",
            "WITH Foo AS (SELECT id FROM dim) SELECT id FROM dim WHERE id IN (SELECT id FROM Foo)",
        ] {
            analyze(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }
}
