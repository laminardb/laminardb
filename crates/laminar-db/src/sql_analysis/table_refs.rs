//! Source-table discovery: table-reference extraction and single-source certification.
//!
//! Traversal resolves window TVFs (`FROM TUMBLE(t, ts, …)`) to their inner source and
//! skips CTE names, so discovered names are the physical relations a pipeline must bind.

use std::ops::ControlFlow;

use datafusion::sql::planner::object_name_to_table_reference;
use datafusion_common::TableReference;
use laminar_sql::datafusion::{DEFAULT_CATALOG, DEFAULT_SCHEMA};
use rustc_hash::FxHashSet;
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, Ident, ObjectName, ObjectNamePart, SetExpr, Statement,
    TableFactor, TableFunctionArgs, Visit, Visitor,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::ast::{is_inline_unnest_factor, parse_standard_query};
use super::hazards::QueryHazardVisitor;

/// Returns the deduplicated set of table names from FROM/JOIN clauses.
///
/// For self-join detection use [`single_source_table`] (which counts occurrences).
pub(crate) fn extract_table_references(sql: &str) -> FxHashSet<String> {
    let mut tables = FxHashSet::default();
    let dialect = GenericDialect {};
    if let Ok(statements) = Parser::parse_sql(&dialect, sql) {
        for stmt in &statements {
            if let Statement::Query(query) = stmt {
                let _ = query.visit(&mut TableReferenceVisitor::new(&mut tables));
            }
        }
    }
    tables
}

struct TableReferenceVisitor<'a> {
    tables: &'a mut FxHashSet<String>,
    cte_scopes: Vec<CteScope>,
}

#[derive(Default)]
struct CteScope {
    aliases: Vec<String>,
    /// How many of `aliases` are in scope: all of a `WITH RECURSIVE`, otherwise those already
    /// defined.
    visible: usize,
}

impl<'a> TableReferenceVisitor<'a> {
    fn new(tables: &'a mut FxHashSet<String>) -> Self {
        Self {
            tables,
            cte_scopes: Vec::new(),
        }
    }

    fn is_cte(&self, reference: &str) -> bool {
        self.cte_scopes
            .iter()
            .flat_map(|scope| &scope.aliases[..scope.visible])
            .any(|alias| alias == reference)
    }
}

impl Visitor for TableReferenceVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        let scope = query.with.as_ref().map_or_else(CteScope::default, |with| {
            let aliases: Vec<String> = with
                .cte_tables
                .iter()
                .map(|cte| cte.alias.name.value.clone())
                .collect();
            let visible = if with.recursive { aliases.len() } else { 0 };
            CteScope { aliases, visible }
        });
        self.cte_scopes.push(scope);
        ControlFlow::Continue(())
    }

    // The `WITH` definitions are a query's first child queries, so each one that ends brings the
    // next alias into scope.
    fn post_visit_query(&mut self, _query: &sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.cte_scopes.pop();
        if let Some(parent) = self.cte_scopes.last_mut() {
            parent.visible = (parent.visible + 1).min(parent.aliases.len());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        match factor {
            TableFactor::Table { .. } if is_inline_unnest_factor(factor) => {}
            TableFactor::Table { name, args, .. } => match relation_ref(name, args.as_ref()) {
                RelationRef::Unqualified(table) if self.is_cte(&table) => {}
                relation => {
                    self.tables.insert(relation.name());
                }
            },
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Returns the single source table name only if there is exactly one FROM/JOIN occurrence.
///
/// A self-join (`events e1 JOIN events e2`) returns `None` even though the base name repeats.
pub(crate) fn single_source_table(sql: &str) -> Option<String> {
    let query = parse_standard_query(sql)?;
    let mut visitor = QueryHazardVisitor::new(None);
    let _ = query.visit(&mut visitor);
    if visitor.hazards.unnest || visitor.hazards.nested_query {
        return None;
    }
    let mut tables = Vec::new();
    collect_tables_counting(query.body.as_ref(), &mut tables);
    if tables.len() == 1 {
        tables.into_iter().next()
    } else {
        None
    }
}

fn collect_tables_counting(set_expr: &SetExpr, tables: &mut Vec<String>) {
    match set_expr {
        SetExpr::Select(select) => {
            for table_with_joins in &select.from {
                collect_factor_counting(&table_with_joins.relation, tables);
                for join in &table_with_joins.joins {
                    collect_factor_counting(&join.relation, tables);
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_tables_counting(left.as_ref(), tables);
            collect_tables_counting(right.as_ref(), tables);
        }
        SetExpr::Query(query) => {
            collect_tables_counting(query.body.as_ref(), tables);
        }
        _ => {}
    }
}

fn collect_factor_counting(factor: &TableFactor, tables: &mut Vec<String>) {
    match factor {
        TableFactor::Table { name, args, .. } => {
            tables.push(relation_ref(name, args.as_ref()).name());
        }
        TableFactor::Derived { subquery, .. } => {
            collect_tables_counting(subquery.body.as_ref(), tables);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_factor_counting(&table_with_joins.relation, tables);
            for join in &table_with_joins.joins {
                collect_factor_counting(&join.relation, tables);
            }
        }
        // Lateral UNNEST, TVFs, etc. block the single-source path.
        _ => tables.push("\u{0}non_table_factor".to_string()),
    }
}

/// The relation a `FROM` table factor reads, as the session resolves its name.
pub(super) enum RelationRef {
    /// An unqualified name: a CTE in scope, otherwise the catalog object of that name.
    Unqualified(String),
    /// A name qualified by the default schema: the catalog object of its table part.
    Catalog(String),
    /// A name in another schema, or a table function other than a window over a named input, as
    /// written.
    Other(String),
}

impl RelationRef {
    /// The name source discovery records.
    pub(super) fn name(self) -> String {
        match self {
            Self::Unqualified(name) | Self::Catalog(name) | Self::Other(name) => name,
        }
    }
}

/// Resolves a table factor's name as the session does; sqlparser parses
/// `FROM TUMBLE(events, ts, ...)` as a table named `TUMBLE` whose first argument is the relation
/// it reads.
pub(super) fn relation_ref(name: &ObjectName, args: Option<&TableFunctionArgs>) -> RelationRef {
    let relation = match args {
        None => Some(name.clone()),
        Some(args)
            if name
                .0
                .last()
                .and_then(ObjectNamePart::as_ident)
                .is_some_and(|function| is_window_tvf(&function.value)) =>
        {
            window_tvf_input(&args.args).map(|parts| ObjectName::from(parts.to_vec()))
        }
        Some(_) => None,
    };
    let Some(reference) =
        relation.and_then(|relation| object_name_to_table_reference(relation, false).ok())
    else {
        return RelationRef::Other(match name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] => ident.value.clone(),
            _ => name.to_string(),
        });
    };
    match (&reference, catalog_object_name(&reference)) {
        (TableReference::Bare { table }, _) => RelationRef::Unqualified(table.to_string()),
        (_, Some(table)) => RelationRef::Catalog(table.to_owned()),
        (_, None) => RelationRef::Other(reference.to_string()),
    }
}

/// The catalog object a table reference names: its table part when it resolves to the default
/// schema, which holds every catalog object.
pub(super) fn catalog_object_name(reference: &TableReference) -> Option<&str> {
    let in_default_schema = reference
        .catalog()
        .is_none_or(|catalog| catalog == DEFAULT_CATALOG)
        && reference
            .schema()
            .is_none_or(|schema| schema == DEFAULT_SCHEMA);
    in_default_schema.then(|| reference.table())
}

fn is_window_tvf(name: &str) -> bool {
    name.eq_ignore_ascii_case("TUMBLE")
        || name.eq_ignore_ascii_case("HOP")
        || name.eq_ignore_ascii_case("SESSION")
        || name.eq_ignore_ascii_case("SLIDE")
}

/// The name parts of a window function's input, its first argument.
fn window_tvf_input(args: &[FunctionArg]) -> Option<&[Ident]> {
    match args.first()? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) => {
            Some(std::slice::from_ref(id))
        }
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::CompoundIdentifier(parts))) => Some(parts),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::is_window_tvf;

    #[test]
    fn is_window_tvf_case_insensitive() {
        assert!(is_window_tvf("TUMBLE"));
        assert!(is_window_tvf("tumble"));
        assert!(is_window_tvf("Hop"));
        assert!(is_window_tvf("SESSION"));
        assert!(!is_window_tvf("my_func"));
    }
}
