//! Custom SQL dialect for LaminarDB streaming extensions.

use sqlparser::dialect::{Dialect, GenericDialect};

/// SQL dialect for LaminarDB streaming SQL.
///
/// Takes its identifier rules from [`GenericDialect`] and otherwise sqlparser's defaults, so
/// unlike `GenericDialect` its block comments do not nest and it has no `E''`, `U&''` or `q''`
/// strings. It adds:
/// - `FILTER` clauses during aggregation
/// - backtick-delimited identifiers
/// - table versioning
#[derive(Debug, Default)]
pub struct LaminarDialect {
    generic: GenericDialect,
}

impl Dialect for LaminarDialect {
    fn is_identifier_start(&self, ch: char) -> bool {
        self.generic.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.generic.is_identifier_part(ch)
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.generic.is_delimited_identifier_start(ch) || ch == '`'
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_table_versioning(&self) -> bool {
        true
    }
}
