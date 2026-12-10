//! SQL parsing utilities: statement splitting, comment removal and config variable substitution.
#![allow(clippy::disallowed_types)] // cold path

use std::borrow::Cow;
use std::ops::Range;

use laminar_sql::parser::LaminarDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer, TokenizerError, Whitespace};

use crate::error::DbError;

/// Tokenize with the streaming parser's dialect, so statements and comments end where the parser
/// ends them: its block comments do not nest.
pub(crate) fn tokenize(sql: &str) -> Result<Vec<TokenWithSpan>, TokenizerError> {
    Tokenizer::new(&LaminarDialect::default(), sql).tokenize_with_location()
}

fn build_line_starts(sql: &str) -> Vec<usize> {
    let mut starts = vec![0usize];
    for (i, b) in sql.bytes().enumerate() {
        if b == b'\n' {
            starts.push(i + 1);
        }
    }
    starts
}

// sqlparser's column counts characters, not bytes — walk with char_indices for multi-byte safety.
fn location_to_byte_offset(sql: &str, line_starts: &[usize], line: u64, column: u64) -> usize {
    let line_idx = usize::try_from(line).unwrap_or(1).saturating_sub(1);
    let line_start = line_starts.get(line_idx).copied().unwrap_or(0);
    let col_chars = usize::try_from(column).unwrap_or(1).saturating_sub(1);
    sql[line_start..]
        .char_indices()
        .nth(col_chars)
        .map_or(sql.len(), |(byte_off, _)| line_start + byte_off)
}

/// Split a SQL string into individual statements on unquoted semicolons.
///
/// Uses the sqlparser tokenizer to handle quoted strings, line comments, and block comments.
/// Empty statements are skipped.
pub fn split_statements(sql: &str) -> Vec<&str> {
    // On tokenizer failure, return the whole string so the parser can emit the real error.
    let Ok(tokens) = tokenize(sql) else {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Vec::new();
        }
        return vec![trimmed];
    };

    let line_starts = build_line_starts(sql);
    let mut statements = Vec::new();
    let mut seg_start: usize = 0;
    let mut has_significant = false;

    for tws in &tokens {
        if tws.token == Token::SemiColon {
            if has_significant {
                let end = location_to_byte_offset(
                    sql,
                    &line_starts,
                    tws.span.start.line,
                    tws.span.start.column,
                );
                let stmt = sql[seg_start..end].trim();
                if !stmt.is_empty() {
                    statements.push(stmt);
                }
            }
            let after_semi =
                location_to_byte_offset(sql, &line_starts, tws.span.end.line, tws.span.end.column);
            seg_start = after_semi;
            has_significant = false;
        } else if !matches!(tws.token, Token::Whitespace(_) | Token::EOF) {
            has_significant = true;
        }
    }

    if has_significant {
        let stmt = sql[seg_start..].trim();
        if !stmt.is_empty() {
            statements.push(stmt);
        }
    }

    statements
}

/// Whether a token is a `--` or `/* */` comment.
pub(crate) fn is_comment(token: &TokenWithSpan) -> bool {
    matches!(
        token.token,
        Token::Whitespace(Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_))
    )
}

/// Remove SQL comments, so that adding, editing or deleting one does not change a definition's
/// stored text. A comment alone on its lines goes with those lines; any other comment goes with
/// the spaces before it, leaving one space where it separated two tokens. SQL without comments,
/// or that does not tokenize, is returned unchanged.
pub(crate) fn strip_comments(sql: &str) -> Cow<'_, str> {
    if !sql.contains("--") && !sql.contains("/*") {
        return Cow::Borrowed(sql);
    }
    let Ok(tokens) = tokenize(sql) else {
        return Cow::Borrowed(sql);
    };
    let line_starts = build_line_starts(sql);
    let byte = |at: Location| location_to_byte_offset(sql, &line_starts, at.line, at.column);
    let comments: Vec<Range<usize>> = tokens
        .iter()
        .filter(|token| is_comment(token))
        .map(|token| {
            let (start, end) = (byte(token.span.start), byte(token.span.end));
            // A line comment's token holds its newline, which stays as the line's end.
            start..end - usize::from(sql[start..end].ends_with('\n'))
        })
        .collect();
    if comments.is_empty() {
        return Cow::Borrowed(sql);
    }
    let is_blank = |text: &str| text.chars().all(|ch| matches!(ch, ' ' | '\t' | '\r'));
    let mut stripped = String::with_capacity(sql.len());
    let mut copied = 0;
    for comment in comments {
        stripped.push_str(&sql[copied..comment.start]);
        let line_start = stripped.rfind('\n').map_or(0, |newline| newline + 1);
        let rest_of_line = sql[comment.end..].split('\n').next().unwrap_or_default();
        if is_blank(&stripped[line_start..]) && is_blank(rest_of_line) {
            stripped.truncate(line_start);
            copied = (comment.end + rest_of_line.len() + 1).min(sql.len());
            continue;
        }
        stripped.truncate(stripped.trim_end_matches([' ', '\t']).len());
        copied = comment.end;
        let separates_tokens = stripped.ends_with(|ch: char| !ch.is_whitespace())
            && sql[copied..].starts_with(|ch: char| !ch.is_whitespace());
        if separates_tokens {
            stripped.push(' ');
        }
    }
    stripped.push_str(&sql[copied..]);
    Cow::Owned(stripped)
}

/// Substitute `${VAR}` / `${VAR:-default}` placeholders via `lookup`; an unset
/// name with no default is an error. (`$1`/`$$` don't match `${`.)
///
/// # Errors
///
/// Returns `DbError::InvalidOperation` for an unresolved `${VAR}`.
pub fn substitute_vars(
    sql: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<String, DbError> {
    if !sql.contains("${") {
        return Ok(sql.to_string());
    }

    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && bytes.get(i + 1) == Some(&b'{') {
            let start = i;
            i += 2;
            let inner_start = i;
            while i < bytes.len() && bytes[i] != b'}' {
                i += 1;
            }
            if i == bytes.len() {
                out.push_str(&sql[start..]); // unterminated — leave verbatim
                break;
            }
            let (name, default) = sql[inner_start..i]
                .split_once(":-")
                .map_or((&sql[inner_start..i], None), |(n, d)| (n, Some(d)));
            i += 1; // consume '}'
            let value = lookup(name)
                .or_else(|| default.map(str::to_string))
                .ok_or_else(|| {
                    DbError::InvalidOperation(format!("Unresolved variable: ${{{name}}}"))
                })?;
            out.push_str(&value);
        } else {
            let ch = sql[i..].chars().next().expect("char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Ok(out)
}

/// Extract a string representation from a SQL expression.
///
/// Handles literals, quoted strings, numbers, booleans, NULL, and unary minus.
pub fn expr_to_string(expr: Option<&sqlparser::ast::Expr>) -> Option<String> {
    use sqlparser::ast::{Expr, UnaryOperator, Value};

    let expr = expr?;
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Some(s.clone()),
            Value::Number(n, _) => Some(n.clone()),
            Value::Boolean(b) => Some(b.to_string()),
            Value::Null => None,
            other => Some(format!("{other}")),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => expr_to_string(Some(expr)).map(|s| format!("-{s}")),
        _ => None,
    }
}

/// Extract an `i64` from a SQL number literal or negated literal.
pub fn expr_to_i64(expr: Option<&sqlparser::ast::Expr>) -> Option<i64> {
    use sqlparser::ast::{Expr, UnaryOperator, Value};

    let expr = expr?;
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => expr_to_i64(Some(expr)).map(|v| -v),
        _ => None,
    }
}

/// Extract an `f64` from a SQL number literal or negated literal.
pub fn expr_to_f64(expr: Option<&sqlparser::ast::Expr>) -> Option<f64> {
    use sqlparser::ast::{Expr, UnaryOperator, Value};

    let expr = expr?;
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => expr_to_f64(Some(expr)).map(|v| -v),
        _ => None,
    }
}

/// Extract a `bool` from a SQL boolean literal.
pub fn expr_to_bool(expr: Option<&sqlparser::ast::Expr>) -> Option<bool> {
    use sqlparser::ast::{Expr, Value};

    let expr = expr?;
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::Boolean(b) => Some(*b),
            _ => None,
        },
        _ => None,
    }
}

/// Narrow `i64` SQL literals to a smaller signed Arrow type, erroring on overflow.
fn narrow_i64_col<N: TryFrom<i64>>(
    values: &[Vec<sqlparser::ast::Expr>],
    col_idx: usize,
    field: &arrow::datatypes::Field,
    sql_ty: &str,
) -> Result<Vec<Option<N>>, DbError> {
    values
        .iter()
        .map(|row| {
            expr_to_i64(row.get(col_idx))
                .map(|v| {
                    N::try_from(v).map_err(|_| {
                        DbError::InsertError(format!(
                            "literal {v} out of range for {sql_ty} column '{}'",
                            field.name()
                        ))
                    })
                })
                .transpose()
        })
        .collect()
}

fn is_null_literal(expr: &sqlparser::ast::Expr) -> bool {
    matches!(
        expr,
        sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::Null,
            ..
        })
    )
}

fn validate_insert_literal(
    expr: &sqlparser::ast::Expr,
    field: &arrow::datatypes::Field,
) -> Result<(), DbError> {
    use arrow::datatypes::{DataType, TimeUnit};

    if is_null_literal(expr) {
        return if field.is_nullable() {
            Ok(())
        } else {
            Err(DbError::InsertError(format!(
                "column '{}' does not accept NULL",
                field.name()
            )))
        };
    }

    let valid = match field.data_type() {
        DataType::Boolean => expr_to_bool(Some(expr)).is_some(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            expr_to_i64(Some(expr)).is_some()
        }
        DataType::Float32 | DataType::Float64 => {
            expr_to_f64(Some(expr)).is_some_and(f64::is_finite)
        }
        DataType::Utf8 => expr_to_string(Some(expr)).is_some(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => expr_to_i64(Some(expr)).is_some(),
        unsupported => {
            return Err(DbError::InsertError(format!(
                "INSERT VALUES does not support {unsupported} column '{}'",
                field.name()
            )));
        }
    };
    if valid {
        Ok(())
    } else {
        Err(DbError::InsertError(format!(
            "literal {expr} is invalid for {} column '{}'",
            field.data_type(),
            field.name()
        )))
    }
}

/// Convert SQL `VALUES (...)` rows into an Arrow `RecordBatch`.
///
/// Columns are matched positionally against `schema`.
///
/// # Errors
///
/// Returns `DbError::InsertError` if the batch cannot be constructed.
#[allow(clippy::cast_possible_truncation)] // SQL float literals widened to Arrow f32
pub fn sql_values_to_record_batch(
    schema: &arrow::datatypes::SchemaRef,
    values: &[Vec<sqlparser::ast::Expr>],
) -> Result<arrow::array::RecordBatch, DbError> {
    use arrow::array::{
        Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        Int8Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType, TimeUnit};

    for (row_index, row) in values.iter().enumerate() {
        if row.len() != schema.fields().len() {
            return Err(DbError::InsertError(format!(
                "VALUES row {} has {} expressions but the target schema has {} columns",
                row_index + 1,
                row.len(),
                schema.fields().len()
            )));
        }
        for (expr, field) in row.iter().zip(schema.fields()) {
            validate_insert_literal(expr, field)?;
        }
    }

    let mut columns: Vec<std::sync::Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        match field.data_type() {
            DataType::Boolean => {
                let arr: BooleanArray = values
                    .iter()
                    .map(|row| expr_to_bool(row.get(col_idx)))
                    .collect();
                columns.push(std::sync::Arc::new(arr));
            }
            DataType::Int8 => {
                columns.push(std::sync::Arc::new(Int8Array::from(narrow_i64_col::<i8>(
                    values, col_idx, field, "INT8",
                )?)));
            }
            DataType::Int16 => {
                columns.push(std::sync::Arc::new(Int16Array::from(
                    narrow_i64_col::<i16>(values, col_idx, field, "INT16")?,
                )));
            }
            DataType::Int32 => {
                columns.push(std::sync::Arc::new(Int32Array::from(
                    narrow_i64_col::<i32>(values, col_idx, field, "INT32")?,
                )));
            }
            DataType::Int64 => {
                let arr: Int64Array = values
                    .iter()
                    .map(|row| expr_to_i64(row.get(col_idx)))
                    .collect();
                columns.push(std::sync::Arc::new(arr));
            }
            DataType::Float32 => {
                let vals = values
                    .iter()
                    .map(|row| {
                        expr_to_f64(row.get(col_idx))
                            .map(|value| {
                                let narrowed = value as f32;
                                if narrowed.is_finite() {
                                    Ok(narrowed)
                                } else {
                                    Err(DbError::InsertError(format!(
                                        "literal {value} out of range for FLOAT column '{}'",
                                        field.name()
                                    )))
                                }
                            })
                            .transpose()
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let arr = Float32Array::from(vals);
                columns.push(std::sync::Arc::new(arr));
            }
            DataType::Float64 => {
                let arr: Float64Array = values
                    .iter()
                    .map(|row| expr_to_f64(row.get(col_idx)))
                    .collect();
                columns.push(std::sync::Arc::new(arr));
            }
            DataType::Utf8 => {
                let strs: Vec<Option<String>> = values
                    .iter()
                    .map(|row| expr_to_string(row.get(col_idx)))
                    .collect();
                let arr: StringArray = strs.iter().map(|s| s.as_deref()).collect();
                columns.push(std::sync::Arc::new(arr));
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let arr = TimestampMicrosecondArray::from(
                    values
                        .iter()
                        .map(|row| expr_to_i64(row.get(col_idx)))
                        .collect::<Vec<_>>(),
                );
                columns.push(std::sync::Arc::new(arr));
            }
            unsupported => unreachable!("validated unsupported INSERT type {unsupported}"),
        }
    }

    let batch = RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| DbError::InsertError(format!("Failed to create RecordBatch: {e}")))?;
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && column.null_count() != 0 {
            return Err(DbError::InsertError(format!(
                "column '{}' does not accept NULL",
                field.name()
            )));
        }
    }
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_statement() {
        let stmts = split_statements("SELECT 1");
        assert_eq!(stmts, vec!["SELECT 1"]);
    }

    #[test]
    fn test_multiple_statements() {
        let stmts = split_statements(
            "CREATE SOURCE a (id INT); CREATE SOURCE b (id INT); CREATE SINK c FROM a",
        );
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0], "CREATE SOURCE a (id INT)");
        assert_eq!(stmts[1], "CREATE SOURCE b (id INT)");
        assert_eq!(stmts[2], "CREATE SINK c FROM a");
    }

    #[test]
    fn test_semicolons_in_strings() {
        let stmts = split_statements("SELECT 'hello; world'; SELECT 1");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0], "SELECT 'hello; world'");
        assert_eq!(stmts[1], "SELECT 1");
    }

    #[test]
    fn test_trailing_semicolon() {
        let stmts = split_statements("SELECT 1;");
        assert_eq!(stmts, vec!["SELECT 1"]);
    }

    #[test]
    fn test_empty_statements() {
        let stmts = split_statements("SELECT 1; ; ; SELECT 2");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0], "SELECT 1");
        assert_eq!(stmts[1], "SELECT 2");
    }

    #[test]
    fn test_comments_between_statements() {
        let stmts = split_statements("SELECT 1;\n-- this is a comment\nSELECT 2");
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn stripped_statements_are_the_ones_written_without_comments() {
        for (commented, plain) in [
            (
                "-- order book\nCREATE SOURCE s (a INT)",
                "CREATE SOURCE s (a INT)",
            ),
            ("/* header */ SELECT 1", "SELECT 1"),
            ("SELECT a,\n  -- why\n  b FROM t", "SELECT a,\n  b FROM t"),
            ("SELECT a, -- why\n  b FROM t", "SELECT a,\n  b FROM t"),
            (
                "SELECT a,\n/* one\n   two */\nb FROM t",
                "SELECT a,\nb FROM t",
            ),
            ("SELECT a /* x */ FROM t", "SELECT a FROM t"),
            ("SELECT a/* x */FROM t", "SELECT a FROM t"),
            ("SELECT a /* x */ /* y */\nFROM t", "SELECT a\nFROM t"),
            (
                "SELECT a,\r\n  -- why\r\n  b FROM t",
                "SELECT a,\r\n  b FROM t",
            ),
            ("SELECT 1 -- end", "SELECT 1"),
            ("SELECT a /* /* */, b -- */\nFROM t", "SELECT a , b\nFROM t"),
        ] {
            assert_eq!(
                split_statements(&strip_comments(commented)),
                [plain],
                "{commented:?}"
            );
        }
    }

    #[test]
    fn stripping_comments_leaves_sql_without_them_untouched() {
        for sql in [
            "SELECT '-- not a comment', '/* nor this */' FROM t",
            "CREATE SOURCE s (a INT)\n  WITH ('k' = 'v')",
            "SELECT \"a--b\" FROM t",
            "SELECT $$a -- b /* c */$$",
        ] {
            assert!(
                matches!(strip_comments(sql), Cow::Borrowed(text) if text == sql),
                "{sql:?}"
            );
        }
    }

    #[test]
    fn block_comments_do_not_nest_when_splitting() {
        assert_eq!(
            split_statements("SELECT 1 /* /* */; SELECT 2 -- */"),
            ["SELECT 1 /* /* */", "SELECT 2 -- */"]
        );
    }

    #[test]
    fn test_comment_only_segment() {
        let stmts = split_statements("-- just a comment");
        assert!(stmts.is_empty());
    }

    #[test]
    fn test_double_quoted_identifiers() {
        let stmts = split_statements(r#"SELECT "col;name" FROM t; SELECT 2"#);
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn test_block_comment_with_semicolon() {
        // The old hand-rolled splitter couldn't handle /* ; */ — this is
        // the primary motivation for switching to the tokenizer.
        let stmts = split_statements("SELECT /* ; */ 1; SELECT 2");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0], "SELECT /* ; */ 1");
        assert_eq!(stmts[1], "SELECT 2");
    }

    #[test]
    fn test_block_comment_only_segment() {
        let stmts = split_statements("/* just a block comment */");
        assert!(stmts.is_empty());
    }

    #[test]
    fn int8_literal_out_of_range_is_an_error_not_a_silent_wrap() {
        use arrow::datatypes::{DataType, Field, Schema};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let lit = |s: &str| {
            Parser::new(&GenericDialect {})
                .try_with_sql(s)
                .unwrap()
                .parse_expr()
                .unwrap()
        };
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new("v", DataType::Int8, true)]));

        // In range → Ok.
        assert!(sql_values_to_record_batch(&schema, &[vec![lit("42")]]).is_ok());

        // Out of i8 range → hard error (previously silently wrapped to 159i8).
        let err = sql_values_to_record_batch(&schema, &[vec![lit("99999")]]).unwrap_err();
        assert!(matches!(err, DbError::InsertError(_)));
    }

    #[test]
    fn insert_values_require_exact_arity_and_valid_literals() {
        use arrow::datatypes::{DataType, Field, Schema};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let lit = |sql: &str| {
            Parser::new(&GenericDialect {})
                .try_with_sql(sql)
                .unwrap()
                .parse_expr()
                .unwrap()
        };
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("label", DataType::Utf8, true),
        ]));

        for row in [vec![lit("1")], vec![lit("1"), lit("'ok'"), lit("2")]] {
            let error = sql_values_to_record_batch(&schema, &[row]).unwrap_err();
            assert!(matches!(error, DbError::InsertError(_)));
        }

        for row in [
            vec![lit("NULL"), lit("'ok'")],
            vec![lit("'not-an-integer'"), lit("'ok'")],
            vec![lit("1 + 1"), lit("'ok'")],
        ] {
            let error = sql_values_to_record_batch(&schema, &[row]).unwrap_err();
            assert!(matches!(error, DbError::InsertError(_)));
        }

        let batch = sql_values_to_record_batch(&schema, &[vec![lit("1"), lit("NULL")]]).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(1).null_count(), 1);
    }

    #[test]
    fn float32_overflow_is_rejected() {
        use arrow::datatypes::{DataType, Field, Schema};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let value = Parser::new(&GenericDialect {})
            .try_with_sql("3.5e38")
            .unwrap()
            .parse_expr()
            .unwrap();
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float32,
            false,
        )]));
        let error = sql_values_to_record_batch(&schema, &[vec![value]]).unwrap_err();
        assert!(matches!(error, DbError::InsertError(_)));
    }

    #[test]
    fn insert_microsecond_timestamp_uses_signed_epoch_literal() {
        use arrow::array::{Array, TimestampMicrosecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let lit = |sql: &str| {
            Parser::new(&GenericDialect {})
                .try_with_sql(sql)
                .unwrap()
                .parse_expr()
                .unwrap()
        };
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )]));
        let batch = sql_values_to_record_batch(
            &schema,
            &[vec![lit("100000")], vec![lit("-1")], vec![lit("NULL")]],
        )
        .unwrap();
        let times = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(times.value(0), 100_000);
        assert_eq!(times.value(1), -1);
        assert!(times.is_null(2));
        assert!(sql_values_to_record_batch(&schema, &[vec![lit("'100000'")]]).is_err());
    }

    #[test]
    fn substitute_resolves_named_and_default() {
        let out = substitute_vars(
            "brokers='${KAFKA_BROKERS}' group='${GROUP:-default-grp}'",
            |n| (n == "KAFKA_BROKERS").then(|| "localhost:9092".to_string()),
        )
        .unwrap();
        assert_eq!(out, "brokers='localhost:9092' group='default-grp'");
    }

    #[test]
    fn substitute_unresolved_without_default_is_error() {
        let err = substitute_vars("${MISSING}", |_| None).unwrap_err();
        assert!(err.to_string().contains("Unresolved variable"));
    }

    #[test]
    fn substitute_ignores_non_placeholder_dollars() {
        // `$1` params and `$$` quoting must pass through untouched.
        let sql = "SELECT * FROM t WHERE id = $1 AND tag = $$x$$";
        assert_eq!(substitute_vars(sql, |_| None).unwrap(), sql);
    }
}
