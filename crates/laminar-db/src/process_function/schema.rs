use std::sync::Arc;

use arrow_array::types::{validate_decimal_precision_and_scale, Decimal128Type};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::error::DbError;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CanonicalField {
    name: String,
    nullable: bool,
    data_type: CanonicalType,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CanonicalType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Binary,
    Decimal128 { precision: u8, scale: i8 },
    TimestampMicrosecondUtc,
}

pub(crate) fn schema_from_canonical_fields(
    fields: Vec<CanonicalField>,
) -> Result<SchemaRef, DbError> {
    let fields = fields
        .into_iter()
        .map(|field| {
            let data_type = match field.data_type {
                CanonicalType::Boolean => DataType::Boolean,
                CanonicalType::Int8 => DataType::Int8,
                CanonicalType::Int16 => DataType::Int16,
                CanonicalType::Int32 => DataType::Int32,
                CanonicalType::Int64 => DataType::Int64,
                CanonicalType::Float32 => DataType::Float32,
                CanonicalType::Float64 => DataType::Float64,
                CanonicalType::Utf8 => DataType::Utf8,
                CanonicalType::Binary => DataType::Binary,
                CanonicalType::Decimal128 { precision, scale } => {
                    DataType::Decimal128(precision, scale)
                }
                CanonicalType::TimestampMicrosecondUtc => {
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                }
            };
            Field::new(field.name, data_type, field.nullable)
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    canonical_fields(&schema)?;
    Ok(schema)
}

/// Whether two schemas have columns of the same names and types in the same order, whatever they say
/// about nulls.
pub(super) fn has_same_columns(left: &Schema, right: &Schema) -> bool {
    left.fields().len() == right.fields().len()
        && left
            .fields()
            .iter()
            .zip(right.fields())
            .all(|(left, right)| {
                left.name() == right.name() && left.data_type() == right.data_type()
            })
}

/// The most that one null of each column takes in an Arrow batch: its value or text offset, and its
/// validity.
pub(crate) fn null_row_bytes(schema: &Schema) -> usize {
    let null_bytes = |field: &Arc<Field>| {
        let value = field.data_type().primitive_width();
        value.unwrap_or(std::mem::size_of::<i32>()) + 1
    };
    schema.fields().iter().map(null_bytes).sum()
}

/// Canonical schema fields for the initial process protocol. Field order, names, nullability,
/// decimal parameters and timestamp precision are binding; arbitrary Arrow metadata is rejected.
pub(crate) fn canonical_fields(schema: &Schema) -> Result<Vec<CanonicalField>, DbError> {
    if !schema.metadata().is_empty() || schema.fields().len() > 256 {
        return Err(DbError::Unsupported(
            "process schemas cannot contain metadata or more than 256 fields".into(),
        ));
    }
    let mut names = std::collections::BTreeSet::new();
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if field.name().is_empty() || !field.metadata().is_empty() || !names.insert(field.name()) {
            return Err(DbError::Unsupported(
                "process fields must have nonempty unique names and no extension metadata".into(),
            ));
        }
        let data_type = match field.data_type() {
            DataType::Boolean => CanonicalType::Boolean,
            DataType::Int8 => CanonicalType::Int8,
            DataType::Int16 => CanonicalType::Int16,
            DataType::Int32 => CanonicalType::Int32,
            DataType::Int64 => CanonicalType::Int64,
            DataType::Float32 => CanonicalType::Float32,
            DataType::Float64 => CanonicalType::Float64,
            DataType::Utf8 => CanonicalType::Utf8,
            DataType::Binary => CanonicalType::Binary,
            DataType::Decimal128(precision, scale) => {
                validate_decimal_precision_and_scale::<Decimal128Type>(*precision, *scale)
                    .map_err(|error| {
                        DbError::Unsupported(format!(
                            "invalid process decimal field '{}': {error}",
                            field.name()
                        ))
                    })?;
                CanonicalType::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                }
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                CanonicalType::TimestampMicrosecondUtc
            }
            _ => {
                return Err(DbError::Unsupported(format!(
                    "unsupported process field type for '{}'",
                    field.name()
                )));
            }
        };
        fields.push(CanonicalField {
            name: field.name().clone(),
            nullable: field.is_nullable(),
            data_type,
        });
    }
    Ok(fields)
}
