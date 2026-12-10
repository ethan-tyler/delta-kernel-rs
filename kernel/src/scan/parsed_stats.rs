//! Normalizes temporal log statistics before pruning or exposing parsed metadata.

use std::sync::Arc;

use crate::actions::{MAX_VALUES, MIN_VALUES};
use crate::engine_data::EngineData;
use crate::expressions::{col, null_lit, ColumnName, Expression as Expr, ExpressionRef};
use crate::schema::{DataType, PrimitiveType, SchemaRef, StructField, StructType};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{ExpressionEvaluator, KernelResult};

pub(super) const JSON_STATS: &str = "__kernel_log_stats_json";
pub(super) const SAFE_STATS: &str = "__kernel_log_stats_safe";

/// True only for temporal leaves under data min/max, never null counts or partitions.
pub(super) fn has_temporal_bounds(schema: &StructType) -> bool {
    temporal_bounds_schema(schema).is_some()
}

/// Parse JSON once into a private column when normalization needs both source representations.
/// Native checkpoints parse only temporal bounds; untrusted JSON inputs parse the full schema so
/// all non-temporal statistics can be preserved while temporal leaves are replaced with NULL.
pub(super) fn json_stats_projection(
    input: &SchemaRef,
    stats: Option<&SchemaRef>,
    has_native: bool,
    trusted: bool,
) -> KernelResult<Option<(SchemaRef, ExpressionRef)>> {
    let Some((field, expr)) = json_stats_field(stats, has_native, trusted) else {
        return Ok(None);
    };
    ProjectionStructPatchBuilder::new(input)
        .append(field, expr)
        .build()
        .map(Some)
}

pub(super) fn json_stats_field(
    stats: Option<&SchemaRef>,
    has_native: bool,
    trusted: bool,
) -> Option<(StructField, Expr)> {
    let stats = stats?;
    let schema = match (has_native, trusted) {
        (true, true) => temporal_bounds_schema(stats).map(Arc::new),
        (false, false) if has_temporal_bounds(stats) => Some(stats.clone()),
        _ => None,
    }?;
    Some((
        StructField::nullable(JSON_STATS, schema.as_ref().clone()),
        Expr::parse_json(col!("add.stats"), schema),
    ))
}

/// The input's private JSON column must have been prepared by `json_stats_projection`.
pub(super) fn parsed_stats_expr(stats: &SchemaRef, has_native: bool, trusted: bool) -> Expr {
    if !has_native && trusted {
        return Expr::parse_json(col!("add.stats"), stats.clone());
    }
    if !has_temporal_bounds(stats) {
        return if has_native {
            col!("add.stats_parsed")
        } else {
            Expr::parse_json(col!("add.stats"), stats.clone())
        };
    }
    let base = if has_native {
        ColumnName::new(["add", "stats_parsed"])
    } else {
        ColumnName::new([JSON_STATS])
    };
    normalized_struct(stats, &base, &ColumnName::new([JSON_STATS]), false, trusted)
}

/// Compose engine evaluators without accessing engine-specific columnar data.
pub(super) struct PreparedStatsEvaluator {
    pub(super) prepare: Arc<dyn ExpressionEvaluator>,
    pub(super) transform: Arc<dyn ExpressionEvaluator>,
}

impl ExpressionEvaluator for PreparedStatsEvaluator {
    fn evaluate(&self, batch: &dyn EngineData) -> KernelResult<Box<dyn EngineData>> {
        let batch = self.prepare.evaluate(batch)?;
        self.transform.evaluate(batch.as_ref())
    }
}

pub(super) fn is_temporal(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(
            PrimitiveType::Date | PrimitiveType::Timestamp | PrimitiveType::TimestampNtz,
        ) => true,
        #[cfg(feature = "nanosecond-timestamps")]
        DataType::Primitive(PrimitiveType::TimestampNanos | PrimitiveType::TimestampNanosNtz) => {
            true
        }
        _ => false,
    }
}

fn temporal_bounds_schema(stats: &StructType) -> Option<StructType> {
    let fields: Vec<_> = stats
        .fields()
        .filter(|f| [MIN_VALUES, MAX_VALUES].contains(&f.name().as_str()))
        .filter_map(temporal_field)
        .collect();
    (!fields.is_empty()).then(|| StructType::new_unchecked(fields))
}

fn temporal_field(field: &StructField) -> Option<StructField> {
    match field.data_type() {
        DataType::Struct(schema) => {
            let fields: Vec<_> = schema.fields().filter_map(temporal_field).collect();
            (!fields.is_empty())
                .then(|| StructField::nullable(field.name(), StructType::new_unchecked(fields)))
        }
        data_type if is_temporal(data_type) => Some(field.clone()),
        _ => None,
    }
}

fn only_temporal(schema: &StructType) -> bool {
    schema.fields().all(|field| match field.data_type() {
        DataType::Struct(schema) => only_temporal(schema),
        data_type => is_temporal(data_type),
    })
}

fn normalized_struct(
    schema: &StructType,
    base: &ColumnName,
    json: &ColumnName,
    in_bounds: bool,
    trusted: bool,
) -> Expr {
    let fields = schema.fields().map(|field| {
        let suffix = ColumnName::new([field.name()]);
        let base = base.join(&suffix);
        let json = json.join(&suffix);
        let in_bounds = in_bounds || [MIN_VALUES, MAX_VALUES].contains(&field.name().as_str());
        match field.data_type() {
            DataType::Struct(schema) if in_bounds => {
                normalized_struct(schema, &base, &json, true, trusted)
            }
            data_type if in_bounds && is_temporal(data_type) => {
                if trusted {
                    Expr::from(json)
                } else {
                    null_lit(data_type.clone())
                }
            }
            _ => Expr::from(base),
        }
    });
    let valid = if in_bounds && only_temporal(schema) {
        if trusted {
            Expr::from_pred(crate::expressions::Predicate::and(
                Expr::from(base.clone()).is_not_null(),
                Expr::from(json.clone()).is_not_null(),
            ))
        } else {
            Expr::from_pred(crate::expressions::Predicate::FALSE)
        }
    } else {
        Expr::from_pred(Expr::from(base.clone()).is_not_null())
    };
    Expr::struct_with_nullability_from(fields, valid)
}
