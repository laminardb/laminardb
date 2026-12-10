//! Plan introspection + SQL compilation helpers for aggregate operators.

use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_expr::{create_physical_expr, PhysicalExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::{ExprSchemable, LogicalPlan};
use datafusion_optimizer::analyzer::type_coercion::TypeCoercionRewriter;

use super::AggFuncSpec;
use crate::error::DbError;

pub(crate) struct AggregateInfo {
    pub(crate) group_exprs: Vec<datafusion_expr::Expr>,
    pub(crate) aggr_exprs: Vec<datafusion_expr::Expr>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) df_schema: Arc<DFSchema>,
    pub(crate) input_schema: Arc<Schema>,
    pub(crate) having_predicate: Option<datafusion_expr::Expr>,
    pub(crate) input_df_schema: Arc<DFSchema>,
    pub(crate) where_predicate: Option<datafusion_expr::Expr>,
}

/// Supplied by the caller so the builder needn't name `DFSchema`/`ExecutionProps`. `Ok(None)`
/// means the expression cannot be compiled and the query falls back to its cached plan.
pub(crate) type ExprCompiler<'a> =
    dyn Fn(&datafusion_expr::Expr) -> Result<Option<Arc<dyn PhysicalExpr>>, DbError> + 'a;

/// Compiles an expression of the unanalyzed logical plan that managed aggregates are built from.
///
/// The plan's types are the stream ABI, but its expressions skipped the analyzer's type coercion,
/// so operands are coerced here. An unanalyzed CASE is typed by its first non-null
/// THEN branch; literal branches that convert exactly to that type (`ELSE 0` beside a DECIMAL)
/// are narrowed to it first. Any other mismatch is rejected instead of cast, so no value is
/// silently truncated.
///
/// # Errors
/// Returns [`DbError::Unsupported`] when the coerced expression's type differs from the type
/// the plan declares.
pub(crate) fn compile_plan_expr(
    expr: &datafusion_expr::Expr,
    schema: &DFSchema,
    props: &ExecutionProps,
) -> Result<Option<Arc<dyn PhysicalExpr>>, DbError> {
    let Ok(declared) = expr.get_type(schema) else {
        return Ok(None);
    };
    let Ok(coerced) = narrow_case_literals(expr.clone(), schema)
        .and_then(|narrowed| narrowed.rewrite(&mut TypeCoercionRewriter::new(schema)))
    else {
        return Ok(None);
    };
    match coerced.data.get_type(schema) {
        Ok(actual) if actual == declared => Ok(create_physical_expr(
            &coerced.data,
            schema,
            props,
            &PhysicalPlanningContext::default(),
        )
        .ok()),
        Ok(actual) => Err(DbError::Unsupported(format!(
            "[{}] '{expr}' is typed {declared} but its operands need {actual}; CAST the CASE \
             branches to one type",
            laminar_core::error_codes::SQL_UNSUPPORTED
        ))),
        Err(_) => Ok(None),
    }
}

fn narrow_case_literals(
    expr: datafusion_expr::Expr,
    schema: &DFSchema,
) -> datafusion_common::Result<datafusion_expr::Expr> {
    expr.transform_up(|expr| {
        let datafusion_expr::Expr::Case(mut case) = expr else {
            return Ok(Transformed::no(expr));
        };
        let mut declared = None;
        for (_, then) in &case.when_then_expr {
            let data_type = then.get_type(schema)?;
            if !data_type.is_null() {
                declared = Some(data_type);
                break;
            }
        }
        let Some(declared) = declared else {
            return Ok(Transformed::no(datafusion_expr::Expr::Case(case)));
        };
        let branches = case
            .when_then_expr
            .iter_mut()
            .map(|(_, then)| then)
            .chain(case.else_expr.as_mut());
        for branch in branches {
            if let datafusion_expr::Expr::Literal(value, metadata) = branch.as_ref() {
                if let Some(exact) = exact_cast(value, &declared) {
                    **branch = datafusion_expr::Expr::Literal(exact, metadata.clone());
                }
            }
        }
        Ok(Transformed::yes(datafusion_expr::Expr::Case(case)))
    })
    .map(|transformed| transformed.data)
}

fn exact_cast(value: &ScalarValue, to: &DataType) -> Option<ScalarValue> {
    if value.data_type() == *to {
        return None;
    }
    let cast = value.cast_to(to).ok()?;
    if value.is_null() {
        return Some(cast);
    }
    (cast.cast_to(&value.data_type()).ok()? == *value).then_some(cast)
}

/// Builds a query's pre-aggregate projection; shared by the plain, windowed, and
/// EOWC aggregate-state builders.
pub(crate) struct PreAggBuilder<'a> {
    input_schema: &'a Schema,
    input_df_schema: &'a DFSchema,
    pub(crate) compile_ok: bool,
    pub(crate) next_col_idx: usize,
    pub(crate) compiled_exprs: Vec<Arc<dyn PhysicalExpr>>,
    pub(crate) proj_fields: Vec<Field>,
    pub(crate) pre_agg_select_items: Vec<String>,
    pub(crate) agg_specs: Vec<AggFuncSpec>,
}

impl<'a> PreAggBuilder<'a> {
    pub(crate) fn new(
        input_schema: &'a Schema,
        input_df_schema: &'a DFSchema,
        num_group_cols: usize,
        compile_ok: bool,
    ) -> Self {
        Self {
            input_schema,
            input_df_schema,
            compile_ok,
            next_col_idx: num_group_cols,
            compiled_exprs: Vec::new(),
            proj_fields: Vec::new(),
            pre_agg_select_items: Vec::new(),
            agg_specs: Vec::new(),
        }
    }

    /// `from_phys` takes the column type from the compiled expr; no-op once
    /// compilation has failed.
    pub(crate) fn push_compiled_column(
        &mut self,
        name: &str,
        expr: &datafusion_expr::Expr,
        fallback: DataType,
        from_phys: bool,
        compile: &ExprCompiler<'_>,
    ) -> Result<(), DbError> {
        if !self.compile_ok {
            return Ok(());
        }
        match compile(expr)? {
            Some(phys) => {
                let dt = if from_phys {
                    phys.data_type(self.input_schema).unwrap_or(fallback)
                } else {
                    fallback
                };
                self.proj_fields.push(Field::new(name, dt, true));
                self.compiled_exprs.push(phys);
            }
            None => self.compile_ok = false,
        }
        Ok(())
    }

    pub(crate) fn push_group_expr(
        &mut self,
        i: usize,
        group_expr: &datafusion_expr::Expr,
        compile: &ExprCompiler<'_>,
    ) -> Result<(), DbError> {
        let name = if let datafusion_expr::Expr::Column(col) = group_expr {
            self.pre_agg_select_items.push(format!("\"{}\"", col.name));
            col.name.clone()
        } else {
            let group_sql = expr_to_sql(group_expr);
            self.pre_agg_select_items
                .push(format!("{group_sql} AS \"__group_{i}\""));
            format!("__group_{i}")
        };
        self.push_compiled_column(&name, group_expr, DataType::Utf8, true, compile)
    }

    /// `Ok(false)` if `expr` is not an aggregate function.
    pub(crate) fn push_aggregate(
        &mut self,
        expr: &datafusion_expr::Expr,
        output_name: String,
        compile: &ExprCompiler<'_>,
    ) -> Result<bool, DbError> {
        let datafusion_expr::Expr::AggregateFunction(agg_func) = expr else {
            return Ok(false);
        };
        if agg_func.params.distinct {
            return Err(DbError::Unsupported(format!(
                "[{}] DISTINCT aggregates are not supported by managed streaming state",
                laminar_core::error_codes::SQL_UNSUPPORTED
            )));
        }
        if !agg_func.params.order_by.is_empty() {
            return Err(DbError::Unsupported(format!(
                "[{}] ordered aggregates are not supported by managed streaming state",
                laminar_core::error_codes::SQL_UNSUPPORTED
            )));
        }
        if agg_func.params.null_treatment.is_some() {
            return Err(DbError::Unsupported(format!(
                "[{}] aggregate NULL treatment clauses are not supported by managed streaming state",
                laminar_core::error_codes::SQL_UNSUPPORTED
            )));
        }
        let udf = Arc::clone(&agg_func.func);

        let mut input_col_indices = Vec::new();
        let mut input_types = Vec::new();

        if agg_func.params.args.is_empty() {
            let col_idx = self.next_col_idx;
            self.next_col_idx += 1;
            self.pre_agg_select_items
                .push(format!("TRUE AS \"__agg_input_{col_idx}\""));
            input_col_indices.push(col_idx);
            input_types.push(DataType::Boolean);
            self.push_compiled_column(
                &format!("__agg_input_{col_idx}"),
                &datafusion_expr::lit(true),
                DataType::Boolean,
                false,
                compile,
            )?;
        } else {
            let raw_types: Vec<DataType> = agg_func
                .params
                .args
                .iter()
                .map(|arg_expr| {
                    arg_expr.get_type(self.input_df_schema).map_err(|error| {
                        DbError::Pipeline(format!(
                            "aggregate '{}' input type resolution failed: {error}",
                            udf.name()
                        ))
                    })
                })
                .collect::<Result<_, _>>()?;
            let input_fields: Vec<Arc<Field>> = raw_types
                .iter()
                .enumerate()
                .map(|(i, data_type)| {
                    Arc::new(Field::new(format!("arg_{i}"), data_type.clone(), true))
                })
                .collect();
            let coerced_fields = datafusion_expr::type_coercion::functions::fields_with_udf(
                &input_fields,
                udf.as_ref(),
            )
            .map_err(|error| {
                DbError::Unsupported(format!(
                    "[{}] aggregate '{}' input coercion is unsupported: {error}",
                    laminar_core::error_codes::SQL_UNSUPPORTED,
                    udf.name()
                ))
            })?;

            for ((arg_expr, raw_type), coerced_field) in agg_func
                .params
                .args
                .iter()
                .zip(raw_types)
                .zip(coerced_fields)
            {
                let col_idx = self.next_col_idx;
                self.next_col_idx += 1;
                let dt = coerced_field.data_type().clone();

                let projected_expr = if raw_type == dt {
                    arg_expr.clone()
                } else {
                    datafusion_expr::Expr::Cast(datafusion_expr::expr::Cast::new(
                        Box::new(arg_expr.clone()),
                        dt.clone(),
                    ))
                };
                self.pre_agg_select_items.push(format!(
                    "{} AS \"__agg_input_{col_idx}\"",
                    expr_to_sql(&projected_expr)
                ));
                self.push_compiled_column(
                    &format!("__agg_input_{col_idx}"),
                    &projected_expr,
                    dt.clone(),
                    false,
                    compile,
                )?;

                input_col_indices.push(col_idx);
                input_types.push(dt);
            }
        }

        let filter_col_index = match &agg_func.params.filter {
            Some(filter_expr) => Some(self.push_filter_column(filter_expr, compile)?),
            None => None,
        };

        let return_type = udf.return_type(&input_types).map_err(|error| {
            DbError::Unsupported(format!(
                "[{}] aggregate '{}' return type is unsupported: {error}",
                laminar_core::error_codes::SQL_UNSUPPORTED,
                udf.name()
            ))
        })?;

        self.agg_specs.push(AggFuncSpec {
            udf,
            input_types,
            input_col_indices,
            output_name,
            return_type,
            is_count_star: agg_func.params.args.is_empty(),
            filter_col_index,
        });
        Ok(true)
    }

    fn push_filter_column(
        &mut self,
        filter_expr: &datafusion_expr::Expr,
        compile: &ExprCompiler<'_>,
    ) -> Result<usize, DbError> {
        let col_idx = self.next_col_idx;
        self.next_col_idx += 1;
        let filter_sql = expr_to_sql(filter_expr);
        self.pre_agg_select_items.push(format!(
            "CASE WHEN {filter_sql} THEN TRUE ELSE FALSE END AS \"__agg_filter_{col_idx}\""
        ));
        let case_expr = datafusion_expr::Expr::Case(datafusion_expr::expr::Case {
            expr: None,
            when_then_expr: vec![(
                Box::new(filter_expr.clone()),
                Box::new(datafusion_expr::lit(true)),
            )],
            else_expr: Some(Box::new(datafusion_expr::lit(false))),
        });
        self.push_compiled_column(
            &format!("__agg_filter_{col_idx}"),
            &case_expr,
            DataType::Boolean,
            false,
            compile,
        )?;
        Ok(col_idx)
    }
}

pub(crate) fn find_aggregate(plan: &LogicalPlan) -> Option<AggregateInfo> {
    find_aggregate_inner(plan, None)
}

/// Refuses an aggregate that unnests in its own `SELECT`: its input then names the planner's
/// unnest placeholders, which no pre-aggregation query over the routed rows can name.
pub(crate) fn reject_unnest_in_aggregate_select(plan: &LogicalPlan) -> Result<(), DbError> {
    // A subquery, aliased or not, plans its own projection between the aggregate and its UNNEST.
    let unnests = plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::Aggregate(aggregate)
            if matches!(aggregate.input.as_ref(), LogicalPlan::Unnest(_))))
    });
    if unnests.unwrap_or(false) {
        return Err(DbError::Unsupported(format!(
            "[{}] an aggregate cannot UNNEST in its own SELECT; UNNEST in a named stream and \
             aggregate that stream",
            laminar_core::error_codes::SQL_UNSUPPORTED
        )));
    }
    Ok(())
}

/// Returns the sole logical projection on the unary path above the sole aggregate.
///
/// Schema equality cannot prove that a projection is an identity: a derived expression or a
/// same-typed reorder can retain the aggregate's arity and types. Callers use the actual plan node
/// to either compile the projection or prove that it is a positional identity. Branching plans or
/// stacked projections are rejected because neither managed state implementation can represent
/// their composition safely.
pub(crate) fn find_post_aggregate_projection(
    plan: &LogicalPlan,
) -> Result<Option<&datafusion_expr::logical_plan::Projection>, ()> {
    fn aggregate_stage_count(plan: &LogicalPlan) -> usize {
        usize::from(matches!(plan, LogicalPlan::Aggregate(_)))
            + plan
                .inputs()
                .into_iter()
                .map(aggregate_stage_count)
                .sum::<usize>()
    }

    if aggregate_stage_count(plan) != 1 {
        return Err(());
    }
    match plan {
        LogicalPlan::Aggregate(_) => Ok(None),
        LogicalPlan::Filter(filter)
            if matches!(filter.input.as_ref(), LogicalPlan::Aggregate(_)) =>
        {
            Ok(None)
        }
        LogicalPlan::Projection(projection) => match projection.input.as_ref() {
            LogicalPlan::Aggregate(_) => Ok(Some(projection)),
            LogicalPlan::Filter(filter)
                if matches!(filter.input.as_ref(), LogicalPlan::Aggregate(_)) =>
            {
                Ok(Some(projection))
            }
            _ => Err(()),
        },
        _ => Err(()),
    }
}

/// Proves that a post-aggregate projection only forwards each input column in place, optionally
/// through aliases. This is the only projection shape the running aggregate state can execute.
pub(crate) fn post_aggregate_projection_is_positional_identity(
    projection: &datafusion_expr::logical_plan::Projection,
) -> bool {
    if projection.expr.len() != projection.input.schema().fields().len() {
        return false;
    }

    projection.expr.iter().enumerate().all(|(index, expr)| {
        let mut expr = expr;
        while let datafusion_expr::Expr::Alias(alias) = expr {
            expr = alias.expr.as_ref();
        }
        let datafusion_expr::Expr::Column(column) = expr else {
            return false;
        };
        projection
            .input
            .schema()
            .index_of_column(column)
            .is_ok_and(|resolved| resolved == index)
    })
}

fn find_aggregate_inner(
    plan: &LogicalPlan,
    parent_filter: Option<&datafusion_expr::Expr>,
) -> Option<AggregateInfo> {
    match plan {
        LogicalPlan::Aggregate(agg) => {
            let schema = Arc::new(agg.schema.as_arrow().clone());
            let df_schema = Arc::clone(&agg.schema);
            let input_schema = Arc::new(agg.input.schema().as_arrow().clone());
            let input_df_schema = Arc::clone(agg.input.schema());
            let where_predicate = extract_where_predicate(&agg.input);
            Some(AggregateInfo {
                group_exprs: agg.group_expr.clone(),
                aggr_exprs: agg.aggr_expr.clone(),
                schema,
                df_schema,
                input_schema,
                having_predicate: parent_filter.cloned(),
                input_df_schema,
                where_predicate,
            })
        }
        // Filter directly above an Aggregate is a HAVING clause.
        LogicalPlan::Filter(filter) => {
            if matches!(&*filter.input, LogicalPlan::Aggregate(_)) {
                find_aggregate_inner(&filter.input, Some(&filter.predicate))
            } else {
                find_aggregate_inner(&filter.input, None)
            }
        }
        LogicalPlan::Projection(proj) => find_aggregate_inner(&proj.input, None),
        LogicalPlan::Sort(sort) => find_aggregate_inner(&sort.input, None),
        LogicalPlan::Limit(limit) => find_aggregate_inner(&limit.input, None),
        LogicalPlan::SubqueryAlias(alias) => find_aggregate_inner(&alias.input, None),
        _ => {
            for input in plan.inputs() {
                if let Some(result) = find_aggregate_inner(input, None) {
                    return Some(result);
                }
            }
            None
        }
    }
}

fn extract_where_predicate(plan: &LogicalPlan) -> Option<datafusion_expr::Expr> {
    match plan {
        LogicalPlan::Filter(f) => Some(f.predicate.clone()),
        LogicalPlan::Projection(p) => extract_where_predicate(&p.input),
        LogicalPlan::Sort(s) => extract_where_predicate(&s.input),
        LogicalPlan::Limit(l) => extract_where_predicate(&l.input),
        LogicalPlan::SubqueryAlias(a) => extract_where_predicate(&a.input),
        _ => None,
    }
}

fn scalar_value_to_sql(sv: &ScalarValue) -> String {
    match sv {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => {
            format!("'{}'", s.replace('\'', "''"))
        }
        ScalarValue::Utf8(None)
        | ScalarValue::LargeUtf8(None)
        | ScalarValue::Utf8View(None)
        | ScalarValue::Null
        | ScalarValue::Boolean(None) => "NULL".to_string(),
        ScalarValue::Boolean(Some(b)) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        ScalarValue::IntervalDayTime(Some(v)) => {
            let mut parts = Vec::new();
            if v.days != 0 {
                parts.push(format!("{} days", v.days));
            }
            if v.milliseconds != 0 || parts.is_empty() {
                let abs_ms = v.milliseconds.unsigned_abs();
                let secs = abs_ms / 1000;
                let frac = abs_ms % 1000;
                let sign = if v.milliseconds < 0 { "-" } else { "" };
                if frac == 0 {
                    parts.push(format!("{sign}{secs} seconds"));
                } else {
                    parts.push(format!("{sign}{secs}.{frac:03} seconds"));
                }
            }
            format!("INTERVAL '{}'", parts.join(" "))
        }
        ScalarValue::IntervalYearMonth(Some(v)) => {
            let years = v / 12;
            let months = v % 12;
            let mut parts = Vec::new();
            if years != 0 {
                parts.push(format!("{years} years"));
            }
            if months != 0 || parts.is_empty() {
                parts.push(format!("{months} months"));
            }
            format!("INTERVAL '{}'", parts.join(" "))
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            let mut parts = Vec::new();
            if v.months != 0 {
                parts.push(format!("{} months", v.months));
            }
            if v.days != 0 {
                parts.push(format!("{} days", v.days));
            }
            let nanos = v.nanoseconds;
            if nanos != 0 || parts.is_empty() {
                let abs_ns = nanos.unsigned_abs();
                let secs = abs_ns / 1_000_000_000;
                let remainder_ns = abs_ns % 1_000_000_000;
                let sign = if nanos < 0 { "-" } else { "" };
                if remainder_ns == 0 {
                    parts.push(format!("{sign}{secs} seconds"));
                } else {
                    let millis = remainder_ns / 1_000_000;
                    parts.push(format!("{sign}{secs}.{millis:03} seconds"));
                }
            }
            format!("INTERVAL '{}'", parts.join(" "))
        }
        _ => sv.to_string(),
    }
}

fn case_to_sql(case: &datafusion_expr::expr::Case) -> String {
    use std::fmt::Write;
    let mut sql = String::from("CASE");
    if let Some(operand) = &case.expr {
        let _ = write!(sql, " {}", expr_to_sql(operand));
    }
    for (when_expr, then_expr) in &case.when_then_expr {
        let _ = write!(
            sql,
            " WHEN {} THEN {}",
            expr_to_sql(when_expr),
            expr_to_sql(then_expr)
        );
    }
    if let Some(else_expr) = &case.else_expr {
        let _ = write!(sql, " ELSE {}", expr_to_sql(else_expr));
    }
    sql.push_str(" END");
    sql
}

pub(crate) fn expr_to_sql(expr: &datafusion_expr::Expr) -> String {
    use datafusion_expr::Expr;
    match expr {
        Expr::Column(col) => format!("\"{}\"", col.name),
        Expr::Literal(sv, _) => scalar_value_to_sql(sv),
        Expr::Alias(alias) => expr_to_sql(&alias.expr),
        Expr::BinaryExpr(bin) => {
            let left = expr_to_sql(&bin.left);
            let right = expr_to_sql(&bin.right);
            format!("({left} {op} {right})", op = bin.op)
        }
        Expr::Cast(cast) => {
            let inner = expr_to_sql(&cast.expr);
            format!("CAST({inner} AS {})", cast.field.data_type())
        }
        Expr::TryCast(cast) => {
            let inner = expr_to_sql(&cast.expr);
            format!("TRY_CAST({inner} AS {})", cast.field.data_type())
        }
        Expr::ScalarFunction(func) => {
            let args: Vec<String> = func.args.iter().map(expr_to_sql).collect();
            format!("{}({})", func.func.name(), args.join(", "))
        }
        Expr::AggregateFunction(agg) => {
            let name = agg.func.name();
            let args: Vec<String> = agg.params.args.iter().map(expr_to_sql).collect();
            if agg.params.distinct {
                format!("{name}(DISTINCT {})", args.join(", "))
            } else {
                format!("{name}({})", args.join(", "))
            }
        }
        Expr::Case(case) => case_to_sql(case),
        Expr::Not(inner) => format!("(NOT {})", expr_to_sql(inner)),
        Expr::Negative(inner) => format!("(-{})", expr_to_sql(inner)),
        Expr::IsNull(inner) => {
            format!("({} IS NULL)", expr_to_sql(inner))
        }
        Expr::IsNotNull(inner) => {
            format!("({} IS NOT NULL)", expr_to_sql(inner))
        }
        Expr::IsTrue(inner) => {
            format!("({} IS TRUE)", expr_to_sql(inner))
        }
        Expr::IsFalse(inner) => {
            format!("({} IS FALSE)", expr_to_sql(inner))
        }
        Expr::IsNotTrue(inner) => {
            format!("({} IS NOT TRUE)", expr_to_sql(inner))
        }
        Expr::IsNotFalse(inner) => {
            format!("({} IS NOT FALSE)", expr_to_sql(inner))
        }
        Expr::Between(between) => {
            let e = expr_to_sql(&between.expr);
            let low = expr_to_sql(&between.low);
            let high = expr_to_sql(&between.high);
            let not = if between.negated { " NOT" } else { "" };
            format!("({e}{not} BETWEEN {low} AND {high})")
        }
        Expr::InList(in_list) => {
            let e = expr_to_sql(&in_list.expr);
            let items: Vec<String> = in_list.list.iter().map(expr_to_sql).collect();
            let not = if in_list.negated { " NOT" } else { "" };
            format!("({e}{not} IN ({}))", items.join(", "))
        }
        Expr::Like(like) => {
            let e = expr_to_sql(&like.expr);
            let pat = expr_to_sql(&like.pattern);
            let kw = if like.case_insensitive {
                "ILIKE"
            } else {
                "LIKE"
            };
            let not = if like.negated { " NOT" } else { "" };
            if let Some(esc) = &like.escape_char {
                format!("({e}{not} {kw} {pat} ESCAPE '{esc}')")
            } else {
                format!("({e}{not} {kw} {pat})")
            }
        }
        #[allow(deprecated)]
        Expr::Wildcard { .. } => "TRUE".to_string(),
        other => other.to_string(),
    }
}

/// Compiled projection and optional filter evaluated directly against Arrow batches.
pub(crate) struct CompiledProjection {
    pub(crate) exprs: Vec<Arc<dyn PhysicalExpr>>,
    pub(crate) filter: Option<Arc<dyn PhysicalExpr>>,
    pub(crate) output_schema: SchemaRef,
}

impl CompiledProjection {
    /// Apply the WHERE filter then evaluate each projection expression.
    pub(crate) fn evaluate(&self, batch: &RecordBatch) -> Result<RecordBatch, DbError> {
        if batch.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.output_schema)));
        }

        let filtered = if let Some(ref filter) = self.filter {
            let result = filter
                .evaluate(batch)
                .map_err(|e| DbError::Pipeline(format!("WHERE filter evaluate: {e}")))?;
            let mask = result
                .into_array(batch.num_rows())
                .map_err(|e| DbError::Pipeline(format!("WHERE filter to array: {e}")))?;
            let bool_arr = mask
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| DbError::Pipeline("WHERE filter not boolean".into()))?;
            arrow::compute::filter_record_batch(batch, bool_arr)
                .map_err(|e| DbError::Pipeline(format!("WHERE filter: {e}")))?
        } else {
            batch.clone()
        };

        if filtered.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.output_schema)));
        }

        let mut arrays = Vec::with_capacity(self.exprs.len());
        for expr in &self.exprs {
            let result = expr
                .evaluate(&filtered)
                .map_err(|e| DbError::Pipeline(format!("projection evaluate: {e}")))?;
            let arr = result
                .into_array(filtered.num_rows())
                .map_err(|e| DbError::Pipeline(format!("projection to array: {e}")))?;
            arrays.push(arr);
        }

        RecordBatch::try_new(Arc::clone(&self.output_schema), arrays)
            .map_err(|e| DbError::Pipeline(format!("projection batch build: {e}")))
    }
}

pub(crate) fn apply_compiled_having(
    batches: &[RecordBatch],
    having_filter: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<RecordBatch>, DbError> {
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let mask_result = having_filter
            .evaluate(batch)
            .map_err(|e| DbError::Pipeline(format!("HAVING evaluate: {e}")))?;
        let mask = mask_result
            .into_array(batch.num_rows())
            .map_err(|e| DbError::Pipeline(format!("HAVING to array: {e}")))?;
        let bool_arr = mask
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| DbError::Pipeline("HAVING filter not boolean".into()))?;
        let filtered = arrow::compute::filter_record_batch(batch, bool_arr)
            .map_err(|e| DbError::Pipeline(format!("HAVING filter: {e}")))?;
        if filtered.num_rows() > 0 {
            result.push(filtered);
        }
    }
    Ok(result)
}

pub(crate) fn compile_having_filter(
    ctx: &SessionContext,
    having_predicate: Option<&datafusion_expr::Expr>,
    aggregate_schema: &DFSchema,
) -> Result<Option<Arc<dyn PhysicalExpr>>, DbError> {
    let Some(having_pred) = having_predicate else {
        return Ok(None);
    };
    let mut coercer = TypeCoercionRewriter::new(aggregate_schema);
    let having_pred = having_pred
        .clone()
        .rewrite(&mut coercer)
        .map_err(|e| DbError::Pipeline(format!("HAVING type coercion: {e}")))?
        .data;
    let state = ctx.state();
    let props = state.execution_props();
    create_physical_expr(
        &having_pred,
        aggregate_schema,
        props,
        &PhysicalPlanningContext::default(),
    )
    .map(Some)
    .map_err(|e| DbError::Pipeline(format!("HAVING compilation: {e}")))
}

pub(crate) struct SqlClauses {
    pub(crate) from_clause: String,
    pub(crate) where_clause: String,
}

pub(crate) fn extract_clauses(sql: &str) -> SqlClauses {
    if let Ok(clauses) = extract_clauses_ast(sql) {
        return clauses;
    }
    // Fallback for non-standard SQL.
    SqlClauses {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_interval_day_time_seconds_only() {
        use arrow::datatypes::IntervalDayTime;
        let sv = ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10_000)));
        let sql = scalar_value_to_sql(&sv);
        assert_eq!(sql, "INTERVAL '10 seconds'");
    }

    #[test]
    fn test_interval_day_time_days_only() {
        use arrow::datatypes::IntervalDayTime;
        let sv = ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(3, 0)));
        let sql = scalar_value_to_sql(&sv);
        assert_eq!(sql, "INTERVAL '3 days'");
    }

    #[test]
    fn test_interval_day_time_mixed() {
        use arrow::datatypes::IntervalDayTime;
        let sv = ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(1, 5_500)));
        let sql = scalar_value_to_sql(&sv);
        assert_eq!(sql, "INTERVAL '1 days 5.500 seconds'");
    }

    #[test]
    fn test_interval_year_month() {
        let sv = ScalarValue::IntervalYearMonth(Some(15));
        let sql = scalar_value_to_sql(&sv);
        assert_eq!(sql, "INTERVAL '1 years 3 months'");
    }

    #[test]
    fn test_interval_month_day_nano() {
        use arrow::datatypes::IntervalMonthDayNano;
        let sv =
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(2, 1, 3_000_000_000)));
        let sql = scalar_value_to_sql(&sv);
        assert_eq!(sql, "INTERVAL '2 months 1 days 3 seconds'");
    }
}
