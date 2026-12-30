// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::context::{generated_column_index, wildcard_replacement_name, Context, ContextFrame};
use crate::dialect::{allows_forward_cte_reference, allows_implicit_recursive_cte};
use crate::lineage::*;

use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, Result};
use sqlparser::ast::{
    AccessExpr, AlterTableOperation, BinaryOperator, CopyIntoSnowflakeKind, CreateTableLikeKind,
    Expr, FromTable, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause,
    FunctionArguments, Ident, InTarget, Join, JoinConstraint, JoinOperator, MergeAction,
    MergeInsertKind, MergeUpdateKind, MultiTableInsertIntoClause, ObjectName, ObjectNamePart,
    Query, RenameTableNameKind, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr,
    Statement, Subscript, Table, TableAlias, TableAliasColumnDef, TableFactor, TableFunctionArgs,
    TableObject, TableWithJoins, UpdateTableFromKind, Use, Value, ValueWithSpan,
    WildcardAdditionalOptions, WindowSpec, WindowType, With,
};
use sqlparser::dialect::{
    DatabricksDialect, Dialect, MsSqlDialect, MySqlDialect, SnowflakeDialect,
};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

pub trait Visit {
    fn visit(&self, context: &mut Context) -> Result<()>;
}

impl Visit for With {
    fn visit(&self, context: &mut Context) -> Result<()> {
        let recursive =
            self.recursive || allows_implicit_recursive_cte(context.dialect().as_base());
        if allows_forward_cte_reference(context.dialect().as_base(), self.recursive) {
            let names: Vec<Ident> = self
                .cte_tables
                .iter()
                .map(|cte| cte.alias.name.clone())
                .collect();
            context.declare_forward_cte_names(&names);
        }
        for cte in &self.cte_tables {
            if recursive {
                context.declare_recursive_cte(cte.alias.name.clone());
            }
            context.push_frame();
            cte.query.visit(context)?;
            let frame = context.pop_frame();
            let alias_columns = &cte.alias.columns;
            // The output names in projection order, after the CTE's own
            // column list has renamed the leading positions.
            let output_names = derived_output_names(&cte.query).map(|names| {
                names
                    .into_iter()
                    .enumerate()
                    .map(|(position, name)| match alias_columns.get(position) {
                        Some(alias) => Some(alias.name.value.clone()),
                        None => name,
                    })
                    .collect()
            });
            let mut columns = HashMap::new();
            if let Some(mut f) = frame {
                // A branch that projects the CTE's declared columns in a
                // different order than the definition list declares them
                // (`SELECT y, x FROM r` for `r(x, y)`) defeats the
                // name-based fold and rename below when the branch
                // references the CTE itself: its entries align by
                // position while their ancestors are attributed by name,
                // and a source column is lost in the scramble. Offer
                // nothing for that shape.
                let permuted_recursive_branch = if alias_columns.is_empty() {
                    false
                } else {
                    // Only an ancestor whose origin is the CTE itself -
                    // the bare name as defined, not a schema-qualified
                    // table that shares it - is a self-reference.
                    let cte_table = context.table_meta(vec![cte.alias.name.clone()]);
                    let self_referencing = f
                        .column_ancestry
                        .values()
                        .flatten()
                        .any(|ancestor| ancestor.origin.as_ref() == Some(&cte_table));
                    self_referencing
                        && set_operation_branch_names(&cte.query.body)
                            .map(|branches| {
                                let declared_order: HashMap<&str, usize> = alias_columns
                                    .iter()
                                    .enumerate()
                                    .map(|(position, column)| {
                                        (column.name.value.as_str(), position)
                                    })
                                    .collect();
                                branches[1..].iter().any(|branch| {
                                    branch
                                        .iter()
                                        .flatten()
                                        .filter_map(|name| {
                                            declared_order.get(name.as_str()).copied()
                                        })
                                        .collect::<Vec<_>>()
                                        .windows(2)
                                        .any(|pair| pair[0] > pair[1])
                                })
                            })
                            .unwrap_or(false)
                };
                // A set operation's branches all name the same output
                // columns, so fold them onto the left branch's names.
                // When a branch's names cannot be known the fold refuses:
                // the columns are then withheld from the wildcard offer
                // below, but the frame keeps them, because explicit
                // references resolve through it - they resolved on main,
                // before the fold existed, and a refused fold must not
                // take that lineage away.
                let folded = fold_set_operation_columns(&mut f, &cte.query);
                // A column list (`WITH d(x, y) AS ...`) renames the CTE's
                // output columns by position, as it does for a derived table.
                let alias_list_applied = alias_columns.is_empty()
                    || apply_column_alias_list(&mut f, &cte.query, alias_columns);
                // When the list cannot be applied - the body projects `*`,
                // or a repeated output name cannot be split by position -
                // the columns keep names the CTE does not output, so none
                // are offered to a wildcard.
                if folded && alias_list_applied && !permuted_recursive_branch {
                    for (column, ancestors) in &f.column_ancestry {
                        columns
                            .entry(column.name.clone())
                            .or_insert_with(HashSet::new)
                            .extend(ancestors.iter().cloned());
                    }
                }
                // The list renames the body's output columns, but an
                // ancestor that references the CTE itself - the recursive
                // case - is recorded under the body's own name for its
                // position. Rename it to the declared name as well, or it
                // no longer resolves against the recorded columns when
                // the CTE is used, and the CTE leaks into its own lineage
                // as if it were an input table's column. Only a recursive
                // CTE can reference itself, and only through the bare
                // name as defined: a schema-qualified table that shares
                // the name, or the real table of that name in a
                // non-recursive body, is an input whose columns keep
                // their own names.
                if recursive && !alias_columns.is_empty() {
                    if let Some(body_names) = derived_output_names(&cte.query) {
                        let cte_table = context.table_meta(vec![cte.alias.name.clone()]);
                        for ancestors in columns.values_mut() {
                            let renamed: HashSet<ColumnMeta> = ancestors
                                .iter()
                                .map(|ancestor| {
                                    let is_self_reference =
                                        ancestor.origin.as_ref() == Some(&cte_table);
                                    if is_self_reference {
                                        if let Some(position) = body_names.iter().position(|name| {
                                            name.as_deref() == Some(ancestor.name.as_str())
                                        }) {
                                            if let Some(alias) = alias_columns.get(position) {
                                                return ColumnMeta::new(
                                                    alias.name.value.clone(),
                                                    ancestor.origin.clone(),
                                                );
                                            }
                                        }
                                    }
                                    ancestor.clone()
                                })
                                .collect();
                            *ancestors = renamed;
                        }
                    }
                }
                let table = context.table_meta(vec![cte.alias.name.clone()]);
                context.collect_with_table(f, table, true);
            }
            let is_dml = matches!(
                *cte.query.body,
                SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_)
            );
            context.adjust_cte_dependencies(cte.alias.name.clone(), recursive, is_dml);
            context.set_cte_columns(&cte.alias.name, columns, output_names);
        }
        Ok(())
    }
}

impl Visit for TableFactor {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            TableFactor::Table { alias, .. } => {
                // Check if table name is provided using IDENTIFIER function,
                // use it if found and valid, otherwise keep the current name
                let Some(effective_idents) = get_table_name_from_table_factor(self, context) else {
                    return Ok(());
                };

                // A reference to a CTE in scope is replaced by the CTE's name
                // as defined, which may differ in case (`orders` for CTE
                // `Orders` in Snowflake).
                let cte = context.cte_named_by(&effective_idents);
                let idents = match &cte {
                    Some(cte) => vec![cte.clone()],
                    None => effective_idents.clone(),
                };

                let table = context.table_meta(idents);
                if let Some(alias) = alias {
                    context.add_table_alias(table.clone(), alias.name.clone());
                }

                if context.is_main() {
                    match cte {
                        Some(cte) => context.mark_table_as_used(&cte),
                        None => context.add_input(effective_idents.clone()),
                    }
                } else {
                    // A dependency keeps the name as written: `adjust_cte_dependencies`
                    // matches it to a CTE by folded key, and the CTE's spelling would
                    // make `ORDERS` and `public.orders` one table under a default
                    // schema.
                    context.add_table_dependency(effective_idents);
                }

                Ok(())
            }
            TableFactor::Pivot { table, alias, .. } | TableFactor::Unpivot { table, alias, .. } => {
                // A pivot's outputs are not its input's columns: the
                // pivoted columns are consumed and new ones produced,
                // so the inner table's columns are withheld from
                // wildcard expansion. They stay in the frame, so an
                // explicit reference to a pass-through column still
                // resolves.
                context.push_frame();
                let result = table.visit(context);
                let frame = context.pop_frame().unwrap();
                collect_withheld(context, frame);
                result?;
                if let (Some(alias), Some(ident)) =
                    (alias, get_table_name_from_table_factor(table, context))
                {
                    let resolved = context.resolve_cte_reference(ident);
                    let meta = context.table_meta(resolved);
                    context.add_table_alias(meta, alias.name.clone());
                }
                Ok(())
            }
            TableFactor::Derived {
                lateral: _,
                subquery,
                alias,
                sample: _,
            } => {
                context.push_frame();
                subquery.visit(context)?;
                let mut frame = context.pop_frame().unwrap();

                // A set operation's branches all name the same output
                // columns, so fold them onto the left branch's names.
                // When a branch's names cannot be known the fold refuses:
                // the frame keeps its columns, because explicit references
                // resolve through it, but they are withheld from the
                // wildcard offer when the frame is collected below.
                let folded = fold_set_operation_columns(&mut frame, subquery);

                if let Some(alias) = alias {
                    // A column alias list (`AS d(x, y)`) renames the
                    // subquery's output columns by position. When the
                    // positions cannot be known, the frame keeps the
                    // inner names the query does not output, so offer
                    // nothing - as the CTE path does in that case -
                    // instead of reporting them.
                    if !alias.columns.is_empty()
                        && !apply_column_alias_list(&mut frame, subquery, &alias.columns)
                    {
                        frame.column_ancestry.clear();
                    }
                    if !folded {
                        frame.withhold_wildcard_columns();
                    }
                    let table = context.table_meta(vec![alias.name.clone()]);
                    let names_a_cte = context
                        .cte_named_by(std::slice::from_ref(&alias.name))
                        .is_some();
                    context.collect_with_table(frame, table, names_a_cte);
                } else {
                    if !folded {
                        frame.withhold_wildcard_columns();
                    }
                    context.collect(frame);
                }

                Ok(())
            }
            TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {
                // https://docs.snowflake.com/en/sql-reference/functions-table
                // https://github.com/apache/datafusion-sqlparser-rs/pull/1026/files#r1373705587
                // Skip table functions as we don't support extracting lineage from functions
                Ok(())
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => table_with_joins.visit(context),
            TableFactor::UNNEST { array_exprs, .. } => {
                // https://cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax#unnest_operator
                // BigQuery's `UNNEST(...)` (e.g. UNNEST(GENERATE_ARRAY(1, 1000)) AS n) is a
                // row generator over an array expression, not a real table - so UNNEST itself
                // contributes no input. But the array expression can still reference real
                // tables (e.g. UNNEST(ARRAY(SELECT id FROM source_table))), so visit each one
                // rather than discarding them outright. Each is visited in its own frame
                // and collected with its columns withheld from wildcard expansion: the
                // tables stay inputs, but a subquery's selected columns are not output
                // columns of this query and must not reach the wildcard.
                for array_expr in array_exprs {
                    context.push_frame();
                    // Pool the subquery's columns in this frame, as a join
                    // condition does: explicit references resolve through
                    // them, and collect_withheld keeps them from `*`.
                    context.set_pool_subquery_operands();
                    array_expr.visit(context)?;
                    let frame = context.pop_frame().unwrap();
                    collect_withheld(context, frame);
                }
                Ok(())
            }
            TableFactor::UnpivotExpr { expression, .. } => expression.visit(context),
            _ => Err(anyhow!(
                "TableFactor other than table or subquery not implemented: {self}"
            )),
        }
    }
}

/// Whether an expression is a scalar subquery, possibly parenthesised.
fn is_scalar_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) => true,
        Expr::Nested(inner) => is_scalar_subquery(inner),
        _ => false,
    }
}

/// Visits a value operand of a larger expression. A scalar subquery
/// operand - a function argument, a CAST, one side of an arithmetic
/// expression - contributes its value to the enclosing column, so it
/// is credited to that column as `visit_projection_expr` does, without
/// its inner name registering in this frame and pooling into an outer
/// column that shares it. The exception is a join condition: its frame
/// is already withheld from wildcard expansion, and explicit references
/// resolve through the ancestry it pools, so operands there keep
/// registering as they did before.
fn visit_operand(expr: &Expr, context: &mut Context) -> Result<()> {
    if is_scalar_subquery(expr) && !context.pool_subquery_operands() {
        visit_projection_expr(expr, context)
    } else {
        expr.visit(context)
    }
}

/// Visits an operand of a predicate: a comparison, a CASE condition, a
/// BETWEEN bound. Its columns still credit the enclosing column, but a
/// scalar subquery there only filters, so it is visited isolated, as
/// `EXISTS` and `IN` subqueries are; its tables still count as inputs.
fn visit_predicate_operand(expr: &Expr, context: &mut Context) -> Result<()> {
    if is_scalar_subquery(expr) && !context.pool_subquery_operands() {
        visit_isolated(context, |ctx| expr.visit(ctx))
    } else {
        // Mark the predicate so a function over a subquery inside it
        // (`ANY(ARRAY(SELECT ...))`) isolates that subquery too.
        let previous = context.set_predicate_operand(true);
        let result = expr.visit(context);
        context.set_predicate_operand(previous);
        result
    }
}

/// Visits a projection expression, whose output column is the current
/// column context. A bare scalar subquery projection is visited in
/// its own frame: visited directly, its selected columns would
/// register in the enclosing frame under their inner names, pooling
/// into an outer column of the same name or reporting a phantom
/// output column the query does not have. Instead the union of the
/// frame's ancestors - a scalar subquery has one output column, so
/// every ancestor in the frame belongs to it - is registered under
/// the outer column's name, and the frame's dependencies carry up.
/// That keeps the lineage a scalar projection has always reported
/// (`(SELECT orders.id FROM helper) AS id` traces id to orders.id)
/// without the inner name ever reaching the enclosing frame.
fn visit_projection_expr(expr: &Expr, context: &mut Context) -> Result<()> {
    if !is_scalar_subquery(expr) {
        return expr.visit(context);
    }
    let Some(outer) = context.column_context().clone() else {
        return visit_isolated(context, |ctx| expr.visit(ctx));
    };
    context.push_frame();
    let result = expr.visit(context);
    let mut frame = context.pop_frame().unwrap();
    result?;
    let ancestors: HashSet<ColumnMeta> = frame
        .column_ancestry
        .drain()
        .filter(|(column, _)| !frame.wildcard_withheld.contains(column))
        .flat_map(|(_, ancestors)| ancestors)
        .collect();
    frame.wildcard_withheld.clear();
    if !ancestors.is_empty() {
        frame.column_ancestry.insert(outer, ancestors);
    }
    context.collect(frame);
    Ok(())
}

/// Process expression in case where we want to extract lineage (for eg. in subqueries)
/// This means most enum types are untouched, where in other contexts they'd be processed.
impl Visit for Expr {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            Expr::Subquery(query) => {
                query.visit(context)?;
            }
            Expr::In { expr, target, .. } => match target {
                InTarget::Subquery(subquery) => {
                    // The subquery is a predicate, not a projection:
                    // its selected columns are not outputs of the
                    // enclosing query, so visit it isolated, as a
                    // WHERE clause is visited. The tested expression
                    // still contributes to the enclosing column.
                    visit_operand(expr, context)?;
                    visit_isolated(context, |ctx| subquery.visit(ctx))?;
                }
                InTarget::List(list) => {
                    visit_operand(expr, context)?;
                    for e in list {
                        visit_operand(e, context)?;
                    }
                }
                InTarget::Unnest(array_expr) => {
                    // `x IN UNNEST(ARRAY(SELECT ...))` is a predicate
                    // like `IN (SELECT ...)`; the array expression's
                    // subquery is isolated by the operand visit and by
                    // the function visit inside it.
                    visit_operand(expr, context)?;
                    visit_predicate_operand(array_expr, context)?;
                }
                // `x IN table_name` (SQLite) is not supported for lineage extraction.
                InTarget::Table { .. } => {}
            },
            Expr::BinaryOp { left, op, right } => {
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::Gt
                        | BinaryOperator::LtEq
                        | BinaryOperator::GtEq
                        | BinaryOperator::Spaceship
                        | BinaryOperator::And
                        | BinaryOperator::Or
                        | BinaryOperator::Xor
                ) {
                    visit_predicate_operand(left, context)?;
                    visit_predicate_operand(right, context)?;
                } else {
                    visit_operand(left, context)?;
                    visit_operand(right, context)?;
                }
            }
            Expr::UnaryOp { op: _, expr } => {
                visit_operand(expr, context)?;
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(expr) = operand {
                    visit_operand(expr, context)?;
                }

                for case_when in conditions {
                    visit_predicate_operand(&case_when.condition, context)?;
                    visit_operand(&case_when.result, context)?;
                }

                if let Some(expr) = else_result {
                    visit_operand(expr, context)?;
                }
            }
            Expr::Identifier(id) => {
                if let Some(column_ctx) = context.column_context() {
                    let descendant = column_ctx.name.clone();
                    context.add_column_ancestors(
                        ColumnMeta::new(descendant, None),
                        vec![ColumnMeta::new(
                            id.value.clone(),
                            context.table_context().clone(),
                        )],
                    );
                }
            }
            Expr::CompoundIdentifier(ids) => {
                if let Some(column_ctx) = context.column_context() {
                    let descendant = column_ctx.name.clone();
                    let (ancestor_ident, qualifier) = ids.split_last().unwrap();
                    let table = context.resolve_column_qualifier(qualifier.to_vec());
                    context.add_column_ancestors(
                        ColumnMeta::new(descendant, None),
                        vec![ColumnMeta::new(ancestor_ident.value.clone(), Some(table))],
                    );
                }
            }
            Expr::Function(func) => func.visit(context)?,
            Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr)
            | Expr::IsJson { expr, .. } => {
                visit_predicate_operand(expr, context)?;
            }
            Expr::AnyOp {
                left,
                compare_op: _,
                right,
                ..
            }
            | Expr::AllOp {
                left,
                compare_op: _,
                right,
            } => {
                visit_predicate_operand(left, context)?;
                // `x = ANY (SELECT ...)` and `x = ANY(ARRAY(SELECT
                // ...))` are predicates like `IN`: the subquery's
                // columns are not outputs here.
                visit_predicate_operand(right, context)?;
            }
            Expr::Between {
                expr,
                negated: _,
                low,
                high,
            } => {
                visit_predicate_operand(expr, context)?;
                visit_predicate_operand(low, context)?;
                visit_predicate_operand(high, context)?;
            }
            Expr::Like {
                negated: _,
                expr,
                pattern,
                escape_char,
                ..
            }
            | Expr::ILike {
                negated: _,
                expr,
                pattern,
                escape_char,
                ..
            }
            | Expr::SimilarTo {
                negated: _,
                expr,
                pattern,
                escape_char,
                ..
            } => {
                visit_predicate_operand(expr, context)?;
                visit_predicate_operand(pattern, context)?;
                if let Some(escape) = escape_char {
                    visit_predicate_operand(escape, context)?;
                }
            }
            Expr::Cast { expr, .. } => {
                visit_operand(expr, context)?;
            }
            Expr::AtTimeZone { timestamp, .. } => {
                visit_operand(timestamp, context)?;
            }
            Expr::Extract {
                field: _,
                syntax: _,
                expr,
            } => {
                visit_operand(expr, context)?;
            }
            Expr::Position { expr, r#in } => {
                visit_operand(expr, context)?;
                visit_operand(r#in, context)?;
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                visit_operand(expr, context)?;
                if let Some(e) = substring_from {
                    visit_operand(e, context)?;
                }
                if let Some(e) = substring_for {
                    visit_operand(e, context)?;
                }
            }
            Expr::Trim {
                expr,
                trim_where: _,
                trim_what,
                ..
            } => {
                visit_operand(expr, context)?;
                if let Some(e) = trim_what {
                    visit_operand(e, context)?;
                }
            }
            Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                visit_operand(expr, context)?;
                visit_operand(overlay_what, context)?;
                visit_operand(overlay_from, context)?;
                if let Some(e) = overlay_for {
                    visit_operand(e, context)?;
                }
            }
            Expr::Collate { expr, .. } => {
                visit_operand(expr, context)?;
            }
            Expr::Nested(expr) => {
                expr.visit(context)?;
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                visit_operand(root, context)?;
                for access_expr in access_chain {
                    match access_expr {
                        AccessExpr::Dot(expr) => visit_operand(expr, context)?,
                        AccessExpr::Subscript(subscript) => match subscript {
                            Subscript::Index { index } => visit_operand(index, context)?,
                            Subscript::Slice {
                                lower_bound,
                                upper_bound,
                                stride,
                            } => {
                                if let Some(lower) = lower_bound {
                                    visit_operand(lower, context)?;
                                }
                                if let Some(upper) = upper_bound {
                                    visit_operand(upper, context)?;
                                }
                                if let Some(stride_expr) = stride {
                                    visit_operand(stride_expr, context)?;
                                }
                            }
                        },
                    }
                }
            }
            Expr::Exists { subquery, .. } => {
                // A predicate, not a projection: the subquery's
                // selected columns are not outputs of the enclosing
                // query, so visit it isolated, as a WHERE clause is.
                visit_isolated(context, |ctx| subquery.visit(ctx))?;
            }
            Expr::GroupingSets(list) | Expr::Cube(list) | Expr::Rollup(list) => {
                for exprs in list {
                    for expr in exprs {
                        visit_operand(expr, context)?;
                    }
                }
            }
            Expr::Tuple(exprs) => {
                for expr in exprs {
                    visit_operand(expr, context)?;
                }
            }
            Expr::Array(array) => {
                for e in &array.elem {
                    visit_operand(e, context)?;
                }
            }
            Expr::JsonAccess { value, path: _ } => {
                visit_operand(value, context)?;
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                visit_predicate_operand(left, context)?;
                visit_predicate_operand(right, context)?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Visit for Function {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match &self.args {
            FunctionArguments::None => {}
            // A function over a subquery (`ARRAY(SELECT ...)`) does
            // not project the subquery's columns into this frame;
            // they would register under their inner names and pool
            // with real outputs. Its tables still count as inputs.
            FunctionArguments::Subquery(query) => {
                if context.pool_subquery_operands() {
                    query.visit(context)?
                } else if context.predicate_operand() {
                    visit_isolated(context, |ctx| query.visit(ctx))?
                } else {
                    // `ARRAY(SELECT id FROM s)` contributes its values to
                    // the enclosing column, like a scalar subquery operand.
                    visit_projection_expr(&Expr::Subquery(query.clone()), context)?
                }
            }
            FunctionArguments::List(arguments) => {
                for arg in &arguments.args {
                    arg.visit(context)?;
                }
                for clause in &arguments.clauses {
                    if let FunctionArgumentClause::Where(predicate) = clause {
                        visit_predicate_operand(predicate, context)?;
                    }
                }
            }
        }
        if let Some(filter) = &self.filter {
            visit_predicate_operand(filter, context)?;
        }
        if let Some(spec) = &self.over {
            spec.visit(context)?;
        }

        Ok(())
    }
}

impl Visit for FunctionArg {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            FunctionArg::Named {
                name: _,
                arg,
                operator: _,
            }
            | FunctionArg::ExprNamed {
                name: _,
                arg,
                operator: _,
            } => arg.visit(context),
            FunctionArg::Unnamed(arg) => arg.visit(context),
        }
    }
}

impl Visit for FunctionArgExpr {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            FunctionArgExpr::Expr(expr) => visit_operand(expr, context),
            _ => Ok(()),
        }
    }
}

impl Visit for WindowType {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            WindowType::WindowSpec(spec) => spec.visit(context),
            WindowType::NamedWindow(..) => Ok(()),
        }
    }
}
impl Visit for WindowSpec {
    fn visit(&self, context: &mut Context) -> Result<()> {
        for expr in &self.partition_by {
            visit_operand(expr, context)?;
        }

        for order in &self.order_by {
            visit_operand(&order.expr, context)?;
        }

        Ok(())
    }
}

impl Visit for Join {
    fn visit(&self, context: &mut Context) -> Result<()> {
        self.relation.visit(context)?;

        let constraint = match &self.join_operator {
            JoinOperator::Join(constraint)
            | JoinOperator::Inner(constraint)
            | JoinOperator::Left(constraint)
            | JoinOperator::LeftOuter(constraint)
            | JoinOperator::Right(constraint)
            | JoinOperator::RightOuter(constraint)
            | JoinOperator::FullOuter(constraint)
            | JoinOperator::CrossJoin(constraint)
            | JoinOperator::Semi(constraint)
            | JoinOperator::LeftSemi(constraint)
            | JoinOperator::RightSemi(constraint)
            | JoinOperator::Anti(constraint)
            | JoinOperator::LeftAnti(constraint)
            | JoinOperator::RightAnti(constraint)
            | JoinOperator::StraightJoin(constraint) => constraint,
            JoinOperator::AsOf {
                match_condition,
                constraint,
            } => {
                // A match condition is a join condition like the ON
                // clause below, so it gets the same withheld frame.
                context.push_frame();
                context.set_pool_subquery_operands();
                match_condition.visit(context)?;
                let frame = context.pop_frame().unwrap();
                collect_withheld(context, frame);
                constraint
            }
            JoinOperator::CrossApply
            | JoinOperator::OuterApply
            | JoinOperator::ArrayJoin
            | JoinOperator::LeftArrayJoin
            | JoinOperator::InnerArrayJoin => return Ok(()),
        };

        if let JoinConstraint::On(expr) = constraint {
            // A join condition is not a FROM item: the columns a
            // subquery inside it selects are not output columns of the
            // query, so a wildcard must not expand them. The condition
            // is visited in its own frame and collected with its
            // columns withheld from wildcard expansion; the ancestry
            // itself carries up, as it does for explicit references.
            context.push_frame();
            context.set_pool_subquery_operands();
            expr.visit(context)?;
            let frame = context.pop_frame().unwrap();
            collect_withheld(context, frame);
        }

        Ok(())
    }
}

/// Collects a popped frame whose columns are not output columns of the
/// enclosing query (a join condition's or UNNEST argument's subquery):
/// its ancestry, dependencies and aliases carry up for explicit
/// references, but every column it holds is withheld from wildcard
/// expansion.
fn collect_withheld(context: &mut Context, mut frame: ContextFrame) {
    frame.withhold_wildcard_columns();
    context.collect_aliases(&frame);
    context.collect(frame);
}

/// Visits the expressions of a wildcard REPLACE modifier: each replaced
/// column's lineage comes from its replacement expression, evaluated
/// against the same FROM clause as the wildcard itself. When the wildcard
/// also renames the replaced column, the descendant is registered under
/// the renamed name.
fn visit_wildcard_replacements(
    context: &mut Context,
    options: &WildcardAdditionalOptions,
) -> Result<()> {
    if let Some(replace) = &options.opt_replace {
        for item in &replace.items {
            let descendant =
                wildcard_replacement_name(options, &item.column_name, context.dialect().as_base());
            context.set_column_context(Some(ColumnMeta::new(descendant, None)));
            // The replacement's lineage comes from its expression,
            // credited to the replaced column set above; a scalar
            // subquery there registers nothing under its inner name.
            visit_operand(&item.expr, context)?;
        }
        context.set_column_context(None);
    }
    Ok(())
}

/// Offers the output columns of each CTE a SELECT's FROM clause names to the
/// current frame, as a derived table offers its own, so that a wildcard over
/// it can expand them. Only a SELECT's FROM frame is consumed by the
/// wildcard, which is why this runs here and not for every table reference:
/// an `UPDATE ... FROM` would otherwise report the CTE's columns as lineage
/// of their own.
fn offer_cte_columns(context: &mut Context, relation: &TableFactor) {
    match relation {
        TableFactor::Table { alias, .. } => {
            let Some(effective_idents) = get_table_name_from_table_factor(relation, context) else {
                return;
            };
            let alias_columns = alias.as_ref().map_or(&[][..], |alias| &alias.columns[..]);
            context.add_cte_columns(
                &effective_idents,
                alias.as_ref().map(|alias| &alias.name),
                alias_columns,
            );
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            offer_cte_columns(context, &table_with_joins.relation);
            for join in &table_with_joins.joins {
                offer_cte_columns(context, &join.relation);
            }
        }
        _ => {}
    }
}

impl Visit for TableWithJoins {
    fn visit(&self, context: &mut Context) -> Result<()> {
        self.relation.visit(context)?;
        for join in &self.joins {
            join.visit(context)?;
        }
        Ok(())
    }
}

fn table_with_joins_relations(table: &TableWithJoins) -> impl Iterator<Item = &TableFactor> {
    std::iter::once(&table.relation).chain(table.joins.iter().map(|join| &join.relation))
}

impl Visit for Select {
    fn visit(&self, context: &mut Context) -> Result<()> {
        // If we're selecting from a single table, that table becomes the default
        if let [t] = self.from.as_slice() {
            if let Some(ident) = get_table_name_from_table_factor(&t.relation, context) {
                let resolved = context.resolve_cte_reference(ident);
                let table = context.table_meta(resolved);
                context.set_table_context(Some(table));
            }
        }

        // The names this SELECT's FROM clause introduces, in scope until the
        // end of the SELECT, even when visiting it fails. A nested query
        // opens its own scope, so it never binds to these.
        let mut names = Vec::new();
        for relation in self.from.iter().flat_map(table_with_joins_relations) {
            collect_correlation_names(relation, context, &mut names);
        }
        let tables_frame = context.with_correlation_names(names, |context| {
            let tables_frame = visit_from(&self.from, context)?;
            visit_select_clauses(self, &tables_frame, context)?;
            Ok(tables_frame)
        })?;

        if let Some(into) = &self.into {
            // MySQL SELECT INTO assigns variables rather than creating tables.
            if !context.dialect().as_base().is::<MySqlDialect>() {
                for target in &into.targets {
                    match target {
                        Expr::Identifier(ident)
                            if ident.quote_style.is_none() && ident.value.starts_with('@') => {}
                        Expr::Identifier(ident) => context.add_output(vec![ident.clone()]),
                        Expr::CompoundIdentifier(idents) => context.add_output(idents.clone()),
                        Expr::Value(ValueWithSpan {
                            value: Value::Placeholder(_),
                            ..
                        }) => {}
                        _ => return Err(anyhow!("SELECT INTO target not implemented: {target}")),
                    }
                }
            }
        }

        context.set_table_context(None);
        context.coalesce(tables_frame);

        Ok(())
    }
}

/// Visits the FROM items of a SELECT and returns the frame holding their
/// tables.
fn visit_from(from: &[TableWithJoins], context: &mut Context) -> Result<ContextFrame> {
    fn visit_item(
        item: &impl Visit,
        relation: &TableFactor,
        withhold: bool,
        context: &mut Context,
    ) -> Result<()> {
        context.push_frame();
        item.visit(context)?;
        offer_cte_columns(context, relation);
        let mut frame = context.pop_frame().unwrap();
        if withhold {
            // The filtering side of a semi or anti join is not in the
            // output, so a wildcard must not expand its columns.
            frame.withhold_wildcard_columns();
        }
        context.collect_aliases(&frame);
        context.collect(frame);
        Ok(())
    }

    context.push_frame();
    for table in from {
        visit_item(&table.relation, &table.relation, false, context)?;
        for join in &table.joins {
            let filtering_right = matches!(
                join.join_operator,
                JoinOperator::Semi(_)
                    | JoinOperator::LeftSemi(_)
                    | JoinOperator::Anti(_)
                    | JoinOperator::LeftAnti(_)
            );
            if matches!(
                join.join_operator,
                JoinOperator::RightSemi(_) | JoinOperator::RightAnti(_)
            ) {
                // The output is the right side alone; everything
                // collected so far is the filtering side.
                context.withhold_current_wildcard_columns();
            }
            visit_item(join, &join.relation, filtering_right, context)?;
        }
    }

    let tables_frame = context.pop_frame().unwrap();
    context.collect_aliases(&tables_frame);
    Ok(tables_frame)
}

/// Appends the names a FROM item introduces for column qualifiers, each with
/// the relation it stands for. An alias stands for itself and hides whatever
/// it renames; an unaliased table stands for its full name (CTE references
/// resolved) under its last name part; an unaliased parenthesized join
/// introduces the names of its members, and an unaliased PIVOT or UNPIVOT
/// those of the table it wraps.
fn collect_correlation_names(
    relation: &TableFactor,
    context: &Context,
    out: &mut Vec<(Ident, Vec<Ident>)>,
) {
    if let Some(alias) = table_factor_alias(relation) {
        out.push((alias.name.clone(), vec![alias.name.clone()]));
        return;
    }
    match relation {
        TableFactor::Table { .. } => {
            if let Some(ident) = get_table_name_from_table_factor(relation, context) {
                let resolved = context.resolve_cte_reference(ident);
                if let Some(last) = resolved.last().cloned() {
                    out.push((last, resolved));
                }
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            for member in table_with_joins_relations(table_with_joins) {
                collect_correlation_names(member, context, out);
            }
        }
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            collect_correlation_names(table, context, out);
        }
        _ => {}
    }
}

fn table_factor_alias(relation: &TableFactor) -> Option<&TableAlias> {
    match relation {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. } => alias.as_ref(),
        _ => None,
    }
}

fn visit_select_clauses(
    select: &Select,
    tables_frame: &ContextFrame,
    context: &mut Context,
) -> Result<()> {
    for projection in &select.projection {
        match projection {
            SelectItem::UnnamedExpr(expr) => {
                match expr {
                    Expr::Identifier(id) => {
                        context.set_column_context(Some(ColumnMeta::new(id.value.clone(), None)))
                    }
                    Expr::CompoundIdentifier(ids) => context.set_column_context(Some(
                        ColumnMeta::new(ids.last().unwrap().value.clone(), None),
                    )),
                    // An unaliased scalar subquery keeps its own output
                    // name when that name is unique in the select list,
                    // as it did when its columns pooled here; otherwise
                    // it gets a generated name so it cannot pool into a
                    // sibling column of the same name.
                    _ if is_scalar_subquery(expr) => {
                        match scalar_subquery_output_name(expr).filter(|name| {
                            select_output_names(select).is_some_and(|names| {
                                names.iter().filter(|n| n.as_deref() == Some(name)).count() == 0
                            }) && select
                                .projection
                                .iter()
                                .filter(|item| {
                                    matches!(item, SelectItem::UnnamedExpr(e)
                                        if scalar_subquery_output_name(e).as_deref()
                                            == Some(name.as_str()))
                                })
                                .count()
                                == 1
                        }) {
                            Some(name) => {
                                context.set_column_context(Some(ColumnMeta::new(name, None)))
                            }
                            None => context.set_unnamed_column_context(),
                        }
                    }
                    _ => context.set_unnamed_column_context(),
                };
                visit_projection_expr(expr, context)?;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                context.set_column_context(Some(ColumnMeta::new(alias.value.clone(), None)));
                visit_projection_expr(expr, context)?;
            }
            SelectItem::Wildcard(options) => {
                context.add_wildcard_lineage(tables_frame, None, options);
                visit_wildcard_replacements(context, options)?;
            }
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => {
                context.add_wildcard_lineage(tables_frame, Some(name), options);
                visit_wildcard_replacements(context, options)?;
            }
            _ => {}
        }
    }

    context.set_column_context(None);

    for clause in [&select.selection, &select.having, &select.qualify]
        .into_iter()
        .flatten()
    {
        visit_isolated(context, |ctx| clause.visit(ctx))?;
    }

    Ok(())
}

impl Visit for SetExpr {
    fn visit(&self, context: &mut Context) -> Result<()> {
        match self {
            SetExpr::Select(select) => select.visit(context),
            SetExpr::Values(values) => {
                // A VALUES position has no name of its own, so a bare
                // scalar subquery there registers under a generated
                // name for its position, shared across rows, as an
                // unaliased expression projection does - not under
                // the subquery's inner column name.
                let mut generated: Vec<Option<ColumnMeta>> = Vec::new();
                for row in &values.rows {
                    for (position, expression) in row.iter().enumerate() {
                        if is_scalar_subquery(expression) {
                            if generated.len() <= position {
                                generated.resize(position + 1, None);
                            }
                            let previous = context.column_context().clone();
                            let outer = match &generated[position] {
                                Some(outer) => outer.clone(),
                                None => {
                                    context.set_unnamed_column_context();
                                    let outer = context.column_context().clone().unwrap();
                                    generated[position] = Some(outer.clone());
                                    outer
                                }
                            };
                            context.set_column_context(Some(outer));
                            let result = visit_projection_expr(expression, context);
                            context.set_column_context(previous);
                            result?;
                        } else {
                            expression.visit(context)?;
                        }
                    }
                }
                Ok(())
            }
            SetExpr::Insert(stmt) => stmt.visit(context),
            SetExpr::Query(q) => q.visit(context),
            SetExpr::SetOperation {
                op: _,
                set_quantifier: _,
                left,
                right,
            } => {
                // Visit each arm in its own frame so FROM aliases from one arm
                // cannot mask physical tables in another arm; `collect` still
                // unions column ancestry and merges dependencies from both.
                for arm in [left.as_ref(), right.as_ref()] {
                    context.push_frame();
                    let result = arm.visit(context);
                    let frame = context.pop_frame().unwrap();
                    context.collect(frame);
                    result?;
                }
                Ok(())
            }
            SetExpr::Table(table) => table.visit(context),
            SetExpr::Update(stmt) => stmt.visit(context),
            SetExpr::Delete(stmt) => stmt.visit(context),
            SetExpr::Merge(stmt) => stmt.visit(context),
        }
    }
}

impl Visit for Query {
    fn visit(&self, context: &mut Context) -> Result<()> {
        if !self.pipe_operators.is_empty() {
            return Err(anyhow!("SQL pipe operators are not supported"));
        }

        let Some(with) = &self.with else {
            // Isolate the query body in its own frame so its FROM aliases do
            // not leak into the enclosing statement (e.g. CTAS/CREATE VIEW
            // targets or INSERT ALL WHEN predicates) or sibling set-op arms.
            context.push_frame();
            let result = self.body.visit(context);
            let frame = context.pop_frame().unwrap();
            context.collect(frame);
            return result;
        };

        // Whether the region this query sits in is the main body -
        // the body frame below may only be promoted back to main if
        // it is. A query nested inside a CTE body keeps the enclosing
        // region's flag: its direct table reads are dependencies of
        // that CTE, not inputs of the statement.
        let enclosing_is_main = context.is_main();

        // Keep `with_frame` on the stack while visiting `self.body` so its
        // CTE definitions and aliases are visible inside this query without
        // ever leaking into the enclosing frame.
        context.push_frame();
        context.unset_frame_to_main_body();
        if let Err(err) = with.visit(context) {
            context.pop_frame();
            return Err(err);
        }

        context.push_frame();
        if enclosing_is_main {
            context.set_frame_to_main_body();
        }
        let body_result = self.body.visit(context);

        let mut body_frame = context.pop_frame().unwrap();
        let with_frame = context.pop_frame().unwrap();

        body_result?;

        // Resolve column lineage and CTE inputs/dependencies within this
        // query's scope before merging `body_frame` into the enclosing frame.
        body_frame.coalesce(&with_frame);
        context.resolve_cte_scope(with_frame, &mut body_frame, with.recursive);
        context.collect(body_frame);

        Ok(())
    }
}

impl Visit for Statement {
    fn visit(&self, context: &mut Context) -> Result<()> {
        context.push_frame();
        match self {
            Statement::Query(query) => query.visit(context)?,
            Statement::Insert(insert) => {
                if let Some(src) = &insert.source {
                    src.visit(context)?;
                }
                // Multi-table inserts (Snowflake/Oracle INSERT ALL and
                // INSERT FIRST) carry their targets in the multi-table
                // clauses, and `insert.table` is empty for them. Collect
                // every clause target as an output.
                for clause in &insert.multi_table_into_clauses {
                    add_multi_table_target(clause, context);
                }
                for when_clause in &insert.multi_table_when_clauses {
                    visit_isolated(context, |ctx| when_clause.condition.visit(ctx))?;
                    for clause in &when_clause.into_clauses {
                        add_multi_table_target(clause, context);
                    }
                }
                if let Some(else_clauses) = &insert.multi_table_else_clause {
                    for clause in else_clauses {
                        add_multi_table_target(clause, context);
                    }
                }
                match &insert.table {
                    TableObject::TableName(name) => {
                        if let Some(idents) =
                            resolve_insert_target_name(name, &insert.columns, context)
                        {
                            context.add_insert_output(idents);
                        }
                    }
                    TableObject::TableFunction(func) => {
                        func.visit(context)?;
                    }
                    TableObject::TableQuery(_) => {}
                }
            }
            Statement::Merge(merge) => {
                if let Some(table_name) = get_table_name_from_table_factor(&merge.table, context) {
                    context.add_output(table_name);
                }
                merge.source.visit(context)?;
                visit_isolated(context, |ctx| merge.on.visit(ctx))?;
                for clause in &merge.clauses {
                    visit_isolated(context, |ctx| {
                        if let Some(predicate) = &clause.predicate {
                            predicate.visit(ctx)?;
                        }
                        match &clause.action {
                            MergeAction::Insert(insert) => {
                                if let MergeInsertKind::Values(values) = &insert.kind {
                                    for row in &values.rows {
                                        for expr in &row.content {
                                            expr.visit(ctx)?;
                                        }
                                    }
                                }
                                if let Some(predicate) = &insert.insert_predicate {
                                    predicate.visit(ctx)?;
                                }
                            }
                            MergeAction::Update(update) => {
                                if let MergeUpdateKind::Set(assignments) = &update.kind {
                                    for assignment in assignments {
                                        assignment.value.visit(ctx)?;
                                    }
                                }
                                if let Some(predicate) = &update.update_predicate {
                                    predicate.visit(ctx)?;
                                }
                                if let Some(predicate) = &update.delete_predicate {
                                    predicate.visit(ctx)?;
                                }
                            }
                            MergeAction::Delete { .. } | MergeAction::DoNothing { .. } => {}
                        }
                        Ok(())
                    })?;
                }
            }
            Statement::CreateTable(ct) => {
                if let Some(query) = &ct.query {
                    query.visit(context)?;
                }
                if let Some(like_table) = &ct.like {
                    match like_table {
                        CreateTableLikeKind::Parenthesized(ctl)
                        | CreateTableLikeKind::Plain(ctl) => {
                            context.add_input(convert_to_idents(&ctl.name))
                        }
                    };
                }
                if let Some(clone) = &ct.clone {
                    context.add_input(convert_to_idents(clone));
                }

                context.add_output(convert_to_idents(&ct.name));
            }
            Statement::CreateView(cv) => {
                cv.query.visit(context)?;
                context.add_output(convert_to_idents(&cv.name));
            }
            Statement::CreateStage {
                name, stage_params, ..
            } => {
                if let Some(url) = &stage_params.url {
                    context.add_non_table_input(vec![Ident::new(url.to_string())], true, true);
                }
                context.add_non_table_output(convert_to_idents(name), false, true);
            }
            Statement::Update(update) => {
                if let Some(name) =
                    get_table_name_from_table_factor(&update.table.relation, context)
                {
                    context.add_output(name);
                }

                for join in &update.table.joins {
                    join.visit(context)?;
                }

                if let Some(
                    UpdateTableFromKind::BeforeSet(tables) | UpdateTableFromKind::AfterSet(tables),
                ) = &update.from
                {
                    for table in tables {
                        table.visit(context)?;
                    }
                }
                for assignment in &update.assignments {
                    assignment.value.visit(context)?;
                }
                if let Some(expr) = &update.selection {
                    visit_isolated(context, |ctx| expr.visit(ctx))?;
                }
            }
            Statement::AlterTable(alter) => {
                for operation in &alter.operations {
                    match operation {
                        AlterTableOperation::SwapWith { table_name } => {
                            // both table names are inputs and outputs of the swap operation
                            context.add_input(convert_to_idents(table_name));
                            context.add_input(convert_to_idents(&alter.name));

                            context.add_output(convert_to_idents(table_name));
                            context.add_output(convert_to_idents(&alter.name));
                        }
                        AlterTableOperation::RenameTable { table_name } => {
                            context.add_input(convert_to_idents(&alter.name));
                            match table_name {
                                RenameTableNameKind::As(new_name)
                                | RenameTableNameKind::To(new_name) => {
                                    context.add_output(convert_to_idents(new_name))
                                }
                            };
                        }
                        _ => context.add_output(convert_to_idents(&alter.name)),
                    }
                }
            }
            Statement::Delete(delete) => {
                let tables = match &delete.from {
                    FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                        tables
                    }
                };

                if delete.tables.is_empty() {
                    for relation in tables.iter().flat_map(table_with_joins_relations) {
                        if let Some(output) = get_table_name_from_table_factor(relation, context) {
                            context.add_output(output);
                        }
                    }
                } else {
                    let existing_inputs = context.inputs.clone();
                    for table in tables {
                        table.visit(context)?;
                    }
                    for table in &delete.tables {
                        context.move_input_to_output(convert_to_idents(table));
                    }
                    context.inputs.extend(existing_inputs);
                }

                if let Some(using) = &delete.using {
                    for table in using {
                        table.visit(context)?;
                    }
                }

                if let Some(expr) = &delete.selection {
                    visit_isolated(context, |ctx| expr.visit(ctx))?;
                }
            }
            Statement::Truncate(truncate) => {
                for table in &truncate.table_names {
                    context.add_output(convert_to_idents(&table.name))
                }
            }
            Statement::Drop { names, .. } => {
                for name in names {
                    context.add_output(convert_to_idents(name))
                }
            }
            Statement::CopyIntoSnowflake {
                kind,
                into,
                from_obj,
                from_query,
                ..
            } => match kind {
                CopyIntoSnowflakeKind::Table => {
                    context.add_output(convert_to_idents(into));
                    if let Some(from_object) = from_obj {
                        context.add_non_table_input(
                            convert_copy_location_to_idents(from_object),
                            true,
                            true,
                        );
                    }
                }
                CopyIntoSnowflakeKind::Location => {
                    context.add_non_table_output(convert_copy_location_to_idents(into), true, true);
                    if let Some(from_object) = from_obj {
                        context.add_input(convert_to_idents(from_object));
                    }
                    if let Some(query) = from_query {
                        query.visit(context)?;
                    }
                }
            },
            Statement::Use(use_enum) => {
                // We expect either one id (USE [...] foo;) or two ids (USE [...] foo.bar;)
                // No arm of this match may return early: the frame pushed
                // for the statement is popped by the common tail below,
                // and returning here would leave it on the stack for the
                // rest of the script.
                let (first_id, second_id) = match use_enum {
                    Use::Catalog(object_name)
                    | Use::Schema(object_name)
                    | Use::Database(object_name)
                    | Use::Object(object_name) => extract_up_to_two_ident_values(object_name),
                    _ => (None, None),
                };

                // Two ids are present, set db and schema
                if first_id.is_some() && second_id.is_some() {
                    context.set_default_database(first_id);
                    context.set_default_schema(second_id);
                } else if first_id.is_some() {
                    // One id is present, each dialect can work differently
                    match use_enum {
                        Use::Catalog(_) => {
                            context.set_default_database(first_id); // Databricks specific
                        }
                        Use::Schema(_) => {
                            context.set_default_schema(first_id); // Snowflake specific
                        }
                        Use::Database(_) => {
                            if context.dialect().as_base().is::<DatabricksDialect>() {
                                // Databricks treats DATABASE as alias for SCHEMA
                                context.set_default_schema(first_id);
                            } else {
                                context.set_default_database(first_id); // Snowflake specific
                            }
                        }
                        Use::Object(_) => {
                            if context.dialect().as_base().is::<DatabricksDialect>() {
                                // Databricks treats single id with no keyword as SCHEMA
                                context.set_default_schema(first_id);
                            } else {
                                context.set_default_database(first_id);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }

        let frame = context.pop_frame().unwrap();
        if context.is_main() {
            context.collect_inputs(&frame);
        }
        context.collect(frame);

        Ok(())
    }
}

impl Visit for Table {
    fn visit(&self, context: &mut Context) -> Result<()> {
        // `TABLE c` reads CTE `c` when one is in scope, as `FROM c` does: in
        // the main body it marks the CTE as used, and in another CTE's body it
        // records a dependency that `adjust_cte_dependencies` resolves. A
        // schema-qualified `TABLE s.c` names a table, never a CTE, and keeps
        // its schema.
        if let Some(name) = &self.table_name {
            let idents: Vec<Ident> = self
                .schema_name
                .iter()
                .chain(std::iter::once(name))
                .map(|part| Ident::new(part.to_string()))
                .collect();
            match context.cte_named_by(&idents) {
                Some(cte) if context.is_main() => context.mark_table_as_used(&cte),
                Some(_) => context.add_table_dependency(idents),
                None => context.add_input(idents),
            }
        }
        Ok(())
    }
}

// --- Utils ---

/// Whether an output name has the generated form (`_0`, `_1`, ...) that
/// unaliased expression outputs are registered under.
fn is_generated_output_name(name: &Option<String>) -> bool {
    matches!(name, Some(name) if generated_column_index(name).is_some())
}

/// Renames a derived table's output columns according to a column alias
/// list (`AS d(x, y)`), which binds by position: the first alias renames
/// the subquery's first output column, and so on. Outputs that carry no
/// lineage of their own - a constant, say - occupy a position without
/// appearing in the frame, so positions are taken from the subquery's
/// projection list rather than from the frame's keys.
fn apply_column_alias_list(
    frame: &mut ContextFrame,
    subquery: &Query,
    columns: &[TableAliasColumnDef],
) -> bool {
    let Some(names) = derived_output_names(subquery) else {
        return false;
    };

    // A real output column named like a generated one (`_0`, `_1`, ...)
    // pools into one frame entry with an unaliased expression's entry
    // when the generated counter reaches its name, and the pooled entry
    // cannot be attributed to either position. That endangers the list
    // only when one side of such a collision is a position the list
    // binds and the other side exists anywhere in the body: a
    // generated-pattern name in the list's range together with an
    // unnamed position anywhere, or an unnamed position in the range
    // together with a generated-pattern name anywhere. A collision
    // entirely beyond the range leaves the bound positions untouched.
    let range = names.len().min(columns.len());
    if (names[..range].iter().any(is_generated_output_name)
        && names.iter().any(|name| name.is_none()))
        || (names[..range].iter().any(|name| name.is_none())
            && names.iter().any(is_generated_output_name))
    {
        return false;
    }

    // A name that covers several positions in the list's range can only
    // be split between them when the frame holds an entry per position;
    // two projections of one column name are registered as a single
    // entry, and there is then no sound way to say which ancestors
    // belong to which alias.
    let mut positions_by_name: HashMap<&str, usize> = HashMap::new();
    for name in names.iter().take(columns.len()).flatten() {
        *positions_by_name.entry(name.as_str()).or_default() += 1;
    }
    for (name, positions) in &positions_by_name {
        if *positions > 1 {
            let entries = frame
                .column_ancestry
                .keys()
                .filter(|column| column.name == *name)
                .count();
            if entries < *positions {
                return false;
            }
        }
    }

    let mut entries: Vec<_> = frame.column_ancestry.drain().collect();
    let mut renamed: HashSet<usize> = HashSet::new();
    for (position, alias) in columns.iter().enumerate() {
        let Some(Some(output_name)) = names.get(position) else {
            continue;
        };
        for (index, (column, _)) in entries.iter_mut().enumerate() {
            if !renamed.contains(&index) && &column.name == output_name {
                *column = ColumnMeta::new(alias.name.value.clone(), column.origin.clone());
                renamed.insert(index);
                break;
            }
        }
    }
    // A position whose projection is an unaliased expression is keyed in
    // the frame under a generated name (`_0`, `_1`, ...) rather than an
    // output name, so the loop above cannot bind it.
    // The entries such positions leave are exactly the unrenamed,
    // origin-less entries whose names are not output names of the body.
    // Generated entries are registered in projection order, so when
    // every candidate is generated and their count equals the number of
    // unnamed positions in the list's range - which also rules out a
    // lineage-less position, like a constant, shifting the alignment -
    // they correspond to those positions in order and rename the same
    // way; a lone candidate for a lone unnamed position binds by
    // elimination whatever its key. When the candidates are fewer than
    // the unnamed positions and no unnamed position lies beyond the
    // list's range, every candidate belongs to a renamed position but
    // cannot be attributed to one of them, so the entries are dropped
    // rather than reported under names the query does not output.
    let unnamed_positions: Vec<usize> = (0..columns.len())
        .filter(|&position| matches!(names.get(position), Some(None)))
        .collect();
    let mut dropped: HashSet<usize> = HashSet::new();
    if !unnamed_positions.is_empty() {
        let known_names: HashSet<&str> = names.iter().flatten().map(String::as_str).collect();
        let mut candidates: Vec<usize> = entries
            .iter()
            .enumerate()
            .filter(|(index, (column, _))| {
                !renamed.contains(index)
                    && column.origin.is_none()
                    && !known_names.contains(column.name.as_str())
            })
            .map(|(index, _)| index)
            .collect();
        if candidates.len() == unnamed_positions.len()
            && candidates
                .iter()
                .all(|&index| generated_column_index(&entries[index].0.name).is_some())
        {
            candidates.sort_by_key(|&index| generated_column_index(&entries[index].0.name));
            for (index, position) in candidates.into_iter().zip(&unnamed_positions) {
                let origin = entries[index].0.origin.clone();
                entries[index].0 = ColumnMeta::new(columns[*position].name.value.clone(), origin);
                renamed.insert(index);
            }
        } else if candidates.len() == 1 && unnamed_positions.len() == 1 {
            let index = candidates[0];
            let origin = entries[index].0.origin.clone();
            entries[index].0 =
                ColumnMeta::new(columns[unnamed_positions[0]].name.value.clone(), origin);
            renamed.insert(index);
        } else if candidates.len() < unnamed_positions.len()
            && !names.iter().skip(columns.len()).any(|name| name.is_none())
        {
            dropped.extend(candidates);
        }
    }
    // A positional rename can land on a name another output column
    // already carries; merge the ancestry sets then, as the insertion
    // path in Context does, instead of letting one overwrite the other.
    for (index, (column, ancestors)) in entries.into_iter().enumerate() {
        if dropped.contains(&index) {
            continue;
        }
        frame
            .column_ancestry
            .entry(column)
            .or_default()
            .extend(ancestors);
    }
    true
}

/// The output column names of each branch of a set operation, in
/// order, or None when some branch's names cannot be known.
fn set_operation_branch_names(body: &SetExpr) -> Option<Vec<Vec<Option<String>>>> {
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            let mut branches = set_operation_branch_names(left)?;
            branches.extend(set_operation_branch_names(right)?);
            Some(branches)
        }
        SetExpr::Select(select) => select_output_names(select).map(|names| vec![names]),
        SetExpr::Query(query) => set_operation_branch_names(&query.body),
        _ => None,
    }
}

/// Folds a set operation's branch columns onto the left branch's names
/// by position, in place: a set operation's output columns are named by
/// its left branch, so the other branches' columns are those same
/// outputs, not extra columns of their own. Returns false when the
/// query is a set operation but the fold cannot be done positionally -
/// some branch's output names cannot be known, the branches disagree
/// on arity, or a name changes position between branches - the caller
/// then offers nothing, rather than names the query does not output.
fn fold_set_operation_columns(frame: &mut ContextFrame, query: &Query) -> bool {
    fn body_is_set_operation(body: &SetExpr) -> bool {
        match body {
            SetExpr::SetOperation { .. } => true,
            SetExpr::Query(query) => body_is_set_operation(&query.body),
            _ => false,
        }
    }

    if !body_is_set_operation(&query.body) {
        return true;
    }
    let Some(branches) = set_operation_branch_names(&query.body) else {
        return false;
    };
    let left = &branches[0];
    // Renaming by name in the pooled frame is the positional fold only
    // when each name sits at one position across all branches. A name
    // that moves position between branches (SELECT a, b ... UNION ALL
    // SELECT b, a ...) would pool one position's ancestors under another
    // position's output name, and a branch of a different arity, or an
    // unnamed position anywhere, leaves positions the fold cannot
    // attribute - return false for those shapes too, so the caller
    // offers nothing rather than scrambled lineage.
    let mut position_of: HashMap<&str, usize> = HashMap::new();
    for branch in &branches {
        if branch.len() != left.len() {
            return false;
        }
        for (position, name) in branch.iter().enumerate() {
            let Some(name) = name else {
                return false;
            };
            match position_of.get(name.as_str()) {
                Some(&existing) if existing != position => return false,
                Some(_) => {}
                None => {
                    position_of.insert(name.as_str(), position);
                }
            }
        }
    }
    let mut entries: Vec<_> = frame.column_ancestry.drain().collect();
    for branch in &branches[1..] {
        for (position, name) in branch.iter().enumerate() {
            let (Some(right_name), Some(Some(left_name))) = (name, left.get(position)) else {
                continue;
            };
            if right_name == left_name {
                continue;
            }
            for (column, _) in entries.iter_mut() {
                if &column.name == right_name {
                    *column = ColumnMeta::new(left_name.clone(), column.origin.clone());
                }
            }
        }
    }
    for (column, ancestors) in entries {
        frame
            .column_ancestry
            .entry(column)
            .or_default()
            .extend(ancestors);
    }
    true
}

/// The single output name of a scalar subquery, when it is known.
fn scalar_subquery_output_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Subquery(query) => match derived_output_names(query)?.as_slice() {
            [Some(name)] => Some(name.clone()),
            _ => None,
        },
        Expr::Nested(inner) => scalar_subquery_output_name(inner),
        _ => None,
    }
}

/// The output column names of a query in projection order, or None when
/// they cannot be determined statically - a wildcard projection expands to
/// an unknown number of columns, which breaks positional alignment. A
/// single name is None when that projection's output name is not knowable
/// here (a bare expression is registered under a generated name), but its
/// position still counts.
fn derived_output_names(query: &Query) -> Option<Vec<Option<String>>> {
    fn body_names(body: &SetExpr) -> Option<Vec<Option<String>>> {
        match body {
            SetExpr::Select(select) => select_output_names(select),
            SetExpr::Query(query) => body_names(&query.body),
            SetExpr::SetOperation { left, .. } => body_names(left),
            _ => None,
        }
    }

    body_names(&query.body)
}

/// The output column names of a single SELECT in projection order;
/// see [`derived_output_names`] for what a None entry or a None
/// result means.
fn select_output_names(select: &Select) -> Option<Vec<Option<String>>> {
    let mut names = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => names.push(Some(alias.value.clone())),
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                names.push(Some(ident.value.clone()))
            }
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(idents)) => {
                names.push(idents.last().map(|ident| ident.value.clone()))
            }
            SelectItem::UnnamedExpr(_) => names.push(None),
            // A wildcard, or one expression aliased to several
            // columns, expands to an unknown number of outputs.
            SelectItem::Wildcard(_)
            | SelectItem::QualifiedWildcard(..)
            | SelectItem::ExprWithAliases { .. } => return None,
        }
    }
    Some(names)
}

/// Visits a predicate or action clause in a temporary frame so subqueries
/// contribute table inputs/dependencies without leaking projected columns or
/// local aliases into the enclosing frame.
fn visit_isolated(context: &mut Context, f: impl FnOnce(&mut Context) -> Result<()>) -> Result<()> {
    context.push_frame();
    let result = f(context);
    let frame = context.pop_frame().unwrap();
    context.collect_dependencies(frame);
    result
}

/// Register one multi-table insert clause target (an INTO clause of a
/// Snowflake/Oracle INSERT ALL or INSERT FIRST) as an output.
fn add_multi_table_target(clause: &MultiTableInsertIntoClause, context: &mut Context) {
    if let Some(idents) = resolve_effective_table_name(&clause.table_name, &None, context) {
        context.add_insert_output(idents);
    }
}

/// Resolve the effective name of a regular INSERT target. Databricks and
/// SQL Server also accept IDENTIFIER('db.schema.t') as the target, but
/// sqlparser parses that as the bare name IDENTIFIER with the string
/// landing in the statement's column list, so recover the real name from
/// there when the shape matches exactly: a single-part `identifier` name
/// and one single-quoted pseudo-column. A real table named `identifier`
/// with a genuine column list has unquoted columns and is unaffected.
fn resolve_insert_target_name(
    name: &ObjectName,
    columns: &[ObjectName],
    context: &Context,
) -> Option<Vec<Ident>> {
    let dialect = context.dialect().as_base();
    let is_mssql_or_databricks = dialect.is::<DatabricksDialect>() || dialect.is::<MsSqlDialect>();
    let is_bare_identifier = is_mssql_or_databricks
        && matches!(
            name.0.as_slice(),
            [ObjectNamePart::Identifier(part)] if part.value.eq_ignore_ascii_case("identifier")
        );
    if is_bare_identifier && !columns.is_empty() {
        // The target carries something in its column list. For an
        // IDENTIFIER(...) target that is the call's argument, spilled
        // here by sqlparser; a single-quoted string is the one
        // argument form that resolves to a table name.
        let pseudo_column = match columns {
            [column] => match column.0.as_slice() {
                [ObjectNamePart::Identifier(part)] if part.quote_style == Some('\'') => {
                    Some(part.value.as_str())
                }
                _ => None,
            },
            _ => None,
        };
        if let Some(value) = pseudo_column {
            let resolved = parse_identifier_string(value, dialect);
            return (!is_blank_idents(&resolved)).then_some(resolved);
        }
        // Any other argument form - quoted parts, a variable, several
        // values - cannot be resolved, and then the target is an
        // IDENTIFIER(...) call, not a table called `identifier`: emit
        // no output rather than a phantom IDENTIFIER one. A list of
        // plain column names, on the other hand, belongs to a genuine
        // table called `identifier` and falls through.
        if !columns.iter().all(is_plain_column_name) {
            return None;
        }
    }
    resolve_effective_table_name(name, &None, context)
}

/// Whether an insert column is a plain column name, as opposed to an
/// IDENTIFIER(...) argument that sqlparser spilled into the column
/// list: one unquoted, bracket-quoted or backtick-quoted identifier.
fn is_plain_column_name(column: &ObjectName) -> bool {
    matches!(
        column.0.as_slice(),
        [ObjectNamePart::Identifier(part)]
            if matches!(part.quote_style, None | Some('[') | Some('`'))
    )
}

fn get_table_name_from_table_factor(table: &TableFactor, context: &Context) -> Option<Vec<Ident>> {
    if let TableFactor::Table { name, args, .. } = table {
        resolve_effective_table_name(name, args, context)
    } else {
        None
    }
}

fn resolve_effective_table_name(
    name: &ObjectName,
    args: &Option<TableFunctionArgs>,
    context: &Context,
) -> Option<Vec<Ident>> {
    let dialect = context.dialect().as_base();
    let idents = if dialect.is::<DatabricksDialect>() || dialect.is::<MsSqlDialect>() {
        let is_identifier_function = matches!(
            name.0.as_slice(),
            [ObjectNamePart::Identifier(ident)] if ident.value.eq_ignore_ascii_case("identifier")
        );
        if is_identifier_function {
            if let Some(args) = args {
                if args.args.len() != 1 {
                    return None;
                }
                identifier_function_arg(&args.args, dialect)?
            } else {
                // With no arguments this is a plain table named `identifier`.
                convert_to_idents(name)
            }
        } else {
            convert_to_idents(name)
        }
    } else if dialect.is::<SnowflakeDialect>() {
        match name.0.first()? {
            ObjectNamePart::Function(f) if f.name.value.eq_ignore_ascii_case("identifier") => {
                identifier_function_arg(&f.args, dialect)?
            }
            _ => convert_to_idents(name),
        }
    } else {
        convert_to_idents(name)
    };

    // A zero-length name (e.g. `""` or the empty placeholder multi-table
    // inserts leave on `insert.table`) names nothing; whitespace-only quoted
    // identifiers such as `" "` remain valid table names (e.g. in PostgreSQL).
    (!is_empty_idents(&idents)).then_some(idents)
}

fn is_empty_idents(idents: &[Ident]) -> bool {
    idents.is_empty() || matches!(idents, [ident] if ident.value.is_empty())
}

fn is_blank_idents(idents: &[Ident]) -> bool {
    idents.is_empty() || matches!(idents, [ident] if ident.value.trim().is_empty())
}

fn identifier_function_arg(args: &[FunctionArg], dialect: &dyn Dialect) -> Option<Vec<Ident>> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = args.first()? else {
        return None;
    };
    match expr {
        Expr::Identifier(ident) => Some(vec![ident.clone()]),
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(ident),
            ..
        }) => {
            let resolved = parse_identifier_string(ident, dialect);
            (!is_blank_idents(&resolved)).then_some(resolved)
        }
        _ => None,
    }
}

/// The string argument of IDENTIFIER(...) is itself an object name:
/// IDENTIFIER('db.schema.t1') refers to table t1 in db.schema, not to a
/// table literally named "db.schema.t1". Parse it with the statement's
/// dialect so quoted components keep their quoting and case. A string that
/// does not parse as one complete object name keeps the historical
/// treatment of the whole string as a single identifier.
fn parse_identifier_string(value: &str, dialect: &dyn Dialect) -> Vec<Ident> {
    let parsed = (|| {
        let mut parser = Parser::new(dialect).try_with_sql(value).ok()?;
        let name = parser.parse_object_name(false).ok()?;
        let fully_consumed = parser.peek_token().token == Token::EOF;
        let all_identifiers = name
            .0
            .iter()
            .all(|part| matches!(part, ObjectNamePart::Identifier(_)));
        if fully_consumed && all_identifiers && !name.0.is_empty() {
            Some(convert_to_idents(&name))
        } else {
            None
        }
    })();
    parsed.unwrap_or_else(|| vec![Ident::new(value.to_string())])
}

fn convert_copy_location_to_idents(object_name: &ObjectName) -> Vec<Ident> {
    let location = object_name.to_string();
    if location.contains("gcs://") || location.contains("s3://") || location.contains("azure://") {
        vec![Ident::new(location.replace(['\"', '\''], ""))]
    } else {
        convert_to_idents(object_name)
    }
}

fn convert_to_idents(object_name: &ObjectName) -> Vec<Ident> {
    object_name
        .0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => ident.clone(),
            ObjectNamePart::Function(f) => f.name.clone(),
        })
        .collect()
}

pub fn extract_up_to_two_ident_values(
    object_name: &ObjectName,
) -> (Option<String>, Option<String>) {
    let idents = convert_to_idents(object_name);
    let mut idents_iter = idents.iter();

    let first_value = idents_iter.next().map(|ident| ident.value.clone());
    let second_value = idents_iter.next().map(|ident| ident.value.clone());

    (first_value, second_value)
}

#[test]
fn test_extract_up_to_two_ident_values_one_ident() {
    let object_name = ObjectName::from(vec![Ident::new("first")]);
    assert_eq!(
        extract_up_to_two_ident_values(&object_name),
        (Some("first".to_string()), None)
    );
}

#[test]
fn test_extract_up_to_two_ident_values_one_ident_with_quotes() {
    let object_name = ObjectName::from(vec![Ident::with_quote('`', "first")]);
    assert_eq!(
        extract_up_to_two_ident_values(&object_name),
        (Some("first".to_string()), None)
    );
}

#[test]
fn test_extract_up_to_two_ident_values_two_idents() {
    let object_name = ObjectName::from(vec![Ident::new("first"), Ident::with_quote('`', "second")]);
    assert_eq!(
        extract_up_to_two_ident_values(&object_name),
        (Some("first".to_string()), Some("second".to_string()))
    );
}

#[test]
fn test_extract_up_to_two_ident_values_three_idents() {
    let object_name = ObjectName::from(vec![
        Ident::new("first"),
        Ident::with_quote('`', "second"),
        Ident::new("third"),
    ]);
    assert_eq!(
        extract_up_to_two_ident_values(&object_name),
        (Some("first".to_string()), Some("second".to_string()))
    );
}

#[test]
fn test_extract_up_to_two_ident_values_empty_idents() {
    let object_name = ObjectName(vec![]);
    assert_eq!(extract_up_to_two_ident_values(&object_name), (None, None));
}
