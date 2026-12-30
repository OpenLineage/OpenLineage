/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeAction;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;

/**
 * Collects column lineage of a Delta MERGE. The open source and the Databricks commands are
 * different classes, but both are made of a target, a source and {@link DeltaMergeAction}s.
 */
public class DeltaMergeLineageCollector {

  private DeltaMergeLineageCollector() {}

  /**
   * The target relation is both read and written. Output columns get expression ids of their own,
   * so that a target column read by an assignment is an input like the columns of the source.
   */
  public static void collectOutputs(ColumnLevelLineageContext context, LogicalPlan target) {
    ScalaConversionUtils.<Attribute>fromSeq(target.output())
        .forEach(
            column -> context.getBuilder().addOutput(NamedExpression.newExprId(), column.name()));
  }

  /** Target columns are inputs only when an assignment reads them. */
  public static void collectInputs(
      ColumnLevelLineageContext context,
      LogicalPlan target,
      LogicalPlan source,
      Stream<Expression> mergeActions) {
    InputFieldsCollector.collect(context, target);

    Set<ExprId> readByAssignments =
        assignments(context, mergeActions)
            .flatMap(
                action ->
                    ScalaConversionUtils.<Attribute>fromSeq(action.child().references().toSeq())
                        .stream())
            .map(Attribute::exprId)
            .collect(Collectors.toSet());
    context.getBuilder().getInputs().keySet().retainAll(readByAssignments);

    InputFieldsCollector.collect(context, source);
  }

  public static void collectExpressionDependencies(
      ColumnLevelLineageContext context, LogicalPlan source, Stream<Expression> mergeActions) {
    ColumnLevelLineageUtils.collectInputsAndExpressionDependencies(context, source);

    ColumnLevelLineageBuilder builder = context.getBuilder();
    assignments(context, mergeActions)
        .forEach(
            action -> {
              String column = action.targetColNameParts().mkString();
              ExpressionTraverser.of(
                      action.child(),
                      builder.getOutputExprIdByFieldName(column).get(),
                      column,
                      TransformationInfo.identity(describe(builder, action.child())),
                      builder)
                  .traverse();
            });
  }

  private static Stream<DeltaMergeAction> assignments(
      ColumnLevelLineageContext context, Stream<Expression> mergeActions) {
    return mergeActions
        .filter(action -> action instanceof DeltaMergeAction)
        .map(action -> (DeltaMergeAction) action)
        .filter(
            action ->
                context
                    .getBuilder()
                    .getOutputExprIdByFieldName(action.targetColNameParts().mkString())
                    .isPresent());
  }

  /** A column computed by the source is described by the expression that computes it. */
  private static String describe(ColumnLevelLineageBuilder builder, Expression value) {
    Optional<String> sourceExpression =
        value instanceof AttributeReference
            ? builder.getOutputExpressionByExprId(((AttributeReference) value).exprId())
            : Optional.empty();
    return sourceExpression.orElseGet(value::sql);
  }
}
