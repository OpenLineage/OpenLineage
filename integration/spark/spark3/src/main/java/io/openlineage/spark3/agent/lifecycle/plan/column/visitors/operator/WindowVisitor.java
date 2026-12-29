/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.util.ReflectionUtils;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark3.agent.lifecycle.plan.column.ExpressionTraverser;
import java.util.List;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Window;
import scala.collection.Seq;

/**
 * Extracts expression dependencies from a Window operator in {@link LogicalPlan}. Example query:
 *
 * <pre>{@code
 * SELECT id,
 *        amount,
 *        SUM(amount) OVER (PARTITION BY id ORDER BY ts) AS running_total
 * FROM payments;
 * }</pre>
 */
public class WindowVisitor implements OperatorVisitor {
  @Override
  public boolean isDefinedAt(LogicalPlan operator) {
    return operator instanceof Window;
  }

  @Override
  public void apply(LogicalPlan operator, ColumnLevelLineageBuilder builder) {
    namedExpressions((Window) operator).stream()
        // a column that the operator only passes through keeps its id
        .filter(e -> !(e instanceof AttributeReference))
        .forEach(
            e ->
                ExpressionTraverser.of(
                        (Expression) e,
                        e.exprId(),
                        e.qualifiedName(),
                        TransformationInfo.identity(((Expression) e).sql()),
                        builder)
                    .traverse());
  }

  /**
   * On Databricks, {@code windowExpressions} holds bare {@code WindowExpression}s, which are not
   * {@link NamedExpression}s. The named ones are in {@code projectList}, a member that does not
   * exist in open source Spark, next to the columns that the operator passes through.
   */
  private static List<NamedExpression> namedExpressions(Window window) {
    return ReflectionUtils.tryExecuteMethod(window, "projectList")
        .map(projectList -> (Seq<NamedExpression>) projectList)
        .map(ScalaConversionUtils::fromSeq)
        .orElseGet(() -> ScalaConversionUtils.fromSeq(window.windowExpressions()));
  }
}
