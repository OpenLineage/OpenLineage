/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import static io.openlineage.client.utils.TransformationInfo.Subtypes.SORT;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark3.agent.lifecycle.plan.column.ExpressionTraverser;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Sort;

/**
 * Extracts expression dependencies from a Sort operator in {@link LogicalPlan}. Example query:
 *
 * <pre>{@code
 * SELECT name, salary
 * FROM employees
 * ORDER BY salary DESC;
 * }</pre>
 */
public class SortVisitor implements OperatorVisitor {
  @Override
  public boolean isDefinedAt(LogicalPlan operator) {
    return operator instanceof Sort;
  }

  @Override
  public void apply(LogicalPlan operator, ColumnLevelLineageBuilder builder) {
    Sort sort = (Sort) operator;
    List<SortOrder> sortOrders = ScalaConversionUtils.fromSeq(sort.order());
    String description =
        ScalaConversionUtils.fromSeq(sort.outputOrdering()).stream()
            .map(SortOrder::sql)
            .collect(Collectors.joining(";"));
    String outputExpressionString = String.format("SORT BY %s", description);
    ExprId exprId = NamedExpression.newExprId();
    if (builder.isDescriptionsEnabled() && !sortOrders.isEmpty()) {
      List<ExpressionTemplate.Segment> segments = new ArrayList<>(sortOrders.size() * 2);
      segments.add(new ExpressionTemplate.Text("SORT BY "));
      List<ExprId> sortExprIds = new ArrayList<>(sortOrders.size());
      for (int i = 0; i < sortOrders.size(); i++) {
        if (i > 0) {
          segments.add(new ExpressionTemplate.Text(", "));
        }
        SortOrder order = sortOrders.get(i);
        ExprId sortExprId = NamedExpression.newExprId();
        sortExprIds.add(sortExprId);
        segments.add(new ExpressionTemplate.Ref(sortExprId, order.sql()));
      }
      builder.addDatasetDependency(exprId, outputExpressionString, ExpressionTemplate.of(segments));
      for (int i = 0; i < sortOrders.size(); i++) {
        SortOrder order = sortOrders.get(i);
        ExprId sortExprId = sortExprIds.get(i);
        TransformationInfo sortInfo = TransformationInfo.indirect(SORT, order.sql());
        builder.addDependency(
            exprId,
            sortExprId,
            order.sql(),
            sortInfo,
            ExpressionTemplate.ref(sortExprId, order.sql()));
        ExpressionTraverser.of(order, sortExprId, order.sql(), sortInfo, builder).traverse();
      }
    } else {
      builder.addDatasetDependency(exprId, outputExpressionString);
      sortOrders.forEach(
          e ->
              ExpressionTraverser.of(
                      e, exprId, e.sql(), TransformationInfo.indirect(SORT, e.sql()), builder)
                  .traverse());
    }
  }
}
