/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationDef;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationRef;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;

/**
 * Traverses LogicalPlan and collects dependencies between the expressions and operations used
 * within the plan.
 */
@Slf4j
public class ExpressionDependencyCollector {
  private static final VisitorFactory visitorFactory = new VisitorFactory();

  static void collect(ColumnLevelLineageContext context, LogicalPlan plan) {
    Map<Long, CTERelationDef> cteDefinitions = collectCteDefinitions(plan);
    plan.foreach(
        operator -> {
          CustomCollectorsUtils.collectExpressionDependencies(context, operator);
          collectFromOperator(context.getBuilder(), operator);
          if (operator instanceof CTERelationRef) {
            collectFromCteReference(
                context.getBuilder(), (CTERelationRef) operator, cteDefinitions);
          }
          return scala.runtime.BoxedUnit.UNIT;
        });
  }

  public static void collectFromOperator(ColumnLevelLineageBuilder builder, LogicalPlan operator) {
    visitorFactory.operatorVisitors().stream()
        .filter(collector -> collector.isDefinedAt(operator))
        .forEach(collector -> collector.apply(operator, builder));
  }

  private static Map<Long, CTERelationDef> collectCteDefinitions(LogicalPlan plan) {
    Map<Long, CTERelationDef> definitions = new HashMap<>();
    plan.foreach(
        operator -> {
          if (operator instanceof CTERelationDef) {
            CTERelationDef definition = (CTERelationDef) operator;
            definitions.put(definition.id(), definition);
          }
          return scala.runtime.BoxedUnit.UNIT;
        });
    return definitions;
  }

  /**
   * A CTE referenced more than once is not inlined by Spark: it stays in the plan as a {@link
   * CTERelationDef} under a {@code WithCTE}, and every use is a {@link CTERelationRef}. A reference
   * may carry fresh expression ids, so its output attributes are linked to the output attributes of
   * the definition with the same id, by position.
   */
  private static void collectFromCteReference(
      ColumnLevelLineageBuilder builder,
      CTERelationRef reference,
      Map<Long, CTERelationDef> cteDefinitions) {
    CTERelationDef definition = cteDefinitions.get(reference.cteId());
    if (definition == null) {
      log.debug("No CTE definition found for CTE reference with id {}", reference.cteId());
      return;
    }

    List<Attribute> referenceOutput = ScalaConversionUtils.fromSeq(reference.output());
    List<Attribute> definitionOutput = ScalaConversionUtils.fromSeq(definition.output());
    int size = Math.min(referenceOutput.size(), definitionOutput.size());
    for (int i = 0; i < size; i++) {
      Attribute referenceAttribute = referenceOutput.get(i);
      Attribute definitionAttribute = definitionOutput.get(i);
      builder.addDependency(
          referenceAttribute.exprId(),
          definitionAttribute.exprId(),
          referenceAttribute.name(),
          TransformationInfo.identity());
    }
  }
}
