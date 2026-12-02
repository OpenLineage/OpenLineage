/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.util.ReflectionUtils;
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
 * Links CTE references to their definitions. A CTE referenced more than once is not inlined by
 * Spark: it stays in the plan as a {@link CTERelationDef} under a {@code WithCTE}, and every use is
 * a {@link CTERelationRef}. A reference may carry fresh expression ids, so its output attributes
 * are linked to the output attributes of the definition with the same id, by position.
 *
 * <p>{@link CTERelationDef} and {@link CTERelationRef} were added in Spark 3.2 (SPARK-36447), but
 * this module also runs on Spark 3.1. Code here must only touch them after checking {@link
 * #AVAILABLE}, and must not pass them where a supertype is expected, which could make the JVM load
 * them when it verifies this class.
 */
@Slf4j
final class CteRelations {

  static final boolean AVAILABLE =
      ReflectionUtils.hasClasses(
          "org.apache.spark.sql.catalyst.plans.logical.CTERelationDef",
          "org.apache.spark.sql.catalyst.plans.logical.CTERelationRef");

  private CteRelations() {}

  static boolean isReference(LogicalPlan node) {
    return AVAILABLE && node instanceof CTERelationRef;
  }

  static void linkReferencesToDefinitions(ColumnLevelLineageBuilder builder, LogicalPlan plan) {
    if (!AVAILABLE) {
      return;
    }

    Map<Long, CTERelationDef> definitions = new HashMap<>();
    plan.foreach(
        operator -> {
          if (operator instanceof CTERelationDef) {
            CTERelationDef definition = (CTERelationDef) operator;
            definitions.put(definition.id(), definition);
          }
          return scala.runtime.BoxedUnit.UNIT;
        });
    if (definitions.isEmpty()) {
      return;
    }

    plan.foreach(
        operator -> {
          if (operator instanceof CTERelationRef) {
            link(builder, (CTERelationRef) operator, definitions);
          }
          return scala.runtime.BoxedUnit.UNIT;
        });
  }

  private static void link(
      ColumnLevelLineageBuilder builder,
      CTERelationRef reference,
      Map<Long, CTERelationDef> definitions) {
    CTERelationDef definition = definitions.get(reference.cteId());
    if (definition == null) {
      log.debug("No CTE definition found for CTE reference with id {}", reference.cteId());
      return;
    }

    List<Attribute> referenceOutput = ScalaConversionUtils.fromSeq(reference.output());
    List<Attribute> definitionOutput = ScalaConversionUtils.fromSeq(definition.output());
    int size = Math.min(referenceOutput.size(), definitionOutput.size());
    for (int i = 0; i < size; i++) {
      Attribute referenceAttribute = referenceOutput.get(i);
      builder.addDependency(
          referenceAttribute.exprId(),
          definitionOutput.get(i).exprId(),
          referenceAttribute.name(),
          TransformationInfo.identity());
    }
  }
}
