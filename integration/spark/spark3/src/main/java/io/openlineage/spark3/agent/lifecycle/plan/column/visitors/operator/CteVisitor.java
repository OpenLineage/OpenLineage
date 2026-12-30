/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationDef;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationRef;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.WithCTE;

/**
 * Links CTE references to their definitions. When Spark does not inline a CTE, the plan holds a
 * {@link WithCTE} with one {@link CTERelationDef} per CTE, and every use of a CTE is a {@link
 * CTERelationRef}. The first reference reuses the definition's expression ids, but later ones get
 * fresh ids, so the output attributes of each reference are linked to the output attributes of the
 * definition with the same id, by position.
 *
 * <p>The optimizer usually inlines CTEs, so this matters for plans read before optimization, such
 * as the source of a Delta MERGE built from a DataFrame.
 *
 * <p>{@link WithCTE}, {@link CTERelationDef} and {@link CTERelationRef} were added in Spark 3.2
 * (SPARK-36447). Only register this visitor when they exist.
 */
@Slf4j
public class CteVisitor implements OperatorVisitor {

  @Override
  public boolean isDefinedAt(LogicalPlan operator) {
    return operator instanceof WithCTE;
  }

  @Override
  public void apply(LogicalPlan operator, ColumnLevelLineageBuilder builder) {
    WithCTE withCte = (WithCTE) operator;
    Map<Long, CTERelationDef> definitions = new HashMap<>();
    ScalaConversionUtils.<CTERelationDef>fromSeq(withCte.cteDefs())
        .forEach(definition -> definitions.put(definition.id(), definition));

    // a CTE body can read an earlier CTE, so walk the definitions as well as the main plan
    withCte.foreach(
        node -> {
          if (node instanceof CTERelationRef) {
            link(builder, (CTERelationRef) node, definitions);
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
      // defined by a nested WithCTE, whose own visit links it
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
