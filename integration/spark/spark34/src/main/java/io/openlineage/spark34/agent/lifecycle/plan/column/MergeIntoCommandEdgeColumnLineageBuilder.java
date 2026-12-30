/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.spark34.agent.lifecycle.plan.column;

import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageVisitor;
import io.openlineage.spark.agent.util.ReflectionUtils;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark3.agent.lifecycle.plan.column.DeltaMergeLineageCollector;
import java.lang.reflect.InvocationTargetException;
import java.util.Optional;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoClause;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import scala.collection.Seq;

/**
 * Builder to extract column level lineage from MergeIntoCommandEdge available only on Databricks
 * runtime
 */
@Slf4j
public class MergeIntoCommandEdgeColumnLineageBuilder implements ColumnLevelLineageVisitor {

  protected OpenLineageContext context;
  private static String CLASS = "sql.transaction.tahoe.commands.MergeIntoCommandEdge";

  public static boolean hasClasses() {
    return ReflectionUtils.hasClasses(
        "com.databricks.sql.transaction.tahoe.commands.MergeIntoCommandEdge",
        "org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoNotMatchedClause");
  }

  public MergeIntoCommandEdgeColumnLineageBuilder(OpenLineageContext context) {
    this.context = context;
  }

  @Override
  public void collectInputs(ColumnLevelLineageContext context, LogicalPlan node) {
    if (!node.getClass().getCanonicalName().endsWith(CLASS)) return;

    Optional<LogicalPlan> target = getFieldFromNode(node, "target");
    Optional<LogicalPlan> source = getFieldFromNode(node, "source");
    if (target.isPresent() && source.isPresent()) {
      DeltaMergeLineageCollector.collectInputs(
          context, target.get(), source.get(), getMergeActions(node));
    }
  }

  @Override
  public void collectOutputs(ColumnLevelLineageContext context, LogicalPlan node) {
    if (!node.getClass().getCanonicalName().endsWith(CLASS)) return;

    this.<LogicalPlan>getFieldFromNode(node, "target")
        .ifPresent(target -> DeltaMergeLineageCollector.collectOutputs(context, target));
  }

  @Override
  public void collectExpressionDependencies(ColumnLevelLineageContext context, LogicalPlan node) {
    if (!node.getClass().getCanonicalName().endsWith(CLASS)) return;

    this.<LogicalPlan>getFieldFromNode(node, "source")
        .ifPresent(
            source ->
                DeltaMergeLineageCollector.collectExpressionDependencies(
                    context, source, getMergeActions(node)));
  }

  public Stream<Expression> getMergeActions(LogicalPlan node) {
    // notMatchedClauses and notMatchedBySourceClauses do not exist in earlier versions
    return Stream.of("matchedClauses", "notMatchedClauses", "notMatchedBySourceClauses")
        .map(clauses -> this.<Seq<DeltaMergeIntoClause>>getFieldFromNode(node, clauses))
        .filter(Optional::isPresent)
        .flatMap(clauses -> ScalaConversionUtils.fromSeq(clauses.get()).stream())
        .flatMap(clause -> ScalaConversionUtils.<Expression>fromSeq(clause.actions()).stream());
  }

  private <T> Optional<T> getFieldFromNode(LogicalPlan node, String field) {
    try {
      return Optional.of((T) MethodUtils.invokeMethod(node, field));
    } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
      log.warn("Couldn't extract field {} from {}", field, node);
    }

    return Optional.empty();
  }
}
