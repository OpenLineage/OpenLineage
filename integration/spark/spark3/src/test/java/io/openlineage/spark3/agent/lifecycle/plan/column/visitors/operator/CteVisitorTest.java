/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import java.util.Arrays;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.plans.JoinType;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationDef;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationRef;
import org.apache.spark.sql.catalyst.plans.logical.Join;
import org.apache.spark.sql.catalyst.plans.logical.JoinHint;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.WithCTE;
import org.apache.spark.sql.types.IntegerType$;
import org.apache.spark.sql.types.Metadata$;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import scala.Option;
import scala.collection.Seq;

// CTERelationDef and CTERelationRef constructors differ between Spark versions, so they are mocked
// with real methods: only their ids, outputs and children are stubbed.
class CteVisitorTest {

  CteVisitor visitor = new CteVisitor();
  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);

  AttributeReference definitionA = field("a", 21);
  AttributeReference definitionB = field("b", 22);

  @Test
  void testIsDefinedAt() {
    assertTrue(visitor.isDefinedAt(mock(WithCTE.class)));
    assertFalse(visitor.isDefinedAt(mock(CTERelationRef.class)));
    assertFalse(visitor.isDefinedAt(mock(LogicalPlan.class)));
  }

  @Test
  void testLinksReferenceWithFreshIdsToDefinitionByPosition() {
    // WITH o AS (...) SELECT ... FROM o JOIN o
    AttributeReference secondA = field("a", 31);
    AttributeReference secondB = field("b", 32);
    WithCTE withCte =
        withCte(
            join(reference(1, definitionA, definitionB), reference(1, secondA, secondB)),
            definition(1, mock(LogicalPlan.class), definitionA, definitionB));

    visitor.apply(withCte, builder);

    verify(builder, times(1))
        .addDependency(secondA.exprId(), definitionA.exprId(), "a", TransformationInfo.identity());
    verify(builder, times(1))
        .addDependency(secondB.exprId(), definitionB.exprId(), "b", TransformationInfo.identity());
  }

  @Test
  void testLinksReferenceInsideAnotherDefinition() {
    // WITH o AS (...), agg AS (SELECT ... FROM o) ...: the body of agg reads o
    AttributeReference aggInput = field("a", 41);
    AttributeReference aggOutput = field("total", 42);
    WithCTE withCte =
        withCte(
            mock(LogicalPlan.class),
            definition(1, mock(LogicalPlan.class), definitionA),
            definition(2, reference(1, aggInput), aggOutput));

    visitor.apply(withCte, builder);

    verify(builder, times(1))
        .addDependency(aggInput.exprId(), definitionA.exprId(), "a", TransformationInfo.identity());
  }

  @Test
  void testSkipsReferenceDefinedElsewhere() {
    // a reference to a CTE of a nested WithCTE is linked when that WithCTE is visited
    WithCTE withCte =
        withCte(reference(9, field("x", 51)), definition(1, mock(LogicalPlan.class), definitionA));

    visitor.apply(withCte, builder);

    verify(builder, never())
        .addDependency(any(ExprId.class), any(ExprId.class), anyString(), any());
  }

  private static WithCTE withCte(LogicalPlan plan, CTERelationDef... definitions) {
    return new WithCTE(plan, ScalaConversionUtils.fromList(Arrays.asList(definitions)));
  }

  private static LogicalPlan join(LogicalPlan left, LogicalPlan right) {
    return new Join(left, right, JoinType.apply("inner"), Option.empty(), JoinHint.NONE());
  }

  private static CTERelationDef definition(long id, LogicalPlan body, Attribute... output) {
    CTERelationDef definition = mock(CTERelationDef.class, Mockito.CALLS_REAL_METHODS);
    doReturn(body).when(definition).child();
    doReturn(id).when(definition).id();
    doReturn(attributes(output)).when(definition).output();
    return definition;
  }

  private static CTERelationRef reference(long cteId, Attribute... output) {
    CTERelationRef reference = mock(CTERelationRef.class, Mockito.CALLS_REAL_METHODS);
    doReturn(cteId).when(reference).cteId();
    doReturn(attributes(output)).when(reference).output();
    return reference;
  }

  private static Seq<Attribute> attributes(Attribute... attributes) {
    return ScalaConversionUtils.fromList(Arrays.asList(attributes));
  }

  private static AttributeReference field(String name, long exprId) {
    return new AttributeReference(
        name,
        IntegerType$.MODULE$,
        false,
        Metadata$.MODULE$.empty(),
        ExprId.apply(exprId),
        ScalaConversionUtils.asScalaSeqEmpty());
  }
}
