/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.EXPR_ID_1;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.EXPR_ID_2;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.NAME_1;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.NAME_2;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.asSeq;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.field;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.mockNewExprId;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.sortOrder;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import java.util.Arrays;
import java.util.concurrent.atomic.LongAccumulator;
import org.apache.spark.sql.catalyst.expressions.Ascending$;
import org.apache.spark.sql.catalyst.expressions.Descending$;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.NullsFirst$;
import org.apache.spark.sql.catalyst.expressions.NullsLast$;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Sort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

class SortVisitorTest {

  private static final String SORT_NAME_1 = "name1 null null";

  SortVisitor visitor = new SortVisitor();
  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);
  LongAccumulator exprIdAccumulator = new LongAccumulator(Long::sum, 0L);

  @BeforeEach
  void setup() {
    exprIdAccumulator.reset();
  }

  @Test
  void testIsDefinedAt() {
    assertTrue(visitor.isDefinedAt(mock(Sort.class)));
    assertFalse(visitor.isDefinedAt(mock(LogicalPlan.class)));
  }

  @Test
  void testApply() {
    try (MockedStatic<NamedExpression> utilities = mockStatic(NamedExpression.class)) {
      mockNewExprId(exprIdAccumulator, utilities);
      ExprId datasetDependencyExpression = ExprId.apply(0);
      Sort sort =
          new Sort(asSeq(sortOrder(field(NAME_1, EXPR_ID_1))), true, mock(LogicalPlan.class));

      visitor.apply(sort, builder);

      verify(builder, times(1))
          .addDatasetDependency(datasetDependencyExpression, "SORT BY name1 null null");
      verify(builder, times(1))
          .addDependency(
              datasetDependencyExpression,
              EXPR_ID_1,
              SORT_NAME_1,
              TransformationInfo.indirect(TransformationInfo.Subtypes.SORT, SORT_NAME_1));
      utilities.verify(NamedExpression::newExprId, times(1));
    }
  }

  @Test
  void testApplyWithDescriptionsEnabledAttachesRefTemplate() {
    when(builder.isDescriptionsEnabled()).thenReturn(true);
    try (MockedStatic<NamedExpression> utilities = mockStatic(NamedExpression.class)) {
      mockNewExprId(exprIdAccumulator, utilities);
      ExprId datasetDependencyExpression = ExprId.apply(0);
      ExprId sortExprId = ExprId.apply(1);
      Sort sort =
          new Sort(asSeq(sortOrder(field(NAME_1, EXPR_ID_1))), true, mock(LogicalPlan.class));

      visitor.apply(sort, builder);

      TransformationInfo expectedSortInfo =
          TransformationInfo.indirect(TransformationInfo.Subtypes.SORT, SORT_NAME_1);
      ExpressionTemplate expectedRootTemplate =
          ExpressionTemplate.of(
              Arrays.asList(
                  new ExpressionTemplate.Text("SORT BY "),
                  new ExpressionTemplate.Ref(sortExprId, SORT_NAME_1)));
      verify(builder, times(1))
          .addDatasetDependency(
              datasetDependencyExpression, "SORT BY name1 null null", expectedRootTemplate);
      verify(builder, times(1))
          .addDependency(
              datasetDependencyExpression,
              sortExprId,
              SORT_NAME_1,
              expectedSortInfo,
              ExpressionTemplate.ref(sortExprId, SORT_NAME_1));
      verify(builder, times(1))
          .addDependency(
              sortExprId,
              EXPR_ID_1,
              SORT_NAME_1,
              expectedSortInfo,
              ExpressionTemplate.of(
                  Arrays.asList(
                      new ExpressionTemplate.Ref(EXPR_ID_1, NAME_1),
                      new ExpressionTemplate.Text(" null null"))));
      // 1 root + 1 sort child + 1 sentinel id in ExpressionTraverser.buildTemplate
      utilities.verify(NamedExpression::newExprId, times(3));
    }
  }

  @Test
  void testApplyWithDescriptionsEnabledMultipleSortOrdersUseDistinctRefs() {
    when(builder.isDescriptionsEnabled()).thenReturn(true);
    try (MockedStatic<NamedExpression> utilities = mockStatic(NamedExpression.class)) {
      mockNewExprId(exprIdAccumulator, utilities);
      ExprId rootExprId = ExprId.apply(0);
      ExprId sortExprId1 = ExprId.apply(1);
      ExprId sortExprId2 = ExprId.apply(2);
      SortOrder order1 =
          new SortOrder(
              field(NAME_1, EXPR_ID_1),
              Ascending$.MODULE$,
              NullsFirst$.MODULE$,
              ScalaConversionUtils.asScalaSeqEmpty());
      SortOrder order2 =
          new SortOrder(
              field(NAME_2, EXPR_ID_2),
              Descending$.MODULE$,
              NullsLast$.MODULE$,
              ScalaConversionUtils.asScalaSeqEmpty());
      Sort sort = new Sort(asSeq(order1, order2), true, mock(LogicalPlan.class));

      visitor.apply(sort, builder);

      String sql1 = order1.sql();
      String sql2 = order2.sql();
      ExpressionTemplate expectedRootTemplate =
          ExpressionTemplate.of(
              Arrays.asList(
                  new ExpressionTemplate.Text("SORT BY "),
                  new ExpressionTemplate.Ref(sortExprId1, sql1),
                  new ExpressionTemplate.Text(", "),
                  new ExpressionTemplate.Ref(sortExprId2, sql2)));
      verify(builder, times(1))
          .addDatasetDependency(rootExprId, "SORT BY " + sql1 + ";" + sql2, expectedRootTemplate);
      TransformationInfo info1 =
          TransformationInfo.indirect(TransformationInfo.Subtypes.SORT, sql1);
      TransformationInfo info2 =
          TransformationInfo.indirect(TransformationInfo.Subtypes.SORT, sql2);
      verify(builder, times(1))
          .addDependency(
              rootExprId, sortExprId1, sql1, info1, ExpressionTemplate.ref(sortExprId1, sql1));
      verify(builder, times(1))
          .addDependency(
              rootExprId, sortExprId2, sql2, info2, ExpressionTemplate.ref(sortExprId2, sql2));
      verify(builder, times(1))
          .addDependency(
              sortExprId1,
              EXPR_ID_1,
              sql1,
              info1,
              ExpressionTemplate.of(
                  Arrays.asList(
                      new ExpressionTemplate.Ref(EXPR_ID_1, NAME_1),
                      new ExpressionTemplate.Text(" ASC NULLS FIRST"))));
      verify(builder, times(1))
          .addDependency(
              sortExprId2,
              EXPR_ID_2,
              sql2,
              info2,
              ExpressionTemplate.of(
                  Arrays.asList(
                      new ExpressionTemplate.Ref(EXPR_ID_2, NAME_2),
                      new ExpressionTemplate.Text(" DESC NULLS LAST"))));
      // 1 root + 2 sort children + 2 sentinel ids in ExpressionTraverser.buildTemplate
      utilities.verify(NamedExpression::newExprId, times(5));
    }
  }
}
