/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column.visitors.operator;

import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.AliasBuilder.alias;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.EXPR_ID_1;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.EXPR_ID_2;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.EXPR_ID_3;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.NAME_1;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.NAME_2;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.asSeq;
import static io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelFixtures.field;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Descending$;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.Rank;
import org.apache.spark.sql.catalyst.expressions.RowFrame$;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.catalyst.expressions.SortOrder$;
import org.apache.spark.sql.catalyst.expressions.SpecifiedWindowFrame$;
import org.apache.spark.sql.catalyst.expressions.WindowExpression;
import org.apache.spark.sql.catalyst.expressions.WindowExpression$;
import org.apache.spark.sql.catalyst.expressions.WindowSpecDefinition;
import org.apache.spark.sql.catalyst.expressions.WindowSpecDefinition$;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Window;
import org.junit.jupiter.api.Test;
import scala.collection.immutable.Seq;

class WindowVisitorTest {

  final String ALIAS_NAME = "rank";

  WindowVisitor visitor = new WindowVisitor();
  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);

  @Test
  void testIsDefinedAt() {
    assertTrue(visitor.isDefinedAt(mock(Window.class)));
    assertFalse(visitor.isDefinedAt(mock(LogicalPlan.class)));
  }

  @Test
  void testApply() {
    Seq<SortOrder> sortOrderSeq = asSeq(sortOrder(field(NAME_1, EXPR_ID_1)));
    Seq<Expression> partitionSeq = asSeq(field(NAME_2, EXPR_ID_2));
    WindowExpression winExpr =
        WindowExpression$.MODULE$.apply(
            new Rank(asSeq(field(NAME_1, EXPR_ID_1))),
            windowSpecDefinition(partitionSeq, sortOrderSeq));

    Window window =
        new Window(
            asSeq(alias(winExpr).as(ALIAS_NAME, EXPR_ID_3)),
            partitionSeq,
            sortOrderSeq,
            mock(LogicalPlan.class));

    visitor.apply(window, builder);

    verify(builder, times(0))
        .addDependency(
            EXPR_ID_3,
            EXPR_ID_1,
            ALIAS_NAME,
            TransformationInfo.transformation(
                "RANK() OVER (PARTITION BY name2 ORDER BY name1 DESC NULLS LAST null BETWEEN null FOLLOWING AND null FOLLOWING) AS rank"));
    verify(builder, times(1))
        .addDependency(
            EXPR_ID_3,
            EXPR_ID_1,
            ALIAS_NAME,
            TransformationInfo.indirect(
                TransformationInfo.Subtypes.WINDOW,
                "RANK() OVER (PARTITION BY name2 ORDER BY name1 DESC NULLS LAST null BETWEEN null FOLLOWING AND null FOLLOWING) AS rank"));
    verify(builder, times(1))
        .addDependency(
            EXPR_ID_3,
            EXPR_ID_2,
            ALIAS_NAME,
            TransformationInfo.indirect(
                TransformationInfo.Subtypes.WINDOW,
                "RANK() OVER (PARTITION BY name2 ORDER BY name1 DESC NULLS LAST null BETWEEN null FOLLOWING AND null FOLLOWING) AS rank"));
  }

  @Test
  void testApplyOnDatabricksWindow() {
    Seq<SortOrder> sortOrderSeq = asSeq(sortOrder(field(NAME_1, EXPR_ID_1)));
    Seq<Expression> partitionSeq = asSeq(field(NAME_2, EXPR_ID_2));
    WindowExpression winExpr =
        WindowExpression$.MODULE$.apply(
            new Rank(asSeq(field(NAME_1, EXPR_ID_1))),
            windowSpecDefinition(partitionSeq, sortOrderSeq));

    Window databricksWindow =
        mock(Window.class, withSettings().extraInterfaces(DatabricksWindow.class));
    doReturn(asSeq(winExpr)).when(databricksWindow).windowExpressions();
    NamedExpression rank = alias(winExpr).as(ALIAS_NAME, EXPR_ID_3);
    when(((DatabricksWindow) databricksWindow).projectList())
        .thenReturn(asSeq(field(NAME_1, EXPR_ID_1), rank));

    visitor.apply(databricksWindow, builder);

    TransformationInfo windowInfo =
        TransformationInfo.indirect(TransformationInfo.Subtypes.WINDOW, ((Expression) rank).sql());
    verify(builder, times(1)).addDependency(EXPR_ID_3, EXPR_ID_1, ALIAS_NAME, windowInfo);
    verify(builder, times(1)).addDependency(EXPR_ID_3, EXPR_ID_2, ALIAS_NAME, windowInfo);
    verify(builder, atLeastOnce()).isDescriptionsEnabled();
    verifyNoMoreInteractions(builder);
  }

  private static SortOrder sortOrder(AttributeReference child) {
    return SortOrder$.MODULE$.apply(
        child, Descending$.MODULE$, ScalaConversionUtils.asScalaSeqEmpty());
  }

  private static WindowSpecDefinition windowSpecDefinition(
      Seq<Expression> partitionSeq, Seq<SortOrder> sortOrderSeq) {
    return WindowSpecDefinition$.MODULE$.apply(
        partitionSeq,
        sortOrderSeq,
        SpecifiedWindowFrame$.MODULE$.apply(
            mock(RowFrame$.MODULE$.getClass()), mock(Expression.class), mock(Expression.class)));
  }

  /** The member that only the Databricks version of {@link Window} has. */
  public interface DatabricksWindow {
    Seq<NamedExpression> projectList();
  }
}
