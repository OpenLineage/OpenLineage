/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.util.ReflectionUtils;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.Collections;
import org.apache.spark.sql.catalyst.expressions.Alias;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Project;
import org.apache.spark.sql.types.IntegerType$;
import org.apache.spark.sql.types.Metadata$;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import scala.Option;

/**
 * The spark3 column lineage collectors also run on Spark 3.1, which lacks the CTE plan nodes added
 * in Spark 3.2 (SPARK-36447). They must keep working there for plans without CTEs.
 */
class ColumnLineageCollectorsSpark31Test {

  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);
  ColumnLevelLineageContext context = mock(ColumnLevelLineageContext.class);

  @BeforeEach
  void setup() {
    when(context.getBuilder()).thenReturn(builder);
    when(context.getOlContext()).thenReturn(mock(OpenLineageContext.class));
  }

  @Test
  void collectorsWorkWithoutCteClasses() {
    assertThat(
            ReflectionUtils.hasClass("org.apache.spark.sql.catalyst.plans.logical.CTERelationRef"))
        .as("this test must run on a Spark version without CTERelationRef")
        .isFalse();

    ExprId inputId = ExprId.apply(1);
    ExprId outputId = ExprId.apply(2);
    AttributeReference input =
        new AttributeReference(
            "a",
            IntegerType$.MODULE$,
            false,
            Metadata$.MODULE$.empty(),
            inputId,
            ScalaConversionUtils.asScalaSeqEmpty());
    Alias output =
        new Alias(
            input,
            "b",
            outputId,
            ScalaConversionUtils.asScalaSeqEmpty(),
            Option.empty(),
            ScalaConversionUtils.asScalaSeqEmpty());
    LogicalPlan plan =
        new Project(
            ScalaConversionUtils.fromList(Collections.<NamedExpression>singletonList(output)),
            mock(LogicalPlan.class));

    ExpressionDependencyCollector.collect(context, plan);
    InputFieldsCollector.collect(context, plan);

    verify(builder, atLeastOnce()).addDependency(eq(outputId), eq(inputId), any(), any());
  }
}
