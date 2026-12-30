/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark34.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark3.agent.lifecycle.plan.column.InputFieldsCollector;
import io.openlineage.spark3.agent.lifecycle.plan.column.OutputFieldsCollector;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeAction;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoMatchedClause;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoNotMatchedBySourceClause;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoNotMatchedClause;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.delta.commands.MergeIntoCommand;
import org.apache.spark.sql.delta.files.TahoeFileIndex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import scala.Option;

class MergeIntoDelta24ColumnLineageVisitorTest {

  OpenLineageContext olContext = mock(OpenLineageContext.class);
  ColumnLevelLineageContext clContext = mock(ColumnLevelLineageContext.class);
  MergeIntoCommand command = mock(MergeIntoCommand.class);
  MergeIntoDelta24ColumnLineageVisitor visitor =
      new MergeIntoDelta24ColumnLineageVisitor(olContext);
  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);
  DeltaMergeIntoMatchedClause deltaMergeIntoMatchedClause = mock(DeltaMergeIntoMatchedClause.class);
  DeltaMergeIntoNotMatchedClause deltaMergeIntoNotMatchedClause =
      mock(DeltaMergeIntoNotMatchedClause.class);
  DeltaMergeAction action1 = mock(DeltaMergeAction.class);
  AttributeReference actionChild1 = mock(AttributeReference.class);
  ExprId parentExprId1 = mock(ExprId.class);
  ExprId action1ExprId = mock(ExprId.class);
  DeltaMergeAction action2 = mock(DeltaMergeAction.class);
  AttributeReference actionChild2 = mock(AttributeReference.class);
  ExprId parentExprId2 = mock(ExprId.class);
  ExprId action2ExprId = mock(ExprId.class);
  final String DESCRIPTION_1 = "col_1";
  final String DESCRIPTION_2 = "col_2";
  private static final String TARGET_C = "target_c";

  @BeforeEach
  void setup() {
    when(clContext.getBuilder()).thenReturn(builder);
    when(clContext.getOlContext()).thenReturn(olContext);

    when(deltaMergeIntoMatchedClause.actions())
        .thenReturn(ScalaConversionUtils.<Expression>fromList(Collections.singletonList(action1)));
    when(deltaMergeIntoNotMatchedClause.actions())
        .thenReturn(ScalaConversionUtils.<Expression>fromList(Collections.singletonList(action2)));
  }

  @Test
  @SuppressWarnings("PMD.JUnitTestsShouldIncludeAssert")
  void testCollectInputsIsCalled() {
    LogicalPlan source = mock(LogicalPlan.class);
    LogicalPlan target = mock(LogicalPlan.class);

    when(command.source()).thenReturn(source);
    when(command.target()).thenReturn(target);
    when(command.matchedClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());
    when(command.notMatchedClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());

    try (MockedStatic mocked = mockStatic(InputFieldsCollector.class)) {
      visitor.collectInputs(clContext, command);
      mocked.verify(() -> InputFieldsCollector.collect(clContext, source), times(1));
      mocked.verify(() -> InputFieldsCollector.collect(clContext, target), times(1));
    }

    visitor.collectInputs(clContext, mock(LogicalPlan.class));
  }

  @Test
  @SuppressWarnings("PMD.JUnitTestsShouldIncludeAssert")
  void testCollectOutputsIsCalled() {
    LogicalPlan source = mock(LogicalPlan.class);
    LogicalPlan target = mock(LogicalPlan.class);

    when(command.source()).thenReturn(source);
    when(command.target()).thenReturn(target);

    try (MockedStatic mocked = mockStatic(OutputFieldsCollector.class)) {
      visitor.collectOutputs(clContext, command);
      mocked.verify(() -> OutputFieldsCollector.collect(clContext, source), times(0));
      mocked.verify(() -> OutputFieldsCollector.collect(clContext, target), times(1));
    }

    visitor.collectOutputs(clContext, mock(LogicalPlan.class));
  }

  @Test
  void testGetMergeActions() {

    when(action1.targetColNameParts())
        .thenReturn(
            ScalaConversionUtils.<String>fromList(Collections.singletonList(DESCRIPTION_1)));

    when(action2.targetColNameParts())
        .thenReturn(
            ScalaConversionUtils.<String>fromList(Collections.singletonList(DESCRIPTION_2)));

    when(action1.child()).thenReturn(actionChild1);
    when(actionChild1.exprId()).thenReturn(action1ExprId);
    when(actionChild1.sql()).thenReturn(DESCRIPTION_1);

    when(action2.child()).thenReturn(actionChild2);
    when(actionChild2.exprId()).thenReturn(action2ExprId);
    when(actionChild2.sql()).thenReturn(DESCRIPTION_2);

    when(builder.getOutputExprIdByFieldName(DESCRIPTION_1)).thenReturn(Optional.of(parentExprId1));
    when(builder.getOutputExprIdByFieldName(DESCRIPTION_2)).thenReturn(Optional.of(parentExprId2));

    MergeIntoCommand command =
        new MergeIntoCommand(
            mock(LogicalPlan.class),
            mock(LogicalPlan.class),
            mock(TahoeFileIndex.class),
            mock(Expression.class),
            ScalaConversionUtils.<DeltaMergeIntoMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoMatchedClause)),
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoNotMatchedClause)),
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedBySourceClause>fromList(
                Collections.emptyList()),
            Option.empty());

    visitor.collectExpressionDependencies(clContext, command);

    verify(builder, times(1))
        .addDependency(
            eq(parentExprId1),
            eq(action1ExprId),
            eq(DESCRIPTION_1),
            eq(TransformationInfo.identity(DESCRIPTION_1)));
    verify(builder, times(1))
        .addDependency(
            eq(parentExprId2),
            eq(action2ExprId),
            eq(DESCRIPTION_2),
            eq(TransformationInfo.identity(DESCRIPTION_2)));
  }

  @Test
  void testProjectedSourceColumnExpandsWithDescriptionsEnabled() {
    OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    when(olContext.getOpenLineage()).thenReturn(openLineage);
    when(olContext.getOpenLineageConfig()).thenReturn(config);

    OpenLineage.SchemaDatasetFacet schema =
        openLineage.newSchemaDatasetFacet(
            Collections.singletonList(
                openLineage
                    .newSchemaDatasetFacetFieldsBuilder()
                    .name(TARGET_C)
                    .type("int")
                    .build()));
    ColumnLevelLineageBuilder realBuilder = new ColumnLevelLineageBuilder(schema, olContext);
    ColumnLevelLineageContext realCtx = mock(ColumnLevelLineageContext.class);
    when(realCtx.getBuilder()).thenReturn(realBuilder);
    when(realCtx.getOlContext()).thenReturn(olContext);

    ExprId srcA = ExprId.apply(10L);
    ExprId projectedP = ExprId.apply(11L);
    ExprId targetC = ExprId.apply(12L);
    realBuilder.addOutput(targetC, TARGET_C);
    realBuilder.addInput(srcA, new DatasetIdentifier("src", "db"), "a");
    // Simulate source projection: SELECT a + 1 AS p
    realBuilder.addDependency(
        projectedP,
        srcA,
        "p",
        TransformationInfo.transformation("(src.a + 1) AS p"),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(srcA, "src.a"),
                new ExpressionTemplate.Text(" + 1) AS p"))));

    when(action1.targetColNameParts())
        .thenReturn(ScalaConversionUtils.<String>fromList(Collections.singletonList(TARGET_C)));
    when(action1.child()).thenReturn(actionChild1);
    when(actionChild1.exprId()).thenReturn(projectedP);
    when(actionChild1.sql()).thenReturn("p");
    when(deltaMergeIntoMatchedClause.actions())
        .thenReturn(ScalaConversionUtils.<Expression>fromList(Collections.singletonList(action1)));

    MergeIntoCommand mergeCommand =
        new MergeIntoCommand(
            mock(LogicalPlan.class),
            mock(LogicalPlan.class),
            mock(TahoeFileIndex.class),
            mock(Expression.class),
            ScalaConversionUtils.<DeltaMergeIntoMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoMatchedClause)),
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedClause>fromList(Collections.emptyList()),
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedBySourceClause>fromList(
                Collections.emptyList()),
            Option.empty());

    visitor.collectExpressionDependencies(realCtx, mergeCommand);

    OpenLineage.ColumnLineageDatasetFacetFields fields = realBuilder.buildFields(true);
    assertThat(
            fields
                .getAdditionalProperties()
                .get(TARGET_C)
                .getInputFields()
                .get(0)
                .getTransformations()
                .get(0)
                .getDescription())
        .isEqualTo("(src.a + 1) AS p");
  }
}
