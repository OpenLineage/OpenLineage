/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark34.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.lifecycle.plan.column.Input;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark3.agent.lifecycle.plan.column.InputFieldsCollector;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Concat;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeAction;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoMatchedClause;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoNotMatchedBySourceClause;
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoNotMatchedClause;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.delta.commands.MergeIntoCommand;
import org.apache.spark.sql.delta.files.TahoeFileIndex;
import org.apache.spark.sql.types.Metadata$;
import org.apache.spark.sql.types.StringType$;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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
  static final ExprId OUTPUT_EXPR_ID = ExprId.apply(100);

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
    when(command.notMatchedBySourceClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());

    try (MockedStatic mocked = mockStatic(InputFieldsCollector.class)) {
      visitor.collectInputs(clContext, command);
      mocked.verify(() -> InputFieldsCollector.collect(clContext, source), times(1));
      mocked.verify(() -> InputFieldsCollector.collect(clContext, target), times(1));
    }

    visitor.collectInputs(clContext, mock(LogicalPlan.class));
  }

  @Test
  void testCollectOutputsGivesOutputColumnsExprIdsOfTheirOwn() {
    AttributeReference column = attribute(DESCRIPTION_1, -1);
    LogicalPlan target = mock(LogicalPlan.class);
    when(target.output())
        .thenReturn(ScalaConversionUtils.<Attribute>fromList(Collections.singletonList(column)));
    when(command.target()).thenReturn(target);

    visitor.collectOutputs(clContext, command);
    visitor.collectOutputs(clContext, mock(LogicalPlan.class));

    ArgumentCaptor<ExprId> output = ArgumentCaptor.forClass(ExprId.class);
    verify(builder, times(1)).addOutput(output.capture(), eq(DESCRIPTION_1));
    assertThat(output.getValue()).isNotEqualTo(column.exprId());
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
  void testDetectsNotMatchedBySourceClauses() {
    assertThat(
            MergeIntoDelta24ColumnLineageVisitor.hasNotMatchedBySourceClauses(
                MergeIntoCommand.class))
        .isTrue();
    assertThat(MergeIntoDelta24ColumnLineageVisitor.hasNotMatchedBySourceClauses(Object.class))
        .isFalse();
  }

  @Test
  void testGetMergeActionsWithoutNotMatchedBySourceClauses() {
    when(command.matchedClauses())
        .thenReturn(
            ScalaConversionUtils.<DeltaMergeIntoMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoMatchedClause)));
    when(command.notMatchedClauses())
        .thenReturn(
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoNotMatchedClause)));

    MergeIntoDelta24ColumnLineageVisitor delta22Visitor =
        new MergeIntoDelta24ColumnLineageVisitor(olContext, false);

    assertThat(delta22Visitor.getMergeActions(command)).containsExactly(action1, action2);
    verify(command, never()).notMatchedBySourceClauses();
  }

  @Test
  @SuppressWarnings("PMD.JUnitTestsShouldIncludeAssert")
  void testCollectsDependenciesOfNonAttributeAssignments() {
    AttributeReference target = attribute(DESCRIPTION_1, 1);
    AttributeReference source = attribute(DESCRIPTION_1, 2);
    MergeIntoCommand command = mergeUpdating(concat(target, source));

    visitor.collectExpressionDependencies(clContext, command);

    verify(builder, times(1))
        .addDependency(
            eq(OUTPUT_EXPR_ID),
            eq(source.exprId()),
            eq(DESCRIPTION_1),
            eq(TransformationInfo.transformation("concat(col_1, col_1)")));
    // the target column is read like the source column, although it is the one assigned
    verify(builder, times(1))
        .addDependency(
            eq(OUTPUT_EXPR_ID),
            eq(target.exprId()),
            eq(DESCRIPTION_1),
            eq(TransformationInfo.transformation("concat(col_1, col_1)")));
  }

  @Test
  @SuppressWarnings("PMD.JUnitTestsShouldIncludeAssert")
  void testCollectsDependenciesOfNotMatchedBySourceAssignments() {
    AttributeReference target = attribute(DESCRIPTION_1, 1);
    MergeIntoCommand command = mergeUpdating(concat(target));
    DeltaMergeIntoNotMatchedBySourceClause clause =
        mock(DeltaMergeIntoNotMatchedBySourceClause.class);
    when(clause.actions())
        .thenReturn(ScalaConversionUtils.<Expression>fromList(Collections.singletonList(action1)));
    when(command.matchedClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());
    when(command.notMatchedBySourceClauses())
        .thenReturn(
            ScalaConversionUtils.<DeltaMergeIntoNotMatchedBySourceClause>fromList(
                Collections.singletonList(clause)));

    visitor.collectExpressionDependencies(clContext, command);

    verify(builder, times(1))
        .addDependency(
            eq(OUTPUT_EXPR_ID),
            eq(target.exprId()),
            eq(DESCRIPTION_1),
            eq(TransformationInfo.transformation("concat(col_1)")));
  }

  @Test
  void testKeepsTargetInputsReadByNonAttributeAssignments() {
    AttributeReference target = attribute(DESCRIPTION_1, 1);
    AttributeReference source = attribute(DESCRIPTION_1, 2);
    AttributeReference unused = attribute("unused", 3);
    MergeIntoCommand command = mergeUpdating(concat(target, source));
    Map<ExprId, Set<Input>> inputs = new HashMap<>();
    inputs.put(target.exprId(), Collections.emptySet());
    inputs.put(unused.exprId(), Collections.emptySet());
    when(builder.getInputs()).thenReturn(inputs);

    try (MockedStatic mocked = mockStatic(InputFieldsCollector.class)) {
      visitor.collectInputs(clContext, command);
    }

    assertThat(inputs).containsOnlyKeys(target.exprId());
  }

  private MergeIntoCommand mergeUpdating(Expression value) {
    when(action1.targetColNameParts())
        .thenReturn(
            ScalaConversionUtils.<String>fromList(Collections.singletonList(DESCRIPTION_1)));
    when(action1.child()).thenReturn(value);
    when(builder.getOutputExprIdByFieldName(DESCRIPTION_1)).thenReturn(Optional.of(OUTPUT_EXPR_ID));

    LogicalPlan plan = mock(LogicalPlan.class);
    when(command.source()).thenReturn(plan);
    when(command.target()).thenReturn(plan);
    when(command.matchedClauses())
        .thenReturn(
            ScalaConversionUtils.<DeltaMergeIntoMatchedClause>fromList(
                Collections.singletonList(deltaMergeIntoMatchedClause)));
    when(command.notMatchedClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());
    when(command.notMatchedBySourceClauses()).thenReturn(ScalaConversionUtils.asScalaSeqEmpty());
    return command;
  }

  private static Expression concat(Expression... expressions) {
    return new Concat(ScalaConversionUtils.fromList(Arrays.asList(expressions)));
  }

  private static AttributeReference attribute(String name, long exprId) {
    return new AttributeReference(
        name,
        StringType$.MODULE$,
        true,
        Metadata$.MODULE$.empty(),
        ExprId.apply(exprId),
        ScalaConversionUtils.asScalaSeqEmpty());
  }
}
