/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;

import io.openlineage.client.utils.TransformationInfo;
import java.util.Arrays;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.api.Test;

class DependencyTest {

  private static final ExprId ID_M = ExprId.apply(1);
  private static final ExprId ID_A = ExprId.apply(2);
  private static final ExprId ID_B = ExprId.apply(3);
  private static final ExprId ID_X = ExprId.apply(4);
  private static final ExprId ID_Y = ExprId.apply(5);

  @Test
  void testMergeSubstitutesByOuterExprIdNotInnerExprId() {
    ExpressionTemplate outerTpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("max("),
                new ExpressionTemplate.Ref(ID_A, "q.a"),
                new ExpressionTemplate.Text(") AS m")));
    ExpressionTemplate innerTpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_X, "t1.x"),
                new ExpressionTemplate.Text(" + "),
                new ExpressionTemplate.Ref(ID_Y, "t1.y"),
                new ExpressionTemplate.Text(") AS a")));

    Dependency outer = new Dependency(ID_A, "m", TransformationInfo.aggregation(""), outerTpl);
    Dependency inner = new Dependency(ID_X, "a", TransformationInfo.transformation(""), innerTpl);

    Dependency merged = outer.merge(inner);

    assertThat(merged.getExprId()).isEqualTo(ID_X);
    assertThat(merged.getTransformationInfo().getSubType())
        .isEqualTo(TransformationInfo.Subtypes.AGGREGATION);
    assertThat(merged.getTransformationInfo().getDescription())
        .isEqualTo("max((t1.x + t1.y) AS a) AS m");
  }

  @Test
  void testMergeRebindsOuterTemplateOnEmptyIdentityPassThrough() {
    ExpressionTemplate outerTpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Ref(ID_A, "c.x"), new ExpressionTemplate.Text(" + 1")));
    Dependency outer = new Dependency(ID_A, "r", TransformationInfo.transformation(""), outerTpl);
    Dependency ctePassThrough = new Dependency(ID_B, "c.x", TransformationInfo.identity());
    Dependency source =
        new Dependency(
            ID_X,
            "t.a",
            TransformationInfo.transformation(""),
            ExpressionTemplate.of(
                Arrays.asList(
                    new ExpressionTemplate.Text("("),
                    new ExpressionTemplate.Ref(ID_X, "s.u"),
                    new ExpressionTemplate.Text(" * 2)"))));

    Dependency afterCte = outer.merge(ctePassThrough);
    assertThat(afterCte.getExprId()).isEqualTo(ID_B);
    assertThat(afterCte.getTransformationInfo().getDescription()).isEqualTo("c.x + 1");
    assertThat(afterCte.getTemplate().containsRef(ID_B)).isTrue();

    Dependency afterSource = afterCte.merge(source);
    assertThat(afterSource.getExprId()).isEqualTo(ID_X);
    assertThat(afterSource.getTransformationInfo().getDescription()).isEqualTo("(s.u * 2) + 1");
  }

  @Test
  void testMergeHandlesLegacyCallerWithDescriptionAndNullTemplate() {
    ExpressionTemplate outerTpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("sum("),
                new ExpressionTemplate.Ref(ID_A, "q.a"),
                new ExpressionTemplate.Text(") AS s")));
    Dependency outer = new Dependency(ID_A, "s", TransformationInfo.aggregation(""), outerTpl);
    Dependency legacyInner =
        new Dependency(ID_X, "a", TransformationInfo.transformation("(x + y) AS a"));

    Dependency merged = outer.merge(legacyInner);

    assertThat(merged.getTransformationInfo().getDescription()).isEqualTo("sum((x + y) AS a) AS s");
  }

  @Test
  void testMergeWithDescriptionsDisabledDoesNotAllocateTemplate() {
    Dependency outer = new Dependency(ID_A, "", TransformationInfo.aggregation());
    Dependency inner = new Dependency(ID_X, "", TransformationInfo.identity());

    Dependency merged = outer.merge(inner);

    assertThat(merged.getTemplate()).isNull();
    assertThat(merged.getTransformationInfo().getSubType())
        .isEqualTo(TransformationInfo.Subtypes.AGGREGATION);
    assertThat(merged.getTransformationInfo().getDescription()).isEmpty();
  }

  @Test
  void testMergeLeavesOtherRefsWithSameSqlUntouched() {
    ExpressionTemplate outerTpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_A, "q.a"),
                new ExpressionTemplate.Text(" + "),
                new ExpressionTemplate.Ref(ID_B, "r.a"),
                new ExpressionTemplate.Text(") AS c")));
    Dependency outer = new Dependency(ID_A, "c", TransformationInfo.transformation(""), outerTpl);
    Dependency inner =
        new Dependency(
            ID_X, "a", TransformationInfo.identity(""), ExpressionTemplate.ref(ID_X, "t1.x"));

    assertThat(outer.merge(inner).getTransformationInfo().getDescription())
        .isEqualTo("(t1.x + r.a) AS c");
  }

  @Test
  void testMergeWithNullTransformationInfoReturnsNullInfo() {
    Dependency outer = new Dependency(ID_M, "m", null, null);
    Dependency inner = new Dependency(ID_A, "a", TransformationInfo.identity("a"), null);

    Dependency merged = outer.merge(inner);

    assertThat(merged.getTransformationInfo()).isNull();
    assertThat(merged.getExprId()).isEqualTo(ID_A);
  }
}
