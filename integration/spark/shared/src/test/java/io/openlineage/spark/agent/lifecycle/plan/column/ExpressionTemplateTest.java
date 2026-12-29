/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.api.Test;

class ExpressionTemplateTest {

  private static final String PLUS = " + ";
  private static final ExprId ID_A = ExprId.apply(1);
  private static final ExprId ID_B = ExprId.apply(2);
  private static final ExprId ID_C = ExprId.apply(3);

  @Test
  void testCoalescesAdjacentTextAndDropsEmptySegments() {
    ExpressionTemplate tpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text(""),
                new ExpressionTemplate.Text("max("),
                new ExpressionTemplate.Text("CAST("),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(" AS INT"),
                new ExpressionTemplate.Text("))"),
                new ExpressionTemplate.Text("")));

    assertThat(tpl.getSegments()).hasSize(3);
    assertThat(tpl.render()).isEqualTo("max(CAST(a AS INT))");
    assertThat(tpl.getRenderedLength()).isEqualTo("max(CAST(a AS INT))".length());
  }

  @Test
  void testEmptyAndLiteralFactories() {
    assertThat(ExpressionTemplate.empty().isEmpty()).isTrue();
    assertThat(ExpressionTemplate.empty().render()).isEmpty();
    assertThat(ExpressionTemplate.literal("")).isSameAs(ExpressionTemplate.empty());
    assertThat(ExpressionTemplate.literal(null)).isSameAs(ExpressionTemplate.empty());
    assertThat(ExpressionTemplate.of(Collections.emptyList())).isSameAs(ExpressionTemplate.empty());
    assertThat(ExpressionTemplate.literal("42").render()).isEqualTo("42");
  }

  @Test
  void testSubstituteReplacesOnlyMatchingRefAndNeverRescansText() {
    ExpressionTemplate outer =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("max("),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(") AS a /* 'a' */")));
    ExpressionTemplate inner =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_B, "x"),
                new ExpressionTemplate.Text(PLUS),
                new ExpressionTemplate.Ref(ID_C, "y"),
                new ExpressionTemplate.Text(") AS a")));

    ExpressionTemplate result = outer.substitute(ID_A, inner);

    assertThat(result.render()).isEqualTo("max((x + y) AS a) AS a /* 'a' */");
  }

  @Test
  void testSubstituteDistinguishesDifferentExprIdsWithSameSqlText() {
    ExpressionTemplate outer =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_A, "q.a"),
                new ExpressionTemplate.Text(PLUS),
                new ExpressionTemplate.Ref(ID_B, "r.a"),
                new ExpressionTemplate.Text(") AS c")));
    ExpressionTemplate inner = ExpressionTemplate.ref(ID_C, "t1.x");

    assertThat(outer.substitute(ID_A, inner).render()).isEqualTo("(t1.x + r.a) AS c");
    assertThat(outer.substitute(ID_B, inner).render()).isEqualTo("(q.a + t1.x) AS c");
  }

  @Test
  void testSubstituteReplacesRepeatedReferences() {
    ExpressionTemplate outer =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(PLUS),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(")")));
    ExpressionTemplate inner =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_B, "x"),
                new ExpressionTemplate.Text(" + 1)")));

    assertThat(outer.substitute(ID_A, inner).render()).isEqualTo("((x + 1) + (x + 1))");
  }

  @Test
  void testSubstituteReturnsSameInstanceWhenTargetAbsentOrReplacementEmpty() {
    ExpressionTemplate tpl = ExpressionTemplate.ref(ID_A, "a");

    assertThat(tpl.substitute(ID_B, ExpressionTemplate.literal("x"))).isSameAs(tpl);
    assertThat(tpl.substitute(ID_A, ExpressionTemplate.empty())).isSameAs(tpl);
    assertThat(tpl.substitute(ID_A, null)).isSameAs(tpl);
  }

  @Test
  void testRebindPreservesFallbackSqlAndUpdatesExprId() {
    ExpressionTemplate tpl =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Ref(ID_A, "c.x"), new ExpressionTemplate.Text(" + 1")));

    ExpressionTemplate rebound = tpl.rebind(ID_A, ID_B);

    assertThat(rebound.containsRef(ID_A)).isFalse();
    assertThat(rebound.containsRef(ID_B)).isTrue();
    assertThat(rebound.render()).isEqualTo("c.x + 1");
    assertThat(rebound.substitute(ID_B, ExpressionTemplate.ref(ID_C, "t.u")).render())
        .isEqualTo("t.u + 1");
    assertThat(tpl.rebind(ID_C, ID_B)).isSameAs(tpl);
  }

  @Test
  void testSubstituteGuardsDirectSelfCycle() {
    ExpressionTemplate outer = ExpressionTemplate.ref(ID_A, "a");
    ExpressionTemplate cyclic =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Ref(ID_A, "a"), new ExpressionTemplate.Text(" + 1")));

    assertThat(outer.substitute(ID_A, cyclic)).isSameAs(outer);
  }

  @Test
  void testSubstituteCapsExponentialDiamondExpansion() {
    ExpressionTemplate current = ExpressionTemplate.ref(ExprId.apply(100), "x");
    for (int i = 1; i <= 16; i++) {
      ExprId target = ExprId.apply(100 + i - 1);
      ExprId next = ExprId.apply(100 + i);
      ExpressionTemplate doubleRef =
          ExpressionTemplate.of(
              Arrays.asList(
                  new ExpressionTemplate.Text("("),
                  new ExpressionTemplate.Ref(next, "v" + i),
                  new ExpressionTemplate.Text(PLUS),
                  new ExpressionTemplate.Ref(next, "v" + i),
                  new ExpressionTemplate.Text(")")));
      current = current.substitute(target, doubleRef);
    }

    assertThat(current.getSegments().size()).isLessThanOrEqualTo(ExpressionTemplate.MAX_SEGMENTS);
    assertThat(current.getRenderedLength())
        .isLessThanOrEqualTo(ExpressionTemplate.MAX_RENDERED_LENGTH);
  }

  @Test
  void testEqualsHashCodeAndToString() {
    ExpressionTemplate t1 =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("f("),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(")")));
    ExpressionTemplate t2 =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("f"),
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(ID_A, "a"),
                new ExpressionTemplate.Text(")")));
    ExpressionTemplate t3 =
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("f("),
                new ExpressionTemplate.Ref(ID_B, "a"),
                new ExpressionTemplate.Text(")")));

    assertThat(t1).isEqualTo(t2).hasSameHashCodeAs(t2);
    assertThat(t1).isNotEqualTo(t3);
    assertThat(t1.toString()).contains("Text(f()", "Ref(" + ID_A + ", a)", "Text())");
  }
}
