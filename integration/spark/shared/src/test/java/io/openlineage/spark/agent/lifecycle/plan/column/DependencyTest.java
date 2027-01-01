/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.openlineage.client.utils.TransformationInfo;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DependencyTest {

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '"',
      value = {
        // the whole description, a reference in an expression
        "a                      | a     | t.x AS a     | t.x AS a",
        "sum(a) AS c            | a     | (x + y) AS a | sum((x + y) AS a) AS c",
        // the qualifier belongs to the reference
        "sum(q.a) AS c          | a     | (x + y) AS a | sum((x + y) AS a) AS c",
        "sum(`my q`.`a b`) AS c | `a b` | x AS `a b`   | sum(x AS `a b`) AS c",
        "max(q.a) AS c          | q.a   | (x + y) AS a | max((x + y) AS a) AS c",
        // a name that needs quotes, given without them
        "max(q.`a b`) AS c      | a b   | x AS `a b`   | max(x AS `a b`) AS c",
        "f(x)                   | f(x)  | f(t.x)       | f(t.x)",
        "(q.`42` + 42) AS c     | 42    | t.x          | (t.x + 42) AS c",
        "(q.`+` + 1) AS c       | +     | t.x          | (t.x + 1) AS c",
        // quotes in quoted names
        "max(`q``r`.a) AS c     | a     | t.x          | max(t.x) AS c",
        "max(q.`a``b`) AS c     | a`b   | t.x          | max(t.x) AS c",
        // a field of a struct
        "max(q.a.`f`) AS c      | a     | t.s          | max(t.s.`f`) AS c",
        "(q.s.`a` + q.a) AS c   | a     | t.x          | (q.s.`a` + t.x) AS c",
        // names of functions, other columns, aliases and literals are not references
        "max(q.a) AS alias      | a     | t.x          | max(t.x) AS alias",
        "sum(q.sum) AS sum      | sum   | t.x          | sum(t.x) AS sum",
        "(q.a + q.a_b) AS c     | a     | t.x          | (t.x + q.a_b) AS c",
        "(q.a + q.`b a c`) AS d | a     | t.x          | (t.x + q.`b a c`) AS d",
        "concat(q.a, 'a \\' a') | a     | t.x          | concat(t.x, 'a \\' a')",
        // references that may be to different columns
        "(q.a + r.a) AS c       | a     | t.x          | (q.a + r.a) AS c",
        // the replacement is not a pattern
        "sum(q.a) AS c          | a     | f(x, '$1\\') | sum(f(x, '$1\\')) AS c",
        // nothing to replace the reference with
        "sum(q.a) AS c          | a     | a            | sum(q.a) AS c",
        "sum(q.a) AS c          | a     | \"\"         | sum(q.a) AS c"
      })
  void testMergeReplacesOnlyReferences(
      String description, String outputExpression, String replacement, String expected) {
    Dependency outer =
        new Dependency(mock(ExprId.class), "c", TransformationInfo.identity(description));
    Dependency inner =
        new Dependency(
            mock(ExprId.class), outputExpression, TransformationInfo.identity(replacement));

    assertThat(outer.merge(inner).getTransformationInfo().getDescription()).isEqualTo(expected);
  }
}
