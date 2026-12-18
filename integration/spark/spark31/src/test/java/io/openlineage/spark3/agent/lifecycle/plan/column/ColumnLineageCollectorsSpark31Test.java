/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.openlineage.spark.agent.util.ReflectionUtils;
import java.util.stream.Collectors;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.junit.jupiter.api.Test;

/**
 * The spark3 column lineage code also runs on Spark 3.1, which lacks the CTE plan nodes added in
 * Spark 3.2 (SPARK-36447). Checks that the code paths reaching them are switched off there.
 *
 * <p>Does not run plans through the collectors: in a Scala 2.13 build this module's tests run Spark
 * 3.1 (Scala 2.12 only) next to the Scala 2.13 build of the spark3 code, so Scala collections do
 * not line up.
 */
class ColumnLineageCollectorsSpark31Test {

  @Test
  void cteSupportIsOffWithoutCteClasses() {
    assertThat(
            ReflectionUtils.hasClass("org.apache.spark.sql.catalyst.plans.logical.CTERelationRef"))
        .as("this test must run on a Spark version without CTERelationRef")
        .isFalse();

    assertThat(CteRelations.AVAILABLE).isFalse();
    // InputFieldsCollector asks this for every leaf node; it must not reach CTERelationRef
    assertThat(CteRelations.isReference(mock(LogicalPlan.class))).isFalse();
    // compared by name, so that this test does not load CteVisitor itself
    assertThat(
            new VisitorFactory()
                .operatorVisitors().stream()
                    .map(visitor -> visitor.getClass().getSimpleName())
                    .collect(Collectors.toList()))
        .isNotEmpty()
        .doesNotContain("CteVisitor");
  }
}
