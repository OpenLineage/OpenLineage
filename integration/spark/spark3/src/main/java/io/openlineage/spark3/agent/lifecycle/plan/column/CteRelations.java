/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import io.openlineage.spark.agent.util.ReflectionUtils;
import org.apache.spark.sql.catalyst.plans.logical.CTERelationRef;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;

/**
 * Guards the CTE plan nodes {@code WithCTE}, {@code CTERelationDef} and {@code CTERelationRef},
 * added in Spark 3.2 (SPARK-36447). This module also runs on Spark 3.1, so code must only touch
 * them after checking {@link #AVAILABLE}.
 */
final class CteRelations {

  static final boolean AVAILABLE =
      ReflectionUtils.hasClasses(
          "org.apache.spark.sql.catalyst.plans.logical.WithCTE",
          "org.apache.spark.sql.catalyst.plans.logical.CTERelationDef",
          "org.apache.spark.sql.catalyst.plans.logical.CTERelationRef");

  private CteRelations() {}

  static boolean isReference(LogicalPlan node) {
    return AVAILABLE && node instanceof CTERelationRef;
  }
}
