/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark35.agent.lifecycle.plan;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageVisitor;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark3.agent.lifecycle.plan.column.ExpressionTraverser;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.PythonUDTF;
import org.apache.spark.sql.catalyst.plans.logical.BaseEvalPythonUDTF;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;

/**
 * Extracts expression dependencies from the BatchEvalPythonUDTF and ArrowEvalPythonUDTF operators
 * of Spark 3.5 and later. Spark plans a call of a Python UDTF, such as 'SELECT t.id, u.x FROM t,
 * LATERAL my_udtf(t.a, t.b) u', as a Generate operator, and its optimizer moves the call into one
 * of these operators. They output the columns of their child that later operators need, which keep
 * their own lineage, followed by the columns of the rows the UDTF returns. Without this visitor the
 * returned columns have no recorded inputs.
 *
 * <p>As for Python UDFs (see EvalPythonVisitor), the body of the UDTF is opaque to Spark, so the
 * UDTF is treated as a black box: every column it returns depends on every argument, as a
 * transformation, and an argument keeps the masking of its own expression. A table argument,
 * TABLE(t), reaches the UDTF as a struct of the columns of t, so the returned columns depend on all
 * of them. This is an approximation in some cases:
 *
 * <ul>
 *   <li>A returned column depends on all arguments, also when the UDTF computes it from only some
 *       of them.
 *   <li>A UDTF that hashes or redacts its arguments is not reported as masking.
 *   <li>Since Spark 4.0, a table argument can be partitioned (PARTITION BY, or partitionBy in the
 *       result of an analyze method). The columns its partitioning expressions read are reported as
 *       direct inputs, also when they only decide how the rows are split into partitions and the
 *       UDTF does not receive them.
 * </ul>
 */
public class EvalPythonUDTFColumnLineageVisitor implements ColumnLevelLineageVisitor {

  protected OpenLineageContext context;

  public EvalPythonUDTFColumnLineageVisitor(OpenLineageContext context) {
    this.context = context;
  }

  @Override
  public void collectInputs(ColumnLevelLineageContext context, LogicalPlan node) {
    return;
  }

  @Override
  public void collectOutputs(ColumnLevelLineageContext context, LogicalPlan node) {
    return;
  }

  @Override
  public void collectExpressionDependencies(ColumnLevelLineageContext context, LogicalPlan node) {
    if (!(node instanceof BaseEvalPythonUDTF)) {
      return;
    }

    BaseEvalPythonUDTF evalPythonUdtf = (BaseEvalPythonUDTF) node;
    PythonUDTF udtf = evalPythonUdtf.udtf();
    TransformationInfo transformation = TransformationInfo.transformation(udtf.sql());
    for (Attribute result : ScalaConversionUtils.fromSeq(evalPythonUdtf.resultAttrs())) {
      ExpressionTraverser.of(
              udtf,
              result.exprId(),
              ((Expression) result).sql(),
              transformation,
              context.getBuilder())
          .traverse();
    }
  }
}
