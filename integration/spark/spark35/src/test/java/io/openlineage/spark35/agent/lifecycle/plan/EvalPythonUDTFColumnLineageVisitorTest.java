/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark35.agent.lifecycle.plan;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.Arrays;
import org.apache.spark.api.python.PythonFunction;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.Literal$;
import org.apache.spark.sql.catalyst.expressions.PythonUDTF;
import org.apache.spark.sql.catalyst.expressions.Sha1;
import org.apache.spark.sql.catalyst.plans.logical.ArrowEvalPythonUDTF;
import org.apache.spark.sql.catalyst.plans.logical.BatchEvalPythonUDTF;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.IntegerType$;
import org.apache.spark.sql.types.Metadata$;
import org.apache.spark.sql.types.StringType$;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EvalPythonUDTFColumnLineageVisitorTest {
  // PythonEvalType.SQL_TABLE_UDF and PythonEvalType.SQL_ARROW_TABLE_UDF
  private static final int TABLE_UDF = 300;
  private static final int ARROW_TABLE_UDF = 301;

  ColumnLevelLineageBuilder builder = mock(ColumnLevelLineageBuilder.class);
  ColumnLevelLineageContext context = mock(ColumnLevelLineageContext.class);
  EvalPythonUDTFColumnLineageVisitor visitor =
      new EvalPythonUDTFColumnLineageVisitor(mock(OpenLineageContext.class));

  // columns of the child: the tests pass a and b to the UDTF and c through
  AttributeReference a = attribute("a", 1, StringType$.MODULE$);
  AttributeReference b = attribute("b", 2, StringType$.MODULE$);
  AttributeReference c = attribute("c", 3, StringType$.MODULE$);
  // columns of the rows the UDTF returns
  AttributeReference x = attribute("x", 11, IntegerType$.MODULE$);
  AttributeReference y = attribute("y", 12, IntegerType$.MODULE$);

  @BeforeEach
  void setup() {
    when(context.getBuilder()).thenReturn(builder);
  }

  @Test
  void testCollectsDependenciesOfBatchEvalPythonUDTF() {
    // SELECT t.c, u.x, u.y FROM t, LATERAL my_udtf(t.a, t.b) u
    PythonUDTF udtf = pythonUdtf(TABLE_UDF, a, b);

    visitor.collectExpressionDependencies(context, batchEvalPythonUdtf(udtf));

    TransformationInfo transformation = TransformationInfo.transformation(udtf.sql());
    verify(builder).addDependency(x.exprId(), a.exprId(), "x", transformation);
    verify(builder).addDependency(x.exprId(), b.exprId(), "x", transformation);
    verify(builder).addDependency(y.exprId(), a.exprId(), "y", transformation);
    verify(builder).addDependency(y.exprId(), b.exprId(), "y", transformation);
    verifyNoMoreInteractions(builder);
  }

  @Test
  void testCollectsDependenciesOfArrowEvalPythonUDTF() {
    // the same with @udtf(useArrow=True)
    PythonUDTF udtf = pythonUdtf(ARROW_TABLE_UDF, a, b);
    ArrowEvalPythonUDTF node =
        new ArrowEvalPythonUDTF(
            udtf,
            ScalaConversionUtils.fromList(Arrays.<Attribute>asList(c)),
            ScalaConversionUtils.fromList(Arrays.<Attribute>asList(x, y)),
            mock(LogicalPlan.class),
            ARROW_TABLE_UDF);

    visitor.collectExpressionDependencies(context, node);

    TransformationInfo transformation = TransformationInfo.transformation(udtf.sql());
    verify(builder).addDependency(x.exprId(), a.exprId(), "x", transformation);
    verify(builder).addDependency(x.exprId(), b.exprId(), "x", transformation);
    verify(builder).addDependency(y.exprId(), a.exprId(), "y", transformation);
    verify(builder).addDependency(y.exprId(), b.exprId(), "y", transformation);
    verifyNoMoreInteractions(builder);
  }

  @Test
  void testKeepsMaskingOfArgument() {
    // SELECT t.c, u.x, u.y FROM t, LATERAL my_udtf(sha1(t.a), t.b) u: the UDTF is not masking,
    // its first argument is
    PythonUDTF udtf = pythonUdtf(TABLE_UDF, new Sha1(a), b);

    visitor.collectExpressionDependencies(context, batchEvalPythonUdtf(udtf));

    TransformationInfo masked = TransformationInfo.transformation(udtf.sql(), true);
    TransformationInfo notMasked = TransformationInfo.transformation(udtf.sql(), false);
    verify(builder).addDependency(x.exprId(), a.exprId(), "x", masked);
    verify(builder).addDependency(x.exprId(), b.exprId(), "x", notMasked);
    verify(builder).addDependency(y.exprId(), a.exprId(), "y", masked);
    verify(builder).addDependency(y.exprId(), b.exprId(), "y", notMasked);
    verifyNoMoreInteractions(builder);
  }

  @Test
  void testRecordsNothingForLiteralArguments() {
    // SELECT t.c, u.x, u.y FROM t, LATERAL my_udtf(1, 2) u
    PythonUDTF udtf = pythonUdtf(TABLE_UDF, Literal$.MODULE$.apply(1), Literal$.MODULE$.apply(2));

    visitor.collectExpressionDependencies(context, batchEvalPythonUdtf(udtf));

    verifyNoInteractions(builder);
  }

  @Test
  void testIgnoresOtherOperators() {
    visitor.collectExpressionDependencies(context, mock(LogicalPlan.class));

    verifyNoInteractions(builder);
  }

  private BatchEvalPythonUDTF batchEvalPythonUdtf(PythonUDTF udtf) {
    return new BatchEvalPythonUDTF(
        udtf,
        ScalaConversionUtils.fromList(Arrays.<Attribute>asList(c)),
        ScalaConversionUtils.fromList(Arrays.<Attribute>asList(x, y)),
        mock(LogicalPlan.class));
  }

  private static PythonUDTF pythonUdtf(int evalType, Expression... arguments) {
    return new PythonUDTF(
        "my_udtf",
        mock(PythonFunction.class),
        new StructType().add("x", IntegerType$.MODULE$).add("y", IntegerType$.MODULE$),
        ScalaConversionUtils.fromList(Arrays.asList(arguments)),
        evalType,
        true,
        ExprId.apply(40));
  }

  private static AttributeReference attribute(String name, long exprId, DataType dataType) {
    return new AttributeReference(
        name,
        dataType,
        true,
        Metadata$.MODULE$.empty(),
        ExprId.apply(exprId),
        ScalaConversionUtils.asScalaSeqEmpty());
  }
}
