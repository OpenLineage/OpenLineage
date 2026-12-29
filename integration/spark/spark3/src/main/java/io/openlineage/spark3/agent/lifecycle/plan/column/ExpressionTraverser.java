/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import static io.openlineage.spark.agent.util.ScalaConversionUtils.fromSeq;
import static java.util.Objects.nonNull;

import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark3.agent.lifecycle.plan.column.visitors.expression.ExpressionVisitor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Crc32;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.HiveHash;
import org.apache.spark.sql.catalyst.expressions.Md5;
import org.apache.spark.sql.catalyst.expressions.Murmur3Hash;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.Sha1;
import org.apache.spark.sql.catalyst.expressions.Sha2;
import org.apache.spark.sql.catalyst.expressions.XxHash64;
import org.apache.spark.sql.catalyst.expressions.aggregate.Count;
import scala.runtime.AbstractPartialFunction;

@Slf4j
public class ExpressionTraverser {
  // Generally available masking expressions
  private static final List<Class> classes =
      Arrays.asList(
          Crc32.class,
          HiveHash.class,
          Md5.class,
          Murmur3Hash.class,
          Sha1.class,
          Sha2.class,
          XxHash64.class,
          Count.class);

  // Masking expressions not available in all supported versions
  private static final List<String> classNames =
      Collections.singletonList("org.apache.spark.sql.catalyst.expressions.Mask");

  private static Boolean isMasking(Expression expression) {
    return classes.stream().anyMatch(c -> c.equals(expression.getClass()))
        || classNames.stream().anyMatch(n -> n.equals(expression.getClass().getCanonicalName()));
  }

  private static final String SENTINEL_PREFIX_BASE = "__ol_ref_";
  private static final String SENTINEL_SUFFIX = "_z__";

  private final Expression expression;
  private final ExprId outputExpressionId;
  private final String outputExpressionString;
  private final TransformationInfo transformationInfo;
  private final ColumnLevelLineageBuilder builder;
  private final ExpressionTemplate template;
  private final VisitorFactory visitorFactory;

  private ExpressionTraverser(
      Expression expression,
      ExprId outputExpressionId,
      String outputExpressionString,
      TransformationInfo transformationInfo,
      ColumnLevelLineageBuilder builder,
      ExpressionTemplate template,
      VisitorFactory visitorFactory) {
    this.expression = expression;
    this.outputExpressionId = outputExpressionId;
    this.outputExpressionString = outputExpressionString;
    this.transformationInfo = transformationInfo;
    this.builder = builder;
    this.template = template;
    this.visitorFactory = visitorFactory;
  }

  public static ExpressionTraverser of(
      Expression expression, ExprId outputExpressionId, ColumnLevelLineageBuilder builder) {
    String sql = expression.sql();
    return of(
        expression,
        outputExpressionId,
        sql,
        TransformationInfo.identity(sql),
        builder,
        expression,
        sql);
  }

  public static ExpressionTraverser of(
      Expression expression,
      ExprId outputExpressionId,
      String outputExpressionString,
      TransformationInfo transformationInfo,
      ColumnLevelLineageBuilder builder) {
    return of(
        expression,
        outputExpressionId,
        outputExpressionString,
        transformationInfo,
        builder,
        expression,
        null);
  }

  public static ExpressionTraverser of(
      Expression expression,
      ExprId outputExpressionId,
      String outputExpressionString,
      TransformationInfo transformationInfo,
      ColumnLevelLineageBuilder builder,
      Expression templateExpression) {
    return of(
        expression,
        outputExpressionId,
        outputExpressionString,
        transformationInfo,
        builder,
        templateExpression,
        null);
  }

  private static ExpressionTraverser of(
      Expression expression,
      ExprId outputExpressionId,
      String outputExpressionString,
      TransformationInfo transformationInfo,
      ColumnLevelLineageBuilder builder,
      Expression templateExpression,
      String originalTemplateSql) {
    ExpressionTemplate template =
        builder.isDescriptionsEnabled()
            ? buildTemplate(
                templateExpression, transformationInfo.getDescription(), originalTemplateSql)
            : null;
    return new ExpressionTraverser(
        expression,
        outputExpressionId,
        outputExpressionString,
        transformationInfo,
        builder,
        template,
        new VisitorFactory());
  }

  /**
   * Builds an {@link ExpressionTemplate} from a Catalyst {@link Expression} by replacing leaf
   * {@link AttributeReference} nodes with collision-free ASCII sentinel attributes, rendering
   * {@code sql()} once, and splitting into {@link ExpressionTemplate.Text} and {@link
   * ExpressionTemplate.Ref} segments.
   */
  public static ExpressionTemplate buildTemplate(Expression root, String fallbackSql) {
    return buildTemplate(root, fallbackSql, root != null ? root.sql() : "");
  }

  /**
   * Variant of {@link #buildTemplate(Expression, String)} accepting precomputed {@code originalSql}
   * for collision avoidance so callers that already evaluated {@code root.sql()} avoid computing it
   * a second time.
   */
  public static ExpressionTemplate buildTemplate(
      Expression root, String fallbackSql, String originalSql) {
    if (root == null) {
      return null;
    }
    String avoidSql = fallbackSql != null ? fallbackSql : "";
    String rootSql = originalSql != null ? originalSql : root.sql();
    String prefix = pickSentinelPrefix(avoidSql, rootSql);
    List<ExpressionTemplate.Ref> refs = new ArrayList<>();
    Expression transformed =
        root.transform(
            new AbstractPartialFunction<Expression, Expression>() {
              @Override
              public boolean isDefinedAt(Expression expr) {
                return expr instanceof AttributeReference;
              }

              @Override
              public Expression apply(Expression expr) {
                AttributeReference attr = (AttributeReference) expr;
                int idx = refs.size();
                refs.add(new ExpressionTemplate.Ref(attr.exprId(), attr.sql()));
                String sentinelName = prefix + idx + SENTINEL_SUFFIX;
                return new AttributeReference(
                    sentinelName,
                    attr.dataType(),
                    attr.nullable(),
                    attr.metadata(),
                    NamedExpression.newExprId(),
                    ScalaConversionUtils.<String>asScalaSeqEmpty());
              }
            });
    if (refs.isEmpty()) {
      return ExpressionTemplate.literal(avoidSql);
    }
    return splitTemplate(transformed.sql(), prefix, refs);
  }

  private static String pickSentinelPrefix(String avoidSql, String rootSql) {
    String prefix = SENTINEL_PREFIX_BASE;
    int attempt = 0;
    while (avoidSql.contains(prefix) || rootSql.contains(prefix)) {
      prefix = SENTINEL_PREFIX_BASE + attempt++ + "_";
    }
    return prefix;
  }

  static ExpressionTemplate splitTemplate(
      String sql, String prefix, List<ExpressionTemplate.Ref> refs) {
    List<ExpressionTemplate.Segment> segments = new ArrayList<>(refs.size() * 2 + 1);
    int pos = 0;
    int prefixLen = prefix.length();
    int suffixLen = SENTINEL_SUFFIX.length();
    while (pos < sql.length()) {
      int start = sql.indexOf(prefix, pos);
      if (start < 0) {
        segments.add(new ExpressionTemplate.Text(sql.substring(pos)));
        break;
      }
      int end = sql.indexOf(SENTINEL_SUFFIX, start + prefixLen);
      if (end < 0) {
        segments.add(new ExpressionTemplate.Text(sql.substring(pos)));
        break;
      }
      int idx = parseSentinelIndex(sql, start + prefixLen, end, refs.size());
      if (idx < 0) {
        // Unexpected literal collision whose payload is not a valid in-bounds index:
        // preserve the prefix as literal text and continue scanning after it.
        segments.add(new ExpressionTemplate.Text(sql.substring(pos, start + prefixLen)));
        pos = start + prefixLen;
        continue;
      }
      if (start > pos) {
        segments.add(new ExpressionTemplate.Text(sql.substring(pos, start)));
      }
      segments.add(refs.get(idx));
      pos = end + suffixLen;
    }
    return ExpressionTemplate.of(segments);
  }

  private static int parseSentinelIndex(String sql, int from, int to, int maxExclusive) {
    if (from >= to || (to - from > 1 && sql.charAt(from) == '0')) {
      return -1;
    }
    long value = 0;
    for (int i = from; i < to; i++) {
      char c = sql.charAt(i);
      if (c < '0' || c > '9') {
        return -1;
      }
      value = value * 10 + (c - '0');
      if (value >= maxExclusive) {
        return -1;
      }
    }
    return (int) value;
  }

  public ExpressionTraverser copyFor(Expression expression) {
    return new ExpressionTraverser(
        expression,
        this.outputExpressionId,
        this.outputExpressionString,
        this.transformationInfo,
        this.builder,
        this.template,
        this.visitorFactory);
  }

  public ExpressionTraverser copyFor(Expression expression, TransformationInfo transformationInfo) {
    return new ExpressionTraverser(
        expression,
        this.outputExpressionId,
        this.outputExpressionString,
        this.transformationInfo.merge(transformationInfo),
        this.builder,
        this.template,
        this.visitorFactory);
  }

  public void traverse() {
    if (isLeafNode()) {
      AttributeReference attRef = (AttributeReference) expression;
      if (!attRef.exprId().equals(outputExpressionId)) {
        addDependency(attRef.exprId());
      }
      return;
    }

    for (ExpressionVisitor v : visitorFactory.expressionVisitors()) {
      if (v.isDefinedAt(expression)) {
        v.apply(expression, this);
        return;
      }
    }
    if (shouldFallbackToGenericHandling()) {
      fromSeq(expression.children())
          .forEach(
              child ->
                  copyFor(child, TransformationInfo.transformation(isMasking(expression)))
                      .traverse());
    }
  }

  public void addDependency(ExprId inputExprId) {
    addDependency(inputExprId, TransformationInfo.identity());
  }

  public void addDependency(ExprId inputExprId, TransformationInfo transformationInfo) {
    TransformationInfo merged = this.transformationInfo.merge(transformationInfo);
    if (template != null) {
      builder.addDependency(
          outputExpressionId, inputExprId, outputExpressionString, merged, template);
    } else {
      builder.addDependency(outputExpressionId, inputExprId, outputExpressionString, merged);
    }
  }

  private boolean isLeafNode() {
    return expression instanceof AttributeReference;
  }

  private boolean shouldFallbackToGenericHandling() {
    return nonNull(expression) && nonNull(expression.children());
  }
}
