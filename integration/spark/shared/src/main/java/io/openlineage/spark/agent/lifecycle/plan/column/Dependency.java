/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import java.util.Objects;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.spark.sql.catalyst.expressions.ExprId;

@AllArgsConstructor
class Dependency {
  @Getter private ExprId exprId;
  @Getter private String outputExpression;
  @Getter private TransformationInfo transformationInfo;
  @Getter private ExpressionTemplate template;

  Dependency(ExprId exprId, String outputExpression, TransformationInfo transformationInfo) {
    this(exprId, outputExpression, transformationInfo, null);
  }

  @Override
  public String toString() {
    return "Dependency("
        + exprId
        + ", "
        + outputExpression
        + ", "
        + transformationInfo.getType()
        + ", "
        + transformationInfo.getSubType()
        + ')';
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Dependency that = (Dependency) o;
    return Objects.equals(exprId, that.exprId)
        && Objects.equals(outputExpression, that.outputExpression)
        && Objects.equals(transformationInfo, that.transformationInfo)
        && Objects.equals(template, that.template);
  }

  @Override
  public int hashCode() {
    return Objects.hash(exprId, outputExpression, transformationInfo, template);
  }

  TransformationInfo getRenderedTransformationInfo() {
    if (transformationInfo == null || template == null) {
      return transformationInfo;
    }
    return transformationInfo.withDescription(template.render());
  }

  public Dependency merge(Dependency dependency) {
    return merge(dependency, true);
  }

  Dependency merge(Dependency dependency, boolean renderDescription) {
    if (this.transformationInfo == null) {
      return new Dependency(dependency.exprId, "", null, null);
    }
    if (dependency.getTransformationInfo() == null) {
      return new Dependency(dependency.exprId, "", null, null);
    }

    ExpressionTemplate mergedTemplate = mergeTemplate(dependency);
    TransformationInfo merged =
        this.transformationInfo.merge(
            dependency.getTransformationInfo(),
            (a, b) -> renderDescription && mergedTemplate != null ? mergedTemplate.render() : "");

    if (merged.equals(dependency.getTransformationInfo())
        && Objects.equals(mergedTemplate, dependency.getTemplate())) {
      // exactly the same dependency would work
      return dependency;
    }
    return new Dependency(dependency.exprId, dependency.outputExpression, merged, mergedTemplate);
  }

  private ExpressionTemplate mergeTemplate(Dependency inner) {
    ExpressionTemplate outerTpl =
        this.template != null
            ? this.template
            : effectiveLiteral(this.transformationInfo.getDescription());
    ExpressionTemplate innerTpl =
        inner.template != null
            ? inner.template
            : effectiveLiteral(inner.transformationInfo.getDescription());

    if (innerTpl == null
        || innerTpl.isEmpty()
        || innerTpl.isSingleRefWithFallback(inner.exprId, inner.outputExpression)) {
      // Identity pass-through (e.g. CteVisitor, InMemoryRelation, QueryRelation collector, or
      // unchanged single-ref attribute rename like Expand/Union with the same fallback SQL):
      // preserve outer template and rebind Ref(this.exprId) -> Ref(inner.exprId) for later hops.
      return outerTpl != null ? outerTpl.rebind(this.exprId, inner.exprId) : null;
    }
    if (outerTpl == null || outerTpl.isEmpty()) {
      return innerTpl;
    }
    return outerTpl.substitute(this.exprId, innerTpl);
  }

  private static ExpressionTemplate effectiveLiteral(String description) {
    return (description == null || description.isEmpty())
        ? null
        : ExpressionTemplate.literal(description);
  }
}
