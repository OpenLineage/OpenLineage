/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.spark.sql.catalyst.expressions.ExprId;

/**
 * Immutable SQL expression template whose column references are keyed by Catalyst {@link ExprId}
 * rather than textual column names.
 *
 * <p>Holds only plain Java {@link String}s and {@link ExprId}s (never Catalyst {@code Expression},
 * {@code LogicalPlan}, {@code SparkPlan}, or {@code SparkSession} references) so retaining
 * templates inside {@link Dependency} cannot leak query plans or Spark state.
 */
public final class ExpressionTemplate {

  /** Maximum number of segments allowed after substitution to bound diamond DAG expansion. */
  public static final int MAX_SEGMENTS = 1024;

  /** Maximum rendered SQL length allowed after substitution to bound memory and CPU. */
  public static final int MAX_RENDERED_LENGTH = 8192;

  private static final ExpressionTemplate EMPTY =
      new ExpressionTemplate(Collections.emptyList(), 0);

  /** Immutable piece of an {@link ExpressionTemplate}. */
  public interface Segment {}

  /** Literal SQL text fragment that is never re-scanned during substitution. */
  public static final class Text implements Segment {
    private final String value;

    public Text(String value) {
      this.value = value == null ? "" : value;
    }

    public String getValue() {
      return value;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;
      Text text = (Text) o;
      return value.equals(text.value);
    }

    @Override
    public int hashCode() {
      return value.hashCode();
    }

    @Override
    public String toString() {
      return "Text(" + value + ")";
    }
  }

  /** Placeholder slot referencing an upstream expression by {@link ExprId}. */
  public static final class Ref implements Segment {
    private final ExprId exprId;
    private final String fallbackSql;

    public Ref(ExprId exprId, String fallbackSql) {
      this.exprId = Objects.requireNonNull(exprId, "exprId must not be null");
      this.fallbackSql = fallbackSql == null ? "" : fallbackSql;
    }

    public ExprId getExprId() {
      return exprId;
    }

    public String getFallbackSql() {
      return fallbackSql;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;
      Ref ref = (Ref) o;
      return exprId.equals(ref.exprId) && fallbackSql.equals(ref.fallbackSql);
    }

    @Override
    public int hashCode() {
      return Objects.hash(exprId, fallbackSql);
    }

    @Override
    public String toString() {
      return "Ref(" + exprId + ", " + fallbackSql + ")";
    }
  }

  private final List<Segment> segments;
  private final int renderedLength;

  private ExpressionTemplate(List<Segment> segments, int renderedLength) {
    this.segments = segments;
    this.renderedLength = renderedLength;
  }

  /** Returns an empty template that renders to {@code ""}. */
  public static ExpressionTemplate empty() {
    return EMPTY;
  }

  /** Returns a template containing a single {@link Ref} slot. */
  public static ExpressionTemplate ref(ExprId exprId, String fallbackSql) {
    Objects.requireNonNull(exprId, "exprId must not be null");
    String sql = fallbackSql == null ? "" : fallbackSql;
    return new ExpressionTemplate(Collections.singletonList(new Ref(exprId, sql)), sql.length());
  }

  /** Returns a template containing a single literal {@link Text} segment. */
  public static ExpressionTemplate literal(String text) {
    if (text == null || text.isEmpty()) {
      return EMPTY;
    }
    return new ExpressionTemplate(Collections.singletonList(new Text(text)), text.length());
  }

  /**
   * Builds a canonical immutable template from {@code segments}, dropping empty {@link Text}
   * segments and coalescing adjacent {@link Text} segments.
   */
  public static ExpressionTemplate of(List<Segment> segments) {
    if (segments == null || segments.isEmpty()) {
      return EMPTY;
    }
    List<Segment> normalized = new ArrayList<>(segments.size());
    int totalLen = 0;
    StringBuilder pendingText = null;
    for (Segment segment : segments) {
      if (segment == null) {
        continue;
      }
      if (segment instanceof Text) {
        String value = ((Text) segment).getValue();
        if (value.isEmpty()) {
          continue;
        }
        if (pendingText == null) {
          pendingText = new StringBuilder(value);
        } else {
          pendingText.append(value);
        }
        totalLen += value.length();
      } else if (segment instanceof Ref) {
        if (pendingText != null) {
          normalized.add(new Text(pendingText.toString()));
          pendingText = null;
        }
        normalized.add(segment);
        totalLen += ((Ref) segment).getFallbackSql().length();
      }
    }
    if (pendingText != null) {
      normalized.add(new Text(pendingText.toString()));
    }
    if (normalized.isEmpty()) {
      return EMPTY;
    }
    return new ExpressionTemplate(Collections.unmodifiableList(normalized), totalLen);
  }

  public List<Segment> getSegments() {
    return segments;
  }

  public boolean isEmpty() {
    return segments.isEmpty();
  }

  public int getRenderedLength() {
    return renderedLength;
  }

  /** Returns {@code true} if this template contains at least one {@link Ref} for {@code target}. */
  public boolean containsRef(ExprId target) {
    if (target == null) {
      return false;
    }
    for (Segment segment : segments) {
      if (segment instanceof Ref && target.equals(((Ref) segment).getExprId())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns {@code true} if this template is solely a single {@link Ref} matching both {@code
   * exprId} and {@code fallbackSql} (an unchanged identity pass-through).
   */
  public boolean isSingleRefWithFallback(ExprId exprId, String fallbackSql) {
    if (segments.size() != 1 || exprId == null || fallbackSql == null) {
      return false;
    }
    Segment only = segments.get(0);
    if (!(only instanceof Ref)) {
      return false;
    }
    Ref ref = (Ref) only;
    return exprId.equals(ref.getExprId()) && fallbackSql.equals(ref.getFallbackSql());
  }

  /**
   * Rebinds every {@link Ref} matching {@code from} to {@code to}, preserving each slot's fallback
   * SQL. Used for empty-description identity pass-throughs (e.g. CTEs and cached relations) so
   * downstream hops still match the upstream {@link ExprId}.
   */
  public ExpressionTemplate rebind(ExprId from, ExprId to) {
    if (from == null || to == null || from.equals(to) || !containsRef(from)) {
      return this;
    }
    List<Segment> rebound = new ArrayList<>(segments.size());
    for (Segment segment : segments) {
      if (segment instanceof Ref && from.equals(((Ref) segment).getExprId())) {
        rebound.add(new Ref(to, ((Ref) segment).getFallbackSql()));
      } else {
        rebound.add(segment);
      }
    }
    return new ExpressionTemplate(Collections.unmodifiableList(rebound), renderedLength);
  }

  /**
   * Replaces only {@link Ref} slots matching {@code target} with {@code replacement}'s segments.
   * {@link Text} segments are never re-scanned.
   *
   * <p>Returns {@code this} unchanged if:
   *
   * <ul>
   *   <li>{@code target} is not present in this template,
   *   <li>{@code replacement} is {@code null} or empty,
   *   <li>{@code replacement} itself references {@code target} (direct cycle guard), or
   *   <li>expanding would exceed {@link #MAX_SEGMENTS} or {@link #MAX_RENDERED_LENGTH}.
   * </ul>
   */
  public ExpressionTemplate substitute(ExprId target, ExpressionTemplate replacement) {
    if (target == null || replacement == null || replacement.isEmpty()) {
      return this;
    }
    int matches = 0;
    long matchedFallbackLen = 0;
    for (Segment segment : segments) {
      if (segment instanceof Ref) {
        Ref ref = (Ref) segment;
        if (target.equals(ref.getExprId())) {
          matches++;
          matchedFallbackLen += ref.getFallbackSql().length();
        }
      }
    }
    if (matches == 0) {
      return this;
    }
    // Guard against direct self-recursion cycles.
    if (replacement.containsRef(target)) {
      return this;
    }
    // Bound exponential expansion on diamond DAGs and unbounded growth on cycles.
    long projectedSegments =
        (long) segments.size() - matches + (long) matches * replacement.segments.size();
    long projectedLength =
        (long) renderedLength - matchedFallbackLen + (long) matches * replacement.renderedLength;
    if (projectedSegments > MAX_SEGMENTS || projectedLength > MAX_RENDERED_LENGTH) {
      return this;
    }
    List<Segment> expanded = new ArrayList<>((int) projectedSegments);
    for (Segment segment : segments) {
      if (segment instanceof Ref && target.equals(((Ref) segment).getExprId())) {
        expanded.addAll(replacement.segments);
      } else {
        expanded.add(segment);
      }
    }
    return of(expanded);
  }

  /** Renders this template sequentially in O(n) by concatenating text and fallback SQL. */
  public String render() {
    if (segments.isEmpty()) {
      return "";
    }
    if (segments.size() == 1) {
      Segment only = segments.get(0);
      return only instanceof Text ? ((Text) only).getValue() : ((Ref) only).getFallbackSql();
    }
    StringBuilder sb = new StringBuilder(renderedLength);
    for (Segment segment : segments) {
      if (segment instanceof Text) {
        sb.append(((Text) segment).getValue());
      } else {
        sb.append(((Ref) segment).getFallbackSql());
      }
    }
    return sb.toString();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExpressionTemplate that = (ExpressionTemplate) o;
    return segments.equals(that.segments);
  }

  @Override
  public int hashCode() {
    return segments.hashCode();
  }

  @Override
  public String toString() {
    return "ExpressionTemplate" + segments;
  }
}
