/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.spark.sql.catalyst.expressions.ExprId;

@AllArgsConstructor
class Dependency {
  private static final String QUOTED_NAME = "`(?:[^`]|``)*+`";
  private static final String NAME = "(?:\\w+|" + QUOTED_NAME + ")";
  private static final String LITERAL = "'(?:[^'\\\\]++|\\\\.)*+'";

  @Getter private ExprId exprId;
  @Getter private String outputExpression;
  @Getter private TransformationInfo transformationInfo;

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
        && Objects.equals(transformationInfo, that.transformationInfo);
  }

  @Override
  public int hashCode() {
    return Objects.hash(exprId, outputExpression, transformationInfo);
  }

  public Dependency merge(Dependency dependency) {
    if (this.transformationInfo != null) {
      TransformationInfo merged =
          this.transformationInfo.merge(
              dependency.getTransformationInfo(),
              (a, b) -> replaceReferences(a, dependency.outputExpression, b));

      if (merged.equals(dependency.getTransformationInfo())) {
        // exactly the same dependency would work
        return dependency;
      } else {
        return new Dependency(dependency.exprId, dependency.outputExpression, merged);
      }
    }
    return new Dependency(dependency.exprId, "", null);
  }

  /**
   * Replaces the references to a column in a SQL expression, along with their qualifiers. The same
   * text in the name of a function, another column or an alias, or in a literal, is left as it is.
   * When the references differ, like q.a and r.a, the expression is returned unchanged.
   */
  private static String replaceReferences(String sql, String column, String replacement) {
    if (column.isEmpty() || replacement.isEmpty() || replacement.equals(column)) {
      return sql;
    }
    if (sql.equals(column)) {
      return replacement;
    }
    // the limit is there because the regex recurses for each qualifier
    String reference = "(?:" + NAME + "\\.){0,50}" + nameRegex(column);
    Matcher matcher =
        Pattern.compile(
                "(?<![\\w`.]|\\bAS )(" + reference + ")(?![\\w`(])|" + QUOTED_NAME + "|" + LITERAL)
            .matcher(sql);
    String replaced = null;
    StringBuffer result = new StringBuffer();
    while (matcher.find()) {
      String found = matcher.group(1);
      if (found == null) {
        continue;
      }
      if (replaced != null && !replaced.equals(found)) {
        // the text does not tell if these are the same column
        return sql;
      }
      replaced = found;
      matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
    }
    return matcher.appendTail(result).toString();
  }

  /**
   * A regex for the name as it is in the SQL. UnionVisitor, and Spark before 3.4, give it without
   * the quotes.
   */
  private static String nameRegex(String column) {
    if (column.matches("[a-zA-Z_]\\w*")) {
      return column;
    }
    String quoted = Pattern.quote("`" + column.replace("`", "``") + "`");
    boolean canBeUnquoted =
        column.matches(NAME + "(?:\\." + NAME + ")*+") && !column.matches("\\d+");
    return canBeUnquoted ? "(?:" + Pattern.quote(column) + "|" + quoted + ")" : quoted;
  }
}
