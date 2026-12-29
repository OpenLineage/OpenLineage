/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.spark.sql.catalyst.expressions.ExprId;

/**
 * Test-only comparator implementing all four column lineage description merge strategies:
 *
 * <ul>
 *   <li>{@link Strategy#MAIN_REPLACE}: {@code origin/main} ({@code String.replace})
 *   <li>{@link Strategy#PR_5304_REGEX}: exact regex from PR #5304 ({@code 76e5317bd})
 *   <li>{@link Strategy#OPTION_C_REGEX}: PR #5304 with tightened lookahead, quoted root match,
 *       precompiled patterns, and leading identifier char check
 *   <li>{@link Strategy#OPTION_B_TEMPLATE}: {@link ExpressionTemplate} keyed by {@link ExprId}
 * </ul>
 */
final class DescriptionMergerComparison {

  enum Strategy {
    MAIN_REPLACE,
    PR_5304_REGEX,
    OPTION_C_REGEX,
    OPTION_B_TEMPLATE
  }

  static final String STACK_OVERFLOW_SENTINEL = "<STACK_OVERFLOW>";

  private static final String NON_CAPTURING_GROUP = "(?:";
  private static final String QUOTED_NAME = "`(?:[^`]|``)*+`";
  private static final String NAME = "(?:\\w+|" + QUOTED_NAME + ")";
  private static final String LITERAL = "'(?:[^'\\\\]++|\\\\.)*+'";

  // Option C precompiled patterns
  private static final Pattern OPTION_C_SIMPLE_IDENT = Pattern.compile("[a-zA-Z_]\\w*");
  private static final Pattern OPTION_C_CAN_BE_UNQUOTED =
      Pattern.compile("(?:[a-zA-Z_]\\w*|" + QUOTED_NAME + ")(?:\\.(?:\\w+|" + QUOTED_NAME + "))*+");

  private DescriptionMergerComparison() {}

  /** Single-hop merge for string-based strategies (or literal/template fallback for Option B). */
  static String mergeSingleHop(
      Strategy strategy,
      ExprId outerExprId,
      String outerDesc,
      ExpressionTemplate outerTemplate,
      ExprId innerExprId,
      String innerOutputExpr,
      String innerDesc,
      ExpressionTemplate innerTemplate) {
    try {
      switch (strategy) {
        case MAIN_REPLACE:
          return outerDesc.replace(innerOutputExpr, innerDesc);
        case PR_5304_REGEX:
          return pr5304ReplaceReferences(outerDesc, innerOutputExpr, innerDesc);
        case OPTION_C_REGEX:
          return optionCReplaceReferences(outerDesc, innerOutputExpr, innerDesc);
        case OPTION_B_TEMPLATE:
          {
            Dependency outer =
                new Dependency(
                    outerExprId, "out", TransformationInfo.identity(outerDesc), outerTemplate);
            Dependency inner =
                new Dependency(
                    innerExprId,
                    innerOutputExpr,
                    TransformationInfo.identity(innerDesc),
                    innerTemplate);
            return outer.merge(inner).getTransformationInfo().getDescription();
          }
        default:
          throw new IllegalArgumentException("Unknown strategy: " + strategy);
      }
    } catch (StackOverflowError e) {
      return STACK_OVERFLOW_SENTINEL;
    }
  }

  /** Step descriptor for multi-hop chain tests. */
  static final class Hop {
    final ExprId outerExprId;
    final ExprId innerExprId;
    final String innerOutputExpr;
    final String innerDesc;
    final ExpressionTemplate innerTemplate;

    Hop(
        ExprId outerExprId,
        ExprId innerExprId,
        String innerOutputExpr,
        String innerDesc,
        ExpressionTemplate innerTemplate) {
      this.outerExprId = outerExprId;
      this.innerExprId = innerExprId;
      this.innerOutputExpr = innerOutputExpr;
      this.innerDesc = innerDesc;
      this.innerTemplate = innerTemplate;
    }
  }

  static String mergeChain(
      Strategy strategy,
      ExprId rootExprId,
      String rootDesc,
      ExpressionTemplate rootTemplate,
      List<Hop> hops) {
    try {
      if (strategy == Strategy.OPTION_B_TEMPLATE) {
        Dependency current =
            new Dependency(
                rootExprId, rootDesc, TransformationInfo.identity(rootDesc), rootTemplate);
        for (Hop hop : hops) {
          Dependency inner =
              new Dependency(
                  hop.innerExprId,
                  hop.innerOutputExpr,
                  TransformationInfo.identity(hop.innerDesc),
                  hop.innerTemplate);
          current = current.merge(inner, false);
        }
        return current.getRenderedTransformationInfo().getDescription();
      }
      String current = rootDesc;
      for (Hop hop : hops) {
        if (hop.innerDesc.isEmpty()) {
          continue;
        }
        current =
            mergeSingleHop(
                strategy,
                hop.outerExprId,
                current,
                null,
                hop.innerExprId,
                hop.innerOutputExpr,
                hop.innerDesc,
                null);
        if (STACK_OVERFLOW_SENTINEL.equals(current)) {
          return current;
        }
      }
      return current;
    } catch (StackOverflowError e) {
      return STACK_OVERFLOW_SENTINEL;
    }
  }

  /**
   * Exact regex implementation copied from {@code refs/remotes/origin/pr-5304} ({@code 76e5317bd})
   * {@code Dependency.java}.
   */
  static String pr5304ReplaceReferences(String sql, String column, String replacement) {
    if (column.isEmpty() || replacement.isEmpty() || replacement.equals(column)) {
      return sql;
    }
    if (sql.equals(column)) {
      return replacement;
    }
    String reference = NON_CAPTURING_GROUP + NAME + "\\.)*" + pr5304NameRegex(column);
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
        return sql;
      }
      replaced = found;
      matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
    }
    return matcher.appendTail(result).toString();
  }

  private static String pr5304NameRegex(String column) {
    if (column.matches("[a-zA-Z_]\\w*")) {
      return column;
    }
    String quoted = Pattern.quote("`" + column.replace("`", "``") + "`");
    boolean canBeUnquoted =
        column.matches(NAME + "(?:\\." + NAME + ")*+") && !column.matches("\\d+");
    return canBeUnquoted
        ? NON_CAPTURING_GROUP + Pattern.quote(column) + "|" + quoted + ")"
        : quoted;
  }

  /**
   * Option C: PR #5304 with tightened lookahead {@code (?![\\w`(:]|\\.(?!`))}, quoted root check,
   * precompiled patterns, and {@code [a-zA-Z_]} leading char in {@code canBeUnquoted}.
   */
  static String optionCReplaceReferences(String sql, String column, String replacement) {
    if (column.isEmpty() || replacement.isEmpty() || replacement.equals(column)) {
      return sql;
    }
    String quotedColumn = quote(column);
    if (sql.equals(column) || sql.equals(quotedColumn)) {
      return replacement;
    }
    String reference =
        NON_CAPTURING_GROUP + NAME + "\\.)*" + optionCNameRegex(column, quotedColumn);
    Matcher matcher =
        Pattern.compile(
                "(?<![\\w`.]|\\bAS )("
                    + reference
                    + ")(?![\\w`(:]|\\.(?!`))|"
                    + QUOTED_NAME
                    + "|"
                    + LITERAL)
            .matcher(sql);
    String replaced = null;
    StringBuffer result = new StringBuffer();
    while (matcher.find()) {
      String found = matcher.group(1);
      if (found == null) {
        continue;
      }
      if (replaced != null && !replaced.equals(found)) {
        return sql;
      }
      replaced = found;
      matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
    }
    return matcher.appendTail(result).toString();
  }

  private static String optionCNameRegex(String column, String quotedColumn) {
    if (OPTION_C_SIMPLE_IDENT.matcher(column).matches()) {
      return column;
    }
    String quoted = Pattern.quote(quotedColumn);
    boolean canBeUnquoted = OPTION_C_CAN_BE_UNQUOTED.matcher(column).matches();
    return canBeUnquoted
        ? NON_CAPTURING_GROUP + Pattern.quote(column) + "|" + quoted + ")"
        : quoted;
  }

  private static String quote(String name) {
    return "`" + name.replace("`", "``") + "`";
  }
}
