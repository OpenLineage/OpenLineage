/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import io.openlineage.client.utils.TransformationInfo;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;

/**
 * Reference to an output field of a checkpointed plan read by the plan being processed. Only
 * resolved into the inputs captured for it (see {@link CheckpointColumnLineage}) once a dependency
 * of an output field of the current plan actually reaches it.
 */
@AllArgsConstructor
@EqualsAndHashCode
class CheckpointField {
  private static final String QUOTED_IDENTIFIER = "quoted";
  private static final String IDENTIFIER = "identifier";

  private final CheckpointColumnLineage lineage;
  private final String fieldName;

  /**
   * Combines the transformations captured for the field's inputs with the transformation of a
   * dependency found within the current plan, the same way {@link Dependency#merge} combines
   * dependencies.
   */
  Stream<TransformedInput> resolve(Dependency dependency, boolean descriptionsEnabled) {
    TransformationInfo downstream = dependency.getTransformationInfo();
    Pattern reference = descriptionsEnabled ? referencePattern(fieldName) : null;
    return lineage.getFieldInputs(fieldName).stream()
        .map(
            captured -> {
              if (downstream == null || captured.getTransformationInfo() == null) {
                return new TransformedInput(captured.getInput(), downstream);
              }
              TransformationInfo merged =
                  downstream.merge(
                      captured.getTransformationInfo(),
                      (outer, inner) ->
                          reference != null ? substitute(outer, reference, fieldName, inner) : "");
              return new TransformedInput(captured.getInput(), merged);
            });
  }

  /**
   * Substitutes the description of the field's captured expression for references to the field in
   * the description of the downstream expression, as rendered by Spark's {@code Expression.sql()}.
   * Only unqualified references to the field are replaced, optionally backtick-quoted - not
   * occurrences within string literals, other identifiers, qualified names of other tables' columns
   * or function names. If there's no captured description, the reference is kept.
   */
  static String substitute(String outer, String fieldName, String inner) {
    return substitute(outer, referencePattern(fieldName), fieldName, inner);
  }

  private static String substitute(
      String outer, Pattern reference, String fieldName, String inner) {
    if (outer == null || inner == null || inner.isEmpty()) {
      return outer;
    }
    Matcher matcher = reference.matcher(outer);
    StringBuffer result = new StringBuffer();
    while (matcher.find()) {
      boolean isReference =
          matcher.group(QUOTED_IDENTIFIER) == null
              ? matcher.group(IDENTIFIER) != null
              : fieldName.equals(matcher.group(QUOTED_IDENTIFIER).replace("``", "`"))
                  && !isQualified(outer, matcher.start());
      matcher.appendReplacement(
          result, Matcher.quoteReplacement(isReference ? inner : matcher.group()));
    }
    matcher.appendTail(result);
    return result.toString();
  }

  private static boolean isQualified(String description, int identifierStart) {
    return identifierStart > 0 && description.charAt(identifierStart - 1) == '.';
  }

  /**
   * Matches, in order: a string literal (Spark escapes quotes and backslashes within them), a
   * backtick-quoted identifier, or an unquoted reference to the field - not part of another
   * identifier, not qualified and not a function name. Literals and quoted identifiers are matched
   * so that they're skipped as a whole, whatever they contain.
   */
  private static Pattern referencePattern(String fieldName) {
    return Pattern.compile(
        "'(?:[^'\\\\]|\\\\.)*'"
            + "|`(?<"
            + QUOTED_IDENTIFIER
            + ">(?:[^`]|``)*)`"
            + "|(?<"
            + IDENTIFIER
            + ">(?<![\\w.])"
            + Pattern.quote(fieldName)
            + "(?![\\w(]))");
  }
}
