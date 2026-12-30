/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.Strategy;
import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.mergeChain;
import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.mergeSingleHop;
import static org.assertj.core.api.Assertions.assertThat;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.Hop;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate.Ref;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate.Text;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Comprehensive 45+ case comparison suite across {@code MAIN_REPLACE}, {@code PR_5304_REGEX},
 * {@code OPTION_C_REGEX}, and {@code OPTION_B_TEMPLATE}. Asserts Option B passes all cases while
 * printing a full comparison table of results and pass/fail counts for all four strategies.
 */
@SuppressWarnings({"PMD.SystemPrintln", "PMD.AvoidDuplicateLiterals"})
class DescriptionMergerComparisonTest {

  private static final ExprId ID_A = ExprId.apply(1);
  private static final ExprId ID_B = ExprId.apply(2);
  private static final ExprId ID_C = ExprId.apply(3);
  private static final ExprId ID_X = ExprId.apply(4);
  private static final ExprId ID_Y = ExprId.apply(5);
  private static final ExprId ID_S = ExprId.apply(7);
  private static final ExprId ID_R = ExprId.apply(8);

  private static final class CaseResult {
    final String name;
    final String expected;
    final Map<Strategy, String> actuals = new EnumMap<>(Strategy.class);

    CaseResult(String name, String expected) {
      this.name = name;
      this.expected = expected;
    }

    boolean passed(Strategy s) {
      return expected.equals(actuals.get(s));
    }
  }

  private static ExpressionTemplate tpl(ExpressionTemplate.Segment... segments) {
    return ExpressionTemplate.of(Arrays.asList(segments));
  }

  private static Text t(String s) {
    return new Text(s);
  }

  private static Ref r(ExprId id, String sql) {
    return new Ref(id, sql);
  }

  private static CaseResult single(
      String name,
      String outerDesc,
      ExpressionTemplate outerTpl,
      String innerOutExpr,
      String innerDesc,
      ExpressionTemplate innerTpl,
      String expected) {
    CaseResult cr = new CaseResult(name, expected);
    for (Strategy s : Strategy.values()) {
      cr.actuals.put(
          s, mergeSingleHop(s, ID_A, outerDesc, outerTpl, ID_X, innerOutExpr, innerDesc, innerTpl));
    }
    return cr;
  }

  private static CaseResult chain(
      String name, String rootDesc, ExpressionTemplate rootTpl, List<Hop> hops, String expected) {
    CaseResult cr = new CaseResult(name, expected);
    for (Strategy s : Strategy.values()) {
      cr.actuals.put(s, mergeChain(s, ID_A, rootDesc, rootTpl, hops));
    }
    return cr;
  }

  @Test
  void testCompareAllFourStrategies() {
    List<CaseResult> cases = new ArrayList<>();

    // --- 1. Single-letter names & function collisions ---
    cases.add(
        single(
            "01_whole_description",
            "a",
            tpl(r(ID_A, "a")),
            "a",
            "t.x AS a",
            tpl(r(ID_X, "t.x"), t(" AS a")),
            "t.x AS a"));
    cases.add(
        single(
            "02_single_letter_in_max",
            "max(a) AS m",
            tpl(t("max("), r(ID_A, "a"), t(") AS m")),
            "a",
            "(x + y) AS a",
            tpl(t("("), r(ID_X, "x"), t(" + "), r(ID_Y, "y"), t(") AS a")),
            "max((x + y) AS a) AS m"));
    cases.add(
        single(
            "03_single_letter_in_sum_s",
            "sum(s) AS out",
            tpl(t("sum("), r(ID_A, "s"), t(") AS out")),
            "s",
            "(x + 1) AS s",
            tpl(t("("), r(ID_X, "x"), t(" + 1) AS s")),
            "sum((x + 1) AS s) AS out"));
    cases.add(
        single(
            "04_cast_col_a_as_string",
            "CAST(a AS STRING) AS c",
            tpl(t("CAST("), r(ID_A, "a"), t(" AS STRING) AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CAST(t.x AS STRING) AS c"));
    cases.add(
        single(
            "05_function_same_name_as_col",
            "sum(q.sum) AS sum",
            tpl(t("sum("), r(ID_A, "q.sum"), t(") AS sum")),
            "sum",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "sum(t.x) AS sum"));
    cases.add(
        single(
            "06_col_prefix_of_other_col",
            "(q.a + q.a_b) AS c",
            tpl(t("("), r(ID_A, "q.a"), t(" + "), r(ID_B, "q.a_b"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + q.a_b) AS c"));

    // --- 2. SQL keywords & aliases ---
    cases.add(
        single(
            "07_alias_matches_col_a",
            "max(q.a) AS a",
            tpl(t("max("), r(ID_A, "q.a"), t(") AS a")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "max(t.x) AS a"));
    cases.add(
        single(
            "08_alias_prefix_matches_col",
            "max(q.a) AS alias",
            tpl(t("max("), r(ID_A, "q.a"), t(") AS alias")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "max(t.x) AS alias"));
    cases.add(
        single(
            "09_keyword_case_col",
            "CASE WHEN q.case > 0 THEN 1 ELSE 0 END AS c",
            tpl(t("CASE WHEN "), r(ID_A, "q.case"), t(" > 0 THEN 1 ELSE 0 END AS c")),
            "case",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CASE WHEN t.x > 0 THEN 1 ELSE 0 END AS c"));
    cases.add(
        single(
            "10_keyword_date_col",
            "CAST(q.date AS DATE) AS d",
            tpl(t("CAST("), r(ID_A, "q.date"), t(" AS DATE) AS d")),
            "date",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CAST(t.x AS DATE) AS d"));

    // --- 3. String literals ---
    cases.add(
        single(
            "11_literal_matches_col",
            "concat(a, 'a') AS c",
            tpl(t("concat("), r(ID_A, "a"), t(", 'a') AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "concat(t.x, 'a') AS c"));
    cases.add(
        single(
            "12_literal_escaped_quote",
            "concat(q.a, 'a \\' a') AS c",
            tpl(t("concat("), r(ID_A, "q.a"), t(", 'a \\' a') AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "concat(t.x, 'a \\' a') AS c"));
    cases.add(
        single(
            "13_literal_only_matches_col",
            "concat(q.other, 'a') AS c",
            tpl(t("concat("), r(ID_B, "q.other"), t(", 'a') AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "concat(q.other, 'a') AS c"));

    // --- 4. Qualifier collisions ---
    cases.add(
        single(
            "14_qualifier_equals_col_a_dot_b",
            "(a.b + a) AS c",
            tpl(t("("), r(ID_B, "a.b"), t(" + "), r(ID_A, "a"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(a.b + t.x) AS c"));
    cases.add(
        single(
            "15_catalog_qualifier_collision",
            "(spark_catalog.default.t1.x + q.default) AS c",
            tpl(
                t("("),
                r(ID_B, "spark_catalog.default.t1.x"),
                t(" + "),
                r(ID_A, "q.default"),
                t(") AS c")),
            "default",
            "t2.d",
            tpl(r(ID_X, "t2.d")),
            "(spark_catalog.default.t1.x + t2.d) AS c"));
    cases.add(
        single(
            "16_qualified_outer_col_and_inner",
            "max(q.a) AS c",
            tpl(t("max("), r(ID_A, "q.a"), t(") AS c")),
            "q.a",
            "(x + y) AS a",
            tpl(t("("), r(ID_X, "x"), t(" + "), r(ID_Y, "y"), t(") AS a")),
            "max((x + y) AS a) AS c"));
    cases.add(
        single(
            "17_quoted_qualifier_and_col",
            "sum(`my q`.`a b`) AS c",
            tpl(t("sum("), r(ID_A, "`my q`.`a b`"), t(") AS c")),
            "`a b`",
            "x AS `a b`",
            tpl(r(ID_X, "x"), t(" AS `a b`")),
            "sum(x AS `a b`) AS c"));
    cases.add(
        single(
            "18_escaped_backtick_in_qualifier",
            "max(`q``r`.a) AS c",
            tpl(t("max("), r(ID_A, "`q``r`.a"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "max(t.x) AS c"));

    // --- 5. Join / CTE ambiguity (two distinct ExprIds with same column name!) ---
    cases.add(
        single(
            "19_join_ambiguity_q_a_plus_r_a",
            "(q.a + r.a) AS c",
            tpl(t("("), r(ID_A, "q.a"), t(" + "), r(ID_R, "r.a"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + r.a) AS c"));
    cases.add(
        single(
            "20_self_join_same_col_name_rhs",
            "(q.a + r.a) AS c",
            tpl(t("("), r(ID_R, "q.a"), t(" + "), r(ID_A, "r.a"), t(") AS c")),
            "a",
            "t.y",
            tpl(r(ID_X, "t.y")),
            "(q.a + t.y) AS c"));

    // --- 6. Backtick-quoted struct fields vs columns ---
    cases.add(
        single(
            "21_struct_field_backtick_space",
            "(q.s.`a b` + q.`a b`) AS c",
            tpl(t("("), r(ID_S, "q.s"), t(".`a b` + "), r(ID_A, "q.`a b`"), t(") AS c")),
            "a b",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(q.s.`a b` + t.x) AS c"));
    cases.add(
        single(
            "22_struct_field_backtick_simple",
            "(q.s.`a` + q.a) AS c",
            tpl(t("("), r(ID_S, "q.s"), t(".`a` + "), r(ID_A, "q.a"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(q.s.`a` + t.x) AS c"));
    cases.add(
        single(
            "23_struct_root_replaced_keeps_field",
            "max(q.a.`f`) AS c",
            tpl(t("max("), r(ID_A, "q.a"), t(".`f`) AS c")),
            "a",
            "t.s",
            tpl(r(ID_X, "t.s")),
            "max(t.s.`f`) AS c"));
    cases.add(
        single(
            "24_struct_field_unquoted_space_in_col",
            "(q.s.a + q.a) AS c",
            tpl(t("("), r(ID_S, "q.s"), t(".a + "), r(ID_A, "q.a"), t(") AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(q.s.a + t.x) AS c"));

    // --- 7. CAST(... AS STRUCT<a: INT>) ---
    cases.add(
        single(
            "25_cast_as_struct_same_field_name",
            "CAST(a AS STRUCT<a: INT>) AS c",
            tpl(t("CAST("), r(ID_A, "a"), t(" AS STRUCT<a: INT>) AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CAST(t.x AS STRUCT<a: INT>) AS c"));
    cases.add(
        single(
            "26_cast_as_struct_nested_field_name",
            "CAST(a AS STRUCT<a: STRUCT<a: STRING>>) AS c",
            tpl(t("CAST("), r(ID_A, "a"), t(" AS STRUCT<a: STRUCT<a: STRING>>) AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CAST(t.x AS STRUCT<a: STRUCT<a: STRING>>) AS c"));

    // --- 8. Spaces / punctuation / unaliased roots / escaped backticks ---
    cases.add(
        single(
            "27_quoted_root_vs_unquoted_col",
            "`a b`",
            tpl(r(ID_A, "`a b`")),
            "a b",
            "(x + y) AS `a b`",
            tpl(t("("), r(ID_X, "x"), t(" + "), r(ID_Y, "y"), t(") AS `a b`")),
            "(x + y) AS `a b`"));
    cases.add(
        single(
            "28_space_in_col_unquoted_inner",
            "max(q.`a b`) AS c",
            tpl(t("max("), r(ID_A, "q.`a b`"), t(") AS c")),
            "a b",
            "x AS `a b`",
            tpl(r(ID_X, "x"), t(" AS `a b`")),
            "max(x AS `a b`) AS c"));
    cases.add(
        single(
            "29_escaped_backtick_in_col",
            "max(q.`a``b`) AS c",
            tpl(t("max("), r(ID_A, "q.`a``b`"), t(") AS c")),
            "a`b",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "max(t.x) AS c"));
    cases.add(
        single(
            "30_punctuation_plus_col",
            "(q.`+` + 1) AS c",
            tpl(t("("), r(ID_A, "q.`+`"), t(" + 1) AS c")),
            "+",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + 1) AS c"));
    cases.add(
        single(
            "31_unaliased_func_root",
            "f(x)",
            tpl(r(ID_A, "f(x)")),
            "f(x)",
            "f(t.x)",
            tpl(t("f("), r(ID_X, "t.x"), t(")")),
            "f(t.x)"));
    cases.add(
        single(
            "32_quoted_backtick_inside_other_name",
            "(q.a + q.`b a c`) AS d",
            tpl(t("("), r(ID_A, "q.a"), t(" + "), r(ID_B, "q.`b a c`"), t(") AS d")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + q.`b a c`) AS d"));

    // --- 9. Multi-part unquoted qualified names (Spark < 3.4) ---
    cases.add(
        single(
            "33_spark33_unquoted_qualified_space",
            "max(q.`a b`) AS c",
            tpl(t("max("), r(ID_A, "q.`a b`"), t(") AS c")),
            "q.a b",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "max(t.x) AS c"));
    cases.add(
        single(
            "34_spark33_literal_qualified_with_space",
            "(q.`a b` + 1) AS c",
            tpl(t("("), r(ID_A, "q.`a b`"), t(" + 1) AS c")),
            "a b",
            "(t.x + 2) AS `a b`",
            tpl(t("("), r(ID_X, "t.x"), t(" + 2) AS `a b`")),
            "((t.x + 2) AS `a b` + 1) AS c"));

    // --- 10. Decimal-like & digit-leading column names ---
    cases.add(
        single(
            "35_numeric_col_42",
            "(q.`42` + 42) AS c",
            tpl(t("("), r(ID_A, "q.`42`"), t(" + 42) AS c")),
            "42",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + 42) AS c"));
    cases.add(
        single(
            "36_decimal_like_col_1_2",
            "(q.`1.2` + 1.2) AS c",
            tpl(t("("), r(ID_A, "q.`1.2`"), t(" + 1.2) AS c")),
            "1.2",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + 1.2) AS c"));
    cases.add(
        single(
            "37_digit_leading_col_1a",
            "(q.`1a` + 1) AS c",
            tpl(t("("), r(ID_A, "q.`1a`"), t(" + 1) AS c")),
            "1a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(t.x + 1) AS c"));

    // --- 11. Regex metacharacters in replacement ---
    cases.add(
        single(
            "38_replacement_regex_metachars",
            "sum(q.a) AS c",
            tpl(t("sum("), r(ID_A, "q.a"), t(") AS c")),
            "a",
            "f(x, '$1\\')",
            tpl(t("f("), r(ID_X, "x"), t(", '$1\\')")),
            "sum(f(x, '$1\\')) AS c"));

    // --- 12. No-op / empty replacement ---
    cases.add(
        single(
            "39_same_name_empty_noop",
            "sum(q.a) AS c",
            tpl(t("sum("), r(ID_A, "q.a"), t(") AS c")),
            "a",
            "",
            null,
            "sum(q.a) AS c"));
    cases.add(
        single(
            "40_same_name_identity",
            "sum(q.a) AS c",
            tpl(t("sum("), r(ID_A, "q.a"), t(") AS c")),
            "a",
            "a",
            tpl(r(ID_X, "a")),
            "sum(q.a) AS c"));

    // --- 13. Cascading 3-hop & 4-hop double-substitution hazards ---
    cases.add(
        chain(
            "41_3hop_cascade_rename_hazard",
            "(q.z + q.y) AS r",
            tpl(t("("), r(ID_A, "q.z"), t(" + "), r(ID_B, "q.y"), t(") AS r")),
            Arrays.asList(
                new Hop(ID_A, ID_C, "z", "t1.y AS z", tpl(r(ID_C, "t1.y"), t(" AS z"))),
                new Hop(ID_C, ID_X, "y", "t0.x AS y", tpl(r(ID_X, "t0.x"), t(" AS y")))),
            "(t0.x AS y AS z + q.y) AS r"));
    cases.add(
        chain(
            "42_4hop_chain_reuses_names",
            "max(a) AS m",
            tpl(t("max("), r(ID_A, "a"), t(") AS m")),
            Arrays.asList(
                new Hop(
                    ID_A, ID_B, "a", "(b + 1) AS a", tpl(t("("), r(ID_B, "b"), t(" + 1) AS a"))),
                new Hop(
                    ID_B, ID_C, "b", "(c * 2) AS b", tpl(t("("), r(ID_C, "c"), t(" * 2) AS b"))),
                new Hop(
                    ID_C,
                    ID_X,
                    "c",
                    "(t.x + t.y) AS c",
                    tpl(t("("), r(ID_X, "t.x"), t(" + "), r(ID_Y, "t.y"), t(") AS c")))),
            "max((((t.x + t.y) AS c * 2) AS b + 1) AS a) AS m"));
    cases.add(
        chain(
            "43_3hop_hop1_introduces_hop2_name",
            "(a + b) AS out",
            tpl(t("("), r(ID_A, "a"), t(" + "), r(ID_B, "b"), t(") AS out")),
            Arrays.asList(
                new Hop(
                    ID_A, ID_C, "a", "(b + 10) AS a", tpl(t("("), r(ID_C, "b"), t(" + 10) AS a"))),
                new Hop(ID_C, ID_X, "b", "t.x AS b", tpl(r(ID_X, "t.x"), t(" AS b")))),
            "((t.x AS b + 10) AS a + b) AS out"));

    // --- 14. Repeated references (a + a) ---
    cases.add(
        single(
            "44_repeated_ref_a_plus_a",
            "(a + a) AS c",
            tpl(t("("), r(ID_A, "a"), t(" + "), r(ID_A, "a"), t(") AS c")),
            "a",
            "(t.x + 1) AS a",
            tpl(t("("), r(ID_X, "t.x"), t(" + 1) AS a")),
            "((t.x + 1) AS a + (t.x + 1) AS a) AS c"));

    // --- 15. Empty-description identity pass-through (CTE / InMemoryRelation) ---
    cases.add(
        chain(
            "45_cte_empty_identity_passthrough",
            "(c.x + 1) AS r",
            tpl(t("("), r(ID_A, "c.x"), t(" + 1) AS r")),
            Arrays.asList(
                new Hop(ID_A, ID_B, "c.x", "", null),
                new Hop(ID_B, ID_X, "t.a", "(s.u * 2)", tpl(t("("), r(ID_X, "s.u"), t(" * 2)")))),
            "((s.u * 2) + 1) AS r"));

    // --- 16. Deeply dotted expression (StackOverflow test from PR #5304 5c6644767) ---
    StringBuilder dotted = new StringBuilder("a");
    for (int i = 0; i < 3000; i++) {
      dotted.append(".a");
    }
    String deeplyDotted = dotted.toString();
    cases.add(
        single(
            "46_deeply_dotted_3000_parts",
            "max(t.x) AS m",
            tpl(t("max("), r(ID_A, "t.x"), t(") AS m")),
            deeplyDotted,
            "t.y",
            tpl(r(ID_X, "t.y")),
            "max(t.y) AS m"));

    // --- 17. Operator expression shapes (CaseWhen, Coalesce, If, Window, Generate, EvalPython) ---
    cases.add(
        single(
            "47_case_when_expr",
            "CASE WHEN (a > 0) THEN a ELSE b END AS c",
            tpl(
                t("CASE WHEN ("),
                r(ID_A, "a"),
                t(" > 0) THEN "),
                r(ID_A, "a"),
                t(" ELSE "),
                r(ID_B, "b"),
                t(" END AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "CASE WHEN (t.x > 0) THEN t.x ELSE b END AS c"));
    cases.add(
        single(
            "48_coalesce_expr",
            "coalesce(a, b, 0) AS c",
            tpl(t("coalesce("), r(ID_A, "a"), t(", "), r(ID_B, "b"), t(", 0) AS c")),
            "a",
            "(t.x + 1)",
            tpl(t("("), r(ID_X, "t.x"), t(" + 1)")),
            "coalesce((t.x + 1), b, 0) AS c"));
    cases.add(
        single(
            "49_if_expr",
            "(IF((a > 1), b, a)) AS c",
            tpl(
                t("(IF(("),
                r(ID_A, "a"),
                t(" > 1), "),
                r(ID_B, "b"),
                t(", "),
                r(ID_A, "a"),
                t(")) AS c")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "(IF((t.x > 1), b, t.x)) AS c"));
    cases.add(
        single(
            "50_window_row_number",
            "row_number() OVER (PARTITION BY a ORDER BY b ASC NULLS FIRST) AS rn",
            tpl(
                t("row_number() OVER (PARTITION BY "),
                r(ID_A, "a"),
                t(" ORDER BY "),
                r(ID_B, "b"),
                t(" ASC NULLS FIRST) AS rn")),
            "a",
            "t.x",
            tpl(r(ID_X, "t.x")),
            "row_number() OVER (PARTITION BY t.x ORDER BY b ASC NULLS FIRST) AS rn"));
    cases.add(
        single(
            "51_generate_explode",
            "explode(split(a, ' ', -1)) AS word",
            tpl(t("explode(split("), r(ID_A, "a"), t(", ' ', -1)) AS word")),
            "a",
            "t.line",
            tpl(r(ID_X, "t.line")),
            "explode(split(t.line, ' ', -1)) AS word"));
    cases.add(
        single(
            "52_eval_python_udf",
            "my_udf(a, b) AS u",
            tpl(t("my_udf("), r(ID_A, "a"), t(", "), r(ID_B, "b"), t(") AS u")),
            "a",
            "sha2(t.x, 256)",
            tpl(t("sha2("), r(ID_X, "t.x"), t(", 256)")),
            "my_udf(sha2(t.x, 256), b) AS u"));

    // Print full comparison table
    Map<Strategy, Integer> passCounts = new EnumMap<>(Strategy.class);
    for (Strategy s : Strategy.values()) {
      passCounts.put(s, 0);
    }
    StringBuilder report = new StringBuilder();
    report
        .append("\n=== Column Lineage Description Merger Comparison (")
        .append(cases.size())
        .append(" cases) ===\n");
    report.append(
        String.format(
            "%-38s | %-6s | %-7s | %-8s | %-8s%n",
            "Case", "MAIN", "PR_5304", "OPTION_C", "OPTION_B"));
    report.append(
        "---------------------------------------+--------+---------+----------+----------\n");
    for (CaseResult cr : cases) {
      for (Strategy s : Strategy.values()) {
        if (cr.passed(s)) {
          passCounts.put(s, passCounts.get(s) + 1);
        }
      }
      report.append(
          String.format(
              "%-38s | %-6s | %-7s | %-8s | %-8s%n",
              cr.name,
              status(cr, Strategy.MAIN_REPLACE),
              status(cr, Strategy.PR_5304_REGEX),
              status(cr, Strategy.OPTION_C_REGEX),
              status(cr, Strategy.OPTION_B_TEMPLATE)));
    }
    report.append(
        "---------------------------------------+--------+---------+----------+----------\n");
    report.append(
        String.format(
            "%-38s | %2d/%-3d | %2d/%-4d | %2d/%-5d | %2d/%-5d%n",
            "TOTAL PASSED",
            passCounts.get(Strategy.MAIN_REPLACE),
            cases.size(),
            passCounts.get(Strategy.PR_5304_REGEX),
            cases.size(),
            passCounts.get(Strategy.OPTION_C_REGEX),
            cases.size(),
            passCounts.get(Strategy.OPTION_B_TEMPLATE),
            cases.size()));

    report.append("\n--- Discrepancies (non-passing outputs) ---\n");
    for (CaseResult cr : cases) {
      for (Strategy s : Strategy.values()) {
        if (!cr.passed(s)) {
          report.append(
              String.format(
                  "  [%s] %s: expected='%s', actual='%s'%n",
                  s, cr.name, truncate(cr.expected), truncate(cr.actuals.get(s))));
        }
      }
    }
    System.out.println(report);

    // Note: Case 46 intentionally tests innerOutExpr = 3000-part dotted name vs outer Ref(ID_A,
    // "t.x"):
    // Option B matches by ExprId regardless of dotted column name length and never overflows!
    for (CaseResult cr : cases) {
      assertThat(cr.actuals.get(Strategy.OPTION_B_TEMPLATE))
          .as("Option B failed case %s", cr.name)
          .isEqualTo(cr.expected);
    }
  }

  @Test
  void testDiamondDagAndCyclesTerminateAndStayBounded() {
    for (int depth : Arrays.asList(8, 12, 16)) {
      ExpressionTemplate current = ExpressionTemplate.ref(ExprId.apply(10_000), "x");
      long startNs = System.nanoTime();
      for (int i = 1; i <= depth; i++) {
        ExprId target = ExprId.apply(10_000 + i - 1);
        ExprId next = ExprId.apply(10_000 + i);
        ExpressionTemplate dup = tpl(t("("), r(next, "v" + i), t(" + "), r(next, "v" + i), t(")"));
        current = current.substitute(target, dup);
      }
      long elapsedUs = (System.nanoTime() - startNs) / 1_000;
      System.out.printf(
          "Diamond DAG depth=%2d: segments=%4d renderedLen=%4d elapsed=%d us%n",
          depth, current.getSegments().size(), current.getRenderedLength(), elapsedUs);
      assertThat(current.getSegments().size()).isLessThanOrEqualTo(ExpressionTemplate.MAX_SEGMENTS);
      assertThat(current.getRenderedLength())
          .isLessThanOrEqualTo(ExpressionTemplate.MAX_RENDERED_LENGTH);
    }

    // Cyclic ExprId graph through ColumnLevelLineageBuilder
    OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
    OpenLineage.SchemaDatasetFacet schema =
        openLineage.newSchemaDatasetFacet(
            Collections.singletonList(
                openLineage.newSchemaDatasetFacetFieldsBuilder().name("out").type("int").build()));
    OpenLineageContext context = Mockito.mock(OpenLineageContext.class);
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    Mockito.when(context.getOpenLineage()).thenReturn(openLineage);
    Mockito.when(context.getOpenLineageConfig()).thenReturn(config);

    ColumnLevelLineageBuilder builder = new ColumnLevelLineageBuilder(schema, context);
    ExprId id1 = ExprId.apply(20_001);
    ExprId id2 = ExprId.apply(20_002);
    ExprId idIn = ExprId.apply(20_003);
    builder.addOutput(id1, "out");
    builder.addInput(idIn, new DatasetIdentifier("t", "db"), "col");
    builder.addDependency(
        id1,
        id2,
        "out",
        TransformationInfo.transformation(""),
        tpl(t("("), r(id2, "y"), t(" + 1)")));
    builder.addDependency(
        id2,
        id1,
        "y",
        TransformationInfo.transformation(""),
        tpl(t("("), r(id1, "out"), t(" + 2)")));
    builder.addDependency(
        id2, idIn, "y", TransformationInfo.identity(""), ExpressionTemplate.ref(idIn, "db.t.col"));

    List<TransformedInput> inputs = builder.getInputsUsedFor("out");
    assertThat(inputs).hasSize(1);
    assertThat(inputs.get(0).getTransformationInfo().getDescription()).isEqualTo("(db.t.col + 1)");
  }

  private static String status(CaseResult cr, Strategy s) {
    String actual = cr.actuals.get(s);
    if (DescriptionMergerComparison.STACK_OVERFLOW_SENTINEL.equals(actual)) {
      return "SOE";
    }
    return cr.passed(s) ? "PASS" : "FAIL";
  }

  private static String truncate(String s) {
    return s.length() > 100 ? s.substring(0, 97) + "..." : s;
  }
}
