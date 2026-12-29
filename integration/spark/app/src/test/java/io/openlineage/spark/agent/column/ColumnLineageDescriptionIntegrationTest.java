/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.management.ThreadMXBean;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Spark4CompatUtils;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate;
import io.openlineage.spark.agent.util.DerbyUtils;
import io.openlineage.spark.agent.util.LastQueryExecutionSparkEventListener;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelLineageUtils;
import io.openlineage.spark3.agent.lifecycle.plan.column.ExpressionTraverser;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.SneakyThrows;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.Add;
import org.apache.spark.sql.catalyst.expressions.Alias;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Concat;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.Literal;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.plans.logical.Aggregate;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Project;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.mockito.Mockito;

/**
 * Real Spark SQL integration tests verifying emitted column lineage descriptions under Option B
 * ({@link ExpressionTemplate} by {@link ExprId}) and verifying zero Catalyst/Spark object-graph
 * leaks from retained templates.
 */
@EnabledIfSystemProperty(named = "spark.version", matches = "([34].*)")
@SuppressWarnings({"PMD.JUnitTestContainsTooManyAsserts", "PMD.SystemPrintln"})
class ColumnLineageDescriptionIntegrationTest {

  private static final String LOCAL_IP = "127.0.0.1";
  private static final String DATA_PATH = "/tmp/column_description_eval";

  private static final ThreadMXBean THREAD_MX_BEAN =
      (ThreadMXBean) ManagementFactory.getThreadMXBean();
  private static final MemoryMXBean MEMORY_MX_BEAN = ManagementFactory.getMemoryMXBean();

  private static final String QUOTED_NAME = "`(?:[^`]|``)*+`";
  private static final String NAME = "(?:\\w+|" + QUOTED_NAME + ")";
  private static final String LITERAL_RE = "'(?:[^'\\\\]++|\\\\.)*+'";
  private static final Pattern OPTION_C_SIMPLE_IDENT = Pattern.compile("[a-zA-Z_]\\w*");
  private static final Pattern OPTION_C_CAN_BE_UNQUOTED =
      Pattern.compile("(?:[a-zA-Z_]\\w*|" + QUOTED_NAME + ")(?:\\.(?:\\w+|" + QUOTED_NAME + "))*+");

  private static volatile Object benchBlackhole;

  SparkSession spark;
  OpenLineageContext context;
  SparkListenerEvent event = mock(SparkListenerSQLExecutionEnd.class);
  QueryExecution queryExecution = mock(QueryExecution.class);
  OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);

  @BeforeAll
  @SneakyThrows
  static void beforeAll() {
    DerbyUtils.loadSystemProperty(ColumnLineageDescriptionIntegrationTest.class.getName());
    Spark4CompatUtils.cleanupAnyExistingSession();
  }

  @AfterAll
  @SneakyThrows
  static void afterAll() {
    DerbyUtils.clearDerbyProperty();
    Spark4CompatUtils.cleanupAnyExistingSession();
  }

  @BeforeEach
  @SneakyThrows
  void beforeEach() {
    spark =
        Spark4CompatUtils.builderWithHiveSupport()
            .master("local[*]")
            .appName("ColumnLineageDescriptionIntegrationTest")
            .config("spark.extraListeners", LastQueryExecutionSparkEventListener.class.getName())
            .config("spark.driver.host", LOCAL_IP)
            .config("spark.driver.bindAddress", LOCAL_IP)
            .getOrCreate();

    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDatasetLineageEnabled(true);
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    context =
        OpenLineageContext.builder()
            .sparkSession(spark)
            .sparkContext(spark.sparkContext())
            .openLineage(openLineage)
            .queryExecution(queryExecution)
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(config)
            .sparkExtensionVisitorWrapper(mock(SparkOpenLineageExtensionVisitorWrapper.class))
            .build();

    FileSystem.get(spark.sparkContext().hadoopConfiguration()).delete(new Path(DATA_PATH), true);
    for (String t : Arrays.asList("t1", "t2", "ts", "tq")) {
      spark.sql("DROP TABLE IF EXISTS " + t);
    }
  }

  @Test
  void testRealSparkSqlDescriptions() {
    createTable("t1", "x;int", "y;int", "a;int", "b;int");
    createTable("t2", "x;int", "y;int", "a;int", "b;int");
    spark.sql(
        "CREATE TABLE ts (s STRUCT<`a b`: INT, a: INT>, `a b` INT, a INT) USING JSON LOCATION '"
            + DATA_PATH
            + "/ts'");
    spark.sql("INSERT INTO ts VALUES (named_struct('a b', 1, 'a', 2), 3, 4)");
    spark.sql(
        "CREATE TABLE tq (b INT, `default` INT, x INT, a INT) LOCATION '" + DATA_PATH + "/tq'");
    spark.sql("INSERT INTO tq VALUES (1, 2, 3, 4)");

    // 1. PR #5304 headline case: max(a) AS m over x + y AS a
    OpenLineage.ColumnLineageDatasetFacet f1 =
        run(
            "max_over_subquery",
            getSchema("m;int"),
            "SELECT max(a) AS m FROM (SELECT x + y AS a FROM t1) q");
    assertThat(descriptions(f1, "m"))
        .containsOnly("max((spark_catalog.default.t1.x + spark_catalog.default.t1.y) AS a) AS m");

    // 2. Self-join & two-table join with same column name a
    OpenLineage.ColumnLineageDatasetFacet f2 =
        run(
            "join_same_col_name",
            getSchema("s;int"),
            "SELECT (q.a + r.a) AS s FROM (SELECT x + 1 AS a FROM t1) q JOIN (SELECT y + 2 AS a FROM t2) r ON q.a = r.a");
    assertThat(descriptions(f2, "s"))
        .anyMatch(d -> d.contains("spark_catalog.default.t1.x") && d.contains("+ r.a"))
        .anyMatch(d -> d.contains("spark_catalog.default.t2.y") && d.contains("q.a +"));

    // 3. Cascading rename CTE: t1(x, y) -> q(x + 1 AS y, y + 2 AS z) -> r(z + y)
    OpenLineage.ColumnLineageDatasetFacet f3 =
        run(
            "cascading_rename_cte",
            getSchema("out;int"),
            "WITH q AS (SELECT x + 1 AS y, y + 2 AS z FROM t1) SELECT (q.z + q.y) AS out FROM q");
    assertThat(descriptions(f3, "out"))
        .anyMatch(
            d ->
                d.contains("spark_catalog.default.t1.x")
                    && d.contains("spark_catalog.default.t1.y"));

    // 4. Struct field access with spaces & simple name
    OpenLineage.ColumnLineageDatasetFacet f4 =
        run(
            "struct_field_access",
            getSchema("c1;int", "c2;int"),
            "SELECT (s.`a b` + `a b`) AS c1, (s.a + a) AS c2 FROM ts");
    assertThat(descriptions(f4, "c1"))
        .containsOnly("(spark_catalog.default.ts.s.`a b` + spark_catalog.default.ts.`a b`) AS c1");
    assertThat(descriptions(f4, "c2"))
        .containsOnly("(spark_catalog.default.ts.s.`a` + spark_catalog.default.ts.a) AS c2");

    // 5. CAST(s AS STRUCT<`a b`: STRING, a: STRING>) AS c (arity matches ts.s)
    // Note: Spark 3.5's Cast.sql() / optimizer omits the CAST wrapper for this struct cast.
    OpenLineage.ColumnLineageDatasetFacet f5 =
        run(
            "cast_as_struct",
            getSchema("c;string"),
            "SELECT CAST(s AS STRUCT<`a b`: STRING, a: STRING>) AS c FROM ts");
    assertThat(descriptions(f5, "c"))
        .allSatisfy(d -> assertThat(d).contains("spark_catalog.default.ts.s"));

    // 6. Quoted / unaliased output names
    OpenLineage.ColumnLineageDatasetFacet f6 =
        run(
            "quoted_and_unaliased",
            getSchema("a b;int", "(x + 1);int"),
            "SELECT (x + y) AS `a b`, x + 1 FROM t1");
    assertThat(descriptions(f6, "a b"))
        .containsOnly("(spark_catalog.default.t1.x + spark_catalog.default.t1.y) AS `a b`");
    assertThat(descriptions(f6, "(x + 1)"))
        .containsOnly("(spark_catalog.default.t1.x + 1) AS `(x + 1)`");

    // 7. UNION ALL
    OpenLineage.ColumnLineageDatasetFacet f7 =
        run("union_all", getSchema("a;int"), "SELECT a FROM t1 UNION ALL SELECT x AS a FROM t2");
    assertThat(descriptions(f7, "a")).contains("a").contains("spark_catalog.default.t2.x AS a");

    // 8. WINDOW (row_number)
    OpenLineage.ColumnLineageDatasetFacet f8 =
        run(
            "window_row_number",
            getSchema("rn;int"),
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t1");
    assertThat(descriptions(f8, "rn"))
        .allSatisfy(
            d ->
                assertThat(d)
                    .contains("row_number() OVER (PARTITION BY spark_catalog.default.t1.a"));

    // 9. GROUP BY + SUM/MAX
    OpenLineage.ColumnLineageDatasetFacet f9 =
        run(
            "group_by_sum_max",
            getSchema("a;int", "s;bigint", "m;int"),
            "SELECT a, sum(x) AS s, max(y) AS m FROM t1 GROUP BY a");
    assertThat(descriptions(f9, "s")).containsOnly("sum(spark_catalog.default.t1.x) AS s");
    assertThat(descriptions(f9, "m")).containsOnly("max(spark_catalog.default.t1.y) AS m");
    assertThat(datasetDescriptions(f9)).contains("GROUP BY spark_catalog.default.t1.a");

    // 10. CASE WHEN, COALESCE, IF
    OpenLineage.ColumnLineageDatasetFacet f10 =
        run(
            "conditionals",
            getSchema("cw;int", "co;int", "ife;int"),
            "SELECT CASE WHEN a > 0 THEN x ELSE y END AS cw, coalesce(x, y, 0) AS co, IF(a > 0, x, y) AS ife FROM t1");
    assertThat(descriptions(f10, "cw"))
        .allSatisfy(d -> assertThat(d).startsWith("CASE WHEN").endsWith("END AS cw"));
    assertThat(descriptions(f10, "co"))
        .allSatisfy(d -> assertThat(d).startsWith("coalesce(").endsWith("AS co"));
    assertThat(descriptions(f10, "ife"))
        .allSatisfy(d -> assertThat(d).startsWith("(IF(").endsWith("AS ife"));

    // 11. explode (Generate)
    OpenLineage.ColumnLineageDatasetFacet f11 =
        run(
            "explode_generate",
            getSchema("word;string"),
            "SELECT word FROM (SELECT explode(split(CAST(a AS STRING), ' ')) AS word FROM t1)");
    assertThat(descriptions(f11, "word"))
        .containsOnly("explode(split(CAST(spark_catalog.default.t1.a AS STRING), ' ', -1))");

    // 12. GROUPING SETS / ROLLUP (Expand)
    OpenLineage.ColumnLineageDatasetFacet f12 =
        run(
            "rollup_expand",
            getSchema("a;int", "b;int", "s;bigint"),
            "SELECT a, b, sum(x) AS s FROM t1 GROUP BY ROLLUP (a, b)");
    assertThat(descriptions(f12, "a")).containsOnly("a");
    assertThat(descriptions(f12, "b")).containsOnly("b");
    assertThat(descriptions(f12, "s")).containsOnly("sum(spark_catalog.default.t1.x) AS s");

    // 13. Qualified / catalog prefix
    OpenLineage.ColumnLineageDatasetFacet f13 =
        run(
            "catalog_prefix",
            getSchema("c;int"),
            "SELECT (spark_catalog.default.t1.x + tq.`default`) AS c FROM t1 JOIN tq ON t1.a = tq.a");
    assertThat(descriptions(f13, "c"))
        .containsOnly("(spark_catalog.default.t1.x + spark_catalog.default.tq.default) AS c");

    // 14. Filter + Join + Sort dataset dependencies
    OpenLineage.ColumnLineageDatasetFacet f14 =
        run(
            "filter_join_sort_dataset_deps",
            getSchema("x;int"),
            "SELECT t1.x FROM t1 JOIN t2 ON t1.a = t2.a WHERE t1.b > 0 ORDER BY t1.y");
    assertThat(datasetDescriptions(f14))
        .anyMatch(d -> d.startsWith("WHERE "))
        .anyMatch(d -> d.contains("JOIN ON "))
        .anyMatch(d -> d.startsWith("SORT BY "));

    // 15. Filter over subquery expression (verifies FilterVisitor template root)
    OpenLineage.ColumnLineageDatasetFacet f15 =
        run(
            "filter_over_subquery",
            getSchema("b;int"),
            "SELECT b FROM (SELECT x + y AS b FROM t1) q WHERE q.b > 1");
    assertThat(datasetDescriptions(f15))
        .anyMatch(
            d ->
                d.startsWith("WHERE ")
                    && d.contains("spark_catalog.default.t1.x")
                    && d.contains("spark_catalog.default.t1.y"));

    // 16. Sentinel-like string literals preserved verbatim without throwing or mis-substituting
    OpenLineage.ColumnLineageDatasetFacet f16 =
        run(
            "sentinel_like_literals",
            getSchema("s;string"),
            "SELECT concat(CAST(x AS STRING), '__ol_ref_0_0_z__', '__ol_ref_0_foo_z__') AS s FROM t1");
    assertThat(descriptions(f16, "s"))
        .containsOnly(
            "concat(CAST(spark_catalog.default.t1.x AS STRING), '__ol_ref_0_0_z__', '__ol_ref_0_foo_z__') AS s");

    // 17. UNION ALL with two distinct transforms of the same input column — both preserved
    OpenLineage.ColumnLineageDatasetFacet f17 =
        run(
            "union_all_distinct_transforms",
            getSchema("a;int"),
            "SELECT x + 1 AS a FROM t1 UNION ALL SELECT x * 2 AS a FROM t1");
    assertThat(descriptions(f17, "a"))
        .containsExactlyInAnyOrder(
            "(spark_catalog.default.t1.x + 1) AS a", "(spark_catalog.default.t1.x * 2) AS a");

    // 18. SORT BY computed alias over subquery (verifies SortVisitor template root)
    OpenLineage.ColumnLineageDatasetFacet f18 =
        run(
            "sort_over_subquery",
            getSchema("b;int"),
            "SELECT b FROM (SELECT a + 1 AS b FROM t1) q ORDER BY b");
    assertThat(datasetDescriptions(f18))
        .anyMatch(d -> d.startsWith("SORT BY ") && d.contains("spark_catalog.default.t1.a"));

    // 19. GROUP BY computed alias over subquery (verifies AggregateVisitor template root)
    OpenLineage.ColumnLineageDatasetFacet f19 =
        run(
            "group_by_over_subquery",
            getSchema("b;int", "c;bigint"),
            "SELECT b, count(*) AS c FROM (SELECT a + 1 AS b FROM t1) q GROUP BY b");
    assertThat(datasetDescriptions(f19))
        .anyMatch(d -> d.startsWith("GROUP BY ") && d.contains("spark_catalog.default.t1.a"));

    // 20. GROUP BY multiple computed expressions preserves sibling grouping expressions
    OpenLineage.ColumnLineageDatasetFacet f20 =
        run(
            "group_by_multiple_expressions",
            getSchema("g1;int", "g2;int", "c;bigint"),
            "SELECT (a + 1) AS g1, (b + 1) AS g2, count(*) AS c FROM t1 GROUP BY (a + 1), (b + 1)");
    assertThat(datasetDescriptionsForInput(f20, "a"))
        .anyMatch(
            d -> d.startsWith("GROUP BY (spark_catalog.default.t1.a + 1)") && d.contains(", "));
    assertThat(datasetDescriptionsForInput(f20, "b"))
        .anyMatch(
            d -> d.startsWith("GROUP BY ") && d.contains(", (spark_catalog.default.t1.b + 1)"));

    // 20b. GROUP BY multiple computed aliases over subquery preserves named sibling expression
    OpenLineage.ColumnLineageDatasetFacet f20b =
        run(
            "group_by_multiple_subquery_aliases",
            getSchema("g1;int", "g2;int", "c;bigint"),
            "SELECT g1, g2, count(*) AS c FROM (SELECT a + 1 AS g1, b + 1 AS g2 FROM t1) q GROUP BY g1, g2");
    assertThat(datasetDescriptionsForInput(f20b, "a"))
        .anyMatch(
            d ->
                d.startsWith("GROUP BY (spark_catalog.default.t1.a + 1) AS g1, ")
                    && d.endsWith("g2"));
    assertThat(datasetDescriptionsForInput(f20b, "b"))
        .anyMatch(
            d ->
                d.startsWith("GROUP BY ")
                    && d.contains("g1, (spark_catalog.default.t1.b + 1) AS g2"));

    // 21. ORDER BY multiple sort keys preserves sibling sort expressions
    OpenLineage.ColumnLineageDatasetFacet f21 =
        run(
            "order_by_multiple_keys",
            getSchema("a;int", "b;int"),
            "SELECT a, b FROM t1 ORDER BY a ASC, b DESC");
    assertThat(datasetDescriptionsForInput(f21, "a"))
        .anyMatch(d -> d.startsWith("SORT BY ") && d.contains("b DESC"));
    assertThat(datasetDescriptionsForInput(f21, "b"))
        .anyMatch(d -> d.startsWith("SORT BY ") && d.contains("a ASC"));
  }

  @Test
  void testEndToEndSparkBuildTemplateBenchmark() {
    List<String> rows = new ArrayList<>();
    rows.add("\n=== End-to-End Spark 3.5.6 Catalyst buildTemplate() Benchmark ===");
    rows.add(
        String.format(
            "%-22s | %-22s | %10s | %10s | %10s | %12s | %s",
            "Scenario", "Strategy", "Mean (us)", "P50 (us)", "P95 (us)", "Alloc B/op", "Note"));
    rows.add(
        "-----------------------+------------------------+------------+------------+------------+--------------+------------------------");

    for (int[] spec : new int[][] {{10, 3}, {200, 5}, {1, 50}}) {
      int numCols = spec[0];
      int numHops = spec[1];
      String scenario =
          numHops == 50
              ? "e2e_deep_cte_1x50"
              : (numCols == 10 ? "e2e_small_10x3" : "e2e_wide_200x5");
      int warmup = numCols > 50 ? 10 : 30;
      int iters = numCols > 50 ? 30 : 100;

      ExprId[] ids = new ExprId[numHops + 1];
      Expression[] hopExprs = new Expression[numHops];
      String[] hopOutNames = new String[numHops];
      String[] hopColNames = new String[numHops];
      for (int i = 0; i <= numHops; i++) {
        ids[i] = ExprId.apply(900_000L + i);
      }
      for (int h = 0; h < numHops; h++) {
        hopColNames[h] = "c" + h;
        hopOutNames[h] = "c" + (h + 1);
        AttributeReference ref = attrRef(hopOutNames[h], ids[h + 1]);
        Add add = new Add(ref, Literal.create(h + 1, DataTypes.IntegerType));
        hopExprs[h] = aliasExpr(add, hopColNames[h], ids[h]);
      }

      // 1. descriptionsEnabled = false (no sql/template build cost)
      rows.add(
          measureRow(
              scenario,
              "OPTION_B_DESC_DISABLED",
              warmup,
              iters,
              () -> {
                long sum = 0;
                for (int c = 0; c < numCols; c++) {
                  sum += ids[numHops].id();
                }
                benchBlackhole = sum;
              },
              "no template built"));

      // 2. Option B end-to-end: root.sql() + buildTemplate(expr, sql, sql) + substitute + render
      rows.add(
          measureRow(
              scenario,
              "OPTION_B_E2E",
              warmup,
              iters,
              () -> {
                String last = null;
                for (int c = 0; c < numCols; c++) {
                  ExpressionTemplate cur = ExpressionTemplate.ref(ids[0], "c0");
                  for (int h = 0; h < numHops; h++) {
                    String sql = hopExprs[h].sql();
                    ExpressionTemplate inner =
                        ExpressionTraverser.buildTemplate(hopExprs[h], sql, sql);
                    cur = cur.substitute(ids[h], inner);
                  }
                  last = cur.render();
                }
                benchBlackhole = last;
              },
              "incl. sql()+buildTemplate"));

      // 3. origin/main baseline end-to-end: expr.sql() + String.replace
      rows.add(
          measureRow(
              scenario,
              "MAIN_REPLACE_E2E",
              warmup,
              iters,
              () -> {
                String last = null;
                for (int c = 0; c < numCols; c++) {
                  String cur = "c0";
                  for (int h = 0; h < numHops; h++) {
                    String sql = hopExprs[h].sql();
                    cur = cur.replace(hopColNames[h], sql);
                  }
                  last = cur;
                }
                benchBlackhole = last;
              },
              "incl. sql()+replace"));

      // 4. Option C regex end-to-end: expr.sql() + optionCReplaceReferences
      rows.add(
          measureRow(
              scenario,
              "OPTION_C_REGEX_E2E",
              warmup,
              iters,
              () -> {
                String last = null;
                for (int c = 0; c < numCols; c++) {
                  String cur = "c0";
                  for (int h = 0; h < numHops; h++) {
                    String sql = hopExprs[h].sql();
                    cur = optionCReplaceReferences(cur, hopColNames[h], sql);
                  }
                  last = cur;
                }
                benchBlackhole = last;
              },
              "incl. sql()+regex"));
    }

    // Real 3000-segment dotted expression inside Catalyst Expression (6,001 chars)
    StringBuilder dotted = new StringBuilder("a");
    for (int i = 0; i < 3000; i++) {
      dotted.append(".a");
    }
    String deeplyDotted = dotted.toString();
    ExprId srcId = ExprId.apply(950_001L);
    ExprId midId = ExprId.apply(950_002L);
    ExprId outId = ExprId.apply(950_003L);
    AttributeReference srcRef = attrRef("t.y", srcId);
    Expression dottedExpr =
        aliasExpr(
            new Concat(
                ScalaConversionUtils.fromList(
                    Arrays.<Expression>asList(
                        srcRef,
                        new Literal(UTF8String.fromString(deeplyDotted), DataTypes.StringType)))),
            "c0",
            midId);
    ExpressionTemplate dottedOuter = ExpressionTemplate.ref(midId, "c0");

    // Sanity check correctness
    String dottedSql = dottedExpr.sql();
    ExpressionTemplate dottedTpl =
        ExpressionTraverser.buildTemplate(dottedExpr, dottedSql, dottedSql);
    assertThat(dottedOuter.substitute(midId, dottedTpl).render()).isEqualTo(dottedSql);

    rows.add(
        measureRow(
            "e2e_dotted_3000",
            "OPTION_B_E2E",
            10,
            40,
            () -> {
              String sql = dottedExpr.sql();
              ExpressionTemplate inner = ExpressionTraverser.buildTemplate(dottedExpr, sql, sql);
              benchBlackhole = dottedOuter.substitute(midId, inner).render();
            },
            "scans 6001-char expr in buildTemplate"));

    rows.add(
        measureRow(
            "e2e_dotted_3000",
            "OPTION_C_REGEX_E2E",
            10,
            40,
            () -> {
              String sql = dottedExpr.sql();
              benchBlackhole = optionCReplaceReferences("c0", "c0", sql);
            },
            "short-circuits sql.equals(col)"));

    // Also measure Option C actually scanning a 6001-char dotted outer expression
    String dottedOuterStr = "concat(c0, '" + deeplyDotted + "')";
    rows.add(
        measureRow(
            "e2e_dotted_3000",
            "OPTION_C_SCAN_6001",
            10,
            40,
            () -> {
              String sql = dottedExpr.sql();
              benchBlackhole = optionCReplaceReferences(dottedOuterStr, "c0", sql);
            },
            "regex scans 6001-char outer expr"));

    rows.add(
        measureRow(
            "e2e_dotted_3000",
            "MAIN_REPLACE_SCAN",
            10,
            40,
            () -> {
              String sql = dottedExpr.sql();
              benchBlackhole = dottedOuterStr.replace("c0", sql);
            },
            "replace scans 6001-char outer expr"));

    // And Option B scanning the same 6001-char dotted expression in a real Catalyst tree
    AttributeReference midRef = attrRef("c0", midId);
    Expression dottedOuterExpr =
        new Concat(
            ScalaConversionUtils.fromList(
                Arrays.<Expression>asList(
                    midRef,
                    new Literal(UTF8String.fromString(deeplyDotted), DataTypes.StringType))));
    rows.add(
        measureRow(
            "e2e_dotted_3000",
            "OPTION_B_SCAN_6001",
            10,
            40,
            () -> {
              String outerSql = dottedOuterExpr.sql();
              String innerSql = dottedExpr.sql();
              ExpressionTemplate outerT =
                  ExpressionTraverser.buildTemplate(dottedOuterExpr, outerSql, outerSql);
              ExpressionTemplate innerT =
                  ExpressionTraverser.buildTemplate(dottedExpr, innerSql, innerSql);
              benchBlackhole = outerT.substitute(midId, innerT).render();
            },
            "buildTemplate both 6001-char exprs"));

    System.out.println(String.join("\n", rows));
    assertThat(benchBlackhole).isNotNull();
    assertThat(outId).isNotNull();
  }

  @Test
  void testRealCatalystMultiBatchGcRetention() throws InterruptedException {
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    OpenLineageContext stubContext =
        Mockito.mock(OpenLineageContext.class, Mockito.withSettings().stubOnly());
    Mockito.when(stubContext.getOpenLineage()).thenReturn(openLineage);
    Mockito.when(stubContext.getOpenLineageConfig()).thenReturn(config);

    OpenLineage.SchemaDatasetFacet schema =
        openLineage.newSchemaDatasetFacet(
            IntStream.range(0, 5)
                .mapToObj(
                    i ->
                        openLineage
                            .newSchemaDatasetFacetFieldsBuilder()
                            .name("out_" + i)
                            .type("int")
                            .build())
                .collect(Collectors.toList()));
    DatasetIdentifier di = new DatasetIdentifier("t", "db");

    int batches = 10;
    int buildsPerBatch = 200;
    long[] heapAfterBatch = new long[batches];
    List<WeakReference<Object>> weakRefs = new ArrayList<>();

    for (int batch = 0; batch < batches; batch++) {
      for (int i = 0; i < buildsPerBatch; i++) {
        ColumnLevelLineageBuilder builder = new ColumnLevelLineageBuilder(schema, stubContext);
        for (int c = 0; c < 5; c++) {
          ExprId inId = NamedExpression.newExprId();
          ExprId midId = NamedExpression.newExprId();
          ExprId outId = NamedExpression.newExprId();
          AttributeReference inAttr = attrRef("t.x" + c, inId);
          AttributeReference midAttr = attrRef("q.a" + c, midId);
          Expression innerExpr =
              aliasExpr(
                  new Add(inAttr, Literal.create(i + c, DataTypes.IntegerType)), "a" + c, midId);
          Expression outerExpr =
              aliasExpr(
                  new Add(midAttr, Literal.create(1, DataTypes.IntegerType)), "out_" + c, outId);
          String innerSql = innerExpr.sql();
          String outerSql = outerExpr.sql();
          ExpressionTemplate innerTpl =
              ExpressionTraverser.buildTemplate(innerExpr, innerSql, innerSql);
          ExpressionTemplate outerTpl =
              ExpressionTraverser.buildTemplate(outerExpr, outerSql, outerSql);

          builder.addOutput(outId, "out_" + c);
          builder.addDependency(
              outId, midId, "out_" + c, TransformationInfo.transformation(""), outerTpl);
          builder.addDependency(
              midId, inId, "a" + c, TransformationInfo.transformation(""), innerTpl);
          builder.addInput(inId, di, "x" + c);

          if (i == 0 && c == 0) {
            weakRefs.add(new WeakReference<>(outerTpl));
            weakRefs.add(new WeakReference<>(innerTpl));
            weakRefs.add(new WeakReference<>(inId));
            weakRefs.add(new WeakReference<>(builder));
          }
        }
        benchBlackhole = builder.buildFields(true);
      }
      benchBlackhole = Boolean.TRUE;
      forceGc();
      heapAfterBatch[batch] = MEMORY_MX_BEAN.getHeapMemoryUsage().getUsed();
    }

    long aliveRefs = weakRefs.stream().filter(ref -> ref.get() != null).count();
    StringBuilder sb = new StringBuilder();
    sb.append(
        "\n=== Real Catalyst Multi-Batch GC Retention Test (Spark 3.5.6, 10 batches x 200 builds) ===\n");
    sb.append("Post-GC heap (MB): ");
    for (long bytes : heapAfterBatch) {
      sb.append(String.format("%.1f ", bytes / (1024.0 * 1024.0)));
    }
    sb.append("\nAlive WeakRefs (ExpressionTemplate/ExprId/Builder): ")
        .append(aliveRefs)
        .append("/")
        .append(weakRefs.size())
        .append("\n");
    System.out.println(sb);

    assertThat(aliveRefs).as("Retained real Catalyst-derived references after GC").isZero();
    long growthBytes = heapAfterBatch[batches - 1] - heapAfterBatch[0];
    assertThat(growthBytes)
        .as("Post-GC heap growth between batch 0 and batch 9")
        .isLessThan(16L * 1024 * 1024);
  }

  @Test
  void testExpressionTemplateRetainsZeroCatalystOrSparkObjects() {
    createTable("t1", "a;int", "b;int", "c;int");
    List<String> queries =
        Arrays.asList(
            "SELECT (a + b) AS s FROM t1",
            "SELECT max(a + b) AS m FROM t1",
            "SELECT CASE WHEN a > 0 THEN b ELSE c END AS cw FROM t1",
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t1",
            "SELECT CAST(named_struct('a', a) AS STRUCT<a: STRING>) AS st FROM t1",
            "SELECT transform(array(a, b), x -> x + c) AS arr FROM t1");

    int templatesChecked = 0;
    for (String sql : queries) {
      Dataset<Row> ds = spark.sql(sql);
      LogicalPlan analyzed = ds.queryExecution().analyzed();
      List<Expression> exprs = collectProjectAndAggregateExpressions(analyzed);
      assertThat(exprs).as("Expected expressions for query: %s", sql).isNotEmpty();
      for (Expression expr : exprs) {
        String exprSql = expr.sql();
        ExpressionTemplate template = ExpressionTraverser.buildTemplate(expr, exprSql, exprSql);
        assertNoForbiddenObjectsReachable(template, sql + " :: " + exprSql);
        templatesChecked++;
      }
    }
    System.out.println(
        "Reflection reachability check passed on "
            + templatesChecked
            + " real Catalyst templates.");
    assertThat(templatesChecked).isGreaterThanOrEqualTo(6);
  }

  private static AttributeReference attrRef(String name, ExprId exprId) {
    return new AttributeReference(
        name,
        DataTypes.IntegerType,
        true,
        Metadata.empty(),
        exprId,
        ScalaConversionUtils.asScalaSeqEmpty());
  }

  private static Alias aliasExpr(Expression child, String name, ExprId exprId) {
    return new Alias(
        child,
        name,
        exprId,
        ScalaConversionUtils.asScalaSeqEmpty(),
        scala.Option.<Metadata>empty(),
        ScalaConversionUtils.asScalaSeqEmpty());
  }

  private static String measureRow(
      String scenario, String strategy, int warmup, int iters, Runnable op, String note) {
    for (int i = 0; i < warmup; i++) {
      op.run();
    }
    long threadId = Thread.currentThread().getId();
    long[] timesNs = new long[iters];
    long allocBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
    for (int i = 0; i < iters; i++) {
      long t0 = System.nanoTime();
      op.run();
      timesNs[i] = System.nanoTime() - t0;
    }
    long allocAfter = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
    Arrays.sort(timesNs);
    double sumNs = 0;
    for (long ns : timesNs) {
      sumNs += ns;
    }
    double meanUs = (sumNs / iters) / 1_000.0;
    double p50Us = timesNs[iters / 2] / 1_000.0;
    double p95Us = timesNs[(int) Math.min(iters - 1, Math.floor(iters * 0.95))] / 1_000.0;
    long bytesPerOp = (allocAfter - allocBefore) / iters;
    return String.format(
        "%-22s | %-22s | %10.2f | %10.2f | %10.2f | %12d | %s",
        scenario, strategy, meanUs, p50Us, p95Us, bytesPerOp, note);
  }

  private static String optionCReplaceReferences(String sql, String column, String replacement) {
    if (column.isEmpty() || replacement.isEmpty() || replacement.equals(column)) {
      return sql;
    }
    String quotedColumn = "`" + column.replace("`", "``") + "`";
    if (sql.equals(column) || sql.equals(quotedColumn)) {
      return replacement;
    }
    String nameRegex;
    if (OPTION_C_SIMPLE_IDENT.matcher(column).matches()) {
      nameRegex = column;
    } else {
      String quoted = Pattern.quote(quotedColumn);
      boolean canBeUnquoted = OPTION_C_CAN_BE_UNQUOTED.matcher(column).matches();
      nameRegex = canBeUnquoted ? "(?:" + Pattern.quote(column) + "|" + quoted + ")" : quoted;
    }
    String reference = "(?:" + NAME + "\\.)*" + nameRegex;
    Matcher matcher =
        Pattern.compile(
                "(?<![\\w`.]|\\bAS )("
                    + reference
                    + ")(?![\\w`(:]|\\.(?!`))|"
                    + QUOTED_NAME
                    + "|"
                    + LITERAL_RE)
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

  @SuppressWarnings("PMD.DoNotCallGarbageCollectionExplicitly")
  private static void forceGc() throws InterruptedException {
    for (int i = 0; i < 4; i++) {
      System.gc();
      Thread.sleep(25);
    }
  }

  private List<Expression> collectProjectAndAggregateExpressions(LogicalPlan root) {
    List<Expression> out = new java.util.ArrayList<>();
    root.foreach(
        node -> {
          if (node instanceof Project) {
            for (Object e :
                scala.collection.JavaConverters.seqAsJavaList(((Project) node).projectList())) {
              out.add((Expression) e);
            }
          } else if (node instanceof Aggregate) {
            for (Object e :
                scala.collection.JavaConverters.seqAsJavaList(
                    ((Aggregate) node).aggregateExpressions())) {
              out.add((Expression) e);
            }
          }
          return scala.runtime.BoxedUnit.UNIT;
        });
    return out;
  }

  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  private void assertNoForbiddenObjectsReachable(Object root, String contextLabel) {
    Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    Deque<Object> stack = new ArrayDeque<>();
    stack.push(root);
    while (!stack.isEmpty()) {
      Object cur = stack.pop();
      if (cur == null || !seen.add(cur)) {
        continue;
      }
      Class<?> cls = cur.getClass();
      if (cls.isPrimitive() || cls == String.class || cls == Class.class) {
        continue;
      }
      if (cur instanceof Expression && !(cur instanceof ExprId)) {
        throw new AssertionError(
            "Forbidden Catalyst Expression leaked via " + contextLabel + ": " + cls.getName());
      }
      if (cur instanceof LogicalPlan) {
        throw new AssertionError(
            "Forbidden LogicalPlan leaked via " + contextLabel + ": " + cls.getName());
      }
      if (cur instanceof SparkPlan) {
        throw new AssertionError(
            "Forbidden SparkPlan leaked via " + contextLabel + ": " + cls.getName());
      }
      if (cur instanceof SparkSession) {
        throw new AssertionError(
            "Forbidden SparkSession leaked via " + contextLabel + ": " + cls.getName());
      }
      if (cls.getName().startsWith("java.util.UUID") || cls.getName().startsWith("java.lang.")) {
        continue;
      }
      if (cls.isArray()) {
        if (!cls.getComponentType().isPrimitive()) {
          int len = java.lang.reflect.Array.getLength(cur);
          for (int i = 0; i < len; i++) {
            stack.push(java.lang.reflect.Array.get(cur, i));
          }
        }
        continue;
      }
      for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass()) {
        for (Field f : c.getDeclaredFields()) {
          if (Modifier.isStatic(f.getModifiers())) {
            continue;
          }
          try {
            f.setAccessible(true);
            Object val = f.get(cur);
            if (val != null) {
              stack.push(val);
            }
          } catch (RuntimeException ignored) {
            // Inaccessible JDK module field; JDK internals cannot hold Catalyst references.
          } catch (IllegalAccessException ignored) {
            // skip
          }
        }
      }
    }
  }

  private OpenLineage.ColumnLineageDatasetFacet run(
      String label, OpenLineage.SchemaDatasetFacet schema, String sql) {
    Dataset<Row> ds = spark.sql(sql);
    ds.collect();
    LogicalPlan plan = LastQueryExecutionSparkEventListener.getLastExecutedLogicalPlan().get();
    when(queryExecution.optimizedPlan()).thenReturn(plan);
    OpenLineage.ColumnLineageDatasetFacet facet =
        ColumnLevelLineageUtils.buildColumnLineageDatasetFacet(event, context, schema).get();
    System.out.println("=== [" + label + "] " + sql + " ===");
    for (Map.Entry<String, OpenLineage.ColumnLineageDatasetFacetFieldsAdditional> entry :
        facet.getFields().getAdditionalProperties().entrySet()) {
      for (OpenLineage.InputField field : entry.getValue().getInputFields()) {
        for (OpenLineage.InputFieldTransformations t : field.getTransformations()) {
          System.out.printf(
              "  col=%s <- %s.%s [%s/%s] desc='%s'%n",
              entry.getKey(),
              field.getName(),
              field.getField(),
              t.getType(),
              t.getSubtype(),
              t.getDescription());
        }
      }
    }
    if (facet.getDataset() != null) {
      for (OpenLineage.InputField field : facet.getDataset()) {
        for (OpenLineage.InputFieldTransformations t : field.getTransformations()) {
          System.out.printf(
              "  dataset <- %s.%s [%s/%s] desc='%s'%n",
              field.getName(), field.getField(), t.getType(), t.getSubtype(), t.getDescription());
        }
      }
    }
    return facet;
  }

  private List<String> descriptions(OpenLineage.ColumnLineageDatasetFacet facet, String col) {
    return facet.getFields().getAdditionalProperties().get(col).getInputFields().stream()
        .flatMap(f -> f.getTransformations().stream())
        .map(OpenLineage.InputFieldTransformations::getDescription)
        .collect(Collectors.toList());
  }

  private List<String> datasetDescriptions(OpenLineage.ColumnLineageDatasetFacet facet) {
    if (facet.getDataset() == null) {
      return Collections.emptyList();
    }
    return facet.getDataset().stream()
        .flatMap(f -> f.getTransformations().stream())
        .map(OpenLineage.InputFieldTransformations::getDescription)
        .collect(Collectors.toList());
  }

  private List<String> datasetDescriptionsForInput(
      OpenLineage.ColumnLineageDatasetFacet facet, String fieldName) {
    if (facet.getDataset() == null) {
      return Collections.emptyList();
    }
    return facet.getDataset().stream()
        .filter(f -> fieldName.equals(f.getField()))
        .flatMap(f -> f.getTransformations().stream())
        .map(OpenLineage.InputFieldTransformations::getDescription)
        .collect(Collectors.toList());
  }

  private void createTable(String table, String... fields) {
    spark.sql(
        String.format(
            "CREATE TABLE %s (%s) LOCATION '%s/%s'",
            table,
            Arrays.stream(fields).map(e -> e.replace(";", " ")).collect(Collectors.joining(", ")),
            DATA_PATH,
            table));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES (%s)",
            table,
            Arrays.stream(fields)
                .map(e -> "string".equals(e.split(";")[1]) ? "'1'" : "1")
                .collect(Collectors.joining(","))));
  }

  private OpenLineage.SchemaDatasetFacet getSchema(String... fields) {
    return openLineage.newSchemaDatasetFacet(
        Arrays.stream(fields)
            .map(
                f ->
                    openLineage
                        .newSchemaDatasetFacetFieldsBuilder()
                        .name(f.split(";")[0])
                        .type(f.split(";")[1])
                        .build())
            .collect(Collectors.toList()));
  }
}
