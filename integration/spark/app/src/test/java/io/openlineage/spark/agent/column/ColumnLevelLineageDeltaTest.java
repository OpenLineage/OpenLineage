/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.column;

import static io.openlineage.spark.agent.column.ColumnLevelLineageTestUtils.assertColumnDependsOn;
import static io.openlineage.spark.agent.column.ColumnLevelLineageTestUtils.assertColumnDependsOnInputs;
import static io.openlineage.spark.agent.column.ColumnLevelLineageTestUtils.assertColumnDependsOnType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Spark4CompatUtils;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.DatasetBuilderFactoryProvider;
import io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper;
import io.openlineage.spark.agent.util.DerbyUtils;
import io.openlineage.spark.agent.util.LastQueryExecutionSparkEventListener;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelLineageUtils;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import lombok.SneakyThrows;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.types.LongType$;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StringType$;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

@Tag("delta")
class ColumnLevelLineageDeltaTest {
  @SuppressWarnings("PMD")
  private static final String LOCAL_IP = "127.0.0.1";

  SparkSession spark;
  private static final String T1_EXPECTED_NAME = "/tmp/delta/t1";
  private static final String T2_EXPECTED_NAME = "/tmp/delta/t2";

  QueryExecution queryExecution = mock(QueryExecution.class);

  OpenLineageContext context;
  SparkListenerEvent event = mock(SparkListenerSQLExecutionEnd.class);
  OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
  OpenLineage.SchemaDatasetFacet schemaDatasetFacet =
      openLineage.newSchemaDatasetFacet(
          Arrays.asList(
              openLineage.newSchemaDatasetFacetFieldsBuilder().name("a").type("int").build(),
              openLineage.newSchemaDatasetFacetFieldsBuilder().name("b").type("int").build()));

  @BeforeEach
  @SneakyThrows
  public void beforeEach() {
    spark =
        SparkSession.builder()
            .master("local[*]")
            .appName("DeltaIntegrationTest")
            .config("spark.driver.host", LOCAL_IP)
            .config("spark.driver.bindAddress", LOCAL_IP)
            .config("spark.sql.shuffle.partitions", 1)
            .config("spark.sql.warehouse.dir", "file:/tmp/delta/")
            .config("spark.driver.extraJavaOptions", "-Dderby.system.home=/tmp/delta/derby")
            .config("spark.openlineage.transport.type", "http")
            .config("spark.extraListeners", LastQueryExecutionSparkEventListener.class.getName())
            .config("spark.jars.ivy", "/tmp/.ivy2/")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .getOrCreate();

    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    context =
        OpenLineageContext.builder()
            .sparkSession(spark)
            .sparkContext(spark.sparkContext())
            .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
            .queryExecution(queryExecution)
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(config)
            .sparkExtensionVisitorWrapper(mock(SparkOpenLineageExtensionVisitorWrapper.class))
            .build();

    context
        .getColumnLevelLineageVisitors()
        .addAll(DatasetBuilderFactoryProvider.getInstance().getColumnLevelLineageVisitors(context));

    FileSystem.get(spark.sparkContext().hadoopConfiguration())
        .delete(new Path("/tmp/delta/"), true);
  }

  @BeforeAll
  @SneakyThrows
  public static void beforeAll() {
    DerbyUtils.loadSystemProperty(ColumnLevelLineageDeltaTest.class.getName());
    Spark4CompatUtils.cleanupAnyExistingSession();
  }

  @AfterAll
  @SneakyThrows
  public static void afterAll() {
    DerbyUtils.clearDerbyProperty();
    Spark4CompatUtils.cleanupAnyExistingSession();
  }

  @Test
  void testMergeInto() {
    OpenLineage.ColumnLineageDatasetFacet facet =
        mergeT2IntoT1("WHEN MATCHED THEN UPDATE SET t1.b=t2.b WHEN NOT MATCHED THEN INSERT *");

    assertColumnDependsOn(facet, "a", "file", T1_EXPECTED_NAME, "a");
    assertColumnDependsOn(facet, "a", "file", T2_EXPECTED_NAME, "a");
    assertColumnDependsOn(facet, "b", "file", T2_EXPECTED_NAME, "b");

    assertEquals(2, facet.getFields().getAdditionalProperties().get("a").getInputFields().size());
    assertEquals(1, facet.getFields().getAdditionalProperties().get("b").getInputFields().size());
  }

  @Test
  void testMergeIntoWithNonAttributeAssignments() {
    OpenLineage.ColumnLineageDatasetFacet facet =
        mergeT2IntoT1(
            "WHEN MATCHED THEN UPDATE SET t1.b = concat(t1.b, t2.b)"
                + " WHEN NOT MATCHED THEN INSERT (a, b) VALUES (t2.a + 1, t2.b)");

    assertColumnDependsOnType(
        facet, "a", "file", T2_EXPECTED_NAME, "a", TransformationInfo.transformation());
    assertColumnDependsOnType(
        facet, "b", "file", T2_EXPECTED_NAME, "b", TransformationInfo.transformation());
    assertColumnDependsOnType(
        facet, "b", "file", T2_EXPECTED_NAME, "b", TransformationInfo.identity());

    // target columns read by the assignments are inputs as well
    assertColumnDependsOn(facet, "a", "file", T1_EXPECTED_NAME, "a");
    assertColumnDependsOnType(
        facet, "b", "file", T1_EXPECTED_NAME, "b", TransformationInfo.transformation());
  }

  @Test
  void testMergeIntoAssigningAnotherTargetColumn() {
    OpenLineage.ColumnLineageDatasetFacet facet =
        mergeT2IntoT1("WHEN MATCHED THEN UPDATE SET t1.a = t2.a + 1, t1.b = cast(t1.a AS STRING)");

    // b gets the column of the target, not what the same statement assigns to it
    assertColumnDependsOnInputs(facet, "b", 1);
    assertColumnDependsOnType(
        facet, "b", "file", T1_EXPECTED_NAME, "a", TransformationInfo.transformation());
  }

  @Test
  @EnabledIfSystemProperty(named = "spark.version", matches = "^(3\\.[4-9].*|[4-9].*)$")
  void testMergeIntoWithNotMatchedBySourceAssignments() {
    OpenLineage.ColumnLineageDatasetFacet facet =
        mergeT2IntoT1("WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t1.b = concat(t1.b, '!')");

    assertColumnDependsOnType(
        facet, "b", "file", T1_EXPECTED_NAME, "b", TransformationInfo.transformation());
  }

  private OpenLineage.ColumnLineageDatasetFacet mergeT2IntoT1(String whenClauses) {
    Dataset<Row> dataset =
        spark
            .createDataFrame(
                ImmutableList.of(
                    RowFactory.create(1L, "bat"),
                    RowFactory.create(2L, "mouse"),
                    RowFactory.create(3L, "horse")),
                new StructType(
                    new StructField[] {
                      new StructField("a", LongType$.MODULE$, false, Metadata.empty()),
                      new StructField("b", StringType$.MODULE$, false, Metadata.empty())
                    }))
            .repartition(1);
    dataset.createOrReplaceTempView("temp");

    // CREATE OR REPLACE TABLE ... AS SELECT fails on Spark 3.5 with Delta older than 3.3.3
    spark.sql("DROP TABLE IF EXISTS t1");
    spark.sql("DROP TABLE IF EXISTS t2");
    spark.sql("CREATE TABLE t1 USING delta LOCATION '/tmp/delta/t1' AS SELECT * FROM temp");
    spark.sql("CREATE TABLE t2 USING delta LOCATION '/tmp/delta/t2' AS SELECT * FROM temp");

    int plansBefore = LastQueryExecutionSparkEventListener.getExecutedLogicalPlans().size();
    spark.sql("MERGE INTO t1 USING t2 ON t1.a = t2.a " + whenClauses);

    when(queryExecution.optimizedPlan()).thenReturn(mergeIntoCommandSince(plansBefore).get());
    return ColumnLevelLineageUtils.buildColumnLineageDatasetFacet(
            event, context, schemaDatasetFacet)
        .get();
  }

  @Test
  void testMergeIntoWithCteReferencedMoreThanOnce() {
    spark.sql(
        "CREATE TABLE orders USING delta LOCATION '/tmp/delta/orders' AS SELECT * FROM VALUES"
            + " (1, 10, 5.0D), (2, 20, 7.5D) AS v(order_id, user_id, amount)");
    spark.sql(
        "CREATE TABLE out_multi (order_id INT, user_id INT, total DOUBLE)"
            + " USING delta LOCATION '/tmp/delta/out_multi'");

    // CTE `o` is referenced twice. A view over a DataFrame keeps the DataFrame's analyzed plan, so
    // the MERGE source keeps `o` as a WithCTE with CTERelationRefs, and the second reference gets
    // fresh expression ids. (MERGE ... USING (WITH ...) has the CTE inlined by then.) The test
    // uses SQL, not io.delta.tables, so it compiles without Delta.
    spark
        .sql(
            "WITH o AS (SELECT order_id, user_id, amount FROM orders),"
                + " agg AS (SELECT user_id, sum(amount) AS user_total FROM o GROUP BY user_id)"
                + " SELECT o.order_id, o.user_id, agg.user_total AS total"
                + " FROM o JOIN agg ON o.user_id = agg.user_id")
        .createOrReplaceTempView("cte_source");
    int plansBefore = LastQueryExecutionSparkEventListener.getExecutedLogicalPlans().size();
    spark.sql(
        "MERGE INTO out_multi t USING cte_source s ON t.order_id = s.order_id"
            + " WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");

    when(queryExecution.optimizedPlan()).thenReturn(mergeIntoCommandSince(plansBefore).get());
    OpenLineage.SchemaDatasetFacet outputSchema =
        openLineage.newSchemaDatasetFacet(
            Arrays.asList(
                openLineage
                    .newSchemaDatasetFacetFieldsBuilder()
                    .name("order_id")
                    .type("int")
                    .build(),
                openLineage
                    .newSchemaDatasetFacetFieldsBuilder()
                    .name("user_id")
                    .type("int")
                    .build(),
                openLineage
                    .newSchemaDatasetFacetFieldsBuilder()
                    .name("total")
                    .type("double")
                    .build()));
    OpenLineage.ColumnLineageDatasetFacet facet =
        ColumnLevelLineageUtils.buildColumnLineageDatasetFacet(event, context, outputSchema).get();

    assertColumnDependsOn(facet, "order_id", "file", "/tmp/delta/orders", "order_id");
    assertColumnDependsOn(facet, "user_id", "file", "/tmp/delta/orders", "user_id");
    assertColumnDependsOn(facet, "total", "file", "/tmp/delta/orders", "amount");
  }

  // the listener keeps the plans of every test in this JVM, so only look at the plans captured
  // after `from`, once the listener has caught up
  @SneakyThrows
  private Optional<LogicalPlan> mergeIntoCommandSince(int from) {
    spark.sparkContext().listenerBus().waitUntilEmpty(10_000);
    List<LogicalPlan> plans = LastQueryExecutionSparkEventListener.getExecutedLogicalPlans();
    return plans.subList(from, plans.size()).stream()
        .filter(p -> p.getClass().getCanonicalName().endsWith("MergeIntoCommand"))
        .reduce((first, second) -> second);
  }
}
