/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.filesystem.FilesystemDatasetUtils;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper;
import io.openlineage.spark.agent.util.LastQueryExecutionSparkEventListener;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelLineageUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import lombok.SneakyThrows;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ColumnLevelLineageWildcardParquetReadTest {

  private static Path tmpDir;
  private static String inDirUri;
  private static String outDirUri;

  SparkSession spark;
  OpenLineageContext context;
  SparkListenerSQLExecutionEnd event = mock(SparkListenerSQLExecutionEnd.class);
  QueryExecution queryExecution = mock(QueryExecution.class);
  OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);

  @BeforeAll
  @SneakyThrows
  static void beforeAll() {
    tmpDir = Files.createTempDirectory("ol-wildcard-cll");
    inDirUri = tmpDir.resolve("in").toUri().toString();
    outDirUri = tmpDir.resolve("out").toUri().toString();
  }

  @AfterAll
  @SneakyThrows
  static void afterAll() {
    deleteRecursively(tmpDir);
  }

  @SneakyThrows
  private static void deleteRecursively(Path path) {
    if (!Files.exists(path)) {
      return;
    }
    if (Files.isDirectory(path)) {
      Files.list(path).forEach(ColumnLevelLineageWildcardParquetReadTest::deleteRecursively);
    }
    Files.delete(path);
  }

  @BeforeEach
  @SneakyThrows
  void setUp() {
    spark =
        SparkSession.builder()
            .master("local[*]")
            .appName("WildcardColumnLineage")
            .config("spark.extraListeners", LastQueryExecutionSparkEventListener.class.getName())
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .getOrCreate();

    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDatasetLineageEnabled(true);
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

    // two parquet files under the input directory, so that reading the directory with a
    // wildcard expands to multiple root paths
    deleteRecursively(tmpDir.resolve("in"));
    Files.createDirectories(tmpDir.resolve("in"));
    spark.range(2).repartition(2).write().mode("overwrite").parquet(inDirUri);
    LastQueryExecutionSparkEventListener.getExecutedLogicalPlans().clear();
  }

  @Test
  void wildcardReadColumnLineagePointsAtDirectoryDataset() {
    Dataset<Row> df = spark.read().parquet(inDirUri + "/*.parquet");
    df.write().mode("overwrite").parquet(outDirUri);

    LogicalPlan plan = LastQueryExecutionSparkEventListener.getLastExecutedLogicalPlan().get();
    when(queryExecution.optimizedPlan()).thenReturn(plan);

    OpenLineage.SchemaDatasetFacet schemaFacet =
        openLineage.newSchemaDatasetFacet(
            Arrays.asList(
                openLineage
                    .newSchemaDatasetFacetFieldsBuilder()
                    .name("id")
                    .type("bigint")
                    .build()));

    OpenLineage.ColumnLineageDatasetFacet facet =
        ColumnLevelLineageUtils.buildColumnLineageDatasetFacet(event, context, schemaFacet).get();

    DatasetIdentifier expectedInput =
        FilesystemDatasetUtils.fromLocation(tmpDir.resolve("in").toUri());

    OpenLineage.ColumnLineageDatasetFacetFields fields = facet.getFields();
    assertThat(fields.getAdditionalProperties()).containsKey("id");
    assertThat(fields.getAdditionalProperties().get("id").getInputFields())
        .describedAs(
            "column lineage input fields must reference the input directory %s, not individual files",
            expectedInput.getName())
        .hasSize(1)
        .first()
        .satisfies(
            f -> {
              assertThat(f.getNamespace()).isEqualTo(expectedInput.getNamespace());
              assertThat(f.getName()).isEqualTo(expectedInput.getName());
              assertThat(f.getField()).isEqualTo("id");
            });
  }
}
