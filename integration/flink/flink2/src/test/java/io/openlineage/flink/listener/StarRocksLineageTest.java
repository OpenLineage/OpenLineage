/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.flink.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.OpenLineage.RunEvent.EventType;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.flink.api.OpenLineageContext;
import io.openlineage.flink.api.OpenLineageContext.JobIdentifier;
import io.openlineage.flink.client.Versions;
import io.openlineage.flink.config.FlinkOpenLineageConfig;
import io.openlineage.flink.converter.LineageGraphConverter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.planner.lineage.TableLineageDataset;
import org.apache.flink.table.planner.lineage.TableLineageDatasetImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class StarRocksLineageTest {
  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:mysql://sr.example.invalid:9030",
        "jdbc:mysql://sr.example.invalid:9030/analytics",
        "jdbc:mysql://sr.example.invalid:9030/another_default?useSSL=false"
      })
  void testSqlTableOptionsProducePhysicalIdentity(String jdbcUrl) {
    Map<String, String> options = options();
    options.put("jdbc-url", jdbcUrl);

    RunEvent event = convert(options);

    assertThat(event.getOutputs()).hasSize(1);
    assertThat(event.getOutputs().get(0).getNamespace())
        .isEqualTo("mysql://sr.example.invalid:9030");
    assertThat(event.getOutputs().get(0).getName()).isEqualTo("analytics.events");
    assertThat(event.getOutputs().get(0).getFacets().getSchema().getFields()).hasSize(1);
  }

  @Test
  void testMultipleFrontendsUseJdbcNaming() {
    Map<String, String> options = options();
    options.put("jdbc-url", "jdbc:mysql://sr1.example.invalid:9030,sr2.example.invalid:9030");

    RunEvent event = convert(options);

    assertThat(event.getOutputs().get(0).getNamespace())
        .isEqualTo("mysql://sr1.example.invalid:9030,sr2.example.invalid:9030");
    assertThat(event.getOutputs().get(0).getName()).isEqualTo("analytics.events");
  }

  @ParameterizedTest
  @ValueSource(strings = {"jdbc-url", "database-name", "table-name"})
  void testMissingOptionsKeepExistingLogicalIdentity(String key) {
    Map<String, String> options = options();
    options.remove(key);

    assertLogicalIdentity(convert(options));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:postgresql://sr.example.invalid:9030",
        "jdbc:mysql://user:fixture_secret@sr.example.invalid:9030",
        "jdbc:mysql:///missing-host",
        "jdbc:mysql://sr.example.invalid:70000"
      })
  void testInvalidOrCredentialBearingAddressKeepsLogicalIdentity(String url) {
    Map<String, String> options = options();
    options.put("jdbc-url", url);
    RunEvent event = convert(options);

    assertLogicalIdentity(event);
    assertThat(OpenLineageClientUtils.toJson(event)).doesNotContain("fixture_secret");
  }

  @Test
  void testQueryCredentialsAreNotPartOfPhysicalIdentity() {
    Map<String, String> options = options();
    options.put(
        "jdbc-url", "jdbc:mysql://sr.example.invalid:9030?user=lineage&password=fixture_secret");
    RunEvent event = convert(options);

    assertThat(event.getOutputs().get(0).getNamespace())
        .isEqualTo("mysql://sr.example.invalid:9030");
    assertThat(event.getOutputs().get(0).getName()).isEqualTo("analytics.events");
    assertThat(OpenLineageClientUtils.toJson(event)).doesNotContain("fixture_secret");
  }

  @Test
  void testJdbcConnectorBehaviorIsUnchanged() {
    RunEvent event =
        convert(
            Map.of(
                "connector",
                "jdbc",
                "url",
                "jdbc:mysql://jdbc.example.invalid:3306/warehouse",
                "table-name",
                "orders"));

    assertThat(event.getOutputs()).hasSize(1);
    assertThat(event.getOutputs().get(0).getNamespace())
        .isEqualTo("mysql://jdbc.example.invalid:3306");
    assertThat(event.getOutputs().get(0).getName()).isEqualTo("warehouse.orders");
  }

  private RunEvent convert(Map<String, String> options) {
    CatalogTable origin =
        CatalogTable.newBuilder()
            .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
            .options(options)
            .build();
    ResolvedCatalogTable resolved =
        new ResolvedCatalogTable(origin, ResolvedSchema.of(Column.physical("id", DataTypes.INT())));
    ContextResolvedTable table =
        ContextResolvedTable.temporary(
            ObjectIdentifier.of("default_catalog", "default_database", "logical_sr_alias"),
            resolved);
    TableLineageDataset dataset = new TableLineageDatasetImpl(table, Optional.empty());
    LineageVertex sink = mock(LineageVertex.class);
    when(sink.datasets()).thenReturn(List.of(dataset));
    LineageGraph graph = mock(LineageGraph.class);
    when(graph.sources()).thenReturn(List.of());
    when(graph.sinks()).thenReturn(List.of(sink));
    OpenLineageContext context =
        OpenLineageContext.builder()
            .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
            .config(new FlinkOpenLineageConfig())
            .jobId(
                JobIdentifier.builder().jobName("starrocks-identity").jobNamespace("test").build())
            .build();
    return new LineageGraphConverter(
            context, new OpenLineageJobStatusChangedListenerFactory().loadVisitorFactory())
        .convert(graph, EventType.START);
  }

  private Map<String, String> options() {
    Map<String, String> options = new HashMap<>();
    options.put("connector", "starrocks");
    options.put("jdbc-url", "jdbc:mysql://sr.example.invalid:9030");
    options.put("load-url", "sr.example.invalid:8030");
    options.put("database-name", "analytics");
    options.put("table-name", "events");
    options.put("username", "lineage");
    options.put("password", "test-password");
    return options;
  }

  private void assertLogicalIdentity(RunEvent event) {
    assertThat(event.getOutputs()).hasSize(1);
    assertThat(event.getOutputs().get(0).getName())
        .isEqualTo("default_catalog.default_database.logical_sr_alias");
    assertThat(event.getOutputs().get(0).getNamespace()).isEmpty();
  }
}
