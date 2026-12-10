/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class StreamingScanDatasetBuilderRegistrationTest {

  @ParameterizedTest
  @MethodSource("spark3Factories")
  void registersStreamingScanBuilderWhenTheRuntimeProvidesThePlan(DatasetBuilderFactory factory) {
    OpenLineageContext context =
        OpenLineageContext.builder()
            .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(new SparkOpenLineageConfig())
            .build();

    assertThat(factory.getInputBuilders(context))
        .filteredOn(
            builder ->
                builder
                    .getClass()
                    .getSimpleName()
                    .equals("StreamingDataSourceV2ScanRelationDatasetBuilder"))
        .hasSize(streamingScanPlanIsPresent() ? 1 : 0);
  }

  private static Stream<DatasetBuilderFactory> spark3Factories() {
    return Stream.of(new Spark34DatasetBuilderFactory(), new Spark35DatasetBuilderFactory());
  }

  private static boolean streamingScanPlanIsPresent() {
    try {
      Class.forName(
          "org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation");
      return true;
    } catch (ClassNotFoundException ignored) {
      return false;
    }
  }
}
