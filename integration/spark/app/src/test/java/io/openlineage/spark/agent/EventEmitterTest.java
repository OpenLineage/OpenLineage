/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.LineageCompatibility;
import io.openlineage.client.transports.ConsoleConfig;
import io.openlineage.client.transports.FacetsConfig;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import lombok.SneakyThrows;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;

class EventEmitterTest {
  @SneakyThrows
  @Test
  void testApplicationNameOverride() {
    String appName = "test-app";
    String overrideName = "override-app";

    SparkConf sparkConf =
        new SparkConf().setAppName(appName).set(ArgumentParser.SPARK_CONF_APP_NAME, overrideName);
    SparkOpenLineageConfig olConfig = ArgumentParser.parse(sparkConf);
    EventEmitter eventEmitter = new EventEmitter(olConfig, appName);

    assertThat(eventEmitter.getApplicationJobName()).isEqualTo(overrideName);
  }

  @SneakyThrows
  @Test
  void testApplicationJobNameCanBeUpdatedAfterConstruction() {
    String appName = "raw-spark-app-name";

    SparkConf sparkConf = new SparkConf().setAppName(appName);
    SparkOpenLineageConfig olConfig = ArgumentParser.parse(sparkConf);
    EventEmitter eventEmitter = new EventEmitter(olConfig, appName);

    assertThat(eventEmitter.getApplicationJobName()).isEqualTo(appName);

    String resolvedName = "glue_job_name";
    eventEmitter.setApplicationJobName(resolvedName);

    assertThat(eventEmitter.getApplicationJobName()).isEqualTo(resolvedName);
  }

  @SneakyThrows
  @Test
  void testLineageCompatibilityFromSparkConfigIsPassedToClient() {
    SparkConf sparkConf = new SparkConf().set("spark.openlineage.lineage.compatibility", "legacy");

    SparkOpenLineageConfig olConfig = ArgumentParser.parse(sparkConf);
    EventEmitter eventEmitter = new EventEmitter(olConfig, "test-app");

    assertThat(olConfig.getLineageConfig().getCompatibility())
        .isEqualTo(LineageCompatibility.LEGACY);
    assertThat(eventEmitter.getClient())
        .extracting("lineageCompatibility")
        .isEqualTo(LineageCompatibility.LEGACY);
  }

  @SneakyThrows
  @Test
  void testNullLineageConfigDefaultsToNone() {
    SparkOpenLineageConfig config = mock(SparkOpenLineageConfig.class);
    when(config.getNamespace()).thenReturn("default");
    when(config.getFacetsConfig()).thenReturn(new FacetsConfig());
    when(config.getTransportConfig()).thenReturn(new ConsoleConfig());

    EventEmitter eventEmitter = new EventEmitter(config, "test-app");

    assertThat(eventEmitter.getClient())
        .extracting("lineageCompatibility")
        .isEqualTo(LineageCompatibility.NONE);
  }
}
