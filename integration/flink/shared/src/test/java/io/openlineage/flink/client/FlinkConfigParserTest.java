/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.flink.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.io.Resources;
import io.openlineage.client.LineageCompatibility;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.KafkaConfig;
import io.openlineage.flink.config.FlinkConfigParser;
import io.openlineage.flink.config.FlinkDatasetConfig;
import io.openlineage.flink.config.FlinkDatasetKafkaConfig;
import io.openlineage.flink.config.FlinkOpenLineageConfig;
import java.net.URI;
import lombok.SneakyThrows;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FlinkConfigParserTest {

  Configuration configuration;
  ConfigOption transportTypeOption =
      ConfigOptions.key("openlineage.transport.type").stringType().noDefaultValue();
  ConfigOption urlOption =
      ConfigOptions.key("openlineage.transport.url").stringType().noDefaultValue();
  ConfigOption apiKeyOption =
      ConfigOptions.key("openlineage.transport.auth.apiKey").stringType().noDefaultValue();
  ConfigOption authTypeOption =
      ConfigOptions.key("openlineage.transport.auth.type").stringType().noDefaultValue();
  ConfigOption testHeaderOption =
      ConfigOptions.key("openlineage.transport.headers.testHeader").stringType().noDefaultValue();
  ConfigOption testCompressionOption =
      ConfigOptions.key("openlineage.transport.compression").stringType().noDefaultValue();
  ConfigOption lineageCompatibilityOption =
      ConfigOptions.key("openlineage.lineage.compatibility").stringType().noDefaultValue();

  ConfigOption facetXDisabled =
      ConfigOptions.key("openlineage.facets.facetX.disabled").booleanType().noDefaultValue();
  ConfigOption facetYDisabled =
      ConfigOptions.key("openlineage.facets.facetY.disabled").booleanType().noDefaultValue();
  ConfigOption detachedStartEventEmitTimeoutOption =
      ConfigOptions.key("openlineage.flink.detachedStartEventEmitTimeoutInSeconds")
          .stringType()
          .noDefaultValue();
  ConfigOption enableDetachedJobTrackingOption =
      ConfigOptions.key("openlineage.flink.enableDetachedJobTracking")
          .booleanType()
          .noDefaultValue();
  ConfigOption disableCheckpointTrackingOption =
      ConfigOptions.key("openlineage.flink.disableCheckpointTracking")
          .booleanType()
          .noDefaultValue();

  @BeforeEach
  void beforeEach() {
    configuration = new Configuration();
  }

  @Test
  @SneakyThrows
  void testFlinkConfToTransportConfig() {
    configuration.set(transportTypeOption, "http");
    configuration.set(urlOption, "http://some-url");
    configuration.set(apiKeyOption, "some-api-key");
    configuration.set(authTypeOption, "api_key");
    configuration.set(testHeaderOption, "some-header");
    configuration.set(testCompressionOption, "gzip");

    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);

    assertTrue(config.getTransportConfig() instanceof HttpConfig);
    HttpConfig transportConfig = (HttpConfig) config.getTransportConfig();

    assertEquals(new URI("http://some-url"), transportConfig.getUrl());
    assertThat(transportConfig.getAuth().getToken()).contains("some-api-key");
    assertEquals("some-header", transportConfig.getHeaders().get("testHeader"));
    assertEquals(HttpConfig.Compression.GZIP, transportConfig.getCompression());
  }

  @Test
  void testKafkaTransportPreservesDottedPropertyKeys() {
    configuration.set(transportTypeOption, "kafka");
    configuration.setString("openlineage.transport.topicName", "lineage-events");
    configuration.setString("openlineage.transport.properties.bootstrap.servers", "broker:9092");
    configuration.setString("openlineage.transport.properties.security.protocol", "SASL_SSL");
    String jaas =
        "org.apache.kafka.common.security.scram.ScramLoginModule required "
            + "username=\"lineage\" password=\"test-password\";";
    configuration.setString("openlineage.transport.properties.sasl.jaas.config", jaas);
    configuration.setString("openlineage.transport.properties.acks", "all");

    KafkaConfig transportConfig =
        (KafkaConfig) FlinkConfigParser.parse(configuration).getTransportConfig();

    assertThat(transportConfig.getTopicName()).isEqualTo("lineage-events");
    assertThat(transportConfig.getProperties())
        .containsEntry("bootstrap.servers", "broker:9092")
        .containsEntry("security.protocol", "SASL_SSL")
        .containsEntry("sasl.jaas.config", jaas)
        .containsEntry("acks", "all");
  }

  @Test
  void testHttpTransportPreservesDottedHeaderKeys() {
    configuration.set(transportTypeOption, "http");
    configuration.set(urlOption, "http://some-url");
    configuration.setString("openlineage.transport.headers.x.lineage.token", "header-value");

    HttpConfig transportConfig =
        (HttpConfig) FlinkConfigParser.parse(configuration).getTransportConfig();

    assertThat(transportConfig.getHeaders()).containsEntry("x.lineage.token", "header-value");
  }

  @Test
  void testHttpTransportPreservesDottedUrlParameterKeys() {
    configuration.set(transportTypeOption, "http");
    configuration.set(urlOption, "http://some-url");
    configuration.setString("openlineage.transport.urlParams.lineage.source", "flink");

    HttpConfig transportConfig =
        (HttpConfig) FlinkConfigParser.parse(configuration).getTransportConfig();

    assertThat(transportConfig.getUrlParams()).containsEntry("lineage.source", "flink");
  }

  @Test
  void testFlinkConfArrayEntry() {
    configuration.set(transportTypeOption, "console");
    configuration.set(facetXDisabled, "true");
    configuration.set(facetYDisabled, "false");

    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);

    assertThat(config.getFacetsConfig().getEffectiveDisabledFacets()).containsExactly("facetX");
  }

  @Test
  void testConfigReadFromYamlFile() {
    String propertyBefore = System.getProperty("user.dir");
    System.setProperty("user.dir", Resources.getResource("config").getPath());

    FlinkOpenLineageConfig config = FlinkConfigParser.parse(new Configuration());
    System.setProperty("user.dir", propertyBefore);

    assertThat(config.getTransportConfig()).isInstanceOf(HttpConfig.class);

    HttpConfig httpConfig = (HttpConfig) config.getTransportConfig();
    assertThat(httpConfig.getUrl().toString()).isEqualTo("http://localhost:1010");
    assertThat(httpConfig.getAuth().getToken()).isEqualTo("Bearer random_token");
  }

  @Test
  void testFlinkConfOverwritesYamlFile() {
    configuration.set(transportTypeOption, "http");
    configuration.set(urlOption, "http://some-url");

    String propertyBefore = System.getProperty("user.dir");
    System.setProperty("user.dir", Resources.getResource("config").getPath());

    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);
    System.setProperty("user.dir", propertyBefore);

    assertThat(config.getTransportConfig()).isInstanceOf(HttpConfig.class);

    HttpConfig httpConfig = (HttpConfig) config.getTransportConfig();

    // URL overwritten by SparkConf
    assertThat(httpConfig.getUrl().toString()).isEqualTo("http://some-url");

    // API config from yaml file
    assertThat(httpConfig.getAuth().getToken()).isEqualTo("Bearer random_token");
  }

  @Test
  void testResolveTopicPattern() {
    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);
    assertThat(config)
        .extracting(FlinkOpenLineageConfig::getDatasetConfig)
        .extracting(FlinkDatasetConfig::getKafkaConfig)
        .extracting(FlinkDatasetKafkaConfig::getResolveTopicPattern)
        .isEqualTo(true);

    configuration.set(
        ConfigOptions.key("openlineage.dataset.kafka.resolveTopicPattern")
            .booleanType()
            .noDefaultValue(),
        false);
    config = FlinkConfigParser.parse(configuration);
    assertThat(config.getDatasetConfig().getKafkaConfig().getResolveTopicPattern()).isFalse();
  }

  @Test
  void testDetachedStartEventEmitTimeout() {
    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);
    assertThat(config.getDetachedStartEventEmitTimeoutInSeconds()).isEqualTo(5);

    configuration.set(detachedStartEventEmitTimeoutOption, "7");
    config = FlinkConfigParser.parse(configuration);
    assertThat(config.getDetachedStartEventEmitTimeoutInSeconds()).isEqualTo(7);
  }

  @Test
  void testEnableDetachedJobTracking() {
    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);
    assertThat(config.getEnableDetachedJobTracking()).isFalse();

    configuration.set(enableDetachedJobTrackingOption, true);
    config = FlinkConfigParser.parse(configuration);
    assertThat(config.getEnableDetachedJobTracking()).isTrue();
  }

  @Test
  void testDisableCheckpointTracking() {
    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);
    assertThat(config.getDisableCheckpointTracking()).isFalse();

    configuration.set(disableCheckpointTrackingOption, true);
    config = FlinkConfigParser.parse(configuration);
    assertThat(config.getDisableCheckpointTracking()).isTrue();
  }

  @Test
  void testLineageCompatibility() {
    configuration.set(lineageCompatibilityOption, "modern");

    FlinkOpenLineageConfig config = FlinkConfigParser.parse(configuration);

    assertThat(config.getLineageConfig().getCompatibility()).isEqualTo(LineageCompatibility.MODERN);
  }
}
