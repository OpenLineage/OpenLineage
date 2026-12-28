/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.type.TypeReference;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.circuitBreaker.ExecutorCircuitBreaker;
import io.openlineage.client.circuitBreaker.JavaRuntimeCircuitBreaker;
import io.openlineage.client.circuitBreaker.JavaRuntimeCircuitBreakerConfig;
import io.openlineage.client.circuitBreaker.SimpleMemoryCircuitBreaker;
import io.openlineage.client.circuitBreaker.SimpleMemoryCircuitBreakerConfig;
import io.openlineage.client.circuitBreaker.TaskQueueCircuitBreaker;
import io.openlineage.client.dataset.namespace.resolver.DatasetNamespaceResolverConfig;
import io.openlineage.client.dataset.namespace.resolver.PatternMatchingGroupNamespaceResolverConfig;
import io.openlineage.client.dataset.namespace.resolver.PatternNamespaceResolverConfig;
import io.openlineage.client.metrics.MicrometerProvider;
import io.openlineage.client.transports.CompositeTransport;
import io.openlineage.client.transports.ConsoleConfig;
import io.openlineage.client.transports.ConsoleTransport;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpConfig.Compression;
import io.openlineage.client.transports.HttpProxyConfig;
import io.openlineage.client.transports.HttpTransport;
import io.openlineage.client.transports.NoopTransport;
import io.openlineage.client.transports.TransformTransport;
import io.openlineage.client.transports.Transport;
import io.openlineage.client.utils.TagField;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class ConfigTest {

  public static final String LOG_FILE_NAME = "test-logs.txt";

  @BeforeAll
  static void setupLogging() {
    // Set this before any logger is created
    System.setProperty("org.slf4j.simpleLogger.logFile", LOG_FILE_NAME);
  }

  @BeforeEach
  void clear() {
    MicrometerProvider.clear();
  }

  @Test
  void testLoadConfigFromYaml() throws URISyntaxException {
    OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/http.yaml"));
    assertThat(client.transport).isInstanceOf(HttpTransport.class);
  }

  @Test
  void testExplicitProxyConfigDeserializedFromYaml() {
    // Verifies that the `proxy:` block in a YAML config is fully deserialized into
    // HttpConfig.proxyConfig and that all three fields (host, port, nonProxyHosts) survive
    // the Jackson round-trip through OpenLineageClientUtils.loadOpenLineageConfigYaml.
    OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/http-proxy.yaml"),
            new com.fasterxml.jackson.core.type.TypeReference<OpenLineageConfig>() {});

    assertThat(config.getTransportConfig()).isInstanceOf(HttpConfig.class);
    HttpConfig httpConfig = (HttpConfig) config.getTransportConfig();
    HttpProxyConfig proxy = httpConfig.getProxyConfig();

    assertThat(proxy).isNotNull();
    assertThat(proxy.getHost()).isEqualTo("squid.internal");
    assertThat(proxy.getPort()).isEqualTo(3128);
    assertThat(proxy.getNonProxyHosts()).isEqualTo("localhost,*.internal");
  }

  @Test
  void testMissingProxyConfigDeserializedFromYaml() {
    // When no `proxy:` block is present the field must be null so that the transport
    // falls back to the SystemDefaultRoutePlanner (JVM system-property path).
    OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/http-proxy-system.yaml"),
            new com.fasterxml.jackson.core.type.TypeReference<OpenLineageConfig>() {});

    assertThat(config.getTransportConfig()).isInstanceOf(HttpConfig.class);
    HttpConfig httpConfig = (HttpConfig) config.getTransportConfig();

    assertThat(httpConfig.getProxyConfig()).isNull();
  }

  @SuppressWarnings({"unchecked", "PMD.AvoidAccessibilityAlteration"})
  @ParameterizedTest
  @ValueSource(strings = {"config/composite-array.yaml", "config/composite-map.yaml"})
  void testLoadCompositeTransportConfigFromYaml(String yamlFile)
      throws NoSuchFieldException,
          SecurityException,
          IllegalArgumentException,
          IllegalAccessException {
    OpenLineageClient client = Clients.newClient(new TestConfigPathProvider(yamlFile));
    assertThat(client.transport).isInstanceOf(CompositeTransport.class);
    CompositeTransport compositeTransport = (CompositeTransport) client.transport;
    Field transportsField = compositeTransport.getClass().getDeclaredField("transports");
    transportsField.setAccessible(true);
    List<Transport> target = (List<Transport>) transportsField.get(compositeTransport);
    assertThat(target).hasSize(2);
    assertThat(target.get(0)).isInstanceOf(HttpTransport.class);

    assertThat(target.get(1)).isInstanceOf(TransformTransport.class);
    assertThat(((TransformTransport) target.get(1)).getTransport())
        .isInstanceOf(ConsoleTransport.class);
  }

  @Test
  @SneakyThrows
  void testLoadTransformTransportConfigFromYaml() {
    OpenLineageClient client =
        Clients.newClient(new TestConfigPathProvider("config/transform.yaml"));

    assertThat(client.transport).isInstanceOf(TransformTransport.class);
    TransformTransport transformTransport = (TransformTransport) client.transport;

    assertThat(transformTransport.getTransformer())
        .isInstanceOf(TestingEventTransformer.class)
        .extracting("properties")
        .extracting("key1", "key2")
        .isEqualTo(Arrays.asList("value1", "value2"));

    assertThat(transformTransport.getTransport())
        .isInstanceOf(HttpTransport.class)
        .extracting("compression", "uri")
        .isEqualTo(
            Arrays.asList(Compression.GZIP, new URI("http://localhost:5050/api/v1/lineage")));
  }

  @Test
  void testDisableOverridesConfigFromYaml() throws URISyntaxException {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_DISABLED")).thenReturn("true");

      OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/http.yaml"));
      assertThat(client.transport).isInstanceOf(NoopTransport.class);
    }
  }

  @Test
  void testNoConfigRaisesException() throws URISyntaxException {
    assertThrows(OpenLineageClientException.class, () -> Clients.newClient());
  }

  @Test
  void testLoadConfigFromEnvVars() throws URISyntaxException {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getAllEnvironmentVariables())
          .thenReturn(Map.of("OPENLINEAGE__TRANSPORT__TYPE", "console"));

      OpenLineageClient client = Clients.newClient();
      assertThat(client.transport).isInstanceOf(ConsoleTransport.class);
    }
  }

  @Test
  void testLineageCompatibilityConfigFromYaml() {
    OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/lineage.yaml"),
            new TypeReference<OpenLineageConfig>() {});
    OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/lineage.yaml"));

    assertThat(config.getLineageConfig().getCompatibility()).isEqualTo(LineageCompatibility.LEGACY);
    assertThat(client.lineageCompatibility).isEqualTo(LineageCompatibility.LEGACY);
  }

  @Test
  void testLineageCompatibilityDefaultsToNone() {
    assertThat(new OpenLineageConfig().getLineageConfig().getCompatibility())
        .isEqualTo(LineageCompatibility.NONE);
    assertThat(OpenLineageClient.builder().build())
        .extracting("lineageCompatibility")
        .isEqualTo(LineageCompatibility.NONE);
  }

  @Test
  void testMissingLineageConfigDefaultsToNone() {
    OpenLineageConfig config = mock(OpenLineageConfig.class);
    when(config.getTransportConfig()).thenReturn(new ConsoleConfig());

    OpenLineageClient client = Clients.newClient(config);

    assertThat(client.lineageCompatibility).isEqualTo(LineageCompatibility.NONE);
  }

  @Test
  void testLoadLineageCompatibilityFromEnvVars() {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getAllEnvironmentVariables())
          .thenReturn(
              Map.of(
                  "OPENLINEAGE__TRANSPORT__TYPE",
                  "console",
                  "OPENLINEAGE__LINEAGE__COMPATIBILITY",
                  "modern"));

      OpenLineageClient client = Clients.newClient();

      assertThat(client.lineageCompatibility).isEqualTo(LineageCompatibility.MODERN);
    }
  }

  @Test
  void testRejectInvalidLineageCompatibility() {
    String yaml = "lineage:\n  compatibility: invalid\n";

    assertThrows(
        OpenLineageClientException.class,
        () ->
            OpenLineageClientUtils.loadOpenLineageConfigYaml(
                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)),
                new TypeReference<OpenLineageConfig>() {}));
  }

  @Test
  void testLoadConfigCompositeFromEnvVars() throws URISyntaxException {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getAllEnvironmentVariables())
          .thenReturn(
              Map.of(
                  "OPENLINEAGE__TRANSPORT__TYPE",
                  "composite",
                  "OPENLINEAGE__TRANSPORT__TRANSPORTS__FIRST__TYPE",
                  "console",
                  "OPENLINEAGE__TRANSPORT__TRANSPORTS__SECOND__TYPE",
                  "transform",
                  "OPENLINEAGE__TRANSPORT__TRANSPORTS__SECOND__TRANSFORMER_CLASS",
                  TestingEventTransformer.class.getName(),
                  "OPENLINEAGE__TRANSPORT__TRANSPORTS__SECOND__TRANSPORT__TYPE",
                  "http",
                  "OPENLINEAGE__TRANSPORT__TRANSPORTS__SECOND__TRANSPORT__URL",
                  "local"));

      OpenLineageClient client = Clients.newClient();
      assertThat(client.transport).isInstanceOf(CompositeTransport.class);

      assertThat(((CompositeTransport) client.transport).getTransports().get(0))
          .isInstanceOf(ConsoleTransport.class);

      Transport second = ((CompositeTransport) client.transport).getTransports().get(1);
      assertThat(second).isInstanceOf(TransformTransport.class);
      assertThat(((TransformTransport) second).getTransport())
          .isInstanceOf(HttpTransport.class)
          .extracting("uri")
          .isEqualTo(new URI("local"));
      assertThat((CompositeTransport) client.transport)
          .extracting("config")
          .extracting("continueOnFailure")
          .isEqualTo(true);
    }
  }

  @Test
  void testWrongDoesNotDisableConfigFromYaml() throws URISyntaxException {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_DISABLED")).thenReturn("anything_else");

      OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/http.yaml"));
      assertThat(client.transport).isInstanceOf(HttpTransport.class);
    }
  }

  @Test
  void testFacetsDisabledConfigFromYaml() throws URISyntaxException {
    OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/facets.yaml"));

    assertThat(client.disabledFacets).contains("facet1", "spark.logicalPlan");
  }

  @Test
  void testJavaRuntimeCircuitBreakerConfigFromYaml() throws URISyntaxException {
    OpenLineageClient client =
        Clients.newClient(new TestConfigPathProvider("config/circuitBreaker1.yaml"));

    assertThat(client.circuitBreaker.get())
        .isInstanceOf(JavaRuntimeCircuitBreaker.class)
        .hasFieldOrPropertyWithValue("config", new JavaRuntimeCircuitBreakerConfig(13, 10));

    assertThat(client.circuitBreaker.get().getCheckIntervalMillis()).isEqualTo(1000);
    assertThat(((ExecutorCircuitBreaker) client.circuitBreaker.get()).getTimeout()).isEmpty();

    client = Clients.newClient(new TestConfigPathProvider("config/circuitBreaker2.yaml"));

    assertThat(client.circuitBreaker.get())
        .isInstanceOf(JavaRuntimeCircuitBreaker.class)
        .hasFieldOrPropertyWithValue("config", new JavaRuntimeCircuitBreakerConfig(13, 7, 200, 90));
    assertThat(client.circuitBreaker.get().getCheckIntervalMillis()).isEqualTo(200);
  }

  @Test
  void testSimpleMemoryCircuitBreakerConfigFromYaml() throws URISyntaxException {
    OpenLineageClient client =
        Clients.newClient(new TestConfigPathProvider("config/circuitBreaker3.yaml"));

    assertThat(client.circuitBreaker.get())
        .isInstanceOf(SimpleMemoryCircuitBreaker.class)
        .hasFieldOrPropertyWithValue("config", new SimpleMemoryCircuitBreakerConfig(13));
    assertThat(client.circuitBreaker.get().getCheckIntervalMillis()).isEqualTo(1000);
    assertThat(((ExecutorCircuitBreaker) client.circuitBreaker.get()).getTimeout()).isEmpty();

    client = Clients.newClient(new TestConfigPathProvider("config/circuitBreaker4.yaml"));

    assertThat(client.circuitBreaker.get())
        .isInstanceOf(SimpleMemoryCircuitBreaker.class)
        .hasFieldOrPropertyWithValue("config", new SimpleMemoryCircuitBreakerConfig(13, 200, 90));
    assertThat(client.circuitBreaker.get().getCheckIntervalMillis()).isEqualTo(200);
  }

  @Test
  void testTaskQueueCircuitBreakerFromYaml() {
    OpenLineageClient client =
        Clients.newClient(new TestConfigPathProvider("config/circuitBreaker5.yaml"));

    assertThat(client.circuitBreaker.get())
        .isInstanceOf(TaskQueueCircuitBreaker.class)
        .hasFieldOrPropertyWithValue("blockingTimeInSeconds", 3L)
        .hasFieldOrPropertyWithValue("shutdownTimeoutSeconds", 4L);
  }

  @Test
  void testSimpleMetricsConfigFromYaml() {
    OpenLineageClient client = Clients.newClient(new TestConfigPathProvider("config/metrics.yaml"));
    CompositeMeterRegistry meterRegistry = (CompositeMeterRegistry) client.meterRegistry;
    assertThat(meterRegistry.getRegistries())
        .hasOnlyElementsOfType(SimpleMeterRegistry.class)
        .hasSize(1);
  }

  @Test
  void testCompositeMetricsConfigFromYaml() {
    OpenLineageClient client =
        Clients.newClient(new TestConfigPathProvider("config/metrics-composite.yaml"));
    CompositeMeterRegistry meterRegistry = (CompositeMeterRegistry) client.meterRegistry;
    assertThat(meterRegistry.getRegistries().iterator().next())
        .isInstanceOfSatisfying(
            CompositeMeterRegistry.class,
            x -> {
              assertThat(new ArrayList<>(x.getRegistries()))
                  .hasSize(1)
                  .anyMatch(y -> y instanceof SimpleMeterRegistry);
            });
  }

  static class TestConfigPathProvider implements ConfigPathProvider {
    private final Path path;

    @SneakyThrows
    public TestConfigPathProvider(String path) {
      this.path = Paths.get(this.getClass().getClassLoader().getResource(path).toURI());
    }

    @Override
    public List<Path> getPaths() {
      return Collections.singletonList(this.path);
    }
  }

  @Test
  void testOverwriteConfig() {
    OpenLineageConfig base = new OpenLineageConfig();
    OpenLineageConfig overwrite = new OpenLineageConfig();

    base.setMetricsConfig(null);
    overwrite.setMetricsConfig(Collections.singletonMap("k", "v"));

    base.setTransportConfig(new HttpConfig());
    overwrite.setTransportConfig(new ConsoleConfig());

    OpenLineageConfig config = (OpenLineageConfig) base.mergeWith(overwrite);
    assertThat(config.getMetricsConfig()).hasSize(1);
    assertThat(config.getTransportConfig()).isInstanceOf(ConsoleConfig.class);
  }

  @Test
  void testOverwriteLineageCompatibilityConfig() {
    OpenLineageConfig base = new OpenLineageConfig();
    OpenLineageConfig overwrite = new OpenLineageConfig();
    base.setLineageConfig(new LineageConfig(LineageCompatibility.LEGACY));
    overwrite.setLineageConfig(new LineageConfig(LineageCompatibility.MODERN));

    OpenLineageConfig config = (OpenLineageConfig) base.mergeWith(overwrite);

    assertThat(config.getLineageConfig().getCompatibility()).isEqualTo(LineageCompatibility.MODERN);
  }

  @Test
  void testOverwriteConfigOverwritesDeepTransport() {
    OpenLineageConfig base = new OpenLineageConfig();
    OpenLineageConfig overwrite = new OpenLineageConfig();

    HttpConfig baseHttpConfig = new HttpConfig();
    HttpConfig overwriteHttpConfig = new HttpConfig();

    baseHttpConfig.setEndpoint("endpoint1");
    baseHttpConfig.setMaxRetries(2);
    baseHttpConfig.setRetryIntervalMultiplier(3.0);
    overwriteHttpConfig.setEndpoint("endpoint2");
    overwriteHttpConfig.setRetryIntervalMillis(2500);
    overwriteHttpConfig.setMaxRetryIntervalMillis(10000);

    base.setTransportConfig(baseHttpConfig);
    overwrite.setTransportConfig(overwriteHttpConfig);

    OpenLineageConfig config = (OpenLineageConfig) base.mergeWith(overwrite);
    assertThat(((HttpConfig) config.getTransportConfig()).getEndpoint()).isEqualTo("endpoint2");
    assertThat(((HttpConfig) config.getTransportConfig()).getMaxRetries()).isEqualTo(2);
    assertThat(((HttpConfig) config.getTransportConfig()).getRetryIntervalMultiplier())
        .isEqualTo(3.0);
    assertThat(((HttpConfig) config.getTransportConfig()).getRetryIntervalMillis()).isEqualTo(2500);
    assertThat(((HttpConfig) config.getTransportConfig()).getMaxRetryIntervalMillis())
        .isEqualTo(10000);
  }

  @Test
  void testOverwriteDoesNotOverwriteCircuitBreakerWithDefaults() {
    OpenLineageConfig base = new OpenLineageConfig();
    OpenLineageConfig overwrite = new OpenLineageConfig();

    JavaRuntimeCircuitBreakerConfig baseCircuitBreaker = new JavaRuntimeCircuitBreakerConfig();
    JavaRuntimeCircuitBreakerConfig overwriteCircuitBreaker = new JavaRuntimeCircuitBreakerConfig();

    base.setCircuitBreaker(baseCircuitBreaker);
    overwrite.setCircuitBreaker(overwriteCircuitBreaker);

    baseCircuitBreaker.setMemoryThreshold(10); // non default setting
    overwriteCircuitBreaker.setMemoryThreshold(
        JavaRuntimeCircuitBreakerConfig.DEFAULT_MEMORY_THRESHOLD); // default setting

    base.mergeWith(overwrite);
    assertThat(((JavaRuntimeCircuitBreakerConfig) base.getCircuitBreaker()).getMemoryThreshold())
        .isEqualTo(10);
  }

  @Test
  void testDatasetNamespaceResolverConfig() {
    final OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/datasetNamespaceResolver.yaml"),
            new TypeReference<OpenLineageConfig>() {});

    assertThat(config.datasetConfig.getNamespaceResolvers()).hasSize(3);

    assertThat(config.datasetConfig.getNamespaceResolvers().get("kafka-prod"))
        .isInstanceOf(DatasetNamespaceResolverConfig.class)
        .hasFieldOrPropertyWithValue("schema", "kafka")
        .hasFieldOrPropertyWithValue(
            "hosts", Arrays.asList("kafka-prod13.company.com", "kafka-prod15.company.com"));

    assertThat(config.datasetConfig.getNamespaceResolvers().get("cassandra-prod"))
        .isInstanceOf(PatternNamespaceResolverConfig.class)
        .hasFieldOrPropertyWithValue("schema", "cassandra")
        .hasFieldOrPropertyWithValue("regex", "cassandra-prod(\\d)+\\.company\\.com");

    assertThat(config.datasetConfig.getNamespaceResolvers().get("test-pattern"))
        .isInstanceOf(PatternMatchingGroupNamespaceResolverConfig.class)
        .hasFieldOrPropertyWithValue("matchingGroup", "cluster")
        .hasFieldOrPropertyWithValue("schema", "cassandra")
        .hasFieldOrPropertyWithValue(
            "regex", "(?<cluster>[a-zA-Z-]+)-(\\d)+\\.company\\.com:[\\d]*");
  }

  @Test
  void testExtractTags() {
    final OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/tags.yaml"),
            new TypeReference<OpenLineageConfig>() {});

    assertThat(config.getJobConfig().getTags())
        .isEqualTo(Arrays.asList(new TagField("key", "value"), new TagField("tag2", "true")));
    assertThat(config.getRunConfig().getTags())
        .isEqualTo(
            Arrays.asList(
                new TagField("something", "will", "be"), new TagField("overwrite", "something")));
  }

  @Test
  void testExtractTagsEdgeCases() {
    final OpenLineageConfig config =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new TestConfigPathProvider("config/tags-edge-case.yaml"),
            new TypeReference<OpenLineageConfig>() {});

    assertThat(config.getJobConfig().getTags())
        .isEqualTo(
            Arrays.asList(
                new TagField("valid", "tag"),
                new TagField("single_tag", "true"),
                new TagField("key", "value", "source"),
                new TagField("missing-value", "true"),
                new TagField("dangling", "separator"),
                new TagField("too", "many", "parts"),
                new TagField("key with spaces", "value"),
                new TagField("key", "value with spaces"),
                new TagField("key", "value", "source with spaces"),
                new TagField("🔑", "🔧", "📱"),
                new TagField("key:with:colons", "value"),
                new TagField("key", "value:with:colons"),
                new TagField("tag;with;semicolons", "true"),
                new TagField("tag", "with;:semicolons")));
    assertThat(config.getRunConfig().getTags())
        .isEqualTo(
            Arrays.asList(
                new TagField("surrounding", "whitespace"), new TagField("whitespace", "around")));
  }

  @Test
  void testLoadNotExistingConfigFromYaml() throws IOException, InterruptedException {

    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getAllEnvironmentVariables())
          .thenReturn(Map.of("OPENLINEAGE__TRANSPORT__TYPE", "console"));

      Clients.newClient(() -> List.of(Paths.get("config/notexist.yaml")));
    }

    // Give it a moment to write
    Thread.sleep(100);

    String content = new String(Files.readAllBytes(Paths.get(LOG_FILE_NAME)));
    assertThat(content)
        .contains(
            "Unable to load config from [config/notexist.yaml]. Trying to load it from EnvVars");

    Files.delete(Paths.get(LOG_FILE_NAME));

    System.clearProperty("org.slf4j.simpleLogger.logFile");
  }
}
