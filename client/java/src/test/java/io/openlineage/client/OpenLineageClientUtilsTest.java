/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.TransportConfig;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/** Unit tests for {@link OpenLineageClientUtils}. */
class OpenLineageClientUtilsTest {
  private static final String VALUE = "test";
  private static final Object OBJECT = new Object(VALUE);
  private static final TypeReference<Object> TYPE = new TypeReference<Object>() {};
  private static final String JSON = "{\"value\":\"" + VALUE + "\"}";

  @BeforeEach
  public void setUp() {
    OpenLineageClientUtils.configureObjectMapper(new String[] {});
  }

  @Test
  void testToJson() {
    final String actual = OpenLineageClientUtils.toJson(OBJECT);
    assertThat(actual).isEqualTo(JSON);
  }

  @Test
  void testToJson_withDisabledFacets() {
    OpenLineageClientUtils.configureObjectMapper(new String[] {"excludedValue"});
    final String actual = OpenLineageClientUtils.toJson(new ObjectWithDisabledFacets("a", "b"));

    assertThat(actual).contains("notExcludedValue");
    assertThat(actual).doesNotContain("excludedValue");
  }

  @Test
  void testToJson_withDisabledFacetsIsNull() {
    OpenLineageClientUtils.configureObjectMapper();
    final String actual = OpenLineageClientUtils.toJson(new ObjectWithDisabledFacets("a", "b"));

    assertThat(actual).contains("notExcludedValue");
    assertThat(actual).contains("excludedValue");
  }

  @Test
  void testToJson_throwsOnNull() {
    assertThatNullPointerException().isThrownBy(() -> OpenLineageClientUtils.toJson(null));
  }

  @Test
  void testFromJson() {
    final Object actual = OpenLineageClientUtils.fromJson(JSON, TYPE);
    assertThat(actual).isEqualToComparingFieldByField(OBJECT);
  }

  @Test
  void testFromJson_throwsOnNull() {
    assertThatNullPointerException().isThrownBy(() -> OpenLineageClientUtils.fromJson(JSON, null));
    assertThatNullPointerException().isThrownBy(() -> OpenLineageClientUtils.fromJson(null, TYPE));
  }

  @Test
  void testToUrl() throws Exception {
    final String urlString = "http://test.com:8080";
    final URI expected = new URI(urlString);
    final URI actual = OpenLineageClientUtils.toUri(urlString);
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  void testToUrl_throwsOnNull() {
    assertThatNullPointerException().isThrownBy(() -> OpenLineageClientUtils.toUri(null));
  }

  @JsonAutoDetect(fieldVisibility = Visibility.ANY)
  static final class Object {
    final String value;

    @JsonCreator
    Object(@JsonProperty("value") final String value) {
      this.value = value;
    }
  }

  @JsonAutoDetect(fieldVisibility = Visibility.ANY)
  static final class ObjectWithDisabledFacets {
    final String excludedValue;
    final String notExcludedValue;

    @JsonCreator
    ObjectWithDisabledFacets(
        @JsonProperty("excludedValue") final String excludedValue,
        @JsonProperty("notExcludedValue") final String notExcludedValue) {
      this.excludedValue = excludedValue;
      this.notExcludedValue = notExcludedValue;
    }
  }

  @Test
  void loadOpenLineageYaml_shouldDeserialiseYamlEncodedInputStreams() {
    String yamlString =
        "transport:\n"
            + "  type: http\n"
            + "  url: http://localhost:5050\n"
            + "  endpoint: api/v1/lineage\n"
            + "  compression: gzip\n";

    byte[] bytes = yamlString.getBytes(StandardCharsets.UTF_8);

    OpenLineageConfig openLineageConfig =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new ByteArrayInputStream(bytes), new TypeReference<OpenLineageConfig>() {});
    TransportConfig transportConfig = openLineageConfig.getTransportConfig();
    assertThat(transportConfig).isNotNull();
    assertThat(transportConfig).isInstanceOf(HttpConfig.class);
    HttpConfig httpConfig = (HttpConfig) transportConfig;
    assertThat(httpConfig.getUrl()).isEqualTo(URI.create("http://localhost:5050"));
    assertThat(httpConfig.getEndpoint()).isEqualTo("api/v1/lineage");
    assertThat(httpConfig.getCompression()).isEqualTo(HttpConfig.Compression.GZIP);
  }

  @Test
  void loadOpenLineageYaml_shouldFallbackAndDeserialiseJsonEncodedInputStreams() {
    byte[] bytes =
        "{\"transport\":{\"type\":\"http\",\"url\":\"https://localhost:1234/api/v1/lineage\",\"compression\":\"gzip\"}}"
            .getBytes(StandardCharsets.UTF_8);

    OpenLineageConfig openLineageConfig =
        OpenLineageClientUtils.loadOpenLineageConfigYaml(
            new ByteArrayInputStream(bytes), new TypeReference<OpenLineageConfig>() {});
    TransportConfig transportConfig = openLineageConfig.getTransportConfig();
    assertThat(transportConfig).isNotNull();
    assertThat(transportConfig).isInstanceOf(HttpConfig.class);
    HttpConfig httpConfig = (HttpConfig) transportConfig;
    assertThat(httpConfig.getUrl()).isEqualTo(URI.create("https://localhost:1234/api/v1/lineage"));
    assertThat(httpConfig.getCompression()).isEqualTo(HttpConfig.Compression.GZIP);
  }

  @Test
  void loadOpenLineageJson_ShouldDeserialiseJsonEncodedInputStreams() {
    byte[] bytes =
        "{\"transport\":{\"type\":\"http\",\"url\":\"https://localhost:1234/api/v1/lineage\",\"compression\":\"gzip\"}}"
            .getBytes(StandardCharsets.UTF_8);

    OpenLineageConfig openLineageConfig =
        OpenLineageClientUtils.loadOpenLineageConfigJson(
            new ByteArrayInputStream(bytes), new TypeReference<OpenLineageConfig>() {});
    TransportConfig transportConfig = openLineageConfig.getTransportConfig();
    assertThat(transportConfig).isNotNull();
    assertThat(transportConfig).isInstanceOf(HttpConfig.class);
    HttpConfig httpConfig = (HttpConfig) transportConfig;
    assertThat(httpConfig.getUrl()).isEqualTo(URI.create("https://localhost:1234/api/v1/lineage"));
    assertThat(httpConfig.getCompression()).isEqualTo(HttpConfig.Compression.GZIP);
  }

  @Test
  void testGetOrCreateExecutor_createsFixedThreadPool() {
    // Clear any existing executor first
    clearExecutor();

    ExecutorService executor = OpenLineageClientUtils.getOrCreateExecutor();

    assertThat(executor).isNotNull();
    assertThat(executor).isInstanceOf(ThreadPoolExecutor.class);

    ThreadPoolExecutor threadPool = (ThreadPoolExecutor) executor;
    // FixedThreadPool has core and max pool size equal
    assertThat(threadPool.getCorePoolSize())
        .isEqualTo(OpenLineageClientUtils.DEFAULT_THREAD_POOL_SIZE);
    assertThat(threadPool.getMaximumPoolSize())
        .isEqualTo(OpenLineageClientUtils.DEFAULT_THREAD_POOL_SIZE);
  }

  @Test
  void testGetOrCreateExecutor_returnsSameInstanceOnMultipleCalls() {
    // Clear any existing executor first
    clearExecutor();

    ExecutorService executor1 = OpenLineageClientUtils.getOrCreateExecutor();
    ExecutorService executor2 = OpenLineageClientUtils.getOrCreateExecutor();

    assertThat(executor1).isSameAs(executor2);
  }

  @Test
  void testGetOrCreateExecutor_withCustomThreadFactory() {
    // Clear any existing executor first
    clearExecutor();

    ThreadFactory customFactory =
        r -> {
          Thread t = new Thread(r);
          t.setName("custom-thread");
          return t;
        };

    ExecutorService executor = OpenLineageClientUtils.getOrCreateExecutor(customFactory);

    assertThat(executor).isNotNull();
    assertThat(executor).isInstanceOf(ThreadPoolExecutor.class);

    ThreadPoolExecutor threadPool = (ThreadPoolExecutor) executor;
    assertThat(threadPool.getCorePoolSize())
        .isEqualTo(OpenLineageClientUtils.DEFAULT_THREAD_POOL_SIZE);
    assertThat(threadPool.getMaximumPoolSize())
        .isEqualTo(OpenLineageClientUtils.DEFAULT_THREAD_POOL_SIZE);
  }

  @Test
  void testGetOrCreateExecutor_threadSafety() throws InterruptedException {
    // Clear any existing executor first
    clearExecutor();

    int threadCount = 10;
    CountDownLatch startLatch = new CountDownLatch(1);
    CountDownLatch endLatch = new CountDownLatch(threadCount);
    @SuppressWarnings("unchecked")
    AtomicReference<ExecutorService>[] results = new AtomicReference[threadCount];

    // Initialize the array
    for (int i = 0; i < threadCount; i++) {
      results[i] = new AtomicReference<>();
    }

    // Create multiple threads that will call getOrCreateExecutor simultaneously
    for (int i = 0; i < threadCount; i++) {
      final int index = i;
      new Thread(
              () -> {
                try {
                  startLatch.await(); // Wait for all threads to be ready
                  ExecutorService executor = OpenLineageClientUtils.getOrCreateExecutor();
                  results[index].set(executor);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                } finally {
                  endLatch.countDown();
                }
              })
          .start();
    }

    startLatch.countDown(); // Start all threads simultaneously
    assertThat(endLatch.await(5, TimeUnit.SECONDS)).isTrue();

    // All threads should get the same executor instance
    ExecutorService firstResult = results[0].get();
    assertThat(firstResult).isNotNull();

    for (int i = 1; i < threadCount; i++) {
      assertThat(results[i].get()).isSameAs(firstResult);
    }
  }

  @Test
  void testGetExecutor_whenNotCreated() {
    // Clear any existing executor first
    clearExecutor();

    Optional<ExecutorService> executor = OpenLineageClientUtils.getExecutor();

    assertThat(executor).isEmpty();
  }

  @Test
  void testGetExecutor_afterCreation() {
    // Clear any existing executor first
    clearExecutor();

    ExecutorService created = OpenLineageClientUtils.getOrCreateExecutor();
    Optional<ExecutorService> retrieved = OpenLineageClientUtils.getExecutor();

    assertThat(retrieved).isPresent();
    assertThat(retrieved.get()).isSameAs(created);
  }

  @Test
  void testExecutorThreadFactory_createsNamedThreads() {
    OpenLineageClientUtils.ExecutorThreadFactory factory =
        new OpenLineageClientUtils.ExecutorThreadFactory("test-prefix");

    Thread thread1 = factory.newThread(() -> {});
    Thread thread2 = factory.newThread(() -> {});

    assertThat(thread1.getName()).startsWith("test-prefix-");
    assertThat(thread2.getName()).startsWith("test-prefix-");
    assertThat(thread1.getName()).isNotEqualTo(thread2.getName());

    // Verify thread properties
    assertThat(thread1.isDaemon()).isFalse();
    assertThat(thread1.getPriority()).isEqualTo(Thread.NORM_PRIORITY);
  }

  @Test
  void testNewObjectMapper_registersBlackbirdModuleByDefault() {
    try (MockedStatic<Environment> mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED")).thenReturn(null);

      ObjectMapper mapper = OpenLineageClientUtils.newObjectMapper();
      assertThat(mapper.getRegisteredModuleIds())
          .contains("com.fasterxml.jackson.module.blackbird.BlackbirdModule");
    }
  }

  @Test
  void testNewObjectMapper_skipsBlackbirdModuleWhenDisabledByEnvVar() throws Exception {
    try (MockedStatic<Environment> mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED")).thenReturn("true");

      ObjectMapper mapper = OpenLineageClientUtils.newObjectMapper();
      assertThat(mapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule")
          .contains("com.fasterxml.jackson.datatype.jdk8.Jdk8Module", "jackson-datatype-jsr310");
      assertThat(mapper.writeValueAsString(OBJECT)).isEqualTo(JSON);

      ObjectMapper yamlMapper = OpenLineageClientUtils.newObjectMapper(new YAMLFactory());
      assertThat(yamlMapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule");

      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED")).thenReturn("TRUE");
      assertThat(OpenLineageClientUtils.newObjectMapper().getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule");

      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED"))
          .thenReturn("false");
      assertThat(OpenLineageClientUtils.newObjectMapper().getRegisteredModuleIds())
          .contains("com.fasterxml.jackson.module.blackbird.BlackbirdModule");
    }
  }

  @Test
  void testOpenLineageClientUtils_worksWithoutBlackbirdOnClasspath() throws Exception {
    try (MockedStatic<Environment> mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED")).thenReturn(null);

      FilteringClassLoader classLoader =
          new FilteringClassLoader(
              OpenLineageClientUtils.class.getClassLoader(),
              new HashSet<>(
                  Arrays.asList("com.fasterxml.jackson.module.blackbird.BlackbirdModule")),
              true);

      Class<?> utilsClass = classLoader.loadClass("io.openlineage.client.OpenLineageClientUtils");
      Method newObjectMapperMethod = utilsClass.getMethod("newObjectMapper");
      ObjectMapper mapper = (ObjectMapper) newObjectMapperMethod.invoke(null);
      assertThat(mapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule")
          .contains("com.fasterxml.jackson.datatype.jdk8.Jdk8Module", "jackson-datatype-jsr310");

      Method toJsonMethod = utilsClass.getMethod("toJson", java.lang.Object.class);
      assertThat(toJsonMethod.invoke(null, OBJECT)).isEqualTo(JSON);

      OpenLineage ol =
          new OpenLineage(URI.create("https://openlineage.io/spec/2-0-2/OpenLineage.json"));
      OpenLineage.RunEvent runEvent =
          ol.newRunEventBuilder()
              .eventTime(ZonedDateTime.of(2026, 12, 5, 10, 0, 0, 0, ZoneOffset.UTC))
              .eventType(OpenLineage.RunEvent.EventType.START)
              .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
              .job(ol.newJobBuilder().namespace("ns").name("job").build())
              .build();
      String eventJson = (String) toJsonMethod.invoke(null, runEvent);
      Method fromEventJsonMethod = utilsClass.getMethod("runEventFromJson", String.class);
      OpenLineage.RunEvent roundTripped =
          (OpenLineage.RunEvent) fromEventJsonMethod.invoke(null, eventJson);
      assertThat(roundTripped.getEventTime()).isEqualTo(runEvent.getEventTime());
      assertThat(roundTripped.getJob().getName()).isEqualTo("job");

      String yamlString = "transport:\n  type: console\n";
      Method loadYamlMethod =
          utilsClass.getMethod("loadOpenLineageConfigYaml", InputStream.class, TypeReference.class);
      OpenLineageConfig config =
          (OpenLineageConfig)
              loadYamlMethod.invoke(
                  null,
                  new ByteArrayInputStream(yamlString.getBytes(StandardCharsets.UTF_8)),
                  new TypeReference<OpenLineageConfig>() {});
      assertThat(config.getTransportConfig()).isNotNull();
    }
  }

  @Test
  void testNewObjectMapper_fallsBackWhenBlackbirdSetupFails() throws Exception {
    try (MockedStatic<Environment> mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED")).thenReturn(null);

      FilteringClassLoader classLoader =
          new FilteringClassLoader(
              OpenLineageClientUtils.class.getClassLoader(),
              new HashSet<>(
                  Arrays.asList("com.fasterxml.jackson.module.blackbird.CrossLoaderAccess")),
              false);

      Class<?> utilsClass = classLoader.loadClass("io.openlineage.client.OpenLineageClientUtils");
      Method newObjectMapperMethod = utilsClass.getMethod("newObjectMapper");
      ObjectMapper mapper = (ObjectMapper) newObjectMapperMethod.invoke(null);
      assertThat(mapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule");
      assertThat(mapper.writeValueAsString(OBJECT)).isEqualTo(JSON);

      Method newObjectMapperWithFactoryMethod =
          utilsClass.getMethod("newObjectMapper", JsonFactory.class);

      JsonFactory jsonFactory = new JsonFactory();
      ObjectMapper jsonMapper =
          (ObjectMapper) newObjectMapperWithFactoryMethod.invoke(null, jsonFactory);
      assertThat(jsonFactory.getCodec()).isSameAs(jsonMapper);
      try (JsonParser parser = jsonFactory.createParser("\"2026-12-05\"")) {
        assertThat(parser.readValueAs(LocalDate.class)).isEqualTo(LocalDate.of(2026, 12, 5));
      }

      YAMLFactory yamlFactory = new YAMLFactory();
      ObjectMapper yamlMapper =
          (ObjectMapper) newObjectMapperWithFactoryMethod.invoke(null, yamlFactory);
      assertThat(yamlFactory.getCodec()).isSameAs(yamlMapper);
      try (JsonParser parser = yamlFactory.createParser("\"2026-12-05\"")) {
        assertThat(parser.readValueAs(LocalDate.class)).isEqualTo(LocalDate.of(2026, 12, 5));
      }

      ObjectMapper customCodec = new ObjectMapper();
      JsonFactory factoryWithCodec = new JsonFactory(customCodec);
      ObjectMapper customMapper =
          (ObjectMapper) newObjectMapperWithFactoryMethod.invoke(null, factoryWithCodec);
      assertThat(factoryWithCodec.getCodec()).isSameAs(customCodec);
      assertThat(customMapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule");
    }
  }

  @Test
  void testOpenLineageClientUtils_toleratesSecurityExceptionOnEnvLookup() throws Exception {
    try (MockedStatic<Environment> mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_BLACKBIRD_DISABLED"))
          .thenThrow(new SecurityException("Simulated denied env lookup"));

      ObjectMapper mapper = OpenLineageClientUtils.newObjectMapper();
      assertThat(mapper.getRegisteredModuleIds())
          .contains("com.fasterxml.jackson.module.blackbird.BlackbirdModule");
      assertThat(mapper.writeValueAsString(OBJECT)).isEqualTo(JSON);

      FilteringClassLoader classLoader =
          new FilteringClassLoader(
              OpenLineageClientUtils.class.getClassLoader(),
              new HashSet<>(
                  Arrays.asList("com.fasterxml.jackson.module.blackbird.BlackbirdModule")),
              true);
      Class<?> utilsClass =
          Class.forName("io.openlineage.client.OpenLineageClientUtils", true, classLoader);
      ObjectMapper fallbackMapper =
          (ObjectMapper) utilsClass.getMethod("newObjectMapper").invoke(null);
      assertThat(fallbackMapper.getRegisteredModuleIds())
          .doesNotContain("com.fasterxml.jackson.module.blackbird.BlackbirdModule")
          .contains("com.fasterxml.jackson.datatype.jdk8.Jdk8Module", "jackson-datatype-jsr310");
      assertThat(fallbackMapper.writeValueAsString(OBJECT)).isEqualTo(JSON);
    }
  }

  /**
   * ClassLoader that reloads OpenLineageClientUtils and Blackbird helpers locally while blocking
   * selected Blackbird classes so missing-dependency and broken-setup scenarios can be tested.
   */
  private static final class FilteringClassLoader extends ClassLoader {
    private final Set<String> blockedClasses;
    private final boolean blockAllBlackbird;

    FilteringClassLoader(
        ClassLoader parent, Set<String> blockedClasses, boolean blockAllBlackbird) {
      super(parent);
      this.blockedClasses = blockedClasses;
      this.blockAllBlackbird = blockAllBlackbird;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      synchronized (getClassLoadingLock(name)) {
        Class<?> loaded = findLoadedClass(name);
        if (loaded != null) {
          return loaded;
        }
        if (blockedClasses.contains(name)
            || (blockAllBlackbird && name.startsWith("com.fasterxml.jackson.module.blackbird."))) {
          throw new ClassNotFoundException("Blocked for test: " + name);
        }
        if (shouldLoadLocally(name)) {
          Class<?> defined = loadClassBytes(name);
          if (resolve) {
            resolveClass(defined);
          }
          return defined;
        }
        return super.loadClass(name, resolve);
      }
    }

    private boolean shouldLoadLocally(String name) {
      return "io.openlineage.client.OpenLineageClientUtils".equals(name)
          || name.startsWith("io.openlineage.client.OpenLineageClientUtils$")
          || "io.openlineage.client.BlackbirdModuleProvider".equals(name)
          || name.startsWith("io.openlineage.client.BlackbirdModuleProvider$")
          || "io.openlineage.client.utils.ReflectionUtils".equals(name)
          || (!blockAllBlackbird && name.startsWith("com.fasterxml.jackson.module.blackbird."));
    }

    private Class<?> loadClassBytes(String name) throws ClassNotFoundException {
      String resource = name.replace('.', '/') + ".class";
      try (InputStream is = getParent().getResourceAsStream(resource)) {
        if (is == null) {
          throw new ClassNotFoundException(name);
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int read = is.read(chunk);
        while (read != -1) {
          buffer.write(chunk, 0, read);
          read = is.read(chunk);
        }
        byte[] bytes = buffer.toByteArray();
        return defineClass(name, bytes, 0, bytes.length);
      } catch (IOException e) {
        throw new ClassNotFoundException("Failed to read class bytes for " + name, e);
      }
    }
  }

  /**
   * Helper method to clear the static executor for test isolation. Uses reflection to access the
   * private static field.
   */
  @SuppressWarnings({"unchecked", "PMD.AvoidAccessibilityAlteration"})
  private void clearExecutor() {
    try {
      java.lang.reflect.Field executorField =
          OpenLineageClientUtils.class.getDeclaredField("EXECUTOR");
      executorField.setAccessible(true);
      AtomicReference<ExecutorService> executorRef =
          (AtomicReference<ExecutorService>) executorField.get(null);
      ExecutorService existing = executorRef.getAndSet(null);
      if (existing != null) {
        existing.shutdown();
      }
    } catch (Exception e) {
      // Ignore reflection errors in tests
    }
  }
}
