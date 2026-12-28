/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.spark.agent.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark.extension.AnotherTestExtensionProvider;
import io.openlineage.spark.extension.OpenLineageExtensionProvider;
import io.openlineage.spark.extension.TestOpenLineageExtensionProvider;
import io.openlineage.spark.shade.client.utils.DatasetIdentifier;
import io.openlineage.spark.shade.extension.v1.InputDatasetWithDelegate;
import io.openlineage.spark.shade.extension.v1.InputDatasetWithIdentifier;
import io.openlineage.spark.shade.extension.v1.InputLineageNode;
import io.openlineage.spark.shade.extension.v1.LineageRelation;
import io.openlineage.spark.shade.extension.v1.LineageRelationProvider;
import io.openlineage.spark.shade.extension.v1.OutputDatasetWithDelegate;
import io.openlineage.spark.shade.extension.v1.OutputDatasetWithIdentifier;
import io.openlineage.spark.shade.extension.v1.OutputLineageNode;
import io.openlineage.spark.shade.extension.v1.lifecycle.plan.SparkOpenLineageExtensionVisitor;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SQLContext;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@SuppressWarnings("PMD")
class SparkOpenLineageExtensionVisitorWrapperTest {
  static SparkOpenLineageConfig sparkOpenLineageConfig = mock(SparkOpenLineageConfig.class);
  static SparkListenerEvent event = mock(SparkListenerEvent.class);
  static Map<String, String> options = Collections.singletonMap("path", "some-path");
  static SQLContext sqlContext = mock(SQLContext.class);
  static final String SERVICES_FILE =
      "META-INF/services/" + OpenLineageExtensionProvider.class.getName();

  SparkOpenLineageExtensionVisitorWrapper wrapper =
      new SparkOpenLineageExtensionVisitorWrapper(sparkOpenLineageConfig);

  @BeforeAll
  static void before() {
    when(sparkOpenLineageConfig.getTestExtensionProvider())
        .thenReturn("io.openlineage.spark.extension.TestOpenLineageExtensionProvider");
  }

  @Test
  void testLineageRelationNode() {
    // given
    LineageRelation lineageRelation =
        (sparkListenerEventName, openLineage) ->
            new DatasetIdentifier("name", "namespace")
                .withSymlink(
                    new DatasetIdentifier.Symlink(
                        "name1", "namespace1", DatasetIdentifier.SymlinkType.TABLE));
    // when
    assertThat(wrapper.isDefinedAt(lineageRelation)).isTrue();
    io.openlineage.client.utils.DatasetIdentifier result =
        wrapper.getLineageDatasetIdentifier(lineageRelation, event.getClass().getName());

    // then
    assertThat(result).extracting("name").isEqualTo("name");
    assertThat(result).extracting("namespace").isEqualTo("namespace");
    assertThat(result)
        .extracting("symlinks")
        .isEqualTo(
            Collections.singletonList(
                new io.openlineage.client.utils.DatasetIdentifier.Symlink(
                    "name1",
                    "namespace1",
                    io.openlineage.client.utils.DatasetIdentifier.SymlinkType.TABLE)));
  }

  @Test
  void testLineageRelationProviderNode() {
    // given
    LineageRelationProvider lineageRelationProvider =
        (sparkListenerEventName, openLineage, sqlContext, parameters) ->
            new DatasetIdentifier("name", "namespace")
                .withSymlink(
                    new DatasetIdentifier.Symlink(
                        "name1", "namespace1", DatasetIdentifier.SymlinkType.TABLE));

    // when
    assertThat(wrapper.isDefinedAt(lineageRelationProvider)).isTrue();
    io.openlineage.client.utils.DatasetIdentifier result =
        wrapper.getLineageDatasetIdentifier(
            lineageRelationProvider, event.getClass().getName(), sqlContext, options);

    // then
    assertThat(result).extracting("name").isEqualTo("name");
    assertThat(result).extracting("namespace").isEqualTo("namespace");
    assertThat(result)
        .extracting("symlinks")
        .isEqualTo(
            Collections.singletonList(
                new io.openlineage.client.utils.DatasetIdentifier.Symlink(
                    "name1",
                    "namespace1",
                    io.openlineage.client.utils.DatasetIdentifier.SymlinkType.TABLE)));
  }

  @Test
  void testInputDatasetWithIdentifierNode() {
    // given
    InputLineageNode inputLineageNode =
        (sparkListenerEventName, ol) ->
            Collections.singletonList(
                new InputDatasetWithIdentifier(
                    new DatasetIdentifier("a", "b"),
                    ol.newDatasetFacetsBuilder()
                        .schema(
                            ol.newSchemaDatasetFacetBuilder()
                                .fields(
                                    Arrays.asList(
                                        ol.newSchemaDatasetFacetFieldsBuilder()
                                            .name("user_id")
                                            .type("int64")
                                            .build()))
                                .build()),
                    ol.newInputDatasetInputFacetsBuilder()
                        .dataQualityMetrics(
                            ol.newDataQualityMetricsInputDatasetFacetBuilder()
                                .rowCount(10L)
                                .bytes(20L)
                                .fileCount(5L)
                                .columnMetrics(
                                    ol.newDataQualityMetricsInputDatasetFacetColumnMetricsBuilder()
                                        .put(
                                            "mycol",
                                            ol.newDataQualityMetricsInputDatasetFacetColumnMetricsAdditionalBuilder()
                                                .count(10D)
                                                .distinctCount(10L)
                                                .max(30D)
                                                .min(5D)
                                                .nullCount(1L)
                                                .sum(3000D)
                                                .quantiles(
                                                    ol.newDataQualityMetricsInputDatasetFacetColumnMetricsAdditionalQuantilesBuilder()
                                                        .put("25", 52D)
                                                        .build())
                                                .build())
                                        .build())
                                .build())));

    // when
    assertThat(wrapper.isDefinedAt(inputLineageNode)).isTrue();
    Pair<List<InputDataset>, List<Object>> inputs =
        wrapper.getInputs(inputLineageNode, event.getClass().getName());

    // then
    assertThat(inputs).isNotNull();
    InputDataset inputDataset = inputs.getLeft().get(0);
    assertThat(inputDataset.getName()).isEqualTo("a");
    assertThat(inputDataset.getNamespace()).isEqualTo("b");
    OpenLineage.SchemaDatasetFacetFields schemaDatasetFacetFields =
        inputDataset.getFacets().getSchema().getFields().get(0);
    assertThat(schemaDatasetFacetFields.getName()).isEqualTo("user_id");
    assertThat(schemaDatasetFacetFields.getType()).isEqualTo("int64");
    OpenLineage.DataQualityMetricsInputDatasetFacet dq =
        inputDataset.getInputFacets().getDataQualityMetrics();
    assertThat(dq.getRowCount()).isEqualTo(10);
    assertThat(dq.getBytes()).isEqualTo(20);
    assertThat(dq.getFileCount()).isEqualTo(5);
    OpenLineage.DataQualityMetricsInputDatasetFacetColumnMetricsAdditional colMetrics =
        dq.getColumnMetrics().getAdditionalProperties().get("mycol");
    assertThat(colMetrics.getCount()).isEqualTo(10);
    assertThat(colMetrics.getDistinctCount()).isEqualTo(10);
    assertThat(colMetrics.getMax()).isEqualTo(30);
    assertThat(colMetrics.getMin()).isEqualTo(5);
    assertThat(colMetrics.getNullCount()).isEqualTo(1);
    assertThat(colMetrics.getSum()).isEqualTo(3000);
    assertThat(colMetrics.getQuantiles().getAdditionalProperties().get("25")).isEqualTo(52);
  }

  @Test
  void testInputDatasetWithDelegate() {
    // given
    LogicalPlan delegate = mock(LogicalPlan.class);
    InputLineageNode inputLineageNode =
        (sparkListenerEventName, ol) ->
            Collections.singletonList(
                new InputDatasetWithDelegate(
                    delegate,
                    ol.newDatasetFacetsBuilder(),
                    ol.newInputDatasetInputFacetsBuilder()));

    // when
    assertThat(wrapper.isDefinedAt(inputLineageNode)).isTrue();
    Pair<List<InputDataset>, List<Object>> inputs =
        wrapper.getInputs(inputLineageNode, event.getClass().getName());

    // then
    assertThat(inputs.getRight()).isNotEmpty().isEqualTo(Collections.singletonList(delegate));
  }

  @Test
  void testOutputDatasetWithIdentifier() {
    // given
    OutputLineageNode outputLineageNode =
        (sparkListenerEventName, ol) ->
            Collections.singletonList(
                new OutputDatasetWithIdentifier(
                    new DatasetIdentifier("a", "b"),
                    ol.newDatasetFacetsBuilder(),
                    ol.newOutputDatasetOutputFacetsBuilder()));

    // when
    Pair<List<OpenLineage.OutputDataset>, List<Object>> outputs =
        wrapper.getOutputs(outputLineageNode, event.getClass().getName());

    // then
    assertThat(outputs.getLeft()).isNotEmpty();
    OpenLineage.OutputDataset outputDataset = outputs.getLeft().get(0);
    assertThat(outputDataset.getName()).isEqualTo("a");
    assertThat(outputDataset.getNamespace()).isEqualTo("b");
  }

  @Test
  void testOutputDatasetWithDelegate() {
    // given
    LogicalPlan delegate = mock(LogicalPlan.class);
    OutputLineageNode outputLineageNode =
        (sparkListenerEventName, openLineage) ->
            Collections.singletonList(
                new OutputDatasetWithDelegate(
                    delegate,
                    openLineage.newDatasetFacetsBuilder(),
                    openLineage.newOutputDatasetOutputFacetsBuilder()));
    // when
    assertThat(wrapper.isDefinedAt(outputLineageNode)).isTrue();
    Pair<List<InputDataset>, List<Object>> inputs =
        wrapper.getInputs(outputLineageNode, event.getClass().getName());

    // then
    assertThat(inputs.getRight()).isNotEmpty().isEqualTo(Collections.singletonList(delegate));
  }

  @Test
  void testLoadProvidersPrefersOwnClassloaderOverIsolatedCopy() throws Exception {
    // a loader with its own copy of the extension interface, like Hive's isolated client loader
    URL[] urls = {
      location(OpenLineageExtensionProvider.class),
      location(TestOpenLineageExtensionProvider.class),
      getClass().getClassLoader().getResource(SERVICES_FILE).toURI().resolve("../..").toURL()
    };
    try (URLClassLoader isolated = new URLClassLoader(urls, null)) {
      assertThat(isolated.loadClass(OpenLineageExtensionProvider.class.getName()))
          .isNotSameAs(OpenLineageExtensionProvider.class);

      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(
              Collections.singletonList(isolated));

      assertThat(providers)
          .extracting(Object::getClass)
          .contains(TestOpenLineageExtensionProvider.class);
    }
  }

  @Test
  void testLoadProvidersSkipsClassloaderWithOwnCopyOfInterface(@TempDir Path dir) throws Exception {
    String providerName = "com.example.connector.ConnectorExtensionProvider";
    compileProvider(dir, providerName, "com.example.connector");
    Path services = dir.resolve(SERVICES_FILE);
    Files.createDirectories(services.getParent());
    Files.write(services, Collections.singletonList(providerName));
    URL connectorJar = dir.toUri().toURL();

    // like Hive's isolated client loader, which gets its own copy of the extension interface and
    // of the connector passed with --jars, and comes before the classloader of --jars
    try (URLClassLoader isolated =
            new URLClassLoader(
                new URL[] {location(OpenLineageExtensionProvider.class), connectorJar}, null);
        URLClassLoader jarsLoader =
            new URLClassLoader(new URL[] {connectorJar}, getClass().getClassLoader())) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(
              Arrays.asList(isolated, jarsLoader));

      assertThat(providers)
          .anySatisfy(
              p -> {
                assertThat(p.getClass().getName()).isEqualTo(providerName);
                assertThat(p.getClass().getClassLoader()).isSameAs(jarsLoader);
              });
    }
  }

  @Test
  void testLoadProvidersSkipsProviderWhichFailsToLoad(@TempDir Path dir) throws Exception {
    Path services = dir.resolve(SERVICES_FILE);
    Files.createDirectories(services.getParent());
    // the valid provider comes after the missing one, so the lookup has to continue past it
    Files.write(
        services,
        Arrays.asList(
            "com.example.MissingExtensionProvider", AnotherTestExtensionProvider.class.getName()));

    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, getClass().getClassLoader())) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(Collections.singletonList(loader));

      assertThat(providers)
          .extracting(Object::getClass)
          .contains(TestOpenLineageExtensionProvider.class, AnotherTestExtensionProvider.class);
    }
  }

  @Test
  void testLoadProvidersContinuesAfterMalformedServicesFile(@TempDir Path dir) throws Exception {
    Path malformed = dir.resolve("malformed").resolve(SERVICES_FILE);
    Files.createDirectories(malformed.getParent());
    Files.write(malformed, Collections.singletonList("not a class name"));
    Path valid = dir.resolve("valid").resolve(SERVICES_FILE);
    Files.createDirectories(valid.getParent());
    Files.write(valid, Collections.singletonList(AnotherTestExtensionProvider.class.getName()));

    try (URLClassLoader malformedLoader =
            new URLClassLoader(
                new URL[] {dir.resolve("malformed").toUri().toURL()}, getClass().getClassLoader());
        URLClassLoader validLoader =
            new URLClassLoader(
                new URL[] {dir.resolve("valid").toUri().toURL()}, getClass().getClassLoader())) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(
              Arrays.asList(malformedLoader, validLoader));

      assertThat(providers)
          .extracting(Object::getClass)
          .contains(AnotherTestExtensionProvider.class);
    }
  }

  @Test
  void testLoadProvidersSkipsProviderFailingWithLinkageError(@TempDir Path dir) throws Exception {
    Path services = dir.resolve(SERVICES_FILE);
    Files.createDirectories(services.getParent());
    Files.write(
        services,
        Arrays.asList(
            "com.example.IncompatibleExtensionProvider",
            AnotherTestExtensionProvider.class.getName()));

    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, getClass().getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if ("com.example.IncompatibleExtensionProvider".equals(name)) {
              // like a connector compiled for a newer JDK
              throw new UnsupportedClassVersionError(name);
            }
            return super.loadClass(name, resolve);
          }
        }) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(Collections.singletonList(loader));

      assertThat(providers)
          .extracting(Object::getClass)
          .contains(AnotherTestExtensionProvider.class);
    }
  }

  @Test
  void testLoadProvidersContinuesPastTenIncompatibleProviders(@TempDir Path dir) throws Exception {
    List<String> entries = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      entries.add("com.example.IncompatibleExtensionProvider" + i);
    }
    entries.add(AnotherTestExtensionProvider.class.getName());
    Path services = dir.resolve(SERVICES_FILE);
    Files.createDirectories(services.getParent());
    Files.write(services, entries);

    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, getClass().getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("com.example.IncompatibleExtensionProvider")) {
              throw new UnsupportedClassVersionError(name);
            }
            return super.loadClass(name, resolve);
          }
        }) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(Collections.singletonList(loader));

      assertThat(providers)
          .extracting(Object::getClass)
          .contains(AnotherTestExtensionProvider.class);
    }
  }

  @Test
  void testLoadProvidersSkipsClassloaderWhichFailsToListServicesFiles() throws Exception {
    // the failure repeats on every lookup, which could make the lookup loop forever. The
    // classloader stops failing after many lookups, so such a loop ends and fails the test.
    AtomicInteger lookups = new AtomicInteger();
    try (URLClassLoader failing =
        new URLClassLoader(new URL[0], getClass().getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (SERVICES_FILE.equals(name) && lookups.incrementAndGet() <= 1000) {
              throw new IOException("cannot list " + name);
            }
            return super.getResources(name);
          }
        }) {
      List<OpenLineageExtensionProvider> providers =
          SparkOpenLineageExtensionVisitorWrapper.loadProviders(Collections.singletonList(failing));

      assertThat(lookups).hasValueLessThan(10);
      assertThat(providers)
          .extracting(Object::getClass)
          .contains(TestOpenLineageExtensionProvider.class);
    }
  }

  @Test
  void testLoadVisitorUsesProviderClassloader(@TempDir Path dir) throws Exception {
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assumeTrue(compiler != null, "requires a JDK");
    // a connector jar which only a child classloader can see
    Path provider =
        writeSource(
            dir,
            "com/example/isolated/IsolatedExtensionProvider.java",
            "package com.example.isolated;\n"
                + "public class IsolatedExtensionProvider implements "
                + OpenLineageExtensionProvider.class.getName()
                + " {\n"
                + "  public String shadedPackage() { return \"com.example.isolated\"; }\n"
                + "}\n");
    Path visitor =
        writeSource(
            dir,
            "com/example/isolated/extension/v1/lifecycle/plan/SparkOpenLineageExtensionVisitor.java",
            "package com.example.isolated.extension.v1.lifecycle.plan;\n"
                + "public class SparkOpenLineageExtensionVisitor {}\n");
    int result =
        compiler.run(
            null,
            null,
            null,
            "-classpath",
            Paths.get(location(OpenLineageExtensionProvider.class).toURI()).toString(),
            "-d",
            dir.toString(),
            provider.toString(),
            visitor.toString());
    assertThat(result).isZero();

    try (URLClassLoader connectorLoader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, getClass().getClassLoader())) {
      OpenLineageExtensionProvider isolatedProvider =
          (OpenLineageExtensionProvider)
              connectorLoader
                  .loadClass("com.example.isolated.IsolatedExtensionProvider")
                  .newInstance();
      assertThatThrownBy(() -> Class.forName(isolatedProvider.getVisitorClassName()))
          .isInstanceOf(ClassNotFoundException.class);

      assertThat(SparkOpenLineageExtensionVisitorWrapper.loadVisitor(isolatedProvider))
          .hasValueSatisfying(
              v -> assertThat(v.getClass().getClassLoader()).isSameAs(connectorLoader));
    }
  }

  @Test
  void testLoadVisitorFallsBackToOwnClassloader(@TempDir Path dir) throws Exception {
    // an unshaded connector, whose visitor comes from spark-extension-interfaces
    compileProvider(
        dir, "com.example.unshaded.UnshadedExtensionProvider", "io.openlineage.spark.shade");

    // the connector is in a parent classloader, which cannot see spark-extension-interfaces added
    // to the classloader of the agent
    ClassLoader entrypointOnly =
        new ClassLoader(null) {
          @Override
          protected Class<?> findClass(String name) throws ClassNotFoundException {
            if (OpenLineageExtensionProvider.class.getName().equals(name)) {
              return OpenLineageExtensionProvider.class;
            }
            return super.findClass(name);
          }
        };
    try (URLClassLoader connectorLoader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, entrypointOnly)) {
      OpenLineageExtensionProvider unshadedProvider =
          (OpenLineageExtensionProvider)
              connectorLoader
                  .loadClass("com.example.unshaded.UnshadedExtensionProvider")
                  .newInstance();
      assertThatThrownBy(
              () -> Class.forName(unshadedProvider.getVisitorClassName(), false, connectorLoader))
          .isInstanceOf(ClassNotFoundException.class);

      assertThat(SparkOpenLineageExtensionVisitorWrapper.loadVisitor(unshadedProvider))
          .hasValueSatisfying(
              v -> assertThat(v).isInstanceOf(SparkOpenLineageExtensionVisitor.class));
    }
  }

  @Test
  void testLoadVisitorFallsBackToOwnClassloaderWhenVisitorFailsToLink(@TempDir Path dir)
      throws Exception {
    compileProvider(
        dir, "com.example.unshaded.UnshadedExtensionProvider", "io.openlineage.spark.shade");
    String visitorClassName = SparkOpenLineageExtensionVisitor.class.getName();

    // the connector's classloader finds the visitor, but cannot link it
    try (URLClassLoader connectorLoader =
        new URLClassLoader(new URL[] {dir.toUri().toURL()}, getClass().getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (visitorClassName.equals(name)) {
              throw new NoClassDefFoundError("com/example/unshaded/Missing");
            }
            return super.loadClass(name, resolve);
          }
        }) {
      OpenLineageExtensionProvider unshadedProvider =
          (OpenLineageExtensionProvider)
              connectorLoader
                  .loadClass("com.example.unshaded.UnshadedExtensionProvider")
                  .newInstance();

      assertThat(SparkOpenLineageExtensionVisitorWrapper.loadVisitor(unshadedProvider))
          .hasValueSatisfying(
              v -> assertThat(v).isInstanceOf(SparkOpenLineageExtensionVisitor.class));
    }
  }

  @Test
  void testLoadVisitorSkipsProviderWithMissingVisitor() {
    assertThat(SparkOpenLineageExtensionVisitorWrapper.loadVisitor(new MissingVisitorProvider()))
        .isEmpty();
  }

  public static class MissingVisitorProvider implements OpenLineageExtensionProvider {
    @Override
    public String shadedPackage() {
      return "com.example.missing";
    }
  }

  private static void compileProvider(Path dir, String className, String shadedPackage)
      throws Exception {
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assumeTrue(compiler != null, "requires a JDK");
    int lastDot = className.lastIndexOf('.');
    Path provider =
        writeSource(
            dir,
            className.replace('.', '/') + ".java",
            "package "
                + className.substring(0, lastDot)
                + ";\n"
                + "public class "
                + className.substring(lastDot + 1)
                + " implements "
                + OpenLineageExtensionProvider.class.getName()
                + " {\n"
                + "  public String shadedPackage() { return \""
                + shadedPackage
                + "\"; }\n"
                + "}\n");
    int result =
        compiler.run(
            null,
            null,
            null,
            "-classpath",
            Paths.get(location(OpenLineageExtensionProvider.class).toURI()).toString(),
            "-d",
            dir.toString(),
            provider.toString());
    assertThat(result).isZero();
  }

  private static Path writeSource(Path dir, String path, String source) throws Exception {
    Path file = dir.resolve(path);
    Files.createDirectories(file.getParent());
    Files.write(file, Collections.singletonList(source));
    return file;
  }

  private static URL location(Class<?> clazz) {
    return clazz.getProtectionDomain().getCodeSource().getLocation();
  }
}
