/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.flink.visitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.flink.api.OpenLineageContext;
import io.openlineage.flink.utils.ClassUtils;
import io.openlineage.flink.visitor.wrapper.AvroUtils;
import io.openlineage.flink.visitor.wrapper.MultiTopicSerializationSchema;
import io.openlineage.flink.visitor.wrapper.SomeEvent;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.junit.jupiter.api.Test;

class KafkaWithoutAvroTest {

  @Test
  void keepsStringSinkAndSourceWithoutSchemaFacets() throws Exception {
    KafkaRecordSerializationSchema<String> serializer =
        KafkaRecordSerializationSchema.builder()
            .setTopic("orders_scored")
            .setValueSerializationSchema(new SimpleStringSchema())
            .build();
    KafkaSink<String> sink =
        KafkaSink.<String>builder()
            .setBootstrapServers("broker:9092")
            .setRecordSerializer(serializer)
            .build();
    KafkaSource<String> source =
        KafkaSource.<String>builder()
            .setBootstrapServers("broker:9092")
            .setTopics("orders")
            .setGroupId("test")
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

    try (URLClassLoader loader = withoutFlinkAvro()) {
      List<?> outputs = visitor(loader, KafkaSinkVisitor.class).apply(sink);
      assertEquals(1, outputs.size());
      OpenLineage.OutputDataset output = (OpenLineage.OutputDataset) outputs.get(0);
      assertEquals("orders_scored", output.getName());
      assertNull(output.getFacets().getSchema());

      List<?> inputs = visitor(loader, KafkaSourceVisitor.class).apply(source);
      assertEquals(1, inputs.size());
      OpenLineage.InputDataset input = (OpenLineage.InputDataset) inputs.get(0);
      assertEquals("orders", input.getName());
      assertNull(input.getFacets().getSchema());
    }
  }

  @Test
  void keepsMultiTopicSinkWithoutAvroSerializer() throws Exception {
    KafkaSink<SomeEvent> sink =
        KafkaSink.<SomeEvent>builder()
            .setBootstrapServers("broker:9092")
            .setRecordSerializer(new MultiTopicSerializationSchema("one", "two"))
            .build();

    try (URLClassLoader loader = withoutFlinkAvro()) {
      List<?> outputs = visitor(loader, KafkaSinkVisitor.class).apply(sink);
      assertEquals(2, outputs.size());
      for (Object output : outputs) {
        assertNull(((OpenLineage.OutputDataset) output).getFacets().getSchema());
      }
    }
  }

  @Test
  void skipsAvroLookupForPlainSerializationSchema() throws Exception {
    try (URLClassLoader loader = withoutFlinkAvro()) {
      Object schema =
          loader
              .loadClass(AvroUtils.class.getName())
              .getMethod("getAvroSchema", Optional.class)
              .invoke(null, Optional.of(new SimpleStringSchema()));
      assertEquals(Optional.empty(), schema);
    }
  }

  @Test
  void keepsLegacyConsumerWithoutSchemaFacet() throws Exception {
    Properties props = new Properties();
    props.setProperty("bootstrap.servers", "broker:9092");
    props.setProperty("group.id", "test");
    FlinkKafkaConsumer<String> consumer =
        new FlinkKafkaConsumer<>("orders", new SimpleStringSchema(), props);

    try (URLClassLoader loader = withoutFlinkAvro()) {
      List<?> inputs = visitor(loader, FlinkKafkaConsumerVisitor.class).apply(consumer);
      assertEquals(1, inputs.size());
      OpenLineage.InputDataset input = (OpenLineage.InputDataset) inputs.get(0);
      assertEquals("orders", input.getName());
      assertNull(input.getFacets().getSchema());
    }
  }

  private Visitor<?> visitor(ClassLoader loader, Class<?> type)
      throws ReflectiveOperationException {
    OpenLineageContext context = mock(OpenLineageContext.class);
    when(context.getOpenLineage()).thenReturn(new OpenLineage(URI.create("urn:test")));
    return loader
        .loadClass(type.getName())
        .asSubclass(Visitor.class)
        .getConstructor(OpenLineageContext.class)
        .newInstance(context);
  }

  private URLClassLoader withoutFlinkAvro() {
    // Reload the visitors and their guards, sharing the connector and core Avro with the test.
    ClassLoader parent =
        new ClassLoader(getClass().getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.apache.flink.formats.avro.")
                || name.startsWith("io.openlineage.flink.visitor.wrapper.")
                || name.equals(KafkaSinkVisitor.class.getName())
                || name.equals(KafkaSourceVisitor.class.getName())
                || name.equals(FlinkKafkaConsumerVisitor.class.getName())
                || name.equals(ClassUtils.class.getName())) {
              throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
          }
        };
    URL classes = KafkaSourceVisitor.class.getProtectionDomain().getCodeSource().getLocation();
    return new URLClassLoader(new URL[] {classes}, parent);
  }
}
