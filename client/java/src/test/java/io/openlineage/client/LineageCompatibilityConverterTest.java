/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacet;
import io.openlineage.client.OpenLineage.DatasetFacet;
import io.openlineage.client.OpenLineage.JobEvent;
import io.openlineage.client.OpenLineage.JobFacet;
import io.openlineage.client.OpenLineage.LineageDatasetEntry;
import io.openlineage.client.OpenLineage.LineageDatasetInput;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.OpenLineage.RunFacet;
import java.net.URI;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class LineageCompatibilityConverterTest {
  private static final ObjectMapper MAPPER = OpenLineageClientUtils.newObjectMapper();
  private static final URI PRODUCER = URI.create("https://producer.example");
  private static final URI CUSTOM_RUN_SCHEMA =
      URI.create("https://example.com/spec/custom-run-facet.json");
  private static final URI CUSTOM_JOB_SCHEMA =
      URI.create("https://example.com/spec/custom-job-facet.json");
  private static final URI CUSTOM_DATASET_SCHEMA =
      URI.create("https://example.com/spec/custom-dataset-facet.json");

  @Test
  @SneakyThrows
  void legacyModeCreatesLegacyDatasetsAndRepresentableColumnLineage() {
    RunEvent original =
        runEvent(
            "{\"lineage\":{"
                + "\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":["
                + "{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"inputs\":["
                + datasetInput("in", "raw", null)
                + ","
                + datasetInput("in", "raw", "filter_id")
                + ","
                + "{\"namespace\":\"jobs\",\"name\":\"source\",\"type\":\"JOB\"}],"
                + "\"fields\":{\"id\":{\"inputs\":["
                + transformedDatasetInput("in", "raw", "source_id")
                + ","
                + "{\"namespace\":\"jobs\",\"name\":\"source\",\"type\":\"JOB\"}]}}},"
                + "{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"inputs\":["
                + datasetInput("in", "secondary", null)
                + "]},"
                + "{\"type\":\"JOB\","
                + "\"inputs\":["
                + datasetInput("in", "own-job-source", null)
                + "]},"
                + "{\"namespace\":\"jobs\",\"name\":\"other\",\"type\":\"JOB\","
                + "\"inputs\":["
                + datasetInput("in", "other-job-source", null)
                + "]}]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");
    JsonNode originalJson = MAPPER.valueToTree(original);

    RunEvent converted =
        LineageCompatibilityConverter.convert(original, LineageCompatibility.LEGACY);
    JsonNode convertedJson = MAPPER.valueToTree(converted);

    assertThat(convertedJson.get("inputs"))
        .isEqualTo(
            MAPPER.readTree(
                "[{\"namespace\":\"in\",\"name\":\"raw\"},"
                    + "{\"namespace\":\"in\",\"name\":\"secondary\"},"
                    + "{\"namespace\":\"in\",\"name\":\"own-job-source\"}]"));
    assertThat(convertedJson.get("outputs")).hasSize(1);

    JsonNode columnLineage = convertedJson.at("/outputs/0/facets/columnLineage");
    assertThat(columnLineage.get("_producer").asText())
        .isEqualTo("https://lineage-producer.example");
    assertThat(columnLineage.get("_schemaURL").asText()).contains("ColumnLineageDatasetFacet");
    assertThat(columnLineage.get("dataset"))
        .isEqualTo(
            MAPPER.readTree("[{\"namespace\":\"in\",\"name\":\"raw\",\"field\":\"filter_id\"}]"));
    assertThat(columnLineage.at("/fields/id/inputFields/0/field").asText()).isEqualTo("source_id");
    assertThat(columnLineage.at("/fields/id/inputFields/0/transformations/0/subtype").asText())
        .isEqualTo("IDENTITY");
    assertThat(originalJson).isEqualTo(MAPPER.valueToTree(original));

    RunEvent convertedAgain =
        LineageCompatibilityConverter.convert(converted, LineageCompatibility.LEGACY);
    assertThat(convertedAgain).isSameAs(converted);
  }

  @Test
  @SneakyThrows
  void legacyModeMergesWithoutOverwritingProducerProvidedColumnLineage() {
    String modernInput = datasetInput("in", "raw", "source_id");
    String existingInput = "{\"namespace\":\"in\",\"name\":\"existing\",\"field\":\"existing_id\"}";
    RunEvent event =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\","
                + "\"type\":\"DATASET\",\"inputs\":[],\"fields\":{\"id\":{\"inputs\":["
                + modernInput
                + "]}}}]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"_producer\":\"https://existing-producer.example\","
                + "\"fields\":{\"id\":{\"inputFields\":["
                + existingInput
                + "]}}}}}]");

    JsonNode converted =
        MAPPER.valueToTree(
            LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY));
    JsonNode columnLineage = converted.at("/outputs/0/facets/columnLineage");

    assertThat(columnLineage.get("_producer").asText())
        .isEqualTo("https://existing-producer.example");
    assertThat(columnLineage.at("/fields/id/inputFields"))
        .isEqualTo(MAPPER.readTree("[" + existingInput + "," + legacyInput(modernInput) + "]"));
  }

  @Test
  @SneakyThrows
  void legacyModePreservesExplicitEmptyFieldInputsAndSkipsJobOnlyFields() {
    RunEvent event =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"fields\":{"
                + "\"constant_col\":{\"inputs\":[]},"
                + "\"job_only_col\":{\"inputs\":[{\"type\":\"JOB\"}]}"
                + "}}]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");

    JsonNode columnLineage =
        MAPPER
            .valueToTree(LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY))
            .at("/outputs/0/facets/columnLineage");

    assertThat(columnLineage.at("/fields/constant_col/inputFields"))
        .isEqualTo(MAPPER.createArrayNode());
    assertThat(columnLineage.get("fields").has("job_only_col")).isFalse();
  }

  @Test
  @SneakyThrows
  void legacyModeKeepsOnlyFieldLevelEdgesForSubfieldLineage() {
    String city =
        withPath(datasetInput("in", "raw", "address"), "{\"type\":\"FIELD\",\"name\":\"city\"}");
    String zip =
        withPath(datasetInput("in", "raw", "address"), "{\"type\":\"FIELD\",\"name\":\"zip\"}");
    RunEvent event =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"fields\":{\"location\":{\"inputs\":["
                + city
                + ","
                + zip
                + "],\"subfields\":[{\"path\":[{\"type\":\"FIELD\",\"name\":\"city\"}],\"inputs\":["
                + city
                + "]}]}}}]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");

    JsonNode converted =
        MAPPER.valueToTree(
            LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY));

    assertThat(converted.at("/outputs/0/facets/columnLineage/fields/location/inputFields"))
        .isEqualTo(MAPPER.readTree("[" + legacyInputField("in", "raw", "address") + "]"));
    assertThat(converted.at("/job/facets/lineage/entries/0/fields/location/subfields")).hasSize(1);
  }

  @Test
  @SneakyThrows
  void legacyModeReturnsSameEventWhenAlreadyInSyncWithColumnLineage() {
    RunEvent dualEmitted =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"inputs\":["
                + datasetInput("in", "raw", "filter_id")
                + "],\"fields\":{\"id\":{\"inputs\":["
                + datasetInput("in", "raw", "source_id")
                + "]}}}]}}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"_producer\":\"https://existing.example\","
                + "\"dataset\":["
                + legacyInputField("in", "raw", "filter_id")
                + "],\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "raw", "source_id")
                + "]}}}}}]");

    assertThat(LineageCompatibilityConverter.convert(dualEmitted, LineageCompatibility.LEGACY))
        .isSameAs(dualEmitted);
    assertThat(LineageCompatibilityConverter.convert(dualEmitted, LineageCompatibility.BOTH))
        .isSameAs(dualEmitted);
  }

  @Test
  @SneakyThrows
  void modernModeCreatesAndMergesEntriesFromLegacyLineage() {
    RunEvent original =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"},"
                + "{\"namespace\":\"in\",\"name\":\"lookup\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + transformedLegacyInput("in", "raw", "source_id")
                + "]}},\"dataset\":["
                + transformedLegacyInput("in", "raw", "filter_id")
                + "]}}},"
                + "{\"namespace\":\"out\",\"name\":\"report\"},"
                + "{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "lookup", "lookup_id")
                + "]}}}}}]");
    JsonNode originalJson = MAPPER.valueToTree(original);

    RunEvent converted =
        LineageCompatibilityConverter.convert(original, LineageCompatibility.MODERN);
    JsonNode convertedJson = MAPPER.valueToTree(converted);
    JsonNode lineage = convertedJson.at("/job/facets/lineage");

    assertThat(lineage.get("_producer").asText()).isEqualTo("https://producer.example");
    assertThat(lineage.get("entries")).hasSize(2);
    assertThat(lineage.at("/entries/0/name").asText()).isEqualTo("orders");
    assertThat(lineage.at("/entries/1/name").asText()).isEqualTo("report");
    assertThat(lineage.at("/entries/0/inputs")).hasSize(1);
    assertThat(lineage.at("/entries/0/inputs/0/field").asText()).isEqualTo("filter_id");
    assertThat(lineage.at("/entries/0/fields/id/inputs")).hasSize(2);
    assertThat(lineage.at("/entries/0/fields/id/inputs/0/field").asText()).isEqualTo("source_id");
    assertThat(lineage.at("/entries/0/fields/id/inputs/1/field").asText()).isEqualTo("lookup_id");
    assertThat(lineage.at("/entries/0/fields/id/inputs/0/transformations/0/type").asText())
        .isEqualTo("DIRECT");
    assertThat(lineage.at("/entries/1/inputs")).hasSize(2);
    assertThat(originalJson).isEqualTo(MAPPER.valueToTree(original));

    RunEvent convertedAgain =
        LineageCompatibilityConverter.convert(converted, LineageCompatibility.BOTH);
    assertThat(convertedAgain).isSameAs(converted);
  }

  @Test
  @SneakyThrows
  void modernModeOmitsInputsOnColumnLineageOnlyOutputsAndKeepsEmptyInputsForGenerators() {
    RunEvent cllEvent =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"a\"},{\"namespace\":\"in\",\"name\":\"b\"}]",
            "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "a", "id")
                + "]}}}}},"
                + "{\"namespace\":\"out\",\"name\":\"d\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "b", "id")
                + "]}}}}},"
                + "{\"namespace\":\"out\",\"name\":\"c\"}]");

    JsonNode cllLineage =
        MAPPER
            .valueToTree(
                LineageCompatibilityConverter.convert(cllEvent, LineageCompatibility.MODERN))
            .at("/job/facets/lineage");

    assertThat(cllLineage.at("/entries/0").has("inputs")).isFalse();
    assertThat(cllLineage.at("/entries/0/fields/id/inputs/0/name").asText()).isEqualTo("a");
    assertThat(cllLineage.at("/entries/1").has("inputs")).isFalse();
    assertThat(cllLineage.at("/entries/1/fields/id/inputs/0/name").asText()).isEqualTo("b");

    RunEvent generatorEvent =
        runEvent("{}", "[]", "[{\"namespace\":\"out\",\"name\":\"generated\"}]");
    JsonNode generatorLineage =
        MAPPER
            .valueToTree(
                LineageCompatibilityConverter.convert(generatorEvent, LineageCompatibility.MODERN))
            .at("/job/facets/lineage");
    assertThat(generatorLineage.at("/entries/0/inputs")).isEqualTo(MAPPER.createArrayNode());
  }

  @Test
  @SneakyThrows
  void emptyAndDeletedColumnLineageFacetsDoNotDropDatasetLineageOrResurrectDeletedFacets() {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OutputDataset outputWithEmptyCll =
        ol.newOutputDatasetBuilder()
            .namespace("out")
            .name("empty_cll")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .columnLineage(
                        ol.newColumnLineageDatasetFacetBuilder()
                            .fields(ol.newColumnLineageDatasetFacetFieldsBuilder().build())
                            .build())
                    .build())
            .build();
    OutputDataset outputWithDeletedCll =
        ol.newOutputDatasetBuilder()
            .namespace("out")
            .name("deleted_cll")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .put("columnLineage", ol.newDeletedDatasetFacet())
                    .build())
            .build();
    RunEvent modernInput =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.parse("2026-08-18T10:00:00Z"))
            .eventType(RunEvent.EventType.COMPLETE)
            .run(ol.newRun(UUID.randomUUID(), null))
            .job(ol.newJob("jobs", "example", ol.newJobFacetsBuilder().build()))
            .inputs(Collections.singletonList(ol.newInputDataset("in", "raw", null, null)))
            .outputs(Arrays.asList(outputWithEmptyCll, outputWithDeletedCll))
            .build();

    JsonNode lineage =
        MAPPER
            .valueToTree(
                LineageCompatibilityConverter.convert(modernInput, LineageCompatibility.MODERN))
            .at("/job/facets/lineage");

    assertThat(lineage.at("/entries/0/inputs/0/name").asText()).isEqualTo("raw");
    assertThat(lineage.at("/entries/1/inputs/0/name").asText()).isEqualTo("raw");

    // In LEGACY mode, a deleted columnLineage facet on the output is not overwritten/resurrected.
    RunEvent legacyWithDeletedCll =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.parse("2026-08-18T10:00:00Z"))
            .eventType(RunEvent.EventType.COMPLETE)
            .run(ol.newRun(UUID.randomUUID(), null))
            .job(
                ol.newJob(
                    "jobs",
                    "example",
                    ol.newJobFacetsBuilder()
                        .lineage(
                            ol.newLineageJobFacet(
                                Collections.singletonList(
                                    ol.newLineageDatasetEntryBuilder()
                                        .namespace("out")
                                        .name("deleted_cll")
                                        .type(LineageDatasetEntry.Type.DATASET)
                                        .fields(
                                            ol.newLineageDatasetEntryFieldsBuilder()
                                                .put(
                                                    "id",
                                                    ol.newLineageFieldEntryBuilder()
                                                        .inputs(
                                                            Collections.singletonList(
                                                                ol.newLineageDatasetInputBuilder()
                                                                    .namespace("in")
                                                                    .name("raw")
                                                                    .type(
                                                                        LineageDatasetInput.Type
                                                                            .DATASET)
                                                                    .field("id")
                                                                    .build()))
                                                        .build())
                                                .build())
                                        .build())))
                        .build()))
            .inputs(Collections.singletonList(ol.newInputDataset("in", "raw", null, null)))
            .outputs(Collections.singletonList(outputWithDeletedCll))
            .build();

    RunEvent legacyConverted =
        LineageCompatibilityConverter.convert(legacyWithDeletedCll, LineageCompatibility.LEGACY);
    assertThat(legacyConverted).isSameAs(legacyWithDeletedCll);
    assertThat(
            legacyConverted
                .getOutputs()
                .get(0)
                .getFacets()
                .getAdditionalProperties()
                .get("columnLineage")
                .get_deleted())
        .isTrue();
  }

  @Test
  void deletedJobLineageFacetIsNeitherOverwrittenNorTranslated() {
    OpenLineage ol = new OpenLineage(PRODUCER);
    RunEvent event =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.parse("2026-08-18T10:00:00Z"))
            .eventType(RunEvent.EventType.COMPLETE)
            .run(ol.newRun(UUID.randomUUID(), null))
            .job(
                ol.newJob(
                    "jobs",
                    "example",
                    ol.newJobFacetsBuilder().put("lineage", ol.newDeletedJobFacet()).build()))
            .inputs(Collections.singletonList(ol.newInputDataset("in", "raw", null, null)))
            .outputs(Collections.singletonList(ol.newOutputDataset("out", "orders", null, null)))
            .build();

    assertThat(LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN))
        .isSameAs(event);
    assertThat(LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY))
        .isSameAs(event);
    assertThat(LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH))
        .isSameAs(event);
  }

  @Test
  void preservesCustomFacetSubclassesSchemaUrlsAndTypedFacetsAcrossBothDirections() {
    OpenLineage ol = new OpenLineage(PRODUCER);
    CustomRunFacet customRunFacet = new CustomRunFacet(PRODUCER, CUSTOM_RUN_SCHEMA, "run-val");
    CustomJobFacet customJobFacet = new CustomJobFacet(PRODUCER, CUSTOM_JOB_SCHEMA, "job-val");
    CustomDatasetFacet customDatasetFacet =
        new CustomDatasetFacet(PRODUCER, CUSTOM_DATASET_SCHEMA, "ds-val");
    OpenLineage.ParentJobFacet parentJobFacet =
        ol.newParentJobFacet(ol.newParentJobFacetJob("parent-ns", "parent-job", null), null);
    OpenLineage.SQLJobFacet sqlJobFacet = ol.newSQLJobFacet("SELECT 1", null);
    OpenLineage.SchemaDatasetFacet schemaFacet =
        ol.newSchemaDatasetFacet(
            Collections.singletonList(
                ol.newSchemaDatasetFacetFields("id", "bigint", null, null, null)));

    RunEvent legacyEvent =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.parse("2026-08-18T10:00:00Z"))
            .eventType(RunEvent.EventType.COMPLETE)
            .run(
                ol.newRun(
                    UUID.randomUUID(),
                    ol.newRunFacetsBuilder().put("customRun", customRunFacet).build()))
            .job(
                ol.newJob(
                    "jobs",
                    "example",
                    ol.newJobFacetsBuilder()
                        .parent(parentJobFacet)
                        .sql(sqlJobFacet)
                        .put("customJob", customJobFacet)
                        .build()))
            .inputs(
                Collections.singletonList(
                    ol.newInputDataset(
                        "in",
                        "raw",
                        ol.newDatasetFacetsBuilder()
                            .schema(schemaFacet)
                            .put("customDataset", customDatasetFacet)
                            .build(),
                        null)))
            .outputs(
                Collections.singletonList(
                    ol.newOutputDataset(
                        "out",
                        "orders",
                        ol.newDatasetFacetsBuilder()
                            .schema(schemaFacet)
                            .put("customDataset", customDatasetFacet)
                            .build(),
                        null)))
            .build();

    RunEvent modern =
        LineageCompatibilityConverter.convert(legacyEvent, LineageCompatibility.MODERN);

    assertThat(modern.getRun()).isSameAs(legacyEvent.getRun());
    assertThat(modern.getRun().getFacets().getAdditionalProperties().get("customRun"))
        .isSameAs(customRunFacet)
        .extracting(RunFacet::get_schemaURL)
        .isEqualTo(CUSTOM_RUN_SCHEMA);
    assertThat(modern.getJob().getFacets().getParent()).isSameAs(parentJobFacet);
    assertThat(modern.getJob().getFacets().getSql()).isSameAs(sqlJobFacet);
    assertThat(modern.getJob().getFacets().getAdditionalProperties().get("customJob"))
        .isSameAs(customJobFacet)
        .extracting(JobFacet::get_schemaURL)
        .isEqualTo(CUSTOM_JOB_SCHEMA);
    assertThat(modern.getOutputs().get(0)).isSameAs(legacyEvent.getOutputs().get(0));

    // Now test LEGACY direction mutating output facets preserves custom run/job/dataset facets.
    RunEvent modernWithField =
        ol.newRunEventBuilder()
            .eventTime(legacyEvent.getEventTime())
            .eventType(legacyEvent.getEventType())
            .run(legacyEvent.getRun())
            .job(
                ol.newJob(
                    "jobs",
                    "example",
                    ol.newJobFacetsBuilder()
                        .parent(parentJobFacet)
                        .put("customJob", customJobFacet)
                        .lineage(
                            ol.newLineageJobFacet(
                                Collections.singletonList(
                                    ol.newLineageDatasetEntryBuilder()
                                        .namespace("out")
                                        .name("orders")
                                        .type(LineageDatasetEntry.Type.DATASET)
                                        .fields(
                                            ol.newLineageDatasetEntryFieldsBuilder()
                                                .put(
                                                    "id",
                                                    ol.newLineageFieldEntryBuilder()
                                                        .inputs(
                                                            Collections.singletonList(
                                                                ol.newLineageDatasetInputBuilder()
                                                                    .namespace("in")
                                                                    .name("raw")
                                                                    .type(
                                                                        LineageDatasetInput.Type
                                                                            .DATASET)
                                                                    .field("id")
                                                                    .build()))
                                                        .build())
                                                .build())
                                        .build())))
                        .build()))
            .inputs(Collections.emptyList())
            .outputs(legacyEvent.getOutputs())
            .build();

    RunEvent legacy =
        LineageCompatibilityConverter.convert(modernWithField, LineageCompatibility.LEGACY);

    assertThat(legacy.getRun()).isSameAs(modernWithField.getRun());
    assertThat(legacy.getJob()).isSameAs(modernWithField.getJob());
    assertThat(legacy.getOutputs().get(0).getFacets().getSchema()).isSameAs(schemaFacet);
    assertThat(
            legacy.getOutputs().get(0).getFacets().getAdditionalProperties().get("customDataset"))
        .isSameAs(customDatasetFacet)
        .extracting(DatasetFacet::get_schemaURL)
        .isEqualTo(CUSTOM_DATASET_SCHEMA);
    assertThat(legacy.getOutputs().get(0).getFacets().getColumnLineage()).isNotNull();
  }

  @Test
  @SneakyThrows
  void respectsDisabledFacetsForColumnLineageAndLineage() {
    RunEvent legacyWithCll =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "raw", "source_id")
                + "]}}}}}]");

    Set<String> disableCll = Collections.singleton("columnLineage");
    JsonNode modernWithoutCll =
        MAPPER
            .valueToTree(
                LineageCompatibilityConverter.convert(
                    legacyWithCll, LineageCompatibility.MODERN, disableCll))
            .at("/job/facets/lineage");

    assertThat(modernWithoutCll.at("/entries/0").has("fields")).isFalse();
    assertThat(modernWithoutCll.at("/entries/0/inputs/0/name").asText()).isEqualTo("raw");

    RunEvent modernEvent =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"fields\":{\"id\":{\"inputs\":["
                + datasetInput("in", "raw", "source_id")
                + "]}}}]}}",
            "[]",
            "[]");
    RunEvent legacyWithoutCll =
        LineageCompatibilityConverter.convert(modernEvent, LineageCompatibility.LEGACY, disableCll);
    assertThat(legacyWithoutCll.getInputs()).hasSize(1);
    assertThat(legacyWithoutCll.getOutputs()).hasSize(1);
    assertThat(legacyWithoutCll.getOutputs().get(0).getFacets()).isNull();

    Set<String> disableLineage = Collections.singleton("lineage");
    assertThat(
            LineageCompatibilityConverter.convert(
                legacyWithCll, LineageCompatibility.MODERN, disableLineage))
        .isSameAs(legacyWithCll);
    assertThat(
            LineageCompatibilityConverter.convert(
                modernEvent, LineageCompatibility.LEGACY, disableLineage))
        .isSameAs(modernEvent);
  }

  @Test
  @SneakyThrows
  void fallsBackToEventProducerAndSkipsMalformedDatasetInputs() {
    RunEvent missingFacetProducerAndMalformedInput =
        runEvent(
            "{\"lineage\":{\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\","
                + "\"type\":\"DATASET\",\"inputs\":["
                + "{\"type\":\"DATASET\",\"name\":\"missing_ns\",\"field\":\"bad_col\"},"
                + datasetInput("in", "raw", "filter_id")
                + "],\"fields\":{\"id\":{\"inputs\":["
                + "{\"type\":\"DATASET\",\"namespace\":\"in\",\"field\":\"missing_name\"},"
                + datasetInput("in", "raw", "source_id")
                + "]}}}]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");

    RunEvent convertedLegacy =
        LineageCompatibilityConverter.convert(
            missingFacetProducerAndMalformedInput, LineageCompatibility.LEGACY);
    ColumnLineageDatasetFacet cll =
        convertedLegacy.getOutputs().get(0).getFacets().getColumnLineage();

    assertThat(cll.get_producer()).isEqualTo(PRODUCER);
    assertThat(cll.getDataset()).hasSize(1);
    assertThat(cll.getDataset().get(0).getNamespace()).isEqualTo("in");
    assertThat(cll.getFields().getAdditionalProperties().get("id").getInputFields()).hasSize(1);
    assertThat(
            cll.getFields().getAdditionalProperties().get("id").getInputFields().get(0).getName())
        .isEqualTo("raw");

    RunEvent malformedLegacyInput =
        runEvent(
            "{}",
            "[{\"name\":\"missing_ns\"},{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");
    JsonNode modernLineage =
        MAPPER
            .valueToTree(
                LineageCompatibilityConverter.convert(
                    malformedLegacyInput, LineageCompatibility.MODERN))
            .at("/job/facets/lineage");
    assertThat(modernLineage.at("/entries/0/inputs")).hasSize(1);
    assertThat(modernLineage.at("/entries/0/inputs/0/name").asText()).isEqualTo("raw");
  }

  @Test
  @SneakyThrows
  void bothModeIsIdempotentForColumnOnlyOutputsWithEmptyEventInputs() {
    RunEvent columnOnlyWithoutInputs =
        runEvent(
            "{}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "raw", "source_id")
                + "]}}}}}]");

    RunEvent firstPass =
        LineageCompatibilityConverter.convert(columnOnlyWithoutInputs, LineageCompatibility.BOTH);
    RunEvent secondPass =
        LineageCompatibilityConverter.convert(firstPass, LineageCompatibility.BOTH);

    assertThat(firstPass.getInputs()).hasSize(1);
    assertThat(firstPass.getInputs().get(0).getName()).isEqualTo("raw");
    assertThat(firstPass.getJob().getFacets().getLineage().getEntries()).hasSize(1);
    assertThat(secondPass).isSameAs(firstPass);
    JsonNode firstPassJson = MAPPER.valueToTree(firstPass);
    JsonNode secondPassJson = MAPPER.valueToTree(secondPass);
    assertThat(secondPassJson).isEqualTo(firstPassJson);
  }

  @Test
  void jobEventsWorkAcrossModernLegacyAndBothModes() {
    JobEvent legacyJobEvent =
        jobEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");

    JobEvent modernJob =
        LineageCompatibilityConverter.convert(legacyJobEvent, LineageCompatibility.MODERN);
    assertThat(MAPPER.valueToTree(modernJob).at("/job/facets/lineage/entries")).hasSize(1);
    assertThat(LineageCompatibilityConverter.convert(modernJob, LineageCompatibility.BOTH))
        .isSameAs(modernJob);

    JobEvent lineageOnlyJobEvent =
        jobEvent(
            "{\"lineage\":{\"_producer\":\"https://lineage-producer.example\","
                + "\"entries\":[{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                + "\"inputs\":["
                + datasetInput("in", "raw", null)
                + "]}]}}",
            "[]",
            "[]");
    JobEvent legacyJob =
        LineageCompatibilityConverter.convert(lineageOnlyJobEvent, LineageCompatibility.LEGACY);
    assertThat(legacyJob.getInputs()).hasSize(1);
    assertThat(legacyJob.getOutputs()).hasSize(1);
    assertThat(LineageCompatibilityConverter.convert(legacyJob, LineageCompatibility.LEGACY))
        .isSameAs(legacyJob);
  }

  @Test
  @SneakyThrows
  void legacyModeTranslatesOnlyAnonymousAndMatchingJobEntries() {
    RunEvent event =
        runEvent(
            "{\"lineage\":{\"_producer\":\"https://orchestrator.example\","
                + "\"entries\":["
                + "{\"type\":\"JOB\",\"inputs\":["
                + datasetInput("in", "anonymous_src", null)
                + "]},"
                + "{\"namespace\":\"jobs\",\"name\":\"example\",\"type\":\"JOB\",\"inputs\":["
                + datasetInput("in", "matching_job_src", null)
                + "]},"
                + "{\"namespace\":\"airflow://production\",\"name\":\"daily.load\",\"type\":\"JOB\","
                + "\"inputs\":["
                + datasetInput("in", "other_job_src", null)
                + "]}]}}",
            "[]",
            "[]");

    JsonNode converted =
        MAPPER.valueToTree(
            LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY));

    assertThat(converted.get("inputs"))
        .isEqualTo(
            MAPPER.readTree(
                "[{\"namespace\":\"in\",\"name\":\"anonymous_src\"},"
                    + "{\"namespace\":\"in\",\"name\":\"matching_job_src\"}]"));
  }

  @Test
  @SneakyThrows
  void modernModeKeepsAllEventInputsForSingleOutputWithPartialColumnLineage() {
    RunEvent event =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"a\"},{\"namespace\":\"in\",\"name\":\"b\"}]",
            "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{"
                + "\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                + legacyInputField("in", "a", "id")
                + "]}}}}}]");

    RunEvent modern = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN);
    JsonNode lineage = MAPPER.valueToTree(modern).at("/job/facets/lineage");

    assertThat(lineage.at("/entries/0/inputs"))
        .isEqualTo(
            MAPPER.readTree(
                "[" + datasetInput("in", "a", null) + "," + datasetInput("in", "b", null) + "]"));
    assertThat(lineage.at("/entries/0/fields/id/inputs/0/name").asText()).isEqualTo("a");

    RunEvent bothFirst = LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH);
    RunEvent bothSecond =
        LineageCompatibilityConverter.convert(bothFirst, LineageCompatibility.BOTH);
    assertThat(bothSecond).isSameAs(bothFirst);
  }

  @Test
  @SneakyThrows
  void bothModeDeduplicatesInputFieldsIgnoringAdditionalProperties() {
    RunEvent event =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"_producer\":\"https://producer.example\","
                + "\"dataset\":[{\"namespace\":\"in\",\"name\":\"raw\",\"field\":\"filter_id\","
                + "\"sourceTag\":\"catalog\"}],"
                + "\"fields\":{\"id\":{\"inputFields\":["
                + "{\"namespace\":\"in\",\"name\":\"raw\",\"field\":\"source_id\","
                + "\"sourceTag\":\"catalog\","
                + "\"transformations\":[{\"type\":\"DIRECT\",\"subtype\":\"IDENTITY\","
                + "\"extra\":\"meta\"}]}]}}}}}]");

    RunEvent firstPass = LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH);
    RunEvent secondPass =
        LineageCompatibilityConverter.convert(firstPass, LineageCompatibility.BOTH);

    assertThat(secondPass).isSameAs(firstPass);
    JsonNode cll = MAPPER.valueToTree(secondPass).at("/outputs/0/facets/columnLineage");
    assertThat(cll.get("dataset")).hasSize(1);
    assertThat(cll.at("/dataset/0/sourceTag").asText()).isEqualTo("catalog");
    assertThat(cll.at("/fields/id/inputFields")).hasSize(1);
    assertThat(cll.at("/fields/id/inputFields/0/sourceTag").asText()).isEqualTo("catalog");
  }

  @Test
  void legacyModeDoesNotOverwriteOpaqueCustomColumnLineageFacet() {
    OpenLineage ol = new OpenLineage(PRODUCER);
    CustomDatasetFacet opaqueColumnLineage =
        new CustomDatasetFacet(PRODUCER, CUSTOM_DATASET_SCHEMA, "opaque");
    RunEvent event =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.parse("2026-08-18T10:00:00Z"))
            .eventType(RunEvent.EventType.COMPLETE)
            .run(ol.newRun(UUID.randomUUID(), null))
            .job(
                ol.newJob(
                    "jobs",
                    "example",
                    ol.newJobFacetsBuilder()
                        .lineage(
                            ol.newLineageJobFacet(
                                Collections.singletonList(
                                    ol.newLineageDatasetEntryBuilder()
                                        .namespace("out")
                                        .name("orders")
                                        .type(LineageDatasetEntry.Type.DATASET)
                                        .fields(
                                            ol.newLineageDatasetEntryFieldsBuilder()
                                                .put(
                                                    "id",
                                                    ol.newLineageFieldEntryBuilder()
                                                        .inputs(
                                                            Collections.singletonList(
                                                                ol.newLineageDatasetInputBuilder()
                                                                    .namespace("in")
                                                                    .name("raw")
                                                                    .type(
                                                                        LineageDatasetInput.Type
                                                                            .DATASET)
                                                                    .field("id")
                                                                    .build()))
                                                        .build())
                                                .build())
                                        .build())))
                        .build()))
            .inputs(Collections.singletonList(ol.newInputDataset("in", "raw", null, null)))
            .outputs(
                Collections.singletonList(
                    ol.newOutputDataset(
                        "out",
                        "orders",
                        ol.newDatasetFacetsBuilder()
                            .put("columnLineage", opaqueColumnLineage)
                            .build(),
                        null)))
            .build();

    RunEvent converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY);
    assertThat(converted).isSameAs(event);
    assertThat(
            converted
                .getOutputs()
                .get(0)
                .getFacets()
                .getAdditionalProperties()
                .get("columnLineage"))
        .isSameAs(opaqueColumnLineage);
  }

  @Test
  @SneakyThrows
  void modernModeFallsBackToEventInputsWhenColumnLineageHasOnlyMalformedReferences() {
    RunEvent event =
        runEvent(
            "{}",
            "[{\"namespace\":\"in\",\"name\":\"raw\"}]",
            "[{\"namespace\":\"out\",\"name\":\"orders\",\"facets\":{"
                + "\"columnLineage\":{\"dataset\":[{\"name\":\"missing_ns\",\"field\":\"col\"}],"
                + "\"fields\":{\"id\":{\"inputFields\":[{\"name\":\"missing_ns\",\"field\":\"x\"}]}}}}},"
                + "{\"namespace\":\"out\",\"name\":\"other\"}]");

    JsonNode lineage =
        MAPPER
            .valueToTree(LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN))
            .at("/job/facets/lineage");

    assertThat(lineage.at("/entries/0/inputs")).hasSize(1);
    assertThat(lineage.at("/entries/0/inputs/0/name").asText()).isEqualTo("raw");
    assertThat(lineage.at("/entries/0").has("fields")).isFalse();
  }

  @Test
  void translationModesDoNotReplaceProducerProvidedLineageOrCreateSinks() {
    RunEvent modernEvent =
        runEvent(
            "{\"lineage\":{\"entries\":[]}}",
            "[]",
            "[{\"namespace\":\"out\",\"name\":\"orders\"}]");
    RunEvent sinkEvent = runEvent("{}", "[]", "[]");

    assertThat(LineageCompatibilityConverter.convert(modernEvent, LineageCompatibility.MODERN))
        .isSameAs(modernEvent);
    assertThat(LineageCompatibilityConverter.convert(sinkEvent, LineageCompatibility.MODERN))
        .isSameAs(sinkEvent);
    assertThat(LineageCompatibilityConverter.convert(sinkEvent, LineageCompatibility.LEGACY))
        .isSameAs(sinkEvent);
    assertThat(LineageCompatibilityConverter.convert(modernEvent, LineageCompatibility.NONE))
        .isSameAs(modernEvent);
  }

  @ParameterizedTest(name = "{0} in mode {1}")
  @MethodSource("idempotencyCases")
  @SneakyThrows
  void allModesAreImmutableIdempotentAndSchemaConsistent(
      String scenario, LineageCompatibility mode, RunEvent original) {
    JsonNode originalBefore = MAPPER.valueToTree(original);

    RunEvent firstPass = LineageCompatibilityConverter.convert(original, mode);
    JsonNode originalAfter = MAPPER.valueToTree(original);
    assertThat(originalAfter)
        .as("original event must remain unchanged for %s in %s", scenario, mode)
        .isEqualTo(originalBefore);

    RunEvent secondPass = LineageCompatibilityConverter.convert(firstPass, mode);
    assertThat(secondPass)
        .as("second pass must be a no-op reference for %s in %s", scenario, mode)
        .isSameAs(firstPass);
    JsonNode firstPassJson = MAPPER.valueToTree(firstPass);
    JsonNode secondPassJson = MAPPER.valueToTree(secondPass);
    assertThat(secondPassJson).isEqualTo(firstPassJson);
    assertSchemaInvariants(firstPassJson, scenario, mode);
  }

  private static void assertSchemaInvariants(
      JsonNode eventJson, String scenario, LineageCompatibility mode) {
    JsonNode lineage = eventJson.at("/job/facets/lineage");
    if (!lineage.isMissingNode() && !lineage.path("_deleted").asBoolean(false)) {
      assertThat(lineage.path("_producer").asText())
          .as("lineage._producer for %s in %s", scenario, mode)
          .isNotBlank();
      assertThat(lineage.path("_schemaURL").asText())
          .as("lineage._schemaURL for %s in %s", scenario, mode)
          .endsWith("LineageFacet.json#/$defs/LineageJobFacet");
      assertThat(lineage.get("entries").isArray()).isTrue();
      for (JsonNode entry : lineage.get("entries")) {
        if ("DATASET".equals(entry.path("type").asText())) {
          assertThat(entry.path("namespace").asText()).isNotBlank();
          assertThat(entry.path("name").asText()).isNotBlank();
        }
      }
    }

    JsonNode outputs = eventJson.get("outputs");
    if (outputs != null && outputs.isArray()) {
      for (JsonNode output : outputs) {
        JsonNode cll = output.at("/facets/columnLineage");
        if (!cll.isMissingNode() && !cll.path("_deleted").asBoolean(false)) {
          if (cll.has("_schemaURL")) {
            assertThat(cll.path("_schemaURL").asText())
                .endsWith("ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet");
          }
          assertThat(cll.get("fields").isObject()).isTrue();
          if (cll.has("dataset")) {
            for (JsonNode inputField : cll.get("dataset")) {
              assertThat(inputField.path("namespace").asText()).isNotBlank();
              assertThat(inputField.path("name").asText()).isNotBlank();
              assertThat(inputField.path("field").asText()).isNotBlank();
            }
          }
          cll.get("fields")
              .fields()
              .forEachRemaining(
                  entry -> {
                    for (JsonNode inputField : entry.getValue().get("inputFields")) {
                      assertThat(inputField.path("namespace").asText()).isNotBlank();
                      assertThat(inputField.path("name").asText()).isNotBlank();
                      assertThat(inputField.path("field").asText()).isNotBlank();
                    }
                  });
        }
      }
    }
  }

  private static Stream<Arguments> idempotencyCases() {
    MapBuilder scenarios =
        new MapBuilder()
            .add(
                "plain-cartesian",
                runEvent(
                    "{}",
                    "[{\"namespace\":\"in\",\"name\":\"a\"},{\"namespace\":\"in\",\"name\":\"b\"}]",
                    "[{\"namespace\":\"out\",\"name\":\"c\"}]"))
            .add(
                "multi-output-cll",
                runEvent(
                    "{}",
                    "[{\"namespace\":\"in\",\"name\":\"a\"},{\"namespace\":\"in\",\"name\":\"b\"}]",
                    "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                        + legacyInputField("in", "a", "id")
                        + "]}}}}},{\"namespace\":\"out\",\"name\":\"d\",\"facets\":{\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                        + legacyInputField("in", "b", "id")
                        + "]}}}}}]"))
            .add(
                "column-only-empty-inputs",
                runEvent(
                    "{}",
                    "[]",
                    "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                        + legacyInputField("in", "a", "id")
                        + "]}}}}}]"))
            .add("generator", runEvent("{}", "[]", "[{\"namespace\":\"out\",\"name\":\"gen\"}]"))
            .add("sink", runEvent("{}", "[{\"namespace\":\"in\",\"name\":\"src\"}]", "[]"))
            .add(
                "explicit-lineage-with-cll",
                runEvent(
                    "{\"lineage\":{\"_producer\":\"https://lineage.example\",\"entries\":["
                        + "{\"namespace\":\"out\",\"name\":\"orders\",\"type\":\"DATASET\","
                        + "\"inputs\":["
                        + datasetInput("in", "raw", "filter_id")
                        + "],\"fields\":{\"id\":{\"inputs\":["
                        + transformedDatasetInput("in", "raw", "source_id")
                        + "]}}}]}}",
                    "[]",
                    "[]"))
            .add(
                "single-output-partial-cll",
                runEvent(
                    "{}",
                    "[{\"namespace\":\"in\",\"name\":\"a\"},{\"namespace\":\"in\",\"name\":\"b\"}]",
                    "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{\"columnLineage\":{\"fields\":{\"id\":{\"inputFields\":["
                        + legacyInputField("in", "a", "id")
                        + "]}}}}}]"))
            .add(
                "enriched-generator",
                runEvent(
                    "{\"lineage\":{\"_producer\":\"https://lineage.example\",\"entries\":["
                        + "{\"namespace\":\"out\",\"name\":\"extracted\",\"type\":\"DATASET\","
                        + "\"inputs\":[],\"fields\":{\"total\":{\"inputs\":["
                        + "{\"type\":\"JOB\",\"transformations\":[{\"type\":\"DIRECT\",\"subtype\":\"AGGREGATION\"}]}"
                        + "]}}}]}}",
                    "[]",
                    "[{\"namespace\":\"out\",\"name\":\"extracted\"}]"))
            .add(
                "empty-cll-facet",
                runEvent(
                    "{}",
                    "[{\"namespace\":\"in\",\"name\":\"a\"}]",
                    "[{\"namespace\":\"out\",\"name\":\"c\",\"facets\":{\"columnLineage\":{\"fields\":{}}}}]"));

    return scenarios.entries.stream()
        .flatMap(
            entry ->
                Arrays.stream(LineageCompatibility.values())
                    .map(mode -> Arguments.of(entry.getKey(), mode, entry.getValue())));
  }

  private static final class MapBuilder {
    private final java.util.List<java.util.Map.Entry<String, RunEvent>> entries =
        new java.util.ArrayList<>();

    private MapBuilder add(String name, RunEvent event) {
      entries.add(new java.util.AbstractMap.SimpleImmutableEntry<>(name, event));
      return this;
    }
  }

  private static final class CustomRunFacet extends OpenLineage.DefaultRunFacet {
    private final URI customSchemaUrl;
    private final String marker;

    private CustomRunFacet(URI producer, URI customSchemaUrl, String marker) {
      super(producer);
      this.customSchemaUrl = customSchemaUrl;
      this.marker = marker;
    }

    @Override
    public URI get_schemaURL() {
      return customSchemaUrl;
    }

    @JsonProperty("marker")
    public String getMarker() {
      return marker;
    }
  }

  private static final class CustomJobFacet extends OpenLineage.DefaultJobFacet {
    private final URI customSchemaUrl;
    private final String marker;

    private CustomJobFacet(URI producer, URI customSchemaUrl, String marker) {
      super(producer, null);
      this.customSchemaUrl = customSchemaUrl;
      this.marker = marker;
    }

    @Override
    public URI get_schemaURL() {
      return customSchemaUrl;
    }

    @JsonProperty("marker")
    public String getMarker() {
      return marker;
    }
  }

  private static final class CustomDatasetFacet extends OpenLineage.DefaultDatasetFacet {
    private final URI customSchemaUrl;
    private final String marker;

    private CustomDatasetFacet(URI producer, URI customSchemaUrl, String marker) {
      super(producer, null);
      this.customSchemaUrl = customSchemaUrl;
      this.marker = marker;
    }

    @Override
    public URI get_schemaURL() {
      return customSchemaUrl;
    }

    @JsonProperty("marker")
    public String getMarker() {
      return marker;
    }
  }

  @SneakyThrows
  private static RunEvent runEvent(String jobFacets, String inputs, String outputs) {
    return MAPPER.readValue(
        "{\"eventTime\":\"2026-08-18T10:00:00Z\","
            + "\"producer\":\"https://producer.example\",\"eventType\":\"COMPLETE\","
            + "\"run\":{\"runId\":\"11111111-1111-1111-1111-111111111111\"},"
            + "\"job\":{\"namespace\":\"jobs\",\"name\":\"example\",\"facets\":"
            + jobFacets
            + "},\"inputs\":"
            + inputs
            + ",\"outputs\":"
            + outputs
            + "}",
        RunEvent.class);
  }

  @SneakyThrows
  private static JobEvent jobEvent(String jobFacets, String inputs, String outputs) {
    return MAPPER.readValue(
        "{\"eventTime\":\"2026-08-18T10:00:00Z\","
            + "\"producer\":\"https://producer.example\","
            + "\"job\":{\"namespace\":\"jobs\",\"name\":\"example\",\"facets\":"
            + jobFacets
            + "},\"inputs\":"
            + inputs
            + ",\"outputs\":"
            + outputs
            + "}",
        JobEvent.class);
  }

  private static String datasetInput(String namespace, String name, String field) {
    return "{\"namespace\":\""
        + namespace
        + "\",\"name\":\""
        + name
        + "\",\"type\":\"DATASET\""
        + (field == null ? "" : ",\"field\":\"" + field + "\"")
        + "}";
  }

  private static String transformedDatasetInput(String namespace, String name, String field) {
    return datasetInput(namespace, name, field)
        .replace("}", ",\"transformations\":[{\"type\":\"DIRECT\",\"subtype\":\"IDENTITY\"}]}");
  }

  private static String withPath(String input, String segment) {
    return input.replace("}", ",\"path\":[" + segment + "]}");
  }

  private static String legacyInput(String modernInput) {
    return modernInput.replace(",\"type\":\"DATASET\"", "");
  }

  private static String legacyInputField(String namespace, String name, String field) {
    return legacyInput(datasetInput(namespace, name, field));
  }

  private static String transformedLegacyInput(String namespace, String name, String field) {
    return legacyInput(transformedDatasetInput(namespace, name, field));
  }
}
