/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacet;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetBuilder;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFields;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsAdditional;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsAdditionalBuilder;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsBuilder;
import io.openlineage.client.OpenLineage.DatasetFacet;
import io.openlineage.client.OpenLineage.DatasetFacets;
import io.openlineage.client.OpenLineage.DatasetFacetsBuilder;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.InputField;
import io.openlineage.client.OpenLineage.InputFieldTransformations;
import io.openlineage.client.OpenLineage.Job;
import io.openlineage.client.OpenLineage.JobEvent;
import io.openlineage.client.OpenLineage.JobFacet;
import io.openlineage.client.OpenLineage.JobFacets;
import io.openlineage.client.OpenLineage.JobFacetsBuilder;
import io.openlineage.client.OpenLineage.LineageDatasetEntry;
import io.openlineage.client.OpenLineage.LineageDatasetEntryFields;
import io.openlineage.client.OpenLineage.LineageDatasetEntryFieldsBuilder;
import io.openlineage.client.OpenLineage.LineageDatasetInput;
import io.openlineage.client.OpenLineage.LineageEntry;
import io.openlineage.client.OpenLineage.LineageFieldEntry;
import io.openlineage.client.OpenLineage.LineageInput;
import io.openlineage.client.OpenLineage.LineageJobEntry;
import io.openlineage.client.OpenLineage.LineageJobFacet;
import io.openlineage.client.OpenLineage.LineageTransformation;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineage.RunEvent;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Translates between explicit lineage facets and legacy inputs, outputs and column lineage. */
final class LineageCompatibilityConverter {
  private static final String LINEAGE_FACET = "lineage";
  private static final String COLUMN_LINEAGE_FACET = "columnLineage";

  private static final List<FacetPropertyCopier> JOB_FACET_COPIERS =
      buildFacetCopiers(JobFacets.class, JobFacetsBuilder.class, LINEAGE_FACET);
  private static final List<FacetPropertyCopier> DATASET_FACET_COPIERS =
      buildFacetCopiers(DatasetFacets.class, DatasetFacetsBuilder.class, COLUMN_LINEAGE_FACET);

  private LineageCompatibilityConverter() {}

  static RunEvent convert(RunEvent event, LineageCompatibility compatibility) {
    return convert(event, compatibility, Collections.emptySet());
  }

  static RunEvent convert(
      RunEvent event, LineageCompatibility compatibility, Set<String> disabledFacets) {
    if (event == null) {
      return null;
    }
    TranslatedParts translated =
        translate(
            event.getProducer(),
            event.getJob(),
            event.getInputs(),
            event.getOutputs(),
            compatibility,
            disabledFacets);
    if (translated == null) {
      return event;
    }
    return new OpenLineage(event.getProducer())
        .newRunEventBuilder()
        .eventTime(event.getEventTime())
        .eventType(event.getEventType())
        .run(event.getRun())
        .job(translated.job)
        .inputs(translated.inputs)
        .outputs(translated.outputs)
        .build();
  }

  static JobEvent convert(JobEvent event, LineageCompatibility compatibility) {
    return convert(event, compatibility, Collections.emptySet());
  }

  static JobEvent convert(
      JobEvent event, LineageCompatibility compatibility, Set<String> disabledFacets) {
    if (event == null) {
      return null;
    }
    TranslatedParts translated =
        translate(
            event.getProducer(),
            event.getJob(),
            event.getInputs(),
            event.getOutputs(),
            compatibility,
            disabledFacets);
    if (translated == null) {
      return event;
    }
    return new OpenLineage(event.getProducer())
        .newJobEventBuilder()
        .eventTime(event.getEventTime())
        .job(translated.job)
        .inputs(translated.inputs)
        .outputs(translated.outputs)
        .build();
  }

  private static TranslatedParts translate(
      URI eventProducer,
      Job job,
      List<InputDataset> inputs,
      List<OutputDataset> outputs,
      LineageCompatibility configuredCompatibility,
      Set<String> disabledFacets) {
    LineageCompatibility compatibility =
        configuredCompatibility == null ? LineageCompatibility.NONE : configuredCompatibility;
    if (compatibility == LineageCompatibility.NONE || job == null) {
      return null;
    }

    Set<String> disabled = disabledFacets == null ? Collections.emptySet() : disabledFacets;
    if (disabled.contains(LINEAGE_FACET)) {
      return null;
    }
    boolean columnLineageDisabled = disabled.contains(COLUMN_LINEAGE_FACET);

    LineageFacetState lineageState = inspectLineageFacet(job.getFacets());
    switch (compatibility) {
      case LEGACY:
        return lineageState.activeFacet == null
            ? null
            : addLegacyLineage(
                eventProducer,
                job,
                inputs,
                outputs,
                lineageState.activeFacet,
                columnLineageDisabled);
      case MODERN:
        return lineageState.present
            ? null
            : addModernLineage(eventProducer, job, inputs, outputs, columnLineageDisabled, false);
      case BOTH:
        if (lineageState.present) {
          return lineageState.activeFacet == null
              ? null
              : addLegacyLineage(
                  eventProducer,
                  job,
                  inputs,
                  outputs,
                  lineageState.activeFacet,
                  columnLineageDisabled);
        }
        return addModernLineage(eventProducer, job, inputs, outputs, columnLineageDisabled, true);
      default:
        return null;
    }
  }

  private static LineageFacetState inspectLineageFacet(JobFacets jobFacets) {
    if (jobFacets == null) {
      return LineageFacetState.ABSENT;
    }
    LineageJobFacet typed = jobFacets.getLineage();
    if (typed != null) {
      if (Boolean.TRUE.equals(typed.get_deleted())) {
        return LineageFacetState.PRESENT_INACTIVE;
      }
      return new LineageFacetState(true, typed);
    }
    Map<String, JobFacet> additional = jobFacets.getAdditionalProperties();
    if (additional != null && additional.containsKey(LINEAGE_FACET)) {
      JobFacet raw = additional.get(LINEAGE_FACET);
      if (raw == null) {
        return LineageFacetState.ABSENT;
      }
      if (Boolean.TRUE.equals(raw.get_deleted()) || !(raw instanceof LineageJobFacet)) {
        return LineageFacetState.PRESENT_INACTIVE;
      }
      return new LineageFacetState(true, (LineageJobFacet) raw);
    }
    return LineageFacetState.ABSENT;
  }

  /** Adds inputs, outputs and representable column lineage from a LineageJobFacet. */
  private static TranslatedParts addLegacyLineage(
      URI eventProducer,
      Job job,
      List<InputDataset> existingInputs,
      List<OutputDataset> existingOutputs,
      LineageJobFacet lineage,
      boolean columnLineageDisabled) {
    List<LineageEntry> entries = lineage.getEntries();
    if (entries == null || entries.isEmpty()) {
      return null;
    }

    OpenLineage eventOl = new OpenLineage(eventProducer);
    URI facetProducer = lineage.get_producer() != null ? lineage.get_producer() : eventProducer;
    OpenLineage facetOl = new OpenLineage(facetProducer);

    Set<DatasetIdentifier> knownInputs = new HashSet<>();
    if (existingInputs != null) {
      for (InputDataset input : existingInputs) {
        DatasetIdentifier id = DatasetIdentifier.from(input);
        if (id != null) {
          knownInputs.add(id);
        }
      }
    }

    List<OutputDataset> workingOutputs =
        existingOutputs == null ? new ArrayList<>() : new ArrayList<>(existingOutputs);
    Map<DatasetIdentifier, List<Integer>> outputIndicesByTarget = new LinkedHashMap<>();
    for (int i = 0; i < workingOutputs.size(); i++) {
      DatasetIdentifier id = DatasetIdentifier.from(workingOutputs.get(i));
      if (id != null) {
        outputIndicesByTarget.computeIfAbsent(id, unused -> new ArrayList<>()).add(i);
      }
    }

    List<InputDataset> addedInputs = new ArrayList<>();
    boolean outputsChanged = false;
    Map<DatasetIdentifier, GeneratedColumnLineage> generatedColumnLineage = new LinkedHashMap<>();

    for (LineageEntry entry : entries) {
      if (entry instanceof LineageDatasetEntry) {
        LineageDatasetEntry datasetEntry = (LineageDatasetEntry) entry;
        DatasetIdentifier target = DatasetIdentifier.from(datasetEntry);
        if (target != null && !outputIndicesByTarget.containsKey(target)) {
          OutputDataset newOutput =
              eventOl
                  .newOutputDatasetBuilder()
                  .namespace(target.namespace)
                  .name(target.name)
                  .build();
          int newIndex = workingOutputs.size();
          workingOutputs.add(newOutput);
          outputIndicesByTarget.computeIfAbsent(target, unused -> new ArrayList<>()).add(newIndex);
          outputsChanged = true;
        }

        collectLegacyInputsAndDatasetLineage(
            datasetEntry.getInputs(),
            target,
            eventOl,
            facetOl,
            knownInputs,
            addedInputs,
            generatedColumnLineage,
            columnLineageDisabled);
        if (target != null) {
          collectLegacyFieldLineage(
              datasetEntry.getFields(),
              target,
              eventOl,
              facetOl,
              knownInputs,
              addedInputs,
              generatedColumnLineage,
              columnLineageDisabled);
        }
      } else if (entry instanceof LineageJobEntry) {
        LineageJobEntry jobEntry = (LineageJobEntry) entry;
        if (isOwnJobEntry(jobEntry, job)) {
          collectLegacyInputsAndDatasetLineage(
              jobEntry.getInputs(),
              null,
              eventOl,
              facetOl,
              knownInputs,
              addedInputs,
              generatedColumnLineage,
              true);
        }
      }
    }

    if (!columnLineageDisabled) {
      for (Map.Entry<DatasetIdentifier, GeneratedColumnLineage> generated :
          generatedColumnLineage.entrySet()) {
        List<Integer> targetIndices = outputIndicesByTarget.get(generated.getKey());
        if (targetIndices != null && !targetIndices.isEmpty()) {
          outputsChanged |=
              mergeColumnLineage(
                  workingOutputs, targetIndices, generated.getValue(), eventOl, facetOl);
        }
      }
    }

    if (addedInputs.isEmpty() && !outputsChanged) {
      return null;
    }

    List<InputDataset> finalInputs;
    if (addedInputs.isEmpty()) {
      finalInputs = existingInputs;
    } else {
      finalInputs = existingInputs == null ? new ArrayList<>() : new ArrayList<>(existingInputs);
      finalInputs.addAll(addedInputs);
    }
    List<OutputDataset> finalOutputs = outputsChanged ? workingOutputs : existingOutputs;
    return new TranslatedParts(job, finalInputs, finalOutputs);
  }

  private static boolean isOwnJobEntry(LineageJobEntry entry, Job eventJob) {
    if (entry.getNamespace() == null && entry.getName() == null) {
      return true;
    }
    return Objects.equals(entry.getNamespace(), eventJob.getNamespace())
        && Objects.equals(entry.getName(), eventJob.getName());
  }

  private static void collectLegacyInputsAndDatasetLineage(
      List<LineageInput> lineageInputs,
      DatasetIdentifier target,
      OpenLineage eventOl,
      OpenLineage facetOl,
      Set<DatasetIdentifier> knownInputs,
      List<InputDataset> addedInputs,
      Map<DatasetIdentifier, GeneratedColumnLineage> generatedColumnLineage,
      boolean columnLineageDisabled) {
    if (lineageInputs == null) {
      return;
    }
    for (LineageInput input : lineageInputs) {
      if (!(input instanceof LineageDatasetInput)) {
        continue;
      }
      LineageDatasetInput datasetInput = (LineageDatasetInput) input;
      DatasetIdentifier inputId = DatasetIdentifier.from(datasetInput);
      if (inputId == null) {
        continue;
      }
      addLegacyInput(inputId, eventOl, knownInputs, addedInputs);
      if (!columnLineageDisabled && target != null && datasetInput.getField() != null) {
        generatedColumnLineage
            .computeIfAbsent(target, unused -> new GeneratedColumnLineage())
            .dataset
            .add(toLegacyInputField(facetOl, datasetInput));
      }
    }
  }

  private static void collectLegacyFieldLineage(
      LineageDatasetEntryFields fields,
      DatasetIdentifier target,
      OpenLineage eventOl,
      OpenLineage facetOl,
      Set<DatasetIdentifier> knownInputs,
      List<InputDataset> addedInputs,
      Map<DatasetIdentifier, GeneratedColumnLineage> generatedColumnLineage,
      boolean columnLineageDisabled) {
    if (fields == null || fields.getAdditionalProperties() == null) {
      return;
    }
    for (Map.Entry<String, LineageFieldEntry> fieldEntry :
        fields.getAdditionalProperties().entrySet()) {
      LineageFieldEntry fieldValue = fieldEntry.getValue();
      if (fieldValue == null || fieldValue.getInputs() == null) {
        continue;
      }
      List<LineageInput> lineageInputs = fieldValue.getInputs();
      if (!columnLineageDisabled && lineageInputs.isEmpty()) {
        generatedColumnLineage
            .computeIfAbsent(target, unused -> new GeneratedColumnLineage())
            .fields
            .computeIfAbsent(fieldEntry.getKey(), unused -> new LinkedHashSet<>());
        continue;
      }
      for (LineageInput input : lineageInputs) {
        if (!(input instanceof LineageDatasetInput)) {
          continue;
        }
        LineageDatasetInput datasetInput = (LineageDatasetInput) input;
        DatasetIdentifier inputId = DatasetIdentifier.from(datasetInput);
        if (inputId == null) {
          continue;
        }
        addLegacyInput(inputId, eventOl, knownInputs, addedInputs);
        if (!columnLineageDisabled && datasetInput.getField() != null) {
          generatedColumnLineage
              .computeIfAbsent(target, unused -> new GeneratedColumnLineage())
              .fields
              .computeIfAbsent(fieldEntry.getKey(), unused -> new LinkedHashSet<>())
              .add(toLegacyInputField(facetOl, datasetInput));
        }
      }
    }
  }

  private static void addLegacyInput(
      DatasetIdentifier identifier,
      OpenLineage eventOl,
      Set<DatasetIdentifier> knownInputs,
      List<InputDataset> addedInputs) {
    if (knownInputs.add(identifier)) {
      addedInputs.add(
          eventOl
              .newInputDatasetBuilder()
              .namespace(identifier.namespace)
              .name(identifier.name)
              .build());
    }
  }

  private static InputField toLegacyInputField(OpenLineage ol, LineageDatasetInput input) {
    OpenLineage.InputFieldBuilder builder =
        ol.newInputFieldBuilder()
            .namespace(input.getNamespace())
            .name(input.getName())
            .field(input.getField());
    if (input.getTransformations() != null) {
      builder.transformations(toLegacyTransformations(ol, input.getTransformations()));
    }
    return builder.build();
  }

  private static List<InputFieldTransformations> toLegacyTransformations(
      OpenLineage ol, List<LineageTransformation> transformations) {
    List<InputFieldTransformations> result = new ArrayList<>(transformations.size());
    for (LineageTransformation transformation : transformations) {
      if (transformation == null) {
        continue;
      }
      result.add(
          ol.newInputFieldTransformationsBuilder()
              .type(transformation.getType())
              .subtype(transformation.getSubtype())
              .description(transformation.getDescription())
              .masking(transformation.getMasking())
              .build());
    }
    return result;
  }

  /** Adds a LineageJobFacet from legacy inputs, outputs and column lineage. */
  private static TranslatedParts addModernLineage(
      URI eventProducer,
      Job job,
      List<InputDataset> existingInputs,
      List<OutputDataset> existingOutputs,
      boolean columnLineageDisabled,
      boolean backfillMissingEventInputs) {
    if (existingOutputs == null || existingOutputs.isEmpty()) {
      return null;
    }

    OpenLineage openLineage = new OpenLineage(eventProducer);
    Set<DatasetIdentifier> knownEventInputs = new HashSet<>();
    Set<LineageInput> commonInputs = new LinkedHashSet<>();
    if (existingInputs != null) {
      for (InputDataset input : existingInputs) {
        DatasetIdentifier inputId = DatasetIdentifier.from(input);
        if (inputId != null) {
          knownEventInputs.add(inputId);
          commonInputs.add(
              openLineage
                  .newLineageDatasetInputBuilder()
                  .namespace(inputId.namespace)
                  .name(inputId.name)
                  .type(LineageDatasetInput.Type.DATASET)
                  .build());
        }
      }
    }

    Set<DatasetIdentifier> uniqueTargets = new LinkedHashSet<>();
    Set<DatasetIdentifier> targetsWithColumnLineage = new HashSet<>();
    for (OutputDataset output : existingOutputs) {
      DatasetIdentifier target = DatasetIdentifier.from(output);
      if (target == null) {
        continue;
      }
      uniqueTargets.add(target);
      if (hasUsableColumnLineageData(getActiveColumnLineage(output, columnLineageDisabled))) {
        targetsWithColumnLineage.add(target);
      }
    }
    boolean singleOutput = uniqueTargets.size() == 1;

    Map<DatasetIdentifier, ModernEntryAccumulator> entriesByTarget = new LinkedHashMap<>();
    Set<DatasetIdentifier> referencedColumnInputs = new LinkedHashSet<>();
    for (OutputDataset output : existingOutputs) {
      DatasetIdentifier target = DatasetIdentifier.from(output);
      if (target == null) {
        continue;
      }
      ModernEntryAccumulator accumulator =
          entriesByTarget.computeIfAbsent(target, ModernEntryAccumulator::new);
      boolean hasCll = targetsWithColumnLineage.contains(target);
      if (!hasCll || (singleOutput && !commonInputs.isEmpty())) {
        accumulator.hasExplicitInputs = true;
        accumulator.inputs.addAll(commonInputs);
      }
      ColumnLineageDatasetFacet columnLineage =
          getActiveColumnLineage(output, columnLineageDisabled);
      if (columnLineage != null) {
        addModernColumnLineage(openLineage, accumulator, columnLineage, referencedColumnInputs);
      }
    }

    if (entriesByTarget.isEmpty()) {
      return null;
    }

    List<LineageEntry> entries = new ArrayList<>(entriesByTarget.size());
    for (ModernEntryAccumulator accumulator : entriesByTarget.values()) {
      entries.add(accumulator.build(openLineage));
    }

    LineageJobFacet lineageFacet = openLineage.newLineageJobFacet(entries);
    JobFacets updatedJobFacets =
        copyJobFacetsWithLineage(openLineage, job.getFacets(), lineageFacet);
    Job updatedJob =
        openLineage
            .newJobBuilder()
            .namespace(job.getNamespace())
            .name(job.getName())
            .facets(updatedJobFacets)
            .build();

    List<InputDataset> finalInputs = existingInputs;
    if (backfillMissingEventInputs && !referencedColumnInputs.isEmpty()) {
      List<InputDataset> addedInputs = new ArrayList<>();
      for (DatasetIdentifier referenced : referencedColumnInputs) {
        addLegacyInput(referenced, openLineage, knownEventInputs, addedInputs);
      }
      if (!addedInputs.isEmpty()) {
        finalInputs = existingInputs == null ? new ArrayList<>() : new ArrayList<>(existingInputs);
        finalInputs.addAll(addedInputs);
      }
    }

    return new TranslatedParts(updatedJob, finalInputs, existingOutputs);
  }

  private static void addModernColumnLineage(
      OpenLineage openLineage,
      ModernEntryAccumulator accumulator,
      ColumnLineageDatasetFacet columnLineage,
      Set<DatasetIdentifier> referencedColumnInputs) {
    List<InputField> datasetInputs = columnLineage.getDataset();
    if (datasetInputs != null && !datasetInputs.isEmpty()) {
      for (InputField input : datasetInputs) {
        DatasetIdentifier inputId = DatasetIdentifier.from(input);
        if (inputId == null) {
          continue;
        }
        accumulator.hasExplicitInputs = true;
        accumulator.inputs.add(toModernInputField(openLineage, input));
        referencedColumnInputs.add(inputId);
      }
    }

    ColumnLineageDatasetFacetFields fields = columnLineage.getFields();
    if (fields == null || fields.getAdditionalProperties() == null) {
      return;
    }
    for (Map.Entry<String, ColumnLineageDatasetFacetFieldsAdditional> field :
        fields.getAdditionalProperties().entrySet()) {
      ColumnLineageDatasetFacetFieldsAdditional fieldValue = field.getValue();
      if (fieldValue == null || fieldValue.getInputFields() == null) {
        continue;
      }
      List<InputField> rawInputFields = fieldValue.getInputFields();
      if (rawInputFields.isEmpty()) {
        accumulator.fields.computeIfAbsent(field.getKey(), unused -> new LinkedHashSet<>());
        continue;
      }
      for (InputField input : rawInputFields) {
        DatasetIdentifier inputId = DatasetIdentifier.from(input);
        if (inputId == null) {
          continue;
        }
        accumulator
            .fields
            .computeIfAbsent(field.getKey(), unused -> new LinkedHashSet<>())
            .add(toModernInputField(openLineage, input));
        referencedColumnInputs.add(inputId);
      }
    }
  }

  private static LineageDatasetInput toModernInputField(OpenLineage ol, InputField input) {
    OpenLineage.LineageDatasetInputBuilder builder =
        ol.newLineageDatasetInputBuilder()
            .namespace(input.getNamespace())
            .name(input.getName())
            .type(LineageDatasetInput.Type.DATASET)
            .field(input.getField());
    if (input.getTransformations() != null) {
      builder.transformations(toModernTransformations(ol, input.getTransformations()));
    }
    return builder.build();
  }

  private static List<LineageTransformation> toModernTransformations(
      OpenLineage ol, List<InputFieldTransformations> transformations) {
    List<LineageTransformation> result = new ArrayList<>(transformations.size());
    for (InputFieldTransformations transformation : transformations) {
      if (transformation == null) {
        continue;
      }
      result.add(
          ol.newLineageTransformationBuilder()
              .type(transformation.getType())
              .subtype(transformation.getSubtype())
              .description(transformation.getDescription())
              .masking(transformation.getMasking())
              .build());
    }
    return result;
  }

  private static ColumnLineageDatasetFacet getActiveColumnLineage(
      OutputDataset output, boolean columnLineageDisabled) {
    if (columnLineageDisabled || output == null || output.getFacets() == null) {
      return null;
    }
    if (isDeletedColumnLineage(output)) {
      return null;
    }
    ColumnLineageDatasetFacet typed = output.getFacets().getColumnLineage();
    if (typed != null) {
      return typed;
    }
    Map<String, DatasetFacet> additional = output.getFacets().getAdditionalProperties();
    if (additional != null) {
      DatasetFacet raw = additional.get(COLUMN_LINEAGE_FACET);
      if (raw instanceof ColumnLineageDatasetFacet) {
        return (ColumnLineageDatasetFacet) raw;
      }
    }
    return null;
  }

  private static boolean isDeletedColumnLineage(OutputDataset output) {
    if (output == null || output.getFacets() == null) {
      return false;
    }
    ColumnLineageDatasetFacet typed = output.getFacets().getColumnLineage();
    if (typed != null && Boolean.TRUE.equals(typed.get_deleted())) {
      return true;
    }
    Map<String, DatasetFacet> additional = output.getFacets().getAdditionalProperties();
    if (additional != null) {
      DatasetFacet raw = additional.get(COLUMN_LINEAGE_FACET);
      if (raw != null && Boolean.TRUE.equals(raw.get_deleted())) {
        return true;
      }
    }
    return false;
  }

  private static boolean hasOccupiedColumnLineageSlot(OutputDataset output) {
    if (isDeletedColumnLineage(output)) {
      return true;
    }
    if (output == null || output.getFacets() == null) {
      return false;
    }
    Map<String, DatasetFacet> additional = output.getFacets().getAdditionalProperties();
    if (additional == null) {
      return false;
    }
    DatasetFacet raw = additional.get(COLUMN_LINEAGE_FACET);
    return raw != null && !(raw instanceof ColumnLineageDatasetFacet);
  }

  private static boolean hasUsableColumnLineageData(ColumnLineageDatasetFacet facet) {
    if (facet == null) {
      return false;
    }
    if (facet.getDataset() != null) {
      for (InputField input : facet.getDataset()) {
        if (DatasetIdentifier.from(input) != null) {
          return true;
        }
      }
    }
    ColumnLineageDatasetFacetFields fields = facet.getFields();
    if (fields != null && fields.getAdditionalProperties() != null) {
      for (ColumnLineageDatasetFacetFieldsAdditional fieldValue :
          fields.getAdditionalProperties().values()) {
        if (fieldValue == null || fieldValue.getInputFields() == null) {
          continue;
        }
        if (fieldValue.getInputFields().isEmpty()) {
          return true;
        }
        for (InputField input : fieldValue.getInputFields()) {
          if (DatasetIdentifier.from(input) != null) {
            return true;
          }
        }
      }
    }
    return false;
  }

  private static boolean mergeColumnLineage(
      List<OutputDataset> outputs,
      List<Integer> targetIndices,
      GeneratedColumnLineage generated,
      OpenLineage eventOl,
      OpenLineage facetOl) {
    List<Integer> existingFacetOutputIndices = new ArrayList<>();
    int firstWritableIndex = -1;
    for (int idx : targetIndices) {
      OutputDataset output = outputs.get(idx);
      if (hasOccupiedColumnLineageSlot(output)) {
        continue;
      }
      if (firstWritableIndex == -1) {
        firstWritableIndex = idx;
      }
      if (getActiveColumnLineage(output, false) != null) {
        existingFacetOutputIndices.add(idx);
      }
    }

    if (existingFacetOutputIndices.isEmpty()) {
      if (firstWritableIndex == -1) {
        return false;
      }
      ColumnLineageDatasetFacet created = buildColumnLineageFacet(facetOl, generated);
      OutputDataset original = outputs.get(firstWritableIndex);
      outputs.set(firstWritableIndex, withColumnLineage(eventOl, original, created));
      return true;
    }

    Set<InputFieldKey> seenDatasetInputs = new HashSet<>();
    Map<String, Set<InputFieldKey>> seenFieldInputs = new HashMap<>();
    Map<String, Integer> fieldOwnerOutputIndex = new HashMap<>();
    for (int idx : existingFacetOutputIndices) {
      ColumnLineageDatasetFacet existing = getActiveColumnLineage(outputs.get(idx), false);
      if (existing.getDataset() != null) {
        for (InputField input : existing.getDataset()) {
          seenDatasetInputs.add(InputFieldKey.from(input));
        }
      }
      ColumnLineageDatasetFacetFields existingFields = existing.getFields();
      if (existingFields != null && existingFields.getAdditionalProperties() != null) {
        for (Map.Entry<String, ColumnLineageDatasetFacetFieldsAdditional> fieldEntry :
            existingFields.getAdditionalProperties().entrySet()) {
          fieldOwnerOutputIndex.putIfAbsent(fieldEntry.getKey(), idx);
          Set<InputFieldKey> seen =
              seenFieldInputs.computeIfAbsent(fieldEntry.getKey(), unused -> new HashSet<>());
          if (fieldEntry.getValue() != null && fieldEntry.getValue().getInputFields() != null) {
            for (InputField input : fieldEntry.getValue().getInputFields()) {
              seen.add(InputFieldKey.from(input));
            }
          }
        }
      }
    }

    int primaryOutputIdx = existingFacetOutputIndices.get(0);
    List<InputField> addedDatasetInputs = new ArrayList<>();
    for (InputField candidate : generated.dataset) {
      if (seenDatasetInputs.add(InputFieldKey.from(candidate))) {
        addedDatasetInputs.add(candidate);
      }
    }

    Map<Integer, Map<String, List<InputField>>> additionsByOutput = new LinkedHashMap<>();
    for (Map.Entry<String, Set<InputField>> fieldEntry : generated.fields.entrySet()) {
      String fieldName = fieldEntry.getKey();
      Integer ownerIdx = fieldOwnerOutputIndex.get(fieldName);
      if (ownerIdx == null) {
        additionsByOutput
            .computeIfAbsent(primaryOutputIdx, unused -> new LinkedHashMap<>())
            .put(fieldName, new ArrayList<>(fieldEntry.getValue()));
        fieldOwnerOutputIndex.put(fieldName, primaryOutputIdx);
        Set<InputFieldKey> seen =
            seenFieldInputs.computeIfAbsent(fieldName, unused -> new HashSet<>());
        for (InputField input : fieldEntry.getValue()) {
          seen.add(InputFieldKey.from(input));
        }
      } else {
        Set<InputFieldKey> seen =
            seenFieldInputs.computeIfAbsent(fieldName, unused -> new HashSet<>());
        for (InputField candidate : fieldEntry.getValue()) {
          if (seen.add(InputFieldKey.from(candidate))) {
            additionsByOutput
                .computeIfAbsent(ownerIdx, unused -> new LinkedHashMap<>())
                .computeIfAbsent(fieldName, unused -> new ArrayList<>())
                .add(candidate);
          }
        }
      }
    }

    if (addedDatasetInputs.isEmpty() && additionsByOutput.isEmpty()) {
      return false;
    }

    Set<Integer> outputsToUpdate = new LinkedHashSet<>(additionsByOutput.keySet());
    if (!addedDatasetInputs.isEmpty()) {
      outputsToUpdate.add(primaryOutputIdx);
    }

    for (int idx : outputsToUpdate) {
      OutputDataset original = outputs.get(idx);
      ColumnLineageDatasetFacet existing = getActiveColumnLineage(original, false);
      List<InputField> extraDataset =
          idx == primaryOutputIdx ? addedDatasetInputs : Collections.emptyList();
      Map<String, List<InputField>> extraFields =
          additionsByOutput.getOrDefault(idx, Collections.emptyMap());
      ColumnLineageDatasetFacet merged =
          mergeIntoExistingColumnLineage(existing, extraDataset, extraFields);
      outputs.set(idx, withColumnLineage(eventOl, original, merged));
    }
    return true;
  }

  private static ColumnLineageDatasetFacet buildColumnLineageFacet(
      OpenLineage facetOl, GeneratedColumnLineage generated) {
    ColumnLineageDatasetFacetFieldsBuilder fieldsBuilder =
        facetOl.newColumnLineageDatasetFacetFieldsBuilder();
    for (Map.Entry<String, Set<InputField>> entry : generated.fields.entrySet()) {
      fieldsBuilder.put(
          entry.getKey(),
          facetOl
              .newColumnLineageDatasetFacetFieldsAdditionalBuilder()
              .inputFields(new ArrayList<>(entry.getValue()))
              .build());
    }
    ColumnLineageDatasetFacetBuilder builder =
        facetOl.newColumnLineageDatasetFacetBuilder().fields(fieldsBuilder.build());
    if (!generated.dataset.isEmpty()) {
      builder.dataset(new ArrayList<>(generated.dataset));
    }
    return builder.build();
  }

  private static ColumnLineageDatasetFacet mergeIntoExistingColumnLineage(
      ColumnLineageDatasetFacet existing,
      List<InputField> addedDatasetInputs,
      Map<String, List<InputField>> addedFieldInputs) {
    OpenLineage ol = new OpenLineage(existing.get_producer());

    List<InputField> mergedDataset;
    if (addedDatasetInputs.isEmpty()) {
      mergedDataset = existing.getDataset();
    } else {
      mergedDataset =
          existing.getDataset() == null
              ? new ArrayList<>()
              : new ArrayList<>(existing.getDataset());
      mergedDataset.addAll(addedDatasetInputs);
    }

    ColumnLineageDatasetFacetFieldsBuilder fieldsBuilder =
        ol.newColumnLineageDatasetFacetFieldsBuilder();
    Set<String> handledFields = new HashSet<>();
    if (existing.getFields() != null && existing.getFields().getAdditionalProperties() != null) {
      for (Map.Entry<String, ColumnLineageDatasetFacetFieldsAdditional> entry :
          existing.getFields().getAdditionalProperties().entrySet()) {
        String fieldName = entry.getKey();
        ColumnLineageDatasetFacetFieldsAdditional existingField = entry.getValue();
        List<InputField> extra = addedFieldInputs.get(fieldName);
        handledFields.add(fieldName);
        if (extra == null || extra.isEmpty()) {
          fieldsBuilder.put(fieldName, existingField);
        } else {
          List<InputField> mergedInputs =
              existingField == null || existingField.getInputFields() == null
                  ? new ArrayList<>()
                  : new ArrayList<>(existingField.getInputFields());
          mergedInputs.addAll(extra);
          ColumnLineageDatasetFacetFieldsAdditionalBuilder fieldBuilder =
              ol.newColumnLineageDatasetFacetFieldsAdditionalBuilder().inputFields(mergedInputs);
          if (existingField != null) {
            fieldBuilder
                .transformationDescription(existingField.getTransformationDescription())
                .transformationType(existingField.getTransformationType());
            if (existingField.getAdditionalProperties() != null) {
              existingField.getAdditionalProperties().forEach(fieldBuilder::put);
            }
          }
          fieldsBuilder.put(fieldName, fieldBuilder.build());
        }
      }
    }
    for (Map.Entry<String, List<InputField>> entry : addedFieldInputs.entrySet()) {
      if (!handledFields.contains(entry.getKey())) {
        fieldsBuilder.put(
            entry.getKey(),
            ol.newColumnLineageDatasetFacetFieldsAdditionalBuilder()
                .inputFields(new ArrayList<>(entry.getValue()))
                .build());
      }
    }

    ColumnLineageDatasetFacetBuilder facetBuilder =
        ol.newColumnLineageDatasetFacetBuilder()
            .fields(fieldsBuilder.build())
            .dataset(mergedDataset);
    if (existing.getAdditionalProperties() != null) {
      existing.getAdditionalProperties().forEach(facetBuilder::put);
    }
    return facetBuilder.build();
  }

  private static OutputDataset withColumnLineage(
      OpenLineage eventOl, OutputDataset original, ColumnLineageDatasetFacet columnLineage) {
    DatasetFacets updatedFacets =
        copyDatasetFacetsWithColumnLineage(eventOl, original.getFacets(), columnLineage);
    return eventOl
        .newOutputDatasetBuilder()
        .namespace(original.getNamespace())
        .name(original.getName())
        .facets(updatedFacets)
        .outputFacets(original.getOutputFacets())
        .build();
  }

  private static JobFacets copyJobFacetsWithLineage(
      OpenLineage openLineage, JobFacets existing, LineageJobFacet lineage) {
    JobFacetsBuilder builder = openLineage.newJobFacetsBuilder();
    if (existing != null) {
      copyFacetProperties(existing, builder, JOB_FACET_COPIERS);
      if (existing.getAdditionalProperties() != null) {
        for (Map.Entry<String, JobFacet> entry : existing.getAdditionalProperties().entrySet()) {
          if (!LINEAGE_FACET.equals(entry.getKey())) {
            builder.put(entry.getKey(), entry.getValue());
          }
        }
      }
    }
    builder.lineage(lineage);
    return builder.build();
  }

  private static DatasetFacets copyDatasetFacetsWithColumnLineage(
      OpenLineage openLineage, DatasetFacets existing, ColumnLineageDatasetFacet columnLineage) {
    DatasetFacetsBuilder builder = openLineage.newDatasetFacetsBuilder();
    if (existing != null) {
      copyFacetProperties(existing, builder, DATASET_FACET_COPIERS);
      if (existing.getAdditionalProperties() != null) {
        for (Map.Entry<String, DatasetFacet> entry :
            existing.getAdditionalProperties().entrySet()) {
          if (!COLUMN_LINEAGE_FACET.equals(entry.getKey())) {
            builder.put(entry.getKey(), entry.getValue());
          }
        }
      }
    }
    builder.columnLineage(columnLineage);
    return builder.build();
  }

  private static List<FacetPropertyCopier> buildFacetCopiers(
      Class<?> facetsClass, Class<?> builderClass, String excludedProperty) {
    List<FacetPropertyCopier> copiers = new ArrayList<>();
    for (Method setter : builderClass.getMethods()) {
      if (setter.getParameterCount() != 1 || setter.getReturnType() != builderClass) {
        continue;
      }
      String property = setter.getName();
      if (property.equals(excludedProperty)) {
        continue;
      }
      String getterName = "get" + Character.toUpperCase(property.charAt(0)) + property.substring(1);
      try {
        Method getter = facetsClass.getMethod(getterName);
        if (getter.getReturnType().equals(setter.getParameterTypes()[0])) {
          copiers.add(new FacetPropertyCopier(getter, setter));
        }
      } catch (NoSuchMethodException ignored) {
        // Non-facet builder helper method.
      }
    }
    return Collections.unmodifiableList(copiers);
  }

  private static void copyFacetProperties(
      Object source, Object builder, List<FacetPropertyCopier> copiers) {
    for (FacetPropertyCopier copier : copiers) {
      try {
        Object value = copier.getter.invoke(source);
        if (value != null) {
          copier.setter.invoke(builder, value);
        }
      } catch (IllegalAccessException | InvocationTargetException e) {
        throw new OpenLineageClientException("Unable to copy facets during lineage translation", e);
      }
    }
  }

  private static final class FacetPropertyCopier {
    private final Method getter;
    private final Method setter;

    private FacetPropertyCopier(Method getter, Method setter) {
      this.getter = getter;
      this.setter = setter;
    }
  }

  private static final class LineageFacetState {
    private static final LineageFacetState ABSENT = new LineageFacetState(false, null);
    private static final LineageFacetState PRESENT_INACTIVE = new LineageFacetState(true, null);

    private final boolean present;
    private final LineageJobFacet activeFacet;

    private LineageFacetState(boolean present, LineageJobFacet activeFacet) {
      this.present = present;
      this.activeFacet = activeFacet;
    }
  }

  private static final class TranslatedParts {
    private final Job job;
    private final List<InputDataset> inputs;
    private final List<OutputDataset> outputs;

    private TranslatedParts(Job job, List<InputDataset> inputs, List<OutputDataset> outputs) {
      this.job = job;
      this.inputs = inputs;
      this.outputs = outputs;
    }
  }

  private static final class GeneratedColumnLineage {
    private final Set<InputField> dataset = new LinkedHashSet<>();
    private final Map<String, Set<InputField>> fields = new LinkedHashMap<>();
  }

  private static final class ModernEntryAccumulator {
    private final DatasetIdentifier target;
    private boolean hasExplicitInputs;
    private final Set<LineageInput> inputs = new LinkedHashSet<>();
    private final Map<String, Set<LineageInput>> fields = new LinkedHashMap<>();

    private ModernEntryAccumulator(DatasetIdentifier target) {
      this.target = target;
    }

    private LineageDatasetEntry build(OpenLineage openLineage) {
      OpenLineage.LineageDatasetEntryBuilder builder =
          openLineage
              .newLineageDatasetEntryBuilder()
              .namespace(target.namespace)
              .name(target.name)
              .type(LineageDatasetEntry.Type.DATASET);
      if (hasExplicitInputs) {
        builder.inputs(new ArrayList<>(inputs));
      }
      if (!fields.isEmpty()) {
        LineageDatasetEntryFieldsBuilder fieldsBuilder =
            openLineage.newLineageDatasetEntryFieldsBuilder();
        for (Map.Entry<String, Set<LineageInput>> entry : fields.entrySet()) {
          fieldsBuilder.put(
              entry.getKey(),
              openLineage
                  .newLineageFieldEntryBuilder()
                  .inputs(new ArrayList<>(entry.getValue()))
                  .build());
        }
        builder.fields(fieldsBuilder.build());
      }
      return builder.build();
    }
  }

  private static final class DatasetIdentifier {
    private final String namespace;
    private final String name;

    private DatasetIdentifier(String namespace, String name) {
      this.namespace = namespace;
      this.name = name;
    }

    private static DatasetIdentifier from(OpenLineage.Dataset dataset) {
      return dataset == null ? null : of(dataset.getNamespace(), dataset.getName());
    }

    private static DatasetIdentifier from(LineageDatasetEntry entry) {
      return entry == null ? null : of(entry.getNamespace(), entry.getName());
    }

    private static DatasetIdentifier from(LineageDatasetInput input) {
      return input == null ? null : of(input.getNamespace(), input.getName());
    }

    private static DatasetIdentifier from(InputField input) {
      return input == null ? null : of(input.getNamespace(), input.getName());
    }

    private static DatasetIdentifier of(String namespace, String name) {
      if (namespace == null || name == null) {
        return null;
      }
      return new DatasetIdentifier(namespace, name);
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof DatasetIdentifier)) {
        return false;
      }
      DatasetIdentifier that = (DatasetIdentifier) other;
      return Objects.equals(namespace, that.namespace) && Objects.equals(name, that.name);
    }

    @Override
    public int hashCode() {
      return Objects.hash(namespace, name);
    }
  }

  private static final class InputFieldKey {
    private final String namespace;
    private final String name;
    private final String field;
    private final List<TransformationKey> transformations;

    private InputFieldKey(
        String namespace, String name, String field, List<TransformationKey> transformations) {
      this.namespace = namespace;
      this.name = name;
      this.field = field;
      this.transformations = transformations;
    }

    private static InputFieldKey from(InputField input) {
      if (input == null) {
        return new InputFieldKey(null, null, null, Collections.emptyList());
      }
      List<TransformationKey> keys = Collections.emptyList();
      if (input.getTransformations() != null && !input.getTransformations().isEmpty()) {
        keys = new ArrayList<>(input.getTransformations().size());
        for (InputFieldTransformations transformation : input.getTransformations()) {
          if (transformation != null) {
            keys.add(TransformationKey.from(transformation));
          }
        }
      }
      return new InputFieldKey(input.getNamespace(), input.getName(), input.getField(), keys);
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof InputFieldKey)) {
        return false;
      }
      InputFieldKey that = (InputFieldKey) other;
      return Objects.equals(namespace, that.namespace)
          && Objects.equals(name, that.name)
          && Objects.equals(field, that.field)
          && Objects.equals(transformations, that.transformations);
    }

    @Override
    public int hashCode() {
      return Objects.hash(namespace, name, field, transformations);
    }
  }

  private static final class TransformationKey {
    private final String type;
    private final String subtype;
    private final String description;
    private final Boolean masking;

    private TransformationKey(String type, String subtype, String description, Boolean masking) {
      this.type = type;
      this.subtype = subtype;
      this.description = description;
      this.masking = masking;
    }

    private static TransformationKey from(InputFieldTransformations transformation) {
      return new TransformationKey(
          transformation.getType(),
          transformation.getSubtype(),
          transformation.getDescription(),
          transformation.getMasking());
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof TransformationKey)) {
        return false;
      }
      TransformationKey that = (TransformationKey) other;
      return Objects.equals(type, that.type)
          && Objects.equals(subtype, that.subtype)
          && Objects.equals(description, that.description)
          && Objects.equals(masking, that.masking);
    }

    @Override
    public int hashCode() {
      return Objects.hash(type, subtype, description, masking);
    }
  }
}
