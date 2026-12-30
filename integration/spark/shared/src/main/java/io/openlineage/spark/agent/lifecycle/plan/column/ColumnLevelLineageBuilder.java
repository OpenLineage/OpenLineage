/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static io.openlineage.client.utils.SnowflakeUtils.stripQuotes;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFields;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsAdditionalBuilder;
import io.openlineage.client.OpenLineage.SchemaDatasetFacetFields;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.util.DatasetReducerUtils;
import io.openlineage.spark.api.ColumnLineageConfig;
import io.openlineage.spark.api.DatasetIdentifierResolver;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.sql.ColumnMeta;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.jetbrains.annotations.NotNull;

/**
 * Builder class used to store information required to build {@link
 * ColumnLineageDatasetFacetFields}. Single instance of the class is passed when traversing logical
 * plan. It stores input fields, output fields and dependencies between the expressions in {@link
 * org.apache.spark.sql.catalyst.plans.logical.LogicalPlan}. Dependency between expressions are used
 * to identify inputs used to evaluate specific output field.
 */
@Slf4j
public class ColumnLevelLineageBuilder {

  private static final Integer COMPUTED_DEPENDENCY_HARD_LIMIT = 1000000;
  private static final Integer RETURNED_INPUT_FIELD_LIMIT = 100000;
  private static final int MAX_BFS_STATES = 100000;

  private Map<ExprId, Set<Dependency>> exprDependencies = new HashMap<>();
  private List<DatasetDependency> datasetDependencies = new LinkedList<>();
  @Getter private Map<ExprId, Set<Input>> inputs = new HashMap<>();
  private Map<OpenLineage.SchemaDatasetFacetFields, ExprId> outputs = new HashMap<>();
  private Map<ColumnMeta, ExprId> externalExpressionMappings = new HashMap<>();
  private final OpenLineage.SchemaDatasetFacet schema;
  private final OpenLineageContext context;

  private final Map<ExprId, Dependency> commonDependencies = new HashMap<>();

  private int dependenciesAdded;
  private Boolean descriptionsEnabled;

  public ColumnLevelLineageBuilder(
      @NonNull final OpenLineage.SchemaDatasetFacet schema,
      @NonNull final OpenLineageContext context) {
    this.schema = schema;
    this.context = context;
  }

  /**
   * Adds input field.
   *
   * @param exprId
   * @param datasetIdentifier
   * @param attributeName
   */
  public void addInput(ExprId exprId, DatasetIdentifier datasetIdentifier, String attributeName) {
    inputs.computeIfAbsent(exprId, k -> new HashSet<>());
    inputs
        .get(exprId)
        .add(
            new Input(
                // named like the input datasets, which SparkDatasetBuilder resolves the same way
                DatasetReducerUtils.trimDatasetIdentifier(
                    context, DatasetIdentifierResolver.resolve(context, datasetIdentifier)),
                attributeName));
  }

  /**
   * Adds output field.
   *
   * @param exprId
   * @param attributeName
   */
  public void addOutput(ExprId exprId, String attributeName) {
    schema.getFields().stream()
        .filter(field -> stripQuotes(field.getName()).equals(stripQuotes(attributeName)))
        .findAny()
        .ifPresent(field -> outputs.putIfAbsent(field, exprId));
  }

  /**
   * Add dependency between outputExprId expression and inputExprId expression. Evaluation of
   * outputExprId requires inputExprId.
   *
   * @param outputExprId
   * @param inputExprId
   */
  public void addDependency(
      ExprId outputExprId, ExprId inputExprId, String outputExpressionString) {
    addDependency(outputExprId, inputExprId, outputExpressionString, TransformationInfo.identity());
  }

  public void addDependency(
      ExprId outputExprId,
      ExprId inputExprId,
      String outputExpressionString,
      TransformationInfo transformationInfo) {
    addDependency(outputExprId, inputExprId, outputExpressionString, transformationInfo, null);
  }

  public void addDependency(
      ExprId outputExprId,
      ExprId inputExprId,
      String outputExpressionString,
      TransformationInfo transformationInfo,
      ExpressionTemplate template) {
    if (dependenciesAdded > COMPUTED_DEPENDENCY_HARD_LIMIT) {
      // do nothing -> hard limit of allowed dependencies reached
      return;
    }

    if (outputExprId.equals(inputExprId)) {
      // no expression should have direct dependency on itself
      return;
    }
    dependenciesAdded++;

    boolean descriptionsEnabled = isDescriptionsEnabled();
    String outputExpression = descriptionsEnabled ? outputExpressionString : "";
    ExpressionTemplate effectiveTemplate = descriptionsEnabled ? template : null;
    TransformationInfo transformation =
        descriptionsEnabled && effectiveTemplate == null
            ? transformationInfo
            : transformationInfo.withDescription("");

    // Dependency instances are shared between outputs to keep memory usage down. The cached
    // instance can only be reused when the description-carrying fields match as well, otherwise
    // an output would be attributed the description of an unrelated expression.
    Dependency dependency = commonDependencies.get(inputExprId);

    if (dependency == null
        || !transformation.equals(dependency.getTransformationInfo())
        || !outputExpression.equals(dependency.getOutputExpression())
        || !Objects.equals(effectiveTemplate, dependency.getTemplate())) {
      dependency = new Dependency(inputExprId, outputExpression, transformation, effectiveTemplate);
      commonDependencies.put(inputExprId, dependency);
    }

    exprDependencies.computeIfAbsent(outputExprId, k -> new HashSet<>()).add(dependency);
  }

  /**
   * Resolved on first use rather than in the constructor, because callers are allowed to adjust the
   * config after the builder has been created. {@code addDependency} is called once per expression
   * dependency - up to {@link #COMPUTED_DEPENDENCY_HARD_LIMIT} times - so this must not walk the
   * config on every call.
   */
  public boolean isDescriptionsEnabled() {
    if (descriptionsEnabled == null) {
      descriptionsEnabled =
          Optional.ofNullable(context.getOpenLineageConfig())
              .map(SparkOpenLineageConfig::getColumnLineageConfig)
              .map(ColumnLineageConfig::getDescriptionsEnabled)
              .orElse(false);
    }
    return descriptionsEnabled;
  }

  public void addDatasetDependency(ExprId outputExprId, String outputExpression) {
    addDatasetDependency(outputExprId, outputExpression, null);
  }

  public void addDatasetDependency(
      ExprId outputExprId, String outputExpression, ExpressionTemplate template) {
    if (isDescriptionsEnabled()) {
      datasetDependencies.add(new DatasetDependency(outputExprId, outputExpression, template));
    } else {
      datasetDependencies.add(new DatasetDependency(outputExprId, "", null));
    }
  }

  public boolean hasOutputs() {
    return !outputs.isEmpty();
  }

  public Optional<ExprId> getOutputExprIdByFieldName(String field) {
    return outputs.keySet().stream()
        .filter(fields -> stripQuotes(fields.getName()).equals(stripQuotes(field)))
        .findAny()
        .map(f -> outputs.get(f));
  }

  public Optional<String> getOutputExpressionByExprId(ExprId exprId) {
    return Optional.ofNullable(exprDependencies.get(exprId))
        .flatMap(dependencies -> dependencies.stream().findFirst())
        .map(Dependency::getOutputExpression);
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    ObjectMapper mapper = OpenLineageClientUtils.newObjectMapper();
    try {
      sb.append("Inputs: ")
          .append(mapper.writeValueAsString(inputs))
          .append(System.lineSeparator());
      sb.append("Dependencies: ")
          .append(
              mapper.writeValueAsString(
                  exprDependencies.entrySet().stream()
                      .collect(
                          Collectors.toMap(
                              Map.Entry::getKey,
                              e -> e.toString())) // need to call toString method explicitly
                  ))
          .append(System.lineSeparator());

      sb.append("Outputs: ")
          .append(
              mapper.writeValueAsString(
                  outputs.entrySet().stream()
                      .collect(
                          Collectors.toMap(
                              Map.Entry::getKey,
                              e -> e.toString())) // need to call toString method explicitly
                  ))
          .append(System.lineSeparator());
    } catch (JsonProcessingException e) {
      sb.append("Unable to serialize: ").append(e.toString());
    }

    return sb.toString();
  }

  /**
   * Builds {@link ColumnLineageDatasetFacetFields} to be included in dataset facet.
   *
   * @return
   */
  public ColumnLineageDatasetFacetFields buildFields(boolean datasetLineageEnabled) {
    OpenLineage.ColumnLineageDatasetFacetFieldsBuilder fieldsBuilder =
        context.getOpenLineage().newColumnLineageDatasetFacetFieldsBuilder();

    List<TransformedInput> datasetDependencyInputs =
        datasetLineageEnabled ? Collections.emptyList() : datasetDependencyInputs();

    if (dependenciesAdded >= COMPUTED_DEPENDENCY_HARD_LIMIT) {
      log.warn(
          "Field dependency amount exceeded allowed hard limit of {}. Returning empty column lineage.",
          COMPUTED_DEPENDENCY_HARD_LIMIT);
      return fieldsBuilder.build();
    }

    List<Pair<SchemaDatasetFacetFields, List<TransformedInput>>> collected =
        schema.getFields().stream()
            .map(field -> Pair.of(field, getInputsUsedFor(field.getName())))
            .filter(pair -> !pair.getRight().isEmpty())
            .collect(Collectors.toList());

    Integer fieldsDependencies =
        collected.stream().map(Pair::getRight).map(List::size).reduce(0, Integer::sum);

    if (fieldsDependencies > RETURNED_INPUT_FIELD_LIMIT) {
      // don't return input fields
      log.warn(
          "Amount of input fields exceeds {}. Returning empty column lineage.",
          RETURNED_INPUT_FIELD_LIMIT);
      return fieldsBuilder.build();
    }

    ColumnLineageDatasetFacetFieldsAdditionalBuilder additionalBuilder =
        context.getOpenLineage().newColumnLineageDatasetFacetFieldsAdditionalBuilder();

    collected.stream()
        .map(
            pair ->
                Pair.of(pair.getLeft(), facetInputFields(pair.getRight(), datasetDependencyInputs)))
        .forEach(
            pair ->
                fieldsBuilder.put(
                    pair.getLeft().getName(),
                    additionalBuilder.inputFields(pair.getRight()).build()));

    return fieldsBuilder.build();
  }

  private List<OpenLineage.InputField> facetInputFields(
      List<TransformedInput> inputFields, List<TransformedInput> datasetDependencyInputs) {
    Map<Input, List<TransformedInput>> combinedInputs = new HashMap<>();
    inputFields.stream()
        .forEach(e -> combinedInputs.computeIfAbsent(e.getInput(), k -> new LinkedList<>()).add(e));
    datasetDependencyInputs.stream()
        .forEach(e -> combinedInputs.computeIfAbsent(e.getInput(), k -> new LinkedList<>()).add(e));

    return combinedInputs.entrySet().stream()
        .map(
            field ->
                new OpenLineage.InputFieldBuilder()
                    .namespace(field.getKey().getDatasetIdentifier().getNamespace())
                    .name(field.getKey().getDatasetIdentifier().getName())
                    .field(field.getKey().getFieldName())
                    .transformations(
                        field.getValue().stream()
                            .map(TransformedInput::getTransformationInfo)
                            .map(TransformationInfo::toInputFieldsTransformations)
                            .collect(Collectors.toList()))
                    .build())
        .collect(Collectors.toList());
  }

  List<TransformedInput> getInputsUsedFor(String outputName) {
    Optional<OpenLineage.SchemaDatasetFacetFields> outputField =
        schema.getFields().stream()
            .filter(field -> field.getName().equalsIgnoreCase(outputName))
            .findAny();
    if (!outputField.isPresent() || !outputs.containsKey(outputField.get())) {
      return Collections.emptyList();
    }

    ExprId outputExprId = outputs.get(outputField.get());
    String outputExpressionString = isDescriptionsEnabled() ? outputName : "";
    return getInputsUsedFor(outputExprId, outputExpressionString, false, null);
  }

  @NotNull
  private List<TransformedInput> getInputsUsedFor(
      ExprId outputExprId,
      String outputExpressionString,
      boolean isDatasetDependency,
      ExpressionTemplate explicitRootTemplate) {
    List<TransformedInput> collect =
        findDependentInputs(
                outputExprId, outputExpressionString, isDatasetDependency, explicitRootTemplate)
            .stream()
            .filter(dependency -> inputs.containsKey(dependency.getExprId()))
            .flatMap(
                dependency -> {
                  TransformationInfo info = dependency.getRenderedTransformationInfo();
                  return inputs.get(dependency.getExprId()).stream()
                      .map(e -> new TransformedInput(e, info));
                })
            .distinct()
            .collect(Collectors.toList());
    return collect;
  }

  private List<Dependency> findDependentInputs(
      ExprId outputExprId,
      String outputExpressionString,
      boolean isDatasetDependency,
      ExpressionTemplate explicitRootTemplate) {
    boolean descEnabled = isDescriptionsEnabled();
    ExpressionTemplate rootTemplate = null;
    if (descEnabled) {
      if (explicitRootTemplate != null) {
        rootTemplate = explicitRootTemplate;
      } else if (!outputExpressionString.isEmpty()) {
        rootTemplate =
            isDatasetDependency
                ? ExpressionTemplate.literal(outputExpressionString)
                : ExpressionTemplate.ref(outputExprId, outputExpressionString);
      }
    }
    Dependency root =
        new Dependency(
            outputExprId,
            outputExpressionString,
            TransformationInfo.identity(descEnabled ? "" : outputExpressionString),
            rootTemplate);

    Set<Dependency> dependentInputs = new HashSet<>();
    dependentInputs.add(root);

    List<SearchState> frontier =
        Collections.singletonList(new SearchState(root, new VisitedPath(outputExprId, null)));
    int expandedStates = 1;
    boolean limitReached = false;
    while (!frontier.isEmpty() && !limitReached) {
      List<SearchState> next = new ArrayList<>();
      for (SearchState state : frontier) {
        Set<Dependency> children = exprDependencies.get(state.dependency.getExprId());
        if (children == null) {
          continue;
        }
        for (Dependency inner : children) {
          // Per-path cycle detection prevents indirect cycles (e.g. x -> y -> x) without
          // dropping distinct non-cyclic paths that reach the same ExprId.
          if (state.visitedPath.contains(inner.getExprId())) {
            continue;
          }
          Dependency merged = state.dependency.merge(inner, false);
          if (merged.getTransformationInfo() != null && dependentInputs.add(merged)) {
            expandedStates++;
            if (expandedStates >= MAX_BFS_STATES) {
              log.warn(
                  "Column lineage BFS state limit ({}) reached for output expression {}.",
                  MAX_BFS_STATES,
                  outputExprId);
              limitReached = true;
              break;
            }
            next.add(
                new SearchState(merged, new VisitedPath(inner.getExprId(), state.visitedPath)));
          }
        }
        if (limitReached) {
          break;
        }
      }
      frontier = next;
    }

    if (limitReached) {
      // Stop expanding templates/descriptions after MAX_BFS_STATES, but finish reachability
      // deduplicated by (ExprId, type, subType, masking) so neither reachable fields nor distinct
      // transformation metadata are dropped.
      Set<MetadataKey> visitedStates = new HashSet<>();
      Deque<Dependency> remaining = new ArrayDeque<>();
      for (Dependency dep : dependentInputs) {
        TransformationInfo info = dep.getTransformationInfo();
        if (info == null) {
          continue;
        }
        if (visitedStates.add(MetadataKey.of(dep.getExprId(), info))) {
          remaining.add(dep);
        }
      }
      while (!remaining.isEmpty()) {
        Dependency current = remaining.poll();
        Set<Dependency> children = exprDependencies.get(current.getExprId());
        if (children == null) {
          continue;
        }
        for (Dependency inner : children) {
          if (inner.getTransformationInfo() == null) {
            continue;
          }
          ExprId nextId = inner.getExprId();
          TransformationInfo mergedInfo =
              current.getTransformationInfo() != null
                  ? current
                      .getTransformationInfo()
                      .merge(inner.getTransformationInfo(), (a, b) -> "")
                  : inner.getTransformationInfo().withDescription("");
          if (mergedInfo == null) {
            continue;
          }
          if (!visitedStates.add(MetadataKey.of(nextId, mergedInfo))) {
            continue;
          }
          Dependency nextDep = new Dependency(nextId, "", mergedInfo, null);
          dependentInputs.add(nextDep);
          remaining.add(nextDep);
        }
      }
    }

    return new ArrayList<>(dependentInputs);
  }

  private static final class MetadataKey {
    private final ExprId exprId;
    private final TransformationInfo.Types type;
    private final TransformationInfo.Subtypes subType;
    private final Boolean masking;

    private MetadataKey(
        ExprId exprId,
        TransformationInfo.Types type,
        TransformationInfo.Subtypes subType,
        Boolean masking) {
      this.exprId = exprId;
      this.type = type;
      this.subType = subType;
      this.masking = masking;
    }

    static MetadataKey of(ExprId exprId, TransformationInfo info) {
      return new MetadataKey(exprId, info.getType(), info.getSubType(), info.getMasking());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      MetadataKey that = (MetadataKey) o;
      return Objects.equals(exprId, that.exprId)
          && type == that.type
          && subType == that.subType
          && Objects.equals(masking, that.masking);
    }

    @Override
    public int hashCode() {
      return Objects.hash(exprId, type, subType, masking);
    }
  }

  private static final class SearchState {
    private final Dependency dependency;
    private final VisitedPath visitedPath;

    private SearchState(Dependency dependency, VisitedPath visitedPath) {
      this.dependency = dependency;
      this.visitedPath = visitedPath;
    }
  }

  private static final class VisitedPath {
    private final ExprId exprId;
    private final VisitedPath parent;

    private VisitedPath(ExprId exprId, VisitedPath parent) {
      this.exprId = exprId;
      this.parent = parent;
    }

    boolean contains(ExprId target) {
      for (VisitedPath node = this; node != null; node = node.parent) {
        if (node.exprId.equals(target)) {
          return true;
        }
      }
      return false;
    }
  }

  public void addExternalMapping(ColumnMeta meta, ExprId exprid) {
    externalExpressionMappings.putIfAbsent(meta, exprid);
  }

  public ExprId getMapping(ColumnMeta columnMeta) {
    return externalExpressionMappings.get(columnMeta);
  }

  public Optional<List<OpenLineage.InputField>> buildDatasetDependencies(
      boolean datasetLineageEnabled) {
    if (datasetLineageEnabled) {
      List<OpenLineage.InputField> result =
          facetInputFields(Collections.emptyList(), datasetDependencyInputs());
      return result.isEmpty() ? Optional.empty() : Optional.of(result);
    } else {
      return Optional.empty();
    }
  }

  private List<TransformedInput> datasetDependencyInputs() {
    return datasetDependencies.stream()
        .flatMap(
            e ->
                getInputsUsedFor(e.getExprId(), e.getOutputExpression(), true, e.getTemplate())
                    .stream())
        .distinct()
        .collect(Collectors.toList());
  }
}
