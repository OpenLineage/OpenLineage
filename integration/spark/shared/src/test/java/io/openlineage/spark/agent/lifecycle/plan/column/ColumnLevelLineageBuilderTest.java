/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFields;
import io.openlineage.client.dataset.DatasetConfig;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ColumnLevelLineageBuilderTest {

  private static final String TABLE_A = "tableA";
  private static final String INPUT_A = "inputA";
  private static final String DB = "db";
  OpenLineageContext context = mock(OpenLineageContext.class);
  OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
  OpenLineage.SchemaDatasetFacet schema =
      openLineage.newSchemaDatasetFacet(
          Arrays.asList(
              openLineage.newSchemaDatasetFacetFieldsBuilder().name("a").type("int").build(),
              openLineage.newSchemaDatasetFacetFieldsBuilder().name("b").type("int").build()));
  ColumnLevelLineageBuilder builder = new ColumnLevelLineageBuilder(schema, context);

  ExprId rootExprId = mock(ExprId.class);
  ExprId childExprId = mock(ExprId.class);
  ExprId grandChildExprId1 = mock(ExprId.class);
  ExprId grandChildExprId2 = mock(ExprId.class);

  @BeforeEach
  void setup() {
    when(context.getOpenLineage()).thenReturn(openLineage);
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDatasetLineageEnabled(true);
    when(context.getOpenLineageConfig()).thenReturn(config);
  }

  @Test
  void testEmptyOutput() {
    assertTrue(builder.getInputsUsedFor("non-existing-output").isEmpty());
  }

  @Test
  void testSingleInputSingleOutput() {
    DatasetIdentifier di = new DatasetIdentifier("t", DB);
    builder.addOutput(rootExprId, "a");
    builder.addInput(rootExprId, di, INPUT_A);

    List<TransformedInput> inputs = builder.getInputsUsedFor("a");

    assertTrue(builder.hasOutputs());
    assertEquals(1, inputs.size());
    assertEquals(INPUT_A, inputs.get(0).getName());
    assertEquals(di, inputs.get(0).getDatasetIdentifier());
  }

  @Test
  void testMultipleOutputs() {
    DatasetIdentifier di = new DatasetIdentifier("t", DB);
    builder.addOutput(rootExprId, "a");
    builder.addOutput(rootExprId, "b");
    builder.addInput(rootExprId, di, INPUT_A);

    assertEquals(1, builder.getInputsUsedFor("a").size());
    assertEquals(1, builder.getInputsUsedFor("b").size());
  }

  @Test
  void testMultipleInputsAndSingleOutputWithNestedExpressions() {
    DatasetIdentifier di1 = new DatasetIdentifier("t1", DB);
    DatasetIdentifier di2 = new DatasetIdentifier("t2", DB);

    builder.addOutput(rootExprId, "a");
    builder.addDependency(rootExprId, childExprId, "");
    builder.addDependency(childExprId, grandChildExprId1, "");
    builder.addDependency(childExprId, grandChildExprId2, "");
    builder.addInput(grandChildExprId1, di1, "input1");
    builder.addInput(grandChildExprId1, di2, "input2");

    List<TransformedInput> inputs = builder.getInputsUsedFor("a");

    assertTrue(builder.hasOutputs());
    assertEquals(2, inputs.size());
    assertEquals("input1", inputs.get(1).getName());
    assertEquals("input2", inputs.get(0).getName());
    assertEquals(di1, inputs.get(1).getDatasetIdentifier());
    assertEquals(di2, inputs.get(0).getDatasetIdentifier());
  }

  @Test
  void testNestedDependencyKeepsTransformation() {
    // an aggregated column that reaches its input through an attribute passed on unchanged, like
    // a column of the second child of a UNION below an Aggregate
    DatasetIdentifier di = new DatasetIdentifier("t", DB);
    builder.addOutput(rootExprId, "a");
    builder.addDependency(rootExprId, childExprId, "", TransformationInfo.aggregation());
    builder.addDependency(childExprId, grandChildExprId1, "", TransformationInfo.identity());
    builder.addInput(grandChildExprId1, di, INPUT_A);

    List<TransformedInput> inputs = builder.getInputsUsedFor("a");

    assertEquals(1, inputs.size());
    assertEquals(
        TransformationInfo.Subtypes.AGGREGATION,
        inputs.get(0).getTransformationInfo().getSubType());
  }

  @Test
  void testNestedDatasetDependencyKeepsTransformation() {
    DatasetIdentifier di = new DatasetIdentifier("t", DB);
    builder.addDatasetDependency(childExprId, "");
    builder.addDependency(
        childExprId,
        grandChildExprId1,
        "",
        TransformationInfo.indirect(TransformationInfo.Subtypes.GROUP_BY));
    builder.addDependency(grandChildExprId1, grandChildExprId2, "", TransformationInfo.identity());
    builder.addInput(grandChildExprId2, di, INPUT_A);

    List<OpenLineage.InputField> datasetDependencies = builder.buildDatasetDependencies(true).get();

    assertEquals(1, datasetDependencies.size());
    assertEquals(INPUT_A, datasetDependencies.get(0).getField());
    assertEquals(1, datasetDependencies.get(0).getTransformations().size());
    assertEquals("INDIRECT", datasetDependencies.get(0).getTransformations().get(0).getType());
    assertEquals("GROUP_BY", datasetDependencies.get(0).getTransformations().get(0).getSubtype());
  }

  @Test
  void testCycledExpressionDependency() {
    builder.addOutput(rootExprId, "a");
    builder.addDependency(rootExprId, childExprId, "");
    builder.addDependency(childExprId, rootExprId, ""); // cycle that should not happen

    List<TransformedInput> inputs = builder.getInputsUsedFor("a");
    assertEquals(0, inputs.size());
  }

  @Test
  void testDistinctDescriptionsToSameExprIdAreBothPreserved() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    ColumnLevelLineageBuilder descBuilder = new ColumnLevelLineageBuilder(schema, context);

    ExprId unionOut = ExprId.apply(10);
    ExprId branch1 = ExprId.apply(11);
    ExprId branch2 = ExprId.apply(12);
    ExprId srcA = ExprId.apply(13);
    DatasetIdentifier di = new DatasetIdentifier("t", DB);

    descBuilder.addOutput(unionOut, "a");
    descBuilder.addInput(srcA, di, "a");
    descBuilder.addDependency(
        unionOut,
        branch1,
        "a",
        TransformationInfo.identity(""),
        ExpressionTemplate.ref(branch1, "a"));
    descBuilder.addDependency(
        unionOut,
        branch2,
        "a",
        TransformationInfo.identity(""),
        ExpressionTemplate.ref(branch2, "a"));
    descBuilder.addDependency(
        branch1,
        srcA,
        "(t.a + 1)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(srcA, "t.a"),
                new ExpressionTemplate.Text(" + 1)"))));
    descBuilder.addDependency(
        branch2,
        srcA,
        "(t.a * 2)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(srcA, "t.a"),
                new ExpressionTemplate.Text(" * 2)"))));

    List<TransformedInput> inputs = descBuilder.getInputsUsedFor("a");
    assertThat(inputs)
        .extracting(i -> i.getTransformationInfo().getDescription())
        .containsExactlyInAnyOrder("(t.a + 1)", "(t.a * 2)");
  }

  @Test
  void testTwoNodeIndirectCycleWithDescriptionsTerminatesAndKeepsSiblingInput() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    ColumnLevelLineageBuilder descBuilder = new ColumnLevelLineageBuilder(schema, context);

    ExprId x = ExprId.apply(20);
    ExprId y = ExprId.apply(21);
    ExprId leaf = ExprId.apply(22);
    DatasetIdentifier di = new DatasetIdentifier("t", DB);

    descBuilder.addOutput(x, "a");
    descBuilder.addInput(leaf, di, "leaf");
    descBuilder.addDependency(
        x,
        y,
        "(y + 1)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(y, "y"),
                new ExpressionTemplate.Text(" + 1)"))));
    descBuilder.addDependency(
        y,
        x,
        "(x + 2)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(x, "x"),
                new ExpressionTemplate.Text(" + 2)"))));
    descBuilder.addDependency(
        y,
        leaf,
        "(leaf + 3)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(leaf, "leaf"),
                new ExpressionTemplate.Text(" + 3)"))));

    List<TransformedInput> inputs = descBuilder.getInputsUsedFor("a");
    assertThat(inputs)
        .extracting(i -> i.getTransformationInfo().getDescription())
        .containsExactly("((leaf + 3) + 1)");
  }

  @Test
  void testThreeNodeIndirectCycleWithDescriptionsTerminates() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    ColumnLevelLineageBuilder descBuilder = new ColumnLevelLineageBuilder(schema, context);

    ExprId x = ExprId.apply(30);
    ExprId y = ExprId.apply(31);
    ExprId z = ExprId.apply(32);

    descBuilder.addOutput(x, "a");
    descBuilder.addDependency(
        x,
        y,
        "(y + 1)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(y, "y"),
                new ExpressionTemplate.Text(" + 1)"))));
    descBuilder.addDependency(
        y,
        z,
        "(z + 2)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(z, "z"),
                new ExpressionTemplate.Text(" + 2)"))));
    descBuilder.addDependency(
        z,
        x,
        "(x + 3)",
        TransformationInfo.transformation(""),
        ExpressionTemplate.of(
            Arrays.asList(
                new ExpressionTemplate.Text("("),
                new ExpressionTemplate.Ref(x, "x"),
                new ExpressionTemplate.Text(" + 3)"))));

    assertThat(descBuilder.getInputsUsedFor("a")).isEmpty();
  }

  @Test
  void testDepth14DiamondDagTerminatesWithBoundedOutput() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    ColumnLevelLineageBuilder descBuilder = new ColumnLevelLineageBuilder(schema, context);

    int depth = 14;
    ExprId[] nodes = new ExprId[depth + 1];
    for (int i = 0; i <= depth; i++) {
      nodes[i] = ExprId.apply(100 + i);
    }
    descBuilder.addOutput(nodes[0], "a");
    descBuilder.addInput(nodes[depth], new DatasetIdentifier("t", DB), "x");
    for (int i = 0; i < depth; i++) {
      ExprId next = nodes[i + 1];
      ExpressionTemplate tpl =
          ExpressionTemplate.of(
              Arrays.asList(
                  new ExpressionTemplate.Text("("),
                  new ExpressionTemplate.Ref(next, "v" + (i + 1)),
                  new ExpressionTemplate.Text(" + "),
                  new ExpressionTemplate.Ref(next, "v" + (i + 1)),
                  new ExpressionTemplate.Text(")")));
      descBuilder.addDependency(
          nodes[i],
          next,
          "(v" + (i + 1) + " + v" + (i + 1) + ")",
          TransformationInfo.transformation(""),
          tpl);
    }

    List<TransformedInput> inputs = descBuilder.getInputsUsedFor("a");
    assertThat(inputs).isNotEmpty();
    assertThat(inputs)
        .allSatisfy(
            in ->
                assertThat(in.getTransformationInfo().getDescription().length())
                    .isLessThanOrEqualTo(ExpressionTemplate.MAX_RENDERED_LENGTH));
  }

  @Test
  void testBfsStateLimitStillResolvesReachableInputWithDescriptionsEnabled() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    ColumnLevelLineageBuilder descBuilder = new ColumnLevelLineageBuilder(schema, context);

    // 18 diamond layers produce 2^18 = 262,144 distinct non-cyclic paths (> MAX_BFS_STATES = 100k)
    // using only 72 edges, so BFS hits MAX_BFS_STATES before reaching the leaf input.
    int layers = 18;
    ExprId[][] layerNodes = new ExprId[layers][2];
    long nextId = 10_000L;
    for (int i = 0; i < layers; i++) {
      layerNodes[i][0] = ExprId.apply(nextId++);
      layerNodes[i][1] = ExprId.apply(nextId++);
    }
    ExprId root = ExprId.apply(nextId++);
    ExprId leaf = ExprId.apply(nextId);

    String srcCol = "src_col";
    descBuilder.addOutput(root, "a");
    descBuilder.addInput(leaf, new DatasetIdentifier("t", DB), srcCol);

    for (int b = 0; b < 2; b++) {
      ExprId target = layerNodes[0][b];
      descBuilder.addDependency(
          root,
          target,
          "r" + b,
          TransformationInfo.transformation(""),
          ExpressionTemplate.of(
              Arrays.asList(
                  new ExpressionTemplate.Text("("),
                  new ExpressionTemplate.Ref(target, "r" + b),
                  new ExpressionTemplate.Text("+" + b + ")"))));
    }
    for (int i = 0; i < layers - 1; i++) {
      for (int from = 0; from < 2; from++) {
        for (int to = 0; to < 2; to++) {
          ExprId target = layerNodes[i + 1][to];
          descBuilder.addDependency(
              layerNodes[i][from],
              target,
              "n" + i + "_" + to,
              TransformationInfo.transformation(""),
              ExpressionTemplate.of(
                  Arrays.asList(
                      new ExpressionTemplate.Text("("),
                      new ExpressionTemplate.Ref(target, "n" + i + "_" + to),
                      new ExpressionTemplate.Text("+" + to + ")"))));
        }
      }
    }
    descBuilder.addDependency(
        layerNodes[layers - 1][0],
        leaf,
        "leaf",
        TransformationInfo.aggregation(""),
        ExpressionTemplate.ref(leaf, srcCol));

    List<TransformedInput> inputs = descBuilder.getInputsUsedFor("a");
    assertThat(inputs).extracting(TransformedInput::getName).contains(srcCol);
    assertThat(inputs)
        .anyMatch(
            in ->
                srcCol.equals(in.getName())
                    && TransformationInfo.Subtypes.AGGREGATION.equals(
                        in.getTransformationInfo().getSubType()));
  }

  @Test
  void testBfsStateLimitStillResolvesReachableInputWithDescriptionsDisabled() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(false);
    ColumnLevelLineageBuilder noDescBuilder = new ColumnLevelLineageBuilder(schema, context);

    // 100,005 depth-1 nodes exceed MAX_BFS_STATES (100,000) before BFS expands depth 2.
    int fanOut = 100_005;
    ExprId root = ExprId.apply(1L);
    ExprId leaf = ExprId.apply(2L);
    ExprId tail = ExprId.apply(10_000L + fanOut - 1);
    String srcCol = "src_col";

    noDescBuilder.addOutput(root, "a");
    noDescBuilder.addInput(leaf, new DatasetIdentifier("t", DB), srcCol);
    for (int i = 0; i < fanOut; i++) {
      noDescBuilder.addDependency(
          root, ExprId.apply(10_000L + i), "", TransformationInfo.identity());
    }
    noDescBuilder.addDependency(tail, leaf, "", TransformationInfo.aggregation());

    List<TransformedInput> inputs = noDescBuilder.getInputsUsedFor("a");
    assertThat(inputs).extracting(TransformedInput::getName).containsExactly(srcCol);
    assertThat(inputs.get(0).getTransformationInfo().getSubType())
        .isEqualTo(TransformationInfo.Subtypes.AGGREGATION);
  }

  @Test
  void testBfsStateLimitPreservesDistinctMetadataForSameExprId() {
    SparkOpenLineageConfig config = context.getOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(false);
    ColumnLevelLineageBuilder noDescBuilder = new ColumnLevelLineageBuilder(schema, context);

    // 100,005 depth-1 nodes exceed MAX_BFS_STATES (100,000) before BFS expands depth 2.
    // Both a queued shared node (covering queue initialization) and a post-limit tail branch
    // (covering fallback expansion) reach the same leaf with distinct metadata.
    int fanOut = 100_005;
    ExprId root = ExprId.apply(1L);
    ExprId shared = ExprId.apply(2L);
    ExprId leafQueueInit = ExprId.apply(3L);
    ExprId leafFallback = ExprId.apply(4L);
    ExprId tailAgg = ExprId.apply(10_000L + fanOut - 2);
    ExprId tailMasked = ExprId.apply(10_000L + fanOut - 1);

    noDescBuilder.addOutput(root, "a");
    noDescBuilder.addInput(leafQueueInit, new DatasetIdentifier("t", DB), "queued_col");
    noDescBuilder.addInput(leafFallback, new DatasetIdentifier("t", DB), "fallback_col");

    // Two distinct edges to shared added early so both enter dependentInputs before MAX_BFS_STATES
    noDescBuilder.addDependency(root, shared, "", TransformationInfo.aggregation());
    noDescBuilder.addDependency(root, shared, "", TransformationInfo.transformation(true));
    noDescBuilder.addDependency(shared, leafQueueInit, "", TransformationInfo.identity());

    for (int i = 0; i < fanOut; i++) {
      noDescBuilder.addDependency(
          root, ExprId.apply(10_000L + i), "", TransformationInfo.identity());
    }
    noDescBuilder.addDependency(tailAgg, leafFallback, "", TransformationInfo.aggregation());
    noDescBuilder.addDependency(
        tailMasked, leafFallback, "", TransformationInfo.transformation(true));

    List<TransformedInput> inputs = noDescBuilder.getInputsUsedFor("a");

    assertThat(inputs)
        .filteredOn(in -> "queued_col".equals(in.getName()))
        .extracting(
            in -> in.getTransformationInfo().getSubType(),
            in -> in.getTransformationInfo().getMasking())
        .containsExactlyInAnyOrder(
            org.assertj.core.groups.Tuple.tuple(TransformationInfo.Subtypes.AGGREGATION, false),
            org.assertj.core.groups.Tuple.tuple(TransformationInfo.Subtypes.TRANSFORMATION, true));
    assertThat(inputs)
        .filteredOn(in -> "fallback_col".equals(in.getName()))
        .extracting(
            in -> in.getTransformationInfo().getSubType(),
            in -> in.getTransformationInfo().getMasking())
        .containsExactlyInAnyOrder(
            org.assertj.core.groups.Tuple.tuple(TransformationInfo.Subtypes.AGGREGATION, false),
            org.assertj.core.groups.Tuple.tuple(TransformationInfo.Subtypes.TRANSFORMATION, true));
  }

  @Test
  void testBuildFields() {
    DatasetIdentifier diA = new DatasetIdentifier(TABLE_A, DB);
    DatasetIdentifier diB = new DatasetIdentifier("tableB", DB);

    builder.addOutput(rootExprId, "a");
    builder.addInput(rootExprId, diA, INPUT_A);
    builder.addInput(rootExprId, diB, "inputB");

    List<OpenLineage.InputField> facetFields =
        builder.buildFields(true).getAdditionalProperties().get("a").getInputFields();

    assertEquals(2, facetFields.size());

    assertEquals(DB, facetFields.get(0).getNamespace());
    assertEquals("tableB", facetFields.get(0).getName());
    assertEquals("inputB", facetFields.get(0).getField());

    assertEquals(DB, facetFields.get(1).getNamespace());
    assertEquals(TABLE_A, facetFields.get(1).getName());
    assertEquals(INPUT_A, facetFields.get(1).getField());
  }

  @Test
  void testBuildFieldsWithEmptyInputs() {
    builder.addOutput(rootExprId, "a");
    builder.addDependency(rootExprId, childExprId, "");

    // no inputs
    assertEquals(0, builder.buildFields(true).getAdditionalProperties().size());
  }

  @Test
  void testBuildFieldsWithDuplicatedInputs() {
    DatasetIdentifier di = new DatasetIdentifier(TABLE_A, DB);

    builder.addOutput(rootExprId, "a");
    builder.addInput(rootExprId, di, INPUT_A);
    builder.addInput(childExprId, di, INPUT_A); // the same input with different exprId
    builder.addDependency(rootExprId, childExprId, "");

    List<OpenLineage.InputField> facetFields =
        builder.buildFields(true).getAdditionalProperties().get("a").getInputFields();

    assertEquals(1, facetFields.size());
  }

  @Test
  void testGetOutputExprIdByFieldName() {
    ExprId exprId = mock(ExprId.class);
    builder.addOutput(exprId, "a");

    assertEquals(exprId, builder.getOutputExprIdByFieldName("a").get());
  }

  @Test
  void testAddInputDoesNotAddDuplicates() {
    ExprId exprId = mock(ExprId.class);
    DatasetIdentifier identifier = mock(DatasetIdentifier.class);

    builder.addInput(exprId, identifier, "a");
    builder.addInput(exprId, identifier, "a");

    assertEquals(1, builder.getInputs().get(exprId).size());
  }

  @Test
  void testAddInputAppliesDatasetTrimmingLogic() {
    ExprId exprId = mock(ExprId.class);
    DatasetIdentifier identifier = new DatasetIdentifier("/tmp/key=value", "namespace");

    context.getOpenLineageConfig().setDatasetConfig(new DatasetConfig());
    builder.addInput(exprId, identifier, "a");

    Optional<Input> input = builder.getInputs().get(exprId).stream().findFirst();
    assertThat(input).get().extracting("datasetIdentifier").extracting("name").isEqualTo("/tmp");
  }

  @ParameterizedTest
  @CsvSource({
    "100,100,true", // should return non-empty fields
    "100,1000,true", // should return non-empty fields
    "2000,2000,false", // should not break things as well
    "10000,10000,false" // should not break things as well
  })
  void testCartesianDependencyPerformance(
      String outputSize, String inputSize, String shouldContainFields) {
    Random r = new Random();
    OpenLineage.SchemaDatasetFacet outputSchema =
        openLineage.newSchemaDatasetFacet(
            IntStream.range(1, Integer.parseInt(outputSize) + 1)
                .boxed()
                .map(
                    i ->
                        openLineage
                            .newSchemaDatasetFacetFieldsBuilder()
                            .name("output_" + i)
                            .type("int")
                            .build())
                .collect(Collectors.toList()));
    ColumnLevelLineageBuilder builder = new ColumnLevelLineageBuilder(outputSchema, context);

    List<ExprId> outputExprIds = new ArrayList<>();
    outputSchema.getFields().stream()
        .forEach(
            f -> {
              ExprId exprId = ExprId.apply(r.nextLong());
              outputExprIds.add(exprId);
              builder.addOutput(exprId, f.getName());
            });

    // add 1000 input fields
    DatasetIdentifier di = new DatasetIdentifier("input", "ns");
    List<ExprId> inputExprIds = new ArrayList<>();
    IntStream.range(
            1, Integer.parseInt(inputSize) + 1) // to prevent dataset dependency from being called
        .boxed()
        .forEach(
            fieldIndex -> {
              ExprId exprId = ExprId.apply(r.nextLong());
              builder.addInput(exprId, di, "input_" + fieldIndex);
              inputExprIds.add(exprId);
            });

    // add 100 million expr dependencies
    IntStream.range(0, Integer.parseInt(outputSize))
        .boxed()
        .forEach(
            outputFieldIndex -> {
              // for each input field add input -> inputs can be repeated
              IntStream.range(
                      0,
                      Integer.parseInt(
                          inputSize)) // to prevent dataset dependency from being called
                  .boxed()
                  .forEach(
                      inputFieldIndex -> {
                        builder.addDependency(
                            outputExprIds.get(outputFieldIndex),
                            inputExprIds.get(inputFieldIndex),
                            "");
                      });
            });

    // building facet should work
    ColumnLineageDatasetFacetFields fields = builder.buildFields(false);
    if (Boolean.parseBoolean(shouldContainFields)) {
      assertThat(fields.getAdditionalProperties().size()).isEqualTo(Integer.parseInt(outputSize));
    }
  }
}
