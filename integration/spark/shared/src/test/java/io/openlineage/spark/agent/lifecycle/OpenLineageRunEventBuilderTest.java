/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.JobFacetsBuilder;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.OpenLineage.RunFacet;
import io.openlineage.client.OpenLineage.RunFacetsBuilder;
import io.openlineage.client.circuitBreaker.TimeoutCircuitBreakerConfig;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.facets.DebugRunFacet;
import io.openlineage.spark.agent.lifecycle.plan.catalog.CatalogUtils;
import io.openlineage.spark.agent.lifecycle.plan.column.CheckpointColumnLineage;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageUtils;
import io.openlineage.spark.api.Checkpoint;
import io.openlineage.spark.api.CustomFacetBuilder;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.OpenLineageEventHandlerFactory;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark.api.TimeoutConfig;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import lombok.SneakyThrows;
import org.apache.spark.SparkContext;
import org.apache.spark.scheduler.ActiveJob;
import org.apache.spark.scheduler.Stage;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import scala.PartialFunction;
import scala.collection.JavaConverters;

class OpenLineageRunEventBuilderTest {

  public static final String DEBUG = "debug";
  private static final String WORKING_FACET = "working";
  private static final String NAMESPACE = "ns";
  SparkSession session = mock(SparkSession.class);
  OpenLineageContext openLineageContext;
  SparkOpenLineageConfig config = mock(SparkOpenLineageConfig.class, RETURNS_DEEP_STUBS);
  TimeoutCircuitBreakerConfig circuitBreakerConfig = mock(TimeoutCircuitBreakerConfig.class);
  OpenLineageEventHandlerFactory openLineageEventHandlerFactory =
      mock(OpenLineageEventHandlerFactory.class);
  OpenLineageRunEventContext runEventContext = mock(OpenLineageRunEventContext.class);
  OpenLineage openLineage;

  PartialFunction<Object, List<InputDataset>> timeoutInputDatasetBuilder =
      new PartialFunction<Object, List<InputDataset>>() {
        @Override
        @SneakyThrows
        public List<InputDataset> apply(Object v1) {
          Thread.sleep(600L);
          return Collections.emptyList();
        }

        @Override
        public boolean isDefinedAt(Object x) {
          return true;
        }
      };

  @BeforeEach
  public void beforeEach() {
    openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
    SparkContext sparkContext = mock(SparkContext.class);
    when(session.sparkContext()).thenReturn(sparkContext);
    openLineageContext =
        OpenLineageContext.builder()
            .sparkSession(session)
            .sparkContext(sparkContext)
            .openLineage(openLineage)
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(config)
            .build();
    when(runEventContext.getJobFacetsBuilder())
        .thenReturn(
            new JobFacetsBuilder().sql(openLineage.newSQLJobFacet("SELECT * FROM table", "spark")));
    when(runEventContext.getRunFacetsBuilder()).thenReturn(new RunFacetsBuilder());
    when(runEventContext.getRunEventBuilder()).thenReturn(openLineage.newRunEventBuilder());
    when(runEventContext.getJobBuilder()).thenReturn(openLineage.newJobBuilder());
    when(runEventContext.getApplicationParentRunFacet())
        .thenReturn(
            openLineage.newParentRunFacet(
                openLineage.newParentRunFacetRun(UUID.randomUUID(), null),
                openLineage.newParentRunFacetJob(NAMESPACE, "jobName", null),
                openLineage.newParentRunFacetRoot(
                    openLineage.newRootRun(UUID.randomUUID(), null),
                    openLineage.newRootJob(NAMESPACE, "rootJobName", null))));
    when(runEventContext.loadNodes(anyMap(), anyMap()))
        .thenReturn(Collections.singletonList(mock(SparkListenerSQLExecutionEnd.class)));
    when(config.getCircuitBreaker()).thenReturn(circuitBreakerConfig);
    when(circuitBreakerConfig.getTimeout()).thenReturn(Optional.of(Duration.ofMillis(1000)));
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.singletonList(timeoutInputDatasetBuilder));
  }

  @Test
  void testBuildRunEventWithDatasetTimeout() {
    when(config.getTimeoutConfig()).thenReturn(new TimeoutConfig(50, 100));
    RunEvent event =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
            .buildRun(runEventContext);

    assertThat(event.getRun().getFacets().getAdditionalProperties()).containsKey(DEBUG);

    DebugRunFacet facet =
        (DebugRunFacet) event.getRun().getFacets().getAdditionalProperties().get(DEBUG);

    // assert job facets are present
    assertThat(event.getJob().getFacets().getSql()).isNotNull();

    // other facets like run facets should be present
    assertThat(event.getRun().getFacets().getParent()).isNotNull();

    // test that the debug facet contains the timeout message
    assertThat(facet.getLogs().get(0)).startsWith("Incomplete lineage:");
  }

  @Test
  void testBuildRunEventWithFacetsTimeout() {
    when(config.getTimeoutConfig()).thenReturn(new TimeoutConfig(null, 50));
    RunEvent event =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
            .buildRun(runEventContext);

    assertThat(event.getRun().getFacets().getAdditionalProperties()).containsKey(DEBUG);

    DebugRunFacet facet =
        (DebugRunFacet) event.getRun().getFacets().getAdditionalProperties().get(DEBUG);

    // assert job facets is not null -> built before timeout
    assertThat(event.getJob().getFacets().getSql()).isNotNull();

    // parent shall be null
    assertThat(event.getRun().getFacets().getParent()).isNull();

    // test that the debug facet contains the timeout message
    assertThat(facet.getLogs().get(0)).startsWith("Incomplete lineage:");
  }

  /**
   * A checkpoint built from a checkpoint whose column lineage timed out misses that column lineage
   * too, even if its own capture doesn't time out, so it must be marked incomplete as well.
   */
  @Test
  void testCheckpointBuiltFromIncompleteCheckpointIsIncomplete() {
    when(config.getFacetsConfig().getEffectiveDisabledFacets()).thenReturn(new String[0]);
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.emptyList());
    // set while building the input datasets, when an incomplete checkpoint is read
    openLineageContext.getLineageRunStatus().setReadIncompleteCheckpoint(true);

    Optional<Checkpoint> checkpoint =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
            .buildCheckpoint(mock(SparkListenerSQLExecutionEnd.class), checkpointedQuery());

    assertThat(checkpoint).hasValueSatisfying(c -> assertThat(c.isIncomplete()).isTrue());
  }

  @Test
  void testCheckpointColumnLineageIsNotCapturedWhenFacetIsDisabled() {
    when(config.getFacetsConfig().getEffectiveDisabledFacets())
        .thenReturn(new String[] {"columnLineage"});
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.emptyList());
    openLineageContext.getLineageRunStatus().setReadIncompleteCheckpoint(true);

    try (MockedStatic<ColumnLevelLineageUtils> columnLineage =
        mockStatic(ColumnLevelLineageUtils.class)) {
      Optional<Checkpoint> checkpoint =
          new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
              .buildCheckpoint(mock(SparkListenerSQLExecutionEnd.class), checkpointedQuery());

      columnLineage.verify(
          () -> ColumnLevelLineageUtils.buildCheckpointColumnLineage(any(), any(), any()), never());
      assertThat(checkpoint)
          .hasValueSatisfying(
              c -> {
                assertThat(c.getColumnLineage()).isSameAs(CheckpointColumnLineage.empty());
                assertThat(c.isIncomplete()).as("nothing reads the column lineage").isFalse();
              });
    }
  }

  private static QueryExecution checkpointedQuery() {
    QueryExecution queryExecution = mock(QueryExecution.class, RETURNS_DEEP_STUBS);
    when(queryExecution.analyzed().schema()).thenReturn(new StructType());
    return queryExecution;
  }

  @Test
  void testEvictJobRemovesActiveJobAndStages() {
    OpenLineageRunEventBuilder builder =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory);
    ActiveJob activeJob = mock(ActiveJob.class);
    Stage finalStage = mock(Stage.class);
    Stage parentStage = mock(Stage.class);
    when(activeJob.jobId()).thenReturn(7);
    when(activeJob.finalStage()).thenReturn(finalStage);
    when(finalStage.id()).thenReturn(70);
    when(parentStage.id()).thenReturn(71);
    when(finalStage.parents())
        .thenReturn(
            JavaConverters.asScalaBufferConverter(Collections.singletonList(parentStage))
                .asScala()
                .toList());

    builder.registerJob(activeJob);

    assertThat(builder.getRetainedJobCount()).isOne();
    assertThat(builder.getRetainedStageCount()).isEqualTo(2);

    builder.evictJob(7);

    assertThat(builder.getRetainedJobCount()).isZero();
    assertThat(builder.getRetainedStageCount()).isZero();
  }

  @ParameterizedTest
  @ValueSource(classes = {IllegalStateException.class, NoSuchMethodError.class})
  void testFailingFacetBuildersDoNotDropEvent(Class<? extends Throwable> failure) {
    when(circuitBreakerConfig.getTimeout()).thenReturn(Optional.empty());
    Supplier<Throwable> thrower = () -> newThrowable(failure);
    PartialFunction<Object, List<InputDataset>> inputDatasetBuilder =
        new PartialFunction<Object, List<InputDataset>>() {
          @Override
          public List<InputDataset> apply(Object v1) {
            return Collections.singletonList(
                openLineage.newInputDatasetBuilder().namespace(NAMESPACE).name("table").build());
          }

          @Override
          public boolean isDefinedAt(Object x) {
            return true;
          }
        };
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.singletonList(inputDatasetBuilder));
    PartialFunction<Object, List<OutputDataset>> outputDatasetBuilder =
        new PartialFunction<Object, List<OutputDataset>>() {
          @Override
          public List<OutputDataset> apply(Object v1) {
            return Collections.singletonList(
                openLineage
                    .newOutputDatasetBuilder()
                    .namespace(NAMESPACE)
                    .name("output")
                    .facets(openLineage.newDatasetFacetsBuilder().build())
                    .build());
          }

          @Override
          public boolean isDefinedAt(Object x) {
            return true;
          }
        };
    when(openLineageEventHandlerFactory.createOutputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.singletonList(outputDatasetBuilder));
    doReturn(Collections.singletonList(failingFacetBuilder(thrower)))
        .when(openLineageEventHandlerFactory)
        .createDatasetFacetBuilders(openLineageContext);
    doReturn(Collections.singletonList(failingFacetBuilder(thrower)))
        .when(openLineageEventHandlerFactory)
        .createInputDatasetFacetBuilders(openLineageContext);
    doReturn(Collections.singletonList(failingFacetBuilder(thrower)))
        .when(openLineageEventHandlerFactory)
        .createOutputDatasetFacetBuilders(openLineageContext);
    doReturn(Collections.singletonList(failingFacetBuilder(thrower)))
        .when(openLineageEventHandlerFactory)
        .createJobFacetBuilders(openLineageContext);
    doReturn(
            Arrays.asList(
                failingFacetBuilder(thrower),
                new CustomFacetBuilder<Object, RunFacet>() {
                  @Override
                  public boolean isDefinedAt(Object x) {
                    return true;
                  }

                  @Override
                  protected void build(
                      Object event, BiConsumer<String, ? super RunFacet> consumer) {
                    consumer.accept(WORKING_FACET, openLineage.newRunFacet());
                  }
                }))
        .when(openLineageEventHandlerFactory)
        .createRunFacetBuilders(openLineageContext);

    RunEvent event =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
            .buildRun(runEventContext);

    assertThat(event.getInputs()).hasSize(1);
    assertThat(event.getOutputs()).hasSize(1);
    assertThat(event.getJob().getFacets().getSql()).isNotNull();
    assertThat(event.getRun().getFacets().getParent()).isNotNull();
    assertThat(event.getRun().getFacets().getAdditionalProperties()).containsKey(WORKING_FACET);
  }

  @Test
  void testFacetBuildersAreSkippedAfterInterruption() {
    when(circuitBreakerConfig.getTimeout()).thenReturn(Optional.empty());
    doReturn(
            Arrays.asList(
                failingFacetBuilder(
                    () -> {
                      Thread.currentThread().interrupt();
                      return new IllegalStateException("interrupted");
                    }),
                new CustomFacetBuilder<Object, RunFacet>() {
                  @Override
                  public boolean isDefinedAt(Object x) {
                    return true;
                  }

                  @Override
                  protected void build(
                      Object event, BiConsumer<String, ? super RunFacet> consumer) {
                    consumer.accept(WORKING_FACET, openLineage.newRunFacet());
                  }
                }))
        .when(openLineageEventHandlerFactory)
        .createRunFacetBuilders(openLineageContext);

    RunEvent event;
    try {
      event =
          new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory)
              .buildRun(runEventContext);
    } finally {
      Thread.interrupted();
    }

    assertThat(event.getRun().getFacets().getAdditionalProperties())
        .doesNotContainKey(WORKING_FACET);
  }

  @Test
  void testVirtualMachineErrorFromFacetBuilderIsNotSwallowed() {
    when(circuitBreakerConfig.getTimeout()).thenReturn(Optional.empty());
    doReturn(Collections.singletonList(failingFacetBuilder(StackOverflowError::new)))
        .when(openLineageEventHandlerFactory)
        .createJobFacetBuilders(openLineageContext);

    OpenLineageRunEventBuilder builder =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory);

    assertThatThrownBy(() -> builder.buildRun(runEventContext))
        .isInstanceOf(StackOverflowError.class);
  }

  @Test
  void testBuildRunRecordsInputAndOutputDatasetExecutionTime() {
    when(circuitBreakerConfig.getTimeout()).thenReturn(Optional.empty());
    MockClock clock = new MockClock();
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    OpenLineageContext timedContext =
        OpenLineageContext.builder()
            .sparkSession(session)
            .sparkContext(session.sparkContext())
            .openLineage(openLineage)
            .meterRegistry(meterRegistry)
            .openLineageConfig(config)
            .build();
    PartialFunction<Object, List<InputDataset>> timedInputBuilder =
        new PartialFunction<Object, List<InputDataset>>() {
          @Override
          public List<InputDataset> apply(Object v1) {
            clock.add(Duration.ofMillis(50));
            return Collections.emptyList();
          }

          @Override
          public boolean isDefinedAt(Object x) {
            return true;
          }
        };
    PartialFunction<Object, List<OutputDataset>> timedOutputBuilder =
        new PartialFunction<Object, List<OutputDataset>>() {
          @Override
          public List<OutputDataset> apply(Object v1) {
            clock.add(Duration.ofMillis(30));
            return Collections.emptyList();
          }

          @Override
          public boolean isDefinedAt(Object x) {
            return true;
          }
        };
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(timedContext))
        .thenReturn(Collections.singletonList(timedInputBuilder));
    when(openLineageEventHandlerFactory.createOutputDatasetBuilder(timedContext))
        .thenReturn(Collections.singletonList(timedOutputBuilder));

    new OpenLineageRunEventBuilder(timedContext, openLineageEventHandlerFactory)
        .buildRun(runEventContext);

    Timer inputTimer = meterRegistry.find("openlineage.spark.dataset.input.execution.time").timer();
    Timer outputTimer =
        meterRegistry.find("openlineage.spark.dataset.output.execution.time").timer();
    assertThat(inputTimer).isNotNull();
    assertThat(inputTimer.count()).isEqualTo(1L);
    assertThat(inputTimer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(50.0);
    assertThat(outputTimer).isNotNull();
    assertThat(outputTimer.count()).isEqualTo(1L);
    assertThat(outputTimer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(30.0);
  }

  @Test
  void testCatalogLoadsAreSharedWithinEachEventAndRefreshedBetweenEvents() throws Exception {
    TableCatalog catalog = mock(TableCatalog.class);
    Identifier identifier = Identifier.of(new String[] {"namespace"}, "table");
    Table table = mock(Table.class);
    when(catalog.loadTable(identifier)).thenReturn(table);

    PartialFunction<Object, List<InputDataset>> inputBuilder =
        new PartialFunction<Object, List<InputDataset>>() {
          @Override
          @SneakyThrows
          public List<InputDataset> apply(Object ignored) {
            CatalogUtils.loadTable(openLineageContext, catalog, identifier);
            return Collections.emptyList();
          }

          @Override
          public boolean isDefinedAt(Object ignored) {
            return true;
          }
        };
    PartialFunction<Object, List<OutputDataset>> outputBuilder =
        new PartialFunction<Object, List<OutputDataset>>() {
          @Override
          @SneakyThrows
          public List<OutputDataset> apply(Object ignored) {
            CatalogUtils.loadTable(openLineageContext, catalog, identifier);
            return Collections.emptyList();
          }

          @Override
          public boolean isDefinedAt(Object ignored) {
            return true;
          }
        };
    when(openLineageEventHandlerFactory.createInputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.singletonList(inputBuilder));
    when(openLineageEventHandlerFactory.createOutputDatasetBuilder(openLineageContext))
        .thenReturn(Collections.singletonList(outputBuilder));

    OpenLineageRunEventBuilder builder =
        new OpenLineageRunEventBuilder(openLineageContext, openLineageEventHandlerFactory);
    builder.buildRun(runEventContext);
    builder.buildRun(runEventContext);

    verify(catalog, times(2)).loadTable(identifier);
  }

  @SneakyThrows
  private static Throwable newThrowable(Class<? extends Throwable> type) {
    return type.getConstructor(String.class).newInstance("simulated");
  }

  private static <F> CustomFacetBuilder<Object, F> failingFacetBuilder(
      Supplier<? extends Throwable> failure) {
    return new CustomFacetBuilder<Object, F>() {
      @Override
      public boolean isDefinedAt(Object x) {
        return true;
      }

      @Override
      @SneakyThrows
      protected void build(Object event, BiConsumer<String, ? super F> consumer) {
        throw failure.get();
      }
    };
  }
}
