/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.Environment;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.circuitBreaker.CircuitBreaker;
import io.openlineage.spark.agent.filters.EventFilterUtils;
import io.openlineage.spark.agent.lifecycle.CheckpointExecution;
import io.openlineage.spark.agent.lifecycle.ContextFactory;
import io.openlineage.spark.agent.lifecycle.ExecutionContext;
import io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper;
import io.openlineage.spark.agent.lifecycle.StaticExecutionContextFactory;
import io.openlineage.spark.agent.lifecycle.plan.InsertIntoHadoopFsRelationVisitor;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.Checkpoint;
import io.openlineage.spark.api.CheckpointContext;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.rdd.RDDOperationScope;
import org.apache.spark.scheduler.JobFailed;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.scheduler.SparkListenerApplicationStart;
import org.apache.spark.scheduler.SparkListenerJobEnd;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.SparkListenerUnpersistRDD;
import org.apache.spark.scheduler.StageInfo;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation$;
import org.apache.spark.sql.catalyst.plans.logical.Command;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.SQLExecution;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.SparkPlanInfo;
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;
import org.apache.spark.storage.RDDInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import scala.Option;

class OpenLineageSparkListenerTest {

  SparkSession sparkSession = mock(SparkSession.class);
  SparkContext sparkContext = mock(SparkContext.class);
  EventEmitter emitter = mock(EventEmitter.class);
  QueryExecution qe = mock(QueryExecution.class);
  SparkPlan plan = mock(SparkPlan.class);
  SparkConf sparkConf = new SparkConf();

  OpenLineageContext olContext;

  @BeforeEach
  void setup() {
    when(sparkSession.sparkContext()).thenReturn(sparkContext);
    when(sparkContext.appName()).thenReturn("appName");
    when(sparkContext.applicationId()).thenReturn("application_123_234");
    when(sparkContext.getConf()).thenReturn(new SparkConf());
    when(plan.sparkContext()).thenReturn(sparkContext);
    when(plan.nodeName()).thenReturn("execute");

    when(emitter.getJobNamespace()).thenReturn("ns_name");
    when(emitter.getParentJobName()).thenReturn(Optional.of("parent_name"));
    when(emitter.getParentJobNamespace()).thenReturn(Optional.of("parent_namespace"));
    when(emitter.getParentRunId())
        .thenReturn(Optional.of(UUID.fromString("8d99e33e-2a1c-4254-9600-18f23435fc3b")));
    when(emitter.getApplicationRunId())
        .thenReturn(UUID.fromString("8d99e33e-bbbb-cccc-dddd-18f2343aaaaa"));
    when(emitter.getApplicationJobName()).thenReturn("test_rdd");

    SparkOpenLineageConfig openLineageConfig = new SparkOpenLineageConfig();
    olContext =
        OpenLineageContext.builder()
            .sparkSession(sparkSession)
            .sparkContext(sparkSession.sparkContext())
            .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
            .queryExecution(qe)
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(openLineageConfig)
            .sparkExtensionVisitorWrapper(
                new SparkOpenLineageExtensionVisitorWrapper(openLineageConfig))
            .build();
  }

  @AfterEach
  public void teardown() throws Exception {
    OpenLineageSparkListener.resetDefaultFactoryForTests();
    JobMetricsHolder.getInstance().cleanUpAll();
  }

  @Test
  void testSqlEventWithJobEventEmitsOnce() {
    LogicalPlan query = UnresolvedRelation$.MODULE$.apply(TableIdentifier.apply("tableName"));

    when(qe.optimizedPlan())
        .thenReturn(
            new InsertIntoHadoopFsRelationCommand(
                new Path("file:///tmp/dir"),
                null,
                false,
                ScalaConversionUtils.asScalaSeqEmpty(),
                Option.empty(),
                null,
                ScalaConversionUtils.asScalaMapEmpty(),
                query,
                SaveMode.Overwrite,
                Option.empty(),
                Option.empty(),
                ScalaConversionUtils.<String>asScalaSeqEmpty()));

    when(qe.executedPlan()).thenReturn(plan);

    olContext
        .getOutputDatasetQueryPlanVisitors()
        .add(new InsertIntoHadoopFsRelationVisitor(olContext));
    ExecutionContext executionContext =
        new StaticExecutionContextFactory(
                emitter, new SimpleMeterRegistry(), new SparkOpenLineageConfig())
            .createSparkSQLExecutionContext(1L, emitter, qe, olContext);

    SparkListenerSQLExecutionStart event = mock(SparkListenerSQLExecutionStart.class);
    when(event.sparkPlanInfo())
        .thenReturn(
            new SparkPlanInfo(
                "name",
                "string",
                ScalaConversionUtils.asScalaSeqEmpty(),
                ScalaConversionUtils.asScalaMapEmpty(),
                ScalaConversionUtils.asScalaSeqEmpty()));
    when(event.executionId()).thenReturn(1L);
    try (MockedStatic<EventFilterUtils> utils = mockStatic(EventFilterUtils.class)) {
      utils.when(() -> EventFilterUtils.isDisabled(olContext, event)).thenReturn(false);
      executionContext.start(event);
    }

    ArgumentCaptor<OpenLineage.RunEvent> lineageEvent =
        ArgumentCaptor.forClass(OpenLineage.RunEvent.class);

    verify(emitter, times(1)).emit(lineageEvent.capture());
  }

  @Test
  void testOpenLineageDisableDisablesExecution() throws URISyntaxException {
    try (MockedStatic mocked = mockStatic(Environment.class)) {
      when(Environment.getEnvironmentVariable("OPENLINEAGE_DISABLED")).thenReturn("true");

      ContextFactory contextFactory = mock(ContextFactory.class);
      when(contextFactory.getMeterRegistry()).thenReturn(new SimpleMeterRegistry());

      OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
      listener.skipInitializationForTests(contextFactory);

      listener.onApplicationStart(mock(SparkListenerApplicationStart.class));
      listener.onApplicationEnd(mock(SparkListenerApplicationEnd.class));
      listener.onJobStart(mock(SparkListenerJobStart.class));
      listener.onJobEnd(mock(SparkListenerJobEnd.class));
      listener.onTaskEnd(mock(SparkListenerTaskEnd.class));
      listener.onOtherEvent(mock(SparkListenerSQLExecutionStart.class));
      listener.onOtherEvent(mock(SparkListenerSQLExecutionEnd.class));

      verify(contextFactory, never()).createSparkApplicationExecutionContext(sparkContext);
      verify(contextFactory, never()).createSparkSQLExecutionContext(anyLong());
    }
  }

  // Disabled bcz of no such method in Spark 4.x:
  // org.apache.spark.sql.SparkSession org.apache.spark.sql.execution.QueryExecution.sparkSession()
  @Test
  void testApplicationStartEvent() {
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(
        new StaticExecutionContextFactory(
            emitter, new SimpleMeterRegistry(), new SparkOpenLineageConfig()));
    SparkListenerApplicationStart event = mock(SparkListenerApplicationStart.class);

    listener.onApplicationStart(event);

    ArgumentCaptor<OpenLineage.RunEvent> lineageEvent =
        ArgumentCaptor.forClass(OpenLineage.RunEvent.class);

    verify(emitter, times(1)).emit(lineageEvent.capture());
  }

  @Test
  void testApplicationEndEvent() {
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(
        new StaticExecutionContextFactory(
            emitter, new SimpleMeterRegistry(), new SparkOpenLineageConfig()));
    SparkListenerApplicationEnd event = mock(SparkListenerApplicationEnd.class);

    listener.onApplicationEnd(event);

    ArgumentCaptor<OpenLineage.RunEvent> lineageEvent =
        ArgumentCaptor.forClass(OpenLineage.RunEvent.class);

    verify(emitter, times(1)).emit(lineageEvent.capture());
    // close emitter after session is stopped
    verify(emitter, times(1)).close();
  }

  @Test
  void testCheckSparkApplicationEventsAreEmitted() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(
        new StaticExecutionContextFactory(emitter, meterRegistry, new SparkOpenLineageConfig()));

    SparkListenerApplicationStart startEvent = mock(SparkListenerApplicationStart.class);
    SparkListenerApplicationEnd endEvent = mock(SparkListenerApplicationEnd.class);

    listener.onApplicationStart(startEvent);
    listener.onApplicationEnd(endEvent);

    assertThat(meterRegistry.counter("openlineage.spark.event.app.start").count()).isEqualTo(1.0);
    assertThat(meterRegistry.counter("openlineage.spark.event.app.end").count()).isEqualTo(1.0);
  }

  @Test
  void testJobEndWithoutContextCleansMetrics() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    ContextFactory contextFactory = mock(ContextFactory.class);
    when(contextFactory.getMeterRegistry()).thenReturn(meterRegistry);
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    SparkListenerJobEnd jobEnd = mock(SparkListenerJobEnd.class);
    when(jobEnd.jobId()).thenReturn(61);
    JobMetricsHolder holder = JobMetricsHolder.getInstance();
    holder.addJobStages(61, Collections.singleton(610));

    listener.onJobEnd(jobEnd);

    assertThat(holder.getJobStagesSize()).isZero();
    assertThat(holder.getStageMetricsSize()).isZero();
    assertThat(holder.getJobMetricsSize()).isZero();
  }

  @Test
  void testUnpersistRddDropsCheckpointLineage() {
    CheckpointContext checkpointContext = new CheckpointContext();
    checkpointContext.addCheckpoint(650, new Checkpoint(null, null));
    checkpointContext.claim(650);
    ContextFactory contextFactory = mock(ContextFactory.class);
    when(contextFactory.getMeterRegistry()).thenReturn(new SimpleMeterRegistry());
    when(contextFactory.getCheckpointContext()).thenReturn(checkpointContext);
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);

    listener.onUnpersistRDD(new SparkListenerUnpersistRDD(651));
    assertThat(checkpointContext.getCheckpoint(650)).isPresent();

    listener.onUnpersistRDD(new SparkListenerUnpersistRDD(650));
    assertThat(checkpointContext.getCheckpoint(650)).isEmpty();
    assertThat(checkpointContext.isClaimed(650)).isFalse();
  }

  /**
   * When the listener falls behind, a checkpoint execution may already be gone once its start event
   * is handled, so no context is created for it. It must still be handled as a checkpoint once its
   * end event is - keeping what's been seen of its jobs meanwhile - instead of as a regular query.
   */
  @Test
  void testCheckpointExecutionWithoutQueryExecutionAtStartIsHandledOnEnd() {
    ContextFactory contextFactory = checkpointLineageContextFactory();
    ExecutionContext executionContext = mock(ExecutionContext.class);
    SparkListenerSQLExecutionEnd sqlEnd = mock(SparkListenerSQLExecutionEnd.class);
    when(sqlEnd.executionId()).thenReturn(70L);
    when(contextFactory.createSparkSQLExecutionContext(sqlEnd))
        .thenReturn(Optional.of(executionContext));
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);

    listener.onOtherEvent(checkpointExecutionStart(70L));
    listener.onJobStart(checkpointMaterializationJobStart(7, 70L, 42));
    SparkListenerJobEnd jobEnd = mock(SparkListenerJobEnd.class);
    when(jobEnd.jobId()).thenReturn(7);
    when(jobEnd.jobResult()).thenReturn(new JobFailed(new RuntimeException("task failed")));
    listener.onJobEnd(jobEnd);
    listener.onOtherEvent(sqlEnd);

    ArgumentCaptor<CheckpointExecution> checkpoint =
        ArgumentCaptor.forClass(CheckpointExecution.class);
    verify(executionContext).setCheckpointExecution(checkpoint.capture());
    verify(executionContext).end(sqlEnd);
    assertThat(checkpoint.getValue().isLocal()).isTrue();
    assertThat(checkpoint.getValue().getMaterializedRddId()).contains(42);
    assertThat(checkpoint.getValue().isFailed()).isTrue();
  }

  /**
   * Checkpoint bookkeeping runs outside the circuit breaker, so a breaker skipping some events
   * doesn't make a checkpoint pass for a regular execution, or a failed one for a successful one.
   */
  @Test
  void testCheckpointIsTrackedWhileCircuitBreakerIsClosed() {
    ContextFactory contextFactory = checkpointLineageContextFactory();
    ExecutionContext executionContext = checkpointHoldingContext();
    when(contextFactory.createSparkSQLExecutionContext(70L))
        .thenReturn(Optional.of(executionContext));
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    listener.setCircuitBreakerForTests(closedCircuitBreaker());

    listener.onOtherEvent(checkpointExecutionStart(70L));
    listener.onJobStart(checkpointMaterializationJobStart(7, 70L, 42));
    listener.onJobEnd(failedJobEnd(7));

    assertThat(executionContext.getCheckpointExecution())
        .hasValueSatisfying(
            checkpoint -> {
              assertThat(checkpoint.isLocal()).isTrue();
              assertThat(checkpoint.getMaterializedRddId()).contains(42);
              assertThat(checkpoint.isFailed()).isTrue();
            });
    verify(executionContext, never()).start(any(SparkListenerSQLExecutionStart.class));
    verify(executionContext, never()).start(any(SparkListenerJobStart.class));
    verify(executionContext, never()).end(any(SparkListenerJobEnd.class));
  }

  /**
   * The RDD of a local checkpoint is claimed even if no context can be created to capture its
   * lineage (e.g. on Spark versions whose end events carry no query execution), so that the next
   * checkpoint created at the same call site isn't resolved to it.
   */
  @Test
  void testLocalCheckpointRddIsClaimedWithoutContext() {
    ContextFactory contextFactory = checkpointLineageContextFactory();
    CheckpointContext checkpointContext = new CheckpointContext();
    when(contextFactory.getCheckpointContext()).thenReturn(checkpointContext);
    SparkListenerSQLExecutionEnd sqlEnd = mock(SparkListenerSQLExecutionEnd.class);
    when(sqlEnd.executionId()).thenReturn(70L);
    when(contextFactory.createSparkSQLExecutionContext(sqlEnd)).thenReturn(Optional.empty());
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);

    listener.onOtherEvent(checkpointExecutionStart(70L));
    listener.onJobStart(checkpointMaterializationJobStart(7, 70L, 42));
    listener.onOtherEvent(sqlEnd);

    assertThat(checkpointContext.isClaimed(42)).isTrue();
    assertThat(checkpointContext.getCheckpoint(42)).isEmpty();
  }

  /** Pending checkpoint executions are bounded, in case their end events get dropped. */
  @Test
  void testPendingCheckpointExecutionsAreBounded() {
    ContextFactory contextFactory = checkpointLineageContextFactory();
    ExecutionContext executionContext = mock(ExecutionContext.class);
    when(contextFactory.createSparkSQLExecutionContext(any(SparkListenerSQLExecutionEnd.class)))
        .thenReturn(Optional.of(executionContext));
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);

    for (long executionId = 0; executionId <= 100; executionId++) {
      listener.onOtherEvent(checkpointExecutionStart(executionId));
    }
    SparkListenerSQLExecutionEnd evicted = mock(SparkListenerSQLExecutionEnd.class);
    when(evicted.executionId()).thenReturn(0L);
    listener.onOtherEvent(evicted);
    verify(executionContext, never()).setCheckpointExecution(any());

    SparkListenerSQLExecutionEnd kept = mock(SparkListenerSQLExecutionEnd.class);
    when(kept.executionId()).thenReturn(100L);
    listener.onOtherEvent(kept);
    verify(executionContext).setCheckpointExecution(any());
  }

  /** A context holding the checkpoint handed to it, as {@code SparkSQLExecutionContext} does. */
  private static ExecutionContext checkpointHoldingContext() {
    ExecutionContext executionContext = mock(ExecutionContext.class);
    AtomicReference<CheckpointExecution> checkpoint = new AtomicReference<>();
    doAnswer(
            invocation -> {
              checkpoint.set(invocation.getArgument(0));
              return null;
            })
        .when(executionContext)
        .setCheckpointExecution(any());
    when(executionContext.getCheckpointExecution())
        .thenAnswer(invocation -> Optional.ofNullable(checkpoint.get()));
    return executionContext;
  }

  /** A circuit breaker that's closed, so it doesn't run anything. */
  private static CircuitBreaker closedCircuitBreaker() {
    CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
    when(circuitBreaker.run(any())).thenReturn(null);
    return circuitBreaker;
  }

  private static SparkListenerJobEnd failedJobEnd(int jobId) {
    SparkListenerJobEnd jobEnd = mock(SparkListenerJobEnd.class);
    when(jobEnd.jobId()).thenReturn(jobId);
    when(jobEnd.jobResult()).thenReturn(new JobFailed(new RuntimeException("task failed")));
    return jobEnd;
  }

  private static ContextFactory checkpointLineageContextFactory() {
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getCheckpointConfig().setEnabled(true);
    ContextFactory contextFactory = mock(ContextFactory.class);
    when(contextFactory.getMeterRegistry()).thenReturn(new SimpleMeterRegistry());
    when(contextFactory.getConfig()).thenReturn(config);
    return contextFactory;
  }

  private static SparkListenerSQLExecutionStart checkpointExecutionStart(long executionId) {
    SparkListenerSQLExecutionStart sqlStart = mock(SparkListenerSQLExecutionStart.class);
    when(sqlStart.executionId()).thenReturn(executionId);
    when(sqlStart.details())
        .thenReturn(
            "org.apache.spark.sql.Dataset.localCheckpoint(Dataset.scala:690)\n"
                + "com.example.Job.main(Job.scala:42)");
    return sqlStart;
  }

  private static SparkListenerJobStart checkpointMaterializationJobStart(
      int jobId, long executionId, int rddId) {
    Properties properties = new Properties();
    properties.setProperty("spark.sql.execution.id", String.valueOf(executionId));
    properties.setProperty(
        "spark.rdd.scope", new RDDOperationScope("checkpoint", Option.empty(), "1").toJson());
    RDDInfo rddInfo = mock(RDDInfo.class);
    when(rddInfo.id()).thenReturn(rddId);
    StageInfo stage = mock(StageInfo.class);
    when(stage.stageId()).thenReturn(1);
    when(stage.rddInfos()).thenReturn(ScalaConversionUtils.fromList(Arrays.asList(rddInfo)));
    SparkListenerJobStart jobStart = mock(SparkListenerJobStart.class);
    when(jobStart.jobId()).thenReturn(jobId);
    when(jobStart.properties()).thenReturn(properties);
    when(jobStart.stageIds()).thenReturn(ScalaConversionUtils.fromList(Arrays.asList(1)));
    when(jobStart.stageInfos()).thenReturn(ScalaConversionUtils.fromList(Arrays.asList(stage)));
    return jobStart;
  }

  @Test
  void testTaskEndAfterJobEndDoesNotRecreateStageMetrics() {
    ContextFactory contextFactory = mock(ContextFactory.class);
    when(contextFactory.getMeterRegistry()).thenReturn(new SimpleMeterRegistry());
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    SparkListenerJobEnd jobEnd = mock(SparkListenerJobEnd.class);
    when(jobEnd.jobId()).thenReturn(64);
    SparkListenerTaskEnd taskEnd = mock(SparkListenerTaskEnd.class);
    when(taskEnd.stageId()).thenReturn(640);
    when(taskEnd.taskMetrics()).thenReturn(new TaskMetrics());
    JobMetricsHolder holder = JobMetricsHolder.getInstance();
    holder.addJobStages(64, Collections.singleton(640));

    listener.onJobEnd(jobEnd);
    listener.onTaskEnd(taskEnd);

    assertThat(holder.getJobStagesSize()).isZero();
    assertThat(holder.getStageOwners()).isEmpty();
    assertThat(holder.getStageMetricsSize()).isZero();
    assertThat(holder.getJobMetricsSize()).isZero();
  }

  @Test
  @SuppressWarnings("PMD.JUnitTestContainsTooManyAsserts")
  void testRetainedStateGaugesTrackContextsAndMetrics() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    ContextFactory contextFactory = mock(ContextFactory.class);
    ExecutionContext executionContext = mock(ExecutionContext.class);
    when(contextFactory.getMeterRegistry()).thenReturn(meterRegistry);
    when(contextFactory.createSparkSQLExecutionContext(62L))
        .thenReturn(Optional.of(executionContext));
    when(executionContext.getRetainedJobCount()).thenReturn(2);
    when(executionContext.getRetainedStageCount()).thenReturn(3);
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    SparkListenerSQLExecutionStart sqlStart = mock(SparkListenerSQLExecutionStart.class);
    when(sqlStart.executionId()).thenReturn(62L);
    JobMetricsHolder holder = JobMetricsHolder.getInstance();
    holder.addJobStages(62, Collections.singleton(620));
    holder.addMetrics(620, new TaskMetrics());
    TaskMetrics completedMetrics = new TaskMetrics();
    completedMetrics.outputMetrics()._bytesWritten().add(1);
    holder.addJobStages(63, Collections.singleton(630));
    holder.addMetrics(630, completedMetrics);
    holder.completeJob(63);

    listener.onOtherEvent(sqlStart);

    assertThat(meterRegistry.get(OpenLineageSparkListener.SQL_REGISTRY_GAUGE).gauge().value())
        .isEqualTo(1);
    assertThat(meterRegistry.get(OpenLineageSparkListener.RDD_REGISTRY_GAUGE).gauge().value())
        .isZero();
    assertThat(meterRegistry.get(OpenLineageSparkListener.BUILDER_JOBS_GAUGE).gauge().value())
        .isEqualTo(2);
    assertThat(meterRegistry.get(OpenLineageSparkListener.BUILDER_STAGES_GAUGE).gauge().value())
        .isEqualTo(3);
    assertThat(
            meterRegistry
                .get(OpenLineageSparkListener.METRICS_EXECUTION_GROUPS_GAUGE)
                .gauge()
                .value())
        .isEqualTo(1);
    assertThat(
            meterRegistry.get(OpenLineageSparkListener.METRICS_PENDING_JOBS_GAUGE).gauge().value())
        .isZero();
    assertThat(meterRegistry.get(JobMetricsHolder.JOB_STAGES_GAUGE).gauge().value()).isEqualTo(1);
    assertThat(meterRegistry.get(JobMetricsHolder.STAGE_METRICS_GAUGE).gauge().value())
        .isEqualTo(1);
    assertThat(meterRegistry.get(JobMetricsHolder.JOB_METRICS_GAUGE).gauge().value()).isEqualTo(1);

    listener.close();

    assertThat(meterRegistry.get(OpenLineageSparkListener.SQL_REGISTRY_GAUGE).gauge().value())
        .isZero();
    assertThat(meterRegistry.get(OpenLineageSparkListener.BUILDER_JOBS_GAUGE).gauge().value())
        .isZero();
    assertThat(
            meterRegistry
                .get(OpenLineageSparkListener.METRICS_EXECUTION_GROUPS_GAUGE)
                .gauge()
                .value())
        .isZero();
    assertThat(meterRegistry.get(JobMetricsHolder.JOB_STAGES_GAUGE).gauge().value()).isZero();
    assertThat(meterRegistry.get(JobMetricsHolder.STAGE_METRICS_GAUGE).gauge().value()).isZero();
    assertThat(meterRegistry.get(JobMetricsHolder.JOB_METRICS_GAUGE).gauge().value()).isZero();
    verify(executionContext).clearRetainedState();
  }

  @Test
  void testCommandChildDecisionIsAppliedToContextCreatedFromEndEvent() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    ContextFactory contextFactory = mock(ContextFactory.class);
    ExecutionContext endContext = mock(ExecutionContext.class);
    when(contextFactory.getMeterRegistry()).thenReturn(meterRegistry);

    SparkListenerSQLExecutionStart child =
        mock(
            SparkListenerSQLExecutionStart.class,
            withSettings().extraInterfaces(RootExecutionIdAccessor.class));
    when(child.executionId()).thenReturn(72L);
    when(((RootExecutionIdAccessor) child).rootExecutionId()).thenReturn(Option.apply(71L));
    when(contextFactory.createSparkSQLExecutionContext(72L)).thenReturn(Optional.empty());

    SparkListenerSQLExecutionEnd end = mock(SparkListenerSQLExecutionEnd.class);
    when(end.executionId()).thenReturn(72L);
    when(contextFactory.createSparkSQLExecutionContext(end)).thenReturn(Optional.of(endContext));
    QueryExecution rootQueryExecution = mock(QueryExecution.class);
    LogicalPlan rootCommand =
        mock(LogicalPlan.class, withSettings().extraInterfaces(Command.class));
    when(rootQueryExecution.optimizedPlan()).thenReturn(rootCommand);

    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    try (MockedStatic<SQLExecution> sqlExecutions = mockStatic(SQLExecution.class)) {
      sqlExecutions.when(() -> SQLExecution.getQueryExecution(71L)).thenReturn(rootQueryExecution);
      listener.onOtherEvent(child);
      listener.onOtherEvent(end);
    }

    verify(endContext).setCommandChildExecution(true);
    verify(endContext).end(end);
  }

  @Test
  void testCommandChildDecisionIsNotAppliedWhenRootExecutionIsUnavailable() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    ContextFactory contextFactory = mock(ContextFactory.class);
    ExecutionContext endContext = mock(ExecutionContext.class);
    when(contextFactory.getMeterRegistry()).thenReturn(meterRegistry);

    SparkListenerSQLExecutionStart start = mock(SparkListenerSQLExecutionStart.class);
    when(start.executionId()).thenReturn(72L);
    when(contextFactory.createSparkSQLExecutionContext(72L)).thenReturn(Optional.empty());

    SparkListenerSQLExecutionEnd end = mock(SparkListenerSQLExecutionEnd.class);
    when(end.executionId()).thenReturn(72L);
    when(contextFactory.createSparkSQLExecutionContext(end)).thenReturn(Optional.of(endContext));

    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    listener.skipInitializationForTests(contextFactory);
    listener.onOtherEvent(start);
    listener.onOtherEvent(end);

    verify(endContext, never()).setCommandChildExecution(anyBoolean());
    verify(endContext).end(end);
  }

  @Test
  void testDisableOpenLineageBySparkConf() {
    SparkConf sparkConf = new SparkConf();
    sparkConf.set("spark.openlineage.disabled", "true");
    OpenLineageSparkListener listener = new OpenLineageSparkListener(sparkConf);
    OpenLineageSparkListener.overrideDefaultFactoryForTests(
        new StaticExecutionContextFactory(
            emitter, new SimpleMeterRegistry(), new SparkOpenLineageConfig()));

    SparkListenerApplicationStart event = mock(SparkListenerApplicationStart.class);
    listener.onApplicationStart(event);

    verify(emitter, never()).emit(any());
  }

  public interface RootExecutionIdAccessor {
    Option<Long> rootExecutionId();
  }
}
