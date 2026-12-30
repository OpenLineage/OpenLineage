/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent;

import static io.openlineage.spark.agent.util.ScalaConversionUtils.asJavaOptional;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.Environment;
import io.openlineage.client.OpenLineageConfig;
import io.openlineage.client.circuitBreaker.CircuitBreaker;
import io.openlineage.client.circuitBreaker.CircuitBreakerFactory;
import io.openlineage.client.circuitBreaker.NoOpCircuitBreaker;
import io.openlineage.client.metrics.MicrometerProvider;
import io.openlineage.client.utils.RuntimeUtils;
import io.openlineage.spark.agent.lifecycle.CheckpointExecution;
import io.openlineage.spark.agent.lifecycle.ContextFactory;
import io.openlineage.spark.agent.lifecycle.ExecutionContext;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.agent.util.SparkVersionUtils;
import io.openlineage.spark.api.CheckpointContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.lang.reflect.InvocationTargetException;
import java.net.URISyntaxException;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.SparkContext$;
import org.apache.spark.SparkEnv;
import org.apache.spark.SparkEnv$;
import org.apache.spark.package$;
import org.apache.spark.scheduler.ActiveJob;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.scheduler.SparkListenerApplicationStart;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.scheduler.SparkListenerJobEnd;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.SparkListenerUnpersistRDD;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.Command;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.SQLExecution;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;
import scala.Function0;
import scala.Function1;
import scala.Option;

@Slf4j
public class OpenLineageSparkListener extends org.apache.spark.scheduler.SparkListener {
  static final String SQL_REGISTRY_GAUGE = "openlineage.spark.state.sql_execution_registry";
  static final String RDD_REGISTRY_GAUGE = "openlineage.spark.state.rdd_execution_registry";
  static final String BUILDER_JOBS_GAUGE = "openlineage.spark.state.builder.jobs";
  static final String BUILDER_STAGES_GAUGE = "openlineage.spark.state.builder.stages";
  static final String METRICS_EXECUTION_GROUPS_GAUGE =
      "openlineage.spark.state.job_metrics.execution_groups";
  static final String METRICS_PENDING_JOBS_GAUGE =
      "openlineage.spark.state.job_metrics.pending_jobs";

  private static final String SQL_EXECUTION_ID_KEY = "spark.sql.execution.id";
  private static final String SQL_EXECUTION_ROOT_ID_KEY = "spark.sql.execution.root.id";
  private static final int MAX_PENDING_CHECKPOINT_EXECUTIONS = 100;

  // These are used only in integration tests to override default factory,
  // before SparkSession creates new listener object
  private static ContextFactory defaultContextFactory;
  private ContextFactory contextFactory = defaultContextFactory;

  private static MeterRegistry defaultMeterRegistry;
  private MeterRegistry meterRegistry = defaultMeterRegistry;

  private CircuitBreaker circuitBreaker = new NoOpCircuitBreaker();
  private boolean stateGaugesRegistered;

  private final Map<Long, ExecutionContext> sparkSqlExecutionRegistry =
      Collections.synchronizedMap(new HashMap<>());
  private final Map<Long, Boolean> commandChildExecutions =
      Collections.synchronizedMap(new HashMap<>());

  /**
   * Checkpoint executions whose start event was handled once their {@code QueryExecution} was gone
   * already - when the listener falls behind and a checkpoint (e.g. a lazy one, running no job)
   * completes before its start event is handled - so no context could be created for them. Kept
   * until their end event, when a context is created from the end event instead. Bounded, so that
   * entries of executions whose end event got dropped (e.g. on a listener bus overflow) don't
   * accumulate.
   */
  private final Map<Long, CheckpointExecution> pendingCheckpointExecutions =
      Collections.synchronizedMap(
          new LinkedHashMap<Long, CheckpointExecution>() {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, CheckpointExecution> eldest) {
              return size() > MAX_PENDING_CHECKPOINT_EXECUTIONS;
            }
          });

  private final Map<Integer, ExecutionContext> rddExecutionRegistry =
      Collections.synchronizedMap(new HashMap<>());
  private final JobMetricsHolder jobMetrics = JobMetricsHolder.getInstance();
  private final JobMetricsLifecycleManager jobMetricsLifecycle =
      new JobMetricsLifecycleManager(jobMetrics);
  private final Function1<SparkSession, SparkContext> sparkContextFromSession =
      ScalaConversionUtils.toScalaFn(SparkSession::sparkContext);
  private final Function0<Option<SparkContext>> activeSparkContext =
      ScalaConversionUtils.toScalaFn(SparkContext$.MODULE$::getActive);

  private final String sparkVersion = package$.MODULE$.SPARK_VERSION();

  /**
   * Id of the last active job. Has to be stored within the listener, as some jobs use both
   * RddExecutionContext and SparkSQLExecutionContext. jobId is required for to collect job metrics
   * which are collected within RddExecutionContext but emitted within SparkSQLExecutionContext.
   */
  private Optional<Integer> activeJobId = Optional.empty();

  @SuppressWarnings("PMD")
  @Getter // Getter is extremely useful when monitoring or instrumenting OpenLineage from another
  // listener.
  public SparkConf conf;

  public OpenLineageSparkListener(SparkConf conf) {
    super();
    this.conf = Objects.requireNonNull(conf).clone();
  }

  // called in tests before SparkSession is created,
  // to pass alternative EventEmitter and MeterRegistry
  public static void overrideDefaultFactoryForTests(ContextFactory contextFactory) {
    defaultContextFactory = contextFactory;
    defaultMeterRegistry = contextFactory.getMeterRegistry();
  }

  @SuppressWarnings("PMD.NullAssignment")
  public static void resetDefaultFactoryForTests() {
    defaultContextFactory = null;
    defaultMeterRegistry = null;
  }

  // called in unit test
  public void skipInitializationForTests(ContextFactory contextFactory) {
    this.contextFactory = contextFactory;
    this.meterRegistry = contextFactory.getMeterRegistry();
    registerStateGauges();
  }

  void setCircuitBreakerForTests(CircuitBreaker circuitBreaker) {
    this.circuitBreaker = circuitBreaker;
  }

  @Override
  public void onOtherEvent(SparkListenerEvent event) {
    if (checkIfDisabled()) {
      return;
    }
    if (event instanceof SparkListenerSQLExecutionStart) {
      initializeContextFactoryIfNotInitialized();
      log.debug("onOtherEvent called with event type SparkListenerSQLExecutionStart: [{}].", event);
      sparkSQLExecStart((SparkListenerSQLExecutionStart) event);
    } else if (event instanceof SparkListenerSQLExecutionEnd) {
      initializeContextFactoryIfNotInitialized();
      log.debug("onOtherEvent called with event type SparkListenerSQLExecutionEnd: [{}].", event);
      sparkSQLExecEnd((SparkListenerSQLExecutionEnd) event);
    }
  }

  /** called by the SparkListener when a spark-sql (Dataset api) execution starts */
  private void sparkSQLExecStart(SparkListenerSQLExecutionStart startEvent) {
    OptionalLong rootExecutionId = getRootExecutionId(startEvent);
    // AQE is valid for user queries, so filters must distinguish roots from command-owned work.
    rootExecutionId.ifPresent(
        rootId ->
            commandChildExecutions.put(
                startEvent.executionId(), isCommandChild(startEvent.executionId(), rootId)));
    Optional<ExecutionContext> executionContext =
        getSparkSQLExecutionContext(startEvent.executionId());
    if (!executionContext.isPresent()) {
      recordPendingCheckpointExecution(startEvent);
    }
    executionContext.ifPresent(
        context -> {
          // outside the circuit breaker, so that a checkpoint isn't taken for a regular execution
          // if
          // the breaker skips its start event
          detectCheckpointExecution(startEvent).ifPresent(context::setCheckpointExecution);
          jobMetricsLifecycle.registerExecution(
              startEvent.executionId(), rootExecutionId.orElse(startEvent.executionId()));
          meterRegistry.counter("openlineage.spark.event.sql.start").increment();
          circuitBreaker.run(
              () -> {
                activeJobId.ifPresent(context::setActiveJobId);
                context.start(startEvent);
                return null;
              });
        });
  }

  /**
   * Keeps a checkpoint execution no context could be created for, see {@link
   * #pendingCheckpointExecutions}.
   */
  private void recordPendingCheckpointExecution(SparkListenerSQLExecutionStart startEvent) {
    detectCheckpointExecution(startEvent)
        .ifPresent(
            checkpoint -> {
              log.debug(
                  "Checkpoint execution {} started with no query execution available, keeping it "
                      + "until it ends",
                  startEvent.executionId());
              pendingCheckpointExecutions.put(startEvent.executionId(), checkpoint);
            });
  }

  /**
   * Detects a checkpoint execution from its start event, if capturing lineage across checkpoints is
   * enabled.
   */
  private Optional<CheckpointExecution> detectCheckpointExecution(
      SparkListenerSQLExecutionStart startEvent) {
    boolean checkpointLineageEnabled =
        Optional.ofNullable(contextFactory)
            .map(ContextFactory::getConfig)
            .map(config -> config.getCheckpointConfig().getEnabled())
            .orElse(false);
    return checkpointLineageEnabled
        ? CheckpointExecution.detect(startEvent.details())
        : Optional.empty();
  }

  /**
   * Resolves - and claims, if local - the RDD of a checkpoint execution that ended. It's done here,
   * outside the circuit breaker and whether or not a context exists to capture the checkpoint's
   * lineage (e.g. on Spark versions whose end events carry no {@code QueryExecution}), so that the
   * RDD isn't resolved by the next checkpoint execution created at the same call site instead.
   */
  private void resolveCheckpointRdd(CheckpointExecution checkpoint, long executionId) {
    CheckpointContext checkpointContext = contextFactory.getCheckpointContext();
    if (checkpointContext == null) {
      return;
    }
    try {
      checkpoint.resolveRdd(asJavaOptional(activeSparkContext.apply()), checkpointContext);
    } catch (RuntimeException e) {
      log.warn("Failed to resolve the RDD of checkpoint executionId: {}", executionId, e);
    }
  }

  /** called by the SparkListener when a spark-sql (Dataset api) execution ends */
  private void sparkSQLExecEnd(SparkListenerSQLExecutionEnd endEvent) {
    log.debug("sparkSQLExecEnd with activeJobId {}", activeJobId);
    ExecutionContext context = sparkSqlExecutionRegistry.remove(endEvent.executionId());
    CheckpointExecution pendingCheckpoint =
        pendingCheckpointExecutions.remove(endEvent.executionId());
    Optional<Boolean> commandChildExecution =
        Optional.ofNullable(commandChildExecutions.get(endEvent.executionId()));
    meterRegistry.counter("openlineage.spark.event.sql.end").increment();
    CheckpointExecution checkpoint =
        context != null ? context.getCheckpointExecution().orElse(null) : pendingCheckpoint;
    if (checkpoint != null) {
      resolveCheckpointRdd(checkpoint, endEvent.executionId());
    }
    try {
      if (context != null) {
        commandChildExecution.ifPresent(context::setCommandChildExecution);
        circuitBreaker.run(
            () -> {
              activeJobId.ifPresent(context::setActiveJobId);
              context.end(endEvent);
              return null;
            });
      } else {
        contextFactory
            .createSparkSQLExecutionContext(endEvent)
            .ifPresent(
                c -> {
                  commandChildExecution.ifPresent(c::setCommandChildExecution);
                  if (pendingCheckpoint != null) {
                    c.setCheckpointExecution(pendingCheckpoint);
                  }
                  circuitBreaker.run(
                      () -> {
                        activeJobId.ifPresent(c::setActiveJobId);
                        c.end(endEvent);
                        return null;
                      });
                });
      }
    } finally {
      jobMetricsLifecycle.endExecution(endEvent.executionId());
      commandChildExecutions.remove(endEvent.executionId());
    }
  }

  /** called by the SparkListener when a job starts */
  @Override
  public void onJobStart(SparkListenerJobStart jobStart) {
    if (checkIfDisabled()) {
      return;
    }
    log.debug("onJobStart called [{}].", jobStart);
    activeJobId = Optional.of(jobStart.jobId());
    initializeContextFactoryIfNotInitialized();
    meterRegistry.counter("openlineage.spark.event.job.start").increment();
    Optional<ActiveJob> activeJob =
        asJavaOptional(
                SparkSession.getDefaultSession()
                    .map(sparkContextFromSession)
                    .orElse(activeSparkContext))
            .flatMap(
                ctx ->
                    Optional.ofNullable(ctx.dagScheduler())
                        .map(ds -> ds.jobIdToActiveJob().get(jobStart.jobId())))
            .flatMap(ScalaConversionUtils::asJavaOptional);
    Set<Integer> stages =
        ScalaConversionUtils.fromSeq(jobStart.stageIds()).stream()
            .map(Integer.class::cast)
            .collect(Collectors.toSet());

    if (SparkVersionUtils.isSpark3OrHigher(sparkVersion)) {
      jobMetrics.addJobStages(jobStart.jobId(), stages);
    }

    Optional<Properties> activeJobProperties = activeJob.map(ActiveJob::properties);
    Optional<Long> executionId =
        getLongProperty(jobStart.properties(), activeJobProperties, SQL_EXECUTION_ID_KEY);
    Optional<Long> rootExecutionId =
        getLongProperty(jobStart.properties(), activeJobProperties, SQL_EXECUTION_ROOT_ID_KEY);

    Optional<ExecutionContext> executionContext =
        executionId
            .map(id -> getExecutionContext(jobStart.jobId(), id))
            .orElseGet(() -> getExecutionContext(jobStart.jobId()));
    // outside the circuit breaker, so that the checkpoint's jobs are tracked even if it skips some
    Optional<CheckpointExecution> checkpoint =
        executionContext.isPresent()
            ? executionContext.flatMap(ExecutionContext::getCheckpointExecution)
            : executionId.map(pendingCheckpointExecutions::get);
    checkpoint.ifPresent(c -> c.recordJobStart(jobStart));
    executionContext.ifPresent(
        context -> {
          executionId.ifPresent(
              id -> jobMetricsLifecycle.registerJob(jobStart.jobId(), id, rootExecutionId));
          // set it in the rddExecutionRegistry so jobEnd is called
          activeJob.ifPresent(context::setActiveJob);
          circuitBreaker.run(
              () -> {
                context.start(jobStart);
                return null;
              });
        });
  }

  private Optional<Long> getLongProperty(Properties properties, String key) {
    return Optional.ofNullable(properties)
        .map(value -> value.getProperty(key))
        .map(Long::parseLong);
  }

  private Optional<Long> getLongProperty(
      Properties properties, Optional<Properties> fallbackProperties, String key) {
    Optional<Long> value = getLongProperty(properties, key);
    return value.isPresent()
        ? value
        : fallbackProperties.flatMap(fallback -> getLongProperty(fallback, key));
  }

  private OptionalLong getRootExecutionId(SparkListenerSQLExecutionStart startEvent) {
    try {
      Object rootExecutionId =
          startEvent.getClass().getMethod("rootExecutionId").invoke(startEvent);
      if (rootExecutionId instanceof Option && ((Option<?>) rootExecutionId).isDefined()) {
        return OptionalLong.of(((Number) ((Option<?>) rootExecutionId).get()).longValue());
      }
    } catch (NoSuchMethodException e) {
      // Spark versions before 3.4 do not expose a root execution ID.
    } catch (IllegalAccessException | InvocationTargetException | ClassCastException e) {
      log.debug("Unable to read Spark SQL root execution ID", e);
    }
    return OptionalLong.empty();
  }

  private boolean isCommandChild(long executionId, long rootExecutionId) {
    if (executionId == rootExecutionId) {
      return false;
    }
    try {
      QueryExecution root = SQLExecution.getQueryExecution(rootExecutionId);
      return root != null && root.optimizedPlan() instanceof Command;
    } catch (Exception | LinkageError e) {
      log.debug("Unable to inspect root Spark SQL execution {}", rootExecutionId, e);
      return false;
    }
  }

  /** called by the SparkListener when a job ends */
  @Override
  public void onJobEnd(SparkListenerJobEnd jobEnd) {
    ExecutionContext context = rddExecutionRegistry.remove(jobEnd.jobId());
    if (checkIfDisabled()) {
      if (context != null) {
        context.evictJob(jobEnd.jobId());
      }
      jobMetricsLifecycle.cleanUpJob(jobEnd.jobId());
      return;
    }
    log.debug("onJobEnd called [{}].", jobEnd);
    meterRegistry.counter("openlineage.spark.event.job.end").increment();
    try {
      // outside the circuit breaker, so that a failed checkpoint isn't taken for a successful one
      if (context != null) {
        context.getCheckpointExecution().ifPresent(checkpoint -> checkpoint.recordJobEnd(jobEnd));
      } else {
        synchronized (pendingCheckpointExecutions) {
          pendingCheckpointExecutions
              .values()
              .forEach(checkpoint -> checkpoint.recordJobEnd(jobEnd));
        }
      }
      if (context != null) {
        circuitBreaker.run(
            () -> {
              context.end(jobEnd);
              return null;
            });
      }
    } finally {
      if (context != null) {
        context.evictJob(jobEnd.jobId());
      }
      jobMetricsLifecycle.completeJob(jobEnd.jobId());
    }
  }

  /**
   * Locally checkpointed RDDs are persisted, so they get unpersisted - either explicitly or by
   * Spark's {@code ContextCleaner} once the RDD is garbage collected - after which the checkpoint
   * can't be read anymore and the lineage captured for it can be dropped.
   */
  @Override
  public void onUnpersistRDD(SparkListenerUnpersistRDD unpersistRDD) {
    if (checkIfDisabled() || contextFactory == null) {
      return;
    }
    contextFactory.getCheckpointContext().removeRdd(unpersistRDD.rddId());
  }

  @Override
  public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
    if (checkIfDisabled() || sparkVersion.startsWith("2")) {
      return;
    }
    log.debug("onTaskEnd called [{}].", taskEnd);
    jobMetrics.addMetrics(taskEnd.stageId(), taskEnd.taskMetrics());
  }

  private ExecutionContext getSparkApplicationExecutionContext() {
    Optional<SparkContext> sparkContext =
        asJavaOptional(
            SparkSession.getDefaultSession()
                .map(sparkContextFromSession)
                .orElse(activeSparkContext));
    return contextFactory.createSparkApplicationExecutionContext(sparkContext.orElse(null));
  }

  private Optional<ExecutionContext> getSparkSQLExecutionContext(long executionId) {
    Optional<ExecutionContext> context =
        Optional.ofNullable(
            sparkSqlExecutionRegistry.computeIfAbsent(
                executionId,
                (e) -> contextFactory.createSparkSQLExecutionContext(executionId).orElse(null)));
    context.ifPresent(
        executionContext ->
            Optional.ofNullable(commandChildExecutions.get(executionId))
                .ifPresent(executionContext::setCommandChildExecution));
    return context;
  }

  private Optional<ExecutionContext> getExecutionContext(int jobId) {
    return Optional.ofNullable(
        rddExecutionRegistry.computeIfAbsent(
            jobId, (e) -> contextFactory.createRddExecutionContext(jobId)));
  }

  private Optional<ExecutionContext> getExecutionContext(int jobId, long executionId) {
    Optional<ExecutionContext> executionContext = getSparkSQLExecutionContext(executionId);
    executionContext.ifPresent(context -> rddExecutionRegistry.put(jobId, context));
    return executionContext;
  }

  private void clear() {
    executionContexts().forEach(ExecutionContext::clearRetainedState);
    sparkSqlExecutionRegistry.clear();
    commandChildExecutions.clear();
    pendingCheckpointExecutions.clear();
    Optional.ofNullable(contextFactory)
        .map(ContextFactory::getCheckpointContext)
        .ifPresent(CheckpointContext::clear);
    rddExecutionRegistry.clear();
    jobMetricsLifecycle.cleanUpAll();
  }

  @Override
  public void onApplicationEnd(SparkListenerApplicationEnd applicationEnd) {
    if (checkIfDisabled()) {
      close();
      return;
    }
    log.debug("onApplicationEnd called [{}].", applicationEnd);
    meterRegistry.counter("openlineage.spark.event.app.end").increment();
    meterRegistry
        .counter("openlineage.spark.event.app.end.memoryusage")
        .increment(RuntimeUtils.getMemoryFractionUsage());

    try {
      circuitBreaker.run(
          () -> {
            getSparkApplicationExecutionContext().end(applicationEnd);
            return null;
          });
    } finally {
      close();
      super.onApplicationEnd(applicationEnd);
    }
  }

  /** To close the underlying resources. */
  public void close() {
    try {
      circuitBreaker.close();
    } finally {
      clear();
      if (contextFactory != null) {
        contextFactory.close();
      }
    }
  }

  @Override
  public void onApplicationStart(SparkListenerApplicationStart applicationStart) {
    if (checkIfDisabled()) {
      return;
    }
    log.debug("onApplicationStart called [{}].", applicationStart);
    initializeContextFactoryIfNotInitialized(applicationStart.appName());
    meterRegistry.counter("openlineage.spark.event.app.start").increment();
    meterRegistry
        .counter("openlineage.spark.event.app.start.memoryusage")
        .increment(RuntimeUtils.getMemoryFractionUsage());

    circuitBreaker.run(
        () -> {
          getSparkApplicationExecutionContext().start(applicationStart);
          return null;
        });
  }

  private void initializeContextFactoryIfNotInitialized() {
    if (contextFactory != null) {
      registerStateGauges();
      return;
    }
    asJavaOptional(activeSparkContext.apply())
        .ifPresent(context -> initializeContextFactoryIfNotInitialized(context.appName()));
  }

  private void initializeContextFactoryIfNotInitialized(String appName) {
    if (contextFactory != null) {
      return;
    }
    if (conf == null) {
      SparkEnv sparkEnv = SparkEnv$.MODULE$.get();
      if (sparkEnv == null) {
        log.warn(
            "OpenLineage listener instantiated, but no configuration could be found. "
                + "Lineage events will not be collected");
        return;
      }
      conf = sparkEnv.conf();
    }
    initializeContextFactoryIfNotInitialized(conf, appName);
  }

  private void initializeContextFactoryIfNotInitialized(SparkConf sparkConf, String appName) {
    if (contextFactory != null) {
      return;
    }
    try {
      SparkOpenLineageConfig config = ArgumentParser.parse(sparkConf);
      // Needs to be done before initializing OpenLineageClient
      initializeMetrics(config);
      contextFactory = new ContextFactory(new EventEmitter(config, appName), meterRegistry, config);
      circuitBreaker = new CircuitBreakerFactory(config.getCircuitBreaker()).build();
      registerStateGauges();
    } catch (URISyntaxException e) {
      log.error("Unable to parse OpenLineage endpoint. Lineage events will not be collected", e);
    }
  }

  private void initializeMetrics(OpenLineageConfig<?> openLineageConfig) {
    meterRegistry =
        MicrometerProvider.addMeterRegistryFromConfig(openLineageConfig.getMetricsConfig());

    // register SimpleMeterRegistry if no other registries are present and debug facet is enabled
    if (((CompositeMeterRegistry) meterRegistry).getRegistries().isEmpty()
        && openLineageConfig.getFacetsConfig() != null
        && openLineageConfig.getFacetsConfig().isFacetEnabled("debug")) {
      ((CompositeMeterRegistry) meterRegistry).add(new SimpleMeterRegistry());
    }

    String disabledFacets;
    if (openLineageConfig.getFacetsConfig() != null
        && openLineageConfig.getFacetsConfig().getDisabledFacets() != null) {
      disabledFacets =
          openLineageConfig.getFacetsConfig().getDisabledFacets().entrySet().stream()
              .filter(Entry::getValue)
              .map(Entry::getKey)
              .collect(Collectors.joining(";"));
    } else {
      disabledFacets = "";
    }

    meterRegistry
        .config()
        .commonTags(
            Tags.of(
                Tag.of("openlineage.spark.integration.version", Versions.getVersion()),
                Tag.of("openlineage.spark.version", sparkVersion),
                Tag.of("openlineage.spark.disabled.facets", disabledFacets)));
    ((CompositeMeterRegistry) meterRegistry)
        .getRegistries()
        .forEach(
            r ->
                r.config()
                    .commonTags(
                        Tags.of(
                            Tag.of("openlineage.spark.integration.version", Versions.getVersion()),
                            Tag.of("openlineage.spark.version", sparkVersion),
                            Tag.of("openlineage.spark.disabled.facets", disabledFacets))));
  }

  private void registerStateGauges() {
    if (stateGaugesRegistered || meterRegistry == null) {
      return;
    }
    meterRegistry.gauge(SQL_REGISTRY_GAUGE, sparkSqlExecutionRegistry, Map::size);
    meterRegistry.gauge(RDD_REGISTRY_GAUGE, rddExecutionRegistry, Map::size);
    meterRegistry.gauge(
        BUILDER_JOBS_GAUGE, this, OpenLineageSparkListener::getRetainedBuilderJobCount);
    meterRegistry.gauge(
        BUILDER_STAGES_GAUGE, this, OpenLineageSparkListener::getRetainedBuilderStageCount);
    meterRegistry.gauge(
        METRICS_EXECUTION_GROUPS_GAUGE,
        jobMetricsLifecycle,
        JobMetricsLifecycleManager::getExecutionGroupCount);
    meterRegistry.gauge(
        METRICS_PENDING_JOBS_GAUGE,
        jobMetricsLifecycle,
        JobMetricsLifecycleManager::getPendingJobCount);
    jobMetrics.registerStateGauges(meterRegistry);
    stateGaugesRegistered = true;
  }

  private int getRetainedBuilderJobCount() {
    return executionContexts().stream().mapToInt(ExecutionContext::getRetainedJobCount).sum();
  }

  private int getRetainedBuilderStageCount() {
    return executionContexts().stream().mapToInt(ExecutionContext::getRetainedStageCount).sum();
  }

  private Set<ExecutionContext> executionContexts() {
    Set<ExecutionContext> contexts = Collections.newSetFromMap(new IdentityHashMap<>());
    synchronized (sparkSqlExecutionRegistry) {
      contexts.addAll(sparkSqlExecutionRegistry.values());
    }
    synchronized (rddExecutionRegistry) {
      contexts.addAll(rddExecutionRegistry.values());
    }
    return contexts;
  }

  /**
   * Shouldn't be used in the constructor because of possible ClassLoader issues
   *
   * @return boolean
   */
  private boolean checkIfDisabled() {
    String isDisabled = Environment.getEnvironmentVariable("OPENLINEAGE_DISABLED");
    boolean isDisabledFromConf =
        conf != null && conf.getBoolean("spark.openlineage.disabled", false);
    return Boolean.parseBoolean(isDisabled) || isDisabledFromConf;
  }
}
