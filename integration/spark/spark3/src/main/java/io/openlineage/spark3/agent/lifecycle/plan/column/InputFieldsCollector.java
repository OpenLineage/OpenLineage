/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.column;

import com.google.cloud.spark.bigquery.BigQueryRelation;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageBuilder;
import io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageContext;
import io.openlineage.spark.agent.util.BigQueryUtils;
import io.openlineage.spark.agent.util.JdbcSparkUtils;
import io.openlineage.spark.agent.util.PathUtils;
import io.openlineage.spark.agent.util.PlanUtils;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.Checkpoint;
import io.openlineage.spark3.agent.utils.DataSourceV2RelationDatasetExtractor;
import io.openlineage.spark3.agent.utils.ExtensionDataSourceV2Utils;
import io.openlineage.sql.SqlMeta;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect;
import org.apache.spark.sql.catalyst.plans.logical.LeafNode;
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.OneRowRelation;
import org.apache.spark.sql.catalyst.plans.logical.ReplaceTableAsSelect;
import org.apache.spark.sql.catalyst.plans.logical.UnaryNode;
import org.apache.spark.sql.execution.ExternalRDD;
import org.apache.spark.sql.execution.LogicalRDD;
import org.apache.spark.sql.execution.columnar.InMemoryRelation;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRelation;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation;

/** Traverses LogicalPlan and collect input fields with the corresponding ExprId. */
@Slf4j
public class InputFieldsCollector {

  public static void collect(ColumnLevelLineageContext context, LogicalPlan plan) {
    discoverInputsFromNode(context, plan);
    CustomCollectorsUtils.collectInputs(context, plan);

    // hacky way to replace `plan instanceof UnaryNode` which fails for Spark 3.2.1
    // because of java.lang.IncompatibleClassChangeError: UnaryNode, but class was expected
    // probably related to single code base for different Spark versions
    if ((plan.getClass()).isAssignableFrom(UnaryNode.class)) {
      collect(context, ((UnaryNode) plan).child());
    } else if (plan instanceof CreateTableAsSelect
        && (plan.children() == null || plan.children().isEmpty())) {
      collect(context, ((CreateTableAsSelect) plan).query());
    } else if (plan instanceof ReplaceTableAsSelect
        && (plan.children() == null || plan.children().isEmpty())) {
      collect(context, ((ReplaceTableAsSelect) plan).query());
    } else if (plan.children() != null) {
      ScalaConversionUtils.<LogicalPlan>fromSeq(plan.children()).stream()
          .forEach(child -> collect(context, child));
    }
  }

  private static void discoverInputsFromNode(ColumnLevelLineageContext context, LogicalPlan node) {
    if (node instanceof LogicalRDD && ((LogicalRDD) node).rdd().isCheckpointed()) {
      // the checkpointed RDD has no dataset identifier of its own - its lineage was captured
      // eagerly while the checkpoint was being materialized and stashed in CheckpointContext;
      // reattach it here instead of the usual dataset-identifier based collection.
      collectCheckpointInputs(context, (LogicalRDD) node);
      return;
    }
    List<DatasetIdentifier> datasetIdentifiers = extractDatasetIdentifier(context, node);
    if (isQueryRelationNode(node)) {
      QueryRelationColumnLineageCollector.extractExternalInputs(context, node);
    } else if (hasJdbcSqlColumnLineage(node)) {
      // Skip: JdbcColumnLineageVisitor handles input collection via SqlCollector, which
      // correctly resolves alias names to original column names. Using extractInternalInputs
      // here would add alias names from Spark's output attributes as phantom input fields.
    } else {
      extractInternalInputs(node, context.getBuilder(), datasetIdentifiers);
    }
  }

  /**
   * Bridges the column lineage captured for a checkpoint (see {@link Checkpoint}) onto the current,
   * downstream plan: field-level dependencies are matched to the {@link LogicalRDD} output
   * attributes that represent the checkpointed data by name (Spark reuses the exact same output
   * schema for a checkpointed dataset, so names line up directly - transformation details are
   * intentionally collapsed to an identity dependency at this bridge point, same as is already done
   * for cached ({@link InMemoryRelation}) datasets), while dataset-level dependencies are re-added
   * as-is since they aren't tied to specific output attributes.
   */
  private static void collectCheckpointInputs(ColumnLevelLineageContext context, LogicalRDD node) {
    Optional<Checkpoint> checkpoint =
        context.getOlContext().getCheckpointContext().getCheckpoint(node.rdd().id());

    if (!checkpoint.isPresent()) {
      log.debug("No lineage recorded for checkpointed RDD id={}", node.rdd().id());
      return;
    }

    bridgeFieldDependencies(context, node, checkpoint.get());
    bridgeDatasetDependencies(context, checkpoint.get());
  }

  private static void bridgeFieldDependencies(
      ColumnLevelLineageContext context, LogicalRDD node, Checkpoint checkpoint) {
    OpenLineage.ColumnLineageDatasetFacetFields checkpointFields =
        checkpoint.getColumnLineageFields();
    if (checkpointFields == null) {
      return;
    }

    Map<String, OpenLineage.ColumnLineageDatasetFacetFieldsAdditional> fieldsByName =
        checkpointFields.getAdditionalProperties();

    ScalaConversionUtils.<org.apache.spark.sql.catalyst.expressions.Attribute>fromSeq(node.output())
        .stream()
        .filter(attr -> attr instanceof AttributeReference)
        .map(attr -> (AttributeReference) attr)
        .forEach(
            attr ->
                Optional.ofNullable(fieldsByName.get(attr.name()))
                    .map(OpenLineage.ColumnLineageDatasetFacetFieldsAdditional::getInputFields)
                    .ifPresent(
                        inputFields ->
                            inputFields.forEach(
                                inputField ->
                                    context
                                        .getBuilder()
                                        .addInput(
                                            attr.exprId(),
                                            new DatasetIdentifier(
                                                inputField.getName(), inputField.getNamespace()),
                                            inputField.getField()))));
  }

  /**
   * Dataset-level dependencies (filter/sort/group by/join/window columns) captured for the
   * checkpointed plan are not tied to any specific output field - and may not even appear in the
   * checkpoint's output schema at all - so they can't be bridged by matching output attribute names
   * like {@link #bridgeFieldDependencies}. They are instead already fully resolved and re-added
   * directly, bypassing the exprId dependency graph.
   */
  private static void bridgeDatasetDependencies(
      ColumnLevelLineageContext context, Checkpoint checkpoint) {
    checkpoint.getDatasetDependencyFields().forEach(context.getBuilder()::addDatasetDependency);
  }

  private static boolean isQueryRelationNode(LogicalPlan node) {
    if (node instanceof DataSourceV2Relation) {
      return ExtensionDataSourceV2Utils.hasQueryExtensionLineage((DataSourceV2Relation) node);
    }
    if (node instanceof DataSourceV2ScanRelation) {
      return ExtensionDataSourceV2Utils.hasQueryExtensionLineage(
          ((DataSourceV2ScanRelation) node).relation());
    }
    return false;
  }

  /**
   * Returns true if the node is a JDBC relation whose SQL query has been parsed and column lineage
   * is available. In that case, JdbcColumnLineageVisitor/SqlCollector will handle input collection
   * with correct original column names rather than alias names.
   */
  private static boolean hasJdbcSqlColumnLineage(LogicalPlan node) {
    if (!(node instanceof LogicalRelation)) return false;
    if (!(((LogicalRelation) node).relation() instanceof JDBCRelation)) return false;
    JDBCRelation relation = (JDBCRelation) ((LogicalRelation) node).relation();
    return JdbcSparkUtils.extractQueryFromSpark(relation)
        .map(meta -> !meta.columnLineage().isEmpty())
        .orElse(false);
  }

  private static void extractInternalInputs(
      LogicalPlan node,
      ColumnLevelLineageBuilder builder,
      List<DatasetIdentifier> datasetIdentifiers) {

    datasetIdentifiers.stream()
        .forEach(
            di -> {
              ScalaConversionUtils.fromSeq(node.output()).stream()
                  .filter(attr -> attr instanceof AttributeReference)
                  .map(attr -> (AttributeReference) attr)
                  .collect(Collectors.toList())
                  .forEach(attr -> builder.addInput(attr.exprId(), di, attr.name()));
            });
  }

  private static List<DatasetIdentifier> extractDatasetIdentifier(
      ColumnLevelLineageContext context, LogicalPlan node) {
    if (node instanceof DataSourceV2Relation) {
      return extractDatasetIdentifier(context, (DataSourceV2Relation) node);
    } else if (node instanceof DataSourceV2ScanRelation) {
      return extractDatasetIdentifier(context, ((DataSourceV2ScanRelation) node).relation());
    } else if (node instanceof HiveTableRelation) {
      return extractDatasetIdentifier(context, ((HiveTableRelation) node).tableMeta());
    } else if (node instanceof LogicalRelation
        && ((LogicalRelation) node).catalogTable().isDefined()) {
      return extractDatasetIdentifier(context, ((LogicalRelation) node).catalogTable().get());
    } else if (node instanceof LogicalRelation
        && (((LogicalRelation) node).relation() instanceof HadoopFsRelation)) {
      HadoopFsRelation relation = (HadoopFsRelation) ((LogicalRelation) node).relation();
      return extractDatasetIdentifier(context, relation);
    } else if (node instanceof LogicalRelation
        && BigQueryUtils.hasBigQueryClasses()
        && ((LogicalRelation) node).relation() instanceof BigQueryRelation) {
      BigQueryRelation relation = (BigQueryRelation) ((LogicalRelation) node).relation();
      return BigQueryUtils.extractDatasetIdentifier(relation);
    } else if (node instanceof LogicalRelation
        && ((LogicalRelation) node).relation() instanceof JDBCRelation) {
      JDBCRelation relation = (JDBCRelation) ((LogicalRelation) node).relation();
      return extractDatasetIdentifier(context, relation);
    } else if (node instanceof LogicalRelation
        && context
            .getOlContext()
            .getSparkExtensionVisitorWrapper()
            .isDefinedAt(((LogicalRelation) node).relation())) {
      return extractExtensionDatasetIdentifier(context, (LogicalRelation) node);
    } else if (node instanceof InMemoryRelation) {
      // implemented in
      // io.openlineage.spark3.agent.lifecycle.plan.column.ColumnLevelLineageUtils.collectInputsAndExpressionDependencies
      // requires merging multiple LogicalPlans
    } else if (CteRelations.isReference(node)) {
      // not a dataset: inputs are collected from the matching CTERelationDef, and the reference
      // is linked to it in ExpressionDependencyCollector
    } else if (node instanceof OneRowRelation
        || node instanceof LocalRelation
        || node instanceof ExternalRDD
        || node instanceof LogicalRDD) {
      // skip without warning
    } else if (node instanceof LeafNode) {
      log.warn("Could not extract dataset identifier from {}", node.getClass().getCanonicalName());
    }

    return Collections.emptyList();
  }

  static List<DatasetIdentifier> extractDatasetIdentifier(
      ColumnLevelLineageContext context, JDBCRelation relation) {
    Optional<SqlMeta> sqlMeta = JdbcSparkUtils.extractQueryFromSpark(relation);
    return sqlMeta
        .map(
            meta ->
                meta.inTables().stream()
                    .map(
                        table ->
                            context
                                .getNamespaceResolver()
                                .resolve(
                                    JdbcSparkUtils.getDatasetIdentifier(
                                        relation.jdbcOptions(), table)))
                    .collect(Collectors.toList()))
        .orElse(Collections.emptyList());
  }

  private static List<DatasetIdentifier> extractDatasetIdentifier(
      ColumnLevelLineageContext context, DataSourceV2Relation relation) {
    return DataSourceV2RelationDatasetExtractor.getDatasetIdentifierExtended(
        context.getOlContext(), relation);
  }

  private static List<DatasetIdentifier> extractDatasetIdentifier(
      ColumnLevelLineageContext context, CatalogTable catalogTable) {
    URI location = catalogTable.location();
    if (location == null) {
      return Collections.emptyList();
    } else {
      return Collections.singletonList(
          context
              .getOlContext()
              .getSparkSession()
              .map(s -> PathUtils.fromCatalogTable(catalogTable, s))
              .orElse(
                  new DatasetIdentifier(
                      catalogTable.location().getPath(),
                      PlanUtils.namespaceUri(catalogTable.location()))));
    }
  }

  /* Similar to the InsertIntoHadoopFsRelationVisitor and LogicalRelationDatasetBuilder
   * We need to handle a HadoopFsRelation by extracting that paths it traverses
   * to identify the datasets being used.
   */
  private static List<DatasetIdentifier> extractDatasetIdentifier(
      ColumnLevelLineageContext context, HadoopFsRelation relation) {
    List<DatasetIdentifier> inputDatasets = new ArrayList<DatasetIdentifier>();
    List<Path> paths = getRelationPaths(context, relation);

    for (Path p : paths) {
      inputDatasets.add(PathUtils.fromURI(p.toUri()));
    }

    return inputDatasets;
  }

  /*
   * Same paths as LogicalRelationDatasetBuilder, so a relation read from a list of files names
   * their directory rather than every file. Falls back to the root paths, as the builder does,
   * when the filesystem is not reachable (e.g. Databricks credential passthrough).
   */
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  private static List<Path> getRelationPaths(
      ColumnLevelLineageContext context, HadoopFsRelation relation) {
    List<Path> rootPaths = ScalaConversionUtils.fromSeq(relation.location().rootPaths());
    Optional<SparkSession> session = context.getOlContext().getSparkSession();
    if (!session.isPresent()) {
      return rootPaths;
    }
    try {
      return PlanUtils.getRelationPaths(
          rootPaths, session.get().sessionState().newHadoopConfWithOptions(relation.options()));
    } catch (Exception e) {
      log.debug("Unable to resolve relation paths, using root paths: {}", e.getMessage());
      return rootPaths;
    }
  }

  private static List<DatasetIdentifier> extractExtensionDatasetIdentifier(
      ColumnLevelLineageContext context, LogicalRelation node) {
    return Collections.singletonList(
        context
            .getOlContext()
            .getSparkExtensionVisitorWrapper()
            .getLineageDatasetIdentifier(node.relation(), context.getEvent().getClass().getName()));
  }
}
