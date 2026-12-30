/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.dataset.DatasetCompositeFacetsBuilder;
import io.openlineage.spark.agent.lifecycle.plan.catalog.CatalogUtils;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.agent.util.SparkSessionUtils;
import io.openlineage.spark.api.DatasetFactory;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkDatasetBuilder;
import io.openlineage.spark3.agent.utils.DatasetVersionDatasetFacetUtils;
import io.openlineage.spark3.agent.utils.HudiUtils;
import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.sources.BaseRelation;
import org.apache.spark.sql.types.StructType;
import scala.Option;

/**
 * Class extending {@link io.openlineage.spark.agent.lifecycle.plan.LogicalRelationDatasetBuilder}
 * with methods only available for Spark3. It is required to support datasetVersionFacet for delta
 * provider
 */
@Slf4j
public class LogicalRelationDatasetBuilder<D extends OpenLineage.Dataset>
    extends io.openlineage.spark.agent.lifecycle.plan.LogicalRelationDatasetBuilder<D> {

  public LogicalRelationDatasetBuilder(
      OpenLineageContext context, DatasetFactory datasetFactory, boolean searchDependencies) {
    super(context, datasetFactory, searchDependencies);
  }

  @Override
  public boolean isDefinedAt(SparkListenerEvent event) {
    return true;
  }

  @Override
  public boolean isDefinedAtLogicalPlan(LogicalPlan x) {
    return super.isDefinedAtLogicalPlan(x)
        || (x instanceof LogicalRelation
            && (searchDependencies || !isSingleNodeLogicalPlan(x))
            && HudiUtils.isHudiBaseRelation(((LogicalRelation) x).relation()));
  }

  @Override
  public List<D> apply(SparkListenerEvent event, LogicalRelation logRel) {
    Object relation = logRel.relation();
    boolean hudiBaseRelation = HudiUtils.isHudiBaseRelation(relation);
    boolean hudiFileIndex =
        relation instanceof HadoopFsRelation
            && HudiUtils.isHudiFileIndex(((HadoopFsRelation) relation).location());
    if (context.getSparkExtensionVisitorWrapper().isDefinedAt(relation)) {
      return super.apply(event, logRel);
    }
    if (!hudiBaseRelation && !hudiFileIndex) {
      return hudiGlobRead(logRel).orElseGet(() -> super.apply(event, logRel));
    }
    try {
      return handleHudiRelation(logRel, hudiBaseRelation);
    } catch (Exception e) {
      log.warn("Unable to extract Hudi table metadata, falling back to generic handling", e);
      // Without a catalog table, a HoodieBaseRelation is not a relation the parent can handle
      return hudiBaseRelation && !hasCatalogTable(logRel)
          ? Collections.emptyList()
          : super.apply(event, logRel);
    }
  }

  /**
   * A Hudi 0.x copy-on-write table read through a glob is named after its base path, not after each
   * directory the glob matches. Its table type isn't known without a meta client.
   */
  private Optional<List<D>> hudiGlobRead(LogicalRelation logRel) {
    if (!(logRel.relation() instanceof HadoopFsRelation) || hasCatalogTable(logRel)) {
      return Optional.empty();
    }
    HadoopFsRelation relation = (HadoopFsRelation) logRel.relation();
    return HudiUtils.globReadBasePath(relation)
        .map(
            basePath ->
                Collections.singletonList(
                    datasetFactory
                        .sparkDatasetBuilder()
                        .dataset(basePath)
                        .schema(relation.schema())
                        .build()));
  }

  @Override
  protected Optional<String> getDatasetVersion(LogicalRelation x) {
    return DatasetVersionDatasetFacetUtils.extractVersionFromLogicalRelation(x);
  }

  private List<D> handleHudiRelation(LogicalRelation logRel, boolean hudiBaseRelation) {
    Object relation = logRel.relation();
    // a HoodieBaseRelation has its own base path and meta client, a copy-on-write table's
    // HadoopFsRelation has them on its HoodieFileIndex
    Object hudiTable = hudiBaseRelation ? relation : ((HadoopFsRelation) relation).location();
    Optional<Object> metaClient = metaClient(hudiTable);
    // without a table type the dataset is still emitted, just without its datasetType facet
    SparkDatasetBuilder<D> builder = datasetFactory.sparkDatasetBuilder();
    metaClient.flatMap(HudiUtils::tableType).ifPresent(type -> builder.datasetType("TABLE", type));
    if (hasCatalogTable(logRel)) {
      return handleCatalogTable(logRel, builder);
    }
    // the table's base path, also for a copy-on-write table read through a partition path or a
    // glob, which its HoodieFileIndex returns as the root paths
    StructType schema =
        hudiBaseRelation ? HudiUtils.schema(relation) : ((HadoopFsRelation) relation).schema();
    return Collections.singletonList(
        builder
            .dataset(HudiUtils.basePath(hudiTable, metaClient.orElse(null)))
            .schema(schema)
            .build());
  }

  /**
   * The meta client is only needed for the table type, and for the base path when the relation
   * doesn't have it, so a failure to get it doesn't drop the dataset.
   */
  private static Optional<Object> metaClient(Object hudiTable) {
    try {
      return Optional.ofNullable(HudiUtils.metaClient(hudiTable));
    } catch (RuntimeException e) {
      log.debug("Unable to resolve Hudi meta client", e);
      return Optional.empty();
    }
  }

  /**
   * Hudi's {@code HoodieBaseRelation} is not a {@code HadoopFsRelation}, but its {@code
   * sizeInBytes()} builds its lazy {@code HoodieFileIndex}, which lists the whole table.
   */
  @Override
  protected boolean canReadRelationSize(BaseRelation relation) {
    return super.canReadRelationSize(relation) && !HudiUtils.isHudiBaseRelation(relation);
  }

  private boolean hasCatalogTable(LogicalRelation logRel) {
    return logRel.catalogTable() != null && logRel.catalogTable().isDefined();
  }

  @Override
  protected void addCatalogAndStorageFacets(
      CatalogTable catalogTable, DatasetCompositeFacetsBuilder builder) {
    if (!context.getSparkSession().isPresent()) {
      return;
    }
    if (catalogTable == null || catalogTable.identifier() == null) {
      log.debug("No table identifier, cannot add catalog/storage facets");
      return;
    }

    String catalogName;
    try {
      //noinspection unchecked
      catalogName =
          ((Option<String>) MethodUtils.invokeMethod(catalogTable.identifier(), "catalog")).get();
    } catch (NoSuchMethodException
        | IllegalAccessException
        | InvocationTargetException
        | NoSuchElementException e) {
      log.debug("No catalog name, cannot add catalog/storage facets");
      return;
    }

    SparkSessionUtils.catalog(context.getSparkSession().get(), catalogName)
        .filter(plugin -> plugin instanceof TableCatalog)
        .map(TableCatalog.class::cast)
        .ifPresent(
            tableCatalog ->
                CatalogUtils.addStorageAndCatalogFacets(
                    context,
                    tableCatalog,
                    ScalaConversionUtils.fromMap(catalogTable.properties()),
                    builder));
  }
}
