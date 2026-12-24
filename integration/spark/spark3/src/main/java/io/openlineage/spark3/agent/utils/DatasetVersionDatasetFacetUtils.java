/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.utils;

import static io.openlineage.spark.agent.util.ScalaConversionUtils.asJavaOptional;

import io.openlineage.spark.agent.lifecycle.plan.catalog.CatalogUtils;
import io.openlineage.spark.agent.lifecycle.plan.catalog.DatasetIdentifierContext;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.delta.files.TahoeLogFileIndex;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;

@Slf4j
public final class DatasetVersionDatasetFacetUtils {
  private DatasetVersionDatasetFacetUtils() {}

  private static final String DELTA = "delta";

  /**
   * Check if we have all the necessary properties in DataSourceV2Relation to get dataset version.
   */
  public static Optional<String> extractVersionFromDataSourceV2Relation(
      OpenLineageContext context, DataSourceV2Relation table) {
    return extractVersionFromDataSourceV2Relation(context, table, false);
  }

  /**
   * Extract dataset version from a {@link DataSourceV2Relation}, allowing catalog handlers to read
   * the version directly from the already-loaded {@code relation.table()} instead of querying the
   * catalog again. Used for input datasets on START and END events. On END a fresh catalog lookup
   * returns the table's latest snapshot, including commits made after the query read it. The loaded
   * table returns the snapshot the instance holds (as of scan planning or its last refresh or
   * commit), which is that same latest snapshot when a commit went through this instance.
   */
  public static Optional<String> extractVersionFromLoadedDataSourceV2Relation(
      OpenLineageContext context, DataSourceV2Relation table) {
    return extractVersionFromDataSourceV2Relation(context, table, true);
  }

  private static Optional<String> extractVersionFromDataSourceV2Relation(
      OpenLineageContext context, DataSourceV2Relation table, boolean useLoadedTable) {
    if (table.identifier() != null
        && table.identifier().isDefined()
        && table.catalog() != null
        && table.catalog().isDefined()
        && table.catalog().get() instanceof TableCatalog) {
      TableCatalog tableCatalog = (TableCatalog) table.catalog().get();
      Optional<String> version;
      try {
        version =
            CatalogUtils.getDatasetVersion(
                buildVersionContext(
                    context, tableCatalog, table.identifier().get(), table, useLoadedTable));
      } catch (Exception | LinkageError e) {
        // A failing catalog call (e.g. a timeout or 5xx from a REST catalog) should only cost this
        // dataset its version, not drop it - or every other dataset of the plan - from the event.
        log.warn("Couldn't extract dataset version of table {}", table.identifier().get(), e);
        return Optional.empty();
      }
      if (version.isPresent()) {
        return version;
      }

      // A supported catalog that reports no version has genuinely none to report - the table has no
      // snapshot yet, which is the normal state on a START event. The owning catalog recovered from
      // the table name is that same catalog, so falling back would only repeat the table load.
      if (CatalogUtils.getCatalogHandler(context, tableCatalog).isPresent()) {
        return Optional.empty();
      }
    }

    // No CatalogHandler supports the relation's catalog - Iceberg's rewrite actions write through
    // SparkCachedTableCatalog or, on Spark 4.1 with Iceberg 1.11+, SparkRewriteTableCatalog - so
    // the version above came back empty. Fall back to the catalog that owns the table, the same one
    // the dataset identifier is resolved through.
    return owningCatalogVersion(context, table, useLoadedTable);
  }

  private static Optional<String> owningCatalogVersion(
      OpenLineageContext context, DataSourceV2Relation table, boolean useLoadedTable) {
    try {
      return CatalogUtils.getOwningCatalogFromRelation(context, table)
          .flatMap(
              owner ->
                  CatalogUtils.getDatasetVersion(
                      buildVersionContext(
                          context,
                          owner.getCatalog(),
                          owner.getIdentifier(),
                          table,
                          useLoadedTable)));
    } catch (Exception | LinkageError e) {
      log.warn("Couldn't extract dataset version of relation {}", table, e);
      return Optional.empty();
    }
  }

  private static DatasetIdentifierContext buildVersionContext(
      OpenLineageContext context,
      TableCatalog catalog,
      org.apache.spark.sql.connector.catalog.Identifier identifier,
      DataSourceV2Relation relation,
      boolean useLoadedTable) {
    DatasetIdentifierContext.DatasetIdentifierContextBuilder builder =
        DatasetIdentifierContext.builder()
            .context(context)
            .catalog(catalog)
            .identifier(identifier)
            .properties(relation.table().properties());
    if (useLoadedTable) {
      builder.table(relation.table());
    }
    return builder.build();
  }

  /**
   * Delta uses LogicalRelation's HadoopFsRelation as a logical plan's leaf. It implements FileIndex
   * using TahoeLogFileIndex that contains DeltaLog, which can be used to get dataset's snapshot.
   */
  public static Optional<String> extractVersionFromLogicalRelation(
      LogicalRelation logicalRelation) {
    if (logicalRelation.relation() instanceof HadoopFsRelation) {
      HadoopFsRelation fsRelation = (HadoopFsRelation) logicalRelation.relation();
      asJavaOptional(logicalRelation.catalogTable());
      if (logicalRelation.catalogTable().isDefined()
          && logicalRelation.catalogTable().get().provider().isDefined()
          && DELTA.equalsIgnoreCase(logicalRelation.catalogTable().get().provider().get())) {
        if (hasDeltaClasses() && fsRelation.location() instanceof TahoeLogFileIndex) {
          TahoeLogFileIndex fileIndex = (TahoeLogFileIndex) fsRelation.location();
          return Optional.of(Long.toString(fileIndex.getSnapshot().version()));
        }
      }
    }
    return Optional.empty();
  }

  protected static boolean hasDeltaClasses() {
    try {
      io.openlineage.spark3.agent.utils.DatasetVersionDatasetFacetUtils.class
          .getClassLoader()
          .loadClass("org.apache.spark.sql.delta.files.TahoeLogFileIndex");
      return true;
    } catch (NoClassDefFoundError | Exception e) {
      // If class does not exist or it's loading fails for some reason, we handle that failure by
      // returning false
    }
    return false;
  }
}
