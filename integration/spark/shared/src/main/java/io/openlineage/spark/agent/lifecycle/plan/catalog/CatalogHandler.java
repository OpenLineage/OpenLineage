/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.catalog;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import lombok.Getter;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;

public interface CatalogHandler {

  @Getter
  class CatalogWithAdditionalFacets {

    private final OpenLineage.CatalogDatasetFacet catalogDatasetFacet;
    private final Map<String, OpenLineage.DatasetFacet> additionalFacets = new HashMap<>();

    private CatalogWithAdditionalFacets(OpenLineage.CatalogDatasetFacet catalogDatasetFacet) {
      this.catalogDatasetFacet = catalogDatasetFacet;
    }

    public void addFacet(String key, OpenLineage.DatasetFacet facet) {
      additionalFacets.put(key, facet);
    }

    public static CatalogWithAdditionalFacets of(
        OpenLineage.CatalogDatasetFacet catalogDatasetFacet) {
      return new CatalogWithAdditionalFacets(catalogDatasetFacet);
    }
  }

  boolean hasClasses();

  boolean isClass(TableCatalog tableCatalog);

  /**
   * @deprecated Prefer {@link #getDatasetIdentifier(DatasetIdentifierContext)}.
   */
  @Deprecated
  DatasetIdentifier getDatasetIdentifier(
      SparkSession session,
      TableCatalog tableCatalog,
      Identifier identifier,
      Map<String, String> properties);

  /**
   * Resolves the dataset identifier using {@link DatasetIdentifierContext}, which may carry an
   * already-loaded {@link Table} (for example from {@code DataSourceV2Relation.table()}) so
   * handlers can read immutable metadata without issuing another catalog lookup.
   */
  default DatasetIdentifier getDatasetIdentifier(DatasetIdentifierContext ctx) {
    return getDatasetIdentifier(
        ctx.resolveSparkSession(), ctx.getCatalog(), ctx.getIdentifier(), ctx.getProperties());
  }

  default Optional<OpenLineage.StorageDatasetFacet> getStorageDatasetFacet(
      Map<String, String> properties) {
    return Optional.empty();
  }

  default Optional<CatalogWithAdditionalFacets> getCatalogDatasetFacet(
      TableCatalog tableCatalog, Map<String, String> properties) {
    return Optional.empty();
  }

  /**
   * Try to find string that uniquely identifies version of a dataset.
   *
   * @deprecated Prefer {@link #getDatasetVersion(DatasetIdentifierContext)}.
   */
  @Deprecated
  default Optional<String> getDatasetVersion(
      TableCatalog catalog, Identifier identifier, Map<String, String> properties) {
    return Optional.empty();
  }

  /**
   * Resolves the dataset version using {@link DatasetIdentifierContext}. When {@code
   * ctx.getLoadedTable()} is present (for example on START input extraction), handlers may read the
   * version already held by the query plan rather than querying the catalog again.
   */
  default Optional<String> getDatasetVersion(DatasetIdentifierContext ctx) {
    return getDatasetVersion(ctx.getCatalog(), ctx.getIdentifier(), ctx.getProperties());
  }

  /**
   * Loads a Spark {@link Table} from the catalog for lineage inspection. Handlers whose catalogs
   * maintain a mutable session cache (such as Iceberg's {@code CachingCatalog}) override this to
   * isolate listener lookups from session state.
   */
  default Table loadTable(DatasetIdentifierContext ctx) throws NoSuchTableException {
    return ctx.getCatalog().loadTable(ctx.getIdentifier());
  }

  String getName();
}
