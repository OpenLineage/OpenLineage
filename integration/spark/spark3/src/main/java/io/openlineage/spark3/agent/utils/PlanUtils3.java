/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.utils;

import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.agent.lifecycle.plan.catalog.CatalogUtils;
import io.openlineage.spark.agent.lifecycle.plan.catalog.UnsupportedCatalogException;
import io.openlineage.spark.agent.util.ScalaConversionUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark3.agent.lifecycle.plan.catalog.MissingDatasetIdentifierCatalogException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.CacheManager;
import org.apache.spark.sql.execution.CachedData;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.columnar.InMemoryRelation;
import org.apache.spark.sql.internal.SharedState;
import scala.collection.IndexedSeq;

/**
 * Utility functions for traversing a {@link
 * org.apache.spark.sql.catalyst.plans.logical.LogicalPlan} for Spark 3.
 */
@Slf4j
public class PlanUtils3 {

  // Ensure that resources like this SparkSession object are closed after use -> we
  // don't want to close SparkSession
  @SuppressWarnings("PMD")
  public static Optional<DatasetIdentifier> getDatasetIdentifier(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      Map<String, String> properties) {
    return getDatasetIdentifier(context, catalog, identifier, properties, null);
  }

  // Ensure that resources like this SparkSession object are closed after use -> we
  // don't want to close SparkSession
  @SuppressWarnings("PMD")
  public static Optional<DatasetIdentifier> getDatasetIdentifier(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      Map<String, String> properties,
      Table table) {

    if (!context.getSparkSession().isPresent()) {
      throw new IllegalArgumentException("SparkSession cannot be empty");
    }

    try {
      DatasetIdentifier di =
          table != null
              ? CatalogUtils.getDatasetIdentifier(context, catalog, identifier, properties, table)
              : CatalogUtils.getDatasetIdentifier(context, catalog, identifier, properties);
      return Optional.of(di);
    } catch (UnsupportedCatalogException ex) {
      log.warn(
          String.format(
              "Catalog %s is unsupported: %s",
              catalog.getClass().getCanonicalName(), ex.getMessage()));
      return Optional.empty();
    } catch (MissingDatasetIdentifierCatalogException ex) {
      log.debug(
          String.format(
              "Catalog %s is missing dataset identifier: %s",
              catalog.getClass().getCanonicalName(), ex.getMessage()));
      return Optional.empty();
    } catch (Exception e) {
      if (e instanceof NoSuchTableException) {
        // probably trying to obtain table details on START event while table does not exist
        return Optional.empty();
      }
      throw e;
    }
  }

  /**
   * If a {@link SparkPlan} contains {@link InMemoryRelation}, this means it uses a cached dataset
   * that was evaluated within different {@link SparkPlan}. This method is used to return a {@link
   * LogicalPlan} of a job that evaluated a cached dataset. This is achieved through a reflection
   * from {@link CacheManager} available in a shared state of spark session.
   *
   * @param context
   * @param inMemoryRelation
   * @return
   */
  public static Optional<LogicalPlan> getLogicalPlanOf(
      OpenLineageContext context, InMemoryRelation inMemoryRelation) {
    try {
      SharedState sharedState = context.getSparkSession().get().sharedState();
      CacheManager cacheManager =
          (CacheManager)
              FieldUtils.getField(SharedState.class, "cacheManager", true).get(sharedState);
      IndexedSeq<CachedData> cachedDataIndexedSeq =
          (IndexedSeq<CachedData>)
              FieldUtils.getField(CacheManager.class, "cachedData", true).get(cacheManager);

      List<CachedData> cachedData = ScalaConversionUtils.fromSeq(cachedDataIndexedSeq);

      // InMemoryRelation.withOutput keeps the cacheBuilder instance, so it identifies the cache
      // exactly. The name is the fallback for a cache Spark rebuilt (with a copied builder) after
      // its source changed; unnamed caches are named after their plan's text cut at 1024
      // characters, so different caches of wide plans can share it.
      Optional<CachedData> match =
          cachedData.stream()
              .filter(
                  cd -> cd.cachedRepresentation().cacheBuilder() == inMemoryRelation.cacheBuilder())
              .findAny();
      if (!match.isPresent()) {
        match =
            cachedData.stream()
                .filter(
                    cd ->
                        cd.cachedRepresentation()
                            .cacheBuilder()
                            .cachedName()
                            .equals(inMemoryRelation.cacheBuilder().cachedName()))
                .findAny();
      }
      return match.map(cd -> (LogicalPlan) cd.plan());
    } catch (Exception e) {
      log.warn("cannot extract logical plan", e);
      // do nothing
    }
    return Optional.empty();
  }
}
