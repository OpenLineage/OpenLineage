/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.catalog;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.dataset.DatasetCompositeFacetsBuilder;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;

public class CatalogUtils {

  /**
   * {@code hasClasses()} probes the classloader, and a miss costs a thrown {@link
   * ClassNotFoundException} with its stack trace. The answer cannot change within a JVM, so it is
   * memoized per handler class - the handler instances themselves are rebuilt per run, since they
   * capture the context.
   */
  private static final Map<Class<?>, Boolean> HAS_CLASSES = new ConcurrentHashMap<>();

  /** Declared after {@code HAS_CLASSES}, which its initializer filters through. */
  private static final List<RelationHandler> SHARED_RELATION_HANDLERS = getSharedRelationHandlers();

  private static final Object CATALOG_HANDLERS_KEY = new Object();

  private static boolean hasClasses(RelationHandler handler) {
    return HAS_CLASSES.computeIfAbsent(handler.getClass(), k -> handler.hasClasses());
  }

  private static List<CatalogHandler> getHandlers(OpenLineageContext context) {
    if (context == null || context.getDatasetBuilderFactory() == null) {
      return java.util.Collections.emptyList();
    }
    Callable<List<CatalogHandler>> loader =
        () ->
            context.getDatasetBuilderFactory().getCatalogHandlers(context).stream()
                .filter(CatalogHandler::hasClasses)
                .collect(Collectors.toList());
    OpenLineageContext.Scope runScope = context.getRunScope();
    return runScope == null
        ? callUnchecked(loader)
        : runScope.computeIfAbsent(CATALOG_HANDLERS_KEY, loader);
  }

  private static List<RelationHandler> getSharedRelationHandlers() {
    List<RelationHandler> handlers = Arrays.asList(new CosmosHandler());
    return handlers.stream().filter(CatalogUtils::hasClasses).collect(Collectors.toList());
  }

  private static List<RelationHandler> getRelationHandlers(OpenLineageContext context) {
    return Stream.concat(
            SHARED_RELATION_HANDLERS.stream(),
            context.getDatasetBuilderFactory().getRelationHandlers(context).stream()
                .filter(CatalogUtils::hasClasses))
        .collect(Collectors.toList());
  }

  public static DatasetIdentifier getDatasetIdentifier(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      Map<String, String> properties) {
    return getDatasetIdentifier(
        DatasetIdentifierContext.builder()
            .context(context)
            .catalog(catalog)
            .identifier(identifier)
            .properties(properties)
            .build());
  }

  public static DatasetIdentifier getDatasetIdentifier(DatasetIdentifierContext ctx) {
    return getDatasetIdentifier(ctx, getHandlers(ctx.getContext()));
  }

  public static DatasetIdentifier getDatasetIdentifier(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      Map<String, String> properties,
      List<CatalogHandler> handlers) {
    return getDatasetIdentifier(
        DatasetIdentifierContext.builder()
            .context(context)
            .catalog(catalog)
            .identifier(identifier)
            .properties(properties)
            .build(),
        handlers);
  }

  public static DatasetIdentifier getDatasetIdentifier(
      DatasetIdentifierContext ctx, List<CatalogHandler> handlers) {
    SparkSession session = ctx.resolveSparkSession();
    DatasetIdentifierContext resolved =
        ctx.getSparkSession() == null && session != null
            ? ctx.toBuilder().sparkSession(session).build()
            : ctx;

    return handlers.stream()
        .filter(handler -> handler.isClass(resolved.getCatalog()))
        .filter(handler -> session != null)
        .map(handler -> handler.getDatasetIdentifier(resolved))
        .findAny()
        .orElseThrow(
            () ->
                new UnsupportedCatalogException(
                    String.format(
                        "Cannot extract dataset for catalog=%s",
                        resolved.getCatalog().getClass().getCanonicalName())));
  }

  public static Optional<CatalogHandler> getCatalogHandler(
      OpenLineageContext context, TableCatalog catalog) {
    Callable<Optional<CatalogHandler>> loader =
        () -> getHandlers(context).stream().filter(handler -> handler.isClass(catalog)).findAny();
    OpenLineageContext.Scope runScope = context == null ? null : context.getRunScope();
    return runScope == null
        ? callUnchecked(loader)
        : runScope.computeIfAbsent(new CatalogKey(catalog), loader);
  }

  /**
   * Loads a Spark table at most once for the active event, delegating to the matching {@link
   * CatalogHandler#loadTable} when available so Iceberg lookups stay isolated from the session
   * cache.
   */
  public static Table loadTable(
      OpenLineageContext context, TableCatalog catalog, Identifier identifier)
      throws NoSuchTableException {
    return loadTable(
        context,
        catalog,
        identifier,
        "spark-table",
        () -> {
          Optional<CatalogHandler> handler =
              context == null ? Optional.empty() : getCatalogHandler(context, catalog);
          if (handler.isPresent()) {
            return handler
                .get()
                .loadTable(
                    DatasetIdentifierContext.builder()
                        .context(context)
                        .catalog(catalog)
                        .identifier(identifier)
                        .build());
          }
          return catalog.loadTable(identifier);
        });
  }

  /**
   * Loads an arbitrary catalog representation at most once for the active event. The operation name
   * distinguishes multiple representations of the same table, such as Spark and Iceberg tables.
   */
  @SneakyThrows
  public static <T> T loadTable(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      String operation,
      Callable<T> loader) {
    OpenLineageContext.Scope eventScope = context == null ? null : context.getEventScope();
    return eventScope == null
        ? loader.call()
        : eventScope.computeIfAbsent(new TableLoadKey(catalog, identifier, operation), loader);
  }

  /**
   * @deprecated Resolves the relation against the version-independent handlers only. Use {@link
   *     #getDatasetIdentifierFromRelation(OpenLineageContext, DataSourceV2Relation)}, which also
   *     consults the handlers contributed by the running Spark version.
   */
  @Deprecated
  public static DatasetIdentifier getDatasetIdentifierFromRelation(DataSourceV2Relation relation) {
    return getDatasetIdentifierFromRelation(relation, SHARED_RELATION_HANDLERS);
  }

  public static DatasetIdentifier getDatasetIdentifierFromRelation(
      OpenLineageContext context, DataSourceV2Relation relation) {
    return getDatasetIdentifierFromRelation(relation, getRelationHandlers(context));
  }

  /**
   * The catalog that owns the relation's table, according to the first {@link RelationHandler} that
   * recognises the relation. Empty when no handler matches or none can recover a catalog.
   */
  public static Optional<RelationHandler.OwningCatalog> getOwningCatalogFromRelation(
      OpenLineageContext context, DataSourceV2Relation relation) {
    return getRelationHandlers(context).stream()
        .filter(handler -> handler.isClass(relation))
        .findAny()
        .flatMap(handler -> handler.getOwningCatalog(relation));
  }

  public static DatasetIdentifier getDatasetIdentifierFromRelation(
      DataSourceV2Relation relation, List<RelationHandler> relationHandlers) {
    return relationHandlers.stream()
        .filter(handler -> handler.isClass(relation))
        .map(handler -> handler.getDatasetIdentifier(relation))
        .findAny()
        .orElseThrow(
            () ->
                new UnsupportedCatalogException(
                    String.format(
                        "Cannot extract dataset from relation=%s relationClass=%s",
                        relation.simpleString(5), relation.getClass().getCanonicalName())));
  }

  public static void addStorageAndCatalogFacets(
      OpenLineageContext context,
      TableCatalog catalog,
      Map<String, String> properties,
      DatasetCompositeFacetsBuilder builder) {
    CatalogUtils.getStorageDatasetFacet(context, catalog, properties)
        .map(storageDatasetFacet -> builder.getFacets().storage(storageDatasetFacet));
    CatalogUtils.getCatalogDatasetFacet(context, catalog, properties)
        .ifPresent(
            catalogDatasetFacet -> {
              builder.getFacets().catalog(catalogDatasetFacet.getCatalogDatasetFacet());
              catalogDatasetFacet
                  .getAdditionalFacets()
                  .forEach((k, v) -> builder.getFacets().put(k, v));
            });
  }

  public static Optional<OpenLineage.StorageDatasetFacet> getStorageDatasetFacet(
      OpenLineageContext context, TableCatalog catalog, Map<String, String> properties) {
    Optional<CatalogHandler> catalogHandler = getCatalogHandler(context, catalog);
    return catalogHandler.isPresent()
        ? catalogHandler.get().getStorageDatasetFacet(properties)
        : Optional.empty();
  }

  public static Optional<CatalogHandler.CatalogWithAdditionalFacets> getCatalogDatasetFacet(
      OpenLineageContext context, TableCatalog catalog, Map<String, String> properties) {
    Optional<CatalogHandler> catalogHandler = getCatalogHandler(context, catalog);
    return catalogHandler.isPresent()
        ? catalogHandler.get().getCatalogDatasetFacet(catalog, properties)
        : Optional.empty();
  }

  public static Optional<String> getDatasetVersion(
      OpenLineageContext context,
      TableCatalog catalog,
      Identifier identifier,
      Map<String, String> properties) {
    return getDatasetVersion(
        DatasetIdentifierContext.builder()
            .context(context)
            .catalog(catalog)
            .identifier(identifier)
            .properties(properties)
            .build());
  }

  public static Optional<String> getDatasetVersion(DatasetIdentifierContext ctx) {
    Optional<CatalogHandler> catalogHandler = getCatalogHandler(ctx.getContext(), ctx.getCatalog());
    return catalogHandler.isPresent()
        ? catalogHandler.get().getDatasetVersion(ctx)
        : Optional.empty();
  }

  @SneakyThrows
  private static <T> T callUnchecked(Callable<T> loader) {
    return loader.call();
  }

  private static final class CatalogKey {
    private final TableCatalog catalog;

    private CatalogKey(TableCatalog catalog) {
      this.catalog = catalog;
    }

    @Override
    @SuppressWarnings("PMD.CompareObjectsWithEquals") // cache keys intentionally use identity
    public boolean equals(Object other) {
      return other instanceof CatalogKey && catalog == ((CatalogKey) other).catalog;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(catalog);
    }
  }

  private static final class TableLoadKey {
    private final TableCatalog catalog;
    private final Class<?> identifierType;
    private final String identifier;
    private final String operation;

    private TableLoadKey(TableCatalog catalog, Identifier identifier, String operation) {
      this.catalog = catalog;
      this.identifierType = identifier.getClass();
      this.identifier =
          String.join("\u0000", identifier.namespace()) + "\u0000" + identifier.name();
      this.operation = operation;
    }

    @Override
    @SuppressWarnings("PMD.CompareObjectsWithEquals") // cache keys intentionally use identity
    public boolean equals(Object other) {
      if (!(other instanceof TableLoadKey)) {
        return false;
      }
      TableLoadKey that = (TableLoadKey) other;
      return catalog == that.catalog
          && identifierType == that.identifierType
          && identifier.equals(that.identifier)
          && operation.equals(that.operation);
    }

    @Override
    public int hashCode() {
      return Objects.hash(System.identityHashCode(catalog), identifierType, identifier, operation);
    }
  }
}
