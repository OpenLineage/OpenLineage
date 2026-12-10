/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.DatasetBuilderFactory;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.Test;
import scala.PartialFunction;

class CatalogUtilsTest {

  /** Builds a context whose factory contributes exactly the given catalog handlers. */
  private static OpenLineageContext contextWithHandlers(CatalogHandler... handlers) {
    DatasetBuilderFactory factory =
        new DatasetBuilderFactory() {
          @Override
          public Collection<PartialFunction<Object, List<OpenLineage.InputDataset>>>
              getInputBuilders(OpenLineageContext ctx) {
            return Collections.emptyList();
          }

          @Override
          public Collection<PartialFunction<Object, List<OpenLineage.OutputDataset>>>
              getOutputBuilders(OpenLineageContext ctx) {
            return Collections.emptyList();
          }

          @Override
          public List<CatalogHandler> getCatalogHandlers(OpenLineageContext ctx) {
            return Arrays.asList(handlers);
          }
        };
    return OpenLineageContext.builder()
        .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
        .meterRegistry(new SimpleMeterRegistry())
        .openLineageConfig(new SparkOpenLineageConfig())
        .datasetBuilderFactory(factory)
        .build();
  }

  /**
   * Mirrors a real context built by the agent's ContextFactory, where {@code datasetBuilderFactory}
   * defaults to {@link DatasetBuilderFactory#EMPTY} (no contributed handlers).
   */
  private static OpenLineageContext emptyContext() {
    OpenLineageContext context = mock(OpenLineageContext.class);
    when(context.getDatasetBuilderFactory()).thenReturn(DatasetBuilderFactory.EMPTY);
    return context;
  }

  @Test
  void testGetCatalogHandlerReturnsTheMatchingHandler() {
    CatalogHandler nonMatching = mock(CatalogHandler.class);
    when(nonMatching.hasClasses()).thenReturn(true);
    when(nonMatching.isClass(any())).thenReturn(false);

    CatalogHandler matching = mock(CatalogHandler.class);
    when(matching.hasClasses()).thenReturn(true);
    when(matching.isClass(any())).thenReturn(true);

    OpenLineageContext context = contextWithHandlers(nonMatching, matching);

    assertEquals(matching, CatalogUtils.getCatalogHandler(context, mock(TableCatalog.class)).get());
  }

  @Test
  void testGetCatalogHandlerEmpty() {
    assertEquals(
        Optional.empty(), CatalogUtils.getCatalogHandler(emptyContext(), mock(TableCatalog.class)));
  }

  @Test
  void testGetCatalogHandlerIncludesFactoryContributedHandlers() {
    CatalogHandler contributed = mock(CatalogHandler.class);
    when(contributed.hasClasses()).thenReturn(true);
    when(contributed.isClass(any())).thenReturn(true);

    OpenLineageContext context = contextWithHandlers(contributed);

    assertEquals(
        contributed, CatalogUtils.getCatalogHandler(context, mock(TableCatalog.class)).get());
  }

  @Test
  void testGetStorageDatasetFacetDelegatesToMatchingHandler() {
    OpenLineage.StorageDatasetFacet facet = mock(OpenLineage.StorageDatasetFacet.class);

    CatalogHandler handler = mock(CatalogHandler.class);
    when(handler.hasClasses()).thenReturn(true);
    when(handler.isClass(any())).thenReturn(true);
    when(handler.getStorageDatasetFacet(any())).thenReturn(Optional.of(facet));

    OpenLineageContext context = contextWithHandlers(handler);

    assertEquals(
        facet,
        CatalogUtils.getStorageDatasetFacet(context, mock(TableCatalog.class), new HashMap<>())
            .get());
  }

  @Test
  void testGetStorageDatasetFacetWhenHandlerUnknown() {
    assertEquals(
        Optional.empty(),
        CatalogUtils.getStorageDatasetFacet(
            emptyContext(), mock(TableCatalog.class), new HashMap<>()));
  }

  @Test
  void testGetDatasetIdentifier() {
    OpenLineageContext context = mock(OpenLineageContext.class);
    CatalogHandler catalogHandler = mock(CatalogHandler.class);
    when(catalogHandler.isClass(any())).thenReturn(true);
    when(catalogHandler.getDatasetIdentifier(any(DatasetIdentifierContext.class)))
        .thenCallRealMethod();
    when(catalogHandler.getDatasetIdentifier(any(), any(), any(), any()))
        .thenReturn(new DatasetIdentifier("name", "namespace"));
    when(context.getSparkSession()).thenReturn(Optional.of(mock(SparkSession.class)));

    DatasetIdentifier datasetIdentifier =
        CatalogUtils.getDatasetIdentifier(
            context,
            mock(TableCatalog.class),
            mock(Identifier.class),
            new HashMap<>(),
            Arrays.asList(catalogHandler));

    assertEquals("name", datasetIdentifier.getName());
    assertEquals("namespace", datasetIdentifier.getNamespace());
  }

  @Test
  void testGetDatasetIdentifierWhenCatalogUnsupported() {
    CatalogHandler catalogHandler = mock(CatalogHandler.class);
    when(catalogHandler.isClass(any())).thenReturn(false);

    assertThrows(
        UnsupportedCatalogException.class,
        () ->
            CatalogUtils.getDatasetIdentifier(
                mock(OpenLineageContext.class),
                mock(TableCatalog.class),
                mock(Identifier.class),
                new HashMap<>(),
                Arrays.asList(catalogHandler)));
  }

  @Test
  void testRunAndEventScopesCacheHandlersPerRunAndTablesPerEvent() throws Exception {
    CatalogHandler handler = mock(CatalogHandler.class);
    when(handler.hasClasses()).thenReturn(true);
    when(handler.isClass(any())).thenReturn(true);
    when(handler.loadTable(any())).thenCallRealMethod();
    OpenLineageContext context = contextWithHandlers(handler);
    TableCatalog catalog = mock(TableCatalog.class);
    Identifier identifier = Identifier.of(new String[] {"namespace"}, "table");
    Table table = mock(Table.class);
    when(catalog.loadTable(identifier)).thenReturn(table);

    try (OpenLineageContext.EventScope ignored = context.openEventScope()) {
      assertEquals(handler, CatalogUtils.getCatalogHandler(context, catalog).get());
      assertEquals(handler, CatalogUtils.getCatalogHandler(context, catalog).get());
      assertEquals(table, CatalogUtils.loadTable(context, catalog, identifier));
      assertEquals(table, CatalogUtils.loadTable(context, catalog, identifier));
    }

    assertEquals(null, context.getEventScope());
    verify(handler, times(1)).hasClasses();
    verify(handler, times(1)).isClass(catalog);
    verify(catalog, times(1)).loadTable(identifier);

    try (OpenLineageContext.EventScope ignored = context.openEventScope()) {
      assertEquals(handler, CatalogUtils.getCatalogHandler(context, catalog).get());
      assertEquals(table, CatalogUtils.loadTable(context, catalog, identifier));
    }

    verify(handler, times(1)).hasClasses();
    verify(handler, times(1)).isClass(catalog);
    verify(catalog, times(2)).loadTable(identifier);
  }

  @Test
  void testOutOfOrderEventScopeCloseDoesNotClobberOrRestoreClosedScope() {
    OpenLineageContext context = contextWithHandlers();

    OpenLineageContext.EventScope first = context.openEventScope();
    OpenLineageContext.Scope firstScope = context.getEventScope();
    OpenLineageContext.EventScope second = context.openEventScope();
    OpenLineageContext.Scope secondScope = context.getEventScope();

    assertEquals(secondScope, context.getEventScope());

    // Closing the superseded first scope must leave the newer second scope active.
    first.close();
    assertEquals(secondScope, context.getEventScope());

    // Closing the second scope must clear eventScope, never restoring the closed first scope.
    second.close();
    assertNull(context.getEventScope());
    assertNotEquals(firstScope, context.getEventScope());
  }

  @Test
  void testGetDatasetIdentifierPassesLoadedTableToHandler() {
    OpenLineageContext context = mock(OpenLineageContext.class);
    SparkSession session = mock(SparkSession.class);
    TableCatalog catalog = mock(TableCatalog.class);
    Identifier identifier = mock(Identifier.class);
    Map<String, String> properties = new HashMap<>();
    Table table = mock(Table.class);
    CatalogHandler catalogHandler = mock(CatalogHandler.class);
    when(catalogHandler.isClass(catalog)).thenReturn(true);
    DatasetIdentifierContext expectedCtx =
        DatasetIdentifierContext.builder()
            .context(context)
            .sparkSession(session)
            .catalog(catalog)
            .identifier(identifier)
            .properties(properties)
            .table(table)
            .build();
    when(catalogHandler.getDatasetIdentifier(expectedCtx))
        .thenReturn(new DatasetIdentifier("loaded-name", "loaded-ns"));
    when(context.getSparkSession()).thenReturn(Optional.of(session));

    DatasetIdentifier datasetIdentifier =
        CatalogUtils.getDatasetIdentifier(
            DatasetIdentifierContext.builder()
                .context(context)
                .catalog(catalog)
                .identifier(identifier)
                .properties(properties)
                .table(table)
                .build(),
            Arrays.asList(catalogHandler));

    assertEquals("loaded-name", datasetIdentifier.getName());
    assertEquals("loaded-ns", datasetIdentifier.getNamespace());
  }

  @Test
  void testGetDatasetVersionPassesLoadedTableToHandler() {
    TableCatalog catalog = mock(TableCatalog.class);
    Identifier identifier = mock(Identifier.class);
    Map<String, String> properties = new HashMap<>();
    Table table = mock(Table.class);
    CatalogHandler handler = mock(CatalogHandler.class);
    when(handler.hasClasses()).thenReturn(true);
    when(handler.isClass(catalog)).thenReturn(true);
    OpenLineageContext context = contextWithHandlers(handler);
    DatasetIdentifierContext ctx =
        DatasetIdentifierContext.builder()
            .context(context)
            .catalog(catalog)
            .identifier(identifier)
            .properties(properties)
            .table(table)
            .build();
    when(handler.getDatasetVersion(ctx)).thenReturn(Optional.of("v1"));

    assertEquals(Optional.of("v1"), CatalogUtils.getDatasetVersion(ctx));
  }
}
