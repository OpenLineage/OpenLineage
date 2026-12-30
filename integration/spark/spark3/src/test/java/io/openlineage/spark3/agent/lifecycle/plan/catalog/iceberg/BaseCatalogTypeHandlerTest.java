/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.DatasetBuilderFactory;
import io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper;
import io.openlineage.spark.agent.lifecycle.plan.catalog.CatalogUtils;
import io.openlineage.spark.agent.lifecycle.plan.catalog.DatasetIdentifierContext;
import io.openlineage.spark.api.DatasetFactory;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark3.agent.lifecycle.plan.DataSourceV2RelationInputOnEndDatasetBuilder;
import io.openlineage.spark3.agent.lifecycle.plan.DataSourceV2ScanRelationOnEndInputDatasetBuilder;
import io.openlineage.spark3.agent.utils.DataSourceV2RelationDatasetExtractor;
import io.openlineage.spark3.agent.utils.DatasetVersionDatasetFacetUtils;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.spark.PathIdentifier;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.SparkSessionCatalog;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import scala.Option;

class BaseCatalogTypeHandlerTest {
  private static final String TABLE_NAME = "events";
  private static final String FIRST_PARQUET = "first.parquet";
  private static final Identifier IDENTIFIER = Identifier.of(new String[] {"db"}, TABLE_NAME);
  private static final TableIdentifier TABLE_IDENTIFIER = TableIdentifier.of("db", TABLE_NAME);
  private static SparkSession session;

  @TempDir Path warehouse;

  private final BaseCatalogTypeHandler handler = new HadoopCatalogTypeHandler();

  @BeforeAll
  static void startSpark(@TempDir Path sparkDirectory) {
    session =
        SparkSession.builder()
            .master("local[1]")
            .appName("iceberg-catalog-lookup-test")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "localhost")
            .config("spark.driver.host", "localhost")
            .config("spark.local.dir", sparkDirectory.toString())
            .config("spark.sql.warehouse.dir", sparkDirectory.resolve("warehouse").toString())
            .getOrCreate();
    session.sparkContext().setLogLevel("WARN");
  }

  @AfterAll
  static void stopSpark() {
    session.stop();
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lookupDoesNotReplaceAnExpiredWriter(boolean sessionCatalog) throws Exception {
    SparkCatalog sparkCatalog = catalog(true);
    Catalog cache = sparkCatalog.icebergCatalog();
    Table writer = createTable(cache);
    append(writer, FIRST_PARQUET);
    long firstSnapshot = writer.currentSnapshot().snapshotId();

    Thread.sleep(1100);
    TableCatalog target = asCatalog(sparkCatalog, sessionCatalog);
    assertThat(handler.getIcebergTable(ctx(session, target, IDENTIFIER)))
        .get()
        .extracting(table -> table.currentSnapshot().snapshotId())
        .isEqualTo(firstSnapshot);

    append(writer, "second.parquet");
    assertThat(cache.loadTable(TABLE_IDENTIFIER).currentSnapshot().snapshotId())
        .isEqualTo(writer.currentSnapshot().snapshotId())
        .isNotEqualTo(firstSnapshot);

    // Repeated isolated lookups must observe the new commit (no caching inside isolated wrapper).
    assertThat(handler.getIcebergTable(ctx(session, target, IDENTIFIER)))
        .get()
        .extracting(table -> table.currentSnapshot().snapshotId())
        .isEqualTo(writer.currentSnapshot().snapshotId());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lookupDoesNotPopulateTheSessionCache(boolean sessionCatalog) {
    SparkCatalog sparkCatalog = catalog(true);
    Catalog cache = sparkCatalog.icebergCatalog();
    createTable(cache);
    cache.invalidateTable(TABLE_IDENTIFIER);

    Table observed =
        handler
            .getIcebergTable(ctx(session, asCatalog(sparkCatalog, sessionCatalog), IDENTIFIER))
            .get();

    assertThat(cache.loadTable(TABLE_IDENTIFIER)).isNotSameAs(observed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lookupPreservesCaseInsensitiveIdentifiers(boolean sessionCatalog) {
    SparkCatalog sparkCatalog = catalog(false);
    Table table = createTable(sparkCatalog.icebergCatalog());
    Identifier uppercase = Identifier.of(new String[] {"DB"}, "EVENTS");

    assertThat(
            handler.getIcebergTable(
                ctx(session, asCatalog(sparkCatalog, sessionCatalog), uppercase)))
        .get()
        .extracting(Table::location)
        .isEqualTo(table.location());
  }

  @Test
  void lookupPreservesMetadataTablesAndSnapshotSelectors() {
    SparkCatalog sparkCatalog = catalog(true);
    Table table = createTable(sparkCatalog.icebergCatalog());
    append(table, FIRST_PARQUET);
    long snapshot = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("audit").createTag("release", snapshot).commit();

    for (String selector :
        new String[] {
          "snapshots",
          "snapshot_id_" + snapshot,
          "at_timestamp_" + table.currentSnapshot().timestampMillis(),
          "branch_audit",
          "tag_release"
        }) {
      Identifier identifier = Identifier.of(new String[] {"db", TABLE_NAME}, selector);
      Optional<Table> expected;
      try {
        expected = IcebergSparkTables.fromIcebergSparkTable(sparkCatalog.loadTable(identifier));
      } catch (NoSuchTableException e) {
        expected = Optional.empty();
      }
      Optional<Table> observed = handler.getIcebergTable(ctx(session, sparkCatalog, identifier));
      assertThat(observed.map(Table::location))
          .as(selector)
          .isEqualTo(expected.map(Table::location));
      assertThat(observed.map(Object::getClass))
          .as(selector)
          .isEqualTo(expected.map(Object::getClass));
    }

    assertThat(
            handler.getIcebergTable(
                ctx(
                    session,
                    sparkCatalog,
                    Identifier.of(new String[] {"db", TABLE_NAME}, "snapshots"))))
        .isPresent();
    assertThat(
            handler.getIcebergTable(
                ctx(
                    session,
                    sparkCatalog,
                    Identifier.of(new String[] {"db", TABLE_NAME}, "snapshot_id_" + snapshot))))
        .isPresent();
  }

  @Test
  void isolatedCatalogPrefersRegularTableOverMetadataTable() {
    TableIdentifier realTableId = TableIdentifier.of("db", TABLE_NAME, "snapshots");
    Table realTable = mock(Table.class);
    Catalog delegate = mock(Catalog.class);
    when(delegate.loadTable(realTableId)).thenReturn(realTable);

    Catalog isolated = IsolatedSparkCatalog.isolate(CachingCatalog.wrap(delegate, true, 1000L));

    assertThat(isolated.loadTable(realTableId)).isSameAs(realTable);
  }

  @Test
  void lookupPreservesPathIdentifiers() {
    SparkCatalog sparkCatalog = catalog(true);
    Table table = createTable(sparkCatalog.icebergCatalog());

    assertThat(
            handler.getIcebergTable(
                ctx(session, sparkCatalog, new PathIdentifier(table.location()))))
        .get()
        .extracting(Table::location)
        .isEqualTo(table.location());
  }

  @Test
  void lookupWorksWithoutActiveOrDefaultSessionWhenSessionIsPassedAndRestoresActiveSession()
      throws Exception {
    SparkCatalog sparkCatalog = catalog(true);
    Table table = createTable(sparkCatalog.icebergCatalog());
    sparkCatalog.icebergCatalog().invalidateTable(TABLE_IDENTIFIER);

    Optional<Table> observed =
        runWithoutDefaultOrActiveSession(
            () -> {
              Optional<Table> result =
                  handler.getIcebergTable(ctx(session, sparkCatalog, IDENTIFIER));
              assertThat(SparkSession.getActiveSession().isDefined()).isFalse();
              return result;
            });

    assertThat(observed).get().extracting(Table::location).isEqualTo(table.location());
    assertThat(sparkCatalog.icebergCatalog().loadTable(TABLE_IDENTIFIER))
        .isNotSameAs(observed.get());
  }

  @Test
  void lookupFallsBackGracefullyWhenNoSessionIsAvailable() throws Exception {
    SparkCatalog sparkCatalog = catalog(true);
    Table table = createTable(sparkCatalog.icebergCatalog());

    Optional<Table> observed =
        runWithoutDefaultOrActiveSession(
            () -> handler.getIcebergTable(ctx(null, sparkCatalog, IDENTIFIER)));

    assertThat(observed).get().extracting(Table::location).isEqualTo(table.location());
  }

  @Test
  void customSparkCatalogOverridingLoadTableIsNotBypassed() {
    AtomicInteger loadTableCalls = new AtomicInteger();
    SparkCatalog custom =
        new SparkCatalog() {
          @Override
          public org.apache.spark.sql.connector.catalog.Table loadTable(Identifier ident)
              throws NoSuchTableException {
            loadTableCalls.incrementAndGet();
            return super.loadTable(ident);
          }
        };
    initCatalog(custom, true);
    Table table = createTable(custom.icebergCatalog());

    assertThat(handler.getIcebergTable(ctx(session, custom, IDENTIFIER)))
        .get()
        .extracting(Table::location)
        .isEqualTo(table.location());
    assertThat(loadTableCalls).hasValue(1);
  }

  @Test
  void customSparkCatalogOverridingBuildIdentifierIsNotBypassed() {
    AtomicInteger buildIdentifierCalls = new AtomicInteger();
    SparkCatalog custom =
        new SparkCatalog() {
          @Override
          protected TableIdentifier buildIdentifier(Identifier identifier) {
            buildIdentifierCalls.incrementAndGet();
            return TABLE_IDENTIFIER;
          }
        };
    initCatalog(custom, true);
    Table table = createTable(custom.icebergCatalog());

    assertThat(
            handler.getIcebergTable(
                ctx(session, custom, Identifier.of(new String[] {"other"}, "alias"))))
        .get()
        .extracting(Table::location)
        .isEqualTo(table.location());
    assertThat(buildIdentifierCalls.get()).isGreaterThanOrEqualTo(1);
  }

  @Test
  void customSparkCatalogOverridingOnlyBuildIcebergCatalogStillGetsCacheIsolation() {
    SparkCatalog custom = countingSparkCatalog(new AtomicInteger());
    Catalog cache = custom.icebergCatalog();
    createTable(cache);
    cache.invalidateTable(TABLE_IDENTIFIER);

    Table observed = handler.getIcebergTable(ctx(session, custom, IDENTIFIER)).get();

    assertThat(cache.loadTable(TABLE_IDENTIFIER)).isNotSameAs(observed);
  }

  @Test
  void nestedCachingCatalogsAreUnwrappedPreservingCaseInsensitivity() {
    HadoopCatalog delegate = new HadoopCatalog();
    delegate.setConf(session.sparkContext().hadoopConfiguration());
    delegate.initialize(
        "nested",
        Collections.singletonMap(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString()));
    Table table = createTable(delegate);

    Catalog nested = CachingCatalog.wrap(CachingCatalog.wrap(delegate, true, 1000L), false, 1000L);
    Catalog isolated = IsolatedSparkCatalog.isolate(nested);

    Table loaded = isolated.loadTable(TableIdentifier.of("DB", "EVENTS"));
    assertThat(loaded.location()).isEqualTo(table.location());
    assertThat(nested.loadTable(TABLE_IDENTIFIER)).isNotSameAs(loaded);
  }

  @Test
  void dataSourceV2RelationLocationAndLoadedVersionReuseRelationTableWithoutCatalogLoad() {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    configureHadoopTestCatalog();

    Table icebergTable = createTable(sparkCatalog.icebergCatalog());
    append(icebergTable, FIRST_PARQUET);
    long expectedSnapshot = icebergTable.currentSnapshot().snapshotId();

    DataSourceV2Relation relation = mock(DataSourceV2Relation.class);
    when(relation.catalog()).thenReturn(Option.apply(sparkCatalog));
    when(relation.identifier()).thenReturn(Option.apply(IDENTIFIER));
    when(relation.table()).thenReturn(new SparkTable(icebergTable, false));

    OpenLineageContext olContext = contextWithIcebergHandler();
    backendLoads.set(0);

    Optional<DatasetIdentifier> directId =
        DataSourceV2RelationDatasetExtractor.getDatasetIdentifier(olContext, relation);
    List<DatasetIdentifier> extendedIds =
        DataSourceV2RelationDatasetExtractor.getDatasetIdentifierExtended(olContext, relation);
    Optional<String> loadedVersion =
        DatasetVersionDatasetFacetUtils.extractVersionFromLoadedDataSourceV2Relation(
            olContext, relation);

    assertThat(directId).isPresent();
    assertThat(directId.get().getName()).isEqualTo(icebergTable.location());
    assertThat(directId.get().getSymlinks())
        .anySatisfy(symlink -> assertThat(symlink.getName()).isEqualTo("db.events"));
    assertThat(extendedIds).containsExactly(directId.get());
    assertThat(loadedVersion).contains(Long.toString(expectedSnapshot));
    assertThat(backendLoads)
        .as("location and START loaded-version extraction must not hit the catalog")
        .hasValue(0);

    // Output versions still read fresh from the isolated catalog.
    Optional<String> freshVersion =
        DatasetVersionDatasetFacetUtils.extractVersionFromDataSourceV2Relation(olContext, relation);
    assertThat(freshVersion).contains(Long.toString(expectedSnapshot));
    assertThat(backendLoads).hasValue(1);
  }

  @Test
  void endInputBuildersReadVersionFromRelationTableWithoutCatalogLoad() {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    configureHadoopTestCatalog();
    Table icebergTable = createTable(sparkCatalog.icebergCatalog());
    append(icebergTable, FIRST_PARQUET);
    String expectedVersion = Long.toString(icebergTable.currentSnapshot().snapshotId());

    DataSourceV2Relation relation = mock(DataSourceV2Relation.class);
    when(relation.catalog()).thenReturn(Option.apply(sparkCatalog));
    when(relation.identifier()).thenReturn(Option.apply(IDENTIFIER));
    when(relation.table()).thenReturn(new SparkTable(icebergTable, false));
    when(relation.schema()).thenReturn(new StructType());
    DataSourceV2ScanRelation scan = mock(DataSourceV2ScanRelation.class);
    when(scan.relation()).thenReturn(relation);

    OpenLineageContext olContext = contextWithIcebergHandler();
    backendLoads.set(0);

    assertThat(endInputVersions(olContext, relation, scan)).containsOnly(expectedVersion);
    assertThat(backendLoads).as("END input versions must not hit the catalog").hasValue(0);

    append(icebergTable, "second.parquet");
    List<String> postCommitVersions = endInputVersions(olContext, relation, scan);
    String postCommitVersion = Long.toString(icebergTable.currentSnapshot().snapshotId());

    assertThat(postCommitVersions)
        .as("a commit through the same table instance shows as the post-commit snapshot")
        .containsOnly(postCommitVersion);
    assertThat(backendLoads).hasValue(0);
  }

  @Test
  void endInputVersionIsDroppedWithoutCatalogRetryWhenSnapshotReadFails() {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    Table icebergTable = mock(Table.class);
    when(icebergTable.currentSnapshot()).thenThrow(new IllegalStateException("refresh failed"));
    SparkTable sparkTable = mock(SparkTable.class);
    when(sparkTable.table()).thenReturn(icebergTable);
    when(sparkTable.properties()).thenReturn(Collections.emptyMap());

    DataSourceV2Relation relation = mock(DataSourceV2Relation.class);
    when(relation.catalog()).thenReturn(Option.apply(sparkCatalog));
    when(relation.identifier()).thenReturn(Option.apply(IDENTIFIER));
    when(relation.table()).thenReturn(sparkTable);

    assertThat(
            DatasetVersionDatasetFacetUtils.extractVersionFromLoadedDataSourceV2Relation(
                contextWithIcebergHandler(), relation))
        .isEmpty();
    assertThat(backendLoads).hasValue(0);
  }

  private List<String> endInputVersions(
      OpenLineageContext olContext, DataSourceV2Relation relation, DataSourceV2ScanRelation scan) {
    DatasetFactory<InputDataset> factory = DatasetFactory.input(olContext);
    List<InputDataset> datasets = new ArrayList<>();
    try (OpenLineageContext.EventScope ignored = olContext.openEventScope()) {
      datasets.addAll(
          new DataSourceV2RelationInputOnEndDatasetBuilder(olContext, factory).apply(relation));
      datasets.addAll(
          new DataSourceV2ScanRelationOnEndInputDatasetBuilder(olContext, factory).apply(scan));
    }
    assertThat(datasets).hasSize(2);
    return datasets.stream()
        .map(dataset -> dataset.getFacets().getVersion().getDatasetVersion())
        .collect(Collectors.toList());
  }

  @Test
  void loadedVersionFallsBackToCatalogForNonIcebergRelationTable() {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    Table icebergTable = createTable(sparkCatalog.icebergCatalog());
    append(icebergTable, FIRST_PARQUET);

    org.apache.spark.sql.connector.catalog.Table nonIcebergTable =
        mock(org.apache.spark.sql.connector.catalog.Table.class);
    when(nonIcebergTable.properties()).thenReturn(Collections.emptyMap());
    DataSourceV2Relation relation = mock(DataSourceV2Relation.class);
    when(relation.catalog()).thenReturn(Option.apply(sparkCatalog));
    when(relation.identifier()).thenReturn(Option.apply(IDENTIFIER));
    when(relation.table()).thenReturn(nonIcebergTable);

    OpenLineageContext olContext = contextWithIcebergHandler();
    backendLoads.set(0);

    assertThat(
            DatasetVersionDatasetFacetUtils.extractVersionFromLoadedDataSourceV2Relation(
                olContext, relation))
        .contains(Long.toString(icebergTable.currentSnapshot().snapshotId()));
    assertThat(backendLoads).hasValue(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void catalogUtilsLoadTableIsolatesIcebergLookupsForDirectCallers(boolean sessionCatalog)
      throws Exception {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    Catalog cache = sparkCatalog.icebergCatalog();
    createTable(cache);
    cache.invalidateTable(TABLE_IDENTIFIER);
    backendLoads.set(0);

    TableCatalog delegateSessionCatalog = mock(TableCatalog.class);
    TableCatalog target =
        sessionCatalog
            ? realSparkSessionCatalog(sparkCatalog, delegateSessionCatalog)
            : sparkCatalog;

    OpenLineageContext olContext = contextWithIcebergHandler();
    try (OpenLineageContext.EventScope ignored = olContext.openEventScope()) {
      org.apache.spark.sql.connector.catalog.Table loaded =
          CatalogUtils.loadTable(olContext, target, IDENTIFIER);

      assertThat(loaded).isInstanceOf(SparkTable.class);
      // Follow-up handler lookup in the same event reuses the isolated load (1 backend load total).
      assertThat(
              handler.getIcebergTable(
                  DatasetIdentifierContext.builder()
                      .context(olContext)
                      .sparkSession(session)
                      .catalog(target)
                      .identifier(IDENTIFIER)
                      .build()))
          .isPresent();
      assertThat(backendLoads).hasValue(1);
      assertThat(cache.loadTable(TABLE_IDENTIFIER)).isNotSameAs(((SparkTable) loaded).table());
    }
  }

  @Test
  void sparkSessionCatalogLoadTableFallsBackToDelegateWithoutDoubleProbingIceberg()
      throws Exception {
    Identifier nonIcebergId = Identifier.of(new String[] {"db"}, "hive_table");
    TableIdentifier nonIcebergTableId = TableIdentifier.of("db", "hive_table");
    AtomicInteger targetProbes = new AtomicInteger();
    SparkCatalog sparkCatalog =
        new SparkCatalog() {
          @Override
          protected Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
            HadoopCatalog counting =
                new HadoopCatalog() {
                  @Override
                  public Table loadTable(TableIdentifier ident) {
                    if (nonIcebergTableId.equals(ident)) {
                      targetProbes.incrementAndGet();
                    }
                    return super.loadTable(ident);
                  }
                };
            counting.setConf(SparkUtil.hadoopConfCatalogOverrides(SparkSession.active(), name));
            counting.initialize(name, options.asCaseSensitiveMap());
            return counting;
          }
        };
    initCatalog(sparkCatalog, true);
    org.apache.spark.sql.connector.catalog.Table hiveTable =
        mock(org.apache.spark.sql.connector.catalog.Table.class);
    TableCatalog delegateSessionCatalog = mock(TableCatalog.class);
    when(delegateSessionCatalog.loadTable(nonIcebergId)).thenReturn(hiveTable);

    SparkSessionCatalog<?> sessionCatalog =
        realSparkSessionCatalog(sparkCatalog, delegateSessionCatalog);

    OpenLineageContext olContext = contextWithIcebergHandler();
    org.apache.spark.sql.connector.catalog.Table loaded =
        CatalogUtils.loadTable(olContext, sessionCatalog, nonIcebergId);

    assertThat(loaded).isSameAs(hiveTable);
    assertThat(targetProbes)
        .as("non-Iceberg fallback must not re-probe Iceberg via SparkSessionCatalog.loadTable")
        .hasValue(1);
  }

  @Test
  void icebergHandlerGetDatasetIdentifierFallsBackToHandlerContextSession() {
    SparkCatalog sparkCatalog = catalog(true);
    configureHadoopTestCatalog();
    Table icebergTable = createTable(sparkCatalog.icebergCatalog());

    IcebergHandler icebergHandler = new IcebergHandler(contextWithIcebergHandler());
    DatasetIdentifier di =
        icebergHandler.getDatasetIdentifier(
            DatasetIdentifierContext.builder()
                .catalog(sparkCatalog)
                .identifier(IDENTIFIER)
                .table(new SparkTable(icebergTable, false))
                .build());

    assertThat(di.getName()).isEqualTo(icebergTable.location());
  }

  @Test
  void catalogTypeHandlersPreserveSymlinksWhenReusingLoadedTable() {
    SparkCatalog sparkCatalog =
        new SparkCatalog() {
          @Override
          public org.apache.spark.sql.connector.catalog.Table loadTable(Identifier ident) {
            throw new AssertionError("loadTable should not be called when loadedTable is provided");
          }
        };
    initCatalog(sparkCatalog, true);
    Table icebergTable = mock(Table.class);
    when(icebergTable.location()).thenReturn("s3://bucket/warehouse/db/events");
    DatasetIdentifierContext loadedCtx =
        DatasetIdentifierContext.builder()
            .sparkSession(session)
            .catalog(sparkCatalog)
            .identifier(IDENTIFIER)
            .table(new SparkTable(icebergTable, false))
            .build();

    Map<String, String> restConf = new HashMap<>();
    restConf.put(IcebergHandler.TYPE, "rest");
    restConf.put(CatalogProperties.URI, "https://rest.example.com");
    DatasetIdentifier restId =
        new RestCatalogTypeHandler().getPrimaryIdentifier(loadedCtx, restConf);
    assertThat(restId.getNamespace()).isEqualTo("s3://bucket");
    assertThat(restId.getName()).isEqualTo("warehouse/db/events");

    Map<String, String> hiveConf = new HashMap<>();
    hiveConf.put(IcebergHandler.TYPE, "hive");
    hiveConf.put(CatalogProperties.URI, "thrift://metastore:9083");
    DatasetIdentifier hiveId =
        new HiveCatalogTypeHandler().getPrimaryIdentifier(loadedCtx, hiveConf);
    assertThat(hiveId.getNamespace()).isEqualTo("s3://bucket");
    assertThat(hiveId.getName()).isEqualTo("warehouse/db/events");
    assertThat(hiveId.getSymlinks())
        .anySatisfy(s -> assertThat(s.getNamespace()).isEqualTo("hive://metastore:9083"));

    Map<String, String> snowflakeConf = new HashMap<>();
    snowflakeConf.put(IcebergHandler.TYPE, "rest");
    snowflakeConf.put(
        CatalogProperties.URI, "https://acct.snowflakecomputing.com/polaris/api/catalog");
    snowflakeConf.put(CatalogProperties.WAREHOUSE_LOCATION, "my_wh");
    DatasetIdentifier snowflakeId =
        new SnowflakeCatalogTypeHandler().getPrimaryIdentifier(loadedCtx, snowflakeConf);
    assertThat(snowflakeId.getName()).isEqualTo("MY_WH.DB.EVENTS");
    assertThat(snowflakeId.getSymlinks())
        .anySatisfy(s -> assertThat(s.getName()).isEqualTo("warehouse/db/events"));
  }

  @Test
  void isolatedSparkCatalogIsReusedPerSparkCatalog() throws Exception {
    SparkCatalog sparkCatalog = catalog(true);
    Table table = createTable(sparkCatalog.icebergCatalog());

    assertThat(handler.getIcebergTable(ctx(session, sparkCatalog, IDENTIFIER)))
        .get()
        .extracting(Table::location)
        .isEqualTo(table.location());

    // After the first lookup caches the IsolatedSparkCatalog, a second lookup works even when no
    // SparkSession is passed or active/default because initialize() does not run again.
    Optional<Table> second =
        runWithoutDefaultOrActiveSession(
            () -> handler.getIcebergTable(ctx(null, sparkCatalog, IDENTIFIER)));

    assertThat(second).get().extracting(Table::location).isEqualTo(table.location());
    assertThat(sparkCatalog.icebergCatalog().loadTable(TABLE_IDENTIFIER)).isNotSameAs(second.get());
  }

  @Test
  void eventScopeDeduplicatesIsolatedIcebergLoadsWithinOneEventAndRefreshesAcrossEvents() {
    AtomicInteger backendLoads = new AtomicInteger();
    SparkCatalog sparkCatalog = countingSparkCatalog(backendLoads);
    Catalog cache = sparkCatalog.icebergCatalog();
    Table table = createTable(cache);
    append(table, FIRST_PARQUET);
    long firstSnapshot = table.currentSnapshot().snapshotId();
    cache.invalidateTable(TABLE_IDENTIFIER);
    backendLoads.set(0);

    OpenLineageContext olContext = contextWithIcebergHandler();
    DatasetIdentifierContext lookupCtx =
        DatasetIdentifierContext.builder()
            .context(olContext)
            .sparkSession(session)
            .catalog(sparkCatalog)
            .identifier(IDENTIFIER)
            .build();

    Table firstEventTable;
    try (OpenLineageContext.EventScope ignored = olContext.openEventScope()) {
      Table first = handler.getIcebergTable(lookupCtx).get();
      Table second = handler.getIcebergTable(lookupCtx).get();
      assertThat(second).isSameAs(first);
      firstEventTable = first;
    }

    assertThat(firstEventTable.currentSnapshot().snapshotId()).isEqualTo(firstSnapshot);
    assertThat(backendLoads).hasValue(1);
    assertThat(cache.loadTable(TABLE_IDENTIFIER)).isNotSameAs(firstEventTable);

    append(table, "second.parquet");
    long secondSnapshot = table.currentSnapshot().snapshotId();
    backendLoads.set(0);

    Table secondEventTable;
    try (OpenLineageContext.EventScope ignored = olContext.openEventScope()) {
      secondEventTable = handler.getIcebergTable(lookupCtx).get();
    }

    assertThat(secondEventTable.currentSnapshot().snapshotId()).isEqualTo(secondSnapshot);
    assertThat(backendLoads).hasValue(1);
  }

  private static DatasetIdentifierContext ctx(
      SparkSession sparkSession, TableCatalog catalog, Identifier identifier) {
    return DatasetIdentifierContext.builder()
        .sparkSession(sparkSession)
        .catalog(catalog)
        .identifier(identifier)
        .build();
  }

  private static <T> T runWithoutDefaultOrActiveSession(Supplier<T> action) throws Exception {
    SparkSession previousDefault = SparkSession.getDefaultSession().getOrElse(() -> null);
    try {
      SparkSession.clearDefaultSession();
      return CompletableFuture.supplyAsync(
              () -> {
                SparkSession.clearActiveSession();
                return action.get();
              })
          .get(10, TimeUnit.SECONDS);
    } finally {
      if (previousDefault != null) {
        SparkSession.setDefaultSession(previousDefault);
      }
    }
  }

  private OpenLineageContext contextWithIcebergHandler() {
    DatasetBuilderFactory factory = mock(DatasetBuilderFactory.class);
    OpenLineageContext olContext =
        OpenLineageContext.builder()
            .sparkSession(session)
            .sparkContext(session.sparkContext())
            .openLineage(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI))
            .meterRegistry(new SimpleMeterRegistry())
            .openLineageConfig(new SparkOpenLineageConfig())
            .datasetBuilderFactory(factory)
            .sparkExtensionVisitorWrapper(mock(SparkOpenLineageExtensionVisitorWrapper.class))
            .build();
    when(factory.getCatalogHandlers(olContext))
        .thenReturn(Collections.singletonList(new IcebergHandler(olContext)));
    return olContext;
  }

  private SparkCatalog countingSparkCatalog(AtomicInteger backendLoads) {
    SparkCatalog sparkCatalog =
        new SparkCatalog() {
          @Override
          protected Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
            HadoopCatalog counting =
                new HadoopCatalog() {
                  @Override
                  public Table loadTable(TableIdentifier ident) {
                    backendLoads.incrementAndGet();
                    return super.loadTable(ident);
                  }
                };
            counting.setConf(SparkUtil.hadoopConfCatalogOverrides(SparkSession.active(), name));
            counting.initialize(name, options.asCaseSensitiveMap());
            return counting;
          }
        };
    initCatalog(sparkCatalog, true);
    return sparkCatalog;
  }

  private SparkCatalog catalog(boolean caseSensitive) {
    SparkCatalog catalog = new SparkCatalog();
    initCatalog(catalog, caseSensitive);
    return catalog;
  }

  private void initCatalog(SparkCatalog catalog, boolean caseSensitive) {
    Map<String, String> options = new HashMap<>();
    options.put(IcebergHandler.TYPE, "hadoop");
    options.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    options.put(CatalogProperties.CACHE_EXPIRATION_INTERVAL_MS, "1000");
    options.put(CatalogProperties.CACHE_CASE_SENSITIVE, Boolean.toString(caseSensitive));
    catalog.initialize("test", new CaseInsensitiveStringMap(options));
  }

  private SparkSessionCatalog<?> realSparkSessionCatalog(
      SparkCatalog innerIcebergCatalog, TableCatalog delegateSessionCatalog) throws Exception {
    SparkSessionCatalog<?> sessionCatalog = new SparkSessionCatalog<>();
    org.apache.commons.lang3.reflect.FieldUtils.writeField(
        sessionCatalog, "icebergCatalog", innerIcebergCatalog, true);
    org.apache.commons.lang3.reflect.FieldUtils.writeField(
        sessionCatalog, "sessionCatalog", delegateSessionCatalog, true);
    return sessionCatalog;
  }

  private TableCatalog asCatalog(SparkCatalog catalog, boolean sessionCatalog) {
    if (!sessionCatalog) {
      return catalog;
    }
    SparkSessionCatalog<?> wrapper = mock(SparkSessionCatalog.class);
    when(wrapper.icebergCatalog()).thenReturn(catalog.icebergCatalog());
    return wrapper;
  }

  private void configureHadoopTestCatalog() {
    session.conf().set("spark.sql.catalog.test.type", "hadoop");
    session.conf().set("spark.sql.catalog.test.warehouse", warehouse.toString());
  }

  private Table createTable(Catalog catalog) {
    return catalog.createTable(
        TABLE_IDENTIFIER, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
  }

  private void append(Table table, String filename) {
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath(warehouse.resolve(filename).toString())
                .withFileSizeInBytes(1)
                .withRecordCount(1)
                .build())
        .commit();
  }
}
