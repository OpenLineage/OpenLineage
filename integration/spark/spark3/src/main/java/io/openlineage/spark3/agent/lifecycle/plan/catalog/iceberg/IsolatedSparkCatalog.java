/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import io.openlineage.spark.agent.util.SparkSessionUtils;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.WeakHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.spark.PathIdentifier;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.SparkSessionCatalog;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Loads Iceberg tables for lineage without populating the session's {@link CachingCatalog}.
 *
 * <p>Iceberg is optional at runtime, so this subclass must stay out of the catalog handlers:
 * verifying a handler that instantiates it would load {@link SparkCatalog}.
 */
@Slf4j
final class IsolatedSparkCatalog extends SparkCatalog {

  /**
   * Weakly keyed by the owning {@link SparkCatalog} so each catalog is wrapped and initialized at
   * most once, while still allowing entries to be collected when the session closes. Values must
   * never retain a strong reference back to the key {@link SparkCatalog}.
   */
  private static final Map<SparkCatalog, IsolatedSparkCatalog> ISOLATED_CATALOGS =
      Collections.synchronizedMap(new WeakHashMap<>());

  private final Catalog isolated;

  private IsolatedSparkCatalog(Catalog isolated) {
    this.isolated = isolated;
  }

  @Override
  protected Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
    return isolated;
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity check for isolate() fallback
  static Table loadTable(SparkCatalog catalog, Identifier identifier, SparkSession session)
      throws org.apache.spark.sql.catalyst.analysis.NoSuchTableException {
    Catalog icebergCatalog = catalog.icebergCatalog();
    if (identifier instanceof PathIdentifier
        || !(icebergCatalog instanceof CachingCatalog)
        || overridesCatalogLookup(catalog.getClass())) {
      return catalog.loadTable(identifier);
    }

    IsolatedSparkCatalog lookup = ISOLATED_CATALOGS.get(catalog);
    if (lookup == null) {
      Catalog isolated = isolate(icebergCatalog);
      if (isolated == icebergCatalog) {
        return catalog.loadTable(identifier);
      }

      Optional<SparkSession> resolvedSession = resolveSession(session);
      if (!resolvedSession.isPresent()) {
        log.debug(
            "No SparkSession available to initialize IsolatedSparkCatalog for catalog '{}'; "
                + "falling back to SparkCatalog.loadTable",
            catalog.name());
        return catalog.loadTable(identifier);
      }

      IsolatedSparkCatalog candidate = new IsolatedSparkCatalog(isolated);
      resolvedSession
          .get()
          .withActive(
              () -> {
                candidate.initialize(
                    catalog.name(),
                    new CaseInsensitiveStringMap(
                        Collections.singletonMap(CatalogProperties.CACHE_ENABLED, "false")));
                return null;
              });
      IsolatedSparkCatalog existing = ISOLATED_CATALOGS.putIfAbsent(catalog, candidate);
      lookup = existing != null ? existing : candidate;
    }

    return lookup.loadTable(identifier);
  }

  static boolean hasInnerSparkCatalog(SparkSessionCatalog<?> catalog) {
    return readFieldQuietly(catalog, "icebergCatalog") instanceof SparkCatalog;
  }

  /**
   * Isolates a {@link SparkSessionCatalog#loadTable(Identifier)} lookup without double-probing the
   * Iceberg catalog on non-Iceberg tables. When the underlying {@code icebergCatalog} ({@link
   * SparkCatalog}) and delegate {@code sessionCatalog} ({@link TableCatalog}) fields are present,
   * loads through the isolated {@link SparkCatalog} and falls back directly to {@code
   * sessionCatalog} on {@link NoSuchTableException}.
   */
  static Table loadTable(
      SparkSessionCatalog<?> catalog, Identifier identifier, SparkSession session)
      throws org.apache.spark.sql.catalyst.analysis.NoSuchTableException {
    Object innerIceberg = readFieldQuietly(catalog, "icebergCatalog");
    Object innerSession = readFieldQuietly(catalog, "sessionCatalog");
    if (innerIceberg instanceof SparkCatalog && innerSession instanceof TableCatalog) {
      try {
        return loadTable((SparkCatalog) innerIceberg, identifier, session);
      } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
        return ((TableCatalog) innerSession).loadTable(identifier);
      }
    }

    Catalog icebergCatalog = catalog.icebergCatalog();
    if (icebergCatalog instanceof CachingCatalog) {
      try {
        org.apache.iceberg.Table loaded =
            isolate(icebergCatalog).loadTable(TableIdentifier.parse(identifier.toString()));
        if (loaded != null) {
          return new SparkTable(loaded, false);
        }
      } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
        if (innerSession instanceof TableCatalog) {
          return ((TableCatalog) innerSession).loadTable(identifier);
        }
        return catalog.loadTable(identifier);
      }
    }
    return catalog.loadTable(identifier);
  }

  private static Object readFieldQuietly(Object target, String fieldName) {
    try {
      return FieldUtils.readField(target, fieldName, true);
    } catch (IllegalAccessException | RuntimeException e) {
      log.debug("Could not read field '{}' from {}", fieldName, target.getClass().getName(), e);
      return null;
    }
  }

  static Catalog isolate(Catalog catalog) {
    if (!(catalog instanceof CachingCatalog)) {
      return catalog;
    }

    boolean caseSensitive = true;
    Catalog delegate = catalog;
    while (delegate instanceof CachingCatalog) {
      try {
        // Iceberg exposes neither field on CachingCatalog:
        // https://github.com/apache/iceberg/blob/5f7c992ca673bf41df1d37543b24d646c24568a9/core/src/main/java/org/apache/iceberg/CachingCatalog.java#L63-L64
        Object caseSensitiveValue = FieldUtils.readField(delegate, "caseSensitive", true);
        Object innerCatalog = FieldUtils.readField(delegate, "catalog", true);
        if (!(caseSensitiveValue instanceof Boolean) || !(innerCatalog instanceof Catalog)) {
          log.warn(
              "Could not unwrap CachingCatalog ({}): unexpected field types "
                  + "(caseSensitive={}, catalog={}); falling back to original catalog",
              delegate.getClass().getName(),
              caseSensitiveValue == null ? "null" : caseSensitiveValue.getClass().getName(),
              innerCatalog == null ? "null" : innerCatalog.getClass().getName());
          return catalog;
        }
        caseSensitive &= (Boolean) caseSensitiveValue;
        delegate = (Catalog) innerCatalog;
      } catch (IllegalAccessException | RuntimeException e) {
        log.warn(
            "Could not unwrap CachingCatalog ({}); falling back to original catalog",
            delegate.getClass().getName(),
            e);
        return catalog;
      }
    }

    return new NonCachingCatalogAdapter(delegate, caseSensitive);
  }

  private static Optional<SparkSession> resolveSession(SparkSession session) {
    if (session != null) {
      return Optional.of(session);
    }
    return SparkSessionUtils.activeSession();
  }

  private static boolean overridesCatalogLookup(Class<? extends SparkCatalog> catalogClass) {
    if (catalogClass == SparkCatalog.class) {
      return false;
    }
    return declaringClass(catalogClass, "loadTable", Identifier.class) != SparkCatalog.class
        || declaringClass(catalogClass, "buildIdentifier", Identifier.class) != SparkCatalog.class;
  }

  private static Class<?> declaringClass(
      Class<?> startClass, String methodName, Class<?>... parameterTypes) {
    for (Class<?> current = startClass; current != null; current = current.getSuperclass()) {
      try {
        current.getDeclaredMethod(methodName, parameterTypes);
        return current;
      } catch (NoSuchMethodException ignored) {
        // Continue walking up the class hierarchy.
      }
    }
    return null;
  }

  /**
   * Stateless, non-caching {@link Catalog} adapter that preserves {@link CachingCatalog}'s
   * case-sensitivity and metadata-table resolution rules without allocating a Caffeine cache.
   */
  private static final class NonCachingCatalogAdapter implements Catalog {

    private final Catalog delegate;
    private final boolean caseSensitive;

    private NonCachingCatalogAdapter(Catalog delegate, boolean caseSensitive) {
      this.delegate = delegate;
      this.caseSensitive = caseSensitive;
    }

    @Override
    public String name() {
      return delegate.name();
    }

    @Override
    public List<TableIdentifier> listTables(Namespace namespace) {
      return delegate.listTables(namespace);
    }

    @Override
    @SuppressWarnings(
        "PMD.UseLocaleWithCaseConversions") // TableIdentifier.toLowerCase() has no Locale overload
    public org.apache.iceberg.Table loadTable(TableIdentifier identifier) {
      TableIdentifier canonicalized = caseSensitive ? identifier : identifier.toLowerCase();
      try {
        return delegate.loadTable(canonicalized);
      } catch (NoSuchTableException e) {
        if (canonicalized.hasNamespace()
            && MetadataTableUtils.hasMetadataTableName(canonicalized)) {
          TableIdentifier originTableIdentifier =
              TableIdentifier.of(canonicalized.namespace().levels());
          org.apache.iceberg.Table originTable = delegate.loadTable(originTableIdentifier);
          if (originTable instanceof HasTableOperations) {
            TableOperations ops = ((HasTableOperations) originTable).operations();
            MetadataTableType type = MetadataTableType.from(canonicalized.name());
            return MetadataTableUtils.createMetadataTableInstance(
                ops, delegate.name(), originTableIdentifier, canonicalized, type);
          }
        }
        throw e;
      }
    }

    @Override
    public boolean dropTable(TableIdentifier identifier, boolean purge) {
      throw new UnsupportedOperationException("Read-only isolated catalog adapter");
    }

    @Override
    public void renameTable(TableIdentifier from, TableIdentifier to) {
      throw new UnsupportedOperationException("Read-only isolated catalog adapter");
    }
  }
}
