/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import java.lang.reflect.Method;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.source.SparkTable;

/**
 * Unwraps the Iceberg {@link Table} from the Spark connector tables Iceberg hands to Spark.
 *
 * <p>{@link SparkTable} is the common case, but it is not the only wrapper. From Iceberg 1.11 on,
 * Iceberg's Spark 4.1 module also ships {@code SparkRewriteTable}, which its rewrite actions read
 * and write through. It extends the package-private {@code BaseSparkTable} rather than {@link
 * SparkTable} and is absent from the Iceberg version this module compiles against, so it - and any
 * similar wrapper - is unwrapped reflectively through its public {@code table()} accessor.
 */
@Slf4j
final class IcebergSparkTables {
  /** The package of Iceberg's Spark connector tables - {@code SparkTable} and its siblings. */
  static final String ICEBERG_SPARK_SOURCE_PACKAGE = "org.apache.iceberg.spark.source.";

  /** Spark 3.3+ wrapper placed around {@link SparkTable} during row-level MERGE/DELETE/UPDATE. */
  private static final String ROW_LEVEL_OPERATION_TABLE_CLASS_NAME =
      "org.apache.spark.sql.connector.write.RowLevelOperationTable";

  private static final String TABLE_ACCESSOR = "table";

  private IcebergSparkTables() {}

  /**
   * Returns the Iceberg table behind a Spark table that belongs to Iceberg's Spark connector, or
   * empty for any other table. Tables from other packages are rejected without reflection, except
   * Spark's {@code RowLevelOperationTable}, which wraps the underlying connector table during
   * {@code MERGE}, {@code DELETE}, and {@code UPDATE}.
   */
  static Optional<Table> fromIcebergSparkTable(
      org.apache.spark.sql.connector.catalog.Table sparkTable) {
    if (sparkTable == null) {
      return Optional.empty();
    }
    if (sparkTable instanceof SparkTable) {
      return Optional.ofNullable(((SparkTable) sparkTable).table());
    }
    String className = sparkTable.getClass().getName();
    if (ROW_LEVEL_OPERATION_TABLE_CLASS_NAME.equals(className)) {
      return unwrapConnectorTable(sparkTable).flatMap(IcebergSparkTables::fromIcebergSparkTable);
    }
    if (!className.startsWith(ICEBERG_SPARK_SOURCE_PACKAGE)) {
      return Optional.empty();
    }
    return fromTableAccessor(sparkTable);
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals") // guard against self-returning wrapper
  private static Optional<org.apache.spark.sql.connector.catalog.Table> unwrapConnectorTable(
      org.apache.spark.sql.connector.catalog.Table wrapper) {
    try {
      Method accessor = wrapper.getClass().getMethod(TABLE_ACCESSOR);
      Object result = accessor.invoke(wrapper);
      if (result instanceof org.apache.spark.sql.connector.catalog.Table && result != wrapper) {
        return Optional.of((org.apache.spark.sql.connector.catalog.Table) result);
      }
    } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
      log.debug("Failed to unwrap connector table from {}", wrapper.getClass().getName(), e);
    }
    return Optional.empty();
  }

  /**
   * Returns the Iceberg table returned by the Spark table's public {@code table()} method, or empty
   * when there is no such method or it does not return an Iceberg table.
   */
  static Optional<Table> fromTableAccessor(
      org.apache.spark.sql.connector.catalog.Table sparkTable) {
    if (sparkTable == null) {
      return Optional.empty();
    }
    String tableClass = sparkTable.getClass().getName();
    try {
      Method accessor = sparkTable.getClass().getMethod(TABLE_ACCESSOR);
      Object result = accessor.invoke(sparkTable);
      if (result instanceof Table) {
        return Optional.of((Table) result);
      } else if (result != null) {
        log.warn(
            "table() method returned non-Table type: {} for table class: {}",
            result.getClass().getName(),
            tableClass);
      }
    } catch (NoSuchMethodException e) {
      log.debug(
          "No table() method found on table type: {}. This may not be an Iceberg table wrapper.",
          tableClass);
    } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
      log.warn("Failed to extract Iceberg Table via reflection from table type: {}", tableClass, e);
    }
    return Optional.empty();
  }
}
