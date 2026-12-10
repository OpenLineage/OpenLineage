/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.catalog;

import io.openlineage.spark.api.OpenLineageContext;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import lombok.Value;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;

/**
 * Parameters describing a V2 catalog table lookup (identity, version, or isolated table load).
 *
 * <p>When {@link #table} is present (for example from {@code DataSourceV2Relation.table()}),
 * handlers can read immutable metadata such as table location, and the snapshot version the table
 * instance currently holds, directly without issuing another catalog lookup.
 */
@Value
@Builder(toBuilder = true)
public class DatasetIdentifierContext {
  OpenLineageContext context;
  SparkSession sparkSession;
  TableCatalog catalog;
  Identifier identifier;
  @Builder.Default Map<String, String> properties = Collections.emptyMap();
  Table table;

  public Optional<Table> getLoadedTable() {
    return Optional.ofNullable(table);
  }

  public SparkSession resolveSparkSession() {
    if (sparkSession != null) {
      return sparkSession;
    }
    return context == null ? null : context.getSparkSession().orElse(null);
  }
}
