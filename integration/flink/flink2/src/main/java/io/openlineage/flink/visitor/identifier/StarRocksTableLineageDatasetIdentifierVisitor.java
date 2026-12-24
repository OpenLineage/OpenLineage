/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.flink.visitor.identifier;

import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.jdbc.JdbcDatasetUtils;
import io.openlineage.flink.wrapper.TableLineageDatasetWrapper;
import java.net.URI;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.table.catalog.CatalogBaseTable;

/**
 * Extracts StarRocks SQL table identities using the MySQL-compatible query endpoint.
 *
 * <p>Frontend order follows the existing JDBC naming convention. Use dataset namespace resolvers to
 * map alternate endpoint lists to a stable cluster namespace.
 */
public class StarRocksTableLineageDatasetIdentifierVisitor implements DatasetIdentifierVisitor {
  private static final String JDBC_PREFIX = "jdbc:mysql://";

  @Override
  public boolean isDefinedAt(LineageDataset dataset) {
    // Do not claim incomplete metadata: the converter can retain its logical identity instead.
    return resolve(dataset).isPresent();
  }

  @Override
  public Collection<DatasetIdentifier> apply(LineageDataset dataset) {
    return resolve(dataset).map(Collections::singletonList).orElseGet(Collections::emptyList);
  }

  private Optional<DatasetIdentifier> resolve(LineageDataset dataset) {
    CatalogBaseTable table = new TableLineageDatasetWrapper(dataset).getTable().orElse(null);
    if (table == null) {
      return Optional.empty();
    }
    Map<String, String> options = table.getOptions();
    if (options == null || !"starrocks".equals(options.get("connector"))) {
      return Optional.empty();
    }
    String jdbcUrl = options.get("jdbc-url");
    String database = options.get("database-name");
    String name = options.get("table-name");
    if (jdbcUrl == null
        || database == null
        || database.trim().isEmpty()
        || name == null
        || name.trim().isEmpty()) {
      return Optional.empty();
    }
    // Keep the destination name explicit; paths and queries must never reach utility logs.
    return queryEndpoint(jdbcUrl)
        .map(
            endpoint ->
                JdbcDatasetUtils.getDatasetIdentifier(
                    endpoint, List.of(database, name), new Properties()));
  }

  private Optional<String> queryEndpoint(String jdbcUrl) {
    if (!jdbcUrl.startsWith(JDBC_PREFIX)) {
      return Optional.empty();
    }
    try {
      // A multi-host authority is not a single URI authority, especially for bracketed IPv6.
      String authority = jdbcUrl.substring(JDBC_PREFIX.length()).split("[/?#]", 2)[0];
      if (authority.isEmpty()) {
        return Optional.empty();
      }
      // MySQL URLs may contain a comma-separated list of FE query endpoints.
      for (String endpoint : authority.split(",", -1)) {
        URI uri = URI.create("mysql://" + endpoint);
        if (uri.getHost() == null
            || uri.getRawUserInfo() != null
            || uri.getPort() == 0
            || uri.getPort() > 65535) {
          return Optional.empty();
        }
      }
      return Optional.of(JDBC_PREFIX + authority);
    } catch (IllegalArgumentException e) {
      // Do not log URLs, which can contain credentials. Fall back to the native logical identity.
      return Optional.empty();
    }
  }
}
