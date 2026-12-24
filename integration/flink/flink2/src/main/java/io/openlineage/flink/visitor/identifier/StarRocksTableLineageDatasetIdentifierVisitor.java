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

/** Extracts StarRocks SQL table identities using the MySQL-compatible query endpoint. */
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
        || name.trim().isEmpty()
        || !isValidQueryEndpoint(jdbcUrl)) {
      return Optional.empty();
    }
    // The configured destination takes precedence over any default database in the JDBC URL.
    // The URL path and query are not part of the identity and must not reach utility logs.
    URI endpoint = URI.create(jdbcUrl.substring("jdbc:".length()));
    String endpointUrl = "jdbc:" + endpoint.getScheme() + "://" + endpoint.getRawAuthority();
    return Optional.of(
        JdbcDatasetUtils.getDatasetIdentifier(
            endpointUrl, List.of(database, name), new Properties()));
  }

  private boolean isValidQueryEndpoint(String jdbcUrl) {
    if (!jdbcUrl.startsWith(JDBC_PREFIX)) {
      return false;
    }
    try {
      String authority = URI.create(jdbcUrl.substring("jdbc:".length())).getRawAuthority();
      if (authority == null || authority.isEmpty()) {
        return false;
      }
      // MySQL URLs may contain a comma-separated list of FE query endpoints.
      for (String endpoint : authority.split(",", -1)) {
        URI uri = URI.create("mysql://" + endpoint);
        if (uri.getHost() == null
            || uri.getRawUserInfo() != null
            || uri.getPort() == 0
            || uri.getPort() > 65535) {
          return false;
        }
      }
      return true;
    } catch (IllegalArgumentException e) {
      // Do not log URLs, which can contain credentials. Fall back to the native logical identity.
      return false;
    }
  }
}
