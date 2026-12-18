/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;

/**
 * Implementation of {@link JdbcExtractor} for BigQuery's JDBC drivers (Simba and Google's): {@code
 * jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;ProjectId=...}. The URL names the API
 * endpoint, and the project is a parameter.
 *
 * @see <a href="https://openlineage.io/docs/spec/naming">Naming conventions</a>
 */
public class BigQueryJdbcExtractor implements JdbcExtractor {
  private static final String NAMESPACE = "bigquery";

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    return jdbcUri.toLowerCase(Locale.ROOT).startsWith("bigquery:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    JdbcParameters parameters = new JdbcParameters(rawUri, properties);
    Optional<String> project = parameters.get("ProjectId");
    if (!project.isPresent()) {
      throw new URISyntaxException(rawUri, "Missing BigQuery ProjectId");
    }
    return new DefaultSchemaJdbcLocation(
        NAMESPACE, Optional.empty(), project, parameters.get("DefaultDataset")) {
      @Override
      public String toNamespace() {
        return NAMESPACE;
      }
    };
  }
}
