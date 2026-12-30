/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.util.Locale;
import java.util.Optional;
import java.util.Properties;

/**
 * Implementation of {@link JdbcExtractor} for BigQuery's JDBC drivers (Simba and Google's): {@code
 * jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;ProjectId=...}. The URL names the API
 * endpoint, and the project is a parameter. Without it the namespace is the same, but one- and
 * two-part table names stay without their project.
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
  public JdbcLocation extract(String rawUri, Properties properties) {
    JdbcParameters parameters = new JdbcParameters(rawUri, properties);
    return new DefaultSchemaJdbcLocation(
        NAMESPACE,
        Optional.empty(),
        parameters.get("ProjectId"),
        parameters.get("DefaultDataset")) {
      @Override
      public String toNamespace() {
        return NAMESPACE;
      }
    };
  }
}
