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
 * Implementation of {@link JdbcExtractor} for Dremio's legacy driver: {@code
 * jdbc:dremio:direct=host[:port][;property=value...]}. The host is a parameter, not an authority.
 */
public class DremioJdbcExtractor implements JdbcExtractor {
  private static final String SCHEME = "dremio";
  private static final String DEFAULT_PORT = "31010";

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    return jdbcUri.toLowerCase(Locale.ROOT).startsWith("dremio:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    Optional<String> direct = new JdbcParameters(rawUri, properties).get("direct");
    if (!direct.isPresent()) {
      throw new URISyntaxException(rawUri, "Missing Dremio host");
    }
    return new OverridingJdbcExtractor(SCHEME, DEFAULT_PORT)
        .extract(SCHEME + "://" + direct.get(), properties);
  }
}
