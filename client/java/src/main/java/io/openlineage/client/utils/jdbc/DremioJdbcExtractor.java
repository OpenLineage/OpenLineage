/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Implementation of {@link JdbcExtractor} for Dremio's legacy driver: {@code
 * jdbc:dremio:direct=host[:port][;property=value...]}. The host is a parameter, not an authority.
 */
public class DremioJdbcExtractor implements JdbcExtractor {
  private static final String DEFAULT_PORT = "31010";
  private static final Pattern HOST_PORT = Pattern.compile("(?<host>[^:,]+)(?::(?<port>\\d+))?");

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    return jdbcUri.toLowerCase(Locale.ROOT).startsWith("dremio:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    Optional<String> direct = new JdbcParameters(rawUri, properties).get("direct");
    Matcher matcher = HOST_PORT.matcher(direct.orElse(""));
    if (!matcher.matches()) {
      throw new URISyntaxException(rawUri, "Missing Dremio host");
    }
    String port = Optional.ofNullable(matcher.group("port")).orElse(DEFAULT_PORT);
    return new JdbcLocation(
        "dremio",
        Optional.of(matcher.group("host") + ":" + port),
        Optional.empty(),
        Optional.empty());
  }
}
