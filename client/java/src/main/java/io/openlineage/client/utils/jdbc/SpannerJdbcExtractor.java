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
 * Implementation of {@link JdbcExtractor} for Cloud Spanner: {@code
 * jdbc:cloudspanner:[//host:port]/projects/{project}/instances/{instance}/databases/{database}}.
 *
 * @see <a href="https://openlineage.io/docs/spec/naming">Naming conventions</a>
 */
public class SpannerJdbcExtractor implements JdbcExtractor {
  private static final Pattern URL_FORMAT =
      Pattern.compile(
          "(?is)^cloudspanner:(?://[^/]*)?/projects/(?<project>[^/;?]+)"
              + "/instances/(?<instance>[^/;?]+)/databases/(?<database>[^/;?]+).*");

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    return jdbcUri.toLowerCase(Locale.ROOT).startsWith("cloudspanner:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    Matcher matcher = URL_FORMAT.matcher(rawUri);
    if (!matcher.matches()) {
      throw new URISyntaxException(rawUri, "Failed to parse Spanner jdbc url");
    }
    return new JdbcLocation(
        "spanner",
        Optional.of(matcher.group("project") + ":" + matcher.group("instance")),
        Optional.empty(),
        Optional.of(matcher.group("database")));
  }
}
