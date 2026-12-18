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
 * Implementation of {@link JdbcExtractor} for Amazon Athena: the Simba driver ({@code
 * jdbc:awsathena://AwsRegion=...}) and driver 3.x ({@code jdbc:athena://Region=...}). Their URLs
 * name the region in a parameter or in the endpoint host.
 *
 * @see <a href="https://openlineage.io/docs/spec/naming">Naming conventions</a>
 */
public class AthenaJdbcExtractor implements JdbcExtractor {
  private static final String SCHEME = "awsathena";
  private static final String DEFAULT_CATALOG = "AwsDataCatalog";
  private static final String DEFAULT_DATABASE = "default";
  private static final Pattern REGION_HOST =
      Pattern.compile("(?i)^\\w+://athena(?:-fips)?\\.(?<region>[a-z0-9-]+)\\.amazonaws\\.com.*");

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    String uri = jdbcUri.toLowerCase(Locale.ROOT);
    return uri.startsWith("awsathena:") || uri.startsWith("athena:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    JdbcParameters parameters = new JdbcParameters(rawUri, properties);
    Optional<String> region = parameters.get("AwsRegion", "Region");
    if (!region.isPresent()) {
      Matcher host = REGION_HOST.matcher(rawUri.split(";", 2)[0]);
      region = host.matches() ? Optional.of(host.group("region")) : Optional.empty();
    }
    if (!region.isPresent()) {
      throw new URISyntaxException(rawUri, "Missing Athena region");
    }
    return new DefaultSchemaJdbcLocation(
        SCHEME,
        Optional.of(String.format("athena.%s.amazonaws.com", region.get())),
        Optional.of(parameters.get("Catalog").orElse(DEFAULT_CATALOG)),
        Optional.of(parameters.get("Database", "Schema").orElse(DEFAULT_DATABASE)));
  }
}
