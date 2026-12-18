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
  private static final Pattern REGION_PARAM =
      Pattern.compile("(?i)(?:^|[;:/])(?:AwsRegion|Region)=(?<region>[a-z0-9-]+)");
  private static final Pattern REGION_HOST =
      Pattern.compile("(?i)://athena(?:-fips)?\\.(?<region>[a-z0-9-]+)\\.amazonaws\\.com");
  private static final Pattern CATALOG_PARAM =
      Pattern.compile("(?i)(?:^|[;:/])Catalog=(?<catalog>[^;]+)");

  @Override
  public boolean isDefinedAt(String jdbcUri) {
    String uri = jdbcUri.toLowerCase(Locale.ROOT);
    return uri.startsWith("awsathena:") || uri.startsWith("athena:");
  }

  @Override
  public JdbcLocation extract(String rawUri, Properties properties) throws URISyntaxException {
    String region =
        find(REGION_PARAM, rawUri, "region")
            .orElseGet(
                () ->
                    property(properties, "AwsRegion")
                        .orElseGet(
                            () ->
                                property(properties, "Region")
                                    .orElseGet(
                                        () -> find(REGION_HOST, rawUri, "region").orElse(null))));
    if (region == null) {
      throw new URISyntaxException(rawUri, "Missing Athena region");
    }
    String catalog =
        find(CATALOG_PARAM, rawUri, "catalog")
            .orElseGet(() -> property(properties, "Catalog").orElse(DEFAULT_CATALOG));

    return new JdbcLocation(
        SCHEME,
        Optional.of(String.format("athena.%s.amazonaws.com", region)),
        Optional.empty(),
        Optional.of(catalog));
  }

  private static Optional<String> find(Pattern pattern, String uri, String group) {
    Matcher matcher = pattern.matcher(uri);
    return matcher.find() ? Optional.of(matcher.group(group)) : Optional.empty();
  }

  private static Optional<String> property(Properties properties, String key) {
    if (properties == null) {
      return Optional.empty();
    }
    return properties.stringPropertyNames().stream()
        .filter(name -> name.equalsIgnoreCase(key))
        .findFirst()
        .map(properties::getProperty);
  }
}
