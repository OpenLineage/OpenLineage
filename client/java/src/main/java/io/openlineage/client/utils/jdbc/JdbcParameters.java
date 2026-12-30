/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Reads {@code key=value} connection parameters of URLs that separate them with {@code ;}, such as
 * {@code awsathena://AwsRegion=us-east-1;S3OutputLocation=s3://bucket/out}. Only top-level
 * parameters are read: a value can contain {@code /}, {@code :} or {@code =} without being taken
 * for another parameter. Blank values count as missing, and the last of repeated parameters wins.
 */
final class JdbcParameters {
  private static final Pattern SCHEME_PREFIX = Pattern.compile("^[A-Za-z0-9+.\\-]+:(?://)?");

  private final Map<String, String> url = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
  private final Properties properties;

  JdbcParameters(String uri, Properties properties) {
    String parameters = SCHEME_PREFIX.matcher(uri).replaceFirst("");
    for (String parameter : parameters.split(";")) {
      int separator = parameter.indexOf('=');
      if (separator > 0) {
        String value = parameter.substring(separator + 1).trim();
        if (!value.isEmpty()) {
          url.put(parameter.substring(0, separator).trim(), value);
        }
      }
    }
    this.properties = properties;
  }

  /** The first of {@code keys} found, in the URL first and then in the connection properties. */
  Optional<String> get(String... keys) {
    for (String key : keys) {
      if (url.containsKey(key)) {
        return Optional.of(url.get(key));
      }
    }
    for (String key : keys) {
      Optional<String> property = property(key);
      if (property.isPresent()) {
        return property;
      }
    }
    return Optional.empty();
  }

  private Optional<String> property(String key) {
    if (properties == null) {
      return Optional.empty();
    }
    return properties.stringPropertyNames().stream()
        .filter(name -> name.equalsIgnoreCase(key))
        .map(name -> properties.getProperty(name).trim())
        .filter(value -> !value.isEmpty())
        .findFirst();
  }
}
