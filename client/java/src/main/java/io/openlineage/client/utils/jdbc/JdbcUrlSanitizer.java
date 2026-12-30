/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

class JdbcUrlSanitizer {
  private static final String SLASH_DELIMITER_USER_PASSWORD_REGEX =
      "[A-Za-z0-9_%]+//?[A-Za-z0-9_%]*@";
  private static final String COLON_DELIMITER_USER_PASSWORD_REGEX =
      "([/|,])[A-Za-z0-9_%]+:?[A-Za-z0-9_%]*@";
  // (?s) in the patterns below: a value can contain a newline, e.g. a PEM key
  private static final String SEMICOLON_PARAMS_REGEX = "(?s);.*$";
  // Everything from the first key=value parameter. Any character can be part of the value, so there
  // is no safe place to stop.
  private static final String PARAMS_REGEX =
      "(?s)[,;&:]?(?<![A-Za-z0-9_.\\-])[A-Za-z0-9_.\\-]+\\s*=.*$";
  // '(' or 'address=(' before any other parameter
  private static final String DESCRIPTOR_REGEX = "(?is)^[^=(]*(?:address\\s*=\\s*)?\\(.*";
  // a descriptor parameter that doesn't name the database; its value runs up to the next parameter
  // or the closing parenthesis
  private static final String DESCRIPTOR_PARAMS_REGEX =
      "(?is)[,;&:]?(?<![A-Za-z0-9_.\\-])"
          + "(?!(?:host|port|protocol|address|address_list|description|description_list"
          + "|connect_data|service_name|sid|instance_name)\\s*=)"
          + "[A-Za-z0-9_.\\-]+\\s*="
          + ".*?(?=,\\s*[A-Za-z0-9_.\\-]+\\s*=|\\)\\s*(?:[(),/?]|$)|$)";
  private static final String EMPTY_DESCRIPTOR_GROUP = "\\(\\s*\\)";
  private static final String DESCRIPTOR_LEADING_DELIMITERS = "\\([,;&:]+";
  private static final String DUPLICATED_DELIMITERS = "[,;&:]{2,}";
  private static final String QUERY_PARAMS_REGEX = "(?s)\\?.*$";
  private static final String TRAILING_DELIMITERS = "[:/]+$";

  /**
   * Used for a JDBC URL that no extractor could parse. Connection parameters can carry credentials
   * under any name, so all of them are dropped: everything from the first {@code ;} or {@code
   * key=value} pair, user info and the query string.
   *
   * @param jdbcUrl url to database
   * @return String
   */
  public static String dropSensitiveData(String jdbcUrl) {
    return dropParameters(jdbcUrl, PARAMS_REGEX);
  }

  /**
   * Like {@link #dropSensitiveData}, but keeps a parenthesised descriptor, such as Oracle's {@code
   * (DESCRIPTION=(ADDRESS=(HOST=h)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=s)))} or MySQL's {@code
   * address=(host=h)(port=3306)}: some of its keys name the database, so those are kept and all
   * others are dropped. A URL that only has a parenthesis in a parameter value is not a descriptor.
   *
   * @param jdbcUrl url to database
   * @return String
   */
  public static String dropSensitiveDataKeepingDescriptor(String jdbcUrl) {
    String url = jdbcUrl.replaceAll(SEMICOLON_PARAMS_REGEX, "");
    if (!url.matches(DESCRIPTOR_REGEX)) {
      return dropSensitiveData(url);
    }
    return dropParameters(url, DESCRIPTOR_PARAMS_REGEX)
        .replaceAll(EMPTY_DESCRIPTOR_GROUP, "")
        .replaceAll(DESCRIPTOR_LEADING_DELIMITERS, "(");
  }

  private static String dropParameters(String jdbcUrl, String paramsRegex) {
    return jdbcUrl
        .replaceAll(SEMICOLON_PARAMS_REGEX, "")
        .replaceAll(SLASH_DELIMITER_USER_PASSWORD_REGEX, "@")
        .replaceAll(COLON_DELIMITER_USER_PASSWORD_REGEX, "$1")
        .replaceAll(paramsRegex, "")
        .replaceAll(DUPLICATED_DELIMITERS, "")
        .replaceAll(QUERY_PARAMS_REGEX, "")
        .replaceAll(TRAILING_DELIMITERS, "");
  }
}
