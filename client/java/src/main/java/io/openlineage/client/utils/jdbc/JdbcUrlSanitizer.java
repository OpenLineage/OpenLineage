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
  private static final String SEMICOLON_PARAMS_REGEX = ";.*$";
  // a key=value parameter; the value runs up to the next parameter, so it can contain ':' (s3://..)
  private static final String PARAMS_REGEX =
      "[,;&:]?(?<![A-Za-z0-9_.\\-])[A-Za-z0-9_.\\-]+="
          + ".*?(?=[,;&:][A-Za-z0-9_.\\-]+=|[,;&()]|$)[,;&:]?";
  private static final String PARAMS_USER_PASSWORD_REGEX =
      "(?i)[,;&:]?(?:user|username|password)=[^,;&:()]+[,;&:]?";
  private static final String DUPLICATED_DELIMITERS = "(\\(\\)){2,}|[,;&:]{2,}";
  private static final String QUERY_PARAMS_REGEX = "\\?.*$";
  private static final String TRAILING_DELIMITERS = "[:/]+$";

  /**
   * Used for a JDBC URL that no extractor could parse. Connection parameters can carry credentials
   * under any name, so all of them are dropped: everything from the first {@code ;}, every other
   * {@code key=value} pair, user info and the query string.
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
   * address=(host=h)(port=3306)}: its keys name the database, so only user and password are dropped
   * from it.
   *
   * @param jdbcUrl url to database
   * @return String
   */
  public static String dropSensitiveDataKeepingDescriptor(String jdbcUrl) {
    String url = jdbcUrl.replaceAll(SEMICOLON_PARAMS_REGEX, "");
    if (!url.contains("(")) {
      return dropSensitiveData(url);
    }
    return dropParameters(url, PARAMS_USER_PASSWORD_REGEX);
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
