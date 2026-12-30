/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class SnowflakeUtils {
  public static final String SNOWFLAKE_NAMESPACE_PREFIX = "snowflake://";

  /**
   * Parses the Snowflake full URL to extract the account identifier according to OpenLineage naming
   * specification.
   *
   * <p>Snowflake supports two URL formats:
   *
   * <p>1. Organization-account format (preferred):
   *
   * <ul>
   *   <li>https://orgname-accountname.snowflakecomputing.com → orgname-accountname
   * </ul>
   *
   * <p>Note: Organization-account URLs never include region or cloud information.
   *
   * <p>2. Legacy account locator format:
   *
   * <ul>
   *   <li>https://xy12345.snowflakecomputing.com → xy12345.us-west-2.aws (defaults added for AWS US
   *       West Oregon)
   *   <li>https://xy12345.us-east-1.snowflakecomputing.com → xy12345.us-east-1.aws (cloud derived
   *       from the region)
   *   <li>https://xy12345.us-east-2.aws.snowflakecomputing.com → xy12345.us-east-2.aws
   *   <li>https://xy12345.east-us-2.azure.snowflakecomputing.com → xy12345.east-us-2.azure
   * </ul>
   *
   * <p>This method returns the namespace part for OpenLineage:
   *
   * <ul>
   *   <li>Organization-account format: snowflake://orgname-accountname
   *   <li>Account locator format: snowflake://account_locator.region.cloud
   * </ul>
   *
   * @param sfFullURL The full Snowflake URL or account identifier
   * @return The account identifier according to OpenLineage spec
   */
  @SuppressWarnings("PMD.AvoidLiteralsInIfCondition")
  public static String parseAccountIdentifier(String sfFullURL) {
    String url = sfFullURL;

    // Remove protocol if present
    String lowerUrl = url.toLowerCase(Locale.ROOT);
    if (lowerUrl.startsWith("https://")) {
      url = url.substring(8);
    } else if (lowerUrl.startsWith("http://")) {
      url = url.substring(7);
    }

    // Remove the snowflakecomputing domain if present (.com, .cn, ...), and the
    // privatelink or global marker that can precede it. Host names are
    // case-insensitive, so match case-insensitively. This mirrors
    // fix_account_name in the Python integration-common provider.
    int domainIndex = url.toLowerCase(Locale.ROOT).indexOf(".snowflakecomputing.");
    if (domainIndex > 0) {
      url = url.substring(0, domainIndex);
    }
    while (url.endsWith(".")) {
      url = url.substring(0, url.length() - 1);
    }
    boolean stripped = true;
    while (stripped) {
      stripped = false;
      for (String suffix : new String[] {".privatelink", ".global"}) {
        if (url.toLowerCase(Locale.ROOT).endsWith(suffix)) {
          url = url.substring(0, url.length() - suffix.length());
          stripped = true;
        }
      }
    }

    String[] splitParts = url.split("\\.");

    // Keep each part after the account only once. Airflow appends the
    // connection's region to an account that may already carry it, in forms
    // such as xy12345.us-west-2.aws.us-west-2.
    Map<String, String> rest = new LinkedHashMap<>();
    for (int i = 1; i < splitParts.length; i++) {
      // privatelink/global markers are never region or cloud, wherever they
      // ended up after an appended region
      String lowerPart = splitParts[i].toLowerCase(Locale.ROOT);
      if (!"privatelink".equals(lowerPart) && !"global".equals(lowerPart)) {
        rest.putIfAbsent(lowerPart, splitParts[i]);
      }
    }
    List<String> deduped = new ArrayList<>();
    deduped.add(splitParts[0]);
    deduped.addAll(rest.values());
    String[] parts = deduped.toArray(new String[0]);

    // First part is the account identifier (either orgname-accountname or account_locator)
    String accountPart = parts[0];

    // Check if it's organization-account format (contains hyphen)
    // Organization-account format: orgname-accountname (never has region/cloud in URL)
    // Account locator format: accountlocator[.region[.cloud]]
    // Note: account locators can also contain hyphens, so we also check parts.length == 1
    // to distinguish them from org-account format which has no dots after the account part.
    if (accountPart.contains("-") && parts.length == 1) {
      // Organization-account format - return as-is
      return accountPart;
    }

    // Account locator format - need to include region and cloud
    if (parts.length == 1) {
      // Just account locator, add default region and cloud (AWS US West Oregon)
      return accountPart + ".us-west-2.aws";
    } else if (parts.length == 2) {
      // account_locator.region, derive the cloud from the region
      return accountPart + "." + parts[1] + "." + cloudForRegion(parts[1]);
    } else if (parts.length == 3
        && ("fhplus".equalsIgnoreCase(parts[1]) || "dod".equalsIgnoreCase(parts[1]))) {
      // account_locator.compliance.region (SnowGov), derive the cloud
      return String.join(".", parts) + "." + cloudForRegion(parts[2]);
    } else {
      // Full format: account_locator.region.cloud, or with a compliance segment
      return String.join(".", parts);
    }
  }

  /**
   * Derives the cloud from a Snowflake region ID. AWS region IDs start with two letters and a
   * hyphen and end in {@code -<digit>} (or {@code -<digit>-gov}), Google Cloud ones end in a letter
   * followed by digits, and the rest are Azure.
   */
  private static String cloudForRegion(String region) {
    String lowerRegion = region.toLowerCase(Locale.ROOT);
    if (lowerRegion.matches("[a-z]{2}-.*-\\d+(-gov)?")) {
      return "aws";
    }
    if (lowerRegion.matches(".*[a-z]\\d+")) {
      return "gcp";
    }
    return "azure";
  }

  /**
   * Strips surrounding double quotes from Snowflake identifiers if present.
   *
   * <p>In Snowflake and other SQL databases, double quotes are used as delimiters to preserve case
   * sensitivity or allow special characters in identifiers. The quotes are not part of the actual
   * identifier name and should be removed for normalized dataset and column names.
   *
   * <p>Examples:
   *
   * <ul>
   *   <li>"MyTable" → MyTable
   *   <li>"my_database" → my_database
   *   <li>normal_table → normal_table (no change)
   *   <li>"" → (empty string)
   *   <li>" → " (single quote, not stripped)
   * </ul>
   *
   * @param identifier The identifier that may have surrounding quotes
   * @return The identifier with surrounding quotes removed if present
   */
  public static String stripQuotes(String identifier) {
    if (identifier == null || identifier.length() < 2) {
      return identifier;
    }

    if (identifier.startsWith("\"") && identifier.endsWith("\"")) {
      return identifier.substring(1, identifier.length() - 1);
    }

    return identifier;
  }
}
