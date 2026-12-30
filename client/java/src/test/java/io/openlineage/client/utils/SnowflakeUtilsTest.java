/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SnowflakeUtilsTest {

  @ParameterizedTest
  @CsvSource({
    // Organization-account format (preferred) - never includes region/cloud in URL
    "https://myorg-myaccount.snowflakecomputing.com, myorg-myaccount",
    "http://myorg-myaccount.snowflakecomputing.com, myorg-myaccount",
    "myorg-myaccount, myorg-myaccount",
    "https://my-org-name-my-account.snowflakecomputing.com, my-org-name-my-account",
    "https://org123-account456.snowflakecomputing.com, org123-account456",
    // Legacy account locator format - return with region.cloud
    // Account locator may contain hyphens — must not be confused with org-account format
    "https://acctlocator-withahyphen.us-west-2.aws.snowflakecomputing.com,"
        + " acctlocator-withahyphen.us-west-2.aws",
    "https://xy12345.snowflakecomputing.com, xy12345.us-west-2.aws",
    "https://xy12345.us-west-2.snowflakecomputing.com, xy12345.us-west-2.aws",
    "https://xy12345.us-west-2.aws.snowflakecomputing.com, xy12345.us-west-2.aws",
    "https://xy12345.east-us-2.azure.snowflakecomputing.com, xy12345.east-us-2.azure",
    "https://abc123.us-central1.gcp.snowflakecomputing.com, abc123.us-central1.gcp",
    "accountlocator, accountlocator.us-west-2.aws",
    "xy12345.us-east-1, xy12345.us-east-1.aws",
    "xy12345.us-east-1.gcp, xy12345.us-east-1.gcp",
    // Private link hosts carry no cloud - derive it from the region
    "https://abc123.west-europe.privatelink.snowflakecomputing.com, abc123.west-europe.azure",
    "abc123.us-central1.privatelink, abc123.us-central1.gcp",
    "xy12345.fhplus.us-gov-west-1.privatelink, xy12345.fhplus.us-gov-west-1.aws",
    "https://xy12345.dod.us-gov-west-1.privatelink.snowflakecomputing.com,"
        + " xy12345.dod.us-gov-west-1.aws",
    "xy12345.fhplus.us-gov-virginia.privatelink, xy12345.fhplus.us-gov-virginia.azure",
    "xy12345.us-west-2-gov.privatelink, xy12345.us-west-2-gov.aws",
    "org-acct.privatelink, org-acct",
    "xy12345.us-east-1.PRIVATELINK, xy12345.us-east-1.aws",
    "https://myorg-myaccount.privatelink.snowflakecomputing.com, myorg-myaccount",
    "https://myorg-myaccount.Privatelink.SNOWFLAKECOMPUTING.COM, myorg-myaccount",
    // Region only - cloud is derived from the region, not always aws
    "xy12345.west-europe, xy12345.west-europe.azure",
    "xy12345.us-central1, xy12345.us-central1.gcp",
    // China hosts end in .snowflakecomputing.cn
    "https://org-acct.snowflakecomputing.cn, org-acct",
    "https://xy12345.cn-northwest-1.aws.snowflakecomputing.cn, xy12345.cn-northwest-1.aws",
    // A repeated region.cloud (Airflow appends the connection region) collapses
    "xy12345.us-west-2.gcp.us-west-2.gcp, xy12345.us-west-2.gcp",
    // Each part after the account is kept only once, in any repeated form
    "xy12345.us-west-2.aws.us-west-2, xy12345.us-west-2.aws",
    "xy12345.us-west-2.us-west-2, xy12345.us-west-2.aws",
    "xy12345.us-west-2.us-west-2.aws, xy12345.us-west-2.aws",
    // The old global account form carries no region or cloud
    "org-acct.global, org-acct",
    "acct-abc123.global.snowflakecomputing.com, acct-abc123",
    "org-acct.privatelink.global, org-acct",
    "org-acct.global., org-acct",
    "xy12345.us-east-1.privatelink.us-east-1, xy12345.us-east-1.aws",
    // Hyphenated locator without cloud, and full host name in any case
    "acctlocator-withahyphen.us-west-2, acctlocator-withahyphen.us-west-2.aws",
    "https://myorg-account.SNOWFLAKECOMPUTING.COM, myorg-account"
  })
  void testParseAccountIdentifier(String input, String expected) {
    String result = SnowflakeUtils.parseAccountIdentifier(input);
    assertEquals(
        expected, result, String.format("Failed to parse account identifier from URL: %s", input));
  }
}
