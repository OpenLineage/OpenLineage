/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class JdbcDatasetUtilsTestForAthena {
  private static final String NAMESPACE = "awsathena://athena.us-east-1.amazonaws.com";
  private static final String TABLE = "schema.table1";

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:awsathena://AwsRegion=us-east-1;S3OutputLocation=s3://bucket/out",
        "jdbc:awsathena://S3OutputLocation=s3://bucket/out;User=key;AwsRegion=us-east-1",
        "jdbc:athena://Region=us-east-1;OutputLocation=s3://bucket/out",
        "jdbc:athena://OutputLocation=s3://bucket/out;Region=us-east-1",
        "jdbc:awsathena://athena.us-east-1.amazonaws.com:443;S3OutputLocation=s3://bucket/out",
        "jdbc:athena://athena.us-east-1.amazonaws.com:443;OutputLocation=s3://bucket/out",
        // blank and padded values
        "jdbc:awsathena://AwsRegion=;Region=us-east-1",
        "jdbc:awsathena://athena.us-east-1.amazonaws.com:443;AwsRegion=",
        "jdbc:athena://Region = us-east-1"
      })
  void testGetDatasetIdentifier(String url) {
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, TABLE, new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithRegionInProperties() {
    Properties properties = new Properties();
    properties.setProperty("AwsRegion", "us-east-1");
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:awsathena://S3OutputLocation=s3://bucket/out", TABLE, properties))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithCatalog() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:athena://Region=us-east-1;Catalog=my_catalog", TABLE, new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "my_catalog.schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithFullyQualifiedName() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:athena://Region=us-east-1", "my_catalog.schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "my_catalog.schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithoutRegion() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:awsathena://S3OutputLocation=s3://bucket/out;SessionToken=token",
                TABLE,
                new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "awsathena")
        .hasFieldOrPropertyWithValue("name", TABLE);
  }

  @Test
  void testGetDatasetIdentifierIgnoresParameterNamesInValues() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:athena://OutputLocation=s3://bucket/Region=us-west-2/Catalog=wrong;"
                    + "Region=us-east-1;Catalog=real",
                TABLE,
                new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "real.schema.table1");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:athena://Region=us-east-1;Database=analytics",
        "jdbc:awsathena://AwsRegion=us-east-1;Schema=analytics",
        "jdbc:athena://Region=us-east-1;Catalog=;Database=;Schema=analytics",
        // the last of repeated parameters wins
        "jdbc:athena://Region=us-east-1;Database=dev;Database=analytics"
      })
  void testGetDatasetIdentifierOfOnePartNameUsesConnectionDatabase(String url) {
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, "orders", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.analytics.orders");
  }

  @Test
  void testGetDatasetIdentifierOfOnePartNameUsesDefaultDatabase() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:athena://Region=us-east-1", "orders", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", NAMESPACE)
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.default.orders");
  }

  @Test
  void testGetDatasetIdentifierDoesNotModifyNameParts() {
    String url = "jdbc:athena://Region=us-east-1";
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                url, Collections.singletonList("orders"), new Properties()))
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.default.orders");

    List<String> parts = new ArrayList<>(Arrays.asList("schema", "table1"));
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, parts, new Properties()))
        .hasFieldOrPropertyWithValue("name", "AwsDataCatalog.schema.table1");
    assertThat(parts).containsExactly("schema", "table1");
  }
}
