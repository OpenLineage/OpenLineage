/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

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
        "jdbc:athena://athena.us-east-1.amazonaws.com:443;OutputLocation=s3://bucket/out"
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
}
