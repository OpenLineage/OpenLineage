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

class JdbcDatasetUtilsTestForBigQuery {
  private static final String URL = "jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;";

  @ParameterizedTest
  @ValueSource(
      strings = {
        URL + "ProjectId=my-project;OAuthType=0;OAuthServiceAcctEmail=sa@x.iam;OAuthPvtKey=key",
        URL + "OAuthType=2;OAuthAccessToken=token;ProjectId=my-project",
        "jdbc:bigquery://https://bigquery.example.com:443;ProjectId=my-project;OAuthType=3"
      })
  void testGetDatasetIdentifier(String url) {
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, "my_dataset.my_table", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my-project.my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierWithFullyQualifiedName() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "ProjectId=my-project",
                "other-project.my_dataset.my_table",
                new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "other-project.my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierOfOnePartNameUsesDefaultDataset() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "ProjectId=my-project;DefaultDataset=my_dataset",
                "my_table",
                new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my-project.my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierWithProjectInProperties() {
    Properties properties = new Properties();
    properties.setProperty("ProjectId", "my-project");
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "OAuthType=3", "my_dataset.my_table", properties))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my-project.my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierWithoutProject() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "OAuthType=3", "my-project.my_dataset.my_table", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my-project.my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierWithoutProjectUsesDefaultDataset() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "DefaultDataset=my_dataset", "my_table", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my_dataset.my_table");
  }

  @Test
  void testGetDatasetIdentifierWithBlankProjectInUrlUsesProperties() {
    Properties properties = new Properties();
    properties.setProperty("ProjectId", " my-project ");
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                URL + "ProjectId=", "my_dataset.my_table", properties))
        .hasFieldOrPropertyWithValue("namespace", "bigquery")
        .hasFieldOrPropertyWithValue("name", "my-project.my_dataset.my_table");
  }
}
