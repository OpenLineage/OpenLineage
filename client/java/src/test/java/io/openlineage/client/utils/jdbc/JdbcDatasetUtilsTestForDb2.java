/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Properties;
import org.junit.jupiter.api.Test;

@SuppressWarnings("PMD.AvoidUsingHardCodedIP")
class JdbcDatasetUtilsTestForDb2 {
  @Test
  void testGetDatasetIdentifierWithHost() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:db2://test-host.com", "schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "db2://test-host.com:6789")
        .hasFieldOrPropertyWithValue("name", "schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithIP() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:db2://198.51.100.1", "schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "db2://198.51.100.1:6789")
        .hasFieldOrPropertyWithValue("name", "schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithParameters() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:db2://test-host.com:50000/DB:user=u;password=pwd;currentSchema=S;",
                "schema.table1",
                new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "db2://test-host.com:50000")
        .hasFieldOrPropertyWithValue("name", "DB.schema.table1");
  }
}
