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

class JdbcDatasetUtilsTestForDremio {
  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:dremio:direct=dremio-host:31010",
        "jdbc:dremio:direct=dremio-host",
        "jdbc:dremio:direct=dremio-host:31010;schema=space;token=token",
        "jdbc:dremio:schema=space;direct=dremio-host:31010;password=pwd",
        "jdbc:dremio:direct=dremio-host;password=prefix:direct=other-host"
      })
  void testGetDatasetIdentifier(String url) {
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, "schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "dremio://dremio-host:31010")
        .hasFieldOrPropertyWithValue("name", "schema.table1");
  }

  @Test
  void testGetDatasetIdentifierWithoutDirectHost() {
    assertThat(
            JdbcDatasetUtils.getDatasetIdentifier(
                "jdbc:dremio:zk=zk-host:2181;token=token", "schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "dremio")
        .hasFieldOrPropertyWithValue("name", "schema.table1");
  }
}
