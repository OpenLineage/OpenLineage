/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Properties;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class JdbcDatasetUtilsTestForSpanner {
  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-db",
        "jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-db;"
            + "credentials=/path/key.json;oauthToken=token",
        "jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-db?lenient=true",
        "jdbc:cloudspanner://localhost:9010/projects/my-project/instances/my-instance/databases/"
            + "my-db;usePlainText=true",
        "jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-db;"
            + "credentials=line1\nline2"
      })
  void testGetDatasetIdentifier(String url) {
    assertThat(JdbcDatasetUtils.getDatasetIdentifier(url, "schema.table1", new Properties()))
        .hasFieldOrPropertyWithValue("namespace", "spanner://my-project:my-instance")
        .hasFieldOrPropertyWithValue("name", "my-db.schema.table1");
  }
}
