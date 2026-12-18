/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import static io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg.IcebergHandler.CATALOG_IMPL;
import static io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg.IcebergHandler.TYPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.utils.DatasetIdentifier;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import lombok.SneakyThrows;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.SetEnvironmentVariable;

class S3TablesCatalogTypeHandlerTest {

  private static final String GLUE = "glue";
  private static final String GLUE_ID = "glue.id";
  private static final String FEDERATED_GLUE_ID = "557690578487:s3tablescatalog/my-bucket";

  private final S3TablesCatalogTypeHandler handler = new S3TablesCatalogTypeHandler();

  /** Claims the raw type=glue shorthand config when federation glue.id is present. */
  @Test
  void matchesCatalogType_typeGlueWithFederatedGlueId_returnsTrue() {
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(TYPE, GLUE);
    catalogConf.put(GLUE_ID, FEDERATED_GLUE_ID);

    assertThat(handler.matchesCatalogType(catalogConf)).isTrue();
  }

  /** Matches type case-insensitively when federation glue.id is present. */
  @Test
  void matchesCatalogType_typeGlueUpperCaseWithFederatedGlueId_returnsTrue() {
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(TYPE, "GLUE");
    catalogConf.put(GLUE_ID, FEDERATED_GLUE_ID);

    assertThat(handler.matchesCatalogType(catalogConf)).isTrue();
  }

  /** Explicit non-Glue catalog-impl wins over type=glue even with federation glue.id. */
  @Test
  void matchesCatalogType_typeGlueWithNonGlueCatalogImplAndFederatedGlueId_returnsFalse() {
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(TYPE, GLUE);
    catalogConf.put(CATALOG_IMPL, "org.apache.iceberg.hadoop.HadoopCatalog");
    catalogConf.put(GLUE_ID, FEDERATED_GLUE_ID);

    assertThat(handler.matchesCatalogType(catalogConf)).isFalse();
  }

  /** Plain Glue shorthand without federation signals stays unhandled by S3 Tables. */
  @Test
  void matchesCatalogType_typeGlueWithoutFederationSignals_returnsFalse() {
    Map<String, String> catalogConf = Collections.singletonMap(TYPE, GLUE);

    assertThat(handler.matchesCatalogType(catalogConf)).isFalse();
  }

  /** Produces the S3 Tables bucket ARN identity, location symlink, and s3tables facet metadata. */
  @Test
  @SneakyThrows
  @SetEnvironmentVariable(key = "AWS_DEFAULT_REGION", value = "eu-central-1")
  void getPrimaryIdentifier_typeGlueWithFederatedGlueId_returnsS3TablesArn() {
    SparkSession session = mock(SparkSession.class);
    SparkContext sparkContext = mock(SparkContext.class);
    when(session.sparkContext()).thenReturn(sparkContext);
    when(sparkContext.getConf()).thenReturn(new SparkConf());
    when(sparkContext.hadoopConfiguration()).thenReturn(new Configuration());

    SparkCatalog sparkCatalog = mock(SparkCatalog.class);
    SparkTable sparkTable = mock(SparkTable.class, RETURNS_DEEP_STUBS);
    Identifier identifier = Identifier.of(new String[] {"it_al_prod"}, "tbpiani");
    when(sparkCatalog.name()).thenReturn("s3tablescatalog");
    when(sparkCatalog.loadTable(identifier)).thenReturn(sparkTable);
    when(sparkTable.table().location()).thenReturn("s3://abcd1234ef56--table-s3");

    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(TYPE, GLUE);
    catalogConf.put(GLUE_ID, FEDERATED_GLUE_ID);

    DatasetIdentifier primaryIdentifier =
        handler.getPrimaryIdentifier(session, catalogConf, identifier, sparkCatalog);

    assertThat(handler.getFacetType(catalogConf)).isEqualTo("s3tables");
    assertThat(handler.getSymlinkIdentifiers(session, catalogConf, "it_al_prod.tbpiani")).isEmpty();
    assertThat(primaryIdentifier)
        .hasFieldOrPropertyWithValue(
            "namespace", "arn:aws:s3tables:eu-central-1:557690578487:bucket/my-bucket")
        .hasFieldOrPropertyWithValue("name", "s3tablescatalog.it_al_prod.tbpiani");
    assertThat(primaryIdentifier.getSymlinks())
        .singleElement()
        .hasFieldOrPropertyWithValue("name", "/")
        .hasFieldOrPropertyWithValue("namespace", "s3://abcd1234ef56--table-s3")
        .hasFieldOrPropertyWithValue("type", DatasetIdentifier.SymlinkType.LOCATION);
  }
}
