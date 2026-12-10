/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mockStatic;

import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.SetEnvironmentVariable;
import org.mockito.MockedStatic;

class S3TablesUtilsTest {
  private static final String CATALOG_IMPL = "catalog-impl";
  private static final String TYPE = "type";
  private static final String GLUE = "glue";
  private static final String GLUE_ID = "glue.id";
  private static final String FEDERATED_GLUE_ID = "557690578487:s3tablescatalog/my-bucket";
  private static final String AWS_DEFAULT_REGION = "AWS_DEFAULT_REGION";
  private static final String EU_CENTRAL_1 = "eu-central-1";
  private static final String WAREHOUSE = "warehouse";
  private static final String HIVE_METASTORE_GLUE_CATALOG_ID = "hive.metastore.glue.catalogid";

  @Test
  void matchesS3TablesCatalogConfig_ModeA_S3TablesCatalogImpl() {
    Map<String, String> conf = new HashMap<>();
    conf.put(CATALOG_IMPL, "software.amazon.s3tables.iceberg.S3TablesCatalog");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  @Test
  void matchesS3TablesCatalogConfig_S3TablesArnWarehouse() {
    Map<String, String> conf = new HashMap<>();
    conf.put(WAREHOUSE, "arn:aws:s3tables:eu-central-1:557690578487:bucket/my-bucket");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  @Test
  void matchesS3TablesCatalogConfig_ModeB_RestEndpoint() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, "rest");
    conf.put("uri", "https://s3tables.eu-central-1.amazonaws.com/iceberg");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  @Test
  void matchesS3TablesCatalogConfig_ModeB_SigningName() {
    Map<String, String> conf = new HashMap<>();
    conf.put("signing-name", "s3tables");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  @Test
  void matchesS3TablesCatalogConfig_ModeC_FederationWarehouse() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, "rest");
    conf.put(WAREHOUSE, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  @Test
  void matchesS3TablesCatalogConfig_ModeD_GlueImplPlusFederationId() {
    Map<String, String> conf = new HashMap<>();
    conf.put(CATALOG_IMPL, "org.apache.iceberg.aws.glue.GlueCatalog");
    conf.put(GLUE_ID, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  /** Matches type=glue shorthand with S3 Tables federation glue.id when catalog-impl is absent. */
  @Test
  void matchesS3TablesCatalogConfig_ModeD_TypeGluePlusFederationId() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, GLUE);
    conf.put(GLUE_ID, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  /** Matches type case-insensitively with S3 Tables federation glue.id. */
  @Test
  void matchesS3TablesCatalogConfig_ModeD_TypeGlueCaseInsensitivePlusFederationId() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, "GLUE");
    conf.put(GLUE_ID, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isTrue();
  }

  /** Preserves catalog-impl precedence so non-Glue catalog-impl rejects type=glue federation. */
  @Test
  void matchesS3TablesCatalogConfig_TypeGluePlusNonGlueImplWithFederationId_DoesNotMatch() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, GLUE);
    conf.put(CATALOG_IMPL, "org.apache.iceberg.hadoop.HadoopCatalog");
    conf.put(GLUE_ID, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isFalse();
  }

  /** Does not match plain numeric glue.id even when type=glue is set. */
  @Test
  void matchesS3TablesCatalogConfig_TypeGluePlusPlainGlueId_DoesNotMatch() {
    Map<String, String> conf = new HashMap<>();
    conf.put(TYPE, GLUE);
    conf.put(GLUE_ID, "557690578487");
    conf.put(WAREHOUSE, "s3://my-glue-warehouse/");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isFalse();
  }

  /** Requires a Glue or REST catalog signal before matching federation glue.id alone. */
  @Test
  void matchesS3TablesCatalogConfig_NoCatalogTypeOrImplWithFederationGlueId_DoesNotMatch() {
    Map<String, String> conf = new HashMap<>();
    conf.put(GLUE_ID, FEDERATED_GLUE_ID);
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isFalse();
  }

  @Test
  void matchesS3TablesCatalogConfig_PlainGlue_DoesNotMatch() {
    Map<String, String> conf = new HashMap<>();
    conf.put(CATALOG_IMPL, "org.apache.iceberg.aws.glue.GlueCatalog");
    conf.put(WAREHOUSE, "s3://my-glue-warehouse/");
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(conf)).isFalse();
  }

  @Test
  void matchesS3TablesCatalogConfig_EmptyConf_DoesNotMatch() {
    assertThat(S3TablesUtils.matchesS3TablesCatalogConfig(new HashMap<>())).isFalse();
  }

  @Test
  @SetEnvironmentVariable(key = AWS_DEFAULT_REGION, value = EU_CENTRAL_1)
  void buildS3TablesArnFromCatalogConf_PrefersWarehouseArn() {
    SparkConf sparkConf = new SparkConf();
    Configuration hadoopConf = new Configuration();
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(WAREHOUSE, "arn:aws:s3tables:eu-central-1:557690578487:bucket/my-bucket");
    catalogConf.put(CATALOG_IMPL, "software.amazon.s3tables.iceberg.S3TablesCatalog");

    String arn = S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf);
    assertThat(arn).isEqualTo("arn:aws:s3tables:eu-central-1:557690578487:bucket/my-bucket");
  }

  @Test
  @SetEnvironmentVariable(key = AWS_DEFAULT_REGION, value = EU_CENTRAL_1)
  void buildS3TablesArnFromCatalogConf_PrefersGlueIdOverWarehouse() {
    SparkConf sparkConf = new SparkConf();
    Configuration hadoopConf = new Configuration();
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(CATALOG_IMPL, "org.apache.iceberg.aws.glue.GlueCatalog");
    catalogConf.put(GLUE_ID, "557690578487:s3tablescatalog/federated-bucket");
    catalogConf.put(WAREHOUSE, "s3://some-other/warehouse/");

    String arn = S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf);
    assertThat(arn).isEqualTo("arn:aws:s3tables:eu-central-1:557690578487:bucket/federated-bucket");
  }

  /** Builds the federated S3 Tables bucket ARN when configured with type=glue shorthand. */
  @Test
  @SetEnvironmentVariable(key = AWS_DEFAULT_REGION, value = EU_CENTRAL_1)
  void buildS3TablesArnFromCatalogConf_TypeGlueWithFederationId() {
    SparkConf sparkConf = new SparkConf();
    Configuration hadoopConf = new Configuration();
    Map<String, String> catalogConf = new HashMap<>();
    catalogConf.put(TYPE, GLUE);
    catalogConf.put(GLUE_ID, "557690578487:s3tablescatalog/federated-bucket");

    String arn = S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf);
    assertThat(arn).isEqualTo("arn:aws:s3tables:eu-central-1:557690578487:bucket/federated-bucket");
  }

  @Test
  @SetEnvironmentVariable(key = AWS_DEFAULT_REGION, value = EU_CENTRAL_1)
  void buildS3TablesArnFromCatalogConf_AccountFallbackOrder() {
    Map<String, String> catalogConf = new HashMap<>();

    SparkConf sparkConf = new SparkConf();
    sparkConf.set(HIVE_METASTORE_GLUE_CATALOG_ID, "111111111111");
    sparkConf.set("spark.glue.accountId", "222222222222");
    Configuration hadoopConf = new Configuration();
    hadoopConf.set(HIVE_METASTORE_GLUE_CATALOG_ID, "333333333333");

    assertThat(S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf))
        .isEqualTo("arn:aws:s3tables:eu-central-1:111111111111");

    sparkConf.remove(HIVE_METASTORE_GLUE_CATALOG_ID);
    assertThat(S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf))
        .isEqualTo("arn:aws:s3tables:eu-central-1:222222222222");

    sparkConf.remove("spark.glue.accountId");
    assertThat(S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf))
        .isEqualTo("arn:aws:s3tables:eu-central-1:333333333333");

    hadoopConf.unset(HIVE_METASTORE_GLUE_CATALOG_ID);
    try (MockedStatic<AwsAccountIdFetcher> mocked = mockStatic(AwsAccountIdFetcher.class)) {
      mocked.when(AwsAccountIdFetcher::getAccountId).thenReturn("444444444444");
      assertThat(S3TablesUtils.buildS3TablesArnFromCatalogConf(sparkConf, hadoopConf, catalogConf))
          .isEqualTo("arn:aws:s3tables:eu-central-1:444444444444");
    }
  }
}
