/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.jetbrains.annotations.NotNull;

@Slf4j
@UtilityClass
public class AwsUtils {

  public static final String HIVE_METASTORE_CLIENT_FACTORY_CLASS =
      "hive.metastore.client.factory.class";
  public static final String AWS_GLUE_HIVE_FACTORY_CLASS =
      "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory";
  private static final String HIVE_METASTORE_GLUE_CATALOG_ID_KEY = "hive.metastore.glue.catalogid";
  private static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";
  private static final String GLUE_CATALOG_SUFFIX = "GlueCatalog";
  private static final String CATALOG_TYPE_KEY = "type";
  private static final String CATALOG_IMPL_KEY = "catalog-impl";
  private static final String GLUE_CATALOG_TYPE = "glue";
  private static final String AWS_REGION_CACHE_KEY = "aws.imds.region";
  private static final String GLUE_ARN_CACHE_KEY = "aws.glue.catalog-arn";
  private static final Duration NEGATIVE_CACHE_TTL = Duration.ofMinutes(1);

  /**
   * Glue TABLE symlink namespace. Built only when Hive uses the Glue client factory or at least one
   * Iceberg catalog is actually Glue; otherwise PathUtils would stamp a Glue ARN on unrelated
   * tables.
   */
  public static Optional<String> getGlueArn(SparkConf sparkConf, Configuration hadoopConf) {
    return getGlueArn(
        sparkConf,
        hadoopConf,
        AwsUtils::awsRegion,
        () -> Optional.ofNullable(AwsAccountIdFetcher.getAccountId()));
  }

  public static Optional<String> getGlueArn(SparkContext sparkContext) {
    SparkConf sparkConf = sparkContext.getConf();
    Configuration hadoopConf = sparkContext.hadoopConfiguration();
    if (!isHiveUsingGlue(sparkConf, hadoopConf) && !isIcebergUsingGlue(sparkConf)) {
      return Optional.empty();
    }
    return ApplicationMetadataCache.forSparkContext(sparkContext)
        .getOptional(
            GLUE_ARN_CACHE_KEY,
            () ->
                getGlueArn(
                    sparkConf,
                    hadoopConf,
                    () -> awsRegion(sparkContext),
                    () -> AwsAccountIdFetcher.getAccountIdOptional(sparkContext)),
            NEGATIVE_CACHE_TTL);
  }

  private static Optional<String> getGlueArn(
      SparkConf sparkConf,
      Configuration hadoopConf,
      Supplier<Optional<String>> regionSupplier,
      Supplier<Optional<String>> accountIdSupplier) {
    if (isHiveUsingGlue(sparkConf, hadoopConf) || isIcebergUsingGlue(sparkConf)) {
      return regionSupplier
          .get()
          .flatMap(
              region ->
                  getGlueCatalogId(sparkConf, hadoopConf, accountIdSupplier)
                      .map(glueCatalogId -> "arn:aws:glue:" + region + ":" + glueCatalogId));
    } else {
      return Optional.empty();
    }
  }

  /**
   * Obtains the Glue catalog ID.
   *
   * <p>There is no single place where Glue catalog ID is located. It depends on the environment
   * where the application is running and optional, extra configuration.
   */
  private static @NotNull Optional<String> getGlueCatalogId(
      SparkConf sparkConf, Configuration hadoopConf, Supplier<Optional<String>> accountIdSupplier) {
    /*
    The ID of the Glue catalog can be specified explicitly. If it is not, then the account ID of the current account
    is used.

    To specify the catalog ID directly, the property "hive.metastore.glue.catalogid" is used. This method is useful
    in scenarios when the application should use the organization's Glue catalog instead of the current account catalog.

    When the catalog ID is not specified, there are different ways to determine the account ID. In environments like
    Glue jobs, it is conveniently available as a Spark property. In other environments (like EMR), we have to use
    AWS SDK to determine the current account ID.
     */

    Optional<String> explicitGlueCatalogId = getExplicitGlueCatalogId(sparkConf, hadoopConf);
    if (explicitGlueCatalogId.isPresent()) {
      return explicitGlueCatalogId;
    }

    Optional<String> glueJobAccountId =
        SparkConfUtils.findSparkConfigKey(sparkConf, "spark.glue.accountId");
    if (glueJobAccountId.isPresent()) {
      log.debug(
          "Using [spark.glue.accountId] property [{}] as catalog ID.", glueJobAccountId.get());
      return glueJobAccountId;
    } else {
      log.debug("Fetching current account ID to use as the catalog ID.");
      try {
        return accountIdSupplier.get();
      } catch (Exception e) {
        log.warn("Unable to retrieve AWS account ID to build Glue catalog ARN.", e);
        return Optional.empty();
      }
    }
  }

  /** Obtains the Glue catalog id when it is specified explicitly. */
  private static Optional<String> getExplicitGlueCatalogId(
      SparkConf sparkConf, Configuration hadoopConf) {
    /*
    For environments like EMR the catalog ID is specified in Spark properties.
    For other environments like Athena it is specified as Hadoop properties.

     Note for Athena: Even though the catalog ID is specified with prefix "spark.hadoop", it is removed by SparkHadoopUtil
     */
    Optional<String> sparkPropertyCatalogId =
        SparkConfUtils.findSparkConfigKey(sparkConf, HIVE_METASTORE_GLUE_CATALOG_ID_KEY);
    if (sparkPropertyCatalogId.isPresent()) {
      log.debug(
          "There is an explicit catalog ID [{}} passed as [{}] Spark property.",
          sparkPropertyCatalogId.get(),
          HIVE_METASTORE_GLUE_CATALOG_ID_KEY);
      return sparkPropertyCatalogId;
    }
    Optional<String> hadoopPropertyCatalogId =
        SparkConfUtils.findHadoopConfigKey(hadoopConf, HIVE_METASTORE_GLUE_CATALOG_ID_KEY);
    hadoopPropertyCatalogId.ifPresent(
        s ->
            log.debug(
                "There is an explicit catalog ID [{}} passed as [{}] Hadoop property.",
                s,
                HIVE_METASTORE_GLUE_CATALOG_ID_KEY));
    return hadoopPropertyCatalogId;
  }

  /**
   * Region for the Glue ARN. Environment variables first; IMDS only when they are unset so YARN
   * cluster mode still resolves a region.
   */
  static @NotNull Optional<String> awsRegion() {
    // First, try environment variables
    Optional<String> envRegion =
        Optional.ofNullable(System.getenv("AWS_DEFAULT_REGION"))
            .filter(s -> !s.isEmpty())
            .map(Optional::of)
            .orElseGet(() -> Optional.ofNullable(System.getenv("AWS_REGION")));

    if (envRegion.isPresent()) {
      return envRegion;
    }

    // Fallback: try EC2 instance metadata service
    try {
      return getRegionFromEc2Metadata();
    } catch (Exception e) {
      log.debug("Failed to get region from EC2 metadata service", e);
      return Optional.empty();
    }
  }

  public static @NotNull Optional<String> awsRegion(SparkContext sparkContext) {
    return ApplicationMetadataCache.forSparkContext(sparkContext)
        .getOptional(AWS_REGION_CACHE_KEY, AwsUtils::awsRegion, NEGATIVE_CACHE_TTL);
  }

  /**
   * Attempts to retrieve the AWS region from EC2 instance metadata service. This is useful in YARN
   * cluster mode where environment variables may not be propagated.
   */
  private static Optional<String> getRegionFromEc2Metadata() {
    HttpURLConnection tokenConnection = null;
    HttpURLConnection connection = null;
    try {
      String tokenUrl = "http://169.254.169.254/latest/api/token";
      URL url = new URL(tokenUrl);
      tokenConnection = (HttpURLConnection) url.openConnection();
      tokenConnection.setRequestMethod("PUT");
      tokenConnection.setRequestProperty("X-aws-ec2-metadata-token-ttl-seconds", "21600");
      tokenConnection.setConnectTimeout(2000);
      tokenConnection.setReadTimeout(2000);

      String token = null;
      if (tokenConnection.getResponseCode() == HttpURLConnection.HTTP_OK) {
        try (BufferedReader reader =
            new BufferedReader(new InputStreamReader(tokenConnection.getInputStream()))) {
          token = reader.readLine();
        }
      }

      if (token == null) {
        return Optional.empty();
      }

      String metadataUrl = "http://169.254.169.254/latest/meta-data/placement/region";
      url = new URL(metadataUrl);
      connection = (HttpURLConnection) url.openConnection();
      connection.setRequestMethod("GET");
      connection.setRequestProperty("X-aws-ec2-metadata-token", token);
      connection.setConnectTimeout(2000);
      connection.setReadTimeout(2000);

      if (connection.getResponseCode() == HttpURLConnection.HTTP_OK) {
        try (BufferedReader reader =
            new BufferedReader(new InputStreamReader(connection.getInputStream()))) {
          String region = reader.readLine();
          if (region != null && !region.trim().isEmpty()) {
            return Optional.of(region.trim());
          }
        }
      }
    } catch (Exception e) {
      log.debug("Could not retrieve region from EC2 metadata service", e);
    } finally {
      if (tokenConnection != null) {
        tokenConnection.disconnect();
      }
      if (connection != null) {
        connection.disconnect();
      }
    }

    return Optional.empty();
  }

  /**
   * True when any Iceberg catalog is Glue. Keys are grouped by catalog name so {@code type=glue}
   * next to a non-Glue {@code catalog-impl} does not enable the app-wide ARN: Iceberg never loads
   * that catalog as Glue.
   */
  private static boolean isIcebergUsingGlue(SparkConf sparkConf) {
    Map<String, Map<String, String>> catalogProps = new HashMap<>();
    Arrays.stream(sparkConf.getAllWithPrefix(SPARK_SQL_CATALOG_PREFIX))
        .forEach(
            tuple -> {
              // getAllWithPrefix returns the key suffix after SPARK_SQL_CATALOG_PREFIX.
              String remainder = tuple._1();
              int dot = remainder.indexOf('.');
              if (dot < 0) {
                if (tuple._2().endsWith(GLUE_CATALOG_SUFFIX)) {
                  catalogProps
                      .computeIfAbsent(remainder, name -> new HashMap<>())
                      .put(CATALOG_IMPL_KEY, tuple._2());
                }
                return;
              }
              String catalogName = remainder.substring(0, dot);
              String property = remainder.substring(dot + 1);
              catalogProps
                  .computeIfAbsent(catalogName, name -> new HashMap<>())
                  .put(property, tuple._2());
            });
    return catalogProps.values().stream().anyMatch(AwsUtils::icebergCatalogUsesGlue);
  }

  /**
   * Iceberg honors {@code catalog-impl} over {@code type}. Both set is rejected at catalog
   * creation, so a non-Glue impl with {@code type=glue} is never Glue.
   */
  private static boolean icebergCatalogUsesGlue(Map<String, String> catalogConf) {
    String catalogImpl = catalogConf.get(CATALOG_IMPL_KEY);
    if (catalogImpl != null) {
      return catalogImpl.endsWith(GLUE_CATALOG_SUFFIX);
    }
    String type = catalogConf.get(CATALOG_TYPE_KEY);
    return type != null && GLUE_CATALOG_TYPE.equalsIgnoreCase(type);
  }

  /**
   * Hive-on-Glue is configured via the Glue Hive client factory on Spark or Hadoop, not via Iceberg
   * catalog keys.
   */
  private static boolean isHiveUsingGlue(SparkConf sparkConf, Configuration hadoopConf) {
    Optional<String> hadoopFactoryClass =
        SparkConfUtils.findHadoopConfigKey(hadoopConf, HIVE_METASTORE_CLIENT_FACTORY_CLASS);
    Optional<String> sparkFactoryClass =
        SparkConfUtils.findSparkConfigKey(sparkConf, HIVE_METASTORE_CLIENT_FACTORY_CLASS);
    return AWS_GLUE_HIVE_FACTORY_CLASS.equals(
        hadoopFactoryClass.orElse(sparkFactoryClass.orElse(null)));
  }
}
