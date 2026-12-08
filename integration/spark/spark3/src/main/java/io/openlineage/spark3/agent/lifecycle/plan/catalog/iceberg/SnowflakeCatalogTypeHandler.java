/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import static io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg.IcebergHandler.CATALOG_IMPL;
import static io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg.IcebergHandler.TYPE;

import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.SnowflakeUtils;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;

@Slf4j
class SnowflakeCatalogTypeHandler extends BaseCatalogTypeHandler {

  private static final String SNOWFLAKE_CATALOG_URI_SUFFIX = ".snowflakecomputing.com";

  @Override
  String getType() {
    return "rest";
  }

  @Override
  boolean matchesCatalogType(Map<String, String> catalogConf) {
    boolean isRestCatalog =
        "rest".equalsIgnoreCase(catalogConf.get(TYPE))
            || catalogConf.getOrDefault(CATALOG_IMPL, "").endsWith("RESTCatalog");
    String uri = catalogConf.getOrDefault(CatalogProperties.URI, "");
    return isRestCatalog && uri.contains(SNOWFLAKE_CATALOG_URI_SUFFIX);
  }

  @Override
  DatasetIdentifier getPrimaryIdentifier(
      SparkSession session,
      Map<String, String> catalogConf,
      Identifier identifier,
      TableCatalog tableCatalog,
      Optional<Table> loadedTable) {
    // symlink and primary inverted in snowflake
    DatasetIdentifier symlink =
        super.getPrimaryIdentifier(session, catalogConf, identifier, tableCatalog, loadedTable);
    String accountIdentifier =
        SnowflakeUtils.parseAccountIdentifier(catalogConf.get(CatalogProperties.URI));
    log.debug(
        "Getting identifier for Snowflake Iceberg REST catalog, account={}", accountIdentifier);
    String warehouse = catalogConf.getOrDefault(CatalogProperties.WAREHOUSE_LOCATION, "");
    String fullName =
        warehouse.isEmpty() ? identifier.toString() : warehouse + "." + identifier.toString();

    return new DatasetIdentifier(
            fullName.toUpperCase(Locale.ROOT),
            SnowflakeUtils.SNOWFLAKE_NAMESPACE_PREFIX + accountIdentifier)
        .withSymlink(
            new DatasetIdentifier.Symlink(
                symlink.getName(), symlink.getNamespace(), DatasetIdentifier.SymlinkType.TABLE));
  }

  @Override
  Optional<DatasetIdentifier.Symlink> getSymlinkIdentifiers(
      SparkSession session, Map<String, String> catalogConf, String table) {
    return Optional.empty();
  }

  @Override
  Map<String, String> catalogProperties(
      Map<String, String> catalogConf, OpenLineageContext context) {
    String accountIdentifier =
        SnowflakeUtils.parseAccountIdentifier(catalogConf.get(CatalogProperties.URI));
    return Collections.singletonMap("account_identifier", accountIdentifier);
  }
}
