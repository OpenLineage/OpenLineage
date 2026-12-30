/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * A location whose connection names a default schema, which a one-part table name is in: Athena's
 * {@code Database} or BigQuery's {@code DefaultDataset}. {@code database.schema.table} names are
 * built for it as by {@link JdbcLocation}.
 */
class DefaultSchemaJdbcLocation extends JdbcLocation {
  private final Optional<String> defaultSchema;

  DefaultSchemaJdbcLocation(
      String scheme,
      Optional<String> authority,
      Optional<String> database,
      Optional<String> defaultSchema) {
    super(scheme, authority, Optional.empty(), database);
    this.defaultSchema = defaultSchema;
  }

  @Override
  public String toName(List<String> parts) {
    if (parts.size() == 1 && defaultSchema.isPresent()) {
      List<String> qualified = new ArrayList<>(parts);
      qualified.add(0, defaultSchema.get());
      return super.toName(qualified);
    }
    return super.toName(parts);
  }
}
