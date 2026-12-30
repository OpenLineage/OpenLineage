/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NonNull;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;

@AllArgsConstructor
public class JdbcLocation {
  private static final int FULLY_QUALIFIED_NAME_PARTS = 3;

  @NonNull @Getter @Setter private String scheme;
  @Getter @Setter private Optional<String> authority;
  @Getter @Setter private Optional<String> instance;
  @Getter @Setter private Optional<String> database;

  public String toNamespace() {
    String result = scheme.toLowerCase(Locale.ROOT) + ":";
    if (authority.isPresent()) {
      result = String.format("%s//%s", result, authority.get().toLowerCase(Locale.ROOT));
    }
    if (instance.isPresent()) {
      result = String.format("%s/%s", result, StringUtils.stripStart(instance.get(), "/"));
    }
    return result;
  }

  public String toName(List<String> parts) {
    // a fully qualified name (database.schema.table) already contains its database
    if (database.isPresent() && parts.size() < FULLY_QUALIFIED_NAME_PARTS) {
      List<String> qualified = new ArrayList<>(parts);
      qualified.add(0, database.get());
      return String.join(".", qualified);
    }
    return String.join(".", parts);
  }
}
