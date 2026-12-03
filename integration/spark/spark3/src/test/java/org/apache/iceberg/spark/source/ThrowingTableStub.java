/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package org.apache.iceberg.spark.source;

import org.apache.iceberg.Table;

public class ThrowingTableStub extends RewriteTableStub {
  public ThrowingTableStub() {
    super(null);
  }

  @Override
  public Table table() {
    throw new IllegalStateException("broken");
  }
}
