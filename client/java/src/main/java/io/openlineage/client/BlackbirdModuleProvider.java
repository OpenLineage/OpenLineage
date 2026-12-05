/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.module.blackbird.BlackbirdModule;

/**
 * Isolates references to {@link BlackbirdModule} so {@link OpenLineageClientUtils} can verify
 * classpath availability and runtime configuration before loading Jackson's Blackbird module.
 */
final class BlackbirdModuleProvider {
  private BlackbirdModuleProvider() {}

  static Module create() {
    return new BlackbirdModule();
  }
}
