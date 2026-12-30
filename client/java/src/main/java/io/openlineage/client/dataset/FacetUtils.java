/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.dataset;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDatasetInputFacetsBuilder;
import io.openlineage.client.OpenLineage.OutputDatasetOutputFacetsBuilder;

public class FacetUtils {

  public static InputDatasetInputFacetsBuilder toBuilder(
      OpenLineage openLineage, OpenLineage.InputDatasetInputFacets facets) {
    return toBuilder(openLineage, facets, false);
  }

  public static InputDatasetInputFacetsBuilder toBuilder(
      OpenLineage openLineage,
      OpenLineage.InputDatasetInputFacets facets,
      boolean generatedSubset) {
    InputDatasetInputFacetsBuilder builder = openLineage.newInputDatasetInputFacetsBuilder();

    if (facets == null) return builder;

    builder
        .dataQualityAssertions(facets.getDataQualityAssertions())
        .dataQualityMetrics(facets.getDataQualityMetrics())
        .inputStatistics(facets.getInputStatistics())
        .icebergScanReport(facets.getIcebergScanReport())
        .subset(facets.getSubset());

    facets
        .getAdditionalProperties()
        .forEach(
            (key, value) -> {
              if ("subset".equals(key)) {
                // A producer subset added via put("subset", ...) must end up
                // in exactly one place, or serialization emits a duplicate
                // "subset" key.
                if (facets.getSubset() == null && !generatedSubset) {
                  if (value instanceof OpenLineage.InputSubsetInputDatasetFacet) {
                    builder.subset((OpenLineage.InputSubsetInputDatasetFacet) value);
                  } else {
                    // A producer subset supplied through another InputDatasetFacet
                    // implementation cannot go on the typed field. Keep it in
                    // additionalProperties so it is not silently dropped; the
                    // caller sets generatedSubset when a generated subset will
                    // replace it, which avoids a duplicate "subset" key.
                    builder.put(key, value);
                  }
                }
              } else {
                builder.put(key, value);
              }
            });

    return builder;
  }

  public static OutputDatasetOutputFacetsBuilder toBuilder(
      OpenLineage openLineage, OpenLineage.OutputDatasetOutputFacets facets) {
    OutputDatasetOutputFacetsBuilder builder = openLineage.newOutputDatasetOutputFacetsBuilder();

    if (facets == null) return builder;

    builder
        .outputStatistics(facets.getOutputStatistics())
        .icebergCommitReport(facets.getIcebergCommitReport());

    facets.getAdditionalProperties().forEach(builder::put);

    return builder;
  }
}
