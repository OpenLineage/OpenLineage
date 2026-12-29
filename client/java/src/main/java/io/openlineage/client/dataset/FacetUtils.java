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
                // A producer subset added via put("subset", ...) belongs on
                // the typed field. Copying it into additionalProperties as
                // well would emit a duplicate "subset" key on serialization
                // and overwrite a subset set on the builder.
                if (facets.getSubset() == null
                    && value instanceof OpenLineage.InputSubsetInputDatasetFacet) {
                  builder.subset((OpenLineage.InputSubsetInputDatasetFacet) value);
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
