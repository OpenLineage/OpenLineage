---
sidebar_position: 2
title: Configuration
---

We recommend configuring the client with an `openlineage.yml` file that contains all the
details of how to connect to your OpenLineage backend.

See [example configurations.](#transports)

You can make this file available to the client in three ways (the list also presents precedence of the configuration):

1. Set an `OPENLINEAGE_CONFIG` environment variable to a file path: `OPENLINEAGE_CONFIG=path/to/openlineage.yml`.
2. Place an `openlineage.yml` in the user's current working directory.
3. Place an `openlineage.yml` under `.openlineage/` in the user's home directory (`~/.openlineage/openlineage.yml`).

## Environment Variables

The following environment variables are available:

| Name                           | Description                                                                                                                                 | Since |
|--------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------|-------|
| OPENLINEAGE_CONFIG             | The path to the YAML configuration file. Example: `path/to/openlineage.yml`                                                                 |       |
| OPENLINEAGE_DISABLED           | When `true`, OpenLineage will not emit events.                                                                                              | 0.9.0 |
| OPENLINEAGE_BLACKBIRD_DISABLED | When `true`, disables registering Jackson's `BlackbirdModule` in `OpenLineageClientUtils` (does not disable framework SPI auto-discovery). |       |

:::info
Frameworks that auto-discover Jackson modules via `ServiceLoader` (`META-INF/services/com.fasterxml.jackson.databind.Module`), such as Micronaut, still load `jackson-module-blackbird` if it remains on the classpath. In those environments, exclude `com.fasterxml.jackson.module:jackson-module-blackbird` from the `openlineage-java` dependency; `OpenLineageClientUtils` falls back to standard Jackson databind automatically.
:::

You can also configure the client with dynamic environment variables.

import DynamicEnvVars from './partials/java_dynamic_env_vars.md';

<DynamicEnvVars/>

## Facets Configuration

In YAML configuration file you can also disable facets to filter them out from the OpenLineage event.

*YAML Configuration*

```yaml
transport:
  type: console
facets:
  debug:
    disabled: true
  "spark.logicalPlan":
    disabled: true
```

### Deprecated and removed syntax

The following syntax was deprecated and got removed:

```yaml
facets:
  disabled:
    - debug
    - spark.logicalPlan
```

Please be aware that this syntax is not working anymore.

## Lineage compatibility

The client can translate automatically between explicit lineage facets and the legacy
`inputs`, `outputs` and `ColumnLineageDatasetFacet` representation. The default mode is `none`.

Enable translation in both directions with:

```yaml
lineage:
  compatibility: both
```

The available modes are:

| Mode | Behaviour |
|------|-----------|
| `none` | Do not translate lineage. |
| `legacy` | Generate missing legacy lineage from an explicit lineage facet. |
| `modern` | Generate an explicit lineage facet from legacy lineage when outputs exist. |
| `both` | Generate the missing representation without replacing producer-provided data. |

In `legacy` mode, `LineageDatasetEntry` targets are added to event `outputs` (along with
representable `ColumnLineageDatasetFacet` mappings) and `LineageJobEntry` inputs are added to event
`inputs` only when the entry targets the event's own job (omitting `namespace`/`name` or matching
`job`). Cross-job `LineageJobEntry` entries are left untouched.

In `modern` mode, single-output events retain all event-level `inputs` on the generated dataset
entry even when column lineage is partial; multi-output events with column lineage omit event-level
Cartesian `inputs` on outputs that have column lineage.

Set the same option with `OPENLINEAGE__LINEAGE__COMPATIBILITY`, or override it when building a
client:

```java
OpenLineageClient client = OpenLineageClient.builder()
    .lineageCompatibility(LineageCompatibility.LEGACY)
    .build();
```

## Transports

import Transports from './partials/java_transport.md';

<Transports/>

### Error Handling via Transport

```java
// Connect to http://localhost:5000
OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    HttpTransport.builder()
      .uri("http://localhost:5000")
      .apiKey("f38d2189-c603-4b46-bdea-e573a3b5a7d5")
      .build())
  .registerErrorHandler(new EmitErrorHandler() {
    @Override
    public void handleError(Throwable throwable) {
      // Handle emit error here
    }
  }).build();
```

### Defining Your Own Transport

```java
OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new MyTransport() {
      @Override
      public void emit(OpenLineage.RunEvent runEvent) {
        // Add emit logic here
      }
    }).build();
```

## Circuit Breakers

import CircuitBreakers from './partials/java_circuit_breaker.md';

<CircuitBreakers/>

## Metrics

import Metrics from './partials/java_metrics.md';

<Metrics/>

## Dataset Namespace Resolver

import DatasetNamespaceResolver from './partials/java_namespace_resolver.md';

<DatasetNamespaceResolver/>


## Tags

You can specify tags for Runs and Jobs using the following syntax:
Tags added by run will be added as TagsRunFacet, while tags added by jobs will be added as TagsJobFacet.

```yaml
run:
    tags:
      - "key:value"
      - "label"
      - "key:value:source"
jobs:
    tags: [
      "key:value",
      "label",
      "key:value:source"
    ] 
```

## Dataset Name Normalization

import DatasetNameNormalizer from './partials/java_dataset_name_normalizer.md';

<DatasetNameNormalizer/>
