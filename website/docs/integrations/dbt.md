---
sidebar_position: 6
title: dbt
---

dbt (data build tool) is a powerful transformation engine. It operates on data already within a warehouse, making it easy for data engineers to build complex pipelines from the comfort of their laptops. While it doesn’t perform extraction and loading of data, it’s extremely powerful at transformations.

To learn more about dbt, visit the [documentation site](https://docs.getdbt.com) or run through the [getting started tutorial](https://docs.getdbt.com/tutorial/setting-up).

## How does dbt work with OpenLineage?

dbt generates rich telemetry and metadata that OpenLineage uses to trace datasets, jobs, and lineage.

Source datasets use dbt's physical table `identifier`, which defaults to the source `name` when not
overridden. Models, seeds, and snapshots use their materialized `alias`. Athena Glue symlinks use the
same physical table name. Correcting an overridden source identifier affects newly emitted events;
historical lineage recorded under the logical source name may need replay or reconciliation in the
consuming catalog.

OpenLineage processes dbt telemetry using **two primary parsing mechanisms** based on *when* and *how* metadata is collected:

1. **Artifact Processor (Post-Run)**: Extracts lineage after dbt finishes by parsing generated JSON artifacts (`manifest.json`, `run_results.json`, and optionally `catalog.json`).
2. **Structured Log Processor (Real-Time)**: Extracts lineage while dbt runs by consuming dbt's structured JSON log stream in real time.

### Ingestion Approaches & Parsing Modes Comparison

| Feature / Dimension | Artifact Processor Mode | Structured Log Processor Mode |
| :--- | :--- | :--- |
| **Parsing Mechanism** | Post-Run (Parses `manifest.json`, `run_results.json`, `catalog.json`) | Real-Time (Streams & parses JSON log lines as dbt runs) |
| **Telemetry Source** | Target JSON artifact files | Standard Output / JSON Log Stream |
| **Event Hierarchy** | Flat node events (`START`, `COMPLETE`/`FAIL` per node) | Nested hierarchy (`Command → Node → Query`) |
| **Query Capture** | Retains only the last query ID per node (from `run_results.json`) | Captures all sequential SQL queries executed by a node |
| **Schema & Catalog** | Full schema & column data types when `catalog.json` exists | Basic metadata from execution logs |
| **Key Advantage** | High schema fidelity; simple post-run execution | Instant real-time observability; full multi-query visibility |
| **Assumptions / Trade-offs** | Requires dbt command to finish before emitting lineage | Assumes query log events arrive sequentially in stdout |
| **Execution Options** | `dbt-ol run` (CLI default) or `DbtLocalArtifactProcessor` (Cosmos/Airflow) | `dbt-ol run --consume-structured-logs` |

---

---

## Core Parsing Mechanisms

### 1. Artifact Processor (Post-Run Parsing)

The Artifact Processor extracts lineage after a dbt run completes by parsing dbt's generated JSON artifact files.

#### How it Works
1. When dbt finishes, the processor reads three target JSON files from the `target/` directory:
   * `manifest.json`: Contains the complete dependency graph, compiled SQL queries, and node definitions.
   * `run_results.json`: Contains execution results, execution status, node timing, and query IDs.
   * `catalog.json` *(optional)*: Contains database schema information, column data types, and table statistics.
2. The processor converts the node metadata into OpenLineage dataset and job definitions. Although the Artifact Processor emits flat node-level events (a separate event pair for each model or test), it links each node event to an orchestrator's parent run (such as an Airflow DAG or Cosmos task) by appending a `parent` run facet (`ParentRunFacet`) when parent metadata is provided.

#### Event Emission Model
* **Events per Command**: The Artifact Processor emits a pair of events (**START** and **COMPLETE** or **FAIL**) for every executed dbt node (model, seed, snapshot, or test). 
* For example, if a `dbt run` executes 5 models, the Artifact Processor will emit 10 OpenLineage events (5 `START` events followed by 5 `COMPLETE`/`FAIL` events).

#### OpenLineage Facets Emitted
The Artifact Processor enriches OpenLineage events with rich dbt-specific and standard facets:

* **Always Present (Core Facets)**:
  * **Job Facet — `jobType`**: Identifies the job type (`jobType="JOB"`, `processingType="BATCH"`, `integration="DBT"`).
  * **Job Facet — `dbt_node`**: Contains node details: `unique_id`, `database`, `schema`, `alias` and `original_file_path`.
  * **Run Facet — `dbt_version`**: Contains the dbt core version and active database adapter name.
  * **Run Facet — `dbt_run`**: Contains run-wide execution metadata (e.g. `invocation_id`, `project_name`, `profile_name`, `full_refresh`).
  * **Dataset Facet — `symlink_identifiers`**: Contains the database, schema, and table/view names for input and output datasets.
  * **Dataset Facet — `documentation`**: Contains model-level and dataset descriptions from dbt project documentation.
* **Optional Facets**:
  * **Run Facet — `parent`**: Identifies the orchestrator's parent run (`ParentRunFacet`) when parent context is provided.
  * **Dataset Facet — `schema`**: Detailed column names and data types (emitted when `catalog.json` is available).
  * **Dataset Facet — `dbt_model`**: Detailed model configuration (e.g. `materialized`, `owner`, `incremental` strategy).
  * **Job Facet — `sql`**: Compiled SQL source code for the model or test.
  * **Dataset Facet — `columnLineage`**: Fine-grained column-level input/output mapping (when column-level lineage parsing is enabled).
  * **Dataset Facet — `dbt_exposures`**: Metadata for downstream dbt exposures.

> ℹ️ **Code Reference Disclaimer**: The OpenLineage dbt integration evolves rapidly as dbt and OpenLineage add new features. The authoritative source for supported facets and schemas is the source code in [`facets.py`](https://github.com/OpenLineage/OpenLineage/tree/main/integration/common/src/openlineage/common/provider/dbt/facets.py).

#### Programmatic & Orchestrator Usage
Orchestrators like Apache Airflow (e.g., using [Astronomer Cosmos](https://astronomer.github.io/astronomer-cosmos/)) invoke the `DbtLocalArtifactProcessor` library directly after dbt task completion to parse artifacts without requiring CLI wrappers.

---

### 2. Structured Log Processor (Real-Time Streaming)

The Structured Log Processor is a real-time integration method that parses dbt's JSON log stream while the dbt process executes.

#### How it Works
Starting with dbt Core v1.x, dbt emits structured JSON log events (JSON lines) during execution.
1. The integration listens to dbt's log stream (either from stdout or log files).
2. As log events occur (such as `MainReportVersion`, `NodeStart`, `SQLQuery`, `NodeFinished`), the processor parses them on the fly.
3. OpenLineage events are emitted **in real-time** while the dbt run is actively executing.

#### Event Hierarchy & Structural Differences
Unlike the Artifact Processor which produces flat node-level events after execution, the Structured Log Processor constructs a **nested execution hierarchy**:

1. **dbt Command Run**: An overall parent event representing the complete `dbt` invocation (e.g. `dbt run`). Parent run context passed from an external orchestrator is attached to this top-level command run.
2. **Node Runs**: Nested child events for each model or test execution, linked to the main dbt command parent run.
3. **Query Executions**: Individual SQL query execution events nested under their respective node runs.

```text
Orchestrator Parent Run (Airflow / Cosmos)
 └── dbt Command Run (Parent)
      └── Node Run: model_a (Child)
           ├── Query Run: CREATE TEMP TABLE... (Grandchild)
           └── Query Run: INSERT INTO model_a... (Grandchild)
      └── Node Run: model_b (Child)
```

#### Query Capture & Multi-Query Attribution
* **Multi-Query Capture**: If a single dbt model executes multiple SQL statements (e.g., pre-hooks, temporary table creation, main model transformation, and post-hooks):
  * **Artifact Processor**: `run_results.json` only retains the last adapter response / query ID for a node, dropping earlier queries.
  * **Structured Log Processor**: Captures every individual SQL query event emitted by dbt as it executes.
* **Sequential Log Attribution Assumption**: The Structured Log Processor attributes SQL queries to nodes under the assumption that query log events arrive **sequentially**. It assigns each captured query ID to the currently active model node based on the stream event order.

---

## dbt Data Tests

Every processor reports dbt data tests with two standard facets:

* **Dataset Facet — [`dataQualityAssertions`](../spec/facets/dataset-facets/data_quality_assertions.md)**: one assertion per generic or singular test, on the model, source, seed or snapshot the test checks. A singular test's assertion is on every resource it reads. A generic test's is on the node in the manifest's `attached_node`, which picks the tested model for tests with several parents such as `relationships`. dbt leaves `attached_node` empty for tests on sources and manifests before v10 (dbt 1.5) don't have it; the Artifact Processor then uses the test's last parent in the manifest's `parent_map`, so a `relationships` test between two sources may land on the referenced source, while live mode puts it on every parent. The Artifact Processor emits one `<model>.test` (or `<model>.build.test`) job per tested resource, holding all its assertions.
* **Run Facet — [`test`](../spec/facets/run-facets/test_run.md)**: one entry on the run of each singular test. The Artifact Processor names that run's job with the test's `unique_id`, which is also in its `dbt_node` job facet.

Both facets describe a test the same way:

| Assertion field | `TestExecution` field | Value |
|---|---|---|
| `assertion` | `type` | `<package>.<test>` for a generic test, where `<package>` defines it: an installed package (`dbt_utils.accepted_range`) or the project itself (`jaffle_shop.is_even`), whether or not the YAML writes the prefix. dbt Core's tests have no prefix (`not_null`). Package and test names can't contain dots, so the value splits on its first dot. `singular` for singular tests. |
| `name` | `name` | The test's name in dbt, e.g. `not_null_orders_id` or `assert_positive_amounts`. A singular test's `unique_id` is the job name of its run; generic tests have no run of their own in the Artifact Processor. |
| `status` | `status` | `pass`, `fail` (including warn-severity failures), `error` (the test query failed) or `skip` (not executed, e.g. after an upstream failure in `dbt build`). |
| `success` | — | `true` only when the status is `pass`. |
| `severity` | `severity` | The severity dbt applied to the result: `warn` when dbt reported a warning, `error` when it reported a failure, otherwise the configured severity in lower case (`error` when not set). A `severity: error` test whose failures meet `warn_if` but not `error_if` is `warn`, and a warning promoted by `--warn-error` is `error`. |
| `expected` / `actual` | `expected` / `actual` | The condition that applied, `0` for dbt's default `!= 0`, and the number of failing rows. The condition is `warn_if` for a test configured to warn or a result dbt reported as a warning, and `error_if` otherwise. A `severity: error` test failed by `--warn-error` on `warn_if` alone gets `warn_if` when dbt's result message names it (dbt Core v1), and `error_if` otherwise. |
| `description`, `content` (`contentType: sql`), `params` | same | The test's description, its compiled SQL, and the generic test's arguments. |

A skipped test's run ends with an **ABORT** event: in the Artifact Processor a skipped singular test's, in live mode (structured logs and OTEL) any skipped test's, generic ones included. A `<model>.test` job whose tests were all skipped ends with ABORT too. Skipped tests don't make a `<model>.test` job FAIL. A `<model>.test` job fails when one of its tests errored or has `severity: error` and status `fail`, which is when dbt fails the build. An errored or skipped test has no `actual` / `expected`, as it found no failing rows to count.

:::info Changed in 1.56.0
Before 1.56.0, `assertion` held the name of a singular test, the `test` facet's `name` held the test's `unique_id`, generic tests from installed packages or the project had no package prefix, and `dataQualityAssertions` left `severity` empty when it was not configured. Use `name` to identify a test.
:::

:::info Changed in 1.57.0
Before 1.57.0, skipped tests were reported as failed, with a FAIL event in the Artifact Processor, and errored tests as failed with no `status`; live mode gave errored and skipped tests an `actual` and `expected` of `0`. `severity` was always the configured one and `expected` always followed it, so a `<model>.test` job failed on a warning from a `severity: error` test and completed when `--warn-error` failed a `severity: warn` test.
:::

## Passing Parent Context from External Orchestrators

Whether using the `dbt-ol` CLI wrapper, `DbtLocalArtifactProcessor`, or `DbtStructuredLogsProcessor`, you can link the dbt execution to a parent orchestrator run (such as an Airflow DAG or Cosmos task):

### 1. Via Environment Variables
Set the standardized `OPENLINEAGE_CONTEXT` environment variable (a JSON payload formatted with `parent` and optional `root` keys):

```bash
export OPENLINEAGE_CONTEXT='{
  "parent": {
    "run": {"runId": "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"},
    "job": {"namespace": "airflow-namespace", "name": "airflow-dag.dbt_task"}
  }
}'
```

Alternatively, use the legacy `OPENLINEAGE_PARENT_ID` format:
```bash
export OPENLINEAGE_PARENT_ID="airflow-namespace/airflow-dag.dbt_task/f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"
```

### 2. Via Programmatic APIs
When invoking the Python processors directly, instantiate and pass a `ParentRunMetadata` object:

```python
from openlineage.common.provider.dbt import DbtLocalArtifactProcessor, ParentRunMetadata

parent_metadata = ParentRunMetadata(
    run_id="f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11",
    job_name="airflow-dag.dbt_task",
    job_namespace="airflow-namespace"
)

processor = DbtLocalArtifactProcessor(
    producer="https://github.com/OpenLineage/OpenLineage/tree/main/integration/dbt",
    job_namespace="my-dbt-namespace",
    project_dir="./dbt_project",
    target_path="./target",
)
processor.dbt_run_metadata = parent_metadata
```

---

## dbt-Specific Custom Facets

OpenLineage defines custom facets specifically for dbt metadata. Below are the custom facets attached to OpenLineage jobs, runs, and datasets:

### 1. `dbt_node` (`DbtNodeJobFacet`)
Attached to node jobs (models, tests, seeds, snapshots) to capture node properties defined in the dbt manifest. In live mode (structured logs and OTEL) it also has `test_type` (`generic` or `singular`) for data tests and `tested_node_unique_id`, the node a unit test checks.

```json
{
  "dbt_node": {
    "_schemaURL": "https://github.com/OpenLineage/OpenLineage/tree/main/integration/common/openlineage/schema/dbt-node-job-facet.json",
    "unique_id": "model.jaffle_shop.stg_customers",
    "database": "analytics",
    "schema": "staging",
    "alias": "stg_customers",
    "original_file_path": "models/staging/stg_customers.sql"
  }
}
```

### 2. `dbt_version` (`DbtVersionRunFacet`)
Attached to runs to record the dbt core version.

```json
{
  "dbt_version": {
    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/dbt-version-run-facet.json",
    "version": "1.8.0"
  }
}
```

### 3. `dbt_run` (`DbtRunRunFacet`)
Attached to runs to capture invocation metadata.

```json
{
  "dbt_run": {
    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/dbt-run-run-facet.json",
    "invocation_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    "project_name": "jaffle_shop",
    "profile_name": "default",
    "full_refresh": false
  }
}
```

### 4. `dbt_model` (`DbtModelDatasetFacet`)
Attached to output datasets to record the model's resolved configuration (materialization, owner, and incremental strategies).

```json
{
  "dbt_model": {
    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/dbt-model-dataset-facet.json",
    "config": {
      "materialized": "incremental",
      "owner": "data-team",
      "incremental": {
        "strategy": "merge",
        "unique_key": ["customer_id"]
      }
    }
  }
}
```

### 5. `dbt_exposures` (`DbtExposuresDatasetFacet`)
Attached to model output datasets listing downstream dbt exposures (dashboards, notebooks, etc.).

```json
{
  "dbt_exposures": {
    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/dbt-exposures-dataset-facet.json",
    "exposures": [
      {
        "unique_id": "exposure.jaffle_shop.executive_dashboard",
        "name": "executive_dashboard",
        "type": "dashboard",
        "url": "https://bi.company.com/dashboards/123"
      }
    ]
  }
}
```

---

## Using the dbt CLI Wrapper (`dbt-ol`)

The `dbt-ol` CLI command is a 1:1 drop-in replacement for the standard `dbt` command. It executes your standard `dbt` subcommands and automatically handles OpenLineage event generation and submission.

### Execution Modes in `dbt-ol`

* **Artifact Mode (Default)**: Executes standard `dbt` and parses target artifacts post-run:
  ```bash
  dbt-ol run
  ```
* **Structured Log Mode**: Streams JSON logs and emits events in real-time as models run:
  ```bash
  dbt-ol run --consume-structured-logs
  ```

### Supported dbt Adapters

Right now, `openlineage-dbt` supports these dbt adapters:

* `bigquery`
* `snowflake`
* `spark` (`thrift` and `odbc`, but not `local`)
* `redshift`
* `athena`
* `glue`
* `postgres`
* `clickhouse`
* `trino`
* `presto`
* `watsonx_presto` (IBM watsonx.data Presto)
* `databricks`
* `sqlserver`
* `fabric`
* `dremio`
* `duckdb`

### Installation & Configuration

First, install the integration:

```bash
pip3 install openlineage-dbt
```

Next, set the `OPENLINEAGE_URL` environment variable:

```bash
OPENLINEAGE_URL=http://localhost:5000
```

Optionally, set the namespace:

```bash
OPENLINEAGE_NAMESPACE=dev
```

You can also override the job name sent by dbt OpenLineage events by setting the environment variable:
```bash
OPENLINEAGE_DBT_JOB_NAME=<your-job-name>
```
or by passing `--openlineage-dbt-job-name <your-job-name>` on the command line.

More configuration parameters can be found in [Python client documentation](../client/python/configuration.md).

---

## Where can I learn more?

* Watch [a short demonstration of the integration in action](https://youtu.be/7caHXLDKacg)

## Feedback

What did you think of this guide? You can reach out to us on [slack](https://join.slack.com/t/openlineage/shared_invite/zt-3arpql6lg-Nt~hicnDsnDY_GK_LEX06w) and leave us feedback!
