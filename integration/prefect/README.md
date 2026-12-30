# Openlineage Prefect

The `openlineage-prefect` integration collects, adapts, and emits Prefect flow and task metadata in the OpenLineage specification for data lineage.

**Note:** this integration is experimental and in active development.

## Features

The integration collects and emits lineage metadata of Prefect tasks and flows, enabling the analysis of both over time in OpenLineage-compatible consumers. A custom facet collects deployment information, and other OpenLineage facets are leveraged to collect version information, input and output datasets, parent run information, error messages, and nominal start times of runs.

### Job Naming

By default, the integration tracks runs of idempotent tasks and flows. If tracking unique runs is preferred, environment variables are provided to override the default behavior. 
- To collect unique task runs, set the TASK_NAME_TYPE env variable to "full". Setting it to "base" reverts to the default idempotent names.
- To collect unique flow runs, set the FLOW_NAME_TYPE env variable to "flow-run". Setting it to "flow" reverts to the default idempotent names.
```sh
export TASK_NAME_TYPE="full"
export FLOW_NAME_TYPE="flow-run"
```

**Note:** the integration does not emit events for standalone tasks -- i.e., task runs outside flow runs.

OpenLineage Datasets enable the aggregation of a data source's producers and consumers across OpenLineage-compatible systems and platforms. This allows for the tracking of external upstream and downstream dependencies of Prefect data sources together with their producing and consuming tasks in Prefect flows. For more details, see "Leveraging Datasets" below.

All transport options offered by `openlineage-python` are available, including intelligent routing of emitted events to Datadog and GCP, async http, http, and composite.

## Basic Configuration

At a minimum, define a namespace, Prefect API URL, and transport consisting of a type, URL, and endpoint. All three can be supplied using environment variables.

For example:

```sh
export OPENLINEAGE_NAMESPACE="prefect_test" &&
export OPENLINEAGE__TRANSPORT__TYPE="http" &&
export OPENLINEAGE__TRANSPORT__URL="http://lineageconsumer.com:5000" &&
export OPENLINEAGE__TRANSPORT__ENDPOINT="/api/v1/lineage" &&
export PREFECT_API_URL="http://prefecthost.com:4200/api"
```

The integration also looks for the namespace in `prefect.yaml`:

```yaml
work_pool:
    name: example
    work_queue_name:
    job_variables:
      env:
        OPENLINEAGE_NAMESPACE: prefect_test
```

For more details of OpenLineage transport options and how to configure them, consult the [OpenLineage Python Client Documentation](https://openlineage.io/docs/client/python/).

### Replay de-duplication

Prefect may replay events from the previous 60 seconds after a listener restart. To avoid emitting those events again, the listener stores the most recent 10,000 event IDs in a local SQLite cache. This applies when OpenLineage events are sent over HTTP as well as with other transports.

The listener reconnects after the subscriber errors or closes, using exponential backoff from 1 to 60 seconds. A connection that has remained up for at least 5 minutes resets the backoff. Prefect's replay window and the event-ID cache allow the listener to resume after transient server or network interruptions.

By default, the cache is `$PREFECT_HOME/openlineage-prefect-event-ids.sqlite` (usually `~/.prefect/openlineage-prefect-event-ids.sqlite`). For container deployments, set a cache path on a persistent volume and keep that volume mounted at the same path after restarts:

```sh
export OPENLINEAGE_PREFECT_EVENT_ID_CACHE_PATH="/var/lib/openlineage-prefect/event-ids.sqlite"
```

Ensure the listener can write to the directory containing the file. If the cache file is lost or replaced, previously seen IDs will no longer be recognized. Each host maintains its own cache; deduplication is not shared across hosts.

## Datasets

The integration looks for OpenLineage Datasets in Prefect Artifacts. To attach an input or output Dataset to a job run, use `create_table_artifact` from the Prefect Artifact library to create an Artifact in a task definition context. Create a new Artifact for each dataset. Provide the database URI and table name as the database_uri and table keys of the artifact's table row, and mark the dataset type with `ol-dataset_input` or `ol-dataset_output` in its description.

For example:

```py
ol_table = [{"database_uri": "duckdb:///customers_db", "table": "customers"}]

create_table_artifact(key="upstream-insert", table=ol_table, description="ol-dataset_output")
```

**Note on dataset naming:** do not include passwords in Postgres URIs. See [OpenLineage Naming Conventions](https://openlineage.io/docs/spec/naming) for guidance on constructing names. 

## Execution

Install the Python package and run listener.py as a module:

```sh
python -m openlineage_prefect.prefect_adapter.listener
```

Run it under a process manager configured to restart it after an unexpected process exit (for example, a container restart policy or a system service). The listener's reconnect loop handles transient subscriber disconnects; a process manager is still needed to recover if the listener process terminates.

For container deployments using `async_http`, allow enough time for queued events to drain during graceful shutdown. For example, set `stop_grace_period: 60s` on the listener service in Docker Compose, and adjust it for your workload. A forced kill (SIGKILL) bypasses graceful draining and can lose events still held by the transport.

### High-volume restart demo

The paced demo flow in `examples/high_volume_flow.py` runs many task runs in small batches. Each task creates an input and output table Artifact using the `ol-dataset_input` and `ol-dataset_output` markers. The DuckDB URI and table names are lineage metadata; the demo does not require a DuckDB database.

Configure the Prefect API and OpenLineage transport as described in [Basic Configuration](#basic-configuration). Keep the listener's event-ID cache on persistent storage as described in [Replay de-duplication](#replay-de-duplication), then start the listener in its own terminal:

```sh
python -m openlineage_prefect.prefect_adapter.listener
```

In another terminal, run the flow from the integration directory:

```sh
python examples/high_volume_flow.py --task-count 1000
```

The defaults use up to eight workers, submit at most 16 tasks per batch, pause briefly between batches, and give each task a short duration. This makes the flow long enough to restart the listener while it is running without releasing thousands of short tasks in a single burst. To exercise replay, restart only the listener during the flow run and keep it down for less than Prefect's 60-second replay window. Use a persistent cache path across that restart.

The flow accepts `--batch-size` (maximum 16), `--batch-pause-seconds`, and `--task-duration-seconds` to adjust pacing. Start with the defaults and increase `--task-count` in stages. Keep the number of relevant Prefect events in the replay window below the cache's 10,000-ID capacity; each task can generate both a running and a terminal event. After the flow completes, verify the task events and their input/output Datasets in the configured OpenLineage backend. This demo exercises paced load and listener replay; it does not guarantee delivery if Prefect drops events during a burst or the listener is unavailable beyond the replay window.

## Known limitations

The integration is experimental. Current limitations:

- **Event delivery depends on Prefect's event stream.** The listener reads Prefect's websocket event stream, which doesn't guarantee delivery:
  - Very large bursts, such as `.map()` over thousands of short tasks, can overflow the Prefect server's subscriber queues. Some task runs then produce no OpenLineage events.
  - After a disconnect, the listener replays only the last minute of events, so lineage for anything that happened during a longer Prefect server outage is lost.
- **Duplicate de-duplication state.** Processed event IDs are stored in `$PREFECT_HOME/openlineage-prefect-event-ids.sqlite`, or `OPENLINEAGE_PREFECT_EVENT_ID_CACHE_PATH` if set:
  - Put this path on a persistent volume. Otherwise a restarted container re-sends the events from the last minute.
  - Give each listener process its own path. Listeners that share the file split the events between them.
- **Crashed workers.** If the process running a flow is killed, Prefect marks the flow run `Crashed` and the listener emits FAIL for it, but the tasks that were running get no terminal event.
- **Late start.** A listener started while a flow is already running can emit a run's terminal event without its START.
- **Subflows** are linked to their parent flow, but:
  - a subflow's events can be delivered slightly after its parent's (`eventTime` is still correct);
  - a subflow started with `run_deployment()` reports the parent's deployment metadata.
- **Transports.** Delivery guarantees are those of the configured OpenLineage transport. With `http`, events are dropped after the client's retries if the backend stays unavailable. `async_http` logs "Emitted" before the event is actually sent.

Standalone tasks (outside a flow) are not tracked, and each table artifact contributes one dataset.

## Quickstart Guide

This guide explains how to spin up a **Marquez** instance for OpenLineage visualization and then configure a Prefect flow to send OpenLineage events to the Marquez API.

**Required**: an active local Prefect instance. This guide assumes the server and API are using port 4200.

1. **Spin up Marquez:**

    ```sh
    mkdir prefect-test
    cd prefect-test
    git clone https://github.com/MarquezProject/marquez.git
    cd marquez
    ./docker/up.sh --db-port 2345
    ```
    * **Marquez Lineage UI:** [http://localhost:3000](http://localhost:3000)

2. **Install local environment requirements:**

    ```sh
    python3 -m venv .venv
    source .venv/bin/activate
    pip install prefect openlineage-prefect openlineage-python duckdb
    ```

3. **Configure the integration:**

    ```sh
    export OPENLINEAGE_NAMESPACE="prefect_test" &&
    export OPENLINEAGE__TRANSPORT__TYPE="http" &&
    export OPENLINEAGE__TRANSPORT__URL="http://localhost:5000" &&
    export OPENLINEAGE__TRANSPORT__ENDPOINT="/api/v1/lineage" &&
    export PREFECT_API_URL="http://localhost:4200/api"
    ```

4. **Copy and paste the below code into new file quickstart.py:**

    ```py
    import random
    from prefect import flow, task
    import duckdb
    from prefect.artifacts import create_table_artifact

    ORG_CUSTOMERS_TABLE = [{"database_uri": "duckdb:///company_customers_db", "table": "org_customers"}]
    FIRM_CUSTOMERS_TABLE = [{"database_uri": "duckdb:///company_customers_db", "table": "firm_customers"}]


    @task
    def load_customers():
        """Flaky task"""
        choices = [1, 1, 1, 1, 1, 1, 1, 1, 1, 0]
        choice = random.choice(choices)
        if choice == 1:
            with duckdb.connect("company_customers_db.duckdb") as connector:
                customers = connector.execute("SELECT * FROM org_customers").fetchall()
        else:
            with duckdb.connect("company_customers_db.duckdb") as connector:
                customers = connector.execute("SELECT * FROM org_customer").fetchall()  # fails

        create_table_artifact(key="get-org-customers", table=ORG_CUSTOMERS_TABLE, description="ol-dataset_input")

        with duckdb.connect("company_customers_db.duckdb") as connector:
            connector.execute("CREATE TABLE IF NOT EXISTS firm_customers (name VARCHAR, address VARCHAR)")
            connector.executemany("INSERT INTO firm_customers VALUES (?, ?)", customers)

        create_table_artifact(
            key="load-firm-customers", table=FIRM_CUSTOMERS_TABLE, description="ol-dataset_output"
        )


    @task
    def extract_customers():
        with duckdb.connect("company_customers_db.duckdb") as connector:
            connector.execute("DROP TABLE IF EXISTS org_customers")
            connector.execute("CREATE TABLE IF NOT EXISTS org_customers (name VARCHAR, address VARCHAR)")
            connector.execute("INSERT INTO org_customers VALUES (?, ?)", ["Marvin Martian", "1 Mars Pl"])

        create_table_artifact(key="org-customers", table=ORG_CUSTOMERS_TABLE, description="ol-dataset_output")


    @flow(name="Update Customers")
    def update_customers():
        extract_customers()
        load_customers()


    if __name__ == "__main__":
        update_customers()
    ```

5. **Run the listener:**

    ```sh
    python -m openlineage_prefect.prefect_adapter.listener
    ```

6. **Deploy the Update Customers flow in your local Prefect instance:**

    ```sh
    prefect deploy -n prefect-test 
    ```

7. **Trigger a run of prefect-test in the Prefect UI.**

8. **Verify event tracking in Marquez:**

    * Watch the flow completion logs pop up in your **Prefect UI** at http://localhost:4200.
    * Switch tabs to the **Marquez UI** on http://localhost:3000 to see the lineage metadata graphs dynamically drawn from your code run.
