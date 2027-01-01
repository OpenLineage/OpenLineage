# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
import datetime
import json
import os
import sys
import time
from enum import Enum
from pathlib import Path
from unittest import mock

import attr
import pytest
import yaml
from openlineage.client.facet_v2 import column_lineage_dataset
from openlineage.common.provider.dbt.facets import ParentRunMetadata
from openlineage.common.provider.dbt.polars import parse_polars_profile
from openlineage.common.provider.dbt.processor import Adapter
from openlineage.common.provider.dbt.structured_logs import (
    DbtStructuredLogsProcessor,
    ManifestIntegrityResult,
)
from openlineage.common.provider.dbt.utils import (
    DBT_LOG_FILE_MAX_BYTES,
    EVENT_TIMESTAMP_FORMAT,
    get_current_event_timestamp,
    get_event_timestamp,
    get_job_type,
)
from openlineage.common.test import match
from openlineage.common.utils import get_from_nullable_chain

###########
# helpers
###########
DUMMY_UUID_4 = "e2c4a0ab-d119-4828-b9c4-96ffd4c79d4f"
DUMMY_RANDOM_LOG_FILE = "dbt-logs-e2c4a0ab-d119-4828-b9c4-96ffd4c79d4f"
CURRENT_DIR = str(Path(__file__).absolute().parent)


def ol_event_to_dict(event) -> dict:
    return attr.asdict(event, value_serializer=serialize)


def serialize(inst, field, value):
    if isinstance(value, Enum):
        return value.value
    return value


##################
# fixtures
##################


@pytest.fixture(autouse=True)
def patch_get_dbt_profiles_dir(monkeypatch):
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.get_dbt_profiles_dir",
        lambda *args, **kwargs: CURRENT_DIR,
    )


def node_finished_processor(adapter_type=Adapter.SNOWFLAKE, dataset_namespace="test-namespace"):
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor._dbt_version = "1.8.2"
    processor._dbt_invocation_id = "test-invocation-id"
    processor.dbt_run_metadata = ParentRunMetadata(
        run_id=DUMMY_UUID_4,
        job_name="dbt-run-jaffle_shop",
        job_namespace="dbt-test-namespace",
    )
    processor.adapter_type = adapter_type
    processor.dataset_namespace = dataset_namespace
    processor._compiled_manifest = {
        "nodes": {
            "model.jaffle_shop.orders": {
                "database": "REPORTING",
                "schema": "TEST_GENERAL",
                "alias": "orders",
                "unique_id": "model.jaffle_shop.orders",
                "columns": {},
                "meta": {},
                "tags": [],
            },
            "snapshot.jaffle_shop.orders_snapshot": {
                "database": "REPORTING",
                "schema": "SNAPSHOTS",
                "alias": "orders_snapshot",
                "unique_id": "snapshot.jaffle_shop.orders_snapshot",
                "columns": {},
                "meta": {},
                "tags": [],
            },
            "test.jaffle_shop.not_null_orders_id": {
                "database": "REPORTING",
                "schema": "TEST_GENERAL_dbt_test__audit",
                "alias": "not_null_orders_id",
                "name": "not_null_orders_id",
                "unique_id": "test.jaffle_shop.not_null_orders_id",
                "columns": {},
                "meta": {},
                "tags": [],
                "config": {},
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": "model.jaffle_shop.orders",
            },
        },
        "sources": {},
        "parent_map": {
            "model.jaffle_shop.orders": [],
            "snapshot.jaffle_shop.orders_snapshot": ["model.jaffle_shop.orders"],
            "test.jaffle_shop.not_null_orders_id": ["model.jaffle_shop.orders"],
        },
    }
    return processor


def node_finished_event(
    unique_id="model.jaffle_shop.orders",
    resource_type="model",
    adapter_response=None,
    node_status="success",
):
    return {
        "data": {
            "node_info": {
                "node_finished_at": "2024-01-01T00:00:01.000000",
                "node_started_at": "2024-01-01T00:00:00.000000",
                "node_status": node_status,
                "resource_type": resource_type,
                "unique_id": unique_id,
            },
            "run_result": {
                "adapter_response": adapter_response or {},
                "message": "",
                "num_failures": 0,
                "status": node_status,
            },
        },
        "info": {"name": "NodeFinished", "ts": "2024-01-01T00:00:01.000000Z"},
    }


def sample_column_lineage_facet():
    return column_lineage_dataset.ColumnLineageDatasetFacet(
        fields={
            "order_id": column_lineage_dataset.Fields(
                inputFields=[
                    column_lineage_dataset.InputField(
                        namespace="test-namespace",
                        name="REPORTING.TEST_GENERAL.stg_orders",
                        field="id",
                    )
                ]
            )
        }
    )


##################
# test functions
##################


@pytest.mark.parametrize(
    "target, command_line, logs_path, expected_ol_events_path, manifest_path",
    [
        # successful postgres run
        (
            "postgres",
            ["dbt", "run", "..."],
            CURRENT_DIR + "/postgres/run/logs/successful_run_logs.jsonl",
            CURRENT_DIR + "/postgres/run/results/successful_run_ol_events.json",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        # failed postgres run. Model has SQL error in it
        (
            "postgres",
            ["dbt", "run", "..."],
            CURRENT_DIR + "/postgres/run/logs/failed_run_logs.jsonl",
            CURRENT_DIR + "/postgres/run/results/failed_run_ol_events.json",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        # successful snowflake run
        (
            "snowflake",
            ["dbt", "run", "..."],
            CURRENT_DIR + "/snowflake/run/logs/successful_run_logs.jsonl",
            CURRENT_DIR + "/snowflake/run/results/successful_run_ol_events.json",
            CURRENT_DIR + "/snowflake/run/target/manifest.json",
        ),
        # successful bigquery run
        (
            "bigquery",
            ["dbt", "run", "..."],
            CURRENT_DIR + "/bigquery/run/logs/successful_run_logs.jsonl",
            CURRENT_DIR + "/bigquery/run/results/successful_run_ol_events.json",
            CURRENT_DIR + "/bigquery/run/target/manifest.json",
        ),
        # failed snowflake run
        (
            "snowflake",
            ["dbt", "run", "..."],
            CURRENT_DIR + "/snowflake/run/logs/failed_run_logs.jsonl",
            CURRENT_DIR + "/snowflake/run/results/failed_run_ol_events.json",
            CURRENT_DIR + "/snowflake/run/target/manifest.json",
        ),
        # postgres seed
        (
            "postgres",
            ["dbt", "seed", "..."],
            CURRENT_DIR + "/postgres/seed/logs/seed_logs.jsonl",
            CURRENT_DIR + "/postgres/seed/results/seed_ol_events.json",
            CURRENT_DIR + "/postgres/seed/target/manifest.json",
        ),
        # snowflake seed
        (
            "snowflake",
            ["dbt", "seed", "..."],
            CURRENT_DIR + "/snowflake/seed/logs/seed_logs.jsonl",
            CURRENT_DIR + "/snowflake/seed/results/seed_ol_events.json",
            CURRENT_DIR + "/snowflake/seed/target/manifest.json",
        ),
        # postgres snapshot
        (
            "postgres",
            ["dbt", "snapshot", "..."],
            CURRENT_DIR + "/postgres/snapshot/logs/snapshot_logs.jsonl",
            CURRENT_DIR + "/postgres/snapshot/results/snapshot_ol_events.json",
            CURRENT_DIR + "/postgres/snapshot/target/manifest.json",
        ),
        # snowflake snapshot
        (
            "snowflake",
            ["dbt", "snapshot", "..."],
            CURRENT_DIR + "/snowflake/snapshot/logs/snapshot_logs.jsonl",
            CURRENT_DIR + "/snowflake/snapshot/results/snapshot_ol_events.json",
            CURRENT_DIR + "/snowflake/snapshot/target/manifest.json",
        ),
        # postgres test
        (
            "postgres",
            ["dbt", "test", "..."],
            CURRENT_DIR + "/postgres/test/logs/test_logs.jsonl",
            CURRENT_DIR + "/postgres/test/results/test_ol_events.json",
            CURRENT_DIR + "/postgres/test/target/manifest.json",
        ),
        # postgres dbt tests on sources
        (
            "postgres",
            ["dbt", "test", "..."],
            CURRENT_DIR + "/postgres/test_source/logs/test_source_logs.jsonl",
            CURRENT_DIR + "/postgres/test_source/results/test_source_ol_events.json",
            CURRENT_DIR + "/postgres/test_source/target/manifest.json",
        ),
        # postgres build
        (
            "postgres",
            ["dbt", "build", "..."],
            CURRENT_DIR + "/postgres/build_command/logs/build_logs.jsonl",
            CURRENT_DIR + "/postgres/build_command/results/build_ol_events.json",
            CURRENT_DIR + "/postgres/build_command/target/manifest.json",
        ),
        # duckdb singular tests — verifies that DataQualityAssertions are attached to
        # the referenced parent datasets (via parent_map) for tests without attached_node
        (
            "duckdb",
            ["dbt", "test", "..."],
            CURRENT_DIR + "/duckdb/test_singular_tests/logs/singular_test_logs.jsonl",
            CURRENT_DIR + "/duckdb/test_singular_tests/results/singular_test_ol_events.json",
            CURRENT_DIR + "/duckdb/test_singular_tests/target/manifest.json",
        ),
    ],
    ids=[
        # run command
        "postgres_successful_dbt_run",
        "postgres_failed_dbt_run",
        "snowflake_successful_dbt_run",
        "bigquery_successful_dbt_run",
        "snowflake_failed_dbt_run",
        # seed command
        "postgres_dbt_seed",
        "snowflake_dbt_seed",
        # snapshot command
        "postgres_dbt_snapshot",
        "snowflake_dbt_snapshot",
        # test command
        "postgres_dbt_test",
        "postgres_dbt_test_source",
        # build command
        "postgres_dbt_build",
        # singular tests
        "duckdb_singular_tests",
    ],
)
@mock.patch("openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command")
def test_parse(mock_dbt_run_command, target, command_line, logs_path, expected_ol_events_path, manifest_path):
    def parsed():
        processor.received_dbt_command_completed = True
        return open(logs_path).readlines()

    mock_dbt_run_command.side_effect = parsed

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target=target,
        dbt_command_line=command_line,
    )

    processor.manifest_path = manifest_path

    actual_ol_events = list(ol_event_to_dict(event) for event in processor.parse())
    expected_ol_events = json.load(open(expected_ol_events_path))

    assert match(expected=expected_ol_events, result=actual_ol_events, ordered_list=True)


@pytest.mark.parametrize(
    "target, expected_adapter_type",
    [
        ("postgres", Adapter.POSTGRES),
        ("snowflake", Adapter.SNOWFLAKE),
    ],
    ids=["postgres", "snowflake"],
)
@mock.patch("openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command")
def test_adapter_type(mock_dbt_run_command, target, expected_adapter_type):
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target=target,
        dbt_command_line=["dbt", "run", "..."],
    )

    def parsed():
        processor.received_dbt_command_completed = True
        return []

    mock_dbt_run_command.side_effect = parsed

    try:
        next(processor.parse())
    except StopIteration:
        pass

    assert processor.adapter_type == expected_adapter_type


@pytest.mark.parametrize(
    "target, expected_dataset_namespace",
    [
        ("postgres", "postgres://postgres:5432"),
        ("snowflake", "snowflake://mysnowflakeaccount.us-east-1.aws"),
    ],
    ids=["postgres", "snowflake"],
)
@mock.patch("openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command")
def test_dataset_namespace(mock_run_dbt_command, target, expected_dataset_namespace):
    def parsed():
        processor.received_dbt_command_completed = True
        return []

    mock_run_dbt_command.side_effect = parsed

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target=target,
        dbt_command_line=["dbt", "run", "..."],
    )

    try:
        next(processor.parse())
    except StopIteration:
        pass

    assert processor.dataset_namespace == expected_dataset_namespace


@pytest.mark.parametrize(
    "adapter_type, dataset_namespace, adapter_response, expected_external_query_id",
    [
        (
            Adapter.BIGQUERY,
            "bigquery",
            {"project_id": "test-project", "location": "US", "job_id": "job-123"},
            "test-project:US.job-123",
        ),
        (
            Adapter.BIGQUERY,
            "bigquery",
            {"project_id": "test-project", "job_id": "job-123"},
            "job-123",
        ),
        (
            Adapter.BIGQUERY,
            "bigquery",
            {"location": "US", "job_id": "job-123"},
            "job-123",
        ),
        (Adapter.BIGQUERY, "bigquery", {"job_id": "job-123"}, "job-123"),
        (Adapter.SNOWFLAKE, "snowflake://test-account", {"query_id": "query-123"}, "query-123"),
    ],
    ids=[
        "bigquery_full_job_reference",
        "bigquery_project_and_job_id",
        "bigquery_location_and_job_id",
        "bigquery_job_id_only",
        "query_id_adapter",
    ],
)
def test_node_finished_external_query(
    adapter_type, dataset_namespace, adapter_response, expected_external_query_id
):
    processor = node_finished_processor(
        adapter_type=adapter_type,
        dataset_namespace=dataset_namespace,
    )

    event = processor.parse_node_finished_event(
        node_finished_event(adapter_response=adapter_response),
    )
    external_query = ol_event_to_dict(event)["run"]["facets"]["externalQuery"]

    assert external_query["externalQueryId"] == expected_external_query_id
    assert external_query["source"] == dataset_namespace


def test_node_finished_bigquery_missing_job_id_has_no_external_query():
    processor = node_finished_processor(adapter_type=Adapter.BIGQUERY, dataset_namespace="bigquery")

    event = processor.parse_node_finished_event(
        node_finished_event(adapter_response={"project_id": "test-project", "location": "US"}),
    )

    assert "externalQuery" not in ol_event_to_dict(event)["run"]["facets"]


@pytest.mark.parametrize("resource_type", ["model", "test"])
def test_node_finished_source_identifier(resource_type):
    """Live model and test events agree on the physical source dataset identity."""
    processor = node_finished_processor(adapter_type=Adapter.BIGQUERY, dataset_namespace="bigquery")
    processor.__dict__["catalog"] = None
    source_id = "source.jaffle_shop.raw.orders"
    processor._compiled_manifest["sources"][source_id] = {
        "database": "REPORTING",
        "schema": "RAW",
        "name": "orders",
        "identifier": "api_orders",
        "columns": {},
    }
    model_id = "model.jaffle_shop.orders"
    test_id = "test.jaffle_shop.not_null_orders_id"
    processor._compiled_manifest["parent_map"][model_id] = [source_id]
    # dbt leaves attached_node empty on source tests; the referenced source sorts last.
    other_source_id = "source.jaffle_shop.raw.payments"
    processor._compiled_manifest["sources"][other_source_id] = {
        "database": "REPORTING",
        "schema": "RAW",
        "name": "payments",
        "columns": {},
    }
    processor._compiled_manifest["parent_map"][test_id] = [source_id, other_source_id]
    processor._compiled_manifest["nodes"][test_id]["attached_node"] = None
    processor._compiled_manifest["nodes"][test_id]["test_metadata"]["kwargs"]["model"] = (
        "{{ get_where_subquery(source('raw', 'orders')) }}"
    )
    processor._compiled_manifest["nodes"][model_id]["compiled_code"] = (
        "select id as order_id from REPORTING.RAW.api_orders"
    )

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id=model_id if resource_type == "model" else test_id,
            resource_type=resource_type,
            node_status="success" if resource_type == "model" else "pass",
        )
    )

    assert [(dataset.namespace, dataset.name) for dataset in event.inputs] == [
        ("bigquery", "REPORTING.RAW.api_orders")
    ]
    if resource_type == "model":
        lineage = event.outputs[0].facets["columnLineage"].fields["order_id"].inputFields
        assert [(field.namespace, field.name) for field in lineage] == [
            ("bigquery", "REPORTING.RAW.api_orders")
        ]
    else:
        assert event.inputs[0].facets["dataQualityAssertions"].assertions[0].success


def test_test_node_finished_assertion_carries_test_name():
    # The run_results path sets Assertion.name from the manifest node; the structured-logs
    # path has to produce the same facet.
    processor = node_finished_processor()

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="test.jaffle_shop.not_null_orders_id",
            resource_type="test",
            node_status="pass",
        ),
    )
    assertions = ol_event_to_dict(event)["inputs"][0]["facets"]["dataQualityAssertions"]["assertions"]

    assert len(assertions) == 1
    assert assertions[0]["assertion"] == "not_null"
    assert assertions[0]["name"] == "not_null_orders_id"


@pytest.mark.parametrize(
    "node_status, event_type, status",
    [
        ("pass", "COMPLETE", "pass"),
        ("fail", "FAIL", "fail"),
        ("error", "FAIL", "error"),
        ("skipped", "ABORT", "skip"),
    ],
)
def test_test_node_finished_reports_status_in_both_facets(node_status, event_type, status):
    processor = node_finished_processor()

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="test.jaffle_shop.not_null_orders_id", resource_type="test", node_status=node_status
        ),
    )

    assert event.eventType.name == event_type
    (assertion,) = event.inputs[0].facets["dataQualityAssertions"].assertions
    assert (assertion.status, assertion.success) == (status, status == "pass")
    # dbt logs `num_failures: 0` for a test that never ran; only a test that ran has a count.
    ran = status in ("pass", "fail")
    assert (assertion.actual, assertion.expected) == (("0", "0") if ran else (None, None))


@pytest.mark.parametrize(
    "node_status, message, severity, expected",
    [
        ("warn", "Got 5 results, configured to warn if >0", "warn", ">0"),
        ("fail", "Got 50 results, configured to fail if >10", "error", ">10"),
        # --warn-error on warn_if alone
        ("fail", "Got 5 results, configured to fail if > 0", "error", ">0"),
    ],
)
def test_test_node_finished_reports_the_severity_dbt_applied(node_status, message, severity, expected):
    processor = node_finished_processor()
    test_node = processor._compiled_manifest["nodes"]["test.jaffle_shop.not_null_orders_id"]
    test_node["config"] = {"severity": "ERROR", "warn_if": ">0", "error_if": ">10"}
    event_data = node_finished_event(
        unique_id="test.jaffle_shop.not_null_orders_id", resource_type="test", node_status=node_status
    )
    event_data["data"]["run_result"].update(num_failures=5, message=message)

    event = processor.parse_node_finished_event(event_data)

    (assertion,) = event.inputs[0].facets["dataQualityAssertions"].assertions
    assert (assertion.status, assertion.severity, assertion.expected) == ("fail", severity, expected)


def test_model_node_finished_partial_success_is_fail():
    # A microbatch model where only some batches worked is "partial success" in
    # dbt 1.9+ and dbt exits non-zero. The run_results path already maps it to
    # FAIL; structured logs must not report it as OTHER.
    processor = node_finished_processor()
    event_data = node_finished_event(node_status="partial success")
    event_data["data"]["run_result"]["message"] = "some batches failed"

    event = processor.parse_node_finished_event(event_data)

    assert event.eventType.name == "FAIL"
    assert event.run.facets["errorMessage"].message == "some batches failed"


def test_test_node_finished_with_unknown_status_has_no_test_facets():
    processor = node_finished_processor()

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="test.jaffle_shop.not_null_orders_id", resource_type="test", node_status="canceled"
        ),
    )

    assert event.eventType.name == "OTHER"
    assert "dataQualityAssertions" not in event.inputs[0].facets


def test_test_node_finished_has_no_external_query():
    processor = node_finished_processor(
        adapter_type=Adapter.SNOWFLAKE,
        dataset_namespace="snowflake://test-account",
    )

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="test.jaffle_shop.not_null_orders_id",
            resource_type="test",
            adapter_response={"query_id": "query-123"},
            node_status="pass",
        ),
    )

    assert "externalQuery" not in ol_event_to_dict(event)["run"]["facets"]


def polars_processor_with_unsupported_default_catalog():
    """The test node inherits the default catalog, a local one; the tested model is in an Iceberg one."""
    processor = node_finished_processor(adapter_type=Adapter.POLARS)
    processor.polars_catalogs = parse_polars_profile(
        {
            "catalog": "REPORTING",
            "catalogs": [
                {"name": "REPORTING", "type": "local"},
                {"name": "lake", "type": "iceberg", "uri": "https://catalog.example.com/api"},
            ],
        }
    )
    processor.compiled_manifest["nodes"]["model.jaffle_shop.orders"]["config"] = {"catalog": "lake"}
    return processor


def test_polars_relative_sqlite_catalog_is_resolved_against_the_project_dir():
    processor = node_finished_processor(adapter_type=Adapter.POLARS)
    processor.extract_dataset_namespace(
        {"type": "polars", "catalogs": [{"name": "local", "type": "iceberg", "uri": "sqlite:///catalog.db"}]}
    )
    namespace = processor.dataset_namespace
    assert namespace.startswith("sqlite:///")
    assert namespace.endswith(f"{Path(CURRENT_DIR).resolve().as_posix()}/catalog.db")


@pytest.mark.parametrize("event_type", ["start", "finished"])
def test_polars_test_node_without_stored_failures_has_no_output(event_type):
    processor = polars_processor_with_unsupported_default_catalog()
    finished = node_finished_event(
        unique_id="test.jaffle_shop.not_null_orders_id", resource_type="test", node_status="pass"
    )
    if event_type == "start":
        processor.node_id_to_ol_run_id["test.jaffle_shop.not_null_orders_id"] = DUMMY_UUID_4
        event = processor._parse_node_start_event(
            {**finished, "info": {"name": "NodeStart", "ts": "2024-01-01T00:00:00.000000Z"}}
        )
    else:
        event = processor.parse_node_finished_event(finished)

    event = ol_event_to_dict(event)
    assert event["outputs"] == []
    assert [(i["namespace"], i["name"]) for i in event["inputs"]] == [
        ("https://catalog.example.com/api", "TEST_GENERAL.orders")
    ]


@pytest.mark.parametrize(
    "config, command_line, env",
    [
        ({"store_failures": True}, [], {}),
        ({"store_failures_as": "table"}, [], {}),
        # neither is configured, so dbt falls back to the global flag
        ({"store_failures": None, "store_failures_as": None}, ["--store-failures"], {}),
        ({"store_failures": None, "store_failures_as": None}, [], {"DBT_STORE_FAILURES": "true"}),
    ],
    ids=["config", "as_table", "cli_flag", "env_var"],
)
def test_polars_test_node_storing_failures_uses_its_catalog(config, command_line, env, monkeypatch):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    processor = polars_processor_with_unsupported_default_catalog()
    processor.dbt_command_line = ["dbt", "build", *command_line]
    processor.compiled_manifest["nodes"]["test.jaffle_shop.not_null_orders_id"]["config"] = config
    with pytest.raises(NotImplementedError, match="catalog 'REPORTING'"):
        processor.parse_node_finished_event(
            node_finished_event(
                unique_id="test.jaffle_shop.not_null_orders_id", resource_type="test", node_status="pass"
            )
        )


@pytest.mark.parametrize(
    "unique_id, resource_type, node_status",
    [
        ("model.jaffle_shop.orders", "model", "success"),
        ("model.jaffle_shop.orders", "model", "fail"),
        ("snapshot.jaffle_shop.orders_snapshot", "snapshot", "success"),
    ],
    ids=["model_complete", "model_fail", "snapshot_complete"],
)
def test_node_finished_attaches_column_lineage(unique_id, resource_type, node_status):
    processor = node_finished_processor()
    compiled_sql = "select id as order_id from REPORTING.TEST_GENERAL.stg_orders"
    processor._compiled_manifest["nodes"][unique_id]["compiled_code"] = compiled_sql
    facet = sample_column_lineage_facet()
    processor.get_column_lineage = mock.Mock(return_value=facet)

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id=unique_id,
            resource_type=resource_type,
            node_status=node_status,
        )
    )
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]

    assert output_facets["columnLineage"] == ol_event_to_dict(facet)
    processor.get_column_lineage.assert_called_once_with("test-namespace", compiled_sql, mock.ANY)


def test_node_finished_missing_compiled_sql_has_no_column_lineage():
    processor = node_finished_processor()
    processor.get_column_lineage = mock.Mock(return_value=sample_column_lineage_facet())

    event = processor.parse_node_finished_event(node_finished_event())
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]

    assert "columnLineage" not in output_facets
    processor.get_column_lineage.assert_not_called()


def test_node_finished_uses_compiled_sql_fallback_for_column_lineage():
    processor = node_finished_processor()
    compiled_sql = "select id as order_id from REPORTING.TEST_GENERAL.stg_orders"
    processor._compiled_manifest["nodes"]["model.jaffle_shop.orders"]["compiled_sql"] = compiled_sql
    facet = sample_column_lineage_facet()
    processor.get_column_lineage = mock.Mock(return_value=facet)

    event = processor.parse_node_finished_event(node_finished_event())
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]

    assert output_facets["columnLineage"] == ol_event_to_dict(facet)
    processor.get_column_lineage.assert_called_once_with("test-namespace", compiled_sql, mock.ANY)


def test_node_finished_column_lineage_parse_failure_has_no_column_lineage():
    processor = node_finished_processor()
    compiled_sql = "select id as order_id from REPORTING.TEST_GENERAL.stg_orders"
    processor._compiled_manifest["nodes"]["model.jaffle_shop.orders"]["compiled_code"] = compiled_sql
    processor.get_column_lineage = mock.Mock(return_value=None)

    event = processor.parse_node_finished_event(node_finished_event())
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]

    assert "columnLineage" not in output_facets
    processor.get_column_lineage.assert_called_once_with("test-namespace", compiled_sql, mock.ANY)


def test_test_node_finished_has_no_column_lineage():
    processor = node_finished_processor()
    processor._compiled_manifest["nodes"]["test.jaffle_shop.not_null_orders_id"]["compiled_code"] = (
        "select id from REPORTING.TEST_GENERAL.orders"
    )
    processor.get_column_lineage = mock.Mock(return_value=sample_column_lineage_facet())

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="test.jaffle_shop.not_null_orders_id",
            resource_type="test",
            node_status="pass",
        )
    )
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]

    assert "columnLineage" not in output_facets
    processor.get_column_lineage.assert_not_called()


@pytest.mark.parametrize(
    "dbt_log_events, expected_ol_events, dbt_event_type, manifest_path",
    [
        (
            CURRENT_DIR + "/postgres/events/logs/MainReportVersion.yaml",
            CURRENT_DIR + "/postgres/events/results/MainReportVersion_OL.yaml",
            "MainReportVersion",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/successful_CommandCompleted.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_CommandCompleted_OL.yaml",
            "CommandCompleted",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/failed_CommandCompleted.yaml",
            CURRENT_DIR + "/postgres/events/results/failed_CommandCompleted_OL.yaml",
            "CommandCompleted",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/NodeStart.yaml",
            CURRENT_DIR + "/postgres/events/results/NodeStart_OL.yaml",
            "NodeStart",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/successful_NodeFinished.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_NodeFinished_OL.yaml",
            "NodeFinished",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/failed_NodeFinished.yaml",
            CURRENT_DIR + "/postgres/events/results/failed_NodeFinished_OL.yaml",
            "NodeFinished",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/SQLQuery.yaml",
            CURRENT_DIR + "/postgres/events/results/SQLQuery_OL.yaml",
            "SQLQuery",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/successful_SQLQueryStatus.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_SQLQueryStatus_OL.yaml",
            "SQLQueryStatus",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/failed_SQLQueryStatus.yaml",
            CURRENT_DIR + "/postgres/events/results/failed_SQLQueryStatus_OL.yaml",
            "SQLQueryStatus",
            CURRENT_DIR + "/postgres/run/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/failed_test_NodeFinished.yaml",
            CURRENT_DIR + "/postgres/events/results/failed_test_NodeFinished_OL.yaml",
            "NodeFinished",
            CURRENT_DIR + "/postgres/test/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/successful_test_NodeFinished.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_test_NodeFinished_OL.yaml",
            "NodeFinished",
            CURRENT_DIR + "/postgres/test/target/manifest.json",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/skipped_test_NodeFinished.yaml",
            CURRENT_DIR + "/postgres/events/results/skipped_test_NodeFinished_OL.yaml",
            "NodeFinished",
            CURRENT_DIR + "/postgres/test/target/manifest.json",
        ),
    ],
    ids=[
        "MainReportVersion",
        "successful_CommandCompleted",
        "failed_CommandCompleted",
        "NodeStart",
        "successful_NodeFinished",
        "failed_NodeFinished",
        "SQLQuery",
        "successful_SQLQueryStatus",
        "failed_SQLQueryStatus",
        "failed_test_NodeFinished",
        "successful_test_NodeFinished",
        "skipped_test_NodeFinished",
    ],
)
@mock.patch("openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command")
def test_parse_dbt_events(
    mock_dbt_run_command, dbt_log_events, expected_ol_events, dbt_event_type, manifest_path
):
    """
    This tests:
    1. the parent/child relationship of OL events
    2. the runId remains the same for the START/COMPLETE/FAIL OL events
    """

    def parsed():
        processor.received_dbt_command_completed = True
        return [json.dumps(dbt_event) for dbt_event in yaml.safe_load(open(dbt_log_events))]

    mock_dbt_run_command.side_effect = parsed

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.manifest_path = manifest_path
    actual_ol_events = list(ol_event_to_dict(event) for event in processor.parse())
    expected_ol_events = yaml.safe_load(open(expected_ol_events))

    assert match(expected=expected_ol_events, result=actual_ol_events, ordered_list=True)

    command_start_event = actual_ol_events[0]

    if dbt_event_type == "CommandCompleted":
        command_completed_event = actual_ol_events[1]

        assert command_start_event["run"]["runId"] == command_completed_event["run"]["runId"]

    elif dbt_event_type == "NodeStart":
        node_start_event = actual_ol_events[1]

        assert command_start_event["run"]["runId"] == get_from_nullable_chain(
            node_start_event, "run.facets.parent.run.runId".split(".")
        )

    elif dbt_event_type == "NodeFinished":
        node_start_event = actual_ol_events[1]
        node_finished_event = actual_ol_events[2]

        assert node_start_event["run"]["runId"] == node_finished_event["run"]["runId"]

    elif dbt_event_type == "SQLQuery":
        node_start_event = actual_ol_events[1]
        sql_query_start_event = actual_ol_events[2]

        assert node_start_event["run"]["runId"] == get_from_nullable_chain(
            sql_query_start_event, "run.facets.parent.run.runId".split(".")
        )

    elif dbt_event_type == "SQLQueryStatus":
        node_start_event = actual_ol_events[1]
        sql_query_start_event = actual_ol_events[2]
        sql_query_status_event = actual_ol_events[3]

        assert sql_query_start_event["run"]["runId"] == sql_query_status_event["run"]["runId"]
        assert node_start_event["run"]["runId"] == get_from_nullable_chain(
            sql_query_status_event, "run.facets.parent.run.runId".split(".")
        )


@pytest.mark.parametrize(
    "dbt_event, expected_job_name, dbt_command",
    [
        # model
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {"alias": "orders", "database": "postgres", "schema": "public"},
                        "resource_type": "model",
                        "unique_id": "model.jaffle_shop.orders",
                    }
                }
            },
            "model.jaffle_shop.orders",
            "run",
        ),
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {"alias": "orders", "database": "postgres", "schema": "public"},
                        "resource_type": "model",
                        "unique_id": "model.jaffle_shop.orders",
                    }
                }
            },
            "model.jaffle_shop.orders",
            "build",
        ),
        # snapshot
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {"alias": "orders", "database": "postgres", "schema": "public"},
                        "resource_type": "snapshot",
                        "unique_id": "snapshot.jaffle_shop.orders",
                    }
                }
            },
            "snapshot.jaffle_shop.orders",
            "snapshot",
        ),
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {"alias": "orders", "database": "postgres", "schema": "public"},
                        "resource_type": "snapshot",
                        "unique_id": "snapshot.jaffle_shop.orders",
                    }
                }
            },
            "snapshot.jaffle_shop.orders",
            "build",
        ),
        # test
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {
                            "alias": "not_null_customers_customer_id",
                            "database": "postgres",
                            "schema": "public_dbt_test__audit",
                        },
                        "resource_type": "test",
                        "unique_id": "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
                    }
                }
            },
            "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
            "test",
        ),
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {
                            "alias": "not_null_customers_customer_id",
                            "database": "postgres",
                            "schema": "public_dbt_test__audit",
                        },
                        "resource_type": "test",
                        "unique_id": "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
                    }
                }
            },
            "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
            "build",
        ),
        # seeds
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {
                            "alias": "raw_customers",
                            "database": "postgres",
                            "schema": "public",
                        },
                        "resource_type": "seed",
                        "unique_id": "seed.jaffle_shop.raw_customers",
                    }
                }
            },
            "seed.jaffle_shop.raw_customers",
            "seed",
        ),
        (
            {
                "data": {
                    "node_info": {
                        "node_relation": {
                            "alias": "raw_customers",
                            "database": "postgres",
                            "schema": "public",
                        },
                        "resource_type": "seed",
                        "unique_id": "seed.jaffle_shop.raw_customers",
                    }
                }
            },
            "seed.jaffle_shop.raw_customers",
            "build",
        ),
    ],
    ids=["run_mode", "build_model", "snapshot", "build_snapshot", "test", "build_test", "seed", "build_seed"],
)
def test_node_job_name(dbt_event, expected_job_name, dbt_command):
    """
    Tests the OL job name given to every dbt node type
    """
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.dbt_command = dbt_command

    actual_job_name = processor._get_job_name(dbt_event)

    assert expected_job_name == actual_job_name


@pytest.mark.parametrize(
    "dbt_events, expected_sql_job_names",
    [
        (
            [
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_orders"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T19:45:53.117597Z"},
                },
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_orders"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T20:45:53.117597Z"},
                },
            ],
            [
                "model.jaffle_shop.stg_orders.sql.1",
                "model.jaffle_shop.stg_orders.sql.2",
            ],
        ),
        (
            [
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_payments"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T19:45:53.117597Z"},
                },
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_payments"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T20:45:53.117597Z"},
                },
                # the same as the first one
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_payments"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T19:45:53.117597Z"},
                },
            ],
            [
                "model.jaffle_shop.stg_payments.sql.1",
                "model.jaffle_shop.stg_payments.sql.2",
                "model.jaffle_shop.stg_payments.sql.1",
            ],
        ),
        (
            [
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_payments"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T19:45:53.117597Z"},
                },
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_payments"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T20:45:53.117597Z"},
                },
                # on a different node_id
                {
                    "data": {
                        "node_info": {"unique_id": "model.jaffle_shop.stg_orders"},
                        "sql": "SELECT * ...",
                    },
                    "info": {"ts": "2024-11-20T19:45:53.117597Z"},
                },
            ],
            [
                "model.jaffle_shop.stg_payments.sql.1",
                "model.jaffle_shop.stg_payments.sql.2",
                "model.jaffle_shop.stg_orders.sql.1",
            ],
        ),
    ],
    ids=["without_duplicates", "with_duplicate_sql", "with_different_node_ids"],
)
def test_sql_job_name(dbt_events, expected_sql_job_names):
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )

    actual_sql_job_names = [processor._get_sql_job_name(event) for event in dbt_events]

    assert actual_sql_job_names == expected_sql_job_names


@pytest.mark.parametrize(
    "dbt_log_events, expected_ol_events, parent_id_env_var",
    [
        (
            CURRENT_DIR + "/postgres/events/logs/successful_CommandCompleted.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_CommandCompleted_OL.yaml",
            f"my_parent_namespace/my_parent_job_name/{DUMMY_UUID_4}",
        ),
        (
            CURRENT_DIR + "/postgres/events/logs/successful_CommandCompleted.yaml",
            CURRENT_DIR + "/postgres/events/results/successful_CommandCompleted_OL.yaml",
            "",
        ),
    ],
    ids=["with_env_var", "without_env_var"],
)
def test_parent_run_metadata(dbt_log_events, expected_ol_events, parent_id_env_var, monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_PARENT_ID", parent_id_env_var)
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command",
        lambda self: [json.dumps(dbt_event) for dbt_event in yaml.safe_load(open(dbt_log_events))],
    )

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"
    actual_ol_events = list(ol_event_to_dict(event) for event in processor.parse())
    expected_ol_events = yaml.safe_load(open(expected_ol_events))

    assert match(expected=expected_ol_events, result=actual_ol_events, ordered_list=True)


@mock.patch("openlineage.common.provider.dbt.utils.datetime", wraps=datetime.datetime)
def test_missing_command_completed(mock_dt, monkeypatch):
    missing_command_completed = CURRENT_DIR + "/postgres/events/logs/missing_command_completed.yaml"
    missing_command_completed_ol_events = (
        CURRENT_DIR + "/postgres/events/results/missing_command_completed_OL.yaml"
    )
    mock_dt.now.return_value = datetime.datetime(2024, 1, 1, 0, 0, 0, 1, tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command",
        lambda self: [json.dumps(dbt_event) for dbt_event in yaml.safe_load(open(missing_command_completed))],
    )

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"
    actual_ol_events = list(ol_event_to_dict(event) for event in processor.parse())
    expected_ol_events = yaml.safe_load(open(missing_command_completed_ol_events))
    assert match(expected=expected_ol_events, result=actual_ol_events, ordered_list=True)


@pytest.mark.parametrize(
    "dbt_process_return_code, expected_processor_return_code",
    [(0, 0), (1, 1), (2, 2)],
    ids=["success", "failure", "error"],
)
def test_run_dbt_command(dbt_process_return_code, expected_processor_return_code, monkeypatch):
    popen_mock = mock.Mock()
    process_mock = mock.Mock()
    monkeypatch.setattr("openlineage.common.provider.dbt.structured_logs.subprocess.Popen", popen_mock)
    monkeypatch.setattr("openlineage.common.provider.dbt.structured_logs.IncrementalFileReader", mock.Mock())
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._open_dbt_log_file",
        mock.Mock(),
    )
    monkeypatch.setattr("os.stat", mock.Mock())
    popen_mock.return_value = process_mock
    process_mock.wait.return_value = dbt_process_return_code
    process_mock.poll.return_value = 1

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"
    processor.received_dbt_command_completed = True

    list(processor._run_dbt_command())

    assert expected_processor_return_code == processor.dbt_command_return_code


@mock.patch("openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command")
def test_catchable_exception_without_sql_query_is_ignored(mock_dbt_run_command):
    # dbt 1.5 to 1.12 log NodeStart, CatchableExceptionOnRun, NodeFinished and no SQLQuery for a node that
    # fails to compile, e.g. a generic test whose macro is undefined
    events_dir = CURRENT_DIR + "/postgres/events/logs/"
    main_report, node_start, failed_node_finished = yaml.safe_load(
        open(events_dir + "failed_NodeFinished.yaml")
    )
    _, _, sql_query, sql_query_status = yaml.safe_load(open(events_dir + "successful_SQLQueryStatus.yaml"))
    _, command_completed = yaml.safe_load(open(events_dir + "successful_CommandCompleted.yaml"))
    compilation_error = "Compilation Error in model stg_customers\n  'test_is_positive' is undefined"
    catchable_exception = {
        "data": {
            "exc": compilation_error,
            "exc_info": "Traceback (most recent call last): ...",
            "node_info": {**node_start["data"]["node_info"], "node_status": "compiling"},
        },
        "info": {**node_start["info"], "name": "CatchableExceptionOnRun", "level": "debug"},
    }
    failed_node_finished["data"]["run_result"]["message"] = compilation_error
    dbt_events = [
        main_report,
        node_start,
        catchable_exception,
        failed_node_finished,
        node_start,
        sql_query,
        sql_query_status,
        # the SQL query run is already closed: this one must not close it a second time
        catchable_exception,
        command_completed,
    ]

    def parsed():
        processor.received_dbt_command_completed = True
        return [json.dumps(dbt_event) for dbt_event in dbt_events]

    mock_dbt_run_command.side_effect = parsed

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"
    ol_events = list(processor.parse())

    assert [(event.eventType.value, event.job.name) for event in ol_events] == [
        ("START", "dbt-run-jaffle_shop"),
        ("START", "model.jaffle_shop.stg_customers"),
        ("FAIL", "model.jaffle_shop.stg_customers"),
        ("START", "model.jaffle_shop.stg_customers"),
        ("START", "model.jaffle_shop.stg_customers.sql.1"),
        ("COMPLETE", "model.jaffle_shop.stg_customers.sql.1"),
        ("COMPLETE", "dbt-run-jaffle_shop"),
    ]
    assert ol_events[2].run.facets["errorMessage"].message == compilation_error
    assert all("extractionError" not in event.run.facets for event in ol_events)


# stands in for dbt: model_a starts and runs a query, then dbt logs an event dbt-ol can't parse (it has
# no name), so parsing raises
FAKE_DBT_SCRIPT = """
import json, os, sys, time

log_path = sys.argv[sys.argv.index("--log-path") + 1]

def log(name, data):
    info = {"name": name, "ts": "2026-01-01T00:00:00.000000Z", "invocation_id": "1234", "msg": name}
    with open(os.path.join(log_path, "dbt.log"), "a") as f:
        f.write(json.dumps({"info": info, "data": data}) + "\\n")

def node_info(name):
    return {
        "unique_id": f"model.jaffle_shop.{name}",
        "resource_type": "model",
        "node_started_at": "2026-01-01T00:00:00.000000Z",
        "node_status": "started",
    }

log("MainReportVersion", {"version": "v1.12.6"})
log("NodeStart", {"node_info": node_info("model_a")})
log("SQLQuery", {"node_info": node_info("model_a"), "sql": "select 1"})
time.sleep(0.5)
with open(os.path.join(log_path, "dbt.log"), "a") as f:
    f.write(json.dumps({"info": {"ts": "2026-01-01T00:00:00.000000Z"}, "data": {}}) + "\\n")
log("NodeStart", {"node_info": node_info("model_b")})
time.sleep(1)
exit_code = int(os.environ["FAKE_DBT_EXIT_CODE"])
log("CommandCompleted", {"success": exit_code == 0, "completed_at": "2026-01-01T00:00:01.000000Z"})
open(os.environ["FAKE_DBT_DONE"], "w").close()
sys.exit(exit_code)
"""


@pytest.mark.parametrize(
    "dbt_exit_code, expected_dbt_run_state",
    [(0, "COMPLETE"), (1, "FAIL")],
    ids=["dbt_success", "dbt_failure"],
)
def test_parse_waits_for_dbt_after_event_parsing_error(
    dbt_exit_code, expected_dbt_run_state, tmp_path, monkeypatch
):
    # an executable named like dbt: the dbt command line starts with the dbt executable
    fake_dbt = tmp_path / "dbt"
    fake_dbt.write_text(f"#!{sys.executable}\n{FAKE_DBT_SCRIPT}")
    fake_dbt.chmod(0o755)
    monkeypatch.setenv("FAKE_DBT_DONE", str(tmp_path / "done"))
    monkeypatch.setenv("FAKE_DBT_EXIT_CODE", str(dbt_exit_code))

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=[str(fake_dbt), "run", "--log-path", str(tmp_path / "logs")],
    )
    processor.manifest_path = str(tmp_path / "manifest.json")

    events = list(processor.parse())

    assert (tmp_path / "done").exists(), "dbt-ol stopped waiting for the dbt process"
    assert processor.dbt_command_return_code == dbt_exit_code
    assert [(event.eventType.value, event.job.name) for event in events] == [
        ("START", "dbt-run-jaffle_shop"),
        ("START", "model.jaffle_shop.model_a"),
        ("START", "model.jaffle_shop.model_a.sql.1"),
        ("ABORT", "model.jaffle_shop.model_a.sql.1"),
        ("ABORT", "model.jaffle_shop.model_a"),
        (expected_dbt_run_state, "dbt-run-jaffle_shop"),
    ]
    starts, ends = events[:3], events[3:]
    assert [event.run.runId for event in ends] == [event.run.runId for event in reversed(starts)]
    for start, end in zip(reversed(starts), ends):
        assert end.run.facets.get("parent") == start.run.facets.get("parent")
        error = end.run.facets["extractionError"].errors[0]
        assert error.errorMessage.startswith("Failed to parse a dbt log event")
        assert "KeyError" in error.errorMessage
        assert end.eventTime.endswith("Z")


def test_dbt_command_abort_event_time_is_utc():
    processor = node_finished_processor()

    event = processor._get_dbt_command_abort_event()

    assert event.eventType.value == "ABORT"
    assert event.eventTime.endswith("Z")


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="the time zone can't be changed on this platform")
def test_get_current_event_timestamp_is_utc(monkeypatch):
    monkeypatch.setenv("TZ", "Asia/Kolkata")
    time.tzset()
    try:
        timestamp = get_current_event_timestamp()
    finally:
        monkeypatch.undo()
        time.tzset()

    parsed = datetime.datetime.strptime(timestamp, EVENT_TIMESTAMP_FORMAT).replace(
        tzinfo=datetime.timezone.utc
    )
    assert abs(datetime.datetime.now(datetime.timezone.utc) - parsed) < datetime.timedelta(minutes=1)
    assert get_event_timestamp(timestamp) == timestamp


@pytest.mark.parametrize(
    "input_dbt_command_line, expected_dbt_command_line",
    [
        (
            [
                "dbt",
                "run",
                "--select",
                "orders",
                "--vars",
                "{'foo': 'bar'}",
                "--profiles-dir",
                "my_profiles_dir",
            ],
            [
                "dbt",
                "run",
                "--select",
                "orders",
                "--vars",
                "{'foo': 'bar'}",
                "--profiles-dir",
                "my_profiles_dir",
                "--log-format-file",
                "json",
                "--log-level-file",
                "debug",
                "--log-path",
                os.path.join(CURRENT_DIR, DUMMY_RANDOM_LOG_FILE),
                "--log-file-max-bytes",
                DBT_LOG_FILE_MAX_BYTES,
                "--write-json",
            ],
        ),
        (
            [
                "dbt",
                "run",
                "--select",
                "orders",
                "--vars",
                "{'foo': 'bar'}",
                "--profiles-dir",
                "my_profiles_dir",
                "--log-path",
                "dbt-logs-1234",
            ],
            [
                "dbt",
                "run",
                "--select",
                "orders",
                "--vars",
                "{'foo': 'bar'}",
                "--profiles-dir",
                "my_profiles_dir",
                "--log-path",
                "dbt-logs-1234",
                "--log-format-file",
                "json",
                "--log-level-file",
                "debug",
                "--log-file-max-bytes",
                DBT_LOG_FILE_MAX_BYTES,
                "--write-json",
            ],
        ),
    ],
    ids=["with_no_log_path", "with_log_path"],
)
def test_executed_dbt_command_line(input_dbt_command_line, expected_dbt_command_line, monkeypatch):
    popen_mock = mock.Mock()
    monkeypatch.setattr("openlineage.common.provider.dbt.structured_logs.subprocess.Popen", popen_mock)
    monkeypatch.setattr("openlineage.common.provider.dbt.structured_logs.IncrementalFileReader", mock.Mock())
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._open_dbt_log_file",
        mock.Mock(),
    )
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.utils.generate_random_log_file_name", lambda: DUMMY_RANDOM_LOG_FILE
    )
    monkeypatch.setattr("os.stat", mock.Mock())

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=input_dbt_command_line,
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"
    processor.received_dbt_command_completed = True

    list(processor._run_dbt_command())

    actual_command_line = popen_mock.call_args[0][0]
    assert actual_command_line == expected_dbt_command_line


@pytest.mark.parametrize(
    "input_dbt_command_line, expected_dbt_log_file_path",
    [
        (
            ["dbt", "run", "--select", "orders", "--project-dir", "my-dbt-project"],
            os.path.join(CURRENT_DIR, DUMMY_RANDOM_LOG_FILE, "dbt.log"),
        ),
        (
            [
                "dbt",
                "run",
                "--select",
                "orders",
                "--project-dir",
                "my-dbt-project",
                "--log-path",
                "dbt-logs-1234",
            ],
            "dbt-logs-1234/dbt.log",
        ),
        (
            ["dbt", "run", "--select", "orders", "--log-path", "dbt-logs-1234"],
            "dbt-logs-1234/dbt.log",
        ),
        (
            ["dbt", "run", "--select", "orders", "--log-path", "/tmp/dbt/dbt-logs-1234"],
            "/tmp/dbt/dbt-logs-1234/dbt.log",
        ),
    ],
    ids=["with_no_log_path", "with_log_path", "without_project_dir", "fully_qualified_path"],
)
def test_logfile_path(input_dbt_command_line, expected_dbt_log_file_path, monkeypatch):
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.utils.generate_random_log_file_name", lambda: DUMMY_RANDOM_LOG_FILE
    )

    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=input_dbt_command_line,
    )
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"

    assert processor.dbt_log_file_path == expected_dbt_log_file_path


##################
# Manifest Integrity Tests
##################


@pytest.mark.parametrize(
    "manifest_data, expected_missing_nodes",
    [
        # Valid manifest - no missing nodes
        (
            {
                "parent_map": {
                    "model.test.orders": ["source.test.customers"],
                    "model.test.summary": ["model.test.orders"],
                },
                "nodes": {
                    "model.test.orders": {"name": "orders", "resource_type": "model"},
                    "model.test.summary": {"name": "summary", "resource_type": "model"},
                },
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            [],
        ),
        # Missing child node
        (
            {
                "parent_map": {"model.test.orders": ["model.test.missing_child"]},
                "nodes": {"model.test.orders": {"name": "orders", "resource_type": "model"}},
                "sources": {},
            },
            ["model.test.missing_child"],
        ),
        # Missing parent node
        (
            {
                "parent_map": {"model.test.missing_parent": ["source.test.customers"]},
                "nodes": {},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            ["model.test.missing_parent"],
        ),
        # Multiple missing nodes
        (
            {
                "parent_map": {
                    "model.test.missing1": ["model.test.missing2", "source.test.customers"],
                    "model.test.orders": ["model.test.missing3"],
                },
                "nodes": {"model.test.orders": {"name": "orders", "resource_type": "model"}},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            ["model.test.missing1", "model.test.missing2", "model.test.missing3"],
        ),
        # Mixed nodes and sources dependencies
        (
            {
                "parent_map": {
                    "model.test.orders": ["source.test.customers", "model.test.products"],
                    "model.test.summary": ["model.test.orders"],
                },
                "nodes": {
                    "model.test.orders": {"name": "orders", "resource_type": "model"},
                    "model.test.summary": {"name": "summary", "resource_type": "model"},
                    "model.test.products": {"name": "products", "resource_type": "model"},
                },
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            [],
        ),
    ],
    ids=[
        "valid_manifest",
        "missing_child_node",
        "missing_parent_node",
        "multiple_missing_nodes",
        "mixed_nodes_sources_valid",
    ],
)
def test_validate_manifest_integrity(manifest_data, expected_missing_nodes, caplog):
    """Test manifest integrity validation with various scenarios."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Set the compiled manifest directly to test validation
    processor._compiled_manifest = manifest_data

    # Clear any existing log records
    caplog.clear()

    # Call the validation method
    processor._validate_manifest_integrity()

    # Check warnings logged
    if expected_missing_nodes:
        assert "Manifest integrity check failed" in caplog.text
        warning_record = [
            record for record in caplog.records if "Manifest integrity check failed" in record.message
        ][0]
        assert f"Found {len(expected_missing_nodes)} nodes" in warning_record.message

        # Check that all expected missing nodes are mentioned in the log
        for missing_node in expected_missing_nodes:
            assert missing_node in warning_record.message
    else:
        assert "Manifest integrity check failed" not in caplog.text


def test_validate_manifest_integrity_empty_manifest(caplog):
    """Test validation with empty manifest."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Set empty manifest
    processor._compiled_manifest = {}

    # Clear any existing log records
    caplog.clear()

    # Call the validation method - should not crash
    processor._validate_manifest_integrity()

    # Should not log any warnings for empty manifest
    assert "Manifest integrity check failed" not in caplog.text


##################
# Stale manifest resilience tests
##################


@pytest.fixture(autouse=True)
def _fixture_manifests_count_as_this_invocation(request, monkeypatch):
    """The recorded logs and manifests come from different dbt runs, so their invocation_ids never match.

    Tests of that check request the ``real_invocation_check`` fixture to keep it.
    """
    if "real_invocation_check" not in request.fixturenames:
        monkeypatch.setattr(
            DbtStructuredLogsProcessor, "_written_by_this_invocation", lambda self, artifact: True
        )


@pytest.fixture
def real_invocation_check():
    """Keeps the invocation_id check that other tests turn off."""


def _make_processor():
    return DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run", "..."],
    )


def test_artifact_written_triggers_manifest_load(monkeypatch):
    """ArtifactWritten with WritableManifest causes compiled_manifest to be populated."""
    processor = _make_processor()
    processor.manifest_path = CURRENT_DIR + "/postgres/run/target/manifest.json"

    artifact_written_event = json.dumps(
        {
            "data": {"artifact_path": processor.manifest_path, "artifact_type": "WritableManifest"},
            "info": {"name": "ArtifactWritten", "invocation_id": "abc", "ts": "2024-01-01T00:00:00Z"},
        }
    )

    # Simulate MainReportVersion first so dbt_run_metadata is set up.
    main_report = json.dumps(
        {
            "data": {"version": "=1.10.0", "log_version": 3},
            "info": {"name": "MainReportVersion", "invocation_id": "abc", "ts": "2024-01-01T00:00:00Z"},
        }
    )

    def parsed(self):
        self.received_dbt_command_completed = True
        return [main_report, artifact_written_event]

    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.DbtStructuredLogsProcessor._run_dbt_command",
        parsed,
    )

    list(processor.parse())

    assert processor._compiled_manifest != {}
    assert "nodes" in processor._compiled_manifest


def _manifest_from_invocation(tmp_path, invocation_id):
    manifest = json.loads(Path(CURRENT_DIR + "/postgres/run/target/manifest.json").read_text())
    manifest["metadata"]["invocation_id"] = invocation_id
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path


def test_manifest_from_another_invocation_is_skipped(caplog, tmp_path, real_invocation_check):
    """compiled_manifest returns {} and warns when dbt's invocation_id in the manifest is not this run's."""
    processor = _make_processor()
    processor.manifest_path = str(_manifest_from_invocation(tmp_path, "earlier-run"))
    processor._dbt_invocation_id = "this-run"

    with mock.patch.object(processor, "load_metadata", wraps=processor.load_metadata) as load:
        assert processor.compiled_manifest == {}
        # not read again until dbt rewrites it
        assert processor.compiled_manifest == {}

    assert load.call_count == 1
    assert "was written by another dbt invocation (earlier-run, this one is this-run)" in caplog.text


def test_manifest_from_this_invocation_loads(tmp_path, real_invocation_check):
    """compiled_manifest loads a manifest dbt wrote in this invocation."""
    processor = _make_processor()
    processor.manifest_path = str(_manifest_from_invocation(tmp_path, "this-run"))
    processor._dbt_invocation_id = "this-run"

    assert "nodes" in processor.compiled_manifest


def test_rewritten_manifest_is_read_again(tmp_path, real_invocation_check):
    """A rejected manifest is loaded once dbt rewrites it for this invocation."""
    processor = _make_processor()
    path = _manifest_from_invocation(tmp_path, "earlier-run")
    processor.manifest_path = str(path)
    processor._dbt_invocation_id = "this-run"
    assert processor.compiled_manifest == {}

    _manifest_from_invocation(tmp_path, "this-run")
    os.utime(path, ns=(path.stat().st_mtime_ns + 1_000_000, path.stat().st_mtime_ns + 1_000_000))

    assert "nodes" in processor.compiled_manifest


def test_manifest_read_mid_write_is_retried(caplog, tmp_path, real_invocation_check):
    """A manifest dbt is still writing gives {} and a warning, and is read again on the next access."""
    processor = _make_processor()
    path = tmp_path / "manifest.json"
    path.write_text('{"metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"')
    processor.manifest_path = str(path)
    processor._dbt_invocation_id = "this-run"

    assert processor.compiled_manifest == {}
    assert "Could not load manifest.json" in caplog.text
    assert processor._rejected_manifest_state is None

    _manifest_from_invocation(tmp_path, "this-run")
    assert "nodes" in processor.compiled_manifest


def test_artifact_written_reads_manifest_that_matches_rejected_state(tmp_path, real_invocation_check):
    """dbt's ArtifactWritten makes the manifest be read even if its mtime and size match a rejected one."""
    processor = _make_processor()
    path = _manifest_from_invocation(tmp_path, "this-run")
    processor.manifest_path = str(path)
    processor._dbt_invocation_id = "this-run"
    # As on a filesystem with coarse mtimes: the rewritten file looks like the rejected one.
    stat = path.stat()
    processor._rejected_manifest_state = (stat.st_mtime_ns, stat.st_size)
    assert processor.compiled_manifest == {}

    event = {
        "data": {"artifact_path": str(path), "artifact_type": "WritableManifest"},
        "info": {"name": "ArtifactWritten", "invocation_id": "this-run", "ts": "2024-01-01T00:00:00Z"},
    }
    assert processor._parse_structured_log_event(json.dumps(event)) is None

    assert "nodes" in processor._compiled_manifest


@pytest.mark.parametrize(
    "written_by, this_run, expected",
    [
        ("01a1362d-e32a-7a10-8d04-62f853999b91", "01a1362d-e32a-7a10-8d04-62f853999b91", True),
        # dbt Core v2 falls back to the trace id: the same UUID without dashes
        ("01a1362d-e32a-7a10-8d04-62f853999b91", "01a1362de32a7a108d0462f853999b91", True),
        ("01a1362d-e32a-7a10-8d04-62f853999b91", "11111111-e32a-7a10-8d04-62f853999b91", False),
        (None, "this-run", True),
        ("earlier-run", None, True),
    ],
)
def test_written_by_this_invocation(written_by, this_run, expected, real_invocation_check):
    processor = _make_processor()
    processor._dbt_invocation_id = this_run

    assert processor._written_by_this_invocation({"metadata": {"invocation_id": written_by}}) is expected


def test_validate_manifest_integrity_missing_sections(caplog):
    """Test validation with manifest missing key sections."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Manifest with missing nodes and sources sections
    processor._compiled_manifest = {
        "parent_map": {"model.test.orders": ["source.test.customers"]}
        # Missing "nodes" and "sources" sections
    }

    caplog.clear()

    # Call validation - should handle missing sections gracefully
    processor._validate_manifest_integrity()

    # Should detect missing nodes since nodes/sources sections are empty
    assert "Manifest integrity check failed" in caplog.text
    assert "model.test.orders" in caplog.text
    assert "source.test.customers" in caplog.text


def test_validate_manifest_integrity_large_number_missing_nodes(caplog):
    """Test log truncation when many nodes are missing."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Create manifest with many missing nodes (more than 10)
    missing_nodes = [f"model.test.missing_{i}" for i in range(15)]
    parent_map = {node: [] for node in missing_nodes}

    processor._compiled_manifest = {"parent_map": parent_map, "nodes": {}, "sources": {}}

    caplog.clear()

    processor._validate_manifest_integrity()

    # Should log warning with truncated list
    assert "Manifest integrity check failed" in caplog.text
    warning_record = [
        record for record in caplog.records if "Manifest integrity check failed" in record.message
    ][0]
    assert "Found 15 nodes" in warning_record.message

    # Should only show first 10 missing nodes in the log message
    logged_missing_nodes = [node for node in missing_nodes if node in warning_record.message]
    assert len(logged_missing_nodes) == 10


def test_manifest_integrity_called_during_loading(monkeypatch):
    """Test that _validate_manifest_integrity is called when manifest is loaded."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Mock the load_metadata method to return a test manifest
    test_manifest = {
        "parent_map": {"model.test.orders": ["source.test.customers"]},
        "nodes": {"model.test.orders": {}},
        "sources": {"source.test.customers": {}},
    }

    mock_load_metadata = mock.Mock(return_value=test_manifest)
    monkeypatch.setattr(processor, "load_metadata", mock_load_metadata)

    # Mock os.path.isfile to return True for manifest path
    monkeypatch.setattr("os.path.isfile", lambda path: True)

    # Mock the validation method to track if it's called
    mock_validate = mock.Mock()
    monkeypatch.setattr(processor, "_validate_manifest_integrity", mock_validate)

    # Access compiled_manifest property to trigger loading
    _ = processor.compiled_manifest

    # Verify validation was called
    mock_validate.assert_called_once()


def test_validate_manifest_integrity_no_parent_map(caplog):
    """Test validation when parent_map is missing from manifest."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Manifest without parent_map
    processor._compiled_manifest = {
        "nodes": {"model.test.orders": {}},
        "sources": {"source.test.customers": {}},
    }

    caplog.clear()

    # Should handle missing parent_map gracefully
    processor._validate_manifest_integrity()

    # Should not log any warnings when parent_map is missing
    assert "Manifest integrity check failed" not in caplog.text


##################
# Manifest Integrity Return Value Tests (Dense Checks)
##################


@pytest.mark.parametrize(
    "manifest_data, expected_result",
    [
        # Valid manifest - comprehensive scenario
        (
            {
                "parent_map": {
                    "model.test.orders": ["source.test.customers", "model.test.products"],
                    "model.test.summary": ["model.test.orders"],
                    "model.test.products": [],
                },
                "nodes": {
                    "model.test.orders": {"name": "orders", "resource_type": "model"},
                    "model.test.summary": {"name": "summary", "resource_type": "model"},
                    "model.test.products": {"name": "products", "resource_type": "model"},
                },
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            {
                "is_valid": True,
                "missing_nodes": [],
                "missing_parents": [],
                "missing_children": [],
                "total_missing": 0,
                "parent_map_size": 3,
                "available_nodes": 4,
            },
        ),
        # Missing child only
        (
            {
                "parent_map": {"model.test.orders": ["model.test.missing_child", "source.test.customers"]},
                "nodes": {"model.test.orders": {"name": "orders", "resource_type": "model"}},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            {
                "is_valid": False,
                "missing_nodes": ["model.test.missing_child"],
                "missing_parents": [],
                "missing_children": ["model.test.missing_child"],
                "total_missing": 1,
                "parent_map_size": 1,
                "available_nodes": 2,
            },
        ),
        # Missing parent only
        (
            {
                "parent_map": {"model.test.missing_parent": ["source.test.customers"]},
                "nodes": {},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            {
                "is_valid": False,
                "missing_nodes": ["model.test.missing_parent"],
                "missing_parents": ["model.test.missing_parent"],
                "missing_children": [],
                "total_missing": 1,
                "parent_map_size": 1,
                "available_nodes": 1,
            },
        ),
        # Complex missing scenario - multiple parents and children
        (
            {
                "parent_map": {
                    "model.test.missing_parent1": ["model.test.missing_child1", "source.test.customers"],
                    "model.test.orders": ["model.test.missing_child2", "model.test.missing_child1"],
                    "model.test.missing_parent2": ["source.test.customers"],
                },
                "nodes": {"model.test.orders": {"name": "orders", "resource_type": "model"}},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            {
                "is_valid": False,
                "missing_nodes": [
                    "model.test.missing_parent1",
                    "model.test.missing_child1",
                    "model.test.missing_child2",
                    "model.test.missing_parent2",
                ],
                "missing_parents": ["model.test.missing_parent1", "model.test.missing_parent2"],
                "missing_children": ["model.test.missing_child1", "model.test.missing_child2"],
                "total_missing": 4,
                "parent_map_size": 3,
                "available_nodes": 2,
            },
        ),
        # Duplicate missing nodes (same node referenced multiple times)
        (
            {
                "parent_map": {
                    "model.test.orders": ["model.test.missing_duplicate"],
                    "model.test.summary": ["model.test.missing_duplicate", "model.test.orders"],
                },
                "nodes": {
                    "model.test.orders": {"name": "orders", "resource_type": "model"},
                    "model.test.summary": {"name": "summary", "resource_type": "model"},
                },
                "sources": {},
            },
            {
                "is_valid": False,
                "missing_nodes": ["model.test.missing_duplicate"],  # Should be deduplicated
                "missing_parents": [],
                "missing_children": ["model.test.missing_duplicate"],
                "total_missing": 1,
                "parent_map_size": 2,
                "available_nodes": 2,
            },
        ),
        # Empty parent_map
        (
            {
                "parent_map": {},
                "nodes": {"model.test.orders": {"name": "orders", "resource_type": "model"}},
                "sources": {"source.test.customers": {"name": "customers", "resource_type": "source"}},
            },
            {
                "is_valid": True,
                "missing_nodes": [],
                "missing_parents": [],
                "missing_children": [],
                "total_missing": 0,
                "parent_map_size": 0,
                "available_nodes": 2,
            },
        ),
        # Node with empty dependencies
        (
            {
                "parent_map": {
                    "model.test.orders": [],  # Empty dependencies
                    "model.test.summary": ["model.test.orders"],
                },
                "nodes": {
                    "model.test.orders": {"name": "orders", "resource_type": "model"},
                    "model.test.summary": {"name": "summary", "resource_type": "model"},
                },
                "sources": {},
            },
            {
                "is_valid": True,
                "missing_nodes": [],
                "missing_parents": [],
                "missing_children": [],
                "total_missing": 0,
                "parent_map_size": 2,
                "available_nodes": 2,
            },
        ),
    ],
    ids=[
        "valid_comprehensive",
        "missing_child_only",
        "missing_parent_only",
        "complex_multiple_missing",
        "duplicate_missing_nodes",
        "empty_parent_map",
        "empty_dependencies",
    ],
)
def test_manifest_integrity_return_values(manifest_data, expected_result):
    """Test manifest integrity validation return values with dense verification."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    processor._compiled_manifest = manifest_data

    result = processor._validate_manifest_integrity()

    # Verify result is ManifestIntegrityResult
    assert isinstance(result, ManifestIntegrityResult)

    # Dense verification of each field
    assert result.is_valid == expected_result["is_valid"], "is_valid mismatch"
    assert result.missing_nodes == expected_result["missing_nodes"], "missing_nodes mismatch"
    assert result.missing_parents == expected_result["missing_parents"], "missing_parents mismatch"
    assert result.missing_children == expected_result["missing_children"], "missing_children mismatch"
    assert result.total_missing == expected_result["total_missing"], "total_missing mismatch"
    assert result.parent_map_size == expected_result["parent_map_size"], "parent_map_size mismatch"
    assert result.available_nodes == expected_result["available_nodes"], "available_nodes mismatch"

    # Consistency checks
    assert result.total_missing == len(result.missing_nodes), (
        "total_missing should equal length of missing_nodes"
    )
    assert result.is_valid == (result.total_missing == 0), "is_valid should be True iff total_missing is 0"
    assert len(set(result.missing_parents) & set(result.missing_children)) == 0, (
        "A node shouldn't be both missing parent and missing child"
    )
    assert set(result.missing_parents + result.missing_children) <= set(result.missing_nodes), (
        "All missing parents/children should be in missing_nodes"
    )


def test_manifest_integrity_edge_cases():
    """Test edge cases with empty and malformed manifests."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Test empty manifest
    processor._compiled_manifest = {}
    result = processor._validate_manifest_integrity()
    expected_empty = ManifestIntegrityResult(
        is_valid=True,
        missing_nodes=[],
        missing_parents=[],
        missing_children=[],
        total_missing=0,
        parent_map_size=0,
        available_nodes=0,
    )
    assert result == expected_empty

    # Test None manifest
    processor._compiled_manifest = None
    result = processor._validate_manifest_integrity()
    assert result == expected_empty

    # Test manifest missing sections
    processor._compiled_manifest = {"other_section": {}}
    result = processor._validate_manifest_integrity()
    assert result == expected_empty


def test_manifest_integrity_deduplication():
    """Test that duplicate missing nodes are properly deduplicated while preserving order."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Manifest where same missing node appears multiple times
    processor._compiled_manifest = {
        "parent_map": {
            "model.test.missing1": ["model.test.missing_dup"],  # First occurrence
            "model.test.missing2": ["model.test.missing_dup"],  # Second occurrence
            "model.test.missing1": [  # noqa: F601
                "model.test.missing_dup"
            ],  # Third occurrence (same parent as first)
        },
        "nodes": {},
        "sources": {},
    }

    result = processor._validate_manifest_integrity()

    # Should have deduplicated missing nodes but preserved order of first occurrence
    assert result.missing_nodes == ["model.test.missing1", "model.test.missing_dup", "model.test.missing2"]
    assert result.missing_parents == ["model.test.missing1", "model.test.missing2"]
    assert result.missing_children == ["model.test.missing_dup"]
    assert result.total_missing == 3
    assert not result.is_valid


def test_manifest_integrity_large_scale():
    """Test manifest integrity with large numbers of nodes."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    # Create large manifest with many nodes
    num_valid_nodes = 100
    num_missing_nodes = 50

    valid_nodes = {f"model.test.valid_{i}": {} for i in range(num_valid_nodes)}
    valid_sources = {f"source.test.valid_{i}": {} for i in range(20)}

    parent_map = {}
    # Add some valid dependencies
    for i in range(num_valid_nodes // 2):
        parent_map[f"model.test.valid_{i}"] = (
            [f"model.test.valid_{i + 50}"] if i + 50 < num_valid_nodes else []
        )

    # Add missing dependencies
    for i in range(num_missing_nodes):
        parent_map[f"model.test.missing_{i}"] = [f"model.test.missing_child_{i}"]

    processor._compiled_manifest = {"parent_map": parent_map, "nodes": valid_nodes, "sources": valid_sources}

    result = processor._validate_manifest_integrity()

    # Verify large scale handling
    assert result.parent_map_size == num_valid_nodes // 2 + num_missing_nodes
    assert result.available_nodes == num_valid_nodes + 20  # nodes + sources
    assert result.total_missing == num_missing_nodes * 2  # parent + child for each missing
    assert not result.is_valid
    assert len(result.missing_nodes) == num_missing_nodes * 2
    assert len(result.missing_parents) == num_missing_nodes
    assert len(result.missing_children) == num_missing_nodes


def test_manifest_integrity_types_validation():
    """Test that return values have correct types."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )

    processor._compiled_manifest = {
        "parent_map": {"model.test.missing": ["model.test.missing_child"]},
        "nodes": {},
        "sources": {},
    }

    result = processor._validate_manifest_integrity()

    # Type validation
    assert isinstance(result, ManifestIntegrityResult)
    assert isinstance(result.is_valid, bool)
    assert isinstance(result.missing_nodes, list)
    assert isinstance(result.missing_parents, list)
    assert isinstance(result.missing_children, list)
    assert isinstance(result.total_missing, int)
    assert isinstance(result.parent_map_size, int)
    assert isinstance(result.available_nodes, int)

    # All list elements should be strings
    for node in result.missing_nodes + result.missing_parents + result.missing_children:
        assert isinstance(node, str)

    # All counts should be non-negative
    assert result.total_missing >= 0
    assert result.parent_map_size >= 0
    assert result.available_nodes >= 0


class TestGetAssertionSeverity:
    """Tests for severity extraction in _get_assertion method."""

    @pytest.fixture
    def processor(self):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )
        return processor

    def test_severity_extracted_and_normalized(self, processor):
        """Test that severity is extracted from config and normalized to lowercase."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.test_unique_model_id": {
                    "test_metadata": {
                        "name": "unique",
                        "kwargs": {"column_name": "id"},
                    },
                    "config": {"severity": "ERROR"},
                }
            },
            "sources": {},
        }

        assertion = processor._get_assertion("test.project.test_unique_model_id", dbt_status="pass")

        assert assertion is not None
        assert assertion.assertion == "unique"
        assert assertion.success is True
        assert assertion.column == "id"
        assert assertion.severity == "error"

    def test_severity_warn_normalized(self, processor):
        """Test that WARN severity is normalized to lowercase."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.test_not_null_model_id": {
                    "test_metadata": {
                        "name": "not_null",
                        "kwargs": {"column_name": "name"},
                    },
                    "config": {"severity": "WARN"},
                }
            },
            "sources": {},
        }

        # dbt reports a failing severity: warn test as "warn"
        assertion = processor._get_assertion("test.project.test_not_null_model_id", dbt_status="warn")

        assert assertion is not None
        assert assertion.assertion == "not_null"
        assert assertion.success is False
        assert assertion.column == "name"
        assert assertion.severity == "warn"

    @pytest.mark.parametrize("node", [{"config": {}}, {}], ids=["no-severity", "no-config"])
    def test_severity_defaults_to_error(self, processor, node):
        """Severity falls back to dbt's default, error, when it is not configured."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.test_unique_model_id": {
                    "test_metadata": {"name": "unique", "kwargs": {"column_name": "id"}},
                    **node,
                }
            },
            "sources": {},
        }

        assertion = processor._get_assertion("test.project.test_unique_model_id", dbt_status="pass")

        assert assertion is not None
        assert assertion.severity == "error"


class TestGetAssertionSingularTests:
    """Tests for singular test handling in _get_assertion (no test_metadata)."""

    @pytest.fixture
    def processor(self):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )
        return processor

    def test_singular_test_no_test_metadata(self, processor):
        """Singular tests have no test_metadata; assertion name should come from node name."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.assert_no_future_dates": {
                    "name": "assert_no_future_dates",
                    "config": {"severity": "ERROR"},
                    # No test_metadata key
                }
            },
            "sources": {},
        }

        assertion = processor._get_assertion("test.project.assert_no_future_dates", dbt_status="pass")

        assert assertion is not None
        # The classification of a singular test is "singular"; its name is in `name`.
        assert assertion.assertion == "singular"
        assert assertion.name == "assert_no_future_dates"
        assert assertion.success is True
        assert assertion.column is None
        assert assertion.severity == "error"

    def test_singular_test_no_refs_returns_empty(self, processor):
        """Singular tests with no ref() or source() calls have no parent datasets."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.assert_no_future_dates": {
                    "name": "assert_no_future_dates",
                    # No attached_node key
                }
            },
            "sources": {},
            "parent_map": {
                "test.project.assert_no_future_dates": [],
            },
        }

        datasets = processor._get_attached_datasets("test.project.assert_no_future_dates")

        assert datasets == []

    def test_singular_test_with_ref_returns_parent_datasets(self, processor):
        """Singular tests with ref() calls return the referenced model datasets."""
        processor._compiled_manifest = {
            "nodes": {
                "test.project.assert_no_future_dates": {
                    "name": "assert_no_future_dates",
                    # No attached_node — singular test
                },
                "model.project.my_model": {
                    "unique_id": "model.project.my_model",
                    "name": "my_model",
                    "alias": "my_model",
                    "database": "mydb",
                    "schema": "myschema",
                    "description": "",
                    "columns": {},
                    "fqn": ["project", "my_model"],
                },
            },
            "sources": {},
            "parent_map": {
                "test.project.assert_no_future_dates": ["model.project.my_model"],
            },
        }

        datasets = processor._get_attached_datasets("test.project.assert_no_future_dates")

        assert len(datasets) == 1
        assert datasets[0].name == "mydb.myschema.my_model"


class TestTestRunFacet:
    """Tests for TestRunFacet emission on test node finished events."""

    @pytest.fixture
    def processor(self):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test", "..."],
        )
        return processor

    def _make_node_finished_event(self, node_id, node_status, resource_type="test"):
        return {
            "info": {"name": "NodeFinished", "ts": "2024-01-01T00:00:01.000000Z"},
            "data": {
                "node_info": {
                    "unique_id": node_id,
                    "node_name": node_id.split(".")[-1],
                    "resource_type": resource_type,
                    "node_status": node_status,
                    "node_started_at": "2024-01-01T00:00:00.000000Z",
                    "node_finished_at": "2024-01-01T00:00:01.000000Z",
                },
                "run_result": {"message": "Failure", "adapter_response": {}},
            },
        }

    def _test_node(self, **overrides):
        """Helper to create a minimal singular dbt test node for the manifest.

        Singular tests have test_metadata=None (they are plain SQL files, not generic macros).
        """
        node = {
            "test_metadata": None,
            "config": {},
            "depends_on": {"nodes": []},
            "name": "test_node",
            "description": "",
            "columns": {},
            "database": "mydb",
            "schema": "myschema",
            "alias": "test_node",
            "unique_id": "test.project.test_node",
            "fqn": ["project", "test_node"],
        }
        node.update(overrides)
        return node

    def test_passing_test_with_error_severity(self, processor):
        """A passing singular test with error severity emits status=pass, severity=error."""
        node_id = "test.project.assert_positive_amounts"
        processor._compiled_manifest = {
            "nodes": {
                node_id: self._test_node(
                    test_metadata=None,
                    config={"severity": "error"},
                    unique_id=node_id,
                ),
            },
            "sources": {},
            "parent_map": {node_id: []},
        }
        processor.node_id_to_ol_run_id = {node_id: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        processor.dbt_run_metadata.to_openlineage.return_value = mock.MagicMock()

        event = self._make_node_finished_event(node_id, "pass")
        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        assert "test" in result["run"]["facets"]
        tr = result["run"]["facets"]["test"]["tests"][0]
        assert tr["status"] == "pass"
        assert tr["severity"] == "error"

    def test_warn_test_emits_fail_severity_warn(self, processor):
        """A warn singular test (failed but non-blocking) emits status=fail, severity=warn."""
        node_id = "test.project.warn_high_value_orders"
        processor._compiled_manifest = {
            "nodes": {
                node_id: self._test_node(
                    test_metadata=None,
                    config={"severity": "WARN"},
                    unique_id=node_id,
                ),
            },
            "sources": {},
            "parent_map": {node_id: []},
        }
        processor.node_id_to_ol_run_id = {node_id: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        processor.dbt_run_metadata.to_openlineage.return_value = mock.MagicMock()

        event = self._make_node_finished_event(node_id, "warn")
        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        assert result["eventType"] == "COMPLETE"
        assert "test" in result["run"]["facets"]
        tr = result["run"]["facets"]["test"]["tests"][0]
        assert tr["status"] == "fail"
        assert tr["severity"] == "warn"

    def test_failing_test_with_error_severity(self, processor):
        """A failing singular test with error severity emits status=fail, severity=error."""
        node_id = "test.project.error_orphaned_orders"
        processor._compiled_manifest = {
            "nodes": {
                node_id: self._test_node(
                    test_metadata=None,
                    config={"severity": "error"},
                    unique_id=node_id,
                ),
            },
            "sources": {},
            "parent_map": {node_id: []},
        }
        processor.node_id_to_ol_run_id = {node_id: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        processor.dbt_run_metadata.to_openlineage.return_value = mock.MagicMock()

        event = self._make_node_finished_event(node_id, "fail")
        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        assert result["eventType"] == "FAIL"
        assert "test" in result["run"]["facets"]
        tr = result["run"]["facets"]["test"]["tests"][0]
        assert tr["status"] == "fail"
        assert tr["severity"] == "error"

    def test_no_severity_config_defaults_to_error(self, processor):
        """When severity is not in config, singular tests default to 'error'."""
        node_id = "test.project.assert_no_future_dates"
        processor._compiled_manifest = {
            "nodes": {
                node_id: self._test_node(
                    test_metadata=None,
                    config={},
                    unique_id=node_id,
                ),
            },
            "sources": {},
            "parent_map": {node_id: []},
        }
        processor.node_id_to_ol_run_id = {node_id: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        processor.dbt_run_metadata.to_openlineage.return_value = mock.MagicMock()

        event = self._make_node_finished_event(node_id, "pass")
        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        assert "test" in result["run"]["facets"]
        tr = result["run"]["facets"]["test"]["tests"][0]
        assert tr["status"] == "pass"
        assert tr["severity"] == "error"

    def test_non_test_resource_type_has_no_test_result(self, processor):
        """Non-test resource types (models, seeds) should not emit TestRunFacet."""
        node_id = "model.project.my_model"
        processor._compiled_manifest = {
            "nodes": {
                node_id: {
                    "config": {},
                    "depends_on": {"nodes": []},
                    "database": "mydb",
                    "schema": "myschema",
                    "alias": "my_model",
                    "unique_id": node_id,
                    "name": "my_model",
                    "description": "",
                    "columns": {},
                    "fqn": ["project", "my_model"],
                },
            },
            "sources": {},
            "parent_map": {node_id: []},
        }
        processor.node_id_to_ol_run_id = {node_id: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        processor.dbt_run_metadata.to_openlineage.return_value = mock.MagicMock()

        event = self._make_node_finished_event(node_id, "success", resource_type="model")
        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        assert "test" not in result["run"]["facets"]


class TestFullRefreshFromCommandLine:
    """Covers detecting the run-wide --full-refresh flag on the dbt command line,
    the log-driven path's substitute for run_results.json args."""

    def test_full_refresh(self):
        assert (
            DbtStructuredLogsProcessor._full_refresh_from_command_line(["dbt", "run", "--full-refresh"])
            is True
        )

    def test_full_refresh_short_flag(self):
        assert DbtStructuredLogsProcessor._full_refresh_from_command_line(["dbt", "run", "-f"]) is True

    def test_no_full_refresh(self):
        assert (
            DbtStructuredLogsProcessor._full_refresh_from_command_line(["dbt", "run", "--no-full-refresh"])
            is False
        )

    def test_last_flag_wins_no_then_full(self):
        # dbt resolves the flag last-occurrence-wins
        assert (
            DbtStructuredLogsProcessor._full_refresh_from_command_line(
                ["dbt", "run", "--no-full-refresh", "--full-refresh"]
            )
            is True
        )

    def test_last_flag_wins_full_then_no(self):
        assert (
            DbtStructuredLogsProcessor._full_refresh_from_command_line(
                ["dbt", "run", "--full-refresh", "--no-full-refresh"]
            )
            is False
        )

    def test_absent(self):
        assert DbtStructuredLogsProcessor._full_refresh_from_command_line(["dbt", "run"]) is None

    def test_flag_flows_to_run_facet(self):
        # end-to-end: the CLI flag is wired through to the emitted DbtRunRunFacet
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "run", "--full-refresh"],
        )
        processor._dbt_invocation_id = "test-invocation-id"
        processor.project_name = "jaffle_shop"
        processor.project_version = "1.0.0"
        processor.profile_name = "jaffle_shop"

        facet = processor.dbt_run_run_facet()["dbt_run"]
        assert facet.full_refresh is True


def _command_completed_event(path):
    """Return the CommandCompleted dbt log event from a fixture list."""
    events = yaml.safe_load(open(path))
    return next(event for event in events if event["info"]["name"] == "CommandCompleted")


def test_command_completed_no_longer_carries_exposures():
    """Exposures used to be attached to the run wrapper COMPLETE event; they now live on
    the model's output dataset instead (see test_node_finished_attaches_exposures_on_success_only
    below), so CommandCompleted events must never carry a dbt_exposures run facet."""
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=CURRENT_DIR,
        target="postgres",
        dbt_command_line=["dbt", "run"],
    )
    processor.dataset_namespace = "postgres://the-namespace"
    processor.dbt_run_metadata = ParentRunMetadata(
        run_id=DUMMY_UUID_4,
        job_name="dbt-run-my-project",
        job_namespace="dbt-test-namespace",
    )
    processor._compiled_manifest = {
        "nodes": {
            "model.p.orders": {"database": "db", "schema": "public", "name": "orders"},
        },
        "exposures": {
            "exposure.p.dash": {
                "unique_id": "exposure.p.dash",
                "name": "dash",
                "type": "dashboard",
                "depends_on": {"nodes": ["model.p.orders"]},
            },
        },
    }

    success_event = processor._parse_command_completed_event(
        _command_completed_event(CURRENT_DIR + "/postgres/events/logs/successful_CommandCompleted.yaml")
    )
    assert "dbt_exposures" not in success_event.run.facets

    failed_event = processor._parse_command_completed_event(
        _command_completed_event(CURRENT_DIR + "/postgres/events/logs/failed_CommandCompleted.yaml")
    )
    assert "dbt_exposures" not in failed_event.run.facets


@pytest.mark.parametrize(
    ("event_name", "node_status"),
    [("NodeStart", "started"), ("NodeFinished", "no-op"), ("NodeFinished", "skipped")],
)
def test_exposure_lifecycle_logs_do_not_emit_job_events(event_name, node_status):
    processor = node_finished_processor()
    event = node_finished_event(
        unique_id="exposure.jaffle_shop.dash", resource_type="exposure", node_status=node_status
    )
    event["info"]["name"] = event_name

    assert processor._parse_structured_log_event(json.dumps(event)) is None


def test_node_finished_attaches_exposures_on_success_only():
    """The dbt_exposures dataset facet is attached to a model's output dataset when the
    model builds successfully (COMPLETE), and omitted when it fails (FAIL)."""
    processor = node_finished_processor()
    processor._compiled_manifest["exposures"] = {
        "exposure.jaffle_shop.dash": {
            "unique_id": "exposure.jaffle_shop.dash",
            "name": "dash",
            "type": "dashboard",
            "depends_on": {"nodes": ["model.jaffle_shop.orders"]},
        },
    }

    exposure_event = node_finished_event(
        unique_id="exposure.jaffle_shop.dash", resource_type="exposure", node_status="no-op"
    )
    assert processor._parse_structured_log_event(json.dumps(exposure_event)) is None

    success_event = processor._parse_structured_log_event(
        json.dumps(
            node_finished_event(
                unique_id="model.jaffle_shop.orders", resource_type="model", node_status="success"
            )
        )
    )
    success_output_facets = ol_event_to_dict(success_event)["outputs"][0]["facets"]
    assert "dbt_exposures" in success_output_facets
    facet = success_event.outputs[0].facets["dbt_exposures"]
    assert [exposure.unique_id for exposure in facet.exposures] == ["exposure.jaffle_shop.dash"]

    fail_event = processor.parse_node_finished_event(
        node_finished_event(unique_id="model.jaffle_shop.orders", resource_type="model", node_status="fail")
    )
    fail_output_facets = ol_event_to_dict(fail_event)["outputs"][0]["facets"]
    assert "dbt_exposures" not in fail_output_facets


def test_node_finished_no_exposures_has_no_exposures_facet():
    processor = node_finished_processor()

    event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="model.jaffle_shop.orders", resource_type="model", node_status="success"
        )
    )
    output_facets = ol_event_to_dict(event)["outputs"][0]["facets"]
    assert "dbt_exposures" not in output_facets


def test_node_finished_attaches_source_backed_exposure_to_input_on_success_only():
    """A source-backed exposure (depends_on a source() the model reads) lands on the model's
    INPUT dataset when the model builds successfully, and is omitted on failure. A
    model-backed exposure still lands on the output."""
    processor = node_finished_processor()
    processor._compiled_manifest["sources"] = {
        "source.jaffle_shop.raw.events": {
            "database": "RAW",
            "schema": "INGEST",
            "alias": "events",
            "name": "events",
            "unique_id": "source.jaffle_shop.raw.events",
            "columns": {},
            "meta": {},
            "tags": [],
        },
    }
    processor._compiled_manifest["parent_map"]["model.jaffle_shop.orders"] = ["source.jaffle_shop.raw.events"]
    processor._compiled_manifest["exposures"] = {
        "exposure.jaffle_shop.model_dash": {
            "unique_id": "exposure.jaffle_shop.model_dash",
            "name": "model_dash",
            "type": "dashboard",
            "depends_on": {"nodes": ["model.jaffle_shop.orders"]},
        },
        "exposure.jaffle_shop.source_dash": {
            "unique_id": "exposure.jaffle_shop.source_dash",
            "name": "source_dash",
            "type": "dashboard",
            "depends_on": {"nodes": ["source.jaffle_shop.raw.events"]},
        },
    }

    success_event = processor.parse_node_finished_event(
        node_finished_event(
            unique_id="model.jaffle_shop.orders", resource_type="model", node_status="success"
        )
    )

    # Source-backed exposure lands on the input dataset.
    assert len(success_event.inputs) == 1
    input_facets = success_event.inputs[0].facets
    assert "dbt_exposures" in input_facets
    assert [e.unique_id for e in input_facets["dbt_exposures"].exposures] == [
        "exposure.jaffle_shop.source_dash"
    ]

    # Model-backed exposure still lands on the output dataset.
    output_facets = success_event.outputs[0].facets
    assert [e.unique_id for e in output_facets["dbt_exposures"].exposures] == [
        "exposure.jaffle_shop.model_dash"
    ]

    # On a failed build, nothing is attached to the input.
    processor.node_id_to_inputs = {}
    fail_event = processor.parse_node_finished_event(
        node_finished_event(unique_id="model.jaffle_shop.orders", resource_type="model", node_status="fail")
    )
    assert "dbt_exposures" not in fail_event.inputs[0].facets


def test_unit_test_job_type():
    assert get_job_type(
        {"info": {"name": "NodeStart"}, "data": {"node_info": {"unique_id": "unit_test.p.m.t"}}}
    ) == ("UNIT_TEST")


@pytest.mark.parametrize(
    "tested_node_fields",
    [
        # dbt Core v1 manifests list the tested model only as the unit test's dependency
        {"depends_on": {"macros": [], "nodes": ["model.jaffle_shop.orders"]}},
        # dbt Core v2 manifests name it
        {"tested_node_unique_id": "model.jaffle_shop.orders"},
    ],
    ids=["dbt_core_v1_manifest", "dbt_core_v2_manifest"],
)
def test_unit_test_events_have_no_datasets_or_extraction_errors(tested_node_fields):
    processor = node_finished_processor()
    unit_test_id = "unit_test.jaffle_shop.orders.ut_orders"
    processor._compiled_manifest["unit_tests"] = {
        unit_test_id: {
            "unique_id": unit_test_id,
            "model": "orders",
            "tags": ["unit"],
            "meta": {},
            **tested_node_fields,
        }
    }
    processor._compiled_manifest["parent_map"][unit_test_id] = ["model.jaffle_shop.orders"]

    event = processor.parse_node_finished_event(
        node_finished_event(unique_id=unit_test_id, resource_type="unit_test", node_status="pass")
    )

    assert event.eventType.value == "COMPLETE"
    assert event.job.facets["jobType"].jobType == "UNIT_TEST"
    assert event.inputs == [] and event.outputs == []
    assert "extractionError" not in event.run.facets
    assert event.job.facets["dbt_node"].unique_id == unit_test_id
    assert event.job.facets["dbt_node"].tested_node_unique_id == "model.jaffle_shop.orders"


def test_random_log_directory_is_removed(monkeypatch, tmp_path):
    (tmp_path / "dbt_project.yml").write_text((Path(CURRENT_DIR) / "dbt_project.yml").read_text())
    processor = DbtStructuredLogsProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=str(tmp_path),
        target="postgres",
        dbt_command_line=["dbt", "run", "--project-dir", str(tmp_path)],
    )
    assert processor.is_random_logfile
    process_mock = mock.Mock(returncode=0)
    process_mock.poll.return_value = 0
    monkeypatch.setattr(
        "openlineage.common.provider.dbt.structured_logs.subprocess.Popen",
        mock.Mock(return_value=process_mock),
    )
    processor.received_dbt_command_completed = True

    list(processor._run_dbt_command())

    assert processor.dbt_log_dirname.startswith(str(tmp_path))
    assert not Path(processor.dbt_log_dirname).exists()


SOURCE_FRESHNESS_DIR = Path(CURRENT_DIR).parent / "source_freshness"


def _replay_source_freshness_logs(manifest_path: Path) -> list[dict]:
    with mock.patch.object(DbtStructuredLogsProcessor, "_run_dbt_command") as run_dbt_command:
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="duckdb",
            dbt_command_line=["dbt", "source", "freshness"],
        )

        def logs():
            processor.received_dbt_command_completed = True
            return (SOURCE_FRESHNESS_DIR / "logs" / "source_freshness_logs.jsonl").read_text().splitlines()

        run_dbt_command.side_effect = logs
        processor.manifest_path = str(manifest_path)
        return [ol_event_to_dict(event) for event in processor.parse()]


def test_source_freshness_events_from_structured_logs():
    events = _replay_source_freshness_logs(SOURCE_FRESHNESS_DIR / "target" / "manifest.json")

    source_events = [event for event in events if event["job"]["facets"]["jobType"]["jobType"] == "FRESHNESS"]
    by_source = {}
    for event in source_events:
        by_source.setdefault(event["job"]["name"].rsplit(".", 1)[-1], []).append(event)
    assert sorted(by_source) == ["orders_broken", "orders_error", "orders_fresh", "orders_warn"]
    for start, end in by_source.values():
        assert start["eventType"] == "START"
        assert start["run"]["runId"] == end["run"]["runId"]
        for event in (start, end):
            assert event["job"]["facets"]["jobType"]["jobType"] == "FRESHNESS"
            assert event["job"]["facets"]["dbt_node"]["alias"] == "raw_orders"
            assert [dataset["name"] for dataset in event["inputs"]] == ["db.main.raw_orders"]
            assert event["outputs"] == []
    ends = {name: end for name, (_, end) in by_source.items()}
    assert {name: end["eventType"] for name, end in ends.items()} == {
        "orders_broken": "FAIL",
        "orders_error": "FAIL",
        "orders_fresh": "COMPLETE",
        "orders_warn": "COMPLETE",
    }
    tests = {name: end["run"]["facets"]["test"]["tests"][0] for name, end in ends.items()}
    assert {name: (test["status"], test["severity"], test["actual"]) for name, test in tests.items()} == {
        "orders_broken": ("error", None, None),
        "orders_error": ("fail", "error", None),
        "orders_fresh": ("pass", None, None),
        "orders_warn": ("fail", "warn", None),
    }
    assert tests["orders_warn"]["params"]["loaded_at_field"] == "current_timestamp - interval 2 hour"
    assert tests["orders_broken"]["params"]["loaded_at_field"] == "no_such_column"
    assert ends["orders_error"]["run"]["facets"]["errorMessage"]["message"] == (
        "ERROR STALE freshness of raw.orders_error"
    )
    assert "Binder Error" in ends["orders_broken"]["run"]["facets"]["errorMessage"]["message"]
    sql_parents = {
        event["run"]["facets"]["parent"]["job"]["name"]
        for event in events
        if event["job"]["facets"]["jobType"]["jobType"] == "SQL"
    }
    assert sql_parents == {event["job"]["name"] for event in source_events}


class TestGetAssertionFields:
    """Live mode fills the same assertion fields as the artifact processor."""

    @pytest.fixture
    def processor(self):
        return DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )

    def test_description_content_and_params(self, processor):
        processor._compiled_manifest = {
            "nodes": {
                "test.project.accepted_values_orders_status": {
                    "name": "accepted_values_orders_status",
                    "description": "Only known order statuses.",
                    "compiled_code": "select status from orders where status not in ('placed')",
                    "test_metadata": {
                        "name": "accepted_values",
                        "kwargs": {"column_name": "status", "values": ["placed"], "model": "ref('orders')"},
                    },
                    "config": {"severity": "ERROR"},
                }
            },
            "sources": {},
        }

        assertion = processor._get_assertion("test.project.accepted_values_orders_status", dbt_status="pass")

        assert assertion.description == "Only known order statuses."
        assert assertion.content == "select status from orders where status not in ('placed')"
        assert assertion.contentType == "sql"
        assert assertion.params == {"column_name": "status", "values": ["placed"]}


class TestCompiledTestSql:
    """The manifest loaded at the run start holds Jinja for tests; live mode reads the compiled file."""

    GENERIC_ID = "test.project.not_null_orders_id.abc123"
    SINGULAR_ID = "test.project.assert_positive_amounts"

    @pytest.fixture
    def processor(self, tmp_path):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )
        processor.manifest_path = str(tmp_path / "target" / "manifest.json")
        processor._compiled_manifest = {
            "nodes": {
                # As in the manifest dbt writes at the start of the run: no compiled_code yet.
                self.GENERIC_ID: {
                    "name": "not_null_orders_id",
                    "package_name": "project",
                    "original_file_path": "models/schema.yml",
                    # dbt hashes long test names, so the file name comes from `path`, not the node name.
                    "path": "not_null_orders_id_abc123.sql",
                    "compiled_code": None,
                    "raw_code": "{{ test_not_null(**_dbt_generic_test_kwargs) }}",
                    "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                    "config": {"severity": "ERROR"},
                },
                self.SINGULAR_ID: {
                    "name": "assert_positive_amounts",
                    "package_name": "project",
                    "original_file_path": "tests/assert_positive_amounts.sql",
                    "path": "assert_positive_amounts.sql",
                    "compiled_code": None,
                    "raw_code": "select * from {{ ref('orders') }} where amount <= 0",
                    "test_metadata": None,
                    "config": {},
                    "depends_on": {"nodes": []},
                    "database": "mydb",
                    "schema": "myschema",
                    "alias": "assert_positive_amounts",
                    "columns": {},
                    "unique_id": "test.project.assert_positive_amounts",
                    "fqn": ["project", "assert_positive_amounts"],
                },
            },
            "sources": {},
            "parent_map": {self.SINGULAR_ID: []},
        }
        # as if dbt logged WritingInjectedSQLForNode for both tests in this run
        processor._compiled_this_run.update({self.GENERIC_ID, self.SINGULAR_ID})
        return processor

    @staticmethod
    def _write_compiled(tmp_path, relative_path, sql):
        compiled = tmp_path / "target" / "compiled" / "project" / relative_path
        compiled.parent.mkdir(parents=True, exist_ok=True)
        compiled.write_text(sql, encoding="utf-8")
        return compiled

    def test_generic_test_is_read_from_directory_named_after_its_file(self, processor, tmp_path):
        self._write_compiled(
            tmp_path,
            "models/schema.yml/not_null_orders_id_abc123.sql",
            "select id from orders where id is null",
        )

        assert processor._compiled_test_sql(self.GENERIC_ID) == "select id from orders where id is null"
        assertion = processor._get_assertion(
            self.GENERIC_ID, dbt_status="pass", compiled_sql=processor._compiled_test_sql(self.GENERIC_ID)
        )
        assert assertion.content == "select id from orders where id is null"

    def test_singular_test_is_read_from_its_own_path(self, processor, tmp_path):
        self._write_compiled(
            tmp_path, "tests/assert_positive_amounts.sql", "select * from orders where amount <= 0"
        )

        assert processor._compiled_test_sql(self.SINGULAR_ID) == "select * from orders where amount <= 0"

    def test_node_finished_uses_compiled_sql(self, processor, tmp_path):
        self._write_compiled(
            tmp_path, "tests/assert_positive_amounts.sql", "select * from orders where amount <= 0"
        )
        processor.node_id_to_ol_run_id = {self.SINGULAR_ID: DUMMY_UUID_4}
        processor.dbt_run_metadata = mock.MagicMock()
        event = {
            "info": {"name": "NodeFinished", "ts": "2024-01-01T00:00:01.000000Z"},
            "data": {
                "node_info": {
                    "unique_id": self.SINGULAR_ID,
                    "node_name": "assert_positive_amounts",
                    "resource_type": "test",
                    "node_status": "pass",
                    "node_started_at": "2024-01-01T00:00:00.000000Z",
                    "node_finished_at": "2024-01-01T00:00:01.000000Z",
                },
                "run_result": {"message": "", "adapter_response": {}, "num_failures": 0},
            },
        }

        result = ol_event_to_dict(processor.parse_node_finished_event(event))

        (execution,) = result["run"]["facets"]["test"]["tests"]
        assert execution["content"] == "select * from orders where amount <= 0"
        assert (execution["name"], execution["type"]) == ("assert_positive_amounts", "singular")

    def test_file_not_written_in_this_run_is_ignored(self, processor, tmp_path):
        # dbt writes no file for a test it skips, so one left by an earlier run must not be reported.
        self._write_compiled(tmp_path, "tests/assert_positive_amounts.sql", "select * from old_orders")
        processor._compiled_this_run.clear()

        assert processor._compiled_test_sql(self.SINGULAR_ID) is None

    def test_writing_event_marks_the_file_as_written_in_this_run(self, processor, tmp_path):
        self._write_compiled(tmp_path, "tests/assert_positive_amounts.sql", "select * from orders")
        processor._compiled_this_run.clear()
        event = {
            "info": {"name": "WritingInjectedSQLForNode", "ts": "2024-01-01T00:00:00.000000Z"},
            "data": {"node_info": {"unique_id": self.SINGULAR_ID, "resource_type": "test"}},
        }

        assert processor._parse_structured_log_event(json.dumps(event)) is None
        assert processor._compiled_test_sql(self.SINGULAR_ID) == "select * from orders"

    def test_missing_file_or_node_gives_none(self, processor):
        assert processor._compiled_test_sql(self.SINGULAR_ID) is None
        assert processor._compiled_test_sql("test.project.not_in_manifest") is None

    def test_no_singular_test_facet_without_manifest_entry(self, processor):
        # e.g. the manifest was rejected: a generic test must not be reported as a singular one
        processor._compiled_manifest = {}

        assert processor._singular_test_facet(self.GENERIC_ID, dbt_status="pass", num_failures=0) is None

    def test_singular_test_facet_without_sql_has_no_content_type(self, processor):
        processor._compiled_manifest["nodes"][self.SINGULAR_ID]["raw_code"] = None

        facet = processor._singular_test_facet(self.SINGULAR_ID, dbt_status="pass", num_failures=0)

        assert facet is not None
        assert facet.tests[0].content is None
        assert facet.tests[0].contentType is None


def test_source_freshness_without_manifest_names_a_stale_source_by_its_unique_id(tmp_path):
    events = _replay_source_freshness_logs(tmp_path / "manifest.json")

    [end] = [
        event
        for event in events
        if event["job"]["name"] == "source.otel_jaffle.raw.orders_error" and event["eventType"] != "START"
    ]
    assert end["run"]["facets"]["errorMessage"]["message"] == (
        "ERROR STALE freshness of source.otel_jaffle.raw.orders_error"
    )


class TestLiveTestDescription:
    """Live mode describes a data test like the artifact processor: classification, name, severity, column."""

    SINGULAR_ID = "test.project.assert_positive_amounts"

    @pytest.fixture
    def processor(self):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=CURRENT_DIR,
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )
        processor._compiled_manifest = {"nodes": {}, "sources": {}}
        return processor

    def _add(self, processor, node_id, **node):
        processor._compiled_manifest["nodes"][node_id] = {"package_name": "project", **node}

    @pytest.mark.parametrize(
        "test_metadata, macros, expected",
        [
            pytest.param(
                {"name": "not_null", "namespace": None}, ["macro.dbt.test_not_null"], "not_null", id="core"
            ),
            pytest.param(
                {"name": "accepted_range", "namespace": None},
                ["macro.dbt_utils.test_accepted_range"],
                "dbt_utils.accepted_range",
                id="package-test-without-prefix",
            ),
        ],
    )
    def test_generic_test_classification(self, processor, test_metadata, macros, expected):
        node = {
            "name": "t",
            "test_metadata": {**test_metadata, "kwargs": {"column_name": "id"}},
            "config": {},
        }
        if macros is not None:
            node["depends_on"] = {"macros": macros}
        self._add(processor, "test.project.t", **node)

        assertion = processor._get_assertion("test.project.t", dbt_status="pass")

        assert (assertion.assertion, assertion.name) == (expected, "t")

    @pytest.mark.parametrize(
        "test_metadata, column_name, expected",
        [
            pytest.param({"name": "not_null", "kwargs": {"column_name": "id"}}, None, "id", id="from-kwargs"),
            pytest.param({"name": "not_null", "kwargs": {}}, "id", "id", id="falls-back-to-node-column"),
            pytest.param(None, None, None, id="singular"),
        ],
    )
    def test_column(self, processor, test_metadata, column_name, expected):
        self._add(processor, "test.project.t", name="t", test_metadata=test_metadata, column_name=column_name)

        assert processor._get_assertion("test.project.t", dbt_status="pass").column == expected

    @pytest.mark.parametrize(
        "config, expected",
        [
            pytest.param({"severity": "WARN"}, "warn", id="warn"),
            pytest.param(None, "error", id="null-config"),
        ],
    )
    def test_singular_test_facet_and_assertion_agree(self, processor, config, expected):
        self._add(
            processor, self.SINGULAR_ID, name="assert_positive_amounts", test_metadata=None, config=config
        )

        # dbt reports a failing test as "warn" when its severity is warn, "fail" otherwise
        dbt_status = "warn" if expected == "warn" else "fail"
        (execution,) = processor._singular_test_facet(
            self.SINGULAR_ID, dbt_status=dbt_status, num_failures=4
        ).tests
        assertion = processor._get_assertion(self.SINGULAR_ID, dbt_status=dbt_status, num_failures=4)

        assert (execution.type, execution.name, execution.severity) == (
            "singular",
            "assert_positive_amounts",
            expected,
        )
        assert (assertion.assertion, assertion.name, assertion.severity) == (
            execution.type,
            execution.name,
            execution.severity,
        )
        assert (assertion.expected, assertion.actual) == (execution.expected, execution.actual) == ("0", "4")

    def test_singular_test_facet_name_falls_back_to_unique_id(self, processor):
        self._add(processor, self.SINGULAR_ID, test_metadata=None, config={})

        (execution,) = processor._singular_test_facet(
            self.SINGULAR_ID, dbt_status="pass", num_failures=0
        ).tests
        assertion = processor._get_assertion(self.SINGULAR_ID, dbt_status="pass")

        assert execution.name == assertion.name == self.SINGULAR_ID

    def test_generic_test_has_no_singular_test_facet(self, processor):
        self._add(processor, "test.project.t", name="t", test_metadata={"name": "not_null"}, config={})

        assert processor._singular_test_facet("test.project.t", dbt_status="pass", num_failures=0) is None
