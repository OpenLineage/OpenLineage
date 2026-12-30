# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import json
import os
import shutil
import textwrap
from enum import Enum
from pathlib import Path
from unittest import mock

import attr
import pytest
from openlineage.client import set_producer
from openlineage.client.event_v2 import RunState
from openlineage.client.facet_v2 import column_lineage_dataset
from openlineage.common.provider.dbt.local import (
    DbtLocalArtifactProcessor,
    LazyJinjaLoadDict,
)
from openlineage.common.provider.dbt.processor import ParentRunMetadata
from openlineage.common.provider.dbt.utils import (
    get_parent_run_metadata,
    get_parent_run_metadata_from_context,
)
from openlineage.common.test import match

CURRENT_DIR = str(Path(__file__).absolute().parent)


@pytest.mark.parametrize("fixture", ["alias", "test"])
def test_artifact_source_identifier(fixture, monkeypatch):
    """Artifact inputs use the same physical source as column lineage and quality assertions."""
    project_dir = f"{CURRENT_DIR}/{fixture}"
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        job_namespace="dbt",
        project_dir=project_dir,
        dbt_command_line=["dbt", "run", "--profiles-dir", project_dir],
    )
    metadata = processor.get_dbt_metadata()
    manifest = metadata[0]
    for source in manifest["sources"].values():
        source["identifier"] = "api_" + source["name"]
        source["relation_name"] = ".".join(f"`{source[key]}`" for key in ("database", "schema", "identifier"))
    for node in manifest["nodes"].values():
        for key in ("compiled_sql", "compiled_code"):
            if node.get(key):
                node[key] = (
                    node[key].replace("source_table", "api_source_table").replace("select *", "select id")
                )
    monkeypatch.setattr(processor, "get_dbt_metadata", lambda: metadata)

    events = processor.parse().completes

    source_inputs = {
        dataset.name for event in events for dataset in event.inputs if dataset.name.endswith("source_table")
    }
    assert source_inputs
    assert all(name.endswith(".api_source_table") for name in source_inputs)
    if fixture == "alias":
        lineage = events[0].outputs[0].facets["columnLineage"]
        assert {
            field.name for column in lineage.fields.values() for field in column.inputFields
        } == source_inputs
    else:
        assert any(
            "dataQualityAssertions" in dataset.inputFacets
            for event in events
            for dataset in event.inputs
            if dataset.name in source_inputs
        )


@pytest.fixture(scope="session", autouse=True)
def setup_producer():
    set_producer("https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt")


@pytest.fixture()
def parent_run_metadata():
    return ParentRunMetadata(
        run_id="f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11",
        job_name="dbt-job-name",
        job_namespace="dbt",
        root_parent_run_id="f99310b4-3c3c-4d4d-2b2b-c1b95c24ff11",
        root_parent_job_name="root-parent-job-name",
        root_parent_job_namespace="root-parent-job-namespace",
    )


def test_get_parent_run_metadata_from_context_valid(monkeypatch):
    monkeypatch.setenv(
        "OPENLINEAGE_CONTEXT",
        json.dumps(
            {
                "parent": {
                    "run": {
                        "runId": "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11",
                        "facets": {"processing_engine": {"version": "2.10.0"}},
                    },
                    "job": {
                        "namespace": "airflow",
                        "name": "my_dag.my_task",
                        "facets": {"jobType": {"processingType": "BATCH", "integration": "AIRFLOW"}},
                    },
                    "root": {
                        "run": {
                            "runId": "a0000000-3c3c-1a1a-2b2b-c1b95c24ff11",
                            "facets": {"processing_engine": {"version": "2.10.0"}},
                        },
                        "job": {
                            "namespace": "airflow",
                            "name": "my_dag",
                            "facets": {"jobType": {"processingType": "BATCH", "integration": "AIRFLOW"}},
                        },
                    },
                }
            }
        ),
    )

    metadata = get_parent_run_metadata_from_context()

    assert metadata == ParentRunMetadata(
        run_id="f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11",
        job_name="my_dag.my_task",
        job_namespace="airflow",
        run_facets={"processing_engine": {"version": "2.10.0"}},
        job_facets={"jobType": {"processingType": "BATCH", "integration": "AIRFLOW"}},
        root_parent_run_id="a0000000-3c3c-1a1a-2b2b-c1b95c24ff11",
        root_parent_job_name="my_dag",
        root_parent_job_namespace="airflow",
        root_run_facets={"processing_engine": {"version": "2.10.0"}},
        root_job_facets={"jobType": {"processingType": "BATCH", "integration": "AIRFLOW"}},
    )


def test_get_parent_run_metadata_from_context_not_set(monkeypatch):
    monkeypatch.delenv("OPENLINEAGE_CONTEXT", raising=False)
    assert get_parent_run_metadata_from_context() is None


def test_get_parent_run_metadata_from_context_malformed_json(monkeypatch, caplog):
    monkeypatch.setenv("OPENLINEAGE_CONTEXT", "not valid json")
    assert get_parent_run_metadata_from_context() is None
    assert "failed to parse it as JSON" in caplog.text


def test_get_parent_run_metadata_from_context_missing_parent_run_key(monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_CONTEXT", json.dumps({"somethingElse": {}}))
    assert get_parent_run_metadata_from_context() is None


@pytest.mark.parametrize(
    "parent",
    [
        {"run": {"runId": "abc"}},  # job missing entirely
        {"job": {"namespace": "ns", "name": "job"}},  # run missing entirely
        {"run": {"runId": "abc"}, "job": {"name": "job"}},  # job.namespace missing
        {"run": {}, "job": {"namespace": "ns", "name": "job"}},  # run.runId missing
    ],
    ids=["missing_job", "missing_run", "missing_job_namespace", "missing_run_id"],
)
def test_get_parent_run_metadata_from_context_missing_required_fields(monkeypatch, caplog, parent):
    monkeypatch.setenv("OPENLINEAGE_CONTEXT", json.dumps({"parent": parent}))

    assert get_parent_run_metadata_from_context() is None
    assert "missing required run/job fields" in caplog.text


def test_get_parent_run_metadata_from_context_without_root_defaults_to_self(monkeypatch):
    monkeypatch.setenv(
        "OPENLINEAGE_CONTEXT",
        json.dumps(
            {
                "parent": {
                    "run": {"runId": "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"},
                    "job": {"namespace": "airflow", "name": "my_dag.my_task"},
                }
            }
        ),
    )

    metadata = get_parent_run_metadata_from_context()

    assert metadata.root_parent_run_id == metadata.run_id
    assert metadata.root_parent_job_name == metadata.job_name
    assert metadata.root_parent_job_namespace == metadata.job_namespace


def test_get_parent_run_metadata_from_context_unknown_top_level_keys_ignored(monkeypatch):
    monkeypatch.setenv(
        "OPENLINEAGE_CONTEXT",
        json.dumps(
            {
                "someFutureField": {"anything": "goes"},
                "parent": {
                    "run": {"runId": "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"},
                    "job": {"namespace": "airflow", "name": "my_dag.my_task"},
                },
            }
        ),
    )

    assert get_parent_run_metadata_from_context() is not None


def test_get_parent_run_metadata_context_takes_precedence_over_legacy(monkeypatch):
    monkeypatch.setenv(
        "OPENLINEAGE_CONTEXT",
        json.dumps(
            {
                "parent": {
                    "run": {"runId": "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"},
                    "job": {"namespace": "context-namespace", "name": "context-job"},
                }
            }
        ),
    )
    monkeypatch.setenv(
        "OPENLINEAGE_PARENT_ID", "legacy-namespace/legacy-job/f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"
    )

    metadata = get_parent_run_metadata()

    assert metadata.job_namespace == "context-namespace"
    assert metadata.job_name == "context-job"


def test_get_parent_run_metadata_falls_back_to_legacy_when_context_malformed(monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_CONTEXT", "not valid dict")
    monkeypatch.setenv(
        "OPENLINEAGE_PARENT_ID", "legacy-namespace/legacy-job/f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"
    )

    metadata = get_parent_run_metadata()

    assert metadata.job_namespace == "legacy-namespace"
    assert metadata.job_name == "legacy-job"


def serialize(inst, field, value):
    if isinstance(value, Enum):
        return value.value
    return value


@pytest.mark.parametrize(
    ("path", "job_name"),
    [
        (CURRENT_DIR + "/small", "dbt-job-name"),
        (CURRENT_DIR + "/large", None),
        (CURRENT_DIR + "/profiles", None),
        (CURRENT_DIR + "/catalog", None),
        (CURRENT_DIR + "/fail", None),
        (CURRENT_DIR + "/build", None),
        (CURRENT_DIR + "/compiled_code", None),
        (CURRENT_DIR + "/spark/thrift", None),
        (CURRENT_DIR + "/spark/odbc", "dbt-job-name"),
        (CURRENT_DIR + "/postgres", None),
        (CURRENT_DIR + "/snapshot", None),
        (CURRENT_DIR + "/duckdb", None),
    ],
)
def test_dbt_parse_and_compare_event(path, job_name, parent_run_metadata):
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="job-namespace",
        project_dir=path,
        dbt_command_line=["dbt-ol", "run", "--profiles-dir", path],
        openlineage_job_name=job_name,
    )
    processor.dbt_run_metadata = parent_run_metadata
    dbt_events = processor.parse()
    events = [
        attr.asdict(event, value_serializer=serialize)
        for event in dbt_events.starts + dbt_events.completes + dbt_events.fails
    ]
    with open(f"{path}/result.json") as f:
        assert match(json.load(f), events)


@pytest.mark.parametrize(
    "path",
    [
        CURRENT_DIR + "/test",
        CURRENT_DIR + "/no_test_metadata",
    ],
)
@mock.patch("openlineage.common.provider.dbt.processor.generate_new_uuid")
@mock.patch("datetime.datetime")
def test_dbt_parse_dbt_test_event(mock_datetime, mock_uuid, parent_run_metadata, path):
    mock_datetime.now.return_value.isoformat.return_value = "2021-08-25T11:00:25.277467+00:00"
    mock_uuid.side_effect = [
        "6edf42ed-d8d0-454a-b819-d09b9067ff99",
        "1a69c0a7-04bb-408b-980e-cbbfb1831ef7",
        "f99310b4-339a-4381-ad3e-c1b95c24ff11",
        "c11f2efd-4415-45fc-8081-10d2aaa594d2",
        "b901441a-7b4a-4a97-aa61-a200106b3ce3",
    ]

    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="dbt-test-namespace",
        project_dir=path,
        dbt_command_line=["dbt-ol", "run", "--profiles-dir", path],
    )
    processor.dbt_run_metadata = parent_run_metadata

    dbt_events = processor.parse()
    events = [
        attr.asdict(event, value_serializer=serialize)
        for event in dbt_events.starts + dbt_events.completes + dbt_events.fails
    ]
    with open(f"{path}/result.json") as f:
        assert match(json.load(f), events)


@mock.patch("openlineage.common.provider.dbt.processor.generate_new_uuid")
@mock.patch("datetime.datetime")
def test_dbt_parse_singular_test_event(mock_datetime, mock_uuid, parent_run_metadata):
    """Singular tests (plain SQL, no test_metadata) emit per-test run events with TestRunFacet."""
    mock_datetime.now.return_value.isoformat.return_value = "2024-01-15T10:00:00.000000+00:00"
    mock_uuid.side_effect = [
        "6edf42ed-d8d0-454a-b819-d09b9067ff99",
        "aaaa0000-0000-0000-0000-000000000000",
        "aaaa0001-0000-0000-0000-000000000000",
        "aaaa0002-0000-0000-0000-000000000000",
        "aaaa0003-0000-0000-0000-000000000000",
    ]

    path = CURRENT_DIR + "/singular_test"
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace="job-namespace",
        project_dir=path,
        dbt_command_line=["dbt-ol", "test", "--profiles-dir", path],
    )
    processor.dbt_run_metadata = parent_run_metadata

    dbt_events = processor.parse()
    events = [
        attr.asdict(event, value_serializer=serialize)
        for event in dbt_events.starts + dbt_events.completes + dbt_events.fails
    ]
    with open(f"{path}/result.json") as f:
        assert match(json.load(f), events)


@mock.patch("openlineage.common.provider.dbt.processor.generate_new_uuid")
@mock.patch.dict(
    os.environ,
    {
        "HOST": "foo_host",
        "PORT": "1111",
        "DB_NAME": "foo_db_name",
        "USER_NAME": "foo_user",
        "PASSWORD": "foo_password",
        "SCHEMA": "foo_schema",
    },
)
def test_dbt_parse_profile_with_env_vars(mock_uuid, parent_run_metadata):
    mock_uuid.side_effect = [
        "6edf42ed-d8d0-454a-b819-d09b9067ff99",
    ]

    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        project_dir=CURRENT_DIR + "/env_vars",
        target="prod",
        job_namespace="ol-namespace",
        dbt_command_line=["dbt-ol", "run", "--profiles-dir", CURRENT_DIR + "/env_vars"],
    )
    processor.dbt_run_metadata = parent_run_metadata

    dbt_events = processor.parse()
    events = [
        attr.asdict(event, value_serializer=serialize)
        for event in dbt_events.starts + dbt_events.completes + dbt_events.fails
    ]
    with open(CURRENT_DIR + "/env_vars/result.json") as f:
        assert match(json.load(f), events)


@pytest.fixture()
def jinja_env():
    env = DbtLocalArtifactProcessor.setup_jinja()
    env.globals.update({"test": "test_variable", "method": lambda: "test_method"})
    return env


def test_jinja_undefined_variable(jinja_env):
    text = "{{ variable }}"
    assert text == LazyJinjaLoadDict.render_values_jinja(jinja_env, text)


def test_jinja_undefined_method(jinja_env):
    text = "{{ undefined_method() }}"
    assert text == LazyJinjaLoadDict.render_values_jinja(jinja_env, text)


def test_jinja_defined_method(jinja_env):
    os.environ["PORT_REDSHIFT"] = "13"
    text = "{{ env_var('PORT_REDSHIFT') | as_number }}"
    assert LazyJinjaLoadDict.render_values_jinja(jinja_env, text) == "13"
    del os.environ["PORT_REDSHIFT"]


def test_jinja_defined_variable(jinja_env):
    text = "{{ test }}"
    assert LazyJinjaLoadDict.render_values_jinja(jinja_env, text) == "test_variable"


def test_jinja_undefined_method_with_args(jinja_env):
    text = "# {{ does_not_exist(some_arg.subarg.subarg2) }}"
    assert text == LazyJinjaLoadDict.render_values_jinja(jinja_env, text)


def test_jinja_multiline(jinja_env):
    os.environ["PORT_REDSHIFT"] = "13"

    text = textwrap.dedent(
        """
    # {{ does_not_exist(some_arg.subarg.subarg2) }}
    {{ env_var('PORT_REDSHIFT') | as_number }}
    {{ undefined }}
    more_text
    even_more_text"""
    )

    parsed = LazyJinjaLoadDict.render_values_jinja(jinja_env, text)

    assert parsed == textwrap.dedent(
        """
    # {{ does_not_exist(some_arg.subarg.subarg2) }}
    13
    {{ undefined }}
    more_text
    even_more_text"""
    )

    del os.environ["PORT_REDSHIFT"]


def test_lazy_load_jinja_dict(jinja_env):
    dictionary = {"key": "{{ test }}"}
    assert {"key": "{{ test }}"} == LazyJinjaLoadDict.render_values_jinja(jinja_env, dictionary)

    assert LazyJinjaLoadDict.render_values_jinja(jinja_env, dictionary)["key"] == "test_variable"


def test_jinja_list(jinja_env):
    test_list = ["key", "{{ test }}"]
    assert ["key", "test_variable"] == LazyJinjaLoadDict.render_values_jinja(jinja_env, test_list)


def test_logging_handler_warns():
    path = CURRENT_DIR + "/test/target/manifest.json"
    logger = mock.Mock()
    DbtLocalArtifactProcessor.load_metadata(path, [1], logger)

    logger.warning.assert_called_once_with(
        "Artifact schema version: https://schemas.getdbt.com/dbt/manifest/v2.json is above "
        "dbt-ol tested version 1. Newer versions have not been tested and may not be compatible."
    )


def test_logging_handler_does_not_warn():
    path = CURRENT_DIR + "/test/target/manifest.json"
    logger = mock.Mock()
    DbtLocalArtifactProcessor.load_metadata(path, [2], logger)

    logger.warning.assert_not_called()


@pytest.mark.parametrize(
    "engine, expected", [((1, "1.10.23"), "legacy"), ((1, "1.11.0"), "engine"), ((2, None), "engine")]
)
def test_artifact_directories_follow_dbt_version(engine, expected, monkeypatch):
    for option in ("TARGET_PATH", "PROFILES_DIR"):
        monkeypatch.setenv(f"DBT_{option}", "legacy")
        monkeypatch.setenv(f"DBT_ENGINE_{option}", "engine")
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        project_dir=CURRENT_DIR + "/env_vars",
        job_namespace="ol-namespace",
        dbt_engine=engine,
    )
    assert processor.build_target_path({}) == expected
    assert processor.get_dbt_profiles_dir([]) == expected
    assert processor.get_dbt_profiles_dir(["--profiles-dir", "cli"]) == "cli"


@mock.patch.dict(os.environ, {"DBT_TARGET_PATH": "target-from-envvar"}, clear=True)
def test_build_target_path_with_user_defined():
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        project_dir=CURRENT_DIR + "/env_vars",
        target="prod",
        target_path="arg-target-name",
        job_namespace="ol-namespace",
    )
    assert processor.build_target_path({}) == "arg-target-name"


@mock.patch.dict(os.environ, {"DBT_TARGET_PATH": "target-from-envvar"}, clear=True)
def test_build_target_path_with_envvar():
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        project_dir=CURRENT_DIR + "/env_vars",
        target="prod",
        job_namespace="ol-namespace",
    )
    assert processor.build_target_path({}) == "target-from-envvar"


@pytest.mark.parametrize(
    "test_name,dbt_project,expected",
    [
        ("with_dbt_project", {"target-path": "from-dbt-project"}, "from-dbt-project"),
        ("with_default", {}, "target"),
    ],
)
def test_build_target_path(test_name, dbt_project, expected):
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        project_dir=CURRENT_DIR + "/env_vars",
        target="prod",
        job_namespace="ol-namespace",
    )
    assert processor.build_target_path(dbt_project) == expected


def test_column_lineage():
    """Test that column lineage is correctly parsed and added to output dataset facets"""
    sql = """
    SELECT
        users.id as user_id,
        users.name as user_name,
        orders.amount as order_amount
    FROM users
    JOIN orders ON users.id = orders.user_id
    """
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        project_dir=CURRENT_DIR + "/env_vars",
        target="prod",
        job_namespace="ol-namespace",
    )

    # Test column lineage parsing
    column_lineage = processor.get_column_lineage("test_namespace", sql)

    # Verify the column lineage facet was created
    assert column_lineage is not None
    assert isinstance(column_lineage, column_lineage_dataset.ColumnLineageDatasetFacet)

    # Check the parsed fields
    assert "user_id" in column_lineage.fields
    assert "user_name" in column_lineage.fields
    assert "order_amount" in column_lineage.fields
    assert len(column_lineage.fields) == 3

    # Verify field lineage details
    user_id_field = column_lineage.fields["user_id"]
    assert len(user_id_field.inputFields) == 1
    assert user_id_field.inputFields[0].field == "id"
    assert "users" in user_id_field.inputFields[0].name

    user_name_field = column_lineage.fields["user_name"]
    assert len(user_name_field.inputFields) == 1
    assert user_name_field.inputFields[0].field == "name"
    assert "users" in user_name_field.inputFields[0].name

    order_amount_field = column_lineage.fields["order_amount"]
    assert len(order_amount_field.inputFields) == 1
    assert order_amount_field.inputFields[0].field == "amount"
    assert "orders" in order_amount_field.inputFields[0].name


class TestDbtMetadataExceptions:
    @pytest.fixture()
    def processor(self):
        """Fixture to create DbtLocalArtifactProcessor with run_results.json loaded"""
        path = CURRENT_DIR + "/test/target/run_results.json"
        logger = mock.Mock()

        processor = DbtLocalArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            project_dir=CURRENT_DIR + "/env_vars",
            target="prod",
            job_namespace="ol-namespace",
        )

        processor.load_metadata = processor.load_metadata(path, list(range(2, 7)), logger)

        return processor

    @staticmethod
    def simple_get_dbt_metadata(processor):
        """Simplified DbtLocalArtifactProcessor().get_dbt_metadata() to test for exceptions"""
        run_result = processor.load_metadata
        try:
            profile_dir = run_result["args"]["profiles_dir"]
            profile = processor.load_yaml_with_jinja(os.path.join(profile_dir, "profiles.yml"))[
                processor.profile_name
            ]
        except (KeyError, FileNotFoundError) as e:
            return type(e)

        return profile

    def test_key_error(self, processor):
        """Test for KeyError by enforcing missing key in args"""
        processor.load_metadata["args"].pop("profiles_dir", None)
        processor.get_dbt_metadata = self.simple_get_dbt_metadata(processor)

        assert processor.get_dbt_metadata is KeyError

    def test_file_error(self, processor):
        """Test for FileNotFoundError"""
        processor.load_metadata["args"]["profiles_dir"] = "./non_existent_dir/dbt/test"
        processor.get_dbt_metadata = self.simple_get_dbt_metadata(processor)
        assert processor.get_dbt_metadata is FileNotFoundError


def _freshness_end_events(events):
    return {event.job.name.rsplit(".", 1)[-1]: event for event in events if event.eventType != RunState.START}


def test_source_freshness_events_from_sources_json():
    project_dir = f"{CURRENT_DIR}/source_freshness"
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        job_namespace="dbt",
        project_dir=project_dir,
        dbt_command_line=["dbt", "source", "freshness", "--profiles-dir", project_dir],
    )

    events = processor.parse().events()

    assert processor.result_path == f"{project_dir}/target/sources.json"
    starts = [event for event in events if event.eventType == RunState.START]
    ends = _freshness_end_events(events)
    assert sorted(ends) == ["orders_error", "orders_fresh", "orders_warn"]
    assert len(starts) == 3
    for event in events:
        assert event.job.facets["jobType"].jobType == "FRESHNESS"
        assert event.job.facets["dbt_node"].alias == "raw_orders"
        assert [dataset.name for dataset in event.inputs] == ["db.main.raw_orders"]
        assert event.outputs == []
    assert [ends[name].eventType for name in ("orders_fresh", "orders_warn", "orders_error")] == [
        RunState.COMPLETE,
        RunState.COMPLETE,
        RunState.FAIL,
    ]
    tests = {name: event.run.facets["test"].tests[0] for name, event in ends.items()}
    assert [(tests[name].status, tests[name].severity, tests[name].actual) for name in sorted(tests)] == [
        ("fail", "error", "172800"),
        ("pass", None, "0"),
        ("fail", "warn", "7200"),
    ]
    assert tests["orders_warn"].params == {
        "warn_after": {"count": 1, "period": "hour"},
        "error_after": {"count": 1, "period": "day"},
        "loaded_at_field": "current_timestamp - interval 2 hour",
    }
    assert (
        ends["orders_error"].run.facets["errorMessage"].message == "ERROR STALE freshness of raw.orders_error"
    )
    assert "errorMessage" not in ends["orders_warn"].run.facets
    assert ends["orders_warn"].eventTime == "2026-12-01T07:00:28.708724Z"


def test_source_freshness_events_do_not_share_run_job_or_tags(tmp_path):
    """START and COMPLETE/FAIL of a freshness check must not share Run, Job or their tags facet,
    since the client changes the event in place during emit()."""
    project_dir = tmp_path / "source_freshness"
    shutil.copytree(f"{CURRENT_DIR}/source_freshness", project_dir)
    manifest_path = project_dir / "target" / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    for source in manifest["sources"].values():
        source["tags"] = ["daily"]
    manifest_path.write_text(json.dumps(manifest))
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        job_namespace="dbt",
        project_dir=str(project_dir),
        dbt_command_line=["dbt", "source", "freshness", "--profiles-dir", str(project_dir)],
    )

    events = processor.parse().events()

    starts = {event.job.name: event for event in events if event.eventType == RunState.START}
    ends = {event.job.name: event for event in events if event.eventType != RunState.START}
    assert len(starts) == len(ends) == 3
    for name, start in starts.items():
        end = ends[name]
        assert start.run is not end.run
        assert start.job is not end.job
        assert start.run.facets is not end.run.facets
        assert start.job.facets is not end.job.facets
        assert start.run.facets["tags"] is not end.run.facets["tags"]
        assert [t.key for t in start.run.facets["tags"].tags] == ["daily"]
        # what the client does while emitting START
        start.run.facets["tags"].tags = []
        start.job.facets["sourceCodeLocation"] = "added while emitting START"
        assert [t.key for t in end.run.facets["tags"].tags] == ["daily"]
        assert "sourceCodeLocation" not in end.job.facets


def test_source_freshness_end_event_carries_the_warehouse_query_id(tmp_path):
    project_dir = tmp_path / "source_freshness"
    shutil.copytree(f"{CURRENT_DIR}/source_freshness", project_dir)
    sources_path = project_dir / "target" / "sources.json"
    sources = json.loads(sources_path.read_text())
    for result in sources["results"]:
        result["adapter_response"]["query_id"] = f"query-of-{result['unique_id']}"
    sources_path.write_text(json.dumps(sources))
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        job_namespace="dbt",
        project_dir=str(project_dir),
        dbt_command_line=["dbt", "source", "freshness", "--profiles-dir", str(project_dir)],
    )

    events = processor.parse().events()

    ends = [event for event in events if event.eventType != RunState.START]
    assert len(ends) == 3
    for event in ends:
        assert event.run.facets["externalQuery"].externalQueryId == f"query-of-{event.job.name}"
    for event in events:
        if event.eventType == RunState.START:
            assert "externalQuery" not in event.run.facets


def test_source_freshness_fails_a_check_that_could_not_run_with_the_query_error(tmp_path):
    project_dir = tmp_path / "source_freshness"
    shutil.copytree(f"{CURRENT_DIR}/source_freshness", project_dir)
    sources_path = project_dir / "target" / "sources.json"
    sources = json.loads(sources_path.read_text())
    error = (
        "Runtime Error in source orders_broken (models/sources.yml)\n"
        '  Binder Error: Referenced column "no_such_column" not found in FROM clause!'
    )
    sources["results"].append(
        {"unique_id": "source.otel_jaffle.raw.orders_broken", "error": error, "status": "runtime error"}
    )
    sources_path.write_text(json.dumps(sources))
    processor = DbtLocalArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage",
        job_namespace="dbt",
        project_dir=str(project_dir),
        dbt_command_line=["dbt", "source", "freshness", "--profiles-dir", str(project_dir)],
    )

    events = processor.parse().events()

    starts = [event for event in events if event.eventType == RunState.START]
    assert sorted(event.job.name.rsplit(".", 1)[-1] for event in starts) == [
        "orders_broken",
        "orders_error",
        "orders_fresh",
        "orders_warn",
    ]
    broken = _freshness_end_events(events)["orders_broken"]
    assert broken.eventType == RunState.FAIL
    assert broken.run.facets["errorMessage"].message == error
    assert broken.run.facets["test"].tests[0].status == "error"
    assert [dataset.name for dataset in broken.inputs] == ["db.main.raw_orders"]
