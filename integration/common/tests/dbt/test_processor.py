# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0


import collections
import copy
import os
import sys
import types
from unittest.mock import MagicMock

import pytest
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Job, Run
from openlineage.client.facet_v2 import (
    data_quality_assertions_dataset,
    environment_variables_run,
    external_query_run,
    processing_engine_run,
    source_code_location_job,
    tags_job,
    tags_run,
)
from openlineage.client.uuid import generate_new_uuid
from openlineage.common.provider.dbt.facets import DbtRunRunFacet, DbtVersionRunFacet
from openlineage.common.provider.dbt.processor import (
    Adapter,
    DbtArtifactProcessor,
    DbtRunContext,
    ModelNode,
    UnsupportedDbtCommand,
    build_dbt_assertion,
    build_dbt_test_execution,
    dbt_test_content,
    dbt_test_severity,
    dbt_test_type,
)
from openlineage.common.provider.dbt.structured_logs import DbtStructuredLogsProcessor
from openlineage.common.provider.dbt.utils import __version__ as openlineage_version
from openlineage.common.provider.dbt.utils import (
    get_dbt_command,
    get_dbt_profiles_dir,
    is_freshness_command,
    source_freshness_test,
)

DBT_VERSION = "0.0.1"
JOB_NAMESPACE = "job-namespace"
QUERY_ID = "01bd9b35-0614-b50a-0000-6821d44ae3a2"
RUN_ID = str(generate_new_uuid())


@pytest.fixture()
def run_result():
    # This is an "individual" element of the "results" array in the run_results.json file
    return {
        "status": "pass",
        "timing": [],  # Would include the time of compilation and execution
        "thread_id": None,
        "execution_time": None,
        "adapter_response": {
            "_message": None,
            "code": "SUCCESS",
            "rows_affected": 1,
            # This would be where the query ID would go
        },
        "message": None,
        "failures": 0,
    }


@pytest.fixture()
def dbt_artifact_processor():
    _dbt_artifact_processor = DbtArtifactProcessor(
        producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
        job_namespace=JOB_NAMESPACE,
    )
    _dbt_artifact_processor.run_metadata = {"dbt_version": DBT_VERSION, "invocation_id": "1"}

    return _dbt_artifact_processor


@pytest.mark.parametrize(
    "adapter_key,adapter_type,dataset_namespace,profile",
    [
        (
            "query_id",
            Adapter.SNOWFLAKE,
            "snowflake://gp12345.us-east-1.aws",
            {"account": "gp12345.us-east-1"},
        ),  # Snowflake
        ("job_id", Adapter.BIGQUERY, "bigquery", {}),  # BigQuery
        (
            "query_id",
            Adapter.FABRIC,
            "fabric-warehouse://myworkspace.datawarehouse.fabric.microsoft.com",
            {"server": "myworkspace.datawarehouse.fabric.microsoft.com"},
        ),  # Microsoft Fabric Warehouse
    ],
)
def test_get_query_id(
    adapter_key, adapter_type, dataset_namespace, profile, dbt_artifact_processor, run_result
):
    run_result["adapter_response"][adapter_key] = QUERY_ID
    dbt_artifact_processor.adapter_type = adapter_type
    dbt_artifact_processor.dbt_run_run_facet = MagicMock()
    dbt_artifact_processor.dbt_run_run_facet.return_value = {
        "dbt_run": DbtRunRunFacet(invocation_id="1", project_name="test", dbt_runtime="core")
    }

    dbt_artifact_processor.extract_dataset_namespace(profile)
    generated_query_id = dbt_artifact_processor.get_query_id(run_result)
    generated_run = dbt_artifact_processor.get_run(run_id=RUN_ID, query_id=generated_query_id)

    assert generated_query_id == QUERY_ID
    assert generated_run.facets == {
        "dbt_version": DbtVersionRunFacet(version=DBT_VERSION),
        "dbt_run": DbtRunRunFacet(invocation_id="1", project_name="test", dbt_runtime="core"),
        "processing_engine": processing_engine_run.ProcessingEngineRunFacet(
            name="dbt",
            version=DBT_VERSION,
            openlineageAdapterVersion=openlineage_version,
        ),
        "externalQuery": external_query_run.ExternalQueryRunFacet(
            externalQueryId=QUERY_ID, source=dataset_namespace
        ),
    }


@pytest.mark.parametrize(
    "adapter_response, expected_query_id",
    [
        (
            {"project_id": "test-project", "location": "US", "job_id": QUERY_ID},
            f"test-project:US.{QUERY_ID}",
        ),
        ({"project_id": "test-project", "job_id": QUERY_ID}, QUERY_ID),
        ({"location": "US", "job_id": QUERY_ID}, QUERY_ID),
        ({"job_id": QUERY_ID}, QUERY_ID),
        ({"project_id": "test-project", "location": "US"}, None),
    ],
)
def test_get_query_id_bigquery_job_reference_parts(
    adapter_response, expected_query_id, dbt_artifact_processor, run_result
):
    run_result["adapter_response"].update(adapter_response)
    dbt_artifact_processor.adapter_type = Adapter.BIGQUERY

    generated_query_id = dbt_artifact_processor.get_query_id(run_result)

    assert generated_query_id == expected_query_id


def test_invalid_adapter(dbt_artifact_processor, run_result):
    run_result["adapter_response"]["query_id"] = None
    dbt_artifact_processor.adapter_type = Adapter.GLUE
    dbt_artifact_processor.dbt_run_run_facet = MagicMock()
    dbt_artifact_processor.dbt_run_run_facet.return_value = {
        "dbt_run": DbtRunRunFacet(invocation_id="1", project_name="test", dbt_runtime="core")
    }
    generated_query_id = dbt_artifact_processor.get_query_id(run_result)
    generated_run = dbt_artifact_processor.get_run(run_id=RUN_ID, query_id=generated_query_id)

    assert generated_query_id is None
    assert generated_run.facets == {
        "dbt_version": DbtVersionRunFacet(version=DBT_VERSION),
        "dbt_run": DbtRunRunFacet(invocation_id="1", project_name="test", dbt_runtime="core"),
        "processing_engine": processing_engine_run.ProcessingEngineRunFacet(
            name="dbt",
            version=DBT_VERSION,
            openlineageAdapterVersion=openlineage_version,
        ),
    }


def test_get_query_id_missing_adapter_response(dbt_artifact_processor, run_result):
    # No adapter_response
    generated_query_id = dbt_artifact_processor.get_query_id(run_result)

    assert generated_query_id is None


_FABRIC_HOST = "ck32i2hmt2qeziwtnklnft2ptq-hnd7nul2t5jehfalvdluiyot7q"


@pytest.mark.parametrize(
    "profile, expected",
    [
        # port 1433 is the default, so it is left out
        (
            {"server": "myworkspace.datawarehouse.fabric.microsoft.com", "port": 1433},
            "fabric-warehouse://myworkspace.datawarehouse.fabric.microsoft.com",
        ),
        (
            {"server": "myworkspace.datawarehouse.fabric.microsoft.com", "port": 1444},
            "fabric-warehouse://myworkspace.datawarehouse.fabric.microsoft.com:1444",
        ),
        # the ".z8b"-style label Fabric sometimes adds is left out
        (
            {"server": f"{_FABRIC_HOST}.z8b.datawarehouse.fabric.microsoft.com", "port": 1433},
            f"fabric-warehouse://{_FABRIC_HOST}.datawarehouse.fabric.microsoft.com",
        ),
        (
            {"server": f"{_FABRIC_HOST.upper()}.DATAWAREHOUSE.FABRIC.MICROSOFT.COM"},
            f"fabric-warehouse://{_FABRIC_HOST}.datawarehouse.fabric.microsoft.com",
        ),
        (
            {"server": f"{_FABRIC_HOST}.zbc.datawarehouse.fabric.microsoft.com,1433"},
            f"fabric-warehouse://{_FABRIC_HOST}.datawarehouse.fabric.microsoft.com",
        ),
        # a ".z8b"-style label elsewhere in the address is kept
        (
            {"server": "a.z8b.example.datawarehouse.fabric.microsoft.com"},
            "fabric-warehouse://a.z8b.example.datawarehouse.fabric.microsoft.com",
        ),
    ],
)
def test_fabric_warehouse_canonical_namespace(dbt_artifact_processor, profile, expected):
    dbt_artifact_processor.adapter_type = Adapter.FABRIC
    dbt_artifact_processor.extract_dataset_namespace(profile)

    assert dbt_artifact_processor.dataset_namespace == expected


def test_presto_namespace(dbt_artifact_processor):
    dbt_artifact_processor.adapter_type = Adapter.PRESTO
    dbt_artifact_processor.extract_dataset_namespace({"host": "presto.example.com", "port": 8443})

    assert dbt_artifact_processor.dataset_namespace == "presto://presto.example.com:8443"


def test_watsonx_presto_namespace(dbt_artifact_processor):
    # IBM's dbt-watsonx-presto is a fork of dbt-presto over the same prestodb client,
    # so it shares presto's namespace scheme.
    dbt_artifact_processor.adapter_type = Adapter.WATSONX_PRESTO
    dbt_artifact_processor.extract_dataset_namespace({"host": "watsonx.example.com", "port": 443})

    assert dbt_artifact_processor.dataset_namespace == "presto://watsonx.example.com:443"


@pytest.mark.parametrize(
    "profile, expected",
    [
        # port given: the branch that already separates it with a colon
        (
            {"method": "http", "host": "myhost.databricks.com", "port": 443},
            "spark://myhost.databricks.com:443",
        ),
        (
            {"method": "thrift", "host": "myhost.databricks.com", "port": 10001},
            "spark://myhost.databricks.com:10001",
        ),
        # port omitted: dbt-spark defaults it, so the profile has no port key
        ({"method": "http", "host": "myhost.databricks.com"}, "spark://myhost.databricks.com:443"),
        ({"method": "odbc", "host": "myhost.databricks.com"}, "spark://myhost.databricks.com:443"),
        (
            {"method": "thrift", "host": "myhost.databricks.com"},
            "spark://myhost.databricks.com:10001",
        ),
    ],
)
def test_spark_namespace_separates_the_port(dbt_artifact_processor, profile, expected):
    dbt_artifact_processor.adapter_type = Adapter.SPARK

    dbt_artifact_processor.extract_dataset_namespace(profile)

    assert dbt_artifact_processor.dataset_namespace == expected


@pytest.mark.parametrize(
    "profile",
    [
        {
            "region_name": "us-east-1",
            "assume_role_arn": "arn:aws:iam::123456789012:role/dbt-athena",
        },
    ],
)
def test_athena_dataset_symlink_uses_assume_role_account(dbt_artifact_processor, profile):
    dbt_artifact_processor.adapter_type = Adapter.ATHENA
    dbt_artifact_processor.extract_dataset_namespace(profile)

    model = ModelNode(
        type="model",
        metadata_node={
            "database": "awsdatacatalog",
            "schema": "analytics",
            "alias": "orders",
        },
    )

    _, _, facets, _ = dbt_artifact_processor.extract_dataset_data(model, None)

    assert facets["symlinks"].identifiers[0].namespace == "arn:aws:glue:us-east-1:123456789012"
    assert facets["symlinks"].identifiers[0].name == "table/analytics/orders"
    assert facets["symlinks"].identifiers[0].type == "TABLE"


@pytest.mark.parametrize(
    "source_metadata, expected_table",
    [
        ({"identifier": "api_orders"}, "api_orders"),
        ({"identifier": "raw_orders"}, "raw_orders"),
        ({}, "raw_orders"),
        ({"identifier": None}, "raw_orders"),
        ({"identifier": ""}, "raw_orders"),
    ],
)
@pytest.mark.parametrize("has_facets", [False, True])
def test_athena_source_dataset_identity(dbt_artifact_processor, source_metadata, expected_table, has_facets):
    """Dataset and Glue identities agree for physical identifiers and name fallbacks."""
    dbt_artifact_processor.adapter_type = Adapter.ATHENA
    dbt_artifact_processor.extract_dataset_namespace(
        {"region_name": "us-east-1", "assume_role_arn": "arn:aws:iam::123456789012:role/dbt-athena"}
    )

    source = ModelNode(
        type="source",
        metadata_node={
            "database": "awsdatacatalog",
            "schema": "analytics",
            "name": "raw_orders",
            "columns": {},
            **source_metadata,
        },
    )

    namespace, name, facets, _ = dbt_artifact_processor.extract_dataset_data(
        source, None, has_facets=has_facets
    )

    assert namespace == dbt_artifact_processor.dataset_namespace
    assert name == f"awsdatacatalog.analytics.{expected_table}"
    assert facets["symlinks"].identifiers[0].name == f"table/analytics/{expected_table}"


def test_athena_source_symlink_without_table_is_omitted(dbt_artifact_processor):
    """Incomplete source metadata must not produce a Glue table identifier."""
    dbt_artifact_processor.adapter_type = Adapter.ATHENA
    dbt_artifact_processor.dataset_symlink_namespace = "arn:aws:glue:us-east-1:123456789012"

    source = ModelNode(type="source", metadata_node={"schema": "analytics"})

    assert dbt_artifact_processor._create_dataset_symlink(source) is None


@pytest.mark.parametrize("node_type", ["model", "seed", "snapshot"])
def test_non_source_dataset_keeps_alias(dbt_artifact_processor, node_type):
    """Source-only identifiers must not replace materialized model, seed, or snapshot aliases."""
    node = ModelNode(
        type=node_type,
        metadata_node={
            "database": "db",
            "schema": "public",
            "name": "logical_name",
            "identifier": "source_only_identifier",
            "alias": "physical_alias",
        },
    )

    assert dbt_artifact_processor.node_to_dataset(node).name == "db.public.physical_alias"


def test_athena_dataset_symlink_uses_effective_profile_credentials(monkeypatch, dbt_artifact_processor):
    class FakeStsClient:
        def get_caller_identity(self):
            return {"Account": "123456789012"}

    class FakeSession:
        instances = []

        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.instances.append(self)

        def client(self, service_name):
            assert service_name == "sts"
            return FakeStsClient()

    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.session = types.SimpleNamespace(Session=FakeSession)
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)

    dbt_artifact_processor.adapter_type = Adapter.ATHENA
    dbt_artifact_processor.extract_dataset_namespace(
        {"region_name": "us-east-1", "aws_profile_name": "production"}
    )

    assert dbt_artifact_processor.dataset_symlink_namespace == "arn:aws:glue:us-east-1:123456789012"
    assert FakeSession.instances[0].kwargs["profile_name"] == "production"


def test_athena_dataset_symlink_is_omitted_without_profile_account(monkeypatch, dbt_artifact_processor):
    monkeypatch.setitem(sys.modules, "boto3", None)
    dbt_artifact_processor.adapter_type = Adapter.ATHENA
    dbt_artifact_processor.extract_dataset_namespace({"region_name": "us-east-1"})

    model = ModelNode(
        type="model",
        metadata_node={
            "database": "awsdatacatalog",
            "schema": "analytics",
            "alias": "orders",
        },
    )

    _, _, facets, _ = dbt_artifact_processor.extract_dataset_data(model, None)

    assert "symlinks" not in facets


class TestGetDbtProfilesDir:
    """dbt looks in the working directory only if it holds a profiles.yml, then ~/.dbt."""

    def test_command_line_wins(self, monkeypatch, tmp_path):
        monkeypatch.setenv("DBT_PROFILES_DIR", str(tmp_path / "from_env"))
        monkeypatch.chdir(tmp_path)

        got = get_dbt_profiles_dir(["dbt", "run", "--profiles-dir", "/from/command"])

        assert got == "/from/command"

    def test_env_var_wins_over_working_directory(self, monkeypatch, tmp_path):
        monkeypatch.setenv("DBT_PROFILES_DIR", "/from/env")
        monkeypatch.chdir(tmp_path)

        got = get_dbt_profiles_dir(["dbt", "run"])

        assert got == "/from/env"

    def test_working_directory_when_it_holds_a_profile(self, monkeypatch, tmp_path):
        monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
        (tmp_path / "profiles.yml").write_text("")
        monkeypatch.chdir(tmp_path)

        got = get_dbt_profiles_dir(["dbt", "run"])

        assert got == str(tmp_path)

    def test_default_directory_when_working_directory_has_no_profile(self, monkeypatch, tmp_path):
        monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
        monkeypatch.chdir(tmp_path)

        got = get_dbt_profiles_dir(["dbt", "run"])

        assert got == os.path.expanduser("~/.dbt/")


def test_extract_adapter_type_fabric(dbt_artifact_processor):
    # dbt-fabric profiles use `type: fabric`; the enum name must match so
    # `Adapter[type.upper()]` resolves it without NotImplementedError.
    dbt_artifact_processor.extract_adapter_type({"type": "fabric"})
    assert dbt_artifact_processor.adapter_type == Adapter.FABRIC


@pytest.mark.parametrize(
    "profile_type, expected",
    [
        ("presto", Adapter.PRESTO),
        # dbt-watsonx-presto registers itself as `watsonx_presto`, not `presto`.
        ("watsonx_presto", Adapter.WATSONX_PRESTO),
    ],
)
def test_extract_adapter_type_presto_family(dbt_artifact_processor, profile_type, expected):
    profile = {"type": profile_type, "host": "presto.example.com", "port": 443}
    dbt_artifact_processor.extract_adapter_type(profile)
    dbt_artifact_processor.extract_dataset_namespace(profile)

    assert dbt_artifact_processor.adapter_type == expected
    assert dbt_artifact_processor.dataset_namespace == "presto://presto.example.com:443"


class TestParseSeverity:
    """Tests for severity extraction in parse_assertions."""

    @pytest.fixture
    def processor(self):
        processor = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="test-namespace",
        )
        processor.manifest_version = 11  # Use version < 12 for test_metadata path
        return processor

    def test_severity_extracted_and_normalized_to_lowercase(self, processor):
        """Test that severity is extracted from config and normalized to lowercase."""
        nodes = {
            "test.project.test_unique_model_id": {
                "test_metadata": {
                    "name": "unique",
                    "kwargs": {"column_name": "id"},
                },
                "config": {"severity": "ERROR"},
            }
        }
        manifest = {
            "parent_map": {
                "test.project.test_unique_model_id": ["model.project.my_model"],
            }
        }
        run_results = {
            "results": [
                {
                    "unique_id": "test.project.test_unique_model_id",
                    "status": "pass",
                }
            ]
        }
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertions = processor.parse_assertions(context, nodes)

        assert "model.project.my_model" in assertions
        assert len(assertions["model.project.my_model"]) == 1
        assertion = assertions["model.project.my_model"][0]
        assert assertion.severity == "error"

    def test_severity_warn_normalized_to_lowercase(self, processor):
        """Test that WARN severity is normalized to lowercase."""
        nodes = {
            "test.project.test_not_null_model_id": {
                "test_metadata": {
                    "name": "not_null",
                    "kwargs": {"column_name": "id"},
                },
                "config": {"severity": "WARN"},
            }
        }
        manifest = {
            "parent_map": {
                "test.project.test_not_null_model_id": ["model.project.my_model"],
            }
        }
        run_results = {
            "results": [
                {
                    "unique_id": "test.project.test_not_null_model_id",
                    "status": "pass",
                }
            ]
        }
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertions = processor.parse_assertions(context, nodes)

        assertion = assertions["model.project.my_model"][0]
        assert assertion.severity == "warn"

    @pytest.mark.parametrize("node", [{"config": {}}, {}], ids=["no-severity", "no-config"])
    def test_severity_defaults_to_error(self, processor, node):
        """Severity falls back to dbt's default, error, when it is not configured."""
        nodes = {
            "test.project.test_unique_model_id": {
                "test_metadata": {"name": "unique", "kwargs": {"column_name": "id"}},
                **node,
            }
        }
        manifest = {"parent_map": {"test.project.test_unique_model_id": ["model.project.my_model"]}}
        run_results = {"results": [{"unique_id": "test.project.test_unique_model_id", "status": "pass"}]}
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertion = processor.parse_assertions(context, nodes)["model.project.my_model"][0]

        assert assertion.severity == "error"


class TestParseSingularTests:
    """Tests for singular test handling in parse_assertions (no test_metadata)."""

    @pytest.fixture
    def processor(self):
        processor = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="test-namespace",
        )
        processor.manifest_version = 11  # pre-v12; the buggy branch used to skip test_metadata here
        return processor

    def test_singular_test_no_test_metadata(self, processor):
        """Singular tests (manifest v<12 and v12+) have no test_metadata; name comes from node name."""
        nodes = {
            "test.project.assert_no_future_dates": {
                "name": "assert_no_future_dates",
                # No test_metadata key
            }
        }
        manifest = {
            "parent_map": {
                "test.project.assert_no_future_dates": ["model.project.my_model"],
            }
        }
        run_results = {
            "results": [
                {
                    "unique_id": "test.project.assert_no_future_dates",
                    "status": "pass",
                }
            ]
        }
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertions = processor.parse_assertions(context, nodes)

        assert "model.project.my_model" in assertions
        assert len(assertions["model.project.my_model"]) == 1
        assertion = assertions["model.project.my_model"][0]
        # The classification of a singular test is "singular"; its name is in `name`.
        assert assertion.assertion == "singular"
        assert assertion.name == "assert_no_future_dates"
        assert assertion.success is True
        assert assertion.status == "pass"
        assert assertion.column is None

    def test_seed_parent_resolves_to_alias_not_name(self, processor):
        """Seeds use aliases like models; sources use their physical identifiers."""
        manifest_nodes = {
            "seed.project.raw_customers": {
                "name": "raw_customers",
                "alias": "customers_physical",
                "database": "db",
                "schema": "public",
            },
        }
        parent_map = {"test.project.assert_seed": ["seed.project.raw_customers"]}
        inputs = processor._resolve_test_inputs("test.project.assert_seed", parent_map, manifest_nodes)
        assert [i.name for i in inputs] == ["db.public.customers_physical"]


class TestParseFailures:
    """Tests for failure-count extraction in parse_assertions (generic tests)."""

    @pytest.fixture
    def processor(self):
        processor = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="test-namespace",
        )
        processor.manifest_version = 11  # pre-v12; version no longer gates parse_assertions
        return processor

    def test_warning_test_with_nine_failures(self, processor):
        """Mirrors the dbt-test-env scenario: accepted_values test with severity=warn, failures=9."""
        nodes = {
            "test.project.accepted_values_country": {
                "test_metadata": {
                    "name": "accepted_values",
                    "kwargs": {"column_name": "country", "values": ["USA", "Canada"]},
                },
                "config": {"severity": "warn"},
            }
        }
        manifest = {
            "parent_map": {
                "test.project.accepted_values_country": ["model.project.stg_customers"],
            }
        }
        run_results = {
            "results": [
                {
                    "unique_id": "test.project.accepted_values_country",
                    "status": "warn",
                    "failures": 9,
                }
            ]
        }
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertion = processor.parse_assertions(context, nodes)["model.project.stg_customers"][0]

        assert assertion.success is False  # status="warn" is not "pass"
        assert assertion.actual == "9"
        assert assertion.expected == "0"

    def test_passing_test_surfaces_zero_failures(self, processor):
        """Passing tests still report the count; surfacing 0 makes the metric uniformly queryable."""
        nodes = {
            "test.project.unique_id": {
                "test_metadata": {"name": "unique", "kwargs": {"column_name": "id"}},
                "config": {"severity": "error"},
            }
        }
        manifest = {"parent_map": {"test.project.unique_id": ["model.project.my_model"]}}
        run_results = {"results": [{"unique_id": "test.project.unique_id", "status": "pass", "failures": 0}]}
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertion = processor.parse_assertions(context, nodes)["model.project.my_model"][0]

        assert assertion.success is True
        assert assertion.actual == "0"
        assert assertion.expected == "0"

    def test_custom_threshold_carried_through_to_expected(self, processor):
        """When error_if/warn_if is non-default, the threshold expression is preserved in `expected`."""
        nodes = {
            "test.project.row_count": {
                "test_metadata": {"name": "row_count", "kwargs": {}},
                "config": {"severity": "warn", "warn_if": "> 100"},
            }
        }
        manifest = {"parent_map": {"test.project.row_count": ["model.project.my_model"]}}
        run_results = {"results": [{"unique_id": "test.project.row_count", "status": "pass", "failures": 50}]}
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertion = processor.parse_assertions(context, nodes)["model.project.my_model"][0]

        assert assertion.actual == "50"
        assert assertion.expected == "> 100"

    def test_missing_failures_field_falls_back_to_none(self, processor):
        """Older dbt versions or runtime errors may not report failures; both fields stay None."""
        nodes = {
            "test.project.unique_id": {
                "test_metadata": {"name": "unique", "kwargs": {"column_name": "id"}},
                "config": {"severity": "error"},
            }
        }
        manifest = {"parent_map": {"test.project.unique_id": ["model.project.my_model"]}}
        run_results = {
            "results": [
                {"unique_id": "test.project.unique_id", "status": "pass"}  # no "failures" key
            ]
        }
        context = DbtRunContext(manifest=manifest, run_results=run_results)

        assertion = processor.parse_assertions(context, nodes)["model.project.my_model"][0]

        assert assertion.actual is None
        assert assertion.expected is None


class TestParseAssertionNames:
    """Regression for the manifest_version >= 12 bug in parse_assertions.

    The bug: a version guard used test_node["name"] (verbose full node name, e.g.
    "unique_customers_customer_id") instead of test_metadata["name"] (short test type, e.g.
    "unique") for all v12 nodes, and lost column association because test_node has no
    top-level "kwargs" key.

    The fix: test_metadata presence (not manifest version) is the canonical dbt discriminator.
    GenericTestNode always has test_metadata; SingularTestNode never does — in every version.
    """

    @pytest.fixture
    def processor(self):
        return DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="test-namespace",
        )

    def _make_context(self, node_key, node):
        return DbtRunContext(
            manifest={"parent_map": {node_key: ["model.jaffle_shop.customers"]}},
            run_results={"results": [{"unique_id": node_key, "status": "fail", "failures": 1}]},
        )

    def test_generic_test_v12_uses_short_name_from_test_metadata(self, processor):
        """Generic test on manifest v12: assertion name comes from test_metadata, not node name."""
        processor.manifest_version = 12
        node_key = "test.jaffle_shop.unique_customers_customer_id.d48e126d80"
        node = {
            "name": "unique_customers_customer_id",  # verbose — must NOT be used
            "test_metadata": {
                "name": "unique",  # short type — must be used
                "kwargs": {"column_name": "id"},
                "namespace": None,
            },
        }
        assertion = processor.parse_assertions(self._make_context(node_key, node), {node_key: node})[
            "model.jaffle_shop.customers"
        ][0]

        assert assertion.assertion == "unique"
        assert assertion.column == "id"

    def test_generic_test_v12_without_model_kwarg_resolves_column(self, processor):
        """v12 manifests omit the model kwarg from kwargs; column_name must still resolve."""
        processor.manifest_version = 12
        node_key = "test.jaffle_shop.not_null_customers_customer_id.923d2d910a"
        node = {
            "name": "not_null_customers_customer_id",
            "test_metadata": {
                "name": "not_null",
                "kwargs": {"column_name": "customer_id"},  # no "model" kwarg — v12 style
                "namespace": None,
            },
        }
        assertion = processor.parse_assertions(self._make_context(node_key, node), {node_key: node})[
            "model.jaffle_shop.customers"
        ][0]

        assert assertion.assertion == "not_null"
        assert assertion.column == "customer_id"


class TestAggregateTestEventStatus:
    """Per-model aggregate test job emits FAIL when an error-severity assertion failed,
    and COMPLETE when all assertions passed or only warn-severity ones failed.

    Regression: legacy ``processor.parse_test`` previously hardcoded status="success",
    so failing tests were emitted as COMPLETE."""

    @pytest.fixture
    def processor(self):
        p = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="ns",
        )
        p.manifest_version = 11
        p.command = "test"
        p.dataset_namespace = "snowflake://acct"
        p.dbt_run_run_facet = MagicMock(return_value={})
        return p

    @staticmethod
    def _ctx(test_results):
        manifest = {
            "nodes": {
                "model.project.my_model": {
                    "database": "DB",
                    "schema": "SCH",
                    "alias": "my_model",
                    "unique_id": "model.project.my_model",
                    "columns": {},
                },
            },
            "sources": {},
            "parent_map": {
                f"test.project.t{i}": ["model.project.my_model"] for i in range(len(test_results))
            },
        }
        run_results = {"results": test_results}
        nodes = {
            f"test.project.t{i}": {
                "name": f"t{i}",
                "test_metadata": {"name": f"t{i}", "kwargs": {"column_name": "id"}},
                "config": {"severity": severity},
            }
            for i, (severity, _status) in enumerate([(r["_severity"], r["status"]) for r in test_results])
        }
        # remove the synthetic _severity key from results so they look like real run_results
        for r in test_results:
            r.pop("_severity", None)
        return DbtRunContext(manifest=manifest, run_results=run_results, catalog=None), nodes

    def _event_types(self, processor, test_results):
        ctx, nodes = self._ctx(test_results)
        events = processor.parse_test(ctx, nodes)
        return [e.eventType.value for e in events.starts + events.completes + events.fails]

    def test_all_pass_emits_complete(self, processor):
        results = [
            {"unique_id": "test.project.t0", "status": "pass", "_severity": "error"},
        ]
        assert self._event_types(processor, results) == ["START", "COMPLETE"]

    def test_error_severity_failure_emits_fail(self, processor):
        results = [
            {"unique_id": "test.project.t0", "status": "fail", "failures": 3, "_severity": "error"},
        ]
        assert self._event_types(processor, results) == ["START", "FAIL"]

    def test_warn_severity_failure_emits_complete(self, processor):
        # dbt itself doesn't fail the run on warn-severity test failures, so the
        # aggregate test job stays COMPLETE — mirroring CommandCompleted.success=true.
        results = [
            {"unique_id": "test.project.t0", "status": "warn", "failures": 3, "_severity": "warn"},
        ]
        assert self._event_types(processor, results) == ["START", "COMPLETE"]

    def test_mixed_pass_and_warn_failure_emits_complete(self, processor):
        results = [
            {"unique_id": "test.project.t0", "status": "pass", "_severity": "error"},
            {"unique_id": "test.project.t1", "status": "warn", "failures": 1, "_severity": "warn"},
        ]
        assert self._event_types(processor, results) == ["START", "COMPLETE"]

    def test_mixed_error_and_warn_failure_emits_fail(self, processor):
        results = [
            {"unique_id": "test.project.t0", "status": "fail", "failures": 1, "_severity": "error"},
            {"unique_id": "test.project.t1", "status": "warn", "failures": 1, "_severity": "warn"},
        ]
        assert self._event_types(processor, results) == ["START", "FAIL"]

    def _events(self, processor, test_results):
        ctx, nodes = self._ctx(test_results)
        return processor.parse_test(ctx, nodes)

    def test_failed_generic_test_message_goes_on_fail_event(self, processor):
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "fail",
                "failures": 3,
                "message": "Got 3 results, configured to fail if != 0",
                "_severity": "error",
            },
        ]
        events = self._events(processor, results)

        assert events.fails[0].run.facets["errorMessage"].message == (
            "t0: Got 3 results, configured to fail if != 0"
        )
        assert events.fails[0].run.facets["errorMessage"].programmingLanguage == "sql"
        assert "errorMessage" not in events.starts[0].run.facets

    def test_several_failed_tests_of_one_model_are_joined(self, processor):
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "fail",
                "message": "Got 3 results",
                "_severity": "error",
            },
            {"unique_id": "test.project.t1", "status": "pass", "message": None, "_severity": "error"},
            {
                "unique_id": "test.project.t2",
                "status": "warn",
                "message": "Got 9 results",
                "_severity": "warn",
            },
            {
                "unique_id": "test.project.t3",
                "status": "error",
                "message": "Database Error",
                "_severity": "error",
            },
        ]
        events = self._events(processor, results)

        # the passed test and the warn-severity one are left out, like they are for the status
        assert events.fails[0].run.facets["errorMessage"].message == "t0: Got 3 results\nt3: Database Error"

    def test_warn_status_of_error_severity_test_is_not_in_message(self, processor):
        # severity error with warn_if "> 0" and error_if "> 10": 3 failures give status warn in dbt
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "warn",
                "failures": 3,
                "message": "Got 3 results, configured to warn if > 0",
                "_severity": "error",
            },
            {
                "unique_id": "test.project.t1",
                "status": "fail",
                "failures": 2,
                "message": "Got 2 results, configured to fail if != 0",
                "_severity": "error",
            },
        ]
        events = self._events(processor, results)

        assert events.fails[0].run.facets["errorMessage"].message == (
            "t1: Got 2 results, configured to fail if != 0"
        )

    def test_warn_severity_test_failed_by_warn_error_is_in_message(self, processor):
        # --warn-error turns a severity warn failure into status fail, and dbt fails the run
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "fail",
                "failures": 5,
                "message": "Got 5 results, configured to fail if != 0",
                "_severity": "warn",
            },
        ]
        events = self._events(processor, results)

        assert len(events.fails) == 1
        assert events.fails[0].run.facets["errorMessage"].message == (
            "t0: Got 5 results, configured to fail if != 0"
        )

    def test_warn_severity_test_whose_query_errors_is_in_message(self, processor):
        # a test whose query errors fails the run, even when it is configured as severity warn
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "error",
                "message": "Database Error in test t0 (models/schema.yml)",
                "_severity": "warn",
            },
        ]
        events = self._events(processor, results)

        assert len(events.fails) == 1
        assert events.fails[0].run.facets["errorMessage"].message == (
            "t0: Database Error in test t0 (models/schema.yml)"
        )

    def test_no_message_means_no_error_message_facet(self, processor):
        results = [{"unique_id": "test.project.t0", "status": "fail", "message": None, "_severity": "error"}]
        events = self._events(processor, results)

        assert len(events.fails) == 1
        assert "errorMessage" not in events.fails[0].run.facets

    def test_complete_event_has_no_error_message_facet(self, processor):
        results = [
            {
                "unique_id": "test.project.t0",
                "status": "warn",
                "message": "Got 9 results",
                "_severity": "warn",
            },
        ]
        events = self._events(processor, results)

        assert len(events.completes) == 1
        assert "errorMessage" not in events.completes[0].run.facets


class TestDbtModelDatasetFacet:
    """Covers parsing of a dbt manifest node's resolved ``config`` into the dbt_model dataset facet.

    The facet is built in DbtArtifactProcessor.extract_dataset_data and is therefore shared by
    both the legacy local processor and the structured-logs processor. Node ``meta`` is no longer
    on this facet — it is emitted as tags (see TestDbtMetaTags).
    """

    def _node(self, metadata_node):
        from openlineage.common.provider.dbt.processor import ModelNode

        base = {"database": "db", "schema": "sch", "alias": "orders", "columns": {}}
        base.update(metadata_node)
        return ModelNode(type="model", metadata_node=base)

    def test_extracts_config(self, dbt_artifact_processor):
        node = self._node(
            {
                "config": {
                    "materialized": "incremental",
                    "access": "public",
                    "group": "finance",
                },
            }
        )
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(node)
        assert facet is not None
        assert facet.config.materialized == "incremental"
        assert facet.config.access == "public"
        assert facet.config.group == "finance"
        assert facet.config.owner is None
        assert not hasattr(facet, "meta")

    def test_empty_strings_are_dropped(self, dbt_artifact_processor):
        # config present but every field blank -> no facet
        node = self._node({"config": {"materialized": "", "access": ""}})
        assert dbt_artifact_processor._create_dbt_model_dataset_facet(node) is None

    def test_meta_does_not_produce_config_facet(self, dbt_artifact_processor):
        # meta alone no longer yields a dbt_model facet; it is emitted as tags instead
        node = self._node({"config": {}, "meta": {"tier": "gold"}})
        assert dbt_artifact_processor._create_dbt_model_dataset_facet(node) is None

    def test_no_config_returns_none(self, dbt_artifact_processor):
        node = self._node({})
        assert dbt_artifact_processor._create_dbt_model_dataset_facet(node) is None

    def test_facet_attached_to_dataset_facets(self, dbt_artifact_processor):
        node = self._node({"config": {"materialized": "table"}})
        _, _, facets, _ = dbt_artifact_processor.extract_dataset_data(node, None, has_facets=True)
        assert "dbt_model" in facets
        assert facets["dbt_model"].config.materialized == "table"


class TestDbtIncrementalConfig:
    """Covers the incremental rebuild config attached to the dbt_model facet for
    ``materialized == "incremental"`` models."""

    def _node(self, config):
        from openlineage.common.provider.dbt.processor import ModelNode

        base = {"database": "db", "schema": "sch", "alias": "orders", "columns": {}, "config": config}
        return ModelNode(type="model", metadata_node=base)

    def test_none_for_non_incremental_models(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(self._node({"materialized": "table"}))
        assert facet.config.incremental is None

    def test_present_even_when_no_fields_set(self, dbt_artifact_processor):
        # presence alone marks the model incremental, mirroring the manifest
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental"})
        )
        incremental = facet.config.incremental
        assert incremental is not None
        assert incremental.strategy is None
        assert incremental.unique_key is None

    def test_extracts_merge_config(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node(
                {
                    "materialized": "incremental",
                    "incremental_strategy": "merge",
                    "unique_key": "id",
                    "incremental_predicates": ["dbt_valid_to is null"],
                    "on_schema_change": "append_new_columns",
                }
            )
        )
        incremental = facet.config.incremental
        assert incremental.strategy == "merge"
        assert incremental.unique_key == ["id"]
        assert incremental.incremental_predicates == ["dbt_valid_to is null"]
        assert incremental.on_schema_change == "append_new_columns"

    def test_unique_key_list_preserved(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental", "unique_key": ["a", "", "b"]})
        )
        assert facet.config.incremental.unique_key == ["a", "b"]

    def test_predicates_alias_fallback(self, dbt_artifact_processor):
        # the Spark ``predicates`` alias is used only when incremental_predicates is absent
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental", "predicates": ["ds >= '2024-01-01'"]})
        )
        assert facet.config.incremental.incremental_predicates == ["ds >= '2024-01-01'"]

    def test_microbatch_params_gated_to_microbatch(self, dbt_artifact_processor):
        # a non-microbatch model with a resolved lookback default must not emit it
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental", "incremental_strategy": "merge", "lookback": 1})
        )
        assert facet.config.incremental.lookback is None
        assert facet.config.incremental.event_time is None

    def test_microbatch_params_captured(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node(
                {
                    "materialized": "incremental",
                    "incremental_strategy": "microbatch",
                    "event_time": "event_ts",
                    "batch_size": "day",
                    "begin": "2024-01-01",
                    "lookback": 2,
                }
            )
        )
        incremental = facet.config.incremental
        assert incremental.event_time == "event_ts"
        assert incremental.batch_size == "day"
        assert incremental.begin == "2024-01-01"
        assert incremental.lookback == 2

    def test_partition_by_bigquery_object(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node(
                {
                    "materialized": "incremental",
                    "partition_by": {"field": "created_at", "data_type": "timestamp", "granularity": "day"},
                }
            )
        )
        partition = facet.config.incremental.partition_by
        assert partition.field == "created_at"
        assert partition.data_type == "timestamp"
        assert partition.granularity == "day"
        assert partition.columns is None

    def test_partition_by_column_list(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental", "partition_by": ["ds", "region"]})
        )
        partition = facet.config.incremental.partition_by
        assert partition.columns == ["ds", "region"]
        assert partition.field is None

    def test_full_refresh_override(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._create_dbt_model_dataset_facet(
            self._node({"materialized": "incremental", "full_refresh": False})
        )
        assert facet.config.incremental.full_refresh is False


class TestFullRefreshFromArgs:
    """Covers the run-wide --full-refresh flag read from run_results.json args."""

    def test_true(self, dbt_artifact_processor):
        assert dbt_artifact_processor._full_refresh_from_args({"full_refresh": True}) is True

    def test_false(self, dbt_artifact_processor):
        assert dbt_artifact_processor._full_refresh_from_args({"full_refresh": False}) is False

    def test_absent(self, dbt_artifact_processor):
        assert dbt_artifact_processor._full_refresh_from_args({}) is None

    def test_non_bool_ignored(self, dbt_artifact_processor):
        # a stray non-boolean value must not be reported as a flag
        assert dbt_artifact_processor._full_refresh_from_args({"full_refresh": "true"}) is None


class TestDbtMetaTags:
    """Covers dbt ``tags`` (source DBT) and ``meta`` (source DBT_META) -> TagsRunFacet."""

    def test_none_when_empty(self, dbt_artifact_processor):
        assert dbt_artifact_processor._build_tags_run_facet(None, None) is None
        assert dbt_artifact_processor._build_tags_run_facet([], {}) is None

    def test_plain_tags_keep_dbt_source(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._build_tags_run_facet(["pii", "core"], None)
        assert [(t.key, t.value, t.source) for t in facet.tags] == [
            ("pii", "true", "DBT"),
            ("core", "true", "DBT"),
        ]

    def test_meta_becomes_dbt_meta_tags(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._build_tags_run_facet(
            None, {"owner": "data-team", "pii": False, "tier": "gold", "freshness_h": 24}
        )
        assert [(t.key, t.value, t.source) for t in facet.tags] == [
            ("owner", "data-team", "DBT_META"),
            ("pii", "false", "DBT_META"),
            ("tier", "gold", "DBT_META"),
            ("freshness_h", "24", "DBT_META"),
        ]

    def test_nested_meta_value_is_json(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._build_tags_run_facet(None, {"sla": {"freshness_hours": 24}})
        assert facet.tags[0].key == "sla"
        assert facet.tags[0].value == '{"freshness_hours": 24}'
        assert facet.tags[0].source == "DBT_META"

    def test_tags_and_meta_combined(self, dbt_artifact_processor):
        facet = dbt_artifact_processor._build_tags_run_facet(["core"], {"tier": "gold"})
        assert [(t.key, t.source) for t in facet.tags] == [("core", "DBT"), ("tier", "DBT_META")]


class TestModelRunStatus:
    """Model runs reported as ``warn`` emit COMPLETE, matching the structured-logs path.

    Regression: dbt v2 reports an unchanged Snowflake dynamic table (a no-op with
    adapter code ``skip``) as ``warn``, which ``to_openlineage_events`` rejected with
    ValueError."""

    @pytest.fixture
    def processor(self):
        """Processor configured for a ``dbt run`` against Snowflake."""
        p = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="ns",
        )
        p.manifest_version = 12
        p.command = "run"
        p.dataset_namespace = "snowflake://acct"
        p.dbt_run_run_facet = MagicMock(return_value={})
        return p

    @staticmethod
    def _ctx(status):
        """Run context with one model whose run result has the given status."""
        manifest = {
            "nodes": {
                "model.project.my_model": {
                    "database": "DB",
                    "schema": "SCH",
                    "alias": "my_model",
                    "unique_id": "model.project.my_model",
                    "resource_type": "model",
                    "columns": {},
                },
            },
            "sources": {},
            "exposures": {},
            "parent_map": {"model.project.my_model": []},
        }
        run_results = {
            "results": [
                {
                    "unique_id": "model.project.my_model",
                    "status": status,
                    "timing": [],
                    "adapter_response": {"code": "skip", "rows_affected": -1},
                }
            ]
        }
        return DbtRunContext(manifest=manifest, run_results=run_results, catalog={})

    @pytest.mark.parametrize("status", ["success", "warn"])
    def test_succeeded_model_emits_complete(self, processor, status):
        """``success`` and ``warn`` both emit START and COMPLETE, with no FAIL."""
        context = self._ctx(status)
        processor.manifest = context.manifest
        events = processor.parse_execution(context, context.manifest["nodes"])

        assert len(events.starts) == 1
        assert len(events.completes) == 1
        assert not events.fails

    def test_error_model_emits_fail(self, processor):
        """``error`` still emits FAIL, so the warn mapping does not hide real failures."""
        context = self._ctx("error")
        processor.manifest = context.manifest
        events = processor.parse_execution(context, context.manifest["nodes"])

        assert len(events.fails) == 1
        assert not events.completes

    def test_partial_success_model_emits_fail(self, processor):
        """A microbatch model where only some batches worked is "partial success" in
        run_results.json (dbt 1.9+). dbt exits 1 for it, so it is a FAIL, not a ValueError."""
        context = self._ctx("partial success")
        processor.manifest = context.manifest
        events = processor.parse_execution(context, context.manifest["nodes"])

        assert len(events.starts) == 1
        assert len(events.fails) == 1
        assert not events.completes


class TestFailedNodeErrorMessage:
    """FAIL events carry dbt's error text in an errorMessage run facet, as the structured-logs path does."""

    @pytest.fixture
    def processor(self):
        p = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="ns",
        )
        p.manifest_version = 12
        p.command = "run"
        p.dataset_namespace = "snowflake://acct"
        p.dbt_run_run_facet = MagicMock(return_value={})
        return p

    @staticmethod
    def _manifest():
        return {
            "nodes": {
                "model.project.my_model": {
                    "database": "DB",
                    "schema": "SCH",
                    "alias": "my_model",
                    "unique_id": "model.project.my_model",
                    "resource_type": "model",
                    "columns": {},
                },
                "test.project.my_singular_test": {
                    "database": "DB",
                    "schema": "SCH",
                    "alias": "my_singular_test",
                    "name": "my_singular_test",
                    "unique_id": "test.project.my_singular_test",
                    "resource_type": "test",
                    "config": {"severity": "error"},
                },
            },
            "sources": {},
            "exposures": {},
            "parent_map": {
                "model.project.my_model": [],
                "test.project.my_singular_test": ["model.project.my_model"],
            },
        }

    @staticmethod
    def _result(unique_id, status, message):
        return {
            "unique_id": unique_id,
            "status": status,
            "message": message,
            "failures": 2 if status == "fail" else 0,
            "timing": [],
            "adapter_response": {"code": "skip", "rows_affected": -1},
        }

    def _context(self, *results):
        return DbtRunContext(manifest=self._manifest(), run_results={"results": list(results)}, catalog={})

    def test_failed_model_fail_event_has_error_message(self, processor):
        context = self._context(self._result("model.project.my_model", "error", "Database Error: boom"))
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        facet = events.fails[0].run.facets["errorMessage"]
        assert facet.message == "Database Error: boom"
        assert facet.programmingLanguage == "sql"

    def test_error_message_is_not_added_to_the_start_event(self, processor):
        context = self._context(self._result("model.project.my_model", "error", "Database Error: boom"))
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        assert "errorMessage" not in events.starts[0].run.facets
        assert events.starts[0].run is not events.fails[0].run
        assert events.starts[0].run.runId == events.fails[0].run.runId

    def test_failed_model_without_message_has_no_error_message_facet(self, processor):
        context = self._context(self._result("model.project.my_model", "error", None))
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        assert "errorMessage" not in events.fails[0].run.facets

    def test_succeeded_model_has_no_error_message_facet(self, processor):
        context = self._context(self._result("model.project.my_model", "success", "CREATE VIEW"))
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        assert "errorMessage" not in events.completes[0].run.facets

    def test_failed_singular_test_fail_event_has_error_message(self, processor):
        processor.command = "test"
        context = self._context(
            self._result("test.project.my_singular_test", "fail", "Got 2 results, configured to fail if != 0")
        )
        processor.manifest = context.manifest

        events = processor.parse_test(context, context.manifest["nodes"])

        # the model-level aggregate FAIL is a separate event, only the per-test one has the message
        fail = next(e for e in events.fails if e.job.name == "test.project.my_singular_test")
        assert fail.run.facets["errorMessage"].message == "Got 2 results, configured to fail if != 0"
        start = next(e for e in events.starts if e.run.runId == fail.run.runId)
        assert "errorMessage" not in start.run.facets


class TestEventsGetOwnRunAndJob:
    """The client adds facets to event.run and event.job in place during emit(), so START and
    COMPLETE/FAIL must not share Run, Job or their facets dicts (same bug as apache/airflow#73655)."""

    @pytest.fixture
    def processor(self):
        return DbtArtifactProcessor(producer="https://example.com/producer", job_namespace="ns")

    @staticmethod
    def _run_and_job():
        run = Run(
            runId=str(generate_new_uuid()),
            facets={"dbt_version": DbtVersionRunFacet(version="1.11.0")},
        )
        job = Job(namespace="ns", name="db.sch.my_model", facets={"tags": tags_job.TagsJobFacet(tags=[])})
        return run, job

    @pytest.mark.parametrize(
        "status, error_message",
        [("success", None), ("error", "Database Error: boom"), ("error", None)],
    )
    def test_start_and_end_events_do_not_share_run_or_job(self, processor, status, error_message):
        run, job = self._run_and_job()

        result = processor._to_openlineage_events(
            status, "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", run, job, [], None, error_message
        )
        start, end = result.start, result.complete or result.fail

        assert start.run is not end.run
        assert start.job is not end.job
        assert start.run.facets is not end.run.facets
        assert start.job.facets is not end.job.facets
        assert start.run.runId == end.run.runId == run.runId
        assert (start.job.namespace, start.job.name) == (end.job.namespace, end.job.name)
        assert start.run.facets["dbt_version"] == run.facets["dbt_version"]
        assert end.job.facets["tags"] == job.facets["tags"]

    @pytest.mark.parametrize("status", ["success", "error"])
    def test_facets_added_to_start_do_not_leak_into_end(self, processor, status):
        run, job = self._run_and_job()

        result = processor._to_openlineage_events(
            status, "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", run, job, [], None, "boom"
        )
        start, end = result.start, result.complete or result.fail
        # what the client does while emitting START
        start.run.facets["environmentVariables"] = MagicMock()
        start.job.facets["sourceCodeLocation"] = MagicMock()

        assert "environmentVariables" not in end.run.facets
        assert "sourceCodeLocation" not in end.job.facets
        assert "environmentVariables" not in run.facets
        assert "sourceCodeLocation" not in job.facets

    @pytest.mark.parametrize("status", ["success", "error"])
    def test_client_changes_to_start_do_not_touch_end(self, processor, status, monkeypatch):
        """What OpenLineageClient does to START in emit() must not show up on COMPLETE/FAIL.

        The client rewrites an existing tags facet in place (run and job) and sets the environment
        variables and source code location facets. This runs the same client methods on START."""
        monkeypatch.setenv("FOO", "1")
        client = OpenLineageClient(
            config={
                "transport": {"type": "noop"},
                "tags": {"run": {"team": "data"}, "job": {"owner": "me"}},
                "facets": {
                    "environment_variables": ["FOO"],
                    "source_code_location": {"repo_url": "https://github.com/o/r", "version": "abc"},
                },
            }
        )
        run = Run(
            runId=str(generate_new_uuid()),
            facets={
                "tags": tags_run.TagsRunFacet(tags=[tags_run.TagsRunFacetFields("dbt", "core", "DBT")]),
                "environmentVariables": environment_variables_run.EnvironmentVariablesRunFacet(
                    environmentVariables=[environment_variables_run.EnvironmentVariable("FOO", "from dbt")]
                ),
            },
        )
        job = Job(
            namespace="ns",
            name="db.sch.my_model",
            facets={
                "tags": tags_job.TagsJobFacet(tags=[tags_job.TagsJobFacetFields("dbt", "core", "DBT")]),
                "sourceCodeLocation": source_code_location_job.SourceCodeLocationJobFacet(
                    type="git", url="https://example.com/from-dbt"
                ),
            },
        )
        result = processor._to_openlineage_events(
            status, "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", run, job, [], None, "boom"
        )
        start, end = result.start, result.complete or result.fail
        end_run_before = copy.deepcopy(end.run.facets)
        end_job_before = copy.deepcopy(end.job.facets)

        for step in (
            client.add_environment_facets,
            client.update_event_tags_facets,
            client.add_source_code_location_facet,
        ):
            step(start)

        # the client really did change START ...
        assert {t.key for t in start.run.facets["tags"].tags} == {"dbt", "team", "openlineage_client_version"}
        assert {t.key for t in start.job.facets["tags"].tags} == {"owner", "dbt"}
        # ... and nothing of it reached the other event, or the facets it was made from
        assert end.run.facets == end_run_before
        assert end.job.facets == end_job_before
        assert {t.key for t in end.run.facets["tags"].tags} == {"dbt"}
        assert {t.key for t in end.job.facets["tags"].tags} == {"dbt"}
        assert {t.key for t in run.facets["tags"].tags} == {"dbt"}
        assert {t.key for t in job.facets["tags"].tags} == {"dbt"}

    def test_error_message_only_on_fail_event(self, processor):
        run, job = self._run_and_job()

        result = processor._to_openlineage_events(
            "error", "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", run, job, [], None, "boom"
        )

        assert result.fail.run.facets["errorMessage"].message == "boom"
        assert "errorMessage" not in result.start.run.facets
        assert "errorMessage" not in run.facets


def test_parse_keeps_run_results_even_for_unsupported_command():
    """parse() keeps the loaded run_results.json, so dbt-ol can work out the exit code from the
    same file the events came from, without reading it again."""
    run_results = {"metadata": {}, "args": {"which": "compile"}, "results": [{"status": "error"}]}
    processor = DbtArtifactProcessor(producer="https://example.com/producer", job_namespace="ns")
    manifest = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {},
    }
    processor.get_dbt_metadata = MagicMock(return_value=(manifest, run_results, {}, None))
    processor.extract_adapter_type = MagicMock()
    processor.extract_dataset_namespace = MagicMock()

    with pytest.raises(UnsupportedDbtCommand):
        processor.parse()

    assert processor.run_results is run_results


@pytest.mark.parametrize(
    "command_line, expected",
    [
        (["dbt", "run", "--select", "orders"], "run"),
        (["dbt", "build"], "build"),
        # an option's value that happens to be a command name isn't the command
        (["dbt", "debug", "--log-path", "run"], None),
        (["dbt", "docs", "generate", "--select", "test"], None),
        (["dbt", "run-operation", "build", "--args", "{}"], None),
        # options before the command, with and without a value
        (["dbt", "--log-path", "logs", "run"], "run"),
        (["dbt", "--log-path=logs", "test"], "test"),
        (["dbt", "--debug", "seed"], "seed"),
        (["dbt", "--target", "prod", "--debug", "snapshot"], "snapshot"),
        # the value of an option that takes one, even when it's a command name
        (["dbt", "--target", "freshness", "run"], "run"),
        (["dbt", "-t", "freshness", "run"], "run"),
        (["dbt", "--log-path", "freshness", "run"], "run"),
        (["dbt", "--log-level", "debug", "run"], "run"),
        (["dbt", "--log-level-file", "debug", "test"], "test"),
        (["dbt", "--log-format", "debug", "build"], "build"),
        (["dbt", "--log-format-file", "debug", "source", "freshness"], "source freshness"),
        (["dbt", "--profile", "source", "test"], "test"),
        (["dbt", "--log-path", "-h", "run"], "run"),
        (["dbt", "--log-path", "--profile", "run"], "run"),
        (["dbt", "run", "--log-path", "--help"], "run"),
        (["dbt", "--log-path", "-h", "run", "--help"], None),
        (["dbt", "--debug", "-h", "run"], None),
        (["dbt", "deps"], None),
        (["dbt", "--version"], None),
        (["dbt"], None),
        (["dbt", "source", "freshness", "--select", "source:raw"], "source freshness"),
        (["dbt", "freshness"], "freshness"),
        (["dbt", "source"], None),
    ],
)
def test_get_dbt_command_takes_the_subcommand_not_option_values(command_line, expected):
    assert get_dbt_command(command_line) == expected


@pytest.mark.parametrize(
    "command_line, expected",
    [
        (["dbt", "source", "freshness"], True),
        (["dbt", "source", "freshness", "--select", "source:raw"], True),
        (["dbt", "freshness"], True),
        (["dbt", "--debug", "source", "freshness"], True),
        (["dbt", "--target", "prod", "source", "freshness"], True),
        (["dbt", "--log-path", "logs", "freshness"], True),
        (["dbt", "source"], False),
        (["dbt", "run", "--select", "freshness"], False),
        (["dbt", "debug", "--log-path", "freshness"], False),
        (["dbt", "--target", "freshness", "run"], False),
        (["dbt", "--log-path", "freshness", "run"], False),
        (["dbt"], False),
    ],
)
def test_is_freshness_command(command_line, expected):
    assert is_freshness_command(command_line) is expected


@pytest.mark.parametrize(
    "status, test_status, severity",
    [
        ("pass", "pass", None),
        ("warn", "fail", "warn"),
        ("error", "fail", "error"),
        ("runtime error", "error", None),
        (None, "error", None),
    ],
)
def test_source_freshness_test_status(status, test_status, severity):
    test = source_freshness_test("source.shop.raw.orders", {}, status, None)

    assert (test.status, test.severity) == (test_status, severity)


@pytest.mark.parametrize(
    "source",
    [
        {"loaded_at_query": "select max(loaded_at) from raw.orders"},
        {"config": {"loaded_at_query": "select max(loaded_at) from raw.orders"}},
    ],
    ids=["top-level", "config"],
)
def test_source_freshness_test_records_a_loaded_at_query(source):
    source = {**source, "freshness": {"warn_after": {"count": 1, "period": "hour"}}}

    test = source_freshness_test("source.shop.raw.orders", source, "pass", 0)

    assert test.params == {
        "warn_after": {"count": 1, "period": "hour"},
        "loaded_at_query": "select max(loaded_at) from raw.orders",
    }


@pytest.mark.parametrize(
    "version,expected", [("1.10.15", "legacy"), ("1.11.0", "engine"), ("1.12.6", "engine")]
)
def test_project_directory_environment_precedence(monkeypatch, tmp_path, version, expected):
    """Explicit flags win over environment variables; known versions select the supported variable."""
    from openlineage.common.provider.dbt.utils import get_dbt_project_dir

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DBT_PROJECT_DIR", "legacy")
    monkeypatch.setenv("DBT_ENGINE_PROJECT_DIR", "engine")
    assert get_dbt_project_dir(["run"], engine=(1, version)) == str(tmp_path / expected)
    assert get_dbt_project_dir(["run", "--project-dir", "explicit"]) == str(tmp_path / "explicit")
    assert get_dbt_project_dir(["run", "--project-dir=explicit"]) == str(tmp_path / "explicit")


def test_project_directory_parent_discovery_and_explicit_invalid_path(monkeypatch, tmp_path):
    """Find the nearest project without silently replacing an explicitly selected invalid directory."""
    from openlineage.common.provider.dbt.utils import get_dbt_project_dir

    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    monkeypatch.delenv("DBT_ENGINE_PROJECT_DIR", raising=False)
    (tmp_path / "dbt_project.yml").write_text("name: outer")
    project = tmp_path / "analytics"
    project.mkdir()
    (project / "dbt_project.yml").write_text("name: inner")
    models = project / "models"
    models.mkdir()
    monkeypatch.chdir(models)
    assert get_dbt_project_dir(["run"]) == str(project)
    assert get_dbt_project_dir(["run", "--project-dir", "missing"]) == str(models / "missing")
    monkeypatch.setenv("DBT_PROJECT_DIR", "also-missing")
    assert get_dbt_project_dir(["run"]) == str(models / "also-missing")


def test_project_directory_without_project_uses_current_directory(monkeypatch, tmp_path):
    """Keep the current directory when no project selection or parent project exists."""
    from openlineage.common.provider.dbt.utils import get_dbt_project_dir

    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    monkeypatch.delenv("DBT_ENGINE_PROJECT_DIR", raising=False)
    monkeypatch.chdir(tmp_path)
    assert get_dbt_project_dir(["run"]) == str(tmp_path)


def test_log_path_uses_selected_project(monkeypatch, tmp_path):
    """Default logs belong to the project selected through the environment."""
    from openlineage.common.provider.dbt.utils import get_dbt_log_path

    monkeypatch.delenv("DBT_ENGINE_PROJECT_DIR", raising=False)
    monkeypatch.delenv("DBT_LOG_PATH", raising=False)
    monkeypatch.setenv("DBT_PROJECT_DIR", str(tmp_path / "analytics"))
    monkeypatch.setattr("openlineage.common.provider.dbt.utils.generate_random_log_file_name", lambda: "logs")
    assert get_dbt_log_path(["run"]) == str(tmp_path / "analytics" / "logs" / "dbt.log")


@pytest.mark.parametrize("source", ["flag", "legacy", "engine"])
def test_project_directory_expands_home_before_resolving(monkeypatch, tmp_path, source):
    """Literal home-directory shortcuts resolve correctly for flags and both environment variables."""
    from openlineage.common.provider.dbt.utils import get_dbt_log_path, get_dbt_project_dir

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    monkeypatch.delenv("DBT_ENGINE_PROJECT_DIR", raising=False)
    monkeypatch.delenv("DBT_LOG_PATH", raising=False)
    command = ["run"]
    if source == "flag":
        command.append("--project-dir=~/analytics")
    else:
        variable = "DBT_PROJECT_DIR" if source == "legacy" else "DBT_ENGINE_PROJECT_DIR"
        monkeypatch.setenv(variable, "~/analytics")
    directory = get_dbt_project_dir(command, engine=(1, "1.11.0"))
    assert directory == str(tmp_path / "analytics")
    monkeypatch.setattr("openlineage.common.provider.dbt.utils.generate_random_log_file_name", lambda: "logs")
    assert get_dbt_log_path(command, project_dir=directory) == str(tmp_path / "analytics/logs/dbt.log")


@pytest.mark.parametrize("legacy,expected", [(None, "engine"), ("legacy", "legacy")])
def test_unknown_engine_project_directory_fallback(monkeypatch, tmp_path, legacy, expected):
    """An unknown engine honors the newer variable only when the legacy variable is absent."""
    from openlineage.common.provider.dbt.utils import get_dbt_project_dir

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    if legacy:
        monkeypatch.setenv("DBT_PROJECT_DIR", legacy)
    monkeypatch.setenv("DBT_ENGINE_PROJECT_DIR", "engine")
    assert get_dbt_project_dir(["send-events"]) == str(tmp_path / expected)


def _test_on(model, attached_node: str | None = None) -> dict:
    """A generic test node with the given ``model`` argument."""
    return {
        "name": "t",
        "test_metadata": {"name": "relationships", "kwargs": {"model": model}},
        "attached_node": attached_node,
    }


def _on_source(source: str, table: str) -> str:
    """The ``model`` argument dbt renders for a test on a source."""
    return f"{{{{ get_where_subquery(source('{source}', '{table}')) }}}}"


CUSTOMERS_SRC = "source.project.raw.customers"
ORDERS_SRC = "source.project.raw.orders"
ORDERS_MODEL = "model.project.orders"
CUSTOMERS_MODEL = "model.project.customers"

# (test node, parent_map entry or None, nodes it checks). Source-lookup rows list the tested source first,
# so the last-parent fallback can't pass them.
TESTED_NODE_CASES = [
    pytest.param(
        _test_on(_on_source("raw", "customers"), attached_node=ORDERS_MODEL),
        [ORDERS_MODEL, CUSTOMERS_SRC],
        [ORDERS_MODEL],
        id="attached_node wins over the source call",
    ),
    pytest.param(
        _test_on(_on_source("raw", "customers"), attached_node="function.project.f"),
        [CUSTOMERS_SRC, ORDERS_SRC],
        [],
        id="attached_node that is not a dataset checks none",
    ),
    pytest.param(
        _test_on(_on_source("raw", "customers")),
        [CUSTOMERS_SRC, ORDERS_SRC],
        [CUSTOMERS_SRC],
        id="test on a source lands on it, not on the source it references",
    ),
    pytest.param(
        _test_on('{{ get_where_subquery(source( "raw" ,"customers" )) }}'),
        [CUSTOMERS_SRC, ORDERS_SRC],
        [CUSTOMERS_SRC],
        id="source call with double quotes and spaces",
    ),
    pytest.param(
        _test_on(_on_source("raw", "customers")),
        [CUSTOMERS_SRC, "source.project.xraw.customers"],
        [CUSTOMERS_SRC],
        id="source whose id ends like another source's",
    ),
    pytest.param(
        _test_on(_on_source("a", "b.c")),
        ["source.project.a.b.c", "source.project.b.c"],
        ["source.project.a.b.c"],
        id="dotted table name",
    ),
    pytest.param(
        _test_on(_on_source("b", "c")),
        ["source.project.b.c", "source.project.x.b.c"],
        ["source.project.b.c"],
        id="source not mistaken for one with a dotted table name",
    ),
    pytest.param(
        _test_on(_on_source("other", "customers")),
        [CUSTOMERS_SRC, ORDERS_SRC],
        [ORDERS_SRC],
        id="source not among parents falls back to last parent",
    ),
    pytest.param(
        _test_on(_on_source("raw", "customers")),
        ["source.a.raw.customers", "source.b.raw.customers", "source.b.raw.orders"],
        ["source.b.raw.orders"],
        id="source in two packages falls back to last parent",
    ),
    pytest.param(
        _test_on("{{ get_where_subquery(ref('orders')) }}"),
        [ORDERS_MODEL, CUSTOMERS_MODEL],
        [CUSTOMERS_MODEL],
        id="manifest before v10 without attached_node falls back to last parent",
    ),
    pytest.param(
        {"name": "t", "test_metadata": {"name": "custom"}},
        [CUSTOMERS_SRC, ORDERS_SRC],
        [ORDERS_SRC],
        id="no kwargs falls back to last parent",
    ),
    pytest.param(
        _test_on({"source": "raw"}),
        [CUSTOMERS_SRC, ORDERS_SRC],
        [ORDERS_SRC],
        id="non-string model argument falls back to last parent",
    ),
    pytest.param(
        _test_on(_on_source("raw", "customers")),
        [CUSTOMERS_SRC, "function.project.f"],
        [CUSTOMERS_SRC],
        id="non-testable parents are ignored",
    ),
    pytest.param(
        {"name": "t"},
        ["function.project.f", ORDERS_MODEL, CUSTOMERS_SRC],
        [ORDERS_MODEL, CUSTOMERS_SRC],
        id="singular test checks every model and source it reads",
    ),
    pytest.param({"name": "t"}, [], [], id="singular test that reads nothing"),
    pytest.param(_test_on(_on_source("raw", "customers")), None, [], id="test missing from parent_map"),
]


class TestTestedNodes:
    """Artifact and live mode pick the nodes a data test checks the same way."""

    TEST_ID = "test.project.t"

    @pytest.fixture
    def live_processor(self):
        processor = DbtStructuredLogsProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="dbt-test-namespace",
            project_dir=os.path.join(os.path.dirname(__file__), "structured_logs"),
            target="postgres",
            dbt_command_line=["dbt", "test"],
        )
        processor.adapter_type = Adapter.POSTGRES
        processor.dataset_namespace = "postgres://host:5432"
        return processor

    def _live_manifest(self, test_node: dict, parents: list[str] | None) -> tuple[dict, dict[str, str]]:
        """A manifest with the test and its parents, and each parent's dataset name."""
        nodes, sources, names = {self.TEST_ID: test_node}, {}, {}
        for uid in parents or []:
            resource_type, package, name = uid.split(".", 2)
            if resource_type == "source":
                source_name, table = name.split(".", 1)
                schema = f"{package}_{source_name}"
                sources[uid] = {"database": "db", "schema": schema, "identifier": table, "columns": {}}
                names[uid] = f"db.{schema}.{table}"
            elif resource_type != "function":  # functions are not in nodes
                nodes[uid] = {"database": "db", "schema": "sch", "alias": name, "columns": {}}
                names[uid] = f"db.sch.{name}"
        parent_map = {} if parents is None else {self.TEST_ID: parents}
        return {"nodes": nodes, "sources": sources, "parent_map": parent_map}, names

    @pytest.mark.parametrize("test_node, parents, expected", TESTED_NODE_CASES)
    def test_artifact_mode(self, test_node, parents, expected):
        parent_map = {} if parents is None else {self.TEST_ID: parents}

        assert DbtArtifactProcessor._tested_node_ids(self.TEST_ID, test_node, parent_map) == expected

    @pytest.mark.parametrize("test_node, parents, expected", TESTED_NODE_CASES)
    def test_live_mode(self, live_processor, test_node, parents, expected):
        live_processor._compiled_manifest, names = self._live_manifest(test_node, parents)

        datasets = live_processor._get_attached_datasets(self.TEST_ID)

        assert [d.name for d in datasets] == [names[uid] for uid in expected]

    @pytest.mark.parametrize(
        "missing, expected",
        [(TEST_ID, None), (CUSTOMERS_SRC, ["db.project_raw.orders"])],
        ids=["test not in manifest", "a parent not in manifest is skipped"],
    )
    def test_live_mode_manifest_missing_a_node(self, live_processor, missing, expected):
        # the missing node gets an extraction error
        manifest, _ = self._live_manifest({"name": "t"}, [CUSTOMERS_SRC, ORDERS_SRC])
        manifest["nodes"].pop(missing, None)
        manifest["sources"].pop(missing, None)
        live_processor._compiled_manifest = manifest

        datasets = live_processor._get_attached_datasets(self.TEST_ID)

        assert (None if datasets is None else [d.name for d in datasets]) == expected
        assert list(live_processor._extraction_errors) == [missing]

    def test_live_mode_manifest_without_parent_map(self, live_processor):
        manifest, names = self._live_manifest(_test_on("ref('orders')", ORDERS_MODEL), [ORDERS_MODEL])
        del manifest["parent_map"]
        live_processor._compiled_manifest = manifest

        datasets = live_processor._get_attached_datasets(self.TEST_ID)

        assert [d.name for d in datasets] == [names[ORDERS_MODEL]]
        assert not live_processor._extraction_errors


class TestDataTestFacetFields:
    """The dataQualityAssertions and test facets carry every field dbt has for a data test."""

    @pytest.fixture
    def processor(self):
        p = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="ns",
        )
        p.manifest_version = 12
        p.command = "build"
        p.dataset_namespace = "postgres://host:5432"
        p.dbt_run_run_facet = MagicMock(return_value={})
        return p

    @staticmethod
    def _resource(unique_id: str, alias: str) -> dict:
        return {"database": "db", "schema": "sch", "alias": alias, "unique_id": unique_id, "columns": {}}

    def _context(
        self, tests: dict, results: list, parent_map: dict, sources: dict | None = None
    ) -> tuple[DbtRunContext, dict]:
        manifest = {
            "nodes": {
                "model.project.orders": self._resource("model.project.orders", "orders"),
                "model.project.customers": self._resource("model.project.customers", "customers"),
                "seed.project.raw_payments": self._resource("seed.project.raw_payments", "raw_payments"),
                "snapshot.project.orders_snap": self._resource("snapshot.project.orders_snap", "orders_snap"),
                **tests,
            },
            "sources": sources or {},
            "parent_map": parent_map,
        }
        return DbtRunContext(manifest=manifest, run_results={"results": results}, catalog=None), tests

    def test_generic_assertion_has_description_content_and_params(self, processor):
        tests = {
            "test.project.accepted_values_orders_status": {
                "name": "accepted_values_orders_status",
                "description": "Only known order statuses.",
                "compiled_code": "select status from orders where status not in ('placed', 'shipped')",
                "test_metadata": {
                    "name": "accepted_values",
                    "kwargs": {
                        "column_name": "status",
                        "values": ["placed", "shipped"],
                        "model": "{{ get_where_subquery(ref('orders')) }}",
                    },
                },
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            }
        }
        results = [
            {"unique_id": "test.project.accepted_values_orders_status", "status": "pass", "failures": 0}
        ]
        ctx, nodes = self._context(
            tests, results, {"test.project.accepted_values_orders_status": ["model.project.orders"]}
        )

        assertion = processor.parse_assertions(ctx, nodes)["model.project.orders"][0]

        assert assertion.assertion == "accepted_values"
        assert assertion.name == "accepted_values_orders_status"
        assert assertion.description == "Only known order statuses."
        assert assertion.content == "select status from orders where status not in ('placed', 'shipped')"
        assert assertion.contentType == "sql"
        assert assertion.params == {"column_name": "status", "values": ["placed", "shipped"]}

    def test_new_assertion_fields_are_only_in_facets(self, processor):
        # inputFacets is kept for compatibility and will be dropped, so it gets only the fields it had.
        tests = {
            "test.project.accepted_values_orders_status": {
                "name": "accepted_values_orders_status",
                "description": "Only known order statuses.",
                "compiled_code": "select status from orders where status not in ('placed')",
                "test_metadata": {
                    "name": "accepted_values",
                    "kwargs": {"column_name": "status", "values": ["placed"], "model": "ref('orders')"},
                },
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            }
        }
        results = [
            {"unique_id": "test.project.accepted_values_orders_status", "status": "fail", "failures": 2}
        ]
        ctx, nodes = self._context(
            tests, results, {"test.project.accepted_values_orders_status": ["model.project.orders"]}
        )

        (dataset,) = processor.parse_test(ctx, nodes).fails[0].inputs

        (full,) = dataset.facets["dataQualityAssertions"].assertions
        assert full.content == "select status from orders where status not in ('placed')"
        assert full.params == {"column_name": "status", "values": ["placed"]}
        assert full.description == "Only known order statuses."
        (legacy,) = dataset.inputFacets["dataQualityAssertions"].assertions
        assert (legacy.assertion, legacy.name, legacy.success, legacy.column) == (
            "accepted_values",
            "accepted_values_orders_status",
            False,
            "status",
        )
        assert (legacy.severity, legacy.expected, legacy.actual) == ("error", "0", "2")
        assert (legacy.content, legacy.contentType, legacy.description) == (None, None, None)
        assert not legacy.params

    def test_compiled_code_from_run_results_wins(self, processor):
        tests = {
            "test.project.t": {"name": "t", "raw_code": "select 1 from {{ ref('orders') }}", "config": {}},
        }
        results = [{"unique_id": "test.project.t", "status": "pass", "compiled_code": "select 1 from orders"}]
        ctx, nodes = self._context(tests, results, {"test.project.t": ["model.project.orders"]})

        assertion = processor.parse_assertions(ctx, nodes)["model.project.orders"][0]

        assert assertion.content == "select 1 from orders"
        assert assertion.params == {}
        assert assertion.description is None

    def test_assertion_without_code_has_no_content_type(self, processor):
        tests = {"test.project.t": {"name": "t", "config": {}}}
        results = [{"unique_id": "test.project.t", "status": "pass"}]
        ctx, nodes = self._context(tests, results, {"test.project.t": ["model.project.orders"]})

        assertion = processor.parse_assertions(ctx, nodes)["model.project.orders"][0]

        assert assertion.content is None
        assert assertion.contentType is None

    def test_relationships_test_attaches_to_tested_model(self, processor):
        # parent_map lists the tested model first, so the last parent is the referenced one.
        tests = {
            "test.project.relationships_orders_customer_id": {
                "name": "relationships_orders_customer_id",
                "test_metadata": {
                    "name": "relationships",
                    "kwargs": {"column_name": "customer_id", "to": "ref('customers')", "field": "id"},
                },
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            }
        }
        results = [{"unique_id": "test.project.relationships_orders_customer_id", "status": "pass"}]
        ctx, nodes = self._context(
            tests,
            results,
            {
                "test.project.relationships_orders_customer_id": [
                    "model.project.orders",
                    "model.project.customers",
                ]
            },
        )

        assertions = processor.parse_assertions(ctx, nodes)

        assert [a.name for a in assertions["model.project.orders"]] == ["relationships_orders_customer_id"]
        assert assertions["model.project.customers"] == []

    def test_generic_test_on_source_is_emitted_for_tested_source_only(self, processor):
        test_id = "test.project.source_relationships_raw_customers_id"
        tests = {
            test_id: {
                "name": "source_relationships_raw_customers_id",
                "test_metadata": {
                    "name": "relationships",
                    "kwargs": {
                        "column_name": "id",
                        "to": "source('raw', 'orders')",
                        "field": "customer_id",
                        "model": "{{ get_where_subquery(source('raw', 'customers')) }}",
                    },
                },
                "attached_node": None,
                "config": {},
            }
        }
        sources = {
            uid: {"database": "db", "schema": "raw", "identifier": uid.split(".")[-1], "unique_id": uid}
            for uid in ("source.project.raw.customers", "source.project.raw.orders")
        }
        results = [{"unique_id": test_id, "status": "pass", "failures": 0}]
        ctx, nodes = self._context(tests, results, {test_id: sorted(sources)}, sources=sources)

        events = processor.parse_test(ctx, nodes)

        assert [d.name for e in events.completes for d in e.inputs] == ["db.raw.customers"]

    def test_singular_test_is_reported_on_every_model_it_reads(self, processor):
        # as in live mode: a singular test checks all the models it reads, not only the last one
        tests = {"test.project.assert_orders_match_customers": {"name": "assert_orders_match_customers"}}
        results = [
            {"unique_id": "test.project.assert_orders_match_customers", "status": "fail", "failures": 1}
        ]
        ctx, nodes = self._context(
            tests,
            results,
            {
                "test.project.assert_orders_match_customers": [
                    "model.project.orders",
                    "model.project.customers",
                ]
            },
        )

        events = processor.parse_test(ctx, nodes)

        per_model = {e.job.name: e.inputs[0] for e in events.fails if e.job.name.endswith(".build.test")}
        assert sorted(per_model) == [
            "db.sch.project.customers.build.test",
            "db.sch.project.orders.build.test",
        ]
        for dataset in per_model.values():
            (assertion,) = dataset.facets["dataQualityAssertions"].assertions
            assert assertion.name == "assert_orders_match_customers"

    def test_test_that_reads_no_model_is_skipped_with_a_short_warning(self, processor, caplog):
        tests = {
            "test.project.assert_constant": {"name": "assert_constant", "raw_code": "select 1 where false"}
        }
        results = [{"unique_id": "test.project.assert_constant", "status": "pass", "failures": 0}]
        ctx, nodes = self._context(tests, results, {"test.project.assert_constant": []})

        assertions = processor.parse_assertions(ctx, nodes)

        assert dict(assertions) == {}
        assert (
            "Data test test.project.assert_constant checks no model, source, seed or snapshot" in caplog.text
        )
        assert "select 1 where false" not in caplog.text
        # the result is still reported in the test's own run facet
        (event,) = processor.parse_test(ctx, nodes).completes
        assert event.run.facets["test"].tests[0].name == "assert_constant"

    @pytest.mark.parametrize(
        "tested_id, expected_job",
        [
            ("seed.project.raw_payments", "db.sch.project.raw_payments.build.test"),
            ("snapshot.project.orders_snap", "db.sch.project.orders_snap.build.test"),
        ],
    )
    def test_seed_and_snapshot_tests_are_emitted(self, processor, tested_id, expected_job):
        tests = {
            "test.project.not_null_id": {
                "name": "not_null_id",
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": tested_id,
                "config": {"severity": "ERROR"},
            }
        }
        results = [{"unique_id": "test.project.not_null_id", "status": "pass", "failures": 0}]
        ctx, nodes = self._context(tests, results, {"test.project.not_null_id": [tested_id]})

        events = processor.parse_test(ctx, nodes)

        assert [e.job.name for e in events.completes] == [expected_job]
        (dataset,) = events.completes[0].inputs
        assert dataset.name == f"db.sch.{tested_id.split('.')[-1]}"
        assert [a.name for a in dataset.inputFacets["dataQualityAssertions"].assertions] == ["not_null_id"]

    def test_skipped_tests_are_reported_as_skip_and_abort(self, processor):
        tests = {
            "test.project.not_null_orders_id": {
                "name": "not_null_orders_id",
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            },
            "test.project.assert_orders": {"name": "assert_orders", "config": {"severity": "ERROR"}},
        }
        results = [
            {"unique_id": "test.project.not_null_orders_id", "status": "skipped"},
            {"unique_id": "test.project.assert_orders", "status": "skipped"},
        ]
        ctx, nodes = self._context(
            tests,
            results,
            {
                "test.project.not_null_orders_id": ["model.project.orders"],
                "test.project.assert_orders": ["model.project.orders"],
            },
        )

        assertions = processor.parse_assertions(ctx, nodes)["model.project.orders"]
        assert [(a.name, a.status, a.success) for a in assertions] == [
            ("not_null_orders_id", "skip", False),
            ("assert_orders", "skip", False),
        ]

        events = processor.parse_test(ctx, nodes)
        assert events.completes == [] and events.fails == []
        assert [e.eventType.value for e in events.aborts] == ["ABORT", "ABORT"]
        assert events.aborts[0].job.name == "db.sch.project.orders.build.test"
        assert events.aborts[0].outputs == []
        (per_test,) = [e for e in events.aborts if e.job.name == "test.project.assert_orders"]
        (execution,) = per_test.run.facets["test"].tests
        assert (execution.name, execution.status) == ("assert_orders", "skip")
        assert events.aborts[0] in events.events()

    @pytest.mark.parametrize(
        "statuses, expected_event",
        [
            (["pass", "skipped"], "COMPLETE"),
            (["fail", "skipped"], "FAIL"),
            (["error"], "FAIL"),
            (["warn", "skipped"], "COMPLETE"),
        ],
    )
    def test_aggregate_event_ignores_skipped_tests(self, processor, statuses, expected_event):
        tests = {
            f"test.project.t{i}": {
                "name": f"t{i}",
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": "model.project.orders",
                "config": {"severity": "WARN" if status == "warn" else "ERROR"},
            }
            for i, status in enumerate(statuses)
        }
        results = [{"unique_id": f"test.project.t{i}", "status": status} for i, status in enumerate(statuses)]
        ctx, nodes = self._context(
            tests, results, {f"test.project.t{i}": ["model.project.orders"] for i in range(len(statuses))}
        )

        events = processor.parse_test(ctx, nodes)

        assert [e.eventType.value for e in events.completes + events.fails + events.aborts] == [
            expected_event
        ]

    @pytest.mark.parametrize("dbt_status, expected_event", [("PASS", "COMPLETE"), ("success", "COMPLETE")])
    def test_singular_test_run_status_is_case_insensitive(self, processor, dbt_status, expected_event):
        tests = {"test.project.t": {"name": "t", "config": {}}}
        ctx, nodes = self._context(
            tests,
            [{"unique_id": "test.project.t", "status": dbt_status}],
            {"test.project.t": ["model.project.orders"]},
        )

        events = processor.parse_test(ctx, nodes)

        per_test = [e for e in events.events() if e.job.name == "test.project.t"][-1]
        assert per_test.eventType.value == expected_event
        (execution,) = per_test.run.facets["test"].tests
        assert execution.status == "pass"

    @pytest.mark.parametrize("success, expected_event", [(True, "COMPLETE"), (False, "FAIL")])
    def test_aggregate_event_falls_back_to_success_without_a_status(
        self, processor, monkeypatch, success, expected_event
    ):
        # A subclass may build assertions the old way, with `success` and no `status`.
        tests = {"test.project.t": {"name": "t", "config": {}}}
        ctx, nodes = self._context(
            tests,
            [{"unique_id": "test.project.t", "status": "pass"}],
            {"test.project.t": ["model.project.orders"]},
        )
        legacy = data_quality_assertions_dataset.Assertion(assertion="not_null", success=success)
        monkeypatch.setattr(
            processor,
            "parse_assertions",
            lambda *_: collections.defaultdict(list, {"model.project.orders": [legacy]}),
        )

        events = processor.parse_test(ctx, nodes)

        aggregate = [e for e in events.events() if e.job.name == "db.sch.project.orders.build.test"]
        assert [e.eventType.value for e in aggregate] == ["START", expected_event]

    @pytest.mark.parametrize(
        "config, dbt_status, message, severity, expected, expected_event",
        [
            # warn_if met, error_if not: dbt warns
            (
                {"severity": "ERROR", "warn_if": ">0", "error_if": ">10"},
                "warn",
                "Got 5 results, configured to warn if >0",
                "warn",
                ">0",
                "COMPLETE",
            ),
            # --warn-error
            (
                {"severity": "WARN"},
                "fail",
                "Got 5 results, configured to fail if != 0",
                "error",
                "0",
                "FAIL",
            ),
            # --warn-error on warn_if alone, named by dbt's message
            (
                {"severity": "ERROR", "warn_if": ">0", "error_if": ">10"},
                "fail",
                "Got 5 results, configured to fail if >0",
                "error",
                ">0",
                "FAIL",
            ),
        ],
    )
    def test_aggregate_event_and_severity_follow_dbt(
        self, processor, config, dbt_status, message, severity, expected, expected_event
    ):
        tests = {
            "test.project.t": {
                "name": "t",
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": "model.project.orders",
                "config": config,
            }
        }
        results = [{"unique_id": "test.project.t", "status": dbt_status, "failures": 5, "message": message}]
        ctx, nodes = self._context(tests, results, {"test.project.t": ["model.project.orders"]})

        (assertion,) = processor.parse_assertions(ctx, nodes)["model.project.orders"]
        events = processor.parse_test(ctx, nodes)

        assert (assertion.status, assertion.severity, assertion.expected) == ("fail", severity, expected)
        assert [e.eventType.value for e in events.completes + events.fails] == [expected_event]

    @pytest.mark.parametrize(
        "dbt_status, status, success",
        [
            ("pass", "pass", True),
            ("fail", "fail", False),
            ("warn", "fail", False),
            ("error", "error", False),
            ("skipped", "skip", False),
        ],
    )
    def test_dbt_status_maps_to_facet_status(self, processor, dbt_status, status, success):
        tests = {"test.project.t": {"name": "t", "config": {}}}
        ctx, nodes = self._context(
            tests,
            [{"unique_id": "test.project.t", "status": dbt_status}],
            {"test.project.t": ["model.project.orders"]},
        )

        (assertion,) = processor.parse_assertions(ctx, nodes)["model.project.orders"]
        assert (assertion.status, assertion.success) == (status, success)

        per_test_events = [
            e for e in processor.parse_test(ctx, nodes).events() if e.job.name == "test.project.t"
        ]
        (execution,) = per_test_events[-1].run.facets["test"].tests
        assert execution.status == status

    def test_package_test_type_is_prefixed_with_its_package(self, processor):
        tests = {
            "test.project.dbt_utils_accepted_range_orders_amount": {
                "name": "dbt_utils_accepted_range_orders_amount",
                "test_metadata": {
                    "name": "accepted_range",
                    "namespace": "dbt_utils",
                    "kwargs": {"column_name": "amount", "min_value": 0},
                },
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            },
            "test.project.unique_orders_id": {
                "name": "unique_orders_id",
                "test_metadata": {"name": "unique", "namespace": None, "kwargs": {"column_name": "id"}},
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            },
        }
        results = [
            {"unique_id": "test.project.dbt_utils_accepted_range_orders_amount", "status": "pass"},
            {"unique_id": "test.project.unique_orders_id", "status": "pass"},
        ]
        ctx, nodes = self._context(
            tests,
            results,
            {
                "test.project.dbt_utils_accepted_range_orders_amount": ["model.project.orders"],
                "test.project.unique_orders_id": ["model.project.orders"],
            },
        )

        assertions = processor.parse_assertions(ctx, nodes)["model.project.orders"]

        assert [a.assertion for a in assertions] == ["dbt_utils.accepted_range", "unique"]

    def test_singular_test_with_parent_has_all_test_fields(self, processor):
        tests = {
            "test.project.assert_positive_amounts": {
                "name": "assert_positive_amounts",
                "description": "Ensures all order amounts are positive.",
                "raw_code": "select * from {{ ref('orders') }} where amount < 0",
                "config": {"severity": "WARN", "warn_if": "> 10"},
            }
        }
        results = [
            {
                "unique_id": "test.project.assert_positive_amounts",
                "status": "warn",
                "failures": 12,
                "compiled_code": "select * from db.sch.orders where amount < 0",
            }
        ]
        ctx, nodes = self._context(
            tests, results, {"test.project.assert_positive_amounts": ["model.project.orders"]}
        )

        events = processor.parse_test(ctx, nodes)

        per_test = [e for e in events.completes if e.job.name == "test.project.assert_positive_amounts"]
        assert [i.name for i in per_test[0].inputs] == ["db.sch.orders"]
        (execution,) = per_test[0].run.facets["test"].tests
        # The unique_id is the job name; the test facet names the test as dbt does.
        assert execution.name == "assert_positive_amounts"
        assert execution.status == "fail"
        assert execution.severity == "warn"
        assert execution.type == "singular"
        assert execution.description == "Ensures all order amounts are positive."
        assert execution.content == "select * from db.sch.orders where amount < 0"
        assert execution.contentType == "sql"
        assert execution.expected == "> 10"
        assert execution.actual == "12"
        assert execution.params == {}

    @pytest.mark.parametrize(
        "tested_id, expected_job",
        [
            # A project named like a resource type keeps its name in the job name.
            ("model.seed.orders", "db.sch.seed.orders.build.test"),
            ("seed.snapshot.raw_payments", "db.sch.snapshot.raw_payments.build.test"),
        ],
    )
    def test_job_name_removes_only_the_resource_prefix(self, processor, tested_id, expected_job):
        tests = {
            "test.project.not_null_id": {
                "name": "not_null_id",
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
                "attached_node": tested_id,
                "config": {"severity": "ERROR"},
            }
        }
        results = [{"unique_id": "test.project.not_null_id", "status": "pass", "failures": 0}]
        ctx, nodes = self._context(tests, results, {"test.project.not_null_id": [tested_id]})
        alias = tested_id.split(".")[-1]
        ctx.manifest["nodes"][tested_id] = self._resource(tested_id, alias)

        events = processor.parse_test(ctx, nodes)

        assert [e.job.name for e in events.completes] == [expected_job]

    def test_legacy_manifest_sql_keys_are_read(self, processor):
        # Manifests before v7 (dbt < 1.3) name the test SQL compiled_sql and raw_sql.
        tests = {
            "test.project.compiled": {
                "name": "compiled",
                "compiled_sql": "select 1",
                "raw_sql": "raw",
                "config": {},
            },
            "test.project.raw_only": {"name": "raw_only", "raw_sql": "select {{ 2 }}", "config": {}},
        }
        results = [
            {"unique_id": "test.project.compiled", "status": "pass"},
            {"unique_id": "test.project.raw_only", "status": "pass"},
        ]
        ctx, nodes = self._context(
            tests,
            results,
            {
                "test.project.compiled": ["model.project.orders"],
                "test.project.raw_only": ["model.project.orders"],
            },
        )

        assertions = processor.parse_assertions(ctx, nodes)["model.project.orders"]

        assert [(a.content, a.contentType) for a in assertions] == [
            ("select 1", "sql"),
            ("select {{ 2 }}", "sql"),
        ]

    def test_package_test_written_without_prefix_is_prefixed_in_both_assertion_facets(self, processor):
        # `- accepted_range:` in YAML: dbt leaves namespace empty but runs dbt_utils' macro.
        tests = {
            "test.project.dbt_utils_accepted_range_orders_amount": {
                "name": "dbt_utils_accepted_range_orders_amount",
                "package_name": "project",
                "test_metadata": {
                    "name": "accepted_range",
                    "namespace": None,
                    "kwargs": {"column_name": "amount"},
                },
                "depends_on": {
                    "macros": ["macro.dbt_utils.test_accepted_range", "macro.dbt.get_where_subquery"]
                },
                "attached_node": "model.project.orders",
                "config": {"severity": "ERROR"},
            }
        }
        results = [{"unique_id": "test.project.dbt_utils_accepted_range_orders_amount", "status": "pass"}]
        ctx, nodes = self._context(
            tests, results, {"test.project.dbt_utils_accepted_range_orders_amount": ["model.project.orders"]}
        )

        events = processor.parse_test(ctx, nodes)

        (dataset,) = events.completes[0].inputs
        assert dataset.facets["dataQualityAssertions"].assertions[0].assertion == "dbt_utils.accepted_range"
        assert (
            dataset.inputFacets["dataQualityAssertions"].assertions[0].assertion == "dbt_utils.accepted_range"
        )

    def test_singular_test_is_described_the_same_way_in_both_facets(self, processor):
        tests = {
            "test.project.assert_positive_amounts": {
                "name": "assert_positive_amounts",
                "unique_id": "test.project.assert_positive_amounts",
                "raw_code": "select * from {{ ref('orders') }} where amount < 0",
                # No severity: an error test, so its threshold is error_if (default "0"), not warn_if.
                "config": {"warn_if": "> 5"},
            }
        }
        results = [{"unique_id": "test.project.assert_positive_amounts", "status": "fail", "failures": 3}]
        ctx, nodes = self._context(
            tests, results, {"test.project.assert_positive_amounts": ["model.project.orders"]}
        )

        events = processor.parse_test(ctx, nodes)

        aggregate = next(e for e in events.fails if e.job.name == "db.sch.project.orders.build.test")
        per_test = next(e for e in events.fails if e.job.name == "test.project.assert_positive_amounts")
        (execution,) = per_test.run.facets["test"].tests
        for assertion in (
            aggregate.inputs[0].facets["dataQualityAssertions"].assertions[0],
            aggregate.inputs[0].inputFacets["dataQualityAssertions"].assertions[0],
        ):
            assert (assertion.assertion, assertion.name, assertion.severity) == (
                execution.type,
                execution.name,
                execution.severity,
            )
            assert (assertion.expected, assertion.actual) == (execution.expected, execution.actual)
        assert (execution.type, execution.name, execution.severity) == (
            "singular",
            "assert_positive_amounts",
            "error",
        )
        assert (execution.expected, execution.actual) == ("0", "3")
        # The unique_id stays the job name of the test's run and is in its dbt_node job facet.
        assert per_test.job.facets["dbt_node"].unique_id == "test.project.assert_positive_amounts"

    def test_test_facet_name_falls_back_to_unique_id_without_a_node_name(self, processor):
        tests = {"test.project.assert_positive_amounts": {"raw_code": "select 1", "config": {}}}
        results = [{"unique_id": "test.project.assert_positive_amounts", "status": "pass"}]
        ctx, nodes = self._context(
            tests, results, {"test.project.assert_positive_amounts": ["model.project.orders"]}
        )

        events = processor.parse_test(ctx, nodes)

        # Both facets fall back to the unique_id, so they still join on name.
        per_test = next(e for e in events.completes if e.job.name.startswith("test."))
        aggregate = next(e for e in events.completes if not e.job.name.startswith("test."))
        assert per_test.run.facets["test"].tests[0].name == "test.project.assert_positive_amounts"
        assertion = aggregate.inputs[0].facets["dataQualityAssertions"].assertions[0]
        assert assertion.name == "test.project.assert_positive_amounts"


def _generic_test(name, namespace=None, macros=None, package_name="project", **node):
    test_node = {
        "package_name": package_name,
        "test_metadata": {"name": name, "namespace": namespace},
        **node,
    }
    if macros is not None:
        test_node["depends_on"] = {"macros": macros}
    return test_node


@pytest.mark.parametrize(
    "test_node, expected",
    [
        # Singular tests
        pytest.param({"name": "assert_positive_amounts"}, "singular", id="singular"),
        # dbt Core tests
        pytest.param(_generic_test("not_null", macros=["macro.dbt.test_not_null"]), "not_null", id="core"),
        pytest.param(_generic_test("not_null"), "not_null", id="no-depends-on"),
        # Installed packages
        pytest.param(
            _generic_test("accepted_range", "dbt_utils", ["macro.dbt_utils.test_accepted_range"]),
            "dbt_utils.accepted_range",
            id="package-test-written-with-prefix",
        ),
        pytest.param(
            _generic_test("accepted_range", macros=["macro.dbt_utils.test_accepted_range"]),
            "dbt_utils.accepted_range",
            id="package-test-written-without-prefix",
        ),
        pytest.param(
            _generic_test(
                "expect_column_values_to_be_between",
                macros=[
                    "macro.dbt.get_where_subquery",
                    "macro.dbt_expectations.expression_between",
                    "macro.dbt_expectations.test_expect_column_values_to_be_between",
                    "macro.dbt_expectations.default__test_expect_column_values_to_be_between",
                ],
            ),
            "dbt_expectations.expect_column_values_to_be_between",
            id="package-test-among-other-macros",
        ),
        pytest.param(
            _generic_test(
                "accepted_range",
                macros=[
                    "macro.spark_utils.spark__test_accepted_range",
                    "macro.dbt_utils.test_accepted_range",
                ],
            ),
            "dbt_utils.accepted_range",
            id="dispatched-implementation-is-not-the-test-macro",
        ),
        pytest.param(
            _generic_test("accepted_range", "dbt_utils", ["macro.other_pkg.test_accepted_range"]),
            "other_pkg.accepted_range",
            id="macro-package-wins-over-written-prefix",
        ),
        pytest.param(
            _generic_test("accepted_range", "dbt_utils"),
            "dbt_utils.accepted_range",
            id="no-macro-dependency-falls-back-to-prefix",
        ),
        pytest.param(
            _generic_test("accepted_range", "dbt_utils", None, depends_on={"macros": None}),
            "dbt_utils.accepted_range",
            id="null-macro-list",
        ),
        pytest.param(
            _generic_test(
                "accepted_range",
                "dbt_utils",
                [
                    "dbt_utils.test_accepted_range",
                    "test_accepted_range",
                    "foo.other_pkg.test_accepted_range",
                    "macro..test_accepted_range",
                ],
            ),
            "dbt_utils.accepted_range",
            id="malformed-macro-ids-are-ignored",
        ),
        # The project's own tests carry its name, so they are not confused with dbt Core's.
        pytest.param(
            _generic_test("is_even", macros=["macro.project.test_is_even"]),
            "project.is_even",
            id="project-own-test",
        ),
        pytest.param(
            _generic_test("is_even", macros=["macro.project.test_is_even"], package_name="pkg_a"),
            "project.is_even",
            id="project-test-on-a-package-model",
        ),
        pytest.param(
            _generic_test("not_null", macros=["macro.project.test_not_null"]),
            "project.not_null",
            id="project-overrides-core-test",
        ),
        # Several test_<name> macros: the one dbt resolves first wins.
        pytest.param(
            _generic_test(
                "accepted_range",
                macros=["macro.dbt_utils.test_accepted_range", "macro.project.test_accepted_range"],
            ),
            "project.accepted_range",
            id="declaring-package-override-wins-over-the-package-it-calls",
        ),
        pytest.param(
            _generic_test(
                "accepted_range",
                "dbt_utils",
                ["macro.project.test_accepted_range", "macro.dbt_utils.test_accepted_range"],
            ),
            "dbt_utils.accepted_range",
            id="written-prefix-wins",
        ),
        pytest.param(
            _generic_test("unique", macros=["macro.dbt.test_unique", "macro.my_pkg.test_unique"]),
            "my_pkg.unique",
            id="package-wins-over-dbt-core",
        ),
    ],
)
def test_dbt_test_type(test_node, expected):
    assert dbt_test_type(test_node) == expected


def test_dbt_test_content_is_none_when_empty():
    assert (
        dbt_test_content({"compiled_code": "", "raw_code": "", "raw_sql": ""}, {"compiled_code": ""}) is None
    )


@pytest.mark.parametrize(
    "test_node, expected",
    [
        pytest.param({"config": {"severity": "WARN"}}, "warn", id="upper-warn"),
        pytest.param({"config": {"severity": None}}, "error", id="null-severity"),
        pytest.param({"config": {}}, "error", id="no-severity"),
        pytest.param({}, "error", id="no-config"),
    ],
)
def test_dbt_test_severity(test_node, expected):
    assert dbt_test_severity(test_node) == expected


class TestSharedTestBuilders:
    """The Assertion and TestExecution that every processor builds come from one place."""

    NODE = {
        "name": "not_null_orders_id",
        "test_metadata": {
            "name": "not_null",
            "kwargs": {"column_name": "id", "model": "{{ ref('orders') }}"},
        },
        "config": {"severity": "WARN", "warn_if": ">5"},
        "description": "Order ids are set.",
    }

    def build(self, node=None, **kwargs):
        kwargs = {
            "name_fallback": "test.p.t",
            "dbt_status": "warn",
            "failures": 7,
            "content": "select 1",
        } | kwargs
        node = node or self.NODE
        return build_dbt_assertion(node, **kwargs), build_dbt_test_execution(node, **kwargs)

    def test_both_facets_describe_the_test_the_same_way(self):
        assertion, execution = self.build()

        assert (assertion.assertion, assertion.name, assertion.severity) == (
            execution.type,
            execution.name,
            execution.severity,
        )
        assert (assertion.assertion, assertion.name, assertion.severity) == (
            "not_null",
            "not_null_orders_id",
            "warn",
        )
        assert (assertion.status, execution.status) == ("fail", "fail")
        assert (assertion.actual, assertion.expected) == (execution.actual, execution.expected) == ("7", ">5")
        assert (assertion.content, assertion.contentType) == (execution.content, execution.contentType)
        assert (assertion.params, execution.params) == ({"column_name": "id"}, {"column_name": "id"})
        assert assertion.description == execution.description == "Order ids are set."
        assert assertion.column == "id"

    def test_unique_id_stands_in_for_a_missing_name(self):
        assertion = build_dbt_assertion({}, name_fallback="test.p.t", dbt_status="pass")
        execution = build_dbt_test_execution({}, name_fallback="test.p.t", dbt_status="pass")

        assert (assertion.name, execution.name) == ("test.p.t", "test.p.t")
        assert (assertion.assertion, assertion.severity) == ("singular", "error")
        assert assertion.contentType is None and execution.contentType is None

    @pytest.mark.parametrize(
        "dbt_status, status, success, has_counts",
        [
            ("pass", "pass", True, True),
            ("fail", "fail", False, True),
            ("warn", "fail", False, True),
            ("error", "error", False, False),
            ("skipped", "skip", False, False),
        ],
    )
    def test_only_a_test_that_ran_has_failure_counts(self, dbt_status, status, success, has_counts):
        assertion, execution = self.build(dbt_status=dbt_status, failures=0)

        assert assertion.success is success
        assert (assertion.status, execution.status) == (status, status)
        assert (assertion.actual is not None, execution.actual is not None) == (has_counts, has_counts)
        assert (assertion.expected is not None, execution.expected is not None) == (has_counts, has_counts)

    def test_no_failure_count_leaves_actual_and_expected_unset(self):
        assertion, execution = self.build(failures=None)

        assert (assertion.actual, assertion.expected, execution.actual, execution.expected) == (None,) * 4

    @pytest.mark.parametrize(
        "configured, dbt_status, severity",
        [
            ("ERROR", "warn", "warn"),  # warn_if met, error_if not
            ("WARN", "warn", "warn"),
            ("ERROR", "fail", "error"),
            ("WARN", "fail", "error"),  # a warning promoted by --warn-error
            ("ERROR", "pass", "error"),
            ("WARN", "pass", "warn"),
            ("WARN", "error", "warn"),
            ("WARN", "skipped", "warn"),
        ],
    )
    def test_severity_is_the_one_dbt_applied(self, configured, dbt_status, severity):
        node = {"name": "t", "config": {"severity": configured}}

        assertion, execution = self.build(node, dbt_status=dbt_status)

        assert (assertion.severity, execution.severity) == (severity, severity)

    @pytest.mark.parametrize(
        "configured, dbt_status, message, expected",
        [
            ("ERROR", "pass", None, "> 10"),
            ("ERROR", "warn", "Got 5 results, configured to warn if >0", ">0"),
            ("ERROR", "fail", "Got 50 results, configured to fail if > 10", "> 10"),
            # --warn-error on warn_if alone, named by dbt Core v1's message
            ("ERROR", "fail", "Got 5 results, configured to fail if > 0", ">0"),
            # otherwise error_if, which dbt checks first
            ("ERROR", "fail", None, "> 10"),
            ("ERROR", "fail", "Error", "> 10"),  # dbt Core v2
            ("ERROR", "fail", "something else", "> 10"),
            # severity: warn never checks error_if
            ("WARN", "fail", "Got 5 results, configured to fail if >0", ">0"),
            ("WARN", "fail", None, ">0"),
        ],
    )
    def test_expected_is_the_condition_that_applied(self, configured, dbt_status, message, expected):
        node = {"name": "t", "config": {"severity": configured, "warn_if": ">0", "error_if": "> 10"}}

        assertion, execution = self.build(node, dbt_status=dbt_status, failures=5, message=message)

        assert (assertion.expected, execution.expected) == (expected, expected)

    def test_message_naming_a_condition_both_thresholds_share_keeps_error_if(self):
        node = {"name": "t", "config": {"warn_if": "> 0", "error_if": ">0"}}

        assertion, _ = self.build(node, dbt_status="fail", message="Got 5 results, configured to fail if > 0")

        assert assertion.expected == ">0"


class TestSeedExecution:
    """Seeds emit their own events and appear as inputs of models that ref() them.

    Regression: artifact mode filtered seed nodes out of the manifest and ignored
    seed/snapshot parents, so a model reading a seed reported no inputs and a
    `dbt-ol seed` run reported no seed jobs, unlike structured-logs mode.
    """

    @pytest.fixture
    def processor(self):
        p = DbtArtifactProcessor(
            producer="https://github.com/OpenLineage/OpenLineage/tree/0.0.1/integration/dbt",
            job_namespace="ns",
        )
        p.manifest_version = 12
        p.command = "build"
        p.dataset_namespace = "postgres://host:5432"
        p.dbt_run_run_facet = MagicMock(return_value={})
        return p

    @staticmethod
    def _node(unique_id, alias):
        return {
            "database": "db",
            "schema": "sch",
            "alias": alias,
            "unique_id": unique_id,
            "columns": {},
        }

    def _ctx(self, results, parent_map):
        manifest = {
            "nodes": {
                "seed.project.raw_orders": self._node("seed.project.raw_orders", "raw_orders"),
                "snapshot.project.orders_snap": self._node("snapshot.project.orders_snap", "orders_snap"),
                "model.project.stg_orders": self._node("model.project.stg_orders", "stg_orders"),
            },
            "sources": {},
            "exposures": {},
            "parent_map": parent_map,
        }
        return DbtRunContext(manifest=manifest, run_results={"results": results}, catalog={})

    def test_seed_result_emits_seed_job(self, processor):
        context = self._ctx(
            [{"unique_id": "seed.project.raw_orders", "status": "success", "timing": []}],
            {"seed.project.raw_orders": []},
        )
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        assert len(events.starts) == 1
        (complete,) = events.completes
        assert complete.job.name == "db.sch.project.raw_orders.build.seed"
        assert complete.job.facets["jobType"].jobType == "SEED"
        assert [o.name for o in complete.outputs] == ["db.sch.raw_orders"]
        assert complete.inputs == []

    def test_model_inputs_include_seed_and_snapshot_parents(self, processor):
        context = self._ctx(
            [{"unique_id": "model.project.stg_orders", "status": "success", "timing": []}],
            {
                "model.project.stg_orders": [
                    "seed.project.raw_orders",
                    "snapshot.project.orders_snap",
                ]
            },
        )
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        (complete,) = events.completes
        assert [i.name for i in complete.inputs] == ["db.sch.raw_orders", "db.sch.orders_snap"]

    @pytest.mark.parametrize(
        "command, manifest_version, expected_job",
        [
            ("seed", 12, "db.sch.project.raw_orders.seed"),
            # Manifests before v7 omit compiled_sql on seed nodes; that must not raise.
            ("seed", 4, "db.sch.project.raw_orders.seed"),
            ("build", 4, "db.sch.project.raw_orders.build.seed"),
        ],
    )
    def test_seed_job_name_by_command(self, processor, command, manifest_version, expected_job):
        processor.command = command
        processor.manifest_version = manifest_version
        context = self._ctx(
            [{"unique_id": "seed.project.raw_orders", "status": "success", "timing": []}],
            {"seed.project.raw_orders": []},
        )
        processor.manifest = context.manifest

        events = processor.parse_execution(context, context.manifest["nodes"])

        assert [e.job.name for e in events.completes] == [expected_job]
