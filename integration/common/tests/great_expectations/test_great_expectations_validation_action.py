# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import datetime
import os
import sqlite3
import subprocess
import sys
import tempfile
from urllib.parse import urlparse

import pandas
import pytest
from openlineage.common import __version__
from openlineage.common.provider.great_expectations import OpenLineageValidationAction
from sqlalchemy import create_engine

from great_expectations import get_context
from great_expectations.core import (
    ExpectationSuiteValidationResult,
    ExpectationValidationResult,
    RunIdentifier,
)
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.data_context.types.resource_identifiers import (
    ExpectationSuiteIdentifier,
    ValidationResultIdentifier,
)
from great_expectations.expectations.expectation_configuration import ExpectationConfiguration

current_env = os.environ


TABLE_NAME = "test_data"

# Common validation results
table_result = ExpectationValidationResult(
    success=True,
    expectation_config=ExpectationConfiguration(type="expect_table_row_count_to_equal", kwargs={"value": 10}),
    result={"observed_value": 10},
)
column_result = ExpectationValidationResult(
    success=True,
    expectation_config=ExpectationConfiguration(
        type="expect_column_sum_to_be_between",
        kwargs={"column": "size", "min_value": 0, "max_value": 100},
    ),
    result={"observed_value": 60},
)
result_suite = ExpectationSuiteValidationResult(
    success=True,
    suite_name="test_suite",
    results=[table_result, column_result],
    meta={
        "great_expectations_version": "1.2.3",
        "expectation_suite_name": "test_suite",
        "run_id": RunIdentifier(run_name="test_run"),
        "validation_time": datetime.datetime.now().isoformat(),
        "batch_kwargs": {},
    },
)

validation_identifier = ValidationResultIdentifier(
    ExpectationSuiteIdentifier("unit_test"),
    RunIdentifier(run_name="test_run"),
    "batch_id",
)


@pytest.fixture(scope="session")
def test_db_file():
    fd, file = tempfile.mkstemp()
    conn = sqlite3.connect(file)
    cursor = conn.cursor()
    cursor.execute(f"CREATE TABLE {TABLE_NAME} (name text, birthdate text, address text, size integer)")
    yield file
    os.remove(file)


def test_dataset_from_sql_source_v3_api(test_db_file, tmpdir):
    connection_url = f"sqlite:///{test_db_file}"

    # Create a modern GE v3 context
    context_root_dir = tmpdir / "gx"
    ctx = get_context(context_root_dir=str(context_root_dir), mode="ephemeral")

    # Create and save expectation suite
    suite = ExpectationSuite("test_suite")
    ctx.suites.add(suite)

    # Add datasource using modern v3 FluentDatasource API
    from great_expectations.datasource.fluent import SQLDatasource

    datasource = SQLDatasource(name="food_delivery_db", connection_string=connection_url)
    ctx.add_datasource(datasource=datasource)

    # Use modern GE v3 checkpoint API with manual validation
    # Add the table asset and create a validator
    asset = datasource.add_table_asset(name=TABLE_NAME, table_name=TABLE_NAME)
    batch_request = asset.build_batch_request()
    validator = ctx.get_validator(batch_request=batch_request, expectation_suite_name="test_suite")

    # Run validation manually
    validation_result = validator.validate()

    # Create action and run it manually
    action = OpenLineageValidationAction(
        name="openlineage_test_action",
        openlineage_host="http://localhost:5000",
        openlineage_namespace="test_ns",
        do_publish=False,
        job_name="test_expectations_job",
    )

    from great_expectations.core import (
        RunIdentifier,
    )
    from great_expectations.data_context.types.resource_identifiers import (
        ValidationResultIdentifier,
    )

    run_id = RunIdentifier(run_name="test_run")
    validation_identifier = ValidationResultIdentifier(
        ExpectationSuiteIdentifier("test_suite"),
        run_id,
        "batch_id",
    )

    ol_result = action._run(
        validation_result_suite=validation_result,
        validation_result_suite_identifier=validation_identifier,
        data_asset=validator,
    )

    assert len(ol_result["outputs"]) == 0
    assert len(ol_result["inputs"]) == 1
    input_ds = ol_result["inputs"][0]
    assert input_ds["namespace"] == "sqlite"
    assert input_ds["name"] == TABLE_NAME
    assert "dataSource" in input_ds["facets"]
    assert input_ds["facets"]["dataSource"]["name"] == "sqlite"
    assert input_ds["facets"]["dataSource"]["uri"] == "sqlite:///" + test_db_file

    assert "schema" in input_ds["facets"]
    assert len(input_ds["facets"]["schema"]["fields"]) == 4
    assert all(
        f in input_ds["facets"]["schema"]["fields"]
        for f in [
            {"name": "name", "type": "TEXT", "fields": []},
            {"name": "birthdate", "type": "TEXT", "fields": []},
            {"name": "address", "type": "TEXT", "fields": []},
            {"name": "size", "type": "INTEGER", "fields": []},
        ]
    )

    assert len(input_ds["inputFacets"]) == 3
    assert all(
        k in input_ds["inputFacets"]
        for k in ["dataQuality", "greatExpectations_assertions", "dataQualityMetrics"]
    )


def test_dataset_from_sql_custom_query_v3_api(test_db_file, tmpdir):
    connection_url = f"sqlite:///{test_db_file}"
    engine = create_engine(connection_url)
    engine.execute("""CREATE TABLE IF NOT EXISTS join_table (name text, workplace text, position text)""")
    custom_sql = f"""SELECT * FROM {TABLE_NAME} t INNER JOIN join_table j ON t.name=j.name"""

    # Create a modern GE v3 context
    context_root_dir = tmpdir / "gx"
    ctx = get_context(context_root_dir=str(context_root_dir), mode="ephemeral")

    # Create and save expectation suite
    suite = ExpectationSuite("test_suite")
    ctx.suites.add(suite)

    # Add datasource using modern v3 FluentDatasource API
    from great_expectations.datasource.fluent import SQLDatasource

    datasource = SQLDatasource(name="food_delivery_db", connection_string=connection_url)
    ctx.add_datasource(datasource=datasource)
    # Use modern GE v3 API with manual validation
    # Add both table assets and query asset
    datasource.add_table_asset(name=TABLE_NAME, table_name=TABLE_NAME)
    datasource.add_table_asset(name="join_table", table_name="join_table")
    query_asset = datasource.add_query_asset(name="sql_query", query=custom_sql)
    batch_request = query_asset.build_batch_request()
    validator = ctx.get_validator(batch_request=batch_request, expectation_suite_name="test_suite")

    # Run validation manually
    validation_result = validator.validate()

    # Create action and run it manually
    action = OpenLineageValidationAction(
        name="openlineage_test_action",
        openlineage_host="http://localhost:5000",
        openlineage_namespace="test_ns",
        do_publish=False,
        job_name="test_expectations_job",
    )

    from great_expectations.core import (
        RunIdentifier,
    )
    from great_expectations.data_context.types.resource_identifiers import (
        ValidationResultIdentifier,
    )

    run_id = RunIdentifier(run_name="test_run")
    validation_identifier = ValidationResultIdentifier(
        ExpectationSuiteIdentifier("test_suite"),
        run_id,
        "batch_id",
    )

    ol_result = action._run(
        validation_result_suite=validation_result,
        validation_result_suite_identifier=validation_identifier,
        data_asset=validator,
    )

    assert len(ol_result["outputs"]) == 0
    assert len(ol_result["inputs"]) == 2

    input_ds = next(ds for ds in ol_result["inputs"] if ds["name"] == TABLE_NAME)

    assert input_ds["namespace"] == "sqlite"
    assert input_ds["name"] == TABLE_NAME
    assert "dataSource" in input_ds["facets"]
    assert input_ds["facets"]["dataSource"]["name"] == "sqlite"
    assert input_ds["facets"]["dataSource"]["uri"] == "sqlite:///" + test_db_file

    assert "schema" in input_ds["facets"]
    assert len(input_ds["facets"]["schema"]["fields"]) == 4
    assert all(
        f in input_ds["facets"]["schema"]["fields"]
        for f in [
            {"name": "name", "type": "TEXT", "fields": []},
            {"name": "birthdate", "type": "TEXT", "fields": []},
            {"name": "address", "type": "TEXT", "fields": []},
            {"name": "size", "type": "INTEGER", "fields": []},
        ]
    )

    assert len(input_ds["inputFacets"]) == 3
    assert all(
        k in input_ds["inputFacets"]
        for k in ["dataQuality", "greatExpectations_assertions", "dataQualityMetrics"]
    )

    input_ds = next(ds for ds in ol_result["inputs"] if ds["name"] == "join_table")
    assert "schema" in input_ds["facets"]
    assert len(input_ds["facets"]["schema"]["fields"]) == 3
    assert all(
        f in input_ds["facets"]["schema"]["fields"]
        for f in [
            {"name": "name", "type": "TEXT", "fields": []},
            {"name": "workplace", "type": "TEXT", "fields": []},
            {"name": "position", "type": "TEXT", "fields": []},
        ]
    )
    assert len(input_ds["inputFacets"]) == 3
    assert all(
        k in input_ds["inputFacets"]
        for k in ["dataQuality", "greatExpectations_assertions", "dataQualityMetrics"]
    )


def test_dataset_from_pandas_source_v3_api(tmpdir):
    # Create test DataFrame
    test_data = {
        "name": ["Alice", "Bob", "Charlie"],
        "age": [25, 30, 35],
        "city": ["New York", "London", "Tokyo"],
    }
    df = pandas.DataFrame(test_data)

    # Create a modern GE v3 context
    context_root_dir = tmpdir / "gx"
    ctx = get_context(context_root_dir=str(context_root_dir), mode="ephemeral")

    # Create and save expectation suite
    suite = ExpectationSuite("test_suite")
    ctx.suites.add(suite)

    # Add datasource using modern v3 FluentDatasource API for Pandas in-memory
    from great_expectations.datasource.fluent import PandasDatasource

    datasource = PandasDatasource(name="pandas_datasource")
    ctx.add_datasource(datasource=datasource)

    # Add DataFrame asset and create validator
    asset = datasource.add_dataframe_asset(name="test_dataframe")
    batch_request = asset.build_batch_request(options={"dataframe": df})
    validator = ctx.get_validator(batch_request=batch_request, expectation_suite_name="test_suite")

    # Run validation manually
    validation_result = validator.validate()

    # Create action and run it manually
    action = OpenLineageValidationAction(
        name="openlineage_test_action",
        openlineage_host="http://localhost:5000",
        openlineage_namespace="test_ns",
        do_publish=False,
        job_name="test_expectations_job",
    )

    from great_expectations.core import (
        RunIdentifier,
    )
    from great_expectations.data_context.types.resource_identifiers import (
        ValidationResultIdentifier,
    )

    run_id = RunIdentifier(run_name="test_run")
    validation_identifier = ValidationResultIdentifier(
        ExpectationSuiteIdentifier("test_suite"),
        run_id,
        "batch_id",
    )

    ol_result = action._run(
        validation_result_suite=validation_result,
        validation_result_suite_identifier=validation_identifier,
        data_asset=validator,
    )

    assert len(ol_result["outputs"]) == 0
    assert len(ol_result["inputs"]) == 1
    input_ds = ol_result["inputs"][0]

    # For in-memory Pandas DataFrame, check namespace and name
    assert input_ds["namespace"] == "memory://pandas"  # The namespace includes the full connection URL
    assert input_ds["name"] == "dataframe"
    assert "dataSource" in input_ds["facets"]
    assert input_ds["facets"]["dataSource"]["name"] == "memory://pandas"
    assert input_ds["facets"]["dataSource"]["uri"] == "memory://pandas"

    assert "schema" in input_ds["facets"]
    assert len(input_ds["facets"]["schema"]["fields"]) == 3
    # Check that all expected columns are present
    field_names = [f["name"] for f in input_ds["facets"]["schema"]["fields"]]
    assert all(name in field_names for name in ["name", "age", "city"])

    assert len(input_ds["inputFacets"]) == 3
    assert all(
        k in input_ds["inputFacets"]
        for k in ["dataQuality", "greatExpectations_assertions", "dataQualityMetrics"]
    )


@pytest.mark.parametrize(
    ("url", "expected_connection_url", "expected_namespace"),
    [
        (
            "postgresql://user:pass@localhost:5432/db?sslmode=require",
            "postgresql://localhost:5432/db",
            "postgresql://localhost:5432",
        ),
        ("postgresql://user:pass@localhost:0/db", "postgresql://localhost:0/db", "postgresql://localhost:0"),
        ("postgresql://user:pass@[::1]/db", "postgresql://[::1]/db", "postgresql://[::1]"),
        (
            "postgresql://user:pass@[::1]:5433/db",
            "postgresql://[::1]:5433/db",
            "postgresql://[::1]:5433",
        ),
        ("mysql://user:pass@dbhost:3307/app", "mysql://dbhost:3307/app", "mysql://dbhost:3307"),
        ("sqlite:////tmp/x.db", "sqlite:////tmp/x.db", "sqlite"),
        (
            "snowflake://user:pass@myorg-myaccount/db/schema",
            "snowflake://myorg-myaccount/db/schema",
            "snowflake://myorg-myaccount",
        ),
    ],
)
def test_source_strips_credentials_and_preserves_authority(url, expected_connection_url, expected_namespace):
    action = OpenLineageValidationAction.__new__(OpenLineageValidationAction)

    source = action._source(urlparse(url))

    assert source.connection_url == expected_connection_url
    # The namespace is scheme://authority, so it must keep the port (and IPv6
    # brackets): two instances on one host must not share a namespace.
    assert source.name == expected_namespace


def test_file_size_expectations_parser():
    from openlineage.common.provider.great_expectations.results import (
        FileSizeExpectationsParser,
    )

    result = ExpectationValidationResult(
        success=True,
        expectation_config=ExpectationConfiguration(
            type="expect_file_size_to_be_between",
            kwargs={"min_value": 0, "max_value": 1000},
        ),
        result={"observed_value": 512},
    )

    assert FileSizeExpectationsParser.can_accept(result)
    parsed = FileSizeExpectationsParser.parse_expectation_result(result)
    assert parsed.facet_key == "bytes"
    assert parsed.value == 512
    assert parsed.column_id is None


def test_file_size_expectations_parser_null_result():
    from openlineage.common.provider.great_expectations.results import (
        FileSizeExpectationsParser,
    )

    result = ExpectationValidationResult(
        success=False,
        expectation_config=ExpectationConfiguration(
            type="expect_file_size_to_be_between",
            kwargs={"min_value": 0, "max_value": 100},
        ),
        result={},
    )

    parsed = FileSizeExpectationsParser.parse_expectation_result(result)
    assert parsed.facet_key == "bytes"
    assert parsed.value is None


def test_data_quality_facet_and_assertions_on_ge_1x():
    # Great Expectations 1.0 renamed ExpectationConfiguration.expectation_type to
    # `type`; the parsers must read the new key so metrics are still emitted and
    # assertion parsing does not raise on any supported (>=1.0) release.
    facet = OpenLineageValidationAction.parse_data_quality_facet(None, result_suite)
    assert facet is not None
    assert facet.rowCount == 10

    assertions = OpenLineageValidationAction.parse_assertions(None, result_suite)
    assert assertions is not None
    assert {a.expectationType for a in assertions.assertions} == {
        "expect_table_row_count_to_equal",
        "expect_column_sum_to_be_between",
    }


def test_emitted_event_producer_and_event_time(tmpdir):
    df = pandas.DataFrame({"name": ["Alice", "Bob"]})

    ctx = get_context(context_root_dir=str(tmpdir / "gx"), mode="ephemeral")
    ctx.suites.add(ExpectationSuite("test_suite"))

    from great_expectations.datasource.fluent import PandasDatasource

    datasource = PandasDatasource(name="pandas_datasource")
    ctx.add_datasource(datasource=datasource)
    asset = datasource.add_dataframe_asset(name="test_dataframe")
    validator = ctx.get_validator(
        batch_request=asset.build_batch_request(options={"dataframe": df}),
        expectation_suite_name="test_suite",
    )

    action = OpenLineageValidationAction(
        name="openlineage_test_action",
        openlineage_host="http://localhost:5000",
        openlineage_namespace="test_ns",
        do_publish=False,
        job_name="test_expectations_job",
    )
    ol_result = action._run(
        validation_result_suite=validator.validate(),
        validation_result_suite_identifier=ValidationResultIdentifier(
            ExpectationSuiteIdentifier("test_suite"), RunIdentifier(run_name="test_run"), "batch_id"
        ),
        data_asset=validator,
    )

    # The spec types eventTime as an RFC 3339 date-time, which carries an offset.
    assert datetime.datetime.fromisoformat(ol_result["eventTime"]).tzinfo is not None

    # producer must be a usable URI: a real version and a path that exists in the repo.
    assert ol_result["producer"] == (
        f"https://github.com/OpenLineage/OpenLineage/tree/{__version__}"
        "/integration/common/src/openlineage/common/provider/great_expectations"
    )


@pytest.mark.parametrize(
    "parent_kwargs, expected_parent",
    [
        (
            {
                "openlineage_parent_run_id": "3bb703d1-09c1-4a42-8da5-35a0b3216072",
                "openlineage_parent_job_namespace": "parent_ns",
                "openlineage_parent_job_name": "parent_job",
            },
            {"namespace": "parent_ns", "name": "parent_job"},
        ),
        # the spec requires the parent job's namespace and name, so the facet is skipped without them
        ({"openlineage_parent_run_id": "3bb703d1-09c1-4a42-8da5-35a0b3216072"}, None),
    ],
)
def test_parent_run_facet_requires_parent_job(tmpdir, parent_kwargs, expected_parent):
    df = pandas.DataFrame({"name": ["Alice", "Bob"]})

    ctx = get_context(context_root_dir=str(tmpdir / "gx"), mode="ephemeral")
    ctx.suites.add(ExpectationSuite("test_suite"))

    from great_expectations.datasource.fluent import PandasDatasource

    datasource = PandasDatasource(name="pandas_datasource")
    ctx.add_datasource(datasource=datasource)
    asset = datasource.add_dataframe_asset(name="test_dataframe")
    validator = ctx.get_validator(
        batch_request=asset.build_batch_request(options={"dataframe": df}),
        expectation_suite_name="test_suite",
    )

    action = OpenLineageValidationAction(
        name="openlineage_test_action",
        openlineage_host="http://localhost:5000",
        openlineage_namespace="test_ns",
        do_publish=False,
        job_name="test_expectations_job",
        **parent_kwargs,
    )
    ol_result = action._run(
        validation_result_suite=validator.validate(),
        validation_result_suite_identifier=ValidationResultIdentifier(
            ExpectationSuiteIdentifier("test_suite"), RunIdentifier(run_name="test_run"), "batch_id"
        ),
        data_asset=validator,
    )

    parent = ol_result["run"]["facets"].get("parent")
    if expected_parent is None:
        assert parent is None
    else:
        assert {key: parent["job"][key] for key in ("namespace", "name")} == expected_parent
        assert parent["run"]["runId"] == parent_kwargs["openlineage_parent_run_id"]


def test_action_imports_without_sqlalchemy():
    # Pandas-only Great Expectations setups do not install SQLAlchemy.
    code = """
import builtins, sys
real_import = builtins.__import__
def blocked(name, *args, **kwargs):
    if name == "sqlalchemy" or name.startswith("sqlalchemy."):
        raise ImportError("sqlalchemy is not installed")
    return real_import(name, *args, **kwargs)
builtins.__import__ = blocked
import openlineage.common.provider.great_expectations.action
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
