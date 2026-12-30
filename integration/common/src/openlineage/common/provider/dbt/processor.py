# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import collections
import copy
import datetime
import json
import logging
import re
from abc import abstractmethod
from collections.abc import Sequence
from enum import Enum
from functools import cached_property
from typing import Any

import attr
from openlineage.client.event_v2 import Dataset, InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import (
    DatasetFacet,
    InputDatasetFacet,
    JobFacet,
    OutputDatasetFacet,
    RunFacet,
    column_lineage_dataset,
    data_quality_assertions_dataset,
    datasource_dataset,
    documentation_dataset,
    error_message_run,
    external_query_run,
    job_type_job,
    output_statistics_output_dataset,
    ownership_dataset,
    processing_engine_run,
    schema_dataset,
    sql_job,
    symlinks_dataset,
    tags_run,
    test_run,
)
from openlineage.client.uuid import generate_new_uuid
from openlineage.common.provider.dbt.facets import (
    DbtExposure,
    DbtExposuresDatasetFacet,
    DbtIncrementalConfig,
    DbtModelConfig,
    DbtModelDatasetFacet,
    DbtNodeJobFacet,
    DbtPartitionBy,
    DbtRunRunFacet,
    DbtVersionRunFacet,
    ParentRunMetadata,
)
from openlineage.common.provider.dbt.polars import PolarsCatalogs, parse_polars_profile
from openlineage.common.provider.dbt.utils import (
    FRESHNESS_JOB_TYPE,
    source_freshness_message,
    source_freshness_test,
)
from openlineage.common.provider.dbt.utils import __version__ as openlineage_version
from openlineage.common.provider.fabric import canonical_fabric_endpoint
from openlineage.common.provider.snowflake import fix_account_name
from openlineage.common.utils import get_from_multiple_chains, get_from_nullable_chain
from openlineage_sql import parse as parse_sql


class Adapter(Enum):
    # This class represents supported adapters.
    BIGQUERY = "bigquery"
    SNOWFLAKE = "snowflake"
    REDSHIFT = "redshift"
    SPARK = "spark"
    POSTGRES = "postgres"
    DATABRICKS = "databricks"
    SQLSERVER = "sqlserver"
    DREMIO = "dremio"
    ATHENA = "athena"
    DUCKDB = "duckdb"
    TRINO = "trino"
    PRESTO = "presto"
    WATSONX_PRESTO = "watsonx_presto"
    GLUE = "glue"
    CLICKHOUSE = "clickhouse"
    FABRIC = "fabric"
    POLARS = "polars"

    @staticmethod
    def adapters() -> str:
        # String representation of all supported adapter names
        return ",".join([f"`{x.value}`" for x in list(Adapter)])


class SparkConnectionMethod(Enum):
    THRIFT = "thrift"
    ODBC = "odbc"
    HTTP = "http"

    @staticmethod
    def methods():
        return [x.value for x in SparkConnectionMethod]


class UnsupportedDbtCommand(Exception):
    pass


def expected_from_test_config(config: dict | None, severity: str | None) -> str:
    """Translate dbt's ``error_if``/``warn_if`` threshold into the spec's ``expected`` value.

    dbt's default is ``"!= 0"`` (any failing row trips the test) — semantically the
    expected count is 0. A non-default threshold like ``"> 10"`` is carried through
    so a consumer can distinguish "expected zero failures, got N" from "expected at
    most 10 failures, got N".
    """
    threshold_key = "warn_if" if (severity or "").lower() == "warn" else "error_if"
    threshold = (config or {}).get(threshold_key)
    if threshold is None or "".join(str(threshold).split()) == "!=0":
        return "0"
    return str(threshold)


def dbt_test_content(test_node: dict, run: dict | None = None) -> str | None:
    """The SQL a dbt test ran: compiled code from run results, then from the manifest, then raw code.

    Manifests before v7 (dbt < 1.3) name them ``compiled_sql`` and ``raw_sql``.

    A test dbt never compiled, e.g. one skipped because an upstream node failed, has no compiled code
    anywhere, so its content is the uncompiled Jinja from ``raw_code``. That is expected, not a bug: it is
    the only SQL there is for that test.
    """
    return (
        (run or {}).get("compiled_code")
        or test_node.get("compiled_code")
        or test_node.get("compiled_sql")
        or test_node.get("raw_code")
        or test_node.get("raw_sql")
        or None
    )


def dbt_test_params(test_node: dict) -> dict[str, Any]:
    """The arguments of a generic dbt test (``test_metadata.kwargs`` without the internal ``model`` one).

    Singular tests have no arguments, so they get an empty dict.
    """
    kwargs = (test_node.get("test_metadata") or {}).get("kwargs") or {}
    return {k: v for k, v in kwargs.items() if k != "model"}


def dbt_test_type(test_node: dict) -> str:
    """The classification of a dbt test, for ``Assertion.assertion`` and ``TestExecution.type``.

    Generic tests use their test name, prefixed with the package that defines it: an installed package
    (``dbt_utils.accepted_range``) or the project itself (``jaffle_shop.is_even``). dbt Core's tests are not
    prefixed (``not_null``). Singular tests (plain SQL files) are ``singular``; their name is in ``name``.
    """
    test_metadata = test_node.get("test_metadata")
    if not test_metadata:
        return "singular"
    name = test_metadata["name"]
    package = _dbt_test_macro_package(test_node, name) or test_metadata.get("namespace")
    if package and package != "dbt":
        return f"{package}.{name}"
    return name


def _dbt_test_macro_package(test_node: dict, test_name: str) -> str | None:
    """The package whose ``test_<name>`` macro a generic test runs, from the node's macro dependencies.

    dbt finds a generic test whether or not the YAML writes its package prefix, so the prefix
    (``test_metadata.namespace``) alone does not tell where the test comes from. The macro does.

    When several packages' ``test_<name>`` macros are listed, e.g. a project's test that calls the package
    test it overrides, the one dbt resolves first wins: the written prefix, then the package that declares
    the test, then any other package before dbt Core.
    """
    packages = []
    for macro_id in (test_node.get("depends_on") or {}).get("macros") or []:
        parts = macro_id.split(".")
        if len(parts) == 3 and parts[0] == "macro" and parts[1] and parts[2] == f"test_{test_name}":
            packages.append(parts[1])
    for preferred in ((test_node.get("test_metadata") or {}).get("namespace"), test_node.get("package_name")):
        if preferred and preferred in packages:
            return preferred
    return next((p for p in packages if p != "dbt"), packages[0] if packages else None)


def dbt_test_severity(test_node: dict) -> str:
    """The configured severity of a dbt test in lower case, ``error`` (dbt's default) when not set."""
    return ((test_node.get("config") or {}).get("severity") or "error").lower()


def dbt_test_status(dbt_status: str | None) -> str:
    """The test facets' ``status`` for dbt's test result status; unknown values are ``error``."""
    # dbt reports a failure that only warns as ``warn``; ``error`` means the test query failed.
    statuses = {
        "pass": "pass",
        "success": "pass",
        "fail": "fail",
        "warn": "fail",
        "error": "error",
        "runtime error": "error",
        "skipped": "skip",
    }
    return statuses.get((dbt_status or "").lower(), "error")


def dbt_test_blocks_pipeline(status: str, severity: str | None) -> bool:
    """Whether a test result fails the run: an error always does, a failure unless its severity is warn."""
    if status == "error":
        return True
    return status == "fail" and (severity or "error").lower() != "warn"


def dbt_test_applied_severity(test_node: dict, dbt_status: str | None) -> str:
    """The severity dbt applied to a test result, which can differ from the configured one.

    A ``severity: error`` test can warn (failures meet ``warn_if`` but not ``error_if``), and
    ``--warn-error`` turns a warning into a failure.
    """
    result = (dbt_status or "").lower()
    if result == "warn":
        return "warn"
    if result == "fail":
        return "error"
    return dbt_test_severity(test_node)


def _failed_on_warn_if(config: dict, message: str | None) -> bool:
    """Whether a failed ``severity: error`` test failed on ``warn_if`` alone, as ``--warn-error`` makes it."""
    # dbt Core v1 (0.20 to 1.13) writes "Got 5 results, configured to fail if > 0"; dbt Core v2 only "Error".
    match = re.search(r"configured to fail if (.+?)\s*\Z", message or "")
    if not match:
        return False

    def normalized(condition: Any) -> str:
        return "".join(str(condition).split())

    condition = normalized(match.group(1))
    warn_if = normalized(config.get("warn_if") or "!= 0")
    error_if = normalized(config.get("error_if") or "!= 0")
    return condition == warn_if and condition != error_if


def _test_result_fields(
    test_node: dict, dbt_status: str | None, failures: int | None, message: str | None
) -> tuple[str, str, str | None, str | None]:
    """The ``status``, applied ``severity``, ``actual`` and ``expected`` of a dbt test result."""
    config = test_node.get("config") or {}
    status = dbt_test_status(dbt_status)
    severity = dbt_test_applied_severity(test_node, dbt_status)
    # An errored or skipped test counted no rows; reporting 0 would read as a clean check.
    if failures is None or status not in ("pass", "fail"):
        return status, severity, None, None
    result = (dbt_status or "").lower()
    on_warn_if = (
        dbt_test_severity(test_node) == "warn"
        or result == "warn"
        or (result == "fail" and _failed_on_warn_if(config, message))
    )
    expected = expected_from_test_config(config, "warn" if on_warn_if else "error")
    return status, severity, str(failures), expected


def build_dbt_assertion(
    test_node: dict,
    *,
    name_fallback: str,
    dbt_status: str | None,
    failures: int | None = None,
    content: str | None = None,
    message: str | None = None,
) -> data_quality_assertions_dataset.Assertion:
    """The ``dataQualityAssertions`` assertion of a dbt data test, for every processor.

    ``dbt_status`` and ``message`` are dbt's test result status and message. ``name_fallback``, the test's
    unique_id, stands in for a missing name, as in the test facet.
    """
    status, severity, actual, expected = _test_result_fields(test_node, dbt_status, failures, message)
    assertion = data_quality_assertions_dataset.Assertion(
        assertion=dbt_test_type(test_node),
        name=test_node.get("name") or name_fallback,
        success=status == "pass",
        status=status,
        column=get_from_nullable_chain(test_node, ["test_metadata", "kwargs", "column_name"])
        or test_node.get("column_name"),
        severity=severity,
        actual=actual,
        expected=expected,
        description=test_node.get("description") or None,
        content=content,
    )
    if assertion.content:
        assertion.contentType = "sql"
    if params := dbt_test_params(test_node):
        assertion.params = params
    return assertion


def build_dbt_test_execution(
    test_node: dict,
    *,
    name_fallback: str,
    dbt_status: str | None,
    failures: int | None = None,
    content: str | None = None,
    message: str | None = None,
) -> test_run.TestExecution:
    """The ``test`` run facet's execution of a dbt data test; arguments as in ``build_dbt_assertion``."""
    status, severity, actual, expected = _test_result_fields(test_node, dbt_status, failures, message)
    execution = test_run.TestExecution(
        name=test_node.get("name") or name_fallback,
        status=status,
        severity=severity,
        type=dbt_test_type(test_node),
        content=content,
    )
    if execution.content:
        execution.contentType = "sql"
    if actual is not None:
        execution.actual = actual
        execution.expected = expected
    if params := dbt_test_params(test_node):
        execution.params = params
    if desc := test_node.get("description"):
        execution.description = desc
    return execution


@attr.define
class ModelNode:
    # in reality Literal["model", "test", "snapshot", "source", "seed"]
    # but way too much work to convince the type checker that it's true
    type: str
    metadata_node: dict
    catalog_node: dict | None = None


@attr.define
class DbtRun:
    started_at: str
    completed_at: str
    status: str
    inputs: list[Dataset]
    output: Dataset | None
    job_name: str
    namespace: str
    run_id: str = attr.field(factory=lambda: str(generate_new_uuid()))


@attr.define
class DbtRunResult:
    start: RunEvent
    complete: RunEvent | None = None
    fail: RunEvent | None = None
    abort: RunEvent | None = None


@attr.define
class DbtEvents:
    starts: list[RunEvent] = attr.field(factory=list)
    completes: list[RunEvent] = attr.field(factory=list)
    fails: list[RunEvent] = attr.field(factory=list)
    # Nodes that did not run, such as skipped tests.
    aborts: list[RunEvent] = attr.field(factory=list)

    def events(self):
        return self.starts + self.completes + self.fails + self.aborts

    def add(self, item: DbtRunResult | None):
        if not item:
            return
        self.starts.append(item.start)
        if item.complete:
            self.completes.append(item.complete)
        if item.fail:
            self.fails.append(item.fail)
        if item.abort:
            self.aborts.append(item.abort)

    def __iadd__(self, other):
        if isinstance(other, DbtEvents):
            self.starts += other.starts
            self.completes += other.completes
            self.fails += other.fails
            self.aborts += other.aborts
            return self
        raise NotImplementedError


@attr.define
class DbtRunContext:
    manifest: dict
    run_results: dict
    catalog: dict | None = None


class DbtArtifactProcessor:
    should_raise_on_unsupported_command = True

    def __init__(
        self,
        producer: str,
        job_namespace: str,
        skip_errors: bool = False,
        logger: logging.Logger | None = None,
        models: Sequence[str] | None = None,
        selector: str | None = None,
        openlineage_job_name: str | None = None,
    ):
        self.producer = producer
        self._dbt_run_metadata: ParentRunMetadata | None = None
        self.logger = logger or logging.getLogger(f"{self.__class__.__module__}.{self.__class__.__name__}")

        self.openlineage_job_name = openlineage_job_name
        self.job_namespace = job_namespace
        self.dataset_namespace = ""
        self.skip_errors = skip_errors
        self.run_metadata: dict[str, Any] = {}
        self.command = None
        self.full_refresh: bool | None = None
        self.models = models or []
        self.selector = selector
        self.manifest_version: int | None = None
        self.adapter_type: Adapter | None = None
        # Set for adapters that can provide a stable catalog identifier in addition to
        # the primary dataset namespace. For Athena, this is populated from the supported
        # assume-role ARN or a best-effort STS lookup; lookup failures leave it unset.
        self.dataset_symlink_namespace: str | None = None
        # dbt-polars relations live in catalogs named in the profile, so their namespace
        # is resolved per dataset from the relation's database (the catalog name).
        self.polars_catalogs: PolarsCatalogs | None = None
        # Populated by parse(); retained so manifest-declared exposures can be indexed
        # and attached to the datasets they depend on.
        self.manifest: dict[str, Any] = {}
        # Populated by parse(), so callers can use the same run_results.json the events
        # came from (for example to work out dbt's exit code) without reading it again.
        self.run_results: dict[str, Any] = {}

    @property
    def dbt_run_metadata(self):
        return self._dbt_run_metadata

    @dbt_run_metadata.setter
    def dbt_run_metadata(self, metadata: ParentRunMetadata):
        self._dbt_run_metadata = metadata

    @abstractmethod
    def get_dbt_metadata(self): ...

    def parse(self) -> DbtEvents:
        """
        Parse dbt manifest and run_result and produce OpenLineage events.
        """
        manifest, run_result, profile, catalog = self.get_dbt_metadata()
        self.manifest = manifest
        self.run_results = run_result
        self.manifest_version = self.get_schema_version(manifest)

        self.run_metadata = run_result["metadata"]
        self.extract_adapter_type(profile)
        self.extract_dataset_namespace(profile)
        if "/dbt/sources/" in (self.run_metadata.get("dbt_schema_version") or ""):
            return self.parse_source_freshness(DbtRunContext(manifest, run_result, catalog))

        self.command = run_result["args"]["which"]
        self.full_refresh = self._full_refresh_from_args(run_result["args"])

        nodes = {}
        # Filter nodes
        for name, node in manifest["nodes"].items():
            if any(name.startswith(prefix) for prefix in ("model.", "test.", "snapshot.", "seed.")):
                nodes[name] = node

        context = DbtRunContext(manifest, run_result, catalog)

        events = DbtEvents()

        if self.command not in ["run", "build", "test", "seed", "snapshot"]:
            if self.should_raise_on_unsupported_command:
                raise UnsupportedDbtCommand(
                    f"Not recognized run command {self.command} - "
                    "should be run, build, test, seed or snapshot"
                )
            else:
                return events

        if self.command in ["run", "build", "seed", "snapshot"]:
            events += self.parse_execution(context, nodes)
        if self.command in ["test", "build"]:
            events += self.parse_test(context, nodes)
        return events

    @classmethod
    def get_schema_version(cls, metadata) -> int:
        str_schema_version = get_from_nullable_chain(metadata, ["metadata", "dbt_schema_version"])
        if not isinstance(str_schema_version, str):
            msg = "dbt artifact metadata has no dbt_schema_version"
            raise ValueError(msg)
        return cls.get_version_number(str_schema_version)

    def get_query_id(self, run_result: dict[str, Any]) -> str | None:
        # Validate that there is an adapter_response in the run_result
        if "adapter_response" not in run_result:
            return None

        # Default to query_id for all Adapters
        query_id_key: str = "query_id"
        query_id: str | None

        # Use the adapter type to make sure the correct key is used
        if self.adapter_type == Adapter.BIGQUERY:
            query_id_key = "job_id"
            project_id: str | None = run_result["adapter_response"].get("project_id")
            location: str | None = run_result["adapter_response"].get("location")
            job_id: str | None = run_result["adapter_response"].get(query_id_key)
            if project_id is not None and location is not None and job_id is not None:
                query_id = f"{project_id}:{location}.{job_id}"
            else:
                query_id = job_id
        else:
            query_id = run_result["adapter_response"].get(query_id_key)

        if isinstance(query_id, str):
            # For Databricks, "N/A" could be returned if the query_id is None; catch that
            return None if query_id.lower() == "n/a" else query_id

        return query_id

    @staticmethod
    def get_version_number(version: str) -> int:
        # "https://schemas.getdbt.com/dbt/manifest/v2.json" -> "v2.json"
        file = version.split("/")[-1]
        # "v2.json" -> 2
        return int(file.split(".")[0][1:])

    def parse_execution(self, context: DbtRunContext, nodes: dict) -> DbtEvents:
        """Build START and COMPLETE/FAIL events for each model, seed, source and snapshot result."""
        events = DbtEvents()
        for run in context.run_results["results"]:
            name = run["unique_id"]

            # Pull the available query_id from the run_results
            query_id: str | None = self.get_query_id(run)

            if not any(name.startswith(prefix) for prefix in ("model.", "seed.", "source.", "snapshot.")):
                continue
            if run["status"] == "skipped":
                continue

            output_node = nodes[name]
            started_at, completed_at = self.get_timings(run["timing"])

            # dbt v2 reports a node that finished with a warning, such as an unchanged
            # dynamic table that was skipped, as "warn". It did not fail, so treat it
            # as a success rather than rejecting the status.
            # A microbatch model where only some batches worked is "partial success" (dbt 1.9+).
            # dbt exits with 1 for it, so treat it as an error.
            run_status = {"warn": "success", "partial success": "error"}.get(run["status"], run["status"])

            # (node_id, node) so exposures depending on an input can be looked up below.
            inputs: list[tuple[str, ModelNode]] = []
            for node in context.manifest["parent_map"][run["unique_id"]]:
                if node.startswith(("model.", "seed.", "snapshot.")) and node in nodes:
                    inputs.append(
                        (
                            node,
                            ModelNode(
                                type=node.split(".", 1)[0],
                                metadata_node=nodes[node],
                                catalog_node=get_from_nullable_chain(context.catalog, ["nodes", node]),
                            ),
                        )
                    )
                elif node.startswith("source."):
                    inputs.append(
                        (
                            node,
                            ModelNode(
                                type="source",
                                metadata_node=context.manifest["sources"][node],
                                catalog_node=get_from_nullable_chain(context.catalog, ["sources", node]),
                            ),
                        )
                    )

            run_id = str(generate_new_uuid())
            if name.startswith("snapshot."):
                jobType = "SNAPSHOT"
                job_name = self._format_dataset_name(
                    output_node["database"],
                    output_node["schema"],
                    self.removeprefix(run["unique_id"], "snapshot."),
                ) + (".build.snapshot" if self.command == "build" else ".snapshot")
            elif name.startswith("seed."):
                jobType = "SEED"
                job_name = self._format_dataset_name(
                    output_node["database"],
                    output_node["schema"],
                    self.removeprefix(run["unique_id"], "seed."),
                ) + (".build.seed" if self.command == "build" else ".seed")
            else:
                jobType = "MODEL"
                job_name = self._format_dataset_name(
                    output_node["database"],
                    output_node["schema"],
                    self.removeprefix(run["unique_id"], "model."),
                ) + (".build.run" if self.command == "build" else "")

            if self.manifest_version is None:
                msg = "dbt manifest version is unknown: parse() reads it before processing run results"
                raise RuntimeError(msg)
            if self.manifest_version >= 7:
                sql = output_node.get("compiled_code", None)
            else:
                # Seed nodes have no compiled SQL, and old manifests omit the key for them.
                sql = output_node.get("compiled_sql")

            job_facets: dict[str, JobFacet] = {
                "jobType": job_type_job.JobTypeJobFacet(
                    jobType=jobType,
                    integration="DBT",
                    processingType="BATCH",
                    producer=self.producer,
                ),
                "dbt_node": DbtNodeJobFacet(
                    original_file_path=output_node.get("original_file_path"),
                    database=output_node.get("database"),
                    schema=output_node.get("schema"),
                    alias=output_node.get("alias"),
                    unique_id=output_node.get("unique_id"),
                ),
            }
            if sql:
                job_facets["sql"] = sql_job.SQLJobFacet(query=sql, dialect=self.extract_dialect())

            run_facets: dict[str, RunFacet] = {}
            if tags_facet := self._build_tags_run_facet(output_node.get("tags"), output_node.get("meta")):
                run_facets["tags"] = tags_facet

            output_dataset = self.node_to_output_dataset(
                ModelNode(
                    type=jobType.lower(),
                    metadata_node=output_node,
                    catalog_node=get_from_nullable_chain(context.catalog, ["nodes", run["unique_id"]]),
                ),
                has_facets=True,
                adapter_response=run.get("adapter_response", None),
            )

            # Add column lineage if SQL is available
            if sql:
                column_lineage = self.get_column_lineage(
                    output_dataset.namespace, sql, [input_node for _, input_node in inputs]
                )
                if column_lineage:
                    if output_dataset.facets is None:
                        output_dataset.facets = {}
                    output_dataset.facets["columnLineage"] = column_lineage

            # Attach exposures only for successful builds (FAIL emits no outputs, skipped
            # nodes are filtered above).
            succeeded = run_status == "success"
            input_datasets = []
            for node_id, input_node in inputs:
                input_dataset = self.node_to_dataset(input_node, has_facets=True)
                if succeeded:
                    if input_dataset.facets is None:
                        input_dataset.facets = {}
                    input_dataset.facets.update(self._exposures_facets(node_id))
                input_datasets.append(input_dataset)

            if succeeded:
                if output_dataset.facets is None:
                    output_dataset.facets = {}
                output_dataset.facets.update(self._exposures_facets(run["unique_id"]))

            events.add(
                self.to_openlineage_events(
                    run_status,
                    started_at,
                    completed_at,
                    self.get_run(run_id=run_id, query_id=query_id, run_facets=run_facets),
                    Job(namespace=self.job_namespace, name=job_name, facets=job_facets),
                    input_datasets,
                    output_dataset,
                    error_message=run.get("message"),
                )
            )
        return events

    def parse_source_freshness(self, context: DbtRunContext) -> DbtEvents:
        """Build START and COMPLETE/FAIL events for each source in sources.json.

        dbt Core 1.7 writes a source whose freshness query failed with the query's error, and its run
        fails with that error. dbt Core 1.8 and later leave such a source out, so it gets no events.
        """
        events = DbtEvents()
        for result in context.run_results["results"]:
            unique_id = result["unique_id"]
            source = context.manifest["sources"].get(unique_id)
            if source is None:
                continue
            started_at, completed_at = self.get_timings(result.get("timing") or [])
            status = result.get("status")
            source_dataset = self.node_to_dataset(
                ModelNode(
                    type="source",
                    metadata_node=source,
                    catalog_node=get_from_nullable_chain(context.catalog, ["sources", unique_id]),
                ),
                has_facets=True,
            )
            job = Job(
                namespace=self.job_namespace,
                name=unique_id,
                facets={
                    "jobType": job_type_job.JobTypeJobFacet(
                        jobType=FRESHNESS_JOB_TYPE,
                        integration="DBT",
                        processingType="BATCH",
                        producer=self.producer,
                    ),
                    "dbt_node": DbtNodeJobFacet(
                        original_file_path=source.get("original_file_path"),
                        database=source.get("database"),
                        schema=source.get("schema"),
                        alias=source.get("alias") or source.get("identifier"),
                        unique_id=unique_id,
                    ),
                },
            )
            run_id = str(generate_new_uuid())
            start_facets: dict[str, RunFacet] = {}
            if tags_facet := self._build_tags_run_facet(source.get("tags"), source.get("meta")):
                start_facets["tags"] = tags_facet
            end_facets: dict[str, RunFacet] = {
                **start_facets,
                "test": test_run.TestRunFacet(
                    tests=[
                        source_freshness_test(
                            unique_id, source, status, result.get("max_loaded_at_time_ago_in_s")
                        )
                    ]
                ),
            }
            succeeded = status in ("pass", "warn")
            if not succeeded:
                end_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
                    message=result.get("error")
                    or source_freshness_message(
                        unique_id, source.get("source_name"), source.get("name"), status
                    ),
                    programmingLanguage="sql",
                )
            start = self._event(
                RunState.START,
                started_at,
                self.get_run(run_id=run_id, run_facets=start_facets),
                job,
                [source_dataset],
                [],
            )
            end = self._event(
                RunState.COMPLETE if succeeded else RunState.FAIL,
                completed_at,
                self.get_run(run_id=run_id, query_id=self.get_query_id(result), run_facets=end_facets),
                job,
                [source_dataset],
                [],
            )
            events.add(DbtRunResult(start, complete=end) if succeeded else DbtRunResult(start, fail=end))
        return events

    def parse_test(self, context: DbtRunContext, nodes: dict) -> DbtEvents:
        # The tests can have different timings, so just take current time
        started_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
        completed_at = datetime.datetime.now(datetime.timezone.utc).isoformat()

        assertions = self.parse_assertions(context, nodes)
        failed_test_messages = self._failed_test_messages(context, nodes)

        events = DbtEvents()
        manifest_nodes = {**context.manifest["nodes"], **context.manifest["sources"]}
        for unique_id, node in manifest_nodes.items():
            node_type = self._tested_node_type(unique_id)
            if node_type is None:
                continue
            node_assertions = assertions[unique_id]
            if len(node_assertions) == 0:
                continue

            assertion_facet = data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
                assertions=node_assertions
            )

            # The assertions belong in the dataset's facets. The inputFacets copy is only kept for
            # compatibility and will be dropped soon (#4845), so fields added since are not repeated there.
            input_assertion_facet = data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
                assertions=[
                    data_quality_assertions_dataset.Assertion(
                        assertion=a.assertion,
                        success=a.success,
                        column=a.column,
                        severity=a.severity,
                        name=a.name,
                        expected=a.expected,
                        actual=a.actual,
                    )
                    for a in node_assertions
                ]
            )
            namespace, name, dataset_facets, _ = self.extract_dataset_data(
                ModelNode(type=node_type, metadata_node=node), assertion_facet, has_facets=False
            )
            # Retains dataset facets such as the Athena Glue symlink.
            dataset_facets["dataQualityAssertions"] = assertion_facet

            # Sources keep their "source." prefix in the job name, as they always have. Only the node's own
            # prefix is removed: a project can be named "seed" or "snapshot".
            job_node_id = node["unique_id"]
            if node_type != "source":
                job_node_id = self.removeprefix(job_node_id, f"{node_type}.")
            job_name = self._format_dataset_name(node["database"], node["schema"], job_node_id) + (
                ".build.test" if self.command == "build" else ".test"
            )

            job_facets: dict[str, JobFacet] = {
                "jobType": job_type_job.JobTypeJobFacet(
                    jobType="TEST",
                    integration="DBT",
                    processingType="BATCH",
                    producer=self.producer,
                ),
                "dbt_node": DbtNodeJobFacet(
                    original_file_path=node.get("original_file_path"),
                    database=node.get("database"),
                    schema=node.get("schema"),
                    alias=node.get("alias"),
                    unique_id=node.get("unique_id"),
                ),
            }

            run_facets: dict[str, RunFacet] = {}
            if tags_facet := self._build_tags_run_facet(node.get("tags"), node.get("meta")):
                run_facets["tags"] = tags_facet

            run_id = str(generate_new_uuid())
            # FAIL when a test failed the run as dbt decides it, ABORT when none ran.
            executed = [a for a in node_assertions if a.status != "skip"]
            if not executed:
                status = "skipped"
            elif any(
                dbt_test_blocks_pipeline(a.status or ("pass" if a.success else "fail"), a.severity)
                for a in executed
            ):
                status = "error"
            else:
                status = "success"
            # Same rule as the status above: only tests that failed the run as dbt decides it count.
            # Each message gets its test name in front, as one model can have several failing tests.
            error_message = "\n".join(failed_test_messages.get(unique_id, [])) or None
            events.add(
                self.to_openlineage_events(
                    status,
                    started_at,
                    completed_at,
                    self.get_run(run_id=run_id, run_facets=run_facets),
                    Job(namespace=self.job_namespace, name=job_name, facets=job_facets),
                    [
                        InputDataset(
                            namespace=namespace,
                            name=name,
                            # TODO: drop inputFacets, keep the assertions in facets only (#4845)
                            inputFacets={"dataQualityAssertions": input_assertion_facet},
                            facets=dataset_facets,
                        )
                    ],
                    None,
                    error_message=error_message,
                )
            )

        # Emit per-test events with TestRunFacet
        parent_map = context.manifest.get("parent_map", {})
        for run in context.run_results["results"]:
            if not run["unique_id"].startswith("test."):
                continue
            test_node = nodes.get(run["unique_id"])
            if not test_node:
                continue

            # Singular tests have no test_metadata (they are plain SQL files).
            # Generic tests (not_null, unique, custom generic) have test_metadata with a name.
            # Only singular tests get a per-test run event with TestRunFacet; generic tests
            # are covered by the DataQualityAssertions dataset facet emitted in the loop above.
            if test_node.get("test_metadata") is not None:
                continue

            inputs = self._resolve_test_inputs(run["unique_id"], parent_map, manifest_nodes)
            test_obj = self._build_test_execution(run, test_node, inputs)

            # A warning doesn't fail the run; a skipped test didn't run, so its run is ABORT.
            if test_obj.status == "skip":
                run_status = "skipped"
            elif (run["status"] or "").lower() in {"pass", "success", "warn"}:
                run_status = "success"
            else:
                run_status = "error"

            run_facets_per_test: dict[str, RunFacet] = {
                "test": test_run.TestRunFacet(tests=[test_obj]),
            }
            if tags_facet := self._build_tags_run_facet(test_node.get("tags"), test_node.get("meta")):
                run_facets_per_test["tags"] = tags_facet

            job_facets_per_test: dict[str, JobFacet] = {
                "jobType": job_type_job.JobTypeJobFacet(
                    jobType="TEST",
                    integration="DBT",
                    processingType="BATCH",
                    producer=self.producer,
                ),
                "dbt_node": DbtNodeJobFacet(
                    original_file_path=test_node.get("original_file_path"),
                    database=test_node.get("database"),
                    schema=test_node.get("schema"),
                    alias=test_node.get("alias"),
                    unique_id=test_node.get("unique_id"),
                ),
            }

            events.add(
                self.to_openlineage_events(
                    run_status,
                    started_at,
                    completed_at,
                    self.get_run(run_id=str(generate_new_uuid()), run_facets=run_facets_per_test),
                    Job(namespace=self.job_namespace, name=run["unique_id"], facets=job_facets_per_test),
                    inputs,
                    None,
                    error_message=run.get("message"),
                )
            )

        return events

    def _resolve_test_inputs(
        self, unique_id: str, parent_map: dict, manifest_nodes: dict
    ) -> list[InputDataset]:
        """Return InputDatasets for the model/source/seed/snapshot parents of a test node."""
        inputs: list[InputDataset] = []
        for parent_id in parent_map.get(unique_id, []):
            ptype = self._tested_node_type(parent_id)
            if ptype is None:
                continue
            parent_node = manifest_nodes.get(parent_id)
            if parent_node:
                ns, nm, facets, _ = self.extract_dataset_data(
                    ModelNode(type=ptype, metadata_node=parent_node), None, has_facets=False
                )
                inputs.append(InputDataset(namespace=ns, name=nm, facets=facets))
        return inputs

    def _build_test_execution(
        self,
        run: dict,
        test_node: dict,
        inputs: list[InputDataset],
    ) -> test_run.TestExecution:
        """Build a TestExecution from a run result and its manifest node.

        Type, SQL content, params and description are set whether or not the test
        has parent datasets; ``inputs`` is kept for backwards compatibility.
        """
        return build_dbt_test_execution(
            test_node,
            name_fallback=run["unique_id"],
            dbt_status=run["status"],
            failures=run.get("failures"),
            content=dbt_test_content(test_node, run),
            message=run.get("message"),
        )

    @staticmethod
    def _tested_node_type(unique_id: str) -> str | None:
        """The ModelNode type of a resource a data test can check, or None for other resources."""
        for node_type in ("model", "source", "seed", "snapshot"):
            if unique_id.startswith(f"{node_type}."):
                return node_type
        return None

    @staticmethod
    def _tested_source_id(test_node: dict, parents: list[str]) -> str | None:
        """The parent source named by the ``source()`` call dbt renders into a generic test's ``model``
        argument; None unless exactly one parent matches. Table names may contain dots."""
        model = get_from_nullable_chain(test_node, ["test_metadata", "kwargs", "model"])
        if not isinstance(model, str):
            return None
        call = re.search(r"""\bsource\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)""", model)
        if not call:
            return None
        source_and_table = "{}.{}".format(*call.groups())
        matches = [
            p for p in parents if p.startswith("source.") and p.split(".", 2)[2:] == [source_and_table]
        ]
        return matches[0] if len(matches) == 1 else None

    @classmethod
    def _tested_node_ids(cls, test_id: str, test_node: dict, parent_map: dict) -> list[str]:
        """The models, sources, seeds and snapshots a data test checks; shared by artifact and live mode.

        Singular tests check every such parent. Generic tests check ``attached_node`` (none if it is not a
        dataset); dbt leaves it empty for tests on a source, so those use the ``source()`` call, and older
        manifests fall back to the last parent by id.
        """
        parents = [p for p in parent_map.get(test_id, []) if cls._tested_node_type(p)]
        if test_node.get("test_metadata") is None:
            return parents
        attached = test_node.get("attached_node")
        if attached:
            return [attached] if cls._tested_node_type(attached) else []
        if source_id := cls._tested_source_id(test_node, parents):
            return [source_id]
        return parents[-1:]

    def _failed_test_messages(self, context: DbtRunContext, nodes: dict) -> dict[str, list[str]]:
        """dbt's message for each data test that failed the run, by the id of the resource it checks.

        The message is "<test name>: <dbt message>", for example
        "not_null_orders_id: Got 3 results, configured to fail if != 0". dbt's message alone does not say
        which test failed, and the per-model test event covers all the tests of that model.

        A test counts as failed the same way the per-model test status decides it, from the severity dbt
        applied and not the configured one. So a severity warn test that fails under --warn-error counts,
        and so does a test whose query errors, while a warn result does not.
        """
        messages: dict[str, list[str]] = collections.defaultdict(list)
        for run in context.run_results["results"]:
            if not run["unique_id"].startswith("test."):
                continue
            message = run.get("message")
            if not message:
                continue
            test_node = nodes[run["unique_id"]]
            status = run["status"]
            if not dbt_test_blocks_pipeline(
                dbt_test_status(status), dbt_test_applied_severity(test_node, status)
            ):
                continue
            tested_node_ids = self._tested_node_ids(
                run["unique_id"], test_node, context.manifest["parent_map"]
            )
            for tested_node_id in tested_node_ids:
                messages[tested_node_id].append(f"{test_node.get('name') or run['unique_id']}: {message}")
        return messages

    def parse_assertions(
        self, context: DbtRunContext, nodes: dict
    ) -> dict[str, list[data_quality_assertions_dataset.Assertion]]:
        assertions = collections.defaultdict(list)
        for run in context.run_results["results"]:
            if not run["unique_id"].startswith("test."):
                continue
            test_node = nodes[run["unique_id"]]

            tested_node_ids = self._tested_node_ids(
                run["unique_id"], test_node, context.manifest["parent_map"]
            )
            if not tested_node_ids:
                # e.g. a singular test that reads no model; its test facet still has the result
                self.logger.warning(
                    "Data test %s checks no model, source, seed or snapshot", run["unique_id"]
                )
                continue

            assertion = build_dbt_assertion(
                test_node,
                name_fallback=run["unique_id"],
                dbt_status=run["status"],
                failures=run.get("failures"),
                content=dbt_test_content(test_node, run),
                message=run.get("message"),
            )
            for tested_node_id in tested_node_ids:
                assertions[tested_node_id].append(assertion)
        return assertions

    def to_openlineage_events(self, *args, **kwargs) -> DbtRunResult | None:
        try:
            return self._to_openlineage_events(*args, **kwargs)
        except Exception as e:
            if self.skip_errors:
                return None
            raise ValueError from e

    def _to_openlineage_events(
        self,
        status: str,
        started_at: str,
        completed_at: str,
        run: Run,
        job: Job,
        inputs: list[InputDataset],
        output: OutputDataset | None,
        error_message: str | None = None,
    ) -> DbtRunResult | None:
        outputs = [output] if output else []
        start = self._event(RunState.START, started_at, run, job, inputs, outputs)
        if status == "success":
            return DbtRunResult(
                start,
                complete=self._event(RunState.COMPLETE, completed_at, run, job, inputs, outputs),
            )
        elif status == "error":
            extra_run_facets: dict[str, RunFacet] = {}
            if error_message:
                extra_run_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
                    message=error_message, programmingLanguage="sql"
                )
            return DbtRunResult(
                start,
                fail=self._event(RunState.FAIL, completed_at, run, job, inputs, [], extra_run_facets),
            )
        elif status == "skipped":
            # e.g. a test skipped after an upstream failure in `dbt build`
            return DbtRunResult(
                start,
                abort=RunEvent(
                    eventType=RunState.ABORT,
                    eventTime=completed_at,
                    run=run,
                    job=job,
                    producer=self.producer,
                    inputs=inputs,
                    outputs=[],
                ),
            )
        else:
            # Should not happen?
            raise ValueError(f"Run status was {status}, should be in ['success', 'skipped', 'error']")

    def _event(
        self,
        event_type: RunState,
        event_time: str,
        run: Run,
        job: Job,
        inputs: list[InputDataset],
        outputs: list[OutputDataset],
        extra_run_facets: dict[str, RunFacet] | None = None,
    ) -> RunEvent:
        # Each event gets its own Run and Job, with its own copy of every facet. The client changes
        # the event in place during emit(): it adds facets, and it also rewrites the tags facets that
        # are already there. Shared objects would leak that from START into COMPLETE/FAIL
        # (same as apache/airflow#73655).
        return RunEvent(
            eventType=event_type,
            eventTime=event_time,
            run=Run(runId=run.runId, facets={**copy.deepcopy(run.facets or {}), **(extra_run_facets or {})}),
            job=Job(namespace=job.namespace, name=job.name, facets=copy.deepcopy(job.facets or {})),
            producer=self.producer,
            inputs=inputs,
            outputs=outputs,
        )

    def node_to_dataset(
        self,
        node: ModelNode,
        has_facets: bool = False,
    ) -> InputDataset:
        namespace, name, facets, _ = self.extract_dataset_data(node, None, has_facets)
        # inputFacets=None keeps the emitted JSON as before (no empty "inputFacets")
        return InputDataset(name=name, namespace=namespace, facets=facets, inputFacets=None)

    def node_to_output_dataset(
        self,
        node: ModelNode,
        has_facets: bool = False,
        adapter_response: dict | None = None,
    ) -> OutputDataset:
        namespace, name, facets, _ = self.extract_dataset_data(node, None, has_facets)
        if not has_facets:
            return OutputDataset(name=name, namespace=namespace, facets=facets)

        row_count = 0
        byte_count = 0
        if node.catalog_node:
            row_count = (
                get_from_multiple_chains(
                    node.catalog_node,
                    [
                        ["stats", "num_rows", "value"],  # bigquery
                        ["stats", "row_count", "value"],  # snowflake
                        ["stats", "rows", "value"],  # redshift
                    ],
                )
                or 0
            )

            byte_count = (
                get_from_multiple_chains(
                    node.catalog_node,
                    [
                        ["stats", "num_bytes", "value"],  # bigquery
                        ["stats", "bytes", "value"],  # snowflake
                    ],
                )
                or 0
            )

            if self.adapter_type == Adapter.REDSHIFT:
                # size is the number of 1MB blocks
                blocks_count = (
                    get_from_multiple_chains(
                        node.catalog_node,
                        [
                            ["stats", "size", "value"],
                        ],
                    )
                    or 0
                )
                byte_count = byte_count or blocks_count * (2**20)

        if adapter_response:
            row_count = row_count or adapter_response.get("rows_affected", 0)
            byte_count = byte_count or adapter_response.get("bytes_processed", 0)

        row_count = int(row_count)
        byte_count = int(byte_count)
        if not row_count and not byte_count:
            return OutputDataset(name=name, namespace=namespace, facets=facets)

        output_facets: dict[str, OutputDatasetFacet] = {}
        output_facets["outputStatistics"] = (
            output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
                rowCount=row_count if row_count > 0 else None,
                size=byte_count if byte_count > 0 else None,
            )
        )
        return OutputDataset(name=name, namespace=namespace, facets=facets, outputFacets=output_facets)

    def _format_dataset_name(self, database: str | None, schema: str | None, table: str) -> str:
        return ".".join(list(filter(None, [database, schema, table])))

    def extract_dataset_data(
        self,
        node: ModelNode,
        assertions: data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet | None,
        has_facets: bool = False,
    ) -> tuple[str, str, dict, dict]:
        """Resolve physical source identifiers or materialized aliases with dataset facets."""
        namespace, name = self._node_identity(node)
        facets: dict[str, DatasetFacet] = {}
        input_facets: dict[str, InputDatasetFacet] = {}
        if symlink := self._create_dataset_symlink(node):
            facets["symlinks"] = symlink
        if has_facets:
            facets["dataSource"] = datasource_dataset.DatasourceDatasetFacet(name=namespace, uri=namespace)

            documentation = node.metadata_node.get("description", "")
            if documentation:
                facets["documentation"] = documentation_dataset.DocumentationDatasetFacet(
                    description=documentation
                )

            if assertions:
                input_facets["dataQualityAssertions"] = assertions

            if node.catalog_node:
                fields = self.extract_catalog_fields(
                    node.catalog_node["columns"].values(),
                    node.metadata_node["columns"],
                )
            else:
                fields = self.extract_metadata_fields(node.metadata_node["columns"].values())
            if fields:
                facets["schema"] = schema_dataset.SchemaDatasetFacet(fields=fields)

            if owner := get_from_nullable_chain(node.metadata_node, ["meta", "owner"]):
                names = owner if isinstance(owner, list) else [owner]
                facets["ownership"] = ownership_dataset.OwnershipDatasetFacet(
                    owners=[ownership_dataset.Owner(name=name) for name in names]
                )

            if dbt_model_facet := self._create_dbt_model_dataset_facet(node):
                facets["dbt_model"] = dbt_model_facet
        return namespace, name, facets, input_facets

    @staticmethod
    def _node_table(node: ModelNode) -> str:
        if node.type == "source":
            return node.metadata_node.get("identifier") or node.metadata_node["name"]
        return node.metadata_node["alias"]

    def _node_identity(self, node: ModelNode) -> tuple[str, str]:
        """The namespace and name of the table behind a dbt node."""
        database = node.metadata_node["database"]
        if self.adapter_type == Adapter.POLARS:
            # dbt-polars stores a relation in its configured catalog, else in its database
            database = (node.metadata_node.get("config") or {}).get("catalog") or database
        return self._dataset_identity(database, node.metadata_node["schema"], self._node_table(node))

    def _polars_input_identities(
        self, inputs: Sequence[ModelNode]
    ) -> dict[tuple[str | None, str | None, str], tuple[str, str] | None]:
        """Identities of a model's inputs, keyed by how the compiled SQL names them.

        dbt renders a relation with the database of its manifest node, which for dbt-polars can
        differ from the catalog it is stored in, and the SQL may leave the database out. Looking
        names up here keeps column lineage on the same datasets as the event's inputs. A name
        that two inputs in different catalogs share maps to ``None``: it cannot be resolved.
        """
        known: dict[tuple[str | None, str | None, str], tuple[str, str] | None] = {}
        for node in inputs:
            identity = self._node_identity(node)
            for database in (node.metadata_node["database"], None):
                key = (database, node.metadata_node["schema"], self._node_table(node))
                if known.setdefault(key, identity) != identity:
                    known[key] = None
        return known

    def _polars_column_origin(
        self,
        known: dict[tuple[str | None, str | None, str], tuple[str, str] | None],
        database: str | None,
        schema: str | None,
        table: str,
    ) -> tuple[str, str]:
        """The dataset a column of the compiled SQL comes from, preferring the model's inputs."""
        key = (database, schema, table)
        if key not in known:
            return self._dataset_identity(database, schema, table)
        identity = known[key]
        if identity is None:
            raise ValueError(
                f"'{'.'.join(filter(None, key))}' names several inputs in different dbt-polars catalogs"
            )
        return identity

    def _dataset_identity(self, database: str | None, schema: str | None, table: str) -> tuple[str, str]:
        """The namespace and name of the table ``database.schema.table`` of a dbt relation."""
        if self.adapter_type == Adapter.POLARS and self.polars_catalogs:
            return self.polars_catalogs.dataset_identity(database, schema, table)
        return self.dataset_namespace, self._format_dataset_name(database, schema, table)

    def _create_dataset_symlink(self, node: ModelNode) -> symlinks_dataset.SymlinksDatasetFacet | None:
        """Create an alternate catalog identifier for an Athena dataset.

        dbt-athena identifies the catalog and Glue database separately in its
        manifest: ``database`` is the catalog (usually ``awsdatacatalog``) and
        ``schema`` is the Glue database. The AWS account is taken from the
        supported ``assume_role_arn`` when available, or resolved with a
        best-effort STS lookup. If neither path succeeds, the existing Athena
        identifier is retained and no symlink is emitted.
        """
        if self.adapter_type != Adapter.ATHENA or not self.dataset_symlink_namespace:
            return None

        database = node.metadata_node.get("schema")
        if node.type == "source":
            table = node.metadata_node.get("identifier") or node.metadata_node.get("name")
        else:
            table = node.metadata_node.get("alias")
        if not database or not table:
            return None

        return symlinks_dataset.SymlinksDatasetFacet(
            identifiers=[
                symlinks_dataset.Identifier(
                    namespace=self.dataset_symlink_namespace,
                    name=f"table/{database}/{table}",
                    type="TABLE",
                )
            ]
        )

    def _create_dbt_model_dataset_facet(self, node: ModelNode) -> DbtModelDatasetFacet | None:
        """Build a DbtModelDatasetFacet from a dbt manifest node's resolved ``config``.

        Reads ``materialized``/``access``/``owner``/``group`` from ``node.metadata_node["config"]``,
        plus the incremental rebuild config for ``materialized == "incremental"`` models.
        Returns ``None`` when the node carries none of them, so we don't attach an empty facet.
        The node's ``meta`` map is emitted separately as tags (see ``_build_tags_run_facet``).
        """
        raw_config = node.metadata_node.get("config") or {}
        model_config = DbtModelConfig(
            materialized=raw_config.get("materialized") or None,
            access=raw_config.get("access") or None,
            owner=raw_config.get("owner") or None,
            group=raw_config.get("group") or None,
        )
        if model_config.materialized == "incremental":
            model_config.incremental = self._build_incremental_config(raw_config)
        if not any(attr.astuple(model_config)):
            return None

        return DbtModelDatasetFacet(config=model_config)

    def _build_incremental_config(self, raw_config: dict) -> DbtIncrementalConfig:
        """Read the incremental rebuild config from a resolved dbt node ``config``.

        Always returns a config object so the caller can use its presence to mark a model
        incremental, even when no individual field is set.
        """
        strategy = raw_config.get("incremental_strategy") or None
        incremental = DbtIncrementalConfig(
            strategy=strategy,
            unique_key=self._to_string_list(raw_config.get("unique_key")),
            # incremental_predicates is the cross-adapter key; predicates is a Spark alias.
            incremental_predicates=(
                self._to_string_list(raw_config.get("incremental_predicates"))
                or self._to_string_list(raw_config.get("predicates"))
            ),
            on_schema_change=raw_config.get("on_schema_change") or None,
            partition_by=self._parse_partition_by(raw_config.get("partition_by")),
        )
        # Microbatch parameters apply only to the microbatch strategy. dbt resolves defaults
        # (notably lookback=1) onto every model, so gate them to avoid emitting a phantom
        # time window on merge/insert_overwrite models.
        if strategy == "microbatch":
            incremental.event_time = raw_config.get("event_time") or None
            incremental.batch_size = raw_config.get("batch_size") or None
            incremental.begin = raw_config.get("begin") or None
            lookback = raw_config.get("lookback")
            # bool is an int subclass; reject it so a stray true/false is not read as a count.
            if isinstance(lookback, int) and not isinstance(lookback, bool):
                incremental.lookback = lookback
        full_refresh = raw_config.get("full_refresh")
        if isinstance(full_refresh, bool):
            incremental.full_refresh = full_refresh
        return incremental

    @staticmethod
    def _full_refresh_from_args(args: dict) -> bool | None:
        """Read the run-wide --full-refresh flag from run_results.json args.

        Returns ``None`` when the flag is absent so the facet can omit it rather than
        report a default the invocation never set.
        """
        value = args.get("full_refresh")
        return value if isinstance(value, bool) else None

    @staticmethod
    def _to_string_list(raw: Any) -> list[str] | None:
        """Normalize a dbt config value (single string, list, or None) into a list of strings.

        Empty and non-string elements are dropped; returns ``None`` when nothing remains.
        """
        if isinstance(raw, str):
            return [raw] if raw else None
        if isinstance(raw, (list, tuple)):
            values = [element for element in raw if isinstance(element, str) and element]
            return values or None
        return None

    @staticmethod
    def _parse_partition_by(raw: Any) -> DbtPartitionBy | None:
        """Normalize dbt's polymorphic ``partition_by`` config.

        BigQuery uses an object ({field, data_type, granularity}); Spark and other adapters use a
        single column or a list of columns. Returns ``None`` when nothing is set.
        """
        if isinstance(raw, dict):
            partition = DbtPartitionBy(
                field=raw.get("field") or None,
                data_type=raw.get("data_type") or None,
                granularity=raw.get("granularity") or None,
            )
            if not any(attr.astuple(partition)):
                return None
            return partition
        columns = DbtArtifactProcessor._to_string_list(raw)
        return DbtPartitionBy(columns=columns) if columns else None

    @staticmethod
    def _meta_tag_value(value: Any) -> str:
        """Render a dbt ``meta`` value as a tag value string.

        Booleans use dbt's lowercase ``true``/``false`` (matching how plain dbt tags are emitted),
        other scalars are stringified, and nested structures fall back to compact JSON.
        """
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, str):
            return value
        if isinstance(value, (int, float)):
            return str(value)
        return json.dumps(value)

    def _build_tags_run_facet(self, tags: list | None, meta: dict | None) -> tags_run.TagsRunFacet | None:
        """Build a TagsRunFacet from a dbt node's ``tags`` and ``meta``.

        Plain dbt ``tags`` keep ``source="DBT"`` and value ``"true"``; each ``meta`` entry becomes a
        key/value tag with ``source="DBT_META"``. Returns ``None`` when there is nothing to emit.
        """
        fields = [tags_run.TagsRunFacetFields(key=tag, value="true", source="DBT") for tag in (tags or [])]
        fields += [
            tags_run.TagsRunFacetFields(key=key, value=self._meta_tag_value(value), source="DBT_META")
            for key, value in (meta or {}).items()
        ]
        return tags_run.TagsRunFacet(tags=fields) if fields else None

    @staticmethod
    def extract_metadata_fields(columns: list[dict]) -> list[schema_dataset.SchemaDatasetFacetFields]:
        """
        Extract table field info from metadata's node column info
        Should be used only in the lack of catalog's presence, as there's less
        information in metadata file than in catalog.
        """
        fields = []
        for field in columns:
            fields.append(
                schema_dataset.SchemaDatasetFacetFields(
                    name=field["name"],
                    type=field.get("data_type", None),
                    description=field.get("description", None),
                )
            )
        return fields

    @staticmethod
    def extract_catalog_fields(
        columns: list[dict], metadata_columns: dict
    ) -> list[schema_dataset.SchemaDatasetFacetFields]:
        """Extract table field info from catalog's node column info"""
        fields = []
        for field in columns:
            name = field["name"]
            type_ = field.get("type", None)
            assert isinstance(type_, str), f"Catalog field {field} type is null"
            description = get_from_nullable_chain(metadata_columns, [name, "description"])
            fields.append(
                schema_dataset.SchemaDatasetFacetFields(name=name, type=type_, description=description)
            )
        return fields

    def extract_adapter_type(self, profile: dict):
        try:
            self.adapter_type = Adapter[profile["type"].upper()]
        except KeyError:
            raise NotImplementedError(
                f"Only {Adapter.adapters()} adapters are supported right now. Passed {profile['type']}"
            )

    def extract_dataset_namespace(self, profile: dict):
        self.dataset_namespace = self.extract_namespace(profile)
        self.dataset_symlink_namespace = self._extract_dataset_symlink_namespace(profile)

    @staticmethod
    def _extract_profile_aws_account_id(profile: dict) -> str | None:
        """Extract the account ID from dbt-athena's supported role ARN setting."""
        role_arn = profile.get("assume_role_arn")
        if not isinstance(role_arn, str):
            return None
        parts = role_arn.split(":")
        if len(parts) > 4 and parts[0] == "arn" and parts[2] == "iam" and parts[4]:
            return parts[4]
        return None

    def _lookup_aws_account_id(self, profile: dict) -> str | None:
        """Best-effort account lookup using the credentials described by a dbt profile.

        dbt-athena resolves its credentials through boto3 and optionally assumes an
        IAM role. This method mirrors that resolution lazily so importing the dbt
        integration does not require boto3. Every import, credential, and network
        error is swallowed because account enrichment must never fail dbt or event
        processing.
        """
        try:
            import boto3
        except Exception as error:
            self.logger.debug(
                "Skipping Athena Glue account lookup; boto3 is unavailable (%s).",
                type(error).__name__,
            )
            return None

        try:
            region_name = profile.get("region_name")
            session = boto3.session.Session(
                aws_access_key_id=profile.get("aws_access_key_id"),
                aws_secret_access_key=profile.get("aws_secret_access_key"),
                aws_session_token=profile.get("aws_session_token"),
                region_name=region_name,
                profile_name=profile.get("aws_profile_name"),
            )

            role_arn = profile.get("assume_role_arn")
            if role_arn:
                assume_role_kwargs = {
                    "RoleArn": role_arn,
                    "RoleSessionName": profile.get("assume_role_session_name") or "dbt-athena",
                }
                if profile.get("assume_role_external_id"):
                    assume_role_kwargs["ExternalId"] = profile["assume_role_external_id"]
                if profile.get("assume_role_duration_seconds") is not None:
                    assume_role_kwargs["DurationSeconds"] = int(profile["assume_role_duration_seconds"])

                assumed_role = session.client("sts").assume_role(**assume_role_kwargs)
                credentials = assumed_role["Credentials"]
                session = boto3.session.Session(
                    aws_access_key_id=credentials["AccessKeyId"],
                    aws_secret_access_key=credentials["SecretAccessKey"],
                    aws_session_token=credentials["SessionToken"],
                    region_name=region_name,
                )

            account_id = session.client("sts").get_caller_identity().get("Account")
            if account_id is None or not str(account_id).strip():
                return None
            return str(account_id).strip()
        except Exception as error:
            self.logger.debug(
                "Skipping Athena Glue account lookup after an AWS error (%s).",
                type(error).__name__,
            )
            return None

    def _extract_dataset_symlink_namespace(self, profile: dict) -> str | None:
        if self.adapter_type != Adapter.ATHENA:
            return None

        # Avoid an AWS call when the supported assume_role_arn already exposes
        # the target account, but fall back to the effective credential identity
        # for the common aws_profile_name/default credential-chain case.
        account_id = self._extract_profile_aws_account_id(profile) or self._lookup_aws_account_id(profile)
        if not account_id:
            return None

        return f"arn:aws:glue:{profile['region_name']}:{account_id}"

    def extract_namespace(self, profile: dict) -> str:
        """Extract namespace from profile's type"""
        if self.adapter_type == Adapter.SNOWFLAKE:
            return f"snowflake://{fix_account_name(profile['account'])}"
        elif self.adapter_type == Adapter.BIGQUERY:
            return "bigquery"
        elif self.adapter_type == Adapter.REDSHIFT:
            return f"redshift://{profile['host']}:{profile['port']}"
        elif self.adapter_type == Adapter.POSTGRES:
            return f"postgres://{profile['host']}:{profile['port']}"
        elif self.adapter_type == Adapter.CLICKHOUSE:
            return f"clickhouse://{profile['host']}:{profile['port']}"
        elif self.adapter_type == Adapter.TRINO:
            return f"trino://{profile['host']}:{profile['port']}"
        elif self.adapter_type in (Adapter.PRESTO, Adapter.WATSONX_PRESTO):
            # watsonx_presto is IBM's fork of dbt-presto: same prestodb client, same namespace
            return f"presto://{profile['host']}:{profile['port']}"
        elif self.adapter_type == Adapter.DATABRICKS:
            return f"databricks://{profile['host']}"
        elif self.adapter_type == Adapter.SQLSERVER:
            return f"mssql://{profile['server']}:{profile['port']}"
        elif self.adapter_type == Adapter.FABRIC:
            return f"fabric-warehouse://{canonical_fabric_endpoint(profile['server'], profile.get('port'))}"
        elif self.adapter_type == Adapter.DREMIO:
            return f"dremio://{profile['software_host']}:{profile['port']}"
        elif self.adapter_type == Adapter.ATHENA:
            return f"awsathena://athena.{profile['region_name']}.amazonaws.com"
        elif self.adapter_type == Adapter.GLUE:
            if "account_id" in profile:
                return f"arn:aws:glue:{profile['region']}:{profile['account_id']}"
            else:
                # derive account_id from role_arn (arn:aws:iam::account_id:role/role_name)
                return f"arn:aws:glue:{profile['region']}:{profile['role_arn'].split(':')[4]}"
        elif self.adapter_type == Adapter.DUCKDB:
            return f"duckdb://{profile['path']}"
        elif self.adapter_type == Adapter.POLARS:
            # Datasets get the namespace of their own catalog (see _dataset_identity);
            # this is the default catalog's, empty when it is not supported.
            self.polars_catalogs = parse_polars_profile(profile, getattr(self, "project_dir", None))
            return self.polars_catalogs.default_namespace
        elif self.adapter_type == Adapter.SPARK:
            port = ""

            if "port" in profile:
                port = f":{profile['port']}"
            elif profile["method"] in [
                SparkConnectionMethod.HTTP.value,
                SparkConnectionMethod.ODBC.value,
            ]:
                port = ":443"
            elif profile["method"] == SparkConnectionMethod.THRIFT.value:
                port = ":10001"

            if profile["method"] in SparkConnectionMethod.methods():
                return f"spark://{profile['host']}{port}"
            else:
                raise NotImplementedError(
                    f"Connection method `{profile['method']}` is not supported for spark adapter."
                )
        else:
            raise NotImplementedError(
                f"Only {Adapter.adapters()} adapters are supported right now. Passed {profile['type']}"
            )

    def extract_dialect(self) -> str | None:
        if not self.adapter_type:
            return None
        return self.adapter_type.value.lower()

    def get_run(
        self, run_id: str, query_id: str | None = None, run_facets: dict[str, Any] | None = None
    ) -> Run:
        if run_facets is None:
            run_facets = {}

        run_facets.update(
            {
                **self.dbt_version_facet(),
                **self.dbt_run_run_facet(),
                **self.processing_engine_facet(),
            }
        )
        if self._dbt_run_metadata:
            run_facets["parent"] = self._dbt_run_metadata.to_openlineage()

        if query_id:
            run_facets["externalQuery"] = external_query_run.ExternalQueryRunFacet(
                externalQueryId=query_id, source=self.dataset_namespace
            )

        return Run(
            runId=run_id,
            facets=run_facets,
        )

    # TODO: remove after deprecation period
    def dbt_version_facet(self) -> dict[str, DbtVersionRunFacet]:
        dbt_version = self.run_metadata.get("dbt_version")
        if not dbt_version:
            return {}

        self.logger.debug(
            "dbt_version facet is deprecated, and will be removed in future versions. "
            "Use processing_engine facet instead."
        )
        return {"dbt_version": DbtVersionRunFacet(version=dbt_version)}

    @abstractmethod
    def dbt_run_run_facet(self) -> dict[str, DbtRunRunFacet]: ...

    def _exposures_manifest(self) -> dict:
        """Manifest to read ``exposures`` from (overridden where it lives elsewhere)."""
        return self.manifest

    @cached_property
    def _exposures_by_node_id(self) -> dict[str, list[DbtExposure]]:
        """Exposures indexed by each node id in their ``depends_on.nodes``.

        Lets a model's input/output datasets look up the exposures that consume them.
        """
        raw_exposures = self._exposures_manifest().get("exposures") or {}
        index: dict[str, list[DbtExposure]] = collections.defaultdict(list)
        for raw_exposure in raw_exposures.values():
            exposure = DbtExposure(
                unique_id=raw_exposure.get("unique_id"),
                name=raw_exposure.get("name"),
                type=raw_exposure.get("type"),
                url=raw_exposure.get("url"),
            )
            for node_id in get_from_nullable_chain(raw_exposure, ["depends_on", "nodes"]) or []:
                index[node_id].append(exposure)
        return dict(index)

    def _exposures_facets(self, node_id: str | None) -> dict[str, DbtExposuresDatasetFacet]:
        """Exposures dataset facet for the dataset with this node id, or empty if none.

        Applies to both a model's output and its inputs; the input case covers
        source-backed exposures, since a source only ever appears as an input.
        """
        exposures = self._exposures_by_node_id.get(node_id) if node_id else None
        return {"dbt_exposures": DbtExposuresDatasetFacet(exposures=exposures)} if exposures else {}

    def processing_engine_facet(self) -> dict[str, processing_engine_run.ProcessingEngineRunFacet]:
        dbt_version = self.run_metadata.get("dbt_version")
        if not dbt_version:
            return {}
        return {
            "processing_engine": processing_engine_run.ProcessingEngineRunFacet(
                name="dbt",
                version=dbt_version,
                openlineageAdapterVersion=openlineage_version,
            )
        }

    @staticmethod
    def get_timings(timings: list[dict]) -> tuple[str, str]:
        """Extract timing info from run_result's timing dict"""
        try:
            timing = list(filter(lambda x: x["name"] == "execute", timings))[0]
            return timing["started_at"], timing["completed_at"]
        except IndexError:
            # Run failed: there is no timing data
            timing_str = datetime.datetime.now(datetime.timezone.utc).isoformat()
            return timing_str, timing_str

    @staticmethod
    def removeprefix(string: str, prefix: str) -> str:
        if string.startswith(prefix):
            return string[len(prefix) :]
        else:
            return string[:]

    def get_column_lineage(
        self, namespace: str, compiled_sql: str, inputs: Sequence[ModelNode] = ()
    ) -> column_lineage_dataset.ColumnLineageDatasetFacet | None:
        """Parse SQL and extract column-level lineage information

        Args:
            namespace: The namespace for the column lineage
            compiled_sql: The compiled SQL to parse
            inputs: The model's inputs; dbt-polars datasets are resolved through them

        Returns:
            ColumnLineageDatasetFacet if lineage can be parsed, None otherwise
        """
        try:
            parsed = parse_sql([compiled_sql])
            known = self._polars_input_identities(inputs) if self.adapter_type == Adapter.POLARS else {}
            fields = {}
            if parsed:
                for cll_item in parsed.column_lineage:
                    input_fields = []
                    for column_meta in cll_item.lineage:
                        if not column_meta.origin:
                            continue
                        origin = column_meta.origin
                        if self.adapter_type == Adapter.POLARS:
                            field_namespace, field_dataset = self._polars_column_origin(
                                known, origin.database, origin.schema, origin.name
                            )
                        else:
                            field_namespace = namespace
                            field_dataset = self._format_dataset_name(
                                origin.database, origin.schema, origin.name
                            )
                        input_fields.append(
                            column_lineage_dataset.InputField(
                                namespace=field_namespace, name=field_dataset, field=column_meta.name
                            )
                        )
                    fields[cll_item.descendant.name] = column_lineage_dataset.Fields(inputFields=input_fields)
            if fields:
                return column_lineage_dataset.ColumnLineageDatasetFacet(fields=fields)
        except Exception as e:
            self.logger.warning(f"Failed to parse column lineage: {e}")
        return None
