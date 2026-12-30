# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
import json
import os
import sys
from unittest import mock

import pytest
from openlineage.client.event_v2 import RunState
from openlineage.common.provider.dbt.utils import CONSUME_STRUCTURED_LOGS_COMMAND_OPTION, PRODUCER
from openlineage.dbt import (
    consume_otel,
    consume_structured_logs,
    emit_live_events,
    main,
    run_results_show_failure,
)


@pytest.fixture(autouse=True)
def dbt_core_v1(monkeypatch):
    # main() detects the engine of the `dbt` on PATH; keep these tests independent of the machine.
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", lambda: (1, None))
    monkeypatch.delenv("OPENLINEAGE_DBT_SKIP_PARSE", raising=False)
    monkeypatch.delenv("DBT_PROFILE", raising=False)
    monkeypatch.delenv("DBT_ENGINE_PROFILE", raising=False)


@pytest.mark.parametrize(
    "command_line, number_of_calls",
    [
        # consume dbt structured logs
        (["dbt-ol", CONSUME_STRUCTURED_LOGS_COMMAND_OPTION, "run", "--select", "orders"], 1),
        # consume local artifacts
        (["dbt-ol", "run", "--select", "orders"], 0),
        (["dbt-ol", "--log-path", "-h", "run"], 0),
        (["dbt-ol", "run", "--log-path", "--help"], 0),
    ],
    ids=[
        "dbt_ol_consumes_structured_logs",
        "dbt_ol_consumes_local_artifacts",
        "short_help_as_log_path",
        "long_help_as_log_path",
    ],
)
def test_structured_logs(command_line: str, number_of_calls: int, monkeypatch):
    mock_consume_structured_logs = mock.MagicMock()
    mock_consume_local_artifacts = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.consume_structured_logs", mock_consume_structured_logs)
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", mock_consume_local_artifacts)
    monkeypatch.setattr("sys.argv", command_line)

    main()

    assert mock_consume_structured_logs.called == number_of_calls
    assert mock_consume_local_artifacts.called == 1 - number_of_calls


@pytest.mark.parametrize(
    "job_name_args",
    [
        ["--openlineage-dbt-job-name", "myjob"],
        ["--openlineage-dbt-job-name=myjob"],
    ],
    ids=["space_form", "equals_form"],
)
def test_main_strips_openlineage_job_name_before_dbt(job_name_args, monkeypatch):
    # The dbt-ol-only --openlineage-dbt-job-name option must be consumed by the
    # wrapper: whether it is passed as `--opt value` or `--opt=value`, it must not
    # leak into the args handed to dbt (dbt exits non-zero on an unknown option).
    mock_consume_local_artifacts = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", mock_consume_local_artifacts)
    monkeypatch.setattr("sys.argv", ["dbt-ol", "run", *job_name_args, "--select", "orders"])

    main()

    passed_args = mock_consume_local_artifacts.call_args.kwargs["args"]
    assert not any(arg.startswith("--openlineage-dbt-job-name") for arg in passed_args)
    assert mock_consume_local_artifacts.call_args.kwargs["openlineage_job_name"] == "myjob"


@pytest.mark.parametrize(
    "command_line, os_envs, function_kwargs",
    [
        (
            [
                "dbt-ol",
                CONSUME_STRUCTURED_LOGS_COMMAND_OPTION,
                "run",
                "--select",
                "orders",
                "--profiles-dir",
                "~/dbt/profiles-foo",
                "--project-dir",
                "~/dbt",
                "--target",
                "production",
                "--target-path",
                "dbt-target-1234",
                "--vars",
                '\'{"foo": "bar"}\'',
            ],
            {"OPENLINEAGE_NAMESPACE": "dbt"},
            {
                "args": [
                    "dbt",
                    "run",
                    "--select",
                    "orders",
                    "--profiles-dir",
                    "~/dbt/profiles-foo",
                    "--project-dir",
                    "~/dbt",
                    "--target",
                    "production",
                    "--target-path",
                    "dbt-target-1234",
                    "--vars",
                    '\'{"foo": "bar"}\'',
                ],
                "target": "production",
                "target_path": "dbt-target-1234",
                "project_dir": "~/dbt",
                "profile_name": None,
                "model_selector": None,
                "models": [],
            },
        )
    ],
    ids=["with_canonical_kwargs_for_consume_structured_logs"],
)
def test_consume_structured_logs(command_line, os_envs, function_kwargs, monkeypatch):
    mock_consume_structured_logs = mock.MagicMock()
    mockOpenLineageClient = mock.MagicMock()

    mock_dbt_structured_logs_processor = mock.MagicMock()
    mock_dbt_structured_logs_processor.parse = mock.MagicMock(return_value=(e for e in []))
    mockDbtStructuredLogsProcessor = mock.MagicMock(
        return_value=mock_dbt_structured_logs_processor
    )  # instance returned
    mock_dbt_structured_logs_processor.dbt_command_return_code = 0

    monkeypatch.setattr("os.environ", os_envs)
    monkeypatch.setattr("openlineage.dbt.consume_structured_logs", mock_consume_structured_logs)
    monkeypatch.setattr("sys.argv", command_line)
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mockOpenLineageClient)
    monkeypatch.setattr("openlineage.dbt.DbtStructuredLogsProcessor", mockDbtStructuredLogsProcessor)

    consume_structured_logs(**function_kwargs)

    expected_dbt_command = [
        "dbt",
        "run",
        "--select",
        "orders",
        "--profiles-dir",
        "~/dbt/profiles-foo",
        "--project-dir",
        "~/dbt",
        "--target",
        "production",
        "--target-path",
        "dbt-target-1234",
        "--vars",
        '\'{"foo": "bar"}\'',
    ]

    mockDbtStructuredLogsProcessor.assert_called_once_with(
        dbt_engine=(1, None),
        project_dir=function_kwargs["project_dir"],
        dbt_command_line=expected_dbt_command,
        producer=PRODUCER,
        target=function_kwargs["target"],
        target_path=function_kwargs["target_path"],
        job_namespace=os_envs["OPENLINEAGE_NAMESPACE"],
        profile_name=function_kwargs["profile_name"],
        logger=mock.ANY,
        models=function_kwargs["models"],
        selector=function_kwargs["model_selector"],
        openlineage_job_name=None,
    )


def _setup_local_artifacts_mocks(monkeypatch, env):
    """Wire up just enough mocks to drive consume_local_artifacts() up to the
    point where it sets ``processor.dbt_run_metadata``."""
    monkeypatch.setattr("os.environ", env)
    mock_processor = mock.MagicMock()
    mock_processor.parse.return_value.events.return_value = []
    mock_processor.run_result_path = "/nonexistent/run_results.json"
    mock_processor.job_name = "dbt-job-name"
    monkeypatch.setattr(
        "openlineage.dbt.DbtLocalArtifactProcessor", mock.MagicMock(return_value=mock_processor)
    )
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock())

    process_mock = mock.MagicMock()
    process_mock.__enter__ = mock.MagicMock(return_value=process_mock)
    process_mock.__exit__ = mock.MagicMock(return_value=None)
    process_mock.wait.return_value = 0
    monkeypatch.setattr("openlineage.dbt.subprocess.Popen", mock.MagicMock(return_value=process_mock))

    return mock_processor


def _run_results(*results):
    return {"results": [{"unique_id": uid, "status": status} for uid, status in results]}


@pytest.mark.parametrize(
    "results, expected_failure",
    [
        ([("model.p.a", "success"), ("test.p.t", "pass")], False),
        # warn does not fail a dbt run
        ([("model.p.a", "success"), ("test.p.t", "warn")], False),
        ([("model.p.a", "success"), ("model.p.b", "error")], True),
        ([("test.p.t", "pass"), ("test.p.u", "fail")], True),
        ([("model.p.a", "runtime error")], True),
        # microbatch model where some batches failed
        ([("model.p.a", "partial success")], True),
        # dbt counts skipped nodes as failures, except exposures
        ([("model.p.a", "success"), ("model.p.b", "skipped")], True),
        ([("model.p.a", "success"), ("exposure.p.dashboard", "skipped")], False),
        ([("model.p.a", "no-op")], False),
        ([], False),
    ],
)
def test_run_results_show_failure(results, expected_failure):
    assert run_results_show_failure(_run_results(*results)) is expected_failure


def _send_events(tmp_path, monkeypatch, run_results=None, parse_error=None):
    """Run consume_local_artifacts in send-events mode with parse() mocked to load run_results."""
    from openlineage.dbt import consume_local_artifacts

    processor = _setup_local_artifacts_mocks(monkeypatch, {"OPENLINEAGE_NAMESPACE": "dbt"})
    path = tmp_path / "run_results.json"
    path.write_text("{}")
    processor.run_result_path = str(path)

    def parse():
        processor.run_results = run_results
        if parse_error:
            raise parse_error
        return mock.MagicMock(events=mock.MagicMock(return_value=[]))

    processor.parse.side_effect = parse
    client = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock(return_value=client))
    popen = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.subprocess.Popen", popen)

    return_code = consume_local_artifacts(
        args=["send-events"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )
    assert not popen.called
    emitted = [call.args[0].eventType for call in client.emit.call_args_list]
    return return_code, emitted


@pytest.mark.parametrize(
    "results, expected_event_type",
    [
        ([("model.p.a", "success"), ("model.p.b", "error")], RunState.FAIL),
        ([("model.p.a", "partial success")], RunState.FAIL),
        ([("model.p.a", "success"), ("test.p.t", "warn")], RunState.COMPLETE),
    ],
)
def test_send_events_picks_wrapping_event_from_run_results_but_exits_0(
    tmp_path, monkeypatch, results, expected_event_type
):
    """send-events does not run dbt, so run_results.json that parse() loaded only decides COMPLETE
    or FAIL for the wrapping event. It still exits 0 once the events are sent: it usually runs as a
    post-step after dbt failed, and a nonzero exit would fail that step and could make it retry."""
    return_code, emitted = _send_events(tmp_path, monkeypatch, _run_results(*results))

    assert return_code == 0
    assert emitted == [RunState.START, expected_event_type]


def test_send_events_for_unsupported_command_exits_0(tmp_path, monkeypatch):
    from openlineage.common.provider.dbt import UnsupportedDbtCommand

    return_code, emitted = _send_events(
        tmp_path,
        monkeypatch,
        _run_results(("model.p.a", "error")),
        parse_error=UnsupportedDbtCommand("Not recognized run command compile"),
    )

    assert return_code == 0
    assert emitted == [RunState.START, RunState.FAIL]


def test_send_events_unreadable_run_results_is_not_silent(tmp_path, monkeypatch):
    """A broken run_results.json fails in parse(), the one place it is read, instead of
    quietly turning into a COMPLETE event first."""
    with pytest.raises(json.JSONDecodeError):
        _send_events(tmp_path, monkeypatch, parse_error=json.JSONDecodeError("Expecting value", "", 0))


def test_consume_local_artifacts_propagates_root_parent_metadata(monkeypatch):
    """Regression: child node events must keep the orchestrator's root parent so
    backends can stitch the full Airflow → dbt-run → node lineage chain."""
    from openlineage.dbt import consume_local_artifacts

    parent_namespace = "airflow"
    parent_job = "airflow-dag.task"
    parent_run_id = "f99310b4-3c3c-1a1a-2b2b-c1b95c24ff11"
    env = {
        "OPENLINEAGE_NAMESPACE": "dbt",
        "OPENLINEAGE_PARENT_ID": f"{parent_namespace}/{parent_job}/{parent_run_id}",
    }
    processor = _setup_local_artifacts_mocks(monkeypatch, env)

    consume_local_artifacts(
        args=["dbt", "run"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )

    # Child events use processor.dbt_run_metadata as their parent facet — root must
    # point at the orchestrator that started us, not be left blank.
    md = processor.dbt_run_metadata
    assert md.root_parent_run_id == parent_run_id
    assert md.root_parent_job_name == parent_job
    assert md.root_parent_job_namespace == parent_namespace


def test_consume_local_artifacts_reads_parent_from_openlineage_context(monkeypatch):
    """OPENLINEAGE_CONTEXT alone must identify the parent: it is the standardized
    replacement for OPENLINEAGE_PARENT_ID, so an orchestrator that only sets the
    new variable still has to end up as the parent of the dbt run."""
    from openlineage.dbt import consume_local_artifacts

    parent_namespace = "airflow"
    parent_job = "airflow-dag.task"
    parent_run_id = "dddddddd-0000-0000-0000-000000000004"
    env = {
        "OPENLINEAGE_NAMESPACE": "dbt",
        "OPENLINEAGE_CONTEXT": json.dumps(
            {
                "parent": {
                    "run": {"runId": parent_run_id},
                    "job": {"namespace": parent_namespace, "name": parent_job},
                }
            }
        ),
    }
    processor = _setup_local_artifacts_mocks(monkeypatch, env)

    consume_local_artifacts(
        args=["dbt", "run"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )

    md = processor.dbt_run_metadata
    assert md.root_parent_run_id == parent_run_id
    assert md.root_parent_job_name == parent_job
    assert md.root_parent_job_namespace == parent_namespace


def test_consume_local_artifacts_root_when_no_external_parent(monkeypatch):
    """When no orchestrator wraps dbt-ol, the dbt run is itself the root —
    so child events get root pointing at the dbt-run wrapper."""
    from openlineage.dbt import consume_local_artifacts

    env = {"OPENLINEAGE_NAMESPACE": "dbt"}  # no OPENLINEAGE_PARENT_ID
    processor = _setup_local_artifacts_mocks(monkeypatch, env)

    consume_local_artifacts(
        args=["dbt", "run"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )

    md = processor.dbt_run_metadata
    # Root falls back to the wrapper's own start event.
    assert md.root_parent_run_id == md.run_id
    assert md.root_parent_job_name == md.job_name
    assert md.root_parent_job_namespace == md.job_namespace


def test_consume_local_artifacts_explicit_root_different_from_parent(monkeypatch):
    """When OPENLINEAGE_ROOT_PARENT_ID is provided and distinct from the immediate
    parent, child events must use root values — not parent values — for the root field."""
    from openlineage.dbt import consume_local_artifacts

    parent_namespace = "airflow"
    parent_job = "airflow-dag.task"
    parent_run_id = "aaaaaaaa-0000-0000-0000-000000000001"
    root_namespace = "prefect"
    root_job = "root-flow"
    root_run_id = "bbbbbbbb-0000-0000-0000-000000000002"
    env = {
        "OPENLINEAGE_NAMESPACE": "dbt",
        "OPENLINEAGE_PARENT_ID": f"{parent_namespace}/{parent_job}/{parent_run_id}",
        "OPENLINEAGE_ROOT_PARENT_ID": f"{root_namespace}/{root_job}/{root_run_id}",
    }
    processor = _setup_local_artifacts_mocks(monkeypatch, env)

    consume_local_artifacts(
        args=["dbt", "run"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )

    md = processor.dbt_run_metadata
    # Root must reflect the explicit root, not the immediate parent.
    assert md.root_parent_run_id == root_run_id
    assert md.root_parent_job_name == root_job
    assert md.root_parent_job_namespace == root_namespace
    # Immediate parent stays as-is.
    assert md.run_id != root_run_id
    assert md.job_name != root_job


def test_consume_local_artifacts_partial_root_falls_back_to_parent(monkeypatch):
    """When OPENLINEAGE_ROOT_PARENT_ID is malformed (not all three identifiers
    present), root info must not be partially applied — it should fall back
    entirely to the immediate parent values."""
    from openlineage.dbt import consume_local_artifacts

    parent_namespace = "airflow"
    parent_job = "airflow-dag.task"
    parent_run_id = "cccccccc-0000-0000-0000-000000000003"
    env = {
        "OPENLINEAGE_NAMESPACE": "dbt",
        "OPENLINEAGE_PARENT_ID": f"{parent_namespace}/{parent_job}/{parent_run_id}",
        "OPENLINEAGE_ROOT_PARENT_ID": "invalid-not-three-parts",
    }
    processor = _setup_local_artifacts_mocks(monkeypatch, env)

    consume_local_artifacts(
        args=["dbt", "run"],
        target=None,
        target_path=None,
        project_dir="./",
        profile_name=None,
        model_selector=None,
        models=[],
    )

    md = processor.dbt_run_metadata
    # Partial root data must not bleed into result; fall back to the parent entirely.
    assert md.root_parent_run_id == parent_run_id
    assert md.root_parent_job_name == parent_job
    assert md.root_parent_job_namespace == parent_namespace


# stands in for dbt: while it runs, another dbt invocation sharing target/ is halfway through
# rewriting manifest.json, so loading the manifest raises a JSONDecodeError
FAKE_DBT_SCRIPT = """
import json, os, sys, time

def log(name, data):
    if "--log-path" not in sys.argv:
        return
    info = {"name": name, "ts": "2026-01-01T00:00:00.000000Z", "invocation_id": "1234", "msg": name}
    log_path = sys.argv[sys.argv.index("--log-path") + 1]
    with open(os.path.join(log_path, "dbt.log"), "a") as f:
        f.write(json.dumps({"info": info, "data": data}) + "\\n")

log("MainReportVersion", {"version": "v1.12.6"})
os.makedirs(os.path.join(os.environ["FAKE_DBT_PROJECT"], "target"), exist_ok=True)
with open(os.path.join(os.environ["FAKE_DBT_PROJECT"], "target", "manifest.json"), "w") as f:
    f.write('{"metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"}, "nod')
log("ArtifactWritten", {"artifact_type": "WritableManifest"})
time.sleep(1)
exit_code = int(os.environ["FAKE_DBT_EXIT_CODE"])
log("CommandCompleted", {"success": exit_code == 0, "completed_at": "2026-01-01T00:00:01.000000Z"})
with open(os.path.join(os.environ["FAKE_DBT_PROJECT"], "done"), "w") as f:
    f.write(" ".join(sys.argv[1:]))
sys.exit(exit_code)
"""


@pytest.fixture
def fake_dbt_project(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "dbt_project.yml").write_text("name: fake\nprofile: fake\n")
    (project / "profiles.yml").write_text(
        "fake:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n      path: fake.duckdb\n"
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_dbt = bin_dir / "dbt"
    fake_dbt.write_text(f"#!{sys.executable}\n{FAKE_DBT_SCRIPT}")
    fake_dbt.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_DBT_PROJECT", str(project))
    return project


def consume_structured_logs_with_fake_dbt(project, dbt_args, monkeypatch):
    client = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock(return_value=client))
    return_code = consume_structured_logs(
        args=["dbt", *dbt_args, "--project-dir", str(project), "--profiles-dir", str(project)],
        target=None,
        target_path=None,
        project_dir=str(project),
        profile_name=None,
        model_selector=None,
        models=[],
    )
    emitted = [call.args[0].eventType.value for call in client.emit.call_args_list]
    return return_code, emitted


@pytest.mark.parametrize("dbt_exit_code", [0, 1], ids=["dbt_success", "dbt_failure"])
def test_consume_structured_logs_returns_dbt_exit_code_when_event_parsing_fails(
    dbt_exit_code, fake_dbt_project, tmp_path, monkeypatch
):
    monkeypatch.setenv("FAKE_DBT_EXIT_CODE", str(dbt_exit_code))

    return_code, emitted = consume_structured_logs_with_fake_dbt(
        fake_dbt_project, ["run", "--log-path", str(tmp_path / "logs")], monkeypatch
    )

    assert (fake_dbt_project / "done").exists(), "dbt-ol stopped waiting for the dbt process"
    assert return_code == dbt_exit_code
    assert emitted == ["START", "COMPLETE" if dbt_exit_code == 0 else "FAIL"]


@pytest.mark.parametrize("dbt_exit_code", [0, 1], ids=["dbt_success", "dbt_failure"])
def test_consume_structured_logs_runs_unsupported_command_without_lineage(
    dbt_exit_code, fake_dbt_project, monkeypatch
):
    monkeypatch.setenv("FAKE_DBT_EXIT_CODE", str(dbt_exit_code))

    return_code, emitted = consume_structured_logs_with_fake_dbt(
        fake_dbt_project, ["run-operation", "my_macro"], monkeypatch
    )

    assert (fake_dbt_project / "done").read_text().startswith("run-operation my_macro")
    assert return_code == dbt_exit_code
    assert emitted == []


@pytest.mark.parametrize(
    "argv, skip_parse_env, expected_args, expected_skip_parse",
    [
        (["dbt-ol", "build", "--select", "orders"], None, ["build", "--select", "orders"], False),
        # --consume-structured-logs changes nothing on dbt Core v2 and is not passed to dbt
        (["dbt-ol", CONSUME_STRUCTURED_LOGS_COMMAND_OPTION, "build"], None, ["build"], False),
        (
            ["dbt-ol", "build", "--ol-skip-parse", "--select", "orders"],
            None,
            ["build", "--select", "orders"],
            True,
        ),
        (["dbt-ol", "build"], "true", ["build"], True),
    ],
)
def test_dbt_core_v2_always_consumes_otel(
    argv, skip_parse_env, expected_args, expected_skip_parse, monkeypatch
):
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", lambda: (2, "2.0.8"))
    if skip_parse_env:
        monkeypatch.setenv("OPENLINEAGE_DBT_SKIP_PARSE", skip_parse_env)
    consume_otel = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.consume_otel", consume_otel)
    monkeypatch.setattr("openlineage.dbt.consume_structured_logs", mock.MagicMock(side_effect=AssertionError))
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", mock.MagicMock(side_effect=AssertionError))
    monkeypatch.setattr("sys.argv", argv)

    assert main() == 0

    kwargs = consume_otel.call_args.kwargs
    assert kwargs["args"] == expected_args
    assert kwargs["skip_parse"] is expected_skip_parse


@pytest.mark.parametrize("args", [["source", "freshness"], ["freshness"]])
def test_freshness_consumes_otel_on_dbt_core_v2(args, monkeypatch):
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", lambda: (2, "2.0.13"))
    consume_otel = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.consume_otel", consume_otel)
    monkeypatch.setattr("openlineage.dbt.run_dbt_untouched", mock.MagicMock(side_effect=AssertionError))
    monkeypatch.setattr("sys.argv", ["dbt-ol", *args])

    assert main() == 0

    assert consume_otel.call_args.kwargs["args"] == args


@pytest.mark.parametrize(
    "argv, consume",
    [
        (["dbt-ol", "source", "freshness"], "consume_local_artifacts"),
        (
            ["dbt-ol", CONSUME_STRUCTURED_LOGS_COMMAND_OPTION, "source", "freshness"],
            "consume_structured_logs",
        ),
    ],
)
def test_source_freshness_is_consumed_on_dbt_core_v1(argv, consume, monkeypatch):
    for other in {"consume_otel", "consume_structured_logs", "consume_local_artifacts"} - {consume}:
        monkeypatch.setattr(f"openlineage.dbt.{other}", mock.MagicMock(side_effect=AssertionError))
    consumer = mock.MagicMock(return_value=1)
    monkeypatch.setattr(f"openlineage.dbt.{consume}", consumer)
    monkeypatch.setattr("openlineage.dbt.run_dbt_untouched", mock.MagicMock(side_effect=AssertionError))
    monkeypatch.setattr("sys.argv", argv)

    assert main() == 1
    assert consumer.call_args.kwargs["args"][-2:] == ["source", "freshness"]


@pytest.mark.parametrize(
    "args, dbt_command_line",
    [
        (["run", "--profiles-dir", "profiles"], None),
        (
            ["source", "freshness", "--profiles-dir", "profiles"],
            ["dbt", "source", "freshness", "--profiles-dir", "profiles"],
        ),
    ],
)
def test_consume_local_artifacts_gives_the_command_line_only_to_source_freshness(
    args, dbt_command_line, monkeypatch
):
    from openlineage.dbt import consume_local_artifacts

    processor_class = mock.MagicMock(side_effect=RuntimeError)
    monkeypatch.setattr("openlineage.dbt.DbtLocalArtifactProcessor", processor_class)
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock())

    with pytest.raises(RuntimeError):
        consume_local_artifacts(
            args=args,
            target=None,
            target_path=None,
            project_dir="./",
            profile_name=None,
            model_selector=None,
            models=[],
        )

    assert processor_class.call_args.kwargs["dbt_command_line"] == dbt_command_line


@pytest.mark.parametrize(
    "sources_json, emitted_events",
    [("missing", 0), ("left by an earlier run", 0), ("written by this run", 2)],
)
def test_source_freshness_on_dbt_core_v1_emits_only_for_a_sources_json_from_this_run(
    sources_json, emitted_events, monkeypatch, tmp_path
):
    from openlineage.dbt import consume_local_artifacts

    (tmp_path / "dbt_project.yml").write_text("name: project\nprofile: project\n")
    target = tmp_path / "target"
    target.mkdir()
    if sources_json == "left by an earlier run":
        (target / "sources.json").write_text("{}")
        os.utime(target / "sources.json", (0, 0))

    def run_dbt(*args, **kwargs):
        (target / "run_results.json").write_text("{}")
        if sources_json == "written by this run":
            (target / "sources.json").write_text("{}")
        process = mock.MagicMock()
        process.__enter__.return_value = process
        process.wait.return_value = 0
        return process

    monkeypatch.setattr("openlineage.dbt.time", mock.Mock(time=lambda: 1000.0))
    monkeypatch.setattr("openlineage.dbt.subprocess.Popen", run_dbt)
    client = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock(return_value=client))
    parse = mock.MagicMock()
    parse.return_value.events.return_value = []
    monkeypatch.setattr("openlineage.dbt.DbtLocalArtifactProcessor.parse", parse)

    return_code = consume_local_artifacts(
        args=["source", "freshness"],
        target=None,
        target_path=None,
        project_dir=str(tmp_path),
        profile_name=None,
        model_selector=None,
        models=[],
    )

    assert return_code == 0
    assert client.emit.call_count == emitted_events


def test_skip_parse_flag_is_removed_on_dbt_core_v1(monkeypatch):
    consume_local_artifacts = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", consume_local_artifacts)
    monkeypatch.setattr("sys.argv", ["dbt-ol", "run", "--ol-skip-parse"])

    main()

    assert consume_local_artifacts.call_args.kwargs["args"] == ["run"]


@pytest.mark.parametrize(
    "args", [["send-events"], ["-qtprod", "send-events"], ["send-events", "--log-path", "-h"]]
)
def test_send_events_does_not_detect_the_engine(args, monkeypatch):
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", mock.MagicMock(side_effect=AssertionError))
    consume_local_artifacts = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", consume_local_artifacts)
    monkeypatch.setattr("sys.argv", ["dbt-ol", *args])

    main()

    assert consume_local_artifacts.called


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_send_events_help_does_not_replay(flag, monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["dbt-ol", "send-events", flag])
    for name in ("detect_dbt_engine", "get_dbt_project_dir", "consume_local_artifacts"):
        monkeypatch.setattr(f"openlineage.dbt.{name}", mock.MagicMock(side_effect=AssertionError))

    assert main() == 0
    assert "Usage: dbt-ol send-events" in capsys.readouterr().out


def _consume_otel(args, project_dir):
    return consume_otel(
        args=args,
        target=None,
        target_path=None,
        project_dir=project_dir,
        profile_name=None,
        model_selector=None,
        models=[],
    )


@pytest.mark.parametrize(
    "engine, engine_profile, args, expected",
    [
        ((1, "1.7.20"), None, [], None),
        ((1, "1.7.20"), "engine", ["--profile", "cli"], "cli"),
        ((1, "1.8.0"), "engine", [], "legacy"),
        ((1, "1.10.23"), "engine", [], "legacy"),
        ((1, "1.11.0"), None, [], "legacy"),
        ((1, "1.11.0"), "engine", [], "engine"),
        ((2, None), "engine", [], "engine"),
        ((1, "1.11.0"), "engine", ["--profile", "cli"], "cli"),
    ],
)
def test_profile_from_environment_unless_overridden(engine, engine_profile, args, expected, monkeypatch):
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", lambda: engine)
    monkeypatch.setenv("DBT_PROFILE", "legacy")
    if engine_profile:
        monkeypatch.setenv("DBT_ENGINE_PROFILE", engine_profile)
    monkeypatch.setattr("sys.argv", ["dbt-ol", "--log-level", "debug", "run", *args])
    consume = mock.MagicMock()
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", consume)
    monkeypatch.setattr("openlineage.dbt.consume_otel", consume)

    main()
    assert consume.call_args.kwargs["profile_name"] == expected


@pytest.mark.parametrize(
    "args, dbt_args",
    [
        (["init"], ["init"]),
        (["init", "demo", "-s", "-q"], ["init", "demo", "-s", "-q"]),
        (["deps"], ["deps"]),
        (["debug"], ["debug"]),
        (["--version"], ["--version"]),
        (["--log-level", "debug", "run", "--help"], ["--log-level", "debug", "run", "--help"]),
        (["build", "-h"], ["build", "-h"]),
        (["docs", "generate", "--ol-skip-parse"], ["docs", "generate"]),
        ([CONSUME_STRUCTURED_LOGS_COMMAND_OPTION, "deps"], ["deps"]),
        # `run` here is the value of --log-path, not the command
        (["debug", "--log-path", "run"], ["debug", "--log-path", "run"]),
    ],
)
def test_commands_without_lineage_run_untouched_without_detecting_the_engine(args, dbt_args, monkeypatch):
    # The same on both engines: the engine isn't detected, and the project isn't read.
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", mock.MagicMock(side_effect=AssertionError))
    for consume in ("consume_otel", "consume_structured_logs", "consume_local_artifacts"):
        monkeypatch.setattr(f"openlineage.dbt.{consume}", mock.MagicMock(side_effect=AssertionError))
    run_untouched = mock.MagicMock(return_value=4)
    monkeypatch.setattr("openlineage.dbt.run_dbt_untouched", run_untouched)
    monkeypatch.setattr("sys.argv", ["dbt-ol", *args])

    assert main() == 4
    assert run_untouched.call_args.args[0] == ["dbt", *dbt_args]


@pytest.mark.parametrize(
    "dbt_project_yml",
    [None, "name: p\nversion: '1'\n"],  # no dbt_project.yml; one without a profile
    ids=["missing_project", "project_without_profile"],
)
def test_dbt_core_v2_runs_dbt_when_the_project_cannot_be_read(dbt_project_yml, monkeypatch, tmp_path, caplog):
    if dbt_project_yml is not None:
        (tmp_path / "dbt_project.yml").write_text(dbt_project_yml)
    run_untouched = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.run_dbt_untouched", run_untouched)
    monkeypatch.setattr("openlineage.dbt.emit_live_events", mock.MagicMock(side_effect=AssertionError))

    assert _consume_otel(["build", "--select", "orders"], str(tmp_path)) == 0
    assert run_untouched.call_args.args[0] == ["dbt", "build", "--select", "orders"]
    assert "could not read the dbt project" in caplog.text


def test_dbt_core_v2_forced_quit_exits_like_a_ctrl_c(monkeypatch, tmp_path, caplog):
    (tmp_path / "dbt_project.yml").write_text("name: p\nversion: '1'\nprofile: p\n")
    monkeypatch.setattr("openlineage.dbt.DbtOtelProcessor", mock.MagicMock())
    monkeypatch.setattr("openlineage.dbt.emit_live_events", mock.MagicMock(side_effect=KeyboardInterrupt))

    assert _consume_otel(["build"], str(tmp_path)) == 130
    assert "stopped without waiting for dbt" in caplog.text


def test_emit_live_events_cleans_up_when_interrupted_while_sending(monkeypatch):
    cleaned_up = []

    def parse():
        try:
            yield mock.MagicMock()
            yield mock.MagicMock()
        finally:
            cleaned_up.append(True)  # waits for dbt and removes the temporary directory

    processor = mock.MagicMock(parse=parse)
    client = mock.MagicMock()
    client.emit.side_effect = KeyboardInterrupt  # the second Ctrl-C arrives while an event is sent
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock(return_value=client))

    with pytest.raises(KeyboardInterrupt):
        emit_live_events(processor, mock.MagicMock())
    assert cleaned_up == [True]
    client.close.assert_called_once_with(timeout=30)


def test_emit_live_events_logs_failed_emit_of_event_without_event_type(monkeypatch):
    event = mock.MagicMock(eventType=None)

    def parse():
        yield event

    processor = mock.MagicMock(parse=parse, dbt_command_return_code=0)
    client = mock.MagicMock()
    client.emit.side_effect = RuntimeError("backend down")
    monkeypatch.setattr("openlineage.dbt.OpenLineageClient", mock.MagicMock(return_value=client))
    logger = mock.MagicMock()

    assert emit_live_events(processor, logger) == 0
    message, event_type, run_id, error = logger.warning.call_args.args
    assert message.startswith("OpenLineage client failed to emit event")
    assert event_type is None
    assert run_id is event.run.runId
    assert str(error) == "backend down"


@pytest.mark.parametrize("mode", ["artifacts", "structured", "otel"])
def test_main_passes_environment_project_to_each_mode(monkeypatch, tmp_path, mode):
    """Every processing mode receives the project selected through the environment."""
    project = tmp_path / "analytics"
    project.mkdir()
    monkeypatch.setenv("DBT_PROJECT_DIR", str(project))
    monkeypatch.delenv("DBT_ENGINE_PROJECT_DIR", raising=False)
    handler = mock.MagicMock(return_value=0)
    name = {
        "artifacts": "consume_local_artifacts",
        "structured": "consume_structured_logs",
        "otel": "consume_otel",
    }[mode]
    monkeypatch.setattr(f"openlineage.dbt.{name}", handler)
    monkeypatch.setattr(
        "openlineage.dbt.detect_dbt_engine", lambda: (2, "2.0.8") if mode == "otel" else (1, None)
    )
    args = ["dbt-ol", "run"]
    if mode == "structured":
        args.append("--consume-structured-logs")
    monkeypatch.setattr("sys.argv", args)
    assert main() == 0
    assert handler.call_args.kwargs["project_dir"] == str(project)


@pytest.mark.parametrize(
    "engine, args, handler, expected",
    [
        ((1, "1.7.20"), [], "consume_local_artifacts", None),
        ((1, "1.8.0"), [], "consume_local_artifacts", "legacy"),
        ((1, "1.11.0"), [], "consume_local_artifacts", "engine"),
        ((1, "1.11.0"), ["--consume-structured-logs"], "consume_structured_logs", "engine"),
        ((2, None), [], "consume_otel", "engine"),
        ((1, "1.11.0"), ["-t", "cli"], "consume_local_artifacts", "cli"),
    ],
)
def test_target_from_environment(engine, args, handler, expected, monkeypatch):
    monkeypatch.setattr("openlineage.dbt.detect_dbt_engine", lambda: engine)
    monkeypatch.setenv("DBT_TARGET", "legacy")
    monkeypatch.setenv("DBT_ENGINE_TARGET", "engine")
    monkeypatch.setattr("sys.argv", ["dbt-ol", "run", *args])
    consume = mock.MagicMock()
    monkeypatch.setattr(f"openlineage.dbt.{handler}", consume)

    main()
    assert consume.call_args.kwargs["target"] == expected


@pytest.mark.parametrize("command", ["run", "send-events"])
def test_engine_project_directory_does_not_repeat_detection(monkeypatch, tmp_path, command):
    """Runs detect dbt once; artifact replay selects its project without detecting dbt at all."""
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    monkeypatch.setenv("DBT_ENGINE_PROJECT_DIR", str(tmp_path))
    monkeypatch.setattr("sys.argv", ["dbt-ol", command])
    handler = mock.MagicMock(return_value=0)
    monkeypatch.setattr("openlineage.dbt.consume_local_artifacts", handler)
    with (
        mock.patch("openlineage.dbt.detect_dbt_engine", return_value=(1, "1.11.0")) as detect,
        mock.patch("openlineage.common.provider.dbt.utils.detect_dbt_engine", side_effect=AssertionError),
    ):
        assert main() == 0
    assert detect.call_count == (1 if command == "run" else 0)
    assert handler.call_args.kwargs["project_dir"] == str(tmp_path)
