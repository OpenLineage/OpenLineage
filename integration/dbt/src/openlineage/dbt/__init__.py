#!/usr/bin/env python
#
# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import logging
import logging.config
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

from openlineage.client.client import OpenLineageClient
from openlineage.client.event_v2 import Job, Run, RunEvent, RunState
from openlineage.client.facet_v2 import job_type_job
from openlineage.client.uuid import generate_new_uuid
from openlineage.common.provider.dbt import (
    DbtLocalArtifactProcessor,
    ParentRunMetadata,
    UnsupportedDbtCommand,
)
from openlineage.common.provider.dbt.live_events import DbtLiveProcessor
from openlineage.common.provider.dbt.otel_processor import DbtOtelProcessor, run_dbt_untouched
from openlineage.common.provider.dbt.structured_logs import DbtStructuredLogsProcessor
from openlineage.common.provider.dbt.utils import (
    CONSUME_STRUCTURED_LOGS_COMMAND_OPTION,
    HANDLED_COMMANDS,
    OL_SKIP_PARSE_ENV,
    OL_SKIP_PARSE_OPTION,
    OPENLINEAGE_DBT_JOB_NAME_OPTION,
    PRODUCER,
    __version__,
    detect_dbt_engine,
    get_dbt_command,
    get_dbt_env_var,
    get_dbt_project_dir,
    get_parent_run_metadata,
    has_dbt_help,
    is_freshness_command,
    is_truthy,
)
from openlineage.common.utils import (
    has_command_line_option,
    parse_multiple_args,
    parse_single_arg,
    remove_command_line_option,
)
from tqdm import tqdm

JOB_TYPE_FACET = job_type_job.JobTypeJobFacet(
    jobType="JOB",
    integration="DBT",
    processingType="BATCH",
    producer=PRODUCER,
)


def dbt_run_event(
    state: RunState,
    job_name: str,
    job_namespace: str,
    run_id: str | None = None,
    parent: ParentRunMetadata | None = None,
) -> RunEvent:
    return RunEvent(
        eventType=state,
        eventTime=datetime.now(timezone.utc).isoformat(),
        run=Run(
            runId=run_id or str(generate_new_uuid()),
            facets={"parent": parent.to_openlineage()} if parent else {},
        ),
        job=Job(
            namespace=parent.job_namespace if parent else job_namespace,
            name=job_name,
            facets={"jobType": JOB_TYPE_FACET},
        ),
        producer=PRODUCER,
    )


def dbt_run_event_start(
    job_name: str, job_namespace: str, parent_run_metadata: ParentRunMetadata
) -> RunEvent:
    return dbt_run_event(
        state=RunState.START,
        job_name=job_name,
        job_namespace=job_namespace,
        parent=parent_run_metadata,
    )


def dbt_run_event_end(
    run_id: str,
    job_namespace: str,
    job_name: str,
    parent_run_metadata: ParentRunMetadata | None,
) -> RunEvent:
    return dbt_run_event(
        state=RunState.COMPLETE,
        job_namespace=job_namespace,
        job_name=job_name,
        run_id=run_id,
        parent=parent_run_metadata,
    )


def dbt_run_event_failed(
    run_id: str,
    job_namespace: str,
    job_name: str,
    parent_run_metadata: ParentRunMetadata | None,
) -> RunEvent:
    return dbt_run_event(
        state=RunState.FAIL,
        job_namespace=job_namespace,
        job_name=job_name,
        run_id=run_id,
        parent=parent_run_metadata,
    )


def set_up_logger():
    """
    Set up the logger for the OpenLineage dbt wrapper.
    """
    log_format = "[%(asctime)s] [%(levelname)s] [%(name)s:%(lineno)d] - %(message)s"
    logging.config.dictConfig(
        {
            "version": 1,
            "disable_existing_loggers": False,
            "formatters": {
                "default": {
                    "format": log_format,
                }
            },
            "handlers": {
                "console": {
                    "class": "logging.StreamHandler",
                    "formatter": "default",
                    "stream": sys.stdout,
                },
            },
            "loggers": {
                "openlineage": {
                    "handlers": ["console"],
                    "level": os.getenv("OPENLINEAGE_DBT_LOGGING", "INFO").upper(),
                    "propagate": True,
                },
            },
        }
    )
    logger = logging.getLogger("openlineage.dbt")
    custom_logging_level = os.getenv("OPENLINEAGE_CLIENT_LOGGING", None)
    if custom_logging_level:
        logger.setLevel(custom_logging_level)
    return logger


def main():
    """Select the project and dispatch to artifact, structured-log, or OpenTelemetry processing."""
    logger = set_up_logger()

    logger.info("Running OpenLineage dbt wrapper version %s", __version__)

    args = sys.argv[1:]
    model_selector = parse_single_arg(args, ["--selector"])
    target_path = parse_single_arg(args, ["--target-path"])
    openlineage_job_name = parse_single_arg(args, [OPENLINEAGE_DBT_JOB_NAME_OPTION])
    models = parse_multiple_args(args, ["-m", "-s", "--model", "--models", "--select"])

    if openlineage_job_name:
        args = remove_command_line_option(args, OPENLINEAGE_DBT_JOB_NAME_OPTION, remove_value=True)
    else:
        openlineage_job_name = os.getenv("OPENLINEAGE_DBT_JOB_NAME")

    # dbt-ol options and not dbt options
    consume_structured_logs_option = has_command_line_option(args, CONSUME_STRUCTURED_LOGS_COMMAND_OPTION)
    skip_parse = has_command_line_option(args, OL_SKIP_PARSE_OPTION) or is_truthy(
        os.getenv(OL_SKIP_PARSE_ENV)
    )
    args = remove_command_line_option(args, OL_SKIP_PARSE_OPTION)

    # `send-events` re-emits the last run's artifacts without running dbt.
    send_events = args[:1] == ["send-events"] or args[1:2] == ["send-events"]
    if send_events and has_dbt_help(args):
        sys.stdout.write(
            "Usage: dbt-ol send-events [OPTIONS]\nSend events from the last run without running dbt.\n"
        )
        return 0
    if not send_events:
        dbt_command_line = ["dbt", *remove_command_line_option(args, CONSUME_STRUCTURED_LOGS_COMMAND_OPTION)]
        if get_dbt_command(dbt_command_line) not in HANDLED_COMMANDS:
            # Help and commands like init, deps or debug can run outside a project.
            logger.info("This dbt command produces no lineage; running it without OpenLineage events")
            return run_dbt_untouched(dbt_command_line, logger)
    engine = detect_dbt_engine() if not send_events else (1, None)
    target = parse_single_arg(
        args, ["-t", "--target"], default=get_dbt_env_var("TARGET", engine, since=(1, 8))
    )
    profile_name = parse_single_arg(
        args, ["--profile"], default=get_dbt_env_var("PROFILE", engine, since=(1, 8))
    )
    project_dir = get_dbt_project_dir(args, engine=engine)
    if not send_events:
        dbt_major_version, dbt_version = engine
        if dbt_major_version >= 2:
            # dbt Core v2 always reports live from its OpenTelemetry output.
            return consume_otel(
                args=remove_command_line_option(args, CONSUME_STRUCTURED_LOGS_COMMAND_OPTION),
                target=target,
                target_path=target_path,
                project_dir=project_dir,
                profile_name=profile_name,
                model_selector=model_selector,
                models=models,
                openlineage_job_name=openlineage_job_name,
                skip_parse=skip_parse,
                dbt_version=dbt_version,
            )
    if skip_parse:
        logger.warning("%s only applies to dbt Core v2; ignoring it", OL_SKIP_PARSE_OPTION)

    if consume_structured_logs_option:
        return consume_structured_logs(
            args=args,
            dbt_engine=engine,
            target=target,
            target_path=target_path,
            project_dir=project_dir,
            profile_name=profile_name,
            model_selector=model_selector,
            models=models,
            openlineage_job_name=openlineage_job_name,
        )
    else:
        return consume_local_artifacts(
            args=args,
            dbt_engine=engine,
            target=target,
            target_path=target_path,
            project_dir=project_dir,
            profile_name=profile_name,
            model_selector=model_selector,
            models=models,
            openlineage_job_name=openlineage_job_name,
        )


def consume_structured_logs(
    args: list[str],
    target: str | None,
    target_path: str | None,
    project_dir: str,
    profile_name: str | None,
    model_selector: str | None,
    models: list[str],
    openlineage_job_name: str | None = None,
    dbt_engine: tuple[int, str | None] = (1, None),
):
    """Run dbt and emit live lineage from structured logs for the selected project."""
    logger = logging.getLogger("openlineage.dbt")
    logger.info(
        "This wrapper is using --consume-structured-logs: will send OpenLineage "
        "events while the models are executing."
    )
    job_namespace = os.environ.get("OPENLINEAGE_NAMESPACE", "dbt")
    dbt_command_line = remove_command_line_option(args, CONSUME_STRUCTURED_LOGS_COMMAND_OPTION)
    if not dbt_command_line or dbt_command_line[0] != "dbt":
        dbt_command_line = ["dbt"] + dbt_command_line
    processor = DbtStructuredLogsProcessor(
        dbt_engine=dbt_engine,
        project_dir=project_dir,
        dbt_command_line=dbt_command_line,
        producer=PRODUCER,
        target=target,
        target_path=target_path,
        job_namespace=job_namespace,
        openlineage_job_name=openlineage_job_name,
        profile_name=profile_name,
        logger=logger,
        models=models,
        selector=model_selector,
    )
    logger.info("dbt-ol will read logs from %s", processor.dbt_log_file_path)
    return emit_live_events(processor, logger, project_dir)


def consume_otel(
    args: list[str],
    target: str | None,
    target_path: str | None,
    project_dir: str,
    profile_name: str | None,
    model_selector: str | None,
    models: list[str],
    openlineage_job_name: str | None = None,
    skip_parse: bool = False,
    dbt_version: str | None = None,
):
    """Run dbt Core v2 and emit live lineage from its OpenTelemetry output."""
    logger = logging.getLogger("openlineage.dbt")
    logger.info(
        "dbt Core %s detected: will send OpenLineage events while the models are executing.",
        dbt_version or "v2",
    )
    dbt_command_line = ["dbt", *args]
    try:
        processor = DbtOtelProcessor(
            project_dir=project_dir,
            dbt_command_line=dbt_command_line,
            producer=PRODUCER,
            target=target,
            target_path=target_path,
            job_namespace=os.environ.get("OPENLINEAGE_NAMESPACE", "dbt"),
            openlineage_job_name=openlineage_job_name,
            profile_name=profile_name,
            logger=logger,
            models=models,
            selector=model_selector,
            skip_parse=skip_parse,
            dbt_version=dbt_version,
        )
    except Exception:
        # A missing or unreadable dbt_project.yml, or one without a profile, must not keep dbt from running.
        logger.exception("OpenLineage could not read the dbt project; running dbt without OpenLineage events")
        return run_dbt_untouched(dbt_command_line, logger)
    try:
        return emit_live_events(processor, logger, project_dir)
    except KeyboardInterrupt:
        # A second Ctrl-C: dbt was killed, and the runs still open get no final event.
        logger.warning("dbt-ol stopped without waiting for dbt to exit")
        return 128 + signal.SIGINT


def emit_live_events(processor: DbtLiveProcessor, logger: logging.Logger, project_dir: str = "./") -> int:
    """Run dbt through the processor, emit each event as it comes, and return dbt's exit code."""
    client = OpenLineageClient(source_code_location_dir=project_dir)
    emitted_events = 0
    events = processor.parse()
    try:
        for event in events:
            try:
                client.emit(event)
                emitted_events += 1
                if emitted_events % 50 == 0:
                    logger.debug("Processed %d events", emitted_events)
            except Exception as e:
                logger.warning(
                    "OpenLineage client failed to emit event %s runId %s. Exception: %s",
                    event.eventType.value if event.eventType else None,
                    event.run.runId,
                    e,
                    exc_info=True,
                )
    except UnsupportedDbtCommand as e:
        logger.error(e)
    except Exception:
        logger.exception(
            "OpenLineage failed to process dbt execution. This does not make dbt execution "
            "fail, however, data might not end up in your configured lineage backend."
        )
    finally:
        try:
            # Runs the processor's cleanup now, also when an interrupt arrives while an event is being sent.
            events.close()
        finally:
            # Will wait for async events to be sent if async config is enabled
            logger.debug("Waiting for events to be sent.")
            client.close(timeout=30)

    logger.info("Emitted %d OpenLineage events", emitted_events)
    return_code = processor.dbt_command_return_code
    if return_code is None:
        logger.warning("dbt was not executed by OpenLineage, running it without emitting OpenLineage events.")
        return_code = run_dbt_untouched(processor.dbt_command_line, logger)
    logger.info("Underlying dbt execution returned %d", return_code)
    return return_code


def run_results_show_failure(run_results: dict) -> bool:
    """Tell from run_results.json whether the dbt run it describes failed.

    Used by send-events, which does not run dbt, only to choose between a COMPLETE and a FAIL
    wrapping event. It does not change the exit code of dbt-ol, which stays 0 once the events are sent.

    Mirrors dbt's interpret_results (dbt/task/runnable.py): any error, fail, runtime error or
    partial success result, or any skipped result other than an exposure, is a failure.
    warn is not.

    run_results.json does not store the exit code itself, so this is a best guess. If dbt crashed
    (exit code 2), the file can be partial or left over from an earlier run, and we can't tell.
    """
    for result in run_results.get("results") or []:
        status = result.get("status")
        if status in {"error", "fail", "runtime error", "partial success"}:
            return True
        if status == "skipped" and not str(result.get("unique_id", "")).startswith("exposure."):
            return True
    return False


def consume_local_artifacts(
    args: list[str],
    target: str | None,
    target_path: str | None,
    project_dir: str,
    profile_name: str | None,
    model_selector: str | None,
    models: list[str],
    openlineage_job_name: str | None = None,
    dbt_engine: tuple[int, str | None] = (1, None),
):
    """Emit saved artifact lineage, running dbt first unless send-events was requested."""
    logger = logging.getLogger("openlineage.dbt")
    logger.info("This wrapper will send OpenLineage events at the end of dbt execution.")
    job_namespace = os.environ.get("OPENLINEAGE_NAMESPACE", "dbt")
    # We can get this if we have been orchestrated by an external system like airflow.
    # get_parent_run_metadata() reads OPENLINEAGE_CONTEXT first and only then the legacy
    # OPENLINEAGE_PARENT_ID, so it must not be gated on the legacy variable being set.
    parent_run_metadata = get_parent_run_metadata()
    client = OpenLineageClient(source_code_location_dir=project_dir)

    dbt_command_line = ["dbt", *args]
    processor = DbtLocalArtifactProcessor(
        dbt_engine=dbt_engine,
        producer=PRODUCER,
        target=target,
        target_path=target_path,
        dbt_command_line=dbt_command_line if is_freshness_command(dbt_command_line) else None,
        job_namespace=job_namespace,
        project_dir=project_dir,
        profile_name=profile_name,
        logger=logger,
        models=models,
        selector=model_selector,
        openlineage_job_name=openlineage_job_name,
    )

    # Always emit "wrapping event" around dbt run. This indicates start of dbt execution, since
    # both the start and complete events for dbt models won't get emitted until end of execution.
    start_event = dbt_run_event_start(
        job_name=processor.job_name,
        job_namespace=job_namespace,
        parent_run_metadata=parent_run_metadata,
    )

    # Carry the root parent through to per-node events so backends can stitch the full
    # orchestrator → dbt-run → node chain. Without this, child events get root=None.
    # All three root fields must be present together; partial data falls back to the
    # immediate parent to avoid mixing fields from different runs/jobs.
    if parent_run_metadata:
        root_all_present = (
            parent_run_metadata.root_parent_run_id
            and parent_run_metadata.root_parent_job_name
            and parent_run_metadata.root_parent_job_namespace
        )
        if root_all_present:
            root_parent_run_id = parent_run_metadata.root_parent_run_id
            root_parent_job_name = parent_run_metadata.root_parent_job_name
            root_parent_job_namespace = parent_run_metadata.root_parent_job_namespace
        else:
            root_parent_run_id = parent_run_metadata.run_id
            root_parent_job_name = parent_run_metadata.job_name
            root_parent_job_namespace = parent_run_metadata.job_namespace
    else:
        root_parent_run_id = start_event.run.runId
        root_parent_job_name = start_event.job.name
        root_parent_job_namespace = start_event.job.namespace

    dbt_run_metadata = ParentRunMetadata(
        run_id=start_event.run.runId,
        job_name=start_event.job.name,
        job_namespace=start_event.job.namespace,
        root_parent_run_id=root_parent_run_id,
        root_parent_job_name=root_parent_job_name,
        root_parent_job_namespace=root_parent_job_namespace,
    )
    # Set parent run metadata to use it as parent run facet
    processor.dbt_run_metadata = dbt_run_metadata

    pre_run_time = time.time()
    # Execute dbt in external process

    force_send_events = (len(args) > 0 and args[0] == "send-events") or (
        len(args) > 1 and args[1] == "send-events"
    )
    if not force_send_events:
        with subprocess.Popen(["dbt"] + args, stdout=sys.stdout, stderr=sys.stderr) as process:
            return_code = process.wait()
    else:
        logger.warning("Sending events for the last run without running the job")
        # dbt was not run here, so there is no dbt exit code to pass on. dbt-ol exits 0 once the events
        # are sent, even when the run failed: send-events usually runs as a post-step after dbt failed.
        return_code = 0

    # If run_result has modification time before dbt command
    # or does not exist, do not emit dbt events.
    try:
        if os.stat(processor.result_path).st_mtime < pre_run_time and not force_send_events:
            logger.info(
                "OpenLineage events not emitted: run_result file (%s) was not modified by dbt",
                processor.result_path,
            )
            return return_code
    except FileNotFoundError:
        logger.info(
            "OpenLineage events not emitted: did not find run_result file (%s)", processor.result_path
        )
        return return_code

    try:
        events = processor.parse().events()
    except UnsupportedDbtCommand as e:
        # log exception message
        logger.info(e)
        events = []

    # Only picks the wrapping event. For send-events it comes from the run_results.json that parse()
    # loaded, and it is kept apart from return_code, which is what dbt-ol exits with.
    dbt_run_failed = (
        run_results_show_failure(processor.run_results) if force_send_events else return_code != 0
    )

    if not dbt_run_failed:
        terminal_event = dbt_run_event_end(
            run_id=dbt_run_metadata.run_id,
            job_namespace=dbt_run_metadata.job_namespace,
            job_name=dbt_run_metadata.job_name,
            parent_run_metadata=parent_run_metadata,
        )
    else:
        terminal_event = dbt_run_event_failed(
            run_id=dbt_run_metadata.run_id,
            job_namespace=dbt_run_metadata.job_namespace,
            job_name=dbt_run_metadata.job_name,
            parent_run_metadata=parent_run_metadata,
        )

    if events:
        # Pass some run facets from extracted dbt events to wrapping start and stop events
        event_facets = events[0].run.facets or {}
        for facet_name in ("dbt_version", "processing_engine", "dbt_run"):
            if facet_name not in event_facets:
                continue
            for wrapping_event in (start_event, terminal_event):
                if wrapping_event.run.facets is None:
                    wrapping_event.run.facets = {}
                wrapping_event.run.facets[facet_name] = event_facets[facet_name]

    emitted_events = 0
    all_events = [start_event, *events, terminal_event]
    for event in tqdm(
        all_events,
        desc="Emitting OpenLineage events",
    ):
        try:
            client.emit(event)
            emitted_events += 1
        except Exception as e:
            logger.warning(
                "OpenLineage client failed to emit event %s runId %s. Exception: %s",
                event.eventType.value if event.eventType else None,
                event.run.runId,
                e,
                exc_info=True,
            )
    client.close(timeout=30)
    logger.info("Emitted %d OpenLineage events", emitted_events)
    logger.info("Underlying dbt execution returned %d", return_code)
    return return_code


if __name__ == "__main__":
    sys.exit(main())
