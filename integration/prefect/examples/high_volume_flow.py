# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import argparse
import hashlib
import logging
import math
import time

from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.context import get_run_context
from prefect.task_runners import ThreadPoolTaskRunner

MAX_WORKERS = 8
MAX_BATCH_SIZE = 16
DATABASE_URI = "duckdb:///prefect_openlineage_demo"
SOURCE_TABLE = [{"database_uri": DATABASE_URI, "table": "source_partitions"}]
RESULT_TABLE = [{"database_uri": DATABASE_URI, "table": "processed_partitions"}]
logger = logging.getLogger(__name__)


def _validate_configuration(
    task_count: int,
    batch_size: int,
    batch_pause_seconds: float,
    task_duration_seconds: float,
) -> None:
    if task_count < 1:
        message = "task_count must be at least 1"
        raise ValueError(message)
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        message = f"batch_size must be between 1 and {MAX_BATCH_SIZE}"
        raise ValueError(message)
    if not math.isfinite(batch_pause_seconds) or batch_pause_seconds < 0:
        message = "batch_pause_seconds must be a finite, non-negative number"
        raise ValueError(message)
    if not math.isfinite(task_duration_seconds) or task_duration_seconds < 0:
        message = "task_duration_seconds must be a finite, non-negative number"
        raise ValueError(message)


@task(name="process-partition")
def process_partition(partition_id: int, task_duration_seconds: float) -> str:
    time.sleep(task_duration_seconds)
    result = hashlib.sha256(f"partition-{partition_id}".encode()).hexdigest()
    task_run_id = get_run_context().task_run.id

    create_table_artifact(
        key=f"demo-input-{task_run_id}-{partition_id:06d}",
        table=SOURCE_TABLE,
        description="ol-dataset_input",
    )
    create_table_artifact(
        key=f"demo-output-{task_run_id}-{partition_id:06d}",
        table=RESULT_TABLE,
        description="ol-dataset_output",
    )
    return result


@flow(
    name="OpenLineage high-volume Prefect demo",
    task_runner=ThreadPoolTaskRunner(max_workers=MAX_WORKERS),
)
def high_volume_flow(
    task_count: int = 1_000,
    batch_size: int = MAX_BATCH_SIZE,
    batch_pause_seconds: float = 0.5,
    task_duration_seconds: float = 0.5,
) -> dict[str, str | int]:
    _validate_configuration(task_count, batch_size, batch_pause_seconds, task_duration_seconds)

    checksums = []
    for batch_start in range(0, task_count, batch_size):
        batch_end = min(batch_start + batch_size, task_count)
        futures = [
            process_partition.submit(partition_id, task_duration_seconds)
            for partition_id in range(batch_start, batch_end)
        ]
        checksums.extend(future.result() for future in futures)
        logger.info("Completed %d of %d demo tasks", batch_end, task_count)
        if batch_end < task_count and batch_pause_seconds:
            time.sleep(batch_pause_seconds)

    aggregate = hashlib.sha256("".join(checksums).encode()).hexdigest()
    return {"task_count": len(checksums), "aggregate_checksum": aggregate}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a paced, dataset-emitting Prefect demo flow.")
    parser.add_argument("--task-count", type=int, default=1_000)
    parser.add_argument("--batch-size", type=int, default=MAX_BATCH_SIZE)
    parser.add_argument("--batch-pause-seconds", type=float, default=0.5)
    parser.add_argument("--task-duration-seconds", type=float, default=0.5)
    args = parser.parse_args()
    high_volume_flow(
        task_count=args.task_count,
        batch_size=args.batch_size,
        batch_pause_seconds=args.batch_pause_seconds,
        task_duration_seconds=args.task_duration_seconds,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
