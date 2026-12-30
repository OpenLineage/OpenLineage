# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import yaml


def filter_matrix(config: dict) -> dict:
    for _, workflow_definition in config["workflows"].items():
        jobs = workflow_definition.get("jobs") if isinstance(workflow_definition, dict) else None
        if not jobs:
            continue

        for job in jobs:
            if not isinstance(job, dict):
                continue
            cfg = next(iter(job.values()))
            params = cfg.get("matrix", {}).get("parameters", {}) if isinstance(cfg, dict) else {}
            variants = params.get("env-variant")
            if not variants:
                continue
            filtered = [x for x in variants if "full-tests" not in x]
            if filtered:
                params["env-variant"] = filtered
    return config


def main() -> None:
    with open("complete_config.yml") as f:
        config = yaml.safe_load(f)

    filter_matrix(config)

    with open("complete_config.yml", "w") as f:
        f.write(yaml.dump(config, sort_keys=False))


if __name__ == "__main__":
    main()
