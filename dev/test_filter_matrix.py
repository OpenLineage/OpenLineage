# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from filter_matrix import filter_matrix


def test_filters_each_env_variant_matrix_independently() -> None:
    config = {
        "workflows": {
            "build": {
                "jobs": [
                    {
                        "test-integration-spark": {
                            "matrix": {
                                "parameters": {
                                    "env-variant": [
                                        "java:8-spark:3.2.4-scala:2.12",
                                        "java:17-spark:3.5.6-scala:2.12-full-tests",
                                        "java:21-spark:4.3.0-scala:2.13",
                                    ]
                                }
                            }
                        }
                    },
                    {
                        "integration-test-integration-spark": {
                            "matrix": {
                                "parameters": {
                                    "env-variant": [
                                        "java:8-spark:3.2.4-scala:2.12",
                                        "java:17-spark:3.5.6-scala:2.12-full-tests",
                                        "java:21-spark:4.3.0-scala:2.13",
                                    ]
                                }
                            }
                        }
                    },
                    {
                        "integration-test-cloud-integration-spark": {
                            "matrix": {
                                "parameters": {
                                    "env-variant": [
                                        "java:8-spark:3.2.4-scala:2.12-full-tests",
                                        "java:17-spark:3.5.6-scala:2.12",
                                        "java:21-spark:4.3.0-scala:2.13-full-tests",
                                    ]
                                }
                            }
                        }
                    },
                    {
                        "integration-test-databricks-integration-spark": {
                            "matrix": {
                                "parameters": {
                                    "env-variant": [
                                        "java:17-spark:3.5.6-scala:2.12-full-tests",
                                        "java:17-spark:4.1.3-scala:2.13-full-tests",
                                    ]
                                }
                            }
                        }
                    },
                    {"jar-verification-spark": {"requires": ["build-integration-spark-scala-2_12"]}},
                    "always_run",
                ]
            }
        }
    }

    result = filter_matrix(config)
    jobs = {
        next(iter(j)): next(iter(j.values()))
        for j in result["workflows"]["build"]["jobs"]
        if isinstance(j, dict)
    }

    assert jobs["test-integration-spark"]["matrix"]["parameters"]["env-variant"] == [
        "java:8-spark:3.2.4-scala:2.12",
        "java:21-spark:4.3.0-scala:2.13",
    ]
    assert jobs["integration-test-integration-spark"]["matrix"]["parameters"]["env-variant"] == [
        "java:8-spark:3.2.4-scala:2.12",
        "java:21-spark:4.3.0-scala:2.13",
    ]
    assert jobs["integration-test-cloud-integration-spark"]["matrix"]["parameters"]["env-variant"] == [
        "java:17-spark:3.5.6-scala:2.12",
    ]
    # All variants are full-tests: preserve the matrix so the job is not emptied out.
    assert jobs["integration-test-databricks-integration-spark"]["matrix"]["parameters"]["env-variant"] == [
        "java:17-spark:3.5.6-scala:2.12-full-tests",
        "java:17-spark:4.1.3-scala:2.13-full-tests",
    ]


if __name__ == "__main__":
    test_filters_each_env_variant_matrix_independently()
    print("OK")
