---
sidebar_position: 10
---

# Test Run Facet

The facet contains the results of test executions associated with a run, capturing test outcomes and configured severities independently of dataset attribution.

Use this facet to record the outcome of quality checks alongside the job run that triggered them. Each `TestExecution` entry captures the test name, its outcome (`status`), and optionally the configured severity, expected vs. actual values, and the test body. To attach test results to the dataset they validate, see the [Data Quality Assertions Facet](../dataset-facets/data_quality_assertions.md).

Fields per test entry:

| Field | Required | Description |
|---|---|---|
| `name` | yes | Identifier for the test (e.g. `assert_no_orphans`) |
| `status` | yes | Whether the test found issues: `pass`, `fail`, `error` (unknown) or `skip` (unknown). See [Test outcome](#test-outcome). `error` is documented since 1-0-2. |
| `severity` | no | Configured consequence of a failure: `error` (blocks the pipeline) or `warn` (warning only). See [Outcome and severity](#outcome-and-severity). |
| `type` | no | Test classification, e.g. `not_null`, `unique`, `row_count`, `custom_sql` |
| `description` | no | Human-readable description of what the test checks |
| `expected` | no | Expected value or threshold, serialized as a string |
| `actual` | no | Actual observed value, serialized as a string |
| `content` | no | Test body (e.g. a SQL query) |
| `contentType` | no | Format of `content`, e.g. `sql`, `json`, `expression` |
| `params` | no | Arbitrary key-value pairs for check-specific inputs |

## Test outcome

| `status` | Meaning |
|---|---|
| `pass` | The test found no issues. |
| `fail` | The test found issues. |
| `error` | Unknown: the test could not be evaluated, e.g. its query failed. |
| `skip` | Unknown: the test was not executed, e.g. because an upstream step failed. |

The [Data Quality Assertions Facet](../dataset-facets/data_quality_assertions.md#test-outcome) uses the same values in its `status`, next to its older boolean `success`.

### Outcome and severity

`severity` is the configured consequence of a failure and does not change the outcome: `error` means a failure blocks pipeline execution, `warn` means it only produces a warning. A test with `status: "fail"` and `severity: "warn"` found issues, but execution continued and the run can still succeed. Keeping both lets consumers tell enforced constraints from advisory checks.

Example:

```json
{
    ...
    "run": {
        "facets": {
            "test": {
                "_producer": "https://some.producer.com/version/1.0",
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/TestRunFacet.json",
                "tests": [
                    {
                        "name": "assert_order_ids_unique",
                        "status": "pass",
                        "severity": "error",
                        "type": "unique"
                    },
                    {
                        "name": "assert_row_count_reasonable",
                        "status": "fail",
                        "severity": "warn",
                        "type": "row_count",
                        "expected": "1000",
                        "actual": "999",
                        "content": "SELECT COUNT(*) FROM orders",
                        "contentType": "sql"
                    },
                    {
                        "name": "assert_no_orphans",
                        "status": "skip",
                        "severity": "error",
                        "type": "relationships"
                    }
                ]
            }
        }
    }
    ...
}
```

The facet specification can be found [here](https://openlineage.io/spec/facets/1-0-2/TestRunFacet.json)
