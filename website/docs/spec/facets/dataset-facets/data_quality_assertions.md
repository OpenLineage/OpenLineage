---
sidebar_position: 3
---

# Data Quality Assertions Facet

The facet records the results of tests (e.g. data quality assertions) run against a specific dataset or its columns. Each entry captures what was asserted, whether it passed, which column it targets, and optionally rich metadata such as the observed vs. expected values and the assertion body.

Use this facet to attach test outcomes directly to the dataset they validate. For run-level test reporting that is independent of any particular dataset, see the [Test Run Facet](../run-facets/test_run.md).

Fields per assertion entry:

| Field | Required | Description |
|---|---|---|
| `assertion` | yes | Test classification, e.g. `not_null`, `unique`, `row_count`, `custom_sql`. Equivalent to `type` in `TestRunFacet`. |
| `success` | yes | Whether the test found issues: `true` (no issues found), `false` (issues found, or unknown because the test could not be evaluated or was not executed). Read `status` when it is set. See the `success` vs `severity` and `success` vs `status` paragraphs below. |
| `column` | no | Column being tested; omit for table-level assertions |
| `name` | no | Identifier for the test (e.g. `assert_no_orphans`). |
| `severity` | no | Configured consequence of a failure: `error` (blocks pipeline) or `warn` (warning only, does not block). See `success` vs `severity` paragraph below. |
| `description` | no | Human-readable description of what the assertion checks |
| `expected` | no | Expected value or threshold, serialized as a string |
| `actual` | no | Actual observed value, serialized as a string |
| `content` | no | Assertion body (e.g. a SQL query) |
| `contentType` | no | Format of `content`, e.g. `sql`, `json`, `expression` |
| `params` | no | Arbitrary key-value pairs for assertion-specific inputs |
| `status` | no | Whether the test found issues: `pass` (no issues found), `fail` (issues found), `error` (unknown: the test could not be evaluated, e.g. its query failed) or `skip` (unknown: the test was not executed). Takes precedence over `success`. Same values as `status` in `TestRunFacet`. Added in 1-2-0. |

## `success` vs `severity`

These two fields are independent and serve different purposes:

- **`success`** reflects whether the test *found issues*: `true` means no issues were found, `false` means issues were found (regardless of whether the final pipeline execution was blocked) or, when `status` is `error` or `skip`, that it is unknown.
- **`severity`** reflects the *configured consequence* of a failure: `error` means a failure blocks pipeline execution, `warn` means a failure produces a warning only and does not block.

A test can have `status: "fail"` (or, when `status` is not set, `success: false`) and `severity: "warn"` — meaning the test detected a violation, but execution continued. The overall run still succeeds. This combination is important to preserve in lineage metadata because it lets consumers distinguish between tests that are enforced hard constraints and tests that are advisory checks. With `status: "error"` or `"skip"`, `success: false` does not mean a violation was found, so read `status` when it is present.

## `success` vs `status`

`success` is a boolean, so it cannot say that it is unknown whether a test found issues, because the test did not run or could not be evaluated. Since 1-2-0, producers can set `status` as well:

| `status` | `success` | Meaning |
|---|---|---|
| `pass` | `true` | The test found no issues. |
| `fail` | `false` | The test found issues. |
| `error` | `false` | Unknown: the test could not be evaluated, e.g. its query failed. |
| `skip` | `false` | Unknown: the test was not executed, e.g. because an upstream step failed. |

Consumers should read `status` when it is present and fall back to `success` otherwise. A skipped or errored test reports `success: false`, so consumers that only read `success` treat it as not passed rather than as passed.

## Relationship to TestRunFacet

`DataQualityAssertionsDatasetFacet` and `TestRunFacet` serve similar purposes with few differences:

| | `DataQualityAssertionsDatasetFacet` | `TestRunFacet` |
|---|---|---|
| **Attached to** | A specific dataset | The run as a whole |
| **Test type field** | `assertion` | `type` |
| **Result field** | `status` (string: `pass`/`fail`/`error`/`skip`), and `success` (boolean) | `status` (string: `pass`/`fail`/`error`/`skip`) |
| **Column scope** | `column` field (dataset- or column-level) | Not applicable |
| **Use when** | Asserting quality of a particular dataset/column | Recording test executions for a run, independently of datasets |

## Example

```json
{
    ...
    "inputs": [{
        "facets": {
            "dataQualityAssertions": {
                "_producer": "https://some.producer.com/version/1.0",
                "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/DataQualityAssertionsDatasetFacet.json",
                "assertions": [
                    {
                        "assertion": "not_null",
                        "success": true,
                        "status": "pass",
                        "column": "order_id",
                        "severity": "error"
                    },
                    {
                        "assertion": "row_count",
                        "name": "assert_order_row_count",
                        "success": false,
                        "status": "fail",
                        "severity": "warn",
                        "description": "Expected at least 1000 rows",
                        "expected": "1000",
                        "actual": "999",
                        "content": "SELECT COUNT(*) FROM orders",
                        "contentType": "sql",
                        "params": {"threshold": "0.01"}
                    },
                    {
                        "assertion": "relationships",
                        "name": "relationships_orders_customer_id",
                        "success": false,
                        "status": "skip",
                        "column": "customer_id",
                        "severity": "error"
                    }
                ]
            }
        }
    }]
    ...
}
```

The facet specification can be found [here](https://openlineage.io/spec/facets/1-2-0/DataQualityAssertionsDatasetFacet.json).
