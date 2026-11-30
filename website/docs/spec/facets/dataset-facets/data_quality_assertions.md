---
sidebar_position: 3
---

# Data Quality Assertions Facet

The facet records the results of tests (e.g. data quality assertions) run against a specific dataset or its columns. Each assertion says what was tested, its outcome, which column it targets, and optionally details such as the expected vs. observed values and the test body.

Use this facet to attach test results to the dataset they validate. For tests reported on a run, independently of any dataset, see the [Test Run Facet](../run-facets/test_run.md).

Fields per assertion entry:

| Field | Required | Description |
|---|---|---|
| `assertion` | yes | Test classification, e.g. `not_null`, `unique`, `row_count`, `custom_sql`. Equivalent to `type` in `TestRunFacet`. |
| `success` | yes | Whether the test found issues: `true` (no issues found), `false` (issues found, or unknown because the test could not be evaluated or was not executed). See [Test outcome](#test-outcome). |
| `status` | no | Whether the test found issues: `pass`, `fail`, `error` (unknown) or `skip` (unknown). Takes precedence over `success`. See [Test outcome](#test-outcome). Added in 1-2-0. |
| `severity` | no | Configured consequence of a failure: `error` (blocks the pipeline) or `warn` (warning only). See [Outcome and severity](#outcome-and-severity). |
| `column` | no | Column being tested; omit for table-level assertions |
| `name` | no | Identifier for the test (e.g. `assert_no_orphans`) |
| `description` | no | Human-readable description of what the assertion checks |
| `expected` | no | Expected value or threshold, serialized as a string |
| `actual` | no | Actual observed value, serialized as a string |
| `content` | no | Assertion body (e.g. a SQL query) |
| `contentType` | no | Format of `content`, e.g. `sql`, `json`, `expression` |
| `params` | no | Arbitrary key-value pairs for assertion-specific inputs |

## Test outcome

### Why there are two outcome fields

The first versions of this facet recorded the outcome only in the required boolean `success`. A boolean can say whether a test found issues, but not that this is unknown because the test was not executed (e.g. it was skipped after an upstream failure) or could not be evaluated (e.g. its query failed). Producers had to report those tests as `success: false`, the same as a test that found issues.

Version 1-2-0 adds the optional `status`, with the same values as `status` in the [Test Run Facet](../run-facets/test_run.md#test-outcome). `success` stays required and keeps its meaning, so existing producers and consumers keep working. A producer that sets `status` sets `success` to `true` only for `pass`.

### Outcomes

| `status` | `success` | Meaning |
|---|---|---|
| `pass` | `true` | The test found no issues. |
| `fail` | `false` | The test found issues. |
| `error` | `false` | Unknown: the test could not be evaluated, e.g. its query failed. |
| `skip` | `false` | Unknown: the test was not executed, e.g. because an upstream step failed. |
| not set | `true` | The test found no issues. |
| not set | `false` | The test did not pass: it found issues, or, from a producer that does not set `status`, it may not have been evaluated or executed. `success` alone cannot tell these apart. |

Consumers should read `status` when it is set and fall back to `success` otherwise. Without `status`, treat `success: false` as "did not pass" rather than as "found issues".

### Outcome and severity

`severity` is the configured consequence of a failure and does not change the outcome: `error` means a failure blocks pipeline execution, `warn` means it only produces a warning. A test with `status: "fail"` and `severity: "warn"` found issues, but execution continued and the run can still succeed. Keeping both lets consumers tell enforced constraints from advisory checks. With `success: false` and no `status`, the same combination can also be a test that was not evaluated or executed.

## Relationship to TestRunFacet

`DataQualityAssertionsDatasetFacet` and `TestRunFacet` serve similar purposes with few differences:

| | `DataQualityAssertionsDatasetFacet` | `TestRunFacet` |
|---|---|---|
| **Attached to** | A specific dataset | The run as a whole |
| **Test type field** | `assertion` | `type` |
| **Outcome fields** | `status` (optional, since 1-2-0) and `success` (required) | `status` (required) |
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
                    },
                    {
                        "assertion": "custom_sql",
                        "name": "assert_no_future_dates",
                        "success": false,
                        "status": "error",
                        "severity": "error",
                        "content": "SELECT * FROM orders WHERE order_date > CURRENT_DATE",
                        "contentType": "sql"
                    }
                ]
            }
        }
    }]
    ...
}
```

The facet specification can be found [here](https://openlineage.io/spec/facets/1-2-0/DataQualityAssertionsDatasetFacet.json).
