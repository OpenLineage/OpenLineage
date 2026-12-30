---
sidebar_position: 8
---

# Lineage Job Facet

The Lineage Job Facet records explicit data-flow edges owned by a job. Put it at
`job.facets.lineage` on a RunEvent for lineage observed during one run, or on a
JobEvent for the job's declared lineage.

Each entry names one target dataset or job and lists only the sources that feed
that target. This avoids the false edges produced by treating every event input
as a source for every event output. For example, a job that reads `customers`
and `orders` but independently writes `customer_summary` and `order_summary`
can represent the two real edges without implying a four-edge Cartesian
product.

```json
{
  "job": {
    "namespace": "https://example.com/jobs",
    "name": "build_summaries",
    "facets": {
      "lineage": {
        "_producer": "https://example.com/lineage",
        "_schemaURL": "https://openlineage.io/spec/facets/1-1-0/LineageFacet.json#/$defs/LineageJobFacet",
        "entries": [
          {
            "namespace": "postgresql://warehouse",
            "name": "analytics.customer_summary",
            "type": "DATASET",
            "inputs": [
              {
                "namespace": "postgresql://warehouse",
                "name": "raw.customers",
                "type": "DATASET"
              }
            ]
          },
          {
            "namespace": "postgresql://warehouse",
            "name": "analytics.order_summary",
            "type": "DATASET",
            "inputs": [
              {
                "namespace": "postgresql://warehouse",
                "name": "raw.orders",
                "type": "DATASET"
              }
            ]
          }
        ]
      }
    }
  }
}
```

Dataset targets may also contain a `fields` map for field-level lineage. Job
targets and inputs make job-to-job relationships possible when there is no
tracked dataset between the jobs. Omitting `namespace` and `name` from a
job-typed target or input refers to the event's own job; producers should
provide both identity fields or neither.

The event's `inputs` and `outputs` remain useful for carrying dataset facets,
supporting older consumers, and describing the implicit boundary of the event's
own job. When the lineage facet is present, consumers should not infer an
additional Cartesian product from those arrays. If the facet and a Column
Lineage Dataset Facet describe the same output, the lineage facet takes
precedence.

## Sub-field lineage

Field-level lineage may also point inside a struct or a map. `path` on a dataset
input is a path inside the source `field`, and `subfields` on a target field
lists the sources of each path inside that field.

A path is a list of segments, from the outermost to the innermost. Each segment
has a `type` and a `name`, and two segments are equal when both `type` and
`name` are equal. A path is a prefix of itself, and an omitted or empty path is
a prefix of every path. The defined types are:

| Type      | Meaning                                 | Example                                                                            |
|-----------|-----------------------------------------|------------------------------------------------------------------------------------|
| `FIELD`   | A struct member                         | `address.city` is `field: "address"`, `path: [{"type": "FIELD", "name": "city"}]`  |
| `MAP_KEY` | The value stored under a string map key | `attrs['tier']` is `field: "attrs"`, `path: [{"type": "MAP_KEY", "name": "tier"}]` |

For example, `named_struct('city', address.city, 'zip', address.zip) AS location`
is described by this entry in `fields`:

```json
{
  "location": {
    "inputs": [
      {
        "namespace": "postgresql://warehouse",
        "name": "raw.orders",
        "type": "DATASET",
        "field": "address",
        "path": [{ "type": "FIELD", "name": "city" }]
      },
      {
        "namespace": "postgresql://warehouse",
        "name": "raw.orders",
        "type": "DATASET",
        "field": "address",
        "path": [{ "type": "FIELD", "name": "zip" }]
      }
    ],
    "subfields": [
      {
        "path": [{ "type": "FIELD", "name": "city" }],
        "inputs": [
          {
            "namespace": "postgresql://warehouse",
            "name": "raw.orders",
            "type": "DATASET",
            "field": "address",
            "path": [{ "type": "FIELD", "name": "city" }]
          }
        ]
      },
      {
        "path": [{ "type": "FIELD", "name": "zip" }],
        "inputs": [
          {
            "namespace": "postgresql://warehouse",
            "name": "raw.orders",
            "type": "DATASET",
            "field": "address",
            "path": [{ "type": "FIELD", "name": "zip" }]
          }
        ]
      }
    ]
  }
}
```

Producers should follow these rules:

- End the path before the first segment that cannot be resolved. For example,
  `address.phones[0].number` ends at `phones`, and `attrs[some_col].city` has no
  `path`. An input without a `path` covers the whole field.
- Keep the field's `inputs` complete, so consumers that ignore `path` and
  `subfields` still see every source. Repeat each input under `subfields` there,
  with the same source and a prefix of its `path`. Transformations may differ,
  because the field's `inputs` describe the effect on the whole field. Repeat an
  input without a `field`, such as a job input, unchanged.
- List all inputs of the path in each `subfields` entry. Include inputs that
  affect the whole field, such as a condition around the struct, and the inputs
  of entries with longer paths under it. Use only one entry per path.

Consumers should look up paths as follows:

- To find the sources of a path, take the `subfields` entry whose path is the
  longest prefix of it, or the field's `inputs` if there is none. Entity-level
  `inputs` still apply.
- To find the inputs that read a path, for example in the next job, compare it
  with the `path` of each input on the same field. They match if one is a prefix
  of the other, so an input without a `path` always matches.

The [facet specification](https://openlineage.io/spec/facets/1-1-0/LineageFacet.json#/$defs/LineageJobFacet)
contains the complete field definitions.

----
SPDX-License-Identifier: Apache-2.0\
Copyright 2018-2026 contributors to the OpenLineage project
