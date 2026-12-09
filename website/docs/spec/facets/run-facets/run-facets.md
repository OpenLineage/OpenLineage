---
sidebar_position: 1
---

# Run Facets

Run Facets apply to a specific `instance` of a particular running _job_. Every run will have a uniquely identifiable `run ID` that is usually a [UUID](https://en.wikipedia.org/wiki/Universally_unique_identifier), that can later be tracked. It is recommended to use [UUIDv7](https://datatracker.ietf.org/doc/draft-ietf-uuidrev-rfc4122bis/) version of the format.

Producers must ensure that, at least within a single system (represented by an OpenLineage `namespace`), a run ID is never shared by different job runs. See [Run ID uniqueness](../../object-model.md#run-id-uniqueness) for details.
