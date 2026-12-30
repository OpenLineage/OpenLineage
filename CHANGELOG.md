# Changelog

## [Unreleased](https://github.com/OpenLineage/OpenLineage/compare/1.56.0...HEAD)

### Changed

* **dbt: Report the status of data tests, and ABORT for skipped tests** [`#5214`](https://github.com/OpenLineage/OpenLineage/pull/5214) [@kacpermuda](https://github.com/kacpermuda)
  *Assertions carry `status`: `pass`, `fail` (including warn-severity failures), `error` (the test query failed) or `skip` (not executed, e.g. after an upstream failure in `dbt build`); the `test` facet uses the same values. Before, skipped and errored tests were reported as failed. A skipped singular test's run ends with ABORT, as does a `<model>.test` job whose tests were all skipped, and skipped tests no longer make a `<model>.test` job FAIL. Applies to `dbt-ol`, dbt Cloud and Cosmos, and to live mode; consumers reading the artifact processor's `DbtEvents` should also read the new `aborts`. An errored or skipped test has no `actual` / `expected`; live mode used to report `0` for both, which read as a clean check. `severity` is the one dbt applied to the result, and `expected` the condition that applied, so a `<model>.test` job fails exactly when dbt fails the build. **Breaking:** a `severity: error` test whose failures meet `warn_if` but not `error_if` now reports `severity: warn` and the `warn_if` condition, and its `<model>.test` job completes instead of failing; a `severity: warn` test failed by `--warn-error` now reports `severity: error`, and its `<model>.test` job fails instead of completing.*

### Fixed

* **Spark: Extract job conf from `saveAsNewAPIHadoopFile` RDD jobs** [`#5131`](https://github.com/OpenLineage/OpenLineage/pull/5131) [@rdtr](https://github.com/rdtr)
  *`HadoopMapReduceWriteConfigUtil` holds a `SerializableConfiguration`, not a `SerializableJobConf`, so reading its conf failed with `ClassCastException` and no events were emitted for `saveAsNewAPIHadoopFile` / `saveAsNewAPIHadoopDataset` jobs. The conf is now wrapped in a `JobConf`, and an unexpected conf type only logs a warning.*

## [1.56.0](https://github.com/OpenLineage/OpenLineage/compare/1.55.0...1.56.0)

### Added

* **Client/Java: Add lineage compatibility converters** [`#4876`](https://github.com/OpenLineage/OpenLineage/pull/4876) [@mobuchowski](https://github.com/mobuchowski)
  *Adds an opt-in compatibility layer (`none`, `legacy`, `modern`, `both`) to translate between `LineageJobFacet` and legacy event-level inputs, outputs, and `ColumnLineageDatasetFacet`, configurable via YAML, `OPENLINEAGE__LINEAGE__COMPATIBILITY`, or the client builder and propagated through Spark, Flink, and Hive.*
* **Client/Python: Add Python 3.15 support** [`#5249`](https://github.com/OpenLineage/OpenLineage/pull/5249) [@mobuchowski](https://github.com/mobuchowski)
  *Declares Python 3.15 support for `openlineage-python`, `openlineage-integration-common`, and `openlineage-sql`, and adds CPython 3.15 CI test coverage.*
* **dbt: Add dbt-polars Iceberg adapter support** [`#5186`](https://github.com/OpenLineage/OpenLineage/pull/5186) [@malon64](https://github.com/malon64)
  *Recognizes `type: polars` profiles and names dbt-polars datasets after each relation's physical Iceberg REST or SQL catalog without including credentials in dataset identities.*
* **dbt: Emit repository-relative project directory in `sourceCodeLocation`** [`#5137`](https://github.com/OpenLineage/OpenLineage/pull/5137) [@himakolavennu](https://github.com/himakolavennu)
  *When source-location reporting is enabled, `dbt-ol` passes the selected dbt project directory to the Python client so `sourceCodeLocation.path` carries the repository-relative prefix across artifact, structured-log, and dbt Core v2 flows.*
* **Prefect: Add Prefect integration** [`#4510`](https://github.com/OpenLineage/OpenLineage/pull/4510) [@merobi-hub](https://github.com/merobi-hub)
  *Adds an OpenLineage integration for Prefect flows and tasks using Prefect Event Clients, emitting lifecycle events with `ParentRunFacet`, `NominalTimeRunFacet`, `ProcessingEngineRunFacet`, `ErrorMessageRunFacet`, a custom `PrefectDeploymentRunFacet`, and artifact-based dataset lineage.*
* **Spark: Add the `fabric_spark` run facet to Microsoft Fabric Spark events** [`#5166`](https://github.com/OpenLineage/OpenLineage/pull/5166) [@mobuchowski](https://github.com/mobuchowski)
  *Every event of a Spark application running in Microsoft Fabric names the Fabric item the session runs for (workspace, item ID and type), its Livy session and its job instance, read from the settings Fabric sets when it starts the session. No `spark.openlineage.capturedProperties` needed.*
* **Spark: Name Microsoft Fabric lakehouse tables** [`#5147`](https://github.com/OpenLineage/OpenLineage/pull/5147) [@mobuchowski](https://github.com/mobuchowski)
  *Tables in a notebook's default lakehouse, and `<name>.Lakehouse` paths in the notebook's workspace, are named `fabric-lakehouse://<workspace ID>` / `<lakehouse>.<schema>.<table>` instead of by their OneLake path, and `<name>.Warehouse` paths in the notebook's workspace get the `fabric-warehouse` name the connector gives. Other OneLake paths keep their names and get the `fabric_onelake` facet. Vendors can now give datasets their final names through `OpenLineageEventHandlerFactory.createDatasetIdentifierResolvers`.*
* **Spark: Record column lineage through `Expand` (`ROLLUP`, `CUBE`, `GROUPING SETS`, `UNPIVOT`)** [`#5171`](https://github.com/OpenLineage/OpenLineage/pull/5171) [@FurkhanShaikh](https://github.com/FurkhanShaikh)
  *Adds `ExpandVisitor` to trace column lineage through Spark's `Expand` operator for `ROLLUP`, `CUBE`, `GROUPING SETS`, `UNPIVOT`, and multi-`COUNT(DISTINCT)` queries, and filters synthetic deduplication grouping in `AggregateVisitor`.*
* **Spark: Record column lineage through Python and pandas UDFs** [`#5170`](https://github.com/OpenLineage/OpenLineage/pull/5170) [@FurkhanShaikh](https://github.com/FurkhanShaikh)
  *Adds `EvalPythonVisitor` for `BatchEvalPython` and `ArrowEvalPython` so output columns produced by Python and pandas UDFs record their input column dependencies as `TRANSFORMATION`s.*
* **Spark: Report Microsoft Fabric warehouse tables read and written with `synapsesql`** [`#5132`](https://github.com/OpenLineage/OpenLineage/pull/5132) [@mobuchowski](https://github.com/mobuchowski)
  *Tables read or written with Microsoft's Spark connector for Fabric warehouses are named `fabric-warehouse://<workspace SQL address>` / `<warehouse>.<schema>.<table>`. Before, reads were named `sqlserver://` and writes were reported as the connector's temporary folder. Passing the `DatawarehouseId` option also reports the table's OneLake file location. Requires loading the `openlineage-spark` jar yourself; Fabric's bundled copy is unchanged.*
* **Spec: Add `ParentJobFacet`** [`#5118`](https://github.com/OpenLineage/OpenLineage/pull/5118) [@jakub-moravec](https://github.com/jakub-moravec)
  *Adds the `parent` job facet to describe design-time parent and optional root job hierarchies independently of a specific run, with Go, Java, and Python client support and namespace replacement handling.*
* **Spec: Add `status` to the `dataQualityAssertions` facet** [`#5210`](https://github.com/OpenLineage/OpenLineage/pull/5210) [@kacpermuda](https://github.com/kacpermuda)
  *Each assertion can now say whether the test found issues as `pass`, `fail`, `error` (unknown: the test could not be evaluated, e.g. its query failed) or `skip` (unknown: the test was not executed), the same values as `status` in the `test` run facet, which now documents `error` too. A boolean `success` could not say that this is unknown. Skipped and errored tests keep `success: false`, and `status` takes precedence when set. The `severity` description now matches the `test` run facet's. `DataQualityAssertionsDatasetFacet` is now 1-2-0 and `TestRunFacet` 1-0-2; the Python and Go clients include the change.*
* **Spec: Add the Microsoft Fabric `fabric_onelake` dataset facet** [`#5139`](https://github.com/OpenLineage/OpenLineage/pull/5139) [@mobuchowski](https://github.com/mobuchowski)
  *A new dataset facet describes where a table is stored in OneLake, Microsoft Fabric's storage: the workspace and item (such as a lakehouse or a warehouse) that hold it, by ID and name, the item's type, the table's OneLake location written with IDs, and its Delta table ID. It is in the new `microsoft/fabric` facet registry. Spark adds it to Fabric warehouse tables. The Java and Go clients include the new facet.*

### Changed

* **Client/Go: Update OpenTelemetry dependencies for security alerts and require Go 1.26** [`#5220`](https://github.com/OpenLineage/OpenLineage/pull/5220) [@kacpermuda](https://github.com/kacpermuda)
  *Upgrades `go.opentelemetry.io/otel`, `otel/metric`, and `otel/trace` from `1.44.0` to `1.47.0` to resolve Dependabot security alerts and raises the Go client's minimum Go version from `1.25.0` to `1.26.0`.*
* **Client/Java: Make Jackson Blackbird module optional** [`#5232`](https://github.com/OpenLineage/OpenLineage/pull/5232) [@iamkiayun](https://github.com/iamkiayun)
  *Gates `BlackbirdModule` registration on classpath presence and the `OPENLINEAGE_BLACKBIRD_DISABLED` environment variable, falling back to standard Jackson databind when Blackbird is excluded or fails to initialize.*
* **dbt: Describe data tests the same way in the `dataQualityAssertions` and `test` facets** [`#5213`](https://github.com/OpenLineage/OpenLineage/pull/5213) [@kacpermuda](https://github.com/kacpermuda)
  *A singular test's classification (`assertion` / `type`) is `singular`; its name is in `name`. A generic test is prefixed with the package that defines it, an installed package (`dbt_utils.accepted_range`) or the project itself (`jaffle_shop.is_even`), whether or not the YAML writes the prefix; dbt Core's tests (`not_null`) are not prefixed. The `test` facet's `name` is the test's name, as in `dataQualityAssertions`; a singular test's `unique_id` stays the job name of its run and is in the `dbt_node` job facet. `dataQualityAssertions` reports `severity` as `error`, dbt's default, when it is not configured, as the `test` facet already did. Applies to `dbt-ol`, dbt Cloud and Cosmos, and to live mode. **Breaking:** consumers that read a singular test's name from `assertion`, or its `unique_id` from the `test` facet's `name`, should read `name` or the job name instead; the `assertion` / `type` of generic tests from installed packages or the project itself gain the package prefix.*
* **dbt: Normalize Fabric warehouse addresses** [`#5133`](https://github.com/OpenLineage/OpenLineage/pull/5133) [@mobuchowski](https://github.com/mobuchowski)
  *dbt-fabric dataset namespaces are lowercased and leave out port 1433 and the `.z8b`-style label Fabric sometimes adds, so the same table always gets the same name, matching the Spark integration. **Breaking:** users whose dbt-fabric profile sets `port: 1433`, uses upper case, or includes such a label will see new dataset names.*
* **Spark: Cache application and catalog metadata** [`#4909`](https://github.com/OpenLineage/OpenLineage/pull/4909) [@mobuchowski](https://github.com/mobuchowski)
  *Caches AWS and GCP cloud metadata per `SparkContext`, adds run- and event-scoped catalog caches on `OpenLineageContext`, reuses already-loaded `DataSourceV2Relation` tables, and isolates Iceberg listener reads from Spark's session cache to prevent stale reads after long-running writes.*
* **Spark: Name quoted JDBC `dbtable` values like tables in a query** [`#5173`](https://github.com/OpenLineage/OpenLineage/pull/5173) [@mobuchowski](https://github.com/mobuchowski)
  *Routes quoted `dbtable` identifiers (`[]`, `""`, backticks) through the SQL parser and passes database, schema, and table parts separately so `dbtable` and `query` reads produce matching dataset names and dots inside quoted names are preserved. **Breaking:** changes dataset names for JDBC jobs using quoted `dbtable` values.*
* **Spark: Name the directory of listed input files in column lineage** [`#5140`](https://github.com/OpenLineage/OpenLineage/pull/5140) [@luke-hoffman1](https://github.com/luke-hoffman1)
  *Column lineage now names the parent directory of inputs read from explicit file lists, matching the job's input datasets instead of repeating every file as a separate dataset. **Breaking:** changes column lineage dataset names for jobs that read explicit file lists.*
* **SQL: Map `"duckdb"` to `DuckDbDialect` and tighten CTE and subquery scoping** [`#5193`](https://github.com/OpenLineage/OpenLineage/pull/5193) [@mobuchowski](https://github.com/mobuchowski)
  *Maps the `"duckdb"` dialect string to `DuckDbDialect` (with case-insensitive identifier folding instead of falling back to `GenericDialect`), scopes `WITH` and `UNION` frames cleanly so aliases and CTEs do not leak into enclosing statements or `CREATE TABLE/VIEW` targets, gates forward sibling CTE references by dialect, keeps unread data-modifying CTE inputs, and isolates DML predicate subqueries from projected column lineage.*

### Fixed

* **Client/Java: Handle HTTP responses without a body in `HttpTransport`** [`#5175`](https://github.com/OpenLineage/OpenLineage/pull/5175) [@rahul-madaan](https://github.com/rahul-madaan)
  *Only reads the response body when an HTTP entity is present, avoiding a `NullPointerException` when the lineage endpoint responds with `204 No Content`.*
* **Client/Python: Handle a `JobTypeJobFacet` without `jobType` in the GCP lineage transport** [`#5169`](https://github.com/OpenLineage/OpenLineage/pull/5169) [@rahul-madaan](https://github.com/rahul-madaan)
  *Guards missing or `None` `jobType` and `integration` fields when evaluating async routing rules, avoiding an `AttributeError` during `emit()`.*
* **Client/Python: Honor zero token refresh buffers** [`#5127`](https://github.com/OpenLineage/OpenLineage/pull/5127) [@bosprimigenious](https://github.com/bosprimigenious)
  *Distinguishes an explicit numeric `0` from a missing `tokenRefreshBuffer` / `token_refresh_buffer` setting in JWT and OAuth2 token providers instead of falling back to the 120-second default.*
* **Client/Python: Preserve single-line file events in append mode** [`#5164`](https://github.com/OpenLineage/OpenLineage/pull/5164) [@BugsEverywhere](https://github.com/BugsEverywhere)
  *Applies pretty-printed JSON indentation in `FileTransport` only when `debug_mode=True` and `append=False`, keeping newline-delimited single-line events in append mode.*
* **Common: Do not duplicate values when a selection flag is repeated** [`#5188`](https://github.com/OpenLineage/OpenLineage/pull/5188) [@arpitjain099](https://github.com/arpitjain099)
  *Clears the accumulated argument value in `parse_multiple_args` after appending it so repeated flags such as `--select a --select b` do not duplicate earlier values or change extended `dbt-ol` job names.*
* **dbt: Emit close-out and `ABORT` events with a UTC `eventTime`** [`#5181`](https://github.com/OpenLineage/OpenLineage/pull/5181) [@rahul-madaan](https://github.com/rahul-madaan)
  *Uses timezone-aware UTC timestamps instead of naive local time for terminal `ABORT`, `COMPLETE`, and `FAIL` events generated in structured-logs mode after parsing errors or a missing `CommandCompleted` event.*
* **dbt: Fix data tests reported on the wrong dataset or with missing details** [`#5211`](https://github.com/OpenLineage/OpenLineage/pull/5211) [@kacpermuda](https://github.com/kacpermuda)
  *Tests on seeds and snapshots now get their `dataQualityAssertions`, a `relationships` test is reported on the model it tests rather than on the model it references, a singular test that reads several models is reported on each of them (as in live mode) rather than on the last one, and a singular test that uses `ref()` gets the type, SQL, description and parameters in its `test` facet. Assertions also carry the test's `description`, compiled SQL (`content`, `contentType: sql`) and arguments (`params`), in live mode too. These new fields are only in the dataset's `facets`: the `inputFacets` copy the artifact processor still writes is kept for compatibility, will be dropped, and keeps only the fields it already had. Live mode tells a manifest from an earlier run apart by the `invocation_id` dbt stamps on it rather than by its file time, which was wrong when the filesystem clock differs from the host's.*
* **dbt: Keep parsing live-mode logs after a node fails to compile** [`#5223`](https://github.com/OpenLineage/OpenLineage/pull/5223) [@kacpermuda](https://github.com/kacpermuda)
  *When a node failed before running any SQL, e.g. a generic test whose macro is undefined, `dbt-ol --consume-structured-logs` stopped parsing dbt's logs and aborted every open run, losing the rest of the run's lineage. The node is now reported as failed with dbt's error message and parsing continues.*
* **dbt: Report generic tests on a source on the source they test** [`#5218`](https://github.com/OpenLineage/OpenLineage/pull/5218) [@kacpermuda](https://github.com/kacpermuda)
  *dbt doesn't name the tested resource of a generic test defined on a source, so a `relationships` test between two sources could be reported on the source it references, and live mode reported such tests on every source and model they read. They are now reported on the source they test, read from the test's `source()` call, in artifact and live mode alike.*
* **Flink: Fix Jackson module discovery failures caused by the shadow jar** [`#5163`](https://github.com/OpenLineage/OpenLineage/pull/5163) [@1fanwang](https://github.com/1fanwang)
  *Relocates Jackson `META-INF/services` registrations alongside shaded Jackson classes in the `openlineage-flink` shadow jar, fixing `ServiceConfigurationError` from `ObjectMapper.findModules()` in applications such as Apache Beam on Flink.*
* **Redshift: Report output statistics in the `outputStatistics` facet** [`#5197`](https://github.com/OpenLineage/OpenLineage/pull/5197) [@arpitjain099](https://github.com/arpitjain099)
  *Populates `outputFacets.outputStatistics` on Redshift Data output datasets in addition to keeping the existing custom `stats` facet.*
* **Spark: Parse dotted property keys of nested transports** [`#5117`](https://github.com/OpenLineage/OpenLineage/pull/5117) [@anshu1991](https://github.com/anshu1991)
  *Keys like `spark.openlineage.transport.transport.properties.bootstrap.servers` (Kafka under `transform`) or `transport.transports.<name>.properties.*` (under `composite`) are no longer split into nested objects, which failed with `Cannot deserialize value of type java.lang.String from Object value`. Fixes [`#4985`](https://github.com/OpenLineage/OpenLineage/issues/4985).*
* **SQL: Fix panic on Snowflake multi-table inserts and collect their targets** [`#5135`](https://github.com/OpenLineage/OpenLineage/pull/5135) [@ksaiharshavinay](https://github.com/ksaiharshavinay)
  *Prevents the SQL parser from panicking on Snowflake `INSERT ALL` / `INSERT FIRST` statements, collects all unconditional, `WHEN`, and `ELSE` target tables as outputs, and preserves insert targets shadowed by a same-named CTE.*
* **SQL: Match CTE references by the dialect's identifier folding** [`#5178`](https://github.com/OpenLineage/OpenLineage/pull/5178) [@lhadhazy](https://github.com/lhadhazy)
  *Keys CTEs using each dialect's identifier-folding rules so CTE references written in a different case resolve to the CTE in both table and column lineage instead of being reported as phantom input tables.*

### Removed

* **Proxy: Remove the Fluentd proxy** [`#5201`](https://github.com/OpenLineage/OpenLineage/pull/5201) [@slachiewicz](https://github.com/slachiewicz)
  *Removes the experimental `proxy/fluentd` plugin, its Docker configuration, and its CI workflow.*
* **Spark: Remove `UnknownEntryFacetListener` and `spark_unknown` facet** [`#5191`](https://github.com/OpenLineage/OpenLineage/pull/5191) [@mobuchowski](https://github.com/mobuchowski)
  *Removes the obsolete `spark_unknown` run facet (disabled by default since 0.26.0 and superseded by `DebugRunFacet`), `UnknownEntryFacetListener`, and `LogicalPlanSerializer`. Existing `spark.openlineage.facets.spark_unknown.disabled` settings continue to parse as a no-op.*

## [1.55.0](https://github.com/OpenLineage/OpenLineage/compare/1.54.0...1.55.0)

### Added

* **Client/Go: Add OAuth 2.0 client credentials authentication** [`#4940`](https://github.com/OpenLineage/OpenLineage/pull/4940) [@rahul-madaan](https://github.com/rahul-madaan)
  *Adds the `oauth2` HTTP authentication type to the Go client, matching Java and Python, with `client_secret_basic` or `client_secret_post` credentials and token refresh.*
* **dbt: Support dbt Core v2 with live OpenTelemetry events** [`#5064`](https://github.com/OpenLineage/OpenLineage/pull/5064) [@mobuchowski](https://github.com/mobuchowski)
  *`dbt-ol` detects dbt Core v2 and emits lineage while dbt runs by reading its OpenTelemetry output. **Breaking:** on v2, node jobs are named by `unique_id`; unit tests get the `UNIT_TEST` job type and no datasets; commands that produce no lineage (`compile`, `run-operation`, `docs generate`, `deps`, ...) run as plain dbt without wrapper events, also on v1.*
* **OData: Add experimental OData catalog integration** [`#4967`](https://github.com/OpenLineage/OpenLineage/pull/4967) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Adds a read-only service that scans OData v4 services and emits a `DatasetEvent` with schema, row count, and last-updated time for each entity set, with SAP Datasphere as the worked example.*
* **Spark: Add Dataproc Metastore properties to Hive catalog facets** [`#4461`](https://github.com/OpenLineage/OpenLineage/pull/4461) [@tnazarew](https://github.com/tnazarew)
  *Detects Dataproc Metastore from `spark.dataproc.metastore.*` settings and adds its service name, project, and location to the catalog properties of Hive and Iceberg Hive catalogs.*
* **SQL: Accept a default database in parser APIs** [`#5067`](https://github.com/OpenLineage/OpenLineage/pull/5067) [@autoCAT6](https://github.com/autoCAT6)
  *The Rust, Python, and Java parser APIs and `openlineage.common.sql.parse` accept a default database that qualifies unqualified tables and column lineage origins. Java callers pass it through `ParseOptions`.*

### Changed

* **Client/Python: Share the composite transport shutdown timeout** [`#5060`](https://github.com/OpenLineage/OpenLineage/pull/5060) [@vishwanathmuthuraman](https://github.com/vishwanathmuthuraman)
  *`CompositeTransport.close(timeout)` passes each child transport the remaining time instead of the full timeout, so total shutdown time no longer grows with the number of transports.*
* **dbt: Drop the dbt-core dependency** [`#5063`](https://github.com/OpenLineage/OpenLineage/pull/5063) [@mobuchowski](https://github.com/mobuchowski)
  *`openlineage-dbt` no longer installs `dbt-core`, which overwrote dbt Core v2 installations. `jinja2` is now declared directly in `openlineage-integration-common`.*

### Fixed

* **Clients: Keep environment and YAML values as text for string settings** [`#5111`](https://github.com/OpenLineage/OpenLineage/pull/5111) [@mobuchowski](https://github.com/mobuchowski)
  *Tag values, API keys, file paths, headers, and other string settings that look like numbers or booleans are kept as written instead of being decoded, which fixes tags with non-string values and API keys such as `1234e5678` being sent as `Bearer inf`.*
* **dbt: Keep dbt's outcome when structured-logs parsing fails** [`#5108`](https://github.com/OpenLineage/OpenLineage/pull/5108) [@gusvargas](https://github.com/gusvargas)
  *In `--consume-structured-logs` mode, lineage parsing errors no longer abandon dbt or change its exit code, and unsupported commands such as `run-operation` now run dbt instead of exiting 0.*
* **dbt: Treat warn status on model runs as success** [`#5068`](https://github.com/OpenLineage/OpenLineage/pull/5068) [@smitstay](https://github.com/smitstay)
  *A `warn` status on model and snapshot runs, such as an unchanged Snowflake dynamic table on dbt v2, is reported as success instead of raising `ValueError`.*
* **dbt, SQL: Preserve dbt source identifiers and MySQL UPDATE join inputs** [`#5066`](https://github.com/OpenLineage/OpenLineage/pull/5066) [@mattfaltyn](https://github.com/mattfaltyn)
  *dbt source datasets use the physical `identifier` when set, matching column lineage, and MySQL `UPDATE ... JOIN` statements report joined tables and tables in `ON` subqueries as inputs.*
* **Hive: Fix NullPointerException when generating runId in Hive CLI** [`#5091`](https://github.com/OpenLineage/OpenLineage/pull/5091) [@tnazarew](https://github.com/tnazarew)
  *Derives the runId from `QueryPlan` when `QueryInfo` is unavailable, which stopped all lineage events under Hive CLI since 1.40.0.*
* **Spark: Keep MERGE source columns in Iceberg column lineage** [`#5109`](https://github.com/OpenLineage/OpenLineage/pull/5109) [@mobuchowski](https://github.com/mobuchowski)
  *Keeps MERGE source columns in column lineage for Iceberg copy-on-write MERGE on Spark 4.1 and for partitioned Iceberg tables, and fixes column lineage for cached datasets.*
* **Spark: Report datasets for Iceberg rewrite actions on Spark 4.1** [`#4994`](https://github.com/OpenLineage/OpenLineage/pull/4994) [@MSDehghan](https://github.com/MSDehghan)
  *Reports the compacted table as input and output for `rewrite_data_files` on Spark 4.1 with Iceberg 1.11+, where reads and writes go through `SparkRewriteTable`.*
* **Spark: Report nested Delta MERGE source datasets** [`#5080`](https://github.com/OpenLineage/OpenLineage/pull/5080) [@MSDehghan](https://github.com/MSDehghan)
  *Reports Delta MERGE source datasets behind joins, filters, aggregates, and parquet-backed temporary views.*
* **Spark: Skip Iceberg input statistics when the facet is disabled** [`#5015`](https://github.com/OpenLineage/OpenLineage/pull/5015) [@MSDehghan](https://github.com/MSDehghan)
  *Stops scanning Iceberg data files on the listener thread when `inputStatistics` is disabled, and no longer logs a warning for scans without `tasks()`.*
* **Spark: Skip unavailable RDD file paths** [`#5082`](https://github.com/OpenLineage/OpenLineage/pull/5082) [@MSDehghan](https://github.com/MSDehghan)
  *One unavailable file path no longer aborts RDD dataset extraction, and expected extraction misses are logged at DEBUG.*
* **Spark: Support shaded Kafka topic partitions on Databricks** [`#5101`](https://github.com/OpenLineage/OpenLineage/pull/5101) [@autoCAT6](https://github.com/autoCAT6)
  *Reports Kafka streaming inputs on Databricks, which uses the shaded `kafkashaded.org.apache.kafka.common.TopicPartition` class.*
* **SQL: Keep CTE source tables as inputs when defaults are set** [`#5113`](https://github.com/OpenLineage/OpenLineage/pull/5113) [@mobuchowski](https://github.com/mobuchowski)
  *CTE source tables stay in the inputs when a default schema or database is set, or when a source table has the same name as a CTE.*

## [1.54.0](https://github.com/OpenLineage/OpenLineage/compare/1.53.0...1.54.0)

### Added

* **Client/Java: Support HTTP proxies** [`#4998`](https://github.com/OpenLineage/OpenLineage/pull/4998) [@jakub-moravec](https://github.com/jakub-moravec)
  *Routes HTTP events through JVM proxy settings or an explicit transport proxy, with configurable hosts that bypass the proxy.*
* **Client/Java: Support Unix domain socket URLs** [`#4920`](https://github.com/OpenLineage/OpenLineage/pull/4920) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Delivers HTTP events through `unix://` collector sockets on Java 16 or later, using the existing endpoint, authentication, and compression settings.*
* **Client/Python: Add custom CA certificates and mutual TLS** [`#4983`](https://github.com/OpenLineage/OpenLineage/pull/4983) [@srujankgandla](https://github.com/srujankgandla)
  *Adds `sslContext` settings for a CA bundle, client certificate, and client key to the HTTP transport.*
* **Client/Python: Detect PR numbers in Bitbucket Pipelines and Azure Pipelines** [`#5041`](https://github.com/OpenLineage/OpenLineage/pull/5041) [@himakolavennu](https://github.com/himakolavennu)
  *Populates `pullRequestNumber` in the source code location facet from Bitbucket and Azure Pipelines environment variables.*
* **Clients: Add OAuth 2.0 client credentials authentication** [`#4935`](https://github.com/OpenLineage/OpenLineage/pull/4935) [@rahul-madaan](https://github.com/rahul-madaan)
  *Adds the `oauth2_client_credentials` HTTP authentication provider to the Java and Python clients, with token caching and refresh.*
* **dbt: Add IBM watsonx.data Presto adapter support** [`#4978`](https://github.com/OpenLineage/OpenLineage/pull/4978) [@aseelert](https://github.com/aseelert)
  *Recognizes `watsonx_presto` profiles and emits datasets in the same `presto://host:port` namespace as PrestoDB.*
* **dbt: Add PrestoDB adapter support** [`#4969`](https://github.com/OpenLineage/OpenLineage/pull/4969) [@aseelert](https://github.com/aseelert)
  *Recognizes `presto` profiles and derives dataset namespaces from the Presto host and port.*
* **Spark: Add column lineage for CREATE and REPLACE TABLE AS SELECT** [`#4984`](https://github.com/OpenLineage/OpenLineage/pull/4984) [@ujwalkumar-meesho](https://github.com/ujwalkumar-meesho)
  *Traverses childless CTAS and RTAS query plans and nested operators to capture complete column dependencies on Spark 3.5 and Databricks runtimes.*
* **Spark: Emit outputs for relation-backed streaming writes** [`#4908`](https://github.com/OpenLineage/OpenLineage/pull/4908) [@MSDehghan](https://github.com/MSDehghan)
  *Captures catalog-aware output datasets for non-Kafka Structured Streaming V2 writes, including Iceberg sinks, on Spark 3.2 or later.*
* **Spec: Add capture timestamps to data quality metrics** [`#4936`](https://github.com/OpenLineage/OpenLineage/pull/4936) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Adds optional `captureDate` to `DataQualityMetricsDatasetFacet` to identify when the reported dataset metrics were captured.*

### Changed

* **Spark: Add target tables to metadata-only DELETE job names** [`#5033`](https://github.com/OpenLineage/OpenLineage/pull/5033) [@MSDehghan](https://github.com/MSDehghan)
  *Includes the target table in supported metadata-only DELETE job names so deletes against different tables produce distinct jobs.*
* **SQL: Upgrade sqlparser and preserve lineage for new SQL forms** [`#5046`](https://github.com/OpenLineage/OpenLineage/pull/5046) [@mobuchowski](https://github.com/mobuchowski)
  *Upgrades sqlparser to 0.63.0, captures dependencies in aggregate WHERE predicates, ESCAPE expressions, IS JSON operands, and Redshift expression unpivoting, and explicitly rejects unsupported SQL pipe queries.*

### Fixed

* **Client/Go: Accept all successful HTTP responses** [`#4939`](https://github.com/OpenLineage/OpenLineage/pull/4939) [@rahul-madaan](https://github.com/rahul-madaan)
  *Treats every HTTP 2xx response as success, including `202 Accepted` responses from consumers that queue events.*
* **Client/Java: Ignore historical GC time in circuit breaker checks** [`#4956`](https://github.com/OpenLineage/OpenLineage/pull/4956) [@Daksha1611](https://github.com/Daksha1611)
  *Initializes the garbage collection baseline correctly so GC time accumulated before the first check does not trigger the circuit breaker.*
* **Client/Java: Preserve fully qualified JDBC table names** [`#5044`](https://github.com/OpenLineage/OpenLineage/pull/5044) [@MSDehghan](https://github.com/MSDehghan)
  *Avoids prepending the JDBC URL database to table names that already include a database, including SQL Server cross-database references.*
* **Client/Python: Serialize dates and UUIDs as canonical strings** [`#4942`](https://github.com/OpenLineage/OpenLineage/pull/4942) [@ptimizeroracle](https://github.com/ptimizeroracle)
  *Serializes `datetime` and `date` values with ISO formatting and UUIDs as strings instead of non-serializable placeholders in events and custom facets.*
* **dbt: Skip exposure job events and handle null Datadog routing fields** [`#4990`](https://github.com/OpenLineage/OpenLineage/pull/4990) [@himakolavennu](https://github.com/himakolavennu)
  *Skips job events for non-executable exposures while preserving their dataset metadata, and handles null integration and job type values in Datadog routing.*
* **Flink: Preserve Kafka datasets with unsupported deserializers** [`#4966`](https://github.com/OpenLineage/OpenLineage/pull/4966) [@josemasa13](https://github.com/josemasa13)
  *Retains Kafka input dataset identities when a custom deserializer cannot provide a schema facet.*
* **Spark: Avoid reusing Iceberg commit reports across runs** [`#5030`](https://github.com/OpenLineage/OpenLineage/pull/5030) [@MSDehghan](https://github.com/MSDehghan)
  *Removes matched commit reports from the shared catalog reporter and caches them per run so later runs do not reuse reports already claimed by an earlier run.*
* **Spark: Avoid scanning dynamic file indexes for input statistics** [`#4977`](https://github.com/OpenLineage/OpenLineage/pull/4977) [@MSDehghan](https://github.com/MSDehghan)
  *Uses cached file listings or stored catalog statistics to avoid starting Spark jobs on the listener thread while collecting optional input statistics.*
* **Spark: Cancel facet tasks when event processing is interrupted** [`#4922`](https://github.com/OpenLineage/OpenLineage/pull/4922) [@mobuchowski](https://github.com/mobuchowski)
  *Cancels pending dataset or facet work when its waiting thread is interrupted, reducing prolonged memory retention and occupied executor threads.*
* **Spark: Capture remaining properties when one configured key is unset** [`#5054`](https://github.com/OpenLineage/OpenLineage/pull/5054) [@sg0709](https://github.com/sg0709)
  *Handles each `capturedProperties` lookup separately so a missing runtime configuration key does not discard other available properties.*
* **Spark: Derive dataset lifecycle changes from the save mode** [`#5031`](https://github.com/OpenLineage/OpenLineage/pull/5031) [@MSDehghan](https://github.com/MSDehghan)
  *Reports CREATE and OVERWRITE only for the corresponding save modes, avoiding incorrect lifecycle facets on JDBC, Delta path, and generic provider appends.*
* **Spark: Include computed MERGE assignments in column lineage** [`#4991`](https://github.com/OpenLineage/OpenLineage/pull/4991) [@MSDehghan](https://github.com/MSDehghan)
  *Captures source dependencies for casts, not-null checks, functions, and arithmetic in MERGE assignments instead of retaining only bare column references.*
* **Spark: Inject Iceberg metrics reporters when catalog caching is disabled** [`#5013`](https://github.com/OpenLineage/OpenLineage/pull/5013) [@MSDehghan](https://github.com/MSDehghan)
  *Registers metrics reporters for uncached Iceberg catalogs so commit report facets can be emitted with `cache-enabled=false`.*
* **Spark: Isolate facet builder failures** [`#5023`](https://github.com/OpenLineage/OpenLineage/pull/5023) [@MSDehghan](https://github.com/MSDehghan)
  *Continues building events and other facets when a facet builder throws an exception or linkage error.*
* **Spark: Keep V2 datasets when version lookup fails** [`#5020`](https://github.com/OpenLineage/OpenLineage/pull/5020) [@MSDehghan](https://github.com/MSDehghan)
  *Emits DataSourceV2 datasets without a version facet when the catalog version lookup fails, preserving the other datasets in the event.*
* **Spark: Preserve Delta lineage for top-level adaptive queries** [`#4932`](https://github.com/OpenLineage/OpenLineage/pull/4932) [@mobuchowski](https://github.com/mobuchowski)
  *Uses root execution IDs on Spark 3.4 or later to retain user queries with Adaptive Query Execution while filtering nested Delta executions.*
* **Spark: Preserve JDBC inputs in joins following subqueries** [`#5014`](https://github.com/OpenLineage/OpenLineage/pull/5014) [@MSDehghan](https://github.com/MSDehghan)
  *Parses the full `dbtable` expression when a parenthesized subquery is followed by a join, retaining all input tables.*
* **Spark: Prevent late task metrics retention** [`#4921`](https://github.com/OpenLineage/OpenLineage/pull/4921) [@mobuchowski](https://github.com/mobuchowski)
  *Ignores task metrics for stages with no active job owner, preventing orphaned metrics from accumulating after job cancellation.*
* **Spark: Retain matching Iceberg metrics reports across catalogs** [`#5009`](https://github.com/OpenLineage/OpenLineage/pull/5009) [@MSDehghan](https://github.com/MSDehghan)
  *Stops searching after finding a matching scan or commit report so a later catalog's empty result cannot discard it.*
* **Spark: Skip unsupported Iceberg metrics catalogs safely** [`#4952`](https://github.com/OpenLineage/OpenLineage/pull/4952) [@MSDehghan](https://github.com/MSDehghan)
  *Skips unsupported or missing Iceberg catalogs during metrics reporter injection instead of failing lineage event construction.*
* **Spark: Support Iceberg Glue catalogs configured with type=glue** [`#5037`](https://github.com/OpenLineage/OpenLineage/pull/5037) [@alokr-dhub](https://github.com/alokr-dhub)
  *Recognizes the Glue catalog shorthand and emits the correct AWS Glue table identity and TABLE symlink.*
* **Spark: Tolerate duplicate files in Iceberg input statistics** [`#5022`](https://github.com/OpenLineage/OpenLineage/pull/5022) [@MSDehghan](https://github.com/MSDehghan)
  *Counts each data file once when it appears in multiple scan tasks, preventing duplicate-key errors from dropping input datasets.*
* **Spark: Use qualified JDBC names when matching column lineage inputs** [`#4992`](https://github.com/OpenLineage/OpenLineage/pull/4992) [@MSDehghan](https://github.com/MSDehghan)
  *Uses consistent schema-qualified dataset identifiers when matching JDBC query columns to input datasets.*
* **SQL: Handle BigQuery UNNEST and UNPIVOT table factors** [`#4962`](https://github.com/OpenLineage/OpenLineage/pull/4962) [@MostafaAbdelsalam11](https://github.com/MostafaAbdelsalam11)
  *Preserves query lineage around UNNEST expressions and visits the source table and alias of UNPIVOT instead of failing the entire query.*
* **SQL: Include QUALIFY subquery inputs** [`#4915`](https://github.com/OpenLineage/OpenLineage/pull/4915) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables referenced only by nested QUALIFY subqueries in SQL table lineage.*

## [1.53.0](https://github.com/OpenLineage/OpenLineage/compare/1.52.0...1.53.0)

### Added

* **Client/Java: Add configurable retries to the GCP Lineage transport** [`#4759`](https://github.com/OpenLineage/OpenLineage/pull/4759) [@tnazarew](https://github.com/tnazarew)
  *Exposes GCP Lineage API retry settings through transport configuration and applies them to the underlying client.*
* **Client/Java: Add configurable retries to the GCS transport** [`#4798`](https://github.com/OpenLineage/OpenLineage/pull/4798) [@tnazarew](https://github.com/tnazarew)
  *Exposes the lineage producer's retry policy through `GcsTransport` configuration instead of always using defaults.*
* **Client/Java: Generate singleton-enum discriminated unions** [`#4778`](https://github.com/OpenLineage/OpenLineage/pull/4778) [@mobuchowski](https://github.com/mobuchowski)
  *Generates typed Jackson union interfaces and concrete variants, enabling correct construction and deserialization of explicit lineage entries.*
* **Client/Java: Support Oracle TNS connect descriptors** [`#4812`](https://github.com/OpenLineage/OpenLineage/pull/4812) [@karthikchundi-commits](https://github.com/karthikchundi-commits)
  *Parses Oracle RAC and failover TNS descriptors into stable `oracle://host:port` dataset namespaces.*
* **Client/Python and Spark: Add Python 3.14 and Spark 4.2 support** [`#4747`](https://github.com/OpenLineage/OpenLineage/pull/4747) [@mobuchowski](https://github.com/mobuchowski)
  *Adds Python 3.14 support and validates the Spark integration on Spark 4.2 with Java 17 and Java 21.*
* **Client/Python: Add dataset normalization** [`#4465`](https://github.com/OpenLineage/OpenLineage/pull/4465) [@kchledowski](https://github.com/kchledowski)
  *Adds opt-in normalization of input and output datasets before the Python client emits an event.*
* **dbt/Athena: Add Glue dataset symlinks** [`#4875`](https://github.com/OpenLineage/OpenLineage/pull/4875) [@mobuchowski](https://github.com/mobuchowski)
  *Adds canonical AWS Glue table identifiers as symlinks for datasets emitted by the dbt Athena integration.*
* **Flink: Add Kinesis lineage visitors** [`#4861`](https://github.com/OpenLineage/OpenLineage/pull/4861) [@fmorillo7694](https://github.com/fmorillo7694)
  *Aligns SQL and DataStream Kinesis dataset identities and converts Kinesis type metadata into schema facets.*
* **Spark: Add ClickHouse V2 catalog handler** [`#4878`](https://github.com/OpenLineage/OpenLineage/pull/4878) [@MSDehghan](https://github.com/MSDehghan)
  *Adds dataset identifiers plus catalog and storage facets for reads and writes through the official ClickHouse V2 catalog.*
* **Spark: Add descriptions to column lineage transformations** [`#4782`](https://github.com/OpenLineage/OpenLineage/pull/4782) [@mobuchowski](https://github.com/mobuchowski) with [@tnazarew](https://github.com/tnazarew)
  *Captures expression descriptions while resolving Spark column-level lineage transformation chains.*
* **Spark: Add Lakehouse catalog handler** [`#4797`](https://github.com/OpenLineage/OpenLineage/pull/4797) [@tnazarew](https://github.com/tnazarew)
  *Adds dedicated handling for Google Lakehouse Catalog identifiers instead of relying on the generic REST catalog path.*
* **Spark: Emit LOAD DATA source paths as inputs** [`#4848`](https://github.com/OpenLineage/OpenLineage/pull/4848) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Emits the filesystem path read by `LOAD DATA INPATH` as an input dataset alongside the target table output.*
* **Spec: Add explicit lineage facets** [`#4804`](https://github.com/OpenLineage/OpenLineage/pull/4804) [@mobuchowski](https://github.com/mobuchowski)
  *Adds Job and Dataset facets for declaring exact dataset-, field-, and job-level relationships without Cartesian-product inference.*
* **SQL: Support parenthesized joins** [`#4859`](https://github.com/OpenLineage/OpenLineage/pull/4859) [@mattfaltyn](https://github.com/mattfaltyn)
  *Extracts table lineage from nested join expressions while preserving aliases, constraints, and subquery traversal.*

### Changed

* **Client/Python: Replace httpx with httpx2** [`#4902`](https://github.com/OpenLineage/OpenLineage/pull/4902) [@dolfinus](https://github.com/dolfinus)
  *Moves `AsyncHttpTransport` to the maintained `httpx2` drop-in replacement and updates related configuration and tests.*
* **Clients: Enforce dependentRequired in generated models** [`#4819`](https://github.com/OpenLineage/OpenLineage/pull/4819) [@mobuchowski](https://github.com/mobuchowski)
  *Adds Java, Python, and Go validation for schema fields that must be supplied together, including explicit lineage job identities.*

### Fixed

* **Client/Java: Fix JDBC IPv6 custom-port extraction** [`#4612`](https://github.com/OpenLineage/OpenLineage/pull/4612) [@matveeysv](https://github.com/matveeysv)
  *Parses custom ports after bracketed IPv6 hosts without appending an incorrect default port.*
* **Client/Java: Make ReducedDataset facet comparison null-safe** [`#4838`](https://github.com/OpenLineage/OpenLineage/pull/4838) [@MSDehghan](https://github.com/MSDehghan)
  *Prevents partition-aware dataset reduction from failing when generated or mocked datasets have null facets.*
* **Client/Python: Keep the async worker alive after wait** [`#4824`](https://github.com/OpenLineage/OpenLineage/pull/4824) [@mattfaltyn](https://github.com/mattfaltyn)
  *Keeps `AsyncHttpTransport` usable after `wait_for_completion()` so later events are still delivered.*
* **Client/Python: Prevent async release-queue deadlock** [`#4882`](https://github.com/OpenLineage/OpenLineage/pull/4882) [@mattfaltyn](https://github.com/mattfaltyn)
  *Moves released completion events to a worker-owned backlog so bursts cannot block the sole worker on its bounded queue.*
* **Client/Python: Queue async completion events atomically** [`#4900`](https://github.com/OpenLineage/OpenLineage/pull/4900) [@mattfaltyn](https://github.com/mattfaltyn)
  *Prevents terminal run events from being stranded when their `START` event completes concurrently.*
* **Client/Python: Read configuration files as UTF-8** [`#4509`](https://github.com/OpenLineage/OpenLineage/pull/4509) [@hcthakur2004](https://github.com/hcthakur2004)
  *Avoids locale-dependent decoding failures by reading Python client YAML configuration explicitly as UTF-8.*
* **dbt: Read OPENLINEAGE_CONTEXT on the local-artifacts path** [`#4808`](https://github.com/OpenLineage/OpenLineage/pull/4808) [@chuenchen309](https://github.com/chuenchen309)
  *Propagates standardized parent and root run metadata when the dbt wrapper consumes local artifacts.*
* **dbt: Set the data-quality assertion name on structured-log events** [`#4809`](https://github.com/OpenLineage/OpenLineage/pull/4809) [@chuenchen309](https://github.com/chuenchen309)
  *Adds the dbt test name to structured-log `dataQualityAssertions`, matching the run-results processor.*
* **dbt: Use test_metadata presence when parsing assertions** [`#4777`](https://github.com/OpenLineage/OpenLineage/pull/4777) [@kacpermuda](https://github.com/kacpermuda)
  *Restores short assertion types and column associations for generic tests in dbt manifest v12.*
* **Great Expectations: Emit a valid producer URI and timezone-aware eventTime** [`#4846`](https://github.com/OpenLineage/OpenLineage/pull/4846) [@chuenchen309](https://github.com/chuenchen309)
  *Replaces the unresolved producer placeholder and emits RFC 3339 timestamps with a UTC offset.*
* **Great Expectations: Restore data-quality metrics on 1.x** [`#4733`](https://github.com/OpenLineage/OpenLineage/pull/4733) [@chuenchen309](https://github.com/chuenchen309)
  *Uses the renamed expectation type field and maps file-size results to `bytes`, restoring metrics and assertions.*
* **Great Expectations: Stop forwarding data_context on 1.x** [`#4811`](https://github.com/OpenLineage/OpenLineage/pull/4811) [@chuenchen309](https://github.com/chuenchen309)
  *Allows `OpenLineageValidationAction` to construct on Great Expectations 1.x while retaining compatibility with versions that require the argument.*
* **Java integrations: Upgrade Jackson to 2.18.8 for CVE-2026-54512 and CVE-2026-54513** [`#4765`](https://github.com/OpenLineage/OpenLineage/pull/4765) [@sulikismaylovv](https://github.com/sulikismaylovv)
  *Updates bundled Jackson dependencies across Java, Spark, Flink, and Hive and adjusts shaded jars for the newer release.*
* **Java integrations: Upgrade Jackson to 2.18.9** [`#4853`](https://github.com/OpenLineage/OpenLineage/pull/4853) [@Poojitha-R-Rao](https://github.com/Poojitha-R-Rao)
  *Applies the subsequent Jackson patch release consistently across the Java client and integrations.*
* **Spark: Apply removePath.pattern to RDD datasets** [`#4726`](https://github.com/OpenLineage/OpenLineage/pull/4726) [@zerafachris](https://github.com/zerafachris)
  *Applies configured dataset path removal to RDD job inputs and outputs, matching SQL and DataFrame behavior.*
* **Spark: Clean up retained lifecycle state** [`#4894`](https://github.com/OpenLineage/OpenLineage/pull/4894) [@mobuchowski](https://github.com/mobuchowski)
  *Evicts completed jobs, stages, and metrics so long-lived Spark drivers do not retain state without bound.*
* **Spark: Extract Delta output from V1 micro-batch writes** [`#4884`](https://github.com/OpenLineage/OpenLineage/pull/4884) [@MSDehghan](https://github.com/MSDehghan)
  *Restores output datasets for Spark 4 structured-streaming writes through Delta's V1 sink.*
* **Spark: Fix Databricks COPY INTO lineage** [`#4850`](https://github.com/OpenLineage/OpenLineage/pull/4850) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Emits source inputs and Unity Catalog target outputs for proprietary Databricks `COPY INTO` plan variants.*
* **Spark: Fix Databricks CTAS output lineage** [`#4849`](https://github.com/OpenLineage/OpenLineage/pull/4849) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Restores output datasets for CTAS and related V2 create or replace commands on Databricks runtimes.*
* **Spark: Fix Databricks DELETE lineage** [`#4815`](https://github.com/OpenLineage/OpenLineage/pull/4815) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Emits the DELETE target as an output and tables referenced by predicate subqueries as inputs.*
* **Spark: Fix Databricks UPDATE lineage** [`#4835`](https://github.com/OpenLineage/OpenLineage/pull/4835) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Emits UPDATE targets and SET or WHERE subquery inputs from proprietary Databricks plan nodes.*
* **Spark: Prevent read-only V2 plans from becoming outputs** [`#4898`](https://github.com/OpenLineage/OpenLineage/pull/4898) [@MSDehghan](https://github.com/MSDehghan)
  *Stops read-only V2 scans, such as lazy Iceberg checkpoints, from being reported as writes.*
* **Spark: Register the V1 micro-batch output builder for Spark 4** [`#4772`](https://github.com/OpenLineage/OpenLineage/pull/4772) [@MSDehghan](https://github.com/MSDehghan)
  *Restores output lineage for Spark 4 structured-streaming jobs that use V1 sinks.*
* **Spark: Report Iceberg writes through the cached catalog** [`#4896`](https://github.com/OpenLineage/OpenLineage/pull/4896) [@JDarDagran](https://github.com/JDarDagran)
  *Resolves maintenance-action datasets from the underlying Iceberg relation when writes use `SparkCachedTableCatalog`.*
* **Spark: Support Spark 4.2 CatalogManager compatibility** [`#4779`](https://github.com/OpenLineage/OpenLineage/pull/4779) [@mobuchowski](https://github.com/mobuchowski)
  *Avoids listener failures after Spark 4.2 changed `CatalogManager` from a class to an interface.*
* **SQL: Fix MySQL multi-table DELETE lineage** [`#4775`](https://github.com/OpenLineage/OpenLineage/pull/4775) [@mattfaltyn](https://github.com/mattfaltyn)
  *Classifies explicit DELETE targets as outputs and joined lookup tables as inputs.*
* **SQL: Fix Snowflake COPY unload lineage** [`#4791`](https://github.com/OpenLineage/OpenLineage/pull/4791) [@mattfaltyn](https://github.com/mattfaltyn)
  *Reports source tables as inputs and the destination location as output for Snowflake unload statements.*
* **SQL: Include aggregate filter lineage** [`#4865`](https://github.com/OpenLineage/OpenLineage/pull/4865) [@mattfaltyn](https://github.com/mattfaltyn)
  *Captures predicate columns and subquery tables referenced only by aggregate `FILTER` expressions.*
* **SQL: Include ARRAY subquery inputs** [`#4763`](https://github.com/OpenLineage/OpenLineage/pull/4763) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables referenced by BigQuery `ARRAY` subqueries in input lineage.*
* **SQL: Include HAVING subquery inputs** [`#4785`](https://github.com/OpenLineage/OpenLineage/pull/4785) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables read only by subqueries in `HAVING` expressions.*
* **SQL: Include JOIN-condition subquery inputs** [`#4783`](https://github.com/OpenLineage/OpenLineage/pull/4783) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables read only by subqueries in `JOIN ... ON` conditions.*
* **SQL: Include MERGE-predicate subquery inputs** [`#4855`](https://github.com/OpenLineage/OpenLineage/pull/4855) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables referenced only by subqueries in `MERGE ON` predicates.*
* **SQL: Include UPDATE-assignment subquery inputs** [`#4767`](https://github.com/OpenLineage/OpenLineage/pull/4767) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables read by subqueries in `UPDATE SET` assignment expressions.*
* **SQL: Include VALUES subquery inputs** [`#4788`](https://github.com/OpenLineage/OpenLineage/pull/4788) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables read by scalar subqueries inside `VALUES` rows.*
* **SQL: Preserve lineage through derived PIVOT inputs** [`#4852`](https://github.com/OpenLineage/OpenLineage/pull/4852) [@mattfaltyn](https://github.com/mattfaltyn)
  *Retains source datasets when a Snowflake `PIVOT` wraps a derived table.*

## [1.52.0](https://github.com/OpenLineage/OpenLineage/compare/1.51.0...1.52.0)

### Added

* **Add generic OpenLineage context configuration for propagating parent-run info** [`#4682`](https://github.com/OpenLineage/OpenLineage/pull/4682) [@kacpermuda](https://github.com/kacpermuda)
  *Adds one JSON context payload for parent-run info, replacing 6 separate config keys in dbt and Spark.*
* **Dbt: Capture incremental-strategy config and run-wide full_refresh** [`#4716`](https://github.com/OpenLineage/OpenLineage/pull/4716) [@himakolavennu](https://github.com/himakolavennu)
  *Captures incremental model settings, such as strategy and partitioning, plus a run-wide full_refresh flag.*
* **dbt: Emit exposures as a dataset facet on dbt model datasets** [`#4705`](https://github.com/OpenLineage/OpenLineage/pull/4705) [@himakolavennu](https://github.com/himakolavennu)
  *Adds exposures, such as dashboards and notebooks, as a dataset facet, so lineage now includes table-to-exposure links.*
* **Flink: Allow disabling checkpoint tracking to reduce excessive RUNNING events** [`#4744`](https://github.com/OpenLineage/OpenLineage/pull/4744) [@wangxiaojing](https://github.com/wangxiaojing)
  *Adds a setting to turn off checkpoint tracking, cutting unnecessary RUNNING events and REST calls.*
* **GreatExpectations: Implement FileSizeExpectationsParser for file asset validation** [`#4698`](https://github.com/OpenLineage/OpenLineage/pull/4698) [@maitraymukeshkumarmodi-aiml](https://github.com/maitraymukeshkumarmodi-aiml)
  *Implements file size checks, so file size expectation results now produce a fileSize facet instead of being ignored.*
* **Spec: Extend ParentRunFacet with parent and root facets** [`#4680`](https://github.com/OpenLineage/OpenLineage/pull/4680) [@kacpermuda](https://github.com/kacpermuda)
  *Adds an optional facets field to ParentRunFacet, so producers can forward parent and root facets to child events.*
* **Client/Python: Add new Datadog DCs** [`#4711`](https://github.com/OpenLineage/OpenLineage/pull/4711) [@HeroCC](https://github.com/HeroCC)
  *Adds the new UK1 and US2 FedRAMP Datadog sites to the transport's accepted site list.*

### Fixed

* **Client/Java: Fix deserialization crash for facet fields literally named additionalProperties** [`#4743`](https://github.com/OpenLineage/OpenLineage/pull/4743) [@zerafachris](https://github.com/zerafachris)
  *Fixes a crash when a facet field is named additionalProperties, which confused the JSON deserialiser.*
* **Client/Python: Don't recurse deep_merge_dicts into a non-dict value** [`#4731`](https://github.com/OpenLineage/OpenLineage/pull/4731) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes a crash when merging a scalar config value with a dict value from another source.*
* **Client/Python: Fix async HTTP transport shutdown to wait for events sharing an ID** [`#4728`](https://github.com/OpenLineage/OpenLineage/pull/4728) [@mattfaltyn](https://github.com/mattfaltyn)
  *Fixes shutdown so it waits for every event, even when several events share the same ID.*
* **Client/Python: Fix several async transport issues in the Datadog transport** [`#4694`](https://github.com/OpenLineage/OpenLineage/pull/4694) [@mobuchowski](https://github.com/mobuchowski)
  *Fixes high CPU use and a memory leak in the Datadog transport's async worker.*
* **Client/Python: Make with_additional_properties() facets picklable** [`#4729`](https://github.com/OpenLineage/OpenLineage/pull/4729) [@zerafachris](https://github.com/zerafachris)
  *Fixes a pickling error for facets built with with_additional_properties().*
* **Client/Python: Match tag keys case-insensitively in both directions** [`#4722`](https://github.com/OpenLineage/OpenLineage/pull/4722) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes tag matching so a user tag overrides an integration tag, regardless of letter case.*
* **Client/Python: Restore HTTP debuglevel after emit failure** [`#4696`](https://github.com/OpenLineage/OpenLineage/pull/4696) [@hcthakur2004](https://github.com/hcthakur2004)
  *Restores the HTTP debug level after a failed emit, so it does not stay switched on for later requests.*
* **Common/dbt: Consume --openlineage-dbt-job-name in its --opt=value form** [`#4730`](https://github.com/OpenLineage/OpenLineage/pull/4730) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes job name handling so `--openlineage-dbt-job-name=value` no longer breaks the dbt run.*
* **Common/dbt: Let the ~/.dbt profiles directory fallback run** [`#4725`](https://github.com/OpenLineage/OpenLineage/pull/4725) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes the profiles directory lookup so it now falls back to `~/.dbt/` as intended.*
* **Common/dbt: Resolve dbt test seed inputs by alias, not logical name** [`#4732`](https://github.com/OpenLineage/OpenLineage/pull/4732) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes seed input resolution so tests use the seed's alias instead of its logical name.*
* **Common/dbt: Separate the default spark port from the host** [`#4724`](https://github.com/OpenLineage/OpenLineage/pull/4724) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes a missing colon in the default Spark port, which broke the dataset namespace.*
* **Common/dbt: Use the dataset namespace for the SQL query externalQuery facet** [`#4723`](https://github.com/OpenLineage/OpenLineage/pull/4723) [@chuenchen309](https://github.com/chuenchen309)
  *Fixes the SQL query externalQuery facet to use the dataset namespace, not a placeholder value.*
* **Sql: Include WHERE subquery inputs in table lineage** [`#4752`](https://github.com/OpenLineage/OpenLineage/pull/4752) [@mattfaltyn](https://github.com/mattfaltyn)
  *Includes tables referenced only in a WHERE subquery, such as WHERE EXISTS, in table lineage.*

## [1.51.0](https://github.com/OpenLineage/OpenLineage/compare/1.50.0...1.51.0)

### Added

* **Dbt: Capture dbt model meta/config values** [`#4653`](https://github.com/OpenLineage/OpenLineage/pull/4653) [@mobuchowski](https://github.com/mobuchowski)
  *Capture per-model `config` values (e.g. `materialized`, `access`, `owner`, `group`) and the user-defined `meta` map from the dbt manifest into a new `dbt_model` dataset facet, attached in both the legacy/local and structured-logs dbt processors.*
* **Spark: Add support for open source Unity Catalog (Spark 4.0)** [`#3674`](https://github.com/OpenLineage/OpenLineage/pull/3674) [@arturowczarek](https://github.com/arturowczarek)
  *Add a catalog handler for the open source Unity Catalog's `UCSingleCatalog` Spark catalog so output dataset facets are produced when using OSS Unity Catalog, which cannot reuse the existing `DeltaHandler` implementation.*
* **Spec: Extend jobTypeJobFacet to capture event emission lifecycle** [`#4592`](https://github.com/OpenLineage/OpenLineage/pull/4592) [@jakub-moravec](https://github.com/jakub-moravec)
  *Extend the Job Type facet so producers, particularly streaming producers that emit a single event covering a time period rather than START/RUNNING/COMPLETE events, can document the lifecycle of the OpenLineage events consumers should expect.*

### Fixed

* **Spark: Fix missing output lineage for insertInto with append mode** [`#4676`](https://github.com/OpenLineage/OpenLineage/pull/4676) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Fix a bug where `df.write.mode("append").insertInto(table)` did not emit an output dataset, by extracting the target table directly from the `AppendData` logical plan, aligning append-mode handling with overwrite-mode.*
* **Spark: Fix Unity Catalog symlink metadata on Databricks** [`#4660`](https://github.com/OpenLineage/OpenLineage/pull/4660) [@mishrasangeeta87](https://github.com/mishrasangeeta87)
  *Build Databricks Unity Catalog table symlinks using the fully qualified table name and a `unity-catalog` namespace instead of one derived from the underlying storage path, giving lineage consumers stable, catalog-qualified identifiers.*
* **Client/Java: Change shaded paths to avoid conflicts when using composite transport** [`#4652`](https://github.com/OpenLineage/OpenLineage/pull/4652) [@tnazarew](https://github.com/tnazarew)
  *Relocate shaded classes per-transport (e.g. `io.openlineage.client.transports.gcs.shaded.x`) instead of to a single shared shaded package, fixing Google library version conflicts when combining `gcs` and `gcplineage` transports in a composite transport.*
* **Client/Java: Normalize abfs/wasb to abfss/wasbs in ObjectStorageDatasetExtractor** [`#4661`](https://github.com/OpenLineage/OpenLineage/pull/4661) [@arturowczarek](https://github.com/arturowczarek)
  *Treat `abfs://` and `wasb://` URIs the same as their TLS variants (`abfss`/`wasbs`) when deriving the object-storage namespace, since they point at the same underlying files and only differ in transport.*
* **Client/Java: Stop swallowing actual cause when using CompositeTransport** [`#4666`](https://github.com/OpenLineage/OpenLineage/pull/4666) [@mobuchowski](https://github.com/mobuchowski)
  *Preserve the underlying exception instead of only its message when a `CompositeTransport` emit fails, so the real cause is visible instead of being lost.*
* **Common: Handle trailing command options** [`#4624`](https://github.com/OpenLineage/OpenLineage/pull/4624) [@hcthakur2004](https://github.com/hcthakur2004)
  *Avoid indexing past the end of command-line arguments when a trailing option has no value.*
* **Common: Preserve nullable chain input** [`#4627`](https://github.com/OpenLineage/OpenLineage/pull/4627) [@hcthakur2004](https://github.com/hcthakur2004)
  *Avoid mutating the caller-provided chain in `get_from_nullable_chain`, keeping it reusable after lookup.*
* **GreatExpectations: Preserve datasource URL ports** [`#4679`](https://github.com/OpenLineage/OpenLineage/pull/4679) [@hcthakur2004](https://github.com/hcthakur2004)
  *Preserve the port on a datasource URL when Great Expectations strips credentials from it.*
* **Python: Isolate Datadog config defaults** [`#4586`](https://github.com/OpenLineage/OpenLineage/pull/4586) [@hcthakur2004](https://github.com/hcthakur2004)
  *Replace shared, mutable Datadog config dictionary defaults with per-instance factories so retry and async transport rule defaults aren't accidentally shared across instances.*
* **Python: Support file URI transport paths** [`#4656`](https://github.com/OpenLineage/OpenLineage/pull/4656) [@hcthakur2004](https://github.com/hcthakur2004)
  *Normalize local `file://` URIs before opening file transport paths so events can be appended through a `file://` log path.*
* **Spark: Fix Iceberg handler detection to probe SparkCatalog instead of Catalog** [`#4665`](https://github.com/OpenLineage/OpenLineage/pull/4665) [@arturowczarek](https://github.com/arturowczarek)
  *Detect Iceberg by the presence of the `iceberg-spark` `SparkCatalog` class rather than `iceberg-core`'s `Catalog`, so the Iceberg handler no longer activates in environments where `iceberg-core` is on the classpath without `iceberg-spark`.*

## [1.50.0](https://github.com/OpenLineage/OpenLineage/compare/1.49.0...1.50.0)

### Added

* **Client/Java: Add timeout-aware run event emission support** [`#4613`](https://github.com/OpenLineage/OpenLineage/pull/4613) [@jsingh-yelp](https://github.com/jsingh-yelp)
  *Add a timeout-aware `emit` overload to the Java client and `Transport` API, allowing callers to provide a bounded wait when emitting `RunEvent`s; Kafka transport uses the timeout to wait for producer acknowledgement before returning.*
* **Flink: Add support for OpenLineage events in detached Flink Session Mode** [`#4596`](https://github.com/OpenLineage/OpenLineage/pull/4596) [@jsingh-yelp](https://github.com/jsingh-yelp)
  *Enable full OpenLineage lifecycle events (RUNNING, COMPLETE, FAIL) for Flink jobs submitted in detached Session Mode by introducing `OpenLineageDetachedJobStatusChangedListener` that initialises the Flink job ID from the REST API, bypassing the missing `JobCreatedEvent` on the JobManager side.*

### Fixed

* **Flink: Emit ABORT event for canceled jobs instead of FAIL** [`#4615`](https://github.com/OpenLineage/OpenLineage/pull/4615) [@wangxiaojing](https://github.com/wangxiaojing)
  *Map `JobStatus.CANCELED` to `EventType.ABORT` in Flink 2 job status handling; previously all non-FINISHED terminal statuses were mapped to FAIL, causing user-canceled jobs to appear as failures in downstream OpenLineage consumers.*
* **Python: Fix env var facet overwriting event-supplied values** [`#4635`](https://github.com/OpenLineage/OpenLineage/pull/4635) [@kacpermuda](https://github.com/kacpermuda)
  *Merge client-configured environment variables into any `environmentVariables` facet already set by the producer instead of replacing it; event-supplied values take precedence and a warning is logged on conflict.*
* **Spark: Fix missing Iceberg scan report facet using scanReportSupplier** [`#4633`](https://github.com/OpenLineage/OpenLineage/pull/4633) [@fm100](https://github.com/fm100)
  *Fix missing `IcebergScanReport` input dataset facet in CTAS/RTAS queries by reading the report directly from `scanReportSupplier` when available, rather than relying on `OpenLineageMetricsReporter` which is registered after the scan has already occurred.*

## [1.49.0](https://github.com/OpenLineage/OpenLineage/compare/1.48.0...1.49.0)

### Added

* **Java: Add CassandraJdbcExtractor** [`#4610`](https://github.com/OpenLineage/OpenLineage/pull/4610) [@matveeysv](https://github.com/matveeysv)
  *Add `CassandraJdbcExtractor` to parse Cassandra JDBC URLs according to the driver specification, enabling lineage tracking for Cassandra databases via JDBC.*

### Fixed

* **dbt: Add missing column lineage for structured log processor** [`#4599`](https://github.com/OpenLineage/OpenLineage/pull/4599) [@fm100](https://github.com/fm100)
  *Fix missing column lineage facet in `DbtStructuredLogsProcessor` when using `--consume-structured-logs` option by attaching the column lineage facet to the output dataset on node finished events.*
* **dbt: Use fully qualified job ID for externalQuery run facet for BigQuery** [`#4591`](https://github.com/OpenLineage/OpenLineage/pull/4591) [@fm100](https://github.com/fm100)
  *Use a fully qualified job ID (with project ID and location) for the `externalQueryId` in the `externalQuery` run facet when using the dbt-bigquery adapter; also adds `externalQuery` run facet support when using `--consume-structured-logs`.*
* **Spark: Fix GCP Dataproc jobId when job has multiple attempts** [`#4598`](https://github.com/OpenLineage/OpenLineage/pull/4598) [@codelixir](https://github.com/codelixir)
  *Exclude the `dataproc_job_attempt_timestamp` tag prefix when reading the job ID from Yarn tags in the GCP Dataproc facet, preventing the attempt timestamp from being reported as the job ID on retried jobs.*
* **Spark: Fix Lakehouse detection mechanism** [`#4611`](https://github.com/OpenLineage/OpenLineage/pull/4611) [@tnazarew](https://github.com/tnazarew)
  *Fix incorrect Spark configuration properties used in the Lakehouse Hive Catalog detection logic and extend catalog detection to `V2SessionCatalogHandler` used by DatasetBuilders.*
* **Spark: Fix Snowflake column lineage for quoted identifiers** [`#4602`](https://github.com/OpenLineage/OpenLineage/pull/4602) [@mrpalash-amz](https://github.com/mrpalash-amz)
  *Fix missing column lineage when the Snowflake Spark connector uses quoted identifiers (e.g. in AWS Glue ETL with `dbtable` path) by applying `stripQuotes()` normalization on both sides of identifier comparisons in `ColumnLevelLineageBuilder` and `SqlCollector`.*

## [1.48.0](https://github.com/OpenLineage/OpenLineage/compare/1.47.1...1.48.0)

### Added

* **Spark: Add iceberg s3 tables catalog support** [`#4558`](https://github.com/OpenLineage/OpenLineage/pull/4558) [@mobuchowski](https://github.com/mobuchowski)
  *Fix incorrect Glue table symlink attachment when using S3 Tables as the Iceberg catalog by adding dedicated S3 Tables catalog support and preventing Glue fallback when the S3 Tables catalog is active.*
* **Spark: Add Lakehouse Hive Catalog handling** [`#4574`](https://github.com/OpenLineage/OpenLineage/pull/4574) [@tnazarew](https://github.com/tnazarew)
  *Add support for the Lakehouse (formerly BigLake) Hive Catalog used by Spark jobs running on Managed Spark (formerly Dataproc).*
* **Spark: Add Snowflake Iceberg REST catalog (Horizon) support** [`#4546`](https://github.com/OpenLineage/OpenLineage/pull/4546) [@adnanhemani](https://github.com/adnanhemani)
  *Add support for the Snowflake Horizon Iceberg REST catalog, enabling the Spark integration to emit correct dataset identifiers with Snowflake namespaces for Iceberg tables managed through Snowflake's REST catalog.*

### Changed

* **Client/Java: Upgrade Kinesis Producer Library to 1.0.7 and AWS SDK to 2.44.3** [`#4536`](https://github.com/OpenLineage/OpenLineage/pull/4536) [@W-Ely](https://github.com/W-Ely)
  *Upgrade the Amazon Kinesis Producer Library (KPL) from 0.15.12 to 1.0.7 and update AWS SDK dependencies to 2.44.3 to maintain compatibility and pick up upstream fixes.*
* **Python: Log if JSON parsing fails for env var** [`#4552`](https://github.com/OpenLineage/OpenLineage/pull/4552) [@kacpermuda](https://github.com/kacpermuda)
  *Add a warning log message when JSON parsing of OpenLineage configuration from environment variables fails, making configuration errors easier to diagnose.*
* **Spark: Make iceberg catalog identifiers optional** [`#4557`](https://github.com/OpenLineage/OpenLineage/pull/4557) [@mobuchowski](https://github.com/mobuchowski)
  *Change `BaseCatalogTypeHandler.getIdentifier()` to return `Optional<DatasetIdentifier>` instead of a nullable value, making the contract for Iceberg catalog type handlers more explicit and null-safe.*
* **Spark: Refactor of Dataset builder** [`#4587`](https://github.com/OpenLineage/OpenLineage/pull/4587) [@tnazarew](https://github.com/tnazarew)
  *Refactor Spark integration's dataset-building logic from overloaded methods to a more flexible builder pattern, improving extensibility and maintainability.*

### Fixed

* **Python: Detect GitHub pull request head refs** [`#4561`](https://github.com/OpenLineage/OpenLineage/pull/4561) [@hcthakur2004](https://github.com/hcthakur2004)
  *Fix pull request number detection in the Python client to recognize `refs/pull/<number>/head` format (used in GitHub Actions `pull_request` events) in addition to the existing `refs/pull/<number>/merge` form.*
* **Spark: Fix SnowflakeCatalogTypeHandler.getIdentifier() return type** [`#4571`](https://github.com/OpenLineage/OpenLineage/pull/4571) [@mobuchowski](https://github.com/mobuchowski)
  *Fix `SnowflakeCatalogTypeHandler.getIdentifier()` to return `Optional<DatasetIdentifier>` as required by `BaseCatalogTypeHandler`, correcting a type mismatch introduced when the Snowflake Iceberg REST catalog handler was first added.*
* **Spark: Map sqlserver to MsSqlDialect** [`#4556`](https://github.com/OpenLineage/OpenLineage/pull/4556) [@dbathie-wtg](https://github.com/dbathie-wtg)
  *Map Spark JDBC `sqlserver` URLs to `MsSqlDialect` so SQL Server queries using bracketed identifiers (`[schema].[table]`) are parsed correctly during lineage extraction.*

## [1.47.1](https://github.com/OpenLineage/OpenLineage/compare/1.47.0...1.47.1)

### Changed

* **Client/Go: Rewrite code generator** [`#4501`](https://github.com/OpenLineage/OpenLineage/pull/4501) [@tnazarew](https://github.com/tnazarew)
  *Replace the `quicktype`-based text-manipulation generator with a structured pipeline that parses spec files via `go-jsonschema`, resolves references, and renders facet classes — enabling extension of generated classes (e.g. byool resources). Also renames `Run` → `RunWrapper` and `RunInfo` → `Run` for consistency with `Job` and `Dataset`.*

### Fixed

* **dbt: Use correct name for fabric adapter** [`#4542`](https://github.com/OpenLineage/OpenLineage/pull/4542) [@mobuchowski](https://github.com/mobuchowski)
  *Fix `extract_adapter_type` lookup for the Microsoft Fabric adapter by aligning the `Adapter` enum name with the dbt adapter type (`fabric`), while keeping the `fabric-warehouse` OpenLineage namespace unchanged.*

## [1.47.0](https://github.com/OpenLineage/OpenLineage/compare/1.46.0...1.47.0)

### Added

* **dbt: Add Microsoft Fabric adapter support** [`#4485`](https://github.com/OpenLineage/OpenLineage/pull/4485) [@harels](https://github.com/harels)
  *Register `dbt-fabric` in the supported `Adapter` enum and add `fabric://` namespace extraction, preventing `NotImplementedError` on Fabric profiles and enabling lineage tracking for Microsoft Fabric datasets.*
* **Flink: Add ClickHouse JDBC support** [`#4495`](https://github.com/OpenLineage/OpenLineage/pull/4495) [@och5351](https://github.com/och5351)
  *Add `ClickHouseJdbcExtractor` to enable lineage tracking for ClickHouse JDBC connections, supporting both `jdbc:clickhouse://` and `jdbc:ch://` URL schemes with optional protocol prefix removal.*
* **Flink: Extract generic schema and config facet visitors** [`#4506`](https://github.com/OpenLineage/OpenLineage/pull/4506) [@jsingh-yelp](https://github.com/jsingh-yelp)
  *Add `ConfigFacetVisitor` and `SchemaFacetVisitor` for non-Table API Flink 2 datasets, enabling schema and configuration metadata extraction for DataStream API connectors beyond the Table API.*
* **Spec/Python: Extend DataQualityAssertionsDatasetFacet with new information** [`#4457`](https://github.com/OpenLineage/OpenLineage/pull/4457) [@kacpermuda](https://github.com/kacpermuda)
  *Extend `DataQualityAssertionsDatasetFacet` with additional fields (actual value, expected value, severity) aligned with `TestRunFacet`, bumping the facet spec to 1-1-0.*

### Changed

* **dbt: Expose failure counts and thresholds on dbt test facets** [`#4500`](https://github.com/OpenLineage/OpenLineage/pull/4500) [@mobuchowski](https://github.com/mobuchowski)
  *Populate `actual` and `expected` fields on `DataQualityAssertionsDatasetFacet` and `TestRunFacet` with the dbt test failure count and error threshold, enabling consumers to distinguish passing tests from failures and understand configured tolerances.*

### Fixed

* **Client/Java: Fix MySqlJdbcExtractor incorrectly includes URL database in qualified table names** [`#4497`](https://github.com/OpenLineage/OpenLineage/pull/4497) [@och5351](https://github.com/och5351)
  *Fix MySQL JDBC extractor to not prepend the URL database to already-qualified table names, preventing invalid 3-level identifiers like `mydb.schema.table1` (MySQL treats DATABASE and SCHEMA as synonyms).*
* **dbt: Allow retry command** [`#4520`](https://github.com/OpenLineage/OpenLineage/pull/4520) [@mobuchowski](https://github.com/mobuchowski)
  *Fix dbt-ol to recognize `retry` as a valid dbt command so lineage is captured when re-running failed nodes.*
* **dbt: Emit FAIL on aggregate test event when assertions failed** [`#4523`](https://github.com/OpenLineage/OpenLineage/pull/4523) [@mobuchowski](https://github.com/mobuchowski)
  *Fix aggregate test events in the legacy `consume_local_artifacts` path that emitted COMPLETE (success) even when the embedded `DataQualityAssertions` facet showed error-severity assertion failures.*
* **dbt: Fix race condition in dbt parsing** [`#4472`](https://github.com/OpenLineage/OpenLineage/pull/4472) [@mobuchowski](https://github.com/mobuchowski)
  *Fix stale `manifest.json` from a prior invocation being loaded before dbt finishes its parse phase by subscribing to the `ArtifactWritten` structured log event (dbt ≥ 1.9) and lazy-loading for older versions.*
* **dbt: Guard against None node_unique_id in get_job_type()** [`#4489`](https://github.com/OpenLineage/OpenLineage/pull/4489) [@hcthakur2004](https://github.com/hcthakur2004)
  *Fix `AttributeError: 'NoneType' object has no attribute 'startswith'` crash when `node_info.unique_id` is absent from the event by adding an early `None` guard.*
* **dbt: Handle dbt owner list** [`#4515`](https://github.com/OpenLineage/OpenLineage/pull/4515) [@mobuchowski](https://github.com/mobuchowski)
  *Fix crash when the dbt `owner` metadata field is a list rather than a string, handling both single-owner and multi-owner configurations gracefully.*
* **dbt: Handle missing "description" key in DbtArtifactProcessor for dbt-fusion support** [`#4499`](https://github.com/OpenLineage/OpenLineage/pull/4499) [@ichirotakami](https://github.com/ichirotakami)
  *Fix `KeyError` in `extract_dataset_data()` for dbt-fusion manifests where source nodes omit the `description` key by using `.get()` with an empty string default.*
* **dbt: Propagate root parent through dbt-run wrapper to child events** [`#4522`](https://github.com/OpenLineage/OpenLineage/pull/4522) [@mobuchowski](https://github.com/mobuchowski)
  *Fix `root=None` in the parent facet for per-node events emitted via the legacy `consume_local_artifacts` path by propagating `root_parent_*` fields to `dbt_run_metadata`.*
* **dbt: Specify utf-8 encoding when opening files** [`#4503`](https://github.com/OpenLineage/OpenLineage/pull/4503) [@hcthakur2004](https://github.com/hcthakur2004)
  *Fix file reading in the dbt provider to explicitly specify UTF-8 encoding, preventing `UnicodeDecodeError` on systems where the default locale encoding is not UTF-8.*
* **Hive: Fix NPE in Parsing.buildQueryTree for 3+ way set operations** [`#4498`](https://github.com/OpenLineage/OpenLineage/pull/4498) [@1fanwang](https://github.com/1fanwang)
  *Fix `NullPointerException` when processing Hive queries with 3+ way `UNION ALL`, `INTERSECT`, or `EXCEPT` set operations by recursively descending through intermediate `QBExpr` nodes instead of assuming leaf-only structure.*
* **Spark: Add support for SparkChangelogTable in IcebergHandler** [`#4439`](https://github.com/OpenLineage/OpenLineage/pull/4439) [@NETIZEN-11](https://github.com/NETIZEN-11)
  *Fix `ClassCastException` when Iceberg returns `SparkChangelogTable` instead of `SparkTable` by replacing the unsafe direct cast with `instanceof` checks and graceful fallback handling.*
* **Spark: Bump httpclient5 to 5.6.1 for CVE-2026-40542** [`#4521`](https://github.com/OpenLineage/OpenLineage/pull/4521) [@Poojitha-R-Rao](https://github.com/Poojitha-R-Rao)
  *Upgrade `httpclient5` dependency to 5.6.1 to address security vulnerability CVE-2026-40542.*
* **Spark: Fix PathUtils.reconstructDefaultLocation malformed URI for S3 paths** [`#4505`](https://github.com/OpenLineage/OpenLineage/pull/4505) [@creazyfrog](https://github.com/creazyfrog)
  *Fix incorrect use of Hadoop's 3-argument `Path` constructor that produced malformed S3 URIs like `s3://bucket/prefix://database.db./table_name`, which caused `IllegalArgumentException` and silently dropped all lineage events.*
* **Spark: Update AWS SDK to resolve CVE-2026-33871** [`#4427`](https://github.com/OpenLineage/OpenLineage/pull/4427) [@Poojitha-R-Rao](https://github.com/Poojitha-R-Rao)
  *Upgrade AWS SDK version to address security vulnerability CVE-2026-33871 (netty-codec).*

## [1.46.0](https://github.com/OpenLineage/OpenLineage/compare/1.45.0...1.46.0)

### Added

* **Client/Go: Add Go client** [`#4358`](https://github.com/OpenLineage/OpenLineage/pull/4358) [@tnazarew](https://github.com/tnazarew)
  *Add a new OpenLineage Go client with code generation from the spec, HTTP and GCP Lineage transport implementations, and CI integration.*
* **dbt: Add sourceCodeLocation facet with repo URL override and git autodetect** [`#4398`](https://github.com/OpenLineage/OpenLineage/pull/4398) [@himakolavennu](https://github.com/himakolavennu)
  *Add `sourceCodeLocation` job facet emission for dbt events, with repo URL configurable via `--openlineage-repo-url` or `OPENLINEAGE_REPO_URL`, falling back to `git remote get-url origin` autodetection. URLs are normalized to `host/org/repo` format.*
* **dbt: Emit TestRunFacet in dbt integration** [`#4449`](https://github.com/OpenLineage/OpenLineage/pull/4449) [@mobuchowski](https://github.com/mobuchowski)
  *Emit `TestRunFacet` from both the regular dbt processor path and the structured logs path for test result nodes, including outcome (pass/fail/warn/error), severity, and expected/actual values.*
* **Spec: Add pullRequestNumber field to SourceCodeLocationJobFacet** [`#4436`](https://github.com/OpenLineage/OpenLineage/pull/4436) [@himakolavennu](https://github.com/himakolavennu)
  *Add optional `pullRequestNumber` field to `SourceCodeLocationJobFacet` (spec bumped to 1-1-0) with auto-detection from CI environment variables (`GITHUB_REF` for GitHub Actions, `CI_MERGE_REQUEST_IID` for GitLab CI).*
* **Spec: Add TestRunFacet spec and Python client support** [`#4448`](https://github.com/OpenLineage/OpenLineage/pull/4448) [@mobuchowski](https://github.com/mobuchowski)
  *Add `TestRunFacet` JSON Schema for recording test outcomes (pass/fail/warn/error), severity, expected vs actual values, and test message, along with generated Python client code and facet registration.*

### Changed

* **Client/Python: Make sourceCodeLocation opt-in and reduce subprocess overhead** [`#4403`](https://github.com/OpenLineage/OpenLineage/pull/4403) [@himakolavennu](https://github.com/himakolavennu)
  *Make git autodetect for `sourceCodeLocation` opt-in by default (`disabled=True`) to avoid surprising subprocess calls during event emission, and reduce subprocess count from 4 to 2 by consolidating git calls.*
* **Python: Drop Python 3.9 support, minimum version is now 3.10** [`#4391`](https://github.com/OpenLineage/OpenLineage/pull/4391) [@mobuchowski](https://github.com/mobuchowski)
  *Remove support for Python 3.9, which reached end-of-life in November 2024. The minimum supported Python version is now 3.10.*

### Fixed

* **Client/Java: Fix three bugs in transports-kinesis SPI registration and NPE** [`#4451`](https://github.com/OpenLineage/OpenLineage/pull/4451) [@bahram-cdt](https://github.com/bahram-cdt)
  *Fix broken SPI directory path (`META-INF.services/` → `META-INF/services/`), wrong class name in SPI file (missing `.kinesis` sub-package), and NullPointerException when `properties` config is omitted in the Kinesis transport.*
* **dbt: Provide data quality assertions for singular tests** [`#4400`](https://github.com/OpenLineage/OpenLineage/pull/4400) [@mobuchowski](https://github.com/mobuchowski)
  *Fix the structured logs processor to correctly resolve parent datasets for dbt singular tests using `parent_map`, so test result assertions are now attached to the correct datasets as `DataQualityAssertionsDatasetFacet`.*
* **Spark: Fix handling of InMemoryRelation with repeating unqualified column names** [`#4390`](https://github.com/OpenLineage/OpenLineage/pull/4390) [@orthoxerox](https://github.com/orthoxerox)
  *Fix column-level lineage for InMemoryRelation when it contains non-unique unqualified column names by using `qualifiedName` instead of `name` for correct column mapping.*
* **Spark: Fix Iceberg Glue catalog symlink** [`#4384`](https://github.com/OpenLineage/OpenLineage/pull/4384) [@usamakunwar](https://github.com/usamakunwar)
  *Fix dataset symlinks when using Glue catalog for Iceberg by detecting Glue-based catalogs via Spark configuration and generating correct ARNs even when not using the Hive metastore.*
* **Spark: Prevent alias names from appearing as phantom input fields in JDBC column lineage** [`#4366`](https://github.com/OpenLineage/OpenLineage/pull/4366) [@mobuchowski](https://github.com/mobuchowski)
  *Fix JDBC column lineage to skip `extractInternalInputs` when SQL-based column lineage is already available, preventing alias names from being incorrectly included as input fields alongside the original column names.*

## [1.45.0](https://github.com/OpenLineage/OpenLineage/compare/1.44.1...1.45.0)

### Added

* **Flink: Add DatasetConfigFacet support for Flink native listener** [`#4368`](https://github.com/OpenLineage/OpenLineage/pull/4368) [@jsingh-yelp](https://github.com/jsingh-yelp)
  *Add support for emitting DatasetConfigFacet in the Flink native listener, enabling configuration tracking for datasets processed by Flink jobs.*
* **Spec: Add HierarchyDatasetFacet** [`#3747`](https://github.com/OpenLineage/OpenLineage/pull/3747) [@dolfinus](https://github.com/dolfinus)
  *Introduce the HierarchyDatasetFacet to provide structured representation of dataset hierarchy levels (database, schema, table, etc.) without relying on dataset name parsing, enabling consistent handling across different database systems with varying hierarchy depths.*

### Changed

* **Spark: Replace semanticHash with identity-based VisitedNodes tracking** [`#4383`](https://github.com/OpenLineage/OpenLineage/pull/4383) [@mobuchowski](https://github.com/mobuchowski)
  *Improve performance by switching from expensive semanticHash() calls to identity-based tracking using IdentityHashMap, eliminating hot path in large jobs during plan traversal.*
* **Spark: Use HashSet instead of LinkedList for BFS visited set** [`#4376`](https://github.com/OpenLineage/OpenLineage/pull/4376) [@mobuchowski](https://github.com/mobuchowski)
  *Optimize findDependentInputs by replacing LinkedList with HashSet for visited node tracking, improving lookup performance from O(n) to O(1).*

### Fixed

* **dbt: Fix singular tests handling in structured logs** [`#4372`](https://github.com/OpenLineage/OpenLineage/pull/4372) [@mobuchowski](https://github.com/mobuchowski)
  *Fix handling of dbt singular tests when processing structured logs to ensure proper test result tracking and lineage extraction.*
* **Spark: Fix BigLake catalog detection condition** [`#4357`](https://github.com/OpenLineage/OpenLineage/pull/4357) [@tnazarew](https://github.com/tnazarew)
  *Fix the condition for adding project_id to catalog properties, ensuring proper BigLake catalog detection and handling.*

## [1.44.1](https://github.com/OpenLineage/OpenLineage/compare/1.44.0...1.44.1)

### Fixed

* **dbt: Attach ExtractionErrorRunFacet on metadata extraction failures** [`#4349`](https://github.com/OpenLineage/OpenLineage/pull/4349) [@harels](https://github.com/harels)
  *Attach `ExtractionErrorRunFacet` to run events when `@handle_keyerror`-decorated extraction methods fail, making previously invisible extraction errors visible to downstream consumers instead of silently emitting incomplete events.*
* **dbt: Fix KeyError handling in `_get_model_node`** [`#4348`](https://github.com/OpenLineage/OpenLineage/pull/4348) [@harels](https://github.com/harels)
  *Fix exception type mismatch in `_get_model_node()` by raising `KeyError` instead of `RuntimeError`, allowing the `@handle_keyerror` decorator to catch it and return `None` gracefully when a node_id is not found in the manifest.*
* **dbt: Use `.get()` for optional project version retrieval** [`#4345`](https://github.com/OpenLineage/OpenLineage/pull/4345) [@zagoodman](https://github.com/zagoodman)
  *Fix crash when `version` key is absent from `dbt_project.yml`, which became optional in dbt 1.5, by using `.get()` instead of direct key access.*

## [1.44.0](https://github.com/OpenLineage/OpenLineage/compare/1.43.0...1.44.0)

### Added

* **Client: Add JWT authentication support** [`#4313`](https://github.com/OpenLineage/OpenLineage/pull/4313) [@jakub-moravec](https://github.com/jakub-moravec)
  *Add JWT authenticator for Java and Python clients, enabling token-based authentication without requiring a custom authenticator implementation.*
* **Spark: Extract input symlinks from DataSourceRDD** [`#4283`](https://github.com/OpenLineage/OpenLineage/pull/4283) [@kchledowski](https://github.com/kchledowski)
  *Enable extraction of input dataset symlinks from DataSourceRDD, providing richer lineage information for RDD-based Iceberg operations.*

### Changed

* **Spark: Disable column-level lineage for LogicalRDD plans** [`#4329`](https://github.com/OpenLineage/OpenLineage/pull/4329) [@kchledowski](https://github.com/kchledowski)
  *Disable column-level lineage extraction for LogicalRDD plans to prevent incorrect lineage caused by lost schema and transformation context.*
* **Spark: Disable input schema extraction for LogicalRDD and add schema extraction for Iceberg DataSourceRDD** [`#4331`](https://github.com/OpenLineage/OpenLineage/pull/4331) [@kchledowski](https://github.com/kchledowski)
  *Disable unreliable input schema extraction from LogicalRDD and instead extract schemas from Iceberg table metadata when reading via DataSourceRDD.*

### Fixed

* **dbt: Align schema definition for dbt facets** [`#4285`](https://github.com/OpenLineage/OpenLineage/pull/4285) [@LegendPawel-Marut](https://github.com/LegendPawel-Marut)
  *Align schema definitions for dbt-run-run-facet and dbt-version-run-facet to fix validation inconsistencies.*
* **dbt: Better error handling for finding the directory of profiles.yml** [`#4320`](https://github.com/OpenLineage/OpenLineage/pull/4320) [@ah12068](https://github.com/ah12068)
  *Handle missing profiles_dir key in run_results.json gracefully, falling back to default profile directory resolution.*
* **dbt: Fix --target-path CLI flag being ignored** [`#4298`](https://github.com/OpenLineage/OpenLineage/pull/4298) [@gaurav-atlan](https://github.com/gaurav-atlan)
  *Fix the --target-path CLI argument not being parsed and passed to artifact processors, causing the default target path to always be used.*
* **Flink: Use Flink 2.x-only class for version detection** [`#4312`](https://github.com/OpenLineage/OpenLineage/pull/4312) [@mobuchowski](https://github.com/mobuchowski)
  *Fix false Flink 2.x detection when modern V2-based connectors are used with Flink 1.x by using JobStatusChangedListenerFactory for version detection.*
* **Java: Send Content-Encoding header for compressed requests** [`#4282`](https://github.com/OpenLineage/OpenLineage/pull/4282) [@Lukas-Riedel](https://github.com/Lukas-Riedel)
  *Send the Content-Encoding header when request body compression is enabled in the Java client, consistent with the Python client behavior.*
* **Spark: Early return in DatabricksEventFilter for non-Databricks platforms** [`#4315`](https://github.com/OpenLineage/OpenLineage/pull/4315) [@mobuchowski](https://github.com/mobuchowski)
  *Add fast environment detection check to skip Databricks-specific event filtering on non-Databricks platforms, reducing overhead.*
* **Spark: Handle null Glue ARN in IcebergHandler** [`#4311`](https://github.com/OpenLineage/OpenLineage/pull/4311) [@mobuchowski](https://github.com/mobuchowski)
  *Fix NullPointerException when processing Iceberg datasets with AWS Glue catalog by safely handling null Glue ARN values.*
* **Spark: Handle ResolvedIdentifier in DropTableVisitor** [`#4316`](https://github.com/OpenLineage/OpenLineage/pull/4316) [@mobuchowski](https://github.com/mobuchowski)
  *Fix ClassCastException on DROP TABLE commands in Databricks Runtime 14.2+ by handling ResolvedIdentifier alongside ResolvedTable.*
* **Python: Remove unneeded `build` runtime dependency** [`#4344`](https://github.com/OpenLineage/OpenLineage/pull/4344) [@mobuchowski](https://github.com/mobuchowski)
  *Remove the `build` package from runtime dependencies as it is only needed at build time and is already handled by the build system configuration.*
* **Spark: Resolve parent job name in ParentRunFacet for AWS Glue** [`#4340`](https://github.com/OpenLineage/OpenLineage/pull/4340) [@tstrilka](https://github.com/tstrilka)
  *Fix incorrect parent job name in ParentRunFacet for child events (SQL_JOB, RDD_JOB) on AWS Glue, where the raw spark.app.name was used instead of the resolved application name from platform-specific name resolvers.*
* **Spark: Skip Iceberg RDD integration tests on Java 8 with Spark 3.5** [@mobuchowski](https://github.com/mobuchowski)
  *Skip `testAppendWithRDDTransformations` and `testAppendWithRDDProcessing` on Java 8 + Spark 3.5 where the Iceberg vendor module is not compiled due to Iceberg 1.7 requiring Java 11+.*

## [1.43.0](https://github.com/OpenLineage/OpenLineage/compare/1.42.1...1.43.0)

### Added

* **dbt: Extract test severity from dbt tests** [`#4258`](https://github.com/OpenLineage/OpenLineage/pull/4258) [@mobuchowski](https://github.com/mobuchowski)
  *Add support for extracting and reporting severity information from dbt tests in OpenLineage events.*
* **Spec: Add severity field to DataQualityAssertionsDatasetFacet** [`#4257`](https://github.com/OpenLineage/OpenLineage/pull/4257) [@mobuchowski](https://github.com/mobuchowski)
  *Extend the DataQualityAssertionsDatasetFacet with a severity field to indicate the importance level of data quality assertions.*
* **Spark: Add support for DataSourceRDD with Iceberg** [`#4263`](https://github.com/OpenLineage/OpenLineage/pull/4263) [@kchledowski](https://github.com/kchledowski)
  *Enable lineage extraction from DataSourceRDD when reading Iceberg data sources, supporting mixed RDD and DataFrame operations common in AWS Glue environments.*

### Fixed

* **dbt: Fix send-events command argument parsing** [`#4262`](https://github.com/OpenLineage/OpenLineage/pull/4262) [@mobuchowski](https://github.com/mobuchowski)
  *Fix IndexError when running 'dbt-ol send-events' command without additional arguments by properly checking args length.*
* **Spark: Fix BigQuery column-level lineage namespace** [`#4264`](https://github.com/OpenLineage/OpenLineage/pull/4264) [@mobuchowski](https://github.com/mobuchowski)
  *Fix incorrect "namespace" value in BigQuery column-level lineage to match the format used by regular BigQuery dataset collection.*
* **Spark: Fix isDeltaPlan() to handle multiple Spark extensions** [`#4268`](https://github.com/OpenLineage/OpenLineage/pull/4268) [@mobuchowski](https://github.com/mobuchowski)
  *Fix Delta detection failing when multiple Spark extensions are configured (comma-separated), enabling proper event filtering in environments like Azure Fabric or when using Gluten.*
* **Spark: Fix META-INF/services files of relocated packages** [`#4243`](https://github.com/OpenLineage/OpenLineage/pull/4243) [@kchledowski](https://github.com/kchledowski)
  *Fix service provider interface conflicts caused by package relocation not updating META-INF/services configuration files.*

## [1.42.0](https://github.com/OpenLineage/OpenLineage/compare/1.41.0...1.42.0)

### Added

* **DataZone transport: Add cross-region support** [`#4218`](https://github.com/OpenLineage/OpenLineage/pull/4218) [@RohithKayathi](https://github.com/RohithKayathi)
  *Enable posting lineage events to DataZone domains in different regions from where data transformation jobs run.*
* **Spark: Add config for disabling RDD event emitting** [`#4118`](https://github.com/OpenLineage/OpenLineage/pull/4118) [@kchledowski](https://github.com/kchledowski)
  *Add new configuration option `spark.openlineage.filter.rddEventsDisabled` to selectively disable OpenLineage event emission for RDD operations while keeping SQL-based operations enabled.*
* **Spark: Add schema and CLL facets for Snowflake writes** [`#4124`](https://github.com/OpenLineage/OpenLineage/pull/4124) [@kchledowski](https://github.com/kchledowski)
  *Add schema and column-level lineage support for Snowflake datasets when using the Spark-Snowflake connector.*
* **Spark: Add spark.openlineage.applicationRunId override** [`#4215`](https://github.com/OpenLineage/OpenLineage/pull/4215) [@wslulciuc](https://github.com/wslulciuc)
  *Add support to override the application runID via the property `spark.openlineage.applicationRunId`.*
* **Spec: Add ExecutionParametersRunFacet** [`#4182`](https://github.com/OpenLineage/OpenLineage/pull/4182) [@jakub-moravec](https://github.com/jakub-moravec)
  *Add a new facet to capture input parameters supplied to a job at the time of execution, enabling reproducibility, debugging, and richer lineage context.*

### Changed

* **Java: Update GCP Lineage transport version and fix dependency shading** [`#3768`](https://github.com/OpenLineage/OpenLineage/pull/3768) [@tnazarew](https://github.com/tnazarew)
  *Update GCP Lineage transport to use new version of the producer library with fixed dependency shading.*
* **Python: Show what transport failed to create** [`#4220`](https://github.com/OpenLineage/OpenLineage/pull/4220) [@mobuchowski](https://github.com/mobuchowski)
  *Improve error messages to indicate which transport failed to create.*
* **Spark: Prevent classloader issue by gating log behind additional flag** [`#4207`](https://github.com/OpenLineage/OpenLineage/pull/4207) [@mobuchowski](https://github.com/mobuchowski)
  *Fix classloader conflicts with BigQuery connector by gating DEBUG toJSON() logging behind an additional flag and logging exceptions.*

### Fixed

* **Python: Fix .with_additional_properties() annotation** [`#4197`](https://github.com/OpenLineage/OpenLineage/pull/4197) [@dolfinus](https://github.com/dolfinus)
  *Fix type annotation for `.with_additional_properties()` method to correctly accept keyword arguments.*
* **Spark: Fix BigQuery symlinks with ".db" suffix** [`#4192`](https://github.com/OpenLineage/OpenLineage/pull/4192) [@kchledowski](https://github.com/kchledowski)
  *Fix BigQuery symlink namespace incorrectly having ".db" suffix in RUNNING and COMPLETE events by avoiding mutation of the Identifier object.*
* **Spark: Fix Glue Data Catalog detection in YARN cluster mode** [`#4229`](https://github.com/OpenLineage/OpenLineage/pull/4229) [@lawofcycles](https://github.com/lawofcycles)
  *Add fallback mechanism to retrieve AWS region from EC2 Instance Metadata Service when environment variables are unavailable in YARN cluster mode.*
* **Spark: Fix missing inputs and CLL for AWS DynamicFrame** [`#4222`](https://github.com/OpenLineage/OpenLineage/pull/4222) [@kchledowski](https://github.com/kchledowski)
  *Fix missing inputs and column-level lineage when writing from AWS DynamicFrame by treating NewHadoopRDD as file-like.*
* **Spark: Remove path pattern in ColumnLineageFacet as well** [`#4228`](https://github.com/OpenLineage/OpenLineage/pull/4228) [@RohithKayathi](https://github.com/RohithKayathi)
  *Apply `spark.openlineage.dataset.removePath.pattern` to input field names in ColumnLineageFacet, and fix hashCode/equals methods to include additionalProperties.*

### Removed

* **Airflow: Remove Airflow integration from OpenLineage repository** [`#4212`](https://github.com/OpenLineage/OpenLineage/pull/4212) [@kacpermuda](https://github.com/kacpermuda)
  *The deprecated Airflow integration has been removed from the OpenLineage repository.*

## [1.41.0](https://github.com/OpenLineage/OpenLineage/compare/1.40.1...1.41.0)

### Added

* **Spec: Add arbitrary extra info to JobDependency in JobDependenciesRunFacet** [`#4189`](https://github.com/OpenLineage/OpenLineage/pull/4189) [@kacpermuda](https://github.com/kacpermuda)
  *Add support for arbitrary extra information in JobDependency within JobDependenciesRunFacet.*
* **Python: Add debug mode to file transport** [`#4185`](https://github.com/OpenLineage/OpenLineage/pull/4185) [@kacpermuda](https://github.com/kacpermuda)
  *Add debug mode support to file transport for better troubleshooting.*
* **dbt: Add dbt model meta.owner to OpenLineage events** [`#4160`](https://github.com/OpenLineage/OpenLineage/pull/4160) [@harels](https://github.com/harels)
  *Add support for capturing dbt model owner information from meta.owner in OpenLineage events.*
* **dbt: Add DbtNodeJobFacet** [`#4151`](https://github.com/OpenLineage/OpenLineage/pull/4151) [@mobuchowski](https://github.com/mobuchowski)
  *Add DbtNodeJobFacet to provide additional dbt node information in job facets.*
* **Spark: Add default name to hive catalog facet** [`#4161`](https://github.com/OpenLineage/OpenLineage/pull/4161) [@tnazarew](https://github.com/tnazarew)
  *Add default name support to Hive catalog facet in Spark integration.*
* **Spark: Fetch input statistics for single input RDD** [`#4134`](https://github.com/OpenLineage/OpenLineage/pull/4134) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Add support for fetching input statistics for single input RDD jobs.*

### Changed

* **SQL: Migrate from sqlparser fork to upstream 0.59** [`#4153`](https://github.com/OpenLineage/OpenLineage/pull/4153) [@kchledowski](https://github.com/kchledowski)
  *Migrate SQL parser from fork to upstream version 0.59 for better maintenance and compatibility.*
* **Spark: Less aggressive normalization in UUID case** [`#4178`](https://github.com/OpenLineage/OpenLineage/pull/4178) [@mobuchowski](https://github.com/mobuchowski)
  *Reduce aggressiveness of UUID normalization in Spark integration.*

### Fixed

* **Python: Small log change** [`#4186`](https://github.com/OpenLineage/OpenLineage/pull/4186) [@kacpermuda](https://github.com/kacpermuda)
  *Improve logging output in Python client.*
* **Spark: Ensure relation size in bytes is sane** [`#4165`](https://github.com/OpenLineage/OpenLineage/pull/4165) [@dolfinus](https://github.com/dolfinus)
  *Fix relation size calculation to ensure values are within reasonable bounds.*
* **Spec: Add missing job facet schema** [`#4154`](https://github.com/OpenLineage/OpenLineage/pull/4154) [@mobuchowski](https://github.com/mobuchowski)
  *Add missing job facet schema to specification.*


## [1.40.1](https://github.com/OpenLineage/OpenLineage/compare/1.40.0...1.40.1)

### Fixed

* **Python: re-add missing __version__ variables in top of releaseable modules** [`#4135`](https://github.com/OpenLineage/OpenLineage/pull/4135) [@mobuchowski](https://github.com/mobuchowski)
  *Fixes breaking change in version 1.40.0.*

## [1.40.0](https://github.com/OpenLineage/OpenLineage/compare/1.39.0...1.40.0)

### Added

* **Spec: standardize batch API endpoint** [`#4109`](https://github.com/OpenLineage/OpenLineage/pull/4109) [@jakub-moravec](https://github.com/jakub-moravec)
  *Add a standardized batch API endpoint to OpenLineage specification for handling multiple events in a single request.*
* **Spec: Add ordinal position to SchemaDatasetFacet** [`#4116`](https://github.com/OpenLineage/OpenLineage/pull/4116) [@mobuchowski](https://github.com/mobuchowski)
  *Add ordinal_position field to track the position of fields in schema (1-indexed).*
* **Spec: Add JobDependenciesRunFacet** [`#4112`](https://github.com/OpenLineage/OpenLineage/pull/4112) [@kacpermuda](https://github.com/kacpermuda)
  *Introduce JobDependenciesRunFacet to track dependencies between jobs.*
* **Spec: Add support for temporary datasets** [`#4103`](https://github.com/OpenLineage/OpenLineage/pull/4103) [@jakub-moravec](https://github.com/jakub-moravec)
  *Add support for temporary datasets to enable job-to-job lineage tracking.*
* **Spark: Add fallback for BigQuery project ID configuration** [`#4075`](https://github.com/OpenLineage/OpenLineage/pull/4075) [@luke-hoffman1](https://github.com/luke-hoffman1)
  *Add fallback configuration for BigQuery project ID in Metastore integration.*
* **Spark: Add COALESCE transformation support** [`#4123`](https://github.com/OpenLineage/OpenLineage/pull/4123) [@kacpermuda](https://github.com/kacpermuda)
  *Include examples in Python generated classes for better documentation.*
* **Java: Add support for jTDS JDBC URL format** [`#4077`](https://github.com/OpenLineage/OpenLineage/pull/4077) [@dolfinus](https://github.com/dolfinus)
  *Add support for parsing jTDS JDBC URL format in Java client.*
* **Hive: Add ParentRunFacet** [`#4066`](https://github.com/OpenLineage/OpenLineage/pull/4066) [@tnazarew](https://github.com/tnazarew)
  *Add ParentRunFacet to Hive integration for tracking parent-child run relationships.*
* **Hive: Add LOAD and IMPORT handling** [`#4097`](https://github.com/OpenLineage/OpenLineage/pull/4097) [@tnazarew](https://github.com/tnazarew)
  *Add support for tracking LOAD and IMPORT operations in Hive.*
* **Hive: Add EXPORT handling** [`#4085`](https://github.com/OpenLineage/OpenLineage/pull/4085) [@tnazarew](https://github.com/tnazarew)
  *Add support for tracking EXPORT operations in Hive.*
* **Hive: Add START event emission** [`#4079`](https://github.com/OpenLineage/OpenLineage/pull/4079) [@tnazarew](https://github.com/tnazarew)
  *Add START event emission support to Hive integration.*

### Fixed

* **Spark: Fix dataset facet builders for inputs** [`#4121`](https://github.com/OpenLineage/OpenLineage/pull/4121) [@usamakunwar](https://github.com/usamakunwar)
  *Fix Spark dataset facet builders for input datasets.*
* **Spark: Fix job name trimming** [`#4114`](https://github.com/OpenLineage/OpenLineage/pull/4114) [@kchledowski](https://github.com/kchledowski)
  *Fix job name trimming logic in Spark integration.*
* **Spark: Fix putAll on immutable maps** [`#4113`](https://github.com/OpenLineage/OpenLineage/pull/4113) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Fix putAll operation failing on immutable maps.*
* **Spark: Fix RDD job handling** [`#4108`](https://github.com/OpenLineage/OpenLineage/pull/4108) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Fix multiple issues with RDD job handling in Spark.*
* **Spark: Fix JDBC dbtable parsing** [`#4102`](https://github.com/OpenLineage/OpenLineage/pull/4102) [@kchledowski](https://github.com/kchledowski)
  *Fix JDBC dbtable parsing to support any FROM clauses.*
* **Spark: Fix Databricks setup** [`#4083`](https://github.com/OpenLineage/OpenLineage/pull/4083) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Fix Spark connector configuration for Databricks environments.*
* **Spark: Catch NoClassDefFoundError** [`#4099`](https://github.com/OpenLineage/OpenLineage/pull/4099) [@mobuchowski](https://github.com/mobuchowski)
  *Catch NoClassDefFoundError when buggy implementations exist on classpath.*
* **Spark: Fix Snowflake identifier parsing** [`#4104`](https://github.com/OpenLineage/OpenLineage/pull/4104) [@mobuchowski](https://github.com/mobuchowski)
  *Fix Snowflake identifier parsing to handle quoted identifiers correctly.*
* **Spark: Fix Snowflake account name handling** [`#4105`](https://github.com/OpenLineage/OpenLineage/pull/4105) [@mobuchowski](https://github.com/mobuchowski)
  *Strip quotes from Snowflake account names for proper handling.*
* **Spec: Fix facet property names** [`#4092`](https://github.com/OpenLineage/OpenLineage/pull/4092) [@fm100](https://github.com/fm100)
  *Fix facet property names from snake_case to camelCase for consistency.*
* **Python: Fix facet generator after UV migration** [`#4111`](https://github.com/OpenLineage/OpenLineage/pull/4111) [@kacpermuda](https://github.com/kacpermuda)
  *Fix Python client facet generator after moving to UV build system.*
* **Python: Fix retry config merge** [`#4093`](https://github.com/OpenLineage/OpenLineage/pull/4093) [@antonlin1](https://github.com/antonlin1)
  *Fix retry configuration default merge with user-defined config in HTTP transports.*
* **Java: Fix CVE in commons-lang3** [`#4084`](https://github.com/OpenLineage/OpenLineage/pull/4084) [@mandalbalmukund](https://github.com/mandalbalmukund)
  *Upgrade commons-lang3 version to fix CVE security vulnerability.*
* **Hive: Generate same runId for START and STOP events** [`#4126`](https://github.com/OpenLineage/OpenLineage/pull/4126) [@dolfinus](https://github.com/dolfinus)
  *Ensure START and STOP events share the same runId in Hive integration.*

## [1.39.0](https://github.com/OpenLineage/OpenLineage/compare/1.38.0...1.39.0)

### Added

* **Spark: Normalize dataset names with configurable trimmers** [`#3996`](https://github.com/OpenLineage/OpenLineage/pull/3996) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Add configurable dataset name normalization with support for date patterns, key-value pairs, and S3 location detection to enable proper dataset subsetting.*
* **Spark: Add missing facets in inputs for Databricks Unity Catalog** [`#4057`](https://github.com/OpenLineage/OpenLineage/pull/4057) [@kchledowski](https://github.com/kchledowski)
  *Add missing input symlink facets for Databricks Unity Catalog tables.*

### Changed

* **Spark: Refactor tests for dependency collector** [`#4058`](https://github.com/OpenLineage/OpenLineage/pull/4058) [@kchledowski](https://github.com/kchledowski)
  *Refactor column-level lineage dependency collector tests for better organization and maintainability.*

### Fixed

* **Spec: Fix typo in iceberg commit report facet spec file** [`#4069`](https://github.com/OpenLineage/OpenLineage/pull/4069) [@fm100](https://github.com/fm100)
  *Fix typo in IcebergCommitReportOutputDatasetFacet property name.*
* **Spark: Fix dataset trimming for CLL inputs** [`#4061`](https://github.com/OpenLineage/OpenLineage/pull/4061) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Fix dataset name trimming for column-level lineage inputs.*
* **Python: Remove numpy import** [`#4062`](https://github.com/OpenLineage/OpenLineage/pull/4062) [@kacpermuda](https://github.com/kacpermuda)
  *Remove unnecessary numpy import from Python client.*

### Removed

* **Dagster: Remove Dagster integration** [`#3844`](https://github.com/OpenLineage/OpenLineage/pull/3844) [@kacpermuda](https://github.com/kacpermuda)
  *Remove Dagster integration from the repository.*

## [1.38.0](https://github.com/OpenLineage/OpenLineage/compare/1.37.0...1.38.0) - 2025-10-01

### Added

* **Spec: Add subset dataset facets to spec** [`#4008`](https://github.com/OpenLineage/OpenLineage/pull/4008) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Add subset dataset facets to OpenLineage specification for representing dataset relationships.*
* **Spec: Add DatasetQualityMetricsDatasetFacet** [`#3978`](https://github.com/OpenLineage/OpenLineage/pull/3978) [@heron--](https://github.com/heron--)
  *Allow attaching dataset quality information outside of InputDatasetFacet.*
* **Spark: Add support for microbatch source write** [`#4018`](https://github.com/OpenLineage/OpenLineage/pull/4018) [@tnazarew](https://github.com/tnazarew)
  *Add support for Spark structured streaming microbatch source write operations.*
* **Spark: Add catalog properties to catalog facet** [`#4016`](https://github.com/OpenLineage/OpenLineage/pull/4016) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *Add catalog properties support to Spark integration for better catalog metadata tracking.*
* **Spark: Add GCP project ID and location to BigQuery Metastore catalog properties** [`#4039`](https://github.com/OpenLineage/OpenLineage/pull/4039) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *Enhance BigQuery integration with GCP project ID and location in catalog properties.*
* **Spark: Add support for COALESCE transformation** [`#3972`](https://github.com/OpenLineage/OpenLineage/pull/3972) [@kchledowski](https://github.com/kchledowski)
  *Add support for tracking COALESCE transformations in Spark jobs.*
* **Spark: Add catalog facet when using vanilla Hive tables** [`#3982`](https://github.com/OpenLineage/OpenLineage/pull/3982) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *Add catalog facet support for vanilla Hive table operations.*
* **Spark: Make output statistics available within complete event** [`#4013`](https://github.com/OpenLineage/OpenLineage/pull/4013) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Output statistics now available in complete events for better observability.*
* **Spark: Add output stats for RDD jobs** [`#3977`](https://github.com/OpenLineage/OpenLineage/pull/3977) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Add output statistics tracking for Spark RDD-based jobs.*
* **Java: Add equals and hashcode methods into generated classes** [`#4050`](https://github.com/OpenLineage/OpenLineage/pull/4050) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Improve generated model classes with proper equals and hashcode implementations.*
* **dbt: Capture dbt tags** [`#4022`](https://github.com/OpenLineage/OpenLineage/pull/4022) [@mobuchowski](https://github.com/mobuchowski)
  *Add support for capturing dbt tags in OpenLineage events.*
* **dbt: Add dbt Cloud account ID to DbtRunRunFacet** [`#4017`](https://github.com/OpenLineage/OpenLineage/pull/4017) [@mobuchowski](https://github.com/mobuchowski)
  *Add dbt Cloud account ID tracking to dbt run facets.*
* **dbt: Update DbtRunRunFacet to add more useful information** [`#3987`](https://github.com/OpenLineage/OpenLineage/pull/3987) [@mobuchowski](https://github.com/mobuchowski)
  *Enhance DbtRunRunFacet with additional metadata for better observability.*
* **Python: Add GCP Lineage transport** [`#4006`](https://github.com/OpenLineage/OpenLineage/pull/4006) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *Add native Google Cloud Platform Lineage transport for Python client.*
* **Python: Add fsspec support for FileTransport** [`#3983`](https://github.com/OpenLineage/OpenLineage/pull/3983) [@JDarDagran](https://github.com/JDarDagran)
  *Add fsspec filesystem support to FileTransport for broader filesystem compatibility.*
* **Python: Add default tags with OL client version** [`#3980`](https://github.com/OpenLineage/OpenLineage/pull/3980) [@kacpermuda](https://github.com/kacpermuda)
  *Automatically add OpenLineage client version as default tag in events.*
* **Airflow: Add GCP Composer facets** [`#3986`](https://github.com/OpenLineage/OpenLineage/pull/3986) [@gabrysiaolsz](https://github.com/gabrysiaolsz)
  *Add GCP Cloud Composer environment metadata facets to Airflow integration.*

### Changed

* **dbt: Use alias when naming datasets** [`#4055`](https://github.com/OpenLineage/OpenLineage/pull/4055) [@mobuchowski](https://github.com/mobuchowski)
  *Use dbt model aliases when generating dataset names for more accurate lineage.*
* **Spark: Serialize event to JSON for logging** [`#4029`](https://github.com/OpenLineage/OpenLineage/pull/4029) [@EugeneYushin](https://github.com/EugeneYushin)
  *Serialize OpenLineage events to JSON format for improved debug logging.*
* **Spark: Respect overridden appName in EventEmitter** [`#4030`](https://github.com/OpenLineage/OpenLineage/pull/4030) [@EugeneYushin](https://github.com/EugeneYushin)
  *Properly respect user-overridden application names in event emission.*
* **Spark: Refactor CLL ExpressionDependencyCollector** [`#4003`](https://github.com/OpenLineage/OpenLineage/pull/4003) [@kchledowski](https://github.com/kchledowski)
  *Refactor column-level lineage expression dependency collector for better maintainability.*
* **Spark: Improve logging in IcebergInputStatisticsInputDatasetFacetBuilder** [`#3994`](https://github.com/OpenLineage/OpenLineage/pull/3994) [@JDarDagran](https://github.com/JDarDagran)
  *Enhance logging for Iceberg input statistics collection.*
* **Spark: Limit external getFileStatus calls when dealing with lots of S3 objects** [`#3985`](https://github.com/OpenLineage/OpenLineage/pull/3985) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Optimize S3 operations by limiting external getFileStatus calls for large object sets.*
* **Java/Spark/Hive: Move TransformationInfo to Java client to reuse across integrations** [`#3964`](https://github.com/OpenLineage/OpenLineage/pull/3964) [@kchledowski](https://github.com/kchledowski)
  *Refactor TransformationInfo into shared Java client for cross-integration reuse.*
* **Python: Improve logging in AsyncHttpTransport** [`#4026`](https://github.com/OpenLineage/OpenLineage/pull/4026) [@dolfinus](https://github.com/dolfinus)
  *Enhance logging capabilities in asynchronous HTTP transport.*
* **Python: Allow type aliases** [`#4000`](https://github.com/OpenLineage/OpenLineage/pull/4000) [@JDarDagran](https://github.com/JDarDagran)
  *Support Python type aliases in client code generation.*
* **Python: Fix classes generation for almost identical classes** [`#3997`](https://github.com/OpenLineage/OpenLineage/pull/3997) [@JDarDagran](https://github.com/JDarDagran)
  *Improve code generation to properly handle nearly identical class definitions.*
* **Python: Raise errors if custom token provider cannot be loaded** [`#4014`](https://github.com/OpenLineage/OpenLineage/pull/4014) [@dolfinus](https://github.com/dolfinus)
  *Fail fast with clear errors when custom token providers fail to load.*
* **Python: Don't silence import errors in DefaultTransportFactory** [`#4015`](https://github.com/OpenLineage/OpenLineage/pull/4015) [@dolfinus](https://github.com/dolfinus)
  *Improve error visibility by not silencing import errors in transport factory.*
* **Python: Import from facet_v2 and event_v2 instead of generated modules** [`#3968`](https://github.com/OpenLineage/OpenLineage/pull/3968) [@kacpermuda](https://github.com/kacpermuda)
  *Update import paths to use versioned facet and event modules.*
* **Java: Refactor ExecutorService management in OpenLineageClientUtils** [`#4012`](https://github.com/OpenLineage/OpenLineage/pull/4012) [@JDarDagran](https://github.com/JDarDagran)
  *Improve thread pool management in Java client utilities.*
* **CI: Replace pre-commit with prek across CI and documentation** [`#3965`](https://github.com/OpenLineage/OpenLineage/pull/3965) [@JDarDagran](https://github.com/JDarDagran)
  *Migrate from pre-commit to prek for pre-commit hook management.*

### Fixed

* **Spark: Fix false Hive Glue detection** [`#4053`](https://github.com/OpenLineage/OpenLineage/pull/4053) [@jsjasonseba](https://github.com/jsjasonseba)
  *Fix incorrect Glue catalog detection due to always attempting ARN resolution.*
* **Spark: Fix CLL on hiveless runtimes** [`#4052`](https://github.com/OpenLineage/OpenLineage/pull/4052) [@kchledowski](https://github.com/kchledowski)
  *Fix column-level lineage failures on Spark runtimes without spark-hive package.*
* **Spark: Fix missing inputs and CLL on some table creation commands** [`#4031`](https://github.com/OpenLineage/OpenLineage/pull/4031) [@kchledowski](https://github.com/kchledowski)
  *Fix missing input datasets and column-level lineage for CreateDataSourceTableAsSelect and CreateHiveTableAsSelect commands.*
* **Spark: Rely on BQ bucket info inside BigQueryIntermediateJobFilter** [`#4044`](https://github.com/OpenLineage/OpenLineage/pull/4044) [@EugeneYushin](https://github.com/EugeneYushin)
  *Fix BigQuery intermediate job filtering by using bucket configuration.*
* **Spark: Fix for TypeNotPresentException/RefreshTableCommand errors in Spark 3.0.2** [`#4002`](https://github.com/OpenLineage/OpenLineage/pull/4002) [@MaciejGajewski](https://github.com/MaciejGajewski)
  *Add additional exception handling for TypeNotPresentException in Spark 3.0.2.*
* **Python: Fix license field in pyproject.toml when using build module** [`#4034`](https://github.com/OpenLineage/OpenLineage/pull/4034) [@JDarDagran](https://github.com/JDarDagran)
  *Correct license field specification in Python package metadata.*
* **Python: Accept both apikey and api_key in token provider** [`#4045`](https://github.com/OpenLineage/OpenLineage/pull/4045) [@kacpermuda](https://github.com/kacpermuda)
  *Support both naming conventions for API key configuration parameter.*
* **Java: Fix empty sources jar generation** [`#4037`](https://github.com/OpenLineage/OpenLineage/pull/4037) [@EugeneYushin](https://github.com/EugeneYushin)
  *Fix build issue causing empty sources JAR files to be generated.*

## [1.37.0](https://github.com/OpenLineage/OpenLineage/compare/1.36.0...1.37.0) - 2025-08-11

### Added

* **Python: Add Datadog transport with configurable async routing** [`#3950`](https://github.com/OpenLineage/OpenLineage/pull/3950) [@mobuchowski](https://github.com/mobuchowski)  
  *Add Datadog transport with intelligent routing between sync/async transports based on configurable rules. Supports wildcard matching and provides seamless integration with Datadog's observability platform.*
* **Spark: Implement support for WriteDelta, WriteIcebergDelta logical plan nodes** [`#3860`](https://github.com/OpenLineage/OpenLineage/pull/3860) [@orthoxerox](https://github.com/orthoxerox)  
  *Add support for WriteDelta and WriteIcebergDelta logical plan nodes in Spark integration.*
* **dbt: Add option to override dbt job name** [`#3933`](https://github.com/OpenLineage/OpenLineage/pull/3933) [@mobuchowski](https://github.com/mobuchowski)  
  *Add configuration option to override dbt job names in OpenLineage events.*
* **Java: Add Jackson Blackbird module for JSON performance optimization** [`#3923`](https://github.com/OpenLineage/OpenLineage/pull/3923) [@kyungryun](https://github.com/kyungryun)  
  *Improve JSON serialization performance with Jackson Blackbird module.*

### Changed

* **Spark: Remove Spark 2 support** [`#3904`](https://github.com/OpenLineage/OpenLineage/pull/3904) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Drop support for Spark 2.x versions. Minimum supported version is now Spark 3.x.*
* **Python: Change gzip compression level in HTTP transport** [`#3956`](https://github.com/OpenLineage/OpenLineage/pull/3956) [@dolfinus](https://github.com/dolfinus)  
  *Optimize HTTP transport performance by adjusting gzip compression level.*
* **Spark: Add support for Spark 4 in streaming tests** [`#3925`](https://github.com/OpenLineage/OpenLineage/pull/3925) [@SalvadorRomo](https://github.com/SalvadorRomo)  
  *Extend streaming integration tests to support Spark 4.0.*

### Fixed

* **Spark: Improve performance of column level lineage** [`#3946`](https://github.com/OpenLineage/OpenLineage/pull/3946) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Limit memory consumption, provide limits for the amount of dependencies processed (1M) and input fields returned in the facet (100K). Turns on dataset lineage by default.*
* **Spark: Add schema size limit for column level lineage processing** [`#3949`](https://github.com/OpenLineage/OpenLineage/pull/3949) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Add limits to prevent performance issues with large schemas in column-level lineage processing.*
* **Spark: Fix context factory for Spark 4** [`#3934`](https://github.com/OpenLineage/OpenLineage/pull/3934) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fix context factory implementation for Spark 4.0 compatibility.*
* **Spark: Fix LogicalRelation constructor compatibility for Spark 4** [`#3930`](https://github.com/OpenLineage/OpenLineage/pull/3930) [@yunchipang](https://github.com/yunchipang)  
  *Fix LogicalRelation constructor to maintain compatibility with Spark 4.0.*
* **Spark: Fix vendors parsing in SparkOpenLineageConfig** [`#3947`](https://github.com/OpenLineage/OpenLineage/pull/3947) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Fix parsing of vendor configurations in Spark OpenLineage configuration.*
* **dbt: Use correct namespace for dbt externalQuery facet** [`#3953`](https://github.com/OpenLineage/OpenLineage/pull/3953) [@jroachgolf84](https://github.com/jroachgolf84)  
  *Fix namespace handling in dbt external query facets.*
* **Python: Fix tags configuration** [`#3943`](https://github.com/OpenLineage/OpenLineage/pull/3943) [@JDarDagran](https://github.com/JDarDagran)  
  *Fix configuration handling for user-supplied tags in Python client.*

## [1.36.0](https://github.com/OpenLineage/OpenLineage/compare/1.35.0...1.36.0) - 2025-07-22

### Added

* **Spark: support Delta 4.0 and cover it with tests on Spark 4.0.** [`#3877`](https://github.com/OpenLineage/OpenLineage/pull/3877) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fix failing tests for Spark 4.0. Make delta integration tests pass with Delta 4.0 on Spark 4.*
* **Spark: Add memory info to debug facet.** [`#3914`](https://github.com/OpenLineage/OpenLineage/pull/3914) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Extend DebugFacet with additional information on Spark's driver memory configuration and current memory usage.*
* **Spark: Add new AlterTableCommandDatasetBuilder for Spark 4.0.** [`#3921`](https://github.com/OpenLineage/OpenLineage/pull/3921) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Add support for AlterTableCommand dataset building in Spark 4.0.*
* **dbt: Add query IDs for dbt.** [`#3890`](https://github.com/OpenLineage/OpenLineage/pull/3890) [@jroachgolf84](https://github.com/jroachgolf84)  
  *Add query ID tracking to dbt integration.*
* **dbt: Add query ID capture in structured logs.** [`#3918`](https://github.com/OpenLineage/OpenLineage/pull/3918) [@mobuchowski](https://github.com/mobuchowski)  
  *Capture query IDs from dbt structured logs for better traceability.*
* **Python: Formalize dataset naming for Python client.** [`#3816`](https://github.com/OpenLineage/OpenLineage/pull/3816) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Formalize dataset naming conventions in Python client implementation.*

### Changed

* **Spark: bump minor versions 3.4.3 -> 3.4.4, 3.5.4 -> 3.5.6.** [`#3907`](https://github.com/OpenLineage/OpenLineage/pull/3907) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Bump tested Spark versions.*
* **Spark: Close OpenLineageClient in onApplicationEnd.** [`#3851`](https://github.com/OpenLineage/OpenLineage/pull/3851) [@dolfinus](https://github.com/dolfinus)  
  *Ensure proper cleanup of OpenLineageClient when Spark application ends.*
* **Python: Do not use f-strings with logging module.** [`#3895`](https://github.com/OpenLineage/OpenLineage/pull/3895) [@dolfinus](https://github.com/dolfinus)  
  *Replace f-string usage in logging calls with proper logging formatting.*
* **Python: Update protobuf version to be compatible with newer libraries.** [`#3899`](https://github.com/OpenLineage/OpenLineage/pull/3899) [@Shadi](https://github.com/Shadi)  
  *Update protobuf dependency to maintain compatibility with newer library versions.*
* **Website: Documentation for compatibility tests.** [`#3869`](https://github.com/OpenLineage/OpenLineage/pull/3869) [@mobuchowski](https://github.com/mobuchowski)  
  *Add documentation explaining compatibility testing processes.*

### Fixed

* **Spark: make visitors stateless - avoid memory leak.** [`#3902`](https://github.com/OpenLineage/OpenLineage/pull/3902) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Merge `SqlExecutionRDDVisitor` and `LogicalRDDVisitor` classes to avoid memory leak.*
* **Spark: refactor iceberg handler.** [`#3909`](https://github.com/OpenLineage/OpenLineage/pull/3909) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Refactor Iceberg handler implementation for better maintainability.*
* **Spark: retry exception on empty row.** [`#3908`](https://github.com/OpenLineage/OpenLineage/pull/3908) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Add retry logic for handling empty row exceptions.*
* **Spark: fix Spark version for databricks test.** [`#3911`](https://github.com/OpenLineage/OpenLineage/pull/3911) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fix Spark version configuration in Databricks test environment.*
* **Flink: Fix connector of type kafka-upsert not identifying kafka topics correctly.** [`#3915`](https://github.com/OpenLineage/OpenLineage/pull/3915) [@fetta](https://github.com/fetta)  
  *Fix kafka-upsert connector to properly identify kafka topics.*
* **Airflow: Fail fast and reduce timeout for airflow tests.** [`#3905`](https://github.com/OpenLineage/OpenLineage/pull/3905) [@kacpermuda](https://github.com/kacpermuda)  
  *Improve test performance by implementing fail-fast behavior and reduced timeouts.*
* **dbt: more telemetry, fix quadratic file reading.** [`#3916`](https://github.com/OpenLineage/OpenLineage/pull/3916) [@mobuchowski](https://github.com/mobuchowski)  
  *Improve telemetry collection and fix performance issues with file reading.*
* **dbt: Fix dbt version.** [`#3894`](https://github.com/OpenLineage/OpenLineage/pull/3894) [@mobuchowski](https://github.com/mobuchowski)  
  *Fix dbt version compatibility issues.*
* **Python: Fix filenames for windows users.** [`#3889`](https://github.com/OpenLineage/OpenLineage/pull/3889) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fix filename handling to work correctly on Windows systems.*
* **Transport: Adjust log level when aliasing default_http transport.** [`#3897`](https://github.com/OpenLineage/OpenLineage/pull/3897) [@dolfinus](https://github.com/dolfinus)  
  *Adjust logging level for transport aliasing messages.*
* **Build: Improve comments and add some tests.** [`#3901`](https://github.com/OpenLineage/OpenLineage/pull/3901) [@kacpermuda](https://github.com/kacpermuda)  
  *Improve code documentation and add additional test coverage.*

## [1.35.0](https://github.com/OpenLineage/OpenLineage/compare/1.34.0...1.35.0) - 2025-07-11

### Added

* **Spark: Include spark_applicationDetails facet to all events** [`#3848`](https://github.com/OpenLineage/OpenLineage/pull/3848) [@dolfinus](https://github.com/dolfinus)  
  *Add spark_applicationDetails facet to all OpenLineage events emitted by the Spark integration*
* **Spark: Support additional facets** [`#3850`](https://github.com/OpenLineage/OpenLineage/pull/3850) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Adds support for additional facets in Spark integration*
* **Spark: disable connector by Spark config parameter** [`#3880`](https://github.com/OpenLineage/OpenLineage/pull/3880) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Add `spark.openlineage.disabled` entry to disable OpenLineage integration through Spark config parameters*
* **Spark: Fine-grained timeout config** [`#3779`](https://github.com/OpenLineage/OpenLineage/pull/3779) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Add extra timeout options to emit incomplete OpenLineage events in case of timeout when building facets. See `buildDatasetsTimePercentage` and `facetsBuildingTimePercentage` in docs for more details*
* **Python: Asynchronous HTTP transport implementation** [`#3812`](https://github.com/OpenLineage/OpenLineage/pull/3812) [@mobuchowski](https://github.com/mobuchowski)  
  *Adds high-performance asynchronous HTTP transport with event ordering guarantees, configurable concurrency, and comprehensive error handling. Features START-before-completion event ordering, bounded queues, and real-time statistics*
* **dbt: Add DbtRun facet to dbt run events** [`#3764`](https://github.com/OpenLineage/OpenLineage/pull/3764) [@dolfinus](https://github.com/dolfinus)  
  *Adds DbtRun facet for tracking dbt run information*
* **Python: Add continue_on_success and sorting transport in CompositeTransport** [`#3829`](https://github.com/OpenLineage/OpenLineage/pull/3829) [@kacpermuda](https://github.com/kacpermuda)  
  *Adds configuration options for CompositeTransport to control behavior and ordering*
* **Hive: Add jobType facet** [`#3789`](https://github.com/OpenLineage/OpenLineage/pull/3789) [@dolfinus](https://github.com/dolfinus)  
  *Adds jobType facet to Hive integration*
* **Hive: Add dialect=hive to SqlJobFacet** [`#3863`](https://github.com/OpenLineage/OpenLineage/pull/3863) [@dolfinus](https://github.com/dolfinus)  
  *Adds dialect field to SqlJobFacet for Hive integration*
* **Spec: SqlJobFacet now contains dialect** [`#3819`](https://github.com/OpenLineage/OpenLineage/pull/3819) [@mobuchowski](https://github.com/mobuchowski)  
  *Adds dialect field to SqlJobFacet specification*
* **Spec: Formalize job naming** [`#3826`](https://github.com/OpenLineage/OpenLineage/pull/3826) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Formalizes job naming conventions in the specification*
* **Spec: Formalize dataset naming** [`#3775`](https://github.com/OpenLineage/OpenLineage/pull/3775) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Formalizes dataset naming conventions in the specification*

### Changed

* **Spark: Use Hive as default Iceberg catalog implementation** [`#3858`](https://github.com/OpenLineage/OpenLineage/pull/3858) [@dolfinus](https://github.com/dolfinus)  
  *Updates Spark integration to use Hive as the default catalog implementation for Iceberg tables*
* **Spark: Replace weak hash-map with a map with weak keys and entries** [`#3856`](https://github.com/OpenLineage/OpenLineage/pull/3856) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Improves memory management in Spark integration by replacing weak hash-map implementation*
* **Spark: Support latest databricks runtime** [`#3811`](https://github.com/OpenLineage/OpenLineage/pull/3811) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Updates Spark integration to support the latest Databricks runtime*
* **Python: Remove transport.wait_for_completion()** [`#3881`](https://github.com/OpenLineage/OpenLineage/pull/3881) [@dolfinus](https://github.com/dolfinus)  
  *Removes wait_for_completion() method from Python transport interface*
* **Python: Reuse session in sync HttpTransport** [`#3843`](https://github.com/OpenLineage/OpenLineage/pull/3843) [@dolfinus](https://github.com/dolfinus)  
  *Improves performance by reusing HTTP sessions in synchronous transport*
* **Python: Implement Transport.close() for Datazone and Kinesis** [`#3857`](https://github.com/OpenLineage/OpenLineage/pull/3857) [@dolfinus](https://github.com/dolfinus)  
  *Adds proper cleanup methods for Datazone and Kinesis transports*
* **Python: Implement TransformTransport.close** [`#3855`](https://github.com/OpenLineage/OpenLineage/pull/3855) [@dolfinus](https://github.com/dolfinus)  
  *Adds cleanup method for TransformTransport*
* **Python: Implement KafkaTransport.wait_for_completion() and .close()** [`#3838`](https://github.com/OpenLineage/OpenLineage/pull/3838) [@dolfinus](https://github.com/dolfinus)  
  *Adds proper cleanup and completion methods for Kafka transport*
* **Java: Make CompositeTransport.close() more reliable** [`#3841`](https://github.com/OpenLineage/OpenLineage/pull/3841) [@dolfinus](https://github.com/dolfinus)  
  *Improves reliability of CompositeTransport cleanup process*
* **Java: Cover OpenLineageClient.close() with tests** [`#3839`](https://github.com/OpenLineage/OpenLineage/pull/3839) [@dolfinus](https://github.com/dolfinus)  
  *Adds test coverage for OpenLineageClient cleanup methods*
* **Java: Name threads used in Java client** [`#3817`](https://github.com/OpenLineage/OpenLineage/pull/3817) [@mobuchowski](https://github.com/mobuchowski)  
  *Adds meaningful names to threads used in Java client for better debugging*
* **Flink: Close OpenLineageClient in onJobExecuted** [`#3854`](https://github.com/OpenLineage/OpenLineage/pull/3854) [@dolfinus](https://github.com/dolfinus)  
  *Ensures proper cleanup of OpenLineageClient in Flink 1.x integration*
* **Flink: Fixed a bug incorrectly loading configuration in Event Emitter** [`#3799`](https://github.com/OpenLineage/OpenLineage/pull/3799) [@pan-siekierski](https://github.com/pan-siekierski)  
  *Fixes configuration loading issue in Flink Event Emitter*
* **dbt: Make invocation_id field optional** [`#3796`](https://github.com/OpenLineage/OpenLineage/pull/3796) [@dolfinus](https://github.com/dolfinus)  
  *Makes invocation_id field optional in dbt integration*
* **dbt: More resiliency for missing dbt nodes** [`#3836`](https://github.com/OpenLineage/OpenLineage/pull/3836) [@mobuchowski](https://github.com/mobuchowski)  
  *Improves error handling for missing dbt nodes*
* **Hive: Add docker-compose example for local testing** [`#3800`](https://github.com/OpenLineage/OpenLineage/pull/3800) [@dolfinus](https://github.com/dolfinus)  
  *Adds docker-compose setup for local Hive integration testing*
* **Airflow: Send pending events after Airflow DAG is finished** [`#3849`](https://github.com/OpenLineage/OpenLineage/pull/3849) [@dolfinus](https://github.com/dolfinus)  
  *Ensures all pending events are sent after DAG completion in Airflow integration*

### Fixed

* **dbt: Fix log path, more precise file reading** [`#3793`](https://github.com/OpenLineage/OpenLineage/pull/3793) [@mobuchowski](https://github.com/mobuchowski)  
  *Improves log file handling in dbt integration*
* **dbt: Fix deprecated configs** [`#3859`](https://github.com/OpenLineage/OpenLineage/pull/3859) [@kacpermuda](https://github.com/kacpermuda)  
  *Replaces deprecated dbt configurations with current alternatives*
* **Spark: Fix missing `.db` suffix in database/namespace location name for BigQueryMetastoreCatalog** [`#3874`](https://github.com/OpenLineage/OpenLineage/pull/3874) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Fixes database naming issue in BigQuery Metastore catalog implementation*
* **Spark: Fix missing output's dataset catalog facet when running CTAS queries on Iceberg tables** [`#3835`](https://github.com/OpenLineage/OpenLineage/pull/3835) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Fixes missing catalog facet in output datasets for CTAS queries on Iceberg tables*
* **Spark: Delta merge with column** [`#3871`](https://github.com/OpenLineage/OpenLineage/pull/3871) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fixes Delta merge operation handling with column-level lineage*
* **Spark: Support delta 3.3.2** [`#3861`](https://github.com/OpenLineage/OpenLineage/pull/3861) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Adds support for Delta Lake version 3.3.2*
* **Spark: Call version utils method when dataset can be identified** [`#3832`](https://github.com/OpenLineage/OpenLineage/pull/3832) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Fixes version handling when dataset can be properly identified*
* **Java: Raise error if no events were emitted by composite transport** [`#3853`](https://github.com/OpenLineage/OpenLineage/pull/3853) [@kacpermuda](https://github.com/kacpermuda)  
  *Adds error handling when CompositeTransport fails to emit any events*
* **Java: Fix IntelliJ reload** [`#3825`](https://github.com/OpenLineage/OpenLineage/pull/3825) [@mobuchowski](https://github.com/mobuchowski)  
  *Fixes IntelliJ project reload issues*
* **Java: Fix spotless in hive integration** [`#3806`](https://github.com/OpenLineage/OpenLineage/pull/3806) [@mobuchowski](https://github.com/mobuchowski)  
  *Fixes code formatting issues in Hive integration*
* **Java: Fix missing field in SQL facet test** [`#3830`](https://github.com/OpenLineage/OpenLineage/pull/3830) [@mobuchowski](https://github.com/mobuchowski)  
  *Fixes missing field in SQL facet test case*
* **Java: Fix composite transport logging of multiple transports** [`#3887`](https://github.com/OpenLineage/OpenLineage/pull/3887) [@kacpermuda](https://github.com/kacpermuda)  
  *Fixes logging issue when using CompositeTransport with multiple transports*
* **Rust: Fix new rust formatting warnings** [`#3814`](https://github.com/OpenLineage/OpenLineage/pull/3814) [@mobuchowski](https://github.com/mobuchowski)  
  *Fixes formatting warnings in Rust code*


## [1.34.0](https://github.com/OpenLineage/OpenLineage/compare/1.33.0...1.34.0) - 2025-06-18

### Added

* **Hive: Integration added.** [`#3555`](https://github.com/OpenLineage/OpenLineage/pull/3555) [@tnazarew](https://github.com/tnazarew) with [@ddebowczyk92](https://github.com/ddebowczyk92), [@jphalip](https://github.com/jphalip)  
  *Added OpenLineage Hive integration*
* **Spark: Support dynamic frames.** [`#3691`](https://github.com/OpenLineage/OpenLineage/pull/3691) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Support lineage extraction from `UnionRdd` and `NewHadoopRDD`, which makes dynamic frames docker based test passing.*
* **Hive: Add hive_query facet** [`#3781`](https://github.com/OpenLineage/OpenLineage/pull/3781) [@dolfinus](https://github.com/dolfinus)  
  *Adds hive_query facet for Hive integration*
* **Hive: Add job sql facet** [`#3777`](https://github.com/OpenLineage/OpenLineage/pull/3777) [@dolfinus](https://github.com/dolfinus)  
  *Adds job sql facet for Hive integration*
* **Hive: Add hive session facet** [`#3786`](https://github.com/OpenLineage/OpenLineage/pull/3786) [@dolfinus](https://github.com/dolfinus)  
  *Adds hive session facet for Hive integration*
* **Java: Add Location Symlink type** [`#3717`](https://github.com/OpenLineage/OpenLineage/pull/3717) [@tnazarew](https://github.com/tnazarew)  
  *Add new symlink type representing physical location of dataset*
* **Spark: Smart debug facet.** [`#3715`](https://github.com/OpenLineage/OpenLineage/pull/3715) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Automatically turn on debug facet in case of spark connector anomalies detected*
* **Spark: Add support for Big Query Metastore catalog type** [`#3760`](https://github.com/OpenLineage/OpenLineage/pull/3760) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Adds support for BigQuery Metastore catalog in Spark integration*
* **dbt: Add DbtRun facet** [`#3738`](https://github.com/OpenLineage/OpenLineage/pull/3738) [@dolfinus](https://github.com/dolfinus)  
  *Adds DbtRun facet for tracking dbt run information*
* **dbt: Initial support for Clickhouse** [`#3739`](https://github.com/OpenLineage/OpenLineage/pull/3739) [@dolfinus](https://github.com/dolfinus)  
  *Adds initial support for ClickHouse in dbt integration*
* **dbt: Add processing_engine facet** [`#3725`](https://github.com/OpenLineage/OpenLineage/pull/3725) [@dolfinus](https://github.com/dolfinus)  
  *Adds processing_engine facet for dbt integration*
* **Flink: Add facet with Flink jobId** [`#3744`](https://github.com/OpenLineage/OpenLineage/pull/3744) [@dolfinus](https://github.com/dolfinus)  
  *Adds facet containing Flink job ID information*
* **Flink: Add processing_engine facet** [`#3726`](https://github.com/OpenLineage/OpenLineage/pull/3726) [@dolfinus](https://github.com/dolfinus)  
  *Adds processing_engine facet for Flink integration*
* **JDBC: Column level lineage for jdbc queries load** [`#3763`](https://github.com/OpenLineage/OpenLineage/pull/3763) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Adds column-level lineage support for JDBC queries for Spark with single input table*
* **Spec: Add contentType to documentation facet** [`#3748`](https://github.com/OpenLineage/OpenLineage/pull/3748) [@dolfinus](https://github.com/dolfinus)  
  *Adds contentType field to documentation facet specification*

### Changed

* **Airflow: Remove Airflow < 2.5.0 support** [`#3669`](https://github.com/OpenLineage/OpenLineage/pull/3669) [@kacpermuda](https://github.com/kacpermuda)  
  *Drops support for Airflow versions below 2.5.0*
* **dbt: Use adapter rows_affected as outputStatistics** [`#3731`](https://github.com/OpenLineage/OpenLineage/pull/3731) [@dolfinus](https://github.com/dolfinus)  
  *Uses adapter's rows_affected for output statistics instead of custom calculation*
* **dbt: Move facets from processor module** [`#3713`](https://github.com/OpenLineage/OpenLineage/pull/3713) [@dolfinus](https://github.com/dolfinus)  
  *Refactors dbt facets organization by moving them from processor module*
* **Java: Speedup generateNewUUID** [`#3754`](https://github.com/OpenLineage/OpenLineage/pull/3754) [@dolfinus](https://github.com/dolfinus)  
  *Improves performance of UUID generation in Java client*
* **Java: Make UUIDUtils.generateStaticUUID random part more variative** [`#3709`](https://github.com/OpenLineage/OpenLineage/pull/3709) [@dolfinus](https://github.com/dolfinus)  
  *Increases randomness in static UUID generation*
* **Java: Add log if load from yaml fails** [`#3766`](https://github.com/OpenLineage/OpenLineage/pull/3766) [@mvitale](https://github.com/mvitale)  
  *Adds logging when YAML configuration loading fails*
* **Spark: Update Spark 4 dependency to 4.0.0 (remove -preview1 suffix)** [`#3751`](https://github.com/OpenLineage/OpenLineage/pull/3751) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Updates Spark 4 dependency to final 4.0.0 release*
* **Spark: Disable module metadata file generation** [`#3785`](https://github.com/OpenLineage/OpenLineage/pull/3785) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Disables generation of module metadata files in Spark integration*
* **Python: Use attr.define instead of attr.s** [`#3776`](https://github.com/OpenLineage/OpenLineage/pull/3776) [@kacpermuda](https://github.com/kacpermuda)  
  *Modernizes Python code to use newer attrs API*
* **Proxy: Remove native proxy** [`#3680`](https://github.com/OpenLineage/OpenLineage/pull/3680) [@mobuchowski](https://github.com/mobuchowski)  
  *Removes the native proxy implementation*

### Fixed

* **Spark: Fix missing table path in InsertIntoHadoopFsRelationCommand** [`#3773`](https://github.com/OpenLineage/OpenLineage/pull/3773) [@dolfinus](https://github.com/dolfinus)  
  *Fixes issue where table path was missing in InsertIntoHadoopFsRelationCommand*
* **BigQuery: Filter temp inner jobs for bigquery indirect mode** [`#3722`](https://github.com/OpenLineage/OpenLineage/pull/3722) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Filters out temporary inner jobs in BigQuery indirect mode*
* **dbt: dbt-ol should not error on job complete if there is no start event** [`#3749`](https://github.com/OpenLineage/OpenLineage/pull/3749) [@mobuchowski](https://github.com/mobuchowski)  
  *Prevents errors when job completion occurs without corresponding start event*
* **Flink: Do not hide OpenLineage config parsing errors** [`#3724`](https://github.com/OpenLineage/OpenLineage/pull/3724) [@dolfinus](https://github.com/dolfinus)  
  *Improves error visibility for OpenLineage configuration parsing in Flink*
* **Java: Prevent original events from being mutated in TransformTransport** [`#3728`](https://github.com/OpenLineage/OpenLineage/pull/3728) [@JDarDagran](https://github.com/JDarDagran)  
  *Ensures original events remain immutable during transport transformations*
* **Java: Fix visibility of GcpLineageTransportConfig.Mode** [`#3762`](https://github.com/OpenLineage/OpenLineage/pull/3762) [@ngorchakova](https://github.com/ngorchakova)  
  *Corrects visibility modifier for GCP transport configuration mode*


## [1.33.0](https://github.com/OpenLineage/OpenLineage/compare/1.32.1...1.33.0) - 2025-05-19

### Added

* **Python: add TransformTransport for Python client** [`#3697`](https://github.com/OpenLineage/OpenLineage/pull/3697) [@kacpermuda](https://github.com/kacpermuda)  
  *Introduces the TransformTransport class for event transformations.*
* **Spec: add CatalogDatasetFacet** [`#3659`](https://github.com/OpenLineage/OpenLineage/pull/3659) [@mobuchowski](https://github.com/mobuchowski)  
  *Adds specification of the CatalogDatasetFacet.*
* **Spark: implement CatalogDatasetFacet** [`#3695`](https://github.com/OpenLineage/OpenLineage/pull/3695) [@mobuchowski](https://github.com/mobuchowski)  
  *Implements CatalogDatasetFacet for Spark integration.*
* **Transport: add Amazon DataZone transport** [`#3685`](https://github.com/OpenLineage/OpenLineage/pull/3685) [@shinabel](https://github.com/shinabel)  
  *Adds support for publishing events to Amazon DataZone via dedicated transport.*
* **dbt: generate new runId for each start event** [`#3696`](https://github.com/OpenLineage/OpenLineage/pull/3696) [@dolfinus](https://github.com/dolfinus)  
  *Ensures dbt start events have unique run identifiers when calling id generation methods multiple times.*
* **JobNamespaceReplaceTransformer: modify parent run facet** [`#3706`](https://github.com/OpenLineage/OpenLineage/pull/3706) [@kacpermuda](https://github.com/kacpermuda)  
  *Allows modifications of the parent run facet through JobNamespaceReplaceTransformer.*

### Changed

* **dbt: remove empty facets** [`#3700`](https://github.com/OpenLineage/OpenLineage/pull/3700) [@dolfinus](https://github.com/dolfinus)  
  *Prevents empty facets from being emitted by dbt integration.*
* **Spark: broaden exception handling for Iceberg table writes** [`#3686`](https://github.com/OpenLineage/OpenLineage/pull/3686) [@luke-hoffman1](https://github.com/luke-hoffman1)  
  *Broadens exception handling to address missing column-level lineage issues.*

### Fixed

* **dbt: skip database if not set** [`#3707`](https://github.com/OpenLineage/OpenLineage/pull/3707) [@dolfinus](https://github.com/dolfinus)  
  *Ensures database field is optional and handled gracefully.*
* **Spark: don't swallow exceptions in getIcebergTable** [`#3688`](https://github.com/OpenLineage/OpenLineage/pull/3688) [@dolfinus](https://github.com/dolfinus)  
  *Improves exception visibility during Iceberg table retrieval.*
* **Flink 2: support JDBC naming** [`#3681`](https://github.com/OpenLineage/OpenLineage/pull/3681) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Correctly handles JDBC dataset naming conventions in Flink 2 integration.*

## [1.32.1](https://github.com/OpenLineage/OpenLineage/compare/1.32.0...1.32.1) - 2025-05-06

### Added

* **Avro: support schema facet for Avro datasets** [`#3650`](https://github.com/OpenLineage/OpenLineage/pull/3650) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *This PR adds support for schema facets in Avro datasets.*
* **Java: add UUIDUtils.generateStaticUUID utility** [`#3672`](https://github.com/OpenLineage/OpenLineage/pull/3672) [@dolfinus](https://github.com/dolfinus)  
  *Provides utility method for generating static UUIDs.*

### Fixed

* **dbt: forward dbt's return code** [`#3682`](https://github.com/OpenLineage/OpenLineage/pull/3682) [@MassyB](https://github.com/MassyB)  
  *Forwards dbt's process return code correctly.*
* **dbt: handle dbt log file rotation** [`#3683`](https://github.com/OpenLineage/OpenLineage/pull/3683) [@MassyB](https://github.com/MassyB)  
  *Implements log rotation handling to avoid log file overflow.*
* **Flink2: fix dataset namespace resolvers** [`#3676`](https://github.com/OpenLineage/OpenLineage/pull/3676) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Correctly resolves dataset namespaces in Flink2.*
* **Spark: ensure Spark Job Name suffix extraction** [`#3667`](https://github.com/OpenLineage/OpenLineage/pull/3667) [@luke-hoffman1](https://github.com/luke-hoffman1)  
  *Adds condition and unit test to correctly extract Spark Job Name suffix.*
* **Spark: fix NoSuchElementException when calling get() on Option.None** [`#3673`](https://github.com/OpenLineage/OpenLineage/pull/3673) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Prevents exceptions when Option.None is encountered.*
* **Spark: avoid InputDataset duplicates by skipping visited nodes** [`#3663`](https://github.com/OpenLineage/OpenLineage/pull/3663) [@ddebowczyk92](https://github.com/ddebowczyk92)  
  *Ensures nodes aren't revisited, avoiding duplicate InputDataset creation.*


## [1.32.0](https://github.com/OpenLineage/OpenLineage/compare/1.31.0...1.32.0) - 2025-04-24

### Added

* **Flink:** enhance JDBC extractors with additional types [`#3652`](https://github.com/OpenLineage/OpenLineage/pull/3652) [@HuangZhenQiu](https://github.com/HuangZhenQiu)

### Changed

* **Python:** bump supported Python version to 3.9 [`#3648`](https://github.com/OpenLineage/OpenLineage/pull/3648) [@mobuchowski](https://github.com/mobuchowski)
* **Java:** generate Kinesis partitionKey using Run parent facet [`#3637`](https://github.com/OpenLineage/OpenLineage/pull/3637) [@dolfinus](https://github.com/dolfinus)

### Fixed

* **Core:** check for RunEvent v2 in filters and env_var_facet [`#3664`](https://github.com/OpenLineage/OpenLineage/pull/3664) [@kacpermuda](https://github.com/kacpermuda)
* **dbt:** more robust handling of dbt CommandCompleted event [`#3661`](https://github.com/OpenLineage/OpenLineage/pull/3661) [@mobuchowski](https://github.com/mobuchowski)
* **Spark:** define equals for TransformedInput to avoid duplicates [`#3644`](https://github.com/OpenLineage/OpenLineage/pull/3644) [@tnazarew](https://github.com/tnazarew)
* **Flink:** prevent initializing Flink2 listener for Flink1 [`#3645`](https://github.com/OpenLineage/OpenLineage/pull/3645) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* **Spark:** remove RepairTableCommandVisitor from Spark3VisitorFactoryImpl [`#3641`](https://github.com/OpenLineage/OpenLineage/pull/3641) [@ddebowczyk92](https://github.com/ddebowczyk92)

## [1.31.0](https://github.com/OpenLineage/OpenLineage/compare/1.30.1...1.31.0) - 2025-04-10

### Added

* **Java:** added support for LDAP connection strings [`#3612`](https://github.com/OpenLineage/OpenLineage/pull/3612) [@luke-hoffman1](https://github.com/luke-hoffman1)
* **dbt:** added support for dbt-glue adapter [`#3625`](https://github.com/OpenLineage/OpenLineage/pull/3625) [@mehdimld](https://github.com/mehdimld)
* **Python:** introduced CLI for facet generator [`#3605`](https://github.com/OpenLineage/OpenLineage/pull/3605) [@kuba0221](https://github.com/kuba0221)
* **spec:** optional root parent run ID added to ParentRunFacet [`#3572`](https://github.com/OpenLineage/OpenLineage/pull/3572) [@mobuchowski](https://github.com/mobuchowski)

### Changed

* **Java:** use parent.root facet as primary source for Kafka messageKey [`#3622`](https://github.com/OpenLineage/OpenLineage/pull/3622) [@dolfinus](https://github.com/dolfinus)
* **Python:** use parent.root facet as primary source for Kafka messageKey [`#3624`](https://github.com/OpenLineage/OpenLineage/pull/3624) [@dolfinus](https://github.com/dolfinus)

### Fixed

* **Flink2:** fix job namespace retrieval from config [`#3621`](https://github.com/OpenLineage/OpenLineage/pull/3621) [@dolfinus](https://github.com/dolfinus)
* **Spark:** extract column lineage from query string [`#3582`](https://github.com/OpenLineage/OpenLineage/pull/3582) [@ddebowczyk92](https://github.com/ddebowczyk92)
* **Spark:** fix duplicate input dataset creation when RelationV2 is a child of SubqueryAlias [`#3607`](https://github.com/OpenLineage/OpenLineage/pull/3607) [@ddebowczyk92](https://github.com/ddebowczyk92)
* **Java:** fix Oracle thin JDBC URL normalization [`#3586`](https://github.com/OpenLineage/OpenLineage/pull/3586) [@dolfinus](https://github.com/dolfinus)
* **Spark: fix internal metrics sent through DebugFacet.** [`#3594`](https://github.com/OpenLineage/OpenLineage/pull/3594) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Register simple micrometer registry when no other registry configured.*

### Fixed

* **dbt: read structured log file incrementally** [`#3580`](https://github.com/OpenLineage/OpenLineage/pull/3580) [@MassyB](https://github.com/MassyB)
  *Buffered writing could cause dbt to write broken log lines. This PR handles that case.*
* **Python: fix user tags in event v2 events** [`#3576`](https://github.com/OpenLineage/OpenLineage/pull/3550) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *This PR fixes case where event v2 job and run events did not get user tags.*
* **Spark: fix NullPointerException** [`#3583`](https://github.com/OpenLineage/OpenLineage/pull/3583) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *This PR fixes potential NullPointerException in SaveIntoDataSourceCommandVisitor.*

## [1.30.0](https://github.com/OpenLineage/OpenLineage/compare/1.29.0...1.30.0) - 2025-03-14

### Added

* **Python: allow adding user-supplied tags facets from config** [`#3471`](https://github.com/OpenLineage/OpenLineage/pull/3471) [@leogodin217](https://github.com/leogodin217)
  *User-supplied tags will allow the client to inject new tags or override tags provided by the integrations for jobs and runs.*
* **Flink 2: added support for CheckpointFacet** [`#3531`](https://github.com/OpenLineage/OpenLineage/pull/3531) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Similar to Flink 1 integration, Flink 2 integration will emit CheckpointFacet.*
* **Flink 2: include SQL comments in OL events** [`#3528`](https://github.com/OpenLineage/OpenLineage/pull/3528) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Table and field comments are available within generated OL events.*

### Changed

* **Java: remove deprecated configs: 'disabledFacets' and 'timeout'.** [`#3522`](https://github.com/OpenLineage/OpenLineage/pull/3522) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Configs have been replaced with: 'facets.<name of disabled facet>.disabled=true' and 'timeoutInMillis'.*

### Fixed

* **Spark: enable Iceberg metrics reporting for SparkSessionCatalog.** [`#3538`](https://github.com/OpenLineage/OpenLineage/pull/3538) [@sakjung](https://github.com/sakjung)
  *Fixes support for metrics in Iceberg SparkSessionCatalog.*
* **Spark: inject metrics reporter to Iceberg's RESTCatalog.** [`#3515`](https://github.com/OpenLineage/OpenLineage/pull/3515) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Fixes support for metrics in Iceberg RESTCatalog.*
* **dbt: fix race condition on dbt log file** [`#3535`](https://github.com/OpenLineage/OpenLineage/pull/3535) [@MassyB](https://github.com/MassyB)
  *Fixes race condition that was happening when using structured logs output.*
* **dbt: fixes handling of skipped dbt nodes** [`#3545`](https://github.com/OpenLineage/OpenLineage/pull/3545) [@MassyB](https://github.com/MassyB)
  *Skipped nodes no longed cause exceptions.*
* **Spark: fix record count stats mixed with bytes stats** [`#3550`](https://github.com/OpenLineage/OpenLineage/pull/3550) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *InputStatistics facet for Iceberg datasets no longer produces incorrect stats.*
* **Spark: catch input duplicates for SubqueryAlias.** [`#3548`](https://github.com/OpenLineage/OpenLineage/pull/3548) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Subquery alias no longer is duplicating the inputs.*
* **Spark: catch Java 17 add opens exception.** [`#3552`](https://github.com/OpenLineage/OpenLineage/pull/3552) [@mobuchowski](https://github.com/mobuchowski)
  *Fixes catching InaccessibleMethodException in Java 17 within SparkExtensionVisitor.*


## [1.29.0](https://github.com/OpenLineage/OpenLineage/compare/1.28.0...1.29.0) - 2025-02-24

### Added

* **Python: allow adding user-supplied tags facets from config** [`#3471`](https://github.com/OpenLineage/OpenLineage/pull/3471) [@leogodin217](https://github.com/leogodin217)
  *User-supplied tags will allow the client to inject new tags or override tags provided by the integrations for jobs and runs.*
* **Java: allow adding user-supplied tags facets from config** [`#3493`](https://github.com/OpenLineage/OpenLineage/pull/3493) [@mobuchowski](https://github.com/mobuchowski)
  *Enabled parsing tags from config in Java client and Spark conf.*

### Changed

* **Java: change async breaker timeout setting is not a real timeout.** [`#3487`](https://github.com/OpenLineage/OpenLineage/pull/3487) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Properly name case where TaskQueueCircuitBreaker allows a configurable blocking time after submitting a callable.*
* **Flink: enabled circuit breaker for Flink 2 integration.** [`#3503`](https://github.com/OpenLineage/OpenLineage/pull/3503) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Native Flink integration is now isolated within circuit breaker call.*

### Fixed

* **Spark: use all of the underlying classloaders to find META-INF/services resources.** [`#3483`](https://github.com/OpenLineage/OpenLineage/pull/3483) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *ServiceLoader should not fail to load OpenLineageExtensionProvider implementations in certain configurations.*
* **Flink: handle default null job manager address.** [`#3486`](https://github.com/OpenLineage/OpenLineage/pull/3486) [@MarquisC](https://github.com/MarquisC)
  *Null Flink Job Manager address will default to localhost*
* **dbt: handle tests on sources for structured logs option.** [`#3488`](https://github.com/OpenLineage/OpenLineage/pull/3488) [@MassyB](https://github.com/MassyB)
  *Handle case for tests on sources which don't have the attached_node defined in the manifest.*


## [1.28.0](https://github.com/OpenLineage/OpenLineage/compare/1.27.0...1.28.0) - 2025-02-06

### Added

* **Java: enable specifying custom SSL context** [`#3444`](https://github.com/OpenLineage/OpenLineage/pull/3444) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Enable providing configuration for SSL context within HTTP transport.*
* **Spark: make Spark nodes filtering configurable.** [`#3442`](https://github.com/OpenLineage/OpenLineage/pull/3442) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Spark integration filters OpenLineage events for specific plan node classes. This can be now extended with extra config entries: `allowedSparkNodes` and `deniedSparkNodes`. See [Spark Configuration documentation](https://openlineage.io/docs/integrations/spark/configuration/spark_conf) for more details.*
* **Java: add task queue based async circuit breaker.** [`#3437`](https://github.com/`OpenLineage/OpenLineage/pull/3437) [@aritrabandyo](https://github.com/aritrabandyo)
  *This circuit breaker that executes task on a queue backed threadpool, gives up tasks if the queue is full, and keeps track of rejected tasks.*
* **dbt: added initial support for Trino adapter** [`#3429`](https://github.com/OpenLineage/OpenLineage/pull/3429) [@whitleykeith](https://github.com/whitleykeith)
  *This allows Trino integration to emit proper events containing Trino datasets.*
* **Spark: increased coverage for Spark DML commands** [`#3430`](https://github.com/OpenLineage/OpenLineage/pull/3430) [@ssanthanam185](https://github.com/ssanthanam185)
  *Adds coverage for AlterTableRecoverPartitionsCommandVisitor, RefreshTableCommandVisitor, RepairTableCommandVisitor.*

### Changed

* **Spark: the OpenLineageSparkListener was refactored to have a public, single-argument constructor taking an instance of SparkConf.** [`#3425`](https://github.com/OpenLineage/OpenLineage/pull/3425) [@d-m-h](https://github.com/d-m-h)
  *This presents no functional change to the listener, however it will allow for improved initialisation of the listener in the future.*
* **Spark: Unsupported catalog exception should be less verbose.** [`#3435`](https://github.com/OpenLineage/OpenLineage/pull/3435) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *In case of unsupported classes, `warn` logs without a stacktrace should be produced.*
* **Spark: Directly expose the LogicalPlan and SparkPlan objects inside OpenLineageContext.** [`#3443`](https://github.com/OpenLineage/OpenLineage/pull/3443) [@d-m-h](https://github.com/d-m-h)
  *This is an initial refactor to a larger code base change that will see the removal of direct access of the QueryExecution object. It has no functional change on the way the integration behaves.*

### Fixed

* **Spark: improve column lineage by including inputs within `COMPLETE` events.** [`#3434`](https://github.com/OpenLineage/OpenLineage/pull/3434) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Send input datasets in `COMPLETE` events while making sure version facet is attached on `START` only.
* **dbt: ParentRunFacet is now correctly attached when using structured logs option.** [`#3432`](https://github.com/OpenLineage/OpenLineage/pull/3432) [@MassyB](https://github.com/MassyB)
  *Fixes incorrect structure of ParentRunFacet.*

## [1.27.0](https://github.com/OpenLineage/OpenLineage/compare/1.26.0...1.27.0) - 2025-01-20

### Added

* **Flink: Experimental version for flink native lineage listener.** [`#3099`](https://github.com/OpenLineage/OpenLineage/pull/3099) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *New flink listener to extract lineage through native Flink interfaces. Supports Flink SQL. Requires Flink 2.0.*
* **dbt: add support for consuming dbt structured logs for test and build commands .** [`#3362`](https://github.com/OpenLineage/OpenLineage/pull/3362) [@MassyB](https://github.com/MassyB)
  *New option for dbt integration now can handle test and build commands too.*
* **Spark: allow attaching custom facets to RDDExecContext events.** [`#3379`](https://github.com/OpenLineage/OpenLineage/pull/3379) [@ssanthanam185](https://github.com/ssanthanam185)
  *Events emitted from RDDExecutionContext now include custom facets that get loaded as part of InternalHandlerFactory.*
* **spec: add DatasetTypeDatasetFacet.** [`#3390`](https://github.com/OpenLineage/OpenLineage/pull/3390) [@ssanthanam185](https://github.com/ssanthanam185)
  *Events emitted from RDDExecutionContext now include custom facets that get loaded as part of InternalHandlerFactory.*

### Changed

* **Python: allow adding additionalProperties to Python facets** [`#3391`](https://github.com/OpenLineage/OpenLineage/pull/3391) [@JDarDagran](https://github.com/JDarDagran)
  *Adds `with_additonal_properties` method that allows to create modified instance of facet with additional properties.*
* **Spark: allow attaching custom facets to RDDExecContext events.** [`#3379`](https://github.com/OpenLineage/OpenLineage/pull/3379) [@ssanthanam185](https://github.com/ssanthanam185)
  *Events emitted from RDDExecutionContext now include custom facets that get loaded as part of InternalHandlerFactory.*
* **Spark: SerializedFromObject events aren't filtered for not-delta plans.** [`#3403`](https://github.com/OpenLineage/OpenLineage/pull/3403) [@ssanthanam185](https://github.com/ssanthanam185)
  *Those events shouldn't be filtered outside Databricks/Delta ecosystem.*

### Fixed
* **Spark: fixed ClassLoader handling for OpenLineageExtensionProvider.** [`#3368`](https://github.com/OpenLineage/OpenLineage/pull/3368) [@ddebowczyk92](https://github.com/ddebowczyk92)
  *Fixes ClassNotFoundException issue when using the openlineage-spark integration alongside a Spark connector that implements the spark-extension-interfaces due to class loader conflicts.*
* **SQL: add minimal support for Snowflake LATERAL.** [`#3368`](https://github.com/OpenLineage/OpenLineage/pull/3368) [@cisenbe](https://github.com/cisenbe)
  *SQL parser won't error on Snowflake's LATERAL keyword.*
* **dbt: handle errors in parse_assertions** [`#3311`](https://github.com/OpenLineage/OpenLineage/pull/3311) [@dsaxton-1password](https://github.com/dsaxton-1password)
  *dbt integration won't fail when looking at tests on seeds.*
* **Spark: fix infinite loop in RDD flatten & perf optimization.** [`#3379`](https://github.com/OpenLineage/OpenLineage/pull/3379) [@ssanthanam185](https://github.com/ssanthanam185)
  *Spark integration now correctly handles complex jobs that have cycles and nested RDD trees.*
* **Python: FileTransport now correctly attaches `json` file extension.** [`#3404`](https://github.com/OpenLineage/OpenLineage/pull/3404) [@kacpermuda](https://github.com/kacpermuda)
  *When append=False, the json file extension wasn't properly added before.*


## [1.26.0](https://github.com/OpenLineage/OpenLineage/compare/1.25.0...1.26.0) - 2024-12-20

### Added

* **dbt: Consume dbt structured logs and report progress in real time.** [`#3314`](https://github.com/OpenLineage/OpenLineage/pull/3314) [@MassyB](https://github.com/MassyB)
  *If --consume-structured-logs flag is set, dbt integration will consume dbt structured logs and report execution progress in real time.*
* **Java: Add `transform` transport to allow event modification.** [`#3301`](https://github.com/OpenLineage/OpenLineage/pull/3301) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *New transport type allows to modify the event based on the specified transformer class.*
* **Java: Parallel event emitting for composite transport.** [`#3305`](https://github.com/OpenLineage/OpenLineage/pull/3240)[`#3305`] [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Emit events in parallel for composite transport. Running in parallel is a default behaviour `continueOnFailure` set to `true`. Default value of `continueOnFailure` got changed from `false` to `true`.*
* **Spark: Collect `ScanReport` and `CommitReport` in OpenLineage events when dealing with Iceberg tables.** [`#3256`](https://github.com/OpenLineage/OpenLineage/pull/3256) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Collects additional Iceberg metrics for datasets read or written through the library. Visit `Dataset Metrics` docs for more details.*
* **dbt: add support for duckdb adapter** [`#3280`](https://github.com/OpenLineage/OpenLineage/pull/3280) [@mobuchowski](https://github.com/mobuchowski)
  *Adds support for duckdb adapter for dbt integration.*

### Changed

* **Spark: Add `DatasetFactory` to support `Dataset` creation.** [`#3207`](https://github.com/OpenLineage/OpenLineage/pull/3207) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *Adds `DatasetFactory` to support `Dataset` creation. This class is used to create `Dataset` instances for `DatasetFactory`.*

### Fixed

* **Spark: fix inconsistent dataset naming** [`#3285`](https://github.com/OpenLineage/OpenLineage/pull/3285) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
  *GCS path now has correctly stripped leading slash*

## [1.25.0](https://github.com/OpenLineage/OpenLineage/compare/1.24.2...1.25.0) - 2024-11-25

### Added
* **Dbt: Add support for Column-Level Lineage in dbt integration.** [`#3264`](https://github.com/OpenLineage/OpenLineage/pull/3264) [@mayurmadnani](https://github.com/mayurmadnani)
    *Dbt integration now uses SQL parser to add information about collected column-level lineage.*
* **Spark: Add input and output statistics about datasets read and written.** [`#3240`](https://github.com/OpenLineage/OpenLineage/pull/3240)[`#3263`](https://github.com/OpenLineage/OpenLineage/pull/3263) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *Fix issues related to existing output statistics collection mechanism and fetch input statistics. Output statistics contain now amount of files written, bytes size as well as records written. Input statistics contain bytes size and number of files read, while record count is collected only for DataSourceV2 sources.*
* **Introduced InputStatisticsInputDatasetFacet** [`#3238`](https://github.com/OpenLineage/OpenLineage/pull/3238) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extend spec with a new facet InputStatisticsInputDatasetFacet modelled after a similar OutputStatisticsOutputDatasetFacet to contain statistics about input dataset read by a job.*

### Changed
* **Spark: Exclude META-INF/\*TransportBuilder from Spark Extension Interfaces** [`#3244`](https://github.com/OpenLineage/OpenLineage/pull/3244) [@tnazarew](https://github.com/tnazarew)
    *Excludes META-INF/\*TransportBuilder to avoid version conflicts*
* **Spark: enables building input/output facets through `DatasetFactory`** [`#3207`](https://github.com/OpenLineage/OpenLineage/pull/3207) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds extra capabilities into `DatasetFactory` class, marks some public developers' API methods as deprecated.*

### Fixed

* **dbt: fix compatibility with dbt v1.8** [`#3228`](https://github.com/OpenLineage/OpenLineage/pull/3228) [@NJA010](https://github.com/NJA010)
    *dbt integration now takes into account modified `test_metadata` field*
* **Spark: enabled Delta 3.x version compatibility** [`#3253`](https://github.com/OpenLineage/OpenLineage/pull/3253) [@Jorricks](https://github.com/Jorricks)  
    *Take into account modified initialSnapshot name*

## [1.24.2](https://github.com/OpenLineage/OpenLineage/compare/1.23.0...1.24.2) - 2024-11-05

### Added
* **Spark: Add Dataproc run facet to include jobType property** [`#3167`](https://github.com/OpenLineage/OpenLineage/pull/3167) [@codelixir](https://github.com/codelixir)  
    *Updates the GCP Dataproc run facet to include jobType property*
* **Add EnvironmentVariablesRunFacet to core spec** [`#3186`](https://github.com/OpenLineage/OpenLineage/pull/3186) [@JDarDagran](https://github.com/JDarDagran)  
    *Use EnvironmentVariablesRunFacet in Python client*
* **Add assertions for format in test events** [`#3221`](https://github.com/OpenLineage/OpenLineage/pull/3221) [@JDarDagran](https://github.com/JDarDagran)
* **Spark: Add integration tests for EMR** [`#3142`](https://github.com/OpenLineage/OpenLineage/pull/3142) [@arturowczarek](https://github.com/arturowczarek)  
    *Spark integration has integration tests for EMR*

### Changed
* **Move Kinesis to separate module, migrate HTTP transport to httpclient5** [`#3205`](https://github.com/OpenLineage/OpenLineage/pull/3205) [@mobuchowski](https://github.com/mobuchowski)  
    *Moves Kinesis integration to a separate module and updates HTTP transport to use HttpClient 5.x*
* **Docs: Upgrade docusaurus to 3.6** [`#3219`](https://github.com/OpenLineage/OpenLineage/pull/3219) [@arturowczarek](https://github.com/arturowczarek)
* **Spark: Limit the Seq size in RddPathUtils::extract()** [`#3148`](https://github.com/OpenLineage/OpenLineage/pull/3148) [@codelixir](https://github.com/codelixir)  
    *Adds flag to limit the logs in RddPathUtils::extract() to avoid OutOfMemoryError for large jobs*

### Fixed
* **Docs: Fix outdated Spark-related docs** [`#3215`](https://github.com/OpenLineage/OpenLineage/pull/3215) [@mobuchowski](https://github.com/mobuchowski)
* **Fix docusaurus-mdx-checker errors** [`#3217`](https://github.com/OpenLineage/OpenLineage/pull/3217) [@arturowczarek](https://github.com/arturowczarek)
* **[Integration/dbt] Parse dbt source tests** [`#3208`](https://github.com/OpenLineage/OpenLineage/pull/3208) [@MassyB](https://github.com/MassyB)  
    *Fix: Consider dbt sources when looking for test results*
* **Avoid tests in configurable test** [`#3141`](https://github.com/OpenLineage/OpenLineage/pull/3141) [@pawel-leszczynski](https://github.com/pawel-leszczynski)


## [1.23.0](https://github.com/OpenLineage/OpenLineage/compare/1.22.0...1.23.0) - 2024-10-04

### Added
* **Java: added CompositeTransport** [`#3039`](https://github.com/OpenLineage/OpenLineage/pull/3039) [@JDarDagran](https://github.com/JDarDagran)   
    *This allows user to specify multiple targets to which OpenLineage events will be emitted.*
* **Spark extension interfaces: support table extended sources** [`#3062`](https://github.com/OpenLineage/OpenLineage/pull/3062) [@Imbruced](https://github.com/Imbruced)  
    *Interfaces are now able to extract lineage from Table interface, not only RelationProvider.*
* **Java: added GCP Dataplex transport** [`#3043`](https://github.com/OpenLineage/OpenLineage/pull/3043) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *Dataplex transport is now available as a separate Maven package for users that want to send OL events to GCP Dataplex*
* **Java: added Google Cloud Storage transport** [`#3077`](https://github.com/OpenLineage/OpenLineage/pull/3077) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *GCS transport is now available as a separate Maven package for users that want to send OL events to Google Cloud Storage*
* **Java: added S3 transport** [`#3129`](https://github.com/OpenLineage/OpenLineage/pull/3129) [@arturowczarek](https://github.com/arturowczarek)  
    *S3 transport is now available as a separate Maven package for users that want to send OL events to S3*
* **Java: add option to configure client via environment variables ** [`#3094`](https://github.com/OpenLineage/OpenLineage/pull/3094) [@JDarDagran](https://github.com/JDarDagran)  
    *Specified variables are now autotranslated to configuration values.*
* **Python: add option to configure client via environment variables ** [`#3114`](https://github.com/OpenLineage/OpenLineage/pull/3114) [@JDarDagran](https://github.com/JDarDagran)  
    *Specified variables are now autotranslated to configuration values.*
* **Python: add option to add custom headers in HTTP transport ** [`#3116`](https://github.com/OpenLineage/OpenLineage/pull/3116) [@JDarDagran](https://github.com/JDarDagran)  
    *Allows user to add custom headers, for example for auth purposes.*
* **Column level lineage: add full dataset dependencies ** [`#3097`](https://github.com/OpenLineage/OpenLineage/pull/3097) [`#3098`](https://github.com/OpenLineage/OpenLineage/pull/3098) [@arturowczarek](https://github.com/arturowczarek)  
    *Now, if datasetLineageEnabled is enabled, and when column level lineage depends on the whole dataset, it does add dataset dependency instead of listing all the column fields in that dataset.*
* **Java: OpenLineageClient and Transports are now AutoCloseable** [`#3122`](https://github.com/OpenLineage/OpenLineage/pull/3122) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *This prevents a number of issues that might be caused by not closing underlying transports*

### Fixed
* **Python Facet generator does not validate optional arguments** [`#3054`](https://github.com/OpenLineage/OpenLineage/pull/3054) [@JDarDagran](https://github.com/JDarDagran)  
    *This fixes issue where NominalTimeRunFacet Facet breaks when nominalEndTime is None*
* **SQL: report only actually used tables from CTEs, rather than all** [`#2962`](https://github.com/OpenLineage/OpenLineage/pull/2962) [@Imbruced](https://github.com/Imbruced)  
    *With this change, if SQL specified CTE, but does not use it in final query, the lineage won't be falsely reported*
* **Fluentd: Enhancing plugin's capabilities** [`#3068`](https://github.com/OpenLineage/OpenLineage/pull/3068) [@jonathanlbt1](https://github.com/jonathanlbt1)  
    *This change enhances performance and docs of fluentd proxy plugin.*
* **SQL: fix parser to point to origin table instead of CTEs** [`#3107`](https://github.com/OpenLineage/OpenLineage/pull/3107) [@Imbruced](https://github.com/Imbruced)  
    *For some complex CTEs, parser emitted CTE as a target table instead of original table. This is now fixed.*
* **Spark: column lineage correctly produces for merge into command** [`#3095`](https://github.com/OpenLineage/OpenLineage/pull/3095) [@Imbruced](https://github.com/Imbruced)  
    *Now OL produces CLL correctly for the potential view in the middle.*

## [1.22.0](https://github.com/OpenLineage/OpenLineage/compare/1.21.1...1.22.0) - 2024-09-05

### Added
* **SQL: add support for `USE` statement with different syntaxes** [`#2944`](https://github.com/OpenLineage/OpenLineage/pull/2944) [@kacpermuda](https://github.com/kacpermuda)  
    *Adjusts our Context so that it can use the new support for this statement in the parser and pass it to a number of queries.*
* **Spark: add script to build Spark dependencies** [`#3044`](https://github.com/OpenLineage/OpenLineage/pull/3044) [@arturowczarek](https://github.com/arturowczarek)  
    *Adds a script to rebuild dependencies automatically following releases.*
* **Website: versionable docs** [`#3007`](https://github.com/OpenLineage/OpenLineage/pull/3007) [`#3023`](https://github.com/OpenLineage/OpenLineage/pull/3023) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a GitHub action that creates a new Docusaurus version on a tag push, verifiable using the openlineage-site repo. Implements a monorepo approach in a new `website` directory.*

### Fixed
* **SQL: add support for `SingleQuotedString` in `Identifier()`** [`#3035`](https://github.com/OpenLineage/OpenLineage/pull/3035) [@kacpermuda](https://github.com/kacpermuda)  
    *Single quoted strings were being treated differently than strings with no quotes, double quotes, or backticks.*
* **SQL: support `IDENTIFIER` function instead of treating it like table name** [`#2999`](https://github.com/OpenLineage/OpenLineage/pull/2999) [@kacpermuda](https://github.com/kacpermuda)  
    *Adds support for this identifier in SELECT, MERGE, UPDATE, and DELETE statements. For now, only static identifiers are supported. When a variable is used, this table is removed from lineage to avoid emitting incorrect lineage.*
* **Spark: fix issue with only one table in inputs from SQL query while reading from JDBC** [`#2918`](https://github.com/OpenLineage/OpenLineage/pull/2918) [@Imbruced](https://github.com/Imbruced)  
    *Events created did not contain the correct input table when the query contained multiple tables.*
* **Spark: fix AWS Glue jobs naming for RDD events** [`#3020`](https://github.com/OpenLineage/OpenLineage/pull/3020) [@arturowczarek](https://github.com/arturowczarek)  
    *The naming for RDD jobs now uses the same code as SQL and Application events.*

## [1.21.1](https://github.com/OpenLineage/OpenLineage/compare/1.20.5...1.21.1) - 2024-08-29

### Added
* **Spec: add GCP Dataproc facet** [`#2987`](https://github.com/OpenLineage/OpenLineage/pull/2987) [@tnazarew](https://github.com/tnazarew)  
    *Registers the Google Cloud Platform Dataproc run facet.*

### Fixed
* **Airflow: update SQL integration code to work with latest sqlparser-rs main** [`#2983`](https://github.com/OpenLineage/OpenLineage/pull/2983) [@kacpermuda](https://github.com/kacpermuda)  
    *Adjusts the SQL integration after our sqlparser-rs fork has been updated to the latest main.*
* **Spark: fix AWS Glue jobs naming for SQL events** [`#3001`](https://github.com/OpenLineage/OpenLineage/pull/3001) [@arturowczarek](https://github.com/arturowczarek)  
    *SQL events now properly use the names of the jobs retrieved from AWS Glue.*
* **Spark: fix issue with column lineage when using delta merge into command** [`#2986`](https://github.com/OpenLineage/OpenLineage/pull/2986) [@Imbruced](https://github.com/Imbruced)  
    *A view instance of a node is now included when gathering data sources for input columns.*
* **Spark: minor Spark filters refactor** [`#2990`](https://github.com/OpenLineage/OpenLineage/pull/2990) [@arturowczarek](https://github.com/arturowczarek)  
    *Fixes a number of minor issues.*
* **Spark: Iceberg tables in AWS Glue have slashes instead of dots in symlinks** [`#2984`](https://github.com/OpenLineage/OpenLineage/pull/2984) [@arturowczarek](https://github.com/arturowczarek)  
    *They should use slashes and the prefix `table/`.*
* **Spark: lineage for Iceberg datasets that are present outside of Spark's catalog is now present** [`#2937`](https://github.com/OpenLineage/OpenLineage/pull/2937) [@d-m-h](https://github.com/d-m-h)
    *Previously, reading Iceberg datasets outside the configured Spark catalog prevented the datasets from being present in the `inputs` property of the `RunEvent`.*

## [1.20.5](https://github.com/OpenLineage/OpenLineage/compare/1.19.0...1.20.5) - 2024-08-23

### Added
* **Python: add `CompositeTransport`** [`#2925`](https://github.com/OpenLineage/OpenLineage/pull/2925) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds a `CompositeTransport` that can accept other transport configs to instantiate transports and use them to emit events.*
* **Spark: compile & test Spark integration on Java 17** [`#2828`](https://github.com/OpenLineage/OpenLineage/pull/2828) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *The Spark integration is always compiled with Java 17, while tests are running on both Java 8 and Java 17 according to the configuration.*
* **Spark: support preview release of Spark 4.0** [`#2854`](https://github.com/OpenLineage/OpenLineage/pull/2854) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Includes the Spark 4.0 preview release in the integration tests.*
* **Spark: add handling for `Window`** [`#2901`](https://github.com/OpenLineage/OpenLineage/pull/2901) [@tnazarew](https://github.com/tnazarew)  
    *Adds handling for `Window`-type nodes of a logical plan.*
* **Spark: extract and send events with raw SQL from Spark** [`#2913`](https://github.com/OpenLineage/OpenLineage/pull/2913) [@Imbruced](https://github.com/Imbruced)  
    *Adds a parser that traverses `QueryExecution` to get the SQL query used from the SQL field with a BFS algorithm.*
* **Spark: support Mongostream source** [`#2887`](https://github.com/OpenLineage/OpenLineage/pull/2887) [@Imbruced](https://github.com/Imbruced)  
    *Adds a Mongo streaming visitor and tests.*
* **Spark: new mechanism for disabling facets** [`#2912`](https://github.com/OpenLineage/OpenLineage/pull/2912) [@arturowczarek](https://github.com/arturowczarek)  
    *The mechanism makes `FacetConfig` accept the disabled flag for any facet instead of passing them as a list.*
* **Spark: support Kinesis source** [`#2906`](https://github.com/OpenLineage/OpenLineage/pull/2906) [@Imbruced](https://github.com/Imbruced)  
    *Adds a Kinesis class handler in the streaming source builder.*
* **Spark: extract `DatasetIdentifier` from extension `LineageNode`** [`#2900`](https://github.com/OpenLineage/OpenLineage/pull/2900) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *Adds support for cases in which `LogicalRelation` has a grandChild node that implements the `LineageRelation` interface.*
* **Spark: extract Dataset from underlying `BaseRelation`** [`#2893`](https://github.com/OpenLineage/OpenLineage/pull/2893) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *`DatasetIdentifier` is now extracted from the underlying node of `LogicalRelation`.*
* **Spark: add descriptions and Marquez UI to Docker Compose file** [`#2889`](https://github.com/OpenLineage/OpenLineage/pull/2889) [@jonathanlbt1](https://github.com/jonathanlbt1)  
    *Adds the `marquez-web` service to docker-compose.yml.*

### Fixed
* **Proxy: bug fixed on error messages descriptions** [`#2880`](https://github.com/OpenLineage/OpenLineage/pull/2880) [@jonathanlbt1](https://github.com/jonathanlbt1)  
    *Improves error logging.*
* **Proxy: update Docker image for Fluentd 1.17** [`#2877`](https://github.com/OpenLineage/OpenLineage/pull/2877) [@jonathanlbt1](https://github.com/jonathanlbt1)  
    *Upgrades the Fluentd version.*
* **Spark: fix issue with Kafka source when saving with `for each` batch method** [`#2868`](https://github.com/OpenLineage/OpenLineage/pull/2868) [@imbruced](https://github.com/Imbruced)  
    *Fixes an issue when Spark is in streaming mode and input for Kafka was not present in the event.*
* **Spark: properly set ARN in namespace for Iceberg Glue symlinks** [`#2943`](https://github.com/OpenLineage/OpenLineage/pull/2943) [@arturowczarek](https://github.com/arturowczarek)  
    *Makes `IcebergHandler` support Glue catalog tables and create the symlink using the code from `PathUtils`.*
* **Spark: accept any provider for AWS Glue storage format** [`#2917`](https://github.com/OpenLineage/OpenLineage/pull/2917) [@arturowczarek](https://github.com/arturowczarek)  
    *Makes the AWS Glue ARN generating method accept every format (including Parquet), not only Hive SerDe.*
* **Spark: return valid JSON for failed logical plan serialization** [`#2892`](https://github.com/OpenLineage/OpenLineage/pull/2892) [@arturowczarek](https://github.com/arturowczarek)  
    *The `LogicalPlanSerializer` now returns `<failed-to-serialize-logical-plan>` for failed serialization instead of an empty string.*
* **Spark: extract legacy column lineage visitors loader** [`#2883`](https://github.com/OpenLineage/OpenLineage/pull/2883) [@arturowczarek](https://github.com/arturowczarek)  
    *Refactors `CustomCollectorsUtils` for improved readability.*
* **Spark: add Kafka input source when writing in `foreach` batch mode** [`#2868`](https://github.com/OpenLineage/OpenLineage/pull/2868) [@Imbruced](https://github.com/Imbruced)  
    *Fixes a bug keeping Kafka input sources from being produced.*
* **Spark: extract `DatasetIdentifier` from `SaveIntoDataSourceCommandVisitor` options** [`#2934`](https://github.com/OpenLineage/OpenLineage/pull/2934) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *Extracts `DatasetIdentifier` from command's options instead of relying on `p.createRelation(sqlContext, command.options())`, which is a heavy operation for `JdbcRelationProvider`.*

## [1.19.0](https://github.com/OpenLineage/OpenLineage/compare/1.18.0...1.19.0) - 2024-07-22

### Added
* **Airflow: add `log_url` to `AirflowRunFacet`** [`#2852`](https://github.com/OpenLineage/OpenLineage/pull/2852) [@dolfinus](https://github.com/dolfinus)  
    *Adds taskinstance's `log_url` field to `AirflowRunFacet`*
* **Spark: add handling for `Generate`** [`#2856`](https://github.com/OpenLineage/OpenLineage/pull/2856) [@tnazarew](https://github.com/tnazarew)  
    *Adds handling for `Generate`-type nodes of a logical plan (e.g., explode operations).*
* **Java: add `DerbyJdbcExtractor`** [`#2869`](https://github.com/OpenLineage/OpenLineage/pull/2869) [@dolfinus](https://github.com/dolfinus)  
    *Adds `JdbcExtractor` implementation for Derby database. As this is a file-based DBMS, its Dataset namespace is `file` and name is an absolute path to a database file.*
* **Spark: verify bytecode version of the built jar** [`#2859`](https://github.com/OpenLineage/OpenLineage/pull/2859) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extends the `JarVerifier` plugin to ensure all compiled classes have a bytecode version of Java 8 or lower.*
* **Spark: add Kafka streaming source support** [`#2851`](https://github.com/OpenLineage/OpenLineage/pull/2851) [@d-m-h](https://github.com/d-m-h) [@imbruced](https://github.com/Imbruced)  
    *Adds support for Kafka streaming sources to Kafka streaming sinks. Inputs and outputs are now included in lineage events.*

### Fixed
* **Airflow: replace datetime.now with airflow.utils.timezone.utcnow** [`#2865`](https://github.com/OpenLineage/OpenLineage/pull/2865) [@kacpermuda](https://github.com/kacpermuda)  
    *Fixes missing timezone information in task FAIL events*
* **Spark: remove shaded dependency in `ColumnLevelLineageBuilder`** [`#2850`](https://github.com/OpenLineage/OpenLineage/pull/2850) [@tnazarew](https://github.com/tnazarew)  
    *Removes the shaded `Streams` dependency in `ColumnLevelLineageBuilder` causing a `ClassNotFoundException`.*
* **Spark: make Delta dataset symlink consistent with non-Delta tables** [`#2863`](https://github.com/OpenLineage/OpenLineage/pull/2863) [@dolfinus](https://github.com/dolfinus)  
    *Makes dataset symlinks for Delta and non-Delta tables consistent.*
* **Spark: use Table's properties during column-level lineage construction** [`#2855`](https://github.com/OpenLineage/OpenLineage/pull/2855) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *Fixes `PlanUtils3` so Dataset identifier information based on a Table's properties is also retrieved during the construction of column-level lineage.*
* **Spark: extract job name creation to providers** [`#2861`](https://github.com/OpenLineage/OpenLineage/pull/2861) [@arturowczarek](https://github.com/arturowczarek)  
    *The integration now detects if the `spark.app.name` was autogenerated by Glue and uses the Glue job name in such cases. Also, each job name provisioning strategy is now extracted to a separate provider.*

## [1.18.0](https://github.com/OpenLineage/OpenLineage/compare/1.17.1...1.18.0) - 2024-07-11
### Added
* **Spark: configurable integration test** [`#2755`](https://github.com/OpenLineage/OpenLineage/pull/2755) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Provides command line tool capable of running Spark integration tests that can be created without Java.*
* **Spark: OpenLineage Spark extension interfaces without runtime dependency hell** [`#2809`](https://github.com/OpenLineage/OpenLineage/pull/2809) [`#2837`](https://github.com/OpenLineage/OpenLineage/pull/2837) [@ddebowczyk92](https://github.com/ddebowczyk92)  
    *New Spark extension interfaces without runtime dependency hell. Includes a test to verify the integration is working properly.*
* **Spark: support latest versions 3.4.3 and 3.5.1.** [`#2743`](https://github.com/OpenLineage/OpenLineage/pull/2743) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Upgrades CI workflows to run tests against latest Spark versions: 3.4.2 -> 3.4.3 and 3.5.0 -> 3.5.1.*
* **Spark: add extraction of the masking property in column-level lineage** [`#2789`](https://github.com/OpenLineage/OpenLineage/pull/2789) [@tnazarew](https://github.com/tnazarew)  
    *Adds extraction of the masking property during collection of dependencies for `ColumnLineageDatasetFacet` creation.*
* **Spark: collect table name from `InsertIntoHadoopFsRelationCommand`** [`#2794`](https://github.com/OpenLineage/OpenLineage/pull/2794) [@dolfinus](https://github.com/dolfinus)  
    *Collects a table name for `INSERT INTO` command for tables created with `USING $fileFormat` syntax, like `USING orc`.*
* **Spark, Flink: add `PostgresJdbcExtractor`** [`#2806`](https://github.com/OpenLineage/OpenLineage/pull/2806) [@dolfinus](https://github.com/dolfinus)  
    *Adds the default `5432` port to Postgres namespaces.*
* **Spark, Flink: add `TeradataJdbcExtractor`** [`#2826`](https://github.com/OpenLineage/OpenLineage/pull/2826) [@dolfinus](https://github.com/dolfinus)  
    *Converts JDBC URLs like `jdbc:teradata/host/DBS_PORT=1024,DATABASE=somedb` to datasets with namespace `teradata://host:1024` and name `somedb.table`.*
* **Spark, Flink: add `MySqlJdbcExtractor`** [`#2825`](https://github.com/OpenLineage/OpenLineage/pull/2825) [@dolfinus](https://github.com/dolfinus)  
    *Handles different formats of MySQL JDBC URL, and produces datasets with consistent namespaces, like `mysql://host:port`.*
* **Spark, Flink: add `OracleJdbcExtractor`** [`#2824`](https://github.com/OpenLineage/OpenLineage/pull/2824) [@dolfinus](https://github.com/dolfinus)  
    *Handles simple Oracle JDBC URLs, like `oracle:thin:@//host:port/serviceName` and `oracle:thin@host:port:sid`, and converts each to a dataset with namespace `oracle://host:port` and name `sid.schema.table` or `serviceName.schema.table`.*
* **Spark: configurable test with Docker image provided** [`#2822`](https://github.com/OpenLineage/OpenLineage/pull/2822) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extends the configurable integration test feature to enable getting the Docker image name as a name.*
* **Spark: Support Iceberg 1.4 on Spark 3.5.1** [`#2838`](https://github.com/OpenLineage/OpenLineage/pull/2838) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Include Iceberg support for Spark 3.5. Fix column level lineage facet for `UNION` queries.*
* **Spec: add example for change in `#2756`** [`#2801`](https://github.com/OpenLineage/OpenLineage/pull/2801) [@Sheeri](https://github.com/Sheeri)  
    *Updates the `customLineage` facet test for the new syntax created in `#2756`.*

### Changed
* **Spark: fallback to `spark.sql.warehouse.dir` as table namespace** [`#2767`](https://github.com/OpenLineage/OpenLineage/pull/2767) [@dolfinus](https://github.com/dolfinus)  
    *In cases when a metastore is not used, falls back to `spark.sql.warehouse.dir` or `hive.metastore.warehouse.dir` as table namespace, instead of duplicating the table's location.*

### Fixed
* **Java: handle dashes in hostname for `JdbcExtractors`** [`#2830`](https://github.com/OpenLineage/OpenLineage/pull/2830) [@dolfinus](https://github.com/dolfinus)  
    *Proper handling of dashes in JDBC URL hosts.*
* **Spark: fix Glue symlinks formatting bug** [`#2807`](https://github.com/OpenLineage/OpenLineage/pull/2807) [@Akash2351](https://github.com/Akash2351)  
    *Fixes Glue symlinks with config parsing for Glue `catalogid`.*
* **Spark, Flink: fix DBFS namespace format** [`#2800`](https://github.com/OpenLineage/OpenLineage/pull/2800) [@dolfinus](https://github.com/dolfinus)  
    *Fixes the DBFS namespace format.*
* **Spark: fix Glue naming format** [`#2766`](https://github.com/OpenLineage/OpenLineage/pull/2766) [@dolfinus](https://github.com/dolfinus)  
    *Changes the AWS Glue namespace to match Glue ARN documentation.*
* **Spark: fix Iceberg dataset location** [`#2797`](https://github.com/OpenLineage/OpenLineage/pull/2797) [@dolfinus](https://github.com/dolfinus)  
    *Fixes Iceberg dataset namespace: instead of `file:/some/path/database.table` uses `file:/some/path/database/table`. For dataset TABLE symlink, uses warehouse location instead of database location.*
* **Spark: fix NPE and incorrect comment** [`#2827`](https://github.com/OpenLineage/OpenLineage/pull/2827) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes an error caused by a recent upgrade of Spark versions that did not break existing tests.*
* **Spark: convert scheme and authority to lowercase in `JdbcLocation`** [`#2831`](https://github.com/OpenLineage/OpenLineage/pull/2831) [@dolfinus](https://github.com/dolfinus)  
    *Converts valid JDBC URL scheme and authority to lowercase, leaving intact instance/database name, as different databases have different default case and case-sensitivity rules.*

## [1.17.1](https://github.com/OpenLineage/OpenLineage/compare/1.16.0...1.17.1) - 2024-06-21
### Added
* **Java: dataset namespace resolver feature** [`#2720`](https://github.com/OpenLineage/OpenLineage/pull/2720) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a dataset namespace resolving mechanism that resolves dataset namespaces based on the resolvers configured. The core mechanism is implemented in openlineage-java and can be used within the Flink and Spark integrations.*
* **Spark: add transformation extraction** [`#2758`](https://github.com/OpenLineage/OpenLineage/pull/2758) [@tnazarew](https://github.com/tnazarew)  
    *Adds a transformation type extraction mechanism.*
* **Spark: add GCP run and job facets** [`#2643`](https://github.com/OpenLineage/OpenLineage/pull/2643) [@codelixir](https://github.com/codelixir)  
    *Adds `GCPRunFacetBuilder` and `GCPJobFacetBuilder` to report additional facets when running on Google Cloud Platform.*
* **Spark: improve namespace format for SQLServer** [`#2773`](https://github.com/OpenLineage/OpenLineage/pull/2773) [@dolfinus](https://github.com/dolfinus)  
    *Improves the namespace format for SQLServer.*
* **Spark: verify jar content after build** [`#2698`](https://github.com/OpenLineage/OpenLineage/pull/2698) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a tool to verify `shadowJar` content and prevent reported issues. These are hard to prevent currently and require manual verification of manually unpacked jar content.*
* **Spec: add transformation type info** [`#2756`](https://github.com/OpenLineage/OpenLineage/pull/2756) [@tnazarew](https://github.com/tnazarew)  
    *Adds information about the transformation type in `ColumnLineageDatasetFacet`. `transformationType` and `transformationDescription` are marked as deprecated.*
* **Spec: implementing facet registry (following #2161)** [`#2729`](https://github.com/OpenLineage/OpenLineage/pull/2729) [@harels](https://github.com/harels)  
    *Introduces the foundations of the new facet Registry into the repo.*
* **Spec: register GCP common job facet** [`#2740`](https://github.com/OpenLineage/OpenLineage/pull/2740) [@ngorchakova](https://github.com/ngorchakova)  
    *Registers the GCP job facet that contains common attributes that will improve the way lineage is parsed and displayed by the GCP platform. Based on the [proposal](https://github.com/OpenLineage/OpenLineage/pull/2228/files), GCP Lineage would like to define facets that are expected from integrations. The list of support facets is not final and will be extended further by next PR.*

### Removed
* **Java: remove deprecated `localServerId` option from Kafka config** [`#2738`](https://github.com/OpenLineage/OpenLineage/pull/2738) [@dolfinus](https://github.com/dolfinus)  
    *Removes `localServerId` from Kafka config, deprecated since 1.13.0.*
* **Java: remove deprecated `Transport.emit(String)`** [`#2737`](https://github.com/OpenLineage/OpenLineage/pull/2737) [@dolfinus](https://github.com/dolfinus)  
    *Removes `Transport.emit(String)` support, deprecated since 1.13.0.*
* **Spark: remove `spark-interfaces-scala` module** [`#2781`](https://github.com/OpenLineage/OpenLineage/pull/2781)[@ddebowczyk92](https://github.com/ddebowczyk92)  
    *Replaces the existing `spark-interfaces-scala` interfaces with new ones decoupled from the Scala binary version. Allows for improved integration in environments where one cannot guarantee the same version of `openlineage-java`.*

### Changed
* **Spark: add log info when emitting lineage from Spark (following #2650)** [`#2769`](https://github.com/OpenLineage/OpenLineage/pull/2769) [@algorithmy1](https://github.com/algorithmy1)  
    *Enhances logging.*

### Fixed
* **Flink: use `namespace.name` as Avro complex field type** [`#2763`](https://github.com/OpenLineage/OpenLineage/pull/2763) [@dolfinus](https://github.com/dolfinus)  
    *`namespace.name` is now used as Avro `"type"` of complex fields (record, enum, fixed).*
* **Java: repair empty dataset name** [`#2776`](https://github.com/OpenLineage/OpenLineage/pull/2776) [@kacpermuda](https://github.com/kacpermuda)  
    *The dataset name should not be empty.*
* **Spark: fix events emitted for `drop table` for Spark 3.4 and above** [`#2745`](https://github.com/OpenLineage/OpenLineage/pull/2745) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)[@savannavalgi](https://github.com/savannavalgi)  
    *Includes dataset being dropped within the event, as it used to be prior to Spark 3.4.*
* **Spark, Flink: fix S3 dataset names** [`#2782`](https://github.com/OpenLineage/OpenLineage/pull/2782) [@dolfinus](https://github.com/dolfinus)  
    *Drops the leading slash from the object storage dataset name. Converts `s3a://` and `s3n://` schemes to `s3://`.*
* **Spark: fix Hive metastore namespace** [`#2761`](https://github.com/OpenLineage/OpenLineage/pull/2761) [@dolfinus](https://github.com/dolfinus)  
    *Fixes the dataset namespace for cases when the Hive metastore URL is set using `$SPARK_CONF_DIR/hive-site.xml`.*
* **Spark: fix NPE in column-level lineage** [`#2749`](https://github.com/OpenLineage/OpenLineage/pull/2749) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *The Spark agent now checks to determine if `cur.getDependencies()` is not null before adding dependencies.*
* **Spark: refactor `OpenLineageRunEventBuilder`** [`#2754`](https://github.com/OpenLineage/OpenLineage/pull/2754) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a separate class containing all the input arguments to call `OpenLineageRunEventBuilder::buildRun`.*
* **Spark: fix `historyUrl` format** [`#2741`](https://github.com/OpenLineage/OpenLineage/pull/2741) [@dolfinus](https://github.com/dolfinus)  
    *Fixes the `historyUrl` format in `spark_applicationDetails`.*
* **SQL: allow self-recursive aliases** [`#2753`](https://github.com/OpenLineage/OpenLineage/pull/2753) [@mobuchowski](https://github.com/mobuchowski)  
    *Expressions like `select * from test_orders as test_orders` are now parsed properly.*

## [1.16.0](https://github.com/OpenLineage/OpenLineage/compare/1.15.0...1.16.0) - 2024-05-28
### Added
* **Spark: add `jobType` facet to Spark application events** [`#2719`](https://github.com/OpenLineage/OpenLineage/pull/2719) [@dolfinus](https://github.com/dolfinus)  
    *Add `jobType` facet to `runEvent`s emitted by `SparkListenerApplicationStart`.*
* **Spark & Flink: Introduce dataset namespace resolver.** [`#2720`](https://github.com/OpenLineage/OpenLineage/pull/2720) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
  *Enable resolving dataset namespace with predefined resolvers like: `HostListNamespaceResolver`, `PatternNamespaceResolver`, `PatternMatchingGroupNamespaceResolver` or custom implementation loaded with ServiceLoader. Feature is useful to resolve hostnames into cluster identifiers.*

### Fixed
* **dbt: fix swapped namespace and name in dbt integration** [`#2735`](https://github.com/OpenLineage/OpenLineage/pull/2735) [@JDarDagran](https://github.com/JDarDagran)  
    *Fixes variable names.*
* **Python: override debug level** [`#2727`](https://github.com/OpenLineage/OpenLineage/pull/2735) [@mobuchowski](https://github.com/mobuchowski)  
    *Removes debug-level logging of HTTP requests.*

## [1.15.0](https://github.com/OpenLineage/OpenLineage/compare/1.14.0...1.15.0) - 2024-05-23
### Added
* **Flink: handle Iceberg tables with nested and complex field types** [`#2706`](https://github.com/OpenLineage/OpenLineage/pull/2706) [@dolfinus](https://github.com/dolfinus)  
    *Creates `SchemaDatasetFacet` with nested fields for Iceberg tables with list, map and struct columns.*
* **Flink: handle Avro schema with nested and complex field types** [`#2711`](https://github.com/OpenLineage/OpenLineage/pull/2711) [@dolfinus](https://github.com/dolfinus)  
    *Creates `SchemaDatasetFacet` with nested fields for Avro schemas with complex types (union, record, map, array, fixed).*
* **Spark: add facets to Spark application events** [`#2677`](https://github.com/OpenLineage/OpenLineage/pull/2677) [@dolfinus](https://github.com/dolfinus)  
    *Adds support for Spark application start and stop events in the `ExecutionContext` interface.*
* **Spark: add nested fields to `SchemaDatasetFieldsFacet`** [`#2689`](https://github.com/OpenLineage/OpenLineage/pull/2689) [@dolfinus](https://github.com/dolfinus)  
    *Adds nested Spark Dataframe fields support to `SchemaDatasetFieldsFacet`. Also include field comment as `description`.*
* **Spark: add `SparkApplicationDetailsFacet`** [`#2688`](https://github.com/OpenLineage/OpenLineage/pull/2688) [@dolfinus](https://github.com/dolfinus)  
    *Adds `SparkApplicationDetailsFacet` to `runEvent`s emitted on Spark application start.*

### Removed
* **Airflow: remove Airflow < 2.3.0 support** [`#2710`](https://github.com/OpenLineage/OpenLineage/pull/2710) [@kacpermuda](https://github.com/kacpermuda)  
    *Removes Airflow < 2.3.0 support.*
* **Integration: use v2 Python facets** [`#2693`](https://github.com/OpenLineage/OpenLineage/pull/2693) [@JDarDagran](https://github.com/JDarDagran)  
    *Migrates integrations from removed v1 facets to v2 Python facets.*

### Fixed
* **Spark: improve job suffix assigning mechanism** [`#2665`](https://github.com/OpenLineage/OpenLineage/pull/2665) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *For some catalog handlers, the mechanism was creating different dataset identifiers on START and COMPLETE depending on whether a dataset was created or not. This improves the mechanism to assign a deterministic job suffix based on the output dataset at the moment of a start event. **Note**: this may change job names in some scenarios.*
* **Airflow: fix empty dataset name for `AthenaExtractor`** [`#2700`](https://github.com/OpenLineage/OpenLineage/pull/2700) [@kacpermuda](https://github.com/kacpermuda)  
    *The dataset name should not be empty when passing only a bucket as S3 output in Athena.*
* **Flink: fix `SchemaDatasetFacet` for Protobuf repeated primitive types** [`#2685`](https://github.com/OpenLineage/OpenLineage/pull/2685) [@dolfinus](https://github.com/dolfinus)  
    *Fixes issues with the Protobuf schema converter.*
* **Python: clean up Python client code, add logging.** [`#2653`](https://github.com/OpenLineage/OpenLineage/pull/2653) [@kacpermuda](https://github.com/kacpermuda)  
    *Cleans up client code, refactors logging in all Python modules.*
* **SQL: catch `TokenizerError`s, `PanicException`** [`#2703`](https://github.com/OpenLineage/OpenLineage/pull/2703) [@mobuchowski](https://github.com/mobuchowski)  
    *The SQL parser now catches and handles these errors.*
* **Python: suppress warning on importing v1 module in __init__.py.** [`#2713`](https://github.com/OpenLineage/OpenLineage/pull/2713) [@JDarDagran](https://github.com/JDarDagran)  
    *Suppresses the deprecation warning when v1 facets are used.*
* **Integration/Java/Python: use UUIDv7 instead of UUIDv4** [`#2686`](https://github.com/OpenLineage/OpenLineage/pull/2686) [`#2687`](https://github.com/OpenLineage/OpenLineage/pull/2687) [@dolfinus](https://github.com/dolfinus)  
    *Uses UUIDv7 instead of UUIDv4 for `runEvent`s. The new UUID version produces monotonically increasing values, which leads to more performant queries on the OL consumer side. **Note**: UUID version is an implementation detail and can be changed in the future.*

## [1.14.0](https://github.com/OpenLineage/OpenLineage/compare/1.13.1...1.14.0) - 2024-05-09
### Added
* **Common/dbt: add DREMIO to supported dbt profile types** [`#2674`](https://github.com/OpenLineage/OpenLineage/pull/2674) [@surisimran](https://github.com/surisimran)  
    *Adds support for dbt-dremio, resolving [`#2668`](https://github.com/OpenLineage/OpenLineage/issues/2668).
* **Flink: support Protobuf format for sources and sinks** [`#2482`](https://github.com/OpenLineage/OpenLineage/pull/2482) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds schema extraction from Protobuf classes. Includes support for nested object types, `array` type, `map` type, `oneOf` and `any`.*
* **Java: add facet conversion test** [`#2663`](https://github.com/OpenLineage/OpenLineage/pull/2663) [@julienledem](https://github.com/julienledem)  
    *Adds a simple test that shows how to deserialize a facet in the server model.*
* **Spark: job type facet to distinguish RDD jobs from Spark SQL jobs** [`#2652`](https://github.com/OpenLineage/OpenLineage/pull/2652) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)    
    *Sets the `jobType` property of `JobTypeJobFacet` to either `SQL_JOB` or `RDD_JOB`.*
* **Spark: add Glue symlink if reading from Glue catalog table** [`#2646`](https://github.com/OpenLineage/OpenLineage/pull/2646) [@mobuchowski](https://github.com/mobuchowski)  
    *The dataset symlink now points to the Glue catalog table name if the Glue catalog table is used.*
* **Spark: add `spark_jobDetails` facet** [`#2662`](https://github.com/OpenLineage/OpenLineage/pull/2662) [@dolfinus](https://github.com/dolfinus)  
    *Adds a `SparkJobDetailsFacet`, capturing information about Spark application jobs -- e.g. `jobId`, `jobDescription`, `jobGroup`, `jobCallSite`. This allows for tracking an OpenLineage `RunEvent` with a specific Spark job in SparkUI.*

### Removed
* **Airflow: drop old `ParentRunFacet` key** [`#2660`](https://github.com/OpenLineage/OpenLineage/pull/2660) [@dolfinus](https://github.com/dolfinus)  
    *Changes the integration to use the `parent` key for `ParentFacet`, dropping the outdated `parentRun`.*
* **Spark: drop `SparkVersionFacet`** [`#2659`](https://github.com/OpenLineage/OpenLineage/pull/2659) [@dolfinus](https://github.com/dolfinus)  
    *Drops the `SparkVersion` facet, deprecated since 1.2.0 and planned for removal since 1.4.0.*
* **Python: allow relative paths in URI formats for Python facets** [`#2679`](https://github.com/OpenLineage/OpenLineage/pull/2679) [@JDarDagran](https://github.com/JDarDagran)  
    *Removes a URI validator that checked if scheme and netloc were present, allowing relative paths in URI formats for Python facets.*

### Changed
* **GreatExpectations: rename `ParentRunFacet` key** [`#2661`](https://github.com/OpenLineage/OpenLineage/pull/2661) [@dolfinus](https://github.com/dolfinus)  
    *The OpenLineage spec defined the `ParentRunFacet` with the property name parent but the Great Expectations integration created a lineage event with `parentRun`. This renames `ParentRunFacet` key from `parentRun` to `parent`. For backwards compatibility, keep the old name.*

### Fixed
* **dbt: support a less ambiguous logic to generate job names** [`#2658`](https://github.com/OpenLineage/OpenLineage/pull/2658) [@blacklight](https://github.com/blacklight)  
    *Includes profile and models in the dbt job name to make it more unique.*
* **Spark: update to use `org.apache.commons.lang3` instead of `org.apache.commons.lang`** [`#2676`](https://github.com/OpenLineage/OpenLineage/pull/2676) [@harels](https://github.com/harels)  
    *Updates Apache Commons Lang to the latest version. We were mixing two versions, and the old one was not present in many places.*

## [1.13.1](https://github.com/OpenLineage/OpenLineage/compare/1.12.0...1.13.1) - 2024-04-25
### Added
* **Java: allow timeout for circuit breakers** [`#2609`](https://github.com/OpenLineage/OpenLineage/pull/2609) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)[@athityakumar](https://github.com/athityakumar)  
    *Extends the circuit breaker mechanism to contain a global timeout that stops running OpenLineage integration code when a specified amount of time has elapsed.*
* **Java: handle `DataSetEvent` and `JobEvent` in `Transport.emit`** [`#2611`](https://github.com/OpenLineage/OpenLineage/pull/2611) [@dolfinus](https://github.com/dolfinus)  
    *Adds overloads `Transport.emit(OpenLineage.DatasetEvent)` and `Transport.emit(OpenLineage.JobEvent)`, reusing the implementation of `Transport.emit(OpenLineage.RunEvent)`. **Please note**: `Transport.emit(String)` is now deprecated and will be removed in 1.16.0.*
* **Java/Python: add `GZIP` compression to `HttpTransport`** [`#2603`](https://github.com/OpenLineage/OpenLineage/pull/2603) [`#2604`](https://github.com/OpenLineage/OpenLineage/pull/2604) [@dolfinus](https://github.com/dolfinus)  
    *Adds a `compression` option to `HttpTransport` config in the Java and Python clients, with `gzip` implementation.*
* **Java/Python/Proxy: properly set Kafka message key** [`#2571`](https://github.com/OpenLineage/OpenLineage/pull/2571) [`#2597`](https://github.com/OpenLineage/OpenLineage/pull/2597) [`#2598`](https://github.com/OpenLineage/OpenLineage/pull/2598) [@dolfinus](https://github.com/dolfinus)  
    *Adds a new `messageKey` option to `KafkaTransport` config in the Python and Java clients, as well as the Proxy. This option replaces the `localServerId` option, which is now deprecated. Default value is generated using the run id (for `RunEvent`), job name (for `JobEvent`) or dataset name (for `DatasetEvent`). This value is used by the Kafka producer to distribute messages along topic partitions, instead of sending all the events to the same partition. This allows for full utilization of Kafka performance advantages.*
* **Flink: add support for Micrometer metrics** [`#2633`](https://github.com/OpenLineage/OpenLineage/pull/2633) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds a mechanism for forwarding metrics to any [Micrometer-compatible implementation](https://docs.micrometer.io/micrometer/reference/implementations.html) for Flink as has been implemented for Spark. Included: `MeterRegistry`, `CompositeMeterRegistry`, `SimpleMeterRegistry`, and `MicrometerProvider`.*
* **Python: generate Python facets from JSON schemas** [`#2520`](https://github.com/OpenLineage/OpenLineage/pull/2520) [@JDarDagran](https://github.com/JDarDagran)  
    *Objects specified with JSON Schema needed to be manually developed and checked in Python, leading to many discrepancies, including wrong schema URLs. This adds a `datamodel-code-generator` for parsing JSON Schema and generating Pydantic or dataclasses classes, etc. In order to use `attrs` (a more modern version of dataclasses) and overcome some limitations of the tool, a number of steps have been added in order to customize code to meet OpenLineage requirements. Included: updated references to the latest base JSON Schema spec for all child facets. **Please note**: newly generated code creates a v2 interface that will be implemented in existing integrations in a future release. The v2 interface introduces some breaking changes: facets are put into separate modules per JSON Schema spec file, some names are changed, and several classes are now `kw_only`.*
* **Spark/Flink/Java: support YAML config files together with SparkConf/FlinkConf** [`#2583`](https://github.com/OpenLineage/OpenLineage/pull/2583) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Creates a `SparkOpenlineageConfig` and `FlinkOpenlineageConfig` for a more uniform configuration experience for the user. Renames `OpenLineageYaml` to `OpenLineageConfig` and modifies the code to use only `OpenLineageConfig` classes. Includes a doc update to mention that both ways can be used interchangeably and final documentation will merge all values provided.*
* **Spark: add custom token provider support** [`#2613`](https://github.com/OpenLineage/OpenLineage/pull/2613) [@tnazarew](https://github.com/tnazarew)  
    *Adds a `TokenProviderTypeIdResolver` to handle both `FQCN` and (for backward compatibility) `api_key` types in `spark.openlineage.transport.auth.type`.*
* **Spark/Flink: job ownership facet** [`#2533`](https://github.com/OpenLineage/OpenLineage/pull/2533) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)    
    *Enables configuration entries specifying ownership of the job that will result in an `OwnershipJobFacet` being attached to job facets.*

### Changed
* **Java: sync Kinesis `partitionKey` format with Kafka implementation** [`#2620`](https://github.com/OpenLineage/OpenLineage/pull/2620) [@dolfinus](https://github.com/dolfinus)  
    *Changes the format of Kinesis `partitionKey` from `{jobNamespace}:{jobName}` to `run:{jobNamespace}/{jobName}` to match the Kafka transport implementation.*
    
### Fixed
* **Python: make `load_config` return an empty dict instead of `None` when file empty** [`#2596`](https://github.com/OpenLineage/OpenLineage/pull/2596) [@kacpermuda](https://github.com/kacpermuda)  
    *`utils.load_config()` now returns an empty dict instead of `None` in the case of an empty file to prevent an `OpenLineageClient` crash.*
* **Java: render lombok-generated methods in javadoc** [`#2614`](https://github.com/OpenLineage/OpenLineage/pull/2614) [@dolfinus](https://github.com/dolfinus)  
    *Fixes rendering of javadoc for methods generated by `lombok` annotations by adding a `delombok` step.*
* **Spark/Snowflake: parse NPE when query option is used and table is empty** [`#2599`](https://github.com/OpenLineage/OpenLineage/pull/2599) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes NPE when using query option when reading from Snowflake.*

## [1.12.0](https://github.com/OpenLineage/OpenLineage/compare/1.11.3...1.12.0) - 2024-04-09

### Added
* **Airflow: add `lineage_job_namespace` and `lineage_job_name` macros** [`#2582`](https://github.com/OpenLineage/OpenLineage/pull/2582) [@dolfinus](https://github.com/dolfinus)
    *Adds new Airflow macros `lineage_job_namespace()`, `lineage_job_name(task)` that return an Airflow namespace and Airflow job name, respectively.*
* **Spec: allow nested struct fields in `SchemaDatasetFacet`** [`#2548`](https://github.com/OpenLineage/OpenLineage/pull/2548) [@dolfinus](https://github.com/dolfinus)
    *Allows nested fields support to `SchemaDatasetFacet`.*

### Fixed
* **Airflow: fix format returned by `airflow.macros.lineage_parent_id`** [`#2578`](https://github.com/OpenLineage/OpenLineage/pull/2578) [@blacklight](https://github.com/blacklight)  
    *Fixes the run format returned by the `lineage_parent_id` Airflow macro and simplifies the format of the `lineage_parent_id` and `lineage_run_id` macros.*
* **Dbt: propagate the dbt return code also when no OpenLineage events are emitted** [`#2591`](https://github.com/OpenLineage/OpenLineage/pull/2591) [@blacklight](https://github.com/blacklight)  
    *`dbt-ol` now propagates the exit code of the underlying dbt process even if no lineage events are emitted.*
* **Dagster: limit Dagster version to 1.6.9** [`#2579`](https://github.com/OpenLineage/OpenLineage/pull/2579) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds an upper limit on supported versions of Dagster as the integration is no longer actively maintained and recent releases introduce breaking changes.*
* **Java: make sure string isn't empty to prevent going out of bounds** [`#2585`](https://github.com/OpenLineage/OpenLineage/pull/2585) [@harels](https://github.com/harels)  
    *String lookup was not accounting for empty strings and causing a `java.lang.StringIndexOutOfBoundsException`.*
* **Java: fix javadoc** [`#2624`](https://github.com/OpenLineage/OpenLineage/pull/2624) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Improves developer experience by fixing issues resulting in warnings on build.*
* **Python: fix missing `pkg_resources` module on Python 3.12** [`#2572`](https://github.com/OpenLineage/OpenLineage/pull/2572) [@dolfinus](https://github.com/dolfinus)  
    *Removes `pkg_resources` dependency and replaces it with the [packaging](https://packaging.pypa.io/en/latest/version.html) lib.*
* **Spark: use `HashSet` in column-level lineage instead of iterating through `LinkedList`** [`#2584`](https://github.com/OpenLineage/OpenLineage/pull/2584) [@mobuchowski](https://github.com/mobuchowski)  
    *Takes advantage of performance gains available from using `HashSet` for collection.*

## [1.11.3](https://github.com/OpenLineage/OpenLineage/compare/1.10.2...1.11.3) - 2024-04-04

### Added
* **Common: add support for `SCRIPT`-type jobs in BigQuery** [`#2564`](https://github.com/OpenLineage/OpenLineage/pull/2564) [@kacpermuda](https://github.com/kacpermuda)  
    In the case of `SCRIPT`-type jobs in BigQuery, no lineage was being extracted because the `SCRIPT` job had no lineage information - it only spawned child jobs that had that information. With this change, the integration extracts lineage information from child jobs when dealing with `SCRIPT`-type jobs.
* **Spark: support for built-in lineage extraction** [`#2272`](https://github.com/OpenLineage/OpenLineage/pull/2272) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *This PR adds a `spark-interfaces-scala` package that allows lineage extraction to be implemented within Spark extensions (Iceberg, Delta, GCS, etc.). The Openlineage integration, when traversing the query plan, verifies if nodes implement defined interfaces. If so, interface methods are used to extract lineage. Refer to the [README](https://github.com/OpenLineage/OpenLineage/tree/spark/built-in-lineage/integration/spark-interfaces-scala#readme) for more details.*
* **Spark/Java: add support for Micrometer metrics** [`#2496`](https://github.com/OpenLineage/OpenLineage/pull/2496) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds a mechanism for forwarding metrics to any [Micrometer-compatible implementation](https://docs.micrometer.io/micrometer/reference/implementations.html). Included: `MeterRegistryFactory`, `MicrometerProvider`, `StatsDMetricsBuilder`, metrics config in OpenLineage config, and a Java client implementation.*
* **Spark: add support for telemetry mechanism** [`#2528`](https://github.com/OpenLineage/OpenLineage/pull/2528) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds timers, counters and additional instrumentation in order to implement Micrometer metrics collection.*
* **Spark: support query option on table read** [`#2556`](https://github.com/OpenLineage/OpenLineage/pull/2556) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds support for the Spark-BigQuery connector's query input option, which executes a query directly on BigQuery, storing the result in an intermediate dataset, bypassing Spark's computation layer. Due to this, the lineage is retrieved using the SQL parser, similarly to `JDBCRelation`.*
* **Spark: change `SparkPropertyFacetBuilder` to support recording Spark runtime** [`#2523`](https://github.com/OpenLineage/OpenLineage/pull/2523) [@Ruihua98](https://github.com/Ruihua98)  
    *Modifies `SparkPropertyFacetBuilder` to capture the `RuntimeConfig` of the Spark session because the existing `SparkPropertyFacet` can only capture the static config of the Spark context. This facet will be added in both RDD-related and SQL-related runs.*
* **Spec: add `fileCount` to dataset stat facets** [`#2562`](https://github.com/OpenLineage/OpenLineage/pull/2562) [@dolfinus](https://github.com/dolfinus)  
    *Adds a `fileCount` field to `DataQualityMetricsInputDatasetFacet` and `OutputStatisticsOutputDatasetFacet` specification.*

### Fixed
* **dbt: `dbt-ol` should transparently exit with the same exit code as the child `dbt` process** [`#2560`](https://github.com/OpenLineage/OpenLineage/pull/2560) [@blacklight](https://github.com/blacklight)  
    *Makes `dbt-ol` transparently exit with the same exit code as the child `dbt` process.*
* **Flink: disable module metadata generation** [`#2531`](https://github.com/OpenLineage/OpenLineage/pull/2531) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Disables the module metadata generation for Flink to fix the problem of having gradle dependencies to submodules within `openlineage-flink.jar`.*
* **Flink: fixes to version 1.19** [`#2507`](https://github.com/OpenLineage/OpenLineage/pull/2507) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes the class not found issue when checking for Cassandra classes. Also fixes the Maven pom dependency on subprojects.*
* **Python: small improvements to `.emit()` method logging & annotations** [`#2539`](https://github.com/OpenLineage/OpenLineage/pull/2539) [@dolfinus](https://github.com/dolfinus)  
    *Updates OpenLineage.emit debug messages and annotations.*
* **SQL: show error message when OpenLineageSql cannot find native library** [`#2547`](https://github.com/OpenLineage/OpenLineage/pull/2547) [@dolfinus](https://github.com/dolfinus)  
    *When the `OpenLineageSql` class could not load a native library, if returned `None` for all operations. But because the error message was suppressed, the user could not determine the reason.*
* **SQL: update code to conform to upstream sqlparser-rs changes** [`#2510`](https://github.com/OpenLineage/OpenLineage/pull/2510) [@mobuchowski](https://github.com/mobuchowski)  
    *Includes tests and cosmetic improvements.*
* **Spark: fix access to active Spark session** [`#2535`](https://github.com/OpenLineage/OpenLineage/pull/2535) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Changes behavior so `IllegalStateException` is always caught when accessing `SparkSession`.*
* **Spark: fix Databricks environment** [`#2537`](https://github.com/OpenLineage/OpenLineage/pull/2537) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes the `ClassNotFoundError` occurring on Databricks runtime and extends the integration test to verify `DatabricksEnvironmentFacet`.*
* **Spark: fixed memory leak in JobMetricsHolder** [`#2565`](https://github.com/OpenLineage/OpenLineage/pull/2565) [@d-m-h](https://github.com/d-m-h)
    *The `JobMetricsHolder#cleanUp(int)` method now correctly purges unneeded state from both maps.*
* **Spark: fixed memory leak in `UnknownEntryFacetListener`** [`#2557`](https://github.com/OpenLineage/OpenLineage/pull/2557) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *Prevents storing the state when a facet is disabled, purging the state after populating run facets.*
* **Spark: fix parsing `JDBCOptions(table=...)` containing subquery** [`#2546`](https://github.com/OpenLineage/OpenLineage/pull/2546) [@dolfinus](https://github.com/dolfinus)  
    *Prevents `openlineage-spark` from producing datasets with names like `database.(select * from table)` for JDBC sources.*
* **Spark/Snowflake: support query option via SQL parser** [`#2563`](https://github.com/OpenLineage/OpenLineage/pull/2563) [@mobuchowski](https://github.com/mobuchowski)  
    *When a Snowflake job is bypassing Spark's computation layer, now the SQL parser will be used to get the lineage.*
* **Spark: always catch `IllegalStateException` when accessing `SparkSession`** [`#2535`](https://github.com/OpenLineage/OpenLineage/pull/2535) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *`IllegalStateException` was not being caught.*

## [1.10.2](https://github.com/OpenLineage/OpenLineage/compare/1.9.1...1.10.2) - 2024-03-15

### Added
* **Dagster: add new provider for version 1.6.10** [`#2518`](https://github.com/OpenLineage/OpenLineage/pull/2518) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds the new provider required by the latest version of Dagster.*
* **Flink: support lineage for a hybrid source** [`#2491`](https://github.com/OpenLineage/OpenLineage/pull/2491) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds support for hybrid source lineage for users of Kafka and Iceberg sources in backfill usecases.*
* **Flink: improve Cassandra lineage metadata** [`#2479`](https://github.com/OpenLineage/OpenLineage/pull/2479) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Cassandra cluster info to be used as the dataset namespace, and the keyspace to be combined with the table name as the dataset name.*
* **Flink: bump Flink JDBC connector version** [`#2472`](https://github.com/OpenLineage/OpenLineage/pull/2472) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Bumps the Flink JDBC connector version to 3.1.2-1.18 for Flink 1.18.*
* **Java: add a `OpenLineageClientUtils#loadOpenLineageJson(InputStream)` and change `OpenLineageClientUtils#loadOpenLineageYaml(InputStream)` methods** [`#2490`](https://github.com/OpenLineage/OpenLineage/pull/2490) [@d-m-h](https://github.com/d-m-h)  
    *This improves the explicitness of the methods. Previously, `loadOpenLineageYaml(InputStream)` wanted the `InputStream` to contain bytes that represented JSON.*
* **Java: add info from the HTTP response to the client exception** [`#2486`](https://github.com/OpenLineage/OpenLineage/pull/2486) [@davidjgoss](https://github.com/davidjgoss)  
    *Adds the status code and body as properties on the thrown exception when a non-success response is encountered in the HTTP transport.*
* **Python: add support for MSK IAM authentication with a new transport** [`#2478`](https://github.com/OpenLineage/OpenLineage/pull/2478) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Eases publication of events to MSK with IAM authentication.*

### Removed
* **Airflow: remove redundant information from facets** [`#2524`](https://github.com/OpenLineage/OpenLineage/pull/2524) [@kacpermuda](https://github.com/kacpermuda)  
    *Refines the operator's attribute inclusion logic in facets to include only those known to be important or compact, ensuring that custom operator attributes with substantial data do not inflate the event size.*

### Fixed
* **Airflow: proceed without rendering templates if `task_instance` copy fails** [`#2492`](https://github.com/OpenLineage/OpenLineage/pull/2492) [@kacpermuda](https://github.com/kacpermuda)  
    *Airflow will now proceed without rendering templates if `task_instance` copy fails in `listener.on_task_instance_running`.*
* **Spark: fix the `HttpTransport` timeout** [`#2475`](https://github.com/OpenLineage/OpenLineage/pull/2475) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *The existing `timeout` config parameter is ambiguous: implementation treats the value as double in seconds, although the documentation claims it's milliseconds. A new config param `timeoutInMillis` has been added. the Existing `timeout` has been removed from docs and will be deprecated in 1.13.*
* **Spark: prevent NPE if the context is null** [`#2515`](https://github.com/OpenLineage/OpenLineage/pull/2515) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a check for a null context before executing `end(jobEnd)`.*
* **Flink: fix class not found issue for Cassandra** [`#2507`](https://github.com/OpenLineage/OpenLineage/pull/2507) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
   *Fixes the class not found issue when checking for Cassandra classes. Also fixes the Maven POM dependency on subprojects.*
* **Flink: refine the JDBC table name** [`#2512`](https://github.com/OpenLineage/OpenLineage/pull/2512) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Enables the JDBC table name with a schema prefix.*
* **Flink: fix JDBC dataset naming** [`#2508`](https://github.com/OpenLineage/OpenLineage/pull/2508) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *For JDBC, the Flink integration is not adjusted to the Openlineage naming convention. There is code that extracts the dataset namespace/name from the JDBC connection url, but it's in the Spark integration. As a solution, this code has to be extracted into the Java client and reused by the Spark and Flink integrations.*
* **Flink: fix failure due to missing Cassandra classes** [`#2507`](https://github.com/OpenLineage/OpenLineage/pull/2507) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Flink is failing when no Cassandra classes are present on the class path. This is happening because of `CassandraUtils` class which has a static `hasClasses` method, but it imports Cassandra-related classes in the header. Also, the Flink subproject contains an unnecessary `maven-publish` plugin.*
* **Flink: fix release runtime dependencies** [`#2504`](https://github.com/OpenLineage/OpenLineage/pull/2504) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *The shadow jar of Flink is not minimized, so some internal jars are listed as runtime dependences. This removes them from the final pom.xml file in the Flink module.*
* **Spec: improve Cassandra lineage metadata** [`#2479`](https://github.com/OpenLineage/OpenLineage/pull/2479) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Following the namespace definition, we should use `cassandra://host:port`.*

## [1.9.1](https://github.com/OpenLineage/OpenLineage/compare/1.8.0...1.9.1) - 2024-02-26
### Added
* **Airflow: add support for `JobTypeJobFacet` properties** [`#2412`](https://github.com/OpenLineage/OpenLineage/pull/2412) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Adds support for Job type properties within the Airflow Job facet.*
* **dbt: add support for `JobTypeJobFacet` properties** [`#2411`](https://github.com/OpenLineage/OpenLineage/pull/2411) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Support Job type properties within the DBT Job facet.*
* **Flink: support Flink Kafka dynamic source and sink** (https://github.com/OpenLineage/OpenLineage/pull/2417) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds support for Flink Kafka Table Connector use cases for topic and schema extraction.*
* **Flink: support multi-topic Kafka Sink** [`#2372`](https://github.com/OpenLineage/OpenLineage/pull/2372) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for multi-topic Kafka sinks. Limitations: `recordSerializer` needs to implement `KafkaTopicsDescriptor`. Please refer to the [limitations](https://openlineage.io/docs/integrations/flink/#limitations) sections in documentation.*
* **Flink: support lineage for JDBC connector** [`#2436`](https://github.com/OpenLineage/OpenLineage/pull/2436) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds support for use cases that employ this connector.*
* **Flink: add common config gradle plugin** (https://github.com/OpenLineage/OpenLineage/pull/2461) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Add common config gradle plugin to simplify gradle files of Flink submodules.*
* **Java: extend circuit breaker loaded with `ServiceLoader`** [`#2435`](https://github.com/OpenLineage/OpenLineage/pull/2435) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Loads the circuit breaker builder with `ServiceLoader` as an addition to a list of implemented builders available within the existing package.*
* **Spark: integration now emits intermediate, application level events wrapping entire job execution** [`#2371`](https://github.com/OpenLineage/OpenLineage/pull/2471) [@mobuchowski](https://github.com/mobuchowski)  
    *Previously, the Spark event model described only single actions, potentially linked only to some parent run. Closes [`#1672`](https://github.com/OpenLineage/OpenLineage/issues/1672).*
* **Spark: support built-in lineage within `DataSourceV2Relation`** [`#2394`](https://github.com/OpenLineage/OpenLineage/pull/2394) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Enables built-in lineage extraction within from `DataSourceV2Relation` lineage nodes.*
* **Spark: add support for `JobTypeJobFacet` properties** [`#2410`](https://github.com/OpenLineage/OpenLineage/pull/2410) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Adds support for Job type properties within the Spark Job facet.*
* **Spark: stop sending  `spark.LogicalPlan` facet by default** [`#2433`](https://github.com/OpenLineage/OpenLineage/pull/2433) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *`spark.LogicalPlan` has been added to default value of `spark.openlineage.facets.disabled`.*
* **Spark/Flink/Java: circuit breaker** [`#2407`](https://github.com/OpenLineage/OpenLineage/issues/2407) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Introduces a circuit breaker mechanism to prevent effects of over-instrumentation. Implemented within Java client, it serves both the Flink and Spark integration. Read the Java client README for more details.*
* **Spark: add the capability to publish Scala 2.12 and 2.13 variants of `openlineage-spark`** [`#2446`](https://github.com/OpenLineage/OpenLineage/pull/2446) [@d-m-h](https://github.com/d-m-h)  
    *Adds the capability to publish Scala 2.12 and 2.13 variants of `openlineage-spark`* 

### Changed
* **Spark: enable the `app` module to be compiled with Scala 2.12 and Scala 2.13 variants of Apache Spark** (https://github.com/OpenLineage/OpenLineage/pull/2432) [@d-m-h](https://github.com/d-m-h)  
    *The `spark.binary.version` and `spark.version` properties control which variant to build.*
* **Spark: enable Scala 2.13 support in the `app` module** [`#2432`](https://github.com/OpenLineage/OpenLineage/pull/2432) [@d-m-h](https://github.com/d-m-h)  
    *Enables the `app` module to be built using both Scala 2.12 and Scala 2.13 variants of various Apache Spark versions, and enables the CI/CD pipeline to build and test them.*
* **Spark: don't fail on exception of `UnknownEntryFacet` creation** [`#2431`](https://github.com/OpenLineage/OpenLineage/pull/2431) [@mobuchowski](https://github.com/mobuchowski)  
    *Failure to generate `UnknownEntryFacet` was resulting in the event not being sent.*
* **Spark: move Snowflake code into the vendor projects folders** [`#2405`](https://github.com/OpenLineage/OpenLineage/pull/2405) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Creates a `vendor` folder to isolate Snowflake-specific code from the main Spark integration, enhancing organization and flexibility.*

### Fixed
* **Flink: resolve PMD rule violation warnings** [`#2403`](https://github.com/OpenLineage/OpenLineage/pull/2403) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Resolves the PMD rule violation warnings in the Flink integration module.*
* **Flink: Added the 'isReleaseVersion' property back to the build, enabling the Flink integration to be release** [`#2468`](https://github.com/OpenLineage/OpenLineage/pull/2468) [@d-m-h](https://github.com/d-m-h)  
    *The 'isReleaseVersion' property was removed from the build, preventing the Flink integration from being released.*
* **Python: fix issue with file config creating additional file** [`#2447`](https://github.com/OpenLineage/OpenLineage/pull/2447) [@kacpermuda](https://github.com/kacpermuda)  
    *`FileConfig` was creating an additional file when not in append mode. Closes [`#2439`](https://github.com/OpenLineage/OpenLineage/issues/2439).*
* **Python: fix issue with append option in file config** [`#2441`](https://github.com/OpenLineage/OpenLineage/pull/2441) [@kacpermuda](https://github.com/kacpermuda)  
    *`FileConfig` was ignoring the append key in YAML config. Closes [`#2440`](https://github.com/OpenLineage/OpenLineage/issues/2440)*
* **Spark: fix integration catalog symlink without warehouse** [`#2379`](https://github.com/OpenLineage/OpenLineage/pull/2379) [@algorithmy1](https://github.com/algorithmy1)  
    *In the case of symlinked Glue Catalog Tables, the parsing method was producing dataset names identical to the namespace.*
* **Flink: fix `IcebergSourceWrapper` for Iceberg connector 1.17** [`#2409`](https://github.com/OpenLineage/OpenLineage/pull/2409) [@ensctom](https://github.com/ensctom)  
    *In Flink 1.17, the Iceberg `catalogloader` was loading the catalog in the open function, causing the `loadTable` method to throw a `NullPointerException` error.*
* **Spark: migrate `spark35`, `spark3`, `shared` modules to produce Scala 2.12 and Scala 2.13 variants** [`#2390`](https://github.com/OpenLineage/OpenLineage/pull/2390) [`#2385`](https://github.com/OpenLineage/OpenLineage/pull/2385)[`#2384`](https://github.com/OpenLineage/OpenLineage/pull/2384) [@d-m-h](https://github.com/d-m-h)  
    *Migrates the three modules to use the refactored Gradle plugins. Also splits some tests into Scala 2.12- and Scala 2.13-specific versions.*
* **Spark: conform the `spark2` module to the new build process** [`#2391`](https://github.com/OpenLineage/OpenLineage/pull/2391) [@d-m-h](https://github.com/d-m-h)  
    *Due to a change in the Scala Collections API in Scala 2.13, `NoSuchMethodErrors` were being thrown when running the openlineage-spack connector in an Apache Spark runtime compiled using Scala 2.13.*

## [1.8.0](https://github.com/OpenLineage/OpenLineage/compare/1.7.0...1.8.0) - 2024-01-19

* **Flink: support Flink 1.18** [`#2366`](https://github.com/OpenLineage/OpenLineage/pull/2366) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds support for the latest Flink version with 1.17 used for Iceberg Flink runtime and Cassandra Connector as these do not yet support 1.18.*
* **Spark: add Gradle plugins to simplify the build process to support Scala 2.13** [`#2376`](https://github.com/OpenLineage/OpenLineage/pull/2376) [@d-m-h](https://github.com/d-m-h)  
    *Defines a set of Gradle plugins to configure the modules and reduce duplication.
* **Spark: support multiple Scala versions `LogicalPlan` implementation** [`#2361`](https://github.com/OpenLineage/OpenLineage/pull/2361) [@mattiabertorello](https://github.com/mattiabertorello)  
    *In the LogicalPlanSerializerTest class, the implementation of the LogicalPlan interface is different between Scala 2.12 and Scala 2.13. In detail, the IndexedSeq changes package from the scala.collection to scala.collection.immutable. This implements both of the methods necessary in the two versions.*
* **Spark: Use ScalaConversionUtils to convert Scala and Java collections** [`#2357`](https://github.com/OpenLineage/OpenLineage/pull/2357) [@mattiabertorello](https://github.com/mattiabertorello)  
    *This initial step is to start supporting compilation for Scala 2.13 in the 3.2+ Spark versions. Scala 2.13 changed the default collection to immutable, the methods to create an empty collection, and the conversion between Java and Scala. This causes the code to not compile between 2.12 and 2.13. This replaces the usage of direct Scala collection methods (like creating an empty object) and conversions utils with `ScalaConversionUtils` methods that will support cross-compilation.*
* **Spark: support `MERGE INTO` queries on Databricks** [`#2348`](https://github.com/OpenLineage/OpenLineage/pull/2348) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Supports custom plan nodes used when running `MERGE INTO` queries on Databricks runtime.*
* **Spark: Support Glue catalog in iceberg** [`#2283`](https://github.com/OpenLineage/OpenLineage/pull/2283) [@nataliezeller1](https://github.com/nataliezeller1)  
    *Adds support for the Glue catalog based on the 'catalog-impl' property (in this case we will not have a 'type' property).*

### Changed

* **Spark: Move Spark 3.1 code from the spark3 project** [`#2365`](https://github.com/OpenLineage/OpenLineage/pull/2365) [@mattiabertorello](https://github.com/mattiabertorello)  
    *Moves the Spark 3.1-related code to a specific project, spark31, so the spark3 project can be compiled with any Spark 3.x version.*

### Fixed
* **Airflow: add database information to SnowflakeExtractor** [`#2364`](https://github.com/OpenLineage/OpenLineage/pull/2364) [@kacpermuda](https://github.com/kacpermuda)  
    *Fixes missing database information in SnowflakeExtractor.*
* **Airflow: add dag_id to task_run_id to avoid duplicates** [`#2358`](https://github.com/OpenLineage/OpenLineage/pull/2358) [@kacpermuda](https://github.com/kacpermuda)  
    *The lack of dag_id in task_run_id can cause duplicates in run_id across different dags.*
* **Airflow: Add tests for column lineage facet and sql parser** [`#2373`](https://github.com/OpenLineage/OpenLineage/pull/2373) [@kacpermuda](https://github.com/kacpermuda)  
    *Improves naming (database.schema.table) in SQLExtractor's column lineage facet and adds some unit tests.*
* **Spark: fix removePathPattern behaviour** [`#2350`](https://github.com/OpenLineage/OpenLineage/pull/2350) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *The removepath pattern feature is not applied all the time. The method is called when constructing DatasetIdentifier through PathUtils which is not the case all the time. This moves removePattern to another place in the codebase that is always run.*
* **Spark: fix a type incompatibility in RddExecutionContext between Scala 2.12 and 2.13** [`#2360`](https://github.com/OpenLineage/OpenLineage/pull/2360) [@mattiabertorello](https://github.com/mattiabertorello)  
    *The function from the ResultStage.func() object change type in Spark between Scala 2.12 and 2.13 makes the compilation fail. This avoids getting the function with an explicit type; instead, it gets it every time it is needed from the ResultStage object. This PR is part of the effort to support Scala 2.13 in the Spark integration.*
* **Spark: Fix `removePathPattern` feature** [`#2350`](https://github.com/OpenLineage/OpenLineage/pull/2350) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
   *Refactors code to make sure that all datasets sent are processed through `removePathPattern` if configured to do so.*
* **Spark: Clean up the individual build.gradle files in preparation for Scala 2.13 support** [`#2377`](https://github.com/OpenLineage/OpenLineage/pull/2377) [@d-m-h](https://github.com/d-m-h)  
    *Cleans up the build.gradle files, consolidating the custom plugin and removing unused and unnecessary configuration.*
* **Spark: refactor the Gradle plugins to make it easier to define Scala variants per module** [`#2383`](https://github.com/OpenLineage/OpenLineage/pull/2383) [@d-m-h](https://github.com/d-m-h)  
    *The third of several PRs to support producing Scala 2.12 and Scala 2.13 variants of the OpenLineage Spark integration. This PR refactors the custom Gradle plugins in order to make supporting multiple variants per module easier. This is necessary because the shared module fails its tests when consuming the Scala 2.13 variants of Apache Spark.*

## [1.7.0](https://github.com/OpenLineage/OpenLineage/compare/1.6.2...1.7.0) - 2023-12-21
### Added
* **Airflow: add parent run facet to `COMPLETE` and `FAIL` events in Airflow integration** [`#2320`](https://github.com/OpenLineage/OpenLineage/pull/2320) [@kacpermuda](https://github.com/kacpermuda)  
    *Adds a parent run facet to all events in the Airflow integration.*

### Fixed
* **Airflow: repair up.sh for MacOS** [`#2316`](https://github.com/OpenLineage/OpenLineage/pull/2316) [`#2318`](https://github.com/OpenLineage/OpenLineage/pull/2318) [@kacpermuda](https://github.com/kacpermuda)  
    *Some scripts were not working well on MacOS. This adjusts them.*
* **Airflow: repair `run_id` for FAIL event in Airflow 2.6+** [`#2305`](https://github.com/OpenLineage/OpenLineage/pull/2305) [@kacpermuda](https://github.com/kacpermuda)  
    *The `Run_id` in a `FAIL` event was different than in the `START` event for Airflow 2.6+.*
* **Flink: open Iceberg `TableLoader` before loading a table** [`#2314`](https://github.com/OpenLineage/OpenLineage/pull/2314) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes a potential `NullPointerException` in 1.17 when dealing with Iceberg sinks.*
* **Flink: name Kafka datasets according to the naming convention** [`#2321`](https://github.com/OpenLineage/OpenLineage/pull/2321) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a `kafka://` prefix to Kafka topic datasets' namespaces.*
* **Flink: fix properties within `JobTypeJobFacet`** [`#2325`](https://github.com/OpenLineage/OpenLineage/pull/2325) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes properties assignment in the Flink visitor.*
* **Spark: fix `commons-logging` relocate in target jar** [`#2319`](https://github.com/OpenLineage/OpenLineage/pull/2319) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Avoids relocating a dependency that was getting excluded from the jar.*
* **Spec: fix inconsistency with Redshift authority format** [`#2315`](https://github.com/OpenLineage/OpenLineage/pull/2315) [@davidjgoss](https://github.com/davidjgoss)  
    *Amends the `Authority` format for consistency with other references in the same section.*

### Removed
* **Airflow: remove Airflow 2.8+ support** [`#2330`](https://github.com/OpenLineage/OpenLineage/pull/2330) [@kacpermuda](https://github.com/kacpermuda)  
    *To encourage use of the Provider, this removes the listener from the plugin if the Airflow version is `<2.3.0` or `>=2.8.0`.*

## [1.6.2](https://github.com/OpenLineage/OpenLineage/compare/1.5.0...1.6.2) - 2023-12-07
### Added
* **Dagster: support Dagster 1.5.x** [`#2220`](https://github.com/OpenLineage/OpenLineage/pull/2220) [@tsungchih](https://github.com/tsungchih)  
    *Gets event records for each target Dagster event type to support Dagster version 0.15.0+.*
* **Dbt: add a new command `dbt-ol send-events` to send metadata of the last run without running the job** [`#2285`](https://github.com/OpenLineage/OpenLineage/pull/2285) [@sophiely](https://github.com/sophiely)  
    *Adds a new command to send events to OpenLineage according to the latest metadata generated without running any dbt command.*
* **Flink: add option for Flink job listener to read from Flink conf** [`#2229`](https://github.com/OpenLineage/OpenLineage/pull/2229) [@ensctom](https://github.com/ensctom)  
    *Adds option for the Flink job listener to read jobnames and namespaces from Flink conf.*
* **Spark: get column-level lineage from JDBC dbtable option** [`#2284`](https://github.com/OpenLineage/OpenLineage/pull/2284) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds support for dbtable, enables lineage in the case of single input columns, and improves dataset naming.*
* **Spec: introduce `JobTypeJobFacet` to contain additional job related information**[`#2241`](https://github.com/OpenLineage/OpenLineage/pull/2241) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *New `JobTypeJobFacet` contains the processing type such as `BATCH|STREAMING`, integration via `SPARK|FLINK|...` and job type in `QUERY|COMMAND|DAG|...`.*
* **SQL: add quote information from sqlparser-rs** [`#2259`](https://github.com/OpenLineage/OpenLineage/pull/2259) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds quote information from sqlparser-rs.*

### Fixed
* **Spark: update Jackson dependency to resolve `CVE-2022-1471`** [`#2185`](https://github.com/OpenLineage/OpenLineage/pull/2185) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Updates Gradle for Spark and Flink to 8.1.1. Upgrade Jackson `2.15.3`.*
* **Flink: avoid relying on Guava which can be missing during production runtime** [`#2296`](https://github.com/OpenLineage/OpenLineage/pull/2296) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Removes usage of Guava ImmutableList.*
* **Spark: exclude `commons-logging` transitive dependency from published jar** [`#2297`](https://github.com/OpenLineage/OpenLineage/pull/2297) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Ensures `commons-logging` is not shipped as this can lead to a version mismatch on the user's side.*

## [1.5.0](https://github.com/OpenLineage/OpenLineage/compare/1.4.1...1.5.0) - 2023-11-01
### Added
* **Flink: add Flink lineage for Cassandra Connectors** [`#2175`](https://github.com/OpenLineage/OpenLineage/pull/2175) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds Flink Cassandra source and sink visitors and Flink Cassandra Integration test.*
* **Spark: support `rdd` and `toDF` operations available in Spark Scala API** [`#2188`](https://github.com/OpenLineage/OpenLineage/pull/2188) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)   
    *Includes the first Scala integration test, fixes `ExternalRddVisitor` and adds support for extracting inputs from `MapPartitionsRDD` and `ParallelCollectionRDD` plan nodes.*
* **Spark: support Databricks Runtime 13.3** [`#2185`](https://github.com/OpenLineage/OpenLineage/pull/2185) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Modifies the Spark integration to support the latest Databricks Runtime version.*

### Changed
* **Airflow: loosen attrs and requests versions** [`#2107`](https://github.com/OpenLineage/OpenLineage/pull/2107) [@JDarDagran](https://github.com/JDarDagran)  
    *Lowers the version requirements for attrs and requests and removes an unnecessary dependency.*
* **dbt: render yaml configs lazily** [`#2221`](https://github.com/OpenLineage/OpenLineage/pull/2221) [@JDarDagran](https://github.com/JDarDagran)  
    *Don't render each entry in yaml files at start.* 

### Fixed
* **Airflow/Athena: change dataset name to its location** [`#2167`](https://github.com/OpenLineage/OpenLineage/pull/2167) [@sophiely](https://github.com/sophiely)  
    *Replaces the dataset and namespace with the data's physical location for more complete lineage across integrations.*
* **Python client: skip redaction in column lineage facet** [`#2177`](https://github.com/OpenLineage/OpenLineage/pull/2177) [@JDarDagran](https://github.com/JDarDagran)  
    *Redacted fields in `ColumnLineageDatasetFacetFieldsAdditionalInputFields` are now skipped.*
* **Spark: unify dataset naming for RDD jobs and Spark SQL** [`#2181`](https://github.com/OpenLineage/OpenLineage/pull/2181) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Use the same mechanism for RDD jobs to extract dataset identifier as used for Spark SQL.*
* **Spark: ensure a single `START` and a single `COMPLETE` event are sent** [`#2103`](https://github.com/OpenLineage/OpenLineage/pull/2103) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)   
    *For Spark SQL at least four events are sent triggered by different SparkListener methods. Each of them is required and used to collect facets unavailable elsewhere. However, there should be only one `START` and `COMPLETE` events emitted. Other events should be sent as `RUNNING`. Please keep in mind that Spark integration remains stateless to limit the memory footprint, and it is the backend responsibility to merge several Openlineage events into a meaningful snapshot of metadata changes.*

## [1.4.1](https://github.com/OpenLineage/OpenLineage/compare/1.3.1...1.4.1) - 2023-10-09
### Added
* **Client: allow setting client's endpoint via environment variable** [`#2151`](https://github.com/OpenLineage/OpenLineage/pull/2151) [@mars-lan](https://github.com/mars-lan)  
    *Enables setting this endpoint via environment variable because creating the client manually in Airflow is not possible.*
* **Flink: expand Iceberg source types** [`#2149`](https://github.com/OpenLineage/OpenLineage/pull/2149) [@HuangZhenQiu](https://github.com/HuangZhenQiu)  
    *Adds support for `FlinkIcebergSource` and `FlinkIcebergTableSource` for Flink Iceberg lineage.*
* **Spark: add debug facet** [`#2147`](https://github.com/OpenLineage/OpenLineage/pull/2147) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *An extra run facet containing some system details (e.g., OS, Java, Scala version), classpath (e.g., package versions, jars included in the Spark job), SparkConf (like openlineage entries except auth, specified extensions, etc.) and LogicalPlan details (execution tree nodes' names) are added to events emitted. SparkConf setting `spark.openlineage.debugFacet=enabled` needs to be set to include the facet. By default, the debug facet is disabled.*
* **Spark: enable Nessie REST catalog** [`#2165`](https://github.com/OpenLineage/OpenLineage/pull/2165) [@julwin](https://github.com/julwin)  
    *Adds support for Nessie catalog in Spark.*

## [1.3.1](https://github.com/OpenLineage/OpenLineage/compare/1.2.2...1.3.1) - 2023-10-03
### Added
* **Airflow: add some basic stats to the Airflow integration** [`#1845`](https://github.com/OpenLineage/OpenLineage/pull/1845) [@harels](https://github.com/harels)  
    *Uses the statsd component that already exists in the Airflow codebase and wraps the section that emits to event with a timer, as well as emitting a counter for exceptions in sending the event.*
* **Airflow: add columns as schema facet for `airflow.lineage.Table` (if defined)** [`#2138`](https://github.com/OpenLineage/OpenLineage/pull/2138) [@erikalfthan](https://github.com/erikalfthan)  
    *Adds columns (if set) from `airflow.lineage.Table` inlets/outlets to the OpenLineage Dataset.*
* **dbt: add SQLSERVER to supported dbt profile types** [`#2136`](https://github.com/OpenLineage/OpenLineage/pull/2136) [@erikalfthan](https://github.com/erikalfthan)  
    *Adds support for dbt-sqlserver, solving [#2129](https://github.com/OpenLineage/OpenLineage/issues/2129).*
* **Spark: support for latest 3.5** [`2118`](https://github.com/OpenLineage/OpenLineage/pull/2118) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Integration tests are now run on Spark 3.5. Also upgrades 3.3 branch to 3.3.3. Please note that `delta` and `iceberg` are not supported for Spark `3.5` at this time.*
* **Flink: expand iceberge source types** [`#2149`](https://github.com/OpenLineage/OpenLineage/pull/2149) [@HuangZhenQiu](https://github.com/HuangZhenQiu)
    *Add Iceberg Source and Iceberg Table Source for Flink Lineage.*

### Fixed
* **Airflow: fix find-links path in tox** [`#2139`](https://github.com/OpenLineage/OpenLineage/pull/2139) [@JDarDagran](https://github.com/JDarDagran)  
    *Fixes a broken link.*
* **Airflow: add more graceful logging when no OpenLineage provider installed** [`#2141`](https://github.com/OpenLineage/OpenLineage/pull/2141) [@JDarDagran](https://github.com/JDarDagran)  
    *Recognizes a failed import of `airflow.providers.openlineage` and adds more graceful logging to fix a corner case.*
* **Spark: fix bug in PathUtils' prepareDatasetIdentifierFromDefaultTablePath(CatalogTable) to correctly preserve scheme from CatalogTable's location** [`#2142`](https://github.com/OpenLineage/OpenLineage/pull/2142) [@d-m-h](https://github.com/d-m-h)  
    *Previously, the prepareDatasetIdentifierFromDefaultTablePath method would override the scheme with the value of "file" when constructing a dataset identifier. It now uses the scheme of the CatalogTable's URI for this. Thank you [@pawel-big-lebowski](https://github.com/pawel-big-lebowski) for the quick triage and suggested fix.* 

## [1.2.2](https://github.com/OpenLineage/OpenLineage/compare/1.1.0...1.2.2) - 2023-09-19
### Added
* **Spark: publish the `ProcessingEngineRunFacet` as part of the normal operation of the `OpenLineageSparkEventListener`** [`#2089`](https://github.com/OpenLineage/OpenLineage/pull/2089) [@d-m-h](https://github.com/d-m-h)  
    *Publishes the spec-defined `ProcessEngineRunFacet` alongside the custom `SparkVersionFacet` (for now).*
    *The `SparkVersionFacet` is deprecated and will be removed in a future release.*
* **Spark: capture and emit `spark.databricks.clusterUsageTags.clusterAllTags` variable from databricks environment** [`#2099`](https://github.com/OpenLineage/OpenLineage/pull/2099) [@Anirudh181001](https://github.com/Anirudh181001)  
    *Adds `spark.databricks.clusterUsageTags.clusterAllTags` to the list of environment variables captured from databricks.*
     
### Fixed
* **Common: support parsing dbt_project.yml without target-path** [`#2106`](https://github.com/OpenLineage/OpenLineage/pull/2106) [@tatiana](https://github.com/tatiana)  
    *As of dbt v1.5, usage of target-path in the dbt_project.yml file has been deprecated, now preferring a CLI flag or env var. It will be removed in a future version. This allows users to run `DbtLocalArtifactProcessor` in dbt projects that do not declare target-path.*
* **Proxy: fix Proxy chart** [`#2091`](https://github.com/OpenLineage/OpenLineage/pull/2091) [@harels](https://github.com/harels)  
    *Includes the proper image to deploy in the helm chart.*
* **Python: fix serde filtering** [`#2044`](https://github.com/OpenLineage/OpenLineage/pull/2044) [@xli-1026](https://github.com/xli-1026)  
    *Fixes the bug causing values in list objects to be filtered accidentally.*
* **Python: use non-deprecated `apiKey` if loading it from env variables** [`#2029`](https://github.com/OpenLineage/OpenLineage/pull/2029) [@mobuchowski](https://github.com/mobuchowski)  
    *Changes `api_key` to `apiKey` in `create_token_provider`.*
* **Spark: Improve RDDs on S3 integration.** [`#2039`](https://github.com/OpenLineage/OpenLineage/pull/2039) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Prepares integration test to access S3, fixes input dataset duplicates and includes other minor fixes.*
* **Flink: prevent sending `running` events after job completes** [`#2075`](https://github.com/OpenLineage/OpenLineage/pull/2075) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Flink checkpoint tracking thread was not getting stopped properly on job complete.*
* **Spark & Flink: Unify dataset naming from URI objects** [`#2083`](https://github.com/OpenLineage/OpenLineage/pull/2083) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Makes sure Spark and Flink generate same dataset identifiers for the same datasets by having a single implementation to generate dataset namespace and name.*
* **Spark: Databricks improvements** [`#2076`](https://github.com/OpenLineage/OpenLineage/pull/2076) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Filters unwanted events on databricks and adds an integration test to verify this. Adds integration tests to verify dataset naming on databricks runtime is correct when table location is specified. Adds integration test for wide transformation on delta tables.*

### Removed
* **SQL: remove sqlparser dependency from iface-java and iface-py** [`#2090`](https://github.com/OpenLineage/OpenLineage/pull/2090) [@JDarDagran](https://github.com/JDarDagran)  
   *Removes the dependency due to a breaking change in the latest release of the parser.*

## [1.1.0](https://github.com/OpenLineage/OpenLineage/compare/1.0.0...1.1.0) - 2023-08-23
### Added
* **Flink: create Openlineage configuration based on Flink configuration** [`#2033`](https://github.com/OpenLineage/OpenLineage/pull/2033) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Flink configuration entries starting with `openlineage.*` are passed to the Openlineage client.*
* **Java: add Javadocs to the Java client** [`#2004`](https://github.com/OpenLineage/OpenLineage/pull/2004) [@julienledem](https://github.com/julienledem)  
    *The client was missing some Javadocs.*
* **Spark: append output dataset name to a job name** [`#2036`](https://github.com/OpenLineage/OpenLineage/pull/2036) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Solves problem of multiple jobs, writing to different datasets while having the same job name. The feature is enabled by default and results in different job names and can be disabled by setting `spark.openlineage.jobName.appendDatasetName` to `false`.*
    *Unifies job names generated on the Databricks platform (using a dot job part separator instead of an underscore). The default behaviour can be altered with `spark.openlineage.jobName.replaceDotWithUnderscore`.*
* **Spark: support Spark 3.4.1** [`#2057`](https://github.com/OpenLineage/OpenLineage/pull/2057) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Bumps the latest Spark version to be covered in integration tests.*

### Fixed
* **Airflow: do not use database as fallback when no schema parsed** [`#2023`](https://github.com/OpenLineage/OpenLineage/pull/2023) [@mobuchowski](https://github.com/mobuchowski)  
    *Sets the schema to `None` in `TablesHierarchy` to skip filtering on the schema level in the information schema query.*
* **Flink: fix a bug when getting schema for `KafkaSink`** [`#2042`](https://github.com/OpenLineage/OpenLineage/pull/2042) [@pentium3](https://github.com/pentium3)  
   *Fixes the incomplete schema from `KafkaSinkVisitor` by changing the `KafkaSinkWrapper` to catch schemas of type `AvroSerializationSchema`.*
* **Spark: filter `CreateView` events** [`#1968`](https://github.com/OpenLineage/OpenLineage/pull/1968)[`#1987`](https://github.com/OpenLineage/OpenLineage/pull/1987) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Clears events generated by logical plans having `CreateView` nodes as root.*
* **Spark: fix `MERGE INTO` for delta tables identified by physical locations** [`#2026`](https://github.com/OpenLineage/OpenLineage/pull/2026)
    *Delta tables identified by physical locations were not properly recognized.*
* **Spark: fix incorrect naming of JDBC datasets** [`#2035`](https://github.com/OpenLineage/OpenLineage/pull/2035) [@mobuchowski](https://github.com/mobuchowski)  
    *Makes the namespace generated by the JDBC/Spark connector conform to the naming schema in the spec.*  
* **Spark: fix ignored event `adaptive_spark_plan` in Databricks** [`#2061`](https://github.com/OpenLineage/OpenLineage/pull/2061) [@algorithmy1](https://github.com/algorithmy1)  
    *Removes `adaptive_spark_plan` from the `excludedNodes` in `DatabricksEventFilter`.*

## [1.0.0](https://github.com/OpenLineage/OpenLineage/compare/0.30.1...1.0.0) - 2023-08-01
### Added
* **Airflow: convert lineage from legacy `File` definition** [`#2006`](https://github.com/OpenLineage/OpenLineage/pull/2006) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds coverage for `File` entity definition to enhance backwards compatibility.*

### Removed
* **Spec: remove facet ref from core** [`#1997`](https://github.com/OpenLineage/OpenLineage/pull/1997) [@JDarDagran](https://github.com/JDarDagran)  
    *Removes references to facets from the core spec that broke compatibility with JSON schema specification.*

### Changed 
* **Airflow: change log level to `DEBUG` when extractor isn't found** [`#2012`](https://github.com/OpenLineage/OpenLineage/pull/2012) [@kaxil](https://github.com/kaxil)  
    *Changes log level from `WARNING` to `DEBUG` when an extractor is not available.*
* **Airflow: make sure we cannot fail in thread despite direct execution** [`#2010`](https://github.com/OpenLineage/OpenLineage/pull/2010) [@mobuchowski](https://github.com/mobuchowski)  
    *Ensures the listener is not failing tasks, even in unlikely scenarios.*

### Fixed
* **Airflow: stop using reusable session by default, do not send full event on Snowflake complete** [`#2025`](https://github.com/OpenLineage/OpenLineage/pull/2025) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes the issue of the Snowflake connector clashing with `HttpTransport` by disabling automatic `requests` session reuse and not running `SnowflakeExtractor` again on job completion.*
* **Client: fix error message to avoid confusion** [`#2001`](https://github.com/OpenLineage/OpenLineage/pull/2001) [@mars-lan](https://github.com/mars-lan)  
    *Fixes the error message in `HttpTransport` in the case of a null URL.*

## [0.30.1](https://github.com/OpenLineage/OpenLineage/compare/0.29.2...0.30.1) - 2023-07-25
### Added
* **Flink: support Iceberg sinks** [`#1960`](https://github.com/OpenLineage/OpenLineage/pull/1960) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Detects output datasets when using an Iceberg table as a sink.*
* **Spark: column-level lineage for `merge into` on delta tables** [`#1958`](https://github.com/OpenLineage/OpenLineage/pull/1958) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Makes column-level lineage support `merge into` on Delta tables. Also refactors column-level lineage to deal with multiple Spark versions.*
* **Spark: column-level lineage for `merge into` on Iceberg tables** [`#1971`](https://github.com/OpenLineage/OpenLineage/pull/1971) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Makes column-level lineage support `merge into` on Iceberg tables.*
* **Spark: add support for Iceberg REST catalog** [`#1963`](https://github.com/OpenLineage/OpenLineage/pull/1963) [@juancappi](https://github.com/juancappi)  
    *Adds `rest` to the existing options of `hive` and `hadoop` in `IcebergHandler.getDatasetIdentifier()` to add support for Iceberg's `RestCatalog`.*
* **Airflow: add possibility to force direct-execution based on environment variable** [`#1934`](https://github.com/OpenLineage/OpenLineage/pull/1934) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds the option to use the direct-execution method on the Airflow listener when the existence of a non-SQLAlchemy-based Airflow event mechanism is confirmed. This happens when using Airflow 2.6 or when the `OPENLINEAGE_AIRFLOW_ENABLE_DIRECT_EXECUTION` environment variable exists.*
* **SQL: add support for Apple Silicon to `openlineage-sql-java`** [`#1981`](https://github.com/OpenLineage/OpenLineage/pull/1981) [@davidjgoss](https://github.com/davidjgoss)  
    *Expands the OS/architecture checks when compiling to produce a specific file for Apple Silicon. Also expands the corresponding OS/architecture checks when loading the binary at runtime from Java code.*
* **Spec: add facet deletion** [`#1975`](https://github.com/OpenLineage/OpenLineage/pull/1975) [@julienledem](https://github.com/julienledem)  
    *In order to add a mechanism for deleting job and dataset facets, adds a `{ _deleted: true }` object that can take the place of any job or dataset facet (but not run or input/output facets, which are valid only for a specific run).*
* **Client: add a file transport** [`#1891`](https://github.com/OpenLineage/OpenLineage/pull/1891) [@Alexkuva](https://github.com/Alexkuva)  
    *Creates a `FileTransport` and its configuration classes supporting append mode or write-new-file mode, which is especially useful when an object store does not support append mode, e.g. in the case of Databricks DBFS FUSE.*

### Changed
* **Airflow: do not run plugin if OpenLineage provider is installed** [`#1999`](https://github.com/OpenLineage/OpenLineage/pull/1999) [@JDarDagran](https://github.com/JDarDagran)  
    *Sets `OPENLINEAGE_DISABLED` to `true` if the provider is installed.*
* **Python: rename `config` to `config_class`** [`#1998`](https://github.com/OpenLineage/OpenLineage/pull/1998) [@mobuchowski](https://github.com/mobuchowski)  
    *Renames the `config` class variable to `config_class` to avoid potential conflict with the config instance.*

### Fixed
* **Airflow: add workaround for airflow-sqlalchemy event mechanism bug** [`#1959`](https://github.com/OpenLineage/OpenLineage/pull/1959) [@mobuchowski](https://github.com/mobuchowski)  
    *Due to known issues with the fork and thread model in the Airflow-SQLAlchemy-based event-delivery mechanism, a Kafka producer left alone does not emit a `COMPLETE`` event. This creates a producer for each event when we detect that we're under Airflow 2.3 - 2.5.*
* **Spark: fix custom environment variables facet** [`#1973`](https://github.com/OpenLineage/OpenLineage/pull/1973) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Enables sending the Spark environment variables facet in a non-deterministic way.*
* **Spark: filter unwanted Delta events** [`#1968`](https://github.com/OpenLineage/OpenLineage/pull/1968) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Clears events generated by logical plans having `Project` node as root.*
* **Python: allow modification of `openlineage.*` logging levels via environment variables** [`#1974`](https://github.com/OpenLineage/OpenLineage/pull/1974) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds `OPENLINEAGE_{CLIENT/AIRFLOW/DBT}_LOGGING` environment variables that can be set according to module logging levels and cleans up some logging calls in `openlineage-airflow`.*

## [0.29.2](https://github.com/OpenLineage/OpenLineage/compare/0.28.0...0.29.2) - 2023-06-30
### Added
* **Flink: support Flink version 1.17.1** [`#1947`](https://github.com/OpenLineage/OpenLineage/pull/1947) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for Flink versions 1.15.4, 1.16.2 and 1.17.1.*
* **Spark: support Spark 3.4** [`#1790`](https://github.com/OpenLineage/OpenLineage/pull/1790) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Introduces support for latest Spark version 3.4.0, along with 3.2.4 and 3.3.2.*
* **Spark: add Databricks platform integration test** [`#1928`](https://github.com/OpenLineage/OpenLineage/pull/1928) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a Spark integration test to verify behavior on Databricks to be run manually in CircleCI when needed.*
* **Spec: add static lineage event types** [`#1880`](https://github.com/OpenLineage/OpenLineage/pull/1880) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *As a first step in implementing static lineage, this adds new `DatasetEvent` and `JobEvent` types to the spec, along with support for the new types in the Python client.*

### Removed
* **Proxy: remove unused Golang client approach** [`#1926`](https://github.com/OpenLineage/OpenLineage/pull/1926) [@mobuchowski](https://github.com/mobuchowski)  
    *Removes the unused Golang proxy, rendered redundant by the fluentd proxy.*
* **Req: bump minimum supported Python version to 3.8** [`#1950`](https://github.com/OpenLineage/OpenLineage/pull/1950) [@mobuchowski](https://github.com/mobuchowski)  
    *Python 3.7 is at EOL. This bumps the minimum supported version to 3.8 to keep the project aligned with the Python EOL schedule.*

### Fixed
* **Flink: fix `KafkaSource` with `GenericRecord`** [`#1944`](https://github.com/OpenLineage/OpenLineage/pull/1944) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extract dataset schema from `KafkaSource` when `GenericRecord` deserialized is used.*
* **dbt: fix security vulnerabilities** [`#1945`](https://github.com/OpenLineage/OpenLineage/pull/1945) [@JDarDagran](https://github.com/JDarDagran)  
    *Fixes vulnerabilities in the dbt integration and integration tests.*

## [0.28.0](https://github.com/OpenLineage/OpenLineage/compare/0.27.2...0.28.0) - 2023-06-12
### Added
* **dbt: add Databricks compatibility** [`#1829`](https://github.com/OpenLineage/OpenLineage/pull/1829) [Ines70](https://github.com/Ines70)  
    *Enables launching OpenLineage with a Databricks profile.*

### Fixed
* **Fix type-checked marker and packaging** [`#1913`](https://github.com/OpenLineage/OpenLineage/pull/1913) [gaborbernat](https://github.com/gaborbernat)  
    *The client was not marking itself as type-annotated.*
* **Python client: add `schemaURL` to run event** [`#1917`](https://github.com/OpenLineage/OpenLineage/pull/1917) [gaborbernat](https://github.com/gaborbernat)
    *Adds the missing `schemaURL` to the client's `RunState` class.*

## [0.27.2](https://github.com/OpenLineage/OpenLineage/compare/0.27.1...0.27.2) - 2023-06-06
### Fixed
* **Python client: deprecate `client.from_environment`, do not skip loading config** [`#1908`](https://github.com/OpenLineage/OpenLineage/pull/1908) [@mobuchowski](https://github.com/mobuchowski)  
    *Deprecates the `OpenLineage.from_environment` method and recommends using the constructor instead.*

## [0.27.1](https://github.com/OpenLineage/OpenLineage/compare/0.26.0...0.27.1) - 2023-06-05
### Added
* **Python client: add emission filtering mechanism and exact, regex filters** [`#1878`](https://github.com/OpenLineage/OpenLineage/pull/1878) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds configurable job-name filtering to the Python client. Filters can be exact-match- or regex-based. Events will not be sent in the case of matches.*

### Fixed
* **Spark: fix column lineage for aggregate queries on databricks** [`#1867`](https://github.com/OpenLineage/OpenLineage/pull/1867) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Aggregate queries on databricks did not return column lineage.*
* **Airflow: fix unquoted `[` and `]` in Snowflake URIs** [`#1883`](https://github.com/OpenLineage/OpenLineage/pull/1883) [@JDarDagran](https://github.com/JDarDagran)  
    *Snowflake connections containing one of `[` or `]` were causing `urllib.parse.urlparse` to fail.*

## [0.26.0](https://github.com/OpenLineage/OpenLineage/compare/0.25.0...0.26.0) - 2023-05-18
### Added
* **Proxy: Fluentd proxy support (experimental)** [`#1757`](https://github.com/OpenLineage/OpenLineage/pull/1757) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a Fluentd data collector as a proxy to buffer Openlineage events and send them to multiple backends (among many other purposes). Also implements a Fluentd Openlineage parser to validate incoming HTTP events at the beginning of the pipeline. See the [readme](https://github.com/OpenLineage/OpenLineage/tree/main/proxy/fluentd) file for more details.*

### Changed
* **Python client: use Hatchling over setuptools to orchestrate Python env setup** [`#1856`](https://github.com/OpenLineage/OpenLineage/pull/1856) [@gaborbernat](https://github.com/gaborbernat)  
    *Replaces setuptools with Hatchling for building the backend. Also includes a number of fixes, including to type definitions in `transport` and elsewhere.*

### Fixed
* **Spark: support single file datasets** [`#1855`](https://github.com/OpenLineage/OpenLineage/pull/1855) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes the naming of single file datasets so they are no longer named using the parent directory's path: `spark.read.csv('file.csv')`.*
* **Spark: fix `logicalPlan` serialization issue on Databricks** [`#1858`](https://github.com/OpenLineage/OpenLineage/pull/1858) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)   
    *Disables the `spark_unknown` facet by default to turn off serialization of `logicalPlan`.*

## [0.25.0](https://github.com/OpenLineage/OpenLineage/compare/0.24.0...0.25.0) - 2023-05-15
### Added
* **Spark: add Spark/Delta `merge into` support** [`#1823`](https://github.com/OpenLineage/OpenLineage/pull/1823) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for `merge into` queries.*

### Fixed
* **Spark: fix JDBC query handling** [`#1808`](https://github.com/OpenLineage/OpenLineage/pull/1808) [@nataliezeller1](https://github.com/nataliezeller1)  
    *Makes query handling more tolerant of variations in syntax and formatting.*
* **Spark: filter Delta adaptive plan events** [`#1830`](https://github.com/OpenLineage/OpenLineage/pull/1830) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extends the `DeltaEventFilter` class to filter events in cases where rewritten queries in adaptive Spark plans generate extra events.*
* **Spark: fix Java class cast exception** [`#1844`](https://github.com/OpenLineage/OpenLineage/pull/1844) [@Anirudh181001](https://github.com/Anirudh181001)  
    *Fixes the error caused by the `OpenLineageRunEventBuilder` when it cast the Spark scheduler's `ShuffleMapStage` to boolean.*
* **Flink: include missing fields of Openlineage events** [`#1840`](https://github.com/OpenLineage/OpenLineage/pull/1840) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *Enriches Flink events so that missing `eventTime`, `runId` and `job` elements no longer produce errors.*

## [0.24.0](https://github.com/OpenLineage/OpenLineage/compare/0.23.0...0.24.0) - 2023-05-02
### Added
* **Support custom transport types** [`#1795`](https://github.com/OpenLineage/OpenLineage/pull/1795) [@nataliezeller1](https://github.com/nataliezeller1)  
    *Adds a new interface, `TransportBuilder`, for creating custom transport types without having to modify core components of OpenLineage.*
* **Airflow: dbt Cloud integration** [`#1418`](https://github.com/OpenLineage/OpenLineage/pull/1418) [@howardyoo](https://github.com/howardyoo)  
    *Adds a new OpenLineage extractor for dbt Cloud that uses the dbt Cloud hook provided by Airflow to communicate with dbt Cloud via its API.*
* **Spark: support dataset name modification using regex** [`#1796`](https://github.com/OpenLineage/OpenLineage/pull/1796) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *It is a common scenario to write Spark output datasets with a location path ending with `/year=2023/month=04`. The Spark parameter `spark.openlineage.dataset.removePath.pattern` introduced here allows for removing certain elements from a path with a regex pattern.*
* **Spark: filter adaptive plan events** [`#1830`](https://github.com/OpenLineage/OpenLineage/pull/1830) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *When spark plan is optimized, it is rewritten into adaptive plan which lead to duplicate Openlineage events: per normal and per adaptive plan. This changes filters the latter one.*

### Fixed
* **Spark: catch exception when trying to obtain details of non-existing table.** [`#1798`](https://github.com/OpenLineage/OpenLineage/pull/1798) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
    *This mostly happens when getting table details on START event while the table is still not created.*
* **Spark: LogicalPlanSerializer** [`#1792`](https://github.com/OpenLineage/OpenLineage/pull/1792) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Changes `LogicalPlanSerializer` to make use of non-shaded Jackson classes in order to serialize `LogicalPlans`. Note: class names are no longer serialized.* 
* **Flink: fix Flink CI** [`#1801`](https://github.com/OpenLineage/OpenLineage/pull/1801) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Specifies an older image version that succeeds on CI in order to fix the Flink integration.*

## [0.23.0](https://github.com/OpenLineage/OpenLineage/compare/0.22.0...0.23.0) - 2023-04-20
### Added
* **SQL: parser improvements to support: `copy into`, `create stage`, `pivot`** [`#1742`](https://github.com/OpenLineage/OpenLineage/pull/1742) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for additional syntax available in sqlparser-rs.*
* **dbt: add support for snapshots** [`#1787`](https://github.com/OpenLineage/OpenLineage/pull/1787) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds support for this special kind of table representing type-2 Slowly Changing Dimensions.*

### Changed
* **Spark: change custom column lineage visitors** [`#1788`](https://github.com/OpenLineage/OpenLineage/pull/1788) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Makes the `CustomColumnLineageVisitor` interface public to support custom column lineage.*

### Fixed
* **Spark: fix null pointer in `JobMetricsHolder`** [`#1786`](https://github.com/OpenLineage/OpenLineage/pull/1786) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds a null check before running `put` to fix a NPE occurring in `JobMetricsHolder`*
* **SQL: fix query with table generator** [`#1783`](https://github.com/OpenLineage/OpenLineage/pull/1783) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Allows `TableFactor::TableFunction` to support queries containing table functions.*
* **SQL: fix rust code style bug** [`#1785`](https://github.com/OpenLineage/OpenLineage/pull/1785) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes a minor style issue in `visitor.rs`.*

### Removed
* **Airflow: Remove explicit `pass` from several `extract_on_complete` methods** [`#1771`](https://github.com/OpenLineage/OpenLineage/pull/1771) [JDarDagran](https://github.com/JDarDagran)  
    *Removes the code from three extractors.*

## [0.22.0](https://github.com/OpenLineage/OpenLineage/compare/0.21.1...0.22.0) - 2023-04-03
### Added
* **Spark: properties facet** [`#1717`](https://github.com/OpenLineage/OpenLineage/pull/1717) [@tnazarew](https://github.com/tnazarew)    
    *Adds a new facet to capture specified Spark properties.*
* **SQL: SQLParser supports `alter`, `truncate` and `drop` statements** [`#1695`](https://github.com/OpenLineage/OpenLineage/pull/1695) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for the statements to the parser.*
* **Common/SQL: provide public interface for openlineage_sql package** [`#1727`](https://github.com/OpenLineage/OpenLineage/pull/1727) [@JDarDagran](https://github.com/JDarDagran)  
    *Provides a `.pyi` public interface file for providing typing hints.*
* **Java client: add configurable headers to HTTP transport** [`#1718`](https://github.com/OpenLineage/OpenLineage/pull/1718) [@tnazarew](https://github.com/tnazarew)    
    *Adds custom header handling to `HttpTransport` and the Spark integration.*
* **Python client: create client from dictionary** [`#1745`](https://github.com/OpenLineage/OpenLineage/pull/1745) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds a new `from_dict` method to the Python client to support creating it from a dictionary.*

### Changed
* **Spark: remove URL parameters for JDBC namespaces** [`#1708`](https://github.com/OpenLineage/OpenLineage/pull/1708) [@tnazarew](https://github.com/tnazarew)      
    *Makes the namespace value from an event conform to the naming convention specified in* [Naming.md](https://github.com/OpenLineage/OpenLineage/blob/main/spec/Naming.md).
* **Airflow: make `OPENLINEAGE_DISABLED` case-insensitive** [`#1705`](https://github.com/OpenLineage/OpenLineage/pull/1705) [@jedcunningham](https://github.com/jedcunningham)  
    *Makes the environment variable for disabling OpenLineage in the Python client and Airflow integration case-insensitive.*

### Fixed
* **Spark: fix missing BigQuery class in column lineage** [`#1698`](https://github.com/OpenLineage/OpenLineage/pull/1698) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *The Spark integration now checks if the BigQuery classes are available on the classpath before attempting to use them.*
* **DBT: throw `UnsupportedDbtCommand` when finding unsupported entry in `args.which`** [`#1724`](https://github.com/OpenLineage/OpenLineage/pull/1724) [@JDarDagran](https://github.com/JDarDagran)  
    *Adjusts the `dbt-ol` script to detect DBT commands in `run_results.json` only.*

### Removed
* **Spark: remove unnecessary warnings for column lineage** [`#1700`](https://github.com/OpenLineage/OpenLineage/pull/1700) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Removes the warnings about `OneRowRelation` and `LocalRelation` nodes.*
* **Spark: remove deprecated configs** [`#1711`](https://github.com/OpenLineage/OpenLineage/pull/1711) [@tnazarew](https://github.com/tnazarew)    
    *Removes support for deprecated configs.*

## [0.21.1](https://github.com/OpenLineage/OpenLineage/compare/0.20.6...0.21.1) - 2023-03-02
### Added
* **Clients: add `DEBUG` logging of events to transports** [`#1633`](https://github.com/OpenLineage/OpenLineage/pull/1633) [@mobuchowski](https://github.com/mobuchowski)  
    *Ensures that the `DEBUG` loglevel on properly configured loggers will always log events, regardless of the chosen transport.*
* **Spark: add `CustomEnvironmentFacetBuilder` class** [`#1545`](https://github.com/OpenLineage/OpenLineage/pull/1545) ***New contributor*** [@Anirudh181001](https://github.com/Anirudh181001)  
    *Enables the capture of custom environment variables from Spark.*
* **Spark: introduce the new output visitors `AlterTableAddPartitionCommandVisitor` and `AlterTableSetLocationCommandVisitor`** [`#1629`](https://github.com/OpenLineage/OpenLineage/pull/1629) ***New contributor*** [@nataliezeller1](https://github.com/nataliezeller1)  
    *Adds visitors for extracting table names from the Spark commands `AlterTableAddPartitionCommand` and `AlterTableSetLocationCommand`. The intended use case is a custom transport for the OpenMetadata lineage API.*
* **Spark: add column lineage for JDBC relations** [`#1636`](https://github.com/OpenLineage/OpenLineage/pull/1636) [@tnazarew](https://github.com/tnazarew)  
    *Adds column lineage information to JDBC events with data extracted from query by the SQL parser.*
* **SQL: add linux-aarch64 native library to Java SQL parser** [`#1664`](https://github.com/OpenLineage/OpenLineage/pull/1664) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds a Linux-ARM version of the native library. The Java SQL parser interface had only Linux-x64 and MacOS universal binary variants previously.*

### Changed
* **Airflow: get table database in Athena extractor** [`#1631`](https://github.com/OpenLineage/OpenLineage/pull/1631) ***New contributor*** [@rinzool](https://github.com/rinzool)  
    *Changes the extractor to get a table's database from the `table.schema` field or the operator default if the field is `None`.*

### Fixed
* **dbt: add dbt `seed` to the list of dbt-ol events** [`#1649`](https://github.com/OpenLineage/OpenLineage/pull/1649) ***New contributor*** [@pohek321](https://github.com/pohek321)  
    *Ensures that `dbt-ol test` no longer fails when run against an event seed.*
* **Spark: make column lineage extraction in Spark support caching** [`#1634`](https://github.com/OpenLineage/OpenLineage/pull/1634) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Collect column lineage from Spark logical plans that contain cached datasets.*
* **Spark: add support for a deprecated config** [`#1586`](https://github.com/OpenLineage/OpenLineage/pull/1586) [@tnazarew](https://github.com/tnazarew)  
    *Maps the deprecated `spark.openlineage.url` to `spark.openlineage.transport.url`.*
* **Spark: add error message in case of null in url** [`#1590`](https://github.com/OpenLineage/OpenLineage/pull/1590) [@tnazarew](https://github.com/tnazarew)  
    *Improves error logging in the case of undefined URLs.*
* **Spark: collect complete event for really quick Spark jobs** [`#1650`](https://github.com/OpenLineage/OpenLineage/pull/1650) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)   
    *Improves the collecting of OpenLineage events on SQL complete in the case of quick operations.*
* **Spark: fix input/outputs for one node `LogicalRelation` plans** [`#1668`](https://github.com/OpenLineage/OpenLineage/pull/1668) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *For simple queries like `select col1, col2 from my_db.my_table` that do not write output, 
    the Spark plan contained just a single node, which was wrongly treated as both 
    an input and output dataset.*
* **SQL: fix file existence check in build script for openlineage-sql-java** [`#1613`](https://github.com/OpenLineage/OpenLineage/pull/1613) [@sekikn](https://github.com/sekikn)  
    *Ensures that the build script works if the library is compiled solely for Linux.*

### Removed
* **Airflow: remove `JobIdMapping` and update macros to better support Airflow version 2+** [`#1645`](https://github.com/OpenLineage/OpenLineage/pull/1645) [@JDarDagran](https://github.com/JDarDagran)  
    *Updates macros to use `OpenLineageAdapter`'s method to generate deterministic run UUIDs because using the `JobIdMapping` utility is incompatible with Airflow 2+.*

### Added

* Spark: column lineage for JDBC relations [`#1636`](https://github.com/OpenLineage/OpenLineage/pull/1636) [@tnazarew](https://github.com/tnazarew)
  * Adds column lineage info to JDBC events with data extracted form query by OL SQL parser

## [0.20.6](https://github.com/OpenLineage/OpenLineage/compare/0.20.4...0.20.6) - 2023-02-10
### Added
* Airflow: add new extractor for `FTPFileTransmitOperator` [`#1603`](https://github.com/OpenLineage/OpenLineage/pull/1601) [@sekikn](https://github.com/sekikn)  
    *Adds a new extractor for this Airflow operator serving legacy systems.*

### Changed
* Airflow: make extractors for async operators work [`#1601`](https://github.com/OpenLineage/OpenLineage/pull/1601) [@JDarDagran](https://github.com/JDarDagran)  
    *Sends a deterministic Run UUID for Airflow runs.*

### Fixed
* dbt: render actual profile only in profiles.yml [`#1599`](https://github.com/OpenLineage/OpenLineage/pull/1599) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds an `include_section` argument for the Jinja render method to include only one profile if needed.*
* dbt: make `compiled_code` optional [`#1595`](https://github.com/OpenLineage/OpenLineage/pull/1595) [@JDarDagran](https://github.com/JDarDagran)  
    *Makes `compiled_code` optional for manifest > v7.*

## [0.20.4](https://github.com/OpenLineage/OpenLineage/compare/0.19.2...0.20.4) - 2023-02-07
### Added
* Airflow: add new extractor for `GCSToGCSOperator` [`#1495`](https://github.com/OpenLineage/OpenLineage/pull/1495) [@sekikn](https://github.com/sekikn)  
    *Adds a new extractor for this operator.*
* Flink: resolve topic names from regex, support 1.16.0 [`#1522`](https://github.com/OpenLineage/OpenLineage/pull/1522) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for Flink 1.16.0 and makes the integration resolve topic names from Kafka topic patterns.*
* Proxy: implement lineage event validator for client proxy [`#1469`](https://github.com/OpenLineage/OpenLineage/pull/1469) [@fm100](https://github.com/fm100)  
    *Implements logic in the proxy (which is still in development) for validating and handling lineage events.*

### Changed
* CI: use `ruff` instead of flake8, isort, etc., for linting and formatting [`#1526`](https://github.com/OpenLineage/OpenLineage/pull/1526) [@mobuchowski](https://github.com/mobuchowski)  
    *Adopts the `ruff` package, which combines several linters and formatters into one fast binary.*

### Fixed
* Airflow: make the Trino catalog non-mandatory [`#1572`](https://github.com/OpenLineage/OpenLineage/pull/1572) [@JDarDagran](https://github.com/JDarDagran)  
    *Makes the Trino catalog optional in the Trino extractor.*
* Common: add explicit SQL dependency [`#1532`](https://github.com/OpenLineage/OpenLineage/pull/1532) [@mobuchowski](https://github.com/mobuchowski)  
    *Addresses a 0.19.2 breaking change to the GE integration by including the SQL dependency explicitly.*
* DBT: adjust `tqdm` logging in `dbt-ol` [`#1549`](https://github.com/OpenLineage/OpenLineage/pull/1549) [@JdarDagran](https://github.com/JDarDagran)  
    *Adjusts `tqdm` to show the correct number of iterations and adds START events for parent runs.*
* DBT: fix typo in log output [`#1493`](https://github.com/OpenLineage/OpenLineage/pull/1493) [@denimalpaca](https://github.com/denimalpaca)  
    *Fixes 'emittled' typo in log output.*
* Great Expectations/Airflow: follow Snowflake dataset naming rules [`#1527`](https://github.com/OpenLineage/OpenLineage/pull/1527) [@mobuchowski](https://github.com/mobuchowski)  
    *Normalizes Snowflake dataset and datasource naming rules among DBT/Airflow/GE; canonizes old Snowflake account paths around making them all full-size with account, region and cloud names.*
* Java and Python Clients: Kafka does not initialize properties if they are empty; check and notify about Confluent-Kafka requirement [`#1556`](https://github.com/OpenLineage/OpenLineage/pull/1556) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes the failure to initialize `KafkaTransport` in the Java client and adds an exception if the required `confluent-kafka` module is missing from the Python client.*
* Spark: add square brackets for list-based Spark configs [`#1507`](https://github.com/OpenLineage/OpenLineage/pull/1507) [@Varunvaruns9](https://github.com/Varunvaruns9)  
    *Adds a condition to treat configs with `[]` as lists. Note: `[]` will be required for list-based configs starting with 0.21.0.*
* Spark: fix several Spark/BigQuery-related issues [`#1557`](https://github.com/OpenLineage/OpenLineage/pull/1557) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes the assumption that a version is always a number; adds support for `HadoopMapReduceWriteConfigUtil`; makes the integration access `BigQueryUtil` and `getTableId` using reflection, which supports all BigQuery versions; makes logs provide the full serialized LogicalPlan on `debug`.*
* SQL: only report partial failures [`#1479](https://github.com/OpenLineage/OpenLineage/pull/1479) [@mobuchowski](https://github.com/mobuchowski)  
    *Changes the parser so it reports partial failures instead of failing the whole extraction.*

## [0.19.2](https://github.com/OpenLineage/OpenLineage/compare/0.18.0...0.19.2) - 2023-01-04
### Added
* Airflow: add Trino extractor [`#1288`](https://github.com/OpenLineage/OpenLineage/pull/1288) [@sekikn](https://github.com/sekikn)  
    *Adds a Trino extractor to the Airflow integration.*
* Airflow: add `S3FileTransformOperator` extractor [`#1450`](https://github.com/OpenLineage/OpenLineage/pull/1450) [@sekikn](https://github.com/sekikn)  
    *Adds an `S3FileTransformOperator` extractor to the Airflow integration.*
* Airflow: add standardized run facet [`#1413`](https://github.com/OpenLineage/OpenLineage/pull/1413) [@JDarDagran](https://github.com/JDarDagran)  
    *Creates one standardized run facet for the Airflow integration.*
* Airflow: add `NominalTimeRunFacet` and `OwnershipJobFacet` [`#1410`](https://github.com/OpenLineage/OpenLineage/pull/1410) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds `nominalEndTime` and `OwnershipJobFacet` fields to the Airflow integration.*
* dbt: add support for postgres datasources [`#1417`](https://github.com/OpenLineage/OpenLineage/pull/1417) [@julienledem](https://github.com/julienledem)  
    *Adds the previously unsupported postgres datasource type.*
* Proxy: add client-side proxy (skeletal version) [`#1439`](https://github.com/OpenLineage/OpenLineage/pull/1439) [`#1420`](https://github.com/OpenLineage/OpenLineage/pull/1420) [@fm100](https://github.com/fm100)  
    *Implements a skeletal version of a client-side proxy.*
* Proxy: add CI job to publish Docker image [`#1086`](https://github.com/OpenLineage/OpenLineage/pull/1086) [@wslulciuc](https://github.com/wslulciuc)   
    *Includes a script to build and tag the image plus jobs to verify the build on every CI run and publish to Docker Hub.*
* SQL: add `ExtractionErrorRunFacet` [`#1442`](https://github.com/OpenLineage/OpenLineage/pull/1442) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds a facet to the spec to reflect internal processing errors, especially failed or incomplete parsing of SQL jobs.*
* SQL: add column-level lineage to SQL parser [`#1432`](https://github.com/OpenLineage/OpenLineage/pull/1432) [`#1461`](https://github.com/OpenLineage/OpenLineage/pull/1461) [@mobuchowski](https://github.com/mobuchowski) [@StarostaGit](https://github.com/StarostaGit)  
    *Adds support for extracting column-level lineage from SQL statements in the parser, including adjustments to Rust-Python and Rust-Java interfaces and the Airflow integration's SQL extractor to make use of the feature. Also includes more tests, removal of the old parser, and removal of the common-build cache in CI (which was breaking the parser).*
* Spark: pass config parameters to the OL client [`#1383`](https://github.com/OpenLineage/OpenLineage/pull/1383) [@tnazarew](https://github.com/tnazarew)  
    *Adds a mechanism for making new lineage consumers transparent to the integration, easing the process of setting up new types of consumers.*

### Fixed
* Airflow: fix `collect_ignore`, add flags to Pytest for cleaner output [`#1437`](https://github.com/OpenLineage/OpenLineage/pull/1437) [@JDarDagran](https://github.com/JDarDagran)  
    *Removes the `extractors` directory from the ignored list, improving unit testing.*
* Spark & Java client: fix README typos [@versaurabh](https://github.com/versaurabh)  
    *Fixes typos in the SPDX license headers.*


## [0.18.0](https://github.com/OpenLineage/OpenLineage/compare/0.17.0...0.18.0) - 2022-12-08
### Added
* Airflow: support `SQLExecuteQueryOperator` [`#1379`](https://github.com/OpenLineage/OpenLineage/pull/1379) [@JDarDagran](https://github.com/JDarDagran)  
    *Changes the `SQLExtractor` and adds support for the dynamic assignment of extractors based on `conn_type`.*
* Airflow: introduce a new extractor for `SFTPOperator` [`#1263`](https://github.com/OpenLineage/OpenLineage/pull/1263) [@sekikn](https://github.com/sekikn)  
    *Adds an extractor for tracing file transfers between local file systems.*
* Airflow: add Sagemaker extractors [`#1136`](https://github.com/OpenLineage/OpenLineage/pull/1136) [@fhoda](https://github.com/fhoda)  
    *Creates extractors for `SagemakerProcessingOperator` and `SagemakerTransformOperator`.*
* Airflow: add S3 extractor for Airflow operators [`#1166`](https://github.com/OpenLineage/OpenLineage/pull/1166) [@fhoda](https://github.com/fhoda)  
    *Creates an extractor for the `S3CopyObject` in the Airflow integration.*  
* Airflow: implement DagRun listener [`#1286`](https://github.com/OpenLineage/OpenLineage/pull/1286) [@mobuchowski](https://github.com/mobuchowski)  
    *OpenLineage integration will now explicitly emit DagRun start and DagRun complete or DagRun failed events, which allows precise tracking of single dags.*
* Spec: add spec file for `ExternalQueryRunFacet` [`#1262`](https://github.com/OpenLineage/OpenLineage/pull/1262) [@howardyoo](https://github.com/howardyoo)  
    *Adds a spec file to make this facet available for the Java client. Includes a README*
* Docs: add a TSC doc [`#1303`](https://github.com/OpenLineage/OpenLineage/pull/1303) [@merobi-hub](https://github.com/merobi-hub)  
    *Adds a document listing the members of the Technical Steering Committee.*

### Changed
* Spark: enable usage of other Transports via Spark configuration [`#1383`](https://github.com/OpenLineage/OpenLineage/pull/1383) [@tnazarew](https://github.com/tnazarew)
    * OL client argument parsing moved from Spark Integration to java client

### Fixed
* Spark: improve Databricks to send better events [`#1330`](https://github.com/OpenLineage/OpenLineage/pull/1330) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Filters unwanted events and provides a meaningful job name.*
* Spark-Bigquery: fix a few of the common errors [`#1377`](https://github.com/OpenLineage/OpenLineage/pull/1377) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes a few of the common issues with the Spark-Bigquery integration and adds an integration test and configures CI.*
* Python: validate `eventTime` field in Python client [`#1355`](https://github.com/OpenLineage/OpenLineage/pull/1355) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Validates the `eventTime` of a `RunEvent` within the client library.*
* Databricks: Handle Databricks Runtime 11.3 changes to `DbFsUtils` constructor [`#1351`](https://github.com/OpenLineage/OpenLineage/pull/1351) [@wjohnson](https://github.com/wjohnson)  
    *Recaptures lost mount point information from the `DatabricksEnvironmentFacetBuilder` and environment-properties facet by looking at the number of parameters in the `DbFsUtils` constructor to determine the runtime version.*

## [0.17.0](https://github.com/OpenLineage/OpenLineage/compare/0.16.1...0.17.0) - 2022-11-16
### Added
* Spark: support latest Spark 3.3.1 [`#1183`](https://github.com/OpenLineage/OpenLineage/pull/1183) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds support for the latest Spark 3.3.1 version.*
* Spark: add Kinesis Transport and support config Kinesis in Spark integration [`#1200`](https://github.com/OpenLineage/OpenLineage/pull/1200) [@yogayang](https://github.com/yogyang)  
    *Adds support for sending to Kinesis from the Spark integration.* 
* Spark: Disable specified facets [`#1271`](https://github.com/OpenLineage/OpenLineage/pull/1271) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds the ability to disable specified facets from generated OpenLineage events.*
* Python: add facets implementation to Python client [`#1233`](https://github.com/OpenLineage/OpenLineage/pull/1233) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Adds missing facets to the Python client.*
* SQL: add Rust parser interface [`#1172`](https://github.com/OpenLineage/OpenLineage/pull/1172) [@StarostaGit](https://github.com/StarostaGit) [@mobuchowski](https://github.com/mobuchowski)  
    *Implements a Java interface in the Rust SQL parser, including a build script, native library loading mechanism, CI support and build fixes.*
* Proxy: add helm chart for the proxy backed [`#1068`](https://github.com/OpenLineage/OpenLineage/pull/1068) [@wslulciuc](https://github.com/wslulciuc)  
    *Adds a helm chart for deploying the proxy backend on Kubernetes.*
* Spec: include possible facets usage in spec [`#1249`](https://github.com/OpenLineage/OpenLineage/pull/1249) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Extends the `facets` definition with a list of available facets.*
* Website: publish YML version of spec to website [`#1300`](https://github.com/OpenLineage/OpenLineage/pull/1300) [@rossturk](https://github.com/rossturk)  
    *Adds configuration necessary to make the OpenLineage website auto-generate openAPI docs when the spec is published there.*
* Docs: update language on nominating new committers [`#1270`](https://github.com/OpenLineage/OpenLineage/pull/1270) [@rossturk](https://github.com/rossturk)  
    *Updates the governance language to reflect the new policy on nominating committers.*

### Changed
* Website: publish spec into new website repo location [`#1295`](https://github.com/OpenLineage/OpenLineage/pull/1295) [@rossturk](https://github.com/rossturk)  
    *Creates a new deploy key, adds it to CircleCI & GitHub, and makes the necessary changes to the `release.sh` script.*
* Airflow: change how pip installs packages in tox environments [`#1302`](https://github.com/OpenLineage/OpenLineage/pull/1302) [@JDarDagran](https://github.com/JDarDagran)  
    *Use deprecated resolver and constraints files provided by Airflow to avoid potential issues caused by pip's new resolver.*

### Fixed
* Airflow: fix README for running integration test [`#1238`](https://github.com/OpenLineage/OpenLineage/pull/1238) [@sekikn](https://github.com/sekikn)  
    *Updates the README for consistency with supported Airflow versions.*
* Airflow: add `task_instance` argument to `get_openlineage_facets_on_complete` [`#1269`](https://github.com/OpenLineage/OpenLineage/pull/1269) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds the `task_instance` argument to `DefaultExtractor`.*
* Java client: fix up all artifactory paths [`#1290`](https://github.com/OpenLineage/OpenLineage/pull/1290) [@harels](https://github.com/harels)  
    *Not all artifactory paths were changed in the build CI script in a previous PR.*
* Python client: fix Mypy errors and adjust to PEP 484 [`#1264`](https://github.com/OpenLineage/OpenLineage/pull/1264) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds a `--no-namespace-packages` argument to the Mypy command and adjusts code to PEP 484.*
* Website: release all specs since `last_spec_commit_id`, not just HEAD~1 [`#1298`](https://github.com/OpenLineage/OpenLineage/pull/1298) [@rossturk](https://github.com/rossturk)  
    *The script now ships all specs that have changed since `.last_spec_commit_id`.*

### Removed
* Deprecate HttpTransport.Builder in favor of HttpConfig [`#1287`](https://github.com/OpenLineage/OpenLineage/pull/1287) [@collado-mike](https://github.com/collado-mike)  
    *Deprecates the Builder in favor of HttpConfig only and replaces the existing Builder implementation by delegating to the HttpConfig.*

## [0.16.1](https://github.com/OpenLineage/OpenLineage/compare/0.15.1...0.16.1) - 2022-11-03
### Added
* Airflow: add `dag_run` information to Airflow version run facet [`#1133`](https://github.com/OpenLineage/OpenLineage/pull/1133) [@fm100](https://github.com/fm100)  
    *Adds the Airflow DAG run ID to the `taskInfo` facet, making this additional information available to the integration.*
* Airflow: add `LoggingMixin` to extractors [`#1149`](https://github.com/OpenLineage/OpenLineage/pull/1149) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds a `LoggingMixin` class to the custom extractor to make the output consistent with general Airflow and OpenLineage logging settings.*
* Airflow: add default extractor [`#1162`](https://github.com/OpenLineage/OpenLineage/pull/1162) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds a `DefaultExtractor` to support the default implementation of OpenLineage for external operators without the need for custom extractors.*
* Airflow: add `on_complete` argument in `DefaultExtractor` [`#1188`](https://github.com/OpenLineage/OpenLineage/pull/1188) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds support for running another method on `extract_on_complete`.*
* SQL: reorganize the library into multiple packages [`#1167`](https://github.com/OpenLineage/OpenLineage/pull/1167) [@StarostaGit](https://github.com/StarostaGit) [@mobuchowski](https://github.com/mobuchowski)   
    *Splits the SQL library into a Rust implementation and foreign language bindings, easing the process of adding language interfaces. Also contains CI fix.*

### Changed
* Airflow: move `get_connection_uri` as extractor's classmethod [`#1169`](https://github.com/OpenLineage/OpenLineage/pull/1169) [@JDarDagran](https://github.com/JDarDagran)  
    *The `get_connection_uri` method allowed for too many params, resulting in unnecessarily long URIs. This changes the logic to whitelisting per extractor.*
* Airflow: change `get_openlineage_facets_on_start/complete` behavior [`#1201`](https://github.com/OpenLineage/OpenLineage/pull/1201) [@JDarDagran](https://github.com/JDarDagran)  
    *Splits up the method for greater legibility and easier maintenance.*

### Fixed
* Airflow: always send SQL in `SqlJobFacet` as a string [`#1143`](https://github.com/OpenLineage/OpenLineage/pull/1143) [@mobuchowski](https://github.com/mobuchowski)  
    *Changes the data type of `query` from array to string to an fix error in the `RedshiftSQLOperator`.* 
* Airflow: include `__extra__` case when filtering URI query params [`#1144`](https://github.com/OpenLineage/OpenLineage/pull/1144) [@JDarDagran](https://github.com/JDarDagran)  
    *Includes the `conn.EXTRA_KEY` in the `get_connection_uri` method to avoid exposing secrets in URIs via the `__extra__` key.*  
* Airflow: enforce column casing in `SQLCheckExtractor`s [`#1159`](https://github.com/OpenLineage/OpenLineage/pull/1159) [@denimalpaca](https://github.com/denimalpaca)  
    *Uses the parent extractor's `_is_uppercase_names` property to determine if the column should be upper cased in the `SQLColumnCheckExtractor`'s `_get_input_facets()` method.*
* Spark: prevent exception when no schema provided [`#1180`](https://github.com/OpenLineage/OpenLineage/pull/1180) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Prevents evaluation of column lineage when the `schemFacet` is `null`.*
* Great Expectations: add V3 API compatibility [`#1194`](https://github.com/OpenLineage/OpenLineage/pull/1194) [@denimalpaca](https://github.com/denimalpaca)  
    *Fixes the Pandas datasource to make it V3 API-compatible.*

### Removed
* Airflow: remove support for Airflow 1.10 [`#1128`](https://github.com/OpenLineage/OpenLineage/pull/1128) [@mobuchowski](https://github.com/mobuchowski)  
    *Removes the code structures and tests enabling support for Airflow 1.10.*

## [0.15.1](https://github.com/OpenLineage/OpenLineage/compare/0.14.1...0.15.1) - 2022-10-05
### Added
* Airflow: improve development experience [`#1101`](https://github.com/OpenLineage/OpenLineage/pull/1101) [@JDarDagran](https://github.com/JDarDagran)  
    *Adds an interactive development environment to the Airflow integration and improves integration testing.*
* Spark: add description for URL parameters in readme, change `overwriteName` to `appName` [`#1130`](https://github.com/OpenLineage/OpenLineage/pull/1130) [@tnazarew](https://github.com/tnazarew)  
    *Adds more information about passing arguments with `spark.openlineage.url` and changes `overwriteName` to `appName` for clarity.*
* Documentation: update issue templates for proposal & add new integration template [`#1116`](https://github.com/OpenLineage/OpenLineage/pull/1116) [@rossturk](https://github.com/rossturk)  
    *Adds a YAML issue template for new integrations and fixes a bug in the proposal template.*

### Changed
* Airflow: lazy load BigQuery client [`#1119`](https://github.com/OpenLineage/OpenLineage/pull/1119) [@mobuchowski](https://github.com/mobuchowski)  
    *Moves import of the BigQuery client from top level to local level to decrease DAG import time.*

### Fixed
* Airflow: fix UUID generation conflict for Airflow DAGs with same name [`#1056`](https://github.com/OpenLineage/OpenLineage/pull/1056) [@collado-mike](https://github.com/collado-mike)  
    *Adds a namespace to the UUID calculation to avoid conflicts caused by DAGs having the same name in different namespaces in Airflow deployments.*
* Spark/BigQuery: fix issue with spark-bigquery-connector >=0.25.0 [`#1111`](https://github.com/OpenLineage/OpenLineage/pull/1111) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Makes the Spark integration compatible with the latest connector.*
* Spark: fix column lineage [`#1069`](https://github.com/OpenLineage/OpenLineage/pull/1069) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Fixes a null pointer exception error and an error when `openlineage.timeout` is not provided.*
* Spark: set log level of `Init OpenLineageContext` to DEBUG [`#1064`](https://github.com/OpenLineage/OpenLineage/pull/1064) [@varuntestaz](https://github.com/varuntestaz)  
    *Prevents sensitive information from being logged unless debug mode is used.*
* Java client: update version of SnakeYAML [`#1090`](https://github.com/OpenLineage/OpenLineage/pull/1090) [@TheSpeedding](https://github.com/TheSpeedding)  
    *Bumps the SnakeYAML library version to include a key bug fix.* 
* dbt: remove requirement for `OPENLINEAGE_URL` to be set [`#1107`](https://github.com/OpenLineage/OpenLineage/pull/1107) [@mobuchowski](https://github.com/mobuchowski)  
    *Removes erroneous check for `OPENLINEAGE_URL` in the dbt integration.*
* Python client: remove potentially cyclic import [`#1126`](https://github.com/OpenLineage/OpenLineage/pull/1126) [@mobuchowski](https://github.com/mobuchowski)  
    *Hides imports to remove potentially cyclic import.*
* CI: build macos release package on medium resource class [`#1131`](https://github.com/OpenLineage/OpenLineage/pull/1131) [@mobuchowski](https://github.com/mobuchowski)  
    *Fixes failing build due to resource class being too large.*

## [0.14.1](https://github.com/OpenLineage/OpenLineage/compare/0.14.0...0.14.1) - 2022-09-07
### Fixed
* Fix Spark integration issues including error when no `openlineage.timeout` [`#1069`](https://github.com/OpenLineage/OpenLineage/pull/1069) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *`OpenlineageSparkListener` was failing when no `openlineage.timeout` was provided.* 

## [0.14.0](https://github.com/OpenLineage/OpenLineage/compare/0.13.1...0.14.0) - 2022-09-06
### Added
* Support ABFSS and Hadoop Logical Relation in Column-level lineage [`#1008`](https://github.com/OpenLineage/OpenLineage/pull/1008) [@wjohnson](https://github.com/wjohnson)  
    *Introduces an `extractDatasetIdentifier` that uses similar logic to `InsertIntoHadoopFsRelationVisitor` to pull out the path on the HDFS compliant file system; tested on ABFSS and DBFS (Databricks FileSystem) to prove that lineage could be extracted using non-SQL commands.*
* Add Kusto relation visitor [`#939`](https://github.com/OpenLineage/OpenLineage/pull/939) [@hmoazam](https://github.com/hmoazam)  
    *Implements a `KustoRelationVisitor` to support lineage for Azure Kusto's Spark connector.*
* Add ColumnLevelLineage facet doc [`#1020`](https://github.com/OpenLineage/OpenLineage/pull/1020) [@julienledem](https://github.com/julienledem)  
    *Adds documentation for the Column-level lineage facet.*
* Include symlinks dataset facet [`#935`](https://github.com/OpenLineage/OpenLineage/pull/935) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Includes the recently introduced `SymlinkDatasetFacet` in generated OpenLineage events.*
* Add support for dbt 1.3 beta's metadata changes [`#1051`](https://github.com/OpenLineage/OpenLineage/pull/1051) [@mobuchowski](https://github.com/mobuchowski)  
    *Makes projects that are composed of only SQL models work on 1.3 beta (dbt 1.3 renamed the `compiled_sql` field to `compiled_code` to support Python models). Does not provide support for dbt's Python models.*
* Support Flink 1.15 [`#1009`](https://github.com/OpenLineage/OpenLineage/pull/1009) [@mzareba382](https://github.com/mzareba382)  
    *Adds support for Flink 1.15.*
* Add Redshift dialect to the SQL integration [`#1066`](https://github.com/OpenLineage/OpenLineage/pull/1066) [@mobuchowski](https://github.com/mobuchowski)  
    *Adds support for Redshift's SQL dialect in OpenLineage's SQL parser, including quirks such as the use of square brackets in JSON paths. (Note, this does not add support for all of Redshift's custom syntax.)*

### Changed
* Make the timeout configurable in the Spark integration [`#1050`](https://github.com/OpenLineage/OpenLineage/pull/1050) [@tnazarew](https://github.com/tnazarew)  
    *Makes timeout configurable by the user. (In some cases, the time needed to send events was longer than 5 seconds, which exceeded the timeout value.)*

### Fixed
* Add a dialect parameter to Great Expectations SQL parser calls [`#1049`](https://github.com/OpenLineage/OpenLineage/pull/1049) [@collado-mike](https://github.com/collado-mike)  
    *Specifies the dialect name from the SQL engine.*
* Fix Delta 2.1.0 with Spark 3.3.0 [`#1065`](https://github.com/OpenLineage/OpenLineage/pull/1065) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Allows delta support for Spark 3.3 and fixes potential issues. (The Openlineage integration for Spark 3.3 was turned on without delta support, as delta did not support Spark 3.3 at that time.)*

## [0.13.1](https://github.com/OpenLineage/OpenLineage/compare/0.13.0...0.13.1) - 2022-08-25
### Fixed
* Rename all `parentRun` occurrences to `parent` in Airflow integration [`1037`](https://github.com/OpenLineage/OpenLineage/pull/1037) [@fm100](https://github.com/fm100)  
    *Changes the `parentRun` property name to `parent` in the Airflow integration to match the spec.*
* Do not change task instance during `on_running` event [`1028`](https://github.com/OpenLineage/OpenLineage/pull/1028) [@JDarDagran](https://github.com/JDarDagran)  
    *Fixes an issue in the Airflow integration with the `on_running` hook, which was changing the `TaskInstance` object along with the `task` attribute.*

## [0.13.0](https://github.com/OpenLineage/OpenLineage/compare/0.12.0...0.13.0) - 2022-08-22
### Added

* Add BigQuery check support [`#960`](https://github.com/OpenLineage/OpenLineage/pull/960) [@denimalpaca](https://github.com/denimalpaca)  
    *Adds logic and support for proper dynamic class inheritance for BigQuery-style operators. (BigQuery's extractor needed additional logic to support the forthcoming `BigQueryColumnCheckOperator` and `BigQueryTableCheckOperator`.)*
* Add `RUNNING` `EventType` in spec and Python client [`#972`](https://github.com/OpenLineage/OpenLineage/pull/972) [@mzareba382](https://github.com/mzareba382)  
    *Introduces a `RUNNING` event state in the OpenLineage spec to indicate a running task and adds a `RUNNING` event type in the Python API.*
* Use databases & schemas in SQL Extractors [`#974`](https://github.com/OpenLineage/OpenLineage/pull/974) [@JDarDagran](https://github.com/JDarDagran)  
    *Allows the Airflow integration to differentiate between databases and schemas. (There was no notion of databases and schemas when querying and parsing results from `information_schema` tables.)*
* Implement Event forwarding feature via HTTP protocol [`#995`](https://github.com/OpenLineage/OpenLineage/pull/995) [@howardyoo](https://github.com/howardyoo)  
    *Adds `HttpLineageStream` to forward a given OpenLineage event to any HTTP endpoint.*
* Introduce `SymlinksDatasetFacet` to spec [`#936`](https://github.com/OpenLineage/OpenLineage/pull/936) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)  
    *Creates a new facet, the `SymlinksDatasetFacet`, to support the storing of alternative dataset names.*
* Add Azure Cosmos Handler to Spark integration [`#983`](https://github.com/OpenLineage/OpenLineage/pull/983) [@hmoazam](https://github.com/hmoazam)  
    *Defines a new interface, the `RelationHandler`, to support Spark data sources that do not have `TableCatalog`, `Identifier`, or `TableProperties` set, as is the case with the Azure Cosmos DB Spark connector.*
* Support OL Datasets in manual lineage inputs/outputs [`#1015`](https://github.com/OpenLineage/OpenLineage/pull/1015) [@conorbev](https://github.com/conorbev)  
    *Allows Airflow users to create OpenLineage Dataset classes directly in DAGs with no conversion necessary. (Manual lineage definition required users to create an `airflow.lineage.entities.Table`, which was then converted to an OpenLineage Dataset.)* 
* Create ownership facets [`#996`](https://github.com/OpenLineage/OpenLineage/pull/996) [@julienledem](https://github.com/julienledem)  
    *Adds an ownership facet to both Dataset and Job in the OpenLineage spec to capture ownership of jobs and datasets.*

### Changed
* Use `RUNNING` EventType in Flink integration for currently running jobs [`#985`](https://github.com/OpenLineage/OpenLineage/pull/985) [@mzareba382](https://github.com/mzareba382)  
    *Makes use of the new `RUNNING` event type in the Flink integration, changing events sent by Flink jobs from `OTHER` to this new type.*
* Convert task objects to JSON-encodable objects when creating custom Airflow version facets [`#1018`](https://github.com/OpenLineage/OpenLineage/pull/1018) [@fm100](https://github.com/fm100)  
    *Implements a `to_json_encodable` function in the Airflow integration to make task objects JSON-encodable.*

### Fixed
* Add support for custom SQL queries in v3 Great Expectations API [`#1025`](https://github.com/OpenLineage/OpenLineage/pull/1025) [@collado-mike](https://github.com/collado-mike)  
    *Fixes support for custom SQL statements in the Great Expectations provider. (The Great Expectations custom SQL datasource was not applied to the support for the V3 checkpoints API.)*
    
## [0.12.0](https://github.com/OpenLineage/OpenLineage/compare/0.11.0...0.12.0) - 2022-08-01
### Added

* Add Spark 3.3.0 support [`#950`](https://github.com/OpenLineage/OpenLineage/pull/950) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add Apache Flink integration [`#951`](https://github.com/OpenLineage/OpenLineage/pull/951) [@mobuchowski](https://github.com/mobuchowski)
* Add ability to extend column level lineage mechanism [`#922`](https://github.com/OpenLineage/OpenLineage/pull/922) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add ErrorMessageRunFacet [`#897`](https://github.com/OpenLineage/OpenLineage/pull/897) [@mobuchowski](https://github.com/mobuchowski)
* Add SQLCheckExtractors [`#717`](https://github.com/OpenLineage/OpenLineage/pull/717) [@denimalpaca](https://github.com/denimalpaca)
* Add RedshiftSQLExtractor & RedshiftDataExtractor [`#930`](https://github.com/OpenLineage/OpenLineage/pull/930) [@JDarDagran](https://github.com/JDarDagran)
* Add dataset builder for AlterTableCommand [`#927`](https://github.com/OpenLineage/OpenLineage/pull/927) [@tnazarew](https://github.com/tnazarew)

### Changed

* Limit Delta events [`#905`](https://github.com/OpenLineage/OpenLineage/pull/905) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Airflow integration: allow lineage metadata to flow through inlets and outlets [`#914`](https://github.com/OpenLineage/OpenLineage/pull/914) [@fenil25](https://github.com/fenil25)

### Fixed

* Limit size of serialized plan [`#917`](https://github.com/OpenLineage/OpenLineage/pull/917) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Fix noclassdef error [`#942`](https://github.com/OpenLineage/OpenLineage/pull/942) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)

## [0.11.0](https://github.com/OpenLineage/OpenLineage/compare/0.10.0...0.11.0) - 2022-07-07
### Added

* HTTP option to override timeout and properly close connections in `openlineage-java` lib. [`#909`](https://github.com/OpenLineage/OpenLineage/pull/909) [@mobuchowski](https://github.com/mobuchowski)
* Dynamic mapped tasks support to Airflow integration [`#906`](https://github.com/OpenLineage/OpenLineage/pull/906) [@JDarDagran](https://github.com/JDarDagran)
* `SqlExtractor` to Airflow integration [`#907`](https://github.com/OpenLineage/OpenLineage/pull/907) [@JDarDagran](https://github.com/JDarDagran)
* [PMD](https://pmd.github.io) to Java and Spark builds in CI [`#898`](https://github.com/OpenLineage/OpenLineage/pull/898) [@merobi-hub](https://github.com/merobi-hub)

### Changed

* When testing extractors in the Airflow integration, set the extractor length assertion dynamic [`#882`](https://github.com/OpenLineage/OpenLineage/pull/882) [@denimalpaca](https://github.com/denimalpaca)
* Render templates as start of integration tests for `TaskListener` in the Airflow integration [`#870`](https://github.com/OpenLineage/OpenLineage/pull/870) [@mobuchowski](https://github.com/mobuchowski) 

### Fixed

* Dependencies bundled with `openlineage-java` lib. [`#855`](https://github.com/OpenLineage/OpenLineage/pull/855) [@collado-mike](https://github.com/collado-mike)
* [PMD](https://pmd.github.io) reported issues [`#891`](https://github.com/OpenLineage/OpenLineage/pull/891) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Spark casting error and session catalog support for `iceberg` in Spark integration [`#856`](https://github.com/OpenLineage/OpenLineage/pull/856) [@wslulciuc](https://github.com/wslulciuc)

## [0.10.0](https://github.com/OpenLineage/OpenLineage/compare/0.9.0...0.10.0) - 2022-06-24
### Added

* Add static code anlalysis tool [mypy](http://mypy-lang.org) to run in CI for against all python modules ([`#802`](https://github.com/openlineage/openlineage/issues/802)) [@howardyoo](https://github.com/howardyoo)
* Extend `SaveIntoDataSourceCommandVisitor` to extract schema from `LocalRelaiton` and `LogicalRdd` in spark integration ([`#794`](https://github.com/OpenLineage/OpenLineage/pull/794)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add `InMemoryRelationInputDatasetBuilder` for `InMemory` datasets to Spark integration ([`#818`](https://github.com/OpenLineage/OpenLineage/pull/818)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add copyright to source files [`#755`](https://github.com/OpenLineage/OpenLineage/pull/755) [@merobi-hub](https://github.com/merobi-hub)
* Add `SnowflakeOperatorAsync` extractor support to Airflow integration [`#869`](https://github.com/OpenLineage/OpenLineage/pull/869) [@merobi-hub](https://github.com/merobi-hub)
* Add PMD analysis to proxy project ([`#889`](https://github.com/OpenLineage/OpenLineage/pull/889)) [@howardyoo](https://github.com/howardyoo)

### Changed

* Skip `FunctionRegistry.class` serialization in Spark integration ([`#828`](https://github.com/OpenLineage/OpenLineage/pull/828)) [@mobuchowski](https://github.com/mobuchowski)
* Install new `rust`-based SQL parser by default in Airflow integration ([`#835`](https://github.com/OpenLineage/OpenLineage/pull/835)) [@mobuchowski](https://github.com/mobuchowski)
* Improve overall `pytest` and integration tests for Airflow integration ([`#851`](https://github.com/OpenLineage/OpenLineage/pull/851),[`#858`](https://github.com/OpenLineage/OpenLineage/pull/858)) [@denimalpaca](https://github.com/denimalpaca)
* Reduce OL event payload size by excluding local data and including output node in start events ([`#881`](https://github.com/OpenLineage/OpenLineage/pull/881)) [@collado-mike](https://github.com/collado-mike)
* Split spark integration into submodules ([`#834`](https://github.com/OpenLineage/OpenLineage/pull/834), [`#890`](https://github.com/OpenLineage/OpenLineage/pull/890)) [@tnazarew](https://github.com/tnazarew) [@mobuchowski](https://github.com/mobuchowski)

### Fixed

* Conditionally import `sqlalchemy` lib for Great Expectations integration ([`#826`](https://github.com/OpenLineage/OpenLineage/pull/826)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add check for missing **class** `org.apache.spark.sql.catalyst.plans.logical.CreateV2Table` in Spark integration ([`#866`](https://github.com/OpenLineage/OpenLineage/pull/866)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Fix static code analysis issues ([`#867`](https://github.com/OpenLineage/OpenLineage/pull/867),[`#874`](https://github.com/OpenLineage/OpenLineage/pull/874)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)

## [0.9.0](https://github.com/OpenLineage/OpenLineage/compare/0.8.2...0.9.0) - 2022-06-03
### Added
* Spark: Column-level lineage introduced for Spark integration ([#698](https://github.com/OpenLineage/OpenLineage/pull/698), [#645](https://github.com/OpenLineage/OpenLineage/pull/645)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Java: Spark to use Java client directly ([#774](https://github.com/OpenLineage/OpenLineage/pull/774)) [@mobuchowski](https://github.com/mobuchowski)
* Clients: Add OPENLINEAGE_DISABLED environment variable which overrides config to NoopTransport ([#780](https://github.com/OpenLineage/OpenLineage/pull/780)) [@mobuchowski](https://github.com/mobuchowski)

### Fixed
* Set log to debug on unknown facet entry ([#766](https://github.com/OpenLineage/OpenLineage/pull/766)) [@wslulciuc](https://github.com/wslulciuc)
* Dagster: pin protobuf version to 3.20 as suggested by tests ([#787](https://github.com/OpenLineage/OpenLineage/pull/787)) [@mobuchowski](https://github.com/mobuchowski)
* Add SafeStrDict to skip failing attributes ([#798](https://github.com/OpenLineage/OpenLineage/pull/798)) [@JDarDagran](https://github.com/JDarDagran)

## [0.8.2](https://github.com/OpenLineage/OpenLineage/compare/0.8.1...0.8.2) - 2022-05-19
### Added
* `openlineage-airflow` now supports getting credentials from [Airflows secrets backend](https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html) ([#723](https://github.com/OpenLineage/OpenLineage/pull/723)) [@mobuchowski](https://github.com/mobuchowski)
* `openlineage-spark` now supports [Azure Databricks Credential Passthrough](https://docs.microsoft.com/en-us/azure/databricks/security/credential-passthrough) ([#595](https://github.com/OpenLineage/OpenLineage/pull/595)) [@wjohnson](https://github.com/wjohnson)
* `openlineage-spark` detects datasets wrapped by `ExternalRDD`s ([#746](https://github.com/OpenLineage/OpenLineage/pull/746)) [@collado-mike](https://github.com/collado-mike)

### Fixed
* `PostgresOperator` fails to retrieve host and conn during extraction ([#705](https://github.com/OpenLineage/OpenLineage/pull/705)) [@sekikn](https://github.com/sekikn)
* SQL parser accepts lists of sql statements ([#734](https://github.com/OpenLineage/OpenLineage/issues/734)) [@mobuchowski](https://github.com/mobuchowski)
* Missing schema when writing to Delta tables in Databricks ([#748](https://github.com/OpenLineage/OpenLineage/pull/748)) [@collado-mike](https://github.com/collado-mike)

## [0.8.1](https://github.com/OpenLineage/OpenLineage/compare/0.7.1...0.8.1) - 2022-04-29
### Added
* Airflow integration uses [new TaskInstance listener API](https://github.com/apache/airflow/blob/main/docs/apache-airflow/listeners.rst) for Airflow 2.3+ ([#508](https://github.com/OpenLineage/OpenLineage/pull/508)) [@mobuchowski](https://github.com/mobuchowski)
* Support for HiveTableRelation as input source in Spark integration ([#683](https://github.com/OpenLineage/OpenLineage/pull/683)) [@collado-mike](https://github.com/collado-mike)
* Add HTTP and Kafka Client to `openlineage-java` lib ([#480](https://github.com/OpenLineage/OpenLineage/pull/480)) [@wslulciuc](https://github.com/wslulciuc), [@mobuchowski](https://github.com/mobuchowski)
* New SQL parser, used by Postgres, Snowflake, Great Expectations integrations ([#644](https://github.com/OpenLineage/OpenLineage/pull/644)) [@mobuchowski](https://github.com/mobuchowski)

### Fixed
* GreatExpectations: Fixed bug when invoking GreatExpectations using v3 API ([#683](https://github.com/OpenLineage/OpenLineage/pull/689)) [@collado-mike](https://github.com/collado-mike)
 
## [0.7.1](https://github.com/OpenLineage/OpenLineage/compare/0.6.2...0.7.1) - 2022-04-19
### Added
* Python implements Transport interface - HTTP and Kafka transports are available ([#530](https://github.com/OpenLineage/OpenLineage/pull/530)) [@mobuchowski](https://github.com/mobuchowski)
* Add UnknownOperatorAttributeRunFacet and support in lineage backend ([#547](https://github.com/OpenLineage/OpenLineage/pull/547)) [@collado-mike](https://github.com/collado-mike)
* Support Spark 3.2.1 ([#607](https://github.com/OpenLineage/OpenLineage/pull/607)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Add StorageDatasetFacet to spec ([#620](https://github.com/OpenLineage/OpenLineage/pull/620)) [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Airflow: custom extractors lookup uses only get_operator_classnames method ([#656](https://github.com/OpenLineage/OpenLineage/pull/656)) [@mobuchowski](https://github.com/mobuchowski)
* README.md created at OpenLineage/integrations for compatibility matrix ([#663](https://github.com/OpenLineage/OpenLineage/pull/663)) [@howardyoo](https://github.com/howardyoo)
 
### Fixed
* Dagster: handle updated PipelineRun in OpenLineage sensor unit test ([#624](https://github.com/OpenLineage/OpenLineage/pull/624)) [@dominiquetipton](https://github.com/dominiquetipton)
* Delta improvements ([#626](https://github.com/OpenLineage/OpenLineage/pull/626)) [@collado-mike](https://github.com/collado-mike)
* Fix SqlDwDatabricksVisitor for Spark2 ([#630](https://github.com/OpenLineage/OpenLineage/pull/630)) [@wjohnson](https://github.com/wjohnson)
* Airflow: remove redundant logging from GE import ([#657](https://github.com/OpenLineage/OpenLineage/pull/657)) [@mobuchowski](https://github.com/mobuchowski)
* Fix Shebang issue in Spark's wait-for-it.sh ([#658](https://github.com/OpenLineage/OpenLineage/pull/658)) [@mobuchowski](https://github.com/mobuchowski)
* Update parent_run_id to be a uuid from the dag name and run_id ([#664](https://github.com/OpenLineage/OpenLineage/pull/664)) [@collado-mike](https://github.com/collado-mike)
* Spark: fix time zone inconsistency in testSerializeRunEvent ([#681](https://github.com/OpenLineage/OpenLineage/pull/681)) [@sekikn](https://github.com/sekikn)

## [0.6.2](https://github.com/OpenLineage/OpenLineage/compare/0.6.1...0.6.2) - 2022-03-16
### Added
* CI: add integration tests for Airflow's SnowflakeOperator and dbt-snowflake [@mobuchowski](https://github.com/mobuchowski)
* Introduce DatasetVersion facet in spec [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Airflow: add external query id facet [@mobuchowski](https://github.com/mobuchowski)

### Fixed
* Complete Fix of Snowflake Extractor get_hook() Bug [@denimalpaca](https://github.com/denimalpaca)
* Update artwork [@rossturk](https://github.com/rossturk)
* Airflow tasks in a DAG now report a common ParentRunFacet [@collado-mike](https://github.com/collado-mike)

## [0.6.1](https://github.com/OpenLineage/OpenLineage/compare/0.6.0...0.6.1) - 2022-03-07
### Fixed
* Catch possible failures when emitting events and log them [@mobuchowski](https://github.com/mobuchowski)

### Fixed
* dbt: jinja2 code using do extensions does not crash [@mobuchowski](https://github.com/mobuchowski)


## [0.6.0](https://github.com/OpenLineage/OpenLineage/compare/0.5.2...0.6.0) - 2022-03-04
### Added
* Extract source code of PythonOperator code similar to SQL facet [@mobuchowski](https://github.com/mobuchowski)
* Add DatasetLifecycleStateDatasetFacet to spec [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Airflow: extract source code from BashOperator [@mobuchowski](https://github.com/mobuchowski)
* Add generic facet to collect environmental properties (EnvironmentFacet) [@harishsune](https://github.com/harishsune)
* OpenLineage sensor for OpenLineage-Dagster integration [@dalinkim](https://github.com/dalinkim)
* Java-client: make generator generate enums as well [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Added `UnknownOperatorAttributeRunFacet` to Airflow integration to record operators that don't produce lineage [@collado-mike](https://github.com/collado-mike)

### Fixed
* Airflow: increase import timeout in tests, fix exit from integration [@mobuchowski](https://github.com/mobuchowski)
* Reduce logging level for import errors to info [@rossturk](https://github.com/rossturk)
* Remove AWS secret keys and extraneous Snowflake parameters from connection uri [@collado-mike](https://github.com/collado-mike)
* Convert to LifecycleStateChangeDatasetFacet [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)

## [0.5.2](https://github.com/OpenLineage/OpenLineage/compare/0.5.1...0.5.2) - 2022-02-10
### Added

* Proxy backend example using `Kafka` [@wslulciuc](https://github.com/wslulciuc)
* Support Databricks Delta Catalog naming convention with DatabricksDeltaHandler [@wjohnson](https://github.com/wjohnson)
* Add javadoc as part of build task [@mobuchowski](https://github.com/mobuchowski)
* Include TableStateChangeFacet in non V2 commands for Spark [@mr-yusupov](https://github.com/mr-yusupov)
* Support for SqlDWRelation on Databricks' Azure Synapse/SQL DW Connector [@wjohnson](https://github.com/wjohnson)
* Implement input visitors for v2 commands [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Enabled SparkListenerJobStart events to trigger open lineage events [@collado-mike](https://github.com/collado-mike)

### Fixed

* dbt: job namespaces for given dbt run match each other [@mobuchowski](https://github.com/mobuchowski)
* Fix Breaking SnowflakeOperator Changes from OSS Airflow [@denimalpaca](https://github.com/denimalpaca)
* Made corrections to account for DeltaDataSource handling [@collado-mike](https://github.com/collado-mike)

## [0.5.1](https://github.com/OpenLineage/OpenLineage/compare/0.4.0...0.5.1) - 2022-01-18
### Added
* Support for dbt-spark adapter [@mobuchowski](https://github.com/mobuchowski)
* **New** `backend` to proxy OpenLineage events to one or more event streams 🎉 [@mandy-chessell](https://github.com/mandy-chessell) [@wslulciuc](https://github.com/wslulciuc)
* Add Spark extensibility API with support for custom Dataset and custom facet builders [@collado-mike](https://github.com/collado-mike)

### Fixed
* airflow: fix import failures when dependencies for bigquery, dbt, great_expectations extractors are missing [@lukaszlaszko](https://github.com/lukaszlaszko)
* Fixed openlineage-spark jar to correctly rename bundled dependencies [@collado-mike](https://github.com/collado-mike)

## [0.4.0](https://github.com/OpenLineage/OpenLineage/releases/tag/0.4.0) - 2021-12-13

### Added
* Spark output metrics [@OleksandrDvornik](https://github.com/OleksandrDvornik)
* Separated tests between Spark 2 & 3 [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Databricks install README and init scripts [@wjohnson](https://github.com/wjohnson)
* Iceberg integration with unit tests [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)
* Kafka read and write support [@OleksandrDvornik](https://github.com/OleksandrDvornik) / [@collado-mike](https://github.com/collado-mike)
* Arbitrary parameters supported in HTTP URL construction [@wjohnson](https://github.com/wjohnson)
* Increased visitor coverage for Spark commands [@mobuchowski](https://github.com/mobuchowski) / [@pawel-big-lebowski](https://github.com/pawel-big-lebowski)

### Fixed
* dbt: column descriptions are properly filled from metadata.json [@mobuchowski](https://github.com/mobuchowski)
* dbt: allow parsing artifacts with version higher than officially supported  [@mobuchowski](https://github.com/mobuchowski)
* dbt: dbt build command is supported  [@mobuchowski](https://github.com/mobuchowski)
* dbt: fix crash when build command is used with seeds in dbt 1.0.0rc3 [@mobuchowski](https://github.com/mobuchowski)
* spark: increase logical plan visitor coverage [@mobuchowski](https://github.com/mobuchowski) 
* spark: fix logical serialization recursion issue [@OleksandrDvornik](https://github.com/OleksandrDvornik)
* Use URL#getFile to fix build on Windows [@mobuchowski](https://github.com/mobuchowski)

## [0.3.1](https://github.com/OpenLineage/OpenLineage/releases/tag/0.3.1) - 2021-10-21

### Fixed
* fix import in spark3 visitor [@mobuchowski](https://github.com/mobuchowski)

## [0.3.0](https://github.com/OpenLineage/OpenLineage/releases/tag/0.3.0) - 2021-10-21

### Added
* Spark3 support [@OleksandrDvornik](https://github.com/OleksandrDvornik) / [@collado-mike](https://github.com/collado-mike)
* LineageBackend for Airflow 2 [@mobuchowski](https://github.com/mobuchowski)
* Adding custom spark version facet to spark integration [@OleksandrDvornik](https://github.com/OleksandrDvornik)
* Adding dbt version facet [@mobuchowski](https://github.com/mobuchowski)
* Added support for Redshift profile [@AlessandroLollo](https://github.com/AlessandroLollo)

### Fixed

* Sanitize JDBC URLs [@OleksandrDvornik](https://github.com/OleksandrDvornik)
* strip openlineage url in python client [@OleksandrDvornik](https://github.com/OleksandrDvornik)
* deploy spec if spec file changes [@mobuchowski](https://github.com/mobuchowski)

## [0.2.3](https://github.com/OpenLineage/OpenLineage/releases/tag/0.2.3) - 2021-10-07

### Fixed

* Add dbt `v3` manifest support [@mobuchowski](https://github.com/mobuchowski)

## [0.2.2](https://github.com/OpenLineage/OpenLineage/releases/tag/0.2.2) - 2021-09-08

### Added
* Implement OpenLineageValidationAction for Great Expectations [@collado-mike](https://github.com/collado-mike)
* facet: add expectations assertions facet [@mobuchowski](https://github.com/mobuchowski)

### Fixed
* airflow: pendulum formatting fix, add tests [@mobuchowski](https://github.com/mobuchowski)
* dbt: do not emit events if run_result file was not updated [@mobuchowski](https://github.com/mobuchowski)

## [0.2.1](https://github.com/OpenLineage/OpenLineage/releases/tag/0.2.1) - 2021-08-27

### Fixed

* Default `--project-dir` argument to current directory in `dbt-ol` script [@mobuchowski](https://github.com/mobuchowski)

## [0.2.0](https://github.com/OpenLineage/OpenLineage/releases/tag/0.2.0) - 2021-08-23

### Added

* Parse dbt command line arguments when invoking `dbt-ol` [@mobuchowski](https://github.com/mobuchowski). For example:

  ```
  $ dbt-ol run --project-dir path/to/dir
  ```

* Set `UnknownFacet` for spark (captures metadata about unvisited nodes from spark plan not yet supported) [@OleksandrDvornik](https://github.com/OleksandrDvornik)

### Changed

* Remove `model` from dbt job name [@mobuchowski](https://github.com/mobuchowski)
* Default dbt job namespace to output dataset namespace [@mobuchowski](https://github.com/mobuchowski)
* Rename `openlineage.spark.*` to `io.openlineage.spark.*` [@OleksandrDvornik](https://github.com/OleksandrDvornik)

### Fixed

* Remove instance references to extractors from DAG and avoid copying log property for serializability [@collado-mike](https://github.com/collado-mike)

## [0.1.0](https://github.com/OpenLineage/OpenLineage/releases/tag/0.1.0) - 2021-08-12

OpenLineage is an _Open Standard_ for lineage metadata collection designed to record metadata for a job in execution. The initial public release includes:

* **An initial specification.** The the initial version [`1-0-0`](https://github.com/OpenLineage/OpenLineage/blob/0.1.0/spec/OpenLineage.md) of the OpenLineage specification defines the core model and facets.
* **Integrations** that collect lineage metadata as OpenLineage events:
  * [`Apache Airflow`](https://github.com/OpenLineage/OpenLineage/tree/main/integration/airflow) with support for BigQuery, Great Expectations, Postgres, Redshift, Snowflake
  * [`Apache Spark`](https://github.com/OpenLineage/OpenLineage/tree/main/integration/spark)
  * [`dbt`](https://github.com/OpenLineage/OpenLineage/tree/main/integration/dbt)
* **Clients** that send OpenLineage events to an HTTP backend. Both [`java`](https://github.com/OpenLineage/OpenLineage/tree/main/client/java) and [`python`](https://github.com/OpenLineage/OpenLineage/tree/main/client/python) are initially supported.
