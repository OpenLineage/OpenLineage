# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import os
import sys
import time

# suffix for names and paths, e.g. 16_4_scala2_13, passed by DatabricksEnvironment.runScript
runtime_version = sys.argv[1]

dbutils.fs.rm("dbfs:/user/hive/warehouse/test_db.db/updates_{}".format(runtime_version), True)
dbutils.fs.rm("dbfs:/user/hive/warehouse/test_db.db/events_{}".format(runtime_version), True)

dbutils.fs.mkdirs("dbfs:/user/hive/warehouse/test_db.db/updates_{}".format(runtime_version))
dbutils.fs.mkdirs("dbfs:/user/hive/warehouse/test_db.db/events_{}".format(runtime_version))

if os.path.exists("/tmp/events.log"):
    os.remove("/tmp/events.log")

spark.sql("CREATE DATABASE IF NOT EXISTS test_db")
spark.sql("DROP TABLE IF EXISTS test_db.events_{}".format(runtime_version))
spark.sql("DROP TABLE IF EXISTS test_db.updates_{}".format(runtime_version))

spark.sql(
    "CREATE TABLE test_db.events_{} (event_id long, last_updated_at long, label string) USING delta".format(
        runtime_version
    )
)
spark.sql(
    "CREATE TABLE test_db.updates_{} (event_id long, updated_at long, name string) USING delta".format(
        runtime_version
    )
)

spark.sql("INSERT INTO test_db.events_{} VALUES (1, 1641290276, 'a');".format(runtime_version))
spark.sql("INSERT INTO test_db.updates_{} VALUES (1, 1641290277, 'b');".format(runtime_version))
spark.sql("INSERT INTO test_db.updates_{} VALUES (2, 1641290277, 'c');".format(runtime_version))

spark.sql(
    (
        "MERGE INTO test_db.events_{} target"
        + " USING (SELECT event_id, updated_at, upper(name) AS name FROM test_db.updates_{}) source"
        + " ON target.event_id = source.event_id"
        + " WHEN MATCHED THEN UPDATE SET target.last_updated_at = source.updated_at,"
        + " target.label = concat(source.name, '!')"
        + " WHEN NOT MATCHED THEN INSERT (event_id, last_updated_at, label) "
        + "VALUES (event_id, updated_at, name)"
    ).format(runtime_version, runtime_version)
)

time.sleep(3)

event_file = "dbfs:/databricks/openlineage/events_{}.log".format(runtime_version)
dbutils.fs.rm(event_file, True)
dbutils.fs.cp("file:/tmp/events.log", event_file)
