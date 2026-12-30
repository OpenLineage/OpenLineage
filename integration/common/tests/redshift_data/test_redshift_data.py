# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import json
from pathlib import Path
from unittest.mock import MagicMock, call

from openlineage.client.event_v2 import OutputDataset
from openlineage.client.facet_v2 import output_statistics_output_dataset
from openlineage.common.dataset import Dataset, Field, Source
from openlineage.common.models import DbColumn, DbTableSchema
from openlineage.common.provider.redshift_data import RedshiftDataDatasetsProvider
from openlineage.common.sql import DbTableMeta

REDSHIFT_DATABASE = "dev"
REDSHIFT_DATABASE_USER = "admin"
CLUSTER_IDENTIFIER = "redshift-cluster-1"
REGION_NAME = "eu-west-2"

REDSHIFT_QUERY = """
CREATE TABLE IF NOT EXISTS fruit (
            fruit_id INTEGER,
            name VARCHAR NOT NULL,
            color VARCHAR NOT NULL
            );
            """
POLL_INTERVAL = 10

DB_NAME = "dev"
DB_SCHEMA_NAME = "public"
DB_TABLE_NAME = DbTableMeta("fruit")
DB_TABLE_COLUMNS = [
    DbColumn(name="fruit_id", type="int4", ordinal_position=1),
    DbColumn(name="name", type="varchar", ordinal_position=2),
    DbColumn(name="color", type="varchar", ordinal_position=3),
]
DB_TABLE_SCHEMA = DbTableSchema(
    schema_name=DB_SCHEMA_NAME, table_name=DB_TABLE_NAME, columns=DB_TABLE_COLUMNS
)
CURRENT_DIR = str(Path(__file__).absolute().parent)


def read_file_json(file):
    with open(file=file) as f:
        return json.loads(f.read())


def test_redshift_get_facets():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.return_value = read_file_json(CURRENT_DIR + "/table_details.json")
    inputs = [DbTableMeta(f"{DB_NAME}.{DB_SCHEMA_NAME}.{DB_TABLE_NAME.name}")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    source = Source(
        scheme="redshift",
        authority=f"{CLUSTER_IDENTIFIER}.{REGION_NAME}:5439",
    )
    expected_inputs = [
        Dataset(
            name=f"{DB_NAME}.{DB_SCHEMA_NAME}.{DB_TABLE_NAME.name}",
            source=source,
            fields=[Field.from_column(column) for column in DB_TABLE_COLUMNS],
        )
    ]

    assert facets.inputs == expected_inputs


def test_redshift_output_statistics_facet():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.return_value = read_file_json(CURRENT_DIR + "/table_details.json")
    outputs = [DbTableMeta(f"{DB_NAME}.{DB_SCHEMA_NAME}.{DB_TABLE_NAME.name}")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=[], outputs=outputs)

    statement = read_file_json(CURRENT_DIR + "/statement_details.json")
    expected = output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
        rowCount=statement["ResultRows"], size=statement["ResultSize"]
    )

    assert len(facets.output) == 1
    output = facets.output[0]
    assert output.output_facets == {"outputStatistics": expected}
    # kept under the old key as well, so existing consumers are unaffected
    assert output.custom_facets == {"stats": expected}

    emitted = output.to_openlineage_dataset()
    assert isinstance(emitted, OutputDataset)
    assert emitted.outputFacets == {"outputStatistics": expected}


def test_redshift_one_failed_describe_keeps_other_datasets_qualified():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = [
        read_file_json(CURRENT_DIR + "/table_details.json"),
        RuntimeError("table not found"),
    ]
    inputs = [DbTableMeta("dev.public.fruit"), DbTableMeta("dev.sales.orders")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    assert client.describe_table.call_args_list == [
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="fruit",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="public",
        ),
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="orders",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="sales",
        ),
    ]
    assert [ds.name for ds in facets.inputs] == ["dev.public.fruit", "dev.sales.orders"]
    assert [field.name for field in facets.inputs[0].fields] == ["fruit_id", "name", "color"]
    assert facets.inputs[1].fields == []


def test_redshift_cross_database_table_keeps_its_database_in_name():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.return_value = read_file_json(CURRENT_DIR + "/table_details.json")
    inputs = [DbTableMeta("otherdb.public.fruit")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    client.describe_table.assert_called_once_with(
        ClusterIdentifier=CLUSTER_IDENTIFIER,
        Database="otherdb",
        Table="fruit",
        DbUser=REDSHIFT_DATABASE_USER,
        Schema="public",
    )
    assert [ds.name for ds in facets.inputs] == ["otherdb.public.fruit"]


def test_redshift_all_describe_failures_keep_qualified_names():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = RuntimeError("no permission")
    inputs = [DbTableMeta("public.fruit"), DbTableMeta("dev.sales.orders")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    assert client.describe_table.call_args_list == [
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="fruit",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="public",
        ),
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="orders",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="sales",
        ),
    ]
    assert [ds.name for ds in facets.inputs] == ["dev.public.fruit", "dev.sales.orders"]


def test_redshift_empty_column_list_keeps_dataset():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.return_value = {"ColumnList": [], "TableName": "dev.public.fruit"}
    inputs = [DbTableMeta("dev.public.fruit")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    client.describe_table.assert_called_once_with(
        ClusterIdentifier=CLUSTER_IDENTIFIER,
        Database="dev",
        Table="fruit",
        DbUser=REDSHIFT_DATABASE_USER,
        Schema="public",
    )
    assert [ds.name for ds in facets.inputs] == ["dev.public.fruit"]
    assert facets.inputs[0].fields == []


def test_redshift_empty_column_list_keeps_dataset_when_sibling_lookup_fails():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = [
        {"ColumnList": [], "TableName": "dev.public.fruit"},
        RuntimeError("table not found"),
    ]
    inputs = [DbTableMeta("dev.public.fruit"), DbTableMeta("dev.sales.orders")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    assert client.describe_table.call_args_list == [
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="fruit",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="public",
        ),
        call(
            ClusterIdentifier=CLUSTER_IDENTIFIER,
            Database="dev",
            Table="orders",
            DbUser=REDSHIFT_DATABASE_USER,
            Schema="sales",
        ),
    ]
    assert [ds.name for ds in facets.inputs] == ["dev.public.fruit", "dev.sales.orders"]
    assert [ds.fields for ds in facets.inputs] == [[], []]


def test_redshift_failed_describe_of_unqualified_table_keeps_bare_name():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = RuntimeError("table not found")
    inputs = [DbTableMeta("fruit")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    client.describe_table.assert_called_once_with(
        ClusterIdentifier=CLUSTER_IDENTIFIER,
        Database="dev",
        Table="fruit",
        DbUser=REDSHIFT_DATABASE_USER,
    )
    assert [ds.name for ds in facets.inputs] == ["fruit"]


def test_redshift_failed_describe_lowercases_unquoted_parts():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = RuntimeError("table not found")
    inputs = [DbTableMeta("DEV.Sales.Orders")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    # Redshift stores unquoted names in lowercase, matching a successful lookup
    assert [ds.name for ds in facets.inputs] == ["dev.sales.orders"]


def test_redshift_failed_describe_keeps_quoted_part_case():
    from openlineage.common.sql import parse

    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = RuntimeError("table not found")
    inputs = parse('SELECT * FROM DEV."Sales".Orders', dialect="redshift").in_tables
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    assert [ds.name for ds in facets.inputs] == ["dev.Sales.orders"]


def test_redshift_empty_column_list_unqualified_table_is_skipped():
    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = [
        {"ColumnList": [], "TableName": "#tmp"},
        read_file_json(CURRENT_DIR + "/table_details.json"),
    ]
    inputs = [DbTableMeta("#tmp"), DbTableMeta("dev.public.fruit")]
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)

    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])

    # No columns and no schema in the SQL: a temporary table from another
    # session must not be reported, or unrelated jobs would look connected
    assert [ds.name for ds in facets.inputs] == ["dev.public.fruit"]


def test_redshift_failed_describe_folds_ascii_only():
    from openlineage.common.sql import parse

    client = MagicMock()
    client.describe_statement.return_value = read_file_json(CURRENT_DIR + "/statement_details.json")
    client.describe_table.side_effect = RuntimeError("table not found")
    inputs = parse("SELECT * FROM DEV.PUBLIC.OrdersÄ", dialect="redshift").in_tables
    connection_details = dict(
        database=REDSHIFT_DATABASE,
        db_user=REDSHIFT_DATABASE_USER,
        cluster_identifier=CLUSTER_IDENTIFIER,
        region=REGION_NAME,
    )
    provider = RedshiftDataDatasetsProvider(client=client, connection_details=connection_details)
    facets = provider.get_facets("job_id", inputs=inputs, outputs=[])
    assert [ds.name for ds in facets.inputs] == ["dev.public.ordersÄ"]
