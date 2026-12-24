// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql, test_sql_dialect};
use openlineage_sql::{ColumnLineage, ColumnMeta};

#[test]
fn test_simple_cte() {
    let output = test_sql(
        "WITH my_cte AS (
            SELECT a,b,c FROM t1
         )
         SELECT a,c FROM my_cte",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "a".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("t1")),
                    name: "a".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "c".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("t1")),
                    name: "c".to_string()
                }]
            },
        ]
    );
}

/// Each column-lineage edge as `descendant <- origin.column`.
fn edges(sql: &str, dialect: &str) -> Vec<String> {
    test_sql_dialect(sql, dialect)
        .unwrap()
        .column_lineage
        .iter()
        .flat_map(|c| {
            c.lineage.iter().map(move |l| {
                format!(
                    "{} <- {}.{}",
                    c.descendant.name,
                    l.origin
                        .as_ref()
                        .map_or(String::new(), |o| o.qualified_name()),
                    l.name
                )
            })
        })
        .collect()
}

#[test]
fn cte_reference_in_another_case_traces_columns_to_the_table() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM raw.orders) INSERT INTO tgt SELECT id FROM orders",
            "snowflake",
        ),
        vec!["id <- raw.orders.id"]
    );
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM raw.orders) SELECT o.id FROM orders o",
            "snowflake",
        ),
        vec!["id <- raw.orders.id"]
    );
    assert_eq!(
        edges(
            "WITH \"c\" AS (SELECT id FROM src) SELECT id FROM C",
            "postgres",
        ),
        vec!["id <- src.id"]
    );
}

#[test]
fn cte_chain_in_another_case_traces_columns_to_the_table() {
    assert_eq!(
        edges(
            "WITH Base AS (SELECT id FROM src), Renamed AS (SELECT id AS key FROM base) \
             SELECT key FROM renamed",
            "snowflake",
        ),
        vec!["key <- src.id"]
    );
}

#[test]
fn quoted_cte_name_keeps_a_differently_folded_reference_as_a_table() {
    assert_eq!(
        edges(
            "WITH \"C\" AS (SELECT id FROM src) SELECT id FROM c",
            "postgres",
        ),
        vec!["id <- c.id"]
    );
}

#[test]
fn column_qualified_by_cte_name_in_another_case_traces_to_the_table() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM raw.orders) SELECT orders.id FROM orders",
            "snowflake",
        ),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn table_alias_takes_precedence_over_a_cte_of_the_same_folded_name() {
    assert_eq!(
        edges(
            "WITH c AS (SELECT x FROM s) SELECT C.x FROM t AS C",
            "snowflake",
        ),
        vec!["x <- t.x"]
    );
}

#[test]
fn table_alias_in_another_case_takes_precedence_over_a_cte() {
    assert_eq!(
        edges(
            "WITH c AS (SELECT x FROM s) SELECT c.x FROM t AS C",
            "snowflake"
        ),
        vec!["x <- t.x"]
    );
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT x FROM s) SELECT orders.x FROM t AS ORDERS",
            "snowflake"
        ),
        vec!["x <- t.x"]
    );
}

#[test]
fn qualifier_naming_an_unaliased_table_in_from_is_not_a_cte() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM wrong_src) SELECT orders.id FROM raw.orders",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
    let mut joined = edges(
        "WITH Orders AS (SELECT id FROM wrong_src) \
         SELECT o.id, orders.id AS id2 FROM Orders AS o JOIN raw.orders ON o.id = orders.id",
        "snowflake",
    );
    joined.sort();
    assert_eq!(joined, vec!["id <- wrong_src.id", "id2 <- raw.orders.id"]);
}

#[test]
fn qualifier_quoted_differently_from_its_cte_traces_to_the_table() {
    for (sql, dialect) in [
        (
            "WITH \"c\" AS (SELECT id FROM src) SELECT c.id FROM c",
            "postgres",
        ),
        (
            "WITH orders AS (SELECT id FROM src) SELECT `orders`.id FROM `orders`",
            "bigquery",
        ),
        (
            "WITH ORDERS AS (SELECT id FROM src) SELECT \"ORDERS\".id FROM \"ORDERS\"",
            "snowflake",
        ),
        (
            "WITH orders AS (SELECT id FROM src) SELECT [orders].id FROM [orders]",
            "mssql",
        ),
    ] {
        assert_eq!(
            edges(sql, dialect),
            vec!["id <- src.id"],
            "{dialect}: {sql}"
        );
    }
}

#[test]
fn recursive_self_reference_in_another_case_adds_no_column_lineage() {
    // Same output as the self-reference written in the CTE's own case.
    for (differing, matching, dialect) in [
        (
            "WITH RECURSIVE Nums AS (SELECT id AS n FROM seed UNION ALL SELECT n FROM nums) \
             INSERT INTO tgt SELECT n FROM nums",
            "WITH RECURSIVE Nums AS (SELECT id AS n FROM seed UNION ALL SELECT n FROM Nums) \
             INSERT INTO tgt SELECT n FROM Nums",
            "postgres",
        ),
        (
            "WITH Nums AS (SELECT id AS n FROM seed UNION ALL SELECT n FROM nums) \
             SELECT n FROM Nums",
            "WITH Nums AS (SELECT id AS n FROM seed UNION ALL SELECT n FROM Nums) \
             SELECT n FROM Nums",
            "snowflake",
        ),
    ] {
        assert_eq!(
            edges(differing, dialect),
            edges(matching, dialect),
            "{dialect}"
        );
    }
}

#[test]
fn identifier_function_in_single_table_select_resolves_the_cte() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM raw.orders) SELECT id FROM IDENTIFIER('orders')",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn qualifier_binds_to_the_from_clause_under_the_dialects_folding() {
    // No CTE involved: on main these reported tables that do not exist
    // (`orders`, `ORDERS`, `o`).
    assert_eq!(
        edges("SELECT orders.id FROM raw.orders", "snowflake"),
        vec!["id <- raw.orders.id"]
    );
    assert_eq!(
        edges("SELECT ORDERS.id FROM orders", "snowflake"),
        vec!["id <- orders.id"]
    );
    assert_eq!(
        edges("SELECT o.id FROM raw.orders AS O", "snowflake"),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn outer_from_item_does_not_capture_a_lateral_qualifier() {
    // `orders` inside the LATERAL subquery is the preceding `inner_src AS
    // orders`, so an outer `FROM raw.orders` must not change the result.
    // (Resolving an alias from inside a LATERAL subquery to its table is a
    // separate limitation: main reports `orders.id` for both queries.)
    let inner = "SELECT s.id FROM inner_src AS orders CROSS JOIN LATERAL (SELECT orders.id) AS s";
    assert_eq!(
        edges(
            &format!("SELECT ({inner}) AS id FROM raw.orders"),
            "postgres"
        ),
        edges(inner, "postgres")
    );
}

#[test]
fn alias_inside_a_parenthesized_join_shadows_an_outer_from_item() {
    assert_eq!(
        edges(
            "SELECT (SELECT orders.id FROM (inner_src AS orders CROSS JOIN helper)) AS id \
             FROM raw.orders",
            "postgres"
        ),
        vec!["id <- inner_src.id"]
    );
}

#[test]
fn qualifier_in_a_nested_query_does_not_bind_to_an_enclosing_from_item() {
    // Only a SELECT's own FROM clause binds a qualifier. Which outer item a
    // nested `orders` names depends on LATERAL, APPLY and the dialect, so
    // these keep the result they have on `main`.
    for (sql, dialect) in [
        (
            "SELECT (SELECT s.id FROM stage.orders CROSS JOIN (SELECT orders.id) AS s) AS id \
             FROM raw.orders",
            "postgres",
        ),
        (
            "SELECT (SELECT s.id FROM stage.orders CROSS APPLY (SELECT orders.id) AS s) AS id \
             FROM raw.orders",
            "mssql",
        ),
    ] {
        assert_eq!(
            edges(sql, dialect),
            vec!["id <- orders.id"],
            "{dialect}: {sql}"
        );
    }
}

#[test]
fn cte_does_not_capture_a_qualifier_an_enclosing_from_item_introduces() {
    // `orders` may name `raw.orders` in both, so CTE `Orders` must not take
    // it; the qualifier stays as written, as on `main`.
    for sql in [
        "WITH Orders AS (SELECT id FROM wrong_src) \
         SELECT id FROM (SELECT 1) t JOIN raw.orders ON 1 = (SELECT orders.id FROM helper)",
        "WITH Orders AS (SELECT id FROM wrong_src) \
         SELECT (SELECT orders.id FROM helper) AS id FROM raw.orders",
    ] {
        assert_eq!(edges(sql, "snowflake"), vec!["id <- orders.id"], "{sql}");
    }
}

#[test]
fn correlated_reference_to_a_cte_in_another_case_traces_to_the_table() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM raw.orders) \
             SELECT (SELECT orders.id FROM helper) AS id FROM orders",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn unaliased_pivot_introduces_the_name_of_the_table_it_wraps() {
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM wrong_src) \
             SELECT orders.id FROM raw.orders PIVOT(SUM(amount) FOR month IN ('JAN'))",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM wrong_src) \
             SELECT o.id FROM raw.orders AS o PIVOT(SUM(amount) FOR month IN ('JAN'))",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn alias_of_a_cte_is_not_taken_by_a_cte_named_like_the_alias() {
    let sql = "WITH Orders AS (SELECT id FROM src1), O AS (SELECT id FROM wrong_src) \
               UPDATE tgt SET x = (SELECT o.id) FROM orders AS o";
    for dialect in ["postgres", "snowflake"] {
        let edges = edges(sql, dialect);
        assert!(
            edges.iter().all(|edge| !edge.contains("wrong_src")),
            "{dialect}: {edges:?}"
        );
    }
}

#[test]
fn lateral_inside_a_parenthesized_join_is_not_captured_by_an_outer_from_item() {
    let inner = "SELECT s.id \
                 FROM (inner_src AS orders CROSS JOIN LATERAL (SELECT orders.id) AS s)";
    assert_eq!(
        edges(
            &format!("SELECT ({inner}) AS id FROM raw.orders"),
            "postgres"
        ),
        edges(inner, "postgres")
    );
}

#[test]
fn test_cte_column_lineage_with_case_differing_reference() {
    // The reference MYCTE names the CTE defined as MyCte (Snowflake
    // folds unquoted names to upper case): its columns expand through
    // the CTE body, as they do for a same-spelling reference, instead
    // of pointing at the phantom CTE name.
    let output = crate::test_utils::test_sql_dialect(
        "WITH MyCte AS (SELECT a FROM t1) SELECT a FROM MYCTE",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "a".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("t1")),
                name: "a".to_string()
            }]
        }]
    );
}
#[test]
fn test_cte_column_lineage_rename_with_folded_reference() {
    // Postgres folds unquoted names to lower case: mycte names the
    // CTE defined as MyCte, and the renamed column traces back to the
    // body's column.
    let output = crate::test_utils::test_sql_dialect(
        "WITH MyCte AS (SELECT a AS x FROM t1) SELECT x FROM mycte",
        "postgres",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "x".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("t1")),
                name: "a".to_string()
            }]
        }]
    );
}

fn column(name: &str, origin: &str) -> ColumnLineage {
    ColumnLineage {
        descendant: ColumnMeta {
            origin: None,
            name: name.to_string(),
        },
        lineage: vec![ColumnMeta {
            origin: Some(table(origin)),
            name: name.to_string(),
        }],
    }
}

#[test]
fn test_cte_select_wildcard_from_table() {
    let output = test_sql(
        "WITH source AS (SELECT * FROM raw_customers WHERE active)
         SELECT id, name FROM source",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            column("id", "raw_customers"),
            column("name", "raw_customers")
        ]
    );
}

#[test]
fn test_cte_select_wildcard_from_table_through_another_cte() {
    let output = test_sql(
        "WITH source AS (SELECT * FROM raw_customers),
              renamed AS (SELECT id AS customer_id FROM source)
         SELECT customer_id FROM renamed",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "customer_id".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("raw_customers")),
                name: "id".to_string()
            }]
        }]
    );
}

#[test]
fn test_cte_select_wildcard_from_cte() {
    let output = test_sql(
        "WITH base AS (SELECT a AS id FROM t1),
              source AS (SELECT * FROM base)
         SELECT id FROM source",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "id".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("t1")),
                name: "a".to_string()
            }]
        }]
    );
}

#[test]
fn test_derived_table_select_wildcard_from_table() {
    let output = test_sql("SELECT s.id, s.name FROM (SELECT * FROM raw_customers) s").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            column("id", "raw_customers"),
            column("name", "raw_customers")
        ]
    );
}

#[test]
fn test_cte_select_wildcard_from_join_keeps_cte_origin() {
    let output = test_sql(
        "WITH source AS (
            SELECT * FROM raw_customers c JOIN raw_orders o ON c.id = o.customer_id
         )
         SELECT id FROM source",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "source")]);
}

#[test]
fn test_cte_select_wildcard_with_modifier_keeps_cte_origin() {
    let output = test_sql_dialect(
        "WITH source AS (SELECT * EXCLUDE (secret) FROM raw_customers)
         SELECT id FROM source",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "source")]);
}

#[test]
fn test_cte_select_wildcard_from_identifier_function() {
    let output = test_sql_dialect(
        "WITH source AS (SELECT * FROM IDENTIFIER('raw_customers'))
         SELECT id FROM source",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "raw_customers")]);
}

#[test]
fn test_cte_select_wildcard_with_lateral_view_keeps_cte_origin() {
    let output = test_sql_dialect(
        "WITH source AS (SELECT * FROM t LATERAL VIEW explode(arr) x AS col)
         SELECT col FROM source",
        "hive",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("col", "source")]);
}

#[test]
fn test_cte_with_column_list_select_wildcard_keeps_cte_origin() {
    let output = test_sql("WITH source(x) AS (SELECT * FROM t) SELECT x FROM source").unwrap();
    assert_eq!(output.column_lineage, vec![column("x", "source")]);
}

#[test]
fn test_derived_table_with_column_list_select_wildcard_keeps_alias_origin() {
    let output = test_sql("SELECT s.x FROM (SELECT * FROM t) s(x)").unwrap();
    assert_eq!(output.column_lineage, vec![column("x", "s")]);
}

#[test]
fn test_cte_select_wildcard_from_table_with_column_list_keeps_cte_origin() {
    let output = test_sql("WITH source AS (SELECT * FROM t AS r(x)) SELECT x FROM source").unwrap();
    assert_eq!(output.column_lineage, vec![column("x", "source")]);
}

#[test]
fn test_cte_select_wildcard_not_shadowed_by_derived_table_alias_in_another_cte() {
    let output = test_sql(
        "WITH c AS (SELECT * FROM t1),
              d AS (SELECT * FROM (SELECT * FROM t2) c)
         SELECT id FROM c",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "t1")]);
}

#[test]
fn test_cte_select_wildcard_from_table_named_like_later_cte() {
    let output = test_sql(
        "WITH a AS (SELECT * FROM b),
              b AS (SELECT * FROM a)
         SELECT id FROM b",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "b")]);
}

#[test]
fn test_cte_reading_table_named_like_later_select_wildcard_cte() {
    let output = test_sql(
        "WITH a AS (SELECT id FROM b),
              b AS (SELECT * FROM c)
         SELECT id FROM a",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "b")]);
}

#[test]
fn test_derived_table_select_wildcard_does_not_resolve_through_sibling() {
    for sql in [
        "SELECT t1.id FROM (SELECT * FROM t2) t1 JOIN (SELECT * FROM t1) t2 ON t1.id = t2.id",
        "SELECT t1.id FROM (SELECT * FROM t2) t1 JOIN (SELECT * FROM t3) t2 ON t1.id = t2.id",
        "SELECT t1.id FROM (SELECT id FROM t2) t1 JOIN (SELECT * FROM t3) t2 ON t1.id = t2.id",
    ] {
        let output = test_sql(sql).unwrap();
        assert_eq!(output.column_lineage, vec![column("id", "t2")], "{sql}");
    }
}

#[test]
fn test_derived_table_select_wildcard_unqualified_columns() {
    let output = test_sql("SELECT id, name FROM (SELECT * FROM raw_customers) s").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            column("id", "raw_customers"),
            column("name", "raw_customers")
        ]
    );
}

#[test]
fn test_cte_select_wildcard_from_identifier_function_with_args() {
    for dialect in ["databricks", "mssql"] {
        let output = test_sql_dialect(
            "WITH source AS (SELECT * FROM IDENTIFIER('raw_customers'))
             SELECT id FROM source",
            dialect,
        )
        .unwrap();
        assert_eq!(
            output.column_lineage,
            vec![column("id", "raw_customers")],
            "{dialect}"
        );
    }
}

#[test]
fn test_cte_select_wildcard_from_table_function_keeps_cte_origin() {
    let output = test_sql_dialect(
        "WITH source AS (SELECT * FROM my_tvf(1)) SELECT id FROM source",
        "databricks",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "source")]);
}

#[test]
fn test_cte_select_wildcard_not_shadowed_by_derived_table_alias_in_update_cte() {
    let output = test_sql(
        "WITH c AS (SELECT * FROM t1),
              d AS (UPDATE target SET x = c.x FROM (SELECT * FROM t2) c)
         SELECT id FROM c",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "t1")]);
}

#[test]
fn test_cte_select_wildcard_alias_quoted_differently() {
    for sql in [
        r#"WITH "source" AS (SELECT * FROM raw_customers) SELECT id FROM source"#,
        r#"WITH source AS (SELECT * FROM raw_customers) SELECT id FROM "source""#,
    ] {
        let output = test_sql(sql).unwrap();
        assert_eq!(
            output.column_lineage,
            vec![column("id", "raw_customers")],
            "{sql}"
        );
    }
}

#[test]
fn test_cte_select_wildcard_changing_columns_keeps_cte_origin() {
    for (sql, dialect, name) in [
        (
            "WITH s AS (SELECT AS STRUCT * FROM raw_customers) SELECT id FROM s",
            "bigquery",
            "id",
        ),
        (
            "WITH s AS (SELECT * EXCLUDE secret FROM raw_customers) SELECT id FROM s",
            "redshift",
            "id",
        ),
        (
            "WITH s AS (SELECT * FROM raw_customers WITH ORDINALITY) SELECT ordinality FROM s",
            "postgres",
            "ordinality",
        ),
        (
            "WITH s AS (SELECT * FROM raw_customers[0]) SELECT id FROM s",
            "redshift",
            "id",
        ),
    ] {
        let output = test_sql_dialect(sql, dialect).unwrap();
        assert_eq!(output.column_lineage, vec![column(name, "s")], "{sql}");
    }
}

#[test]
fn test_cte_select_wildcard_from_table_named_like_later_explicit_cte() {
    let output = test_sql(
        "WITH a AS (SELECT * FROM b),
              b AS (SELECT id FROM c)
         SELECT id FROM a",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "b")]);
}

#[test]
fn test_cte_select_wildcard_alias_with_dot_is_not_a_qualified_table() {
    let output =
        test_sql(r#"WITH "s.t" AS (SELECT * FROM raw_customers) SELECT id FROM s.t"#).unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "s.t")]);
}

fn renamed(name: &str, origin: &str, origin_name: &str) -> ColumnLineage {
    ColumnLineage {
        descendant: ColumnMeta {
            origin: None,
            name: name.to_string(),
        },
        lineage: vec![ColumnMeta {
            origin: Some(table(origin)),
            name: origin_name.to_string(),
        }],
    }
}

#[test]
fn test_cte_named_like_table_read_through_earlier_select_wildcard_cte() {
    for sql in [
        "WITH source AS (SELECT * FROM orders),
              orders AS (SELECT order_id AS id FROM source)
         SELECT id FROM orders",
        "WITH source AS (SELECT * FROM orders),
              orders AS (
                  SELECT source.order_id AS id, other.y AS order_id
                  FROM source JOIN other ON source.id = other.id
              )
         SELECT id FROM orders",
    ] {
        let output = test_sql(sql).unwrap();
        assert_eq!(
            output.column_lineage,
            vec![renamed("id", "orders", "order_id")],
            "{sql}"
        );
    }
}

#[test]
fn test_cte_reading_select_wildcard_cte_of_table_named_like_later_cte() {
    let output = test_sql(
        "WITH a AS (SELECT * FROM b),
              d AS (SELECT id FROM a),
              b AS (SELECT x AS id FROM c)
         SELECT id FROM d",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "b")]);
}

#[test]
fn test_cte_reading_table_named_like_later_cte() {
    let output = test_sql(
        "WITH a AS (SELECT id FROM b),
              b AS (SELECT x AS id FROM c)
         SELECT id FROM a",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "b")]);
}

#[test]
fn test_cte_select_wildcard_from_cte_quoted_differently() {
    for sql in [
        r#"WITH "base" AS (SELECT a AS id FROM t1),
                source AS (SELECT * FROM base)
           SELECT id FROM source"#,
        r#"WITH "base" AS (SELECT a AS id FROM t1),
                source AS (SELECT * FROM base),
                final AS (SELECT id FROM source)
           SELECT id FROM final"#,
    ] {
        let output = test_sql(sql).unwrap();
        assert_eq!(
            output.column_lineage,
            vec![renamed("id", "t1", "a")],
            "{sql}"
        );
    }
}

#[test]
fn test_recursive_cte_resolves_its_own_columns() {
    let output = test_sql(
        "WITH RECURSIVE r AS (SELECT a FROM t UNION ALL SELECT a FROM r)
         SELECT a FROM r",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("a", "t")]);
}

#[test]
fn test_cte_select_wildcard_from_function_in_schema_named_identifier_keeps_cte_origin() {
    let output = test_sql_dialect(
        "WITH source AS (SELECT * FROM identifier.my_tvf('raw_customers')) SELECT id FROM source",
        "databricks",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "source")]);
}

#[test]
fn test_recursive_with_select_wildcard_from_later_cte() {
    for sql in [
        "WITH RECURSIVE a AS (SELECT id FROM b), b AS (SELECT * FROM t) SELECT id FROM a",
        "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT id FROM t) SELECT id FROM a",
        "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT * FROM t) SELECT id FROM a",
    ] {
        let output = test_sql_dialect(sql, "postgres").unwrap();
        assert_eq!(output.column_lineage, vec![column("id", "t")], "{sql}");
    }
}

#[test]
fn test_cte_select_wildcard_reference_in_another_case() {
    let output = test_sql_dialect(
        "WITH Orders AS (SELECT * FROM raw), latest AS (SELECT * FROM ORDERS) SELECT id FROM Latest",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![column("id", "raw")]);
}
