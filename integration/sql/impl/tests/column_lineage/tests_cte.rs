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
    // The JOIN predicate cannot supply the projected id. Only raw.orders
    // can supply it, and the unrelated CTE must not capture the reference.
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM wrong_src)
               SELECT id FROM (SELECT 1) t JOIN raw.orders ON 1 = (SELECT orders.id FROM helper)",
            "snowflake"
        ),
        vec!["id <- raw.orders.id"]
    );
    assert_eq!(
        edges(
            "WITH Orders AS (SELECT id FROM wrong_src)
               SELECT (SELECT orders.id FROM helper) AS id FROM raw.orders",
            "snowflake"
        ),
        vec!["id <- orders.id"]
    );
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

// A derived table named like a CTE, whose body reads that CTE: its columns
// trace through the CTE rather than to themselves.
#[test]
fn derived_table_named_like_the_cte_it_reads_traces_through_the_cte() {
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges(
                "WITH d AS (SELECT a FROM src) SELECT d.a FROM (SELECT a FROM d) AS d",
                dialect
            ),
            vec!["a <- src.a"],
            "{dialect}"
        );
    }
}

// Two CTEs of one name, the second reading the first, as the earlier test
// `test_cte_with_cycles` checks with column lists; here in another case.
#[test]
fn cte_redefined_in_another_case_traces_through_the_first_definition() {
    assert_eq!(
        edges(
            "WITH c AS (SELECT a FROM src), C AS (SELECT a FROM c) SELECT a FROM C",
            "postgres"
        ),
        vec!["a <- src.a"]
    );
}

#[test]
fn write_target_spelled_like_a_cte_keeps_its_column_lineage() {
    assert_eq!(
        edges(
            "WITH c AS (SELECT a FROM src) INSERT INTO c (a) SELECT a FROM c",
            "postgres"
        ),
        vec!["a <- src.a"]
    );
}

// Only a column's reference to itself is dropped: a renamed column of a
// derived table named like its CTE keeps its lineage through the CTE.
#[test]
fn derived_table_named_like_its_cte_keeps_a_renamed_column() {
    assert_eq!(
        edges(
            "WITH d AS (SELECT a FROM src) SELECT d.x FROM (SELECT a AS x FROM d) AS d",
            "postgres"
        ),
        vec!["x <- src.a"]
    );
}

// A CTE named like the table it reads, as dbt models often are: a renamed
// column traces to the table's column, and an unchanged one keeps its name.
#[test]
fn cte_named_like_the_table_it_reads_keeps_renamed_columns() {
    assert_eq!(
        edges(
            "WITH orders AS (SELECT id, amount AS amt FROM orders) SELECT id, amt FROM orders",
            "postgres"
        ),
        vec!["amt <- orders.amount", "id <- orders.id"]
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

#[test]
fn join_keeps_known_outputs_of_partial_and_union_projections() {
    for (body, name, mut expected) in [
        (
            "SELECT id, count(*) FROM a GROUP BY id",
            "id",
            vec!["id <- a.id"],
        ),
        ("SELECT *, upper(x) AS y FROM a", "y", vec!["y <- a.x"]),
        (
            "SELECT x AS id FROM a UNION ALL SELECT y AS id FROM c",
            "id",
            vec!["id <- a.x", "id <- c.y"],
        ),
    ] {
        expected.push("v <- b.z");
        expected.sort();
        for sql in [
            format!("WITH p AS ({body}), q AS (SELECT z AS v FROM b) INSERT INTO o SELECT {name}, v FROM p JOIN q ON p.{name}=q.v"),
            format!("INSERT INTO o SELECT {name}, v FROM ({body}) p JOIN (SELECT z AS v FROM b) q ON p.{name}=q.v"),
        ] {
            let mut actual = edges(&sql, "postgres");
            actual.sort();
            assert_eq!(actual, expected, "{sql}");
        }
    }
    assert!(edges(
        "SELECT missing FROM (SELECT id, count(*) FROM a GROUP BY id) p JOIN b ON p.id=b.id",
        "postgres"
    )
    .is_empty());
}

#[test]
fn parenthesized_joins_preserve_visibility_and_key_ambiguity() {
    for sql in [
        "INSERT INTO o SELECT id FROM ((SELECT x AS id FROM a) d JOIN (SELECT y AS v FROM b) e ON d.id=e.v)",
        "SELECT id FROM (((SELECT x AS id FROM a) d JOIN (SELECT y AS v FROM b) e ON d.id=e.v) CROSS JOIN (SELECT z FROM c) f)",
    ] {
        assert_eq!(edges(sql, "postgres"), vec!["id <- a.x"], "{sql}");
    }
    for sql in [
        "SELECT id FROM ((SELECT x AS id FROM a) d JOIN (SELECT y AS id FROM b) e ON d.id=e.id)",
        "SELECT id FROM ((SELECT x AS id FROM a) d JOIN b USING (id))",
        "SELECT id FROM ((SELECT x AS id FROM a) d NATURAL JOIN b)",
        "SELECT id FROM ((SELECT x AS id FROM a) d JOIN (SELECT y AS v FROM b) e ON d.id=e.v) g CROSS JOIN (SELECT z FROM c) f",
    ] {
        assert!(edges(sql, "postgres").is_empty(), "{sql}");
    }
}

#[test]
fn semi_and_anti_joins_only_project_the_preserved_side() {
    for (dialect, sql, expected) in [
        (
            "hive",
            "SELECT id FROM a LEFT SEMI JOIN (SELECT x AS id FROM b) d ON a.id = d.id",
            vec!["id <- a.id"],
        ),
        (
            "databricks",
            "WITH d AS (SELECT x AS id FROM b) SELECT id, name FROM a LEFT ANTI JOIN d ON a.id = d.id",
            vec!["id <- a.id", "name <- a.name"],
        ),
        (
            "generic",
            "SELECT id FROM (SELECT x AS id FROM a) d RIGHT SEMI JOIN b ON d.id = b.id",
            vec!["id <- b.id"],
        ),
        (
            "generic",
            "SELECT id FROM (SELECT x AS id FROM a) d RIGHT ANTI JOIN b ON d.id = b.id",
            vec!["id <- b.id"],
        ),
        (
            "generic",
            "SELECT id FROM (SELECT x AS id FROM a) d SEMI JOIN b USING (id)",
            vec!["id <- a.x"],
        ),
        (
            "generic",
            "SELECT id FROM a ANTI JOIN (SELECT x AS id FROM b) d ON a.id = d.id",
            vec!["id <- a.id"],
        ),
    ] {
        assert_eq!(edges(sql, dialect), expected, "{sql}");
        let inputs = test_sql_dialect(sql, dialect).unwrap().table_lineage.in_tables;
        assert_eq!(inputs, vec![table("a"), table("b")], "{sql}");
    }
}

#[test]
fn right_anti_hides_only_its_left_chain() {
    let sql = "SELECT id, label FROM (SELECT z AS label FROM labels) l,
               (SELECT x AS id FROM a) d JOIN b USING (id)
               RIGHT ANTI JOIN c ON b.id = c.id
               LEFT SEMI JOIN (SELECT y AS id FROM e) f ON c.id = f.id";
    assert_eq!(
        edges(sql, "generic"),
        vec!["id <- c.id", "label <- labels.z"]
    );
}
