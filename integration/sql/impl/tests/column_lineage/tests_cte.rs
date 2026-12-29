// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql};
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

/// Each column-lineage edge as `descendant <- origin.column`, sorted.
fn edges(sql: &str, dialect: &str) -> Vec<String> {
    edges_with_schema(sql, dialect, None)
}

fn edges_with_schema(sql: &str, dialect: &str, schema: Option<&str>) -> Vec<String> {
    let mut edges: Vec<String> = openlineage_sql::parse_sql(
        sql,
        openlineage_sql::get_dialect(dialect),
        schema.map(str::to_string),
    )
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
    .collect();
    edges.sort();
    edges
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
fn qualifier_in_a_nested_query_binds_per_sql_scoping() {
    // Non-LATERAL derived table in Postgres cannot see sibling `stage.orders`,
    // so `orders.id` binds to the enclosing `raw.orders`. MSSQL `CROSS APPLY`
    // can see preceding `stage.orders`, shadowing the outer `raw.orders`.
    for (sql, dialect, expected) in [
        (
            "SELECT (SELECT s.id FROM stage.orders CROSS JOIN (SELECT orders.id) AS s) AS id \
             FROM raw.orders",
            "postgres",
            "id <- raw.orders.id",
        ),
        (
            "SELECT (SELECT s.id FROM stage.orders CROSS APPLY (SELECT orders.id) AS s) AS id \
             FROM raw.orders",
            "mssql",
            "id <- stage.orders.id",
        ),
    ] {
        assert_eq!(edges(sql, dialect), vec![expected], "{dialect}: {sql}");
    }
}

#[test]
fn cte_does_not_capture_a_qualifier_an_enclosing_from_item_introduces() {
    // `orders` names `raw.orders` from the enclosing FROM clause in both,
    // so CTE `Orders` must not take it, and it traces to that table.
    for sql in [
        "WITH Orders AS (SELECT id FROM wrong_src) \
         SELECT id FROM (SELECT 1) t JOIN raw.orders ON 1 = (SELECT orders.id FROM helper)",
        "WITH Orders AS (SELECT id FROM wrong_src) \
         SELECT (SELECT orders.id FROM helper) AS id FROM raw.orders",
    ] {
        assert_eq!(
            edges(sql, "snowflake"),
            vec!["id <- raw.orders.id"],
            "{sql}"
        );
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

// #5179: a schema-qualified table spelled like a CTE is the table, also when
// the default schema makes its full name equal to the CTE's.
#[test]
fn schema_qualified_table_named_like_a_cte_is_the_table() {
    for dialect in ["postgres", "snowflake"] {
        for schema in [Some("public"), None] {
            assert_eq!(
                edges_with_schema(
                    "WITH c AS (SELECT a AS id FROM t) SELECT id FROM public.c",
                    dialect,
                    schema
                ),
                vec!["id <- public.c.id"],
                "{dialect}, default schema {schema:?}"
            );
        }
    }
}

// The bare reference still resolves through the CTE, with or without a
// default schema.
#[test]
fn bare_reference_to_a_cte_still_resolves_with_a_default_schema() {
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) SELECT id FROM c",
                dialect,
                Some("public")
            ),
            vec!["id <- public.t.a"],
            "{dialect}"
        );
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) SELECT id FROM c",
                dialect,
                None
            ),
            vec!["id <- t.a"],
            "{dialect}"
        );
    }
}

// The other ways a query names a CTE or a table spelled like it, under a
// default schema: a qualifier naming the CTE, an alias of the CTE, a table
// aliased with the CTE's name, and a qualified table read by a qualifier.
#[test]
fn cte_and_table_of_the_same_name_stay_apart_under_a_default_schema() {
    let cases = [
        (
            "WITH c AS (SELECT a AS id FROM t) SELECT c.id FROM c",
            "id <- public.t.a",
        ),
        (
            "WITH c AS (SELECT a AS id FROM t) SELECT x.id FROM c AS x",
            "id <- public.t.a",
        ),
        (
            "WITH c AS (SELECT a AS id FROM t) SELECT c.id FROM u AS c",
            "id <- public.u.id",
        ),
        (
            "WITH c AS (SELECT a AS id FROM t) SELECT c.id FROM public.c",
            "id <- public.c.id",
        ),
    ];
    for dialect in ["postgres", "snowflake"] {
        for (sql, edge) in cases {
            assert_eq!(
                edges_with_schema(sql, dialect, Some("public")),
                vec![edge],
                "{dialect}: {sql}"
            );
        }
    }
}

// Aliasing CTE `c` as `c` alongside `public.c` must not hijack `public.c`
// column lineage back to CTE `c` (whether via alias `p` or qualified `public.c.id`).
#[test]
fn self_aliased_cte_joined_with_schema_qualified_table_keeps_both_distinct() {
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) \
                 SELECT c.id AS cte_id, p.id AS tbl_id \
                 FROM c AS c JOIN public.c AS p ON c.id = p.id",
                dialect,
                Some("public"),
            ),
            vec!["cte_id <- public.t.a", "tbl_id <- public.c.id"],
            "{dialect}"
        );
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) \
                 SELECT public.c.id FROM c AS c JOIN public.c ON c.id = public.c.id",
                dialect,
                Some("public"),
            ),
            vec!["id <- public.c.id"],
            "{dialect}"
        );
    }
}

// A CTE redefined under its own name keeps its earlier lineage and renamed
// columns under a default schema too.
#[test]
fn cte_reading_its_own_name_under_a_default_schema() {
    let cases = [
        (
            "WITH tab1 AS (SELECT s.col1, s.col2 FROM stg AS s), \
             tab1 AS (SELECT col1, col2 FROM tab1) SELECT col1, col2 FROM tab1",
            vec!["col1 <- public.stg.col1", "col2 <- public.stg.col2"],
        ),
        (
            "WITH tab1 AS (SELECT s.col1, s.col2 FROM stg AS s), \
             tab1 AS (SELECT col1, col2 AS renamed FROM tab1) SELECT col1, renamed FROM tab1",
            vec!["col1 <- public.stg.col1", "renamed <- public.stg.col2"],
        ),
        (
            "WITH c AS (SELECT a FROM src) SELECT c.a FROM (SELECT a FROM c) AS c",
            vec!["a <- public.src.a"],
        ),
        (
            "WITH orders AS (SELECT id, amount AS amt FROM orders) SELECT id, amt FROM orders",
            vec!["amt <- public.orders.amount", "id <- public.orders.id"],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(
            edges_with_schema(sql, "postgres", Some("public")),
            expected,
            "{sql}"
        );
    }
}

// Whether a qualifier names an alias or a CTE is decided by the FROM clause
// of its own SELECT: an enclosing `u AS c` does not turn an inner `FROM c`
// into an alias, and a derived table aliased like a CTE is read through its
// own columns rather than the CTE's.
#[test]
fn alias_or_cte_is_decided_by_the_qualifiers_own_from_clause() {
    let cases = [
        (
            "WITH c AS (SELECT a AS id FROM t) \
             SELECT d.id FROM u AS c CROSS JOIN (SELECT c.id FROM c) AS d",
            ["id <- public.t.a", "id <- t.a"],
        ),
        (
            "WITH c AS (SELECT a AS id FROM t) SELECT c.id FROM (SELECT b AS id FROM u) AS c",
            ["id <- public.u.b", "id <- u.b"],
        ),
    ];
    for dialect in ["postgres", "snowflake"] {
        for (sql, [with_schema, without]) in cases {
            assert_eq!(
                edges_with_schema(sql, dialect, Some("public")),
                vec![with_schema],
                "{dialect}, default schema: {sql}"
            );
            assert_eq!(
                edges_with_schema(sql, dialect, None),
                vec![without],
                "{dialect}, no default schema: {sql}"
            );
        }
    }
}

// A non-LATERAL derived table cannot bind to its own alias or to a later
// sibling in the same FROM clause; it still binds to an enclosing SELECT.
#[test]
fn non_lateral_derived_table_does_not_capture_self_or_later_sibling() {
    let cases = [
        // Self-capture
        (
            "WITH c AS (SELECT a AS id FROM t) \
             SELECT (SELECT c.r FROM (SELECT c.id AS r) AS c) AS out_r FROM u AS c",
            ["r <- public.u.id", "r <- u.id"],
        ),
        // Later non-LATERAL sibling capture
        (
            "WITH c AS (SELECT a AS id FROM t) \
             SELECT (SELECT d.r FROM (SELECT c.id AS r) AS d JOIN v AS c ON d.r = c.id) AS out_r \
             FROM u AS c",
            ["r <- public.u.id", "r <- u.id"],
        ),
    ];
    for dialect in ["postgres", "snowflake"] {
        for (sql, [with_schema, without]) in cases {
            assert_eq!(
                edges_with_schema(sql, dialect, Some("public")),
                vec![with_schema],
                "{dialect}, default schema: {sql}"
            );
            assert_eq!(
                edges_with_schema(sql, dialect, None),
                vec![without],
                "{dialect}, no default schema: {sql}"
            );
        }
    }
}

// A LATERAL / CROSS APPLY derived table sees preceding FROM items, but not
// itself or later siblings.
#[test]
fn lateral_and_apply_see_only_preceding_from_items() {
    for (sql, expected) in [
        (
            "WITH c AS (SELECT a AS id FROM t) \
             SELECT (SELECT c.r FROM u AS c CROSS JOIN LATERAL (SELECT c.id AS r) AS c \
                     JOIN v AS c2 ON c.r = c2.id) AS out_r FROM w AS c",
            "r <- u.id",
        ),
        (
            "WITH c AS (SELECT a AS id FROM t) \
             SELECT (SELECT d.r FROM x AS z CROSS JOIN LATERAL (SELECT c.id AS r) AS d \
                     JOIN v AS c ON d.r = c.id) AS out_r FROM u AS c",
            "r <- u.id",
        ),
    ] {
        assert_eq!(edges(sql, "postgres"), vec![expected], "{sql}");
    }
    assert_eq!(
        edges(
            "SELECT (SELECT d.r FROM stage.orders CROSS APPLY (SELECT orders.id AS r) AS d \
                     JOIN other.orders ON d.r = orders.id) AS out_r FROM raw.orders",
            "mssql"
        ),
        vec!["r <- stage.orders.id"]
    );
}

// A qualifier in a nested query that its own FROM clause does not introduce
// names the FROM item of an enclosing SELECT with that name, before the CTE:
// what an alias renames (`FROM c AS c` is the CTE, `FROM u AS c` is `u`), the
// table an unaliased item names, and a derived table's own columns. A FROM
// clause of the nested query that does introduce the name wins over them.
#[test]
fn qualifier_in_a_nested_query_names_the_enclosing_from_item() {
    let cte = "WITH c AS (SELECT a AS id FROM t) ";
    let cases = [
        (
            "SELECT (SELECT c.id) AS r FROM c AS c",
            ["id <- public.t.a", "id <- t.a"],
        ),
        (
            "SELECT (SELECT c.id) AS r FROM c",
            ["id <- public.t.a", "id <- t.a"],
        ),
        (
            "SELECT (SELECT c.id) AS r FROM u AS c",
            ["id <- public.u.id", "id <- u.id"],
        ),
        // The alias is matched under the dialect's folding, as it is written
        // in its FROM clause, not as the qualifier spells it.
        (
            "SELECT (SELECT c.id) AS r FROM u AS C",
            ["id <- public.u.id", "id <- u.id"],
        ),
        (
            "SELECT (SELECT c.id) AS r FROM c AS C",
            ["id <- public.t.a", "id <- t.a"],
        ),
        // The nearest enclosing FROM item that introduces the name wins,
        // a derived table's alias included.
        (
            "SELECT (SELECT (SELECT c.id) FROM (SELECT b AS id FROM w) AS c) AS r FROM u AS c",
            ["id <- public.w.b", "id <- w.b"],
        ),
        (
            "SELECT (SELECT (SELECT c.id) FROM x AS c) AS r FROM u AS c",
            ["id <- public.x.id", "id <- x.id"],
        ),
        // An alias of the nested SELECT named like the relation the
        // enclosing alias renames (`u`) or like a table the CTE reads (`t`)
        // does not take the qualifier's table.
        (
            "SELECT (SELECT c.id FROM t AS u) AS r FROM u AS c",
            ["id <- public.u.id", "id <- u.id"],
        ),
        (
            "SELECT d.r FROM u AS c CROSS JOIN LATERAL (SELECT c.id AS r FROM t AS u) AS d",
            ["r <- public.u.id", "r <- u.id"],
        ),
        (
            "SELECT (SELECT c.id FROM w AS s) AS r FROM s.c",
            ["id <- s.c.id", "id <- s.c.id"],
        ),
        (
            "SELECT (SELECT c.id FROM w AS t) AS r FROM c AS c",
            ["id <- public.t.a", "id <- t.a"],
        ),
        (
            "SELECT (SELECT c.id) AS r FROM s.c",
            ["id <- s.c.id", "id <- s.c.id"],
        ),
        (
            "SELECT (SELECT c.id) AS r FROM (SELECT b AS id FROM u) AS c",
            ["id <- public.u.b", "id <- u.b"],
        ),
        (
            "SELECT d.r FROM u AS c CROSS JOIN (SELECT c.id AS r FROM c) AS d",
            ["r <- public.t.a", "r <- t.a"],
        ),
    ];
    for dialect in ["postgres", "snowflake"] {
        for (query, [with_schema, without]) in cases {
            let sql = format!("{cte}{query}");
            assert_eq!(
                edges_with_schema(&sql, dialect, Some("public")),
                vec![with_schema],
                "{dialect}, default schema: {sql}"
            );
            assert_eq!(
                edges_with_schema(&sql, dialect, None),
                vec![without],
                "{dialect}, no default schema: {sql}"
            );
        }
    }
}

// An unused CTE must never change correlated subquery lineage.
#[test]
fn unused_cte_does_not_change_correlated_subquery_lineage() {
    for dialect in ["postgres", "snowflake"] {
        for schema in [Some("public"), None] {
            let without_cte =
                edges_with_schema("SELECT (SELECT c.id) AS r FROM u AS c", dialect, schema);
            let with_cte = edges_with_schema(
                "WITH c AS (SELECT 1) SELECT (SELECT c.id) AS r FROM u AS c",
                dialect,
                schema,
            );
            assert_eq!(with_cte, without_cte, "{dialect}, {schema:?}");
        }
    }
}

// Correlated subqueries in UPDATE resolve FROM correlation names cleanly
// under a default schema for both `FROM c AS c` (CTE) and `FROM public.c`
// (real table), as well as the target table itself.
#[test]
fn update_correlated_subquery_separates_cte_and_schema_qualified_table() {
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) UPDATE tgt SET x = (SELECT c.id) FROM c AS c",
                dialect,
                Some("public"),
            ),
            vec!["id <- public.t.a"],
            "{dialect}"
        );
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) UPDATE tgt SET x = (SELECT c.id) FROM public.c",
                dialect,
                Some("public"),
            ),
            vec!["id <- public.c.id"],
            "{dialect}"
        );
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) UPDATE c SET x = (SELECT c.id) FROM other",
                dialect,
                Some("public"),
            ),
            vec!["id <- public.c.id"],
            "{dialect}"
        );
    }
}

// A CTE that a nested query defines does not take a qualifier its FROM
// clause never reads: `c.id` names the enclosing `u AS c`.
#[test]
fn nested_cte_named_like_an_enclosing_alias_does_not_hide_it() {
    for sql in [
        "WITH c AS (SELECT a AS id FROM t) \
         SELECT (WITH c AS (SELECT q AS id FROM p) SELECT c.id FROM x) AS r FROM u AS c",
        "SELECT (WITH c AS (SELECT q AS id FROM p) SELECT c.id FROM x) AS r FROM u AS c",
    ] {
        for dialect in ["postgres", "snowflake"] {
            assert_eq!(
                edges_with_schema(sql, dialect, Some("public")),
                vec!["id <- public.u.id"],
                "{dialect}, default schema: {sql}"
            );
            assert_eq!(
                edges_with_schema(sql, dialect, None),
                vec!["id <- u.id"],
                "{dialect}, no default schema: {sql}"
            );
        }
    }
}

// A binding's table is fixed when its FROM item is visited: a CTE that a
// nested query defines later under the same name does not take it over.
// Without a default schema the real table `u` and the nested CTE `u` share
// the bare key `u`, so the first two queries still collide there; that needs
// CTEs keyed apart from relations, as in the second case of #5179.
#[test]
fn nested_cte_named_like_the_enclosing_target_does_not_take_it_over() {
    for dialect in ["postgres", "snowflake"] {
        for sql in [
            "WITH c AS (SELECT id FROM u) \
             SELECT (WITH u AS (SELECT b AS id FROM w) SELECT c.id) AS r FROM u AS c",
            "WITH c AS (SELECT id FROM t) \
             SELECT (WITH u AS (SELECT b AS id FROM w) SELECT c.id) AS r FROM u AS c",
        ] {
            assert_eq!(
                edges_with_schema(sql, dialect, Some("public")),
                vec!["id <- public.u.id"],
                "{dialect}: {sql}"
            );
        }
        let sql = "WITH c AS (SELECT id FROM t) \
                   SELECT (WITH s AS (SELECT b AS id FROM w) SELECT c.id) AS r FROM s.c";
        for schema in [Some("public"), None] {
            assert_eq!(
                edges_with_schema(sql, dialect, schema),
                vec!["id <- s.c.id"],
                "{dialect}, {schema:?}: {sql}"
            );
        }
    }
}

// Both direct and nested references through a PIVOT or UNPIVOT alias resolve
// to the wrapped table or derived table (aliased or unaliased).
#[test]
fn alias_of_a_pivot_is_the_wrapped_table_in_direct_and_nested_queries() {
    for sql in [
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r FROM raw.orders PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r FROM raw.orders UNPIVOT (v FOR category IN (a, b)) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r FROM raw.orders AS o PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT p.id \
         FROM (SELECT id, v FROM raw.orders) AS d PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r \
         FROM (SELECT id, v FROM raw.orders) AS d PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT p.id \
         FROM (SELECT id, v FROM raw.orders) PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r \
         FROM (SELECT id, v FROM raw.orders) PIVOT (SUM(v) FOR category IN ('x')) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT p.id \
         FROM (SELECT id, a, b FROM raw.orders) AS d UNPIVOT (v FOR category IN (a, b)) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r \
         FROM (SELECT id, a, b FROM raw.orders) AS d UNPIVOT (v FOR category IN (a, b)) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT p.id \
         FROM (SELECT id, a, b FROM raw.orders) UNPIVOT (v FOR category IN (a, b)) AS p",
        "WITH p AS (SELECT id FROM seed) \
         SELECT (SELECT p.id) AS r \
         FROM (SELECT id, a, b FROM raw.orders) UNPIVOT (v FOR category IN (a, b)) AS p",
    ] {
        for schema in [None, Some("public")] {
            assert_eq!(
                edges_with_schema(sql, "snowflake", schema),
                vec!["id <- raw.orders.id"],
                "{schema:?}: {sql}"
            );
        }
    }
}

// #1: Expr::Identifier must bypass frame.aliases so table_context (already
// resolved to public.c) is never rewritten to CTE c.
#[test]
fn unqualified_column_with_qualified_table_and_self_aliased_cte() {
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) \
                 SELECT id FROM public.c JOIN c AS c ON public.c.id = c.id",
                dialect,
                Some("public"),
            ),
            vec!["id <- public.c.id"],
            "{dialect}"
        );
    }
}

// #2: resolve_column_qualifier must not fall back to frame.aliases, which
// leaked preceding non-LATERAL siblings and hidden PIVOT aliases into derived
// tables.
#[test]
fn non_lateral_derived_table_does_not_see_sibling_or_hidden_pivot_alias() {
    for schema in [None, Some("public")] {
        let expected_o = if schema.is_some() {
            vec!["r <- public.o.id"]
        } else {
            vec!["r <- o.id"]
        };
        for dialect in ["postgres", "snowflake"] {
            assert_eq!(
                edges_with_schema(
                    "SELECT d.r FROM stage.orders AS o CROSS JOIN (SELECT o.id AS r) AS d",
                    dialect,
                    schema,
                ),
                expected_o,
                "{dialect}, {schema:?}"
            );
        }
        assert_eq!(
            edges_with_schema(
                "SELECT d.r FROM stage.orders AS o PIVOT (SUM(v) FOR category IN ('x')) AS p \
                 CROSS JOIN (SELECT o.id AS r) AS d",
                "snowflake",
                schema,
            ),
            expected_o,
            "hidden pivot alias, {schema:?}"
        );
    }
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "WITH c AS (SELECT a AS id FROM t) \
                 SELECT d.r FROM u AS c CROSS JOIN (SELECT c.id AS r FROM t AS u) AS d",
                dialect,
                Some("public"),
            ),
            vec!["r <- public.t.a"],
            "{dialect}"
        );
    }
}

// #6: PIVOT/UNPIVOT and Derived alias keys must not inherit default_schema, so
// they never collide with real tables of the same name in that schema.
#[test]
fn pivot_and_derived_alias_do_not_collide_with_default_schema_table() {
    assert_eq!(
        edges_with_schema(
            "SELECT p.id FROM (SELECT id, v FROM public.p) \
             PIVOT (SUM(v) FOR category IN ('x')) AS p",
            "snowflake",
            Some("public"),
        ),
        vec!["id <- public.p.id"]
    );
    assert_eq!(
        edges_with_schema(
            "SELECT p.id AS a, q.id AS b \
             FROM (SELECT x AS id, v FROM t) PIVOT (SUM(v) FOR category IN ('x')) AS p \
             JOIN public.p AS q ON p.id = q.id",
            "snowflake",
            Some("public"),
        ),
        vec!["a <- public.t.x", "b <- public.p.id"]
    );
    for dialect in ["postgres", "snowflake"] {
        assert_eq!(
            edges_with_schema(
                "SELECT d.id AS a, q.id AS b \
                 FROM (SELECT x AS id FROM t) AS d JOIN public.d AS q ON d.id = q.id",
                dialect,
                Some("public"),
            ),
            vec!["a <- public.t.x", "b <- public.d.id"],
            "{dialect}"
        );
    }
}

// #7: UNNEST can laterally reference preceding FROM items in its array expr.
#[test]
fn unnest_sees_preceding_from_item_in_subquery() {
    assert_eq!(
        edges(
            "SELECT (SELECT id FROM stage.orders, UNNEST(ARRAY(SELECT orders.id)) AS x) \
             FROM raw.orders",
            "bigquery",
        ),
        vec!["id <- stage.orders.id"]
    );
}

// #8: Aliased NestedJoin must not leak inner aliases into outer scope.
#[test]
fn aliased_nested_join_does_not_leak_inner_aliases_to_outer_scope() {
    assert_eq!(
        edges("SELECT t.id FROM (tbl AS t JOIN other) AS nj", "postgres"),
        vec!["id <- t.id"]
    );
}
