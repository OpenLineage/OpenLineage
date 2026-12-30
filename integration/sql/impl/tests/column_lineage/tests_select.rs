// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql, test_sql_dialect};
use openlineage_sql::{ColumnLineage, ColumnMeta};

#[test]
fn test_multiple_derived_tables() {
    let output = test_sql(
        "SELECT t1.a, t2.b, t3.c FROM 
         (SELECT a, t.b FROM table1 t) t1,
         (SELECT t.b, t.c FROM table2 t) t2,
         (SELECT c, t.a FROM table3 t) t3",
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
                    origin: Some(table("table1")),
                    name: "a".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table2")),
                    name: "b".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "c".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table3")),
                    name: "c".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_deeply_nested_selects() {
    let output = test_sql(
        "SELECT a FROM (
            SELECT a FROM (
                SELECT a FROM (
                    SELECT a FROM t
                )
            )
         )",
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
                origin: Some(table("t")),
                name: "a".to_string()
            }]
        },]
    );
}

#[test]
fn test_parenthesized_union_arm_keeps_both_arms_column_lineage() {
    // A parenthesized set-operation arm merges like an unparenthesized
    // one: the output column descends from both arms' columns, not
    // just the parenthesized arm's.
    let output = test_sql("SELECT a FROM t1 UNION ALL (SELECT a FROM t2)").unwrap();
    assert_eq!(output.column_lineage.len(), 1);
    let mut ancestors: Vec<String> = output.column_lineage[0]
        .lineage
        .iter()
        .map(|anc| format!("{}@{}", anc.name, anc.origin.as_ref().unwrap().name))
        .collect();
    ancestors.sort();
    assert_eq!(ancestors, vec!["a@t1".to_string(), "a@t2".to_string()]);
}

/// The column lineage as sorted `descendant <- ancestor@table` lines.
fn lineage_lines(sql: &str) -> Vec<String> {
    lineage_lines_dialect(sql, "postgres")
}

fn lineage_lines_dialect(sql: &str, dialect: &str) -> Vec<String> {
    let output = test_sql_dialect(sql, dialect).unwrap();
    let mut lines: Vec<String> = output
        .column_lineage
        .iter()
        .map(|lineage| {
            let mut ancestors: Vec<String> = lineage
                .lineage
                .iter()
                .map(|anc| format!("{}@{}", anc.name, anc.origin.as_ref().unwrap().name))
                .collect();
            ancestors.sort();
            format!("{} <- {}", lineage.descendant.name, ancestors.join(", "))
        })
        .collect();
    lines.sort();
    lines
}

#[test]
fn test_union_output_columns_take_the_first_arm_names() {
    assert_eq!(
        lineage_lines(
            "CREATE TABLE t_out AS SELECT id AS x FROM a UNION ALL SELECT id AS y FROM b"
        ),
        vec!["x <- id@a, id@b"]
    );
    assert_eq!(
        lineage_lines("SELECT id AS x FROM a UNION SELECT id FROM b"),
        vec!["x <- id@a, id@b"]
    );
}

#[test]
fn test_union_output_columns_match_by_position() {
    assert_eq!(
        lineage_lines("SELECT p, q FROM a UNION ALL SELECT q, p FROM b"),
        vec!["p <- p@a, q@b", "q <- p@b, q@a"]
    );
}

#[test]
fn test_union_of_three_arms_with_a_parenthesized_arm() {
    assert_eq!(
        lineage_lines(
            "SELECT id AS x FROM a UNION ALL (SELECT id AS y FROM b) UNION ALL SELECT id AS z FROM c"
        ),
        vec!["x <- id@a, id@b, id@c"]
    );
}

#[test]
fn test_union_in_a_derived_table_selected_by_the_first_arm_names() {
    assert_eq!(
        lineage_lines("SELECT x FROM (SELECT id AS x FROM a UNION ALL SELECT id AS y FROM b) u"),
        vec!["x <- id@a, id@b"]
    );
}

#[test]
fn test_union_with_duplicate_output_names_is_merged_by_name() {
    // The two columns named `p` in the second arm share their lineage, so it
    // can't be split by position: the arms are merged by name, and `q` gets
    // no lineage of the second arm.
    assert_eq!(
        lineage_lines("SELECT p, q FROM a UNION ALL SELECT p, q AS p FROM b"),
        vec!["p <- p@a, p@b, q@b", "q <- q@a"]
    );
}

#[test]
fn test_union_by_name_matches_the_columns_by_name() {
    assert_eq!(
        lineage_lines_dialect(
            "SELECT p, q FROM a UNION ALL BY NAME SELECT q, p FROM b",
            "duckdb"
        ),
        vec!["p <- p@a, p@b", "q <- q@a, q@b"]
    );
}

#[test]
fn test_union_by_name_names_the_columns_of_both_arms() {
    // The inner `BY NAME` union has the columns `x` and `y`, which the outer
    // union matches by position with `p` and `q`.
    assert_eq!(
        lineage_lines_dialect(
            "SELECT p, q FROM a UNION ALL (SELECT x FROM b UNION ALL BY NAME SELECT y FROM c)",
            "duckdb"
        ),
        vec!["p <- p@a, x@b", "q <- q@a, y@c"]
    );
}

#[test]
fn test_union_by_name_matches_the_columns_as_the_dialect_compares_names() {
    // DuckDB compares identifiers without case, so `X` of the last arm is the
    // column `x` of the `BY NAME` union.
    assert_eq!(
        lineage_lines_dialect(
            "SELECT p, q FROM a UNION ALL (SELECT x, y FROM b UNION ALL BY NAME SELECT X, y FROM c)",
            "duckdb"
        ),
        vec!["p <- X@c, p@a, x@b", "q <- q@a, y@b, y@c"]
    );
}

#[test]
fn test_union_by_name_keeps_quoted_names_that_differ_in_case_apart() {
    // Snowflake keeps the case of a quoted identifier, so `"x"` and `"X"` are
    // two columns of the `BY NAME` union.
    assert_eq!(
        lineage_lines_dialect(
            r#"SELECT "x", y FROM b UNION ALL BY NAME SELECT "X", y FROM c"#,
            "snowflake"
        ),
        vec!["X <- X@c", "x <- x@b", "y <- y@b, y@c"]
    );
}

#[test]
fn test_recursive_cte_columns_that_feed_each_other_give_a_stable_lineage() {
    // `a` and `b` of the recursive arm read each other, so their ancestry
    // is a cycle. Both columns end up with both sources on every run.
    let sql = "WITH RECURSIVE r AS (\
                 SELECT x AS a, y AS b FROM s \
                 UNION ALL \
                 SELECT r.b, r.a + r.b FROM r\
               ) SELECT r.a, r.b FROM r";
    for _ in 0..20 {
        assert_eq!(lineage_lines(sql), vec!["a <- x@s, y@s", "b <- x@s, y@s"]);
    }
}

#[test]
fn test_union_by_name_with_a_repeated_output_name_merges_by_name() {
    // The `BY NAME` union has two columns named `x` on Snowflake once the
    // unquoted `x` is folded, so they cannot be matched by position.
    assert_eq!(
        lineage_lines_dialect(
            r#"SELECT p, q FROM a UNION ALL (SELECT "x" FROM b UNION ALL BY NAME SELECT x FROM c)"#,
            "snowflake"
        ),
        vec!["p <- p@a", "q <- q@a", "x <- x@b, x@c"]
    );
}
