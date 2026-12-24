// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql};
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

#[test]
fn test_scalar_subquery_keeps_alias() {
    // Regression for #5240: a scalar subquery in the select list must report its
    // single output column under the alias the statement gives it, not under a
    // positional "_N" placeholder.
    let output = test_sql(
        "INSERT INTO t_out \
         SELECT a.id, (SELECT max(b.v) FROM b WHERE b.id = a.id) AS max_v FROM a",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "id".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "id".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "max_v".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("b")),
                    name: "v".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_scalar_subquery_with_derived_table_keeps_alias() {
    // Regression for #5240: inheriting the scalar-subquery alias must not leak
    // into a derived table nested inside that subquery's FROM clause. The
    // derived table `sub` defines its own column `v`; only the scalar
    // subquery's single output belongs to `max_v`, which traces back to b.v.
    let output = test_sql(
        "INSERT INTO t_out \
         SELECT a.id, (SELECT max(sub.v) FROM (SELECT v FROM b) sub) AS max_v FROM a",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "id".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "id".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "max_v".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("b")),
                    name: "v".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_exists_subquery_is_not_attributed_to_output_column() {
    // Regression for #5240 review: EXISTS returns a boolean about row
    // existence, so an aliased EXISTS projection must not report its output
    // column as descending from the subquery's inner column. The subquery's
    // table is still recorded as an input.
    let output = test_sql(
        "INSERT INTO t_out \
         SELECT a.id, EXISTS(SELECT b.v FROM b WHERE b.id = a.id) AS has_b FROM a",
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
                origin: Some(table("a")),
                name: "id".to_string()
            }]
        }]
    );
    let inputs: Vec<String> = output
        .table_lineage
        .in_tables
        .iter()
        .map(|t| t.name.clone())
        .collect();
    assert!(inputs.contains(&"a".to_string()) && inputs.contains(&"b".to_string()));
}
