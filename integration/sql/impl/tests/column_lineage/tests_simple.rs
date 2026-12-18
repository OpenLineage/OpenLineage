// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql, test_sql_dialect};
use openlineage_sql::{ColumnLineage, ColumnMeta};

#[test]
fn test_simple_select() {
    let output = test_sql("SELECT a FROM t1").unwrap();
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
fn test_simple_renaming() {
    let output = test_sql("SELECT t1.a, b, c as x, d as y FROM table1 t1").unwrap();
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
                    origin: Some(table("table1")),
                    name: "b".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "x".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table1")),
                    name: "c".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "y".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table1")),
                    name: "d".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_compound_names() {
    let output = test_sql("SELECT db.t.x as x, y, t1.z as z FROM db.t as t1").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "x".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("db.t")),
                    name: "x".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "y".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("db.t")),
                    name: "y".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "z".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("db.t")),
                    name: "z".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_column_name_inference() {
    let output = test_sql("SELECT db.t.a, b, (a + b) FROM db.t").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "_0".to_string()
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("db.t")),
                        name: "a".to_string()
                    },
                    ColumnMeta {
                        origin: Some(table("db.t")),
                        name: "b".to_string()
                    },
                ]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "a".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("db.t")),
                    name: "a".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("db.t")),
                    name: "b".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_simple_join() {
    let output = test_sql(
        "SELECT t1.a as x, t2.b as y
         FROM table1 t1
         INNER JOIN table2 t2
         ON t1.a = t2.a",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "x".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table1")),
                    name: "a".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "y".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table2")),
                    name: "b".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_join_unqualified_column_has_no_default_table() {
    let output = test_sql(
        "SELECT t1.a AS x, b AS y
         FROM table1 t1
         INNER JOIN table2 t2
         ON t1.a = t2.a",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "x".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table1")),
                    name: "a".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "y".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: None,
                    name: "b".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_several_from_items_unqualified_column_has_no_default_table() {
    let output = test_sql("SELECT b AS y FROM table1, table2").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "y".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: None,
                name: "b".to_string()
            }]
        }]
    );
}

#[test]
fn test_join_in_derived_table_keeps_unqualified_ancestor() {
    let output = test_sql(
        "SELECT s.b
         FROM (SELECT b FROM table1 t1 JOIN table2 t2 ON t1.id = t2.id) s",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: None,
                name: "b".to_string()
            }]
        }]
    );
}

#[test]
fn test_unqualified_ancestor_does_not_resolve_through_sibling_derived_table() {
    let output = test_sql(
        "SELECT s.b
         FROM (SELECT b FROM table1 t1 JOIN table2 t2 ON t1.id = t2.id) s,
              (SELECT x AS b FROM table3) q",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: None,
                name: "b".to_string()
            }]
        }]
    );
}

#[test]
fn test_unqualified_ancestor_does_not_resolve_through_unused_cte() {
    let output = test_sql(
        "WITH q AS (SELECT x AS b FROM table3)
         SELECT s.b
         FROM (SELECT b FROM table1 t1 JOIN table2 t2 ON t1.id = t2.id) s",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: None,
                name: "b".to_string()
            }]
        }]
    );
}

#[test]
fn test_unqualified_column_resolves_through_single_aliased_derived_table() {
    let output = test_sql("SELECT b FROM (SELECT x AS b FROM table1) s").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("table1")),
                name: "x".to_string()
            }]
        }]
    );
}

#[test]
fn test_unqualified_column_resolves_through_wrapped_derived_table() {
    for wrapper in [
        "PIVOT(SUM(v) FOR k IN (1))",
        "UNPIVOT(val FOR col IN (k, v))",
    ] {
        let sql = format!("SELECT b FROM (SELECT x AS b, k, v FROM table1) s {wrapper}");
        let output = test_sql_dialect(&sql, "snowflake").unwrap();
        assert_eq!(
            output.column_lineage,
            vec![ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("table1")),
                    name: "x".to_string()
                }]
            }],
            "{sql}"
        );
    }
}

#[test]
fn test_join_in_subquery_does_not_inherit_outer_table() {
    let output = test_sql(
        "SELECT s.y
         FROM table1 t1
         JOIN (SELECT b AS y FROM table2 t2 JOIN table3 t3 ON t2.id = t3.id) s
         ON t1.id = s.y",
    )
    .unwrap();
    assert!(output.column_lineage.iter().all(|lineage| lineage
        .lineage
        .iter()
        .all(|ancestor| ancestor.name != "b" || ancestor.origin.is_none())));
}

#[test]
fn test_nested_select() {
    let output = test_sql(
        "SELECT t1.a
         FROM table1 t1
         WHERE b IN (SELECT b FROM table2)",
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
                origin: Some(table("table1")),
                name: "a".to_string()
            }]
        },]
    );
}

#[test]
fn test_simple_case() {
    let output = test_sql(
        "SELECT CASE WHEN a > b THEN c ELSE a END as d
         FROM table1",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "d".to_string()
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "a".to_string()
                },
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "b".to_string()
                },
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "c".to_string()
                },
            ]
        },]
    );
}

#[test]
fn test_simple_operators() {
    let output = test_sql(
        "SELECT t1.a + b as c
         FROM table1 t1",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "c".to_string()
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "a".to_string()
                },
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "b".to_string()
                },
            ]
        },]
    );
}

#[test]
fn test_simple_count() {
    let output = test_sql(
        "SELECT COUNT(t1.a) as b
         FROM table1 t1",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("table1")),
                name: "a".to_string()
            },]
        },]
    );
}

#[test]
fn test_aggregate_filter() {
    let output = test_sql(
        "SELECT COUNT(*) FILTER (WHERE status = 'paid') AS paid_orders
         FROM orders",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "paid_orders".to_string()
            },
            lineage: vec![ColumnMeta {
                origin: Some(table("orders")),
                name: "status".to_string()
            },]
        },]
    );
}

#[test]
fn test_simple_aggregate() {
    let output = test_sql(
        "SELECT RANK() OVER (PARTITION BY i.a ORDER BY i.b DESC) AS c
         FROM table1 i",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "c".to_string()
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "a".to_string()
                },
                ColumnMeta {
                    origin: Some(table("table1")),
                    name: "b".to_string()
                },
            ]
        },]
    );
}

#[test]
fn test_inline_aggregate_filter() {
    let output =
        test_sql("SELECT COUNT(* WHERE status = 'paid') AS paid_orders FROM orders").unwrap();
    assert!(output.errors.is_empty());
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta::new("paid_orders".to_string(), None),
            lineage: vec![ColumnMeta::new("status".to_string(), Some(table("orders")))],
        }],
    );
}

#[test]
fn test_inline_aggregate_filter_with_argument() {
    let output = test_sql("SELECT SUM(amount WHERE status = 'paid') AS total FROM orders").unwrap();
    assert!(output.errors.is_empty());
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta::new("total".to_string(), None),
            lineage: vec![
                ColumnMeta::new("amount".to_string(), Some(table("orders"))),
                ColumnMeta::new("status".to_string(), Some(table("orders"))),
            ],
        }],
    );
}

#[test]
fn test_is_json() {
    for predicate in ["IS JSON", "IS NOT JSON OBJECT WITH UNIQUE KEYS"] {
        let output = test_sql(&format!("SELECT payload {predicate} AS valid FROM docs")).unwrap();
        assert!(output.errors.is_empty());
        assert_eq!(
            output.column_lineage,
            vec![ColumnLineage {
                descendant: ColumnMeta::new("valid".to_string(), None),
                lineage: vec![ColumnMeta::new("payload".to_string(), Some(table("docs")))],
            }],
        );
    }
}

#[test]
fn test_like_escape_expression() {
    for operator in ["LIKE", "ILIKE", "SIMILAR TO"] {
        let output = test_sql(&format!(
            "SELECT text_col {operator} pattern_col ESCAPE (escape_col || '') AS matches FROM docs"
        ))
        .unwrap();
        assert!(output.errors.is_empty());
        assert_eq!(
            output.column_lineage,
            vec![ColumnLineage {
                descendant: ColumnMeta::new("matches".to_string(), None),
                lineage: vec![
                    ColumnMeta::new("escape_col".to_string(), Some(table("docs"))),
                    ColumnMeta::new("pattern_col".to_string(), Some(table("docs"))),
                    ColumnMeta::new("text_col".to_string(), Some(table("docs"))),
                ],
            }],
        );
    }
}

#[test]
fn test_insert_all_when_exists_subquery_projection_not_in_column_lineage() {
    // A WHEN predicate only gates the insert: the columns its subquery
    // projects are not inserted anywhere, so they must not appear in the
    // statement's column lineage (the predicate's table is still an input,
    // covered by the table-lineage tests).
    let output = test_sql_dialect(
        "INSERT ALL WHEN EXISTS (SELECT secret_col FROM ref) THEN INTO t1 VALUES (x) \
         SELECT x FROM s",
        "snowflake",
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
                origin: Some(table("s")),
                name: "x".to_string()
            }]
        }]
    );
}

#[test]
fn test_insert_first_when_scalar_subquery_projection_not_in_column_lineage() {
    // Same isolation for a scalar-subquery WHEN predicate: MAX(m) is
    // compared, never inserted.
    let output = test_sql_dialect(
        "INSERT FIRST WHEN x > (SELECT MAX(m) FROM limits) THEN INTO t1 VALUES (x) \
         ELSE INTO t2 VALUES (x) SELECT x FROM s",
        "snowflake",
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
                origin: Some(table("s")),
                name: "x".to_string()
            }]
        }]
    );
}

#[test]
fn test_insert_all_column_lineage() {
    // Note: per-target column attribution is not supported yet. With
    // several targets the descendants carry origin: None and nothing
    // ties x to t1 or y to t2; with a column list, as in
    // INTO t1 (c1) VALUES (x), the descendant would still be named x,
    // not c1. This test documents the current behavior, not the final
    // intended one.
    let output = test_sql_dialect(
        "INSERT ALL INTO t1 VALUES (x) INTO t2 VALUES (y) SELECT x, y FROM s",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "x".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("s")),
                    name: "x".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "y".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("s")),
                    name: "y".to_string()
                }]
            },
        ]
    );
}

#[test]
fn test_dml_predicate_subquery_projections_not_in_column_lineage() {
    for (sql, dialect) in [
        (
            "DELETE FROM tgt WHERE id IN (SELECT secret FROM ref)",
            "postgres",
        ),
        (
            "UPDATE tgt SET x = 1 WHERE id IN (SELECT secret FROM ref)",
            "postgres",
        ),
        (
            "MERGE INTO tgt USING src ON tgt.id = src.id AND EXISTS (SELECT secret FROM ref) \
             WHEN MATCHED THEN DELETE",
            "snowflake",
        ),
    ] {
        let output = test_sql_dialect(sql, dialect).unwrap();
        assert!(
            output.column_lineage.is_empty(),
            "expected empty column lineage for {sql}, got {:?}",
            output.column_lineage
        );
        assert!(
            output
                .table_lineage
                .in_tables
                .iter()
                .any(|t| t.name == "ref"),
            "expected ref in inputs for {sql}, got {:?}",
            output.table_lineage.in_tables
        );
    }
}
