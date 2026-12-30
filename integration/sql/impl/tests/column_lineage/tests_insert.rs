// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql};
use openlineage_sql::{ColumnLineage, ColumnMeta};

// `INSERT INTO t (a, b) SELECT ...` writes the source expressions into the
// named target columns, so the output column lineage must be keyed by the
// target column names, not by the source expression names.
#[test]
fn test_insert_uses_target_column_names() {
    let output = test_sql("INSERT INTO dst (p, q) SELECT a.m, a.n FROM a").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "p".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "m".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "q".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "n".to_string()
                }]
            },
        ]
    );
}

// The target column list is positional: a list given in a different order
// than the source projections must map by position, not by name.
#[test]
fn test_insert_target_column_list_is_positional() {
    let output = test_sql("INSERT INTO dst (q, p) SELECT a.m, a.n FROM a").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            // target column `p` is the second one, fed by the second projection a.n
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "p".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "n".to_string()
                }]
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "q".to_string()
                },
                lineage: vec![ColumnMeta {
                    origin: Some(table("a")),
                    name: "m".to_string()
                }]
            },
        ]
    );
}
