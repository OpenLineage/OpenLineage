// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::test_utils::{table, test_sql, test_sql_dialect};
use openlineage_sql::{ColumnLineage, ColumnMeta};

fn lineage(descendant: &str, origin_table: &str, origin_column: &str) -> ColumnLineage {
    ColumnLineage {
        descendant: ColumnMeta {
            origin: None,
            name: descendant.to_string(),
        },
        lineage: vec![ColumnMeta {
            origin: Some(table(origin_table)),
            name: origin_column.to_string(),
        }],
    }
}

#[test]
fn test_star_over_derived_table() {
    let output = test_sql("SELECT * FROM (SELECT a, b, c FROM table1)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("a", "table1", "a"),
            lineage("b", "table1", "b"),
            lineage("c", "table1", "c"),
        ]
    );
}

#[test]
fn test_star_over_aliased_derived_table() {
    let output = test_sql("SELECT * FROM (SELECT a, b, c FROM table1) AS t").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("a", "table1", "a"),
            lineage("b", "table1", "b"),
            lineage("c", "table1", "c"),
        ]
    );
}

#[test]
fn test_qualified_star_over_aliased_derived_table() {
    let output = test_sql("SELECT t.* FROM (SELECT a, b FROM table1) t").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b"),]
    );
}

#[test]
fn test_star_uses_derived_table_output_names() {
    // The descendant is the subquery's output name, not the source column.
    let output = test_sql("SELECT * FROM (SELECT a AS x, b FROM table1)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("b", "table1", "b"), lineage("x", "table1", "a"),]
    );
}

#[test]
fn test_star_alongside_explicit_columns() {
    let output = test_sql("SELECT a, * FROM (SELECT a, b FROM table1)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b"),]
    );
}

#[test]
fn test_star_over_joined_derived_tables() {
    let output =
        test_sql("SELECT * FROM (SELECT a, b FROM table1) JOIN (SELECT c FROM table2) ON true")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("a", "table1", "a"),
            lineage("b", "table1", "b"),
            lineage("c", "table2", "c"),
        ]
    );
}

#[test]
fn test_star_over_nested_derived_tables() {
    let output = test_sql("SELECT * FROM (SELECT * FROM (SELECT a, b FROM table1))").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b"),]
    );
}

#[test]
fn test_star_over_plain_table_stays_empty() {
    // A plain table's columns are not known to the parser, so the wildcard
    // cannot be expanded.
    let output = test_sql("SELECT * FROM table1").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_unresolvable_star_stays_empty() {
    // The inner wildcard cannot be expanded either, so there are no known
    // output columns to uplift.
    let output = test_sql("SELECT * FROM (SELECT * FROM table1)").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_except() {
    let output = test_sql_dialect(
        "SELECT * EXCEPT (b) FROM (SELECT a, b, c FROM table1)",
        "bigquery",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("c", "table1", "c"),]
    );
}

#[test]
fn test_star_exclude() {
    let output = test_sql_dialect(
        "SELECT * EXCLUDE (b) FROM (SELECT a, b, c FROM table1)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("c", "table1", "c"),]
    );
}

#[test]
fn test_star_rename() {
    let output = test_sql_dialect(
        "SELECT * RENAME (b AS beta) FROM (SELECT a, b FROM table1)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("beta", "table1", "b"),]
    );
}

#[test]
fn test_star_replace() {
    // The replaced column's lineage comes from the replacement expression,
    // not from the wildcard expansion.
    let output = test_sql_dialect(
        "SELECT * REPLACE (upper(a) AS a) FROM (SELECT a, b FROM table1)",
        "bigquery",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b"),]
    );
}

#[test]
fn test_replace_and_rename_compose() {
    // The renamed output carries the replacement expression's lineage.
    let output = test_sql_dialect(
        "SELECT * REPLACE (a + 1 AS a) RENAME (a AS b) FROM (SELECT a FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("b", "t", "a")]);
}

#[test]
fn test_rename_before_replace_is_rejected_by_the_parser() {
    // sqlparser parses wildcard options in a single fixed-order pass
    // (REPLACE before RENAME), so with RENAME first the trailing REPLACE
    // is never consumed as a wildcard option and the statement fails to
    // parse: no lineage is extracted, and the failure is recorded in
    // `errors`. The modifier composition in the visitor is itself
    // order-independent; this pins the upstream limitation so that a
    // future sqlparser fix shows up here.
    let output = test_sql_dialect(
        "SELECT * RENAME (a AS b) REPLACE (a + 1 AS a) FROM (SELECT a FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
    assert_eq!(output.errors.len(), 1);
}

fn edge(descendant: &str, origin: &str, source: &str) -> ColumnLineage {
    ColumnLineage {
        descendant: ColumnMeta {
            origin: None,
            name: descendant.to_string(),
        },
        lineage: vec![ColumnMeta {
            origin: Some(table(origin)),
            name: source.to_string(),
        }],
    }
}

#[test]
fn test_derived_column_alias_list_renames_the_output() {
    let output = test_sql("SELECT * FROM (SELECT a, b FROM t) AS d(x, y)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("x", "t", "a"), edge("y", "t", "b")]
    );
}

#[test]
fn test_alias_list_binds_by_position_past_a_constant() {
    let output = test_sql("SELECT * FROM (SELECT 1 AS k, a FROM t) AS d(x, y)").unwrap();
    assert_eq!(output.column_lineage, vec![edge("y", "t", "a")]);
}

#[test]
fn test_exclude_unquoted_is_case_insensitive_in_snowflake() {
    let output = test_sql_dialect(
        "SELECT * EXCLUDE (SECRET) FROM (SELECT id, secret FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![edge("id", "t", "id")]);
}

#[test]
fn test_rename_unquoted_is_case_insensitive_in_snowflake() {
    let output = test_sql_dialect(
        "SELECT * RENAME (X AS y) FROM (SELECT id, x FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("id", "t", "id"), edge("y", "t", "x")]
    );
}

#[test]
fn test_ilike_reports_no_column_outside_the_output() {
    let output = test_sql_dialect(
        "SELECT * ILIKE '%id%' FROM (SELECT id, secret FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![edge("id", "t", "id")]);
}

#[test]
fn test_qualified_star_unquoted_qualifier_is_case_insensitive_in_snowflake() {
    // An unquoted qualifier folds, so T.* names the table aliased t.
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a, b FROM table1) AS t",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("a", "table1", "a"), edge("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_quoted_qualifier_matches_exactly_in_snowflake() {
    let output = test_sql_dialect(
        "SELECT \"T\".* FROM (SELECT a, b FROM table1) AS \"T\"",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("a", "table1", "a"), edge("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_quoted_qualifier_does_not_fold_in_snowflake() {
    // A quoted qualifier must match exactly: "t" does not name the table
    // aliased "T".
    let output = test_sql_dialect(
        "SELECT \"t\".* FROM (SELECT a, b FROM table1) AS \"T\"",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_alias_list_rename_collision_merges_ancestry() {
    // Renaming a to b collides with the existing output column b: the
    // renamed column's lineage is the union of both ancestry sets, not
    // whichever set a map collect happened to keep.
    let output = test_sql("SELECT * FROM (SELECT a, b FROM t) AS d(b)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "b".to_string(),
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("t")),
                    name: "a".to_string(),
                },
                ColumnMeta {
                    origin: Some(table("t")),
                    name: "b".to_string(),
                },
            ],
        }]
    );
}

#[test]
fn test_qualified_star_unquoted_qualifier_folds_down_to_quoted_alias_in_postgres() {
    // Postgres folds unquoted identifiers to lower case, so the unquoted
    // qualifier T names the identifier t - including the quoted alias
    // "t", whose stored form is exactly t.
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a, b FROM table1) AS \"t\"",
        "postgres",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("a", "table1", "a"), edge("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_unquoted_qualifier_skips_quoted_alias_in_postgres() {
    // The quoted alias "T" is the exact identifier T; the unquoted
    // qualifier T folds to t in Postgres and cannot claim it.
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a, b FROM table1) AS \"T\"",
        "postgres",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_qualified_star_unquoted_qualifier_is_case_insensitive_in_postgres() {
    // Control: two unquoted identifiers fold to the same lower-case form.
    let output =
        test_sql_dialect("SELECT T.* FROM (SELECT a, b FROM table1) AS t", "postgres").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("a", "table1", "a"), edge("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_quoted_qualifier_skips_unquoted_alias_in_snowflake() {
    // Snowflake folds the unquoted alias t to T, so the exact quoted
    // qualifier "t" does not name it.
    let output = test_sql_dialect(
        "SELECT \"t\".* FROM (SELECT a, b FROM table1) AS t",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_qualified_star_unquoted_qualifier_folds_up_to_quoted_alias_in_snowflake() {
    // Snowflake folds unquoted identifiers to upper case, so the
    // unquoted qualifier t names the identifier T - the quoted alias
    // "T", whose stored form is exactly T.
    let output = test_sql_dialect(
        "SELECT t.* FROM (SELECT a, b FROM table1) AS \"T\"",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![edge("a", "table1", "a"), edge("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_unquoted_qualifier_skips_lowercase_quoted_alias_in_snowflake() {
    // Control: the unquoted qualifier T folds to T in Snowflake and
    // cannot claim the quoted alias "t", whose stored form is t.
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a, b FROM table1) AS \"t\"",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_qualified_star_unquoted_qualifier_skips_quoted_alias_of_other_case() {
    // Both derived tables carry quoted aliases, "t" and "T". The unquoted
    // qualifier T resolves to the exact identifier T under Snowflake rules,
    // so it must not also claim the columns of "t" through case folding.
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a FROM table1) AS \"t\" JOIN (SELECT b FROM table2) AS \"T\" ON true",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![edge("b", "table2", "b")]);
}

#[test]
fn test_qualified_star_backtick_qualifier_matches_alias_in_bigquery() {
    // GoogleSQL treats aliases within a query as case-insensitive,
    // quoted or not, so the backtick-quoted qualifier `d` names the
    // unquoted alias d even though the standard folding would store
    // that alias as D.
    let output = test_sql_dialect("SELECT `d`.* FROM (SELECT a FROM t) AS d", "bigquery").unwrap();
    assert_eq!(output.column_lineage, vec![edge("a", "t", "a")]);
}

#[test]
fn test_qualified_star_unquoted_qualifier_matches_backtick_alias_in_bigquery() {
    // The mirror case: the backtick-quoted alias `d` is still the
    // alias d, so the unquoted qualifier D names it in BigQuery.
    let output = test_sql_dialect("SELECT D.* FROM (SELECT a FROM t) AS `d`", "bigquery").unwrap();
    assert_eq!(output.column_lineage, vec![edge("a", "t", "a")]);
}

#[test]
fn test_qualified_star_unquoted_pair_is_case_insensitive_in_bigquery() {
    // Control: two unquoted identifiers already agree after folding.
    let output = test_sql_dialect("SELECT D.* FROM (SELECT a FROM t) AS d", "bigquery").unwrap();
    assert_eq!(output.column_lineage, vec![edge("a", "t", "a")]);
}

#[test]
fn test_qualified_star_quoted_qualifier_folds_to_unquoted_alias_in_redshift() {
    // Redshift folds even delimited identifiers to lower case by
    // default (enable_case_sensitive_identifier off), so the quoted
    // qualifier "D" names the unquoted alias D, whose stored form is
    // d. With that session setting on, Redshift would keep "D" exact
    // and this match would not happen; the parser is not given the
    // setting, so the default is what is modeled here.
    let output =
        test_sql_dialect("SELECT \"D\".* FROM (SELECT a FROM t) AS D", "redshift").unwrap();
    assert_eq!(output.column_lineage, vec![edge("a", "t", "a")]);
}

#[test]
fn test_qualified_star_quoted_qualifier_skips_unquoted_alias_in_postgres() {
    // Control: Postgres quoted identifiers are case-sensitive, so the
    // exact qualifier "D" does not name the unquoted alias D, whose
    // stored form is d.
    let output =
        test_sql_dialect("SELECT \"D\".* FROM (SELECT a FROM t) AS D", "postgres").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

// Wildcards over CTEs. A CTE named in FROM offers its output columns to the
// wildcard the same way a derived table does, so the cases below mirror the
// derived-table ones above. CTEs are looked up by the dialect's identifier
// folding, so a qualified reference such as `other.d` stays a physical table.

#[test]
fn test_star_over_cte() {
    let output = test_sql("WITH d AS (SELECT a, b FROM table1) SELECT * FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_over_cte() {
    let output = test_sql("WITH d AS (SELECT a, b FROM table1) SELECT d.* FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_over_aliased_cte() {
    let output = test_sql("WITH d AS (SELECT a, b FROM table1) SELECT x.* FROM d AS x").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_star_over_chained_ctes() {
    let output = test_sql(
        "WITH first AS (SELECT a, b FROM table1), second AS (SELECT * FROM first) \
         SELECT * FROM second",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_star_over_joined_ctes() {
    let output = test_sql(
        "WITH d1 AS (SELECT a FROM table1), d2 AS (SELECT b FROM table2) \
         SELECT * FROM d1 JOIN d2 ON d1.a = d2.b",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table2", "b")]
    );
}

#[test]
fn test_qualified_star_picks_one_of_two_ctes() {
    let output = test_sql(
        "WITH d1 AS (SELECT a FROM table1), d2 AS (SELECT b FROM table2) \
         SELECT d2.* FROM d1 JOIN d2 ON d1.a = d2.b",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("b", "table2", "b")]);
}

#[test]
fn test_star_and_explicit_column_over_cte() {
    let output = test_sql("WITH d AS (SELECT a, b FROM table1) SELECT *, a AS a2 FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("a", "table1", "a"),
            lineage("a2", "table1", "a"),
            lineage("b", "table1", "b"),
        ]
    );
}

#[test]
fn test_cte_column_list_renames_by_position() {
    let output = test_sql("WITH d(x, y) AS (SELECT a, b FROM table1) SELECT * FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("x", "table1", "a"), lineage("y", "table1", "b")]
    );
}

#[test]
fn test_cte_column_list_names_resolve_explicitly() {
    // The renamed columns are the CTE's columns for explicit references too.
    let output = test_sql("WITH d(x, y) AS (SELECT a, b FROM table1) SELECT y FROM d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("y", "table1", "b")]);
}

#[test]
fn test_cte_column_list_counts_a_constant_position() {
    let output = test_sql("WITH d(k, x) AS (SELECT 1, a FROM table1) SELECT * FROM d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("x", "table1", "a")]);
}

#[test]
fn test_star_exclude_over_cte_snowflake() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT id, secret FROM table1) SELECT * EXCLUDE (SECRET) FROM d",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "table1", "id")]);
}

#[test]
fn test_star_rename_over_cte_snowflake() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT a, b FROM table1) SELECT * RENAME (a AS z) FROM d",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("b", "table1", "b"), lineage("z", "table1", "a")]
    );
}

#[test]
fn test_star_replace_over_cte_bigquery() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT a, b, c FROM table1) SELECT * REPLACE (c AS b) FROM d",
        "bigquery",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("a", "table1", "a"),
            lineage("b", "table1", "c"),
            lineage("c", "table1", "c"),
        ]
    );
}

#[test]
fn test_star_ilike_over_cte_snowflake() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT id, secret FROM table1) SELECT * ILIKE '%id%' FROM d",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "table1", "id")]);
}

#[test]
fn test_star_over_qualified_name_is_not_the_cte() {
    // `other.d` names a physical table even though a CTE `d` is in scope,
    // so the wildcard has no columns to expand.
    let output = test_sql("WITH d AS (SELECT a FROM table1) SELECT * FROM other.d").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_cte_of_star_over_physical_table() {
    // The CTE's own `*` is over a physical table, whose columns are not
    // known at this layer, so neither wildcard has anything to expand.
    let output = test_sql("WITH d AS (SELECT * FROM table1) SELECT * FROM d").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_cte_does_not_reach_across_union() {
    // The CTE's columns belong to the FROM clause that names it: the other
    // side of the UNION reads a physical table and contributes nothing.
    let output =
        test_sql("WITH d AS (SELECT a FROM table1) SELECT * FROM d UNION ALL SELECT * FROM table2")
            .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "table1", "a")]);
}

#[test]
fn test_star_over_recursive_cte() {
    let output = test_sql_dialect(
        "WITH RECURSIVE r AS (SELECT id FROM src UNION ALL SELECT id FROM r) SELECT * FROM r",
        "postgres",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "src", "id")]);
}

#[test]
fn test_star_over_cte_keeps_table_lineage() {
    let output = test_sql("WITH d AS (SELECT a FROM table1) SELECT * FROM d").unwrap();
    assert_eq!(output.table_lineage.in_tables, vec![table("table1")]);
}

#[test]
fn test_star_over_parenthesised_join_of_ctes() {
    let output = test_sql(
        "WITH d1 AS (SELECT a FROM table1), d2 AS (SELECT b FROM table2) \
         SELECT * FROM (d1 JOIN d2 ON d1.a = d2.b)",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table2", "b")]
    );
}

#[test]
fn test_update_from_cte_reports_no_cte_columns() {
    // A CTE's columns are offered only to a SELECT's FROM clause, where a
    // wildcard consumes them; an UPDATE ... FROM must not report them as
    // lineage of their own.
    let output = test_sql_dialect(
        "WITH d AS (SELECT a FROM table1) UPDATE table2 SET b = d.a FROM d WHERE table2.id = d.a",
        "postgres",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_column_list_at_cte_reference_renames_by_position() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT a, b FROM table1) SELECT * FROM d AS x(p, q)",
        "postgres",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "table1", "a"), lineage("q", "table1", "b")]
    );
}

#[test]
fn test_short_column_list_at_cte_reference_keeps_the_rest() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT a, b FROM table1) SELECT * FROM d AS x(p)",
        "postgres",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("b", "table1", "b"), lineage("p", "table1", "a")]
    );
}

#[test]
fn test_column_list_at_reference_over_cte_column_list() {
    let output = test_sql_dialect(
        "WITH d(x, y) AS (SELECT a, b FROM table1) SELECT * FROM d AS z(p, q)",
        "postgres",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "table1", "a"), lineage("q", "table1", "b")]
    );
}

#[test]
fn test_column_list_at_reference_with_unknown_order_offers_nothing() {
    // The CTE projects `*`, so which column a position names is not known
    // here; reporting the old names would name columns the query does not
    // output, so the wildcard expands nothing.
    let output = test_sql_dialect(
        "WITH d AS (SELECT * FROM (SELECT a, b FROM table1) s) SELECT * FROM d AS x(p, q)",
        "postgres",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_column_list_at_cte_reference_names_resolve_explicitly() {
    let output = test_sql_dialect(
        "WITH d AS (SELECT a, b FROM table1) SELECT p FROM d AS x(p, q)",
        "postgres",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("p", "table1", "a")]);
}

#[test]
fn test_qualified_star_over_one_side_of_cte_self_join() {
    let output = test_sql(
        "WITH d AS (SELECT a, b FROM table1) SELECT x.* FROM d AS x JOIN d AS y ON x.a = y.a",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_cte_column_list_with_unknown_order_offers_nothing() {
    // The CTE's body projects `*`, so its column list cannot be applied by
    // position; the wildcard expands nothing rather than old names.
    let output =
        test_sql("WITH d(x, y) AS (SELECT * FROM (SELECT a, b FROM table1) s) SELECT * FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_cte_with_union_body_merges_branch_columns() {
    // A set operation's output columns are named by its left branch; the
    // right branch's columns fold onto those names by position, they are
    // not extra output columns of their own.
    let output =
        test_sql("WITH d AS (SELECT a FROM t1 UNION ALL SELECT b FROM t2) SELECT * FROM d")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "a".to_string(),
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("t1")),
                    name: "a".to_string(),
                },
                ColumnMeta {
                    origin: Some(table("t2")),
                    name: "b".to_string(),
                },
            ],
        }]
    );
}

#[test]
fn test_star_over_derived_table_with_union_body_merges_branch_columns() {
    let output = test_sql("SELECT * FROM (SELECT a FROM t1 UNION ALL SELECT b FROM t2)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "a".to_string(),
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("t1")),
                    name: "a".to_string(),
                },
                ColumnMeta {
                    origin: Some(table("t2")),
                    name: "b".to_string(),
                },
            ],
        }]
    );
}

#[test]
fn test_star_ignores_subquery_in_join_condition() {
    // The subquery in the ON condition is not a FROM item: its output
    // columns are not columns of the query, so the wildcard must not
    // expand them.
    let output =
        test_sql("SELECT * FROM (SELECT a FROM t) d JOIN u ON d.a IN (SELECT id FROM s)").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t", "a")]);
}

#[test]
fn test_star_ignores_subquery_in_unnest_argument() {
    let output = test_sql_dialect(
        "SELECT * FROM UNNEST(ARRAY(SELECT id FROM src)) AS n",
        "bigquery",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_derived_column_list_with_unknown_positions_offers_nothing() {
    // The inner query projects `*`, so the positions the column list
    // binds to cannot be known; the wildcard expands nothing rather than
    // reporting the inner names the query does not output.
    let output =
        test_sql("SELECT * FROM (SELECT * FROM (SELECT a, b FROM t) s) AS d(x, y)").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_qualified_star_matches_backtick_alias_in_databricks() {
    // Databricks quoted identifiers are case-insensitive, so the
    // qualifier `t` names the alias stamped from the unquoted name T.
    let output =
        test_sql_dialect("SELECT t.* FROM (SELECT a FROM x) AS `t`", "databricks").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "x", "a")]);
}

#[test]
fn test_star_exclude_quoted_matches_unquoted_column_in_snowflake() {
    // The frame canonicalizes the unquoted column id to ID, and the
    // quoted modifier "ID" names that stored form.
    let output = test_sql_dialect(
        "SELECT * EXCLUDE (\"ID\") FROM (SELECT id, x FROM t)",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![edge("x", "t", "x")]);
}

#[test]
fn test_star_over_quoted_cte_reference() {
    // The CTE is keyed by its name as written, without delimiters, so a
    // quoted reference finds it the way an unquoted one does.
    let output = test_sql("WITH \"d\" AS (SELECT a FROM t) SELECT * FROM \"d\"").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t", "a")]);
    assert_eq!(output.table_lineage.in_tables, vec![table("t")]);
}

// --- Self-review round: positional binding edge cases ---

#[test]
fn test_star_over_set_operation_cte_with_permuted_branch_names() {
    // A column name that changes position between branches cannot be
    // folded positionally in the pooled frame, so nothing is offered
    // rather than one position's ancestors pooled under another's name.
    let output =
        test_sql("WITH d AS (SELECT a, b FROM t1 UNION ALL SELECT b, a FROM t2) SELECT * FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_set_operation_derived_with_permuted_branch_names() {
    let output =
        test_sql("SELECT * FROM (SELECT a, b FROM t1 UNION ALL SELECT b, a FROM t2) AS d").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_set_operation_cte_with_mismatched_branch_arity() {
    // A branch with more positions than the left branch has outputs the
    // fold cannot attribute, so nothing is offered - in particular no
    // phantom column for the extra position.
    let output =
        test_sql("WITH d AS (SELECT a FROM t1 UNION ALL SELECT b, c FROM t2) SELECT * FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_set_operation_cte_with_positionally_consistent_branch_rename() {
    // Names that stay at their position across branches still fold: the
    // right branch's c is the left branch's b output.
    let output =
        test_sql("WITH d AS (SELECT a, b FROM t1 UNION ALL SELECT a, c FROM t2) SELECT * FROM d")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "a".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "a".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "a".to_string(),
                    },
                ],
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "b".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "c".to_string(),
                    },
                ],
            },
        ]
    );
}

#[test]
fn test_recursive_cte_definition_column_list_does_not_leak_self_reference() {
    // The definition list renames the body's output column, and the
    // recursive self-reference is recorded under the body's name; the
    // recorded column must resolve through the rename, not report the
    // CTE itself as an ancestor.
    let output = test_sql(
        "WITH RECURSIVE r(x) AS (SELECT id FROM src UNION ALL SELECT id FROM r) SELECT * FROM r",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("x", "src", "id")]);
    assert_eq!(output.table_lineage.in_tables, vec![table("src")]);
}

#[test]
fn test_derived_table_column_list_binds_expression_position() {
    // The first output is an unaliased expression, registered under a
    // generated name; the column list still binds it by position.
    let output = test_sql("SELECT * FROM (SELECT a + 1, b FROM t) AS d(p, q)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t", "a"), lineage("q", "t", "b")]
    );
    assert_eq!(output.table_lineage.in_tables, vec![table("t")]);
}

#[test]
fn test_cte_definition_column_list_binds_expression_position() {
    let output = test_sql("WITH d(p, q) AS (SELECT a + 1, b FROM t) SELECT * FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t", "a"), lineage("q", "t", "b")]
    );
    assert_eq!(output.table_lineage.in_tables, vec![table("t")]);
}

#[test]
fn test_cte_reference_column_list_binds_expression_position() {
    let output = test_sql("WITH d AS (SELECT a + 1, b FROM t) SELECT * FROM d AS x(p, q)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t", "a"), lineage("q", "t", "b")]
    );
    assert_eq!(output.table_lineage.in_tables, vec![table("t")]);
}

#[test]
fn test_star_except_case_differing_quoted_name_in_databricks() {
    // A quoted qualifier matches case-insensitively in Databricks, and a
    // quoted modifier name does too: `SECRET` names the column secret.
    let output = test_sql_dialect(
        "SELECT * EXCEPT (`SECRET`) FROM (SELECT id, secret FROM t)",
        "databricks",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "t", "id")]);
}

#[test]
fn test_star_replace_case_differing_quoted_target_in_databricks() {
    let output = test_sql_dialect(
        "SELECT * REPLACE (b AS `A`) FROM (SELECT a, b FROM t)",
        "databricks",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("A", "t", "b"), lineage("b", "t", "b")]
    );
}

#[test]
fn test_derived_table_column_list_with_duplicate_output_names() {
    // Both outputs carry the name a and are registered as one entry, so
    // the list cannot split them by position; nothing is offered rather
    // than both ancestors landing on the first alias alone.
    let output =
        test_sql("SELECT * FROM (SELECT t1.a, t2.a FROM t1 JOIN t2 ON true) AS d(x, y)").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_cte_definition_column_list_with_duplicate_output_names() {
    let output =
        test_sql("WITH d(x, y) AS (SELECT t1.a, t2.a FROM t1 JOIN t2 ON true) SELECT * FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

// --- Self-review round 2 ---

#[test]
fn test_derived_table_column_list_with_generated_name_collision() {
    // A real output column named _0 pools into one frame entry with an
    // unaliased expression's generated _0, so the positions cannot be
    // told apart; nothing is offered rather than the pooled ancestors
    // landing on the first alias and the second position vanishing.
    let output = test_sql("SELECT * FROM (SELECT a AS _0, b + 1 FROM t) AS d(p, q)").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_cte_definition_column_list_with_generated_name_collision() {
    let output =
        test_sql("WITH d(p, q) AS (SELECT a AS _0, b + 1 FROM t) SELECT * FROM d").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_cte_reference_column_list_with_generated_name_collision() {
    let output =
        test_sql("WITH d AS (SELECT a AS _0, b + 1 FROM t) SELECT * FROM d AS x(p, q)").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_generated_pattern_column_name_without_expression_still_binds() {
    // With no unnamed position in the body, a column named _5 is an
    // ordinary name and the list binds it like any other.
    let output = test_sql("SELECT * FROM (SELECT a AS _5, b FROM t) AS d(p, q)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t", "a"), lineage("q", "t", "b")]
    );
}

#[test]
fn test_star_over_parenthesized_set_operation_branches() {
    // Parenthesized branches are collected into the pooled frame one
    // after another; their ancestor sets for the same column union
    // rather than the later branch replacing the earlier one's.
    let output =
        test_sql("SELECT * FROM ((SELECT a FROM t1) UNION ALL (SELECT a FROM t2)) AS d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "a".to_string(),
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("t1")),
                    name: "a".to_string(),
                },
                ColumnMeta {
                    origin: Some(table("t2")),
                    name: "a".to_string(),
                },
            ],
        }]
    );
}

#[test]
fn test_star_over_cte_with_parenthesized_set_operation_branches() {
    let output =
        test_sql("WITH d AS ((SELECT a FROM t1) UNION ALL (SELECT a FROM t2)) SELECT * FROM d")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![ColumnLineage {
            descendant: ColumnMeta {
                origin: None,
                name: "a".to_string(),
            },
            lineage: vec![
                ColumnMeta {
                    origin: Some(table("t1")),
                    name: "a".to_string(),
                },
                ColumnMeta {
                    origin: Some(table("t2")),
                    name: "a".to_string(),
                },
            ],
        }]
    );
}

#[test]
fn test_cte_reference_column_list_with_duplicate_output_names() {
    // The recorded columns are keyed by name, so two outputs named a
    // are one pooled entry the reference list cannot split either.
    let output = test_sql(
        "WITH d AS (SELECT t1.a, t2.a FROM t1 JOIN t2 ON true) SELECT * FROM d AS x(p, q)",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_recursive_cte_with_permuted_recursive_branch() {
    // The recursive branch projects the declared columns in the
    // opposite order; its entries align by position while their
    // ancestors are attributed by name, which scrambles the fold, so
    // nothing is offered.
    let output = test_sql(
        "WITH RECURSIVE r(x, y) AS (SELECT a, b FROM src UNION ALL SELECT y, x FROM r) SELECT * FROM r",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

// --- Self-review round 3 ---

#[test]
fn test_partial_column_list_with_generated_name_collision_beyond_range() {
    // The real _0 column and the unaliased expression both sit beyond
    // the one-alias list, so their pooled entry does not endanger the
    // position the list binds; p still binds, and the pooled entry is
    // reported under _0 exactly as it is with no list at all.
    let output = test_sql("SELECT * FROM (SELECT a, a + 1, _0 FROM t1) AS d(p)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "_0".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "_0".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "a".to_string(),
                    },
                ],
            },
            lineage("p", "t1", "a"),
        ]
    );
}

#[test]
fn test_cte_reference_partial_list_with_generated_name_collision_beyond_range() {
    let output =
        test_sql("WITH c AS (SELECT a, a + 1, _0 FROM t1) SELECT * FROM c AS y(p)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "_0".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "_0".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "a".to_string(),
                    },
                ],
            },
            lineage("p", "t1", "a"),
        ]
    );
}

#[test]
fn test_derived_table_column_list_with_scalar_subquery_binds() {
    // A bare scalar subquery projection registers under a generated
    // name like any other unaliased expression, so the column list
    // binds it by position.
    let output =
        test_sql("SELECT * FROM (SELECT (SELECT a FROM t2), b FROM t1) AS d(p, q)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t2", "a"), lineage("q", "t1", "b")]
    );
}

#[test]
fn test_cte_reference_column_list_with_scalar_subquery_binds() {
    let output =
        test_sql("WITH d AS (SELECT (SELECT a FROM t2), b FROM t1) SELECT * FROM d AS x(p, q)")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t2", "a"), lineage("q", "t1", "b")]
    );
}

#[test]
fn test_derived_table_column_list_drops_unattributable_generated_name() {
    // The constant at position 1 breaks the generated-name alignment,
    // so the _0 entry cannot be attributed to p or q; it is dropped
    // rather than reported under a name the query does not output.
    let output = test_sql("SELECT * FROM (SELECT a + 1, 1, b FROM t1) AS d(p, q, r)").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("r", "t1", "b")]);
}

#[test]
fn test_cte_reference_column_list_drops_unattributable_generated_name() {
    let output =
        test_sql("WITH d AS (SELECT a + 1, 1, b FROM t1) SELECT * FROM d AS x(p, q, r)").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("r", "t1", "b")]);
}

#[test]
fn test_explicit_reference_survives_refused_fold_cte_expression_branch() {
    let output =
        test_sql("WITH d AS (SELECT a FROM t1 UNION ALL SELECT b + 1 FROM t2) SELECT a FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t1", "a")]);
}

#[test]
fn test_explicit_reference_survives_refused_fold_cte_literal_tag() {
    let output = test_sql(
        "WITH d AS (SELECT a, 1 AS k FROM t1 UNION ALL SELECT b, 2 FROM t2) SELECT a FROM d",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t1", "a")]);
}

#[test]
fn test_explicit_reference_survives_refused_fold_recursive_cte() {
    let output = test_sql(
        "WITH RECURSIVE r AS (SELECT a FROM t1 UNION ALL SELECT a + 1 FROM r) SELECT a FROM r",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t1", "a")]);
}

#[test]
fn test_explicit_reference_survives_refused_fold_derived_table() {
    let output =
        test_sql("SELECT s.a FROM (SELECT a FROM t1 UNION ALL SELECT b + 1 FROM t2) s").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t1", "a")]);
}

#[test]
fn test_explicit_reference_survives_refused_fold_cte_wildcard_branch() {
    let output =
        test_sql("WITH d AS (SELECT a FROM t1 UNION ALL SELECT * FROM t2) SELECT a FROM d")
            .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t1", "a")]);
}

#[test]
fn test_mysql_qualified_wildcard_matches_alias_case_sensitively() {
    let output = test_sql_dialect(
        "SELECT T.* FROM (SELECT a FROM t1) t JOIN (SELECT b FROM t2) T ON 1=1",
        "mysql",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("b", "t2", "b")]);
}

#[test]
fn test_star_over_cte_referenced_in_another_case_snowflake() {
    // CTE references fold by the dialect's identifier rule, so `orders`
    // names CTE `Orders` in Snowflake and offers its columns.
    let output = test_sql_dialect(
        "WITH Orders AS (SELECT a, b FROM table1) SELECT * FROM orders",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_qualified_star_over_cte_referenced_in_another_case_snowflake() {
    let output = test_sql_dialect(
        "WITH Orders AS (SELECT a, b FROM table1) SELECT orders.* FROM orders",
        "snowflake",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "table1", "a"), lineage("b", "table1", "b")]
    );
}

#[test]
fn test_star_over_quoted_cte_reference_that_does_not_fold_to_the_cte() {
    // A quoted reference matches exactly in Snowflake, so `"orders"` does
    // not name CTE `Orders` and offers no columns.
    let output = test_sql_dialect(
        "WITH Orders AS (SELECT a, b FROM table1) SELECT * FROM \"orders\"",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_schema_qualified_name_does_not_offer_cte_columns() {
    // Only a bare reference can name a CTE; `other.d` is a physical table.
    let output = test_sql("WITH d AS (SELECT a, b FROM table1) SELECT * FROM other.d").unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_exists_star_subquery_in_select_list_adds_no_column() {
    // The EXISTS subquery's `*` is not an output column of the outer
    // query, and must not pool into the outer user_id either.
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.id, u.user_id, EXISTS (SELECT * FROM banned b WHERE b.user_id = u.id) AS is_banned \
         FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("id", "users", "id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_in_star_subquery_in_select_list_adds_no_column() {
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.id, u.id IN (SELECT * FROM banned) AS is_banned FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("id", "users", "id"),
            lineage("is_banned", "users", "id"),
        ]
    );
}

#[test]
fn test_star_over_unpivot_of_derived_table_offers_nothing() {
    // UNPIVOT's outputs are id, quarter, amount; the derived table's
    // q1 and q2 are consumed by it and are not outputs.
    let output = test_sql_dialect(
        "SELECT * FROM (SELECT id, q1, q2 FROM sales) UNPIVOT (amount FOR quarter IN (q1, q2))",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_star_over_pivot_of_derived_table_offers_nothing() {
    let output = test_sql_dialect(
        "SELECT * FROM (SELECT region, quarter, amount FROM sales) \
         PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2'))",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![]);
}

#[test]
fn test_explicit_column_over_unpivot_of_derived_table_still_resolves() {
    let output = test_sql_dialect(
        "SELECT id FROM (SELECT id, q1, q2 FROM sales) UNPIVOT (amount FOR quarter IN (q1, q2))",
        "snowflake",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "sales", "id")]);
}

#[test]
fn test_cte_column_list_does_not_rename_qualified_same_name_table() {
    // other.r is a real table, not the CTE r being defined; its id
    // column keeps its own name under the definition list.
    let output = test_sql("WITH r(x) AS (SELECT id FROM other.r) SELECT * FROM r").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("x", "other.r", "id")]);
}

#[test]
fn test_cte_column_list_explicit_reference_to_qualified_same_name_table() {
    let output = test_sql("WITH r(x) AS (SELECT id FROM other.r) SELECT x FROM r").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("x", "other.r", "id")]);
}

#[test]
fn test_non_recursive_cte_column_list_over_same_name_table() {
    // Without RECURSIVE, the orders inside the body is the real table.
    let output =
        test_sql("WITH orders(order_id) AS (SELECT id FROM orders) SELECT * FROM orders").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("order_id", "orders", "id")]
    );
}

#[test]
fn test_recursive_cte_shadowing_outer_cte_offers_no_outer_columns() {
    // The recursive self-reference r is the inner CTE, not the outer
    // one, so s.secret must not reach n.
    let output = test_sql(
        "WITH r AS (SELECT secret AS n FROM s) \
         SELECT * FROM (WITH RECURSIVE r AS (SELECT id AS n FROM base \
                        UNION ALL SELECT n FROM r WHERE n < 10) SELECT n FROM r) x",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("n", "base", "id")]);
}

#[test]
fn test_recursive_cte_shadowing_outer_cte_star_offers_no_outer_columns() {
    let output = test_sql(
        "WITH r AS (SELECT secret AS n FROM s) \
         SELECT * FROM (WITH RECURSIVE r AS (SELECT id AS n FROM base \
                        UNION ALL SELECT n FROM r WHERE n < 10) SELECT * FROM r) x",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("n", "base", "id")]);
}

#[test]
fn test_forward_cte_reference_offers_no_outer_columns() {
    // Under WITH RECURSIVE, d's src is the sibling defined after it,
    // not the outer src.
    let output = test_sql(
        "WITH src AS (SELECT secret AS a FROM s) \
         SELECT * FROM (WITH RECURSIVE d AS (SELECT a FROM src), src AS (SELECT a FROM t) \
                        SELECT a FROM d) x",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t", "a")]);
}

#[test]
fn test_forward_cte_reference_star_offers_no_outer_columns() {
    let output = test_sql(
        "WITH src AS (SELECT secret AS a FROM s) \
         SELECT * FROM (WITH RECURSIVE d AS (SELECT a FROM src), src AS (SELECT a FROM t) \
                        SELECT * FROM d) x",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t", "a")]);
}

#[test]
fn test_derived_column_list_with_colliding_scalar_subquery_binds() {
    // The scalar subquery's inner name a does not pool with the real
    // a output: each position binds to its own ancestors.
    let output =
        test_sql("SELECT * FROM (SELECT (SELECT a FROM t2), a FROM t1) AS d(p, q)").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t2", "a"), lineage("q", "t1", "a")]
    );
}

#[test]
fn test_cte_definition_column_list_with_colliding_scalar_subquery_binds() {
    let output =
        test_sql("WITH d(p, q) AS (SELECT (SELECT a FROM t2), a FROM t1) SELECT * FROM d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t2", "a"), lineage("q", "t1", "a")]
    );
}

#[test]
fn test_cte_reference_column_list_with_colliding_scalar_subquery_binds() {
    let output =
        test_sql("WITH d AS (SELECT (SELECT a FROM t2), a FROM t1) SELECT * FROM d AS x(p, q)")
            .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("p", "t2", "a"), lineage("q", "t1", "a")]
    );
}

#[test]
fn test_any_star_subquery_in_select_list_adds_no_column() {
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.id, u.id = ANY (SELECT * FROM banned) AS is_banned FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("id", "users", "id"),
            lineage("is_banned", "users", "id"),
        ]
    );
}

#[test]
fn test_forward_cte_reference_with_differing_outer_case() {
    // The forward reference is written in the inner sibling's case;
    // it must not be rewritten to the outer CTE's spelling.
    let output = test_sql(
        "WITH SRC AS (SELECT secret AS a FROM s) \
         SELECT * FROM (WITH RECURSIVE d AS (SELECT a FROM src), src AS (SELECT a FROM t) \
                        SELECT a FROM d) x",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t", "a")]);
}

#[test]
fn test_star_over_derived_table_with_scalar_subquery_projection_offers_columns() {
    // The scalar subquery's ancestors register under its output name
    // a, not its inner column's name b, so a is offered as usual.
    let output = test_sql("SELECT * FROM (SELECT (SELECT b FROM t3) AS a FROM t1) d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t3", "b")]);
}

#[test]
fn test_star_over_derived_table_with_colliding_scalar_subquery_offers_columns() {
    // The scalar subquery's inner b does not pool with the real b
    // output: a traces to t3 and b to t1.
    let output = test_sql("SELECT * FROM (SELECT (SELECT b FROM t3) AS a, b FROM t1) d").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "t3", "b"), lineage("b", "t1", "b")]
    );
}

#[test]
fn test_star_over_cte_with_colliding_scalar_subquery_offers_columns() {
    let output =
        test_sql("WITH c AS (SELECT (SELECT b FROM t3) AS a, b FROM t1) SELECT * FROM c").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "t3", "b"), lineage("b", "t1", "b")]
    );
}

#[test]
fn test_star_over_set_operation_with_scalar_subquery_offers_columns() {
    // Each branch's scalar subquery registers under a, so the fold
    // carries a and b onto the left branch's names by position.
    let output = test_sql(
        "SELECT * FROM (SELECT (SELECT b FROM t3) AS a, b FROM t1 \
         UNION ALL SELECT x, y FROM t2) d",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "a".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "x".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t3")),
                        name: "b".to_string(),
                    },
                ],
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "b".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "y".to_string(),
                    },
                ],
            },
        ]
    );
}

#[test]
fn test_star_over_cte_set_operation_with_scalar_subquery_offers_columns() {
    let output = test_sql(
        "WITH c AS (SELECT (SELECT b FROM t3) AS a, b FROM t1 \
         UNION ALL SELECT x, y FROM t2) SELECT * FROM c",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "a".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "x".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t3")),
                        name: "b".to_string(),
                    },
                ],
            },
            ColumnLineage {
                descendant: ColumnMeta {
                    origin: None,
                    name: "b".to_string(),
                },
                lineage: vec![
                    ColumnMeta {
                        origin: Some(table("t1")),
                        name: "b".to_string(),
                    },
                    ColumnMeta {
                        origin: Some(table("t2")),
                        name: "y".to_string(),
                    },
                ],
            },
        ]
    );
}

#[test]
fn test_comparison_scalar_subquery_in_select_list_adds_no_column() {
    // The comparison's subquery is a predicate operand, like IN: its
    // selected column must not pool into the outer user_id.
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.user_id, u.id = (SELECT * FROM banned LIMIT 1) AS f FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "users", "id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_any_array_subquery_in_select_list_adds_no_column() {
    // ANY(ARRAY(SELECT ...)) is a function over a subquery, not
    // ANY (SELECT ...); it is a predicate operand all the same.
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.user_id, u.id = ANY(ARRAY(SELECT * FROM banned)) AS f FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "users", "id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_in_unnest_array_subquery_in_select_list_adds_no_column() {
    let output = test_sql_dialect(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.user_id, u.id IN UNNEST(ARRAY(SELECT * FROM banned)) AS f FROM users u",
        "bigquery",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "users", "id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_star_over_derived_table_with_scalar_subquery_replace_credits_replaced_column() {
    // A REPLACE expression credits the replaced column; its
    // subquery's inner name b is not an output of its own.
    let output = test_sql_dialect(
        "SELECT * FROM (SELECT * REPLACE((SELECT b FROM t3) AS a) FROM t1) d",
        "bigquery",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("a", "t3", "b")]);
}

#[test]
fn test_star_over_derived_table_with_comparison_subquery_offers_columns() {
    // The comparison's subquery is isolated, so the derived table's
    // real outputs are offered as usual.
    let output = test_sql(
        "SELECT * FROM (SELECT u.id = (SELECT user_id FROM bans LIMIT 1) AS f, \
         u.user_id FROM users u) d",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "users", "id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
}

#[test]
fn test_derived_column_list_with_comparison_subquery_binds() {
    let output = test_sql(
        "SELECT * FROM (SELECT u.id = (SELECT user_id FROM bans LIMIT 1) AS f, \
         u.user_id FROM users u) AS d(p, q)",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("p", "users", "id"),
            lineage("q", "users", "user_id")
        ]
    );
}

#[test]
fn test_explicit_reference_to_derived_table_with_scalar_subquery() {
    let output = test_sql("SELECT c FROM (SELECT (SELECT b FROM t3) AS a, c FROM t1) d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("c", "t1", "c")]);
}

#[test]
fn test_explicit_reference_to_cte_with_scalar_subquery() {
    let output =
        test_sql("WITH d AS (SELECT (SELECT b FROM t3) AS a, c FROM t1) SELECT c FROM d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("c", "t1", "c")]);
}

#[test]
fn test_function_argument_scalar_subquery_adds_no_column() {
    // A scalar subquery as a function argument credits the enclosing
    // column a; its inner name must not pool into the outer b.
    let output = test_sql("SELECT b, coalesce((SELECT b FROM t3), 0) AS a FROM t1").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("a", "t3", "b"), lineage("b", "t1", "b")]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("t1"), table("t3")]
    );
}

#[test]
fn test_star_over_values_derived_table_with_scalar_subquery_offers_generated_column() {
    // A VALUES position has no name of its own, so the scalar
    // subquery's ancestors register under a generated name, as an
    // unaliased expression's do, not under the inner name b.
    let output = test_sql("SELECT * FROM (VALUES ((SELECT b FROM t3))) AS d").unwrap();
    assert_eq!(output.column_lineage, vec![lineage("_0", "t3", "b")]);
}

#[test]
fn test_comparison_subquery_inside_join_condition_derived_table_adds_no_column() {
    // Operand isolation applies inside a subquery in a join condition
    // too: the derived table's user_id must not gain bans.user_id.
    let output = test_sql(
        "SELECT u.id FROM users u JOIN t2 ON EXISTS \
         (SELECT * FROM (SELECT x.id = (SELECT user_id FROM bans LIMIT 1) AS f, \
          x.user_id FROM users x) d)",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("id", "users", "id")]);
}

#[test]
fn test_bare_scalar_star_subquery_in_select_list_adds_no_column() {
    // A bare scalar subquery is a projection, not a predicate operand:
    // its ancestors belong to f, and its inner user_id must not pool
    // into the outer user_id.
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.user_id, (SELECT * FROM banned LIMIT 1) AS f FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "bans", "user_id"),
            lineage("user_id", "users", "user_id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_bare_scalar_star_over_derived_table_in_select_list_adds_no_column() {
    let output =
        test_sql("SELECT t1.b, (SELECT * FROM (SELECT b FROM t3) x LIMIT 1) AS f FROM t1").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("b", "t1", "b"), lineage("f", "t3", "b")]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("t1"), table("t3")]
    );
}

#[test]
fn test_bare_scalar_star_subquery_without_collision_adds_no_phantom_column() {
    // No outer column shares the inner name here, so pooling would
    // report a phantom user_id output the query does not have.
    let output = test_sql(
        "WITH banned AS (SELECT user_id FROM bans) \
         SELECT u.id, (SELECT * FROM banned LIMIT 1) AS f FROM users u",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![
            lineage("f", "bans", "user_id"),
            lineage("id", "users", "id"),
        ]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("bans"), table("users")]
    );
}

#[test]
fn test_unaliased_bare_scalar_subquery_registers_under_generated_name() {
    let output = test_sql("SELECT b, (SELECT b FROM t3) FROM t1").unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("_0", "t3", "b"), lineage("b", "t1", "b")]
    );
}

#[test]
fn test_bare_scalar_subquery_does_not_pool_through_two_ctes() {
    // c's b is t1.b alone; the scalar subquery behind a must not
    // reach b through d.
    let output = test_sql(
        "WITH c AS (SELECT (SELECT b FROM t3) AS a, b FROM t1), \
         d AS (SELECT b FROM c) SELECT * FROM d",
    )
    .unwrap();
    assert_eq!(output.column_lineage, vec![lineage("b", "t1", "b")]);
}

#[test]
fn test_star_over_derived_table_with_correlated_scalar_subquery_offers_columns() {
    let output = test_sql(
        "SELECT * FROM (SELECT (SELECT max(x) FROM t2 WHERE t2.k = t1.k) AS m, b FROM t1) d",
    )
    .unwrap();
    assert_eq!(
        output.column_lineage,
        vec![lineage("b", "t1", "b"), lineage("m", "t2", "x")]
    );
    assert_eq!(
        output.table_lineage.in_tables,
        vec![table("t1"), table("t2")]
    );
}

fn edges(sql: &str, dialect: &str) -> Vec<String> {
    let mut result: Vec<String> = test_sql_dialect(sql, dialect)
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
                        .map(|t| t.qualified_name())
                        .unwrap_or_default(),
                    l.name
                )
            })
        })
        .collect();
    result.sort();
    result
}

#[test]
fn test_cte_named_like_source_table_explicit_columns() {
    assert_eq!(
        edges(
            "WITH orders AS (SELECT id, amt FROM orders) SELECT id, amt FROM orders",
            "postgres"
        ),
        vec!["amt <- orders.amt", "id <- orders.id"]
    );
    assert_eq!(
        edges(
            "INSERT INTO o WITH orders AS (SELECT id FROM orders) SELECT id FROM orders",
            "postgres"
        ),
        vec!["id <- orders.id"]
    );
    assert_eq!(
        edges(
            "WITH orders AS (SELECT id FROM orders), f AS (SELECT id FROM orders) SELECT id FROM f",
            "postgres"
        ),
        vec!["id <- orders.id"]
    );
    assert_eq!(
        edges(
            "WITH c AS (SELECT a FROM src) SELECT a FROM c AS src",
            "postgres"
        ),
        vec!["a <- src.a"]
    );
}

#[test]
fn test_scalar_subquery_operands_credit_enclosing_column() {
    assert_eq!(
        edges(
            "SELECT COALESCE((SELECT id FROM dim), -1) AS id FROM f",
            "postgres"
        ),
        vec!["id <- dim.id"]
    );
    assert_eq!(
        edges(
            "SELECT COALESCE((SELECT x FROM b), a.y) AS c FROM a",
            "postgres"
        ),
        vec!["c <- a.y", "c <- b.x"]
    );
    assert_eq!(
        edges(
            "SELECT CAST((SELECT v FROM t2) AS int) AS v FROM t1",
            "postgres"
        ),
        vec!["v <- t2.v"]
    );
    assert_eq!(
        edges(
            "SELECT CASE WHEN a > 1 THEN (SELECT v FROM t2) ELSE 0 END AS v FROM t1",
            "postgres"
        ),
        vec!["v <- t1.a", "v <- t2.v"]
    );
    assert_eq!(
        edges(
            "SELECT a + (SELECT max(b) FROM t2) AS x FROM t1",
            "postgres"
        ),
        vec!["x <- t1.a", "x <- t2.b"]
    );
    assert_eq!(
        edges("SELECT ARRAY(SELECT id FROM s) AS id FROM t", "bigquery"),
        vec!["id <- s.id"]
    );
}

#[test]
fn test_dbt_source_wildcard_cte_offers_no_phantom_lineage() {
    assert_eq!(
        edges(
            "WITH source AS (SELECT * FROM raw.orders), renamed AS (SELECT id FROM source) SELECT * FROM renamed",
            "postgres"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        edges(
            "WITH source AS (SELECT * FROM raw.orders), renamed AS (SELECT id FROM source), final AS (SELECT * FROM renamed) SELECT * FROM final",
            "postgres"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        edges(
            "WITH source AS (SELECT * FROM raw.orders) SELECT s.* FROM (SELECT id FROM source) s",
            "postgres"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        edges(
            "WITH source AS (SELECT id FROM raw.orders), renamed AS (SELECT id FROM source) SELECT * FROM renamed",
            "postgres"
        ),
        vec!["id <- raw.orders.id"]
    );
}

#[test]
fn test_star_over_semi_and_anti_joins() {
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT a FROM t1) x LEFT SEMI JOIN (SELECT b FROM t2) y ON x.a = y.b",
            "postgres"
        ),
        vec!["a <- t1.a"]
    );
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT a FROM t1) x LEFT ANTI JOIN (SELECT b FROM t2) y ON x.a = y.b",
            "postgres"
        ),
        vec!["a <- t1.a"]
    );
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT a FROM t1) x RIGHT SEMI JOIN (SELECT b FROM t2) y ON x.a = y.b",
            "postgres"
        ),
        vec!["b <- t2.b"]
    );
    assert_eq!(
        edges("WITH x AS (SELECT a FROM t1), y AS (SELECT b FROM t2) SELECT * FROM x LEFT ANTI JOIN y ON x.a = y.b", "postgres"),
        vec!["a <- t1.a"]
    );
}

#[test]
fn test_unaliased_scalar_subquery_output_name() {
    assert_eq!(
        edges(
            "SELECT s.name FROM (SELECT (SELECT name FROM d) FROM f) s",
            "postgres"
        ),
        vec!["name <- d.name"]
    );
    assert_eq!(
        edges(
            "WITH s AS (SELECT (SELECT name FROM d) FROM f) SELECT name FROM s",
            "postgres"
        ),
        vec!["name <- d.name"]
    );
}

#[test]
fn test_unnest_array_subquery_explicit_reference() {
    assert_eq!(
        edges(
            "SELECT x FROM UNNEST(ARRAY(SELECT x FROM c)) AS x",
            "bigquery"
        ),
        vec!["x <- c.x"]
    );
}

#[test]
fn test_star_over_derived_table_named_like_source() {
    // Known limitation: the column looks like its own ancestor, so it is
    // skipped rather than reporting id <- orders.id or an empty lineage.
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT id FROM orders) AS orders",
            "postgres"
        ),
        Vec::<String>::new()
    );
}

#[test]
fn test_star_over_unresolved_subquery_chain_offers_no_phantom_lineage() {
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT a.id FROM (SELECT * FROM raw.orders) a) d",
            "postgres"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT id FROM (SELECT * FROM raw.orders) a) d",
            "postgres"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        edges(
            "SELECT * FROM (SELECT s.id, s.n FROM (SELECT id, count(*) AS n FROM t GROUP BY id) s) z",
            "postgres"
        ),
        vec!["id <- t.id"]
    );
}

#[test]
fn test_scalar_subquery_in_update_and_insert_values() {
    assert_eq!(
        edges(
            "UPDATE t SET total = COALESCE((SELECT total FROM s), 0)",
            "postgres"
        ),
        vec!["total <- s.total"]
    );
    assert_eq!(
        edges(
            "INSERT INTO t (total) VALUES (COALESCE((SELECT total FROM s), 0))",
            "postgres"
        ),
        vec!["total <- s.total"]
    );
}
