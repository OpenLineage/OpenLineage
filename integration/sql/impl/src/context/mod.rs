// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

mod alias_table;

use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use crate::dialect::{allows_forward_cte_reference, fold_ident, ident_key, CanonicalDialect};
use crate::lineage::*;
use alias_table::AliasTable;
use sqlparser::ast::{
    ExcludeSelectItem, Ident, ObjectName, RenameSelectItem, TableAliasColumnDef,
    WildcardAdditionalOptions,
};
#[cfg(test)]
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::dialect::{Dialect, MySqlDialect};

type ColumnAncestors = HashSet<ColumnMeta>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TableDependency {
    /// A single-identifier reference written without schema or database,
    /// which may resolve to a CTE in scope (or stay a real table with defaults).
    Bare(DbTableMeta),
    /// A schema/database-qualified reference or already-resolved physical table.
    Resolved(DbTableMeta),
}

impl TableDependency {
    fn table(&self) -> &DbTableMeta {
        match self {
            TableDependency::Bare(t) | TableDependency::Resolved(t) => t,
        }
    }

    fn into_table(self) -> DbTableMeta {
        match self {
            TableDependency::Bare(t) | TableDependency::Resolved(t) => t,
        }
    }

    /// The dialect-folded CTE lookup key if this dependency was written bare,
    /// or `None` if it was qualified (and therefore cannot name a CTE).
    fn cte_key(&self, dialect: &dyn Dialect) -> Option<String> {
        let TableDependency::Bare(table) = self else {
            return None;
        };
        let quoted = table
            .quote_style
            .as_ref()
            .and_then(|style| style.name)
            .is_some();
        Some(fold_ident(&table.name, quoted, dialect))
    }
}

/// The (source, alias) identifier pairs of a wildcard RENAME modifier.
fn rename_pairs(options: &WildcardAdditionalOptions) -> Vec<(&Ident, &Ident)> {
    options
        .opt_rename
        .iter()
        .flat_map(|rename| match rename {
            RenameSelectItem::Single(item) => vec![item],
            RenameSelectItem::Multiple(items) => items.iter().collect(),
        })
        .map(|item| (&item.ident, &item.alias))
        .collect()
}

/// Whether a wildcard modifier's identifier refers to a column of the given
/// name. The modifier and the column name are compared by their stored
/// forms under the dialect, the same rule a wildcard qualifier is matched
/// by ([`fold_ident`]): the modifier keeps its own quoting, while the
/// column name - whose quoting is not retained at this layer - is read as
/// an unquoted identifier, so a quoted `"ID"` names the column an unquoted
/// `id` produces in Snowflake. In the dialects whose identifiers compare
/// without regard to case, quoted or not (BigQuery, Databricks, Hive,
/// DuckDB, MSSQL, SQLite - see [`fold_ident`]), a backtick-quoted `SECRET`
/// likewise names the column `secret`.
fn ident_matches_column(ident: &Ident, column_name: &str, dialect: &dyn Dialect) -> bool {
    // MySQL column names are case-insensitive even though its table
    // aliases are not, so they never reach the folding comparison.
    if dialect.is::<MySqlDialect>() {
        return ident.value.eq_ignore_ascii_case(column_name);
    }
    fold_ident(&ident.value, ident.quote_style.is_some(), dialect)
        == fold_ident(column_name, false, dialect)
}

/// The counter value of a generated column name (`_0`, `_1`, ...), as
/// assigned to unaliased expression outputs, or None for a real name.
pub(crate) fn generated_column_index(name: &str) -> Option<usize> {
    name.strip_prefix('_')?.parse().ok()
}

/// Whether a wildcard qualifier names a frame origin. Both sides are
/// identifiers, and the origin carries the quote style of the alias it
/// was stamped from. Identifiers denote the same name when their stored
/// forms agree, so each side is canonicalized with the dialect's folding
/// for unquoted identifiers before comparing: the unquoted qualifier T
/// names the quoted alias "t" in Postgres (both stored as t) but not in
/// Snowflake (stored as T), and the quoted qualifier "t" names only the
/// identifier t, never an unquoted alias the dialect folds elsewhere.
///
/// In the dialects whose identifiers compare without regard to case,
/// quoted or not (BigQuery, Databricks, Hive, DuckDB, SQL Server under
/// its default handling, SQLite - see [`fold_ident`]), the folded forms
/// agree whatever case each side was written in, so a backtick-quoted
/// lower-case alias in Databricks is named by the same qualifier as an
/// unquoted one. MySQL is the
/// exception in the other direction: its table aliases are
/// case-sensitive on Unix under the default configuration, so a
/// qualifier names only the alias written with the same case there
/// (its column names stay case-insensitive - see ident_matches_column).
/// Only alias origins are matched here - physical table names are
/// matched elsewhere, and BigQuery table names stay case-sensitive
/// there.
fn ident_matches_origin(qualifier: &Ident, origin: &DbTableMeta, dialect: &dyn Dialect) -> bool {
    if dialect.is::<MySqlDialect>() {
        return qualifier.value == origin.name;
    }
    let origin_quoted = origin
        .quote_style
        .as_ref()
        .and_then(|style| style.name)
        .is_some();
    fold_ident(&qualifier.value, qualifier.quote_style.is_some(), dialect)
        == fold_ident(&origin.name, origin_quoted, dialect)
}

/// Case-insensitive SQL LIKE match, as used by the wildcard ILIKE modifier:
/// `%` matches any run of characters, `_` exactly one character.
fn ilike_matches(pattern: &str, value: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let value: Vec<char> = value.chars().collect();
    let (mut p, mut v) = (0, 0);
    // Position just past the last `%` seen, and the value position it had
    // consumed up to; on a mismatch, retry with the `%` eating one more char.
    let (mut star_p, mut star_v) = (usize::MAX, 0);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == '_' || pattern[p].eq_ignore_ascii_case(&value[v])) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == '%' {
            star_p = p;
            star_v = v;
            p += 1;
        } else if star_p != usize::MAX {
            p = star_p + 1;
            star_v += 1;
            v = star_v;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '%' {
        p += 1;
    }
    p == pattern.len()
}

/// The output name of a column named by a wildcard REPLACE modifier. When
/// the same wildcard also renames that column, the RENAME alias wins: it is
/// the name the column has in the query result.
pub(crate) fn wildcard_replacement_name(
    options: &WildcardAdditionalOptions,
    column_name: &Ident,
    dialect: &dyn Dialect,
) -> String {
    rename_pairs(options)
        .iter()
        .find(|(from, _)| ident_matches_column(from, &column_name.value, dialect))
        .map(|(_, alias)| alias.value.clone())
        .unwrap_or_else(|| column_name.value.clone())
}

#[derive(Debug)]
pub struct ContextFrame {
    // Indicates whether we are talking about columns in a context of some specific table.
    // For example, when we visit a select statement 'SELECT a, b FROM t', our table context
    // would be 't'
    table: Option<DbTableMeta>,
    // Specifies whether we are inside a column context and its name
    column: Option<ColumnMeta>,
    // The alias table is used to track back a chain of aliases back to the original
    // symbol. Only those symbols are meaningful outside of the processed query.
    aliases: AliasTable,
    pub column_ancestry: HashMap<ColumnMeta, ColumnAncestors>,
    // Columns kept for explicit references but withheld from wildcard
    // expansion: a set-operation fold that refused leaves its body's
    // columns unaligned, so a wildcard must not offer them, while an
    // explicit reference still resolves through them.
    pub wildcard_withheld: HashSet<ColumnMeta>,
    pub dependencies: HashSet<TableDependency>,
    // Keyed by `ident_key` of the CTE's name. Populated only on a `Query`'s
    // `WITH` frame and resolved when that `Query` finishes, so CTE registrations
    // never leak into enclosing frames.
    pub cte_dependencies: HashMap<String, CteDependency>,
    // The recursive CTE whose body is currently being visited in this frame
    // (`(ident_key, name)`), kept apart from `cte_dependencies` so a nested
    // CTE of the same folded name cannot replace it.
    recursive_cte: Option<(String, Ident)>,
    // `ident_key`s of every CTE this frame's `WITH` clause declares, when
    // the dialect allows referencing a sibling defined later in the same
    // clause. A reference to a name here that is not yet in
    // `cte_dependencies` is a forward reference to that sibling, so it
    // must not resolve to an outer CTE of the same name.
    forward_cte_names: HashSet<String>,
    // Whether this frame's region is the main body of its statement, where
    // table references become inputs directly. Frame merges must never
    // overwrite the receiving frame's flag with the merged frame's.
    pub is_main_body: bool,
    // Whether scalar subquery operands in this frame register their
    // columns here instead of being visited isolated. Set only for a
    // join condition, whose frame is withheld from wildcard expansion
    // but whose ancestry explicit references resolve through. Not
    // inherited by nested frames: a subquery inside the condition is a
    // new query scope, where operand isolation applies as usual and
    // only its projection columns register back into the condition's
    // frame.
    pool_subquery_operands: bool,
    predicate_operand: bool,
}

#[derive(Debug, Clone)]
pub struct CteDependency {
    // The CTE's name as written in its WITH clause, quote style included,
    // which decides how references to it fold.
    pub name: Ident,
    pub is_used: bool,
    pub deps: HashSet<TableDependency>,
    // The CTE's output columns, each with the ancestors its body resolved
    // it to, so a `FROM` naming the CTE can offer them to a wildcard the
    // way a derived table offers its own. Behind an `Rc`: dependencies
    // are cloned every time a frame is collected into its parent, which
    // happens once per SELECT clause, and the recorded columns are never
    // mutated once set - `set_cte_columns` replaces the handle instead.
    pub columns: Rc<HashMap<String, ColumnAncestors>>,
    // The output column names in projection order, for a column list at a
    // reference (`FROM d AS x(p, q)`), which renames them by position. None
    // when the order cannot be known statically, as for a `*` projection.
    pub output_names: Rc<Option<Vec<Option<String>>>>,
}

impl ContextFrame {
    /// Withhold every column this frame currently holds from wildcard
    /// expansion, keeping them for explicit references.
    pub fn withhold_wildcard_columns(&mut self) {
        self.wildcard_withheld
            .extend(self.column_ancestry.keys().cloned());
    }

    fn new() -> Self {
        ContextFrame {
            table: None,
            column: None,
            aliases: AliasTable::new(),
            column_ancestry: HashMap::new(),
            wildcard_withheld: HashSet::new(),
            dependencies: HashSet::new(),
            cte_dependencies: HashMap::new(),
            recursive_cte: None,
            forward_cte_names: HashSet::new(),
            is_main_body: true,
            pool_subquery_operands: false,
            predicate_operand: false,
        }
    }

    pub fn coalesce(&mut self, old: &ContextFrame) {
        let mut result: HashMap<ColumnMeta, ColumnAncestors> = HashMap::new();

        for (col, ancestors) in &self.column_ancestry {
            let mut expanded = ColumnAncestors::new();
            for ancestor in ancestors {
                let traversed = Context::expand_ancestors(ancestor.clone(), old);
                if !traversed.is_empty() {
                    expanded.extend(traversed);
                }
            }
            result.insert(col.clone(), expanded);
        }

        self.column_ancestry = result;
        self.dependencies.extend(old.dependencies.iter().cloned());
    }
}

// Context struct serves as generic holder of all information we currently have about
// SQL statements that we have parsed so far.
//
// TODO: properly handle "nested" and linked contexts.
// For example, right now when handling multiple statements we don't create contexts.
// This is because we want to interpret inputs and outputs of a multiple statements
// as a single list of inputs and outputs - since that's what's our parser contract.
// Caller like Airflow Extractor does not know how much queries were executed separated by commas
// since it's supposed to be opaque blob - so we want to keep input and output info.
// However, aliases are lost when going from statement to statement, so we need to handle that.
#[derive(Debug)]
pub struct Context<'a> {
    // Tables used as input to this query. "Input" is defined liberally, query does not have
    // to read data to be treated as input - it's sufficient that it's referenced in a query somehow
    pub inputs: HashSet<DbTableMeta>,
    // Tables used as output to this query. Same as input, they have to be referenced - data does
    // not have to be actually written as a result of execution.
    pub outputs: HashSet<DbTableMeta>,
    // A stack of context frames allows for precise control over the scope of the information
    // within. For example, this prevents shadowed symbols from being forgotten.
    frames: Vec<ContextFrame>,
    // Some databases allow to specify default schema. When schema for table is not referenced,
    // we're using this default as it.
    default_schema: Option<String>,
    // Some databases allow to specify default database. When database for table is not referenced,
    // we're using this default as it.
    default_database: Option<String>,
    // Dialect used in these statements.
    dialect: &'a dyn CanonicalDialect,
    // Used to generate unique names for unaliased columns created from compound expressions
    column_id: u32,
    // For each SELECT being visited, innermost last: the names its own FROM
    // clause introduces, keyed by `ident_key`, with the relation each one
    // stands for. An alias stands for itself, so the alias table resolves it;
    // an unaliased table stands for its full name (`orders` for
    // `FROM raw.orders`).
    correlation_names: Vec<HashMap<String, Vec<Ident>>>,
}

impl<'a> Context<'a> {
    #[cfg(test)]
    pub fn default() -> Context<'a> {
        Context::new(&SnowflakeDialect, None, None)
    }

    pub fn new(
        dialect: &dyn CanonicalDialect,
        default_schema: Option<String>,
        default_database: Option<String>,
    ) -> Context<'_> {
        Context {
            inputs: HashSet::new(),
            outputs: HashSet::new(),
            frames: vec![ContextFrame::new()],
            default_schema,
            default_database,
            dialect,
            column_id: 0,
            correlation_names: Vec::new(),
        }
    }

    pub fn table_meta(&self, idents: Vec<Ident>) -> DbTableMeta {
        DbTableMeta::new(
            idents,
            self.dialect,
            self.default_schema.clone(),
            self.default_database.clone(),
        )
    }

    fn non_table_meta(
        &self,
        idents: Vec<Ident>,
        provided_namespace: bool,
        provided_field_schema: bool,
    ) -> DbTableMeta {
        DbTableMeta::new_with_namespace_and_schema(
            idents,
            self.dialect,
            self.default_schema.clone(),
            self.default_database.clone(),
            provided_namespace,
            provided_field_schema,
            false,
        )
    }

    // --- Table Lineage ---

    pub fn add_input(&mut self, table: Vec<Ident>) {
        let name = self.table_meta(table);
        if !self.is_table_alias(&name) {
            self.inputs.insert(name);
        }
    }

    pub fn add_non_table_input(
        &mut self,
        table: Vec<Ident>,
        provided_namespace: bool,
        provided_field_schema: bool,
    ) {
        let name = self.non_table_meta(table, provided_namespace, provided_field_schema);
        if !self.is_table_alias(&name) {
            self.inputs.insert(name);
        }
    }

    pub fn add_output(&mut self, output: Vec<Ident>) {
        let name = self.table_meta(output);
        if !self.is_table_alias(&name) {
            self.outputs.insert(name);
        }
    }

    /// Registers an INSERT target as an output. Unlike
    /// [`Context::add_output`], the name is never treated as a table alias:
    /// CTE names are registered as aliases of an empty table, and an insert
    /// target can share its name with a CTE defined over the insert's
    /// source. The target is a real table written by the statement, outside
    /// the CTE's alias scope, so it must always be registered.
    pub fn add_insert_output(&mut self, output: Vec<Ident>) {
        let name = self.table_meta(output);
        self.outputs.insert(name);
    }

    pub fn move_input_to_output(&mut self, input: Vec<Ident>) {
        let name = self.table_meta(input);
        let output = self.resolve_table(&name).clone();
        self.inputs.remove(&output);
        self.outputs.insert(output);
    }

    pub fn add_non_table_output(
        &mut self,
        output: Vec<Ident>,
        provided_namespace: bool,
        provided_field_schema: bool,
    ) {
        let name = self.non_table_meta(output, provided_namespace, provided_field_schema);
        if !self.is_table_alias(&name) {
            self.outputs.insert(name);
        }
    }

    // --- Column Lineage ---

    pub fn add_column_ancestors(&mut self, column: ColumnMeta, mut ancestors: Vec<ColumnMeta>) {
        let Some(frame) = self.frames.last_mut() else {
            return;
        };

        for ancestor in &mut ancestors {
            if let Some(table) = &mut ancestor.origin {
                *table = frame.aliases.resolve_table(table).clone();
            }
        }

        frame
            .column_ancestry
            .entry(column)
            .and_modify(|x| x.extend(ancestors.drain(..)))
            .or_insert_with(|| HashSet::from_iter(ancestors));
    }

    /// Whether `ancestor` names a column of a table the statement reads.
    /// An ancestor pointing at a CTE or derived-table alias whose columns
    /// could not be resolved, e.g. `source.id` when `source` is
    /// `SELECT * FROM raw.orders`, names a dataset that does not exist,
    /// so it is skipped until #5177 can resolve it.
    fn ancestor_is_read(&self, ancestor: &ColumnMeta) -> bool {
        let Some(origin) = &ancestor.origin else {
            return false;
        };
        let is_read = |table: &DbTableMeta| {
            table.database == origin.database
                && table.schema == origin.schema
                && table.name == origin.name
        };
        // Inputs are only collected at the end; while visiting, the tables
        // read so far are the frames' dependencies, including CTE bodies.
        if self.inputs.iter().any(is_read)
            || self.frames.iter().any(|frame| {
                frame.dependencies.iter().any(|dep| is_read(dep.table()))
                    || frame
                        .cte_dependencies
                        .values()
                        .any(|cte| cte.deps.iter().any(|dep| is_read(dep.table())))
            })
        {
            return true;
        }
        if origin.database.is_some() || origin.schema.is_some() {
            return false;
        }
        // A resolved CTE column is not a table the statement reads, but
        // explicit references expand through it to the tables behind it.
        let mut ident = Ident::new(origin.name.clone());
        ident.quote_style = origin.quote_style.as_ref().and_then(|q| q.name);
        let key = ident_key(&ident, self.dialect.as_base());
        for frame in self.frames.iter().rev() {
            if frame
                .recursive_cte
                .as_ref()
                .is_some_and(|(recursive_key, _)| recursive_key == &key)
            {
                return false;
            }
            if let Some(cte) = frame.cte_dependencies.get(&key) {
                return cte.columns.contains_key(&ancestor.name);
            }
            if frame.forward_cte_names.contains(&key) {
                return false;
            }
        }
        false
    }

    /// Withholds every column the current frame already holds from
    /// wildcard expansion, as for the filtering side of a RIGHT SEMI or
    /// RIGHT ANTI join, whose columns are not in the output.
    pub fn withhold_current_wildcard_columns(&mut self) {
        if let Some(frame) = self.frames.last_mut() {
            frame.withhold_wildcard_columns();
        }
    }

    /// Registers column lineage for a wildcard projection (`*` or
    /// `qualifier.*`) using the output columns the FROM frame already knows.
    ///
    /// Only derived tables and CTEs contribute known output columns to the
    /// frame: their select outputs are the frame's column_ancestry keys,
    /// stamped with the derived table's alias, or the CTE's name and alias,
    /// as origin when present. Plain tables carry no column information at
    /// this layer, so a wildcard over them registers nothing.
    ///
    /// Wildcard modifiers are honored: ILIKE keeps only the columns whose
    /// names match its pattern, EXCLUDE and EXCEPT drop columns, RENAME
    /// renames the descendant, and columns named by REPLACE are skipped
    /// here - the visitor attributes those to the replacement expression
    /// instead.
    pub fn add_wildcard_lineage(
        &mut self,
        tables_frame: &ContextFrame,
        qualifier: Option<&ObjectName>,
        options: &WildcardAdditionalOptions,
    ) {
        // The qualifier is kept as an identifier, not reduced to its
        // value: whether it may fold against the origin's name depends on
        // its quoting, exactly as for the wildcard modifiers below.
        let last_part = |name: &ObjectName| name.0.last().and_then(|part| part.as_ident()).cloned();

        let mut excluded: Vec<Ident> = Vec::new();
        if let Some(exclude) = &options.opt_exclude {
            let names = match exclude {
                ExcludeSelectItem::Single(name) => vec![name],
                ExcludeSelectItem::Multiple(names) => names.iter().collect(),
            };
            for name in names {
                if let Some(ident) = name.0.last().and_then(|part| part.as_ident()) {
                    excluded.push(ident.clone());
                }
            }
        }
        if let Some(except) = &options.opt_except {
            excluded.push(except.first_element.clone());
            excluded.extend(except.additional_elements.iter().cloned());
        }

        let replaced: Vec<&Ident> = options
            .opt_replace
            .iter()
            .flat_map(|replace| replace.items.iter())
            .map(|item| &item.column_name)
            .collect();

        let renames = rename_pairs(options);

        let qualifier_ident = qualifier.and_then(last_part);

        for col in tables_frame.column_ancestry.keys() {
            if tables_frame.wildcard_withheld.contains(col) {
                continue;
            }
            if let Some(qualifier) = &qualifier_ident {
                match &col.origin {
                    Some(origin)
                        if ident_matches_origin(qualifier, origin, self.dialect().as_base()) => {}

                    _ => continue,
                }
            }
            if let Some(ilike) = &options.opt_ilike {
                if !ilike_matches(&ilike.pattern, &col.name) {
                    continue;
                }
            }
            if excluded
                .iter()
                .any(|ident| ident_matches_column(ident, &col.name, self.dialect().as_base()))
                || replaced
                    .iter()
                    .any(|ident| ident_matches_column(ident, &col.name, self.dialect().as_base()))
            {
                continue;
            }
            let descendant = renames
                .iter()
                .find(|(from, _)| ident_matches_column(from, &col.name, self.dialect().as_base()))
                .map(|(_, alias)| alias.value.clone())
                .unwrap_or_else(|| col.name.clone());
            // A column whose ancestors are only itself (a derived table
            // named like its source) or point at a relation the statement
            // does not read would report an empty or phantom lineage;
            // skip it. With some read ancestors, register those directly.
            let ancestors = tables_frame
                .column_ancestry
                .get(col)
                .cloned()
                .unwrap_or_default();
            let resolved: Vec<ColumnMeta> = ancestors
                .iter()
                .filter(|ancestor| *ancestor != col && self.ancestor_is_read(ancestor))
                .cloned()
                .collect();
            if !ancestors.is_empty() && resolved.is_empty() {
                continue;
            }
            if resolved.len() == ancestors.len() {
                self.add_column_ancestors(ColumnMeta::new(descendant, None), vec![col.clone()]);
            } else {
                self.add_column_ancestors(ColumnMeta::new(descendant, None), resolved);
            }
        }
    }

    // --- Context Manipulators ---

    pub fn push_frame(&mut self) {
        let mut frame = ContextFrame::new();
        if let Some(recent) = self.frames.last() {
            frame.table.clone_from(&recent.table);
            frame.column.clone_from(&recent.column);
            frame.is_main_body = recent.is_main_body;
            frame.predicate_operand = recent.predicate_operand;
        }
        self.frames.push(frame);
    }

    pub fn is_main(&self) -> bool {
        self.frames.last().is_some_and(|frame| frame.is_main_body)
    }

    pub fn set_frame_to_main_body(&mut self) {
        self.frames.last_mut().unwrap().is_main_body = true;
    }

    pub fn unset_frame_to_main_body(&mut self) {
        self.frames.last_mut().unwrap().is_main_body = false;
    }

    pub fn set_pool_subquery_operands(&mut self) {
        self.frames.last_mut().unwrap().pool_subquery_operands = true;
    }

    pub fn pool_subquery_operands(&self) -> bool {
        self.frames
            .last()
            .is_some_and(|frame| frame.pool_subquery_operands)
    }

    pub fn set_predicate_operand(&mut self, value: bool) -> bool {
        let frame = self.frames.last_mut().unwrap();
        std::mem::replace(&mut frame.predicate_operand, value)
    }

    pub fn predicate_operand(&self) -> bool {
        self.frames
            .last()
            .is_some_and(|frame| frame.predicate_operand)
    }

    pub fn pop_frame(&mut self) -> Option<ContextFrame> {
        self.frames.pop()
    }

    pub fn add_table_alias(&mut self, table: DbTableMeta, alias: Ident) {
        let alias = self.table_meta(vec![alias]);
        if let Some(frame) = self.frames.last_mut() {
            frame.aliases.add_table_alias(table, alias);
        }
    }

    pub fn add_table_dependency(&mut self, table: Vec<Ident>) {
        let is_bare = table.len() == 1;
        let meta = self.table_meta(table);
        let dep = if is_bare {
            TableDependency::Bare(meta)
        } else {
            TableDependency::Resolved(meta)
        };
        if let Some(frame) = self.frames.last_mut() {
            frame.dependencies.insert(dep);
        }
    }

    fn cte_by_key(&self, key: &str) -> Option<&Ident> {
        for frame in self.frames.iter().rev() {
            if let Some((_, name)) = frame
                .recursive_cte
                .as_ref()
                .filter(|(recursive_key, _)| recursive_key == key)
            {
                return Some(name);
            }
            if let Some(cte) = frame.cte_dependencies.get(key) {
                return Some(&cte.name);
            }
            // A sibling this `WITH` clause has yet to define shadows
            // any outer CTE of the same name: the reference is a
            // forward reference to that sibling, whose name as
            // defined is not recorded yet, so it resolves to nothing
            // here and stays as written.
            if frame.forward_cte_names.contains(key) {
                return None;
            }
        }
        None
    }

    /// The name, as defined, of the CTE in scope that the table reference
    /// `name` points at, or None when it names a real table.
    ///
    /// Only a reference written without a schema or database can name a CTE,
    /// so `schema.c` never matches CTE `c`. The comparison follows the
    /// dialect's identifier folding (see `ident_key`), so `orders` names CTE
    /// `Orders` in Snowflake. Callers use the returned name in place of the
    /// reference, so the reference and the CTE's own columns share one table
    /// name downstream.
    pub fn cte_named_by(&self, name: &[Ident]) -> Option<Ident> {
        let [reference] = name else {
            return None;
        };
        let key = ident_key(reference, self.dialect.as_base());
        self.cte_by_key(&key).cloned()
    }

    /// Makes a recursive CTE's own name resolvable inside its body, so a
    /// self-reference in another case resolves like one in the CTE's own
    /// case. `adjust_cte_dependencies` removes it once the body has been
    /// visited.
    pub fn declare_recursive_cte(&mut self, cte_name: Ident) {
        let key = ident_key(&cte_name, self.dialect.as_base());
        if let Some(frame) = self.frames.last_mut() {
            frame.recursive_cte = Some((key, cte_name));
        }
    }

    /// Records every name a `WITH` clause declares on its frame, so a
    /// reference to a sibling that has not been visited yet is known to
    /// be a forward reference to it rather than a reference to an outer
    /// CTE of the same name. Only called when the dialect allows forward
    /// sibling references.
    pub fn declare_forward_cte_names(&mut self, names: &[Ident]) {
        let dialect = self.dialect.as_base();
        let keys: HashSet<String> = names.iter().map(|name| ident_key(name, dialect)).collect();
        if let Some(frame) = self.frames.last_mut() {
            frame.forward_cte_names = keys;
        }
    }

    /// Runs `f` with the current SELECT's FROM-clause correlation names in
    /// scope, guaranteeing the scope is popped even when `f` returns an error.
    pub fn with_correlation_names<T>(
        &mut self,
        names: Vec<(Ident, Vec<Ident>)>,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let dialect = self.dialect.as_base();
        self.correlation_names.push(
            names
                .into_iter()
                .map(|(name, relation)| (ident_key(&name, dialect), relation))
                .collect(),
        );
        let result = f(self);
        self.correlation_names.pop();
        result
    }

    /// Resolves the table qualifier of a compound column reference (`q.col`).
    ///
    /// A single-identifier qualifier binds in order:
    /// 1. A correlation name introduced by the current SELECT's FROM clause
    ///    (alias or unaliased table's last name part), matched under the
    ///    dialect's identifier folding.
    /// 2. A CTE in scope (matched under the dialect's folding), unless the
    ///    qualifier is already a real relation alias in scope or names a
    ///    non-matching FROM item in an enclosing SELECT.
    /// 3. Otherwise, the qualifier as written.
    pub fn resolve_column_qualifier(&self, qualifier: Vec<Ident>) -> DbTableMeta {
        let [name] = qualifier.as_slice() else {
            return self.table_meta(qualifier);
        };
        let key = ident_key(name, self.dialect.as_base());

        if let Some(relation) = self.correlation_names.last().and_then(|s| s.get(&key)) {
            return self.table_meta(relation.clone());
        }

        if let Some(cte) = self.cte_by_key(&key) {
            let as_written = self.table_meta(qualifier);
            if self.is_table_alias(&as_written)
                || self
                    .correlation_names
                    .iter()
                    .rev()
                    .skip(1)
                    .find_map(|scope| scope.get(&key))
                    .is_some_and(|relation| relation.as_slice() != std::slice::from_ref(cte))
            {
                return as_written;
            }
            return self.table_meta(vec![cte.clone()]);
        }

        self.table_meta(qualifier)
    }

    /// `name` with a reference to a CTE in scope replaced by the CTE's name
    /// as defined; any other name is returned unchanged.
    pub fn resolve_cte_reference(&self, name: Vec<Ident>) -> Vec<Ident> {
        match self.cte_named_by(&name) {
            Some(cte) => vec![cte],
            None => name,
        }
    }

    /// Marks the CTE named `table` as used, so its dependencies are
    /// collected as inputs. `table` is the CTE's name as defined, as
    /// returned by [`Context::cte_named_by`], so the innermost CTE under its
    /// key is the one that lookup found.
    pub fn mark_table_as_used(&mut self, table: &Ident) {
        let key = ident_key(table, self.dialect.as_base());
        for frame in self.frames.iter_mut().rev() {
            if frame.recursive_cte.as_ref().is_some_and(|(k, _)| k == &key) {
                return;
            }
            if let Some(cte) = frame.cte_dependencies.get_mut(&key) {
                cte.is_used = true;
                return;
            }
            if frame.forward_cte_names.contains(&key) {
                return;
            }
        }
    }

    pub fn set_table_context(&mut self, table: Option<DbTableMeta>) {
        if let Some(frame) = self.frames.last_mut() {
            frame.table = table;
        }
    }

    pub fn set_column_context(&mut self, column: Option<ColumnMeta>) {
        if let Some(frame) = self.frames.last_mut() {
            frame.column = column;
        }
    }

    pub fn set_unnamed_column_context(&mut self) {
        let name = self.next_unnamed_column();
        if let Some(frame) = self.frames.last_mut() {
            frame.column.replace(ColumnMeta::new(name, None));
        }
    }

    pub fn set_default_database(&mut self, database: Option<String>) {
        if let Some(db) = database {
            self.default_database = Some(db);
        }
    }

    pub fn set_default_schema(&mut self, schema: Option<String>) {
        if let Some(sch) = schema {
            self.default_schema = Some(sch);
        }
    }

    // --- Methods Transcending Frame Stack ---

    pub fn resolve_table(&'a self, name: &'a DbTableMeta) -> &'a DbTableMeta {
        let mut current = name;
        for frame in self.frames.iter().rev() {
            current = frame.aliases.resolve_table(current);
        }
        current
    }

    pub fn is_table_alias(&self, name: &DbTableMeta) -> bool {
        self.resolve_table(name) != name
    }

    // --- Synthesize Attributes From Frames ---
    // These methods are used to retrieve information
    // from the narrower scope and allow the visitor
    // to compute synthesized attributes.

    pub fn coalesce(&mut self, old: ContextFrame) {
        if let Some(frame) = self.frames.last_mut() {
            frame.coalesce(&old);
        }
    }

    fn expand_ancestors(ancestor: ColumnMeta, old: &ContextFrame) -> Vec<ColumnMeta> {
        let mut result = Vec::new();
        let mut stack = vec![ancestor];
        let mut max_iter = 40;

        while let Some(current) = stack.pop() {
            max_iter -= 1;
            if max_iter <= 0 {
                break;
            }

            let column_ancestors = old
                .column_ancestry
                .get(&current)
                // try to find by name in case of column without origin
                // this can happen when selecting from subquery without alias.
                // An origin that names a CTE carries the CTE's name as
                // defined (references are replaced where they are read),
                // so no folded match is needed here - and one would be
                // wrong: a qualifier kept as written because it names an
                // alias or a real table (orders, o) must not be expanded
                // through a CTE that merely folds to the same key.
                .or_else(|| {
                    if current.origin.is_some() {
                        return None;
                    }
                    old.column_ancestry
                        .iter()
                        .find_map(|(col, anc)| (col.name == current.name).then_some(anc))
                });
            match column_ancestors {
                None => result.push(current),
                Some(ancestors) => {
                    for anc in ancestors {
                        if anc != &current {
                            stack.push(anc.clone());
                        }
                    }
                }
            }
        }

        result
    }

    pub fn collect(&mut self, mut old: ContextFrame) {
        if let Some(frame) = self.frames.last_mut() {
            // Union ancestor sets so a merged frame (such as a parenthesized
            // set-operation arm) does not drop earlier arms' contributions.
            for (column, ancestors) in old.column_ancestry.drain() {
                frame
                    .column_ancestry
                    .entry(column)
                    .and_modify(|existing| existing.extend(ancestors.iter().cloned()))
                    .or_insert(ancestors);
            }
            frame.wildcard_withheld.extend(old.wildcard_withheld);
            frame.dependencies.extend(old.dependencies);
        }
    }

    /// Resolves a finished `Query`'s `WITH` registrations against its body and
    /// enclosing scopes before `body_frame` merges outward. Call with both
    /// `body_frame` and `with_frame` already popped so `self.frames` holds only
    /// enclosing scopes:
    ///
    /// - bare dependencies in `body_frame` that name a CTE in `with_frame` mark
    ///   that CTE used (needed when `is_main` is false and references record
    ///   dependencies instead of marking CTEs used directly);
    /// - used CTEs are resolved transitively through sibling CTEs;
    /// - at the main body, each resolved dependency either marks an enclosing
    ///   CTE used (if written bare and matching one) or becomes a statement
    ///   input; inside an enclosing CTE body it stays on `body_frame` as a
    ///   dependency (preserving bare vs. qualified) so the enclosing CTE
    ///   decides its fate;
    /// - unused CTEs contribute nothing, and `with_frame`'s CTE registrations
    ///   and aliases are dropped with `with_frame`.
    pub fn resolve_cte_scope(
        &mut self,
        mut with_frame: ContextFrame,
        body_frame: &mut ContextFrame,
        recursive: bool,
    ) {
        if with_frame.cte_dependencies.is_empty() {
            return;
        }

        let dialect = self.dialect.as_base();
        let allow_forward = allows_forward_cte_reference(dialect, recursive);

        let own_references: Vec<String> = body_frame
            .dependencies
            .iter()
            .filter_map(|dep| dep.cte_key(dialect))
            .filter(|key| with_frame.cte_dependencies.contains_key(key))
            .collect();
        for key in own_references {
            if let Some(cte) = with_frame.cte_dependencies.get_mut(&key) {
                cte.is_used = true;
            }
        }

        let mut resolved: Vec<TableDependency> = Vec::new();
        let mut resolved_names: HashSet<String> = HashSet::new();
        let mut queue: Vec<String> = with_frame
            .cte_dependencies
            .iter()
            .filter(|(_, cte)| cte.is_used)
            .map(|(key, _)| key.clone())
            .collect();

        while let Some(key) = queue.pop() {
            if !resolved_names.insert(key.clone()) {
                continue;
            }
            if let Some(cte) = with_frame.cte_dependencies.get(&key) {
                for dep in &cte.deps {
                    // Backward sibling references are already expanded in
                    // definition order by `adjust_cte_dependencies`. Follow
                    // forward sibling references only when the active dialect
                    // permits them (see `allows_forward_cte_reference`).
                    if allow_forward {
                        if let Some(dep_key) = dep.cte_key(dialect) {
                            if dep_key != key && with_frame.cte_dependencies.contains_key(&dep_key)
                            {
                                queue.push(dep_key);
                                continue;
                            }
                        }
                    }
                    resolved.push(dep.clone());
                }
            }
        }

        // Drop bare references in `body_frame` that resolved to this WITH's
        // CTEs before inserting `resolved` back, so a real table sharing a
        // non-recursive CTE's name is preserved.
        body_frame.dependencies.retain(|dep| {
            !dep.cte_key(dialect)
                .is_some_and(|k| resolved_names.contains(&k))
        });

        let enclosing_is_main = self.is_main();
        for dep in resolved {
            if enclosing_is_main {
                if let Some(dep_key) = dep.cte_key(self.dialect.as_base()) {
                    if let Some(outer_cte) = self.cte_by_key(&dep_key).cloned() {
                        self.mark_table_as_used(&outer_cte);
                        continue;
                    }
                }
                self.inputs.insert(dep.into_table());
            } else {
                body_frame.dependencies.insert(dep);
            }
        }
    }

    pub fn collect_inputs(&mut self, frame: &ContextFrame) {
        self.inputs
            .extend(frame.dependencies.iter().map(|d| d.table().clone()));
    }

    /// Collects the frame of a CTE body or derived table as the columns of
    /// `from_table`. `names_a_cte` is whether `from_table` is the name of a
    /// CTE: then a column whose ancestor is the same column of `from_table`
    /// (`d.a <- d.a`) refers to that CTE rather than to the body being
    /// collected, and is dropped so it does not replace the CTE's own
    /// lineage for that column. A renamed column (`d.x <- d.a`) is kept.
    pub fn collect_with_table(
        &mut self,
        mut old: ContextFrame,
        from_table: DbTableMeta,
        names_a_cte: bool,
    ) {
        if let Some(frame) = self.frames.last_mut() {
            let old_ancestry = old
                .column_ancestry
                .drain()
                .map(|(mut col, anc)| {
                    col.origin = col.origin.or_else(|| Some(from_table.clone()));
                    (col, anc)
                })
                .collect::<HashMap<ColumnMeta, ColumnAncestors>>();

            for mut col in old.wildcard_withheld {
                col.origin = col.origin.or_else(|| Some(from_table.clone()));
                frame.wildcard_withheld.insert(col);
            }

            let (ancestry, kept_any) =
                Context::drop_self_references(old_ancestry, &from_table, names_a_cte);

            if kept_any {
                // Union per key, as in `collect`: replacing the set
                // would drop ancestors a previous contributor pooled
                // under the same column key.
                for (column, ancestors) in ancestry {
                    frame
                        .column_ancestry
                        .entry(column)
                        .or_default()
                        .extend(ancestors);
                }
            }

            frame.dependencies.extend(old.dependencies);
        }
    }

    /// `old_ancestry` without the self-references `collect_with_table`
    /// describes, and whether any ancestor is left. A column whose only
    /// ancestors were self-references is left out, so the entry it would
    /// have replaced stays.
    fn drop_self_references(
        old_ancestry: HashMap<ColumnMeta, ColumnAncestors>,
        from_table: &DbTableMeta,
        names_a_cte: bool,
    ) -> (HashMap<ColumnMeta, ColumnAncestors>, bool) {
        let mut kept_any = false;
        let mut result = HashMap::new();

        for (column, ancestors) in old_ancestry {
            let had_ancestors = !ancestors.is_empty();
            let kept: ColumnAncestors = ancestors
                .into_iter()
                .filter(|ancestor| {
                    !(names_a_cte
                        && ancestor.origin.as_ref() == Some(from_table)
                        && ancestor.name == column.name)
                })
                .collect();

            kept_any |= !kept.is_empty();
            if had_ancestors && kept.is_empty() {
                continue;
            }
            result.insert(column, kept);
        }

        (result, kept_any)
    }

    /// Resolves the dependencies collected for CTE `cte_name`. `recursive` is
    /// whether the CTE's own name is in scope inside its body: true for
    /// `WITH RECURSIVE`, and in dialects such as Snowflake where any CTE may
    /// refer to itself. Otherwise a reference to that name is the real table.
    /// `always_used` is true for data-modifying CTEs (`INSERT`/`UPDATE`/`DELETE`/
    /// `MERGE`), which execute and consume their inputs even when the outer
    /// query never reads the CTE.
    pub fn adjust_cte_dependencies(&mut self, cte_name: Ident, recursive: bool, always_used: bool) {
        let dialect = self.dialect.as_base();
        let cte_key = ident_key(&cte_name, dialect);
        let Some(frame) = self.frames.last_mut() else {
            return;
        };

        let mut resolved = HashSet::new();

        for dependency in std::mem::take(&mut frame.dependencies) {
            match dependency.cte_key(dialect) {
                // Only references written without a schema or database can name
                // a CTE; `raw.orders` and `public.orders` stay real tables.
                None => {
                    resolved.insert(dependency);
                }
                Some(dep_key) => {
                    // Earlier sibling CTEs in the same WITH clause resolve
                    // transitively here; nested WITH clauses inside the CTE
                    // body were already resolved when their own `Query` exited.
                    if let Some(cte) = frame.cte_dependencies.get(&dep_key) {
                        resolved.extend(cte.deps.iter().cloned());
                    } else if dep_key != cte_key || !recursive {
                        resolved.insert(dependency);
                    }
                }
            }
        }

        frame.recursive_cte = None;
        frame.cte_dependencies.insert(
            cte_key,
            CteDependency {
                name: cte_name,
                is_used: always_used,
                deps: resolved,
                columns: Rc::new(HashMap::new()),
                output_names: Rc::new(None),
            },
        );
    }

    /// Merges only the table dependencies of a popped frame, discarding its
    /// column ancestry and local aliases.
    pub fn collect_dependencies(&mut self, old: ContextFrame) {
        if let Some(frame) = self.frames.last_mut() {
            frame.dependencies.extend(old.dependencies);
        }
    }

    /// Records the output columns of CTE `cte_name`, declared in the
    /// current frame, with the ancestors its body resolved each one to, and
    /// their names in projection order where that order is known.
    pub fn set_cte_columns(
        &mut self,
        cte_name: &Ident,
        columns: HashMap<String, ColumnAncestors>,
        output_names: Option<Vec<Option<String>>>,
    ) {
        let key = ident_key(cte_name, self.dialect.as_base());
        if let Some(cte) = self
            .frames
            .last_mut()
            .and_then(|frame| frame.cte_dependencies.get_mut(&key))
        {
            cte.columns = Rc::new(columns);
            cte.output_names = Rc::new(output_names);
        }
    }

    /// Offers the output columns of the CTE referenced by `reference` to
    /// the current frame, so that a wildcard over it can expand them as it
    /// expands a derived table's. Only a reference written without a schema
    /// or database can name a CTE, and the lookup follows the dialect's
    /// identifier folding (see [`Context::cte_named_by`]), so `orders`
    /// offers CTE `Orders`' columns in Snowflake while a qualified
    /// `schema.d` never names CTE `d`.
    ///
    /// The columns are stamped with the CTE's name as defined, and with
    /// the alias when one is given. The alias is what a qualifier such
    /// as `x.*` matches, while column ancestors are resolved back through the
    /// alias to the CTE's name, so both must find the columns.
    ///
    /// A column list at the reference (`FROM d AS x(p, q)`) renames the
    /// columns by position. When the CTE's column order is not known, no
    /// columns are offered, since the names it would report are not the
    /// names the query outputs.
    pub fn add_cte_columns(
        &mut self,
        reference: &[Ident],
        alias: Option<&Ident>,
        alias_columns: &[TableAliasColumnDef],
    ) {
        let [reference] = reference else {
            return;
        };
        let key = ident_key(reference, self.dialect.as_base());
        // The offered columns are gathered by reference first: stamping
        // them into the frame below needs `&mut self`, and only the
        // ancestor sets are copied (they are extended per origin) - the
        // dependency itself is not cloned just to read its columns.
        let mut offered: Vec<(String, ColumnAncestors)> = Vec::new();
        let mut origins: Vec<DbTableMeta> = Vec::new();
        {
            // Resolve the name the way `cte_named_by` does, frame by
            // frame from the innermost out: a recursive CTE whose body
            // is being visited shadows any outer CTE of the same name,
            // and so does a sibling this `WITH` clause has yet to
            // define when forward references are allowed. In both
            // cases the reference names a CTE whose columns are not
            // recorded yet, so offer nothing rather than an outer
            // CTE's columns; explicit references still resolve through
            // the `WITH` frame once the CTE is recorded.
            let mut found = None;
            for frame in self.frames.iter().rev() {
                if frame
                    .recursive_cte
                    .as_ref()
                    .is_some_and(|(recursive_key, _)| recursive_key == &key)
                {
                    return;
                }
                if let Some(cte) = frame.cte_dependencies.get(&key) {
                    found = Some(cte);
                    break;
                }
                if frame.forward_cte_names.contains(&key) {
                    return;
                }
            }
            let Some(cte) = found else {
                return;
            };
            origins.push(self.table_meta(vec![cte.name.clone()]));
            if let Some(alias) = alias {
                origins.push(self.table_meta(vec![alias.clone()]));
            }
            if alias_columns.is_empty() {
                offered.extend(
                    cte.columns
                        .iter()
                        .map(|(name, ancestors)| (name.clone(), ancestors.clone())),
                );
            } else {
                let Some(order) = cte.output_names.as_deref() else {
                    return;
                };
                // The recorded columns are keyed by name alone, so the
                // same two shapes the definition side refuses are
                // unsound here too: a name covering several positions in
                // the list's range has a single pooled entry that cannot
                // be split between the aliases, and a real output column
                // named like a generated one (`_0`, `_1`, ...) pools with
                // an unaliased expression's entry when the body has an
                // unnamed position. Offer nothing in those shapes.
                let mut positions_by_name: HashMap<&str, usize> = HashMap::new();
                for name in order.iter().take(alias_columns.len()).flatten() {
                    *positions_by_name.entry(name.as_str()).or_default() += 1;
                }
                let range = order.len().min(alias_columns.len());
                let generated_name = |name: &Option<String>| matches!(name, Some(name) if generated_column_index(name).is_some());
                if positions_by_name.values().any(|positions| *positions > 1)
                    || ((order[..range].iter().any(generated_name)
                        && order.iter().any(|name| name.is_none()))
                        || (order[..range].iter().any(|name| name.is_none())
                            && order.iter().any(generated_name)))
                {
                    return;
                }
                // Positions the list renames, and the names it renames
                // them to; a name an earlier position already consumed
                // contributes nothing the second time.
                let mut renamed: HashMap<String, ColumnAncestors> = HashMap::new();
                let mut consumed: HashSet<&str> = HashSet::new();
                for (position, alias) in alias_columns.iter().enumerate() {
                    if let Some(Some(name)) = order.get(position) {
                        if consumed.insert(name.as_str()) {
                            if let Some(ancestors) = cte.columns.get(name) {
                                renamed
                                    .entry(alias.name.value.clone())
                                    .or_default()
                                    .extend(ancestors.iter().cloned());
                            }
                        }
                    }
                }
                // A position whose projection is an unaliased expression
                // is recorded under a generated name (`_0`, `_1`, ...)
                // rather than an output name, so the loop above cannot
                // bind it. The recorded columns are
                // keyed by name alone, so the candidates are exactly the
                // unconsumed keys that are not output names. Generated
                // entries are registered in projection order, so when
                // every candidate is generated and their count equals
                // the number of unnamed positions in the list's range -
                // which also rules out a lineage-less position, like a
                // constant, shifting the alignment - they correspond to
                // those positions in order and rename the same way; a
                // lone candidate for a lone unnamed position binds by
                // elimination whatever its key. When the candidates are
                // fewer than the unnamed positions and no unnamed
                // position lies beyond the list's range, every candidate
                // belongs to a renamed position but cannot be attributed
                // to one, so it is consumed without being offered rather
                // than reported under a name the query does not output.
                let unnamed_positions: Vec<usize> = (0..alias_columns.len())
                    .filter(|&position| matches!(order.get(position), Some(None)))
                    .collect();
                if !unnamed_positions.is_empty() {
                    let known_names: HashSet<&str> =
                        order.iter().flatten().map(String::as_str).collect();
                    let mut candidates: Vec<&String> = cte
                        .columns
                        .keys()
                        .filter(|name| {
                            !consumed.contains(name.as_str())
                                && !known_names.contains(name.as_str())
                        })
                        .collect();
                    if candidates.len() == unnamed_positions.len()
                        && candidates
                            .iter()
                            .all(|name| generated_column_index(name).is_some())
                    {
                        candidates.sort_by_key(|name| generated_column_index(name));
                        for (name, position) in candidates.into_iter().zip(&unnamed_positions) {
                            consumed.insert(name.as_str());
                            if let Some(ancestors) = cte.columns.get(name) {
                                renamed
                                    .entry(alias_columns[*position].name.value.clone())
                                    .or_default()
                                    .extend(ancestors.iter().cloned());
                            }
                        }
                    } else if candidates.len() == 1 && unnamed_positions.len() == 1 {
                        let name = candidates[0];
                        consumed.insert(name.as_str());
                        if let Some(ancestors) = cte.columns.get(name) {
                            renamed
                                .entry(alias_columns[unnamed_positions[0]].name.value.clone())
                                .or_default()
                                .extend(ancestors.iter().cloned());
                        }
                    } else if candidates.len() < unnamed_positions.len()
                        && !order
                            .iter()
                            .skip(alias_columns.len())
                            .any(|name| name.is_none())
                    {
                        for name in candidates {
                            consumed.insert(name.as_str());
                        }
                    }
                }
                for (name, ancestors) in cte.columns.iter() {
                    if !consumed.contains(name.as_str()) {
                        offered.push((name.clone(), ancestors.clone()));
                    }
                }
                offered.extend(renamed);
            }
        }
        // Leave out a column's reference to itself: a CTE named like the
        // table it reads records `id <- orders.id`, and offering it would
        // make the explicit reference resolve to itself and vanish. Skip
        // the column if nothing else remains, and likewise a column whose
        // ancestors do not point at a table the statement reads.
        let cte_origins = origins.clone();
        let offered: Vec<(String, ColumnAncestors)> = offered
            .into_iter()
            .filter_map(|(name, ancestors)| {
                let kept: ColumnAncestors = ancestors
                    .into_iter()
                    .filter(|ancestor| {
                        !(ancestor.name == name
                            && ancestor
                                .origin
                                .as_ref()
                                .is_some_and(|origin| cte_origins.contains(origin)))
                            && self.ancestor_is_read(ancestor)
                    })
                    .collect();
                (!kept.is_empty()).then_some((name, kept))
            })
            .collect();
        if let Some(frame) = self.frames.last_mut() {
            for (name, ancestors) in offered {
                for origin in &origins {
                    frame
                        .column_ancestry
                        .entry(ColumnMeta::new(name.clone(), Some(origin.clone())))
                        .or_default()
                        .extend(ancestors.iter().cloned());
                }
            }
        }
    }

    pub fn collect_aliases(&mut self, old: &ContextFrame) {
        if let Some(frame) = self.frames.last_mut() {
            frame.dependencies.extend(old.dependencies.iter().cloned());
            for (alias, t) in old.aliases.tables() {
                frame.aliases.add_table_alias(t.clone(), alias.clone());
            }
        }
    }

    // --- Accessors ---
    // For accessors returning a reference, we generally assume
    // that there is at least one frame on the frame stack
    // and we panic otherwise. This should always hold true,
    // as Context keeps a global frame by default.

    pub fn mut_columns(&mut self) -> &mut HashMap<ColumnMeta, ColumnAncestors> {
        let frame = self.frames.last_mut().unwrap();
        &mut frame.column_ancestry
    }

    pub fn table_context(&self) -> &Option<DbTableMeta> {
        let frame = self.frames.last().unwrap();
        &frame.table
    }

    pub fn column_context(&self) -> &Option<ColumnMeta> {
        let frame = self.frames.last().unwrap();
        &frame.column
    }

    pub fn dialect(&self) -> &dyn CanonicalDialect {
        self.dialect
    }

    // --- Utils ---

    fn next_unnamed_column(&mut self) -> String {
        let out = format!("_{}", self.column_id);
        self.column_id += 1;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coalesce_columns() {
        // We test the following ancestry structure
        // t2.x  t1.y    t1.b
        //   \   /         |
        //    \ /          |
        //     x           b    (selected from "table")
        //     |          /|
        //     |        /  |
        //     |      /    |
        //     |    /      |
        //     |  /        |
        //     |/          |
        //     c           d

        let mut context = Context::default();

        // frame #1
        context.push_frame();
        context.add_column_ancestors(
            ColumnMeta::new("c".to_string(), None),
            vec![
                ColumnMeta::new(
                    "a".to_string(),
                    Some(DbTableMeta::new_default_dialect("table".to_string())),
                ),
                ColumnMeta::new(
                    "b".to_string(),
                    Some(DbTableMeta::new_default_dialect("table".to_string())),
                ),
            ],
        );
        context.add_column_ancestors(
            ColumnMeta::new("d".to_string(), None),
            vec![ColumnMeta::new(
                "b".to_string(),
                Some(DbTableMeta::new_default_dialect("table".to_string())),
            )],
        );

        // frame #2
        context.push_frame();
        context.add_column_ancestors(
            ColumnMeta::new(
                "a".to_string(),
                Some(DbTableMeta::new_default_dialect("table".to_string())),
            ),
            vec![
                ColumnMeta::new(
                    "x".to_string(),
                    Some(DbTableMeta::new_default_dialect("t2".to_string())),
                ),
                ColumnMeta::new(
                    "y".to_string(),
                    Some(DbTableMeta::new_default_dialect("t1".to_string())),
                ),
            ],
        );
        context.add_column_ancestors(
            ColumnMeta::new(
                "b".to_string(),
                Some(DbTableMeta::new_default_dialect("table".to_string())),
            ),
            vec![ColumnMeta::new(
                "b".to_string(),
                Some(DbTableMeta::new_default_dialect("t1".to_string())),
            )],
        );

        // Coalesce ancestry from frame #2
        let old_frame = context.pop_frame().unwrap();
        context.coalesce(old_frame);

        let mut ancestry = Vec::from_iter(context.frames.last().unwrap().column_ancestry.iter());
        ancestry.sort_by(|a, b| a.0.cmp(b.0));
        assert_eq!(
            ancestry,
            vec![
                (
                    &ColumnMeta::new("c".to_string(), None),
                    &HashSet::from([
                        ColumnMeta::new(
                            "x".to_string(),
                            Some(DbTableMeta::new_default_dialect("t2".to_string())),
                        ),
                        ColumnMeta::new(
                            "y".to_string(),
                            Some(DbTableMeta::new_default_dialect("t1".to_string())),
                        ),
                        ColumnMeta::new(
                            "b".to_string(),
                            Some(DbTableMeta::new_default_dialect("t1".to_string())),
                        ),
                    ])
                ),
                (
                    &ColumnMeta::new("d".to_string(), None),
                    &HashSet::from([ColumnMeta::new(
                        "b".to_string(),
                        Some(DbTableMeta::new_default_dialect("t1".to_string())),
                    ),])
                ),
            ]
        );
    }

    #[test]
    fn test_collect_with_table() {
        let mut context = Context::default();

        // frame #1
        context.push_frame();
        context.add_column_ancestors(
            ColumnMeta::new("c".to_string(), None),
            vec![ColumnMeta::new(
                "a".to_string(),
                Some(DbTableMeta::new_default_dialect("table".to_string())),
            )],
        );
        context.add_column_ancestors(
            ColumnMeta::new("d".to_string(), None),
            vec![ColumnMeta::new(
                "b".to_string(),
                Some(DbTableMeta::new_default_dialect("table".to_string())),
            )],
        );

        let frame = context.pop_frame().unwrap();
        context.collect_with_table(
            frame,
            DbTableMeta::new_default_dialect("alias".to_string()),
            false,
        );

        let mut ancestry = Vec::from_iter(context.frames.last().unwrap().column_ancestry.iter());
        ancestry.sort_by(|a, b| a.0.cmp(b.0));
        assert_eq!(
            ancestry,
            vec![
                (
                    &ColumnMeta::new(
                        "c".to_string(),
                        Some(DbTableMeta::new_default_dialect("alias".to_string())),
                    ),
                    &HashSet::from([ColumnMeta::new(
                        "a".to_string(),
                        Some(DbTableMeta::new_default_dialect("table".to_string())),
                    ),])
                ),
                (
                    &ColumnMeta::new(
                        "d".to_string(),
                        Some(DbTableMeta::new_default_dialect("alias".to_string())),
                    ),
                    &HashSet::from([ColumnMeta::new(
                        "b".to_string(),
                        Some(DbTableMeta::new_default_dialect("table".to_string())),
                    ),])
                ),
            ]
        );
    }
}
