// Copyright 2018-2026 contributors to the OpenLineage project
// SPDX-License-Identifier: Apache-2.0

use crate::dialect::fold_ident;
use crate::lineage::DbTableMeta;

use sqlparser::dialect::Dialect;
use std::collections::HashMap;

fn bare_alias_key(name: &DbTableMeta, dialect: &dyn Dialect) -> Option<String> {
    if name.database.is_some() || name.schema.is_some() {
        return None;
    }
    let quoted = name
        .quote_style
        .as_ref()
        .and_then(|style| style.name)
        .is_some();
    Some(fold_ident(&name.name, quoted, dialect))
}

#[derive(Debug)]
pub struct AliasTable {
    table_aliases: HashMap<String, DbTableMeta>,
}

impl AliasTable {
    pub fn new() -> Self {
        AliasTable {
            table_aliases: HashMap::new(),
        }
    }

    pub fn add_table_alias(&mut self, table: DbTableMeta, alias_key: String) {
        self.table_aliases.insert(alias_key, table);
    }

    pub fn get_table_from_alias(&self, alias_key: &str) -> Option<&DbTableMeta> {
        self.table_aliases.get(alias_key)
    }

    pub fn resolve_table<'a>(
        &'a self,
        name: &'a DbTableMeta,
        dialect: &dyn Dialect,
    ) -> &'a DbTableMeta {
        let mut max_iter = 20; // does anyone need more than 20 aliases?
        let mut current = name;
        while let Some(key) = bare_alias_key(current, dialect) {
            let Some(next) = self.get_table_from_alias(&key) else {
                break;
            };
            if next == current {
                return current;
            }
            current = next;
            max_iter -= 1;
            if max_iter <= 0 {
                return current;
            }
        }
        current
    }

    pub fn resolve_alias<'a>(
        &'a self,
        alias_key: &str,
        dialect: &dyn Dialect,
    ) -> Option<&'a DbTableMeta> {
        self.get_table_from_alias(alias_key)
            .map(|target| self.resolve_table(target, dialect))
    }

    pub fn tables(&self) -> &HashMap<String, DbTableMeta> {
        &self.table_aliases
    }
}
