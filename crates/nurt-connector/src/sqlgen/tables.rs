//! Destination tables, the staging table beside each, generation tables, and changing their
//! columns.

mod width;

use sha2::{Digest as _, Sha256};

use super::{Column, Owned, SqlDialect, SqlPlanner, Statement};
use crate::codes;
use crate::destination::{TableChange, TableRef};
use crate::error::{ConnectorError, Result};
use crate::id::GenerationId;
use crate::types::{Field, LogicalType};
use crate::{RESERVED_PREFIX, in_quotes};

/// The columns a staging table has before the table's own: who staged each row, at which epoch,
/// in which segment, and for which generation (null for the table itself).
pub const STAGING_COLUMNS: [&str; 4] = [
    "_nurt_pipeline",
    "_nurt_epoch",
    "_nurt_segment",
    "_nurt_generation",
];

/// The prefix of a derived name cut to the dialect's identifiers, which no other name the
/// planner makes begins with: [`RESERVED_PREFIX`], as every table `sqlgen` keeps begins.
const FITTED_PREFIX: &str = "_nurt_fit_";

impl<D: SqlDialect> SqlPlanner<D> {
    /// The staging table of the table `name`.
    pub fn staging_table(&self, name: &str) -> String {
        self.fitted(format!("{RESERVED_PREFIX}staging__{name}"))
    }

    /// The table holding `generation` of the table `name` until it is swapped in.
    pub fn generation_table(&self, name: &str, generation: GenerationId) -> String {
        self.fitted(format!("{RESERVED_PREFIX}generation_{generation}__{name}"))
    }

    /// The name of the index of the staging table `staging` by the epoch and segment its rows
    /// were staged in.
    pub fn staged_index_name(&self, staging: &str) -> String {
        self.fitted(format!("{RESERVED_PREFIX}segment__{staging}"))
    }

    /// The statement indexing the staging of `table`, which `owned` names, by the epoch and
    /// segment its rows were staged in where `table` has no merge key, and dropping that index
    /// where it has one.
    ///
    /// It runs where the table's rows are staged, so the index stands while the table's table
    /// writer appends: an append commit finds its own rows by it. A staging has one owner, so the
    /// pipeline does not tell its rows apart, and the epoch does, since segment ids restart every
    /// attempt. A keyed commit scans its staging and finds each key's rows by its key index, a
    /// lookup this index would take.
    pub fn staged_index(&self, owned: &Owned<'_>, table: &TableRef) -> Result<Statement> {
        owned.is(&table.name)?;
        let staging = self.staging_table(&table.name);
        let (name, indexed) = (
            self.quote(&self.staged_index_name(&staging)),
            self.quote(&staging),
        );
        let sql = match table.merge {
            None => {
                let [_, epoch, segment, _] = STAGING_COLUMNS.map(|column| self.quote(column));
                self.dialect
                    .create_index(&name, &indexed, &format!("{epoch}, {segment}"))
            }
            Some(_) => self.dialect.drop_index(&name, &indexed),
        };
        Ok(Statement {
            sql,
            params: Vec::new(),
        })
    }

    /// `derived`, a name derived from a table's, within the dialect's longest identifier: one too
    /// long becomes the reserved prefix of cut names and the SHA-256 of the whole, in base 32.
    ///
    /// No name the planner derives uncut and no catalog table begins with that prefix, so a cut
    /// name meets only another cut name, and only where two names share their SHA-256.
    pub(super) fn fitted(&self, derived: String) -> String {
        match self.dialect.max_identifier() {
            Some(max) if derived.len() > max => {
                format!(
                    "{FITTED_PREFIX}{}",
                    base32(&Sha256::digest(derived.as_bytes()))
                )
            }
            _ => derived,
        }
    }

    /// Refuses `table` where a table of `owned`, the tables pipelines own, or of `generations`,
    /// every generation table with its base, would share one of the tables or indexes derived
    /// from its name: its staging, its staging's index, tombstones, root index and key indexes,
    /// and for a generation its generation table with that table's indexes.
    ///
    /// Two such tables would publish each other's rows, so the clash is a `Config` error, coded
    /// `table_name_clash`, which renaming either table resolves.
    pub fn distinct(
        &self,
        table: &TableRef,
        owned: &[String],
        generations: &[(String, String)],
    ) -> Result<()> {
        let name = &*table.name;
        let indexed = |data: String| {
            [
                self.key_index_name(&data),
                self.root_index_name(&data),
                data,
            ]
        };
        let derived = |table: &str| {
            let (staging, tombstones) = (self.staging_table(table), self.tombstone_table(table));
            let mut names = vec![
                self.key_index_name(table),
                self.root_index_name(table),
                self.staged_index_name(&staging),
            ];
            names.extend(
                [indexed(staging), indexed(tombstones)]
                    .into_iter()
                    .flatten(),
            );
            names
        };
        let folded = |names: Vec<String>| -> Vec<String> {
            names.iter().map(|name| self.dialect.folds(name)).collect()
        };
        let mut own = derived(name);
        if table.generation.is_some() {
            own.extend(indexed(self.target(table)));
        }
        let own = folded(own);
        let tables = owned
            .iter()
            .filter(|other| other.as_str() != name)
            .map(|other| (other, folded(derived(other))));
        let filling = generations
            .iter()
            .filter(|(_, base)| base != name)
            .map(|(generation, base)| (base, folded(indexed(generation.clone()).to_vec())));
        let clash = tables
            .chain(filling)
            .find(|(_, names)| names.iter().any(|derived| own.contains(derived)));
        match clash {
            Some((other, _)) => Err(ConnectorError::config(format!(
                "tables {name} and {other} would share the tables derived from their names, which \
                 the destination cuts to its longest identifier"
            ))
            .with_code(codes::TABLE_NAME_CLASH)),
            None => Ok(()),
        }
    }

    /// The table rows for `table` are published into: its generation's table, or itself.
    pub fn target(&self, table: &TableRef) -> String {
        match table.generation {
            Some(generation) => self.generation_table(&table.name, generation),
            None => table.name.to_string(),
        }
    }

    /// The statements creating and registering the generation table `table`, which `owned` names,
    /// writes with the columns of its base table, given the columns the generation's table and
    /// the base have now, empty where a table is missing, read in the plan's own transaction;
    /// nothing, no registration either, where the generation's table stands or the base is
    /// missing.
    pub fn generation(
        &self,
        owned: &Owned<'_>,
        table: &TableRef,
        [target, base]: [&[Column]; 2],
    ) -> Result<Vec<Statement>> {
        owned.is(&table.name)?;
        if table.generation.is_none() || !target.is_empty() || base.is_empty() {
            return Ok(Vec::new());
        }
        let name = self.target(table);
        let columns = base
            .iter()
            .map(|column| {
                let declared = self.rendered(&table.name, column)?;
                Ok(format!("{} {declared}", self.quote(&column.name)))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut plan = self.create(&name, columns.into_iter());
        plan.extend(self.register(owned, table)?);
        Ok(plan)
    }

    /// The statements applying `change` to the table `owned` names, given the columns its target,
    /// staging and tombstones tables have now, empty where a table is missing.
    ///
    /// A create writes the owner record where `owned` claims the table, creates the table and its
    /// staging, and registers the table at its path, in that order.
    ///
    /// A widen applies to each of them that has the column: a change stream's tombstones hold
    /// its key.
    ///
    /// A column the change declares at a type the existing column does not hold is a `Data` error
    /// coded `schema_conflict`, and so is a widen the dialect cannot apply; one named as a
    /// staging column is a `Config` error coded `column_name_reserved`; a create or an added
    /// column that would leave the table's staging wider than the dialect's tables hold is a
    /// `Data` error coded `limit_exceeded` ([`SqlDialect::max_table_columns`]). Nothing is
    /// planned then. A change the tables already reflect plans nothing.
    pub fn change(
        &self,
        owned: &Owned<'_>,
        change: &TableChange,
        [target, staging, tombstones]: [&[Column]; 3],
    ) -> Result<Vec<Statement>> {
        let table = change.table();
        if !matches!(change, TableChange::Create { .. }) {
            owned.is(&table.name)?;
        }
        let names = [
            self.target(table),
            self.staging_table(&table.name),
            self.tombstone_table(&table.name),
        ];
        match change {
            TableChange::Create { schema, .. } => {
                let fields: Vec<&Field> = schema.fields().iter().collect();
                let tables = self.fields([&names[0], &names[1]], [target, staging], &fields)?;
                self.fits(table, [target, staging], &fields)?;
                self.created(owned, table, tables)
            }
            TableChange::AddColumn { field, .. } => {
                if target.is_empty() {
                    return Err(ConnectorError::data(format!(
                        "table {} does not exist",
                        names[0]
                    )));
                }
                let plan = self.fields([&names[0], &names[1]], [target, staging], &[field])?;
                self.fits(table, [target, staging], &[field])?;
                Ok(plan)
            }
            TableChange::Widen { column, to, .. } => {
                if !target
                    .iter()
                    .any(|existing| existing.name == column.as_ref())
                {
                    return Err(ConnectorError::data(format!(
                        "table {} has no column {column}",
                        names[0]
                    )));
                }
                let declared = self.declared(&names[0], column, to)?;
                let mut plan = Vec::new();
                // A change stream's tombstones hold the key, so they widen with it.
                for (name, columns) in names.iter().zip([target, staging, tombstones]) {
                    let Some(existing) = columns.iter().find(|existing| existing.name == **column)
                    else {
                        continue;
                    };
                    if self.dialect.holds(&existing.declared, to) {
                        continue;
                    }
                    let (table, widened) = (self.quote(name), self.quote(column));
                    let Some(sql) = self.dialect.widen(&table, &widened, &declared) else {
                        return Err(conflict(name, existing, to));
                    };
                    plan.push(Statement {
                        sql,
                        params: Vec::new(),
                    });
                }
                Ok(plan)
            }
        }
    }

    /// The plan creating `table`, which `owned` names: its owner record where `owned` claims it,
    /// then `tables`, the statements creating its tables, then its registration.
    ///
    /// They are one plan, for one transaction: no owner record stands for a table that was not
    /// created.
    fn created(
        &self,
        owned: &Owned<'_>,
        table: &TableRef,
        tables: Vec<Statement>,
    ) -> Result<Vec<Statement>> {
        owned.names(&table.name)?;
        let mut plan = if owned.claims() {
            self.claim(owned.pipeline(), owned.name())
        } else {
            Vec::new()
        };
        plan.extend(tables);
        plan.extend(self.register(owned, table)?);
        Ok(plan)
    }

    /// Refuses a column of `names` that takes the name of a staging column, compared as the
    /// database compares names, as a `Config` error coded `column_name_reserved`.
    ///
    /// A staging would hold the two as one, and publish the staging column's value as the
    /// column's.
    pub(super) fn unreserved<'a>(&self, names: impl IntoIterator<Item = &'a str>) -> Result<()> {
        let reserved = STAGING_COLUMNS.map(|column| self.dialect.folds(column));
        for name in names {
            if reserved.contains(&self.dialect.folds(name)) {
                return Err(ConnectorError::config(format!(
                    "column {name}: the name of a column the destination keeps beside a table's own"
                ))
                .with_code(codes::COLUMN_NAME_RESERVED));
            }
        }
        Ok(())
    }

    /// Creates the tables of `names` that are missing with `fields`, and adds the fields an
    /// existing one lacks; a field named as a staging column is refused.
    fn fields(
        &self,
        [target_name, staging_name]: [&String; 2],
        [target, staging]: [&[Column]; 2],
        fields: &[&Field],
    ) -> Result<Vec<Statement>> {
        self.unreserved(fields.iter().map(|field| field.name()))?;
        let declared = fields
            .iter()
            .map(|field| {
                let declared = self.declared(target_name, field.name(), field.logical_type())?;
                Ok((field.name(), declared))
            })
            .collect::<Result<Vec<_>>>()?;
        for (name, columns) in [(target_name, target), (staging_name, staging)] {
            for field in fields {
                if let Some(existing) = columns.iter().find(|column| column.name == field.name())
                    && !self.dialect.holds(&existing.declared, field.logical_type())
                {
                    return Err(conflict(name, existing, field.logical_type()));
                }
            }
        }
        let mut plan = Vec::new();
        if target.is_empty() {
            plan.extend(self.create_target(target_name, fields, &declared));
        } else {
            plan.extend(self.add_missing(target_name, target, &declared));
        }
        if staging.is_empty() {
            plan.extend(self.create_staging([target_name, staging_name], target, &declared)?);
        } else {
            plan.extend(self.add_missing(staging_name, staging, &declared));
        }
        Ok(plan)
    }

    /// Creates the table `name` with `fields`, declared as `declared`.
    fn create_target(
        &self,
        name: &str,
        fields: &[&Field],
        declared: &[(&str, String)],
    ) -> Vec<Statement> {
        let columns = fields
            .iter()
            .zip(declared)
            .map(|(field, (column, declared))| {
                let null = if field.is_nullable() { "" } else { " NOT NULL" };
                format!("{} {declared}{null}", self.quote(column))
            });
        self.create(name, columns)
    }

    /// Creates the staging table `name` of the table `target_name` with the staging columns, the
    /// columns `target` has and `declared`, all nullable.
    fn create_staging(
        &self,
        [target_name, name]: [&String; 2],
        target: &[Column],
        declared: &[(&str, String)],
    ) -> Result<Vec<Statement>> {
        let mut columns: Vec<(&str, String)> = Vec::new();
        for column in target {
            if !declared.iter().any(|(field, _)| *field == column.name) {
                columns.push((&column.name, self.rendered(target_name, column)?));
            }
        }
        columns.extend(
            declared
                .iter()
                .map(|(column, declared)| (*column, declared.clone())),
        );
        let [pipeline, epoch, segment, generation] = STAGING_COLUMNS.map(|c| self.quote(c));
        let staging = [
            format!("{pipeline} {} NOT NULL", self.text),
            format!("{epoch} {} NOT NULL", self.integer),
            format!("{segment} {} NOT NULL", self.integer),
            format!("{generation} {}", self.integer),
        ];
        let data = columns
            .iter()
            .map(|(column, declared)| format!("{} {declared}", self.quote(column)));
        Ok(self.create(name, staging.into_iter().chain(data)))
    }

    /// The type `column` of the table `table` is declared with, as the dialect renders it.
    ///
    /// What the database reports is never written into a statement: a type the dialect does not
    /// declare columns with is a `Data` error coded `schema_conflict`.
    pub(super) fn rendered(&self, table: &str, column: &Column) -> Result<String, ConnectorError> {
        self.dialect.declares(&column.declared).ok_or_else(|| {
            ConnectorError::data(format!(
                "table {table} has column {} of a type the destination does not declare",
                column.name
            ))
            .with_code(codes::SCHEMA_CONFLICT)
        })
    }

    /// The plan creating the table `name` with `columns`, then giving it the identity the dialect
    /// gives the tables the planner creates; planned only where the table is missing.
    pub(super) fn create(
        &self,
        name: &str,
        columns: impl Iterator<Item = String>,
    ) -> Vec<Statement> {
        let quoted = self.quote(name);
        let create = Statement {
            sql: format!(
                "CREATE TABLE IF NOT EXISTS {quoted} ({})",
                columns.collect::<Vec<_>>().join(", ")
            ),
            params: Vec::new(),
        };
        std::iter::once(create)
            .chain(self.identifying(&quoted))
            .collect()
    }

    /// Adds each of `declared` that `columns` lacks to the table `name`, as nullable.
    fn add_missing(
        &self,
        name: &str,
        columns: &[Column],
        declared: &[(&str, String)],
    ) -> Vec<Statement> {
        declared
            .iter()
            .filter(|(field, _)| !columns.iter().any(|column| column.name == *field))
            .map(|(field, declared)| Statement {
                sql: format!(
                    "ALTER TABLE {} ADD COLUMN {} {declared}",
                    self.quote(name),
                    self.quote(field)
                ),
                params: Vec::new(),
            })
            .collect()
    }

    /// The type the column `column` of the table `table` is declared with, of `logical`; the
    /// engine lowers every column to a type the destination stores, so any other is refused as
    /// `Unsupported`, naming the table and the column as a refusal of a value does.
    fn declared(
        &self,
        table: &str,
        column: &str,
        logical: &LogicalType,
    ) -> Result<String, ConnectorError> {
        self.dialect.column_type(logical).ok_or_else(|| {
            ConnectorError::unsupported(format!("the destination does not store {logical:?}"))
                .context(format_args!("column {}", in_quotes(column)))
                .with_subject(format_args!("table {}", in_quotes(table)))
        })
    }
}

/// The error for `existing`, a column of the table `table`, not holding `logical`.
fn conflict(table: &str, existing: &Column, logical: &LogicalType) -> ConnectorError {
    ConnectorError::data(format!(
        "table {table} already has column {} as {}, which does not hold {logical:?}",
        existing.name, existing.declared
    ))
    .with_code(codes::SCHEMA_CONFLICT)
}

/// `bytes` in base 32, lower case, without padding: every character one any database keeps in an
/// identifier, alike in every case.
fn base32(bytes: &[u8]) -> String {
    let digit = |bits: u32| match u8::try_from(bits & 31).unwrap_or_default() {
        letter @ 0..26 => char::from(b'a' + letter),
        number => char::from(b'2' + (number - 26)),
    };
    let mut text = String::with_capacity(bytes.len() * 8 / 5 + 1);
    let (mut held, mut bits) = (0_u32, 0_u32);
    for byte in bytes {
        held = (held << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            text.push(digit(held >> bits));
        }
    }
    if bits > 0 {
        text.push(digit(held << (5 - bits)));
    }
    text
}

#[cfg(test)]
mod tests;
