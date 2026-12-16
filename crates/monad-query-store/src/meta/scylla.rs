// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use futures::stream::{self, StreamExt};
use monad_query_types::{
    store::meta::{
        column::{Cell, CellType, CellValue, ColumnDef, RowCells},
        table::{MetaTableDef, MetaTableId},
        MetaKey, MetaRow, MetaScanOrder, MetaStore,
    },
    QueryError, QueryResult,
};
use scylla::{
    client::{session::Session, session_builder::SessionBuilder},
    value::CqlValue,
};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct ScyllaMetaStoreConfig {
    pub nodes: Box<[String]>,
    pub keyspace: String,
    #[serde(default = "default_max_concurrent_writes")]
    pub max_concurrent_writes: usize,
}

fn default_max_concurrent_writes() -> usize {
    256
}

impl ScyllaMetaStoreConfig {
    pub fn new(
        nodes: impl IntoIterator<Item = impl Into<String>>,
        keyspace: impl Into<String>,
    ) -> Self {
        Self {
            nodes: nodes.into_iter().map(Into::into).collect(),
            keyspace: keyspace.into(),
            max_concurrent_writes: default_max_concurrent_writes(),
        }
    }
}

#[derive(Clone)]
pub struct ScyllaMetaStore {
    session: Arc<Session>,
    keyspace: String,
    definitions: Arc<RwLock<HashMap<MetaTableId, MetaTableDef>>>,
    max_concurrent_writes: usize,
    create_missing_tables: bool,
}

impl ScyllaMetaStore {
    pub async fn new(
        config: ScyllaMetaStoreConfig,
        create_missing_tables: bool,
    ) -> QueryResult<Self> {
        let ScyllaMetaStoreConfig {
            nodes,
            keyspace,
            max_concurrent_writes,
        } = config;

        if nodes.is_empty() {
            return Err(QueryError::InvalidRequest(
                "Scylla metadata store needs a node",
            ));
        }

        let session = SessionBuilder::new()
            .known_nodes(nodes.iter())
            .use_keyspace(keyspace.clone(), true)
            .build()
            .await
            .map_err(error("connect"))?;

        Ok(Self::new_with_session(
            session,
            keyspace,
            max_concurrent_writes,
            create_missing_tables,
        ))
    }

    pub fn new_with_session(
        session: Session,
        keyspace: impl Into<String>,
        max_concurrent_writes: usize,
        create_missing_tables: bool,
    ) -> Self {
        Self {
            session: Arc::new(session),
            keyspace: keyspace.into(),
            definitions: Arc::default(),
            max_concurrent_writes: max_concurrent_writes.max(1),
            create_missing_tables,
        }
    }

    fn columns(definition: MetaTableDef) -> impl Iterator<Item = &'static ColumnDef> {
        definition
            .partition_key
            .iter()
            .chain(definition.clustering_key)
            .chain(definition.columns)
    }

    fn key_columns(key: &MetaKey) -> impl Iterator<Item = &Cell> + Clone {
        key.partition.iter().chain(key.clustering.iter())
    }

    fn identifier(value: &str) -> String {
        format!("\"{}\"", value.replace('"', "\"\""))
    }

    fn qualified_table(keyspace: &str, table: MetaTableId) -> String {
        format!(
            "{}.{}",
            Self::identifier(keyspace),
            Self::identifier(table.as_str())
        )
    }

    fn insert_sql(&self, table: MetaTableId, columns: &[&Cell]) -> String {
        format!(
            "INSERT INTO {} ({}) VALUES ({})",
            Self::qualified_table(&self.keyspace, table),
            columns
                .iter()
                .map(|cell| Self::identifier(&cell.column))
                .collect::<Vec<_>>()
                .join(", "),
            std::iter::repeat_n("?", columns.len())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    fn cql_type(kind: CellType) -> &'static str {
        match kind {
            CellType::Number => "bigint",
            CellType::Bytes => "blob",
        }
    }

    fn schema_matches(
        definition: MetaTableDef,
        actual: &HashMap<String, (String, i32, String)>,
    ) -> bool {
        let expected = definition
            .partition_key
            .iter()
            .enumerate()
            .map(|(position, column)| (column, "partition_key", Some(position)))
            .chain(
                definition
                    .clustering_key
                    .iter()
                    .enumerate()
                    .map(|(position, column)| (column, "clustering", Some(position))),
            )
            .chain(
                definition
                    .columns
                    .iter()
                    .map(|column| (column, "regular", None)),
            );
        actual.len() == Self::columns(definition).count()
            && expected.into_iter().all(|(column, kind, position)| {
                actual.get(column.name).is_some_and(
                    |(actual_kind, actual_position, actual_type)| {
                        actual_kind == kind
                            && actual_type == Self::cql_type(column.kind)
                            && position.is_none_or(|position| {
                                usize::try_from(*actual_position).ok() == Some(position)
                            })
                    },
                )
            })
    }

    fn values<'a>(values: impl IntoIterator<Item = &'a CellValue>) -> QueryResult<Vec<CqlValue>> {
        values
            .into_iter()
            .map(|value| {
                Ok(match value {
                    CellValue::Number(value) => {
                        let number = value.parse::<u64>().map_err(|_| {
                            QueryError::InvalidRequest(
                                "metadata numbers must be unsigned 64-bit integers",
                            )
                        })?;
                        CqlValue::BigInt((number ^ (1_u64 << 63)).cast_signed())
                    }
                    CellValue::Bytes(value) => CqlValue::Blob(value.to_vec()),
                })
            })
            .collect()
    }

    fn decode_value(value: CqlValue, kind: CellType) -> QueryResult<CellValue> {
        match (kind, value) {
            (CellType::Number, CqlValue::BigInt(value)) => Ok(CellValue::Number(
                (value.cast_unsigned() ^ (1_u64 << 63)).to_string(),
            )),
            (CellType::Bytes, CqlValue::Blob(value)) => {
                Ok(CellValue::Bytes(value.into_boxed_slice()))
            }
            _ => Err(QueryError::Backend(
                "Scylla returned a value with the wrong type".into(),
            )),
        }
    }

    fn decode_row(definition: MetaTableDef, values: Vec<CqlValue>) -> QueryResult<MetaRow> {
        let definitions = Self::columns(definition).collect::<Vec<_>>();
        if definitions.len() != values.len() {
            return Err(QueryError::Backend(
                "Scylla returned an unexpected column count".into(),
            ));
        }
        let cells = definitions
            .into_iter()
            .zip(values)
            .map(|(definition, value)| {
                Ok(Cell {
                    column: definition.name.into(),
                    value: Self::decode_value(value, definition.kind)?,
                })
            })
            .collect::<QueryResult<Vec<_>>>()?;
        let (key, columns) =
            cells.split_at(definition.partition_key.len() + definition.clustering_key.len());
        Ok(MetaRow {
            key: MetaKey {
                partition: key[..definition.partition_key.len()]
                    .to_vec()
                    .into_boxed_slice(),
                clustering: key[definition.partition_key.len()..]
                    .to_vec()
                    .into_boxed_slice(),
            },
            columns: columns.to_vec().into_boxed_slice(),
        })
    }

    async fn select(
        &self,
        table: MetaTableId,
        suffix: String,
        values: Vec<CqlValue>,
    ) -> QueryResult<Vec<MetaRow>> {
        let definition = self
            .definitions
            .read()
            .expect("metadata definitions lock is not poisoned")
            .get(&table)
            .copied()
            .ok_or_else(|| QueryError::Backend("metadata table is not initialized".into()))?;
        // The row decoder expects schema order, not Scylla's wildcard column order.
        let columns = Self::columns(definition)
            .map(|column| Self::identifier(column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {columns} FROM {} {suffix}",
            Self::qualified_table(&self.keyspace, table)
        );
        let result = self
            .session
            .query_unpaged(sql, values)
            .await
            .map_err(error("query"))?;
        let rows = result.into_rows_result().map_err(error("decode rows"))?;
        macro_rules! decode_rows {
            ($type:ty, [$($column:ident),+]) => {
                rows.rows::<$type>().map_err(error("decode rows"))?.map(|row| {
                    let ($($column),+) = row.map_err(error("decode row"))?;
                    Self::decode_row(definition, vec![$($column),+])
                }).collect()
            };
        }
        match Self::columns(definition).count() {
            1 => rows
                .rows::<(CqlValue,)>()
                .map_err(error("decode rows"))?
                .map(|row| Self::decode_row(definition, vec![row.map_err(error("decode row"))?.0]))
                .collect(),
            2 => decode_rows!((CqlValue, CqlValue), [a, b]),
            3 => decode_rows!((CqlValue, CqlValue, CqlValue), [a, b, c]),
            4 => decode_rows!((CqlValue, CqlValue, CqlValue, CqlValue), [a, b, c, d]),
            5 => decode_rows!(
                (CqlValue, CqlValue, CqlValue, CqlValue, CqlValue),
                [a, b, c, d, e]
            ),
            6 => decode_rows!(
                (CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue),
                [a, b, c, d, e, f]
            ),
            7 => decode_rows!(
                (CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue),
                [a, b, c, d, e, f, g]
            ),
            8 => decode_rows!(
                (CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue, CqlValue),
                [a, b, c, d, e, f, g, h]
            ),
            _ => Err(QueryError::Backend(
                "metadata table has too many columns for Scylla row decoding".into(),
            )),
        }
    }

    async fn create_table(&self, table: MetaTableId, definition: MetaTableDef) -> QueryResult<()> {
        if definition.partition_key.is_empty() {
            return Err(QueryError::InvalidRequest(
                "metadata table needs a partition key",
            ));
        }
        let definitions = Self::columns(definition).collect::<Vec<_>>();
        if definitions.iter().enumerate().any(|(index, column)| {
            definitions[..index]
                .iter()
                .any(|previous| previous.name == column.name)
        }) {
            return Err(QueryError::InvalidRequest(
                "metadata schema has duplicate columns",
            ));
        }
        let mut sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (",
            Self::qualified_table(&self.keyspace, table)
        );
        sql.push_str(
            &definitions
                .iter()
                .map(|column| {
                    format!(
                        "{} {}",
                        Self::identifier(column.name),
                        Self::cql_type(column.kind)
                    )
                })
                .collect::<Vec<_>>()
                .join(", "),
        );
        sql.push_str(", PRIMARY KEY ((");
        sql.push_str(
            &definition
                .partition_key
                .iter()
                .map(|column| Self::identifier(column.name))
                .collect::<Vec<_>>()
                .join(", "),
        );
        if definition.clustering_key.is_empty() {
            sql.push_str("))");
        } else {
            sql.push_str("), ");
            sql.push_str(
                &definition
                    .clustering_key
                    .iter()
                    .map(|column| Self::identifier(column.name))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            sql.push(')');
        }
        sql.push(')');
        self.session
            .query_unpaged(sql, ())
            .await
            .map_err(error("create table"))?;
        Ok(())
    }
}

impl MetaStore for ScyllaMetaStore {
    async fn init(&self, table: MetaTableId, definition: MetaTableDef) -> QueryResult<()> {
        if self.create_missing_tables {
            self.create_table(table, definition).await?;
        }

        let result = self
            .session
            .query_unpaged(
                "SELECT column_name, kind, position, type FROM system_schema.columns \
                 WHERE keyspace_name = ? AND table_name = ?",
                (self.keyspace.as_str(), table.as_str()),
            )
            .await
            .map_err(error("read table schema"))?;
        let rows = result
            .into_rows_result()
            .map_err(error("decode table schema"))?;
        let actual = rows
            .rows::<(String, String, i32, String)>()
            .map_err(error("decode table schema"))?
            .map(|row| {
                let (name, kind, position, typ) = row.map_err(error("decode table schema"))?;
                Ok((name, (kind, position, typ)))
            })
            .collect::<QueryResult<HashMap<_, _>>>()?;
        if actual.is_empty() {
            return Err(QueryError::Backend(format!(
                "missing Scylla table {}",
                Self::qualified_table(&self.keyspace, table)
            )));
        }
        if !Self::schema_matches(definition, &actual) {
            return Err(QueryError::Backend(format!(
                "scylla schema mismatch for table `{}`",
                table.as_str()
            )));
        }

        self.definitions
            .write()
            .expect("metadata definitions lock is not poisoned")
            .insert(table, definition);
        Ok(())
    }

    async fn get(&self, table: MetaTableId, key: MetaKey) -> QueryResult<Option<MetaRow>> {
        if key.partition.is_empty() {
            return Err(QueryError::InvalidRequest("missing partition key"));
        }
        let predicates = Self::key_columns(&key)
            .map(|cell| format!("{} = ?", Self::identifier(&cell.column)))
            .collect::<Vec<_>>()
            .join(" AND ");
        Ok(self
            .select(
                table,
                format!("WHERE {predicates} LIMIT 1"),
                Self::values(Self::key_columns(&key).map(|cell| &cell.value))?,
            )
            .await?
            .into_iter()
            .next())
    }

    async fn get_many(
        &self,
        table: MetaTableId,
        partition: Cell,
        clustering_column: ColumnDef,
        clustering_values: Box<[CellValue]>,
    ) -> QueryResult<Box<[MetaRow]>> {
        if clustering_values.is_empty() {
            return Ok(Box::new([]));
        }

        let suffix = format!(
            "WHERE {} = ? AND {} IN ?",
            Self::identifier(&partition.column),
            Self::identifier(clustering_column.name)
        );
        let mut values = Self::values(std::iter::once(&partition.value))?;
        values.push(CqlValue::List(Self::values(clustering_values.iter())?));
        Ok(self.select(table, suffix, values).await?.into_boxed_slice())
    }

    async fn get_range(
        &self,
        table: MetaTableId,
        partition: RowCells,
        start: RowCells,
        end: RowCells,
        order: MetaScanOrder,
        limit: Option<usize>,
    ) -> QueryResult<Vec<MetaRow>> {
        if partition.is_empty() {
            return Err(QueryError::InvalidRequest("missing partition key"));
        }
        let [start] = start.as_ref() else {
            return Err(QueryError::InvalidRequest("missing range start"));
        };
        let [end] = end.as_ref() else {
            return Err(QueryError::InvalidRequest("missing range end"));
        };
        let predicates = partition
            .iter()
            .map(|cell| format!("{} = ?", Self::identifier(&cell.column)))
            .chain([format!(
                "{} >= ? AND {} <= ?",
                Self::identifier(&start.column),
                Self::identifier(&end.column)
            )])
            .collect::<Vec<_>>()
            .join(" AND ");
        let mut suffix = format!(
            "WHERE {predicates} ORDER BY {} {}",
            Self::identifier(&start.column),
            match order {
                MetaScanOrder::Ascending => "ASC",
                MetaScanOrder::Descending => "DESC",
            }
        );
        if let Some(limit) = limit {
            if limit == 0 {
                return Ok(Vec::new());
            }
            suffix.push_str(&format!(" LIMIT {limit}"));
        }
        let values = Self::values(
            partition
                .iter()
                .map(|cell| &cell.value)
                .chain([&start.value, &end.value]),
        )?;
        self.select(table, suffix, values).await
    }

    async fn seek_le(
        &self,
        table: MetaTableId,
        partition: RowCells,
        clustering: Cell,
    ) -> QueryResult<Option<MetaRow>> {
        if partition.is_empty() {
            return Err(QueryError::InvalidRequest("missing partition key"));
        }
        let predicates = partition
            .iter()
            .map(|cell| format!("{} = ?", Self::identifier(&cell.column)))
            .chain([format!("{} <= ?", Self::identifier(&clustering.column))])
            .collect::<Vec<_>>()
            .join(" AND ");
        Ok(self
            .select(
                table,
                format!(
                    "WHERE {predicates} ORDER BY {} DESC LIMIT 1",
                    Self::identifier(&clustering.column)
                ),
                Self::values(
                    partition
                        .iter()
                        .map(|cell| &cell.value)
                        .chain([&clustering.value]),
                )?,
            )
            .await?
            .into_iter()
            .next())
    }

    async fn put(&self, table: MetaTableId, row: MetaRow) -> QueryResult<()> {
        let columns = Self::key_columns(&row.key)
            .chain(row.columns.iter())
            .collect::<Vec<_>>();
        let sql = self.insert_sql(table, &columns);
        self.session
            .query_unpaged(sql, Self::values(columns.iter().map(|cell| &cell.value))?)
            .await
            .map_err(error("put"))?;
        Ok(())
    }

    async fn put_batch(&self, table: MetaTableId, rows: Box<[MetaRow]>) -> QueryResult<()> {
        MetaRow::validate_batch_layout(&rows)?;
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let columns = Self::key_columns(&first.key)
            .chain(first.columns.iter())
            .collect::<Vec<_>>();
        let sql = self.insert_sql(table, &columns);

        let mut by_key: HashMap<MetaKey, Vec<RowCells>> = HashMap::new();
        for MetaRow { key, columns } in rows {
            by_key.entry(key).or_default().push(columns);
        }

        let prepared = self
            .session
            .prepare(sql)
            .await
            .map_err(error("prepare put"))?;
        stream::iter(by_key.into_iter().map(|(key, key_rows)| {
            let prepared = &prepared;
            async move {
                for columns in key_rows {
                    let values = Self::values(
                        Self::key_columns(&key)
                            .chain(columns.iter())
                            .map(|cell| &cell.value),
                    )?;
                    self.session
                        .execute_unpaged(prepared, values)
                        .await
                        .map_err(error("put"))?;
                }
                Ok::<(), QueryError>(())
            }
        }))
        .buffer_unordered(self.max_concurrent_writes)
        .fold(Ok(()), |previous, result| async { previous.and(result) })
        .await
    }
}

fn error<E: std::fmt::Display>(operation: &'static str) -> impl Fn(E) -> QueryError {
    move |error| QueryError::Backend(format!("scylla {operation}: {error}"))
}
