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

use std::{str::FromStr, sync::Arc, time::Duration};

use monad_query_types::{
    store::meta::{
        column::{Cell, CellType, CellValue, ColumnDef, RowCells},
        table::{MetaTableDef, MetaTableId},
        MetaKey, MetaRow, MetaScanOrder, MetaStore,
    },
    QueryError, QueryResult,
};
use sqlx::{
    sqlite::{SqliteArguments, SqliteConnectOptions, SqlitePoolOptions},
    Column as SqlxColumn, Row, Sqlite, SqlitePool,
};
use tokio::sync::OnceCell;

#[derive(Debug, Clone)]
pub struct SqliteMetaStoreConfig {
    pub url: String,
    pub max_connections: u32,
}

impl SqliteMetaStoreConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 1,
        }
    }
}

#[derive(Clone)]
pub struct SqliteMetaStore {
    pool: SqlitePool,
    max_variable_number: Arc<OnceCell<usize>>,
}

impl SqliteMetaStore {
    pub async fn new_with_config(config: SqliteMetaStoreConfig) -> QueryResult<Self> {
        let options = SqliteConnectOptions::from_str(&config.url)
            .map_err(error("parse connect options"))?
            .busy_timeout(Duration::from_secs(30));

        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections.max(1))
            .connect_with(options)
            .await
            .map_err(error("connect"))?;

        Ok(Self::new_with_pool(pool))
    }

    pub fn new_with_pool(pool: SqlitePool) -> Self {
        Self {
            pool,
            max_variable_number: Arc::new(OnceCell::new()),
        }
    }

    async fn max_variable_number(&self) -> QueryResult<usize> {
        self.max_variable_number
            .get_or_try_init(|| async {
                let mut connection = self.pool.acquire().await.map_err(error("acquire"))?;
                let mut handle = connection
                    .lock_handle()
                    .await
                    .map_err(error("lock handle"))?;
                // SAFETY: SQLx guarantees the worker is stopped while the handle is locked.
                let limit = unsafe {
                    libsqlite3_sys::sqlite3_limit(
                        handle.as_raw_handle().as_ptr(),
                        libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                        -1,
                    )
                };
                usize::try_from(limit).map_err(|_| {
                    QueryError::Backend("sqlite reported an invalid variable limit".into())
                })
            })
            .await
            .copied()
    }
}

impl MetaStore for SqliteMetaStore {
    async fn init(&self, table: MetaTableId, definition: MetaTableDef) -> QueryResult<()> {
        if definition.partition_key.is_empty() {
            return Err(QueryError::InvalidRequest(
                "metadata table needs a partition key",
            ));
        }

        let key_columns = definition
            .partition_key
            .iter()
            .chain(definition.clustering_key);
        let all_columns = key_columns.clone().chain(definition.columns);
        let key_count = definition.partition_key.len() + definition.clustering_key.len();
        let mut columns = Vec::new();
        for column in all_columns.clone() {
            if columns.contains(&column.name) {
                return Err(QueryError::InvalidRequest(
                    "metadata schema has duplicate columns",
                ));
            }
            columns.push(column.name);
        }

        let mut sql = format!("CREATE TABLE IF NOT EXISTS {} (", quote(table.as_str()));
        let definitions = all_columns
            .clone()
            .map(|column| format!("{} {} NOT NULL", quote(column.name), sql_type(column.kind)))
            .collect::<Vec<_>>();
        sql.push_str(&definitions.join(", "));
        sql.push_str(", PRIMARY KEY (");
        sql.push_str(
            &key_columns
                .map(|column| quote(column.name))
                .collect::<Vec<_>>()
                .join(", "),
        );
        sql.push(')');
        sql.push(')');
        if key_count > 1 {
            sql.push_str(" WITHOUT ROWID");
        }

        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&self.pool)
            .await
            .map_err(error("create table"))?;

        let actual = sqlx::query(
            "SELECT name, type, \"notnull\" AS not_null, pk FROM pragma_table_info(?) ORDER BY cid",
        )
        .bind(table.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(error("read table schema"))?;
        let expected = all_columns
            .enumerate()
            .map(|(index, column)| {
                (
                    column.name,
                    sql_type(column.kind),
                    1_i64,
                    if index < key_count {
                        (index + 1) as i64
                    } else {
                        0
                    },
                )
            })
            .collect::<Vec<_>>();

        if actual.len() != expected.len()
            || actual.iter().zip(expected).any(|(row, expected)| {
                let name = row.try_get::<String, _>("name").ok();
                let kind = row.try_get::<String, _>("type").ok();
                let not_null = row.try_get::<i64, _>("not_null").ok();
                let primary_key = row.try_get::<i64, _>("pk").ok();
                name.as_deref() != Some(expected.0)
                    || kind.as_deref() != Some(expected.1)
                    || not_null != Some(expected.2)
                    || primary_key != Some(expected.3)
            })
        {
            return Err(QueryError::Backend(format!(
                "sqlite schema mismatch for table `{}`",
                table.as_str()
            )));
        }

        Ok(())
    }

    async fn get(&self, table: MetaTableId, key: MetaKey) -> QueryResult<Option<MetaRow>> {
        tracing::debug!(
            target = "query_store::meta",
            table = table.as_str(),
            "metadata get"
        );
        if key.partition.is_empty() {
            return Err(QueryError::InvalidRequest("missing partition key"));
        }

        let sql = format!(
            "SELECT * FROM {} WHERE {} LIMIT 1",
            quote(table.as_str()),
            key_columns(&key)
                .map(|column| format!("{} = ?", quote(&column.column)))
                .collect::<Vec<_>>()
                .join(" AND "),
        );
        let row = key_columns(&key)
            .map(|column| &column.value)
            .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?
            .fetch_optional(&self.pool)
            .await
            .map_err(error("get"))?;
        row.map(|row| decode_row(row, key)).transpose()
    }

    async fn get_many(
        &self,
        table: MetaTableId,
        partition: Cell,
        clustering_column: ColumnDef,
        clustering_values: Box<[CellValue]>,
    ) -> QueryResult<Box<[MetaRow]>> {
        tracing::debug!(
            target = "query_store::meta",
            table = table.as_str(),
            keys = clustering_values.len(),
            "metadata get_many"
        );
        if clustering_values.is_empty() {
            return Ok(Box::new([]));
        }
        let max_variable_number = self.max_variable_number().await?;
        if max_variable_number < 2 {
            return Err(QueryError::InvalidRequest(
                "metadata batch key must fit within SQLite's variable limit",
            ));
        }
        let keys_per_query = max_variable_number - 1;
        let mut result = Vec::with_capacity(clustering_values.len());
        for values in clustering_values.chunks(keys_per_query) {
            let placeholders = std::iter::repeat_n("?", values.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT * FROM {} WHERE {} = ? AND {} IN ({})",
                quote(table.as_str()),
                quote(&partition.column),
                quote(clustering_column.name),
                placeholders
            );
            let query = std::iter::once(&partition.value)
                .chain(values)
                .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?;
            for row in query
                .fetch_all(&self.pool)
                .await
                .map_err(error("batch get"))?
            {
                let value = column_value(&row, clustering_column.name, clustering_column.kind)?;
                let key = MetaKey {
                    partition: Box::new([partition.clone()]),
                    clustering: Box::new([Cell {
                        column: clustering_column.name.into(),
                        value,
                    }]),
                };
                result.push(decode_row(row, key)?);
            }
        }
        Ok(result.into_boxed_slice())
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

        let clustering = start
            .first()
            .ok_or(QueryError::InvalidRequest("missing range start"))?;
        let end_clustering = end
            .first()
            .ok_or(QueryError::InvalidRequest("missing range end"))?;
        let mut predicates = partition
            .iter()
            .map(|column| format!("{} = ?", quote(&column.column)))
            .collect::<Vec<_>>();
        predicates.push(format!("{} BETWEEN ? AND ?", quote(&clustering.column)));
        let order = match order {
            MetaScanOrder::Ascending => "ASC",
            MetaScanOrder::Descending => "DESC",
        };
        let mut sql = format!(
            "SELECT * FROM {} WHERE {} ORDER BY {} {order}",
            quote(table.as_str()),
            predicates.join(" AND "),
            quote(&clustering.column)
        );
        if let Some(limit) = limit {
            sql.push_str(&format!(" LIMIT {limit}"));
        }
        partition
            .iter()
            .map(|column| &column.value)
            .chain([&clustering.value, &end_clustering.value])
            .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?
            .fetch_all(&self.pool)
            .await
            .map_err(error("range query"))?
            .into_iter()
            .map(|row| {
                let clustering_value =
                    column_value(&row, &clustering.column, CellType::from(&clustering.value))?;
                let key = MetaKey {
                    partition: partition.clone(),
                    clustering: Box::new([Cell {
                        column: clustering.column.clone(),
                        value: clustering_value,
                    }]),
                };
                decode_row(row, key)
            })
            .collect()
    }

    async fn seek_le(
        &self,
        table: MetaTableId,
        partition: RowCells,
        clustering_bound: Cell,
    ) -> QueryResult<Option<MetaRow>> {
        if partition.is_empty() {
            return Err(QueryError::InvalidRequest("missing partition key"));
        }

        let predicates = partition
            .iter()
            .map(|column| format!("{} = ?", quote(&column.column)))
            .chain(std::iter::once(format!(
                "{} <= ?",
                quote(&clustering_bound.column)
            )))
            .collect::<Vec<_>>();
        let sql = format!(
            "SELECT * FROM {} WHERE {} ORDER BY {} DESC LIMIT 1",
            quote(table.as_str()),
            predicates.join(" AND "),
            quote(&clustering_bound.column),
        );
        let query = partition
            .iter()
            .map(|column| &column.value)
            .chain([&clustering_bound.value])
            .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?;
        query
            .fetch_optional(&self.pool)
            .await
            .map_err(error("seek"))?
            .map(|row| {
                let clustering_value = column_value(
                    &row,
                    &clustering_bound.column,
                    CellType::from(&clustering_bound.value),
                )?;
                let key = MetaKey {
                    partition,
                    clustering: Box::new([Cell {
                        column: clustering_bound.column,
                        value: clustering_value,
                    }]),
                };
                decode_row(row, key)
            })
            .transpose()
    }

    async fn put(&self, table: MetaTableId, row: MetaRow) -> QueryResult<()> {
        let names = row_columns(&row)
            .map(|column| quote(&column.column))
            .collect::<Vec<_>>()
            .join(", ");
        let placeholders = std::iter::repeat_n("?", row_columns(&row).count())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "INSERT OR REPLACE INTO {} ({names}) VALUES ({placeholders})",
            quote(table.as_str()),
        );
        row_columns(&row)
            .map(|column| &column.value)
            .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?
            .execute(&self.pool)
            .await
            .map_err(error("put"))?;
        Ok(())
    }

    async fn put_batch(&self, table: MetaTableId, rows: Box<[MetaRow]>) -> QueryResult<()> {
        MetaRow::validate_batch_layout(&rows)?;
        let rows = rows.into_vec();
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let column_count = row_columns(first).count();
        let max_variable_number = self.max_variable_number().await?;
        if column_count == 0 || column_count > max_variable_number {
            return Err(QueryError::InvalidRequest(
                "metadata batch row must fit within SQLite's variable limit",
            ));
        }
        let rows_per_query = max_variable_number / column_count;
        let names = row_columns(first)
            .map(|column| quote(&column.column))
            .collect::<Vec<_>>()
            .join(", ");
        let row_placeholders = format!(
            "({})",
            std::iter::repeat_n("?", column_count)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut transaction = self.pool.begin().await.map_err(error("begin"))?;

        for chunk in rows.chunks(rows_per_query) {
            let sql = format!(
                "INSERT OR REPLACE INTO {} ({names}) VALUES {}",
                quote(table.as_str()),
                std::iter::repeat_n(row_placeholders.as_str(), chunk.len())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            chunk
                .iter()
                .flat_map(row_columns)
                .map(|column| &column.value)
                .try_fold(sqlx::query(sqlx::AssertSqlSafe(sql)), bind)?
                .execute(&mut *transaction)
                .await
                .map_err(error("batch put"))?;
        }
        transaction.commit().await.map_err(error("commit"))?;
        Ok(())
    }
}

fn key_columns(key: &MetaKey) -> impl Iterator<Item = &Cell> {
    key.partition.iter().chain(key.clustering.iter())
}

fn row_columns(row: &MetaRow) -> impl Iterator<Item = &Cell> {
    key_columns(&row.key).chain(row.columns.iter())
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_type(kind: CellType) -> &'static str {
    match kind {
        CellType::Number => "INTEGER",
        CellType::Bytes => "BLOB",
    }
}

fn bind<'q>(
    query: sqlx::query::Query<'q, Sqlite, SqliteArguments>,
    value: &CellValue,
) -> QueryResult<sqlx::query::Query<'q, Sqlite, SqliteArguments>> {
    Ok(match value {
        CellValue::Number(value) => query.bind(value.parse::<i64>().map_err(|_| {
            QueryError::InvalidRequest("SQLite numbers must be signed 64-bit integers")
        })?),
        CellValue::Bytes(value) => query.bind(value.as_ref()),
    })
}

fn column_value(
    row: &sqlx::sqlite::SqliteRow,
    name: &str,
    kind: CellType,
) -> QueryResult<CellValue> {
    match kind {
        CellType::Number => row
            .try_get::<i64, _>(name)
            .map(|value| CellValue::Number(value.to_string())),
        CellType::Bytes => row
            .try_get::<Vec<u8>, _>(name)
            .map(|value| CellValue::Bytes(value.into_boxed_slice())),
    }
    .map_err(|_| QueryError::Backend(format!("unsupported sqlite column `{name}`")))
}

fn decode_row(row: sqlx::sqlite::SqliteRow, key: MetaKey) -> QueryResult<MetaRow> {
    let mut columns = Vec::new();
    for name in row.columns().iter().map(|column| column.name()) {
        if key_columns(&key).any(|column| column.column == name) {
            continue;
        }
        let value = if let Ok(value) = row.try_get::<i64, _>(name) {
            CellValue::Number(value.to_string())
        } else if let Ok(value) = row.try_get::<Vec<u8>, _>(name) {
            CellValue::Bytes(value.into_boxed_slice())
        } else {
            return Err(QueryError::Backend(format!(
                "unsupported sqlite column `{name}`"
            )));
        };

        columns.push(Cell::new(name.to_string(), value));
    }
    Ok(MetaRow {
        key,
        columns: columns.into_boxed_slice(),
    })
}

fn error(operation: &'static str) -> impl Fn(sqlx::Error) -> QueryError {
    move |error| QueryError::Backend(format!("sqlite {operation}: {error}"))
}
