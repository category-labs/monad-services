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

use std::{collections::BTreeMap, hash::Hash, marker::PhantomData};

use bytes::Bytes;
use monad_query_types::{
    store::blob::{
        partition::{PartitionItemBoundaries, PartitionedBlobTable},
        table::{BlobTable, BlobTablePutBatch, TableKey, TableValue},
    },
    QueryError, QueryResult,
};
use rayon::prelude::*;

pub struct PartitionSchemaBlobTable<T, K, V>
where
    T: BlobTable,
    K: TableKey,
    V: TableValue,
{
    table: T,
    _phantom: PhantomData<(K, V)>,
}

impl<T, K, V> PartitionSchemaBlobTable<T, K, V>
where
    T: BlobTable,
    K: TableKey,
    V: TableValue,
{
    pub fn new(table: T) -> Self {
        Self {
            table,
            _phantom: PhantomData,
        }
    }

    async fn committed_prefix(&self, key: &K, committed_end: u64) -> QueryResult<Vec<u8>> {
        let mut bytes = self
            .table
            .get::<_, Bytes>(key)
            .await?
            .map(|value| value.to_vec())
            .unwrap_or_default();
        let committed_end = usize::try_from(committed_end)
            .map_err(|_| QueryError::Decode("committed payload offset overflows usize"))?;
        if committed_end > bytes.len() {
            return Err(QueryError::Decode("committed payload exceeds blob length"));
        }
        bytes.truncate(committed_end);
        Ok(bytes)
    }

    fn encode_append(mut bytes: Vec<u8>, items: Box<[V]>) -> (Bytes, Box<[u64]>) {
        let mut ends = Vec::with_capacity(items.len());
        for item in items {
            bytes.extend_from_slice(&item.encode());
            ends.push(bytes.len() as u64);
        }
        (Bytes::from(bytes), ends.into_boxed_slice())
    }
}

impl<T, K, V> PartitionedBlobTable for PartitionSchemaBlobTable<T, K, V>
where
    T: BlobTable,
    K: TableKey + Clone + Eq + Hash + Ord + Send + Sync,
    V: TableValue,
{
    type Key = K;
    type Item = V;

    async fn get_many(
        &self,
        key: &K,
        boundaries: &PartitionItemBoundaries,
    ) -> QueryResult<Option<Box<[V]>>> {
        let (start, end) = boundaries.range();
        let Some(bytes) = self.table.get_range::<_, Bytes>(key, start, end).await? else {
            return Ok(None);
        };
        boundaries
            .iter()
            .map(|(item_start, item_end)| {
                V::decode(bytes.slice(item_start - start..item_end - start))
            })
            .collect::<QueryResult<Box<_>>>()
            .map(Some)
    }

    async fn append(&self, key: K, committed_end: u64, items: Box<[V]>) -> QueryResult<Box<[u64]>> {
        let prefix = self.committed_prefix(&key, committed_end).await?;
        let (bytes, ends) = Self::encode_append(prefix, items);
        self.table.put(&key, bytes).await?;
        Ok(ends)
    }

    async fn append_batch(
        &self,
        items: BTreeMap<K, (u64, Box<[V]>)>,
    ) -> QueryResult<BTreeMap<K, Box<[u64]>>> {
        let mut ready = Vec::with_capacity(items.len());
        for (key, (committed_end, items)) in items {
            let prefix = self.committed_prefix(&key, committed_end).await?;
            ready.push((key, prefix, items));
        }
        let encode = |(key, prefix, items): (K, _, _)| {
            let (bytes, ends) = Self::encode_append(prefix, items);
            ((key.clone(), ends), BlobTablePutBatch { key, value: bytes })
        };
        let (ends, writes): (Vec<_>, Vec<_>) =
            tokio::task::spawn_blocking(move || ready.into_par_iter().map(encode).unzip())
                .await
                .map_err(|error| {
                    QueryError::Backend(format!("payload encoding task failed: {error}"))
                })?;
        self.table.put_batch(writes.into_boxed_slice()).await?;
        Ok(ends.into_iter().collect())
    }
}
