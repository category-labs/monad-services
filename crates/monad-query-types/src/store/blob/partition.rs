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

use std::{collections::BTreeMap, future::Future, hash::Hash};

use itertools::Itertools;

use super::table::{TableKey, TableValue};
use crate::{QueryError, QueryResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionItemBoundaries(Box<[(usize, usize)]>);

impl PartitionItemBoundaries {
    pub fn new(boundaries: Box<[(usize, usize)]>) -> QueryResult<Self> {
        if boundaries.is_empty()
            || boundaries.iter().any(|(start, end)| start > end)
            || boundaries
                .iter()
                .tuple_windows()
                .any(|((_, previous_end), (next_start, _))| previous_end > next_start)
        {
            return Err(QueryError::Decode("invalid partition item boundaries"));
        }
        Ok(Self(boundaries))
    }

    pub fn range(&self) -> (usize, usize) {
        (
            self.0.first().expect("boundaries is non-empty").0,
            self.0.last().expect("boundaries is non-empty").1,
        )
    }

    pub fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.0.iter().copied()
    }
}

pub trait PartitionedBlobTable: Send + Sync {
    type Key: TableKey + Clone + Eq + Hash + Ord;
    type Item: TableValue;

    fn get_many(
        &self,
        key: &Self::Key,
        boundaries: &PartitionItemBoundaries,
    ) -> impl Future<Output = QueryResult<Option<Box<[Self::Item]>>>> + Send;

    fn append(
        &self,
        key: Self::Key,
        committed_end: u64,
        items: Box<[Self::Item]>,
    ) -> impl Future<Output = QueryResult<Box<[u64]>>> + Send;

    fn append_batch(
        &self,
        items: BTreeMap<Self::Key, (u64, Box<[Self::Item]>)>,
    ) -> impl Future<Output = QueryResult<BTreeMap<Self::Key, Box<[u64]>>>> + Send {
        async move {
            let mut ends = BTreeMap::new();
            for (key, (committed_end, items)) in items {
                ends.insert(key.clone(), self.append(key, committed_end, items).await?);
            }
            Ok(ends)
        }
    }
}
