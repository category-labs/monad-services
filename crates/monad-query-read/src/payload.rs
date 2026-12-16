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

use std::collections::HashMap;

use bytes::Bytes;
use monad_query_schema::{
    family::Family,
    tables::payload::{
        location::PayloadLocationKey,
        payload::{PayloadItem, PayloadKey},
        PayloadTables,
    },
};
use monad_query_types::{
    store::{
        blob::partition::{PartitionItemBoundaries, PartitionedBlobTable},
        meta::MetaStore,
    },
    PrimaryId, QueryError,
};

pub(crate) struct PayloadReader<'a, PM, PB>
where
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    indexed_start: u64,
    tables: &'a PayloadTables<PM, PB>,
}

impl<'a, PM, PB> PayloadReader<'a, PM, PB>
where
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    pub(crate) fn new(indexed_start: u64, tables: &'a PayloadTables<PM, PB>) -> Self {
        Self {
            indexed_start,
            tables,
        }
    }

    pub(crate) async fn read_many(
        &self,
        family: Family,
        ids: &[u64],
    ) -> crate::QueryResult<HashMap<u64, Bytes>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let predecessor_id = |id| {
            if id == PayloadKey::partition_start(id) {
                return None;
            }

            match family {
                Family::BlockHeader => {
                    if id == self.indexed_start {
                        None
                    } else {
                        Some(id - 1)
                    }
                }
                Family::Transaction => Some(id - 1),
                Family::Log => Some(id - 1),
                Family::Trace => Some(id - 1),
            }
        };
        let mut location_keys = Vec::with_capacity(ids.len() * 2);
        for &id in ids {
            location_keys.push(PayloadLocationKey {
                family,
                id: PrimaryId::new(id),
            });
            if let Some(predecessor) = predecessor_id(id) {
                location_keys.push(PayloadLocationKey {
                    family,
                    id: PrimaryId::new(predecessor),
                });
            }
        }
        let location_values = self
            .tables
            .payload_location
            .get_many(&location_keys)
            .await?;
        if location_keys.len() != location_values.len() {
            return Err(QueryError::Internal(
                "payload location batch length mismatch",
            ));
        }

        let offset_to_usize = |offset| {
            usize::try_from(offset)
                .map_err(|_| QueryError::Decode("payload offset overflows usize"))
        };
        let mut locations = location_keys.into_iter().zip(location_values.iter());
        let mut groups = Vec::new();
        while let Some((key, location)) = locations.next() {
            let id = key.id.as_u64();
            let end = location
                .as_ref()
                .ok_or(QueryError::MissingData("missing payload location"))?
                .payload_end();
            let start = if predecessor_id(id).is_some() {
                locations
                    .next()
                    .and_then(|(_, location)| location.as_ref())
                    .ok_or(QueryError::Corrupted("missing preceding payload location"))?
                    .payload_end()
            } else {
                0
            };
            let (start, end) = (offset_to_usize(start)?, offset_to_usize(end)?);
            let partition = PayloadKey::partition_number(id);
            if groups
                .last()
                .is_none_or(|(previous, _)| *previous != partition)
            {
                groups.push((partition, Vec::new()));
            }
            groups.last_mut().unwrap().1.push((id, (start, end)));
        }
        let mut result = HashMap::new();
        for (partition, items) in groups {
            let boundaries =
                PartitionItemBoundaries::new(items.iter().map(|(_, bounds)| *bounds).collect())?;
            let partition_start = PayloadKey::partition_start(items[0].0);
            tracing::debug!(
                ?family,
                partition,
                partition_start,
                item_count = items.len(),
                first_id = items.first().map(|(id, _)| *id),
                last_id = items.last().map(|(id, _)| *id),
                first_bounds = ?items.first().map(|(_, bounds)| bounds),
                last_bounds = ?items.last().map(|(_, bounds)| bounds),
                "dispatch payload blob range read"
            );
            let values = self
                .tables
                .payload
                .get_many(&PayloadKey::from_id(family, partition_start), &boundaries)
                .await?
                .ok_or(QueryError::MissingData("missing payload"))?;
            for ((id, _), value) in items.into_iter().zip(values) {
                result.insert(id, value.bytes);
            }
        }
        Ok(result)
    }
}
