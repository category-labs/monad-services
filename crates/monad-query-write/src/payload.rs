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

use std::{collections::BTreeMap, time::Instant};

use alloy_rlp::Encodable;
use futures::future::LocalBoxFuture;
use monad_query_schema::{
    family::Family,
    tables::{
        payload::{
            location::{PayloadLocation, PayloadLocationKey, PayloadLocationSchema},
            payload::{PayloadItem, PayloadKey},
        },
        state::index::StateIndex,
    },
};
use monad_query_types::{
    store::{
        blob::partition::PartitionedBlobTable,
        meta::{
            table::{MetaTable, MetaTablePut},
            MetaStore,
        },
    },
    PrimaryId, QueryError, QueryResult,
};
use strum::IntoEnumIterator;

use crate::{AssignedBlock, FlushBatch};

pub(crate) fn flush<'a, M, B>(
    payload: &'a B,
    location: &'a MetaTable<M, PayloadLocationSchema>,
    committed_state: &'a StateIndex,
    batch: &'a FlushBatch<'_>,
) -> LocalBoxFuture<'a, QueryResult<()>>
where
    M: MetaStore,
    B: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    Box::pin(async move {
        let mut family_locations = Vec::new();
        for family in Family::iter() {
            let started = Instant::now();
            let mut groups: BTreeMap<_, (Vec<_>, Vec<_>)> = BTreeMap::new();
            let mut item_count = 0usize;
            let mut add_item = |(key, value, id)| {
                let (ids, values) = groups.entry(key).or_default();
                ids.push(id);
                values.push(value);
                item_count += 1;
            };
            for &AssignedBlock {
                block,
                logs,
                txs,
                traces,
            } in &batch.blocks
            {
                match family {
                    Family::BlockHeader => encode_items(
                        family,
                        PrimaryId::new(block.block_number()),
                        std::iter::once(&block.header),
                    )
                    .for_each(&mut add_item),
                    Family::Transaction => encode_items(
                        family,
                        txs.first_primary_id,
                        block.txs.iter().map(|tx| &tx.envelope),
                    )
                    .for_each(&mut add_item),
                    Family::Log => encode_items(
                        family,
                        logs.first_primary_id,
                        block.txs.iter().flat_map(|tx| tx.logs.iter()),
                    )
                    .for_each(&mut add_item),
                    Family::Trace => encode_items(
                        family,
                        traces.first_primary_id,
                        block.txs.iter().flat_map(|tx| tx.traces.iter()),
                    )
                    .for_each(&mut add_item),
                }
            }
            let partition_count = groups.len();

            let mut grouped_items = BTreeMap::new();
            let mut grouped_ids = BTreeMap::new();
            for (key, (ids, values)) in groups {
                let first_id = ids[0];
                let committed_id = match family {
                    Family::BlockHeader => {
                        committed_state.next_block_id.checked_sub(1).filter(|head| {
                            committed_state
                                .indexed_start
                                .is_none_or(|start| *head >= start)
                        })
                    }
                    Family::Transaction => committed_state.next_tx_id.checked_sub(1),
                    Family::Log => committed_state.next_log_id.checked_sub(1),
                    Family::Trace => committed_state.next_trace_id.checked_sub(1),
                };
                let committed_end = match committed_id {
                    Some(committed_id)
                        if PayloadKey::from_id(family, committed_id)
                            == PayloadKey::from_id(family, first_id.as_u64()) =>
                    {
                        location
                            .get(&PayloadLocationKey {
                                family,
                                id: PrimaryId::new(committed_id),
                            })
                            .await?
                            .ok_or(QueryError::MissingData(
                                "missing committed payload location",
                            ))?
                            .payload_end()
                    }
                    _ => 0,
                };
                grouped_ids.insert(key.clone(), ids.into_boxed_slice());
                grouped_items.insert(key, (committed_end, values.into_boxed_slice()));
            }

            let ends = payload.append_batch(grouped_items).await?;
            if !grouped_ids.keys().eq(ends.keys()) {
                return Err(QueryError::Internal(
                    "payload append returned mismatched partition keys",
                ));
            }
            for (ids, end_values) in grouped_ids.into_values().zip(ends.into_values()) {
                if ids.len() != end_values.len() {
                    return Err(QueryError::Internal(
                        "payload append returned mismatched item counts",
                    ));
                }
                family_locations.extend(ids.into_vec().into_iter().zip(end_values).map(
                    |(id, end)| MetaTablePut {
                        key: PayloadLocationKey { family, id },
                        value: PayloadLocation::new(end),
                    },
                ));
            }

            tracing::info!(
                ?family,
                items = item_count,
                partitions = partition_count,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "payload partitions flush complete"
            );
        }
        let location_count = family_locations.len();
        let started = Instant::now();
        location
            .put_batch(family_locations.into_boxed_slice())
            .await?;
        tracing::info!(
            rows = location_count,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "payload locations flush complete"
        );
        Ok(())
    })
}

fn encode_items<T: Encodable>(
    family: Family,
    first: PrimaryId,
    rows: impl Iterator<Item = T>,
) -> impl Iterator<Item = (PayloadKey, PayloadItem, PrimaryId)> {
    rows.enumerate().map(move |(offset, row)| {
        let id = PrimaryId::new(first.as_u64() + offset as u64);
        let key = PayloadKey::from_id(family, id.as_u64());

        let mut bytes = Vec::new();
        row.encode(&mut bytes);

        let item = PayloadItem {
            bytes: bytes.into(),
        };

        (key, item, id)
    })
}
