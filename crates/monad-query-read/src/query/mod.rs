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
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    ops::Range,
};

use futures::{stream, StreamExt, TryStreamExt};
use itertools::{Either, Itertools};
use monad_query_schema::{
    family::Family,
    tables::{
        bitmap::BitmapTables,
        metadata::{
            block_hash::{MetadataBlockHashKey, MetadataBlockHashValue},
            family::MetadataFamilyKey,
            family_block_index::MetadataFamilyBlockIndexKey,
            MetadataTables,
        },
        payload::payload::{PayloadItem, PayloadKey},
        state::index::StateIndexKey,
        QueryTables,
    },
};
use monad_query_types::{
    store::{
        blob::{partition::PartitionedBlobTable, table::BlobTable},
        meta::{MetaScanOrder, MetaStore},
    },
    QueryError, QueryResult,
};

use self::family::{
    block::BlockQuery, transaction::TxQuery, BlockRelations, QueryFamily, RelationKey,
};
use crate::{
    bitmap::BitmapCandidateStream,
    config::{BlockRangeLimit, QueryLimits, QueryReaderConfig},
    payload::PayloadReader,
    request::{QueryBound, QueryEnvelope, QueryOrder},
    BlockQueryFilter, FullQueryPageSchema, QueryPageData, TransactionRelations, TxQueryFilter,
};

pub mod family;

pub(crate) struct QueryExecutionPage {
    pub(crate) indexed_start: u64,
    pub(crate) from_block: u64,
    pub(crate) to_block: u64,
    pub(crate) cursor_block: u64,

    pub(crate) data: QueryPageData<FullQueryPageSchema>,
}

pub(crate) struct QueryExecutor<'a, BM, MM, PM, PB>
where
    BM: BlobTable,
    MM: MetaStore,
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    window_executor: QueryWindowExecutor<'a, BM, MM, PM, PB>,
    indexed_start: u64,
    from_block: u64,
    to_block: u64,
    order: QueryOrder,
    max_block_range: BlockRangeLimit,
    candidate_batch_load_max_concurrency: NonZeroUsize,
    candidate_batch_max_size: NonZeroUsize,
    target: NonZeroUsize,
}

impl<'a, BM, MM, PM, PB> QueryExecutor<'a, BM, MM, PM, PB>
where
    BM: BlobTable,
    MM: MetaStore,
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    pub(crate) async fn new<SM: MetaStore>(
        config: &'a QueryReaderConfig,
        tables: &'a QueryTables<BM, MM, PM, PB, SM>,
        envelope: QueryEnvelope,
    ) -> QueryResult<Self> {
        let QueryReaderConfig {
            limits:
                QueryLimits {
                    max_target,
                    max_block_range,
                },
            candidate_batch_load_max_concurrency,
            candidate_batch_max_size,
        } = config;

        let QueryTables {
            bitmap,
            metadata,
            payload,
            state,
        } = tables;

        tracing::debug!(table = "state_index", "dispatch metadata read");
        let state = state
            .index
            .get(&StateIndexKey)
            .await?
            .ok_or(QueryError::NoIndexedData)?;

        let QueryEnvelope {
            from_block,
            to_block,
            order,
            target,
        } = envelope;

        let indexed_start = state.indexed_start.ok_or(QueryError::NoIndexedData)?;
        let latest = state.next_block_id.saturating_sub(1);
        let resolve_bound = |bound| match bound {
            QueryBound::Earliest => 0,
            QueryBound::Latest => latest,
            QueryBound::Number(number) => number,
        };
        let (lower, upper) = match order {
            QueryOrder::Ascending => (from_block, to_block),
            QueryOrder::Descending => (to_block, from_block),
        };
        let from = resolve_bound(lower.unwrap_or(QueryBound::Earliest));
        let to = resolve_bound(upper.unwrap_or(QueryBound::Latest));

        if from > to {
            return Err(QueryError::RangeInverted { from, to });
        }

        if from < indexed_start || to >= state.next_block_id {
            return Err(QueryError::ResourceNotFound);
        }

        let target = target.map_or(*max_target, |target| target.min(*max_target));

        Ok(Self {
            window_executor: QueryWindowExecutor {
                bitmap,
                metadata,
                payload: PayloadReader::new(indexed_start, payload),
                order,
            },
            indexed_start,
            from_block: from,
            to_block: to,
            order,
            max_block_range: *max_block_range,
            candidate_batch_load_max_concurrency: *candidate_batch_load_max_concurrency,
            candidate_batch_max_size: *candidate_batch_max_size,
            target,
        })
    }

    pub(crate) async fn execute<Q>(self, query: &Q) -> QueryResult<QueryExecutionPage>
    where
        Q: QueryFamily,
    {
        let (page_from, page_to) = match self.order {
            QueryOrder::Ascending => (self.from_block, self.to_block),
            QueryOrder::Descending => (self.to_block, self.from_block),
        };

        let scan_end = match (self.order, self.max_block_range) {
            (_, BlockRangeLimit::Unlimited) => page_to,
            (QueryOrder::Ascending, BlockRangeLimit::Bounded(limit)) => {
                page_from.saturating_add(limit.get() - 1).min(page_to)
            }
            (QueryOrder::Descending, BlockRangeLimit::Bounded(limit)) => {
                page_from.saturating_sub(limit.get() - 1).max(page_to)
            }
        };
        let (from, to) = self
            .window_executor
            .primary_id_range(
                Q::family(),
                page_from.min(scan_end),
                page_from.max(scan_end),
            )
            .await?;

        let (items, target_block) = if from < to {
            self.scan_primary(query, from..to).await?
        } else {
            (Vec::new(), None)
        };

        let data = self.assemble_page_data(query, items).await?;

        Ok(QueryExecutionPage {
            indexed_start: self.indexed_start,
            from_block: page_from,
            to_block: page_to,
            cursor_block: target_block.unwrap_or(scan_end),
            data,
        })
    }

    async fn assemble_page_data<Q: QueryFamily>(
        &self,
        query: &Q,
        items: Vec<Q::Item>,
    ) -> QueryResult<QueryPageData<FullQueryPageSchema>> {
        let TransactionRelations {
            transactions,
            blocks,
        } = query.relations();

        let mut data = QueryPageData {
            blocks: blocks.then(Box::default),
            transactions: transactions.then(Box::default),
            logs: None,
            traces: None,
            transfers: None,
        };

        let (related_blocks, related_transactions): (BTreeSet<_>, BTreeSet<_>) = items
            .iter()
            .flat_map(|item| query.relation_keys(item))
            .partition_map(|key| match key {
                RelationKey::Block(number) => Either::Left(number),
                RelationKey::Transaction { block, index } => Either::Right((block, index)),
            });

        let related_block_candidates = related_blocks
            .into_iter()
            .map(|block| BlockCandidate {
                block,
                primary_id: block,
            })
            .collect::<BTreeSet<_>>();

        let related_transaction_blocks = related_transactions
            .iter()
            .map(|(block, _)| *block)
            .collect::<BTreeSet<_>>();

        let related_transaction_metadata = self
            .window_executor
            .metadata
            .family
            .get_many(
                &related_transaction_blocks
                    .iter()
                    .map(|&block_height| MetadataFamilyKey {
                        family: Family::Transaction,
                        block_height,
                    })
                    .collect::<Box<[_]>>(),
            )
            .await?;

        let related_transaction_metadata = related_transaction_blocks
            .into_iter()
            .zip(related_transaction_metadata)
            .collect::<BTreeMap<_, _>>();

        let related_transaction_candidates = related_transactions
            .into_iter()
            .map(|(block, index)| {
                let metadata = related_transaction_metadata
                    .get(&block)
                    .and_then(Option::as_ref)
                    .ok_or(QueryError::MissingData(
                        "missing transaction block metadata",
                    ))?;

                if index >= metadata.count {
                    return Err(QueryError::InvalidRequest("transaction index out of range"));
                }

                Ok(BlockCandidate {
                    block,
                    primary_id: metadata.first_primary_id.as_u64() + u64::from(index),
                })
            })
            .collect::<QueryResult<BTreeSet<_>>>()?;

        query.update_page_data(&mut data, items.into_boxed_slice())?;

        if !related_block_candidates.is_empty() {
            data.blocks = Some(
                self.load_related_in_batches(
                    &BlockQuery::new(BlockQueryFilter::default()),
                    related_block_candidates,
                )
                .await?,
            );
        }

        if !related_transaction_candidates.is_empty() {
            data.transactions = Some(
                self.load_related_in_batches(
                    &TxQuery::new(TxQueryFilter::default(), BlockRelations::default()),
                    related_transaction_candidates,
                )
                .await?,
            );
        }

        Ok(data)
    }

    async fn scan_primary<Q: QueryFamily>(
        &self,
        query: &Q,
        range: Range<u64>,
    ) -> QueryResult<(Vec<Q::Item>, Option<u64>)> {
        let candidates = BitmapCandidateStream::new(
            self.window_executor.bitmap,
            Q::family(),
            query.bitmap_filter(),
            range.start,
            range.end,
            self.order,
            u64::try_from(self.candidate_batch_max_size.get()).expect("usize fits in u64"),
        );

        let mut loaded = candidates
            .map(|result| async {
                let ranges = result?;
                let block_candidates = self
                    .window_executor
                    .resolve_ranges(Q::family(), &ranges)
                    .await?;
                self.window_executor
                    .load_candidates(query, block_candidates, self.target)
                    .await
            })
            .buffered(self.candidate_batch_load_max_concurrency.get());

        let mut items = Vec::new();
        let target_index = self.target.get() - 1;
        while let Some(batch) = loaded.next().await.transpose()? {
            items.extend(batch.items);

            let Some(target_item) = items.get(target_index) else {
                continue;
            };
            let target_block = Q::block_number(target_item);

            if batch
                .last_candidate_block_number
                .is_some_and(|block| block != target_block)
            {
                let target_tail_len = items[target_index..]
                    .partition_point(|item| Q::block_number(item) == target_block);

                items.truncate(target_index + target_tail_len);

                break;
            }
        }

        let target_block = items.get(target_index).map(Q::block_number);
        Ok((items, target_block))
    }

    async fn load_related_in_batches<Q: QueryFamily>(
        &self,
        query: &Q,
        candidates: BTreeSet<BlockCandidate>,
    ) -> QueryResult<Box<[Q::Item]>> {
        let mut candidates = self.order.iterate(candidates);

        let batches = std::iter::from_fn(|| {
            let batch = candidates
                .by_ref()
                .take(self.candidate_batch_max_size.get())
                .collect::<BTreeSet<_>>();
            (!batch.is_empty()).then_some(batch)
        });

        let items = stream::iter(batches)
            .map(|batch| {
                self.window_executor
                    .load_candidates(query, batch, NonZeroUsize::MAX)
            })
            .buffered(self.candidate_batch_load_max_concurrency.get())
            .map_ok(
                |LoadedCandidates {
                     items,
                     last_candidate_block_number: _,
                 }| items.into_vec(),
            )
            .try_concat()
            .await?;

        Ok(items.into_boxed_slice())
    }
}

struct QueryWindowExecutor<'a, BM, MM, PM, PB>
where
    BM: BlobTable,
    MM: MetaStore,
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    bitmap: &'a BitmapTables<BM, MM>,
    metadata: &'a MetadataTables<MM>,
    payload: PayloadReader<'a, PM, PB>,
    order: QueryOrder,
}

impl<'a, BM, MM, PM, PB> QueryWindowExecutor<'a, BM, MM, PM, PB>
where
    BM: BlobTable,
    MM: MetaStore,
    PM: MetaStore,
    PB: PartitionedBlobTable<Key = PayloadKey, Item = PayloadItem>,
{
    async fn primary_id_range(
        &self,
        family: Family,
        from_block: u64,
        to_block: u64,
    ) -> QueryResult<(u64, u64)> {
        let keys = [from_block, to_block].map(|block_height| MetadataFamilyKey {
            family,
            block_height,
        });
        let keys = if from_block == to_block {
            &keys[..1]
        } else {
            &keys[..]
        };
        tracing::debug!(
            ?family,
            from_block,
            to_block,
            table = "metadata_family",
            "dispatch range bound read"
        );
        let bounds = self.metadata.family.get_many(keys).await?;
        let from = bounds
            .first()
            .and_then(Option::as_ref)
            .ok_or(QueryError::MissingData("missing family metadata"))?;
        let to = bounds
            .last()
            .and_then(Option::as_ref)
            .ok_or(QueryError::MissingData("missing family metadata"))?;
        let start = from.first_primary_id.as_u64();
        let last_start = to.first_primary_id.as_u64();
        if from_block != to_block
            && last_start
                .checked_sub(start)
                .is_none_or(|distance| distance < u64::from(from.count))
        {
            return Err(QueryError::Corrupted(
                "overlapping or inverted family ranges",
            ));
        }
        let end = last_start
            .checked_add(u64::from(to.count))
            .ok_or(QueryError::Corrupted("family range end overflows"))?;
        Ok((start, end))
    }

    async fn load_candidates<Q>(
        &self,
        query: &Q,
        block_candidates: BTreeSet<BlockCandidate>,
        target: NonZeroUsize,
    ) -> QueryResult<LoadedCandidates<Q::Item>>
    where
        Q: QueryFamily,
    {
        let last_candidate_block_number = match self.order {
            QueryOrder::Ascending => block_candidates.last(),
            QueryOrder::Descending => block_candidates.first(),
        }
        .map(|candidate| candidate.block);

        let mut items = Vec::new();
        let family = Q::family();
        let ids = block_candidates
            .iter()
            .map(|candidate| candidate.primary_id)
            .collect::<Box<[_]>>();
        let rows = self.payload.read_many(family, &ids).await?;

        let payload_items = block_candidates
            .iter()
            .map(|candidate| {
                let bytes = rows
                    .get(&candidate.primary_id)
                    .ok_or(QueryError::MissingData("missing payload"))?;
                Ok::<_, QueryError>((candidate, query.decode(&mut bytes.as_ref())?))
            })
            .collect::<QueryResult<Vec<_>>>()?;

        let block_numbers = block_candidates
            .iter()
            .map(|candidate| candidate.block)
            .collect::<BTreeSet<_>>();
        let family_keys = block_numbers
            .iter()
            .map(|&block_height| MetadataFamilyKey {
                family,
                block_height,
            })
            .collect::<Vec<_>>();
        let hash_keys = block_numbers
            .iter()
            .map(|&block_height| MetadataBlockHashKey { block_height })
            .collect::<Vec<_>>();
        tracing::debug!(
            ?family,
            blocks = block_numbers.len(),
            tables = "metadata_family,metadata_block_hash",
            "dispatch block context reads"
        );
        let (family_metadata, block_hashes) = futures::try_join!(
            self.metadata.family.get_many(&family_keys),
            self.metadata.block_hash.get_many(&hash_keys),
        )?;
        let block_contexts = block_numbers
            .into_iter()
            .zip(std::iter::zip(family_metadata, block_hashes))
            .map(|(block_height, (family_metadata, block_hash))| {
                let family_metadata =
                    family_metadata.ok_or(QueryError::MissingData("missing family metadata"))?;
                let MetadataBlockHashValue(block_hash) =
                    block_hash.ok_or(QueryError::MissingData("missing block hash"))?;
                Ok((block_height, (block_hash, family_metadata)))
            })
            .collect::<QueryResult<BTreeMap<_, _>>>()?;

        let mut target_block = None;

        for (candidate, payload_item) in self.order.iterate(payload_items) {
            if target_block.is_some_and(|block| candidate.block != block) {
                break;
            }

            let (block_hash, family_metadata) = block_contexts
                .get(&candidate.block)
                .ok_or(QueryError::MissingData("missing block context"))?;

            let offset = candidate
                .primary_id
                .checked_sub(family_metadata.first_primary_id.as_u64());
            if offset.is_none_or(|offset| offset >= u64::from(family_metadata.count)) {
                return Err(QueryError::Corrupted(
                    "candidate ID outside its block's family range",
                ));
            }

            let item = query.item(
                payload_item,
                *block_hash,
                candidate.block,
                family_metadata,
                candidate.primary_id,
            )?;

            if query.matches(&item) {
                items.push(item);
            }

            if target_block.is_none() && items.len() >= target.get() {
                target_block = Some(candidate.block);
            }
        }

        Ok(LoadedCandidates {
            items: items.into_boxed_slice(),
            last_candidate_block_number,
        })
    }

    async fn resolve_ranges(
        &self,
        family: Family,
        ranges: &[Range<u64>],
    ) -> QueryResult<BTreeSet<BlockCandidate>> {
        let (Some(first), Some(last)) = (ranges.first(), ranges.last()) else {
            return Ok(BTreeSet::new());
        };
        let primary_ids = ranges.iter().cloned().flatten();

        match family {
            Family::BlockHeader => {
                return Ok(primary_ids
                    .map(|block| BlockCandidate {
                        block,
                        primary_id: block,
                    })
                    .collect());
            }
            Family::Transaction | Family::Log | Family::Trace => {}
        }

        let (start_key, _) = self
            .metadata
            .family_block_index
            .seek_le(&MetadataFamilyBlockIndexKey {
                family,
                first_primary_id: first.start.min(last.start),
            })
            .await?
            .ok_or(QueryError::MissingData("missing family block index"))?;

        let entries = self
            .metadata
            .family_block_index
            .scan(
                &start_key,
                &MetadataFamilyBlockIndexKey {
                    family,
                    first_primary_id: first.end.max(last.end) - 1,
                },
                MetaScanOrder::Ascending,
                None,
            )
            .await?;

        primary_ids
            .map(|primary_id| {
                let index = entries
                    .partition_point(|(key, _)| key.first_primary_id <= primary_id)
                    .checked_sub(1)
                    .ok_or(QueryError::MissingData("missing family block index"))?;

                Ok(BlockCandidate {
                    block: entries[index].1.block_height,
                    primary_id,
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct BlockCandidate {
    block: u64,
    primary_id: u64,
}

struct LoadedCandidates<T> {
    items: Box<[T]>,
    last_candidate_block_number: Option<u64>,
}
