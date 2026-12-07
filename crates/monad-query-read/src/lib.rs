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

#![recursion_limit = "256"]

use alloy_primitives::{B256, U64};
pub use monad_query_schema::family::StoredTraceQueryItem;
pub use monad_query_types::QueryResult;
use serde::Serialize;

pub use self::{
    config::{BlockRangeLimit, QueryLimits, QueryReaderConfig},
    query::family::{
        block::{BlockQueryFilter, BlockQueryItem, BlockQueryRequest},
        log::{LogQueryFilter, LogQueryItem, QueryLogsRequest},
        trace::{TraceQueryItem, TraceQueryRequest, TraceQueryRequestFilter},
        transaction::{QueryTransactionsRequest, TxQueryFilter, TxQueryItem},
        transfer::{TransferQueryFilter, TransferQueryItem, TransferQueryRequest},
        BlockRelations, TransactionRelations,
    },
    request::{QueryBound, QueryEnvelope, QueryOrder},
};

mod bitmap;
mod config;
mod payload;
mod query;
mod request;

pub trait QueryPageSchema {
    type Block;
    type Transaction;
    type Log;
    type Trace;
    type Transfer;
}

pub struct FullQueryPageSchema;

impl QueryPageSchema for FullQueryPageSchema {
    type Block = BlockQueryItem;
    type Transaction = TxQueryItem;
    type Log = LogQueryItem;
    type Trace = TraceQueryItem;
    type Transfer = TransferQueryItem;
}

#[serde_with::skip_serializing_none]
#[derive(Serialize)]
#[serde(bound(
    serialize = "S::Block: Serialize, S::Transaction: Serialize, S::Log: Serialize, S::Trace: Serialize, S::Transfer: Serialize"
))]
pub struct QueryPageData<S: QueryPageSchema> {
    pub blocks: Option<Box<[S::Block]>>,
    pub transactions: Option<Box<[S::Transaction]>>,
    pub logs: Option<Box<[S::Log]>>,
    pub traces: Option<Box<[S::Trace]>>,
    pub transfers: Option<Box<[S::Transfer]>>,
}

impl<S: QueryPageSchema> QueryPageData<S> {
    pub fn map<T: QueryPageSchema>(
        self,
        blocks: impl FnMut(S::Block) -> T::Block,
        transactions: impl FnMut(S::Transaction) -> T::Transaction,
        logs: impl FnMut(S::Log) -> T::Log,
        traces: impl FnMut(S::Trace) -> T::Trace,
        transfers: impl FnMut(S::Transfer) -> T::Transfer,
    ) -> QueryPageData<T> {
        QueryPageData {
            blocks: map_items(self.blocks, blocks),
            transactions: map_items(self.transactions, transactions),
            logs: map_items(self.logs, logs),
            traces: map_items(self.traces, traces),
            transfers: map_items(self.transfers, transfers),
        }
    }
}

fn map_items<T, U>(items: Option<Box<[T]>>, map: impl FnMut(T) -> U) -> Option<Box<[U]>> {
    items.map(|items| items.into_vec().into_iter().map(map).collect())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(bound(serialize = "QueryPageData<S>: Serialize"))]
pub struct QueryPage<S: QueryPageSchema = FullQueryPageSchema> {
    pub from_block: BlockRef,
    pub to_block: BlockRef,
    pub cursor_block: BlockRef,
    pub data: QueryPageData<S>,
}

impl<S: QueryPageSchema> QueryPage<S> {
    pub fn map<T: QueryPageSchema>(
        self,
        blocks: impl FnMut(S::Block) -> T::Block,
        transactions: impl FnMut(S::Transaction) -> T::Transaction,
        logs: impl FnMut(S::Log) -> T::Log,
        traces: impl FnMut(S::Trace) -> T::Trace,
        transfers: impl FnMut(S::Transfer) -> T::Transfer,
    ) -> QueryPage<T> {
        QueryPage {
            from_block: self.from_block,
            to_block: self.to_block,
            cursor_block: self.cursor_block,
            data: self.data.map(blocks, transactions, logs, traces, transfers),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockRef {
    pub number: U64,
    pub hash: B256,
    pub parent_hash: B256,
}
