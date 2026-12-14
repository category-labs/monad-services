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
    collections::VecDeque,
    ops::Range,
    pin::Pin,
    task::{Context as TaskContext, Poll},
};

use futures::Stream;
use monad_query_schema::{family::Family, tables::bitmap::BitmapTables};
use monad_query_types::{
    store::{blob::table::BlobTable, meta::MetaStore},
    QueryError, QueryResult,
};
use pin_project_lite::pin_project;

use super::BitmapFilter;
use crate::request::QueryOrder;

mod all;
mod any;
mod value;

use self::value::BitmapCandidateValueStream;
pub(crate) use self::{all::BitmapCandidateAllStream, any::BitmapCandidateAnyStream};

#[derive(Clone, Copy)]
pub(crate) struct BitmapCandidateStreamContext<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    pub(crate) tables: &'a BitmapTables<BM, SM>,
    pub(crate) family: Family,
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) order: QueryOrder,
}

pub(crate) trait BitmapCandidateSubStream<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        context: &BitmapCandidateStreamContext<'a, BM, SM>,
    ) -> Poll<Option<QueryResult<Box<[Range<u64>]>>>>;
}

pin_project! {
    #[project = BitmapCandidateStreamProj]
    pub(crate) struct BitmapCandidateStream<'a, BM, SM>
    where
        BM: BlobTable,
        SM: MetaStore,
    {
        context: BitmapCandidateStreamContext<'a, BM, SM>,
        max_batch_size: u64,
        pending: VecDeque<Range<u64>>,
        pending_error: Option<QueryError>,
        #[pin]
        kind: BitmapCandidateStreamKind<'a, BM, SM>,
    }
}

pin_project! {
    #[project = BitmapCandidateStreamKindProj]
    pub(crate) enum BitmapCandidateStreamKind<'a, BM, SM>
    where
        BM: BlobTable,
        SM: MetaStore,
    {
        Value { #[pin] stream: BitmapCandidateValueStream<'a, BM, SM> },
        Any { #[pin] stream: BitmapCandidateAnyStream<'a, BM, SM> },
        All { #[pin] stream: BitmapCandidateAllStream<'a, BM, SM> },
    }
}

impl<'a, BM, SM> BitmapCandidateStream<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    pub(crate) fn new(
        tables: &'a BitmapTables<BM, SM>,
        family: Family,
        filter: BitmapFilter,
        from: u64,
        to: u64,
        order: QueryOrder,
        max_batch_size: u64,
    ) -> Self {
        let context = BitmapCandidateStreamContext {
            tables,
            family,
            from,
            to,
            order,
        };
        Self {
            kind: BitmapCandidateStreamKind::from_filter(filter),
            context,
            max_batch_size,
            pending: VecDeque::new(),
            pending_error: None,
        }
    }
}

impl<'a, BM, SM> BitmapCandidateStreamKind<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    fn from_filter(filter: BitmapFilter) -> Self {
        match filter {
            BitmapFilter::Value(filter) => Self::Value {
                stream: BitmapCandidateValueStream::new(filter),
            },
            BitmapFilter::Any(filters) => Self::Any {
                stream: BitmapCandidateAnyStream::new(filters),
            },
            BitmapFilter::All(filters) => Self::All {
                stream: BitmapCandidateAllStream::new(filters),
            },
        }
    }
}

impl<'a, BM, SM> BitmapCandidateSubStream<'a, BM, SM> for BitmapCandidateStreamKind<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        context: &BitmapCandidateStreamContext<'a, BM, SM>,
    ) -> Poll<Option<QueryResult<Box<[Range<u64>]>>>> {
        match self.project() {
            BitmapCandidateStreamKindProj::Value { stream } => stream.poll_next(cx, context),
            BitmapCandidateStreamKindProj::Any { stream } => stream.poll_next(cx, context),
            BitmapCandidateStreamKindProj::All { stream } => stream.poll_next(cx, context),
        }
    }
}

impl<'a, BM, SM> Stream for BitmapCandidateStream<'a, BM, SM>
where
    BM: BlobTable,
    SM: MetaStore,
{
    type Item = QueryResult<Box<[Range<u64>]>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let BitmapCandidateStreamProj {
            context,
            max_batch_size,
            pending,
            pending_error,
            mut kind,
        } = self.project();

        if let Some(error) = pending_error.take() {
            return Poll::Ready(Some(Err(error)));
        }

        let mut batch = Vec::new();
        let mut window = None;

        loop {
            let Some(range) = pending.pop_front() else {
                match kind.as_mut().poll_next(cx, context) {
                    Poll::Ready(Some(Ok(ranges))) => pending.extend(ranges),
                    status if batch.is_empty() => return status,
                    Poll::Ready(Some(Err(error))) => {
                        *pending_error = Some(error);
                        break;
                    }
                    Poll::Pending | Poll::Ready(None) => break,
                }

                continue;
            };

            let window = window.get_or_insert_with(|| match context.order {
                QueryOrder::Ascending => range.start..range.start.saturating_add(*max_batch_size),
                QueryOrder::Descending => range.end.saturating_sub(*max_batch_size)..range.end,
            });

            let part = range.start.max(window.start)..range.end.min(window.end);

            if part.is_empty() {
                pending.push_front(range);
                break;
            }

            if part.start > range.start {
                pending.push_front(range.start..part.start);
            } else if part.end < range.end {
                pending.push_front(part.end..range.end);
            }

            let full = match context.order {
                QueryOrder::Ascending => part.end == window.end,
                QueryOrder::Descending => part.start == window.start,
            };

            batch.push(part);

            if full {
                break;
            }
        }

        Poll::Ready(Some(Ok(batch.into_boxed_slice())))
    }
}
