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

use monad_query_schema::family::Family;
use monad_query_schema::{
    bitmap::{BitmapFilterKey, BitmapFilterValue},
    tables::{bitmap::index::BitmapIndexKey, bitmap::BitmapTables},
};
use monad_query_types::{
    store::{blob::table::BlobTable, meta::MetaStore},
    QueryResult,
};
use roaring::RoaringBitmap;

/// Bitmap results in their storage representation: page base plus local IDs.
#[derive(Debug, Default)]
pub(crate) struct BitmapPageSet {
    pub(crate) pages: Vec<(u64, RoaringBitmap)>,
}

impl BitmapPageSet {
    pub(crate) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.pages
            .iter()
            .flat_map(|(base, bitmap)| bitmap.iter().map(move |id| *base + u64::from(id)))
    }
}

pub struct BitmapPageReader<'a, M: BlobTable, S: MetaStore> {
    tables: &'a BitmapTables<M, S>,
}

impl<'a, M: BlobTable, S: MetaStore> BitmapPageReader<'a, M, S> {
    pub fn new(tables: &'a BitmapTables<M, S>) -> Self {
        Self { tables }
    }

    pub async fn read(
        &self,
        family: Family,
        filter: &BitmapFilterValue,
        page: u64,
    ) -> QueryResult<RoaringBitmap> {
        Ok(self
            .tables
            .index
            .get(&BitmapIndexKey {
                family,
                filter: BitmapFilterKey {
                    value: filter.clone(),
                },
                page,
            })
            .await?
            .map_or_else(RoaringBitmap::new, |value| value.bitmap))
    }
}
