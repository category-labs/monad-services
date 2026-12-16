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

use alloy_primitives::{Address, FixedBytes};
use monad_query_read::{TraceQueryItem as ReadTraceQueryItem, TraceQueryRequestFilter};
use serde::Deserialize;

use super::{call::CallQueryItem, FilterValues, QueryFieldSelection, QueryFilter};

pub(super) fn map_item(item: ReadTraceQueryItem, fields: &QueryFieldSelection) -> CallQueryItem {
    let ReadTraceQueryItem {
        block_hash,
        block_number,
        trace,
    } = item;

    CallQueryItem::project(block_hash, block_number, trace, |field| {
        fields.traces_selected(field)
    })
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct TraceFilter {
    pub from: QueryFilter<FilterValues<Address>>,
    pub to: QueryFilter<FilterValues<Address>>,
    pub selector: QueryFilter<FilterValues<FixedBytes<4>>>,
    pub include_reverted: bool,
}

impl TraceFilter {
    pub fn into_query_filter(self) -> TraceQueryRequestFilter {
        TraceQueryRequestFilter {
            from: self.from.0.map(|value| value.0),
            to: self.to.0.map(|value| value.0),
            selector: self
                .selector
                .0
                .map(|value| value.0.into_iter().map(|selector| selector.0).collect()),
            include_reverted: self.include_reverted,
        }
    }
}
