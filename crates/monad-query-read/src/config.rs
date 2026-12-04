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

use std::num::{NonZeroU64, NonZeroUsize};

#[derive(Debug, Clone, Copy)]
pub struct QueryReaderConfig {
    pub limits: QueryLimits,
    pub candidate_batch_load_max_concurrency: NonZeroUsize,
    pub candidate_batch_max_size: NonZeroUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLimits {
    pub max_target: NonZeroUsize,
    pub max_block_range: BlockRangeLimit,
}

impl QueryLimits {
    pub const UNLIMITED: Self = Self {
        max_target: NonZeroUsize::MAX,
        max_block_range: BlockRangeLimit::Unlimited,
    };

    pub const fn new(max_target: NonZeroUsize, max_block_range: BlockRangeLimit) -> Self {
        Self {
            max_target,
            max_block_range,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockRangeLimit {
    Unlimited,
    Bounded(NonZeroU64),
}

impl BlockRangeLimit {
    pub const fn from_u64(value: u64) -> Self {
        match NonZeroU64::new(value) {
            Some(limit) => Self::Bounded(limit),
            None => Self::Unlimited,
        }
    }
}

impl std::fmt::Display for BlockRangeLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unlimited => f.write_str("unlimited"),
            Self::Bounded(limit) => limit.fmt(f),
        }
    }
}
