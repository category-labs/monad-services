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

use std::collections::{HashMap, HashSet};

use alloy_primitives::B256;
use alloy_rpc_types::eth::Filter;
use serde::{Deserialize, Serialize};

use crate::types::eth_json::FixedData;

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy, Deserialize, Serialize)]
pub struct SubscriptionId(pub FixedData<16>);

impl SubscriptionId {
    pub(crate) fn new(value: [u8; 16]) -> Self {
        Self(FixedData(value))
    }
}

#[derive(Default)]
pub(crate) struct Subscriptions {
    new_heads: HashSet<SubscriptionId>,
    monad_new_heads: HashSet<SubscriptionId>,
    logs: HashMap<SubscriptionId, Filter>,
    monad_logs: HashMap<SubscriptionId, Filter>,
    transaction_receipts: HashMap<SubscriptionId, Option<Vec<B256>>>,
    monad_transaction_receipts: HashMap<SubscriptionId, Option<Vec<B256>>>,
}

impl Subscriptions {
    pub(crate) fn add_new_heads(&mut self, id: SubscriptionId) {
        self.new_heads.insert(id);
    }

    pub(crate) fn add_monad_new_heads(&mut self, id: SubscriptionId) {
        self.monad_new_heads.insert(id);
    }

    pub(crate) fn add_logs(&mut self, id: SubscriptionId, filter: Filter) {
        self.logs.insert(id, filter);
    }

    pub(crate) fn add_monad_logs(&mut self, id: SubscriptionId, filter: Filter) {
        self.monad_logs.insert(id, filter);
    }

    pub(crate) fn add_transaction_receipts(
        &mut self,
        id: SubscriptionId,
        transaction_hashes: Option<Vec<B256>>,
    ) {
        self.transaction_receipts.insert(id, transaction_hashes);
    }

    pub(crate) fn add_monad_transaction_receipts(
        &mut self,
        id: SubscriptionId,
        transaction_hashes: Option<Vec<B256>>,
    ) {
        self.monad_transaction_receipts
            .insert(id, transaction_hashes);
    }

    pub(crate) fn len(&self) -> usize {
        self.new_heads.len()
            + self.monad_new_heads.len()
            + self.logs.len()
            + self.monad_logs.len()
            + self.transaction_receipts.len()
            + self.monad_transaction_receipts.len()
    }

    pub(crate) fn iter_new_heads(&self) -> impl Iterator<Item = &SubscriptionId> {
        self.new_heads.iter()
    }

    pub(crate) fn iter_monad_new_heads(&self) -> impl Iterator<Item = &SubscriptionId> {
        self.monad_new_heads.iter()
    }

    pub(crate) fn iter_logs(&self) -> impl Iterator<Item = (&SubscriptionId, &Filter)> {
        self.logs.iter()
    }

    pub(crate) fn iter_monad_logs(&self) -> impl Iterator<Item = (&SubscriptionId, &Filter)> {
        self.monad_logs.iter()
    }

    pub(crate) fn iter_transaction_receipts(
        &self,
    ) -> impl Iterator<Item = (&SubscriptionId, &Option<Vec<B256>>)> {
        self.transaction_receipts.iter()
    }

    pub(crate) fn iter_monad_transaction_receipts(
        &self,
    ) -> impl Iterator<Item = (&SubscriptionId, &Option<Vec<B256>>)> {
        self.monad_transaction_receipts.iter()
    }

    pub(crate) fn remove(&mut self, id: SubscriptionId) -> bool {
        if self.new_heads.remove(&id) {
            return true;
        }
        if self.monad_new_heads.remove(&id) {
            return true;
        }
        if self.logs.remove(&id).is_some() {
            return true;
        }
        if self.monad_logs.remove(&id).is_some() {
            return true;
        }
        if self.transaction_receipts.remove(&id).is_some() {
            return true;
        }
        self.monad_transaction_receipts.remove(&id).is_some()
    }
}
