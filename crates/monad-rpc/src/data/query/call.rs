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

use alloy_primitives::{Address, Bytes, B256, U256, U64};
use monad_query_read::StoredTraceQueryItem;
use monad_query_types::CallKind;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CallQueryField {
    BlockHash,
    BlockNumber,
    Error,
    From,
    Gas,
    GasUsed,
    Input,
    Output,
    Reverted,
    To,
    TraceAddress,
    TransactionHash,
    TransactionIndex,
    Type,
    Value,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallQueryItem {
    pub block_hash: Option<B256>,
    pub block_number: Option<U64>,
    pub error: Option<Option<String>>,
    pub from: Option<Address>,
    pub gas: Option<U64>,
    pub gas_used: Option<U64>,
    pub input: Option<Bytes>,
    pub output: Option<Bytes>,
    pub reverted: Option<bool>,
    pub to: Option<Option<Address>>,
    pub trace_address: Option<Vec<u32>>,
    pub transaction_hash: Option<B256>,
    pub transaction_index: Option<U64>,
    #[serde(rename = "type")]
    pub typ: Option<&'static str>,
    pub value: Option<U256>,
}

impl CallQueryItem {
    pub(super) fn project(
        block_hash: B256,
        block_number: u64,
        trace: StoredTraceQueryItem,
        selected: impl Fn(CallQueryField) -> bool,
    ) -> Self {
        let StoredTraceQueryItem {
            transaction_hash,
            transaction_index,
            trace_address,
            r#type,
            from,
            to,
            value,
            gas,
            gas_used,
            input,
            output,
            status,
            reverted,
        } = trace;

        Self {
            block_hash: selected(CallQueryField::BlockHash).then_some(block_hash),
            block_number: selected(CallQueryField::BlockNumber).then(|| U64::from(block_number)),
            error: selected(CallQueryField::Error).then(|| {
                (status != 0).then(|| {
                    alloy_sol_types::decode_revert_reason(&output)
                        .unwrap_or_else(|| "execution reverted".to_owned())
                })
            }),
            from: selected(CallQueryField::From).then_some(from),
            gas: selected(CallQueryField::Gas).then(|| U64::from(gas)),
            gas_used: selected(CallQueryField::GasUsed).then(|| U64::from(gas_used)),
            input: selected(CallQueryField::Input).then_some(input),
            output: selected(CallQueryField::Output).then_some(output),
            reverted: selected(CallQueryField::Reverted).then_some(reverted),
            to: selected(CallQueryField::To).then_some(to),
            trace_address: selected(CallQueryField::TraceAddress).then(|| trace_address.into_vec()),
            transaction_hash: selected(CallQueryField::TransactionHash).then_some(transaction_hash),
            transaction_index: selected(CallQueryField::TransactionIndex)
                .then(|| U64::from(transaction_index)),
            typ: selected(CallQueryField::Type).then(|| call_kind(r#type)),
            value: selected(CallQueryField::Value).then_some(value),
        }
    }
}

fn call_kind(value: CallKind) -> &'static str {
    match value {
        CallKind::Call => "CALL",
        CallKind::StaticCall => "STATICCALL",
        CallKind::DelegateCall => "DELEGATECALL",
        CallKind::CallCode => "CALLCODE",
        CallKind::Create => "CREATE",
        CallKind::Create2 => "CREATE2",
        CallKind::SelfDestruct => "SELFDESTRUCT",
    }
}
