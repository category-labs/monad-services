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

use std::{pin::pin, time::Duration};

use alloy_consensus::Transaction;
use alloy_primitives::{Address, FixedBytes};
use alloy_rpc_types::Filter;
use monad_exec_events::BlockCommitState;
use monad_rpc_docs::rpc;
use monad_transaction::TxEnvelope;
use monad_triedb_utils::triedb_env::Triedb;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, trace, warn};

use crate::{
    data::DataProvider,
    event::{EventServerClient, EventServerEvent},
    txpool::{EthTxPoolBridgeClient, TxStatus},
    types::{
        eth_json::{
            BlockTagOrHash, BlockTags, EthHash, MonadLog, MonadTransaction,
            MonadTransactionReceipt, Quantity, UnformattedData,
        },
        jsonrpc::{ChainStateResultMap, ErrorCode, JsonRpcError, JsonRpcResult},
    },
};

pub enum FilterError {
    InvalidBlockRange,
    RangeTooLarge,
}

impl From<FilterError> for JsonRpcError {
    fn from(e: FilterError) -> Self {
        match e {
            FilterError::InvalidBlockRange => {
                JsonRpcError::with_message(ErrorCode::InvalidParams, "invalid block range")
            }
            FilterError::RangeTooLarge => {
                JsonRpcError::with_message(ErrorCode::InvalidParams, "block range too large")
            }
        }
    }
}

#[derive(Serialize, Debug, schemars::JsonSchema)]
pub struct MonadEthGetLogsResult(pub Vec<MonadLog>);

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MonadEthGetLogsParams {
    #[schemars(schema_with = "schema_for_filter")]
    filters: Filter,
}

fn schema_for_filter(_: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
    schemars::schema_for_value!(Filter::new().from_block(0).to_block(1).address(
        "0xAc4b3DacB91461209Ae9d41EC517c2B9Cb1B7DAF"
            .parse::<Address>()
            .unwrap()
    ))
    .schema
    .into()
}

#[rpc(
    method = "eth_getLogs",
    ignore = "max_response_size,max_block_range,use_eth_get_logs_index,dry_run_get_logs_index,max_finalized_block_cache_len"
)]
#[allow(non_snake_case)]
/// Returns an array of all logs matching filter with given id.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn monad_eth_getLogs<T: Triedb>(
    data_provider: &DataProvider<T>,
    max_response_size: u32,
    max_block_range: u64,
    p: MonadEthGetLogsParams,
    use_eth_get_logs_index: bool,
    dry_run_get_logs_index: bool,
    max_finalized_block_cache_len: u64,
) -> JsonRpcResult<MonadEthGetLogsResult> {
    trace!("monad_eth_getLogs: {p:?}");

    let MonadEthGetLogsParams { filters } = p;

    let logs = data_provider
        .get_logs(
            filters,
            max_response_size,
            max_block_range,
            use_eth_get_logs_index,
            dry_run_get_logs_index,
            max_finalized_block_cache_len,
        )
        .await?;

    Ok(MonadEthGetLogsResult(logs))
}

#[derive(Deserialize, Debug, schemars::JsonSchema)]
pub struct MonadEthSendRawTransactionParams {
    hex_tx: UnformattedData,
}

// TODO: need to support EIP-4844 transactions
#[rpc(
    method = "eth_sendRawTransaction",
    ignore = "tx_pool,ipc,chain_id,allow_unprotected_txs"
)]
#[allow(non_snake_case)]
#[tracing::instrument(level = "debug", skip_all)]
/// Submits a raw transaction. For EIP-4844 transactions, the raw form must be the network form.
/// This means it includes the blobs, KZG commitments, and KZG proofs.
pub async fn monad_eth_sendRawTransaction(
    txpool_bridge_client: &EthTxPoolBridgeClient,
    params: MonadEthSendRawTransactionParams,
    chain_id: u64,
    allow_unprotected_txs: bool,
) -> JsonRpcResult<String> {
    trace!("monad_eth_sendRawTransaction: {params:?}");

    let tx = validate_and_decode_tx(
        &params.hex_tx.0,
        chain_id,
        allow_unprotected_txs,
        JsonRpcError::txn_decode_error,
    )?;

    let tx_hash = *tx.tx_hash();
    debug!(name = "sendRawTransaction", txn_hash = ?tx_hash);
    submit_to_txpool(txpool_bridge_client, tx).await?;

    Ok(tx_hash.to_string())
}

fn validate_and_decode_tx(
    hex_tx: &[u8],
    chain_id: u64,
    allow_unprotected_txs: bool,
    decode_error_fn: impl FnOnce() -> JsonRpcError,
) -> Result<TxEnvelope, JsonRpcError> {
    let tx = TxEnvelope::decode_submission_with_error(hex_tx).map_err(|err| {
        debug!(?err, "eth txn decode failed");
        match err {
            monad_transaction::SubmissionDecodeError::UnsupportedFeature(key) => {
                JsonRpcError::with_message(
                    ErrorCode::UnsupportedTransactionFeature,
                    format!("Unsupported transaction feature 0x{key:02x}"),
                )
            }
            monad_transaction::SubmissionDecodeError::Malformed(_) => decode_error_fn(),
        }
    })?;

    // drop pre EIP-155 transactions if disallowed by the rpc (for user protection purposes)
    if !allow_unprotected_txs && tx.chain_id().is_none() {
        return Err(JsonRpcError::with_message(
            ErrorCode::ServerError,
            "Unprotected transactions (pre-EIP155) are not allowed over RPC".to_string(),
        ));
    }

    if let Some(tx_chain_id) = tx.chain_id() {
        if tx_chain_id != chain_id {
            return Err(JsonRpcError::invalid_chain_id(chain_id, tx_chain_id));
        }
    }

    Ok(tx)
}

async fn submit_to_txpool(
    txpool_bridge_client: &EthTxPoolBridgeClient,
    tx: TxEnvelope,
) -> Result<(), JsonRpcError> {
    let Some(_tx_inflight_guard) = txpool_bridge_client.acquire_tx_inflight_guard() else {
        warn!("txpool overloaded");
        return Err(JsonRpcError::overloaded());
    };

    let (tx_status_recv_send, tx_status_recv_recv) =
        tokio::sync::oneshot::channel::<tokio::sync::watch::Receiver<TxStatus>>();

    if let Err(err) = txpool_bridge_client.try_send(tx, tx_status_recv_send) {
        error!(
            ?err,
            "txpool bridge try_send error after acquiring tx_inflight_guard"
        );
        return Err(JsonRpcError::overloaded());
    }

    let mut tx_status_recv =
        match tokio::time::timeout(Duration::from_secs(1), tx_status_recv_recv).await {
            Ok(Ok(tx_status_recv)) => tx_status_recv,
            Ok(Err(_)) | Err(_) => {
                warn!("txpool bridge not responding, tx status receiver was not sent");
                return Err(JsonRpcError::overloaded());
            }
        };

    match tokio::time::timeout(Duration::from_secs(1), tx_status_recv.changed()).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            // If the tx_status_send was dropped, then the tx was evicted from RPC state
            return match tx_status_recv.borrow().to_owned() {
                TxStatus::Unknown => Err(JsonRpcError::overloaded()),
                TxStatus::Tracked
                | TxStatus::Dropped { .. }
                | TxStatus::Evicted { .. }
                | TxStatus::Committed => Err(JsonRpcError::with_message(
                    ErrorCode::ServerError,
                    "rpc no longer tracking tx".to_string(),
                )),
            };
        }
        Err(_) => {
            // If the changed future times out, RPC should still try returning whatever status it
            // currently has, even if it might be stale.
            warn!("txpool bridge not responding, tx status has not changed");
        }
    }

    let latest_tx_status = tx_status_recv.borrow_and_update().to_owned();

    match latest_tx_status {
        TxStatus::Evicted { reason: _ } => Err(JsonRpcError::with_message(
            ErrorCode::ServerError,
            "rejected".to_string(),
        )),
        TxStatus::Dropped { reason } => Err(JsonRpcError::with_message(
            ErrorCode::ServerError,
            reason.as_user_string(),
        )),
        TxStatus::Tracked | TxStatus::Committed => Ok(()),
        TxStatus::Unknown => {
            warn!("txpool tx status last value was unknown");
            Err(JsonRpcError::overloaded())
        }
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MonadEthSendRawTransactionSyncParams {
    hex_tx: UnformattedData,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[rpc(
    method = "eth_sendRawTransactionSync",
    ignore = "txpool_bridge_client,event_server_client,chain_id,allow_unprotected_txs,eth_send_raw_transaction_sync_default_timeout_ms,eth_send_raw_transaction_sync_max_timeout_ms"
)]
#[allow(non_snake_case)]
#[tracing::instrument(level = "debug", skip_all)]
pub async fn monad_eth_sendRawTransactionSync(
    txpool_bridge_client: &EthTxPoolBridgeClient,
    event_server_client: &EventServerClient,
    params: MonadEthSendRawTransactionSyncParams,
    chain_id: u64,
    allow_unprotected_txs: bool,
    eth_send_raw_transaction_sync_default_timeout_ms: u64,
    eth_send_raw_transaction_sync_max_timeout_ms: u64,
) -> JsonRpcResult<MonadTransactionReceipt> {
    trace!("monad_eth_sendRawTransactionSync: {params:?}");

    let timeout_ms = params
        .timeout_ms
        .filter(|&t| t > 0 && t <= eth_send_raw_transaction_sync_max_timeout_ms)
        .unwrap_or(eth_send_raw_transaction_sync_default_timeout_ms);

    let tx = validate_and_decode_tx(&params.hex_tx.0, chain_id, allow_unprotected_txs, || {
        JsonRpcError::new(ErrorCode::TransactionUnready)
    })?;

    let Ok(mut event_server_subscription) = event_server_client.subscribe() else {
        return Err(JsonRpcError::overloaded());
    };

    let tx_hash = *tx.tx_hash();
    debug!(name = "sendRawTransactionSync", txn_hash = ?tx_hash);
    submit_to_txpool(txpool_bridge_client, tx).await?;

    let mut timeout = pin!(tokio::time::sleep(Duration::from_millis(timeout_ms)));

    loop {
        let result = tokio::select! {
            result = event_server_subscription.recv() => result,

            () = &mut timeout => {
                // EIP-7966: Error code 4 with tx hash in data
                return Err(JsonRpcError::tx_sync_timeout(
                    tx_hash.to_string(),
                    timeout_ms,
                ));
            }
        };

        let Ok(event) = result else {
            return Err(JsonRpcError::overloaded());
        };

        match event {
            EventServerEvent::Gap => {
                return Err(JsonRpcError::overloaded());
            }
            EventServerEvent::Block {
                commit_state,
                header: _,
                transactions,
            } => {
                if commit_state != BlockCommitState::Proposed {
                    continue;
                }

                for (tx, tx_receipt, _) in transactions.iter() {
                    if tx.value().inner.tx_hash() != &tx_hash {
                        continue;
                    }

                    return Ok(MonadTransactionReceipt(tx_receipt.value().clone()));
                }
            }
        }
    }
}

#[derive(Deserialize, Debug, schemars::JsonSchema)]
pub struct MonadEthGetTransactionReceiptParams {
    tx_hash: EthHash,
}

#[rpc(method = "eth_getTransactionReceipt")]
#[allow(non_snake_case)]
/// Returns the receipt of a transaction by transaction hash.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn monad_eth_getTransactionReceipt<T: Triedb>(
    data_provider: &DataProvider<T>,
    params: MonadEthGetTransactionReceiptParams,
) -> JsonRpcResult<Option<MonadTransactionReceipt>> {
    trace!("monad_eth_getTransactionReceipt: {params:?}");

    data_provider
        .get_transaction_receipt(&FixedBytes(params.tx_hash.0))
        .await
        .map_present_and_no_err(MonadTransactionReceipt)
}

#[derive(Deserialize, Debug, schemars::JsonSchema)]
pub struct MonadEthGetTransactionByHashParams {
    tx_hash: EthHash,
}

#[rpc(method = "eth_getTransactionByHash")]
#[allow(non_snake_case)]
/// Returns the information about a transaction requested by transaction hash.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn monad_eth_getTransactionByHash<T: Triedb>(
    data_provider: &DataProvider<T>,
    params: MonadEthGetTransactionByHashParams,
) -> JsonRpcResult<Option<MonadTransaction>> {
    trace!("monad_eth_getTransactionByHash: {params:?}");

    data_provider
        .get_transaction(&FixedBytes(params.tx_hash.0))
        .await
        .map_present_and_no_err(MonadTransaction)
}

#[derive(Deserialize, Debug, schemars::JsonSchema)]
pub struct MonadEthGetTransactionByBlockHashAndIndexParams {
    block_hash: EthHash,
    index: Quantity,
}

#[rpc(method = "eth_getTransactionByBlockHashAndIndex")]
#[allow(non_snake_case)]
#[tracing::instrument(level = "debug", skip_all)]
/// Returns information about a transaction by block hash and transaction index position.
pub async fn monad_eth_getTransactionByBlockHashAndIndex<T: Triedb>(
    data_provider: &DataProvider<T>,
    params: MonadEthGetTransactionByBlockHashAndIndexParams,
) -> JsonRpcResult<Option<MonadTransaction>> {
    trace!("monad_eth_getTransactionByBlockHashAndIndex: {params:?}");

    data_provider
        .get_transaction_with_block_and_index(
            BlockTagOrHash::Hash(params.block_hash),
            params.index.0,
        )
        .await
        .map_present_and_no_err(MonadTransaction)
}

#[derive(Deserialize, Debug, schemars::JsonSchema)]
pub struct MonadEthGetTransactionByBlockNumberAndIndexParams {
    block_tag: BlockTags,
    index: Quantity,
}

#[rpc(method = "eth_getTransactionByBlockNumberAndIndex")]
#[allow(non_snake_case)]
#[tracing::instrument(level = "debug", skip_all)]
/// Returns information about a transaction by block number and transaction index position.
pub async fn monad_eth_getTransactionByBlockNumberAndIndex<T: Triedb>(
    data_provider: &DataProvider<T>,
    params: MonadEthGetTransactionByBlockNumberAndIndexParams,
) -> JsonRpcResult<Option<MonadTransaction>> {
    trace!("monad_eth_getTransactionByBlockNumberAndIndex: {params:?}");

    data_provider
        .get_transaction_with_block_and_index(
            crate::types::eth_json::BlockTagOrHash::BlockTags(params.block_tag),
            params.index.0,
        )
        .await
        .map_present_and_no_err(MonadTransaction)
}

#[cfg(test)]
mod tests {
    use alloy_consensus::{
        SignableTransaction, Transaction as _, TxEip1559, TxEip2930, TxEip4844, TxEip7702, TxLegacy,
    };
    use alloy_eips::{Decodable2718, Encodable2718};
    use alloy_primitives::{Address, FixedBytes, Signature, TxKind, U256};
    use alloy_rlp::Encodable;
    use alloy_signer::SignerSync;
    use alloy_signer_local::PrivateKeySigner;
    use monad_event_ring::SnapshotEventRing;
    use monad_transaction::TxEnvelope;

    use super::{
        monad_eth_sendRawTransaction, monad_eth_sendRawTransactionSync, validate_and_decode_tx,
        MonadEthSendRawTransactionParams, MonadEthSendRawTransactionSyncParams,
    };
    use crate::{
        event::EventServer,
        txpool::EthTxPoolBridgeClient,
        types::{
            eth_json::UnformattedData,
            jsonrpc::{ErrorCode, JsonRpcError},
        },
    };

    fn serialize_tx(tx: impl Encodable + Encodable2718) -> UnformattedData {
        let mut rlp_encoded_tx = Vec::new();
        tx.encode_2718(&mut rlp_encoded_tx);
        UnformattedData(rlp_encoded_tx)
    }

    fn make_tx(
        sender: FixedBytes<32>,
        max_fee_per_gas: u128,
        max_priority_fee_per_gas: u128,
        gas_limit: u64,
        nonce: u64,
        chain_id: u64,
    ) -> TxEnvelope {
        let transaction = TxEip1559 {
            chain_id,
            nonce,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            to: TxKind::Call(Address::repeat_byte(0u8)),
            value: Default::default(),
            access_list: Default::default(),
            input: vec![].into(),
        };

        let signer = PrivateKeySigner::from_bytes(&sender).unwrap();
        let signature = signer
            .sign_hash_sync(&transaction.signature_hash())
            .unwrap();
        transaction.into_signed(signature).into()
    }

    fn rlp_list(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        alloy_rlp::Header {
            list: true,
            payload_length: payload.len(),
        }
        .encode(&mut out);
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn native_submission_returns_canonical_identity_and_rejects_other_framing() {
        use alloy_primitives::keccak256;
        let signer = PrivateKeySigner::from_bytes(&FixedBytes::from([1u8; 32])).unwrap();
        let transaction = monad_transaction::TxMonad {
            chain_id: 20143,
            gas_limit: 21000,
            max_fee_per_gas: 50_000_000_000,
            max_priority_fee_per_gas: 2_000_000_000,
            to: TxKind::Call(signer.address()),
            ..Default::default()
        };
        let signature = signer
            .sign_hash_sync(&transaction.signature_hash())
            .unwrap();
        let submitted = transaction.encode_submission(&signature.into());
        let signed: TxEnvelope = transaction.into_signed(signature).into();
        let decode = |raw: &[u8], chain| {
            super::validate_and_decode_tx(
                raw,
                chain,
                false,
                crate::types::jsonrpc::JsonRpcError::invalid_params,
            )
        };
        let mut outer = &submitted[1..];
        let mut body = alloy_rlp::Header::decode_bytes(&mut outer, true).unwrap();
        let chain = <u64 as alloy_rlp::Decodable>::decode(&mut body).unwrap();
        let mut features = alloy_rlp::Header::decode_bytes(&mut body, true)
            .unwrap()
            .to_vec();
        features.extend_from_slice(&[0xc2, 0x21, 0xc0]);
        let mut fields = alloy_rlp::encode(chain);
        fields.extend_from_slice(&rlp_list(&features));
        fields.push(0xc0);
        let mut unsupported = vec![0x40];
        unsupported.extend_from_slice(&rlp_list(&fields));
        assert_eq!(decode(&unsupported, chain).unwrap_err().code, -32010);
        unsupported.push(0);
        assert_eq!(decode(&unsupported, chain).unwrap_err().code, -32602);
        let decoded = decode(&submitted, 20143).unwrap();
        assert_eq!(decoded, signed);
        assert_eq!(*decoded.hash(), keccak256(signed.encoded_2718()));
        assert_ne!(*decoded.hash(), keccak256(&submitted));
        assert_eq!(decoded.recover_signer().unwrap(), signer.address());
        assert!(decode(&signed.encoded_2718(), 20143).is_err());
        assert!(decode(&submitted, 143).is_err());
        assert!(decode(&[submitted, vec![0xc0]].concat(), 20143).is_err());
    }

    #[test]
    fn native_submission_classifies_features_for_both_raw_send_methods() {
        fn submission(call_keys: &[u8], extra: Option<u8>, with_aux: bool) -> Vec<u8> {
            let call: Vec<_> = call_keys
                .iter()
                .flat_map(|&key| rlp_list(&[key, 0x80]))
                .collect();
            let mut features = vec![
                (1, alloy_rlp::encode(0u64)),
                (2, alloy_rlp::encode(21_000u64)),
                (3, rlp_list(&call)),
                (6, rlp_list(&[0x80, 1, 1])), // parity, r, s
                (7, rlp_list(&[0x80, 1])),    // priority and max fee
            ];
            if let Some(key) = extra {
                features.push((key, rlp_list(&[])));
                features.sort_by_key(|(key, _)| *key);
            }
            let features: Vec<_> = features
                .into_iter()
                .flat_map(|(key, value)| rlp_list(&[vec![key], value].concat()))
                .collect();
            let witness = if with_aux {
                rlp_list(&[1, 0x12])
            } else {
                Vec::new()
            };
            let body = [vec![1], rlp_list(&features), rlp_list(&witness)].concat();
            [vec![monad_transaction::MONAD_TX_TYPE], rlp_list(&body)].concat()
        }

        let call = &[0x08, 0x09, 0x0a][..];
        let partial = &[0x08][..];
        assert!(super::validate_and_decode_tx(
            &submission(call, None, false),
            1,
            true,
            JsonRpcError::txn_decode_error
        )
        .is_ok());
        let sync_error = || JsonRpcError::new(ErrorCode::TransactionUnready);
        for (fields, extra, with_aux, async_code, sync_code) in [
            (call, Some(0x05), false, -32010, -32010),
            (call, Some(0x0d), false, -32010, -32010),
            (partial, Some(0x21), true, -32010, -32010),
            // FLEX_AUTH and SENDER are supported, so malformed values are malformed bytes
            (call, Some(0x0b), false, -32602, 5),
            (call, Some(0x0c), false, -32602, 5),
            (partial, None, false, -32602, 5),
            (call, None, true, -32602, 5),
            (&[0x01, 0x02, 0x03][..], None, false, -32602, 5),
        ] {
            let raw = submission(fields, extra, with_aux);
            let async_err =
                super::validate_and_decode_tx(&raw, 1, true, JsonRpcError::txn_decode_error)
                    .unwrap_err();
            let sync_err = super::validate_and_decode_tx(&raw, 1, true, sync_error).unwrap_err();
            assert_eq!(
                (async_err.code, sync_err.code),
                (async_code, sync_code),
                "call {fields:?}, feature {extra:?}, auxiliary {with_aux}"
            );
        }
    }

    /// A FLEX_AUTH submission with an ML-DSA-65 key and a placeholder signature: the RPC
    /// decodes and forwards it, and the pool verifies the signature.
    fn flex_submission(extra: Option<u8>, auxiliary: &[u8]) -> Vec<u8> {
        let pp = vec![0x5a; 1952];
        let flex_auth = rlp_list(
            &[
                alloy_rlp::encode(1u8),
                alloy_rlp::encode(alloy_primitives::Bytes::from(pp.clone())),
                alloy_rlp::encode(alloy_primitives::Bytes::from(vec![0u8; 3309])),
            ]
            .concat(),
        );
        let call: Vec<u8> = [
            rlp_list(&[vec![0x08], alloy_rlp::encode(Address::repeat_byte(0x11))].concat()),
            rlp_list(&[0x09, 0x80]),
            rlp_list(&[0x0a, 0x80]),
        ]
        .concat();
        let mut features = vec![
            (0x01, alloy_rlp::encode(0u64)),
            (0x02, alloy_rlp::encode(21_000u64)),
            (0x03, rlp_list(&call)),
            (0x07, rlp_list(&[0x80, 1])),
            (0x0b, flex_auth),
            (
                0x0c,
                alloy_rlp::encode(monad_transaction::flex::address(1, &pp)),
            ),
        ];
        if let Some(key) = extra {
            features.push((key, rlp_list(&[])));
        }
        let features: Vec<u8> = features
            .into_iter()
            .flat_map(|(key, value)| rlp_list(&[vec![key], value].concat()))
            .collect();
        let body = [
            alloy_rlp::encode(20143u64),
            rlp_list(&features),
            auxiliary.to_vec(),
        ]
        .concat();
        [vec![monad_transaction::MONAD_TX_TYPE], rlp_list(&body)].concat()
    }

    #[test]
    fn flex_auth_submission_returns_the_canonical_hash() {
        use alloy_primitives::keccak256;

        let raw = flex_submission(None, &[0xc0]);
        let tx = super::validate_and_decode_tx(&raw, 20143, false, JsonRpcError::txn_decode_error)
            .unwrap();
        assert!(tx.flex_auth().is_some());
        assert_eq!(*tx.hash(), keccak256(tx.encoded_2718()));
        assert_ne!(*tx.hash(), keccak256(&raw));
        assert_eq!(
            tx.committed_sender().unwrap(),
            monad_transaction::flex::address(1, &[0x5a; 1952])
        );
        assert_eq!(
            super::validate_and_decode_tx(&raw, 143, false, JsonRpcError::txn_decode_error)
                .unwrap_err()
                .code,
            -32003
        );
    }

    #[tokio::test]
    async fn raw_send_methods_keep_deferred_features_unsupported_next_to_flex_auth() {
        let txpool = EthTxPoolBridgeClient::for_testing();
        let ring = SnapshotEventRing::new_from_zstd_bytes(
            "TEST",
            &monad_exec_events::test_utils::mainnet_30b_15m::snapshot(),
            None,
        )
        .unwrap();
        let events = EventServer::start_for_testing(ring);
        for (extra, auxiliary, async_code, sync_code) in [
            // AUTH_LIST_FLEX is deferred, with or without an auxiliary witness
            (Some(0x0d), &[0xc0][..], -32010, -32010),
            (Some(0x0d), &[0xc3, 0xc2, 0x01, 0x12][..], -32010, -32010),
            // Level 1 features take no auxiliary data
            (None, &[0xc3, 0xc2, 0x01, 0x12][..], -32602, 5),
            (None, &[0xc1, 0x01][..], -32602, 5),
        ] {
            let raw = flex_submission(extra, auxiliary);
            let submitted = monad_eth_sendRawTransaction(
                &txpool,
                MonadEthSendRawTransactionParams {
                    hex_tx: UnformattedData(raw.clone()),
                },
                20143,
                true,
            )
            .await
            .unwrap_err();
            let sync = monad_eth_sendRawTransactionSync(
                &txpool,
                &events,
                MonadEthSendRawTransactionSyncParams {
                    hex_tx: UnformattedData(raw),
                    timeout_ms: Some(2000),
                },
                20143,
                true,
                2000,
                30000,
            )
            .await
            .unwrap_err();
            assert_eq!(
                (submitted.code, sync.code),
                (async_code, sync_code),
                "feature {extra:?}, auxiliary {auxiliary:?}"
            );
        }
    }

    #[tokio::test]
    async fn raw_send_methods_reject_the_same_ethereum_submissions() {
        let sender = FixedBytes::<32>::from([1u8; 32]);
        let txpool = EthTxPoolBridgeClient::for_testing();
        let snapshot_event_ring = SnapshotEventRing::new_from_zstd_bytes(
            "TEST",
            &monad_exec_events::test_utils::mainnet_30b_15m::snapshot(),
            None,
        )
        .unwrap();

        let event_server_client = EventServer::start_for_testing(snapshot_event_ring);

        let expected_failures = [
            MonadEthSendRawTransactionParams {
                hex_tx: serialize_tx(make_tx(sender, 1000, 1000, 21_000, 11, 1337)), // invaid chain id
            },
            MonadEthSendRawTransactionParams {
                hex_tx: serialize_tx(make_tx(sender, 1000, 1000, 1_000, 11, 1)), // intrinsic gas too low
            },
            MonadEthSendRawTransactionParams {
                hex_tx: serialize_tx(make_tx(sender, 1000, 1000, 400_000_000_000, 11, 1)), // gas too high
            },
            MonadEthSendRawTransactionParams {
                hex_tx: serialize_tx(make_tx(sender, 1000, 1000, 21_000, 1, 1)), // nonce too low
            },
            MonadEthSendRawTransactionParams {
                hex_tx: serialize_tx(make_tx(sender, 1000, 12000, 21_000, 11, 1)), // max priority fee too high
            },
        ];

        for (idx, case) in expected_failures.into_iter().enumerate() {
            let sync_params = MonadEthSendRawTransactionSyncParams {
                hex_tx: UnformattedData(case.hex_tx.0.clone()),
                timeout_ms: Some(2000),
            };
            let send_error = monad_eth_sendRawTransaction(&txpool, case, 1, true)
                .await
                .unwrap_err();
            let sync_error = monad_eth_sendRawTransactionSync(
                &txpool,
                &event_server_client,
                sync_params,
                1,
                true,
                2000,
                30000,
            )
            .await
            .unwrap_err();
            assert_eq!(sync_error, send_error, "case {}", idx + 1);
        }
    }

    // Frozen ingress policy from monad-bft e844f6086acac664f4bd2a8ffcc99f3b5ce4b9af.
    fn master_decode(
        raw: &[u8],
        chain: u64,
        allow_unprotected: bool,
        decode_error: fn() -> JsonRpcError,
    ) -> Result<alloy_consensus::TxEnvelope, JsonRpcError> {
        let tx = alloy_consensus::TxEnvelope::decode_2718_exact(raw).map_err(|_| decode_error())?;
        if !allow_unprotected && tx.chain_id().is_none() {
            return Err(JsonRpcError::with_message(
                ErrorCode::ServerError,
                "Unprotected transactions (pre-EIP155) are not allowed over RPC".to_string(),
            ));
        }
        if let Some(tx_chain) = tx.chain_id() {
            if tx_chain != chain {
                return Err(JsonRpcError::invalid_chain_id(chain, tx_chain));
            }
        }
        Ok(tx)
    }

    #[test]
    fn ethereum_raw_submission_policy_and_errors_match_master() {
        let signature = Signature::new(U256::ONE, U256::ONE, false);
        let mut txs = Vec::<alloy_consensus::TxEnvelope>::new();
        for chain_id in [None, Some(20143), Some(143), Some(u64::MAX)] {
            txs.push(
                TxLegacy {
                    chain_id,
                    gas_limit: 21_000,
                    ..Default::default()
                }
                .into_signed(signature)
                .into(),
            );
        }
        txs.push(
            TxEip1559 {
                chain_id: 20143,
                gas_limit: 21_000,
                ..Default::default()
            }
            .into_signed(signature)
            .into(),
        );
        txs.push(
            TxEip2930 {
                chain_id: 20143,
                ..Default::default()
            }
            .into_signed(signature)
            .into(),
        );
        txs.push(
            TxEip4844 {
                chain_id: 20143,
                ..Default::default()
            }
            .into_signed(signature)
            .into(),
        );
        txs.push(
            TxEip7702 {
                chain_id: 20143,
                ..Default::default()
            }
            .into_signed(signature)
            .into(),
        );
        let mut differences = Vec::new();
        for tx in txs {
            let raw = tx.encoded_2718();
            for raw in [
                raw.clone(),
                raw[..raw.len() - 1].to_vec(),
                [raw, vec![0]].concat(),
                vec![],
            ] {
                for chain in [143, 20143, u64::MAX] {
                    for allow_unprotected in [false, true] {
                        // The asynchronous and synchronous methods deliberately use
                        // different decode-error codes; preserve both contracts.
                        for decode_error in [JsonRpcError::txn_decode_error as fn() -> _, || {
                            JsonRpcError::new(ErrorCode::TransactionUnready)
                        }] {
                            let expected =
                                master_decode(&raw, chain, allow_unprotected, decode_error)
                                    .map(|tx| *tx.tx_hash());
                            let actual = validate_and_decode_tx(
                                &raw,
                                chain,
                                allow_unprotected,
                                decode_error,
                            )
                            .map(|tx| *tx.tx_hash());
                            if actual != expected {
                                differences.push(format!(
                                    "chain={chain}, allow_unprotected={allow_unprotected}, raw={raw:?}: expected {expected:?}, got {actual:?}"
                                ));
                            }
                        }
                    }
                }
            }
        }
        assert!(
            differences.is_empty(),
            "{} ingress compatibility differences; first examples:\n{}",
            differences.len(),
            differences
                .iter()
                .take(8)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
    }

    #[test]
    fn native_ingress_checks_the_signed_chain_and_defers_activation_to_the_pool() {
        let chain_id = u64::MAX;
        let tx = monad_transaction::TxMonad {
            chain_id,
            gas_limit: 21_000,
            max_fee_per_gas: 200,
            ..Default::default()
        };
        let raw = tx.encode_submission(&Signature::new(U256::ONE, U256::ONE, false).into());
        for decode_error in [JsonRpcError::txn_decode_error as fn() -> _, || {
            JsonRpcError::new(ErrorCode::TransactionUnready)
        }] {
            assert_eq!(
                validate_and_decode_tx(&raw, 20143, false, decode_error).unwrap_err(),
                JsonRpcError::with_message(
                    ErrorCode::TransactionRejected,
                    format!("Invalid chain ID: expected 20143, got {chain_id}")
                )
            );
            assert_eq!(
                validate_and_decode_tx(&raw, 143, false, decode_error).unwrap_err(),
                JsonRpcError::invalid_chain_id(143, chain_id)
            );
            assert!(validate_and_decode_tx(&raw, chain_id, false, decode_error)
                .unwrap()
                .is_monad());
        }
    }

    #[test]
    fn native_oversized_quantities_use_the_method_decode_error() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/type40-quantity-bounds.json"
        ))
        .unwrap();
        for name in ["wide-fees", "wide-chain-id"] {
            let raw = alloy_primitives::hex::decode(vectors[name].as_str().unwrap()).unwrap();
            for decode_error in [JsonRpcError::txn_decode_error as fn() -> _, || {
                JsonRpcError::new(ErrorCode::TransactionUnready)
            }] {
                assert_eq!(
                    validate_and_decode_tx(&raw, 20143, false, decode_error).unwrap_err(),
                    decode_error()
                );
            }
        }
    }
}
