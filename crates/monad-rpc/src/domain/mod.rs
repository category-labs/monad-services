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

//! JSON-RPC server of a private domain.
//!
//! A private domain is a chain of its own, whose triedb `monad-domain` writes. Started with
//! `--domain-chain-id`, the server serves that triedb, and answers its requests with
//! [`dispatch`] in place of [`crate::handlers::rpc_select`]. Every request must carry an
//! access token; see [`auth`].

use serde_json::value::RawValue;

use crate::{
    handlers::{resources::MonadRpcResources, rpc_select},
    middleware::TimingRequestId,
    types::jsonrpc::{ErrorCode, JsonRpcError, RequestParams},
};

pub mod auth;

/// The methods a private domain serves. Any other method is not found.
const METHODS: &[&str] = &[
    "eth_blockNumber",
    "eth_call",
    "eth_chainId",
    "eth_createAccessList",
    "eth_estimateGas",
    "eth_feeHistory",
    "eth_fillTransaction",
    "eth_gasPrice",
    "eth_getBalance",
    "eth_getBlockByHash",
    "eth_getBlockByNumber",
    "eth_getBlockReceipts",
    "eth_getBlockTransactionCountByHash",
    "eth_getBlockTransactionCountByNumber",
    "eth_getCode",
    "eth_getLogs",
    "eth_getStorageAt",
    "eth_getTransactionByBlockHashAndIndex",
    "eth_getTransactionByBlockNumberAndIndex",
    "eth_getTransactionByHash",
    "eth_getTransactionCount",
    "eth_getTransactionReceipt",
    "eth_maxPriorityFeePerGas",
    "eth_syncing",
    "net_version",
    "web3_clientVersion",
];

/// Answers a request to a private domain, whose triedb `resources` hold.
pub async fn dispatch(
    resources: &MonadRpcResources,
    method: &str,
    params: RequestParams<'_>,
    request_id: TimingRequestId,
) -> Result<Box<RawValue>, JsonRpcError> {
    if !METHODS.contains(&method) {
        return Err(JsonRpcError::new(ErrorCode::MethodNotFound));
    }
    rpc_select(resources, method, params, request_id).await
}

/// Whether `domain_chain_id` is a private domain of the L1 `l1_chain_id`: the L1's chain id
/// in its low 16 bits and a nonzero domain number above them.
pub fn is_domain_of(domain_chain_id: u64, l1_chain_id: u64) -> bool {
    const L1_CHAIN_ID_BITS: u32 = 16;
    (domain_chain_id >> L1_CHAIN_ID_BITS) != 0
        && (domain_chain_id & ((1 << L1_CHAIN_ID_BITS) - 1)) == l1_chain_id
}

#[cfg(test)]
mod tests {
    use actix_web::{
        test::{call_and_read_body_json, init_service, TestRequest},
        web, App,
    };
    use alloy_primitives::B256;
    use alloy_signer_local::PrivateKeySigner;
    use monad_chain_config::{
        MONAD_DEVNET_CHAIN_ID, MONAD_MAINNET_CHAIN_ID, MONAD_TESTNET_CHAIN_ID,
    };
    use serde_json::{json, Value};
    use tracing_actix_web::TracingLogger;

    use super::{dispatch, is_domain_of};
    use crate::{
        domain::auth::{sign_token, AUTH_HEADER, UNAUTHORIZED_ERROR_CODE},
        handlers::{
            resources::{MonadJsonRootSpanBuilder, MonadRpcResources},
            rpc_handler, rpc_select,
        },
        middleware::TimingRequestId,
        types::jsonrpc::{ErrorCode, RequestParams},
    };

    const DOMAIN_CHAIN_ID: u64 = (1 << 16) | MONAD_DEVNET_CHAIN_ID;

    fn resources() -> MonadRpcResources {
        MonadRpcResources {
            chain_id: DOMAIN_CHAIN_ID,
            private_domain: true,
            ..crate::tests::resources()
        }
    }

    #[tokio::test]
    async fn serves_the_domain_chain_id() {
        let chain_id = dispatch(
            &resources(),
            "eth_chainId",
            RequestParams::default(),
            TimingRequestId::random(),
        )
        .await
        .unwrap();
        assert_eq!(chain_id.get(), format!("\"{DOMAIN_CHAIN_ID:#x}\""));
    }

    #[tokio::test]
    async fn unlisted_method_is_not_found() {
        let resources = resources();
        let method = "txpool_statusByHash";
        let method_not_found = ErrorCode::MethodNotFound as i32;

        let served = rpc_select(
            &resources,
            method,
            RequestParams::default(),
            TimingRequestId::random(),
        )
        .await
        .unwrap_err();
        assert_ne!(served.code, method_not_found);

        let not_served = dispatch(
            &resources,
            method,
            RequestParams::default(),
            TimingRequestId::random(),
        )
        .await
        .unwrap_err();
        assert_eq!(not_served.code, method_not_found);
    }

    /// The response of the endpoint of `resources` to `method` with `token` as the access
    /// token.
    async fn response(resources: MonadRpcResources, method: &str, token: Option<String>) -> Value {
        let app = init_service(
            App::new()
                .wrap(TracingLogger::<MonadJsonRootSpanBuilder>::new())
                .app_data(web::Data::new(resources))
                .service(web::resource("/").route(web::post().to(rpc_handler))),
        )
        .await;
        let request = TestRequest::post()
            .uri("/")
            .set_json(json!({"jsonrpc": "2.0", "method": method, "params": [], "id": 1}));
        let request = match token {
            Some(token) => request.insert_header((AUTH_HEADER, token)),
            None => request,
        };
        call_and_read_body_json(&app, request.to_request()).await
    }

    #[actix_web::test]
    async fn endpoint_serves_a_private_domain_by_its_own_rules() {
        let method = "txpool_statusByHash";
        let to_l1 = response(crate::tests::resources(), method, None).await;
        assert_eq!(to_l1["error"]["code"], ErrorCode::InvalidParams as i32);

        let to_domain = response(resources(), method, None).await;
        assert_eq!(to_domain["error"]["code"], UNAUTHORIZED_ERROR_CODE);
    }

    #[actix_web::test]
    async fn requires_an_access_token() {
        let signer = PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap();
        let chain_id_response = |token| response(resources(), "eth_chainId", token);

        let response = chain_id_response(Some(sign_token(&signer, DOMAIN_CHAIN_ID))).await;
        assert_eq!(response["result"], format!("{DOMAIN_CHAIN_ID:#x}"));

        for token in [None, Some(sign_token(&signer, DOMAIN_CHAIN_ID + 1))] {
            let response = chain_id_response(token).await;
            assert_eq!(response["error"]["code"], UNAUTHORIZED_ERROR_CODE);
            assert!(response.get("result").is_none());
        }
    }

    #[test]
    fn domain_chain_id_ends_with_its_l1() {
        assert!(is_domain_of(
            (1 << 16) | MONAD_DEVNET_CHAIN_ID,
            MONAD_DEVNET_CHAIN_ID
        ));
        assert!(is_domain_of(
            (u64::MAX << 16) | MONAD_MAINNET_CHAIN_ID,
            MONAD_MAINNET_CHAIN_ID
        ));

        assert!(!is_domain_of(0, MONAD_DEVNET_CHAIN_ID));
        assert!(!is_domain_of(MONAD_DEVNET_CHAIN_ID, MONAD_DEVNET_CHAIN_ID));
        assert!(!is_domain_of(
            (1 << 16) | MONAD_TESTNET_CHAIN_ID,
            MONAD_DEVNET_CHAIN_ID
        ));
        // 120143 ends with 20143 in decimal, not in its low 16 bits.
        assert!(!is_domain_of(120_143, MONAD_DEVNET_CHAIN_ID));
    }
}
