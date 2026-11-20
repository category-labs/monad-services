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
//! access token; see [`auth`]. What the account it authenticates is served is decided by the
//! rules in [`access`].

use actix_web::HttpRequest;
use serde_json::value::RawValue;

use crate::{
    domain::{
        access::{Caller, Policy},
        auth::{authenticate, AuthError},
    },
    handlers::{resources::MonadRpcResources, rpc_select},
    middleware::TimingRequestId,
    types::jsonrpc::{ErrorCode, JsonRpcError, RequestParams},
};

pub mod access;
pub mod auth;

/// The methods a private domain serves and who each is served to. Any other method is not
/// found.
const METHODS: &[(&str, Policy)] = &[
    // Chain metadata and fee queries, which reveal no account state.
    ("eth_blockNumber", Policy::Open),
    ("eth_chainId", Policy::Open),
    ("eth_feeHistory", Policy::Open),
    ("eth_gasPrice", Policy::Open),
    ("eth_maxPriorityFeePerGas", Policy::Open),
    ("eth_syncing", Policy::Open),
    ("net_version", Policy::Open),
    ("web3_clientVersion", Policy::Open),
    // Blocks, and the code and storage of any account.
    ("eth_getBlockByHash", Policy::PrivilegedOnly),
    ("eth_getBlockByNumber", Policy::PrivilegedOnly),
    ("eth_getBlockReceipts", Policy::PrivilegedOnly),
    ("eth_getBlockTransactionCountByHash", Policy::PrivilegedOnly),
    (
        "eth_getBlockTransactionCountByNumber",
        Policy::PrivilegedOnly,
    ),
    ("eth_getCode", Policy::PrivilegedOnly),
    ("eth_getStorageAt", Policy::PrivilegedOnly),
    (
        "eth_getTransactionByBlockHashAndIndex",
        Policy::PrivilegedOnly,
    ),
    (
        "eth_getTransactionByBlockNumberAndIndex",
        Policy::PrivilegedOnly,
    ),
    // TODO: serve these to every account for its own balance, transactions, calls and logs.
    ("eth_call", Policy::PrivilegedOnly),
    ("eth_createAccessList", Policy::PrivilegedOnly),
    ("eth_estimateGas", Policy::PrivilegedOnly),
    ("eth_fillTransaction", Policy::PrivilegedOnly),
    ("eth_getBalance", Policy::PrivilegedOnly),
    ("eth_getLogs", Policy::PrivilegedOnly),
    ("eth_getTransactionByHash", Policy::PrivilegedOnly),
    ("eth_getTransactionCount", Policy::PrivilegedOnly),
    ("eth_getTransactionReceipt", Policy::PrivilegedOnly),
];

/// The caller that the access token of a request to a private domain authenticates.
pub fn caller(req: &HttpRequest, resources: &MonadRpcResources) -> Result<Caller, AuthError> {
    let signer = authenticate(req, resources.chain_id)?;
    Ok(Caller {
        signer,
        privileged: resources.privileged_accounts.contains(&signer),
    })
}

/// Answers a request that `caller` makes to a private domain, whose triedb `resources` hold.
pub async fn dispatch(
    resources: &MonadRpcResources,
    caller: Option<Caller>,
    method: &str,
    params: RequestParams<'_>,
    request_id: TimingRequestId,
) -> Result<Box<RawValue>, JsonRpcError> {
    let caller = caller.ok_or(AuthError::MissingToken)?;
    let policy = METHODS
        .iter()
        .find_map(|&(name, policy)| (name == method).then_some(policy))
        .ok_or_else(|| JsonRpcError::new(ErrorCode::MethodNotFound))?;
    caller.authorize(policy)?;
    rpc_select(resources, method, params, request_id).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use actix_web::{
        test::{call_and_read_body_json, init_service, TestRequest},
        web, App,
    };
    use alloy_primitives::{Address, B256};
    use alloy_signer_local::PrivateKeySigner;
    use monad_chain_config::MONAD_DEVNET_CHAIN_ID;
    use serde_json::{json, Value};
    use tracing_actix_web::TracingLogger;

    use super::{dispatch, METHODS};
    use crate::{
        domain::{
            access::{Caller, Policy, FORBIDDEN_ERROR_CODE},
            auth::{sign_token, AUTH_HEADER, UNAUTHORIZED_ERROR_CODE},
        },
        handlers::{
            resources::{MonadJsonRootSpanBuilder, MonadRpcResources},
            rpc_handler, rpc_select,
        },
        middleware::TimingRequestId,
        types::jsonrpc::{ErrorCode, RequestParams},
    };

    const DOMAIN_CHAIN_ID: u64 = (1 << 16) | MONAD_DEVNET_CHAIN_ID;

    fn privileged() -> PrivateKeySigner {
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap()
    }

    fn user() -> PrivateKeySigner {
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x22)).unwrap()
    }

    fn caller(signer: Address, privileged: bool) -> Caller {
        Caller { signer, privileged }
    }

    fn resources() -> MonadRpcResources {
        MonadRpcResources {
            chain_id: DOMAIN_CHAIN_ID,
            private_domain: true,
            privileged_accounts: HashSet::from([privileged().address()]),
            ..crate::tests::resources()
        }
    }

    /// The response of the endpoint of `resources` to `method` with `token` as the access
    /// token.
    async fn endpoint_response(
        resources: MonadRpcResources,
        method: &str,
        token: Option<String>,
    ) -> Value {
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

    /// The response of the private domain's endpoint to `method` with `token` as the access
    /// token.
    async fn response(method: &str, token: Option<String>) -> Value {
        endpoint_response(resources(), method, token).await
    }

    #[tokio::test]
    async fn serves_the_domain_chain_id() {
        let chain_id = dispatch(
            &resources(),
            Some(caller(user().address(), false)),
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
            Some(caller(privileged().address(), true)),
            method,
            RequestParams::default(),
            TimingRequestId::random(),
        )
        .await
        .unwrap_err();
        assert_eq!(not_served.code, method_not_found);
    }

    #[actix_web::test]
    async fn endpoint_serves_a_private_domain_by_its_own_rules() {
        let method = "txpool_statusByHash";
        let to_l1 = endpoint_response(crate::tests::resources(), method, None).await;
        assert_eq!(to_l1["error"]["code"], ErrorCode::InvalidParams as i32);

        let to_domain = response(method, None).await;
        assert_eq!(to_domain["error"]["code"], UNAUTHORIZED_ERROR_CODE);
    }

    #[actix_web::test]
    async fn requires_an_access_token() {
        let response_to = |token| response("eth_chainId", token);

        let served = response_to(Some(sign_token(&user(), DOMAIN_CHAIN_ID))).await;
        assert_eq!(served["result"], format!("{DOMAIN_CHAIN_ID:#x}"));

        for token in [None, Some(sign_token(&user(), DOMAIN_CHAIN_ID + 1))] {
            let rejected = response_to(token).await;
            assert_eq!(rejected["error"]["code"], UNAUTHORIZED_ERROR_CODE);
            assert!(rejected.get("result").is_none());
        }
    }

    #[actix_web::test]
    async fn serves_privileged_only_methods_to_privileged_accounts_only() {
        for &(method, policy) in METHODS {
            let to_user = response(method, Some(sign_token(&user(), DOMAIN_CHAIN_ID))).await;
            let to_privileged =
                response(method, Some(sign_token(&privileged(), DOMAIN_CHAIN_ID))).await;

            let forbidden = |response: &Value| response["error"]["code"] == FORBIDDEN_ERROR_CODE;
            assert_eq!(
                forbidden(&to_user),
                policy == Policy::PrivilegedOnly,
                "{method}"
            );
            assert!(!forbidden(&to_privileged), "{method}");
        }
    }
}
