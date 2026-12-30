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

//! Access tokens for the domain RPC.
//!
//! An HTTP request authenticates with an access token: an EIP-712 signature over the domain
//! chain id and the time the token is valid for, in the [`AUTH_HEADER`] HTTP header. A request
//! without the header is anonymous.
//!
//! ```text
//! domain  = { name: "Monad Domain RPC", version: "1", chainId: <domain chain id> }
//! message = DomainAccessToken { chainId: <domain chain id>, issuedAt, expiresAt }
//! header  = <domain chain id>.<issuedAt>.<expiresAt>.<0x-prefixed 65-byte signature>
//! ```
//!
//! The account the signature recovers to is the authenticated account of every JSON-RPC call
//! in the HTTP request. The token does not name that account, so signature bytes that no key
//! made authenticate as the address they recover to. That address cannot be chosen: a token
//! that authenticates as a given account takes the key of that account.
//!
//! The token is valid while `issuedAt <= now < expiresAt` by the server's clock, both Unix
//! times in seconds and at most [`MAX_VALIDITY_SECS`] apart. Until it expires it must be
//! handled like a password: it is a bearer credential that is not bound to the request body,
//! so the domain RPC must only be served over TLS. Only externally owned accounts can
//! authenticate: EIP-1271 contract signatures are not supported.

use std::{
    borrow::Cow,
    time::{SystemTime, UNIX_EPOCH},
};

use actix_web::HttpRequest;
use alloy_primitives::{hex, Address, Signature, B256, U256};
use alloy_sol_types::{sol, Eip712Domain, SolStruct};

use crate::types::jsonrpc::JsonRpcError;

/// HTTP header carrying the access token.
pub const AUTH_HEADER: &str = "X-Authorization-Token";
/// JSON-RPC error code of a request without a valid access token.
pub const UNAUTHORIZED_ERROR_CODE: i32 = -32006;
/// Longest time an access token may be valid for: 30 days.
pub const MAX_VALIDITY_SECS: u64 = 30 * 24 * 60 * 60;

const EIP712_DOMAIN_NAME: &str = "Monad Domain RPC";
const EIP712_DOMAIN_VERSION: &str = "1";

sol! {
    /// EIP-712 message an account signs to authenticate its requests. `chainId` is the
    /// domain chain id the token grants access to, from `issuedAt` until `expiresAt`, in
    /// Unix seconds.
    struct DomainAccessToken {
        uint64 chainId;
        uint64 issuedAt;
        uint64 expiresAt;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("missing {AUTH_HEADER} header")]
    MissingToken,
    #[error(
        "malformed {AUTH_HEADER} header: expected <chainId>.<issuedAt>.<expiresAt>.<signature>"
    )]
    MalformedToken,
    #[error("token chain id {token} does not match domain chain id {domain}")]
    ChainIdMismatch { token: u64, domain: u64 },
    #[error("token expired at {expires_at}, the time is {now}")]
    Expired { expires_at: u64, now: u64 },
    #[error("token is not valid before {issued_at}, the time is {now}")]
    NotYetValid { issued_at: u64, now: u64 },
    #[error("token is valid for more than {MAX_VALIDITY_SECS} seconds")]
    ValidityTooLong,
    #[error("invalid token signature")]
    InvalidSignature,
}

impl From<AuthError> for JsonRpcError {
    fn from(err: AuthError) -> Self {
        Self {
            code: UNAUTHORIZED_ERROR_CODE,
            message: format!("Unauthorized: {err}"),
            data: None,
        }
    }
}

impl DomainAccessToken {
    /// The hash an account signs for `eth_signTypedData_v4` to make the token of this message.
    /// The chain id is also the EIP-712 domain's, so a token signed for one domain does not
    /// authenticate its signer on another.
    fn signing_hash(&self) -> B256 {
        let domain = Eip712Domain::new(
            Some(Cow::Borrowed(EIP712_DOMAIN_NAME)),
            Some(Cow::Borrowed(EIP712_DOMAIN_VERSION)),
            Some(U256::from(self.chainId)),
            None,
            None,
        );
        self.eip712_signing_hash(&domain)
    }

    /// The message and the signature that `token` carries. The signature may be given with or
    /// without the `0x` prefix.
    fn try_parse(token: &str) -> Result<(Self, Signature), AuthError> {
        let mut fields = token.trim().splitn(4, '.');
        let mut number = || {
            fields
                .next()
                .and_then(|field| field.parse::<u64>().ok())
                .ok_or(AuthError::MalformedToken)
        };
        let message = Self {
            chainId: number()?,
            issuedAt: number()?,
            expiresAt: number()?,
        };
        let signature = fields.next().ok_or(AuthError::MalformedToken)?;
        let signature = signature
            .strip_prefix("0x")
            .or_else(|| signature.strip_prefix("0X"))
            .unwrap_or(signature);
        let signature = hex::decode(signature)
            .ok()
            .and_then(|bytes| Signature::from_raw(&bytes).ok())
            .ok_or(AuthError::MalformedToken)?;
        Ok((message, signature))
    }

    /// The account that signed this message with `signature` for `domain_chain_id`, if the
    /// token is valid at the Unix time `now`.
    fn authenticate(
        &self,
        signature: &Signature,
        domain_chain_id: u64,
        now: u64,
    ) -> Result<Address, AuthError> {
        let (issued_at, expires_at) = (self.issuedAt, self.expiresAt);

        if self.chainId != domain_chain_id {
            return Err(AuthError::ChainIdMismatch {
                token: self.chainId,
                domain: domain_chain_id,
            });
        }
        if expires_at <= now {
            return Err(AuthError::Expired { expires_at, now });
        }
        if issued_at > now {
            return Err(AuthError::NotYetValid { issued_at, now });
        }
        if expires_at.saturating_sub(issued_at) > MAX_VALIDITY_SECS {
            return Err(AuthError::ValidityTooLong);
        }
        signature
            .recover_address_from_prehash(&self.signing_hash())
            .map_err(|_| AuthError::InvalidSignature)
    }
}

/// The account that `req` authenticates as on `domain_chain_id` at the current time, from its
/// [`AUTH_HEADER`] header; `None` if it has no such header.
pub fn authenticate(req: &HttpRequest, domain_chain_id: u64) -> Result<Option<Address>, AuthError> {
    let Some(token) = req.headers().get(AUTH_HEADER) else {
        return Ok(None);
    };
    let token = token.to_str().map_err(|_| AuthError::MalformedToken)?;
    let (message, signature) = DomainAccessToken::try_parse(token)?;
    message
        .authenticate(&signature, domain_chain_id, unix_time())
        .map(Some)
}

/// The Unix time in seconds. A clock set before the epoch reads as the epoch.
fn unix_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_secs())
}

/// The access token that `signer` makes of `message`.
#[cfg(test)]
fn sign_message(signer: &impl alloy_signer::SignerSync, message: &DomainAccessToken) -> String {
    let signature = signer.sign_hash_sync(&message.signing_hash()).unwrap();
    format!(
        "{}.{}.{}.{}",
        message.chainId,
        message.issuedAt,
        message.expiresAt,
        hex::encode_prefixed(signature.as_bytes())
    )
}

/// An access token for `domain_chain_id` signed by `signer`, valid at the current time.
#[cfg(test)]
pub fn sign_token(signer: &impl alloy_signer::SignerSync, domain_chain_id: u64) -> String {
    const HOUR: u64 = 60 * 60;
    let now = unix_time();
    sign_message(
        signer,
        &DomainAccessToken {
            chainId: domain_chain_id,
            issuedAt: now.saturating_sub(HOUR),
            expiresAt: now.saturating_add(HOUR),
        },
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use actix_web::test::TestRequest;
    use alloy_primitives::{hex, keccak256, Address, B256};
    use alloy_signer_local::PrivateKeySigner;
    use alloy_sol_types::SolStruct;

    use super::{
        authenticate, sign_message, sign_token, AuthError, DomainAccessToken, AUTH_HEADER,
        MAX_VALIDITY_SECS,
    };

    const CHAIN_ID: u64 = (1 << 16) | 20143;

    /// The Unix time that the tests authenticate tokens at.
    const NOW: u64 = 1_800_000_000;
    const ISSUED_AT: u64 = NOW - 60;
    const EXPIRES_AT: u64 = NOW + 60;

    fn signer() -> PrivateKeySigner {
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap()
    }

    /// A token of `signer()` for `CHAIN_ID`, valid from `issued_at` until `expires_at`.
    fn token(issued_at: u64, expires_at: u64) -> String {
        sign_message(
            &signer(),
            &DomainAccessToken {
                chainId: CHAIN_ID,
                issuedAt: issued_at,
                expiresAt: expires_at,
            },
        )
    }

    fn authenticate_token(
        token: &str,
        domain_chain_id: u64,
        now: u64,
    ) -> Result<Address, AuthError> {
        let (message, signature) = DomainAccessToken::try_parse(token)?;
        message.authenticate(&signature, domain_chain_id, now)
    }

    /// The account that `token(issued_at, expires_at)` authenticates as at `NOW`.
    fn authenticate_at_now(issued_at: u64, expires_at: u64) -> Result<Address, AuthError> {
        authenticate_token(&token(issued_at, expires_at), CHAIN_ID, NOW)
    }

    #[test]
    fn recovers_signer() {
        let token = token(ISSUED_AT, EXPIRES_AT);
        assert_eq!(
            authenticate_token(&token, CHAIN_ID, NOW),
            Ok(signer().address())
        );

        let unprefixed = token.replace(".0x", ".");
        assert_ne!(unprefixed, token);
        assert_eq!(
            authenticate_token(&unprefixed, CHAIN_ID, NOW),
            Ok(signer().address())
        );
    }

    #[test]
    fn rejects_malformed_tokens() {
        let signature = format!("0x{}", "00".repeat(65));
        for token in [
            String::new(),
            "abc".into(),
            // Fewer parts than a token has, and more.
            format!("{CHAIN_ID}"),
            format!("{CHAIN_ID}.{signature}"),
            format!("{CHAIN_ID}.{ISSUED_AT}.{signature}"),
            format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}"),
            format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}.{signature}.extra"),
            // Numbers that are not unsigned 64-bit integers.
            format!("-1.{ISSUED_AT}.{EXPIRES_AT}.{signature}"),
            format!("{CHAIN_ID}.0x10.{EXPIRES_AT}.{signature}"),
            format!("{CHAIN_ID}.{ISSUED_AT}.18446744073709551616.{signature}"),
            // Signatures that are not 65 bytes of hex.
            format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}.0xzz"),
            format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}.0x{}", "00".repeat(64)),
        ] {
            assert_eq!(
                authenticate_token(&token, CHAIN_ID, NOW),
                Err(AuthError::MalformedToken),
                "{token:?}"
            );
        }
    }

    #[test]
    fn rejects_unrecoverable_signature() {
        let token = format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}.0x{}", "00".repeat(65));
        assert_eq!(
            authenticate_token(&token, CHAIN_ID, NOW),
            Err(AuthError::InvalidSignature)
        );
    }

    #[test]
    fn authenticates_signature_that_no_key_made() {
        // Signatures of one repeated byte. Those whose `r` is on the curve recover to an
        // address.
        let accounts: HashSet<Address> = (1..=8)
            .filter_map(|byte| {
                let mut signature = [byte; 65];
                signature[64] = 27;
                let signature = hex::encode(signature);
                let token = format!("{CHAIN_ID}.{ISSUED_AT}.{EXPIRES_AT}.0x{signature}");
                authenticate_token(&token, CHAIN_ID, NOW).ok()
            })
            .collect();
        assert_eq!(accounts.len(), 4);
    }

    #[test]
    fn rejects_token_of_another_domain() {
        let token = token(ISSUED_AT, EXPIRES_AT);
        assert_eq!(
            authenticate_token(&token, CHAIN_ID + 1, NOW),
            Err(AuthError::ChainIdMismatch {
                token: CHAIN_ID,
                domain: CHAIN_ID + 1,
            })
        );

        // Relabelling the token for the other domain does not authenticate its signer there.
        let relabelled = token.replacen(&CHAIN_ID.to_string(), &(CHAIN_ID + 1).to_string(), 1);
        assert_ne!(
            authenticate_token(&relabelled, CHAIN_ID + 1, NOW),
            Ok(signer().address())
        );
    }

    #[test]
    fn token_is_valid_from_issue_until_expiry() {
        assert_eq!(authenticate_at_now(NOW, NOW + 1), Ok(signer().address()));
        for expires_at in [NOW, NOW - 1] {
            assert_eq!(
                authenticate_at_now(ISSUED_AT, expires_at),
                Err(AuthError::Expired {
                    expires_at,
                    now: NOW
                })
            );
        }
        assert_eq!(
            authenticate_at_now(NOW + 1, EXPIRES_AT),
            Err(AuthError::NotYetValid {
                issued_at: NOW + 1,
                now: NOW
            })
        );
    }

    #[test]
    fn token_that_expires_before_it_is_issued_is_never_valid() {
        let token = token(EXPIRES_AT, ISSUED_AT);
        for now in [0, ISSUED_AT - 1, ISSUED_AT, NOW, EXPIRES_AT, u64::MAX] {
            assert!(
                matches!(
                    authenticate_token(&token, CHAIN_ID, now),
                    Err(AuthError::Expired { .. } | AuthError::NotYetValid { .. })
                ),
                "{now}"
            );
        }
    }

    #[test]
    fn token_is_valid_for_no_longer_than_the_limit() {
        assert_eq!(
            authenticate_at_now(ISSUED_AT, ISSUED_AT + MAX_VALIDITY_SECS),
            Ok(signer().address())
        );
        for (issued_at, expires_at) in [
            (ISSUED_AT, ISSUED_AT + MAX_VALIDITY_SECS + 1),
            (0, u64::MAX),
        ] {
            assert_eq!(
                authenticate_at_now(issued_at, expires_at),
                Err(AuthError::ValidityTooLong)
            );
        }
    }

    #[test]
    fn times_of_a_token_are_signed() {
        // Putting off the expiry of a token does not authenticate its signer for longer.
        let expired = token(ISSUED_AT, NOW);
        let extended = expired.replacen(&format!(".{NOW}."), &format!(".{EXPIRES_AT}."), 1);
        assert_ne!(extended, expired);
        assert_ne!(
            authenticate_token(&extended, CHAIN_ID, NOW),
            Ok(signer().address())
        );
    }

    #[test]
    fn request_authenticates_at_the_current_time() {
        let authenticated = |token: String| {
            let req = TestRequest::default()
                .insert_header((AUTH_HEADER, token))
                .to_http_request();
            authenticate(&req, CHAIN_ID)
        };

        assert_eq!(
            authenticated(sign_token(&signer(), CHAIN_ID)),
            Ok(Some(signer().address()))
        );
        // A token of the year 1970 has expired, and one of the year 2286 is not valid yet.
        assert!(matches!(
            authenticated(token(0, 60)),
            Err(AuthError::Expired { expires_at: 60, .. })
        ));
        assert!(matches!(
            authenticated(token(10_000_000_000, 10_000_000_060)),
            Err(AuthError::NotYetValid { .. })
        ));
    }

    #[test]
    fn signing_hash_is_eip712_typed_data_hash() {
        const TYPE: &str = "DomainAccessToken(uint64 chainId,uint64 issuedAt,uint64 expiresAt)";
        assert_eq!(DomainAccessToken::eip712_encode_type(), TYPE);

        let mut domain =
            keccak256("EIP712Domain(string name,string version,uint256 chainId)").to_vec();
        domain.extend_from_slice(keccak256("Monad Domain RPC").as_slice());
        domain.extend_from_slice(keccak256("1").as_slice());
        domain.extend_from_slice(B256::left_padding_from(&CHAIN_ID.to_be_bytes()).as_slice());

        let mut message = keccak256(TYPE).to_vec();
        for number in [CHAIN_ID, ISSUED_AT, EXPIRES_AT] {
            message.extend_from_slice(B256::left_padding_from(&number.to_be_bytes()).as_slice());
        }

        let mut preimage = vec![0x19, 0x01];
        preimage.extend_from_slice(keccak256(domain).as_slice());
        preimage.extend_from_slice(keccak256(message).as_slice());
        assert_eq!(
            DomainAccessToken {
                chainId: CHAIN_ID,
                issuedAt: ISSUED_AT,
                expiresAt: EXPIRES_AT,
            }
            .signing_hash(),
            keccak256(preimage)
        );
    }
}
