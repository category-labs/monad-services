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

//! Access rules of the domain RPC.
//!
//! [`super::auth`] establishes who is calling; this module decides what that account is served.
//! A caller is either a privileged account of the domain, which is served every method, or any
//! other account, which is served the [`Policy::Open`] methods only.

use actix_web::HttpRequest;
use alloy_primitives::Address;

use crate::{
    domain::auth::{authenticate, AuthError},
    handlers::resources::MonadRpcResources,
    types::jsonrpc::JsonRpcError,
};

/// JSON-RPC error code of a request the authenticated account is not allowed to make.
pub const FORBIDDEN_ERROR_CODE: i32 = -32007;

/// The account a request is served on behalf of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caller {
    /// Account recovered from the access token.
    pub signer: Address,
    /// Whether `signer` is a privileged account of the domain.
    pub privileged: bool,
}

/// Who a method is served to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// Every authenticated account.
    Open,
    /// Privileged accounts of the domain.
    PrivilegedOnly,
}

impl Caller {
    /// The caller that the access token of a request to a private domain authenticates.
    pub fn from_request(
        req: &HttpRequest,
        resources: &MonadRpcResources,
    ) -> Result<Self, AuthError> {
        let signer = authenticate(req, resources.chain_id)?;
        Ok(Self {
            signer,
            privileged: resources.privileged_accounts.contains(&signer),
        })
    }

    /// Whether the caller is served a method with `policy`.
    pub fn authorize(&self, policy: Policy) -> Result<(), JsonRpcError> {
        match policy {
            Policy::Open => Ok(()),
            Policy::PrivilegedOnly if self.privileged => Ok(()),
            Policy::PrivilegedOnly => Err(JsonRpcError {
                code: FORBIDDEN_ERROR_CODE,
                message: format!(
                    "Forbidden: {} is not a privileged account of the domain",
                    self.signer
                ),
                data: None,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy_primitives::Address;

    use super::{Caller, Policy, FORBIDDEN_ERROR_CODE};

    #[test]
    fn privileged_only_methods_are_forbidden_to_other_accounts() {
        let signer = Address::repeat_byte(0x11);
        let privileged = Caller {
            signer,
            privileged: true,
        };
        let user = Caller {
            signer,
            privileged: false,
        };

        assert!(privileged.authorize(Policy::Open).is_ok());
        assert!(privileged.authorize(Policy::PrivilegedOnly).is_ok());
        assert!(user.authorize(Policy::Open).is_ok());

        let err = user.authorize(Policy::PrivilegedOnly).unwrap_err();
        assert_eq!(err.code, FORBIDDEN_ERROR_CODE);
        assert!(err.message.starts_with("Forbidden: "), "{err:?}");
    }
}
