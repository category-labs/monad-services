# Type 0x40 on JSON-RPC

Type `0x40` is a sender-paid single call or contract creation. It authenticates with an ECDSA signature or, from flexible authentication Level 1, with `FLEX_AUTH` (`0x0b`): an ML-DSA-65 (`0x01`) or SLH-DSA-SHA2-128s (`0x02`) public key and signature, sent from the declared `SENDER` (`0x0c`), the key's address `keccak256(scheme_id || pp)[12:]`. `SENDER` may also accompany an ECDSA signature, which it must match. Admission follows the execution revision for the block timestamp. The built-in devnet enables both from genesis.

| Methods | Native transaction behavior |
| --- | --- |
| `eth_sendRawTransaction`, `eth_sendRawTransactionSync` | Accept `0x40 \|\| RLP([chain_id, features, []])`. The async result is the canonical transaction hash. The sync result is the standard receipt. |
| Transaction-by-hash and transaction-by-block-and-index methods | Return the Ethereum transaction fields, including `type: "0x40"`, sender, signature, fees and block metadata. `from` is the authenticated sender, `SENDER` when present. A `FLEX_AUTH` transaction shows `v`, `r`, `s` and `yParity` as `0x0`; its key and signature are visible only through `debug_getRawTransaction`. `to` is null for creation. An omitted or explicitly empty signed access list is displayed as `accessList: []`. Present entries are preserved. `authorizationList` is empty. The object omits `calls` and `feePayer`. |
| `eth_getBlockByHash`, `eth_getBlockByNumber` | Full blocks use the same transaction projection. Hash-only blocks use canonical transaction hashes. |
| `eth_getTransactionReceipt`, `eth_getBlockReceipts` | Return standard typed receipts. The wire encoding is `0x40 \|\| RLP([status, cumulativeGasUsed, logsBloom, logs])`, where status is zero or one. |
| `debug_getRawTransaction`, `debug_getRawBlock`, `debug_getRawReceipts` | Return the canonical two-field transaction, block RLP containing the same typed bytes, and four-field receipts, respectively. |
| `eth_call`, `eth_estimateGas`, `eth_createAccessList`, `eth_simulateV1` | Recognize the baseline single-call fields and access list. `signatureScheme` (a hex quantity, `0x1` or `0x2`) implies type `0x40`; `ppByReference` must be `false` and needs `signatureScheme`. Authentication costs no gas, so estimates do not change with the scheme. An unknown scheme, `ppByReference: true`, `ppByReference` without a scheme, `signatureScheme` on another type and other unsupported native call fields are invalid parameters, whether type `0x40` is explicit or implied by the scheme. Calls accept both schemes at every block: flexible authentication activates with type `0x40`, which execution rejects before its revision. |
| `eth_fillTransaction` | Rejects a `0x40` request, explicit or implied by `signatureScheme`, with `-32602`: its unsigned `raw` result would need the public key, which the call object lacks. |
| `eth_subscribe` | Supports `newHeads`, `logs`, `monadNewHeads` and `monadLogs`. Matching native receipt logs follow the ordinary log format. |

The hash is Keccak-256 of `0x40 || RLP([chain_id, features])`. Omitted and explicitly empty access lists have distinct commitments. The nested CALL keys are `0x08` destination, `0x09` value and `0x0a` input.

## Raw submission errors

| Input | Async code | Sync code |
| --- | --- | --- |
| Well-framed unsupported feature, including `0x05` or `0x0d` | `-32010` | `-32010` |
| Malformed bytes or malformed auxiliary data | `-32602` | `5` |
| Wrong chain ID | `-32003` | `-32003` |
| Pool rejection, including a failed authentication: an invalid signature, `SENDER` that is not the signer or the key's address, or an inactive feature or scheme | `-32000` | `-32000` |

A well-formed auxiliary witness on a future-feature submission preserves the unsupported-feature error. ECDSA and Level 1 `FLEX_AUTH` submissions require an empty auxiliary list. The RPC does not verify signatures; the pool does, and reports failures as drops.
