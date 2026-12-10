# Type 0x40 on JSON-RPC

Type `0x40` is a sender-paid single call or contract creation with ECDSA authentication. Admission follows the execution revision for the block timestamp. The built-in devnet enables it from genesis.

| Methods | Native transaction behavior |
| --- | --- |
| `eth_sendRawTransaction`, `eth_sendRawTransactionSync` | Accept `0x40 \|\| RLP([chain_id, features, []])`. The async result is the canonical transaction hash. The sync result is the standard receipt. |
| Transaction-by-hash and transaction-by-block-and-index methods | Return the Ethereum transaction fields, including `type: "0x40"`, sender, signature, fees and block metadata. `to` is null for creation. An omitted or explicitly empty signed access list is displayed as `accessList: []`. Present entries are preserved. `authorizationList` is empty. The object omits `calls` and `feePayer`. |
| `eth_getBlockByHash`, `eth_getBlockByNumber` | Full blocks use the same transaction projection. Hash-only blocks use canonical transaction hashes. |
| `eth_getTransactionReceipt`, `eth_getBlockReceipts` | Return standard typed receipts. The wire encoding is `0x40 \|\| RLP([status, cumulativeGasUsed, logsBloom, logs])`, where status is zero or one. |
| `debug_getRawTransaction`, `debug_getRawBlock`, `debug_getRawReceipts` | Return the canonical two-field transaction, block RLP containing the same typed bytes, and four-field receipts, respectively. |
| `eth_call`, `eth_estimateGas`, `eth_simulateV1` | Recognize the baseline single-call fields and access list. Unsupported native call fields are invalid parameters. |
| `eth_fillTransaction` | Rejects an explicit `0x40` request with `-32602`. |
| `eth_subscribe` | Supports `newHeads`, `logs`, `monadNewHeads` and `monadLogs`. Matching native receipt logs follow the ordinary log format. |

The hash is Keccak-256 of `0x40 || RLP([chain_id, features])`. Omitted and explicitly empty access lists have distinct commitments. The nested CALL keys are `0x08` destination, `0x09` value and `0x0a` input.

## Raw submission errors

| Input | Async code | Sync code |
| --- | --- | --- |
| Well-framed unsupported feature, including `0x05`, `0x0b`, `0x0c` or `0x0d` | `-32010` | `-32010` |
| Malformed bytes or malformed auxiliary data | `-32602` | `5` |
| Wrong chain ID | `-32003` | `-32003` |
| Pool rejection | `-32000` | `-32000` |

A well-formed auxiliary witness on a future-feature submission preserves the unsupported-feature error. Baseline ECDSA submissions require an empty auxiliary list.
