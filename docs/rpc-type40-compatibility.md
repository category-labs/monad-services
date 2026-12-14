# RPC surface changes and compatibility

The RPC service supports native `0x40` transactions using the consensus types from [monad-bft #3352](https://github.com/category-labs/monad-bft/pull/3352) and the execution codecs from [monad #2840](https://github.com/category-labs/monad/pull/2840). Method names and parameter structures remain unchanged. No breaking JSON-RPC change is intended for existing Ethereum transaction types `0x0`–`0x4`, and none remains identified in the comparison below after the compatibility fixes.

Native transactions extend the response types and numeric ranges clients can encounter. Strict Ethereum-only decoders need updating on native-enabled networks, and direct Rust integrations have source API changes. These boundaries are detailed below.

The native scope is sender-paid calls, contract creation and optional access lists at the native execution revision. Authorization lists, sponsorship, batching, nonempty auxiliary data and node-managed signing are outside this milestone. See the [development profile](https://github.com/category-labs/monad-bft/blob/9a4a8ec750da239912df27d0e0a86c66f9caf2db/docs/monad-type-40.md) for the paired execution implementation and runtime setup. Set the same `MONAD_DEVNET_FORK_TS` on RPC, genesis and execution as the BFT devnet override’s `execution_v_next_activation`. The built-in devnet enables the revision from genesis. Mainnet, testnet and Hive have no activation scheduled.

Both raw submission methods return JSON-RPC code -32010 for a structurally valid unsupported top-level feature. This includes submissions with a partial cleartext CALL or well-formed auxiliary witnesses. The message includes the first unsupported registry key. A baseline-only submission still requires all three CALL fields and an empty auxiliary list. Malformed input, a wrong chain ID and a transaction rejected by the pool retain their method-specific errors.

The three transaction lookups and both full-block methods return the executed single call in calls and the sender in feePayer. The destination is null for creation. Missing accessList and authorizationList are reported as empty arrays. An omitted signed access-list feature and an explicit empty one still have distinct signing digests and hashes. Use debug_getRawTransaction for the exact canonical bytes.

## Matched dependencies

The services workspace pins consensus to `9a4a8ec750da239912df27d0e0a86c66f9caf2db` and execution to `d75c95612a9a171a5c4d72c143f8a81cbc4636c4`, the revision in the BFT submodule. The RPC simulation and event crates come directly from execution. Cargo resolves one copy each of `monad-transaction` and `monad-triedb` for the RPC, archive and consensus crates.

## RPC surface compared

| Surface | Change for native `0x40` | Compatibility for existing Ethereum transactions |
| --- | --- | --- |
| `eth_sendRawTransaction`, `eth_sendRawTransactionSync` | Accept the `0x40` prefix followed by `RLP([chainId, signedFeatures, []])`. Use the two-field canonical transaction's hash for the hash result or synchronous receipt's `transactionHash`. The pool checks the active revision at admission. | Existing envelope bytes, hashes, signer recovery, unprotected-legacy policy and method-specific decode errors are preserved. Wrong-chain submissions retain `-32003` (`TransactionRejected`). |
| `eth_call`, `eth_estimateGas` and shared call-request consumers | Explicit `type: "0x40"` selects native conversion, preserving uint128 fees, contract creation and omitted versus empty access lists. Unsupported authorization/blob fields and invalid fee combinations are rejected. | Existing fee/type inference, defaults, integer boundaries and creation-size errors match the baseline converter. |
| `eth_fillTransaction` | Explicit native fill remains unsupported. | Existing request/response structures and Ethereum type selection are preserved. |
| Transaction lookups and full/hash-only block responses | Return native transaction objects or canonical hashes, including mixed Ethereum/native blocks. Native objects retain `type: "0x40"` and bounded fee/chain quantities. | Existing transaction fields, pending/mined metadata and JSON quantities match the baseline representations for types `0x0`–`0x4`. |
| `eth_getTransactionReceipt`, `eth_getBlockReceipts`, synchronous send receipts | Return native receipt types with standard receipt fields and uint128 effective gas prices. | Success/revert, call/creation, optional blob fields, logs and historical legacy receipt roots retain their representation. |
| `eth_getLogs` and receipt log extraction | Handle native receipts through the common log filtering path, preserving canonical transaction hashes, ordering and log metadata. | Existing log fields and address/topic filters are preserved. Native and Ethereum variants share regression coverage. |
| `eth_feeHistory` | Include native transactions using the profile's uint128 fee quantities. | JSON quantities remain hex strings. Optional/empty rewards and Ethereum fee-cap/base-fee boundaries match Alloy. |
| Debug raw transaction/receipt/block paths | Encode canonical native transactions and five-field native receipts. The submission wrapper is not part of raw canonical transaction output. | Existing raw and network-RLP bytes match Alloy. Ethereum envelopes gain no auxiliary field. |
| WebSocket event payloads | Transaction and receipt events use the shared serializers that support native types. | Subscription names, filters and existing Ethereum payload fields are preserved. |
| `eth_simulateV1` | Uses the shared transaction envelope and forwards the existing validation flag to the updated execution API. | Preserves both upstream validation modes, including `validation: false`. |

Implementation: [submission](../crates/monad-rpc/src/handlers/eth/txn.rs), [call conversion](../crates/monad-rpc/src/handlers/eth/call.rs), [fees](../crates/monad-rpc/src/handlers/eth/gas.rs), [data and logs](../crates/monad-rpc/src/data/mod.rs), and [shared RPC representations](https://github.com/category-labs/monad/blob/d75c95612a9a171a5c4d72c143f8a81cbc4636c4/rust/crates/monad-transaction/src/rpc.rs).

The existing Ethereum call converter infers encoding from fee and authorization fields even when a type is supplied. That behavior, including access lists with legacy gas pricing, is preserved; only explicit `type: "0x40"` takes the new conversion branch.

## Breaking changes and consumer impact

| Consumer | Impact and required action |
| --- | --- |
| JSON-RPC clients processing existing Ethereum transactions | **No breaking wire change identified in the compared cases.** Existing requests, response field meanings, encodings, hashes and error categories are retained. The validation scope below bounds this conclusion. |
| Clients with exhaustive Ethereum-only transaction or receipt decoders | **Can break on native-enabled devnets.** Add `0x40` decoding before reading native transactions, receipts, mixed blocks or transaction/receipt events. A client can encounter these responses even if it only submits Ethereum transactions. Raw-byte consumers also need the native transaction and receipt formats. |
| Clients using uint128 fees | Native fee caps, effective prices and rewards now fit uint128; outer chain IDs fit uint64. Values remain uint256. JSON remains hex quantities. |
| Rust code depending directly on RPC/envelope types | **Source API changes.** The native envelope remains in `monad-transaction` and now implements Alloy's `Transaction` trait. Its RPC exports alias Alloy generic types; fees/outer chain IDs now use u128/u64. Import the traits and update callers of the former custom wrappers. |
| Deployments sharing execution event rings | **Internal schema change.** Build execution producers and RPC readers from the paired revisions and use a fresh event ring. Old live rings are rejected by production schema validation; see the [development profile](https://github.com/category-labs/monad-bft/blob/9a4a8ec750da239912df27d0e0a86c66f9caf2db/docs/monad-type-40.md). |

Transaction JSON object member order can change. Fields and values are preserved for existing Ethereum transactions, but byte-for-byte JSON comparisons must normalize object order. Member order is not part of the JSON-RPC contract.

## Compatibility fixes included

- **Wrong-chain errors:** Both raw-send methods retain `-32003` (`TransactionRejected`) for a transaction chain mismatch, including in-range uint64 native chain IDs in the message. Oversized native IDs now fail decoding instead. Before activation, a pool rejection returns `-32000` with `Unsupported transaction type`. Resubmitting the same native transaction after a type rejection asks the pool again, so the signed bytes can be admitted at activation. Historical call and estimate requests use the selected block revision. Simulation uses each simulated block’s timestamp.
- **Nullable receipt prices:** The shared Rust receipt reader accepts missing/null `effectiveGasPrice` and its `gasPrice` alias as zero, preserving the previous Alloy behavior. The Alloy reader now retains uint128 precision; malformed, overflowing or duplicate fields remain errors. This fix is in the pinned execution crate. It affects receipt deserialization by Rust consumers; the server continues to emit a numeric hex quantity.

## Regression tests and validation

Historical comparison baseline before the RPC repository split: BFT master `e844f6086acac664f4bd2a8ffcc99f3b5ce4b9af`. Reviewed implementation: BFT `6dab54f1efcc6ade9bb2f3225b3c31dfcf13874f`, with execution `d2fadff7c960e655ff7d3e76ea244f4dc8346aa4` from [PR #2840](https://github.com/category-labs/monad/pull/2840). Both BFT revisions use Alloy 2.0.4.

Recorded compatibility-fix validation on Linux x86-64 category-box, **2026-11-13**, passed all **221 tests**, with no failures or ignored tests:

| Check | Coverage | Result |
| --- | --- | --- |
| [Shared transaction crate](https://github.com/category-labs/monad/blob/d75c95612a9a171a5c4d72c143f8a81cbc4636c4/rust/crates/monad-transaction/tests/rpc.rs) | Codec/framing coverage and receipt-reader defaults, aliases, null handling and 256-bit boundaries | 17 passed across the crate |
| [Ethereum wire compatibility](../crates/monad-rpc/tests/ethereum_wire_compat.rs) | Types `0x0`–`0x4`: encodings, hashes, recovery, transaction/receipt/block/fee-history JSON and reader behavior | 13 passed |
| Full RPC unit suite | [252 call-conversion combinations plus 19 boundary cases](../crates/monad-rpc/src/handlers/eth/call/ethereum_rpc_compat.rs), [384 raw-admission combinations and native chain checks](../crates/monad-rpc/src/handlers/eth/txn/ethereum_rpc_compat.rs), [native log handling](../crates/monad-rpc/src/data/native_logs_tests.rs), existing fill-transaction, event and WebSocket tests | 191 passed |

Historical event fixtures use a test-only snapshot adapter; production event-ring schema validation remains strict. Formatting and whitespace checks passed in both Rust workspaces. Logs and the validated source snapshot are retained under `.build/type40/category-box-rpc-compat-fixes-3352/` in the integration checkout.

To reproduce with the execution/TrieDB libraries and repository toolchain available:

```sh
cargo test --locked --release -p monad-rpc --test ethereum_wire_compat
cargo test --locked --release -p monad-rpc --lib
cargo +nightly-2025-12-09 fmt --all --check
# In the matching execution checkout:
cargo test --locked --release --manifest-path rust/Cargo.toml -p monad-transaction
```

This comparison covers the listed representations and handler cases, not complete live endpoint or state-transition equivalence. Blob cases establish representation compatibility, not blob-transaction admission. Restart/replay, archive/MongoDB queries and a live wallet session remain outside this review.

## Numeric-bound amendment (2026-11-16)

The approved profile now bounds native fee caps to uint128 and outer chain IDs to uint64. Shared RPC types reuse Alloy 2.0.4 directly. This removes the experimental branch's extra tolerance for receipt/effective/blob-price quantities above uint128; it restores the pinned upstream receipt type's domain. Existing Ethereum requests and emitted responses retain their baseline ranges and formats. Synthetic out-of-range Ethereum transaction `gasPrice` metadata follows Alloy's existing saturation behavior; native transaction metadata is explicitly rejected instead. Missing/null receipt-price compatibility remains intact.

Native requests are checked before effective-price normalization, and native RPC transaction JSON rejects oversized `gasPrice` rather than inheriting Alloy's metadata saturation. Values and gas/balance arithmetic remain uint256. In-range native canonical encoding, hashes, receipt encoding and standard JSON fields are unchanged. Oversized native raw inputs use the existing method-specific decode error, including oversized chain IDs that previously reached wrong-chain validation.

The earlier validation results above describe the previous wide-quantity implementation. The amended sources pass 19 shared-crate tests, 14 Ethereum wire tests and all 193 RPC unit tests on category-box. Execution `6be73f870c34e4ba380dfe8ec0e6430d8022edeb` introduced the amendment; broader paired validation is recorded in [the development profile](https://github.com/category-labs/monad-bft/blob/9a4a8ec750da239912df27d0e0a86c66f9caf2db/docs/monad-type-40.md#alloy-numeric-bound-amendment-2026-11-16). No deployment or Viem/Rabby bound change is included.

## Rust client crate (2026-11-17)

Both `monad-transaction` and the new `monad-alloy` client crate live in the execution repository's Rust workspace. Their responsibilities are separate: nodes consume only the protocol crate, while applications use the Alloy network/request/provider adapter. The shared RPC aliases and Ethereum serializers are unchanged; no RPC methods, JSON fields, native commitments or submission encodings change.

BFT retains its path dependency through the existing execution submodule. See the [development profile](https://github.com/category-labs/monad-bft/blob/9a4a8ec750da239912df27d0e0a86c66f9caf2db/docs/monad-type-40.md#rust-crate-separation-2026-11-17) for the package boundaries and validation results. No separate shared repository or additional publication dependency is introduced.
