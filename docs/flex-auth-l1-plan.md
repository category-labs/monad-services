# Flexible authentication, Level 1: RPC plan

- **Branch:** `feat/flex-auth-l1`
- **Base:** `feat/universal-tx-0x40-base` ([category-labs/monad-services#51](https://github.com/category-labs/monad-services/pull/51), `dc0e1fc`)
- **Depends on:** monad `feat/flex-auth-l1` and monad-bft `feat/flex-auth-l1`. The monad branch's `docs/flex-auth-l1-plan.md` holds the Level 1 rules and the canonical decision log.
- **Status:** draft, opened 2026-12-10

This file mirrors the status of the decisions that affect the RPC. Update the execution plan's decision log first, then this file.

Line references point at `dc0e1fc` and will drift as this branch changes.

## 1. Goal

Accept, look up, project and estimate Level 1 transactions as the JSON-RPC section of the universal transaction specification requires.

## 2. Specification requirements

- **Raw sends** (`eth_sendRawTransaction`, `eth_sendRawTransactionSync`):
  - The parameter is `submitted_tx`: `0x40 ‖ rlp([chain_id, features, auxiliary_data])`, with empty auxiliary data at Level 1.
  - The result is the `keccak256` of the canonical two-field transaction.
  - A feature the node does not support gets a specific error code (`-32010` today).
- **Transaction objects** for a flex transaction:
  - `from` is the authenticated sender, taken from the `SENDER` feature.
  - `v`, `r`, `s` and `yParity` are `0x0`.
  - The other fields follow the baseline.
  - `pp` and `auth_data` are not exposed in the eth namespace.
- **Estimation** (`eth_estimateGas`, `eth_createAccessList`, `eth_fillTransaction`):
  - The call object accepts two optional fields: `signatureScheme` (the `scheme_id`) and `ppByReference` (bool).
  - The returned gas includes that scheme's authentication cost.
  - Without `signatureScheme`, the estimate assumes ECDSA.
- **Debug namespace:** `debug_getRawTransaction` returns the canonical transaction, and its hash must match the request.
- **Unchanged:** `eth_call`, `eth_simulateV1`, receipts, logs and subscriptions.

## 3. Decisions this PR depends on

| ID | Decision | Status | Impact here |
|---|---|---|---|
| D1 | Level 1 scope | Decided | `0x0b` and `0x0c` stop returning `-32010`, and `0x0c` may accompany `0x06`. `0x05`, `0x0d` and unknown keys keep `-32010`. `ppByReference: true` is rejected. `signatureScheme` accepts `0x01` (ML-DSA-65) and `0x02` (SLH-DSA-SHA2-128s). |
| D2 | Authentication gas | Open | Estimates include it. The 21,000-gas transfer shortcut must add it. |
| D5 | Rust transaction and authentication API | Open | Serialization of `MonadTransaction`, JSON decoding of flex objects, and `from`. |
| D6 | Event-ring representation | Proposed | Decides whether recent raw transactions come from the event buffer or from TrieDB. |
| D10 | RPC surface | Proposed | Error codes, `signatureScheme` validation, and `eth_fillTransaction`. |
| D13 | Build order inside Level 1 | Proposed | Commit order only, in one PR: first accept and project `SENDER` with its ECDSA rule, then add `FLEX_AUTH`, `signatureScheme` and `ppByReference`. |

D10, as proposed:

- Authentication failures arrive as txpool drops: `-32000` with the new drop reason's text.
- `ppByReference: true`, or an unknown or inactive `signatureScheme`, returns `-32602`.
- `signatureScheme` on an explicit non-0x40 call object returns `-32602`. Still to decide: whether `signatureScheme` without a type implies 0x40.
- `eth_fillTransaction` keeps rejecting 0x40 at Level 1.

## 4. Baseline behaviour

### Raw sends

In `crates/monad-rpc/src/handlers/eth/txn.rs`:

- `validate_and_decode_tx` (`:149-183`) decodes with `decode_submission_with_error` and maps `UnsupportedFeature` to `-32010` (`:155-166`). It checks only replay protection and the chain ID.
- Signature, gas and fork checks happen in the pool. `submit_to_txpool` (`:185-253`) maps drops to `-32000` with the reason text.

### Sender

The RPC never needs the sender. Status is keyed by hash, and the address index is filled from pool `Insert` events (`crates/monad-rpc/src/txpool/state.rs:224-236`).

### Transaction objects

- `MonadTransaction` (`crates/monad-rpc/src/types/eth_json.rs:87-128`) wraps `rpc::Transaction<TxEnvelope>`.
- `from` is the sender that execution recorded: the event `sender`, or `TxEnvelopeWithSender` in TrieDB and archives.
- `v`, `r`, `s` and `yParity` come from alloy's serialization of the ECDSA signature.

### Recent data

- Recent data is read from the event buffer first (`crates/monad-rpc/src/data/mod.rs:338-342`, `:411-424`).
- `debug_getRawTransaction` and `debug_getRawBlock` re-encode envelopes (`crates/monad-rpc/src/handlers/debug.rs:173-192`, `:50-100`).

### Call objects

In `crates/monad-rpc/src/handlers/eth/call.rs`:

- `CallRequest` is at `:55-76`. `call_type` rejects unknown keys for 0x40 (`:146-190`).
- The 0x40 arm of `TryFrom` (`:389-433`) builds `TxMonad` with a zero signature.
- Estimates execute in C++, which computes intrinsic gas.

Two other estimation paths, both in `crates/monad-rpc/src/handlers/eth/gas.rs`:

- `eth_estimateGas` returns 21,000 directly for plain transfers (`:392-411`).
- `eth_fillTransaction` rejects 0x40 (`:196-219`).

### Fork retry

`txpool/state.rs:114-130` re-forwards a native transaction that was previously dropped as `UnsupportedTransactionType`.

## 5. Work breakdown

### 5.1 Dependencies

- [ ] Move the `category-labs/monad` revisions (`Cargo.toml:21-23` and `:28`) and the `[patch]` entries (`:116-118`) to the execution Level 1 commit.
- [ ] Move the monad-bft revisions (`:14-31`) to the consensus Level 1 commit. The execution revision must equal that commit's `monad-execution` gitlink.
- [ ] Keep `Cargo.lock` in sync. The OpenRPC workflow runs `cargo run --locked`.

### 5.2 Raw sends

- [ ] Accept `0x0b` and `0x0c` through the updated decoder. `-32010` stays for `0x05`, `0x0d` and unknown keys.
- [ ] Update the tests that expect `-32010` for Flex Auth: the table at `txn.rs:594-597` (inside `:552-613`) and `raw_send_methods_distinguish_flex_auth_from_malformed_submissions` (`:615-676`).
- [ ] Surface authentication failures through the new drop reason (D10). Keep the RPC thin: it does not verify signatures.

### 5.3 Transaction objects (D5, D6)

- [ ] Serialize flex transactions with `from` set to the sender, and with zero `v`, `r`, `s` and `yParity`. Update the schema sample (`eth_json.rs:118-128`).
- [ ] Event-buffer path: build flex transactions from events per D6, so that `debug_getRawTransaction` and `debug_getRawBlock` stay byte-exact. If D6 is not adopted, route flex transactions to TrieDB instead.
- [ ] TrieDB and archive path: confirm that flex records decode through `parse_tx_content` (`data/mod.rs:1318-1339`).
- [ ] Add flex cases to the round-trip tests that decode typed JSON (`eth_json.rs`, `event/server.rs`, `data/buffer`).

### 5.4 Estimation (D2, D10)

- [ ] Add `signatureScheme` and `ppByReference` to `CallRequest` (`call.rs:55-76`), and accept them in `call_type` (`:146-190`).
- [ ] Add both fields to the schema sample (`:204-234`). The OpenRPC generator shows only fields present there.
- [ ] Build the flex placeholder in the 0x40 arm of `TryFrom` (`:389-433`), following section 5.6 of the execution plan. Reject `ppByReference: true` and inactive schemes.
- [ ] Add authentication gas to the 21,000-gas transfer shortcut (`gas.rs:392-411`), or skip the shortcut when `signatureScheme` is set.
- [ ] Pass the scheme through `eth_createAccessList` (`call.rs:1032-1153`).
- [ ] Keep `eth_fillTransaction` rejecting 0x40 (`gas.rs:196-219`) unless D10 changes.

### 5.5 Txpool state

- [ ] Extend the fork-retry rule (`txpool/state.rs:114-130`) if flex transactions dropped before activation use a reason other than `UnsupportedTransactionType`.

### 5.6 Documentation

- [ ] Update `docs/rpc-type40-compatibility.md`:
  - the scope (line 3)
  - the transaction object (line 8)
  - estimation (lines 12-13)
  - the error table (lines 20-25)
  - the auxiliary-data note (line 27)

## 6. Limits

- **HTTP request body:** 2,000,000 bytes (`crates/monad-rpc/src/cli.rs:85-86`). Hex encoding doubles the size, so one batch carries about 180 ML-DSA-65 or 120 SLH-DSA raw transactions.
- **WebSocket frame:** 256 KiB (`crates/monad-rpc/src/websocket/handler.rs:55`).
- **Per-transaction size:** the RPC has no cap. The pool's cap is 384 KiB.

## 7. Tests

- [ ] Both raw-send methods with the execution vectors: acceptance, hash and error codes.
- [ ] Lookups of a flex transaction from the event buffer and from TrieDB: `from`, the zero signature fields, and the bytes and hash returned by `debug_getRawTransaction`.
- [ ] `eth_estimateGas` with and without `signatureScheme`: the difference equals each scheme's authentication gas.
- [ ] Rejections: `ppByReference: true`, an unknown or inactive scheme, and `signatureScheme` on a non-0x40 type.
- [ ] A review of the OpenRPC diff.

## 8. Change log

| Date | Decision | Change |
|---|---|---|
| 2026-12-10 | All | Plan created. Statuses mirror the execution plan. |
| 2026-12-10 | D13 | Mirrored: D13 proposed. |
| 2026-12-10 | D1, D13 | Mirrored: D1 decided, D13 reworded as commit order only. |
| 2026-12-10 | D1 | Mirrored: SLH-DSA deferred; only scheme `0x01` is active. |
| 2026-12-10 | D1 | Mirrored: SLH-DSA restored; `signatureScheme` accepts `0x01` and `0x02`. |
