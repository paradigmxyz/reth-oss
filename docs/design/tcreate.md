# Experimental TCREATE on the Bogota branch

This profile adds EIP-8360 to the Bogota devnet-3 base. TCREATE is outside the published devnet-3 scope and remains disabled unless the genesis configuration explicitly sets `eip8360Time`. The normative baseline is EIP-8360 at `b10b1fb797ca0432cd9892cb9b2f0ede8301bec0`.

Add the activation to an existing Bogota genesis configuration:

```json
{"eip8360Time": 0}
```

Integer and hexadecimal timestamps use the same typed deserialization as other fork timestamps. The feature activates only once both Bogota and this timestamp are active. A later transition participates in fork IDs and fork filters. Use a separate devnet genesis and configure every execution client with the same experimental rules.

The draft does not assign an opcode byte. This implementation uses **`0xf6` provisionally**. It is not a final protocol assignment.

## Execution rules

- Address derivation uses the `0xfe` domain. TCREATE does not increment its creator's nonce, including on collision or failed initialization. The nonce-limit precheck still applies.
- The target is marked transient before initialization. Its marker and all changes revert with the containing frame. Persistent storage instructions fail in the account's execution context before accessing a storage slot; ordinary transient storage remains available.
- CREATE and CREATE2 inside a transient account retain their ordinary persistent behavior. Nested TCREATE creates another transient account.
- Code and nonce are removed before transaction state is streamed or recorded in the BAL. Balances survive; ordinary empty-account cleanup still applies.
- Account-creation and code-deposit state gas are waived. Initcode, memory, hash and access costs remain, including the non-refundable account-write component of CREATE_ACCESS. Balance changes use the EIP-8360 state-gas table and normal EIP-8037 refill rules.
- Frame-transaction refills return to the frame that funded the outstanding balance charge. A later frame cannot spend another frame's state budget. Funding before TCREATE is tracked too.
- SELFDESTRUCT transfers the balance without marking the transient account destroyed. Finalization removes its code and nonce.
- Interpreter and compiled builtins use the same host lifecycle and balance accounting. Traces identify transient creation as `TCREATE` / `tcreate`.

## Specification boundaries

EIP-684 permits creation over an account with zero nonce and empty code even if it has pre-existing storage. EIP-8360 also says finalization does not delete storage. This implementation preserves such storage for a surviving balance-only account, while prohibiting access to it from the transient context. An empty account is still deleted under EIP-161.

EIP-7906 defines TXTRACE values at the time the opcode executes, while EIP-8360 finalizes code and nonce at transaction end. Assertions therefore see the live transient code/nonce; the finalized BAL contains no corresponding writes. The claim that assertions always observe the final transaction outcome needs an explicit clarification for this combination.

The TCREATE gas prose does not explicitly decompose CREATE_ACCESS. This profile retains its ACCOUNT_WRITE component per operation and charges the destination's actual warm/cold access separately, in addition to the 100-gas opcode base. It never introduces an ACCOUNT_WRITE refund.

The final opcode assignment, combined assertion semantics and reference fixtures should be reconciled before this profile is used for a shared conformance claim.

## Validation

The EVM branch contains lifecycle, gas, storage-context, BAL, frame-refill, rollback and compiled-builtin regressions. `cargo bench -p evm2 --bench tcreate --profile dev --no-default-features --features std,parse,secp256k1` measures ordinary arithmetic, storage and calls; its seven-sample medians help compare the pinned base with this implementation.

Validated locally with Rust 1.100.0-nightly:

- 1,319 EVM, inspector and compiled-builtin tests passed, including the new transient-creation regressions.
- All 97 affected Reth library tests passed; Alloy genesis/binary-compatibility and trace-schema tests passed (102 tests).
- The EVM and affected Reth crates build without default features, and the JavaScript tracer builds with its optional feature enabled.
- Targeted Rust formatting, TOML formatting and Zepter checks pass. Clippy completes with existing warnings. Whole-workspace Rust formatting still reports pre-existing doc-comment wrapping in `crates/tasks/src/pool.rs`.
- Compiler code without the LLVM backend passes its check. Full LLVM JIT/AOT execution remains unverified: this checkout requires LLVM 23, and the local installation is LLVM 18 without a compatible `llvm-config`.

The ordinary interpreter benchmark compared the pinned base with this implementation in six alternating runs, with 30,000 transactions per sample. The median changes were arithmetic -0.76%, SLOAD +2.86%, SSTORE +3.49%, and CALL -3.28%. These noisy microbenchmarks are not a devnet-throughput result or a statistical guarantee of unchanged performance. The transient flag fits in the existing account-flags byte, and storage restriction checks share the existing account lookup.
