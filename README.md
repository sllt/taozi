# Taozi (`taozi`)

**Taozi** is a pure-Rust (Edition 2024, MSRV `1.88+`) dual-mode, fault-tolerant distributed Actor runtime that unifies **Tokio multi-thread work-stealing (`Shared`)** and **thread-per-core CPU-pinned `!Send` shards (`Pinned`)** behind one strongly-typed API, with optional **QUIC mTLS 1.3 clustering**, **anti-split-brain `etcd` routing**, **native Erlang/OTP Distribution v6 + `gen_server` interop**, and **zero-nesting observability (Tracing, Web, Ratatui TUI)**.

---

## Core Design Highlights

- **Zero-Boilerplate Typed Macros & Zero-Alloc Core (`#[derive(Actor)]`, `#[messages]`)**
  - Write ordinary Rust methods; `#[messages]` generates strongly typed message structs, optional closed monomorphic enums (0 vtable, 0 boxing), and automatic return-type deduction — **no `#[derive(Reply)]` required** (return any third-party `Send + 'static` type directly).
  - Open extension mode uses a **32-byte fixed `DynEnvelope`** with 24B inline SBO (even `String` / `Vec<u8>` calls stay **0 heap allocations** in steady state) and a single-atomic 6-bit **`RawCallSlot`** pool.
- **Unified Dual-Mode Scheduler (`Shared` + `Pinned !Send`)**
  - `pub trait Actor: Sized + 'static` does **not** require `Send`.
  - **Tier A (`Shared`)**: elastic Tokio work-stealing pool with 16-message lock-free batching, stealable `run-next` handoff, and async checkout (`#[message(async)]`).
  - **Tier B (`Pinned`)**: CPU-pinned OS threads running `current_thread` Tokio + `LocalSet`. Actors can hold `!Send` state (`Rc<RefCell<...>>`, thread-local arenas, embedded VMs) with **0-lock, 0-atomic same-core queues** and coalesced cross-core wakeups, while all external threads hold the exact same `Clone + Send + Sync` `ActorPid<A>` / `ActorRef<A>` handles under **`#![forbid(unsafe_code)]`**.
- **Tri-Channel Isolation, Drop-Outside-Lock & Poisoned State Isolation**
  - Physically isolated `sys_queue`, bounded business mailbox, and bypass reply channels (`RawCallSlot` / QUIC Reply stream): 100% full business mailboxes never block `Stop`, `Down`, `Exit`, `Inspect`, or `Call` replies.
  - Business errors (`Message::Reject`) never crash actors; `panic!` marks the actor **`Poisoned`**, skips `on_stop(&mut self)`, passes `None` to `on_undelivered`, and destroys state outside all runtime locks before supervision restarts a fresh incarnation.
- **Cross-Mode Supervision, `Monitor` / `Link` & Zero Global Singletons**
  - `Shared` supervisors transparently supervise `Pinned` `!Send` children (and vice versa) with `OneForOne` / `OneForAll` / `RestForOne`, sliding-window budgets, strict reverse-order async shutdown, `Unresponsive` path isolation, and lossless `PreserveRef` mailbox handoff.
  - Multiple isolated `ActorSystem` and `ErlangNode` instances coexist cleanly in one process.
- **Strict `unsafe` Boundary**
  - Root `taozi` enforces `unsafe_code = "deny"` — `unsafe` is permitted **only** inside two Miri (Stacked & Tree Borrows) + Loom exhaustively verified primitive modules (`envelope::sbo` and `call::slot`). Every other module, test, example, and sub-crate enforces **`#![forbid(unsafe_code)]`**.

---

## Quick Start

```rust
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use taozi::prelude::*;

#[derive(Debug, PartialEq, Eq)]
pub struct InsufficientQty;

/// Tier B (`Pinned`) `!Send` actor holding `Rc<RefCell<...>>` — zero locks, zero atomics on core!
#[derive(Actor)]
pub struct OrderBook {
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
}

#[messages]
impl OrderBook {
    pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<usize, InsufficientQty> {
        if qty == 0 {
            return Err(InsufficientQty); // Business Reject: never crashes the actor!
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        Ok(bids.len())
    }

    pub fn best_bid(&self) -> Option<u64> {
        self.bids.borrow().iter().map(|(p, _)| *p).max()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_builder("node_a")?
        .worker_count(2)
        .pinned_shards(2)
        .build();

    let book = sys
        .spawn_pinned(
            ShardId(0),
            || OrderBook {
                bids: Rc::new(RefCell::new(Vec::new())),
            },
            SpawnOptions::new().with_name("book_btc"),
        )
        .await?;

    assert_eq!(book.call(PlaceBid { price: 65_000, qty: 2 }).await?, 1);
    assert!(matches!(
        book.call(PlaceBid { price: 65_000, qty: 0 }).await,
        Err(CallError::Rejected(InsufficientQty))
    ));
    assert_eq!(book.call(BestBid).await?, Some(65_000));

    sys.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
```

---

## Workspace Crates

| Crate | Description | `unsafe` Policy | Core Coupling |
| :--- | :--- | :---: | :--- |
| **`taozi`** | Dual-mode actor runtime (`Shared` + `Pinned`), 32B SBO, `RawCallSlot`, supervision, `Monitor`/`Link`, diagnostics & `Inspector` | `deny` (only `envelope::sbo` & `call::slot`) | Zero net / serde / Erlang / UI deps |
| [`taozi-macros`](crates/taozi-macros/README.md) | `#[derive(Actor)]`, `#[derive(WireSchema)]`, `#[messages(closed, remote, erlang)]` | `forbid` | Proc-macro only |
| [`taozi-cluster`](crates/taozi-cluster/README.md) | Pure-Rust `quinn` QUIC + `rustls` mTLS 1.3 + `postcard` distributed layer (3-class streams, watermarked cancel GC) | `forbid` | Optional |
| [`taozi-etcd`](crates/taozi-etcd/README.md) | Optional anti-split-brain `etcd` v3 directory (Lease `/nodes/` + non-Lease monotonic-`Epoch` CAS `/routes/`) | `forbid` | Optional |
| [`erlang-dist`](crates/erlang-dist/README.md) | Standalone pure-Rust Erlang/OTP Distribution v6, bounded ETF, `serde_etf`, EPMD v4, `inet_tls`, 2048-slot Atom Cache | `forbid` | **Zero `taozi` dep** |
| [`taozi-erlang`](crates/taozi-erlang/README.md) | Zero-boilerplate bidirectional `gen_server` bridge (`export_pid`/`export_ref`, `Reply-before-DOWN`, reentrant `request_erlang`) | `forbid` | Optional |
| [`taozi-observer`](crates/taozi-observer/README.md) | Zero-nesting Root-Span + Link `tracing`, embedded HTTP Web Observer, and Ratatui terminal TUI | `forbid` | Optional |

---

## Verified Benchmark Highlights

Measured on Linux x86\_64 (Intel Xeon Platinum 8369B, 4 pinned cores via `taskset -c 0-3`, native OS `System` allocator; full 12-scenario report in [`benches/compare_suite/RESULTS.md`](benches/compare_suite/RESULTS.md)):

| Scenario | Taozi Tier A (`Shared`) | Taozi Tier B (`Pinned`) | Kameo `v0.22.2` | Ractor `v0.16.6` | Go `Tao v0.4.0` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **1P1C Tell** (`cap=4096`) | **8.68 M/s** | **9.92 M/s** (same-core) | 3.03 M/s | 3.46 M/s | 8.22 M/s |
| **1P1C Ask (`u64`)** | **997.4 K/s** (`p50=680ns`)<br>**`0.0000 alloc/op`** | 265.3 K/s (cross-core)<br>**`0.0000 alloc/op`** | 808.3 K/s<br>`5.0000 alloc/op` | 1.33 M/s<br>`2.0000 alloc/op` | 651.1 K/s |
| **24B `String` Ask** | **927.7 K/s** (**`0.0000 alloc/op`**) | — | 877.5 K/s (`5 alloc/op`) | 1.24 M/s (`2 alloc/op`) | 700.6 K/s |
| **2-Actor PingPong** | **3.46 M/s** | **14.67 M/s** (same-core) | 1.30 M/s | 1.86 M/s | 3.84 M/s |
| **Erlang ThreadRing (503)** | **3.23 M/s** | **10.54 M/s** (same-core) | 1.07 M/s | 1.16 M/s | 3.56 M/s |
| **Spawn + Stop Churn (20k)** | **307.9 K/s** | 66.6 K/s | 138.5 K/s | 221.5 K/s | 58.9 K/s |
| **100k Wide Tree Shutdown** | **115.5 ms** (strict reverse) | — | — | — | — |
| **100k Idle Actors + 60s Timers** | **173.1 MiB** (`~1,814 B/actor`, **4 tasks**) | — | 695.5 MiB (`200k tasks`) | 790.9 MiB (`200k tasks`) | 215.4 MiB (`5 goroutines`) |

---

## Runnable Examples (18 End-to-End Examples)

### Core Runtime & Messaging (`taozi`)

```sh
cargo run --example basic                     # Minimal manual Message<M>, call/send/send_wait, Reject vs ctx.fail
cargo run --example macro_messages            # #[derive(Actor)] + #[messages(closed)], third-party replies (no #[derive(Reply)]), #[message(async)]
cargo run --example pinned_non_send           # Tier B !Send (Rc<RefCell<_>>), spawn_sharded, spawn_child_local, #[message(local_async)]
cargo run --example dual_mode_orderbook       # Shared supervisor + Pinned !Send OrderBook + ActorRef across restart
cargo run --example forward                   # Zero-allocation ctx.try_forward proxy routing
cargo run --example forward_with_fallback     # Lossless try_forward ticket & payload recovery on MailboxFull fallback
cargo run --example defer_and_pipe            # Non-blocking ctx.defer() + ctx.request() + ctx.pipe()
cargo run --example timers_and_sender         # Sharded ctx.send_after (detach vs cancel) & zero-copy ctx.sender()
cargo run --example registry                  # Hierarchical named paths ("services/auth"), ActorRef vs ActorPid
cargo run --example supervision_and_observe   # OneForOne + PreserveRef + Monitor / Link / TrapExit / on_signal
cargo run --example supervision_strategies    # OneForAll + Temporary child cleanup + sliding-window restart budget
cargo run --example pool                      # Self-healing supervised round-robin WorkerPool (Dispatch & Broadcast)
cargo run --example pubsub                    # Heterogeneous PubSub fan-out across Shared + Pinned !Send Recipient<M>
cargo run --example broker                    # Topic wildcard Broker ("orders.*") using polymorphic Recipient<M>
cargo run --example stream_attach             # Concurrent async streams attached via ctx.pipe with send_wait backpressure
```

### Distributed Cluster, BEAM Interop & Observability

```sh
cargo run -p taozi-cluster --features test-pki --example quic_cluster  # Two-node mTLS 1.3 QUIC cluster RPC
cargo run -p taozi-erlang --example gen_server_bridge                  # Erlang/OTP Distribution v6 gen_server bridge on Pinned !Send actor
cargo run -p taozi-observer --example live_observer -- --demo          # Root-Span tracing + embedded Web Observer (--demo exits cleanly)
```

---

## Development & Verification Gates

Requires Rust **`1.88+`** (Edition 2024):

```sh
# Workspace tests (unit, integration, doc-tests, trybuild UI)
cargo test --workspace

# Strict pedantic Clippy across all targets & feature combinations
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p taozi-cluster --all-targets --features test-pki -- -D warnings
RUSTFLAGS="--cfg loom" cargo clippy -p taozi --all-targets -- -D warnings

# Exhaustive Loom concurrency proofs (RawCallSlot, SchedState, RunNextSlot, PinnedWakeState)
RUSTFLAGS="--cfg loom" cargo test -p taozi --test loom_call_slot --test loom_scheduler --release

# Miri UB & leak verification (Stacked Borrows & Tree Borrows)
cargo +nightly miri test -p taozi --lib -- envelope::sbo call::slot
MIRIFLAGS="-Zmiri-tree-borrows" cargo +nightly miri test -p taozi --lib -- envelope::sbo call::slot

# Rustdoc link & warning verification
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

## License

Licensed under the [MIT License](LICENSE).
