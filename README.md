# Taozi (`taozi`)

[![CI](https://github.com/sllt/taozi/actions/workflows/ci.yml/badge.svg)](https://github.com/sllt/taozi/actions/workflows/ci.yml)
[![Rust 1.88+](https://img.shields.io/badge/MSRV-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Taozi** is a pure-Rust, Tokio-native, fault-tolerant distributed Actor runtime.

It gives you the ergonomic typed-method developer experience of modern Rust actor libraries, while unifying **Tokio multi-thread work-stealing (`Shared`)** and **CPU-pinned `!Send` thread-per-core shards (`Pinned`)** behind one identical API — plus optional **mTLS 1.3 QUIC clustering**, **anti-split-brain `etcd` routing**, **native Erlang/OTP `gen_server` interop**, and **built-in Web / TUI observability**.

---

## Getting Started

Add `taozi` and `tokio` to your `Cargo.toml` (requires Rust `1.88+`, Edition 2024):

```toml
[dependencies]
taozi = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

---

## Basic Example

### 1. Define an Actor and its Messages

```rust
use taozi::prelude::*;

// Define the actor
#[derive(Actor, Default)]
struct Counter {
    count: i64,
}

// Define a message
struct Inc {
    amount: i64,
}

// Implement the message handler (synchronous by default — zero BoxFuture allocation!)
impl Message<Inc> for Counter {
    type Reply = i64;

    fn handle(&mut self, msg: Inc, _ctx: &mut Context<'_, Self, Self::Reply>) -> Self::Reply {
        self.count += msg.amount;
        self.count
    }
}
```

### 2. Spawn and Interact with the Actor

```rust
use std::time::Duration;
use taozi::prelude::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Explicit, isolated ActorSystem (zero hidden global singletons)
    let sys = ActorSystem::local();
    let counter = sys.spawn_default::<Counter>().await?;

    // Request/reply (`call`): zero heap allocations in steady state
    let count = counter.call(Inc { amount: 42 }).await?;
    assert_eq!(count, 42);

    // Fire-and-forget (`send`): synchronous & non-blocking (use `send_wait().await` for backpressure)
    counter.send(Inc { amount: 8 })?;

    let count = counter.call(Inc { amount: 0 }).await?;
    assert_eq!(count, 50);

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
```

---

## Going Further

### Method-Level `#[messages]` Macro (Optional Sugar & Zero-Vtable Closed Enums)

When an actor handles many messages, `#[messages]` generates the message structs and `Message` / `AsyncMessage` / `LocalAsyncMessage` impls from plain methods — **never requiring `#[derive(Reply)]` even for private or third-party return types**, and optionally generating a closed monomorphic `Envelope` enum (`#[messages(closed)]`, 0 vtables & 0 heap boxing):

```rust
use taozi::prelude::*;

#[derive(Actor, Default)]
#[actor(closed)]
struct Counter {
    count: i64,
}

#[messages(closed)]
impl Counter {
    /// Generates `struct Inc { pub amount: i64 }`
    pub fn inc(&mut self, amount: i64) -> i64 {
        self.count += amount;
        self.count
    }

    /// Opt-in async handler only when you actually `.await`
    #[message(async)]
    pub async fn delayed_inc(&mut self, amount: i64) -> i64 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        self.count += amount;
        self.count
    }
}
```

### Thread-per-Core `!Send` Actors (`Pinned` Mode)

Need maximum single-core throughput or `!Send` state like `Rc<RefCell<...>>` / embedded VMs? Spawn onto a CPU-pinned shard — **every caller still uses the exact same `Send + Sync` `ActorPid` / `.call(...)` API**, under `#![forbid(unsafe_code)]`:

```rust
use std::{cell::RefCell, rc::Rc};
use taozi::prelude::*;

#[derive(Actor)]
struct PinnedBook {
    bids: Rc<RefCell<Vec<u64>>>, // `!Send`, zero locks, zero atomics on core
}

#[messages]
impl PinnedBook {
    pub fn add_bid(&mut self, price: u64) -> usize {
        let mut bids = self.bids.borrow_mut();
        bids.push(price);
        bids.len()
    }
}

// Configure 2 CPU-pinned shards alongside the default Shared pool
let sys = ActorSystem::try_builder("exchange")?.pinned_shards(2).build();
let book = sys.spawn_pinned(
    ShardId(0),
    || PinnedBook { bids: Rc::new(RefCell::new(Vec::new())) },
    SpawnOptions::new().with_name("book_btc"),
).await?;

// Callable from ANY Tokio task or thread — identical API!
let depth = book.call(AddBid { price: 65_000 }).await?;
```

See [`examples/pinned_non_send.rs`](examples/pinned_non_send.rs) and [`examples/dual_mode_orderbook.rs`](examples/dual_mode_orderbook.rs).

### Distributed QUIC Clustering (`taozi-cluster`)

Add `#[messages(remote, derive(Serialize, Deserialize))]` to expose an actor over **mTLS 1.3 QUIC** (`quinn` + `rustls`, zero TCP head-of-line blocking), and call it across nodes via `RemoteRef`:

```rust
// On node_a, call the actor hosted on node_b ("book_btc"):
let remote_book = node_a.remote_ref::<PinnedBook>("node://node_b/book_btc")?;
let depth = remote_book.call(AddBid { price: 68_500 }, Duration::from_secs(3)).await?;
```

See [`crates/taozi-cluster/examples/quic_cluster.rs`](crates/taozi-cluster/examples/quic_cluster.rs).

### Native Erlang/OTP `gen_server` Interop (`taozi-erlang`)

Mark an actor with `#[messages(erlang(export), ...)]` and export it via `ErlangBridge` — Erlang, Elixir, Gleam, or Pi Lang BEAM nodes can call your Rust (`Shared` or `Pinned !Send`) actor natively as a `gen_server`:

```rust
bridge.export_ref("book_btc", &book_ref, ExportOptions::default())?;
```

```erlang
%% From any connected Erlang / Elixir BEAM node:
pong = net_adm:ping('rust@127.0.0.1'),
{ok, 1} = gen_server:call({book_btc, 'rust@127.0.0.1'}, {place_bid, 65000, 2}).
```

See [`crates/taozi-erlang/examples/gen_server_bridge.rs`](crates/taozi-erlang/examples/gen_server_bridge.rs).

### Live Observability: Web Dashboard, Ratatui TUI & Root-Span Tracing (`taozi-observer`)

Start the embedded Web Observer (or Ratatui terminal UI) directly against your `ActorSystem` to inspect live Tier A / Tier B core watermarks, supervision trees, deadlock wait-cycles, and `!Send` actor JSON state:

```rust
let web = WebObserverServer::start(
    sys.clone(),
    WebObserverConfig::new("127.0.0.1:8088".parse()?),
).await?;
println!("Observer dashboard: {}", web.url());
```

See [`crates/taozi-observer/examples/live_observer.rs`](crates/taozi-observer/examples/live_observer.rs).

---

## Key Features & Architecture Guarantees

- **Zero-Alloc Core & Ergonomic Macros**: `#[messages]` supports closed monomorphic enums (0 vtable, 0 boxing) and open 24B-SBO `DynEnvelope` + single-atomic 6-bit `RawCallSlot` pool (`0.0000 alloc/op` steady-state local calls).
- **Unified Dual-Mode Scheduler**: Seamlessly mix Tier A (`Shared` Tokio work-stealing) and Tier B (`Pinned` `!Send` `current_thread` Tokio + `LocalSet`) actors inside the same `ActorSystem` and supervision tree.
- **Tri-Channel Isolation & Drop-Outside-Lock**: Physically isolated `sys_queue`, bounded business mailbox, and bypass reply channels — full business mailboxes never block `Stop`, `Down`, `Exit`, `Inspect`, or `Call` replies; user `Drop` never runs under any runtime lock.
- **Orthogonal Error Model & Poisoned Isolation**: Business errors (`Result<Ok, Reject>`) never crash an actor; panics mark the instance `Poisoned`, skip `on_stop(&mut self)`, and hand recovery cleanly to the supervisor.
- **Strict `unsafe` Boundary**: Root `taozi` enforces `unsafe_code = "deny"` — `unsafe` is confined strictly to two Miri (Stacked & Tree Borrows) + Loom exhaustively verified primitive modules (`envelope::sbo` and `call::slot`). Every other module, test, example, and sub-crate enforces `#![forbid(unsafe_code)]`.

---

## Workspace Crates

| Crate | Description | `unsafe` Policy | Core Coupling |
| :--- | :--- | :---: | :--- |
| **`taozi`** | Dual-mode actor runtime (`Shared` + `Pinned`), 32B SBO, `RawCallSlot`, supervision, `Monitor`/`Link`, diagnostics & `Inspector` | `deny` (only `envelope::sbo` & `call::slot`) | Zero net / serde / Erlang / UI deps |
| [`taozi-macros`](crates/taozi-macros/README.md) | `#[derive(Actor)]`, `#[derive(Reply)]`, `#[derive(WireSchema)]`, `#[messages(closed, remote, erlang)]` | `forbid` | Proc-macro only |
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
