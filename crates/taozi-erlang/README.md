# `taozi-erlang`

Zero-boilerplate bidirectional Erlang/OTP `gen_server` bridge between [`taozi`](https://github.com/sllt/taozi) dual-mode actors (Tier A `Shared` and Tier B `Pinned` `!Send`) and BEAM nodes (`#![forbid(unsafe_code)]`).

## Highlights

- **Auto-Export via Macros or Custom Schema**: Mark an actor with `#[messages(..., erlang(export))]` to expose methods as Erlang `gen_server:call` / `gen_server:cast` handlers automatically, or implement `ErlangSchema` for legacy wire formats.
- **Dual Export Modes**: `ErlangBridge::export_pid` (single incarnation) and `ErlangBridge::export_ref` (stable logical path surviving supervision restarts while binding `MONITOR_P`/`LINK` to the exact live `Pid`).
- **Strict FIFO Admission & `Reply-before-DOWN`**: Uses `ActorSystem::begin_call` for synchronous wire-order admission without blocking network I/O, plus a 4-state atomic barrier ensuring replies always precede `MONITOR_P_EXIT`.
- **Reentrant Outbound Calls**: `ErlangCtxExt::request_erlang` (backed by `ActorCtx::pipe`) supports deadlock-free `Rust(Pinned) -> BEAM -> Rust(Pinned)` callbacks.

## Example

```sh
cargo run -p taozi-erlang --example gen_server_bridge
```

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
