# `taozi-macros`

Procedural macros for the [`taozi`](https://github.com/sllt/taozi) dual-mode actor runtime (`#![forbid(unsafe_code)]`).

## Provided Macros

- **`#[derive(Actor)]`**: Implements `taozi::Actor` with open 24B-SBO `DynEnvelope<Self>` (default) or closed monomorphic enums (`#[actor(closed)]` / `#[actor(envelope = MyEnum)]`), custom fault types (`#[actor(fault = MyFault)]`), lifecycle hooks (`on_start`, `on_signal`, `on_stop`), and serial-boundary state inspection (`inspect = Self::hook`).
- **`#[derive(Reply)]`**: Implements `taozi::Reply` as an infallible reply (`type Ok = Self; type Reject = Infallible;`) for custom structs/enums used in hand-written `Message` implementations (generic types supported; third-party types can also use `taozi::Val<T>` without `#[derive(Reply)]`).
- **`#[derive(WireSchema)]`**: Derives `FixedWidthWire` and `WireSchema`, statically rejecting platform-dependent `usize`/`isize` fields at compile time (including generic, const-generic, and recursive structs/enums).
- **`#[messages]`** / **`#[messages(closed, remote, erlang(export))]`**: Generates message structs, `Message`/`AsyncMessage`/`LocalAsyncMessage` implementations with automatic return-type deduction (no `#[derive(Reply)]` required), optional closed monomorphic enums, `WireMessage` cluster codecs, and `ErlangActor` / `ErlangSchema` `gen_server` dispatch.

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
