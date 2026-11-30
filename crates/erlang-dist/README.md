# `erlang-dist`

Standalone, pure-Rust Erlang/OTP Distribution v6, bounded safe ETF, and `serde_etf` protocol stack (`#![forbid(unsafe_code)]`, **zero coupling to `taozi`**).

## Highlights

- **Bounded Safe ETF (`131`) & `serde_etf`**: Zlib (`80`) decompression-bomb caps, UTF-8 atom 255-char enforcement, `O(N)` exact map duplicate detection, 5-word `Ref`, V4 `Port`, cross-connection `Fun` re-encoding, and idiomatic `serde` serialization (`{ok, V}` / `{error, E}`, tagged tuples, snake\_case atoms, `i128`/`u128`).
- **EPMD v4 & Static Discovery**: `ALIVE2_X_RESP` 32-bit `Creation` with automatic offline cleanup on EPMD disconnect, plus EPMD-less static node maps.
- **Distribution v6 (`'N'`)**: Plain TCP (`packet-2 -> packet-4`) and `inet_tls` (`packet-4` throughout), MD5 cookie challenge, lexicographic simultaneous-dial tie-breaker, built-in `net_kernel` (`net_adm:ping` -> `pong`), bidirectional 2048-slot Atom Cache (`131, 68`), aggregate-bounded fragmentation/reassembly (`131, 69/70`), `SEND_SENDER`, `ALIAS_SEND`, `MONITOR_P`/`DEMONITOR_P`/`MONITOR_P_EXIT`, and `LINK`/`UNLINK_ID`/`UNLINK_ID_ACK`.
- **Zero Global Singletons**: Multiple isolated `ErlangNode` instances can run in one process.

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
