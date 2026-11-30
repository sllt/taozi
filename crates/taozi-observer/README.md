# `taozi-observer`

Optional observability suite for [`taozi`](https://github.com/sllt/taozi) (`#![forbid(unsafe_code)]`):

- **`TracingObserver`**: Flat **Root-Span (`parent: None`) + `follows_from` Link** integration guaranteeing `O(1)` span depth and zero memory growth across 1,000,000+ chained `send_after` timer self-loops.
- **`WebObserverServer`**: Zero-external-web-framework embedded HTTP/1.1 + JSON + live HTML dashboard exposing Tier A (`Shared`) & Tier B (`Pinned`) core watermarks, supervision tree, live deadlock wait cycles, timing toggle, and cross-mode serial-boundary JSON actor inspection (with loopback DNS-rebinding & CSRF header guards).
- **Ratatui Terminal TUI (`run_tui` / `render_observer_frame`)**: Interactive keyboard-navigable terminal console with live deadlock alerts and non-blocking `!Send` actor inspection.

## Example

```sh
# Self-checking demo mode (exits cleanly after probing HTTP endpoints)
cargo run -p taozi-observer --example live_observer -- --demo

# Interactive Web dashboard mode (binds 127.0.0.1:8088 until Ctrl+C)
cargo run -p taozi-observer --example live_observer
```

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
