#![forbid(unsafe_code)]

//! Optional observability suite (`O1.1`) for [`taozi::ActorSystem`]:
//! - [`TracingObserver`]: Zero-nesting Root-Span + Link `tracing` integration
//!   (`1,000,000+` chained `send_after` loops maintain constant `O(1)` span depth).
//! - [`WebObserverServer`]: Embedded pure-Rust HTTP/1.1 + JSON + live HTML dashboard
//!   exposing Tier A (`Shared`) & Tier B (`Pinned`) core load/watermarks, supervision
//!   tree, deadlock cycles, and cross-mode serial-boundary JSON actor inspection.
//! - [`tui`]: Ratatui terminal TUI dashboard (`render_observer_frame` + live [`run_tui`]).
//!
//! # Example: Root-Span `TracingObserver` & Cross-Mode `!Send` Actor Inspection
//!
//! ```rust
//! use std::cell::RefCell;
//! use std::rc::Rc;
//! use std::sync::Arc;
//! use std::time::Duration;
//! use taozi::prelude::*;
//! use taozi_observer::TracingObserver;
//!
//! #[derive(Actor)]
//! #[actor(inspect = Self::inspect_json)]
//! struct LocalCounter {
//!     count: Rc<RefCell<u64>>,
//! }
//!
//! impl LocalCounter {
//!     fn inspect_json(&self) -> Option<String> {
//!         Some(format!(r#"{{"count":{}}}"#, self.count.borrow()))
//!     }
//! }
//!
//! #[messages]
//! impl LocalCounter {
//!     pub fn inc(&mut self) -> u64 {
//!         let mut c = self.count.borrow_mut();
//!         *c += 1;
//!         *c
//!     }
//! }
//!
//! # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
//! # async fn main() {
//! let observer = Arc::new(TracingObserver::new());
//! let sys = ActorSystem::try_builder("obs_doc")
//!     .unwrap()
//!     .pinned_shards(1)
//!     .observer_hook(Arc::clone(&observer) as Arc<dyn taozi::ObserverHook>)
//!     .build();
//!
//! let pid = sys.spawn_pinned(
//!     ShardId(0),
//!     || LocalCounter { count: Rc::new(RefCell::new(0)) },
//!     SpawnOptions::new().with_name("counter"),
//! ).await.unwrap();
//! assert_eq!(pid.call(Inc).await.unwrap(), 1);
//!
//! let report = sys.inspect_actor(pid.pid(), Duration::from_secs(2)).await.unwrap();
//! assert_eq!(report.state_json.as_deref(), Some(r#"{"count":1}"#));
//! assert!(observer.metrics().root_spans_created >= 1);
//!
//! sys.shutdown(Duration::from_secs(2)).await.unwrap();
//! # }
//! ```

pub mod model;
pub mod trace;
pub mod tui;
pub mod web;

pub use model::{
    ActorInspectDto, ActorStatsDto, DeadlockCycleDto, DeadlockHopDto, PinnedShardDto,
    SystemSnapshotDto, TreeRow, build_supervision_tree,
};
pub use trace::{TracingMetrics, TracingObserver};
pub use tui::{ObserverViewState, TuiError, render_observer_frame, run_tui};
pub use web::{WebObserverConfig, WebObserverError, WebObserverServer};
