//! Taozi (`taozi`) — Dual-mode fault-tolerant actor runtime for Rust.
//!
//! Unifies **Tier A (`Shared`)** Tokio work-stealing actors and **Tier B (`Pinned`)**
//! thread-per-core `!Send` actors behind one strongly-typed API with zero-allocation
//! local calls, tri-channel isolation, cross-mode supervision, and lock-outside-drop
//! safety guarantees.
//!
//! # Quick Example (Tier A `Shared` + Tier B `Pinned` `!Send`)
//!
//! ```rust
//! use std::cell::RefCell;
//! use std::rc::Rc;
//! use std::time::Duration;
//! use taozi::prelude::*;
//!
//! #[derive(Debug, PartialEq, Eq)]
//! struct EmptyQty;
//!
//! #[derive(Actor)]
//! struct PinnedBook {
//!     bids: Rc<RefCell<Vec<(u64, u64)>>>,
//! }
//!
//! #[messages]
//! impl PinnedBook {
//!     pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<usize, EmptyQty> {
//!         if qty == 0 {
//!             return Err(EmptyQty);
//!         }
//!         let mut bids = self.bids.borrow_mut();
//!         bids.push((price, qty));
//!         Ok(bids.len())
//!     }
//!
//!     pub fn best_bid(&self) -> Option<u64> {
//!         self.bids.borrow().iter().map(|(p, _)| *p).max()
//!     }
//! }
//!
//! # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
//! # async fn main() {
//! let sys = ActorSystem::try_builder("doc_node")
//!     .unwrap()
//!     .worker_count(2)
//!     .pinned_shards(1)
//!     .build();
//!
//! let book = sys
//!     .spawn_pinned(
//!         ShardId(0),
//!         || PinnedBook {
//!             bids: Rc::new(RefCell::new(Vec::new())),
//!         },
//!         SpawnOptions::new().with_name("book_btc"),
//!     )
//!     .await
//!     .unwrap();
//!
//! assert_eq!(book.call(PlaceBid { price: 65_000, qty: 2 }).await.unwrap(), 1);
//! assert!(matches!(
//!     book.call(PlaceBid { price: 65_000, qty: 0 }).await,
//!     Err(CallError::Rejected(EmptyQty))
//! ));
//! assert_eq!(book.call(BestBid).await.unwrap(), Some(65_000));
//!
//! sys.shutdown(Duration::from_secs(2)).await.unwrap();
//! # }
//! ```

pub mod addr;
pub mod call;
pub mod diagnostics;
pub mod envelope;
pub mod error;
pub mod handle;
pub mod mailbox;
pub mod pinned;
pub mod process;
pub mod registry;
pub mod remote;
pub mod reply;
pub mod scheduler;
pub mod supervision;
pub mod system;
pub mod timer;
pub mod traits;
pub mod wire;

pub use addr::{Addr, NodeName, Pid, Ref, ShardId, parse_ref};
pub use call::{CallFuture, CallSlotPool, RawReplyHandle, ReplyTicket, SlotOutcome};
pub use diagnostics::{
    ActorInspectReport, ActorMode, ActorStatsSnapshot, DeadlockCycle, DeadlockHop, InspectError,
    ObserverHook, PinnedShardSnapshot, SystemStatsSnapshot, TraceLinkId, TurnSpanContext,
};
pub use envelope::{DynEnvelope, SBO_ALIGN, SBO_SIZE, fits_inline};
pub use error::{
    CallError, CallFailure, CapacityError, Infallible, ParseNodeNameError, ParseRefError,
    SendError, ShutdownError, SpawnError, StopReason,
};
pub use handle::{
    ActorPid, ActorRef, CallCompletion, CallHandle, IntoTarget, Recipient, ReplyRecipient,
};
pub use pinned::PinnedShardMetrics;
pub use remote::{RemoteLinkError, RemoteLinkHandle, RemoteMonitorHandle, RemoteObserver};
pub use reply::{Reply, Val};
pub use supervision::{MailboxRestartPolicy, RestartPolicy, Strategy};
pub use system::{ActorSystem, SpawnOptions, SystemBuilder};
pub use taozi_macros::{Actor, Reply, WireSchema, messages};
pub use timer::TimerRef;
pub use traits::{
    Actor, ActorCtx, AsyncContext, AsyncMessage, AsyncReplyOk, AsyncReplyReject, AsyncStepFuture,
    Context, DeferredReply, Down, Envelope, Exit, Factory, LocalAsyncMessage, LocalAsyncReplyOk,
    LocalAsyncReplyReject, LocalAsyncStepFuture, Message, MonitorRef, PackAsyncEnvelope,
    PackEnvelope, PackLocalAsyncEnvelope, ReplyOk, ReplyOutcome, ReplyReject, RequestId, Signal,
};
pub use wire::{FixedWidthWire, WireMessage, WireSchema};

/// Common traits and types re-exported for ergonomic actor definitions.
pub mod prelude {
    pub use crate::addr::{Addr, NodeName, Pid, Ref, ShardId, parse_ref};
    pub use crate::call::ReplyTicket;
    pub use crate::envelope::DynEnvelope;
    pub use crate::error::{
        CallError, CallFailure, CapacityError, Infallible, SendError, ShutdownError, SpawnError,
        StopReason,
    };
    pub use crate::handle::{
        ActorPid, ActorRef, CallCompletion, CallHandle, IntoTarget, Recipient, ReplyRecipient,
    };
    pub use crate::pinned::PinnedShardMetrics;
    pub use crate::reply::{Reply, Val};
    pub use crate::supervision::{MailboxRestartPolicy, RestartPolicy, Strategy};
    pub use crate::system::{ActorSystem, SpawnOptions, SystemBuilder};
    pub use crate::timer::TimerRef;
    pub use crate::traits::{
        Actor, ActorCtx, AsyncContext, AsyncMessage, AsyncReplyOk, AsyncReplyReject, Context,
        DeferredReply, Down, Envelope, Exit, Factory, LocalAsyncMessage, LocalAsyncReplyOk,
        LocalAsyncReplyReject, Message, MonitorRef, PackAsyncEnvelope, PackEnvelope,
        PackLocalAsyncEnvelope, ReplyOk, ReplyOutcome, ReplyReject, RequestId, Signal,
    };
    pub use crate::wire::{FixedWidthWire, WireMessage, WireSchema};
    pub use taozi_macros::{Actor, Reply, WireSchema, messages};
}
