//! Zero-allocation request-response call slot primitives.

pub mod slot;

pub use slot::{CallFuture, CallSlotPool, RawReplyHandle, ReplyTicket, SlotOutcome};
