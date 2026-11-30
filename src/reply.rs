#![forbid(unsafe_code)]

//! Ergonomic handler return-type conversion via the [`Reply`] trait and [`Val`] wrapper.
//!
//! [`Message::handle`](crate::traits::Message::handle),
//! [`AsyncMessage::handle_async`](crate::traits::AsyncMessage::handle_async), and
//! [`LocalAsyncMessage::handle_local_async`](crate::traits::LocalAsyncMessage::handle_local_async)
//! declare a single associated `type Reply: Reply`:
//!
//! - Standard Rust types (`()`, primitives, `String`, `Duration`, `Option<T>`, `Vec<T>`,
//!   `Box<T>`, `Arc<T>`, `HashMap<K, V>`, arrays, tuples, etc.) implement [`Reply`]
//!   out of the box as infallible replies (`Reject = Infallible`), **without** requiring
//!   inner container elements `T` to implement [`Reply`].
//! - `Result<Ok, Reject>` implements [`Reply`] for **any** `Ok: Send + 'static` and
//!   `Reject: Debug + Send + 'static`, enabling native `?` inside handlers while keeping
//!   business rejections orthogonal to actor crashes.
//! - [`ReplyOutcome<Ok, Reject>`] implements [`Reply`] when a handler needs
//!   [`Context::defer`](crate::traits::Context::defer),
//!   [`Context::try_forward`](crate::traits::Context::try_forward), or
//!   [`Context::fail`](crate::traits::Context::fail).
//! - Custom domain structs can either `#[derive(Reply)]` or wrap values in [`Val<T>`]
//!   (which also handles orphan-rule third-party types like `uuid::Uuid` or returning a
//!   literal `Result<T, E>` as an infallible `Ok` payload).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, LinkedList, VecDeque};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{
    NonZeroI8, NonZeroI16, NonZeroI32, NonZeroI64, NonZeroI128, NonZeroIsize, NonZeroU8,
    NonZeroU16, NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize,
};
use std::ops::{Deref, DerefMut, Range, RangeInclusive};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::ThreadId;
use std::time::{Duration, Instant, SystemTime};

use crate::addr::{Addr, NodeName, Pid, Ref, ShardId};
use crate::error::{CapacityError, Infallible, SpawnError, StopReason};
use crate::handle::{ActorPid, ActorRef, Recipient, ReplyRecipient};
use crate::timer::TimerRef;
use crate::traits::{Actor, MonitorRef, ReplyOutcome, RequestId};

/// Trait implemented by return types of [`Message::handle`](crate::traits::Message::handle),
/// [`AsyncMessage::handle_async`](crate::traits::AsyncMessage::handle_async), and
/// [`LocalAsyncMessage::handle_local_async`](crate::traits::LocalAsyncMessage::handle_local_async).
///
/// # Example
///
/// ```rust
/// use std::time::Duration;
/// use taozi::prelude::*;
///
/// #[derive(Actor, Default)]
/// struct Counter {
///     count: i64,
/// }
///
/// // Notice: no `#[derive(Debug)]` or `#[derive(Reply)]` needed!
/// struct Inc {
///     amount: i64,
/// }
///
/// impl Message<Inc> for Counter {
///     type Reply = i64;
///
///     fn handle(&mut self, msg: Inc, _ctx: &mut Context<'_, Self, Self::Reply>) -> Self::Reply {
///         self.count += msg.amount;
///         self.count
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let sys = ActorSystem::local();
/// let counter = sys.spawn_default::<Counter>().await?;
/// assert_eq!(counter.call(Inc { amount: 42 }).await?, 42);
/// counter.send(Inc { amount: 8 })?;
/// assert_eq!(counter.call(Inc { amount: 0 }).await?, 50);
/// sys.shutdown(Duration::from_secs(2)).await?;
/// # Ok(())
/// # }
/// ```
pub trait Reply: Send + 'static {
    /// Business success payload delivered as `Ok(val)` from `actor.call(msg).await`.
    type Ok: Send + 'static;

    /// Expected business rejection delivered as `Err(CallError::Rejected(err))`
    /// (never crashes or restarts the actor).
    type Reject: fmt::Debug + Send + 'static;

    /// Converts this return value into a runtime [`ReplyOutcome`].
    fn into_outcome(self) -> ReplyOutcome<Self::Ok, Self::Reject>;
}

/// Zero-cost transparent wrapper implementing [`Reply`] for **any** `T: Send + 'static`.
///
/// Useful in hand-written `Message` implementations when:
/// 1. Returning a bare type from an external crate (bypassing Rust's orphan rule without
///    defining a custom newtype), while callers of `actor.call(msg).await?` still receive
///    the unwrapped `T` directly.
/// 2. Returning a `Result<T, E>` as an **infallible** `Ok` payload rather than splitting
///    `Err(E)` into `CallError::Rejected(E)`.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Val<T>(pub T);

impl<T> Val<T> {
    /// Wraps `val` in [`Val`].
    #[inline]
    pub const fn new(val: T) -> Self {
        Self(val)
    }

    /// Unwraps the inner `T`.
    #[inline]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> From<T> for Val<T> {
    #[inline]
    fn from(val: T) -> Self {
        Self(val)
    }
}

impl<T> Deref for Val<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for Val<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T: Send + 'static> Reply for Val<T> {
    type Ok = T;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<T, Infallible> {
        ReplyOutcome::Ready(Ok(self.0))
    }
}

impl<Ok: Send + 'static, Reject: fmt::Debug + Send + 'static> Reply for Result<Ok, Reject> {
    type Ok = Ok;
    type Reject = Reject;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Ok, Reject> {
        ReplyOutcome::Ready(self)
    }
}

impl<Ok: Send + 'static, Reject: fmt::Debug + Send + 'static> Reply for ReplyOutcome<Ok, Reject> {
    type Ok = Ok;
    type Reject = Reject;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Ok, Reject> {
        self
    }
}

macro_rules! impl_infallible_reply {
    ($($ty:ty),* $(,)?) => {
        $(
            impl Reply for $ty {
                type Ok = $ty;
                type Reject = Infallible;

                #[inline]
                fn into_outcome(self) -> ReplyOutcome<$ty, Infallible> {
                    ReplyOutcome::Ready(Ok(self))
                }
            }
        )*
    };
}

impl Reply for Infallible {
    type Ok = Self;
    type Reject = Self;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Self> {
        match self {}
    }
}

impl Reply for std::convert::Infallible {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        match self {}
    }
}

impl_infallible_reply!(
    (),
    bool,
    char,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    f32,
    f64,
    NonZeroI8,
    NonZeroI16,
    NonZeroI32,
    NonZeroI64,
    NonZeroI128,
    NonZeroIsize,
    NonZeroU8,
    NonZeroU16,
    NonZeroU32,
    NonZeroU64,
    NonZeroU128,
    NonZeroUsize,
    String,
    &'static str,
    &'static [u8],
    Cow<'static, str>,
    Cow<'static, [u8]>,
    Cow<'static, Path>,
    Cow<'static, OsStr>,
    Cow<'static, CStr>,
    PathBuf,
    &'static Path,
    OsString,
    &'static OsStr,
    CString,
    &'static CStr,
    Duration,
    Instant,
    SystemTime,
    IpAddr,
    Ipv4Addr,
    Ipv6Addr,
    SocketAddr,
    SocketAddrV4,
    SocketAddrV6,
    ThreadId,
    Pid,
    Ref,
    Addr,
    NodeName,
    ShardId,
    MonitorRef,
    RequestId,
    TimerRef,
    CapacityError,
    SpawnError,
    StopReason,
);

impl<T: Send + 'static> Reply for Option<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for Vec<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for VecDeque<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for LinkedList<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for BinaryHeap<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: ?Sized + Send + 'static> Reply for Box<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: ?Sized + Send + Sync + 'static> Reply for Arc<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<K: Send + 'static, V: Send + 'static> Reply for BTreeMap<K, V> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for BTreeSet<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<K: Send + 'static, V: Send + 'static, S: Send + 'static> Reply for HashMap<K, V, S> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static, S: Send + 'static> Reply for HashSet<T, S> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static, const N: usize> Reply for [T; N] {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for Range<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<T: Send + 'static> Reply for RangeInclusive<T> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<A: Actor> Reply for ActorPid<A> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<A: Actor> Reply for ActorRef<A> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<M: Send + 'static> Reply for Recipient<M> {
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

impl<M: Send + 'static, Ok: Send + 'static, Reject: Send + 'static> Reply
    for ReplyRecipient<M, Ok, Reject>
{
    type Ok = Self;
    type Reject = Infallible;

    #[inline]
    fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
        ReplyOutcome::Ready(Ok(self))
    }
}

macro_rules! impl_tuple_reply {
    ($($T:ident),+) => {
        impl<$($T: Send + 'static),+> Reply for ($($T,)+) {
            type Ok = Self;
            type Reject = Infallible;

            #[inline]
            fn into_outcome(self) -> ReplyOutcome<Self, Infallible> {
                ReplyOutcome::Ready(Ok(self))
            }
        }
    };
}

impl_tuple_reply!(T0);
impl_tuple_reply!(T0, T1);
impl_tuple_reply!(T0, T1, T2);
impl_tuple_reply!(T0, T1, T2, T3);
impl_tuple_reply!(T0, T1, T2, T3, T4);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6, T7);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6, T7, T8);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6, T7, T8, T9);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6, T7, T8, T9, T10);
impl_tuple_reply!(T0, T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11);
