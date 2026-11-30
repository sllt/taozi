#![forbid(unsafe_code)]

//! Core error, stop-reason, and infallible types for `taozi`.

use std::fmt;

use crate::addr::ShardId;

/// Uninhabited type representing an operation that cannot fail with a business
/// rejection or actor fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Infallible {}

impl fmt::Display for Infallible {
    fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {}
    }
}

impl std::error::Error for Infallible {}

impl From<std::convert::Infallible> for Infallible {
    fn from(value: std::convert::Infallible) -> Self {
        match value {}
    }
}

impl From<Infallible> for std::convert::Infallible {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

/// Error returned when validating a [`NodeName`](crate::addr::NodeName).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseNodeNameError {
    /// Node name was empty.
    #[error("node name must not be empty")]
    Empty,
    /// Node name was a reserved dot segment (`.` or `..`).
    #[error("node name must not be `.` or `..`")]
    DotSegment,
    /// Node name contained a forbidden character (whitespace, control, `/`, `\`, `?`, `#`, `%`).
    #[error("node name contains invalid character {0:?}")]
    InvalidChar(char),
}

/// Error returned when parsing a [`Ref`](crate::addr::Ref) via [`parse_ref`](crate::addr::parse_ref).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseRefError {
    /// Input string or path portion was empty.
    #[error("ref path must not be empty")]
    Empty,
    /// Unsupported URI scheme (only `node://` is permitted).
    #[error("unsupported ref URI scheme; only `node://` is allowed")]
    InvalidScheme,
    /// `node://` prefix was missing the `/` separator between node name and path.
    #[error("node-qualified ref must have the form `node://<node>/<path>`")]
    MissingPath,
    /// Node name portion failed validation.
    #[error("invalid node name in ref: {0}")]
    InvalidNode(#[from] ParseNodeNameError),
    /// Path contained whitespace or control characters.
    #[error("ref path contains whitespace or control character {0:?}")]
    WhitespaceOrControl(char),
    /// Path contained URL query (`?`) or fragment (`#`) delimiters.
    #[error("ref path must not contain query or fragment delimiter {0:?}")]
    QueryOrFragment(char),
    /// Path contained percent-encoding (`%`) or backslash (`\`).
    #[error("ref path must not contain escape or separator character {0:?}")]
    ForbiddenEscape(char),
    /// Path contained an empty segment (leading `/`, trailing `/`, or `//`).
    #[error("ref path contains an empty segment")]
    EmptySegment,
    /// Path contained a dot segment (`.` or `..`).
    #[error("ref path must not contain `.` or `..` segments")]
    DotSegment,
    /// Single child segment contained `/`.
    #[error("child path segment must not contain `/`")]
    NestedSegment,
}

/// Reason why an actor incarnation terminated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// Actor stopped cleanly by its own request.
    Normal,
    /// Actor stopped due to supervisor or system shutdown.
    Shutdown,
    /// Actor panicked; its state was marked `Poisoned` and dropped without `on_stop`.
    Panicked(String),
    /// Actor returned an unrecoverable `Actor::Fault`.
    Fault(String),
    /// Supervisor exceeded its sliding-window restart budget.
    MaxRestartsExceeded,
    /// Remote node hosting the monitored/linked actor became unreachable.
    NodeUnreachable,
    /// Actor failed to stop within its configured shutdown timeout.
    Unresponsive,
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => f.write_str("normal"),
            Self::Shutdown => f.write_str("shutdown"),
            Self::Panicked(msg) => write!(f, "panicked: {msg}"),
            Self::Fault(msg) => write!(f, "fault: {msg}"),
            Self::MaxRestartsExceeded => f.write_str("max restarts exceeded"),
            Self::NodeUnreachable => f.write_str("node unreachable"),
            Self::Unresponsive => f.write_str("unresponsive"),
        }
    }
}

/// Infrastructure-level failure completing a `call` reply slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum CallFailure {
    /// Handler returned or dropped its reply ticket without sending a reply.
    #[error("handler completed without sending a reply")]
    NoReply,
    /// Target actor stopped before processing or replying to the request.
    #[error("target actor stopped before replying")]
    TargetStopped,
    /// Target actor panicked or faulted before sending a reply.
    #[error("target actor crashed before replying")]
    ProcessCrashed,
    /// Target actor timed out during shutdown and was marked unresponsive.
    #[error("target actor became unresponsive")]
    Unresponsive,
}

/// Error returned when enqueuing a message fails; returns ownership of `M`.
#[derive(Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SendError<M> {
    /// Target mailbox is at capacity.
    #[error("target actor mailbox is full")]
    MailboxFull(M),
    /// Target actor incarnation has stopped or no longer exists.
    #[error("target actor is closed")]
    Closed(M),
    /// Logical `Ref` path is not currently registered.
    #[error("target ref path not found")]
    NotFound(M),
    /// The `ActorSystem` is shutting down or already dropped.
    #[error("actor system is shutting down")]
    SystemShutdown(M),
}

impl<M> fmt::Debug for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MailboxFull(_) => f.debug_tuple("MailboxFull").finish_non_exhaustive(),
            Self::Closed(_) => f.debug_tuple("Closed").finish_non_exhaustive(),
            Self::NotFound(_) => f.debug_tuple("NotFound").finish_non_exhaustive(),
            Self::SystemShutdown(_) => f.debug_tuple("SystemShutdown").finish_non_exhaustive(),
        }
    }
}

impl<M> SendError<M> {
    /// Extracts the undelivered message `M`.
    #[inline]
    pub fn into_inner(self) -> M {
        match self {
            Self::MailboxFull(m)
            | Self::Closed(m)
            | Self::NotFound(m)
            | Self::SystemShutdown(m) => m,
        }
    }

    /// Maps the carried message `M` to another type `N`.
    #[inline]
    pub fn map<N>(self, f: impl FnOnce(M) -> N) -> SendError<N> {
        match self {
            Self::MailboxFull(m) => SendError::MailboxFull(f(m)),
            Self::Closed(m) => SendError::Closed(f(m)),
            Self::NotFound(m) => SendError::NotFound(f(m)),
            Self::SystemShutdown(m) => SendError::SystemShutdown(f(m)),
        }
    }
}

/// Error returned by a request-response `call`.
#[derive(Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CallError<M, Reject = Infallible> {
    /// Sending the request message failed prior to queueing; returns `M`.
    #[error(transparent)]
    Send(#[from] SendError<M>),
    /// Target handler returned an expected business rejection.
    #[error("call rejected: {0:?}")]
    Rejected(Reject),
    /// Infrastructure failure occurred after the request was accepted.
    #[error(transparent)]
    Failed(#[from] CallFailure),
    /// Call exceeded its configured timeout.
    #[error("call timed out")]
    Timeout,
    /// Actor attempted to synchronously call itself within its own execution turn.
    #[error("actor attempted to call itself")]
    SelfCall,
    /// Call was explicitly canceled.
    #[error("call was canceled")]
    Canceled,
}

impl<M, Reject: fmt::Debug> fmt::Debug for CallError<M, Reject> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Send(err) => f.debug_tuple("Send").field(err).finish(),
            Self::Rejected(rej) => f.debug_tuple("Rejected").field(rej).finish(),
            Self::Failed(fail) => f.debug_tuple("Failed").field(fail).finish(),
            Self::Timeout => f.write_str("Timeout"),
            Self::SelfCall => f.write_str("SelfCall"),
            Self::Canceled => f.write_str("Canceled"),
        }
    }
}

/// Error returned when a bounded runtime resource quota is exhausted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind} capacity limit ({limit}) reached")]
pub struct CapacityError {
    /// Human-readable resource category (e.g. `"requests"`, `"monitors"`, `"timers"`).
    pub kind: &'static str,
    /// Configured upper bound.
    pub limit: usize,
}

/// Error returned when spawning an actor fails.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SpawnError {
    /// The `ActorSystem` is shutting down or already dropped.
    #[error("actor system is shutting down")]
    SystemShutdown,
    /// Provided actor path failed validation.
    #[error("invalid actor path: {0}")]
    InvalidPath(#[from] ParseRefError),
    /// Another live actor already owns the requested logical path.
    #[error("actor path `{0}` is already registered")]
    DuplicatePath(String),
    /// Path is frozen because a previous incarnation became unresponsive on shutdown.
    #[error("actor path `{0}` is frozen as unresponsive")]
    PathUnresponsive(String),
    /// Target pinned shard ID does not exist in this `ActorSystem`.
    #[error("pinned shard `{0}` does not exist")]
    InvalidShard(ShardId),
    /// `spawn_child_local` was invoked outside a pinned shard thread.
    #[error("local spawn requires execution on a pinned shard thread")]
    NotPinnedThread,
    /// `Actor::on_start` returned an error.
    #[error("actor initialization failed: {0}")]
    InitFailed(String),
    /// `Actor::on_start` panicked.
    #[error("actor initialization panicked: {0}")]
    InitPanicked(String),
}

/// Error returned when `ActorSystem::shutdown` does not complete within its timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ShutdownError {
    /// Some actors failed to stop before the shutdown deadline elapsed.
    #[error("system shutdown timed out with {remaining} actor(s) still active")]
    Timeout {
        /// Number of actors still active when the timeout expired.
        remaining: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_error_preserves_ownership_and_maps() {
        let err = SendError::MailboxFull(String::from("payload"));
        let mapped = err.map(|s| s.len());
        assert_eq!(mapped, SendError::MailboxFull(7));
        assert_eq!(mapped.into_inner(), 7);

        assert_eq!(SendError::Closed(1u8).into_inner(), 1);
        assert_eq!(SendError::NotFound(2u8).into_inner(), 2);
        assert_eq!(SendError::SystemShutdown(3u8).into_inner(), 3);
    }

    #[test]
    fn call_error_conversions_and_display() {
        let send_err: CallError<u32> = SendError::MailboxFull(42).into();
        assert_eq!(send_err, CallError::Send(SendError::MailboxFull(42)));

        let fail_err: CallError<u32> = CallFailure::NoReply.into();
        assert_eq!(fail_err, CallError::Failed(CallFailure::NoReply));
        assert!(fail_err.to_string().contains("without sending a reply"));

        let rej: CallError<u32, &'static str> = CallError::Rejected("no_liquidity");
        assert!(rej.to_string().contains("no_liquidity"));
    }

    #[test]
    fn stop_reason_display() {
        assert_eq!(StopReason::Normal.to_string(), "normal");
        assert_eq!(StopReason::Shutdown.to_string(), "shutdown");
        assert_eq!(StopReason::Panicked("boom".into()).to_string(), "panicked: boom");
        assert_eq!(StopReason::Fault("io".into()).to_string(), "fault: io");
        assert_eq!(StopReason::MaxRestartsExceeded.to_string(), "max restarts exceeded");
        assert_eq!(StopReason::NodeUnreachable.to_string(), "node unreachable");
        assert_eq!(StopReason::Unresponsive.to_string(), "unresponsive");
    }

    #[test]
    fn capacity_and_shutdown_error_display() {
        let cap = CapacityError {
            kind: "monitors",
            limit: 1024,
        };
        assert_eq!(cap.to_string(), "monitors capacity limit (1024) reached");

        let sd = ShutdownError::Timeout { remaining: 3 };
        assert_eq!(
            sd.to_string(),
            "system shutdown timed out with 3 actor(s) still active"
        );
    }
}
