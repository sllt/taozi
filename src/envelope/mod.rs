//! Mailbox envelope primitives, including the 32-byte SBO [`DynEnvelope`].

pub mod sbo;

pub(crate) use sbo::SboStorage;
pub use sbo::{DynEnvelope, SBO_ALIGN, SBO_SIZE, fits_inline};
