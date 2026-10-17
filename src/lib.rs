//! The host side of cross-instance delivery (`docs/Almadar_Sandbox.md` Contracts 1 and 4, EXEC-QUEUE-8/9).
//! The kernel decides what an emit is and judges inbound envelopes; this crate does the registry, routing,
//! mailboxes and down detection. Transport stays behind [`Instance`].

mod instance;
mod router;

pub use instance::{Instance, KernelInstance};
pub use router::{
    DownReason, DownRecord, Lost, Router, RouterConfig, RouterError, DEFAULT_MAILBOX_CAPACITY,
    INSTANCE_DOWN, ROUTER_INSTANCE,
};
