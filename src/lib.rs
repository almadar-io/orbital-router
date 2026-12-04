//! The host side of cross-instance delivery (`docs/Almadar_Sandbox.md` Contracts 1 and 4, EXEC-QUEUE-8/9).
//! The kernel decides what an emit is, judges inbound envelopes and owns their order: an envelope routed to a unit is a
//! message of that unit's program process. This crate keeps the registry, the down marks and the supervisor routes.
//! Transport stays behind [`Instance`].

mod instance;
mod router;

pub use instance::{Instance, KernelInstance, VerdictTo};
pub use router::{
    DownReason, DownRecord, Lost, Router, RouterError, INSTANCE_DOWN, ROUTER_INSTANCE,
};
