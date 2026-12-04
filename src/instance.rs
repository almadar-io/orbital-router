use orbital_core_base::envelope::{Envelope, EnvelopeVerdict};
use orbital_core_runtime::kernel::RuntimeKernel;
use std::sync::Arc;

/// Where a posted envelope's verdict goes, once the receiver has run or refused it.
pub type VerdictTo = Box<dyn FnOnce(EnvelopeVerdict) + Send>;

/// One deployment unit as the router reaches it. A socket or vsock transport implements the same trait.
pub trait Instance: Send + Sync {
    fn name(&self) -> &str;
    /// Post `envelope` to the unit's kernel as a message of its program process; `verdict` hears the receiver's verdict.
    fn post_envelope(&self, envelope: Envelope, verdict: VerdictTo);
}

/// An in-process [`Instance`] over a kernel. A kernel no host serves is served on the calling thread, so a posted
/// envelope runs as its program process's message before the post returns.
pub struct KernelInstance {
    name: String,
    kernel: Arc<RuntimeKernel>,
}

impl KernelInstance {
    pub fn new(name: impl Into<String>, kernel: Arc<RuntimeKernel>) -> Self {
        kernel.serve_here();
        Self {
            name: name.into(),
            kernel,
        }
    }
}

impl Instance for KernelInstance {
    fn name(&self) -> &str {
        &self.name
    }

    fn post_envelope(&self, envelope: Envelope, verdict: VerdictTo) {
        self.kernel.post_envelope(envelope).when_ready(verdict);
    }
}
