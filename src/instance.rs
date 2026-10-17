use orbital_core_base::envelope::{Envelope, EnvelopeVerdict};
use orbital_core_runtime::kernel::RuntimeKernel;
use std::sync::Arc;

/// One deployment unit as the router reaches it. A socket or vsock transport implements the same trait.
pub trait Instance: Send + Sync {
    fn name(&self) -> &str;
    fn dispatch_envelope(&self, envelope: Envelope) -> EnvelopeVerdict;
}

/// An in-process [`Instance`] over a kernel.
pub struct KernelInstance {
    name: String,
    kernel: Arc<RuntimeKernel>,
}

impl KernelInstance {
    pub fn new(name: impl Into<String>, kernel: Arc<RuntimeKernel>) -> Self {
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

    fn dispatch_envelope(&self, envelope: Envelope) -> EnvelopeVerdict {
        self.kernel.dispatch_envelope(envelope)
    }
}
