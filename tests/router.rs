// Two real kernels (`api`, `web`) placed by `deployment`; the router answers `api`'s Deliver asks by posting each
// envelope to `web`'s program process (P-058 step 11 W13: a routed unit is a kernel process).

use orbital_core_base::effect_types::RuntimeEnvironment;
use orbital_core_base::envelope::{Envelope, EnvelopeVerdict};
use orbital_core_base::schema::types::OrbitalSchema;
use orbital_core_base::value::Value;
use orbital_core_runtime::config::KernelConfig;
use orbital_core_runtime::entity_source::{EntitySource, InMemoryEntityCache};
use orbital_core_runtime::kernel::viewer_dispatch::{event_start, PostTo, ViewerDispatch};
use orbital_core_runtime::kernel::{Answering, RuntimeKernel};
use orbital_core_runtime::os_host::completion::{CompletionAnswerer, KernelCompletionSink, OsCompletionSink as _};
use orbital_core_runtime::resumable::{BlockingHost, DispatchError, DispatchOutcomes, IoAnswer, IoRequest, LaterDone};
use orbital_router::{Instance, KernelInstance, Router};
use std::sync::Mutex;
use serde_json::{json, Value as Json};
use std::sync::Arc;

fn program(deployment: Json) -> Json {
    json!({
        "name": "placed",
        "typeContractVersion": 1,
        "deployment": deployment,
        "orbitals": [
            { "name": "Src", "entity": { "name": "Item", "fields": [{ "name": "id", "type": "string" }] }, "traits": [{
                "name": "Sender",
                "stateMachine": {
                    "states": [{ "name": "idle", "isInitial": true }],
                    "transitions": [{ "from": "idle", "to": "idle", "event": "GO", "effects": [["emit", "PING", { "n": 1 }]] }]
                }
            }] },
            { "name": "Dst", "entity": { "name": "Thing", "fields": [{ "name": "id", "type": "string" }] }, "traits": [{
                "name": "Receiver",
                "listens": [{ "event": "PING", "triggers": "GOT", "source": { "kind": "orbital", "orbital": "Src", "trait": "Sender" } }],
                "stateMachine": {
                    "states": [{ "name": "idle", "isInitial": true }, { "name": "got" }, { "name": "twice" }],
                    "transitions": [
                        { "from": "idle", "to": "got", "event": "GOT" },
                        { "from": "got", "to": "twice", "event": "GOT" }
                    ]
                }
            }] }
        ]
    })
}

fn kernel(program: &Json, unit: &str, scheduler: orbital_core_runtime::config::HostScheduler) -> (Arc<RuntimeKernel>, Arc<dyn EntitySource>) {
    let store: Arc<dyn EntitySource> = Arc::new(InMemoryEntityCache::new());
    let mut config = KernelConfig::new(scheduler);
    config.unit = Some(unit.to_string());
    let kernel = RuntimeKernel::new(RuntimeEnvironment::Server, store.clone(), config);
    kernel
        .register_schema(serde_json::from_value::<OrbitalSchema>(program.clone()).unwrap())
        .unwrap();
    (kernel, store)
}

/// Answers each Deliver ask with the router, recording the envelope, and every other ask from the store.
struct Routed {
    store: Arc<dyn EntitySource>,
    router: Arc<Router>,
    asked: Arc<Mutex<Vec<Envelope>>>,
}

impl CompletionAnswerer for Routed {
    fn answer(&self, _: &Answering, request: &IoRequest) -> IoAnswer {
        match request {
            IoRequest::Deliver { envelope, .. } => {
                self.asked.lock().unwrap().push(envelope.clone());
                IoAnswer::Deliver(self.router.route(envelope.clone()))
            }
            other => BlockingHost { source: self.store.as_ref(), service: None, substrate: None }.answer(other),
        }
    }

    fn start_later(&self, _: &RuntimeKernel, ask: &Answering, request: &IoRequest, done: LaterDone) {
        done(self.answer(ask, request));
    }
}

/// Run `Sender.GO` on `api`. Returns the envelopes it asked the router to deliver.
fn go(api: &Arc<RuntimeKernel>, store: &Arc<dyn EntitySource>, router: &Arc<Router>) -> Vec<Envelope> {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let answerer = Arc::new(Routed { store: store.clone(), router: router.clone(), asked: asked.clone() });
    let done = Arc::new(|_: &_, _: &str, _: &Value, _: Option<&str>, _: Result<DispatchOutcomes, DispatchError>| {});
    let sink = Arc::new(KernelCompletionSink::new(api.clone(), answerer, done));
    Arc::clone(&sink).attached();
    let start = event_start("Sender".to_string(), None, "GO".to_string(), Value::Null, None, None, None);
    api.program_turn().post_dispatch(ViewerDispatch::new(None, None, start), PostTo::Viewer).wait().unwrap();
    let asked = asked.lock().unwrap().clone();
    asked
}

fn wired(
    deployment: Json,
) -> (
    Arc<Router>,
    Arc<RuntimeKernel>,
    Arc<dyn EntitySource>,
    Arc<RuntimeKernel>,
) {
    let program = program(deployment);
    let (api, store) = kernel(&program, "api", orbital_core_runtime::config::HostScheduler::Threads);
    let (web, _) = kernel(&program, "web", orbital_core_runtime::config::HostScheduler::CallingThread);
    let router = Arc::new(Router::default());
    router
        .register(Arc::new(KernelInstance::new("api", api.clone())))
        .unwrap();
    router
        .register(Arc::new(KernelInstance::new("web", web.clone())))
        .unwrap();
    (router, api, store, web)
}

/// A trait no dispatch has reached has no state in the kernel yet.
const UNTOUCHED: &str = "";

fn web_state(web: &RuntimeKernel) -> String {
    web.program_turn().snapshot_trait("Receiver", None).state
}

#[test]
fn a_cross_unit_emit_runs_on_the_other_kernels_program_process_when_routed() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    assert_eq!(web_state(&web), UNTOUCHED);
    let asked = go(&api, &store, &router);
    assert_eq!(asked.len(), 1);
    assert_eq!(web_state(&web), "got", "the routed envelope ran as a message of web's program process");
}

#[test]
fn routing_the_same_envelope_twice_changes_the_receiver_once() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    let asked = go(&api, &store, &router);
    router.route(asked[0].clone()).unwrap();
    assert_eq!(web_state(&web), "got", "the replay was a Duplicate");

    let mut fresh = asked[0].clone();
    fresh.id = "another".to_string();
    router.route(fresh).unwrap();
    assert_eq!(web_state(&web), "twice", "control: a new id runs");
}

#[test]
fn a_receiver_kernel_verdict_is_what_the_router_acts_on() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    let asked = go(&api, &store, &router);
    let instance = KernelInstance::new("web", web);
    let heard = Arc::new(Mutex::new(Vec::new()));
    let into = Arc::clone(&heard);
    instance.post_envelope(asked[0].clone(), Box::new(move |verdict| into.lock().unwrap().push(verdict)));
    assert_eq!(*heard.lock().unwrap(), [EnvelopeVerdict::Duplicate]);
}

#[test]
fn control_without_a_deployment_nothing_goes_through_the_router() {
    let (router, api, store, web) = wired(Json::Null);
    let asked = go(&api, &store, &router);
    assert!(asked.is_empty());
    assert_eq!(web_state(&web), UNTOUCHED, "the web kernel is untouched");
}

#[test]
fn control_one_unit_deployment_keeps_the_emit_local() {
    let (router, api, store, web) = wired(json!({ "api": ["Src", "Dst"] }));
    let asked = go(&api, &store, &router);
    assert!(asked.is_empty());
    assert_eq!(api.program_turn().snapshot_trait("Receiver", None).state, "got");
    assert_eq!(web_state(&web), UNTOUCHED);
}
