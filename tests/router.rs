// Two real kernels (`api`, `web`) placed by `deployment`; the router answers `api`'s Deliver asks and pumps
// them into `web`'s kernel.

use orbital_core_base::effect_types::RuntimeEnvironment;
use orbital_core_base::envelope::{Envelope, EnvelopeVerdict};
use orbital_core_base::schema::types::OrbitalSchema;
use orbital_core_base::value::Value;
use orbital_core_runtime::config::KernelConfig;
use orbital_core_runtime::entity_source::{EntitySource, InMemoryEntityCache};
use orbital_core_runtime::kernel::RuntimeKernel;
use orbital_core_runtime::resumable::{BlockingHost, IoAnswer, IoReply, IoRequest, Progress};
use orbital_router::{Instance, KernelInstance, Router};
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

fn kernel(program: &Json, unit: &str) -> (Arc<RuntimeKernel>, Arc<dyn EntitySource>) {
    let store: Arc<dyn EntitySource> = Arc::new(InMemoryEntityCache::new());
    let config = KernelConfig {
        unit: Some(unit.to_string()),
        ..KernelConfig::default()
    };
    let kernel = RuntimeKernel::new(RuntimeEnvironment::Server, store.clone(), config);
    kernel
        .register_schema(serde_json::from_value::<OrbitalSchema>(program.clone()).unwrap())
        .unwrap();
    (Arc::new(kernel), store)
}

/// Run `Sender.GO` on `api`, answering each Deliver ask with the router. Returns the envelopes it asked for.
fn go(api: &RuntimeKernel, store: &Arc<dyn EntitySource>, router: &Router) -> Vec<Envelope> {
    let mut asked = Vec::new();
    let mut progress = api
        .start_dispatch("Sender", None, "GO", Value::Null, None, None)
        .unwrap();
    loop {
        match progress {
            Progress::Done(_) => return asked,
            Progress::Await {
                continuation,
                requests,
            } => {
                let replies = requests
                    .iter()
                    .map(|pending| {
                        let answer = match &pending.request {
                            IoRequest::Deliver { envelope, .. } => {
                                asked.push(envelope.clone());
                                IoAnswer::Deliver(router.route(envelope.clone()))
                            }
                            other => BlockingHost {
                                source: store.as_ref(),
                                service: None,
                                substrate: None,
                            }
                            .answer(other),
                        };
                        IoReply {
                            id: pending.id,
                            answer,
                        }
                    })
                    .collect();
                progress = api.resume(continuation, replies).unwrap();
            }
        }
    }
}

fn wired(
    deployment: Json,
) -> (
    Router,
    Arc<RuntimeKernel>,
    Arc<dyn EntitySource>,
    Arc<RuntimeKernel>,
) {
    let program = program(deployment);
    let (api, store) = kernel(&program, "api");
    let (web, _) = kernel(&program, "web");
    let router = Router::default();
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
    web.snapshot_trait("Receiver", None).state
}

#[test]
fn a_cross_unit_emit_reaches_the_other_kernel_through_the_router() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    assert_eq!(web_state(&web), UNTOUCHED);
    let asked = go(&api, &store, &router);
    assert_eq!(asked.len(), 1);
    assert_eq!(router.mailbox_len("web"), 1);
    assert_eq!(web_state(&web), UNTOUCHED, "queued, not yet delivered");
    assert_eq!(router.pump(), 1);
    assert_eq!(web_state(&web), "got");
    assert_eq!(router.pump(), 0);
}

#[test]
fn routing_the_same_envelope_twice_changes_the_receiver_once() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    let asked = go(&api, &store, &router);
    router.route(asked[0].clone()).unwrap();
    assert_eq!(router.pump(), 2);
    assert_eq!(web_state(&web), "got", "the replay was a Duplicate");

    let mut fresh = asked[0].clone();
    fresh.id = "another".to_string();
    router.route(fresh).unwrap();
    router.pump();
    assert_eq!(web_state(&web), "twice", "control: a new id runs");
}

#[test]
fn a_receiver_kernel_verdict_is_what_the_router_acts_on() {
    let (router, api, store, web) = wired(json!({ "api": ["Src"], "web": ["Dst"] }));
    let asked = go(&api, &store, &router);
    router.pump();
    let instance = KernelInstance::new("web", web);
    assert_eq!(
        instance.dispatch_envelope(asked[0].clone()),
        EnvelopeVerdict::Duplicate
    );
}

#[test]
fn control_without_a_deployment_nothing_goes_through_the_router() {
    let (router, api, store, web) = wired(Json::Null);
    let asked = go(&api, &store, &router);
    assert!(asked.is_empty());
    assert_eq!(router.mailbox_len("web"), 0);
    assert_eq!(router.pump(), 0);
    assert_eq!(web_state(&web), UNTOUCHED, "the web kernel is untouched");
}

#[test]
fn control_one_unit_deployment_keeps_the_emit_local() {
    let (router, api, store, _) = wired(json!({ "api": ["Src", "Dst"] }));
    let asked = go(&api, &store, &router);
    assert!(asked.is_empty());
    assert_eq!(api.snapshot_trait("Receiver", None).state, "got");
    assert_eq!(router.pump(), 0);
}
