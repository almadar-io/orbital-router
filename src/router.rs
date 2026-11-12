use crate::instance::Instance;
use orbital_core_base::envelope::{
    envelope_id, Accepted, DeliverRefusal, DeliverRefusalKind, DeliveryRefused, Envelope,
    EnvelopeVerdict, InstanceRef, DELIVERY_REJECTED, HOP_CAP,
};
use orbital_core_base::value::{Value, ValueMap};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

/// The `from.instance` of every envelope the router itself originates.
pub const ROUTER_INSTANCE: &str = "router";

/// The built-in event delivered to a child's declared supervisor route when the child goes down.
pub const INSTANCE_DOWN: &str = "INSTANCE_DOWN";

pub const DEFAULT_MAILBOX_CAPACITY: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterConfig {
    pub mailbox_capacity: usize,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            mailbox_capacity: DEFAULT_MAILBOX_CAPACITY,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownReason {
    Crashed,
    Killed,
    Unreachable,
    Exited,
}

impl DownReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Crashed => "crashed",
            Self::Killed => "killed",
            Self::Unreachable => "unreachable",
            Self::Exited => "exited",
        }
    }
}

/// One down transition, kept whether or not a supervisor heard it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownRecord {
    pub instance: String,
    pub reason: DownReason,
    pub causal_id: Option<String>,
}

/// An envelope the router could neither deliver nor answer to its sender: a router-originated envelope
/// (`DELIVERY_REJECTED`, `INSTANCE_DOWN`) that was itself refused.
#[derive(Debug, Clone, PartialEq)]
pub struct Lost {
    pub envelope: Envelope,
    pub reason: DeliverRefusalKind,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouterError {
    #[error("instance '{0}' is already registered")]
    AlreadyRegistered(String),
}

struct Slot {
    instance: Arc<dyn Instance>,
    mailbox: VecDeque<Envelope>,
    down: Option<DownReason>,
}

struct State {
    capacity: usize,
    slots: BTreeMap<String, Slot>,
    supervisors: HashMap<String, InstanceRef>,
    down_counts: HashMap<String, u64>,
    down_log: Vec<DownRecord>,
    lost: Vec<Lost>,
}

fn refusal(kind: DeliverRefusalKind, envelope: &Envelope) -> DeliverRefusal {
    DeliverRefusal {
        kind,
        id: envelope.id.clone(),
    }
}

fn router_ref() -> InstanceRef {
    InstanceRef {
        instance: ROUTER_INSTANCE.to_string(),
        orbital: ROUTER_INSTANCE.to_string(),
        trait_name: None,
    }
}

impl State {
    fn admit(&mut self, envelope: Envelope) -> Result<(), DeliverRefusal> {
        if envelope.hop > HOP_CAP {
            return Err(refusal(DeliverRefusalKind::HopCap, &envelope));
        }
        let capacity = self.capacity;
        let Some(slot) = self.slots.get_mut(&envelope.to.instance) else {
            return Err(refusal(DeliverRefusalKind::UnknownInstance, &envelope));
        };
        if slot.down.is_some() {
            return Err(refusal(DeliverRefusalKind::Down, &envelope));
        }
        if slot.mailbox.len() >= capacity {
            return Err(refusal(DeliverRefusalKind::MailboxFull, &envelope));
        }
        slot.mailbox.push_back(envelope);
        Ok(())
    }

    fn lose(&mut self, envelope: Envelope, reason: DeliverRefusalKind) {
        self.lost.push(Lost { envelope, reason });
    }

    /// Answer `original`'s sender with a `DELIVERY_REJECTED` envelope. A router-originated envelope that is
    /// refused is recorded as lost instead: a refusal is never answered with another refusal.
    fn reject(&mut self, original: &Envelope, reason: DeliverRefusalKind) {
        if original.from.instance == ROUTER_INSTANCE {
            self.lose(original.clone(), reason);
            return;
        }
        let refused = DeliveryRefused {
            id: original.id.clone(),
            to: original.to.clone(),
            event: original.event.clone(),
            reason,
            causal_id: original.causal_id.clone(),
        };
        let reply = Envelope {
            id: envelope_id(
                ROUTER_INSTANCE,
                &format!("{DELIVERY_REJECTED}:{}", original.id),
                0,
                0,
            ),
            from: router_ref(),
            to: original.from.clone(),
            event: DELIVERY_REJECTED.to_string(),
            payload: refused.payload(),
            causal_id: original.causal_id.clone(),
            hop: original.hop,
            listen: None,
        };
        if let Err(failed) = self.admit(reply.clone()) {
            self.lose(reply, failed.kind);
        }
    }
}

/// The registry, the mailboxes and the routing of envelopes between instances. `route` answers a sender's
/// `Deliver` ask by queueing; `pump` is the caller-driven delivery step.
pub struct Router {
    state: Mutex<State>,
    pumping: Mutex<()>,
}

impl Default for Router {
    fn default() -> Self {
        Self::new(RouterConfig::default())
    }
}

impl Router {
    pub fn new(config: RouterConfig) -> Self {
        Self {
            state: Mutex::new(State {
                capacity: config.mailbox_capacity,
                slots: BTreeMap::new(),
                supervisors: HashMap::new(),
                down_counts: HashMap::new(),
                down_log: Vec::new(),
                lost: Vec::new(),
            }),
            pumping: Mutex::new(()),
        }
    }

    pub fn register(&self, instance: Arc<dyn Instance>) -> Result<(), RouterError> {
        let name = instance.name().to_string();
        let mut state = self.state.lock();
        if state.slots.contains_key(&name) {
            return Err(RouterError::AlreadyRegistered(name));
        }
        state.slots.insert(
            name,
            Slot {
                instance,
                mailbox: VecDeque::new(),
                down: None,
            },
        );
        Ok(())
    }

    /// Remove an instance. Its queued envelopes are answered `unknown-instance`; its own supervisor route goes
    /// with it. A deliberate removal is not a down transition, so no `INSTANCE_DOWN` is delivered.
    pub fn unregister(&self, name: &str) -> bool {
        let mut state = self.state.lock();
        let Some(slot) = state.slots.remove(name) else {
            return false;
        };
        state.supervisors.remove(name);
        for envelope in slot.mailbox {
            state.reject(&envelope, DeliverRefusalKind::UnknownInstance);
        }
        true
    }

    /// Declare where `child`'s `INSTANCE_DOWN` goes. Without one the down event is only recorded.
    pub fn register_supervisor(&self, child: impl Into<String>, supervisor: InstanceRef) {
        self.state
            .lock()
            .supervisors
            .insert(child.into(), supervisor);
    }

    /// Answer a sender's `Deliver` ask: queue the envelope for its receiver, or refuse it.
    pub fn route(&self, envelope: Envelope) -> Result<Accepted, DeliverRefusal> {
        self.state.lock().admit(envelope).map(|()| Accepted)
    }

    /// Deliver every queued envelope once, each receiver's mailbox in FIFO order, receivers by name. A
    /// `Rejected` verdict is answered to the envelope's sender; envelopes queued during the pump (those
    /// answers included) wait for the next call. Returns how many envelopes were dispatched.
    pub fn pump(&self) -> usize {
        let _turn = self.pumping.lock();
        let batches: Vec<(Arc<dyn Instance>, Vec<Envelope>)> = {
            let mut state = self.state.lock();
            state
                .slots
                .values_mut()
                .filter(|slot| slot.down.is_none() && !slot.mailbox.is_empty())
                .map(|slot| (slot.instance.clone(), slot.mailbox.drain(..).collect()))
                .collect()
        };
        let mut dispatched = 0;
        for (instance, envelopes) in batches {
            for envelope in envelopes {
                let verdict = instance.dispatch_envelope(envelope.clone());
                dispatched += 1;
                if let EnvelopeVerdict::Rejected(refused) = verdict {
                    self.state.lock().reject(&envelope, refused.kind);
                }
            }
        }
        dispatched
    }

    /// Mark a registered instance down. Returns false (and does nothing) for an unknown or already-down
    /// instance. Otherwise its queued envelopes are answered `down`, the transition is logged, and when a
    /// supervisor route is registered one `INSTANCE_DOWN` envelope is queued for it. `causal_id` is the causal
    /// id of the envelope the instance was handling when it died, if the caller knows it.
    pub fn mark_down(&self, instance: &str, reason: DownReason, causal_id: Option<&str>) -> bool {
        let mut state = self.state.lock();
        let Some(slot) = state.slots.get_mut(instance) else {
            return false;
        };
        if slot.down.is_some() {
            return false;
        }
        slot.down = Some(reason);
        let queued: Vec<Envelope> = slot.mailbox.drain(..).collect();
        for envelope in &queued {
            state.reject(envelope, DeliverRefusalKind::Down);
        }
        let count = {
            let count = state.down_counts.entry(instance.to_string()).or_insert(0);
            *count += 1;
            *count
        };
        state.down_log.push(DownRecord {
            instance: instance.to_string(),
            reason,
            causal_id: causal_id.map(str::to_string),
        });
        let Some(supervisor) = state.supervisors.get(instance).cloned() else {
            return true;
        };
        let mut payload = ValueMap::new();
        payload.insert("instance".into(), Value::string(instance.to_string()));
        payload.insert(
            "reason".into(),
            Value::string(reason.as_str().to_string()),
        );
        payload.insert(
            "causalId".into(),
            causal_id.map_or(Value::Null, |id| Value::string(id.to_string())),
        );
        let envelope = Envelope {
            id: envelope_id(
                ROUTER_INSTANCE,
                &format!("{INSTANCE_DOWN}:{instance}"),
                count,
                0,
            ),
            from: router_ref(),
            to: supervisor,
            event: INSTANCE_DOWN.to_string(),
            payload: Value::object(payload),
            causal_id: causal_id.map_or_else(
                || format!("{ROUTER_INSTANCE}#{instance}#{count}"),
                str::to_string,
            ),
            hop: 1,
            listen: None,
        };
        if let Err(failed) = state.admit(envelope.clone()) {
            state.lose(envelope, failed.kind);
        }
        true
    }

    /// Clear a down mark, e.g. after the instance restarted. Returns whether it was down.
    pub fn mark_up(&self, instance: &str) -> bool {
        self.state
            .lock()
            .slots
            .get_mut(instance)
            .is_some_and(|slot| slot.down.take().is_some())
    }

    pub fn is_down(&self, instance: &str) -> bool {
        self.state
            .lock()
            .slots
            .get(instance)
            .is_some_and(|slot| slot.down.is_some())
    }

    pub fn mailbox_len(&self, instance: &str) -> usize {
        self.state
            .lock()
            .slots
            .get(instance)
            .map_or(0, |slot| slot.mailbox.len())
    }

    pub fn down_log(&self) -> Vec<DownRecord> {
        self.state.lock().down_log.clone()
    }

    pub fn lost(&self) -> Vec<Lost> {
        self.state.lock().lost.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fake {
        name: String,
        seen: Mutex<Vec<Envelope>>,
        verdict: EnvelopeVerdict,
    }

    impl Fake {
        fn new(name: &str) -> Arc<Self> {
            Self::answering(name, EnvelopeVerdict::Accepted)
        }

        fn answering(name: &str, verdict: EnvelopeVerdict) -> Arc<Self> {
            Arc::new(Self {
                name: name.to_string(),
                seen: Mutex::new(Vec::new()),
                verdict,
            })
        }

        fn ids(&self) -> Vec<String> {
            self.seen.lock().iter().map(|e| e.id.clone()).collect()
        }
    }

    impl Instance for Fake {
        fn name(&self) -> &str {
            &self.name
        }

        fn dispatch_envelope(&self, envelope: Envelope) -> EnvelopeVerdict {
            let id = envelope.id.clone();
            self.seen.lock().push(envelope);
            match &self.verdict {
                EnvelopeVerdict::Rejected(refused) => EnvelopeVerdict::Rejected(DeliverRefusal {
                    kind: refused.kind,
                    id,
                }),
                other => other.clone(),
            }
        }
    }

    fn at(instance: &str) -> InstanceRef {
        InstanceRef {
            instance: instance.to_string(),
            orbital: "O".to_string(),
            trait_name: Some("T".to_string()),
        }
    }

    fn envelope(id: &str, from: &str, to: &str) -> Envelope {
        Envelope {
            id: id.to_string(),
            from: at(from),
            to: at(to),
            event: "E".to_string(),
            payload: Value::Null,
            causal_id: "c".to_string(),
            hop: 1,
            listen: None,
        }
    }

    fn router_with(names: &[&str]) -> (Router, Vec<Arc<Fake>>) {
        let router = Router::default();
        let fakes: Vec<Arc<Fake>> = names.iter().map(|name| Fake::new(name)).collect();
        for fake in &fakes {
            router.register(fake.clone()).unwrap();
        }
        (router, fakes)
    }

    fn kind_of(result: Result<Accepted, DeliverRefusal>) -> DeliverRefusalKind {
        result.unwrap_err().kind
    }

    fn field(envelope: &Envelope, key: &str) -> Value {
        envelope
            .payload
            .as_object()
            .and_then(|map| map.get(key))
            .cloned()
            .unwrap_or_else(|| panic!("no '{key}' in {:?}", envelope.payload))
    }

    #[test]
    fn a_full_mailbox_refuses_and_a_drained_one_accepts_again() {
        let router = Router::new(RouterConfig {
            mailbox_capacity: 2,
        });
        router.register(Fake::new("web")).unwrap();
        assert_eq!(router.route(envelope("1", "api", "web")), Ok(Accepted));
        assert_eq!(router.route(envelope("2", "api", "web")), Ok(Accepted));
        let full = router.route(envelope("3", "api", "web")).unwrap_err();
        assert_eq!(
            full,
            DeliverRefusal {
                kind: DeliverRefusalKind::MailboxFull,
                id: "3".to_string()
            }
        );
        assert_eq!(router.pump(), 2);
        assert_eq!(router.route(envelope("3", "api", "web")), Ok(Accepted));
    }

    #[test]
    fn an_unregistered_or_removed_instance_is_unknown() {
        let (router, _) = router_with(&["web"]);
        assert_eq!(
            kind_of(router.route(envelope("1", "api", "nope"))),
            DeliverRefusalKind::UnknownInstance
        );
        assert_eq!(router.route(envelope("2", "api", "web")), Ok(Accepted));
        assert!(router.unregister("web"));
        assert!(!router.unregister("web"));
        assert_eq!(
            kind_of(router.route(envelope("3", "api", "web"))),
            DeliverRefusalKind::UnknownInstance
        );
    }

    #[test]
    fn registering_a_name_twice_is_an_error() {
        let (router, _) = router_with(&["web"]);
        assert_eq!(
            router.register(Fake::new("web")),
            Err(RouterError::AlreadyRegistered("web".to_string()))
        );
    }

    #[test]
    fn a_down_instance_refuses_and_a_restarted_one_accepts() {
        let (router, _) = router_with(&["web"]);
        assert!(router.mark_down("web", DownReason::Killed, None));
        assert!(router.is_down("web"));
        assert_eq!(
            kind_of(router.route(envelope("1", "api", "web"))),
            DeliverRefusalKind::Down
        );
        assert!(router.mark_up("web"));
        assert!(!router.mark_up("web"));
        assert_eq!(router.route(envelope("2", "api", "web")), Ok(Accepted));
    }

    #[test]
    fn hop_sixteen_is_accepted_and_seventeen_refused() {
        let (router, _) = router_with(&["web"]);
        let mut sixteen = envelope("a", "api", "web");
        sixteen.hop = 16;
        assert_eq!(router.route(sixteen), Ok(Accepted));
        let mut seventeen = envelope("b", "api", "web");
        seventeen.hop = 17;
        assert_eq!(kind_of(router.route(seventeen)), DeliverRefusalKind::HopCap);
        assert_eq!(router.mailbox_len("web"), 1);
    }

    #[test]
    fn two_senders_interleaved_keep_each_pairs_order() {
        let (router, fakes) = router_with(&["web"]);
        for id in ["a1", "b1", "a2", "b2", "a3"] {
            let from = if id.starts_with('a') {
                "api-a"
            } else {
                "api-b"
            };
            router.route(envelope(id, from, "web")).unwrap();
        }
        assert_eq!(router.pump(), 5);
        let seen = fakes[0].seen.lock();
        let of = |sender: &str| -> Vec<String> {
            seen.iter()
                .filter(|e| e.from.instance == sender)
                .map(|e| e.id.clone())
                .collect()
        };
        assert_eq!(of("api-a"), ["a1", "a2", "a3"]);
        assert_eq!(of("api-b"), ["b1", "b2"]);
        drop(seen);
        assert_eq!(router.pump(), 0, "control: the mailbox is drained");
    }

    #[test]
    fn a_rejected_verdict_returns_to_the_sender_as_delivery_rejected() {
        let router = Router::default();
        let api = Fake::new("api");
        let web = Fake::answering(
            "web",
            EnvelopeVerdict::Rejected(DeliverRefusal {
                kind: DeliverRefusalKind::UnknownInstance,
                id: String::new(),
            }),
        );
        router.register(api.clone()).unwrap();
        router.register(web.clone()).unwrap();
        let original = envelope("m1", "api", "web");
        router.route(original.clone()).unwrap();
        assert_eq!(router.pump(), 1);
        assert!(api.ids().is_empty());
        assert_eq!(router.pump(), 1);
        let seen = api.seen.lock();
        assert_eq!(seen.len(), 1);
        let reply = &seen[0];
        assert_eq!(reply.event, DELIVERY_REJECTED);
        assert_eq!(reply.to, original.from);
        assert_eq!(reply.from.instance, ROUTER_INSTANCE);
        assert_eq!(
            reply.payload,
            DeliveryRefused {
                id: "m1".to_string(),
                to: original.to,
                event: "E".to_string(),
                reason: DeliverRefusalKind::UnknownInstance,
                causal_id: "c".to_string(),
            }
            .payload()
        );
        assert!(router.lost().is_empty());
    }

    #[test]
    fn an_accepted_or_duplicate_verdict_answers_nothing() {
        for verdict in [EnvelopeVerdict::Accepted, EnvelopeVerdict::Duplicate] {
            let router = Router::default();
            let api = Fake::new("api");
            router.register(api.clone()).unwrap();
            router.register(Fake::answering("web", verdict)).unwrap();
            router.route(envelope("m", "api", "web")).unwrap();
            assert_eq!(router.pump(), 1);
            assert_eq!(router.pump(), 0);
            assert!(api.ids().is_empty());
        }
    }

    #[test]
    fn a_refused_reply_is_lost_not_answered_again() {
        let router = Router::default();
        let web = Fake::answering(
            "web",
            EnvelopeVerdict::Rejected(DeliverRefusal {
                kind: DeliverRefusalKind::Denied,
                id: String::new(),
            }),
        );
        router.register(web).unwrap();
        router.route(envelope("m", "gone", "web")).unwrap();
        assert_eq!(router.pump(), 1);
        let lost = router.lost();
        assert_eq!(lost.len(), 1);
        assert_eq!(lost[0].reason, DeliverRefusalKind::UnknownInstance);
        assert_eq!(lost[0].envelope.event, DELIVERY_REJECTED);
    }

    #[test]
    fn mark_down_delivers_instance_down_once_to_the_registered_supervisor() {
        let (router, fakes) = router_with(&["web", "sup"]);
        router.register_supervisor(
            "web",
            InstanceRef {
                instance: "sup".to_string(),
                orbital: "Sup".to_string(),
                trait_name: Some("Watch".to_string()),
            },
        );
        assert!(router.mark_down("web", DownReason::Crashed, Some("c9")));
        assert!(!router.mark_down("web", DownReason::Killed, None));
        assert_eq!(router.pump(), 1);
        assert_eq!(router.pump(), 0);
        let sup = &fakes[1];
        let seen = sup.seen.lock();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].event, INSTANCE_DOWN);
        assert_eq!(seen[0].to.orbital, "Sup");
        assert_eq!(seen[0].causal_id, "c9");
        assert_eq!(field(&seen[0], "instance"), Value::string("web"));
        assert_eq!(field(&seen[0], "reason"), Value::string("crashed"));
        assert_eq!(field(&seen[0], "causalId"), Value::string("c9"));
        drop(seen);
        assert_eq!(router.down_log().len(), 1);
    }

    #[test]
    fn the_down_payload_carries_null_without_a_causal_id() {
        let (router, fakes) = router_with(&["web", "sup"]);
        router.register_supervisor("web", at("sup"));
        router.mark_down("web", DownReason::Unreachable, None);
        router.pump();
        let seen = fakes[1].seen.lock();
        assert_eq!(field(&seen[0], "causalId"), Value::Null);
        assert_eq!(
            field(&seen[0], "reason"),
            Value::string("unreachable")
        );
    }

    #[test]
    fn without_a_supervisor_the_down_is_logged_and_delivered_nowhere() {
        let (router, fakes) = router_with(&["web", "sup"]);
        assert!(router.mark_down("web", DownReason::Exited, None));
        assert_eq!(
            router.down_log(),
            vec![DownRecord {
                instance: "web".to_string(),
                reason: DownReason::Exited,
                causal_id: None
            }]
        );
        assert_eq!(router.pump(), 0);
        assert!(fakes[1].ids().is_empty());
        assert!(router.lost().is_empty());
        assert!(!router.mark_down("nope", DownReason::Exited, None));
    }

    #[test]
    fn a_second_down_after_a_restart_is_a_new_transition_with_its_own_envelope() {
        let (router, fakes) = router_with(&["web", "sup"]);
        router.register_supervisor("web", at("sup"));
        router.mark_down("web", DownReason::Crashed, None);
        router.mark_up("web");
        router.mark_down("web", DownReason::Crashed, None);
        router.pump();
        let ids = fakes[1].ids();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
    }

    #[test]
    fn queued_envelopes_for_a_downed_instance_are_rejected_down_to_their_senders() {
        let (router, fakes) = router_with(&["api", "web"]);
        router.route(envelope("q1", "api", "web")).unwrap();
        router.route(envelope("q2", "api", "web")).unwrap();
        router.mark_down("web", DownReason::Killed, None);
        assert_eq!(router.mailbox_len("web"), 0);
        assert_eq!(router.pump(), 2);
        assert!(fakes[1].ids().is_empty(), "the downed instance saw nothing");
        let seen = fakes[0].seen.lock();
        assert_eq!(seen.len(), 2);
        for (reply, id) in seen.iter().zip(["q1", "q2"]) {
            assert_eq!(reply.event, DELIVERY_REJECTED);
            assert_eq!(field(reply, "id"), Value::string(id));
            assert_eq!(field(reply, "reason"), Value::string("down"));
        }
    }

    #[test]
    fn unregistering_answers_queued_envelopes_unknown_instance() {
        let (router, fakes) = router_with(&["api", "web"]);
        router.route(envelope("q1", "api", "web")).unwrap();
        router.unregister("web");
        router.pump();
        let seen = fakes[0].seen.lock();
        assert_eq!(seen.len(), 1);
        assert_eq!(
            field(&seen[0], "reason"),
            Value::string("unknown-instance")
        );
    }
}
