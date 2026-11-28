//! The peer contract (design log D100) used end to end: a core returns what to send, the driver loop
//! hands it to a link, and the link's events go back to the cores. The same round runs on a test-only
//! loopback and on `SimLinks`, the fake network (D101).

use std::collections::{BTreeMap, VecDeque};

use rescuemesh::peer::msg::{Body, Envelope, IncidentAck, MsgIds, PeerId};
use rescuemesh::peer::sim::SimLinks;
use rescuemesh::peer::{LinkEvent, Outgoing, PeerLink};
use rescuemesh::types::{Category, Incident, IncidentChange, IncidentSpec, IncidentStatus, RequestId};

/// Instant and lossless: every send is received at once and acknowledged at once.
#[derive(Default)]
struct Loopback {
    queue: VecDeque<LinkEvent>,
}

impl PeerLink for Loopback {
    fn send(&mut self, out: Outgoing) {
        let env = out.env;
        let (from, to, id) = (env.from, env.to, env.id);
        self.queue.push_back(LinkEvent::Received(env));
        self.queue.push_back(LinkEvent::Delivered { from, to, id });
    }

    fn poll(&mut self, _now_ms: u64) -> Vec<LinkEvent> {
        self.queue.drain(..).collect()
    }
}

/// A tiny core: it answers a summary addressed to `me` with an acknowledgement, sent back to the sender.
/// Its message IDs come from the peer's one allocator, which the runtime lends it.
fn echo(me: PeerId, ids: &mut MsgIds, env: &Envelope) -> Vec<Outgoing> {
    match &env.body {
        Body::Summary(change) if env.to == me => {
            let ack = IncidentAck { incident: change.incident.id, by: me, version: change.changed_at };
            let reply = Envelope { id: ids.fresh(), from: me, to: env.from, hops: 0, created_ms: 2_000, body: Body::IncidentAck(ack) };
            vec![Outgoing { addr: format!("peer-{}", env.from), env: reply }]
        }
        _ => Vec::new(),
    }
}

/// A sends B a summary and B's echo core answers it, through the driver loop on `link`.
fn echo_round(link: &mut impl PeerLink) {
    let (a, b): (PeerId, PeerId) = (7, 9);
    let incident = RequestId { client: a, seq: 1 };
    let spec = IncidentSpec { reporter: a, category: Category::Flooding, zone: 3, severity: 4, created_ms: 1_000, ttl_ms: 600_000 };
    let change = IncidentChange { incident: Incident { id: incident, spec, status: IncidentStatus::Open }, changed_at: 42, outcome: None };
    // One allocator per peer, held by the runtime (here, the test).
    let mut ids: BTreeMap<PeerId, MsgIds> = [(a, MsgIds::new(a, 1)), (b, MsgIds::new(b, 2))].into();
    let summary = Envelope { id: ids.get_mut(&a).unwrap().fresh(), from: a, to: b, hops: 0, created_ms: 1_000, body: Body::Summary(change) };

    // A link's time starts at 0; on a real clock the runtime polls once before its first send.
    assert_eq!(link.poll(1_000), Vec::new());
    link.send(Outgoing { addr: format!("peer-{b}"), env: summary.clone() });
    let (mut received, mut delivered, mut gave_up) = (Vec::new(), Vec::new(), 0);
    // The driver loop: what arrives goes to the core of its receiver, and what that core returns goes to
    // the link.
    for now in 1_000..=1_200 {
        for ev in link.poll(now) {
            match ev {
                LinkEvent::Received(env) => {
                    for out in echo(env.to, ids.get_mut(&env.to).expect("a peer of this test"), &env) {
                        link.send(out);
                    }
                    received.push(env);
                }
                LinkEvent::Delivered { from, to, id } => delivered.push((from, to, id)),
                LinkEvent::GaveUp(_) => gave_up += 1,
            }
        }
    }

    let at = |p: PeerId| received.iter().filter(|e| e.to == p).cloned().collect::<Vec<Envelope>>();
    assert_eq!(at(b), vec![summary.clone()], "B received the summary once, from A");
    let answers = at(a);
    assert_eq!(answers.len(), 1, "A received one answer");
    assert_eq!(answers[0].from, b);
    assert_eq!(answers[0].body, Body::IncidentAck(IncidentAck { incident, by: b, version: 42 }));
    assert!(delivered.contains(&(a, b, summary.id)), "A learned that its summary arrived");
    assert!(delivered.contains(&(b, a, answers[0].id)), "B learned that its answer arrived");
    assert_eq!(gave_up, 0);
}

#[test]
fn an_echo_core_answers_through_the_driver_loop() {
    echo_round(&mut Loopback::default());
}

#[test]
fn an_echo_core_answers_through_simlinks() {
    let mut link = SimLinks::new(1);
    link.add_peer(7, "peer-7");
    link.add_peer(9, "peer-9");
    echo_round(&mut link);
}
