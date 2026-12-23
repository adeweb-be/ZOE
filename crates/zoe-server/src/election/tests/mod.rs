//! The rules and the client of the Lease, together, against an API server
//! that the tests play (`api_server`).
//!
//! `http` tests the client alone, and `pair` one or two servers. A
//! [`Server`] is the loop that a server runs around the rules, over a model
//! of the server: it does each order at once, and checks after each one
//! what must never happen. The time of the rules goes forward only when the
//! test says so.

mod api_server;
mod http;
mod pair;

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::Value as Json;

use self::api_server::{ApiServer, HOST, Identity, Network, PORT};
use super::kubernetes::{Api, Place};
use super::rules::{Facts, Order, Role, Rules, Solo, StandbyRow, TICK};
use super::{Answer, LeaseStore, Request};
use crate::protocol::testing::{Clock, Fresh, fresh_dir};

/// The replication timeout of the servers.
const TIMEOUT: Duration = Duration::from_secs(5);

/// The wall clock of a server. It follows the time of the test, from an
/// origin of its own.
struct Wall(Mutex<SystemTime>);

impl zoe_core::Clock for Wall {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap()
    }
}

/// Write the service account of a pod under `root`, with the token `token`
/// and the CA of `identity`.
fn account(root: &Path, identity: &Identity, token: &str) {
    let dir = root.join("var/run/secrets/kubernetes.io/serviceaccount");
    std::fs::create_dir_all(&dir).unwrap();
    // The files can end with a line feed.
    std::fs::write(dir.join("token"), format!("{token}\n")).unwrap();
    std::fs::write(dir.join("namespace"), "sites").unwrap();
    identity.write_ca(&dir.join("ca.crt"));
}

/// Return the place of the Lease for the pod `pod`, with the service
/// account under `root`.
fn place(root: &Path, pod: &str) -> Place {
    let variable = |name: &str| match name {
        "KUBERNETES_SERVICE_HOST" => Some(HOST.to_owned()),
        "KUBERNETES_SERVICE_PORT" => Some(PORT.to_string()),
        "POD_NAME" => Some(pod.to_owned()),
        _ => None,
    };
    Place::of_pod(variable, root).unwrap()
}

/// The API server, its clients and the time.
struct World {
    api: Arc<ApiServer>,
    root: Fresh,
    now: Duration,
}

impl World {
    /// Return a world without a Lease. `name` is the name of the test.
    fn new(name: &str) -> Self {
        let root = fresh_dir(name);
        account(&root, Identity::shared(), "token-1");
        Self {
            api: ApiServer::new(Identity::shared(), "token-1"),
            root,
            now: Duration::from_secs(1_000),
        }
    }

    /// Start the pod `pod`, whose stores have the row `row` and the term
    /// `term`.
    fn start(&self, pod: &str, row: StandbyRow, term: u64) -> Server {
        let network = Arc::new(Network {
            api: Arc::clone(&self.api),
            clock: Clock::new(),
            cut: AtomicBool::new(false),
        });
        let wall = Arc::new(Wall(Mutex::new(SystemTime::now())));
        let place = place(&self.root, pod);
        Server {
            name: place.pod.clone(),
            rules: Rules::new(place.pod.clone(), TIMEOUT),
            store: Api::new(place, network.clone(), wall.clone()),
            network,
            wall,
            facts: Facts {
                term,
                peer_term: 0,
                role: Role::NotLeading {
                    row,
                    hears_leader: false,
                    blank: false,
                    takes: false,
                },
            },
            lost: None,
            silent: None,
            solo_row: Solo::No,
            follows: None,
            orders: Vec::new(),
        }
    }

    /// Return the pair `zoe-0` and `zoe-1`: the first one leads in term 1,
    /// and the second one is in sync. The first one renewed the Lease just
    /// now, and the second one saw it.
    async fn pair(&mut self) -> (Server, Server) {
        let mut a = self.start("zoe-0", StandbyRow::Absent, 0);
        a.step(self.now).await;
        let mut b = self.start("zoe-1", StandbyRow::Whole, 1);
        b.hears(true);
        a.confirmed_by(Some("zoe-1"));
        self.run(3.0, &mut [&mut a, &mut b]).await;
        assert_eq!(self.record(), ("zoe-0", 1, "zoe-1"));
        let writes = self.api.writes();
        while self.api.writes() == writes {
            self.run(0.25, &mut [&mut a, &mut b]).await;
        }
        self.run(1.0, &mut [&mut a, &mut b]).await;
        a.orders.clear();
        assert!(b.orders.is_empty());
        (a, b)
    }

    /// Run `servers` for `seconds`. A server that is not in the list is
    /// paused.
    async fn run(&mut self, seconds: f64, servers: &mut [&mut Server]) {
        let end = self.now + Duration::from_secs_f64(seconds);
        while self.now < end {
            self.now += TICK;
            for server in servers.iter_mut() {
                *server.wall.0.lock().unwrap() += TICK;
                server.step(self.now).await;
            }
            let leading = servers.iter().filter(|server| server.leads());
            let last = leading.map(|server| server.facts.term).max();
            for server in servers.iter() {
                assert!(
                    server.solo() != Solo::Alone || Some(server.facts.term) == last,
                    "{} is alone, and another server leads in a higher term",
                    server.name
                );
            }
        }
    }

    /// Return the leader, the term and the standby in sync of the Lease.
    /// An empty text is no standby.
    fn record(&self) -> (&'static str, u64, &'static str) {
        let lease = self.api.lease().unwrap();
        let name = |value: &Json| match value.as_str() {
            Some("zoe-0") => "zoe-0",
            Some("zoe-1") => "zoe-1",
            None => "",
            Some(other) => panic!("{other}"),
        };
        let annotations = &lease["metadata"]["annotations"];
        let term = annotations["zoe.dev/term"].as_str().unwrap();
        (
            name(&lease["spec"]["holderIdentity"]),
            term.parse().unwrap(),
            name(&annotations["zoe.dev/in-sync"]),
        )
    }
}

/// One server: the rules, the client of the Lease, and a model of the
/// rest.
struct Server {
    name: String,
    rules: Rules,
    store: Api,
    network: Arc<Network>,
    wall: Arc<Wall>,
    facts: Facts,
    /// The time since when no standby confirms.
    lost: Option<Duration>,
    /// The time since when the standby owes an answer.
    silent: Option<Duration>,
    /// `Row` when the stores hold the row `solo` at the start.
    solo_row: Solo,
    /// The leader of the last order `Follow`.
    follows: Option<String>,
    /// The orders that changed something, in their order.
    orders: Vec<Order>,
}

impl Server {
    /// Do what the rules say at the time `now`, until they say nothing new.
    async fn step(&mut self, now: Duration) {
        for _ in 0..20 {
            self.waits(now);
            let decision = self.rules.decide(now, &self.facts);
            let changed = decision.order.is_some_and(|order| self.obey(order));
            self.check();
            if let Some(request) = decision.request {
                let answer = self.send(request).await;
                self.check();
                self.rules.answered(now, answer);
            } else if !changed {
                return;
            }
        }
        panic!("the rules do not settle: {:?}", self.orders);
    }

    /// Run the rules at the time `now` up to their first write, and return
    /// it.
    async fn next_write(&mut self, now: Duration) -> Request {
        for _ in 0..20 {
            self.waits(now);
            let decision = self.rules.decide(now, &self.facts);
            decision.order.map(|order| self.obey(order));
            match decision.request {
                Some(Request::Read) => {
                    let answer = self.send(Request::Read).await;
                    self.rules.answered(now, answer);
                }
                Some(write) => return write,
                None => {}
            }
        }
        panic!("no write comes: {:?}", self.orders);
    }

    /// Set how long this leader waits for its standby at the time `now`. A
    /// leader that is alone waits for nothing.
    fn waits(&mut self, now: Duration) {
        if let Role::Leading {
            standby,
            waited,
            silent,
            solo,
            ..
        } = &mut self.facts.role
        {
            *silent = self.silent.map_or(Duration::ZERO, |since| now - since);
            if standby.is_some() || *solo == Solo::Alone {
                self.lost = None;
                *waited = Duration::ZERO;
            } else {
                *waited = now - *self.lost.get_or_insert(now);
            }
        }
    }

    async fn send(&self, request: Request) -> Answer {
        self.network.answer(self.store.send(request)).await
    }

    /// Do `order`. Return false when it changes nothing.
    fn obey(&mut self, order: Order) -> bool {
        match (&order, &mut self.facts.role) {
            (Order::Take, Role::NotLeading { takes, .. }) => {
                // The peer has nothing against it.
                *takes = true;
                return true;
            }
            (Order::Follow { leader }, Role::NotLeading { .. }) => {
                self.follows = Some(leader.clone());
                return false;
            }
            (Order::Lead { term }, Role::NotLeading { .. }) => {
                // The write of a new term holds the row `solo` too.
                let new = *term > self.facts.term;
                self.facts.term = *term;
                self.facts.role = Role::Leading {
                    standby: None,
                    near: false,
                    waited: Duration::ZERO,
                    silent: Duration::ZERO,
                    solo: if new { Solo::Alone } else { self.solo_row },
                    open: true,
                };
            }
            (Order::StepDown, Role::Leading { .. }) => {
                self.facts.role = Role::NotLeading {
                    row: StandbyRow::Absent,
                    hears_leader: false,
                    blank: false,
                    takes: false,
                };
            }
            (order, Role::Leading { solo, open, .. }) => match order {
                Order::WriteSolo if *solo == Solo::No => *solo = Solo::Row,
                Order::GoAlone if *solo == Solo::Row => *solo = Solo::Alone,
                Order::WaitForStandby if *solo == Solo::Alone => *solo = Solo::Row,
                Order::RemoveSolo if *solo == Solo::Row => *solo = Solo::No,
                Order::Close if *open => *open = false,
                Order::Open if !*open => *open = true,
                order => panic!("{order:?} in {:?}", self.facts),
            },
            (order, role) => panic!("{order:?} in {role:?}"),
        }
        self.orders.push(order);
        true
    }

    /// Check what holds after each order and after each write of the Lease,
    /// so at each point of a crash: while the stores of this server have the
    /// row `solo`, the Lease says that nobody can take its place.
    fn check(&self) {
        if self.solo() == Solo::No {
            return;
        }
        if let Some(lease) = self.network.api.lease() {
            let leader = &lease["spec"]["holderIdentity"];
            assert_eq!(*leader, self.name.as_str(), "{lease}");
            let in_sync = &lease["metadata"]["annotations"]["zoe.dev/in-sync"];
            assert_eq!(*in_sync, Json::Null, "{lease}");
        }
    }

    fn leads(&self) -> bool {
        matches!(self.facts.role, Role::Leading { .. })
    }

    fn solo(&self) -> Solo {
        match self.facts.role {
            Role::Leading { solo, .. } => solo,
            Role::NotLeading { .. } => Solo::No,
        }
    }

    /// Set the standby that confirms the commits of this leader.
    fn confirmed_by(&mut self, name: Option<&str>) {
        match &mut self.facts.role {
            Role::Leading { standby, .. } => *standby = name.map(str::to_owned),
            role => panic!("{role:?}"),
        }
    }

    /// Let the standby of this leader answer nothing from the time `since`
    /// on, or answer again.
    fn silent_since(&mut self, since: Option<Duration>) {
        self.silent = since;
    }

    /// Set whether the standby of this leader can be in sync in a moment.
    fn near(&mut self, is_near: bool) {
        match &mut self.facts.role {
            Role::Leading { near, .. } => *near = is_near,
            role => panic!("{role:?}"),
        }
    }

    /// Set whether a store of this server is empty beside the one of its
    /// peer.
    fn blank(&mut self, is_blank: bool) {
        match &mut self.facts.role {
            Role::NotLeading { blank, .. } => *blank = is_blank,
            role => panic!("{role:?}"),
        }
    }

    /// Set whether this standby hears its leader.
    fn hears(&mut self, hears: bool) {
        match &mut self.facts.role {
            Role::NotLeading { hears_leader, .. } => *hears_leader = hears,
            role => panic!("{role:?}"),
        }
    }

    /// Cut this server from the API server, or join them again.
    fn cut(&self, cut: bool) {
        self.network.cut.store(cut, Ordering::SeqCst);
    }

    fn take_orders(&mut self) -> Vec<Order> {
        std::mem::take(&mut self.orders)
    }
}
