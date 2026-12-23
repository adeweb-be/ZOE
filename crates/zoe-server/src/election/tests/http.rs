//! The client of the Lease alone: the objects that it writes, and the
//! result of each kind of answer.

use std::collections::HashMap;

use super::api_server::Mode;
use super::*;
use crate::election::{Failure, Record};

/// The client of a pod, and what it needs.
struct Client {
    api: Arc<ApiServer>,
    network: Arc<Network>,
    store: Api,
    root: Fresh,
}

impl Client {
    /// Return the client of the pod `zoe-0`, at the wall clock `now`, for
    /// the test `name`.
    fn new(name: &str, now: SystemTime) -> Self {
        let root = fresh_dir(name);
        account(&root, Identity::shared(), "token-1");
        let api = ApiServer::new(Identity::shared(), "token-1");
        let network = Arc::new(Network {
            api: Arc::clone(&api),
            clock: Clock::new(),
            cut: AtomicBool::new(false),
        });
        let wall = Arc::new(Wall(Mutex::new(now)));
        Self {
            store: Api::new(place(&root, "zoe-0"), network.clone(), wall),
            api,
            network,
            root,
        }
    }

    async fn send(&self, request: Request) -> Answer {
        self.network.answer(self.store.send(request)).await
    }
}

fn record(leader: &str, term: u64, in_sync: Option<&str>) -> Record {
    Record {
        leader: leader.to_owned(),
        term,
        in_sync: in_sync.map(str::to_owned),
    }
}

/// The time 2001-09-09T01:46:40.000123Z.
fn known_time() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::new(1_000_000_000, 123_456)
}

#[tokio::test]
async fn a_lease_holds_the_leader_the_term_and_the_standby() {
    let client = Client::new("fields", known_time());
    assert_eq!(client.send(Request::Read).await, Ok(None));

    let first = record("zoe-0", 1, None);
    let created = client.send(Request::Create(first.clone())).await;
    let created = created.unwrap().unwrap();
    assert_eq!(created.record, first);
    assert_eq!(created.duration, Duration::from_secs(5));
    let object = client.api.lease().unwrap();
    let time = "2001-09-09T01:46:40.000123Z";
    let spec = serde_json::json!({
        "holderIdentity": "zoe-0",
        "leaseDurationSeconds": 5,
        "leaseTransitions": 0,
        "acquireTime": time,
        "renewTime": time,
    });
    assert_eq!(object["spec"], spec);
    let annotations = serde_json::json!({ "zoe.dev/term": "1" });
    assert_eq!(object["metadata"]["annotations"], annotations);
    assert_eq!(client.send(Request::Read).await, Ok(Some(created.clone())));

    // A term takes 8 bytes, more than a number of JSON keeps everywhere.
    let second = record("zoe-0", u64::MAX, Some("zoe-1"));
    let replaced = client.send(Request::Replace(created, second.clone())).await;
    assert_eq!(replaced.unwrap().unwrap().record, second);
    let object = client.api.lease().unwrap();
    assert_eq!(object["spec"]["leaseTransitions"], 0);
    assert_eq!(
        object["metadata"]["annotations"]["zoe.dev/in-sync"],
        "zoe-1"
    );
}

#[tokio::test]
async fn a_write_keeps_what_another_program_added() {
    let client = Client::new("keeps", known_time());
    let created = client.send(Request::Create(record("zoe-0", 1, None))).await;
    created.unwrap();
    client.api.edit(|lease| {
        lease["metadata"]["labels"]["team"] = "one".into();
        lease["metadata"]["annotations"]["example.org/note"] = "two".into();
        lease["spec"]["leaseTransitions"] = 7.into();
    });
    let lease = client.send(Request::Read).await.unwrap().unwrap();
    let next = record("zoe-1", 2, None);
    client.send(Request::Replace(lease, next)).await.unwrap();
    let object = client.api.lease().unwrap();
    assert_eq!(object["metadata"]["labels"]["team"], "one");
    let annotations = &object["metadata"]["annotations"];
    assert_eq!(annotations["example.org/note"], "two");
    // Another leader is one more transition.
    assert_eq!(object["spec"]["leaseTransitions"], 8);
}

#[tokio::test]
async fn a_write_that_does_not_name_the_last_version_is_a_conflict() {
    let client = Client::new("conflict", known_time());
    let first = Request::Create(record("zoe-0", 1, None));
    let created = client.send(first.clone()).await.unwrap().unwrap();
    assert_eq!(client.send(first).await, Err(Failure::Conflict));

    let renew = Request::Replace(created, record("zoe-0", 1, None));
    client.send(renew.clone()).await.unwrap();
    assert_eq!(client.send(renew).await, Err(Failure::Conflict));

    // A write does not bring back a Lease that a person deleted.
    let last = client.send(Request::Read).await.unwrap().unwrap();
    client.api.delete();
    let renew = Request::Replace(last, record("zoe-0", 1, None));
    assert_eq!(client.send(renew).await, Err(Failure::Conflict));
    assert_eq!(client.api.lease(), None);
}

/// Tell if `answer` says that the request did nothing.
fn not_done(answer: &Answer) -> bool {
    matches!(answer, Err(Failure::NotDone(_)))
}

/// Tell if `answer` says that the outcome is not known.
fn unknown(answer: &Answer) -> bool {
    matches!(answer, Err(Failure::Unknown(_)))
}

#[tokio::test]
async fn a_failure_says_if_the_write_can_be_done() {
    let client = Client::new("failures", known_time());
    let write = Request::Create(record("zoe-0", 1, None));
    for (mode, may_be_done) in [
        (Mode::Away, false),
        (Mode::Deaf, false),
        (Mode::Silent, true),
        (Mode::Fails(500), true),
        (Mode::Fails(504), true),
        (Mode::Fails(403), false),
        (Mode::Fails(429), false),
        (Mode::Page(404), false),
        (Mode::Page(302), false),
        // The answer of a write that was done, but not a Lease.
        (Mode::Page(200), true),
        (Mode::Large(2 << 20), true),
    ] {
        client.api.set_mode(mode);
        let answer = client.send(write.clone()).await;
        let expected = if may_be_done { unknown } else { not_done };
        assert!(expected(&answer), "{mode:?}: {answer:?}");
        // The 404 of a page is not a missing Lease.
        let answer = client.send(Request::Read).await;
        assert!(answer.is_err(), "{mode:?}: {answer:?}");
    }
    client.api.set_mode(Mode::Up);
    assert_eq!(client.send(Request::Read).await, Ok(None));
}

#[tokio::test]
async fn a_failure_tells_its_reason_and_not_the_token() {
    let client = Client::new("reason", known_time());
    client.api.set_mode(Mode::Fails(403));
    let error = client.send(Request::Read).await.unwrap_err().to_string();
    let reason = "the API server answered 403 Forbidden: the test gives InternalError";
    assert_eq!(error, reason);
    client.api.set_mode(Mode::Silent);
    let error = client.send(Request::Read).await.unwrap_err().to_string();
    let reason = "no answer of 10.96.0.1:443 within 2 seconds; the outcome is not known";
    assert_eq!(error, reason);
    let conflict = "another write of the Lease came first";
    assert_eq!(Failure::Conflict.to_string(), conflict);
    // A token that no header can hold.
    account(&client.root, Identity::shared(), "token\u{1}");
    let error = client.send(Request::Read).await.unwrap_err().to_string();
    assert!(!error.contains("token\u{1}"), "{error}");
}

#[tokio::test]
async fn each_request_reads_the_token_again() {
    let client = Client::new("token", known_time());
    client.api.set_token("token-2");
    let answer = client.send(Request::Read).await;
    assert!(not_done(&answer), "{answer:?}");
    account(&client.root, Identity::shared(), "token-2");
    assert_eq!(client.send(Request::Read).await, Ok(None));
}

#[tokio::test]
async fn an_api_server_that_the_ca_did_not_sign_gets_no_token() {
    let client = Client::new("ca", known_time());
    account(&client.root, &Identity::new(), "token-1");
    let answer = client.send(Request::Read).await;
    assert!(not_done(&answer), "{answer:?}");
}

#[tokio::test]
async fn a_lease_that_misses_a_field_does_not_read() {
    let client = Client::new("invalid", known_time());
    let created = client.send(Request::Create(record("zoe-0", 1, None))).await;
    created.unwrap();
    let good = client.api.lease().unwrap();
    for (pointer, value) in [
        ("/spec/holderIdentity", Json::Null),
        ("/spec/holderIdentity", "".into()),
        ("/spec/leaseDurationSeconds", 0.into()),
        ("/metadata/annotations/zoe.dev~1term", Json::Null),
        ("/metadata/annotations/zoe.dev~1term", "0".into()),
        ("/metadata/annotations/zoe.dev~1term", "-1".into()),
        ("/metadata/annotations", Json::Null),
    ] {
        client.api.edit(|lease| {
            *lease = good.clone();
            *lease.pointer_mut(pointer).unwrap() = value.clone();
        });
        let answer = client.send(Request::Read).await;
        assert!(not_done(&answer), "{pointer} {value}: {answer:?}");
    }
}

#[test]
fn the_place_of_a_pod_comes_from_its_variables_and_its_files() {
    let root = fresh_dir("place");
    let variables = HashMap::from([
        ("KUBERNETES_SERVICE_HOST", "10.96.0.1"),
        ("KUBERNETES_SERVICE_PORT", "443"),
        ("POD_NAME", "site-zoe-1"),
    ]);
    let of_pod = |variables: &HashMap<&str, &str>| {
        Place::of_pod(|name| variables.get(name).map(|v| (*v).to_owned()), &root)
    };
    let error = of_pod(&variables).unwrap_err();
    assert!(error.contains("serviceaccount/namespace"), "{error}");
    account(&root, Identity::shared(), "token-1");
    assert_eq!(of_pod(&variables).unwrap().pod, "site-zoe-1");
    for name in variables.keys() {
        let mut fewer = variables.clone();
        fewer.remove(name);
        assert_eq!(of_pod(&fewer).unwrap_err(), format!("{name} is not set"));
    }
    for (name, value) in [
        ("KUBERNETES_SERVICE_PORT", "https"),
        ("POD_NAME", "zoe"),
        ("POD_NAME", "-0"),
        ("POD_NAME", "zoe-7d9f"),
    ] {
        let mut wrong = variables.clone();
        wrong.insert(name, value);
        assert!(of_pod(&wrong).unwrap_err().contains(name), "{value}");
    }
}

#[test]
fn the_address_of_the_peer_names_the_other_pod() {
    let root = fresh_dir("other");
    account(&root, Identity::shared(), "token-1");
    let place = place(&root, "site-zoe-1");
    for address in ["site-zoe-0.site-zoe:8103", "site-zoe-0:8103"] {
        assert_eq!(place.other(address).unwrap(), "site-zoe-0", "{address}");
    }
    // Its own name, the Service, another StatefulSet and an address.
    for address in [
        "site-zoe-1.site-zoe:8103",
        "site-zoe:8103",
        "zoe-0.zoe:8103",
        "10.0.0.7:8103",
    ] {
        let error = place.other(address).unwrap_err();
        assert!(error.contains("--peer"), "{address}: {error}");
    }
}
