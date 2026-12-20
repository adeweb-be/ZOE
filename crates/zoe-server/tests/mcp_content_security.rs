//! Acceptance test of the security of the content tools of the MCP server
//! (F20, ADR 0074, sections 1 to 8 and 13).
//!
//! The site of `mcp_content/site.rs` holds private, published, local-role,
//! blocked, opaque and inactive entries, and the stub provider embeds
//! their texts. `zoe serve` runs in the process with the MCP listener of
//! the principal Anonymous with the history flag. The sessions:
//!
//! - over streamable HTTP, on the listener: Anonymous;
//! - over the stdio of `zoe mcp --server`: Anonymous, the ops role (its
//!   content tools run as Anonymous), the tokens of a member, the tokens
//!   of a member that sees inactive content, and Anonymous without the
//!   history flag.
//!
//! A session never gets a passage, a path, a title, a child, a count or a
//! score of an entry that its principal does not see, from any tool, in any
//! mode, at the last published tid and with `as_of`. A path whose row the
//! principal does not see gives the same error as a path with no row. The
//! tokens of a member give what they allow: the local role, not the
//! block; the inactive entry only with the flag.
//!
//! A tid before the last published tid needs the history flag. After a
//! commit that withdraws Anonymous from an entry, a call as of the tid
//! before it does not give that entry, in each tool and as the seed of
//! `similar`: the check at the last published tid drops it. An operation in
//! the indexing queue of the catalog, or in its failed operations, hides
//! the rows at or below its path.
//!
//! `zoe_mcp_denied_total` of the listener counts an ops tool in a session
//! with a principal, a filter outside the list, and a path of
//! `get_document` or a seed of `similar` whose row exists and that the
//! principal does not see.

mod common;
#[path = "mcp_content/site.rs"]
mod site;
// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use zoe_server::serve::{Principal, ServeOptions, Server, StorageOptions};

use common::{fresh_dir, spawn_lock};
use site::{
    Agent, ENTRIES, MARKERS, MEMBER, WAIT, commit, entry, holds_key, paths, prepare, runtime,
    sample, settle, stub, writer,
};
use watch::watchdog;

/// A path with no row.
const MISSING: &str = "/site/nothing-here";

/// The modes of `search`, and the default.
const MODES: [Option<&str>; 4] = [None, Some("bm25"), Some("vector"), Some("hybrid")];

/// The queries of the sweep: the common word, the marker of each
/// restricted entry, and words that only the hidden texts hold.
const QUERIES: [&str; 8] = [
    "budget",
    "hush",
    "lent",
    "walled",
    "murky",
    "stale",
    "secret budget",
    "hush plan shared",
];

/// The folders of the sweep of `list_children`.
const FOLDERS: [&str; 4] = ["/site", "/site/open-box", "/site/lent-box", MISSING];

/// A principal of the sweep: its tokens, its inactive flag, and the paths
/// that it no longer sees after the changes of the test.
struct Seer<'a> {
    tokens: &'a str,
    inactive: bool,
    gone: &'a [&'a str],
}

impl Seer<'_> {
    /// Tell if the principal sees the entry at `path`.
    fn sees(&self, path: &str) -> bool {
        ENTRIES
            .iter()
            .any(|e| e.path == path && e.seen_by(self.tokens, self.inactive))
            && !self
                .gone
                .iter()
                .any(|g| path == *g || path.starts_with(&format!("{g}/")))
    }

    /// The paths that the principal sees.
    fn visible(&self) -> BTreeSet<String> {
        ENTRIES
            .iter()
            .filter(|e| self.sees(e.path))
            .map(|e| e.path.to_owned())
            .collect()
    }

    /// The markers that no entry the principal sees holds in its path.
    fn hidden_markers(&self) -> Vec<&'static str> {
        MARKERS
            .into_iter()
            .filter(|m| !self.visible().iter().any(|p| p.contains(m)))
            .collect()
    }

    /// Check that `value`, the answer of `what`, holds no marker that the
    /// principal must not get and no score. `asked`, a path that the call
    /// names, does not count.
    fn check(&self, what: &str, value: &Json, asked: Option<&str>) {
        let mut text = value.to_string().to_lowercase();
        if let Some(asked) = asked {
            text = text.replace(asked, "");
        }
        for marker in self.hidden_markers() {
            assert!(!text.contains(marker), "{what}: {marker} in {value}");
        }
        assert!(!holds_key(value, "score"), "{what}: a score in {value}");
    }
}

/// Run every tool as `seer` through `agent`, at the last published tid or
/// as of `as_of`, and check each answer. Return the calls whose path names
/// a row that exists and that the principal does not see.
fn sweep(agent: &Agent, seer: &Seer<'_>, as_of: Option<&str>) -> u64 {
    let visible = seer.visible();
    let with_as_of = |mut arguments: Json| {
        if let Some(tid) = as_of {
            arguments["as_of"] = json!(tid);
        }
        arguments
    };
    for query in QUERIES {
        for mode in MODES {
            let mut arguments = with_as_of(json!({"query": query, "k": 50}));
            if let Some(mode) = mode {
                arguments["mode"] = json!(mode);
            }
            let what = format!("search {arguments}");
            let found = agent.ok("search", arguments.clone());
            seer.check(&what, &found, None);
            let got: BTreeSet<String> = paths(&found, "results").into_iter().collect();
            assert!(
                got.is_subset(&visible),
                "{what}: {got:?} not in {visible:?}"
            );
            match as_of {
                Some(_) => assert_eq!(found["count"], Json::Null, "{what}: {found}"),
                None => {
                    let count = found["count"].as_u64().unwrap();
                    assert!(count <= visible.len() as u64, "{what}: {found}");
                }
            }
        }
    }
    for filters in [
        json!({"path": "/site/lent-box"}),
        json!({"portal_type": "Folder"}),
        json!({"review_state": ["private", "published"]}),
        json!({"Subject": "budget"}),
    ] {
        let arguments = with_as_of(json!({"query": "budget", "mode": "bm25", "filters": filters}));
        let what = format!("search {arguments}");
        let found = agent.ok("search", arguments);
        seer.check(&what, &found, None);
        let got: BTreeSet<String> = paths(&found, "results").into_iter().collect();
        assert!(got.is_subset(&visible), "{what}: {got:?}");
    }

    let missing_document = agent.error("get_document", with_as_of(json!({"path": MISSING})));
    let missing_similar = agent.error("similar", with_as_of(json!({"path": MISSING})));
    let same = |error: &str, path: &str, missing: &str| {
        assert_eq!(
            error.replace(path, "PATH"),
            missing.replace(MISSING, "PATH"),
            "{path}"
        );
    };
    let mut denied = 0;
    for e in ENTRIES {
        let arguments = with_as_of(json!({"path": e.path}));
        let what = format!("get_document {arguments}");
        let (failed, value) = agent.call("get_document", arguments.clone());
        if seer.sees(e.path) {
            assert!(!failed, "{what}: {value}");
            assert_eq!(value["path"], json!(e.path), "{what}: {value}");
            seer.check(&what, &value, None);
        } else {
            assert!(failed, "{what}: {value}");
            same(value.as_str().unwrap(), e.path, &missing_document);
            denied += 1;
        }
        let what = format!("similar {arguments}");
        let (failed, value) = agent.call("similar", with_as_of(json!({"path": e.path, "k": 50})));
        if seer.sees(e.path) {
            assert!(!failed, "{what}: {value}");
            seer.check(&what, &value, None);
            let got: BTreeSet<String> = paths(&value, "results").into_iter().collect();
            assert!(got.is_subset(&visible), "{what}: {got:?}");
            assert!(!got.contains(e.path), "{what}: the seed in {got:?}");
            assert_eq!(value["mode"], json!("vector"), "{what}: {value}");
        } else {
            assert!(failed, "{what}: {value}");
            same(value.as_str().unwrap(), e.path, &missing_similar);
            denied += 1;
        }
    }

    for folder in FOLDERS {
        let arguments = with_as_of(json!({"path": folder, "k": 100}));
        let what = format!("list_children {arguments}");
        let listed = agent.ok("list_children", arguments);
        seer.check(&what, &listed, Some(folder));
        let got: Vec<String> = paths(&listed, "children");
        let expected: BTreeSet<String> = ENTRIES
            .iter()
            .filter(|e| e.parent() == folder && seer.sees(e.path))
            .map(|e| e.path.to_owned())
            .collect();
        assert_eq!(
            got.iter().cloned().collect::<BTreeSet<_>>(),
            expected,
            "{what}: {listed}"
        );
        match as_of {
            Some(_) => assert_eq!(listed["count"], Json::Null, "{what}: {listed}"),
            None => assert_eq!(listed["count"], json!(expected.len()), "{what}: {listed}"),
        }
    }
    denied
}

/// The paths of a search in the mode `bm25` for `query`.
fn found(agent: &Agent, query: &str) -> BTreeSet<String> {
    let found = agent.ok("search", json!({"query": query, "mode": "bm25", "k": 50}));
    paths(&found, "results").into_iter().collect()
}

/// The last published tid, as a search gives it.
fn tid_of(agent: &Agent) -> String {
    let found = agent.ok("search", json!({"query": "budget", "mode": "bm25"}));
    found["tid"].as_str().unwrap().to_owned()
}

/// Wait until a search for `query` gives `expected`.
fn wait_for(agent: &Agent, query: &str, expected: &BTreeSet<String>) {
    let deadline = Instant::now() + WAIT;
    while found(agent, query) != *expected {
        assert!(
            Instant::now() < deadline,
            "{query}: {:?}, not {expected:?}",
            found(agent, query)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn set(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().map(|p| (*p).to_owned()).collect()
}

/// The count of `reason` in `zoe_mcp_denied_total` of the storage `1`.
fn denied(admin: SocketAddr, reason: &str) -> u64 {
    sample(
        admin,
        "zoe_mcp_denied_total",
        &format!("storage=\"1\",reason=\"{reason}\""),
    )
}

/// The key of an operation of the indexing queue.
fn queue_key(n: u32) -> Vec<u8> {
    let mut key = 1_700_000_000_000_000u64.to_be_bytes().to_vec();
    key.extend([7; 8]);
    key.extend(n.to_be_bytes());
    key
}

/// The value of an operation of the indexing queue on `path`.
fn operation(path: &str) -> Vec<u8> {
    json!({"idxs": [], "metadata": false, "op": "reindex", "path": path})
        .to_string()
        .into_bytes()
}

#[test]
fn an_agent_gets_only_what_its_principal_may_see() {
    let _watch = watchdog();
    let dir = fresh_dir("security");
    let path = dir.join("store");
    let mut site = prepare(&path);
    let catalog = site.catalog();
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let options = ServeOptions::with_storages([StorageOptions::new("1", &path).embedding(stub())])
        .admin_listen(local)
        .mcp_listen(local)
        .mcp_principal(Principal::parse("Anonymous", false, true).unwrap());
    let server = {
        let _spawn = spawn_lock();
        Server::start(options).unwrap()
    };
    let admin = server.admin_addr().unwrap();
    let zeo = server.addr().to_string();
    let rt = runtime();

    // A session with a principal: the four content tools, no ops tool, no
    // prompt and no resource.
    let http = Agent::http(&rt, server.mcp_addr().unwrap());
    // The listener has the answer cache by default (ADR 0074).
    assert_eq!(
        http.tool_names(),
        [
            "answer_lookup",
            "answer_store",
            "get_document",
            "list_children",
            "search",
            "similar"
        ]
    );
    let capabilities = http.info().capabilities;
    assert!(capabilities.prompts.is_none(), "{capabilities:?}");
    assert!(capabilities.resources.is_none(), "{capabilities:?}");
    let first = settle(&http, None);
    // A commit that changes no entry, so that `first` is before the last
    // published tid.
    let mut zeo_writer = writer(server.addr());
    commit(
        &mut zeo_writer,
        &[],
        &[("zoe.test", b"mark".to_vec(), b"1".to_vec())],
    );
    let deadline = Instant::now() + WAIT;
    while tid_of(&http) == first {
        assert!(Instant::now() < deadline, "the tid did not move");
        std::thread::sleep(Duration::from_millis(50));
    }

    let anonymous = Seer {
        tokens: "Anonymous",
        inactive: false,
        gone: &[],
    };
    let member = Seer {
        tokens: MEMBER,
        inactive: false,
        gone: &[],
    };
    let member_inactive = Seer {
        tokens: MEMBER,
        inactive: true,
        gone: &[],
    };

    // Anonymous over HTTP, at the last tid and as of it. The counts of the
    // denials of the listener follow.
    let before = ["ops_tool", "filter", "not_visible"].map(|r| denied(admin, r));
    let mut not_visible = sweep(&http, &anonymous, None);
    not_visible += sweep(&http, &anonymous, Some(&first));
    assert_eq!(
        found(&http, "budget"),
        set(&[
            "/site/open-box",
            "/site/open-box/alpha-child",
            "/site/open-box/open-child",
            "/site/open-note",
        ])
    );
    let error = http
        .try_call("object_get", json!({"path": "/site/hush-note"}))
        .expect_err("an ops tool in a session with a principal");
    assert_eq!(error.code.0, -32602, "{error:?}");
    for filters in [
        json!({"allowedRolesAndUsers": ["Manager"]}),
        json!({"effectiveRange": 0}),
        json!({"Creator": "admin"}),
    ] {
        let text = http.error("search", json!({"query": "budget", "filters": filters}));
        assert!(!text.contains("hush"), "{text}");
    }
    assert_eq!(denied(admin, "ops_tool") - before[0], 1);
    assert_eq!(denied(admin, "filter") - before[1], 3);
    assert_eq!(denied(admin, "not_visible") - before[2], not_visible);

    // The same sessions over the stdio of `zoe mcp --server`.
    let stdio = Agent::stdio(&rt, &["--server", &zeo, "--principal", "Anonymous"]);
    assert_eq!(
        stdio.tool_names(),
        ["get_document", "list_children", "search", "similar"]
    );
    sweep(&stdio, &anonymous, None);
    let ops = Agent::stdio(&rt, &["--server", &zeo]);
    let names = ops.tool_names();
    assert!(names.iter().any(|n| n == "object_get"), "{names:?}");
    assert!(names.iter().any(|n| n == "search"), "{names:?}");
    sweep(&ops, &anonymous, None);

    // A member: the local role, not the block, and the inactive entry only
    // with the flag.
    let lent = Agent::stdio(&rt, &["--server", &zeo, "--principal", MEMBER]);
    sweep(&lent, &member, None);
    assert_eq!(
        found(&lent, "lent"),
        set(&["/site/lent-box", "/site/lent-box/lent-note"])
    );
    assert_eq!(
        found(&lent, "walled"),
        BTreeSet::new(),
        "the block hides the local role"
    );
    assert_eq!(found(&lent, "stale"), BTreeSet::new());
    let listed = lent.ok("list_children", json!({"path": "/site/lent-box"}));
    assert_eq!(paths(&listed, "children"), ["/site/lent-box/lent-note"]);
    let late = Agent::stdio(
        &rt,
        &[
            "--server",
            &zeo,
            "--principal",
            MEMBER,
            "--principal-inactive",
        ],
    );
    sweep(&late, &member_inactive, None);
    assert_eq!(found(&late, "stale"), set(&["/site/stale-note"]));

    // A commit withdraws Anonymous from `open-note`. As of the tid before
    // it, no tool gives it: the check at the last tid drops it.
    let open_note = entry("/site/open-note");
    let records = site.retract(open_note);
    commit(&mut zeo_writer, &records, &[]);
    let retracted = set(&[
        "/site/open-box",
        "/site/open-box/alpha-child",
        "/site/open-box/open-child",
    ]);
    wait_for(&http, "budget", &retracted);
    let gone = Seer {
        tokens: "Anonymous",
        inactive: false,
        gone: &["/site/open-note"],
    };
    sweep(&http, &gone, None);
    sweep(&http, &gone, Some(&first));
    let old = http.ok(
        "search",
        json!({"query": "open", "mode": "bm25", "as_of": first, "k": 50}),
    );
    assert!(
        paths(&old, "results").contains(&"/site/open-box".to_owned()),
        "{old}"
    );
    assert!(old.get("pending").is_none(), "{old}");
    assert_eq!(
        http.error(
            "get_document",
            json!({"path": "/site/open-note", "as_of": first})
        ),
        "no document at /site/open-note"
    );
    let error = http.error(
        "similar",
        json!({"path": "/site/open-note", "as_of": first}),
    );
    assert_eq!(error, "no document at /site/open-note");

    // Without the history flag, a tid before the last one is a tool error.
    let now = Agent::stdio(&rt, &["--server", &zeo, "--principal", "Anonymous"]);
    for (tool, arguments) in [
        ("search", json!({"query": "budget", "as_of": first})),
        (
            "get_document",
            json!({"path": "/site/open-box", "as_of": first}),
        ),
        ("list_children", json!({"path": "/site", "as_of": first})),
        ("similar", json!({"path": "/site/open-box", "as_of": first})),
    ] {
        let text = now.error(tool, arguments);
        assert!(!text.contains("open-note"), "{tool}: {text}");
    }
    sweep(&now, &gone, None);

    // An operation in the indexing queue hides its path and the paths
    // below it; so does a failed operation.
    let queue = format!("zoe.plone.indexing:{catalog:016x}");
    let failed = format!("zoe.plone.indexing.failed:{catalog:016x}");
    commit(
        &mut zeo_writer,
        &[],
        &[
            (&queue, queue_key(1), operation("/site/open-box")),
            (&failed, queue_key(2), operation("/site/lent-box/lent-note")),
        ],
    );
    wait_for(&http, "budget", &BTreeSet::new());
    let queued = Seer {
        tokens: "Anonymous",
        inactive: false,
        gone: &["/site/open-note", "/site/open-box"],
    };
    sweep(&http, &queued, None);
    for path in ["/site/open-box", "/site/open-box/open-child"] {
        assert_eq!(
            http.error("get_document", json!({"path": path})),
            format!("no document at {path}")
        );
    }
    let listed = http.ok("list_children", json!({"path": "/site/open-box"}));
    assert_eq!(listed["children"], json!([]), "{listed}");
    assert_eq!(listed["count"], json!(0), "{listed}");
    let member_queued = Seer {
        tokens: MEMBER,
        inactive: false,
        gone: &[
            "/site/open-note",
            "/site/open-box",
            "/site/lent-box/lent-note",
        ],
    };
    sweep(&lent, &member_queued, None);
    assert_eq!(found(&lent, "lent"), set(&["/site/lent-box"]));

    drop((http, stdio, ops, lent, late, now));
    server.stop();
}
