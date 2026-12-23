//! `zoe admin`: the calls of the admin port of `zoe serve` (ADR 0062,
//! section 12). `zoe admin drain` puts a storage, or every storage, into
//! maintenance mode and waits until each one is quiet (F27). `zoe admin
//! resume` ends the mode. `zoe admin subscribe`, `acknowledge` and
//! `unsubscribe` act on a named consumer of the feed, and `zoe admin
//! consumers` lists every consumer of the outbox of a storage (ADR 0064,
//! section 5). `zoe admin clients` lists the registered connections of a
//! storage, and `zoe admin locks` the locks of its voted transactions
//! (ADR 0062, amendment of the clients and the lock table). `zoe admin
//! promote` makes a server with a peer lead (ADR 0075, section 6).
//!
//! The command sends `POST /admin/NAME`, or `GET /admin/NAME` for a read,
//! to the admin port, and prints the JSON object of the reply on stdout,
//! byte for byte as the server sent it. A drain waits for its reply
//! without a bound of time: the server bounds the drain. So does a
//! promotion. A reply other
//! than 200 ends the command with 1, and its message names the error of
//! the reply.
//!
//! The console script of the wheel has no admin calls: its extension is
//! built without the feature `serve`. There, the command fails with 1 and
//! names the `zoe` binary.

use std::time::Duration;

use clap::{Args, Subcommand};

#[cfg(feature = "serve")]
use zoe_client::admin::form_encode;
use zoe_core::Tid;

use super::Failure;
use super::feed::{admin_address, tid};
use super::serve::whole_seconds;

/// The options of `zoe admin`.
#[derive(Debug, Args)]
pub(super) struct AdminArgs {
    #[command(subcommand)]
    command: AdminCommand,
}

/// The calls of `zoe admin`.
#[derive(Debug, Subcommand)]
enum AdminCommand {
    /// Put a storage, or every storage, into maintenance mode: refuse new
    /// clients and new transactions, let each transaction whose first vote
    /// started finish, close each connection, and print the report when the
    /// storage is quiet.
    Drain(DrainArgs),
    /// End the maintenance mode of a storage, or of every storage.
    Resume(Target),
    /// Create a named consumer of the feed at the last published tid, or
    /// after --after, and print its position. A live consumer keeps its
    /// position; a dropped one becomes live again.
    Subscribe(SubscribeArgs),
    /// Move the position of a named consumer of the feed to --tid, and
    /// never back.
    Acknowledge(AcknowledgeArgs),
    /// Remove a named consumer of the feed.
    Unsubscribe(ConsumerTarget),
    /// List every consumer of the outbox of a storage: the named consumers
    /// of the feed and the consumers of each topic, with their positions.
    Consumers(StorageTarget),
    /// List the registered connections of a storage, each with its open
    /// transaction and the state of that transaction.
    Clients(StorageTarget),
    /// List the locks of the voted transactions of a storage, in oid
    /// order, each with its mode and its holder.
    Locks(StorageTarget),
    /// Make a standby lead, and print its new term and the last tid of each
    /// storage before that term. The leader ends its transactions and gives
    /// the lead away, so no commit is lost. A leader that does not answer
    /// makes the command fail, except with --leader-is-stopped. On one of two
    /// new servers, the command names the first leader.
    Promote(PromoteArgs),
}

/// The server and the storage of a call.
#[derive(Debug, Args)]
struct Target {
    /// The address of the admin port of the server, as HOST:PORT.
    #[arg(long, env = "ZOE_ADMIN", value_name = "HOST:PORT", value_parser = admin_address)]
    admin: String,

    /// The storage name. Without it, the call acts on every storage of the
    /// server.
    #[arg(long, env = "ZOE_STORAGE_NAME", value_name = "NAME")]
    storage_name: Option<String>,
}

/// The server and the storage of a call on one storage: a read, or a call
/// on the consumers.
#[derive(Debug, Args)]
struct StorageTarget {
    /// The address of the admin port of the server, as HOST:PORT.
    #[arg(long, env = "ZOE_ADMIN", value_name = "HOST:PORT", value_parser = admin_address)]
    admin: String,

    /// The storage name. The default is 1, the name of the store of zoe
    /// serve --path.
    #[arg(
        long,
        env = "ZOE_STORAGE_NAME",
        value_name = "NAME",
        default_value = "1"
    )]
    storage_name: String,
}

/// The server, the storage and the named consumer of the feed of a call.
#[derive(Debug, Args)]
struct ConsumerTarget {
    #[command(flatten)]
    storage: StorageTarget,

    /// The name of the consumer of the feed.
    #[arg(long, env = "ZOE_CONSUMER", value_name = "NAME")]
    consumer: String,
}

/// The options of `zoe admin subscribe`.
#[derive(Debug, Args)]
struct SubscribeArgs {
    #[command(flatten)]
    target: ConsumerTarget,

    /// The position of a new consumer, in ZODB form: the feed of the
    /// consumer starts after this tid. 0x00 gives every transaction that
    /// the store holds. The default is the last published tid.
    #[arg(long, env = "ZOE_AFTER", value_name = "TID", value_parser = tid)]
    after: Option<Tid>,
}

/// The options of `zoe admin acknowledge`.
#[derive(Debug, Args)]
struct AcknowledgeArgs {
    #[command(flatten)]
    target: ConsumerTarget,

    /// The tid of the last message that the consumer handled, in ZODB
    /// form.
    #[arg(long, env = "ZOE_TID", value_name = "TID", value_parser = tid)]
    tid: Tid,
}

/// The options of `zoe admin promote`.
#[derive(Debug, Args)]
struct PromoteArgs {
    /// The address of the admin port of the server that must lead, as
    /// HOST:PORT.
    #[arg(long, env = "ZOE_ADMIN", value_name = "HOST:PORT", value_parser = admin_address)]
    admin: String,

    /// Lead also when the leader does not answer. Look at the leader first:
    /// one that still runs can acknowledge commits alone, and those do not
    /// come over.
    #[arg(long)]
    leader_is_stopped: bool,
}

/// The options of `zoe admin drain`.
#[derive(Debug, Args)]
struct DrainArgs {
    #[command(flatten)]
    target: Target,

    /// The time that the transactions whose first vote started have to
    /// finish, in whole seconds, with the suffix s, m, h or d or none. Then
    /// they abort. The default is the shutdown timeout of the server.
    #[arg(long, env = "ZOE_TIMEOUT", value_name = "SECONDS", value_parser = whole_seconds)]
    timeout: Option<Duration>,
}

/// Return the path and the query of the call of `command`, and the
/// address of the admin port.
#[cfg(feature = "serve")]
fn target(command: &AdminCommand) -> (String, &str) {
    let (name, target, timeout) = match command {
        AdminCommand::Drain(args) => ("drain", &args.target, args.timeout),
        AdminCommand::Resume(target) => ("resume", target, None),
        AdminCommand::Subscribe(args) => {
            let after = args.after.map(|tid| ("from", tid.repr()));
            return consumer_call("subscribe", &args.target, after);
        }
        AdminCommand::Acknowledge(args) => {
            let tid = Some(("tid", args.tid.repr()));
            return consumer_call("acknowledge", &args.target, tid);
        }
        AdminCommand::Unsubscribe(target) => return consumer_call("unsubscribe", target, None),
        AdminCommand::Consumers(target) => return read("consumers", target),
        AdminCommand::Clients(target) => return read("clients", target),
        AdminCommand::Locks(target) => return read("locks", target),
        AdminCommand::Promote(args) => {
            let query = if args.leader_is_stopped {
                "?leader-is-stopped=yes"
            } else {
                ""
            };
            return (format!("/admin/promote{query}"), &args.admin);
        }
    };
    let mut parameters = Vec::new();
    if let Some(storage) = &target.storage_name {
        parameters.push(format!("storage={}", form_encode(storage)));
    }
    if let Some(timeout) = timeout {
        parameters.push(format!("timeout={}", timeout.as_secs()));
    }
    let mut path = format!("/admin/{name}");
    if !parameters.is_empty() {
        path.push('?');
        path.push_str(&parameters.join("&"));
    }
    (path, &target.admin)
}

/// Return the path and the query of the read `name` of the storage of
/// `target`, and the address of the admin port.
#[cfg(feature = "serve")]
fn read<'a>(name: &str, target: &'a StorageTarget) -> (String, &'a str) {
    let storage = form_encode(&target.storage_name);
    (format!("/admin/{name}?storage={storage}"), &target.admin)
}

/// Return the path and the query of the call `name` on the consumer of
/// `target`, with the parameter `more`, and the address of the admin port.
#[cfg(feature = "serve")]
fn consumer_call<'a>(
    name: &str,
    target: &'a ConsumerTarget,
    more: Option<(&str, String)>,
) -> (String, &'a str) {
    let mut path = format!(
        "/admin/{name}?storage={}&consumer={}",
        form_encode(&target.storage.storage_name),
        form_encode(&target.consumer)
    );
    if let Some((parameter, value)) = more {
        path.push_str(&format!("&{parameter}={value}"));
    }
    (path, &target.storage.admin)
}

/// Return the method of the call of `command`.
#[cfg(feature = "serve")]
fn method(command: &AdminCommand) -> &'static str {
    match command {
        AdminCommand::Consumers(_) | AdminCommand::Clients(_) | AdminCommand::Locks(_) => "GET",
        AdminCommand::Drain(_)
        | AdminCommand::Resume(_)
        | AdminCommand::Subscribe(_)
        | AdminCommand::Acknowledge(_)
        | AdminCommand::Unsubscribe(_)
        | AdminCommand::Promote(_) => "POST",
    }
}

/// Run the call and print its reply.
#[cfg(feature = "serve")]
pub(super) fn run(args: &AdminArgs, out: &mut dyn std::io::Write) -> Result<(), Failure> {
    let (path, admin) = target(&args.command);
    let body = client::call(admin, method(&args.command), &path)?;
    out.write_all(&body)?;
    Ok(())
}

/// Fail: this build has no admin calls.
#[cfg(not(feature = "serve"))]
pub(super) fn run(_args: &AdminArgs, _out: &mut dyn std::io::Write) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build has no admin calls; run the `zoe` binary".to_owned(),
    ))
}

#[cfg(feature = "serve")]
pub(super) mod client {
    use std::time::Duration;

    use serde_json::Value as Json;
    use zoe_client::admin::{self, Error, Request};

    use super::super::Failure;

    /// What a call of the admin port gives.
    pub(in crate::cli) enum Called {
        /// The body of a reply 200.
        Done(Vec<u8>),
        /// The status of another reply, and the message of its refusal.
        Refused(u16, String),
        /// The connect, the request or the reply failed.
        Failed(String),
    }

    /// Send `METHOD path` to the admin port `admin`. Return the body of a
    /// reply 200, or fail with the error of another reply.
    pub(super) fn call(admin: &str, method: &str, path: &str) -> Result<Vec<u8>, Failure> {
        // A drain replies when the storage is quiet.
        match send(admin, method, path, None) {
            Called::Done(body) => Ok(body),
            Called::Refused(_, message) | Called::Failed(message) => Err(Failure::Message(message)),
        }
    }

    /// Send `METHOD path` to the admin port `admin`, and return what the
    /// call gives. Each read of the reply waits at most `wait`, or without
    /// a bound for `None`.
    pub(in crate::cli) fn send(
        admin: &str,
        method: &str,
        path: &str,
        wait: Option<Duration>,
    ) -> Called {
        let fail = |why: &str| Called::Failed(format!("the admin port {admin}: {why}"));
        let request = Request {
            method,
            target: path,
            host: admin,
            wait,
        };
        match admin::call(admin, &request) {
            Ok((200, body)) => Called::Done(body),
            Ok((status, body)) => Called::Refused(status, refusal(status, &body)),
            Err(Error::Connect { .. }) => fail("the connect failed"),
            Err(Error::Send(error) | Error::ReadHead(error) | Error::ReadBody(error)) => {
                fail(&error.to_string())
            }
            Err(Error::Head(_)) => fail("the reply is not HTTP"),
            Err(Error::Body(why)) => fail(&why),
        }
    }

    /// Return the message of a refusal with `status`: its error and its
    /// message, from the JSON object of its body.
    fn refusal(status: u16, body: &[u8]) -> String {
        let object = match serde_json::from_slice::<Json>(body) {
            Ok(Json::Object(object)) => object,
            _ => {
                return format!(
                    "the server refused the call with {status}: {}",
                    String::from_utf8_lossy(body).trim_end()
                );
            }
        };
        let text = |key: &str| object.get(key).and_then(Json::as_str).unwrap_or_default();
        format!(
            "the server refused the call with {status} {}: {}",
            text("error"),
            text("message")
        )
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_refusal_gives_its_status_its_error_and_its_message() {
            assert_eq!(
                refusal(
                    404,
                    br#"{"error":"unknown_storage","message":"no storage"}"#
                ),
                "the server refused the call with 404 unknown_storage: no storage"
            );
            assert_eq!(
                refusal(404, b"not found\n"),
                "the server refused the call with 404: not found"
            );
        }
    }
}

#[cfg(all(test, feature = "serve"))]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Command {
        #[command(subcommand)]
        command: AdminCommand,
    }

    fn parsed(args: &[&str]) -> Result<(String, String), clap::Error> {
        let command =
            Command::try_parse_from(std::iter::once("admin").chain(args.iter().copied()))?;
        let (path, admin) = target(&command.command);
        Ok((path, admin.to_owned()))
    }

    #[test]
    fn a_promotion_names_no_storage_and_gives_the_word_of_the_person() {
        let promote = ["promote", "--admin", "host:1"];
        let (path, admin) = parsed(&promote).unwrap();
        assert_eq!(
            (path.as_str(), admin.as_str()),
            ("/admin/promote", "host:1")
        );
        let stopped = [&promote[..], &["--leader-is-stopped"]].concat();
        let (path, _) = parsed(&stopped).unwrap();
        assert_eq!(path, "/admin/promote?leader-is-stopped=yes");
        let storage = [&promote[..], &["--storage-name", "1"]].concat();
        assert!(parsed(&storage).is_err());
    }

    #[test]
    fn a_call_names_its_storage_and_its_timeout_in_the_query() {
        assert_eq!(
            parsed(&["drain", "--admin", "host:1"]).unwrap(),
            ("/admin/drain".to_owned(), "host:1".to_owned())
        );
        assert_eq!(
            parsed(&[
                "drain",
                "--admin",
                "host:1",
                "--storage-name",
                "a b",
                "--timeout",
                "2m"
            ])
            .unwrap()
            .0,
            "/admin/drain?storage=a%20b&timeout=120"
        );
        assert_eq!(
            parsed(&["resume", "--admin", "host:1", "--storage-name", "1"])
                .unwrap()
                .0,
            "/admin/resume?storage=1"
        );
        assert!(parsed(&["resume", "--admin", "host:1", "--timeout", "5"]).is_err());
        assert!(parsed(&["drain", "--admin", "host"]).is_err());
        assert!(parsed(&["drain", "--admin", "host:1", "--timeout", "soon"]).is_err());
    }

    #[test]
    fn a_call_on_a_consumer_names_its_storage_and_its_consumer() {
        let path = |args: &[&str]| parsed(args).map(|(path, _)| path);
        assert_eq!(
            path(&["subscribe", "--admin", "host:1", "--consumer", "a b"]).unwrap(),
            "/admin/subscribe?storage=1&consumer=a%20b"
        );
        assert_eq!(
            path(&[
                "subscribe",
                "--admin",
                "host:1",
                "--storage-name",
                "main",
                "--consumer",
                "mirror",
                "--after",
                "0x0f"
            ])
            .unwrap(),
            "/admin/subscribe?storage=main&consumer=mirror&from=0x0f"
        );
        assert_eq!(
            path(&[
                "acknowledge",
                "--admin",
                "host:1",
                "--consumer",
                "m",
                "--tid",
                "0x10"
            ])
            .unwrap(),
            "/admin/acknowledge?storage=1&consumer=m&tid=0x10"
        );
        assert_eq!(
            path(&["unsubscribe", "--admin", "host:1", "--consumer", "m"]).unwrap(),
            "/admin/unsubscribe?storage=1&consumer=m"
        );
        assert_eq!(
            path(&["consumers", "--admin", "host:1", "--storage-name", "2"]).unwrap(),
            "/admin/consumers?storage=2"
        );
        assert!(path(&["subscribe", "--admin", "host:1"]).is_err());
        assert!(path(&["acknowledge", "--admin", "host:1", "--consumer", "m"]).is_err());
        assert!(
            path(&[
                "subscribe",
                "--admin",
                "host:1",
                "--consumer",
                "m",
                "--after",
                "1"
            ])
            .is_err()
        );
        assert!(path(&["consumers", "--admin", "host:1", "--consumer", "m"]).is_err());
    }

    #[test]
    fn a_read_of_the_table_of_the_clients_names_one_storage() {
        for call in ["clients", "locks"] {
            assert_eq!(
                parsed(&[call, "--admin", "host:1"]).unwrap(),
                (format!("/admin/{call}?storage=1"), "host:1".to_owned())
            );
            assert_eq!(
                parsed(&[call, "--admin", "host:1", "--storage-name", "a b"])
                    .unwrap()
                    .0,
                format!("/admin/{call}?storage=a%20b")
            );
            let command = Command::try_parse_from(["admin", call, "--admin", "host:1"]).unwrap();
            assert_eq!(method(&command.command), "GET");
            assert!(parsed(&[call, "--admin", "host:1", "--timeout", "5"]).is_err());
            assert!(parsed(&[call, "--admin", "host:1", "--consumer", "m"]).is_err());
        }
    }
}
