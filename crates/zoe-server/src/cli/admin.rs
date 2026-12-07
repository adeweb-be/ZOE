//! `zoe admin`: the calls of the admin port of `zoe serve` (ADR 0062,
//! section 12). `zoe admin drain` puts a storage, or every storage, into
//! maintenance mode and waits until each one is quiet (F27). `zoe admin
//! resume` ends the mode.
//!
//! The command sends `POST /admin/NAME` to the admin port, and prints the
//! JSON object of the reply on stdout, byte for byte as the server sent
//! it. A drain waits for its reply without a bound of time: the server
//! bounds the drain. A reply other than 200 ends the command with 1, and
//! its message names the error of the reply.
//!
//! The console script of the wheel has no admin calls: its extension is
//! built without the feature `serve`. There, the command fails with 1 and
//! names the `zoe` binary.

use std::time::Duration;

use clap::{Args, Subcommand};

use super::Failure;
use super::feed::admin_address;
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
    /// clients and new transactions, let the voted transactions finish,
    /// close each connection, and print the report when the storage is
    /// quiet.
    Drain(DrainArgs),
    /// End the maintenance mode of a storage, or of every storage.
    Resume(Target),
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

/// The options of `zoe admin drain`.
#[derive(Debug, Args)]
struct DrainArgs {
    #[command(flatten)]
    target: Target,

    /// The time that the voted transactions have to finish, in whole
    /// seconds, with the suffix s, m, h or d or none. Then they abort. The
    /// default is the shutdown timeout of the server.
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
    };
    let mut parameters = Vec::new();
    if let Some(storage) = &target.storage_name {
        parameters.push(format!("storage={}", super::feed::client::encode(storage)));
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

/// Run the call and print its reply.
#[cfg(feature = "serve")]
pub(super) fn run(args: &AdminArgs, out: &mut dyn std::io::Write) -> Result<(), Failure> {
    let (path, admin) = target(&args.command);
    let body = client::post(admin, &path)?;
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
mod client {
    use std::io::{Read, Write};

    use serde_json::Value as Json;

    use super::super::Failure;
    use super::super::feed::client::open;

    /// Send `POST path` to the admin port `admin`. Return the body of a
    /// reply 200, or fail with the error of another reply.
    pub(super) fn post(admin: &str, path: &str) -> Result<Vec<u8>, Failure> {
        let fail = |why: &str| Failure::Message(format!("the admin port {admin}: {why}"));
        let mut stream = open(admin).ok_or_else(|| fail("the connect failed"))?;
        // A drain replies when the storage is quiet.
        stream
            .set_read_timeout(None)
            .map_err(|error| fail(&error.to_string()))?;
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {admin}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(request.as_bytes())
            .map_err(|error| fail(&error.to_string()))?;
        let mut reply = Vec::new();
        stream
            .read_to_end(&mut reply)
            .map_err(|error| fail(&error.to_string()))?;
        let (status, body) = parse(&reply).ok_or_else(|| fail("the reply is not HTTP"))?;
        if status == 200 {
            return Ok(body.to_vec());
        }
        Err(Failure::Message(refusal(status, body)))
    }

    /// Return the status and the body of the HTTP reply `reply`.
    fn parse(reply: &[u8]) -> Option<(u16, &[u8])> {
        let end = reply.windows(4).position(|window| window == b"\r\n\r\n")?;
        let head = std::str::from_utf8(&reply[..end]).ok()?;
        let status = head.split(' ').nth(1)?.parse().ok()?;
        Some((status, &reply[end + 4..]))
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
        fn a_reply_gives_its_status_and_its_body() {
            let reply = b"HTTP/1.1 409 Conflict\r\nContent-Length: 2\r\n\r\n{}";
            assert_eq!(parse(reply), Some((409, &b"{}"[..])));
            assert_eq!(parse(b"HTTP/1.1 200 OK\r\n"), None);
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
}
