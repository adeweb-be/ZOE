//! `zoe mcp`: serve the read-only ops tools of a store to an agent, over
//! MCP on stdin and stdout.
//!
//! With `--path`, the command opens the store for reads only, with the
//! lock of the store. With `--server`, it reads a storage of a running
//! server through a connection that registers read-only. It runs as the
//! ops principal of the local operator, and offers no tool that writes.
//! stdout carries only MCP messages, so the command writes no report. It
//! ends with 0 when the client closes stdin, also before the `initialize`
//! request. A first connection to the server that fails ends it with 1.
//!
//! The session against a server also gives the content tools of the
//! catalog of the storage, through a second connection (ADR 0074). With
//! `--principal`, the session gets only the content tools, as that
//! principal. Without it, it gets the ops tools and the content tools as
//! Anonymous.
//!
//! With `--admin`, the session against a server also gives the resource
//! `zoe://tail/NAME`: the newest lines of the feed of the admin port of
//! the server, which a thread follows (`tail`). On a store folder there is
//! no tail.
//!
//! The console script of the wheel has no MCP server: its extension is
//! built without the feature `serve` and never links rmcp. There, the
//! command fails with 1 and names the `zoe` binary.

use std::path::PathBuf;

use clap::Args;

use super::{Boolish, Failure, KeyArgs};

/// The options of `zoe mcp`.
#[derive(Debug, Args)]
pub(super) struct McpArgs {
    /// The directory of the store. The command opens it for reads only.
    /// Give --path or --server, and not both. The twins count: with
    /// ZOE_PATH set, --server is a usage error.
    #[arg(
        long,
        env = "ZOE_PATH",
        value_name = "STORE",
        required_unless_present = "server",
        conflicts_with = "server"
    )]
    path: Option<PathBuf>,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. The `verify` and
    /// `space` tools read the blob files there. For a store with blobs
    /// whose blob directory has no layout file, or is the one of another
    /// store, `verify` is a tool error. It has no use with --server.
    #[arg(
        long,
        env = "ZOE_BLOB_DIR",
        value_name = "DIR",
        conflicts_with = "server"
    )]
    blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,

    /// The address of a running server: HOST:PORT, or the path of a unix
    /// domain socket. A text with a / is a path. The command reads the
    /// storage of --storage there, through a connection that registers
    /// read-only, as Loupe in server mode does.
    ///
    /// The tool verify needs the files of a store, so it is a tool error
    /// here. When the connection is lost, the call that finds it lost is a
    /// tool error, and the next call connects again. The key options have
    /// no use here: the server holds the key.
    #[arg(
        long,
        env = "ZOE_SERVER",
        value_name = "ADDRESS",
        conflicts_with_all = ["encryption_key_file", "encryption_key_command"]
    )]
    server: Option<String>,

    /// The storage name that the connection registers, as the key storage
    /// of the <zeoclient> section. The default is 1. Needs --server.
    // clap drops the requirement of --server when --path is present, because
    // the two conflict. So the options of a server conflict with --path.
    #[arg(
        long,
        env = "ZOE_STORAGE",
        value_name = "NAME",
        conflicts_with = "path"
    )]
    storage: Option<String>,

    /// The certificate chain of the client, as PEM, as the key certificate
    /// of the <ssl> section of ZEO. With --tls-cert or --tls-ca, the
    /// connection speaks TLS and checks the name of the server. Without
    /// --tls-cert, the client sends no certificate. Needs --server.
    #[arg(
        long,
        env = "ZOE_TLS_CERT",
        value_name = "FILE",
        conflicts_with = "path"
    )]
    tls_cert: Option<PathBuf>,

    /// The private key of --tls-cert, as PEM, when the file of --tls-cert
    /// does not hold it. Needs --tls-cert.
    #[arg(
        long,
        env = "ZOE_TLS_KEY",
        value_name = "FILE",
        requires = "tls_cert",
        conflicts_with = "path"
    )]
    tls_key: Option<PathBuf>,

    /// The CA certificates that the certificate of the server must chain
    /// to, as PEM: a file or a directory, as the key authenticate of the
    /// <ssl> section of ZEO. Without it, the CA certificates of the
    /// system. Needs --server.
    #[arg(long, env = "ZOE_TLS_CA", value_name = "FILE", conflicts_with = "path")]
    tls_ca: Option<PathBuf>,

    /// The admin port of the server of --server, as HOST:PORT. With it,
    /// the session gives the resource zoe://tail/NAME of the storage: the
    /// newest 100 messages of the feed of the admin port (GET /feed),
    /// oldest first, one JSON object per line. A client that subscribes
    /// to it gets a notification after each commit, at most one per
    /// second. Needs --server.
    #[arg(
        long,
        env = "ZOE_ADMIN",
        value_name = "HOST:PORT",
        value_parser = super::feed::admin_address,
        requires = "server",
        conflicts_with = "path"
    )]
    admin: Option<String>,

    /// The principal of the session: the tokens of allowedRolesAndUsers of
    /// one user of the sites, separated by commas, such as Anonymous or
    /// user:ID,Member,Authenticated. Each token is 1 to 256 bytes of UTF-8
    /// with no control character. Needs --server.
    ///
    /// With it, the session gets only the content tools search,
    /// get_document, list_children and similar, and each result holds only
    /// the rows that the principal may see. It gets no ops tool, no prompt
    /// and no tail. Without it, the session gets the ops tools, and the
    /// content tools as Anonymous when the storage has a registered
    /// catalog.
    #[arg(
        long,
        env = "ZOE_PRINCIPAL",
        value_name = "TOKENS",
        value_parser = principal,
        requires = "server",
        conflicts_with = "path"
    )]
    principal: Option<String>,

    /// Let the principal of --principal see inactive content: the rows
    /// whose effective range does not hold the time of the call. False by
    /// default. Needs --principal.
    #[arg(
        long,
        env = "ZOE_PRINCIPAL_INACTIVE",
        boolish = false,
        requires = "principal"
    )]
    principal_inactive: bool,

    /// Let the principal of --principal read a tid before the last
    /// published tid, with the argument as_of of the content tools. The
    /// rights stay those of the last published tid. False by default.
    /// Needs --principal.
    #[arg(
        long,
        env = "ZOE_PRINCIPAL_HISTORY",
        boolish = false,
        requires = "principal"
    )]
    principal_history: bool,
}

/// Check the tokens of a principal, separated by commas.
#[cfg(feature = "serve")]
pub(super) fn principal(text: &str) -> Result<String, String> {
    zoe_mcp::Principal::parse(text, false, false).map(|_| text.to_owned())
}

/// Take the tokens of a principal: this build has no MCP server.
#[cfg(not(feature = "serve"))]
pub(super) fn principal(text: &str) -> Result<String, String> {
    Ok(text.to_owned())
}

#[cfg(feature = "serve")]
impl McpArgs {
    /// Return the settings of the connection to the server of `--server`,
    /// or `None` without it.
    fn settings(&self) -> Option<zoe_mcp::Settings> {
        let address = self.server.clone()?;
        let tls =
            (self.tls_cert.is_some() || self.tls_ca.is_some()).then(|| zoe_mcp::TlsSettings {
                certificate: self.tls_cert.clone(),
                key: self.tls_key.clone(),
                authenticate: self.tls_ca.clone(),
                ..zoe_mcp::TlsSettings::default()
            });
        Some(zoe_mcp::Settings {
            storage: self.storage.clone().unwrap_or_else(|| "1".to_owned()),
            tls,
            read_only: true,
            ..zoe_mcp::Settings::new(address)
        })
    }

    /// Return the principal of `--principal`, or `None` without it.
    fn principal(&self) -> Result<Option<zoe_mcp::Principal>, Failure> {
        self.principal
            .as_deref()
            .map(|tokens| {
                zoe_mcp::Principal::parse(tokens, self.principal_inactive, self.principal_history)
                    .map_err(|error| Failure::Message(format!("--principal: {error}")))
            })
            .transpose()
    }
}

/// Run `zoe mcp` until the client closes stdin.
#[cfg(feature = "serve")]
pub(super) fn run(args: &McpArgs) -> Result<(), Failure> {
    let failed = |error: zoe_mcp::Error| Failure::Message(error.to_string());
    if let Some(settings) = args.settings() {
        let principal = args.principal()?;
        // A session with a principal gives no tail.
        let admin = args.admin.as_ref().filter(|_| principal.is_none());
        let Some(admin) = admin else {
            return zoe_mcp::serve_server_stdio(settings, principal).map_err(failed);
        };
        let tail = super::tail::Follower::start(admin.clone(), settings.storage.clone())?;
        return zoe_mcp::serve_server_stdio_with_tail(settings, tail, principal).map_err(failed);
    }
    // clap requires --path without --server.
    let path = args.path.as_deref().unwrap_or_else(|| ".".as_ref());
    let options = zoe_core::Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    zoe_mcp::serve_stdio(path, options).map_err(failed)
}

/// Fail: this build has no MCP server.
#[cfg(not(feature = "serve"))]
pub(super) fn run(_args: &McpArgs) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build has no MCP server; run the `zoe` binary".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::Parser;
    use zoe_core::SystemClock;

    use super::super::{Cli, Command, FAILURE, run};
    use super::McpArgs;

    /// Return the options of the command line `zoe mcp ARGS`.
    fn parse(args: &[&str]) -> Result<McpArgs, clap::Error> {
        let line = ["zoe", "mcp"].iter().chain(args);
        match Cli::try_parse_from(line)?.command {
            Command::Mcp(args) => Ok(args),
            _ => unreachable!("zoe mcp parses as mcp"),
        }
    }

    #[test]
    fn mcp_needs_a_path_or_a_server() {
        assert!(parse(&[]).is_err());
        assert!(parse(&["--path", "store"]).is_ok());
        assert!(parse(&["--server", "127.0.0.1:8100"]).is_ok());
        assert!(parse(&["--path", "store", "--server", "127.0.0.1:8100"]).is_err());
    }

    #[test]
    fn the_options_of_a_store_do_not_go_with_a_server() {
        let server = ["--server", "127.0.0.1:8100"];
        for option in [
            ["--blob-dir", "blobs"],
            ["--encryption-key-file", "key"],
            ["--encryption-key-command", "key"],
        ] {
            assert!(
                parse(&[&server[..], &option[..]].concat()).is_err(),
                "{option:?}"
            );
        }
    }

    #[test]
    fn the_options_of_a_server_need_a_server() {
        let path = ["--path", "store"];
        for option in [
            &["--storage", "other"][..],
            &["--tls-cert", "client.pem"][..],
            &["--tls-key", "client.key"][..],
            &["--tls-ca", "ca.pem"][..],
        ] {
            assert!(parse(&[&path[..], option].concat()).is_err(), "{option:?}");
        }
        let key = ["--server", "127.0.0.1:8100", "--tls-key", "client.key"];
        assert!(parse(&key).is_err());
    }

    #[test]
    #[cfg(feature = "serve")]
    fn a_server_gives_read_only_settings_with_storage_1_and_no_tls() {
        let settings = parse(&["--server", "127.0.0.1:8100"])
            .unwrap()
            .settings()
            .unwrap();
        assert_eq!(settings.address, "127.0.0.1:8100");
        assert_eq!(settings.storage, "1");
        assert_eq!(settings.tls, None);
        assert!(settings.read_only);
        assert!(parse(&["--path", "store"]).unwrap().settings().is_none());
    }

    #[test]
    #[cfg(feature = "serve")]
    fn the_tls_options_give_the_tls_settings() {
        let args = [
            "--server",
            "127.0.0.1:8100",
            "--storage",
            "other",
            "--tls-cert",
            "client.pem",
            "--tls-key",
            "client.key",
            "--tls-ca",
            "ca.pem",
        ];
        let settings = parse(&args).unwrap().settings().unwrap();
        assert_eq!(settings.storage, "other");
        let tls = settings.tls.unwrap();
        assert_eq!(tls.certificate, Some(PathBuf::from("client.pem")));
        assert_eq!(tls.key, Some(PathBuf::from("client.key")));
        assert_eq!(tls.authenticate, Some(PathBuf::from("ca.pem")));
        assert!(tls.check_hostname);
        // A CA alone gives TLS without a client certificate.
        let args = ["--server", "127.0.0.1:8100", "--tls-ca", "ca.pem"];
        let tls = parse(&args).unwrap().settings().unwrap().tls.unwrap();
        assert_eq!(tls.certificate, None);
        assert_eq!(tls.authenticate, Some(PathBuf::from("ca.pem")));
    }

    #[test]
    fn the_options_of_a_principal_need_their_context() {
        let server = ["--server", "127.0.0.1:8100"];
        let with = |more: &[&str]| parse(&[&server[..], more].concat());
        assert!(with(&["--principal", "Anonymous"]).is_ok());
        assert!(parse(&["--path", "store", "--principal", "Anonymous"]).is_err());
        assert!(with(&["--principal-inactive"]).is_err());
        assert!(with(&["--principal-history"]).is_err());
        #[cfg(feature = "serve")]
        for bad in ["", "a,,b"] {
            assert!(with(&["--principal", bad]).is_err(), "{bad:?}");
        }
    }

    #[test]
    #[cfg(feature = "serve")]
    fn the_principal_takes_its_flags() {
        let args = parse(&[
            "--server",
            "127.0.0.1:8100",
            "--principal",
            "Member, Anonymous",
            "--principal-history",
        ])
        .unwrap();
        let principal = args.principal().ok().flatten().unwrap();
        assert_eq!(principal.tokens(), ["Anonymous", "Member"]);
        assert!(principal.reads_history());
        assert!(!principal.sees_inactive());
        let args = parse(&["--server", "127.0.0.1:8100"]).unwrap();
        assert!(args.principal().ok().flatten().is_none());
    }

    #[test]
    fn mcp_takes_a_blob_directory() {
        let args = ["zoe", "mcp", "--path", "store", "--blob-dir", "elsewhere"];
        assert!(Cli::try_parse_from(args).is_ok());
    }

    #[test]
    fn a_folder_without_a_store_fails_and_writes_nothing() {
        let dir = std::env::temp_dir().join(format!("zoe-cli-mcp-none-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cli = Cli::try_parse_from(["zoe", "mcp", "--path", dir.to_str().unwrap()]).unwrap();
        let mut out = Vec::new();
        assert_eq!(run(&cli, &SystemClock, &mut out), FAILURE);
        assert!(out.is_empty());
        // The open creates nothing.
        assert!(!dir.exists());
    }

    #[test]
    #[cfg(feature = "serve")]
    fn a_server_that_does_not_answer_fails_and_writes_nothing() {
        // The port of a socket that closed: no server listens on it.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("127.0.0.1:{port}");
        let cli = Cli::try_parse_from(["zoe", "mcp", "--server", &address]).unwrap();
        let mut out = Vec::new();
        assert_eq!(run(&cli, &SystemClock, &mut out), FAILURE);
        assert!(out.is_empty());
    }
}
