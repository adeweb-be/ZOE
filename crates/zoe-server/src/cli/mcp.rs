//! `zoe mcp`: serve the read-only ops tools of a store to an agent, over
//! MCP on stdin and stdout.
//!
//! The command opens the store for reads only, with the lock of the store.
//! It runs as the ops principal of the local operator, and offers no tool
//! that writes. stdout carries only MCP messages, so the command writes no
//! report. It ends with 0 when the client closes stdin, also before the
//! `initialize` request.
//!
//! The console script of the wheel has no MCP server: its extension is
//! built without the feature `serve` and never links rmcp. There, the
//! command fails with 1 and names the `zoe` binary.

use std::path::PathBuf;

use clap::Args;

use super::{Failure, KeyArgs};

/// The options of `zoe mcp`.
#[derive(Debug, Args)]
pub(super) struct McpArgs {
    /// The directory of the store. The command opens it for reads only.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. The `verify` and
    /// `space` tools read the blob files there. For a store with blobs
    /// whose blob directory has no layout file, `verify` is a tool error.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,
}

/// Run `zoe mcp` until the client closes stdin.
#[cfg(feature = "serve")]
pub(super) fn run(args: &McpArgs) -> Result<(), Failure> {
    let options = zoe_core::Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    zoe_mcp::serve_stdio(&args.path, options).map_err(|error| Failure::Message(error.to_string()))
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
    use clap::Parser;
    use zoe_core::SystemClock;

    use super::super::{Cli, FAILURE, run};

    #[test]
    fn mcp_needs_a_path() {
        assert!(Cli::try_parse_from(["zoe", "mcp"]).is_err());
        assert!(Cli::try_parse_from(["zoe", "mcp", "--path", "store"]).is_ok());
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
}
