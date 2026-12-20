//! Tests of the `zoe` binary beside its acceptance test.

use std::path::{Path, PathBuf};
use std::process::Output;

mod common;

use common::{assert_exit, fresh_dir, zoe, zoe_command};

/// Make an empty store in `dir`.
fn empty_store(dir: &Path) {
    drop(common::open_store(dir));
}

#[test]
fn dry_run_on_the_command_line_wins_over_its_twin() {
    let dir = fresh_dir("dry-run");
    let store = dir.join("zoe");
    empty_store(&store);
    let path = store.to_str().unwrap();
    let pack = |flag: &str, twin: &str| {
        let output = zoe(
            &["pack", "--path", path, "--days", "7", flag],
            &[("ZOE_DRY_RUN", twin)],
        );
        assert_exit(&output, 0, &format!("{flag} with ZOE_DRY_RUN={twin}"));
        String::from_utf8(output.stdout).unwrap()
    };
    assert!(pack("--dry-run=false", "true").starts_with("Packed"));
    assert!(pack("--dry-run", "false").starts_with("A pack"));
    assert!(pack("--dry-run=true", "false").starts_with("A pack"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A record of class `m.C` whose state is a dict that holds a reference
/// to each oid of `refs`.
fn record(refs: &[zoe_core::Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}(".to_vec();
    for (i, oid) in refs.iter().enumerate() {
        p.push(b'K');
        p.push(u8::try_from(i).unwrap());
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        p.extend_from_slice(b"h\x00\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

/// Make a store in `dir` whose root holds an object, then drops it. Return
/// the oid of the object.
fn unlinked_store(dir: &Path) -> zoe_core::Oid {
    use zoe_core::{Oid, Tid};

    let (root, object) = (Oid(0), Oid(1));
    let store = common::open_store(dir);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(root, Tid::ZERO, &record(&[object])).unwrap();
    txn.store(object, Tid::ZERO, &record(&[])).unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(root, first, &record(&[])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    object
}

#[test]
fn pack_gc_on_the_command_line_wins_over_its_twin() {
    let dir = fresh_dir("pack-gc");
    let store = dir.join("zoe");
    let object = unlinked_store(&store);
    let path = store.to_str().unwrap();
    let pack = |flags: &[&str], twin: &str| {
        let mut args = vec!["pack", "--path", path, "--days", "0"];
        args.extend_from_slice(flags);
        let output = zoe(&args, &[("ZOE_PACK_GC", twin)]);
        assert_exit(&output, 0, &format!("{flags:?} with ZOE_PACK_GC={twin}"));
        String::from_utf8(output.stdout).unwrap()
    };
    let kept = || common::open_store(&store).load(object).is_ok();

    // A dry run reports the pack of its option, and removes nothing.
    let report = pack(&["--dry-run"], "false");
    assert!(
        report.contains("records  1 ") && report.contains("objects  0"),
        "{report}"
    );
    let report = pack(&["--dry-run", "--pack-gc"], "false");
    assert!(
        report.contains("records  2 ") && report.contains("objects  1"),
        "{report}"
    );
    assert!(kept());

    // Without garbage collection, the pack keeps the object.
    pack(&[], "false");
    assert!(kept());
    pack(&["--pack-gc=false"], "true");
    assert!(kept());
    // With it, the pack removes the object.
    pack(&["--pack-gc=true"], "false");
    assert!(!kept());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_source_that_is_not_a_data_fs_creates_no_store() {
    let dir = fresh_dir("not-data-fs");
    let not_data_fs = dir.join("not-a-data-fs");
    std::fs::write(&not_data_fs, b"this is not a FileStorage file").unwrap();
    let short = dir.join("short");
    std::fs::write(&short, b"FS").unwrap();
    for source in [
        &dir.to_path_buf(),
        &not_data_fs,
        &short,
        &dir.join("missing"),
    ] {
        let store = dir.join("zoe");
        let args = [
            "convert",
            "--from-data-fs",
            source.to_str().unwrap(),
            "--path",
            store.to_str().unwrap(),
        ];
        let output = zoe(&args, &[]);
        assert_exit(&output, 1, &format!("convert {}", source.display()));
        assert!(!output.stderr.is_empty(), "the failure has no message");
        assert!(!store.exists(), "{} created a store", source.display());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Run `zoe` with `args` and a stdout whose reader is gone.
fn run_with_closed_stdout(args: &[&str]) -> Output {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    common::output(zoe_command(args, &[]).stdout(writer))
}

#[test]
fn a_reader_that_closes_stdout_does_not_fail_the_command() {
    let dir = fresh_dir("closed-stdout");
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../zoe-convert/tests/data-fs");
    let (data_fs, blobs) = (fixture.join("Data.fs"), fixture.join("blobs-bushy"));
    let store = dir.join("zoe");
    let path = store.to_str().unwrap();
    let convert = [
        "convert",
        "--from-data-fs",
        data_fs.to_str().unwrap(),
        "--data-fs-blob-dir",
        blobs.to_str().unwrap(),
        "--path",
        path,
    ];
    let output = run_with_closed_stdout(&convert);
    assert_exit(&output, 0, "convert with a closed stdout");
    let last = common::open_store(&store).last_transaction();
    assert_ne!(last, zoe_core::Tid::ZERO, "the conversion copied nothing");

    let output = run_with_closed_stdout(&["pack", "--path", path, "--days", "7"]);
    assert_exit(&output, 0, "pack with a closed stdout");
    let output = run_with_closed_stdout(&["--help"]);
    assert_exit(&output, 0, "help with a closed stdout");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_frame_limit_out_of_range_is_a_usage_error() {
    let dir = fresh_dir("frame-limit");
    let store = dir.join("zoe");
    let path = store.to_str().unwrap();
    for (option, twin) in [
        (Some("0"), None),
        (Some("4294967296"), None),
        (Some("16MiB"), None),
        (None, Some("0")),
    ] {
        let mut args = vec!["serve", "--path", path, "--listen", "127.0.0.1:0"];
        args.extend(option.iter().flat_map(|value| ["--max-frame-size", value]));
        let env: Vec<_> = twin
            .iter()
            .map(|value| ("ZOE_MAX_FRAME_SIZE", *value))
            .collect();
        let output = zoe(&args, &env);
        assert_exit(&output, 2, &format!("{option:?} {twin:?}"));
        assert!(!store.exists(), "a usage error created the store");
    }
    let help = zoe(&["serve", "--help"], &[]);
    assert_exit(&help, 0, "serve --help");
    let help = String::from_utf8(help.stdout).unwrap();
    assert!(help.contains("--max-frame-size"), "{help}");
    assert!(help.contains("ZOE_MAX_FRAME_SIZE"), "{help}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The keys of an embedding provider, each with a value that its syntax
/// takes (ADR 0072, section 8).
const EMBED_KEYS: [(&str, &str); 19] = [
    ("embed-provider", "endpoint"),
    ("embed-model", "model-a"),
    ("embed-endpoint", "http://127.0.0.1:9/v1/embeddings"),
    ("embed-request-model", "model-b"),
    ("embed-token-file", "token"),
    ("embed-remote", "true"),
    ("embed-tls-ca", "ca.pem"),
    ("embed-batch", "8"),
    ("embed-request-bytes", "64KB"),
    ("embed-concurrency", "2"),
    ("embed-timeout", "10s"),
    ("embed-retries", "1"),
    ("embed-model-dir", "models/model-a"),
    ("embed-threads", "2"),
    ("embed-pooling", "cls"),
    ("embed-query-prefix", "query: "),
    ("embed-passage-prefix", "passage: "),
    ("embed-max-tokens", "128"),
    ("embed-dimension", "8"),
];

/// The name of the twin of the option of `key`.
fn twin(key: &str) -> String {
    format!("ZOE_{}", key.replace('-', "_").to_ascii_uppercase())
}

/// Run `zoe serve` on a new store with the keys `pairs` of a provider,
/// given in the way `how` names: `option`, `twin`, `file` for the
/// top-level keys of the configuration file, or `table` for the keys of a
/// `[storages.NAME]` table. Return the output of a run that fails, with
/// the check that it created no store.
fn serve_with_keys(name: &str, how: &str, pairs: &[(&str, &str)]) -> Output {
    let dir = fresh_dir(name);
    let store = dir.join("zoe");
    let config = dir.join("zoe.toml");
    let path = store.to_str().unwrap();
    let mut args: Vec<String> = ["serve", "--listen", "127.0.0.1:0"]
        .map(String::from)
        .to_vec();
    let mut env = Vec::new();
    // A number and a boolean stay bare in the file, other values are
    // strings.
    let toml_value = |value: &str| {
        if value == "true" || value.parse::<i64>().is_ok() {
            value.to_owned()
        } else {
            format!("{value:?}")
        }
    };
    match how {
        "option" | "twin" => {
            args.extend(["--path".into(), path.into()]);
            for (key, value) in pairs {
                if how == "option" {
                    args.push(format!("--{key}={value}"));
                } else {
                    env.push((twin(key), (*value).to_owned()));
                }
            }
        }
        "file" | "table" => {
            let mut text = String::new();
            if how == "table" {
                text.push_str(&format!("[storages.a]\npath = {path:?}\n"));
            } else {
                args.extend(["--path".into(), path.into()]);
            }
            for (key, value) in pairs {
                text.push_str(&format!("{key} = {}\n", toml_value(value)));
            }
            std::fs::write(&config, text).unwrap();
            args.extend(["--config".into(), config.to_str().unwrap().into()]);
        }
        _ => unreachable!(),
    }
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let output = zoe(&args, &env);
    assert!(
        !store.exists(),
        "{how} {pairs:?}: a refused provider created the store"
    );
    output
}

#[test]
fn each_key_of_a_provider_reaches_the_server_from_each_face() {
    // The stub takes only embed-dimension, so each other key that reaches
    // it gives a usage error that names the key.
    for how in ["option", "twin", "file", "table"] {
        for (key, value) in EMBED_KEYS {
            let mut pairs = vec![("embed-provider", "stub"), ("embed-dimension", "8")];
            match key {
                "embed-provider" => pairs[0].1 = "cloud",
                "embed-dimension" => pairs[1].1 = "0",
                _ => pairs.push((key, value)),
            }
            let output = serve_with_keys("embed-keys", how, &pairs);
            assert_exit(&output, 2, &format!("{how} {key}"));
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(key), "{how} {key}: {stderr}");
        }
    }
}

#[test]
fn a_build_without_the_flag_refuses_the_onnx_provider() {
    // The zoe binary of the tests has no feature onnx.
    let keys = [
        ("embed-provider", "onnx"),
        ("embed-model", "model-a"),
        ("embed-model-dir", "models/model-a"),
    ];
    for how in ["option", "twin", "file", "table"] {
        let output = serve_with_keys("embed-onnx-flag", how, &keys);
        assert_exit(&output, 2, &format!("{how} embed-provider onnx"));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("feature onnx"), "{how}: {stderr}");
    }
}

#[test]
fn a_value_out_of_its_range_is_a_usage_error_that_names_its_key() {
    let endpoint = [
        ("embed-endpoint", "http://127.0.0.1:9/v1/embeddings"),
        ("embed-model", "model-a"),
    ];
    let long = "m".repeat(201);
    for (key, value) in [
        ("embed-batch", "0"),
        ("embed-concurrency", "0"),
        ("embed-request-bytes", "0"),
        ("embed-request-bytes", "1XB"),
        ("embed-timeout", "0"),
        ("embed-timeout", "1.5"),
        ("embed-retries", "-1"),
        ("embed-remote", "maybe"),
        ("embed-endpoint", "ftp://127.0.0.1/v1"),
        ("embed-endpoint", "http://user:secret@127.0.0.1:9/v1"),
        ("embed-model", long.as_str()),
        ("embed-dimension", "65536"),
    ] {
        for how in ["option", "table"] {
            let mut pairs = endpoint.to_vec();
            pairs.retain(|(k, _)| *k != key);
            pairs.push((key, value));
            let output = serve_with_keys("embed-range", how, &pairs);
            assert_exit(&output, 2, &format!("{how} {key}={value}"));
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(key), "{how} {key}: {stderr}");
            assert!(!stderr.contains("secret"), "{stderr}");
        }
    }
    // The onnx provider needs its feature.
    let output = serve_with_keys("embed-onnx", "option", &[("embed-provider", "onnx")]);
    assert_exit(&output, 2, "embed-provider onnx");
    assert!(String::from_utf8_lossy(&output.stderr).contains("onnx"));
    // The keys of the command line give the provider of the store of
    // --path only.
    let dir = fresh_dir("embed-no-path");
    let store = dir.join("zoe");
    let storage = format!("a={}", store.to_str().unwrap());
    let output = zoe(
        &[
            "serve",
            "--storage",
            &storage,
            "--embed-provider=stub",
            "--embed-dimension=8",
        ],
        &[],
    );
    assert_exit(&output, 2, "embed keys without --path");
    assert!(String::from_utf8_lossy(&output.stderr).contains("--path"));
    assert!(!store.exists());
}

#[test]
fn a_remote_endpoint_without_the_opt_in_is_a_usage_error_that_names_embed_remote() {
    for how in ["option", "twin", "file", "table"] {
        for url in [
            "https://embed.example.org/v1/embeddings",
            "http://192.0.2.1:8080/v1/embeddings",
        ] {
            let pairs = [("embed-endpoint", url), ("embed-model", "model-a")];
            let output = serve_with_keys("embed-remote", how, &pairs);
            assert_exit(&output, 2, &format!("{how} {url}"));
            let stderr = String::from_utf8_lossy(&output.stderr);
            let host = url.split('/').nth(2).unwrap().split(':').next().unwrap();
            assert!(
                stderr.contains("embed-remote") && stderr.contains(host),
                "{how} {url}: {stderr}"
            );
        }
    }
    // The opt-in does not send texts in clear.
    let pairs = [
        ("embed-endpoint", "http://192.0.2.1:8080/v1/embeddings"),
        ("embed-model", "model-a"),
        ("embed-remote", "true"),
    ];
    let output = serve_with_keys("embed-remote-http", "option", &pairs);
    assert_exit(&output, 2, "remote http");
    assert!(String::from_utf8_lossy(&output.stderr).contains("https"));
}

/// Start `zoe serve` with `args` and an admin port, read the metrics, stop
/// it and return its stderr and the metrics.
fn serve_and_stop(args: &[&str]) -> (String, String) {
    use std::io::{BufRead, Read, Write};

    let mut all = vec![
        "serve",
        "--listen",
        "127.0.0.1:0",
        "--admin-listen",
        "127.0.0.1:0",
    ];
    all.extend(args);
    let mut command = zoe_command(&all, &[]);
    let (mut child, mut stdout) = common::spawn_until_output(&mut command);
    let mut admin = None;
    loop {
        let mut line = String::new();
        if stdout.read_line(&mut line).unwrap() == 0 {
            let _ = child.kill();
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            panic!("zoe serve {args:?} stopped before it listened:\n{stderr}");
        }
        let line = line.trim_end();
        if let Some(addr) = line.strip_prefix("admin ") {
            admin = Some(addr.to_owned());
        } else if line.starts_with("listening ") {
            break;
        }
    }
    let mut stream = std::net::TcpStream::connect(admin.unwrap()).unwrap();
    write!(
        stream,
        "GET /metrics HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut metrics = String::new();
    stream.read_to_string(&mut metrics).unwrap();
    let _ = child.kill();
    let _ = child.wait();
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (stderr, metrics)
}

#[test]
fn the_start_logs_the_provider_and_its_host_and_never_the_token() {
    let dir = fresh_dir("embed-start");
    let token = dir.join("token");
    std::fs::write(&token, "zoe-test-t0ken-77c1\n").unwrap();
    let store = dir.join("zoe");
    let (stderr, metrics) = serve_and_stop(&[
        "--path",
        store.to_str().unwrap(),
        "--embed-endpoint",
        "http://127.0.0.1:9/v1/embeddings?tenant=q7",
        "--embed-model",
        "model-a",
        "--embed-token-file",
        token.to_str().unwrap(),
    ]);
    let line = stderr
        .lines()
        .find(|line| line.contains("embedding provider"))
        .unwrap_or_else(|| panic!("no start line:\n{stderr}"));
    for part in ["INFO", "endpoint", "model-a", "127.0.0.1:9", "loopback"] {
        assert!(line.contains(part), "{part}: {line}");
    }
    for secret in ["t0ken", "/v1/embeddings", "tenant"] {
        assert!(!stderr.contains(secret), "{secret}: {stderr}");
        assert!(!metrics.contains(secret), "{secret}: {metrics}");
    }
    let labels = "storage=\"1\",provider=\"endpoint\",model=\"model-a\"";
    for sample in [
        format!("zoe_vectors_remote_bytes_total{{{labels},remote=\"false\"}} 0\n"),
        format!("zoe_embed_latency_seconds_count{{{labels},role=\"query\"}} 0\n"),
        format!("zoe_embed_latency_seconds_count{{{labels},role=\"passage\"}} 0\n"),
    ] {
        assert!(metrics.contains(&sample), "{sample}: {metrics}");
    }

    // The stub logs its start line at WARN: its vectors carry no meaning.
    let store = dir.join("stub");
    let (stderr, metrics) = serve_and_stop(&[
        "--path",
        store.to_str().unwrap(),
        "--embed-provider",
        "stub",
        "--embed-dimension",
        "8",
    ]);
    let line = stderr
        .lines()
        .find(|line| line.contains("embedding provider"))
        .unwrap_or_else(|| panic!("no start line:\n{stderr}"));
    assert!(line.contains("WARN") && line.contains("stub-8"), "{line}");
    assert!(metrics.contains(
        "zoe_vectors_remote_bytes_total{storage=\"1\",provider=\"stub\",model=\"stub-8\",remote=\"false\"} 0\n"
    ));

    // A token file that does not read fails the start, and names its key.
    let output = zoe(
        &[
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--path",
            dir.join("none").to_str().unwrap(),
            "--embed-endpoint",
            "http://127.0.0.1:9/v1/embeddings",
            "--embed-model",
            "model-a",
            "--embed-token-file",
            dir.join("missing").to_str().unwrap(),
        ],
        &[],
    );
    assert_exit(&output, 1, "a token file that does not read");
    assert!(String::from_utf8_lossy(&output.stderr).contains("embed-token-file"));
    assert!(!dir.join("none").exists());
}
