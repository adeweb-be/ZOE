//! The certificates of the tests, which the `openssl` command makes. So the
//! repository holds no key.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use super::{fresh_dir, output};

/// The arguments of a new P-256 key without a password.
const NEW_KEY: &[&str] = &[
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
];

/// Run `openssl` with `args` in `dir`. Fail the test when it fails.
pub fn openssl(dir: &Path, args: &[&str]) {
    let mut command = Command::new("openssl");
    command
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = output(&mut command);
    assert!(
        output.status.success(),
        "openssl {args:?}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Make a self-signed CA certificate `NAME.pem` with its key `NAME.key`.
/// It is valid for two days from now.
pub fn self_signed(dir: &Path, name: &str) {
    self_signed_for(dir, name, &["-days", "2"]);
}

/// Make a self-signed CA certificate `NAME.pem` with its key `NAME.key`.
/// The arguments `period` give its validity period.
pub fn self_signed_for(dir: &Path, name: &str, period: &[&str]) {
    let subject = format!("/CN={name}");
    let (key, cert) = (format!("{name}.key"), format!("{name}.pem"));
    let mut args = vec!["req", "-x509", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &cert]);
    args.extend_from_slice(&[
        "-addext",
        "basicConstraints = critical, CA:TRUE",
        "-addext",
        "keyUsage = critical, keyCertSign, cRLSign, digitalSignature",
    ]);
    args.extend_from_slice(period);
    openssl(dir, &args);
}

/// Make the certificate `NAME.pem` with the extensions `extensions` and
/// its key `NAME.key`, signed by the key of the CA `ca`.
pub fn signed(dir: &Path, name: &str, ca: &str, extensions: &str) {
    let subject = format!("/CN={name}");
    let (key, request) = (format!("{name}.key"), format!("{name}.csr"));
    let (ext, cert) = (format!("{name}.ext"), format!("{name}.pem"));
    let (ca_cert, ca_key, serial) = (
        format!("{ca}.pem"),
        format!("{ca}.key"),
        format!("{ca}.srl"),
    );
    let mut args = vec!["req", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &request]);
    openssl(dir, &args);
    std::fs::write(dir.join(&ext), extensions).unwrap();
    openssl(
        dir,
        &[
            "x509",
            "-req",
            "-in",
            &request,
            "-CA",
            &ca_cert,
            "-CAkey",
            &ca_key,
            "-CAserial",
            &serial,
            "-CAcreateserial",
            "-days",
            "2",
            "-extfile",
            &ext,
            "-out",
            &cert,
        ],
    );
}

/// Return the directory of the certificates that the tests of this binary
/// share. The first call makes them.
///
/// - `server-ca` signs `server`, valid for 127.0.0.1.
/// - `client-ca` signs `writer`, a read-write client certificate.
/// - `read-only-ca` signs `reader`, a read-only client certificate.
pub fn certs() -> &'static Path {
    static CERTS: OnceLock<PathBuf> = OnceLock::new();
    CERTS.get_or_init(|| {
        let dir = fresh_dir("certs");
        for name in ["server-ca", "client-ca", "read-only-ca"] {
            self_signed(&dir, name);
        }
        signed(
            &dir,
            "server",
            "server-ca",
            "basicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = serverAuth\n\
             subjectAltName = IP:127.0.0.1\n",
        );
        let client = "basicConstraints = critical, CA:FALSE\n\
                      extendedKeyUsage = clientAuth\n";
        signed(&dir, "writer", "client-ca", client);
        signed(&dir, "reader", "read-only-ca", client);
        // Each test of this binary can use the certificates. So the
        // directory stays after the tests.
        dir.keep()
    })
}
