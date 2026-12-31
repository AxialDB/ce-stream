//! `tls_ca` (issue #24): the URL the options make, and against a real server
//! whose certificate is signed by an authority of its own. The live part is
//! ignored by default:
//!
//! ```text
//! CE_STREAM_MYSQL_TLS_HOST=127.0.0.1 CE_STREAM_MYSQL_TLS_PORT=3306 \
//! CE_STREAM_MYSQL_TLS_USER=root CE_STREAM_MYSQL_TLS_PASSWORD=... \
//! CE_STREAM_MYSQL_TLS_CA=/path/ca.pem \
//! CE_STREAM_MYSQL_TLS_OTHER_CA=/path/another-authority.pem \
//! CE_STREAM_MYSQL_TLS_OTHER_NAME=localhost \
//!   cargo test -p ce-stream-mysql --test tls_ca -- --ignored
//! ```
//!
//! `..._CA` is the authority that signed the server's certificate, which
//! names `..._HOST`; `..._OTHER_CA` is any other authority; `..._OTHER_NAME`
//! reaches the same server by a name its certificate does not hold.

use std::path::PathBuf;

use ce_stream_mysql::{validate_capture_gates, MysqlSourceOptions};

fn options(tls: bool, tls_ca: Option<&str>) -> MysqlSourceOptions {
    MysqlSourceOptions {
        host: "db.example".into(),
        port: 3306,
        user: "u".into(),
        password: "p".into(),
        server_id: 1,
        tls,
        tls_ca: tls_ca.map(PathBuf::from),
    }
}

#[test]
fn the_url_says_what_is_checked() {
    assert!(options(false, None)
        .connection_url()
        .ends_with("?ssl-mode=disabled"));
    assert!(options(true, None)
        .connection_url()
        .ends_with("?ssl-mode=required"));
    // The file's path survives the URL, whatever it holds.
    assert!(options(true, Some(r"C:\certs\my ca+1.pem"))
        .connection_url()
        .ends_with("?ssl-mode=verify_identity&ssl-ca=C%3A%5Ccerts%5Cmy%20ca%2B1%2Epem"));
    // A file with TLS off is passed on, and the connector refuses it.
    assert!(options(false, Some("ca.pem"))
        .connection_url()
        .ends_with("?ssl-mode=disabled&ssl-ca=ca%2Epem"));
}

#[tokio::test]
async fn a_file_with_tls_off_is_an_error_at_connect() {
    let err = validate_capture_gates(&options(false, Some("ca.pem")).connection_url())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("would not be verified"), "{err}");
}

#[tokio::test]
#[ignore = "needs CE_STREAM_MYSQL_TLS_* (a MySQL server with a certificate of a known authority)"]
async fn the_servers_certificate_and_name_are_verified() {
    let env = |name: &str| std::env::var(format!("CE_STREAM_MYSQL_TLS_{name}")).ok();
    let (Some(host), Some(ca), Some(other_ca), Some(other_name)) =
        (env("HOST"), env("CA"), env("OTHER_CA"), env("OTHER_NAME"))
    else {
        eprintln!("SKIPPED: CE_STREAM_MYSQL_TLS_* are not set, no MySQL was reached");
        return;
    };
    // What an embedding program does once, before its first TLS connection.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let with = |host: &str, tls: bool, tls_ca: Option<&str>| MysqlSourceOptions {
        host: host.into(),
        port: env("PORT").and_then(|p| p.parse().ok()).unwrap_or(3306),
        user: env("USER").unwrap_or_else(|| "root".into()),
        password: env("PASSWORD").unwrap_or_default(),
        server_id: 19224,
        tls,
        tls_ca: tls_ca.map(PathBuf::from),
    };
    let connect = |options: MysqlSourceOptions| async move {
        validate_capture_gates(&options.connection_url())
            .await
            .map(|_| ())
            .map_err(|err| err.to_string())
    };

    // The right authority and the name the certificate holds: connected.
    connect(with(&host, true, Some(&ca)))
        .await
        .unwrap_or_else(|err| panic!("the right file of roots: {err}"));
    // No file: encrypted, nothing checked, as before.
    connect(with(&host, true, None))
        .await
        .unwrap_or_else(|err| panic!("no file of roots: {err}"));
    connect(with(&other_name, true, None))
        .await
        .unwrap_or_else(|err| panic!("no file of roots, the other name: {err}"));

    // Another authority: refused, and the message says so and names the host.
    let err = connect(with(&host, true, Some(&other_ca)))
        .await
        .expect_err("another authority's file must be refused");
    assert!(
        err.contains("does not verify") && err.contains(&host),
        "{err}"
    );
    // The right authority, a name the certificate does not hold: refused.
    let err = connect(with(&other_name, true, Some(&ca)))
        .await
        .expect_err("a name the certificate does not hold must be refused");
    assert!(
        err.contains("does not verify") && err.contains(&other_name),
        "{err}"
    );
    // A file that is not there, and one with no certificate in it.
    let err = connect(with(&host, true, Some("no-such-file.pem")))
        .await
        .expect_err("a missing file must be refused");
    assert!(err.contains("the file of roots"), "{err}");
    let empty = std::env::temp_dir().join("ce-stream-tls-ca-empty.pem");
    std::fs::write(&empty, "not a certificate\n").unwrap();
    let err = connect(with(&host, true, Some(&empty.to_string_lossy())))
        .await
        .expect_err("a file with no certificate must be refused");
    assert!(err.contains("holds no certificate"), "{err}");
    let _ = std::fs::remove_file(&empty);
}
