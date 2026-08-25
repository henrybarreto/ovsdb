#![allow(
    unused_mut,
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! RFC 7047 TLS connection integration tests.

mod support;

use ovsdb::client::error::Error;
use ovsdb::client::{tls, Connection};
use std::time::Duration;

use support::{tls_certs, Context, Result, TestOvsDBClient};

const OPEN_VSWITCH_DB: &str = "Open_vSwitch";

/// Run `f` on a background thread and fail the test instead of hanging
/// forever if it doesn't finish within `timeout`. Used for scenarios where
/// a client bug (e.g. a missing handshake timeout) could otherwise hang CI.
fn with_timeout<T, F>(timeout: Duration, f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });

    rx.recv_timeout(timeout).unwrap_or_else(|_| {
        Err(support::error(format!(
            "operation did not complete within {timeout:?} (likely hang)"
        )))
    })
}

#[test]
fn tls_connect_valid_ca_success() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;

    // `start_tls()` already connects successfully with the correct CA; a
    // basic RPC over that connection proves it.
    let dbs = tc.client.list_dbs()?;
    assert!(
        dbs.iter().any(|db| db == OPEN_VSWITCH_DB),
        "expected {OPEN_VSWITCH_DB} in list_dbs result, got {dbs:?}"
    );

    Ok(())
}

#[test]
fn tls_wrong_ca_rejected() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;
    let (_unrelated_dir, unrelated_ca) = tls_certs::build_unrelated_ca()?;

    let tls_options = tls::Options {
        ca_cert: Some(unrelated_ca),
        client_cert: None,
        client_key: None,
    };

    let addr = tc.addr;
    let result = with_timeout(Duration::from_secs(30), move || {
        match Connection::connect(&addr, Some(&tls_options)) {
            Ok(_) => Ok(None),
            Err(err) => Ok(Some(err)),
        }
    })?;

    let err = result.context("expected connect with an unrelated CA to fail, got Ok")?;
    match err {
        Error::Tls(_) | Error::Transport(_) | Error::Validation(_) => {}
        other => panic!("expected a TLS/transport/validation error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn tls_list_dbs_success() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;

    let dbs = tc.client.list_dbs()?;

    assert!(!dbs.is_empty(), "expected at least one database");
    assert!(
        dbs.iter().all(|db| !db.trim().is_empty()),
        "database names must be non-empty strings, got {dbs:?}"
    );

    // Run a second RPC to further prove the encrypted channel carries real
    // traffic, not just a one-shot handshake.
    let schema = tc.client.get_schema(OPEN_VSWITCH_DB)?;
    assert_eq!(schema.name, OPEN_VSWITCH_DB);

    Ok(())
}

#[test]
fn tls_wrong_hostname_rejected() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;
    let fixture = tc
        .tls
        .as_ref()
        .context("expected TestOvsDBClient::start_tls() to populate tls fixture")?;

    // The server cert's SAN list only covers 127.0.0.1 / localhost (see
    // TestOvsDBClient::start_tls). "127.0.0.2" is a valid loopback address
    // that the kernel will route to the same listener, but it is NOT in the
    // cert's SAN list, so rustls's hostname verification must reject it,
    // even though the CA is correct.
    let addr = format!("ssl:127.0.0.2:{}", tc.port);

    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert.clone()),
        client_cert: None,
        client_key: None,
    };

    let result = with_timeout(Duration::from_secs(30), move || {
        match Connection::connect(&addr, Some(&tls_options)) {
            Ok(_) => Ok(None),
            Err(err) => Ok(Some(err)),
        }
    })?;

    let err = result.context("expected connect with a mismatched hostname to fail, got Ok")?;
    match err {
        Error::Tls(err) => {
            let msg = err.to_string();
            assert!(
                msg.to_lowercase().contains("cert")
                    || msg.to_lowercase().contains("name")
                    || msg.to_lowercase().contains("hostname"),
                "expected a certificate/name related TLS error, got: {msg}"
            );
        }
        // Some environments may not route 127.0.0.2 as a distinct
        // loopback address (rare, but possible depending on the
        // container network mode); accept a transport failure in that
        // case rather than flaking, as long as it is a clean error.
        Error::Transport(_) => {}
        other => panic!("expected a TLS hostname-verification error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn plain_client_to_tls_listener_fails() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;

    let plain_addr = format!("tcp:{}:{}", tc.host, tc.port);
    let result = with_timeout(Duration::from_secs(30), move || {
        // The TCP handshake itself will succeed (the port is open); the
        // failure must come from the JSON-RPC layer never getting a valid
        // response from a peer that's actually speaking TLS.
        let mut client = Connection::connect(&plain_addr, None)?;
        Ok(client.list_dbs().ok())
    })?;

    assert!(
        result.is_none(),
        "expected a plain client talking to a TLS-only listener to fail, got dbs: {result:?}"
    );

    Ok(())
}

#[test]
fn tls_client_cert_without_key_rejected() -> Result<()> {
    let tc = TestOvsDBClient::start_tls()?;
    let fixture = tc
        .tls
        .as_ref()
        .context("expected TestOvsDBClient::start_tls() to populate tls fixture")?;

    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert.clone()),
        client_cert: Some(fixture.client_cert.clone()),
        client_key: None,
    };

    let err = Connection::connect(&tc.addr, Some(&tls_options))
        .err()
        .context("expected connect with client_cert but no client_key to fail")?;
    match err {
        Error::Validation(msg) => assert!(
            msg.contains("client cert and client key are required"),
            "unexpected validation message: {msg}"
        ),
        other => panic!("expected a Validation error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn tls_client_key_without_cert_rejected() -> Result<()> {
    let tc = TestOvsDBClient::start_tls()?;
    let fixture = tc
        .tls
        .as_ref()
        .context("expected TestOvsDBClient::start_tls() to populate tls fixture")?;

    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert.clone()),
        client_cert: None,
        client_key: Some(fixture.client_key.clone()),
    };

    let err = Connection::connect(&tc.addr, Some(&tls_options))
        .err()
        .context("expected connect with client_key but no client_cert to fail")?;
    match err {
        Error::Validation(msg) => assert!(
            msg.contains("client cert and client key are required"),
            "unexpected validation message: {msg}"
        ),
        other => panic!("expected a Validation error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn tls_missing_ca_file_rejected() -> Result<()> {
    let tc = TestOvsDBClient::start_tls()?;

    let tls_options = tls::Options {
        ca_cert: Some(std::path::PathBuf::from("/nonexistent/ca.pem")),
        client_cert: None,
        client_key: None,
    };

    let err = Connection::connect(&tc.addr, Some(&tls_options))
        .err()
        .context("expected connect with a nonexistent CA file to fail")?;
    match err {
        Error::Validation(msg) => assert!(
            msg.contains("CA cert"),
            "unexpected validation message: {msg}"
        ),
        other => panic!("expected a Validation error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn tls_missing_client_cert_file_rejected() -> Result<()> {
    let tc = TestOvsDBClient::start_tls()?;
    let fixture = tc
        .tls
        .as_ref()
        .context("expected TestOvsDBClient::start_tls() to populate tls fixture")?;

    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert.clone()),
        client_cert: Some(std::path::PathBuf::from("/nonexistent/client.pem")),
        client_key: Some(fixture.client_key.clone()),
    };

    let err = Connection::connect(&tc.addr, Some(&tls_options))
        .err()
        .context("expected connect with a nonexistent client cert file to fail")?;
    match err {
        Error::Validation(msg) => assert!(
            msg.contains("client cert"),
            "unexpected validation message: {msg}"
        ),
        other => panic!("expected a Validation error, got {other:?}"),
    }

    Ok(())
}

/// `start_tls()`'s server is configured with `--ca-cert`, which makes
/// `ovsdb-server` require and verify a client certificate (see the comment
/// in `TestOvsDBClient::start_tls`). Presenting a correct CA but no client
/// cert/key is rejected, distinct from the wrong-CA/wrong-hostname failures
/// already covered above - but the rejection surfaces on the first RPC
/// (`list_dbs`), not on `connect` itself: `rustls`'s handshake here doesn't
/// fully complete (and doesn't see the server's `CertificateRequired` TLS
/// alert) until the first real read/write, so `connect` can return `Ok`
/// for a connection that immediately fails its first request. Confirmed
/// against the server's own log (`stream_ssl|WARN|SSL_accept: ... peer did
/// not return a certificate`) before writing this assertion.
#[test]
fn tls_no_client_cert_rejected_by_mutual_auth_server() -> Result<()> {
    let mut tc = TestOvsDBClient::start_tls()?;
    let fixture = tc
        .tls
        .as_ref()
        .context("expected TestOvsDBClient::start_tls() to populate tls fixture")?;

    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert.clone()),
        client_cert: None,
        client_key: None,
    };

    let addr = tc.addr.clone();
    let result = with_timeout(Duration::from_secs(30), move || {
        let connect_result = Connection::connect(&addr, Some(&tls_options));
        match connect_result {
            Ok(mut client) => Ok(client.list_dbs().err()),
            Err(err) => Ok(Some(err)),
        }
    })?;

    let err = result.context(
        "expected connect or the first RPC with no client cert to a mutual-TLS server to fail, got Ok",
    )?;
    match err {
        Error::Tls(_) | Error::Transport(_) => {}
        other => panic!("expected a TLS/transport error, got {other:?}"),
    }

    // The server-side rejection of a certless handshake must not have
    // wedged the already-good default connection made by `start_tls()`.
    tc.client
        .list_dbs()
        .context("original connection should stay usable after a failed peer handshake")?;

    Ok(())
}

#[test]
fn tls_client_to_plain_listener_fails() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let fixture = tls_certs::build(&["127.0.0.1", "localhost"])
        .context("generate TLS fixture for plain-listener negative test")?;

    let tls_addr = format!("ssl:{}:{}", tc.host, tc.port);
    let tls_options = tls::Options {
        ca_cert: Some(fixture.ca_cert),
        client_cert: None,
        client_key: None,
    };

    let result = with_timeout(Duration::from_secs(30), move || {
        Ok(Connection::connect(&tls_addr, Some(&tls_options)))
    })?;

    assert!(
        result.is_err(),
        "expected a TLS client talking to a plain listener to fail, got Ok"
    );

    Ok(())
}
