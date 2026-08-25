#![allow(dead_code)]
//! Test support utilities for OVSDB integration tests.
//!
//! Provides helper functions, macros, and the `TestOvsDBClient` harness
//! for running tests against a real `ovsdb-server` via Docker.

pub mod fake_server;
pub mod tls_certs;

use ovsdb::client::Connection as Client;
use serde_json::Value;
use std::fmt::Display;
use std::io::{BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;
#[cfg(feature = "async")]
use testcontainers::ContainerAsync;
use testcontainers::{
    core::{AccessMode, ExecCommand, IntoContainerPort, Mount, WaitFor},
    runners::{SyncBuilder, SyncRunner},
    Container, GenericBuildableImage, GenericImage, ImageExt,
};

#[cfg(feature = "async")]
use ovsdb::client::async_connection::AsyncConnection;

pub type TestError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub type Result<T> = std::result::Result<T, TestError>;

pub trait Context<T> {
    fn context(self, message: impl Display) -> Result<T>;
    fn with_context<F>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> String;
}

impl<T, E> Context<T> for std::result::Result<T, E>
where
    E: Display + Send + Sync + 'static,
{
    fn context(self, message: impl Display) -> Result<T> {
        self.map_err(|err| error(format!("{message}: {err}")))
    }

    fn with_context<F>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> String,
    {
        self.map_err(|err| error(format!("{}: {err}", f())))
    }
}

impl<T> Context<T> for Option<T> {
    fn context(self, message: impl Display) -> Result<T> {
        self.ok_or_else(|| error(message.to_string()))
    }

    fn with_context<F>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> String,
    {
        self.ok_or_else(|| error(f()))
    }
}

pub fn error(message: impl std::fmt::Display) -> TestError {
    std::io::Error::other(message.to_string()).into()
}

#[macro_export]
macro_rules! err {
    ($($arg:tt)*) => {
        $crate::support::error(format!($($arg)*))
    };
}

#[macro_export]
macro_rules! bail {
    ($($arg:tt)*) => {
        return Err($crate::support::error(format!($($arg)*)))
    };
}

static OVSDB_IMAGE: OnceLock<GenericImage> = OnceLock::new();
static UNIQUE_SUFFIX: AtomicU64 = AtomicU64::new(1);

/// Reusable integration-test harness for a real `ovsdb-server`.
pub struct TestOvsDBClient {
    pub container: Container<GenericImage>,
    pub client: ovsdb::client::Connection,
    pub host: String,
    pub port: u16,
    pub addr: String,
    /// TLS fixture (CA/server/client certs), present only for `start_tls()`.
    /// Kept alive here so the backing temp dir isn't cleaned up while the
    /// paths are still in use by tests.
    pub tls: Option<tls_certs::TlsFixture>,
}

fn build_ovsdb_image() -> Result<GenericImage> {
    if let Some(image) = OVSDB_IMAGE.get() {
        return Ok(image.clone());
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let image = GenericBuildableImage::new("ovsdb-server", "test")
        .with_dockerfile(root.join("Containerfile.ovsdb-server"))
        .build_image()
        .context("build ovsdb-server image")?;

    // If another thread raced us and already cached an image, keep that
    // copy rather than the one we just built, so every caller observes the
    // same cached image.
    Ok(OVSDB_IMAGE.get_or_init(|| image.clone()).clone())
}

pub fn exec_text(container: &Container<GenericImage>, cmd: Vec<&str>) -> Result<String> {
    let mut res = container
        .exec(ExecCommand::new(cmd))
        .context("exec command in ovsdb container")?;

    let mut out = String::new();
    res.stdout()
        .read_to_string(&mut out)
        .context("read exec stdout")?;
    res.stderr()
        .read_to_string(&mut out)
        .context("read exec stderr")?;

    Ok(out)
}

pub fn kill_ovsdb_server(container: &Container<GenericImage>) -> Result<()> {
    exec_text(
        container,
        vec![
            "sh",
            "-c",
            "if [ -f /tmp/ovsdb.pid ]; then kill -9 $(cat /tmp/ovsdb.pid) || true; fi; \
             if [ -f /tmp/ovsdb-custom.pid ]; then kill -9 $(cat /tmp/ovsdb-custom.pid) || true; fi; \
             pkill -9 ovsdb-server || true",
        ],
    )
    .map(|_| ())
}

fn connect_with_retry(addr: &str) -> Result<Client> {
    let mut last_err = None;

    for _ in 0..20 {
        match Client::connect(addr, None) {
            Ok(client) => return Ok(client),
            Err(err) => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }

    Err(err!(
        "failed to connect to ovsdb-server at {addr}: {last_err:?}"
    ))
}

fn connect_tls_with_retry(addr: &str, tls: &ovsdb::client::tls::Options) -> Result<Client> {
    let mut last_err = None;

    for _ in 0..20 {
        match Client::connect(addr, Some(tls)) {
            Ok(client) => return Ok(client),
            Err(err) => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }

    Err(err!(
        "failed to connect over tls to ovsdb-server at {addr}: {last_err:?}"
    ))
}

impl TestOvsDBClient {
    pub fn start_plain() -> Result<Self> {
        let image = build_ovsdb_image()?;

        let container = image
            .with_exposed_port(6640.tcp())
            .with_wait_for(WaitFor::seconds(2))
            .start()
            .context("start ovsdb-server container")?;

        let host = container
            .get_host()
            .context("get ovsdb-server host")?
            .to_string();

        let port = container
            .get_host_port_ipv4(6640.tcp())
            .context("get ovsdb-server mapped port")?;

        let addr = format!("tcp:{host}:{port}");
        let client = connect_with_retry(&addr)
            .with_context(|| format!("connect to ovsdb-server at {addr}"))?;

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
            tls: None,
        })
    }

    /// Start an `ovsdb-server` container the same way [`start_plain`](Self::start_plain)
    /// does, but bind-mount a fresh host-visible directory over
    /// `/var/run/openvswitch` (writable, unlike the read-only mounts used
    /// elsewhere in this file) so the container's `punix:` socket - already
    /// listened on by the base image's default `CMD`, see
    /// `Containerfile.ovsdb-server` - shows up as a real file the host (and
    /// so this process) can connect to directly, exercising `Connection`'s
    /// `unix:` address scheme against a real server.
    pub fn start_plain_unix() -> Result<Self> {
        let image = build_ovsdb_image()?;

        let socket_dir = tempfile::tempdir().context("create host socket directory")?;

        let container = image
            .with_exposed_port(6640.tcp())
            .with_wait_for(WaitFor::seconds(2))
            .with_mount(Mount::bind_mount(
                socket_dir.path().to_string_lossy().into_owned(),
                "/var/run/openvswitch",
            ))
            .start()
            .context("start ovsdb-server container with a host-mounted unix socket dir")?;

        let host = container
            .get_host()
            .context("get ovsdb-server host")?
            .to_string();
        let port = container
            .get_host_port_ipv4(6640.tcp())
            .context("get ovsdb-server mapped port")?;

        // `ovsdb-server` (running as root inside the container) creates the
        // socket with default permissions that don't grant "other" write
        // access, and connecting to a unix stream socket requires it - so
        // the host process (a different, non-root uid) gets EACCES without
        // this. Poll for the socket to appear (its creation isn't otherwise
        // synchronized with `.start()` returning) and loosen its mode.
        exec_text(
            &container,
            vec![
                "sh",
                "-c",
                "for i in $(seq 1 50); do \
                     [ -S /var/run/openvswitch/db.sock ] && chmod 666 /var/run/openvswitch/db.sock && exit 0; \
                     sleep 0.1; \
                 done; exit 1",
            ],
        )
        .context("wait for and loosen permissions on the unix socket")?;

        let socket_path = socket_dir.path().join("db.sock");
        let addr = format!("unix:{}", socket_path.display());

        // The mounted directory (and the tempdir handle that owns it) must
        // outlive `client`/`container`, so leak it for the process lifetime
        // rather than letting it drop and delete the socket file out from
        // under the connection - matching how other long-lived test fixtures
        // in this harness (the cached image, TLS cert dirs) are kept alive.
        let socket_dir: &'static tempfile::TempDir = Box::leak(Box::new(socket_dir));
        let _ = socket_dir;

        let client = connect_with_retry(&addr)
            .with_context(|| format!("connect to ovsdb-server over unix socket at {addr}"))?;

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
            tls: None,
        })
    }

    /// Start an `ovsdb-server` container listening for TLS (`pssl:`) only,
    /// serving the default `Open_vSwitch` database, using a freshly
    /// generated CA + server certificate pair. The returned client is
    /// already connected over TLS using the correct CA.
    ///
    /// The `TlsFixture` (CA/server/client cert and key paths) is available
    /// via `self.tls` so tests can build their own `tls::Options` for both
    /// valid and deliberately-wrong scenarios.
    pub fn start_tls() -> Result<Self> {
        let image = build_ovsdb_image()?;

        // testcontainers publishes the mapped port on 127.0.0.1, so the
        // server cert's SAN list must cover that IP (and localhost, for the
        // wrong-hostname test's *positive* control / general reuse).
        let fixture = tls_certs::build(&["127.0.0.1", "localhost"])
            .context("generate TLS fixture for ovsdb-server")?;

        let container = image
            .with_exposed_port(6640.tcp())
            .with_cmd(["sleep", "infinity"])
            .with_mount(
                Mount::bind_mount(
                    fixture.server_cert.to_string_lossy().into_owned(),
                    "/tmp/tls/server.pem",
                )
                .with_access_mode(AccessMode::ReadOnly),
            )
            .with_mount(
                Mount::bind_mount(
                    fixture.server_key.to_string_lossy().into_owned(),
                    "/tmp/tls/server-key.pem",
                )
                .with_access_mode(AccessMode::ReadOnly),
            )
            .with_mount(
                Mount::bind_mount(
                    fixture.ca_cert.to_string_lossy().into_owned(),
                    "/tmp/tls/ca.pem",
                )
                .with_access_mode(AccessMode::ReadOnly),
            )
            .start()
            .context("start tls ovsdb-server container")?;

        exec_text(
            &container,
            vec![
                "sh",
                "-c",
                "ovsdb-server \
                 --remote=pssl:6640:0.0.0.0 \
                 --private-key=/tmp/tls/server-key.pem \
                 --certificate=/tmp/tls/server.pem \
                 --ca-cert=/tmp/tls/ca.pem \
                 --no-chdir \
                 --pidfile=/tmp/ovsdb-tls.pid \
                 --log-file=/tmp/ovsdb-tls.log \
                 /etc/openvswitch/conf.db --detach",
            ],
        )
        .context("start tls ovsdb-server")?;

        let host = container
            .get_host()
            .context("get tls ovsdb-server host")?
            .to_string();

        let port = container
            .get_host_port_ipv4(6640.tcp())
            .context("get tls ovsdb-server mapped port")?;

        let addr = format!("ssl:{host}:{port}");

        // `ovsdb-server` requires and verifies a peer (client) certificate
        // whenever `--ca-cert` is configured, so the default connection
        // established here must present the client cert/key too (mutual
        // TLS), even though `tls::Options` itself allows CA-only configs
        // for servers that don't mandate client auth.
        let tls_options = ovsdb::client::tls::Options {
            ca_cert: Some(fixture.ca_cert.clone()),
            client_cert: Some(fixture.client_cert.clone()),
            client_key: Some(fixture.client_key.clone()),
        };

        let client = connect_tls_with_retry(&addr, &tls_options)
            .with_context(|| format!("connect to tls ovsdb-server at {addr}"))?;

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
            tls: Some(fixture),
        })
    }

    pub fn start_with_schema(schema_path: &str, db_name: &str) -> Result<Self> {
        let image = build_ovsdb_image()?;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let schema_abs = root.join(schema_path);

        if !schema_abs.exists() {
            bail!("schema file does not exist: {}", schema_abs.display());
        }

        let container = image
            .with_exposed_port(6640.tcp())
            .with_cmd(["sleep", "infinity"])
            .with_mount(
                Mount::bind_mount(
                    schema_abs.to_string_lossy().into_owned(),
                    "/tmp/schema.ovsschema",
                )
                .with_access_mode(AccessMode::ReadOnly),
            )
            .start()
            .context("start custom-schema ovsdb container")?;

        exec_text(
            &container,
            vec![
                "sh",
                "-c",
                "rm -f /tmp/custom.db && ovsdb-tool create /tmp/custom.db /tmp/schema.ovsschema",
            ],
        )
        .context("create custom ovsdb database")?;

        exec_text(
            &container,
            vec![
                "sh",
                "-c",
                "ovsdb-server --remote=ptcp:6640:0.0.0.0 --no-chdir --pidfile=/tmp/ovsdb-custom.pid --log-file=/tmp/ovsdb-custom.log /tmp/custom.db --detach",
            ],
        )
        .context("start custom-schema ovsdb-server")?;

        let host = container
            .get_host()
            .context("get custom-schema ovsdb host")?
            .to_string();

        let port = container
            .get_host_port_ipv4(6640.tcp())
            .context("get custom-schema ovsdb mapped port")?;
        let addr = format!("tcp:{host}:{port}");

        let mut client = connect_with_retry(&addr)
            .with_context(|| format!("connect to custom-schema ovsdb-server at {addr}"))?;

        let dbs = client
            .list_dbs()
            .with_context(|| format!("list databases on custom-schema ovsdb-server at {addr}"))?;
        if !dbs.iter().any(|db| db == db_name) {
            let logs = exec_text(
                &container,
                vec!["sh", "-c", "cat /tmp/ovsdb-custom.log || true"],
            )
            .unwrap_or_default();
            bail!(
                "custom schema database {db_name:?} not found in list_dbs: {dbs:?}\nlogs:\n{logs}"
            );
        }

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
            tls: None,
        })
    }

    pub fn second_client(&self) -> Result<Client> {
        Client::connect(&self.addr, None)
            .with_context(|| format!("connect second client to {}", self.addr))
    }

    pub fn raw_tcp_stream(&self) -> Result<TcpStream> {
        let addr = format!("{}:{}", self.host, self.port);

        TcpStream::connect(&addr).with_context(|| format!("open raw TCP stream to {addr}"))
    }

    pub fn raw_json_rpc_stream(&self) -> Result<RawJsonRpcStream> {
        let stream = self.raw_tcp_stream()?;
        Ok(RawJsonRpcStream::new(stream.try_clone()?, stream))
    }

    pub fn restart_custom_server(&self) -> Result<()> {
        exec_text(
            &self.container,
            vec![
                "sh",
                "-c",
                "ovsdb-server --remote=ptcp:6640:0.0.0.0 --no-chdir --pidfile=/tmp/ovsdb-custom.pid --log-file=/tmp/ovsdb-custom.log /tmp/custom.db --detach",
            ],
        )
        .map(|_| ())
    }
}

#[cfg(feature = "async")]
static OVSDB_IMAGE_ASYNC: OnceLock<GenericImage> = OnceLock::new();

#[cfg(feature = "async")]
async fn build_ovsdb_image_async() -> Result<GenericImage> {
    use testcontainers::runners::AsyncBuilder;

    if let Some(image) = OVSDB_IMAGE_ASYNC.get() {
        return Ok(image.clone());
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let image = AsyncBuilder::build_image(
        GenericBuildableImage::new("ovsdb-server", "test")
            .with_dockerfile(root.join("Containerfile.ovsdb-server")),
    )
    .await
    .context("build ovsdb-server image")?;

    // Same last-writer-wins race tolerance as `build_ovsdb_image`'s sync
    // counterpart: if another task raced us, keep whichever copy landed
    // first so every caller observes the same cached image.
    Ok(OVSDB_IMAGE_ASYNC.get_or_init(|| image.clone()).clone())
}

#[cfg(feature = "async")]
async fn connect_with_retry_async(addr: &str) -> Result<AsyncConnection> {
    let mut last_err = None;

    for _ in 0..20 {
        match AsyncConnection::connect(addr, None).await {
            Ok(client) => return Ok(client),
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }

    Err(err!(
        "failed to connect to ovsdb-server at {addr}: {last_err:?}"
    ))
}

/// Async twin of [`TestOvsDBClient`], built on testcontainers' native async
/// `AsyncRunner`/`AsyncBuilder` API instead of the `blocking` feature's
/// `SyncRunner`/`SyncBuilder` wrappers — the sync wrappers drive their own
/// internal tokio runtime via `block_on`, which panics if called from
/// inside a `#[tokio::test]` runtime.
#[cfg(feature = "async")]
pub struct AsyncTestOvsDBClient {
    pub container: ContainerAsync<GenericImage>,
    pub client: AsyncConnection,
    pub host: String,
    pub port: u16,
    pub addr: String,
}

#[cfg(feature = "async")]
pub async fn exec_text_async(
    container: &ContainerAsync<GenericImage>,
    cmd: Vec<&str>,
) -> Result<String> {
    let mut res = container
        .exec(ExecCommand::new(cmd))
        .await
        .context("exec command in ovsdb container")?;

    let mut out = String::from_utf8_lossy(&res.stdout_to_vec().await.context("read exec stdout")?)
        .into_owned();
    out.push_str(&String::from_utf8_lossy(
        &res.stderr_to_vec().await.context("read exec stderr")?,
    ));

    Ok(out)
}

#[cfg(feature = "async")]
pub async fn kill_ovsdb_server_async(container: &ContainerAsync<GenericImage>) -> Result<()> {
    exec_text_async(
        container,
        vec![
            "sh",
            "-c",
            "if [ -f /tmp/ovsdb-custom.pid ]; then kill -9 $(cat /tmp/ovsdb-custom.pid) || true; fi; \
             pkill -9 ovsdb-server || true",
        ],
    )
    .await
    .map(|_| ())
}

#[cfg(feature = "async")]
impl AsyncTestOvsDBClient {
    pub async fn start_plain() -> Result<Self> {
        use testcontainers::runners::AsyncRunner;

        let image = build_ovsdb_image_async().await?;

        let container = AsyncRunner::start(
            image
                .with_exposed_port(6640.tcp())
                .with_wait_for(WaitFor::seconds(2)),
        )
        .await
        .context("start ovsdb-server container")?;

        let host = container
            .get_host()
            .await
            .context("get ovsdb-server host")?
            .to_string();

        let port = container
            .get_host_port_ipv4(6640.tcp())
            .await
            .context("get ovsdb-server mapped port")?;

        let addr = format!("tcp:{host}:{port}");
        let client = connect_with_retry_async(&addr)
            .await
            .with_context(|| format!("connect to ovsdb-server at {addr}"))?;

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
        })
    }

    /// Start an async-driven container with a mounted custom schema,
    /// mirroring [`TestOvsDBClient::start_with_schema`] so async tests that
    /// need to kill/restart the server (reconnect) or use the RFC7047 test
    /// schema (`monitor_cond`) have the same setup as the sync suite.
    pub async fn start_with_schema(schema_path: &str, db_name: &str) -> Result<Self> {
        use testcontainers::runners::AsyncRunner;

        let image = build_ovsdb_image_async().await?;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let schema_abs = root.join(schema_path);

        if !schema_abs.exists() {
            bail!("schema file does not exist: {}", schema_abs.display());
        }

        let container = AsyncRunner::start(
            image
                .with_exposed_port(6640.tcp())
                .with_cmd(["sleep", "infinity"])
                .with_mount(
                    Mount::bind_mount(
                        schema_abs.to_string_lossy().into_owned(),
                        "/tmp/schema.ovsschema",
                    )
                    .with_access_mode(AccessMode::ReadOnly),
                ),
        )
        .await
        .context("start custom-schema ovsdb container")?;

        exec_text_async(
            &container,
            vec![
                "sh",
                "-c",
                "rm -f /tmp/custom.db && ovsdb-tool create /tmp/custom.db /tmp/schema.ovsschema",
            ],
        )
        .await
        .context("create custom ovsdb database")?;

        Self::start_custom_server(&container).await?;

        let host = container
            .get_host()
            .await
            .context("get custom-schema ovsdb host")?
            .to_string();

        let port = container
            .get_host_port_ipv4(6640.tcp())
            .await
            .context("get custom-schema ovsdb mapped port")?;
        let addr = format!("tcp:{host}:{port}");

        let mut client = connect_with_retry_async(&addr)
            .await
            .with_context(|| format!("connect to custom-schema ovsdb-server at {addr}"))?;

        let dbs = client
            .list_dbs()
            .await
            .with_context(|| format!("list databases on custom-schema ovsdb-server at {addr}"))?;
        if !dbs.iter().any(|db| db == db_name) {
            bail!("custom schema database {db_name:?} not found in list_dbs: {dbs:?}");
        }

        Ok(Self {
            container,
            client,
            host,
            port,
            addr,
        })
    }

    async fn start_custom_server(container: &ContainerAsync<GenericImage>) -> Result<()> {
        exec_text_async(
            container,
            vec![
                "sh",
                "-c",
                "ovsdb-server --remote=ptcp:6640:0.0.0.0 --no-chdir --pidfile=/tmp/ovsdb-custom.pid --log-file=/tmp/ovsdb-custom.log /tmp/custom.db --detach",
            ],
        )
        .await
        .map(|_| ())
    }

    #[allow(clippy::future_not_send)]
    pub async fn restart_custom_server(&self) -> Result<()> {
        Self::start_custom_server(&self.container).await
    }

    #[allow(clippy::future_not_send)]
    pub async fn second_client(&self) -> Result<AsyncConnection> {
        AsyncConnection::connect(&self.addr, None)
            .await
            .with_context(|| format!("connect second client to {}", self.addr))
    }
}

pub fn send_raw_json(stream: &mut TcpStream, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value).context("serialize raw JSON-RPC value")?;
    bytes.push(b'\n');

    stream
        .write_all(&bytes)
        .context("write raw JSON-RPC message")?;
    stream.flush().context("flush raw JSON-RPC message")?;

    Ok(())
}

pub fn read_raw_json(stream: &mut TcpStream, leftover: &mut Vec<u8>) -> Result<Value> {
    // OVSDB servers frame JSON-RPC messages as bare JSON objects with no
    // trailing separator (ovsdb-server serializes each message and sends it
    // as-is), so parse one complete JSON value structurally instead of
    // waiting for a newline that may never arrive. Read in chunks directly
    // from the stream and retain any trailing bytes (such as a second message
    // coalesced into the same TCP segment) in `leftover` for the next call,
    // rather than letting the buffer go out of scope and drop them.
    let mut chunk = [0u8; 4096];
    loop {
        if !leftover.is_empty() {
            match parse_first_raw_json(leftover) {
                Ok((value, consumed)) => {
                    leftover.drain(..consumed);
                    return Ok(value);
                }
                Err(ParseRawJson::Incomplete) => {}
                Err(ParseRawJson::Error(err)) => return Err(err),
            }
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                if leftover.is_empty() {
                    bail!("connection closed before JSON-RPC response");
                }
                return match parse_first_raw_json(leftover) {
                    Ok((value, _)) => Ok(value),
                    Err(ParseRawJson::Incomplete) => {
                        bail!("connection closed before complete JSON-RPC response")
                    }
                    Err(ParseRawJson::Error(err)) => Err(err),
                };
            }
            Ok(n) => leftover.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e).context("read raw JSON-RPC response"),
        }
    }
}

enum ParseRawJson {
    Incomplete,
    Error(TestError),
}

fn parse_first_raw_json(buf: &[u8]) -> std::result::Result<(Value, usize), ParseRawJson> {
    let mut values = serde_json::Deserializer::from_slice(buf).into_iter::<Value>();
    match values.next() {
        Some(Ok(value)) => Ok((value, values.byte_offset())),
        Some(Err(err)) if err.is_eof() => Err(ParseRawJson::Incomplete),
        Some(Err(err)) => Err(ParseRawJson::Error(Box::new(err) as TestError)),
        None => Err(ParseRawJson::Error(err!("missing raw JSON-RPC response"))),
    }
}

/// Buffered raw JSON-RPC stream helper that can respond to server-initiated echo probes.
pub struct RawJsonRpcStream {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    buf: Vec<u8>,
}

impl RawJsonRpcStream {
    pub fn new(reader: TcpStream, writer: TcpStream) -> Self {
        Self {
            reader: BufReader::new(reader),
            writer,
            buf: Vec::new(),
        }
    }

    pub fn send(&mut self, value: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(value).context("serialize raw JSON-RPC value")?;
        bytes.push(b'\n');
        self.writer
            .write_all(&bytes)
            .context("write raw JSON-RPC message")?;
        self.writer.flush().context("flush raw JSON-RPC message")?;
        Ok(())
    }

    fn try_parse_buffer(&mut self) -> Result<Option<Value>> {
        if self.buf.is_empty() {
            return Ok(None);
        }

        let mut iter = serde_json::Deserializer::from_slice(&self.buf).into_iter::<Value>();
        match iter.next() {
            Some(Ok(value)) => {
                let consumed = iter.byte_offset();
                let remainder = self.buf.split_off(consumed);
                self.buf = remainder;
                Ok(Some(value))
            }
            Some(Err(err)) => {
                if err.is_eof() {
                    Ok(None)
                } else {
                    Err(error(format!("parse raw JSON-RPC message: {err}")))
                }
            }
            None => Ok(None),
        }
    }

    pub fn recv(&mut self) -> Result<Value> {
        loop {
            if let Some(value) = self.try_parse_buffer()? {
                return Ok(value);
            }

            let mut temp = [0u8; 4096];
            let n = self
                .reader
                .read(&mut temp)
                .context("read raw JSON-RPC response bytes")?;
            if n == 0 {
                bail!("connection closed before JSON-RPC response");
            }
            self.buf.extend_from_slice(
                temp.get(..n)
                    .ok_or_else(|| std::io::Error::other("read index out of bounds"))?,
            );
        }
    }

    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Value> {
        self.reader.get_mut().set_read_timeout(Some(timeout))?;
        let result = self.recv();
        self.reader.get_mut().set_read_timeout(None).ok();
        result
    }

    pub fn recv_responding_to_echo(&mut self) -> Result<Value> {
        loop {
            let value = self.recv()?;
            if value.get("method").and_then(Value::as_str) == Some("echo") {
                let id = value.get("id").cloned().unwrap_or(Value::Null);
                let params = value
                    .get("params")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!([]));
                self.send(&serde_json::json!({
                    "id": id,
                    "result": params,
                    "error": null
                }))?;
                continue;
            }

            return Ok(value);
        }
    }

    pub fn recv_responding_to_echo_timeout(&mut self, timeout: Duration) -> Result<Value> {
        let start = std::time::Instant::now();
        loop {
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                bail!("timeout waiting for raw JSON-RPC response");
            }
            let value = self.recv_timeout(timeout.saturating_sub(elapsed))?;
            if value.get("method").and_then(Value::as_str) == Some("echo") {
                let id = value.get("id").cloned().unwrap_or(Value::Null);
                let params = value
                    .get("params")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!([]));
                self.send(&serde_json::json!({
                    "id": id,
                    "result": params,
                    "error": null
                }))?;
                continue;
            }

            return Ok(value);
        }
    }
}

pub fn unique_name(prefix: &str) -> String {
    let n = UNIQUE_SUFFIX.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{n}")
}
