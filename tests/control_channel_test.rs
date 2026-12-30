#![cfg(all(feature = "client", feature = "server"))]

use anyhow::{bail, Result};
use common::PING;
use rathole::{
    Config, ConfigChange, ControlChannelError, ControlChannelState, ServerServiceChange,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc},
    task::JoinHandle,
    time,
};
use tracing_subscriber::EnvFilter;

#[allow(dead_code)]
mod common;

// Long enough for a control channel to connect, fail and be reported
const STATE_TIMEOUT: Duration = Duration::from_secs(5);
// The server's `HANDSHAKE_TIMEOUT`
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(5);
// The server's `CHAN_SIZE * 2`, the data channels a control channel queues
const DATA_CHANNEL_QUEUE_SIZE: usize = 4096;

fn init() {
    let level = "info";
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::from(level)),
        )
        .try_init();
}

#[tokio::test]
async fn server_going_away_disconnects() -> Result<()> {
    init();
    let server_addr = free_addr().await?;
    let (server_shutdown_tx, server) =
        run_server(&server_addr, Transport::Tcp, "echo", "token").await?;
    let (_client_shutdown_tx, mut state_rx, _client) =
        run_client(&server_addr, Transport::Tcp, "echo", "token").await?;

    let state = next_state(&mut state_rx).await;
    assert!(
        matches!(&state, ControlChannelState::Connected { name } if name == "echo"),
        "{:?}",
        state
    );

    server_shutdown_tx.send(true)?;
    server.await??;

    let state = next_state(&mut state_rx).await;
    assert!(
        matches!(
            &state,
            ControlChannelState::Disconnected {
                name,
                error: ControlChannelError::Failed(_),
                ..
            } if name == "echo"
        ),
        "{:?}",
        state
    );
    Ok(())
}

#[tokio::test]
async fn wrong_token_is_auth_failed() -> Result<()> {
    init();
    let server_addr = free_addr().await?;
    let (_server_shutdown_tx, _server) =
        run_server(&server_addr, Transport::Tcp, "echo", "token").await?;
    let (_client_shutdown_tx, mut state_rx, _client) =
        run_client(&server_addr, Transport::Tcp, "echo", "wrong_token").await?;

    let state = next_state(&mut state_rx).await;
    assert!(
        matches!(
            &state,
            ControlChannelState::Disconnected {
                name,
                error: ControlChannelError::AuthFailed,
                ..
            } if name == "echo"
        ),
        "{:?}",
        state
    );
    Ok(())
}

#[tokio::test]
async fn unknown_service_is_service_not_exist() -> Result<()> {
    init();
    let server_addr = free_addr().await?;
    let (_server_shutdown_tx, _server) =
        run_server(&server_addr, Transport::Tcp, "other", "token").await?;
    let (_client_shutdown_tx, mut state_rx, _client) =
        run_client(&server_addr, Transport::Tcp, "echo", "token").await?;

    let state = next_state(&mut state_rx).await;
    assert!(
        matches!(
            &state,
            ControlChannelState::Disconnected {
                name,
                error: ControlChannelError::ServiceNotExist,
                ..
            } if name == "echo"
        ),
        "{:?}",
        state
    );
    Ok(())
}

#[tokio::test]
async fn shutdown_during_backoff_stops_retrying() -> Result<()> {
    init();

    // A server that hangs up on each control channel, counting them
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server_addr = listener.local_addr()?.to_string();
    let dials = Arc::new(AtomicUsize::new(0));
    let counted_dials = dials.clone();
    tokio::spawn(async move {
        while let Ok((conn, _)) = listener.accept().await {
            counted_dials.fetch_add(1, Ordering::SeqCst);
            drop(conn);
        }
    });

    let (client_shutdown_tx, mut state_rx, client) =
        run_client(&server_addr, Transport::Tcp, "echo", "token").await?;

    let state = next_state(&mut state_rx).await;
    let retry_in = match state {
        ControlChannelState::Disconnected {
            error: ControlChannelError::Failed(_),
            retry_in,
            ..
        } => retry_in,
        state => panic!("{:?}", state),
    };

    // Shut down as soon as the control channel is reported disconnected
    client_shutdown_tx.send(true)?;
    client.await??;

    // The states end once the control channel stops, well before it would retry
    let end = time::timeout(retry_in / 2, state_rx.recv()).await;
    assert!(
        matches!(end, Ok(None)),
        "the control channel did not stop during the backoff"
    );

    // And no further dial is made after the backoff would have passed
    time::sleep(retry_in * 2).await;
    assert_eq!(dials.load(Ordering::SeqCst), 1);
    Ok(())
}

#[cfg(feature = "noise")]
#[tokio::test]
async fn silent_connection_does_not_delay_a_control_channel() -> Result<()> {
    init();
    let server_addr = free_addr().await?;
    let (_server_shutdown_tx, _server) =
        run_server(&server_addr, Transport::Noise, "echo", "token").await?;

    // The server reads first in a Noise handshake, so this connection holds
    // its handshake open until the deadline
    let _silent = TcpStream::connect(&server_addr).await?;

    let (_client_shutdown_tx, mut state_rx, _client) =
        run_client(&server_addr, Transport::Noise, "echo", "token").await?;
    let state = time::timeout(Duration::from_secs(3), state_rx.recv()).await;
    assert!(
        matches!(&state, Ok(Some(ControlChannelState::Connected { name })) if name == "echo"),
        "{:?}",
        state
    );
    Ok(())
}

#[tokio::test]
async fn idle_connections_are_closed_by_the_handshake_deadline() -> Result<()> {
    init();
    let server_addr = free_addr().await?;
    let (_server_shutdown_tx, _server) =
        run_server(&server_addr, Transport::Tcp, "echo", "token").await?;

    // The TCP transport has no handshake of its own, so these connections
    // are handshaken and then say nothing
    let mut conns = Vec::new();
    for _ in 0..20 {
        conns.push(TcpStream::connect(&server_addr).await?);
    }

    let deadline = time::Instant::now() + HANDSHAKE_DEADLINE + Duration::from_secs(3);
    for mut conn in conns {
        let read = time::timeout_at(deadline, conn.read(&mut [0u8; 1])).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "a connection was still open after the deadline: {:?}",
            read
        );
    }
    Ok(())
}

#[tokio::test]
async fn full_data_channel_queue_does_not_hold_up_other_services() -> Result<()> {
    init();
    // Both ends of each data channel below are open in this process, about
    // twice `DATA_CHANNEL_QUEUE_SIZE` descriptors
    fdlimit::raise_fd_limit();
    let server_addr = free_addr().await?;
    let b_bind_addr = free_addr().await?;
    let echo_addr = free_addr().await?;
    let config: Config = format!(
        r#"
        [server]
        bind_addr = "{server_addr}"

        [server.services.a]
        token = "a_token"
        bind_addr = "{a_bind_addr}"

        [server.services.b]
        token = "b_token"
        bind_addr = "{b_bind_addr}"
        "#,
        a_bind_addr = free_addr().await?,
    )
    .parse()?;
    let (_server_shutdown_tx, server_shutdown_rx) = broadcast::channel(1);
    let (_server_config_change_tx, server_config_change_rx) = mpsc::channel(1);
    tokio::spawn(rathole::run_server(
        config,
        server_shutdown_rx,
        server_config_change_rx,
    ));
    while TcpStream::connect(&server_addr).await.is_err() {
        time::sleep(Duration::from_millis(10)).await;
    }

    // Service a has no visitors, and fills its data-channel queue with one
    // data channel over
    let (_a_control_channel, session_key) =
        connect_control_channel(&server_addr, "a", "a_token").await?;
    let data_channel_hello =
        bincode::serialize(&Hello::DataChannelHello(PROTO_VERSION, session_key))?;
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    for _ in 0..DATA_CHANNEL_QUEUE_SIZE + 1 {
        let mut conn = TcpStream::connect(&server_addr).await?;
        conn.write_all(&data_channel_hello).await?;
        let closed_tx = closed_tx.clone();
        tokio::spawn(async move {
            let _ = conn.read(&mut [0u8; 1]).await;
            let _ = closed_tx.send(());
        });
    }

    // The wait is within the handshake deadline, so it is not the deadline
    // that closes the surplus data channel
    let surplus_closed = time::timeout(Duration::from_secs(3), closed_rx.recv())
        .await
        .is_ok();

    // Service b still connects, and its visitors are forwarded to its echo
    // server
    tokio::spawn(common::tcp::echo_server(echo_addr.clone()));
    let config: Config = format!(
        r#"
        [client]
        remote_addr = "{server_addr}"

        [client.services.b]
        token = "b_token"
        local_addr = "{echo_addr}"
        "#,
    )
    .parse()?;
    let (_client_shutdown_tx, client_shutdown_rx) = broadcast::channel(1);
    let (_client_config_change_tx, client_config_change_rx) = mpsc::channel(1);
    tokio::spawn(rathole::run_client(
        config,
        client_shutdown_rx,
        client_config_change_rx,
    ));
    let forwarded = time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(mut visitor) = TcpStream::connect(&b_bind_addr).await {
                let mut echoed = [0u8; PING.len()];
                if visitor.write_all(PING.as_bytes()).await.is_ok()
                    && visitor.read_exact(&mut echoed).await.is_ok()
                    && echoed == PING.as_bytes()
                {
                    break;
                }
            }
            time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .is_ok();

    assert!(forwarded, "no visitor of b was forwarded");
    assert!(surplus_closed, "the surplus data channel was not closed");
    Ok(())
}

#[tokio::test]
async fn control_channel_is_not_kept_after_its_token_is_replaced_mid_handshake() -> Result<()> {
    init();
    let config: Config = r#"
        [server]
        bind_addr = "127.0.0.1:1"

        [server.services.echo]
        token = "new_token"
        bind_addr = "127.0.0.1:1"
        "#
    .parse()?;
    let service = config.server.unwrap().services.remove("echo").unwrap();

    let mut conn = authenticate_across_a_change(ServerServiceChange::Add(service)).await?;
    assert!(
        is_closed(&mut conn).await,
        "a control channel authenticated with the replaced token is up"
    );
    Ok(())
}

#[tokio::test]
async fn control_channel_is_not_kept_after_its_service_is_removed_mid_handshake() -> Result<()> {
    init();
    let mut conn = authenticate_across_a_change(ServerServiceChange::Delete("echo".into())).await?;
    assert!(
        is_closed(&mut conn).await,
        "a control channel of the removed service is up"
    );
    Ok(())
}

// The protocol's messages as they go over the wire, for a client that speaks
// it by hand
const PROTO_VERSION: u8 = 1;
type Digest = [u8; 32];

#[derive(Serialize, Deserialize, Debug)]
enum Hello {
    ControlChannelHello(u8, Digest),
    DataChannelHello(u8, Digest),
}

#[derive(Serialize)]
struct Auth(Digest);

#[allow(dead_code)]
#[derive(Deserialize, Debug)]
enum Ack {
    Ok,
    ServiceNotExist,
    AuthFailed,
}

fn digest(data: &[u8]) -> Digest {
    Sha256::digest(data).into()
}

// Establish a control channel of the service `name` on the server at `addr`
// as a client does, with its session key
async fn connect_control_channel(
    addr: &str,
    name: &str,
    token: &str,
) -> Result<(TcpStream, Digest)> {
    let (mut conn, nonce) = say_control_channel_hello(addr, name).await?;
    let session_key = authenticate_control_channel(&mut conn, &nonce, token).await?;
    Ok((conn, session_key))
}

// Say the hello of a control channel of the service `name` on the server at
// `addr` as a client does, with the nonce the server answers
async fn say_control_channel_hello(addr: &str, name: &str) -> Result<(TcpStream, Digest)> {
    let mut conn = TcpStream::connect(addr).await?;
    let hello = Hello::ControlChannelHello(PROTO_VERSION, digest(name.as_bytes()));
    conn.write_all(&bincode::serialize(&hello)?).await?;

    let mut buf = vec![0u8; bincode::serialized_size(&hello)? as usize];
    conn.read_exact(&mut buf).await?;
    match bincode::deserialize(&buf)? {
        Hello::ControlChannelHello(_, nonce) => Ok((conn, nonce)),
        hello => bail!("Unexpected {:?}", hello),
    }
}

// Authenticate the control channel `conn` that said hello and was answered
// `nonce`, with `token`, as a client does, returning its session key once the
// server acknowledges it
async fn authenticate_control_channel(
    conn: &mut TcpStream,
    nonce: &Digest,
    token: &str,
) -> Result<Digest> {
    let session_key = digest(&[token.as_bytes(), nonce].concat());
    conn.write_all(&bincode::serialize(&Auth(session_key))?)
        .await?;
    let mut buf = vec![0u8; bincode::serialized_size(&0u32)? as usize];
    conn.read_exact(&mut buf).await?;
    match bincode::deserialize(&buf)? {
        Ack::Ok => Ok(session_key),
        ack => bail!("Unexpected {:?}", ack),
    }
}

// Run a server with the single TCP service `echo`, whose token is `token`.
// Then, while a control channel of `echo` is between its hello and its auth,
// apply `change`, and authenticate the control channel with `token`. Returns
// the control channel once the server acknowledges its auth
async fn authenticate_across_a_change(change: ServerServiceChange) -> Result<TcpStream> {
    let server_addr = free_addr().await?;
    let config: Config = format!(
        r#"
        [server]
        bind_addr = "{server_addr}"

        [server.services.echo]
        token = "token"
        bind_addr = "{bind_addr}"
        "#,
        bind_addr = free_addr().await?,
    )
    .parse()?;
    let (_server_shutdown_tx, server_shutdown_rx) = broadcast::channel(1);
    let (config_change_tx, config_change_rx) = mpsc::channel(1);
    tokio::spawn(rathole::run_server(
        config,
        server_shutdown_rx,
        config_change_rx,
    ));
    while TcpStream::connect(&server_addr).await.is_err() {
        time::sleep(Duration::from_millis(10)).await;
    }

    // The server looks the service up right after answering the hello; the
    // pause lets it happen
    let (mut conn, nonce) = say_control_channel_hello(&server_addr, "echo").await?;
    time::sleep(Duration::from_millis(200)).await;
    let applied = time::timeout(Duration::from_secs(3), async {
        loop {
            if is_applied(&server_addr, &change).await? {
                return Ok::<(), anyhow::Error>(());
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    });
    config_change_tx
        .send(ConfigChange::ServerChange(change.clone()))
        .await?;
    applied.await??;

    match authenticate_control_channel(&mut conn, &nonce, "token").await {
        Ok(_) => Ok(conn),
        Err(e) => bail!("The lookup came after the change: {:#}", e),
    }
}

// Whether a fresh control channel of `echo` on the server at `addr` sees
// `change` applied
async fn is_applied(addr: &str, change: &ServerServiceChange) -> Result<bool> {
    let (mut conn, nonce) = say_control_channel_hello(addr, "echo").await?;
    match change {
        // The new token is accepted
        ServerServiceChange::Add(service) => {
            let token = service.token.as_deref().unwrap();
            Ok(authenticate_control_channel(&mut conn, &nonce, token)
                .await
                .is_ok())
        }
        // The service is refused without waiting for the auth
        ServerServiceChange::Delete(_) => {
            let mut buf = vec![0u8; bincode::serialized_size(&0u32)? as usize];
            let read = time::timeout(Duration::from_millis(100), conn.read_exact(&mut buf)).await;
            Ok(matches!(read, Ok(Ok(_)))
                && matches!(bincode::deserialize(&buf)?, Ack::ServiceNotExist))
        }
    }
}

// Whether the control channel `conn` is closed by the server before it asks
// for a data channel or sends a heartbeat
async fn is_closed(conn: &mut TcpStream) -> bool {
    let read = time::timeout(Duration::from_secs(3), conn.read(&mut [0u8; 1])).await;
    matches!(read, Ok(Ok(0)) | Ok(Err(_)))
}

// The transport between the server and its clients
#[derive(Clone, Copy)]
enum Transport {
    Tcp,
    #[cfg(feature = "noise")]
    Noise,
}

impl Transport {
    fn server_config(self) -> &'static str {
        match self {
            Transport::Tcp => "",
            #[cfg(feature = "noise")]
            Transport::Noise => {
                r#"
                [server.transport]
                type = "noise"
                [server.transport.noise]
                local_private_key = "kQiSRtS3bs8BoGCJYgFnl1FLrTG1lV53Dj8jSjmg8tE="
                "#
            }
        }
    }

    fn client_config(self) -> &'static str {
        match self {
            Transport::Tcp => "",
            #[cfg(feature = "noise")]
            Transport::Noise => {
                r#"
                [client.transport]
                type = "noise"
                [client.transport.noise]
                remote_public_key = "mEnUEACy9UrTBmwoCJb6fcKWBRdvfD9XzuBVsroOLFg="
                "#
            }
        }
    }
}

// An address nothing is listening on
async fn free_addr() -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    Ok(listener.local_addr()?.to_string())
}

// Run a server at `addr` over `transport` with the single TCP service `name`
async fn run_server(
    addr: &str,
    transport: Transport,
    name: &str,
    token: &str,
) -> Result<(broadcast::Sender<bool>, JoinHandle<Result<()>>)> {
    let config: Config = format!(
        r#"
        [server]
        bind_addr = "{addr}"

        {transport}

        [server.services.{name}]
        token = "{token}"
        bind_addr = "{bind_addr}"
        "#,
        transport = transport.server_config(),
        bind_addr = free_addr().await?,
    )
    .parse()?;
    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let (_, config_change_rx) = mpsc::channel(1);
    let server =
        tokio::spawn(
            async move { rathole::run_server(config, shutdown_rx, config_change_rx).await },
        );

    // Wait for the server to listen, so that the client's first dial reaches it
    while TcpStream::connect(addr).await.is_err() {
        time::sleep(Duration::from_millis(10)).await;
    }
    Ok((shutdown_tx, server))
}

// Run a client of the single TCP service `name` on the server at `addr` over
// `transport`, with the state of its control channel
async fn run_client(
    addr: &str,
    transport: Transport,
    name: &str,
    token: &str,
) -> Result<(
    broadcast::Sender<bool>,
    mpsc::UnboundedReceiver<ControlChannelState>,
    JoinHandle<Result<()>>,
)> {
    let config: Config = format!(
        r#"
        [client]
        remote_addr = "{addr}"

        {transport}

        [client.services.{name}]
        token = "{token}"
        local_addr = "127.0.0.1:1"
        "#,
        transport = transport.client_config(),
    )
    .parse()?;
    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let (_, config_change_rx) = mpsc::channel(1);
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let (state_tx, state_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let client = tokio::spawn(async move {
        rathole::run_client_with_visitor_queue(
            config,
            shutdown_rx,
            config_change_rx,
            event_tx,
            state_tx,
        )
        .await
    });
    Ok((shutdown_tx, state_rx, client))
}

async fn next_state(
    state_rx: &mut mpsc::UnboundedReceiver<ControlChannelState>,
) -> ControlChannelState {
    time::timeout(STATE_TIMEOUT, state_rx.recv())
        .await
        .expect("no state in time")
        .expect("the states ended")
}
