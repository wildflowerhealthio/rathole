use crate::config::{Config, ServerConfig, ServerServiceConfig, ServiceType, TransportType};
use crate::config_watcher::{ConfigChange, ServerServiceChange};
use crate::constants::{listen_backoff, UDP_BUFFER_SIZE};
use crate::helper::{retry_notify_with_deadline, write_and_flush, AsyncStream};
use crate::multi_map::MultiMap;
use crate::protocol::Hello::{ControlChannelHello, DataChannelHello};
use crate::protocol::{
    self, read_auth, read_hello, Ack, ControlChannelCmd, DataChannelCmd, Hello, UdpTraffic,
    HASH_WIDTH_IN_BYTES,
};
use crate::transport::{SocketOpts, TcpTransport, Transport};
use anyhow::{anyhow, bail, Context, Result};
use backoff::backoff::Backoff;
use backoff::ExponentialBackoff;

use rand::RngCore;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{self, copy_bidirectional, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{broadcast, mpsc, RwLock, Semaphore};
use tokio::time;
use tracing::{debug, error, info, info_span, instrument, warn, Instrument, Span};

#[cfg(feature = "noise")]
use crate::transport::NoiseTransport;
#[cfg(any(feature = "native-tls", feature = "rustls"))]
use crate::transport::TlsTransport;
#[cfg(any(feature = "websocket-native-tls", feature = "websocket-rustls"))]
use crate::transport::WebsocketTransport;

type ServiceDigest = protocol::Digest; // SHA256 of a service name
type Nonce = protocol::Digest; // Also called `session_key`

const TCP_POOL_SIZE: usize = 8; // The number of cached connections for TCP servies
const UDP_POOL_SIZE: usize = 2; // The number of cached connections for UDP services
const CHAN_SIZE: usize = 2048; // The capacity of various chans
const HANDSHAKE_TIMEOUT: u64 = 5; // Timeout for transport handshake, hello and auth
const MAX_HANDSHAKING_CONNECTIONS: usize = 1024; // The number of connections handshaking at once

/// A change in the services run by `run_server_with_visitor_queue`
#[derive(Debug)]
pub enum ServerServiceEvent {
    /// The control channel of the TCP service was established. Visitors sent
    /// on `visitor_tx` are forwarded to the client, each over its own data
    /// channel, in place of those accepted at `bind_addr`
    TcpConnected {
        config: ServerServiceConfig,
        visitor_tx: mpsc::Sender<Box<dyn AsyncStream>>,
    },
    /// The control channel of the UDP service was established. Its visitors
    /// are accepted at `bind_addr` as usual
    UdpConnected { config: ServerServiceConfig },
    /// The service's control channel was replaced by a new one, or dropped
    /// as the service was removed or the server stopped. A service whose
    /// control channel dies stays connected until then, though the `visitor_tx`
    /// of a TCP service closes once the server notices
    Disconnected { name: String },
}

// The entrypoint of running a server
pub async fn run_server(
    config: Config,
    shutdown_rx: broadcast::Receiver<bool>,
    update_rx: mpsc::Receiver<ConfigChange>,
) -> Result<()> {
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let server = run_server_with_visitor_queue(config, shutdown_rx, update_rx, event_tx);
    tokio::pin!(server);

    // Listen for visitors at the `bind_addr` of each TCP service while it is
    // connected. Dropping the sender stops the listener
    let mut listener_shutdown_txs = HashMap::new();
    loop {
        tokio::select! {
            ret = &mut server => break ret,
            Some(e) = event_rx.recv() => match e {
                ServerServiceEvent::TcpConnected { config, visitor_tx } => {
                    let (shutdown_tx, shutdown_rx) = broadcast::channel::<bool>(1);
                    let span = info_span!("handle", service = %config.name);
                    span.in_scope(|| tcp_listen_and_send(config.bind_addr, visitor_tx, shutdown_rx));
                    listener_shutdown_txs.insert(config.name, shutdown_tx);
                }
                ServerServiceEvent::UdpConnected { .. } => (),
                ServerServiceEvent::Disconnected { name } => {
                    listener_shutdown_txs.remove(&name);
                }
            }
        }
    }
}

/// Run a server that binds no visitor listeners for TCP services. Instead each
/// TCP service reports a visitor queue in `event_tx`, and the caller puts the
/// service's visitors into the queue, until `shutdown_rx` fires. UDP services
/// are reported too, but listen at their `bind_addr` as usual.
pub async fn run_server_with_visitor_queue(
    config: Config,
    shutdown_rx: broadcast::Receiver<bool>,
    update_rx: mpsc::Receiver<ConfigChange>,
    service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
) -> Result<()> {
    let config = match config.server {
            Some(config) => config,
            None => {
                return Err(anyhow!("Try to run as a server, but the configuration is missing. Please add the `[server]` block"))
            }
        };

    match config.transport.transport_type {
        TransportType::Tcp => {
            let mut server = Server::<TcpTransport>::from(config, service_event_tx).await?;
            server.run(shutdown_rx, update_rx).await?;
        }
        TransportType::Tls => {
            #[cfg(any(feature = "native-tls", feature = "rustls"))]
            {
                let mut server = Server::<TlsTransport>::from(config, service_event_tx).await?;
                server.run(shutdown_rx, update_rx).await?;
            }
            #[cfg(not(any(feature = "native-tls", feature = "rustls")))]
            crate::helper::feature_neither_compile("native-tls", "rustls")
        }
        TransportType::Noise => {
            #[cfg(feature = "noise")]
            {
                let mut server = Server::<NoiseTransport>::from(config, service_event_tx).await?;
                server.run(shutdown_rx, update_rx).await?;
            }
            #[cfg(not(feature = "noise"))]
            crate::helper::feature_not_compile("noise")
        }
        TransportType::Websocket => {
            #[cfg(any(feature = "websocket-native-tls", feature = "websocket-rustls"))]
            {
                let mut server =
                    Server::<WebsocketTransport>::from(config, service_event_tx).await?;
                server.run(shutdown_rx, update_rx).await?;
            }
            #[cfg(not(any(feature = "websocket-native-tls", feature = "websocket-rustls")))]
            crate::helper::feature_neither_compile("websocket-native-tls", "websocket-rustls")
        }
    }

    Ok(())
}

// A hash map of ControlChannelHandles, indexed by ServiceDigest or Nonce
// See also MultiMap
type ControlChannelMap<T> = MultiMap<ServiceDigest, Nonce, ControlChannelHandle<T>>;

// Server holds all states of running a server
struct Server<T: Transport> {
    // `[server]` config
    config: Arc<ServerConfig>,

    // `[server.services]` config, indexed by ServiceDigest
    services: Arc<RwLock<HashMap<ServiceDigest, ServerServiceConfig>>>,
    // Collection of contorl channels
    control_channels: Arc<RwLock<ControlChannelMap<T>>>,
    // Wrapper around the transport layer
    transport: Arc<T>,
    // Where the TCP services connected and disconnected are reported
    service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
}

// Generate a hash map of services which is indexed by ServiceDigest
fn generate_service_hashmap(
    server_config: &ServerConfig,
) -> HashMap<ServiceDigest, ServerServiceConfig> {
    let mut ret = HashMap::new();
    for u in &server_config.services {
        ret.insert(protocol::digest(u.0.as_bytes()), (*u.1).clone());
    }
    ret
}

impl<T: 'static + Transport> Server<T> {
    // Create a server from `[server]`
    pub async fn from(
        config: ServerConfig,
        service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
    ) -> Result<Server<T>> {
        let config = Arc::new(config);
        let services = Arc::new(RwLock::new(generate_service_hashmap(&config)));
        let control_channels = Arc::new(RwLock::new(ControlChannelMap::new()));
        let transport = Arc::new(T::new(&config.transport)?);
        Ok(Server {
            config,
            services,
            control_channels,
            transport,
            service_event_tx,
        })
    }

    // The entry point of Server
    pub async fn run(
        &mut self,
        mut shutdown_rx: broadcast::Receiver<bool>,
        mut update_rx: mpsc::Receiver<ConfigChange>,
    ) -> Result<()> {
        // Listen at `server.bind_addr`
        let l = self
            .transport
            .bind(&self.config.bind_addr)
            .await
            .with_context(|| "Failed to listen at `server.bind_addr`")?;
        info!("Listening at {}", self.config.bind_addr);

        // Retry at least every 100ms
        let mut backoff = ExponentialBackoff {
            max_interval: Duration::from_millis(100),
            max_elapsed_time: None,
            ..Default::default()
        };

        // Bound the connections that are handshaking at once
        let handshakes = Arc::new(Semaphore::new(MAX_HANDSHAKING_CONNECTIONS));
        let mut handshakes_saturated = false;
        let mut handshakes_refused: usize = 0;

        // Wait for connections and shutdown signals
        let mut update_closed = false;
        loop {
            tokio::select! {
                // Wait for incoming control and data channels
                ret = self.transport.accept(&l) => {
                    match ret {
                        Err(err) => {
                            // Detects whether it's an IO error
                            if let Some(err) = err.downcast_ref::<io::Error>() {
                                // If it is an IO error, then it's possibly an
                                // EMFILE. So sleep for a while and retry
                                // TODO: Only sleep for EMFILE, ENFILE, ENOMEM, ENOBUFS
                                if let Some(d) = backoff.next_backoff() {
                                    error!("Failed to accept: {:#}. Retry in {:?}...", err, d);
                                    time::sleep(d).await;
                                } else {
                                    // This branch will never be executed according to the current retry policy
                                    error!("Too many retries. Aborting...");
                                    break;
                                }
                            }
                            // If it's not an IO error, then it comes from
                            // the transport layer, so just ignore it
                        }
                        Ok((conn, addr)) => {
                            backoff.reset();

                            // Close the connection if too many others are handshaking,
                            // logging once when the bound is reached, and once when at
                            // most half of it is in use again
                            let permit = match handshakes.clone().try_acquire_owned() {
                                Ok(permit) => {
                                    if handshakes_saturated && handshakes.available_permits() >= MAX_HANDSHAKING_CONNECTIONS / 2 {
                                        info!("Connections handshaking are under half the bound again. Closed {} connections meanwhile", handshakes_refused);
                                        handshakes_saturated = false;
                                        handshakes_refused = 0;
                                    }
                                    permit
                                }
                                Err(_) => {
                                    if !handshakes_saturated {
                                        handshakes_saturated = true;
                                        warn!("Too many connections handshaking. Closing new connections until some finish");
                                    }
                                    handshakes_refused += 1;
                                    debug!("Closing the connection from {}", addr);
                                    continue;
                                }
                            };

                            // Do the transport handshake, the hello and, for a control
                            // channel, the auth, under a deadline
                            let transport = self.transport.clone();
                            let services = self.services.clone();
                            let control_channels = self.control_channels.clone();
                            let server_config = self.config.clone();
                            let event_tx = self.service_event_tx.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let handshake = async {
                                    match transport.handshake(conn).await {
                                        Ok(conn) => {
                                            if let Err(err) = handle_connection(conn, services, control_channels, server_config, event_tx).await {
                                                debug!("{:#}", err);
                                            }
                                        }
                                        Err(err) => debug!("Failed to do transport handshake: {:#}", err),
                                    }
                                };
                                if time::timeout(Duration::from_secs(HANDSHAKE_TIMEOUT), handshake).await.is_err() {
                                    debug!("Handshake timeout");
                                }
                            }.instrument(info_span!("connection", %addr)));
                        }
                    }
                },
                // Wait for the shutdown signal
                _ = shutdown_rx.recv() => {
                    info!("Shuting down gracefully...");
                    break;
                },
                e = update_rx.recv(), if !update_closed => {
                    match e {
                        Some(e) => self.handle_hot_reload(e).await,
                        None => update_closed = true,
                    }
                }
            }
        }

        info!("Shutdown");

        Ok(())
    }

    async fn handle_hot_reload(&mut self, e: ConfigChange) {
        match e {
            ConfigChange::ServerChange(server_change) => match server_change {
                ServerServiceChange::Add(cfg) => {
                    let hash = protocol::digest(cfg.name.as_bytes());
                    let mut wg = self.services.write().await;
                    let _ = wg.insert(hash, cfg);

                    let mut wg = self.control_channels.write().await;
                    let _ = wg.remove1(&hash);
                }
                ServerServiceChange::Delete(s) => {
                    let hash = protocol::digest(s.as_bytes());
                    let _ = self.services.write().await.remove(&hash);

                    let mut wg = self.control_channels.write().await;
                    let _ = wg.remove1(&hash);
                }
            },
            ignored => warn!("Ignored {:?} since running as a server", ignored),
        }
    }
}

// Handle connections to `server.bind_addr`
async fn handle_connection<T: 'static + Transport>(
    mut conn: T::Stream,
    services: Arc<RwLock<HashMap<ServiceDigest, ServerServiceConfig>>>,
    control_channels: Arc<RwLock<ControlChannelMap<T>>>,
    server_config: Arc<ServerConfig>,
    service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
) -> Result<()> {
    // Read hello
    let hello = read_hello(&mut conn).await?;
    match hello {
        ControlChannelHello(_, service_digest) => {
            do_control_channel_handshake(
                conn,
                services,
                control_channels,
                service_digest,
                server_config,
                service_event_tx,
            )
            .await?;
        }
        DataChannelHello(_, nonce) => {
            do_data_channel_handshake(conn, control_channels, nonce).await?;
        }
    }
    Ok(())
}

async fn do_control_channel_handshake<T: 'static + Transport>(
    mut conn: T::Stream,
    services: Arc<RwLock<HashMap<ServiceDigest, ServerServiceConfig>>>,
    control_channels: Arc<RwLock<ControlChannelMap<T>>>,
    service_digest: ServiceDigest,
    server_config: Arc<ServerConfig>,
    service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
) -> Result<()> {
    debug!("Try to handshake a control channel");

    T::hint(&conn, SocketOpts::for_control_channel());

    // Generate a nonce
    let mut nonce = vec![0u8; HASH_WIDTH_IN_BYTES];
    rand::thread_rng().fill_bytes(&mut nonce);

    // Send hello
    let hello_send = Hello::ControlChannelHello(
        protocol::CURRENT_PROTO_VERSION,
        nonce.clone().try_into().unwrap(),
    );
    conn.write_all(&bincode::serialize(&hello_send).unwrap())
        .await?;
    conn.flush().await?;

    // Lookup the service
    let service_config = services.read().await.get(&service_digest).cloned();
    let service_config = match service_config {
        Some(v) => v,
        None => {
            conn.write_all(&bincode::serialize(&Ack::ServiceNotExist).unwrap())
                .await?;
            bail!("No such a service {}", hex::encode(service_digest));
        }
    };

    let service_name = &service_config.name;

    // Calculate the checksum
    let mut concat = Vec::from(service_config.token.as_ref().unwrap().as_bytes());
    concat.append(&mut nonce);

    // Read auth
    let protocol::Auth(d) = read_auth(&mut conn).await?;

    // Validate
    let session_key = protocol::digest(&concat);
    if session_key != d {
        conn.write_all(&bincode::serialize(&Ack::AuthFailed).unwrap())
            .await?;
        debug!(
            "Expect {}, but got {}",
            hex::encode(session_key),
            hex::encode(d)
        );
        bail!("Service {} failed the authentication", service_name);
    } else {
        // Send ack
        conn.write_all(&bincode::serialize(&Ack::Ok).unwrap())
            .await?;
        conn.flush().await?;

        // Store the control channel only if its service still has the token it
        // authenticated with. The locks are taken in the order
        // `handle_hot_reload` takes them
        let services = services.read().await;
        let mut h = control_channels.write().await;
        let token = services.get(&service_digest).map(|s| &s.token);
        if token != Some(&service_config.token) {
            bail!("Service {} changed during the handshake", service_name);
        }

        // If there's already a control channel for the service, then drop the old one.
        // Because a control channel doesn't report back when it's dead,
        // the handle in the map could be stall, dropping the old handle enables
        // the client to reconnect.
        if h.remove1(&service_digest).is_some() {
            warn!(
                "Dropping previous control channel for service {}",
                service_name
            );
        }

        info!(service = %service_config.name, "Control channel established");
        let handle = ControlChannelHandle::new(
            conn,
            service_config,
            server_config.heartbeat_interval,
            service_event_tx,
        );

        // Insert the new handle
        let _ = h.insert(service_digest, session_key, handle);
    }

    Ok(())
}

async fn do_data_channel_handshake<T: 'static + Transport>(
    conn: T::Stream,
    control_channels: Arc<RwLock<ControlChannelMap<T>>>,
    nonce: Nonce,
) -> Result<()> {
    debug!("Try to handshake a data channel");

    // Validate
    let data_ch_tx = match control_channels.read().await.get2(&nonce) {
        Some(handle) => {
            T::hint(&conn, SocketOpts::from_server_cfg(&handle.service));
            handle.data_ch_tx.clone()
        }
        None => {
            debug!("Data channel has incorrect nonce");
            return Ok(());
        }
    };

    // Send the data channel to the corresponding control channel. If its
    // queue is full, close the data channel instead of waiting for room
    match data_ch_tx.try_send(conn) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(_)) => {
            debug!("Too many data channels queued. Closing the data channel");
            Ok(())
        }
        Err(TrySendError::Closed(_)) => bail!("Data channel for a stale control channel"),
    }
}

pub struct ControlChannelHandle<T: Transport> {
    // Shutdown the control channel by dropping it
    _shutdown_tx: broadcast::Sender<bool>,
    data_ch_tx: mpsc::Sender<T::Stream>,
    service: ServerServiceConfig,
    // Reports the service disconnected when dropped
    service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
}

impl<T: Transport> Drop for ControlChannelHandle<T> {
    fn drop(&mut self) {
        let _ = self
            .service_event_tx
            .send(ServerServiceEvent::Disconnected {
                name: self.service.name.clone(),
            });
    }
}

impl<T> ControlChannelHandle<T>
where
    T: 'static + Transport,
{
    // Create a control channel handle, where the control channel handling task
    // and the connection pool task are created.
    #[instrument(name = "handle", skip_all, fields(service = %service.name))]
    fn new(
        conn: T::Stream,
        service: ServerServiceConfig,
        heartbeat_interval: u64,
        service_event_tx: mpsc::UnboundedSender<ServerServiceEvent>,
    ) -> ControlChannelHandle<T> {
        // Create a shutdown channel
        let (shutdown_tx, shutdown_rx) = broadcast::channel::<bool>(1);

        // Store data channels
        let (data_ch_tx, data_ch_rx) = mpsc::channel(CHAN_SIZE * 2);

        // Store data channel creation requests
        let (data_ch_req_tx, data_ch_req_rx) = mpsc::unbounded_channel();

        // Cache some data channels for later use
        let pool_size = match service.service_type {
            ServiceType::Tcp => TCP_POOL_SIZE,
            ServiceType::Udp => UDP_POOL_SIZE,
        };

        for _i in 0..pool_size {
            if let Err(e) = data_ch_req_tx.send(true) {
                error!("Failed to request data channel {}", e);
            };
        }

        // Report the service connected, with where a TCP service's visitors are
        // sent. A UDP service listens at `bind_addr` itself
        let (visitor_tx, visitor_rx) = mpsc::channel(CHAN_SIZE);
        let (pool_visitor_tx, pool_visitor_rx) = mpsc::channel(CHAN_SIZE);
        let _ = service_event_tx.send(match service.service_type {
            ServiceType::Tcp => {
                tokio::spawn(
                    request_data_channels(visitor_rx, data_ch_req_tx.clone(), pool_visitor_tx)
                        .instrument(Span::current()),
                );
                ServerServiceEvent::TcpConnected {
                    config: service.clone(),
                    visitor_tx,
                }
            }
            ServiceType::Udp => ServerServiceEvent::UdpConnected {
                config: service.clone(),
            },
        });

        let shutdown_rx_clone = shutdown_tx.subscribe();
        let bind_addr = service.bind_addr.clone();
        match service.service_type {
            ServiceType::Tcp => tokio::spawn(
                async move {
                    if let Err(e) = run_tcp_connection_pool::<T>(
                        pool_visitor_rx,
                        data_ch_rx,
                        data_ch_req_tx,
                        shutdown_rx_clone,
                    )
                    .await
                    .with_context(|| "Failed to run TCP connection pool")
                    {
                        error!("{:#}", e);
                    }
                }
                .instrument(Span::current()),
            ),
            ServiceType::Udp => tokio::spawn(
                async move {
                    if let Err(e) = run_udp_connection_pool::<T>(
                        bind_addr,
                        data_ch_rx,
                        data_ch_req_tx,
                        shutdown_rx_clone,
                    )
                    .await
                    .with_context(|| "Failed to run UDP connection pool")
                    {
                        error!("{:#}", e);
                    }
                }
                .instrument(Span::current()),
            ),
        };

        // Create the control channel
        let ch = ControlChannel::<T> {
            conn,
            shutdown_rx,
            data_ch_req_rx,
            heartbeat_interval,
        };

        // Run the control channel
        tokio::spawn(
            async move {
                if let Err(err) = ch.run().await {
                    error!("{:#}", err);
                }
            }
            .instrument(Span::current()),
        );

        ControlChannelHandle {
            _shutdown_tx: shutdown_tx,
            data_ch_tx,
            service,
            service_event_tx,
        }
    }
}

// Control channel, using T as the transport layer. P is TcpStream or UdpTraffic
struct ControlChannel<T: Transport> {
    conn: T::Stream,                               // The connection of control channel
    shutdown_rx: broadcast::Receiver<bool>,        // Receives the shutdown signal
    data_ch_req_rx: mpsc::UnboundedReceiver<bool>, // Receives visitor connections
    heartbeat_interval: u64,                       // Application-layer heartbeat interval in secs
}

impl<T: Transport> ControlChannel<T> {
    async fn write_and_flush(&mut self, data: &[u8]) -> Result<()> {
        write_and_flush(&mut self.conn, data)
            .await
            .with_context(|| "Failed to write control cmds")?;
        Ok(())
    }
    // Run a control channel
    #[instrument(skip_all)]
    async fn run(mut self) -> Result<()> {
        let create_ch_cmd = bincode::serialize(&ControlChannelCmd::CreateDataChannel).unwrap();
        let heartbeat = bincode::serialize(&ControlChannelCmd::HeartBeat).unwrap();

        // Wait for data channel requests and the shutdown signal
        loop {
            tokio::select! {
                val = self.data_ch_req_rx.recv() => {
                    match val {
                        Some(_) => {
                            if let Err(e) = self.write_and_flush(&create_ch_cmd).await {
                                error!("{:#}", e);
                                break;
                            }
                        }
                        None => {
                            break;
                        }
                    }
                },
                _ = time::sleep(Duration::from_secs(self.heartbeat_interval)), if self.heartbeat_interval != 0 => {
                            if let Err(e) = self.write_and_flush(&heartbeat).await {
                                error!("{:#}", e);
                                break;
                            }
                }
                // Wait for the shutdown signal
                _ = self.shutdown_rx.recv() => {
                    break;
                }
            }
        }

        info!("Control channel shutdown");

        Ok(())
    }
}

fn tcp_listen_and_send(
    addr: String,
    visitor_tx: mpsc::Sender<Box<dyn AsyncStream>>,
    mut shutdown_rx: broadcast::Receiver<bool>,
) {
    tokio::spawn(async move {
        let l = retry_notify_with_deadline(listen_backoff(),  || async {
            Ok(TcpListener::bind(&addr).await?)
        }, |e, duration| {
            error!("{:#}. Retry in {:?}", e, duration);
        }, &mut shutdown_rx).await
        .with_context(|| "Failed to listen for the service");

        let l: TcpListener = match l {
            Ok(v) => v,
            Err(e) => {
                error!("{:#}", e);
                return;
            }
        };

        info!("Listening at {}", &addr);

        // Retry at least every 1s
        let mut backoff = ExponentialBackoff {
            max_interval: Duration::from_secs(1),
            max_elapsed_time: None,
            ..Default::default()
        };

        // Wait for visitors and the shutdown signal
        loop {
            tokio::select! {
                val = l.accept() => {
                    match val {
                        Err(e) => {
                            // `l` is a TCP listener so this must be a IO error
                            // Possibly a EMFILE. So sleep for a while
                            error!("{}. Sleep for a while", e);
                            if let Some(d) = backoff.next_backoff() {
                                time::sleep(d).await;
                            } else {
                                // This branch will never be reached for current backoff policy
                                error!("Too many retries. Aborting...");
                                break;
                            }
                        }
                        Ok((incoming, addr)) => {
                            backoff.reset();

                            debug!("New visitor from {}", addr);

                            // Send the visitor to the client
                            if visitor_tx.send(Box::new(incoming)).await.is_err() {
                                // An error indicates the control channel is broken
                                // So break the loop
                                break;
                            }
                        }
                    }
                },
                _ = shutdown_rx.recv() => {
                    break;
                }
            }
        }

        info!("TCPListener shutdown");
    }.instrument(Span::current()));
}

// For every visitor, request to create a data channel, then send the visitor
// to the connection pool. Stops once the control channel is gone
async fn request_data_channels(
    mut visitor_rx: mpsc::Receiver<Box<dyn AsyncStream>>,
    data_ch_req_tx: mpsc::UnboundedSender<bool>,
    pool_visitor_tx: mpsc::Sender<Box<dyn AsyncStream>>,
) {
    loop {
        let visitor = tokio::select! {
            visitor = visitor_rx.recv() => match visitor {
                Some(visitor) => visitor,
                None => break,
            },
            _ = data_ch_req_tx.closed() => break,
        };
        if data_ch_req_tx.send(true).is_err() {
            // An error indicates the control channel is broken
            break;
        }
        if pool_visitor_tx.send(visitor).await.is_err() {
            break;
        }
    }
}

#[instrument(skip_all)]
async fn run_tcp_connection_pool<T: Transport>(
    mut visitor_rx: mpsc::Receiver<Box<dyn AsyncStream>>,
    mut data_ch_rx: mpsc::Receiver<T::Stream>,
    data_ch_req_tx: mpsc::UnboundedSender<bool>,
    mut shutdown_rx: broadcast::Receiver<bool>,
) -> Result<()> {
    let cmd = bincode::serialize(&DataChannelCmd::StartForwardTcp).unwrap();

    'pool: loop {
        // Wait for a visitor and the shutdown signal
        let mut visitor = tokio::select! {
            visitor = visitor_rx.recv() => match visitor {
                Some(visitor) => visitor,
                None => break 'pool,
            },
            _ = shutdown_rx.recv() => break 'pool,
        };
        loop {
            if let Some(mut ch) = data_ch_rx.recv().await {
                if write_and_flush(&mut ch, &cmd).await.is_ok() {
                    tokio::spawn(async move {
                        let _ = copy_bidirectional(&mut ch, &mut visitor).await;
                    });
                    break;
                } else {
                    // Current data channel is broken. Request for a new one
                    if data_ch_req_tx.send(true).is_err() {
                        break 'pool;
                    }
                }
            } else {
                break 'pool;
            }
        }
    }

    info!("Shutdown");
    Ok(())
}

#[instrument(skip_all)]
async fn run_udp_connection_pool<T: Transport>(
    bind_addr: String,
    mut data_ch_rx: mpsc::Receiver<T::Stream>,
    _data_ch_req_tx: mpsc::UnboundedSender<bool>,
    mut shutdown_rx: broadcast::Receiver<bool>,
) -> Result<()> {
    // TODO: Load balance

    let l = retry_notify_with_deadline(
        listen_backoff(),
        || async { Ok(UdpSocket::bind(&bind_addr).await?) },
        |e, duration| {
            warn!("{:#}. Retry in {:?}", e, duration);
        },
        &mut shutdown_rx,
    )
    .await
    .with_context(|| "Failed to listen for the service")?;

    info!("Listening at {}", &bind_addr);

    let cmd = bincode::serialize(&DataChannelCmd::StartForwardUdp).unwrap();

    // Receive one data channel
    let mut conn = data_ch_rx
        .recv()
        .await
        .ok_or_else(|| anyhow!("No available data channels"))?;
    write_and_flush(&mut conn, &cmd).await?;

    let mut buf = [0u8; UDP_BUFFER_SIZE];
    loop {
        tokio::select! {
            // Forward inbound traffic to the client
            val = l.recv_from(&mut buf) => {
                let (n, from) = val?;
                UdpTraffic::write_slice(&mut conn, from, &buf[..n]).await?;
            },

            // Forward outbound traffic from the client to the visitor
            hdr_len = conn.read_u8() => {
                let t = UdpTraffic::read(&mut conn, hdr_len?).await?;
                l.send_to(&t.data, t.from).await?;
            }

            _ = shutdown_rx.recv() => {
                break;
            }
        }
    }

    debug!("UDP pool dropped");

    Ok(())
}
