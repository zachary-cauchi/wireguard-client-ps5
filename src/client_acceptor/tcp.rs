pub mod rx;
pub mod tx;

use std::collections::VecDeque;
use std::fmt::Display;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::{Arc, RwLock};

use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tracing::{Level, debug, info, instrument, trace, warn};

use crate::bus::{Event, EventBus};
use crate::client_acceptor::tcp::{rx::TcpClientRx, tx::TcpClientTx};
use crate::config::PortForwardRule;
use crate::result::{Error, WrapWithMsg};
use crate::types::{Protocol, VirtualPort};
use crate::{ErrorKind, Result};

/// Handles spawning of TCP streams from incoming connections and outbound events.
/// Assigns a virtual port to the connection and forwards them through the event bus.
pub struct TcpClientsSubsystem {
    /// Modify to either manage more than one rule, or spawn tasks for each.
    port_forward_rule: PortForwardRule,
    socket: TcpListener,
    bus: EventBus,
    virtual_port_pool: TcpPortPool,
}

impl TcpClientsSubsystem {
    pub async fn new(bus: EventBus, port_forward_rule: PortForwardRule) -> Result<Self> {
        if port_forward_rule.protocol != Protocol::Tcp {
            return Err(Error::new(ErrorKind::BadValue("Non-TCP rule supplied")));
        }

        let socket = TcpListener::bind(port_forward_rule.source_addr).await?;
        let virtual_port_pool = TcpPortPool::new();

        Ok(Self {
            socket,
            bus,
            port_forward_rule,
            virtual_port_pool,
        })
    }

    #[instrument(name = "tcp_clients", skip_all, err(level = Level::ERROR))]
    pub async fn run_loop(self, token: CancellationToken) -> Result<()> {
        info!("TCP CLIENTS - Started.");

        loop {
            tokio::select! {
                res = self.socket.accept() => {
                    let token = token.clone();
                    let process_res = match res {
                        Ok((socket, addr)) => self.process_socket(socket, addr, token).await,
                        Err(e) => {
                            warn!("Error accepting TCP connection. Error: {e}");
                            continue;
                        },
                    };

                    if let Err(e) = process_res {
                        warn!("Failed to process socket. Error: {e}");
                    }
                }
                _ = token.cancelled() => {
                    info!("Cancellation triggered. Exiting.");
                    break;
                }
            }
        }

        info!("TCP CLIENTS - Stopped.");

        Ok(())
    }

    /// Performs the following steps for a given socket:
    ///
    /// * Assign a new virtual port from the port pool.
    /// * Split the stream into a read half and a write half.
    /// * Spawn two subsystems, each responsible for one half of the stream.
    /// * Notify the event bus of the new connected client.
    ///
    #[instrument(skip_all, fields(peer = %peer))]
    async fn process_socket(
        &self,
        stream: TcpStream,
        peer: SocketAddr,
        token: CancellationToken,
    ) -> Result<()> {
        debug!("Spawning TCP stream handler");

        let assigned_virtual_port = self
            .virtual_port_pool
            .next()
            .context("Selecting virtual TCP port")?;
        let assigned_virtual_port = Arc::new(assigned_virtual_port);

        debug!("Assigning virtual port {assigned_virtual_port}.");

        let (read_half, write_half) = stream.into_split();
        let child_token = token.child_token();

        let connected_event = Event::ClientConnected(
            self.port_forward_rule.clone(),
            assigned_virtual_port.virtual_port(),
        );

        let tx = TcpClientTx {
            stream: write_half,
            bus_receiver: self.bus.subscribe(),
            peer,
            virtual_port: assigned_virtual_port.clone(),
            token: child_token.clone(),
        };

        let rx = TcpClientRx {
            stream: read_half,
            bus: self.bus.clone(),
            peer,
            port_forward_rule: self.port_forward_rule.clone(),
            virtual_port: assigned_virtual_port,
            token: child_token,
        };

        self.bus.send(connected_event)?;

        tokio::spawn(async move { tx.run_loop().await });
        tokio::spawn(async move { rx.run_loop().await });

        Ok(())
    }
}

/// Guard around a [VirtualPort] which releases it to its parent pool on drop.
#[derive(Clone)]
pub struct TcpVirtualPortGuard {
    parent_pool: TcpPortPool,
    virtual_port: VirtualPort,
}

impl TcpVirtualPortGuard {
    fn virtual_port(&self) -> VirtualPort {
        self.virtual_port
    }
}

impl Display for TcpVirtualPortGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.virtual_port)
    }
}

impl Drop for TcpVirtualPortGuard {
    fn drop(&mut self) {
        self.parent_pool.release(self.virtual_port).unwrap()
    }
}

/// Represents a pool of available ports for assignment.
#[derive(Clone)]
pub struct TcpPortPool {
    inner: Arc<RwLock<TcpPortPoolInner>>,
}

impl TcpPortPool {
    pub const PORT_RANGE: Range<u16> = 60001u16..60019u16;

    pub fn new() -> Self {
        let inner = TcpPortPoolInner::new(Self::PORT_RANGE);

        Self {
            inner: Arc::new(RwLock::new(inner)),
        }
    }

    pub fn next(&self) -> Result<TcpVirtualPortGuard> {
        let virtual_port = self.inner.write()?.next()?;
        Ok(TcpVirtualPortGuard {
            parent_pool: self.clone(),
            virtual_port,
        })
    }

    fn release(&self, port: VirtualPort) -> Result<()> {
        self.inner.write()?.release(port)
    }
}

struct TcpPortPoolInner {
    queue: VecDeque<u16>,
    port_range: Range<u16>,
}

impl TcpPortPoolInner {
    pub fn new(range: Range<u16>) -> Self {
        Self {
            queue: VecDeque::from_iter(range.clone()),
            port_range: range,
        }
    }

    pub fn next(&mut self) -> Result<VirtualPort> {
        self.queue
            .pop_front()
            .map(|p| VirtualPort(Protocol::Tcp, p))
            .ok_or(Error::new(ErrorKind::PortPoolExhausted))
    }

    pub fn release(&mut self, port: VirtualPort) -> Result<()> {
        if !self.port_range.contains(&port.1) {
            return Err(Error::new(ErrorKind::BadValue("port outside range")));
        } else if port.0 != Protocol::Tcp {
            return Err(Error::new(ErrorKind::BadValue("wrong protocol")));
        } else if self.queue.contains(&port.1) {
            return Err(Error::new(ErrorKind::BadValue("port already in pool")));
        }

        self.queue.push_back(port.1);

        trace!("Virtual port '{port}' released.");

        Ok(())
    }
}
