use std::{net::SocketAddr, sync::Arc};

use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tracing::{Level, debug, info, instrument, trace, warn};

use crate::{
    Result,
    bus::{BusReceiver, Event},
    client_acceptor::udp::UdpPortPool,
    types::{Protocol, VirtualPort},
};

pub struct UdpTxSubsystem {
    pub(super) socket: Arc<UdpSocket>,
    pub(super) bus: BusReceiver,
    pub(super) port_pool: UdpPortPool,
}

impl UdpTxSubsystem {
    pub async fn run_loop(mut self, token: CancellationToken) -> Result<()> {
        info!("UDP CLIENTS TX - Started.");

        loop {
            tokio::select! {
                event = self.bus.recv_or_panic() => {
                    if let Err(e) = self.process_event(event).await {
                        warn!("Failed to process event. Error: {e}");
                        continue;
                    }
                }
                _ = token.cancelled() => {
                    debug!("Cancellation caught. Exiting.");
                    break;
                }
            }
        }

        info!("UDP CLIENTS TX - Stopped.");

        Ok(())
    }

    /// Process inbound packets which need to be forwarded to a peer.
    #[instrument(skip_all, err(level = Level::ERROR))]
    async fn process_event(&mut self, event: Event) -> Result<()> {
        let (port, datagram) = match event {
            Event::LocalInboundPacket(VirtualPort(Protocol::Udp, port), datagram) => {
                (port, datagram)
            }
            _ => return Ok(()),
        };

        let Some(peer) = self.port_pool.get_peer_address(port)? else {
            return Ok(());
        };

        self.socket.writable().await?;

        self.send_full_slice(peer, &datagram).await?;

        Ok(())
    }

    /// Send all bytes in the given datagram to the peer client.
    /// If not all the packet was sent, then a sub-slice is made over the remaining bytes
    /// and that slice is sent, repeating this process until the full original datagram is sent.
    async fn send_full_slice(&self, peer: SocketAddr, datagram: &[u8]) -> Result<()> {
        let mut pending_bytes = datagram;

        while !pending_bytes.is_empty() {
            let sent_bytes_count = self.socket.send_to(pending_bytes, peer).await?;

            trace!("Sent {sent_bytes_count} bytes.");

            pending_bytes = pending_bytes.split_at(sent_bytes_count).1;
        }

        trace!("Datagram sent successfully.");

        Ok(())
    }
}
