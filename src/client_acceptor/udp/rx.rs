use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tracing::{Level, debug, info, instrument, trace, warn};

use crate::{
    Result,
    bus::{Event, EventBus},
    client_acceptor::udp::UdpPortPool,
    result::WrapWithMsg,
    types::PortForwardRule,
};

pub struct UdpRxSubsystem {
    pub(super) socket: Arc<UdpSocket>,
    pub(super) port_forward_rule: PortForwardRule,
    pub(super) bus: EventBus,
    pub(super) port_pool: UdpPortPool,
}

impl UdpRxSubsystem {
    pub async fn run_loop(self, token: CancellationToken) -> Result<()> {
        info!("UDP CLIENTS RX - Started.");

        let mut rx_buf = [0u8; 64 * 1024];

        loop {
            tokio::select! {
                res = self.socket.recv_from(&mut rx_buf) => {
                    let (byte_count, peer) = match res {
                        Ok(ok) => ok,
                        Err(e) => {
                            warn!("Failed to receive datagram from peer. Error: {e}");
                            continue;
                        }
                    };

                    let datagram = &rx_buf[0..byte_count];

                    if let Err(e) = self.recv_datagram(datagram, peer).await {
                        warn!("Failed to process datagram from peer {peer}. Error: {e}");
                        continue;
                    }
                }
                _ = token.cancelled() => {
                    debug!("Cancellation caught. Exiting.");
                    break;
                }
            }
        }

        info!("UDP CLIENTS RX - Stopped.");

        Ok(())
    }

    #[instrument(skip(self, datagram), err(level = Level::WARN))]
    async fn recv_datagram(&self, datagram: &[u8], peer: SocketAddr) -> Result<()> {
        let virtual_port = self
            .port_pool
            .next(&peer)
            .context("Assigning virtual port for peer")?;

        trace!(
            "Received {}-byte datagram. Assigned port: {virtual_port}",
            datagram.len()
        );

        self.port_pool
            .update_last_transmit(virtual_port)
            .context("Updating virtual port stats")?;

        self.bus.send(Event::LocalOutboundUdpPacket(
            self.port_forward_rule.clone(),
            virtual_port,
            Bytes::copy_from_slice(datagram),
        ))?;

        Ok(())
    }
}
