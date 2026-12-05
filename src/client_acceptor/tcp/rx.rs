use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use tokio::{io::AsyncReadExt, net::tcp::OwnedReadHalf};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

use crate::{
    Result,
    bus::{Event, EventBus},
    client_acceptor::tcp::TcpVirtualPortGuard,
    config::PortForwardRule,
};

/// Rx / read half of a TCP client connection handler.
/// Receives packets from the TCP client and sends them onto the event bus.
pub struct TcpClientRx {
    pub(super) stream: OwnedReadHalf,
    pub(super) bus: EventBus,
    pub(super) peer: SocketAddr,
    pub(super) virtual_port: Arc<TcpVirtualPortGuard>,
    pub(super) port_forward_rule: PortForwardRule,
    pub(super) token: CancellationToken,
}

impl TcpClientRx {
    #[instrument(name = "tcp_client_rx", skip_all, fields(client_addr = %self.peer, assigned_port = %self.virtual_port.virtual_port()))]
    pub async fn run_loop(mut self) {
        info!(
            "Client receiver started. Applied port forward rule: {}",
            self.port_forward_rule
        );

        let mut rx_buf = [0; 1024 * 64];

        loop {
            tokio::select! {
                res = self.stream.read(&mut rx_buf) => {
                    let packet = match res {
                        Ok(0) => {
                            debug!("Connection closed. Closing stream.");
                            self.token.cancel();
                            break;
                        }
                        Ok(p) => &rx_buf[..p],
                        Err(e) => {
                            warn!("Error reading from stream. Error: {e}");
                            continue;
                        }
                    };
                    if let Err(e) = self.process_packet(packet) {
                        warn!("Failed to process packet. Error: {e}");
                    }
                }
                _ = self.token.cancelled() => {
                    break;
                }
            }
        }

        info!("Client receiver stopped.");
    }

    fn process_packet(&self, packet: &[u8]) -> Result<()> {
        debug!("Received {}-byte packet", packet.len());

        let raw_packet = Bytes::copy_from_slice(packet);

        self.bus.send(Event::LocalOutboundPacket(
            self.port_forward_rule.clone(),
            self.virtual_port.virtual_port(),
            raw_packet,
        ))
    }
}
