use std::{net::SocketAddr, sync::Arc};

use tokio::{io::AsyncWriteExt, net::tcp::OwnedWriteHalf};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, trace, warn};

use crate::{
    Result,
    bus::{BusReceiver, Event},
    client_acceptor::tcp::TcpVirtualPortGuard,
    result::WrapWithMsg,
};

/// Tx / write half of a TCP client connection handler.
/// Relays packets on the event bus from the virtual stack to the connected TCP client.
pub struct TcpClientTx {
    pub(super) stream: OwnedWriteHalf,
    pub(super) bus_receiver: BusReceiver,
    pub(super) peer: SocketAddr,
    pub(super) virtual_port: Arc<TcpVirtualPortGuard>,
    pub(super) token: CancellationToken,
}

impl TcpClientTx {
    #[instrument(name = "tcp_client_tx", skip_all, fields(client_addr = %self.peer, assigned_port = %self.virtual_port.virtual_port()))]
    pub async fn run_loop(mut self) {
        info!("Client transmitter started.");

        loop {
            tokio::select! {
                event = self.bus_receiver.recv_or_panic() => {
                    if let Err(e) = self.process_event(event).await {
                        warn!("Error occurred processing event ({e}).");
                    }
                }
                _ = self.token.cancelled() => {
                    break;
                }
            }
        }

        self.stream.forget();
        info!("Client transmitter stopped.");
    }

    async fn process_event(&mut self, event: Event) -> Result<()> {
        let virtual_port = self.virtual_port.virtual_port();

        match event {
            Event::LocalInboundTcpPacket(vp, packet) if vp == virtual_port => {
                trace!("Sending packet to client.");

                self.stream
                    .write_all(&packet)
                    .await
                    .context("Writing the packet to the peer stream")?;
            }
            Event::TcpClientDisconnected(vp) if vp == virtual_port => {
                debug!("Client disconnected from virtual interface. Closing TCP connection.");
                self.token.cancel();
            }
            _ => {}
        }

        Ok(())
    }
}
