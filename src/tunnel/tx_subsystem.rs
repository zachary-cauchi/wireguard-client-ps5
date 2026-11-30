use std::sync::Arc;

use boringtun::noise::TunnResult;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, warn};

use crate::Result;
use crate::bus::WgTx;
use crate::result::Error;
use crate::tunnel::{MAX_BUF_SIZE, Tunnel};

pub struct TxSubsystem {
    tunnel: Arc<Tunnel>,
    packet_queue: mpsc::Receiver<WgTx>,
}

impl TxSubsystem {
    pub(super) fn new(tunnel: Arc<Tunnel>, packet_queue: mpsc::Receiver<WgTx>) -> Self {
        Self {
            packet_queue,
            tunnel,
        }
    }

    #[instrument(name = "tx", skip_all)]
    pub async fn run_loop(mut self, token: CancellationToken) -> Result<()> {
        let mut tx_buf = [0u8; MAX_BUF_SIZE];

        info!("TX - Started.");

        loop {
            tokio::select! {
                packet_opt = self.packet_queue.recv() => {
                    let Some(packet) = packet_opt else {
                        error!("Wireguard Tx packet queue closed.");
                        break;
                    };

                    if let Err(e) = self.send_pkt(packet, &mut tx_buf).await {
                        warn!("Error sending packet to Wireguard peer. Error: {e}");
                    }
                }
                _ = token.cancelled() => {
                    debug!("Cancellation caught. exiting.");

                    break;
                }
            }
        }

        info!("TX - Stopped.");

        Ok(())
    }

    #[instrument(skip_all)]
    async fn send_pkt(&self, packet: WgTx, tx_buf: &mut [u8]) -> Result<()> {
        let slice = packet.as_ref();

        debug!("Preparing {}-byte packet for WG transmission.", slice.len());

        let tunn_result = self.tunnel.tunn.lock().await.encapsulate(slice, tx_buf);

        match tunn_result {
            TunnResult::WriteToNetwork(pkt) => {
                debug!("Packet encapsulated. Sending.");
                self.tunnel.endpoint.send_full_slice(pkt).await?;
            }
            TunnResult::Done => {
                debug!("No action taken for packet.");
            }
            TunnResult::Err(e) => {
                return Err(Error::from(e).with_msg("Error returned during encapsulation"));
            }
            _ => {
                warn!("Unexpected result from encapsulation.")
            }
        }

        Ok(())
    }
}
