use std::net::IpAddr;

// use async_broadcast::{InactiveReceiver, Receiver, RecvError, Sender};
use bytes::Bytes;
use tokio::sync::broadcast;
use tracing::{instrument, warn};

use crate::{
    ErrorKind, Result,
    config::PortForwardRule,
    result::Error,
    types::{Protocol, VirtualPort},
};

/// A broadcast-based event bus for relaying network packets or events.
#[derive(Clone)]
pub struct EventBus {
    sender: broadcast::Sender<Event>,
    // keepalive: InactiveReceiver<Event>,
}

impl EventBus {
    pub const CHANNEL_CAPACITY: usize = 64;

    pub fn new() -> Self {
        let (sender, _) = broadcast::channel(Self::CHANNEL_CAPACITY);

        Self { sender }
    }

    pub fn subscribe(&self) -> BusReceiver {
        BusReceiver {
            receiver: self.sender.subscribe(),
        }
    }

    pub fn send(&self, event: Event) -> Result<()> {
        self.sender
            .send(event)
            .map_err(|_| Error::new(ErrorKind::BusClosed))?;
        Ok(())
    }
}

pub struct BusReceiver {
    receiver: broadcast::Receiver<Event>,
}

impl BusReceiver {
    /// Receive an event message, expecting a successfull response.
    /// Panics if the receiver is closed.
    #[instrument(name = "recv", skip_all)]
    pub async fn recv_or_panic(&mut self) -> Event {
        loop {
            match self.receiver.recv().await {
                Ok(event) => return event,
                // SAFETY: We never close this channel and we don't expose a way of doing so.
                Err(broadcast::error::RecvError::Closed) => {
                    unreachable!("Bus should not be closed.")
                }
                // SAFETY: We only have one sender for the whole channel and we disabled overflow,
                // so we can never receive this error.
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!("Receiver lagged by {n} packets.");
                }
            }
        }
    }

    pub async fn recv(&mut self) -> Result<Event> {
        Ok(self.receiver.recv().await?)
    }
}

#[derive(Debug, Clone)]
pub enum Event {
    /// A local client connected.
    ClientConnected(PortForwardRule, VirtualPort),
    /// A local client disconnected.
    ClientDisconnected(VirtualPort),
    /// A packet from a local client was received and needs to be routed through the virtual stack.
    LocalOutboundPacket(PortForwardRule, VirtualPort, Bytes),
    /// A packet from the virtual stack was received and needs to be routed to its respective local client.
    LocalInboundPacket(VirtualPort, Bytes),
    /// Packet received from the Wireguard peer.
    PacketFromWG(IpAddr, Protocol, Bytes),
    /// Packet going out to the Wireguard peer.
    PacketToWG(Bytes),
    /// Virtual interface device received new packets.
    DeviceReceivedNewPacket(Protocol),
}

// pub struct NewEventBus {
//     inner: HashMap<EventKey, (mpsc::Sender<Event>, Option<mpsc::Receiver<Event>>)>,
// }

// #[derive(Clone, Copy, Debug, Hash)]
// pub enum EventKey {
//     TcpClientConnected,
//     TcpClientDisconnected,
//     LocalOutboundPacket,
//     LocalInboundPacket,
//     PacketFromWG,
//     PacketToWG,
//     DeviceReceivedNewPacket(Protocol),
// }
