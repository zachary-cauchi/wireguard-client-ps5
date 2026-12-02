use std::net::IpAddr;

use async_broadcast::{InactiveReceiver, Receiver, RecvError, Sender};
use bytes::Bytes;
use tracing::instrument;

use crate::{
    Result,
    config::{PortForwardRule, Protocol, VirtualPort},
};

/// A broadcast-based event bus for relaying network packets or events.
#[derive(Clone)]
pub struct EventBus {
    sender: Sender<Event>,
    keepalive: InactiveReceiver<Event>,
}

impl EventBus {
    pub const CHANNEL_CAPACITY: usize = 64;

    pub fn new() -> Self {
        let (mut sender, receiver) = async_broadcast::broadcast(Self::CHANNEL_CAPACITY);

        // Disable overflow so we don't risk lagging and losing packets.
        sender.set_overflow(false);

        // We will always have a sender active so no need to await an active sender.
        sender.set_await_active(false);

        let keepalive = receiver.deactivate();

        Self { sender, keepalive }
    }

    pub fn subscribe(&self) -> BusReceiver {
        BusReceiver {
            receiver: self.keepalive.activate_cloned(),
        }
    }

    pub async fn send(&self, event: Event) -> Result<()> {
        self.sender.broadcast_direct(event).await?;
        Ok(())
    }

    pub fn send_blocking(&self, event: Event) -> Result<()> {
        self.sender.broadcast_blocking(event)?;
        Ok(())
    }
}

pub struct BusReceiver {
    receiver: Receiver<Event>,
}

impl BusReceiver {
    /// Receive an event message, expecting a successfull response.
    /// Panics if the receiver is closed.
    #[instrument(name = "recv", skip_all)]
    pub async fn recv_or_panic(&mut self) -> Event {
        loop {
            match self.receiver.recv_direct().await {
                Ok(event) => return event,
                // SAFETY: We never close this channel and we don't expose a way of doing so.
                Err(RecvError::Closed) => unreachable!("Bus should not be closed."),
                // SAFETY: We only have one sender for the whole channel and we disabled overflow,
                // so we can never receive this error.
                Err(RecvError::Overflowed(_)) => unreachable!("Overflow is disabled by the bus."),
            }
        }
    }

    pub async fn recv(&mut self) -> Result<Event> {
        Ok(self.receiver.recv_direct().await?)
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
