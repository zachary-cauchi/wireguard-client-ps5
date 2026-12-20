use std::net::{IpAddr, SocketAddr};

use axum::{
    Router,
    extract::{
        ConnectInfo, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    response::{Html, IntoResponse},
    routing::{any, get},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use tracing::{debug, error, instrument, trace, warn};

use crate::{
    Result,
    bus::{Event, EventBus},
    result::WrapWithMsg,
    types::{PortForwardRule, Protocol, VirtualTcpPort, VirtualUdpPort},
    webserver::pages::BUS_VIEWER_HTML,
};

/// Initialise the bus viewer web page and websocket API.
pub fn build_bus_viewer_router(bus: EventBus) -> Router {
    Router::new()
        .route("/bus", get(async || Html::from(BUS_VIEWER_HTML)))
        .route("/bus-ws", any(bus_websocket))
        .with_state(bus)
}

pub(super) async fn bus_websocket(
    ws: WebSocketUpgrade,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    State(bus): State<EventBus>,
) -> impl IntoResponse {
    ws.on_failed_upgrade(|e| error!("Failed to upgrade websocket. Error: {e}"))
        .on_upgrade(move |socket| {
            BusViewerSubsystem {
                ws: socket,
                peer,
                bus,
            }
            .run()
        })
}

struct BusViewerSubsystem {
    ws: WebSocket,
    peer: SocketAddr,
    bus: EventBus,
}

impl BusViewerSubsystem {
    #[instrument(name = "bus_websocket", skip_all, fields(peer = %self.peer))]
    pub async fn run(mut self) {
        match self.ws.protocol() {
            Some(protocol) => debug!("Connected to peer. Chosen protocol: {protocol:?}"),
            None => debug!("Connected to peer."),
        }

        let mut receiver = self.bus.subscribe();

        loop {
            let event = receiver.recv_or_panic().await;
            let timestamp = Utc::now();

            if let Err(e) = self.process_event(event, timestamp).await {
                warn!("Error sending bus event to websocket. Error: {e}");
            }
        }
    }

    async fn process_event(&mut self, event: Event, timestamp: DateTime<Utc>) -> Result<()> {
        let msg = WebsocketMsg {
            timestamp,
            event: event.into(),
        };

        trace!("Sending bus event msg {msg:?}");

        let payload = serde_json::to_string(&msg).context("Serialising event to JSON")?;

        self.ws
            .send(Message::Text(payload.into()))
            .await
            .context("Sending event msg to websocket")?;

        Ok(())
    }
}

#[derive(Debug, Serialize)]
struct WebsocketMsg {
    timestamp: DateTime<Utc>,
    event: ParsedEvent,
}

#[derive(Debug, Serialize)]
enum ParsedEvent {
    TcpClientConnected(PortForwardRule, VirtualTcpPort),
    TcpClientDisconnected(VirtualTcpPort),
    LocalOutboundTcpPacket(VirtualTcpPort, usize),
    LocalOutboundUdpPacket(PortForwardRule, VirtualUdpPort, usize),
    LocalInboundTcpPacket(VirtualTcpPort, usize),
    LocalInboundUdpPacket(VirtualUdpPort, usize),
    PacketFromWG(IpAddr, Protocol, usize),
    PacketToWG(usize),
    DeviceReceivedNewPacket(Protocol),
}

impl From<Event> for ParsedEvent {
    fn from(value: Event) -> Self {
        use Event::*;

        match value {
            TcpClientConnected(pfr, vp) => Self::TcpClientConnected(pfr, vp),
            TcpClientDisconnected(vp) => Self::TcpClientDisconnected(vp),
            LocalOutboundTcpPacket(vp, pkt) => Self::LocalOutboundTcpPacket(vp, pkt.len()),
            LocalOutboundUdpPacket(pfr, vp, pkt) => {
                Self::LocalOutboundUdpPacket(pfr, vp, pkt.len())
            }
            LocalInboundTcpPacket(vp, pkt) => Self::LocalInboundTcpPacket(vp, pkt.len()),
            LocalInboundUdpPacket(vp, pkt) => Self::LocalInboundUdpPacket(vp, pkt.len()),
            PacketFromWG(ipaddr, proto, pkt) => Self::PacketFromWG(ipaddr, proto, pkt.len()),
            PacketToWG(pkt) => Self::PacketToWG(pkt.len()),
            DeviceReceivedNewPacket(proto) => Self::DeviceReceivedNewPacket(proto),
        }
    }
}
