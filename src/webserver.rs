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
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, trace, warn};

use crate::{
    Result,
    bus::{Event, EventBus},
    config::{PortForwardRule, Protocol, VirtualPort},
    result::WrapWithMsg,
};

const BUS_VIEWER_HTML: &str = include_str!("../static/bus.html");

pub struct WebserverSubsystem {
    bus: EventBus,
}

impl WebserverSubsystem {
    pub fn new(bus: EventBus) -> Self {
        Self { bus }
    }

    #[instrument(name = "webserver", skip_all)]
    pub async fn run_subsystem(self, token: CancellationToken) -> Result<()> {
        info!("WEBSERVER - Started");

        if let Some(Err(e)) = token.run_until_cancelled_owned(self.run_webserver()).await {
            error!("Error returned by webserver. Error: {e}");
        }

        info!("WEBSERVER - Stopped");
        Ok(())
    }

    pub async fn run_webserver(&self) -> Result<()> {
        let bind_addr = SocketAddr::from(([0, 0, 0, 0], 60000));
        let listener = TcpListener::bind(bind_addr).await?;

        let router = Router::new()
            .route("/bus", get(async || Html::from(BUS_VIEWER_HTML)))
            .route("/bus-ws", any(bus_websocket))
            .with_state(self.bus.clone());

        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await?;

        Ok(())
    }
}

async fn bus_websocket(
    ws: WebSocketUpgrade,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    State(bus): State<EventBus>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| {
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
            // tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            // let event = Event::PacketToWG(bytes::Bytes::copy_from_slice(&[12, 12, 12, 23]));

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
    ClientConnected(PortForwardRule, VirtualPort),
    ClientDisconnected(VirtualPort),
    LocalOutboundPacket(PortForwardRule, VirtualPort, usize),
    LocalInboundPacket(VirtualPort, usize),
    PacketFromWG(IpAddr, Protocol, usize),
    PacketToWG(usize),
    DeviceReceivedNewPacket(Protocol),
}

impl From<Event> for ParsedEvent {
    fn from(value: Event) -> Self {
        use Event::*;

        match value {
            ClientConnected(pfr, vp) => Self::ClientConnected(pfr, vp),
            ClientDisconnected(vp) => Self::ClientDisconnected(vp),
            LocalOutboundPacket(pfr, vp, pkt) => Self::LocalOutboundPacket(pfr, vp, pkt.len()),
            LocalInboundPacket(vp, pkt) => Self::LocalInboundPacket(vp, pkt.len()),
            PacketFromWG(ipaddr, proto, pkt) => Self::PacketFromWG(ipaddr, proto, pkt.len()),
            PacketToWG(pkt) => Self::PacketToWG(pkt.len()),
            DeviceReceivedNewPacket(proto) => Self::DeviceReceivedNewPacket(proto),
        }
    }
}
