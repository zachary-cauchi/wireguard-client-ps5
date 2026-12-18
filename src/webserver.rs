pub mod bus;
pub mod pages;
pub mod power;

use std::net::SocketAddr;

use axum::{Router, response::Html, routing::get};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, instrument};

use crate::{
    Result,
    bus::EventBus,
    webserver::{bus::build_bus_viewer_router, pages::INDEX_HTML, power::build_power_api_router},
};

pub struct WebserverSubsystem {
    bus: EventBus,
    root_token: CancellationToken,
}

impl WebserverSubsystem {
    pub fn new(bus: EventBus, root_token: CancellationToken) -> Self {
        Self { bus, root_token }
    }

    #[instrument(name = "webserver", skip_all)]
    pub async fn run_subsystem(self) -> Result<()> {
        info!("WEBSERVER - Started");

        if let Some(Err(e)) = self
            .root_token
            .clone()
            .run_until_cancelled_owned(self.run_webserver())
            .await
        {
            error!("Error returned by webserver. Error: {e}");
        }

        info!("WEBSERVER - Stopped");
        Ok(())
    }

    pub async fn run_webserver(&self) -> Result<()> {
        let bind_addr = SocketAddr::from(([0, 0, 0, 0], 60000));
        let listener = TcpListener::bind(bind_addr).await?;

        let bus_router = build_bus_viewer_router(self.bus.clone());
        let power_api_router = build_power_api_router(self.root_token.clone());

        let main_router = Router::new()
            .route("/", get(async || Html::from(INDEX_HTML)))
            .merge(bus_router)
            .merge(power_api_router);

        axum::serve(
            listener,
            main_router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await?;

        Ok(())
    }
}
