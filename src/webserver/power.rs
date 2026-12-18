use std::{fmt::Display, str::FromStr};

use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use serde::Deserialize;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::{info, instrument, warn};

use crate::{ErrorKind, Result, result::Error};

#[derive(Debug, Clone, Copy, Deserialize)]
enum PowerAction {
    Shutdown,
    Restart,
}

impl Display for PowerAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl FromStr for PowerAction {
    type Err = Error;
    fn from_str(s: &str) -> std::prelude::v1::Result<Self, Self::Err> {
        match s {
            "shutdown" => Ok(PowerAction::Shutdown),
            "restart" => Ok(PowerAction::Restart),
            s => Err(Error::new(ErrorKind::FromStr(
                format!("Unrecognised power action '{s}'").into(),
            ))),
        }
    }
}

pub(super) fn build_power_api_router(root_token: CancellationToken) -> Router {
    Router::new()
        .route("/power/{action}", get(power_api_handler))
        .with_state(root_token)
}

/// Service a power API URL request.
/// Expects URL path format `/power/{action}` where `action` parses into a [PowerAction].
pub(super) async fn power_api_handler(
    action: Path<String>,
    State(root_token): State<CancellationToken>,
) -> impl IntoResponse {
    let action: PowerAction = match action.parse() {
        Ok(ok) => ok,
        Err(e) => return e.into_response(),
    };

    let res = match service_power_api_request(action, root_token).await {
        Ok(res) => res,
        Err(e) => return e.into_response(),
    };

    let body = json!({ "success": true, "msg": res });

    (StatusCode::OK, body.to_string()).into_response()
}

#[instrument(name = "power_api")]
async fn service_power_api_request(
    action: PowerAction,
    root_token: CancellationToken,
) -> Result<&'static str> {
    info!("Servicing power API request.");

    match action {
        PowerAction::Shutdown => {
            info!("Shutdown requested.");
            root_token.cancel();

            Ok("Shutdown triggered. Client will exit shortly.")
        }
        PowerAction::Restart => {
            info!("Restart requested.");
            warn!("Restart unsupported. returning OK.");
            Ok("Restart triggered, but is currently a NoOp.")
        }
    }
}
