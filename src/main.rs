pub mod bus;
pub mod client_acceptor;
pub mod config;
pub mod logging;
pub mod result;
pub mod tunnel;
pub mod types;
pub mod virtual_device;
pub mod virtual_interface;
pub mod webserver;

use std::sync::Arc;

use ps5::{Toast, payload::exit};
use ps5_std_rt as _;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

pub use crate::result::{ErrorKind, Result};
use crate::{
    bus::EventBus,
    client_acceptor::{tcp::TcpClientsSubsystem, udp::UdpClientsSubystemsBuilder},
    config::{Config, get_config},
    logging::Ps5LoggingBuilder,
    result::WrapWithMsg,
    tunnel::Tunnel,
    types::{PortForwardRule, Protocol},
    virtual_device::VirtualDevice,
    virtual_interface::{tcp::TcpVirtualInterface, udp::UdpVirtualInterface},
    webserver::WebserverSubsystem,
};

#[tokio::main]
async fn main() {
    let config = match get_config() {
        Ok(c) => Arc::new(c),
        Err(e) => {
            klog_log!("Config parse failed. Error: {e}");

            Toast::new("Config parse failed.")
                .sub("Check config and rerun.")
                .send()
                .unwrap();

            exit(1);
        }
    };

    Ps5LoggingBuilder::new()
        .with_klog_level(config.general.klog_level)
        .with_std_level(config.general.std_level)
        .install_global()
        .expect("Global logging set up successfully");

    if let Err(e) = main_loop(config).await {
        if let ErrorKind::PendingConfig = e.kind() {
            error!("No app configuration found. Add one, then rerun.");

            Toast::new("No app config found.")
                .sub("App config needed.")
                .send()
                .unwrap();
        } else {
            error!("Error from main loop. Error: {}", e);
        }

        return;
    }
}

async fn main_loop(config: Arc<Config>) -> Result<()> {
    info!("Initialising Wireguard client.");

    Toast::new("Initialising Wireguard client.").send()?;

    info!("Config file loaded.");

    let bus = EventBus::new();
    let tunnel = Tunnel::init(config.clone(), bus.clone())
        .await
        .context("Initialising Wireguard tunnel")?;
    let tunnel = Arc::new(tunnel);

    info!("Tunnel initialised.");

    let tcp_virtual_device = VirtualDevice::new(Protocol::Tcp, config.general.mtu, bus.clone());
    let udp_virtual_device = VirtualDevice::new(Protocol::Udp, config.general.mtu, bus.clone());

    let tcp_virtual_interface = TcpVirtualInterface::new(
        config.interface.address.ip_addr,
        &config.port_forward_rule,
        bus.clone(),
        tcp_virtual_device,
    );

    let udp_virtual_interface = UdpVirtualInterface::new(
        config.interface.address.ip_addr,
        &config.port_forward_rule,
        bus.clone(),
        udp_virtual_device,
    )?;

    let token = CancellationToken::new();

    let mut tasks = spawn_tasks(
        &tunnel,
        bus,
        &config.port_forward_rule,
        tcp_virtual_interface,
        udp_virtual_interface,
        token.clone(),
    )
    .await?;

    info!("Tasks started.");

    if let Err(e) = tasks.join_next().await.unwrap() {
        error!("Error occurred in task. Error: {e}");
    }

    token.cancel();

    tasks
        .join_all()
        .await
        .into_iter()
        .filter_map(Result::err)
        .for_each(|e| error!("One task returned an error. Error: {e}"));

    info!("All tasks concluded. Exiting.");

    Ok(())
}

/// Spawn all main tasks.
async fn spawn_tasks(
    tunnel: &Arc<Tunnel>,
    bus: EventBus,
    port_forward_rules: &[PortForwardRule],
    tcp_virtual_interface: TcpVirtualInterface,
    udp_virtual_interface: UdpVirtualInterface,
    token: CancellationToken,
) -> Result<JoinSet<Result<()>>> {
    let mut tasks = JoinSet::new();

    {
        let bus = bus.clone();
        let token = token.clone();
        let subsystem = WebserverSubsystem::new(bus, token);
        tasks.spawn(async move { subsystem.run_subsystem().await });
    }

    {
        let tunnel = tunnel.clone();
        let token = token.clone();
        tasks.spawn(async move { tunnel.maintenance_subsystem().run_loop(token).await });
    }

    {
        let tunnel = tunnel.clone();
        let token = token.clone();
        tasks.spawn(async move { tunnel.rx_subsystem().run_loop(token).await });
    }

    {
        let tunnel = tunnel.clone();
        let token = token.clone();
        tasks.spawn(async move { tunnel.tx_subsystem().run_loop(token).await });
    }

    {
        let token = token.clone();
        tasks.spawn(async move { cancellation_task(token).await });
    }

    {
        let token = token.clone();
        tasks.spawn(async move { tcp_virtual_interface.run_loop(token).await });
    }

    {
        let token = token.clone();
        tasks.spawn(async move { udp_virtual_interface.run_loop(token).await });
    }

    for port_forward_rule in port_forward_rules {
        let bus = bus.clone();

        match port_forward_rule.protocol {
            Protocol::Tcp => {
                let token = token.clone();
                let subsystem =
                    TcpClientsSubsystem::new(bus.clone(), port_forward_rule.clone()).await?;
                tasks.spawn(async move { subsystem.run_loop(token).await });
            }
            Protocol::Udp => {
                let (tx, rx) = UdpClientsSubystemsBuilder::new(bus, port_forward_rule.clone())
                    .await?
                    .build_subsystems();

                let token_tx = token.clone();
                let token_rx = token.clone();

                tasks.spawn(async move { tx.run_loop(token_tx).await });
                tasks.spawn(async move { rx.run_loop(token_rx).await });
            }
        }
    }

    Ok(tasks)
}

/// Trigger cancellation if the program is alive for too long or on CTRL-C.
/// TODO: Replace `ctrl_c` detection with alternative.
async fn cancellation_task(token: CancellationToken) -> Result<()> {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("CTRL-C captured. Beginning shutdown.");
            token.cancel();
        }
        _ = token.cancelled() => {
            info!("Cancellation received. Shutting down.");
        }
    }
    Ok(())
}
