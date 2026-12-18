use std::{
    fmt::Display,
    marker::PhantomData,
    net::{SocketAddr, ToSocketAddrs},
};

use serde::{Deserialize, Serialize};

use crate::{ErrorKind, result::Error};

/// Packet/transport protocol type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Protocol {
    Tcp,
    Udp,
}

impl Display for Protocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let msg = match self {
            Self::Tcp => "TCP",
            Self::Udp => "UDP",
        };

        f.write_str(msg)
    }
}

impl Serialize for Protocol {
    fn serialize<S>(&self, serializer: S) -> std::prelude::v1::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

pub trait ProtocolType {
    fn protocol() -> Protocol;
}

macro_rules! protocol_struct {
    ($name:ident, $proto:expr, $display:literal) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub struct $name;

        impl ProtocolType for $name {
            #[inline]
            fn protocol() -> Protocol {
                $proto
            }
        }

        impl Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str($display)
            }
        }
    };
}

/// A virtual port on the virtual TCP/IP stack.
#[derive(Debug, Clone, Copy)]
pub struct NewVirtualPort<Proto> {
    pub port: u16,
    _marker: PhantomData<Proto>,
}

impl<Proto> Display for NewVirtualPort<Proto>
where
    Proto: ProtocolType,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", Proto::protocol(), self.port)
    }
}

protocol_struct!(Tcp, Protocol::Tcp, "TCP");
protocol_struct!(Udp, Protocol::Udp, "UDP");

pub type VirtualTcpPort = NewVirtualPort<Tcp>;
pub type VirtualUdpPort = NewVirtualPort<Udp>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct VirtualPort(pub Protocol, pub u16);

impl Display for VirtualPort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0, self.1)
    }
}

impl Serialize for VirtualPort {
    fn serialize<S>(&self, serializer: S) -> std::prelude::v1::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

/// Defines a port forwarding rule from the given source socket
/// to the destination socket, using the specified transport protocol.
#[derive(Debug, Clone, Deserialize)]
pub struct PortForwardRule {
    pub source_addr: SocketAddr,
    pub dest_addr: SocketAddr,
    pub protocol: Protocol,
}

impl Display for PortForwardRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.source_addr, self.dest_addr, self.protocol
        )
    }
}

impl Serialize for PortForwardRule {
    fn serialize<S>(&self, serializer: S) -> std::prelude::v1::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

impl PortForwardRule {
    pub fn try_new(
        source_addr: impl ToSocketAddrs,
        dest_addr: impl ToSocketAddrs,
        protocol: Protocol,
    ) -> crate::Result<Self> {
        let source_addr =
            source_addr
                .to_socket_addrs()?
                .next()
                .ok_or(Error::new(ErrorKind::BadValue(
                    "No source address returned",
                )))?;

        let dest_addr =
            dest_addr
                .to_socket_addrs()?
                .next()
                .ok_or(Error::new(ErrorKind::BadValue(
                    "No destination address returned",
                )))?;

        Ok(Self {
            source_addr,
            dest_addr,
            protocol,
        })
    }
}
