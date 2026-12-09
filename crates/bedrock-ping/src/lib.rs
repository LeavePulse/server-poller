//! Minecraft Bedrock server status, and the edition rule built on it. Shared
//! by server-poller (the catalog's numbers) and the LeavePulse launcher (what
//! a player sees), so both read a server the same way.
//!
//! A Bedrock server answers over one of two transports. Bedrock Dedicated
//! Server 26.x speaks only NetherNet: [`nethernet`] asks its TCP signaling
//! port. Geyser and older servers speak RakNet: the unconnected ping below.
//! [`ping`] asks both and says which answered.
//!
//! RakNet reference: <https://wiki.bedrock.dev/servers/raknet>
//!
//! Unconnected Ping (0x01):
//!   [u8 packet_id=0x01] [i64 client_time] [16 bytes magic] [i64 client_guid]
//!
//! Unconnected Pong (0x1c):
//!   [u8 packet_id=0x1c] [i64 client_time] [i64 server_guid] [16 bytes magic]
//!   [u16 string_length] [string motd_payload]
//!
//! The MOTD payload is semicolon-delimited:
//!   Edition;MOTD1;Protocol;Version;Online;MaxPlayers;ServerUID;MOTD2;Gamemode;GamemodeNum;PortV4;PortV6

pub mod nethernet;

#[cfg(feature = "tokio")]
pub use nethernet::ping_nethernet;
use std::hash::{BuildHasher, Hasher};

/// The port a Bedrock server listens on unless it says otherwise.
pub const DEFAULT_PORT: u16 = 19132;

/// RakNet offline message magic bytes.
const RAKNET_MAGIC: [u8; 16] = [
    0x00, 0xff, 0xff, 0x00, 0xfe, 0xfe, 0xfe, 0xfe, 0xfd, 0xfd, 0xfd, 0xfd, 0x12, 0x34, 0x56, 0x78,
];

const UNCONNECTED_PING_ID: u8 = 0x01;
const UNCONNECTED_PONG_ID: u8 = 0x1c;

/// id(1) + time(8) + guid(8) + magic(16) + string length(2).
const PONG_HEADER: usize = 35;

/// How a Bedrock server answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum Transport {
    /// The TCP signaling port's join check (Bedrock Dedicated Server 26.x).
    Nethernet,
    /// An unconnected pong over UDP (Geyser, older servers).
    Raknet,
}

impl Transport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Transport::Nethernet => "nethernet",
            Transport::Raknet => "raknet",
        }
    }
}

/// A Bedrock server's status. Over NetherNet every field but the transport
/// may be empty: a release build answers its join check with no body.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub struct BedrockStatus {
    /// `MCPE` for Bedrock, `MCEE` for Education Edition.
    pub edition: String,
    pub motd: String,
    /// The second MOTD line; vanilla servers put the world name there.
    pub motd_line2: String,
    pub protocol: Option<i64>,
    pub version: String,
    pub online_players: Option<i64>,
    pub max_players: Option<i64>,
    pub gamemode: String,
    /// The IPv4 port the server says it listens on, when it says.
    pub port_v4: Option<u16>,
    /// Round trip of the ping that got this answer; 0 when parsed alone.
    pub latency_ms: u64,
    pub transport: Transport,
}

impl BedrockStatus {
    /// Whether it says more than that the server is up.
    pub fn has_details(&self) -> bool {
        !self.version.is_empty() || !self.motd.is_empty() || self.online_players.is_some()
    }
}

/// What a server was found to speak: the names server-service stores
/// (`hybrid` since its migration 0034; the old `java_bedrock` is refused).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum Edition {
    Java,
    Bedrock,
    /// A Java server that also answers Bedrock (Geyser and the like).
    Hybrid,
}

impl Edition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Edition::Java => "java",
            Edition::Bedrock => "bedrock",
            Edition::Hybrid => "hybrid",
        }
    }

    /// The edition rule: a server answering Java's status and Bedrock (over
    /// either transport) is hybrid; one answering only one side is that side;
    /// `None` when neither answered.
    pub fn from_answers(java: bool, bedrock: bool) -> Option<Edition> {
        match (java, bedrock) {
            (true, true) => Some(Edition::Hybrid),
            (true, false) => Some(Edition::Java),
            (false, true) => Some(Edition::Bedrock),
            (false, false) => None,
        }
    }
}

/// The port to probe a server's Bedrock side on: the one it is known to use,
/// else the default.
pub fn probe_port(bedrock_port: Option<u16>) -> u16 {
    bedrock_port.unwrap_or(DEFAULT_PORT)
}

/// Build the Unconnected Ping packet.
pub fn ping_packet() -> Vec<u8> {
    let mut packet = Vec::with_capacity(1 + 8 + 16 + 8);
    packet.push(UNCONNECTED_PING_ID);

    // Client alive time (current millis).
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    packet.extend_from_slice(&time.to_be_bytes());

    packet.extend_from_slice(&RAKNET_MAGIC);

    // Client GUID: random per ping, from std's per-process random hash keys.
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_i64(time);
    packet.extend_from_slice(&hasher.finish().to_be_bytes());

    packet
}

/// Parse an Unconnected Pong; `None` for anything else.
pub fn parse_pong(data: &[u8]) -> Option<BedrockStatus> {
    if data.len() < PONG_HEADER || data[0] != UNCONNECTED_PONG_ID {
        return None;
    }

    let string_len = u16::from_be_bytes([data[33], data[34]]) as usize;
    let payload = data.get(PONG_HEADER..PONG_HEADER + string_len)?;
    let motd_payload = String::from_utf8_lossy(payload);
    let parts: Vec<&str> = motd_payload.split(';').collect();

    // Need at least 6 fields for basic info.
    if parts.len() < 6 {
        return None;
    }
    let field = |index: usize| parts.get(index).copied().unwrap_or_default().to_owned();

    Some(BedrockStatus {
        edition: field(0),
        motd: field(1),
        protocol: parts[2].parse().ok(),
        version: field(3),
        online_players: parts[4].parse().ok(),
        max_players: parts[5].parse().ok(),
        motd_line2: field(7),
        gamemode: field(8),
        port_v4: parts.get(10).and_then(|port| port.parse().ok()),
        latency_ms: 0,
        transport: Transport::Raknet,
    })
}

/// Ask the Bedrock server at `host:port` over both transports at once,
/// waiting at most `timeout` in all. NetherNet's answer wins; RakNet's is
/// taken when NetherNet does not answer, or answers with no details and the
/// pong follows shortly. Errors are RakNet's when both fail (`TimedOut` for
/// silence), since a NetherNet refusal says less.
#[cfg(feature = "tokio")]
pub async fn ping(
    host: &str,
    port: u16,
    timeout: std::time::Duration,
) -> std::io::Result<BedrockStatus> {
    let started = std::time::Instant::now();
    let raknet = ping_raknet(host, port, timeout);
    tokio::pin!(raknet);
    let nethernet = tokio::select! {
        biased;
        nethernet = ping_nethernet(host, port, timeout) => nethernet,
        raknet_first = &mut raknet => match raknet_first {
            // A pong came first: NetherNet still gets the rest of the time.
            Ok(pong) => {
                let left = timeout.saturating_sub(started.elapsed());
                return Ok(match ping_nethernet(host, port, left).await {
                    Ok(status) if status.has_details() => status,
                    _ => pong,
                });
            }
            Err(_) => return ping_nethernet(host, port, timeout.saturating_sub(started.elapsed())).await,
        },
    };
    match nethernet {
        Ok(status) if status.has_details() => Ok(status),
        Ok(status) => {
            // Up, but bare: a Geyser answering both has a richer pong; wait a
            // little for it rather than the whole timeout.
            let grace = (started.elapsed() * 2).max(std::time::Duration::from_millis(150));
            let left = timeout.saturating_sub(started.elapsed()).min(grace);
            match tokio::time::timeout(left, raknet).await {
                Ok(Ok(pong)) => Ok(pong),
                _ => Ok(status),
            }
        }
        Err(_) => raknet.await,
    }
}

/// Ping the Bedrock server at `host:port` over RakNet only, waiting at most
/// `timeout` in all. A timeout is `ErrorKind::TimedOut`.
#[cfg(feature = "tokio")]
pub async fn ping_raknet(
    host: &str,
    port: u16,
    timeout: std::time::Duration,
) -> std::io::Result<BedrockStatus> {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
    use tokio::net::UdpSocket;

    let attempt = async {
        let target = tokio::net::lookup_host((host, port))
            .await?
            .next()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "no address"))?;
        // A socket of the target's own family: an IPv6 socket cannot send to
        // an IPv4 address everywhere.
        let local: SocketAddr = match target {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let socket = UdpSocket::bind(local).await?;
        socket.connect(target).await?;
        let sent = std::time::Instant::now();
        socket.send(&ping_packet()).await?;
        let mut buffer = [0u8; 2048];
        loop {
            let len = socket.recv(&mut buffer).await?;
            if let Some(mut status) = parse_pong(&buffer[..len]) {
                status.latency_ms = sent.elapsed().as_millis() as u64;
                return Ok(status);
            }
        }
    };
    tokio::time::timeout(timeout, attempt)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "bedrock ping timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pong(payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![UNCONNECTED_PONG_ID];
        packet.extend_from_slice(&0i64.to_be_bytes());
        packet.extend_from_slice(&1i64.to_be_bytes());
        packet.extend_from_slice(&RAKNET_MAGIC);
        packet.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        packet.extend_from_slice(payload);
        packet
    }

    #[test]
    fn test_build_ping_packet() {
        let packet = ping_packet();
        assert_eq!(packet.len(), 1 + 8 + 16 + 8);
        assert_eq!(packet[0], UNCONNECTED_PING_ID);
        assert_eq!(&packet[9..25], &RAKNET_MAGIC);
    }

    #[test]
    fn test_parse_pong_valid() {
        let status = parse_pong(&pong(
            b"MCPE;My Server;527;1.19.1;5;20;12345;Second Line;Survival;1;19132;19133;",
        ))
        .unwrap();
        assert_eq!(status.edition, "MCPE");
        assert_eq!(status.motd, "My Server");
        assert_eq!(status.protocol, Some(527));
        assert_eq!(status.version, "1.19.1");
        assert_eq!(status.online_players, Some(5));
        assert_eq!(status.max_players, Some(20));
        assert_eq!(status.motd_line2, "Second Line");
        assert_eq!(status.gamemode, "Survival");
        assert_eq!(status.port_v4, Some(19132));
    }

    #[test]
    fn test_parse_pong_too_short() {
        assert!(parse_pong(&[0x1c, 0, 0, 0]).is_none());
        let mut truncated = pong(b"MCPE;a;1;1;1;1;");
        truncated.truncate(truncated.len() - 3);
        assert!(parse_pong(&truncated).is_none());
    }

    #[test]
    fn test_parse_pong_wrong_id() {
        let mut pkt = vec![0x00; 35];
        pkt[0] = 0xFF;
        assert!(parse_pong(&pkt).is_none());
    }

    #[test]
    fn test_parse_pong_too_few_fields() {
        assert!(parse_pong(&pong(b"MCPE;Server;527")).is_none());
    }

    #[test]
    fn the_edition_rule() {
        assert_eq!(Edition::from_answers(true, true), Some(Edition::Hybrid));
        assert_eq!(Edition::from_answers(true, false), Some(Edition::Java));
        assert_eq!(Edition::from_answers(false, true), Some(Edition::Bedrock));
        assert_eq!(Edition::from_answers(false, false), None);
        assert_eq!(Edition::Hybrid.as_str(), "hybrid");
        assert_eq!(probe_port(None), 19132);
        assert_eq!(probe_port(Some(19200)), 19200);
    }

    #[tokio::test]
    async fn pings_a_server_on_loopback() {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut buffer = [0u8; 64];
            let (_, from) = server.recv_from(&mut buffer).await.unwrap();
            let reply = pong(b"MCPE;Local;800;1.21.50;0;10;1;World;Creative;1;19132;19133;");
            server.send_to(&reply, from).await.unwrap();
        });
        let status = ping("127.0.0.1", port, std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(status.transport, Transport::Raknet);
        assert_eq!(status.motd, "Local");
        assert_eq!(status.max_players, Some(10));
    }

    #[tokio::test]
    async fn silence_times_out() {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        let error = ping_raknet("127.0.0.1", port, std::time::Duration::from_millis(100))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        drop(server);
    }
}
