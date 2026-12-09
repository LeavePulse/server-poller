//! Bedrock status over NetherNet, the only transport of Bedrock Dedicated
//! Server since 26.x: the server port is a TCP HTTP signaling server (gameplay
//! is WebRTC over UDP), and `GET /v1/join` on it is the join check a client
//! makes first.
//!
//! Measured on BDS 1.26.70.3 (Linux release): `HTTP/1.1 200 OK`,
//! `Content-Type: application/json`, `Content-Length: 0`. Preview 1.26.70.20
//! was reported (py-mine/mcstatus#1220) to fill the body:
//! `{"name","protocol","version","level","players","maxPlayers","gameType"}`.
//! So a 200 with `application/json` means up, and every field is optional.
//!
//! The answer is untrusted: the whole response is capped at
//! [`MAX_RESPONSE_BYTES`] and read within the caller's timeout.

use crate::{BedrockStatus, Transport};

/// The join check a NetherNet client makes on the signaling port.
pub const JOIN_PATH: &str = "/v1/join";
/// The most of a response read; the documented answer is a few hundred bytes.
pub const MAX_RESPONSE_BYTES: usize = 16 * 1024;

/// The request sent to `host:port`.
pub fn join_request(host: &str, port: u16) -> String {
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    format!(
        "GET {JOIN_PATH} HTTP/1.1\r\nHost: {host}:{port}\r\nAccept: application/json\r\n\
         User-Agent: leavepulse-bedrock-ping\r\nConnection: close\r\n\r\n"
    )
}

/// Read a raw HTTP answer to [`join_request`]: `None` unless it is a 200 with
/// a JSON content type; the fields the body carries, when it carries any.
pub fn parse_join_response(raw: &[u8]) -> Option<BedrockStatus> {
    let split = raw.windows(4).position(|window| window == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..split]).ok()?;
    let mut body = &raw[split + 4..];
    let mut lines = head.split("\r\n");
    let mut status_line = lines.next()?.split_ascii_whitespace();
    if !status_line.next()?.starts_with("HTTP/1.") || status_line.next()? != "200" {
        return None;
    }
    let mut json = false;
    let mut chunked = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "content-type" => {
                json = value
                    .split(';')
                    .next()
                    .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"));
            }
            "content-length" => {
                if let Ok(length) = value.parse::<usize>() {
                    body = &body[..length.min(body.len())];
                }
            }
            "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
            _ => {}
        }
    }
    if !json {
        return None;
    }
    let mut status = BedrockStatus {
        edition: "MCPE".to_owned(),
        motd: String::new(),
        motd_line2: String::new(),
        protocol: None,
        version: String::new(),
        online_players: None,
        max_players: None,
        gamemode: String::new(),
        port_v4: None,
        latency_ms: 0,
        transport: Transport::Nethernet,
    };
    // A chunked body would need decoding for fields nobody has seen sent that
    // way; the answer still says the server is up.
    if chunked || body.is_empty() {
        return Some(status);
    }
    let Ok(serde_json::Value::Object(fields)) = serde_json::from_slice(body) else {
        return Some(status);
    };
    let text = |key: &str| {
        fields
            .get(key)
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .to_owned()
    };
    let number = |key: &str| fields.get(key).and_then(serde_json::Value::as_i64);
    status.motd = text("name");
    status.motd_line2 = text("level");
    status.version = text("version");
    status.protocol = number("protocol");
    status.online_players = number("players");
    status.max_players = number("maxPlayers");
    status.gamemode = number("gameType")
        .map(game_type_name)
        .unwrap_or_default()
        .to_owned();
    Some(status)
}

/// The game mode a `gameType` number stands for, named as RakNet pongs name it.
fn game_type_name(number: i64) -> &'static str {
    match number {
        0 => "Survival",
        1 => "Creative",
        2 => "Adventure",
        _ => "",
    }
}

/// Ask the NetherNet server at `host:port` for its join check, within
/// `timeout` in all. Not a 200 JSON answer is `ErrorKind::InvalidData`; a
/// timeout is `ErrorKind::TimedOut`.
#[cfg(feature = "tokio")]
pub async fn ping_nethernet(
    host: &str,
    port: u16,
    timeout: std::time::Duration,
) -> std::io::Result<BedrockStatus> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let attempt = async {
        let sent = std::time::Instant::now();
        let mut stream = tokio::net::TcpStream::connect((host, port)).await?;
        stream
            .write_all(join_request(host, port).as_bytes())
            .await?;
        let mut raw = Vec::with_capacity(512);
        let mut chunk = [0u8; 2048];
        loop {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            let room = MAX_RESPONSE_BYTES - raw.len();
            raw.extend_from_slice(&chunk[..read.min(room)]);
            if raw.len() >= MAX_RESPONSE_BYTES {
                break;
            }
        }
        let mut status = parse_join_response(&raw).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "not a NetherNet join answer",
            )
        })?;
        status.latency_ms = sent.elapsed().as_millis() as u64;
        Ok(status)
    };
    tokio::time::timeout(timeout, attempt).await.map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::TimedOut, "nethernet ping timed out")
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    /// BDS 1.26.70.3, Linux release, as captured on 2026-12-09.
    const RELEASE_ANSWER: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    /// The 404 the same server gives any other path.
    const NOT_FOUND: &[u8] = b"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: 9\r\nConnection: close\r\n\r\nNot Found";

    fn with_body(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[test]
    fn a_release_build_is_up_without_details() {
        let status = parse_join_response(RELEASE_ANSWER).unwrap();
        assert_eq!(status.transport, Transport::Nethernet);
        assert_eq!(status.edition, "MCPE");
        assert!(status.version.is_empty());
        assert_eq!(status.online_players, None);
    }

    #[test]
    fn the_preview_body_fills_the_status() {
        // The shape reported for preview 1.26.70.20 (py-mine/mcstatus#1220).
        let status = parse_join_response(&with_body(
            r#"{"name":"Dedicated Server","protocol":2235,"version":"1.26.70","level":"Bedrock level","players":0,"maxPlayers":10,"gameType":0}"#,
        ))
        .unwrap();
        assert_eq!(status.motd, "Dedicated Server");
        assert_eq!(status.motd_line2, "Bedrock level");
        assert_eq!(status.protocol, Some(2235));
        assert_eq!(status.version, "1.26.70");
        assert_eq!(status.online_players, Some(0));
        assert_eq!(status.max_players, Some(10));
        assert_eq!(status.gamemode, "Survival");
    }

    #[test]
    fn other_answers_are_not_nethernet() {
        assert!(parse_join_response(NOT_FOUND).is_none());
        assert!(
            parse_join_response(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n\r\n<html>")
                .is_none()
        );
        assert!(parse_join_response(b"SSH-2.0-OpenSSH_9.6\r\n").is_none());
        assert!(parse_join_response(b"").is_none());
    }

    #[test]
    fn a_body_of_wrong_types_or_garbage_still_says_up() {
        let status = parse_join_response(&with_body(r#"{"name":5,"players":"many"}"#)).unwrap();
        assert!(status.motd.is_empty());
        assert_eq!(status.online_players, None);
        assert!(parse_join_response(&with_body("not json")).is_some());
        assert!(parse_join_response(&with_body("[1,2]")).is_some());
    }

    #[test]
    fn the_body_stops_at_its_declared_length() {
        let mut raw = with_body(r#"{"name":"A"}"#);
        raw.extend_from_slice(b"trailing bytes");
        assert_eq!(parse_join_response(&raw).unwrap().motd, "A");
    }

    #[test]
    fn an_ipv6_host_is_bracketed() {
        assert!(join_request("::1", 19132).contains("Host: [::1]:19132\r\n"));
        assert!(join_request("example.org", 19132).contains("Host: example.org:19132\r\n"));
    }

    #[tokio::test]
    async fn pings_a_signaling_server_on_loopback() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 512];
            let read = stream.read(&mut request).await.unwrap();
            assert!(request[..read].starts_with(b"GET /v1/join HTTP/1.1\r\n"));
            stream.write_all(RELEASE_ANSWER).await.unwrap();
        });
        let status = ping_nethernet("127.0.0.1", port, std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(status.transport, Transport::Nethernet);
    }

    #[tokio::test]
    async fn an_endless_answer_is_cut_and_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 512];
            let _ = stream.read(&mut request).await;
            let junk = [b'x'; 4096];
            while stream.write_all(&junk).await.is_ok() {}
        });
        let error = ping_nethernet("127.0.0.1", port, std::time::Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }
}
