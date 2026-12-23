use crate::{
    allowlist,
    hub::{CLOSE_NORMAL, Client, Game, HOST_ID, Hub, Out, Place, counted_address},
};
use axum::{
    Router,
    extract::{
        ConnectInfo, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket, rejection::WebSocketUpgradeRejection},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout},
};

const PROTOCOL: u64 = 1;
const MAX_NAME: usize = 100;
const CLOSE_POLICY: u16 = 1008;
const CLOSE_TOO_BIG: u16 = 1009;
/// How long a write may take, and how long a closed socket has to answer.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSING_TIMEOUT: Duration = Duration::from_secs(2);

pub async fn serve(listener: TcpListener, hub: Arc<Hub>) -> std::io::Result<()> {
    tokio::spawn(sweep(hub.clone()));
    if let Some(source) = hub.config.allowlist.clone() {
        tokio::spawn(refresh(hub.clone(), source));
    }
    let app = Router::new().route("/", get(open)).route("/lobbies", get(lobbies)).with_state(hub);
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await
}

async fn sweep(hub: Arc<Hub>) {
    let shortest = hub.config.idle_timeout.min(hub.config.lobby_lifetime);
    let mut tick = tokio::time::interval(
        (shortest / 4).clamp(Duration::from_millis(10), Duration::from_secs(5)),
    );
    loop {
        tick.tick().await;
        hub.sweep();
    }
}

/// Reads the allowlist again and again. A failure keeps the last list, so lobbies go on
/// working while whatever serves the list is down.
async fn refresh(hub: Arc<Hub>, source: String) {
    loop {
        tokio::time::sleep(hub.config.allowlist_refresh).await;
        let (source, token) = (source.clone(), hub.config.allowlist_token.clone());
        let loaded =
            tokio::task::spawn_blocking(move || allowlist::load(&source, token.as_deref())).await;
        match loaded {
            Ok(Ok(list)) => hub.set_allowlist(list),
            Ok(Err(error)) => eprintln!("allowlist not refreshed, keeping the last one: {error}"),
            Err(_) => eprintln!("allowlist not refreshed, keeping the last one"),
        }
    }
}

async fn open(
    State(hub): State<Arc<Hub>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let upgrade = match upgrade {
        Ok(upgrade) => upgrade,
        Err(rejection) if headers.contains_key("upgrade") => return rejection.into_response(),
        // A plain request is a health check.
        Err(_) => return "ok".into_response(),
    };
    let named =
        hub.config.client_ip_header.as_ref().and_then(|name| client_address(&headers, name));
    let address = counted_address(named.unwrap_or(peer.ip()));
    if !hub.connect(address) {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let guard = Counted { hub: hub.clone(), address };
    upgrade
        // Larger than the limit, so a message just over it can be answered with 1009.
        .max_message_size(hub.config.max_message_bytes * 4)
        .on_upgrade(move |socket| async move {
            Session::new(guard).run(socket).await;
        })
}

/// Who is playing now, for the holder of the allowlist's token. Without a token there is no
/// such page.
async fn lobbies(State(hub): State<Arc<Hub>>, headers: HeaderMap) -> Response {
    let Some(token) = &hub.config.allowlist_token else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let given = headers.get("authorization").map(|value| value.as_bytes()).unwrap_or_default();
    if !same(given, format!("Bearer {token}").as_bytes()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    (
        [("content-type", "application/json"), ("cache-control", "no-store")],
        json!({ "lobbies": hub.open() }).to_string(),
    )
        .into_response()
}

/// Compares in a time that does not tell how much of a guess was right.
fn same(given: &[u8], expected: &[u8]) -> bool {
    given.len() == expected.len()
        && given.iter().zip(expected).fold(0, |difference, (a, b)| difference | (a ^ b)) == 0
}

/// The address the nearest proxy added: the last one. Earlier ones are the client's word.
fn client_address(headers: &HeaderMap, name: &str) -> Option<IpAddr> {
    let last = headers.get_all(name).iter().next_back()?.to_str().ok()?.rsplit(',').next()?.trim();
    last.parse().ok().or_else(|| last.parse::<SocketAddr>().ok().map(|address| address.ip()))
}

/// Gives the socket's count back when the socket is gone, however it ends.
struct Counted {
    hub: Arc<Hub>,
    address: IpAddr,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.hub.disconnect(self.address);
    }
}

struct Session {
    counted: Counted,
    client: Client,
    queue: tokio::sync::mpsc::Receiver<Out>,
    game: Option<Game>,
    place: Option<Place>,
    reported: bool,
    allowance: f64,
    allowance_at: Instant,
}

impl Session {
    fn new(counted: Counted) -> Self {
        let (client, queue) = Client::new();
        let allowance = f64::from(counted.hub.config.message_burst);
        Self {
            counted,
            client,
            queue,
            game: None,
            place: None,
            reported: false,
            allowance,
            allowance_at: Instant::now(),
        }
    }

    async fn run(mut self, mut socket: WebSocket) {
        let config = self.counted.hub.config.clone();
        let deadline = Instant::now() + config.unplaced_timeout;
        let mut heartbeat = interval_at(Instant::now() + config.heartbeat, config.heartbeat);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let dropped = self.client.dropped.clone();
        let mut alive = true;
        let ending = loop {
            tokio::select! {
                out = self.queue.recv() => match out {
                    Some(Out::Text(text)) => {
                        if !write(&mut socket, Message::text(text)).await { break None }
                    }
                    Some(Out::Close(code, reason)) => break Some((code, reason)),
                    None => break None,
                },
                message = socket.recv() => {
                    let Some(Ok(message)) = message else { break None };
                    alive = true;
                    let text = match message {
                        Message::Text(text) => Some(text),
                        Message::Binary(_) => None,
                        Message::Close(_) => break None,
                        Message::Ping(_) | Message::Pong(_) => continue,
                    };
                    if !self.allow() { break Some((CLOSE_POLICY, "too many messages")) }
                    if text.as_ref().is_some_and(|text| text.len() > config.max_message_bytes) {
                        break Some((CLOSE_TOO_BIG, "message too big"));
                    }
                    self.handle(text.as_deref());
                }
                _ = heartbeat.tick() => {
                    if !alive { break None }
                    alive = false;
                    if !write(&mut socket, Message::Ping(Default::default())).await { break None }
                }
                _ = sleep_until(deadline), if self.place.is_none() => {
                    break Some((CLOSE_POLICY, "idle"));
                }
                _ = dropped.notified() => break None,
            }
        };
        if let Some(place) = self.place.take() {
            self.counted.hub.leave(place, false);
        }
        if let Some((code, reason)) = ending {
            let frame = CloseFrame { code, reason: reason.into() };
            if write(&mut socket, Message::Close(Some(frame))).await {
                // Dropping the socket with input unread could lose the close frame.
                let _ = timeout(CLOSING_TIMEOUT, async {
                    while let Some(Ok(_)) = socket.recv().await {}
                })
                .await;
            }
        }
    }

    fn allow(&mut self) -> bool {
        let config = &self.counted.hub.config;
        let now = Instant::now();
        let earned =
            (now - self.allowance_at).as_secs_f64() * f64::from(config.messages_per_second);
        self.allowance = (self.allowance + earned).min(f64::from(config.message_burst));
        self.allowance_at = now;
        self.allowance -= 1.0;
        self.allowance >= 0.0
    }

    fn handle(&mut self, text: Option<&str>) {
        let message = text.and_then(|text| serde_json::from_str::<Value>(text).ok());
        let result = match message {
            Some(message) => self.request(&message),
            None => Err("bad_request"),
        };
        if let Err(reason) = result {
            self.client.send(json!({ "type": "error", "reason": reason }));
            if matches!(reason, "unsupported_protocol" | "unknown_key") {
                self.client.close(CLOSE_POLICY, reason);
            }
        }
    }

    fn request(&mut self, message: &Value) -> Result<(), &'static str> {
        const BAD: &str = "bad_request";
        let hub = self.counted.hub.clone();
        let kind = message["type"].as_str().ok_or(BAD)?;
        let Some(game) = &self.game else {
            if kind != "hello" {
                return Err(BAD);
            }
            if message["protocol"].as_u64().ok_or(BAD)? != PROTOCOL {
                return Err("unsupported_protocol");
            }
            let name = |field: &str| {
                message[field]
                    .as_str()
                    .filter(|text| text.chars().count() <= MAX_NAME)
                    .map(str::to_owned)
                    .ok_or(BAD)
            };
            let game = Game {
                key: name("key")?,
                environment: name("environment")?,
                version: name("version")?,
            };
            hub.limits(&game.key)?;
            self.game = Some(game);
            self.client.send(json!({ "type": "welcome", "protocol": PROTOCOL }));
            return Ok(());
        };
        match (kind, self.place) {
            ("host", None) => {
                let max_players = match message.get("max_players") {
                    None => None,
                    Some(value) => {
                        let players = value.as_u64().filter(|&players| players >= 2).ok_or(BAD)?;
                        Some(u32::try_from(players).unwrap_or(u32::MAX))
                    }
                };
                self.place = Some(hub.host(&self.client, game, max_players)?);
            }
            ("join", None) => {
                let code = message["code"].as_str().ok_or(BAD)?;
                self.place = Some(hub.join(&self.client, game, code, self.counted.address)?);
            }
            ("signal", Some(place)) => {
                let to = message["to"].as_u64().ok_or(BAD)?;
                hub.signal(place, to, message.get("data").ok_or(BAD)?)?;
            }
            ("connection", Some(place)) if place.id != HOST_ID && !self.reported => {
                let connected = match message["result"].as_str() {
                    Some("connected") => true,
                    Some("failed") => false,
                    _ => return Err(BAD),
                };
                self.reported = true;
                hub.count_connection(connected);
            }
            ("leave", Some(place)) => {
                self.client.close(CLOSE_NORMAL, "left");
                hub.leave(place, true);
            }
            _ => return Err(BAD),
        }
        Ok(())
    }
}

async fn write(socket: &mut WebSocket, message: Message) -> bool {
    matches!(timeout(WRITE_TIMEOUT, socket.send(message)).await, Ok(Ok(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_proxy_names_the_client() {
        let mut headers = HeaderMap::new();
        headers.append("x-forwarded-for", "9.9.9.9, 1.2.3.4".parse().unwrap());
        assert_eq!(client_address(&headers, "x-forwarded-for"), "1.2.3.4".parse().ok());
        headers.append("x-forwarded-for", "5.6.7.8:443".parse().unwrap());
        assert_eq!(client_address(&headers, "x-forwarded-for"), "5.6.7.8".parse().ok());
        assert_eq!(client_address(&headers, "x-other"), None);
    }

    #[test]
    fn one_ipv6_network_counts_as_one_address() {
        let counted = |text: &str| counted_address(text.parse().unwrap());
        assert_eq!(counted("2001:db8:1:2:3::4"), counted("2001:db8:1:2:ffff::"));
        assert_ne!(counted("2001:db8:1:2::"), counted("2001:db8:1:3::"));
        assert_eq!(counted("::ffff:1.2.3.4"), counted("1.2.3.4"));
    }
}
