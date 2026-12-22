//! Talks to a real server over real sockets, so it also describes PROTOCOL.md.

use futures_util::{SinkExt, StreamExt};
use lobby_server::{allowlist::Allowlist, config::Config, hub::Hub, server};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Error, Message, client::IntoClientRequest},
};

struct Server {
    hub: Arc<Hub>,
    port: u16,
}

async fn start(config: Config, allowlist: Allowlist) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let hub = Arc::new(Hub::new(config, allowlist));
    tokio::spawn(server::serve(listener, hub.clone()));
    Server { hub, port }
}

async fn defaults() -> Server {
    start(Config::default(), Allowlist::Everyone).await
}

fn hello(key: &str, environment: &str, version: &str) -> Value {
    json!({ "type": "hello", "protocol": 1, "key": key, "environment": environment, "version": version })
}

fn error(reason: &str) -> Value {
    json!({ "type": "error", "reason": reason })
}

struct Player {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Player {
    async fn connect(server: &Server) -> Self {
        let (socket, _) = connect_async(format!("ws://127.0.0.1:{}", server.port)).await.unwrap();
        Self { socket }
    }

    /// Connected and accepted as a player of "game", "production", "v1".
    async fn ready(server: &Server) -> Self {
        Self::of(server, "game", "production", "v1").await
    }

    async fn of(server: &Server, key: &str, environment: &str, version: &str) -> Self {
        let mut player = Self::connect(server).await;
        let welcome = player.ask(hello(key, environment, version)).await;
        assert_eq!(welcome, json!({ "type": "welcome", "protocol": 1 }));
        player
    }

    async fn send(&mut self, message: Value) {
        self.socket.send(Message::text(message.to_string())).await.unwrap();
    }

    async fn next(&mut self) -> Value {
        loop {
            let message =
                timeout(Duration::from_secs(3), self.socket.next()).await.expect("a message");
            match message.expect("an open socket").unwrap() {
                Message::Text(text) => return serde_json::from_str(&text).unwrap(),
                Message::Ping(_) | Message::Pong(_) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    async fn ask(&mut self, message: Value) -> Value {
        self.send(message).await;
        self.next().await
    }

    async fn silent(&mut self) -> bool {
        timeout(Duration::from_millis(150), self.next()).await.is_err()
    }

    /// The code the server closed the socket with.
    async fn closed(&mut self) -> u16 {
        loop {
            match timeout(Duration::from_secs(3), self.socket.next()).await.expect("a close") {
                Some(Ok(Message::Close(frame))) => return frame.unwrap().code.into(),
                Some(Ok(_)) => {}
                other => panic!("dropped without a close: {other:?}"),
            }
        }
    }

    async fn host(server: &Server) -> (Self, String) {
        let mut host = Self::ready(server).await;
        let hosted = host.ask(json!({ "type": "host" })).await;
        assert_eq!(hosted["type"], "hosted");
        (host, hosted["code"].as_str().unwrap().to_owned())
    }

    async fn join(server: &Server, code: &str, host: &mut Self) -> (Self, u64) {
        let mut guest = Self::ready(server).await;
        let joined = guest.ask(json!({ "type": "join", "code": code })).await;
        assert_eq!(joined["type"], "joined");
        let id = joined["id"].as_u64().unwrap();
        assert_eq!(host.next().await, json!({ "type": "peer_joined", "id": id }));
        (guest, id)
    }
}

async fn get(server: &Server, path: &str, authorization: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", server.port)).await.unwrap();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: x\r\nAuthorization: {authorization}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

#[tokio::test]
async fn answers_a_health_check() {
    let server = defaults().await;
    let answer = get(&server, "/", "").await;
    assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("ok"), "{answer}");
}

#[tokio::test]
async fn hosting_gives_a_code_and_the_ice_servers() {
    let server = defaults().await;
    let mut host = Player::ready(&server).await;
    let hosted = host.ask(json!({ "type": "host", "max_players": 4 })).await;
    let code = hosted["code"].as_str().unwrap();
    assert_eq!(code.len(), 4);
    assert!(code.chars().all(|letter| "ABCDEFGHJKLMNPQRSTUVWXYZ".contains(letter)));
    assert_eq!(hosted["id"], 1);
    assert_eq!(hosted["max_players"], 4);
    assert_eq!(hosted["ice_servers"], server.hub.config.ice_servers);
    let mut guest = Player::ready(&server).await;
    let joined =
        guest.ask(json!({ "type": "join", "code": format!(" {} ", code.to_lowercase()) })).await;
    assert_eq!(
        joined,
        json!({ "type": "joined", "id": 2, "ice_servers": server.hub.config.ice_servers })
    );
}

#[tokio::test]
async fn hello_comes_first_and_once() {
    let server = defaults().await;
    let mut player = Player::connect(&server).await;
    assert_eq!(player.ask(json!({ "type": "host" })).await, error("bad_request"));
    for field in ["protocol", "key", "environment", "version"] {
        let mut incomplete = hello("game", "production", "v1");
        incomplete.as_object_mut().unwrap().remove(field);
        assert_eq!(player.ask(incomplete).await, error("bad_request"), "{field}");
    }
    assert_eq!(player.ask(hello(&"k".repeat(101), "", "")).await, error("bad_request"));
    assert_eq!(player.ask(hello("game", "production", "v1")).await["type"], "welcome");
    assert_eq!(player.ask(hello("game", "production", "v1")).await, error("bad_request"));
}

#[tokio::test]
async fn hello_and_host_may_be_sent_together() {
    let server = defaults().await;
    let mut player = Player::connect(&server).await;
    player.send(hello("game", "production", "v1")).await;
    player.send(json!({ "type": "host" })).await;
    assert_eq!(player.next().await["type"], "welcome");
    assert_eq!(player.next().await["type"], "hosted");
}

#[tokio::test]
async fn another_protocol_is_refused_and_closed() {
    let server = defaults().await;
    let mut player = Player::connect(&server).await;
    let mut future = hello("game", "production", "v1");
    future["protocol"] = json!(2);
    assert_eq!(player.ask(future).await, error("unsupported_protocol"));
    assert_eq!(player.closed().await, 1008);
}

#[tokio::test]
async fn games_environments_and_versions_stay_apart() {
    let server = defaults().await;
    let (_host, code) = Player::host(&server).await;
    let join = json!({ "type": "join", "code": code });
    for (key, environment, version, reason) in [
        ("other", "production", "v1", "not_found"),
        ("game", "qa", "v1", "not_found"),
        ("game", "production", "v2", "out_of_date"),
    ] {
        let mut player = Player::of(&server, key, environment, version).await;
        assert_eq!(player.ask(join.clone()).await, error(reason));
    }
}

#[tokio::test]
async fn a_wrong_code_can_be_corrected() {
    let server = defaults().await;
    let (_host, code) = Player::host(&server).await;
    let mut guest = Player::ready(&server).await;
    assert_eq!(guest.ask(json!({ "type": "join", "code": "IIII" })).await, error("not_found"));
    assert_eq!(guest.ask(json!({ "type": "join", "code": code })).await["type"], "joined");
}

#[tokio::test]
async fn lobbies_hold_eight_or_fewer() {
    let server = defaults().await;
    let mut host = Player::ready(&server).await;
    let hosted = host.ask(json!({ "type": "host", "max_players": 100 })).await;
    assert_eq!(hosted["max_players"], 8);
    let code = hosted["code"].as_str().unwrap();
    let mut guests = Vec::new();
    for _ in 0..7 {
        guests.push(Player::join(&server, code, &mut host).await);
    }
    let mut ninth = Player::ready(&server).await;
    assert_eq!(ninth.ask(json!({ "type": "join", "code": code })).await, error("full"));

    let mut small = Player::ready(&server).await;
    for bad in [json!(1), json!(-4), json!("4"), json!(null)] {
        assert_eq!(
            small.ask(json!({ "type": "host", "max_players": bad })).await,
            error("bad_request")
        );
    }
    let hosted = small.ask(json!({ "type": "host", "max_players": 2 })).await;
    let code = hosted["code"].as_str().unwrap();
    let _guest = Player::join(&server, code, &mut small).await;
    assert_eq!(ninth.ask(json!({ "type": "join", "code": code })).await, error("full"));
}

#[tokio::test]
async fn signals_pass_between_host_and_guests_only() {
    let server = defaults().await;
    let (mut host, code) = Player::host(&server).await;
    let (mut a, a_id) = Player::join(&server, &code, &mut host).await;
    let (mut b, b_id) = Player::join(&server, &code, &mut host).await;
    host.send(json!({ "type": "signal", "to": b_id, "data": { "sdp": "offer" } })).await;
    assert_eq!(b.next().await, json!({ "type": "signal", "from": 1, "data": { "sdp": "offer" } }));
    b.send(json!({ "type": "signal", "to": 1, "data": null })).await;
    assert_eq!(host.next().await, json!({ "type": "signal", "from": b_id, "data": null }));
    assert_eq!(
        a.ask(json!({ "type": "signal", "to": b_id, "data": 1 })).await,
        error("bad_request")
    );
    for to in [json!(1), json!(99), json!(u64::from(u32::MAX) + 1 + a_id)] {
        assert_eq!(
            host.ask(json!({ "type": "signal", "to": to, "data": 1 })).await,
            error("bad_request")
        );
    }
    assert!(a.silent().await && b.silent().await);
}

#[tokio::test]
async fn the_host_learns_whether_a_guest_meant_to_leave() {
    let server = defaults().await;
    let (mut host, code) = Player::host(&server).await;
    let (mut a, a_id) = Player::join(&server, &code, &mut host).await;
    a.send(json!({ "type": "leave" })).await;
    assert_eq!(host.next().await, json!({ "type": "peer_left", "id": a_id, "left": true }));
    assert_eq!(a.closed().await, 1000);
    let (b, b_id) = Player::join(&server, &code, &mut host).await;
    assert_eq!(b_id, a_id + 1);
    drop(b);
    assert_eq!(host.next().await, json!({ "type": "peer_left", "id": b_id, "left": false }));
}

#[tokio::test]
async fn guests_learn_whether_the_host_meant_to_leave() {
    let server = defaults().await;
    for (leaves, reason) in [(true, "host_left"), (false, "host_gone")] {
        let (mut host, code) = Player::host(&server).await;
        let (mut guest, _) = Player::join(&server, &code, &mut host).await;
        if leaves {
            host.send(json!({ "type": "leave" })).await;
        } else {
            drop(host);
        }
        assert_eq!(guest.next().await, json!({ "type": "closed", "reason": reason }));
        assert_eq!(guest.closed().await, 1000);
        let mut late = Player::ready(&server).await;
        assert_eq!(late.ask(json!({ "type": "join", "code": code })).await, error("not_found"));
    }
}

#[tokio::test]
async fn counts_connections_once_per_guest() {
    let server = defaults().await;
    let (mut host, code) = Player::host(&server).await;
    let (mut a, _) = Player::join(&server, &code, &mut host).await;
    let (mut b, _) = Player::join(&server, &code, &mut host).await;
    let connected = json!({ "type": "connection", "result": "connected" });
    assert_eq!(host.ask(connected.clone()).await, error("bad_request"));
    assert_eq!(
        a.ask(json!({ "type": "connection", "result": "maybe" })).await,
        error("bad_request")
    );
    a.send(connected.clone()).await;
    assert_eq!(a.ask(connected).await, error("bad_request"));
    b.send(json!({ "type": "connection", "result": "failed" })).await;
    assert!(b.silent().await);
    let totals = server.hub.totals();
    assert_eq!((totals.lobbies, totals.joins, totals.connected, totals.failed), (1, 2, 1, 1));
}

#[tokio::test]
async fn survives_nonsense() {
    let server = defaults().await;
    let (mut host, code) = Player::host(&server).await;
    let deep = "[".repeat(5000);
    for text in
        ["not json", "null", "[]", "42", "{}", r#"{"type":"dance"}"#, r#"{"type":"signal"}"#, &deep]
    {
        host.socket.send(Message::text(text)).await.unwrap();
        assert_eq!(host.next().await, error("bad_request"), "{text}");
    }
    host.socket.send(Message::binary(vec![1, 2, 3])).await.unwrap();
    assert_eq!(host.next().await, error("bad_request"));
    for again in [json!({ "type": "host" }), json!({ "type": "join", "code": code })] {
        assert_eq!(host.ask(again).await, error("bad_request"));
    }
    Player::join(&server, &code, &mut host).await;
}

#[tokio::test]
async fn big_messages_and_floods_close_the_socket() {
    let server = start(
        Config { message_burst: 5, messages_per_second: 1, ..Config::default() },
        Allowlist::Everyone,
    )
    .await;
    let mut big = Player::ready(&server).await;
    big.send(json!({ "type": "host", "pad": "x".repeat(16 * 1024) })).await;
    assert_eq!(big.closed().await, 1009);
    let mut flood = Player::ready(&server).await;
    for _ in 0..6 {
        flood.send(json!({ "type": "dance" })).await;
    }
    assert_eq!(flood.closed().await, 1008);
}

#[tokio::test]
async fn lobbies_are_limited_per_game_and_in_all() {
    let allowlist = Allowlist::parse(
        r#"{"projects":[{"key":"game"},{"key":"small","max_lobbies":1,"max_players":3},{"key":"other"}]}"#,
    )
    .unwrap();
    let server = start(Config { max_lobbies: 2, ..Config::default() }, allowlist).await;
    let host = json!({ "type": "host" });
    let mut first = Player::of(&server, "small", "a", "v1").await;
    assert_eq!(first.ask(host.clone()).await["max_players"], 3);
    let mut second = Player::of(&server, "small", "b", "v1").await;
    assert_eq!(second.ask(host.clone()).await, error("limit"));
    let mut third = Player::of(&server, "game", "a", "v1").await;
    assert_eq!(third.ask(host.clone()).await["type"], "hosted");
    let mut fourth = Player::of(&server, "other", "a", "v1").await;
    assert_eq!(fourth.ask(host.clone()).await, error("busy"));
}

#[tokio::test]
async fn keys_of_one_group_share_their_limit() {
    let allowlist = Allowlist::parse(
        r#"{"projects":[{"key":"a","max_lobbies":1,"group":"x"},{"key":"b","max_lobbies":1,"group":"x"},{"key":"c","max_lobbies":1,"group":"y"}]}"#,
    )
    .unwrap();
    let server = start(Config::default(), allowlist).await;
    let host = json!({ "type": "host" });
    let mut a = Player::of(&server, "a", "", "v1").await;
    assert_eq!(a.ask(host.clone()).await["type"], "hosted");
    let mut b = Player::of(&server, "b", "", "v1").await;
    assert_eq!(b.ask(host.clone()).await, error("limit"));
    let mut c = Player::of(&server, "c", "", "v1").await;
    assert_eq!(c.ask(host.clone()).await["type"], "hosted");
    a.send(json!({ "type": "leave" })).await;
    a.closed().await;
    assert_eq!(b.ask(host).await["type"], "hosted");
}

#[tokio::test]
async fn only_the_holder_of_the_token_sees_who_is_playing() {
    let server = defaults().await;
    assert!(get(&server, "/lobbies", "Bearer ").await.starts_with("HTTP/1.1 404"));
    let config = Config { allowlist_token: Some("secret".into()), ..Config::default() };
    let server = start(config, Allowlist::Everyone).await;
    for wrong in ["", "secret", "Bearer", "Bearer secreT", "Bearer secret1"] {
        assert!(get(&server, "/lobbies", wrong).await.starts_with("HTTP/1.1 401"), "{wrong}");
    }
    let (mut host, code) = Player::host(&server).await;
    let _guest = Player::join(&server, &code, &mut host).await;
    let answer = get(&server, "/lobbies", "Bearer secret").await;
    let body: Value = serde_json::from_str(answer.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(
        body,
        json!({ "lobbies": [{
            "key": "game", "environment": "production", "version": "v1",
            "players": 2, "max_players": 8, "open_seconds": 0,
        }] })
    );
}

#[tokio::test]
async fn a_key_taken_off_the_list_stops_working() {
    let server =
        start(Config::default(), Allowlist::parse(r#"{"projects":[{"key":"game"}]}"#).unwrap())
            .await;
    let mut stranger = Player::connect(&server).await;
    assert_eq!(stranger.ask(hello("stranger", "", "")).await, error("unknown_key"));
    assert_eq!(stranger.closed().await, 1008);
    let (mut host, code) = Player::host(&server).await;
    let mut waiting = Player::ready(&server).await;
    server.hub.set_allowlist(Allowlist::parse(r#"{"projects":[]}"#).unwrap());
    assert_eq!(waiting.ask(json!({ "type": "join", "code": code })).await, error("unknown_key"));
    assert!(host.silent().await, "an open lobby stays open");
}

#[tokio::test]
async fn the_list_is_read_from_an_address_and_kept_when_that_fails() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/list", listener.local_addr().unwrap());
    let seen = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 2048];
        let read = stream.read(&mut request).await.unwrap();
        let body = r#"{"projects":[{"key":"game"}]}"#;
        let answer = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
        // The listener goes away here, so every later read fails.
        String::from_utf8_lossy(&request[..read]).to_lowercase()
    });
    let config = Config {
        allowlist: Some(address),
        allowlist_token: Some("secret".into()),
        allowlist_refresh: Duration::from_millis(50),
        ..Config::default()
    };
    let server = start(config, Allowlist::parse(r#"{"projects":[]}"#).unwrap()).await;
    assert!(server.hub.limits("game").is_err());
    let request = timeout(Duration::from_secs(5), seen).await.unwrap().unwrap();
    assert!(request.contains("authorization: bearer secret"), "{request}");
    sleep(Duration::from_millis(400)).await;
    assert!(server.hub.limits("game").is_ok());
}

#[tokio::test]
async fn guessing_codes_is_slowed_per_address() {
    let config = Config {
        max_wrong_codes: 2,
        wrong_code_window: Duration::from_millis(400),
        client_ip_header: Some("x-forwarded-for".into()),
        ..Config::default()
    };
    let server = start(config, Allowlist::Everyone).await;
    let from = async |address: &str| {
        let mut request = format!("ws://127.0.0.1:{}", server.port).into_client_request().unwrap();
        request.headers_mut().insert("x-forwarded-for", address.parse().unwrap());
        let mut player = Player { socket: connect_async(request).await.unwrap().0 };
        player.ask(hello("game", "production", "v1")).await;
        player
    };
    let (_host, code) = Player::host(&server).await;
    let wrong = json!({ "type": "join", "code": "IIII" });
    let right = json!({ "type": "join", "code": code });
    let mut guesser = from("1.1.1.1").await;
    assert_eq!(guesser.ask(wrong.clone()).await, error("not_found"));
    assert_eq!(guesser.ask(wrong.clone()).await, error("not_found"));
    assert_eq!(guesser.ask(right.clone()).await, error("too_many_attempts"));
    assert_eq!(from("2.2.2.2").await.ask(right.clone()).await["type"], "joined");
    sleep(Duration::from_millis(500)).await;
    assert_eq!(guesser.ask(right).await["type"], "joined");
}

#[tokio::test]
async fn sockets_are_limited_per_address_and_given_back() {
    let server =
        start(Config { max_sockets_per_address: 1, ..Config::default() }, Allowlist::Everyone)
            .await;
    let first = Player::ready(&server).await;
    let address = format!("ws://127.0.0.1:{}", server.port);
    match connect_async(&address).await {
        Err(Error::Http(response)) => assert_eq!(response.status(), 429),
        other => panic!("{:?}", other.map(|_| ())),
    }
    drop(first);
    sleep(Duration::from_millis(200)).await;
    Player::ready(&server).await;
}

#[tokio::test]
async fn a_socket_must_host_or_join_in_time() {
    let config = Config { unplaced_timeout: Duration::from_millis(200), ..Config::default() };
    let server = start(config, Allowlist::Everyone).await;
    let (mut host, _) = Player::host(&server).await;
    let mut idle = Player::ready(&server).await;
    assert_eq!(idle.closed().await, 1008);
    assert!(host.silent().await);
}

#[tokio::test]
async fn only_a_lobby_without_guests_is_idle() {
    let config = Config { idle_timeout: Duration::from_millis(300), ..Config::default() };
    let server = start(config, Allowlist::Everyone).await;
    let (mut host, code) = Player::host(&server).await;
    let (guest, _) = Player::join(&server, &code, &mut host).await;
    sleep(Duration::from_millis(600)).await;
    assert_eq!(server.hub.open_lobbies(), 1);
    drop(guest);
    assert_eq!(host.next().await["type"], "peer_left");
    assert_eq!(host.next().await, json!({ "type": "closed", "reason": "idle" }));
    assert_eq!(host.closed().await, 1000);
    assert_eq!(server.hub.open_lobbies(), 0);
}

#[tokio::test]
async fn lobbies_end_at_their_maximum_age_and_at_shutdown() {
    let config = Config { lobby_lifetime: Duration::from_millis(400), ..Config::default() };
    let server = start(config, Allowlist::Everyone).await;
    let (mut host, code) = Player::host(&server).await;
    let (mut guest, _) = Player::join(&server, &code, &mut host).await;
    for member in [&mut host, &mut guest] {
        assert_eq!(member.next().await, json!({ "type": "closed", "reason": "expired" }));
    }
    let (mut host, _) = Player::host(&server).await;
    server.hub.shutdown();
    assert_eq!(host.next().await, json!({ "type": "closed", "reason": "shutdown" }));
    assert_eq!(host.closed().await, 1001);
}

#[tokio::test]
async fn a_socket_that_stops_answering_is_dropped() {
    let config = Config { heartbeat: Duration::from_millis(100), ..Config::default() };
    let server = start(config, Allowlist::Everyone).await;
    // Not reading the socket leaves its pings unanswered.
    let (_silent, _) = Player::host(&server).await;
    assert_eq!(server.hub.open_lobbies(), 1);
    sleep(Duration::from_millis(400)).await;
    assert_eq!(server.hub.open_lobbies(), 0);
}
