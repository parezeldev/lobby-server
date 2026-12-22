//! Every open lobby, in memory, behind one lock that is never held across an await.

use crate::{
    allowlist::{Allowlist, Limits},
    config::Config,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, Ipv6Addr},
    sync::{Arc, Mutex, MutexGuard, RwLock},
    time::Instant,
};
use tokio::sync::{Notify, mpsc};

pub const HOST_ID: u32 = 1;
const CODE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ";
const CODE_LENGTH: usize = 4;
const SEND_QUEUE: usize = 256;

pub const CLOSE_NORMAL: u16 = 1000;
pub const CLOSE_AWAY: u16 = 1001;

pub enum Out {
    Text(String),
    Close(u16, &'static str),
}

/// The way to one socket. Sending never waits: a client that reads too slowly to keep its
/// queue from filling is dropped.
#[derive(Clone)]
pub struct Client {
    queue: mpsc::Sender<Out>,
    pub dropped: Arc<Notify>,
}

impl Client {
    pub fn new() -> (Self, mpsc::Receiver<Out>) {
        let (queue, receiver) = mpsc::channel(SEND_QUEUE);
        (Self { queue, dropped: Arc::new(Notify::new()) }, receiver)
    }

    pub fn send(&self, message: Value) {
        self.push(Out::Text(message.to_string()));
    }

    pub fn close(&self, code: u16, reason: &'static str) {
        self.push(Out::Close(code, reason));
    }

    fn push(&self, out: Out) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.queue.try_send(out) {
            self.dropped.notify_one();
        }
    }
}

/// Which game a socket speaks for, from its `hello`.
#[derive(Clone)]
pub struct Game {
    pub key: String,
    pub environment: String,
    pub version: String,
}

/// A socket's seat. Lobbies have ids of their own because codes are used again.
#[derive(Clone, Copy)]
pub struct Place {
    lobby: u64,
    pub id: u32,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Code {
    key: String,
    environment: String,
    code: String,
}

struct Lobby {
    code: Code,
    group: Option<String>,
    version: String,
    max_players: usize,
    host: Client,
    guests: BTreeMap<u32, Client>,
    next_id: u32,
    opened: Instant,
    alone_since: Option<Instant>,
}

/// Counts since the server started. Nothing about who played is kept.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Totals {
    pub lobbies: u64,
    pub joins: u64,
    pub connected: u64,
    pub failed: u64,
}

#[derive(Default)]
struct State {
    lobbies: HashMap<u64, Lobby>,
    codes: HashMap<Code, u64>,
    next_lobby: u64,
    sockets: HashMap<IpAddr, u32>,
    wrong_codes: HashMap<IpAddr, (Instant, u32)>,
    totals: Totals,
}

pub struct Hub {
    pub config: Config,
    allowlist: RwLock<Allowlist>,
    state: Mutex<State>,
}

type Refusal = &'static str;

impl Hub {
    pub fn new(config: Config, allowlist: Allowlist) -> Self {
        Self { config, allowlist: RwLock::new(allowlist), state: Mutex::default() }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Lobbies already open stay open when their key goes; it can open and join no more.
    pub fn set_allowlist(&self, allowlist: Allowlist) {
        *self.allowlist.write().unwrap() = allowlist;
    }

    pub fn limits(&self, key: &str) -> Result<Limits, Refusal> {
        self.allowlist.read().unwrap().limits(key).ok_or("unknown_key")
    }

    /// Counts a socket against its address; false when the address has too many.
    pub fn connect(&self, address: IpAddr) -> bool {
        let mut state = self.state();
        let sockets = state.sockets.entry(address).or_default();
        if *sockets >= self.config.max_sockets_per_address {
            return false;
        }
        *sockets += 1;
        true
    }

    pub fn disconnect(&self, address: IpAddr) {
        let mut state = self.state();
        if let Some(sockets) = state.sockets.get_mut(&address) {
            *sockets -= 1;
            if *sockets == 0 {
                state.sockets.remove(&address);
            }
        }
    }

    pub fn host(
        &self,
        client: &Client,
        game: &Game,
        max_players: Option<u32>,
    ) -> Result<Place, Refusal> {
        let limits = self.limits(&game.key)?;
        let most = limits.max_players.unwrap_or(self.config.max_players);
        let max_players = max_players.unwrap_or(most).min(most);
        let mut state = self.state();
        if state.lobbies.len() >= self.config.max_lobbies {
            return Err("busy");
        }
        let open = state
            .lobbies
            .values()
            .filter(|lobby| match &limits.group {
                Some(_) => lobby.group == limits.group,
                None => lobby.code.key == game.key,
            })
            .count();
        if open >= limits.max_lobbies.unwrap_or(self.config.max_lobbies_per_key) {
            return Err("limit");
        }
        let code = loop {
            let code = Code {
                key: game.key.clone(),
                environment: game.environment.clone(),
                code: random_code(),
            };
            if !state.codes.contains_key(&code) {
                break code;
            }
        };
        let lobby = state.next_lobby;
        state.next_lobby += 1;
        state.totals.lobbies += 1;
        state.codes.insert(code.clone(), lobby);
        let now = Instant::now();
        client.send(json!({
            "type": "hosted",
            "code": code.code,
            "id": HOST_ID,
            "max_players": max_players,
            "ice_servers": self.config.ice_servers,
        }));
        state.lobbies.insert(
            lobby,
            Lobby {
                code,
                group: limits.group,
                version: game.version.clone(),
                max_players: max_players as usize,
                host: client.clone(),
                guests: BTreeMap::new(),
                next_id: HOST_ID + 1,
                opened: now,
                alone_since: Some(now),
            },
        );
        Ok(Place { lobby, id: HOST_ID })
    }

    pub fn join(
        &self,
        client: &Client,
        game: &Game,
        code: &str,
        address: IpAddr,
    ) -> Result<Place, Refusal> {
        self.limits(&game.key)?;
        let now = Instant::now();
        let mut state = self.state();
        let window = self.config.wrong_code_window;
        if let Some((since, wrong)) = state.wrong_codes.get(&address)
            && now - *since < window
            && *wrong >= self.config.max_wrong_codes
        {
            return Err("too_many_attempts");
        }
        let code = Code {
            key: game.key.clone(),
            environment: game.environment.clone(),
            code: code.trim().to_uppercase(),
        };
        let Some(&id) = state.codes.get(&code) else {
            let attempts = state.wrong_codes.entry(address).or_insert((now, 0));
            if now - attempts.0 >= window {
                *attempts = (now, 0);
            }
            attempts.1 += 1;
            return Err("not_found");
        };
        let lobby = state.lobbies.get_mut(&id).expect("a code has a lobby");
        if lobby.version != game.version {
            return Err("out_of_date");
        }
        if 1 + lobby.guests.len() >= lobby.max_players {
            return Err("full");
        }
        let place = Place { lobby: id, id: lobby.next_id };
        lobby.next_id += 1;
        lobby.alone_since = None;
        lobby.guests.insert(place.id, client.clone());
        client.send(json!({
            "type": "joined",
            "id": place.id,
            "ice_servers": self.config.ice_servers,
        }));
        lobby.host.send(json!({ "type": "peer_joined", "id": place.id }));
        state.totals.joins += 1;
        Ok(place)
    }

    pub fn signal(&self, from: Place, to: u64, data: &Value) -> Result<(), Refusal> {
        let state = self.state();
        let lobby = state.lobbies.get(&from.lobby).ok_or("bad_request")?;
        let target = if from.id == HOST_ID {
            u32::try_from(to).ok().and_then(|to| lobby.guests.get(&to))
        } else {
            (to == u64::from(HOST_ID)).then_some(&lobby.host)
        };
        target
            .ok_or("bad_request")?
            .send(json!({ "type": "signal", "from": from.id, "data": data }));
        Ok(())
    }

    pub fn count_connection(&self, connected: bool) {
        let totals = &mut self.state().totals;
        if connected {
            totals.connected += 1;
        } else {
            totals.failed += 1;
        }
    }

    /// A member is gone: on purpose (`left`), or because its socket closed.
    pub fn leave(&self, place: Place, left: bool) {
        let mut state = self.state();
        if place.id == HOST_ID {
            close(&mut state, place.lobby, if left { "host_left" } else { "host_gone" });
        } else if let Some(lobby) = state.lobbies.get_mut(&place.lobby)
            && lobby.guests.remove(&place.id).is_some()
        {
            lobby.host.send(json!({ "type": "peer_left", "id": place.id, "left": left }));
            if lobby.guests.is_empty() {
                lobby.alone_since = Some(Instant::now());
            }
        }
    }

    /// Closes lobbies that are over their time and forgets old wrong codes.
    pub fn sweep(&self) {
        let now = Instant::now();
        let mut state = self.state();
        let over: Vec<_> = state
            .lobbies
            .iter()
            .filter_map(|(&id, lobby)| {
                if now - lobby.opened >= self.config.lobby_lifetime {
                    Some((id, "expired"))
                } else if lobby
                    .alone_since
                    .is_some_and(|since| now - since >= self.config.idle_timeout)
                {
                    Some((id, "idle"))
                } else {
                    None
                }
            })
            .collect();
        for (id, reason) in over {
            close(&mut state, id, reason);
        }
        let window = self.config.wrong_code_window;
        state.wrong_codes.retain(|_, (since, _)| now - *since < window);
    }

    pub fn shutdown(&self) {
        let mut state = self.state();
        let all: Vec<_> = state.lobbies.keys().copied().collect();
        for id in all {
            close(&mut state, id, "shutdown");
        }
    }

    pub fn open_lobbies(&self) -> usize {
        self.state().lobbies.len()
    }

    /// The open lobbies, for whoever runs the games. Without their codes, which let people in.
    pub fn open(&self) -> Vec<Value> {
        let state = self.state();
        let lobbies = state.lobbies.values().map(|lobby| {
            json!({
                "key": lobby.code.key,
                "environment": lobby.code.environment,
                "version": lobby.version,
                "players": 1 + lobby.guests.len(),
                "max_players": lobby.max_players,
                "open_seconds": lobby.opened.elapsed().as_secs(),
            })
        });
        lobbies.collect()
    }

    pub fn totals(&self) -> Totals {
        self.state().totals
    }
}

/// Ends a lobby: its code stops working and every member is told and disconnected.
fn close(state: &mut State, id: u64, reason: &'static str) {
    let Some(lobby) = state.lobbies.remove(&id) else { return };
    state.codes.remove(&lobby.code);
    let code = if reason == "shutdown" { CLOSE_AWAY } else { CLOSE_NORMAL };
    for member in std::iter::once(&lobby.host).chain(lobby.guests.values()) {
        member.send(json!({ "type": "closed", "reason": reason }));
        member.close(code, reason);
    }
}

fn random_code() -> String {
    (0..CODE_LENGTH)
        .map(|_| CODE_ALPHABET[rand::random_range(0..CODE_ALPHABET.len())] as char)
        .collect()
}

/// The address limits count by: one IPv6 customer holds a whole /64.
pub fn counted_address(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(v6) => {
            let [a, b, c, d, ..] = v6.segments();
            Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0).into()
        }
        v4 => v4,
    }
}
