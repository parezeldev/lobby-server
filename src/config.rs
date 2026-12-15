use serde_json::{Value, json};
use std::{env, str::FromStr, time::Duration};

/// Everything a server can be told. `Default` holds the documented limits.
#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    /// A file path or an http(s) address; `None` serves every key.
    pub allowlist: Option<String>,
    pub allowlist_token: Option<String>,
    pub allowlist_refresh: Duration,
    pub ice_servers: Value,
    /// The header a proxy in front names the client's address in.
    pub client_ip_header: Option<String>,
    pub max_players: u32,
    pub max_lobbies_per_key: usize,
    pub max_lobbies: usize,
    pub max_message_bytes: usize,
    pub message_burst: u32,
    pub messages_per_second: u32,
    pub max_sockets_per_address: u32,
    pub max_wrong_codes: u32,
    pub wrong_code_window: Duration,
    pub unplaced_timeout: Duration,
    pub idle_timeout: Duration,
    pub lobby_lifetime: Duration,
    pub heartbeat: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: 9080,
            allowlist: None,
            allowlist_token: None,
            allowlist_refresh: Duration::from_secs(60),
            ice_servers: json!([{ "urls": ["stun:stun.l.google.com:19302"] }]),
            client_ip_header: None,
            max_players: 8,
            max_lobbies_per_key: 50,
            max_lobbies: 500,
            max_message_bytes: 16 * 1024,
            message_burst: 500,
            messages_per_second: 50,
            max_sockets_per_address: 64,
            max_wrong_codes: 20,
            wrong_code_window: Duration::from_secs(60),
            unplaced_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(30 * 60),
            lobby_lifetime: Duration::from_secs(24 * 60 * 60),
            heartbeat: Duration::from_secs(15),
        }
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let defaults = Self::default();
        let seconds =
            |name, default: Duration| positive(name, default.as_secs()).map(Duration::from_secs);
        let config = Self {
            port: parsed("PORT", defaults.port)?,
            allowlist: text("LOBBY_ALLOWLIST"),
            allowlist_token: text("LOBBY_ALLOWLIST_TOKEN"),
            allowlist_refresh: seconds(
                "LOBBY_ALLOWLIST_REFRESH_SECONDS",
                defaults.allowlist_refresh,
            )?,
            ice_servers: match text("LOBBY_ICE_SERVERS") {
                Some(list) => ice_servers(&list)?,
                None => defaults.ice_servers,
            },
            client_ip_header: text("LOBBY_CLIENT_IP_HEADER"),
            max_players: parsed("LOBBY_MAX_PLAYERS", defaults.max_players)?,
            max_lobbies_per_key: positive(
                "LOBBY_MAX_LOBBIES_PER_KEY",
                defaults.max_lobbies_per_key,
            )?,
            max_lobbies: positive("LOBBY_MAX_LOBBIES", defaults.max_lobbies)?,
            max_sockets_per_address: positive(
                "LOBBY_MAX_SOCKETS_PER_ADDRESS",
                defaults.max_sockets_per_address,
            )?,
            idle_timeout: seconds("LOBBY_IDLE_SECONDS", defaults.idle_timeout)?,
            lobby_lifetime: seconds("LOBBY_LIFETIME_SECONDS", defaults.lobby_lifetime)?,
            ..defaults
        };
        if config.max_players < 2 {
            return Err("LOBBY_MAX_PLAYERS must be at least 2".into());
        }
        Ok(config)
    }
}

fn text(name: &str) -> Option<String> {
    env::var(name).ok().map(|value| value.trim().to_owned()).filter(|value| !value.is_empty())
}

fn parsed<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match text(name) {
        Some(value) => value.parse().map_err(|_| format!("{name} is not a valid number")),
        None => Ok(default),
    }
}

fn positive<T: FromStr + PartialOrd + Default>(name: &str, default: T) -> Result<T, String> {
    let value = parsed(name, default)?;
    if value > T::default() { Ok(value) } else { Err(format!("{name} must be at least 1")) }
}

/// Clients hand this list to WebRTC unchanged, so a mistake must stop the server here.
fn ice_servers(list: &str) -> Result<Value, String> {
    let value: Value =
        serde_json::from_str(list).map_err(|_| "LOBBY_ICE_SERVERS is not valid JSON".to_owned())?;
    let valid = value.as_array().is_some_and(|servers| {
        servers.iter().all(|server| {
            server["urls"]
                .as_array()
                .is_some_and(|urls| !urls.is_empty() && urls.iter().all(Value::is_string))
        })
    });
    if valid {
        Ok(value)
    } else {
        Err(r#"LOBBY_ICE_SERVERS must look like [{"urls":["stun:host:port"]}]"#.into())
    }
}

#[cfg(test)]
mod tests {
    use super::ice_servers;

    #[test]
    fn ice_servers_must_be_a_list_with_urls() {
        assert!(ice_servers(r#"[{"urls":["turn:a:1"],"username":"u","credential":"c"}]"#).is_ok());
        assert!(ice_servers("[]").is_ok());
        for bad in ["", "{}", r#"[{"urls":"stun:a"}]"#, r#"[{"urls":[]}]"#, r#"["stun:a"]"#] {
            assert!(ice_servers(bad).is_err(), "{bad}");
        }
    }
}
