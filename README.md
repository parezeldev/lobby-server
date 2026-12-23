# Parzel Lobby server

Opens lobbies with short codes and introduces the players to each other, so they can connect
directly over WebRTC. One player is the host and runs the game; game traffic never passes
through this server, and no game code runs on it.

Use it from Godot with the [`godot-lobby`](https://github.com/parezeldev/godot-lobby) plugin, or from anything
that speaks the [protocol](PROTOCOL.md). It works on its own; Parzel is not needed.

## Run

```sh
cargo run --release        # listens on port 9080 and serves every key
cargo test
docker build -t lobby-server . && docker run --rm -p 9080:9080 lobby-server
```

`GET /` answers `ok`, for health checks. The server speaks plain `ws://`; a game on an HTTPS
page can only open `wss://`, so put a proxy that ends TLS in front of it.

## Settings

Environment variables, all optional.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `9080` | Port for WebSocket and HTTP. |
| `LOBBY_ALLOWLIST` | none: every key | File path or `http(s)://` address of the keys to serve. |
| `LOBBY_ALLOWLIST_TOKEN` | none | Sent to that address as `Authorization: Bearer`. |
| `LOBBY_ALLOWLIST_REFRESH_SECONDS` | `60` | How often the list is read again. |
| `LOBBY_ICE_SERVERS` | Google's public STUN server | JSON list given to players, such as `[{"urls":["stun:host:3478"]}]`. |
| `LOBBY_CLIENT_IP_HEADER` | none: the socket's address | Header your proxy adds the player's address to, such as `X-Forwarded-For`. |
| `LOBBY_MAX_PLAYERS` | `8` | Players per lobby, host included. |
| `LOBBY_MAX_LOBBIES_PER_KEY` | `50` | Open lobbies per key. |
| `LOBBY_MAX_LOBBIES` | `500` | Open lobbies in all. |
| `LOBBY_MAX_SOCKETS_PER_ADDRESS` | `64` | Open sockets per address. |
| `LOBBY_IDLE_SECONDS` | `1800` | How long a host may be alone in a lobby. |
| `LOBBY_LIFETIME_SECONDS` | `86400` | The longest a lobby may last. |

**Behind a proxy, set `LOBBY_CLIENT_IP_HEADER`.** Without it every player has the proxy's
address and shares one set of per-address limits. The last address in the header counts,
which is the one your own proxy added. Without a proxy leave it unset, or players could
choose the address they count under.

### The allowlist

```json
{ "projects": [{ "key": "my-game" }, { "key": "another", "max_lobbies": 10, "max_players": 4, "group": "studio" }] }
```

The limits are optional and replace the server's own for that key. Keys with the same `group`
count their open lobbies together, so give each of them the same `max_lobbies`. A removed key can open and
join no more lobbies; ones already open go on. When the list cannot be read again the last
one stays in use. At the start, an unreadable file stops the server, while an address that
does not answer leaves it serving no key until it does.

A key is not a secret: it ships inside the game. The limits are what contain abuse of it.

### Who is playing

With `LOBBY_ALLOWLIST_TOKEN` set, `GET /lobbies` with `Authorization: Bearer <token>` lists the
open lobbies, for a dashboard. It has no codes and nothing about the players.

```json
{ "lobbies": [{ "key": "my-game", "environment": "production", "version": "v1.2.0", "players": 3, "max_players": 4, "open_seconds": 1500 }] }
```

## What it records

Counts since it started, logged every five minutes when they changed: lobbies, joins, and
how many guests' direct connections came up or failed. Never addresses, codes, keys or
messages. `joins` minus `connected` is about how many players would need a relay (TURN).

Lobbies live in memory. A restart ends them, and games already connected keep going.
