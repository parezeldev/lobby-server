# Lobby protocol, version 1

How a game talks to a lobby server to open a lobby, join one by its code, and set up
direct WebRTC connections between the players. Game traffic never passes through the
server.

The topology is a star: one player is the host, and every guest connects only to the host.

## Transport

A WebSocket (`wss://` in production; a page served over HTTPS can open nothing else). Every
message, both ways, is one JSON text frame: an object with a `type`. Unknown fields are
ignored, so fields can be added without a new version. Binary frames are refused with
`bad_request`.

The key travels in `hello` and never in the address, because addresses end up in proxy logs.

## Client to server

| Message | Who | Meaning |
| --- | --- | --- |
| `{"type":"hello","protocol":1,"key":K,"environment":E,"version":V}` | anyone, first | Says which game this is. Required before anything else. |
| `{"type":"host","max_players":N}` | unplaced | Opens a lobby. `max_players` counts the host; it may be left out. |
| `{"type":"join","code":C}` | unplaced | Joins a lobby. Case and surrounding spaces do not matter. |
| `{"type":"signal","to":ID,"data":ANY}` | host or guest | Passes `data` on: from the host to a guest, or from a guest to the host (1). |
| `{"type":"connection","result":"connected"}` or `"failed"` | guest | Whether the direct connection to the host came up. Only counted; no reply. |
| `{"type":"leave"}` | host or guest | Leaves the session on purpose. The server then closes the socket. |

`key`, `environment` and `version` are strings of at most 100 characters. `key` is public: it
ships inside the game.

- **`environment` separates lobbies.** A code from another environment does not exist.
- **`version` must match exactly.** Joining a lobby made by another version is refused with
  `out_of_date`. A game whose versions can play together sends the same string from each.

A client may send `hello` and its first `host` or `join` together without waiting.

## Server to client

| Message | Sent to | When |
| --- | --- | --- |
| `{"type":"welcome","protocol":1}` | sender | `hello` was accepted. |
| `{"type":"hosted","code":C,"id":1,"max_players":N,"ice_servers":[...]}` | host | The lobby is open. `max_players` is what was granted, which may be less than was asked. |
| `{"type":"joined","id":ID,"ice_servers":[...]}` | guest | In the lobby. |
| `{"type":"peer_joined","id":ID}` | host | A guest joined. |
| `{"type":"peer_left","id":ID,"left":BOOL}` | host | A guest is gone from the lobby. `left` is true when it sent `leave`. |
| `{"type":"signal","from":ID,"data":ANY}` | host or guest | A passed-on `signal`. |
| `{"type":"closed","reason":R}` | every member | The lobby is over and its code no longer works. The socket is then closed. |
| `{"type":"error","reason":R}` | sender | The request was refused. |

`ice_servers` is a list in the shape WebRTC takes:
`{"urls":["stun:..."],"username":"...","credential":"..."}`, the last two only for TURN.
Clients must use this list and not one of their own, so a relay can be added without
rebuilding games.

Guest ids count up from 2 and are never reused within a lobby. The host is 1, as Godot
expects of a server.

### Error reasons

| Reason | Meaning | Socket |
| --- | --- | --- |
| `unsupported_protocol` | The server does not speak that version. | closes |
| `unknown_key` | The server does not serve that key. | closes |
| `bad_request` | Not valid here: malformed, unknown type, wrong state, or a `to` that is not a member you may signal. | stays |
| `not_found` | No open lobby has that code. | stays |
| `out_of_date` | The lobby exists, but was made by another version of the game. | stays |
| `full` | The lobby has all its players. | stays |
| `limit` | This game has as many lobbies open as it may. | stays |
| `busy` | The server has as many lobbies open as it may. | stays |
| `too_many_attempts` | Too many wrong codes from this address. Wait a minute. | stays |

A refusal that leaves the socket open changes nothing, so the client may try again.

### Closed reasons

| Reason | Meaning |
| --- | --- |
| `host_left` | The host sent `leave`: the session is over. |
| `host_gone` | The host's socket closed. It may have stopped taking players, or lost the server. |
| `idle` | The host was alone in the lobby for too long. |
| `expired` | The lobby reached the maximum age. |
| `shutdown` | The server is stopping. |

**Only `host_left` says anything about the game.** Direct connections that are already up
do not need the lobby, so after any other reason a connected player keeps playing. The same
goes for a socket that drops, and for `peer_left` with `left` false when that guest's direct
connection is up. A player whose direct connection is not up yet has to give up.

## Order of events

Host:

1. Send `hello` and `host`. Receive `hosted`.
2. For each `peer_joined`: make a WebRTC connection for that id, create an offer, and send it
   and each ICE candidate with `signal`.
3. Apply each `signal` from a guest to its connection.
4. Keep the socket open to let players join during the game, or close it to stop. Closing it
   without `leave` ends the lobby and not the game.

Guest:

1. Send `hello` and `join`. Receive `joined`.
2. Apply each `signal` from 1, the offer first, and answer with `signal` to 1.
3. Send `connection` once the direct connection is up, or once giving up.
4. Keep the socket open while playing. An open lobby with a guest in it is never idle.

The server does not look inside `data`. Clients that should play together have to agree on
it; the Godot plugin sends `{"type","sdp"}` for descriptions and `{"media","index","name"}`
for candidates.

## Limits

A server sets its own limits. These are the defaults.

| Limit | Default | Effect |
| --- | --- | --- |
| Players per lobby, host included | 8 | `full`; also the most `max_players` can be. |
| Lobbies per key | 50 | `limit` |
| Lobbies on the server | 500 | `busy` |
| Message size | 16 KB | Closes the socket (1009). |
| Messages per socket | 50 a second, 500 at once | Closes the socket (1008). |
| Sockets per address | 64 | Refuses the connection (HTTP 429). |
| Wrong codes per address | 20 a minute | `too_many_attempts` |
| Time to host or join after connecting | 30 seconds | Closes the socket (1008). |
| Host alone in the lobby | 30 minutes | `closed`, `idle` |
| Age of a lobby | 24 hours | `closed`, `expired` |
| Ping | every 15 seconds | A socket that did not answer the last one is dropped. |

Codes are 4 letters from `ABCDEFGHJKLMNPQRSTUVWXYZ` (no I or O).
