# Switchboard architecture

This document describes what the code in this repository does. File references are relative to the repository root.

## 1. Role

Switchboard holds client WebSocket connections on `GET /chat-call/ws` and connects them with the backend services
through Redis. It has four jobs:

| Job | What happens | Code |
|---|---|---|
| Presence | Emits an `online` event when a connection opens and an `offline` event when it closes, to every registered service; records the last online / offline time per user | `internal/service/switchboard_client.go` |
| Client -> service messages | Wraps every JSON frame `{category, encrypt_key?, data}` from a client into a `client_message` envelope and hands it to the service registered for the category | `switchboard_client.go` (`OnMessage`), `switchboard_hub.go` |
| Call signals | Routes end-to-end encrypted `call-signal` frames from one client to another client | `switchboard_hub.go` (`RouteOpaqueToClient`), `switchboard_pushstream.go` |
| Direct connections | Delivers service pushes to clients that connect to Switchboard directly instead of through ws-gateway | `switchboard_pushstream.go` |

Two kinds of connections arrive on the same endpoint:

- **Through ws-gateway.** ws-gateway opens one upstream Switchboard connection per client session (by default as soon
  as the client connects), passes the client's `Pubkey`, `Device-Id` and `User-Agent` headers and adds
  `X-Mosavi-Via: ws-gateway`. Client frames that start with `{` are forwarded to Switchboard. Service pushes for these
  clients are delivered by ws-gateway itself; Switchboard writes only heartbeat replies to such connections.
- **Direct.** A client opens `/chat-call/ws` itself (through the Mosavi gateway). Switchboard delivers service
  pushes and call signals to it (section 6), with the same frames and rules as ws-gateway.

Switchboard does **not** verify request signatures. It takes the user identity from the `Pubkey` header and the device
from the `Device-Id` header, and it trusts `X-Mosavi-Via` as sent. It must only be reachable from the Mosavi gateway
(which verifies signatures) and from ws-gateway, on a private network.

## 2. Transport

All Redis keys below live in the Redis database `Redis.SwitchboardDB`, except `user:login_status:*`, which is written to
`Redis.MomentsDB` (same host, port, password and TLS setting).

Everything goes through Redis; there is no other transport and no switch to choose one.

| Flow | Mechanism | Keys |
|---|---|---|
| Client message and presence -> service | `svcstream` (shared Go library): one Redis stream per service | `gwsvc:routes` (HASH category -> service, written by the services), `gwsvc:alive:{service}` (written by the services), `gwsvc:stream:{service}` (Switchboard appends with `XADD ... NOMKSTREAM MAXLEN ~10000`, field `payload`) |
| Service push -> client | `pushstream`: 64 shard streams consumed by ws-gateway; not read by Switchboard | `gwpush:shard:{0..63}`, `gwpush:route:{pubkey}` |
| Push forwarded to a directly connected client | Switchboard registers itself as a holder and receives forwards over Pub/Sub | `gwpush:route:{pubkey}` (field `sb-{instanceID}`), channel `gwpush:fwd:sb-{instanceID}` |
| Call signal | Written to the recipient's shard stream like a service push | `gwpush:shard:{n}` |

ws-gateway must send `X-Mosavi-Via: ws-gateway` on its upstream connections; otherwise Switchboard treats gateway
connections as direct and pushes are delivered twice.

## 3. Connection lifecycle

### 3.1 Handshake

`switchboardClientAuthorize` (`internal/service/switchboard_common.go`):

| Header | Handling |
|---|---|
| `Pubkey` | Trimmed; must be exactly 64 characters. Not checked for hex and not lower-cased; used as the connection identity |
| `Device-Id` | Trimmed; must be accepted by `uuid.Parse`. The connection's device ID becomes `{Device-Id}_{connect time in RFC3339Nano}` |
| `User-Agent` | Stored. The `Environment/<v>` token is used for routing (section 5); `Version/<v>` is only logged |
| `X-Mosavi-Via` | Value `ws-gateway` marks the connection as coming through ws-gateway |

`Timestamp`, `Sign` and `Token-Id` are not read. When a check fails the WebSocket library answers
`HTTP/1.1 400 Bad Request` with the body `gws: unauthorized` and closes the connection.

### 3.2 Keep-alive

Switchboard never sends pings. Each connection has a read/write deadline of 20 seconds (`2 x 8s + 4s`), extended by
another 20 seconds on every activity:

| Client frame | Reply | Extends deadline |
|---|---|---|
| WebSocket Ping | WebSocket Pong | yes |
| WebSocket Pong | - | yes |
| Frame consisting of the 4 bytes `ping` | text frame `pong` | yes |
| Frame consisting of the 8 bytes `SyncCall` | - | yes |
| Valid JSON message with `category` and `data` | - | yes |
| Anything else (not parsable, missing `category` or `data`) | - (dropped, logged) | no |

When the deadline passes the read fails and the connection is closed. ws-gateway pings its upstream connections
itself; direct clients must send one of the frames above at least every 20 seconds.

### 3.3 Registration in Redis

On open, on every activity (at most once every 2 seconds per connection) and on close, Switchboard updates these keys in
one `MULTI/EXEC` (`internal/service/switchboard_hub.go`):

| Key | Type | TTL | Content |
|---|---|---|---|
| `switchboard:pubkey:{pubkey}` | SET | 5 min, refreshed on activity | device IDs `{uuid}_{ts}` of the user |
| `switchboard:conn:{pubkey}:{deviceID}` | HASH | 24 s, refreshed on activity | `instance_id`, `connected_at` (ms), `user_agent`, `last_seen` (ms) |

On close the connection's entries are deleted. A failure is counted (`redis_fail`) and logged; the connection stays
usable. Other services may read these keys to check whether a device is connected.

### 3.4 Shutdown

On stop the HTTP server shuts down, the worker contexts are cancelled and this instance's holder entries are removed
from `gwpush:route:*`. Switchboard does not close client WebSockets itself and does not emit
`offline` for the connections it holds; the clients (or ws-gateway) reconnect to another instance, which emits
`online`. After a crash the `switchboard:conn` keys expire after 24 seconds; a holder entry in `gwpush:route:{pubkey}`
stays until that key expires (90 seconds after its last refresh by any holder).

## 4. Presence

### 4.1 Event

```json
{"type":"presence","event":"online","pubkey":"<64 hex>","device_id":"<uuid>_<RFC3339Nano>","environment":"pre","timestamp":1710000000}
```

`environment` is the UA `Environment/` value and is omitted when empty. `timestamp` is the Unix time (seconds) when the
event is sent. Events are per connection (pubkey + device), not per user: a user with two devices produces two
`online` events, and an `offline` for one device is sent even if the other device is still connected.

### 4.2 When events are sent

- `online`: once for every new connection, including connections from ws-gateway.
- `offline`, when a connection closes, unless one of these applies:
  1. Redis shows a newer connection of the same pubkey and device UUID that is still registered
     (`switchboard:conn` exists) and was opened before `last activity + 40s` of the closing connection. This check
     reads Redis, so it works across instances. If the Redis read fails, the event is sent.
  2. The event is delayed by 1 second; an `online` of the same pubkey and device UUID on the same instance within that
     second cancels it.
- Rate limit: on one instance, the same event for the same pubkey and device UUID is sent at most once every
  3 seconds; later ones are dropped (and `user:login_status` is not updated either).

Order between events of different connections is not guaranteed: presence is sent by a pool of workers and delayed
`offline` events by timers.

### 4.3 Last-seen record

Before an event is dispatched, Switchboard writes the current time in milliseconds to the field `online` or `offline`
of `user:login_status:{pubkey}` (HASH, 48 h TTL) in `Redis.MomentsDB`. This key is per user, the last write wins.

### 4.4 Delivery

`SendPresenceToAll` (`internal/infra/service_streams.go`):

1. Category set: the keys of `gwsvc:routes`.
2. Environment filter: a client with `Environment/pre` gets every `pre-*` category plus every base category that has
   no `pre-` variant in the set; any other client gets every category without the `pre-` prefix.
3. The remaining categories are mapped to their services; every service receives one copy in `gwsvc:stream:{service}`.

If no category matches, nothing is sent. A service therefore receives presence only after it has registered at least
one category.

## 5. Client -> service messages

### 5.1 Frame

```json
{"category":"chat-call","encrypt_key":"<optional>","data":{}}
```

The opcode is not checked (text and binary frames are treated alike). A frame that is a JSON array
`["<cmd>", <data>]` is converted to category `chat-call` with data `{"cmd":"<cmd>","data":<data>}` (a JSON string
that contains JSON is decoded first). A JSON object without `category` or `data` is dropped without a reply.

### 5.2 Envelope

```json
{"type":"client_message","pubkey":"<from the connection>","device_id":"<uuid>_<ts>","category":"<as sent>","encrypt_key":"<as sent>","data":<as sent>,"timestamp":1710000000}
```

Switchboard does not decrypt or validate `encrypt_key` or `data`.

### 5.3 Delivery category

`ResolveDispatchCategory` (`switchboard_hub.go`) chooses the category used for delivery; the category inside the
envelope stays as the client sent it:

| Client category | Condition | Delivery category |
|---|---|---|
| `chat-call`, `moments`, `channel-call` | UA contains `Environment/pre` | `pre-` + category |
| anything else | - | unchanged |

### 5.4 Delivery

Messages go through an in-memory queue (capacity 8192, 2048 workers). When the queue stays full for 50 ms the message
is dropped and counted (`dispatch_enqueue_timeout`). A worker looks up `gwsvc:routes` and appends the envelope to
`gwsvc:stream:{service}`. Whether the service is alive (`gwsvc:alive:{service}`) is not checked: entries wait in the
stream while the service restarts. A category without a registered service is dropped and counted
(`svc_stream_no_service`); the stream must already exist (the consuming service creates it), otherwise the append fails
(`svc_stream_fail`). The client receives no error in either case.

## 6. Direct connections and call signals

### 6.1 Holder for direct connections

`internal/service/switchboard_pushstream.go`, using `pushstream` from the shared Go library:

- The instance's holder name is `sb-{instanceID}`. The instance ID comes from the container platform's task metadata
  when `ECS_CONTAINER_METADATA_URI_V4` is set, otherwise from `HOSTNAME`, otherwise a random UUID
  (`internal/pkg/instance/id.go`). Holder names must be unique across all instances.
- While a pubkey has at least one direct connection on this instance, `gwpush:route:{pubkey}` has the field
  `sb-{instanceID}` (written on connect/disconnect, rewritten every 30 s, key expiry 90 s). Connections through
  ws-gateway are not registered here; ws-gateway registers them itself.
- The instance subscribes to `gwpush:fwd:sb-{instanceID}`. The shard owner (a ws-gateway instance) publishes there
  the pushes for users registered by this holder. Forwards are spread over 64 workers by pubkey (queue of 256 each;
  when full the push is dropped and counted as `push_dropped`). Pub/Sub has no acknowledgement: forwards published
  while the subscription is down are lost.
- Delivery uses the same rules as ws-gateway: a push for a device matches every connection whose device UUID equals
  the UUID part of the producer's device ID, and every matching connection receives the push's payload as is (the
  client version plays no part).

`pushstream` lower-cases public keys; Switchboard keeps the `Pubkey` header as sent. Clients must therefore send
lower-case public keys to receive pushes through the holder.

### 6.2 Call signals

Client frame:

```json
{"category":"call-signal","data":{"recipient_pubkey":"<64 hex>","recipient_device_id":"<optional>","ct":"<NIP-44 ciphertext>"}}
```

Switchboard takes `from` from the authenticated connection (a `from` sent by the client is ignored), passes `ct`
through without parsing or logging it, and does not involve any service. Frames without `recipient_pubkey` or `ct`
are dropped. Frame delivered to the recipient:

```json
{"category":"call-signal","data":{"from":"<sender pubkey>","ct":"<ciphertext>"}}
```

The signal is written to the recipient's shard stream with priority `critical`, so ws-gateway
delivers it to gateway connections and the holders deliver it to direct connections. If the recipient has no entry in
`gwpush:route:{pubkey}` (offline), nothing is written and the sender gets no feedback. `recipient_device_id`, when
set, limits delivery to that device (matched by UUID).

## 7. Observability

Every 30 seconds each instance writes two status lines: `switchboard hub status` (connections, queues, Redis
counters, memory, followed by `client_conns_direct`, `push_fwd_in`, `push_delivered`, `push_dropped`,
`svc_stream_send`, `svc_stream_fail`, `svc_stream_no_service`, `client_frames_throttled`, `call_signal_dropped`,
`client_upgrade_failed`, `client_frames_invalid`, `push_write_failed`) and `switchboard client status` (side-effect and
presence queues, presence counters).

Logging: JSON lines on stderr in release (`[Basic] LogLevel` / `LOG_LEVEL`, default `info`; `[Basic] LogFormat` /
`LOG_FORMAT`). Per-connection, per-frame and per-signal lines (connect / close, received frames, call-signal routing,
refused handshakes, malformed frames, failed writes to clients) are DEBUG; at INFO they appear only as the counters
above. Failures that repeat during a Redis outage or under overload (Redis operations, stream appends, full queues)
are written at most once per 30 s with `suppressed=N`. Recovered panics are logged at ERROR with the stack; a panic in
a WebSocket callback closes only that connection (close code 1011).

Optional Slack alerts are sent when `Slack.WebhookUrl` is set. Every threshold defaults to 0 = disabled:

| Alert | Fires when (per 30 s period) |
|---|---|
| Presence | `AlertCooldownSeconds > 0` and one of: presence in flight > `AlertPresenceInFlightThreshold`; more than 50 presence events but none dispatched for `AlertPresenceDispatchZeroRuns` periods; presence queue above `AlertPresenceQueuePercent` % of 8192; more than `AlertPresenceSlowThreshold` dispatches that took over 500 ms |
| Goroutines | goroutines > `AlertGoroutineBaseline + AlertGoroutineDelta` |
| Dispatch queue | client message queue above `AlertDispatchQueuePercent` % of 8192 |
| Redis | Redis failures > `AlertRedisFailThreshold` |
| Connection churn | connections opened + closed > `AlertConnChurnThreshold` |

`AlertCooldownSeconds` is the minimum time between two alerts of the same kind. Failed stream appends
(`svc_stream_fail`), categories without a service (`svc_stream_no_service`) and dropped holder pushes (`push_dropped`)
are only logged.

`GET /health` and `GET /chat-call/health` return `ok` without checking Redis.

## 8. Source layout

| Path | Content |
|---|---|
| `main.go`, `cmd/server/app.go` | entry point; starts the HTTP server on `Basic.HttpAddress` |
| `internal/app` | dependency injection (uber/fx) |
| `internal/config` | configuration loading (`ENV_CONTENTS` or `env.toml`) |
| `internal/server/http` | gin engine, health and docs routes, access log |
| `internal/controller` | registers `GET /chat-call/ws` |
| `internal/service` | connections, presence, dispatch, holder, call signals (`switchboard_*.go`, `broad_caster.go`) |
| `internal/infra` | Redis clients, svcstream delivery to the services (`service_streams.go`) |
| `internal/repo` | `user:login_status` writes |
| `internal/pkg` | UA parsing, instance ID, logging |
