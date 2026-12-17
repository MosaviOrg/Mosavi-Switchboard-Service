# Integrating with Switchboard

For developers of backend services that receive client messages or presence events from Switchboard, and of clients
that connect to it. [architecture.md](architecture.md) explains the internals.

## 1. Overview

```
client --WebSocket--> (Mosavi gateway | ws-gateway) --WebSocket--> Switchboard --Redis streams--> services
services --Redis shard streams--> ws-gateway --> client
```

- **Switchboard -> service** (`client_message`, `presence`): one Redis stream per service (`svcstream`).
- **Service -> client**: services do not send pushes through Switchboard. They write to the push shard streams
  (`pushstream`), which ws-gateway consumes; Switchboard only delivers the pushes that ws-gateway forwards to it for
  clients connected to Switchboard directly.

Both `svcstream` and `pushstream` are packages of the shared Go library Mosavi-Go-Common.

## 2. Redis

Switchboard, ws-gateway and the services must use the **same Redis server and the same database** for these keys:

| Component | Setting |
|---|---|
| Switchboard | `[Redis] SwitchboardDB` |
| ws-gateway | the database in `GW_PUSH_REDIS_URL` |
| services | their Switchboard Redis database setting |

Switchboard also writes `user:login_status:{pubkey}` into `[Redis] MomentsDB`; set it to the database the service
that reads this key uses.

## 3. Receiving messages from Switchboard

### 3.1 Registration

A service consumes the stream `gwsvc:stream:{service}` with the consumer group `svc` and registers the categories it
handles. `svcstream.Consumer` does this:

1. `XGROUP CREATE gwsvc:stream:{service} svc $ MKSTREAM` (Switchboard never creates the stream; until it exists,
   appends for the service fail).
2. `HSET gwsvc:routes {category} {service}` for every category.
3. `SET gwsvc:alive:{service} {instance} EX 30`, renewed every 10 seconds.

The instances of one service compete for the entries of its stream. Each entry has one field, `payload`, holding the
JSON message.

Switchboard looks up `gwsvc:routes` for every message. A registered category is used whether or not
`gwsvc:alive:{service}` exists (entries wait in the stream while the service restarts); a category that nobody has
registered is dropped.

### 3.2 `client_message`

```json
{
  "type": "client_message",
  "pubkey": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "device_id": "2c46f1bc-a1f0-4d72-9aaf-40dfd31df824_2026-02-09T10:00:00.000000000Z",
  "category": "officialAccount",
  "encrypt_key": "optional",
  "data": {"cmd": "send", "data": {}},
  "timestamp": 1710000000
}
```

- `pubkey` is the `Pubkey` header of the client's connection, `device_id` is `{Device-Id header}_{connect time}`.
- `category`, `encrypt_key` and `data` are copied from the client frame; Switchboard does not decrypt or validate them.
- The stream it goes to is chosen by the **delivery category**, which can differ from `category`: `chat-call`,
  `moments` and `channel-call` get the `pre-` prefix for clients whose User-Agent contains `Environment/pre`. A service
  that should receive those messages registers the delivery category. The client version plays no part.
- `timestamp` is the Unix time (seconds) when Switchboard built the envelope.

### 3.3 `presence`

```json
{
  "type": "presence",
  "event": "online",
  "pubkey": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "device_id": "2c46f1bc-a1f0-4d72-9aaf-40dfd31df824_2026-02-09T10:00:00.000000000Z",
  "environment": "pre",
  "timestamp": 1710000000
}
```

- `event` is `online` or `offline`; events are per connection (pubkey + device), not per user.
- `environment` is omitted for clients without an `Environment/` token in their User-Agent.
- Each registered service receives one copy, filtered by environment (`pre-*` categories receive events of `pre`
  clients); the client version plays no part.
- `offline` is not sent when the same device has already reconnected, it is delayed by one second, and the same event
  for the same device is sent at most once every 3 seconds per Switchboard instance. Ordering between events is not
  guaranteed. When a Switchboard instance stops, it sends no `offline` for its connections.

## 4. Sending to clients

Write to the push shard streams with `pushstream.Send` (or the `switchboard` client package of the shared library,
which wraps it). The frame a client receives is built by `pushstream.ClientFrame`:

```json
{"category": "moments", "encrypt_key": "optional", "data": {}}
```

`pushstream.Send` writes only for users that have an entry in `gwpush:route:{pubkey}` (connected to ws-gateway or to a
Switchboard holder) and returns the others as offline.

## 5. Client connection

```
GET /chat-call/ws
Pubkey: <64-character hex public key, lower case>
Device-Id: <UUID>
User-Agent: Version/1.9.0 Build/1000 OS/ios ...
```

- The request must come through the Mosavi gateway, which verifies the signature headers. Switchboard itself checks
  only that `Pubkey` has 64 characters and that `Device-Id` is a UUID; otherwise the upgrade is answered with
  `400 Bad Request` (`gws: unauthorized`).
- Switchboard sends no pings. Send a WebSocket Ping or a frame with the bytes `ping` (answered with `pong`) at least
  every 20 seconds, or the connection is closed.
- Frames to services: `{"category": "...", "encrypt_key": "...", "data": ...}`.
- Call signals to another user:
  `{"category": "call-signal", "data": {"recipient_pubkey": "...", "recipient_device_id": "...", "ct": "..."}}`;
  the recipient receives `{"category": "call-signal", "data": {"from": "<sender>", "ct": "..."}}`.
- Frames from services arrive as `{"category": "...", "encrypt_key": "...", "data": ...}`; for `chat-call` without
  `encrypt_key` the frame is the bare `data`.
