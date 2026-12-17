# Mosavi-Switchboard-Service

Switchboard holds client WebSocket connections (`GET /chat-call/ws`) and connects them with the Mosavi backend
services through Redis. It is the only component that produces the online / offline (presence) events the services
react to.

## What it does

- **Presence.** When a client connection opens or closes, Switchboard sends an `online` or `offline` event to every
  registered service and records the time in `user:login_status:{pubkey}`.
- **Client -> service messages.** JSON frames `{category, encrypt_key, data}` from clients are wrapped into
  `client_message` envelopes and appended to the Redis stream of the service registered for the category.
- **Call signals.** End-to-end encrypted `call-signal` frames are routed from one client to another through the push
  shard streams; Switchboard does not read the ciphertext. A signal is droppable for the recipient (one that does not
  fit the recipient's write queue is dropped and never closes the recipient's connection), its ciphertext is limited
  to `[Limits] CallSignalMaxBytes`, and each sender may relay `CallSignalRate` signals per second (bursts of
  `CallSignalBurst`); signals over either limit are dropped. Known limitation: Switchboard keeps no call state, so a
  signal can be addressed to any user, not only to the other party of a call.
- **Limits per client.** A client frame above `[Limits] MaxFrameBytes` (default 256 KiB) closes the connection with
  1009 before it is read, and a connection may send `MessageRate` frames per second (default 20, bursts of
  `MessageBurst`, default 100); above that its read loop waits, so nothing is dropped.
- **Direct connections.** Clients that connect to Switchboard directly (instead of through ws-gateway) receive
  service pushes through Switchboard, which registers them in the push registry and delivers what ws-gateway forwards.
  They are treated exactly like clients behind ws-gateway; the client version is never consulted.

Current clients connect to ws-gateway, which opens one Switchboard connection per client session and forwards the
client's frames; service pushes to those clients go from the services to ws-gateway without Switchboard.

All of this goes through Redis (streams and Pub/Sub); there is no other transport and no transport setting.

## Security model

Switchboard does **not** verify request signatures. It trusts the `Pubkey` and `Device-Id` headers of the WebSocket
handshake (it only checks that `Pubkey` has 64 characters and `Device-Id` is a UUID), and it trusts
`X-Mosavi-Via: ws-gateway` from ws-gateway. Current clients never connect to it: ws-gateway, which sits behind the
Mosavi gateway (where signatures are verified), opens the Switchboard connection on the client's behalf. Keep
Switchboard on a private network that only ws-gateway can reach; anyone who can reach it directly can connect as any
user. The self-hosting setup in Mosavi-Gateway-Service does not route `/chat-call/*` to it. If you must expose
`/chat-call/ws` through the Mosavi gateway, configure that route with signature verification (`requestVerifyHandler`
with `verify_sign: true`); the sample gateway config already drops a client-supplied `X-Mosavi-Via` header from every
request.

Also keep in mind that `GET /health` and `GET /chat-call/health` return `ok` without checking Redis.

### Network exposure

`[Basic] HttpAddress` defaults to `127.0.0.1:8017` (loopback only) when it is empty, and the sample config uses the same
value. This works when ws-gateway runs on the same host.

If you set any other address (`:8017`, `0.0.0.0:8017`, a private IP, or inside a container, where loopback is not
reachable from other containers), you **must** isolate the port at the network level: a firewall / security group or a
private container network that only ws-gateway can reach. Never publish the port to the internet.

## Requirements

- Go 1.26 (see `go.mod`) to build.
- Redis 6.2 or later (streams with `XADD ... NOMKSTREAM`, Pub/Sub), shared with ws-gateway and the services.
- ws-gateway and the services that consume Switchboard's streams. No SQL database or cloud service is used.

## Configuration

Configuration is TOML. At start-up Switchboard reads the environment variable `ENV_CONTENTS` (the whole TOML text);
when it is not set, it reads `env.toml` from the working directory. [env.example.toml](env.example.toml) is a complete
sample with one comment per key; copy it to `env.toml` and replace the placeholders.

| Section | Keys | Purpose |
|---|---|---|
| `[Basic]` | `Env`, `HttpAddress`, `LogLevel`, `LogFormat` | gin mode (`debug` / `release` / `test`), listen address, log level (`debug` / `info` / `warn` / `error`, default `info`; environment variable `LOG_LEVEL` overrides it) and format (`json` / `console`, default `json`, console with `Env = "debug"` or `"test"`; `LOG_FORMAT` overrides it) |
| `[Redis]` | `Host`, `Port`, `Password`, `TLS`, `SwitchboardDB`, `MomentsDB`, pool settings | one Redis server, two databases |
| `[Slack]` | `WebhookUrl`, `AlertSource`, `AlertCooldownSeconds`, `Alert*` thresholds | optional alerts; 0 disables a threshold |
| `[Limits]` | `MaxFrameBytes`, `MessageRate`, `MessageBurst`, `CallSignalRate`, `CallSignalBurst`, `CallSignalMaxBytes` | what one client may send; 0 = default |

### Deployment

1. Use one Redis server for Switchboard, ws-gateway and the services, and make the databases match:
   - `[Redis] SwitchboardDB` = the database in ws-gateway's `GW_PUSH_REDIS_URL` = the Switchboard Redis database the
     services use for their streams (`gwsvc:*`) and pushes (`gwpush:*`). If they differ, client messages and presence
     events never reach the services, and call signals and pushes to direct clients are lost.
   - `[Redis] MomentsDB` = the database the moments service reads `user:login_status:{pubkey}` from.
2. Point ws-gateway at Switchboard (`GW_SB_URL=ws://<switchboard-host>:<port>/chat-call/ws`).
3. Give every instance a unique instance ID: it is taken from the container platform's task metadata
   (`ECS_CONTAINER_METADATA_URI_V4`) when available, otherwise from `HOSTNAME`, otherwise a random UUID. It names the
   instance's push holder (`sb-{instanceID}`), which must be unique across all instances.

Each service receives client messages and presence only after it has registered its categories in `gwsvc:routes`
(see [docs/switchboard_ws_integration.md](docs/switchboard_ws_integration.md)); messages for unregistered categories
are dropped.

## Data storage

There is no schema to create. Switchboard writes short-lived Redis keys (`switchboard:pubkey:*`, `switchboard:conn:*`,
`gwpush:route:*` holder entries, `user:login_status:*`) and appends to streams that already exist. It never creates a
service stream (`gwsvc:stream:{service}` is created by the consuming service) or a push shard stream (created by
ws-gateway); appends to a missing stream fail. The keys are listed in [docs/architecture.md](docs/architecture.md).

## Build and run

```sh
go build -o switchboard .
cp env.example.toml env.toml   # then edit it
./switchboard                  # or: ENV_CONTENTS="$(cat env.toml)" ./switchboard
curl http://127.0.0.1:8017/health   # -> ok
```

`go test ./...` runs the unit tests; the Redis tests start a throw-away `redis-server` when one is on the `PATH` and are
skipped otherwise.

## HTTP API

The only HTTP routes are `/chat-call/ws`, `/health` and `/chat-call/health`, plus the API document routes when
`Basic.Env = "debug"`:

| Route | Description |
|---|---|
| `GET /chat-call/ws` | client WebSocket (headers `Pubkey`, `Device-Id`, `User-Agent`, optional `X-Mosavi-Via`) |
| `GET /health` | returns `ok` |
| `GET /chat-call/health` | returns `ok` |
| `GET /chat-call/docs`, `/chat-call/docs/openapi.yaml` | API document served from `./docs`, only with `Basic.Env = "debug"` |

The WebSocket protocol and the message formats are in [docs/openapi.yaml](docs/openapi.yaml) and
[docs/switchboard_ws_integration.md](docs/switchboard_ws_integration.md).

## Documentation

- [docs/architecture.md](docs/architecture.md) - transport, connection lifecycle, presence rules, Redis keys, alerts
- [docs/switchboard_ws_integration.md](docs/switchboard_ws_integration.md) - message formats for services and clients
- [docs/openapi.yaml](docs/openapi.yaml) - HTTP and WebSocket endpoints

## Trademarks

"Mosavi" and the Mosavi logo are trademarks and are not licensed under the AGPL. If you distribute a
modified version or run it as a public service, use your own name and logo so that it cannot be confused with the
official Mosavi service.

## License

Copyright (C) 2026 Mosavi

Mosavi-Switchboard-Service is licensed under the [GNU Affero General Public License v3.0](LICENSE).
