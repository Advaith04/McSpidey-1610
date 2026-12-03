# McSpidey-1610

A hybrid P2P messaging platform

**Status: phase 0.** The WebSocket relay and CLI work in memory. There is no
persistence, auth, TLS, or P2P yet. Read
[`docs/architecture.md`](docs/architecture.md) before changing protocol or
storage decisions.

> Trusted mode: the server does not authenticate clients (`AUTH_MODE=none`).
> It binds to loopback by default. Never expose it to the internet as-is.

## What works today

- Binary protobuf frames over WebSocket.
- One writer per conversation; monotonically increasing `seq`.
- Idempotent sends: resending a `client_msg_id` returns the original `seq`.
- Subscribe with a cursor (`since_seq`) and live fan-out.
- Receipts (`delivered` / `read`) as ordinary sequenced log entries.
- Per-device token-bucket rate limiting.
- Client-side gap detection with re-subscribe and replay dedupe.

Not implemented: Postgres, gRPC serving, groups, files, compose, WebRTC.

## Requirements

- Go 1.27+ (the toolchain version is pinned in `go.mod`).
- `protoc` + the pinned plugins only if you regenerate protobuf code; the
  generated `*.pb.go` files are committed.

## Build

```sh
go build ./...
# or produce binaries:
go build -o bin/relayd ./cmd/relayd
go build -o bin/cli    ./cmd/cli
```

## Test

```sh
gofmt -l .          # must print nothing
go vet ./...
go test ./...
go test -race ./... # what CI runs
```

The `relay` tests cover ordering, concurrent appends, idempotent resend,
subscription replay, slow-subscriber drops, retention, and validation. The
`wsapi` tests run over real `httptest` sockets: send → fan-out → receipt →
idempotent resend, reconnect resume, and rate limiting.

## Run the demo

Terminal 1 — relay:

```sh
go run ./cmd/relayd
# listening on 127.0.0.1:8080
```

Terminal 2 — listen as Bob:

```sh
go run ./cmd/cli listen \
  --user bob --device bob-laptop \
  --conv demo --since 0 --ack=false
```

Terminal 3 — send as Alice:

```sh
go run ./cmd/cli send \
  --user alice --device alice-laptop \
  --conv demo --client-msg-id demo-1 --text "hello bob"
```

Output:

```
seq=1 ts=1796308115611 duplicate=false
```

Bob prints:

```
[seq 1] alice/alice-laptop: hello bob
```

Resume from a cursor (replays only what Bob has not seen):

```sh
go run ./cmd/cli listen \
  --user bob --device bob-laptop-2 \
  --conv demo --since 1 --ack=false
```

Idempotency: rerun the same `send` command with `--client-msg-id demo-1`. It
returns `seq=1 duplicate=true` and does not append a second message.

## Regenerate protobuf

The `.proto` files are the source of truth. Regeneration uses the plugin
versions pinned in `go.mod`'s `tool` block — nothing is installed globally:

```sh
protoc -I proto \
  --plugin=protoc-gen-go="$(go tool -n protoc-gen-go)" \
  --plugin=protoc-gen-go-grpc="$(go tool -n protoc-gen-go-grpc)" \
  --go_out=internal/pb --go_opt=paths=source_relative \
  --go-grpc_out=internal/pb --go-grpc_opt=paths=source_relative \
  proto/v1/envelope.proto proto/v1/frames.proto proto/v1/relay.proto
```

Never hand-edit `*.pb.go`.

## Layout

```
cmd/relayd/        gateway binary (flags, HTTP server, shutdown)
cmd/cli/           send / listen client
internal/auth/     identity from headers (trusted mode)
internal/pb/v1/    generated protobuf types (committed)
internal/relay/    per-conversation single-writer log
internal/wsapi/    WebSocket protocol, rate limiting, subscriptions
proto/v1/          envelope, frames, internal RelayService contract
docs/              architecture and (soon) protocol docs
```

## Design

- [`docs/architecture.md`](docs/architecture.md) — topology, storage, scaling,
  phases, retention, and the decisions behind them.

## Safety notes

- `AUTH_MODE=none`: anyone who can reach the port can act as any user.
- Loopback default (`127.0.0.1`) is the only thing preventing impersonation.
- Messages are in memory: restarting `relayd` loses history.
- `--retention` defaults to 7 days and is enforced lazily on append.
