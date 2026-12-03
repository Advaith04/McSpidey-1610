# McSpidey-1610

Hybrid P2P messaging platform: relay fabric is the correctness path, P2P (WebRTC) is an optimization.

**Read `docs/architecture.md` before changing protocol, storage, or topology decisions.** Wire contract will live in `docs/protocol.md`.

## Stack

- Go, single module. Protobuf for every wire format (WS frames, gRPC).
- WebSocket (`github.com/coder/websocket`) is the client live path; REST is control-plane only.
- gRPC (`google.golang.org/grpc`) is internal-only, phase 1+.
- Postgres for the durable log, Redis for sessions/presence, MinIO for blobs — via docker compose.
- v1 is **trusted mode**: `AUTH_MODE=none`, signatures generated but unverified (`VERIFY_SIGS=false`). Never expose publicly.

## Commands

```
make proto   # regenerate Go from proto/ (needs protoc + plugins)
make test    # go vet + go test ./...
make build   # build relayd and cli into bin/
make run     # start relayd locally
docker compose up
```

## Conventions

- `proto/` is the source of truth. Never hand-edit generated `*.pb.go`; commit them so the repo builds without protoc.
- Ordering lives in one place: per-conversation single writer in `internal/relay`.
- Appends are idempotent on `(device_id, client_msg_id)`. Resend must return the original `seq`.
- One message ordering path. Don't add a second send path without updating `docs/protocol.md`.
- No auth, E2EE, moderation, or P2P in v1 unless the architecture doc changes first.
- Update `docs/protocol.md` in the same change as any protocol change.

## Verification

- `go vet ./... && go test ./...` must pass before claiming done.
- For protocol/resume changes, include a test that covers reconnect and duplicate resend.
- Never claim a server is "working" without actually running it and exercising the flow.
