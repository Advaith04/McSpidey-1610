# P2P Distributed Messaging Platform — Architecture & Implementation Plan

Status: draft v0.4 — stack, deployment, and auth posture resolved
Repo: `McSpidey-1610` (greenfield)
Last updated: 2026-11-30

---

## 1. Goals & non-goals

### Goals
- **Fast:** p99 send→deliver < 100 ms within a region; no per-message consensus on the hot path.
- **Resumable:** survive disconnects, restarts, and intermittent failures with zero message loss and no duplicate effects.
- **Async delivery:** messages reach offline recipients via store-and-forward.
- **Scalable by design:** 10K+ users, architecture must hold at 100K+ without a rewrite. MVP is small groups.
- **P2P where it pays:** direct peer delivery for latency/bandwidth, especially file transfer, with automatic relay fallback.
- **Chat + file sharing.**
- **"WhatsApp/Telegram-like, but the server isn't always moderating."**

### Non-goals (explicitly deferred)
- End-to-end encryption (design a seam, don't build it yet).
- Federation between independent operators.
- Large public channels (10K+ members per conversation).
- Mobile background delivery / push notifications.
- Server-side content moderation.

---

## 2. Load-bearing decisions

1. **The relay fabric is the correctness path; P2P is an optimization.**
   True P2P cannot provide async delivery or resumability — someone must hold messages while a peer is offline. Therefore durability and ordering live in the relay, and P2P can fail without degrading correctness.

2. **One message bus, two transports.**
   A message is a durable entry in a per-conversation log. It may travel over WebSocket (relay) or WebRTC data channel (direct). Ordering, dedupe, resume, and ack semantics are identical on both paths. Clients never branch on transport.

3. **Single writer per conversation (sequencer).**
   Each conversation has one "home" node that assigns a monotonic `seq`. 1:1 → hash `conversation_id` to a node. Groups → the group's owning relay. No vector clocks, no CRDTs, no Raft on the hot path.

4. **Persist the log, stream the diffs.**
   Every conversation is an append-only log keyed `(conversation_id, seq)`. Reconnect = "stream everything after `last_seq`." This single primitive covers reconnect, multi-device sync, and new-device backfill.

5. **Boring storage now, seam for scale.**
   Redis for ephemeral state, Postgres for the durable log, S3 for blobs, Redis Streams for internal fan-out. Cassandra/ScyllaDB and Kafka/NATS are *later* behind the same interfaces.

6. **At-least-once delivery, exactly-once effect.**
   Client outbox + `client_msg_id` + server-side dedupe on `(sender_device, client_msg_id)`.

---

## 3. Topology

```
                 ┌───────────── signaling ─────────────┐
   CLI A ◄───────┤                                      ├───────► CLI B
     │           │        Relay fabric (WS gateways)    │           │
     │           │  ┌────────┐  ┌────────┐  ┌────────┐  │           │
     └──P2P──────┼─►│ GW-1   │  │ GW-2   │  │ GW-N   │◄─┼─────P2P──┘
     (WebRTC)    │  └───┬────┘  └───┬────┘  └───┬────┘  │   (WebRTC)
                 └──────┼───────────┼───────────┼───────┘
                        │  session registry / pub-sub (Redis)
                        ▼
              ┌──────────────────────────────┐
              │ Sequencer + durable log      │
              │ (Postgres → Cassandra later) │
              └──────────────────────────────┘
                        │
                   blobs (S3/MinIO)
```

### Relay roles (keep distinct)
| Role | Job | Knowledge required |
|---|---|---|
| Rendezvous / signaling | Tell peer A how to reach peer B (ICE candidates, NAT info) | User/device IDs |
| Store-and-forward relay | Hold messages for offline recipients until acked, then delete | Routing keys |
| Media relay (TURN-like) | Forward bytes when direct connection is impossible | Nothing (dumb pipe) |

---

## 4. Components

- **Gateway (stateless, N replicas):** terminates WebSocket, authenticates devices, parses envelopes, routes to conversation home, fans out to connected recipients, streams resumes.
- **Sequencer / log service:** per-conversation single writer; assigns `seq`; performs group commit + fsync; publishes to the event bus.
- **Fan-out service:** consumes the log, writes to per-user inboxes (small groups) or supports read-fan-out (large groups), delivers read/delivery receipts.
- **Session registry:** Redis mapping `user/device → gateway instance` + presence; enables any gateway to route to any connection (no sticky sessions).
- **Signaling service:** WebRTC offer/answer/ICE exchange over the existing WS.
- **Blob service:** presigned S3/MinIO URLs, chunked resumable uploads, P2P direct transfer coordination.
- **Sync API (HTTP):** REST + SSE fallback reading the same log. Designed now, implemented later for mobile/web.

### Go stack (v1)

| Concern | Choice |
|---|---|
| Internal RPC (server↔server) | `google.golang.org/grpc` + `protoc-gen-go-grpc`, mTLS on the private network |
| WebSocket | `github.com/coder/websocket` (formerly nhooyr) — context-aware, low overhead |
| REST edge | `github.com/go-chi/chi/v5`; optionally `grpc-gateway` to generate REST from the same protos |
| Wire format | protobuf on WS and gRPC; JSON only on REST control endpoints |
| Postgres | `github.com/jackc/pgx/v5` (+ `pgxpool`) |
| Redis | `github.com/redis/go-redis/v9` (Streams for fan-out) |
| WebRTC (phase 3) | `github.com/pion/webrtc/v4` |
| CLI | `github.com/spf13/cobra` |
| Config | env + `gopkg.in/yaml.v3`; `slog` for structured logs |
| Tracing/metrics | `go.opentelemetry.io/otel` + Prometheus exporter |
| Migrations | `golang-migrate/migrate` |

Single Go module with `cmd/gateway`, `cmd/sequencer`, `cmd/cli`, and `internal/...` packages. Deploy as one binary with subcommands for self-hosted simplicity. Protos live in `proto/` and are the single source of truth for envelopes and internal RPCs.

### Transport matrix — who speaks what

| Link | Protocol | Used for | Notes |
|---|---|---|---|
| Client ↔ Gateway (live) | **WSS**, protobuf frames | send/receive envelopes, acks, receipts, typing, presence, resume, WebRTC signaling | the hot path |
| Client ↔ Edge (control) | **HTTPS + REST** (JSON) | auth/refresh, device registration, conversation/member CRUD, history pagination, export/import, presigned URL minting | no streaming |
| Client ↔ Blob store | **HTTPS** direct to S3/MinIO (presigned, resumable/tus) | file upload/download | bytes never traverse the gateway |
| Peer ↔ Peer | **WebRTC data channel** (DTLS) | direct chat + bulk file transfer when both online | phase 3; always falls back to relay |
| WS-blocked networks | **HTTPS + SSE** | degraded live stream over the same log | later; reuses `last_seq` |
| Gateway ↔ Sequencer ↔ Fan-out | **gRPC + mTLS** | `Append`, `ReadLog` (server-streaming), directory lookups | internal only |
| Gateway ↔ Gateway | **Redis Streams / pub-sub** | route an event to the gateway owning the socket | a message bus, *not* gRPC |

Rules:
- **gRPC is never exposed to clients.** Clients use WS + REST only.
- **gRPC is not a message bus.** Cross-gateway fan-out goes through Redis.
- **GraphQL is not used.** Optional read-only BFF later, if a web dashboard needs it.
- Client transport is identical across gateways; any gateway can serve any connection via the session registry.

### REST surface (v1, control plane only)

```
POST   /api/v1/auth/login | /refresh | /logout
POST   /api/v1/devices              DELETE /api/v1/devices/{id}
GET    /api/v1/me
GET    /api/v1/conversations        POST /api/v1/conversations
PATCH  /api/v1/conversations/{id}
GET    /api/v1/conversations/{id}/members   POST /api/v1/conversations/{id}/members
GET    /api/v1/conversations/{id}/messages?before_seq=&limit=
POST   /api/v1/attachments          # mint presigned upload URL
GET    /api/v1/attachments/{id}     # mint presigned download URL
```

Message sending, acks, and receipts are **WS-only in v1** — one live path, one ordering path. If the SSE fallback ships later, it needs a matching `POST /conversations/{id}/messages` degraded send path: it must go through the same `Append` + idempotency, so ordering still comes only from the sequencer. History export/import is entirely client-local and needs no endpoint.

---

## 5. Protocol

### Identity
- `user` → many `devices`. Each device has its own keypair (and later its own bearer token; v1 has no tokens).
- Transport: TLS. Messages are **signed by the sending device** even without E2EE, so a compromised relay cannot forge sender identity.
- Envelope crypto is **pluggable**; E2EE (MLS) can be added without a wire-format change.

### Envelope
```
{
  conv_id:        uuid,
  client_msg_id:  uuidv7,        // client-generated, idempotency key
  seq:            uint64,        // server-assigned, per conversation
  sender_user:    uuid,
  sender_device:  uuid,
  type:           enum(message, receipt, membership, typing, ...),
  payload:        bytes,         // protobuf
  ts:             int64,         // server receive time (authoritative)
  sig:            bytes          // device signature
}
```

### ACK levels (do not conflate)
1. `server_ack(seq)` — durably logged; sender may drop from outbox.
2. `delivered(device)` — reached a recipient device.
3. `read(device)` — user saw it; a receipt *message*, not transport state.

### Resume
- Client stores `last_seq` per conversation.
- Reconnect → `SUBSCRIBE conv since=last_seq`.
- Server streams from Redis ring buffer (recent window) or the durable log.
- Gap detected in `seq` → client fetches the missing range.
- Same mechanism powers multi-device sync and new-device backfill.

### Idempotency
- Server dedupes on `(sender_device, client_msg_id)` with a ~24h window.
- Client retries forever from the outbox until `server_ack`.
- Duplicate delivery is harmless; duplicate *effect* is not.

### Multi-device
- Every message fans out to **all** devices of a user; each device has its own cursor.
- Model this from day one — it is where homegrown messengers quietly break.

---

## 6. Data model (initial)

```
users            (id, handle, created_at)
devices          (id, user_id, pubkey, last_seen, revoked_at)
conversations    (id, kind[dm|group], home_node, created_at, last_seq)
members          (conv_id, user_id, role, joined_seq, left_seq)
messages         (conv_id, seq, client_msg_id, sender_user, sender_device,
                  type, payload, ts, PRIMARY KEY (conv_id, seq))
idempotency      (sender_device, client_msg_id, conv_id, seq, expires_at)
receipts         (conv_id, seq, device_id, kind[delivered|read], ts)
attachments      (id, conv_id, uploader, size, sha256, blob_key, status)
outbox_inbox     (user_id, conv_id, seq)   -- fan-out for small groups
```

- `messages` partitioned by `conversation_id` (and time at scale).
- `seq` is per-conversation monotonic → cheap total order.
- IDs are UUIDv7 (time-ordered, index-friendly).

---

## 7. Storage & scaling

| Layer | MVP (≤10K users) | Scale path | Why |
|---|---|---|---|
| Session routing, presence, recent buffer, rate limits, idempotency | Redis | Redis Cluster | Ephemeral, hot, TTL-friendly |
| Durable log | Postgres, partitioned by `conversation_id` | Cassandra/ScyllaDB, or Kafka→S3 tier | `(conv_id, seq)` is a natural partition key for both |
| Blobs | S3/MinIO + presigned URLs | same | Never stream files through gateways |
| Internal event bus | Redis Streams | NATS JetStream / Kafka | Don't run Kafka until >1 service needs replay |

### Making it "blazing fast"
- **Group commit:** batch log appends every ~1–5 ms, ack after group fsync.
- **Write-behind materialization:** index/read-model updates off the hot path.
- **Binary framing** (protobuf/MessagePack) on the WS hot path; no compression below ~1 KB.
- `TCP_NODELAY`, heartbeats ~25 s, bounded per-connection queues with backpressure.
- Avoid per-message DB round trips in the send path.

### Fan-out strategy
- Small groups (≤100): **write fan-out** to per-user inboxes.
- Large groups (later): **hybrid** — write fan-out for active members, read fan-out + cursor scans for the tail.

---

## 8. P2P layer (phase 3, deliberately deferred)

- Transport: **WebRTC data channels** (reuses DTLS, covers desktop now and web/mobile later). Raw QUIC is a desktop-only alternative.
- Signaling over the existing relay WebSocket (offer/answer/ICE).
- **Fallback policy:** if a direct channel isn't established within N ms (or fails), send over relay. Both paths produce the same durable log entry.
- P2P's real payoff: **file transfer** (bulk bytes) and same-LAN/latency wins. Chat correctness never depends on it.
- Track **P2P success rate** as a first-class metric; if it's low, don't invest further.

### History export/import (client-owned history)

Because the server keeps only 7 days, long-term history lives on clients.

- **Archive format:** `.mchat` = zstd-compressed tar containing:
  - `manifest.json` — format version, user/device, conversation list, per-conv `seq` ranges, blob hashes
  - `conversations/<conv_id>/messages.pb` — length-delimited `Envelope`s (original `seq`, `ts`, `sig` preserved)
  - `blobs/<sha256>` — content-addressed attachments
- **Export:** local store only; no server call. Envelopes remain independently verifiable.
- **Import:** verify each `sig` against the `sender_device` key; dedupe on `(conv_id, seq)` and `(sender_device, client_msg_id)`; insert as **historical rows** without moving the live sync cursor. Blobs verified by SHA-256 before storing.
- **Peer history sync (phase 7):** two devices exchange manifests over a WebRTC data channel and pull missing `(conv_id, seq)` ranges + blobs. This is how a new device recovers pre-window history with no server involvement.
- **Caveat:** imported rows may predate server retention — never re-upload them as new messages. Dedupe keys make it safe, but the client must treat them as read-only history.

---

## 9. Failure model

- **At-least-once delivery** end to end; idempotent effects.
- **Client outbox** is durable (survives app restart); drains on reconnect.
- **Server restart:** log survives in Postgres; gateways are stateless; Redis session registry rebuilt by clients reconnecting.
- **Split brain:** impossible on the hot path by construction (single writer per conversation).
- **Duplicate delivery:** expected and harmless.
- **Clock skew:** server `ts` is authoritative; client timestamps are advisory only.
- **Poison messages:** size/type limits at the gateway; reject before sequencing.

---

## 10. Security (no auth, no E2EE in v1)

**v1 runs in trusted mode: `AUTH_MODE=none`.** The server does not authenticate clients — any client that can reach the gateway can act as any user. That is acceptable **only** for a local/dev deployment. Bind the gateway to localhost or a private network; never expose it to the public internet as-is.

Constraints and the seams that keep this cheap to fix later:

- **No auth in v1.** Identity is a client-supplied `user_id` + `device_id` in the WS handshake and REST headers. Isolate it behind an `internal/auth` interface so `AUTH_MODE=token` (per-device bearer tokens) can be added without touching handlers.
- **Signing stays on.** Devices generate an Ed25519 keypair and sign envelopes from day one. v1 accepts unverified signatures (`VERIFY_SIGS=false`); the fields and CLI plumbing exist, so enabling verification later is a config flip, not a protocol change.
- **Trust boundary:** the compose network only. If it must be reachable, front it with WireGuard/SSH tunnel.
- **TLS everywhere even in dev** (self-signed or Caddy internal CA), so the transport code path matches production.
- **Rate limits still apply** (per IP/device) — without auth, accidental client loops are the main hazard.
  - Suggested v1 defaults: 20 msg/s sustained / 50 burst per device; 200 msg/s per conversation; 10 new WS connections/min per IP; 5 concurrent connections per device; 1 MB max frame; 4 KB max envelope payload before rejection.
  - Implement as an in-memory token bucket per gateway in v1; move counters to Redis when gateways scale out (phase 2), keyed by device so limits survive reconnects.
  - Violations: send an error frame + close with a rate-limit code; never silently drop.
- **Retention:** delete on ack; hard-delete after 7 days.
- **No moderation layer.** Relays never inspect payloads.
- **E2EE seam preserved:** opaque `payload`, signature covers ciphertext later.

---

## 11. Implementation phases

| Phase | Scope | Exit criteria |
|---|---|---|
| **0. Spec + harness** (~1 wk) | `docs/protocol.md`, protobuf definitions (envelope + gRPC services), in-memory fake relay, two CLI clients, `docker-compose.yml` skeleton | `docker compose up` + two terminals chat; protocol is written down, not just coded |
| **1. Relay MVP** | One WS gateway + REST edge, gRPC gateway↔sequencer, device identity (`AUTH_MODE=none`), 1:1 chat, Postgres log, resume cursor, idempotent outbox, receipts | `kill -9` the server mid-chat → restart → **zero loss, zero dupes** |
| **2. Scale out** | Docker Compose multi-instance → Kubernetes, N stateless gateways, Redis session registry + pub/sub, conversation→home mapping, presence | Load test: 10K concurrent WS, p99 send→deliver < 100 ms same region |
| **3. P2P fast path** | WebRTC data channels, signaling over relay, automatic fallback, P2P success metric | Chat works with P2P blocked; P2P used when possible, invisibly |
| **4. Groups** | Membership events, fan-out strategy, receipts, ephemeral typing; mid-conversation join backfill | 100-member group behaves correctly through joins/leaves |
| **5. Files** | Chunked resumable uploads (tus-style), S3, direct P2P transfer, thumbnails, checksums | Interrupt a 1 GB upload at 80%, resume, checksum matches |
| **6. Harden** | Rate limits, abuse controls, OpenTelemetry per-conversation tracing, retention/GC jobs (7-day), backups | Chaos tests pass: partition, duplicate, clock skew, crash loops |
| **7. Later** | History export/import + peer history sync, MLS-based E2EE, large channels, mobile push, federation | — |

### Testing strategy
- **Property-based tests** for resume/ordering/idempotency (model the log as a sequence, assert client converges).
- **Deterministic simulation** for the protocol core (fake network, duplicate/reorder/drop).
- **Chaos tests:** network partitions, gateway kills, Redis failover, clock skew.
- **Load tests:** k6 for WS fan-out; target 10K conns/node before horizontal scale-out.
- **Golden transcripts:** recorded envelope streams replayed as regression fixtures.

### Observability
- OpenTelemetry traces keyed by `conv_id` / `client_msg_id`.
- Metrics: WS conns/gateway, send→server_ack p50/p99, server_ack→delivered p99, resume lag, outbox depth, dedupe hits, P2P success rate, Redis/Postgres latency.
- Structured logs with correlation IDs; per-conversation sampling for debugging.

### Deployment path: compose now, Kubernetes at phase 2

**v1 target: a single `docker-compose.yml` file.** One Go image, multiple commands.

```
services:
  gateway      # :8080 -> WS /ws + REST /api/v1; TLS via Caddy sidecar or internal CA
  sequencer    # :8443 gRPC (mTLS); owns per-conversation seq
  postgres     # volume: pgdata, healthcheck, tuned for group commit
  redis        # volume: redisdata, appendonly yes
  minio        # volume: miniodata, init container creates the blobs bucket
  caddy        # TLS termination + reverse proxy (only if not terminating in gateway)
```

- `docker compose up` must bring a working system with zero manual steps (seeded demo users/devices, bucket created).
- Same network only; no auth, so gateway is `127.0.0.1:8080` by default.
- Healthchecks on every service; `depends_on: condition: service_healthy`.
- Secrets via `.env`, never baked into the image.

**Kubernetes migration trigger:** when you need more than one gateway (phase 2). Then:
- Deployments: `gateway` (HPA on open WS connections, not CPU), `sequencer` (one replica per conversation-home shard; start with 1).
- StatefulSets (or managed services): Postgres, Redis, MinIO.
- Ingress must support **WS upgrade + long timeouts** (nginx: `proxy_read_timeout 3600s`, `proxy_buffering off`).
- Pod disruption budgets + graceful drain: on SIGTERM, stop accepting, keep sockets open for a drain window, then close with a `reconnect` hint.
- Do **not** use sticky sessions; the session registry in Redis is the routing layer.

---

## 12. Decisions (resolved 2026-11-30)

| Decision | Choice |
|---|---|
| Language | **Go** for gateways, sequencer, and CLI. |
| Deployment | **Self-hosted, single region.** Docker Compose first; Kubernetes at phase 2. Blobs on MinIO/S3-compatible. |
| Auth | **None in v1** (`AUTH_MODE=none`) behind an `internal/auth` seam; device signing on, signature verification off. |
| Moderation | **None.** No server-side content moderation and no per-group admin/moderation features. Relays never inspect payloads. |
| Retention | **7 days server-side** for message payloads and undelivered queues. Clients keep full local history. |
| File sharing | Phase 5 per plan (not MVP-critical). |

### Consequences of 7-day retention (must be designed for)

- **Offline > 7 days ⇒ messages expire.** Sender gets no synthetic "failed" state; just no delivery. Document this in the UI.
- **New-device backfill is capped at 7 days.** Older history lives on devices that already had it. The **export/import + peer history sync** design in §8 is the answer: a new device recovers pre-window history from a `.mchat` archive or directly from a peer, never from the server.
- **Receipts/idempotency TTLs must be ≤ retention** (currently `client_msg_id` dedupe at 24h — fine).
- **GC job** deletes `messages` rows, blobs, and inbox entries older than 7 days on a schedule; retention is a config value, not a hard-coded constant.

Remaining open item: none blocking phase 0. Revisit retention before mobile launch.

---

## 13. Risks

| Risk | Mitigation |
|---|---|
| Over-investing in P2P early | Relay-first; P2P only in phase 3, justified by file-transfer payoff |
| Sticky-session dependency in WS LB | Session registry + pub/sub, no stickiness (phase 2 mandatory) |
| Mobile breaks pure WS later | Design HTTP/SSE sync fallback now over the same log |
| Cassandra migration pain | Abstract the log behind an interface; keep `(conv_id, seq)` key shape |
| Multi-device sync bugs | Model per-device cursors from day one; test with 3+ devices |
| Fan-out write amplification at scale | Start write-fanout (small groups); add hybrid read-fanout beyond ~100 members |
