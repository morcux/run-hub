# ⚡ run-hub

**Self-hosted hub for running tasks on remote machines — with live log streaming.**

Connect workers from anywhere over a single outbound gRPC stream (no inbound ports, NAT-friendly), trigger tasks over HTTP, and watch stdout/stderr stream back in real time. Build your own workers in a few lines of Go with the SDK.

```
$ curl -N -H "Authorization: Bearer $HUB_TOKEN" \
    "https://hub.example.com:8080/run?clientId=build-server&action=run&payload=make%20test"

event: log
data: {"stream":"stdout","text":"ok   run-hub/internal/hub  0.31s","time":"2026-07-14T16:20:03Z"}

event: result
data: {"text":"task completed successfully","exitCode":0,"time":"2026-07-14T16:20:04Z"}
```

## How it works

```mermaid
flowchart LR
    subgraph anywhere["Anywhere (behind NAT)"]
        W1["worker: build-server"]
        W2["worker: gpu-box"]
        W3["custom worker<br/>(your Go code + SDK)"]
    end

    subgraph hub["run-hub"]
        G["gRPC :50051"]
        H["HTTP API :8080"]
        S["task store<br/>history + live subscribers"]
    end

    P["web panel"]
    C["curl / CI / scripts"]

    W1 -- "outbound stream" --> G
    W2 -- "outbound stream" --> G
    W3 -- "outbound stream" --> G
    G <--> S
    S <--> H
    P -- "JSON + SSE" --> H
    C -- "SSE" --> H
```

Workers dial **out** to the hub and hold one bidirectional gRPC stream: the hub pushes tasks down, workers stream logs and results back. Callers talk to the hub's HTTP API and receive output as Server-Sent Events — while the task is still running.

## Features

- **Live output** — stdout/stderr stream to the caller line by line, tagged and timestamped
- **Worker SDK** — write a custom worker in ~20 lines of Go; reconnect, heartbeats, timeouts and panics are handled for you
- **Web panel** — workers, task history, live logs, one-click task launch
- **Single shared-token auth** for both gRPC and HTTP, TLS everywhere; the hub enforces task ownership, so one worker can't report into another worker's task
- **Task timeouts** enforced on the worker, protocol versioning in the handshake
- **One static binary** per component; deploy with docker compose or plain systemd

## Quick start

### Docker Compose

```bash
git clone https://github.com/morcux/run-hub && cd run-hub
HUB_TOKEN=$(openssl rand -hex 24) docker compose up --build
```

This starts a hub and one worker named `worker-1`. Run your first task:

```bash
curl -N -H "Authorization: Bearer $HUB_TOKEN" \
  "http://localhost:8080/run?clientId=worker-1&action=run&payload=echo%20hello"
```

### From source

```bash
# hub
HUB_TOKEN=secret go run ./cmd/hub

# worker (another terminal / another machine)
HUB_TOKEN=secret go run ./cmd/worker -client-id worker-1 -master-addr localhost:50051

# task
curl -N -H "Authorization: Bearer secret" \
  "http://localhost:8080/run?clientId=worker-1&action=run&payload=uname%20-a"
```

## Web panel

The panel is a static page in [`web/`](web/) — no build step, no Node. Serve it with anything:

```bash
python3 -m http.server 5173 -d web
# open http://localhost:5173, enter the hub URL and token
```

Point `cors_origin` in the hub config at the panel's origin (or leave the default `*`).

![workers and tasks](docs/screenshot-panel.png)

![live logs](docs/screenshot-logs.png)

## Writing your own worker

Actions are just named handlers. The reference worker ships `run` (shell); your workers can expose anything:

```go
package main

import (
    "context"
    "os"

    "github.com/morcux/run-hub/pkg/worker"
)

func main() {
    w, err := worker.New(worker.Config{
        ClientID:   "deploy-bot",
        MasterAddr: "hub.example.com:50051",
        Token:      os.Getenv("HUB_TOKEN"),
        TLSCAFile:  "ca.pem",
    })
    if err != nil {
        panic(err)
    }

    w.Handle("deploy", func(ctx context.Context, t *worker.Task) (worker.Result, error) {
        t.Logf("deploying %s...", t.Payload)
        if err := deploy(ctx, t.Payload); err != nil {
            return worker.Result{}, err // reported to the caller as an error event
        }
        t.Log("done")
        return worker.Result{}, nil // exit code 0
    })

    w.Run(context.Background())
}
```

The SDK handles connection, hello/protocol handshake, heartbeats, automatic reconnect, task timeouts (the `ctx` passed to your handler carries the caller's deadline) and recovers handler panics. `Task.Log`/`Logf`/`LogStderr` stream to the caller live. Return a `Result` for "the task ran" (any exit code), an `error` for "the task couldn't run".

## HTTP API

All endpoints require `Authorization: Bearer <token>` when a token is configured.

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/run` | Submit a task: `{"clientId","action","payload","timeoutSec"}` → `{"requestId"}` |
| `GET` | `/api/workers` | Connected workers with last-seen and running-task counts |
| `GET` | `/api/tasks?limit=N` | Recent tasks, newest first |
| `GET` | `/api/tasks/{id}` | One task including its logs |
| `GET` | `/api/tasks/{id}/events` | Task output as SSE: full history replay, then live |
| `GET` | `/run?clientId=&action=&payload=&timeoutSec=` | Submit + stream in one request (curl-friendly) |

SSE events are `log` (`{stream, text, time}`), then exactly one `result` (`{text, exitCode, time}`) or `error` (`{text, time}`).

## Configuration

### Hub

`hub -config hub.yaml`, see [hub.example.yaml](hub.example.yaml). Precedence: defaults < YAML < environment.

| YAML | Env | Default | |
|---|---|---|---|
| `grpc_addr` | `HUB_GRPC_ADDR` | `:50051` | worker endpoint |
| `http_addr` | `HUB_HTTP_ADDR` | `:8080` | HTTP API |
| `cors_origin` | `HUB_CORS_ORIGIN` | `*` | origin of the web panel |
| `tls.cert`, `tls.key` | `HUB_TLS_CERT`, `HUB_TLS_KEY` | — | enables TLS for gRPC + HTTPS |
| `auth.token` | `HUB_TOKEN` | — | shared secret; empty disables auth ⚠️ |
| `auth.token_file` | `HUB_TOKEN_FILE` | — | read secret from file (docker/k8s secrets) |

### Reference worker

| Flag | Env | Default |
|---|---|---|
| `-client-id` | `HUB_CLIENT_ID` | `client-1` |
| `-master-addr` | `HUB_MASTER_ADDR` | `localhost:50051` |
| `-tls` | `HUB_TLS=true` | off |
| `-tls-ca` | `HUB_TLS_CA` | — |
| — | `HUB_TOKEN` | — |

### TLS

Self-signed certificate for testing:

```bash
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes \
  -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

HUB_TOKEN=secret hub -config hub.yaml        # tls.cert/tls.key in the yaml
HUB_TOKEN=secret worker -tls-ca cert.pem     # worker trusts your CA
```

## Project layout

```
cmd/hub/         hub binary (config: koanf — YAML + env)
cmd/worker/      reference shell worker, an example of using the SDK
pkg/worker/      public worker SDK            ← import this
proto/           wire contract + protocol version
internal/hub/    registry, task store, gRPC + HTTP servers
web/             static web panel (no build step)
```

`pkg/worker` and `proto` are the public, versioned API. Everything under `internal/` may change freely.

## Development

```bash
go test -race ./...   # concurrency-heavy code (task store, SDK dispatch) is covered under the race detector
go vet ./...
```

After changing `proto/hub.proto`, regenerate the bindings (needs `protoc` with the Go plugins):

```bash
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/hub.proto
```

## Protocol

One gRPC bidi stream per worker (`proto/hub.proto`). The worker opens with `Hello{protocol_version}`; the hub rejects incompatible versions explicitly. Then: hub → `ServerMessage{request_id, action, payload, timeout_seconds}`, worker → log lines, a final result or error, plus heartbeats every 15s (the hub drops workers silent for 45s, failing their running tasks so callers never hang).

## Roadmap

- [ ] Task history persistence (SQLite)
- [ ] Per-worker tokens with revocation
- [ ] Panel login separate from worker tokens
- [ ] Worker labels & routing (`run on any worker with label=gpu`)
