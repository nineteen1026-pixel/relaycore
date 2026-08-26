# relaycore

Relaycore is a Go event-delivery engine for service-to-service webhooks. It
routes messages by topic and headers, queues per-endpoint deliveries, signs
requests, applies global and endpoint concurrency limits, retries transient
failures, opens circuit breakers, and exposes delivery state through a JSON
API and an embedded operator console.

The project uses only the Go standard library and has no external runtime
services. See `ARCHITECTURE.md` for component ownership and the delivery data
flow.

## Run

```bash
go run ./cmd/relaycore -once
go run ./cmd/relaycore
```

The second command opens the operator console at `http://127.0.0.1:8090/`.
The local sample uses a deterministic transport, so it does not send data to
the placeholder endpoint URLs.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/api/health` | Liveness response |
| `GET` | `/api/overview` | Queue, state, limiter and store summary |
| `GET, POST` | `/api/endpoints` | List or register endpoints |
| `GET, PUT, DELETE` | `/api/endpoints/{id}` | Manage one endpoint |
| `POST` | `/api/messages` | Submit a JSON message |
| `GET` | `/api/deliveries` | Filter recent delivery records |
| `GET` | `/api/deliveries/{id}` | Inspect one delivery and its attempts |
| `POST` | `/api/drain` | Process currently ready queued work |
| `GET` | `/api/metrics` | Counters and histograms |
| `GET` | `/api/logs` | Filtered in-memory operational logs |

## Verify

```bash
gofmt -w .
go build ./...
go vet ./...
go test ./...
```

## Layout

```text
cmd/relaycore        process entry point
internal/model       domain values and delivery lifecycle
internal/dispatcher  message submission and delivery state machine
internal/delivery    HTTP transport and local simulator
internal/httpapi     operational JSON API
internal/server      component wiring and HTTP lifecycle
web                  embedded operator console
```
