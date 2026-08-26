# Relaycore architecture

## Purpose

Relaycore is a small event-delivery middleware service. Producers submit a
JSON message once; Relaycore selects every matching endpoint, creates one
delivery per endpoint, and drives each delivery through retry, concurrency,
and circuit-breaker policy. The project is intended to be inspectable and
operable without external infrastructure.

## Data flow

1. `httpapi` decodes a message and passes it to `dispatcher`.
2. `validate` rejects malformed or oversized input.
3. `dedupe` rejects a repeated idempotency key within its TTL.
4. `matcher` selects enabled endpoints from `registry`.
5. `dispatcher` persists the message and delivery records in `store`, then
   inserts work into the priority-aware `queue`.
6. Workers check the endpoint `breaker` and the global/per-endpoint `limits`.
7. `delivery` signs and sends the HTTP request, or uses a deterministic
   simulator for the local demonstration.
8. Retryable outcomes return to the queue using `retry.Policy`; terminal
   outcomes are written to the store.
9. `event`, `metrics`, and `logbuf` expose the decisions to the HTTP API and
   embedded operator console.

## Ownership

| Package | Responsibility |
| --- | --- |
| `model` | Messages, endpoints, deliveries, attempts and lifecycle states |
| `registry`, `matcher` | Endpoint storage and deterministic routing |
| `queue`, `dedupe` | Scheduling order and idempotency window |
| `limits`, `breaker`, `retry` | Delivery safety and recovery policies |
| `signing`, `delivery` | HMAC request authentication and HTTP transport |
| `store`, `codec` | In-memory state and versioned snapshots |
| `dispatcher` | End-to-end delivery state machine |
| `httpapi`, `webui`, `server` | API, embedded UI and process lifecycle |

## Concurrency

Public mutable components own a mutex. Values returned from stores and
registries are deep copies. Dispatcher workers share one global limiter and
one circuit breaker per endpoint. The event bus never blocks publishers; a
slow subscriber drops buffered events and exposes a drop counter.

## Failure model

- HTTP 2xx is terminal success.
- Network errors, 408, 425, 429, and 5xx are retryable.
- Other HTTP responses are terminal failure.
- Repeated failures open an endpoint circuit. After the configured interval,
  exactly one half-open probe is permitted.
- Disabled or deleted endpoints discard already queued deliveries with an
  explicit reason.
