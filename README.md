# resonate-on-nats

A [Resonate](https://resonatehq.io) server built on [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). It implements the Resonate durable execution protocol — promises, tasks, and schedules — using JetStream as the message transport and KV store. There is no HTTP interface; all communication is over NATS subjects.

## Why NATS

The Resonate server protocol is storage-agnostic: any system with durable storage and an atomic compare-and-swap primitive can host it. This is the NATS-native implementation. State is stored in JetStream KV; requests arrive on NATS subjects; no sidecar or HTTP layer is required.

For background on how this fits into the Resonate provider model, see the [NATS provider page](https://resonatehq.io/providers/nats) and the [provider deployment docs](https://docs.resonatehq.io/deploy/providers/nats).

## Status

Early-stage implementation. The protocol version implemented is `2026-04-01` (`internal/protocol.go`, `Version` constant). Test coverage is currently unit-level.

A few things to know before deploying:

- **Transport**: this server speaks the Resonate protocol over NATS subjects, not HTTP. It is not a drop-in replacement for the HTTP-based server path.
- **Authentication**: the server performs no authentication itself. Access control is delegated to NATS account and subject permissions. Run it within a trusted NATS deployment.

If you are building something on top of this and hit a gap, opening an issue is the best way to move it forward.

## Getting started

```sh
go build -o resonate-on-nats .
```

### Dev mode (embedded NATS, ephemeral store)

Starts an embedded NATS server on port 4222 with a single partition. Debug endpoints are enabled automatically. State is discarded on exit.

```sh
./resonate-on-nats dev
```

### Production mode (external NATS)

Connects to an existing NATS server. The `--nats-url` flag defaults to `nats://127.0.0.1:4222` (the value of `nats.DefaultURL`). Pass a different URL to reach your server.

```sh
./resonate-on-nats serve --nats-url nats://127.0.0.1:4222
```

Configuration is by flags only — there are no environment variables or config files.

Run any command with `--help` to see the full flag set.

## Commands

| Command | Description |
|---|---|
| `dev` | Start with an embedded NATS server and a fresh in-memory store |
| `serve` | Start and connect to an existing NATS server |
| `promises` | Create, get, settle, and listen on promises |
| `tasks` | Create, acquire, release, suspend, fulfill, and heartbeat tasks |
| `schedules` | Create, get, and delete schedules |
| `invoke` | Invoke a target with a promise |

## Architecture

State is persisted in JetStream KV, partitioned across one or more server instances. Each instance subscribes to a subset of partitions and processes messages serially per origin, using optimistic concurrency (CAS) for conflict-free multi-instance deployments.

The `--debug` flag enables deterministic testing endpoints (`debug.start`, `debug.stop`, `debug.reset`, `debug.tick`, `debug.snap`) that let tests drive logical time.

## See also

- [resonate-on-scylladb](https://github.com/resonatehq/resonate-on-scylladb) — the HTTP-compatible provider backed by ScyllaDB
- [resonate](https://github.com/resonatehq/resonate) — the core Resonate server

## License

`resonate-on-nats` is licensed under the [Business Source License 1.1](LICENSE) (BUSL-1.1).

This is **not** an open-source license. Non-production use (development, testing, evaluation) is permitted. **Any production use requires a commercial license from Resonate HQ, Inc.** On the Change Date (2030-07-01), each released version converts to the Apache License, Version 2.0.

For commercial licensing, contact licensing@resonatehq.io.
