# resonate-on-nats

A [Resonate](https://resonatehq.io) server built on [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). It implements the Resonate durable execution protocol — promises, tasks, and schedules — using JetStream as the message transport and KV store.

## Getting started

```sh
go build -o resonate-on-nats .
```

### Dev mode (embedded NATS, ephemeral store)

```sh
./resonate-on-nats dev
```

### Production mode (external NATS)

```sh
./resonate-on-nats serve --nats-url nats://localhost:4222
```

## Commands

| Command | Description |
|---|---|
| `dev` | Start with an embedded NATS server and a fresh in-memory store |
| `serve` | Start and connect to an existing NATS server |
| `promises` | Create, get, settle, and listen on promises |
| `tasks` | Create, acquire, release, suspend, fulfill, and heartbeat tasks |
| `schedules` | Create, get, and delete schedules |
| `invoke` | Invoke a target with a promise |

Run any command with `--help` for full flag documentation.

## Architecture

State is persisted in JetStream KV, partitioned across one or more server instances. Each instance subscribes to a subset of partitions and processes messages serially per origin, using optimistic concurrency (CAS) for conflict-free multi-instance deployments.

The `--debug` flag enables deterministic testing endpoints (`debug.start`, `debug.stop`, `debug.reset`, `debug.tick`, `debug.snap`) that let tests drive logical time.

## License

`resonate-on-nats` is licensed under the [Business Source License 1.1](LICENSE) (BUSL-1.1).

This is **not** an open-source license. Non-production use (development, testing, evaluation) is permitted. **Any production use requires a commercial license from Resonate HQ, Inc.** On the Change Date (2030-07-01), each released version converts to the Apache License, Version 2.0.

For commercial licensing, contact licensing@resonatehq.io.
