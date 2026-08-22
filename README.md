<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.png">
    <img alt="Resonate on NATS" src="./assets/banner-dark.png">
  </picture>
</p>

# Resonate on NATS

[![ci](https://github.com/resonatehq/resonate-on-nats/actions/workflows/ci.yml/badge.svg)](https://github.com/resonatehq/resonate-on-nats/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-BUSL_1.1-blue.svg)](./LICENSE)

## About this component

A [Resonate](https://resonatehq.io) server built on [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). It implements the Resonate durable execution protocol — promises, tasks, and schedules — with JetStream as both the message transport and the KV store, so it needs no separate database.

Reach for it when NATS is already your backbone and you would rather not add a database and an HTTP service beside it. If you aren't already running NATS, run the core server on Postgres instead.

This provider is **not drop-in**. It has no HTTP interface at all, workers reach it over NATS, and only the TypeScript and Python SDKs have a NATS client — a team on Go, Rust, or Java can't use it today. See [Connecting workers](#connecting-workers) before you plan around it.

This repository is source-available under BUSL-1.1, not Apache-2.0. Development, testing, and evaluation are free; production use needs a commercial license until the Change Date. See [License](#license).

- [Read the docs for this provider](https://docs.resonatehq.io/deploy/providers/nats)
- [Evaluate Resonate for your next project](https://docs.resonatehq.io/evaluate/)
- [Runnable TypeScript and Python examples](https://github.com/resonatehq/nats-demos)
- [Distributed Async Await — the concepts that power Resonate](https://www.distributed-async-await.io/)
- [Join the Discord](https://resonatehq.io/discord)
- [Subscribe to the Journal](https://journal.resonatehq.io/subscribe)
- [Follow on X](https://x.com/resonatehqio)
- [Follow on LinkedIn](https://www.linkedin.com/company/resonatehqio)
- [Subscribe on YouTube](https://www.youtube.com/@resonatehqio)

## Requirements

- **nats-server 2.14.x with JetStream enabled.** Durable timers use JetStream's built-in message schedules, and cron-style recurrence landed in 2.14. The repository builds against 2.14.2, so treat 2.14 as the supported floor.
- Go 1.25+ to build from source.

## Run

```sh
go build -o resonate-on-nats .
```

### Dev mode (embedded NATS, ephemeral store)

Starts an embedded NATS server with a fresh store in a temporary directory, discarded on exit:

```sh
./resonate-on-nats dev
```

### Production mode (external NATS)

```sh
./resonate-on-nats serve --nats-url nats://localhost:4222
```

## Connecting workers

Workers connect over NATS, not HTTP, using `NatsNetwork` — which ships inside the SDKs rather than as a separate package. Your workflow code doesn't change. The client wiring does.

The protocol version is `2026-04-01`.

**TypeScript** — requires `@resonatehq/sdk` and the `@nats-io/transport-node` peer dependency:

```typescript
import { Resonate } from "@resonatehq/sdk";
import { NatsNetwork } from "@resonatehq/sdk/nats";
import { connect } from "@nats-io/transport-node";

const conn = await connect({ servers: "nats://localhost:4222" });

const resonate = new Resonate({
  network: new NatsNetwork({ conn }),
});
```

**Python** — requires the `nats` extra, which pulls in `nats-py`:

```sh
uv add "resonate-sdk[nats]"
```

```python
import asyncio

import nats
from resonate.resonate import Resonate
from resonate.network.nats import NatsNetwork


async def main():
    conn = await nats.connect("nats://localhost:4222")
    resonate = Resonate(network=NatsNetwork(conn))
    ...


asyncio.run(main())
```

`Resonate` is imported from `resonate.resonate`, not the package root, and it has to be constructed inside a running event loop — its `__init__` schedules background tasks. If you pass a `url` alongside a `network`, the URL wins and your `NatsNetwork` is ignored without an error, so pass one or the other.

**Other languages** — `NatsNetwork` exists in the TypeScript and Python SDKs only. The Go, Rust, and Java SDKs have no NATS client, so a team on those languages can't use this provider today. The [ScyllaDB provider](https://github.com/resonatehq/resonate-on-scylladb) speaks the same HTTP/JSON protocol as the core server and has no such constraint.

## Commands

| Command | Description |
|---|---|
| `dev` | Start with an embedded NATS server and a fresh store in a temporary directory |
| `serve` | Start and connect to an existing NATS server |
| `promises` | Create and get promises, and register callbacks and listeners on them |
| `tasks` | Create, get, acquire, release, heartbeat, fulfill, suspend, fence, halt, and continue tasks |
| `schedules` | Create, get, and delete schedules |
| `invoke` | Invoke a target with a promise |

Run any command with `--help` for full flag documentation.

## Configuration

Configuration is by flags only. There are no environment variables and no config file.

The client subcommands take `--nats-url` and `--origin` (default `default`); `--origin` selects the state partition.

| Flag | `serve` default | `dev` default | Purpose |
|---|---|---|---|
| `--nats-url` | `nats://127.0.0.1:4222` | — | NATS server to connect to |
| `--partitions` | `16` | `1` | Total partition count for the stream |
| `--subscribe` | all | all | Partition indices this instance handles |
| `--debug` | `false` | `true` | Enables deterministic testing endpoints |
| `--port` | — | `4222` | Port for the embedded NATS server |
| `--log-level` | `info` | `info` | Global flag — `debug`, `info`, `warn`, `error` |

**`--debug` is a remote wipe switch.** It exposes endpoints that let tests drive logical time (`debug.start`, `debug.stop`, `debug.reset`, `debug.tick`, `debug.snap`). `debug.reset` purges the entire stream and every origin key in the KV bucket; `debug.start` halts outbox delivery on every instance running with `--debug`. The server has no authentication of its own, so anyone who can publish to the request subject can invoke both.

It defaults **on** in `dev`. Dev mode therefore exposes an unauthenticated remote-wipe surface on port 4222 — don't run it on a shared host.

To run several instances, give them all the same `--partitions` and split the work with `--subscribe`:

```sh
./resonate-on-nats serve --partitions 8 --subscribe 0,1,2,3
./resonate-on-nats serve --partitions 8 --subscribe 4,5,6,7
```

Every instance must agree on `--partitions`, and the union of their `--subscribe` sets must cover `0` through `partitions - 1`. A partition nobody subscribes to gets no consumer, so any request whose origin hashes there is never processed and the client blocks until its 30-second timeout. Pick the count with room to grow — changing it later means resharding.

## Architecture

State is persisted in JetStream KV, partitioned across one or more server instances. Each instance subscribes to a subset of partitions and processes messages serially per partition — and therefore per origin — using optimistic concurrency (CAS) for conflict-free multi-instance deployments.

Requests go to `resonate.requests.{base64url(origin)}` and carry a `Resonate-Reply-To` header naming a private inbox. Workers receive on a unicast `resonate.recv.{group}.{pid}` and an anycast `resonate.recv.{group}`, queue-subscribed on the group so exactly one member gets each anycast message. Subjects are case-sensitive end to end and nothing normalizes case, so a publisher and a subscriber that disagree on capitalization will not find each other.

## What's not there yet

Read this before you plan a production rollout.

- **No production reference deployments.** Nobody is running this in production yet.
- **TypeScript and Python only.** The Go, Rust, and Java SDKs have no NATS client, so a team on those languages cannot use this provider today.
- **No HTTP interface.** No REST surface, no health endpoint, and no way to point an HTTP-based SDK client at it.
- **No search.** Neither `promise.search` nor `task.search` is a recognized kind, so both come back as `400 bad request`. Anything that queries promises by tag will not work.
- **No authentication.** The server has no auth layer of its own. Anything protecting it has to come from your NATS deployment — accounts, users, and subject permissions.
- **Almost no test coverage.** Unit tests over helpers only; no crash or linearizability suites.
- **The layout is not settled.** This is a young repository, and the subject scheme and partition model can still change. Check open pull requests before you build tooling against them.

## How it's tested

A handful of unit tests over pure helpers — KV key encoding, cron parsing, CLI argument parsing. The protocol handlers, the store, and the task state machine have no tests.

```sh
go test ./...
```

## Community

- [Discord](https://resonatehq.io/discord)
- [X](https://x.com/resonatehqio)
- [LinkedIn](https://www.linkedin.com/company/resonatehqio)
- [YouTube](https://www.youtube.com/@resonatehqio)
- [Journal](https://journal.resonatehq.io)

## License

`resonate-on-nats` is licensed under the [Business Source License 1.1](LICENSE) (BUSL-1.1).

This is **not** an open-source license. Non-production use (development, testing, evaluation) is permitted. **Any production use requires a commercial license from Resonate HQ, Inc.** On the Change Date (2030-07-01), each released version converts to the Apache License, Version 2.0.

For commercial licensing, contact licensing@resonatehq.io.
