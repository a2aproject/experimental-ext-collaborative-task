# A2A Collaborative Task Extension

> **Status: Experimental** — This is a community-contributed A2A extension. It is not part of the core A2A specification.

This repository contains the transport-neutral specification for two related A2A extensions that together enable multi-agent collaborative sessions:

| Extension | Extension URI |
| :-------- | :------------ |
| [A2A Collaborative Task](spec/v1/a2a-collaborative-task.md) | `https://a2a-protocol.org/extensions/collaborative-task/v1` |
| [A2A Shared Task](spec/v1/a2a-shared-task.md) | `https://a2a-protocol.org/extensions/shared-task/v1` |

These extensions define generic A2A behaviour that is independent of any transport. They can be implemented over HTTP, gRPC, SLIMRPC, or any other A2A protocol binding.

## Overview

### A2A Collaborative Task

Defines how a **relay** entity connects the tasks of multiple A2A agents so that each agent's output becomes input to its peers, enabling multi-agent collaboration without any agent needing to call another agent directly.

The relay routes every participant's `StreamResponse` output to every other participant as `StreamRequest` input. Each agent sees a normal inbound stream and emits a normal response stream; the relay handles cross-agent delivery transparently.

### A2A Shared Task

Defines how multiple clients can participate in a single running `Task` on one agent, and how agents identify the sender of each message via a standard `message-sender` metadata field.

The collaborative task extension builds on shared task: from each agent's perspective, the relay is simply another client contributing to its task, and peer messages are identified via `message-sender`.

## Specification

| Version | Document | Description |
| :------ | :------- | :---------- |
| `v1` | [`spec/v1/a2a-collaborative-task.md`](spec/v1/a2a-collaborative-task.md) | Collaborative task extension — relay model, transport tiers, session lifecycle, attribution, error handling, and Agent Card declaration |
| `v1` | [`spec/v1/a2a-shared-task.md`](spec/v1/a2a-shared-task.md) | Shared task extension — `message-sender` metadata field, multi-client task behaviour, and Agent Card declaration |

## Examples

| Example | Description |
| :------ | :---------- |
| [`examples/a2a-collaborate`](examples/a2a-collaborate/) | CLI plugin that opens a collaborative session with multiple agents over standard A2A gRPC, acting as the relay; can keep a session record for observers |
| [`examples/a2a-collaborate-agent`](examples/a2a-collaborate-agent/) | Go agent that participates in collaborative sessions — four specialist roles (orders, inventory, shipping, generic) with LLM-driven tool dispatch |

## Transport Bindings

The following transport-specific profiles implement these extensions:

| Binding | Repository |
| :------ | :--------- |
| SLIMRPC Collaborative Task | [`experimental-cpb-slimrpc`](https://github.com/a2aproject/experimental-cpb-slimrpc/blob/main/spec/v1/slimrpc-collaborative-task.md) |

## A2A Protocol

This extension is designed to work with the [A2A protocol specification](https://github.com/a2aproject/A2A). Refer to the main A2A repository for the core specification, proto definitions, and other protocol bindings.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines. This project follows the same process as the main A2A project.

## License

This project is licensed under the [Apache License 2.0](LICENSE), the same license as the main A2A project.

## Code of Conduct

This project follows the A2A [Code of Conduct](CODE_OF_CONDUCT.md).
