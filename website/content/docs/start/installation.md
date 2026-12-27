---
title: 安装与 Feature
weight: 20
---

API 参考见 [docs.rs 上的 eventbus-contract](https://docs.rs/eventbus-contract)。

| 功能特性 | 默认启用 | 用途 |
|---|:---:|---|
| `memory` | yes | In-process backend for tests and development. |
| `redis` | no | Redis Streams backend. |
| `redis-watermill` | no | Redis plus Watermill canonical-entry decoding. |
| `tracing` | no | Tracing instrumentation on hot paths. |

默认启用 `memory`，适合本地开发和测试：

```toml
[dependencies]
eventbus-contract = "0.3.1"
```

生产环境使用 Redis Streams：

```toml
[dependencies]
eventbus-contract = { version = "0.3.1", features = ["redis"] }
```

若要读取 Go Watermill 的 canonical Redis Stream entry，启用
`redis-watermill`：

```toml
[dependencies]
eventbus-contract = { version = "0.3.1", features = ["redis-watermill"] }
```

0.3.1 中的 outbox 和 integration 仅限工作区使用。

从 0.2 升级时，请先阅读[迁移指南](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.3.md)，核对 AtMostOnce 订阅的确认模式、重试预算与死信主题。
