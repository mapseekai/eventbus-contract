---
title: Watermill Redis Stream 兼容
weight: 30
---

## 启用兼容读取

需要读取 Go Watermill 的 canonical Redis Stream entry 时，启用 `redis-watermill`：

```toml
[dependencies]
eventbus-contract = { version = "0.3.2", features = ["redis-watermill"] }
```

这个 Feature 会启用 Redis 后端及 Watermill codec。迁移 facade crate 与 Feature 的背景见
[`MIGRATION-0.2.md`](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.2.md)。

## 编码边界

原生 eventbus 写入仍使用 eventbus JSON envelope；开启 Feature 不会把写入格式自动改成
Watermill。Watermill 支持负责读取 canonical entry 的字段（包括
`_watermill_message_uuid`、`metadata` 和 `payload`）并解码为 eventbus `Message`。

为特定 stream 选择 Watermill 读取 codec，或在已确认需要兼容读取时选择 auto-detect 读取
codec；相关实现和字段映射见
[`crates/eventbus-redis/src/codec.rs`](https://github.com/mapseekai/eventbus-contract/blob/main/crates/eventbus-redis/src/codec.rs)。
具体 API 签名以 [docs.rs](https://docs.rs/eventbus-redis) 为准。

## 按流补齐 metadata（自 0.3.1 起）

从 0.3.0 升级无需改动已有配置。启用 `redis-watermill` 后，
为需要补齐字段的流显式注册写入器。默认 JSON 和原有 `WatermillStreamCodec` 行为保持不变。
死信流如需相同格式，也要单独注册。

```rust
use eventbus_contract::redis::{RedisBackend, WatermillMetadataCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    backend.set_watermill_read_stream("events");
    backend.set_stream_write_codec("events", Arc::new(WatermillMetadataCodec));
}
```

| 消息字段 | 缺失时写入的键 | 可识别的别名 |
| --- | --- | --- |
| `kind` | `event_type` | `type`、`kind` |
| `source` | `producer` | `source` |
| `key` | `key` | `partition_key` |
| `content_type` | `content-type` | `content_type` |
| `event_version` | `event-version` | `event_version` |
| `idempotency_key` | `idempotency-key` | — |

仅用非空字段补齐缺失值。已有别名同值时保留原键，同行多个键值不同或与非空字段冲突时，
该条消息在 XADD 前返回校验错误。读取沿用原有优先级。重试使用不同的读写编码器时，
新编码器会额外核对这六个字段。其他头原样保留，Go CQRS 的 `name` 需显式提供。

保留头 `_watermill_message_uuid` 不写入 metadata。它与 UID 相同时，写入器按转发处理，
不会为缺少对应头的 `kind` 和 `source` 补写解码默认值 `watermill.message` 和 `watermill`。
如需显式传递这两个值，请设置对应头。更换 UID 或移除标记后，这两个值会视为显式值。
缺少幂等键时，解码器仍用 UUID 补齐。

例如，发送端设置 `kind = "order.created"` 和 `source = "checkout"`，且未提供对应头时，
Go 消费端可通过 `msg.Metadata.Get("event_type")` 和 `msg.Metadata.Get("producer")`
读取这两个值。若已设置 `type = "order.created"`，写入器只保留 `type`，不会再添加
`event_type`。接收方只读取规范键时，请在发送前统一别名。

## 双向传递关联 ID（自 0.3.2 起）

从 0.3.1 升级后，默认 JSON 和既有 Watermill 编码器的行为保持不变。要让 Rust 和 Go 共享请求关联 ID，请使用以下配置替代上例。
启用 `redis-watermill` 后，在目标流的读写两端显式注册。死信流需单独配置。

```rust
use eventbus_contract::redis::{RedisBackend, WatermillCorrelationCodec};
use eventbus_contract::prelude::Message;
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    let codec = Arc::new(WatermillCorrelationCodec);
    backend.set_stream_read_codec("orders", codec.clone());
    backend.set_stream_write_codec("orders", codec);
}

fn attach_request(message: &mut Message, request_id: &str) {
    message.correlation_uid = Some(request_id.to_owned());
}
```

发布新消息前调用 `attach_request(&mut message, "request-123")`。Go 端收到的 `correlation_id` 为 `request-123`。反向传递时，Rust 可通过 `message.correlation_uid.as_deref()` 读取。

新编码器沿用上述六字段映射。发布时，非空 `Message::correlation_uid` 补齐缺失的
`correlation_id`。已有头与非空字段不一致（包括显式空头）时，该条消息在 XADD 前失败。
字段为空或未设置时保留已有头。读取时保留原头，仅将非空值恢复到类型化字段，不自动生成 ID。

Go 端可用 `middleware.SetCorrelationID` 设置，用 `middleware.MessageCorrelationID`
读取。原有 Watermill 编码器只透传该头。切换前请检查消费组和订阅读取配置，新编码器参与的
跨编码器重试要求非空关联 ID 同时保留在头和类型化字段中。

`traceparent`、`tracestate`、`baggage` 沿用原有头透传，不从中推导 `trace_uid`。

## 自动识别只用于读取

auto-detect 的职责是读取侧在默认 JSON envelope 和 Watermill canonical entry 之间选择解码器；
它不能作为写入 codec。不要把它当作跨格式写入转换器。

## 混合 Stream

一个 stream 混入两种格式时，先用真实样本写显式兼容性测试：分别验证默认 JSON 与
Watermill entry 都能读取、字段映射符合业务约束，并验证失败 entry 的处理路径。部署前在每个
混合 stream 上运行这些测试；不要仅凭 Feature 已启用就假定生产数据可互操作。

## 重试写入

重试使用当前订阅的读取配置。读写编码器不同时，总线在写入前试解码，核对消息标识、
负载和重试头。显式设置的流写入编码器不兼容时，重试会在 `XADD` 前失败。
默认写入编码器失败或格式不兼容时，仅本次重试尝试使用读取编码器写入。严格 Watermill
读取器可以写回 Watermill 格式，自动识别读取器没有写入能力。普通发布配置保持不变。

手动模式下重试发布失败会保留原记录。预确认过的记录无法撤销确认。多个消费组共用一个流时，
请验证每组都能读取重试格式。
