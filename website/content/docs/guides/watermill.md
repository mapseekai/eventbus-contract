---
title: Watermill Redis Stream 兼容
weight: 30
---

## 启用兼容读取

需要读取 Go Watermill 的 canonical Redis Stream entry 时，启用 `redis-watermill`：

```toml
[dependencies]
eventbus-contract = { version = "0.3.3", features = ["redis-watermill"] }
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

## 显式声明原始事件时间（自 0.3.3 起）

从 0.3.2 升级不会自动改变时间语义。若要保留业务事件时间，请使用 `WatermillEventTimeCodec`。
启用 `redis-watermill` 后，在业务流和死信流的读写两端注册新编码器。它沿用
六字段和关联 ID 行为。下例同时演示如何给 Go CQRS 发送订单事件。

```rust
use eventbus_contract::prelude::{EventBusError, Message};
use eventbus_contract::redis::{RedisBackend, WatermillEventTimeCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    for stream in ["orders", "orders.dlq"] {
        let codec = Arc::new(WatermillEventTimeCodec);
        backend.set_stream_read_codec(stream, codec.clone());
        backend.set_stream_write_codec(stream, codec);
    }
}

fn prepare_order(msg: &mut Message) -> Result<(), EventBusError> {
    // The producer has set msg.occurred_at to the original business time.
    msg.kind = "order.created".into();
    msg.headers.insert("name".into(), "main.OrderCreated".into());
    msg.payload = br#"{"order_id":"order-42"}"#.to_vec().into();
    WatermillEventTimeCodec::declare(msg)
}
```

先执行 `configure`，再为主题为 `orders` 的新消息设置真实业务发生时间，调用
`prepare_order` 并发布。只有生产者明确知道原始时间时才调用 `declare`。不要对来源
不明的旧消息或重试消息批量调用，否则可能把 Redis 入流时间声明为业务时间。

`eventbus.occurred_at` 是本项目约定的字符串头。声明时使用 UTC RFC 3339，最多 9 位
小数秒。使用大写 T、Z 或 ASCII 时区偏移，不支持闰秒。Go 端使用
`occurredAt.UTC().Format(time.RFC3339Nano)` 写入，使用
`time.Parse(time.RFC3339Nano, value)` 读取。应用间应事先约定时间来源。

| 收到的时间头 | 读取与再次发布 |
| --- | --- |
| 合法时间 | 恢复到 `occurred_at`，相同时刻的不同偏移保留原文。写入时与字段冲突会在 XADD 前失败。 |
| 缺失 | 沿用 Redis Entry ID 时间，ID 不可解析时使用解码时间，不自动补写头。重新 XADD 可能改变推导时间。 |
| 非法 | 保留原头并回退到记录时间，可用 `WatermillEventTimeCodec::declared_time(&msg)` 区分非法、缺失和合法值。不会仅因此触发 Malformed 处理。 |

新消息的非法时间声明会失败。转发时若保留头 `_watermill_message_uuid` 与 UID 相同，
写入器允许原样传递非法头，避免阻断重试和死信。该标记不能证明来源可信。
更改 UID 或清除标记后，发布前请先处理非法头。

切换前核对消费组和订阅读取覆盖。旧编码器会保留头，但仍按 Redis ID 恢复时间。
新编码器参与跨编码器重试时会核对已声明的时间，避免重试后丢失原始时刻。历史消息
缺少原始时间时无法追溯。本功能不决定过期、排序或 ACK 策略。

## 显式接入 Go CQRS

仅透传 `name` 也可以使用 0.3.2 的 Watermill 编码器。Rust 的 `kind` 与 Go 的 `name`
独立。请与 Go 应用共同确定主题、事件名和负载格式，避免把业务类型当作 Go 类型名。

1. 让 Go 的 `GenerateSubscribeTopic` 订阅 `orders`。示例类型在 Go 的 `main` 包中，
   默认 `cqrs.JSONMarshaler{}.Name(&OrderCreated{})` 返回 `main.OrderCreated`。
   使用其他包或自定义 `GenerateName` 时，按实际结果设置 Rust 的 `name`。
2. Rust 端显式提供 `name` 和 JSON 负载。上例的 `kind` 写入 `event_type=order.created`，
   不参与 CQRS 名称推导。Go 的 `OrderCreated` 需能解析 `order_id`。
3. 在 Go 端注册 `cqrs.NewEventHandler` 并启动 Router。通过
   `cqrs.OriginalMessageFromCtx(ctx)` 读取原始 metadata。验收时核对业务 Handler
   确实执行。名称不匹配时，`AckOnUnknownEvent=true` 可能导致消息被忽略并确认。
4. 反向发送时用 Go Marshaler 生成 `name`，需要 Rust 业务类型时另设 `event_type`。
   Rust 从 `headers["name"]` 读取 CQRS 名称。只有 `name` 时，`kind` 仍沿用默认值。

下面的 Go 片段使用 Watermill v1.5.3 的 `components/cqrs`，放在 `main` 包中。
给 `EventProcessor` 配置 `cqrs.JSONMarshaler{}`、Redis 订阅器和上述主题，
在启动 Router 前调用 `registerOrders` 并检查返回值。此示例假设订单流强制要求有效时间头。
若混有历史消息，应另行处理时间缺失或格式错误，避免重复投递。

```go
type OrderCreated struct {
    OrderID string `json:"order_id"`
}

func registerOrders(p *cqrs.EventProcessor) error {
    return p.AddHandlers(cqrs.NewEventHandler("receive-order",
        func(ctx context.Context, order *OrderCreated) error {
            msg := cqrs.OriginalMessageFromCtx(ctx)
            raw := msg.Metadata.Get("eventbus.occurred_at")
            when, err := time.Parse(time.RFC3339Nano, raw)
            if err != nil {
                return err
            }
            log.Printf("order=%s occurred=%s", order.OrderID, when.UTC())
            return nil
        }))
}
```

Go 反向发布时，先调用 `marshaler.Marshal(&receipt)` 并检查错误，再用
`msg.Metadata.Set("event_type", "order.receipted")` 指定 Rust 业务类型。
若知道回执发生时间，调用 `msg.Metadata.Set("eventbus.occurred_at", occurredAt.UTC().Format(time.RFC3339Nano))`。
保留 Marshaler 写入的 `name`。测试中回执名称为 `main.Receipt`，
Rust 端同时验证名称、业务类型、订单号和带偏移时间的 UTC 瞬间。

### 自定义事件名与兼容性验证

如果 Go 端配置了 `JSONMarshaler.GenerateName`，发布端和处理器应使用相同的命名规则。
例如，订单和回执仍使用前面的 JSON 结构，双方可以约定下面的名称。

| 方向 | Rust `kind` / `event_type` | 默认 Go `name` | 自定义 Go `name` |
| --- | --- | --- | --- |
| Rust → Go | `order.created` | `main.OrderCreated` | `sales.created.v2` |
| Go → Rust | `order.receipted` | `main.Receipt` | `sales.receipt.v2` |

Rust 发送时把示例中的 `main.OrderCreated` 替换为 `sales.created.v2`。收到回执后，
分别检查 `headers["name"]` 和 `kind`。如果订阅主题也从事件名生成，切换前要同时检查
新旧主题和存量消息。名称缺失或不匹配时，处理器在 `AckOnUnknownEvent=false` 下返回错误，
在 `true` 下忽略该事件并返回成功。两种情况都不会执行目标 Handler。这个开关与命名策略独立。

[Go 示例](https://github.com/mapseekai/eventbus-contract/blob/main/crates/eventbus-redis/tests/watermill-go/cqrs.go)
使用真实 Redis 订阅、EventProcessor 和 JSON Handler，并向同一流发布回执。
[配套 Rust 测试](https://github.com/mapseekai/eventbus-contract/blob/main/crates/eventbus-redis/tests/connections.rs)
使用独立测试流。安装 Go 1.25+ 后，在仓库 main 分支指定一次性 Redis 实例运行以下测试。
第一条覆盖默认和自定义命名，第二条由 Go 写入消息，Rust 重试一次并转入死信，再由 Go 读取两个流。

```sh
EVENTBUS_REDIS_URL=redis://127.0.0.1:6379/ cargo test -p eventbus-redis --all-features --test connections go_cqrs_roundtrip -- --ignored
EVENTBUS_REDIS_URL=redis://127.0.0.1:6379/ cargo test -p eventbus-redis --all-features --test connections watermill_go_time_headers_survive_retry_and_dead_letter -- --ignored
```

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

使用内置 Watermill 编码器时，检查每次写入和死信中的 `name` 与 `event_type`。
带偏移的有效时间声明应保留原文，缺失的时间头应继续缺失，非法头应原样转发以供排查。
自定义编码器还应单独验证这些字段。重试试解码不会逐个比较所有自定义头。
