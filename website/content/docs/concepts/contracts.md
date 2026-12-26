---
title: 对象安全契约
weight: 20
---

`eventbus-core` 把面向应用的发布、订阅与处理接口设计为对象安全 trait。应用既可以依赖
`Arc<dyn Publisher>` / `Arc<dyn Subscriber>` 等抽象，也可以直接使用具体的 `StreamBus<B>`。

```mermaid
flowchart LR
  App[应用代码] --> Publisher
  App --> Subscriber
  Subscriber --> Handler
  Handler --> DeliveryHandle
  Publisher --> StreamBus
  Subscriber --> StreamBus
  StreamBus --> StreamBackend
  StreamBackend --> Memory[Memory backend]
  StreamBackend --> Redis[Redis Streams backend]
```

## 应用所依赖的接口

- `Publisher::publish(message, options)` 发布一条 `Message`，返回后端分配的 `MessageId`。
- `Publisher::publish_batch(messages, options)` 返回逐条结果组成的 `BatchOutcome`，以便检查部分成功。
- `Subscriber::subscribe(config, handler)` 以 `SubscriptionConfig` 和 `Arc<dyn Handler>` 创建订阅，返回可关闭的 `Subscription`。
- `Handler::handle(delivery)` 接收 `Box<dyn DeliveryHandle>`，在异步处理结束时返回 `Result`。
- `Delivery::message()` 读取消息；`DeliveryInspector::state()` 异步读取尝试次数、最大次数和重投递状态。
- `DeliveryControl::{ack, nack, retry}` 完成投递；三个方法都消费 `Box<Self>`，因此同一 handle 在类型层面至多完成一次。

同一句柄最多允许一次显式操作。没有显式操作就丢弃句柄时，结果取决于订阅的 `AckMode`。

| 模式 | 消息状态 |
| --- | --- |
| `Manual`（默认） | 消息保持待确认，空闲超时后可能被重新认领。处理器的返回值不会触发自动确认。 |
| `AutoOnReceive` | 在调用处理器之前已完成 ACK。处理失败也无法撤销这次确认。 |
| `AutoOnHandlerSuccess` | 处理器正常返回 `Ok` 时尝试 ACK，返回 `Err` 时尝试重试。若已显式操作，框架不会再次代办。 |

ACK 和重试都有可能失败。例如，重试次数耗尽且未配置死信主题时，消息可能仍待确认。

## 为什么使用 trait object 与 `BoxFuture`

发布、订阅与处理等应用接口通过 `BoxFuture` 支持异步动态分派。构造总线时用具体后端类型
`B` 实例化 `StreamBus<B>`，再按需将总线转换为 `Arc<dyn Bus>`。`StreamBackend` 的方法返回
`impl Future`，无法直接构造 `dyn StreamBackend`。

当不需要擦除类型时，直接持有 `StreamBus<B>` 更简洁：它实现 `Publisher + Subscriber`，并通过
`StreamBackend` 连接内存或 Redis Streams 等后端。`PublisherExt` 与 `SubscriberExt` 提供泛型便利
方法（例如直接传入具体 handler）；它们是调用端便利层，不是 trait-object 的核心接口。
