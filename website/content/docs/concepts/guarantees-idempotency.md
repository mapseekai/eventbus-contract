---
title: 投递保证与幂等
weight: 40
---

`DeliveryGuarantee` 表示发布和消费链路希望达到的投递语义，而不是对任意业务副作用的魔法承诺。

| Guarantee | 含义 | 设计含义 |
|---|---|---|
| `AtMostOnce` | 最多尝试一次，允许丢失。 | 适合允许丢失且避免重复比完整性更重要的场景。 |
| `AtLeastOnce` | 失败时可以再次投递，可能重复。 | handler 必须能安全处理重复。 |
| `ExactlyOnce` | 合同层请求精确一次语义。 | 仍需端到端的应用设计来保护业务副作用。 |

## 升级 AtMostOnce 订阅

使用独立消费组，组内所有消费者采用相同保证。构建订阅时显式设置
`AckMode::AutoOnReceive`，保持 `max_retry = 0`。如需死信主题，请使用与源主题不同的名称。
冲突配置将在构建时返回校验错误。需要重试或故障恢复的业务应使用 `AtLeastOnce`。

每条记录先单独确认，Redis 必须返回一条已确认记录才会调用 Handler。预确认失败会跳过 Handler，
确认后进程崩溃可能丢失消息。主动调用 `retry()` 会返回校验错误。该订阅不会回收 pending 记录，
切换消费组前请检查并单独处理遗留记录。此保证只针对组内单条流记录，生产者重复发布仍需业务去重。

## 被强制校验的前提

当 `PublishOptions` 请求 `DeliveryGuarantee::ExactlyOnce` 时，必须同时请求
`PublishConfirmation::Persisted`；`GuaranteeMatrix` 在发布或消费一侧请求 exactly-once 时也执行同一
约束。缺少该组合时校验返回错误。

`Persisted` 是配置校验的前提。当前 `StreamBus` 在单条和批量发布时只向后端传入流名与消息，
不会按确认级别增加持久化操作。内存后端把记录写入进程内集合后返回 ID，进程退出后记录会丢失。
Redis 后端收到 `XADD` 返回的 ID 就报告成功，实际持久性取决于 Redis 部署与配置。
这个 ID 无法证明消息已落盘，也无法把数据库写入、外部 HTTP 调用与消息确认合为一个原子事务。

因此，即使声明 `ExactlyOnce`，应用仍要设计幂等和事务边界。例如，处理端在写入副作用前检查
`idempotency_key` 或 `uid`，并把“已处理”记录与业务写入放入同一事务（在存储能力允许时）。

## Outbox 与 `IdempotencyStore`

Outbox 把“业务事务中产生的待发布事件”保存到应用数据库；后台 dispatcher 再锁定、发布并更新记录状态。
它缩小了“数据库已提交但尚未发布”这个窗口，却不自动把外部发布变成分布式原子提交。

`IdempotencyStore` 是应用实现的去重契约：它按 consumer group 与 message UID 查询 `is_processed`，并在
成功处理后 `mark_processed`。需要并发租约时可实现 `IdempotencyClaimStore` 的 claim / complete / release。
这些都是应用层的持久化设计；eventbus-core 不会自行提供业务副作用的 exactly-once。
