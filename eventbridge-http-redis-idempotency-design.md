# EventBridge HTTP 调用 Redis 幂等设计

## 1. 目标

系统 A 将事件发送至 RocketMQ，EventBridge 消费后调用系统 B 的现有 HTTP API。本方案要求：

- 普通 HTTP 请求保持不变。
- EventBridge 请求使用 CloudEvents 1.0。
- 系统 B 统一处理鉴权、幂等和重试响应。
- 业务代码继续同步执行，不增加内部 MQ 或异步任务。
- 接受 Redis 方案无法保证严格“恰好一次”的边界。

## 2. 总体流程

```mermaid
flowchart TD
    A[系统 A] --> MQ[RocketMQ]
    MQ --> EB[EventBridge]
    EB --> F[系统 B 请求过滤器]

    F --> T{是否携带 EventBridge Token}
    T -- 否 --> API[原样调用现有 API]
    T -- 是 --> V{Token、CloudEvents、路径是否合法}
    V -- 否 --> REJECT[返回 400、401 或 403]
    V -- 是 --> STATE{Redis 状态}

    STATE -- DONE --> OK[跳过业务，返回 200]
    STATE -- PENDING --> RETRY[跳过业务，返回 503]
    STATE -- 不存在 --> CLAIM[写入 PENDING 和 ownerToken]

    CLAIM --> LEASE[每 30 秒续期]
    LEASE --> BIZ[解包 data，同步调用现有 API]
    BIZ --> RESULT{业务是否成功}
    RESULT -- 是 --> DONE[原子更新为 DONE，返回 200]
    RESULT -- 否 --> HOLD[停止续期，保留 PENDING，返回 500 或 503]
```

## 3. 请求识别与事件契约

只有同时满足以下条件，才按 EventBridge 请求处理：

1. 携带 `x-eventbridge-signature-token`，并通过安全比较。
2. 请求体符合 CloudEvents 1.0。
3. 请求路径处于允许列表中。

未携带 Token 时直接按普通请求处理；携带但校验失败时返回 401 或 403，不能降级放行。Token 必须通过环境变量或密钥管理服务注入，建议同时使用 HTTPS、VPC 和路径白名单。

推荐事件格式：

```json
{
  "specversion": "1.0",
  "id": "01JXYZ123456",
  "source": "system-a",
  "type": "order.created.v1",
  "time": "2026-07-31T10:00:00+08:00",
  "datacontenttype": "application/json",
  "data": {
    "orderId": "O10001"
  }
}
```

事件唯一性由 `source + id` 共同表达。同一业务事件重发时必须保持相同值；如果无法确认 RocketMQ 到 EventBridge 的转换是否保留 `id`，应在 `data` 中额外提供稳定的 `businessEventId`。

过滤器校验通过后，将 `data` 解包为现有 API 请求体。

## 4. Redis 状态设计

### 4.1 幂等键

```text
event-idem:<consumerKey>:<source>:<eventId>
```

`consumerKey` 使用稳定的逻辑消费者标识，例如 `b-service:order-confirm`，不能直接依赖可能变化的 URL。

### 4.2 状态与租约

| 状态 | TTL 或周期 | 含义 |
| --- | --- | --- |
| `PENDING:<ownerToken>` | 120 秒 | 已接收，正在处理 |
| `PENDING` 续期 | 每 30 秒 | 正常长任务继续持有处理权 |
| `DONE` | 7 天 | 业务已成功 |

关键操作：

```text
首次获取：SET key PENDING:<ownerToken> NX EX 120
续期：校验 ownerToken 后刷新 120 秒 TTL
成功：校验 ownerToken 后改为 DONE，并设置 7 天 TTL
失败：停止续期，保留 PENDING 至租约自然过期
```

续期和完成必须通过 Lua 原子执行。发现 `ownerToken` 不匹配时，说明当前请求已经失去租约，应停止续期、返回非 2xx 并告警，不能覆盖新持有者的状态。

### 4.3 统一失败处理

通用框架无法判断业务异常发生前是否已经提交数据库、调用第三方或产生其他副作用，因此不要求业务开发人员分类失败，也不在业务失败后主动删除 `PENDING`。

业务一旦开始执行，框架只判断是否成功：

```text
成功：PENDING → DONE，返回 200
其他结果：停止续期，不删除 PENDING，返回 500/503
恢复：PENDING 在 120 秒内自然过期，后续投递重新处理
```

CloudEvents、Token、路径和请求结构校验必须在写入 `PENDING` 前完成。明确的契约错误无需创建幂等状态。

该规则以最多约 120 秒的失败恢复延迟换取统一性。永久业务失败仍可能在每次租约过期后被重新执行，直至 EventBridge 重试耗尽并进入死信；第三方不支持幂等键和结果查询时，自动重试仍可能产生重复副作用。

Redis 不可用或状态不确定时必须返回 503，禁止绕过幂等直接执行业务。

## 5. 30 秒超时

EventBridge HTTP 目标的响应超时为 30 秒，且不支持修改。业务可以继续同步执行，超时后的重复投递由 `PENDING/DONE` 状态控制。

```mermaid
sequenceDiagram
    participant EB as EventBridge
    participant B as 系统 B
    participant R as Redis

    EB->>B: 首次投递
    B->>R: SET PENDING，TTL 120 秒
    B->>B: 同步执行业务
    loop 每 30 秒
        B->>R: 校验 ownerToken 并续期
    end

    Note over EB,B: 30 秒未收到响应，EventBridge 判定超时
    EB->>B: 再次投递
    B->>R: 查询状态
    R-->>B: PENDING
    B-->>EB: HTTP 503

    B->>R: 原请求成功，更新为 DONE
    EB->>B: 后续再次投递
    B->>R: 查询状态
    R-->>B: DONE
    B-->>EB: HTTP 200
```

必须先成功写入 `DONE`，再尝试返回 HTTP 200。还需验证实际网关和 Web 容器在客户端断开后是否会强制取消业务线程。

## 6. HTTP 响应

| 场景 | 响应 |
| --- | --- |
| 首次处理成功 | 200 |
| Redis 为 `DONE` | 200，不再执行业务 |
| Redis 为 `PENDING` | 503，要求继续重试 |
| 业务异常或结果不确定 | 500/503，停止续期但不删除 `PENDING` |
| Redis 不可用 | 503，不执行业务 |
| Token 无效 | 401/403 |
| CloudEvents 无效 | 400 |

如果现有接口业务失败时仍返回 HTTP 200，框架必须能识别统一业务错误码并转换为非 2xx，否则可能错误写入 `DONE`。

## 7. 核心风险

| 风险 | 何时出现 | 结果与处理 |
| --- | --- | --- |
| 业务成功但未写入 `DONE` | 业务数据库已经提交，系统 B 在更新 Redis 前宕机、被强制终止或与 Redis 断网 | 后续重试可能重复执行业务；关键业务必须由数据库或下游幂等兜底 |
| 租约丢失但旧线程仍执行 | 心跳超过 120 秒未成功，租约到期后旧线程恢复或继续运行，同时新请求获得处理权 | 新旧请求可能并发；`ownerToken` 只能保护 Redis，不能撤销业务副作用 |
| 心跳意外停止 | JVM 长时间暂停、心跳线程池饥饿、调度任务异常或 Redis 网络中断超过租约时间 | 租约可能提前失效；心跳必须使用独立线程池并监控剩余 TTL |
| Redis 幂等状态丢失 | Redis 故障切换未同步最新数据、内存淘汰 Key，或运维误删、清库 | 已处理事件可能再次执行；使用高可用、持久化、`noeviction` 和操作审计 |
| EventBridge 重试提前耗尽 | 默认退避重试的 3 次请求全部发生在 120 秒租约过期前 | 事件无法重新获得处理权；必须使用指数衰减重试，并配置死信队列和人工补投 |
| 事件 ID 不稳定 | 生产方重发同一业务事件时生成了新的 `source + id` | Redis 生成不同幂等键，业务可能重复；生产方必须保持事件 ID 稳定 |
| 事件 ID 碰撞 | 不同业务事件错误使用相同的 `consumerKey + source + id` | 后一个事件被当成重复而跳过；生产方必须保证 ID 唯一性 |
| `DONE` 过期后重新投递 | 事件成功超过 7 天后被人工补投或重新发布 | 业务可能重复；`DONE` TTL 必须覆盖约定的补投窗口 |
| 第三方调用重复或结果不确定 | 第三方实际执行成功，但系统 B 接收响应超时、随后崩溃，或在更新 `DONE` 前失败 | 重试可能再次调用第三方；支持幂等键时透传事件 ID，支持结果查询时先查询；两者均不支持时不适合自动重试，只能接受重复风险或增加人工对账、补偿机制 |
| 相关事件乱序 | 前一个事件重试期间，后一个事件先投递成功，例如“取消”早于“创建”落地 | 旧事件可能覆盖新状态；业务需使用版本号或状态条件更新 |
| 业务失败却返回 HTTP 200 | 现有 API 用响应体错误码表示失败，但 HTTP 状态始终为 200，框架又未解析业务错误码 | 事件可能被错误标记为 `DONE`；必须统一成功判断并将失败转换为非 2xx |
| EventBridge Token 泄露 | Token 被写入代码、日志或不安全配置，或者通过非 HTTPS 网络暴露 | 请求可能被伪造；使用 HTTPS、VPC、路径白名单、密钥管理和 Token 轮换 |

本方案适合通知、数据同步和状态刷新等允许极低概率重复的业务。资金、库存、权益发放等关键业务必须增加数据库唯一约束、条件更新或下游幂等，不能只依赖 Redis。

## 8. 最小实现组成

```text
EventBridgeCloudEventFilter
├─ EventBridgeTokenVerifier
├─ CloudEventRequestWrapper
├─ RedisEventIdempotencyExecutor
└─ RedisLeaseRenewer
```

- 普通请求不解析 CloudEvents，也不访问幂等 Redis。
- 心跳使用独立调度线程池。
- 所有状态转换校验 `ownerToken`。
- 不增加业务 Handler、AOP、内部 MQ 或异步任务。

## 9. 上线检查

1. EventBridge 使用指数衰减重试，确保租约过期后仍有后续投递，并配置死信队列。
2. Redis 开启高可用和持久化，幂等 Key 不允许被淘汰。
3. 验证普通请求、重复投递、业务异常、Redis 故障和服务崩溃。
4. 验证业务超过 30 秒时，重复请求返回 503，原请求仍可完成并写入 `DONE`。
5. 验证租约续期、租约丢失和 `ownerToken` 竞争。
6. 监控执行耗时、剩余 TTL、续期失败、重复命中和死信事件。
7. 明确现有 API 的成功判断规则。
8. 对关键业务补充最终幂等保障。

## 10. 方案边界

- 不保证严格恰好一次。
- 不提供 Redis 与业务数据库的分布式事务。
- 不保证事件顺序。
- 不处理业务线程失去租约后已经产生的副作用。
- 大量业务长期超过 30 秒时，应升级为可靠落盘后异步处理。

## 11. 参考资料

- [阿里云 EventBridge：路由到 HTTP 端点地址](https://help.aliyun.com/zh/eventbridge/user-guide/route-events-to-http-endpoints)
- [阿里云 EventBridge：常见问题](https://help.aliyun.com/zh/eventbridge/support/event-bus-generic-faq)
- [CloudEvents 1.0 规范](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md)
	