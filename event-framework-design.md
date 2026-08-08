# 通用事件框架设计：最终一致性 + 框架级幂等

> 面向 Java / Spring Boot + RocketMQ 的事件网格（消费者同时也是生产者）。
> 本文是**结论文档**（"设计是什么"）。每条决定的来龙去脉、否掉了哪些方案及为何，见 [`design-evolution.md`](./design-evolution.md)。
> 本文取代早期的 [`eventbridge-http-redis-idempotency-design.md`](./eventbridge-http-redis-idempotency-design.md)（该文是 EventBridge + Redis 的特定方案，已不再作为通用基底，仅作为历史背景保留）。

---

## 1. 目标与范围

在事件网格中提供一种**通用的、框架层的**机制，实现：

- **全局最终一致性**：每个聚合各自强一致，跨聚合视图最终收敛到正确态。
- **框架级幂等**：业务代码无需手写去重，框架保证每条事件对 DB 效果**恰好生效一次**（限定窗口内）。
- **顺序**：同一实体的状态变更按发生顺序落地，避免乱序导致的"最终不一致"。

**范围内**：生产端可靠发布、消费端幂等与顺序、跨聚合状态组织、实时决策的投影。
**范围外**：业务级补偿/saga（归业务，框架只保证失败可见、可重放）；第三方外部副作用的严格恰好一次（依赖第三方幂等键或对账）。

---

## 2. 核心原则

| 原则 | 含义 |
|---|---|
| **每聚合单写者** | 一个聚合的状态只有一个系统拥有写权；正交的状态维度拆成不同字段，各自单写。 |
| **跨系统只发事件，不直写**（编排） | 系统间通过事件通知，绝不直接改对方的数据。 |
| **外聚合状态只引用不挂字段** | loan 只存自有状态 + 引用 id（`clientId`/`userId`）；不把 client/user 的状态拷贝到 loan 字段上。 |
| **组合视图优先级派生** | 跨多个源的"组合态"是各字段的**优先级派生函数**（与事件到达顺序无关），而非"最后到达者覆盖"。 |
| **最终一致性 = 单写者强一致 + 跨聚合视图最终收敛** | 不靠分布式事务/分布式写协调，而是让每个聚合自己强一致，视图靠读最新态收敛。 |

---

## 3. 总体架构

```mermaid
flowchart LR
    subgraph Prod["生产端（聚合 Owner）"]
      A["业务逻辑"] -->|同事务| O["outbox 表<br/>eventId/entityId/data"]
    end
    O -->|发布确认后可删| R[("RocketMQ<br/>按 entityId 分片")]
    R -->|按 entityId FIFO 投递| subgraph Cons["消费端"]
      C["消费者"]
    end

    C --> T["事务型收件箱流程"]
    T -->|同事务| EP["event_processed<br/>UNIQUE(eventId)"]
    T -->|同事务| BIZ["业务写<br/>(best-effort 幂等)"]
    T --> ACK["ACK 给 MQ"]
    C -.->|读| P[("投影读模型<br/>当前态")]
    P --> D{决策}
    D -->|常规| PJ["投影 + 对账"]
    D -->|不可逆/合规红线| SYNC["决策时同步查源<br/>fail-closed"]
    BIZ -.->|必要时| O2["自己的 outbox<br/>发下游事件"]
```

- **生产**：业务写与 outbox 事件写在**同一 DB 事务**；事件发布确认后 outbox 行可删（不归档）。
- **消费**：收件箱插入 + 业务写在**同一 DB 事务**，成功后 ACK。
- **顺序**：RocketMQ 按 `entityId` 分片，同一实体的事件严格有序投递。
- **投影**：独立读模型，订阅事件流、派生维护，只存当前态，服务实时决策。

---

## 4. 生产端契约

### 4.1 事务型 outbox

业务状态变更与事件发布必须原子。在**同一 DB 事务**内：

```
BEGIN TX
  UPDATE loan SET repaymentStatus=?, ... WHERE loanId=?      -- 业务写
  INSERT INTO outbox(event_id, entity_id, type, data,
                     correlation_id, caused_by, created_at)
            VALUES(?, ?, ?, ?, ?, ?, ?)                       -- 事件写
COMMIT
-- 由 relay 异步发布 outbox 行到 RocketMQ，发布确认后删除该行
```

- `event_id` 在事务内生成（无业务意义 UUID），**持久化在 outbox 行里**——发布重试复用同一行同一个 id，天然稳定。
- relay 至少一次发布；重复发布由消费端收件箱去重。

### 4.2 事件格式

```json
{
  "eventId": "01JX...",                 // 无业务意义 UUID，收件箱去重键
  "entityId": "LOAN-10001",             // 业务实体 id，FIFO 分片键 + 路由
  "type": "loan.repaid.v1",
  "data": { "loanId": "LOAN-10001", "amount": 5000 },
  "correlationId": "corr-abc",          // 根操作 id，全链路不变（沿用现有 trace）
  "causedBy": "evt-xyz",                // 直接父事件 id，每跳变
  "time": "2026-08-08T09:00:00+08:00"
}
```

**四个标识各司其职**（这是最易混淆的点，务必分清）：

| 字段 | 取值 | 作用 |
|---|---|---|
| `eventId` | 无业务意义 UUID | 收件箱去重键。**不可用 `entityId`（如 loanId）当去重键**——否则同一实体的多条事件会被当成重复，只处理第一条。 |
| `entityId` | 业务实体 id | RocketMQ 分片键（保 FIFO）+ 路由 + 关联。 |
| `correlationId` | 根操作 id | 全链路追踪，一笔业务操作的整条因果链共用。 |
| `causedBy` | 直接父事件 id | 还原事件之间的因果树。 |

> `correlationId`/`causedBy` 由框架在消费上下文里自动透传：消费时取上游 `correlationId` 原样盖到本跳新事件，`causedBy` 填上游 `eventId`。业务代码无需手动传（前提：所有事件都走框架的 emit API）。

---

## 5. 消费端契约（事务型收件箱）

### 5.1 消费流程

```
BEGIN TX
  INSERT INTO event_processed(event_id) VALUES(?)     -- event_id 上建 UNIQUE
  -- 若唯一约束冲突 → 该事件已处理过 → 捕获异常、跳过业务、直接 ACK
  <业务写：UPDATE/INSERT，best-effort 幂等>
COMMIT
ACK
```

### 5.2 为什么是 DB 效果恰好一次

| 场景 | 结果 |
|---|---|
| 正常 | 1→COMMIT→ACK，完成。 |
| **业务提交后、ACK 前崩溃** | MQ 重投 → `event_processed` 唯一约束冲突 → 跳过业务 → ACK。**恰好一次。** |
| 提交前崩溃 | 事务回滚，无任何写入 → 重投 → 完整重跑，无重复。 |

幂等与原子性**一次性由数据库给出**，无需外部状态机、租约、续期。

### 5.3 业务写的 best-effort 幂等

收件箱是**通用幂等机制**（覆盖所有操作、限定 7 天窗口）。业务写再叠加一层**尽力幂等**作为纵深防御（越过窗口的极端补投也能安全 no-op）：

- 能轻松加就加：`UNIQUE(loanId)`、`WHERE status IN (...)`。
- **不强制、不通用**：累加型（加积分）、外部副作用（发短信/扣款）、无天然键的创建等本质不幂等的操作，不强求；它们的唯一自动保护就是收件箱窗口。

### 5.4 端到端时序图（生产 → 消费 → 崩溃重投）

下面这张时序图串起生产端 outbox、RocketMQ、消费端收件箱，并演示**崩溃重投如何保证 DB 效果恰好一次**：

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务（生产端）
    participant PDB as 生产端 DB
    participant Relay as outbox relay
    participant MQ as RocketMQ
    participant Cons as 消费者
    participant CDB as 消费端 DB

    Note over Biz,PDB: 生产：业务写与事件原子
    Biz->>PDB: BEGIN TX：业务写 + INSERT outbox(eventId, entityId, data…)
    PDB-->>Biz: COMMIT
    Relay->>PDB: 轮询未发布 outbox 行
    Relay->>MQ: 发布（按 entityId 分片）
    MQ-->>Relay: 发布确认
    Relay->>PDB: 删除已发布行

    Note over MQ,Cons: 消费：收件箱 + 业务写原子
    MQ->>Cons: 投递事件 E（按 entityId FIFO）
    Cons->>CDB: BEGIN TX：INSERT event_processed(E) [UNIQUE] + 业务写
    CDB-->>Cons: COMMIT
    Cons->>MQ: ACK

    Note over Cons,MQ: 崩溃场景：业务已提交、ACK 前宕机
    MQ->>Cons: 重新投递 E（未收到 ACK）
    Cons->>CDB: BEGIN TX：INSERT event_processed(E)
    CDB-->>Cons: ❌ 唯一约束冲突（E 已处理）
    Cons->>Cons: 捕获冲突 → 跳过业务
    Cons->>MQ: ACK
    Note over Cons,MQ: 结果：E 的业务效果恰好一次
```

**读图要点**：
- 步骤 1–7：正常生产与消费。生产端"业务写 + outbox"同事务（不丢）；消费端"收件箱插入 + 业务写"同事务（不重）。
- 步骤 8–12：消费者在业务提交后、ACK 前崩溃，MQ 重投——`event_processed` 唯一约束冲突 → 跳过业务 → ACK。**E 的业务效果恰好执行一次**，这是 Redis 方案逼近不到的。
- 全程无租约、无续期、无 ownerToken——复杂度被"同事务"一次性吸收。

---

## 6. 顺序保证

### 6.1 按 entityId FIFO

- 生产端按 `entityId`（如 `loanId`、`userId`）选择 RocketMQ 分片；同一实体的事件进入**同一队列**。
- 消费端**顺序消费**：同一队列内按投递顺序处理。
- 效果：同一实体的多条事件严格有序落地，乱序被消除。

### 6.2 跨源不排序——靠建模规避

不同源（user 事件按 `userId` FIFO、client 事件按 `clientId` FIFO）汇到同一 loan 时，**FIFO 不保证跨源先后**。处理方式：**让跨源排序根本不需要**——

- 每个源写 loan 的**不同字段**（`customerRiskStatus` 来自 user、`clientTier` 来自 client）。
- loan 的"组合处置态"是这些字段的**优先级派生函数**：

```
disposition = customerRiskStatus==破产 ? 冻结
            : clientTier==优质       ? 优惠
            : 正常
```

纯函数 + 显式优先级 = **与事件到达顺序无关**。每源字段各自 FIFO 一致；组合视图按当前各字段重算，永远收敛到正确值。

> 硬建模规矩：**loan 上凡是被多个源影响的组合态，必须建模成优先级派生，绝不能建模成"跨源最后到达者覆盖"。**

### 6.3 没有 version、没有 CAS

单写者 + 一个 topic + 低频聚合的前提下，FIFO 按 key 已完整覆盖顺序；version/CAS 是多余复杂度（仅在将来出现"高频聚合"或"一聚合事件不可避免散多 topic"时作为后备机制再加）。

---

## 7. 聚合归属与跨聚合状态

### 7.1 单写者可达性

- 每个 aggregat 有唯一 owner（如 loan 归业务系统、user 归综合管理平台）。
- 跨系统变更**只发事件**：综合管理平台改 user 状态后发 `user.破产` 事件；业务系统（loan 的 owner）订阅后**自己改自己 loan 上对应的字段**。综合管理平台**不直接写 loan 表**。
- 正交维度拆字段：`repaymentStatus`（业务系统拥有）与 `customerRiskStatus`（来自 user 传播）分开，互不覆盖。

### 7.2 不 denormalize 外聚合状态

loan **不存储** client/user 的派生字段（如不存 `loan.clientTier`）。loan 只存自有状态 + 引用 id。需要 client/user 信息时：

- **报表/展示**：读时 join 各源当前态。
- **实时决策**：读本地投影（见 §8）。

这一刀让"跨源写冲突"问题**直接消失**——没有任何外来源写 loan，loan 永远只有自己 owner 在写。

### 7.3 编排时序图（跨聚合：单写者）

以"user 破产传播到该用户的所有 loan"为例，演示**跨系统只发事件、loan 的唯一 owner 自己改自己的字段**：

```mermaid
sequenceDiagram
    autonumber
    participant Mgt as 综合管理平台<br/>(user 聚合 owner)
    participant MDB as 管理 DB
    participant MQ as RocketMQ
    participant Biz as 业务系统<br/>(loan 聚合 owner)
    participant BDB as 业务 DB

    Note over Mgt,MDB: user 聚合变更：状态与事件原子
    Mgt->>MDB: BEGIN TX：UPDATE user SET risk=破产<br/>+ INSERT outbox(user.破产, entityId=userId)
    MDB-->>Mgt: COMMIT

    Note over Mgt,MQ: 只发事件，绝不直写 loan 表
    Mgt->>MQ: 发布 user.破产（按 userId 分片）
    MQ-->>Mgt: 发布确认

    MQ->>Biz: 投递 user.破产(userId)
    Note over Biz,BDB: loan 的唯一 owner 自己改自己的字段
    Biz->>BDB: BEGIN TX：INSERT event_processed [去重]<br/>+ UPDATE 该用户 N 个 loan 的 customerRiskStatus=破产
    BDB-->>Biz: COMMIT
    Biz->>MQ: ACK

    Note over Biz,BDB: loan 的所有字段（repaymentStatus 来自生命周期、<br/>customerRiskStatus 来自 user 传播）都只有一个写者 = 业务系统
```

**读图要点**：综合管理平台全程不碰 loan 表；loan 的每个字段（无论来自哪个源）最终都由业务系统这个唯一 owner 落笔。多源信息靠"事件 + 订阅"流动，不靠"直写"——这就是单写者可达、跨源冲突消失的机制。

---

## 8. 投影与实时决策

### 8.1 本地投影

实时决策不能依赖远端系统在线，故维护**本地投影读模型**：

- 订阅相关事件流（如 user 风险事件、client 事件），按各自 `entityId` FIFO + 收件箱幂等地派生维护。
- **只存当前态**（不存历史/累积）。
- 派生同样遵守"优先级派生、不做跨源最后写入获胜"。

### 8.2 投影冷启动 / 重建

- 策略：**批量查真相源物化**（如批量查 user 系统当前风险态写入投影），然后接实时事件继续追。
- 因为投影只存当前态、不依赖历史，**不需要长期事件存储 / outbox 归档**。

### 8.3 决策的两种路径

| 决策类型 | 路径 | 说明 |
|---|---|---|
| **绝大多数**（常规拦截、展示） | 投影 + 对账兜底 | 接受秒级 lag；少数因 lag 导致的错误由对账纠正。 |
| **极少数不可逆 / 合规红线**（放款、扣款、黑名单操作） | **决策时同步查源、fail-closed** | 不读投影，直接同步问源系统"当前态"；源不可用则**不放行**（宁可失败也不可错放）。 |

> 不采用 as-of 快照/失效判定机制——对当前场景是过度设计。

### 8.4 投影与决策时序图

演示投影如何维护、以及**常规决策读投影、不可逆决策同步查源**两条路径：

```mermaid
sequenceDiagram
    autonumber
    participant MQ as RocketMQ<br/>(user 事件流)
    participant ProjC as 投影消费者
    participant Proj as 本地投影<br/>(user 风险态·当前值)
    participant Dec as 决策方<br/>(如放款服务)
    participant Src as 源系统<br/>(user 系统)

    Note over MQ,Proj: 投影维护：订阅事件流，派生当前态
    MQ->>ProjC: 投递 user.风险变更（按 userId FIFO）
    ProjC->>ProjC: 收件箱去重 + 派生更新<br/>riskStatus[userId] = 新值

    Note over Dec,Proj: 常规决策：读投影（接受秒级 lag）
    Dec->>Proj: 读 user 当前风险态
    Proj-->>Dec: 正常
    Dec->>Dec: 按业务规则放行/拦截<br/>(少数 lag 错误靠对账兜底)

    Note over Dec,Src: 不可逆/合规决策：决策时同步查源、fail-closed
    Dec->>Src: 同步查：该 user 现在破产否？
    alt 源在线且未破产
        Src-->>Dec: 未破产
        Dec->>Dec: 放行
    else 源在线且已破产
        Src-->>Dec: 已破产
        Dec->>Dec: 拦截
    else 源不可用
        Src-->>Dec: ❌ 不可达
        Dec->>Dec: fail-closed：不放行（宁可失败也不可错放）
    end
```

**读图要点**：投影只存当前态、由事件流派生（步骤 1–2）；常规决策走投影、把秒级 lag 交给对账（步骤 3–5）；不可逆决策不信任投影的 lag，决策那一刻直接同步查源、且源不可达时 fail-closed（步骤 6–13）。

---

## 9. 失败、重试与恢复

### 9.1 收件箱保留期

- **7 天**（> RocketMQ 默认 72 小时消息保留 + 余量，与原方案 DONE TTL 一致）。
- 7 天内的任何重投/死信重放，收件箱自动去重。
- 超过 7 天的补投：人工深介入（见 §9.3）。

### 9.2 死信（DLQ）

- 重试用 RocketMQ 默认（16 次退避后进死信），框架不自造重试。
- 框架对死信的职责是**让失败可见、可补**：
  - **可见**：进死信即告警 + 死信面板（事件、消费者、失败原因、堆栈）。
  - **可补**：支持人工从死信/备份补投，补投走正常消费链路（收件箱 + 业务幂等兜底）。

### 9.3 补投（人工）

- 补投是人工、深介入操作（确认数据情况后再决定）。
- 越过 7 天窗口的补投：收件箱已遗忘 → 框架 exactly-once 失效 → 靠**业务自身幂等**（`UNIQUE`/条件更新）安全 no-op，或人工处理。
- 不为"延长保留期以覆盖超长补投"加复杂度——高风险业务不会拖过 7 天。

### 9.4 补偿 / saga

- **归业务**：框架不内置 saga；业务用"发补偿事件"实现回滚，补偿事件同样走幂等 + FIFO 投递。
- 框架保证：失败可见（死信）、可重放、补偿事件可幂等投递。

---

## 10. 与原方案（EventBridge + Redis）的对比

| 维度 | 原方案 | 本方案 | 变化原因 |
|---|---|---|---|
| 投递通道 | EventBridge HTTP 推（30s 硬超时） | RocketMQ 直接消费（ACK 制） | HTTP 推的 30s 超时逼出租约机器；直接消费无需它。 |
| 幂等存储 | Redis（PENDING/DONE + ownerToken 租约 + 30s 续期 + Lua） | 事务型收件箱（DB 同事务，UNIQUE 去重） | 砍掉 EventBridge 后可把消费包进 DB 事务；DB 给 exactly-once，Redis 状态机多余。 |
| 顺序 | 未保证（punt 给业务） | 按 entityId FIFO | 金融生命周期状态机乱序不可接受。 |
| 跨聚合状态 | 未明确 | 单写者 + 不 denormalize + 优先级派生 | 多写者/字段混用是顺序与一致性的根因。 |
| 实时决策 | 无 | 本地投影 + 关键决策同步查源 | 跨源不可排序，靠组织规避。 |
| 复杂度 | 高（租约/续期/ownerToken/CloudEvents/Token/HTTP 码） | 低（outbox + inbox + FIFO） | 复杂度多源于 EventBridge，去掉后自然简化。 |

---

## 11. 诚实边界

- 收件箱 exactly-once **仅限 DB 效果 + 7 天窗口内**。
- 不幂等操作（累加、外部副作用）的**唯一自动保护是收件箱（7 天）**；越界靠业务幂等 / 人工 / 第三方幂等键 / 对账。
- 投影有 lag；不可逆决策用同步查源，其余对账兜底。
- 外部副作用（短信、支付网关）若第三方不支持幂等键，**无法 exactly-once**，靠对账。
- **不保证严格恰好一次**（跨 7 天窗口）；**不保证跨源全局时序**（靠拆分 + 派生规避）。

---

## 12. 上线检查清单

**生产端**
- [ ] outbox 表与业务写在同一事务；`event_id` 事务内生成并持久化。
- [ ] relay 至少一次发布；发布确认后删除 outbox 行。
- [ ] 事件携带 `eventId`/`entityId`/`correlationId`/`causedBy`。
- [ ] 生产端按 `entityId` 选择 RocketMQ 分片。

**消费端**
- [ ] `event_processed(event_id)` 建唯一约束；保留 7 天后清理。
- [ ] 消费为单事务（插入 + 业务写）；唯一约束冲突时跳过业务并 ACK。
- [ ] 顺序消费（orderly）按 `entityId` 分片。
- [ ] 关键业务写加 `UNIQUE`/条件更新（best-effort 幂等）。

**跨聚合**
- [ ] 每聚合确认唯一 owner；跨系统无直写。
- [ ] loan 不存外聚合派生字段；组合态为优先级派生函数。

**投影与决策**
- [ ] 实时决策投影订阅事件流、只存当前态、派生维护。
- [ ] 投影重建路径（批量查源）验证通过。
- [ ] 不可逆/合规决策走"决策时同步查源、fail-closed"。

**失败与恢复**
- [ ] 死信告警 + 面板就绪；补投走正常链路验证通过。
- [ ] 对账机制覆盖投影 lag 可能导致的少数错误。

**可观测**
- [ ] `correlationId` 全链路追踪可用（沿用现有 trace）。
- [ ] 监控：消费耗时、收件箱命中、死信事件、投影 lag、保留期清理。
