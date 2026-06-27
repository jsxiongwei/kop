# KoP (Kafka-on-Pulsar) 文档中心

> 项目状态：**已归档** — 推荐替代方案：[KSN (Kafka on StreamNative)](https://docs.streamnative.io/docs/kafka-on-cloud)
> 最近更新：2026-06-27

---

## 📋 快速导航

| 文档 | 说明 | 适合人群 |
|------|------|---------|
| [PRD: 技术架构文档](PRD-kop-architecture-documentation.md) | 完整架构全景 + 6 层详解 + 核心算法追踪 | 所有成员 |
| [入门指南](kop.md) | 安装、配置、验证 | 运维/新人 |
| [配置说明](configuration.md) | 所有 KoP 配置项详情 | 运维/开发者 |

---

## 📁 文件结构

```
docs/
├── index.md                         ← 本文档 — 文档中心导航
├── PRD-kop-architecture-documentation.md  ← 技术架构 PRD（完整）
│
├── kop.md                           ← 入门指南
├── configuration.md                 ← 配置说明
├── implementation.md                ← 实现细节（主题映射、消息转换等）
├── security.md                      ← 安全配置
├── schema.md                        ← Schema Registry 功能
├── upgrade.md                       ← 升级说明
├── release-process.md               ← 发布流程
├── reference-metrics.md             ← Prometheus 指标参考
├── cve_list.md                      ← CVE 列表
├── kop-architecture.png             ← 架构图
│
├── agents/                          ← AI 代理配置
│   ├── issue-tracker.md             ← Issue 追踪器配置（GitHub）
│   ├── triage-labels.md             ← Triage 标签映射
│   └── domain.md                    ← 领域文档消费规则
│
└── adr/                             ← 架构决策记录（按需创建）
```

---

## 🏗️ 架构层索引

| 层 | 文档位置 | Issue | 测试 | 关键类 |
|----|---------|-------|------|--------|
| **A. 协议层** | PRD §A | [#1](https://github.com/jsxiongwei/kop/issues/1) | `KafkaCommandDecoderTest.java` | `KafkaCommandDecoder`, `KafkaRequestHandler`, `KafkaChannelInitializer` |
| **B1. GroupCoordinator** | PRD §B1 | [#6](https://github.com/jsxiongwei/kop/issues/6) | `GroupCoordinatorTest` | `GroupCoordinator`, `GroupMetadata`, `MemberMetadata` |
| **B2. TransactionCoordinator** | PRD §B2 | [#6](https://github.com/jsxiongwei/kop/issues/6) | `TransactionCoordinatorTest` | `TransactionCoordinator`, `ProducerStateManager` |
| **C. 存储层** | PRD §C | [#4](https://github.com/jsxiongwei/kop/issues/4) [#5](https://github.com/jsxiongwei/kop/issues/5) | `EntryFormatterTest`, `BasicEndToEndTestBase` | `PartitionLog`, `ReplicaManager`, `EntryFormatter` |
| **D. 安全层** | PRD §D | [#2](https://github.com/jsxiongwei/kop/issues/2) | `SaslAuthenticatorTest` | `SaslAuthenticator`, `SimpleAclAuthorizer`, `OauthLoginCallbackHandler` |
| **E. Schema Registry** | PRD §E | [#3](https://github.com/jsxiongwei/kop/issues/3) | `SchemaRegistryTest` | `PulsarSchemaStorage`, `CompatibilityChecker`, `SchemaRegistryHandler` |
| **F. 兼容性适配器** | PRD §F | [#7](https://github.com/jsxiongwei/kop/issues/7) | `BasicEndToEndTestBase` (参数化) | `KafkaClientFactory`, `KafkaVersion`, 5 个版本模块 |

---

## 🎯 已完成的 Issue（GitHub）

| # | 标题 | 链接 | 阻塞关系 | 状态 |
|---|------|------|---------|------|
| 1 | 协议层 — 请求解码、分发与响应保序 | [#1](https://github.com/jsxiongwei/kop/issues/1) | 无 | 🟢 `ready-for-agent` |
| 2 | 安全层 — SASL 认证与 ACL 授权 | [#2](https://github.com/jsxiongwei/kop/issues/2) | 无 | 🟢 `ready-for-agent` |
| 3 | Schema Registry — REST API、存储与兼容性 | [#3](https://github.com/jsxiongwei/kop/issues/3) | 无 | 🟢 `ready-for-agent` |
| 4 | PRODUCE 请求端到端链路 | [#4](https://github.com/jsxiongwei/kop/issues/4) | 被 #1 阻塞 | 🟢 `ready-for-agent` |
| 5 | FETCH 请求端到端链路 | [#5](https://github.com/jsxiongwei/kop/issues/5) | 被 #1 阻塞 | 🟢 `ready-for-agent` |
| 6 | GroupCoordinator 与 Offset 管理 | [#6](https://github.com/jsxiongwei/kop/issues/6) | 被 #1 阻塞 | 🟢 `ready-for-agent` |
| 7 | 兼容性适配器 — 0.9~3.0 桥接架构 | [#7](https://github.com/jsxiongwei/kop/issues/7) | 被 #4 阻塞 | 🟢 `ready-for-agent` |

---

## 🔬 测试覆盖

### 已有测试

| 测试类 | 位置 | 类型 | 覆盖 |
|--------|------|------|------|
| `KafkaCommandDecoderTest` | `kafka-impl/.../test/` | **新增** | 协议解码、版本降级、保序队列、错误处理 |
| `KafkaRequestHandlerTest` | `tests/.../test/` | 集成 | 端到端流程 |
| `GroupCoordinatorTest` | `kafka-impl/.../test/` | 单元 | 消费组状态机 |
| `TransactionCoordinatorTest` | `kafka-impl/.../test/` | 单元 | 事务生命周期 |
| `EntryFormatterTest` | `kafka-impl/.../test/` | 单元 | 三种 Entry 格式 |
| `SaslAuthenticatorTest` | `kafka-impl/.../test/` | 单元 | SASL 认证 |
| `SchemaRegistryTest` | `schema-registry/.../test/` | 单元 | REST API + 兼容性 |
| `BasicEndToEndTestBase` | `tests/.../test/` | **最高接缝** | 0.9~3.0 跨版本 |

### 测试接缝优先级

```
最高接缝: BasicEndToEndTestBase (真实 Pulsar + 多版本 Kafka 客户端)
    ↑
中间层: KafkaRequestHandlerTest (集成测试)
    ↑
最低层: KafkaCommandDecoderTest / GroupCoordinatorTest (单元测试, Mock 依赖)
```

---

## 🔑 系统主题一览

| 主题 | 用途 | 创建时机 |
|------|------|---------|
| `public/__kafka/__consumer_offsets` | 消费组偏移量 + Group 元数据 | 首次启动自动创建 |
| `public/__kafka/__transaction_state` | 事务日志 | `kafkaTransactionCoordinatorEnabled=true` |
| `public/__kafka/__transaction_producer_state` | 生产者状态快照 | 同上 |
| `public/__kafka/__transaction_producerid_generator` | Producer ID 生成 | 同上 |
| `{tenant}/__kafka_schemaregistry/__schema-registry` | Schema 元数据 | `kopSchemaRegistryEnable=true` |

---

## ⚙️ 关键配置速查

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `kafkaEntryFormat` | `pulsar` | Entry 格式：pulsar / kafka / mixed_kafka |
| `kafkaTransactionCoordinatorEnabled` | `false` | 启用事务协调器（KIP-679 兼容） |
| `brokerDeduplicationEnabled` | — | 必须为 `true` 以启用事务 |
| `saslAllowedMechanisms` | 空 | SASL 机制列表（PLAIN, OAUTHBEARER） |
| `kopSchemaRegistryEnable` | `false` | 启用 Schema Registry |
| `kafkaEnableMultiTenantMetadata` | `false` | 多租户元数据 |
| `kopAllowedNamespaces` | 空 | KoP 管理的命名空间 |

---

## 📝 后续工作

1. **运行测试**：在 Linux/CI 环境执行 `mvn test -pl kafka-impl -Dtest=KafkaCommandDecoderTest`
2. **编写 CONTEXT.md**：基于 PRD 编写领域术语词典
3. **补充 ADR**：记录关键架构决策（如 Pulsar 系统主题选型、EntryFormatter 选择策略）
4. **Issue 领取**：团队成员可从 [#1~#7](https://github.com/jsxiongwei/kop/issues) 领取任务
