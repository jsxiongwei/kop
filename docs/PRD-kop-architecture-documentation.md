# PRD: KoP (Kafka-on-Pulsar) 技术架构文档

## Problem Statement

KoP (Kafka-on-Pulsar) 是一个为 Apache Pulsar 带来原生 Kafka 协议支持的协议处理器插件。团队成员需要一份全面、结构化的技术架构文档，涵盖从协议层到存储层、从协调器到安全机制的完整技术全景，以便快速上手、定位问题和进行二次开发。

目前项目缺乏一份统一的技术参考文档，关键信息分散在 `docs/` 目录下的多份文档和数百个 Java 源文件中。新人上手周期长，问题定位依赖个人经验。

## Solution

产出一份结构化的技术架构参考文档（即本文档），涵盖 KoP 的六大核心架构层：协议层、协调器层、存储层、安全层、Schema Registry 和兼容性适配器。本文档以代码实现为锚点，配合关键流程的路径追踪，帮助团队成员快速建立对项目的完整认知。

## User Stories

1. 作为**刚加入团队的新人**，我想要一份自上而下的架构概览，以便快速理解 KoP 在全栈中的位置和各模块职责。
2. 作为**后端开发工程师**，我想要了解 Kafka 协议请求从 TCP 字节流到 Pulsar ManagedLedger 的完整路径，以便在出现消息生产/消费问题时快速定位。
3. 作为**消费组相关功能的开发者**，我想要了解 GroupCoordinator 的状态机、重平衡协议和 offset 存储机制，以便处理消费组相关的 Bug 或功能增强。
4. 作为**事务功能开发者**，我想要了解 TransactionCoordinator 与 Pulsar 系统主题的集成方式，以便处理事务超时、恢复等问题。
5. 作为**存储层开发者**，我想要了解三种 EntryFormatter（Pulsar/Kafka/Mixed）的编码差异和偏移量映射机制，以便处理消息格式相关的问题。
6. 作为**安全工程师**，我想要了解 SASL/PLAIN 和 SASL/OAUTHBEARER 的工作流程以及授权模型，以便排查认证和授权失败问题。
7. 作为**Schema Registry 使用者**，我想要了解 REST API 端点、存储后端和兼容性检查机制，以便正确地使用和扩展 Schema Registry。
8. 作为**测试工程师**，我想要了解各版本兼容性适配器的架构和测试接缝，以便编写跨版本兼容性测试。
9. 作为**运维工程师**，我想要了解 KoP 的配置项、系统主题和指标体系，以便在生产环境中正确部署和监控。
10. 作为**技术负责人**，我想要了解 KoP 整体架构设计方案及其与原生 Kafka 的异同，以便做技术决策和架构评审。

## Implementation Decisions

### A. 协议层 — Kafka 请求解码与处理

#### A1. Netty Pipeline 架构

- **ChannelInitializer**: `KafkaChannelInitializer` 装配 Netty Pipeline，由 `KafkaProtocolHandler.newChannelInitializers()` 创建。每个监听端点（`EndPoint`）对应一个 initializer。
- **Pipeline 顺序**：`IdleStateHandler`（空闲超时）→ `SslHandler`（可选 TLS）→ `LengthFieldPrepender`（4 字节长度前缀）→ `LengthFieldBasedFrameDecoder`（最大 100MB）→ `KafkaRequestHandler`。
- **帧协议**：Kafka 协议使用 4 字节长度前缀（大端序）标识消息帧长度，`LengthFieldBasedFrameDecoder` 按此拆包。

#### A2. 请求解码与分发

- **`byteBufToRequest()`**：将 `ByteBuf` 解析为 `RequestHeader`（包含 API Key 和 API Version）+ `AbstractRequest`（具体请求体）。
- **API 版本协商**：对于 `API_VERSIONS` 请求，如果客户端版本高于 KoP 支持的版本，降级到 KoP 支持的最旧版本。
- **分发机制**：`channelRead()` 中通过 `switch(header.apiKey())` 分发到 30+ 种 `handle*` 方法。未知 API 返回 `UnsupportedVersionException`。
- **支持的 API 列表**：PRODUCE、FETCH、METADATA、API_VERSIONS、FIND_COORDINATOR、JOIN_GROUP、SYNC_GROUP、HEARTBEAT、LEAVE_GROUP、DESCRIBE_GROUPS、LIST_GROUPS、DELETE_GROUPS、OFFSET_COMMIT、OFFSET_FETCH、LIST_OFFSETS、SASL_HANDSHAKE、SASL_AUTHENTICATE、CREATE_TOPICS、DELETE_TOPICS、CREATE_PARTITIONS、INIT_PRODUCER_ID、ADD_PARTITIONS_TO_TXN、ADD_OFFSETS_TO_TXN、TXN_OFFSET_COMMIT、END_TXN、WRITE_TXN_MARKERS、DESCRIBE_CONFIGS、ALTER_CONFIGS、DELETE_RECORDS、DESCRIBE_CLUSTER。

#### A3. 响应保序机制

- 使用 `LinkedBlockingQueue<ResponseAndRequest>` 保证响应顺序与请求顺序一致。
- 每个请求进入时创建一个 `CompletableFuture<AbstractResponse>` 放入队列。
- `writeAndFlushResponseToClient()` 轮询队列头，只有队列头部的 future 完成时才序列化并写出。队列头部的 future 未完成时会阻塞等待——这是**顺序保证的核心设计**。
- 超时机制：如果在 `requestTimeoutMs` 内未完成，取消并返回超时错误。
- 对于 `PRODUCE` 请求且 `acks=0`（fire-and-forget），直接从队列中移除，不等待响应。

#### A4. PRODUCE 请求处理流程

> 详见下文"核心算法"章节中的 PRODUCE 流程。

### B. 协调器层 — GroupCoordinator 与 TransactionCoordinator

#### B1. GroupCoordinator 状态机

- **五个状态**：`Empty` → `PreparingRebalance` → `CompletingRebalance` → `Stable` → `Dead`。
- **状态转换规则**：
  - `Empty`: 新成员 JoinGroup → `PreparingRebalance`；过期/迁移 → `Dead`。
  - `PreparingRebalance`: 所有成员加入或超时 → `CompletingRebalance`；全部离开 → `Empty`；被关闭 → `Dead`。
  - `CompletingRebalance`: Leader 提供分区分配 → `Stable`；新成员加入/成员离开 → `PreparingRebalance`；被关闭 → `Dead`。
  - `Stable`: 心跳失败/离开/Leader 重新加入 → `PreparingRebalance`；被关闭 → `Dead`。
  - `Dead`: 终止态，无出口。
- **重平衡协议**：JoinGroup（成员加入并上报订阅信息）→ SyncGroup（Leader 提交分区分配方案）→ Stable（稳定消费）。
- **心跳机制**：`DelayedHeartbeat` 通过 `DelayedOperationPurgatory` 管理，超时未收到心跳则移出成员并触发重平衡。

#### B2. Offset 管理

- **存储位置**：Pulsar 系统主题 `public/__kafka/__consumer_offsets`（分区数可配，默认 50 个分区）。
- **存储格式**：同一 topic 中混用两种消息类型——offset 提交消息（key: group + topic + partition）和 group 元数据消息（key: group）。
- **消息键 schema**：
  - Version 0/1: Offset commit — `(group, topic, partition)`
  - Version 2: Group metadata — `(group)`，包含 protocol_type、generation、protocol、leader、members 等。
- **加载机制**：通过 `CompactedPartitionedTopic` 读取 Pulsar compacted topic，保证每个 key 只看到最新值。
- **分区分配**：`groupId.hashCode() % offsetsTopicNumPartitions`。
- **偏移量过期**：`cleanupGroupMetadata()` 定期执行（默认每 10 分钟），删除过期 offset。
- **故障转移**：`handleGroupImmigration()`/`handleGroupEmigration()` 在分区 ownership 变化时触发。

#### B3. TransactionCoordinator

- **启用条件**：`kafkaTransactionCoordinatorEnabled=true` 且 `brokerDeduplicationEnabled=true`。
- **使用的系统主题**：
  - `__transaction_state` — 事务日志
  - `__transaction_producer_state` — 生产者状态快照
  - `__transaction_producerid_generator` — Producer ID 生成
- **事务生命周期**：`InitProducerId` → `AddPartitionsToTxn` → `AddOffsetsToTxn`（可选）→ `EndTxn(commit/abort)`。
- **生产者状态管理**：`ProducerStateManager` 跟踪每个 producer 的 epoch、sequence 和未决事务。`MemoryProducerStateManagerSnapshotBuffer` 使用内存快照，事务启用时使用基于 Pulsar topic 的快照。

### C. 存储层 — 消息映射与 Entry 格式

#### C1. 消息字段映射

- **Kafka → Pulsar**：
  - `Key` → `OrderingKey` + `PartitionKey`（两者都设置）
  - `Timestamp` → `EventTime` + `PublishTime`（两者都设置）
  - `Headers` → `Properties`
- **Pulsar → Kafka**：
  - `OrderingKey`（优先）/ `PartitionKey`（备选） → `Key`
  - `EventTime`（优先）/ `PublishTime`（备选） → `Timestamp`

#### C2. 偏移量映射

- 利用 Pulsar PIP-70（Broker Entry Metadata）在 BookKeeper Entry 中存储额外的索引元数据。
- Kafka offset ↔ Pulsar `MessageID`（`ledger-id:entry-id:batch-index`）双向转换。
- 通过 `MessageMetadataUtils.getLogEndOffset()` 获取分区当前 log end offset。

#### C3. 三种 EntryFormatter

| 格式 | 类 | 存储方式 | 消费兼容性 |
|------|-----|---------|-----------|
| **pulsar** | `PulsarEntryFormatter` | Kafka 消息 → Pulsar 原生格式 | Pulsar 和 Kafka 客户端均可消费 |
| **kafka** | `KafkaV1EntryFormatter` | 保持 Kafka RecordBatch 二进制格式（V1 或 V2） | 仅 Kafka 客户端可消费，性能最高 |
| **mixed_kafka** | `KafkaMixedEntryFormatter` | 兼顾两者 | Pulsar 和 Kafka 客户端均可消费 |

配置项：`kafkaEntryFormat`（对应 `entryFormatter` 策略）。

#### C4. 生产路径（PartitionLog.appendRecords）

1. `analyzeAndValidateRecords()`：校验 RecordBatch 的 magic 版本、CRC、大小限制、producerId/epoch。
2. `trimInvalidBytes()`：清理无效字节。
3. 等待 PersistentTopic 初始化完成（`pendingTopicFuturesMap`）。
4. `EntryFormatter.encode()`：将 Kafka Records 编码为 Pulsar Entry。
5. `publishMessages()`：检查发布配额，注册 Producer，调用 `publishMessage()`。
6. `persistentTopic.publishMessage()` → `ManagedLedger.addEntry()` → BookKeeper 持久化。
7. 成功后更新 `ProducerStateManager`，完成 `appendFuture`。

### D. 安全层 — 认证与授权

#### D1. SASL 认证

- **握手流程**：SASL_HANDSHAKE（协商机制）→ SASL_AUTHENTICATE（携带认证凭证）。
- **SASL/PLAIN**：通过 `SaslAuthenticator` 处理，用户名/密码通过 Pulsar `AuthenticationService` 验证（支持 `AuthenticationProviderToken`、`AuthenticationProviderBasic` 等）。
- **SASL/OAUTHBEARER**：通过 `oauth-client` 模块支持 client_credentials 流程。`OauthLoginCallbackHandler` 作为 Kafka 客户端回调处理器，`ClientCredentialsFlow` 负责与 OAuth 2.0 服务端通信。
- **支持的机制**：通过 `saslAllowedMechanisms` 配置。

#### D2. 授权

- **实现类**：`SimpleAclAuthorizer`，映射 Pulsar 的授权模型到 Kafka 的 `AclOperation`。
- **授权检查点**：在 `KafkaRequestHandler` 的每个 `handle*` 方法中调用 `authorize(AclOperation, Resource)`。
- **ZooKeeper 存储**：ACL 策略以 JSON 格式存储在 ZooKeeper 的 `/admin/policies/{namespace}` 下。
- **资源类型**：`TOPIC`（主题）、`GROUP`（消费组）、`CLUSTER`（集群操作如 DescribeCluster、AlterConfigs）。

#### D3. 多租户支持

- **`kafkaEnableMultiTenantMetadata=true`** 时，从认证凭据中提取 tenant 信息。
- 每个 tenant 拥有独立的 GroupCoordinator 和 TransactionCoordinator（按 tenant 缓存）。

### E. Schema Registry

#### E1. REST API 端点

- **端口**：默认 8001（`kopSchemaRegistryPort`），默认禁用（`kopSchemaRegistryEnable=false`）。
- **HTTP 框架**：Netty `HttpServerCodec` + `HttpObjectAggregator` → `SchemaRegistryHandler`。
- **端点列表**：
  - `GET /schemas/types` — 返回支持的类型（AVRO, JSON, PROTOBUF）
  - `GET /schemas/ids/{id}` — 按全局 ID 获取 schema
  - `GET /subjects` — 列出所有 subject
  - `POST /subjects/{subject}` — 注册 schema（软创建，重用相同定义）
  - `POST /subjects/{subject}/versions` — 创建新版本（强制创建）
  - `GET /subjects/{subject}/versions` — 列出版本
  - `GET /subjects/{subject}/versions/latest` — 获取最新版本
  - `DELETE /subjects/{subject}` — 删除 subject
  - `GET /config` / `PUT /config/{subject}` — 兼容性配置
  - `POST /compatibility/subjects/{subject}/versions/latest` — 检查兼容性
- **错误格式**：遵循 Confluent Schema Registry 兼容格式 `{"error_code": ..., "message": ...}`。

#### E2. 存储后端

- **生产实现**：`PulsarSchemaStorage` — 基于 Pulsar 系统主题的事件溯源存储。每个 tenant 一个主题 `persistent://{tenant}/__kafka_schemaregistry/__schema-registry`。
- **写流程**：先获取独占 Producer（`ProducerAccessMode.WaitForExclusive`），重放最新数据到本地缓存，以 JSON Op 形式写入主题，应用到内存。
- **读流程**：从本地 `ConcurrentHashMap` 缓存读取。缓存未命中时从 topic 重放确保最新。
- **验证实现**：`MemorySchemaStorage` — 纯内存实现，用于单元测试。
- **多租户**：`PulsarSchemaStorageAccessor` 按 tenant 缓存 `PulsarSchemaStorage` 实例。

#### E3. 兼容性检查

- **实现**：`CompatibilityChecker` 封装了 Apicurio 的兼容性检查器。
- **支持的模式**：NONE、BACKWARD、BACKWARD_TRANSITIVE、FORWARD、FORWARD_TRANSITIVE、FULL、FULL_TRANSITIVE。
- **Schema 类型**：AVRO（`AvroCompatibilityChecker`）、JSON（`JsonSchemaCompatibilityChecker`）、PROTOBUF（`ProtobufCompatibilityChecker`，仅支持 BACKWARD 和 NONE）。
- **检查时机**：在 `PulsarSchemaStorage.createSchemaVersion()` 中，分配 ID 和版本号之前执行。

### F. 兼容性适配器

#### F1. 架构设计（Bridge 模式）

```
kafka-client-api (抽象层: Producer<K,V>, Consumer<K,V>, KafkaVersion)
       |
       +--- kafka-0-9  (extends KafkaProducer/KafkaConsumer 0.9.0.0, shaded to org.apache.kafka009.*)
       +--- kafka-0-10 (extends KafkaProducer/KafkaConsumer 0.10.2.2, shaded to org.apache.kafka010.*)
       +--- kafka-1-0  (extends KafkaProducer/KafkaConsumer 1.1.1, shaded to org.apache.kafka100.*)
       +--- kafka-2-8  (extends KafkaProducer/KafkaConsumer 2.8.0, shaded to org.apache.kafka280.*)
       +--- kafka-3-0  (extends KafkaProducer/KafkaConsumer 3.0.0, shaded to org.apache.kafka300.*)
       |
kafka-client-factory (KafkaClientFactoryImpl 按 KafkaVersion 枚举分发)
```

#### F2. 版本差异处理

| 特性 | 0.9 | 0.10 | 1.0+ | 2.8+ | 3.0+ |
|------|-----|------|------|------|------|
| ProducerRecord 构造参数 | 4 参数 | 5 参数（+ timestamp） | 6 参数（+ headers） | 6 参数 | 6 参数 |
| Consumer poll API | `poll(long)` | `poll(long)` | `poll(long)` | `poll(Duration)` | `poll(Duration)` |
| 消息头支持 | ❌ | ❌ | ✅ | ✅ | ✅ |
| SASL/PLAIN 支持 | ❌ | ✅ | ✅ | ✅ | ✅ |

#### F3. 阴影打包策略

- 每个版本模块使用 Maven Shade Plugin 将 `org.apache.kafka.common` 和 `org.apache.kafka.clients` 重定位到版本特定包（如 `org.apache.kafka009.*`）。
- 避免多个 Kafka 客户端 JAR 同时存在于 classpath 时的类加载冲突。
- `KafkaVersion` 枚举提供版本感知的序列化器/反序列化器类名（如 `org.apache.kafka009.common.serialization.StringSerializer`）。

#### F4. 反射桥接

- `kafka-client-api` 使用 Java 反射来调用不同版本的 `ProducerRecord` 构造方法，避免编译时绑定到特定版本。
- `ProduceContext` 提供 `createV0/V1/V2ProducerRecord()` 三个工厂方法对应不同参数组合。

## 核心算法 — 关键流程追踪

### 算法一：PRODUCE 请求完整路径

```
[Kafka Producer] --send()--> TCP
    │
    ▼
1. KafkaChannelInitializer.initChannel() → Netty Pipeline
    └─ LengthFieldBasedFrameDecoder 按 4 字节长度前缀拆帧
    │
    ▼
2. KafkaCommandDecoder.byteBufToRequest()
    ├─ RequestHeader.parse(nio) → API Key = PRODUCE, Version = X
    └─ AbstractRequest.parseRequest() → ProduceRequest
    │
    ▼
3. KafkaCommandDecoder.channelRead()
    ├─ 创建 CompletableFuture<AbstractResponse>
    ├─ requestQueue.put() 入队保序
    └─ switch(PRODUCE) → handleProduceRequest()
    │
    ▼
4. KafkaRequestHandler.handleProduceRequest()
    ├─ 对每个 TopicPartition:
    │   ├─ validateRecords() → 校验 Magic Version (V2), batch count
    │   ├─ authorize() → ACL 授权检查 (异步并发)
    │   └─ 收集到 authorizedRequestInfo
    ├─ 全部授权完成后:
    │   └─ replicaManager.appendRecords(timeout, requiredAcks, ...)
    │
    ▼
5. ReplicaManager.appendRecords()
    ├─ 对每个 TopicPartition:
    │   ├─ getPartitionLog() → 获取/创建 PartitionLog
    │   └─ partitionLog.appendRecords()
    │       ├─ (acks=0): fire-and-forget, 不等待
    │       └─ (acks=1/-1): 异步等待 CompletableFuture<Long>
    └─ requiredAcks=-1:
        └─ producePurgatory.tryCompleteElseWatch() 延迟等待 ISR 确认
    │
    ▼
6. PartitionLog.appendRecords()
    ├─ analyzeAndValidateRecords()
    │   ├─ magic >= V2: baseOffset 必须为 0
    │   ├─ batch.ensureValid() → CRC 校验
    │   ├─ maxMessageSize 检查
    │   └─ 采集 producerId, epoch, sequence
    ├─ 等待 PersistentTopic 初始化
    ├─ EntryFormatter.encode()
    │   ├─ PulsarEntryFormatter → Pulsar 消息格式
    │   ├─ KafkaV1EntryFormatter → 保留 Kafka 二进制格式
    │   └─ KafkaMixedEntryFormatter → 混合格式
    └─ publishMessages()
        │
        ▼
7. PartitionLog.publishMessage()
    ├─ persistentTopic.publishMessage(byteBuf, MessagePublishContext)
    │   └─ ManagedLedger.addEntry() → BookKeeper
    └─ whenComplete:
        ├─ success: 计算 offset, updateProducerStateManager(), complete(offset)
        └─ failure: completeExceptionally()
    │
    ▼
8. writeAndFlushResponseToClient()
    ├─ responseToByteBuf(ProduceResponse, request) → ByteBuf
    ├─ channel.writeAndFlush(ByteBuf)
    └─ Kafka Producer 收到 ProduceResponse(offset, error)
```

### 算法二：FETCH 请求完整路径

```
[Kafka Consumer] --poll()--> TCP
    │
    ▼
1. KafkaCommandDecoder.byteBufToRequest() → FetchRequest
    │
    ▼
2. switch(FETCH) → handleFetchRequest()
    │
    ▼
3. KafkaRequestHandler.handleFetchRequest()
    ├─ 解析 fetchOffset, maxBytes, minBytes, isolationLevel
    └─ replicaManager.fetchMessage(timeout, ...)
        │
        ▼
4. ReplicaManager.fetchMessage()
    ├─ readFromLocalLog() → 从 AllPartitionLog 读取
    ├─ 如果数据不足 (bytes < minBytes) 且未超时:
    │   └─ fetchPurgatory.tryCompleteElseWatch() 延迟等待
    └─ 数据足够或超时 → complete(fetchResults)
```

### 算法三：GroupCoordinator 重平衡流程

```
1. FIND_COORDINATOR
    ├─ 计算 partition = groupId.hashCode() % offsetsTopicNumPartitions
    └─ findBroker(partition) → 返回 broker 节点

2. JOIN_GROUP (发往 coordinator broker)
    ├─ 新成员 → addMemberAndRebalance() → maybePrepareRebalance()
    │   └─ Empty → InitialDelayedJoin (等待 initialRebalanceDelayMs)
    ├─ 现有成员 (Stable/metadata unchanged) → 返回当前 generation
    └─ 现有成员 (metadata changed) → updateMemberAndRebalance()

3. PreparingRebalance
    ├─ 等待所有成员 JoinGroup 或超时
    ├─ onCompleteJoin() → initNextGeneration()
    │   ├─ generationId++
    │   ├─ selectProtocol() → 投票选择分区策略
    │   └─ state → CompletingRebalance
    └─ 完成所有 JoinGroup callbacks

4. SYNC_GROUP
    ├─ Leader: 提交 groupAssignment (partition → member 映射)
    ├─ Coordinator 持久化到 __consumer_offsets topic
    └─ state → Stable

5. HEARTBEAT (维持 session)
    ├─ 记录 latestHeartbeat
    ├─ scheduleNextHeartbeatExpiration() (DelayedHeartbeat)
    └─ 超时未心跳 → expire → removeMemberAndUpdateGroup()

6. OFFSET_COMMIT
    └─ storeOffsets() → 写入 __consumer_offsets topic

7. OFFSET_FETCH
    └─ allOffset() / offset() → 从内存缓存读取

8. LEAVE_GROUP
    └─ removeMemberAndUpdateGroup() → 可能触发重平衡
```

## Testing Decisions

### 测试哲学

- **只测外部行为，不测实现细节**：验证协议的输入/输出契约，不验证内部方法的调用顺序。
- **优先使用最高接缝**：端到端集成测试（`BasicEndToEndTestBase`）优先于组件级单元测试。
- **测试接缝最小化**：尽可能复用已有的测试基础设施，避免为单一模块创建新测试套件。

### 测试模块与覆盖范围

| 测试层 | 测试模块 | 现有测试 |
|--------|---------|---------|
| **端到端 (最高接缝)** | `tests/` | `BasicEndToEndTestBase` — 参数化到 0.9 ~ 3.0 各版本的生产/消费测试 |
| **协议解码** | `kafka-impl` | `KafkaCommandDecoderTest` — 验证 byteBufToRequest 的解析正确性 |
| **GroupCoordinator** | `kafka-impl` | `GroupCoordinatorTest`, `GroupMetadataManagerTest` |
| **TransactionCoordinator** | `kafka-impl` | `TransactionCoordinatorTest` |
| **EntryFormatter** | `kafka-impl` | `EntryFormatterTest` |
| **认证授权** | `kafka-impl` | `SaslAuthenticatorTest` |
| **Schema Registry** | `schema-registry` | `SchemaRegistryTest`（MemorySchemaStorage 测试） |
| **兼容性** | `tests/compatibility/` | `BasicEndToEndTestBase` 跨版本参数化 |

### 新增测试推荐

- 各 `handle*` 方法的单元测试（mock `ReplicaManager` 和 `GroupCoordinator`，验证错误处理和授权逻辑）。
- `ResponseAndRequest` 队列的保序行为测试（并发请求下的响应顺序）。
- 三种 `EntryFormatter` 的交叉消费测试（Pulsar 格式写入 → Kafka 格式读取，反之亦然）。

## Out of Scope

- Pulsar Broker 本身的架构和实现细节（仅涉及 KoP 使用的 Pulsar SPI）。
- Pulsar 客户端 SDK 的使用教程。
- KoP 部署运维指南（`docs/kop.md` 和 `docs/configuration.md` 已覆盖）。
- KoP 性能基准测试和调优指南。
- 迁移工具 `migration` 模块的详细实现。
- `grafana/` 监控仪表盘的配置细节。
- 非 Kafka 协议处理器的实现（如 Pulsar 原生协议）。

## Further Notes

### 版本与状态

- KoP 项目**已归档**，最新提交为 `14f9832 Archive KoP (#2036)`。
- 推荐替代方案：KSN (Kafka on StreamNative) — [官方文档](https://docs.streamnative.io/docs/kafka-on-cloud)。
- Pulsar 版本：`3.1.1.1`（StreamNative 分支），项目版本：`3.2.0-SNAPSHOT`。
- Kafka 客户端兼容版本：0.9 ~ 3.0+（3.2.0+ 需要额外配置 `kafkaTransactionCoordinatorEnabled=true` 和 `brokerDeduplicationEnabled=true` 以兼容 KIP-679）。

### 系统主题一览

| 主题名称 | 用途 | 所属模块 |
|----------|------|---------|
| `public/__kafka/__consumer_offsets` | 消费组偏移量 + group metadata | GroupCoordinator |
| `public/__kafka/__transaction_state` | 事务日志 | TransactionCoordinator |
| `public/__kafka/__transaction_producer_state` | 生产者状态快照 | TransactionCoordinator |
| `public/__kafka/__transaction_producerid_generator` | Producer ID 生成 | TransactionCoordinator |
| `{tenant}/__kafka_schemaregistry/__schema-registry` | Schema 元数据存储 | Schema Registry |

### 配置项索引

关键配置项见 `KafkaServiceConfiguration.java` 和 `docs/configuration.md`。核心配置包括：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `kafkaEntryFormat` | `pulsar` | Entry 格式：pulsar/kafka/mixed_kafka |
| `kafkaTransactionCoordinatorEnabled` | `false` | 启用事务协调器 |
| `saslAllowedMechanisms` | 空 | 允许的 SASL 机制 |
| `kopSchemaRegistryEnable` | `false` | 启用 Schema Registry |
| `kafkaEnableMultiTenantMetadata` | `false` | 启用多租户元数据 |
| `kafkaManagedNamespaces` | 空 | KoP 管理的命名空间列表 |
