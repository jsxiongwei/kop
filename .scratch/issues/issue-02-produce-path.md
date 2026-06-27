# 切片二：存储层 — PRODUCE 请求端到端链路

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 PRODUCE 请求从 Kafka 客户端到 BookKeeper 的完整路径，包括消息校验、编码、持久化和偏移量计算。产出文档和验证测试。

### 覆盖范围

1. **PRODUCE 完整路径**
   - `handleProduceRequest()` → 授权 + 校验 + 路由
   - `ReplicaManager.appendRecords()` → PartitionLog 分发
   - `PartitionLog.appendRecords()` → analyzeAndValidateRecords → encode → publishMessages

2. **消息校验**
   - `validateRecords()`：Magic Version V2 检查、batch 数限制
   - `analyzeAndValidateRecords()`：CRC、大小、producerId/epoch

3. **三种 EntryFormatter**
   - `PulsarEntryFormatter` → Pulsar 原生格式
   - `KafkaV1EntryFormatter` → 保留 Kafka 二进制
   - `KafkaMixedEntryFormatter` → 混合格式
   - 配置项 `kafkaEntryFormat` 的选择策略

4. **延迟等待机制**
   - requiredAcks=1（等待 leader 确认）
   - requiredAcks=-1（等待所有 ISR，通过 producePurgatory）

### 验证测试

- 增强 `BasicEndToEndTestBase`：覆盖三种 EntryFormatter 的生产场景
- 新增 acks=0/1/-1 三种模式的测试

## Acceptance criteria

- [ ] PRODUCE 路径文档完成（9 步完整追踪）
- [ ] 三种 EntryFormatter 生产测试通过
- [ ] acks=0/1/-1 三种模式测试通过

## Blocked by

- 切片一：协议层（#1 号 issue）
