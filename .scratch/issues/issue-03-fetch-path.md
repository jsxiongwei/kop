# 切片三：存储层 — FETCH 请求端到端链路

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 FETCH 请求的读取路径，包括消息拉取、偏移量映射、延迟等待机制。产出文档和验证测试。

### 覆盖范围

1. **FETCH 完整路径**
   - `handleFetchRequest()` → `ReplicaManager.fetchMessage()`
   - `readFromLocalLog()` → `PartitionLog.readRecords()`
   - 话题消费者管理器（`KafkaTopicConsumerManager`）

2. **偏移量映射**
   - Kafka offset ↔ Pulsar MessageID（ledger-id:entry-id:batch-index）
   - Broker Entry Metadata（PIP-70）
   - `MessageMetadataUtils.getLogEndOffset()` / `getHighWatermark()`

3. **延迟等待**
   - `fetchPurgatory.tryCompleteElseWatch()`
   - minBytes 和 timeout 条件判断
   - 数据不足时的阻塞等待

4. **隔离级别**
   - `read_uncommitted` vs `read_committed`
   - `firstUndecidedOffset` 处理

### 验证测试

- 增强 `BasicEndToEndTestBase`：覆盖三种 EntryFormatter 的消费场景
- 新增 offset 边界测试（out-of-range 处理）
- 新增 isolation level 测试

## Acceptance criteria

- [ ] FETCH 路径文档完成
- [ ] 三种 EntryFormatter 消费测试通过
- [ ] offset out-of-range 处理测试通过
- [ ] read_uncommitted / read_committed 测试通过

## Blocked by

- 切片一：协议层（#1 号 issue）
