# 切片四：协调器层 — GroupCoordinator 与 Offset 管理

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 GroupCoordinator 的状态机、消费组重平衡协议、偏移量管理机制。产出文档和验证测试。

### 覆盖范围

1. **状态机**
   - 5 种状态（Empty / PreparingRebalance / CompletingRebalance / Stable / Dead）
   - 状态转换规则和触发条件
   - `GroupMetadata` + `MemberMetadata` 数据结构

2. **重平衡协议**
   - JoinGroup → SyncGroup → Stable 流程
   - `InitialDelayedJoin` 初始延迟等待
   - 协议选择（分区策略投票）
   - Generation 管理

3. **心跳与超时**
   - `DelayedHeartbeat` 管理
   - `DelayedOperationPurgatory` 超时机制
   - 心跳失败 → 移出成员 → 触发重平衡

4. **Offset 管理**
   - `__consumer_offsets` 系统主题：分区、key schema、compacted topic
   - `GroupMetadataManager.storeOffsets()` / `getOffsets()`
   - Offset 过期清理

5. **故障转移**
   - `handleGroupImmigration()` / `handleGroupEmigration()`
   - Partition ownership 变化时的缓存重建

### 验证测试

- 增强 `GroupCoordinatorTest`：覆盖各状态转换
- 增强 `GroupMetadataManagerTest`：覆盖 offset 读写和过期
- 新增故障转移场景测试

## Acceptance criteria

- [ ] GroupCoordinator 文档完成（状态机 + 重平衡 + Offset + 故障转移）
- [ ] 所有状态转换测试通过
- [ ] Offset 读写和过期测试通过

## Blocked by

- 切片一：协议层（#1 号 issue）
