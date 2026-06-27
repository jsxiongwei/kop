# 切片六：Schema Registry — REST API、存储后端与兼容性检查

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 KoP Schema Registry 模块的架构，包括 REST API 端点、存储后端、兼容性检查机制。产出文档和验证测试。

### 覆盖范围

1. **REST API 端点**
   - Netty HTTP Pipeline（HttpServerCodec + HttpObjectAggregator）
   - `SchemaRegistryHandler` 请求调度
   - 所有端点清单（`/subjects`, `/schemas/ids`, `/config`, `/compatibility` 等）
   - Confluent 兼容的错误格式

2. **存储后端**
   - `PulsarSchemaStorage`：事件溯源 + 独占 Producer + 本地缓存
   - `MemorySchemaStorage`：纯内存测试实现
   - `PulsarSchemaStorageAccessor`：按 tenant 缓存

3. **兼容性检查**
   - `CompatibilityChecker` 封装 Apicurio 检查器
   - 7 种兼容模式（NONE / BACKWARD / FORWARD / FULL / TRANSITIVE 等）
   - AVRO / JSON / PROTOBUF 三种类型

### 验证测试

- 增强 `SchemaRegistryTest`：覆盖所有 REST 端点
- 新增内存存储下的兼容性检查测试

## Acceptance criteria

- [ ] Schema Registry 文档完成（API + 存储 + 兼容性）
- [ ] 所有 REST 端点测试通过
- [ ] 兼容性检查测试通过（各模式和类型）

## Blocked by

None - can start immediately（可与切片二/三并行）
