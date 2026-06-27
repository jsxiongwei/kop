# 切片七：兼容性适配器 — 0.9~3.0 版本桥接架构

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 KoP 的 Kafka 版本兼容性适配器架构，包括 Bridge 模式设计、Shading 策略、反射桥接机制。产出文档和验证测试。

### 覆盖范围

1. **Bridge 设计模式**
   - `kafka-client-api` 抽象层（Producer / Consumer 接口 + KafkaVersion）
   - 5 个版本模块（kafka-0-9 / 0-10 / 1-0 / 2-8 / 3-0）
   - `kafka-client-factory` 版本选择器

2. **Shading 策略**
   - Maven Shade Plugin 重定位包名（org.apache.kafka009.* 等）
   - 类加载冲突避免
   - `KafkaVersion` 枚举提供版本感知的序列化器类名

3. **反射桥接**
   - `ProduceContext.createV0/V1/V2ProducerRecord()`
   - `ConsumerRecord.create()` / `createOldRecord()`
   - 版本间差异（poll API、消息头、时间戳）

4. **跨版本测试**
   - `BasicEndToEndTestBase` 参数化到所有版本
   - `DefaultKafkaClientFactory` 对比基线

### 验证测试

- 增强跨版本参数化测试：确保 0.9 ~ 3.0 各版本均能正常运行
- 新增版本特性差异测试（Headers 支持、Duration poll 等）

## Acceptance criteria

- [ ] 兼容性适配器文档完成（Bridge 模式 + Shading + 反射）
- [ ] 0.9 / 0.10 / 1.0 / 2.8 / 3.0 生产-消费测试全部通过
- [ ] 版本差异测试通过

## Blocked by

- 切片二：PRODUCE 路径（需要理解协议差异）
