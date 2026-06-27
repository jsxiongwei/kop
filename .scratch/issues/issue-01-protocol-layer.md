# 切片一：协议层 — Kafka 请求解码、分发与响应保序

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 KoP 协议层的请求处理路径，从 Netty Pipeline 到请求解码再到响应保序机制。产出文档和验证测试。

### 覆盖范围

1. **Netty Pipeline 架构**
   - `KafkaChannelInitializer` 装配流程（IdleStateHandler → TLS → LengthFieldPrepender → LengthFieldBasedFrameDecoder → KafkaRequestHandler）
   - 4 字节长度前缀帧协议

2. **请求解码**
   - `byteBufToRequest()`：RequestHeader 解析 + AbstractRequest 构建
   - API 版本协商降级策略

3. **请求分发**
   - `channelRead()` 中的 switch 分发到 30+ 种 handle* 方法
   - 未知 API 的错误处理

4. **响应保序**
   - `LinkedBlockingQueue<ResponseAndRequest>` 队列机制
   - `writeAndFlushResponseToClient()` 轮询逻辑
   - 超时取消与 acks=0 的特殊处理

### 验证测试

- 增强 `KafkaCommandDecoderTest`：验证 byteBufToRequest 对各种 API 的解析正确性
- 新增保序行为测试：并发请求下响应顺序 == 请求顺序

## Acceptance criteria

- [ ] 协议层文档完成（包括 Pipeline 架构、解码、分发、保序）
- [ ] 保序机制通过并发测试
- [ ] byteBufToRequest 解析测试通过

## Blocked by

None - can start immediately
