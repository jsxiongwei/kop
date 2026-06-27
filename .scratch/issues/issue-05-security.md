# 切片五：安全层 — SASL 认证与 ACL 授权

## Parent

PRD: KoP 技术架构文档 (docs/PRD-kop-architecture-documentation.md)

## What to build

全面梳理 KoP 的安全层架构，包括 SASL/PLAIN 和 SASL/OAUTHBEARER 认证流程、授权模型。产出文档和验证测试。

### 覆盖范围

1. **SASL 认证框架**
   - `SaslAuthenticator` 架构
   - SASL_HANDSHAKE + SASL_AUTHENTICATE 握手流程
   - 认证失败延迟关闭机制

2. **SASL/PLAIN**
   - 用户名/密码验证 → Pulsar AuthenticationService
   - 集成 AuthenticationProviderToken / AuthenticationProviderBasic

3. **SASL/OAUTHBEARER**
   - `oauth-client` 模块架构
   - `OauthLoginCallbackHandler` + `ClientCredentialsFlow`

4. **授权模型**
   - `SimpleAclAuthorizer` 实现
   - Kafka AclOperation → Pulsar Resource 映射
   - ZooKeeper ACL 策略存储

5. **多租户支持**
   - `kafkaEnableMultiTenantMetadata` 下从认证凭据提取 tenant
   - 按 tenant 隔离的 GroupCoordinator / TransactionCoordinator

### 验证测试

- 增强 `SaslAuthenticatorTest`：覆盖 PLAIN 和 OAUTHBEARER
- 新增授权检查测试

## Acceptance criteria

- [ ] 安全层文档完成（认证 + 授权 + 多租户）
- [ ] SASL/PLAIN 和 SASL/OAUTHBEARER 测试通过
- [ ] 授权检查测试通过

## Blocked by

None - can start immediately（可与切片二/三并行）
