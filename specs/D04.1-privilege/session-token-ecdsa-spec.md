# `tidb_session_token` ECDSA 固定 SHA-256 摘要与 `hostname` 绑定规格（D04.1 增补）

- **状态**：已确认并落地实现（2026-12-03，`#676` 经 Lucky 与 Lydia 联合审批通过并确认采纳方案 A，配套 `upstream-pitfall` 跟踪单 `#678` 与偏差裁定 `R46`）。
- **所属功能块**：权限检查与认证块 `D04.1`（`crates/privilege`；对应 Go `pkg/sessionctx/sessionstates/session_token.go` 与 `pkg/privilege/privileges/privileges.go`）。
- **治理口径（宪章第一条 2 + 第九条 1）**：**项目负责人（`zhigang-du`，2026-12-03，经 Raft `dm:@Maya:8b49202a` 消息 `383f5a6d` 与 `30c1b466` 传达）直接批示的相对 Go TiDB `v8.5.8`（`8b857efa2`）的定向偏离**，对齐上游 `release-8.5` 回移的会话令牌加固修复（上游 PR `72996` / `release-8.5` 回移 PR `73253`、commit `abefcc607a06`；本仓 `upstream-pitfall` 跟踪单 `#678`，偏差裁定 **`R46`**）。本规格取代 `#661` / `#663` 中针对 `tidb_session_token` 的 S2 按曲线选哈希规则与 `R40` P-521 拒签延伸（偏差裁定 `R40` 仅继续适用于 `tidb_auth_token` 的 JWKS `ES512` 校验）。
- **关联文档**：[项目宪章](../../CONSTITUTION.md)（第一条 2、第九条 1–2）、[权限检查与认证规格（D04.1）](spec.md)、[连接与协议规格（D03.1）](../D03.1-server/spec.md)、[TiProxy 影子读实施简报](../tiproxy-shadow-reads/brief.md)、[来源标注规范](../../docs/porting/provenance.md)、[偏差台账](../../docs/testing/rulings.toml)。

---

## 1. 背景与范围

在 `#661` 与 `#663` 中，`tidb-rs` 落地了只读节点 `tidb_session_token` 免私钥验签，当时对 ECDSA 证书采用了“按曲线选择哈希算法（`P-256 → SHA-256`、`P-384 → SHA-384`）+ `P-521` 沿用 `R40` fail-closed 拒签”的方案，且未包含 `hostname` 绑定字段。

上游加固修复（上游 PR `72996`，已通过 PR `73253` 回移 `release-8.5`，commit `abefcc607a06`）对 `tidb_session_token` 做了三项核心收紧，项目负责人已明确指示 `tidb-rs` 采纳其中前两项并**不引入**第三项的旧格式过渡兼容开关：

1. **ECDSA 全曲线统一固定 `SHA-256` 摘要**：无论证书使用 `P-256`、`P-384` 还是 `P-521`，签发与验签一律先对完整规范化 JSON 载荷计算 `SHA-256`，再对 32 字节摘要执行 ASN.1 ECDSA 签名与验签；确保经修复后的 Go 签发的 `P-256` / `P-384` / `P-521` ECDSA 令牌在 `tidb-rs` 100% 验签通过（反之亦然）。
2. **新增 `hostname` 账号绑定字段 + 空值省略 + 精确大小写用户名匹配**：在 `SessionToken` 加入 `hostname`（`json:"hostname,omitempty"`），校验路径改按权限系统匹配后的 `(auth_user, auth_host)` 进行精确大小写用户名比对与条件主机名比对。
3. **无条件拒绝旧版未哈希原始 JSON ECDSA 令牌（不移植过渡期兼容开关）**：负责人于 2026-12-03 确认不引入上游的集群版本探测与旧格式兼容开关（见 §2.3）。

### 明确不在本规格范围内

- 上游升级期兼容开关与持久化元信息键：`pkg/ddl/ddl.go` 版本轮询（`modernECDSASessionTokenVer = 8.5.9`）、`pkg/meta/meta.go` / `reader.go` 的 `LegacyECDSASessionTokenDisabled`、`pkg/session/bootstrap.go` / `session.go` 的 `initLegacyECDSASessionToken`、`pkg/sessionctx/vardef/runtime.go` 的 `IsLegacyECDSASessionTokenDisabled` / `SetLegacyECDSASessionTokenDisabled`。
- `SHOW SESSION_STATES`（`pkg/executor/show.go` `fetchShowSessionStates`）本身仍归属管理与简单语句执行器块 `D12.12`；本规格仅先行对齐 `CreateSessionToken(username, hostname)` 签名，待 `D12.12` 落地 `SHOW SESSION_STATES` 时传入 `(user.AuthUsername, user.AuthHostname)`。
- `tidb_auth_token`（JWKS / JWT 鉴权）仍维持原有 `R40` 裁定不变。

---

## 2. 详细技术规格

### 2.1 ECDSA 固定 `SHA-256` 摘要（覆盖 `P-256` / `P-384` / `P-521`）

参照上游修复后的 `pkg/sessionctx/sessionstates/session_token.go`（`signingCert.sign` 与 `signingCert.checkSignature`）：

1. **统一摘要算法**：对任意受支持曲线（`P-256` / OID `1.2.840.10045.3.1.7`、`P-384` / OID `1.3.132.0.34`、`P-521` / OID `1.3.132.0.35`），签发与验签均先计算 `digest = SHA-256(canonical_json_bytes)`（固定 32 字节），再以 ASN.1 DER 编码格式执行 ECDSA 签发与验签。
2. **与 Go `crypto/ecdsa` 大端整数映射一致**：Go `crypto/ecdsa` 对短于曲线阶位宽的摘要（例如 `P-384` 的 384 位、`P-521` 的 521 位输入 256 位 `SHA-256` 摘要）直接按大端无符号整数解释（高位补零、不截断、不右移）。Rust 侧 `P-384` 与 `P-521` 实现必须产生与 Go `ecdsa.SignASN1` / `ecdsa.VerifyASN1` 完全等价的标量映射，并通过真实修复后 Go 生成的签名向量双向互验。
3. **只读节点免私钥派发不变（沿用 `#661` / `#663` 既有偏离，非 `R46` 新增）**：
   - 注：Go `checkSignature` 仅在加载私钥时才进入 ECDSA 验签分支；`tidb-rs` 在 `#661` / `#663` 已明确允许只读节点仅凭公钥证书验签（`R46` 沿用该既有偏离，不新增私钥要求）。
   - 继续严格依据 X.509 证书 `SubjectPublicKeyInfo` 中的公钥算法 OID 与曲线 OID 派发验签算法，**绝不**从证书 `SignatureAlgorithm` 推断 ECDSA 曲线或摘要算法，也**绝不**要求配置 `session-token-signing-key` 才能验签。
   - 当配置了 `session-token-signing-key` 时，私钥解析支持 PKCS#8（`PRIVATE KEY`）与 SEC1（`EC PRIVATE KEY`）PEM 封装，并强制校验私钥导出的公钥与证书 `SubjectPublicKeyInfo` 公钥字节一致；不匹配时保留旧有效证书集并报错。
   - 未知或不受支持的 EC 曲线 OID（非 `P-256` / `P-384` / `P-521`）继续 fail-closed 拒载并导致登录返回 `1045`。
4. **RSA 与 Ed25519 保持不变**：RSA（PKCS1v15 / RSA-PSS，SHA-256/384/512）与 Ed25519 继续由 `ring 0.17` 仅凭证书公钥派发，与 Go 保持一致。

### 2.2 `SessionToken.hostname` 字段、空值省略与账号 `(auth_user, auth_host)` 绑定

参照上游修复后的 `pkg/sessionctx/sessionstates/session_token.go` 与 `pkg/privilege/privileges/privileges.go`：

1. **结构体与 JSON 序列化顺序（`crates/privilege/src/session_token.rs`）**：
   ```rust
   pub struct SessionToken {
       pub username: String,      // json:"username"
       pub hostname: String,      // json:"hostname,omitempty"
       pub sign_time: Time,       // json:"sign-time"
       pub expire_time: Time,     // json:"expire-time"
       pub signature: Vec<u8>,    // json:"signature,omitempty"
   }
   ```
   - `marshal_json` 严格保持 Go `encoding/json.Marshal` 字段顺序：`username` →（仅当 `!self.hostname.is_empty()` 时输出 `,"hostname":` + `json::append_string`）→ `sign-time` → `expire-time` →（仅当 `!self.signature.is_empty()` 时输出 `,"signature":` base64）。
   - **空 `hostname` 省略不变量**：当 `hostname == ""` 时，序列化产物**不得包含 `"hostname"` 键**，从而确保反序列化并重序列化旧版 Go（无 `hostname` 字段）签发的 RSA / Ed25519 令牌时，规范化载荷与原始被签字节流逐字节一致。
   - `unmarshal_json` 在 `SESSION_TOKEN_FIELDS` 中加入 `"hostname"`；JSON 中省略 `"hostname"` 时默认解码为空字符串 `""`。

2. **签发与校验接口签名**：
   - `create_session_token(username: &str, hostname: &str) -> Result<SessionToken, Error>`（以及 `SessionTokenCertStore::{create_token, create_token_at}`）：填入 `username` 与 `hostname`，计算 canonical JSON 后签名。
   - `validate_session_token(token_bytes: &[u8], username: &str, hostname: &str) -> Result<(), Error>`（以及 `SessionTokenCertStore::{validate_token, validate_token_at}`）：严格按以下顺序执行校验：
     1. `SessionToken::unmarshal_json(token_bytes)`；
     2. 取出并清空 `token.signature`，重序列化 `canonical_bytes = token.marshal_json()?`，调用 `check_signature(&canonical_bytes, &signature, &now)`；
     3. 过期校验 `now.after(&token.expire_time)` → `ErrCannotMigrateSession("token expired", ...)`；
     4. 生命周期上限校验 `token.sign_time.add(TOKEN_LIFETIME).before(&now)` → `ErrCannotMigrateSession("token lifetime is too long", ...)`；
     5. **精确区分大小写校验用户名**：`if username != token.username`（**替换原有不区分大小写的 `equal_fold`**）→ `ErrCannotMigrateSession("username does not match", username, token.username)`；
     6. **条件主机名绑定校验**：`if !token.hostname.is_empty() && hostname != token.hostname` → `ErrCannotMigrateSession("hostname does not match", hostname, token.hostname)`。
        - 当 `token.hostname.is_empty()`（旧版无 `hostname` 令牌）且签名合法、用户名精确匹配时允许通过，以保持滚动升级兼容；
        - 若对已绑定 `hostname` 的令牌删去或篡改 `hostname`，将在第 2 步签名校验直接被拒绝（不会退化为无主机令牌）。

3. **鉴权入口调用方（`crates/privilege/src/privileges.rs:638`）**：
   - 将 `session_token_store.validate_token(authentication, &user.username)` 改为：
     ```rust
     session_token_store.validate_token(authentication, auth_user, auth_host)
     ```
   - 传入的是 `mysql_priv.connection_verification(auth_user, auth_host)` 命中的**权限记录账号 `(auth_user, auth_host)`**，而非连接对端的原始 `(user.username, user.hostname)` IP：
     - 同一 `'testuser'@'localhost'` 账号从回环地址 `127.0.0.1` 登录时匹配 `auth_host = "localhost"`，验签通过；
     - 同一 `'u'@'%'` 账号跨节点迁移后对端 IP 变为 `192.0.2.1` 时仍匹配 `auth_host = "%"`，验签通过；
     - 大小写不同的 `'TESTUSER'@'localhost'` 或匹配到不同主机记录的 `'testuser'@'%'` 均被拒绝返回 `1045`。
   - 失败日志维持 Go `pkg/privilege/privileges/privileges.go:680` 的精确键名与值（`"verify session token failed"`, `"username" => user.username.as_str()`, `"error" => &err`）。

### 2.3 拒绝旧版未哈希原始 JSON ECDSA 令牌与已知局限

- `tidb-rs` 始终**仅验证 `SHA-256(canonical_bytes)` 的 ECDSA 签名**，无条件拒绝任何直接对原始 JSON 字节签名的旧版 ECDSA 令牌（返回签名验证失败并由登录路径转为 MySQL `1045`）。
- 不移植上游的集群版本探测与分阶段降级开关（项目负责人 2026-12-03 确认：不背负过渡态技术债）。
- **已知局限（ECDSA 与匿名账号跨版本影子读）**：
  1. 如果某个集群配置了 ECDSA 签名证书，且主 Go TiDB 节点仍为未合入 PR `72996` / `73253`（`release-8.5` 提交 `abefcc607a06`）的旧版（例如 `v8.5.8`），该主节点签发的旧格式原始 JSON ECDSA 令牌会被 `tidb-rs` 拒绝（`1045`），导致跨版本 ECDSA 影子读/会话迁移不可用。当前 QA/E2E 环境使用 RSA 证书，不受该局限影响；当主 Go 节点升级至含 `abefcc607a06` 的 `release-8.5` / `>= v8.5.9` 后，RSA、Ed25519 与 ECDSA（`P-256`/`P-384`/`P-521`）三类证书全部双向互通。
  2. 对于匿名权限记录（`''@'host'`），未修复的旧版 Go `v8.5.8` 在令牌 `username` 中写入客户端登录名，而修复后 Go（`abefcc607a06`）与 `tidb-rs` 均按命中的权限账号 `auth_user = ""` 签发与校验，因此即便使用 RSA 证书，旧版 `v8.5.8` 主节点上的匿名登录账号迁移到新版节点也会因用户名不匹配而被拒绝。

---

## 3. 密码库实现选型（`crates/privilege`）

核查 `ring 0.17.14` 能力边界：

| 密钥/曲线 | `ring 0.17.14` 验签（固定 SHA-256） | `ring 0.17.14` 签发（固定 SHA-256） |
|---|---|---|
| RSA PKCS1v15 / PSS（SHA-256/384/512） | 支持 | 支持 |
| Ed25519 | 支持 | 支持 |
| ECDSA `P-256` + `SHA-256` | 支持（`ECDSA_P256_SHA256_ASN1`） | 支持（`ECDSA_P256_SHA256_ASN1_SIGNING`） |
| ECDSA `P-384` + `SHA-256` | 支持（`ECDSA_P384_SHA256_ASN1`） | **不支持**（仅提供 `ECDSA_P384_SHA384_ASN1_SIGNING`） |
| ECDSA `P-521` + `SHA-256` | **不支持** | **不支持** |

为同时完整支持 `P-256`、`P-384` 与 `P-521` 的固定 `SHA-256` 验签与签发，对比两个工程方案（经 `#676` 双评审人 Lucky 与 Lydia 共同确认采用**方案 A**）：

| 方案 | 做法 | 优点 | 权衡 / 风险 |
|---|---|---|---|
| **方案 A（已确认采用）：纯 Rust `p384` + `p521`** | `ring 0.17` 继续处理 RSA / Ed25519 / `P-256`；在 `crates/privilege/Cargo.toml` 引入纯 Rust RustCrypto `p384`（`ecdsa`, `pkcs8`, `pem`）与 `p521`（`ecdsa`, `pkcs8`, `pem`）统一处理 `P-384`（签发与验签共用单一后端，避免跨库不对称）与 `P-521` 的固定 `SHA-256` 验签与签发（其中 `P-521` 将 32 字节 `SHA-256` 摘要按大端左零填充为 66 字节后经 `PrehashSigner` / `PrehashVerifier` 直接调用标准接口，无需启用 `hazmat` 即可逐位匹配 Go `hashToInt`）。 | 1. 保持生产 `tidb-server` 二进制**零系统 OpenSSL（`libcrypto`）动态链接依赖**（与 `D03.1` 选用 `tokio-rustls` + `ring` 一致，当前 `ldd tidb-server` 仅依赖 `libc`/`libm`/`libgcc_s`）；<br>2. 无 C FFI 与发行版 OpenSSL ABI 耦合，构建可移植。 | 1. `Cargo.lock` 新增纯 Rust RustCrypto 曲线依赖；<br>2. `p521` 对 32 字节 `SHA-256` 摘要需左零填充至 66 字节（因为 `ecdsa` 的 `bits2field` 拒绝短于 `66/2 = 33` 字节的输入），由修复后 Go 生成的真实 `P-521` 签名向量双向锁定。 |
| **方案 B（备选，未采用）：复用 workspace 已有 `openssl = "0.10.80"`** | 在 `crates/privilege/Cargo.toml` 引入已在根 `Cargo.toml:215` 声明的 `openssl = { workspace = true }`，用 `EcdsaSig::sign` / `EcdsaSig::verify` 统一处理 `P-384` / `P-521`（或全部 ECDSA 曲线）的 32 字节 `SHA-256` 摘要。 | 1. **零新增 `Cargo.lock` 依赖**；<br>2. OpenSSL `ECDSA_do_sign`/`verify` 原生按 FIPS 186-4 左零填充处理 32 字节摘要，无需手工标量转换。 | 此前 `openssl` 仅由 dev-only 的 `third_party/tikv/tidb_query_expr` 使用；引入生产 crate `tidb-privilege` 后，`tidb-server` 生产二进制将新增对系统 `libcrypto` 的动态链接依赖。 |

**已确认决定**：采用**方案 A（纯 Rust `p384` + `p521`）**以维持生产二进制无 OpenSSL 运行时依赖。

---

## 4. 与 Go TiDB `v8.5.8` 的已知差异与来源标注（Rule 8）

| # | 位置（Go `v8.5.8` `8b857efa2`） | Go `v8.5.8` 行为 | `tidb-rs` 行为（对齐 PR `72996` / `73253` 提交 `abefcc607a06`） | 治理依据 |
|---|---|---|---|---|
| 1 | `pkg/sessionctx/sessionstates/session_token.go`（`signingCert.sign` / `checkSignature`） | ECDSA 直接将原始 JSON 载荷传给 `ecdsa.SignASN1` / `VerifyASN1`（不哈希）；仅在私钥已加载时验签 | 对 `P-256`/`P-384`/`P-521` 一律先计算固定 `SHA-256` 摘要再 ASN.1 签发/验签；始终拒绝旧版原始 JSON ECDSA 令牌；仅凭证书公钥即可验签 | 宪章第一条 2 + 第九条 1（负责人 2026-12-03 批示采纳上游 PR `72996` / `73253` 并放弃旧格式兼容开关）；在 `docs/testing/rulings.toml` 登记 **`R46`**，跟踪 issue `#678`，来源标注 `// go-fix:` |
| 2 | `pkg/sessionctx/sessionstates/session_token.go`（`SessionToken`、`CreateSessionToken`、`ValidateSessionToken`） | 无 `hostname` 字段；`ValidateSessionToken(tokenBytes, username)` 以 `strings.EqualFold` 忽略用户名大小写 | 新增 `hostname`（`json:"hostname,omitempty"`）；`ValidateSessionToken(tokenBytes, username, hostname)` 精确区分大小写比对 `username`，且当 `token.hostname != ""` 时精确比对 `hostname`（空 `hostname` 保持兼容） | 同上（`R46`、`#678`） |
| 3 | `pkg/privilege/privileges/privileges.go:679`（`UserPrivileges.ConnectionVerification`） | 传入连接原始 `user.Username` | 传入匹配权限记录的 `(auth_user, auth_host)` | 同上（`R46`、`#678`） |
| 4 | `pkg/sessionctx/vardef/runtime.go`、`pkg/ddl/ddl.go`、`pkg/meta/meta.go`、`pkg/session/{bootstrap,session}.go` | （PR `72996` / `73253` 新增）集群版本门控与旧版原始 JSON ECDSA 降级兼容开关 | 不移植；始终等价于 `IsLegacyECDSASessionTokenDisabled() == true` | 负责人 2026-12-03 明确确认不引入过渡期技术债（`R46`） |

实现 PR 合入时同步完成：
- 在 `docs/testing/rulings.toml` 新增 **`R46`**（`class = "divergence"`, `plane = "protocol"`, `layer = "none"`, `approver = "zhigang-du"`, `approved = "2026-12-03"`, `source` 指向 `#678`、`#676`、Raft 指示消息 `383f5a6d`/`30c1b466` 与 `release-8.5` 提交 `abefcc607a06`，附带真实单测路径）；
- 同步更新 `docs/compatibility.md` 与 `specs/D03.1-server/spec.md` 的 `tidb_session_token` 描述（移除旧版曲线哈希、`R40` P-521 拒签与私有原因占位句，改述为固定 `SHA-256` ECDSA 全曲线 + `hostname` 绑定 + 拒绝旧版原始 JSON 令牌）。

---

## 5. 验证与结果等价验收清单（实现 PR 准出条件）

实现 PR 必须满足以下全部验证条件：

1. **与修复后 Go（`release-8.5` 提交 `abefcc607a06` / PR `73253`）的双向互验（固定 Go 结果等价）**：
   - 使用对齐上游 `release-8.5` 提交 `abefcc607a06`（PR `72996` / `73253`）逻辑的 Go `crypto/ecdsa` / `crypto/x509` / `encoding/json` 生成真实证书与已签令牌测试向量，覆盖：
     - RSA PKCS1v15（带 `hostname` 与空 `hostname`）、RSA-PSS（带 `hostname`）、Ed25519（含 HTML 转义用户名与带 `hostname`）；
     - **ECDSA `P-256`、`P-384`、`P-521`**（均使用固定 `SHA-256` 摘要，分别覆盖带 `hostname` 与空 `hostname`）。
   - `tidb-rs` 在**仅配置证书、无私钥**模式下 100% 验签通过；
   - 反向验证：`tidb-rs` 签发的 `P-256` / `P-384` / `P-521` / RSA / Ed25519 令牌在修复后 Go 侧 100% 验签通过。
2. **字段防篡改与拒绝旧版未哈希 ECDSA 令牌**：
   - 对 `P-256`、`P-384`、`P-521`、RSA、Ed25519 逐一验证：篡改 `hostname`、删去已签名 `hostname`（企图退化为无主机令牌）、篡改 `username`、篡改位于曲线阶长度之后的 `sign-time` / `expire-time`，均在签名校验阶段失败；
   - 对 `P-256`、`P-384`、`P-521` 构造直接对原始 JSON 字节签名的旧版令牌（模拟未修复 Go `v8.5.8`），验证 `tidb-rs` 无条件拒绝并返回签名错误 / `1045`。
3. **账号绑定与权限集成测试（对齐上游 `privileges_test.go` 与 `conn_test.go`）**：
   - `'testuser'@'localhost'` 签发的令牌允许 `127.0.0.1` 回环登录（命中同一 `localhost` 权限记录）；
   - `'auth_session_token'@'%'` 签发的令牌允许不同对端地址（如 `192.0.2.1`）迁移登录；
   - 大小写不同用户名（`'TESTUSER'@'localhost'`、`'AUTH_SESSION_TOKEN'@'%'`，以及将原不区分大小写单测 `crates/privilege/src/session_token.rs` 中 `"ROOT"` / `"adminuser"` 翻转预期为 `"username does not match"`）被拒返回 `1045`；
   - 匹配到不同主机记录的账号（`'testuser'@'%'` 或 `'auth_session_token'@'localhost'`）被拒返回 `1045`；
   - 匿名权限账号（`''@'localhost'`）以匹配的 `auth_user = ""` 与 `auth_host = "localhost"` 签发并验签通过，而携带非空用户名令牌时被拒；
   - 旧版无 `hostname` 令牌（合法签名）在 `""` / `"%"` / `"localhost"` 匹配主机下均可通过，但大小写不同用户名仍被拒；
   - `create_session_token("test_user", "")` 序列化的 JSON 不含 `"hostname"` 键；
   - `crates/server/tests/session_states.rs` 真实 MySQL 握手集成测试同步验证带 `hostname` 的全曲线 ECDSA + RSA + Ed25519 端到端登录及错账号/错主机 `1045` 拒签。
4. **工程门禁**：`cargo test`（`tidb-privilege` + `tidb-server`）、`cargo clippy --all-targets -- -D warnings`、`rustfmt --check`，以及 `check_layers.py`、`check_one_translation.py`、`check_rulings.py`、`check_log_parity.py`、`check_stub_ratchet.py` 全绿；并核查 `tidb-server` 二进制零 `libcrypto` 动态链接依赖。

---

## 6. 决定清单（宪章第九条）

### 6.1 项目负责人已决（2026-12-03）

1. **采纳上游 PR `72996` / `73253`（`release-8.5` 提交 `abefcc607a06`）的 ECDSA 固定 `SHA-256` 摘要与 `hostname` 绑定**（覆盖 `P-256`/`P-384`/`P-521`，取代 `#661` S2 按曲线选哈希与 `R40` P-521 拒签延伸），作为相对 Go `v8.5.8` 的定向偏离（登记 **`R46`**，跟踪 issue `#678`，`approver = "zhigang-du"`）。
2. **不引入旧版原始 JSON ECDSA 令牌的升级期兼容开关**（拒绝全部旧格式原始 JSON 令牌，将跨版本 ECDSA 与匿名账号影子读受限记录为已知局限；QA/E2E 使用 RSA 证书不受影响）。

### 6.2 评审人已确认（宪章第九条 2 — 内部实现选型）

1. **ECDSA `P-384` / `P-521` 密码库后端**：`#676` 双评审人 Lucky 与 Lydia 共同确认采用**方案 A（纯 Rust `p384` + `p521`）**，以维持生产 `tidb-server` 零系统 OpenSSL 动态库依赖（见 §3）。

---

## 7. 本文所用项目 ID

| ID | 含义 |
|---|---|
| `D03.1` | MySQL 连接与线协议功能块（`crates/server`） |
| `D04.1` | 权限检查与认证功能块（`crates/privilege`） |
| `D12.12` | 只读非查询与管理语句执行器块（含 `SHOW SESSION_STATES`） |
| `R40` | `docs/testing/rulings.toml` 既有偏差裁定：`tidb_auth_token` 本地 JWKS 复用 `ring 0.17`，不支持 `ES512`（P-521） |
| `R46` | `docs/testing/rulings.toml` 偏差裁定：`tidb_session_token` 对齐上游 PR `72996` / `73253`（`release-8.5` 提交 `abefcc607a06`，固定 `SHA-256` ECDSA、`hostname` 绑定、精确大小写用户名、无条件拒绝旧版原始 JSON ECDSA 令牌），跟踪 issue `#678` |
| `S2` | `specs/tiproxy-shadow-reads/brief.md` §4.3.1 第 2 号历史决策项（原 2026-12-02 曲线哈希方案，现由本规格 2026-12-03 负责人新指示取代） |
