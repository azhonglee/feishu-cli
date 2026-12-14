# AGENTS.md — feishu-cli 开发约束

## 运行环境
- Node.js ≥ 22.13 原生 ESM；源码通过 `npm run build`（`tsconfig.build.json`）编译到 `dist/`（不提交进 git，发布包与 `bin/feishu-cli` 运行 `dist/*.js`），单测通过 `node --experimental-strip-types` 直接运行 `test/*.test.ts`；数据库为 `node:sqlite`。
- 不随意引入新依赖；格式遵循 `.editorconfig`（UTF-8、LF、2 空格、双引号、分号）。

## TypeScript 硬约束
- 启用 `strict`、`erasableSyntaxOnly`、`verbatimModuleSyntax`、`allowImportingTsExtensions`：禁止 `enum`、`namespace`、构造函数参数属性。
- 仅类型导入写 `import type` / `export type`；相对导入带 `.ts` 后缀；Node 内置模块带 `node:` 前缀（`test/boundary.test.ts` 校验）。

## 边界
- `src/client/index.ts`（客户端 SDK）的传递闭包不得触达服务端实现（server / service / store / feishu-web / daemon / cli / init / main）。
- 协议不兼容变更（删除或改语义的字段 / 端点）必须递增 `GATEWAY_PROTOCOL_VERSION`，按需调整 `GATEWAY_MIN_COMPATIBLE_PROTOCOL`；新增端点属兼容变更。
- `feishu-cli rpc` 机器接口不兼容变更必须递增 `PW_RPC_CONTRACT_VERSION`（外部宿主据此 fail-closed）。
- `feishu-cli gateway` 子命令由 `bin/feishu-cli` 直接执行 `dist/cli.js`，常驻进程命令行固定为 `node … dist/cli.js run …`（`daemon-core` 进程身份校验依赖它及包名 `@azhonglee/feishu-cli`）。
- 不保留历史兼容：不恢复 `feishu-gateway` 可执行入口、`feishu-cli pw` 命令、旧配置路径 / 环境变量别名或旧状态迁移；`im` shortcut 只接受 lark-cli 风格的公开选项名。

## 安全
- 排除 / 静音规则在会话名未解析时 fail-closed；跨 `await` 写操作前复核（防 TOCTOU）；歧义投递（`ambiguous_delivery`）禁止换幂等键重发。
- 子进程环境一律经 `scrubPersonalWebEnv` 剥离令牌、加密密钥与凭据目录。
- 严禁提交 `gateway.yaml`、`client.yaml`、`gateway.env`、`*.key`、`.data/`、`*.log` 或任何真实令牌 / Cookie。

## 测试
- 修 Bug 先补可复现回归测试；测试离线运行，使用 `os.tmpdir()` 并清理，严禁访问真实飞书。
- 后台常驻 / 单实例锁 / 进程身份核验的通用内核来自依赖 `daemon-core`（发包至 npm 前须指向已发布的 npm 版本号），`src/daemon.ts` 只放网关 profile；内核改动去 daemon-core 仓库提交并发布，再在这里升级依赖，禁止在本仓恢复 `src/daemon-core.ts` 副本。
- 提交前跑 `npm run check`（`typecheck` + `build` + `test`）。`test/daemon.test.ts` 依赖 Linux `flock` 与 `/proc`，在 macOS 上会失败。
