# feishu-cli

以**本人飞书身份**收发 IM 消息的命令行工具。命令形态对齐 `lark-cli im`，底层经一个独立常驻的飞书个人 Web 网关（`feishu-cli gateway`）工作，不需要开放平台 `im:message.send_as_user` 权限。

- `feishu-cli im +<shortcut>`：发消息、回复、表情、查会话、拉聊天记录、按 ID 取消息、下载图片与文件
- `feishu-cli event consume`：实时接收消息、触发、撤回等事件（NDJSON）
- `feishu-cli gateway <命令>`：网关服务端（扫码登录、加密保存 Cookie、读写分离双令牌、单实例常驻）
- `feishu-cli rpc <method> --json`：机器接口，供外部宿主以子进程集成

## 安装

需要 Node.js ≥ 22.13（直接以 `--experimental-strip-types` 运行 TypeScript，无构建产物）。

```bash
git clone https://github.com/azhonglee/feishu-cli.git
cd feishu-cli && npm ci
ln -s "$PWD/bin/feishu-cli" ~/.local/bin/feishu-cli    # 或把 bin/ 加入 PATH
```

## 快速开始

```bash
feishu-cli gateway init          # 生成 gateway.yaml、0600 加密密钥与读写双令牌
feishu-cli gateway login         # 本人飞书 App 扫码
feishu-cli gateway run           # 后台常驻（-v 前台）
feishu-cli setup --with-reply    # 客户端接入本机网关并开启写权限
feishu-cli status

feishu-cli im +chat-search --query "研发"
feishu-cli im +chat-messages-list --chat "研发群" --start 2026-03-10 --order asc --page-all --concise
feishu-cli im +messages-send --chat "研发群" --markdown "**今晚发布**" --dry-run
feishu-cli event consume --event-types message
```

完整命令见 `feishu-cli --help`、`feishu-cli im --help`，以及 [skills/feishu-im/SKILL.md](skills/feishu-im/SKILL.md)（同时是给 AI Agent 用的技能说明）。

## 已覆盖 / 未覆盖

| lark-cli im | feishu-cli |
|---|---|
| `+messages-send` / `+messages-reply` | ✅ 文本、Markdown、帖子、图片、文件、原生 @人、话题内回复 / 主窗口引用、幂等键、`--dry-run` |
| `+chat-messages-list` | ✅ `--start/--end`、`--order`、`--page-all/--page-limit`、发送者名、`--concise`、`--download-resources` |
| `+messages-mget` | ✅ 同一会话内 ≤50 条 |
| `+threads-messages-list` | ✅ 默认升序、`--order`、`--page-size ≤50`、`--page-all`、`--concise`、`--download-resources`；需同时给 `--chat-id/--chat`，根消息单列 |
| `+chat-list` / `+chat-search` | ✅ 基于网关已缓存会话 |
| `+messages-resources-download` | ✅ 原图 / 原文件，SHA-256 校验 |
| reactions | ✅ `+reactions-add` / `+reactions-delete` |
| `event consume` | ✅ `trigger` / `message` / `delete` / … |
| 撤回 / 编辑 / 转发、全局搜索、群成员与群管理 | ❌ 网关协议尚未覆盖，请用 `lark-cli im` |

## 部署

- 单机：`feishu-cli gateway run`（flock 单实例 + 崩溃自动重启 + 日志轮转）
- systemd：[deploy/feishu-gateway.service](deploy/feishu-gateway.service)（跨 OS 用户隔离 Cookie 与令牌）
- 容器：[deploy/Dockerfile.gateway](deploy/Dockerfile.gateway)

## 开发

```bash
npm run check      # tsc + node --test
```

约束见 [AGENTS.md](AGENTS.md)。

## License

[MIT](LICENSE)
