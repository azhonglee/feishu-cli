---
name: feishu-im
description: >-
  用 `feishu-cli`（经飞书个人 Web 网关）以用户本人身份收发飞书 IM 消息，命令形态对齐 `lark-cli im`：
  发消息 / 回复（`im +messages-send` / `im +messages-reply`：纯文本、Markdown、帖子、图片、文件、原生 @人、
  话题内回复或主窗口引用）、表情回应（`im +reactions-add|delete`）、会话检索与详情（`im +chat-list` /
  `im +chat-search` / `im +chat-get`）、拉取聊天记录（`im +chat-messages-list`：时间窗、排序、自动翻页、
  发送者名、`--concise`、`--download-resources`）、拉取话题内回复（`im +threads-messages-list`）、
  按 ID 批量取消息（`im +messages-mget`）、下载原图与文件
  （`im +messages-resources-download`）、实时接收消息与事件（`event consume`）、发送回执查询（`im +delivery-get`）
  及 `--dry-run` 预检。当用户说"以我的身份发飞书消息"、"帮我在飞书群里发消息/发图/发文件/回消息/@某人/加表情"、
  "看一下飞书群最近聊了什么/某天的聊天记录/下载消息里的图片或文件"、"监听我的飞书消息"、"查飞书发送回执"，
  或询问 `feishu-cli` 用法时触发。以机器人身份发通知 / 交互卡片，或撤回 / 编辑 / 转发 / 全局搜索 / 群成员管理等
  个人 Web 尚未覆盖的操作，改用 `lark-cli im`。
---

# feishu-im（`feishu-cli`）：以本人身份收发飞书 IM 消息

`feishu-cli` 经本机或远端常驻的飞书个人 Web 网关（`feishu-cli gateway`）工作，用**用户本人原生飞书身份**收发消息，不需要开放平台 `im:message.send_as_user` 权限。命令名尽量与 `lark-cli im` 的 `+shortcut` 一致，熟悉 lark-cli 的用法可以直接迁移。

> 全量参数、硬限制、JSON 结构和错误码见 [references/feishu-cli-reference.md](./references/feishu-cli-reference.md)。

---

## 0. 安全与操作铁律（必须遵守）

1. **对外发信前必须先征得用户确认**：`+messages-send`、`+messages-reply`、`+reactions-add|delete` 对群内/对方可见。真实写入前与用户确认：目标会话（群名或 `chat_id`）、内容或文件与格式、以本人身份发出。
2. **先 `--dry-run` 预检再实发**：写命令都支持 `--dry-run`（可配 `--json`），只做本地校验与会话解析，**绝不发送**。
3. **遇到 `ambiguous_delivery` 严禁换键重发**：对方可能已收到。先 `feishu-cli im +delivery-get --idempotency-key <k>` 查回执并在飞书客户端核实。
4. **尊重 `deny_chats` 与凭据隔离**：不得绕过排除/静音规则；不得读取或打印 `gateway.env`、令牌或 Cookie。
5. **ID 空间隔离**：`feishu-cli` 使用**原生数字 ID**（如 `7000000000000000001`），与开放平台 `oc_*` / `om_*` / `ou_*` 不可混用。

---

## 1. 环境与连通性

全局选项：`-c/--config <client.yaml>`（默认 `FEISHU_GW_CLIENT_CONFIG` → `~/.feishu-cli/client.yaml`）与 `--json`（`{ ok, data | error }` 信封）。

```bash
feishu-cli status --json                 # 网关连接、登录态、写开关与协议兼容
feishu-cli setup --with-reply            # 首次接入本机网关并开启写权限（需用户确认）
```

- 只读（查会话 / 拉消息 / 下载）：要求网关 `listening` 且 `logged_in: true`。
- 写（发消息 / 回复 / 表情）：另需网关 `allow_reply: true` 且客户端 `send_replies: true`。未经用户确认不得自行开启。
- 网关服务端在 `feishu-cli gateway` 下：`init` / `login` / `run` / `stop` / `status` / `logout` / `tokens` / `capabilities` / `delivery`。

---

## 2. 读：会话、聊天记录与资源

```bash
# 找会话（拿原生 chat_id）
feishu-cli im +chat-search --query "研发" --json
feishu-cli im +chat-list --types p2p             # 只看私聊；group / p2p 可逗号组合
feishu-cli im +chat-get --chat "研发工作群"

# 聊天记录：默认最新一页（desc，≤20 条/页）
feishu-cli im +chat-messages-list --chat "研发工作群" --page-size 10
# 某天全部消息，按时间正序，紧凑 Markdown（适合喂给模型）
feishu-cli im +chat-messages-list --chat-id 7000000000000000001 \
  --start 2026-03-10 --end 2026-03-10 --order asc --page-all --concise
# 同时把图片/文件下载到 ./feishu-im-resources/（SHA-256 校验，0600）
feishu-cli im +chat-messages-list --chat "研发工作群" --page-size 5 --download-resources

# 话题内回复：--thread 给话题 ID 或话题内任一消息 ID（含根消息）；默认升序，根消息单列在 root
feishu-cli im +threads-messages-list --chat "研发工作群" --thread 7600000000000000001 --concise
feishu-cli im +threads-messages-list --chat-id 7000000000000000001 --thread 7600000000000000001 --order desc --page-all

# 按 ID 批量读取（同一会话，≤50；不存在或不属于该会话的进入 missing_ids）
feishu-cli im +messages-mget --chat "研发工作群" --message-ids 7600000000000000001,7600000000000000002

# 下载单个资源（--file-key 取自消息里的 [image:<key>] / [file:<key>]）
feishu-cli im +messages-resources-download --chat-id 7000000000000000001 \
  --message-id 7600123456789012345 --file-key img_v3_xxx --output ./saved.png
```

- `--chat <名>` 要求**精确唯一匹配**；重名或截断一律 fail-closed，脚本里请用 `--chat-id`。
- `--start/--end` 支持 ISO 8601、`YYYY-MM-DD`（按主人时区，`--end` 含当天）或 Unix 时间戳；给了 `--start` 会自动翻页直到越过起点（上限 `--page-limit`，默认 10）。
- 每条消息带 `sender {id, name, is_me}`：本人取账号名，其他人取已学到的显示名，未知回退为 ID。

## 3. 收：实时事件

```bash
# 默认事件：trigger / needs_login / delete / chat_denied / alert（chat / chat_peer 需显式 --event-types）
feishu-cli event consume
# 订阅每条消息（已按排除规则过滤），只看某个会话
feishu-cli event consume --event-types message --chat-id 7000000000000000001
```

每行一个 JSON；`message` 事件形如 `{"type":"message","message":{message_id, chat_id, chat_name, conversation_kind, sender{id,name,is_me}, text, root_id, parent_id, thread_id, create_time_ms, mentions, resources}}`。日志走 stderr。

---

## 4. 写：发消息、回复与表情

内容参数五选一：`--text`（原样纯文本）、`--markdown`（渲染富文本）、`--stdin`、`--image <path>`（PNG/JPEG/GIF ≤ 8 MiB）、`--file <path>`（≤ 8 MiB）。`--text` / `--markdown` 支持 `@文件` 与 `-`（stdin）；字面 `@` 开头请写 `\@...`。

```bash
# 预检
feishu-cli im +messages-send --chat "研发工作群" --markdown @./weekly.md --title "本周进展" \
  --mention 7001:张三 --dry-run --json

# 发送
feishu-cli im +messages-send --chat-id 7000000000000000002 --text $'Build failed\n**raw** #keep'
cat error.log | feishu-cli im +messages-send --chat-id 7000000000000000002 --text -
feishu-cli im +messages-send --chat "研发工作群" --image ./architecture.png
feishu-cli im +messages-send --chat-id 7000000000000000002 --file ./build.log --name build.log

# 回复：默认话题内；--quote 主窗口引用（话题群 / 话题内消息不可用）
feishu-cli im +messages-reply --chat "普通研发群" --message-id 7600123456789012345 --markdown "**收到**"
feishu-cli im +messages-reply --chat-id 7000000000000000002 --message-id 7600123456789012345 \
  --quote --mention 7001:张三 --text "已核对"

# 表情
feishu-cli im +reactions-add --chat "普通研发群" --message-id 7600123456789012345 --emoji THUMBSUP
feishu-cli im +reactions-delete --chat-id 7000000000000000002 --message-id 7600123456789012345 --emoji THUMBSUP

# 回执（失败输出会带 cid / idempotency key）
feishu-cli im +delivery-get --idempotency-key pw-send-xxxx --json
```

- `--idempotency-key <k>`：8-128 位 `A-Za-z0-9._:-`；省略时自动生成并在失败时回显。
- 回执 `verified` 已送达并回读核验；`created` 已创建未回读，可用**相同 key 与完全相同参数**重跑补完回读；`sending` 结果不明，**不要换 key 重发**。

---

## 5. 通道选择与参数防呆

- 用 `feishu-cli`：以**本人身份**发文本/Markdown/帖子/图片/文件/回复/表情，免开放平台权限拉消息、下原图、接收个人会话事件。
- 改用 `lark-cli im`：机器人身份通知或交互卡片；撤回、编辑、转发、合并转发、音视频消息、全局消息搜索、群成员与群管理等个人 Web 暂未覆盖的操作。
- 选项严格白名单：拼错选项、布尔 `=值` 写法、跨命令选项、未加引号的多余位置参数都会直接报错退出，绝不静默发信。
