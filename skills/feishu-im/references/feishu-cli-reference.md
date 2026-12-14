# `feishu-cli` 完整参数、限制与错误码参考

本文件为 [SKILL.md](../SKILL.md) 的按需查阅手册，汇总个人 Web 通道的硬限制、全量命令选项、JSON 响应结构与常见报错处理。

---

## 1. 硬限制与格式约定

| 项目 | 限制 / 规则 |
|---|---|
| 正文大小（`--text` / `--markdown` / `--stdin`） | UTF-8 ≤ `16 KiB`（`16384` 字节）；`@file` 读取文件上限 `64 KiB` |
| 帖子标题（`--title`） | UTF-8 ≤ `512` 字节，禁止包含 `\r` / `\n` |
| `@mention`（`--mention <uid:name>`） | 单条最多 `50` 个；显示名去掉前导 `@` 后非空、无换行/控制字符、UTF-8 ≤ `128` 字节 |
| 图片上传（`--image`） | PNG / JPEG / GIF，体积 `1 B .. 8 MiB`（`8388608` 字节），像素总数 ≤ `25,000,000` |
| 文件上传（`--file`） | 任意普通文件，体积 `1 B .. 8 MiB`；文件名 ≤ `255` 字符，不含 `/`、`\` 或控制字符 |
| 媒体下载（`im +messages-resources-download` / `--download-resources`） | 原图/原文件 ≤ `8 MiB`（支持 PNG / JPEG / GIF / WebP 含富文本内嵌图），强校验 SHA-256 |
| 会话列表（`--page-size`） | `1 .. 200`（默认 `50`） |
| 批量取消息（`+messages-mget --message-ids`） | `1 .. 50`，同一会话 |
| 聊天记录（`+chat-messages-list --page-size`） | `1 .. 20`/页（默认 `20`）；`--page-limit` `1 .. 1000`（默认 `10`） |
| 话题回复（`+threads-messages-list --page-size`） | `1 .. 50`/页（默认 `50`）；`--page-limit` `1 .. 1000`（默认 `10`） |
| 幂等键（`--idempotency-key`） | 正则 `^[A-Za-z0-9._:-]{8,128}$` |
| 表情类型（`--emoji`） | 正则 `^[A-Za-z0-9_]{1,64}$`（如 `THUMBSUP`、`OK`、`DONE`、`Eyes`、`HEART`、`APPLAUSE`、`JIAYI`） |

---

## 2. 命令选项白名单与互斥规则

> 共享全局选项：`-c, --config <path>`、`--json`、`-h, --help`。未在白名单内的选项、布尔 `=值` 写法或多余位置参数一律报错。
> 每个选项只有一种写法（表中所列）；唯一别名是 lark-cli 的 `--reaction-type`，等价于 `--emoji`。

| 命令 | 允许选项 | 互斥与约束 |
|---|---|---|
| `status` | `--timeout <ms>` | 只读探测 |
| `setup` | `--gateway-config` `--socket` `--url` `--read-token[-file]` `--reply-token[-file]` `--with-reply` `--no-reply` `--verify` `--no-verify` | 修改客户端配置（需用户确认） |
| `unbind` | 无 | 清除账号绑定、游标与 `pw.*` 状态 |
| `event consume` | `--event-types <t,...>` `--chat-id <id>` | 事件：trigger, message, needs_login, delete, chat_denied, alert, chat, chat_peer；默认仅 trigger / needs_login / delete / chat_denied / alert |
| `im +chat-list` | `--types group,p2p` `--page-size <1..200>` | 仅网关已缓存会话，叠加客户端 `deny_chats` |
| `im +chat-search` | `--query <kw>`（必填） `--types` `--page-size` | 同上 |
| `im +chat-get` | `--chat-id` / `--chat` | 二选一 |
| `im +chat-messages-list` | `--chat-id`/`--chat` `--start` `--end` `--order asc\|desc` `--page-size <1..20>` `--page-token` `--page-all` `--page-limit <1..1000>` `--concise` `--download-resources` `--output-dir` | `--start` 不得晚于 `--end`；分页游标绑定账号与会话 |
| `im +messages-mget` | `--chat-id`/`--chat` `--message-ids <id,...>`（≤50） `--concise` `--download-resources` `--output-dir` | 仅限同一会话 |
| `im +threads-messages-list` | `--chat-id`/`--chat` `--thread <id>` `--order asc\|desc`（默认 `asc`） `--page-size <1..50>` `--page-token` `--page-all` `--page-limit <1..1000>` `--concise` `--download-resources` `--output-dir` | `--thread` 可为话题 ID 或话题内任一消息 ID；话题须属于该会话（否则 `thread_not_found`）；游标绑定账号、会话、话题与排序方向 |
| `im +messages-send` | `--chat-id`/`--chat` `--text` `--markdown` `--stdin` `--image` `--file` `--title` `--post` `--mention`(可重复) `--name` `--idempotency-key` `--dry-run` | 内容五选一；图片/文件不可配 `--title`/`--post`/`--mention`；文本不可配 `--name` |
| `im +messages-reply` | `--chat-id`/`--chat` `--message-id` `--root-id` 内容参数 `--reply-in-thread` `--quote` `--mention` `--name` `--idempotency-key` `--dry-run` | `--reply-in-thread` 与 `--quote` 互斥；不支持 `--title`/`--post` |
| `im +reactions-add\|delete` | `--chat-id`/`--chat` `--message-id` `--emoji` `--dry-run` | `--message-id` 与 `--emoji` 必填 |
| `im +messages-resources-download` | `--chat-id`/`--chat` `--message-id` `--file-key` `--output` `--force` | `--output` 必填；拒覆盖（除非 `--force`），拒符号链接/目录/特殊文件 |
| `im +delivery-get` | `--idempotency-key <k>` | 必填 |
| `rpc <method>` | `--json`（stdin JSON 参数） | 机器接口，方法见 `feishu-cli rpc version` |

## 3. JSON 输出信封（`--json`）

成功返回：
```json
{ "ok": true, "data": { ... } }
```

失败返回（退出码 `1`）：
```json
{
  "ok": false,
  "error": {
    "code": "ambiguous_delivery",
    "message": "错误描述",
    "cid": "pw-send-...",
    "chat_id": "7000000000000000001"
  }
}
```
（网关结构化错误会透出 `error.code`；当失败发生在 `+messages-send` / `+messages-reply` 发送阶段时，`error` 中自动附带 `cid` 与 `chat_id`，便于直接执行 `feishu-cli im +delivery-get --idempotency-key <cid>` 排查。）

各命令 `data` 关键字段：
- **`+messages-send`（文本/帖子）**：`chat_id`, `chat_name?`, `cid`, `format`, `mentions?`, `messageId`, `rootId`, `parentId`, `threadId`, `messageType` (`"text" | "post"`), `verified`
- **`+messages-send` / `+messages-reply`（图片/文件）**：`chat_id`, `chat_name?`, `cid`, `name`, `in_thread?`, `mediaKind` (`"image" | "file"`), `size`, `sha256`, `resourceKey`, `messageId`, `rootId`, `parentId`, `threadId`, `verified`
- **`+messages-reply`（文本/Markdown）**：`chat_id`, `chat_name?`, `cid`, `format`, `mentions?`, `in_thread?`, `replyId`, `rootId`, `parentId`, `threadId`, `verified`
- **`+reactions-add|delete`**：`chat_id`, `chat_name?`, `message_id`, `emoji`, `action`, `count`
- **`+chat-get`**：`id`, `name`, `kind`, `conversation_kind`, `mode`, `role`, `owner_id`, `member_count`, `last_message_id`, `last_visible_message_id`, `writable`, `self_chat`
- **`+chat-messages-list`**：`chat_id`, `chat_name`, `owner_id`, `owner_name`, `order`, `messages[]`（每条附 `sender{id,name,is_me}`，下载时附 `downloaded_resources[]`）, `pages`, `coverage`, `truncated`, `has_more`, `page_token`
- **`+messages-mget`**：`chat_id`, `chat_name`, `owner_id`, `owner_name`, `messages[]`, `missing_ids[]`
- **`+threads-messages-list`**：`chat_id`, `chat_name`, `owner_id`, `owner_name`, `thread_id`, `root`（根消息，读不到时为 `null`）, `reply_count`, `order`, `messages[]`（仅回复，不含根消息；每条附 `sender`）, `pages`, `coverage` (`"thread_messages" | "partial" | "empty_thread"`), `has_more`, `page_token`
- **`+messages-resources-download`**：`chat_id`, `chat_name?`, `message_id`, `kind`, `name`, `mime`, `size`, `sha256`, `quality`, `out`（不把 base64 倾倒进 stdout）
- **`+delivery-get`**：`cid`, `status` (`"sending" | "created" | "verified"`), `reply_id`, `chat_id`, `root_id`, `parent_id`, `threaded`, `thread_id`, `text_hash`, `resource_key?`, `message_type?`, `last_error?`, `updated_at`
- **`--dry-run`**：`dry_run: true`, `action`, `chat_id`, `chat_name?`, `cid?`, `kind?`, `send_replies_enabled` 及载荷预览字段

---

## 4. 常见错误码与排查指南

| 错误特征 / 错误码 | 原因 | 处理方式 |
|---|---|---|
| `reply_disabled` | 客户端 `send_replies: false` 或网关 `allow_reply: false` | 提示用户确认后开启对应开关（`feishu-cli setup --with-reply` / `gateway.yaml`） |
| `needs_login` / `readback_needs_login` | 个人 Web 会话失效或凭据过期 | 提示用户在网关侧执行 `feishu-cli gateway login` 重新扫码；`readback_needs_login` 说明消息可能已发出，重登后用原幂等键重跑做只读回读核验 |
| `ambiguous_delivery`（409） | 发信请求超时或上游 5xx，无法确认是否送达 | **禁止换新幂等键 重发**；先查 `feishu-cli im +delivery-get --idempotency-key <cid>` 并在飞书核实 |
| `cid_mismatch`（409） | 复用了已有幂等键，但会话、正文、格式、`mentions` 或回复模式与首次不同 | 换新幂等键（仅确认新发送时）或用完全一致的参数恢复回读 |
| `chat_denied`（403） | 目标会话命中网关或客户端 `deny_chats`（或无名群存在名称黑名单） | 遵守排除策略，不可绕过 |
| `chat_not_writable`（403） | 群已解散、禁言或非群成员 | 不可写入，通知用户 |
| `invalid_reply_mode`（422） | 对**话题群**或**已位于话题内的消息**显式传了 `--quote` | 去掉 `--quote` 或改用 `--reply-in-thread` |
| `unusable_original`（422） | 被回复/加表情的原消息已被撤回、删除或不可用 | 用 `+chat-messages-list` 刷新最新消息列表确认目标 |
| `thread_not_found`（404） | `+threads-messages-list` 的 `--thread` 不存在，或不属于 `--chat-id`/`--chat` 指定的会话 | 用 `+chat-messages-list` 找到话题根消息（`threadId` 字段），并确认会话一致 |
| `未找到名称精确等于「...」的已缓存会话` | 网关尚未缓存该会话或群名不完全一致 | 先跑 `feishu-cli im +chat-search --query <关键词>` 查准名称或改用 `--chat-id` |
| `无法读取 --text 指定的文件` | 正文以 `@` 开头被当作 `@file` 解析 | 发送字面 `@` 请用 `\@...` 或 `--text -`；原生 `@人` 请用 `--mention <uid:name>` |
