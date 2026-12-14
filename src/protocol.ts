/**
 * 飞书个人 Web 独立网关与客户端之间的最小 HTTP/SSE 契约。
 *
 * 边界约定：
 *   - 仅包含纯数据类型、校验工具与错误分类，零业务依赖；
 *   - 客户端只引入本文件与 client.ts，不接触 feishu-web 协议层、密钥或 Cookie。
 */

export type GatewayListenerState =
  | "idle"
  | "connecting"
  | "listening"
  | "reconnecting"
  | "reverifying"
  | "publication_blocked"
  | "needs_login"
  | "stopped";

export type GatewayCredentialStatus = "ok" | "missing" | "missing_key" | "plaintext_rejected" | "invalid";

export type GatewayTextFormat = "markdown" | "plain";

export interface GatewayMentionInput {
  id: string;
  name: string;
}

export interface GatewayMention {
  id: string;
  name: string;
  start: number;
  end: number;
}

export interface GatewayResource {
  kind: "image" | "file" | "media" | "audio" | "sticker" | "other";
  key: string;
  name: string;
}

export interface GatewayAnchor {
  id: string;
  conversationId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  position: number;
  createdAtMs: number;
  /** 话题内序号（> 0 表示该消息位于话题内，用于区分主群引用与话题内回复） */
  threadPosition?: number;
  /** 是否为「话题内同时发送到群聊」消息 */
  sendToChat?: boolean;
}

export interface GatewayMessagePayload {
  id: string;
  conversationId: string;
  conversationKind: "dm" | "group" | "";
  chatName: string;
  /** 网关是否成功核验过该会话的名称（true 表示 readChat 成功或命中缓存，即使会话本身无名也可放心按 ID 放行；false 表示未能核验） */
  chatNameResolved?: boolean;
  actorId: string;
  senderType: number;
  text: string;
  rootId: string;
  parentId: string;
  threadId: string;
  position: number;
  createdAtMs: number;
  mentions: GatewayMention[];
  resources: GatewayResource[];
  ownerId: string;
  ownerName: string;
  /** 仅本人私聊发送的不支持/无法解码消息（如语音/视频/贴纸）作为接管控制信号保留时为 true */
  unsupported?: boolean;
  /** 该消息由本网关受控发出（经 inFlightCids / gw_deliveries 精确 cid 匹配），供客户端跨进程拦截自触发 */
  sentByGateway?: boolean;
  /** 按会话模式与消息位置解析出的回复话题根 ID（普通群/单聊对主群引用消息回复时为 `id`，其余为 `rootId || id`） */
  replyRootId?: string;
  /** 话题内序号（> 0 表示该消息位于话题内） */
  threadPosition?: number;
  /** 是否为「话题内同时发送到群聊」消息 */
  sendToChat?: boolean;
}

export interface GatewayReactionEventPayload {
  messageId: string;
  conversationId: string;
  chatName: string;
  emoji: string;
  removed: boolean;
  operatorId: string;
}

export type GatewayEvent =
  | {
      seq: number;
      kind: "message";
      message_id: string;
      chat_id: string;
      created_at: number;
      message: GatewayMessagePayload;
    }
  | {
      seq: number;
      kind: "delete";
      message_id: string;
      chat_id: string;
      created_at: number;
    }
  | {
      seq: number;
      kind: "reaction";
      message_id: string;
      chat_id: string;
      created_at: number;
      reaction: GatewayReactionEventPayload;
    };

/**
 * 网关 HTTP / SSE 协议版本：仅在不兼容变更（删除/改语义字段或端点）时递增，新增可选字段或端点不递增。
 * 服务端在 `/v1/status`、`/v1/health` 与 SSE status 事件中声明 `protocol_version` 与 `min_client_protocol`；
 * 客户端（src/client/）连接时据此做兼容性校验，不兼容即 fail-closed 停止消费与发信。
 */
export const GATEWAY_PROTOCOL_VERSION = 1;
/** 本端（服务端或客户端）可兼容的最低对端协议版本。 */
export const GATEWAY_MIN_COMPATIBLE_PROTOCOL = 1;

/** 对端声明的协议信息（缺失任一字段即视为无法确认兼容性，fail-closed）。 */
export interface GatewayProtocolInfo {
  protocol_version?: number;
  min_client_protocol?: number;
}

export type GatewayProtocolCompat =
  | { ok: true; serverVersion: number }
  | { ok: false; serverVersion: number; reason: string };

/** 客户端侧校验网关协议兼容性：网关版本不低于客户端可兼容下限，且客户端版本满足网关要求的最低客户端版本。 */
export function checkGatewayProtocolCompat(remote: GatewayProtocolInfo, client = { version: GATEWAY_PROTOCOL_VERSION, minServer: GATEWAY_MIN_COMPATIBLE_PROTOCOL }): GatewayProtocolCompat {
  // 字段缺失或非正整数一律视为不兼容（fail-closed）
  const parse = (v: unknown, field: string): number | string => {
    if (v === undefined || v === null) return `网关未声明 ${field}，无法确认协议兼容性`;
    return Number.isInteger(v) && (v as number) > 0 ? (v as number) : `网关返回的 ${field} 非法（${JSON.stringify(v)}），无法确认协议兼容性`;
  };
  const serverVersion = parse(remote.protocol_version, "protocol_version");
  const minClient = parse(remote.min_client_protocol, "min_client_protocol");
  if (typeof serverVersion === "string") return { ok: false, serverVersion: 0, reason: serverVersion };
  if (typeof minClient === "string") return { ok: false, serverVersion, reason: minClient };
  if (serverVersion < client.minServer) {
    return { ok: false, serverVersion, reason: `网关协议版本 ${serverVersion} 过旧（客户端要求 ≥ ${client.minServer}），请升级 feishu-cli 网关` };
  }
  if (client.version < minClient) {
    return { ok: false, serverVersion, reason: `客户端协议版本 ${client.version} 过旧（网关要求 ≥ ${minClient}），请升级客户端（feishu-cli / 集成它的宿主）` };
  }
  return { ok: true, serverVersion };
}

export interface GatewayStatus extends GatewayProtocolInfo {
  state: GatewayListenerState;
  logged_in: boolean;
  credential_status: GatewayCredentialStatus;
  owner_id: string;
  owner_name: string;
  since: number;
  last_message_at: number | null;
  last_error: string;
  allow_reply: boolean;
  min_seq: number;
  latest_seq: number;
  cached_events: number;
  /** 网关事件库实例标识（建库时随机生成）；变化说明网关库被重建，客户端须重置游标 */
  db_epoch?: string;
  verified?: boolean;
}

export interface GatewayHealth extends GatewayProtocolInfo {
  ok: true;
  state: GatewayListenerState;
  logged_in: boolean;
  latest_seq: number;
  allow_reply: boolean;
}

export interface GatewayEventsResponse {
  events: GatewayEvent[];
  min_seq: number;
  latest_seq: number;
  has_more: boolean;
  truncated: boolean;
  /** 本页实际扫描到的最后一个 seq（含被过滤掉的事件），续拉时以它为游标，避免整页被过滤时卡住 */
  next_after: number;
}

export interface GatewayContextRequest {
  anchor: GatewayAnchor;
  limit?: number;
}

export interface GatewayContextResponse {
  owner_id: string;
  owner_name: string;
  chat_name: string;
  messages: GatewayMessagePayload[];
}

export interface GatewayChatDetails {
  id: string;
  name: string;
  kind: number;
  conversation_kind: "dm" | "group" | "";
  mode: number;
  role: number;
  owner_id: string;
  member_count: number;
  last_message_id: string;
  last_visible_message_id: string;
  writable: boolean;
  self_chat: boolean;
}

export interface GatewayChatSummary {
  chat_id: string;
  name: string;
  kind: "dm" | "group" | "";
  updated_at: number;
}

export interface GatewayChatsListResponse {
  chats: GatewayChatSummary[];
  truncated: boolean;
  /** 网关当前绑定的个人账号 ID（存在时返回，供客户端核验工作区账号绑定） */
  owner_id?: string;
}

export interface GatewayMessagesListRequest {
  chat_id: string;
  limit?: number;
  cursor?: string;
}

export interface GatewayMessagesListResponse {
  chat_id: string;
  chat_name: string;
  owner_id: string;
  owner_name: string;
  messages: GatewayMessagePayload[];
  coverage: "recent_messages" | "partial" | "empty_chat";
  truncated: boolean;
  next_cursor: string;
  snapshot: false;
}

/** 按消息 ID 批量读取同一会话内的消息（POST /v1/messages/get；跨会话或不存在的 ID 统一归入 missing_ids，不泄露存在性）。 */
export interface GatewayMessagesGetRequest {
  chat_id: string;
  message_ids: string[];
}

export interface GatewayMessagesGetResponse {
  chat_id: string;
  chat_name: string;
  owner_id: string;
  owner_name: string;
  messages: GatewayMessagePayload[];
  missing_ids: string[];
}

/**
 * 拉取话题内回复（POST /v1/threads/messages/list）。thread_id 可以是话题 ID，也可以是话题内任一消息 ID（含根消息）；
 * 话题不属于 chat_id 时与不存在一样返回 404 thread_not_found（不泄露存在性）。
 */
export interface GatewayThreadMessagesListRequest {
  chat_id: string;
  thread_id: string;
  /** 每页回复条数，1..MAX_THREAD_MESSAGES_LIMIT，默认取上限 */
  limit?: number;
  /** 默认 asc（与 lark-cli +threads-messages-list 一致） */
  order?: "asc" | "desc";
  /** 上一页返回的 next_cursor（HMAC 绑定账号 + 会话 + 话题 + 排序方向） */
  cursor?: string;
}

export interface GatewayThreadMessagesListResponse {
  chat_id: string;
  chat_name: string;
  owner_id: string;
  owner_name: string;
  /** 解析后的话题 ID */
  thread_id: string;
  /** 话题根消息；读不到（已删除、无权读取或上游临时失败）时为 null，已撤回或无可见内容时照常返回（正文可能为空） */
  root: GatewayMessagePayload | null;
  reply_count: number;
  order: "asc" | "desc";
  /** 话题内回复（不含根消息），按 order 排序 */
  messages: GatewayMessagePayload[];
  coverage: "thread_messages" | "partial" | "empty_thread";
  truncated: boolean;
  next_cursor: string;
}

export interface GatewayReplyRequest {
  chat_id: string;
  message_id: string;
  root_id?: string;
  text: string;
  /** 可选：正文格式（默认 markdown 渲染常见富文本语法；plain 原样透传纯文本，适合日志/代码） */
  format?: GatewayTextFormat;
  /** 可选：原生 @提及列表（经 TAG_MENTION 编码前置在正文之前） */
  mentions?: GatewayMentionInput[];
  /** 可选：显式指定回复模式（true=话题内回复；false=普通群/私聊主窗口引用回复；省略则沿用默认自动策略） */
  in_thread?: boolean;
  cid: string;
  /** 可选：调用方期望网关当前绑定的个人账号 ID，不匹配时原子拒绝（防跨账号误发） */
  expected_owner_id?: string;
  /** 只允许对已发出（created）的回复做回读核验，拒绝任何新发送（客户端已关闭 send_replies 时使用） */
  readback_only?: boolean;
  /** 客户端侧的排除规则（会话 ID 或子串关键字），网关在发送前用实时会话名一并核对 */
  client_deny?: string[];
  /** 客户端侧的精确会话名排除规则（如静音会话名、oc_ 反查群名），网关仅做精确/规范化私聊名匹配，不做子串误拦 */
  client_deny_exact?: string[];
}

export interface GatewayReplyResult {
  replyId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  verified: boolean;
}

export interface GatewayReplyResponse {
  ok: true;
  result: GatewayReplyResult;
}

export interface GatewayMessageSendRequest {
  chat_id: string;
  text: string;
  /** 可选：正文格式（默认 markdown 渲染常见富文本语法；plain 原样透传纯文本，适合日志/代码） */
  format?: GatewayTextFormat;
  /** 可选：原生 @提及列表（经 TAG_MENTION 编码前置在正文之前） */
  mentions?: GatewayMentionInput[];
  /** 可选：帖子标题（传入时以 MSG_POST 富文本帖子发送；话题群未传标题也会默认按帖子发送） */
  title?: string;
  /** 可选：显式指定以富文本帖子（MSG_POST）发送（未传时话题群自动为 true，普通群/私聊默认 false） */
  post?: boolean;
  cid: string;
  /** 可选：调用方期望网关当前绑定的个人账号 ID，不匹配时原子拒绝（防跨账号误发） */
  expected_owner_id?: string;
  /** 只允许对已发出（created）的消息做回读核验，拒绝任何新发送（客户端已关闭 send_replies 时使用） */
  readback_only?: boolean;
  /** 客户端侧的排除规则（会话 ID 或子串关键字），网关在发送前用实时会话名一并核对 */
  client_deny?: string[];
  /** 客户端侧的精确会话名排除规则（如静音会话名、oc_ 反查群名），网关仅做精确/规范化私聊名匹配，不做子串误拦 */
  client_deny_exact?: string[];
}

export interface GatewayMessageSendResult {
  messageId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  messageType: "text" | "post";
  verified: boolean;
}

export interface GatewayMessageSendResponse {
  ok: true;
  result: GatewayMessageSendResult;
}

export interface GatewayReactionRequest {
  chat_id: string;
  message_id: string;
  reaction_type: string;
  /** 可选：调用方期望网关当前绑定的个人账号 ID，不匹配时原子拒绝（防跨账号误操作） */
  expected_owner_id?: string;
  /** 客户端侧的排除规则（会话 ID 或子串关键字），网关在发送前用实时会话名一并核对 */
  client_deny?: string[];
  /** 客户端侧的精确会话名排除规则（如静音会话名、oc_ 反查群名），网关仅做精确/规范化私聊名匹配，不做子串误拦 */
  client_deny_exact?: string[];
}

export interface GatewayReactionResult {
  count: number;
}

export interface GatewayReactionResponse {
  ok: true;
  result: GatewayReactionResult;
}

export interface GatewayMediaSendRequest {
  chat_id: string;
  media_kind: "image" | "file";
  name: string;
  data_base64: string;
  reply_to?: string;
  root_id?: string;
  /** 可选：仅配合 reply_to 使用（true=话题内回复；false=普通群/私聊主窗口引用回复；省略沿用默认策略） */
  in_thread?: boolean;
  cid: string;
  /** 可选：调用方期望网关当前绑定的个人账号 ID，不匹配时原子拒绝（防跨账号误发） */
  expected_owner_id?: string;
  /** 只允许对已发出（created）的媒体消息做回读核验，拒绝任何新发送（客户端已关闭 send_replies 时使用） */
  readback_only?: boolean;
  /** 客户端侧的排除规则（会话 ID 或子串关键字），网关在发送前用实时会话名一并核对 */
  client_deny?: string[];
  /** 客户端侧的精确会话名排除规则（如静音会话名、oc_ 反查群名） */
  client_deny_exact?: string[];
}

export interface GatewayMediaSendResult {
  messageId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  resourceKey: string;
  mediaKind: "image" | "file";
  size: number;
  sha256: string;
  verified: boolean;
}

export interface GatewayMediaSendResponse {
  ok: true;
  result: GatewayMediaSendResult;
}

export interface GatewayMediaDownloadResponse {
  chat_id: string;
  message_id: string;
  kind: "image" | "file";
  name: string;
  mime: string;
  size: number;
  sha256: string;
  quality: "original";
  data_base64: string;
}

export interface GatewayDeliveryStatus {
  cid: string;
  status: "sending" | "created" | "verified";
  reply_id: string;
  chat_id: string;
  root_id: string;
  parent_id: string;
  threaded: boolean;
  thread_id: string;
  text_hash: string;
  resource_key?: string;
  message_type?: "text" | "post";
  last_error?: string;
  updated_at: number;
}

export interface GatewayErrorBody {
  ok: false;
  code: string;
  error: string;
  permanent?: boolean;
  status?: GatewayStatus;
}

export interface GatewayGapEvent {
  after: number;
  min_seq: number;
  latest_seq: number;
}

export class GatewayHttpError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly permanent: boolean;
  readonly gatewayStatus?: GatewayStatus;

  constructor(statusCode: number, code: string, message: string, permanent = false, gatewayStatus?: GatewayStatus) {
    super(message);
    this.name = "GatewayHttpError";
    this.statusCode = statusCode;
    this.code = code;
    this.permanent = permanent;
    this.gatewayStatus = gatewayStatus;
  }
}

export const GATEWAY_USER_SENDER_TYPE = 1;
export const MAX_REPLY_TEXT_BYTES = 16 * 1024;
export const MAX_POST_TITLE_BYTES = 512;
export const MAX_MENTIONS_PER_MESSAGE = 50;
export const MAX_MENTION_NAME_BYTES = 128;
export const MAX_MEDIA_BYTES = 8 * 1024 * 1024;
export const MAX_MEDIA_JSON_BODY = 12 * 1024 * 1024;
export const MAX_CONTEXT_LIMIT = 30;
export const MAX_RECENT_MESSAGES_LIMIT = 20;
/** 单次按 ID 批量读取消息的上限（与飞书开放平台 mget 一致）。 */
export const MAX_MGET_MESSAGE_IDS = 50;
/** 单页话题回复上限（与 lark-cli +threads-messages-list 的 --page-size 上限一致）。 */
export const MAX_THREAD_MESSAGES_LIMIT = 50;
export const MAX_CHATS_LIST_LIMIT = 200;
export const MAX_EVENTS_LIMIT = 500;
export const SAFE_GATEWAY_ID_RE = /^[^\s/\\?#\x00-\x1f]{1,128}$/;
export const ENV_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
export const CID_RE = /^[A-Za-z0-9._:-]{8,128}$/;
export const REACTION_TYPE_RE = /^[A-Za-z0-9_]{1,64}$/;
export const MAX_CLIENT_DENY_RULES = 500;
export const MAX_CLIENT_DENY_RULE_LEN = 200;

export function isLoopbackHostname(host: string): boolean {
  const h = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  return h === "127.0.0.1" || h === "localhost" || h === "::1";
}

/** 仅允许回环地址的明文 HTTP 网关地址，防止把个人飞书网关误暴露到局域网或触发 SSRF。 */
export function validateLoopbackGatewayUrl(raw: string): URL {
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    throw new Error(`无效的网关地址：${raw}`);
  }
  if (u.protocol !== "http:") {
    throw new Error(`网关 HTTP 地址仅支持 http:// 回环地址，收到协议：${u.protocol}`);
  }
  if (!isLoopbackHostname(u.hostname)) {
    throw new Error(`出于安全边界限制，网关 TCP 地址仅允许回环地址（127.0.0.1 / localhost / [::1]），拒绝：${u.hostname}`);
  }
  if (u.username || u.password) {
    throw new Error("网关地址不允许内嵌用户名或密码，请使用独立的令牌环境变量");
  }
  if (u.pathname && u.pathname !== "/") {
    throw new Error(`网关地址不应包含路径后缀：${u.pathname}`);
  }
  if (u.search || u.hash) {
    throw new Error("网关地址不应包含查询参数或片段");
  }
  return u;
}

export function isValidOctalSocketMode(raw: string): boolean {
  if (!/^0?[0-7]{3}$/.test(raw.trim())) return false;
  const n = Number.parseInt(raw.trim(), 8);
  // 禁止对其他用户（other）开放任何权限，且至少允许属主读写
  return (n & 0o007) === 0 && (n & 0o600) === 0o600;
}

export function parseSocketMode(raw: string): number {
  if (!isValidOctalSocketMode(raw)) {
    throw new Error(`不安全的 socket_mode「${raw}」：仅允许如 0600 / 0660（禁止对 other 开放权限）`);
  }
  return Number.parseInt(raw.trim(), 8);
}
