import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type { KvStore } from "./kv.ts";
import { errMsg, expandHome, isRealConvName, log, realConvName, truncate } from "./util.ts";
import { FeishuGatewayClient } from "../client.ts";
import {
  DEFAULT_PERSONAL_WEB_AGENT_POLICY,
  MAX_AGENT_TRIGGER_AGE_MS,
  type PersonalWebAgentMatch,
  type PersonalWebAgentPolicy,
  type PersonalWebAgentTriggerKind,
} from "./agent-policy.ts";

export {
  DEFAULT_PERSONAL_WEB_AGENT_POLICY,
  hasTrailingPwDisclaimer,
  MAX_AGENT_TRIGGER_AGE_MS,
  matchPersonalWebAgentTrigger,
  type PersonalWebAgentMatch,
  type PersonalWebAgentPolicy,
  type PersonalWebAgentTriggerKind,
} from "./agent-policy.ts";
import {
  ENV_NAME_RE,
  GATEWAY_USER_SENDER_TYPE,
  GatewayHttpError,
  MAX_CHATS_LIST_LIMIT,
  MAX_CLIENT_DENY_RULE_LEN,
  MAX_CLIENT_DENY_RULES,
  MAX_RECENT_MESSAGES_LIMIT,
  MAX_THREAD_MESSAGES_LIMIT,
  type GatewayAnchor,
  type GatewayChatDetails,
  type GatewayChatsListResponse,
  type GatewayDeliveryStatus,
  type GatewayEvent,
  type GatewayListenerState,
  type GatewayMediaDownloadResponse,
  type GatewayMediaSendResult,
  type GatewayMention,
  type GatewayMentionInput,
  type GatewayMessagePayload,
  type GatewayMessageSendResult,
  type GatewayMessagesGetResponse,
  type GatewayMessagesListResponse,
  type GatewayReactionRequest,
  type GatewayReactionResult,
  type GatewayReplyResult,
  type GatewayResource,
  type GatewayStatus,
  type GatewayTextFormat,
  type GatewayThreadMessagesListResponse,
  checkGatewayProtocolCompat,
  type GatewayProtocolCompat,
} from "../protocol.ts";

/** 确定不可重试的个人 Web 回复失败（宿主适配器可映射为 PermanentEffectError）。 */
export class PermanentGatewayReplyError extends Error {
  readonly code?: string;

  constructor(message: string, cause?: unknown, code?: string) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = "PermanentGatewayReplyError";
    this.code = code;
  }
}

/**
 * 网关协议与本客户端不兼容（可重试：网关或调用方升级后自动恢复）；在此状态下桥接拒绝消费事件与一切写操作（fail-closed）。
 */
export class GatewayProtocolIncompatibleError extends Error {
  readonly code = "protocol_incompatible";
  constructor(message: string) {
    super(message);
    this.name = "GatewayProtocolIncompatibleError";
  }
}

/** 协议校验结果缓存时长（毫秒）：写操作前最多每分钟向网关复核一次协议版本。 */
const PROTOCOL_CHECK_TTL_MS = 60_000;

export interface PersonalWebReactArgs {
  chat_id: string;
  message_id: string;
  reaction_type: string;
  conv_name?: string;
}

export interface GatewayBridgeConfig {
  enabled: boolean;
  gateway_socket: string;
  gateway_url: string;
  read_token_env: string;
  reply_token_env: string;
  agent_trigger: boolean;
  send_replies: boolean;
  deny_chats: string[];
}

export interface PersonalWebHostConfig {
  dataDir: string;
  timezone: string;
  deliveryEnabled: boolean;
  gateway: GatewayBridgeConfig;
  threadContextLimit?: number;
}

export interface PersonalWebSyncPort {
  isConvDenied(convIds: string[], convName: string, chatNameResolved: boolean): boolean;
  convDenyRules(): { rules: string[]; exactNames: string[] };
  lookupConvAlias(kind: "chat" | "chat_name" | "actor" | "open_group_name", id: string): string;
  recordConvAlias(info: { chatId: string; name: string; chatType?: "p2p" | "group" | "bot" | "other" }): void;
  clearConvAliases(): void;
}

export interface PersonalWebHost {
  getConfig(): PersonalWebHostConfig;
  kv: KvStore;
  getChatName?: (openChatId: string, opts?: { timeoutMs?: number; signal?: AbortSignal }) => Promise<string>;
  sync?: PersonalWebSyncPort;
  onAlert?: (ev: { key: string; markdown: string; dedupe?: string }) => void;
  /**
   * 跨进程宿主额外提供的排除/静音规则（经 `feishu-cli rpc` 参数传入），
   * 与本地 deny_chats 合并后随写请求交网关发送前实时二次核验。
   */
  extraClientDeny?: () => { rules: string[]; exactNames: string[] };
}

/**
 * 个人 Web 协议网关客户端桥接层（零密钥 / 零 Cookie / 零服务端依赖）。
 *
 * 职责：
 *   1. 通过独立部署的 feishu-gateway（Unix Socket 或回环 HTTP）订阅 SSE 事件流，按持久化游标消费；
 *   2. 监听私聊 / 群聊中本人消息开头 `@自己`，经 fail-closed 黑名单/静音核验与新鲜度校验后触发事件；
 *   3. 触发时按需通过网关只读接口在内存中拉取最近会话背景；
 *   4. 使用独立 reply_token 向网关提交带固定 cid 幂等键的受控回复请求与确认表情。
 */

export const BOUND_OWNER_KV_KEY = "pw.bound_owner_id";
export const CURSOR_KV_KEY = "pw.gateway.cursor";
/** 与游标配套保存的网关事件库实例标识：变化说明网关库被重建，游标必须重置 */
export const EPOCH_KV_KEY = "pw.gateway.db_epoch";
export const STATE_KV_KEY = "pw.state";
export const SENT_REPLY_IDS_KV_KEY = "pw.sent_reply_ids";
const REPLY_STARTED_PREFIX = "pw.reply_started.";
const MSG_STARTED_PREFIX = "pw.msg_started.";
const MEDIA_STARTED_PREFIX = "pw.media_started.";
const ALIAS_CHAT_NAME_PREFIX = "pw.alias.chat_name.";
const ALIAS_ACTOR_PREFIX = "pw.alias.actor.";
export const ALIAS_OPEN_GROUP_PREFIX = "pw.alias.open_group.";

export const OPEN_GROUP_CACHE_TTL_MS = 10 * 60_000;
const OPEN_GROUP_FAIL_COOLDOWN_MS = 60_000;

export function readCachedOpenGroup(kv: Pick<KvStore, "get">, ocId: string): { name: string; at: number } | undefined {
  const raw = kv.get(`${ALIAS_OPEN_GROUP_PREFIX}${ocId}`);
  if (!raw) return undefined;
  try {
    const parsed = JSON.parse(raw) as { name?: unknown; at?: unknown };
    const name = typeof parsed.name === "string" ? realConvName(parsed.name) : "";
    const at = typeof parsed.at === "number" && Number.isFinite(parsed.at) ? parsed.at : 0;
    return name ? { name, at } : undefined;
  } catch {
    return undefined;
  }
}

/**
 * 解析 `oc_*` 群的候选真实群名（融合宿主历史观测群名与带 TTL 的本地 lark-cli 缓存）：
 * 两者均存在且不同时同时返回，避免缓存陈旧遮蔽改名或上下文陈旧遮蔽实时改名。
 */
export function resolveOpenGroupNames(
  kv: Pick<KvStore, "get">,
  lookupContextOpenGroupName: (ocId: string) => string,
  ocId: string,
): string[] {
  const out: string[] = [];
  const syncName = realConvName(lookupContextOpenGroupName(ocId));
  if (syncName) out.push(syncName);
  const cached = readCachedOpenGroup(kv, ocId);
  if (cached?.name && !out.includes(cached.name)) out.push(cached.name);
  return out;
}

const WATCH_INTERVAL_MS = 3_000;
const LAST_MSG_PERSIST_INTERVAL_MS = 30_000;
const MAX_SEEN_TRIGGER_IDS = 1_000;
const MAX_SENT_REPLY_IDS = 500;
const PENDING_REPLY_TTL_MS = 60_000;
/** 个人 Web 非话题主窗口单次拉取背景条数上限（避免 thread_context_limit 默认 30 放大主窗口上下文） */
const MAIN_WINDOW_CONTEXT_LIMIT = 12;

function normalizeReplyFingerprint(text: string, mentions?: readonly GatewayMentionInput[]): string {
  const body = text.replace(/\r\n/g, "\n").trim();
  if (!mentions || mentions.length === 0) return body;
  const prefix = mentions
    .map((m) => m.name.trim().replace(/^@+/, "").trim())
    .filter(Boolean)
    .map((n) => `@${n} `)
    .join("");
  return `${prefix}${body}`;
}
/** 超过该时效的历史重放消息不再自动触发个人 Web Agent 回复，避免停机或重置游标时误回旧消息 */

export interface PersonalWebStatus {
  enabled: boolean;
  logged_in: boolean;
  state: GatewayListenerState;
  owner_id: string;
  owner_name: string;
  last_message_at: number | null;
  last_error: string;
}

/** 个人 Web 单轮对话最多下载给模型的图片数量与总字节上限 */
export const MAX_PW_IMAGES_PER_TURN = 4;
export const MAX_PW_IMAGES_TOTAL_BYTES = 16 * 1024 * 1024;
const PW_IMAGE_DOWNLOAD_TIMEOUT_MS = 15_000;
const SHA256_HEX_RE = /^[0-9a-f]{64}$/i;

export type PersonalWebImageSource = "trigger" | "quoted" | "context";

export interface PersonalWebImageRef {
  chatId: string;
  messageId: string;
  resourceKey: string;
  source: PersonalWebImageSource;
  name?: string;
  actorName?: string;
  timeLabel?: string;
}

export interface DownloadedPersonalWebImage {
  path: string;
  mime: string;
  size: number;
  source: PersonalWebImageSource;
  chatId: string;
  messageId: string;
  resourceKey: string;
  actorName?: string;
  timeLabel?: string;
}

function detectImageFormat(buf: Buffer): { ext: string; mime: string } | undefined {
  if (
    buf.length >= 8 &&
    buf[0] === 0x89 &&
    buf[1] === 0x50 &&
    buf[2] === 0x4e &&
    buf[3] === 0x47 &&
    buf[4] === 0x0d &&
    buf[5] === 0x0a &&
    buf[6] === 0x1a &&
    buf[7] === 0x0a
  ) {
    return { ext: "png", mime: "image/png" };
  }
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    return { ext: "jpg", mime: "image/jpeg" };
  }
  if (buf.length >= 6) {
    const hdr = buf.subarray(0, 6).toString("ascii");
    if (hdr === "GIF87a" || hdr === "GIF89a") {
      return { ext: "gif", mime: "image/gif" };
    }
  }
  if (
    buf.length >= 12 &&
    buf.subarray(0, 4).toString("ascii") === "RIFF" &&
    buf.subarray(8, 12).toString("ascii") === "WEBP"
  ) {
    return { ext: "webp", mime: "image/webp" };
  }
  return undefined;
}

export interface PersonalWebAgentTrigger {
  trigger_kind: PersonalWebAgentTriggerKind;
  /** 去掉 @本人（以及可选 /pa 前缀）后的指令或提问正文，或主人直接发送的全局角色命令 */
  prompt: string;
  raw_text: string;
  conv: string;
  conv_name: string;
  conversation_kind: "dm" | "group";
  chat_id: string;
  message_id: string;
  root_id: string;
  actor_id: string;
  actor_name: string;
  is_me: boolean;
  anchor: GatewayAnchor;
  /** 触发消息自身附带的原生资源（如富文本内嵌图片），用于按需下载传给模型 */
  resources?: GatewayResource[];
  /** 网关是否核验过会话名（false 表示群名未解析：跨进程宿主按名称规则复核时须 fail-closed） */
  chat_name_resolved?: boolean;
}

/** readRecentContext 背景参与方摘要（不含消息正文），供跨进程宿主二次复核排除/静音。 */
export interface PersonalWebContextParticipants {
  chats: Array<{ chatId: string; name: string; unresolved: boolean; kind: string }>;
  dmPeers: Array<{ chatId: string; actorId: string }>;
  anyUnresolvedName: boolean;
  liveChatName: string;
  resolvedConvName: string;
}

export interface LocalGatewayDenyResolvers {
  /** 原生数字 chat_id → 已学到的开放平台 oc_* ID */
  resolveOpenId?: (nativeId: string) => string;
  /** 开放平台 oc_* 群 ID → 真实群名称列表（融合宿主历史映射与 lark-cli 缓存） */
  resolveOpenGroupNames?: (ocId: string) => string[];
}

/**
 * 评估客户端本地 `gateway.deny_chats` 规则（fail-closed 拦截）：
 *   - 精确 ID（原生 ID / `pw_chat:<id>` / 经别名展开的 `oc_*`）命中即拒；
 *   - `oc_*` 规则支持按已解析群名精确匹配；若为个人 Web 原生会话（`convIds` 无 `oc_*`）且该 `oc_*` 尚未解析出群名，
 *     按 fail-closed 保守拒绝，绝不放任 `oc_*` 规则失效；
 *   - 群名关键字子串或规范化私聊对端名一致即拒；
 *   - 会话名未解析（`chatNameResolved === false` 且规范化真实群名为空）且存在按名称规则（含已解析群名的 `oc_*`）时 fail-closed 返回 true。
 */
export function evaluateLocalGatewayDenyChats(
  denyChats: readonly string[],
  convIds: readonly string[],
  convName: string,
  chatNameResolved: boolean,
  resolvers?: LocalGatewayDenyResolvers,
): boolean {
  const idSet = new Set<string>();
  for (const raw of convIds) {
    const c = raw.trim();
    if (!c) continue;
    idSet.add(c);
    const native = c.startsWith("pw_chat:") ? c.slice("pw_chat:".length) : c;
    if (c.startsWith("pw_chat:")) idSet.add(native);
    else if (/^\d+$/.test(c)) idSet.add(`pw_chat:${c}`);
    if (native && !native.startsWith("oc_")) {
      const openId = resolvers?.resolveOpenId?.(native)?.trim();
      if (openId) idSet.add(openId);
    }
  }
  const hasOpenId = [...idSet].some((id) => id.startsWith("oc_"));
  const trimmedName = convName.trim();
  const normName = realConvName(trimmedName);
  let hasNameRule = false;
  for (const raw of denyChats) {
    const r = raw.trim();
    if (!r) continue;
    if (idSet.has(r)) return true;
    if (r.startsWith("oc_")) {
      const ocNames = (resolvers?.resolveOpenGroupNames?.(r) ?? []).map((n) => realConvName(n)).filter(Boolean);
      if (ocNames.length) {
        hasNameRule = true;
        if (trimmedName && ocNames.some((ocName) => trimmedName === ocName || (normName && normName === ocName))) return true;
      } else if (!hasOpenId) {
        // 个人 Web 原生会话无法确认自身对应的 oc_ ID，且规则 oc_ 尚未解析出群名：fail-closed 拒绝
        return true;
      }
      continue;
    }
    const isIdOnly = r.startsWith("pw_chat:") || /^\d+$/.test(r);
    if (!isIdOnly) hasNameRule = true;
    if (trimmedName) {
      if (trimmedName.includes(r)) return true;
      const normR = realConvName(r);
      if (normR && normName && normName === normR) return true;
    }
  }
  if (!chatNameResolved && !normName && hasNameRule) return true;
  return false;
}

interface PersistedState {
  state: GatewayListenerState;
  logged_in: boolean;
  owner_id: string;
  owner_name: string;
  since: number;
  last_message_at: number | null;
  last_error: string;
}

/** `message` 订阅事件载荷（字段命名对齐 lark-cli 事件紧凑格式）。 */
export interface PersonalWebObservedMessage {
  message_id: string;
  chat_id: string;
  chat_name: string;
  chat_name_resolved: boolean;
  conversation_kind: string;
  sender: { id: string; name: string; is_me: boolean; sender_type: number };
  text: string;
  root_id: string;
  parent_id: string;
  thread_id: string;
  create_time_ms: number;
  mentions: GatewayMessagePayload["mentions"];
  resources: GatewayMessagePayload["resources"];
}

export interface PersonalWebBridgeHooks {
  onAgentTrigger?: (t: PersonalWebAgentTrigger) => void;
  /** 个人 Web Agent 策略（触发识别 / 代答回流识别 / 触发时效）；缺省使用 agent-policy.ts 的默认约定。 */
  agentPolicy?: PersonalWebAgentPolicy;
  onNeedsLogin: (reason: string) => void;
  /** 网关推送消息撤回/删除事件（宿主据此清理按话题根绑定的会话） */
  onMessageDeleted?: (ev: { chatId: string; messageId: string }) => void | Promise<void>;
  /** 收到命中排除/静音规则的会话消息（宿主据此退役该会话） */
  onChatDenied?: (ev: { chatId: string }) => void | Promise<void>;
  /** 告警通知钩子（如 oc_ 排除群名无法解析导致 fail-closed 暂停代答） */
  onAlert?: (ev: { key: string; markdown: string; dedupe?: string }) => void;
  /** 私聊中观测到对端发言（供跨进程宿主按自身别名表记录私聊会话名） */
  onPeerSeen?: (ev: { chatId: string; actorId: string; actorName: string }) => void;
  /** 观测到会话真实名称（供跨进程宿主记录会话别名，用于按群名的排除/静音规则） */
  onChatSeen?: (ev: { chatId: string; name: string; chatType?: "group" | "p2p" | "bot" | "other" }) => void;
  /** 每条通过排除规则核对的入站/出站消息（`feishu-cli event consume --event-types message` 订阅；未设置时不产生开销） */
  onMessage?: (m: PersonalWebObservedMessage) => void;
  /** 仅测试注入：替换默认按 config 构造的网关客户端 */
  gatewayClient?: FeishuGatewayClient;
  watchIntervalMs?: number;
  streamIdleTimeoutMs?: number;
  /** 仅测试注入：时钟源 */
  now?: () => number;
}

export const GATEWAY_ENV_FILENAME = "gateway.env";
const MAX_GATEWAY_ENV_BYTES = 64 * 1024;

export type GatewayTokenSource = "env" | "credential" | "env_file" | "none";
export type GatewayEnvUnsafeKind = "file_type" | "owner" | "mode";

export interface GatewayEnvFileReadResult {
  status: "ok" | "missing" | "unsafe" | "error";
  file: string;
  values: Record<string, string>;
  unsafeKind?: GatewayEnvUnsafeKind;
  error?: string;
}

export interface ResolvedGatewayClientConfig {
  socketPath?: string;
  baseUrl?: string;
  readToken: string;
  replyToken: string;
  readTokenSource: GatewayTokenSource;
  replyTokenSource: GatewayTokenSource;
  envFilePath?: string;
  envFileError?: string;
  envFileUnsafeKind?: GatewayEnvUnsafeKind;
  endpointLabel: string;
}

export function gatewayEnvFilePath(dataDir: string): string {
  return path.join(path.resolve(dataDir), GATEWAY_ENV_FILENAME);
}

export function formatTokenSourceLabel(src: GatewayTokenSource): string {
  switch (src) {
    case "env":
      return "环境变量";
    case "credential":
      return "systemd 凭据";
    case "env_file":
      return "gateway.env";
    case "none":
      return "未配置";
  }
}

/** 解析受限的 KEY=VALUE 凭据文件文本（支持 # 注释、可选 export 前缀、单双引号）。 */
export function parseGatewayEnvText(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const rawLine of text.split(/\r?\n/)) {
    const trimmed = rawLine.trim();
    if (!trimmed || trimmed.startsWith("#")) continue;
    const body = trimmed.startsWith("export ") ? trimmed.slice("export ".length).trim() : trimmed;
    const eq = body.indexOf("=");
    if (eq <= 0) continue;
    const key = body.slice(0, eq).trim();
    if (!ENV_NAME_RE.test(key)) continue;
    const rawVal = body.slice(eq + 1).trim();
    let val = rawVal;
    if (rawVal.length >= 2 && rawVal.startsWith("'") && rawVal.endsWith("'")) {
      val = rawVal.slice(1, -1);
    } else if (rawVal.length >= 2 && rawVal.startsWith('"') && rawVal.endsWith('"')) {
      val = rawVal.slice(1, -1).replace(/\\(["\\$`])/g, "$1");
    }
    if (!val || /[\r\n\0]/.test(val)) continue;
    out[key] = val;
  }
  return out;
}

function formatEnvValue(val: string): string {
  if (/[\r\n\0]/.test(val)) {
    throw new Error("令牌值包含非法控制字符（换行或空字节）");
  }
  if (!val.includes("'")) return `'${val}'`;
  const escaped = val.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\$/g, "\\$").replace(/`/g, "\\`");
  return `"${escaped}"`;
}

/**
 * 读取 `<data_dir>/gateway.env` 受限凭据文件（单 fd 打开后 `fstatSync` 校验，消除 TOCTOU）。
 */
export function readGatewayEnvFile(dataDir: string): GatewayEnvFileReadResult {
  const file = gatewayEnvFilePath(dataDir);
  const openFlags = fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0) | (fs.constants.O_NONBLOCK ?? 0);
  let fd: number;
  try {
    fd = fs.openSync(file, openFlags);
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT") {
      return { status: "missing", file, values: {} };
    }
    if (code === "ELOOP" || code === "EISDIR") {
      return {
        status: "unsafe",
        file,
        values: {},
        unsafeKind: "file_type",
        error: `${file} 必须是普通文件（拒绝符号链接或目录）`,
      };
    }
    return { status: "error", file, values: {}, error: `无法访问 ${file}：${errMsg(e)}` };
  }
  try {
    const st = fs.fstatSync(fd);
    if (!st.isFile()) {
      return {
        status: "unsafe",
        file,
        values: {},
        unsafeKind: "file_type",
        error: `${file} 必须是普通文件（拒绝符号链接、目录或特殊文件）`,
      };
    }
    if (st.size > MAX_GATEWAY_ENV_BYTES) {
      return { status: "error", file, values: {}, error: `${file} 体积超过上限（${MAX_GATEWAY_ENV_BYTES} 字节），已拒绝加载` };
    }
    if (process.platform !== "win32") {
      if (typeof process.getuid === "function" && st.uid !== process.getuid()) {
        return {
          status: "unsafe",
          file,
          values: {},
          unsafeKind: "owner",
          error: `${file} 属主与当前运行用户不一致，拒绝加载`,
        };
      }
      const perm = st.mode & 0o777;
      if ((perm & 0o077) !== 0) {
        return {
          status: "unsafe",
          file,
          values: {},
          unsafeKind: "mode",
          error: `${file} 权限过于宽松（当前 ${perm.toString(8).padStart(4, "0")}，必须为 0600），已拒绝加载`,
        };
      }
    }
    const raw = fs.readFileSync(fd, "utf8");
    return { status: "ok", file, values: parseGatewayEnvText(raw) };
  } catch (e) {
    return { status: "error", file, values: {}, error: `读取 ${file} 失败：${errMsg(e)}` };
  } finally {
    try {
      fs.closeSync(fd);
    } catch {
      // ignore
    }
  }
}

/** 原子写入 `0600` 权限的 `<data_dir>/gateway.env`（`O_EXCL | O_NOFOLLOW` + 随机临时名 + `fchmodSync`，零宽松权限窗口）。 */
export function writeGatewayEnvFile(dataDir: string, entries: Record<string, string>): string {
  const dir = path.resolve(dataDir);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const file = gatewayEnvFilePath(dir);
  try {
    const existing = fs.lstatSync(file);
    if (existing.isSymbolicLink()) throw new Error(`${file} 是符号链接，拒绝覆盖写入`);
    if (!existing.isFile()) throw new Error(`${file} 不是普通文件，拒绝覆盖写入`);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  }

  const lines = ["# feishu-cli 个人 Web 网关凭据文件（由 feishu-cli setup 维护，权限固定 0600，请勿提交到版本库）"];
  for (const [key, rawVal] of Object.entries(entries)) {
    const k = key.trim();
    const v = rawVal.trim();
    if (!ENV_NAME_RE.test(k)) throw new Error(`无效的环境变量名：${key}`);
    if (!v) throw new Error(`环境变量 ${k} 的值不能为空`);
    lines.push(`${k}=${formatEnvValue(v)}`);
  }
  const content = lines.join("\n") + "\n";
  const rand = crypto.randomBytes(6).toString("hex");
  const tmp = path.join(dir, `.${GATEWAY_ENV_FILENAME}.${process.pid}.${Date.now()}.${rand}.tmp`);
  const createFlags = fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL | (fs.constants.O_NOFOLLOW ?? 0);
  let fd: number | undefined;
  try {
    fd = fs.openSync(tmp, createFlags, 0o600);
    fs.fchmodSync(fd, 0o600);
    fs.writeFileSync(fd, content, "utf8");
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, file);
  } catch (e) {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        // ignore
      }
    }
    fs.rmSync(tmp, { force: true });
    throw e;
  }
  return file;
}

function readSystemdCredential(names: string[], env: NodeJS.ProcessEnv = process.env): string {
  const dir = env.CREDENTIALS_DIRECTORY?.trim();
  if (!dir) return "";
  for (const name of names) {
    try {
      const v = fs.readFileSync(path.join(dir, name), "utf8").trim();
      if (v) return v;
    } catch {
      // absent
    }
  }
  return "";
}

/**
 * 从配置指定的环境变量、systemd LoadCredential 或 `<data_dir>/gateway.env`（0600）解析网关地址与读写分离双令牌。
 * 优先级：显式环境变量 > systemd LoadCredential > `<data_dir>/gateway.env`。
 */
export function resolveGatewayClientConfig(
  gwCfg: GatewayBridgeConfig,
  env: NodeJS.ProcessEnv = process.env,
  opts: { dataDir?: string } = {},
): ResolvedGatewayClientConfig {
  const socketRaw = gwCfg.gateway_socket.trim();
  const urlRaw = gwCfg.gateway_url.trim();
  const socketPath = socketRaw ? path.resolve(expandHome(socketRaw, env)) : undefined;
  const baseUrl = urlRaw || undefined;
  const readEnvName = gwCfg.read_token_env.trim();
  const replyEnvName = gwCfg.reply_token_env.trim();

  const envFile = opts.dataDir ? readGatewayEnvFile(opts.dataDir) : undefined;
  const envFilePath = envFile?.file;
  const envFileError = envFile && (envFile.status === "unsafe" || envFile.status === "error") ? envFile.error : undefined;
  const envFileUnsafeKind = envFile?.status === "unsafe" ? envFile.unsafeKind : undefined;

  const pickToken = (envName: string, credNames: string[]): { value: string; source: GatewayTokenSource } => {
    const fromEnv = envName ? env[envName]?.trim() : "";
    if (fromEnv) return { value: fromEnv, source: "env" };
    const fromCred = readSystemdCredential(credNames, env);
    if (fromCred) return { value: fromCred, source: "credential" };
    const fromFile = envName && envFile?.status === "ok" ? envFile.values[envName]?.trim() : "";
    if (fromFile) return { value: fromFile, source: "env_file" };
    return { value: "", source: "none" };
  };

  const read = pickToken(readEnvName, ["feishu-gw-read-token", "read-token"]);
  const reply = pickToken(replyEnvName, ["feishu-gw-reply-token", "reply-token"]);

  const endpointLabel = socketPath ? `unix://${socketPath}` : (baseUrl ?? "(未配置)");
  return {
    socketPath,
    baseUrl,
    readToken: read.value,
    replyToken: reply.value,
    readTokenSource: read.source,
    replyTokenSource: reply.source,
    envFilePath,
    envFileError,
    envFileUnsafeKind,
    endpointLabel,
  };
}

export function createGatewayClientForConfig(
  gwCfg: GatewayBridgeConfig,
  env: NodeJS.ProcessEnv = process.env,
  opts: { dataDir?: string } = {},
): FeishuGatewayClient {
  const resolved = resolveGatewayClientConfig(gwCfg, env, opts);
  if (resolved.readToken && resolved.replyToken && resolved.readToken === resolved.replyToken) {
    throw new Error("安全约束违规：read_token 与 reply_token 的值不能相同，请为读写配置不同令牌");
  }
  return new FeishuGatewayClient({
    socketPath: resolved.socketPath,
    baseUrl: resolved.baseUrl,
    readToken: resolved.readToken,
    replyToken: resolved.replyToken,
  });
}

/** 核验网关上报的个人账号与当前工作区的绑定关系，防止指向错误网关实例导致跨账号混库。 */
export function verifyGatewayOwnerForWorkspace(kv: KvStore, ownerId: string): void {
  const id = ownerId.trim();
  if (!id) return;
  const bound = (kv.get(BOUND_OWNER_KV_KEY) ?? "").trim();
  if (bound && bound !== id) {
    throw new Error(`当前工作区已绑定个人 Web 账号 ${bound}，与网关当前账号 ${id} 不一致，拒绝混入消息（如确需切换账号，请先执行 feishu-cli unbind）`);
  }
}

/** 解除当前工作区与个人 Web 账号的绑定，并清空本地网关游标、db_epoch、状态与别名缓存。 */
export function unbindPersonalWebAccount(kv: KvStore, onUnbound?: () => void): { previousOwnerId: string } {
  const previousOwnerId = (kv.get(BOUND_OWNER_KV_KEY) ?? "").trim();
  const keys = [
    BOUND_OWNER_KV_KEY,
    CURSOR_KV_KEY,
    EPOCH_KV_KEY,
    STATE_KV_KEY,
    SENT_REPLY_IDS_KV_KEY,
  ];
  kv.tx(() => {
    for (const k of keys) kv.delete(k);
    kv.deletePrefix("pw.alias.");
    kv.deletePrefix(REPLY_STARTED_PREFIX);
    kv.deletePrefix(MSG_STARTED_PREFIX);
    kv.deletePrefix(MEDIA_STARTED_PREFIX);
  });
  onUnbound?.();
  return { previousOwnerId };
}

export interface PersonalWebCheckResult {
  status: "ok" | "warn" | "fail" | "skip";
  detail: string;
  fix: string;
}

export interface PersonalWebInspection {
  personalWeb: PersonalWebCheckResult;
  boundary: PersonalWebCheckResult;
  resolved?: ResolvedGatewayClientConfig;
}

const backtick = (s: string) => "`" + s + "`";

function formatEnvFileFixHint(resolved: ResolvedGatewayClientConfig, envFileLabel: string): string {
  if (!resolved.envFileError) return "";
  if (resolved.envFileUnsafeKind === "mode") {
    return `执行 ${backtick(`chmod 600 ${envFileLabel}`)} 修复权限`;
  }
  if (resolved.envFileUnsafeKind === "file_type") {
    return `移除异常的符号链接/非普通文件 ${backtick(envFileLabel)} 后重新运行 ${backtick("feishu-cli setup")}`;
  }
  if (resolved.envFileUnsafeKind === "owner") {
    return `核对 ${backtick(envFileLabel)} 文件属主或删除后重新运行 ${backtick("feishu-cli setup")}`;
  }
  return `检查或重新生成 ${backtick(envFileLabel)}`;
}

/** 检查 `gateway.deny_chats` 中的 `oc_*` 开放平台群规则是否均可解析群名，避免静默 fail-closed 拦截。 */
export async function inspectPersonalWebDenyChats(
  host: PersonalWebHost,
  opts: { timeoutMs?: number } = {},
): Promise<PersonalWebCheckResult> {
  const cfg = host.getConfig();
  const gwCfg = cfg.gateway;
  if (!cfg.deliveryEnabled || !gwCfg.enabled) {
    return { status: "skip", detail: "个人 Web 通道未启用", fix: "" };
  }
  const ocRules = [...new Set(gwCfg.deny_chats.map((r) => r.trim()).filter((r) => r.startsWith("oc_")))];
  if (!ocRules.length) {
    return { status: "skip", detail: "未配置 oc_ 形式的排除群规则", fix: "" };
  }
  const timeoutMs = opts.timeoutMs ?? 3_000;
  const unresolved: string[] = [];
  for (const ocId of ocRules) {
    const known = resolveOpenGroupNames(host.kv, (id) => host.sync?.lookupConvAlias("open_group_name", id) ?? "", ocId);
    if (known.length) continue;
    const live = host.getChatName ? realConvName(await host.getChatName(ocId, { timeoutMs }).catch(() => "")) : "";
    if (live) {
      host.kv.set(`${ALIAS_OPEN_GROUP_PREFIX}${ocId}`, JSON.stringify({ name: live, at: Date.now() }));
      continue;
    }
    unresolved.push(ocId);
  }
  if (unresolved.length) {
    return {
      status: "warn",
      detail: `${backtick("gateway.deny_chats")} 中有 ${unresolved.length} 条 ${backtick("oc_")} 规则无法解析群名（${unresolved.join("、")}），当前已按 fail-closed 拦截个人 Web 操作`,
      fix: `核对群 ID 是否拼写正确、确认本人或机器人仍在群内且 ${backtick("lark-cli")} 具备 ${backtick("im chats get")} 权限，或改用群名称关键字写入 ${backtick("gateway.deny_chats")}`,
    };
  }
  return { status: "ok", detail: `已解析全部 ${ocRules.length} 条 oc_ 排除群规则`, fix: "" };
}

/** 个人 Web 令牌隔离边界同步检查（独立于网络探测，供 `doctor` 与 `inspectPersonalWebGateway` 共用）。 */
export function inspectPersonalWebBoundary(
  host: Pick<PersonalWebHost, "getConfig">,
  env: NodeJS.ProcessEnv = process.env,
  preResolved?: ResolvedGatewayClientConfig,
): PersonalWebCheckResult {
  const cfg = host.getConfig();
  const gwCfg = cfg.gateway;
  if (!cfg.deliveryEnabled || !gwCfg.enabled) {
    return { status: "skip", detail: "个人 Web 通道未启用", fix: "" };
  }
  const resolved = preResolved ?? resolveGatewayClientConfig(gwCfg, env, { dataDir: cfg.dataDir });
  const replyEnv = gwCfg.reply_token_env.trim() || "FEISHU_GW_REPLY_TOKEN";
  const envFileLabel = resolved.envFilePath ?? gatewayEnvFilePath(cfg.dataDir);
  if (gwCfg.send_replies) {
    return {
      status: "warn",
      detail: `已开启 gateway.send_replies：与客户端同 OS 用户运行的不可信子进程可从 /proc/<pid>/environ、$CREDENTIALS_DIRECTORY 或 ${GATEWAY_ENV_FILENAME} 读取 reply_token，在网关 allow_reply=true 时能以本人身份回复消息`,
      fix: `如不需要经个人 Web 自动发送回复，运行 ${backtick("feishu-cli setup --no-reply")}（或将 ${backtick("gateway.send_replies")} 设为 false 并移除 ${backtick(replyEnv)}）；如需保留，请将不可信子进程隔离在独立 OS 用户或容器中运行`,
    };
  }
  if (resolved.replyToken) {
    return {
      status: "warn",
      detail: `gateway.send_replies 已关闭，但客户端仍存在 reply_token（${replyEnv}，来源：${formatTokenSourceLabel(resolved.replyTokenSource)}）：同 OS 用户的不可信子进程仍可读取该令牌并在网关 allow_reply=true 时直接调用回复接口`,
      fix:
        resolved.replyTokenSource === "env_file"
          ? `运行 ${backtick("feishu-cli setup --no-reply")} 从 ${backtick(envFileLabel)} 中清理 ${backtick(replyEnv)}，仅保留只读令牌`
          : `从客户端运行环境或 systemd LoadCredential 中移除 ${backtick(replyEnv)}（reply-token），仅保留只读令牌`,
    };
  }
  return {
    status: "ok",
    detail: "个人 Web 回复已关闭且未向客户端暴露 reply_token（仅使用只读通道；如需对 read_token 做强隔离，仍建议以独立 OS 用户或容器运行隔离进程）",
    fix: "",
  };
}

/**
 * 个人 Web 独立网关只读检测。
 */
export async function inspectPersonalWebGateway(
  host: PersonalWebHost,
  opts: { env?: NodeJS.ProcessEnv; timeoutMs?: number } = {},
): Promise<PersonalWebInspection> {
  const cfg = host.getConfig();
  const env = opts.env ?? process.env;
  const timeoutMs = opts.timeoutMs ?? 3_000;
  const gwCfg = cfg.gateway;

  if (!cfg.deliveryEnabled || !gwCfg.enabled) {
    return {
      personalWeb: {
        status: "skip",
        detail: "未启用",
        fix: `如需接入个人 Web 网关，请先以独立进程/用户部署 ${backtick("feishu-cli gateway")}（${backtick("feishu-cli gateway init")} + ${backtick("login")} + ${backtick("run")}），再运行 ${backtick("feishu-cli setup")} 自动接入，或手动在客户端配置中设置 ${backtick("gateway.gateway_socket")}（或 ${backtick("gateway_url")}）并将 ${backtick("enabled")} 设为 true`,
      },
      boundary: inspectPersonalWebBoundary(host, env),
    };
  }

  const resolved = resolveGatewayClientConfig(gwCfg, env, { dataDir: cfg.dataDir });
  const readEnvRaw = gwCfg.read_token_env.trim();
  const replyEnvRaw = gwCfg.reply_token_env.trim();
  const readEnv = readEnvRaw || "FEISHU_GW_READ_TOKEN";
  const replyEnv = replyEnvRaw || "FEISHU_GW_REPLY_TOKEN";
  const envFileLabel = resolved.envFilePath ?? gatewayEnvFilePath(cfg.dataDir);
  const boundary = inspectPersonalWebBoundary(host, env, resolved);

  if (!resolved.socketPath && !resolved.baseUrl) {
    return {
      personalWeb: {
        status: "fail",
        detail: "已启用个人 Web 通道但未配置网关地址",
        fix: `运行 ${backtick("feishu-cli setup")} 自动写入，或在客户端配置中配置 ${backtick("gateway.gateway_socket")} 或回环 ${backtick("gateway_url")}`,
      },
      boundary,
      resolved,
    };
  }

  if (!resolved.readToken) {
    const fileWarn = resolved.envFileError ? `；且 ${resolved.envFileError}` : "";
    const fileHint = formatEnvFileFixHint(resolved, envFileLabel);
    const prefixHint = fileHint ? `${fileHint}；或` : "";
    const envNameDesc = readEnvRaw
      ? `环境变量 ${readEnv}、systemd 凭据与 ${GATEWAY_ENV_FILENAME} 均未提供有效令牌`
      : `客户端配置中 read_token_env 为空且 systemd 凭据未提供只读令牌`;
    return {
      personalWeb: {
        status: "fail",
        detail: `缺少网关只读令牌（${envNameDesc}${fileWarn}）`,
        fix: `${prefixHint}单机部署运行 ${backtick("feishu-cli setup")} 自动配置并同步只读令牌到 ${backtick(envFileLabel)}（或运行 ${backtick("feishu-cli gateway tokens")} 获取 read_token）；systemd ${backtick("LoadCredential")} 部署请查看 ${backtick("/etc/feishu-gateway/secrets/read-token")} 并在运行客户端前导出环境变量 ${backtick(readEnv)}`,
      },
      boundary,
      resolved,
    };
  }

  if (resolved.replyToken && resolved.readToken === resolved.replyToken) {
    return {
      personalWeb: {
        status: "fail",
        detail: "安全约束违规：read_token 与 reply_token 相同",
        fix: `为 ${backtick(readEnv)} 与 ${backtick(replyEnv)} 配置各自独立的令牌`,
      },
      boundary,
      resolved,
    };
  }

  if (gwCfg.send_replies && !resolved.replyToken) {
    const fileWarn = resolved.envFileError ? `；且 ${resolved.envFileError}` : "";
    const fileHint = formatEnvFileFixHint(resolved, envFileLabel);
    const prefixHint = fileHint ? `${fileHint}；或` : "";
    const replyNameDesc = replyEnvRaw
      ? `${replyEnv} 未在环境变量、systemd 凭据或 ${GATEWAY_ENV_FILENAME} 中配置`
      : `客户端配置中 reply_token_env 为空且 systemd 凭据未提供回复令牌`;
    return {
      personalWeb: {
        status: "fail",
        detail: `已开启 send_replies 但缺少回复令牌（${replyNameDesc}${fileWarn}）`,
        fix: `${prefixHint}运行 ${backtick("feishu-cli setup --with-reply")} 同步回复令牌，或在运行客户端前导出 ${backtick(replyEnv)}（文件模式来自 ${backtick("feishu-cli gateway tokens")}，systemd 部署见 ${backtick("/etc/feishu-gateway/secrets/reply-token")}），或关闭 ${backtick("gateway.send_replies")}`,
      },
      boundary,
      resolved,
    };
  }

  let client: FeishuGatewayClient;
  try {
    client = createGatewayClientForConfig(gwCfg, env, { dataDir: cfg.dataDir });
  } catch (e) {
    return {
      personalWeb: {
        status: "fail",
        detail: `个人 Web 网关配置无效：${errMsg(e)}`,
        fix: `检查客户端配置中的 ${backtick("gateway")} 地址与令牌配置`,
      },
      boundary,
      resolved,
    };
  }

  const tokenSourceDesc = `令牌来源：${formatTokenSourceLabel(resolved.readTokenSource)}`;
  try {
    const st = await client.status({ timeoutMs });
    const compat = checkGatewayProtocolCompat(st);
    if (!compat.ok) {
      return {
        personalWeb: { status: "fail", detail: compat.reason, fix: "将 feishu-cli 网关与客户端升级到同一版本" },
        boundary,
        resolved,
      };
    }
    if (st.owner_id) {
      try {
        verifyGatewayOwnerForWorkspace(host.kv, st.owner_id);
      } catch (e) {
        return {
          personalWeb: {
            status: "fail",
            detail: errMsg(e),
            fix: `确认 ${resolved.endpointLabel} 指向正确的网关实例；如网关已通过 ${backtick("--force-switch-account")} 切换账号，请运行 ${backtick("feishu-cli unbind")} 解除当前工作区旧绑定`,
          },
          boundary,
          resolved,
        };
      }
    }
    if (st.credential_status === "missing_key") {
      return {
        personalWeb: {
          status: "fail",
          detail: `网关缺少凭据解密密钥（${resolved.endpointLabel}${st.last_error ? `：${st.last_error}` : ""}）`,
          fix: `在网关侧运行 ${backtick("feishu-cli gateway init")} 生成 0600 密钥文件，或配置 ${backtick("FEISHU_GW_KEY")} / systemd ${backtick("LoadCredential=feishu-gw-key:...")} 并重启网关`,
        },
        boundary,
        resolved,
      };
    }
    if (st.credential_status === "plaintext_rejected" || st.credential_status === "invalid") {
      return {
        personalWeb: {
          status: "fail",
          detail: `网关凭据异常（${st.credential_status}）：${st.last_error || "解密失败"}`,
          fix: `在网关侧核对加密密钥（${backtick("gw.key")} / ${backtick("FEISHU_GW_KEY")} / ${backtick("LoadCredential")}）或重新运行 ${backtick("feishu-cli gateway login")}`,
        },
        boundary,
        resolved,
      };
    }
    if (!st.logged_in || st.state === "needs_login") {
      return {
        personalWeb: {
          status: "warn",
          detail: `网关在线但尚未登录或会话已失效（${st.last_error || st.credential_status}）`,
          fix: `在网关侧运行 ${backtick("feishu-cli gateway login")} 使用本人飞书 App 扫码登录`,
        },
        boundary,
        resolved,
      };
    }
    if (gwCfg.agent_trigger && !gwCfg.send_replies) {
      return {
        personalWeb: {
          status: "warn",
          detail: `网关已连接（${st.owner_name || st.owner_id}，${st.state}），已开启个人会话触发 Agent（agent_trigger），但未开启 send_replies，触发后的回复无法发回原会话`,
          fix: `运行 ${backtick("feishu-cli setup --with-reply")} 开启 ${backtick("send_replies")} 并同步回复令牌，同时在网关 ${backtick("gateway.yaml")} 中显式设置 ${backtick("allow_reply: true")} 并重启网关`,
        },
        boundary,
        resolved,
      };
    }
    if (gwCfg.send_replies && !st.allow_reply) {
      return {
        personalWeb: {
          status: "warn",
          detail: `网关已连接（${st.owner_name || st.owner_id}，${st.state}），但网关侧 allow_reply 为 false，无法发送回复`,
          fix: `如需走个人 Web 发送回复，请在网关 ${backtick("gateway.yaml")} 中显式设置 ${backtick("allow_reply: true")} 并重启网关`,
        },
        boundary,
        resolved,
      };
    }
    if (resolved.envFileError) {
      const fixHint = formatEnvFileFixHint(resolved, envFileLabel);
      return {
        personalWeb: {
          status: "warn",
          detail: `${st.owner_name || st.owner_id}（${resolved.endpointLabel}，${tokenSourceDesc}，状态：${st.state}），但本地凭据文件异常：${resolved.envFileError}`,
          fix: `${fixHint}，或删除不需要的 ${backtick(envFileLabel)}`,
        },
        boundary,
        resolved,
      };
    }
    return {
      personalWeb: {
        status: "ok",
        detail: `${st.owner_name || st.owner_id}（${resolved.endpointLabel}，${tokenSourceDesc}，状态：${st.state}，缓存 seq ${st.latest_seq}）`,
        fix: "",
      },
      boundary,
      resolved,
    };
  } catch (e) {
    if (e instanceof GatewayHttpError && (e.statusCode === 401 || e.statusCode === 403)) {
      return {
        personalWeb: {
          status: "fail",
          detail: `网关鉴权失败（${e.code}，${tokenSourceDesc}）：${e.message}`,
          fix: `运行 ${backtick("feishu-cli setup")} 同步最新 read_token，或核对 ${backtick(readEnv)} 是否与网关当前生效的 read_token 一致（文件模式运行 ${backtick("feishu-cli gateway tokens")}，systemd ${backtick("LoadCredential")} 部署请核对 ${backtick("/etc/feishu-gateway/secrets/read-token")}）`,
        },
        boundary,
        resolved,
      };
    }
    return {
      personalWeb: {
        status: "warn",
        detail: `无法连接到个人 Web 网关 ${resolved.endpointLabel}（${tokenSourceDesc}）：${errMsg(e)}`,
        fix: `确认独立网关正在运行（${backtick("feishu-cli gateway run")}）且当前用户对 socket 有访问权限`,
      },
      boundary,
      resolved,
    };
  }
}

export class PersonalWebBridge {
  private readonly host: PersonalWebHost;
  private readonly hooks: PersonalWebBridgeHooks;
  private readonly agentPolicy: PersonalWebAgentPolicy;
  private stopCtrl: AbortController | undefined;
  private readonly seenTriggerMsgIds = new Set<string>();
  private readonly sentReplyMsgIds = new Set<string>();
  private readonly pendingReplies = new Map<string, { chatId: string; text: string; expiresAt: number }>();
  private readonly openGroupInflight = new Map<string, Promise<void>>();
  private readonly openGroupFailedAt = new Map<string, number>();
  private lastMsgPersistedAt = 0;
  private state: PersistedState;

  constructor(host: PersonalWebHost, hooks: PersonalWebBridgeHooks) {
    this.host = host;
    this.hooks = hooks;
    this.agentPolicy = hooks.agentPolicy ?? DEFAULT_PERSONAL_WEB_AGENT_POLICY;
    this.loadSentReplyIds();
    const saved = this.loadSavedState();
    this.state = saved ?? {
      state: "idle",
      logged_in: false,
      owner_id: "",
      owner_name: "",
      since: 0,
      last_message_at: null,
      last_error: "",
    };
  }

  private get kv(): KvStore {
    return this.host.kv;
  }

  private get cfg(): PersonalWebHostConfig {
    return this.host.getConfig();
  }

  private protocolCheck: { endpoint: string; at: number; reason?: string } | undefined;

  private gatewayEndpointKey(): string {
    return this.hooks.gatewayClient ? "injected" : `${this.cfg.gateway.gateway_socket}|${this.cfg.gateway.gateway_url}`;
  }

  /** 记录协议校验结果（事件流 status 帧与写前复核共用），不兼容时按去重键告警一次。 */
  private recordProtocolCheck(compat: GatewayProtocolCompat): void {
    const endpoint = this.gatewayEndpointKey();
    const now = (this.hooks.now ?? Date.now)();
    const prevReason = this.protocolCheck?.endpoint === endpoint ? this.protocolCheck.reason : undefined;
    this.protocolCheck = { endpoint, at: now, ...(compat.ok ? {} : { reason: compat.reason }) };
    if (!compat.ok && prevReason !== compat.reason) {
      const alertFn = this.hooks.onAlert ?? this.host.onAlert;
      alertFn?.({ key: "pw.protocol_incompatible", markdown: `⚠️ 个人 Web 网关协议不兼容：${compat.reason}`, dedupe: `pw-protocol-${compat.serverVersion}` });
    }
  }

  /**
   * 确认目标网关协议与本客户端兼容（缓存 PROTOCOL_CHECK_TTL_MS）；不兼容或无法确认时抛错，调用方不得继续消费事件或写入。
   */
  private async ensureGatewayProtocol(client: FeishuGatewayClient, signal?: AbortSignal): Promise<void> {
    const endpoint = this.gatewayEndpointKey();
    const now = (this.hooks.now ?? Date.now)();
    const cached = this.protocolCheck;
    if (cached && cached.endpoint === endpoint && now - cached.at < PROTOCOL_CHECK_TTL_MS && now >= cached.at) {
      if (cached.reason) throw new GatewayProtocolIncompatibleError(cached.reason);
      return;
    }
    let st: GatewayStatus;
    try {
      st = await client.status({ timeoutMs: 5_000, signal });
    } catch (err) {
      // 仅配置写令牌（无只读令牌）的调用方无法查询状态：不阻断写入（服务端仍按自身协议校验请求），其余错误照常抛出
      if (err instanceof GatewayHttpError && err.code === "missing_read_token") return;
      throw err;
    }
    const compat = checkGatewayProtocolCompat(st);
    this.recordProtocolCheck(compat);
    if (!compat.ok) throw new GatewayProtocolIncompatibleError(compat.reason);
  }

  private getClient(): FeishuGatewayClient {
    if (this.hooks.gatewayClient) return this.hooks.gatewayClient;
    return createGatewayClientForConfig(this.cfg.gateway, process.env, { dataDir: this.cfg.dataDir });
  }

  cursor(): number {
    const raw = this.kv.get(CURSOR_KV_KEY);
    const n = raw ? Number.parseInt(raw, 10) : 0;
    return Number.isFinite(n) && n >= 0 ? n : 0;
  }

  private setCursor(seq: number): void {
    if (!Number.isFinite(seq) || seq < 0) return;
    if (seq > this.cursor()) {
      this.kv.set(CURSOR_KV_KEY, String(Math.floor(seq)));
    }
  }

  private resetCursor(seq = 0): void {
    this.kv.set(CURSOR_KV_KEY, String(Math.max(0, Math.floor(seq))));
  }

  private loadSavedState(): PersistedState | undefined {
    const raw = this.kv.get(STATE_KV_KEY);
    if (!raw) return undefined;
    try {
      return JSON.parse(raw) as PersistedState;
    } catch {
      return undefined;
    }
  }

  private persistState(patch: Partial<PersistedState>): void {
    this.state = { ...this.state, ...patch };
    try {
      this.kv.set(STATE_KV_KEY, JSON.stringify(this.state));
    } catch {
      // ignore storage errors while reporting state
    }
  }

  status(): PersonalWebStatus {
    const saved = this.loadSavedState() ?? this.state;
    const enabled = this.cfg.deliveryEnabled && this.cfg.gateway.enabled;
    if (!enabled) {
      return {
        enabled: false,
        logged_in: false,
        state: "idle",
        owner_id: saved.owner_id,
        owner_name: saved.owner_name,
        last_message_at: saved.last_message_at,
        last_error: "",
      };
    }
    return {
      enabled: true,
      logged_in: saved.logged_in,
      state: saved.state,
      owner_id: saved.owner_id,
      owner_name: saved.owner_name,
      last_message_at: saved.last_message_at,
      last_error: saved.last_error,
    };
  }

  /** 启动网关 SSE 订阅循环（异步后台运行，不阻塞常驻进程启动）。 */
  start(): { stop(): void } {
    if (!this.cfg.deliveryEnabled || !this.cfg.gateway.enabled) return { stop: () => undefined };
    this.stop();
    const ctrl = new AbortController();
    this.stopCtrl = ctrl;
    void this.runSupervisor(ctrl.signal);
    return { stop: () => this.stop() };
  }

  stop(): void {
    this.stopCtrl?.abort();
    this.stopCtrl = undefined;
  }

  private async runSupervisor(signal: AbortSignal): Promise<void> {
    const watchMs = this.hooks.watchIntervalMs ?? WATCH_INTERVAL_MS;
    let reconnectDelayMs = 1_000;
    let everConnected = false;
    let notifiedNeedsLogin = false;

    const applyGatewayStatus = (st: GatewayStatus) => {
      if (st.owner_id) {
        verifyGatewayOwnerForWorkspace(this.kv, st.owner_id);
        if (!this.kv.get(BOUND_OWNER_KV_KEY)) {
          this.kv.set(BOUND_OWNER_KV_KEY, st.owner_id);
        }
      }
      if (st.state === "listening") {
        notifiedNeedsLogin = false;
        everConnected = true;
      }
      const ownerChanged = !!st.owner_id && !!this.state.owner_id && st.owner_id !== this.state.owner_id;
      this.persistState({
        state: st.state,
        logged_in: st.logged_in,
        owner_id: st.owner_id || this.state.owner_id,
        owner_name: ownerChanged ? st.owner_name : st.owner_name || this.state.owner_name,
        since: st.since || Date.now(),
        last_message_at: ownerChanged ? st.last_message_at : (st.last_message_at ?? this.state.last_message_at),
        last_error: st.state === "listening" || st.state === "stopped" ? "" : st.last_error,
      });
      if (st.state === "needs_login" && !notifiedNeedsLogin) {
        notifiedNeedsLogin = true;
        this.hooks.onNeedsLogin(st.last_error || "个人 Web 网关会话已失效，请在网关侧运行 `feishu-cli gateway login` 重新扫码");
      }
    };

    while (!signal.aborted) {
      await this.refreshOpenGroupDenyNames(signal).catch(() => undefined);
      let client: FeishuGatewayClient;
      try {
        client = this.getClient();
      } catch (err) {
        const msg = errMsg(err);
        this.persistState({ state: "needs_login", logged_in: false, since: Date.now(), last_error: msg });
        if (!notifiedNeedsLogin) {
          notifiedNeedsLogin = true;
          this.hooks.onNeedsLogin(msg);
        }
        await waitAbortable(watchMs, signal);
        continue;
      }

      if (!this.hooks.gatewayClient) {
        const resolved = resolveGatewayClientConfig(this.cfg.gateway, process.env, { dataDir: this.cfg.dataDir });
        if (!resolved.readToken) {
          const extra = resolved.envFileError ? `；${resolved.envFileError}` : "";
          const msg = `缺少网关只读令牌（请运行 feishu-cli setup，或设置环境变量 ${this.cfg.gateway.read_token_env || "FEISHU_GW_READ_TOKEN"} / systemd LoadCredential${extra}）`;
          this.persistState({ state: "needs_login", logged_in: false, since: Date.now(), last_error: msg });
          if (!notifiedNeedsLogin) {
            notifiedNeedsLogin = true;
            this.hooks.onNeedsLogin(msg);
          }
          await waitAbortable(watchMs, signal);
          continue;
        }
      }

      const streamCtrl = new AbortController();
      const onOuterAbort = () => streamCtrl.abort();
      signal.addEventListener("abort", onOuterAbort, { once: true });
      let accountMismatch = false;
      let protocolMismatch = false;
      let cursorResetReconnect = false;

      try {
        if (!everConnected) {
          this.persistState({ state: "connecting", since: Date.now(), last_error: "" });
        }
        // 先完成协议握手再订阅事件流：杜绝首帧为业务事件时在校验前触发 Agent 或推进游标
        await this.ensureGatewayProtocol(client, streamCtrl.signal);
        await client.streamEvents({
          after: this.cursor(),
          signal: streamCtrl.signal,
          idleTimeoutMs: this.hooks.streamIdleTimeoutMs,
          onStatus: (st) => {
            try {
              const compat = checkGatewayProtocolCompat(st);
              this.recordProtocolCheck(compat);
              if (!compat.ok) {
                // 协议不兼容（如网关在连接期间升级）：fail-closed 停止消费与发信，避免按错误语义解读事件或触发 Agent
                this.persistState({ state: "reconnecting", since: Date.now(), last_error: compat.reason });
                protocolMismatch = true;
                streamCtrl.abort();
                return;
              }
              applyGatewayStatus(st);
              reconnectDelayMs = 1_000;
              const savedEpoch = this.kv.get(EPOCH_KV_KEY) ?? "";
              if (st.db_epoch && savedEpoch && savedEpoch !== st.db_epoch) {
                log("warn", "网关事件库实例已变化（网关数据库被重建），重置本地游标并重新订阅", {
                  local_cursor: this.cursor(),
                  saved_epoch: savedEpoch,
                  gateway_epoch: st.db_epoch,
                });
                this.resetCursor(0);
                this.kv.set(EPOCH_KV_KEY, st.db_epoch);
                cursorResetReconnect = true;
                streamCtrl.abort();
                return;
              }
              if (st.db_epoch && !savedEpoch) this.kv.set(EPOCH_KV_KEY, st.db_epoch);
              if (this.cursor() > st.latest_seq) {
                log("warn", "检测到网关事件游标回退（网关数据库可能已重建），重置本地游标并重新订阅", {
                  local_cursor: this.cursor(),
                  gateway_latest_seq: st.latest_seq,
                });
                this.resetCursor(0);
                cursorResetReconnect = true;
                streamCtrl.abort();
              }
            } catch (err) {
              accountMismatch = true;
              const msg = errMsg(err);
              this.persistState({ state: "needs_login", logged_in: false, since: Date.now(), last_error: msg });
              if (!notifiedNeedsLogin) {
                notifiedNeedsLogin = true;
                this.hooks.onNeedsLogin(msg);
              }
              streamCtrl.abort();
            }
          },
          onGap: (gap) => {
            log("warn", "个人 Web 网关缓存已滚动淘汰或重置", {
              after: gap.after,
              min_seq: gap.min_seq,
              latest_seq: gap.latest_seq,
            });
            if (gap.after > gap.latest_seq) {
              this.resetCursor(0);
            }
          },
          onEvent: async (ev) => {
            if (ev.kind === "message" && ev.message.ownerId) {
              try {
                verifyGatewayOwnerForWorkspace(this.kv, ev.message.ownerId);
              } catch (err) {
                accountMismatch = true;
                const msg = errMsg(err);
                this.persistState({ state: "needs_login", logged_in: false, since: Date.now(), last_error: msg });
                if (!notifiedNeedsLogin) {
                  notifiedNeedsLogin = true;
                  this.hooks.onNeedsLogin(msg);
                }
                streamCtrl.abort();
                return;
              }
            }
            await this.handleGatewayEvent(ev);
            this.setCursor(ev.seq);
            reconnectDelayMs = 1_000;
          },
        });
      } catch (err) {
        if (signal.aborted) return;
        const msg = errMsg(err);
        if (err instanceof GatewayProtocolIncompatibleError) {
          this.persistState({ state: "reconnecting", since: Date.now(), last_error: msg });
          protocolMismatch = true;
        } else if (err instanceof GatewayHttpError && (err.statusCode === 401 || err.statusCode === 403)) {
          this.persistState({
            state: "needs_login",
            logged_in: false,
            since: Date.now(),
            last_error: `网关鉴权失败（${err.code}）：${msg}`,
          });
          if (!notifiedNeedsLogin) {
            notifiedNeedsLogin = true;
            this.hooks.onNeedsLogin(`个人 Web 网关鉴权失败：${msg}`);
          }
          await waitAbortable(Math.max(watchMs, 5_000), signal);
        } else {
          this.persistState({
            state: "reconnecting",
            since: Date.now(),
            last_error: `连接个人 Web 网关失败：${msg}`,
          });
          await waitAbortable(reconnectDelayMs, signal);
          reconnectDelayMs = Math.min(reconnectDelayMs * 2, 15_000);
        }
      } finally {
        signal.removeEventListener("abort", onOuterAbort);
      }

      if (cursorResetReconnect && !signal.aborted) {
        continue;
      }
      if ((accountMismatch || protocolMismatch) && !signal.aborted) {
        await waitAbortable(Math.max(watchMs, protocolMismatch ? 60_000 : 5_000), signal);
      }
    }
    this.persistState({ state: "stopped", since: Date.now(), last_error: "" });
  }

  /** 核验会话是否被排除或静音（优先经宿主 sync，未注入时回退本地 deny_chats 并对未解析群名 fail-closed）。 */
  isDeniedChat(chatId: string, chatName: string, chatNameResolved = true): boolean {
    const ids = [chatId, `pw_chat:${chatId}`];
    if (this.host.sync) return this.host.sync.isConvDenied(ids, chatName, chatNameResolved);
    return evaluateLocalGatewayDenyChats(this.cfg.gateway.deny_chats, ids, chatName, chatNameResolved, {
      resolveOpenGroupNames: (ocId) => this.resolveOpenGroupNamesFor(ocId),
    });
  }

  /** 综合传入会话名与当前已知真实会话名核验排除/静音规则（防占位名 TOCTOU 漏检）。 */
  isChatDeniedWithKnownName(chatId: string, convName = ""): boolean {
    if (this.isDeniedChat(chatId, convName, true)) return true;
    const known = this.knownChatName(chatId);
    return !!known && known !== convName && this.isDeniedChat(chatId, known, true);
  }

  private resolveOpenGroupNamesFor(ocId: string): string[] {
    return resolveOpenGroupNames(this.kv, (id) => this.host.sync?.lookupConvAlias("open_group_name", id) ?? "", ocId);
  }

  private needsOcDenyRefresh(): boolean {
    const now = (this.hooks.now ?? Date.now)();
    for (const raw of this.cfg.gateway.deny_chats) {
      const ocId = raw.trim();
      if (!ocId.startsWith("oc_")) continue;
      if (this.openGroupInflight.has(ocId)) return true;
      const cached = readCachedOpenGroup(this.kv, ocId);
      const fresh = Boolean(cached && now - cached.at < OPEN_GROUP_CACHE_TTL_MS);
      if (fresh) continue;
      const failedAt = this.openGroupFailedAt.get(ocId) ?? 0;
      if (now - failedAt >= OPEN_GROUP_FAIL_COOLDOWN_MS) return true;
    }
    return false;
  }

  /**
   * 预解析并按 TTL（10 分钟）刷新 `gateway.deny_chats` 中的 `oc_*` 群名至本地 kv（`pw.alias.open_group.*`）。
   * 按 `ocId` 合并并发请求（不绑定单一调用方的 AbortSignal），避免并发抢占冷却导致误判 fail-closed / 死信；
   * 临时失败保留上次已知群名并设 60s 退避，从未解析成功时交由 fail-closed 兜底拒绝。
   */
  async refreshOpenGroupDenyNames(signal?: AbortSignal): Promise<void> {
    const ocRules = [...new Set(this.cfg.gateway.deny_chats.map((r) => r.trim()).filter((r) => r.startsWith("oc_")))];
    if (!ocRules.length) return;
    const nowFn = this.hooks.now ?? Date.now;
    const waits: Promise<void>[] = [];
    for (const ocId of ocRules) {
      let inflight = this.openGroupInflight.get(ocId);
      if (!inflight) {
        const now = nowFn();
        const cached = readCachedOpenGroup(this.kv, ocId);
        if (cached && now - cached.at < OPEN_GROUP_CACHE_TTL_MS) continue;
        const failedAt = this.openGroupFailedAt.get(ocId) ?? 0;
        if (now - failedAt < OPEN_GROUP_FAIL_COOLDOWN_MS) continue;
        inflight = (async () => {
          const name = this.host.getChatName ? realConvName(await this.host.getChatName(ocId).catch(() => "")) : "";
          const doneAt = nowFn();
          try {
            if (name) {
              this.kv.set(`${ALIAS_OPEN_GROUP_PREFIX}${ocId}`, JSON.stringify({ name, at: doneAt }));
              this.openGroupFailedAt.delete(ocId);
            } else {
              this.openGroupFailedAt.set(ocId, doneAt);
              if (!this.resolveOpenGroupNamesFor(ocId).length) {
                log("warn", "无法解析 gateway.deny_chats 中的 oc_ 群名，已按 fail-closed 拦截个人 Web 操作", {
                  open_chat_id: ocId,
                });
                const day = new Intl.DateTimeFormat("en-CA", { timeZone: this.cfg.timezone }).format(new Date(doneAt));
                const ocHash = crypto.createHash("sha256").update(ocId).digest("hex").slice(0, 12);
                const alertFn = this.hooks.onAlert ?? this.host.onAlert;
                alertFn?.({
                  key: `pw.deny_oc_unresolved:${ocId}`,
                  markdown: `⚠️ \`gateway.deny_chats\` 中的群 ID \`${ocId}\` 无法解析群名，为防误操作敏感群当前已按 fail-closed 拦截个人 Web 通道。\n请核对群 ID 是否有效、确认账号或机器人仍在群内且 \`lark-cli\` 具备 \`im chats get\` 权限，或改用群名称关键字写入配置；可运行 \`feishu-cli status\` 查看详情。`,
                  dedupe: `pw-deny-oc:${day}:${ocHash}`,
                });
              }
            }
          } catch {
            // 停机关闭数据库时忽略脱钩后台写入，避免未捕获拒绝
          }
        })().finally(() => {
          if (this.openGroupInflight.get(ocId) === inflight) this.openGroupInflight.delete(ocId);
        });
        this.openGroupInflight.set(ocId, inflight);
      }
      waits.push(inflight);
    }
    if (!waits.length) return;
    const all = Promise.all(waits).then(() => undefined);
    if (!signal) {
      await all;
      return;
    }
    if (signal.aborted) return;
    await new Promise<void>((resolve) => {
      const onAbort = () => resolve();
      signal.addEventListener("abort", onAbort, { once: true });
      all.finally(() => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      });
    });
  }

  /** 合并本地 gateway.deny_chats 与宿主额外排除/静音规则，交给网关发送前实时二次核验。 */
  private clientDenyRules(): { rules: string[]; exactNames: string[] } {
    const rules = new Set<string>();
    const exactNames = new Set<string>();
    for (const raw of this.cfg.gateway.deny_chats) {
      const r = raw.trim();
      if (!r) continue;
      if (r.startsWith("oc_")) {
        for (const ocName of this.resolveOpenGroupNamesFor(r)) exactNames.add(ocName);
      } else {
        rules.add(r);
      }
    }
    const ctxRules = this.host.sync?.convDenyRules() ?? { rules: [], exactNames: [] };
    const extra = this.host.extraClientDeny?.() ?? { rules: [], exactNames: [] };
    for (const r of [...ctxRules.rules, ...extra.rules]) if (r.trim()) rules.add(r.trim());
    for (const n of [...ctxRules.exactNames, ...extra.exactNames]) if (n.trim()) exactNames.add(n.trim());
    return {
      rules: [...rules].filter((r) => r.length <= MAX_CLIENT_DENY_RULE_LEN).slice(0, MAX_CLIENT_DENY_RULES),
      exactNames: [...exactNames].filter((r) => r.length <= MAX_CLIENT_DENY_RULE_LEN).slice(0, MAX_CLIENT_DENY_RULES),
    };
  }

  /** 解析个人 Web 会话已知真实名称（优先实时返回名，次选本地 kv 与宿主只读别名）。 */
  private knownChatName(chatId: string, liveName = ""): string {
    const live = liveName.trim();
    if (live) return live;
    return this.kv.get(`${ALIAS_CHAT_NAME_PREFIX}${chatId}`) || this.host.sync?.lookupConvAlias("chat_name", chatId) || "";
  }

  /** 已学到的成员显示名（来自私聊会话名 / 宿主别名表；未知返回空串）。 */
  actorDisplayName(actorId: string): string {
    return this.knownActorName(actorId);
  }

  private knownActorName(actorId: string): string {
    if (!actorId) return "";
    return this.kv.get(`${ALIAS_ACTOR_PREFIX}${actorId}`) || this.host.sync?.lookupConvAlias("actor", actorId) || "";
  }

  private loadSentReplyIds(): void {
    const raw = this.kv.get(SENT_REPLY_IDS_KV_KEY);
    if (!raw) return;
    try {
      const parsed = JSON.parse(raw) as unknown;
      if (!Array.isArray(parsed)) return;
      for (const item of parsed.slice(-MAX_SENT_REPLY_IDS)) {
        if (typeof item === "string" && item.trim()) this.sentReplyMsgIds.add(item.trim());
      }
    } catch {
      // 忽略损坏的历史记录
    }
  }

  private recordSentReplyId(replyId: string): void {
    const id = replyId.trim();
    if (!id) return;
    if (this.sentReplyMsgIds.has(id)) {
      this.sentReplyMsgIds.delete(id);
    }
    this.sentReplyMsgIds.add(id);
    while (this.sentReplyMsgIds.size > MAX_SENT_REPLY_IDS) {
      const oldest = this.sentReplyMsgIds.values().next().value;
      if (oldest === undefined) break;
      this.sentReplyMsgIds.delete(oldest);
    }
    try {
      this.kv.set(SENT_REPLY_IDS_KV_KEY, JSON.stringify([...this.sentReplyMsgIds]));
    } catch {
      // 停机关闭数据库时忽略
    }
  }

  /**
   * 过滤客户端自身经个人 Web 网关发出的回复或主动消息回流（防以 /do /dev /debug /review 开头自触发）：
   *   1. 持久化 `pw.sent_reply_ids` 精确匹配 `replyId`（跨重启有效）；
   *   2. 网关侧按 `inFlightCids` / `gw_deliveries` 精确标记的 `sentByGateway`（覆盖在途 Markdown 渲染与跨进程 `feishu-cli im +messages-send`）；
   *   3. 本人消息末尾携带标准代答免责尾标（纵深兜底富文本渲染后的竞态回流）；
   *   4. 在途 `pendingReplies` 精确匹配 `(chat_id, normalized text)`（同进程内回复与回流的竞态兜底）。
   */
  private isOwnEchoedReply(
    msg: GatewayMessagePayload,
    isMe: boolean,
    nowMs: number,
  ): "reply_id" | "gateway_sent" | "disclaimer" | "pending" | undefined {
    if (this.sentReplyMsgIds.has(msg.id)) return "reply_id";
    if (!isMe) return undefined;
    if (msg.sentByGateway) return "gateway_sent";
    if (this.agentPolicy.isAgentReply(msg.text)) return "disclaimer";
    if (this.pendingReplies.size > 0) {
      const fp = normalizeReplyFingerprint(msg.text);
      for (const [cid, entry] of this.pendingReplies) {
        if (entry.expiresAt < nowMs) {
          this.pendingReplies.delete(cid);
          continue;
        }
        if (entry.chatId === msg.conversationId && entry.text === fp) {
          return "pending";
        }
      }
    }
    return undefined;
  }

  private recordTriggeredMsgId(id: string): void {
    this.seenTriggerMsgIds.add(id);
    if (this.seenTriggerMsgIds.size > MAX_SEEN_TRIGGER_IDS) {
      const oldest = this.seenTriggerMsgIds.values().next().value;
      if (oldest !== undefined) this.seenTriggerMsgIds.delete(oldest);
    }
  }

  private cacheChatName(chatId: string, name: string, chatType?: "group" | "p2p" | "bot" | "other"): void {
    const normalized = realConvName(name);
    if (!normalized) return;
    const kvKey = `${ALIAS_CHAT_NAME_PREFIX}${chatId}`;
    if (this.kv.get(kvKey) !== normalized) {
      this.kv.set(kvKey, normalized);
    }
    this.host.sync?.recordConvAlias({ chatId, name: normalized, chatType });
    this.hooks.onChatSeen?.({ chatId, name: normalized, chatType });
  }

  /** 处理单条来自独立网关的事件（用于 IM 实时事件消费与按话题根精准清理）。 */
  async handleGatewayEvent(ev: GatewayEvent): Promise<void> {
    if (ev.kind === "delete") {
      if (ev.chat_id && ev.message_id && this.hooks.onMessageDeleted) {
        try {
          void Promise.resolve(this.hooks.onMessageDeleted({ chatId: ev.chat_id, messageId: ev.message_id })).catch(() => undefined);
        } catch {
          // 忽略同步回调异常
        }
      }
      return;
    }
    if (ev.kind !== "message") return;
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames();
    this.handleGatewayMessage(ev.message);
  }

  /** 校验单条来自独立网关的消息是否满足 Agent 触发条件。 */
  handleGatewayMessage(msg: GatewayMessagePayload): void {
    const text = msg.text.trim();
    // 纯图片 / 文件消息（无正文）仍需走排除核对并产出 message 订阅事件，只是不参与 Agent 触发
    if (!text && !(this.hooks.onMessage && (msg.resources ?? []).length > 0)) return;

    const ownerId = msg.ownerId || this.state.owner_id;
    const isMe = !!ownerId && msg.actorId === ownerId;
    const unresolved = msg.chatNameResolved === false && !msg.chatName.trim();
    const rawChatName = unresolved ? "" : this.knownChatName(msg.conversationId, msg.chatName);
    const dmPeerName =
      !rawChatName && msg.chatNameResolved !== false && msg.conversationKind === "dm" && !isMe
        ? this.knownActorName(msg.actorId)
        : "";
    const chatName = rawChatName || dmPeerName;
    if (chatName) {
      this.cacheChatName(msg.conversationId, chatName, msg.conversationKind === "dm" ? "p2p" : "group");
    }
    if (msg.conversationKind === "dm" && !isMe && msg.actorId && msg.chatNameResolved !== false) {
      // 跨进程宿主（无 sync 注入）据对端 ID 用自身别名表推导私聊会话名，用于按名称的排除/静音规则
      try {
        this.hooks.onPeerSeen?.({ chatId: msg.conversationId, actorId: msg.actorId, actorName: dmPeerName || this.knownActorName(msg.actorId) });
      } catch {
        // 忽略宿主回调异常
      }
    }

    if (this.isDeniedChat(msg.conversationId, chatName, !unresolved)) {
      if (this.hooks.onChatDenied) {
        try {
          void Promise.resolve(this.hooks.onChatDenied({ chatId: msg.conversationId })).catch(() => undefined);
        } catch {
          // 忽略同步回调异常
        }
      }
      if (!chatName && unresolved) {
        log("warn", "个人 Web 网关未能解析会话名，无法核对按名称的排除规则，已丢弃", {
          chat_id: msg.conversationId,
          message_id: msg.id,
        });
      }
      return;
    }

    const nowMs = (this.hooks.now ?? Date.now)();
    this.state = { ...this.state, last_message_at: nowMs };
    if (nowMs < this.lastMsgPersistedAt || nowMs - this.lastMsgPersistedAt >= LAST_MSG_PERSIST_INTERVAL_MS) {
      this.lastMsgPersistedAt = nowMs;
      this.persistState({ last_message_at: nowMs });
    }

    if (this.hooks.onMessage) {
      try {
        this.hooks.onMessage({
          message_id: msg.id,
          chat_id: msg.conversationId,
          chat_name: chatName,
          chat_name_resolved: !unresolved,
          conversation_kind: msg.conversationKind,
          sender: { id: msg.actorId, name: isMe ? msg.ownerName || this.state.owner_name || "" : this.knownActorName(msg.actorId), is_me: isMe, sender_type: msg.senderType },
          text: msg.text,
          root_id: msg.rootId,
          parent_id: msg.parentId,
          thread_id: msg.threadId,
          create_time_ms: msg.createdAtMs,
          mentions: msg.mentions,
          resources: msg.resources,
        });
      } catch {
        // 忽略订阅回调异常
      }
    }

    if (!text) return;
    const gwCfg = this.cfg.gateway;
    const isHuman = msg.senderType === GATEWAY_USER_SENDER_TYPE;
    if (!this.cfg.deliveryEnabled || !gwCfg.agent_trigger || !isHuman) return;
    if (msg.conversationKind !== "dm" && msg.conversationKind !== "group") return;
    if (this.seenTriggerMsgIds.has(msg.id)) return;
    const echoReason = this.isOwnEchoedReply(msg, isMe, nowMs);
    if (echoReason) {
      this.recordTriggeredMsgId(msg.id);
      if (echoReason !== "reply_id") {
        log("info", "已跳过疑似自身经个人 Web 网关发出的回复回流（防自触发）", {
          chat_id: msg.conversationId,
          message_id: msg.id,
          reason: echoReason,
        });
      }
      return;
    }

    // 传输层硬约束（不随可替换策略放宽）：仅本人消息可触发 Agent；触发时效截断到默认上限内的有限值
    if (!isMe) return;
    const policyAge = this.agentPolicy.maxTriggerAgeMs;
    const maxAgeMs = Number.isFinite(policyAge) && policyAge > 0 ? Math.min(policyAge, MAX_AGENT_TRIGGER_AGE_MS) : MAX_AGENT_TRIGGER_AGE_MS;
    const freshEnough = Number.isFinite(msg.createdAtMs) && msg.createdAtMs > 0 && nowMs - msg.createdAtMs <= maxAgeMs;
    if (!freshEnough) return;

    const ownerName = msg.ownerName || this.state.owner_name || "我";
    const matched = this.agentPolicy.matchTrigger(msg.text, msg.mentions, ownerId, isMe);
    if (!matched) return;

    const conv = `pw_chat:${msg.conversationId}`;
    const actorName = isMe
      ? ownerName
      : msg.conversationKind === "dm" && isRealConvName(chatName)
        ? chatName
        : this.knownActorName(msg.actorId) || msg.actorId;
    const convName =
      chatName || (msg.conversationKind === "dm" ? `私聊：${isMe ? "本人" : actorName}` : `群聊(${msg.conversationId.slice(-6)})`);

    this.recordTriggeredMsgId(msg.id);
    this.hooks.onAgentTrigger?.({
      trigger_kind: matched.trigger_kind,
      prompt: matched.prompt,
      raw_text: text.slice(0, 4000),
      conv,
      conv_name: convName,
      conversation_kind: msg.conversationKind,
      chat_id: msg.conversationId,
      message_id: msg.id,
      root_id: msg.replyRootId || msg.rootId || msg.id,
      actor_id: msg.actorId,
      actor_name: actorName,
      is_me: isMe,
      chat_name_resolved: !unresolved,
      anchor: {
        id: msg.id,
        conversationId: msg.conversationId,
        rootId: msg.rootId,
        parentId: msg.parentId,
        threadId: msg.threadId,
        position: msg.position,
        createdAtMs: msg.createdAtMs,
        ...(typeof msg.threadPosition === "number" && msg.threadPosition > 0 ? { threadPosition: msg.threadPosition } : {}),
        ...(msg.sendToChat ? { sendToChat: true } : {}),
      },
      ...(msg.resources?.length ? { resources: msg.resources } : {}),
    });
  }

  /** 为个人 Web 触发的 Agent 按需经网关只读接口拉取并格式化最近会话背景（纯内存读取；支持按 sinceMs + sinceIds 增量过滤，主窗口上限 12，始终保留显式引用消息）。 */
  async readRecentContext(
    opts: {
      conv: string;
      conv_name: string;
      exclude_obs_id?: string;
      anchor?: GatewayAnchor;
      sinceMs?: number;
      sinceIds?: readonly string[];
      onLatestMs?: (ms: number, ids?: string[]) => void;
      onImageRefs?: (refs: PersonalWebImageRef[]) => void;
      /** 背景参与方（跨进程宿主据此用自身排除/静音与别名状态二次复核，命中即整批丢弃） */
      onParticipants?: (p: PersonalWebContextParticipants) => void;
    },
    signal?: AbortSignal,
  ): Promise<string> {
    const nativeChatId = opts.anchor?.conversationId || (opts.conv.startsWith("pw_chat:") ? opts.conv.slice("pw_chat:".length) : "");
    const effectiveConvName = isRealConvName(opts.conv_name)
      ? opts.conv_name
      : (nativeChatId ? this.knownChatName(nativeChatId) : "") || opts.conv_name;
    if (nativeChatId && this.isChatDeniedWithKnownName(nativeChatId, effectiveConvName)) return "";
    if (!opts.anchor) return "";

    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch {
      return "";
    }
    try {
      const parentId = (opts.anchor.parentId ?? "").trim();
      const rootId = (opts.anchor.rootId ?? "").trim();
      const anchorId = (opts.anchor.id ?? "").trim();
      const tid = (opts.anchor.threadId ?? "").trim();
      const quotedCandidate = parentId || rootId;
      const quotedId = quotedCandidate && quotedCandidate !== anchorId ? quotedCandidate : "";
      const isThread =
        Boolean(
          rootId &&
            rootId !== anchorId &&
            ((opts.anchor.threadPosition ?? 0) > 0 || opts.anchor.position < 0 || Boolean(opts.anchor.sendToChat)),
        ) || Boolean(tid && tid !== anchorId && tid !== rootId);
      const threadLimit = Math.max(0, Math.floor(this.cfg.threadContextLimit ?? 30));
      const maxContextLines = isThread ? threadLimit : Math.min(MAIN_WINDOW_CONTEXT_LIMIT, threadLimit);
      const anchorTs = typeof opts.anchor.createdAtMs === "number" && Number.isFinite(opts.anchor.createdAtMs) && opts.anchor.createdAtMs > 0
        ? opts.anchor.createdAtMs
        : 0;
      if (maxContextLines <= 0 && !quotedId) {
        if (anchorTs > 0) opts.onLatestMs?.(anchorTs, anchorId ? [anchorId] : []);
        return "";
      }
      const fetchLimit = Math.max(15, maxContextLines + 3);
      const resp = await client.readContext({ anchor: opts.anchor, limit: fetchLimit }, signal);
      if (resp.owner_id) {
        verifyGatewayOwnerForWorkspace(this.kv, resp.owner_id);
      }
      if (!resp.messages.length) {
        if (anchorTs > 0) opts.onLatestMs?.(anchorTs, anchorId ? [anchorId] : []);
        return "";
      }
      const ownerId = resp.owner_id || this.state.owner_id;
      const ownerName = resp.owner_name || this.state.owner_name || "我";
      const liveRespChatName = realConvName(resp.chat_name);
      let resolvedConvName = liveRespChatName ? resp.chat_name.trim() : effectiveConvName;
      if (nativeChatId && liveRespChatName) {
        this.cacheChatName(nativeChatId, liveRespChatName);
      }
      let anyUnresolvedName = false;
      for (const m of resp.messages) {
        const msgUnresolved = m.chatNameResolved === false && !m.chatName.trim();
        if (msgUnresolved) anyUnresolvedName = true;
        const isPeerDm = m.conversationKind === "dm" && (!ownerId || m.actorId !== ownerId);
        const peerAlias = isPeerDm ? this.knownActorName(m.actorId) : "";
        const candidate = msgUnresolved ? peerAlias : this.knownChatName(m.conversationId, m.chatName) || peerAlias;
        const real = realConvName(candidate);
        if (real) {
          if (!realConvName(resolvedConvName)) resolvedConvName = candidate;
          this.cacheChatName(m.conversationId, real, m.conversationKind === "dm" ? "p2p" : "group");
        }
        if (this.isDeniedChat(m.conversationId, candidate || (msgUnresolved ? "" : resolvedConvName), !msgUnresolved)) {
          return "";
        }
      }
      if (opts.onParticipants) {
        const chats = new Map<string, { chatId: string; name: string; unresolved: boolean; kind: string }>();
        const dmPeers = new Map<string, { chatId: string; actorId: string }>();
        for (const m of resp.messages) {
          const msgUnresolved = m.chatNameResolved === false && !m.chatName.trim();
          const prev = chats.get(m.conversationId);
          const name = msgUnresolved ? "" : this.knownChatName(m.conversationId, m.chatName);
          chats.set(m.conversationId, {
            chatId: m.conversationId,
            name: prev?.name || name,
            unresolved: (prev?.unresolved ?? false) || msgUnresolved,
            kind: m.conversationKind,
          });
          if (m.conversationKind === "dm" && m.actorId && (!ownerId || m.actorId !== ownerId)) {
            dmPeers.set(`${m.conversationId}\0${m.actorId}`, { chatId: m.conversationId, actorId: m.actorId });
          }
        }
        opts.onParticipants({
          chats: [...chats.values()],
          dmPeers: [...dmPeers.values()],
          anyUnresolvedName,
          liveChatName: liveRespChatName,
          resolvedConvName,
        });
      }
      if (nativeChatId && this.isChatDeniedWithKnownName(nativeChatId, resolvedConvName)) return "";
      if (anyUnresolvedName && !liveRespChatName && this.isDeniedChat(nativeChatId || opts.conv, "", false)) return "";
      const excludeMsgId = opts.exclude_obs_id?.startsWith("pw:") ? opts.exclude_obs_id.slice("pw:".length) : (opts.exclude_obs_id ?? "");
      const fmt = new Intl.DateTimeFormat("zh-CN", {
        timeZone: this.cfg.timezone,
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      });
      const sinceMs = typeof opts.sinceMs === "number" && Number.isFinite(opts.sinceMs) && opts.sinceMs > 0 ? opts.sinceMs : 0;
      const seenIdSet = new Set((opts.sinceIds ?? []).map((id) => id.trim()).filter(Boolean));
      const ordered = [...resp.messages].sort(
        (a, b) => (a.createdAtMs || 0) - (b.createdAtMs || 0) || (a.position || 0) - (b.position || 0),
      );
      let latestMs = anchorTs;
      const latestIdSet = new Set<string>(anchorTs > 0 && anchorId ? [anchorId] : []);
      const visibleMsgs: Array<{ id: string; line: string; images: PersonalWebImageRef[] }> = [];
      for (const m of ordered) {
        const imgResources = (m.resources ?? []).filter((r) => r.kind === "image" && typeof r.key === "string" && r.key.trim());
        const text = m.text.trim() || (imgResources.length > 0 ? "[图片]" : "");
        if (!m.id || !text || m.id === excludeMsgId) continue;
        const msgChatName = this.knownChatName(m.conversationId, m.chatName || resolvedConvName);
        if (this.isDeniedChat(m.conversationId, msgChatName, true)) continue;
        const msgTs = typeof m.createdAtMs === "number" && Number.isFinite(m.createdAtMs) && m.createdAtMs > 0 ? m.createdAtMs : 0;
        const isQuoted = !!quotedId && m.id === quotedId;
        if (maxContextLines > 0 && msgTs > 0) {
          if (msgTs > latestMs) {
            latestMs = msgTs;
            latestIdSet.clear();
            latestIdSet.add(m.id);
          } else if (msgTs === latestMs) {
            latestIdSet.add(m.id);
          }
        }
        if (maxContextLines <= 0 && !isQuoted) continue;
        // 网关 createdAtMs 为秒级精度：仅跳过严格早于 sinceMs 的消息，或同秒且已出现在 sinceIds 中的消息
        if (sinceMs > 0 && !isQuoted && (msgTs < sinceMs || (msgTs === sinceMs && seenIdSet.has(m.id)))) continue;
        const isMe = !!ownerId && m.actorId === ownerId;
        const displayName = msgChatName || resolvedConvName;
        const actorName = isMe
          ? ownerName
          : m.conversationKind === "dm" && isRealConvName(displayName)
            ? displayName
            : this.knownActorName(m.actorId) || m.actorId;
        const timeLabel = fmt.format(new Date(m.createdAtMs || Date.now()));
        const speakerLabel = isMe ? "【我】" : actorName;
        const msgImages: PersonalWebImageRef[] = imgResources.map((r) => ({
          chatId: m.conversationId,
          messageId: m.id,
          resourceKey: r.key.trim(),
          source: isQuoted ? "quoted" : "context",
          ...(r.name ? { name: r.name } : {}),
          actorName: speakerLabel,
          timeLabel,
        }));
        visibleMsgs.push({
          id: m.id,
          line: `[${timeLabel}] {{QUOTE_TAG}}${speakerLabel}: ${truncate(text, 300)}`,
          images: msgImages,
        });
      }
      if (latestMs > 0) opts.onLatestMs?.(latestMs, [...latestIdSet]);
      const formatted = visibleMsgs.map((m) => {
        const isQuoted = !!quotedId && m.id === quotedId;
        return { isQuoted, line: m.line.replace("{{QUOTE_TAG}}", isQuoted ? "【被引用】" : ""), images: m.images };
      });
      const kept =
        maxContextLines <= 0
          ? formatted.filter((x) => x.isQuoted).slice(0, 1)
          : formatted.length <= maxContextLines
            ? formatted
            : (() => {
                const tail = formatted.slice(-maxContextLines);
                if (tail.some((x) => x.isQuoted)) return tail;
                const quotedEntry = formatted.find((x) => x.isQuoted);
                if (!quotedEntry) return tail;
                if (maxContextLines === 1) return [quotedEntry];
                return [quotedEntry, ...formatted.slice(-(maxContextLines - 1))];
              })();
      if (opts.onImageRefs) {
        const quotedRefs: PersonalWebImageRef[] = [];
        const recentRefs: PersonalWebImageRef[] = [];
        for (const entry of kept) {
          if (entry.isQuoted && entry.images.length) quotedRefs.push(...entry.images);
        }
        // 非引用上下文图片按消息由新到旧收集（同消息内多图保持自然顺序），确保近期截图优先落在名额内
        for (let i = kept.length - 1; i >= 0; i--) {
          const entry = kept[i]!;
          if (!entry.isQuoted && entry.images.length) recentRefs.push(...entry.images);
        }
        const combined = [...quotedRefs, ...recentRefs];
        if (combined.length) opts.onImageRefs(combined);
      }
      return kept.map((x) => x.line).join("\n");
    } catch (e) {
      log("warn", "个人 Web 触发 Agent 经网关读取会话背景失败（继续执行 Agent）", { conv: opts.conv, err: errMsg(e) });
      return "";
    }
  }

  /**
   * 按需经网关只读接口下载个人 Web 图片到临时目录（0700 目录 / 0600 独占文件，顺序不透明文件名）。
   * 仅下载通过排除规则（未解析群名 fail-closed 且跨 await 二次核验）、SHA-256、魔数头与体积上限核验的图片；单图失败降级跳过，不中断对话。
   */
  async downloadImages(
    refs: readonly PersonalWebImageRef[],
    opts: { chatId?: string; convName?: string; outDir: string; maxImages?: number; maxTotalBytes?: number },
    signal?: AbortSignal,
  ): Promise<DownloadedPersonalWebImage[]> {
    if (!refs.length) return [];
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch {
      return [];
    }
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    if (signal?.aborted) return [];

    const maxImages = Math.max(0, Math.min(MAX_PW_IMAGES_PER_TURN, opts.maxImages ?? MAX_PW_IMAGES_PER_TURN));
    const maxTotalBytes = Math.max(0, Math.min(MAX_PW_IMAGES_TOTAL_BYTES, opts.maxTotalBytes ?? MAX_PW_IMAGES_TOTAL_BYTES));
    if (maxImages <= 0 || maxTotalBytes <= 0) return [];

    const scopedChatId = opts.chatId?.trim() ?? "";
    const distinctRefChatIds = new Set(refs.map((r) => r.chatId.trim()).filter(Boolean));
    const providedConvName = opts.convName?.trim() ?? "";
    const providedRealName = isRealConvName(providedConvName) ? providedConvName : "";

    const isRefDenied = (chatId: string): boolean => {
      const cachedName = this.knownChatName(chatId);
      const canUseProvided =
        Boolean(providedRealName) && (scopedChatId ? chatId === scopedChatId : distinctRefChatIds.size === 1);
      const effectiveName = canUseProvided ? providedRealName : cachedName;
      const resolved = Boolean(effectiveName);
      if (this.isDeniedChat(chatId, effectiveName, resolved)) return true;
      if (cachedName && cachedName !== effectiveName && this.isDeniedChat(chatId, cachedName, true)) return true;
      return false;
    };

    const seen = new Set<string>();
    const results: DownloadedPersonalWebImage[] = [];
    let totalBytes = 0;
    let dirCreated = false;
    let fileSeq = 0;

    for (const ref of refs) {
      if (signal?.aborted) break;
      if (results.length >= maxImages) break;
      const chatId = ref.chatId.trim();
      const messageId = ref.messageId.trim();
      const resourceKey = ref.resourceKey.trim();
      if (!chatId || !messageId || !resourceKey) continue;
      const dedupKey = `${chatId}:${messageId}:${resourceKey}`;
      if (seen.has(dedupKey)) continue;
      seen.add(dedupKey);

      if (isRefDenied(chatId)) continue;

      const perImgCtrl = new AbortController();
      const onParentAbort = () => perImgCtrl.abort(signal?.reason);
      signal?.addEventListener("abort", onParentAbort, { once: true });
      const timer = setTimeout(() => perImgCtrl.abort(new Error("image download timeout")), PW_IMAGE_DOWNLOAD_TIMEOUT_MS);
      timer.unref?.();
      try {
        const resp = await client.downloadMedia(chatId, messageId, perImgCtrl.signal, { resourceKey });
        if (signal?.aborted) break;
        // 跨 await 二次核验排除/静音规则，防止下载期间群被拉黑/改名仍将图片落盘（TOCTOU）
        if (isRefDenied(chatId)) continue;
        if (resp.kind !== "image" || typeof resp.data_base64 !== "string" || !resp.data_base64) continue;
        const buf = Buffer.from(resp.data_base64, "base64");
        if (buf.length === 0 || totalBytes + buf.length > maxTotalBytes) continue;
        if (typeof resp.sha256 !== "string" || !SHA256_HEX_RE.test(resp.sha256)) {
          log("warn", "个人 Web 下载图片缺少合法 SHA-256 校验值，已跳过", { chat_id: chatId, message_id: messageId });
          continue;
        }
        const actualSha = crypto.createHash("sha256").update(buf).digest("hex");
        if (actualSha !== resp.sha256.toLowerCase()) {
          log("warn", "个人 Web 下载图片 SHA-256 不一致，已跳过", { chat_id: chatId, message_id: messageId });
          continue;
        }
        const detected = detectImageFormat(buf);
        if (!detected) {
          log("warn", "个人 Web 下载媒体未通过图片魔数校验，已跳过", { chat_id: chatId, message_id: messageId });
          continue;
        }
        if (!dirCreated) {
          fs.mkdirSync(opts.outDir, { recursive: true, mode: 0o700 });
          fs.chmodSync(opts.outDir, 0o700);
          dirCreated = true;
        }
        let filePath = "";
        for (let attempt = 0; attempt < 8; attempt++) {
          fileSeq++;
          const candidate = path.join(
            opts.outDir,
            `img-${fileSeq}-${crypto.randomBytes(3).toString("hex")}.${detected.ext}`,
          );
          try {
            fs.writeFileSync(candidate, buf, { mode: 0o600, flag: "wx" });
            filePath = candidate;
            break;
          } catch (writeErr) {
            if ((writeErr as NodeJS.ErrnoException)?.code !== "EEXIST") throw writeErr;
          }
        }
        if (!filePath) continue;
        totalBytes += buf.length;
        results.push({
          path: filePath,
          mime: detected.mime,
          size: buf.length,
          source: ref.source,
          chatId,
          messageId,
          resourceKey,
          ...(ref.actorName ? { actorName: ref.actorName } : {}),
          ...(ref.timeLabel ? { timeLabel: ref.timeLabel } : {}),
        });
      } catch (err) {
        if (signal?.aborted) break;
        log("warn", "个人 Web 下载会话图片失败（跳过该图继续执行）", {
          chat_id: chatId,
          message_id: messageId,
          err: errMsg(err),
        });
      } finally {
        clearTimeout(timer);
        signal?.removeEventListener("abort", onParentAbort);
      }
    }
    return results;
  }

  /**
   * 个人 Web 触发 Agent 或 CLI 经独立网关发送受控回复。
   */
  async sendVerifiedReply(
    args: {
      chat_id: string;
      message_id: string;
      root_id?: string;
      text: string;
      format?: GatewayTextFormat;
      mentions?: GatewayMentionInput[];
      in_thread?: boolean;
      cid: string;
    },
    signal?: AbortSignal,
  ): Promise<GatewayReplyResult> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(args.chat_id);
    if (this.isDeniedChat(args.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || args.chat_id}」已被排除或静音，拒绝发送个人 Web 回复`, undefined, "chat_denied");
    }

    const startedKey = `${REPLY_STARTED_PREFIX}${args.cid}`;
    const alreadyStarted = !!this.kv.get(startedKey);
    const readbackOnly = !this.cfg.gateway.send_replies;
    if (readbackOnly && !alreadyStarted) {
      throw new PermanentGatewayReplyError("未开启个人 Web 回复（需在配置中设置 gateway.send_replies: true）", undefined, "reply_disabled");
    }

    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    // 写前复核网关协议版本（缓存 60 秒）：不兼容时拒绝写入，覆盖「升级前入队、升级后投递」的自动回复
    await this.ensureGatewayProtocol(client, signal);

    const expectedOwner = (this.kv.get(BOUND_OWNER_KV_KEY) ?? "").trim() || undefined;
    const deny = this.clientDenyRules();
    const nowFn = this.hooks.now ?? Date.now;
    const echoFp = normalizeReplyFingerprint(args.text, args.mentions);
    this.kv.set(startedKey, String(nowFn()));
    this.pendingReplies.set(args.cid, {
      chatId: args.chat_id,
      text: echoFp,
      expiresAt: Number.POSITIVE_INFINITY,
    });
    try {
      const res = await client.sendReply(
        {
          chat_id: args.chat_id,
          message_id: args.message_id,
          root_id: args.root_id,
          text: args.text,
          ...(args.format ? { format: args.format } : {}),
          ...(args.mentions?.length ? { mentions: args.mentions } : {}),
          ...(args.in_thread !== undefined ? { in_thread: args.in_thread } : {}),
          cid: args.cid,
          ...(expectedOwner ? { expected_owner_id: expectedOwner } : {}),
          ...(readbackOnly ? { readback_only: true } : {}),
          client_deny: deny.rules,
          ...(deny.exactNames.length ? { client_deny_exact: deny.exactNames } : {}),
        },
        signal,
      );
      if (res.replyId?.trim()) {
        this.recordSentReplyId(res.replyId);
        this.pendingReplies.delete(args.cid);
      } else {
        // 网关未返回 replyId 时保留短 TTL 指纹，防延迟回流自触发
        this.pendingReplies.set(args.cid, {
          chatId: args.chat_id,
          text: echoFp,
          expiresAt: nowFn() + PENDING_REPLY_TTL_MS,
        });
      }
      this.kv.delete(startedKey);
      return res;
    } catch (err) {
      if (!alreadyStarted && isDefinitePreSendGatewayError(err)) {
        this.pendingReplies.delete(args.cid);
        this.kv.delete(startedKey);
      } else {
        // 歧义失败（如超时）或已进入投递/恢复流程：保留短窗口指纹防自触发，且不清除已有 started 恢复标记
        this.pendingReplies.set(args.cid, {
          chatId: args.chat_id,
          text: echoFp,
          expiresAt: nowFn() + PENDING_REPLY_TTL_MS,
        });
      }
      if (err instanceof GatewayHttpError && err.permanent) {
        throw new PermanentGatewayReplyError(err.message, err, err.code);
      }
      throw err;
    }
  }

  /**
   * 只读检索个人 Web 网关已缓存会话列表（核验工作区账号绑定并叠加客户端 deny 规则过滤）。
   */
  async listChats(opts: { query?: string; limit?: number } = {}, signal?: AbortSignal): Promise<GatewayChatsListResponse> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const requestedLimit =
      opts.limit !== undefined ? Math.max(1, Math.min(MAX_CHATS_LIST_LIMIT, Math.floor(opts.limit))) : 50;
    const hasClientDeny = this.cfg.gateway.deny_chats.length > 0 || Boolean(this.host.sync);
    const fetchLimit = hasClientDeny ? MAX_CHATS_LIST_LIMIT : requestedLimit;
    const res = await client.listChats({ query: opts.query, limit: fetchLimit, signal });
    if (res.owner_id) {
      verifyGatewayOwnerForWorkspace(this.kv, res.owner_id);
    }
    const filtered = res.chats.filter((c) => !this.isDeniedChat(c.chat_id, c.name, Boolean(c.name.trim())));
    const chats = filtered.slice(0, requestedLimit);
    return {
      chats,
      truncated: res.truncated || filtered.length > requestedLimit,
      ...(res.owner_id ? { owner_id: res.owner_id } : {}),
    };
  }

  /**
   * 经独立个人 Web 网关主动发送新消息 / 话题群帖子（受 send_replies 与网关 allow_reply 共同门控）。
   */
  async sendVerifiedMessage(
    args: {
      chat_id: string;
      text: string;
      format?: GatewayTextFormat;
      mentions?: GatewayMentionInput[];
      title?: string;
      post?: boolean;
      cid: string;
    },
    signal?: AbortSignal,
  ): Promise<GatewayMessageSendResult> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(args.chat_id);
    if (this.isDeniedChat(args.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || args.chat_id}」已被排除或静音，拒绝发送个人 Web 消息`, undefined, "chat_denied");
    }

    const startedKey = `${MSG_STARTED_PREFIX}${args.cid}`;
    const alreadyStarted = !!this.kv.get(startedKey);
    const readbackOnly = !this.cfg.gateway.send_replies;
    if (readbackOnly && !alreadyStarted) {
      throw new PermanentGatewayReplyError("未开启个人 Web 发送/回复（需在配置中设置 send_replies: true，或运行 feishu-cli setup --with-reply）", undefined, "reply_disabled");
    }

    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    // 写前复核网关协议版本（缓存 60 秒）：不兼容时拒绝写入，覆盖「升级前入队、升级后投递」的自动回复
    await this.ensureGatewayProtocol(client, signal);

    const expectedOwner = (this.kv.get(BOUND_OWNER_KV_KEY) ?? "").trim() || undefined;
    const deny = this.clientDenyRules();
    const nowFn = this.hooks.now ?? Date.now;
    const title = args.title?.trim() ?? "";
    const bodyFp = normalizeReplyFingerprint(args.text, args.mentions);
    const echoFp = title ? `${title}\n${bodyFp}` : bodyFp;
    this.kv.set(startedKey, String(nowFn()));
    this.pendingReplies.set(args.cid, {
      chatId: args.chat_id,
      text: echoFp,
      expiresAt: Number.POSITIVE_INFINITY,
    });
    try {
      const res = await client.sendMessage(
        {
          chat_id: args.chat_id,
          text: args.text,
          ...(args.format ? { format: args.format } : {}),
          ...(args.mentions?.length ? { mentions: args.mentions } : {}),
          ...(title ? { title } : {}),
          ...(args.post !== undefined ? { post: args.post } : {}),
          cid: args.cid,
          ...(expectedOwner ? { expected_owner_id: expectedOwner } : {}),
          ...(readbackOnly ? { readback_only: true } : {}),
          client_deny: deny.rules,
          ...(deny.exactNames.length ? { client_deny_exact: deny.exactNames } : {}),
        },
        signal,
      );
      if (res.messageId?.trim()) {
        this.recordSentReplyId(res.messageId);
        this.pendingReplies.delete(args.cid);
      } else {
        this.pendingReplies.set(args.cid, {
          chatId: args.chat_id,
          text: echoFp,
          expiresAt: nowFn() + PENDING_REPLY_TTL_MS,
        });
      }
      this.kv.delete(startedKey);
      return res;
    } catch (err) {
      if (!alreadyStarted && isDefinitePreSendGatewayError(err)) {
        this.pendingReplies.delete(args.cid);
        this.kv.delete(startedKey);
      } else {
        this.pendingReplies.set(args.cid, {
          chatId: args.chat_id,
          text: echoFp,
          expiresAt: nowFn() + PENDING_REPLY_TTL_MS,
        });
      }
      if (err instanceof GatewayHttpError && err.permanent) {
        throw new PermanentGatewayReplyError(err.message, err, err.code);
      }
      throw err;
    }
  }

  /**
   * 经独立个人 Web 网关发送图片或文件（支持顶层发送与回复，受 send_replies / deny_chats / cid 幂等保护）。
   */
  async sendVerifiedMedia(
    args: {
      chat_id: string;
      media_kind: "image" | "file";
      name: string;
      data: Buffer;
      reply_to?: string;
      root_id?: string;
      in_thread?: boolean;
      cid: string;
    },
    signal?: AbortSignal,
  ): Promise<GatewayMediaSendResult> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(args.chat_id);
    if (this.isDeniedChat(args.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || args.chat_id}」已被排除或静音，拒绝发送个人 Web 媒体`, undefined, "chat_denied");
    }

    const startedKey = `${MEDIA_STARTED_PREFIX}${args.cid}`;
    const alreadyStarted = !!this.kv.get(startedKey);
    const readbackOnly = !this.cfg.gateway.send_replies;
    if (readbackOnly && !alreadyStarted) {
      throw new PermanentGatewayReplyError("未开启个人 Web 发送/回复（需在配置中设置 send_replies: true，或运行 feishu-cli setup --with-reply）", undefined, "reply_disabled");
    }

    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    // 写前复核网关协议版本（缓存 60 秒）：不兼容时拒绝写入，覆盖「升级前入队、升级后投递」的自动回复
    await this.ensureGatewayProtocol(client, signal);

    const expectedOwner = (this.kv.get(BOUND_OWNER_KV_KEY) ?? "").trim() || undefined;
    const deny = this.clientDenyRules();
    const nowFn = this.hooks.now ?? Date.now;
    this.kv.set(startedKey, String(nowFn()));
    try {
      const res = await client.sendMedia(
        {
          chat_id: args.chat_id,
          media_kind: args.media_kind,
          name: args.name,
          data_base64: args.data.toString("base64"),
          ...(args.reply_to ? { reply_to: args.reply_to } : {}),
          ...(args.root_id ? { root_id: args.root_id } : {}),
          ...(args.in_thread !== undefined ? { in_thread: args.in_thread } : {}),
          cid: args.cid,
          ...(expectedOwner ? { expected_owner_id: expectedOwner } : {}),
          ...(readbackOnly ? { readback_only: true } : {}),
          client_deny: deny.rules,
          ...(deny.exactNames.length ? { client_deny_exact: deny.exactNames } : {}),
        },
        signal,
      );
      if (res.messageId?.trim()) {
        this.recordSentReplyId(res.messageId);
      }
      this.kv.delete(startedKey);
      return res;
    } catch (err) {
      if (!alreadyStarted && isDefinitePreSendGatewayError(err)) {
        this.kv.delete(startedKey);
      }
      if (err instanceof GatewayHttpError && err.permanent) {
        throw new PermanentGatewayReplyError(err.message, err, err.code);
      }
      throw err;
    }
  }

  /** 只读查询单个个人 Web 会话详情（叠加客户端 deny_chats 与实时群名 fail-closed 核验）。 */
  async getChat(chatId: string, signal?: AbortSignal): Promise<GatewayChatDetails> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(chatId);
    if (this.isDeniedChat(chatId, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || chatId}」已被排除或静音，拒绝访问`, undefined, "chat_denied");
    }
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const res = await client.getChat(chatId, signal);
    const liveName = res.name.trim();
    const resolved = Boolean(liveName) || res.conversation_kind === "dm";
    if (this.isDeniedChat(chatId, liveName, resolved)) {
      throw new PermanentGatewayReplyError(`目标会话「${liveName || chatId}」已被排除或静音，拒绝访问`, undefined, "chat_denied");
    }
    if (liveName) {
      this.cacheChatName(chatId, liveName, res.conversation_kind === "dm" ? "p2p" : res.conversation_kind === "group" ? "group" : undefined);
    }
    return res;
  }

  /** 只读拉取会话近期消息（核验账号绑定与客户端 deny_chats 排除规则）。 */
  async listChatMessages(
    opts: { chat_id: string; limit?: number; cursor?: string },
    signal?: AbortSignal,
  ): Promise<GatewayMessagesListResponse> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(opts.chat_id);
    if (this.isDeniedChat(opts.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || opts.chat_id}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
    }
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const limit =
      opts.limit !== undefined ? Math.max(1, Math.min(MAX_RECENT_MESSAGES_LIMIT, Math.floor(opts.limit))) : undefined;
    const res = await client.listChatMessages(
      {
        chat_id: opts.chat_id,
        ...(limit !== undefined ? { limit } : {}),
        ...(opts.cursor ? { cursor: opts.cursor } : {}),
      },
      signal,
    );
    if (res.owner_id) {
      verifyGatewayOwnerForWorkspace(this.kv, res.owner_id);
    }
    const liveName = res.chat_name.trim();
    const allDmMessages = res.messages.length > 0 && res.messages.every((m) => m.conversationKind === "dm");
    let resolvedName = liveName;
    let isDmChat = allDmMessages;
    if (!liveName && !allDmMessages && this.isDeniedChat(opts.chat_id, "", false)) {
      if (res.messages.length === 0) {
        const meta = await this.getChat(opts.chat_id, signal);
        resolvedName = meta.name.trim();
        isDmChat = meta.conversation_kind === "dm";
      }
    }
    const nameResolved = Boolean(resolvedName) || isDmChat;
    if (this.isDeniedChat(opts.chat_id, resolvedName, nameResolved)) {
      throw new PermanentGatewayReplyError(`目标会话「${resolvedName || opts.chat_id}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
    }
    if (knownConvName && knownConvName !== resolvedName && this.isDeniedChat(opts.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
    }
    if (isDmChat) {
      for (const m of res.messages) {
        if (m.actorId && m.actorId !== res.owner_id) {
          const peerName = this.knownActorName(m.actorId);
          if (peerName && this.isDeniedChat(opts.chat_id, peerName, true)) {
            throw new PermanentGatewayReplyError(`目标会话「${peerName}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
          }
        }
      }
    }
    if (resolvedName) {
      const k = isDmChat ? "dm" : res.messages[0]?.conversationKind;
      this.cacheChatName(opts.chat_id, resolvedName, k === "dm" ? "p2p" : k === "group" ? "group" : undefined);
    }
    return {
      ...res,
      messages: res.messages.filter((m) => {
        const msgName = resolvedName || m.chatName || knownConvName;
        if (this.isDeniedChat(m.conversationId, msgName, Boolean(msgName) || m.conversationKind === "dm")) return false;
        if (m.conversationKind === "dm" && m.actorId && m.actorId !== res.owner_id) {
          const peerName = this.knownActorName(m.actorId);
          if (peerName && this.isDeniedChat(m.conversationId, peerName, true)) return false;
        }
        return true;
      }),
    };
  }

  /** 读取前置核对：按已知会话名预检排除规则（命中即不触达网关），并取得网关客户端。 */
  private async beginChatRead(chatId: string, signal?: AbortSignal): Promise<{ client: FeishuGatewayClient; knownConvName: string }> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(chatId);
    if (this.isDeniedChat(chatId, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || chatId}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
    }
    try {
      return { client: this.getClient(), knownConvName };
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
  }

  /**
   * 读取后复核：核验账号绑定，按实时群名（与读前已知名）复核排除规则并记住群名；群名未解析且存在按名规则时 fail-closed；
   * 私聊按对端别名复核（命中即整体拒绝）。返回通过复核的消息。
   */
  private async verifyChatReadResult(
    chatId: string,
    knownConvName: string,
    res: { owner_id: string; chat_name: string },
    messages: GatewayMessagePayload[],
    signal?: AbortSignal,
  ): Promise<GatewayMessagePayload[]> {
    if (res.owner_id) verifyGatewayOwnerForWorkspace(this.kv, res.owner_id);
    const liveName = res.chat_name.trim();
    let isDm = messages.length > 0 && messages.every((m) => m.conversationKind === "dm");
    let resolvedName = liveName;
    if (!liveName && !isDm && this.isDeniedChat(chatId, "", false)) {
      const meta = await this.getChat(chatId, signal);
      resolvedName = meta.name.trim();
      if (meta.conversation_kind === "dm" && messages.every((m) => m.conversationKind !== "group")) {
        isDm = true;
      }
    }
    // 任意消息已标明 dm 且无 group 冲突时，同样按私聊处理（用于私聊对端复核与缓存类型判定，不放宽未解析群名的 fail-closed）
    const dmChat = isDm || (messages.some((m) => m.conversationKind === "dm") && messages.every((m) => m.conversationKind !== "group"));
    // 先记住实时群名（含被排除的群），下次按名预检即可在请求网关前拒绝；会话类型未知时不误标为 group
    if (resolvedName) {
      const cacheKind = dmChat ? "p2p" : messages.some((m) => m.conversationKind === "group") ? "group" : undefined;
      this.cacheChatName(chatId, resolvedName, cacheKind);
    }
    for (const name of new Set([resolvedName, knownConvName].filter(Boolean))) {
      if (this.isDeniedChat(chatId, name, true)) {
        throw new PermanentGatewayReplyError(`目标会话「${name}」已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
      }
    }
    if (!resolvedName && !isDm && this.isDeniedChat(chatId, "", false)) {
      throw new PermanentGatewayReplyError(`目标会话 ${chatId} 名称未解析，存在按名排除规则时拒绝读取`, undefined, "chat_denied");
    }
    const kept = messages.filter((m) => {
      if ((dmChat || m.conversationKind === "dm") && m.actorId && m.actorId !== res.owner_id) {
        const peerName = this.knownActorName(m.actorId);
        if (peerName && this.isDeniedChat(m.conversationId, peerName, true)) return false;
      }
      return true;
    });
    if (kept.length !== messages.length) {
      throw new PermanentGatewayReplyError(`目标私聊已被排除或静音，拒绝读取消息`, undefined, "chat_denied");
    }
    return kept;
  }

  /** 按消息 ID 批量读取同一会话内的消息（读前按已知名、读后按实时群名双重核对排除规则；私聊按对端别名复核）。 */
  async getMessages(
    opts: { chat_id: string; message_ids: string[] },
    signal?: AbortSignal,
  ): Promise<GatewayMessagesGetResponse> {
    const { client, knownConvName } = await this.beginChatRead(opts.chat_id, signal);
    const res = await client.getMessages({ chat_id: opts.chat_id, message_ids: opts.message_ids }, signal);
    const messages = await this.verifyChatReadResult(opts.chat_id, knownConvName, res, res.messages, signal);
    return { ...res, messages };
  }

  /** 拉取话题内回复（与 getMessages 相同的读前 / 读后排除规则双重核对，根消息一并复核）。 */
  async listThreadMessages(
    opts: { chat_id: string; thread_id: string; limit?: number; order?: "asc" | "desc"; cursor?: string },
    signal?: AbortSignal,
  ): Promise<GatewayThreadMessagesListResponse> {
    const { client, knownConvName } = await this.beginChatRead(opts.chat_id, signal);
    const limit = opts.limit !== undefined ? Math.max(1, Math.min(MAX_THREAD_MESSAGES_LIMIT, Math.floor(opts.limit))) : undefined;
    const res = await client.listThreadMessages(
      {
        chat_id: opts.chat_id,
        thread_id: opts.thread_id,
        ...(limit !== undefined ? { limit } : {}),
        ...(opts.order ? { order: opts.order } : {}),
        ...(opts.cursor ? { cursor: opts.cursor } : {}),
      },
      signal,
    );
    const all = res.root ? [res.root, ...res.messages] : res.messages;
    const keptIds = new Set((await this.verifyChatReadResult(opts.chat_id, knownConvName, res, all, signal)).map((m) => m.id));
    return {
      ...res,
      root: res.root && keptIds.has(res.root.id) ? res.root : null,
      messages: res.messages.filter((m) => keptIds.has(m.id)),
    };
  }

  /** 只读下载单条消息中的原图或原文件（存在名称排除规则时强制实时查群名防改名绕过，并跨 await 二次核验）。 */
  async downloadMedia(
    opts: { chat_id: string; message_id: string; resource_key?: string },
    signal?: AbortSignal,
  ): Promise<GatewayMediaDownloadResponse> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const knownConvName = this.knownChatName(opts.chat_id);
    if (this.isDeniedChat(opts.chat_id, knownConvName, true)) {
      throw new PermanentGatewayReplyError(`目标会话「${knownConvName || opts.chat_id}」已被排除或静音，拒绝下载媒体`, undefined, "chat_denied");
    }
    let liveChatName = "";
    let resolvedConvKind: "dm" | "group" | "" = "";
    if (this.isDeniedChat(opts.chat_id, "", false)) {
      const chat = await this.getChat(opts.chat_id, signal);
      liveChatName = chat.name.trim();
      resolvedConvKind = chat.conversation_kind;
    }
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const res = await client.downloadMedia(
      opts.chat_id,
      opts.message_id,
      signal,
      opts.resource_key ? { resourceKey: opts.resource_key } : undefined,
    );
    const postName = liveChatName || this.knownChatName(opts.chat_id);
    if (this.isDeniedChat(opts.chat_id, postName, Boolean(postName) || resolvedConvKind === "dm")) {
      throw new PermanentGatewayReplyError(`目标会话「${postName || opts.chat_id}」已被排除或静音，拒绝返回媒体`, undefined, "chat_denied");
    }
    return res;
  }

  /** 只读查询单个幂等键的投递状态（存在名称排除规则时强制实时查群名防改名绕过）。 */
  async getDelivery(cid: string, signal?: AbortSignal): Promise<GatewayDeliveryStatus> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const res = await client.getDelivery(cid, signal);
    if (res.chat_id) {
      const knownConvName = this.knownChatName(res.chat_id);
      if (this.isDeniedChat(res.chat_id, knownConvName, true)) {
        throw new PermanentGatewayReplyError("投递记录所属会话已被排除或静音，拒绝访问", undefined, "chat_denied");
      }
      if (this.isDeniedChat(res.chat_id, "", false)) {
        await this.getChat(res.chat_id, signal);
      }
    }
    return res;
  }

  private prepareVerifiedReactionCall(args: PersonalWebReactArgs): { client: FeishuGatewayClient; req: GatewayReactionRequest } {
    if (!this.cfg.deliveryEnabled || !this.cfg.gateway.enabled || !this.cfg.gateway.send_replies) {
      throw new PermanentGatewayReplyError(
        "未开启个人 Web 发送/回复（需在配置中设置 send_replies: true，或运行 feishu-cli setup --with-reply）",
        undefined,
        "reply_disabled",
      );
    }
    if (this.isChatDeniedWithKnownName(args.chat_id, args.conv_name ?? "")) {
      throw new PermanentGatewayReplyError(
        `目标会话「${args.conv_name || this.knownChatName(args.chat_id) || args.chat_id}」已被排除或静音，拒绝操作表情回应`,
        undefined,
        "chat_denied",
      );
    }
    let client: FeishuGatewayClient;
    try {
      client = this.getClient();
    } catch (err) {
      throw new PermanentGatewayReplyError(`个人 Web 网关客户端未就绪：${errMsg(err)}`, err);
    }
    const expectedOwner = (this.kv.get(BOUND_OWNER_KV_KEY) ?? "").trim() || undefined;
    const deny = this.clientDenyRules();
    return {
      client,
      req: {
        chat_id: args.chat_id,
        message_id: args.message_id,
        reaction_type: args.reaction_type,
        ...(expectedOwner ? { expected_owner_id: expectedOwner } : {}),
        client_deny: deny.rules,
        ...(deny.exactNames.length ? { client_deny_exact: deny.exactNames } : {}),
      },
    };
  }

  /** 受控个人 Web 添加表情回应（CLI / 显式调用用：关闭写权限或命黑名单时 fail-closed 抛错并返回最新计数）。 */
  async sendVerifiedReaction(args: PersonalWebReactArgs, signal?: AbortSignal): Promise<GatewayReactionResult> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const call = this.prepareVerifiedReactionCall(args);
    await this.ensureGatewayProtocol(call.client, signal);
    try {
      return await call.client.sendReaction(call.req, signal);
    } catch (err) {
      if (err instanceof GatewayHttpError && err.permanent) {
        throw new PermanentGatewayReplyError(err.message, err, err.code);
      }
      throw err;
    }
  }

  /** 受控个人 Web 撤回表情回应（CLI / 显式调用用：关闭写权限或命黑名单时 fail-closed 抛错并返回最新计数）。 */
  async deleteVerifiedReaction(args: PersonalWebReactArgs, signal?: AbortSignal): Promise<GatewayReactionResult> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const call = this.prepareVerifiedReactionCall(args);
    await this.ensureGatewayProtocol(call.client, signal);
    try {
      return await call.client.deleteReaction(call.req, signal);
    } catch (err) {
      if (err instanceof GatewayHttpError && err.permanent) {
        throw new PermanentGatewayReplyError(err.message, err, err.code);
      }
      throw err;
    }
  }

  private prepareReactionCall(
    args: PersonalWebReactArgs,
  ): { client: FeishuGatewayClient; req: GatewayReactionRequest } | undefined {
    if (!this.cfg.deliveryEnabled || !this.cfg.gateway.enabled || !this.cfg.gateway.send_replies) {
      return undefined;
    }
    if (this.isChatDeniedWithKnownName(args.chat_id, args.conv_name ?? "")) {
      return undefined;
    }
    const client = this.getClient();
    const expectedOwner = (this.kv.get(BOUND_OWNER_KV_KEY) ?? "").trim() || undefined;
    const deny = this.clientDenyRules();
    return {
      client,
      req: {
        chat_id: args.chat_id,
        message_id: args.message_id,
        reaction_type: args.reaction_type,
        ...(expectedOwner ? { expected_owner_id: expectedOwner } : {}),
        client_deny: deny.rules,
        ...(deny.exactNames.length ? { client_deny_exact: deny.exactNames } : {}),
      },
    };
  }

  async sendReaction(args: PersonalWebReactArgs, signal?: AbortSignal): Promise<boolean> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const call = this.prepareReactionCall(args);
    if (!call) return false;
    await this.ensureGatewayProtocol(call.client, signal);
    await call.client.sendReaction(call.req, signal);
    return true;
  }

  async deleteReaction(args: PersonalWebReactArgs, signal?: AbortSignal): Promise<void> {
    if (this.needsOcDenyRefresh()) await this.refreshOpenGroupDenyNames(signal);
    const call = this.prepareReactionCall(args);
    if (!call) return;
    await this.ensureGatewayProtocol(call.client, signal);
    await call.client.deleteReaction(call.req, signal);
  }
}

const PRE_SEND_GATEWAY_ERROR_CODES = new Set([
  "missing_reply_token",
  "unauthorized",
  "insufficient_scope",
  "reply_disabled",
  "chat_denied",
  "chat_not_writable",
  "invalid_request",
  "invalid_mention",
  "invalid_media",
  "media_too_large",
  "invalid_reply_mode",
  "text_too_large",
  "title_too_large",
  "invalid_cid",
  "unusable_original",
  "needs_login",
  "account_mismatch",
  "gateway_connect_failed",
  "upstream_rejected",
]);

const PRE_SEND_NET_CODES = new Set(["ECONNREFUSED", "ENOENT", "EACCES", "ENOTFOUND"]);

/** 确定未向飞书发出消息的客户端/网关前置错误：允许清理本地 started 标记，避免热关闭 send_replies 被绕过。 */
function isDefinitePreSendGatewayError(err: unknown): boolean {
  if (err instanceof GatewayHttpError) return PRE_SEND_GATEWAY_ERROR_CODES.has(err.code);
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  return typeof code === "string" && PRE_SEND_NET_CODES.has(code);
}

function waitAbortable(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const onAbort = () => {
      clearTimeout(t);
      resolve();
    };
    const t = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    t.unref?.();
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
