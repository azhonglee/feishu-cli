import crypto from "node:crypto";
import {
  authenticatedHeaders,
  loadWebMetadata,
  readNativeProfile,
  resolveEndpoints,
  type WebEndpoints,
} from "./auth.ts";
import { RecordingCookieJar, type WebLogin } from "./cookies.ts";
import { fetchWithJar, getHeader, publicOnlyLookup, WEB_USER_AGENT, WebHttpError } from "./http.ts";
import { MAX_WIRE_BYTES, parseProto, ProtoWriter, WIRE_BYTES, WIRE_VARINT } from "./proto.ts";
import {
  detectDownloadedImageMime,
  downloadNativeResource,
  downloadNativeResourceRange,
  inspectImageMetadata,
  MAX_MEDIA_BYTES,
  MediaSizeUnknownError,
  MediaValidationError,
  uploadNativeResource,
  validateUploadMedia,
} from "./resource.ts";
import {
  ACCESS_KEY_SALT,
  buildRichText,
  CHAT_KIND_P2P,
  CMD_CHAT_MODE,
  CMD_DELETE_REACTION,
  CMD_HEARTBEAT,
  CMD_HISTORY,
  CMD_PULL_THREADS,
  CMD_PUSH_PACKET,
  CMD_PUT_REACTION,
  CMD_REACTION_PUSH,
  CMD_READ_MESSAGE,
  CMD_SEND_MESSAGE,
  CMD_THREAD_HISTORY,
  decodeChatRecord,
  decodeFrame,
  decodeMessage,
  decodeReactionPush,
  decodeThreadRecord,
  encodeAckFrame,
  encodeDeleteReactionPayload,
  encodeFrame,
  encodeHistoryWindowPayload,
  encodeMessagePacket,
  encodePacket,
  encodePullThreadsPayload,
  encodePutReactionPayload,
  encodeThreadHistoryWindowPayload,
  encodeReplyPacket,
  encodeResourceReplyPacket,
  GatewayError,
  isGroupChat,
  isInThreadMessage,
  isThreadContextAnchor,
  isTopicChat,
  MSG_IMAGE,
  replyInThread,
  resolveReplyTarget,
  richTextReadbackMatches,
  unwrapGatewayPayload,
  USER_SENDER_TYPE,
  WEB_APP_ID,
  WEB_LARK_VERSION,
  WEB_SDK_VERSION,
  type ChatMeta,
  type MentionInput,
  type RichSegment,
  type ThreadMeta,
  type WebMessage,
  type WebReactionChange,
  type WebResource,
} from "./wire.ts";
import { BinaryWebSocket } from "./ws.ts";

/**
 * Feishu personal Web client:
 *   - Session verification & cookie rotation persistence
 *   - Gateway RPCs (read message, read chat metadata/mode, read bounded history, send verified reply)
 *   - Frontier WSS long-connection push listener with backpressure ACK, heartbeat, keepalive,
 *     and 3-consecutive-denial session expiry policy.
 */

const DEFAULT_HEARTBEAT_MS = 25_000;
const DEFAULT_KEEPALIVE_MS = 30 * 60_000;
const DEFAULT_RECONNECT_BASE_MS = 2_000;
const DEFAULT_RECONNECT_CEILING_MS = 30_000;
const DEFAULT_DENIAL_THRESHOLD = 3;
const DEFAULT_DENIAL_RETRY_MS = 30_000;
const DEFAULT_HEALTHY_AFTER_MS = 60_000;
const DEFAULT_CHAT_CACHE_TTL_MS = 10 * 60_000;
const MAX_HISTORY_WINDOWS = 4;
/** 单页话题消息最多扫描的位置窗口数（已撤回 / 不可见消息会让一个窗口拿不满名额）。 */
const MAX_THREAD_WINDOWS = 10;
const REACTION_HANDLER_TIMEOUT_MS = 10_000;
const MAX_REACTION_QUEUE = 64;

export type ListenerState =
  | "idle"
  | "connecting"
  | "listening"
  | "reconnecting"
  | "reverifying"
  | "publication_blocked"
  | "needs_login"
  | "stopped";

export class SessionNeedsLoginError extends WebHttpError {
  constructor(message: string, status?: number, cause?: unknown) {
    super("credential_denied", message, status, cause);
    this.name = "SessionNeedsLoginError";
  }
}

/** 服务端成功返回 CMD 8 响应但明确不包含目标消息 ID（消息已删除/不可见），用于与网络/解码等瞬态读取故障区分 */
export class MessageNotFoundError extends Error {
  readonly messageId: string;
  constructor(id: string) {
    super(`无法回读个人消息：${id}`);
    this.name = "MessageNotFoundError";
    this.messageId = id;
  }
}

export class UnusableOriginalMessageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "UnusableOriginalMessageError";
  }
}

export class InvalidReplyModeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvalidReplyModeError";
  }
}

export class ChatNotWritableError extends Error {
  readonly chatId: string;
  constructor(chatId: string, message = `目标个人会话 ${chatId} 当前不可写（可能已解散、禁言或非群成员）`) {
    super(message);
    this.name = "ChatNotWritableError";
    this.chatId = chatId;
  }
}

export class MessageScopeMismatchError extends Error {
  constructor(message = "目标媒体消息与会话或账号归属不匹配") {
    super(message);
    this.name = "MessageScopeMismatchError";
  }
}

export interface RecentMessagesPage {
  chatId: string;
  messages: WebMessage[];
  coverage: "recent_messages" | "partial" | "empty_chat";
  truncated: boolean;
  beforeId: string;
}

export interface ThreadMessagesPage {
  /** 话题内回复（不含根消息），按 order 排序 */
  messages: WebMessage[];
  /** 本页窗口扫描上限内未拿满名额（中间有大段不可见消息） */
  coverage: "thread_messages" | "partial";
  /** 下一页起始的话题内位置（含）；undefined 表示已扫到话题边界 */
  nextPosition: number | undefined;
}

export interface FeishuWebClientOptions {
  endpoints?: Partial<WebEndpoints>;
  /**
   * 收到可信会话确认或 Cookie 轮换时回调：
   * 返回 `false` / `null` 表示本地凭据已被登出或替换为新会话，客户端应立即中止当前会话。
   */
  onSessionConfirmed?: (login: WebLogin) => WebLogin | boolean | null | void;
  heartbeatIntervalMs?: number;
  socketIdleTimeoutMs?: number;
  keepaliveIntervalMs?: number;
  reconnectBaseMs?: number;
  reconnectCeilingMs?: number;
  sessionDenialThreshold?: number;
  sessionDenialRetryMs?: number;
  sessionHealthyAfterMs?: number;
  chatCacheTtlMs?: number;
  maxQueueBytes?: number;
  verifyOwnerMaxAttempts?: number;
  verifyOwnerRetryMs?: number;
}

export interface VerifiedReplyInput {
  chatId: string;
  messageId: string;
  rootId?: string;
  text: string;
  format?: "markdown" | "plain";
  mentions?: readonly MentionInput[];
  inThread?: boolean;
  cid: string;
  requireMentionOwnerId?: string;
  signal?: AbortSignal;
}

export interface VerifiedReplyResult {
  replyId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  verified: boolean;
}

export interface VerifiedMessageInput {
  chatId: string;
  text: string;
  format?: "markdown" | "plain";
  mentions?: readonly MentionInput[];
  title?: string;
  post?: boolean;
  cid: string;
  signal?: AbortSignal;
}

export interface VerifiedMessageResult {
  messageId: string;
  rootId: string;
  parentId: string;
  threadId: string;
  messageType: "text" | "post";
  verified: boolean;
}

export interface VerifiedReactionInput {
  chatId: string;
  messageId: string;
  reactionType: string;
  signal?: AbortSignal;
}

export interface VerifiedReactionResult {
  count: number;
}

export interface VerifiedMediaInput {
  chatId: string;
  mediaKind: "image" | "file";
  name: string;
  data: Buffer;
  replyTo?: string;
  rootId?: string;
  inThread?: boolean;
  cid: string;
  signal?: AbortSignal;
}

export interface VerifiedMediaResult {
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

export interface DownloadedMediaResult {
  data: Buffer;
  size: number;
  sha256: string;
  kind: "image" | "file";
  name: string;
  mime: string;
}

function randomRequestId(): string {
  return crypto.randomBytes(16).toString("hex");
}

function isCredentialDenied(err: unknown): boolean {
  return err instanceof WebHttpError && err.code === "credential_denied";
}

function isAborted(err: unknown): boolean {
  return err instanceof WebHttpError && err.code === "aborted";
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new WebHttpError("aborted", "操作已取消"));
      return;
    }
    const onAbort = () => {
      clearTimeout(t);
      reject(new WebHttpError("aborted", "操作已取消"));
    };
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    t.unref?.();
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** 统一判定一条个人 Web 消息是否满足可入库/可回复的基本正文与发送者条件 */
export function isUsableWebMessage(m: WebMessage): boolean {
  return (
    !!m.id &&
    !!m.conversationId &&
    !m.unsupported &&
    (m.conversationKind === "group" || m.conversationKind === "dm") &&
    m.senderType === USER_SENDER_TYPE &&
    !!m.text.trim()
  );
}

/** Reconnect policy: requires N consecutive explicit auth denials before declaring `needs_login`. */
class SessionRetryPolicy {
  private readonly baseMs: number;
  private readonly ceilingMs: number;
  private readonly denialThreshold: number;
  private readonly denialRetryMs: number;
  private delayMs: number;
  private denials = 0;

  constructor(baseMs: number, ceilingMs: number, denialThreshold: number, denialRetryMs: number) {
    this.baseMs = baseMs;
    this.ceilingMs = ceilingMs;
    this.denialThreshold = denialThreshold;
    this.denialRetryMs = denialRetryMs;
    this.delayMs = baseMs;
  }

  markHealthy(): void {
    this.delayMs = this.baseMs;
    this.denials = 0;
  }

  next(err: unknown): { state: ListenerState; waitMs: number; giveUp: boolean } {
    if (isCredentialDenied(err)) {
      this.denials++;
      if (this.denials >= this.denialThreshold) {
        return { state: "needs_login", waitMs: 0, giveUp: true };
      }
      return { state: "reverifying", waitMs: this.denialRetryMs, giveUp: false };
    }
    // 瞬态网络/传输故障不能证明会话仍有效，不得清零 denials；只有真正连接并健康存活后由 markHealthy() 重置。
    const waitMs = this.delayMs;
    this.delayMs = Math.min(this.delayMs * 2, this.ceilingMs);
    return { state: "reconnecting", waitMs, giveUp: false };
  }
}

const MAX_DIAG_HEADER_LEN = 64;
const MAX_DIAG_DETAIL_LEN = 100;
const SENSITIVE_DIAG_RE =
  /\bbearer\s+\S+|(?:authorization|cookie|set-cookie|session|token|secret|password|passwd|api[_-]?key|csrf)[a-z0-9_-]*["']?\s*[:=]/i;

function sanitizeDiagText(raw: string, maxLen: number): string {
  const cleaned = raw.replace(/[\x00-\x1f\x7f]+/g, " ").replace(/\s+/g, " ").trim();
  if (!cleaned || SENSITIVE_DIAG_RE.test(cleaned)) return "";
  return cleaned.length > maxLen ? `${cleaned.slice(0, maxLen)}…` : cleaned;
}

function sanitizeTraceHeader(raw: string | undefined): string {
  if (!raw) return "";
  const cleaned = raw.replace(/[\x00-\x20\x7f,;]+/g, "").trim();
  if (!cleaned || cleaned.length > MAX_DIAG_HEADER_LEN) return "";
  return /^[\x21-\x7e]+$/.test(cleaned) ? cleaned : "";
}

/** Format a safe, concise diagnostic message for non-200 Feishu `/im/gateway/` responses (no secrets/cookies/body dumps). */
export function formatGatewayHttpFailure(
  status: number,
  command: number,
  headers: Record<string, string | string[] | undefined>,
  body: Buffer,
): string {
  const parts: string[] = [`cmd=${command}`];
  const logid = sanitizeTraceHeader(getHeader(headers, "x-tt-logid"));
  if (logid) parts.push(`logid=${logid}`);
  const lgwCode = sanitizeTraceHeader(getHeader(headers, "x-lgw-err-code"));
  if (lgwCode) parts.push(`lgw_code=${lgwCode}`);
  const lgwStatus = sanitizeTraceHeader(getHeader(headers, "x-lgw-status"));
  if (lgwStatus) parts.push(`lgw_status=${lgwStatus}`);

  if (body.length > 0) {
    const contentType = (getHeader(headers, "content-type") ?? "").toLowerCase();
    const headText = body.subarray(0, Math.min(body.length, 8192)).toString("utf8");
    const trimmed = headText.trimStart();
    let handled = false;

    if (contentType.includes("json") || trimmed.startsWith("{") || trimmed.startsWith("[")) {
      handled = true;
      try {
        const parsed: unknown = JSON.parse(headText);
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          const obj = parsed as Record<string, unknown>;
          const codeVal = obj.code ?? obj.err_code ?? obj.status;
          if (typeof codeVal === "number" || typeof codeVal === "string") {
            const c = sanitizeDiagText(String(codeVal), 32);
            if (c) parts.push(`code=${c}`);
          }
          const msgVal = obj.msg ?? obj.message ?? obj.error;
          if (typeof msgVal === "string") {
            const m = sanitizeDiagText(msgVal, MAX_DIAG_DETAIL_LEN);
            if (m) parts.push(`detail=${m}`);
          }
        }
      } catch {
        // truncated or malformed JSON: never fall through to raw plain-text line dump
      }
    }

    if (!handled && (contentType.includes("html") || trimmed.startsWith("<"))) {
      const titleMatch = headText.match(/<title[^>]*>([^<]{1,200})<\/title>/i);
      const title = titleMatch ? sanitizeDiagText(titleMatch[1], 80) : "";
      if (title) parts.push(`detail=${title}`);
      handled = true;
    }

    if (!handled && (contentType.includes("protobuf") || contentType.includes("octet-stream") || body.includes(0))) {
      handled = true;
      if (body.length <= 64 * 1024) {
        try {
          const pkt = parseProto(body, 64 * 1024);
          const statusField = pkt.lastField(4);
          const ptField = pkt.lastField(2);
          const cmdField = pkt.lastField(3);
          const ptOk = ptField !== undefined && ptField.type === WIRE_VARINT && Number(ptField.uint ?? 0n) === 1;
          const cmdVal = cmdField?.type === WIRE_VARINT ? Number(cmdField.uint ?? 0n) : undefined;
          const cmdOk = cmdVal === 1 || cmdVal === command;
          if (statusField?.type === WIRE_VARINT && (ptOk || cmdOk)) {
            const gwStatus = Number(statusField.uint ?? 0n);
            if (Number.isFinite(gwStatus) && gwStatus !== 0) {
              parts.push(`gw_status=${gwStatus}`);
            }
          }
        } catch {
          // binary/protobuf payload not matching Feishu Packet envelope: never dump raw bytes as text
        }
      }
    }

    if (!handled && !body.subarray(0, Math.min(body.length, 256)).includes(0)) {
      const sample = body.subarray(0, Math.min(body.length, 512)).toString("utf8");
      if (!sample.includes("\ufffd")) {
        const firstLine = sample.split(/\r?\n/).map((l) => l.trim()).find(Boolean) ?? "";
        const detail = sanitizeDiagText(firstLine, MAX_DIAG_DETAIL_LEN);
        if (detail) parts.push(`detail=${detail}`);
      }
    }
  }

  return `个人 Web 网关请求被拒绝 (HTTP ${status}) [${parts.join(", ")}]`;
}

export class FeishuWebClient {
  private readonly endpoints: WebEndpoints;
  private readonly jar: RecordingCookieJar;
  private readonly opts: Required<
    Pick<
      FeishuWebClientOptions,
      | "heartbeatIntervalMs"
      | "socketIdleTimeoutMs"
      | "keepaliveIntervalMs"
      | "reconnectBaseMs"
      | "reconnectCeilingMs"
      | "sessionDenialThreshold"
      | "sessionDenialRetryMs"
      | "sessionHealthyAfterMs"
      | "chatCacheTtlMs"
    >
  >;
  private readonly maxQueueBytes?: number;
  private onSessionConfirmed?: (login: WebLogin) => WebLogin | boolean | null | void;
  private ownerId: string;
  private ownerName: string;
  private ownerOpenId?: string;
  private readonly sessionId?: string;
  private deviceId = "";
  private appKey = "";
  private readonly chatCache = new Map<string, { meta: ChatMeta; expiresAt: number }>();

  private constructor(jar: RecordingCookieJar, login: WebLogin, options: FeishuWebClientOptions) {
    this.endpoints = resolveEndpoints(options.endpoints);
    this.jar = jar;
    this.ownerId = login.owner_id;
    this.ownerName = login.owner_name;
    this.ownerOpenId = login.owner_open_id;
    this.sessionId = login.session_id;
    this.onSessionConfirmed = options.onSessionConfirmed;
    this.maxQueueBytes = options.maxQueueBytes;
    const heartbeat = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_MS;
    this.opts = {
      heartbeatIntervalMs: heartbeat,
      socketIdleTimeoutMs: options.socketIdleTimeoutMs ?? heartbeat * 3,
      keepaliveIntervalMs: options.keepaliveIntervalMs ?? DEFAULT_KEEPALIVE_MS,
      reconnectBaseMs: options.reconnectBaseMs ?? DEFAULT_RECONNECT_BASE_MS,
      reconnectCeilingMs: options.reconnectCeilingMs ?? DEFAULT_RECONNECT_CEILING_MS,
      sessionDenialThreshold: options.sessionDenialThreshold ?? DEFAULT_DENIAL_THRESHOLD,
      sessionDenialRetryMs: options.sessionDenialRetryMs ?? DEFAULT_DENIAL_RETRY_MS,
      sessionHealthyAfterMs: options.sessionHealthyAfterMs ?? DEFAULT_HEALTHY_AFTER_MS,
      chatCacheTtlMs: options.chatCacheTtlMs ?? DEFAULT_CHAT_CACHE_TTL_MS,
    };
  }

  /** Connect an approved login, verify owner identity, and load Web SDK metadata. */
  static async connect(
    login: WebLogin,
    options: FeishuWebClientOptions = {},
    signal?: AbortSignal,
  ): Promise<FeishuWebClient> {
    const ep = resolveEndpoints(options.endpoints);
    const jar = RecordingCookieJar.fromRecords(login.cookies, ep.extraAllowedHosts);
    const client = new FeishuWebClient(jar, login, options);
    const maxAttempts = Math.max(1, options.verifyOwnerMaxAttempts ?? 3);
    const retryBaseMs = Math.max(0, options.verifyOwnerRetryMs ?? 250);
    await client.verifyOwnerWithTransientRetry(maxAttempts, retryBaseMs, signal);
    if (!client.notifySessionConfirmed()) {
      throw new WebHttpError("aborted", "本地凭据已被登出或更新");
    }
    let meta: Awaited<ReturnType<typeof loadWebMetadata>>;
    try {
      meta = await loadWebMetadata(jar, ep, { signal });
    } catch (err) {
      if (!(err instanceof WebHttpError && err.code === "credential_denied")) {
        client.flushVerifiedCookiesBestEffort();
      }
      throw err;
    }
    client.deviceId = meta.deviceId;
    client.appKey = meta.appKey;
    if (!client.notifySessionConfirmed()) {
      throw new WebHttpError("aborted", "本地凭据已被登出或更新");
    }
    return client;
  }

  owner(): { id: string; name: string; openId?: string } {
    return { id: this.ownerId, name: this.ownerName, ...(this.ownerOpenId ? { openId: this.ownerOpenId } : {}) };
  }

  currentSessionId(): string | undefined {
    return this.sessionId;
  }

  private refreshDeviceIdFromJar(): void {
    const messengerUrl = new URL(this.endpoints.messengerUrl);
    const accountsUrl = new URL(this.endpoints.accountsOrigin + "/");
    const latest =
      this.jar.cookieValue(messengerUrl, "passport_web_did") ||
      this.jar.cookieValue(accountsUrl, "passport_web_did");
    if (latest) this.deviceId = latest;
  }

  /** Live snapshot including any cookies rotated by Feishu since login. */
  session(): WebLogin {
    return {
      owner_id: this.ownerId,
      owner_name: this.ownerName,
      ...(this.ownerOpenId ? { owner_open_id: this.ownerOpenId } : {}),
      ...(this.sessionId ? { session_id: this.sessionId } : {}),
      cookies: this.jar.records(),
      updated_at: new Date().toISOString(),
    };
  }

  private flushVerifiedCookiesBestEffort(): void {
    if (!this.jar.hasDirtyUpdates()) return;
    try {
      this.notifySessionConfirmed();
    } catch {
      // preserve original upstream error
    }
  }

  private notifySessionConfirmed(): boolean {
    if (!this.onSessionConfirmed) {
      this.jar.clearDirty();
      return true;
    }
    let res: WebLogin | boolean | null | void;
    try {
      res = this.onSessionConfirmed(this.session());
    } catch (err) {
      throw new WebHttpError(
        "transport",
        "持久化个人 Web 轮换后的会话凭据失败（缺少密钥或文件不可写）",
        undefined,
        err instanceof Error ? err.name : undefined,
      );
    }
    if (res === false || res === null) return false;
    this.jar.clearDirty();
    this.refreshDeviceIdFromJar();
    return true;
  }

  async verifyOwner(signal?: AbortSignal): Promise<void> {
    await this.verifyOwnerOnce(signal);
    if (this.jar.hasDirtyUpdates()) {
      if (!this.notifySessionConfirmed()) {
        throw new WebHttpError("aborted", "本地凭据已被登出或更新");
      }
    }
  }

  private async verifyOwnerOnce(signal?: AbortSignal): Promise<void> {
    const profile = await readNativeProfile(this.jar, this.endpoints, { signal });
    if (profile.id !== this.ownerId) {
      throw new WebHttpError("credential_denied", "当前个人 Web 账号与已授权账号不一致");
    }
    if (profile.name) this.ownerName = profile.name;
    if (profile.openId) this.ownerOpenId = profile.openId;
  }

  private async verifyOwnerWithTransientRetry(
    maxAttempts: number,
    retryBaseMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await this.verifyOwnerOnce(signal);
        return;
      } catch (err) {
        if (signal?.aborted) throw err;
        const isTransient = !(err instanceof WebHttpError) || (err.code !== "credential_denied" && err.code !== "aborted");
        if (!isTransient || attempt >= maxAttempts) throw err;
        if (retryBaseMs > 0) await sleep(retryBaseMs * attempt, signal);
      }
    }
  }

  // ───────── Gateway RPCs ─────────

  async gateway(
    command: number,
    payload: Uint8Array | undefined,
    opts: {
      cid?: string;
      packet?: Buffer;
      signal?: AbortSignal;
      deferCookiePersist?: boolean;
      allowEmptyPayload?: boolean;
    } = {},
  ): Promise<Buffer> {
    const cid = opts.cid || randomRequestId();
    const packet = opts.packet ?? encodePacket(command, payload, cid);
    const headers = authenticatedHeaders(this.jar, this.endpoints, this.endpoints.gatewayUrl, {
      "Content-Type": "application/x-protobuf",
      "X-Appid": WEB_APP_ID,
      "X-Command": String(command),
      "X-Command-Version": WEB_SDK_VERSION,
      "X-Source": "web",
      "X-Web-Version": WEB_SDK_VERSION,
      "X-Request-Id": cid,
      "X-Lgw-Os-Type": "1",
      "X-Lgw-Terminal-Type": "2",
      Origin: this.endpoints.messengerOrigin,
      Referer: `${this.endpoints.messengerOrigin}/`,
    });
    const res = await fetchWithJar(this.jar, {
      method: "POST",
      url: this.endpoints.gatewayUrl,
      headers,
      body: packet,
      signal: opts.signal,
      allowInsecureHttp: this.endpoints.allowInsecureHttp,
      extraAllowedHosts: this.endpoints.extraAllowedHosts,
    });
    if (res.status === 401 || res.status === 403) {
      throw new WebHttpError("credential_denied", `个人 Web 网关鉴权失败 (HTTP ${res.status})`, res.status);
    }
    if (res.status !== 200) {
      this.flushVerifiedCookiesBestEffort();
      throw new WebHttpError(
        "http_error",
        formatGatewayHttpFailure(res.status, command, res.headers, res.body),
        res.status,
      );
    }
    let unpacked: Buffer;
    try {
      unpacked = unwrapGatewayPayload(res.body, {
        allowEmptyPayload: opts.allowEmptyPayload,
        expectedCommand: command,
        expectedCid: cid,
      });
    } catch (err) {
      this.flushVerifiedCookiesBestEffort();
      throw err;
    }
    if (!opts.deferCookiePersist && (res.cookiesUpdated || this.jar.hasDirtyUpdates())) {
      if (!this.notifySessionConfirmed()) {
        throw new WebHttpError("aborted", "本地凭据已被登出或更新");
      }
    }
    return unpacked;
  }

  flushPendingCookies(): void {
    if (this.jar.hasDirtyUpdates()) {
      if (!this.notifySessionConfirmed()) {
        throw new WebHttpError("aborted", "本地凭据已被登出或更新");
      }
    }
  }

  /** Fetch one native message by its numeric message ID (command 8). */
  async readMessage(id: string, signal?: AbortSignal): Promise<WebMessage> {
    const req = new ProtoWriter().str(1, id).finish();
    const data = await this.gateway(CMD_READ_MESSAGE, req, { signal, allowEmptyPayload: true });
    const fields = parseProto(data, MAX_WIRE_BYTES);
    for (const v of fields.allFields(1)) {
      if (v.type !== WIRE_BYTES || !v.bytes) {
        throw new GatewayError("个人 Web 消息查询响应条目线型非法");
      }
      const pair = parseProto(v.bytes, MAX_WIRE_BYTES);
      if (pair.str(1) === id) {
        const decoded = decodeMessage(pair.bytes(2), this.ownerId);
        if (!decoded.id || decoded.id !== id) {
          throw new GatewayError(`个人 Web 消息查询返回不匹配的消息 ID (got=${decoded.id || "empty"}, want=${id})`);
        }
        return decoded;
      }
    }
    throw new MessageNotFoundError(id);
  }

  /** Read conversation metadata, role, writable flag, and latest message IDs (command 64), with TTL caching. */
  async readChat(chatId: string, opts: { signal?: AbortSignal; force?: boolean } = {}): Promise<ChatMeta> {
    const now = Date.now();
    if (!opts.force) {
      const cached = this.chatCache.get(chatId);
      if (cached && cached.expiresAt > now) return cached.meta;
    }
    const req = new ProtoWriter().str(1, chatId).finish();
    const data = await this.gateway(CMD_CHAT_MODE, req, { signal: opts.signal });
    const fields = parseProto(data, MAX_WIRE_BYTES);
    for (const entry of fields.allBytes(1)) {
      const pair = parseProto(entry, MAX_WIRE_BYTES);
      if (pair.str(1) === chatId) {
        const meta = decodeChatRecord(pair.bytes(2), chatId, this.ownerId);
        this.chatCache.set(chatId, { meta, expiresAt: now + this.opts.chatCacheTtlMs });
        return meta;
      }
    }
    throw new Error(`无法读取个人会话信息：${chatId}`);
  }

  /** Protocol-verified check whether chatId is the owner's P2P self-chat (kind=1, ownerId=owner, memberCount=1). */
  async isSelfChat(chatId: string, signal?: AbortSignal): Promise<boolean> {
    const meta = await this.readChat(chatId, { signal, force: true });
    return meta.isSelfChat;
  }

  /**
   * Read latest bounded messages from a known conversation without needing a prior push anchor (CMD 64 + 8 + 43).
   * Returns messages ordered newest-first; when `beforeId` is omitted, includes the latest visible message.
   */
  async readRecentMessages(
    chatId: string,
    opts: { beforeId?: string; limit?: number; chat?: ChatMeta; signal?: AbortSignal } = {},
  ): Promise<RecentMessagesPage> {
    const limit = Math.floor(opts.limit ?? 20);
    if (!Number.isFinite(limit) || limit < 1 || limit > 20) {
      throw new Error("limit 必须在 1..20 之间");
    }
    const beforeId = opts.beforeId?.trim() ?? "";
    let anchorId = beforeId;
    if (!anchorId) {
      const chat = opts.chat ?? (await this.readChat(chatId, { signal: opts.signal, force: true }));
      anchorId = chat.lastVisibleMessageId || chat.lastMessageId;
    }
    if (!anchorId) {
      return { chatId, messages: [], coverage: "empty_chat", truncated: false, beforeId: "" };
    }
    const anchor = await this.readMessage(anchorId, opts.signal);
    if (anchor.id !== anchorId || anchor.conversationId !== chatId || anchor.ownerId !== this.ownerId) {
      throw new GatewayError("最新消息锚点与目标会话不匹配");
    }
    if (!anchor.positionKnown) {
      throw new GatewayError("锚点消息缺少有效的会话位置（position）");
    }

    const messages: WebMessage[] = [];
    const seen = new Set<string>([anchor.id]);
    let remaining = limit;
    const isVisibleContent = (m: WebMessage): boolean =>
      !m.unsupported && (m.text.trim().length > 0 || m.resources.length > 0);
    if (!beforeId && isVisibleContent(anchor)) {
      messages.push(anchor);
      remaining--;
    }

    const candidates: WebMessage[] = [];
    const candidateIds = new Set<string>([anchor.id]);
    let coverage: RecentMessagesPage["coverage"] = "recent_messages";
    let scannedDownTo = anchor.position;
    if (remaining > 0 && anchor.position > 0) {
      let pos = anchor.position;
      const maxPages = 10;
      for (let page = 0; page < maxPages && pos > 0 && candidates.length < remaining; page++) {
        const next = Math.max(0, pos - remaining);
        const payload = encodeHistoryWindowPayload(chatId, pos, next);
        const raw = await this.gateway(CMD_HISTORY, payload, { signal: opts.signal, allowEmptyPayload: true });
        const resp = parseProto(raw, MAX_WIRE_BYTES);
        for (const entry of resp.allBytes(1)) {
          try {
            const pair = parseProto(entry, MAX_WIRE_BYTES);
            const m = decodeMessage(pair.bytes(2), this.ownerId);
            if (
              m.id &&
              !candidateIds.has(m.id) &&
              m.conversationId === chatId &&
              m.createdAtMs > 0 &&
              (!anchor.createdAtMs || m.createdAtMs <= anchor.createdAtMs) &&
              m.position < anchor.position &&
              isVisibleContent(m)
            ) {
              candidateIds.add(m.id);
              candidates.push(m);
            }
          } catch {
            // Skip single undecodable historical entry
          }
        }
        pos = next;
      }
      scannedDownTo = pos;
      if (pos > 0 && candidates.length < remaining) {
        coverage = "partial";
      }
    }

    candidates.sort((a, b) => b.position - a.position || b.createdAtMs - a.createdAtMs);
    const hadOverflow = candidates.length > remaining;
    let oldest: WebMessage = anchor;
    for (const m of candidates) {
      if (seen.has(m.id) || messages.length >= limit) continue;
      seen.add(m.id);
      messages.push(m);
      oldest = m;
    }

    let nextBeforeId = "";
    let truncated = false;
    const hasMoreEarlier = scannedDownTo > 0 || hadOverflow;
    if (messages.length > 0 && oldest.positionKnown && oldest.position > 0 && hasMoreEarlier) {
      nextBeforeId = oldest.id;
      truncated = true;
    }
    if (messages.length === 0 && coverage === "partial") {
      throw new GatewayError("历史消息窗口扫描不完整且未读取到有效消息");
    }
    return { chatId, messages, coverage, truncated, beforeId: nextBeforeId };
  }

  /** Read bounded conversation history strictly before an anchor message (command 43 / 8). */
  async readContext(
    anchor: Pick<WebMessage, "id" | "conversationId" | "rootId" | "parentId" | "threadId" | "position" | "createdAtMs"> & {
      threadPosition?: number;
      sendToChat?: boolean;
    },
    opts: { limit?: number; isTopicGroup?: boolean; signal?: AbortSignal } = {},
  ): Promise<WebMessage[]> {
    const limit = Math.max(1, Math.min(50, opts.limit ?? 20));
    const threadScoped = isThreadContextAnchor(anchor, opts.isTopicGroup === true);
    const preservedIds = new Set<string>();
    for (const id of [anchor.rootId, anchor.parentId]) {
      if (id && id !== anchor.id) preservedIds.add(id);
    }

    const matches = (m: WebMessage, maxPos = anchor.position): boolean => {
      if (!m.id || m.id === anchor.id || m.conversationId !== anchor.conversationId) return false;
      if (!m.createdAtMs || (anchor.createdAtMs && m.createdAtMs > anchor.createdAtMs)) return false;
      if (!m.text.trim() && m.resources.length === 0) return false;
      if (preservedIds.has(m.id)) return true;
      return m.position >= 0 && m.position < maxPos;
    };

    const readWindow = async (startPos: number, maxCount: number): Promise<WebMessage[]> => {
      const collected: WebMessage[] = [];
      let pos = startPos;
      for (let page = 0; page < MAX_HISTORY_WINDOWS && pos > 0 && collected.length < maxCount; page++) {
        const next = Math.max(0, pos - maxCount);
        const payload = encodeHistoryWindowPayload(anchor.conversationId, pos, next);
        const raw = await this.gateway(CMD_HISTORY, payload, { signal: opts.signal, allowEmptyPayload: true });
        const resp = parseProto(raw, MAX_WIRE_BYTES);
        for (const entry of resp.allBytes(1)) {
          try {
            const pair = parseProto(entry, MAX_WIRE_BYTES);
            const m = decodeMessage(pair.bytes(2), this.ownerId);
            if (matches(m, startPos)) collected.push(m);
          } catch {
            // One undecodable historical entry must not abort remaining context
          }
        }
        pos = next;
      }
      return collected;
    };

    const msgs: WebMessage[] = [];
    let fallbackWindowPos = anchor.position;
    for (const id of preservedIds) {
      try {
        const m = await this.readMessage(id, opts.signal);
        if (matches(m)) {
          msgs.push(m);
          // 群话题回复有时没有主群 position（<= 0）：可借用根/引用消息的群内位置 + 1 作为群窗口游标兜底
          if (anchor.position <= 0 && m.position > 0 && m.position + 1 > fallbackWindowPos) {
            fallbackWindowPos = m.position + 1;
          }
        }
      } catch {
        // fall back to window scan
      }
    }
    // 真正位于话题内（threadScoped=true）的锚点只取 root / parent（主群窗口里是与话题无关的消息），窗口扫描仅用于补齐没读到的引用消息；
    // 主群顶层消息与主群引用回复（threadScoped=false，即便飞书下发了非空 threadId）须追加近期主群会话窗口（若锚点本身无群内 position 则借用根消息位置兜底）
    const missing = [...preservedIds].filter((id) => !msgs.some((m) => m.id === id));
    const windowPos = anchor.position > 0 ? anchor.position : fallbackWindowPos;
    if (windowPos > 0 && (!threadScoped || missing.length > 0)) {
      try {
        const win = await readWindow(windowPos, limit);
        msgs.push(...(threadScoped ? win.filter((m) => missing.includes(m.id)) : win));
      } catch (err) {
        if (opts.signal?.aborted || msgs.length === 0) throw err;
      }
    }

    const dedup = new Map<string, WebMessage>();
    for (const m of msgs) dedup.set(m.id, m);
    const sorted = [...dedup.values()].sort((a, b) => a.createdAtMs - b.createdAtMs || a.position - b.position);
    if (sorted.length <= limit) return sorted;
    const preserved = sorted.filter((m) => preservedIds.has(m.id));
    const preservedSet = new Set(preserved.map((m) => m.id));
    const others = sorted.filter((m) => !preservedSet.has(m.id));
    const keptOthersCount = Math.max(0, limit - preserved.length);
    const keptOthers = keptOthersCount > 0 ? others.slice(-keptOthersCount) : [];
    return [...preserved, ...keptOthers]
      .sort((a, b) => a.createdAtMs - b.createdAtMs || a.position - b.position)
      .slice(-limit);
  }

  /** Read one thread's metadata (command 8111); undefined when no such thread exists (e.g. a message nobody replied to in thread). */
  async readThread(threadId: string, signal?: AbortSignal): Promise<ThreadMeta | undefined> {
    const data = await this.gateway(CMD_PULL_THREADS, encodePullThreadsPayload(threadId), { signal, allowEmptyPayload: true });
    const fields = parseProto(data, MAX_WIRE_BYTES);
    for (const entry of fields.allBytes(1)) {
      const pair = parseProto(entry, MAX_WIRE_BYTES);
      if (pair.str(1) === threadId) return decodeThreadRecord(pair.bytes(2), threadId);
    }
    return undefined;
  }

  /**
   * Read one page of in-thread replies by thread-position windows (command 8109), excluding the root message.
   * Keeps only visible messages of `chatId` that belong to this thread and sit inside the requested window,
   * so a page never exceeds `limit` and `nextPosition` never skips a position.
   */
  async readThreadMessages(
    thread: ThreadMeta,
    chatId: string,
    opts: { order: "asc" | "desc"; fromPosition?: number; limit: number; signal?: AbortSignal },
  ): Promise<ThreadMessagesPage> {
    const limit = Math.floor(opts.limit);
    if (!Number.isFinite(limit) || limit < 1 || limit > 50) {
      throw new Error("limit 必须在 1..50 之间");
    }
    const asc = opts.order === "asc";
    const lo = Math.max(0, thread.messageStartPosition);
    // 话题元数据缺最新位置时才按回复数兜底估算上界（最多多扫一个空位置，并钳位在 int32 上限内）
    const hi =
      thread.lastMessagePosition > 0
        ? thread.lastMessagePosition
        : thread.replyCount > 0
          ? Math.min(0x7fffffff, lo + thread.replyCount)
          : 0;
    let pos = opts.fromPosition ?? (asc ? lo : hi);
    pos = asc ? Math.max(pos, lo) : Math.min(pos, hi);
    const inRange = (): boolean => (asc ? pos <= hi : pos >= lo);

    // 固定窗口步长（至少 20、至多 50），避免根消息占 0 位或连续撤回空洞将后续窗口压缩为单条 RPC
    const windowSize = Math.max(limit, 20);
    const byPos = new Map<number, WebMessage>();
    const seenIds = new Set<string>();
    for (let page = 0; page < MAX_THREAD_WINDOWS && inRange() && byPos.size < limit; page++) {
      const from = asc ? pos : Math.max(lo, pos - windowSize + 1);
      const to = asc ? Math.min(hi, pos + windowSize - 1) : pos;
      const raw = await this.gateway(CMD_THREAD_HISTORY, encodeThreadHistoryWindowPayload(thread.id, from, to), {
        signal: opts.signal,
        allowEmptyPayload: true,
      });
      const resp = parseProto(raw, MAX_WIRE_BYTES);
      // 先按 map<int32, Message> 的键归并（同键后写覆盖符合 protobuf map 语义），保证每个位置最多一条消息，推进游标绝不漏位
      const windowByPos = new Map<number, WebMessage>();
      for (const entry of resp.allBytes(1)) {
        try {
          const pair = parseProto(entry, MAX_WIRE_BYTES);
          const m = decodeMessage(pair.bytes(2), this.ownerId);
          // map<int32, Message> 的键即话题内位置；proto3 对默认值 0 允许省略键字段，仅当键存在且线型非 varint 时丢弃
          const keyField = pair.lastField(1);
          const at =
            keyField !== undefined
              ? keyField.type === WIRE_VARINT
                ? pair.int32(1)
                : undefined
              : m.threadPositionKnown
                ? m.threadPosition
                : 0;
          if (
            at !== undefined &&
            m.id &&
            m.id !== thread.rootMessageId &&
            m.conversationId === chatId &&
            (m.threadId === thread.id || (!!thread.rootMessageId && m.rootId === thread.rootMessageId)) &&
            at >= from &&
            at <= to &&
            !m.unsupported &&
            (m.text.trim().length > 0 || m.resources.length > 0)
          ) {
            windowByPos.set(at, m.threadPositionKnown && m.threadPosition === at ? m : { ...m, threadPosition: at, threadPositionKnown: true });
          }
        } catch {
          // One undecodable entry must not abort the rest of the page
        }
      }
      const entries = [...windowByPos.entries()].sort((a, b) => (asc ? a[0] - b[0] : b[0] - a[0]));
      for (const [at, m] of entries) {
        if (seenIds.has(m.id)) continue;
        seenIds.add(m.id);
        byPos.set(at, m);
      }
      pos = asc ? to + 1 : from - 1;
    }

    const sorted = [...byPos.entries()].sort((a, b) => (asc ? a[0] - b[0] : b[0] - a[0]));
    const overflow = sorted.length > limit;
    const kept = sorted.slice(0, limit);
    let nextPosition: number | undefined;
    if (overflow) {
      const lastAt = kept[kept.length - 1]![0];
      nextPosition = asc ? lastAt + 1 : lastAt - 1;
    } else if (inRange()) {
      nextPosition = pos;
    }
    return {
      messages: kept.map(([, m]) => m),
      coverage: nextPosition !== undefined && kept.length < limit ? "partial" : "thread_messages",
      nextPosition,
    };
  }

  /** Send a text reply once with a deterministic CID (command 5), preserving both root and selected parent IDs. */
  async sendReply(
    chatId: string,
    rootId: string,
    cid: string,
    segments: RichSegment[],
    inThread: boolean,
    signal?: AbortSignal,
    parentId = rootId,
    opts?: { deferCookiePersist?: boolean },
  ): Promise<WebMessage> {
    const packet = encodeReplyPacket(chatId, rootId, cid, segments, inThread, parentId);
    const data = await this.gateway(CMD_SEND_MESSAGE, undefined, {
      cid,
      packet,
      signal,
      deferCookiePersist: opts?.deferCookiePersist,
    });
    const resp = parseProto(data, MAX_WIRE_BYTES);
    const created = decodeMessage(resp.bytes(1), this.ownerId);
    if (!created.id) {
      throw new Error("个人 Web 回复未返回消息 ID");
    }
    return created;
  }

  /** Independent readback verification for an already-created reply ID. */
  async verifyReplyReadback(params: {
    replyId: string;
    chatId: string;
    rootId: string;
    parentId: string;
    cid: string;
    text: string;
    format?: "markdown" | "plain";
    mentions?: readonly MentionInput[];
    threaded: boolean;
    signal?: AbortSignal;
  }): Promise<VerifiedReplyResult> {
    const built = buildRichText(params.text, { format: params.format, mentions: params.mentions });
    const readback = await this.readMessage(params.replyId, params.signal);
    const textMatches =
      richTextReadbackMatches(built.plainText, built.mentions, readback.text, readback.mentions);
    const verified =
      readback.id === params.replyId &&
      readback.senderType === USER_SENDER_TYPE &&
      readback.actorId === this.ownerId &&
      readback.conversationId === params.chatId &&
      readback.rootId === params.rootId &&
      readback.parentId === params.parentId &&
      readback.cid === params.cid &&
      (!params.threaded || (!!readback.threadId && !readback.sendToChat)) &&
      textMatches;
    if (!verified) {
      throw new Error("个人 Web 回复回读校验未通过（消息身份、父消息或正文不一致）");
    }
    return {
      replyId: readback.id,
      rootId: params.rootId,
      parentId: params.parentId,
      threadId: readback.threadId,
      verified: true,
    };
  }

  /**
   * Verified personal reply (used only after explicit human confirmation of a draft):
   *   1. Pre-send check: reads the original message to confirm it still exists and is usable.
   *   2. Reads live chat kind & mode to determine explicit thread reply flag.
   *   3. Sends ONCE with fixed CID, preserving both rootId and parentId.
   *   4. Independent readback check verifying owner, chat, root, parent, CID, and text.
   */
  async sendVerifiedReply(
    input: VerifiedReplyInput,
    hooks?: {
      onPolicyCheck?: (meta: { original: WebMessage; chat: ChatMeta }) => Promise<void> | void;
      onBeforeSend?: (meta: { rootId: string; parentId: string; threaded: boolean; original: WebMessage; chat: ChatMeta }) => Promise<void> | void;
      onCreated?: (meta: { replyId: string; rootId: string; parentId: string; threaded: boolean }) => void;
    },
  ): Promise<VerifiedReplyResult> {
    const normalizeText = (s: string) => s.replace(/\r\n/g, "\n").trim();
    const text = normalizeText(input.text);
    if (!text) throw new Error("回复内容不能为空");

    const original = await this.readMessage(input.messageId, input.signal);
    if (original.conversationId !== input.chatId) {
      throw new Error("原消息所属会话与草稿目标不一致，拒绝发送");
    }
    if (!isUsableWebMessage(original)) {
      throw new UnusableOriginalMessageError("实时回读原消息已不可用（可能已被撤回、编辑为空或转为不支持类型），已中止发送");
    }
    if (input.requireMentionOwnerId) {
      const liveAtMe =
        original.actorId !== input.requireMentionOwnerId &&
        original.mentions.some((m) => m.id === input.requireMentionOwnerId);
      if (!liveAtMe) {
        throw new Error("实时回读原消息已不再 @本人（可能已被编辑移除 @mention），已中止发送");
      }
    }
    const originalRoot = original.rootId || original.id;
    if (input.rootId && input.rootId !== originalRoot && input.rootId !== original.id) {
      throw new Error("原消息根话题与草稿记录不一致，拒绝发送");
    }

    const chat = await this.readChat(input.chatId, { signal: input.signal, force: true });
    await hooks?.onPolicyCheck?.({ original, chat });
    const group = isGroupChat(chat.kind);
    if (!group && chat.kind !== CHAT_KIND_P2P) {
      throw new Error(`不支持的个人会话类型：${chat.kind}`);
    }
    if (!chat.writable) {
      throw new ChatNotWritableError(input.chatId);
    }
    const topicChat = isTopicChat(chat.kind, chat.mode);
    if (input.inThread === false) {
      if (topicChat) {
        throw new InvalidReplyModeError("目标会话为话题群，不支持主窗口引用模式回复，请使用话题内回复或省略回复模式");
      }
      if (isInThreadMessage(original)) {
        throw new InvalidReplyModeError("目标消息位于话题内，不支持以主窗口引用模式回复，请使用话题内回复");
      }
    }
    const inThread = topicChat ? false : (input.inThread ?? replyInThread(chat.kind, chat.mode));
    const { rootId: actualRoot, parentId: actualParent } = resolveReplyTarget(original, inThread);
    if (input.rootId && input.rootId !== originalRoot && input.rootId !== actualRoot) {
      throw new Error("原消息根话题与草稿记录不一致，拒绝发送");
    }
    const threaded = topicChat || inThread;
    const built = buildRichText(text, { format: input.format, mentions: input.mentions });

    await hooks?.onBeforeSend?.({ rootId: actualRoot, parentId: actualParent, threaded, original, chat });
    const created = await this.sendReply(input.chatId, actualRoot, input.cid, built.segments, inThread, input.signal, actualParent, {
      deferCookiePersist: true,
    });
    hooks?.onCreated?.({ replyId: created.id, rootId: actualRoot, parentId: actualParent, threaded });
    this.flushPendingCookies();

    return this.verifyReplyReadback({
      replyId: created.id,
      chatId: input.chatId,
      rootId: actualRoot,
      parentId: actualParent,
      cid: input.cid,
      text,
      format: input.format,
      mentions: input.mentions,
      threaded,
      signal: input.signal,
    });
  }

  /** Send a top-level text or post message once with a deterministic CID (command 5). */
  async sendMessage(
    chatId: string,
    cid: string,
    segments: RichSegment[],
    opts?: { post?: boolean; title?: string; signal?: AbortSignal; deferCookiePersist?: boolean },
  ): Promise<WebMessage> {
    const packet = encodeMessagePacket({
      chatId,
      cid,
      segments,
      post: opts?.post,
      title: opts?.title,
    });
    const data = await this.gateway(CMD_SEND_MESSAGE, undefined, {
      cid,
      packet,
      signal: opts?.signal,
      deferCookiePersist: opts?.deferCookiePersist,
    });
    const resp = parseProto(data, MAX_WIRE_BYTES);
    const created = decodeMessage(resp.bytes(1), this.ownerId);
    if (!created.id) {
      throw new Error("个人 Web 发送消息未返回消息 ID");
    }
    return created;
  }

  /** Independent readback verification for an already-created top-level text/post message. */
  async verifyMessageReadback(params: {
    messageId: string;
    chatId: string;
    cid: string;
    text: string;
    format?: "markdown" | "plain";
    mentions?: readonly MentionInput[];
    title?: string;
    expectedType?: "text" | "post";
    signal?: AbortSignal;
  }): Promise<VerifiedMessageResult> {
    const title = (params.title ?? "").trim();
    const prefix = title ? `${title}\n` : "";
    const built = buildRichText(params.text, { format: params.format, mentions: params.mentions });
    const expectedBody = built.plainText.replace(/\r\n/g, "\n").replace(/\n+$/, "");
    const expectedText = prefix + expectedBody;
    const expectedMentions = prefix
      ? built.mentions.map((m) => ({ ...m, start: m.start + prefix.length, end: m.end + prefix.length }))
      : built.mentions;
    const readback = await this.readMessage(params.messageId, params.signal);
    const actualType = readback.messageType === "post" ? "post" : readback.messageType === "text" ? "text" : "";
    const typeOk =
      actualType !== "" &&
      (!params.expectedType || actualType === params.expectedType) &&
      (!title || actualType === "post");
    const rootOk = readback.rootId === "" || readback.rootId === params.messageId;
    const textMatches = richTextReadbackMatches(expectedText, expectedMentions, readback.text, readback.mentions);
    const verified =
      readback.id === params.messageId &&
      readback.senderType === USER_SENDER_TYPE &&
      readback.actorId === this.ownerId &&
      readback.conversationId === params.chatId &&
      rootOk &&
      readback.parentId === "" &&
      readback.cid === params.cid &&
      typeOk &&
      textMatches;
    if (!verified) {
      throw new Error("个人 Web 消息回读校验未通过（消息身份、类型或正文不一致）");
    }
    return {
      messageId: readback.id,
      rootId: readback.rootId,
      parentId: "",
      threadId: readback.threadId,
      messageType: actualType,
      verified: true,
    };
  }

  /**
   * Verified personal top-level message / topic post send:
   *   1. Reads live chat metadata (`force: true`), invokes policy hook, and enforces writability.
   *   2. Selects MSG_POST automatically for topic chats or titled posts, otherwise MSG_TEXT.
   *   3. Sends ONCE with fixed CID, flushes rotated cookies, and runs independent readback verification.
   */
  async sendVerifiedMessage(
    input: VerifiedMessageInput,
    hooks?: {
      onPolicyCheck?: (meta: { chat: ChatMeta }) => Promise<void> | void;
      onBeforeSend?: (meta: { chat: ChatMeta; messageType: "text" | "post" }) => Promise<void> | void;
      onCreated?: (meta: { messageId: string; rootId: string; threadId: string; messageType: "text" | "post" }) => void;
    },
  ): Promise<VerifiedMessageResult> {
    const normalizeText = (s: string) => s.replace(/\r\n/g, "\n").trim();
    const text = normalizeText(input.text);
    if (!text) throw new Error("消息内容不能为空");
    const title = (input.title ?? "").trim();
    if (/[\r\n]/.test(title)) {
      throw new Error("帖子标题不能包含换行符");
    }
    if (input.post === false && title) {
      throw new Error("指定帖子标题时不能将 post 设为 false");
    }

    const chat = await this.readChat(input.chatId, { signal: input.signal, force: true });
    await hooks?.onPolicyCheck?.({ chat });
    const group = isGroupChat(chat.kind);
    if (!group && chat.kind !== CHAT_KIND_P2P) {
      throw new Error(`不支持的个人会话类型：${chat.kind}`);
    }
    if (!chat.writable) {
      throw new ChatNotWritableError(input.chatId);
    }

    const usePost = input.post !== undefined ? input.post : Boolean(title) || isTopicChat(chat.kind, chat.mode);
    const messageType: "text" | "post" = usePost ? "post" : "text";
    const built = buildRichText(text, { format: input.format, mentions: input.mentions });

    await hooks?.onBeforeSend?.({ chat, messageType });
    const created = await this.sendMessage(input.chatId, input.cid, built.segments, {
      post: usePost,
      title,
      signal: input.signal,
      deferCookiePersist: true,
    });
    hooks?.onCreated?.({
      messageId: created.id,
      rootId: created.rootId,
      threadId: created.threadId,
      messageType,
    });
    this.flushPendingCookies();

    return this.verifyMessageReadback({
      messageId: created.id,
      chatId: input.chatId,
      cid: input.cid,
      text,
      format: input.format,
      mentions: input.mentions,
      title,
      expectedType: messageType,
      signal: input.signal,
    });
  }

  /** Add an emoji reaction to a native message (command 25: reactions.PutReactionRequest). */
  async putReaction(messageId: string, reactionType: string, signal?: AbortSignal): Promise<VerifiedReactionResult> {
    const req = encodePutReactionPayload(messageId, reactionType);
    const data = await this.gateway(CMD_PUT_REACTION, req, { signal, allowEmptyPayload: true });
    const count = data.length > 0 ? parseProto(data, MAX_WIRE_BYTES).int32(1) : 0;
    return { count };
  }

  /** Remove an emoji reaction from a native message (command 26: reactions.DeleteReactionRequest). */
  async deleteReaction(messageId: string, reactionType: string, signal?: AbortSignal): Promise<VerifiedReactionResult> {
    const req = encodeDeleteReactionPayload(messageId, reactionType);
    const data = await this.gateway(CMD_DELETE_REACTION, req, { signal, allowEmptyPayload: true });
    const count = data.length > 0 ? parseProto(data, MAX_WIRE_BYTES).int32(1) : 0;
    return { count };
  }

  private async verifyReactionTarget(
    input: VerifiedReactionInput,
    actionLabel: string,
    requireWritable: boolean,
    hooks?: {
      onBeforeSend?: (meta: { original: WebMessage; chat: ChatMeta }) => Promise<void> | void;
    },
  ): Promise<string> {
    const reactionType = input.reactionType.trim();
    if (!reactionType) throw new Error("表情类型不能为空");

    const original = await this.readMessage(input.messageId, input.signal);
    if (original.conversationId !== input.chatId) {
      throw new Error(`原消息所属会话与目标不一致，拒绝${actionLabel}`);
    }
    if (!isUsableWebMessage(original)) {
      throw new UnusableOriginalMessageError(`实时回读原消息已不可用（可能已被撤回、编辑为空或转为不支持类型），已中止${actionLabel}`);
    }

    const chat = await this.readChat(input.chatId, { signal: input.signal, force: true });
    await hooks?.onBeforeSend?.({ original, chat });
    const group = isGroupChat(chat.kind);
    if (!group && chat.kind !== CHAT_KIND_P2P) {
      throw new Error(`不支持的个人会话类型：${chat.kind}`);
    }
    if (requireWritable && !chat.writable) {
      throw new ChatNotWritableError(input.chatId);
    }

    return reactionType;
  }

  /**
   * Verified personal reaction:
   *   1. Pre-send check: reads the original message to confirm it still exists, belongs to chatId, and is usable.
   *   2. Reads live chat metadata (`force: true`) so caller can enforce deny/mute rules against the latest chat name.
   *   3. Sends command 25 (`reactions.PutReactionRequest`).
   */
  async sendVerifiedReaction(
    input: VerifiedReactionInput,
    hooks?: {
      onBeforeSend?: (meta: { original: WebMessage; chat: ChatMeta }) => Promise<void> | void;
    },
  ): Promise<VerifiedReactionResult> {
    const reactionType = await this.verifyReactionTarget(input, "添加表情回应", true, hooks);
    return this.putReaction(input.messageId, reactionType, input.signal);
  }

  /**
   * Verified personal reaction removal:
   *   Same pre-send message & live chat verification as sendVerifiedReaction, then sends command 26 (`reactions.DeleteReactionRequest`).
   */
  async deleteVerifiedReaction(
    input: VerifiedReactionInput,
    hooks?: {
      onBeforeSend?: (meta: { original: WebMessage; chat: ChatMeta }) => Promise<void> | void;
    },
  ): Promise<VerifiedReactionResult> {
    const reactionType = await this.verifyReactionTarget(input, "撤回表情回应", false, hooks);
    return this.deleteReaction(input.messageId, reactionType, input.signal);
  }

  // ───────── Native Media Upload / Send / Download ─────────

  /** Send an uploaded native image/file resource once with a deterministic CID (command 5). */
  async sendResourceMessage(
    chatId: string,
    rootId: string,
    cid: string,
    resource: Pick<WebResource, "key" | "name" | "mime" | "size"> & { kind: "image" | "file" },
    inThread: boolean,
    signal?: AbortSignal,
    parentId = rootId,
    opts?: { deferCookiePersist?: boolean },
  ): Promise<WebMessage> {
    if (!resource.key || (resource.kind !== "image" && resource.kind !== "file")) {
      throw new MediaValidationError("无效的原生媒体资源（缺少 key 或类型不支持）");
    }
    const packet = encodeResourceReplyPacket(chatId, rootId, cid, resource, inThread, parentId);
    const data = await this.gateway(CMD_SEND_MESSAGE, undefined, {
      cid,
      packet,
      signal,
      deferCookiePersist: opts?.deferCookiePersist,
    });
    const resp = parseProto(data, MAX_WIRE_BYTES);
    const created = decodeMessage(resp.bytes(1), this.ownerId);
    if (!created.id) {
      throw new Error("个人 Web 媒体消息未返回消息 ID");
    }
    return created;
  }

  /** Independent readback verification for a sent image/file message. */
  async verifyMediaReadback(params: {
    messageId: string;
    chatId: string;
    rootId: string;
    parentId: string;
    cid: string;
    expectedKind: "image" | "file";
    expectedKey: string;
    threaded: boolean;
    size: number;
    sha256: string;
    signal?: AbortSignal;
  }): Promise<VerifiedMediaResult> {
    const readback = await this.readMessage(params.messageId, params.signal);
    const hasExpectedResource = readback.resources.some(
      (r) => r.kind === params.expectedKind && r.key === params.expectedKey,
    );
    const rootOk = params.rootId ? readback.rootId === params.rootId : true;
    const parentOk = params.parentId ? readback.parentId === params.parentId : readback.parentId === "";
    const verified =
      readback.id === params.messageId &&
      readback.senderType === USER_SENDER_TYPE &&
      readback.actorId === this.ownerId &&
      readback.conversationId === params.chatId &&
      rootOk &&
      parentOk &&
      readback.cid === params.cid &&
      (!params.threaded || (!!readback.threadId && !readback.sendToChat)) &&
      hasExpectedResource;
    if (!verified) {
      throw new Error("个人 Web 媒体消息回读校验未通过（消息身份、父消息或资源键不一致）");
    }
    return {
      messageId: readback.id,
      rootId: readback.rootId || params.rootId,
      parentId: readback.parentId || params.parentId,
      threadId: readback.threadId,
      resourceKey: params.expectedKey,
      mediaKind: params.expectedKind,
      size: params.size,
      sha256: params.sha256,
      verified: true,
    };
  }

  /**
   * Verified personal media upload + send:
   *   1. Validates bytes/filename/image dimensions locally.
   *   2. Optionally verifies replyTo message, then reads live chat metadata (`force: true`), invokes policy hook, and enforces writability.
   *   3. Uploads bytes via `/uni_api/upload/*` and immediately downloads back to verify byte-for-byte integrity BEFORE marking send-in-flight.
   *   4. Calls `onBeforeSend`, sends ONCE via command 5 with fixed CID, calls `onCreated`, flushes rotated cookies, and runs independent readback verification.
   */
  async sendVerifiedMedia(
    input: VerifiedMediaInput,
    hooks?: {
      onPolicyCheck?: (meta: { chat: ChatMeta; original?: WebMessage }) => Promise<void> | void;
      onBeforeSend?: (meta: {
        rootId: string;
        parentId: string;
        threaded: boolean;
        chat: ChatMeta;
        original?: WebMessage;
        resourceKey: string;
      }) => Promise<void> | void;
      onCreated?: (meta: {
        messageId: string;
        rootId: string;
        parentId: string;
        threaded: boolean;
        resourceKey: string;
      }) => void;
    },
  ): Promise<VerifiedMediaResult> {
    const validated = validateUploadMedia({ kind: input.mediaKind, name: input.name, data: input.data });
    const sha256 = crypto.createHash("sha256").update(input.data).digest("hex");

    let original: WebMessage | undefined;
    let originalRoot = "";
    let actualRoot = "";
    let actualParent = "";
    const replyTo = input.replyTo?.trim() ?? "";
    const requestedRoot = input.rootId?.trim() ?? "";
    if (replyTo) {
      original = await this.readMessage(replyTo, input.signal);
      if (original.conversationId !== input.chatId) {
        throw new Error("原消息所属会话与目标不一致，拒绝发送媒体");
      }
      if (!isUsableWebMessage(original)) {
        throw new UnusableOriginalMessageError("实时回读原消息已不可用（可能已被撤回或转为不支持类型），已中止发送媒体");
      }
      originalRoot = original.rootId || original.id;
      if (requestedRoot && requestedRoot !== originalRoot && requestedRoot !== original.id) {
        throw new Error("原消息根话题与请求记录不一致，拒绝发送媒体");
      }
    } else if (requestedRoot) {
      throw new MediaValidationError("未指定 reply_to 时不能单独指定 root_id");
    }

    const chat = await this.readChat(input.chatId, { signal: input.signal, force: true });
    await hooks?.onPolicyCheck?.({ chat, original });
    const group = isGroupChat(chat.kind);
    if (!group && chat.kind !== CHAT_KIND_P2P) {
      throw new Error(`不支持的个人会话类型：${chat.kind}`);
    }
    if (!chat.writable) {
      throw new ChatNotWritableError(input.chatId);
    }

    const topicChat = isTopicChat(chat.kind, chat.mode);
    if (original && input.inThread === false) {
      if (topicChat) {
        throw new InvalidReplyModeError("目标会话为话题群，不支持主窗口引用模式回复，请使用话题内回复或省略回复模式");
      }
      if (isInThreadMessage(original)) {
        throw new InvalidReplyModeError("目标消息位于话题内，不支持以主窗口引用模式回复，请使用话题内回复");
      }
    }
    const inThread = original ? (topicChat ? false : (input.inThread ?? replyInThread(chat.kind, chat.mode))) : false;
    if (original) {
      const target = resolveReplyTarget(original, inThread);
      actualRoot = target.rootId;
      actualParent = target.parentId;
      if (requestedRoot && requestedRoot !== originalRoot && requestedRoot !== actualRoot) {
        throw new Error("原消息根话题与请求记录不一致，拒绝发送媒体");
      }
    }
    const threaded = !!actualRoot && (topicChat || inThread);

    const uploaded = await uploadNativeResource(this.jar, this.endpoints, validated, input.data, { signal: input.signal });
    const downloaded = await downloadNativeResource(this.jar, this.endpoints, uploaded, { signal: input.signal });
    if (!downloaded.equals(input.data)) {
      throw new WebHttpError("http_error", "原生媒体上传后回读内容与本地不一致，已中止发送");
    }

    await hooks?.onBeforeSend?.({
      rootId: actualRoot,
      parentId: actualParent,
      threaded,
      chat,
      original,
      resourceKey: uploaded.key,
    });
    const created = await this.sendResourceMessage(
      input.chatId,
      actualRoot,
      input.cid,
      uploaded,
      inThread,
      input.signal,
      actualParent,
      { deferCookiePersist: true },
    );
    hooks?.onCreated?.({
      messageId: created.id,
      rootId: actualRoot,
      parentId: actualParent,
      threaded,
      resourceKey: uploaded.key,
    });
    this.flushPendingCookies();

    return this.verifyMediaReadback({
      messageId: created.id,
      chatId: input.chatId,
      rootId: actualRoot,
      parentId: actualParent,
      cid: input.cid,
      expectedKind: input.mediaKind,
      expectedKey: uploaded.key,
      threaded,
      size: input.data.length,
      sha256,
      signal: input.signal,
    });
  }

  /**
   * Verified native media download:
   *   Reads the target message first to confirm owner & chat scope and declared byte bound (<= 8 MiB),
   *   then downloads original bytes from fixed protocol endpoint and returns verified SHA-256.
   */
  async downloadVerifiedMedia(
    chatId: string,
    messageId: string,
    signal?: AbortSignal,
    opts: { resourceKey?: string } = {},
  ): Promise<DownloadedMediaResult> {
    const msg = await this.readMessage(messageId, signal);
    if (msg.id !== messageId || msg.conversationId !== chatId || msg.ownerId !== this.ownerId) {
      throw new MessageScopeMismatchError();
    }
    const wantedKey = opts.resourceKey?.trim() ?? "";
    const res = wantedKey
      ? msg.resources.find((r) => (r.kind === "image" || r.kind === "file") && r.key === wantedKey)
      : msg.resources.find((r) => r.kind === "image" || r.kind === "file");
    if (!res || !res.key) {
      if (wantedKey) {
        throw new MessageNotFoundError(`${messageId}:${wantedKey}`);
      }
      throw new MediaSizeUnknownError();
    }

    let data: Buffer;
    let mime = res.mime;
    if (Number.isSafeInteger(res.size) && res.size > 0 && res.size <= MAX_MEDIA_BYTES) {
      data = await downloadNativeResource(this.jar, this.endpoints, res, { signal });
    } else if (res.size === 0 && res.kind === "image" && msg.kind !== MSG_IMAGE) {
      // 富文本（MSG_POST / MSG_TEXT / MSG_CARD）内嵌 TAG_IMAGE 在飞书 protobuf 中不携带 size，
      // 改用受 MAX_MEDIA_BYTES (8 MiB) 硬顶约束的 Range 下载，并经下载侧魔数校验确认确为合法图片（支持 PNG/JPEG/GIF/WebP 且无 25Mpx 上传像素限制）。
      const chunks: Buffer[] = [];
      let offset = 0;
      let total = -1;
      for (let round = 0; round < 64; round++) {
        const limit = total > 0 ? Math.min(MAX_MEDIA_BYTES - offset, total - offset) : MAX_MEDIA_BYTES;
        if (limit <= 0) break;
        let part: Awaited<ReturnType<typeof downloadNativeResourceRange>>;
        try {
          part = await downloadNativeResourceRange(
            this.jar,
            this.endpoints,
            res,
            { offset, limit, maxTotal: MAX_MEDIA_BYTES },
            { signal },
          );
        } catch (err) {
          if (err instanceof WebHttpError && /响应体超过上限/.test(err.message)) {
            throw new MediaSizeUnknownError(`原生内嵌图片体积超过上限 (${MAX_MEDIA_BYTES} bytes)`);
          }
          throw err;
        }
        if (total < 0) total = part.total;
        else if (part.total !== total) {
          throw new WebHttpError("http_error", "原生内嵌图片分块下载总大小发生变化，已中止");
        }
        if (part.data.length === 0) break;
        chunks.push(part.data);
        offset += part.data.length;
        if (offset >= total) break;
      }
      if (total <= 0 || offset !== total) {
        throw new WebHttpError("http_error", `原生内嵌图片下载不完整 (got=${offset}, want=${total})`);
      }
      data = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, total);
      const detectedMime = detectDownloadedImageMime(data);
      if (!detectedMime) {
        throw new MediaValidationError("原生内嵌图片内容未通过图片格式校验（仅支持 PNG / JPEG / GIF / WebP）");
      }
      mime = detectedMime;
    } else {
      throw new MediaSizeUnknownError();
    }

    this.flushVerifiedCookiesBestEffort();
    const sha256 = crypto.createHash("sha256").update(data).digest("hex");
    if (!mime && res.kind === "image") {
      mime = detectDownloadedImageMime(data) ?? "";
    }
    return {
      data,
      size: data.length,
      sha256,
      kind: res.kind,
      name: res.name,
      mime,
    };
  }

  // ───────── Frontier WSS Push Listener ─────────

  async buildSocketUrl(signal?: AbortSignal): Promise<string> {
    this.refreshDeviceIdFromJar();
    for (let attempt = 0; attempt < 2; attempt++) {
      const requestedDeviceId = this.deviceId;
      const url = `${this.endpoints.ticketUrl}?local_device_id=${encodeURIComponent(requestedDeviceId)}`;
      const res = await fetchWithJar(this.jar, {
        method: "GET",
        url,
        headers: authenticatedHeaders(this.jar, this.endpoints, url),
        signal,
        allowInsecureHttp: this.endpoints.allowInsecureHttp,
        extraAllowedHosts: this.endpoints.extraAllowedHosts,
      });
      if (res.status === 401 || res.status === 403) {
        throw new WebHttpError("credential_denied", `获取长连接票据鉴权失败 (HTTP ${res.status})`, res.status);
      }
      if (res.status !== 200) {
        this.flushVerifiedCookiesBestEffort();
        throw new WebHttpError("http_error", `获取长连接票据失败 (HTTP ${res.status})`, res.status);
      }
      let parsed: { code?: number; ticket?: string };
      try {
        parsed = JSON.parse(res.body.toString("utf8")) as typeof parsed;
      } catch {
        this.flushVerifiedCookiesBestEffort();
        throw new WebHttpError("http_error", "长连接票据响应不可解析");
      }
      if (typeof parsed.code === "number" && parsed.code !== 0) {
        this.flushVerifiedCookiesBestEffort();
        throw new WebHttpError("http_error", `长连接票据服务返回异常 (code=${parsed.code})`);
      }
      if (!parsed.ticket) {
        this.flushVerifiedCookiesBestEffort();
        throw new WebHttpError("http_error", "长连接票据暂不可用");
      }
      if (res.cookiesUpdated || this.jar.hasDirtyUpdates()) {
        if (!this.notifySessionConfirmed()) {
          throw new WebHttpError("aborted", "本地凭据已被登出或更新");
        }
      }
      this.refreshDeviceIdFromJar();
      if (this.deviceId && this.deviceId !== requestedDeviceId && attempt === 0) {
        continue;
      }
      const effectiveDeviceId = requestedDeviceId;
      const accessKey = crypto
        .createHash("md5")
        .update(`2${this.appKey}${effectiveDeviceId}${ACCESS_KEY_SALT}`)
        .digest("hex");

      const wsUrl = new URL(this.endpoints.websocketUrl);
      const params: [string, string][] = [
        ["aid", "1"],
        ["fpid", "2"],
        ["ticket", parsed.ticket],
        ["device_id", effectiveDeviceId],
        ["access_key", accessKey],
        ["request_id", randomRequestId()],
        ["accept_encoding", "gzip"],
        ["sdk_version", WEB_SDK_VERSION],
        ["version_code", WEB_SDK_VERSION],
        ["type", "sdk_main"],
        ["terminal_type", "2"],
        ["lark_version", WEB_LARK_VERSION],
        ["net_status", "5"],
        ["lark_env", "online"],
      ];
      for (const [k, v] of params) wsUrl.searchParams.set(k, v);
      return wsUrl.toString();
    }
    throw new WebHttpError("http_error", "长连接票据设备标识持续变化，暂不可用");
  }

  /**
   * Run the persistent Frontier WSS listener loop until `signal` aborts or 3 consecutive
   * credential denials confirm sign-out (`needs_login`).
   */
  async listen(params: {
    signal: AbortSignal;
    onMessage: (msg: WebMessage) => Promise<void> | void;
    onReaction?: (change: WebReactionChange, signal: AbortSignal) => Promise<void> | void;
    shouldDeliverInvalid?: (msg: WebMessage) => boolean;
    onState?: (state: ListenerState, detail?: string) => void;
    onWarn?: (message: string) => void;
  }): Promise<void> {
    const retry = new SessionRetryPolicy(
      this.opts.reconnectBaseMs,
      this.opts.reconnectCeilingMs,
      this.opts.sessionDenialThreshold,
      this.opts.sessionDenialRetryMs,
    );
    const report = (state: ListenerState, detail?: string) => {
      try {
        params.onState?.(state, detail);
      } catch {
        // ignore observer failure
      }
    };

    while (!params.signal.aborted) {
      report("connecting");
      let listeningSince = 0;
      const observeState = (s: ListenerState, detail?: string) => {
        if (s === "listening" && !listeningSince) listeningSince = Date.now();
        report(s, detail);
      };

      try {
        await this.listenOnce(
          params.signal,
          params.onMessage,
          observeState,
          params.onWarn,
          params.shouldDeliverInvalid,
          params.onReaction,
        );
        if (params.signal.aborted) break;
      } catch (err) {
        if (params.signal.aborted || isAborted(err)) break;
        if (listeningSince && Date.now() - listeningSince >= this.opts.sessionHealthyAfterMs) {
          retry.markHealthy();
        }
        const decision = retry.next(err);
        const msg = err instanceof Error ? err.message : String(err);
        report(decision.state, msg);
        if (decision.giveUp) {
          throw new SessionNeedsLoginError(msg, err instanceof WebHttpError ? err.status : undefined, err);
        }
        try {
          await sleep(decision.waitMs, params.signal);
        } catch {
          break;
        }
      }
    }
    report("stopped");
  }

  private async listenOnce(
    outerSignal: AbortSignal,
    onMessage: (msg: WebMessage) => Promise<void> | void,
    onState: (state: ListenerState, detail?: string) => void,
    onWarn?: (message: string) => void,
    shouldDeliverInvalid?: (msg: WebMessage) => boolean,
    onReaction?: (change: WebReactionChange, signal: AbortSignal) => Promise<void> | void,
  ): Promise<void> {
    await this.verifyOwner(outerSignal);
    if (!this.notifySessionConfirmed()) {
      throw new WebHttpError("aborted", "本地凭据已被登出或更新");
    }
    const wsAddress = await this.buildSocketUrl(outerSignal);

    const ws = await BinaryWebSocket.dial(wsAddress, {
      headers: {
        "User-Agent": WEB_USER_AGENT,
        Origin: this.endpoints.messengerOrigin,
      },
      maxQueueBytes: this.maxQueueBytes,
      ...(!this.endpoints.allowInsecureHttp ? { lookup: publicOnlyLookup } : {}),
      signal: outerSignal,
    });

    const loopCtrl = new AbortController();
    const onOuterAbort = () => {
      loopCtrl.abort();
      ws.close();
    };
    outerSignal.addEventListener("abort", onOuterAbort, { once: true });

    // Heartbeat loop (25s)
    const hbTimer = setInterval(() => {
      const hbFrame = encodeFrame(encodePacket(CMD_HEARTBEAT, undefined, ""));
      void ws.writeBinary(hbFrame, 15_000, loopCtrl.signal).catch(() => {
        ws.close();
      });
    }, this.opts.heartbeatIntervalMs);
    hbTimer.unref?.();

    // Session keepalive loop (30m): touches profile so rotated cookies are persisted
    let keepaliveFatal: Error | null = null;
    let keepaliveInFlight = false;
    const kaTimer = setInterval(() => {
      if (keepaliveInFlight || loopCtrl.signal.aborted) return;
      keepaliveInFlight = true;
      void (async () => {
        try {
          const p = await readNativeProfile(this.jar, this.endpoints, { signal: loopCtrl.signal });
          if (p.id !== this.ownerId) {
            keepaliveFatal = new WebHttpError("credential_denied", "保活核验发现个人 Web 账号与已授权账号不一致");
            ws.close();
            return;
          }
          if (p.name) this.ownerName = p.name;
          if (!this.notifySessionConfirmed()) {
            keepaliveFatal = new WebHttpError("aborted", "本地凭据已被登出或更新");
            ws.close();
          }
        } catch (err: unknown) {
          if (isCredentialDenied(err)) {
            keepaliveFatal = err as Error;
            ws.close();
          } else if (!loopCtrl.signal.aborted && this.jar.hasDirtyUpdates()) {
            this.flushVerifiedCookiesBestEffort();
          }
        } finally {
          keepaliveInFlight = false;
        }
      })();
    }, this.opts.keepaliveIntervalMs);
    kaTimer.unref?.();

    let publicationBlocked = false;
    let malformedReported = false;
    const reactionQueue: WebReactionChange[] = [];
    let drainingReactions = false;
    const drainReactionQueue = () => {
      if (drainingReactions || !onReaction) return;
      drainingReactions = true;
      void (async () => {
        try {
          while (reactionQueue.length > 0 && !loopCtrl.signal.aborted) {
            const current = reactionQueue.shift()!;
            const cbCtrl = new AbortController();
            const onLoopAbort = () => cbCtrl.abort();
            const timer = setTimeout(() => cbCtrl.abort(), REACTION_HANDLER_TIMEOUT_MS);
            timer.unref?.();
            loopCtrl.signal.addEventListener("abort", onLoopAbort, { once: true });
            try {
              await onReaction(current, cbCtrl.signal);
            } catch (err) {
              if (!loopCtrl.signal.aborted) {
                onWarn?.(`处理个人表情推送失败：${err instanceof Error ? err.message : String(err)}`);
              }
            } finally {
              clearTimeout(timer);
              loopCtrl.signal.removeEventListener("abort", onLoopAbort);
            }
          }
        } finally {
          drainingReactions = false;
          if (reactionQueue.length > 0 && !loopCtrl.signal.aborted) {
            drainReactionQueue();
          }
        }
      })();
    };

    try {
      onState("listening");
      while (!loopCtrl.signal.aborted) {
        const frame = await ws.read(this.opts.socketIdleTimeoutMs, loopCtrl.signal);
        if (keepaliveFatal) throw keepaliveFatal;
        if (frame.kind !== "binary") continue;

        let packet: ReturnType<typeof decodeFrame>;
        try {
          packet = decodeFrame(frame.data);
        } catch (err) {
          if (!malformedReported) {
            malformedReported = true;
            onWarn?.(`忽略畸形个人 Web 推送帧：${err instanceof Error ? err.message : String(err)}`);
          }
          continue;
        }
        malformedReported = false;

        if (packet.uint(3) === CMD_PUSH_PACKET) {
          const delivered = await this.handlePush(
            packet.bytes(5),
            loopCtrl.signal,
            onMessage,
            onWarn,
            shouldDeliverInvalid,
          );
          if (!delivered) {
            if (loopCtrl.signal.aborted) break;
            if (!publicationBlocked) {
              publicationBlocked = true;
              onState("publication_blocked", "消息写入本地存储失败，暂缓 ACK 等待重试");
            }
            continue;
          }
          if (publicationBlocked) {
            publicationBlocked = false;
            onState("listening");
          }
        } else if (packet.uint(3) === CMD_REACTION_PUSH && onReaction) {
          let change: WebReactionChange | undefined;
          try {
            change = decodeReactionPush(packet, this.ownerId);
          } catch (err) {
            onWarn?.(`跳过无法解码的个人表情推送：${err instanceof Error ? err.message : String(err)}`);
          }
          if (change) {
            if (reactionQueue.length >= MAX_REACTION_QUEUE) {
              onWarn?.(`个人表情推送队列已满（${MAX_REACTION_QUEUE}），丢弃过载表情事件`);
            } else {
              reactionQueue.push(change);
              drainReactionQueue();
            }
          }
        }

        const sid = packet.str(1);
        if (sid) {
          await ws.writeBinary(encodeAckFrame(sid), 15_000, loopCtrl.signal);
        }
      }
      if (keepaliveFatal) throw keepaliveFatal;
    } catch (err) {
      if (keepaliveFatal) throw keepaliveFatal;
      throw err;
    } finally {
      clearInterval(hbTimer);
      clearInterval(kaTimer);
      outerSignal.removeEventListener("abort", onOuterAbort);
      loopCtrl.abort();
      ws.close();
    }
  }

  private async handlePush(
    payload: Buffer,
    signal: AbortSignal,
    onMessage: (msg: WebMessage) => Promise<void> | void,
    onWarn?: (message: string) => void,
    shouldDeliverInvalid?: (msg: WebMessage) => boolean,
  ): Promise<boolean> {
    let push: ReturnType<typeof parseProto>;
    try {
      push = parseProto(payload, MAX_WIRE_BYTES);
    } catch (err) {
      // 整包解析失败重试也不会成功，记录后照常 ACK；不 ACK 只留给真正的落库失败
      onWarn?.(`推送载荷解析失败（已跳过并 ACK）：${err instanceof Error ? err.message : String(err)}`);
      return true;
    }

    let rejected = false;
    for (const entry of push.allBytes(1)) {
      if (signal.aborted) return false;
      let msg: WebMessage;
      try {
        const pair = parseProto(entry, MAX_WIRE_BYTES);
        const rawMsg = pair.bytes(2);
        try {
          msg = decodeMessage(rawMsg, this.ownerId);
        } catch (decodeErr) {
          // 本人私聊发送的不支持/无法解码消息（如语音、视频、贴纸）仍保留为接管控制信号
          const fallbackFields = parseProto(rawMsg, MAX_WIRE_BYTES);
          const id = fallbackFields.str(1);
          const actorId = fallbackFields.str(3);
          const conversationId = fallbackFields.str(10);
          if (
            !id ||
            !conversationId ||
            actorId !== this.ownerId ||
            fallbackFields.uint(7) !== USER_SENDER_TYPE ||
            fallbackFields.uint(46) !== CHAT_KIND_P2P
          ) {
            throw decodeErr;
          }
          msg = {
            id,
            ownerId: this.ownerId,
            actorId,
            conversationId,
            conversationKind: "dm",
            rootId: fallbackFields.str(8),
            parentId: fallbackFields.str(9),
            threadId: fallbackFields.str(20),
            cid: fallbackFields.str(12),
            kind: fallbackFields.uint(2),
            senderType: USER_SENDER_TYPE,
            messageType: `native_${fallbackFields.uint(2)}`,
            createdAtMs: fallbackFields.uint(4) * 1000,
            position: fallbackFields.int32(13),
            positionKnown: fallbackFields.lastField(13)?.type === WIRE_VARINT,
            threadPosition: fallbackFields.int32(28),
            threadPositionKnown: fallbackFields.lastField(28)?.type === WIRE_VARINT,
            sendToChat: fallbackFields.uint(21) !== 0,
            text: "",
            mentions: [],
            resources: [],
            unsupported: true,
            partial: false,
          };
        }
      } catch (err) {
        onWarn?.(`跳过无法解码的个人消息：${err instanceof Error ? err.message : String(err)}`);
        continue;
      }
      const isOwnerDmTakeover =
        msg.actorId === this.ownerId && msg.senderType === USER_SENDER_TYPE && msg.conversationKind === "dm";
      if (msg.unsupported || (!msg.text.trim() && msg.resources.length === 0)) {
        if (!isOwnerDmTakeover && !shouldDeliverInvalid?.(msg)) continue;
      }
      try {
        await onMessage(msg);
      } catch (err) {
        if (signal.aborted) return false;
        onWarn?.(`个人消息落库失败（将不 ACK）：${err instanceof Error ? err.message : String(err)}`);
        rejected = true;
      }
    }
    return !rejected;
  }
}
