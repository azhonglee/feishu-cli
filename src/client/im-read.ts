/**
 * `feishu-cli im` 读取类能力（对齐 lark-cli im 的 +chat-messages-list / +messages-mget 语义）：
 *   - 历史分页：--start/--end 时间窗、--order asc|desc、--page-all/--page-limit 自动翻页；
 *   - 发送者显示名：本人取网关 owner 名，其余取已学到的成员别名（未知回退为 ID，不额外查询通讯录）；
 *   - --concise 紧凑 Markdown 输出；--download-resources 将消息内图片/文件原样下载到本地目录（SHA-256 校验、0600）。
 *   - 话题内回复（对齐 +threads-messages-list）：默认升序，根消息单列。
 * 复用网关协议（CMD 43 历史窗口 / CMD 8 单条读取 / CMD 8111 + 8109 话题 / 媒体下载），排除规则沿用 PersonalWebBridge 的双重核对。
 */
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import {
  MAX_MGET_MESSAGE_IDS,
  MAX_RECENT_MESSAGES_LIMIT,
  MAX_THREAD_MESSAGES_LIMIT,
  SAFE_GATEWAY_ID_RE,
  type GatewayMessagePayload,
  type GatewayThreadMessagesListResponse,
} from "../protocol.ts";
import { PersonalWebBridge } from "./bridge.ts";
import {
  formatMessageTime,
  optionalNonEmptyStr,
  requireGatewayEnabled,
  resolvePwChatTarget,
  SHA256_HEX_RE,
  validateInvocation,
  type ClientCommandContext,
} from "./commands.ts";
import { errMsg, expandHome, truncate } from "./util.ts";

export const DEFAULT_RESOURCES_DIR = "feishu-im-resources";
const DEFAULT_PAGE_LIMIT = 10;
const MAX_PAGE_LIMIT = 1000;

export interface ImSender {
  id: string;
  name: string;
  is_me: boolean;
}

export interface ImDownloadedResource {
  kind: string;
  key: string;
  name: string;
  path?: string;
  size?: number;
  error?: string;
}

export type ImMessage = GatewayMessagePayload & { sender: ImSender; downloaded_resources?: ImDownloadedResource[] };

function parseIntFlag(raw: unknown, flag: string, min: number, max: number): number | undefined {
  const v = optionalNonEmptyStr(raw, flag);
  if (v === undefined) return undefined;
  if (!/^\d+$/.test(v)) throw new Error(`无效 ${flag} 值：${v}（必须为正整数）`);
  const n = Number.parseInt(v, 10);
  if (n < min || n > max) throw new Error(`无效 ${flag} 值：${v}（允许范围 ${min}..${max}）`);
  return n;
}

/** 某时区某日 00:00 对应的 UTC 毫秒（用于 date-only 输入按主人时区解释）。 */
function zonedMidnightMs(ymd: string, timezone: string): number {
  const [y, m, d] = ymd.split("-").map((x) => Number.parseInt(x, 10)) as [number, number, number];
  const guess = Date.UTC(y, m - 1, d);
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: timezone || "Asia/Shanghai",
    hourCycle: "h23",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  }).formatToParts(new Date(guess));
  const get = (t: string) => Number.parseInt(parts.find((p) => p.type === t)?.value ?? "0", 10);
  const asUtc = Date.UTC(get("year"), get("month") - 1, get("day"), get("hour"), get("minute"), get("second"));
  return guess - (asUtc - guess);
}

/** 解析 --start/--end：ISO 8601、date-only（按主人时区；--end 取当日结束）、Unix 秒或毫秒。 */
export function parseTimeFlag(raw: unknown, flag: string, timezone: string, endOfDay = false): number | undefined {
  const v = optionalNonEmptyStr(raw, flag);
  if (v === undefined) return undefined;
  if (/^\d{9,13}$/.test(v)) {
    const n = Number.parseInt(v, 10);
    return v.length <= 10 ? n * 1000 : n;
  }
  if (/^\d{4}-\d{2}-\d{2}$/.test(v)) {
    const start = zonedMidnightMs(v, timezone);
    if (!Number.isFinite(start)) throw new Error(`${flag}: invalid time format（${v}）`);
    return endOfDay ? start + 24 * 60 * 60_000 - 1 : start;
  }
  const ms = Date.parse(v);
  if (!Number.isFinite(ms)) throw new Error(`${flag}: invalid time format（${v}，支持 ISO 8601、YYYY-MM-DD 或 Unix 时间戳）`);
  return ms;
}

function senderOf(bridge: PersonalWebBridge, m: GatewayMessagePayload, ownerId: string, ownerName: string): ImSender {
  const isMe = Boolean(ownerId) && m.actorId === ownerId;
  const name = isMe ? ownerName || m.ownerName || "" : bridge.actorDisplayName(m.actorId);
  return { id: m.actorId, name: name || m.actorId, is_me: isMe };
}

function extForMime(mime: string, kind: string): string {
  const map: Record<string, string> = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "application/pdf": ".pdf",
  };
  return map[mime] ?? (kind === "image" ? ".img" : ".bin");
}

function safeFilePart(raw: string): string {
  return raw.replace(/[^A-Za-z0-9._-]+/g, "_").slice(0, 120) || "res";
}

/** 下载一条消息内全部图片/文件资源（单个失败只记录在该资源上，不中断整体拉取）。 */
async function downloadMessageResources(
  bridge: PersonalWebBridge,
  chatId: string,
  m: GatewayMessagePayload,
  outDir: string,
): Promise<ImDownloadedResource[]> {
  const out: ImDownloadedResource[] = [];
  for (const r of m.resources ?? []) {
    if (!r.key) continue;
    const item: ImDownloadedResource = { kind: r.kind, key: r.key, name: r.name ?? "" };
    try {
      const resp = await bridge.downloadMedia({ chat_id: chatId, message_id: m.id, resource_key: r.key });
      if (typeof resp.data_base64 !== "string" || !resp.data_base64) throw new Error("网关返回空的媒体内容");
      const buf = Buffer.from(resp.data_base64, "base64");
      const sha = crypto.createHash("sha256").update(buf).digest("hex");
      if (typeof resp.sha256 !== "string" || !SHA256_HEX_RE.test(resp.sha256) || sha !== resp.sha256.toLowerCase()) {
        throw new Error("SHA-256 校验失败，已拒绝落盘");
      }
      // 文件名带资源 key：同一条消息里同名附件互不覆盖；已存在时仅当内容哈希一致才复用（重跑幂等），否则报错不误报
      const stem = `${safeFilePart(m.id)}-${safeFilePart(r.key)}`;
      const file = path.join(outDir, resp.name ? `${stem}-${safeFilePart(resp.name)}` : `${stem}${extForMime(resp.mime, resp.kind)}`);
      fs.mkdirSync(outDir, { recursive: true, mode: 0o700 });
      try {
        fs.writeFileSync(file, buf, { mode: 0o600, flag: "wx" });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
        const st = fs.lstatSync(file);
        if (!st.isFile() || st.isSymbolicLink()) throw new Error(`目标路径已存在且不是普通文件：${file}`);
        const existing = crypto.createHash("sha256").update(fs.readFileSync(file)).digest("hex");
        if (existing !== sha) throw new Error(`目标文件已存在且内容不同（拒绝覆盖）：${file}`);
      }
      item.path = file;
      item.size = buf.length;
    } catch (err) {
      item.error = errMsg(err);
    }
    out.push(item);
  }
  return out;
}

function renderMessageLine(m: ImMessage, timezone: string, concise: boolean, label = ""): string {
  const ts = formatMessageTime(m.createdAtMs, timezone);
  const res = (m.resources ?? []).filter((r) => r.key).map((r) => `[${r.kind}:${r.key}${r.name ? `:${r.name}` : ""}]`);
  const local = (m.downloaded_resources ?? []).map((r) => (r.path ? `(${r.path})` : `(下载失败 ${r.key}: ${r.error ?? "unknown"})`));
  if (concise) {
    const quote = m.parentId && m.parentId !== m.id ? ` ↩${m.parentId}` : "";
    const body = [(m.text || "").trim(), ...res, ...local].filter(Boolean).join(" ");
    return `- ${label}[${ts}] **${m.sender.name}**${m.sender.is_me ? "(我)" : ""}${quote} \`${m.id}\`: ${body || "(空)"}`;
  }
  const actor = m.sender.name !== m.sender.id ? `${m.sender.name}<${m.sender.id}>` : m.sender.id;
  const tags: string[] = [];
  if (m.parentId) tags.push(`reply:${m.parentId}`);
  if (typeof m.threadPosition === "number" && m.threadPosition >= 0) tags.push(`thread#${m.threadPosition}`);
  const preview = truncate((m.text || "").replace(/\s+/g, " ").trim(), 160);
  const body = [preview, ...res, ...local].filter(Boolean).join(" ");
  return `${label}${ts}\t${m.id}\t${actor}${m.sender.is_me ? "(我)" : ""}${tags.length ? `\t(${tags.join(",")})` : ""}\t${body || "(空)"}`;
}

function resourcesDir(values: Record<string, unknown>): string {
  const raw = optionalNonEmptyStr(values["output-dir"], "--output-dir") ?? DEFAULT_RESOURCES_DIR;
  return path.resolve(expandHome(raw));
}

/** 会话历史：自动翻页 + 时间窗过滤 + 排序 + 发送者名 + 可选资源下载。 */
export async function runImHistory(ctx: ClientCommandContext): Promise<void> {
  const { values, tokens, cfg, host, asJson, printOut } = ctx;
  validateInvocation(
    "im +chat-messages-list",
    tokens,
    ["chat-id", "chat", "page-size", "page-token", "start", "end", "order", "page-all", "page-limit", "concise", "download-resources", "output-dir"],
    2,
  );
  requireGatewayEnabled(cfg);
  const tz = cfg.owner.timezone;
  const pageSize = parseIntFlag(values["page-size"], "--page-size", 1, MAX_RECENT_MESSAGES_LIMIT) ?? MAX_RECENT_MESSAGES_LIMIT;
  const pageAll = Boolean(values["page-all"]);
  const pageLimit = parseIntFlag(values["page-limit"], "--page-limit", 1, MAX_PAGE_LIMIT) ?? DEFAULT_PAGE_LIMIT;
  const startMs = parseTimeFlag(values.start, "--start", tz);
  const endMs = parseTimeFlag(values.end, "--end", tz, true);
  if (startMs !== undefined && endMs !== undefined && startMs > endMs) throw new Error("--start 不能晚于 --end");
  const orderRaw = optionalNonEmptyStr(values.order, "--order") ?? "desc";
  if (orderRaw !== "asc" && orderRaw !== "desc") throw new Error(`无效 --order 值：${orderRaw}（仅支持 asc 或 desc）`);
  const concise = Boolean(values.concise);
  const download = Boolean(values["download-resources"]);
  let cursor = optionalNonEmptyStr(values["page-token"], "--page-token");

  const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
  const target = await resolvePwChatTarget(bridge, values);
  const collected: GatewayMessagePayload[] = [];
  let pages = 0;
  let chatName = target.chatName;
  let ownerId = "";
  let ownerName = "";
  let coverage = "";
  let truncated = false;
  let nextCursor = "";
  // 时间窗未覆盖到起点前持续翻页：--page-all 或给定 --start 时最多 --page-limit 页，否则仅 1 页
  const maxPages = pageAll || startMs !== undefined || endMs !== undefined ? pageLimit : 1;
  while (pages < maxPages) {
    const res = await bridge.listChatMessages({ chat_id: target.chatId, limit: pageSize, ...(cursor ? { cursor } : {}) });
    pages++;
    chatName = res.chat_name || chatName;
    ownerId = res.owner_id || ownerId;
    ownerName = res.owner_name || ownerName;
    coverage = res.coverage;
    truncated = truncated || res.truncated;
    nextCursor = res.next_cursor;
    collected.push(...res.messages);
    const oldest = res.messages.reduce((min, m) => (m.createdAtMs > 0 && m.createdAtMs < min ? m.createdAtMs : min), Number.POSITIVE_INFINITY);
    if (!nextCursor) break;
    if (startMs !== undefined && oldest < startMs) {
      nextCursor = "";
      break;
    }
    // 只给 --end 时：已拿到不晚于 --end 的消息即停，否则继续往前翻到窗口内（上限 --page-limit）
    if (!pageAll && startMs === undefined && (endMs === undefined || oldest <= endMs)) break;
    cursor = nextCursor;
  }
  const seen = new Set<string>();
  const inWindow = collected.filter((m) => {
    if (seen.has(m.id)) return false;
    seen.add(m.id);
    if (startMs !== undefined && m.createdAtMs < startMs) return false;
    if (endMs !== undefined && m.createdAtMs > endMs) return false;
    return true;
  });
  inWindow.sort((a, b) => (orderRaw === "asc" ? a.createdAtMs - b.createdAtMs : b.createdAtMs - a.createdAtMs) || (orderRaw === "asc" ? a.position - b.position : b.position - a.position));
  const outDir = download ? resourcesDir(values) : "";
  const messages: ImMessage[] = [];
  for (const m of inWindow) {
    const im: ImMessage = { ...m, sender: senderOf(bridge, m, ownerId, ownerName) };
    if (download && (m.resources ?? []).some((r) => r.key)) im.downloaded_resources = await downloadMessageResources(bridge, target.chatId, m, outDir);
    messages.push(im);
  }
  const data = {
    chat_id: target.chatId,
    chat_name: chatName,
    owner_id: ownerId,
    owner_name: ownerName,
    order: orderRaw,
    messages,
    pages,
    coverage,
    truncated,
    has_more: Boolean(nextCursor),
    page_token: nextCursor,
    next_cursor: nextCursor,
  };
  const lines: string[] = [];
  if (messages.length === 0) {
    lines.push(`会话「${chatName || target.chatId}」在所选范围内暂无可展示消息（coverage=${coverage}）`);
  } else {
    lines.push(concise ? `## ${chatName || target.chatId}（${target.chatId}）` : `会话：${chatName || target.chatId}（${target.chatId}，共 ${messages.length} 条，${pages} 页）`);
    for (const m of messages) lines.push(renderMessageLine(m, tz, concise));
  }
  if (nextCursor) lines.push(`下一页游标：--page-token ${nextCursor}`);
  printOut(asJson, data, lines.join("\n"));
}

/** 话题内回复：默认升序（与 lark-cli 一致）、自动翻页、发送者名、可选资源下载；根消息单列在 root，不计入回复。 */
export async function runImThreads(ctx: ClientCommandContext): Promise<void> {
  const { values, tokens, cfg, host, asJson, printOut } = ctx;
  validateInvocation(
    "im +threads-messages-list",
    tokens,
    ["chat-id", "chat", "thread", "order", "page-size", "page-token", "page-all", "page-limit", "concise", "download-resources", "output-dir"],
    2,
  );
  requireGatewayEnabled(cfg);
  const threadId = optionalNonEmptyStr(values.thread, "--thread");
  if (!threadId) throw new Error("--thread <话题 ID 或话题内消息 ID> 必填");
  if (threadId === "." || threadId === ".." || !SAFE_GATEWAY_ID_RE.test(threadId)) throw new Error(`无效 --thread 值：${threadId}`);
  const orderRaw = optionalNonEmptyStr(values.order, "--order") ?? "asc";
  if (orderRaw !== "asc" && orderRaw !== "desc") throw new Error(`无效 --order 值：${orderRaw}（仅支持 asc 或 desc）`);
  const pageSize = parseIntFlag(values["page-size"], "--page-size", 1, MAX_THREAD_MESSAGES_LIMIT) ?? MAX_THREAD_MESSAGES_LIMIT;
  const pageLimit = parseIntFlag(values["page-limit"], "--page-limit", 1, MAX_PAGE_LIMIT) ?? DEFAULT_PAGE_LIMIT;
  const maxPages = values["page-all"] ? pageLimit : 1;
  const concise = Boolean(values.concise);
  const download = Boolean(values["download-resources"]);
  let cursor = optionalNonEmptyStr(values["page-token"], "--page-token");

  const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
  const target = await resolvePwChatTarget(bridge, values);
  let first: GatewayThreadMessagesListResponse | undefined;
  const collected: GatewayMessagePayload[] = [];
  let pages = 0;
  let coverage = "";
  let nextCursor = "";
  while (pages < maxPages) {
    // 首页之后改用网关解析出的话题 ID，翻页不再重复解析输入（输入的回复被撤回也不影响后续页）
    const res = await bridge.listThreadMessages({
      chat_id: target.chatId,
      thread_id: first?.thread_id || threadId,
      limit: pageSize,
      order: orderRaw,
      ...(cursor ? { cursor } : {}),
    });
    pages++;
    first ??= res;
    coverage = res.coverage;
    nextCursor = res.next_cursor;
    collected.push(...res.messages);
    if (!nextCursor) break;
    cursor = nextCursor;
  }
  const head = first!;
  const chatName = head.chat_name || target.chatName;
  const outDir = download ? resourcesDir(values) : "";
  const enrich = async (m: GatewayMessagePayload): Promise<ImMessage> => {
    const im: ImMessage = { ...m, sender: senderOf(bridge, m, head.owner_id, head.owner_name) };
    if (download && (m.resources ?? []).some((r) => r.key)) im.downloaded_resources = await downloadMessageResources(bridge, target.chatId, m, outDir);
    return im;
  };
  const root = head.root ? await enrich(head.root) : null;
  const seen = new Set<string>(root ? [root.id] : []);
  const messages: ImMessage[] = [];
  for (const m of collected) {
    if (seen.has(m.id)) continue;
    seen.add(m.id);
    messages.push(await enrich(m));
  }
  const data = {
    chat_id: target.chatId,
    chat_name: chatName,
    owner_id: head.owner_id,
    owner_name: head.owner_name,
    thread_id: head.thread_id,
    root,
    reply_count: head.reply_count,
    order: orderRaw,
    messages,
    pages,
    coverage,
    has_more: Boolean(nextCursor),
    page_token: nextCursor,
    next_cursor: nextCursor,
  };
  const tz = cfg.owner.timezone;
  const lines: string[] = [];
  if (!root && messages.length === 0) {
    lines.push(`话题 ${head.thread_id}（会话「${chatName || target.chatId}」）暂无可展示消息（coverage=${coverage}）`);
  } else {
    lines.push(
      concise
        ? `## ${chatName || target.chatId}（${target.chatId}）· 话题 ${head.thread_id}`
        : `会话：${chatName || target.chatId}（${target.chatId}），话题 ${head.thread_id}，本次 ${messages.length} 条回复（共 ${head.reply_count} 条，${pages} 页）`,
    );
    if (root) lines.push(renderMessageLine(root, tz, concise, "[话题根] "));
    for (const m of messages) lines.push(renderMessageLine(m, tz, concise));
  }
  if (nextCursor) lines.push(`下一页游标：--page-token ${nextCursor}`);
  printOut(asJson, data, lines.join("\n"));
}

/** 按消息 ID 批量读取（同一会话，≤50 条；跨会话/不存在的 ID 归入 missing_ids）。 */
export async function runImMget(ctx: ClientCommandContext): Promise<void> {
  const { values, tokens, cfg, host, asJson, printOut } = ctx;
  validateInvocation("im +messages-mget", tokens, ["chat-id", "chat", "message-ids", "concise", "download-resources", "output-dir"], 2);
  requireGatewayEnabled(cfg);
  const raw = optionalNonEmptyStr(values["message-ids"], "--message-ids");
  if (!raw) throw new Error("--message-ids requires at least one message ID");
  const ids = [...new Set(raw.split(",").map((x) => x.trim()).filter(Boolean))];
  if (ids.length === 0) throw new Error("--message-ids requires at least one message ID");
  if (ids.length > MAX_MGET_MESSAGE_IDS) throw new Error(`--message-ids 最多 ${MAX_MGET_MESSAGE_IDS} 个`);
  for (const id of ids) {
    if (id === "." || id === ".." || !SAFE_GATEWAY_ID_RE.test(id)) throw new Error(`无效消息 ID：${id}`);
  }
  const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
  const target = await resolvePwChatTarget(bridge, values);
  const res = await bridge.getMessages({ chat_id: target.chatId, message_ids: ids });
  const download = Boolean(values["download-resources"]);
  const outDir = download ? resourcesDir(values) : "";
  const byId = new Map(res.messages.map((m) => [m.id, m]));
  const messages: ImMessage[] = [];
  for (const id of ids) {
    const m = byId.get(id);
    if (!m) continue;
    const im: ImMessage = { ...m, sender: senderOf(bridge, m, res.owner_id, res.owner_name) };
    if (download && (m.resources ?? []).some((r) => r.key)) im.downloaded_resources = await downloadMessageResources(bridge, target.chatId, m, outDir);
    messages.push(im);
  }
  const data = { chat_id: res.chat_id, chat_name: res.chat_name, owner_id: res.owner_id, owner_name: res.owner_name, messages, missing_ids: res.missing_ids };
  const concise = Boolean(values.concise);
  const lines = messages.map((m) => renderMessageLine(m, cfg.owner.timezone, concise));
  if (res.missing_ids.length) lines.push(`未找到（不存在、无权读取或不属于该会话）：${res.missing_ids.join(", ")}`);
  printOut(asJson, data, lines.join("\n") || "未读取到任何消息");
}
