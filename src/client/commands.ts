import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { ensurePwClientConfigFile, PwClientConfigSchema, validateGatewayClientConfig, type PwClientConfig } from "./config.ts";
import {
  inspectPersonalWebGateway,
  PersonalWebBridge,
  unbindPersonalWebAccount,
  type PersonalWebHost,
  type PersonalWebObservedMessage,
} from "./bridge.ts";
import {
  CID_RE,
  MAX_CHATS_LIST_LIMIT,
  MAX_MEDIA_BYTES,
  MAX_MENTION_NAME_BYTES,
  MAX_MENTIONS_PER_MESSAGE,
  MAX_POST_TITLE_BYTES,
  MAX_REPLY_TEXT_BYTES,
  REACTION_TYPE_RE,
  SAFE_GATEWAY_ID_RE,
  type GatewayMentionInput,
  type GatewayTextFormat,
} from "../protocol.ts";
import { runImHistory, runImMget, runImThreads } from "./im-read.ts";
import { handlePwRpc } from "./rpc.ts";
import { runPersonalWebSetup } from "./setup.ts";
import type { SqliteKvStore } from "./kv.ts";
import { errMsg, expandHome, truncate } from "./util.ts";
import { z } from "zod";

export class CliOperationError extends Error {
  readonly details: Record<string, unknown>;
  constructor(message: string, details: Record<string, unknown>, cause?: unknown) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = "CliOperationError";
    this.details = details;
  }
}

/** `event consume` 支持的 NDJSON 事件类型。 */
export const LISTEN_EVENT_TYPES = ["trigger", "message", "needs_login", "delete", "chat_denied", "alert", "chat", "chat_peer"] as const;
/** 未指定 --event-types 时的默认事件集。 */
export const DEFAULT_LISTEN_EVENT_TYPES = ["trigger", "needs_login", "delete", "chat_denied", "alert"] as const;

export type ClientCommandToken =
  | { kind: "option"; name: string; rawName: string; inlineValue?: boolean; value?: string }
  | { kind: "positional"; value: string }
  | { kind: "option-terminator" };

export interface ClientCommandContext {
  sub: string | undefined;
  rest: string[];
  values: Record<string, unknown>;
  tokens: readonly ClientCommandToken[];
  asJson: boolean;
  cfg: PwClientConfig;
  kv: SqliteKvStore;
  host: PersonalWebHost;
  printOut: (asJson: boolean, data: unknown, human: string) => void;
  readStdin: () => string;
}

export const SHA256_HEX_RE = /^[0-9a-f]{64}$/i;
const GLOBAL_FLAGS = new Set(["config", "json", "help"]);
const BOOLEAN_FLAGS = new Set([
  "json",
  "help",
  "stdin",
  "post",
  "reply-in-thread",
  "quote",
  "dry-run",
  "force",
  "with-reply",
  "no-reply",
  "verify",
  "no-verify",
  "page-all",
  "concise",
  "download-resources",
]);

export function validateInvocation(
  cmdLabel: string,
  tokens: readonly ClientCommandToken[],
  allowedFlags: readonly string[],
  maxPositionals: number,
): void {
  const allowed = new Set<string>([...GLOBAL_FLAGS, ...allowedFlags]);
  const positionals: string[] = [];
  for (const tok of tokens) {
    if (tok.kind === "option") {
      if (!allowed.has(tok.name)) {
        throw new Error(`命令 ${cmdLabel} 不支持选项 ${tok.rawName}（请运行 feishu-cli --help 查看合法选项）`);
      }
      if (BOOLEAN_FLAGS.has(tok.name) && tok.inlineValue) {
        throw new Error(`布尔选项 ${tok.rawName} 不支持 =值 写法（例如 ${tok.rawName}=false）`);
      }
    } else if (tok.kind === "positional") {
      positionals.push(tok.value);
    }
  }
  if (positionals.length > maxPositionals) {
    const extra = positionals.slice(maxPositionals).join(" ");
    throw new Error(`命令 ${cmdLabel} 存在多余的位置参数「${extra}」（若正文包含空格请使用引号包裹）`);
  }
}

export function optionalNonEmptyStr(raw: unknown, flag: string): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== "string" || !raw.trim()) throw new Error(`参数 ${flag} 需要非空字符串值`);
  return raw.trim();
}

function optionalStr(raw: unknown, flag: string): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== "string") throw new Error(`参数 ${flag} 需要字符串值`);
  return raw.trim();
}

function optionalRawStr(raw: unknown, flag: string): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== "string") throw new Error(`参数 ${flag} 需要字符串值`);
  return raw;
}

export function requireGatewayId(raw: unknown, flag: string): string {
  const v = optionalNonEmptyStr(raw, flag);
  if (!v) throw new Error(`缺少必填参数 ${flag}`);
  if (v === "." || v === ".." || !SAFE_GATEWAY_ID_RE.test(v)) {
    throw new Error(`无效 ${flag} 值：${v}`);
  }
  return v;
}

function optionalGatewayId(raw: unknown, flag: string): string | undefined {
  const v = optionalNonEmptyStr(raw, flag);
  if (v === undefined) return undefined;
  if (v === "." || v === ".." || !SAFE_GATEWAY_ID_RE.test(v)) {
    throw new Error(`无效 ${flag} 值：${v}`);
  }
  return v;
}

function validateCidValue(raw: string, flag = "--idempotency-key"): string {
  if (!CID_RE.test(raw)) {
    throw new Error(`无效 ${flag} 值：${raw}（需 8-128 位字母/数字/._:-）`);
  }
  return raw;
}

function validateReactionType(raw: string, flag = "--emoji"): string {
  if (!REACTION_TYPE_RE.test(raw)) {
    throw new Error(`无效 ${flag} 值：${raw}（需 1-64 位字母/数字/下划线，如 THUMBSUP、OK、DONE）`);
  }
  return raw;
}

function validateUploadFilename(name: string, flag: string): string {
  if (
    !name ||
    name === "." ||
    name === ".." ||
    name.length > 255 ||
    name.trim() !== name ||
    /[/\\\x00-\x1f\x7f]/.test(name)
  ) {
    throw new Error(`无效 ${flag} 文件名：${name}（不能为空、包含路径分隔符或控制字符）`);
  }
  return name;
}

function detectUploadableImageFormat(data: Buffer): "png" | "jpeg" | "gif" | undefined {
  if (
    data.length >= 24 &&
    data[0] === 0x89 &&
    data[1] === 0x50 &&
    data[2] === 0x4e &&
    data[3] === 0x47 &&
    data[4] === 0x0d &&
    data[5] === 0x0a &&
    data[6] === 0x1a &&
    data[7] === 0x0a
  ) {
    return "png";
  }
  if (data.length >= 3 && data[0] === 0xff && data[1] === 0xd8 && data[2] === 0xff) {
    return "jpeg";
  }
  if (data.length >= 10) {
    const hdr = data.subarray(0, 6).toString("ascii");
    if (hdr === "GIF87a" || hdr === "GIF89a") return "gif";
  }
  return undefined;
}

function resolveTextOrFileArg(raw: string, flag: string, readStdin: () => string): string {
  if (raw === "-") return readStdin();
  if (raw.startsWith("\\@")) return raw.slice(1);
  if (raw.startsWith("@")) {
    const spec = raw.slice(1);
    if (!spec.trim()) {
      throw new Error(`参数 ${flag} 的 @文件 路径不能为空（若要发送字面 @，请用 \\@ 或 ${flag} - 从标准输入传入）`);
    }
    const filePath = path.resolve(expandHome(spec));
    let fd: number;
    try {
      fd = fs.openSync(filePath, fs.constants.O_RDONLY);
    } catch (err) {
      throw new Error(
        `无法读取 ${flag} 指定的文件「${spec}」：${errMsg(err)}（若要发送以 @ 开头的字面文本，请使用 \\@... 或 ${flag} -；原生 @人 请用 --mention <uid:name>）`,
      );
    }
    try {
      const st = fs.fstatSync(fd);
      if (!st.isFile()) {
        throw new Error(`参数 ${flag} 指定的路径不是普通文件：${filePath}`);
      }
      if (st.size > MAX_REPLY_TEXT_BYTES * 4) {
        throw new Error(`参数 ${flag} 指定的文件过大（${st.size} 字节，正文上限 ${MAX_REPLY_TEXT_BYTES} 字节）`);
      }
      const buf = fs.readFileSync(fd);
      if (buf.length > MAX_REPLY_TEXT_BYTES * 4) {
        throw new Error(`参数 ${flag} 指定的文件过大（${buf.length} 字节，正文上限 ${MAX_REPLY_TEXT_BYTES} 字节）`);
      }
      return buf.toString("utf8");
    } finally {
      fs.closeSync(fd);
    }
  }
  return raw;
}

function parseMentionFlags(raw: unknown): GatewayMentionInput[] {
  if (raw === undefined) return [];
  const list = Array.isArray(raw) ? raw : [raw];
  if (list.length > MAX_MENTIONS_PER_MESSAGE) {
    throw new Error(`--mention 数量超过上限（最多 ${MAX_MENTIONS_PER_MESSAGE} 个）`);
  }
  const out: GatewayMentionInput[] = [];
  for (const item of list) {
    if (typeof item !== "string" || !item.trim()) {
      throw new Error("参数 --mention 需要非空值，格式为 <原生用户ID>:<显示名>（例如 --mention 7123456:张三）");
    }
    const colon = item.indexOf(":");
    if (colon <= 0 || colon === item.length - 1) {
      throw new Error(
        `无效 --mention 值「${item}」：格式应为 <原生用户ID>:<显示名>（例如 --mention 7123456:张三，可通过 feishu-cli im +chat-messages-list 查看发信人 ID）`,
      );
    }
    const id = item.slice(0, colon).trim();
    const rawName = item.slice(colon + 1);
    if (!id || id === "." || id === ".." || !SAFE_GATEWAY_ID_RE.test(id)) {
      throw new Error(`无效 --mention 用户 ID：「${id}」`);
    }
    if (/[\r\n\x00-\x1f\x7f]/.test(rawName)) {
      throw new Error("无效 --mention 显示名（不能包含换行或控制字符）");
    }
    const cleanName = rawName.trim().replace(/^@+/, "").trim();
    if (!cleanName) {
      throw new Error(`无效 --mention 值「${item}」：显示名不能为空`);
    }
    if (Buffer.byteLength(cleanName, "utf8") > MAX_MENTION_NAME_BYTES) {
      throw new Error(`--mention 显示名「${cleanName}」超过上限（${MAX_MENTION_NAME_BYTES} 字节）`);
    }
    out.push({ id, name: cleanName });
  }
  return out;
}

interface ParsedTextContent {
  kind: "text";
  format: GatewayTextFormat;
  text: string;
  mentions: GatewayMentionInput[];
  title: string;
  post: boolean | undefined;
}

interface ParsedMediaContent {
  kind: "image" | "file";
  filePath: string;
  name: string;
  data: Buffer;
  size: number;
  sha256: string;
}

type ParsedPwContent = ParsedTextContent | ParsedMediaContent;

function readLocalMediaFile(rawPath: string, kind: "image" | "file", overrideName?: string): ParsedMediaContent {
  const filePath = path.resolve(expandHome(rawPath));
  let fd: number;
  try {
    fd = fs.openSync(filePath, fs.constants.O_RDONLY);
  } catch (err) {
    throw new Error(`无法读取${kind === "image" ? "图片" : "文件"}「${rawPath}」：${errMsg(err)}`);
  }
  let data: Buffer;
  try {
    const st = fs.fstatSync(fd);
    if (!st.isFile()) {
      throw new Error(`指定路径不是普通文件：${filePath}`);
    }
    if (st.size < 1) {
      throw new Error(`文件为空，无法发送：${filePath}`);
    }
    if (st.size > MAX_MEDIA_BYTES) {
      throw new Error(`文件体积（${st.size} 字节）超过个人 Web 单文件上限（${MAX_MEDIA_BYTES} 字节 / 8 MiB）`);
    }
    data = fs.readFileSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  if (data.length < 1 || data.length > MAX_MEDIA_BYTES) {
    throw new Error(`文件体积（${data.length} 字节）超出个人 Web 单文件上限（${MAX_MEDIA_BYTES} 字节）`);
  }
  if (kind === "image" && !detectUploadableImageFormat(data)) {
    throw new Error(`不支持的图片格式：${filePath}（个人 Web 仅支持合法的 PNG / JPEG / GIF 图片）`);
  }
  const name = validateUploadFilename(overrideName ?? path.basename(filePath), overrideName !== undefined ? "--name" : `--${kind}`);
  const sha256 = crypto.createHash("sha256").update(data).digest("hex");
  return { kind, filePath, name, data, size: data.length, sha256 };
}

function parsePwContent(
  values: Record<string, unknown>,
  opts: { allowPost: boolean; readStdin: () => string },
): ParsedPwContent {
  const rawText = optionalRawStr(values.text, "--text");
  const rawMarkdown = optionalRawStr(values.markdown, "--markdown");
  const useStdin = Boolean(values.stdin);
  const rawImage = optionalNonEmptyStr(values.image, "--image");
  const rawFile = optionalNonEmptyStr(values.file, "--file");
  const overrideName = optionalNonEmptyStr(values.name, "--name");

  const chosen: string[] = [];
  if (rawText !== undefined) chosen.push("--text");
  if (rawMarkdown !== undefined) chosen.push("--markdown");
  if (useStdin) chosen.push("--stdin");
  if (rawImage !== undefined) chosen.push("--image");
  if (rawFile !== undefined) chosen.push("--file");

  if (chosen.length === 0) {
    throw new Error("缺少消息内容：请指定 --text、--markdown、--stdin、--image 或 --file 之一");
  }
  if (chosen.length > 1) {
    throw new Error(`内容参数互斥，不能同时指定 ${chosen.join(" 与 ")}`);
  }

  const hasTitle = values.title !== undefined;
  const hasPost = Boolean(values.post);
  const hasMentions = values.mention !== undefined;

  if (rawImage !== undefined || rawFile !== undefined) {
    if (hasTitle || hasPost) {
      throw new Error("发送图片或文件时不支持 --title / --post");
    }
    if (hasMentions) {
      throw new Error("发送图片或文件时不支持 --mention");
    }
    const kind = rawImage !== undefined ? "image" : "file";
    return readLocalMediaFile(rawImage ?? rawFile!, kind, overrideName);
  }

  if (overrideName !== undefined) {
    throw new Error("--name 仅在发送 --image 或 --file 时可用");
  }

  let title = "";
  let post: boolean | undefined;
  if (opts.allowPost) {
    title = optionalNonEmptyStr(values.title, "--title") ?? "";
    if (/[\r\n]/.test(title)) {
      throw new Error("--title 不能包含换行符");
    }
    if (Buffer.byteLength(title, "utf8") > MAX_POST_TITLE_BYTES) {
      throw new Error(`--title 超过上限（${MAX_POST_TITLE_BYTES} 字节）`);
    }
    post = hasPost ? true : undefined;
  } else if (hasTitle || hasPost) {
    throw new Error("im +messages-reply 不支持 --title / --post，发送帖子请使用 feishu-cli im +messages-send");
  }

  const mentions = parseMentionFlags(values.mention);
  let format: GatewayTextFormat;
  let text: string;
  if (rawMarkdown !== undefined) {
    format = "markdown";
    text = resolveTextOrFileArg(rawMarkdown, "--markdown", opts.readStdin);
  } else if (rawText !== undefined) {
    format = "plain";
    text = resolveTextOrFileArg(rawText, "--text", opts.readStdin);
  } else {
    format = "plain";
    text = opts.readStdin();
  }

  if (!text.trim()) {
    throw new Error("消息正文不能为空");
  }
  if (Buffer.byteLength(text, "utf8") > MAX_REPLY_TEXT_BYTES) {
    throw new Error(`消息正文超过上限（${MAX_REPLY_TEXT_BYTES} 字节）`);
  }
  return { kind: "text", format, text, mentions, title, post };
}

function parsePwChatTargetFlags(values: Record<string, unknown>): { explicitChatId: string; chatNameQuery: string } {
  const explicitChatId = optionalGatewayId(values["chat-id"], "--chat-id") ?? "";
  const chatNameQuery = optionalNonEmptyStr(values.chat, "--chat") ?? "";
  if (explicitChatId && chatNameQuery) {
    throw new Error("--chat-id 与 --chat 不能同时指定，请二选一");
  }
  if (!explicitChatId && !chatNameQuery) {
    throw new Error("缺少目标会话：请指定 --chat-id <原生会话ID> 或 --chat <精确会话名>");
  }
  return { explicitChatId, chatNameQuery };
}

export async function resolvePwChatTarget(
  bridge: PersonalWebBridge,
  values: Record<string, unknown>,
): Promise<{ chatId: string; chatName: string }> {
  const { explicitChatId, chatNameQuery } = parsePwChatTargetFlags(values);
  if (explicitChatId) {
    return { chatId: explicitChatId, chatName: "" };
  }
  const listed = await bridge.listChats({ query: chatNameQuery, limit: MAX_CHATS_LIST_LIMIT });
  const exact = listed.chats.filter((c) => c.name.trim() === chatNameQuery);
  if (exact.length === 0) {
    const hint = listed.chats.length
      ? `\n相近会话：\n${listed.chats
          .slice(0, 5)
          .map((c) => `  ${c.chat_id}\t${c.name}`)
          .join("\n")}`
      : "";
    throw new Error(
      `未找到名称精确等于「${chatNameQuery}」的已缓存会话；请运行 \`feishu-cli im +chat-search --query <关键词>\` 查找后改用 --chat-id${hint}`,
    );
  }
  if (exact.length > 1) {
    const dup = exact.map((c) => `  ${c.chat_id}\t${c.name}`).join("\n");
    throw new Error(`存在多个名为「${chatNameQuery}」的会话，拒绝猜测；请改用 --chat-id：\n${dup}`);
  }
  if (listed.truncated) {
    throw new Error(`名称包含「${chatNameQuery}」的会话数超过上限（已截断），无法确认唯一性，请改用 --chat-id`);
  }
  return { chatId: exact[0]!.chat_id, chatName: exact[0]!.name };
}

export function requireGatewayEnabled(cfg: PwClientConfig, hint = "请先运行 feishu-cli setup"): void {
  if (!cfg.gateway.enabled) {
    throw new Error(`个人 Web 网关未启用（请在客户端配置 client.yaml 中将 gateway.enabled 设为 true，或${hint}）`);
  }
}

function assertWritableDownloadDestination(rawOut: string, force: boolean): string {
  const outPath = path.resolve(expandHome(rawOut));
  try {
    const st = fs.lstatSync(outPath);
    if (st.isSymbolicLink()) {
      throw new Error(`输出路径是符号链接，拒绝写入：${outPath}`);
    }
    if (st.isDirectory()) {
      throw new Error(`输出路径是目录，请指定具体文件路径：${outPath}`);
    }
    if (!st.isFile()) {
      throw new Error(`输出路径不是普通文件（拒绝覆盖特殊文件）：${outPath}`);
    }
    if (!force) {
      throw new Error(`输出文件已存在：${outPath}（如需覆盖请显式加 --force）`);
    }
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") throw err;
  }
  return outPath;
}

export function writeDownloadedFile(rawOut: string, data: Buffer, force: boolean): string {
  const outPath = assertWritableDownloadDestination(rawOut, force);
  const dir = path.dirname(outPath);
  fs.mkdirSync(dir, { recursive: true });

  if (!force) {
    fs.writeFileSync(outPath, data, { mode: 0o600, flag: "wx" });
    return outPath;
  }

  const tmp = path.join(dir, `.feishu-dl-${process.pid}-${Date.now()}-${crypto.randomBytes(4).toString("hex")}.tmp`);
  try {
    fs.writeFileSync(tmp, data, { mode: 0o600, flag: "wx" });
    try {
      const st = fs.lstatSync(outPath);
      if (st.isSymbolicLink() || !st.isFile()) {
        throw new Error(`输出路径是符号链接或特殊文件，拒绝覆盖：${outPath}`);
      }
    } catch (err) {
      if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") throw err;
    }
    fs.renameSync(tmp, outPath);
    return outPath;
  } catch (err) {
    fs.rmSync(tmp, { force: true });
    throw err;
  }
}

export function formatMessageTime(ms: number, timezone: string): string {
  if (!Number.isFinite(ms) || ms <= 0) return "-";
  try {
    return new Intl.DateTimeFormat("zh-CN", {
      timeZone: timezone || "Asia/Shanghai",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    }).format(new Date(ms));
  } catch {
    return new Date(ms).toISOString();
  }
}

export async function handleClientCommand(ctx: ClientCommandContext): Promise<boolean> {
  const { sub, rest, values, tokens, asJson, cfg, kv, host, printOut, readStdin } = ctx;

  if (sub === "status") {
    validateInvocation("status", tokens, ["timeout"], 2);
    const rawTimeout = optionalNonEmptyStr(values.timeout, "--timeout");
    let timeoutMs: number | undefined;
    if (rawTimeout !== undefined) {
      const parsedTimeout = Number(rawTimeout);
      if (!Number.isFinite(parsedTimeout) || parsedTimeout <= 0) {
        throw new Error(`无效 --timeout 值：${rawTimeout}（必须为正数毫秒）`);
      }
      timeoutMs = parsedTimeout;
    }
    const res = await inspectPersonalWebGateway(host, { timeoutMs });
    const sanitizedResolved = res.resolved
      ? {
          ...(res.resolved.socketPath ? { socketPath: res.resolved.socketPath } : {}),
          ...(res.resolved.baseUrl ? { baseUrl: res.resolved.baseUrl } : {}),
          hasReadToken: Boolean(res.resolved.readToken),
          hasReplyToken: Boolean(res.resolved.replyToken),
          readTokenSource: res.resolved.readTokenSource,
          replyTokenSource: res.resolved.replyTokenSource,
          ...(res.resolved.envFilePath ? { envFilePath: res.resolved.envFilePath } : {}),
          ...(res.resolved.envFileError ? { envFileError: res.resolved.envFileError } : {}),
          ...(res.resolved.envFileUnsafeKind ? { envFileUnsafeKind: res.resolved.envFileUnsafeKind } : {}),
          endpointLabel: res.resolved.endpointLabel,
        }
      : undefined;
    const sanitized = {
      personalWeb: res.personalWeb,
      boundary: res.boundary,
      ...(sanitizedResolved ? { resolved: sanitizedResolved } : {}),
    };
    printOut(asJson, sanitized, `${res.personalWeb.status}: ${res.personalWeb.detail}`);
    return true;
  }

  if (sub === "setup") {
    validateInvocation(
      "setup",
      tokens,
      [
        "gateway-config",
        "socket",
        "url",
        "read-token",
        "read-token-file",
        "reply-token",
        "reply-token-file",
        "with-reply",
        "no-reply",
        "verify",
        "no-verify",
      ],
      2,
    );
    ensurePwClientConfigFile(cfg.file);
    const res = await runPersonalWebSetup(
      {
        cfgFile: cfg.file,
        dataDir: cfg.dataDir,
        kv,
        currentGateway: cfg.gateway,
        yamlPath: ["gateway"],
        configLabel: "飞书",
        validateDocument: (jsObj) => {
          const p = PwClientConfigSchema.safeParse(jsObj);
          if (!p.success) throw new Error(`更新后的配置文件校验失败：\n${z.prettifyError(p.error)}`);
          const issues = validateGatewayClientConfig(p.data.gateway);
          if (issues.length) {
            throw new Error(`个人 Web 网关配置校验失败：\n${issues.map((i) => `- ${i.path}: ${i.message}`).join("\n")}`);
          }
          return { deliveryEnabled: true, gateway: p.data.gateway };
        },
        applyGateway: (next) => {
          cfg.gateway = next;
        },
      },
      {
        gatewayConfig: typeof values["gateway-config"] === "string" ? values["gateway-config"] : undefined,
        socket: typeof values.socket === "string" ? values.socket : undefined,
        url: typeof values.url === "string" ? values.url : undefined,
        readToken: typeof values["read-token"] === "string" ? values["read-token"] : undefined,
        readTokenFile: typeof values["read-token-file"] === "string" ? values["read-token-file"] : undefined,
        replyToken: typeof values["reply-token"] === "string" ? values["reply-token"] : undefined,
        replyTokenFile: typeof values["reply-token-file"] === "string" ? values["reply-token-file"] : undefined,
        withReply: Boolean(values["with-reply"]),
        noReply: Boolean(values["no-reply"]),
        verify: Boolean(values.verify),
        noVerify: Boolean(values["no-verify"]),
      },
    );
    printOut(asJson, res, `已更新个人 Web 网关配置：${res.endpointLabel}（${res.configFile}）`);
    return true;
  }

  if (sub === "rpc") {
    // 机器接口：feishu-cli rpc <method> --json，参数为 stdin JSON（见 rpc.ts 契约）
    validateInvocation("rpc", tokens, [], 3);
    const method = rest[0] ?? "";
    const raw = readStdin().trim();
    let params: unknown = {};
    if (raw) {
      try {
        params = JSON.parse(raw);
      } catch (e) {
        throw new Error(`rpc 参数必须为 JSON：${errMsg(e)}`);
      }
    }
    const data = await handlePwRpc(method, params, { host, kv });
    printOut(true, data, "");
    return true;
  }

  if (sub === "listen") {
    validateInvocation("event consume", tokens, ["event-types", "chat-id"], 2);
    requireGatewayEnabled(cfg);
    const typesRaw = optionalNonEmptyStr(values["event-types"], "--event-types");
    const wanted = new Set<string>();
    for (const t of (typesRaw ?? "").split(",").map((x) => x.trim()).filter(Boolean)) {
      if (!LISTEN_EVENT_TYPES.includes(t as (typeof LISTEN_EVENT_TYPES)[number])) {
        throw new Error(`无效 --event-types 值：${t}（可选：${LISTEN_EVENT_TYPES.join(", ")}）`);
      }
      wanted.add(t);
    }
    // 未指定时只输出默认事件集：message（高频）与 chat / chat_peer（排除规则核对前的会话名观测，供可信宿主学习别名）须显式订阅
    const enabled = (t: string) => (wanted.size ? wanted.has(t) : DEFAULT_LISTEN_EVENT_TYPES.includes(t as (typeof DEFAULT_LISTEN_EVENT_TYPES)[number]));
    const chatFilter = optionalGatewayId(values["chat-id"], "--chat-id");
    const emit = (type: string, payload: Record<string, unknown>, chatId?: string) => {
      if (!enabled(type)) return;
      if (chatFilter && chatId !== undefined && chatId !== chatFilter) return;
      process.stdout.write(JSON.stringify({ type, ...payload }) + "\n");
    };
    const bridge = new PersonalWebBridge(host, {
      onAgentTrigger: (t) => emit("trigger", { trigger: t }, t.chat_id),
      onNeedsLogin: (reason) => emit("needs_login", { reason }),
      onMessageDeleted: (ev) => emit("delete", ev, ev.chatId),
      onChatDenied: (ev) => emit("chat_denied", ev, ev.chatId),
      onAlert: (ev) => emit("alert", ev),
      onChatSeen: (ev) => emit("chat", ev, ev.chatId),
      onPeerSeen: (ev) => emit("chat_peer", ev, ev.chatId),
      ...(enabled("message") ? { onMessage: (m: PersonalWebObservedMessage) => emit("message", { message: m }, m.chat_id) } : {}),
    });
    const handle = bridge.start();
    await new Promise<void>((resolve) => {
      const shutdown = () => {
        handle.stop();
        resolve();
      };
      process.once("SIGINT", shutdown);
      process.once("SIGTERM", shutdown);
    });
    return true;
  }

  if (sub === "chats") {
    validateInvocation("im +chat-list / +chat-search", tokens, ["query", "page-size", "types"], 2);
    requireGatewayEnabled(cfg);
    const query = optionalStr(values.query, "--query") ?? "";
    const typesRaw = optionalNonEmptyStr(values.types, "--types");
    const kinds = new Set<string>();
    for (const t of (typesRaw ?? "").split(",").map((x) => x.trim()).filter(Boolean)) {
      if (t === "p2p" || t === "dm") kinds.add("dm");
      else if (t === "group") kinds.add("group");
      else throw new Error(`无效 --types 值：${t}（仅支持 group、p2p）`);
    }
    let limit: number | undefined;
    const rawLim = optionalNonEmptyStr(values["page-size"], "--page-size");
    if (rawLim !== undefined) {
      if (!/^\d+$/.test(rawLim)) throw new Error(`无效 --page-size 值：${rawLim}（必须为正整数）`);
      limit = Number.parseInt(rawLim, 10);
      if (limit < 1 || limit > MAX_CHATS_LIST_LIMIT) {
        throw new Error(`无效 --page-size 值：${rawLim}（允许范围 1..${MAX_CHATS_LIST_LIMIT}）`);
      }
    }
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    // 按类型过滤时先取满上限再截断，避免过滤后少于 --page-size
    const listed = await bridge.listChats({ query, limit: kinds.size ? MAX_CHATS_LIST_LIMIT : limit });
    const filtered = kinds.size ? listed.chats.filter((c) => kinds.has(c.kind)) : listed.chats;
    const cap = limit ?? 50;
    const res = kinds.size ? { ...listed, chats: filtered.slice(0, cap), truncated: listed.truncated || filtered.length > cap } : listed;
    const truncHint = res.truncated ? ["（结果已截断，请使用 --query 缩小范围或调大 --page-size）"] : [];
    const human =
      res.chats.length === 0
        ? [
            query ? `未找到名称或 ID 匹配「${query}」的个人 Web 缓存会话` : "个人 Web 网关暂无已缓存会话",
            ...truncHint,
          ].join("\n")
        : [...res.chats.map((c) => `${c.chat_id}\t[${c.kind || "unknown"}]\t${c.name}`), ...truncHint].join("\n");
    printOut(asJson, res, human);
    return true;
  }

  if (sub === "chat" && rest[0] === "get") {
    validateInvocation("im +chat-get", tokens, ["chat-id", "chat"], 3);
    requireGatewayEnabled(cfg);
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const target = await resolvePwChatTarget(bridge, values);
    const res = await bridge.getChat(target.chatId);
    const kindLabel = res.conversation_kind === "dm" ? (res.self_chat ? "self_dm" : "dm") : res.kind === 3 || res.mode === 2 || res.mode === 3 ? "topic_group" : res.conversation_kind || `kind_${res.kind}`;
    const human = [
      `chat_id: ${res.id}`,
      `name: ${res.name || "(无名会话)"}`,
      `type: ${kindLabel} (kind=${res.kind}, mode=${res.mode})`,
      `writable: ${res.writable ? "yes" : "no"}`,
      `member_count: ${res.member_count}`,
      `owner_id: ${res.owner_id || "-"}`,
      `last_message_id: ${res.last_message_id || "-"}`,
    ].join("\n");
    printOut(asJson, res, human);
    return true;
  }

  if (sub === "history") {
    await runImHistory(ctx);
    return true;
  }

  if (sub === "mget") {
    await runImMget(ctx);
    return true;
  }

  if (sub === "threads") {
    await runImThreads(ctx);
    return true;
  }

  if (sub === "send") {
    validateInvocation(
      "im +messages-send",
      tokens,
      ["chat-id", "chat", "text", "markdown", "stdin", "image", "file", "title", "post", "mention", "name", "idempotency-key", "dry-run"],
      2,
    );
    requireGatewayEnabled(cfg, "运行 feishu-cli setup --with-reply");
    parsePwChatTargetFlags(values);
    const dryRun = Boolean(values["dry-run"]);
    const content = parsePwContent(values, { allowPost: true, readStdin });
    const explicitCid = optionalNonEmptyStr(values["idempotency-key"], "--idempotency-key");
    const cid = explicitCid ? validateCidValue(explicitCid) : `pw-send-${crypto.randomUUID()}`;
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const target = await resolvePwChatTarget(bridge, values);

    if (dryRun) {
      const sendOffHint = cfg.gateway.send_replies ? "" : "（注意：当前 send_replies=false，需开启后才能真实发送）";
      const preview =
        content.kind === "text"
          ? {
              dry_run: true,
              action: "pw.send",
              chat_id: target.chatId,
              ...(target.chatName ? { chat_name: target.chatName } : {}),
              cid,
              kind: content.title || content.post ? "post" : "text",
              format: content.format,
              ...(content.title ? { title: content.title } : {}),
              ...(content.post !== undefined ? { post: content.post } : {}),
              ...(content.mentions.length ? { mentions: content.mentions } : {}),
              text_bytes: Buffer.byteLength(content.text, "utf8"),
              text_preview: truncate(content.text.trim(), 200),
              send_replies_enabled: cfg.gateway.send_replies,
            }
          : {
              dry_run: true,
              action: "pw.send",
              chat_id: target.chatId,
              ...(target.chatName ? { chat_name: target.chatName } : {}),
              cid,
              kind: content.kind,
              name: content.name,
              file_path: content.filePath,
              size: content.size,
              sha256: content.sha256,
              send_replies_enabled: cfg.gateway.send_replies,
            };
      const human =
        content.kind === "text"
          ? `[dry-run] 拟向 ${target.chatName || target.chatId} 发送个人 Web ${content.title || content.post ? "帖子" : "消息"}（format=${content.format}${content.mentions.length ? `，mentions=${content.mentions.length}` : ""}，cid=${cid}）${sendOffHint}`
          : `[dry-run] 拟向 ${target.chatName || target.chatId} 发送个人 Web ${content.kind === "image" ? "图片" : "文件"}「${content.name}」（${content.size} bytes，cid=${cid}）${sendOffHint}`;
      printOut(asJson, preview, human);
      return true;
    }

    if (content.kind === "text") {
      let res;
      try {
        res = await bridge.sendVerifiedMessage({
          chat_id: target.chatId,
          text: content.text,
          format: content.format,
          ...(content.mentions.length ? { mentions: content.mentions } : {}),
          ...(content.title ? { title: content.title } : {}),
          ...(content.post !== undefined ? { post: content.post } : {}),
          cid,
        });
      } catch (sendErr) {
        throw new CliOperationError(errMsg(sendErr), { cid, chat_id: target.chatId }, sendErr);
      }
      printOut(
        asJson,
        {
          chat_id: target.chatId,
          ...(target.chatName ? { chat_name: target.chatName } : {}),
          cid,
          format: content.format,
          ...(content.mentions.length ? { mentions: content.mentions } : {}),
          ...res,
        },
        `已发送个人 Web ${res.messageType === "post" ? "帖子" : "消息"}（messageId: ${res.messageId}${res.threadId ? `，threadId: ${res.threadId}` : ""}）`,
      );
      return true;
    }

    let mediaRes;
    try {
      mediaRes = await bridge.sendVerifiedMedia({
        chat_id: target.chatId,
        media_kind: content.kind,
        name: content.name,
        data: content.data,
        cid,
      });
    } catch (sendErr) {
      throw new CliOperationError(errMsg(sendErr), { cid, chat_id: target.chatId }, sendErr);
    }
    printOut(
      asJson,
      {
        chat_id: target.chatId,
        ...(target.chatName ? { chat_name: target.chatName } : {}),
        cid,
        name: content.name,
        ...mediaRes,
      },
      `已发送个人 Web ${content.kind === "image" ? "图片" : "文件"}「${content.name}」（messageId: ${mediaRes.messageId}，resourceKey: ${mediaRes.resourceKey}）`,
    );
    return true;
  }

  if (sub === "reply") {
    validateInvocation(
      "im +messages-reply",
      tokens,
      [
        "chat-id",
        "chat",
        "message-id",
        "root-id",
        "text",
        "markdown",
        "stdin",
        "image",
        "file",
        "reply-in-thread",
        "quote",
        "mention",
        "name",
        "idempotency-key",
        "dry-run",
      ],
      2,
    );
    requireGatewayEnabled(cfg, "运行 feishu-cli setup --with-reply");
    parsePwChatTargetFlags(values);
    const dryRun = Boolean(values["dry-run"]);
    const messageId = requireGatewayId(values["message-id"], "--message-id");
    const rootId = optionalGatewayId(values["root-id"], "--root-id");
    const wantInThread = Boolean(values["reply-in-thread"]);
    const wantQuote = Boolean(values.quote);
    if (wantInThread && wantQuote) {
      throw new Error("--reply-in-thread 与 --quote 不能同时指定，请二选一");
    }
    const inThread: boolean | undefined = wantInThread ? true : wantQuote ? false : undefined;
    const content = parsePwContent(values, { allowPost: false, readStdin });
    const explicitCid = optionalNonEmptyStr(values["idempotency-key"], "--idempotency-key");
    const cid = explicitCid ? validateCidValue(explicitCid) : `pw-reply-${crypto.randomUUID()}`;
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const target = await resolvePwChatTarget(bridge, values);

    if (dryRun) {
      const sendOffHint = cfg.gateway.send_replies ? "" : "（注意：当前 send_replies=false，需开启后才能真实发送）";
      const modeLabel = inThread === true ? "in_thread" : inThread === false ? "quote" : "auto";
      const preview =
        content.kind === "text"
          ? {
              dry_run: true,
              action: "pw.reply",
              chat_id: target.chatId,
              ...(target.chatName ? { chat_name: target.chatName } : {}),
              message_id: messageId,
              ...(rootId ? { root_id: rootId } : {}),
              reply_mode: modeLabel,
              cid,
              kind: "text",
              format: content.format,
              ...(content.mentions.length ? { mentions: content.mentions } : {}),
              text_bytes: Buffer.byteLength(content.text, "utf8"),
              text_preview: truncate(content.text.trim(), 200),
              send_replies_enabled: cfg.gateway.send_replies,
            }
          : {
              dry_run: true,
              action: "pw.reply",
              chat_id: target.chatId,
              ...(target.chatName ? { chat_name: target.chatName } : {}),
              message_id: messageId,
              ...(rootId ? { root_id: rootId } : {}),
              reply_mode: modeLabel,
              cid,
              kind: content.kind,
              name: content.name,
              file_path: content.filePath,
              size: content.size,
              sha256: content.sha256,
              send_replies_enabled: cfg.gateway.send_replies,
            };
      const human =
        content.kind === "text"
          ? `[dry-run] 拟在 ${target.chatName || target.chatId} 回复消息 ${messageId}（mode=${modeLabel}，format=${content.format}，cid=${cid}）${sendOffHint}`
          : `[dry-run] 拟在 ${target.chatName || target.chatId} 以${content.kind === "image" ? "图片" : "文件"}「${content.name}」回复消息 ${messageId}（mode=${modeLabel}，cid=${cid}）${sendOffHint}`;
      printOut(asJson, preview, human);
      return true;
    }

    if (content.kind === "text") {
      let res;
      try {
        res = await bridge.sendVerifiedReply({
          chat_id: target.chatId,
          message_id: messageId,
          root_id: rootId,
          text: content.text,
          format: content.format,
          ...(content.mentions.length ? { mentions: content.mentions } : {}),
          ...(inThread !== undefined ? { in_thread: inThread } : {}),
          cid,
        });
      } catch (sendErr) {
        throw new CliOperationError(errMsg(sendErr), { cid, chat_id: target.chatId }, sendErr);
      }
      printOut(
        asJson,
        {
          chat_id: target.chatId,
          ...(target.chatName ? { chat_name: target.chatName } : {}),
          cid,
          format: content.format,
          ...(content.mentions.length ? { mentions: content.mentions } : {}),
          ...(inThread !== undefined ? { in_thread: inThread } : {}),
          ...res,
        },
        `已发送个人 Web 回复（replyId: ${res.replyId || "pending"}${res.threadId ? `，threadId: ${res.threadId}` : ""}）`,
      );
      return true;
    }

    let mediaRes;
    try {
      mediaRes = await bridge.sendVerifiedMedia({
        chat_id: target.chatId,
        media_kind: content.kind,
        name: content.name,
        data: content.data,
        reply_to: messageId,
        ...(rootId ? { root_id: rootId } : {}),
        ...(inThread !== undefined ? { in_thread: inThread } : {}),
        cid,
      });
    } catch (sendErr) {
      throw new CliOperationError(errMsg(sendErr), { cid, chat_id: target.chatId }, sendErr);
    }
    printOut(
      asJson,
      {
        chat_id: target.chatId,
        ...(target.chatName ? { chat_name: target.chatName } : {}),
        cid,
        name: content.name,
        ...(inThread !== undefined ? { in_thread: inThread } : {}),
        ...mediaRes,
      },
      `已以${content.kind === "image" ? "图片" : "文件"}回复消息 ${messageId}（messageId: ${mediaRes.messageId}，resourceKey: ${mediaRes.resourceKey}）`,
    );
    return true;
  }

  if (sub === "react" && (rest[0] === "add" || rest[0] === "delete")) {
    const op = rest[0];
    validateInvocation(`im ${op === "add" ? "+reactions-add" : "+reactions-delete"}`, tokens, ["chat-id", "chat", "message-id", "emoji", "dry-run"], 3);
    requireGatewayEnabled(cfg, "运行 feishu-cli setup --with-reply");
    const dryRun = Boolean(values["dry-run"]);
    const messageId = requireGatewayId(values["message-id"], "--message-id");
    const rawEmoji = optionalNonEmptyStr(values.emoji, "--emoji");
    if (!rawEmoji) throw new Error("缺少必填参数 --emoji");
    const emoji = validateReactionType(rawEmoji);
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const target = await resolvePwChatTarget(bridge, values);

    if (dryRun) {
      const sendOffHint = cfg.gateway.send_replies ? "" : "（注意：当前 send_replies=false，需开启后才能真实发送）";
      const preview = {
        dry_run: true,
        action: `pw.react.${op}`,
        chat_id: target.chatId,
        ...(target.chatName ? { chat_name: target.chatName } : {}),
        message_id: messageId,
        emoji,
        send_replies_enabled: cfg.gateway.send_replies,
      };
      printOut(
        asJson,
        preview,
        `[dry-run] 拟在 ${target.chatName || target.chatId} 对消息 ${messageId} ${op === "add" ? "添加" : "撤回"}表情 ${emoji}${sendOffHint}`,
      );
      return true;
    }

    const reactArgs = {
      chat_id: target.chatId,
      message_id: messageId,
      reaction_type: emoji,
      ...(target.chatName ? { conv_name: target.chatName } : {}),
    };
    const res =
      op === "add" ? await bridge.sendVerifiedReaction(reactArgs) : await bridge.deleteVerifiedReaction(reactArgs);
    printOut(
      asJson,
      {
        chat_id: target.chatId,
        ...(target.chatName ? { chat_name: target.chatName } : {}),
        message_id: messageId,
        emoji,
        action: op,
        count: res.count,
      },
      op === "add" ? `已添加个人 Web 表情 ${emoji}（当前计数：${res.count}）` : `已撤回个人 Web 表情 ${emoji}（当前计数：${res.count}）`,
    );
    return true;
  }

  if (sub === "media" && rest[0] === "download") {
    validateInvocation("im +messages-resources-download", tokens, ["chat-id", "chat", "message-id", "file-key", "output", "force"], 3);
    requireGatewayEnabled(cfg);
    const messageId = requireGatewayId(values["message-id"], "--message-id");
    const resourceKey = optionalNonEmptyStr(values["file-key"], "--file-key");
    const rawOut = optionalNonEmptyStr(values.output, "--output");
    if (!rawOut) throw new Error("缺少必填参数 --output <输出路径>");
    const force = Boolean(values.force);
    assertWritableDownloadDestination(rawOut, force);
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const target = await resolvePwChatTarget(bridge, values);
    const resp = await bridge.downloadMedia({
      chat_id: target.chatId,
      message_id: messageId,
      ...(resourceKey ? { resource_key: resourceKey } : {}),
    });
    if (typeof resp.data_base64 !== "string" || !resp.data_base64) {
      throw new Error("网关返回空的媒体内容");
    }
    const buf = Buffer.from(resp.data_base64, "base64");
    const actualSha = crypto.createHash("sha256").update(buf).digest("hex");
    if (typeof resp.sha256 !== "string" || !SHA256_HEX_RE.test(resp.sha256) || actualSha !== resp.sha256.toLowerCase()) {
      throw new Error("下载媒体 SHA-256 校验失败，已拒绝落盘");
    }
    const outPath = writeDownloadedFile(rawOut, buf, force);
    const outData = {
      chat_id: resp.chat_id,
      ...(target.chatName ? { chat_name: target.chatName } : {}),
      message_id: resp.message_id,
      kind: resp.kind,
      name: resp.name,
      mime: resp.mime,
      size: buf.length,
      sha256: actualSha,
      quality: resp.quality,
      out: outPath,
    };
    printOut(asJson, outData, `已下载${resp.kind === "image" ? "图片" : "文件"}至 ${outPath}（${buf.length} bytes，${resp.mime || "unknown"}）`);
    return true;
  }

  if (sub === "delivery") {
    validateInvocation("im +delivery-get", tokens, ["idempotency-key"], 2);
    requireGatewayEnabled(cfg);
    const rawCid = optionalNonEmptyStr(values["idempotency-key"], "--idempotency-key");
    if (!rawCid) throw new Error("缺少必填参数 --idempotency-key <k>");
    const cid = validateCidValue(rawCid);
    const bridge = new PersonalWebBridge(host, { onNeedsLogin: () => undefined });
    const res = await bridge.getDelivery(cid);
    const human = [
      `cid: ${res.cid}`,
      `status: ${res.status}`,
      `chat_id: ${res.chat_id}`,
      `message_id: ${res.reply_id || "-"}`,
      `root_id: ${res.root_id || "-"}`,
      `parent_id: ${res.parent_id || "-"}`,
      `thread_id: ${res.thread_id || "-"}`,
      `threaded: ${res.threaded ? "yes" : "no"}`,
      ...(res.message_type ? [`message_type: ${res.message_type}`] : []),
      ...(res.resource_key ? [`resource_key: ${res.resource_key}`] : []),
      ...(res.last_error ? [`last_error: ${res.last_error}`] : []),
      `updated_at: ${formatMessageTime(res.updated_at, cfg.owner.timezone)}`,
    ].join("\n");
    printOut(asJson, res, human);
    return true;
  }

  if (sub === "unbind") {
    validateInvocation("unbind", tokens, [], 2);
    const res = unbindPersonalWebAccount(kv);
    printOut(asJson, res, res.previousOwnerId ? `已解绑个人 Web 账号：${res.previousOwnerId}` : "当前未绑定个人 Web 账号（已清理残留状态）");
    return true;
  }

  return false;
}
