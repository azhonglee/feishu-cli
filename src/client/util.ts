import os from "node:os";
import path from "node:path";

/*
 * 网关客户端 SDK 自包含工具（零包外源码依赖）。
 */

let logToStderr = false;

/** `--json` / NDJSON CLI 模式下将所有结构化日志重定向到 stderr，确保 stdout 仅包含机器可读输出。 */
export function setLogToStderr(enabled: boolean): void {
  logToStderr = enabled;
}

export function log(level: "info" | "warn" | "error", msg: string, extra: Record<string, unknown> = {}): void {
  const line = JSON.stringify({ t: new Date().toISOString(), level, msg, ...extra });
  (logToStderr || level === "error" ? process.stderr : process.stdout).write(line + "\n");
}

export function expandHome(p: string, env: NodeJS.ProcessEnv = process.env): string {
  if (p === "~") return env.HOME?.trim() || os.homedir();
  if (p.startsWith("~/")) return path.join(env.HOME?.trim() || os.homedir(), p.slice(2));
  return p;
}

export function errMsg(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

export function truncate(s: string, max: number): string {
  return s.length <= max ? s : s.slice(0, max) + `\n…（已截断，原长 ${s.length} 字符）`;
}

export function deepFind(obj: unknown, key: string): unknown {
  if (obj === null || typeof obj !== "object") return undefined;
  if (!Array.isArray(obj) && key in (obj as Record<string, unknown>)) return (obj as Record<string, unknown>)[key];
  for (const v of Object.values(obj as Record<string, unknown>)) {
    const found = deepFind(v, key);
    if (found !== undefined) return found;
  }
  return undefined;
}

function isRealActorName(s: string): boolean {
  return !!s && !/^\d+$/.test(s);
}

/** 剥离「私聊：」前缀并过滤占位名（“群聊(…)”/“私聊：数字”/“群聊”/“私聊”），返回可比对的真实会话/对端名。 */
export function realConvName(s: string): string {
  const t = s.trim();
  if (!t) return "";
  if (t.startsWith("私聊：")) {
    const rest = t.slice("私聊：".length).trim();
    if (!rest || rest === "私聊" || rest === "本人" || !isRealActorName(rest)) return "";
    return rest;
  }
  if (/^(群聊|私聊)($|\()/.test(t)) return "";
  return t;
}

export function isRealConvName(s: string): boolean {
  return !!realConvName(s);
}

/**
 * 静态剥离敏感环境变量清单（覆盖网关与客户端自身的控制 / 凭据变量；外部宿主特有变量通过 `extraKeys` 传入）。
 * 网关客户端派生的子进程（如解析 oc_ 群名的 lark-cli）一律经 `scrubPersonalWebEnv` 剥离，避免令牌、加密密钥与凭据目录泄露。
 */
export const STATIC_SCRUBBED_ENV_KEYS = [
  "FEISHU_GW_KEY",
  "FEISHU_GW_CRED_FILE",
  "FEISHU_GW_CONFIG",
  "FEISHU_GW_READ_TOKEN",
  "FEISHU_GW_REPLY_TOKEN",
  "FEISHU_GW_LOCK",
  "FEISHU_GW_LOG",
  "FEISHU_GW_LOG_MAX_BYTES",
  "FEISHU_GW_DAEMON_READY_FD",
  "FEISHU_GW_RESTART_DELAY_MS",
  "FEISHU_CONFIG",
  "FEISHU_GW_CLIENT_CONFIG",
  "CREDENTIALS_DIRECTORY",
] as const;

/** 以静态清单 + 调用方额外键名（如自定义 *_token_env）剥离子进程环境变量（显式清单，非前缀通配）。 */
export function scrubPersonalWebEnv(base: NodeJS.ProcessEnv, extraKeys: Iterable<string> = []): NodeJS.ProcessEnv {
  const out: NodeJS.ProcessEnv = { ...base };
  for (const k of STATIC_SCRUBBED_ENV_KEYS) delete out[k];
  for (const k of extraKeys) {
    const t = k.trim();
    if (t) delete out[t];
  }
  return out;
}
