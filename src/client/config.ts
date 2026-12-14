import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import YAML from "yaml";
import { z } from "zod";
import { ENV_NAME_RE, validateLoopbackGatewayUrl } from "../protocol.ts";
import { expandHome } from "./util.ts";

const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

const FALLBACK_CLIENT_YAML = `# feishu-cli 客户端配置（由 feishu-cli setup 生成，请勿提交到版本库）。
data_dir: ~/.feishu-cli
bins:
  lark: lark-cli
owner:
  open_id: ""
  timezone: Asia/Shanghai

gateway:
  enabled: false
  gateway_socket: ""
  gateway_url: ""
  read_token_env: FEISHU_GW_READ_TOKEN
  reply_token_env: FEISHU_GW_REPLY_TOKEN
  agent_trigger: false
  send_replies: false
  deny_chats: []
`;

/**
 * 网关客户端连接配置（调用方侧：如何连上独立部署的 feishu-gateway；与网关侧 gateway.yaml 相互独立）。
 * 外部宿主与独立 CLI 客户端配置文件的 `gateway` 段共享同一形状。
 */
export const GatewayClientConfigSchema = z.object({
  enabled: z.boolean().default(false),
  gateway_socket: z.string().default(""),
  gateway_url: z.string().default(""),
  read_token_env: z.string().default("FEISHU_GW_READ_TOKEN"),
  reply_token_env: z.string().default("FEISHU_GW_REPLY_TOKEN"),
  agent_trigger: z.boolean().default(false),
  send_replies: z.boolean().default(false),
  deny_chats: z.array(z.string()).default([]),
});

export type GatewayClientConfig = z.infer<typeof GatewayClientConfigSchema>;

export function validateGatewayClientConfig(gw: GatewayClientConfig): Array<{ path: string; message: string }> {
  const issues: Array<{ path: string; message: string }> = [];
  const readEnv = gw.read_token_env.trim();
  const replyEnv = gw.reply_token_env.trim();
  if (readEnv && !ENV_NAME_RE.test(readEnv)) {
    issues.push({ path: "gateway.read_token_env", message: `环境变量名不合法：${readEnv}` });
  }
  if (replyEnv && !ENV_NAME_RE.test(replyEnv)) {
    issues.push({ path: "gateway.reply_token_env", message: `环境变量名不合法：${replyEnv}` });
  }
  if (readEnv && replyEnv && readEnv === replyEnv) {
    issues.push({ path: "gateway.reply_token_env", message: "read_token_env 与 reply_token_env 不能使用同一个环境变量名" });
  }
  const sock = gw.gateway_socket.trim();
  const url = gw.gateway_url.trim();
  if (gw.enabled && !sock && !url) {
    issues.push({ path: "gateway", message: "启用 gateway 时必须配置 gateway_socket 或 gateway_url" });
  }
  if (sock && url) {
    issues.push({ path: "gateway", message: "gateway_socket 与 gateway_url 不能同时设置" });
  }
  if (url) {
    try {
      validateLoopbackGatewayUrl(url);
    } catch (e) {
      issues.push({ path: "gateway.gateway_url", message: e instanceof Error ? e.message : String(e) });
    }
  }
  return issues;
}

/**
 * feishu-cli 客户端配置文件（data_dir / bins.lark / owner / gateway）。
 * 数据目录保存客户端状态库 `feishu.db`（事件游标、账号绑定、发送去重与会话别名缓存）。
 */
export const PwClientConfigSchema = z.object({
  data_dir: z.string().default("~/.feishu-cli"),
  bins: z
    .object({
      lark: z.string().default("lark-cli"),
    })
    .prefault({}),
  owner: z
    .object({
      open_id: z.string().default(""),
      timezone: z.string().default("Asia/Shanghai"),
    })
    .prefault({}),
  gateway: GatewayClientConfigSchema.prefault({}),
});

export interface PwClientConfig {
  file: string;
  dataDir: string;
  bins: { lark: string };
  owner: { open_id: string; timezone: string };
  gateway: GatewayClientConfig;
}

/** 客户端配置路径：FEISHU_GW_CLIENT_CONFIG → ~/.feishu-cli/client.yaml。 */
export function defaultPwClientConfigPath(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env.FEISHU_GW_CLIENT_CONFIG?.trim();
  if (fromEnv) return expandHome(fromEnv, env);
  const home = env.HOME?.trim() || os.homedir();
  return path.join(home, ".feishu-cli", "client.yaml");
}

function readClientTemplate(): string {
  try {
    return fs.readFileSync(path.join(PKG_ROOT, "client.example.yaml"), "utf8");
  } catch {
    return FALLBACK_CLIENT_YAML;
  }
}

/** 仅当目标客户端配置文件不存在时原子创建（0600，不跟随符号链接），绝不覆盖已有配置。 */
export function ensurePwClientConfigFile(cfgPath: string): "created" | "reused" {
  try {
    const st = fs.lstatSync(cfgPath);
    if (st.isDirectory()) {
      throw new Error(`配置文件路径 ${cfgPath} 是目录，无法作为 client.yaml`);
    }
    return "reused";
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  }

  fs.mkdirSync(path.dirname(cfgPath), { recursive: true });
  const flags = fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL | (fs.constants.O_NOFOLLOW ?? 0);
  let fd: number | undefined;
  try {
    fd = fs.openSync(cfgPath, flags, 0o600);
    if (process.platform !== "win32") fs.fchmodSync(fd, 0o600);
    fs.writeFileSync(fd, readClientTemplate(), "utf8");
    fs.fsyncSync(fd);
    return "created";
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "EEXIST") return "reused";
    throw e;
  } finally {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        // ignore
      }
    }
  }
}

export function loadPwClientConfig(
  file?: string,
  opts: { required?: boolean; env?: NodeJS.ProcessEnv } = {},
): PwClientConfig {
  const env = opts.env ?? process.env;
  const resolvedFile = file ? expandHome(file, env) : defaultPwClientConfigPath(env);
  const required = opts.required ?? Boolean(env.FEISHU_GW_CLIENT_CONFIG?.trim());
  let raw: unknown = {};
  try {
    raw = YAML.parse(fs.readFileSync(resolvedFile, "utf8")) ?? {};
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" && !required) raw = {};
    else if (code === "ENOENT") throw new Error(`找不到网关客户端配置文件 ${resolvedFile}`);
    else throw new Error(`无法读取网关客户端配置文件 ${resolvedFile}：${e instanceof Error ? e.message : String(e)}`);
  }
  const parsed = PwClientConfigSchema.safeParse(raw);
  if (!parsed.success) {
    throw new Error(`网关客户端配置文件 ${resolvedFile} 有误：\n${z.prettifyError(parsed.error)}`);
  }
  const issues = validateGatewayClientConfig(parsed.data.gateway);
  if (issues.length) {
    throw new Error(`网关客户端配置有误：\n${issues.map((i) => `- ${i.path}: ${i.message}`).join("\n")}`);
  }
  const dataDir = path.resolve(expandHome(parsed.data.data_dir, env));
  fs.mkdirSync(dataDir, { recursive: true });
  return {
    file: resolvedFile,
    dataDir,
    bins: parsed.data.bins,
    owner: parsed.data.owner,
    gateway: parsed.data.gateway,
  };
}
