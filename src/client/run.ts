import fs from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { GatewayHttpError } from "../protocol.ts";
import { GatewayProtocolIncompatibleError, PermanentGatewayReplyError, type PersonalWebHost } from "./bridge.ts";
import { defaultPwClientConfigPath, loadPwClientConfig, type PwClientConfig } from "./config.ts";
import { SqliteKvStore } from "./kv.ts";
import { createLarkChatNameResolver } from "./lark-chat-name.ts";
import { CliOperationError, handleClientCommand } from "./commands.ts";
import { errMsg, expandHome, setLogToStderr } from "./util.ts";

const CLIENT_GLOBAL_OPTS = `全局选项：
  -c, --config <path>   客户端配置文件（默认 FEISHU_GW_CLIENT_CONFIG → ~/.feishu-cli/client.yaml）
  --json                输出机器可读 JSON 信封（{ ok, data | error }）
  -h, --help            显示帮助`;

/** 直接交给本入口的顶层客户端命令的帮助（im / event 的帮助由 main.ts 生成）。 */
export const CLIENT_COMMAND_USAGE: Record<string, string> = {
  status: "用法：feishu-cli status [--timeout <ms>]\n\n检测网关连接、登录态、读写令牌与协议兼容状态。",
  setup: `用法：feishu-cli setup [--gateway-config <path>] [--socket <path>|--url <url>] [--with-reply|--no-reply] [--verify|--no-verify]
                        [--read-token-file <path>] [--reply-token-file <path>]

接入本机或远端网关：写入客户端配置 gateway 段与 0600 令牌文件（--with-reply 同时开启发送 / 回复）。`,
  unbind: "用法：feishu-cli unbind\n\n解除工作区与个人 Web 账号绑定（清除绑定、事件游标与客户端状态）。",
  rpc: "用法：feishu-cli rpc <method> --json < params.json\n\n机器接口：stdin 传 JSON 参数，stdout 输出 { ok, data | error } 信封（方法清单见 feishu-cli rpc version）。",
};

function printOut(asJson: boolean, data: unknown, human: string): void {
  if (asJson) process.stdout.write(JSON.stringify({ ok: true, data }, null, 2) + "\n");
  else if (human) process.stdout.write(human.endsWith("\n") ? human : `${human}\n`);
}

function extractCliErrorCode(err: unknown): string | undefined {
  const raw = err instanceof CliOperationError ? err.cause : err;
  if (raw instanceof PermanentGatewayReplyError || raw instanceof GatewayHttpError || raw instanceof GatewayProtocolIncompatibleError) {
    return raw.code?.trim() || undefined;
  }
  return undefined;
}

/** 错误是否确定不可重试（调用方据此决定放弃还是退避重试；未知错误一律按可重试处理）。 */
function isPermanentCliError(err: unknown): boolean {
  const raw = err instanceof CliOperationError ? err.cause : err;
  if (raw instanceof PermanentGatewayReplyError) return true;
  if (raw instanceof GatewayHttpError) return raw.permanent;
  return false;
}

function makePwHost(cfg: PwClientConfig, kv: SqliteKvStore): PersonalWebHost {
  return {
    getConfig: () => ({
      dataDir: cfg.dataDir,
      timezone: cfg.owner.timezone,
      deliveryEnabled: true,
      gateway: cfg.gateway,
    }),
    kv,
    getChatName: createLarkChatNameResolver({
      larkBin: cfg.bins.lark,
      cwd: cfg.dataDir,
      scrubEnvKeys: [cfg.gateway.read_token_env, cfg.gateway.reply_token_env],
    }),
  };
}

/**
 * `feishu-cli im|event|status|setup|unbind|rpc` 的执行入口（argv 为 main.ts 翻译后的内部子命令及其参数）。返回进程退出码（0 成功，1 失败）。
 * 错误信封：`{ ok: false, error: { code?, permanent, message, ...details } }`。
 */
export async function runClientCommand(argv: string[]): Promise<number> {
  const parsed = parseArgs({
    args: argv,
    allowPositionals: true,
    strict: false,
    tokens: true,
    options: {
      config: { type: "string", short: "c" },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
      "chat-id": { type: "string" },
      chat: { type: "string" },
      "message-id": { type: "string" },
      "root-id": { type: "string" },
      "reply-in-thread": { type: "boolean", default: false },
      quote: { type: "boolean", default: false },
      markdown: { type: "string" },
      text: { type: "string" },
      title: { type: "string" },
      post: { type: "boolean", default: false },
      mention: { type: "string", multiple: true },
      image: { type: "string" },
      name: { type: "string" },
      query: { type: "string" },
      "page-size": { type: "string" },
      "page-token": { type: "string" },
      "file-key": { type: "string" },
      output: { type: "string" },
      force: { type: "boolean", default: false },
      "dry-run": { type: "boolean", default: false },
      file: { type: "string" },
      stdin: { type: "boolean", default: false },
      emoji: { type: "string" },
      "idempotency-key": { type: "string" },
      timeout: { type: "string" },
      "gateway-config": { type: "string" },
      socket: { type: "string" },
      url: { type: "string" },
      "read-token": { type: "string" },
      "read-token-file": { type: "string" },
      "reply-token": { type: "string" },
      "reply-token-file": { type: "string" },
      "with-reply": { type: "boolean", default: false },
      "no-reply": { type: "boolean", default: false },
      verify: { type: "boolean", default: false },
      "no-verify": { type: "boolean", default: false },
      start: { type: "string" },
      end: { type: "string" },
      order: { type: "string" },
      "page-all": { type: "boolean" },
      "page-limit": { type: "string" },
      concise: { type: "boolean" },
      "download-resources": { type: "boolean" },
      "output-dir": { type: "string" },
      "message-ids": { type: "string" },
      thread: { type: "string" },
      types: { type: "string" },
      "event-types": { type: "string" },
    },
  });
  const asJson = Boolean(parsed.values.json);
  const [sub, ...rest] = parsed.positionals;
  if (asJson || sub === "listen" || sub === "rpc") setLogToStderr(true);
  if (parsed.values.help || !sub || sub === "help") {
    const usage = sub ? CLIENT_COMMAND_USAGE[sub] : undefined;
    process.stdout.write(`${usage ? `${usage}\n\n${CLIENT_GLOBAL_OPTS}` : "运行 feishu-cli --help 查看用法"}\n`);
    return 0;
  }
  // handleClientCommand 的参数校验按「入口 + 子命令」两级位置参数计数
  const tokens = [{ kind: "positional" as const, value: "feishu-cli" }, ...(parsed.tokens ?? [])].map((t) =>
    t.kind === "positional" ? { kind: "positional" as const, value: t.value } : t,
  );
  try {
    const explicit = typeof parsed.values.config === "string" && parsed.values.config.trim();
    const cfgPath = explicit ? path.resolve(expandHome(String(parsed.values.config).trim())) : defaultPwClientConfigPath();
    const cfg = loadPwClientConfig(cfgPath, { required: sub === "setup" ? false : explicit ? true : undefined });
    const kv = new SqliteKvStore(cfg.dataDir);
    try {
      const handled = await handleClientCommand({
        sub,
        rest,
        values: parsed.values as Record<string, unknown>,
        tokens: tokens as never,
        asJson,
        cfg,
        kv,
        host: makePwHost(cfg, kv),
        printOut,
        readStdin: () => fs.readFileSync(0, "utf8"),
      });
      if (!handled) throw new Error(`未知命令：${[sub, ...rest].filter(Boolean).join(" ")}（运行 feishu-cli --help 查看用法）`);
      return 0;
    } finally {
      kv.close();
    }
  } catch (e) {
    const msg = errMsg(e);
    const code = extractCliErrorCode(e);
    const details = e instanceof CliOperationError ? e.details : undefined;
    if (asJson) {
      process.stdout.write(
        JSON.stringify({ ok: false, error: { ...(code ? { code } : {}), permanent: isPermanentCliError(e), message: msg, ...(details ?? {}) } }, null, 2) + "\n",
      );
    } else {
      const codePrefix = code ? `[${code}] ` : "";
      const cidSuffix = typeof details?.cid === "string" && details.cid ? `（cid: ${details.cid}）` : "";
      process.stderr.write(`错误：${codePrefix}${msg}${cidSuffix}\n`);
    }
    return 1;
  }
}
