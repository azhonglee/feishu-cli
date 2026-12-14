/**
 * `feishu-cli` 统一入口：以个人身份收发飞书消息（命令形态对齐 lark-cli im 的 `+shortcut`），网关服务端位于 `gateway` 子命令下。
 *
 *   feishu-cli im +<shortcut> [选项]     收发消息 / 查询会话（见 IM_SHORTCUTS）
 *   feishu-cli event consume [选项]      持续接收事件（NDJSON stdout）
 *   feishu-cli status|setup|unbind       客户端接入与体检
 *   feishu-cli rpc <method> --json       机器接口（供外部宿主以子进程集成）
 *   feishu-cli gateway <命令>            网关服务端（init/run/stop/login/status/logout/tokens/capabilities/delivery）
 *
 * im / event 命令统一翻译为客户端内部子命令后交给 runClientCommand，共享同一套配置加载、排除规则与 JSON 错误信封。
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { classifyCliExitCode, runGatewayCli } from "./cli.ts";
import { runClientCommand } from "./client/run.ts";
import { LISTEN_EVENT_TYPES } from "./client/commands.ts";
import { DEFAULT_RESOURCES_DIR } from "./client/im-read.ts";

interface ImShortcut {
  /** 翻译后的客户端内部子命令（位置参数） */
  target: string[];
  /** lark-cli 风格选项别名 → 规范选项名（如 --reaction-type → --emoji） */
  renames?: Record<string, string>;
  summary: string;
  usage: string;
  /** 额外的前置校验（如 +chat-search 必须带 --query） */
  check?: (argv: string[]) => string | undefined;
}

const CONTENT_FLAGS = "(--text <s|@file|->|--markdown <s|@file|->|--stdin|--image <path>|--file <path>)";

export const IM_SHORTCUTS: Record<string, ImShortcut> = {
  "+messages-send": {
    target: ["send"],
    summary: "以个人身份发送纯文本 / Markdown / 帖子 / 图片 / 文件（支持原生 @人、幂等键与 --dry-run 预检）",
    usage: `(--chat-id <id>|--chat <群名>) ${CONTENT_FLAGS} [--title <t>] [--post] [--mention <uid:name>]... [--name <filename>] [--idempotency-key <k>] [--dry-run]`,
  },
  "+messages-reply": {
    target: ["reply"],
    summary: "回复消息（--reply-in-thread 话题内回复 / --quote 主窗口引用；支持图片与文件回复）",
    usage: `(--chat-id <id>|--chat <群名>) --message-id <id> [--root-id <id>] ${CONTENT_FLAGS} [--reply-in-thread|--quote] [--mention <uid:name>]... [--idempotency-key <k>] [--dry-run]`,
  },
  "+chat-list": {
    target: ["chats"],
    summary: "列出网关已缓存的会话（--types group,p2p 过滤类型）",
    usage: "[--types group,p2p] [--page-size <1..200>]",
  },
  "+chat-search": {
    target: ["chats"],
    summary: "按名称或 chat_id 关键词搜索会话（查找原生 chat_id）",
    usage: "--query <关键词> [--types group,p2p] [--page-size <1..200>]",
    check: (argv) => (argv.some((a) => a === "--query" || a.startsWith("--query=")) ? undefined : "+chat-search 需要 --query <关键词>"),
  },
  "+chat-get": {
    target: ["chat", "get"],
    summary: "查看单个会话详情（类型 / 话题模式 / 成员数 / 可写状态）",
    usage: "(--chat-id <id>|--chat <群名>)",
  },
  "+chat-messages-list": {
    target: ["history"],
    summary: "拉取会话消息（时间窗、排序、自动翻页、发送者名、--concise、--download-resources）",
    usage:
      "(--chat-id <id>|--chat <群名>) [--start <time>] [--end <time>] [--order asc|desc] [--page-size <1..20>] [--page-token <t>] [--page-all] [--page-limit <n>] [--concise] [--download-resources [--output-dir <dir>]]",
  },
  "+threads-messages-list": {
    target: ["threads"],
    summary: "拉取话题内回复（默认升序；--thread 可给话题 ID 或话题内任一消息 ID，根消息单列）",
    usage:
      "(--chat-id <id>|--chat <群名>) --thread <id> [--order asc|desc] [--page-size <1..50>] [--page-token <t>] [--page-all] [--page-limit <n>] [--concise] [--download-resources [--output-dir <dir>]]",
  },
  "+messages-mget": {
    target: ["mget"],
    summary: "按消息 ID 批量读取同一会话内的消息（≤50 条）",
    usage: "(--chat-id <id>|--chat <群名>) --message-ids <id1,id2,...> [--concise] [--download-resources [--output-dir <dir>]]",
  },
  "+messages-resources-download": {
    target: ["media", "download"],
    summary: "下载消息中的原图或原文件（含富文本内嵌图，SHA-256 校验后 0600 落盘）",
    usage: "(--chat-id <id>|--chat <群名>) --message-id <id> [--file-key <key>] --output <path> [--force]",
  },
  "+reactions-add": {
    target: ["react", "add"],
    renames: { "reaction-type": "emoji" },
    summary: "给消息添加表情回应",
    usage: "(--chat-id <id>|--chat <群名>) --message-id <id> --emoji <type> [--dry-run]",
  },
  "+reactions-delete": {
    target: ["react", "delete"],
    renames: { "reaction-type": "emoji" },
    summary: "撤回自己的表情回应",
    usage: "(--chat-id <id>|--chat <群名>) --message-id <id> --emoji <type> [--dry-run]",
  },
  "+delivery-get": {
    target: ["delivery"],
    summary: "按幂等键查询发送回执（sending / created / verified）",
    usage: "--idempotency-key <k>",
  },
};

const GLOBAL_OPTS = `全局选项：
  -c, --config <path>   客户端配置文件（默认 FEISHU_GW_CLIENT_CONFIG → ~/.feishu-cli/client.yaml）
  --json                输出机器可读 JSON 信封（{ ok, data | error }）
  -h, --help            显示帮助`;

export function imUsage(): string {
  const width = Math.max(...Object.keys(IM_SHORTCUTS).map((k) => k.length));
  const lines = Object.entries(IM_SHORTCUTS).map(([k, v]) => `  ${k.padEnd(width)}  ${v.summary}\n  ${" ".repeat(width)}  ${v.usage}`);
  return `用法：feishu-cli im <+shortcut> [选项]

以个人身份经飞书个人 Web 网关收发消息（命令名对齐 lark-cli im）：
${lines.join("\n")}

说明：
  · --start/--end 支持 ISO 8601、YYYY-MM-DD（按主人时区）或 Unix 时间戳；--download-resources 默认落盘到 ./${DEFAULT_RESOURCES_DIR}/
  · 撤回 / 编辑 / 转发、全局搜索与群成员列表暂不支持（网关协议尚未覆盖）

${GLOBAL_OPTS}`;
}

export const EVENT_USAGE = `用法：feishu-cli event consume [--event-types <t1,t2,...>] [--chat-id <id>] [-c <client.yaml>]

持续接收个人 Web 事件，每行一个 JSON（NDJSON stdout，日志走 stderr）：
  事件类型：${LISTEN_EVENT_TYPES.join(", ")}
  · 默认输出 trigger, needs_login, delete, chat_denied, alert；--event-types message 订阅每条通过排除规则核对的消息
  · chat / chat_peer 为排除规则核对前的会话名观测（供可信宿主学习别名），须显式订阅
  · --chat-id 仅输出该会话的事件（无会话归属的 needs_login / alert 始终输出）

${GLOBAL_OPTS}`;

export const MAIN_USAGE = `用法：feishu-cli <命令> [选项]

以个人身份收发飞书消息的 CLI（经独立常驻的飞书个人 Web 网关）：
  im <+shortcut>          收发消息与查询会话（feishu-cli im --help 查看全部 shortcut）
  event consume           持续接收消息 / 触发 / 撤回等事件（NDJSON）
  status [--timeout <ms>] 检测网关连接、登录与协议兼容状态
  setup [...]             接入本机或远端网关（写入客户端配置与令牌文件，详见 feishu-cli setup --help）
  unbind                  解除工作区与个人 Web 账号绑定
  rpc <method> --json     机器接口（stdin JSON 参数；方法见 feishu-cli rpc version）
  gateway <命令>          网关服务端：init / run / stop / login / status / logout / tokens / capabilities / delivery

${GLOBAL_OPTS}`;

/** 把 lark-cli 风格的选项名翻译为客户端内部选项名（支持 `--flag value` 与 `--flag=value`）。 */
export function renameFlags(argv: readonly string[], renames: Record<string, string> = {}): string[] {
  let passthrough = false;
  return argv.map((a) => {
    if (passthrough) return a;
    if (a === "--") {
      passthrough = true;
      return a;
    }
    const m = /^--([^=]+)(=.*)?$/.exec(a);
    if (!m) return a;
    const to = renames[m[1]!];
    return to ? `--${to}${m[2] ?? ""}` : a;
  });
}

const isHelp = (a: string | undefined) => a === "--help" || a === "-h" || a === "help";

/** 把 `feishu-cli <...>` 翻译为客户端内部 argv；返回 undefined 表示已输出帮助或应交给其它分支。 */
export function translateClientArgv(argv: readonly string[]): { argv: string[] } | { help: string } | { error: string } {
  const [cmd, ...rest] = argv;
  if (cmd === "im") {
    const [shortcut, ...flags] = rest;
    if (!shortcut || isHelp(shortcut)) return { help: imUsage() };
    const def = IM_SHORTCUTS[shortcut];
    if (!def) return { error: `未知 im 命令：${shortcut}（可用：${Object.keys(IM_SHORTCUTS).join(" ")}）` };
    if (flags.some((f) => f === "--help" || f === "-h")) return { help: `用法：feishu-cli im ${shortcut} ${def.usage}\n\n${def.summary}\n\n${GLOBAL_OPTS}` };
    const problem = def.check?.(flags);
    if (problem) return { error: problem };
    return { argv: [...def.target, ...renameFlags(flags, def.renames)] };
  }
  if (cmd === "event") {
    const [sub, ...flags] = rest;
    if (!sub || isHelp(sub) || flags.some((f) => f === "--help" || f === "-h")) return { help: EVENT_USAGE };
    if (sub !== "consume") return { error: `未知 event 命令：${sub}（可用：consume）` };
    return { argv: ["listen", ...flags] };
  }
  if (cmd === "status" || cmd === "setup" || cmd === "unbind" || cmd === "rpc") {
    return { argv: [cmd, ...rest] };
  }
  return { error: `未知命令：${cmd}` };
}

/** 允许全局选项写在命令之前（如 `feishu-cli -c client.yaml --json im +chat-list`）：挪到命令之后再分发。 */
export function hoistGlobalFlags(argv: readonly string[]): string[] {
  const globals: string[] = [];
  let i = 0;
  while (i < argv.length) {
    const a = argv[i]!;
    if (a === "-c" || a === "--config") {
      if (i + 1 >= argv.length) break;
      globals.push(a, argv[i + 1]!);
      i += 2;
    } else if (a.startsWith("--config=") || a === "--json") {
      globals.push(a);
      i += 1;
    } else break;
  }
  if (!globals.length || i >= argv.length) return [...argv];
  const rest = argv.slice(i);
  // gateway 子命令只认 --config / --json（-c 交给它自己的解析报错）；其余命令的全局选项放在子命令位置参数之后
  const head = rest[0] === "im" || rest[0] === "event" ? 2 : 1;
  const moved = rest[0] === "gateway" ? globals.map((g) => (g === "-c" ? "--config" : g)) : globals;
  return [...rest.slice(0, head), ...moved, ...rest.slice(head)];
}

export async function runFeishuCli(rawArgv: string[]): Promise<number> {
  const argv = hoistGlobalFlags(rawArgv);
  const [cmd, ...rest] = argv;
  if (!cmd || isHelp(cmd)) {
    process.stdout.write(MAIN_USAGE + "\n");
    return 0;
  }
  if (cmd === "gateway") {
    await runGatewayCli(rest);
    return typeof process.exitCode === "number" ? process.exitCode : 0;
  }
  const t = translateClientArgv(argv);
  if ("help" in t) {
    process.stdout.write(t.help + "\n");
    return 0;
  }
  if ("error" in t) {
    if (argv.includes("--json")) process.stdout.write(JSON.stringify({ ok: false, error: { code: "invalid_args", permanent: true, message: t.error } }, null, 2) + "\n");
    else process.stderr.write(`错误：${t.error}\n（运行 feishu-cli --help 查看用法）\n`);
    return 2;
  }
  return runClientCommand(t.argv);
}

function isDirectMain(): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try {
    return fs.realpathSync(path.resolve(entry)) === fs.realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return path.resolve(entry) === path.resolve(fileURLToPath(import.meta.url));
  }
}

if (isDirectMain()) {
  runFeishuCli(process.argv.slice(2)).then(
    (code) => {
      process.exitCode = code;
    },
    (e) => {
      process.stderr.write(`错误：${e instanceof Error ? e.message : String(e)}\n`);
      process.exit(classifyCliExitCode(e));
    },
  );
}
