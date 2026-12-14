import { execFile } from "node:child_process";
import { deepFind, scrubPersonalWebEnv } from "./util.ts";

/**
 * 经本机官方 `lark-cli` 解析 `oc_` 开放群 ID 的群名（用于 deny_chats 群名规则的 fail-closed 判定）。
 * 子进程环境剥离网关读写令牌等敏感变量；失败（超时 / 未登录 / 解析失败）一律返回空串交由调用方 fail-closed。
 */
export function createLarkChatNameResolver(opts: {
  larkBin: string;
  cwd: string;
  scrubEnvKeys: Iterable<string>;
  env?: NodeJS.ProcessEnv;
}): (openChatId: string, o?: { timeoutMs?: number; signal?: AbortSignal }) => Promise<string> {
  const extraKeys = [...opts.scrubEnvKeys];
  // 与宿主 runProcess 同一套静态清单 + 调用方配置的令牌变量名；另剥离所有 FEISHU_GW_* 作为纵深防御
  const childEnv = () => {
    const env = scrubPersonalWebEnv(opts.env ?? process.env, extraKeys);
    for (const k of Object.keys(env)) if (k.startsWith("FEISHU_GW_")) delete env[k];
    return env;
  };
  const runOnce = (args: string[], timeoutMs: number, signal?: AbortSignal) =>
    new Promise<string>((resolve) => {
      execFile(
        opts.larkBin,
        args,
        { cwd: opts.cwd, env: childEnv(), timeout: timeoutMs, killSignal: "SIGKILL", signal, maxBuffer: 4 * 1024 * 1024 },
        (err, stdout) => {
          if (err) return resolve("");
          try {
            const t = String(stdout).trim();
            const env = t.startsWith("{") ? (JSON.parse(t) as { ok?: boolean; data?: unknown }) : undefined;
            // 仅接受明确成功（ok: true）的 lark-cli 信封，避免把异常输出误当群名影响 oc_ 排除规则比对
            if (!env || env.ok !== true) return resolve("");
            const name = deepFind(env.data, "name");
            resolve(typeof name === "string" ? name.trim() : "");
          } catch {
            resolve("");
          }
        },
      );
    });
  return async (openChatId, o = {}) => {
    const cid = openChatId.trim();
    if (!cid.startsWith("oc_")) return "";
    const args = ["im", "chats", "get", "--params", JSON.stringify({ chat_id: cid })];
    for (const as of ["user", "bot"] as const) {
      if (o.signal?.aborted) return "";
      const name = await runOnce([...args, "--as", as], o.timeoutMs ?? 5_000, o.signal);
      if (name) return name;
    }
    return "";
  };
}
