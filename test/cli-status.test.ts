/**
 * feishu-cli gateway status --json 公开状态契约（供外部宿主与脚本以子进程读取）。
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import YAML from "yaml";

const execFileAsync = promisify(execFile);
const GW_CLI = path.join(path.resolve(path.dirname(fileURLToPath(import.meta.url)), ".."), "src", "cli.ts");

async function withTmp(prefix: string, fn: (dir: string) => Promise<void>): Promise<void> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  try {
    await fn(dir);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

describe("feishu-gateway status --json", () => {
  it("feishu-gateway status --json 输出结构化公开状态且不泄露密钥或令牌", async () => {
    await withTmp("fgw-status-json-", async (dir) => {
      const gwCfgFile = path.join(dir, "gateway.yaml");
      const gwDataDir = path.join(dir, "gw-data");
      fs.writeFileSync(
        gwCfgFile,
        YAML.stringify({ data_dir: gwDataDir, listen: { socket: path.join(dir, "gw.sock"), socket_mode: "0660" } }),
        "utf8",
      );

      const { stdout } = await execFileAsync(
        process.execPath,
        ["--experimental-strip-types", "--disable-warning=ExperimentalWarning", GW_CLI, "status", "--json", "--config", gwCfgFile],
        { env: { ...process.env, FEISHU_GW_KEY: "super-secret-do-not-print-123456" } },
      );
      const parsed = JSON.parse(stdout.trim()) as Record<string, unknown>;
      assert.equal(parsed.logged_in, false);
      assert.equal(parsed.credential_status, "missing");
      assert.equal(parsed.key_has_key, true);
      assert.equal(parsed.allow_reply, false);
      assert.equal(parsed.daemon_running, false);
      assert.equal(parsed.daemon_mode, "");
      assert.equal(parsed.daemon_pid, null);
      assert.equal(stdout.includes("super-secret-do-not-print"), false);
      assert.equal("read_token" in parsed, false);
      assert.equal("reply_token" in parsed, false);
    });
  });

});
