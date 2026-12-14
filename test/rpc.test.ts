/**
 * `feishu-cli rpc` 机器接口契约（外部宿主以子进程方式集成的入口）。
 */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { PW_RPC_CONTRACT_VERSION, PW_RPC_METHODS } from "../src/client/rpc.ts";
import { SqliteKvStore } from "../src/client/kv.ts";

const BIN = path.join(path.resolve(path.dirname(fileURLToPath(import.meta.url)), ".."), "bin", "feishu-cli");

function rpc(cfgFile: string, method: string, params: unknown, env: NodeJS.ProcessEnv = {}) {
  const r = spawnSync(BIN, ["rpc", method, "--json", "-c", cfgFile], {
    input: JSON.stringify(params),
    encoding: "utf8",
    env: { PATH: process.env.PATH, HOME: path.dirname(cfgFile), ...env },
    timeout: 20_000,
  });
  return { status: r.status, out: JSON.parse(r.stdout || "{}") as { ok: boolean; data?: Record<string, unknown>; error?: Record<string, unknown> } };
}

function setup(): { dir: string; cfg: string } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gw-rpc-"));
  const cfg = path.join(dir, "client.yaml");
  fs.writeFileSync(cfg, `data_dir: ${JSON.stringify(path.join(dir, "data"))}\ngateway:\n  enabled: false\n  deny_chats: ["机密"]\n`, { mode: 0o600 });
  return { dir, cfg };
}

test("rpc version：声明契约版本、协议版本与方法清单", () => {
  const { dir, cfg } = setup();
  try {
    const r = rpc(cfg, "version", {});
    assert.equal(r.status, 0);
    assert.equal(r.out.data?.rpc_contract, PW_RPC_CONTRACT_VERSION);
    assert.deepEqual(r.out.data?.methods, [...PW_RPC_METHODS]);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("rpc 契约 v2：已移除一次性迁移方法 state_import，调用即按未知方法拒绝", () => {
  const { dir, cfg } = setup();
  try {
    assert.equal(PW_RPC_CONTRACT_VERSION, 2);
    assert.ok(!(PW_RPC_METHODS as readonly string[]).includes("state_import"));
    const r = rpc(cfg, "state_import", { entries: { "pw.gateway.cursor": "42" } });
    assert.equal(r.status, 1);
    assert.equal(r.out.ok, false);
    assert.match(String(r.out.error?.message), /未知 rpc 方法：state_import/);
    const kv = new SqliteKvStore(path.join(dir, "data"));
    try {
      assert.equal(kv.get("pw.gateway.cursor"), undefined);
    } finally {
      kv.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("rpc is_denied / reply：本地 deny 规则 fail-closed，写入拒绝信息带 code 与 permanent", () => {
  const { dir, cfg } = setup();
  try {
    assert.equal(rpc(cfg, "is_denied", { chat_id: "c1", conv_name: "机密项目群" }).out.data?.denied, true);
    assert.equal(rpc(cfg, "is_denied", { chat_id: "c2", conv_name: "普通群" }).out.data?.denied, false);
    const r = rpc(cfg, "reply", { chat_id: "c1", message_id: "m1", text: "hi", cid: "cid-rpc-0001", root_id: "" }, { FEISHU_GW_READ_TOKEN: "r" });
    assert.equal(r.status, 1);
    // 未开启 send_replies：确定不可重试，调用方应放弃而非退避重试
    assert.equal(r.out.error?.code, "reply_disabled");
    assert.equal(r.out.error?.permanent, true);
    const badMethod = rpc(cfg, "nope", {});
    assert.match(String(badMethod.out.error?.message), /未知 rpc 方法/);
    const badParams = rpc(cfg, "reply", { chat_id: "c1" });
    assert.match(String(badParams.out.error?.message), /参数校验失败/);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
