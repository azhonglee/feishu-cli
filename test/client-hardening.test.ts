/**
 * 网关客户端加固回归：lark-cli 子进程环境剥离、Agent 策略不可放宽的传输层约束。
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import {
  createLarkChatNameResolver,
  GatewayProtocolIncompatibleError,
  type FeishuGatewayClient,
  type PersonalWebHost,
  GATEWAY_USER_SENDER_TYPE,
  MemoryKvStore,
  PersonalWebBridge,
  STATIC_SCRUBBED_ENV_KEYS,
  type PersonalWebAgentPolicy,
  type PersonalWebAgentTrigger,
} from "../src/client/index.ts";

test("lark-cli 群名解析：子进程环境按静态清单 + 配置令牌名剥离，保留无关变量", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gw-lark-scrub-"));
  try {
    const fake = path.join(dir, "fake-lark.sh");
    fs.writeFileSync(
      fake,
      `#!/bin/sh\nprintf '{"ok":true,"data":{"name":"%s|%s|%s|%s|%s"}}' "\${FEISHU_GW_KEY:-none}" "\${CREDENTIALS_DIRECTORY:-none}" "\${FEISHU_CONFIG:-none}" "\${MY_READ_TOKEN:-none}" "\${SAFE_VAR:-none}"\n`,
      { mode: 0o755 },
    );
    const resolve = createLarkChatNameResolver({
      larkBin: fake,
      cwd: dir,
      scrubEnvKeys: ["MY_READ_TOKEN"],
      env: {
        PATH: process.env.PATH,
        FEISHU_GW_KEY: "k",
        CREDENTIALS_DIRECTORY: "/run/creds",
        FEISHU_CONFIG: "/tmp/legacy.yaml",
        MY_READ_TOKEN: "r",
        SAFE_VAR: "kept",
      },
    });
    assert.equal(await resolve("oc_abc"), "none|none|none|none|kept");
    assert.equal(await resolve("not_oc"), "", "非 oc_ ID 不调用 lark-cli");
    // 缺少 ok: true 的输出（如异常信息里恰好带 name 字段）不得当作群名
    fs.writeFileSync(fake, `#!/bin/sh\nprintf '{"data":{"name":"伪造群名"}}'\n`, { mode: 0o755 });
    assert.equal(await resolve("oc_abc"), "");
    assert.ok(STATIC_SCRUBBED_ENV_KEYS.includes("FEISHU_GW_CLIENT_CONFIG"));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("Agent 策略可替换但不可放宽：他人消息永不触发，触发时效截断到默认上限", async () => {
  const triggered: PersonalWebAgentTrigger[] = [];
  const permissive: PersonalWebAgentPolicy = {
    maxTriggerAgeMs: Number.POSITIVE_INFINITY,
    isAgentReply: () => false,
    matchTrigger: (text) => ({ trigger_kind: "command", prompt: text }),
  };
  const bridge = new PersonalWebBridge(
    {
      kv: new MemoryKvStore(),
      getConfig: () => ({
        dataDir: os.tmpdir(),
        timezone: "Asia/Shanghai",
        deliveryEnabled: true,
        gateway: {
          enabled: true,
          gateway_socket: "",
          gateway_url: "http://127.0.0.1:9999",
          read_token_env: "FEISHU_GW_READ_TOKEN",
          reply_token_env: "FEISHU_GW_REPLY_TOKEN",
          agent_trigger: true,
          send_replies: false,
          deny_chats: [],
        },
      }),
    },
    { onNeedsLogin: () => undefined, onAgentTrigger: (t) => triggered.push(t), agentPolicy: permissive },
  );
  let seq = 0;
  const send = (actorId: string, createdAtMs: number) =>
    bridge.handleGatewayEvent({
      seq: ++seq,
      kind: "message",
      chat_id: "c_1",
      message_id: `m_${seq}`,
      created_at: createdAtMs,
      message: {
        id: `m_${seq}`,
        conversationId: "c_1",
        conversationKind: "group",
        chatName: "普通群",
        chatNameResolved: true,
        actorId,
        ownerId: "u_owner",
        ownerName: "Me",
        senderType: GATEWAY_USER_SENDER_TYPE,
        text: "/do something",
        mentions: [],
        resources: [],
        position: seq,
        createdAtMs,
        rootId: "",
        parentId: "",
        threadId: "",
      },
    });
  await send("u_other", Date.now());
  assert.equal(triggered.length, 0, "他人消息即使策略放行也不得触发");
  await send("u_owner", Date.now() - 60 * 60_000);
  assert.equal(triggered.length, 0, "无限时效被截断到默认上限，1 小时前的消息不触发");
  await send("u_owner", Date.now());
  assert.equal(triggered.length, 1, "本人新鲜消息经替换策略触发");
});

function incompatibleClient(calls: string[]): FeishuGatewayClient {
  return {
    status: async () => {
      calls.push("status");
      return { state: "listening", logged_in: true, owner_id: "u_owner", protocol_version: 9, min_client_protocol: 9 };
    },
    streamEvents: async () => {
      calls.push("stream");
    },
    reply: async () => {
      calls.push("reply");
      return { ok: true };
    },
    sendReaction: async () => {
      calls.push("react");
      return { ok: true };
    },
  } as unknown as FeishuGatewayClient;
}

function hostWith(alerts: string[]): PersonalWebHost {
  return {
    kv: new MemoryKvStore(),
    getConfig: () => ({
      dataDir: os.tmpdir(),
      timezone: "Asia/Shanghai",
      deliveryEnabled: true,
      gateway: {
        enabled: true,
        gateway_socket: "",
        gateway_url: "http://127.0.0.1:9999",
        read_token_env: "FEISHU_GW_READ_TOKEN",
        reply_token_env: "FEISHU_GW_REPLY_TOKEN",
        agent_trigger: true,
        send_replies: true,
        deny_chats: [],
      },
    }),
    // 仅在 host 上提供告警回调，验证不兼容告警会回退到 host.onAlert
    onAlert: (ev) => alerts.push(ev.key),
  };
}

test("协议握手先于事件流：网关不兼容时从不订阅事件，并经 host.onAlert 告警", async () => {
  const calls: string[] = [];
  const alerts: string[] = [];
  const bridge = new PersonalWebBridge(hostWith(alerts), { onNeedsLogin: () => undefined, gatewayClient: incompatibleClient(calls), watchIntervalMs: 50 });
  const h = bridge.start();
  try {
    await new Promise((r) => setTimeout(r, 150));
  } finally {
    h.stop();
  }
  assert.ok(calls.includes("status"), "订阅前先查询网关状态完成握手");
  assert.ok(!calls.includes("stream"), "协议不兼容时不得订阅事件流");
  assert.deepEqual(alerts, ["pw.protocol_incompatible"]);
  assert.match(bridge.status().last_error, /客户端协议版本 1 过旧/);
});

test("协议不兼容时拒绝一切写入（覆盖升级前入队、升级后投递的自动回复与表情）", async () => {
  const calls: string[] = [];
  const bridge = new PersonalWebBridge(hostWith([]), { onNeedsLogin: () => undefined, gatewayClient: incompatibleClient(calls) });
  await assert.rejects(
    () => bridge.sendVerifiedReply({ chat_id: "c_1", message_id: "m_1", text: "hi", cid: "cid-proto-1" }),
    GatewayProtocolIncompatibleError,
  );
  await assert.rejects(
    () => bridge.sendVerifiedReaction({ chat_id: "c_1", message_id: "m_1", reaction_type: "THUMBSUP" }),
    GatewayProtocolIncompatibleError,
  );
  assert.ok(!calls.includes("reply") && !calls.includes("react"), `不兼容时不得发出写请求：${calls.join(",")}`);
  assert.equal(calls.filter((c) => c === "status").length, 1, "协议校验结果在 TTL 内缓存，不重复查询");
});

test("inspectPersonalWebDenyChats：oc_ 规则全部可解析时 ok，存在无法解析的 oc_ 规则时 warn 并给出修复指引", async () => {
  const { inspectPersonalWebDenyChats } = await import("../src/client/index.ts");
  const mkHost = (deny: string[]): PersonalWebHost => ({
    kv: new MemoryKvStore(),
    getConfig: () => ({
      dataDir: os.tmpdir(),
      timezone: "Asia/Shanghai",
      deliveryEnabled: true,
      gateway: {
        enabled: true,
        gateway_socket: "/tmp/x.sock",
        gateway_url: "",
        read_token_env: "FEISHU_GW_READ_TOKEN",
        reply_token_env: "FEISHU_GW_REPLY_TOKEN",
        agent_trigger: true,
        send_replies: false,
        deny_chats: deny,
      },
    }),
    getChatName: async (oc) => (oc === "oc_secret_grp" ? "保密群" : ""),
  });
  const ok = await inspectPersonalWebDenyChats(mkHost(["oc_secret_grp"]));
  assert.equal(ok.status, "ok");
  const warn = await inspectPersonalWebDenyChats(mkHost(["oc_unknown_unresolvable"]));
  assert.equal(warn.status, "warn");
  assert.match(warn.detail, /oc_unknown_unresolvable/);
  assert.ok(warn.fix.length > 0);
});
