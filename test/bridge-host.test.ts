/**
 * PersonalWebBridge 宿主相关安全语义（宿主以测试桩模拟）：
 * readback_only 与 client_deny/client_deny_exact（含宿主额外规则合并）、事件库实例变化重置游标、体检（真实网关）、
 * 发送前 ECONNREFUSED 清除在途标记、readRecentContext fail-closed、last_message_at 节流与账号绑定校验 / 解绑。
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import YAML from "yaml";
import {
  FeishuGatewayClient,
  GATEWAY_USER_SENDER_TYPE,
  inspectPersonalWebGateway,
  PersonalWebBridge,
  SqliteKvStore,
  unbindPersonalWebAccount,
  verifyGatewayOwnerForWorkspace,
  type GatewayMessagePayload,
  type PersonalWebHost,
  type PersonalWebHostConfig,
} from "../src/client/index.ts";
import { loadGatewayConfig } from "../src/config.ts";
import { startGatewayServer } from "../src/server.ts";
import { FeishuGatewayService } from "../src/service.ts";
import { GatewayStore } from "../src/store.ts";

function makeTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

interface StubHost {
  host: PersonalWebHost;
  kv: SqliteKvStore;
  cfg: PersonalWebHostConfig;
}

function makeHost(dataDir: string, gw: Partial<PersonalWebHostConfig["gateway"]> = {}, extra?: { rules: string[]; exactNames: string[] }): StubHost {
  fs.mkdirSync(dataDir, { recursive: true });
  const kv = new SqliteKvStore(dataDir);
  const cfg: PersonalWebHostConfig = {
    dataDir,
    timezone: "Asia/Shanghai",
    deliveryEnabled: true,
    gateway: {
      enabled: true,
      gateway_socket: path.join(dataDir, "gw.sock"),
      gateway_url: "",
      read_token_env: "TEST_GW_READ_TOKEN",
      reply_token_env: "TEST_GW_REPLY_TOKEN",
      agent_trigger: true,
      send_replies: true,
      deny_chats: ["敏感群", "chat-denied"],
      ...gw,
    },
  };
  return { kv, cfg, host: { getConfig: () => cfg, kv, ...(extra ? { extraClientDeny: () => extra } : {}) } };
}

/** 个人 Web 网关与边界两项体检辅助。 */
async function runDoctor(h: StubHost) {
  const r = await inspectPersonalWebGateway(h.host, { env: process.env });
  return { checks: [{ id: "personal_web", ...r.personalWeb }, { id: "personal_web_boundary", ...r.boundary }] };
}

function makeGatewayMsg(overrides: Partial<GatewayMessagePayload> = {}): GatewayMessagePayload {
  return {
    id: "70001",
    conversationId: "chat-1",
    conversationKind: "group",
    chatName: "核心研发群",
    chatNameResolved: true,
    actorId: "actor-2",
    senderType: GATEWAY_USER_SENDER_TYPE,
    text: "@我 /pa 请帮我确认下发布时间",
    createdAtMs: Date.now(),
    rootId: "",
    parentId: "",
    threadId: "",
    position: 10,
    mentions: [{ id: "owner-1", name: "@我", start: 0, end: 2 }],
    resources: [],
    ownerId: "owner-1",
    ownerName: "Owner",
    ...overrides,
  };
}

describe("PersonalWebBridge 宿主安全语义", () => {
  it("sends readback_only and merged client_deny/client_deny_exact (host extra rules), and resets cursor on db epoch change", async () => {
    const dir = makeTmp("gw-pw-epoch-");
    const h = makeHost(dir, { send_replies: false }, { rules: ["宿主额外排除群"], exactNames: ["静音外部群", "张三"] });
    const bridge = new PersonalWebBridge(h.host, { onNeedsLogin: () => undefined });
    try {
      const hooks = (bridge as unknown as { hooks: { gatewayClient?: unknown } }).hooks;
      let captured: Record<string, unknown> | undefined;
      let streams = 0;
      hooks.gatewayClient = {
        status: async () => ({ protocol_version: 1, min_client_protocol: 1 }),
        sendReply: async (req: Record<string, unknown>) => {
          captured = req;
          return { replyId: "r1", rootId: "m1", parentId: "m1", threadId: "", verified: true };
        },
        streamEvents: async (o: { onStatus?: (st: unknown) => void }) => {
          streams++;
          o.onStatus?.({
            state: "listening",
            logged_in: true,
            credential_status: "ok",
            owner_id: "owner-1",
            owner_name: "Owner",
            since: Date.now(),
            last_message_at: null,
            last_error: "",
            allow_reply: true,
            min_seq: 1,
            latest_seq: 100,
            cached_events: 100,
            db_epoch: streams === 1 ? "epoch-a" : "epoch-b",
            protocol_version: 1,
            min_client_protocol: 1,
          });
          if (streams >= 2) bridge.stop();
        },
      };

      // 关闭 send_replies 后的收尾请求必须带 readback_only；本地与宿主子串规则进 client_deny，精确会话名进 client_deny_exact
      h.kv.set("pw.reply_started.cid-readback-01", String(Date.now()));
      await bridge.sendVerifiedReply({ chat_id: "chat-1", message_id: "m1", text: "测试", cid: "cid-readback-01" });
      assert.equal(captured?.readback_only, true);
      assert.ok((captured?.client_deny as string[]).includes("敏感群"));
      assert.ok((captured?.client_deny as string[]).includes("宿主额外排除群"));
      assert.ok(!(captured?.client_deny as string[]).includes("张三"), "精确私聊名不得进入子串 client_deny 误拦无关群");
      assert.ok((captured?.client_deny_exact as string[]).includes("静音外部群"));
      assert.ok((captured?.client_deny_exact as string[]).includes("张三"));

      // 网关事件库实例变化：重置游标
      h.kv.set("pw.gateway.cursor", "50");
      bridge.start();
      const deadline = Date.now() + 5_000;
      while (streams < 2 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 20));
      assert.equal(streams, 2);
      assert.equal(bridge.cursor(), 0, "db epoch change must reset the local cursor");
      assert.equal(h.kv.get("pw.gateway.db_epoch"), "epoch-b");
    } finally {
      bridge.stop();
      h.kv.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("verifies workspace owner binding and unbind clears client state", () => {
    const dir = makeTmp("gw-pw-bind-");
    const h = makeHost(dir);
    try {
      h.kv.set("pw.bound_owner_id", "1001");
      h.kv.set("pw.gateway.cursor", "42");
      h.kv.set("pw.gateway.db_epoch", "epoch-old");
      h.kv.set("pw.state", JSON.stringify({ state: "listening", owner_id: "1001" }));
      assert.doesNotThrow(() => verifyGatewayOwnerForWorkspace(h.kv, "1001"));
      assert.throws(() => verifyGatewayOwnerForWorkspace(h.kv, "2002"), /不一致|unbind/);
      const res = unbindPersonalWebAccount(h.kv);
      assert.equal(res.previousOwnerId, "1001");
      for (const k of ["pw.bound_owner_id", "pw.gateway.cursor", "pw.gateway.db_epoch", "pw.state"]) assert.equal(h.kv.get(k), undefined, k);
      assert.doesNotThrow(() => verifyGatewayOwnerForWorkspace(h.kv, "2002"));
    } finally {
      h.kv.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("last_message_at throttling: denied chats never refresh it and repeated allowed messages within 30s do not write SQLite", () => {
    const dir = makeTmp("gw-pw-throttle-");
    const h = makeHost(dir, { agent_trigger: false });
    const kv = h.kv;
    const bridge = new PersonalWebBridge(h.host, { onNeedsLogin: () => undefined });
    try {
      const now = Date.now();
      // 9) M3 回归：被排除群不得刷新 last_message_at；允许群短时间内重复消息不重复写 SQLite（防锁争用与缓存失效）
      const tThrottle = now + 60_000;
      let fakeNow = tThrottle;
      (bridge as unknown as { hooks: { now?: () => number } }).hooks.now = () => fakeNow;
      bridge.handleGatewayMessage(
        makeGatewayMsg({ id: "m-allow-1", conversationId: "chat-throttle", chatName: "节流测试群", text: "普通消息1", mentions: [], createdAtMs: fakeNow }),
      );
      const firstLastMsg = bridge.status().last_message_at;
      assert.equal(firstLastMsg, tThrottle);
      const changesAfterFirst = (kv.db.prepare("SELECT total_changes() AS c").get() as { c: number }).c;
      fakeNow = tThrottle + 1_000;
      bridge.handleGatewayMessage(
        makeGatewayMsg({ id: "m-allow-2", conversationId: "chat-throttle", chatName: "节流测试群", text: "普通消息2", mentions: [], createdAtMs: fakeNow }),
      );
      const changesAfterSecond = (kv.db.prepare("SELECT total_changes() AS c").get() as { c: number }).c;
      assert.equal(changesAfterSecond, changesAfterFirst, "30 秒冷却内同名会话重复消息不得写 SQLite");
      // 被排除群即使超过 30 秒也不得刷新 last_message_at 或写 SQLite
      fakeNow = tThrottle + 60_000;
      bridge.handleGatewayMessage(
        makeGatewayMsg({ id: "m-denied-later", conversationId: "chat-denied", chatName: "敏感群", text: "被排除消息", mentions: [], createdAtMs: fakeNow }),
      );
      assert.equal(bridge.status().last_message_at, tThrottle, "被排除群消息不得刷新 last_message_at");
      // 超过 30 秒后的允许群消息才会再次落盘 last_message_at
      fakeNow = tThrottle + 61_000;
      bridge.handleGatewayMessage(
        makeGatewayMsg({ id: "m-allow-3", conversationId: "chat-throttle", chatName: "节流测试群", text: "普通消息3", mentions: [], createdAtMs: fakeNow }),
      );
      assert.equal(bridge.status().last_message_at, tThrottle + 61_000, "超过 30 秒后的允许群消息应正常刷新 last_message_at");
    } finally {
      kv.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("probes live gateway in doctor, clears pre-send startedKey on ECONNREFUSED, and enforces readRecentContext fail-closed checks", async () => {
    const dir = makeTmp("gw-pw-conc-");
    const gwDir = path.join(dir, "gw");
    const sockPath = path.join(dir, "gw.sock");
    const gwCfgPath = path.join(dir, "gateway.yaml");
    fs.writeFileSync(gwCfgPath, YAML.stringify({ data_dir: gwDir, listen: { socket: sockPath, socket_mode: "0600" }, allow_reply: false }));
    const prevRead = process.env.TEST_GW_READ_TOKEN;
    const prevReply = process.env.TEST_GW_REPLY_TOKEN;
    const prevKey = process.env.FEISHU_GW_KEY;
    const gwCfg = loadGatewayConfig(gwCfgPath);
    const gwStore = new GatewayStore(gwCfg.dataDir);
    const gwService = new FeishuGatewayService(gwCfg, gwStore);
    const tokens = gwStore.resolveTokens();
    const gwServer = await startGatewayServer(gwCfg, gwService, tokens);
    const h = makeHost(path.join(dir, "client"), { gateway_socket: sockPath, send_replies: false, agent_trigger: false });
    try {
      // 1) Missing read token -> doctor fails
      delete process.env.TEST_GW_READ_TOKEN;
      const docMissing = await runDoctor(h);
      const pwMissing = docMissing.checks.find((c) => c.id === "personal_web");
      assert.equal(pwMissing?.status, "fail");
      assert.match(pwMissing?.detail ?? "", /缺少网关只读令牌/);
      assert.match(pwMissing?.fix ?? "", /\/etc\/feishu-gateway\/secrets\/read-token/);

      // 2) Wrong read token -> doctor fails with 401 auth error
      process.env.TEST_GW_READ_TOKEN = "wrong-token-value-123456";
      const docAuthFail = await runDoctor(h);
      const pwAuthFail = docAuthFail.checks.find((c) => c.id === "personal_web");
      assert.equal(pwAuthFail?.status, "fail");
      assert.match(pwAuthFail?.detail ?? "", /鉴权失败/);
      assert.match(pwAuthFail?.fix ?? "", /\/etc\/feishu-gateway\/secrets\/read-token/);

      // 3) Valid read token, gateway has invalid encrypted cred -> doctor fails clearly
      process.env.FEISHU_GW_KEY = "key-original";
      gwService.loginStore.save({ owner_id: "1001", owner_name: "Owner", cookies: [{ name: "session", value: "s1", domain: "feishu.cn", path: "/" }] });
      process.env.FEISHU_GW_KEY = "key-wrong";
      process.env.TEST_GW_READ_TOKEN = tokens.readToken;
      const docInvalid = await runDoctor(h);
      const pwInvalid = docInvalid.checks.find((c) => c.id === "personal_web");
      assert.equal(pwInvalid?.status, "fail");
      assert.match(pwInvalid?.detail ?? "", /invalid|解密失败/);

      // 4) Valid key + valid read token -> doctor ok; boundary check ok/warn transitions
      delete process.env.TEST_GW_REPLY_TOKEN;
      process.env.FEISHU_GW_KEY = "key-original";
      const docOk = await runDoctor(h);
      const pwOk = docOk.checks.find((c) => c.id === "personal_web");
      assert.equal(pwOk?.status, "ok");
      assert.match(pwOk?.detail ?? "", /Owner/);
      const boundOk = docOk.checks.find((c) => c.id === "personal_web_boundary");
      assert.equal(boundOk?.status, "ok");

      h.cfg.gateway.send_replies = true;
      process.env.TEST_GW_REPLY_TOKEN = tokens.replyToken;
      const docSendWarn = await runDoctor(h);
      const boundWarn = docSendWarn.checks.find((c) => c.id === "personal_web_boundary");
      assert.equal(boundWarn?.status, "warn");
      assert.match(boundWarn?.detail ?? "", /\/proc\/<pid>\/environ.*reply_token/s);

      h.cfg.gateway.send_replies = false;
      const docResidualWarn = await runDoctor(h);
      const boundResidual = docResidualWarn.checks.find((c) => c.id === "personal_web_boundary");
      assert.equal(boundResidual?.status, "warn");
      assert.match(boundResidual?.detail ?? "", /仍存在 reply_token/);
      delete process.env.TEST_GW_REPLY_TOKEN;

      // 非回环 HTTP 地址一律拒绝
      assert.throws(() => new FeishuGatewayClient({ baseUrl: "http://192.168.1.10:7879", readToken: tokens.readToken }), /回环地址/);

      // 6) sendVerifiedReply: pre-send ECONNREFUSED clears startedKey so toggling send_replies=false is NOT bypassed
      const dead = makeHost(path.join(dir, "dead"), { gateway_socket: path.join(dir, "nonexistent.sock"), send_replies: true, agent_trigger: true });
      const deadBridge = new PersonalWebBridge(dead.host, { onNeedsLogin: () => undefined });
      try {
        process.env.TEST_GW_REPLY_TOKEN = tokens.replyToken;
        await assert.rejects(
          deadBridge.sendVerifiedReply({ chat_id: "chat-1", message_id: "m1", text: "测试", cid: "cid-presend-001" }),
        );
        dead.cfg.gateway.send_replies = false;
        await assert.rejects(
          deadBridge.sendVerifiedReply({ chat_id: "chat-1", message_id: "m1", text: "测试", cid: "cid-presend-001" }),
          /未开启个人 Web 回复/,
        );

        // 7) readRecentContext fail-closed checks: denied chat, owner mismatch, muted DM peer whole-batch block, unresolved name
        const t0 = Date.now();
        dead.kv.set("pw.bound_owner_id", "owner-expected");
        const deniedRes = await deadBridge.readRecentContext({
          conv: "pw_chat:chat-denied",
          conv_name: "敏感群",
          anchor: { id: "m1", conversationId: "chat-denied", rootId: "", parentId: "", threadId: "", position: 5, createdAtMs: t0 },
        });
        assert.equal(deniedRes, "");

        // Owner mismatch -> returns empty
        (deadBridge as unknown as { hooks: { gatewayClient?: unknown } }).hooks.gatewayClient = {
          readContext: async () => ({
            owner_id: "owner-other",
            owner_name: "Other",
            chat_name: "正常群",
            messages: [makeGatewayMsg({ id: "m-foreign-bg", conversationId: "chat-1", ownerId: "owner-other", text: "不该读取" })],
          }),
        };
        const mismatchRes = await deadBridge.readRecentContext({
          conv: "pw_chat:chat-1",
          conv_name: "正常群",
          anchor: { id: "m2", conversationId: "chat-1", rootId: "", parentId: "", threadId: "", position: 5, createdAtMs: t0 },
        });
        assert.equal(mismatchRes, "");

        // Unresolved chat name when name-based deny rules exist -> fail-closed even when cached chat_name & opts.conv_name exist (M2)
        dead.kv.set("pw.alias.chat_name.grp-renamed-ctx", "改名前普通群");
        (deadBridge as unknown as { hooks: { gatewayClient?: unknown } }).hooks.gatewayClient = {
          readContext: async () => ({
            owner_id: "owner-expected",
            owner_name: "Owner",
            chat_name: "",
            messages: [
              makeGatewayMsg({
                id: "bg-unresolved-1",
                conversationId: "grp-renamed-ctx",
                conversationKind: "group",
                chatName: "",
                chatNameResolved: false,
                ownerId: "owner-expected",
                text: "改名后敏感群的无法核验消息",
              }),
            ],
          }),
        };
        const unresolvedRes = await deadBridge.readRecentContext({
          conv: "pw_chat:grp-renamed-ctx",
          conv_name: "改名前普通群",
          anchor: { id: "m4", conversationId: "grp-renamed-ctx", rootId: "", parentId: "", threadId: "", position: 5, createdAtMs: t0 },
        });
        assert.equal(unresolvedRes, "", "网关查名失败时绝不得被旧缓存 chat_name 或 opts.conv_name 掩盖，必须 fail-closed");

        // M2 网关侧回归：FeishuGatewayService.readContext 在 readChat 失败且网关无 deny_chats 时清空 chat_name 并下发 chatNameResolved: false
        gwStore.upsertChat("chat-renamed-gw", "过期缓存群名", "group", "1001");
        (gwService as unknown as { client?: unknown }).client = {
          owner: () => ({ id: "1001", name: "Owner" }),
          readChat: async () => {
            throw new Error("upstream readChat timeout");
          },
          readContext: async () => [
            {
              id: "gw-ctx-1",
              ownerId: "1001",
              kind: 4,
              messageType: "text",
              conversationId: "chat-renamed-gw",
              conversationKind: "group",
              actorId: "u-2",
              senderType: GATEWAY_USER_SENDER_TYPE,
              text: "背景消息",
              createdAtMs: t0,
              rootId: "",
              parentId: "",
              threadId: "",
              cid: "",
              position: 1,
              threadPosition: 0,
              sendToChat: false,
              mentions: [],
              resources: [],
              partial: false,
              unsupported: false,
            },
          ],
        };
        const gwCtxResp = await gwService.readContext({
          anchor: { id: "m5", conversationId: "chat-renamed-gw", rootId: "", parentId: "", threadId: "", position: 5, createdAtMs: t0 },
        });
        (gwService as unknown as { client?: unknown }).client = undefined;
        assert.equal(gwCtxResp.chat_name, "", "网关 readChat 失败时不得把过期缓存伪装成实时群名");
        assert.equal(gwCtxResp.messages[0]?.chatNameResolved, false, "网关 readChat 失败时必须下发 chatNameResolved: false");

      } finally {
        dead.kv.close();
      }
    } finally {
      await gwService.stop();
      await gwServer.stop();
      gwStore.close();
      h.kv.close();
      if (prevRead === undefined) delete process.env.TEST_GW_READ_TOKEN;
      else process.env.TEST_GW_READ_TOKEN = prevRead;
      if (prevReply === undefined) delete process.env.TEST_GW_REPLY_TOKEN;
      else process.env.TEST_GW_REPLY_TOKEN = prevReply;
      if (prevKey === undefined) delete process.env.FEISHU_GW_KEY;
      else process.env.FEISHU_GW_KEY = prevKey;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
