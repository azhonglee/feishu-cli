/**
 * 个人 Web Agent 触发语义：
 * 触发识别、网关服务端 mention 偏移、bridge 触发开关 / 规则 / 防回环 / 排除 / 时效，以及 agent_trigger 与 send_replies 组合体检。
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import YAML from "yaml";
import {
  GATEWAY_USER_SENDER_TYPE,
  inspectPersonalWebGateway,
  MAX_AGENT_TRIGGER_AGE_MS,
  matchPersonalWebAgentTrigger,
  PersonalWebBridge,
  SqliteKvStore,
  type GatewayMessagePayload,
  type PersonalWebAgentTrigger,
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

function makeHost(dataDir: string, gw: Partial<PersonalWebHostConfig["gateway"]> = {}): { host: PersonalWebHost; kv: SqliteKvStore; cfg: PersonalWebHostConfig } {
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
      read_token_env: "TEST_PW_AGENT_READ_TOKEN",
      reply_token_env: "TEST_PW_AGENT_REPLY_TOKEN",
      agent_trigger: true,
      send_replies: true,
      deny_chats: ["敏感群"],
      ...gw,
    },
  };
  return { kv, cfg, host: { getConfig: () => cfg, kv } };
}

function makeGatewayMsg(overrides: Partial<GatewayMessagePayload> = {}): GatewayMessagePayload {
  return {
    id: "80001",
    conversationId: "chat-1",
    conversationKind: "group",
    chatName: "研发讨论群",
    chatNameResolved: true,
    actorId: "actor-2",
    senderType: GATEWAY_USER_SENDER_TYPE,
    text: "@王小明 /pa 帮我看看今天的待办",
    createdAtMs: Date.now(),
    rootId: "",
    parentId: "",
    threadId: "",
    position: 10,
    mentions: [{ id: "owner-1", name: "王小明", start: 0, end: 4 }],
    resources: [],
    ownerId: "owner-1",
    ownerName: "王小明",
    ...overrides,
  };
}

describe("个人 Web Agent 触发", () => {
  it("matchPersonalWebAgentTrigger only triggers when owner @self appears at message start with non-empty prompt", () => {
    const ownerId = "owner-1";
    const m0 = [{ id: ownerId, name: "王小明", start: 0, end: 4 }];

    // 本人消息开头 @自己（允许前导空白，顺手带 /pa 会剥离）-> 正常触发
    assert.deepEqual(matchPersonalWebAgentTrigger("@王小明 帮我看看今天是否有待办事项", m0, ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "帮我看看今天是否有待办事项",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("  \n@王小明 帮我看下", [{ id: ownerId, name: "王小明", start: 3, end: 7 }], ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "帮我看下",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("@王小明 /brief", m0, ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "/brief",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("@王小明 /pa /brief", m0, ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "/brief",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("@王小明/pa 查待办", m0, ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "查待办",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("@王小明\n/pa\n第一行\n第二行", m0, ownerId, true), {
      trigger_kind: "self_mention",
      prompt: "第一行\n第二行",
    });

    // 本人发送但 @自己 不在开头（如末尾或中间做标记）-> 不触发
    assert.equal(
      matchPersonalWebAgentTrigger("帮我看待办 @王小明", [{ id: ownerId, name: "王小明", start: 6, end: 10 }], ownerId, true),
      undefined,
    );
    assert.equal(
      matchPersonalWebAgentTrigger("先记一下 @王小明 做个标记", [{ id: ownerId, name: "王小明", start: 5, end: 9 }], ownerId, true),
      undefined,
    );

    // 本人仅发 @自己 或 @自己 /pa 但正文为空 -> 不触发
    assert.equal(matchPersonalWebAgentTrigger("@王小明", m0, ownerId, true), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明   ", m0, ownerId, true), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明 /pa", m0, ownerId, true), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明/pa", m0, ownerId, true), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明 /pa   ", m0, ownerId, true), undefined);

    // 本人未真实 @自己（空 mentions 或纯文本手打）-> 非全局角色命令不触发
    assert.equal(matchPersonalWebAgentTrigger("@王小明 帮我看待办", [], ownerId, true), undefined);
    assert.equal(matchPersonalWebAgentTrigger("今天天气不错", [], ownerId, true), undefined);

    // 本人直接发送全局角色命令（/do /dev /debug /review，无需 @自己）-> 命中 command 触发
    assert.deepEqual(matchPersonalWebAgentTrigger("/do 修复登录报错 repo: web", [], ownerId, true), {
      trigger_kind: "command",
      prompt: "/do 修复登录报错 repo: web",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("  /DEV 新增导出按钮", [], ownerId, true), {
      trigger_kind: "command",
      prompt: "/DEV 新增导出按钮",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("/debug 为什么超时了", [], ownerId, true), {
      trigger_kind: "command",
      prompt: "/debug 为什么超时了",
    });
    assert.deepEqual(matchPersonalWebAgentTrigger("/review src/auth.ts", [], ownerId, true), {
      trigger_kind: "command",
      prompt: "/review src/auth.ts",
    });

    // 他人发送（无论是否带 /pa、是否在开头、是否直接发 /do /dev /debug /review）-> 一律不触发
    assert.equal(matchPersonalWebAgentTrigger("/do 删库", [], ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("/dev 改代码", [], ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("/debug 查日志", [], ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("/review pr", [], ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明 /pa 帮我查下待办", m0, ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明/pa /status", m0, ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明 /pa /do 改一下代码", m0, ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("/pa @王小明 看看进度", [{ id: ownerId, name: "王小明", start: 4, end: 8 }], ownerId, false), undefined);
    assert.equal(matchPersonalWebAgentTrigger("@王小明 帮我看下这个需求", m0, ownerId, false), undefined);

    // 越界 offset、未越界但错位 offset（如前导空白被 trim）与重复 mention 兜底均保持准确
    assert.deepEqual(
      matchPersonalWebAgentTrigger("@王小明 /pa 兜底测试", [{ id: ownerId, name: "王小明", start: 99, end: 120 }], ownerId, true),
      { trigger_kind: "self_mention", prompt: "兜底测试" },
    );
    assert.deepEqual(
      matchPersonalWebAgentTrigger("@王小明 /status", [{ id: ownerId, name: "王小明", start: 1, end: 5 }], ownerId, true),
      { trigger_kind: "self_mention", prompt: "/status" },
    );
    assert.deepEqual(
      matchPersonalWebAgentTrigger("@王小明 /pa /brief", [{ id: ownerId, name: "王小明", start: 1, end: 5 }], ownerId, true),
      { trigger_kind: "self_mention", prompt: "/brief" },
    );
    assert.deepEqual(
      matchPersonalWebAgentTrigger(
        "@王小明 @王小明 /pa 查待办",
        [
          { id: ownerId, name: "王小明", start: 1, end: 5 },
          { id: ownerId, name: "王小明", start: 6, end: 10 },
        ],
        ownerId,
        true,
      ),
      { trigger_kind: "self_mention", prompt: "查待办" },
    );
  });

  it("FeishuGatewayService shifts mention offsets when trimming leading whitespace in handleMessage", async () => {
    const dir = makeTmp("gw-pw-gw-shift-");
    const gwCfgPath = path.join(dir, "gateway.yaml");
    fs.writeFileSync(gwCfgPath, YAML.stringify({ data_dir: dir, listen: { socket: path.join(dir, "gw.sock"), socket_mode: "0600" } }));
    const gwCfg = loadGatewayConfig(gwCfgPath);
    const gwStore = new GatewayStore(gwCfg.dataDir);
    const gwSvc = new FeishuGatewayService(gwCfg, gwStore);
    try {
      const ev = await gwSvc.handleMessage({
        id: "m-lead-1",
        conversationId: "chat-lead",
        conversationKind: "group",
        actorId: "owner-1",
        senderType: GATEWAY_USER_SENDER_TYPE,
        text: "  \n@王小明 /pa /brief  ",
        rootId: "",
        parentId: "",
        threadId: "",
        position: 1,
        createdAtMs: Date.now(),
        mentions: [{ id: "owner-1", name: "王小明", start: 3, end: 7 }],
        resources: [],
        ownerId: "owner-1",
        cid: "",
        kind: 4,
        messageType: "text",
        threadPosition: 0,
        sendToChat: false,
        unsupported: false,
        partial: false,
      });
      assert.ok(ev && ev.kind === "message");
      assert.equal(ev.message.text, "@王小明 /pa /brief");
      assert.deepEqual(ev.message.mentions, [{ id: "owner-1", name: "王小明", start: 0, end: 4 }]);
      assert.deepEqual(matchPersonalWebAgentTrigger(ev.message.text, ev.message.mentions, "owner-1", true), {
        trigger_kind: "self_mention",
        prompt: "/brief",
      });
      assert.equal(matchPersonalWebAgentTrigger(ev.message.text, ev.message.mentions, "owner-1", false), undefined);
    } finally {
      await gwSvc.stop();
      gwStore.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("PersonalWebBridge enforces agent_trigger toggle, rules, anti-loop, deny, and freshness", () => {
    const dir = makeTmp("gw-pw-trigger-bridge-");
    const h = makeHost(dir, { agent_trigger: false, send_replies: true });
    try {
      const now = 1_800_000_000_000;
      const agentTriggers: PersonalWebAgentTrigger[] = [];
      const pwBridge = new PersonalWebBridge(h.host, { onNeedsLogin: () => undefined });
      const hooks = (
        pwBridge as unknown as {
          hooks: {
            onAgentTrigger?: (t: PersonalWebAgentTrigger) => void;
            now?: () => number;
          };
        }
      ).hooks;
      hooks.onAgentTrigger = (t) => agentTriggers.push(t);
      hooks.now = () => now;

      // 1) agent_trigger=false 时不触发 Agent
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "off-self",
          conversationKind: "dm",
          chatName: "",
          actorId: "owner-1",
          text: "@王小明 /status",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 0);

      // 2) 热开启 agent_trigger=true（验证 isHotPath）
      h.cfg.gateway.agent_trigger = true;

      // 本人私聊 @自己 -> 触发 Agent
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-dm",
          conversationId: "dm-self",
          conversationKind: "dm",
          chatName: "",
          actorId: "owner-1",
          text: "@王小明 帮我看看今天待办",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 1);
      assert.equal(agentTriggers[0].trigger_kind, "self_mention");
      assert.equal(agentTriggers[0].prompt, "帮我看看今天待办");
      assert.equal(agentTriggers[0].conversation_kind, "dm");

      // 本人群聊 @自己 -> 触发 Agent
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-group",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "owner-1",
          text: "@王小明 /brief",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);
      assert.equal(agentTriggers[1].trigger_kind, "self_mention");
      assert.equal(agentTriggers[1].prompt, "/brief");

      // Agent 回复回流（isMe=true, mentions=[]，即使文本包含 @王小明 /pa）-> 绝不自触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-reply-echo",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "owner-1",
          mentions: [],
          text: "@王小明 /pa 这是 Agent 回复的纯文本内容",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 他人 @我（含带 /pa）-> 均不触发 Agent
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "other-normal-at",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "actor-2",
          text: "@王小明 请评审一下 PR",
          createdAtMs: now,
        }),
      );
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "other-dm-pa",
          conversationId: "dm-other",
          conversationKind: "dm",
          chatName: "同事甲",
          actorId: "actor-2",
          text: "@王小明 /pa /status",
          createdAtMs: now,
        }),
      );
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "other-group-pa",
          conversationId: "grp-2",
          conversationKind: "group",
          chatName: "非发言群",
          actorId: "actor-3",
          text: "@王小明 /pa 总结最近进展",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 本人非开头 @自己 或空正文 @自己 -> 均不触发 Agent
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-mid-at",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "owner-1",
          text: "先记一下 @王小明",
          mentions: [{ id: "owner-1", name: "王小明", start: 5, end: 9 }],
          createdAtMs: now,
        }),
      );
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-empty-at",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "owner-1",
          text: "@王小明",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 同一消息重复到达 -> 幂等不重触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "self-group",
          conversationId: "grp-1",
          conversationKind: "group",
          chatName: "研发讨论群",
          actorId: "owner-1",
          text: "@王小明 /brief",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 机器人账号发送 @我 /pa -> 不触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "bot-pa",
          conversationId: "grp-1",
          senderType: 2,
          actorId: "bot-1",
          text: "项目机器人 @王小明 /pa 自动触发测试",
          mentions: [{ id: "owner-1", name: "王小明", start: 6, end: 10 }],
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 黑名单群 -> 不触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "denied-grp",
          conversationId: "grp-denied",
          chatName: "敏感群",
          actorId: "owner-1",
          text: "@王小明 /status",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 历史过期重放消息（超过 MAX_AGENT_TRIGGER_AGE_MS）或缺失/非法 createdAtMs（fail-closed）-> 不触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "stale-self",
          conversationId: "grp-1",
          actorId: "owner-1",
          text: "@王小明 /status",
          createdAtMs: now - MAX_AGENT_TRIGGER_AGE_MS - 1_000,
        }),
      );
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "zero-ts-self",
          conversationId: "grp-1",
          actorId: "owner-1",
          text: "@王小明 /status",
          createdAtMs: 0,
        }),
      );
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "nan-ts-self",
          conversationId: "grp-1",
          actorId: "owner-1",
          text: "@王小明 /status",
          createdAtMs: Number.NaN,
        }),
      );
      assert.equal(agentTriggers.length, 2);

      // 本人开头 @自己 首次正常触发，二次重放幂等不重触发，且不写 pw:* 观测
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "pw-cross-1",
          conversationId: "native-cross-grp",
          conversationKind: "group",
          chatName: "跨通道测试群",
          actorId: "owner-1",
          text: "@王小明 /pa 帮我查下今天排期",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 3);
      assert.equal(agentTriggers[2].message_id, "pw-cross-1");
      assert.equal(agentTriggers[2].prompt, "帮我查下今天排期");

      // 再次重放同一条 pw-cross-1 -> 幂等不得重复触发
      pwBridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "pw-cross-1",
          conversationId: "native-cross-grp",
          conversationKind: "group",
          chatName: "跨通道测试群",
          actorId: "owner-1",
          text: "@王小明 /pa 帮我查下今天排期",
          createdAtMs: now,
        }),
      );
      assert.equal(agentTriggers.length, 3);
    } finally {
      h.kv.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("inspectPersonalWebGateway warns when agent_trigger=true while send_replies=false", async () => {
    const dir = makeTmp("gw-pw-trigger-doctor-");
    const gwDir = path.join(dir, "gw");
    fs.mkdirSync(gwDir, { recursive: true });
    const sockPath = path.join(gwDir, "gateway.sock");
    const gwCfgPath = path.join(gwDir, "gateway.yaml");
    fs.writeFileSync(
      gwCfgPath,
      YAML.stringify({
        data_dir: gwDir,
        listen: { socket: sockPath, socket_mode: "0600" },
        allow_reply: false,
      }),
    );
    const prevKey = process.env.FEISHU_GW_KEY;
    const gwCfg = loadGatewayConfig(gwCfgPath);
    const gwStore = new GatewayStore(gwCfg.dataDir);
    const gwSvc = new FeishuGatewayService(gwCfg, gwStore);
    process.env.FEISHU_GW_KEY = "test-pw-agent-doctor-key";
    gwSvc.loginStore.save({
      owner_id: "owner-1",
      owner_name: "王小明",
      cookies: [{ name: "session", value: "s1", domain: "feishu.cn", path: "/" }],
    });
    const tokens = gwStore.resolveTokens();
    const server = await startGatewayServer(gwCfg, gwSvc, tokens);
    const h = makeHost(path.join(dir, "client"), { agent_trigger: true, send_replies: false, gateway_socket: sockPath });
    try {
      const inspected = await inspectPersonalWebGateway(h.host, {
        env: { TEST_PW_AGENT_READ_TOKEN: tokens.readToken },
      });
      assert.equal(inspected.personalWeb.status, "warn");
      assert.match(inspected.personalWeb.detail, /agent_trigger/);
      assert.match(inspected.personalWeb.fix, /setup --with-reply/);
    } finally {
      await gwSvc.stop();
      await server.stop();
      gwStore.close();
      h.kv.close();
      if (prevKey === undefined) delete process.env.FEISHU_GW_KEY;
      else process.env.FEISHU_GW_KEY = prevKey;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

});

describe("个人 Web 触发 root_id", () => {
  it("trigger root_id prefers gateway-resolved replyRootId while anchor.rootId keeps the quoted message", () => {
    const dir = makeTmp("gw-pw-replyroot-");
    const h = makeHost(dir);
    try {
      const now = Date.now();
      const triggers: PersonalWebAgentTrigger[] = [];
      const bridge = new PersonalWebBridge(h.host, { onNeedsLogin: () => undefined, onAgentTrigger: (t) => triggers.push(t), now: () => now });
      bridge.handleGatewayMessage(
        makeGatewayMsg({
          id: "msg-quote-1",
          conversationId: "grp-ordinary-1",
          conversationKind: "group",
          chatName: "日常讨论群",
          actorId: "owner-1",
          text: "@王小明 看一下这张图",
          mentions: [{ id: "owner-1", name: "王小明", start: 0, end: 4 }],
          rootId: "msg-quoted-img-0",
          parentId: "msg-quoted-img-0",
          threadId: "msg-quoted-img-0",
          replyRootId: "msg-quote-1",
          position: 207,
          createdAtMs: now,
        }),
      );
      assert.equal(triggers.length, 1);
      assert.equal(triggers[0].root_id, "msg-quote-1", "bridge 必须优先采用网关解析的 replyRootId");
      assert.equal(triggers[0].anchor?.rootId, "msg-quoted-img-0", "anchor.rootId 必须保留被引用原消息 ID 以加载引用背景");
      assert.equal(triggers[0].chat_name_resolved, true);
    } finally {
      h.kv.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
