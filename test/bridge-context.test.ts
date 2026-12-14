/**
 * PersonalWebBridge.readRecentContext 增量背景语义：
 * 同秒已见 ID 去重、被引用消息始终保留、thread_context_limit=0/1 边界、主窗口 12 条上限与话题窗口按上限拉取。
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { MemoryKvStore, PersonalWebBridge, type FeishuGatewayClient, type PersonalWebHostConfig } from "../src/client/index.ts";

test("readRecentContext：同秒 ID 去重、被引用保留、limit 边界与主窗口上限", async () => {
  const hostCfg: PersonalWebHostConfig = {
    dataDir: "/tmp/unused",
    timezone: "Asia/Shanghai",
    deliveryEnabled: true,
    gateway: {
      enabled: true,
      gateway_socket: "/tmp/unused.sock",
      gateway_url: "",
      read_token_env: "FEISHU_GW_READ_TOKEN",
      reply_token_env: "FEISHU_GW_REPLY_TOKEN",
      agent_trigger: true,
      send_replies: false,
      deny_chats: [],
    },
    threadContextLimit: 30,
  };
  const hooks: { gatewayClient?: unknown; onNeedsLogin: () => void } = { onNeedsLogin: () => undefined };
  const bridge = new PersonalWebBridge({ getConfig: () => hostCfg, kv: new MemoryKvStore() }, hooks as { gatewayClient?: FeishuGatewayClient; onNeedsLogin: () => void });
      // 增量 readRecentContext（跳过 < sinceMs 与同秒已见 ID，保留同秒未见新消息、晚于 sinceMs 新消息与被引用消息）
      let readCalls = 0;
      hooks.gatewayClient = {
        readContext: async () => {
          readCalls++;
          return {
            owner_id: "owner-1",
            owner_name: "王小明",
            chat_name: "联调群",
            messages: [
              { id: "m_old_quote", conversationId: "c_inc", conversationKind: "group", chatName: "联调群", actorId: "u2", senderType: 1, text: "旧的被引用问题", createdAtMs: 1000, rootId: "", parentId: "", threadId: "", position: 1, mentions: [], resources: [], ownerId: "owner-1", ownerName: "王小明" },
              { id: "m_old_seen", conversationId: "c_inc", conversationKind: "group", chatName: "联调群", actorId: "u2", senderType: 1, text: "上轮已看过的消息", createdAtMs: 1500, rootId: "", parentId: "", threadId: "", position: 2, mentions: [], resources: [], ownerId: "owner-1", ownerName: "王小明" },
              { id: "m_same_sec_seen", conversationId: "c_inc", conversationKind: "group", chatName: "联调群", actorId: "u2", senderType: 1, text: "同秒已看过的消息", createdAtMs: 2000, rootId: "", parentId: "", threadId: "", position: 3, mentions: [], resources: [], ownerId: "owner-1", ownerName: "王小明" },
              { id: "m_same_sec_new", conversationId: "c_inc", conversationKind: "group", chatName: "联调群", actorId: "u4", senderType: 1, text: "同秒新来的同事回复", createdAtMs: 2000, rootId: "", parentId: "", threadId: "", position: 4, mentions: [], resources: [], ownerId: "owner-1", ownerName: "王小明" },
              { id: "m_new_colleague", conversationId: "c_inc", conversationKind: "group", chatName: "联调群", actorId: "u3", senderType: 1, text: "刚刚新来的补充信息", createdAtMs: 3000, rootId: "", parentId: "", threadId: "", position: 5, mentions: [], resources: [], ownerId: "owner-1", ownerName: "王小明" },
            ],
          };
        },
      };
      let recordedLatest = 0;
      let recordedIds: string[] = [];
      const incremental = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_cur",
        sinceMs: 2000,
        sinceIds: ["m_prev_anchor", "m_same_sec_seen"],
        onLatestMs: (ms, ids) => {
          recordedLatest = ms;
          recordedIds = ids ?? [];
        },
        anchor: { id: "m_cur", conversationId: "c_inc", rootId: "m_old_quote", parentId: "m_old_quote", threadId: "", position: 6, createdAtMs: 3000 },
      });
      assert.equal(recordedLatest, 3000);
      assert.ok(recordedIds.includes("m_cur") && recordedIds.includes("m_new_colleague"), "latestIds 应包含最新秒级时间戳上的全部已见 ID");
      assert.match(incremental, /【被引用】[\s\S]*旧的被引用问题/, "显式被引用消息即使早于 sinceMs 也应保留");
      assert.match(incremental, /同秒新来的同事回复/, "与上次锚点同一秒但未见过的同事消息必须保留");
      assert.doesNotMatch(incremental, /同秒已看过的消息/, "同秒且在 sinceIds 中的已见消息应跳过");
      assert.match(incremental, /刚刚新来的补充信息/, "晚于 sinceMs 的增量新消息必须注入");
      assert.doesNotMatch(incremental, /上轮已看过的消息/, "早于 sinceMs 的已见普通消息应跳过");

      // MEDIUM-6 回归：thread_context_limit=1 且被引用消息不在末尾时，不能因 slice(-0) 返回全量数组
      hostCfg.threadContextLimit = 1;
      const limit1 = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_cur",
        anchor: { id: "m_cur", conversationId: "c_inc", rootId: "m_old_quote", parentId: "m_old_quote", threadId: "", position: 6, createdAtMs: 3000 },
      });
      assert.equal(limit1.split("\n").length, 1);
      assert.match(limit1, /【被引用】[\s\S]*旧的被引用问题/);

      // thread_context_limit=0 时显式被引用消息仍保留（支撑空参 /do /dev /debug /review），无引用时直接返回空串且不发请求
      hostCfg.threadContextLimit = 0;
      let limit0LatestMs = 0;
      const limit0Quoted = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_cur",
        onLatestMs: (ms) => {
          limit0LatestMs = ms;
        },
        anchor: { id: "m_cur", conversationId: "c_inc", rootId: "", parentId: "m_old_quote", threadId: "", position: 6, createdAtMs: 2500 },
      });
      assert.equal(limit0Quoted.split("\n").length, 1);
      assert.match(limit0Quoted, /【被引用】[\s\S]*旧的被引用问题/);
      assert.equal(limit0LatestMs, 2500, "limit=0 时不得用被丢弃的非引用消息推进 last_seen_ms");

      const callsBeforeUnquoted = readCalls;
      const limit0Plain = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_cur",
        anchor: { id: "m_cur", conversationId: "c_inc", rootId: "", parentId: "", threadId: "", position: 6, createdAtMs: 3000 },
      });
      assert.equal(limit0Plain, "");
      assert.equal(readCalls, callsBeforeUnquoted, "limit=0 且无引用时应直接跳过网关拉取");

      // 主窗口默认上限维持 12，话题窗口按 thread_context_limit=30 拉取
      hostCfg.threadContextLimit = 30;
      const twentyMsgs = Array.from({ length: 20 }, (_, i) => ({
        id: `m_bulk_${i}`,
        conversationId: "c_inc",
        conversationKind: "group" as const,
        chatName: "联调群",
        actorId: "u2",
        senderType: 1,
        text: `消息 ${i}`,
        createdAtMs: 10_000 + i * 1000,
        rootId: "",
        parentId: "",
        threadId: "",
        position: i + 1,
        mentions: [],
        resources: [],
        ownerId: "owner-1",
        ownerName: "王小明",
      }));
      hooks.gatewayClient = {
        readContext: async () => ({ owner_id: "owner-1", owner_name: "王小明", chat_name: "联调群", messages: twentyMsgs }),
      };
      const mainCtx = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_top",
        anchor: { id: "m_top", conversationId: "c_inc", rootId: "", parentId: "", threadId: "", position: 21, createdAtMs: 40_000 },
      });
      assert.equal(mainCtx.split("\n").length, 12, "主窗口背景应维持 12 条上限");
      const threadCtx = await bridge.readRecentContext({
        conv: "pw_chat:c_inc",
        conv_name: "联调群",
        exclude_obs_id: "pw:m_th",
        anchor: { id: "m_th", conversationId: "c_inc", rootId: "m_bulk_0", parentId: "m_bulk_0", threadId: "t_1", position: 21, createdAtMs: 40_000 },
      });
      assert.equal(threadCtx.split("\n").length, 20, "话题窗口应允许按 thread_context_limit=30 完整拉取");
});

test("readRecentContext：parentId 为空回退标注 rootId 为【被引用】、parentId 不可见时不打标签、同毫秒按 position 稳定排序", async () => {
  const kv = new MemoryKvStore();
  kv.set("pw.alias.actor.actor-2", "张三");
  const hostCfg: PersonalWebHostConfig = {
    dataDir: "/tmp/unused",
    timezone: "Asia/Shanghai",
    deliveryEnabled: true,
    gateway: {
      enabled: true,
      gateway_socket: "/tmp/unused.sock",
      gateway_url: "",
      read_token_env: "FEISHU_GW_READ_TOKEN",
      reply_token_env: "FEISHU_GW_REPLY_TOKEN",
      agent_trigger: true,
      send_replies: false,
      deny_chats: [],
    },
  };
  const hooks: { gatewayClient?: unknown; onNeedsLogin: () => void } = { onNeedsLogin: () => undefined };
  const pwBridge = new PersonalWebBridge({ getConfig: () => hostCfg, kv }, hooks as { gatewayClient?: FeishuGatewayClient; onNeedsLogin: () => void });
  const freeNow = Date.now();
  const makeGatewayMsg = (o: Record<string, unknown>) => ({
    id: "x",
    conversationId: "grp-chat",
    conversationKind: "group",
    chatName: "项目协作群",
    chatNameResolved: true,
    actorId: "actor-2",
    senderType: 1,
    text: "",
    createdAtMs: freeNow,
    rootId: "",
    parentId: "",
    threadId: "",
    position: 1,
    mentions: [],
    resources: [],
    ownerId: "owner-1",
    ownerName: "王小明",
    ...o,
  });
  // 3b) parentId 为空时回退标注 rootId 为【被引用】、parentId 存在但不可见时不打标签，且同时间戳按 position 稳定排序
  try {
    hooks.gatewayClient = {
      readContext: async () => ({
    owner_id: "owner-1",
    owner_name: "王小明",
    chat_name: "项目协作群",
    messages: [
      makeGatewayMsg({
        id: "bg-same-ms-2",
        conversationId: "grp-chat",
        conversationKind: "group",
        chatName: "项目协作群",
        actorId: "actor-2",
        text: "第二条同毫秒",
        position: 12,
        createdAtMs: freeNow - 5_000,
        mentions: [],
      }),
      makeGatewayMsg({
        id: "bg-root-fallback",
        conversationId: "grp-chat",
        conversationKind: "group",
        chatName: "项目协作群",
        actorId: "actor-2",
        text: "话题根消息",
        position: 10,
        createdAtMs: freeNow - 5_000,
        mentions: [],
      }),
    ],
      }),
    };
    const fallbackCtx = await pwBridge.readRecentContext({
      conv: "pw_chat:grp-chat",
      conv_name: "项目协作群",
      exclude_obs_id: "pw:msg-quote-miss-parent",
      anchor: {
    id: "msg-quote-miss-parent",
    conversationId: "grp-chat",
    rootId: "bg-root-fallback",
    parentId: "",
    threadId: "",
    position: 15,
    createdAtMs: freeNow,
      },
    });
    const fbLines = fallbackCtx.split("\n");
    assert.equal(fbLines.length, 2);
    assert.match(fbLines[0], /【被引用】张三: 话题根消息/, "parentId 为空时应回退标注 rootId");
    assert.match(fbLines[1], /第二条同毫秒/, "同毫秒消息应按 position 升序排列");

    // parentId 存在但不可见（图片/空文本被过滤、已删除）时不得回退把 rootId 标成【被引用】
    const missParentCtx = await pwBridge.readRecentContext({
      conv: "pw_chat:grp-chat",
      conv_name: "项目协作群",
      exclude_obs_id: "pw:msg-quote-miss-parent",
      anchor: {
    id: "msg-quote-miss-parent",
    conversationId: "grp-chat",
    rootId: "bg-root-fallback",
    parentId: "bg-deleted-parent",
    threadId: "",
    position: 15,
    createdAtMs: freeNow,
      },
    });
    assert.doesNotMatch(missParentCtx, /【被引用】/, "parentId 不可见时不得把 rootId 误标为【被引用】");
  } finally {
    // noop
  }

});
