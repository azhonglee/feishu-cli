/**
 * 个人 Web 回复回流防自触发：
 * 返回后按 replyId、重启后按持久化 pw.sent_reply_ids、精确代答尾标（新/旧版）、HTTP 返回前竞态与空 replyId 均不得自触发，
 * 且不误伤粘贴的普通 `---` 引用；unbind 清空已发回复 ID。
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  MemoryKvStore,
  PersonalWebBridge,
  SENT_REPLY_IDS_KV_KEY,
  unbindPersonalWebAccount,
  type PersonalWebHost,
} from "../src/client/index.ts";

test("回复回流防自触发：replyId / 持久化 / 尾标 / 竞态 / 空 replyId", async () => {
  const kv = new MemoryKvStore();
  kv.set("pw.bound_owner_id", "owner-1");
  const host: PersonalWebHost = {
    kv,
    getConfig: () => ({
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
        send_replies: true,
        deny_chats: [],
      },
    }),
  };
      // 1) 自身经个人 Web 发出的回复回流（含 /review /do 开头）绝不自触发（含跨重启与 HTTP 返回前竞态）
      const triggered: string[] = [];
      let releaseSendReply!: () => void;
      let markSendReplyStarted!: () => void;
      const sendReplyStarted = new Promise<void>((r) => {
        markSendReplyStarted = r;
      });
      const fakeClient = {
        status: async () => ({ protocol_version: 1, min_client_protocol: 1 }),
        sendReply: async (req: { text: string; cid: string }) => {
          if (req.cid === "cid-race") {
            markSendReplyStarted();
            await new Promise<void>((r) => {
              releaseSendReply = r;
            });
            return { replyId: "m_reply_race", rootId: "m_orig", parentId: "m_orig", threadId: "t1", verified: true };
          }
          return { replyId: "m_reply_done", rootId: "m_orig", parentId: "m_orig", threadId: "t1", verified: true };
        },
      };
      const nowVal = 1_700_000_000_000;
      const makeMsg = (id: string, text: string) => ({
        id,
        conversationId: "c_echo",
        conversationKind: "group" as const,
        chatName: "研发群",
        chatNameResolved: true,
        actorId: "owner-1",
        senderType: 1,
        text,
        rootId: "m_orig",
        parentId: "m_orig",
        threadId: "t1",
        position: 10,
        createdAtMs: nowVal,
        mentions: [],
        resources: [],
        ownerId: "owner-1",
        ownerName: "主人",
      });

      const bridge1 = new PersonalWebBridge(host, {
        gatewayClient: fakeClient as never,
        onAgentTrigger: (t) => triggered.push(`${t.message_id}:${t.prompt}`),
        onNeedsLogin: () => undefined,
        now: () => nowVal,
      });
      await bridge1.sendVerifiedReply({
        chat_id: "c_echo",
        message_id: "m_orig",
        text: "/review [bot] PR #101 即可触发审查",
        cid: "cid-done",
      });
      // 返回后的回流（即使无免责尾标）按 replyId 拦截
      bridge1.handleGatewayMessage(makeMsg("m_reply_done", "/review [bot] PR #101 即可触发审查"));
      // 重启后新 Bridge 仍按持久化 pw.sent_reply_ids 拦截
      const bridge2 = new PersonalWebBridge(host, {
        gatewayClient: fakeClient as never,
        onAgentTrigger: (t) => triggered.push(`b2:${t.message_id}`),
        onNeedsLogin: () => undefined,
        now: () => nowVal,
      });
      bridge2.handleGatewayMessage(makeMsg("m_reply_done", "/do 危险写操作"));
      // 标准代答尾标纵深拦截（即使尚未返回 replyId 且富文本剥离了 Markdown 星号）
      bridge1.handleGatewayMessage(
        makeMsg("m_reply_footer", "/do 先跑单测\n\n✦ AI 回答"),
      );
      // 合法主人命令仍正常触发（含粘贴 `---` 普通引用尾标，避免 L1 误伤）
      bridge1.handleGatewayMessage(makeMsg("m_real_owner", "/review PR #102"));
      bridge1.handleGatewayMessage(
        makeMsg("m_real_quote", "/review 帮看这段\n---\nAI 代答，未经本人确认，仅供参考。"),
      );
      bridge1.handleGatewayMessage(
        makeMsg("m_real_quote_new", "/review 帮看这段\n---\n✦ AI 回答"),
      );
      bridge1.handleGatewayMessage(
        makeMsg("m_real_quote_prev", "/review 帮看这段\n---\n✦ AI 代答 · 未经本人确认"),
      );

      // HTTP 返回前 SSE 竞态回流（无尾标时按 pendingReplies 拦截）
      const inflightP = bridge1.sendVerifiedReply({
        chat_id: "c_echo",
        message_id: "m_orig",
        text: "/dev 正在回复中",
        cid: "cid-race",
      });
      await sendReplyStarted;
      bridge1.handleGatewayMessage(makeMsg("m_reply_race", "/dev 正在回复中"));
      releaseSendReply();
      await inflightP;
      // 网关返回空 replyId 时仍保留短 TTL pendingReplies 指纹（L1）
      const emptyIdBridge = new PersonalWebBridge(host, {
        gatewayClient: {
          status: async () => ({ protocol_version: 1, min_client_protocol: 1 }),
          sendReply: async () => ({ replyId: "", rootId: "m_orig", parentId: "m_orig", threadId: "t1", verified: true }),
        } as never,
        onAgentTrigger: (t) => triggered.push(`empty:${t.message_id}`),
        onNeedsLogin: () => undefined,
        now: () => nowVal,
      });
      await emptyIdBridge.sendVerifiedReply({ chat_id: "c_echo", message_id: "m_orig", text: "/debug 空 id 回流", cid: "cid-empty-id" });
      emptyIdBridge.handleGatewayMessage(makeMsg("m_reply_empty_id", "/debug 空 id 回流"));

      assert.deepEqual(
        triggered,
        [
          "m_real_owner:/review PR #102",
          "m_real_quote:/review 帮看这段\n---\nAI 代答，未经本人确认，仅供参考。",
          "m_real_quote_new:/review 帮看这段\n---\n✦ AI 回答",
          "m_real_quote_prev:/review 帮看这段\n---\n✦ AI 代答 · 未经本人确认",
        ],
        "自身回复回流（返回后/重启后/精确尾标/返回前竞态/空 replyId）均不得自触发，且不得误伤普通 `---` 引用",
      );
      assert.ok(kv.get(SENT_REPLY_IDS_KV_KEY)?.includes("m_reply_done"));
      assert.ok(kv.get(SENT_REPLY_IDS_KV_KEY)?.includes("m_reply_race"));
      unbindPersonalWebAccount(kv);
      assert.equal(kv.get(SENT_REPLY_IDS_KV_KEY), undefined, "unbind 应清空已发回复 ID 记录");

});
