/**
 * 确认表情（ack reaction）与网关回复/回读相关行为用例。
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import YAML from "yaml";
import { FeishuGatewayClient, GatewayHttpError, MAX_REPLY_TEXT_BYTES } from "../src/client/index.ts";
import { loadGatewayConfig } from "../src/config.ts";
import {
  CHAT_KIND_GROUP,
  CHAT_KIND_P2P,
  CHAT_MODE_TOPIC,
  CMD_CHAT_MODE,
  CMD_DELETE_REACTION,
  CMD_HISTORY,
  CMD_PUT_REACTION,
  CMD_READ_MESSAGE,
  CMD_RESPONSE,
  CMD_SEND_MESSAGE,
  decodeRichText,
  encodeDeleteReactionPayload,
  encodePacket,
  encodePutReactionPayload,
  encodeRichText,
  FeishuWebClient,
  MessageNotFoundError,
  parseProto,
  ProtoWriter,
  UnusableOriginalMessageError,
  USER_SENDER_TYPE,
  WebLoginStore,
  type WebEndpoints,
} from "../src/feishu-web/index.ts";
import { startGatewayServer } from "../src/server.ts";
import { commitGatewayLogin, FeishuGatewayService } from "../src/service.ts";
import { GatewayStore } from "../src/store.ts";

function makeTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function buildMessageBytes(opts: {
  id: string;
  chatId: string;
  actorId: string;
  text: string;
  chatKind?: number;
  msgType?: number;
  rootId?: string;
  parentId?: string;
  threadId?: string;
  cid?: string;
  position?: number;
}): Buffer {
  const richContent = encodeRichText([{ text: opts.text }]);
  const w = new ProtoWriter()
    .str(1, opts.id)
    .uint(2, opts.msgType ?? 4)
    .str(3, opts.actorId)
    .uint(4, Math.floor(Date.now() / 1000))
    .bytes(5, new ProtoWriter().bytes(3, richContent).finish())
    .uint(7, USER_SENDER_TYPE)
    .str(10, opts.chatId)
    .uint(13, opts.position ?? 10)
    .uint(46, opts.chatKind ?? CHAT_KIND_GROUP);
  if (opts.rootId) w.str(8, opts.rootId);
  if (opts.parentId) w.str(9, opts.parentId);
  if (opts.cid) w.str(12, opts.cid);
  if (opts.threadId) w.str(20, opts.threadId);
  return w.finish();
}

function buildChatBytes(chatId: string, name: string, kind = CHAT_KIND_GROUP, mode = CHAT_MODE_TOPIC): Buffer {
  const w = new ProtoWriter().str(1, chatId).uint(2, kind).str(4, name).uint(39, mode);
  if (kind !== CHAT_KIND_P2P) w.uint(20, 1);
  return w.finish();
}

function mapEntry(key: string, val: Buffer): Buffer {
  return new ProtoWriter().str(1, key).bytes(2, val).finish();
}

async function startMockFeishuForReactions() {
  const OWNER_ID = "10001";
  const chats = new Map<string, Buffer>([
    ["chat-alpha", buildChatBytes("chat-alpha", "架构评审群")],
    ["chat-dm", buildChatBytes("chat-dm", "", CHAT_KIND_P2P, 0)],
    ["chat-secret", buildChatBytes("chat-secret", "高管私密群")],
  ]);
  const messages = new Map<string, Buffer>([
    ["msg-100", buildMessageBytes({ id: "msg-100", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 帮我看下进展", cid: "c-100", position: 10 })],
    ["msg-dm-1", buildMessageBytes({ id: "msg-dm-1", chatId: "chat-dm", actorId: OWNER_ID, text: "@Owner 总结下", chatKind: CHAT_KIND_P2P, cid: "c-dm-1", position: 5 })],
    ["msg-dm-degraded", buildMessageBytes({ id: "msg-dm-degraded", chatId: "chat-dm", actorId: OWNER_ID, text: "@Owner 再总结下", chatKind: CHAT_KIND_P2P, cid: "c-dm-2", position: 6 })],
    ["msg-secret", buildMessageBytes({ id: "msg-secret", chatId: "chat-secret", actorId: OWNER_ID, text: "@Owner 私密问题", cid: "c-sec", position: 3 })],
    ["msg-empty", buildMessageBytes({ id: "msg-empty", chatId: "chat-alpha", actorId: OWNER_ID, text: "   ", msgType: 99, cid: "c-empty", position: 11 })],
    ["msg-cmd", buildMessageBytes({ id: "msg-cmd", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner /status", cid: "c-cmd", position: 12 })],
    ["msg-stale", buildMessageBytes({ id: "msg-stale", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 过期消息", cid: "c-stale", position: 13 })],
    ["msg-retry", buildMessageBytes({ id: "msg-retry", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 中断重试", cid: "c-retry", position: 14 })],
    ["msg-other", buildMessageBytes({ id: "msg-other", chatId: "chat-alpha", actorId: "actor-2", text: "@Owner 外部消息", cid: "c-other", position: 15 })],
    ["msg-denied", buildMessageBytes({ id: "msg-denied", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 敏感群消息", cid: "c-denied", position: 16 })],
    ["msg-late-denied", buildMessageBytes({ id: "msg-late-denied", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 后置拦截", cid: "c-lated", position: 18 })],
    ["msg-off", buildMessageBytes({ id: "msg-off", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 开关关闭", cid: "c-off", position: 19 })],
    ["msg-no-reply", buildMessageBytes({ id: "msg-no-reply", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 未开回复", cid: "c-noreply", position: 20 })],
    ["msg-blank", buildMessageBytes({ id: "msg-blank", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner   ", cid: "c-blank", position: 21 })],
    ["msg-pw-fail", buildMessageBytes({ id: "msg-pw-fail", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 模型失败", cid: "c-pwfail", position: 22 })],
    ["msg-pw-crash", buildMessageBytes({ id: "msg-pw-crash", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 崩溃恢复", cid: "c-pwcrash", position: 23 })],
    ["msg-pw-perm", buildMessageBytes({ id: "msg-pw-perm", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 永久失败", cid: "c-pwperm", position: 24 })],
    ["msg-pw-slow-race", buildMessageBytes({ id: "msg-pw-slow-race", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 慢表情竞态", cid: "c-pwslow", position: 25 })],
    ["msg-pw-pending", buildMessageBytes({ id: "msg-pw-pending", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 孤儿pending恢复", cid: "c-pwpend", position: 26 })],
    ["msg-pw-draft", buildMessageBytes({ id: "msg-pw-draft", chatId: "chat-alpha", actorId: "actor-2", text: "同事发来一条需要草稿回复的消息", cid: "c-pwdraft", position: 27 })],
    ["msg-pw-exhaust", buildMessageBytes({ id: "msg-pw-exhaust", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 耗尽重试", cid: "c-pwexh", position: 28 })],
    ["msg-pw-off-recover", buildMessageBytes({ id: "msg-pw-off-recover", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 关闭后恢复", cid: "c-pwoffrec", position: 29 })],
    ["msg-pw-dedup", buildMessageBytes({ id: "msg-pw-dedup", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 并发去重", cid: "c-pwdedup", position: 30 })],
    ["msg-pw-legacy-added", buildMessageBytes({ id: "msg-pw-legacy-added", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 升级前裸added恢复", cid: "c-pwlegadd", position: 31 })],
    ["msg-pw-pending-typing", buildMessageBytes({ id: "msg-pw-pending-typing", chatId: "chat-alpha", actorId: OWNER_ID, text: "@Owner 新版pending:Typing恢复", cid: "c-pwpendtyp", position: 32 })],
  ]);

  const reactions: Array<{ messageId: string; reactionType: string; at: number }> = [];
  const deletedReactions: Array<{ messageId: string; reactionType: string; at: number }> = [];
  const replies: Array<{ chatId: string; parentId: string; text: string; at: number }> = [];
  let reactionEmptyPayload = false;
  let reactionFailStatus = 0;
  let deleteReactionFailStatus = 0;
  let seq = 200;

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
    const body = Buffer.concat(chunks);

    if (url.pathname === "/messenger/") {
      res.writeHead(200, {
        "Content-Type": "text/html",
        "Set-Cookie": ["passport_web_did=did-100; Path=/", "swp_csrf_token=csrf-1; Path=/"],
      });
      res.end(`<script>window.passport_web_did="did-100"; var cfg={appKey:"app-key-1"};</script>`);
      return;
    }
    if (url.pathname === "/accounts/web/user") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(`{"code":0,"data":{"user":{"id":${OWNER_ID},"name":"Owner","open_id":"ou_owner"}}}`);
      return;
    }
    if (url.pathname === "/im/gateway/") {
      const pkt = parseProto(body);
      const cmd = pkt.uint(3);
      const payload = pkt.bytes(5);
      const cid = pkt.str(6);

      if (cmd === CMD_CHAT_MODE) {
        const chatId = parseProto(payload).str(1);
        const found = chats.get(chatId);
        const respPayload = found ? new ProtoWriter().bytes(1, mapEntry(chatId, found)).finish() : Buffer.alloc(0);
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, respPayload, cid));
        return;
      }
      if (cmd === CMD_READ_MESSAGE) {
        const id = parseProto(payload).str(1);
        const found = messages.get(id);
        const respPayload = found ? new ProtoWriter().bytes(1, mapEntry(id, found)).finish() : Buffer.alloc(0);
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, respPayload, cid));
        return;
      }
      if (cmd === CMD_HISTORY) {
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, Buffer.alloc(0), cid));
        return;
      }
      if (cmd === CMD_PUT_REACTION) {
        if (reactionFailStatus !== 0) {
          const errPkt = new ProtoWriter().uint(2, 1).uint(3, CMD_RESPONSE).uint(4, reactionFailStatus).str(6, cid).finish();
          res.writeHead(200, { "content-type": "application/x-protobuf" });
          res.end(errPkt);
          return;
        }
        const f = parseProto(payload);
        const messageId = f.str(1);
        const reactionType = f.str(2);
        reactions.push({ messageId, reactionType, at: Date.now() });
        const count = reactions.filter((r) => r.messageId === messageId && r.reactionType === reactionType).length;
        const respPayload = reactionEmptyPayload ? Buffer.alloc(0) : new ProtoWriter().uint(1, count).finish();
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, respPayload, cid));
        return;
      }
      if (cmd === CMD_DELETE_REACTION) {
        if (deleteReactionFailStatus !== 0) {
          const errPkt = new ProtoWriter().uint(2, 1).uint(3, CMD_RESPONSE).uint(4, deleteReactionFailStatus).str(6, cid).finish();
          res.writeHead(200, { "content-type": "application/x-protobuf" });
          res.end(errPkt);
          return;
        }
        const f = parseProto(payload);
        const messageId = f.str(1);
        const reactionType = f.str(2);
        deletedReactions.push({ messageId, reactionType, at: Date.now() });
        const respPayload = reactionEmptyPayload ? Buffer.alloc(0) : new ProtoWriter().uint(1, 0).finish();
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, respPayload, cid));
        return;
      }
      if (cmd === CMD_SEND_MESSAGE) {
        const reqFields = parseProto(payload);
        const chatId = reqFields.str(3);
        const rootId = reqFields.str(4);
        const parentId = reqFields.str(5);
        const msgCid = reqFields.str(6);
        const sentText = decodeRichText(parseProto(reqFields.bytes(2)).bytes(14)).text;
        replies.push({ chatId, parentId, text: sentText, at: Date.now() });
        const replyId = `rep-${++seq}`;
        const chatMeta = chats.get(chatId);
        const chatKind = chatMeta ? parseProto(chatMeta).uint(2) : CHAT_KIND_GROUP;
        const replyBuf = buildMessageBytes({
          id: replyId,
          chatId,
          actorId: OWNER_ID,
          text: sentText,
          chatKind,
          rootId,
          parentId,
          threadId: `th-${rootId}`,
          cid: msgCid,
          position: 20,
        });
        messages.set(replyId, replyBuf);
        const respPayload = new ProtoWriter().bytes(1, replyBuf).finish();
        res.writeHead(200, { "content-type": "application/x-protobuf" });
        res.end(encodePacket(CMD_RESPONSE, respPayload, cid));
        return;
      }
    }

    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address() as { port: number };
  const base = `http://127.0.0.1:${addr.port}`;
  const endpoints: WebEndpoints = {
    messengerUrl: `${base}/messenger/`,
    qrInitUrl: `${base}/accounts/qrlogin/init`,
    qrPollUrl: `${base}/accounts/qrlogin/polling`,
    qrRedirectUri: `${base}/next/messenger`,
    profileUrl: `${base}/accounts/web/user?app_id=12`,
    gatewayUrl: `${base}/im/gateway/`,
    ticketUrl: `${base}/suite/passport/frontier_ticket/`,
    websocketUrl: `ws://127.0.0.1:${addr.port}/ws/v2`,
    accountsOrigin: base,
    accountsReferer: `${base}/accounts/page/login`,
    messengerOrigin: base,
    allowInsecureHttp: true,
    extraAllowedHosts: ["127.0.0.1"],
  };
  return {
    OWNER_ID,
    endpoints,
    chats,
    messages,
    reactions,
    deletedReactions,
    replies,
    setReactionEmptyPayload: (v: boolean) => {
      reactionEmptyPayload = v;
    },
    setReactionFailStatus: (s: number) => {
      reactionFailStatus = s;
    },
    setDeleteReactionFailStatus: (s: number) => {
      deleteReactionFailStatus = s;
    },
    async close() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("ack reaction lifecycle (add before answering, remove after reply/failure/abort)", () => {
  it("encodes PutReactionRequest (CMD 25) / DeleteReactionRequest (CMD 26) and enforces pre-send verification in FeishuWebClient", async () => {
    const encoded = encodePutReactionPayload("7441234567890", "OnIt");
    const parsed = parseProto(encoded);
    assert.equal(parsed.str(1), "7441234567890");
    assert.equal(parsed.str(2), "OnIt");

    const encodedDel = encodeDeleteReactionPayload("7441234567890", "OnIt");
    const parsedDel = parseProto(encodedDel);
    assert.equal(parsedDel.str(1), "7441234567890");
    assert.equal(parsedDel.str(2), "OnIt");

    const mock = await startMockFeishuForReactions();
    try {
      const client = await FeishuWebClient.connect(
        {
          owner_id: mock.OWNER_ID,
          owner_name: "Owner",
          owner_open_id: "ou_owner",
          cookies: [{ name: "session", value: "s1", domain: "feishu.cn", path: "/" }],
          updated_at: new Date().toISOString(),
        },
        { endpoints: mock.endpoints },
      );

      // Standard non-empty PutReactionResponse
      let seenChatName = "";
      const res1 = await client.sendVerifiedReaction(
        { chatId: "chat-alpha", messageId: "msg-100", reactionType: "OnIt" },
        {
          onBeforeSend: ({ chat }) => {
            seenChatName = chat.name;
          },
        },
      );
      assert.equal(seenChatName, "架构评审群");
      assert.equal(res1.count, 1);
      assert.deepEqual(
        mock.reactions.map((r) => ({ messageId: r.messageId, reactionType: r.reactionType })),
        [{ messageId: "msg-100", reactionType: "OnIt" }],
      );

      // Live chat rename on the SAME client instance must bypass chatCache via readChat(..., { force: true })
      mock.chats.set("chat-alpha", buildChatBytes("chat-alpha", "架构评审群-改名后"));
      let seenRenamedChat = "";
      await client.sendVerifiedReaction(
        { chatId: "chat-alpha", messageId: "msg-100", reactionType: "OnIt" },
        {
          onBeforeSend: ({ chat }) => {
            seenRenamedChat = chat.name;
          },
        },
      );
      assert.equal(seenRenamedChat, "架构评审群-改名后", "同一客户端实例上群改名后必须经 force: true 读到实时群名");

      // Empty payload response with valid Packet envelope succeeds with count=0
      mock.setReactionEmptyPayload(true);
      const resEmpty = await client.putReaction("msg-dm-1", "OnIt");
      assert.equal(resEmpty.count, 0);
      mock.setReactionEmptyPayload(false);

      // Missing message rejects with MessageNotFoundError before CMD_PUT_REACTION
      const beforeFail = mock.reactions.length;
      await assert.rejects(
        () => client.sendVerifiedReaction({ chatId: "chat-alpha", messageId: "msg-missing", reactionType: "OnIt" }),
        MessageNotFoundError,
      );
      assert.equal(mock.reactions.length, beforeFail);

      // Recalled / empty message rejects with UnusableOriginalMessageError
      await assert.rejects(
        () => client.sendVerifiedReaction({ chatId: "chat-alpha", messageId: "msg-empty", reactionType: "OnIt" }),
        UnusableOriginalMessageError,
      );
      assert.equal(mock.reactions.length, beforeFail);

      // Cross-chat mismatch rejects before CMD_PUT_REACTION
      await assert.rejects(
        () => client.sendVerifiedReaction({ chatId: "chat-dm", messageId: "msg-100", reactionType: "OnIt" }),
        /所属会话与目标不一致/,
      );
      assert.equal(mock.reactions.length, beforeFail);

      // DeleteReaction (CMD 26): succeeds with pre-send verification + force chat read
      let seenDelChat = "";
      const del1 = await client.deleteVerifiedReaction(
        { chatId: "chat-alpha", messageId: "msg-100", reactionType: "OnIt" },
        {
          onBeforeSend: ({ chat }) => {
            seenDelChat = chat.name;
          },
        },
      );
      assert.equal(seenDelChat, "架构评审群-改名后");
      assert.equal(del1.count, 0);
      assert.deepEqual(
        mock.deletedReactions.map((r) => ({ messageId: r.messageId, reactionType: r.reactionType })),
        [{ messageId: "msg-100", reactionType: "OnIt" }],
      );

      // Live chat rename before deleteVerifiedReaction also bypasses chatCache via force: true
      mock.chats.set("chat-alpha", buildChatBytes("chat-alpha", "架构评审群-删除前改名"));
      let seenDelRenamed = "";
      await client.deleteVerifiedReaction(
        { chatId: "chat-alpha", messageId: "msg-100", reactionType: "OnIt" },
        {
          onBeforeSend: ({ chat }) => {
            seenDelRenamed = chat.name;
          },
        },
      );
      assert.equal(seenDelRenamed, "架构评审群-删除前改名");

      // Empty payload on DeleteReactionResponse succeeds with count=0
      mock.setReactionEmptyPayload(true);
      const delEmpty = await client.deleteReaction("msg-dm-1", "OnIt");
      assert.equal(delEmpty.count, 0);
      mock.setReactionEmptyPayload(false);

      // Missing / unusable / cross-chat reject BEFORE CMD_DELETE_REACTION
      const beforeDelFail = mock.deletedReactions.length;
      await assert.rejects(
        () => client.deleteVerifiedReaction({ chatId: "chat-alpha", messageId: "msg-missing", reactionType: "OnIt" }),
        MessageNotFoundError,
      );
      await assert.rejects(
        () => client.deleteVerifiedReaction({ chatId: "chat-alpha", messageId: "msg-empty", reactionType: "OnIt" }),
        UnusableOriginalMessageError,
      );
      await assert.rejects(
        () => client.deleteVerifiedReaction({ chatId: "chat-dm", messageId: "msg-100", reactionType: "OnIt" }),
        /所属会话与目标不一致/,
      );
      assert.equal(mock.deletedReactions.length, beforeDelFail);
    } finally {
      await mock.close();
    }
  });

  it("enforces token scope, allow_reply, owner binding, and live chat deny rules on gateway POST/DELETE /v1/reactions", async () => {
    const dir = makeTmp("fgw-react-");
    const mock = await startMockFeishuForReactions();
    const prevKey = process.env.FEISHU_GW_KEY;
    process.env.FEISHU_GW_KEY = "b".repeat(64);
    const readToken = "read-token-1234567890abcdef";
    const replyToken = "reply-token-1234567890abcdef";
    const sockPath = path.join(dir, "gw.sock");
    const gwCfgPath = path.join(dir, "gateway.yaml");
    fs.writeFileSync(
      gwCfgPath,
      YAML.stringify({
        data_dir: path.join(dir, "gw-data"),
        listen: { socket: sockPath, socket_mode: "0600" },
        allow_reply: true,
        deny_chats: ["高管私密"],
      }),
    );
    const gwCfg = loadGatewayConfig(gwCfgPath);
    const gwStore = new GatewayStore(gwCfg.dataDir);
    const loginStore = new WebLoginStore(gwCfg.dataDir);
    commitGatewayLogin(gwStore, loginStore, {
      owner_id: mock.OWNER_ID,
      owner_name: "Owner",
      owner_open_id: "ou_owner",
      cookies: [{ name: "session", value: "s1", domain: "feishu.cn", path: "/" }],
      updated_at: new Date().toISOString(),
    });
    const service = new FeishuGatewayService(gwCfg, gwStore, {
      clientOptions: { endpoints: mock.endpoints },
    });
    const server = await startGatewayServer(gwCfg, service, {
      readToken,
      replyToken,
      readSource: "env",
      replySource: "env",
      file: path.join(dir, "tokens.json"),
    });

    try {
      // 1) read_token cannot call POST /v1/reactions
      const readOnlyClient = new FeishuGatewayClient({ socketPath: sockPath, readToken, replyToken: readToken });
      await assert.rejects(
        () => readOnlyClient.sendReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "insufficient_scope",
      );
      assert.equal(mock.reactions.length, 0);

      const client = new FeishuGatewayClient({ socketPath: sockPath, readToken, replyToken });

      // 2) Invalid reaction_type rejected (400)
      await assert.rejects(
        () => client.sendReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "bad emoji!" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 400 && err.code === "invalid_reaction_type",
      );

      // 3) expected_owner_id mismatch rejected (409)
      await assert.rejects(
        () =>
          client.sendReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            expected_owner_id: "99999",
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 409 && err.code === "account_mismatch",
      );

      // 4) Gateway deny_chats blocks reaction using live chat name (403)
      await assert.rejects(
        () => client.sendReaction({ chat_id: "chat-secret", message_id: "msg-secret", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );

      // 5) client_deny_exact blocks reaction using live chat name (403)
      await assert.rejects(
        () =>
          client.sendReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            client_deny_exact: ["架构评审群"],
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );

      // 6) allow_reply: false blocks reaction (403)
      gwCfg.allow_reply = false;
      await assert.rejects(
        () => client.sendReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "reply_disabled",
      );
      gwCfg.allow_reply = true;

      // 7) Unusable original message maps to 422
      await assert.rejects(
        () => client.sendReaction({ chat_id: "chat-alpha", message_id: "msg-empty", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 422 && err.code === "unusable_original",
      );
      assert.equal(mock.reactions.length, 0);

      // 8) Valid request succeeds on group chat and DM
      const rGroup = await client.sendReaction({
        chat_id: "chat-alpha",
        message_id: "msg-100",
        reaction_type: "OnIt",
        expected_owner_id: mock.OWNER_ID,
      });
      assert.equal(rGroup.count, 1);

      const rDm = await client.sendReaction({
        chat_id: "chat-dm",
        message_id: "msg-dm-1",
        reaction_type: "OnIt",
        expected_owner_id: mock.OWNER_ID,
      });
      assert.equal(rDm.count, 1);
      assert.deepEqual(
        mock.reactions.map((r) => ({ messageId: r.messageId, reactionType: r.reactionType })),
        [
          { messageId: "msg-100", reactionType: "OnIt" },
          { messageId: "msg-dm-1", reactionType: "OnIt" },
        ],
      );

      // 9) Live chat rename after chatCache warmup is caught by readChat(..., { force: true })
      mock.chats.set("chat-alpha", buildChatBytes("chat-alpha", "高管私密-改名后"));
      const beforeRenamed = mock.reactions.length;
      await assert.rejects(
        () =>
          client.sendReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            expected_owner_id: mock.OWNER_ID,
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );
      assert.equal(mock.reactions.length, beforeRenamed);

      // 10) DELETE /v1/reactions enforces the exact same guards (scope, reaction_type, owner, deny rules, allow_reply, unusable)
      mock.chats.set("chat-alpha", buildChatBytes("chat-alpha", "架构评审群"));
      await assert.rejects(
        () => readOnlyClient.deleteReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "insufficient_scope",
      );
      await assert.rejects(
        () => client.deleteReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "bad emoji!" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 400 && err.code === "invalid_reaction_type",
      );
      await assert.rejects(
        () =>
          client.deleteReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            expected_owner_id: "99999",
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 409 && err.code === "account_mismatch",
      );
      await assert.rejects(
        () => client.deleteReaction({ chat_id: "chat-secret", message_id: "msg-secret", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );
      await assert.rejects(
        () =>
          client.deleteReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            client_deny_exact: ["架构评审群"],
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );
      gwCfg.allow_reply = false;
      await assert.rejects(
        () => client.deleteReaction({ chat_id: "chat-alpha", message_id: "msg-100", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "reply_disabled",
      );
      gwCfg.allow_reply = true;
      await assert.rejects(
        () => client.deleteReaction({ chat_id: "chat-alpha", message_id: "msg-empty", reaction_type: "OnIt" }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 422 && err.code === "unusable_original",
      );
      assert.equal(mock.deletedReactions.length, 0);

      // 11) Valid DELETE /v1/reactions succeeds on group chat and DM
      const dGroup = await client.deleteReaction({
        chat_id: "chat-alpha",
        message_id: "msg-100",
        reaction_type: "OnIt",
        expected_owner_id: mock.OWNER_ID,
      });
      assert.equal(dGroup.count, 0);
      const dDm = await client.deleteReaction({
        chat_id: "chat-dm",
        message_id: "msg-dm-1",
        reaction_type: "OnIt",
        expected_owner_id: mock.OWNER_ID,
      });
      assert.equal(dDm.count, 0);
      assert.deepEqual(
        mock.deletedReactions.map((r) => ({ messageId: r.messageId, reactionType: r.reactionType })),
        [
          { messageId: "msg-100", reactionType: "OnIt" },
          { messageId: "msg-dm-1", reactionType: "OnIt" },
        ],
      );

      // 12) Live chat rename before DELETE /v1/reactions is caught by readChat(..., { force: true })
      mock.chats.set("chat-alpha", buildChatBytes("chat-alpha", "高管私密-删除拦截"));
      const beforeDelRenamed = mock.deletedReactions.length;
      await assert.rejects(
        () =>
          client.deleteReaction({
            chat_id: "chat-alpha",
            message_id: "msg-100",
            reaction_type: "OnIt",
            expected_owner_id: mock.OWNER_ID,
          }),
        (err: unknown) => err instanceof GatewayHttpError && err.statusCode === 403 && err.code === "chat_denied",
      );
      assert.equal(mock.deletedReactions.length, beforeDelRenamed);
    } finally {
      await server.stop();
      gwStore.close();
      await mock.close();
      if (prevKey === undefined) delete process.env.FEISHU_GW_KEY;
      else process.env.FEISHU_GW_KEY = prevKey;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
