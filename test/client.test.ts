/**
 * feishu-cli 客户端 SDK（src/client/）：bridge、setup、Agent 策略与 CLI 命令回归测试。
 */
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  defaultGatewayConfigPath,
  evaluateLocalGatewayDenyChats,
  GATEWAY_USER_SENDER_TYPE,
  hasTrailingPwDisclaimer,
  matchPersonalWebAgentTrigger,
  MemoryKvStore,
  PermanentGatewayReplyError,
  PersonalWebBridge,
  PwClientConfigSchema,
  readGatewayYamlReadOnly,
  runPersonalWebSetup,
  SqliteKvStore,
  unbindPersonalWebAccount,
  validateGatewayClientConfig,
} from "../src/client/index.ts";

const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const BIN = path.join(PKG_ROOT, "bin", "feishu-cli");

function makeTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

describe("feishu-cli client SDK: bridge, setup & im CLI", () => {
  it("unbinds cleanly and emits decoupled onMessageDeleted / onChatDenied callbacks", async () => {
    const tmp = makeTmp("feishu-pw-");
    const kv = new SqliteKvStore(tmp);
    try {
      kv.set("pw.bound_owner_id", "u_1");
      kv.set("pw.gateway.cursor", "99");
      kv.set("pw.reply_started.cid1", "1000");

      const deleted: Array<{ chatId: string; messageId: string }> = [];
      const denied: Array<{ chatId: string }> = [];
      const triggered: string[] = [];
      const bridge = new PersonalWebBridge(
        {
          kv,
          getConfig: () => ({
            dataDir: tmp,
            timezone: "Asia/Shanghai",
            deliveryEnabled: true,
            gateway: {
              enabled: true,
              gateway_socket: path.join(tmp, "gw.sock"),
              gateway_url: "",
              read_token_env: "FEISHU_GW_READ_TOKEN",
              reply_token_env: "FEISHU_GW_REPLY_TOKEN",
              agent_trigger: true,
              send_replies: false,
              deny_chats: ["机密群"],
            },
          }),
        },
        {
          onNeedsLogin: () => undefined,
          onMessageDeleted: (ev) => {
            deleted.push(ev);
          },
          onChatDenied: (ev) => {
            denied.push(ev);
          },
          onAgentTrigger: (t) => {
            triggered.push(t.prompt);
          },
          now: () => 1_700_000_000_000,
        },
      );

      await bridge.handleGatewayEvent({ seq: 1, kind: "delete", chat_id: "c_1", message_id: "m_1", created_at: 1_700_000_000_000 });
      assert.deepEqual(deleted, [{ chatId: "c_1", messageId: "m_1" }]);

      // Denied chat invokes onChatDenied and does not trigger
      bridge.handleGatewayMessage({
        id: "m_2",
        conversationId: "c_secret",
        conversationKind: "group",
        chatName: "核心机密群",
        chatNameResolved: true,
        actorId: "u_1",
        ownerId: "u_1",
        ownerName: "Me",
        senderType: GATEWAY_USER_SENDER_TYPE,
        text: "/dev leak",
        mentions: [],
        resources: [],
        position: 1,
        createdAtMs: 1_700_000_000_000,
        rootId: "",
        parentId: "",
        threadId: "",
      });
      assert.deepEqual(denied, [{ chatId: "c_secret" }]);
      assert.equal(triggered.length, 0);

      // sendVerifiedReply throws PermanentGatewayReplyError when send_replies is false
      await assert.rejects(
        () => bridge.sendVerifiedReply({ chat_id: "c_ok", message_id: "m_3", text: "hi", cid: "cid-new" }),
        PermanentGatewayReplyError,
      );

      // Trigger parser + disclaimer detector + fail-closed deny evaluation
      assert.equal(matchPersonalWebAgentTrigger("/dev fix bug", [], "u_1", true)?.trigger_kind, "command");
      assert.equal(hasTrailingPwDisclaimer("hello\n\n✦ AI 回答"), true);
      // 不再识别历史尾标
      assert.equal(hasTrailingPwDisclaimer("hello\n\n✦ AI 代答 · 未经本人确认"), false);
      assert.equal(hasTrailingPwDisclaimer("hello\n──────────────────\nAI 代答，未经本人确认，仅供参考。"), false);
      assert.equal(hasTrailingPwDisclaimer("hello\n\nAI 回答"), false);
      assert.equal(hasTrailingPwDisclaimer("hello\n---\n✦ AI 回答"), false);
      assert.equal(hasTrailingPwDisclaimer("hello\n---\n✦ AI 代答 · 未经本人确认"), false);
      assert.equal(hasTrailingPwDisclaimer("hello\n---\nAI 代答，未经本人确认，仅供参考。"), false);
      assert.equal(hasTrailingPwDisclaimer("✦ AI 回答"), false);
      assert.equal(hasTrailingPwDisclaimer("✦ AI 代答 · 未经本人确认"), false);
      assert.equal(evaluateLocalGatewayDenyChats(["机密"], ["c_1"], "", false), true);

      // unbind clears keys
      let unboundCalled = false;
      const u = unbindPersonalWebAccount(kv, () => {
        unboundCalled = true;
      });
      assert.equal(u.previousOwnerId, "u_1");
      assert.equal(unboundCalled, true);
      assert.equal(kv.get("pw.bound_owner_id"), undefined);
      assert.equal(kv.get("pw.reply_started.cid1"), undefined);

      // runPersonalWebSetup standalone adapter (--no-verify)
      const cfgFile = path.join(tmp, "feishu.yaml");
      fs.writeFileSync(cfgFile, `data_dir: ${tmp}\ngateway:\n  enabled: false\n`, { mode: 0o600 });
      const res = await runPersonalWebSetup(
        {
          cfgFile,
          dataDir: tmp,
          kv,
          currentGateway: PwClientConfigSchema.parse({}).gateway,
          yamlPath: ["gateway"],
          validateDocument: (js) => {
            const p = PwClientConfigSchema.parse(js);
            const issues = validateGatewayClientConfig(p.gateway);
            assert.deepEqual(issues, []);
            return { deliveryEnabled: true, gateway: p.gateway };
          },
        },
        { url: "http://127.0.0.1:9999", readToken: "tok_read_123456", noVerify: true },
      );
      assert.equal(res.gatewayUrl, "http://127.0.0.1:9999");
      assert.equal(fs.existsSync(res.envFile), true);
    } finally {
      kv.close();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });


  it("reads gateway.yaml read-only with default path and alerts when oc_ deny group cannot be resolved", async () => {
    const tmp = makeTmp("gw-client-alert-");
    try {
      // readGatewayYamlReadOnly 默认使用 ~/.feishu-gateway/gateway.yaml（经 defaultGatewayConfigPath 解析）
      const gwProbe = readGatewayYamlReadOnly(undefined, { HOME: tmp });
      assert.equal(gwProbe.file, path.resolve(defaultGatewayConfigPath({ env: { HOME: tmp } })));

      // oc_ 排除群无法解析时触发 onAlert 回调
      const alerts: Array<{ key: string; markdown: string }> = [];
      const kvAlert = new MemoryKvStore();
      const alertBridge = new PersonalWebBridge(
        {
          kv: kvAlert,
          getConfig: () => ({
            dataDir: tmp,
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
              deny_chats: ["oc_unknown_group"],
            },
          }),
          getChatName: async () => "",
        },
        {
          onNeedsLogin: () => undefined,
          onAlert: (ev) => alerts.push({ key: ev.key, markdown: ev.markdown }),
        },
      );
      await alertBridge.handleGatewayEvent({
        seq: 1,
        kind: "message",
        chat_id: "c_x",
        message_id: "m_x",
        created_at: Date.now(),
        message: {
          id: "m_x",
          conversationId: "c_x",
          conversationKind: "group",
          chatName: "普通群",
          chatNameResolved: true,
          actorId: "u_1",
          ownerId: "u_1",
          ownerName: "Me",
          senderType: GATEWAY_USER_SENDER_TYPE,
          text: "hello",
          mentions: [],
          resources: [],
          position: 1,
          createdAtMs: Date.now(),
          rootId: "",
          parentId: "",
          threadId: "",
        },
      });
      assert.equal(alerts.length, 1);
      assert.equal(alerts[0]?.key, "pw.deny_oc_unresolved:oc_unknown_group");
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("supports feishu-gateway pw chats and pw send (by --chat-id and exact unique --chat) with fail-closed guards", async () => {
    const tmp = makeTmp("feishu-pw-send-");
    const sentPayloads: Array<Record<string, unknown>> = [];
    let mockChats = [
      { chat_id: "7000000000000000001", name: "项目工作群", kind: "group", updated_at: 2000 },
      { chat_id: "7000000000000000002", name: "项目研发群", kind: "group", updated_at: 1500 },
      { chat_id: "7000000000000000003", name: "敏感群", kind: "group", updated_at: 1000 },
    ];
    let mockTruncated = false;
    let mockOwnerId = "owner-10001";
    let nextSendError: { status: number; code: string; error: string; permanent?: boolean } | undefined;

    const srv = http.createServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const auth = String(req.headers.authorization ?? "");
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
      const bodyText = Buffer.concat(chunks).toString("utf8");

      if (req.method === "GET" && u.pathname === "/v1/status") {
        // 写前协议复核（checkGatewayProtocolCompat）
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ state: "listening", logged_in: true, owner_id: "", protocol_version: 1, min_client_protocol: 1 }));
        return;
      }
      if (req.method === "GET" && u.pathname === "/v1/chats") {
        if (auth !== "Bearer read-tok-1234567890") {
          res.writeHead(403, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: "insufficient_scope", error: "need read_token", permanent: true }));
          return;
        }
        const q = (u.searchParams.get("query") ?? "").trim().toLowerCase();
        const limParam = Number.parseInt(u.searchParams.get("limit") ?? "50", 10) || 50;
        const matched = q ? mockChats.filter((c) => c.name.toLowerCase().includes(q) || c.chat_id === q) : mockChats;
        const sliced = matched.slice(0, limParam);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ chats: sliced, truncated: mockTruncated || matched.length > limParam, owner_id: mockOwnerId }));
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/messages/send") {
        if (auth !== "Bearer reply-tok-1234567890") {
          res.writeHead(403, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: "insufficient_scope", error: "need reply_token", permanent: true }));
          return;
        }
        const payload = JSON.parse(bodyText) as Record<string, unknown>;
        sentPayloads.push(payload);
        if (nextSendError) {
          const err = nextSendError;
          nextSendError = undefined;
          res.writeHead(err.status, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: err.code, error: err.error, permanent: err.permanent ?? false }));
          return;
        }
        const isPost = Boolean(payload.post || payload.title || payload.chat_id === "7000000000000000001");
        const mid = `msg-sent-${sentPayloads.length}`;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            ok: true,
            result: {
              messageId: mid,
              rootId: "",
              parentId: "",
              threadId: isPost ? mid : "",
              messageType: isPost ? "post" : "text",
              verified: true,
            },
          }),
        );
        return;
      }

      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: false, code: "not_found", error: "not found", permanent: true }));
    });
    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as { port: number }).port;

    const cfgFile = path.join(tmp, "feishu.yaml");
    const dataDir = path.join(tmp, "data");
    fs.mkdirSync(dataDir, { recursive: true });
    fs.writeFileSync(
      cfgFile,
      [
        `data_dir: ${dataDir}`,
        "gateway:",
        "  enabled: true",
        '  gateway_socket: ""',
        `  gateway_url: http://127.0.0.1:${port}`,
        "  send_replies: true",
        "  deny_chats:",
        '    - "敏感群"',
        "",
      ].join("\n"),
      { mode: 0o600 },
    );
    const cliEnv = {
      ...process.env,
      HOME: tmp,
      FEISHU_GW_READ_TOKEN: "read-tok-1234567890",
      FEISHU_GW_REPLY_TOKEN: "reply-tok-1234567890",
    };

    const runCliAsync = (
      args: string[],
      opts: { input?: string } = {},
    ): Promise<{ code: number; stdout: string; stderr: string }> =>
      new Promise((resolve, reject) => {
        const child = spawn(BIN, args, { env: cliEnv, stdio: ["pipe", "pipe", "pipe"] });
        const out: Buffer[] = [];
        const err: Buffer[] = [];
        child.stdout.on("data", (c: Buffer) => out.push(c));
        child.stderr.on("data", (c: Buffer) => err.push(c));
        child.on("error", reject);
        child.on("close", (code) =>
          resolve({
            code: code ?? 1,
            stdout: Buffer.concat(out).toString("utf8"),
            stderr: Buffer.concat(err).toString("utf8"),
          }),
        );
        if (opts.input !== undefined) child.stdin.write(opts.input);
        child.stdin.end();
      });

    try {
      // 1) pw chats filters client deny_chats and supports --query
      const listedRun = await runCliAsync(["im", "+chat-list", "--config", cfgFile, "--json"]);
      assert.equal(listedRun.code, 0, listedRun.stderr || listedRun.stdout);
      const listed = JSON.parse(listedRun.stdout) as { ok: boolean; data: { chats: Array<{ chat_id: string; name: string }> } };
      assert.equal(listed.ok, true);
      assert.equal(listed.data.chats.some((c) => c.name === "敏感群"), false, "client deny_chats must filter listed chats");
      assert.equal(listed.data.chats.length, 2);

      // 2) pw send via --chat exact unique name + --title
      const sentByNameRun = await runCliAsync([
        "im", "+messages-send",
        "--config",
        cfgFile,
        "--chat",
        "项目工作群",
        "--title",
        "周报测试",
        "--text",
        "测试正文",
        "--idempotency-key",
        "cid-cli-send-01",
        "--json",
      ]);
      assert.equal(sentByNameRun.code, 0, sentByNameRun.stderr || sentByNameRun.stdout);
      const sentByName = JSON.parse(sentByNameRun.stdout) as {
        ok: boolean;
        data: { chat_id: string; chat_name: string; messageId: string; messageType: string };
      };
      assert.equal(sentByName.ok, true);
      assert.equal(sentByName.data.chat_id, "7000000000000000001");
      assert.equal(sentByName.data.chat_name, "项目工作群");
      assert.equal(sentByName.data.messageType, "post");
      assert.equal(sentPayloads.length, 1);
      assert.equal(sentPayloads[0]?.title, "周报测试");
      assert.equal(sentPayloads[0]?.cid, "cid-cli-send-01");

      // 3) pw send via --chat-id + --stdin + --post
      const sentByIdRun = await runCliAsync(
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--post", "--stdin", "--json"],
        { input: "来自 stdin 的帖子内容\n" },
      );
      assert.equal(sentByIdRun.code, 0, sentByIdRun.stderr || sentByIdRun.stdout);
      const sentById = JSON.parse(sentByIdRun.stdout) as { ok: boolean; data: { chat_id: string; messageType: string; cid: string } };
      assert.equal(sentById.ok, true);
      assert.equal(sentById.data.messageType, "post");
      assert.match(sentById.data.cid, /^pw-send-/);
      assert.equal(sentPayloads.length, 2);
      assert.equal(sentPayloads[1]?.post, true);

      // 4) Fail-closed guards: both --chat and --chat-id, missing target, non-exact --chat, duplicate --chat, truncated --chat, empty stdin
      assert.notEqual(
        (await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat-id", "1", "--chat", "项目工作群", "--text", "x"])).code,
        0,
      );
      assert.notEqual(
        (await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat", "项目", "--text", "x"])).code,
        0,
      );
      assert.notEqual(
        (await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--stdin"], { input: "   \n" })).code,
        0,
      );

      mockChats = [
        { chat_id: "101", name: "重名群", kind: "group", updated_at: 2000 },
        { chat_id: "102", name: "重名群", kind: "group", updated_at: 1000 },
      ];
      assert.notEqual(
        (await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat", "重名群", "--text", "x"])).code,
        0,
      );

      mockChats = [{ chat_id: "201", name: "唯一但截断", kind: "group", updated_at: 2000 }];
      mockTruncated = true;
      assert.notEqual(
        (await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat", "唯一但截断", "--text", "x"])).code,
        0,
      );

      // M4: Missing values on string flags & --text/--stdin conflict must fail closed
      for (const badArgs of [
        ["im", "+chat-list", "--config", cfgFile, "--page-size"],
        ["im", "+chat-list", "--config", cfgFile, "--page-size", ""],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--text", "hi", "--title"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--text", "hi", "--idempotency-key"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--text", "hi", "--stdin"],
      ]) {
        assert.notEqual((await runCliAsync(badArgs, { input: "from stdin" })).code, 0, `expected failure for ${badArgs.join(" ")}`);
      }
      assert.equal(sentPayloads.length, 2, "fail-closed CLI rejections must never invoke POST /v1/messages/send");

      // M3: pw chats fetches past client-denied top rows & prints truncation notice when filtered list is empty
      mockChats = [
        { chat_id: "301", name: "敏感群", kind: "group", updated_at: 3000 },
        { chat_id: "302", name: "正常群", kind: "group", updated_at: 2000 },
      ];
      mockTruncated = false;
      const page1Run = await runCliAsync(["im", "+chat-list", "--config", cfgFile, "--page-size", "1", "--json"]);
      assert.equal(page1Run.code, 0, page1Run.stderr || page1Run.stdout);
      const page1 = JSON.parse(page1Run.stdout) as { ok: boolean; data: { chats: Array<{ chat_id: string }>; truncated: boolean } };
      assert.equal(page1.data.chats.length, 1);
      assert.equal(page1.data.chats[0]?.chat_id, "302");
      assert.equal(page1.data.truncated, false);

      mockChats = [{ chat_id: "301", name: "敏感群", kind: "group", updated_at: 3000 }];
      mockTruncated = true;
      const emptyTruncRun = await runCliAsync(["im", "+chat-list", "--config", cfgFile]);
      assert.equal(emptyTruncRun.code, 0, emptyTruncRun.stderr);
      assert.match(emptyTruncRun.stdout, /已截断/);
      mockTruncated = false;

      // M4: Failed pw send surfaces auto-generated cid & structured error.code in both --json error envelope and human stderr
      nextSendError = { status: 409, code: "ambiguous_delivery", error: "结果不明确", permanent: true };
      const errJsonRun = await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--text", "hi", "--json"]);
      assert.notEqual(errJsonRun.code, 0);
      const errJson = JSON.parse(errJsonRun.stdout) as { ok: boolean; error: { code?: string; message: string; cid?: string; chat_id?: string } };
      assert.equal(errJson.ok, false);
      assert.equal(errJson.error.code, "ambiguous_delivery");
      assert.match(errJson.error.cid ?? "", /^pw-send-/);
      assert.equal(errJson.error.chat_id, "7000000000000000001");

      nextSendError = { status: 502, code: "readback_failed", error: "回读超时", permanent: false };
      const errHumanRun = await runCliAsync(["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000001", "--text", "hi"]);
      assert.notEqual(errHumanRun.code, 0);
      assert.match(errHumanRun.stderr, /\[readback_failed\]/);
      assert.match(errHumanRun.stderr, /（cid: pw-send-/);

      // 5) Bridge echo suppression (including M1 cross-process sentByGateway Markdown echo), M2 readback_needs_login recovery, & owner_id check
      const kv = new MemoryKvStore();
      kv.set("pw.msg_started.old-cid", "123");
      unbindPersonalWebAccount(kv);
      assert.equal(kv.get("pw.msg_started.old-cid"), undefined);

      let sendRepliesOn = true;
      const triggered: string[] = [];
      const bridge = new PersonalWebBridge(
        {
          kv,
          getConfig: () => ({
            dataDir,
            timezone: "Asia/Shanghai",
            deliveryEnabled: true,
            gateway: {
              enabled: true,
              gateway_socket: "",
              gateway_url: `http://127.0.0.1:${port}`,
              read_token_env: "FEISHU_GW_READ_TOKEN",
              reply_token_env: "FEISHU_GW_REPLY_TOKEN",
              agent_trigger: true,
              send_replies: sendRepliesOn,
              deny_chats: [],
            },
          }),
        },
        {
          onNeedsLogin: () => undefined,
          onAgentTrigger: (t) => triggered.push(t.message_id),
        },
      );
      const prevRead = process.env.FEISHU_GW_READ_TOKEN;
      const prevReply = process.env.FEISHU_GW_REPLY_TOKEN;
      process.env.FEISHU_GW_READ_TOKEN = "read-tok-1234567890";
      process.env.FEISHU_GW_REPLY_TOKEN = "reply-tok-1234567890";
      try {
        // Low #1: listChats verifies workspace owner binding
        kv.set("pw.bound_owner_id", "owner-other");
        await assert.rejects(() => bridge.listChats(), /已绑定个人 Web 账号 owner-other/);
        kv.set("pw.bound_owner_id", mockOwnerId);

        // M1: Cross-process / in-flight Markdown echo marked sentByGateway=true does NOT self-trigger agent
        await bridge.handleGatewayEvent({
          seq: 1,
          kind: "message",
          chat_id: "7000000000000000001",
          message_id: "msg-cross-proc-1",
          created_at: Date.now(),
          message: {
            id: "msg-cross-proc-1",
            conversationId: "7000000000000000001",
            conversationKind: "group",
            chatName: "项目工作群",
            chatNameResolved: true,
            actorId: "u_1",
            ownerId: "u_1",
            ownerName: "Owner",
            senderType: GATEWAY_USER_SENDER_TYPE,
            text: "/do 跨进程 Markdown 回流测试",
            mentions: [],
            resources: [],
            position: 1,
            createdAtMs: Date.now(),
            rootId: "",
            parentId: "",
            threadId: "msg-cross-proc-1",
            sentByGateway: true,
          },
        });
        assert.equal(triggered.length, 0, "sentByGateway=true echo must not self-trigger agent");

        // M2: Post-creation readback_needs_login preserves pw.msg_started.<cid> so readback_only recovery succeeds with send_replies=false
        nextSendError = { status: 503, code: "readback_needs_login", error: "回读鉴权失效", permanent: true };
        await assert.rejects(
          () =>
            bridge.sendVerifiedMessage({
              chat_id: "7000000000000000001",
              text: "恢复测试",
              cid: "cid-recover-rb-login",
            }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "readback_needs_login",
        );
        assert.ok(kv.get("pw.msg_started.cid-recover-rb-login"), "readback_needs_login must preserve started marker for readback_only recovery");

        // PermanentGatewayReplyError preserves ambiguous_delivery & reply_disabled codes
        nextSendError = { status: 409, code: "ambiguous_delivery", error: "个人 Web 发送结果不明确", permanent: true };
        await assert.rejects(
          () =>
            bridge.sendVerifiedMessage({
              chat_id: "7000000000000000001",
              text: "歧义测试",
              cid: "cid-ambig-code-check",
            }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "ambiguous_delivery",
        );
        sendRepliesOn = false;
        await assert.rejects(
          () =>
            bridge.sendVerifiedMessage({
              chat_id: "7000000000000000001",
              text: "关闭回复测试",
              cid: "cid-disabled-code-check",
            }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "reply_disabled",
        );
        sendRepliesOn = true;

        sendRepliesOn = false;
        const recovered = await bridge.sendVerifiedMessage({
          chat_id: "7000000000000000001",
          text: "恢复测试",
          cid: "cid-recover-rb-login",
        });
        assert.equal(recovered.verified, true);
        assert.equal(sentPayloads[sentPayloads.length - 1]?.readback_only, true);
        assert.equal(kv.get("pw.msg_started.cid-recover-rb-login"), undefined);
        sendRepliesOn = true;

        const res = await bridge.sendVerifiedMessage({
          chat_id: "7000000000000000001",
          title: "/do 自触发防护测试",
          text: "正文",
          cid: "cid-echo-guard-01",
        });
        await bridge.handleGatewayEvent({
          seq: 2,
          kind: "message",
          chat_id: "7000000000000000001",
          message_id: res.messageId,
          created_at: Date.now(),
          message: {
            id: res.messageId,
            conversationId: "7000000000000000001",
            conversationKind: "group",
            chatName: "项目工作群",
            chatNameResolved: true,
            actorId: "u_1",
            ownerId: "u_1",
            ownerName: "Owner",
            senderType: GATEWAY_USER_SENDER_TYPE,
            text: "/do 自触发防护测试\n正文",
            mentions: [],
            resources: [],
            position: 2,
            createdAtMs: Date.now(),
            rootId: "",
            parentId: "",
            threadId: res.threadId,
          },
        });
        assert.equal(triggered.length, 0, "messages sent via sendVerifiedMessage must not self-trigger agent");
      } finally {
        if (prevRead === undefined) delete process.env.FEISHU_GW_READ_TOKEN;
        else process.env.FEISHU_GW_READ_TOKEN = prevRead;
        if (prevReply === undefined) delete process.env.FEISHU_GW_REPLY_TOKEN;
        else process.env.FEISHU_GW_REPLY_TOKEN = prevReply;
      }
    } finally {
      await new Promise<void>((r) => srv.close(() => r()));
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("supports enriched im commands (plain/markdown/@file/mentions/image/file/reply modes/react/chat/messages/media/delivery/dry-run)", async () => {
    const tmp = makeTmp("feishu-pw-rich-");
    const TINY_PNG = Buffer.from(
      "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000a49444154789c63000100000500010d0a2db40000000049454e44ae426082",
      "hex",
    );
    const pngSha = crypto.createHash("sha256").update(TINY_PNG).digest("hex");

    const sentMessages: Array<Record<string, unknown>> = [];
    const sentReplies: Array<Record<string, unknown>> = [];
    const sentMedia: Array<Record<string, unknown>> = [];
    const sentReactions: Array<{ method: string; body: Record<string, unknown> }> = [];
    let downloadCorruptSha = false;
    let nextMediaError: { status: number; code: string; error: string; permanent?: boolean } | undefined;

    const chatsById = new Map<string, { id: string; name: string; kind: number; conversation_kind: "dm" | "group" | ""; mode: number; writable: boolean; self_chat: boolean }>([
      ["7000000000000000001", { id: "7000000000000000001", name: "项目工作群", kind: 2, conversation_kind: "group", mode: 2, writable: true, self_chat: false }],
      ["7000000000000000002", { id: "7000000000000000002", name: "普通研发群", kind: 2, conversation_kind: "group", mode: 1, writable: true, self_chat: false }],
      ["7000000000000000003", { id: "7000000000000000003", name: "敏感群", kind: 2, conversation_kind: "group", mode: 1, writable: true, self_chat: false }],
      ["7000000000000000004", { id: "7000000000000000004", name: "", kind: 1, conversation_kind: "dm", mode: 0, writable: true, self_chat: true }],
      ["7000000000000000005", { id: "7000000000000000005", name: "", kind: 2, conversation_kind: "group", mode: 1, writable: true, self_chat: false }],
      ["7000000000000000006", { id: "7000000000000000006", name: "敏感群", kind: 2, conversation_kind: "group", mode: 1, writable: true, self_chat: false }],
    ]);

    const getChatCalls: string[] = [];
    const srv = http.createServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const auth = String(req.headers.authorization ?? "");
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
      const bodyText = Buffer.concat(chunks).toString("utf8");

      const requireScope = (scope: "read" | "reply"): boolean => {
        const want = scope === "read" ? "Bearer read-tok-1234567890" : "Bearer reply-tok-1234567890";
        if (auth !== want) {
          res.writeHead(403, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: "insufficient_scope", error: `need ${scope}_token`, permanent: true }));
          return false;
        }
        return true;
      };

      if (req.method === "GET" && u.pathname === "/v1/status") {
        if (!requireScope("read")) return;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            state: "listening",
            logged_in: true,
            credential_status: "ok",
            owner_id: "owner-10001",
            owner_name: "Owner",
            since: 1700000000000,
            last_message_at: 1700000000000,
            last_error: "",
            allow_reply: true,
            min_seq: 1,
            latest_seq: 5,
            cached_events: 5,
            protocol_version: 1,
            min_client_protocol: 1,
          }),
        );
        return;
      }

      if (req.method === "GET" && u.pathname === "/v1/chats") {
        if (!requireScope("read")) return;
        const q = (u.searchParams.get("query") ?? "").trim().toLowerCase();
        const all = [...chatsById.values()].map((c) => ({
          chat_id: c.id,
          name: c.name,
          kind: c.conversation_kind,
          updated_at: 2000,
        }));
        const matched = q ? all.filter((c) => c.name.toLowerCase().includes(q) || c.chat_id === q) : all;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ chats: matched, truncated: false, owner_id: "owner-10001" }));
        return;
      }

      if (req.method === "GET" && u.pathname.startsWith("/v1/chats/")) {
        if (!requireScope("read")) return;
        const cid = decodeURIComponent(u.pathname.slice("/v1/chats/".length));
        getChatCalls.push(cid);
        const meta = chatsById.get(cid);
        if (!meta) {
          res.writeHead(404, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: "not_found", error: "chat not found", permanent: true }));
          return;
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            ...meta,
            role: 1,
            owner_id: "owner-10001",
            member_count: meta.self_chat ? 1 : 8,
            last_message_id: "msg-last-99",
            last_visible_message_id: "msg-last-99",
          }),
        );
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/messages/list") {
        if (!requireScope("read")) return;
        const body = JSON.parse(bodyText) as { chat_id: string; limit?: number; cursor?: string };
        const meta = chatsById.get(body.chat_id);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            chat_id: body.chat_id,
            chat_name: meta?.name ?? "",
            owner_id: "owner-10001",
            owner_name: "Owner",
            messages: [
              {
                id: "msg-hist-1",
                conversationId: body.chat_id,
                conversationKind: meta?.conversation_kind ?? "group",
                chatName: meta?.name ?? "",
                chatNameResolved: true,
                actorId: "7001",
                senderType: 1,
                text: "请看附图",
                rootId: "",
                parentId: "",
                threadId: "msg-hist-1",
                position: 10,
                createdAtMs: 1700000000000,
                mentions: [],
                resources: [{ kind: "image", key: "img_v3_key_1", name: "shot.png" }],
                ownerId: "owner-10001",
                ownerName: "Owner",
              },
            ],
            coverage: "recent_messages",
            truncated: true,
            next_cursor: "cur_page_2",
            snapshot: false,
          }),
        );
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/threads/messages/list") {
        if (!requireScope("read")) return;
        const body = JSON.parse(bodyText) as { chat_id: string; thread_id: string };
        const meta = chatsById.get(body.chat_id);
        if (body.thread_id === "dm-root-peer") {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(
            JSON.stringify({
              chat_id: body.chat_id,
              chat_name: "",
              owner_id: "owner-10001",
              owner_name: "Owner",
              thread_id: "dm-root-peer",
              root: {
                id: "dm-peer-root",
                conversationId: body.chat_id,
                conversationKind: "",
                chatName: "",
                chatNameResolved: true,
                actorId: "7001",
                senderType: 1,
                text: "来自被排除对端的根消息（缺 chatType）",
                rootId: "",
                parentId: "",
                threadId: "dm-root-peer",
                position: 1,
                createdAtMs: 1700000000000,
                mentions: [],
                resources: [],
                ownerId: "owner-10001",
                ownerName: "Owner",
              },
              reply_count: 1,
              order: "asc",
              messages: [
                {
                  id: "dm-owner-only-reply",
                  conversationId: body.chat_id,
                  conversationKind: "dm",
                  chatName: "",
                  chatNameResolved: true,
                  actorId: "owner-10001",
                  senderType: 1,
                  text: "仅本人回复",
                  rootId: "dm-peer-root",
                  parentId: "dm-peer-root",
                  threadId: "dm-root-peer",
                  position: -3,
                  threadPosition: 0,
                  createdAtMs: 1700000001000,
                  mentions: [],
                  resources: [],
                  ownerId: "owner-10001",
                  ownerName: "Owner",
                },
              ],
              coverage: "thread_messages",
              truncated: false,
              next_cursor: "",
            }),
          );
          return;
        }
        if (body.thread_id === "dm-mixed") {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(
            JSON.stringify({
              chat_id: body.chat_id,
              chat_name: "普通私聊名",
              owner_id: "owner-10001",
              owner_name: "Owner",
              thread_id: "dm-mixed",
              root: {
                id: "dm-root",
                conversationId: body.chat_id,
                conversationKind: "",
                chatName: "普通私聊名",
                chatNameResolved: true,
                actorId: "owner-10001",
                senderType: 1,
                text: "",
                rootId: "",
                parentId: "",
                threadId: "dm-mixed",
                position: 1,
                createdAtMs: 1700000000000,
                mentions: [],
                resources: [],
                ownerId: "owner-10001",
                ownerName: "Owner",
              },
              reply_count: 2,
              order: "asc",
              messages: [
                {
                  id: "dm-peer-msg",
                  conversationId: body.chat_id,
                  conversationKind: "dm",
                  chatName: "普通私聊名",
                  chatNameResolved: true,
                  actorId: "7001",
                  senderType: 1,
                  text: "来自被排除私聊对端的回复",
                  rootId: "dm-root",
                  parentId: "dm-root",
                  threadId: "dm-mixed",
                  position: -3,
                  threadPosition: 1,
                  createdAtMs: 1700000001000,
                  mentions: [],
                  resources: [],
                  ownerId: "owner-10001",
                  ownerName: "Owner",
                },
                {
                  id: "dm-owner-msg",
                  conversationId: body.chat_id,
                  conversationKind: "dm",
                  chatName: "普通私聊名",
                  chatNameResolved: true,
                  actorId: "owner-10001",
                  senderType: 1,
                  text: "本人回复",
                  rootId: "dm-root",
                  parentId: "dm-root",
                  threadId: "dm-mixed",
                  position: -3,
                  threadPosition: 2,
                  createdAtMs: 1700000002000,
                  mentions: [],
                  resources: [],
                  ownerId: "owner-10001",
                  ownerName: "Owner",
                },
              ],
              coverage: "thread_messages",
              truncated: false,
              next_cursor: "",
            }),
          );
          return;
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            chat_id: body.chat_id,
            chat_name: meta?.name ?? "",
            owner_id: "owner-10001",
            owner_name: "Owner",
            thread_id: body.thread_id,
            root: null,
            reply_count: 0,
            order: "asc",
            messages: [],
            coverage: "empty_thread",
            truncated: false,
            next_cursor: "",
          }),
        );
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/messages/send") {
        if (!requireScope("reply")) return;
        const payload = JSON.parse(bodyText) as Record<string, unknown>;
        sentMessages.push(payload);
        const isPost = Boolean(payload.post || payload.title);
        const mid = `msg-sent-${sentMessages.length}`;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            ok: true,
            result: { messageId: mid, rootId: "", parentId: "", threadId: isPost ? mid : "", messageType: isPost ? "post" : "text", verified: true },
          }),
        );
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/replies") {
        if (!requireScope("reply")) return;
        const payload = JSON.parse(bodyText) as Record<string, unknown>;
        sentReplies.push(payload);
        const rid = `reply-sent-${sentReplies.length}`;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            ok: true,
            result: {
              replyId: rid,
              rootId: String(payload.root_id || payload.message_id),
              parentId: String(payload.message_id),
              threadId: payload.in_thread === false ? "" : `th-${String(payload.message_id)}`,
              verified: true,
            },
          }),
        );
        return;
      }

      if (req.method === "POST" && u.pathname === "/v1/media/send") {
        if (!requireScope("reply")) return;
        const payload = JSON.parse(bodyText) as Record<string, unknown>;
        sentMedia.push(payload);
        if (nextMediaError) {
          const err = nextMediaError;
          nextMediaError = undefined;
          res.writeHead(err.status, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, code: err.code, error: err.error, permanent: err.permanent ?? false }));
          return;
        }
        const rawBuf = Buffer.from(String(payload.data_base64 ?? ""), "base64");
        const mid = `media-sent-${sentMedia.length}`;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            ok: true,
            result: {
              messageId: mid,
              rootId: String(payload.root_id || payload.reply_to || ""),
              parentId: String(payload.reply_to || ""),
              threadId: payload.reply_to && payload.in_thread !== false ? `th-${String(payload.reply_to)}` : "",
              resourceKey: `res_key_${sentMedia.length}`,
              mediaKind: payload.media_kind,
              size: rawBuf.length,
              sha256: crypto.createHash("sha256").update(rawBuf).digest("hex"),
              verified: true,
            },
          }),
        );
        return;
      }

      if ((req.method === "POST" || req.method === "DELETE") && u.pathname === "/v1/reactions") {
        if (!requireScope("reply")) return;
        const payload = JSON.parse(bodyText) as Record<string, unknown>;
        sentReactions.push({ method: req.method, body: payload });
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, result: { count: req.method === "POST" ? 1 : 0 } }));
        return;
      }

      if (req.method === "GET" && u.pathname.startsWith("/v1/media/")) {
        if (!requireScope("read")) return;
        const segs = u.pathname.slice("/v1/media/".length).split("/");
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            chat_id: decodeURIComponent(segs[0] ?? ""),
            message_id: decodeURIComponent(segs[1] ?? ""),
            kind: "image",
            name: "shot.png",
            mime: "image/png",
            size: TINY_PNG.length,
            sha256: downloadCorruptSha ? "0".repeat(64) : pngSha,
            quality: "original",
            data_base64: TINY_PNG.toString("base64"),
          }),
        );
        return;
      }

      if (req.method === "GET" && u.pathname.startsWith("/v1/deliveries/")) {
        if (!requireScope("read")) return;
        const cid = decodeURIComponent(u.pathname.slice("/v1/deliveries/".length));
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            cid,
            status: "verified",
            reply_id: "msg-deliv-1",
            chat_id:
              cid === "cid-denied-deliv"
                ? "7000000000000000003"
                : cid === "cid-renamed-deliv"
                  ? "7000000000000000006"
                  : "7000000000000000002",
            root_id: "",
            parent_id: "",
            threaded: false,
            thread_id: "",
            text_hash: "a".repeat(64),
            message_type: "text",
            updated_at: 1700000000000,
          }),
        );
        return;
      }

      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: false, code: "not_found", error: "not found", permanent: true }));
    });
    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as { port: number }).port;

    const cfgFile = path.join(tmp, "feishu.yaml");
    const dataDir = path.join(tmp, "data");
    fs.mkdirSync(dataDir, { recursive: true });
    fs.writeFileSync(
      cfgFile,
      [
        `data_dir: ${dataDir}`,
        "gateway:",
        "  enabled: true",
        '  gateway_socket: ""',
        `  gateway_url: http://127.0.0.1:${port}`,
        "  send_replies: true",
        "  deny_chats:",
        '    - "敏感群"',
        "",
      ].join("\n"),
      { mode: 0o600 },
    );

    const mdFile = path.join(tmp, "report.md");
    fs.writeFileSync(mdFile, "## 周报\n- 完成了 **CLI 增强**", "utf8");
    const imgFile = path.join(tmp, "shot.png");
    fs.writeFileSync(imgFile, TINY_PNG);
    const txtFile = path.join(tmp, "notes.txt");
    fs.writeFileSync(txtFile, "hello attachment\n", "utf8");
    const fakeImgFile = path.join(tmp, "fake.png");
    fs.writeFileSync(fakeImgFile, "not a png", "utf8");

    const cliEnv = {
      ...process.env,
      HOME: tmp,
      FEISHU_GW_READ_TOKEN: "read-tok-1234567890",
      FEISHU_GW_REPLY_TOKEN: "reply-tok-1234567890",
    };
    const runCli = (args: string[], opts: { input?: string } = {}): Promise<{ code: number; stdout: string; stderr: string }> =>
      new Promise((resolve, reject) => {
        const child = spawn(BIN, args, { env: cliEnv, stdio: ["pipe", "pipe", "pipe"] });
        const out: Buffer[] = [];
        const err: Buffer[] = [];
        child.stdout.on("data", (c: Buffer) => out.push(c));
        child.stderr.on("data", (c: Buffer) => err.push(c));
        child.on("error", reject);
        child.on("close", (code) =>
          resolve({ code: code ?? 1, stdout: Buffer.concat(out).toString("utf8"), stderr: Buffer.concat(err).toString("utf8") }),
        );
        if (opts.input !== undefined) child.stdin.write(opts.input);
        child.stdin.end();
      });

    try {
      // 0) pw status --json must NEVER leak plaintext readToken / replyToken to stdout
      const statusRun = await runCli(["status", "--config", cfgFile, "--json"]);
      assert.equal(statusRun.code, 0, statusRun.stderr || statusRun.stdout);
      assert.doesNotMatch(statusRun.stdout, /read-tok-1234567890/);
      assert.doesNotMatch(statusRun.stdout, /reply-tok-1234567890/);
      const statusData = JSON.parse(statusRun.stdout) as {
        ok: boolean;
        data: { personalWeb: { status: string }; resolved?: { hasReadToken?: boolean; hasReplyToken?: boolean; readToken?: unknown; replyToken?: unknown } };
      };
      assert.equal(statusData.ok, true);
      assert.equal(statusData.data.personalWeb.status, "ok");
      assert.equal(statusData.data.resolved?.hasReadToken, true);
      assert.equal(statusData.data.resolved?.hasReplyToken, true);
      assert.equal(statusData.data.resolved?.readToken, undefined);
      assert.equal(statusData.data.resolved?.replyToken, undefined);

      // 1) pw send: --text (plain + \@ literal escape), --markdown @file + repeatable --mention, --markdown -
      const plainRun = await runCli([
        "im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "\\@literal **raw**", "--json",
      ]);
      assert.equal(plainRun.code, 0, plainRun.stderr || plainRun.stdout);
      assert.equal(sentMessages[0]?.format, "plain");
      assert.equal(sentMessages[0]?.text, "@literal **raw**");

      const mdFileRun = await runCli([
        "im", "+messages-send", "--config", cfgFile, "--chat", "项目工作群",
        "--markdown", `@${mdFile}`, "--title", "本周同步",
        "--mention", "7001:张三", "--mention", "7002:@李四", "--json",
      ]);
      assert.equal(mdFileRun.code, 0, mdFileRun.stderr || mdFileRun.stdout);
      assert.equal(sentMessages[1]?.format, "markdown");
      assert.equal(sentMessages[1]?.title, "本周同步");
      assert.equal(sentMessages[1]?.text, "## 周报\n- 完成了 **CLI 增强**");
      assert.deepEqual(sentMessages[1]?.mentions, [
        { id: "7001", name: "张三" },
        { id: "7002", name: "李四" },
      ]);

      const mdStdinRun = await runCli(
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--markdown", "-", "--json"],
        { input: "**来自stdin**" },
      );
      assert.equal(mdStdinRun.code, 0, mdStdinRun.stderr || mdStdinRun.stdout);
      assert.equal(sentMessages[2]?.format, "markdown");
      assert.equal(sentMessages[2]?.text, "**来自stdin**");

      // 2) pw send: --image and --file with --name override
      const imgRun = await runCli([
        "im", "+messages-send", "--config", cfgFile, "--chat", "普通研发群", "--image", imgFile, "--json",
      ]);
      assert.equal(imgRun.code, 0, imgRun.stderr || imgRun.stdout);
      assert.equal(sentMedia[0]?.media_kind, "image");
      assert.equal(sentMedia[0]?.name, "shot.png");
      assert.equal(sentMedia[0]?.data_base64, TINY_PNG.toString("base64"));

      const fileRun = await runCli([
        "im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--file", txtFile, "--name", "report.txt", "--json",
      ]);
      assert.equal(fileRun.code, 0, fileRun.stderr || fileRun.stdout);
      assert.equal(sentMedia[1]?.media_kind, "file");
      assert.equal(sentMedia[1]?.name, "report.txt");

      // 3) pw reply: --chat + --quote + --markdown + --mention; --reply-in-thread + --image
      const replyQuoteRun = await runCli([
        "im", "+messages-reply", "--config", cfgFile, "--chat", "普通研发群", "--message-id", "msg-hist-1",
        "--quote", "--markdown", "**收到**", "--mention", "7001:张三", "--json",
      ]);
      assert.equal(replyQuoteRun.code, 0, replyQuoteRun.stderr || replyQuoteRun.stdout);
      assert.equal(sentReplies[0]?.in_thread, false);
      assert.equal(sentReplies[0]?.format, "markdown");
      assert.deepEqual(sentReplies[0]?.mentions, [{ id: "7001", name: "张三" }]);

      const replyImgRun = await runCli([
        "im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1",
        "--reply-in-thread", "--image", imgFile, "--json",
      ]);
      assert.equal(replyImgRun.code, 0, replyImgRun.stderr || replyImgRun.stdout);
      assert.equal(sentMedia[2]?.reply_to, "msg-hist-1");
      assert.equal(sentMedia[2]?.in_thread, true);
      assert.equal(sentMedia[2]?.media_kind, "image");

      // 4) pw react add & delete
      const reactAdd = await runCli([
        "im", "+reactions-add", "--config", cfgFile, "--chat", "普通研发群", "--message-id", "msg-hist-1", "--emoji", "THUMBSUP", "--json",
      ]);
      assert.equal(reactAdd.code, 0, reactAdd.stderr || reactAdd.stdout);
      const reactDel = await runCli([
        "im", "+reactions-delete", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--emoji", "THUMBSUP", "--json",
      ]);
      assert.equal(reactDel.code, 0, reactDel.stderr || reactDel.stdout);
      assert.equal(sentReactions.length, 2);
      assert.equal(sentReactions[0]?.method, "POST");
      assert.equal(sentReactions[1]?.method, "DELETE");

      // 5) --dry-run on send, reply, react performs ZERO write requests
      const countsBeforeDry = [sentMessages.length, sentReplies.length, sentMedia.length, sentReactions.length];
      for (const dryArgs of [
        ["im", "+messages-send", "--config", cfgFile, "--chat", "普通研发群", "--image", imgFile, "--dry-run", "--json"],
        ["im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--quote", "--text", "ok", "--dry-run", "--json"],
        ["im", "+reactions-add", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--emoji", "OK", "--dry-run", "--json"],
      ]) {
        const dr = await runCli(dryArgs);
        assert.equal(dr.code, 0, dr.stderr || dr.stdout);
        const parsed = JSON.parse(dr.stdout) as { ok: boolean; data: { dry_run: boolean } };
        assert.equal(parsed.ok, true);
        assert.equal(parsed.data.dry_run, true);
      }
      assert.deepEqual([sentMessages.length, sentReplies.length, sentMedia.length, sentReactions.length], countsBeforeDry);

      // 6) pw chat get, pw messages, pw delivery, pw media download (+ deny_chats + overwrite/symlink/sha256 guards)
      const chatGet = await runCli(["im", "+chat-get", "--config", cfgFile, "--chat", "项目工作群", "--json"]);
      assert.equal(chatGet.code, 0, chatGet.stderr || chatGet.stdout);
      assert.equal((JSON.parse(chatGet.stdout) as { data: { mode: number } }).data.mode, 2);

      // Client deny_chats blocks +chat-get / +chat-messages-list / +delivery-get / +messages-resources-download on 敏感群
      assert.notEqual((await runCli(["im", "+chat-get", "--config", cfgFile, "--chat-id", "7000000000000000003"])).code, 0);
      assert.notEqual((await runCli(["im", "+chat-messages-list", "--config", cfgFile, "--chat-id", "7000000000000000003"])).code, 0);
      assert.notEqual((await runCli(["im", "+delivery-get", "--config", cfgFile, "--idempotency-key", "cid-denied-deliv"])).code, 0);

      const msgsRun = await runCli(["im", "+chat-messages-list", "--config", cfgFile, "--chat-id", "7000000000000000002", "--page-size", "5"]);
      assert.equal(msgsRun.code, 0, msgsRun.stderr || msgsRun.stdout);
      assert.match(msgsRun.stdout, /msg-hist-1/);
      assert.match(msgsRun.stdout, /img_v3_key_1/);
      assert.match(msgsRun.stdout, /--page-token cur_page_2/);

      const delivRun = await runCli(["im", "+delivery-get", "--config", cfgFile, "--idempotency-key", "cid-ok-deliv-01", "--json"]);
      assert.equal(delivRun.code, 0, delivRun.stderr || delivRun.stdout);
      assert.equal((JSON.parse(delivRun.stdout) as { data: { status: string } }).data.status, "verified");
      assert.notEqual((await runCli(["im", "+delivery-get", "--config", cfgFile, "cid-ok-deliv-01", "--idempotency-key", "cid-ok-deliv-02"])).code, 0);

      // pw media download: unnamed DM passes fail-closed check, saves verified bytes, blocks overwrite unless --force, rejects symlink & bad sha256
      const dlOut = path.join(tmp, "dl", "shot.png");
      const dlRun = await runCli([
        "im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000004", "--message-id", "msg-hist-1",
        "--file-key", "img_v3_key_1", "--output", dlOut, "--json",
      ]);
      assert.equal(dlRun.code, 0, dlRun.stderr || dlRun.stdout);
      assert.deepEqual(fs.readFileSync(dlOut), TINY_PNG);
      assert.notEqual(
        (await runCli(["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", dlOut])).code,
        0,
        "must refuse overwriting existing file without --force",
      );
      const dlForce = await runCli([
        "im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", dlOut, "--force",
      ]);
      assert.equal(dlForce.code, 0, dlForce.stderr || dlForce.stdout);
      const dlLink = path.join(tmp, "dl-link.png");
      fs.symlinkSync(dlOut, dlLink);
      assert.notEqual(
        (await runCli(["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", dlLink, "--force"])).code,
        0,
        "must refuse writing through symlink even with --force",
      );
      downloadCorruptSha = true;
      assert.notEqual(
        (await runCli(["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", path.join(tmp, "bad-sha.png")])).code,
        0,
        "must reject SHA-256 mismatch before writing",
      );
      downloadCorruptSha = false;
      assert.notEqual(
        (await runCli(["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000003", "--message-id", "msg-hist-1", "--output", path.join(tmp, "denied.png")])).code,
        0,
        "must fail closed on denied chat for media download",
      );

      // H2: +chat-messages-list succeeds on unnamed DM (7000000000000000004), fails closed on unnamed group (7000000000000000005)
      const dmMsgsRun = await runCli(["im", "+chat-messages-list", "--config", cfgFile, "--chat-id", "7000000000000000004", "--json"]);
      assert.equal(dmMsgsRun.code, 0, dmMsgsRun.stderr || dmMsgsRun.stdout);
      assert.notEqual(
        (await runCli(["im", "+chat-messages-list", "--config", cfgFile, "--chat-id", "7000000000000000005"])).code,
        0,
        "unnamed group must fail closed when name-based deny_chats exists",
      );

      // M3: --force must refuse overwriting non-regular special files (e.g. Unix domain socket)
      const sockPath = path.join(tmp, "dummy.sock");
      const sockSrv = net.createServer();
      await new Promise<void>((r) => sockSrv.listen(sockPath, r));
      try {
        assert.notEqual(
          (await runCli(["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", sockPath, "--force"])).code,
          0,
          "must refuse overwriting Unix domain socket even with --force",
        );
        assert.equal(fs.lstatSync(sockPath).isSocket(), true);
      } finally {
        await new Promise<void>((r) => sockSrv.close(() => r()));
      }

      // 7) Fail-closed mutual exclusion, option allowlist, boolean =false, & extra positional matrix (must make ZERO write requests)
      const countsBeforeBad = [sentMessages.length, sentReplies.length, sentMedia.length, sentReactions.length];
      for (const badArgs of [
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "a", "--markdown", "b"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--image", imgFile, "--title", "t"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--image", imgFile, "--mention", "7001:张三"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "hi", "--name", "x.txt"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--image", fakeImgFile],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "@nonexistent-file.md"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "hi", "--mention", "badformat"],
        // H1 regressions: unknown/typo flags, boolean =false inversion, cross-command flags, extra positionals
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "test", "--dryrun"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "test", "--post=false"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "test", "--dry-run=false"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "test", "--mentions", "7001:张三"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--quote", "--text", "test"],
        ["im", "+messages-send", "--config", cfgFile, "--chat-id", "7000000000000000002", "--text", "hello", "world"],
        ["im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--text", "hi", "--dryrun"],
        ["im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--text", "hi", "--quote=false"],
        ["im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--text", "hi", "--quote", "--reply-in-thread"],
        ["im", "+messages-reply", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--text", "hi", "--title", "no"],
        ["im", "+reactions-add", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--emoji", "OK", "--dryrun"],
        ["im", "+reactions-add", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-1", "--emoji", "bad emoji!"],
        ["im", "+messages-resources-download", "--config", cfgFile, "--chat-id", "7000000000000000002", "--message-id", "msg-hist-1", "--output", dlOut, "--force=false"],
        ["im", "+delivery-get", "--config", cfgFile, "cid-ok-deliv-01", "extra-pos"],
      ]) {
        assert.notEqual((await runCli(badArgs)).code, 0, `expected failure for ${badArgs.join(" ")}`);
      }
      assert.deepEqual([sentMessages.length, sentReplies.length, sentMedia.length, sentReactions.length], countsBeforeBad);

      // 8) Bridge sendVerifiedMedia readback_only recovery, M1 stale-alias rename guard, H2 DM peer alias guard, & unbind clearing pw.media_started.*
      const kv = new MemoryKvStore();
      kv.set("pw.media_started.old-media-cid", "123");
      unbindPersonalWebAccount(kv);
      assert.equal(kv.get("pw.media_started.old-media-cid"), undefined);

      let sendRepliesOn = true;
      let bridgeDeny: string[] = [];
      const bridge = new PersonalWebBridge(
        {
          kv,
          getConfig: () => ({
            dataDir,
            timezone: "Asia/Shanghai",
            deliveryEnabled: true,
            gateway: {
              enabled: true,
              gateway_socket: "",
              gateway_url: `http://127.0.0.1:${port}`,
              read_token_env: "FEISHU_GW_READ_TOKEN",
              reply_token_env: "FEISHU_GW_REPLY_TOKEN",
              agent_trigger: false,
              send_replies: sendRepliesOn,
              deny_chats: bridgeDeny,
            },
          }),
        },
        { onNeedsLogin: () => undefined },
      );
      const prevRead = process.env.FEISHU_GW_READ_TOKEN;
      const prevReply = process.env.FEISHU_GW_REPLY_TOKEN;
      process.env.FEISHU_GW_READ_TOKEN = "read-tok-1234567890";
      process.env.FEISHU_GW_REPLY_TOKEN = "reply-tok-1234567890";
      try {
        // M1: Stale cached alias "旧正常群" must NOT bypass client deny_chats when live chat was renamed to "敏感群"
        bridgeDeny = ["敏感群"];
        kv.set("pw.alias.chat_name.7000000000000000006", "旧正常群");
        await assert.rejects(
          () => bridge.downloadMedia({ chat_id: "7000000000000000006", message_id: "msg-hist-1" }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );
        await assert.rejects(
          () => bridge.getDelivery("cid-renamed-deliv"),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );

        // H2: Unnamed DM peer whose actor alias matches deny_chats must still fail closed in listChatMessages
        kv.set("pw.alias.actor.7001", "敏感群");
        await assert.rejects(
          () => bridge.listChatMessages({ chat_id: "7000000000000000004" }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );
        // Mixed conversationKind DM thread (e.g. recalled root missing chatType) must STILL reject whole response on denied peer
        await assert.rejects(
          () => bridge.listThreadMessages({ chat_id: "7000000000000000004", thread_id: "dm-mixed" }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );
        // Denied peer on conversationKind="" root with only owner replies in a confirmed DM must NOT bypass deny_chats
        kv.delete("pw.alias.chat_name.7000000000000000004");
        await assert.rejects(
          () => bridge.listThreadMessages({ chat_id: "7000000000000000004", thread_id: "dm-root-peer" }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );
        kv.delete("pw.alias.actor.7001");
        // Empty DM thread with name-based deny_chats must be allowed once getChat confirms conversation_kind === "dm",
        // while an unnamed group must still fail closed with chat_denied
        kv.delete("pw.alias.chat_name.7000000000000000004");
        const getChatBeforeEmptyDm = getChatCalls.length;
        const emptyDmThread = await bridge.listThreadMessages({ chat_id: "7000000000000000004", thread_id: "dm-empty" });
        assert.deepEqual(emptyDmThread.messages, []);
        assert.equal(emptyDmThread.root, null);
        assert.ok(getChatCalls.slice(getChatBeforeEmptyDm).includes("7000000000000000004"), "空私聊核验须实际触发 getChat 确认 conversation_kind=dm");
        await assert.rejects(
          () => bridge.listThreadMessages({ chat_id: "7000000000000000005", thread_id: "dm-empty" }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "chat_denied",
        );
        bridgeDeny = [];

        nextMediaError = { status: 503, code: "readback_needs_login", error: "回读鉴权失效", permanent: true };
        await assert.rejects(
          () =>
            bridge.sendVerifiedMedia({
              chat_id: "7000000000000000002",
              media_kind: "image",
              name: "shot.png",
              data: TINY_PNG,
              cid: "cid-media-recover-01",
            }),
          (err: unknown) => err instanceof PermanentGatewayReplyError && err.code === "readback_needs_login",
        );
        assert.ok(kv.get("pw.media_started.cid-media-recover-01"));

        sendRepliesOn = false;
        const recovered = await bridge.sendVerifiedMedia({
          chat_id: "7000000000000000002",
          media_kind: "image",
          name: "shot.png",
          data: TINY_PNG,
          cid: "cid-media-recover-01",
        });
        assert.equal(recovered.verified, true);
        assert.equal(sentMedia[sentMedia.length - 1]?.readback_only, true);
        assert.equal(kv.get("pw.media_started.cid-media-recover-01"), undefined);
      } finally {
        if (prevRead === undefined) delete process.env.FEISHU_GW_READ_TOKEN;
        else process.env.FEISHU_GW_READ_TOKEN = prevRead;
        if (prevReply === undefined) delete process.env.FEISHU_GW_REPLY_TOKEN;
        else process.env.FEISHU_GW_REPLY_TOKEN = prevReply;
      }
    } finally {
      await new Promise<void>((r) => srv.close(() => r()));
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

