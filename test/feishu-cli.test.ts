/**
 * feishu-cli 统一入口：im +shortcut 翻译与选项改名、gateway 子命令、事件过滤，
 * 以及 lark-im 风格读取增强（时间窗 / 排序 / 自动翻页 / 发送者名 / --concise / --download-resources / +messages-mget）。
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { parseTimeFlag } from "../src/client/im-read.ts";
import { hoistGlobalFlags, IM_SHORTCUTS, renameFlags, translateClientArgv } from "../src/main.ts";

const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const BIN = path.join(PKG_ROOT, "bin", "feishu-cli");
const TINY_PNG = Buffer.from(
  "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000a49444154789c63000100000500010d0a2db40000000049454e44ae426082",
  "hex",
);

describe("feishu-cli 命令翻译", () => {
  it("把 im +shortcut 翻译为客户端子命令，选项名原样透传（仅 --reaction-type 归一为 --emoji）", () => {
    assert.deepEqual(translateClientArgv(["im", "+messages-send", "--chat-id", "1", "--text", "hi", "--idempotency-key=abcdefgh1"]), {
      argv: ["send", "--chat-id", "1", "--text", "hi", "--idempotency-key=abcdefgh1"],
    });
    assert.deepEqual(translateClientArgv(["im", "+chat-messages-list", "--chat-id", "1", "--page-size", "5", "--page-token", "t"]), {
      argv: ["history", "--chat-id", "1", "--page-size", "5", "--page-token", "t"],
    });
    assert.deepEqual(translateClientArgv(["im", "+messages-resources-download", "--message-id", "m", "--file-key", "k", "--output", "o"]), {
      argv: ["media", "download", "--message-id", "m", "--file-key", "k", "--output", "o"],
    });
    assert.deepEqual(translateClientArgv(["im", "+reactions-add", "--message-id", "m", "--reaction-type", "OK"]), {
      argv: ["react", "add", "--message-id", "m", "--emoji", "OK"],
    });
    assert.deepEqual(translateClientArgv(["im", "+threads-messages-list", "--chat-id", "1", "--thread", "t", "--order", "desc"]), {
      argv: ["threads", "--chat-id", "1", "--thread", "t", "--order", "desc"],
    });
    assert.deepEqual(translateClientArgv(["event", "consume", "--event-types", "message"]), { argv: ["listen", "--event-types", "message"] });
    assert.deepEqual(translateClientArgv(["rpc", "version", "--json"]), { argv: ["rpc", "version", "--json"] });
    assert.ok("error" in translateClientArgv(["im", "+chat-search"]), "+chat-search 必须带 --query");
    assert.ok("error" in translateClientArgv(["im", "+nope"]));
    assert.ok("error" in translateClientArgv(["event", "tail"]));
    assert.ok("help" in translateClientArgv(["im"]));
    assert.ok("help" in translateClientArgv(["im", "+messages-send", "--help"]));
    // 正文值与 `--` 之后的内容不被改名
    assert.deepEqual(renameFlags(["--text", "--idempotency-key", "--", "--idempotency-key"], { "idempotency-key": "cid" }), ["--text", "--cid", "--", "--idempotency-key"]);
    // 全局选项可写在命令之前
    assert.deepEqual(hoistGlobalFlags(["-c", "x.yaml", "--json", "im", "+chat-list", "--types", "p2p"]), ["im", "+chat-list", "-c", "x.yaml", "--json", "--types", "p2p"]);
    assert.deepEqual(hoistGlobalFlags(["-c", "g.yaml", "gateway", "status"]), ["gateway", "--config", "g.yaml", "status"]);
    assert.deepEqual(hoistGlobalFlags(["im", "+chat-list"]), ["im", "+chat-list"]);
    for (const [name, def] of Object.entries(IM_SHORTCUTS)) {
      assert.match(name, /^\+[a-z-]+$/);
      assert.ok(def.target.length >= 1 && def.summary && def.usage, name);
    }
  });

  it("解析 --start/--end：ISO、date-only（主人时区，--end 取当日结束）与 Unix 时间戳", () => {
    assert.equal(parseTimeFlag("2026-03-10", "--start", "Asia/Shanghai"), Date.UTC(2026, 2, 9, 16, 0, 0));
    assert.equal(parseTimeFlag("2026-03-10", "--end", "Asia/Shanghai", true), Date.UTC(2026, 2, 10, 16, 0, 0) - 1);
    assert.equal(parseTimeFlag("2026-03-10T08:00:00Z", "--start", "Asia/Shanghai"), Date.UTC(2026, 2, 10, 8));
    assert.equal(parseTimeFlag("1700000000", "--start", "UTC"), 1_700_000_000_000);
    assert.equal(parseTimeFlag("1700000000123", "--start", "UTC"), 1_700_000_000_123);
    assert.equal(parseTimeFlag(undefined, "--start", "UTC"), undefined);
    assert.throws(() => parseTimeFlag("yesterday", "--start", "UTC"), /invalid time format/);
  });
});

describe("feishu-cli 端到端（mock 网关）", () => {
  it("+chat-messages-list / +messages-mget / +chat-list / gateway 子命令 / 排除规则", async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "feishu-cli-e2e-"));
    const pngSha = crypto.createHash("sha256").update(TINY_PNG).digest("hex");
    const T0 = Date.UTC(2026, 2, 10, 2, 0, 0);
    const chats = [
      { chat_id: "7000000000000000002", name: "研发群", kind: "group" },
      { chat_id: "7000000000000000003", name: "敏感群", kind: "group" },
      { chat_id: "7000000000000000004", name: "张三", kind: "dm" },
    ];
    const msg = (id: string, minutesAgo: number, actorId: string, text: string, resources: unknown[] = []) => ({
      id,
      conversationId: "7000000000000000002",
      conversationKind: "group",
      chatName: "研发群",
      chatNameResolved: true,
      actorId,
      senderType: 1,
      text,
      rootId: "",
      parentId: "",
      threadId: "",
      position: 100 - minutesAgo,
      createdAtMs: T0 - minutesAgo * 60_000,
      mentions: [],
      resources,
      ownerId: "owner-1",
      ownerName: "李四",
    });
    // 两页历史（新 → 旧），第二页跨过 --start
    const pages: Record<string, { messages: unknown[]; next: string }> = {
      "": {
        messages: [
          msg("m4", 0, "owner-1", "最新进展"),
          msg("m3", 30, "u2", "看图", [
            { kind: "image", key: "img_k1", name: "" },
            { kind: "image", key: "img_k2", name: "" },
          ]),
        ],
        next: "p2",
      },
      p2: { messages: [msg("m2", 60, "u2", "上午好"), msg("m1", 24 * 60, "u3", "昨天的消息")], next: "p3" },
      p3: { messages: [], next: "" },
    };
    const listCalls: string[] = [];
    const getCalls: unknown[] = [];
    const threadCalls: Array<Record<string, unknown>> = [];
    const tmsg = (id: string, threadPosition: number, text: string, chatId = "7000000000000000002") => ({
      ...msg(id, 10 - threadPosition, threadPosition % 2 ? "u2" : "owner-1", text),
      conversationId: chatId,
      rootId: "root-1",
      parentId: "root-1",
      threadId: "th-1",
      position: -3,
      threadPosition,
    });
    const srv = http.createServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
      const body = chunks.length ? (JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>) : {};
      const json = (status: number, data: unknown) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(data));
      };
      if (u.pathname === "/v1/status") {
        return json(200, { state: "listening", logged_in: true, credential_status: "ok", owner_id: "owner-1", owner_name: "李四", allow_reply: true, protocol_version: 1, min_client_protocol: 1 });
      }
      if (u.pathname === "/v1/chats") {
        const q = (u.searchParams.get("query") ?? "").trim();
        return json(200, { chats: chats.filter((c) => !q || c.name.includes(q)).map((c) => ({ ...c, updated_at: 1 })), truncated: false, owner_id: "owner-1" });
      }
      if (u.pathname.startsWith("/v1/chats/")) {
        const c = chats.find((x) => x.chat_id === decodeURIComponent(u.pathname.slice("/v1/chats/".length)));
        if (!c) return json(404, { ok: false, code: "not_found", error: "chat not found", permanent: true });
        return json(200, { id: c.chat_id, name: c.name, kind: c.kind === "dm" ? 1 : 2, conversation_kind: c.kind, mode: 1, writable: true, self_chat: false, role: 1, owner_id: "owner-1", member_count: 3, last_message_id: "m4", last_visible_message_id: "m4" });
      }
      if (u.pathname === "/v1/messages/list") {
        const cursor = String(body.cursor ?? "");
        listCalls.push(cursor);
        const page = pages[cursor] ?? { messages: [], next: "" };
        return json(200, { chat_id: body.chat_id, chat_name: "研发群", owner_id: "owner-1", owner_name: "李四", messages: page.messages, coverage: "recent_messages", truncated: false, next_cursor: page.next, snapshot: false });
      }
      if (u.pathname === "/v1/messages/get") {
        getCalls.push(body);
        const ids = body.message_ids as string[];
        const all = [...pages[""]!.messages, ...pages.p2!.messages] as Array<{ id: string }>;
        return json(200, {
          chat_id: body.chat_id,
          chat_name: chats.find((c) => c.chat_id === body.chat_id)?.name ?? "",
          owner_id: "owner-1",
          owner_name: "李四",
          messages: all.filter((m) => ids.includes(m.id)),
          missing_ids: ids.filter((id) => !all.some((m) => m.id === id)),
        });
      }
      if (u.pathname === "/v1/threads/messages/list") {
        threadCalls.push(body);
        const order = body.order === "desc" ? "desc" : "asc";
        const base = { owner_id: "owner-1", owner_name: "李四", thread_id: "th-1", reply_count: 3, order, coverage: "thread_messages" };
        if (body.chat_id === "7000000000000000003") {
          const secret = { ...tmsg("s1", 1, "敏感话题回复", "7000000000000000003"), chatName: "敏感群" };
          return json(200, { ...base, chat_id: body.chat_id, chat_name: "敏感群", root: { ...secret, id: "s0" }, messages: [secret], truncated: false, next_cursor: "" });
        }
        const replies = [tmsg("r1", 0, "第一条回复"), tmsg("r2", 1, "第二条回复"), tmsg("r3", 2, "第三条回复")];
        const ordered = order === "desc" ? [...replies].reverse() : replies;
        const page = body.cursor === "t2" ? ordered.slice(2) : ordered.slice(0, 2);
        const next = body.cursor === "t2" ? "" : "t2";
        const root = { ...msg("root-1", 30, "u3", "话题：发布计划"), threadId: "th-1" };
        return json(200, { ...base, chat_id: body.chat_id, chat_name: "研发群", root, messages: page, truncated: Boolean(next), next_cursor: next });
      }
      if (u.pathname.startsWith("/v1/media/")) {
        const segs = u.pathname.slice("/v1/media/".length).split("/");
        return json(200, { chat_id: segs[0], message_id: segs[1], kind: "image", name: "", mime: "image/png", size: TINY_PNG.length, sha256: pngSha, quality: "original", data_base64: TINY_PNG.toString("base64") });
      }
      return json(404, { ok: false, code: "not_found", error: "not found", permanent: true });
    });
    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as { port: number }).port;
    const dataDir = path.join(tmp, "data");
    fs.mkdirSync(dataDir, { recursive: true });
    const cfgFile = path.join(tmp, "client.yaml");
    fs.writeFileSync(
      cfgFile,
      [`data_dir: ${dataDir}`, "owner:", "  timezone: Asia/Shanghai", "gateway:", "  enabled: true", '  gateway_socket: ""', `  gateway_url: http://127.0.0.1:${port}`, "  deny_chats:", '    - "敏感群"', ""].join("\n"),
      { mode: 0o600 },
    );
    const env = { ...process.env, HOME: tmp, FEISHU_GW_READ_TOKEN: "read-tok-1234567890", FEISHU_GW_REPLY_TOKEN: "reply-tok-1234567890" };
    const run = (args: string[]): Promise<{ code: number; stdout: string; stderr: string }> =>
      new Promise((resolve, reject) => {
        const child = spawn(BIN, args, { env, cwd: tmp, stdio: ["ignore", "pipe", "pipe"] });
        const out: Buffer[] = [];
        const err: Buffer[] = [];
        child.stdout.on("data", (c: Buffer) => out.push(c));
        child.stderr.on("data", (c: Buffer) => err.push(c));
        child.on("error", reject);
        child.on("close", (code) => resolve({ code: code ?? 1, stdout: Buffer.concat(out).toString("utf8"), stderr: Buffer.concat(err).toString("utf8") }));
      });
    try {
      // 1) 时间窗 + 升序 + 自动翻页：--start 当天（主人时区）只留当天三条，跨过起点后停止翻页
      const hist = await run(["im", "+chat-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--start", "2026-03-10", "--order", "asc", "--page-all", "--json"]);
      assert.equal(hist.code, 0, hist.stderr || hist.stdout);
      const hd = (JSON.parse(hist.stdout) as { data: { messages: Array<{ id: string; sender: { name: string; is_me: boolean } }>; pages: number; has_more: boolean } }).data;
      assert.deepEqual(hd.messages.map((m) => m.id), ["m2", "m3", "m4"]);
      assert.equal(hd.pages, 2, "旧于 --start 的页之后不得继续翻页");
      assert.equal(hd.has_more, false);
      assert.deepEqual(listCalls, ["", "p2"]);
      assert.deepEqual(hd.messages.at(-1)?.sender, { id: "owner-1", name: "李四", is_me: true });
      assert.equal(hd.messages[0]?.sender.name, "u2", "未知成员名回退为 ID");

      // 2) 单页 + --concise + --download-resources（SHA-256 校验后 0600 落盘到 ./feishu-im-resources/）
      const concise = await run(["im", "+chat-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--page-size", "2", "--concise", "--download-resources"]);
      assert.equal(concise.code, 0, concise.stderr || concise.stdout);
      assert.match(concise.stdout, /^## 研发群/m);
      assert.match(concise.stdout, /- \[.+\] \*\*李四\*\*\(我\) `m4`: 最新进展/);
      assert.match(concise.stdout, /下一页游标：--page-token p2/);
      const resDir = path.join(fs.realpathSync(tmp), "feishu-im-resources");
      const files = fs.readdirSync(resDir);
      assert.deepEqual(files.sort(), ["m3-img_k1.png", "m3-img_k2.png"].sort(), "同一消息多个资源各自落盘，互不覆盖");
      assert.equal(fs.statSync(path.join(resDir, files[0]!)).mode & 0o777, 0o600);
      assert.deepEqual(fs.readFileSync(path.join(resDir, files[0]!)), TINY_PNG);

      // 2b) 重跑幂等：已存在且内容一致的文件直接复用；内容不同则报错而不是误报成功
      const rerun = await run(["im", "+chat-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--page-size", "2", "--download-resources", "--json"]);
      const rd = (JSON.parse(rerun.stdout) as { data: { messages: Array<{ id: string; downloaded_resources?: Array<{ path?: string; error?: string }> }> } }).data;
      assert.ok(rd.messages.find((m) => m.id === "m3")!.downloaded_resources!.every((r) => r.path && !r.error));
      fs.writeFileSync(path.join(resDir, "m3-img_k1.png"), "tampered");
      const rerun2 = await run(["im", "+chat-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--page-size", "2", "--download-resources", "--json"]);
      const rd2 = (JSON.parse(rerun2.stdout) as { data: { messages: Array<{ id: string; downloaded_resources?: Array<{ key: string; path?: string; error?: string }> }> } }).data;
      const k1 = rd2.messages.find((m) => m.id === "m3")!.downloaded_resources!.find((r) => r.key === "img_k1")!;
      assert.equal(k1.path, undefined);
      assert.match(k1.error ?? "", /内容不同/);

      // 2c) 只给 --end：自动往前翻到窗口内（第 1 页全部晚于 --end）
      listCalls.length = 0;
      const endOnly = await run(["im", "+chat-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--end", String(T0 - 45 * 60_000), "--json"]);
      const ed = (JSON.parse(endOnly.stdout) as { data: { messages: Array<{ id: string }> } }).data;
      assert.deepEqual(ed.messages.map((m) => m.id), ["m2", "m1"]);
      assert.deepEqual(listCalls, ["", "p2"]);

      // 3) +messages-mget：保持请求顺序，缺失 ID 单独列出
      const mget = await run(["im", "+messages-mget", "-c", cfgFile, "--chat", "研发群", "--message-ids", "m4,m9,m2", "--json"]);
      assert.equal(mget.code, 0, mget.stderr || mget.stdout);
      const md = (JSON.parse(mget.stdout) as { data: { messages: Array<{ id: string }>; missing_ids: string[] } }).data;
      assert.deepEqual(md.messages.map((m) => m.id), ["m4", "m2"]);
      assert.deepEqual(md.missing_ids, ["m9"]);
      assert.deepEqual(getCalls.at(-1), { chat_id: "7000000000000000002", message_ids: ["m4", "m9", "m2"] });

      // 3b) +threads-messages-list：默认升序、每页 50；--page-all 跟随游标；根消息单列在前
      const th = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--thread", "root-1", "--page-all", "--json"]);
      assert.equal(th.code, 0, th.stderr || th.stdout);
      const tdata = (JSON.parse(th.stdout) as { data: { thread_id: string; root: { id: string; sender: { name: string } } | null; messages: Array<{ id: string; sender: { is_me: boolean } }>; pages: number; has_more: boolean; order: string } }).data;
      assert.equal(tdata.thread_id, "th-1");
      assert.equal(tdata.root?.id, "root-1");
      assert.equal(tdata.root?.sender.name, "u3");
      assert.deepEqual(tdata.messages.map((m) => m.id), ["r1", "r2", "r3"]);
      assert.equal(tdata.messages[0]?.sender.is_me, true);
      assert.equal(tdata.order, "asc");
      assert.equal(tdata.pages, 2);
      assert.equal(tdata.has_more, false);
      assert.deepEqual(threadCalls[0], { chat_id: "7000000000000000002", thread_id: "root-1", limit: 50, order: "asc" });
      assert.equal(threadCalls[1]?.cursor, "t2");
      assert.equal(threadCalls[1]?.thread_id, "th-1", "翻页改用网关解析出的话题 ID，不再重复解析输入");

      // 单页（无 --page-all）只请求一次并给出下一页游标；人类可读输出里根消息在回复之前
      threadCalls.length = 0;
      const thText = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat", "研发群", "--thread", "root-1", "--page-size", "2", "--concise"]);
      assert.equal(thText.code, 0, thText.stderr || thText.stdout);
      assert.equal(threadCalls.length, 1);
      assert.equal(threadCalls[0]?.limit, 2);
      const rootAt = thText.stdout.indexOf("话题：发布计划");
      assert.ok(rootAt >= 0 && rootAt < thText.stdout.indexOf("第一条回复"), thText.stdout);
      assert.match(thText.stdout, /下一页游标：--page-token t2/);

      // 非 concise 输出保留 0 基 thread#0 标签
      const thFull = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--thread", "root-1", "--page-size", "2"]);
      assert.equal(thFull.code, 0, thFull.stderr || thFull.stdout);
      assert.match(thFull.stdout, /thread#0/);

      // --order desc 透传给网关
      threadCalls.length = 0;
      const thDesc = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--thread", "root-1", "--order", "desc", "--json"]);
      assert.equal(thDesc.code, 0, thDesc.stderr || thDesc.stdout);
      assert.equal(threadCalls[0]?.order, "desc");
      assert.deepEqual((JSON.parse(thDesc.stdout) as { data: { messages: Array<{ id: string }> } }).data.messages.map((m) => m.id), ["r3", "r2"]);

      // 缺 --thread / 非法 --order / 未带 --page-all 时的非法 --page-limit 均在本地拒绝
      const noThread = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002"]);
      assert.notEqual(noThread.code, 0);
      assert.match(noThread.stderr, /--thread/);
      const badOrder = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--thread", "root-1", "--order", "up"]);
      assert.notEqual(badOrder.code, 0);
      assert.match(badOrder.stderr, /--order/);
      for (const badLimit of ["abc", "0"]) {
        const badPageLimit = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000002", "--thread", "root-1", "--page-limit", badLimit]);
        assert.notEqual(badPageLimit.code, 0, `未传 --page-all 时非法 --page-limit=${badLimit} 必须被拒绝`);
        assert.match(badPageLimit.stderr, /--page-limit/);
      }

      // 4) 排除群：名称未知时读后按实时群名 fail-closed（不输出消息）；名称已学到后读取前即拒绝、不触达网关
      const denied = await run(["im", "+messages-mget", "-c", cfgFile, "--chat-id", "7000000000000000003", "--message-ids", "m1", "--json"]);
      assert.notEqual(denied.code, 0);
      assert.equal((JSON.parse(denied.stdout) as { error: { code: string } }).error.code, "chat_denied");
      assert.doesNotMatch(denied.stdout, /昨天的消息/);
      const getBefore = getCalls.length;
      const denied2 = await run(["im", "+messages-mget", "-c", cfgFile, "--chat-id", "7000000000000000003", "--message-ids", "m1", "--json"]);
      assert.equal((JSON.parse(denied2.stdout) as { error: { code: string } }).error.code, "chat_denied");
      assert.equal(getCalls.length, getBefore, "已知排除群名时不得再请求网关");

      // 4b) 话题列表同样受排除规则约束：清掉已学到的群名，验证读后按实时群名拒绝且不输出内容；学到群名后不再请求网关
      fs.rmSync(dataDir, { recursive: true, force: true });
      fs.mkdirSync(dataDir, { recursive: true });
      threadCalls.length = 0;
      const thDenied = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000003", "--thread", "s0", "--json"]);
      assert.notEqual(thDenied.code, 0);
      assert.equal((JSON.parse(thDenied.stdout) as { error: { code: string } }).error.code, "chat_denied");
      assert.doesNotMatch(thDenied.stdout, /敏感话题回复/);
      assert.equal(threadCalls.length, 1, "名称未知时须先读一次再按实时群名拒绝");
      const thDenied2 = await run(["im", "+threads-messages-list", "-c", cfgFile, "--chat-id", "7000000000000000003", "--thread", "s0", "--json"]);
      assert.equal((JSON.parse(thDenied2.stdout) as { error: { code: string } }).error.code, "chat_denied");
      assert.equal(threadCalls.length, 1, "已知排除群名时不得再请求网关");

      // 5) +chat-list --types p2p；+chat-search 命中排除群名时按网关返回（列表不含消息内容）
      const dms = await run(["-c", cfgFile, "--json", "im", "+chat-list", "--types", "p2p", "--page-size", "1"]);
      assert.equal(dms.code, 0, dms.stderr);
      assert.deepEqual((JSON.parse(dms.stdout) as { data: { chats: Array<{ chat_id: string }> } }).data.chats.map((c) => c.chat_id), ["7000000000000000004"]);
      const badTypes = await run(["im", "+chat-list", "-c", cfgFile, "--types", "channel"]);
      assert.notEqual(badTypes.code, 0);
      assert.match(badTypes.stderr, /无效 --types/);

      // 6) gateway 子命令；历史命令与内部选项名不再可用
      const gwHelp = await run(["gateway", "--help"]);
      assert.equal(gwHelp.code, 0);
      assert.match(gwHelp.stdout, /feishu-cli gateway <命令>/);
      assert.doesNotMatch(gwHelp.stdout, /feishu-gateway <命令>|\bpw </);
      const mainHelp = await run(["--help"]);
      assert.doesNotMatch(mainHelp.stdout, /\bpw\b/);
      for (const legacyArgv of [["pw", "--help"], ["pw", "chats", "-c", cfgFile], ["gateway", "pw", "status"]]) {
        const r = await run(legacyArgv);
        assert.notEqual(r.code, 0, `历史命令必须被拒绝：${legacyArgv.join(" ")}`);
      }
      assert.equal(fs.existsSync(path.join(PKG_ROOT, "bin", "feishu-gateway")), false, "不再提供 feishu-gateway 可执行入口");
      // 每个选项只有一种写法：旧 pw 选项名（含 --name=value 写法）、-o 短选项、--in-thread 别名与 +delivery-get 位置参数一律拒绝。
      // 每条用例只带该命令合法的其他选项，并断言报错点名的正是被测选项（避免被别的非法选项提前拦截而空转）
      const chat = ["--chat-id", "7000000000000000004"];
      for (const [argv, rejected] of [
        [["+chat-list", "--limit", "5"], "--limit"],
        [["+chat-list", "--limit=5"], "--limit"],
        [["+messages-send", ...chat, "--text", "hi", "--cid", "cid-legacy-1"], "--cid"],
        [["+messages-send", ...chat, "--text", "hi", "--cid=cid-legacy-1"], "--cid"],
        [["+chat-messages-list", ...chat, "--cursor", "x"], "--cursor"],
        [["+messages-resources-download", ...chat, "--message-id", "m1", "--out", "x.png"], "--out"],
        [["+messages-resources-download", ...chat, "--message-id", "m1", "-o", "x.png"], "-o"],
        [["+messages-resources-download", ...chat, "--message-id", "m1", "--resource-key", "k", "--output", "x.png"], "--resource-key"],
        [["+messages-reply", ...chat, "--message-id", "m1", "--text", "hi", "--in-thread"], "--in-thread"],
      ] as const) {
        const r = await run(["im", argv[0], "-c", cfgFile, ...argv.slice(1), "--json"]);
        assert.notEqual(r.code, 0, `应被拒绝：${argv.join(" ")}`);
        const message = (JSON.parse(r.stdout) as { error: { message: string } }).error.message;
        assert.ok(message.includes(`不支持选项 ${rejected}`), `${argv.join(" ")} → ${message}`);
      }
      const posCid = await run(["im", "+delivery-get", "-c", cfgFile, "cid-legacy-pos-01", "--json"]);
      assert.notEqual(posCid.code, 0);
      assert.match((JSON.parse(posCid.stdout) as { error: { message: string } }).error.message, /多余的位置参数/);
      // 校验报错只提公开选项名
      const badPage = await run(["im", "+chat-list", "-c", cfgFile, "--page-size", "999", "--json"]);
      assert.match((JSON.parse(badPage.stdout) as { error: { message: string } }).error.message, /--page-size/);
      const noOut = await run(["im", "+messages-resources-download", "-c", cfgFile, "--chat-id", "7000000000000000004", "--message-id", "m1", "--json"]);
      assert.match((JSON.parse(noOut.stdout) as { error: { message: string } }).error.message, /--output/);
      const setupHelp = await run(["setup", "--help"]);
      assert.equal(setupHelp.code, 0);
      assert.match(setupHelp.stdout, /用法：feishu-cli setup/);
      const unknown = await run(["im", "+nope", "--json"]);
      assert.equal(unknown.code, 2);
      assert.equal((JSON.parse(unknown.stdout) as { error: { code: string } }).error.code, "invalid_args");

      // 7) event consume 拒绝未知事件类型
      const badEv = await run(["event", "consume", "-c", cfgFile, "--event-types", "bogus"]);
      assert.notEqual(badEv.code, 0);
      assert.match(badEv.stderr, /无效 --event-types/);
    } finally {
      await new Promise<void>((r) => srv.close(() => r()));
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe("网关 /v1/messages/get 与 message 订阅事件", () => {
  it("FeishuGatewayService.getMessages：参数校验、deny 实时群名、跨会话 ID 归入 missing_ids", async () => {
    const { loadGatewayConfig } = await import("../src/config.ts");
    const { GatewayStore } = await import("../src/store.ts");
    const { FeishuGatewayService } = await import("../src/service.ts");
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "feishu-cli-mget-"));
    const cfgPath = path.join(dir, "gateway.yaml");
    fs.writeFileSync(cfgPath, `data_dir: ${path.join(dir, "gw")}\nlisten:\n  socket: ${path.join(dir, "gw.sock")}\n  socket_mode: "0600"\ndeny_chats:\n  - 敏感群\n`);
    const cfg = loadGatewayConfig(cfgPath);
    const store = new GatewayStore(cfg.dataDir);
    const svc = new FeishuGatewayService(cfg, store);
    const names: Record<string, string> = { "100": "研发群", "200": "敏感群", "300": "" };
    const webMsg = (id: string, conv: string) => ({
      id,
      conversationId: conv,
      conversationKind: "group",
      actorId: "u2",
      senderType: 1,
      text: `正文 ${id}`,
      rootId: "",
      parentId: "",
      threadId: "",
      position: 1,
      threadPosition: 0,
      createdAtMs: 1_700_000_000_000,
      mentions: [],
      resources: [],
    });
    (svc as unknown as { client?: unknown }).client = {
      owner: () => ({ id: "owner-1", name: "李四" }),
      readChat: async (chatId: string) => ({ name: names[chatId] ?? "", kind: 2 }),
      readMessage: async (id: string) => {
        if (id === "gone") throw new Error("not found");
        return webMsg(id, id === "foreign" ? "200" : "100");
      },
    };
    try {
      await assert.rejects(svc.getMessages({ chat_id: "100", message_ids: [] }), /message_ids/);
      await assert.rejects(svc.getMessages({ chat_id: "100", message_ids: Array.from({ length: 51 }, (_, i) => `m${i}`) }), /message_ids/);
      await assert.rejects(svc.getMessages({ chat_id: "200", message_ids: ["a"] }), (e: { code?: string }) => e.code === "chat_denied");
      await assert.rejects(svc.getMessages({ chat_id: "300", message_ids: ["a"] }), (e: { code?: string }) => e.code === "chat_denied", "群名未解析且存在排除规则时 fail-closed");
      const res = await svc.getMessages({ chat_id: "100", message_ids: ["a", "gone", "foreign", "a"] });
      assert.deepEqual(res.messages.map((m) => m.id), ["a"]);
      assert.deepEqual(res.missing_ids, ["gone", "foreign"], "跨会话与不存在的 ID 统一归入 missing_ids");
      assert.equal(res.chat_name, "研发群");
      assert.equal(res.messages[0]?.chatName, "研发群");
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("PersonalWebBridge onMessage：仅对通过排除规则核对的消息回调，附发送者与资源", async () => {
    const { MemoryKvStore, PersonalWebBridge } = await import("../src/client/index.ts");
    const kv = new MemoryKvStore();
    kv.set("pw.alias.actor.u2", "王五");
    const seen: Array<{ message_id: string; chat_name: string; sender: { name: string; is_me: boolean } }> = [];
    const bridge = new PersonalWebBridge(
      {
        kv,
        getConfig: () => ({
          dataDir: "/tmp/unused",
          timezone: "Asia/Shanghai",
          deliveryEnabled: true,
          gateway: { enabled: true, gateway_socket: "/tmp/unused.sock", gateway_url: "", read_token_env: "X_READ", reply_token_env: "X_REPLY", agent_trigger: false, send_replies: false, deny_chats: ["敏感群"] },
        }),
      },
      { onNeedsLogin: () => undefined, onMessage: (m) => seen.push(m) },
    );
    const base = { conversationKind: "group" as const, chatNameResolved: true, actorId: "u2", senderType: 1, rootId: "", parentId: "", threadId: "", position: 1, createdAtMs: Date.now(), mentions: [], resources: [{ kind: "image" as const, key: "img_1", name: "" }], ownerId: "owner-1", ownerName: "李四" };
    bridge.handleGatewayMessage({ ...base, id: "ok1", conversationId: "100", chatName: "研发群", text: "你好" });
    bridge.handleGatewayMessage({ ...base, id: "deny1", conversationId: "200", chatName: "敏感群", text: "机密" });
    bridge.handleGatewayMessage({ ...base, id: "me1", conversationId: "100", chatName: "研发群", text: "收到", actorId: "owner-1" });
    bridge.handleGatewayMessage({ ...base, id: "img1", conversationId: "100", chatName: "研发群", text: "" });
    bridge.handleGatewayMessage({ ...base, id: "empty1", conversationId: "100", chatName: "研发群", text: "", resources: [] });
    assert.deepEqual(seen.map((m) => m.message_id), ["ok1", "me1", "img1"], "纯图片消息也要产出 message 事件；无正文无资源的丢弃");
    assert.equal(seen[0]?.chat_name, "研发群");
    assert.deepEqual(seen[0]?.sender, { id: "u2", name: "王五", is_me: false, sender_type: 1 });
    assert.equal(seen[1]?.sender.is_me, true);
    assert.equal(seen[1]?.sender.name, "李四");
  });
});
