/**
 * 网关常驻进程（feishu-cli gateway run / stop）单实例锁、后台常驻、崩溃重启、systemd / 容器识别与进程身份校验。
 * 网关后台常驻 profile 与 CLI 接法测试（通用内核用例在 daemon-core 仓库）；
 * 依赖 Linux flock 与 /proc，在缺少它们的平台上这些用例会失败（与拆分前一致）。
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import YAML from "yaml";
import { isNonServiceScopeCgroup } from "daemon-core";
import {
  acquireGatewayLock,
  detectManagedForegroundMode,
  isExpectedGatewayProcess,
  isLockHeld,
  readLockInfo,
  readLockPid,
  startGatewayDaemon,
  stopGatewayDaemon,
} from "../src/daemon.ts";

const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const GW_CLI = path.join(PKG_ROOT, "src", "cli.ts");
const GW_WORKER_SUFFIX = "/src/cli.ts";

function makeTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const closeIdx = stat.lastIndexOf(")");
    if (closeIdx >= 0) {
      const state = stat.slice(closeIdx + 2).trim().split(/\s+/)[0];
      if (state === "Z" || state === "X" || state === "x") return false;
    }
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

function runNodeCli(cliFile: string, args: string[], env: NodeJS.ProcessEnv) {
  return spawnSync(
    process.execPath,
    ["--experimental-strip-types", "--disable-warning=ExperimentalWarning", cliFile, ...args],
    { env, encoding: "utf8", timeout: 25_000 },
  );
}

function runNodeCliAsync(
  cliFile: string,
  args: string[],
  env: NodeJS.ProcessEnv,
): Promise<{ status: number | null; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const p = spawn(
      process.execPath,
      ["--experimental-strip-types", "--disable-warning=ExperimentalWarning", cliFile, ...args],
      { env, stdio: ["ignore", "pipe", "pipe"] },
    );
    let stdout = "";
    let stderr = "";
    p.stdout.on("data", (d: Buffer) => (stdout += d.toString("utf8")));
    p.stderr.on("data", (d: Buffer) => (stderr += d.toString("utf8")));
    p.once("error", reject);
    p.once("exit", (code) => resolve({ status: code, stdout, stderr }));
  });
}

function queryUnixHealth(socketPath: string, readToken: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        socketPath,
        path: "/v1/health",
        method: "GET",
        headers: { authorization: `Bearer ${readToken}` },
      },
      (res) => {
        let body = "";
        res.on("data", (c: Buffer) => (body += c.toString("utf8")));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, body }));
      },
    );
    req.setTimeout(2_000, () => req.destroy(new Error("timeout")));
    req.once("error", reject);
    req.end();
  });
}

async function waitUntil(fn: () => Promise<boolean> | boolean, timeoutMs = 10_000, intervalMs = 50): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      if (await fn()) return true;
    } catch {
      // retry
    }
    await sleep(intervalMs);
  }
  return false;
}

function cleanGatewayEnv(homeDir: string, extra: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: homeDir };
  delete env.INVOCATION_ID;
  delete env.NOTIFY_SOCKET;
  delete env.FEISHU_GW_KEY;
  delete env.CREDENTIALS_DIRECTORY;
  delete env.FEISHU_GW_READ_TOKEN;
  delete env.FEISHU_GW_REPLY_TOKEN;
  delete env.FEISHU_GW_CONFIG;
  delete env.FEISHU_GW_CRED_FILE;
  delete env.FEISHU_GW_LOCK;
  delete env.FEISHU_GW_LOG;
  delete env.FEISHU_GW_LOG_MAX_BYTES;
  delete env.FEISHU_GW_DAEMON_READY_FD;
  delete env.FEISHU_GW_RESTART_DELAY_MS;
  return { ...env, ...extra };
}

function findChildNodeWorkerPids(parentPid: number, scriptSuffix: string): number[] {
  const pids: number[] = [];
  if (!fs.existsSync("/proc")) return pids;
  for (const entry of fs.readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    const pid = Number(entry);
    try {
      const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
      const closeIdx = stat.lastIndexOf(")");
      if (closeIdx < 0) continue;
      const fields = stat.slice(closeIdx + 2).trim().split(/\s+/);
      const ppid = Number(fields[1]);
      if (ppid !== parentPid) continue;
      const cmdline = fs.readFileSync(`/proc/${pid}/cmdline`, "utf8");
      if (cmdline.includes(scriptSuffix)) pids.push(pid);
    } catch {
      // process exited
    }
  }
  return pids;
}

function readProcEnvironMap(pid: number): Record<string, string> | undefined {
  try {
    const raw = fs.readFileSync(`/proc/${pid}/environ`, "utf8");
    const out: Record<string, string> = {};
    for (const entry of raw.split("\0")) {
      const idx = entry.indexOf("=");
      if (idx > 0) out[entry.slice(0, idx)] = entry.slice(idx + 1);
    }
    return out;
  } catch {
    return undefined;
  }
}

function makePathWithoutFlock(dir: string): string {
  const binDir = path.join(dir, "no-flock-bin");
  fs.mkdirSync(binDir, { recursive: true });
  for (const cmd of ["sh", "bash", "mkdir", "dirname", "readlink", "chmod", "env", "date", "sleep", "node"]) {
    const found = spawnSync("/bin/sh", ["-c", `command -v ${cmd}`], { encoding: "utf8" });
    const target = found.stdout.trim();
    if (found.status === 0 && target && fs.existsSync(target)) {
      fs.symlinkSync(target, path.join(binDir, cmd));
    }
  }
  return binDir;
}

describe("feishu-cli gateway 常驻进程：run / run -v / stop 与 flock 单实例", () => {
  it("feishu-gateway: default run daemonizes with flock, deduplicates repeated/concurrent runs, auto-restarts on crash, isolates worker env, rotates logs on size & SIGHUP, and stops cleanly", async () => {
    const dir = makeTmp("fgw-d-");
    const homeDir = path.join(dir, "h");
    const dataDir = path.join(dir, "d");
    const sockPath = path.join(dir, "gw.sock");
    const cfgPath = path.join(dir, "gateway.yaml");
    fs.mkdirSync(homeDir, { recursive: true });
    fs.writeFileSync(
      cfgPath,
      YAML.stringify({ data_dir: dataDir, listen: { socket: sockPath, socket_mode: "0600" } }),
      "utf8",
    );
    const env = cleanGatewayEnv(homeDir, {
      FEISHU_GW_RESTART_DELAY_MS: "150",
      FEISHU_GW_LOG_MAX_BYTES: "1024",
    });

    try {
      const initRes = runNodeCli(GW_CLI, ["init", "--config", cfgPath], env);
      assert.equal(initRes.status, 0, initRes.stderr);

      const tokens = JSON.parse(fs.readFileSync(path.join(dataDir, "tokens.json"), "utf8")) as {
        read_token: string;
      };

      // 1. Default `run` starts in background and returns immediately after ready
      const run1 = runNodeCli(GW_CLI, ["run", "--config", cfgPath], env);
      assert.equal(run1.status, 0, run1.stderr);
      assert.match(run1.stdout, /已在后台常驻启动/);
      assert.match(run1.stdout, /stop/);

      const lockFile = path.join(dataDir, "daemon.lock");
      const logFile = path.join(dataDir, "logs", "gateway.log");
      assert.equal(isLockHeld(lockFile), true);
      const lockInfo = readLockInfo(lockFile);
      assert.ok(lockInfo.pid && lockInfo.pid > 1);
      assert.equal(lockInfo.mode, "supervisor");
      const pid1 = lockInfo.pid;
      assert.equal(fs.statSync(logFile).mode & 0o777, 0o600);
      // Zero temporary handshake files left behind in dataDir
      assert.equal(
        fs.readdirSync(dataDir).some((n) => n.startsWith(".daemon-ready")),
        false,
      );

      const health1 = await queryUnixHealth(sockPath, tokens.read_token);
      assert.equal(health1.status, 200);

      // Verify worker child does not inherit supervisor lock/log control env vars
      const workersBefore = findChildNodeWorkerPids(pid1, GW_WORKER_SUFFIX);
      assert.ok(workersBefore.length >= 1, "supervisor should have an active worker child");
      const workerEnv = readProcEnvironMap(workersBefore[0]);
      if (workerEnv) {
        assert.equal(workerEnv.FEISHU_GW_LOCK, undefined);
        assert.equal(workerEnv.FEISHU_GW_LOG, undefined);
        assert.equal(workerEnv.FEISHU_GW_RESTART_DELAY_MS, undefined);
        assert.equal(workerEnv.FEISHU_GW_LOG_MAX_BYTES, undefined);
      }

      // 2. Repeated `run` is idempotent and keeps the same supervisor PID
      const run2 = runNodeCli(GW_CLI, ["run", "--config", cfgPath], env);
      assert.equal(run2.status, 0, run2.stderr);
      assert.match(run2.stdout, /已在后台运行/);
      assert.equal(readLockPid(lockFile), pid1);

      // 3. Concurrent `run` invocations all succeed idempotently without spawning duplicates
      const concurrent = await Promise.all([
        runNodeCliAsync(GW_CLI, ["run", "--config", cfgPath], env),
        runNodeCliAsync(GW_CLI, ["run", "--config", cfgPath], env),
        runNodeCliAsync(GW_CLI, ["run", "--config", cfgPath], env),
      ]);
      for (const r of concurrent) {
        assert.equal(r.status, 0, r.stderr);
        assert.match(r.stdout, /已在后台运行/);
      }
      assert.equal(readLockPid(lockFile), pid1);

      // 4. Killing the worker child multiple times triggers auto-restart and log rotation (.1)
      process.kill(workersBefore[0], "SIGKILL");
      const recovered = await waitUntil(async () => {
        const workersAfter = findChildNodeWorkerPids(pid1, GW_WORKER_SUFFIX);
        if (!workersAfter.length || workersAfter[0] === workersBefore[0]) return false;
        const h = await queryUnixHealth(sockPath, tokens.read_token);
        return h.status === 200;
      }, 8_000);
      assert.equal(recovered, true, "supervisor should restart crashed gateway worker");

      // Trigger one more restart to exceed 1024-byte rotation threshold and verify .1 backup
      const w2 = findChildNodeWorkerPids(pid1, GW_WORKER_SUFFIX)[0];
      assert.ok(w2);
      process.kill(w2, "SIGKILL");
      const recovered2 = await waitUntil(async () => {
        const workersAfter = findChildNodeWorkerPids(pid1, GW_WORKER_SUFFIX);
        if (!workersAfter.length || workersAfter[0] === w2) return false;
        const h = await queryUnixHealth(sockPath, tokens.read_token);
        return h.status === 200;
      }, 8_000);
      assert.equal(recovered2, true);
      assert.equal(fs.existsSync(`${logFile}.1`), true, "supervisor should rotate log file when exceeding maxBytes");

      // Verify SIGHUP reopens log path after external rotation
      const extRotated = `${logFile}.ext`;
      fs.renameSync(logFile, extRotated);
      process.kill(pid1, "SIGHUP");
      const reopened = await waitUntil(() => fs.existsSync(logFile), 5_000);
      assert.equal(reopened, true, "SIGHUP should reopen log file at original path");

      // 5. `stop --help` prints usage and does NOT stop running daemon
      const stopHelp = runNodeCli(GW_CLI, ["stop", "--help", "--config", cfgPath], env);
      assert.equal(stopHelp.status, 0, stopHelp.stderr);
      assert.match(stopHelp.stdout, /用法：feishu-cli gateway/);
      assert.equal(isLockHeld(lockFile), true);

      // 6. `stop` gracefully shuts down supervisor + worker and releases lock
      const stop1 = runNodeCli(GW_CLI, ["stop", "--config", cfgPath], env);
      assert.equal(stop1.status, 0, stop1.stderr);
      assert.match(stop1.stdout, /已停止/);
      assert.equal(isLockHeld(lockFile), false);

      // 7. Repeated `stop` is idempotent
      const stop2 = runNodeCli(GW_CLI, ["stop", "--config", cfgPath], env);
      assert.equal(stop2.status, 0, stop2.stderr);
      assert.match(stop2.stdout, /未在运行/);
    } finally {
      await stopGatewayDaemon({ dataDir, cliFile: GW_CLI, env }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("feishu-gateway: `run -v` holds foreground lock (preventing duplicates & `stop` interference), and external socket occupancy fails background `run` fast", async () => {
    const dir = makeTmp("fgw-v-");
    const homeDir = path.join(dir, "h");
    const dataDir = path.join(dir, "d");
    const sockPath = path.join(dir, "gw.sock");
    const cfgPath = path.join(dir, "gateway.yaml");
    fs.mkdirSync(homeDir, { recursive: true });
    fs.writeFileSync(
      cfgPath,
      YAML.stringify({ data_dir: dataDir, listen: { socket: sockPath, socket_mode: "0600" } }),
      "utf8",
    );
    const env = cleanGatewayEnv(homeDir);

    let fg: ReturnType<typeof spawn> | undefined;
    let rogueServer: net.Server | undefined;
    try {
      const initRes = runNodeCli(GW_CLI, ["init", "--config", cfgPath], env);
      assert.equal(initRes.status, 0, initRes.stderr);

      // 1. Start foreground `run -v` — holds daemon.lock with mode=foreground
      fg = spawn(
        process.execPath,
        ["--experimental-strip-types", "--disable-warning=ExperimentalWarning", GW_CLI, "run", "-v", "--config", cfgPath],
        { env, stdio: ["ignore", "pipe", "pipe"] },
      );
      let fgOut = "";
      fg.stdout?.on("data", (d: Buffer) => (fgOut += d.toString("utf8")));

      const started = await waitUntil(() => fgOut.includes("飞书个人 Web 网关已启动"), 8_000);
      assert.equal(started, true, `foreground output did not appear in terminal: ${fgOut}`);

      const lockFile = path.join(dataDir, "daemon.lock");
      assert.equal(isLockHeld(lockFile), true);
      assert.equal(readLockInfo(lockFile).mode, "foreground");

      // Second foreground `run -v` must fail closed and refuse duplicate start
      const fgDup = runNodeCli(GW_CLI, ["run", "-v", "--config", cfgPath], env);
      assert.notEqual(fgDup.status, 0);
      assert.match(fgDup.stderr, /已在运行/);

      // Background `run` sees foreground lock and does NOT start a second instance
      const bgDup = runNodeCli(GW_CLI, ["run", "--config", cfgPath], env);
      assert.equal(bgDup.status, 0, bgDup.stderr);
      assert.match(bgDup.stdout, /在前台运行/);

      // `stop` refuses to kill foreground interactive process
      const stopFg = runNodeCli(GW_CLI, ["stop", "--config", cfgPath], env);
      assert.notEqual(stopFg.status, 0);
      assert.match(stopFg.stderr, /前台运行/);

      // Graceful shutdown via SIGTERM releases lock cleanly
      const exitCode = await new Promise<number | null>((resolve) => {
        fg!.once("exit", (code) => resolve(code));
        fg!.kill("SIGTERM");
      });
      assert.equal(exitCode, 0);
      assert.match(fgOut, /正在停止飞书个人 Web 网关/);
      assert.equal(isLockHeld(lockFile), false);
      fg = undefined;

      // 2. When socket is occupied by an external unmanaged process, background `run` fails fast & releases lock
      rogueServer = net.createServer();
      await new Promise<void>((resolve) => rogueServer!.listen(sockPath, resolve));
      const bgConflict = runNodeCli(GW_CLI, ["run", "--config", cfgPath], env);
      assert.notEqual(bgConflict.status, 0);
      assert.match(bgConflict.stderr, /已被另一个运行中的网关实例占用/);
      assert.equal(isLockHeld(lockFile), false);
    } finally {
      if (fg && fg.exitCode === null) fg.kill("SIGKILL");
      if (rogueServer) await new Promise<void>((resolve) => rogueServer!.close(() => resolve()));
      await stopGatewayDaemon({ dataDir, cliFile: GW_CLI, env }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("regression: custom external lock/log parent directories keep their existing permissions (e.g. 0750)", async () => {
    const dir = makeTmp("fgw-extperm-");
    const homeDir = path.join(dir, "h");
    const dataDir = path.join(dir, "data");
    const extRunDir = path.join(dir, "shared-run");
    const sockPath = path.join(extRunDir, "gw.sock");
    const cfgPath = path.join(dir, "gateway.yaml");
    fs.mkdirSync(homeDir, { recursive: true });
    fs.mkdirSync(extRunDir, { recursive: true, mode: 0o750 });
    fs.chmodSync(extRunDir, 0o750);
    fs.writeFileSync(
      cfgPath,
      YAML.stringify({ data_dir: dataDir, listen: { socket: sockPath, socket_mode: "0660" } }),
      "utf8",
    );

    const env = cleanGatewayEnv(homeDir, {
      FEISHU_GW_LOCK: path.join(extRunDir, "daemon.lock"),
      FEISHU_GW_LOG: path.join(extRunDir, "gateway.log"),
    });

    try {
      const initRes = runNodeCli(GW_CLI, ["init", "--config", cfgPath], env);
      assert.equal(initRes.status, 0, initRes.stderr);

      const runRes = runNodeCli(GW_CLI, ["run", "--config", cfgPath], env);
      assert.equal(runRes.status, 0, runRes.stderr);

      assert.equal(fs.statSync(extRunDir).mode & 0o777, 0o750);
      assert.equal(fs.statSync(dataDir).mode & 0o777, 0o700);
    } finally {
      await stopGatewayDaemon({ dataDir, cliFile: GW_CLI, env }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("systemd compatibility: detectManagedForegroundMode matrix, and gateway under systemd stays foreground and blocks `stop`", async () => {
    const serviceCgroupIo = { readSelfCgroup: () => "0::/system.slice/feishu-gateway.service\n" };
    const scopeCgroupV1Io = { readSelfCgroup: () => "1:name=systemd:/user.slice/user-1001.slice/session-2717.scope\n" };
    assert.equal(detectManagedForegroundMode({ INVOCATION_ID: "u1" }, { isTty: false, parentIsSystemd: true, probeIo: serviceCgroupIo }), "systemd");
    assert.equal(detectManagedForegroundMode({ INVOCATION_ID: "u1" }, { isTty: false, parentIsSystemd: false, probeIo: serviceCgroupIo }), undefined);
    assert.equal(detectManagedForegroundMode({ INVOCATION_ID: "u1" }, { isTty: true, parentIsSystemd: true, probeIo: serviceCgroupIo }), undefined);
    assert.equal(detectManagedForegroundMode({ INVOCATION_ID: "u1" }, { isTty: false, parentIsSystemd: true, probeIo: scopeCgroupV1Io }), undefined);
    assert.equal(detectManagedForegroundMode({ NOTIFY_SOCKET: "/run/systemd/notify" }, { isTty: false }), "systemd");
    assert.equal(detectManagedForegroundMode({ NOTIFY_SOCKET: "/run/systemd/notify" }, { isTty: true }), undefined);
    assert.equal(isNonServiceScopeCgroup("1:name=systemd:/system.slice/feishu-gateway.service\n0::/init.scope\n"), false);
    assert.equal(isNonServiceScopeCgroup("0::/user.slice/user-1000.slice/session-3.scope\n"), true);

    const dir = makeTmp("gw-sysd-");
    const homeDir = path.join(dir, "h");
    const gwData = path.join(dir, "gw-d");
    const gwCfg = path.join(dir, "gateway.yaml");
    fs.mkdirSync(homeDir, { recursive: true });
    fs.writeFileSync(gwCfg, YAML.stringify({ data_dir: gwData, listen: { socket: path.join(dir, "gw.sock"), socket_mode: "0600" } }), "utf8");
    const gwEnv = cleanGatewayEnv(homeDir);
    let gwSysd: ReturnType<typeof spawn> | undefined;
    try {
      assert.equal(runNodeCli(GW_CLI, ["init", "--config", gwCfg], gwEnv).status, 0);
      gwSysd = spawn(
        process.execPath,
        ["--experimental-strip-types", "--disable-warning=ExperimentalWarning", GW_CLI, "run", "--config", gwCfg],
        { env: { ...gwEnv, NOTIFY_SOCKET: "/run/systemd/notify" }, stdio: ["ignore", "pipe", "pipe"] },
      );
      let gwOut = "";
      gwSysd.stdout?.on("data", (d: Buffer) => (gwOut += d.toString("utf8")));
      assert.equal(await waitUntil(() => gwOut.includes("飞书个人 Web 网关已启动"), 8_000), true);
      assert.equal(gwSysd.exitCode, null, "plain `run` under systemd must stay foreground, not exit 0");
      assert.equal(readLockInfo(path.join(gwData, "daemon.lock")).mode, "systemd");
      const gwStop = runNodeCli(GW_CLI, ["stop", "--config", gwCfg], gwEnv);
      assert.notEqual(gwStop.status, 0);
      assert.match(gwStop.stderr, /systemd/);
      const gwDup = runNodeCli(GW_CLI, ["run", "--config", gwCfg], gwEnv);
      assert.equal(gwDup.status, 0);
      assert.match(gwDup.stdout, /systemd/);
      const gwCode = await new Promise<number | null>((r) => {
        gwSysd!.once("exit", r);
        gwSysd!.kill("SIGTERM");
      });
      assert.equal(gwCode, 0);
      gwSysd = undefined;
      assert.equal(isLockHeld(path.join(gwData, "daemon.lock")), false);
    } finally {
      if (gwSysd && gwSysd.exitCode === null) gwSysd.kill("SIGKILL");
      await stopGatewayDaemon({ dataDir: gwData, cliFile: GW_CLI, env: gwEnv }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supervisor kill -9: lock auto-releases and worker self-terminates via parent-death pipe (zero orphan workers)", async () => {
    const dir = makeTmp("gw-orph-");
    const homeDir = path.join(dir, "h");
    const gwData = path.join(dir, "gw-d");
    const gwCfg = path.join(dir, "gateway.yaml");
    fs.mkdirSync(homeDir, { recursive: true });
    fs.writeFileSync(gwCfg, YAML.stringify({ data_dir: gwData, listen: { socket: path.join(dir, "gw.sock"), socket_mode: "0600" } }), "utf8");
    const gwEnv = cleanGatewayEnv(homeDir);
    let gwWorkerPid = 0;
    try {
      assert.equal(runNodeCli(GW_CLI, ["init", "--config", gwCfg], gwEnv).status, 0);
      assert.equal(runNodeCli(GW_CLI, ["run", "--config", gwCfg], gwEnv).status, 0);
      const gwSupPid = readLockPid(path.join(gwData, "daemon.lock"))!;
      gwWorkerPid = findChildNodeWorkerPids(gwSupPid, GW_WORKER_SUFFIX)[0]!;
      assert.ok(gwWorkerPid > 1);
      process.kill(gwSupPid, "SIGKILL");
      const cleaned = await waitUntil(() => !isLockHeld(path.join(gwData, "daemon.lock")) && !isPidAlive(gwWorkerPid), 8_000);
      assert.equal(cleaned, true, "worker must self-terminate and lock must release after supervisor SIGKILL");
    } finally {
      if (gwWorkerPid > 1 && isPidAlive(gwWorkerPid)) {
        try {
          process.kill(gwWorkerPid, "SIGKILL");
        } catch {
          // ignore
        }
      }
      await stopGatewayDaemon({ dataDir: gwData, cliFile: GW_CLI, env: gwEnv }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("regression: missing `flock` and unreadable lock files fail closed", async () => {
    const dir = makeTmp("gw-noflock-");
    const noFlockPath = makePathWithoutFlock(dir);
    const dataDir = path.join(dir, "d");
    const lockFile = path.join(dataDir, "daemon.lock");
    const gwCfg = path.join(dir, "gateway.yaml");
    fs.mkdirSync(dataDir, { recursive: true });
    fs.writeFileSync(gwCfg, YAML.stringify({ data_dir: dataDir, listen: { socket: path.join(dir, "gw.sock"), socket_mode: "0600" } }), "utf8");
    fs.writeFileSync(lockFile, "12345\n", "utf8");
    const envNoFlock: NodeJS.ProcessEnv = {
      ...process.env,
      HOME: dir,
      PATH: noFlockPath,
      FEISHU_GW_CONFIG: gwCfg,
      FEISHU_GW_LOCK: lockFile,
      FEISHU_GW_LOG: path.join(dataDir, "logs", "daemon.log"),
    };
    try {
      assert.throws(() => isLockHeld(lockFile, envNoFlock), /flock/);
      if (process.getuid?.() !== 0) {
        fs.chmodSync(lockFile, 0o000);
        try {
          assert.throws(() => isLockHeld(lockFile), /锁文件|读取|退出码/);
        } finally {
          fs.chmodSync(lockFile, 0o600);
        }
      }
      fs.rmSync(lockFile, { force: true });
      await assert.rejects(() => startGatewayDaemon({ dataDir, cliFile: GW_CLI, forwardArgs: ["--config", gwCfg], env: envNoFlock }), /flock/);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("safety: `stop` ignores unlocked stale PIDs and refuses to kill an unrelated lock-holding process", async () => {
    const dir = makeTmp("gw-stale-");
    const gwDir = path.join(dir, "gw");
    fs.mkdirSync(gwDir, { recursive: true });
    fs.writeFileSync(path.join(gwDir, "daemon.lock"), `${process.pid}\nmode=supervisor\n`, "utf8");
    const decoyFile = path.join(gwDir, "feishu-gateway-decoy.log");
    fs.writeFileSync(decoyFile, "decoy\n", "utf8");
    const foreignLock = path.join(gwDir, "foreign.lock");
    const decoy = spawn(
      "/bin/sh",
      ["-c", 'exec 9>>"$1"; flock -n 9; printf "%s\\nmode=supervisor\\n" "$$" >"$1"; exec tail -f "$2"', "_", foreignLock, decoyFile],
      { stdio: "ignore" },
    );
    try {
      const gwRes = await stopGatewayDaemon({ dataDir: gwDir, cliFile: GW_CLI, env: { ...process.env, FEISHU_GW_LOCK: "" } });
      assert.equal(gwRes.status, "not_running");
      assert.equal(await waitUntil(() => isLockHeld(foreignLock) && !!readLockPid(foreignLock), 5_000), true);
      await assert.rejects(
        () => stopGatewayDaemon({ dataDir: gwDir, cliFile: GW_CLI, env: { ...process.env, FEISHU_GW_LOCK: foreignLock } }),
        /拒绝终止 PID[\s\S]*实际命令：.*tail/,
      );
      assert.equal(decoy.exitCode, null, "unrelated lock-holding process must remain untouched");
    } finally {
      if (decoy.exitCode === null) decoy.kill("SIGKILL");
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("regression: lock handle release() settles without other ref'd handles, and an unreleased holder never keeps the caller alive", async () => {
    const dir = makeTmp("gw-release-");
    try {
      const helperScript = path.join(dir, "release-helper.ts");
      fs.writeFileSync(
        helperScript,
        `
import { acquireGatewayLock, isLockHeld } from ${JSON.stringify(path.join(PKG_ROOT, "src", "daemon.ts"))};
const dataDir = process.argv[2];
const gw = await acquireGatewayLock({ dataDir, ownerPid: process.pid, mode: "foreground" });
if (gw.status !== "acquired") process.exit(4);
await gw.handle.release();
if (isLockHeld(gw.handle.lockFile)) process.exit(5);
const held = await acquireGatewayLock({ dataDir, ownerPid: process.pid, mode: "foreground" });
if (held.status !== "acquired") process.exit(6);
`,
        "utf8",
      );
      for (let i = 0; i < 5; i++) {
        const dataDir = path.join(dir, `d${i}`);
        const lock = path.join(dataDir, "gw.lock");
        const res = runNodeCli(helperScript, [dataDir], { ...process.env, FEISHU_GW_LOCK: lock });
        assert.equal(res.status, 0, `iteration ${i}: exit ${res.status} signal ${res.signal}\n${res.stderr}`);
        assert.equal(await waitUntil(() => !isLockHeld(lock), 5_000), true, `iteration ${i}: lock must free after caller exits`);
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("container PID 1 lock mode is parsed as pid=1, mode=container and rejected safely by stop", async () => {
    const dir = makeTmp("gw-container-");
    const gwData = path.join(dir, "gw");
    fs.mkdirSync(gwData, { recursive: true });
    let gwLock: Awaited<ReturnType<typeof acquireGatewayLock>> | undefined;
    try {
      gwLock = await acquireGatewayLock({ dataDir: gwData, ownerPid: 1, mode: "container", env: { ...process.env, FEISHU_GW_LOCK: "" } });
      assert.equal(gwLock.status, "acquired");
      assert.deepEqual(readLockInfo(path.join(gwData, "daemon.lock")), { pid: 1, mode: "container" });
      await assert.rejects(() => stopGatewayDaemon({ dataDir: gwData, env: { ...process.env, FEISHU_GW_LOCK: "" } }), /容器主进程/);
    } finally {
      if (gwLock?.status === "acquired") await gwLock.handle.release();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("regression strict-cliFile: feishu-cli-only checkouts, suffix boundaries, relative argv via /proc/<pid>/cwd, symlink canonicalization, spoofed args", async () => {
    const dir = makeTmp("gw-strictcli-");
    const otherRepo = path.join(dir, "other-repo");
    const otherGwCli = path.join(otherRepo, "src", "gateway", "cli.ts");
    const otherGwPkgCli = path.join(otherRepo, "packages", "feishu-gateway", "src", "cli.ts");
    const otherPaCli = path.join(otherRepo, "src", "cli.ts");
    const parentMonorepo = path.join(dir, "parent-monorepo");
    const wtGwCli = path.join(parentMonorepo, "src", "gateway", "cli.ts");
    const wtGwPkgDir = path.join(parentMonorepo, "packages", "feishu-gateway");
    const wtGwPkgCli = path.join(wtGwPkgDir, "src", "cli.ts");
    const standaloneGwRepo = path.join(dir, "standalone-feishu-gateway");
    const standaloneGwCli = path.join(standaloneGwRepo, "src", "cli.ts");
    const renamedRepo = path.join(dir, "standalone-feishu-cli");
    const renamedCli = path.join(renamedRepo, "src", "cli.ts");
    const distInstalledRepo = path.join(dir, "npm-global-feishu-cli");
    const distInstalledCli = path.join(distInstalledRepo, "dist", "cli.js");
    // 旧无 scope 包名（与 npm 上第三方同名包冲突）不得再视为同包
    const unscopedRepo = path.join(dir, "unscoped-feishu-cli");
    const unscopedCli = path.join(unscopedRepo, "dist", "cli.js");
    // 后缀边界：位于同包检出内、但只是以 "src/cli.ts" 或 "dist/cli.js" 结尾（xsrc/cli.ts、xdist/cli.js）的脚本必须拒绝
    const xbinRepo = path.join(dir, "xsrc-feishu-cli");
    const xbinGw = path.join(xbinRepo, "xsrc", "cli.ts");
    const xdistGw = path.join(xbinRepo, "xdist", "cli.js");
    // 符号链接规范化：spoof/ 自称同包检出，src/cli.ts 却是指向无关仓库脚本的软链，必须按真实路径判定后拒绝
    const spoofRepo = path.join(dir, "spoof");
    const decoyBinGwLink = path.join(spoofRepo, "src", "cli.ts");
    const decoyScript = path.join(dir, "decoy.mjs");
    for (const p of [
      otherGwCli,
      otherGwPkgCli,
      wtGwCli,
      wtGwPkgCli,
      standaloneGwCli,
      renamedCli,
      distInstalledCli,
      unscopedCli,
      xbinGw,
      xdistGw,
      decoyBinGwLink,
    ]) {
      fs.mkdirSync(path.dirname(p), { recursive: true });
    }
    const sleeperCode = "setInterval(() => undefined, 10_000);\n";
    fs.writeFileSync(path.join(otherRepo, "package.json"), JSON.stringify({ name: "other-app" }), "utf8");
    for (const p of [
      otherGwCli,
      otherGwPkgCli,
      otherPaCli,
      wtGwCli,
      wtGwPkgCli,
      standaloneGwCli,
      renamedCli,
      distInstalledCli,
      unscopedCli,
      xbinGw,
      xdistGw,
      decoyScript,
    ]) {
      fs.writeFileSync(p, sleeperCode, "utf8");
    }
    fs.writeFileSync(path.join(parentMonorepo, "package.json"), JSON.stringify({ name: "other-monorepo" }), "utf8");
    fs.writeFileSync(path.join(wtGwPkgDir, "package.json"), JSON.stringify({ name: "feishu-gateway" }), "utf8");
    fs.writeFileSync(path.join(standaloneGwRepo, "package.json"), JSON.stringify({ name: "feishu-gateway" }), "utf8");
    fs.writeFileSync(path.join(renamedRepo, "package.json"), JSON.stringify({ name: "@azhonglee/feishu-cli" }), "utf8");
    fs.writeFileSync(path.join(distInstalledRepo, "package.json"), JSON.stringify({ name: "@azhonglee/feishu-cli" }), "utf8");
    fs.writeFileSync(path.join(unscopedRepo, "package.json"), JSON.stringify({ name: "feishu-cli" }), "utf8");
    fs.writeFileSync(path.join(xbinRepo, "package.json"), JSON.stringify({ name: "@azhonglee/feishu-cli" }), "utf8");
    // 若后缀边界失效（按 "src/cli.ts" / "dist/cli.js" 截取），推算出的项目根会是 xsrc-feishu-cli/x：在那里也放一个同包 package.json，确保回归能被测出
    fs.mkdirSync(path.join(xbinRepo, "x"), { recursive: true });
    fs.writeFileSync(path.join(xbinRepo, "x", "package.json"), JSON.stringify({ name: "@azhonglee/feishu-cli" }), "utf8");
    fs.writeFileSync(path.join(spoofRepo, "package.json"), JSON.stringify({ name: "@azhonglee/feishu-cli" }), "utf8");
    fs.symlinkSync(otherPaCli, decoyBinGwLink);

    const procs: ReturnType<typeof spawn>[] = [];
    const launch = (cmd: string, args: string[], cwd?: string) => {
      const p = spawn(cmd, args, { cwd, stdio: "ignore" });
      procs.push(p);
      return p;
    };
    const nodeFlags = ["--experimental-strip-types", "--disable-warning=ExperimentalWarning"];
    const gwAbsOther = launch(process.execPath, [...nodeFlags, otherGwCli, "run"]);
    const gwRelOther = launch(process.execPath, [...nodeFlags, "src/gateway/cli.ts", "run"], otherRepo);
    const gwWorktreeAbs = launch(process.execPath, [...nodeFlags, wtGwCli, "run"]);
    const gwWorktreePkgAbs = launch(process.execPath, [...nodeFlags, wtGwPkgCli, "run"]);
    const gwOtherPkgAbs = launch(process.execPath, [...nodeFlags, otherGwPkgCli, "run"]);
    const gwStandaloneAbs = launch(process.execPath, [...nodeFlags, standaloneGwCli, "run"]);
    const gwStandaloneRel = launch(process.execPath, [...nodeFlags, "src/cli.ts", "run"], standaloneGwRepo);
    const gwRenamedAbs = launch(process.execPath, [...nodeFlags, renamedCli, "run"]);
    // cwd 选在 renamedRepo/src、argv 为 cli.ts：只有按 /proc/<pid>/cwd 解析才得到 renamedRepo/src/cli.ts（按测试进程 cwd 会得到无效路径）
    const gwRenamedRel = launch(process.execPath, [...nodeFlags, "cli.ts", "run"], path.join(renamedRepo, "src"));
    const gwDistAbs = launch(process.execPath, [distInstalledCli, "run"]);
    const gwDistRel = launch(process.execPath, ["cli.js", "run"], path.join(distInstalledRepo, "dist"));
    const gwUnscoped = launch(process.execPath, [unscopedCli, "run"]);
    const gwSpoofSymlink = launch(process.execPath, [...nodeFlags, decoyBinGwLink, "run"]);
    const gwXbin = launch(process.execPath, [...nodeFlags, xbinGw, "run"]);
    const gwXdist = launch(process.execPath, [xdistGw, "run"]);
    const decoyTrailingGw = launch(process.execPath, [decoyScript, "run", GW_CLI]);
    try {
      assert.equal(await waitUntil(() => procs.every((p) => p.pid !== undefined && isPidAlive(p.pid)), 5_000), true);
      // 只认 @azhonglee/feishu-cli 自身：精确 cliFile，或项目根 package.json 名为 @azhonglee/feishu-cli 的同包检出 / dist 安装
      assert.equal(isExpectedGatewayProcess(gwAbsOther.pid!), false);
      assert.equal(isExpectedGatewayProcess(gwAbsOther.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwAbsOther.pid!, otherGwCli), true, "精确 cliFile 仍放行");
      assert.equal(isExpectedGatewayProcess(gwRelOther.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwRelOther.pid!, otherGwCli), true);
      assert.equal(isExpectedGatewayProcess(gwWorktreeAbs.pid!, GW_CLI), false, "外部 monorepo 的 src/gateway/cli.ts 不应视为网关");
      assert.equal(isExpectedGatewayProcess(gwWorktreePkgAbs.pid!, GW_CLI), false, "非本包的子包不应视为网关");
      assert.equal(isExpectedGatewayProcess(gwOtherPkgAbs.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwStandaloneAbs.pid!, GW_CLI), false, "改名前的 feishu-gateway 包不再视为网关");
      assert.equal(isExpectedGatewayProcess(gwStandaloneAbs.pid!), false);
      assert.equal(isExpectedGatewayProcess(gwStandaloneRel.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwStandaloneRel.pid!), false);
      assert.equal(isExpectedGatewayProcess(gwRenamedAbs.pid!, GW_CLI), true, "其他同包源码检出（worktree）须视为同包");
      assert.equal(isExpectedGatewayProcess(gwRenamedAbs.pid!), true);
      assert.equal(isExpectedGatewayProcess(gwRenamedRel.pid!, GW_CLI), true, "同包检出的相对 argv 须经 /proc/<pid>/cwd 解析后放行");
      assert.equal(isExpectedGatewayProcess(gwRenamedRel.pid!), true);
      assert.equal(isExpectedGatewayProcess(gwDistAbs.pid!, GW_CLI), true, "npm 安装的 dist/cli.js 须视为同包");
      assert.equal(isExpectedGatewayProcess(gwDistAbs.pid!), true);
      assert.equal(isExpectedGatewayProcess(gwDistRel.pid!, GW_CLI), true, "dist/cli.js 相对 argv 经 /proc/<pid>/cwd 解析后放行");
      assert.equal(isExpectedGatewayProcess(gwDistRel.pid!), true);
      assert.equal(isExpectedGatewayProcess(gwUnscoped.pid!, GW_CLI), false, "无 scope 的 feishu-cli 包不得视为同包");
      assert.equal(isExpectedGatewayProcess(gwUnscoped.pid!), false);
      assert.equal(isExpectedGatewayProcess(gwSpoofSymlink.pid!), false);
      assert.equal(isExpectedGatewayProcess(gwSpoofSymlink.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwXbin.pid!), false, "xsrc/cli.ts 不满足 /src/cli.ts 路径边界");
      assert.equal(isExpectedGatewayProcess(gwXbin.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(gwXdist.pid!), false, "xdist/cli.js 不满足 /dist/cli.js 路径边界");
      assert.equal(isExpectedGatewayProcess(gwXdist.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(decoyTrailingGw.pid!, GW_CLI), false);
      assert.equal(isExpectedGatewayProcess(decoyTrailingGw.pid!), false);
    } finally {
      for (const p of procs) {
        if (p.exitCode === null) p.kill("SIGKILL");
      }
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("bin/feishu-cli gateway run/stop 以编译产物 dist/cli.js 运行常驻守护且不携带 --experimental-strip-types", async () => {
    const bin = path.join(PKG_ROOT, "bin", "feishu-cli");
    const distCli = path.join(PKG_ROOT, "dist", "cli.js");
    assert.ok(fs.existsSync(distCli), "需先执行 npm run build 生成 dist/cli.js");
    const dir = makeTmp("gw-bin-dist-");
    const dataDir = path.join(dir, "data");
    const sock = path.join(dir, "gw.sock");
    const cfgPath = path.join(dir, "gateway.yaml");
    fs.writeFileSync(
      cfgPath,
      YAML.stringify({
        data_dir: dataDir,
        listen: { socket: sock, socket_mode: "0600", host: "", port: 0 },
        allow_reply: false,
      }),
      "utf8",
    );
    const env: NodeJS.ProcessEnv = {
      ...process.env,
      HOME: dir,
      FEISHU_GW_CONFIG: cfgPath,
      FEISHU_GW_KEY: "",
      FEISHU_GW_READ_TOKEN: "",
      FEISHU_GW_REPLY_TOKEN: "",
      FEISHU_GW_LOCK: "",
      FEISHU_GW_LOG: "",
      FEISHU_GW_RESTART_DELAY_MS: "250",
    };
    const runBin = (args: string[]) => spawnSync(bin, args, { env, encoding: "utf8", timeout: 25_000 });
    try {
      const initRes = runBin(["gateway", "init", "--config", cfgPath]);
      assert.equal(initRes.status, 0, initRes.stderr);

      const runRes = runBin(["gateway", "run", "--config", cfgPath]);
      assert.equal(runRes.status, 0, `run failed: ${runRes.stdout}\n${runRes.stderr}`);

      const lockPid = readLockPid(path.join(dataDir, "daemon.lock"));
      assert.ok(lockPid && isPidAlive(lockPid), "supervisor 进程应存活");
      const supCmdline = fs.readFileSync(`/proc/${lockPid}/cmdline`, "utf8").split("\0").filter(Boolean);
      assert.ok(supCmdline.includes(distCli), `supervisor 应运行 dist/cli.js：${supCmdline.join(" ")}`);
      assert.equal(supCmdline.includes("--experimental-strip-types"), false, "dist 运行态不应带 --experimental-strip-types");

      const workers = findChildNodeWorkerPids(lockPid, "/dist/cli.js");
      assert.equal(workers.length, 1, "应存在 1 个 dist/cli.js worker 子进程");
      const workerCmdline = fs.readFileSync(`/proc/${workers[0]}/cmdline`, "utf8").split("\0").filter(Boolean);
      assert.equal(workerCmdline.includes("--experimental-strip-types"), false, "worker 运行态不应带 --experimental-strip-types");

      const stopRes = runBin(["gateway", "stop", "--config", cfgPath]);
      assert.equal(stopRes.status, 0, stopRes.stderr);
      assert.equal(isPidAlive(lockPid), false, "stop 后 supervisor 应退出");
    } finally {
      await stopGatewayDaemon({ dataDir, cliFile: distCli, env }).catch(() => undefined);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
