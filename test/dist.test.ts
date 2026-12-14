/*
 * npm 发布产物、依赖门禁与全局安装态端到端验证：
 *   1. package.json 具备完整的 scoped public 发布元信息、exports、bin、files 与 prepublishOnly 门禁；
 *   2. scripts/check-publish-deps.mjs 拒绝所有非 npm registry 依赖（git+、git://、ssh://、github:、file:、shorthand、非官方 resolved）；
 *   3. dist/index.js 与 dist/client/index.js 的运行时导出与 src/ 完全一致且具备类型声明；
 *   4. 将 dist + bin 模拟安装进 node_modules/@azhonglee/feishu-cli/ 后，在全新 HOME 下完整跑通
 *      gateway init → gateway run → setup（自动创建 ~/.feishu-cli/client.yaml）→ status --json → gateway stop，
 *      不触发 Node 的 ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING。
 */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const LINUX_DAEMON_SUPPORTED =
  process.platform === "linux" && fs.existsSync("/proc/self") && spawnSync("sh", ["-c", "command -v flock"]).status === 0;

describe("dist & npm package contract", () => {
  it("package.json 具备正确的 scoped 包名、public 发布配置、exports、bin、files 与 prepublishOnly 门禁", () => {
    const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, "package.json"), "utf8")) as {
      name: string;
      publishConfig?: { access?: string };
      repository?: { type?: string; url?: string };
      bin?: Record<string, string>;
      exports?: Record<string, { types?: string; default?: string } | string>;
      files?: string[];
      scripts?: Record<string, string>;
    };
    assert.equal(pkg.name, "@azhonglee/feishu-cli");
    assert.deepEqual(pkg.publishConfig, { access: "public" });
    assert.equal(pkg.repository?.url, "git+https://github.com/azhonglee/feishu-cli.git");
    assert.deepEqual(pkg.bin, { "feishu-cli": "bin/feishu-cli" });
    assert.deepEqual(pkg.exports?.["."], { types: "./dist/index.d.ts", default: "./dist/index.js" });
    assert.deepEqual(pkg.exports?.["./client"], { types: "./dist/client/index.d.ts", default: "./dist/client/index.js" });
    assert.deepEqual(pkg.files, ["dist", "bin", "gateway.example.yaml", "client.example.yaml", "skills"]);
    assert.match(pkg.scripts?.prepublishOnly ?? "", /check:publish-deps/);
    assert.match(pkg.scripts?.["release:check"] ?? "", /check:publish-deps/);
    const binFile = path.join(ROOT, "bin", "feishu-cli");
    assert.ok((fs.statSync(binFile).mode & 0o111) !== 0, "bin/feishu-cli 须具备可执行位");
  });

  it("check-publish-deps 拦截所有非 npm registry 依赖，放行合法 semver + 官方 registry resolved", async () => {
    const checkerPath = path.join(ROOT, "scripts", "check-publish-deps.mjs");
    const { validatePublishDeps } = (await import(pathToFileURL(checkerPath).href)) as {
      validatePublishDeps: (pkg: unknown, lock: unknown) => string[];
    };
    const okPkg = {
      dependencies: { "daemon-core": "^0.3.0", zod: "~4.1.12" },
      optionalDependencies: { opt: "1.2.3-rc.1" },
    };
    const okLock = {
      packages: {
        "node_modules/daemon-core": { resolved: "https://registry.npmjs.org/daemon-core/-/daemon-core-0.3.0.tgz" },
        "node_modules/zod": { resolved: "https://registry.npmjs.org/zod/-/zod-4.1.12.tgz" },
        "node_modules/opt": { resolved: "https://registry.npmjs.org/opt/-/opt-1.2.3-rc.1.tgz" },
      },
    };
    assert.deepEqual(validatePublishDeps(okPkg, okLock), []);

    for (const badSpec of [
      "git+https://github.com/azhonglee/daemon-core.git#v0.3.0",
      "git+ssh://git@github.com/azhonglee/daemon-core.git#v0.3.0",
      "git://github.com/azhonglee/daemon-core.git",
      "ssh://git@github.com/azhonglee/daemon-core.git",
      "github:azhonglee/daemon-core#v0.3.0",
      "azhonglee/daemon-core#v0.3.0",
      "file:../daemon-core",
      "workspace:*",
    ]) {
      const probs = validatePublishDeps({ dependencies: { "daemon-core": badSpec } }, okLock);
      assert.ok(probs.length > 0, `应拒绝非 npm 依赖：${badSpec}`);
    }

    const badLock = validatePublishDeps(
      { dependencies: { "daemon-core": "^0.3.0" } },
      { packages: { "node_modules/daemon-core": { resolved: "git+https://github.com/azhonglee/daemon-core.git#abc" } } },
    );
    assert.ok(badLock.length > 0, "应拒绝 lockfile 中非官方 registry 的 resolved");
  });

  it("dist/index.js 与 dist/client/index.js 与源码导出一致且存在类型声明", async () => {
    const distRootPath = path.join(ROOT, "dist", "index.js");
    const distClientPath = path.join(ROOT, "dist", "client", "index.js");
    assert.ok(fs.existsSync(distRootPath), "缺少 dist/index.js，请先执行 npm run build");
    assert.ok(fs.existsSync(distClientPath), "缺少 dist/client/index.js，请先执行 npm run build");

    const srcRoot = await import("../src/index.ts");
    const distRoot = (await import(pathToFileURL(distRootPath).href)) as Record<string, unknown>;
    assert.deepEqual(Object.keys(distRoot).sort(), Object.keys(srcRoot).sort());
    assert.ok(fs.existsSync(path.join(ROOT, "dist", "index.d.ts")));

    const srcClient = await import("../src/client/index.ts");
    const distClient = (await import(pathToFileURL(distClientPath).href)) as Record<string, unknown>;
    assert.deepEqual(Object.keys(distClient).sort(), Object.keys(srcClient).sort());
    assert.ok(fs.existsSync(path.join(ROOT, "dist", "client", "index.d.ts")));
    assert.ok(fs.existsSync(path.join(ROOT, "dist", "cli.js")));
    assert.ok(fs.existsSync(path.join(ROOT, "dist", "main.js")));
  });

  it("模拟安装到 node_modules/@azhonglee/feishu-cli 后可从零 HOME 跑通完整快速开始流程", () => {
    assert.ok(fs.existsSync(path.join(ROOT, "dist", "cli.js")), "缺少 dist/cli.js，请先执行 npm run build");
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fcli-npm-install-"));
    const fakeHome = path.join(tmp, "home");
    fs.mkdirSync(fakeHome, { recursive: true });
    const installedDir = path.join(tmp, "node_modules", "@azhonglee", "feishu-cli");
    fs.mkdirSync(installedDir, { recursive: true });
    fs.copyFileSync(path.join(ROOT, "package.json"), path.join(installedDir, "package.json"));
    fs.copyFileSync(path.join(ROOT, "gateway.example.yaml"), path.join(installedDir, "gateway.example.yaml"));
    fs.copyFileSync(path.join(ROOT, "client.example.yaml"), path.join(installedDir, "client.example.yaml"));
    fs.cpSync(path.join(ROOT, "bin"), path.join(installedDir, "bin"), { recursive: true });
    fs.cpSync(path.join(ROOT, "dist"), path.join(installedDir, "dist"), { recursive: true });
    // 复用当前 worktree 的依赖树，验证在真实 node_modules 路径下执行编译产物
    fs.symlinkSync(path.join(ROOT, "node_modules"), path.join(installedDir, "node_modules"));
    const globalBin = path.join(tmp, "bin", "feishu-cli");
    fs.mkdirSync(path.dirname(globalBin), { recursive: true });
    fs.symlinkSync(path.join(installedDir, "bin", "feishu-cli"), globalBin);

    const env: NodeJS.ProcessEnv = {
      ...process.env,
      HOME: fakeHome,
      FEISHU_GW_CONFIG: "",
      FEISHU_GW_CLIENT_CONFIG: "",
      FEISHU_GW_KEY: "",
      FEISHU_GW_READ_TOKEN: "",
      FEISHU_GW_REPLY_TOKEN: "",
      FEISHU_GW_LOCK: "",
      FEISHU_GW_LOG: "",
    };
    const runGlobal = (args: string[]) => spawnSync(globalBin, args, { env, encoding: "utf8", timeout: 25_000 });
    try {
      const mainHelp = runGlobal(["--help"]);
      assert.equal(mainHelp.status, 0, mainHelp.stderr);
      assert.match(mainHelp.stdout, /feishu-cli/);
      assert.match(mainHelp.stdout, /~\/\.feishu-cli\/client\.yaml/);

      const gwHelp = runGlobal(["gateway", "--help"]);
      assert.equal(gwHelp.status, 0, gwHelp.stderr);
      assert.match(gwHelp.stdout, /gateway/);

      if (!LINUX_DAEMON_SUPPORTED) return;

      // 全新 HOME 下无需手建任何 yaml：gateway init → gateway run → setup → status --json → gateway stop
      const initRes = runGlobal(["gateway", "init"]);
      assert.equal(initRes.status, 0, `gateway init failed: ${initRes.stdout}\n${initRes.stderr}`);
      assert.ok(fs.existsSync(path.join(fakeHome, ".feishu-gateway", "gateway.yaml")));

      const runRes = runGlobal(["gateway", "run"]);
      assert.equal(runRes.status, 0, `gateway run failed: ${runRes.stdout}\n${runRes.stderr}`);

      const setupRes = runGlobal(["setup"]);
      assert.equal(setupRes.status, 0, `setup failed: ${setupRes.stdout}\n${setupRes.stderr}`);
      const clientCfg = path.join(fakeHome, ".feishu-cli", "client.yaml");
      assert.ok(fs.existsSync(clientCfg), "setup 应在全新 HOME 自动创建 ~/.feishu-cli/client.yaml");
      assert.equal(fs.statSync(clientCfg).mode & 0o777, 0o600);

      const statusRes = runGlobal(["status", "--json"]);
      assert.equal(statusRes.status, 0, `status failed: ${statusRes.stdout}\n${statusRes.stderr}`);
      const parsed = JSON.parse(statusRes.stdout) as { ok?: boolean; data?: { personalWeb?: { status?: string; detail?: string } } };
      assert.equal(parsed.ok, true);
      assert.equal(parsed.data?.personalWeb?.status, "warn");
      assert.match(parsed.data?.personalWeb?.detail ?? "", /未登录|扫码/);

      const stopRes = runGlobal(["gateway", "stop"]);
      assert.equal(stopRes.status, 0, `gateway stop failed: ${stopRes.stdout}\n${stopRes.stderr}`);
    } finally {
      if (LINUX_DAEMON_SUPPORTED) runGlobal(["gateway", "stop"]);
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
