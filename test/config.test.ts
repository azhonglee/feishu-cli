import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  defaultPwClientConfigPath,
  ensurePwClientConfigFile,
  loadPwClientConfig,
  PwClientConfigSchema,
} from "../src/client/config.ts";
import { defaultGatewayConfigPath, expandHomePath, loadGatewayConfig } from "../src/config.ts";
import { initGateway } from "../src/init.ts";

describe("feishu-cli gateway config & init", () => {
  it("defaultGatewayConfigPath / loadGatewayConfig: 统一遵循 env.HOME 与 ~/ 展开，默认 ~/.feishu-gateway/gateway.yaml", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fgw-cfg-"));
    try {
      const fakeHome = path.join(tmp, "home");
      const expectedDefault = path.join(fakeHome, ".feishu-gateway", "gateway.yaml");

      assert.equal(defaultGatewayConfigPath({ homeDir: fakeHome, env: {} }), expectedDefault);
      assert.equal(defaultGatewayConfigPath({ env: { HOME: fakeHome } }), expectedDefault);
      assert.equal(expandHomePath("~", { HOME: fakeHome }), fakeHome);
      assert.equal(expandHomePath("~/custom/gateway.yaml", { HOME: fakeHome }), path.join(fakeHome, "custom", "gateway.yaml"));
      assert.equal(
        defaultGatewayConfigPath({ env: { HOME: fakeHome, FEISHU_GW_CONFIG: "~/custom/gateway.yaml" } }),
        path.join(fakeHome, "custom", "gateway.yaml"),
      );

      // 不修改 process.env.HOME，仅通过 opts.env.HOME 也能把默认 dataDir 与 socketPath 解析到隔离家目录
      const loaded = loadGatewayConfig(undefined, { required: false, env: { HOME: fakeHome } });
      assert.equal(loaded.file, expectedDefault);
      assert.equal(loaded.dataDir, path.join(fakeHome, ".feishu-gateway"));
      assert.equal(loaded.socketPath, path.join(fakeHome, ".feishu-gateway", "run", "gateway.sock"));
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("initGateway reads gateway.example.yaml template and expands ~/ in configPath", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fgw-init-"));
    const prevHome = process.env.HOME;
    try {
      const fakeHome = path.join(tmp, "home");
      fs.mkdirSync(fakeHome, { recursive: true });
      process.env.HOME = fakeHome;
      const res = initGateway({ configPath: "~/custom/gateway.yaml" });
      const expectedPath = path.join(fakeHome, "custom", "gateway.yaml");
      assert.equal(res.configStatus, "created");
      assert.equal(res.configFile, expectedPath);
      const created = fs.readFileSync(expectedPath, "utf8");
      const template = fs.readFileSync(new URL("../gateway.example.yaml", import.meta.url), "utf8");
      assert.equal(created, template);
    } finally {
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("客户端配置：统一遵循 env.HOME 与 ~/ 展开，支持 ensurePwClientConfigFile 原子 0600 初始化，忽略历史 FEISHU_CONFIG", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fcli-client-cfg-"));
    try {
      const legacy = path.join(tmp, "feishu.yaml");
      fs.writeFileSync(legacy, "data_dir: /should/not/be/used\n", "utf8");
      const fakeHome = path.join(tmp, "home");
      const expectedDefault = path.join(fakeHome, ".feishu-cli", "client.yaml");
      assert.equal(defaultPwClientConfigPath({ HOME: fakeHome }), expectedDefault);
      assert.equal(defaultPwClientConfigPath({ HOME: fakeHome, FEISHU_CONFIG: legacy }), expectedDefault, "FEISHU_CONFIG 不再生效");
      assert.equal(
        defaultPwClientConfigPath({ HOME: fakeHome, FEISHU_GW_CLIENT_CONFIG: "~/alt/client.yaml", FEISHU_CONFIG: legacy }),
        path.join(fakeHome, "alt", "client.yaml"),
      );

      // 不改 process.env.HOME，仅传 opts.env.HOME：file 与 dataDir 均落在隔离家目录
      const loaded = loadPwClientConfig(undefined, { env: { HOME: fakeHome, FEISHU_CONFIG: legacy } });
      assert.equal(loaded.file, expectedDefault);
      assert.equal(loaded.dataDir, path.join(fakeHome, ".feishu-cli"));

      // ensurePwClientConfigFile 首次创建 0600 client.yaml，再次调用幂等复用且不覆盖
      assert.equal(ensurePwClientConfigFile(expectedDefault), "created");
      const st = fs.statSync(expectedDefault);
      assert.equal(st.mode & 0o777, 0o600);
      const template = fs.readFileSync(new URL("../client.example.yaml", import.meta.url), "utf8");
      assert.equal(fs.readFileSync(expectedDefault, "utf8"), template);
      fs.writeFileSync(expectedDefault, `${template}\n# custom-marker\n`, "utf8");
      assert.equal(ensurePwClientConfigFile(expectedDefault), "reused");
      assert.match(fs.readFileSync(expectedDefault, "utf8"), /# custom-marker/);

      assert.equal(PwClientConfigSchema.parse({}).data_dir, "~/.feishu-cli");
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
