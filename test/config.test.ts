import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { defaultPwClientConfigPath, loadPwClientConfig, PwClientConfigSchema } from "../src/client/config.ts";
import { defaultGatewayConfigPath } from "../src/config.ts";
import { initGateway } from "../src/init.ts";

describe("feishu-cli gateway config & init", () => {
  it("defaultGatewayConfigPath: FEISHU_GW_CONFIG > 安装目录 gateway.yaml，不再回退到任何上级仓库的 gateway.yaml", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fgw-cfg-"));
    try {
      const monoRoot = path.join(tmp, "parent-monorepo");
      const pkgRoot = path.join(monoRoot, "packages", "feishu-gateway");
      fs.mkdirSync(pkgRoot, { recursive: true });
      const pkgCfg = path.join(pkgRoot, "gateway.yaml");

      assert.equal(defaultGatewayConfigPath({ pkgRoot, env: {} }), pkgCfg);
      // 即使上级目录存在其他仓库（package.json + gateway.yaml），也不读取
      fs.writeFileSync(path.join(monoRoot, "gateway.yaml"), "allow_reply: false\n", "utf8");
      fs.writeFileSync(path.join(monoRoot, "package.json"), JSON.stringify({ name: "other-monorepo" }), "utf8");
      assert.equal(defaultGatewayConfigPath({ pkgRoot, env: {} }), pkgCfg);

      const explicit = path.join(tmp, "custom.yaml");
      assert.equal(defaultGatewayConfigPath({ pkgRoot, env: { FEISHU_GW_CONFIG: explicit } }), explicit);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("initGateway reads gateway.example.yaml template", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fgw-init-"));
    const prevHome = process.env.HOME;
    try {
      const cfgPath = path.join(tmp, "gateway.yaml");
      const fakeHome = path.join(tmp, "home");
      fs.mkdirSync(fakeHome, { recursive: true });
      process.env.HOME = fakeHome;
      const res = initGateway({ configPath: cfgPath });
      assert.equal(res.configStatus, "created");
      const created = fs.readFileSync(cfgPath, "utf8");
      const template = fs.readFileSync(new URL("../gateway.example.yaml", import.meta.url), "utf8");
      assert.equal(created, template);
    } finally {
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("客户端配置：只认 FEISHU_GW_CLIENT_CONFIG 与安装目录 client.yaml（忽略历史 FEISHU_CONFIG），默认 data_dir 为 ~/.feishu-cli", () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "fcli-client-cfg-"));
    try {
      const legacy = path.join(tmp, "feishu.yaml");
      fs.writeFileSync(legacy, "data_dir: /should/not/be/used\n", "utf8");
      const installDefault = defaultPwClientConfigPath({});
      assert.equal(path.basename(installDefault), "client.yaml");
      assert.equal(defaultPwClientConfigPath({ FEISHU_CONFIG: legacy }), installDefault, "FEISHU_CONFIG 不再生效");
      const explicit = path.join(tmp, "client.yaml");
      assert.equal(defaultPwClientConfigPath({ FEISHU_GW_CLIENT_CONFIG: explicit, FEISHU_CONFIG: legacy }), explicit);
      // FEISHU_CONFIG 也不再让缺失的配置文件变成必填（HOME 指向临时目录，默认 data_dir 不落到真实家目录）
      const prevHome = process.env.HOME;
      process.env.HOME = tmp;
      try {
        const loaded = loadPwClientConfig(path.join(tmp, "missing.yaml"), { env: { FEISHU_CONFIG: legacy } });
        assert.equal(loaded.dataDir, path.join(tmp, ".feishu-cli"));
      } finally {
        if (prevHome === undefined) delete process.env.HOME;
        else process.env.HOME = prevHome;
      }

      assert.equal(PwClientConfigSchema.parse({}).data_dir, "~/.feishu-cli");
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
