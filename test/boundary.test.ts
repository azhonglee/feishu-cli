/**
 * 仓库边界守卫（独立迁仓后由本仓自行校验）：
 *   1. src/ 与 test/ 的相对导入不得逃出仓库根目录；裸包名导入必须在 package.json 中声明；
 *   2. Node 内置模块必须带 `node:` 前缀；
 *   3. 客户端 SDK（src/client/index.ts）传递闭包不得触达网关服务端实现（server / service / store / feishu-web / daemon / cli / init / main），
 *      保证调用方以库方式导入客户端时不加载 Cookie、加密密钥与长连接代码。
 */
import assert from "node:assert/strict";
import { builtinModules } from "node:module";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const IMPORT_RE = /(?:^|\n)\s*(?:import|export)\s[^;]*?from\s+["']([^"']+)["']|(?:^|\n)\s*import\s+["']([^"']+)["']|import\(\s*["']([^"']+)["']\s*\)/g;

function listTs(dir: string): string[] {
  const out: string[] = [];
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) out.push(...listTs(p));
    else if (/\.tsx?$/.test(e.name)) out.push(p);
  }
  return out;
}

function importsOf(file: string): string[] {
  const src = fs.readFileSync(file, "utf8");
  return [...src.matchAll(IMPORT_RE)].map((m) => m[1] ?? m[2] ?? m[3] ?? "").filter(Boolean);
}

const files = [...listTs(path.join(ROOT, "src")), ...listTs(path.join(ROOT, "test"))];
const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, "package.json"), "utf8")) as {
  dependencies?: Record<string, string>;
  devDependencies?: Record<string, string>;
};
const declared = new Set([...Object.keys(pkg.dependencies ?? {}), ...Object.keys(pkg.devDependencies ?? {})]);
const builtins = new Set(builtinModules.filter((m) => !m.startsWith("_")));

test("相对导入不逃出仓库、裸包名均已声明、内置模块带 node: 前缀", () => {
  const problems: string[] = [];
  for (const file of files) {
    const rel = path.relative(ROOT, file);
    for (const spec of importsOf(file)) {
      if (spec.startsWith(".")) {
        const target = path.resolve(path.dirname(file), spec);
        if (!target.startsWith(ROOT + path.sep)) problems.push(`${rel}: 相对导入逃出仓库 ${spec}`);
        if (!/\.tsx?$/.test(spec) && !spec.endsWith(".json")) problems.push(`${rel}: 相对导入缺少 .ts 后缀 ${spec}`);
        continue;
      }
      if (spec.startsWith("node:")) continue;
      const base = spec.startsWith("@") ? spec.split("/").slice(0, 2).join("/") : spec.split("/")[0]!;
      if (builtins.has(base)) problems.push(`${rel}: Node 内置模块须带 node: 前缀 ${spec}`);
      else if (!declared.has(base)) problems.push(`${rel}: 未在 package.json 声明的依赖 ${spec}`);
    }
  }
  assert.deepEqual(problems, []);
});

test("客户端 SDK 传递闭包不触达网关服务端实现", () => {
  const forbidden = [/\/src\/server\.ts$/, /\/src\/service\.ts$/, /\/src\/store\.ts$/, /\/src\/feishu-web\//, /\/src\/daemon(-core)?\.ts$/, /\/src\/cli\.ts$/, /\/src\/init\.ts$/, /\/src\/main\.ts$/];
  const seen = new Set<string>();
  const stack = [path.join(ROOT, "src", "client", "index.ts")];
  const reached: string[] = [];
  while (stack.length) {
    const file = stack.pop()!;
    if (seen.has(file)) continue;
    seen.add(file);
    if (forbidden.some((re) => re.test(file))) reached.push(path.relative(ROOT, file));
    for (const spec of importsOf(file)) {
      if (spec.startsWith(".")) stack.push(path.resolve(path.dirname(file), spec));
    }
  }
  assert.deepEqual(reached, [], "src/client/index.ts 的传递闭包不得包含服务端实现");
  assert.ok(seen.size > 5, "闭包解析异常（未遍历到客户端模块）");
});

const SKIP_DIRS = new Set(["node_modules", "dist", ".git", ".worktrees", ".data", "feishu-im-resources"]);

function listAllFiles(rootDir: string): string[] {
  if (!fs.existsSync(rootDir)) return [];
  const out: string[] = [];
  const stack = [rootDir];
  while (stack.length) {
    const dir = stack.pop()!;
    for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
      const p = path.join(dir, e.name);
      if (e.isDirectory()) {
        if (!SKIP_DIRS.has(e.name)) stack.push(p);
      } else {
        out.push(p);
      }
    }
  }
  return out;
}

test("后台常驻内核只来自依赖包 daemon-core（npm 版本或固定 git tag），禁止恢复本地副本", () => {
  const copies = listAllFiles(ROOT).filter((f) => /^daemon-core\.(?:[cm]?[jt]s)$/.test(path.basename(f)));
  assert.deepEqual(copies.map((f) => path.relative(ROOT, f)), [], "内核改动去 azhonglee/daemon-core 提交并发布后再升级依赖");
  assert.match(
    pkg.dependencies?.["daemon-core"] ?? "",
    /^(?:\^|~)?\d+\.\d+\.\d+$|^git\+https:\/\/github\.com\/azhonglee\/daemon-core\.git#v\d+\.\d+\.\d+$/,
  );
});
