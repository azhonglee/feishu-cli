// 发布前门禁：确保发往 npm registry 的包在 dependencies / optionalDependencies 中不含 git、file、url 等非 registry 依赖，
// 且 package-lock.json 中对应生产依赖的 resolved 均指向 https://registry.npmjs.org/。
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SEMVER_PART = "(?:[~^]|>=?|<=?)?\\d+\\.\\d+\\.\\d+(?:-[0-9A-Za-z.-]+)?";
const ALLOWED_NPM_RANGE_RE = new RegExp(`^${SEMVER_PART}(?:\\s+${SEMVER_PART})?$`);
const REGISTRY_PREFIX = "https://registry.npmjs.org/";

export function validatePublishDeps(pkg, lock) {
  const problems = [];
  for (const field of ["dependencies", "optionalDependencies"]) {
    const deps = pkg?.[field];
    if (!deps || typeof deps !== "object") continue;
    for (const [name, spec] of Object.entries(deps)) {
      if (typeof spec !== "string" || !ALLOWED_NPM_RANGE_RE.test(spec.trim())) {
        problems.push(`${field}.${name}: 仅允许合法 npm semver 版本范围，当前为 ${JSON.stringify(spec)}`);
        continue;
      }
      const lockEntry = lock?.packages?.[`node_modules/${name}`];
      const resolved = lockEntry?.resolved;
      if (typeof resolved !== "string" || !resolved.startsWith(REGISTRY_PREFIX)) {
        problems.push(
          `package-lock.json[node_modules/${name}].resolved 必须来自 ${REGISTRY_PREFIX}，当前为 ${JSON.stringify(resolved ?? null)}`,
        );
      }
    }
  }
  return problems;
}

const isDirectMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isDirectMain) {
  const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
  const pkg = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
  const lock = JSON.parse(fs.readFileSync(path.join(root, "package-lock.json"), "utf8"));
  const problems = validatePublishDeps(pkg, lock);
  if (problems.length) {
    console.error(`发布依赖检查未通过（禁止带非 npm registry 依赖发包）：\n- ${problems.join("\n- ")}`);
    process.exit(1);
  }
  console.log("发布依赖检查通过（所有生产依赖均指向 npm 官方 registry）");
}
