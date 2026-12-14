/**
 * 网关协议版本握手：服务端声明版本，客户端（src/client/）按兼容区间 fail-closed。
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  checkGatewayProtocolCompat,
  GATEWAY_MIN_COMPATIBLE_PROTOCOL,
  GATEWAY_PROTOCOL_VERSION,
} from "../src/client/index.ts";

test("checkGatewayProtocolCompat：版本一致时兼容", () => {
  assert.deepEqual(checkGatewayProtocolCompat({ protocol_version: GATEWAY_PROTOCOL_VERSION, min_client_protocol: GATEWAY_MIN_COMPATIBLE_PROTOCOL }), {
    ok: true,
    serverVersion: GATEWAY_PROTOCOL_VERSION,
  });
});

test("checkGatewayProtocolCompat：网关要求更高的客户端版本时 fail-closed", () => {
  const r = checkGatewayProtocolCompat({ protocol_version: GATEWAY_PROTOCOL_VERSION + 1, min_client_protocol: GATEWAY_PROTOCOL_VERSION + 1 });
  assert.equal(r.ok, false);
  assert.match(!r.ok ? r.reason : "", /客户端协议版本/);
});

test("checkGatewayProtocolCompat：网关版本低于客户端可兼容下限时 fail-closed；非法字段 fail-closed", () => {
  const r = checkGatewayProtocolCompat({ protocol_version: 1, min_client_protocol: 1 }, { version: 3, minServer: 2 });
  assert.equal(r.ok, false);
  assert.match(!r.ok ? r.reason : "", /网关协议版本 1 过旧/);
  // 字段非法或缺失：一律 fail-closed（不再把缺字段的旧网关当作 v1）
  assert.equal(checkGatewayProtocolCompat({ protocol_version: -5 as number }).ok, false);
  assert.equal(checkGatewayProtocolCompat({ protocol_version: 1, min_client_protocol: 1.5 as number }).ok, false);
  assert.equal(checkGatewayProtocolCompat({ protocol_version: "1" as unknown as number }).ok, false);
  assert.equal(checkGatewayProtocolCompat({ protocol_version: null as unknown as number }).ok, false);
  assert.equal(checkGatewayProtocolCompat({}).ok, false);
  assert.equal(checkGatewayProtocolCompat({ protocol_version: 1 }).ok, false, "缺 min_client_protocol 同样拒绝");
});
