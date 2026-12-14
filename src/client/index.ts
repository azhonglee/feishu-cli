/*
 * feishu-cli 客户端 SDK（以库方式集成时唯一允许导入的入口；传递闭包由 test/boundary.test.ts 守卫）。
 * 与网关服务端同包发布、共用同一份协议源码（protocol.ts / client.ts），协议升级时客户端随网关一起演进；
 * 传递闭包禁止触达服务端实现（server / service / store / feishu-web / daemon / cli / main）。
 */

// 协议与底层客户端（单一事实源）
export * from "../protocol.ts";
export { FeishuGatewayClient, type FeishuGatewayClientOptions, type StreamEventsOptions } from "../client.ts";
export { defaultGatewayConfigPath, expandHomePath, GatewayConfigSchema, loadGatewayConfig, type GatewayConfig } from "../config.ts";

// 客户端连接配置
export * from "./config.ts";

// 个人 Web 桥接（游标消费、受控回复、deny 规则、体检）与 Agent 策略
export * from "./bridge.ts";
export * from "./agent-policy.ts";
export * from "./setup.ts";

// 本地键值存储与客户端命令
export { MemoryKvStore, SqliteKvStore, type KvStore } from "./kv.ts";
export { createLarkChatNameResolver } from "./lark-chat-name.ts";
export { scrubPersonalWebEnv, STATIC_SCRUBBED_ENV_KEYS } from "./util.ts";
export { CLIENT_COMMAND_USAGE, runClientCommand } from "./run.ts";
export { CliOperationError, handleClientCommand, type ClientCommandContext } from "./commands.ts";
