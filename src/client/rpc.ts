import { z } from "zod";
import { GATEWAY_MIN_COMPATIBLE_PROTOCOL, GATEWAY_PROTOCOL_VERSION } from "../protocol.ts";
import {
  inspectPersonalWebDenyChats,
  inspectPersonalWebGateway,
  PersonalWebBridge,
  unbindPersonalWebAccount,
  type PersonalWebContextParticipants,
  type PersonalWebHost,
  type PersonalWebImageRef,
} from "./bridge.ts";
import type { KvStore } from "./kv.ts";
import { readGatewayYamlReadOnly } from "./setup.ts";

/**
 * `feishu-cli rpc <method>` 机器接口契约版本：供外部宿主以子进程方式集成（参数为 stdin JSON，结果为 JSON 信封）。
 * 仅在不兼容变更（删除方法、改参数/返回语义）时递增；新增方法或可选字段不递增。
 * v2：移除一次性迁移方法 `state_import`。
 */
export const PW_RPC_CONTRACT_VERSION = 2;

export const PW_RPC_METHODS = [
  "version",
  "status",
  "reply",
  "react_add",
  "react_delete",
  "is_denied",
  "context",
  "images",
  "inspect",
  "unbind",
  "discover",
] as const;
export type PwRpcMethod = (typeof PW_RPC_METHODS)[number];

const MentionSchema = z.object({ id: z.string(), name: z.string() });
const AnchorSchema = z
  .object({
    conversationId: z.string(),
    messageId: z.string(),
    rootId: z.string().optional(),
    parentId: z.string().optional(),
    threadId: z.string().optional(),
    position: z.number().optional(),
  })
  .passthrough();
const ReactArgsSchema = z.object({
  chat_id: z.string().min(1),
  message_id: z.string().min(1),
  reaction_type: z.string().min(1),
  conv_name: z.string().optional(),
});

/** 宿主额外排除/静音规则（与本地 deny_chats 合并，既用于本地 fail-closed 判定，也随写请求交网关二次核验）。 */
const ExtraDenySchema = z
  .object({ rules: z.array(z.string()).default([]), exact_names: z.array(z.string()).default([]) })
  .optional();

const Schemas = {
  version: z.object({}).passthrough(),
  status: z.object({}).passthrough(),
  reply: z.object({
    chat_id: z.string().min(1),
    message_id: z.string().min(1),
    root_id: z.string().optional(),
    text: z.string(),
    format: z.enum(["text", "markdown"]).optional(),
    mentions: z.array(MentionSchema).optional(),
    in_thread: z.boolean().optional(),
    cid: z.string().min(1),
    extra_deny: ExtraDenySchema,
  }),
  react_add: ReactArgsSchema.extend({ extra_deny: ExtraDenySchema }),
  react_delete: ReactArgsSchema.extend({ extra_deny: ExtraDenySchema }),
  is_denied: z.object({ chat_id: z.string().min(1), conv_name: z.string().default("") }),
  context: z.object({
    conv: z.string(),
    conv_name: z.string(),
    exclude_obs_id: z.string().optional(),
    anchor: AnchorSchema.optional(),
    sinceMs: z.number().optional(),
    sinceIds: z.array(z.string()).optional(),
    thread_context_limit: z.number().int().min(0).max(50).optional(),
    extra_deny: ExtraDenySchema,
  }),
  images: z.object({
    refs: z.array(z.record(z.string(), z.unknown())),
    chatId: z.string().optional(),
    convName: z.string().optional(),
    outDir: z.string().min(1),
    maxImages: z.number().int().positive().optional(),
    maxTotalBytes: z.number().int().positive().optional(),
  }),
  inspect: z.object({ timeoutMs: z.number().int().positive().optional() }),
  unbind: z.object({}).passthrough(),
  discover: z.object({ gatewayConfig: z.string().optional() }),
} satisfies Record<PwRpcMethod, z.ZodType>;


export interface PwRpcContext {
  host: PersonalWebHost;
  kv: KvStore;
  env?: NodeJS.ProcessEnv;
}

/**
 * 执行一次 rpc 调用。返回值即 JSON 信封的 `data`；抛出的错误由 CLI 统一转成 `{ ok: false, error: { code, permanent, message } }`。
 * 写操作（reply / react_*）沿用 PersonalWebBridge 的全部受控语义：deny 规则 fail-closed、写前协议复核、cid 幂等与回读校验。
 */
export async function handlePwRpc(method: string, rawParams: unknown, ctx: PwRpcContext): Promise<unknown> {
  if (!(PW_RPC_METHODS as readonly string[]).includes(method)) {
    throw new Error(`未知 rpc 方法：${method}（支持：${PW_RPC_METHODS.join(" / ")}）`);
  }
  const m = method as PwRpcMethod;
  const parsed = Schemas[m].safeParse(rawParams ?? {});
  if (!parsed.success) throw new Error(`rpc ${m} 参数校验失败：${z.prettifyError(parsed.error)}`);
  const { extra_deny: extraDeny, thread_context_limit: threadContextLimit, ...rest } = parsed.data as {
    extra_deny?: { rules: string[]; exact_names: string[] };
    thread_context_limit?: number;
  };
  const p = rest as never;
  const extraRules = extraDeny ? { rules: extraDeny.rules, exactNames: extraDeny.exact_names } : undefined;
  const host: PersonalWebHost = {
    ...ctx.host,
    ...(threadContextLimit !== undefined ? { getConfig: () => ({ ...ctx.host.getConfig(), threadContextLimit }) } : {}),
    ...(extraRules ? { extraClientDeny: () => extraRules } : {}),
  };
  // 额外规则的会话级判定由宿主在调用前完成（宿主持有完整的跨域排除/静音状态）；此处仅随写请求交网关二次核验
  const bridge = () => new PersonalWebBridge(host, { onNeedsLogin: () => undefined, onAlert: ctx.host.onAlert });

  switch (m) {
    case "version":
      return {
        rpc_contract: PW_RPC_CONTRACT_VERSION,
        protocol_version: GATEWAY_PROTOCOL_VERSION,
        min_compatible_protocol: GATEWAY_MIN_COMPATIBLE_PROTOCOL,
        methods: PW_RPC_METHODS,
      };
    case "status":
      return bridge().status();
    case "reply":
      return await bridge().sendVerifiedReply(p);
    case "react_add":
      return { sent: await bridge().sendReaction(p) };
    case "react_delete":
      await bridge().deleteReaction(p);
      return { deleted: true };
    case "is_denied": {
      const { chat_id, conv_name } = p as { chat_id: string; conv_name: string };
      const b = bridge();
      await b.refreshOpenGroupDenyNames().catch(() => undefined);
      return { denied: b.isChatDeniedWithKnownName(chat_id, conv_name) };
    }
    case "context": {
      let latestMs = 0;
      let latestIds: string[] = [];
      let imageRefs: PersonalWebImageRef[] = [];
      let participants: PersonalWebContextParticipants | undefined;
      const text = await bridge().readRecentContext({
        ...(p as object as { conv: string; conv_name: string }),
        onLatestMs: (ms: number, ids?: string[]) => {
          latestMs = ms;
          latestIds = ids ?? [];
        },
        onImageRefs: (refs: PersonalWebImageRef[]) => {
          imageRefs = refs;
        },
        onParticipants: (p: PersonalWebContextParticipants) => {
          participants = p;
        },
      } as never);
      return { text, latestMs, latestIds, imageRefs, ...(participants ? { participants } : {}) };
    }
    case "images": {
      const { refs, ...opts } = p as { refs: PersonalWebImageRef[]; outDir: string };
      return { images: await bridge().downloadImages(refs, opts) };
    }
    case "inspect": {
      const res = await inspectPersonalWebGateway(ctx.host, { env: ctx.env, timeoutMs: (p as { timeoutMs?: number }).timeoutMs });
      const denyChats = await inspectPersonalWebDenyChats(ctx.host, { timeoutMs: (p as { timeoutMs?: number }).timeoutMs });
      // 绝不回传 resolved（含令牌值），仅输出脱敏的体检结论与令牌来源
      return {
        personalWeb: res.personalWeb,
        boundary: res.boundary,
        denyChats,
        endpointLabel: res.resolved?.endpointLabel ?? "",
        readTokenSource: res.resolved?.readTokenSource ?? "none",
        replyTokenSource: res.resolved?.replyTokenSource ?? "none",
      };
    }
    case "unbind":
      return unbindPersonalWebAccount(ctx.kv);
    case "discover":
      return readGatewayYamlReadOnly((p as { gatewayConfig?: string }).gatewayConfig, ctx.env ?? process.env);
  }
}
