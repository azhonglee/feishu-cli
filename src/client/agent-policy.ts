import type { GatewayMention } from "../protocol.ts";

/*
 * 个人 Web Agent 约定（策略层，与网关传输层 bridge.ts 解耦）：
 *   - Agent 触发识别：仅本人消息，开头 `@自己`（可带 `/pa`）或全局角色命令 `/do` `/dev` `/debug` `/review`；
 *   - AI 回复尾标识别：带尾标的消息视为代答回流，不再触发（防自触发循环）；
 *   - 触发新鲜度：超过时效的历史重放不触发。
 * 这些是 `feishu-cli event consume` 与外部宿主共同遵循的默认约定；宿主可经 `PersonalWebBridgeHooks.agentPolicy` 整体替换。
 */

/** 超过该时效的历史重放或积压消息不再自动触发个人 Web Agent 回复 */
export const MAX_AGENT_TRIGGER_AGE_MS = 10 * 60_000;

const PW_REPLY_MARK = "✦ AI 回答";

/**
 * 判断消息末尾是否带有个人 Web 代答的精确尾标：至少 1 行空行 + 精确 `✦ AI 回答`。
 * 用作 SSE 回流早于 `sendVerifiedReply` 返回时的纵深防自触发校验，同时避免误伤普通 `---` 引用。
 */
export function hasTrailingPwDisclaimer(text: string): boolean {
  const lines = text.replace(/\r\n/g, "\n").trim().split("\n");
  while (lines.length > 0 && !lines[lines.length - 1].trim()) lines.pop();
  if (lines.length === 0) return false;
  const last = lines[lines.length - 1].trim();
  if (last !== PW_REPLY_MARK) return false;
  lines.pop();
  if (lines.length === 0 || lines[lines.length - 1].trim() !== "") return false;
  while (lines.length > 0 && !lines[lines.length - 1].trim()) lines.pop();
  return lines.length > 0;
}

export type PersonalWebAgentTriggerKind = "self_mention" | "command";

export interface PersonalWebAgentMatch {
  trigger_kind: PersonalWebAgentTriggerKind;
  prompt: string;
}

interface TextSpan {
  start: number;
  end: number;
}

const PA_PREFIX_RE = /^\/pa(?=$|\s)/i;
const PA_AFTER_MENTION_RE = /^(\s*\/pa)(?=$|\s)/i;
const GLOBAL_ROLE_CMD_RE = /^\s*\/(do|dev|debug|review)(?=$|\s)/i;

function mergeSpans(spans: readonly TextSpan[]): TextSpan[] {
  if (!spans.length) return [];
  const sorted = [...spans].sort((a, b) => a.start - b.start || a.end - b.end);
  const merged: TextSpan[] = [{ ...sorted[0] }];
  for (let i = 1; i < sorted.length; i++) {
    const prev = merged[merged.length - 1];
    const cur = sorted[i];
    if (cur.start <= prev.end) prev.end = Math.max(prev.end, cur.end);
    else merged.push({ ...cur });
  }
  return merged;
}

function stripSpans(src: string, spans: readonly TextSpan[]): string {
  const merged = mergeSpans(spans);
  if (!merged.length) return src.trim();
  let out = "";
  let pos = 0;
  for (const s of merged) {
    out += src.slice(pos, s.start);
    let nextPos = s.end;
    const prevCh = out.length > 0 ? out[out.length - 1] : "";
    const nextCh = nextPos < src.length ? src[nextPos] : "";
    if (prevCh && nextCh && !/\s/.test(prevCh) && !/\s/.test(nextCh)) {
      out += " ";
    } else if (!prevCh || /[ \t\r\n]/.test(prevCh)) {
      while (nextPos < src.length && (src[nextPos] === " " || src[nextPos] === "\t")) nextPos++;
    }
    pos = nextPos;
  }
  out += src.slice(pos);
  return out.trim();
}

function mentionMatchesSlice(slice: string, name: string): boolean {
  if (name) return slice === (name.startsWith("@") ? name : `@${name}`) || slice === name;
  return slice.startsWith("@");
}

function findNextFallbackSpan(text: string, token: string, claimed: readonly TextSpan[]): TextSpan | undefined {
  if (!token) return undefined;
  let from = 0;
  while (from <= text.length - token.length) {
    const idx = text.indexOf(token, from);
    if (idx < 0) return undefined;
    const end = idx + token.length;
    const overlaps = claimed.some((s) => idx < s.end && end > s.start);
    if (!overlaps) return { start: idx, end };
    from = idx + 1;
  }
  return undefined;
}

/**
 * 解析个人 Web 会话消息是否命中 Agent 触发条件：
 *   - 仅本人发送（isMe=true）时允许触发，他人发送（isMe=false）一律不触发；
 *   - 触发方式 1（command）：消息开头为全局角色命令 `/do`、`/dev`、`/debug`、`/review`（无需 `@自己`）；
 *   - 触发方式 2（self_mention）：消息开头（允许前导空白）包含指向本人的真实 @mention，顺手剥离可选 `/pa` 前缀；
 *   - 若剥离后正文为空（如仅发送 `@自己` 或 `@自己 /pa`）则不触发。
 */
export function matchPersonalWebAgentTrigger(
  text: string,
  mentions: readonly GatewayMention[],
  ownerId: string,
  isMe: boolean,
): PersonalWebAgentMatch | undefined {
  if (!isMe || !ownerId) return undefined;
  const trimmed = text.trim();
  if (GLOBAL_ROLE_CMD_RE.test(trimmed)) {
    return { trigger_kind: "command", prompt: trimmed };
  }
  const ownerMentions = mentions.filter((m) => m.id === ownerId);
  if (!ownerMentions.length) return undefined;

  const ownerSpans: TextSpan[] = [];
  const fallbackMentions: GatewayMention[] = [];
  for (const m of ownerMentions) {
    if (
      Number.isInteger(m.start) &&
      Number.isInteger(m.end) &&
      m.start >= 0 &&
      m.end > m.start &&
      m.end <= text.length &&
      mentionMatchesSlice(text.slice(m.start, m.end), m.name)
    ) {
      ownerSpans.push({ start: m.start, end: m.end });
    } else {
      fallbackMentions.push(m);
    }
  }
  for (const m of fallbackMentions) {
    if (!m.name) continue;
    const token = m.name.startsWith("@") ? m.name : `@${m.name}`;
    const span = findNextFallbackSpan(text, token, ownerSpans);
    if (span) ownerSpans.push(span);
  }
  const mergedOwnerSpans = mergeSpans(ownerSpans);
  if (mergedOwnerSpans.length === 0 || text.slice(0, mergedOwnerSpans[0].start).trim() !== "") {
    return undefined;
  }
  const withoutOwner = stripSpans(text, mergedOwnerSpans);

  let hasPa = false;
  let promptWithoutPa = withoutOwner;
  if (PA_PREFIX_RE.test(withoutOwner)) {
    hasPa = true;
    promptWithoutPa = withoutOwner.replace(PA_PREFIX_RE, "").trim();
  } else {
    for (const span of mergedOwnerSpans) {
      const m = text.slice(span.end).match(PA_AFTER_MENTION_RE);
      if (m) {
        hasPa = true;
        promptWithoutPa = stripSpans(text, [...mergedOwnerSpans, { start: span.end, end: span.end + m[1].length }]);
        break;
      }
    }
  }

  const prompt = (hasPa ? promptWithoutPa : withoutOwner).trim();
  if (!prompt) return undefined;
  return { trigger_kind: "self_mention", prompt };
}

/** 可替换的个人 Web Agent 策略（缺省为本模块的默认约定）。 */
export interface PersonalWebAgentPolicy {
  /** 触发新鲜度上限（毫秒；bridge 会截断到不超过 MAX_AGENT_TRIGGER_AGE_MS 的有限正值，且「仅本人消息可触发」由 bridge 强制，不可经策略放宽）。 */
  maxTriggerAgeMs: number;
  /** 判断消息是否为 AI 代答回流（命中即不触发）。 */
  isAgentReply(text: string): boolean;
  /** 解析是否命中 Agent 触发条件。 */
  matchTrigger(text: string, mentions: readonly GatewayMention[], ownerId: string, isMe: boolean): PersonalWebAgentMatch | undefined;
}

export const DEFAULT_PERSONAL_WEB_AGENT_POLICY: PersonalWebAgentPolicy = {
  maxTriggerAgeMs: MAX_AGENT_TRIGGER_AGE_MS,
  isAgentReply: hasTrailingPwDisclaimer,
  matchTrigger: matchPersonalWebAgentTrigger,
};
