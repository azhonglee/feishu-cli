import { fileURLToPath } from "node:url";
import {
  acquireDaemonLock,
  detectManagedForegroundMode,
  isDaemonLockHeld,
  isExpectedDaemonProcess,
  notifyDaemonReady,
  readDaemonLockInfo,
  readDaemonLockPid,
  resolveDaemonPaths,
  runSupervisor,
  startDaemon,
  stopDaemon,
  watchParentDeath,
  type AcquireDaemonLockResult,
  type DaemonLockHandle,
  type DaemonLockInfo,
  type DaemonMode,
  type DaemonPaths,
  type DaemonProfile,
  type RunSupervisorOptions,
  type StartDaemonOptions,
  type StartDaemonResult,
  type StopDaemonOptions,
  type StopDaemonResult,
} from "daemon-core";

/**
 * 独立飞书个人 Web 网关后台常驻与单实例锁配置（薄包装，复用零依赖 `daemon-core` 包）。
 */

const PACKAGE_NAME = "@azhonglee/feishu-cli";
const IS_TS_RUNTIME = fileURLToPath(import.meta.url).endsWith(".ts");

export const GATEWAY_READY_FD_ENV = "FEISHU_GW_DAEMON_READY_FD";
export const GATEWAY_RESTART_DELAY_ENV = "FEISHU_GW_RESTART_DELAY_MS";
export const GATEWAY_LOG_MAX_BYTES_ENV = "FEISHU_GW_LOG_MAX_BYTES";

export type GatewayDaemonMode = DaemonMode;
export type GatewayDaemonPaths = DaemonPaths;
export type GatewayLockInfo = DaemonLockInfo;
export type GatewayLockHandle = DaemonLockHandle;
export type AcquireGatewayLockResult = AcquireDaemonLockResult;
export type StartGatewayDaemonOptions = StartDaemonOptions & { forwardArgs: string[] };
export type StartGatewayDaemonResult = StartDaemonResult;
export type RunGatewaySupervisorOptions = RunSupervisorOptions & { workerArgs: string[] };
export type StopGatewayDaemonOptions = Omit<StopDaemonOptions, "prepareForceKill">;
export type StopGatewayDaemonResult = StopDaemonResult;

const GATEWAY_PROFILE: DaemonProfile = {
  serviceName: "feishu-gateway",
  logProcessLabel: "feishu-gateway",
  logServiceField: "feishu-gateway",
  defaultLogFileName: "gateway.log",
  envKeys: {
    lock: "FEISHU_GW_LOCK",
    log: "FEISHU_GW_LOG",
    logMaxBytes: GATEWAY_LOG_MAX_BYTES_ENV,
    readyFd: GATEWAY_READY_FD_ENV,
    restartDelay: GATEWAY_RESTART_DELAY_ENV,
  },
  defaults: {
    restartDelayMs: 5_000,
    startTimeoutMs: 15_000,
    stopTimeoutMs: 20_000,
    logMaxBytes: 20 * 1024 * 1024,
  },
  nodeArgs: IS_TS_RUNTIME ? undefined : [],
  processIdentity: {
    allowedBinaryNames: ["feishu-cli"],
    // 不设无条件放行的脚本后缀：无论是否传 cliFile，都必须通过 checkoutRules 核对项目根 package.json 名为 @azhonglee/feishu-cli
    scriptSuffixes: [],
    packageName: PACKAGE_NAME,
    // 真实网关进程（bin/feishu-cli gateway / Docker / npm 全局安装为 dist/cli.js；源码单测直跑为 src/cli.ts）
    checkoutRules: [
      { suffix: "/dist/cli.js", packageName: PACKAGE_NAME },
      { suffix: "/src/cli.ts", packageName: PACKAGE_NAME },
    ],
  },
  systemdStopHint: (pid) =>
    `当前 feishu-gateway 由 systemd 托管运行（PID ${pid}），请使用 \`sudo systemctl stop feishu-gateway\`（或 \`systemctl --user stop feishu-gateway\`）停止`,
};

export { detectManagedForegroundMode };

export function resolveGatewayDaemonPaths(dataDir: string, env: NodeJS.ProcessEnv = process.env): GatewayDaemonPaths {
  return resolveDaemonPaths(GATEWAY_PROFILE, dataDir, env);
}

export function readLockInfo(lockFile: string): GatewayLockInfo {
  return readDaemonLockInfo(lockFile);
}

export function readLockPid(lockFile: string): number | undefined {
  return readDaemonLockPid(lockFile);
}

export function isLockHeld(lockFile: string, env: NodeJS.ProcessEnv = process.env): boolean {
  return isDaemonLockHeld(GATEWAY_PROFILE, lockFile, env);
}

export function isExpectedGatewayProcess(pid: number, cliFile?: string): boolean {
  return isExpectedDaemonProcess(pid, GATEWAY_PROFILE, cliFile);
}

export function acquireGatewayLock(opts: {
  dataDir: string;
  ownerPid?: number;
  mode: GatewayDaemonMode;
  env?: NodeJS.ProcessEnv;
}): Promise<AcquireGatewayLockResult> {
  return acquireDaemonLock(GATEWAY_PROFILE, opts);
}

export function notifyGatewayDaemonReady(payload: { address?: string } = {}): void {
  notifyDaemonReady(GATEWAY_PROFILE, payload);
}

export function watchGatewayParentDeath(onParentExit: () => void): () => void {
  return watchParentDeath(onParentExit);
}

export function startGatewayDaemon(opts: StartGatewayDaemonOptions): Promise<StartGatewayDaemonResult> {
  return startDaemon(GATEWAY_PROFILE, opts);
}

export function runGatewaySupervisor(opts: RunGatewaySupervisorOptions): Promise<void> {
  return runSupervisor(GATEWAY_PROFILE, opts);
}

export function stopGatewayDaemon(opts: StopGatewayDaemonOptions): Promise<StopGatewayDaemonResult> {
  return stopDaemon(GATEWAY_PROFILE, opts);
}
