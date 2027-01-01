import Network from "./network";

export type DeploymentStatus = {
  revision: string;
  enabled: boolean;
  blocked?: "setting" | "maintenance" | "restore" | "rollback";
  lastScanned: number;
  lastReclaimed: number;
  lastFailures: number;
  lastFullScanAt?: number;
  keep: number;
  intervalMinutes: number;
  batchSize: number;
};

type Cursor = { kind: "forward" | "chain"; id: number; revision: number };
type Counts = { operations: number; nodes: number; commands: number };
type PreviewPage = {
  counts?: Counts;
  scan: {
    scanned: number;
    eligible: number;
    eligibleNodes: number;
    eligibleCommands: number;
    eligiblePlanAndReceiptBytes: number;
    skipped: Record<string, number> | null;
    next?: Cursor;
  };
};

export const getDeploymentStatus = (signal: AbortSignal) =>
  Network.post<DeploymentStatus>("/config/deployments/status", {}, signal);

export const updateDeploymentStatus = (enabled: boolean, expectedRevision: string) =>
  Network.post("/config/deployments/update", { enabled, expectedRevision });

// Read one bounded page at a time. A failed or cancelled scan has no usable total.
export async function previewDeployments(signal: AbortSignal, onProgress: (n: number) => void) {
  let after: Cursor | undefined;
  let counts: Counts | undefined;
  const eligible = { operations: 0, nodes: 0, commands: 0, bytes: 0 };
  const skipped: Record<string, number> = {};
  let scanned = 0;
  do {
    const response = await Network.post<PreviewPage>(
      "/config/deployments/preview", after ? { after } : {}, signal,
    );
    if (signal.aborted || response.code !== 0 || !response.data?.scan) {
      throw new Error(response.msg || "预览未完成，请重试");
    }
    const { scan } = response.data;
    if (!after) counts = response.data.counts;
    if (!counts || (scan.next && after && scan.next.kind === after.kind &&
        scan.next.id === after.id && scan.next.revision === after.revision)) {
      throw new Error("未能核实预览结果，请重新预览");
    }
    scanned += scan.scanned;
    eligible.operations += scan.eligible;
    eligible.nodes += scan.eligibleNodes;
    eligible.commands += scan.eligibleCommands;
    eligible.bytes += scan.eligiblePlanAndReceiptBytes;
    for (const [reason, n] of Object.entries(scan.skipped ?? {})) {
      skipped[reason] = (skipped[reason] ?? 0) + n;
    }
    after = scan.next;
    if (after) onProgress(scanned);
  } while (after);

  return { counts, scanned, eligible, skipped, at: new Date() };
}

export type DeploymentPreview = Awaited<ReturnType<typeof previewDeployments>>;
