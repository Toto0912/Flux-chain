"""Validate go tool test2json events. Skipped subtests are failures for this job."""
import json
import sys
import re
from pathlib import Path

REQUIRED = {
    "TestDomainSystemResolver",
    "TestLinuxDomainRefreshFlowsAndCounters",
    "TestIngressMapLookupsArePortable",
    "TestDomainExitActivationPreservesConfirmedCacheUntilRetire",
    "TestDomainScopedSnapshotsAndHistory",
    "TestLinuxProtocolBlockMatrix",
    "TestLinuxProtocolBlockFlowState",
    "TestLinuxProtocolBlockIsolation",
    "TestLinuxProtocolBlockUpgrade",
    "TestLinuxProtocolBlockStagingRecovery",
    "TestLinuxProtocolBlockRestart",
    "TestProtocolBatchBudget",
    "TestProtocolRollbackAndRecheck",
    "TestProtocolSlowCommitIsolation",
    "TestProtocolRestartPreservesUDPWhenTCPGuardIsDamaged",
    "TestProtocolPartialRenewals",
    "TestProtocolConcurrentUpdateAndRestart",
    "TestReviewNetlinkByteBudget",
    "TestReviewUnconfirmedSwitchRestoresCheckpoint",
    "TestReviewRetireIncludesFinalPacket",
    "TestReviewUsageCheckpointsBeforeNextSequence",
    "TestReviewWALReplaysLargeIntent",
    "TestReviewReplayUsesLiveState",
    "TestReviewAbortScopeAndPendingIsolation",
    "TestReviewPendingActivationRecovery",
    "TestReviewFencePendingBatch",
    "TestReviewLeaseDeadlineCaps",
    "TestReviewStaleSessionAndPage",
    "TestReviewFailedExpiryFenceRetries",
    "TestLinuxKernelCapabilityAndThirdPartyTableIsolation",
    "TestLinuxKernelDualProtocolAndExactByteAccounting",
    "TestLinuxKernelThreeHopChainWithPeerFilterAndScopedTcpProbe",
    "TestLinuxKernelRoundRobinRandomAndLeaseExpiry",
    "TestLinuxKernelOrdinaryForwardMasqueradeWithoutExplicitSNAT",
    "TestStage2WildcardAndTransitIsolation",
    "TestStage2HostCtMarkPreservation",
    "TestStage2TargetPoolLifecycleNoEBUSY",
    "TestStage2ReadbackMismatchDetection",
    "TestStage2CapabilityReadOnlyVsActive",
    "TestStage2IncrementalAddAndEditNoop",
    "TestStage2Scale1000AndEditLatency",
    "TestStage2Scale1000AndEditLatency/v4_1000_ports_sla_and_churn",
    "TestStage2ProtoDataPathAndReadback",
    "TestStage2ProtoBudgetSweep",
    "TestLifecycleLeaseScopesAndGeneration",
    "TestLifecycleUsageRetryBeforeRelease",
    "TestBatchCleanupPreservesUnrelatedFlowsAndFailsClosed",
    "TestReadbackTracksEffectiveState",
    "TestPendingBatchKeepsTokenBindingsAcrossRestart",
    "TestLifecycleFencePropagatesConntrackFailure",
    "TestOldTargetsRetainedOnlyForCleanup",
    "TestTargetEligibilityAndRecovery",
    "TestStage2Scale1000AndEditLatency/v6_fixed_1000",
}
# Keep the explicit list above as a deletion guard, and require all new Linux cases.
suite = Path(__file__).resolve().parents[1] / "go-gost/x/internal/util/nftforward"
for test in suite.glob("*_test.go"):
    REQUIRED.update(re.findall(r"(?m)^func (Test\w+)\(", test.read_text(encoding="utf-8")))
if sys.argv[2:] == ["--race"]:
    REQUIRED = {case for case in REQUIRED if case.split("/")[0] != "TestStage2Scale1000AndEditLatency"}

passed, rejected = set(), set()
with Path(sys.argv[1]).open(encoding="utf-8-sig") as events:
    for line in events:
        event = json.loads(line)
        name = event.get("Test", "<package>")
        action = event["Action"]
        if action == "pass":
            passed.add(name)
        elif action in {"skip", "fail"}:
            rejected.add(name)
missing = (REQUIRED | {"<package>"}) - passed
if rejected or missing:
    raise SystemExit(f"Skipped or failed {sorted(rejected)}, missing {sorted(missing)}")
print(f"Verified {len(REQUIRED)} required tests, {len(passed) - 1} passed including subtests")
