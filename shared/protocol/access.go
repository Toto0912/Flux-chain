package protocol

// Stop, accounting and observation remain available during reconciliation.
// The mode-specific permit for a mutating deployment is checked separately.
func ActionFor(kind string) string {
	switch kind {
	case ReclaimKind:
		return "maintenance"
	case "NftPreparePlan", "AddChains", "AddAuthers", "AddLimiters", "UpdateLimiters":
		return "prepare"
	case "NftActivatePlan", "AddService", "UpdateService", "ResumeService", "UpdateChains":
		return "activate"
	case "NftRenewLease":
		return Online
	case "NftFenceService", "NftAbortPlan", "NftRetirePlan", "DeleteService", "PauseService", "ConfirmPause", "DeleteAuthers", "DeleteChains", "DeleteLimiters", "RestrictAuthority":
		return "restrict"
	case "SyncAuthority", "NftClockSync", "NftInspectPlan", "NftVerifyCapability", "NftUpdateRuntimeConfig", "SetProtocol":
		return "inspect"
	}
	if op, ok := Lookup(kind); ok && !op.Mutating {
		return "inspect"
	}
	return "start"
}
func (g AdmissionScope) CanSend(kind, key string, revision int64, features []string) bool {
	action := ActionFor(kind)
	if action == "maintenance" {
		return g.State == "READY" && g.Revision == revision && revision > 0 && Has(features, HistoryCapability, SettlementFeature, ReconcileFeature)
	}
	if action == "restrict" || action == "inspect" {
		return true
	}
	return revision == g.Revision && g.Allows(key, action, features)
}
