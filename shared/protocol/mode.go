package protocol

const (
	PrepareMode = "mode-prepare"
	CommitMode  = "mode-commit"
	ReleaseMode = "mode-thaw"
)

// ModeChange fixes one owner's physical members at this instance. Group
// binds the step to the complete reviewed impact, including other engines.
// The freeze is a separate negative authorization, never a new allowance.
type ModeChange struct {
	Group   string  `json:"group"`
	To      string  `json:"to"`
	Epoch   int64   `json:"epoch"`
	Fence   int64   `json:"fence"`
	Members []Scope `json:"members"`
}
type ModeReceipt struct {
	Group  string `json:"group"`
	To     string `json:"to"`
	Epoch  int64  `json:"epoch"`
	Fence  int64  `json:"fence"`
	Frozen bool   `json:"frozen"`
	Stage  string `json:"stage"`
}

func (m ModeChange) Valid(anchor Scope, action string) bool {
	if m.Group == "" || m.Epoch <= 1 || len(m.Members) == 0 || m.Members[0] != anchor {
		return false
	}
	switch m.To {
	case Online:
		if m.Fence <= 0 {
			return false
		}
	case Autonomous:
		if m.Fence != 0 || action == ReleaseMode {
			return false
		}
	default:
		return false
	}
	if action != PrepareMode && action != CommitMode && action != ReleaseMode {
		return false
	}
	for i, s := range m.Members {
		if !s.Valid() || s.Object.Site != anchor.Object.Site || s.Owner != anchor.Owner || i > 0 && m.Members[i-1].Key() >= s.Key() {
			return false
		}
	}
	return true
}
func (m ModeChange) Proof(action string) ModeReceipt {
	return ModeReceipt{Group: m.Group, To: m.To, Epoch: m.Epoch, Fence: m.Fence, Frozen: m.To == Online && action != ReleaseMode, Stage: action}
}
