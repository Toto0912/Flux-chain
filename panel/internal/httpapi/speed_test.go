package httpapi

import (
	"fmt"
	"testing"
)

func TestGOSTDecimalMegabits(t *testing.T) {
	for _, mbps := range []int64{1, 2, 3, 4, 5, 8, 10, 20, 50, 100, 200, 1000} {
		cfg := limitConfig(42, mbps)
		bps := mbps * 125000
		want := fmt.Sprintf("$ %dB %dB", bps, bps)
		if cfg.Name != "42" || len(cfg.Limits) != 1 || cfg.Limits[0] != want {
			t.Errorf("%d Mbps: got %v, want %q both directions", mbps, cfg, want)
		}
	}
}
