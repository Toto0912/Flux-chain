package billing

import (
	"math"
	"testing"
	"time"
)

func TestPeriod(t *testing.T) {
	for _, c := range []struct {
		at     string
		day, p int64
	}{
		{"2024-02-28", 31, 202401}, {"2024-02-29", 31, 202402}, {"2025-02-28", 30, 202502}, {"2025-04-30", 31, 202504},
		{"2025-01-01", 30, 202412}, {"2025-01-01", 0, 0}, {"2025-01-01", 32, 0}, {"2025-01-01", 1, 202501},
	} {
		d, _ := time.ParseInLocation("2006-01-02", c.at, Zone)
		if got := Period(d.UTC(), c.day); got != c.p {
			t.Errorf("%v = %d", c, got)
		}
	}
	if Balance(Row{"flow": math.MaxInt64, "in_flow": math.MaxInt64, "out_flow": math.MaxInt64}).Sign() <= 0 {
		t.Fatal("overflow")
	}
	if Balance(Row{"flow": 1, "in_flow": GiB - 2, "out_flow": 2}).Sign() != 0 {
		t.Fatal("quota")
	}
}
