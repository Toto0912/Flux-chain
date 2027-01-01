package service

import (
	"encoding/json"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/x/meter"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSettlementDay(t *testing.T) {
	SetHTTPReportURL("http://127.0.0.1:1", "standalone")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	a, w := testkit.Sample()
	a.Price.Ratio = "0.5"
	w.GrantBalances[0].RemainingBytes = 2 << 30
	w.UserBalance.RemainingBytes = 2 << 30
	w.SnapshotID = w.Sum()
	for _, engine := range []string{"gost", "nftables"} {
		m := a.Meters[0]
		if engine == "nftables" {
			m.Engine = engine
			m.MeterBasis = "nft_ip_bytes"
		}
		dir := t.TempDir()
		b, e := meter.Open(dir, m.Stream.Site, true)
		must(e)
		var keys []wire.StreamKey
		for _, proto := range []string{"tcp", "udp", "idle"} {
			m.Stream.StreamID = engine + "-" + proto
			m.BindingID = proto
			m.ServiceName = proto
			terms, e := meter.FromWallet(m, a.Price, 2, w)
			must(e)
			must(b.Register(m, terms, wire.Position{}, testkit.At))
			must(b.Begin(m.Stream, wire.Position{}, testkit.At))
			keys = append(keys, m.Stream)
		}
		const steps = 17280
		var pending wire.Settlement
		var raw, cost wire.Position
		for i := int64(1); i <= steps; i++ {
			inc := wire.Position{D: 10001, U: 10001}
			if engine == "nftables" {
				inc.U = 9999
			}
			prev := raw
			raw, _ = raw.Plus(inc)
			n, e := a.Price.Cost(engine, prev, raw)
			must(e)
			cost, _ = cost.Plus(n)
			var batch []meter.Read
			for j, k := range keys {
				r := meter.Read{Stream: k, Physical: raw, At: testkit.At + i*5000, DueAt: testkit.At + i*5000, UncertaintyMS: i % 4}
				if j == 2 {
					r.Physical = wire.Position{}
				}
				batch = append(batch, r)
			}
			if f := b.Sample(batch...); len(f) > 0 {
				t.Fatal("sample", i, f)
			}
			if i == 1 {
				pending, _, e = b.Packet(keys[0], FitsSettlement)
				must(e)
			}
			if i == 4320 || i == steps {
				if i == 4320 && cost.Total()*2 != 86400000 {
					t.Fatal("32 kbit/s effective", cost)
				}
				if len(b.Due()) != 2 {
					t.Fatal("idle packet")
				}
				must(b.Compact())
				must(b.Close())
				b, e = meter.Open(dir, m.Stream.Site, false)
				must(e)
				p, ok, e := b.Packet(keys[0], FitsSettlement)
				must(e)
				if !ok || !reflect.DeepEqual(p, pending) || p.DueAt != testkit.At+5000 {
					t.Fatal("changed in-flight")
				}
				for j, k := range keys {
					v, ok := b.State(k)
					if !ok || j < 2 && v.Pending != int(i) || j == 2 && v.Pending != 0 {
						t.Fatal("lost sample", j, i)
					}
				}
				current, _ := filepath.Glob(filepath.Join(dir, "*.gz"))
				var size int64
				for _, f := range current {
					info, e := os.Stat(f)
					must(e)
					size += info.Size()
				}
				t.Logf("%s steps/stream=%d protocols=2 total=%d bytes checkpoints_with_backup=%d", engine, i, cost.Total()*2, size)
			}
		}
		for _, k := range keys[:2] {
			var last, packets int64
			var sum, rawEnd wire.Position
			largest := 0
			for {
				p, ok, e := b.Packet(k, FitsSettlement)
				must(e)
				if !ok {
					break
				}
				packets++
				if p.Validate() != nil || p.Seq != packets || p.RawStart != rawEnd || p.Samples[0].Order != last+1 {
					t.Fatal("order", packets)
				}
				data, e := json.Marshal(p)
				must(e)
				body, e := wire.Encode(httpAESCrypto, wire.NewReport("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF", wire.Settle, data), wire.SettleLimit)
				must(e)
				largest = max(largest, len(body))
				if len(body) > 65536 {
					t.Fatal("oversize")
				}
				charge, e := p.Cost()
				must(e)
				if packets == 2 {
					bad := p.ACK(charge)
					bad.Seq++
					if b.Confirm(bad) == nil {
						t.Fatal("accepted later ACK")
					}
					must(b.Close())
					b, e = meter.Open(dir, m.Stream.Site, false)
					must(e)
					same, _, e := b.Packet(k, FitsSettlement)
					must(e)
					if !reflect.DeepEqual(same, p) {
						t.Fatal("request changed")
					}
				}
				for _, s := range p.Samples {
					last++
					// Each sample must preserve the uncertainty of both
					// endpoints, even across compaction or packet boundaries.
					start := testkit.At + (last-1)*5000
					if s.Order != last || s.StartAt != start || s.EndAt != start+5000 || s.UncertaintyMS != max(last%4, (last-1)%4) {
						t.Fatal("lost evidence", last, s)
					}
				}
				rawEnd = p.RawEnd
				sum, e = sum.Plus(charge)
				must(e)
				must(b.Confirm(p.ACK(charge)))
			}
			if sum != cost || rawEnd != raw || last != steps || packets < 2 {
				t.Fatal("incorrect amount", sum, cost, last)
			}
			t.Logf("%s samples=%d packets=%d largest=%d charged=%d/%d raw=%d/%d", k.StreamID, last, packets, largest, sum.D, sum.U, raw.D, raw.U)
		}
		must(b.Close())
	}
}
