package nftforward

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

//go:embed testdata/legacy/legacy-*.json
var archivedJournals embed.FS

func readLegacyFixture(base, name string) ([]byte, error) {
	if base == "" {
		return archivedJournals.ReadFile("testdata/legacy/" + name)
	}
	return os.ReadFile(filepath.Join(base, name))
}

func TestFrozenLegacyJournal(t *testing.T) {
	base := os.Getenv("FC_FROZEN_FIXTURES")
	for _, version := range []string{"fresh", "upgrade"} {
		for _, node := range []int64{1, 2} {
			for _, mode := range []string{"as-saved", "lag", "gap", "both"} {
				if node == 2 && mode != "as-saved" {
					continue
				}
				t.Run(fmt.Sprintf("%s-n%d-%s", version, node, mode), func(t *testing.T) {
					data, e := readLegacyFixture(base, fmt.Sprintf("legacy-%s-%d.json", version, node))
					if e != nil {
						t.Fatal(e)
					}
					path := filepath.Join(t.TempDir(), "nft-state.json")
					if e = os.WriteFile(path, data, 0600); e != nil {
						t.Fatal(e)
					}
					j := NewJournalStore(path)
					st, e := j.Load()
					if e != nil {
						t.Fatal(e)
					}
					if len(st.Items) == 0 || node == 1 && (len(st.MeterBaselines) == 0 || len(st.PendingBatches) == 0) {
						t.Fatal("missing legacy forwarding or queued measurement evidence")
					}
					if mode != "as-saved" {
						st.PendingBatches = nil
						for k, b := range st.MeterBaselines {
							if b.LastSeq > 0 {
								b.Gap = mode != "lag"
								b.AckedSeq = b.LastSeq
								if mode != "gap" {
									b.AckedSeq--
								}
								st.MeterBaselines[k] = b
							}
						}
						if e = j.Save(st); e != nil {
							t.Fatal(e)
						}
						st, e = j.Load()
						if e != nil {
							t.Fatal(e)
						}
					}
					a := LegacyArchive{"1.9.9", "maintenance1", "checked", node, st.InstanceID, st.Checksum, true}
					bad := a
					bad.Source = "unknown"
					if e = IsolateLegacy(path, bad); e == nil {
						t.Fatal("unknown source")
					}
					stop := errors.New("interrupted")
					for _, step := range []string{"intent", "saved", "isolated"} {
						e = isolateLegacy(path, a, func(at string) error {
							if at == step {
								return stop
							}
							return nil
						})
						if !errors.Is(e, stop) {
							t.Fatalf("checkpoint %s: %v", step, e)
						}
						s, e := j.Load()
						if e != nil || verifyArchive(path, s) == nil {
							t.Fatal("incomplete archive approved")
						}
					}
					for i := 0; i < 2; i++ {
						if e = IsolateLegacy(path, a); e != nil {
							t.Fatal(e)
						}
					}
					bad = a
					bad.Batch = "another"
					if e = IsolateLegacy(path, bad); e == nil {
						t.Fatal("changed batch")
					}
					c := NewCoordinator(newMockBackend(), j, nil)
					defer c.Stop()
					if c.journalCorrupt {
						t.Fatal(c.journalErr)
					}
					c.SetNodeIdentity(node, "current")
					c.SetUsageSender(func(context.Context, UsageBatch) error { t.Error("legacy tail was sent"); return nil })
					c.SampleAndFlushUsage(context.Background())
					if len(c.state.PendingBatches) != 0 || len(c.state.MeterBaselines) != 0 {
						t.Fatal("legacy accounting still live")
					}
					grouped := map[OwnerRef][]string{}
					for id, p := range st.Items {
						owner := member(p).Owner
						grouped[owner] = append(grouped[owner], id)
					}
					for owner, ids := range grouped {
						req := PlanRequest{Owner: owner, ResourceIDs: ids, DeleteConntrack: true}
						if c.RenewLease(context.Background(), req).Success {
							t.Fatal("archived lease renewed")
						}
						for i := 0; i < 2; i++ {
							if res := c.RetirePlan(context.Background(), req); !res.Success {
								t.Fatalf("retire %v %s: %s", owner, res.FailureCode, res.Message)
							}
						}
					}
					if e = IsolateLegacy(path, a); e != nil {
						t.Fatal(e)
					}
					_, history, _ := legacyFiles(path)
					original, e := NewJournalStore(history).Load()
					if e != nil || !reflect.DeepEqual(original, st) {
						t.Fatal("archive was changed", e)
					}
					t.Logf("%d original resources, %d baselines, %d queued, all retired without ack changes", len(st.Items), len(st.MeterBaselines), len(st.PendingBatches))
				})
			}
		}
	}
}
