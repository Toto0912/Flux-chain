//go:build linux

package nftforward

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

// BatchBudget bounds per-Flush netlink message count, byte size, and elements per message.
type BatchBudget struct {
	MaxMsgs        int
	MaxBytes       int
	MaxElemsPerMsg int
}

// DefaultBatchBudget is frozen from Phase 2A budget sweep measurements.
var DefaultBatchBudget = BatchBudget{
	MaxMsgs:        16,
	MaxBytes:       16384,
	MaxElemsPerMsg: 32,
}

// ApplyStats records netlink batch activity for diagnostics and tests.
type ApplyStats struct {
	Batches int
	Ops     int
	NoOp    bool
}

type batchRunner struct {
	conn             *nftables.Conn
	nl               *netlink.Conn
	budget           BatchBudget
	curMsgs          int
	curBytes         int
	stats            ApplyStats
	commitSlack      time.Duration
	beforeLeaseFlush func()
	afterLeaseFlush  func()
	appliedLeases    map[uint16]int
	overrunDrops     []uint16
}

func newBatchRunner(conn *nftables.Conn, nl *netlink.Conn, budget BatchBudget) *batchRunner {
	if budget.MaxMsgs <= 0 {
		budget.MaxMsgs = DefaultBatchBudget.MaxMsgs
	}
	if budget.MaxBytes <= 0 {
		budget.MaxBytes = DefaultBatchBudget.MaxBytes
	}
	if budget.MaxElemsPerMsg <= 0 {
		budget.MaxElemsPerMsg = DefaultBatchBudget.MaxElemsPerMsg
	}
	return &batchRunner{
		conn:          conn,
		nl:            nl,
		budget:        budget,
		commitSlack:   defaultCommitSlack,
		appliedLeases: make(map[uint16]int),
	}
}

func (r *batchRunner) flush() error {
	if r.curMsgs == 0 {
		return nil
	}
	if err := r.conn.Flush(); err != nil {
		r.curMsgs = 0
		r.curBytes = 0
		return err
	}
	r.stats.Batches++
	r.curMsgs = 0
	r.curBytes = 0
	return nil
}

func (r *batchRunner) ensureRoom(msgs int, approxBytes int) error {
	if msgs > r.budget.MaxMsgs || approxBytes > r.budget.MaxBytes {
		return fmt.Errorf("%s: atomic batch (%d msgs, %d bytes) exceeds budget (%d msgs, %d bytes)",
			ErrCodeInvalidPlan, msgs, approxBytes, r.budget.MaxMsgs, r.budget.MaxBytes)
	}
	if r.curMsgs > 0 && (r.curMsgs+msgs > r.budget.MaxMsgs || r.curBytes+approxBytes > r.budget.MaxBytes) {
		return r.flush()
	}
	return nil
}

func (r *batchRunner) addOp(approxBytes int) {
	r.curMsgs++
	r.curBytes += approxBytes
	r.stats.Ops++
}

func (r *batchRunner) addSetElems(s *nftables.Set, elems []nftables.SetElement) error {
	return r.writeChunks(s, elems, 64, r.conn.SetAddElements)
}

func (r *batchRunner) delSetElems(s *nftables.Set, elems []nftables.SetElement) error {
	return r.writeChunks(s, elems, 48, r.conn.SetDeleteElements)
}

// A timed element can disappear between the dump and the transaction.
// Isolate lease edits so ENOENT cannot replay other mappings or a fence.
// Re-read the set and retry once only if a requested deletion is now absent.
func (r *batchRunner) updateLeases(s *nftables.Set, del, add []nftables.SetElement) error {
	if len(del) == 0 {
		return r.addSetElems(s, add)
	}
	if err := r.flush(); err != nil {
		return err
	}
	apply := func() error {
		// Pair replacements by key. Each pair must fit in one Netlink transaction.
		old := map[string]nftables.SetElement{}
		for _, el := range del {
			old[string(el.Key)] = el
		}
		limit := min(r.budget.MaxElemsPerMsg*(r.budget.MaxMsgs/2), r.budget.MaxBytes/112)
		for limit > 0 && 112*limit+256*((limit+r.budget.MaxElemsPerMsg-1)/r.budget.MaxElemsPerMsg) > r.budget.MaxBytes {
			limit--
		}
		if limit == 0 && len(add) > 0 {
			return fmt.Errorf("%s: no room for atomic lease replacement", ErrCodeInvalidPlan)
		}
		for i := 0; i < len(add); i += limit {
			batch := add[i:min(i+limit, len(add))]
			var remove []nftables.SetElement
			for _, el := range batch {
				if before, ok := old[string(el.Key)]; ok {
					remove = append(remove, before)
					delete(old, string(el.Key))
				}
			}
			if err := r.delSetElems(s, remove); err != nil {
				return err
			}
			if err := r.addSetElems(s, batch); err != nil {
				return err
			}
			if err := r.flush(); err != nil {
				return err
			}
		}
		var remove []nftables.SetElement
		for _, el := range old {
			remove = append(remove, el)
		}
		if err := r.delSetElems(s, remove); err != nil {
			return err
		}
		return r.flush()
	}
	err := apply()
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	elems, readErr := r.conn.GetSetElements(&nftables.Set{Table: s.Table, Name: s.Name})
	if readErr != nil {
		return readErr
	}
	present := make(map[string]bool, len(elems))
	for _, e := range elems {
		present[string(e.Key)] = true
	}
	remaining := make([]nftables.SetElement, 0, len(del))
	for _, e := range del {
		if present[string(e.Key)] {
			remaining = append(remaining, e)
		}
	}
	if len(remaining) == len(del) {
		return err
	}
	del = remaining
	return apply()
}

// updateLeaseGrants recomputes monotonic lease TTLs immediately before each
// netlink chunk flush (deducting commitSlack once), and fences any token whose
// single flush syscall overran its monotonic deadline.
func (r *batchRunner) updateLeaseGrants(s, dropSet *nftables.Set, del []nftables.SetElement, adds []LeaseElemKV) error {
	if len(del) == 0 && len(adds) == 0 {
		return nil
	}
	if err := r.flush(); err != nil {
		return err
	}
	apply := func() error {
		old := map[string]nftables.SetElement{}
		for _, el := range del {
			old[string(el.Key)] = el
		}
		limit := min(r.budget.MaxElemsPerMsg*(r.budget.MaxMsgs/2), r.budget.MaxBytes/112)
		for limit > 0 && 112*limit+256*((limit+r.budget.MaxElemsPerMsg-1)/r.budget.MaxElemsPerMsg) > r.budget.MaxBytes {
			limit--
		}
		if limit == 0 && len(adds) > 0 {
			return fmt.Errorf("%s: no room for atomic lease replacement", ErrCodeInvalidPlan)
		}
		for i := 0; i < len(adds); i += limit {
			chunk := adds[i:min(i+limit, len(adds))]
			if r.beforeLeaseFlush != nil {
				r.beforeLeaseFlush()
			}
			now := time.Now()
			var remove []nftables.SetElement
			var addElems []nftables.SetElement
			var exhaustedFence []nftables.SetElement
			chunkWritten := make(map[uint16]int, len(chunk))
			chunkGrants := make(map[uint16]LeaseGrant, len(chunk))
			for _, la := range chunk {
				k := encodeMarkBytes(la.Token)
				if before, ok := old[string(k)]; ok {
					remove = append(remove, before)
					delete(old, string(k))
				}
				sec := la.Seconds
				if !la.Grant.MonoDeadline.IsZero() {
					rem := la.Grant.MonoDeadline.Sub(now) - r.commitSlack
					sec = int(rem / time.Second)
					if la.Grant.MaxSec > 0 && sec > la.Grant.MaxSec {
						sec = la.Grant.MaxSec
					}
					if sec < 1 {
						r.appliedLeases[la.Token] = 0
						r.overrunDrops = append(r.overrunDrops, la.Token)
						exhaustedFence = append(exhaustedFence, nftables.SetElement{Key: k})
						continue
					}
					chunkGrants[la.Token] = la.Grant
				} else if sec < 1 {
					r.appliedLeases[la.Token] = 0
					continue
				}
				addElems = append(addElems, nftables.SetElement{
					Key:     k,
					Timeout: time.Duration(sec) * time.Second,
				})
				chunkWritten[la.Token] = sec
				r.appliedLeases[la.Token] = sec
			}
			if len(remove) > 0 {
				if err := r.delSetElems(s, remove); err != nil {
					return err
				}
			}
			if len(exhaustedFence) > 0 && dropSet != nil {
				if err := r.addSetElems(dropSet, exhaustedFence); err != nil {
					return err
				}
			}
			if len(addElems) > 0 {
				if err := r.addSetElems(s, addElems); err != nil {
					return err
				}
			}
			if len(remove) > 0 || len(addElems) > 0 || (len(exhaustedFence) > 0 && dropSet != nil) {
				if err := r.flush(); err != nil {
					return err
				}
			}
			if r.afterLeaseFlush != nil {
				r.afterLeaseFlush()
			}
			// Post-flush overrun verification: if the single flush stalled past commitSlack,
			// immediately compensate by deleting from lease_set and adding to drop_set.
			afterFlush := time.Now()
			var overrunDel []nftables.SetElement
			var overrunFence []nftables.SetElement
			for tok, sec := range chunkWritten {
				g, bounded := chunkGrants[tok]
				if !bounded || sec <= 0 {
					continue
				}
				if afterFlush.Add(time.Duration(sec) * time.Second).After(g.MonoDeadline) {
					k := encodeMarkBytes(tok)
					overrunDel = append(overrunDel, nftables.SetElement{Key: k})
					overrunFence = append(overrunFence, nftables.SetElement{Key: k})
					r.appliedLeases[tok] = 0
					r.overrunDrops = append(r.overrunDrops, tok)
				}
			}
			if len(overrunDel) > 0 {
				if err := r.delSetElems(s, overrunDel); err != nil {
					return err
				}
				if dropSet != nil {
					if err := r.addSetElems(dropSet, overrunFence); err != nil {
						return err
					}
				}
				if err := r.flush(); err != nil {
					return err
				}
			}
		}
		var remove []nftables.SetElement
		for _, el := range old {
			remove = append(remove, el)
		}
		if len(remove) > 0 {
			if err := r.delSetElems(s, remove); err != nil {
				return err
			}
			return r.flush()
		}
		return nil
	}
	err := apply()
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	elems, readErr := r.conn.GetSetElements(&nftables.Set{Table: s.Table, Name: s.Name})
	if readErr != nil {
		return readErr
	}
	present := make(map[string]bool, len(elems))
	for _, e := range elems {
		present[string(e.Key)] = true
	}
	remaining := make([]nftables.SetElement, 0, len(del))
	for _, e := range del {
		if present[string(e.Key)] {
			remaining = append(remaining, e)
		}
	}
	if len(remaining) == len(del) {
		return err
	}
	del = remaining
	return apply()
}

func (r *batchRunner) writeChunks(s *nftables.Set, elems []nftables.SetElement, bytesPerElem int, write func(*nftables.Set, []nftables.SetElement) error) error {
	limit := min(r.budget.MaxElemsPerMsg, (r.budget.MaxBytes-128)/bytesPerElem)
	if len(elems) > 0 && limit < 1 {
		return fmt.Errorf("%s: element exceeds batch byte budget", ErrCodeInvalidPlan)
	}
	for i := 0; i < len(elems); i += limit {
		end := min(i+limit, len(elems))
		chunk := elems[i:end]
		approx := 128 + len(chunk)*bytesPerElem
		if err := r.ensureRoom(1, approx); err != nil {
			return err
		}
		if err := write(s, chunk); err != nil {
			return err
		}
		r.addOp(approx)
	}
	return nil
}

// A replacement must never be split across transactions at the budget boundary.
func (r *batchRunner) replaceRaw(del, add netlink.Message) error {
	if r.budget.MaxMsgs < 2 || 64+len(del.Data)+len(add.Data) > r.budget.MaxBytes {
		return fmt.Errorf("%s: replacement exceeds atomic batch budget", ErrCodeInvalidPlan)
	}
	return r.execRawMsgs([]netlink.Message{del, add})
}

func (r *batchRunner) execRawMsgs(msgs []netlink.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if err := r.flush(); err != nil {
		return err
	}
	for i := 0; i < len(msgs); {
		end := i
		bytesSum := 0
		for end < len(msgs) && (end-i) < r.budget.MaxMsgs {
			mLen := 32 + len(msgs[end].Data)
			if mLen > r.budget.MaxBytes {
				return fmt.Errorf("%s: raw message exceeds batch byte budget", ErrCodeInvalidPlan)
			}
			if bytesSum+mLen > r.budget.MaxBytes {
				break
			}
			bytesSum += mLen
			end++
		}
		if err := rawExecBatch(r.nl, msgs[i:end]); err != nil {
			return err
		}
		r.stats.Batches++
		r.stats.Ops += (end - i)
		i = end
	}
	return nil
}

func applyFamilyDiff(conn *nftables.Conn, nl *netlink.Conn, live *LiveFamilyState, diff *FamilyDiff, budget BatchBudget, guard func() error) (ApplyStats, error) {
	st, _, err := applyFamilyDiffWithOptions(conn, nl, live, diff, budget, defaultCommitSlack, nil, nil, guard)
	return st, err
}

func applyFamilyDiffWithOptions(
	conn *nftables.Conn,
	nl *netlink.Conn,
	live *LiveFamilyState,
	diff *FamilyDiff,
	budget BatchBudget,
	commitSlack time.Duration,
	beforeLeaseFlush func(),
	afterLeaseFlush func(),
	guard func() error,
) (ApplyStats, map[uint16]int, error) {
	if diff.IsEmpty() {
		return ApplyStats{NoOp: true}, nil, guard()
	}
	r := newBatchRunner(conn, nl, budget)
	if commitSlack >= 0 {
		r.commitSlack = commitSlack
	}
	r.beforeLeaseFlush = beforeLeaseFlush
	r.afterLeaseFlush = afterLeaseFlush
	if err := r.initializeFamily(live, diff); err != nil {
		return r.stats, r.appliedLeases, err
	}
	if err := guard(); err != nil {
		return r.stats, r.appliedLeases, err
	}
	if err := r.createObjects(live, diff); err != nil {
		return r.stats, r.appliedLeases, err
	}
	if err := r.prepareMappings(live, diff); err != nil {
		return r.stats, r.appliedLeases, err
	}
	if err := r.publish(live.Sets, diff); err != nil {
		return r.stats, r.appliedLeases, err
	}
	err := r.collect(live, diff)
	if err != nil && isEBUSY(err) {
		err = fmt.Errorf("%s: %w", ErrCodeCleanupPending, err)
	}
	return r.stats, r.appliedLeases, err
}

func (r *batchRunner) deleteChain(ch *nftables.Chain) error {
	if ch == nil {
		return nil
	}
	if err := r.ensureRoom(2, 256); err != nil {
		return err
	}
	r.conn.FlushChain(ch)
	r.addOp(128)
	r.conn.DelChain(ch)
	r.addOp(128)
	return nil
}

func (r *batchRunner) initializeFamily(live *LiveFamilyState, diff *FamilyDiff) error {
	conn, nftFam := r.conn, live.NftFamily
	if live.Table == nil {
		live.Table = conn.AddTable(&nftables.Table{Family: nftFam, Name: live.TableName})
		r.addOp(128)
		meta := &nftables.Set{Table: live.Table, Name: v2MetaSetName, KeyType: nftables.TypeInteger}
		if err := conn.AddSet(meta, nil); err != nil {
			return err
		}
		live.Sets[v2MetaSetName] = meta
		r.addOp(256)
		if err := r.flush(); err != nil {
			return err
		}
	}

	if diff.UpgradeFromV1 {
		for _, ch := range live.BaseChains {
			if err := r.ensureRoom(1, 128); err != nil {
				return err
			}
			conn.FlushChain(ch)
			r.addOp(128)
		}
		if err := r.flush(); err != nil {
			return err
		}
		for sName, s := range live.Sets {
			if strings.HasPrefix(sName, "vmap_") || strings.HasPrefix(sName, "peers_") {
				if err := r.ensureRoom(1, 128); err != nil {
					return err
				}
				conn.DelSet(s)
				r.addOp(128)
			}
		}
		for tcName, ch := range live.TargetChains {
			if err := r.deleteChain(ch); err != nil {
				return err
			}
			delete(live.TargetChains, tcName)
		}
		// Old v1 tgt_* chains weren't prefixed t_, check all non-base chains via ListChainsOfTableFamily
		chains, err := conn.ListChainsOfTableFamily(nftFam)
		if err != nil {
			return err
		}
		for _, ch := range chains {
			if ch.Table != nil && ch.Table.Name == live.TableName && strings.HasPrefix(ch.Name, "tgt_") {
				if err := r.deleteChain(ch); err != nil {
					return err
				}
			}
		}
		if err := r.flush(); err != nil {
			return err
		}
	}
	if diff.BootstrapV2 {
		return bootstrapV2Family(r, conn, r.nl, live.Table, live.Family, nftFam, live.Sets, live.BaseChains, diff.UpgradeFromV1)
	}
	return nil
}

func (r *batchRunner) createObjects(live *LiveFamilyState, diff *FamilyDiff) error {
	conn, tbl := r.conn, live.Table
	for _, cName := range diff.CreateCounters {
		if err := r.ensureRoom(1, 128); err != nil {
			return err
		}
		conn.AddObject(&nftables.CounterObj{Table: tbl, Name: cName})
		r.addOp(128)
	}
	for _, tok := range diff.CreateMarkChains {
		if err := r.ensureRoom(2, 320); err != nil {
			return err
		}
		ch := conn.AddChain(&nftables.Chain{Table: tbl, Name: fmt.Sprintf("m_%d", tok)})
		r.addOp(128)
		conn.AddRule(&nftables.Rule{
			Table: tbl,
			Chain: ch,
			Exprs: []expr.Any{
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1,
					DestRegister:   1,
					Len:            4,
					Mask:           binaryutil.NativeEndian.PutUint32(^DefaultMarkMask),
					Xor:            binaryutil.NativeEndian.PutUint32(EncodeMarkValue(tok)),
				},
				&expr.Ct{Key: expr.CtKeyMARK, SourceRegister: true, Register: 1},
			},
		})
		r.addOp(192)
	}
	if err := r.flush(); err != nil {
		return err
	}

	for _, pool := range diff.CreatePools {
		var tElems []nftables.SetElement
		for idx, t := range pool.Targets {
			tcName := strings.Replace(pool.Chain, "p_", "t_", 1) + fmt.Sprintf("_%d", idx)
			if err := r.ensureRoom(2, 384); err != nil {
				return err
			}
			tc := live.TargetChains[tcName]
			if tc == nil {
				tc = conn.AddChain(&nftables.Chain{Table: tbl, Name: tcName})
			} else {
				conn.FlushChain(tc)
			}
			r.addOp(128)
			conn.AddRule(&nftables.Rule{
				Table: tbl,
				Chain: tc,
				Exprs: buildSingleDNATExprs(live.Family, t),
			})
			r.addOp(256)
			tElems = append(tElems, nftables.SetElement{
				Key:         binaryutil.NativeEndian.PutUint32(uint32(idx)),
				VerdictData: &expr.Verdict{Kind: expr.VerdictJump, Chain: tcName},
			})
		}
		if err := r.flush(); err != nil {
			return err
		}

		vm := &nftables.Set{
			Table:    tbl,
			Name:     pool.MapName,
			IsMap:    true,
			KeyType:  nftables.TypeInteger,
			DataType: nftables.TypeVerdict,
		}
		if err := r.ensureRoom(1, 256); err != nil {
			return err
		}
		if old := live.PoolMaps[pool.MapName]; old != nil {
			vm = old
			conn.FlushSet(vm)
		} else if err := conn.AddSet(vm, nil); err != nil {
			return err
		}
		r.addOp(256)
		if err := r.addSetElems(vm, tElems); err != nil {
			return err
		}
		if err := r.flush(); err != nil {
			return err
		}

		ngMode := uint32(unix.NFT_NG_INCREMENTAL)
		if pool.Strategy == "rand" {
			ngMode = uint32(unix.NFT_NG_RANDOM)
		}
		if err := r.ensureRoom(2, 384); err != nil {
			return err
		}
		pc := live.PoolChains[pool.Chain]
		if pc == nil {
			pc = conn.AddChain(&nftables.Chain{Table: tbl, Name: pool.Chain})
		} else {
			conn.FlushChain(pc)
		}
		r.addOp(128)
		conn.AddRule(&nftables.Rule{
			Table: tbl,
			Chain: pc,
			Exprs: []expr.Any{
				&expr.Numgen{Register: 1, Modulus: uint32(len(pool.Targets)), Type: ngMode},
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: vm.Name, SetID: vm.ID},
			},
		})
		r.addOp(256)
		if err := r.flush(); err != nil {
			return err
		}
	}
	return nil
}

func (r *batchRunner) prepareMappings(live *LiveFamilyState, diff *FamilyDiff) error {
	sets := live.Sets
	for _, elem := range diff.AcctReplace {
		del, err := buildRawObjMapElemMsgs(live.NftFamily, live.Table.Name, mapAcct, false, []ObjMapElem{elem}, 1)
		if err != nil {
			return err
		}
		add, err := buildRawObjMapElemMsgs(live.NftFamily, live.Table.Name, mapAcct, true, []ObjMapElem{elem}, 1)
		if err != nil {
			return err
		}
		if err := r.replaceRaw(del[0], add[0]); err != nil {
			return err
		}
	}
	if len(diff.AcctAdd) > 0 {
		msgs, err := buildRawObjMapElemMsgs(live.NftFamily, live.Table.Name, mapAcct, true, diff.AcctAdd, r.budget.MaxElemsPerMsg)
		if err != nil {
			return err
		}
		if err := r.execRawMsgs(msgs); err != nil {
			return err
		}
	}
	if err := r.addSetElems(sets[setOwned], keysToSetElems(diff.OwnedAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[setPeerEnforced], keysToSetElems(diff.PeerEnforcedAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[setPeerAllow], keysToSetElems(diff.PeerAllowAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[mapSNATIP], kvToSetElems(diff.SNATIPAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[setMasq], keysToSetElems(diff.MasqAdd)); err != nil {
		return err
	}
	for _, sw := range diff.SNATSwaps {
		key := encodeMarkBytes(sw.Token)
		if err := r.swap(
			removeKey(sets[mapSNATIP], key, sw.DelSNATIP),
			removeKey(sets[setMasq], key, sw.DelMasq),
			addKey(sets[mapSNATIP], key, sw.AddSNATIP, len(sw.AddSNATIP) > 0),
			addKey(sets[setMasq], key, nil, sw.AddMasq),
		); err != nil {
			return err
		}
	}
	if err := r.addSetElems(sets[mapDNATIP], kvToSetElems(diff.DNATIPAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[mapDNATPort], kvToSetElems(diff.DNATPortAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[mapPoolVmap], verdictKVToSetElems(diff.PoolVmapAdd)); err != nil {
		return err
	}
	for _, sw := range diff.DNATSwaps {
		if err := r.swap(dnatEdits(sets, sw)...); err != nil {
			return err
		}
	}
	if err := r.updateLeaseGrants(sets[setLease], sets[setDrop], keysToSetElems(diff.LeaseDel), diff.LeaseAdd); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setDrop], keysToSetElems(diff.DropDel)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[setDrop], keysToSetElems(diff.DropAdd)); err != nil {
		return err
	}
	if len(r.overrunDrops) > 0 {
		overrunElems := make([]nftables.SetElement, 0, len(r.overrunDrops))
		for _, tok := range r.overrunDrops {
			overrunElems = append(overrunElems, nftables.SetElement{Key: encodeMarkBytes(tok)})
		}
		if err := r.addSetElems(sets[setDrop], overrunElems); err != nil {
			return err
		}
	}
	if err := r.addSetElems(sets[setManagedIP], keysToSetElems(diff.ManagedIPAdd)); err != nil {
		return err
	}
	if err := r.addSetElems(sets[setManagedAny], keysToSetElems(diff.ManagedAnyAdd)); err != nil {
		return err
	}
	return r.flush()
}

type setEdit struct {
	set      *nftables.Set
	del, add []nftables.SetElement
}

func removeKey(s *nftables.Set, key []byte, enabled bool) setEdit {
	e := setEdit{set: s}
	if enabled {
		e.del = []nftables.SetElement{{Key: key}}
	}
	return e
}

func addKey(s *nftables.Set, key, value []byte, enabled bool) setEdit {
	e := setEdit{set: s}
	if enabled {
		e.add = []nftables.SetElement{{Key: key, Val: value}}
	}
	return e
}

// Reserve the whole group before queuing any messages. A single owner/port
// must never publish TCP and UDP in separate commits.
func (r *batchRunner) queueGroup(_ int, edits ...setEdit) error {
	// Reserve the entire logical change before queuing any chunk.
	msgs, size := 0, 0
	count := func(n, unit int) {
		limit := min(r.budget.MaxElemsPerMsg, (r.budget.MaxBytes-128)/unit)
		if n == 0 {
			return
		}
		if limit < 1 {
			msgs = r.budget.MaxMsgs + 1
			return
		}
		m := (n + limit - 1) / limit
		msgs += m
		size += 128*m + unit*n
	}
	for _, e := range edits {
		count(len(e.del), 48)
		count(len(e.add), 64)
	}
	if err := r.ensureRoom(msgs, size); err != nil {
		return err
	}
	for _, e := range edits {
		if err := r.delSetElems(e.set, e.del); err != nil {
			return err
		}
		if err := r.addSetElems(e.set, e.add); err != nil {
			return err
		}
	}
	return nil
}

func (r *batchRunner) swap(edits ...setEdit) error {
	if err := r.flush(); err != nil {
		return err
	}
	if err := r.queueGroup(128, edits...); err != nil {
		return err
	}
	return r.flush()
}

func dnatEdits(sets map[string]*nftables.Set, sw TokenDNATSwap) []setEdit {
	key := encodeMarkBytes(sw.Token)
	pool := setEdit{set: sets[mapPoolVmap]}
	if sw.AddPoolVmap != "" {
		pool.add = []nftables.SetElement{{
			Key:         key,
			VerdictData: &expr.Verdict{Kind: expr.VerdictJump, Chain: sw.AddPoolVmap},
		}}
	}
	return []setEdit{
		removeKey(sets[mapDNATIP], key, sw.DelDNATIP),
		removeKey(sets[mapDNATPort], key, sw.DelDNATPort),
		removeKey(sets[mapPoolVmap], key, sw.DelPoolVmap),
		addKey(sets[mapDNATIP], key, sw.AddDNATIP, len(sw.AddDNATIP) > 0),
		addKey(sets[mapDNATPort], key, sw.AddDNATPort, len(sw.AddDNATPort) > 0),
		pool,
	}
}

func ingressEdits(sets map[string]*nftables.Set, pg PublishGroup) []setEdit {
	return []setEdit{
		{sets[mapIngressIP], keysToSetElems(pg.IngressIPDel), kvToSetElems(pg.IngressIPAdd)},
		{sets[mapIngressAny], keysToSetElems(pg.IngressAnyDel), kvToSetElems(pg.IngressAnyAdd)},
		{sets[mapMarkIP], keysToSetElems(pg.MarkIPDel), verdictKVToSetElems(pg.MarkIPAdd)},
		{sets[mapMarkAny], keysToSetElems(pg.MarkAnyDel), verdictKVToSetElems(pg.MarkAnyAdd)},
	}
}

func (r *batchRunner) publish(sets map[string]*nftables.Set, diff *FamilyDiff) error {
	for _, pg := range diff.PublishGroups {
		if err := r.queueGroup(256, ingressEdits(sets, pg)...); err != nil {
			return err
		}
	}
	return r.flush()
}

func (r *batchRunner) collect(live *LiveFamilyState, diff *FamilyDiff) error {
	sets := live.Sets
	if err := r.delSetElems(sets[setManagedIP], keysToSetElems(diff.ManagedIPDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setManagedAny], keysToSetElems(diff.ManagedAnyDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setOwned], keysToSetElems(diff.OwnedDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setPeerEnforced], keysToSetElems(diff.PeerEnforcedDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setPeerAllow], keysToSetElems(diff.PeerAllowDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[mapSNATIP], keysToSetElems(diff.SNATIPDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[setMasq], keysToSetElems(diff.MasqDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[mapDNATIP], keysToSetElems(diff.DNATIPDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[mapDNATPort], keysToSetElems(diff.DNATPortDel)); err != nil {
		return err
	}
	if err := r.delSetElems(sets[mapPoolVmap], keysToSetElems(diff.PoolVmapDel)); err != nil {
		return err
	}
	if err := r.flush(); err != nil {
		return err
	}
	if len(diff.AcctDel) > 0 {
		msgs, err := buildRawObjMapElemMsgs(live.NftFamily, live.Table.Name, mapAcct, false, diff.AcctDel, r.budget.MaxElemsPerMsg)
		if err != nil {
			return err
		}
		if err := r.execRawMsgs(msgs); err != nil {
			return err
		}
	}
	for _, name := range diff.DeletePoolChains {
		if err := r.deleteChain(live.PoolChains[name]); err != nil {
			return err
		}
	}
	for _, tok := range diff.DeleteMarkChains {
		if err := r.deleteChain(live.MarkChains[tok]); err != nil {
			return err
		}
	}
	if err := r.flush(); err != nil {
		return err
	}

	for _, vmName := range diff.DeletePoolMaps {
		if s := live.PoolMaps[vmName]; s != nil {
			if err := r.ensureRoom(1, 128); err != nil {
				return err
			}
			r.conn.DelSet(s)
			r.addOp(128)
		}
	}
	for _, name := range diff.DeleteTargetChains {
		if err := r.deleteChain(live.TargetChains[name]); err != nil {
			return err
		}
	}
	for _, cName := range diff.DeleteCounters {
		if co := live.Counters[cName]; co != nil {
			if err := r.ensureRoom(1, 128); err != nil {
				return err
			}
			r.conn.DeleteObject(co)
			r.addOp(128)
		}
	}
	return r.flush()
}

func bootstrapV2Family(
	r *batchRunner,
	conn *nftables.Conn,
	nl *netlink.Conn,
	tbl *nftables.Table,
	family int,
	nftFam nftables.TableFamily,
	sets map[string]*nftables.Set,
	baseChains map[string]*nftables.Chain,
	forceRebuild bool,
) error {
	ipType := nftables.TypeIPAddr
	if family == 6 {
		ipType = nftables.TypeIP6Addr
	}
	keyIPProtoPort, _ := nftables.ConcatSetType(ipType, nftables.TypeInetProto, nftables.TypeInetService)
	keyProtoPort, _ := nftables.ConcatSetType(nftables.TypeInetProto, nftables.TypeInetService)
	keyMarkIP, _ := nftables.ConcatSetType(nftables.TypeMark, ipType)
	keyMarkDir, _ := nftables.ConcatSetType(nftables.TypeMark, nftables.TypeCTDir)

	setSpecs := []*nftables.Set{
		{Table: tbl, Name: v2MetaSetName, KeyType: nftables.TypeInteger},
		{Table: tbl, Name: setManagedIP, Concatenation: true, KeyType: keyIPProtoPort},
		{Table: tbl, Name: setManagedAny, Concatenation: true, KeyType: keyProtoPort},
		{Table: tbl, Name: mapIngressIP, IsMap: true, Concatenation: true, KeyType: keyIPProtoPort, DataType: nftables.TypeMark},
		{Table: tbl, Name: mapIngressAny, IsMap: true, Concatenation: true, KeyType: keyProtoPort, DataType: nftables.TypeMark},
		{Table: tbl, Name: mapMarkIP, IsMap: true, Concatenation: true, KeyType: keyIPProtoPort, DataType: nftables.TypeVerdict},
		{Table: tbl, Name: mapMarkAny, IsMap: true, Concatenation: true, KeyType: keyProtoPort, DataType: nftables.TypeVerdict},
		{Table: tbl, Name: mapDNATIP, IsMap: true, KeyType: nftables.TypeMark, DataType: ipType},
		{Table: tbl, Name: mapDNATPort, IsMap: true, KeyType: nftables.TypeMark, DataType: nftables.TypeInetService},
		{Table: tbl, Name: mapPoolVmap, IsMap: true, KeyType: nftables.TypeMark, DataType: nftables.TypeVerdict},
		{Table: tbl, Name: mapSNATIP, IsMap: true, KeyType: nftables.TypeMark, DataType: ipType},
		{Table: tbl, Name: setMasq, KeyType: nftables.TypeMark},
		{Table: tbl, Name: setPeerEnforced, KeyType: nftables.TypeMark},
		{Table: tbl, Name: setPeerAllow, Concatenation: true, KeyType: keyMarkIP},
		{Table: tbl, Name: setOwned, KeyType: nftables.TypeMark},
		{Table: tbl, Name: setLease, KeyType: nftables.TypeMark, HasTimeout: true},
		{Table: tbl, Name: setDrop, KeyType: nftables.TypeMark},
	}

	metaWasMissing := sets[v2MetaSetName] == nil
	for _, spec := range setSpecs {
		if sets[spec.Name] != nil {
			continue
		}
		if err := r.ensureRoom(1, 256); err != nil {
			return err
		}
		if err := conn.AddSet(spec, nil); err != nil {
			return err
		}
		sets[spec.Name] = spec
		r.addOp(256)
	}
	if err := r.flush(); err != nil {
		return err
	}

	var acctID uint32
	if sets[mapAcct] == nil {
		msg, id, err := buildRawAddObjMapMsg(nftFam, tbl.Name, mapAcct, keyMarkDir, true, unix.NFT_OBJECT_COUNTER, 0)
		if err != nil {
			return err
		}
		if err := r.execRawMsgs([]netlink.Message{msg}); err != nil {
			return err
		}
		acctID = id
		sets[mapAcct] = &nftables.Set{Table: tbl, Name: mapAcct, ID: acctID}
	} else {
		acctID = sets[mapAcct].ID
	}

	if metaWasMissing || forceRebuild || len(baseChains) == 0 {
		if err := r.addSetElems(sets[v2MetaSetName], []nftables.SetElement{{Key: binaryutil.BigEndian.PutUint32(v2TemplateVersion)}}); err != nil {
			return err
		}
	}

	policyAccept := nftables.ChainPolicyAccept
	hookDefs := []struct {
		name  string
		hook  *nftables.ChainHook
		prio  *nftables.ChainPriority
		ctype nftables.ChainType
	}{
		{"pre_filter", nftables.ChainHookPrerouting, nftables.ChainPriorityRef(-110), nftables.ChainTypeFilter},
		{"pre_nat", nftables.ChainHookPrerouting, nftables.ChainPriorityNATDest, nftables.ChainTypeNAT},
		{"input_guard", nftables.ChainHookInput, nftables.ChainPriorityRef(-10), nftables.ChainTypeFilter},
		{"fwd_filter", nftables.ChainHookForward, nftables.ChainPriorityRef(-10), nftables.ChainTypeFilter},
		{"post_nat", nftables.ChainHookPostrouting, nftables.ChainPriorityNATSource, nftables.ChainTypeNAT},
		{"post_acct", nftables.ChainHookPostrouting, nftables.ChainPriorityRef(110), nftables.ChainTypeFilter},
	}

	for _, hd := range hookDefs {
		ch := baseChains[hd.name]
		needInstall := ch == nil || forceRebuild
		if ch != nil && !needInstall {
			if rules, rErr := conn.GetRules(tbl, ch); rErr != nil {
				return rErr
			} else if len(rules) == 0 || !currentIngressRules(hd.name, rules) {
				needInstall = true
			}
		}
		if ch == nil {
			if err := r.ensureRoom(1, 128); err != nil {
				return err
			}
			ch = conn.AddChain(&nftables.Chain{
				Table: tbl, Name: hd.name, Hooknum: hd.hook, Priority: hd.prio, Type: hd.ctype, Policy: &policyAccept,
			})
			baseChains[hd.name] = ch
			r.addOp(128)
			if err := r.flush(); err != nil {
				return err
			}
		} else if needInstall && hd.name != "post_acct" {
			if err := r.ensureRoom(1+len(buildBaseChainRules(family, hd.name, sets)), 128+512*len(buildBaseChainRules(family, hd.name, sets))); err != nil {
				return err
			}
			conn.FlushChain(ch)
			r.addOp(128)
			// Flush and replace in the same transaction.
		}
		if !needInstall {
			continue
		}

		if hd.name == "post_acct" {
			ruleMsg, err := buildRawObjRefMapRuleMsg(nftFam, tbl.Name, "post_acct", DefaultMarkMask, mapAcct, acctID)
			if err != nil {
				return err
			}
			attrs, err := netlink.MarshalAttributes([]netlink.Attribute{
				{Type: unix.NFTA_RULE_TABLE, Data: []byte(tbl.Name + "\x00")},
				{Type: unix.NFTA_RULE_CHAIN, Data: []byte(hd.name + "\x00")},
			})
			if err != nil {
				return err
			}
			flush := netlink.Message{
				Header: netlink.Header{Type: netlink.HeaderType((unix.NFNL_SUBSYS_NFTABLES << 8) | unix.NFT_MSG_DELRULE), Flags: netlink.Request | netlink.Acknowledge},
				Data:   append(nlExtraHeader(uint8(nftFam), 0), attrs...),
			}
			if err := r.replaceRaw(flush, ruleMsg); err != nil {
				return err
			}
			continue
		}

		rules := buildBaseChainRules(family, hd.name, sets)
		for _, exprs := range rules {
			if err := r.ensureRoom(1, 512); err != nil {
				return err
			}
			conn.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: exprs})
			r.addOp(512)
		}
		if err := r.flush(); err != nil {
			return err
		}
	}
	return nil
}

func buildBaseChainRules(family int, chainName string, sets map[string]*nftables.Set) [][]expr.Any {
	dropSet := sets[setDrop]
	leaseSet := sets[setLease]
	peerEnf := sets[setPeerEnforced]
	peerAllow := sets[setPeerAllow]
	managedIP := sets[setManagedIP]
	managedAny := sets[setManagedAny]
	ingressIP := sets[mapIngressIP]
	ingressAny := sets[mapIngressAny]
	markIP := sets[mapMarkIP]
	markAny := sets[mapMarkAny]
	dnatIP := sets[mapDNATIP]
	dnatPort := sets[mapDNATPort]
	poolVmap := sets[mapPoolVmap]
	snatIP := sets[mapSNATIP]
	masqSet := sets[setMasq]

	owned := sets[setOwned]
	ownedMark := func() []expr.Any {
		return append(markMaskExprs(), &expr.Lookup{SourceRegister: 1, SetName: owned.Name, SetID: owned.ID})
	}
	switch chainName {
	case "pre_filter":
		ipIngressLookup := append(append(matchLocalNewExprs(), loadIPProtoPortExprs(family)...),
			&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: ingressIP.Name, SetID: ingressIP.ID},
		)
		anyIngressLookup := append(append(matchLocalNewExprs(), loadProtoPortExprs()...),
			&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: ingressAny.Name, SetID: ingressAny.ID},
		)
		return [][]expr.Any{
			append(append(untrackedLocal(), loadIPProtoPortExprs(family)...),
				&expr.Lookup{SourceRegister: 1, SetName: managedIP.Name, SetID: managedIP.ID}, &expr.Verdict{Kind: expr.VerdictDrop}),
			append(append(untrackedLocal(), loadProtoPortExprs()...),
				&expr.Lookup{SourceRegister: 1, SetName: managedAny.Name, SetID: managedAny.ID}, &expr.Verdict{Kind: expr.VerdictDrop}),
			// 1. Fenced/paused established flows in both directions
			append(markMaskExprs(),
				&expr.Lookup{SourceRegister: 1, SetName: dropSet.Name, SetID: dropSet.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 2. Peer-enforced established original-direction flows
			append(append([]expr.Any{
				&expr.Ct{Key: expr.CtKeyDIRECTION, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0}},
			}, ownedMark()...),
				&expr.Lookup{SourceRegister: 1, SetName: peerEnf.Name, SetID: peerEnf.ID},
				loadSrcAddrIntoReg9Expr(family),
				&expr.Lookup{SourceRegister: 1, SetName: peerAllow.Name, SetID: peerAllow.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 3. New flow hitting explicit-IP ingress -> drop if in drop_set
			append(append([]expr.Any(nil), ipIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: dropSet.Name, SetID: dropSet.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 4. New flow hitting explicit-IP ingress -> drop if not in lease_set
			append(append([]expr.Any(nil), ipIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: leaseSet.Name, SetID: leaseSet.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 5. New flow hitting explicit-IP ingress -> drop if peer enforced & src not allowed
			append(append([]expr.Any(nil), ipIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: peerEnf.Name, SetID: peerEnf.ID},
				loadSrcAddrIntoReg9Expr(family),
				&expr.Lookup{SourceRegister: 1, SetName: peerAllow.Name, SetID: peerAllow.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// Older kernels reject inverted lookups against maps. Finish this
			// hook after a checked explicit match. A reserved address with no
			// active ingress must still drop before the wildcard is considered.
			append(ipIngressLookup, &expr.Verdict{Kind: expr.VerdictReturn}),
			append(append(matchLocalNewExprs(), loadIPProtoPortExprs(family)...),
				&expr.Lookup{SourceRegister: 1, SetName: managedIP.Name, SetID: managedIP.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 6a. New flow hitting wildcard ingress (not explicit-IP) -> drop if in drop_set
			append(append([]expr.Any(nil), anyIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: dropSet.Name, SetID: dropSet.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 6b. New flow hitting wildcard ingress -> drop if not in lease_set
			append(append([]expr.Any(nil), anyIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: leaseSet.Name, SetID: leaseSet.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			// 6c. New flow hitting wildcard ingress -> drop if peer enforced & src not allowed
			append(append([]expr.Any(nil), anyIngressLookup...),
				&expr.Lookup{SourceRegister: 1, SetName: peerEnf.Name, SetID: peerEnf.ID},
				loadSrcAddrIntoReg9Expr(family),
				&expr.Lookup{SourceRegister: 1, SetName: peerAllow.Name, SetID: peerAllow.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			append(anyIngressLookup, &expr.Verdict{Kind: expr.VerdictReturn}),
			append(append(matchLocalNewExprs(), loadProtoPortExprs()...),
				&expr.Lookup{SourceRegister: 1, SetName: managedAny.Name, SetID: managedAny.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
		}

	case "pre_nat":
		nfFam := uint32(unix.NFPROTO_IPV4)
		if family == 6 {
			nfFam = unix.NFPROTO_IPV6
		}
		dnatProtoRule := func(l4 byte) []expr.Any {
			return append([]expr.Any{
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{l4}},
			}, append(ownedMark(),
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Lookup{SourceRegister: 1, DestRegister: 2, IsDestRegSet: true, SetName: dnatPort.Name, SetID: dnatPort.ID},
				&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: dnatIP.Name, SetID: dnatIP.ID},
				&expr.NAT{Type: expr.NATTypeDestNAT, Family: nfFam, RegAddrMin: 1, RegProtoMin: 2},
			)...)
		}
		return [][]expr.Any{
			append(append(matchLocalNewExprs(), loadIPProtoPortExprs(family)...),
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: markIP.Name, SetID: markIP.ID},
			),
			append(append(matchLocalNewExprs(), loadProtoPortExprs()...),
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: markAny.Name, SetID: markAny.ID},
			),
			dnatProtoRule(byte(unix.IPPROTO_TCP)),
			dnatProtoRule(byte(unix.IPPROTO_UDP)),
			append(ownedMark(),
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: poolVmap.Name, SetID: poolVmap.ID},
			),
		}

	case "input_guard":
		return [][]expr.Any{
			append(ownedMark(),
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			append(append(matchLocalNewExprs(), loadIPProtoPortExprs(family)...),
				&expr.Lookup{SourceRegister: 1, SetName: managedIP.Name, SetID: managedIP.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			append(append(matchLocalNewExprs(), loadProtoPortExprs()...),
				&expr.Lookup{SourceRegister: 1, SetName: managedAny.Name, SetID: managedAny.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
		}

	case "fwd_filter":
		return [][]expr.Any{
			append(markMaskExprs(),
				&expr.Lookup{SourceRegister: 1, SetName: dropSet.Name, SetID: dropSet.ID},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			append(ownedMark(),
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Lookup{SourceRegister: 1, SetName: leaseSet.Name, SetID: leaseSet.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
			append(append([]expr.Any{
				&expr.Ct{Key: expr.CtKeyDIRECTION, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0}},
			}, ownedMark()...),
				&expr.Lookup{SourceRegister: 1, SetName: peerEnf.Name, SetID: peerEnf.ID},
				loadSrcAddrIntoReg9Expr(family),
				&expr.Lookup{SourceRegister: 1, SetName: peerAllow.Name, SetID: peerAllow.ID, Invert: true},
				&expr.Verdict{Kind: expr.VerdictDrop},
			),
		}

	case "post_nat":
		nfFam := uint32(unix.NFPROTO_IPV4)
		if family == 6 {
			nfFam = unix.NFPROTO_IPV6
		}
		return [][]expr.Any{
			append(markMaskExprs(),
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: snatIP.Name, SetID: snatIP.ID},
				&expr.NAT{Type: expr.NATTypeSourceNAT, Family: nfFam, RegAddrMin: 1},
			),
			append(markMaskExprs(),
				&expr.Lookup{SourceRegister: 1, SetName: masqSet.Name, SetID: masqSet.ID},
				&expr.Masq{},
			),
		}
	}
	return nil
}

func keysToSetElems(keys [][]byte) []nftables.SetElement {
	out := make([]nftables.SetElement, 0, len(keys))
	for _, k := range keys {
		out = append(out, nftables.SetElement{Key: k})
	}
	return out
}

func kvToSetElems(kvs []SetElemKV) []nftables.SetElement {
	out := make([]nftables.SetElement, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, nftables.SetElement{Key: kv.Key, Val: kv.Val})
	}
	return out
}

func verdictKVToSetElems(kvs []VerdictElemKV) []nftables.SetElement {
	out := make([]nftables.SetElement, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, nftables.SetElement{
			Key:         kv.Key,
			VerdictData: &expr.Verdict{Kind: expr.VerdictJump, Chain: kv.Chain},
		})
	}
	return out
}

// Only unreferenced pool objects can be prepared in advance. Nothing visible
// to new flows changes until this single, size-checked netlink transaction.
func (r *batchRunner) publishDomain(live *LiveFamilyState, d *FamilyDiff, check func() error) error {
	for _, pool := range d.CreatePools {
		if live.PoolVmap[pool.Token] == pool.Chain {
			return fmt.Errorf("incomplete live pool")
		}
	}
	if err := r.createObjects(live, &FamilyDiff{CreatePools: d.CreatePools}); err != nil {
		return err
	}
	sets := live.Sets
	edits := []setEdit{
		{sets[mapDNATIP], keysToSetElems(d.DNATIPDel), kvToSetElems(d.DNATIPAdd)},
		{sets[mapDNATPort], keysToSetElems(d.DNATPortDel), kvToSetElems(d.DNATPortAdd)},
		{sets[mapPoolVmap], keysToSetElems(d.PoolVmapDel), verdictKVToSetElems(d.PoolVmapAdd)},
	}
	for _, s := range d.DNATSwaps {
		edits = append(edits, dnatEdits(sets, s)...)
	}
	for _, p := range d.PublishGroups {
		edits = append(edits, ingressEdits(sets, p)...)
	}
	if err := check(); err != nil {
		return err
	}
	return r.swap(edits...)
}
