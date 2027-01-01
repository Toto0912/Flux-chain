package nftforward

import (
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"os"
	"path/filepath"
	"strings"
)

func stateFile() string {
	if env := strings.TrimSpace(os.Getenv("FLUXCHAIN_NFT_STATE")); env != "" {
		return env
	}
	return filepath.Join(".", "nft-state.json")
}

// StartupInventory does not construct a Coordinator, create a key, seal files,
// consume a WAL, or mint an instance for a missing journal.
func StartupInventory() wire.Startup {
	file := stateFile()
	bad := wire.Startup{State: "unverified"}
	if _, err := os.Stat(file); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return bad
		}
		for _, path := range []string{file + ".bak", file + ".wal", filepath.Join(filepath.Dir(file), ".nft-state.key")} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				return bad
			}
		}
		return wire.Startup{State: "new"}
	}
	st, err := NewJournalStore(file).Load()
	if err != nil || st.Schema != 2 || st.Checksum == "" || verifyArchive(file, st) != nil {
		return bad
	}
	if _, err = os.Stat(file + ".bak"); err == nil {
		backup, e := NewJournalStore(file + ".bak").Load()
		if e != nil || backup.InstanceID != st.InstanceID {
			return bad
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return bad
	}
	if err = mergePending(&st, NewWALStore(file+".wal"), true, NewTokenAllocator(st.Tokens)); err != nil {
		return bad
	}
	return wire.Startup{State: "present", InstanceID: st.InstanceID, Resources: len(st.Items), Pending: len(st.PendingIntents) + len(st.PendingDNS), InventoryDigest: st.Checksum}
}

// Handshake and activation must agree on the recoverable intents, including
// a completed checkpoint whose COMMITTED record never reached the WAL.
func mergePending(st *LocalState, wal *WALStore, existed bool, tokens *TokenAllocator) error {
	if wal != nil {
		pending, err := wal.Replay()
		if err != nil {
			return err
		}
		if len(pending) > 0 && st.PendingIntents == nil {
			st.PendingIntents = make(map[string]IntentRecord)
		}
		for k, rec := range pending {
			if (!existed && rec.InstanceID == "") || (rec.InstanceID != "" && rec.InstanceID != st.InstanceID) {
				return errors.New("pending intent without matching instance checkpoint")
			}
			if done, ok := st.Commands[k]; ok && (done.Success || done.FailureCode == ErrCodeBlocked) && done.RequestDigest == rec.RequestDigest {
				continue
			}
			if old, ok := st.PendingIntents[k]; ok && old.RequestDigest != rec.RequestDigest {
				return errors.New("intent differs from checkpoint")
			}
			st.PendingIntents[k] = rec
		}
	}
	if len(st.PendingIntents) > 0 {
		for _, rec := range st.PendingIntents {
			if err := tokens.reserveIntent(rec); err != nil {
				return err
			}
		}
		st.Tokens = tokens.Snapshot()
	}
	return nil
}
