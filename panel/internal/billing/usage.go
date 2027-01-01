package billing

import (
	"context"
	"database/sql"
	"errors"
	"math"

	"regexp"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-sql-driver/mysql"
)

var (
	RuleName     = regexp.MustCompile(`^([1-9][0-9]*)_([1-9][0-9]*)_(0|[1-9][0-9]*)(?:_(tcp|udp|tls))?$`)
	ChainName    = regexp.MustCompile(`^fc_([1-9][0-9]*)_(tcp|udp)$`)
	ErrOwnership = errors.New("unrecognized usage owner")
	ErrInvalid   = errors.New("invalid usage")
	ErrRollback  = errors.New("confirmed rollback")
)

type Service struct {
	ID, UID, Grant int64
	Protocol       string
	Chain          bool
}

func Parse(name string) (Service, bool) {
	var s Service
	if m := ChainName.FindStringSubmatch(name); m != nil {
		id, e := strconv.ParseInt(m[1], 10, 64)
		return Service{ID: id, Protocol: m[2], Chain: true}, e == nil
	}
	m := RuleName.FindStringSubmatch(name)
	if m == nil {
		return s, false
	}
	var e error
	s.ID, e = strconv.ParseInt(m[1], 10, 64)
	if e != nil {
		return Service{}, false
	}
	s.UID, e = strconv.ParseInt(m[2], 10, 32)
	if e != nil {
		return Service{}, false
	}
	s.Grant, e = strconv.ParseInt(m[3], 10, 32)
	s.Protocol = m[4]
	return s, e == nil
}
func IsDeadlock(e error) bool {
	var err *mysql.MySQLError
	return !errors.Is(e, store.ErrCommit) && errors.As(e, &err) && err.Number == 1213 && string(err.SQLState[:]) == "40001"
}
func Transaction(ctx context.Context, db *store.DB, fn func(*sql.Tx) error) error {
	for attempt := 0; attempt < 2; attempt++ {
		e := db.Tx(ctx, fn)
		if !IsDeadlock(e) {
			return e
		}
	}
	return ErrRollback
}

// Charge floors exactly once. For nftables, old is the acknowledged raw
// cumulative value. For GOST it is always zero.
func Charge(raw, old uint64, ratio string, mode int64) (int64, error) {
	n, err := wire.Charge(raw, old, ratio, mode)
	if err != nil {
		return 0, ErrInvalid
	}
	return n, nil
}
func Add(r Row, d, u int64) (Row, error) {
	if d < 0 || u < 0 || r.I("in_flow") > math.MaxInt64-d || r.I("out_flow") > math.MaxInt64-u {
		return nil, ErrInvalid
	}
	return Row{"in_flow": r.I("in_flow") + d, "out_flow": r.I("out_flow") + u}, nil
}
func decimal(v string) (uint64, error) {
	n, e := strconv.ParseUint(v, 10, 64)
	if e != nil || strconv.FormatUint(n, 10) != v {
		return 0, ErrInvalid
	}
	return n, nil
}
