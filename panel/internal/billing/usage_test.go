package billing

import (
	"errors"
	"math"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/go-sql-driver/mysql"
)

func TestExplicitRollback(t *testing.T) {
	e := &mysql.MySQLError{Number: 1213, SQLState: [5]byte{'4', '0', '0', '0', '1'}}
	if !IsDeadlock(e) || IsDeadlock(errors.Join(store.ErrCommit, e)) || IsDeadlock(&mysql.MySQLError{Number: 1213}) || IsDeadlock(&mysql.MySQLError{Number: 1205, SQLState: e.SQLState}) {
		t.Fatal("retry of an unproven rollback")
	}
	for _, value := range []string{"-1", "01", "18446744073709551616", "+1", ""} {
		if _, err := decimal(value); err == nil {
			t.Fatal(value)
		}
	}
	if n, e := decimal("18446744073709551615"); e != nil || n != math.MaxUint64 {
		t.Fatal(n, e)
	}
	if _, e := Charge(math.MaxUint64, 0, "1.5", 1); e == nil {
		t.Fatal("unchecked overflow")
	}
	for _, m := range []int64{1, 2} {
		one, _ := Charge(1, 0, "1.5", m)
		two, _ := Charge(2, 1, "1.5", m)
		if one*2 != m*2 || one+two != 3*m {
			t.Fatal(m, one, two)
		}
	}
}
