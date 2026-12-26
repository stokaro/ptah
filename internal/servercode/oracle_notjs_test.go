//go:build !js

package servercode_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/sijms/go-ora/v3/network"

	"ptah.run/internal/servercode"
)

// Oracle gives a number and no SQLSTATE. The driver does not build for js/wasm,
// so this row lives apart from the others.
func TestRead_OracleGivesANumber(t *testing.T) {
	c := qt.New(t)
	state, number := servercode.Read(fmt.Errorf("oracle: %w", &network.OracleError{ErrCode: 1, ErrMsg: "ORA-00001: unique constraint violated"}))
	c.Assert(state, qt.Equals, "")
	c.Assert(number, qt.Equals, 1)
}

// ORA-00001 is Oracle's unique violation. A missing parent key (ORA-02291), a
// NULL into a NOT NULL column (ORA-01400), insufficient privileges, an
// exceeded quota and the two lost-connection errors are not.
func TestUniqueViolation_Oracle(t *testing.T) {
	tests := []struct {
		code int
		want bool
	}{
		{code: 1, want: true},
		{code: 2291},
		{code: 1400},
		{code: 1031},
		{code: 1536},
		{code: 3113},
		{code: 3114},
		{code: 60},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("ORA-%05d", test.code), func(t *testing.T) {
			c := qt.New(t)
			err := fmt.Errorf("oracle: %w", &network.OracleError{ErrCode: test.code})
			c.Assert(servercode.UniqueViolation(err), qt.Equals, test.want)
		})
	}
}

// Oracle ends a session, loses an instance and leaves a distributed
// transaction in doubt under these numbers. A refused statement and a deadlock
// are answers.
func TestOutcomeOpen_Oracle(t *testing.T) {
	tests := []struct {
		code int
		want bool
	}{
		{code: 28, want: true},
		{code: 1089, want: true},
		{code: 1092, want: true},
		{code: 2050, want: true},
		{code: 2053, want: true},
		{code: 2054, want: true},
		{code: 3113, want: true},
		{code: 3135, want: true},
		{code: 12537, want: true},
		{code: 25405, want: true},
		{code: 955},
		{code: 60},
		{code: 159},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("ORA-%05d", test.code), func(t *testing.T) {
			c := qt.New(t)
			err := fmt.Errorf("oracle: %w", &network.OracleError{ErrCode: test.code})
			c.Assert(servercode.OutcomeOpen(err), qt.Equals, test.want)
		})
	}
}
