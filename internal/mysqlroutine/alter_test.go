package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/mysqlroutine"
)

// TestAltersInPlace answers true where every change is a characteristic
// ALTER FUNCTION and ALTER PROCEDURE set, and false where any change needs a
// CREATE or the security mode is not one the ALTER writes.
func TestAltersInPlace(t *testing.T) {
	tests := []struct {
		name     string
		changes  map[string]string
		security string
		want     bool
	}{
		{name: "the data access", changes: map[string]string{"data_access": "READS SQL DATA -> MODIFIES SQL DATA"}, want: true},
		{name: "the comment", changes: map[string]string{"comment": " -> audits"}, want: true},
		{name: "the security", changes: map[string]string{"security": "DEFINER -> INVOKER"}, security: "invoker", want: true},
		{
			name:     "all three",
			changes:  map[string]string{"data_access": "x", "comment": "y", "security": "INVOKER -> DEFINER"},
			security: "DEFINER", want: true,
		},
		{name: "no change", changes: make(map[string]string), want: false},
		{name: "the body beside the data access", changes: map[string]string{"data_access": "x", "body": "y"}, want: false},
		{name: "the sql_mode", changes: map[string]string{"sql_mode": "x"}, want: false},
		{name: "the volatility", changes: map[string]string{"volatility": "x"}, want: false},
		{name: "a security the declaration leaves out", changes: map[string]string{"security": "DEFINER -> "}, want: false},
		{name: "an unknown security", changes: map[string]string{"security": "DEFINER -> OWNER"}, security: "OWNER", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.AltersInPlace(test.changes, test.security), qt.Equals, test.want)
		})
	}
}

// TestAlteredDataAccess_HappyPath writes the data access the CREATE would
// write, and the one the volatility implies where the CREATE writes none. A
// NOT DETERMINISTIC function's CONTAINS SQL is written only where the target
// accepts it, since ALTER FUNCTION refuses it with Error 1418 as CREATE
// FUNCTION does.
func TestAlteredDataAccess_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		kind       string
		volatility string
		access     string
		unchecked  bool
		want       string
	}{
		{name: "a procedure", kind: "procedure", volatility: "VOLATILE", access: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
		{name: "implied by VOLATILE", kind: "function", volatility: "VOLATILE", want: "READS SQL DATA"},
		{name: "implied by no volatility", kind: "procedure", want: "READS SQL DATA"},
		{name: "implied by IMMUTABLE", kind: "function", volatility: "IMMUTABLE", want: "CONTAINS SQL"},
		{name: "implied by STABLE", kind: "function", volatility: "STABLE", want: "NO SQL"},
		{name: "a deterministic function", kind: "function", volatility: "IMMUTABLE", access: "NO SQL", want: "NO SQL"},
		{name: "accepted", kind: "function", volatility: "VOLATILE", access: "CONTAINS SQL", unchecked: true, want: "CONTAINS SQL"},
		{name: "not known to be accepted", kind: "function", volatility: "VOLATILE", access: "CONTAINS SQL", want: "READS SQL DATA"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ForDialect("mysql").With(capability.UncheckedFunctionDataAccess, test.unchecked)
			got, err := mysqlroutine.AlteredDataAccess(test.kind, test.volatility, test.access, caps)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestAlteredDataAccess_FailurePath refuses what the CREATE refuses.
func TestAlteredDataAccess_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		volatility string
		access     string
		want       string
	}{
		{name: "a STABLE routine reading data", volatility: "STABLE", access: "READS SQL DATA", want: `a STABLE routine cannot state READS SQL DATA.*`},
		{name: "an unknown data access", volatility: "VOLATILE", access: "WRITES", want: `unknown routine data access "WRITES".*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := mysqlroutine.AlteredDataAccess("function", test.volatility, test.access, capability.ForDialect("mysql"))
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.Equals, "")
		})
	}
}
