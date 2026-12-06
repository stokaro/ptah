package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
)

// TestResolveServerVersion_ExternalRoutineLanguages resolves the routine in
// another language than SQL along the path a live connection takes, from the
// version the server reports. MySQL 8.2.0, 8.3.0, 8.4.0, 8.4.11, 8.4.13 and
// 26.10.0 store `CREATE FUNCTION ... LANGUAGE JAVASCRIPT`, 8.1.0 refuses it
// with Error 6001 and 8.0.46 refuses the clause with Error 1064, so a routine
// in JavaScript is refused before a plan for an older server runs rather than
// partway through it. MariaDB's grammar lists no other language, and its
// presets answer false.
func TestResolveServerVersion_ExternalRoutineLanguages(t *testing.T) {
	tests := []struct {
		dialect string
		version string
		want    bool
	}{
		{dialect: "mysql", version: "8.0.46", want: false},
		{dialect: "mysql", version: "8.0.29", want: false},
		{dialect: "mysql", version: "8.0.12", want: false},
		{dialect: "mysql", version: "8.1.0", want: false},
		{dialect: "mysql", version: "8.2.0", want: true},
		{dialect: "mysql", version: "8.3.0", want: true},
		{dialect: "mysql", version: "8.4.0", want: true},
		{dialect: "mysql", version: "9.7.4", want: true},
		{dialect: "mysql", version: "26.10.0", want: true},
		{dialect: "mariadb", version: "12.3.1-MariaDB", want: false},
	}
	for _, test := range tests {
		t.Run(test.dialect+" "+test.version, func(t *testing.T) {
			c := qt.New(t)

			resolved := capability.ResolveServerVersion(test.dialect, test.version).Capabilities

			c.Assert(resolved.Established(capability.ExternalRoutineLanguages), qt.IsTrue)
			c.Assert(resolved.Has(capability.ExternalRoutineLanguages), qt.Equals, test.want)
		})
	}
}
