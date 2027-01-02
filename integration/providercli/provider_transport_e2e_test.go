//go:build integration

package providercli_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/runtime"
)

// TestProviderPlansASchemaAboveTheMessageBound plans a schema whose requests
// do not fit one message by themselves. Each of its hundred tables covers a
// model whose definition is a mebibyte long, and one table declares a CHECK
// longer than runtime.MaxMessageBytes, which needs the larger bound. The host
// sends the definition by reference, or the coverage that holds it once, as the
// provider asks. Without either the request would pass the larger bound too.
func TestProviderPlansASchemaAboveTheMessageBound(t *testing.T) {
	for _, mode := range []string{"references", "shared"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			planWideSchema(c, newProviderCLI(c, fixtureSpec(c, "constraints", "FIXTURE_TRANSPORT="+mode)))
		})
	}
}

// planWideSchema plans the hundred tables as the database holds them, and then
// with the long CHECK on one of them.
func planWideSchema(c *qt.C, f providerCLI) {
	c.Helper()
	const tables = 100
	held := make([]string, 0, tables)
	var declared strings.Builder
	declared.WriteString("tables:\n")
	for i := range tables {
		held = append(held, fmt.Sprintf(`CREATE TABLE "t%03d" ("id" INTEGER NOT NULL PRIMARY KEY, "code" TEXT NOT NULL)`, i))
		fmt.Fprintf(&declared, "  t%03d:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n      code: {type: TEXT, not_null: true}\n", i)
	}
	writeSQLite(c, f.databasePath, held...)
	f.declare(c, declared.String())
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)

	check := "code != '" + strings.Repeat("x", runtime.MaxMessageBytes) + "'"
	f.declare(c, strings.Replace(declared.String(), "code: {type: TEXT, not_null: true}",
		`code: {type: TEXT, not_null: true, check: "`+check+`", check_name: t000_code_check}`, 1))

	// The plan holds the check, so a failure prints its outcome alone.
	var planned struct {
		Outcome string `json:"outcome"`
	}
	c.Assert(json.Unmarshal([]byte(f.plan(c)), &planned), qt.IsNil)
	c.Assert(planned.Outcome, qt.Equals, "changes")
}
