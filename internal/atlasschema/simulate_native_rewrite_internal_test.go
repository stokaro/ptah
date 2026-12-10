package atlasschema

// White-box testing required: a plan reaches rewriteRehearsedUnits only
// through the native rehearsal, which a built-in dialect enters with an
// approved input and a live dev server. The plan of SQL text and the
// baseline, which share the rewrite through rewriteRehearsedStatements, are
// driven against ClickHouse under integration/.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
)

// rehearsedPayload is a native operation the rewrite must leave alone.
type rehearsedPayload struct{}

func (rehearsedPayload) Kind() schemaext.Kind { return "rehearsal-test" }

func (p rehearsedPayload) CloneExtension() ast.ExtensionPayload { return p }

// The SQL units of a rehearsed native plan run as the guard rewrites them; a
// native operation and a unit with no SQL are kept, and the plan the units
// came from is not changed, since the target runs it as written.
func TestRewriteRehearsedUnits_HappyPath(t *testing.T) {
	c := qt.New(t)
	units := []renderer.Fragment{
		{SQL: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"},
		{Native: rehearsedPayload{}},
		{SQL: " "},
	}

	got := rewriteRehearsedUnits(units, func(stmt string) string { return stmt + " -- rewritten" })

	c.Assert(got, qt.DeepEquals, []renderer.Fragment{
		{SQL: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id -- rewritten"},
		{Native: rehearsedPayload{}},
		{SQL: " "},
	})
	c.Assert(units[0].SQL, qt.Equals, "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id")
}
