package clickhousecomparison_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/internal/clickhousecomparison"
)

func TestRedactedViewLiteralIsUnknownWithoutHidingOtherChanges(t *testing.T) {
	c := qt.New(t)
	const observed = "SELECT n FROM remote('server', 'source', 'events', 'reader', '[HIDDEN]')"
	pairs := []schemacomparison.ViewQueryPair{
		{Held: observed, Declared: "SELECT n FROM remote('server', 'source', 'events', 'reader', 'placeholder')"},
		{Held: observed, Declared: "SELECT n, label FROM remote('server', 'source', 'events', 'reader', 'placeholder')"},
		{Held: observed, Declared: "SELECT n FROM remote('server', 'source', 'other_events', 'reader', 'placeholder')"},
	}
	semantics := identifier.ForDialect(platform.ClickHouse)
	semantics.DefaultSchema = "analytics"

	answers, err := (clickhousecomparison.ViewQueries{}).EquivalentViewQueries(t.Context(), schemacomparison.ViewQueriesRequest{
		Identifiers: semantics, Pairs: pairs,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(answers, qt.DeepEquals, []schemacomparison.ViewQueryAnswer{
		schemacomparison.ViewQueryEquivalent, schemacomparison.ViewQueryUndecided, schemacomparison.ViewQueryUndecided,
	})
	c.Assert(clickhousecomparison.HasRedactedLiteral(observed), qt.IsTrue)
	c.Assert(clickhousecomparison.HasRedactedLiteral("SELECT n /* '[HIDDEN]' */ FROM source"), qt.IsFalse)
}
