package chtype_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/chtype"
)

// TestRoundingSynonyms_AreTheAliasesTheComparisonReads holds the ClickHouse
// descriptor's rounding synonyms equal to the aliases this package reads. The
// descriptor cannot import this package, so the two are written twice, and an
// alias added to one alone would read a saved plan's statement as one type and
// the comparison's catalog as another.
func TestRoundingSynonyms_AreTheAliasesTheComparisonReads(t *testing.T) {
	c := qt.New(t)
	described, found := platform.Lookup("clickhouse")
	c.Assert(found, qt.IsTrue)
	want := make(map[string]string)
	for alias, name := range chtype.Aliases() {
		want[strings.ToLower(alias)] = name
	}

	c.Assert(described.Rounding.Synonyms, qt.DeepEquals, want)
	c.Assert(len(want) > 60, qt.IsTrue, qt.Commentf("aliases %d", len(want)))
}
