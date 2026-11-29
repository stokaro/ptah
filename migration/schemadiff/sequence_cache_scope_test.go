package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// cachedSequences declares counter with a cache of declared, and holds it
// with a cache of held that each session keeps.
func cachedSequences(declared, held int64) (*schemamodel.Database, *catalog.Database) {
	return &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "counter", Cache: new(declared)}}},
		&catalog.Database{Sequences: []catalog.Sequence{{Name: "counter", Cache: new(held), CachePerSession: true}}}
}

// A declaration cannot name a cache's scope, so a CockroachDB sequence that
// caches per session compares by its size alone, and a changed size keeps the
// scope the database holds.
func TestCompareWithDialect_SequenceCacheScope(t *testing.T) {
	t.Run("the same size is in sync", func(t *testing.T) {
		c := qt.New(t)
		desired, held := cachedSequences(5, 5)

		diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, platform.CockroachDB, must.Must(builtin.New()))

		c.Assert(err, qt.IsNil)
		c.Assert(diff.SequencesModified, qt.HasLen, 0)
	})
	t.Run("another size keeps the scope", func(t *testing.T) {
		c := qt.New(t)
		desired, held := cachedSequences(3, 5)

		diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, platform.CockroachDB, must.Must(builtin.New()))

		c.Assert(err, qt.IsNil)
		c.Assert(diff.SequencesModified, qt.HasLen, 1)
		c.Assert(diff.SequencesModified[0].Changes, qt.DeepEquals, map[string]string{"cache": "5 -> 3"})
		c.Assert(diff.SequencesModified[0].Desired.CachePerSession, qt.IsTrue)
	})
}
