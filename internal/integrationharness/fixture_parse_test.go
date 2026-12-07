package integrationharness_test

import (
	"io/fs"
	"os"
	"path"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/integrationharness"
)

// fixtureVersionFloor is the fewest fixture versions this test parses. A
// directory walk that found none would otherwise pass with nothing checked.
const fixtureVersionFloor = 40

// providerFixtureVersions are the versions that declare objects of the YDB
// provider, such as a topic. The built-in runtime refuses their directives,
// and no scenario of this harness loads them.
var providerFixtureVersions = []string{
	"048-ydb-topics", "049-ydb-coordination-nodes", "050-ydb-replication", "052-ydb-secrets",
	"053-ydb-external-sources", "054-ydb-resource-pools", "055-ydb-streaming-queries",
}

// TestFixtureVersions_HappyPath parses every version of the integration
// fixture series as the Docker scenarios parse it, with the built-in runtime's
// exhaustive annotation set. A directive the parse refuses, such as a name no
// directive has in a comment no struct owns, fails the scenario that loads the
// version; this finds it without a database.
func TestFixtureVersions_HappyPath(t *testing.T) {
	c := qt.New(t)
	entries, err := fs.ReadDir(os.DirFS(fixturesRoot), path.Join("fixtures", "entities"))
	c.Assert(err, qt.IsNil)
	entries = slices.DeleteFunc(entries, func(entry fs.DirEntry) bool {
		return slices.Contains(providerFixtureVersions, entry.Name())
	})
	c.Assert(len(entries) >= fixtureVersionFloor, qt.IsTrue, qt.Commentf("found %d fixture versions", len(entries)))

	for _, entry := range entries {
		t.Run(entry.Name(), func(t *testing.T) {
			c := qt.New(t)
			vem, err := integrationharness.NewVersionedEntityManager(os.DirFS(fixturesRoot))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() {
				c.Check(vem.Cleanup(), qt.IsNil)
			})

			c.Assert(vem.LoadEntityVersion(entry.Name()), qt.IsNil)
			_, err = vem.GenerateSchemaFromEntities()

			c.Assert(err, qt.IsNil)
		})
	}
}
