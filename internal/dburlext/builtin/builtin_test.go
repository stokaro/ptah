package builtin_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/dburlext/builtin"
)

// The dialects below are the arms of the switches of internal/atlasurl that
// named engines, written out as they stood when these services replaced them:
// networkDatabaseIdentity read the PostgreSQL family with pgconn, SQL Server
// with msdsn and ClickHouse with clickhouse-go; SameDatabaseEndpoint compared
// SQLite by file. SQL Server's database lives in the URL query, not the path.
var (
	switchEndpoints = []string{"postgres", "cockroachdb", "yugabytedb", "sqlserver", "clickhouse"}
	switchDatabases = []string{"sqlite"}
	switchRename    = []string{"sqlserver"}
	// The engines whose driver lets a query parameter name the database over
	// the path, so their URLs are renamed by a service of their own.
	queryRename = []string{"postgres", "cockroachdb", "yugabytedb", "clickhouse"}
)

func TestLookup_ServesTheArmsOfTheSwitchesItReplaces(t *testing.T) {
	for _, spelling := range platform.DialectSpellings() {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			dialect := platform.NormalizeDialect(spelling)

			services := builtin.Lookup(spelling)

			c.Assert(services.Endpoints != nil, qt.Equals, slices.Contains(switchEndpoints, dialect))
			c.Assert(services.Databases != nil, qt.Equals, slices.Contains(switchDatabases, dialect))
			c.Assert(services.Rename != nil, qt.Equals, slices.Contains(slices.Concat(switchRename, queryRename), dialect))
		})
	}
}

// A root reader serves exactly the dialects whose descriptor states that a
// schema document names objects by absolute paths under the database root,
// so the descriptor and the service cannot disagree about which engines
// have one.
func TestLookup_ServesARootReaderWhereTheDescriptorStatesRootPaths(t *testing.T) {
	for _, spelling := range platform.DialectSpellings() {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			described, found := platform.Lookup(spelling)
			c.Assert(found, qt.IsTrue)

			c.Assert(builtin.Lookup(spelling).Roots != nil, qt.Equals, described.Conversion.DatabaseRootPaths)
		})
	}
}

func TestLookup_FoldsSpellings(t *testing.T) {
	c := qt.New(t)
	c.Assert(builtin.Lookup(" PGX ").Dialects, qt.DeepEquals, builtin.Lookup(platform.Postgres).Dialects)
	c.Assert(builtin.Lookup("mssql").Dialects, qt.DeepEquals, []string{platform.SQLServer})
}

func TestLookup_UnknownDialectTakesTheGenericBehavior(t *testing.T) {
	for _, dialect := range []string{"", "nonesuch", platform.MySQL, platform.Oracle} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			services := builtin.Lookup(dialect)
			c.Assert(services.Dialects, qt.IsNil)
			c.Assert(services.Endpoints, qt.IsNil)
			c.Assert(services.Databases, qt.IsNil)
			c.Assert(services.Rename, qt.IsNil)
			c.Assert(services.Roots, qt.IsNil)
		})
	}
}

// Every dialect a service serves is the canonical name of a built-in dialect,
// so a misspelled one cannot leave its engine on the generic behavior.
func TestDialects_AreBuiltinNames(t *testing.T) {
	c := qt.New(t)
	var names []string
	for _, described := range builtindialects.Descriptors() {
		names = append(names, described.Name)
	}
	for _, dialect := range builtin.Dialects() {
		c.Assert(names, qt.Contains, dialect)
	}
	c.Assert(builtin.Dialects(), qt.HasLen, len(switchEndpoints)+len(switchDatabases))
}
