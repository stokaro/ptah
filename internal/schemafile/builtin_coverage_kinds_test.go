package schemafile_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemafile"
)

// TestBuiltinCoverageKinds_ReadInADocumentOfAnotherDialect reads a PostgreSQL
// SQL document whose header carries the ClickHouse `workload_entity` record.
// A runtime's coverage vocabulary holds the kinds of every provider it
// selects, whatever dialect a document names, so the header loads and the
// record is kept as written. That is harmless: the record limits no claim,
// and no PostgreSQL reader, comparison or planner reads the kind, so it plans
// nothing and refuses nothing. The table beside it is read as usual.
func TestBuiltinCoverageKinds_ReadInADocumentOfAnotherDialect(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	directive := coverage.Set{}.With(coverage.Refused(chschema.WorkloadEntityNotDescribed)).Directives()[0]
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte("-- "+directive+"\nCREATE TABLE t (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	database, err := schemafile.LoadPath(t.Context(), path, schemafile.Options{
		Dialect: platform.Postgres, YAML: runtime.YAML(), SQL: runtime.SQL(), HCL: runtime.HCL(),
		CoverageVocabulary: runtime.CoverageVocabulary(),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(database.NotDescribed.Directives(), qt.DeepEquals, []string{directive})
	c.Assert(database.Tables, qt.HasLen, 1)
	c.Assert(database.Tables[0].Name, qt.Equals, "t")
}
