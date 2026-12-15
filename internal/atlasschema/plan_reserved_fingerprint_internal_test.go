package atlasschema

// White-box testing required: the saved-plan fingerprint is computed by an
// unexported function that both `schema plan` and the verification before an
// apply call. A black-box test of the helper it reads cannot show that the
// fingerprint leaves the reservation out, and the exported verification needs
// a live provider whose lock creates storage, which the integration tree runs.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
)

// beforeLock is a read of a database that has never held the provider's lock.
func beforeLock(c *qt.C) *catalog.Database {
	c.Helper()
	return &catalog.Database{
		Tables:          []catalog.Table{{Name: "items"}},
		FeatureCoverage: must.Must(pgextension.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
}

func TestPlanSourceFingerprint_SQLServerDatabaseCollation(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	info := catalog.ServerInfo{Dialect: "sqlserver"}
	before := &catalog.Database{CurrentCollate: "Latin1_General_CI_AS"}
	after := &catalog.Database{CurrentCollate: "Latin1_General_BIN"}
	statements := []PlanStatement{{SQL: "ALTER TABLE dbo.t ALTER COLUMN s varchar(20) COLLATE DATABASE_DEFAULT NULL"}}

	planned, err := planSourceFingerprint(c.Context(), before, info, statements, runtime)
	c.Assert(err, qt.IsNil)
	verified, err := planSourceFingerprint(c.Context(), after, info, statements, runtime)
	c.Assert(err, qt.IsNil)

	c.Assert(verified, qt.Not(qt.Equals), planned)
}

// withSubjectAt is read with knowledge that no extension can be at name, as a
// provider records it at a name its storage holds.
func withSubjectAt(c *qt.C, read *catalog.Database, name string) *catalog.Database {
	c.Helper()
	subjects := []schemaext.SubjectCoverage{{Kind: pgextension.ExtensionKind, Subject: pgextension.Ref(name),
		Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "Name is occupied by provider-owned operational storage"}}}
	result := *read
	result.FeatureCoverage = must.Must(pgextension.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, subjects))
	return &result
}

// The lock an apply takes creates the provider's lock object, which the next
// read reserves. The plan computed before it still matches.
func TestPlanSourceFingerprintLeavesOutReservedStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	info := catalog.ServerInfo{Dialect: "postgres"}
	locked := withSubjectAt(c, beforeLock(c), "ptah_locks")
	locked.ReservedNames = []catalog.ReservedName{{ProviderID: "example.org/fixture", Engine: "postgres", Purpose: "lock",
		Identity: pgextension.Ref("ptah_locks")}}

	planned := must.Must(planSourceFingerprint(t.Context(), beforeLock(c), info, nil, runtime))
	verified, err := planSourceFingerprint(t.Context(), locked, info, nil, runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(verified, qt.Equals, planned)
}

// The controls: the same knowledge at a name nothing reserves, and a table
// that appears under the lock's name, are changes the plan was not computed
// against.
func TestPlanSourceFingerprintLeavesOutReservedStorage_FailurePath(t *testing.T) {
	t.Run("knowledge at a name nothing reserves", func(t *testing.T) {
		c := qt.New(t)
		runtime := must.Must(builtin.New())
		info := catalog.ServerInfo{Dialect: "postgres"}

		planned := must.Must(planSourceFingerprint(t.Context(), beforeLock(c), info, nil, runtime))
		verified, err := planSourceFingerprint(t.Context(), withSubjectAt(c, beforeLock(c), "ptah_locks"), info, nil, runtime)

		c.Assert(err, qt.IsNil)
		c.Assert(verified, qt.Not(qt.Equals), planned)
	})
	t.Run("a table under the lock's name", func(t *testing.T) {
		c := qt.New(t)
		runtime := must.Must(builtin.New())
		info := catalog.ServerInfo{Dialect: "postgres"}
		created := beforeLock(c)
		created.Tables = append(created.Tables, catalog.Table{Name: "ptah_locks"})

		planned := must.Must(planSourceFingerprint(t.Context(), beforeLock(c), info, nil, runtime))
		verified, err := planSourceFingerprint(t.Context(), created, info, nil, runtime)

		c.Assert(err, qt.IsNil)
		c.Assert(verified, qt.Not(qt.Equals), planned)
	})
}
