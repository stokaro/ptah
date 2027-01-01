package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// TestReadSchemaContext_RefusedDefaultACLLoweringFailurePath writes the read
// of a CockroachDB server that refused pg_default_acl back as statements, as
// schema inspect --format sql does. Default privileges may exist on that
// server and the read could not say which, so the kind is recorded as
// unrepresentable and lowering refuses it rather than writing a schema that
// leaves them out in silence. The read itself is pinned by
// TestReadSchemaContext_RecordsARefusedDefaultACLHappyPath.
func TestReadSchemaContext_RefusedDefaultACLLoweringFailurePath(t *testing.T) {
	c := qt.New(t)
	var asked []string
	db := dbtest.Open(c, refusingDefaultACL(pgDefaultACLRefusal, &asked))
	reader := postgres.NewPostgreSQLWireReaderWithCapabilities(db.SQL, "public", platform.CockroachDB, capability.CockroachDB26())
	schema, err := reader.ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	runtime := builtintest.Runtime()
	desired, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), schema, platform.CockroachDB, runtime)
	c.Assert(err, qt.IsNil)

	statements, omissions, err := builtin.GetOrderedCreateStatementsReportingOmissions(desired, platform.CockroachDB, capability.CockroachDB26())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches,
		`.*feature "ptah\.run/pgdefaultprivilege/default-privilege" requires owner lowering for "unrepresentable" knowledge.*`)
	c.Assert(statements, qt.IsNil)
	c.Assert(omissions, qt.IsNil)
}
