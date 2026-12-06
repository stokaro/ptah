package providerhost

// White-box testing required: the host checks statement ownership at startup
// and binds declaration coverage before comparison.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/tableidentity"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func TestSQLStatementClaimsPreserveSharedDDL(t *testing.T) {
	for _, row := range []struct {
		name  string
		words []string
		want  error
	}{
		{"table", []string{"CREATE", "TABLE"}, provider.ErrProtocol},
		{"view", []string{"CREATE", "OR", "REPLACE", "VIEW"}, provider.ErrProtocol},
		{"broad replacement", []string{"CREATE", "OR", "REPLACE"}, provider.ErrProtocol},
		{"scalar macro", []string{"CREATE", "MACRO"}, nil},
		{"replace scalar macro", []string{"CREATE", "OR", "REPLACE", "MACRO"}, nil},
		{"named pragma", []string{"PRAGMA", "CREATE_FTS_INDEX"}, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			description := &protocol.Description{Engines: []*protocol.Engine{{Id: "fixture",
				SqlSchema: &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_FRAGMENTS,
					Statements: []*protocol.SQLStatementClaim{{Words: row.words}}}}}}

			c.Assert(checkSQLStatementClaims(description), qt.ErrorIs, row.want)
		})
	}
}

func TestSQLStatementCoverageBindsStandaloneObjectsToTheirTarget(t *testing.T) {
	for _, row := range []struct {
		target string
		want   schemaext.KnowledgeState
	}{
		{"fixture", schemaext.Complete},
		{"other", schemaext.Uninspected},
	} {
		t.Run(row.target, func(t *testing.T) {
			c := qt.New(t)
			host := sqlCoverageTarget("other").host
			kind := schemaext.Kind("example.org/fixture/topic")
			coverage, err := host.sqlClaimCoverage("fixture", []schemaext.Kind{kind}, sqlext.Statement)
			c.Assert(err, qt.IsNil)
			target, err := schemaext.NewTargetSelection(row.target)
			c.Assert(err, qt.IsNil)

			bound, err := tableidentity.BindComparisonCoverage(coverage, target, identifier.Semantics{})

			c.Assert(err, qt.IsNil)
			ref := objectidentity.ID{Kind: objectidentity.Kind(kind), Schema: scopePart("main"), Name: scopePart("events")}
			c.Assert(bound.Lookup(kind, ref).State, qt.Equals, row.want)
		})
	}
}
