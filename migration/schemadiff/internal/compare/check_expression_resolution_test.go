package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/exprkey"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestConstraints_ACheckIsComparedThroughTheServerWhenOneAnswered pins which
// of the two rules decides a CHECK, and that the old one still stands where no
// server answered.
//
// PostgreSQL stores a parse tree rather than the text it was given. Measured on
// 17.11, a declared `score BETWEEN 1 AND 10` is stored as
// `((score >= 1) AND (score <= 10))` and `price >= 0` as
// `(price >= (0)::numeric)`, so a textual comparison planned a DROP and an ADD
// for a constraint nobody had changed -- on every run, at severity destructive
// (stokaro/ptah#2044).
func TestConstraints_ACheckIsComparedThroughTheServerWhenOneAnswered(t *testing.T) {
	const stored = "((score >= 1) AND (score <= 10))"
	tests := []struct {
		name       string
		declared   string
		checks     map[string]config.CheckExpression
		wantAdded  []string
		wantRemove []string
	}{
		{
			// The row the issue is about: the two texts share almost nothing
			// and are the same constraint.
			name:     "the server says the declaration is what the catalog holds",
			declared: "score BETWEEN 1 AND 10",
			checks: map[string]config.CheckExpression{
				checkKey("t", "ck_score"): {Expression: stored, Resolved: true},
			},
		},
		{
			// The control that keeps the fix from being a blanket silence.
			name:     "the server says it is something else",
			declared: "score BETWEEN 1 AND 20",
			checks: map[string]config.CheckExpression{
				checkKey("t", "ck_score"): {Expression: "((score >= 1) AND (score <= 20))", Resolved: true},
			},
			wantAdded:  []string{"ck_score"},
			wantRemove: []string{"ck_score"},
		},
		{
			// A target that decides equivalence itself says the two are two
			// constraints, though the texts read alike: its answer stands.
			name:     "the target decided the declaration differs",
			declared: "score BETWEEN 1 AND 10",
			checks: map[string]config.CheckExpression{
				checkKey("t", "ck_score"): {Expression: stored, Resolved: true, Differs: true},
			},
			wantAdded:  []string{"ck_score"},
			wantRemove: []string{"ck_score"},
		},
		{
			// A refusal says nothing about whether the two agree, so it falls
			// back rather than being read as a difference. The offline
			// comparison reads the BETWEEN PostgreSQL stores as two
			// comparisons by its operator precedence, and finds the two alike.
			name:     "the server refused the declaration",
			declared: "score BETWEEN 1 AND 10",
			checks: map[string]config.CheckExpression{
				checkKey("t", "ck_score"): {},
			},
		},
		{
			// The control: the fallback after a refusal still tells two
			// conditions apart.
			name:     "the server refused a declaration that differs",
			declared: "score BETWEEN 1 AND 20",
			checks: map[string]config.CheckExpression{
				checkKey("t", "ck_score"): {},
			},
			wantAdded:  []string{"ck_score"},
			wantRemove: []string{"ck_score"},
		},
		{
			// No connection at all: every offline comparison.
			name:     "nobody asked a server",
			declared: "score BETWEEN 1 AND 10",
		},
		{
			name:       "nobody asked a server about a declaration that differs",
			declared:   "score BETWEEN 1 AND 20",
			wantAdded:  []string{"ck_score"},
			wantRemove: []string{"ck_score"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			declared := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "score", Type: "INTEGER"}},
				Constraints: []schemamodel.Constraint{{
					StructName: "T", Name: "ck_score", Table: "t",
					Type: "CHECK", CheckExpression: test.declared,
				}},
			}
			live := &catalog.Database{
				Tables: []catalog.Table{{Name: "t", Schema: "public"}},
				Constraints: []catalog.Constraint{{
					Name: "ck_score", TableName: "t", Schema: "public",
					Type: "CHECK", CheckClause: new(stored),
				}},
			}

			compare.ConstraintsWithSemantics(declared, live, diff,
				&config.CompareOptions{Dialect: platform.Postgres, CheckExpressions: test.checks},
				checkSemantics())

			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, test.wantAdded)
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, test.wantRemove)
		})
	}
}

// checkSemantics is the identifier rule a live PostgreSQL connection supplies.
func checkSemantics() identifier.Semantics {
	semantics := identifier.ForDialect(platform.Postgres)
	semantics.DefaultSchema = "public"
	return semantics
}

// checkKey builds a [config.CompareOptions.CheckExpressions] key the way the
// resolver that fills that map does. The literal spelling is not part of the
// contract -- it is an opaque identity -- so a test that wrote one by hand
// would pin the encoding rather than the behavior.
func checkKey(table, constraint string) string {
	return exprkey.Check(checkSemantics(), table, constraint)
}
