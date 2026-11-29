package postgres_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/postgres"
)

func TestPlanner_SequencesAdded_OrderedBeforeTablesWithOwnershipAfter(t *testing.T) {
	c := qt.New(t)

	// The addition carries the sequence, ownership included: that is what the
	// comparator now builds, and it is what `OWNED BY` is planned from
	// (stokaro/ptah#2315).
	diff := &difftypes.SchemaDiff{
		SequencesAdded: difftypes.SequenceChanges{
			{Name: "order_seq", AsType: "bigint", Cache: new(int64(20)), OwnedBy: "orders.id"},
		},
	}
	desired := &schemamodel.Database{
		Sequences: []schemamodel.Sequence{
			{Name: "order_seq", AsType: "bigint", Cache: new(int64(20)), OwnedBy: "orders.id"},
		},
		Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
		Fields: []schemamodel.Field{{StructName: "Order", Name: "id", Type: "BIGINT", Primary: true}},
	}
	// After the schema exists: a creation carries what CREATE TABLE renders
	// from, derived from the declaration (stokaro/ptah#2315).
	diff.TablesAdded = difftypes.TableCreationsFor(desired, identifier.ForDialect("postgres"), "orders")

	nodes, err := postgres.New().GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		withDeclaredObjects(diff, desired),
	)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("postgres", nodes...)
	c.Assert(err, qt.IsNil)

	createIdx := strings.Index(sql, "CREATE SEQUENCE")
	tableIdx := strings.Index(sql, "CREATE TABLE")
	ownedIdx := strings.Index(sql, "OWNED BY")

	c.Assert(createIdx >= 0, qt.IsTrue, qt.Commentf("CREATE SEQUENCE must be present:\n%s", sql))
	c.Assert(tableIdx >= 0, qt.IsTrue)
	c.Assert(ownedIdx >= 0, qt.IsTrue)
	c.Assert(createIdx < tableIdx, qt.IsTrue, qt.Commentf("CREATE SEQUENCE must precede CREATE TABLE"))
	c.Assert(tableIdx < ownedIdx, qt.IsTrue, qt.Commentf("OWNED BY must follow CREATE TABLE"))
	// The bare CREATE SEQUENCE must not carry an inline OWNED BY.
	c.Assert(sql[createIdx:tableIdx], qt.Not(qt.Contains), "OWNED BY")
}

func TestPlanner_SequencesModified_EmitsAlterForChangedOptionsOnly(t *testing.T) {
	c := qt.New(t)

	diff := &difftypes.SchemaDiff{
		SequencesModified: []difftypes.SequenceDiff{
			{
				SequenceName: "order_seq",
				Changes:      map[string]string{"increment": "1 -> 5", "cache": "20 -> 50"},
				// The option VALUES travel with the change; the map only names
				// which ones moved (stokaro/ptah#2315).
				Desired: schemamodel.Sequence{
					Name: "order_seq", Increment: new(int64(5)), Cache: new(int64(50)), Start: new(int64(1)),
				},
			},
		},
	}

	nodes, err := postgres.New().GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		diff,
	)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("postgres", nodes...)
	c.Assert(err, qt.IsNil)
	sql = legacyRenderedSQL(sql)

	c.Assert(sql, qt.Contains, "ALTER SEQUENCE order_seq")
	c.Assert(sql, qt.Contains, "INCREMENT BY 5")
	c.Assert(sql, qt.Contains, "CACHE 50")
	// START was not in the change set, so it must not be emitted.
	c.Assert(sql, qt.Not(qt.Contains), "START WITH")
}

// A changed cache keeps the scope the change carries: on CockroachDB a cache
// kept per session is altered with PER SESSION CACHE, since CACHE n changes
// the cache each node keeps, which v26.4.1 leaves out of effect while the
// sequence keeps one per session.
func TestPlanner_SequencesModified_AltersTheCacheInItsScope(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		SequencesModified: []difftypes.SequenceDiff{{
			SequenceName: "counter",
			Changes:      map[string]string{"cache": "5 -> 3"},
			Desired:      schemamodel.Sequence{Name: "counter", Cache: new(int64(3)), CachePerSession: true},
		}},
	}

	nodes, err := postgres.NewForDialect(platform.CockroachDB, capability.CockroachDB26()).GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()), diff,
	)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL(platform.CockroachDB, nodes...)
	c.Assert(err, qt.IsNil)

	c.Assert(sql, qt.Contains, `ALTER SEQUENCE "counter" PER SESSION CACHE 3;`)
}

// TestPlanner_SequencesAdded_OrderedBeforeRoutines plans a sequence beside a
// routine whose LANGUAGE sql body takes the sequence's next value, added and
// replaced. The server resolves such a body when it creates the routine, so
// the sequence goes first; after the routine, the server refuses it with
// `relation "order_seq" does not exist`.
func TestPlanner_SequencesAdded_OrderedBeforeRoutines(t *testing.T) {
	routine := schemamodel.Function{Name: "next_order", Returns: "bigint", Language: "sql", Body: "SELECT nextval('order_seq')"}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{
			name: "an added routine",
			diff: &difftypes.SchemaDiff{
				SequencesAdded: difftypes.SequenceChanges{{Name: "order_seq"}},
				FunctionsAdded: difftypes.FunctionChanges{{Function: routine}},
			},
			want: `(?s).*CREATE SEQUENCE "order_seq".*\nCREATE FUNCTION "next_order"\(\) RETURNS bigint.*`,
		},
		{
			name: "a replaced routine",
			diff: &difftypes.SchemaDiff{
				SequencesAdded: difftypes.SequenceChanges{{Name: "order_seq"}},
				FunctionsModified: []difftypes.FunctionDiff{{
					FunctionName: "next_order",
					Changes:      map[string]string{"body": "SELECT 1 -> SELECT nextval('order_seq')"},
					Desired:      routine,
				}},
			},
			want: `(?s).*CREATE SEQUENCE "order_seq".*\nCREATE OR REPLACE FUNCTION "next_order"\(\) RETURNS bigint.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := postgres.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), test.diff)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("postgres", nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Matches, test.want)
		})
	}
}
