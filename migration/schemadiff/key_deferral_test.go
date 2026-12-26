package schemadiff_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// deferralDesired is table slots with a primary key over id declared on the
// table, a UNIQUE over pos and an EXCLUDE over r, each deferring as given.
func deferralDesired(deferrable bool, initially string) *schemamodel.Database {
	return &schemamodel.Database{
		FeatureCoverage: must.Must(pgtable.ExclusionCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
		Tables: []schemamodel.Table{{
			StructName: "S", Name: "slots", PrimaryKey: []string{"id"},
			PrimaryKeyDeferrable: deferrable, PrimaryKeyInitially: initially,
		}},
		Fields: []schemamodel.Field{
			{StructName: "S", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "S", Name: "pos", Type: "INTEGER", Nullable: true},
			{StructName: "S", Name: "r", Type: "INTEGER", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{
			{
				StructName: "S", Table: "slots", Name: "slots_pos_key", Type: "UNIQUE", Columns: []string{"pos"},
				Deferrable: deferrable, Initially: initially,
			},
		},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtable.ExclusionRef("slots", "slots_r_excl", identifier.ForDialect(platform.Postgres)),
			Value: &pgtable.DesiredExclusion{StructName: "S", Exclusion: pgtable.Exclusion{
				UsingMethod: "btree", Elements: "r WITH =", Deferrable: deferrable, Initially: initially,
			}},
		})),
	}
}

// deferralCurrent is table slots as PostgreSQL 18.6 reports it: the reader
// gives a timing only to a deferrable constraint.
func deferralCurrent(deferrable bool, initially string) *catalog.Database {
	key := func(name, kind string, columns ...string) catalog.Constraint {
		return catalog.Constraint{
			Name: name, TableName: "slots", Type: kind, ColumnNames: columns, ColumnName: columns[0],
			Deferrable: deferrable, Initially: initially,
		}
	}
	return &catalog.Database{
		FeatureCoverage: must.Must(pgtable.ExclusionCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
		Tables: []catalog.Table{{Name: "slots", Columns: []catalog.Column{
			{Name: "id", DataType: "integer", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "pos", DataType: "integer", IsNullable: "YES", IsUnique: true},
			{Name: "r", DataType: "integer", IsNullable: "YES"},
		}}},
		Constraints: []catalog.Constraint{key("slots_pkey", "PRIMARY KEY", "id"), key("slots_pos_key", "UNIQUE", "pos")},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtable.ExclusionRef("slots", "slots_r_excl", identifier.ForDialect(platform.Postgres)),
			Value: &pgtable.ObservedExclusion{
				UsingMethod: "btree", Elements: "r WITH =", Deferrable: deferrable, Initially: initially,
			},
		})),
	}
}

// TestCompare_KeyDeferral_Synced compares keys that defer as the database's
// do: nothing is planned. An empty timing and "immediate" are the same timing.
func TestCompare_KeyDeferral_Synced(t *testing.T) {
	tests := []struct {
		name              string
		deferrable        bool
		desiredInitially  string
		databaseInitially string
	}{
		{name: "not deferrable"},
		{name: "deferrable", deferrable: true, databaseInitially: "immediate"},
		{name: "deferred", deferrable: true, desiredInitially: "deferred", databaseInitially: "deferred"},
		{name: "immediate written out", deferrable: true, desiredInitially: "immediate", databaseInitially: "immediate"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := must.Must(schemadiff.CompareWithDialect(
				t.Context(), deferralDesired(test.deferrable, test.desiredInitially),
				deferralCurrent(test.deferrable, test.databaseInitially),
				platform.Postgres, must.Must(builtin.New()),
			))

			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
			c.Assert(diff.FeatureChanges, qt.HasLen, 0)
		})
	}
}

// TestCompare_KeyDeferral_Changed plans a key whose deferral changed as a drop
// and an add. PostgreSQL 18.6 alters the deferral of a foreign key alone:
// `ALTER CONSTRAINT` on a UNIQUE or a primary key answers `is not a foreign key
// constraint` (stokaro/ptah#3824).
func TestCompare_KeyDeferral_Changed(t *testing.T) {
	tests := []struct {
		name              string
		desiredDeferrable bool
		desiredInitially  string
		dbDeferrable      bool
		dbInitially       string
		wantPlan          []string
	}{
		{
			name: "a key starts deferring", desiredDeferrable: true, desiredInitially: "deferred",
			wantPlan: []string{
				`ADD PRIMARY KEY ("id") DEFERRABLE INITIALLY DEFERRED`,
				`ADD CONSTRAINT "slots_pos_key" UNIQUE ("pos") DEFERRABLE INITIALLY DEFERRED`,
				`ADD CONSTRAINT "slots_r_excl" EXCLUDE USING btree (r WITH =) DEFERRABLE INITIALLY DEFERRED`,
			},
		},
		{
			name: "a key stops deferring", dbDeferrable: true, dbInitially: "immediate",
			wantPlan: []string{
				"DROP CONSTRAINT IF EXISTS \"slots_pkey\"\n",
				"ADD PRIMARY KEY (\"id\")\n",
				"ADD CONSTRAINT \"slots_pos_key\" UNIQUE (\"pos\")\n",
				"ADD CONSTRAINT \"slots_r_excl\" EXCLUDE USING btree (r WITH =)\n",
			},
		},
		{
			name: "a key changes its timing", desiredDeferrable: true, desiredInitially: "deferred",
			dbDeferrable: true, dbInitially: "immediate",
			wantPlan: []string{`ADD CONSTRAINT "slots_pos_key" UNIQUE ("pos") DEFERRABLE INITIALLY DEFERRED`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := must.Must(schemadiff.CompareWithDialect(
				t.Context(), deferralDesired(test.desiredDeferrable, test.desiredInitially),
				deferralCurrent(test.dbDeferrable, test.dbInitially),
				platform.Postgres, must.Must(builtin.New()),
			))

			plan, err := planner.GenerateSchemaDiffSQLStatements(
				context.Background(), must.Must(builtin.New()),
				diff, platform.Postgres,
			)

			c.Assert(err, qt.IsNil)
			for _, want := range test.wantPlan {
				c.Assert(strings.Join(plan, "\n")+"\n", qt.Contains, want)
			}
		})
	}
}

// TestCompare_AColumnPrimaryKeyAgainstADeferrableLiveKey plans the key a
// column declares against a live key that defers: the column spelling cannot
// defer, so the key is dropped and added plain. Compared as a flag on the
// column, the two were equal and the deferral stayed forever.
func TestCompare_AColumnPrimaryKeyAgainstADeferrableLiveKey(t *testing.T) {
	c := qt.New(t)
	desired := deferralDesired(false, "")
	desired.Tables[0].PrimaryKey = nil
	desired.Constraints = nil
	desired.FeatureObjects = schemaext.Objects{}
	current := deferralCurrent(true, "deferred")
	current.Constraints = current.Constraints[:1]
	current.FeatureObjects = schemaext.Objects{}
	current.Tables[0].Columns[1].IsUnique = false

	plan, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, platform.Postgres, must.Must(builtin.New()))), platform.Postgres,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.DeepEquals, []string{
		"ALTER TABLE \"slots\" DROP CONSTRAINT IF EXISTS \"slots_pkey\"",
		"ALTER TABLE \"slots\" ADD PRIMARY KEY (\"id\")",
	})
}

// columnKeyPlan is the plan for table slots, whose id is the primary key and
// whose pos is UNIQUE, each declared on its column, against a database that
// holds keys. The schema also declares the tables and fields of more.
func columnKeyPlan(c *qt.C, keys []catalog.Constraint, more schemamodel.Database) []string {
	c.Helper()
	desired := deferralDesired(false, "")
	desired.Tables[0].PrimaryKey = nil
	desired.Fields[1].Unique = true
	desired.Constraints = nil
	desired.FeatureObjects = schemaext.Objects{}
	desired.Tables = append(desired.Tables, more.Tables...)
	desired.Fields = append(desired.Fields, more.Fields...)
	current := deferralCurrent(false, "")
	current.Constraints = keys
	current.FeatureObjects = schemaext.Objects{}

	plan, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		must.Must(schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, must.Must(builtin.New()))), platform.Postgres,
	)
	c.Assert(err, qt.IsNil)
	return plan
}

// TestCompare_AColumnKeyAgainstALiveKeyThatStatesMore plans the plain key a
// column declares against a live key of the same name that defers or takes NULLs
// as equal: neither accepts what the column's key accepts, and PostgreSQL alters
// neither in place. A foreign key to the
// column follows the new key, since the server refuses one that references a
// deferrable key.
func TestCompare_AColumnKeyAgainstALiveKeyThatStatesMore(t *testing.T) {
	primary := catalog.Constraint{Name: "slots_pkey", TableName: "slots", Type: "PRIMARY KEY", ColumnNames: []string{"id"}, ColumnName: "id"}
	unique := catalog.Constraint{Name: "slots_pos_key", TableName: "slots", Type: "UNIQUE", ColumnNames: []string{"pos"}, ColumnName: "pos"}
	deferrable, nullsEqual, deferrablePrimary := unique, unique, primary
	deferrable.Deferrable, deferrable.Initially = true, "immediate"
	nullsEqual.NullsDistinct = new(false)
	deferrablePrimary.Deferrable, deferrablePrimary.Initially = true, "immediate"
	replacedUnique := []string{
		`ALTER TABLE "slots" DROP CONSTRAINT IF EXISTS "slots_pos_key"`,
		"-- Add/modify columns for table: slots\n-- Modify column slots.pos: unique: false -> true\n" +
			`ALTER TABLE "slots" ADD CONSTRAINT "slots_pos_key" UNIQUE ("pos")`,
	}
	referencing := schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "C", Name: "child"}},
		Fields: []schemamodel.Field{{
			StructName: "C", Name: "pos", Type: "INTEGER", Nullable: true, Foreign: "slots(pos)", ForeignKeyName: "child_pos_fkey",
		}},
	}
	for _, test := range []struct {
		name string
		keys []catalog.Constraint
		more schemamodel.Database
		want []string
	}{
		{name: "a deferrable UNIQUE", keys: []catalog.Constraint{primary, deferrable}, want: replacedUnique},
		{name: "a UNIQUE that takes NULLs as equal", keys: []catalog.Constraint{primary, nullsEqual}, want: replacedUnique},
		{name: "a deferrable primary key", keys: []catalog.Constraint{deferrablePrimary, unique}, want: []string{
			`ALTER TABLE "slots" DROP CONSTRAINT IF EXISTS "slots_pkey"`,
			`ALTER TABLE "slots" ADD PRIMARY KEY ("id")`,
		}},
		{name: "a deferrable UNIQUE a new foreign key references", keys: []catalog.Constraint{primary, deferrable}, more: referencing, want: []string{
			"CREATE TABLE \"child\" (\n  \"pos\" INTEGER\n)", replacedUnique[0], replacedUnique[1],
			`ALTER TABLE "child" ADD CONSTRAINT "child_pos_fkey" FOREIGN KEY ("pos") REFERENCES "slots"("pos")`,
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(columnKeyPlan(c, test.keys, test.more), qt.DeepEquals, test.want)
		})
	}
}

// TestCompare_AColumnKeyAgainstItsOwnLiveKey is the control: the keys the
// server builds for the columns plan nothing. Nor does a key that covers another
// column: it accepts the same rows, and a column cannot say what its key covers.
func TestCompare_AColumnKeyAgainstItsOwnLiveKey(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload []string
	}{
		{name: "the plain keys"},
		{name: "keys that cover another column", payload: []string{"r"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := columnKeyPlan(c, []catalog.Constraint{
				{Name: "slots_pkey", TableName: "slots", Type: "PRIMARY KEY", ColumnNames: []string{"id"}, ColumnName: "id", IncludeColumns: test.payload},
				{Name: "slots_pos_key", TableName: "slots", Type: "UNIQUE", ColumnNames: []string{"pos"}, ColumnName: "pos", IncludeColumns: test.payload},
			}, schemamodel.Database{})

			c.Assert(plan, qt.HasLen, 0)
		})
	}
}

// TestCompareSchemas_KeyDeferralPairsWithItself compares a document with
// itself, as `schema diff` between two copies of one file does.
func TestCompareSchemas_KeyDeferralPairsWithItself(t *testing.T) {
	c := qt.New(t)

	diff := must.Must(schemadiff.CompareSchemas(t.Context(), deferralDesired(true, "deferred"), deferralDesired(true, "deferred"), platform.Postgres, must.Must(builtin.New())))

	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
}
