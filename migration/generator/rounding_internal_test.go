package generator

// White-box testing required: the exported path that writes a migration file,
// GenerateMigration, needs a live connection, and every engine whose descriptor
// states a rounding condition is a server; SQLite states none. These tests drive
// planGeneratedMigrationSpecs, the offline step that renders the files, with a
// comparison of a PostgreSQL read. The exported path, on each engine, is covered
// by integration/valuerounding.

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// roundingDeclaration declares prices.amount as numeric(8,1), and roundingRead is a
// read of the same table holding numeric(8,3): a change that keeps fewer digits after
// the point.
func roundingDeclaration() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Price", Name: "prices"}},
		Fields: []schemamodel.Field{{StructName: "Price", Name: "amount", Type: "numeric(8,1)", Nullable: true}},
	}
}

func roundingRead() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{{
		Name: "prices", Type: "BASE TABLE",
		Columns: []catalog.Column{{Name: "amount", DataType: "numeric(8,3)", ColumnType: "numeric(8,3)", IsNullable: "YES"}},
	}}}
}

func roundingDiff(c *qt.C) *difftypes.SchemaDiff {
	diff, err := schemadiff.CompareWithDialect(c.Context(), roundingDeclaration(), roundingRead(), "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	return diff
}

func planRoundingSpecs(c *qt.C, policy DiffPolicy, qualifier atlasmigrate.Qualifier) generatedMigrationSpec {
	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		roundingDiff(c), roundingDeclaration(), roundingRead(),
		postgresInfo(capability.Postgres16()), 100, "lower_scale", policy, qualifier,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	return specs[0]
}

const roundingCheckLine = `-- +ptah check kind=rounded-values name="prices.amount" assert="SELECT CASE WHEN EXISTS ` +
	`(SELECT 1 FROM ""prices"" WHERE CAST(""amount"" AS numeric) IS DISTINCT FROM CAST(""amount"" AS numeric(8,1))) ` +
	`THEN 0 ELSE 1 END"`

// TestPlanGeneratedMigrationSpecs_RoundingChecksTheUpFile writes the check the up file
// carries before the statement that converts the column, so the run that applies it
// reads the rows of the database it runs on. The down file widens the column back and
// carries no check.
func TestPlanGeneratedMigrationSpecs_RoundingChecksTheUpFile(t *testing.T) {
	c := qt.New(t)

	spec := planRoundingSpecs(c, DiffPolicy{}, atlasmigrate.Qualifier{})

	c.Assert(spec.UpSQL, qt.Contains, "-- column \"amount\" of table \"prices\" goes from numeric(8,3) to numeric(8,1), "+
		"which keeps fewer digits after the point; the check refuses the migration while a row holds a value the server "+
		"would round or cut\n"+roundingCheckLine+"\n\n")
	alter := strings.Index(spec.UpSQL, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`)
	c.Assert(alter > strings.Index(spec.UpSQL, roundingCheckLine), qt.IsTrue, qt.Commentf("%s", spec.UpSQL))
	c.Assert(spec.DownSQL, qt.Not(qt.Contains), "+ptah check")
}

// TestPlanGeneratedMigrationSpecs_AllowedRoundingWritesANote writes, with the rounding
// allowed, a note in place of the check: no check reads the rows when the file runs.
func TestPlanGeneratedMigrationSpecs_AllowedRoundingWritesANote(t *testing.T) {
	c := qt.New(t)

	spec := planRoundingSpecs(c, DiffPolicy{AllowValueRounding: true}, atlasmigrate.Qualifier{})

	c.Assert(spec.UpSQL, qt.Contains, "-- column \"amount\" of table \"prices\" goes from numeric(8,3) to numeric(8,1), "+
		"which keeps fewer digits after the point; the rounding was allowed when this file was generated, so no check "+
		"reads the rows and the server rounds or cuts each value to the new digits\n\n")
	c.Assert(spec.UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(spec.UpSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`)
}

// TestPlanGeneratedMigrationSpecs_QualifiedRoundingCheckReadsTheQualifiedTable reads the
// table in the schema the qualifier writes into the statements, which is where the file
// converts the column.
func TestPlanGeneratedMigrationSpecs_QualifiedRoundingCheckReadsTheQualifiedTable(t *testing.T) {
	c := qt.New(t)
	qualifier, err := atlasmigrate.ParseQualifier("tenant")
	c.Assert(err, qt.IsNil)

	spec := planRoundingSpecs(c, DiffPolicy{}, qualifier)

	c.Assert(spec.UpSQL, qt.Contains, `-- +ptah check kind=rounded-values name="tenant.prices.amount" assert="SELECT CASE `+
		`WHEN EXISTS (SELECT 1 FROM ""tenant"".""prices"" WHERE`)
	c.Assert(spec.UpSQL, qt.Contains, `ALTER TABLE "tenant"."prices" ALTER COLUMN "amount" TYPE`)
}

// TestPlanGeneratedMigrationSpecs_NoRoundingWritesNoCheck is the control: a change that
// keeps every digit after the point writes neither a check nor a note.
func TestPlanGeneratedMigrationSpecs_NoRoundingWritesNoCheck(t *testing.T) {
	c := qt.New(t)
	desired := roundingDeclaration()
	desired.Fields[0].Type = "numeric(10,3)"
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, roundingRead(), "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)

	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, roundingRead(), postgresInfo(capability.Postgres16()), 100, "widen", DiffPolicy{}, atlasmigrate.Qualifier{},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	c.Assert(specs[0].UpSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`)
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "fewer digits after the point")
}

// planSplitRoundingSpecs plans the rounding change beside a PostgreSQL enum value
// addition, which leads in a file of its own, so the column type change lands in
// the transactional file of a split plan.
func planSplitRoundingSpecs(c *qt.C, policy DiffPolicy) []generatedMigrationSpec {
	diff := roundingDiff(c)
	diff.EnumsModified = []difftypes.EnumDiff{{EnumName: "status", ValuesAdded: []string{"archived"}}}
	desired := roundingDeclaration()
	desired.Enums = []schemamodel.Enum{{Name: "status", Values: []string{"active", "archived"}}}
	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, roundingRead(), postgresInfo(capability.Postgres16()), 100, "lower_scale", policy,
		atlasmigrate.Qualifier{},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 2)
	c.Assert(specs[0].Name, qt.Equals, "lower_scale_enum_values")
	c.Assert(specs[1].Name, qt.Equals, "lower_scale_transactional")
	return specs
}

// TestPlanGeneratedMigrationSpecs_SplitPlanChecksTheTransactionalFile writes the check
// into the file that converts the column, the transactional one, and none into the
// enum file that leads it.
func TestPlanGeneratedMigrationSpecs_SplitPlanChecksTheTransactionalFile(t *testing.T) {
	c := qt.New(t)

	specs := planSplitRoundingSpecs(c, DiffPolicy{})

	c.Assert(specs[0].UpSQL, qt.Contains, `ALTER TYPE "status" ADD VALUE 'archived';`)
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "fewer digits after the point")
	c.Assert(specs[1].UpSQL, qt.Contains, roundingCheckLine+"\n")
	c.Assert(specs[1].UpSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`)
}

// TestPlanGeneratedMigrationSpecs_SplitPlanWritesTheNoteUnderTheOptIn holds the split
// plan to the opt-in: with the rounding allowed, the transactional file carries the
// note in place of the check, and the enum file carries neither.
func TestPlanGeneratedMigrationSpecs_SplitPlanWritesTheNoteUnderTheOptIn(t *testing.T) {
	c := qt.New(t)

	specs := planSplitRoundingSpecs(c, DiffPolicy{AllowValueRounding: true})

	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "fewer digits after the point")
	c.Assert(specs[1].UpSQL, qt.Contains, "the rounding was allowed when this file was generated, so no check reads "+
		"the rows and the server rounds or cuts each value to the new digits\n")
	c.Assert(specs[1].UpSQL, qt.Not(qt.Contains), "+ptah check")
}

// A widening accepts values the original type cannot keep. Its rollback must
// read those values when the down file runs, even though the up file is safe.
func TestPlanGeneratedMigrationSpecs_RoundingChecksTheDownFile(t *testing.T) {
	tests := []struct {
		name      string
		qualifier string
		table     string
		probe     string
		alter     string
	}{
		{"unqualified", "", "prices", `FROM ""prices"" WHERE`, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`},
		{"qualified", "tenant", "tenant.prices", `FROM ""tenant"".""prices"" WHERE`, `ALTER TABLE "tenant"."prices" ALTER COLUMN "amount" TYPE`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			qualifier, err := atlasmigrate.ParseQualifier(test.qualifier)
			c.Assert(err, qt.IsNil)
			spec := planWideningSpecs(c, DiffPolicy{}, qualifier)

			c.Assert(spec.UpSQL, qt.Not(qt.Contains), "+ptah check")
			check := `-- +ptah check kind=rounded-values name="` + test.table + `.amount"`
			c.Assert(spec.DownSQL, qt.Contains, check)
			c.Assert(spec.DownSQL, qt.Contains, test.probe)
			c.Assert(spec.DownSQL, qt.Contains, test.alter)
			c.Assert(spec.DownSQL, qt.Contains, "AS numeric(8,1)")
			c.Assert(strings.Index(spec.DownSQL, check) < strings.Index(spec.DownSQL, "ALTER TABLE"), qt.IsTrue)
		})
	}
}

func TestPlanGeneratedMigrationSpecs_AllowedRollbackRoundingWritesANote(t *testing.T) {
	c := qt.New(t)
	spec := planWideningSpecs(c, DiffPolicy{AllowValueRounding: true}, atlasmigrate.Qualifier{})

	c.Assert(spec.UpSQL, qt.Not(qt.Contains), "fewer digits after the point")
	c.Assert(spec.DownSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(spec.DownSQL, qt.Contains, "the rounding was allowed when this file was generated, so no check reads the rows")
	c.Assert(spec.DownSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE`)
}

// TestPlanGeneratedMigrationSpecs_UnreadRollbackChecksForNoValue is a widening
// whose rollback this build cannot read the values of. No comparison of a
// converted value says whether one survives, so the down file carries a check
// that refuses the migration while the column holds a non-NULL value.
func TestPlanGeneratedMigrationSpecs_UnreadRollbackChecksForNoValue(t *testing.T) {
	c := qt.New(t)
	desired, current, diff := unreadWideningDiff(c)

	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, current, postgresInfo(capability.Postgres16()), 100, "widen_scale",
		DiffPolicy{ValueRoundingRequest: "--allow-value-rounding"}, atlasmigrate.Qualifier{},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	c.Assert(specs[0].DownSQL, qt.Contains, `-- column "amount" of table "prices" goes from numeric(8,3) to numeric(8,1), `+
		`which converts from or to a type Ptah reads no values of; the check refuses the migration while the column holds a non-NULL value`)
	c.Assert(specs[0].DownSQL, qt.Contains, `-- +ptah check kind=rounded-values name="prices.amount" `+
		`keep="keep the type the column holds" `+
		`assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""prices"" WHERE ""amount"" IS NOT NULL) THEN 0 ELSE 1 END"`)
}

// TestPlanGeneratedMigrationSpecs_AllowedUnreadRollbackWritesANote is the same
// widening with the rounding allowed: the down file carries the note in place of
// the check, so whoever runs it reads that no check reads the rows.
func TestPlanGeneratedMigrationSpecs_AllowedUnreadRollbackWritesANote(t *testing.T) {
	c := qt.New(t)
	desired, current, diff := unreadWideningDiff(c)

	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, current, postgresInfo(capability.Postgres16()), 100, "widen_scale",
		DiffPolicy{AllowValueRounding: true}, atlasmigrate.Qualifier{},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	c.Assert(specs[0].DownSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].DownSQL, qt.Contains, "the rounding was allowed when this file was generated, so no check reads the rows")
	c.Assert(specs[0].DownSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1)`)
}

// unreadWideningDiff is the widening [planWideningSpecs] plans, with the rounding
// of its rollback marked as one whose values this build cannot read.
func unreadWideningDiff(c *qt.C) (*schemamodel.Database, *catalog.Database, *difftypes.SchemaDiff) {
	c.Helper()
	desired := roundingDeclaration()
	desired.Fields[0].Type = "numeric(8,3)"
	current := roundingRead()
	current.Tables[0].Columns[0].DataType = "numeric(8,1)"
	current.Tables[0].Columns[0].ColumnType = "numeric(8,1)"
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].ReverseRounding, qt.IsNotNil)
	diff.TablesModified[0].ColumnsModified[0].ReverseRounding.Unread = true
	return desired, current, diff
}

func planWideningSpecs(c *qt.C, policy DiffPolicy, qualifier atlasmigrate.Qualifier) generatedMigrationSpec {
	c.Helper()
	desired := roundingDeclaration()
	desired.Fields[0].Type = "numeric(8,3)"
	current := roundingRead()
	current.Tables[0].Columns[0].DataType = "numeric(8,1)"
	current.Tables[0].Columns[0].ColumnType = "numeric(8,1)"
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, current, postgresInfo(capability.Postgres16()), 100, "widen_scale", policy, qualifier,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	return specs[0]
}

// An enum addition puts the type conversion in a separate transactional file.
// Only that file's down body converts values to the original, smaller scale.
func TestPlanGeneratedMigrationSpecs_SplitWideningChecksOnlyTheTransactionalDownFile(t *testing.T) {
	c := qt.New(t)
	desired := roundingDeclaration()
	desired.Fields[0].Type = "numeric(8,3)"
	desired.Enums = []schemamodel.Enum{{Name: "status", Values: []string{"active", "archived"}}}
	current := roundingRead()
	current.Tables[0].Columns[0].DataType = "numeric(8,1)"
	current.Tables[0].Columns[0].ColumnType = "numeric(8,1)"
	current.Enums = []catalog.Enum{{Name: "status", Values: []string{"active"}}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)

	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, current, postgresInfo(capability.Postgres16()), 100, "widen_scale", DiffPolicy{}, atlasmigrate.Qualifier{},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 2)
	c.Assert(specs[0].Name, qt.Equals, "widen_scale_enum_values")
	c.Assert(specs[1].Name, qt.Equals, "widen_scale_transactional")
	c.Assert(specs[0].UpSQL, qt.Contains, `ALTER TYPE "status" ADD VALUE 'archived';`)
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[1].UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].DownSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].DownSQL, qt.Not(qt.Contains), "fewer digits after the point")
	c.Assert(specs[1].DownSQL, qt.Contains, roundingCheckLine+"\n")
	c.Assert(specs[1].DownSQL, qt.Contains, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1)`)
	c.Assert(strings.Index(specs[1].DownSQL, roundingCheckLine) < strings.Index(specs[1].DownSQL, "ALTER TABLE"), qt.IsTrue)
}

// TestPlanGeneratedMigrationSpecs_TextBackToANumberChecksForNoValue is a change of a
// real column to text, whose forward conversion keeps every value and whose
// rollback converts text back to real, which this build reads no values of. The down
// file carries the check that refuses it while the column holds a value, as the up
// file of text to real would. Without it, `migrations down` cast the text written
// since the up back to real unread, and the server rounded each value
// (stokaro/ptah#7416).
func TestPlanGeneratedMigrationSpecs_TextBackToANumberChecksForNoValue(t *testing.T) {
	c := qt.New(t)
	desired := roundingDeclaration()
	desired.Fields[0].Type = "text"
	current := roundingRead()
	current.Tables[0].Columns[0].DataType = "real"
	current.Tables[0].Columns[0].ColumnType = "real"
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)

	specs, _, err := planGeneratedMigrationSpecs(c.Context(), must.Must(builtin.New()),
		diff, desired, current, postgresInfo(capability.Postgres16()), 100, "to_text",
		DiffPolicy{ValueRoundingRequest: "--allow-value-rounding"}, atlasmigrate.Qualifier{},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(specs, qt.HasLen, 1)
	c.Assert(specs[0].UpSQL, qt.Not(qt.Contains), "+ptah check")
	c.Assert(specs[0].DownSQL, qt.Contains, `-- column "amount" of table "prices" goes from text to real, `+
		`which converts from or to a type Ptah reads no values of; the check refuses the migration while the column holds a non-NULL value`)
	c.Assert(specs[0].DownSQL, qt.Contains, `-- +ptah check kind=rounded-values name="prices.amount" `+
		`keep="keep the type the column holds" `+
		`assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""prices"" WHERE ""amount"" IS NOT NULL) THEN 0 ELSE 1 END"`)
}
