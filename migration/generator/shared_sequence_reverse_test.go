package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

// sharedSequence is a database whose tables t and o draw their id from the
// sequence ids, and a declaration of the two tables that holds the sequences
// given and, by table, the defaults given.
func sharedSequence(sequences []schemamodel.Sequence, defaults map[string]string) (*schemamodel.Database, *catalog.Database) {
	column := func() catalog.Column {
		return catalog.Column{Name: "id", DataType: "bigint", UDTName: "int8", IsNullable: "NO", ColumnDefault: new("nextval('ids'::regclass)"), OrdinalPosition: 1}
	}
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "t", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{column()}},
			{Name: "o", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{column()}},
		},
		Sequences: []catalog.Sequence{{Name: "ids", Schema: "public"}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}, {StructName: "O", Name: "o"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "BIGINT", DefaultExpr: defaults["t"]},
			{StructName: "O", Name: "id", Type: "BIGINT", DefaultExpr: defaults["o"]},
		},
		Sequences: sequences,
	}
	return desired, current
}

// TestPlanBidirectionalSchemaDiff_LeavesAKeptSequenceWhereItIs rolls back the
// removal of one table's default. The sequence stays and another table draws
// from it, so moving it to the highest id of the first table would hand out ids
// the other one holds. Only the default comes back.
func TestPlanBidirectionalSchemaDiff_LeavesAKeptSequenceWhereItIs(t *testing.T) {
	c := qt.New(t)
	desired, current := sharedSequence([]schemamodel.Sequence{{Name: "ids"}}, map[string]string{"o": "nextval('ids'::regclass)"})

	down := rollbackStatements(c, desired, current)

	c.Assert(statementsWith(down, `ALTER TABLE "t" ALTER COLUMN "id" SET DEFAULT nextval('ids'::regclass)`), qt.HasLen, 1, qt.Commentf("%q", down))
	c.Assert(statementsWith(down, "setval"), qt.HasLen, 0)
}

// TestPlanBidirectionalSchemaDiff_MovesARestoredSequencePastEveryTable rolls
// back the removal of the sequence itself. The new sequence starts at the
// beginning, so the rollback moves it past the ids of both tables, and the
// second statement never moves it back below the first.
func TestPlanBidirectionalSchemaDiff_MovesARestoredSequencePastEveryTable(t *testing.T) {
	c := qt.New(t)
	desired, current := sharedSequence(nil, nil)

	down := rollbackStatements(c, desired, current)

	c.Assert(statementsWith(down, "setval"), qt.ContentEquals, []string{
		`SELECT setval('"ids"', GREATEST(max("id"), (SELECT last_value FROM "ids"))) FROM "t" HAVING max("id") >= 1`,
		`SELECT setval('"ids"', GREATEST(max("id"), (SELECT last_value FROM "ids"))) FROM "o" HAVING max("id") >= 1`,
	})
}

// TestPlanBidirectionalSchemaDiff_MovesASequenceOfAnotherSchema rolls back the
// removal of a sequence that one table of another schema draws from. The
// statement that moves the new sequence names it with its own schema, not with
// the table's, and has one table to look at.
func TestPlanBidirectionalSchemaDiff_MovesASequenceOfAnotherSchema(t *testing.T) {
	c := qt.New(t)
	desired, current := sharedSequence(nil, nil)
	current.Sequences[0].Schema = "counters"
	current.Tables[0].Columns[0].ColumnDefault = new("nextval('counters.ids'::regclass)")
	current.Tables[1].Columns[0].ColumnDefault = nil

	down := rollbackStatements(c, desired, current)

	c.Assert(statementsWith(down, "setval"), qt.DeepEquals, []string{
		`SELECT setval('"counters"."ids"', max("id")) FROM "t" HAVING max("id") >= 1`,
	})
}
