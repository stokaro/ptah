package dbschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
)

// coveringUniqueSchema is one table carrying a unique index named i2, and
// whichever constraints the server reports for it.
//
// The index always carries the payload, because that is what pg_index reports
// on every server that has one. What varies between servers is the constraint
// row beside it, which is the whole question.
func coveringUniqueSchema(constraints []catalog.Constraint) *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{
			Name: "a",
			Type: "BASE TABLE",
			Columns: []catalog.Column{
				{Name: "id", DataType: "integer", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "email", DataType: "text", IsNullable: "NO"},
				{Name: "name", DataType: "text", IsNullable: "YES"},
			},
		}},
		Indexes: []catalog.Index{{
			Name:           "i2",
			TableName:      "a",
			Columns:        []string{"email"},
			IncludeColumns: []string{"name"},
			IsUnique:       true,
		}},
		Constraints: constraints,
	}
}

// bareUniqueConstraint is the row CockroachDB reports beside the index: the same
// name, the same key columns, and no INCLUDE, because its pg_get_constraintdef
// does not print one.
func bareUniqueConstraint() catalog.Constraint {
	return catalog.Constraint{
		TableName:   "a",
		Name:        "i2",
		Type:        "UNIQUE",
		ColumnNames: []string{"email"},
	}
}

// TestConvert_CoveringUniqueIndexKeepsItsPayload covers stokaro/ptah#2589.
//
// CockroachDB reports the object twice and the two views disagree: pg_index
// carries the INCLUDE payload and pg_constraint does not. Describing it by the
// constraint drops the payload, and describing it by both produces one name and
// two objects. The index wins, and the constraint is not emitted.
func TestConvert_CoveringUniqueIndexKeepsItsPayload(t *testing.T) {
	c := qt.New(t)

	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(
		t.Context(), coveringUniqueSchema([]catalog.Constraint{bareUniqueConstraint()}), "postgres", must.Must(builtin.New())))

	c.Assert(converted.Indexes, qt.HasLen, 1)
	c.Assert(converted.Indexes[0].Name, qt.Equals, "i2")
	c.Assert(converted.Indexes[0].Unique, qt.IsTrue)
	c.Assert(converted.Indexes[0].IncludeColumns, qt.DeepEquals, []string{"name"})

	// One name, one object. Emitting the constraint as well is the failure this
	// fix is not allowed to trade the payload loss for.
	for _, constraint := range converted.Constraints {
		c.Assert(constraint.Name, qt.Not(qt.Equals), "i2")
	}
}

// TestConvert_UniqueConstraintStillOwnsAnIndexWithNothingToLose is the control
// that keeps the fix off the servers that never had the defect.
//
// PostgreSQL, MySQL and MariaDB report a unique constraint and its index as one
// object with no payload on either side. The constraint stays the description
// there, and the index stays suppressed, exactly as before.
func TestConvert_UniqueConstraintStillOwnsAnIndexWithNothingToLose(t *testing.T) {
	schema := coveringUniqueSchema([]catalog.Constraint{bareUniqueConstraint()})
	schema.Indexes[0].IncludeColumns = nil

	c := qt.New(t)
	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), schema, "postgres", must.Must(builtin.New())))

	c.Assert(converted.Indexes, qt.HasLen, 0)
	names := make([]string, 0, len(converted.Constraints))
	for _, constraint := range converted.Constraints {
		names = append(names, constraint.Name)
	}
	c.Assert(names, qt.Contains, "i2")
}

// TestConvert_ConstraintCarryingItsOwnPayloadKeepsTheObject is the second
// control, and the narrower one.
//
// A server whose constraint view DOES print the payload loses nothing by being
// the description, so the object must not move. Without this the rule would
// read as "a covering unique index always wins", which would hand the object to
// the index on every server that reports both views completely.
func TestConvert_ConstraintCarryingItsOwnPayloadKeepsTheObject(t *testing.T) {
	constraint := bareUniqueConstraint()
	constraint.IncludeColumns = []string{"name"}

	c := qt.New(t)
	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(
		t.Context(), coveringUniqueSchema([]catalog.Constraint{constraint}), "postgres", must.Must(builtin.New())))

	c.Assert(converted.Indexes, qt.HasLen, 0)
	names := make([]string, 0, len(converted.Constraints))
	for _, emitted := range converted.Constraints {
		names = append(names, emitted.Name)
	}
	c.Assert(names, qt.Contains, "i2")
}

// TestConvert_CoveringUniqueIndexWithNoConstraintRowIsUntouched is the
// PostgreSQL shape: no constraint row exists for a bare unique index, so there
// is nothing to decide and the index is emitted as it always was.
func TestConvert_CoveringUniqueIndexWithNoConstraintRowIsUntouched(t *testing.T) {
	c := qt.New(t)

	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), coveringUniqueSchema(nil), "postgres", must.Must(builtin.New())))

	c.Assert(converted.Indexes, qt.HasLen, 1)
	c.Assert(converted.Indexes[0].IncludeColumns, qt.DeepEquals, []string{"name"})
}

// TestConvert_ColumnUniqueIsClearedByTheOwningIndex covers the half a unit test
// did not reach and a live round trip did.
//
// The column's inline UNIQUE was cleared by finding a named unique CONSTRAINT
// over it. Once the covering index owns the object there is no such constraint,
// so the column kept `UNIQUE` and the replay grew a server-named
// `a_email_key` the source never had -- one object read back as two.
func TestConvert_ColumnUniqueIsClearedByTheOwningIndex(t *testing.T) {
	schema := coveringUniqueSchema([]catalog.Constraint{bareUniqueConstraint()})
	schema.Tables[0].Columns[1].IsUnique = true

	c := qt.New(t)
	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), schema, "postgres", must.Must(builtin.New())))

	c.Assert(converted.Indexes, qt.HasLen, 1)
	for _, field := range converted.Fields {
		c.Assert(field.Unique, qt.IsFalse,
			qt.Commentf("field %q keeps an inline UNIQUE beside the index that owns the object", field.Name))
	}
}

// A MySQL unique index must keep options that its constraint row cannot carry,
// including when its name is the column's own name.
func TestConvert_MySQLUniqueIndexOptions(t *testing.T) {
	for _, test := range []struct {
		name  string
		index catalog.Index
	}{
		{"block size", catalog.Index{Name: "email", TableName: "a", Columns: []string{"email"}, IsUnique: true,
			Facets: must.Must(mysqlschema.WithObservedIndexBlockSize(schemaext.Facets{}, mysqlschema.ObservedIndexBlockSize{KeyBlockSize: 8, Retained: true}))}},
		{"comment", catalog.Index{Name: "email", TableName: "a", Columns: []string{"email"}, IsUnique: true, Comment: "lookup"}},
		{"invisible", catalog.Index{Name: "email", TableName: "a", Columns: []string{"email"}, IsUnique: true, Invisible: true}},
		{"prefix", catalog.Index{Name: "email", TableName: "a", Columns: []string{"email"}, IsUnique: true,
			Parts: []catalog.IndexPart{{Name: "email", Prefix: "5"}}}},
		{"descending", catalog.Index{Name: "email", TableName: "a", Columns: []string{"email"}, IsUnique: true,
			Parts: []catalog.IndexPart{{Name: "email", Desc: true}}}},
		{"expression", catalog.Index{Name: "email", TableName: "a", IsUnique: true,
			Parts: []catalog.IndexPart{{Expr: "lower(email)"}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			constraint := bareUniqueConstraint()
			constraint.Name = "email"
			schema := coveringUniqueSchema([]catalog.Constraint{constraint})
			schema.Indexes = []catalog.Index{test.index}
			schema.Tables[0].Columns[1].IsUnique = len(test.index.Columns) > 0
			converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), schema, "mysql", must.Must(builtin.New())))
			c.Assert(converted.Indexes, qt.HasLen, 1)
			c.Assert(converted.Constraints, qt.HasLen, 0)
			c.Assert(blockSize(c, converted.Indexes[0].Facets), qt.Equals, blockSize(c, test.index.Facets))
			c.Assert(converted.Indexes[0].Comment, qt.Equals, test.index.Comment)
			c.Assert(converted.Indexes[0].Invisible, qt.Equals, test.index.Invisible)
			c.Assert(converted.Indexes[0].Parts, qt.HasLen, len(test.index.Parts))
			for i, part := range test.index.Parts {
				c.Check(converted.Indexes[0].Parts[i].Expr, qt.Equals, part.Expr)
				c.Check(converted.Indexes[0].Parts[i].Prefix, qt.Equals, part.Prefix)
				c.Check(converted.Indexes[0].Parts[i].Desc, qt.Equals, part.Desc)
			}
			c.Assert(converted.Fields[1].Unique, qt.IsFalse)
		})
	}
}

// blockSize is the MySQL owner's hint facets hold in either representation,
// zero for none.
func blockSize(c *qt.C, facets schemaext.Facets) uint64 {
	c.Helper()
	size, _, err := mysqlschema.IndexBlockSize(facets)
	c.Assert(err, qt.IsNil)
	return size
}
