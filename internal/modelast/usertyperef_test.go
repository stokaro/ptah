package modelast_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/builtinlowering"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/modelast"
	"ptah.run/internal/schemaprep"
)

// userTypeDocument is the IR a PostgreSQL read of one schema produces: one
// declaration of each user-type kind, each carrying the schema it lives in, and
// one table whose column type is whatever the row is about.
func userTypeDocument(columnType string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "app"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "c", Type: columnType}},
		Enums: []schemamodel.Enum{{
			Name: "mood", Schema: "app", Values: []string{"sad", "ok"},
		}, {
			Name: "Role", Schema: "app", Values: []string{"USER"},
		}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "app", "positive_int"), Value: &pgtype.DesiredDomain{BaseType: "integer"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "app", "addr"),
				Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "street", Type: "text"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "app", "numrng"), Value: &pgtype.DesiredRange{Subtype: "numeric"}})),
	}
}

// declareDomain adds the integer domain schema.name to a document.
func declareDomain(db *schemamodel.Database, schema, name string) {
	db.FeatureObjects = must.Must(db.FeatureObjects.With(schemaext.Object{
		Ref: pgtype.Ref(pgtype.DomainKind, schema, name), Value: &pgtype.DesiredDomain{BaseType: "integer"},
	}))
}

// TestQualifyDeclaredUserTypesNamesTheDeclarationsSchema pins the whole
// boundary: four user-type kinds times two spellings.
//
// PostgreSQL resolves a bare type name through search_path, so a column typed
// against a user type in another schema is created against whatever that name
// resolves to at replay time -- or fails outright. Measured on PostgreSQL 17.10
// by inspecting a schema `wf1138s` holding one of each and planning the result
// into a fresh database with `psql -v ON_ERROR_STOP=1`:
//
//	CREATE TYPE "wf1138s"."mood" AS ENUM ('sad', 'ok', 'happy');
//	CREATE TABLE "wf1138s"."t" (..., "enum_array" mood[], ...);
//	  -> ERROR:  type "mood[]" does not exist                exit 3
//
// One of the eight cells was already right: the scalar spelling of an enum,
// closed by stokaro/ptah#1276. The other seven are stokaro/ptah#1138, and the
// enum row makes the split visible -- the same table wrote `wf1138s.mood` for
// the scalar column and `mood[]` for the array one.
//
// The scalar enum is named here like every other type. handleEnumTypes finds
// the enum by the qualified name too, and leaves such a name as it is.
func TestQualifyDeclaredUserTypesNamesTheDeclarationsSchema(t *testing.T) {
	tests := []struct {
		name       string
		columnType string
		want       string
	}{
		{
			name:       "a domain, scalar",
			columnType: "positive_int",
			want:       "app.positive_int",
		},
		{
			name:       "a domain, array",
			columnType: "positive_int[]",
			want:       "app.positive_int[]",
		},
		{
			name:       "a composite type, scalar",
			columnType: "addr",
			want:       "app.addr",
		},
		{
			name:       "a composite type, array",
			columnType: "addr[]",
			want:       "app.addr[]",
		},
		{
			name:       "a range type, scalar",
			columnType: "numrng",
			want:       "app.numrng",
		},
		{
			name:       "a range type, array",
			columnType: "numrng[]",
			want:       "app.numrng[]",
		},
		{
			name:       "an enum, array",
			columnType: "mood[]",
			want:       "app.mood[]",
		},
		{
			name:       "an enum, scalar",
			columnType: "mood",
			want:       "app.mood",
		},
		{
			name:       "a name that needs quotes",
			columnType: "Role",
			want:       `app."Role"`,
		},
		{
			name:       "an array of a name that needs quotes",
			columnType: "Role[]",
			want:       `app."Role"[]`,
		},
		{
			name:       "a dimensioned array keeps its dimensions",
			columnType: "positive_int[3][]",
			want:       "app.positive_int[3][]",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			qualified := schemaprep.QualifyDeclaredUserTypes(
				userTypeDocument(test.columnType), platform.Postgres,
			)

			c.Assert(qualified.Fields, qt.HasLen, 1)
			c.Assert(qualified.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

// TestQualifyDeclaredUserTypesLeavesEverythingElseAlone is the half that keeps
// the rewrite from becoming "prefix every type with the read's schema".
//
// Each row is a spelling that must survive untouched, and each names a distinct
// way of being wrong: qualifying a built-in type, re-qualifying one the author
// already spelled, guessing between two declarations of one name, and inventing
// a schema for a declaration that has none -- which is every document an author
// wrote by hand.
func TestQualifyDeclaredUserTypesLeavesEverythingElseAlone(t *testing.T) {
	tests := []struct {
		name       string
		columnType string
		amend      func(*schemamodel.Database)
		want       string
	}{
		{
			name:       "a built-in scalar type",
			columnType: "varchar(100)",
			amend:      func(_ *schemamodel.Database) {},
			want:       "varchar(100)",
		},
		{
			name:       "a built-in array type",
			columnType: "character varying(100)[]",
			amend:      func(_ *schemamodel.Database) {},
			want:       "character varying(100)[]",
		},
		{
			name:       "a type the author already qualified",
			columnType: "other.positive_int",
			amend:      func(_ *schemamodel.Database) {},
			want:       "other.positive_int",
		},
		{
			name:       "a name two schemas both declare",
			columnType: "positive_int",
			amend: func(db *schemamodel.Database) {
				declareDomain(db, "other", "positive_int")
			},
			want: "positive_int",
		},
		{
			name:       "an array of a name two schemas both declare",
			columnType: "positive_int[]",
			amend: func(db *schemamodel.Database) {
				declareDomain(db, "other", "positive_int")
			},
			want: "positive_int[]",
		},
		{
			name:       "an array whose element name an enum also answers to",
			columnType: "addr[]",
			amend: func(db *schemamodel.Database) {
				db.Enums = append(db.Enums, schemamodel.Enum{
					Name: "addr", Schema: "app", Values: []string{"home"},
				})
			},
			want: "addr[]",
		},
		{
			name:       "a declaration that carries no schema, as an author writes it",
			columnType: "positive_int",
			amend: func(db *schemamodel.Database) {
				db.FeatureObjects = db.FeatureObjects.Select(func(ref objectidentity.ID) bool {
					return ref.Kind != objectidentity.Kind(pgtype.DomainKind)
				})
				declareDomain(db, "", "positive_int")
			},
			want: "positive_int",
		},
		{
			name:       "an array of a declaration that carries no schema",
			columnType: "mood[]",
			amend: func(db *schemamodel.Database) {
				db.Enums = []schemamodel.Enum{{Name: "mood", Values: []string{"sad", "ok"}}}
			},
			want: "mood[]",
		},
		{
			name:       "a bracket run that is part of the type, not a dimension",
			columnType: "positive_int[a]",
			amend:      func(_ *schemamodel.Database) {},
			want:       "positive_int[a]",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			db := userTypeDocument(test.columnType)
			test.amend(db)

			qualified := schemaprep.QualifyDeclaredUserTypes(db, platform.Postgres)

			c.Assert(qualified.Fields, qt.HasLen, 1)
			c.Assert(qualified.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

// TestQualifyDeclaredUserTypesLeavesInlineEnumDialectsAlone pins that a dialect
// which models an enum ON the column never has its enum names rewritten here.
//
// MySQL, MariaDB, SQLite and SQL Server all reach applyInlineEnumModel, which
// finds the enum by the bare name and replaces the column type outright. A
// qualifier written before that lookup would make the enum invisible to it and
// leave `app.mood` in the DDL as a type name no such server has.
func TestQualifyDeclaredUserTypesLeavesInlineEnumDialectsAlone(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "MySQL", dialect: platform.MySQL},
		{name: "MariaDB", dialect: platform.MariaDB},
		{name: "SQLite", dialect: platform.SQLite},
		{name: "SQL Server", dialect: platform.SQLServer},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			qualified := schemaprep.QualifyDeclaredUserTypes(
				userTypeDocument("mood[]"), test.dialect,
			)

			c.Assert(qualified.Fields, qt.HasLen, 1)
			c.Assert(qualified.Fields[0].Type, qt.Equals, "mood[]")
		})
	}
}

// TestQualifyDeclaredUserTypesDoesNotMutateItsInput pins that the pass is a
// clone, because both callers hand it a value they keep using afterwards.
func TestQualifyDeclaredUserTypesDoesNotMutateItsInput(t *testing.T) {
	c := qt.New(t)

	db := userTypeDocument("mood[]")

	qualified := schemaprep.QualifyDeclaredUserTypes(db, platform.Postgres)

	c.Assert(qualified.Fields[0].Type, qt.Equals, "app.mood[]")
	c.Assert(db.Fields[0].Type, qt.Equals, "mood[]")
}

// TestCollectDatabaseQualifiesDeclaredUserTypes pins the first of the two entry
// points the pass is wired into.
//
// Wiring it into only one of them is the plausible half-fix: CollectDatabase is
// the obvious whole-schema conversion, and the planner is where a diff-driven
// CREATE TABLE is actually built. Each of the two tests fails when the pass is
// wired only into the other, so neither call site can be dropped quietly.
func TestCollectDatabaseQualifiesDeclaredUserTypes(t *testing.T) {
	c := qt.New(t)

	statements := must.Must(modelast.CollectDatabase(*userTypeDocument("mood[]"), platform.Postgres, builtinlowering.ForTarget(context.Background(), builtintest.Runtime(), "postgres", capability.ForDialect("postgres"))))

	c.Assert(statements, qt.IsNotNil)

	sql, err := builtin.RenderSQL(platform.Postgres, statements.Statements...)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "\"c\" app.mood[]")
}
