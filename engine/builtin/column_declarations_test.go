package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

func TestDeclaredColumnType_FailurePath(t *testing.T) {
	tests := []struct {
		name, kind string
		values     []string
		want       string
	}{
		{"missing", "", nil, `(?s).*status.*items.*type.*`},
		{"missing after trimming", "  ", nil, `(?s).*status.*items.*type.*`},
		{"unrelated type", "TEXT", []string{"a", "b"}, `(?s).*status.*enum.*TEXT.*`},
		{"unknown label", "mood", []string{"a", "other"}, `(?s).*status.*mood.*other.*`},
		{"subset", "mood", []string{"a"}, `(?s).*status.*mood.*b.*`},
		{"order", "mood", []string{"b", "a"}, `(?s).*status.*mood.*b.*`},
	}
	for _, test := range tests {
		for _, dialect := range []string{"postgres", "mysql", "clickhouse", "sqlserver"} {
			t.Run(test.name+"/"+dialect, func(t *testing.T) {
				c := qt.New(t)
				db := &schemamodel.Database{
					Tables: []schemamodel.Table{{Name: "items", StructName: "Row"}},
					Fields: []schemamodel.Field{{Name: "status", StructName: "Row", Type: test.kind, Enum: test.values}},
					Enums:  []schemamodel.Enum{{Name: "mood", Values: []string{"a", "b"}}},
				}
				err := builtin.ValidateSchema(db, dialect)
				c.Assert(err, qt.ErrorMatches, test.want)
				_, err = builtin.GetOrderedCreateStatements(db, dialect)
				c.Assert(err, qt.ErrorMatches, test.want)
			})
		}
	}
}

func TestDeclaredColumnType_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect string
		field         schemamodel.Field
		want          string
	}{
		{"typeless", "sqlite", schemamodel.Field{Name: "status"}, "status"},
		{"computed type", "sqlserver", schemamodel.Field{Name: "status", GeneratedExpression: "1 + 1", GeneratedKind: "PERSISTED"}, "PERSISTED"},
		{"target type", "postgres", schemamodel.Field{Name: "status", Overrides: map[string]map[string]string{"postgres": {"type": "BIGINT"}}}, "BIGINT"},
		{"same labels", "postgres", schemamodel.Field{Name: "status", Type: "mood", Enum: []string{"a", "b"}}, "mood"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := serialTable(test.field)
			db.Enums = []schemamodel.Enum{{Name: "mood", Values: []string{"a", "b"}}}
			c.Assert(builtin.ValidateSchema(db, test.dialect), qt.IsNil)
			ddl, err := builtin.GetOrderedCreateStatements(db, test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(ddl, "\n"), qt.Contains, test.want)
		})
	}
}

func TestAmbiguousFieldHosts_FailurePath(t *testing.T) {
	for _, owner := range []string{"", "User"} {
		t.Run("owner="+owner, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "users", StructName: owner}, {Name: "orders", StructName: owner}},
				Fields: []schemamodel.Field{{Name: "email", Type: "TEXT", StructName: owner}},
			}
			const want = `(?s).*users.*orders.*`
			c.Assert(builtin.ValidateSchema(db, "postgres"), qt.ErrorMatches, want)
			_, err := builtin.GetOrderedCreateStatements(db, "postgres")
			c.Assert(err, qt.ErrorMatches, want)
			_, err = schemamodel.Merge(db)
			c.Assert(err, qt.ErrorMatches, want)
		})
	}
}
