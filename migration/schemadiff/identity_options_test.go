package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// identityField is the identity column id of a declaration, and identityColumn
// the one a read reports, each with a start, a step and an option list.
func identityField(typ, start, increment, options string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{
			StructName: "T", Name: "id", Type: typ, AutoInc: true,
			IdentityGeneration: "BY_DEFAULT", IdentityStart: start, IdentityIncrement: increment, IdentityOptions: options,
		}},
	}
}

func identityColumn(typ, start, increment, options string) *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{{
		Name: "id", DataType: typ, ColumnType: typ, IsNullable: "NO", IsAutoIncrement: true,
		IdentityGeneration: "BY_DEFAULT", IdentityStart: start, IdentityIncrement: increment, IdentityOptions: options,
	}}}}}
}

// A changed option of an identity column is a change on each engine that
// reports the options, in the words the plan writes.
func TestCompareWithDialect_IdentityOptionsChange(t *testing.T) {
	tests := []struct {
		name, dialect string
		desired       *schemamodel.Database
		live          *catalog.Database
		want          string
	}{
		{
			name: "a step on CockroachDB", dialect: "cockroachdb",
			desired: identityField("bigint", "", "5", ""), live: identityColumn("bigint", "", "", ""),
			want: "START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1 NO CYCLE -> START WITH 1 INCREMENT BY 5 NO MINVALUE NO MAXVALUE CACHE 1 NO CYCLE",
		},
		{
			name: "a cache above the floor on YugabyteDB", dialect: "yugabytedb",
			desired: identityField("bigint", "", "", "CACHE 300"), live: identityColumn("bigint", "", "", "CACHE 200"),
			want: "START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 200 NO CYCLE -> START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 300 NO CYCLE",
		},
		{
			name: "options left out on Oracle", dialect: "oracle",
			desired: identityField("NUMBER(19)", "", "", ""), live: identityColumn("NUMBER(19)", "", "", "INCREMENT BY 2 CACHE 30"),
			want: "INCREMENT BY 2 CACHE 30 -> INCREMENT BY 1 CACHE 20",
		},
		{
			name: "a step on SQL Server", dialect: "sqlserver",
			desired: identityField("bigint", "10", "5", ""), live: identityColumn("bigint", "10", "1", ""),
			want: "START WITH 10 INCREMENT BY 1 -> START WITH 10 INCREMENT BY 5",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), test.desired, test.live, test.dialect, builtintest.Runtime()))

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes, qt.DeepEquals, map[string]string{"identity_options": test.want})
		})
	}
}

// Two spellings of one sequence, and an option the server would not keep or
// Ptah would not give the column, plan nothing.
func TestCompareWithDialect_IdentityOptionsAgree(t *testing.T) {
	tests := []struct {
		name, dialect string
		desired       *schemamodel.Database
		live          *catalog.Database
	}{
		{
			name: "a cache YugabyteDB raises", dialect: "yugabytedb",
			desired: identityField("bigint", "", "", "CACHE 20"), live: identityColumn("bigint", "", "", ""),
		},
		{
			name: "a cache CockroachDB keeps per session", dialect: "cockroachdb",
			desired: identityField("bigint", "", "", "CACHE 20"), live: identityColumn("bigint", "", "", "PER SESSION CACHE 20"),
		},
		{
			name: "the largest INT on CockroachDB", dialect: "cockroachdb",
			desired: identityField("int", "", "", "MAXVALUE 2147483647"), live: identityColumn("bigint", "", "", "MAXVALUE 2147483647"),
		},
		{
			name: "a start on Oracle", dialect: "oracle",
			desired: identityField("NUMBER(19)", "50", "", ""), live: identityColumn("NUMBER(19)", "", "", ""),
		},
		{
			name: "no seed stated on SQL Server", dialect: "sqlserver",
			desired: identityField("bigint", "", "", ""), live: identityColumn("bigint", "100", "5", ""),
		},
		{
			name: "a seed written otherwise on SQL Server", dialect: "sqlserver",
			desired: identityField("bigint", "+010", "", ""), live: identityColumn("bigint", "10", "1", ""),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), test.desired, test.live, test.dialect, builtintest.Runtime()))

			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff.TablesModified))
		})
	}
}

// YugabyteDB has no plan for the sequence a serial type draws from, so a
// serial declaration leaves an identity generated ALWAYS in place: dropped, it
// leaves a column that nothing fills. PostgreSQL replaces it.
func TestCompareWithDialect_SerialOverAnIdentityAlways(t *testing.T) {
	tests := []struct {
		name, dialect string
		wantChanges   bool
	}{
		{name: "YugabyteDB keeps the identity", dialect: "yugabytedb", wantChanges: false},
		{name: "PostgreSQL builds the sequence", dialect: "postgres", wantChanges: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "SERIAL"}},
			}
			live := identityColumn("integer", "", "", "")
			live.Tables[0].Columns[0].IdentityGeneration = "ALWAYS"

			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, live, test.dialect, builtintest.Runtime()))

			c.Assert(diff.HasChanges(), qt.Equals, test.wantChanges, qt.Commentf("%+v", diff.TablesModified))
		})
	}
}
