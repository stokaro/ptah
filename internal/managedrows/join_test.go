package managedrows_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/managedrows"
)

func declaredSet(schema, table, file string, codes ...string) managedrows.Set {
	rows := make([]map[string]any, 0, len(codes))
	for _, code := range codes {
		rows = append(rows, map[string]any{"code": code})
	}
	return managedrows.NewSet(schemamodel.ManagedData{Schema: schema, Table: table, Keys: []string{"code"}, File: file}, rows)
}

// TestJoin_HappyPath joins the declarations of one table, and only those.
func TestJoin_HappyPath(t *testing.T) {
	type joined struct {
		Schema, Table string
		Codes         []any
		Sources       []string
	}
	tests := []struct {
		name  string
		names identifier.Semantics
		live  *catalog.Database
		sets  []managedrows.Set
		want  []joined
	}{
		{
			name:  "one table in two files",
			names: postgresNames,
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a", "b"),
				declaredSet("", "countries", "countries.yaml", "CZ"),
				declaredSet("", "regions", "b.yaml", "c"),
			},
			want: []joined{
				{Table: "regions", Codes: []any{"a", "b", "c"}, Sources: []string{"a.yaml", "b.yaml"}},
				{Table: "countries", Codes: []any{"CZ"}, Sources: []string{"countries.yaml"}},
			},
		},
		{
			name:  "the default schema spelled and left out",
			names: postgresNames,
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("public", "regions", "b.yaml", "b"),
			},
			want: []joined{{Schema: "public", Table: "regions", Codes: []any{"a", "b"}, Sources: []string{"a.yaml", "b.yaml"}}},
		},
		{
			name:  "a bare name is in the default schema, not in the only schema that has the table yet",
			names: postgresNames,
			live:  &catalog.Database{Tables: []catalog.Table{{Schema: "app", Name: "regions"}}},
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("app", "regions", "b.yaml", "b"),
			},
			want: []joined{
				{Table: "regions", Codes: []any{"a"}, Sources: []string{"a.yaml"}},
				{Schema: "app", Table: "regions", Codes: []any{"b"}, Sources: []string{"b.yaml"}},
			},
		},
		{
			name:  "a bare name finds the only live table of that name where no default schema is known",
			names: identifier.Semantics{},
			live:  &catalog.Database{Tables: []catalog.Table{{Schema: "app", Name: "regions"}}},
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("app", "regions", "b.yaml", "b"),
			},
			want: []joined{{Schema: "app", Table: "regions", Codes: []any{"a", "b"}, Sources: []string{"a.yaml", "b.yaml"}}},
		},
		{
			name:  "a bare name is the first table of that name on the search path",
			names: identifier.Semantics{DefaultSchema: "app", SearchPath: []string{"app", "public"}},
			live:  &catalog.Database{Tables: []catalog.Table{{Schema: "public", Name: "regions"}, {Schema: "crm", Name: "regions"}}},
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("public", "regions", "b.yaml", "b"),
				declaredSet("app", "regions", "c.yaml", "c"),
			},
			want: []joined{
				{Schema: "public", Table: "regions", Codes: []any{"a", "b"}, Sources: []string{"a.yaml", "b.yaml"}},
				{Schema: "app", Table: "regions", Codes: []any{"c"}, Sources: []string{"c.yaml"}},
			},
		},
		{
			name:  "one table in two schemas",
			names: postgresNames,
			sets: []managedrows.Set{
				declaredSet("app", "regions", "a.yaml", "a"),
				declaredSet("crm", "regions", "b.yaml", "b"),
			},
			want: []joined{
				{Schema: "app", Table: "regions", Codes: []any{"a"}, Sources: []string{"a.yaml"}},
				{Schema: "crm", Table: "regions", Codes: []any{"b"}, Sources: []string{"b.yaml"}},
			},
		},
		{
			name:  "a name that holds a dot is not a qualified name",
			names: postgresNames,
			sets: []managedrows.Set{
				declaredSet("", "tenant.data", "a.yaml", "a"),
				declaredSet("tenant", "data", "b.yaml", "b"),
			},
			want: []joined{
				{Table: "tenant.data", Codes: []any{"a"}, Sources: []string{"a.yaml"}},
				{Schema: "tenant", Table: "data", Codes: []any{"b"}, Sources: []string{"b.yaml"}},
			},
		},
		{
			name:  "Oracle folds a bare name",
			names: oracleNames,
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("", "REGIONS", "b.yaml", "b"),
			},
			want: []joined{{Table: "regions", Codes: []any{"a", "b"}, Sources: []string{"a.yaml", "b.yaml"}}},
		},
		{
			name:  "PostgreSQL keeps the case of a name",
			names: postgresNames,
			sets: []managedrows.Set{
				declaredSet("", "regions", "a.yaml", "a"),
				declaredSet("", "REGIONS", "b.yaml", "b"),
			},
			want: []joined{
				{Table: "regions", Codes: []any{"a"}, Sources: []string{"a.yaml"}},
				{Table: "REGIONS", Codes: []any{"b"}, Sources: []string{"b.yaml"}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sets, err := managedrows.Join(test.sets, test.live, test.names)

			c.Assert(err, qt.IsNil)
			got := make([]joined, 0, len(sets))
			for _, set := range sets {
				codes := make([]any, 0, len(set.Rows))
				for _, row := range set.Rows {
					codes = append(codes, row["code"])
				}
				got = append(got, joined{Schema: set.Declaration.Schema, Table: set.Declaration.Table, Codes: codes, Sources: set.Sources})
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestJoin_FailurePath refuses two declarations of one table that match a row
// on different columns.
func TestJoin_FailurePath(t *testing.T) {
	c := qt.New(t)
	byName := managedrows.NewSet(
		schemamodel.ManagedData{Table: "regions", Keys: []string{"tenant", "name"}, File: "b.yaml"},
		[]map[string]any{{"tenant": 1, "name": "Prague"}},
	)

	sets, err := managedrows.Join([]managedrows.Set{declaredSet("", "regions", "a.yaml", "a"), byName}, nil, postgresNames)

	c.Assert(err, qt.ErrorMatches, `managed data for table regions is declared with key code in a\.yaml and with key tenant,name in b\.yaml; `+
		`declarations of one table must have one key`)
	c.Assert(sets, qt.IsNil)
}
