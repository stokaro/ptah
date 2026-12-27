package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

func declaredRenameFixture() (*schemamodel.Database, *catalog.Database) {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Schema: "public", Name: "customers", RenamedFrom: "Old.Contacts", StructName: "Customer"},
			{Schema: "public", Name: "orders", StructName: "Order"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Customer", Name: "id", RenamedFrom: "Old-ID", Type: "bigint", Primary: true},
			{StructName: "Order", Name: "id", Type: "bigint", Primary: true},
			{StructName: "Order", Name: "customer_id", Type: "bigint"},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "Order", Name: "orders_customer_fk", Type: "FOREIGN KEY", Columns: []string{"customer_id"},
				ForeignTable: "public.customers", ForeignColumns: []string{"id"}},
		},
		Indexes: []schemamodel.Index{
			{StructName: "Customer", Name: "customer_custom", Fields: []string{"id"}},
		},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "public", Name: "Old.Contacts", Type: "TABLE", Columns: []catalog.Column{
				{Name: "Old-ID", IsPrimaryKey: true, DataType: "bigint", IsNullable: "NO"},
			}},
			{Schema: "public", Name: "orders", Type: "TABLE", Columns: []catalog.Column{
				{Name: "id", IsPrimaryKey: true, DataType: "bigint", IsNullable: "NO"},
				{Name: "customer_id", DataType: "bigint", IsNullable: "NO"},
			}},
		},
		Constraints: []catalog.Constraint{
			{Schema: "public", TableName: "orders", Name: "orders_customer_fk", Type: "FOREIGN KEY", ColumnNames: []string{"customer_id"},
				ForeignTable: new("Old.Contacts"), ForeignSchema: "public", ForeignColumns: []string{"Old-ID"}},
		},
		Indexes: []catalog.Index{
			{Schema: "public", TableName: "Old.Contacts", Name: "customer_custom", Columns: []string{"Old-ID"}},
		},
	}
	return desired, current
}

func TestCompareDeclaredRenamesKeepHeldIdentity(t *testing.T) {
	c := qt.New(t)
	desired, current := declaredRenameFixture()
	_, original := declaredRenameFixture()
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.Postgres, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.Renames, qt.DeepEquals, []difftypes.DeclaredRename{
		{From: `public."Old.Contacts"`, To: "public.customers"},
		{Table: "public.customers", From: "Old-ID", To: "id"},
	})
	c.Assert(diff.HasChanges(), qt.IsTrue)
	diff.Renames = nil
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("unexpected structural diff: %+v", diff))
	c.Assert(current, qt.DeepEquals, original)
}

func TestCompareDeclaredRenameKeepsOrderedPrimaryKey(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			before := indexRoundTripSchema(c, runtime, dialect, `CREATE TABLE customers (
  region varchar(100) NOT NULL, address_id integer NOT NULL, PRIMARY KEY (region(20), address_id DESC)
);`)
			desired := indexRoundTripSchema(c, runtime, dialect, `CREATE TABLE customers (
  region varchar(100) NOT NULL,
  -- atlas:renamed_from address_id
  id integer NOT NULL,
  PRIMARY KEY (region(20), id DESC)
);`)
			held := must.Must(goschematodb.ToDBSchema(t.Context(), &before, dialect, runtime))

			diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, held, dialect, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.Renames, qt.DeepEquals, []difftypes.DeclaredRename{{Table: "customers", From: "address_id", To: "id"}})
			diff.Renames = nil
			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("unexpected structural diff: %+v", diff))
			c.Assert(held.Constraints[0].PrimaryKeyParts, qt.HasLen, 2)
			c.Check(held.Constraints[0].PrimaryKeyParts[1].Name, qt.Equals, "address_id")
		})
	}
}

func TestCompareAlreadyAppliedDeclaredRenames_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := declaredRenameFixture()
	current.Tables[0].Name = "customers"
	current.Tables[0].Columns[0].Name = "id"
	current.Indexes[0].TableName = "customers"
	current.Indexes[0].Columns[0] = "id"
	current.Constraints[0].ForeignTable = new("customers")
	current.Constraints[0].ForeignColumns[0] = "id"

	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.Postgres, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("unexpected diff: %+v", diff))
}

func TestCompareDeclaredRenameRefusals(t *testing.T) {
	for _, test := range []struct {
		name     string
		dialect  string
		tables   []catalog.Table
		indexes  []catalog.Index
		checks   []catalog.Constraint
		views    []catalog.View
		routines []catalog.Function
		outside  catalog.TableParts
		want     string
	}{
		{
			name: "an occupied destination", dialect: platform.Postgres,
			tables: []catalog.Table{{Schema: "public", Name: "customers"}},
			want:   `.*renamed_from: .*conflicts with an existing destination`,
		},
		{
			name: "a dependent view", dialect: platform.Postgres,
			views: []catalog.View{{Schema: "public", Name: "customer_list", Body: `SELECT * FROM public."Old.Contacts"`}},
			want:  `.*renamed_from: .*dependent view public.customer_list.*`,
		},
		{
			name: "a source column out of scope", dialect: platform.Postgres,
			outside: catalog.TableParts{Tables: []catalog.Table{{Schema: "public", Name: "Old.Contacts", Columns: []catalog.Column{{Name: "Old-ID"}}}}},
			want:    `.*renamed_from: .*crosses the comparison's column selection`,
		},
		{
			name: "a check expression qualifying a column with the old table", dialect: platform.Postgres,
			checks: []catalog.Constraint{{Schema: "public", TableName: "Old.Contacts", Name: "positive", Type: "CHECK",
				CheckClause: new(`"Old.Contacts".other_value > 0`)}},
			want: `.*renamed_from: .*check constraint positive.*`,
		},
		{
			name: "an index predicate qualifying a column with the old table", dialect: platform.Postgres,
			indexes: []catalog.Index{{Schema: "public", TableName: "Old.Contacts", Name: "positive",
				Condition: `"Old.Contacts".other_value > 0`}},
			want: `.*renamed_from: .*definition on index positive.*`,
		},
		{
			name: "a routine with unprovable references", dialect: platform.Postgres,
			routines: []catalog.Function{{Schema: "public", Name: "read_query", Body: "BEGIN EXECUTE query; END"}},
			want:     `.*renamed_from: .*dynamic SQL in routine public.read_query.*`,
		},
		{
			name: "a target without validated projection", dialect: platform.CockroachDB,
			want: `.*renamed_from: cockroachdb does not support in-place rename.*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := declaredRenameFixture()
			current.Tables = append(current.Tables, test.tables...)
			current.Indexes = append(current.Indexes, test.indexes...)
			current.Constraints = append(current.Constraints, test.checks...)
			current.Views, current.OutOfScope = test.views, test.outside
			current.Functions = test.routines
			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, test.dialect, must.Must(builtin.New()))
			c.Assert(diff, qt.IsNil)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func TestCompareDeclaredRenameRefusalsWhenSourceIsAbsent(t *testing.T) {
	fresh := &catalog.Database{}
	partial := &catalog.Database{Tables: []catalog.Table{{
		Schema: "public", Name: "customers", Type: "TABLE",
		Columns: []catalog.Column{{Name: "id", DataType: "bigint", IsPrimaryKey: true, IsNullable: "NO"}},
	}}}
	for _, test := range []struct {
		name    string
		current *catalog.Database
		tables  []schemamodel.Table
		fields  []schemamodel.Field
		want    string
	}{
		{
			name:    "declared table source on a fresh database",
			current: fresh,
			tables:  []schemamodel.Table{{Schema: "public", Name: "Old.Contacts", StructName: "Contact"}},
			want:    `.*renamed_from: .*also declares its source table`,
		},
		{
			name:    "duplicate table source after one rename has run",
			current: partial,
			tables:  []schemamodel.Table{{Schema: "public", Name: "members", RenamedFrom: "Old.Contacts", StructName: "Member"}},
			want:    `.*renamed_from: .*is the source of both.*`,
		},
		{
			name:    "table swap on a fresh database",
			current: fresh,
			tables:  []schemamodel.Table{{Schema: "public", Name: "Old.Contacts", RenamedFrom: "customers", StructName: "Contact"}},
			want:    `.*renamed_from: .*also declares its source table`,
		},
		{
			name:    "column chain on a fresh database",
			current: fresh,
			fields:  []schemamodel.Field{{StructName: "Customer", Name: "Old-ID", RenamedFrom: "legacy_id", Type: "bigint"}},
			want:    `.*renamed_from: .*also declares its source column`,
		},
		{
			name:    "duplicate column source after one rename has run",
			current: partial,
			fields:  []schemamodel.Field{{StructName: "Customer", Name: "member_id", RenamedFrom: "Old-ID", Type: "bigint"}},
			want:    `.*renamed_from: .*is the source of both.*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, _ := declaredRenameFixture()
			desired.Tables = append(desired.Tables, test.tables...)
			desired.Fields = append(desired.Fields, test.fields...)
			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, test.current, platform.Postgres, must.Must(builtin.New()))
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(diff, qt.IsNil)
		})
	}
}
