package schemaprep_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func checkNamingDatabase(constraints ...schemamodel.Constraint) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}, {StructName: "U", Name: "u"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "v", Type: "Int32", Check: "v > 0"},
			{StructName: "U", Name: "id", Type: "UInt64"},
		},
		Constraints: constraints,
	}
}

func check(table, name, expression string) schemamodel.Constraint {
	return schemamodel.Constraint{StructName: map[string]string{"t": "T", "u": "U"}[table], Table: table, Type: "CHECK", Name: name, CheckExpression: expression}
}

// ClickHouse refuses a CHECK without a name, so each one a schema leaves
// unnamed takes the name an entry of the table's checks list would: past the
// names the table declares and the names its columns' CHECKs take, and per
// table.
func TestAssignDefaultCheckNames_NamesAnUnnamedCheckOnClickHouse(t *testing.T) {
	for _, test := range []struct {
		name  string
		given []schemamodel.Constraint
		// columnCheckName is the name column v declares for its CHECK.
		columnCheckName string
		want            []string
	}{
		{
			name:  "the first takes <table>_check and the next a number",
			given: []schemamodel.Constraint{check("t", "", "v < 10"), check("t", "", "v != 5")},
			want:  []string{"t_check", "t_check1"},
		},
		{
			name:  "a declared name is passed over",
			given: []schemamodel.Constraint{check("t", "", "v < 10"), check("t", "t_check1", "v != 5"), check("t", "", "v != 6"), check("t", "t_check", "v != 7")},
			want:  []string{"t_check2", "t_check1", "t_check3", "t_check"},
		},
		{
			name:            "a column CHECK's name is passed over",
			given:           []schemamodel.Constraint{check("t", "", "v < 10")},
			columnCheckName: "t_check",
			want:            []string{"t_check1"},
		},
		{
			name:  "each table numbers its own",
			given: []schemamodel.Constraint{check("t", "", "v < 10"), check("u", "", "id > 0"), check("u", "", "id < 9")},
			want:  []string{"t_check", "u_check", "u_check1"},
		},
		{
			name:  "a constraint of another kind keeps no name",
			given: []schemamodel.Constraint{{StructName: "U", Table: "u", Type: "UNIQUE", Columns: []string{"id"}}, check("u", "", "id > 0")},
			want:  []string{"", "u_check"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(test.given...)
			database.Fields[0].CheckName = test.columnCheckName

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.ClickHouse)

			names := make([]string, len(assigned.Constraints))
			for i, constraint := range assigned.Constraints {
				names[i] = constraint.Name
			}
			c.Assert(names, qt.DeepEquals, test.want)
			c.Assert(database.Constraints, qt.DeepEquals, test.given)
		})
	}
}

// SQL Server names an unnamed CHECK with a hash that differs from one
// database to the next -- measured on SQL Server 2025, CHECK (n > 0) on items
// is held as CK__items__n__4CA06362 -- so no comparison can find it by name.
// Each one a schema leaves unnamed takes the name a schema file read for SQL
// Server gives it: `<table>_<column>_check` for a condition on one column and
// `<table>_check` otherwise, numbered past the names the schema's constraints
// declare and its columns' CHECKs take, across the tables of the schema. Each
// derived name is marked derived, and a declared one is not.
func TestAssignDefaultCheckNames_NamesAnUnnamedCheckOnSQLServer(t *testing.T) {
	for _, test := range []struct {
		name        string
		given       []schemamodel.Constraint
		want        []string
		wantDerived []bool
	}{
		{
			name:        "a condition on one column names the column",
			given:       []schemamodel.Constraint{check("u", "", "id > 0")},
			want:        []string{"u_id_check"},
			wantDerived: []bool{true},
		},
		{
			name:        "a condition on no column names the table",
			given:       []schemamodel.Constraint{check("u", "", "1 > 0")},
			want:        []string{"u_check"},
			wantDerived: []bool{true},
		},
		{
			name:        "two conditions on one column are numbered",
			given:       []schemamodel.Constraint{check("u", "", "id > 0"), check("u", "", "id < 9")},
			want:        []string{"u_id_check", "u_id_check1"},
			wantDerived: []bool{true, true},
		},
		{
			name:        "a declared name is passed over",
			given:       []schemamodel.Constraint{check("u", "", "id > 0"), check("u", "u_id_check", "id < 9")},
			want:        []string{"u_id_check1", "u_id_check"},
			wantDerived: []bool{true, false},
		},
		{
			name:        "a column CHECK's name is passed over",
			given:       []schemamodel.Constraint{check("t", "", "v < 10")},
			want:        []string{"t_v_check1"},
			wantDerived: []bool{true},
		},
		{
			name:        "a name another table of the schema declares is passed over",
			given:       []schemamodel.Constraint{check("t", "u_id_check", "v < 10"), check("u", "", "id > 0")},
			want:        []string{"u_id_check", "u_id_check1"},
			wantDerived: []bool{false, true},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(test.given...)

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.SQLServer)

			names := make([]string, len(assigned.Constraints))
			derived := make([]bool, len(assigned.Constraints))
			for i, constraint := range assigned.Constraints {
				names[i], derived[i] = constraint.Name, constraint.NameDerived
			}
			c.Assert(names, qt.DeepEquals, test.want)
			c.Assert(derived, qt.DeepEquals, test.wantDerived)
			c.Assert(database.Constraints, qt.DeepEquals, test.given)
		})
	}
}

// SQL Server keeps constraint names per schema and names a column CHECK nobody
// named with a hash, so Ptah writes `<table>_<column>_check` on the field and
// marks it derived, numbered past every name of the schema, compared without
// case: measured on SQL Server 2025, t_n_check1 on t beside u's CONSTRAINT
// t_n_check1 fails with error 2714, and t_n_check beside T_N_CHECK does too
// under the default collation. A name the column writes is kept, and the input
// is not modified.
func TestAssignDefaultCheckNames_NamesAColumnCheckOnSQLServer(t *testing.T) {
	for _, test := range []struct {
		name  string
		given []schemamodel.Constraint
		// columnCheckName is the name column v declares for its CHECK.
		columnCheckName string
		want            string
		wantDerived     bool
	}{
		{name: "the table and the column", want: "t_v_check", wantDerived: true},
		{
			name:  "a name the table declares is passed over",
			given: []schemamodel.Constraint{check("t", "t_v_check", "v < 10")},
			want:  "t_v_check1", wantDerived: true,
		},
		{
			name:  "a name another table of the schema declares is passed over",
			given: []schemamodel.Constraint{check("u", "t_v_check", "id > 0")},
			want:  "t_v_check1", wantDerived: true,
		},
		{
			name:  "a name another table declares in another case is passed over",
			given: []schemamodel.Constraint{check("u", "T_V_CHECK", "id > 0")},
			want:  "t_v_check1", wantDerived: true,
		},
		{
			name:  "names on two tables are passed over",
			given: []schemamodel.Constraint{check("t", "t_v_check", "v < 10"), check("u", "t_v_check1", "id > 0")},
			want:  "t_v_check2", wantDerived: true,
		},
		{name: "a name the column writes is kept", columnCheckName: "c", want: "c"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(test.given...)
			database.Fields[0].CheckName = test.columnCheckName

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.SQLServer)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.want)
			c.Assert(assigned.Fields[0].CheckNameDerived, qt.Equals, test.wantDerived)
			c.Assert(database.Fields[0].CheckName, qt.Equals, test.columnCheckName)
			c.Assert(database.Fields[0].CheckNameDerived, qt.IsFalse)
		})
	}
}

// A column CHECK nobody named is numbered past the names of every other kind
// of constraint the schema declares on SQL Server, which keeps them all in the
// namespace of the schema: a primary key, a foreign key and a default, in any
// case, and the name of a table. An index keeps its name per table there, and
// is not passed over.
func TestAssignDefaultCheckNames_PassesOverKeyAndDefaultNamesOnSQLServer(t *testing.T) {
	for _, test := range []struct {
		name string
		// tKey and uKey name the primary keys of t and u.
		tKey, uKey string
		// uDefault, uForeignKey and uNotNull name the constraints of column id
		// of u.
		uDefault, uForeignKey, uNotNull string
		// uIndex names an index of u.
		uIndex string
		// table names a third table of the schema.
		table string
		want  string
	}{
		{name: "a primary key of another table", uKey: "t_v_check", want: "t_v_check1"},
		{name: "the primary key of the table in another case", tKey: "T_V_CHECK", want: "t_v_check1"},
		{name: "a default", uDefault: "t_v_check", want: "t_v_check1"},
		{name: "a foreign key", uForeignKey: "t_v_check", want: "t_v_check1"},
		{name: "a NOT NULL constraint", uNotNull: "t_v_check", want: "t_v_check1"},
		{name: "a key and a default", uKey: "t_v_check", uDefault: "t_v_check1", want: "t_v_check2"},
		{name: "an index", uIndex: "t_v_check", want: "t_v_check"},
		{name: "a table", table: "t_v_check", want: "t_v_check1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase()
			database.Tables[0].PrimaryKeyName, database.Tables[1].PrimaryKeyName = test.tKey, test.uKey
			database.Fields[1].DefaultConstraintName = test.uDefault
			database.Fields[1].ForeignKeyName = test.uForeignKey
			database.Fields[1].NotNullConstraintName = test.uNotNull
			database.Indexes = []schemamodel.Index{{StructName: "U", Name: test.uIndex, Fields: []string{"id"}}}
			database.Tables = append(database.Tables, schemamodel.Table{StructName: "V", Name: cmp.Or(test.table, "v")})

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.SQLServer)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.want)
		})
	}
}

// A column CHECK nobody named, and a table CHECK whose name the SQL reader
// derived, are numbered past every object SQL Server keeps in the namespace
// of the schema (schemaprep.NamesBesideChecks): a view, a function, a
// procedure, a sequence and a trigger, and a table or a default a later
// statement declares. An object of another schema holds no name here.
func TestAssignDefaultCheckNames_PassesOverOtherKindsOnSQLServer(t *testing.T) {
	for _, test := range []struct {
		name string
		// objects declares the object beside the CHECKs.
		objects schemamodel.Database
		// wantColumn and wantTable are the names of t.v's CHECK and of the
		// table CHECK the reader named t_v_check1.
		wantColumn, wantTable string
	}{
		{name: "a view", objects: schemamodel.Database{Views: []schemamodel.View{{Name: "t_v_check"}}}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a view of another schema", objects: schemamodel.Database{Views: []schemamodel.View{{Name: "s2.t_v_check"}}}, wantColumn: "t_v_check", wantTable: "t_v_check1"},
		{
			// zcase: SQL Server compares schema names under the database
			// collation, so DBO is the schema t is in.
			name:       "a view of the default schema spelled in another case",
			objects:    schemamodel.Database{Views: []schemamodel.View{{Name: "DBO.t_v_check"}}},
			wantColumn: "t_v_check2", wantTable: "t_v_check1",
		},
		{name: "a function", objects: schemamodel.Database{Functions: []schemamodel.Function{{Name: "t_v_check"}}}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{
			name:       "a procedure",
			objects:    schemamodel.Database{Functions: []schemamodel.Function{{Name: "dbo.t_v_check", Kind: schemamodel.FunctionKindProcedure}}},
			wantColumn: "t_v_check2", wantTable: "t_v_check1",
		},
		{name: "a sequence", objects: schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "t_v_check"}}}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a trigger", objects: schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: "t_v_check", Table: "u"}}}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{
			name:       "a table holding the table CHECK's name",
			objects:    schemamodel.Database{Tables: []schemamodel.Table{{StructName: "W", Name: "T_V_CHECK1"}}},
			wantColumn: "t_v_check", wantTable: "t_v_check2",
		},
		{
			name:       "a default holding the table CHECK's name",
			objects:    schemamodel.Database{Fields: []schemamodel.Field{{StructName: "U", Name: "n", DefaultConstraintName: "t_v_check1"}}},
			wantColumn: "t_v_check", wantTable: "t_v_check2",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(schemamodel.Constraint{
				StructName: "T", Table: "t", Type: "CHECK", Name: "t_v_check1", NameDerived: true, CheckExpression: "v < 10",
			})
			database.Tables = append(database.Tables, test.objects.Tables...)
			database.Fields = append(database.Fields, test.objects.Fields...)
			database.Views, database.Functions = test.objects.Views, test.objects.Functions
			database.Sequences, database.Triggers = test.objects.Sequences, test.objects.Triggers

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.SQLServer)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.wantColumn)
			c.Assert(assigned.Constraints[0].Name, qt.Equals, test.wantTable)
			c.Assert(database.Constraints[0].Name, qt.Equals, "t_v_check1")
		})
	}
}

// A server that names a CHECK itself is left to name it, since the comparison
// looks for the name that server gives; and a schema with nothing to name is
// the input itself.
func TestAssignDefaultCheckNames_LeavesTheSchemaAsItIs(t *testing.T) {
	for _, test := range []struct {
		name     string
		dialect  string
		database *schemamodel.Database
	}{
		{name: "PostgreSQL names a CHECK", dialect: platform.Postgres, database: checkNamingDatabase(check("t", "", "v < 10"))},
		{name: "MySQL names a CHECK", dialect: platform.MySQL, database: checkNamingDatabase(check("t", "", "v < 10"))},
		{name: "MariaDB names a CHECK", dialect: platform.MariaDB, database: checkNamingDatabase(check("t", "", "v < 10"))},
		{name: "every CHECK has a name", dialect: platform.ClickHouse, database: checkNamingDatabase(check("t", "c", "v < 10"))},
		{name: "no schema", dialect: platform.ClickHouse},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := schemaprep.AssignDefaultCheckNames(test.database, test.dialect)

			c.Assert(got, qt.Equals, test.database)
		})
	}
}

// The constraint names every path gives a schema are the foreign key's and the
// CHECK's together.
func TestAssignDefaultConstraintNames_NamesForeignKeysAndChecks(t *testing.T) {
	c := qt.New(t)
	database := checkNamingDatabase(check("t", "", "v < 10"), schemamodel.Constraint{
		StructName: "U", Table: "u", Type: "FOREIGN KEY", Columns: []string{"id"}, ForeignTable: "t", ForeignColumn: "v",
	})

	assigned := schemaprep.AssignDefaultConstraintNames(database, platform.ClickHouse)

	c.Assert(assigned.Constraints[0].Name, qt.Equals, "t_check")
	c.Assert(assigned.Constraints[1].Name, qt.Not(qt.Equals), "")
}
