package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// keyedTable is a declaration of the table nt with the key column id, which
// carries its key on the column as a SQL file reads it, and the declared
// feature objects.
func keyedTable(objects ...schemaext.Object) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:         []schemamodel.Table{{StructName: "N", Name: "nt"}},
		Fields:         []schemamodel.Field{{StructName: "N", Name: "id", Type: "int", Primary: true}, {StructName: "N", Name: "n", Type: "int"}},
		FeatureObjects: must.Must(schemaext.NewObjects(objects...)),
	}
}

// TestNameCreatedPrimaryKey_HappyPath names the unnamed key of a created
// table past a synonym that holds nt_pkey in its schema on SQL Server: one the
// declaration keeps (zpks) or one it leaves to the database. The key moves
// onto the table, where a named key is written. A name the numbering passes
// over is skipped too.
func TestNameCreatedPrimaryKey_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		database *schemamodel.Database
		held     schemaprep.HeldNamesBesideChecks
		want     string
	}{
		{name: "a declared synonym", database: keyedTable(synonymObject("dbo", "nt_pkey")), want: "nt_pkey1"},
		{name: "a synonym left to the database", database: keyedTable(), held: liveNamesPairing{names: map[string][]string{"": {"NT_PKEY"}}}, want: "nt_pkey1"},
		{
			name: "a synonym on the first number too", database: keyedTable(synonymObject("dbo", "nt_pkey")),
			held: liveNamesPairing{names: map[string][]string{"": {"nt_pkey1"}}}, want: "nt_pkey2",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			table, renamed := schemaprep.NameCreatedPrimaryKey(test.database, test.database.Tables[0], platform.SQLServer, test.held)

			c.Assert(renamed, qt.IsTrue)
			c.Assert(table.PrimaryKeyName, qt.Equals, test.want)
			c.Assert(table.PrimaryKey, qt.DeepEquals, []string{"id"})
		})
	}
}

// TestNameCreatedPrimaryKey_KeepsTheTable is the control: the key keeps the
// name the render derives where no object holds it, where the table names
// its key, where the server names it, and on a server that names an unnamed
// key itself.
func TestNameCreatedPrimaryKey_KeepsTheTable(t *testing.T) {
	named := keyedTable(synonymObject("dbo", "nt_pkey"))
	named.Tables[0].PrimaryKeyName = "nt_key"
	server := keyedTable(synonymObject("dbo", "nt_pkey"))
	server.Tables[0].PrimaryKeyServerNamed = true
	tests := []struct {
		name     string
		database *schemamodel.Database
		dialect  string
	}{
		{name: "a free name", database: keyedTable(synonymObject("dbo", "nt_other")), dialect: platform.SQLServer},
		{name: "a named key", database: named, dialect: platform.SQLServer},
		{name: "a key the server names", database: server, dialect: platform.SQLServer},
		{name: "a server that names the key", database: keyedTable(synonymObject("dbo", "nt_pkey")), dialect: platform.Postgres},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			table, renamed := schemaprep.NameCreatedPrimaryKey(test.database, test.database.Tables[0], test.dialect, nil)

			c.Assert(renamed, qt.IsFalse)
			c.Assert(table, qt.DeepEquals, test.database.Tables[0])
		})
	}
}

// TestAssignConstraintNamesBeside_ForeignKeyPastAHolder names the foreign key
// on t.n_check, fk_t_n_check, past a synonym of that name on SQL Server: one
// the declaration keeps (zfks) or one it leaves to the database. A foreign key
// name that has to pass over another name takes the hashed suffix, as one
// beside another foreign key of its name does.
func TestAssignConstraintNamesBeside_ForeignKeyPastAHolder(t *testing.T) {
	tests := []struct {
		name    string
		objects []schemaext.Object
		held    schemaprep.HeldNamesBesideChecks
		want    string
	}{
		{name: "a declared synonym", objects: []schemaext.Object{synonymObject("dbo", "fk_t_n_check")}, want: "fk_t_n_check_c4743e2c"},
		{name: "a synonym left to the database", held: liveNamesPairing{names: map[string][]string{"": {"fk_t_n_check"}}}, want: "fk_t_n_check_c4743e2c"},
		{name: "control: no holder", want: "fk_t_n_check"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
				Fields: []schemamodel.Field{
					{StructName: "T", Name: "id", Type: "int", Primary: true},
					{StructName: "T", Name: "n_check", Type: "int", Nullable: true, Foreign: "u(id)"},
				},
				FeatureObjects: must.Must(schemaext.NewObjects(test.objects...)),
			}

			named := schemaprep.AssignConstraintNamesBeside(database, platform.SQLServer, test.held)

			c.Assert(named.Fields[1].ForeignKeyName, qt.Equals, test.want)
		})
	}
}
