package schemacompare

// White-box testing required: which database side of a diff was read at one
// schema is decided on the states a live read produces, and the only exported
// path to it opens a database. The engine tests under integration/ drive that
// path; these name the decision without a server.

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemastate"
)

// oneSchemaDatabase is a database side read at schema.
func oneSchemaDatabase(schema string) schemastate.State {
	return schemastate.State{Kind: schemastate.KindDatabase, DefaultSchema: schema}
}

// listedDatabase is a database side read at schema, whose read listed outside
// as the schemas the database holds beyond it.
func listedDatabase(schema string, outside []string) schemastate.State {
	state := oneSchemaDatabase(schema)
	state.DB = &catalog.Database{SchemasOutOfScope: outside}
	return state
}

// declaringFile is a file side declaring a table in each of schemas.
func declaringFile(schemas ...string) schemastate.State {
	desired := &schemamodel.Database{}
	for _, schema := range schemas {
		desired.Tables = append(desired.Tables, schemamodel.Table{Name: "t", Schema: schema})
	}
	return schemastate.State{Kind: schemastate.KindLocalFile, Schema: desired}
}

func TestReportOneSchemaReads_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		requested []string
		from, to  schemastate.State
		want      string
	}{
		{
			name: "a SQL Server database beside a file declaring another schema", dialect: platform.SQLServer,
			from: oneSchemaDatabase("dbo"), to: declaringFile("DBO", "app"),
			want: `Note: the --from database was read at schema "dbo" alone; pass --schemas to compare others. ` +
				`--to declares objects in "app", which this diff compares as absent from the database.` + "\n",
		},
		{
			name: "a SQL Server database on the --to side", dialect: platform.SQLServer,
			from: declaringFile(), to: oneSchemaDatabase("app"),
			want: `Note: the --to database was read at schema "app" alone; pass --schemas to compare others.` + "\n",
		},
		{
			name: "a SQL Server database holding another schema", dialect: platform.SQLServer,
			from: listedDatabase("dbo", []string{"app"}), to: declaringFile("dbo"),
			want: `Note: the --from database was read at schema "dbo" alone; pass --schemas to compare others.` + "\n",
		},
		{
			name: "a SQL Server database in database mode", dialect: platform.SQLServer,
			from: schemastate.State{Kind: schemastate.KindDatabase, DefaultSchema: "dbo", RealmScoped: true}, to: declaringFile("dbo", "app"),
		},
		{
			name: "a SQL Server database holding no other schema", dialect: platform.SQLServer,
			from: listedDatabase("dbo", make([]string, 0)), to: declaringFile("dbo", "app"),
		},
		{
			name: "schemas the run names", dialect: platform.SQLServer, requested: []string{"dbo", "app"},
			from: oneSchemaDatabase("dbo"), to: declaringFile("app"),
		},
		{
			name: "a PostgreSQL URL, whose search_path selects the scope", dialect: platform.Postgres,
			from: oneSchemaDatabase("public"), to: declaringFile("app"),
		},
		{
			name: "two files", dialect: platform.SQLServer,
			from: declaringFile("app"), to: declaringFile("dbo"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var diagnostics bytes.Buffer

			reportOneSchemaReads(&diagnostics, oneSchemaReads(test.dialect, test.requested, test.from, test.to))

			c.Assert(diagnostics.String(), qt.Equals, test.want)
		})
	}
}

// referencingFile is a file side declaring dbo.U and s1.t, whose key
// references reference.
func referencingFile(reference string) schemastate.State {
	return schemastate.State{Kind: schemastate.KindLocalFile, Schema: &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "U", Schema: "dbo"}, {Name: "t", Schema: "s1"}},
		Constraints: []schemamodel.Constraint{{
			Name: "fk_t_u", Type: "FOREIGN KEY", Table: "s1.t", Columns: []string{"u_id"},
			ForeignTable: reference, ForeignColumns: []string{"id"},
		}},
	}}
}

// sessionDatabase is a SQL Server database side read at s1 through a session
// whose default schema is s1, which reads a name without a schema in s1 and
// then in dbo.
func sessionDatabase() schemastate.State {
	state := oneSchemaDatabase("s1")
	semantics := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS")
	semantics.DefaultSchema, semantics.SearchPath = "s1", []string{"s1", "dbo"}
	state.IdentifierSemantics = &semantics
	return state
}

// TestRefuseReferencesBeyondOneSchemaReads_FailurePath refuses a diff read at
// schema s1 against a file whose key from s1.t references a table it declares
// in dbo: written with the schema, and written without one, which the
// session reads in s1 and then in dbo and the catalog collation reads as U.
func TestRefuseReferencesBeyondOneSchemaReads_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		reference string
	}{
		{name: "a qualified reference", reference: "dbo.U"},
		{name: "a reference the session path and collation resolve", reference: "u"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseReferencesBeyondOneSchemaReads(oneSchemaReads(platform.SQLServer, nil, sessionDatabase(), referencingFile(test.reference)))

			c.Assert(err, qt.ErrorMatches, `--to declares s1.t with a foreign key to dbo.U, in schema "dbo", and the --from database `+
				`was read at schema "s1" alone, so the plan would create dbo.U: pass --schemas s1,dbo to compare both`)
		})
	}
}

// TestRefuseReferencesBeyondOneSchemaReads_HappyPath is the control: schemas
// the run names, a key into the schema the read covers, and a file that
// declares no table beyond it pass.
func TestRefuseReferencesBeyondOneSchemaReads_HappyPath(t *testing.T) {
	inScope := referencingFile("s1.v")
	inScope.Schema.Tables = []schemamodel.Table{{Name: "v", Schema: "s1"}, {Name: "t", Schema: "s1"}}
	tests := []struct {
		name      string
		requested []string
		to        schemastate.State
	}{
		{name: "schemas the run names", requested: []string{"s1", "dbo"}, to: referencingFile("u")},
		{name: "a key into the schema read", to: inScope},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseReferencesBeyondOneSchemaReads(oneSchemaReads(platform.SQLServer, test.requested, sessionDatabase(), test.to))

			c.Assert(err, qt.IsNil)
		})
	}
}
