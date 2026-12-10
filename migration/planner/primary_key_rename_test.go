package planner_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/sqlservername"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestPrimaryKeyRename_HappyPath pins the plan for a declared primary key name over
// the columns the live key holds. Read as the live key, the name reads as synced and
// the two stay apart; read as another key, the plan rebuilds the key and everything
// over it. The statement that keeps the key is a rename.
func TestPrimaryKeyRename_HappyPath(t *testing.T) {
	const (
		rename      = `ALTER TABLE "parent" RENAME CONSTRAINT "parent_pkey" TO "parent_custom"`
		keyedParent = `CREATE TABLE parent (id bigint PRIMARY KEY);`
	)
	tests := []struct {
		name, dialect, held, desired string
		want                         []string
	}{
		{
			name:    "a table's key on PostgreSQL",
			dialect: "postgres",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    []string{rename},
		},
		{
			name:    "a column's key on PostgreSQL",
			dialect: "postgres",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint CONSTRAINT parent_custom PRIMARY KEY);`,
			want:    []string{rename},
		},
		{
			name:    "a table's key on CockroachDB",
			dialect: "cockroachdb",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    []string{rename},
		},
		{
			name:    "an index that leaves holds the name",
			dialect: "postgres",
			held:    `CREATE TABLE parent (id bigint PRIMARY KEY, code bigint); CREATE INDEX parent_custom ON parent (code);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, code bigint, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    []string{`DROP INDEX "parent_custom"`, rename},
		},
		{
			name:    "another table's key over the same columns stays",
			dialect: "postgres",
			held: `CREATE TABLE parent (id bigint PRIMARY KEY);
				CREATE TABLE other (id bigint NOT NULL, CONSTRAINT other_pkey PRIMARY KEY (id));`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));
				CREATE TABLE other (id bigint NOT NULL, CONSTRAINT other_pkey PRIMARY KEY (id));`,
			want: []string{rename},
		},
		{
			name:    "an index of another schema holding the name leaves after the rename",
			dialect: "postgres",
			held: `CREATE TABLE parent (id bigint PRIMARY KEY);
				CREATE TABLE s.other (id bigint NOT NULL, code bigint, CONSTRAINT other_pkey PRIMARY KEY (id));
				CREATE INDEX parent_custom ON s.other (code);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));
				CREATE TABLE s.other (id bigint NOT NULL, code bigint, CONSTRAINT other_pkey PRIMARY KEY (id));`,
			want: []string{rename, `DROP INDEX "s"."parent_custom"`},
		},
		{
			name:    "no name declared keeps the live one",
			dialect: "postgres",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint NOT NULL, PRIMARY KEY (id));`,
			want:    make([]string, 0),
		},
		{
			name:    "the live name declared",
			dialect: "postgres",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_pkey PRIMARY KEY (id));`,
			want:    make([]string, 0),
		},
		{
			// SQL Server keeps the name a key was created with and renames it
			// in place (stokaro/ptah#7172).
			name:    "a table's key on SQL Server",
			dialect: "sqlserver",
			held:    `CREATE TABLE parent (id bigint CONSTRAINT parent_pkey PRIMARY KEY);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    []string{"EXEC sp_rename N'[parent_pkey]', N'parent_custom', N'OBJECT'"},
		},
		{
			name:    "no name declared keeps the live one on SQL Server",
			dialect: "sqlserver",
			held:    `CREATE TABLE parent (id bigint CONSTRAINT parent_pkey PRIMARY KEY);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, PRIMARY KEY (id));`,
			want:    make([]string, 0),
		},
		{
			name:    "a key the server names itself",
			dialect: "mysql",
			held:    keyedParent,
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    make([]string, 0),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := columnKeyPlan(c, test.dialect, test.held, test.desired, "id")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestPrimaryKeyRename_FailurePath pins the declarations a rename cannot serve: the key
// differs beyond its name.
func TestPrimaryKeyRename_FailurePath(t *testing.T) {
	const dropKey = `ALTER TABLE "parent" DROP CONSTRAINT "parent_pkey"`
	tests := []struct {
		name, held, desired string
		want                []string
	}{
		{
			name:    "the key moves to other columns",
			held:    `CREATE TABLE parent (id bigint PRIMARY KEY, code bigint NOT NULL);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, code bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (code));`,
			want:    []string{dropKey, `ALTER TABLE "parent" ADD CONSTRAINT "parent_custom" PRIMARY KEY ("code")`},
		},
		{
			name:    "the key gains a payload",
			held:    `CREATE TABLE parent (id bigint PRIMARY KEY, code bigint NOT NULL);`,
			desired: `CREATE TABLE parent (id bigint NOT NULL, code bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id) INCLUDE (code));`,
			want:    []string{dropKey, `ALTER TABLE "parent" ADD CONSTRAINT "parent_custom" PRIMARY KEY ("id") INCLUDE ("code")`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := columnKeyPlan(c, "postgres", test.held, test.desired, "id")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestPrimaryKeyRename_ServerNamedKey pins the plan over a primary key SQL Server
// named itself, PK__parent__3213E83F1435EC19, because the statement that created
// it gave none. A declaration that leaves the key unnamed is that key, so the plan
// is empty. A description of that database writes the key unnamed, so it plans
// back synced the same way.
func TestPrimaryKeyRename_ServerNamedKey(t *testing.T) {
	tests := []struct {
		name, desired string
	}{
		{
			name:    "no name declared",
			desired: `CREATE TABLE parent (id bigint NOT NULL, PRIMARY KEY (id));`,
		},
		{
			name:    "a column's key with no name",
			desired: `CREATE TABLE parent (id bigint PRIMARY KEY);`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := serverNamedKeyPlan(c, "sqlserver", `CREATE TABLE parent (id bigint PRIMARY KEY);`, test.desired)

			c.Assert(got, qt.DeepEquals, make([]string, 0))
		})
	}
}

// TestPrimaryKeyRename_ANameDeclaredOverAServerNamedKey is a name declared over
// the key SQL Server named itself. The author wrote that name, so it renames the
// key in place, as it renames a key the author named, and that includes
// parent_pkey, the name the renderer writes for a key with none. Without the
// rename the comparison reads the two as synced, the name never reaches the
// database, and a later DROP CONSTRAINT parent_pkey fails.
func TestPrimaryKeyRename_ANameDeclaredOverAServerNamedKey(t *testing.T) {
	tests := []struct {
		name, desired, want string
	}{
		{
			name:    "the name the renderer writes for a key with none",
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_pkey PRIMARY KEY (id));`,
			want:    "EXEC sp_rename N'[PK__parent__3213E83F1435EC19]', N'parent_pkey', N'OBJECT'",
		},
		{
			name:    "another name",
			desired: `CREATE TABLE parent (id bigint NOT NULL, CONSTRAINT parent_custom PRIMARY KEY (id));`,
			want:    "EXEC sp_rename N'[PK__parent__3213E83F1435EC19]', N'parent_custom', N'OBJECT'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := serverNamedKeyPlan(c, "sqlserver", `CREATE TABLE parent (id bigint PRIMARY KEY);`, test.desired)

			c.Assert(got, qt.DeepEquals, []string{test.want})
		})
	}
}

// TestPrimaryKeyRename_ServerNamedKeyShapes renames a key SQL Server named
// itself to a written name over the shapes a name derives from apart from the
// plain table_pkey: a table whose name leaves no room for the suffix within 128
// characters, where the name Ptah writes is cut short with a hash
// ([sqlservername.PrimaryKey]), and a composite key.
func TestPrimaryKeyRename_ServerNamedKeyShapes(t *testing.T) {
	long := strings.Repeat("t", 126)
	cut := sqlservername.PrimaryKey(long)
	tests := []struct {
		name, table, held, desired string
		columns                    []string
		want                       string
	}{
		{
			name:    "the cut-short name Ptah writes for a long table",
			table:   long,
			held:    `CREATE TABLE ` + long + ` (id bigint PRIMARY KEY);`,
			desired: `CREATE TABLE ` + long + ` (id bigint NOT NULL, CONSTRAINT ` + cut + ` PRIMARY KEY (id));`,
			columns: []string{"id"},
			want:    "EXEC sp_rename N'[PK__parent__3213E83F1435EC19]', N'" + cut + "', N'OBJECT'",
		},
		{
			name:    "a composite key",
			table:   "parent",
			held:    `CREATE TABLE parent (a bigint NOT NULL, b bigint NOT NULL, PRIMARY KEY (a, b));`,
			desired: `CREATE TABLE parent (a bigint NOT NULL, b bigint NOT NULL, CONSTRAINT parent_pkey PRIMARY KEY (a, b));`,
			columns: []string{"a", "b"},
			want:    "EXEC sp_rename N'[PK__parent__3213E83F1435EC19]', N'parent_pkey', N'OBJECT'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := serverNamedKeyPlanOn(c, "sqlserver", test.held, test.desired, test.table, test.columns...)

			c.Assert(got, qt.DeepEquals, []string{test.want})
		})
	}
}

// serverNamedKeyPlan plans on dialect the change from the SQL schema held to the
// SQL schema desired, each read as dialect writes it, with the key over
// parent.id the reader reports for a key SQL Server named itself.
func serverNamedKeyPlan(c *qt.C, dialect, held, desired string) []string {
	c.Helper()
	return serverNamedKeyPlanOn(c, dialect, held, desired, "parent", "id")
}

// serverNamedKeyPlanOn is [serverNamedKeyPlan] with the server-named key over
// columns of table.
func serverNamedKeyPlanOn(c *qt.C, dialect, held, desired, table string, columns ...string) []string {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(sql string) schemamodel.Database {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil, qt.Commentf("%s", sql))
		return schema
	}
	heldSchema, desiredSchema := read(held), read(desired)
	current, err := goschematodb.ToDBSchema(c.Context(), &heldSchema, dialect, runtime)
	c.Assert(err, qt.IsNil)
	// The read of a database holds one key per table: the one the server named.
	current.Constraints = slices.DeleteFunc(current.Constraints, func(constraint catalog.Constraint) bool {
		return constraint.Type == "PRIMARY KEY" && constraint.TableName == table
	})
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: "PK__parent__3213E83F1435EC19", TableName: table,
		Type: "PRIMARY KEY", ColumnNames: columns, ColumnName: columns[0], GeneratedName: true})
	diff, err := schemadiff.CompareWithDialect(c.Context(), &desiredSchema, current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), must.Must(builtin.New()), diff, dialect,
		planext.Options{Capabilities: capability.ForDialect(dialect), Statements: planext.StatementStyleExact, Shape: planext.StatementShapePlanned})
	c.Assert(err, qt.IsNil)
	return statements
}
