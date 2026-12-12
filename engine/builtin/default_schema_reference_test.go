package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

// TestGetOrderedCreateStatements_KeyIntoTheDefaultSchema renders a SQL Server
// file that declares u without a schema and references it as dbo.u, from a
// table without a schema and from one in s2. SQL Server creates u in dbo, so
// the key references the declared table. Read without the dialect's default
// schema, the render refuses the key as naming an unknown table "dbo.u"
// (stokaro/ptah#7404). The key keeps the schema it is written with: a session
// whose default schema is not dbo creates u in that schema, and REFERENCES [u]
// would reach it there rather than dbo.u (stokaro/ptah#7457).
func TestGetOrderedCreateStatements_KeyIntoTheDefaultSchema(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "column reference",
			sql: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE c (id int PRIMARY KEY, u_id int REFERENCES dbo.u (id));\n",
			want: "ALTER TABLE [c] ADD CONSTRAINT [fk_c_u_id] FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
		},
		{
			name: "table constraint in another schema",
			sql: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE s2.c (id int PRIMARY KEY, u_id int, CONSTRAINT fk_s2 FOREIGN KEY (u_id) REFERENCES dbo.u (id));\n",
			want: "ALTER TABLE [s2].[c] ADD CONSTRAINT [fk_s2] FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.Read([]byte(test.sql), platform.SQLServer)
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatements(&database, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}
