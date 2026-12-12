package sqlserverexec_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// TestGeneratedDropStatement pins the statement that drops a constraint the
// server named. It finds the constraint by its kind and its definition, never
// by the name read from one database, since another database holding the
// same table named it otherwise (stokaro/ptah#7378).
func TestGeneratedDropStatement(t *testing.T) {
	tests := []struct {
		name string
		drop sqlserverexec.GeneratedDrop
		want string
	}{
		{
			name: "a CHECK",
			drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"},
			want: "EXEC sp_executesql N'DECLARE @name sysname, @found int;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name) FROM sys.check_constraints AS c" +
				" WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'') AND c.is_system_named = 1 AND c.definition COLLATE Latin1_General_BIN2 = N''([n]>(0))'';" +
				" IF @found = 0 THROW 50000, N''table [dbo].[t] has no CHECK constraint ([n]>(0)) with a server-generated name'', 1;" +
				" IF @found > 1 THROW 50000, N''table [dbo].[t] has more than one CHECK constraint ([n]>(0)) with a server-generated name;" +
				" drop the one to remove by its name'', 1;" +
				" DECLARE @drop nvarchar(max) = N''ALTER TABLE [dbo].[t] DROP CONSTRAINT '' + QUOTENAME(@name); EXEC (@drop);';",
		},
		{
			name: "a primary key",
			drop: sqlserverexec.GeneratedDrop{Table: []string{"t"}, PrimaryKey: true},
			want: "EXEC sp_executesql N'DECLARE @name sysname, @found int;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name) FROM sys.key_constraints AS c" +
				" WHERE c.parent_object_id = OBJECT_ID(N''[t]'') AND c.is_system_named = 1 AND c.type = ''PK'';" +
				" IF @found = 0 THROW 50000, N''table [t] has no primary key with a server-generated name'', 1;" +
				" IF @found > 1 THROW 50000, N''table [t] has more than one primary key with a server-generated name;" +
				" drop the one to remove by its name'', 1;" +
				" DECLARE @drop nvarchar(max) = N''ALTER TABLE [t] DROP CONSTRAINT '' + QUOTENAME(@name); EXEC (@drop);';",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := test.drop.Statement()

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestReadGeneratedDrop_HappyPath reads back each statement
// [sqlserverexec.GeneratedDrop.Statement] writes, a definition holding a
// quote and a CHECK selected by its state among them.
func TestReadGeneratedDrop_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		drop sqlserverexec.GeneratedDrop
	}{
		{name: "a CHECK", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}},
		{name: "a quote in the definition", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([s]<>'a''b')"}},
		{name: "a definition naming the collation", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([s]=N'Latin1_General_BIN2')"}},
		{name: "a primary key", drop: sqlserverexec.GeneratedDrop{Table: []string{"s2", "t]x"}, PrimaryKey: true}},
		{
			name: "a CHECK in a state",
			drop: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedDrop("  " + test.drop.Statement() + "\n")

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.drop)
		})
	}
}

// TestReadGeneratedDrop_FailurePath refuses a statement that differs from
// the one the renderer writes in any byte of its batch, so the dev replay
// guard does not accept a statement that only looks like it.
func TestReadGeneratedDrop_FailurePath(t *testing.T) {
	statement := sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement()
	tests := []struct {
		name string
		stmt string
	}{
		{name: "a statement after the drop", stmt: strings.Replace(statement, "EXEC (@drop);", "EXEC (@drop); DROP TABLE [dbo].[u];", 1)},
		{name: "another catalog", stmt: strings.Replace(statement, "sys.check_constraints", "sys.objects", 1)},
		{name: "a name the server did not choose", stmt: strings.Replace(statement, "is_system_named = 1", "is_system_named = 0", 1)},
		{name: "the database's collation", stmt: strings.Replace(statement, " COLLATE Latin1_General_BIN2", "", 1)},
		{name: "a default batch", stmt: sqlserverexec.DefaultConstraintBatch([]string{"dbo", "t"}, "n", "")},
		{name: "a plain drop", stmt: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [CK__t__n__4AB81AF0];"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedDrop(test.stmt)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, sqlserverexec.GeneratedDrop{})
		})
	}
}
