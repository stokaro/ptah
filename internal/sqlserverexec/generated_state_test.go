package sqlserverexec_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// TestGeneratedStateStatement pins the statements that enable or disable a
// constraint the server named. Each finds the constraint by its definition,
// never by a name read from one database, since the server names it again in
// every database the migration runs on (stokaro/ptah#7461,
// stokaro/ptah#7482), and refuses twins in different states, which no single
// change makes equal.
func TestGeneratedStateStatement(t *testing.T) {
	tests := []struct {
		name  string
		state sqlserverexec.GeneratedState
		want  string
	}{
		{
			name:  "a CHECK the statement before adds unnamed, disabled",
			state: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([s]<>'a')", Added: true},
			want: "EXEC sp_executesql N'DECLARE @definition nvarchar(max) = N''([s]<>''''a'''')'', @name sysname, @states int;" +
				" SELECT @name = MAX(c.name), @states = COUNT(DISTINCT CAST(c.is_disabled AS int) * 2 + CAST(c.is_not_trusted AS int))" +
				" FROM sys.check_constraints AS c WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'')" +
				" AND c.is_system_named = 1 AND c.definition COLLATE Latin1_General_BIN2 = @definition" +
				" AND c.is_disabled = 0 AND c.is_not_trusted = 1;" +
				" IF @name IS NULL BEGIN DECLARE @missing nvarchar(2048) = LEFT(CONCAT(N''the migration expects a CHECK constraint" +
				" on table [dbo].[t] named by the server with is_disabled 0 and is_not_trusted 1, as the statement before it adds one," +
				" and finds none; it changes none. The definition it looks for is '', @definition), 2048);" +
				" THROW 50000, @missing, 1; END;" +
				" IF @states > 1 BEGIN DECLARE @ambiguous nvarchar(2048) = LEFT(CONCAT(N''the migration finds CHECK constraints" +
				" on table [dbo].[t] named by the server with one definition in different states, and cannot tell which it means;" +
				" it changes none. The definition it looks for is '', @definition), 2048);" +
				" THROW 50000, @ambiguous, 1; END;" +
				" DECLARE @change nvarchar(max) = N''ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT '' + QUOTENAME(@name);" +
				" EXEC (@change);';",
		},
		{
			name: "a foreign key enabled",
			state: sqlserverexec.GeneratedState{
				Table: []string{"dbo", "t"}, Columns: []string{"u_id", "k]x"}, Referenced: []string{"dbo", "u"}, Enable: true,
			},
			want: "EXEC sp_executesql N'DECLARE @columns nvarchar(max) = N''[u_id],[k]]x]'', @referenced nvarchar(max) = N''[dbo].[u]''," +
				" @name sysname, @states int;" +
				" SELECT @name = MAX(f.name), @states = COUNT(DISTINCT CAST(f.is_disabled AS int) * 2 + CAST(f.is_not_trusted AS int))" +
				" FROM sys.foreign_keys AS f WHERE f.parent_object_id = OBJECT_ID(N''[dbo].[t]'')" +
				" AND f.is_system_named = 1 AND f.referenced_object_id = OBJECT_ID(@referenced)" +
				" AND (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.parent_object_id, k.parent_column_id)), N'','')" +
				" WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns AS k" +
				" WHERE k.constraint_object_id = f.object_id) = @columns" +
				" AND (f.is_disabled = 1 OR f.is_not_trusted = 1);" +
				" IF @name IS NULL BEGIN DECLARE @missing nvarchar(2048) = LEFT(CONCAT(N''the migration expects a foreign key" +
				" on table [dbo].[t] named by the server disabled or not trusted and finds none; it changes none." +
				" The columns it looks for are '', @columns), 2048);" +
				" THROW 50000, @missing, 1; END;" +
				" IF @states > 1 BEGIN DECLARE @ambiguous nvarchar(2048) = LEFT(CONCAT(N''the migration finds foreign keys" +
				" on table [dbo].[t] named by the server with one definition in different states, and cannot tell which it means;" +
				" it changes none. The columns it looks for are '', @columns), 2048);" +
				" THROW 50000, @ambiguous, 1; END;" +
				" DECLARE @change nvarchar(max) = N''ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT '' + QUOTENAME(@name);" +
				" EXEC (@change);';",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := test.state.Statement()

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestGeneratedStateStatement_ExistingDisable pins the state a disable of a
// constraint the plan does not add looks for: any enabled one, trusted or
// not.
func TestGeneratedStateStatement_ExistingDisable(t *testing.T) {
	c := qt.New(t)

	got := sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement()

	c.Assert(got, qt.Contains, " AND c.is_disabled = 0;")
	c.Assert(got, qt.Contains, "N''ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT ''")
}

// TestReadGeneratedState_HappyPath reads back each statement
// [sqlserverexec.GeneratedState.Statement] writes, so the dev replay guard
// accepts it as the shape it is.
func TestReadGeneratedState_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		state sqlserverexec.GeneratedState
	}{
		{name: "a CHECK added and disabled", state: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Added: true}},
		{name: "a CHECK disabled", state: sqlserverexec.GeneratedState{Table: []string{"s2", "t]x"}, Definition: "([s]<>'a''b')"}},
		{name: "a CHECK enabled", state: sqlserverexec.GeneratedState{Table: []string{"t"}, Definition: "([n]>(0))", Enable: true}},
		{
			name: "a foreign key added and disabled",
			state: sqlserverexec.GeneratedState{
				Table: []string{"dbo", "t"}, Columns: []string{"a", "b,c"}, Referenced: []string{"s2", "u"}, Added: true,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedState("  " + test.state.Statement() + "\n")

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.state)
		})
	}
}

// TestReadGeneratedState_FailurePath refuses a statement that differs from
// the one the renderer writes, a generated drop among them.
func TestReadGeneratedState_FailurePath(t *testing.T) {
	disable := sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Added: true}
	key := sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Columns: []string{"a"}, Referenced: []string{"dbo", "u"}}
	tests := []struct {
		name string
		stmt string
	}{
		{name: "another table in the change", stmt: strings.Replace(disable.Statement(), "ALTER TABLE [dbo].[t]", "ALTER TABLE [dbo].[u]", 1)},
		{name: "a trusted CHECK", stmt: strings.Replace(disable.Statement(), "c.is_not_trusted = 1;", "c.is_not_trusted = 0;", 1)},
		{name: "twins in different states taken", stmt: strings.Replace(disable.Statement(), "IF @states > 1", "IF @states > 2", 1)},
		{name: "an enable of a disabled key's name", stmt: strings.Replace(key.Statement(), "NOCHECK CONSTRAINT", "CHECK CONSTRAINT", 1)},
		{name: "a generated drop", stmt: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement()},
		{name: "a plain disable", stmt: "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck];"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedState(test.stmt)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, sqlserverexec.GeneratedState{})
		})
	}
}
