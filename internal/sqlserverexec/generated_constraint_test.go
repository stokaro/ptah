package sqlserverexec_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// TestGeneratedDropStatement pins the statement that drops a constraint the
// server named. It finds the constraint by its kind and its definition, never
// by the name read from one database alone, since another database holding
// the same table named it otherwise (stokaro/ptah#7378). It also finds the
// constraint under the recorded name where the server did not choose it, as
// after a down migration added it back under that name, and drops only while
// it finds as many as the migration expects.
func TestGeneratedDropStatement(t *testing.T) {
	tests := []struct {
		name string
		drop sqlserverexec.GeneratedDrop
		want string
	}{
		{
			name: "a CHECK",
			drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))"},
			want: "EXEC sp_executesql N'DECLARE @recorded sysname = N''CK__t__n__4AB81AF0'', @own int," +
				" @definition nvarchar(max) = N''([n]>(0))'', @found int, @name sysname;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name), @own = SUM(CASE WHEN c.name = @recorded THEN 1 ELSE 0 END)" +
				" FROM sys.check_constraints AS c WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'')" +
				" AND (c.is_system_named = 1 OR c.name = @recorded) AND c.definition COLLATE Latin1_General_BIN2 = @definition;" +
				" IF @found <= 0 OR @found > 1 BEGIN DECLARE @message nvarchar(2048) = LEFT(CONCAT(" +
				"N''the migration expects 1 CHECK constraint on table [dbo].[t] named by the server or named CK__t__n__4AB81AF0, and finds '', @found," +
				" N''; it drops none. The definition it looks for is '', @definition), 2048); THROW 50000, @message, 1; END;" +
				" IF @own > 0 SET @name = @recorded;" +
				" DECLARE @drop nvarchar(max) = N''ALTER TABLE [dbo].[t] DROP CONSTRAINT '' + QUOTENAME(@name); EXEC (@drop);';",
		},
		{
			name: "one of two twins",
			drop: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{}, Twins: 1, TwinsKept: 1,
			},
			want: "EXEC sp_executesql N'DECLARE @recorded sysname = N''CK__t__n__4AB81AF0'', @own int," +
				" @definition nvarchar(max) = N''([n]>(0))'', @found int, @name sysname;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name), @own = SUM(CASE WHEN c.name = @recorded THEN 1 ELSE 0 END)" +
				" FROM sys.check_constraints AS c WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'')" +
				" AND (c.is_system_named = 1 OR c.name = @recorded) AND c.definition COLLATE Latin1_General_BIN2 = @definition" +
				" AND c.is_disabled = 0 AND c.is_not_trusted = 0;" +
				" IF @found <= 1 OR @found > 2 BEGIN DECLARE @message nvarchar(2048) = LEFT(CONCAT(" +
				"N''the migration expects 2 CHECK constraints on table [dbo].[t] named by the server or named CK__t__n__4AB81AF0" +
				" with is_disabled 0 and is_not_trusted 0, and finds '', @found," +
				" N''; it drops none. The definition it looks for is '', @definition), 2048); THROW 50000, @message, 1; END;" +
				" IF @own > 0 SET @name = @recorded;" +
				" DECLARE @drop nvarchar(max) = N''ALTER TABLE [dbo].[t] DROP CONSTRAINT '' + QUOTENAME(@name); EXEC (@drop);';",
		},
		{
			name: "a foreign key, disabled, beside a twin",
			drop: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "FK__t__u_id__4D94879B", Columns: []string{"u_id", "v"}, Referenced: []string{"s1", "u"},
				State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true}, Twins: 1,
			},
			want: "EXEC sp_executesql N'DECLARE @recorded sysname = N''FK__t__u_id__4D94879B'', @own int," +
				" @columns nvarchar(max) = N''[u_id],[v]'', @referenced nvarchar(max) = N''[s1].[u]'', @found int, @name sysname;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name), @own = SUM(CASE WHEN c.name = @recorded THEN 1 ELSE 0 END)" +
				" FROM sys.foreign_keys AS c WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'')" +
				" AND (c.is_system_named = 1 OR c.name = @recorded)" +
				" AND c.referenced_object_id = OBJECT_ID(@referenced)" +
				" AND (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.parent_object_id, k.parent_column_id)), N'','')" +
				" WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns AS k" +
				" WHERE k.constraint_object_id = c.object_id) = @columns AND c.is_disabled = 1 AND c.is_not_trusted = 1;" +
				" IF @found <= 0 OR @found > 2 BEGIN DECLARE @message nvarchar(2048) = LEFT(CONCAT(" +
				"N''the migration expects 1 to 2 foreign keys on table [dbo].[t] named by the server or named FK__t__u_id__4D94879B" +
				" with is_disabled 1 and is_not_trusted 1, and finds '', @found," +
				" N''; it drops none. It looks for a foreign key that references '', @referenced, N'' on the columns '', @columns)," +
				" 2048); THROW 50000, @message, 1; END;" +
				" IF @own > 0 SET @name = @recorded;" +
				" DECLARE @drop nvarchar(max) = N''ALTER TABLE [dbo].[t] DROP CONSTRAINT '' + QUOTENAME(@name); EXEC (@drop);';",
		},
		{
			name: "a primary key without a recorded name",
			drop: sqlserverexec.GeneratedDrop{Table: []string{"t"}, PrimaryKey: true},
			want: "EXEC sp_executesql N'DECLARE @found int, @name sysname;" +
				" SELECT @found = COUNT(*), @name = MAX(c.name) FROM sys.key_constraints AS c" +
				" WHERE c.parent_object_id = OBJECT_ID(N''[t]'') AND c.is_system_named = 1 AND c.type = ''PK'';" +
				" IF @found <= 0 OR @found > 1 BEGIN DECLARE @message nvarchar(2048) = LEFT(CONCAT(" +
				"N''the migration expects 1 primary key on table [t] named by the server, and finds '', @found, N''; it drops none'')," +
				" 2048); THROW 50000, @message, 1; END;" +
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

// TestGeneratedDropStatementHoldsALongDefinitionOnce pins that a definition
// appears once in the statement, as the value of a variable: the message
// reads it from there, so no literal in the batch other than that value grows
// with it. SQL Server refuses a THROW message literal longer than 4000
// characters with error 103, and stores a CHECK of 400 listed values as a
// definition of 5998 (stokaro/ptah#7378).
func TestGeneratedDropStatementHoldsALongDefinitionOnce(t *testing.T) {
	c := qt.New(t)
	definition := "(" + strings.Repeat("[s]='v0399' OR ", 400) + "[s]='v0000')"

	got := sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "CK__t__s__1", Definition: definition}.Statement()

	c.Assert(strings.Count(got, "v0399"), qt.Equals, 400)
	c.Assert(got, qt.Contains, "LEFT(CONCAT(")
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
		{name: "a recorded name", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))"}},
		{name: "a quote in the recorded name", drop: sqlserverexec.GeneratedDrop{Table: []string{"t"}, Name: "PK'x", PrimaryKey: true}},
		{
			name: "twins the migration keeps",
			drop: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{}, Twins: 2, TwinsKept: 1,
			},
		},
		{name: "a quote in the definition", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([s]<>'a''b')"}},
		{name: "a definition naming the collation", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([s]=N'Latin1_General_BIN2')"}},
		{name: "a primary key", drop: sqlserverexec.GeneratedDrop{Table: []string{"s2", "t]x"}, PrimaryKey: true}},
		{name: "a UNIQUE", drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Unique: true, Columns: []string{"a]b", "c'd"}}},
		{
			name: "a foreign key",
			drop: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "FK__t__u_id__4D94879B", Columns: []string{"u_id"}, Referenced: []string{"u"}},
		},
		{
			name: "a foreign key on a column with a bracket, in a state",
			drop: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Columns: []string{"a]b", "c"}, Referenced: []string{"s1", "u]v"},
				State: &sqlserverexec.ConstraintState{Untrusted: true}, Twins: 1, TwinsKept: 1,
			},
		},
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
	statement := sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))"}.Statement()
	foreignKey := sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Columns: []string{"u_id"}, Referenced: []string{"s1", "u"}}.Statement()
	tests := []struct {
		name string
		stmt string
	}{
		{name: "a statement after the drop", stmt: strings.Replace(statement, "EXEC (@drop);", "EXEC (@drop); DROP TABLE [dbo].[u];", 1)},
		{name: "another catalog", stmt: strings.Replace(statement, "sys.check_constraints", "sys.objects", 1)},
		{name: "a name the server did not choose", stmt: strings.Replace(statement, "is_system_named = 1", "is_system_named = 0", 1)},
		{name: "the database's collation", stmt: strings.Replace(statement, " COLLATE Latin1_General_BIN2", "", 1)},
		{name: "a count its message does not state", stmt: strings.Replace(statement, "@found > 1", "@found > 9", 1)},
		{name: "a statement before the drop", stmt: strings.Replace(statement, " DECLARE @drop", " DROP TABLE [dbo].[u]; DECLARE @drop", 1)},
		{name: "another name preferred", stmt: strings.Replace(statement, "SET @name = @recorded", "SET @name = N''CK_other''", 1)},
		{name: "a default batch", stmt: sqlserverexec.DefaultConstraintBatch([]string{"dbo", "t"}, "n", "")},
		{name: "a plain drop", stmt: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [CK__t__n__4AB81AF0];"},
		{name: "a foreign key matched on part of its columns", stmt: strings.Replace(foreignKey, ") = @columns", ") LIKE @columns", 1)},
		{name: "a foreign key column list that is not quoted", stmt: strings.Replace(foreignKey, "N''[u_id]''", "N''u_id''", 1)},
		{name: "a foreign key to any table", stmt: strings.Replace(foreignKey, "c.referenced_object_id = OBJECT_ID(@referenced) AND ", "", 1)},
		{name: "a referenced table that is not quoted", stmt: strings.Replace(foreignKey, "N''[s1].[u]''", "N''s1.u''", 1)},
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
