package sqlserverexec_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// TestGeneratedDisableStatement pins the statement that disables a CHECK the
// statement before it added unnamed. It finds the CHECK by its definition
// among the CHECKs the server named that are enabled and not trusted, the
// state WITH NOCHECK ADD leaves, never by a name read from one database,
// since the server names the CHECK again in every database the migration runs
// on (stokaro/ptah#7461).
func TestGeneratedDisableStatement(t *testing.T) {
	c := qt.New(t)
	disable := sqlserverexec.GeneratedDisable{Table: []string{"dbo", "t"}, Definition: "([s]<>'a')"}

	got := disable.Statement()

	c.Assert(got, qt.Equals, "EXEC sp_executesql N'DECLARE @definition nvarchar(max) = N''([s]<>''''a'''')'', @name sysname;"+
		" SELECT @name = MAX(c.name) FROM sys.check_constraints AS c"+
		" WHERE c.parent_object_id = OBJECT_ID(N''[dbo].[t]'')"+
		" AND c.is_system_named = 1 AND c.definition COLLATE Latin1_General_BIN2 = @definition"+
		" AND c.is_disabled = 0 AND c.is_not_trusted = 1;"+
		" IF @name IS NULL BEGIN"+
		" DECLARE @message nvarchar(2048) = LEFT(CONCAT(N''the migration expects a CHECK constraint on table [dbo].[t]"+
		" named by the server with is_disabled 0 and is_not_trusted 1, as the statement before it adds one, and finds none;"+
		" it disables none. The definition it looks for is '', @definition), 2048);"+
		" THROW 50000, @message, 1; END;"+
		" DECLARE @disable nvarchar(max) = N''ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT '' + QUOTENAME(@name);"+
		" EXEC (@disable);';")
}

// TestReadGeneratedDisable_HappyPath reads back each statement
// [sqlserverexec.GeneratedDisable.Statement] writes, so the dev replay guard
// accepts it as the shape it is.
func TestReadGeneratedDisable_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		disable sqlserverexec.GeneratedDisable
	}{
		{name: "a CHECK", disable: sqlserverexec.GeneratedDisable{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}},
		{name: "a quote in the definition", disable: sqlserverexec.GeneratedDisable{Table: []string{"s2", "t]x"}, Definition: "([s]<>'a''b')"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedDisable("  " + test.disable.Statement() + "\n")

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.disable)
		})
	}
}

// TestReadGeneratedDisable_FailurePath refuses a statement that differs from
// the one the renderer writes, a generated drop among them.
func TestReadGeneratedDisable_FailurePath(t *testing.T) {
	disable := sqlserverexec.GeneratedDisable{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}
	tests := []struct {
		name string
		stmt string
	}{
		{name: "another table in the disable", stmt: strings.Replace(disable.Statement(), "ALTER TABLE [dbo].[t]", "ALTER TABLE [dbo].[u]", 1)},
		{name: "a trusted CHECK", stmt: strings.Replace(disable.Statement(), "c.is_not_trusted = 1", "c.is_not_trusted = 0", 1)},
		{name: "a generated drop", stmt: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement()},
		{name: "a plain disable", stmt: "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck];"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadGeneratedDisable(test.stmt)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, sqlserverexec.GeneratedDisable{})
		})
	}
}
