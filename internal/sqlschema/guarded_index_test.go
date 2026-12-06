package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// guardedIndexTables declares the tables the guarded index rows put an index
// on.
const guardedIndexTables = "CREATE TABLE app.child (id INT PRIMARY KEY, note VARCHAR(10), qty INT);\n"

// TestRead_GuardedIndex_HappyPath reads the statement the SQL Server renderer
// writes for an index, which `schema inspect --format sql` writes for every
// index, as the index it creates. Each row reads as the same file without the
// guard. Measured on SQL Server 2025, the guarded statement creates the index,
// and run again it creates nothing and answers no error.
func TestRead_GuardedIndex_HappyPath(t *testing.T) {
	rows := []struct {
		name, guarded, plain string
	}{
		{
			name: "as inspect writes it",
			guarded: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE INDEX [child_note] ON [app].[child] ([note]);\nGO\n",
			plain: "CREATE INDEX [child_note] ON [app].[child] ([note]);\nGO\n",
		},
		{
			name: "a unique filtered index with a payload",
			guarded: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_qty' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE UNIQUE INDEX [child_qty] ON [app].[child] ([qty]) INCLUDE ([note]) WHERE ([qty] IS NOT NULL);\nGO\n",
			plain: "CREATE UNIQUE INDEX [child_qty] ON [app].[child] ([qty]) INCLUDE ([note]) WHERE ([qty] IS NOT NULL);\nGO\n",
		},
		{
			name: "national strings and a quote in the name",
			guarded: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'it''s' AND object_id = OBJECT_ID(N'[app].[child]'))\n" +
				"CREATE INDEX [it's] ON app.child (note);\nGO\n",
			plain: "CREATE INDEX [it's] ON app.child (note);\nGO\n",
		},
		{
			name: "the guard on one line with the index",
			guarded: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child')) " +
				"CREATE INDEX child_note ON app.child (note);\n",
			plain: "CREATE INDEX child_note ON app.child (note);\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(guardedIndexTables+row.plain), platform.SQLServer)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(guardedIndexTables+row.guarded), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
			c.Assert(got.Indexes, qt.HasLen, 1)
		})
	}
}

// TestRead_GuardedIndex_FailurePath refuses a guard that does not ask about
// the index its statement creates, and the guard on a dialect whose scripts
// are not T-SQL, where IF opens no statement: the model cannot hold an index
// that depends on something else.
func TestRead_GuardedIndex_FailurePath(t *testing.T) {
	rows := []struct {
		name, dialect, sql string
	}{
		{
			name: "another index", dialect: platform.SQLServer,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'other' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE INDEX child_note ON app.child (note);\n",
		},
		{
			name: "another table", dialect: platform.SQLServer,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.other'))\n" +
				"CREATE INDEX child_note ON app.child (note);\n",
		},
		{
			name: "the table written with other parts", dialect: platform.SQLServer,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('child'))\n" +
				"CREATE INDEX child_note ON app.child (note);\n",
		},
		{
			name: "another catalog view", dialect: platform.SQLServer,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.objects WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE INDEX child_note ON app.child (note);\n",
		},
		{
			name: "a statement that is not an index", dialect: platform.SQLServer,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE TABLE app.other (id INT);\n",
		},
		{
			name: "mysql", dialect: platform.MySQL,
			sql: "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))\n" +
				"CREATE INDEX child_note ON app.child (note);\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := sqlschema.Read([]byte(guardedIndexTables+row.sql), row.dialect)

			c.Assert(err, qt.ErrorMatches, `line 2, column 1: unsupported SQL statement: IF`)
			c.Assert(got.Indexes, qt.HasLen, 0)
		})
	}
}
