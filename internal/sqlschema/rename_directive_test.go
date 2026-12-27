package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

func TestReadAttachesAtlasRenameDirectives(t *testing.T) {
	c := qt.New(t)
	database, _, err := sqlschema.Read([]byte(`CREATE TABLE untouched (email text);
-- atlas:renamed_from OLD_USERS
-- An ordinary comment may separate a hint from its declaration.
CREATE TABLE app.people (
  -- atlas:renamed_from "legacy.email"
  email text,
  -- atlas:renamed_from "old"" name"
  name text,
  id integer
);`), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.HasLen, 2)
	owners := make(map[string]string)
	byTable := make(map[string]string)
	for _, table := range database.Tables {
		owners[table.StructName] = table.Name
		byTable[table.Name] = table.RenamedFrom
	}
	c.Check(byTable, qt.DeepEquals, map[string]string{"untouched": "", "people": "old_users"})

	type columnKey struct{ table, column string }
	byColumn := make(map[columnKey]string)
	for _, column := range database.Fields {
		byColumn[columnKey{owners[column.StructName], column.Name}] = column.RenamedFrom
	}
	c.Check(byColumn, qt.DeepEquals, map[columnKey]string{
		{"untouched", "email"}: "",
		{"people", "email"}:    "legacy.email",
		{"people", "name"}:     `old" name`,
		{"people", "id"}:       "",
	})
}

func TestReadKeepsAtlasRenameDirectiveAfterColumnModification(t *testing.T) {
	c := qt.New(t)
	source := "CREATE TABLE records (\n  -- atlas:renamed_from `old.value`\n  new_value integer\n);\n" +
		"ALTER TABLE records MODIFY new_value bigint;"
	database, _, err := sqlschema.Read([]byte(source), "mysql")
	c.Assert(err, qt.IsNil)
	c.Assert(database.Fields, qt.HasLen, 1)
	c.Check(database.Fields[0].RenamedFrom, qt.Equals, "old.value")
	c.Check(database.Fields[0].Type, qt.Equals, "bigint")
}

func TestReadAttachesAtlasRenameDirectivesAfterClientDelimiter(t *testing.T) {
	c := qt.New(t)
	database, _, err := sqlschema.Read([]byte(`DELIMITER //
-- atlas:renamed_from old_table
CREATE TABLE new_table (
  -- atlas:renamed_from old_id
  id integer
)//
DELIMITER ;
`), "mysql")
	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.HasLen, 1)
	c.Assert(database.Fields, qt.HasLen, 1)
	c.Check(database.Tables[0].RenamedFrom, qt.Equals, "old_table")
	c.Check(database.Fields[0].RenamedFrom, qt.Equals, "old_id")
}

func TestReadRefusesInvalidAtlasRenameDirectives(t *testing.T) {
	for _, row := range []struct{ name, source, match string }{
		{"missing_name", "-- atlas:renamed_from\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"missing_space", "-- atlas:renamed_from=old\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"qualification", "-- atlas:renamed_from other.t\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"numeric", "-- atlas:renamed_from 123\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"string", "-- atlas:renamed_from 'old'\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"trailing_text", "-- atlas:renamed_from old users\nCREATE TABLE t (id int);", "a single unqualified identifier"},
		{"duplicate", "-- atlas:renamed_from first\n-- atlas:renamed_from second\nCREATE TABLE t (id int);", "multiple atlas:renamed_from directives"},
		{"view", "-- atlas:renamed_from old\nCREATE VIEW v AS SELECT 1;", "immediately precede a CREATE TABLE or a column declaration"},
		{"constraint", "CREATE TABLE t (id int,\n-- atlas:renamed_from old\nCHECK (id > 0));", "immediately precede a CREATE TABLE or a column declaration"},
		{"alter_column", "CREATE TABLE t (id int);\nALTER TABLE t ADD COLUMN\n-- atlas:renamed_from old\nname text;", "immediately precede a CREATE TABLE or a column declaration"},
		{"tail", "CREATE TABLE t (id int);\n-- atlas:renamed_from old", "immediately precede a CREATE TABLE or a column declaration"},
		{"trailing_comment", "CREATE TABLE t (id int); -- atlas:renamed_from old\nCREATE TABLE second (id int);", "must begin its own line"},
		{"skipped_table", "CREATE TABLE t (id int);\n-- atlas:renamed_from old\nCREATE TABLE IF NOT EXISTS t (id int);", "the guarded table declaration is skipped"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := sqlschema.Read([]byte(row.source), "postgres")
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, ".*line [1-9][0-9]*: .*"+row.match+".*")
		})
	}
}

func TestReadRefusesDiscardedAtlasRenameDirectives(t *testing.T) {
	for _, row := range []struct{ name, source, match string }{
		{"table", "-- atlas:renamed_from old\nCREATE TABLE t (id int); DROP TABLE t;", "DROP TABLE t discards an atlas:renamed_from declaration"},
		{"column", "CREATE TABLE t (\n-- atlas:renamed_from old\nid int); ALTER TABLE t DROP COLUMN id;", "DROP COLUMN id discards an atlas:renamed_from declaration"},
		{"column_with_table", "CREATE TABLE t (\n-- atlas:renamed_from old\nid int); DROP TABLE t;", "DROP TABLE t discards an atlas:renamed_from declaration on column id"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := sqlschema.Read([]byte(row.source), "postgres")
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, ".*"+row.match+".*")
		})
	}
}

func TestReadAcceptsATextLiteralContainingAnAtlasRenameDirective(t *testing.T) {
	c := qt.New(t)
	database, _, err := sqlschema.Read([]byte("CREATE TABLE t (email text DEFAULT 'a\n-- atlas:renamed_from legacy_email');"), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(database.Fields[0].RenamedFrom, qt.Equals, "")
}
