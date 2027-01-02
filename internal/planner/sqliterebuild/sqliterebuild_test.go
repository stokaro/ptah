package sqliterebuild_test

import (
	"reflect"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/internal/planner/sqliterebuild"
)

// TestNeedsTableRebuildReadsEveryChangeField pins the predicate one recorded
// change at a time.
//
// The rows matter in both directions. A false answer for a rebuilding change
// lets the SQLite virtual-table guard wave through a drop-recreate-copy against
// storage it cannot classify, which is the destruction stokaro/ptah#1028
// measured. A true answer for added columns costs a capability instead: the
// planner expresses those as `ALTER TABLE ... ADD COLUMN`, and refusing that
// took away `schema diff --include users` on a database holding an fts4 index.
func TestNeedsTableRebuildReadsEveryChangeField(t *testing.T) {
	tests := []struct {
		name  string
		table difftypes.TableDiff
		want  bool
	}{
		{
			// The exclusion, and the reason this predicate is shared rather
			// than spelled twice.
			name:  "added columns alone are an ALTER TABLE",
			table: difftypes.TableDiff{TableName: "users", ColumnsAdded: difftypes.ColumnChanges{{Name: "email"}}},
			want:  false,
		},
		{
			name:  "removed columns rebuild",
			table: difftypes.TableDiff{TableName: "users", ColumnsRemoved: difftypes.ColumnChanges{{Name: "email"}}},
			want:  true,
		},
		{
			name: "modified columns rebuild",
			table: difftypes.TableDiff{
				TableName:       "users",
				ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "name", Changes: map[string]string{"type": "TEXT -> INTEGER"}}},
			},
			want: true,
		},
		{
			name:  "adding a column check rebuilds",
			table: difftypes.TableDiff{TableName: "users", ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "age", Changes: map[string]string{"check": " -> age > 0"}}}},
			want:  true,
		},
		{
			name:  "dropping a column check rebuilds",
			table: difftypes.TableDiff{TableName: "users", ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "age", Changes: map[string]string{"check": "age > 0 -> "}}}},
			want:  true,
		},
		{
			// The combination, because the exclusion is about a diff whose
			// ONLY change is added columns. One rebuilding change beside them
			// still rebuilds, and the added columns then travel with it.
			name: "added columns beside a removal still rebuild",
			table: difftypes.TableDiff{
				TableName:      "users",
				ColumnsAdded:   difftypes.ColumnChanges{{Name: "email"}},
				ColumnsRemoved: difftypes.ColumnChanges{{Name: "legacy"}},
			},
			want: true,
		},
		{
			name:  "a table diff recording nothing rebuilds nothing",
			table: difftypes.TableDiff{TableName: "users"},
			want:  false,
		},
		{
			// SQLite stores no comment, so a rebuild for one creates the same
			// table again and the next comparison finds the same difference.
			name: "a column whose comment alone changed is not rebuilt",
			table: difftypes.TableDiff{
				TableName: "users",
				ColumnsModified: []difftypes.ColumnDiff{{
					ColumnName: "name", CommentChange: &difftypes.CommentChange{Current: "", Desired: "full name"},
				}},
			},
			want: false,
		},
		{
			name: "a column whose comment changed beside its type is rebuilt",
			table: difftypes.TableDiff{
				TableName: "users",
				ColumnsModified: []difftypes.ColumnDiff{{
					ColumnName: "name", Changes: map[string]string{"type": "TEXT -> INTEGER"},
					CommentChange: &difftypes.CommentChange{Current: "", Desired: "full name"},
				}},
			},
			want: true,
		},
		{
			name: "a change of the table's options rebuilds",
			table: difftypes.TableDiff{TableName: "users", FeatureChanges: []schemaext.ChangeRecord{{
				Subject: objectidentity.NewBuilder(identifier.ForDialect("sqlite")).Table("users"),
				Value: &sqlitetable.Change{
					Before: &sqlitetable.ObservedTable{}, After: &sqlitetable.DesiredTable{Options: sqlitetable.Options{Strict: true}},
				},
			}}},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliterebuild.NeedsTableRebuild(tt.table), qt.Equals, tt.want)
		})
	}
}

// TestEveryTableDiffFieldIsClassified is the census that keeps this predicate
// from silently ignoring a field somebody adds later.
//
// [difftypes.TableDiff] is the whole record of what changed about one existing
// table. Every field on it is either a change SQLite cannot express in place --
// in which case the planner rebuilds and the SQLite virtual-table guard must
// refuse -- or one it can. A field nobody classified is read as "nothing to
// rebuild" by default, which is the direction that loses the index, so this
// test requires the classification to be written down AND requires the
// predicate to agree with it, field by field.
func TestEveryTableDiffFieldIsClassified(t *testing.T) {
	c := qt.New(t)

	// The classification, maintained by hand because that is the point: adding
	// a field to TableDiff must make somebody answer this question.
	classified := map[string]bool{
		"TableName":    false, // the name, not a change
		"ColumnsAdded": false, // ALTER TABLE ... ADD COLUMN
		// Only ClickHouse projects stored queries. Rebuilding SQLite tables cannot apply these changes.
		"ProjectionsAdded":   false,
		"ProjectionsRemoved": false,
		"AssumptionsAdded":   false,
		"AssumptionsRemoved": false,
		"ColumnsRemoved":     true,
		"ColumnsModified":    true,
		// Named feature changes require an owning planning handler, and the
		// SQLite planner refuses them before deciding whether to rebuild. A
		// change of the table's own options is the exception, which a row
		// of TestNeedsTableRebuildReadsEveryChangeField holds.
		"FeatureChanges": false,
		// SQLite has no comments: no CREATE TABLE clause, no COMMENT ON
		// statement, and nothing in the catalog to read one back from. The
		// field can only be non-nil for a target whose reader and renderer both
		// carry comments, so a SQLite table cannot have one to converge
		// (stokaro/ptah#2168).
		"CommentChange": false,
		// SQLite has no table default collation: a collation is a column's
		// own, and the comparison compares a table's default only where the
		// target's preparation resolves one, which only the MySQL family's
		// does. A SQLite table cannot have one to converge.
		"CollationChange": false,
		// The table as the declaration holds it, which the rebuild renders FROM
		// rather than a change it has to converge. It is present on every
		// modification, including the ones ALTER TABLE expresses in place, so a
		// rebuild forced by it would rebuild for nothing (stokaro/ptah#2315).
		"Desired": false,
		"Current": false, // captured state, not a requested transition
		// The name a column that gains its own UNIQUE takes, which goes with
		// the change ColumnsAdded or ColumnsModified already carries rather than
		// being a change of its own (stokaro/ptah#3859).
		"ColumnKeyNames": false,
		// The declared name a CHECK the server named answers for, which a
		// SQL Server column change reads when it moves the CHECK.
		"ServerNamedChecks": false,
		// What holds that declared name, which the same change reads.
		"CheckNameHolders": false,
		// Where the removed columns came from, which a SQL Server rollback
		// reads. ColumnsRemoved is the change, and it rebuilds either way.
		"UndoesAddedColumns": false,
	}

	// One non-zero value per field kind, so the census exercises the predicate
	// rather than only naming the fields. A field of a kind not listed here
	// fails the lookup below, which is the intended outcome: a new shape needs
	// a decision, not a default.
	nonZero := map[reflect.Kind]func(reflect.Type) reflect.Value{
		reflect.String: func(fieldType reflect.Type) reflect.Value {
			return reflect.ValueOf("users").Convert(fieldType)
		},
		reflect.Slice: func(fieldType reflect.Type) reflect.Value {
			return reflect.MakeSlice(fieldType, 1, 1)
		},
		reflect.Bool: func(fieldType reflect.Type) reflect.Value {
			return reflect.ValueOf(true).Convert(fieldType)
		},
		reflect.Pointer: func(fieldType reflect.Type) reflect.Value {
			return reflect.New(fieldType.Elem())
		},
		// One entry makes a map non-empty, whatever its element holds.
		reflect.Map: func(fieldType reflect.Type) reflect.Value {
			value := reflect.MakeMap(fieldType)
			value.SetMapIndex(reflect.ValueOf("email"), reflect.Zero(fieldType.Elem()))
			return value
		},
		// The one struct field TableDiff has is the table declaration, made
		// non-zero by naming its table. A different struct field added later
		// panics here rather than being quietly built zero, which is the
		// census asking for a decision the same way the classification map
		// above does.
		reflect.Struct: func(fieldType reflect.Type) reflect.Value {
			value := reflect.New(fieldType).Elem()
			value.FieldByName("Table").FieldByName("Name").SetString("users")
			return value
		},
	}

	fields := reflect.VisibleFields(reflect.TypeFor[difftypes.TableDiff]())
	c.Assert(fields, qt.HasLen, len(classified))

	for _, field := range fields {
		want, known := classified[field.Name]
		c.Assert(known, qt.IsTrue, qt.Commentf(
			"TableDiff.%s is not classified: decide whether SQLite can converge it in place"+
				" and record the answer here and in NeedsTableRebuild", field.Name,
		))
		build, buildable := nonZero[field.Type.Kind()]
		c.Assert(buildable, qt.IsTrue, qt.Commentf(
			"TableDiff.%s has kind %s, which this census cannot populate", field.Name, field.Type.Kind(),
		))

		table := difftypes.TableDiff{}
		reflect.ValueOf(&table).Elem().FieldByName(field.Name).Set(build(field.Type))

		c.Assert(sqliterebuild.NeedsTableRebuild(table), qt.Equals, want, qt.Commentf(
			"TableDiff.%s alone", field.Name,
		))
	}
}

// TestCopyStatement_ReadsBackWhatItWrites_HappyPath pins the statements a
// rebuild writes and the names [sqliterebuild.ReadCopyStatement] reads back,
// including a qualified table and a name that carries the words and quotes the
// reader looks for.
func TestCopyStatement_ReadsBackWhatItWrites_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		statement  sqliterebuild.CopyStatement
		wantCopy   string
		wantRename string
	}{
		{
			name:       "a plain table",
			statement:  sqliterebuild.CopyStatement{New: "new_t", Old: "t"},
			wantCopy:   `INSERT INTO "new_t" ("id") SELECT "id" FROM "t";`,
			wantRename: `ALTER TABLE "new_t" RENAME TO "t";`,
		},
		{
			name:       "a table in a schema",
			statement:  sqliterebuild.CopyStatement{New: "aux.new_t", Old: "aux.t"},
			wantCopy:   `INSERT INTO "aux"."new_t" ("id") SELECT "id" FROM "aux"."t";`,
			wantRename: `ALTER TABLE "aux"."new_t" RENAME TO "t";`,
		},
		{
			name:       "a name holding a quote and the keyword",
			statement:  sqliterebuild.CopyStatement{New: `new_a FROM "b"`, Old: `a FROM "b"`},
			wantCopy:   `INSERT INTO "new_a FROM ""b""" ("id") SELECT "id" FROM "a FROM ""b""";`,
			wantRename: `ALTER TABLE "new_a FROM ""b""" RENAME TO "a FROM ""b""";`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written := test.statement.CopyRows(`"id"`, `"id"`)
			read, ok := sqliterebuild.ReadCopyStatement(written)

			c.Assert(written, qt.Equals, test.wantCopy)
			c.Assert(test.statement.Rename(), qt.Equals, test.wantRename)
			c.Assert(ok, qt.IsTrue)
			c.Assert(read, qt.Equals, test.statement)
		})
	}
}

// TestCopyStatement_KeepsTheSequenceOfTheOldTable pins the statement that
// gives the new table the old one's AUTOINCREMENT mark: the names are the
// bare table names sqlite_sequence keys on, as SQL strings, and a table in a
// schema reads that schema's sqlite_sequence. It is not a copy the rebuild
// reader takes for its own.
func TestCopyStatement_KeepsTheSequenceOfTheOldTable(t *testing.T) {
	tests := []struct {
		name      string
		statement sqliterebuild.CopyStatement
		want      string
	}{
		{
			name:      "a plain table",
			statement: sqliterebuild.CopyStatement{New: "new_t", Old: "t"},
			want:      `INSERT INTO sqlite_sequence (name, seq) SELECT 'new_t', seq FROM sqlite_sequence WHERE name = 't' COLLATE NOCASE;`,
		},
		{
			name:      "a table in a schema",
			statement: sqliterebuild.CopyStatement{New: "aux.new_t", Old: "aux.t"},
			want:      `INSERT INTO "aux".sqlite_sequence (name, seq) SELECT 'new_t', seq FROM "aux".sqlite_sequence WHERE name = 't' COLLATE NOCASE;`,
		},
		{
			name:      "a name holding a quote",
			statement: sqliterebuild.CopyStatement{New: "new_it's", Old: "it's"},
			want:      `INSERT INTO sqlite_sequence (name, seq) SELECT 'new_it''s', seq FROM sqlite_sequence WHERE name = 'it''s' COLLATE NOCASE;`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written := test.statement.KeepSequence()
			_, isCopy := sqliterebuild.ReadCopyStatement(written)

			c.Assert(written, qt.Equals, test.want)
			c.Assert(isCopy, qt.IsFalse)
			c.Assert(sqliterebuild.ReadSequenceStatement(written, test.statement), qt.IsTrue)
			c.Assert(sqliterebuild.ReadSequenceStatement(written, sqliterebuild.CopyStatement{New: "new_x", Old: "x"}), qt.IsFalse)
		})
	}
}

// TestReadCopyStatement_ReadsPastTheSelectList_HappyPath is a copy whose select
// list holds the keyword the reader looks for: a default a rebuild backfills, or
// a column of that name.
func TestReadCopyStatement_ReadsPastTheSelectList_HappyPath(t *testing.T) {
	c := qt.New(t)
	want := sqliterebuild.CopyStatement{New: "new_t", Old: "t"}

	read, ok := sqliterebuild.ReadCopyStatement(want.CopyRows(`"a FROM b"`, `COALESCE("a FROM b", ' FROM "x"')`))

	c.Assert(ok, qt.IsTrue)
	c.Assert(read, qt.Equals, want)
}

// TestReadCopyStatement_FailurePath is every statement that is not a copy a
// rebuild writes.
func TestReadCopyStatement_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "another statement", statement: `DELETE FROM "t";`},
		{name: "no terminator", statement: `INSERT INTO "new_t" ("id") SELECT "id" FROM "t"`},
		{name: "an unquoted table", statement: `INSERT INTO new_t ("id") SELECT "id" FROM "t";`},
		{name: "values rather than a copy", statement: `INSERT INTO "new_t" ("id") VALUES (1);`},
		{name: "a copy from more than a table", statement: `INSERT INTO "new_t" ("id") SELECT "id" FROM "t" WHERE "id" > 0;`},
		{name: "an open quote", statement: `INSERT INTO "new_t ("id") SELECT "id" FROM "t;`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read, ok := sqliterebuild.ReadCopyStatement(test.statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(read, qt.Equals, sqliterebuild.CopyStatement{})
		})
	}
}
